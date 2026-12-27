package io.flinkknowledge;

import org.apache.flink.core.fs.BlockLocation;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.apache.flink.state.forst.fs.ForStFlinkFileSystem;
import org.apache.flink.state.forst.fs.StringifiedForStFileSystem;
import org.forstdb.ColumnFamilyDescriptor;
import org.forstdb.ColumnFamilyHandle;
import org.forstdb.ColumnFamilyOptions;
import org.forstdb.DBOptions;
import org.forstdb.FlinkEnv;
import org.forstdb.FlushOptions;
import org.forstdb.RocksDB;
import org.forstdb.WriteOptions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Live Docker MinIO S3 benchmark for FLINK-42064 against Flink 2.4.0 ForStDB.
 *
 * Run with:
 *   mvn -o -f docs/experiments/forst-correctness-repro/pom.xml test \
 *       -Dtest=ForStMinioBenchmarkTest -Dminio.endpoint=http://127.0.0.1:9000
 */
@EnabledIfSystemProperty(named = "minio.endpoint", matches = ".+")
class ForStMinioBenchmarkTest {

    private static final String BUCKET = "forst-bench";

    @BeforeAll
    static void loadNativeLibrary() {
        RocksDB.loadLibrary();
    }

    @Test
    void benchmark_flink42064_minioRestoreStorm(@TempDir java.nio.file.Path tmp) throws Exception {
        String endpoint = System.getProperty("minio.endpoint");

        BenchResult r100Local = runMinioRestore(endpoint, tmp.resolve("n100_0ms"), "n100-0ms", 100, 0);
        BenchResult r500Local = runMinioRestore(endpoint, tmp.resolve("n500_0ms"), "n500-0ms", 500, 0);
        BenchResult r100Rtt15 = runMinioRestore(endpoint, tmp.resolve("n100_15ms"), "n100-15ms", 100, 15);

        System.out.println("=== FLINK-42064 DOCKER MINIO BENCHMARK RESULTS ===");
        System.out.println(r100Local);
        System.out.println(r500Local);
        System.out.println(r100Rtt15);

        assertEquals(1001L, r100Local.openHttpHeads, "Expected exact 10*100+1 HTTP HEADs for N=100");
        assertEquals(5001L, r500Local.openHttpHeads, "Expected exact 10*500+1 HTTP HEADs for N=500");
        assertEquals(200L, r100Local.openHttpGets, "Expected exact 2*100 HTTP GETs for N=100");
        assertEquals(1000L, r500Local.openHttpGets, "Expected exact 2*500 HTTP GETs for N=500");
        assertEquals(100L, r100Local.cpEndHttpHeads, "Expected exact 1*100 HTTP HEADs on checkpoint end");
        assertEquals(500L, r500Local.cpEndHttpHeads, "Expected exact 1*500 HTTP HEADs on checkpoint end");
        assertTrue(
                r100Rtt15.openWallMs >= 14_000L,
                "Expected >= 14s serial HEAD stall at 15ms RTT for N=100, got "
                        + r100Rtt15.openWallMs
                        + " ms");
    }

    private BenchResult runMinioRestore(
            String endpoint,
            java.nio.file.Path runDir,
            String runTag,
            int sstCount,
            long injectedRttMs)
            throws Exception {
        // Phase 1: Generate a valid ForSt DB locally with exact `sstCount` flushed SSTs
        java.nio.file.Path genRemote = Files.createDirectories(runDir.resolve("gen_remote"));
        java.nio.file.Path genLocal = Files.createDirectories(runDir.resolve("gen_local"));
        Files.createDirectories(genRemote.resolve("db"));
        Files.createDirectories(genLocal.resolve("db"));

        Path genRemotePath = new Path(genRemote.toAbsolutePath().toString());
        Path genLocalPath = new Path(genLocal.toAbsolutePath().toString());
        Path genDbPath = new Path(genRemotePath, "db");

        ForStFlinkFileSystem genFs =
                new ForStFlinkFileSystem(
                        FileSystem.getLocalFileSystem(),
                        genRemotePath.toString(),
                        genLocalPath.toString(),
                        null);

        try (FlinkEnv env =
                        new FlinkEnv(
                                genRemotePath.toString(), new StringifiedForStFileSystem(genFs));
                DBOptions dbOptions = new DBOptions().setCreateIfMissing(true).setEnv(env);
                ColumnFamilyOptions cfOptions =
                        new ColumnFamilyOptions().setDisableAutoCompactions(true);
                WriteOptions writeOptions = new WriteOptions().setDisableWAL(true);
                FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {

            List<ColumnFamilyDescriptor> descriptors =
                    Collections.singletonList(
                            new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, cfOptions));
            List<ColumnFamilyHandle> handles = new ArrayList<>();
            try (RocksDB db = RocksDB.open(dbOptions, "db", descriptors, handles)) {
                try {
                    for (int i = 0; i < sstCount; i++) {
                        byte[] k = String.format("key-%06d", i).getBytes(StandardCharsets.UTF_8);
                        byte[] v =
                                String.format("val-%06d-payload-minio", i)
                                        .getBytes(StandardCharsets.UTF_8);
                        db.put(handles.get(0), writeOptions, k, v);
                        db.flush(flushOptions, handles.get(0));
                    }
                    db.getLiveFiles(true);
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        }

        // Phase 2: Upload all SSTs to real Docker MinIO via HTTP PUT
        MinioHttpFileSystem minioFs = new MinioHttpFileSystem(endpoint, BUCKET, injectedRttMs);
        java.nio.file.Path restoreLocal = Files.createDirectories(runDir.resolve("restore_local"));
        Files.createDirectories(restoreLocal.resolve("db_restored"));

        String remoteBaseStr = "s3://" + BUCKET + "/" + runTag;
        Path remoteBasePath = new Path(remoteBaseStr);
        Path restoreDbVirtual = new Path(remoteBasePath, "db_restored");

        ForStFlinkFileSystem restoreFs =
                new ForStFlinkFileSystem(
                        minioFs,
                        remoteBasePath.toString(),
                        new Path(restoreLocal.toAbsolutePath().toString()).toString(),
                        null);

        int uploadedSsts = 0;
        for (FileStatus st : genFs.listStatus(genDbPath)) {
            String name = st.getPath().getName();
            var entry = genFs.getMappingEntry(st.getPath());
            if (entry == null || st.isDir()) {
                continue;
            }
            java.nio.file.Path srcFile = java.nio.file.Path.of(entry.getSourcePath().getPath());
            Path targetVirtual = new Path(restoreDbVirtual, name);
            if (name.endsWith(".sst")) {
                uploadedSsts++;
                String objKey = runTag + "/shared/" + name;
                byte[] bytes = Files.readAllBytes(srcFile);
                minioFs.putObject(objKey, bytes);

                Path s3ObjPath = new Path("s3://" + BUCKET + "/" + objKey);
                FileStateHandle handle = new MinioFileStateHandle(s3ObjPath, bytes.length, minioFs);
                String key = handle.getStreamStateHandleID().toString();
                restoreFs.registerReusedRestoredFile(key, handle, targetVirtual);
                restoreFs.link(key, targetVirtual);
            } else if (Files.isRegularFile(srcFile)) {
                java.nio.file.Path dstLocal = restoreLocal.resolve("db_restored").resolve(name);
                Files.copy(srcFile, dstLocal);
                Path dstLocalPath = new Path(dstLocal.toAbsolutePath().toString());
                restoreFs.registerReusedRestoredFile(
                        dstLocalPath.toString(),
                        new FileStateHandle(dstLocalPath, Files.size(dstLocal)),
                        targetVirtual);
                restoreFs.link(dstLocalPath.toString(), targetVirtual);
            }
        }
        assertEquals(sstCount, uploadedSsts, "Expected exact SST count uploaded to MinIO");

        // Phase 3: Measure real Docker MinIO HTTP HEAD/GET count and wall-clock stall on DB::Open
        minioFs.resetCounters();
        long t0 = System.nanoTime();
        long openWallMs;
        long openHeads;
        long openGets;
        long cpEndWallMs;
        long cpEndHeads;

        try (FlinkEnv restoreEnv =
                        new FlinkEnv(
                                remoteBasePath.toString(),
                                new StringifiedForStFileSystem(restoreFs));
                DBOptions openOpts = new DBOptions().setCreateIfMissing(false).setEnv(restoreEnv);
                ColumnFamilyOptions openCfOpts =
                        new ColumnFamilyOptions().setDisableAutoCompactions(true)) {

            List<ColumnFamilyDescriptor> descriptors =
                    Collections.singletonList(
                            new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, openCfOpts));
            List<ColumnFamilyHandle> handles = new ArrayList<>();
            try (RocksDB db = RocksDB.open(openOpts, "db_restored", descriptors, handles)) {
                try {
                    openWallMs = Duration.ofNanos(System.nanoTime() - t0).toMillis();
                    openHeads = minioFs.httpHeadCount.get();
                    openGets = minioFs.httpGetCount.get();

                    // Verify live key read straight from MinIO SST over HTTP GET
                    byte[] got =
                            db.get(
                                    handles.get(0),
                                    "key-000000".getBytes(StandardCharsets.UTF_8));
                    assertEquals(
                            "val-000000-payload-minio",
                            new String(got, StandardCharsets.UTF_8));

                    // Measure checkpoint enableFileDeletions(false)
                    minioFs.resetCounters();
                    long t1 = System.nanoTime();
                    db.disableFileDeletions();
                    db.enableFileDeletions(false);
                    cpEndWallMs = Duration.ofNanos(System.nanoTime() - t1).toMillis();
                    cpEndHeads = minioFs.httpHeadCount.get();
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        }

        return new BenchResult(
                sstCount, injectedRttMs, openHeads, openGets, openWallMs, cpEndHeads, cpEndWallMs);
    }

    private record BenchResult(
            int sstCount,
            long injectedRttMs,
            long openHttpHeads,
            long openHttpGets,
            long openWallMs,
            long cpEndHttpHeads,
            long cpEndWallMs) {
        @Override
        public String toString() {
            return String.format(
                    "MinIO(N=%d SSTs, +%dms RTT): DB::Open -> HTTP_HEAD=%d, HTTP_GET=%d, wall=%d ms | enableFileDeletions -> HTTP_HEAD=%d, wall=%d ms",
                    sstCount,
                    injectedRttMs,
                    openHttpHeads,
                    openHttpGets,
                    openWallMs,
                    cpEndHttpHeads,
                    cpEndWallMs);
        }
    }

    /** FileStateHandle subclass routing openInputStream() to MinioHttpFileSystem via HTTP GET. */
    private static class MinioFileStateHandle extends FileStateHandle {
        private final transient MinioHttpFileSystem minioFs;

        MinioFileStateHandle(Path filePath, long stateSize, MinioHttpFileSystem minioFs) {
            super(filePath, stateSize);
            this.minioFs = minioFs;
        }

        @Override
        public FSDataInputStream openInputStream() throws IOException {
            return minioFs.open(getFilePath());
        }
    }

    /** Real HTTP S3 FileSystem backed by Docker MinIO (public bucket) using JDK 17 HttpClient. */
    private static class MinioHttpFileSystem extends FileSystem {
        private final String endpoint;
        private final String bucket;
        private final long injectedRttMs;
        private final HttpClient client;
        final AtomicLong httpHeadCount = new AtomicLong();
        final AtomicLong httpGetCount = new AtomicLong();

        MinioHttpFileSystem(String endpoint, String bucket, long injectedRttMs) {
            this.endpoint = endpoint.endsWith("/") ? endpoint.substring(0, endpoint.length() - 1) : endpoint;
            this.bucket = bucket;
            this.injectedRttMs = injectedRttMs;
            this.client = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
        }

        void resetCounters() {
            httpHeadCount.set(0);
            httpGetCount.set(0);
        }

        private String objectUrl(Path path) {
            String key = path.getPath();
            if (key.startsWith("/")) {
                key = key.substring(1);
            }
            return endpoint + "/" + bucket + "/" + key;
        }

        private void maybeInjectRtt() {
            if (injectedRttMs > 0) {
                try {
                    Thread.sleep(injectedRttMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        void putObject(String key, byte[] body) throws IOException {
            HttpRequest req =
                    HttpRequest.newBuilder(URI.create(endpoint + "/" + bucket + "/" + key))
                            .PUT(HttpRequest.BodyPublishers.ofByteArray(body))
                            .build();
            try {
                HttpResponse<Void> resp = client.send(req, HttpResponse.BodyHandlers.discarding());
                if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                    throw new IOException("MinIO PUT failed: HTTP " + resp.statusCode());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }

        private HttpResponse<Void> sendHead(Path path) throws IOException {
            httpHeadCount.incrementAndGet();
            maybeInjectRtt();
            HttpRequest req =
                    HttpRequest.newBuilder(URI.create(objectUrl(path)))
                            .method("HEAD", HttpRequest.BodyPublishers.noBody())
                            .build();
            try {
                return client.send(req, HttpResponse.BodyHandlers.discarding());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }

        @Override
        public FileStatus getFileStatus(Path f) throws IOException {
            HttpResponse<Void> resp = sendHead(f);
            if (resp.statusCode() == 404) {
                throw new FileNotFoundException("MinIO object not found: " + f);
            }
            if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                throw new IOException("MinIO HEAD failed (" + resp.statusCode() + "): " + f);
            }
            long len =
                    resp.headers()
                            .firstValueAsLong("Content-Length")
                            .orElse(0L);
            return new MinioFileStatus(f, len, false);
        }

        @Override
        public boolean exists(Path f) throws IOException {
            HttpResponse<Void> resp = sendHead(f);
            return resp.statusCode() >= 200 && resp.statusCode() < 300;
        }

        @Override
        public FSDataInputStream open(Path f) throws IOException {
            httpGetCount.incrementAndGet();
            HttpRequest req = HttpRequest.newBuilder(URI.create(objectUrl(f))).GET().build();
            try {
                HttpResponse<byte[]> resp = client.send(req, HttpResponse.BodyHandlers.ofByteArray());
                if (resp.statusCode() == 404) {
                    throw new FileNotFoundException("MinIO object not found: " + f);
                }
                if (resp.statusCode() < 200 || resp.statusCode() >= 300) {
                    throw new IOException("MinIO GET failed (" + resp.statusCode() + "): " + f);
                }
                return new ByteArrayFSDataInputStream(resp.body());
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IOException(e);
            }
        }

        @Override
        public FSDataInputStream open(Path f, int bufferSize) throws IOException {
            return open(f);
        }

        @Override
        public Path getWorkingDirectory() {
            return new Path("s3://" + bucket + "/");
        }

        @Override
        public Path getHomeDirectory() {
            return getWorkingDirectory();
        }

        @Override
        public URI getUri() {
            return URI.create("s3://" + bucket);
        }

        @Override
        public BlockLocation[] getFileBlockLocations(FileStatus file, long start, long len) {
            return new BlockLocation[0];
        }

        @Override
        public FileStatus[] listStatus(Path f) {
            return new FileStatus[0];
        }

        @Override
        public boolean delete(Path f, boolean recursive) {
            return true;
        }

        @Override
        public boolean mkdirs(Path f) {
            return true;
        }

        @Override
        public FSDataOutputStream create(Path f, WriteMode overwriteMode) {
            throw new UnsupportedOperationException("Use putObject for benchmark setup");
        }

        @Override
        public boolean rename(Path src, Path dst) {
            return true;
        }

        @Override
        public boolean isDistributedFS() {
            return true;
        }
    }

    private static class MinioFileStatus implements FileStatus {
        private final Path path;
        private final long len;
        private final boolean dir;

        MinioFileStatus(Path path, long len, boolean dir) {
            this.path = path;
            this.len = len;
            this.dir = dir;
        }

        @Override
        public long getLen() {
            return len;
        }

        @Override
        public long getBlockSize() {
            return 64 * 1024 * 1024L;
        }

        @Override
        public short getReplication() {
            return 1;
        }

        @Override
        public long getModificationTime() {
            return 0L;
        }

        @Override
        public long getAccessTime() {
            return 0L;
        }

        @Override
        public boolean isDir() {
            return dir;
        }

        @Override
        public Path getPath() {
            return path;
        }
    }

    private static class ByteArrayFSDataInputStream extends FSDataInputStream {
        private final byte[] data;
        private int pos = 0;

        ByteArrayFSDataInputStream(byte[] data) {
            this.data = data;
        }

        @Override
        public void seek(long desired) {
            this.pos = (int) Math.min(desired, data.length);
        }

        @Override
        public long getPos() {
            return pos;
        }

        @Override
        public int read() {
            return pos < data.length ? (data[pos++] & 0xFF) : -1;
        }

        @Override
        public int read(byte[] b, int off, int len) {
            if (pos >= data.length) {
                return -1;
            }
            int n = Math.min(len, data.length - pos);
            System.arraycopy(data, pos, b, off, n);
            pos += n;
            return n;
        }
    }
}
