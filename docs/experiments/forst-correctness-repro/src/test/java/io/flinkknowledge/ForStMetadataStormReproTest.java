package io.flinkknowledge;

import org.apache.flink.core.fs.BlockLocation;
import org.apache.flink.core.fs.FSDataInputStream;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.core.fs.FileStatus;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.FileSystemKind;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.apache.flink.state.forst.ForStStateBackend;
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
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Deterministic JUnit 5 reproducer for FLINK-42064 against live Flink 2.4.0 ForStDB
 * (org.forstdb.RocksDB + FlinkEnv + StringifiedForStFileSystem + ForStFlinkFileSystem).
 *
 * Counts exact delegateFS remote RPCs (getFileStatus / exists / listStatus / open / create)
 * triggered during DB::Open (checkpoint restore) and enableFileDeletions (checkpoint end).
 */
class ForStMetadataStormReproTest {

    @BeforeAll
    static void loadNativeLibrary() throws IOException {
        RocksDB.loadLibrary();
    }

    @Test
    void repro4_flink42064_linearRemoteHeadStormOnRestoreAndCheckpoint(@TempDir java.nio.file.Path tmp)
            throws Exception {
        StormMetrics m20 = measureForSstCount(tmp.resolve("run20"), 20);
        StormMetrics m100 = measureForSstCount(tmp.resolve("run100"), 100);

        double openHeadsPerSst = (double) (m100.openRemoteHeads() - m20.openRemoteHeads()) / 80.0;
        double cpHeadsPerSst =
                (double) (m100.checkpointEndRemoteHeads() - m20.checkpointEndRemoteHeads()) / 80.0;

        System.out.printf(
                "FLINK-42064 MEASURED (N=20 SSTs): DB::Open -> getFileStatus=%d, exists=%d, totalHEAD=%d, open=%d | enableFileDeletions -> getFileStatus=%d, exists=%d, totalHEAD=%d%n",
                m20.openGetFileStatus,
                m20.openExists,
                m20.openRemoteHeads(),
                m20.openGets,
                m20.cpEndGetFileStatus,
                m20.cpEndExists,
                m20.checkpointEndRemoteHeads());
        System.out.printf(
                "FLINK-42064 MEASURED (N=100 SSTs): DB::Open -> getFileStatus=%d, exists=%d, totalHEAD=%d, open=%d | enableFileDeletions -> getFileStatus=%d, exists=%d, totalHEAD=%d%n",
                m100.openGetFileStatus,
                m100.openExists,
                m100.openRemoteHeads(),
                m100.openGets,
                m100.cpEndGetFileStatus,
                m100.cpEndExists,
                m100.checkpointEndRemoteHeads());
        System.out.printf(
                "FLINK-42064 SLOPE: DB::Open = %.2f remote HEADs/SST | checkpoint enableFileDeletions = %.2f remote HEADs/SST%n",
                openHeadsPerSst,
                cpHeadsPerSst);

        // Prove linear N+1 remote HEAD amplification on BOTH DB::Open AND checkpoint finalization
        assertTrue(
                openHeadsPerSst >= 2.0,
                "Expected >= 2.0 remote HEADs per SST during DB::Open, got " + openHeadsPerSst);
        assertTrue(
                cpHeadsPerSst >= 1.0,
                "Expected >= 1.0 remote HEAD per SST during enableFileDeletions, got "
                        + cpHeadsPerSst);
        assertTrue(
                m100.openRemoteHeads() > m20.openRemoteHeads() * 3,
                "Expected remote HEADs on restore to scale linearly with SST count");
    }

    private StormMetrics measureForSstCount(java.nio.file.Path runDir, int sstCount)
            throws Exception {
        java.nio.file.Path remoteBase = Files.createDirectories(runDir.resolve("remote"));
        java.nio.file.Path localBase = Files.createDirectories(runDir.resolve("local"));
        java.nio.file.Path dbSubDir = Files.createDirectories(remoteBase.resolve("db"));
        Files.createDirectories(localBase.resolve("db"));

        Path remoteBasePath = new Path(remoteBase.toAbsolutePath().toString());
        Path localBasePath = new Path(localBase.toAbsolutePath().toString());
        Path dbPath = new Path(remoteBasePath, "db");

        CountingFileSystem countingFs = new CountingFileSystem(FileSystem.getLocalFileSystem());
        ForStFlinkFileSystem writeFs =
                new ForStFlinkFileSystem(
                        countingFs, remoteBasePath.toString(), localBasePath.toString(), null);

        // Phase 1: Create a real ForSt DB with exactly `sstCount` flushed SST files
        try (FlinkEnv env =
                        new FlinkEnv(
                                remoteBasePath.toString(),
                                new StringifiedForStFileSystem(writeFs));
                DBOptions dbOptions = new DBOptions().setCreateIfMissing(true).setEnv(env);
                ColumnFamilyOptions cfOptions =
                        new ColumnFamilyOptions().setDisableAutoCompactions(true);
                WriteOptions writeOptions = new WriteOptions().setDisableWAL(true);
                FlushOptions flushOptions = new FlushOptions().setWaitForFlush(true)) {

            List<ColumnFamilyDescriptor> descriptors =
                    Collections.singletonList(
                            new ColumnFamilyDescriptor(RocksDB.DEFAULT_COLUMN_FAMILY, cfOptions));
            List<ColumnFamilyHandle> handles = new ArrayList<>();

            List<String> createdLiveFiles;
            try (RocksDB db = RocksDB.open(dbOptions, "db", descriptors, handles)) {
                try {
                    for (int i = 0; i < sstCount; i++) {
                        byte[] k = String.format("key-%06d", i).getBytes(StandardCharsets.UTF_8);
                        byte[] v = String.format("val-%06d-payload", i).getBytes(StandardCharsets.UTF_8);
                        db.put(handles.get(0), writeOptions, k, v);
                        db.flush(flushOptions, handles.get(0));
                    }
                    db.getLiveFiles(true);
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        }

        // Phase 2: Simulate ReusableDataTransferStrategy restore into a fresh ForStFlinkFileSystem
        // where every SST is registered via FileStateHandle (its size is ALREADY known in memory!)
        java.nio.file.Path restoreLocal = Files.createDirectories(runDir.resolve("restore_local"));
        Files.createDirectories(restoreLocal.resolve("db_restored"));
        Path restoreLocalBase = new Path(restoreLocal.toAbsolutePath().toString());
        Path restoreDbVirtual = new Path(remoteBasePath, "db_restored");
        Files.createDirectories(remoteBase.resolve("db_restored"));

        CountingFileSystem restoreCountingFs =
                new CountingFileSystem(FileSystem.getLocalFileSystem());
        ForStFlinkFileSystem restoreFs =
                new ForStFlinkFileSystem(
                        restoreCountingFs,
                        remoteBasePath.toString(),
                        restoreLocalBase.toString(),
                        null);

        // Link all remote SSTs via HandleBackedMappingEntrySource (exact ReusableDataTransferStrategy path)
        // and copy non-SST metadata files (CURRENT, MANIFEST-*, OPTIONS-*) into restoreLocal
        int linkedSsts = 0;
        for (FileStatus st : writeFs.listStatus(dbPath)) {
            String name = st.getPath().getName();
            var entry = writeFs.getMappingEntry(st.getPath());
            if (entry == null || st.isDir()) {
                continue;
            }
            Path physical = entry.getSourcePath();
            Path target = new Path(restoreDbVirtual, name);
            if (name.endsWith(".sst")) {
                linkedSsts++;
                FileStateHandle handle = new FileStateHandle(physical, st.getLen());
                String key = handle.getStreamStateHandleID().toString();
                restoreFs.registerReusedRestoredFile(key, handle, target);
                restoreFs.link(key, target);
            } else {
                // Non-SST DB metadata (CURRENT, MANIFEST-*, OPTIONS-*)
                java.nio.file.Path srcLocal = java.nio.file.Path.of(physical.getPath());
                if (Files.isRegularFile(srcLocal)) {
                    java.nio.file.Path dstLocal =
                            restoreLocal.resolve("db_restored").resolve(name);
                    Files.copy(srcLocal, dstLocal);
                    Path dstLocalPath = new Path(dstLocal.toAbsolutePath().toString());
                    restoreFs.registerReusedRestoredFile(
                            dstLocalPath.toString(),
                            new FileStateHandle(dstLocalPath, Files.size(dstLocal)),
                            target);
                    restoreFs.link(dstLocalPath.toString(), target);
                }
            }
        }
        assertEquals(sstCount, linkedSsts, "Expected exact SST file count created on remote dir");

        // Reset counters right before DB::Open!
        restoreCountingFs.reset();

        long openGetFileStatus;
        long openExists;
        long openGets;
        long cpEndGetFileStatus;
        long cpEndExists;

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

            try (RocksDB db =
                    RocksDB.open(
                            openOpts,
                            "db_restored",
                            descriptors,
                            handles)) {
                try {
                    openGetFileStatus = restoreCountingFs.getFileStatusCount.get();
                    openExists = restoreCountingFs.existsCount.get();
                    openGets = restoreCountingFs.openCount.get();

                    // Sanity-check restored DB actually serves keys from the linked SSTs
                    byte[] got =
                            db.get(
                                    handles.get(0),
                                    "key-000000".getBytes(StandardCharsets.UTF_8));
                    assertEquals(
                            "val-000000-payload", new String(got, StandardCharsets.UTF_8));

                    // Measure checkpoint disableFileDeletions / enableFileDeletions(false)
                    restoreCountingFs.reset();
                    db.disableFileDeletions();
                    db.enableFileDeletions(false);
                    cpEndGetFileStatus = restoreCountingFs.getFileStatusCount.get();
                    cpEndExists = restoreCountingFs.existsCount.get();
                } finally {
                    handles.forEach(ColumnFamilyHandle::close);
                }
            }
        }

        return new StormMetrics(
                openGetFileStatus, openExists, openGets, cpEndGetFileStatus, cpEndExists);
    }

    private record StormMetrics(
            long openGetFileStatus,
            long openExists,
            long openGets,
            long cpEndGetFileStatus,
            long cpEndExists) {
        long openRemoteHeads() {
            return openGetFileStatus + openExists;
        }

        long checkpointEndRemoteHeads() {
            return cpEndGetFileStatus + cpEndExists;
        }
    }

    /** FileSystem spy counting every remote metadata & data call delegated by ForStFlinkFileSystem. */
    private static class CountingFileSystem extends FileSystem {
        private final FileSystem delegate;
        final AtomicLong getFileStatusCount = new AtomicLong();
        final AtomicLong existsCount = new AtomicLong();
        final AtomicLong listStatusCount = new AtomicLong();
        final AtomicLong openCount = new AtomicLong();
        final AtomicLong createCount = new AtomicLong();

        CountingFileSystem(FileSystem delegate) {
            this.delegate = delegate;
        }

        void reset() {
            getFileStatusCount.set(0);
            existsCount.set(0);
            listStatusCount.set(0);
            openCount.set(0);
            createCount.set(0);
        }

        @Override
        public Path getWorkingDirectory() {
            return delegate.getWorkingDirectory();
        }

        @Override
        public Path getHomeDirectory() {
            return delegate.getHomeDirectory();
        }

        @Override
        public URI getUri() {
            return delegate.getUri();
        }

        @Override
        public FileStatus getFileStatus(Path f) throws IOException {
            getFileStatusCount.incrementAndGet();
            return delegate.getFileStatus(f);
        }

        @Override
        public boolean exists(Path f) throws IOException {
            existsCount.incrementAndGet();
            return delegate.exists(f);
        }

        @Override
        public BlockLocation[] getFileBlockLocations(FileStatus file, long start, long len)
                throws IOException {
            return delegate.getFileBlockLocations(file, start, len);
        }

        @Override
        public FSDataInputStream open(Path f, int bufferSize) throws IOException {
            openCount.incrementAndGet();
            return delegate.open(f, bufferSize);
        }

        @Override
        public FSDataInputStream open(Path f) throws IOException {
            openCount.incrementAndGet();
            return delegate.open(f);
        }

        @Override
        public FileStatus[] listStatus(Path f) throws IOException {
            listStatusCount.incrementAndGet();
            return delegate.listStatus(f);
        }

        @Override
        public boolean delete(Path f, boolean recursive) throws IOException {
            return delegate.delete(f, recursive);
        }

        @Override
        public boolean mkdirs(Path f) throws IOException {
            return delegate.mkdirs(f);
        }

        @Override
        public FSDataOutputStream create(Path f, WriteMode overwriteMode) throws IOException {
            createCount.incrementAndGet();
            return delegate.create(f, overwriteMode);
        }

        @Override
        public boolean rename(Path src, Path dst) throws IOException {
            return delegate.rename(src, dst);
        }

        @Override
        public boolean isDistributedFS() {
            return true;
        }
    }
}
