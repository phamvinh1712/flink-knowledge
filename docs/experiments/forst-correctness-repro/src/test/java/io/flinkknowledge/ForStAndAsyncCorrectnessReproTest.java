package io.flinkknowledge;

import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.FSDataOutputStream;
import org.apache.flink.core.fs.FileSystem;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.asyncprocessing.KeyAccountingUnit;
import org.apache.flink.runtime.state.filesystem.FileStateHandle;
import org.apache.flink.state.forst.fs.ForStFlinkFileSystem;
import org.apache.flink.state.forst.fs.cache.CachedDataInputStream;
import org.apache.flink.state.forst.fs.cache.CachedDataOutputStream;
import org.apache.flink.state.forst.fs.cache.FileBasedCache;
import org.apache.flink.state.forst.fs.cache.SizeBasedCacheLimitPolicy;
import org.apache.flink.streaming.api.operators.AbstractStreamOperator;
import org.apache.flink.streaming.runtime.operators.asyncprocessing.AsyncKeyOrderedProcessing;
import org.apache.flink.streaming.runtime.operators.asyncprocessing.AsyncKeyOrderedProcessingOperator;
import org.apache.flink.streaming.runtime.operators.asyncprocessing.ElementOrder;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;
import org.apache.flink.util.function.ThrowingConsumer;
import org.apache.flink.util.function.ThrowingRunnable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Deterministic JUnit 5 reproducers proving live correctness and data-loss flaws in
 * Apache Flink 2.4.0 (ForStDB & Async State Processing).
 */
class ForStAndAsyncCorrectnessReproTest {

    // -------------------------------------------------------------------------
    // Repro 1A: CachedDataOutputStream.close() publishes EntryStatus.LOADED into
    // FileBasedCache BEFORE closing/flushing cacheOutputStream. If close() throws
    // (e.g., disk full), a 0-byte / truncated file remains published as LOADED!
    // -------------------------------------------------------------------------
    @Test
    void repro1a_cachedOutputStreamPublishesCorruptFileWhenCacheCloseFails(@TempDir java.nio.file.Path tmp)
            throws Exception {
        java.nio.file.Path remoteDir = Files.createDirectory(tmp.resolve("remote"));
        java.nio.file.Path cacheDir = Files.createDirectory(tmp.resolve("cache"));

        FileSystem localFs = FileSystem.getLocalFileSystem();
        Path remotePath = new Path(remoteDir.resolve("000001.sst").toUri());
        Path cachePath = new Path(cacheDir.resolve("000001.sst").toUri());

        byte[] expectedPayload = "VALID-REMOTE-SST-BYTES-1234567890".getBytes(StandardCharsets.UTF_8);

        // Simulate a buffered local cache stream that fails on close() before flushing bytes to disk.
        FSDataOutputStream originOut = localFs.create(remotePath, FileSystem.WriteMode.OVERWRITE);
        FSDataOutputStream realCacheOut = localFs.create(cachePath, FileSystem.WriteMode.OVERWRITE);
        FSDataOutputStream failingBufferedCacheOut = new BufferingFailingCloseStream(realCacheOut);

        try (FileBasedCache cache =
                new FileBasedCache(
                        new Configuration(),
                        new SizeBasedCacheLimitPolicy(10 * 1024 * 1024, 1024 * 1024),
                        localFs,
                        new Path(cacheDir.toUri()),
                        null)) {

            CachedDataOutputStream cachedOut =
                    new CachedDataOutputStream(
                            remotePath, cachePath, originOut, failingBufferedCacheOut, cache);
            cachedOut.write(expectedPayload);

            // CachedDataOutputStream.close() calls putIntoCache(size) BEFORE cacheOutputStream.close()!
            assertThrows(IOException.class, cachedOut::close);

            // Remote file has all valid bytes, while local cache file is 0 bytes (never flushed).
            assertEquals(expectedPayload.length, Files.size(remoteDir.resolve("000001.sst")));
            assertEquals(0L, Files.size(cacheDir.resolve("000001.sst")));

            // BUG: FileBasedCache STILL serves the 0-byte corrupted local cache entry as LOADED!
            try (CachedDataInputStream in =
                    cache.open(remotePath, localFs.open(remotePath))) {
                assertNotNull(in, "Bug: failed cache file was still published into FileBasedCache");
                byte[] readBuf = new byte[expectedPayload.length];
                int n = in.read(readBuf);
                assertEquals(
                        -1,
                        n,
                        "BUG REPRODUCED: reader got EOF (0 bytes) from corrupted local cache instead of "
                                + expectedPayload.length
                                + " valid remote bytes");
            }
        }
    }

    // -------------------------------------------------------------------------
    // Repro 1B: Concurrent reader race during CachedDataOutputStream.close()
    // Reader observes EntryStatus.LOADED BEFORE cacheOutputStream.close() flushes!
    // -------------------------------------------------------------------------
    @Test
    void repro1b_concurrentReaderSeesTruncatedLocalFileBeforeCacheCloseCompletes(
            @TempDir java.nio.file.Path tmp) throws Exception {
        java.nio.file.Path remoteDir = Files.createDirectory(tmp.resolve("remote"));
        java.nio.file.Path cacheDir = Files.createDirectory(tmp.resolve("cache"));

        FileSystem localFs = FileSystem.getLocalFileSystem();
        Path remotePath = new Path(remoteDir.resolve("000002.sst").toUri());
        Path cachePath = new Path(cacheDir.resolve("000002.sst").toUri());

        byte[] expectedPayload = "CONCURRENT-SST-PAYLOAD-ABCDEF".getBytes(StandardCharsets.UTF_8);

        CountDownLatch enteredCacheClose = new CountDownLatch(1);
        CountDownLatch allowCacheFlush = new CountDownLatch(1);

        FSDataOutputStream originOut = localFs.create(remotePath, FileSystem.WriteMode.OVERWRITE);
        FSDataOutputStream realCacheOut = localFs.create(cachePath, FileSystem.WriteMode.OVERWRITE);
        FSDataOutputStream delayedFlushCacheOut =
                new DelayedFlushOnCloseStream(realCacheOut, enteredCacheClose, allowCacheFlush);

        ExecutorService pool = Executors.newSingleThreadExecutor();
        try (FileBasedCache cache =
                new FileBasedCache(
                        new Configuration(),
                        new SizeBasedCacheLimitPolicy(10 * 1024 * 1024, 1024 * 1024),
                        localFs,
                        new Path(cacheDir.toUri()),
                        null)) {

            CachedDataOutputStream cachedOut =
                    new CachedDataOutputStream(
                            remotePath, cachePath, originOut, delayedFlushCacheOut, cache);
            cachedOut.write(expectedPayload);

            Future<?> closeFuture =
                    pool.submit(
                            () -> {
                                try {
                                    cachedOut.close();
                                } catch (IOException e) {
                                    throw new RuntimeException(e);
                                }
                            });

            // Wait until putIntoCache(size) has ALREADY run and close() is paused before flush!
            assertTrue(enteredCacheClose.await(5, TimeUnit.SECONDS));

            // Concurrent reader hits FileBasedCache and gets a truncated 0-byte read!
            try (CachedDataInputStream in = cache.open(remotePath, localFs.open(remotePath))) {
                assertNotNull(in, "Bug: entry is already visible as LOADED before close() finished");
                int firstRead = in.read(new byte[expectedPayload.length]);
                assertEquals(
                        -1,
                        firstRead,
                        "BUG REPRODUCED: concurrent reader observed EOF/truncated cache file before flush");
            } finally {
                allowCacheFlush.countDown();
            }

            closeFuture.get(5, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
    }

    // -------------------------------------------------------------------------
    // Repro 2A: AsyncKeyOrderedProcessing.makeRecordProcessor (RECORD_ORDER)
    // captures the mutable StreamRecord reference in a deferred lambda without
    // copying. Under pipeline.object-reuse (ChainingOutput), mutating the reused
    // record/payload silently drops Record 1 and processes Record 2 TWICE!
    // -------------------------------------------------------------------------
    @Test
    void repro2a_asyncRecordOrderSilentlyOverwritesReusedRecord() throws Exception {
        List<ThrowingRunnable<Exception>> deferredQueue = new ArrayList<>();
        List<String> processedPayloads = new ArrayList<>();

        // Minimal operator stub exposing the exact RECORD_ORDER behavior of
        // AsyncKeyOrderedProcessing.makeRecordProcessor().
        AsyncKeyOrderedProcessingOperator stubOperator =
                new StubAsyncOperator(deferredQueue);

        ThrowingConsumer<StreamRecord<MutableValue>, Exception> recordProcessor =
                AsyncKeyOrderedProcessing.makeRecordProcessor(
                        stubOperator,
                        v -> v.key,
                        rec -> processedPayloads.add(rec.getValue().key + ":" + rec.getValue().payload));

        // Simulate ChainingOutput with pipeline.object-reuse = true (reusing object & StreamRecord)
        MutableValue reusedValue = new MutableValue("k1", "FIRST");
        StreamRecord<MutableValue> reusedRecord = new StreamRecord<>(reusedValue);

        // Record 1 enters operator -> deferred into callback queue (key k1 is in-flight)
        recordProcessor.accept(reusedRecord);

        // Upstream operator reuses the same MutableValue/StreamRecord for Record 2
        reusedValue.payload = "SECOND";
        reusedRecord.replace(reusedValue);

        // Record 2 enters operator -> also queued
        recordProcessor.accept(reusedRecord);

        // Now AEC drains the deferred callbacks
        for (ThrowingRunnable<Exception> cb : deferredQueue) {
            cb.run();
        }

        // BUG REPRODUCED: "k1:FIRST" was SILENTLY LOST and "k1:SECOND" was processed TWICE!
        assertEquals(List.of("k1:SECOND", "k1:SECOND"), processedPayloads);
    }

    // -------------------------------------------------------------------------
    // Repro 2B: KeyAccountingUnit breaks when a reused mutable key is mutated
    // in-place while in-flight (throws IllegalStateException & leaks key lock).
    // -------------------------------------------------------------------------
    @Test
    void repro2b_keyAccountingUnitBreaksAndLeaksLockOnMutableReusedKey() {
        KeyAccountingUnit<MutableKey> kau = new KeyAccountingUnit<>(16);
        MutableKey reusedKey = new MutableKey("key-A");
        Object record1 = new Object();

        assertTrue(kau.occupy(record1, reusedKey));
        assertEquals(1, kau.occupiedCount());

        // Chained upstream mutates the reused key before record1 finishes async I/O
        reusedKey.id = "key-B";

        // BUG REPRODUCED: release() fails to find mutated key in ConcurrentHashMap -> throws ISE
        assertThrows(IllegalStateException.class, () -> kau.release(record1, reusedKey));

        // Even worse: the original entry remains permanently leaked in the map!
        assertEquals(1, kau.occupiedCount());
    }

    // -------------------------------------------------------------------------
    // Repro 3: ForStFlinkFileSystem.giveUpOwnership() irreversibly sets NOT_OWNED.
    // On checkpoint abort + later compaction delete, physical SST is orphaned forever;
    // conversely, if JM deletes the physical SST while live, ForSt read fails with FNFE.
    // -------------------------------------------------------------------------
    @Test
    void repro3_giveUpOwnershipCausesOrphanedSstAndLiveReadFailure(@TempDir java.nio.file.Path tmp)
            throws Exception {
        java.nio.file.Path remoteBase = Files.createDirectory(tmp.resolve("remote-dfs"));
        java.nio.file.Path localBase = Files.createDirectory(tmp.resolve("local-tm"));

        FileSystem localFs = FileSystem.getLocalFileSystem();
        try (ForStFlinkFileSystem forStFs =
                new ForStFlinkFileSystem(
                        localFs, remoteBase.toUri().toString(), localBase.toUri().toString(), null)) {

            // 1. Create an SST file through ForStFlinkFileSystem
            Path logicalSst = new Path(remoteBase.resolve("000010.sst").toUri());
            try (FSDataOutputStream out = forStFs.create(logicalSst, FileSystem.WriteMode.OVERWRITE)) {
                out.write("SST-DATA".getBytes(StandardCharsets.UTF_8));
            }
            Path physicalRemotePath = forStFs.getMappingEntry(logicalSst).getSourcePath();
            assertNotNull(physicalRemotePath);
            assertTrue(localFs.exists(physicalRemotePath));

            // 2. ReusableDataTransferStrategy.reuseFileToCheckpoint() calls giveUpOwnership()
            FileStateHandle handle =
                    new FileStateHandle(physicalRemotePath, localFs.getFileStatus(physicalRemotePath).getLen());
            forStFs.giveUpOwnership(logicalSst, handle);

            // Case A: Checkpoint aborts (JM never tracks handle) and RocksDB compacts/deletes SST.
            // Mapping is removed, but physical remote SST is NEVER deleted -> permanent orphan leak!
            assertTrue(forStFs.delete(logicalSst, false));
            assertNull(forStFs.getMappingEntry(logicalSst));
            assertTrue(
                    localFs.exists(physicalRemotePath),
                    "BUG REPRODUCED: physical SST remains orphaned after ForSt delete because ownership is irreversibly NOT_OWNED");

            // Case B: Create a second SST, giveUpOwnership to JM, then simulate JM deleting it
            // while ForSt still holds it open in its LSM tree -> live read fails!
            Path logicalSst2 = new Path(remoteBase.resolve("000011.sst").toUri());
            try (FSDataOutputStream out = forStFs.create(logicalSst2, FileSystem.WriteMode.OVERWRITE)) {
                out.write("LIVE-SST-DATA".getBytes(StandardCharsets.UTF_8));
            }
            Path physicalRemotePath2 = forStFs.getMappingEntry(logicalSst2).getSourcePath();
            FileStateHandle handle2 =
                    new FileStateHandle(
                            physicalRemotePath2, localFs.getFileStatus(physicalRemotePath2).getLen());
            forStFs.giveUpOwnership(logicalSst2, handle2);

            // Simulate JM SharedStateRegistry discarding the checkpoint and deleting the remote SST
            assertTrue(localFs.delete(physicalRemotePath2, false));

            // ForSt still thinks logicalSst2 exists in its mapping table -> live open/read fails!
            assertNotNull(forStFs.getMappingEntry(logicalSst2));
            assertThrows(IOException.class, () -> {
                try (var in = forStFs.open(logicalSst2)) {
                    in.read();
                }
            });
        }
    }

    // --- Test helpers ---

    static final class MutableValue {
        String key;
        String payload;

        MutableValue(String key, String payload) {
            this.key = key;
            this.payload = payload;
        }
    }

    static final class MutableKey {
        String id;

        MutableKey(String id) {
            this.id = id;
        }

        @Override
        public boolean equals(Object o) {
            return (o instanceof MutableKey other) && Objects.equals(this.id, other.id);
        }

        @Override
        public int hashCode() {
            return Objects.hashCode(id);
        }
    }

    static final class BufferingFailingCloseStream extends FSDataOutputStream {
        private final FSDataOutputStream delegate;
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();

        BufferingFailingCloseStream(FSDataOutputStream delegate) {
            this.delegate = delegate;
        }

        @Override
        public long getPos() {
            return buffer.size();
        }

        @Override
        public void write(int b) {
            buffer.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) {
            buffer.write(b, off, len);
        }

        @Override
        public void flush() {}

        @Override
        public void sync() {}

        @Override
        public void close() throws IOException {
            delegate.close();
            throw new IOException("Simulated local disk full on cacheOutputStream.close()");
        }
    }

    static final class DelayedFlushOnCloseStream extends FSDataOutputStream {
        private final FSDataOutputStream delegate;
        private final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
        private final CountDownLatch enteredClose;
        private final CountDownLatch allowFlush;

        DelayedFlushOnCloseStream(
                FSDataOutputStream delegate,
                CountDownLatch enteredClose,
                CountDownLatch allowFlush) {
            this.delegate = delegate;
            this.enteredClose = enteredClose;
            this.allowFlush = allowFlush;
        }

        @Override
        public long getPos() {
            return buffer.size();
        }

        @Override
        public void write(int b) {
            buffer.write(b);
        }

        @Override
        public void write(byte[] b, int off, int len) {
            buffer.write(b, off, len);
        }

        @Override
        public void flush() {}

        @Override
        public void sync() {}

        @Override
        public void close() throws IOException {
            enteredClose.countDown();
            try {
                allowFlush.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            delegate.write(buffer.toByteArray());
            delegate.close();
        }
    }

    static final class StubAsyncOperator extends AbstractStreamOperator<Void>
            implements AsyncKeyOrderedProcessingOperator {
        private final List<ThrowingRunnable<Exception>> deferredQueue;

        StubAsyncOperator(List<ThrowingRunnable<Exception>> deferredQueue) {
            this.deferredQueue = deferredQueue;
        }

        @Override
        public boolean isAsyncKeyOrderedProcessingEnabled() {
            return true;
        }

        @Override
        public ElementOrder getElementOrder() {
            return ElementOrder.RECORD_ORDER;
        }

        @Override
        public <T> void setAsyncKeyedContextElement(
                StreamRecord<T> record, org.apache.flink.api.java.functions.KeySelector<T, ?> ks) {}

        @Override
        public void postProcessElement() {}

        @Override
        public void preserveRecordOrderAndProcess(ThrowingRunnable<Exception> processing) {
            deferredQueue.add(processing);
        }

        @Override
        public <K> void asyncProcessWithKey(K key, ThrowingRunnable<Exception> processing) {}

        @Override
        public <T> ThrowingConsumer<StreamRecord<T>, Exception> getRecordProcessor(int inputId) {
            throw new UnsupportedOperationException();
        }

        @Override
        public org.apache.flink.runtime.asyncprocessing.declare.DeclarationManager
                getDeclarationManager() {
            return null;
        }
    }
}
