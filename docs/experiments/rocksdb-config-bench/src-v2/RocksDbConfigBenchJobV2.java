import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.api.connector.source.Boundedness;
import org.apache.flink.api.connector.source.ReaderOutput;
import org.apache.flink.api.connector.source.Source;
import org.apache.flink.api.connector.source.SourceReader;
import org.apache.flink.api.connector.source.SourceReaderContext;
import org.apache.flink.api.connector.source.SourceSplit;
import org.apache.flink.api.connector.source.SplitEnumerator;
import org.apache.flink.api.connector.source.SplitEnumeratorContext;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;

/**
 * Unified Flink 2.0 RocksDB config benchmark job.
 *
 * Modes:
 *   normal - writes `keys` compressible JSON-like payloads (`passes` overwrite passes to create real LSM
 *            compaction debt), then probes `missReads` non-existent keys to time Bloom-filter miss latency,
 *            then stays alive idle for disk/checkpoint inspection.
 *   load   - writes `keys` compressible payloads (1 pass), then stays alive idle for rescale checkpoints.
 *   idle   - stays alive idle without mutating state (for pure rescale restore measurement).
 */
public class RocksDbConfigBenchJobV2 {

    public static void main(String[] args) throws Exception {
        Map<String, String> params = parseArgs(args);
        int parallelism = Integer.parseInt(params.getOrDefault("parallelism", "2"));
        int maxParallelism = Integer.parseInt(params.getOrDefault("maxParallelism", "128"));
        int keys = Integer.parseInt(params.getOrDefault("keys", "120000"));
        int passes = Integer.parseInt(params.getOrDefault("passes", "3"));
        int missReads = Integer.parseInt(params.getOrDefault("missReads", "20000"));
        String mode = params.getOrDefault("mode", "normal");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.setMaxParallelism(maxParallelism);
        env.enableCheckpointing(120_000L);

        env.fromSource(
                        new BenchSource(keys, passes, missReads, mode),
                        WatermarkStrategy.noWatermarks(),
                        "bench-source")
                .returns(Types.LONG)
                .uid("bench-source-" + mode)
                .keyBy(v -> (int) (v & 0x7FFFFFFFL))
                .process(new StateBenchFunction(keys, missReads))
                .name("rocksdb-bench-op")
                .uid("rocksdb-bench-op")
                .sinkTo(new DiscardingSink<>())
                .name("discard-sink")
                .uid("discard-sink");

        env.execute("RocksDB Config Bench V2 (" + mode + ", P=" + parallelism + ")");
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> map = new HashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            String k = args[i].startsWith("--") ? args[i].substring(2) : args[i];
            map.put(k, args[i + 1]);
        }
        return map;
    }

    public static class SubSplit implements SourceSplit {
        final int sub;
        final int numSubs;

        public SubSplit(int sub, int numSubs) {
            this.sub = sub;
            this.numSubs = numSubs;
        }

        @Override
        public String splitId() {
            return sub + "/" + numSubs;
        }
    }

    public static class SubSplitSerializer implements SimpleVersionedSerializer<SubSplit> {
        @Override
        public int getVersion() {
            return 1;
        }

        @Override
        public byte[] serialize(SubSplit obj) {
            return ByteBuffer.allocate(8).putInt(obj.sub).putInt(obj.numSubs).array();
        }

        @Override
        public SubSplit deserialize(int version, byte[] serialized) {
            ByteBuffer bb = ByteBuffer.wrap(serialized);
            return new SubSplit(bb.getInt(), bb.getInt());
        }
    }

    public static class VoidSerializer implements SimpleVersionedSerializer<Void> {
        @Override
        public int getVersion() {
            return 1;
        }

        @Override
        public byte[] serialize(Void obj) {
            return new byte[0];
        }

        @Override
        public Void deserialize(int version, byte[] serialized) {
            return null;
        }
    }

    /**
     * Emits packed longs:
     *   bit 62 == 0 -> WRITE key=(val & 0x7FFFFFFF), pass=(val >>> 32)
     *   bit 62 == 1 -> READ_MISS probe key=(val & 0x7FFFFFFF)
     *   bit 61 == 1 -> SENTINEL (emit timing summary)
     */
    public static class BenchSource implements Source<Long, SubSplit, Void> {
        private final int totalKeys;
        private final int passes;
        private final int missReads;
        private final String mode;

        public BenchSource(int totalKeys, int passes, int missReads, String mode) {
            this.totalKeys = totalKeys;
            this.passes = passes;
            this.missReads = missReads;
            this.mode = mode;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.CONTINUOUS_UNBOUNDED;
        }

        @Override
        public SplitEnumerator<SubSplit, Void> createEnumerator(SplitEnumeratorContext<SubSplit> ctx) {
            return new SplitEnumerator<SubSplit, Void>() {
                @Override
                public void start() {}

                @Override
                public void handleSplitRequest(int subtaskId, String requesterHostname) {}

                @Override
                public void addSplitsBack(List<SubSplit> splits, int subtaskId) {}

                @Override
                public void addReader(int subtaskId) {
                    ctx.assignSplit(new SubSplit(subtaskId, ctx.currentParallelism()), subtaskId);
                }

                @Override
                public Void snapshotState(long checkpointId) {
                    return null;
                }

                @Override
                public void close() {}
            };
        }

        @Override
        public SplitEnumerator<SubSplit, Void> restoreEnumerator(
                SplitEnumeratorContext<SubSplit> ctx, Void checkpoint) {
            return createEnumerator(ctx);
        }

        @Override
        public SimpleVersionedSerializer<SubSplit> getSplitSerializer() {
            return new SubSplitSerializer();
        }

        @Override
        public SimpleVersionedSerializer<Void> getEnumeratorCheckpointSerializer() {
            return new VoidSerializer();
        }

        @Override
        public SourceReader<Long, SubSplit> createReader(SourceReaderContext ctx) {
            return new SourceReader<Long, SubSplit>() {
                private int sub = -1;
                private int stride = 1;
                private int curPass = 0;
                private int nextKey = 0;
                private int missIdx = 0;
                private int phase = 0; // 0=write, 1=miss-read, 2=done
                private boolean assigned = false;
                private boolean donePrinted = false;
                private final CompletableFuture<Void> readyFuture = new CompletableFuture<>();
                private final CompletableFuture<Void> idleFuture = new CompletableFuture<>();

                @Override
                public void start() {}

                @Override
                public InputStatus pollNext(ReaderOutput<Long> output) {
                    if (!assigned) {
                        return InputStatus.NOTHING_AVAILABLE;
                    }
                    if ("idle".equals(mode)) {
                        if (!donePrinted) {
                            donePrinted = true;
                            System.out.println("IDLE_READY subtask=" + ctx.getIndexOfSubtask());
                        }
                        return InputStatus.NOTHING_AVAILABLE;
                    }

                    int effectivePasses = "load".equals(mode) ? 1 : passes;
                    if (phase == 0) {
                        int count = 0;
                        while (count < 256 && curPass < effectivePasses) {
                            if (nextKey < totalKeys) {
                                long packed = (((long) curPass) << 32) | (nextKey & 0x7FFFFFFFL);
                                output.collect(packed);
                                nextKey += stride;
                                count++;
                            } else {
                                curPass++;
                                nextKey = sub;
                            }
                        }
                        if (curPass >= effectivePasses) {
                            phase = "normal".equals(mode) ? 1 : 2;
                            missIdx = sub;
                        }
                        return InputStatus.MORE_AVAILABLE;
                    }

                    if (phase == 1) {
                        int count = 0;
                        while (count < 256 && missIdx < missReads) {
                            // Keys >= totalKeys never exist in RocksDB -> guaranteed miss!
                            int missKey = totalKeys + 1_000_000 + missIdx;
                            long packed = (1L << 62) | (missKey & 0x7FFFFFFFL);
                            output.collect(packed);
                            missIdx += stride;
                            count++;
                        }
                        if (missIdx >= missReads) {
                            // Emit enough distinct sentinel keys so every subtask prints OP_BENCH_DONE once
                            if (sub == 0) {
                                for (int s = 0; s < 128; s++) {
                                    output.collect((1L << 61) | (s & 0x7FFFFFFFL));
                                }
                            }
                            phase = 2;
                        }
                        return InputStatus.MORE_AVAILABLE;
                    }

                    if (!donePrinted) {
                        donePrinted = true;
                        System.out.println("SOURCE_DONE subtask=" + ctx.getIndexOfSubtask() + " mode=" + mode);
                    }
                    return InputStatus.NOTHING_AVAILABLE;
                }

                @Override
                public List<SubSplit> snapshotState(long checkpointId) {
                    return Collections.emptyList();
                }

                @Override
                public CompletableFuture<Void> isAvailable() {
                    if (!assigned) {
                        return readyFuture;
                    }
                    if (!"idle".equals(mode) && phase < 2) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return idleFuture;
                }

                @Override
                public void addSplits(List<SubSplit> splits) {
                    if (!splits.isEmpty()) {
                        SubSplit s = splits.get(0);
                        sub = s.sub;
                        stride = s.numSubs;
                        nextKey = sub;
                        assigned = true;
                        readyFuture.complete(null);
                    }
                }

                @Override
                public void notifyNoMoreSplits() {}

                @Override
                public void close() {}
            };
        }
    }

    public static class StateBenchFunction extends KeyedProcessFunction<Integer, Long, Void> {
        private final int totalKeys;
        private final int missReads;
        private transient ValueState<byte[]> payloadState;
        private transient long writeStartMs;
        private transient long writeEndMs;
        private transient long missStartNs;
        private transient long missCount;
        private transient long missTotalNs;
        private transient long writeCount;
        private transient boolean sentinelPrinted;

        // Realistic ~1 KB structured JSON template (~65% compressible under ZSTD, ~45% under Snappy)
        private static final byte[] JSON_PREFIX =
                ("{\"event_type\":\"order_state_update\",\"region\":\"us-east-1\",\"currency\":\"USD\","
                        + "\"status\":\"PROCESSING\",\"merchant_tier\":\"enterprise\",\"flags\":{\"fraud_checked\":true,"
                        + "\"retryable\":false,\"priority\":\"high\"},\"attributes\":{\"channel\":\"web_checkout\","
                        + "\"source\":\"kafka_orders_v3\",\"schema_version\":\"2.4.0\",\"notes\":\"standard_order_processing_pipeline_metadata_block_padding_to_1kb_realistic_json_record\"},\"payload\":\"")
                        .getBytes(StandardCharsets.UTF_8);

        public StateBenchFunction(int totalKeys, int missReads) {
            this.totalKeys = totalKeys;
            this.missReads = missReads;
        }

        @Override
        public void open(OpenContext openContext) {
            ValueStateDescriptor<byte[]> desc = new ValueStateDescriptor<>(
                    "payload", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);
            payloadState = getRuntimeContext().getState(desc);
            writeStartMs = 0L;
            writeEndMs = 0L;
            missStartNs = 0L;
            missCount = 0L;
            missTotalNs = 0L;
            writeCount = 0L;
            sentinelPrinted = false;
        }

        @Override
        public void processElement(Long packed, Context ctx, Collector<Void> out) throws Exception {
            boolean isMiss = (packed & (1L << 62)) != 0;
            boolean isSentinel = (packed & (1L << 61)) != 0;
            int key = (int) (packed & 0x7FFFFFFFL);

            if (isSentinel) {
                if (sentinelPrinted) {
                    return;
                }
                sentinelPrinted = true;
                long writeMs = writeEndMs > writeStartMs ? (writeEndMs - writeStartMs) : 0L;
                double missMs = missTotalNs / 1_000_000.0;
                System.out.printf(
                        "OP_BENCH_DONE subtask=%d writes=%d writeMs=%d misses=%d missMs=%.2f%n",
                        getRuntimeContext().getTaskInfo().getIndexOfThisSubtask(),
                        writeCount,
                        writeMs,
                        missCount,
                        missMs);
                return;
            }

            if (isMiss) {
                long t0 = System.nanoTime();
                byte[] v = payloadState.value();
                missTotalNs += (System.nanoTime() - t0);
                missCount++;
                if (v != null) {
                    throw new IllegalStateException("Expected miss for key " + key);
                }
                return;
            }

            if (writeStartMs == 0L) {
                writeStartMs = System.currentTimeMillis();
            }
            int pass = (int) ((packed >>> 32) & 0xFFFFL);
            // Build ~1024 B realistic JSON record: ~350B repeated schema + ~400B semi-compressible + ~250B unique hex
            byte[] buf = new byte[1024];
            System.arraycopy(JSON_PREFIX, 0, buf, 0, JSON_PREFIX.length);
            SplittableRandom rng = new SplittableRandom(0x9E3779B97F4A7C15L * (key + 1L) + pass * 17L);
            int pos = JSON_PREFIX.length;
            // Semi-structured compressible middle (ASCII letters a-p -> ~4 bits/byte)
            for (int i = 0; i < 400 && pos < 1020; i++, pos++) {
                buf[pos] = (byte) ('a' + (rng.nextInt(8)));
            }
            // Unique hex suffix so RocksDB cannot deduplicate blocks across keys
            while (pos < 1022) {
                int nib = rng.nextInt(16);
                buf[pos++] = (byte) (nib < 10 ? ('0' + nib) : ('a' + nib - 10));
            }
            buf[1022] = '"';
            buf[1023] = '}';
            payloadState.update(buf);
            writeCount++;
            writeEndMs = System.currentTimeMillis();
        }
    }
}
