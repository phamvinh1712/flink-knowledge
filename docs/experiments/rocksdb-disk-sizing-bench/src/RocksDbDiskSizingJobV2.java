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
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.v2.DiscardingSink;
import org.apache.flink.util.Collector;

import java.nio.ByteBuffer;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.SplittableRandom;
import java.util.concurrent.CompletableFuture;

/**
 * Pure Flink 2.0 FLIP-27 RocksDB disk-sizing benchmark job (zero deprecated Flink 1.x APIs).
 */
public class RocksDbDiskSizingJobV2 {

    public static void main(String[] args) throws Exception {
        Map<String, String> params = parseArgs(args);
        int parallelism = Integer.parseInt(params.getOrDefault("parallelism", "6"));
        int maxParallelism = Integer.parseInt(params.getOrDefault("maxParallelism", "128"));
        int keys = Integer.parseInt(params.getOrDefault("keys", "240000"));
        int valueBytes = Integer.parseInt(params.getOrDefault("valueBytes", "1024"));
        String mode = params.getOrDefault("mode", "load");

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.setMaxParallelism(maxParallelism);
        env.enableCheckpointing(60_000L);

        env.fromSource(
                        new KeySource(keys, mode),
                        WatermarkStrategy.noWatermarks(),
                        "key-emitter")
                .returns(Types.INT)
                .uid("key-emitter-" + mode)
                .keyBy(k -> k)
                .process(new PayloadStateFunction(valueBytes))
                .name("rocksdb-state-op")
                .uid("rocksdb-state-op")
                .sinkTo(new DiscardingSink<>())
                .name("discard-sink")
                .uid("discard-sink");

        env.execute("RocksDB Disk Sizing Bench V2 (" + mode + ", P=" + parallelism + ")");
    }

    private static Map<String, String> parseArgs(String[] args) {
        Map<String, String> map = new HashMap<>();
        for (int i = 0; i + 1 < args.length; i += 2) {
            String k = args[i].startsWith("--") ? args[i].substring(2) : args[i];
            map.put(k, args[i + 1]);
        }
        return map;
    }

    public static class EmptySplit implements SourceSplit {
        private final int sub;
        private final int numSubs;

        public EmptySplit(int sub, int numSubs) {
            this.sub = sub;
            this.numSubs = numSubs;
        }

        @Override
        public String splitId() {
            return sub + "/" + numSubs;
        }
    }

    public static class EmptySplitSerializer implements SimpleVersionedSerializer<EmptySplit> {
        @Override
        public int getVersion() {
            return 1;
        }

        @Override
        public byte[] serialize(EmptySplit obj) {
            return ByteBuffer.allocate(8).putInt(obj.sub).putInt(obj.numSubs).array();
        }

        @Override
        public EmptySplit deserialize(int version, byte[] serialized) {
            ByteBuffer bb = ByteBuffer.wrap(serialized);
            return new EmptySplit(bb.getInt(), bb.getInt());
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

    public static class KeySource implements Source<Integer, EmptySplit, Void> {
        private final int totalKeys;
        private final String mode;

        public KeySource(int totalKeys, String mode) {
            this.totalKeys = totalKeys;
            this.mode = mode;
        }

        @Override
        public Boundedness getBoundedness() {
            return Boundedness.CONTINUOUS_UNBOUNDED;
        }

        @Override
        public SplitEnumerator<EmptySplit, Void> createEnumerator(
                SplitEnumeratorContext<EmptySplit> ctx) {
            return new SplitEnumerator<EmptySplit, Void>() {
                @Override
                public void start() {}

                @Override
                public void handleSplitRequest(int subtaskId, String requesterHostname) {}

                @Override
                public void addSplitsBack(List<EmptySplit> splits, int subtaskId) {}

                @Override
                public void addReader(int subtaskId) {
                    ctx.assignSplit(new EmptySplit(subtaskId, ctx.currentParallelism()), subtaskId);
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
        public SplitEnumerator<EmptySplit, Void> restoreEnumerator(
                SplitEnumeratorContext<EmptySplit> ctx, Void checkpoint) {
            return createEnumerator(ctx);
        }

        @Override
        public SimpleVersionedSerializer<EmptySplit> getSplitSerializer() {
            return new EmptySplitSerializer();
        }

        @Override
        public SimpleVersionedSerializer<Void> getEnumeratorCheckpointSerializer() {
            return new VoidSerializer();
        }

        @Override
        public SourceReader<Integer, EmptySplit> createReader(SourceReaderContext ctx) {
            return new SourceReader<Integer, EmptySplit>() {
                private int nextKey = -1;
                private int stride = 1;
                private boolean assigned = false;
                private boolean donePrinted = false;
                private final CompletableFuture<Void> readyFuture = new CompletableFuture<>();
                private final CompletableFuture<Void> idleFuture = new CompletableFuture<>();

                @Override
                public void start() {}

                @Override
                public InputStatus pollNext(ReaderOutput<Integer> output) {
                    if (!assigned) {
                        return InputStatus.NOTHING_AVAILABLE;
                    }
                    if (!"load".equals(mode)) {
                        if (!donePrinted) {
                            donePrinted = true;
                            System.out.println("IDLE_READY subtask=" + ctx.getIndexOfSubtask());
                        }
                        return InputStatus.NOTHING_AVAILABLE;
                    }
                    if (nextKey < totalKeys) {
                        int batchEnd = Math.min(totalKeys, nextKey + stride * 256);
                        while (nextKey < batchEnd) {
                            output.collect(nextKey);
                            nextKey += stride;
                        }
                        return InputStatus.MORE_AVAILABLE;
                    }
                    if (!donePrinted) {
                        donePrinted = true;
                        System.out.println("LOAD_DONE subtask=" + ctx.getIndexOfSubtask() + " totalKeys=" + totalKeys);
                    }
                    return InputStatus.NOTHING_AVAILABLE;
                }

                @Override
                public List<EmptySplit> snapshotState(long checkpointId) {
                    return Collections.emptyList();
                }

                @Override
                public CompletableFuture<Void> isAvailable() {
                    if (!assigned) {
                        return readyFuture;
                    }
                    if ("load".equals(mode) && nextKey < totalKeys) {
                        return CompletableFuture.completedFuture(null);
                    }
                    return idleFuture;
                }

                @Override
                public void addSplits(List<EmptySplit> splits) {
                    if (!splits.isEmpty()) {
                        EmptySplit s = splits.get(0);
                        nextKey = s.sub;
                        stride = s.numSubs;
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

    public static class PayloadStateFunction extends KeyedProcessFunction<Integer, Integer, Void> {
        private final int valueBytes;
        private transient ValueState<byte[]> payloadState;
        private transient byte[] buf;

        public PayloadStateFunction(int valueBytes) {
            this.valueBytes = valueBytes;
        }

        @Override
        public void open(OpenContext openContext) {
            ValueStateDescriptor<byte[]> desc = new ValueStateDescriptor<>(
                    "payload", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);
            payloadState = getRuntimeContext().getState(desc);
            buf = new byte[valueBytes];
        }

        @Override
        public void processElement(Integer key, Context ctx, Collector<Void> out) throws Exception {
            SplittableRandom keyRng = new SplittableRandom(0x9E3779B97F4A7C15L * (key + 1L));
            keyRng.nextBytes(buf);
            payloadState.update(buf);
        }
    }
}
