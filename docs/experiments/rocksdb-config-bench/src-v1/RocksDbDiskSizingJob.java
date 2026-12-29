import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.PrimitiveArrayTypeInfo;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.sink.DiscardingSink;
import org.apache.flink.streaming.api.functions.source.RichParallelSourceFunction;
import org.apache.flink.util.Collector;

import java.util.SplittableRandom;

/**
 * Minimal RocksDB disk-sizing benchmark job (Flink 1.20).
 *
 * Modes:
 *   load  - populates `keys` distinct keys with incompressible `valueBytes` random payloads,
 *           then stays alive idle so checkpoints/savepoints and disk usage can be inspected.
 *   idle  - stays alive without mutating state (for measuring pure rescale restore disk usage).
 *   churn - continuously overwrites existing keys `0..keys-1` at `churnPerSec` keys/sec per subtask
 *           to measure compaction + savepoint hardlink/snapshot disk spikes.
 */
public class RocksDbDiskSizingJob {

    public static void main(String[] args) throws Exception {
        ParameterTool params = ParameterTool.fromArgs(args);
        int parallelism = params.getInt("parallelism", 6);
        int maxParallelism = params.getInt("maxParallelism", 128);
        int keys = params.getInt("keys", 240_000);
        int valueBytes = params.getInt("valueBytes", 1024);
        String mode = params.get("mode", "load");
        int churnPerSec = params.getInt("churnPerSec", 2000);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(parallelism);
        env.setMaxParallelism(maxParallelism);
        env.enableCheckpointing(60_000L, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setExternalizedCheckpointCleanup(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);

        DataStream<Integer> keyStream = env
                .addSource(new KeyEmitterSource(keys, mode, churnPerSec))
                .name("key-emitter")
                .uid("key-emitter");

        keyStream
                .keyBy(k -> k)
                .process(new PayloadStateFunction(valueBytes, mode))
                .name("rocksdb-state-op")
                .uid("rocksdb-state-op")
                .addSink(new DiscardingSink<>())
                .name("discard-sink")
                .uid("discard-sink");

        env.execute("RocksDB Disk Sizing Bench (" + mode + ", P=" + parallelism + ")");
    }

    public static class KeyEmitterSource extends RichParallelSourceFunction<Integer> {
        private final int totalKeys;
        private final String mode;
        private final int churnPerSec;
        private volatile boolean running = true;

        public KeyEmitterSource(int totalKeys, String mode, int churnPerSec) {
            this.totalKeys = totalKeys;
            this.mode = mode;
            this.churnPerSec = churnPerSec;
        }

        @Override
        public void run(SourceContext<Integer> ctx) throws Exception {
            int sub = getRuntimeContext().getIndexOfThisSubtask();
            int numSubs = getRuntimeContext().getNumberOfParallelSubtasks();

            if ("load".equals(mode)) {
                for (int k = sub; k < totalKeys && running; k += numSubs) {
                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(k);
                    }
                }
                System.out.println("LOAD_DONE subtask=" + sub + " totalKeys=" + totalKeys);
                while (running) {
                    Thread.sleep(1000);
                }
            } else if ("churn".equals(mode)) {
                SplittableRandom rng = new SplittableRandom(12345L + sub);
                int batchSize = Math.max(1, churnPerSec / 10);
                while (running) {
                    long start = System.currentTimeMillis();
                    for (int i = 0; i < batchSize && running; i++) {
                        int k = rng.nextInt(totalKeys);
                        synchronized (ctx.getCheckpointLock()) {
                            ctx.collect(k);
                        }
                    }
                    long elapsed = System.currentTimeMillis() - start;
                    if (elapsed < 100) {
                        Thread.sleep(100 - elapsed);
                    }
                }
            } else {
                // idle mode: keep job alive without mutating RocksDB state
                System.out.println("IDLE_READY subtask=" + sub);
                while (running) {
                    Thread.sleep(1000);
                }
            }
        }

        @Override
        public void cancel() {
            running = false;
        }
    }

    public static class PayloadStateFunction extends KeyedProcessFunction<Integer, Integer, Void> {
        private final int valueBytes;
        private final String mode;
        private transient ValueState<byte[]> payloadState;
        private transient SplittableRandom rng;
        private transient byte[] buf;

        public PayloadStateFunction(int valueBytes, String mode) {
            this.valueBytes = valueBytes;
            this.mode = mode;
        }

        @Override
        public void open(Configuration parameters) {
            ValueStateDescriptor<byte[]> desc = new ValueStateDescriptor<>(
                    "payload", PrimitiveArrayTypeInfo.BYTE_PRIMITIVE_ARRAY_TYPE_INFO);
            payloadState = getRuntimeContext().getState(desc);
            rng = new SplittableRandom(
                    System.nanoTime() ^ (getRuntimeContext().getIndexOfThisSubtask() * 31L));
            buf = new byte[valueBytes];
        }

        @Override
        public void processElement(Integer key, Context ctx, Collector<Void> out) throws Exception {
            if ("load".equals(mode)) {
                // Deterministic incompressible payload per key so SSTs cannot compress away
                SplittableRandom keyRng = new SplittableRandom(0x9E3779B97F4A7C15L * (key + 1L));
                keyRng.nextBytes(buf);
            } else {
                rng.nextBytes(buf);
            }
            payloadState.update(buf);
        }
    }
}
