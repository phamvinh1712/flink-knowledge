import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.contrib.streaming.state.ConfigurableRocksDBOptionsFactory;
import org.apache.flink.contrib.streaming.state.RocksDBOptionsFactory;

import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.DBOptions;
import org.rocksdb.SstPartitionerFixedPrefixFactory;

import java.util.Collection;

/**
 * Flink 1.20 RocksDBOptionsFactory to verify SstPartitionerFixedPrefixFactory(1) + use-delete-files-in-range
 * on Flink 1.20 (where incremental-restore-async-compact-after-rescale is hardcoded false).
 */
public class BenchOptionsFactoryV1 implements ConfigurableRocksDBOptionsFactory {
    private static final long serialVersionUID = 1L;

    @Override
    public DBOptions createDBOptions(
            DBOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
        return currentOptions;
    }

    @Override
    public ColumnFamilyOptions createColumnOptions(
            ColumnFamilyOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
        String prefixLen = System.getenv("BENCH_SST_PARTITIONER_PREFIX");
        if (prefixLen != null && !prefixLen.isEmpty()) {
            SstPartitionerFixedPrefixFactory factory =
                    new SstPartitionerFixedPrefixFactory(Long.parseLong(prefixLen));
            handlesToClose.add(factory);
            currentOptions.setSstPartitionerFactory(factory);
        }
        return currentOptions;
    }

    @Override
    public RocksDBOptionsFactory configure(ReadableConfig configuration) {
        return this;
    }
}
