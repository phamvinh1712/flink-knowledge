import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.state.rocksdb.ConfigurableRocksDBOptionsFactory;
import org.apache.flink.state.rocksdb.RocksDBOptionsFactory;

import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.BloomFilter;
import org.rocksdb.ColumnFamilyOptions;
import org.rocksdb.CompressionType;
import org.rocksdb.DBOptions;
import org.rocksdb.SstPartitionerFixedPrefixFactory;
import org.rocksdb.TableFormatConfig;

import java.util.Collection;

/**
 * Env-controlled RocksDBOptionsFactory for isolating individual FRocksDB JNI disk knobs (Flink 2.0).
 */
public class BenchOptionsFactory implements ConfigurableRocksDBOptionsFactory {
    private static final long serialVersionUID = 1L;

    @Override
    public DBOptions createDBOptions(
            DBOptions currentOptions, Collection<AutoCloseable> handlesToClose) {
        if ("true".equalsIgnoreCase(System.getenv("BENCH_MANIFEST_SMALL"))) {
            currentOptions.setMaxManifestFileSize(1024L * 1024L);        // 1 MB
            currentOptions.setManifestPreallocationSize(64L * 1024L);    // 64 KB
        }
        return currentOptions;
    }

    @Override
    public ColumnFamilyOptions createColumnOptions(
            ColumnFamilyOptions currentOptions, Collection<AutoCloseable> handlesToClose) {

        if ("true".equalsIgnoreCase(System.getenv("BENCH_BOTTOMMOST_ZSTD"))) {
            currentOptions.setCompressionType(CompressionType.LZ4_COMPRESSION);
            currentOptions.setBottommostCompressionType(CompressionType.ZSTD_COMPRESSION);
        }

        String maxCompBytes = System.getenv("BENCH_MAX_COMPACTION_BYTES");
        if (maxCompBytes != null && !maxCompBytes.isEmpty()) {
            currentOptions.setMaxCompactionBytes(Long.parseLong(maxCompBytes));
        }

        if ("true".equalsIgnoreCase(System.getenv("BENCH_OPT_FILTERS_HITS"))) {
            currentOptions.setOptimizeFiltersForHits(true);
        }

        String periodicSec = System.getenv("BENCH_PERIODIC_COMPACT_SEC");
        if (periodicSec != null && !periodicSec.isEmpty()) {
            currentOptions.setPeriodicCompactionSeconds(Long.parseLong(periodicSec));
        }

        String prefixLen = System.getenv("BENCH_SST_PARTITIONER_PREFIX");
        if (prefixLen != null && !prefixLen.isEmpty()) {
            SstPartitionerFixedPrefixFactory factory =
                    new SstPartitionerFixedPrefixFactory(Long.parseLong(prefixLen));
            handlesToClose.add(factory);
            currentOptions.setSstPartitionerFactory(factory);
        }

        if ("true".equalsIgnoreCase(System.getenv("BENCH_FORCE_BLOOM"))) {
            TableFormatConfig cfg = currentOptions.tableFormatConfig();
            BlockBasedTableConfig bbt = (cfg instanceof BlockBasedTableConfig)
                    ? (BlockBasedTableConfig) cfg
                    : new BlockBasedTableConfig();
            BloomFilter bf = new BloomFilter(10, false);
            handlesToClose.add(bf);
            bbt.setFilterPolicy(bf);
            currentOptions.setTableFormatConfig(bbt);
        }

        return currentOptions;
    }

    @Override
    public RocksDBOptionsFactory configure(ReadableConfig configuration) {
        return this;
    }
}
