package de.invesdwin.context.persistence.timeseriesdb.storage;

import java.io.File;
import java.nio.file.NoSuchFileException;
import java.security.MessageDigest;
import java.util.Map;
import java.util.function.Supplier;

import javax.annotation.concurrent.ThreadSafe;

import de.invesdwin.context.integration.compression.ICompressionFactory;
import de.invesdwin.context.integration.compression.lz4.FastLZ4CompressionFactory;
import de.invesdwin.context.integration.persistentmap.APersistentMap;
import de.invesdwin.context.integration.persistentmap.IPersistentMapFactory;
import de.invesdwin.context.log.Log;
import de.invesdwin.context.persistence.timeseriesdb.IPersistentMapType;
import de.invesdwin.context.persistence.timeseriesdb.PersistentMapType;
import de.invesdwin.context.persistence.timeseriesdb.directory.ITimeSeriesDirectory;
import de.invesdwin.context.persistence.timeseriesdb.storage.key.HashRangeKey;
import de.invesdwin.context.persistence.timeseriesdb.storage.key.HashRangeKeySerde;
import de.invesdwin.context.persistence.timeseriesdb.storage.key.HashRangeShiftUnitsKey;
import de.invesdwin.context.persistence.timeseriesdb.storage.key.HashRangeShiftUnitsKeySerde;
import de.invesdwin.util.collections.factory.ILockCollectionFactory;
import de.invesdwin.util.error.Throwables;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.Objects;
import de.invesdwin.util.lang.string.Charsets;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.time.date.FDate;

@ThreadSafe
public class TimeSeriesStorage {

    /**
     * LevelDB should be smaller on disk than ChronicleMap and supports range removals during updates. Though LevelDB is
     * a lot slower than ChronicleMap. MapDB could be a compromise, though it can do long running compactions after a
     * threshold of removals and it slows down significantly when above 1.5gb in size.
     */
    public static final PersistentMapType DEFAULT_MAP_TYPE = PersistentMapType.DISK_FAST;
    private static final int MAX_PARTITION_TABLE_NAME_LENGTH = Files.MAX_FILE_NAME_LENGTH - 20;

    private final ITimeSeriesDirectory directory;
    private final ICompressionFactory compressionFactory;
    /**
     * Each lookup table is partitioned per hash key so a range delete for one key never destroys or scans another key's
     * persistent entries. Partition maps are created lazily on first access and carry their own reset marker key.
     */
    private final Map<String, APersistentMap<HashRangeKey, SingleValue>> latestValueLookupTables = ILockCollectionFactory
            .getInstance(true).newConcurrentMap();
    private final Map<String, APersistentMap<HashRangeShiftUnitsKey, SingleValue>> previousValueLookupTables = ILockCollectionFactory
            .getInstance(true).newConcurrentMap();
    private final Map<String, APersistentMap<HashRangeShiftUnitsKey, SingleValue>> nextValueLookupTables = ILockCollectionFactory
            .getInstance(true).newConcurrentMap();

    public TimeSeriesStorage(final ITimeSeriesDirectory directory, final Integer valueFixedLength,
            final ICompressionFactory compressionFactory) {
        this.directory = directory;
        this.compressionFactory = compressionFactory;
    }

    private void maybeResetTable(final APersistentMap<?, ?> table) {
        final String key = newResetTableKey(table);
        final FDate lastResetShared;
        try {
            lastResetShared = directory.getStoragePropertiesShared().getDateOptional(key);
        } catch (final RuntimeException e) {
            //A corrupted reset-marker (torn or interleaved properties write) is metadata of a derived store, not market data: treat it as an unknown reset state and force a clean-state delete+rewrite instead of crashing the opening - this prevents one bad metadata read from poisoning every later run
            new Log(TimeSeriesStorage.class).warn("Corrupted reset-marker [%s] in shared storage properties of [%s], forcing table reset", key, directory.getStorageName(), e);
            table.deleteTable();
            directory.getStoragePropertiesShared().remove(key);
            updateResetTableUnchecked(table, null, FDate.now());
            return;
        }
        final FDate now;
        if (lastResetShared == null) {
            now = FDate.now();
        } else {
            now = lastResetShared;
        }
        final FDate lastResetPerNode;
        try {
            lastResetPerNode = directory.getStoragePropertiesPerNode().getDateOptional(key);
        } catch (final RuntimeException e) {
            new Log(TimeSeriesStorage.class).warn("Corrupted reset-marker [%s] in per-node storage properties of [%s], forcing table reset", key, directory.getStorageName(), e);
            table.deleteTable();
            directory.getStoragePropertiesPerNode().remove(key);
            updateResetTableUnchecked(table, lastResetShared, now);
            return;
        }
        if (!Objects.equals(now, lastResetPerNode)) {
            table.deleteTable();
            updateResetTableUnchecked(table, lastResetShared, now);
        }
    }

    private void updateResetTableUnchecked(final APersistentMap<?, ?> table, final FDate lastResetShared,
            final FDate now) {
        final String key = newResetTableKey(table);
        if (lastResetShared == null) {
            directory.getStoragePropertiesShared().setDate(key, now);
        }
        directory.getStoragePropertiesPerNode().setDate(key, now);
    }

    private void updateResetTable(final APersistentMap<?, ?> table) {
        try {
            updateResetTableUnchecked(table, null, FDate.now());
        } catch (final Throwable t) {
            //ignore if directory was deleted already
            if (!Throwables.isCausedByType(t, NoSuchFileException.class)) {
                throw t;
            }
        }
    }

    private String newResetTableKey(final APersistentMap<?, ?> table) {
        return "reset/" + table.getName() + ".reset";
    }

    /**
     * Can override this to use e.g. DISK_FAST instead
     */
    protected IPersistentMapType getMapType() {
        return DEFAULT_MAP_TYPE;
    }

    public ITimeSeriesDirectory getDirectory() {
        return directory;
    }

    public ICompressionFactory getCompressionFactory() {
        return compressionFactory;
    }

    public void close() {
        closePartitions(latestValueLookupTables);
        closePartitions(previousValueLookupTables);
        closePartitions(nextValueLookupTables);
    }

    private static <K, V> void closePartitions(final Map<String, APersistentMap<K, V>> partitions) {
        for (final APersistentMap<K, V> partition : partitions.values()) {
            try {
                partition.close();
            } catch (final ClassCastException e) {
                //the on-heap map implementation is a plain ConcurrentHashMap that is not Closeable and holds no
                //resource; the close manager cast fails in Closeables and the table is reclaimed by GC
            }
        }
        partitions.clear();
    }

    private String partitionKey(final String hashKey) {
        return Files.normalizeFileName(hashKey);
    }

    public String partitionTableName(final String tablePrefix, final String normalizedHashKey) {
        final String candidate = tablePrefix + "_" + normalizedHashKey;
        if (candidate.length() <= MAX_PARTITION_TABLE_NAME_LENGTH) {
            return candidate;
        }
        return tablePrefix + "_" + sha256Hex(normalizedHashKey);
    }

    private static String sha256Hex(final String value) {
        try {
            final byte[] digest = MessageDigest.getInstance("SHA-256").digest(value.getBytes(Charsets.defaultCharset()));
            final StringBuilder sb = new StringBuilder(digest.length * 2);
            for (final byte b : digest) {
                final int unsigned = b & 0xff;
                if (unsigned < 16) {
                    sb.append('0');
                }
                sb.append(Integer.toHexString(unsigned));
            }
            return sb.toString();
        } catch (final Exception e) {
            throw new RuntimeException(e);
        }
    }

    private APersistentMap<HashRangeKey, SingleValue> getLatestValueLookupTable(final String hashKey) {
        final String normalizedHashKey = partitionKey(hashKey);
        APersistentMap<HashRangeKey, SingleValue> partition = latestValueLookupTables.get(normalizedHashKey);
        if (partition == null) {
            synchronized (latestValueLookupTables) {
                partition = latestValueLookupTables.get(normalizedHashKey);
                if (partition == null) {
                    partition = newLatestValueLookupTable(normalizedHashKey);
                    maybeResetTable(partition);
                    latestValueLookupTables.put(normalizedHashKey, partition);
                }
            }
        }
        return partition;
    }

    private APersistentMap<HashRangeKey, SingleValue> newLatestValueLookupTable(final String normalizedHashKey) {
        return new APersistentMap<HashRangeKey, SingleValue>(
                partitionTableName("latestValueLookupTable", normalizedHashKey)) {
            @Override
            public File getDirectory() {
                return directory.getDirectoryPerNode();
            }

            @Override
            public ISerde<SingleValue> newValueSerde() {
                return FastLZ4CompressionFactory.INSTANCE.maybeWrap(SingleValueSerde.GET);
            }

            @Override
            public ISerde<HashRangeKey> newKeySerde() {
                return HashRangeKeySerde.GET;
            }

            @Override
            protected IPersistentMapFactory<HashRangeKey, SingleValue> newFactory() {
                return getMapType().newFactory();
            }
        };
    }

    private APersistentMap<HashRangeShiftUnitsKey, SingleValue> getNextValueLookupTable(final String hashKey) {
        final String normalizedHashKey = partitionKey(hashKey);
        APersistentMap<HashRangeShiftUnitsKey, SingleValue> partition = nextValueLookupTables.get(normalizedHashKey);
        if (partition == null) {
            synchronized (nextValueLookupTables) {
                partition = nextValueLookupTables.get(normalizedHashKey);
                if (partition == null) {
                    partition = newNextValueLookupTable(normalizedHashKey);
                    maybeResetTable(partition);
                    nextValueLookupTables.put(normalizedHashKey, partition);
                }
            }
        }
        return partition;
    }

    private APersistentMap<HashRangeShiftUnitsKey, SingleValue> newNextValueLookupTable(
            final String normalizedHashKey) {
        return new APersistentMap<HashRangeShiftUnitsKey, SingleValue>(
                partitionTableName("nextValueLookupTable", normalizedHashKey)) {
            @Override
            public File getDirectory() {
                return directory.getDirectoryPerNode();
            }

            @Override
            public ISerde<HashRangeShiftUnitsKey> newKeySerde() {
                return HashRangeShiftUnitsKeySerde.GET;
            }

            @Override
            public ISerde<SingleValue> newValueSerde() {
                return FastLZ4CompressionFactory.INSTANCE.maybeWrap(SingleValueSerde.GET);
            }

            @Override
            protected IPersistentMapFactory<HashRangeShiftUnitsKey, SingleValue> newFactory() {
                return getMapType().newFactory();
            }
        };
    }

    private APersistentMap<HashRangeShiftUnitsKey, SingleValue> getPreviousValueLookupTable(final String hashKey) {
        final String normalizedHashKey = partitionKey(hashKey);
        APersistentMap<HashRangeShiftUnitsKey, SingleValue> partition = previousValueLookupTables
                .get(normalizedHashKey);
        if (partition == null) {
            synchronized (previousValueLookupTables) {
                partition = previousValueLookupTables.get(normalizedHashKey);
                if (partition == null) {
                    partition = newPreviousValueLookupTable(normalizedHashKey);
                    maybeResetTable(partition);
                    previousValueLookupTables.put(normalizedHashKey, partition);
                }
            }
        }
        return partition;
    }

    private APersistentMap<HashRangeShiftUnitsKey, SingleValue> newPreviousValueLookupTable(
            final String normalizedHashKey) {
        return new APersistentMap<HashRangeShiftUnitsKey, SingleValue>(
                partitionTableName("previousValueLookupTable", normalizedHashKey)) {
            @Override
            public File getDirectory() {
                return directory.getDirectoryPerNode();
            }

            @Override
            public ISerde<HashRangeShiftUnitsKey> newKeySerde() {
                return HashRangeShiftUnitsKeySerde.GET;
            }

            @Override
            public ISerde<SingleValue> newValueSerde() {
                return FastLZ4CompressionFactory.INSTANCE.maybeWrap(SingleValueSerde.GET);
            }

            @Override
            protected IPersistentMapFactory<HashRangeShiftUnitsKey, SingleValue> newFactory() {
                return getMapType().newFactory();
            }
        };
    }

    /**
     * Deletes only the entries of one hash key's partition (or destroys that partition's file on a map type that does
     * not free removed entries); every other key's partition is a separate persistent map and stays intact.
     */
    public void deleteRange_latestValueLookupTable(final String hashKey) {
        final APersistentMap<HashRangeKey, SingleValue> partition = getLatestValueLookupTable(hashKey);
        if (getMapType().isRemoveFullySupported()) {
            partition.removeAll((key) -> {
                return hashKey.equals(key.getHashKey());
            });
        } else {
            //chronicle map does not really support deleting entries, the file size gets bloaded which causes significant I/O
            if (!partition.isEmpty()) {
                partition.deleteTable();
            }
        }
        updateResetTable(partition);
    }

    public void deleteRange_latestValueLookupTable(final String hashKey, final FDate above) {
        if (above == null) {
            deleteRange_latestValueLookupTable(hashKey);
        } else {
            final APersistentMap<HashRangeKey, SingleValue> partition = getLatestValueLookupTable(hashKey);
            if (getMapType().isRemoveFullySupported()) {
                partition.removeAll((key) -> {
                    return hashKey.equals(key.getHashKey()) && key.getRangeKey().isAfterOrEqualToNotNullSafe(above);
                });
            } else {
                //chronicle map does not really support deleting entries, the file size gets bloaded which causes significant I/O
                if (!partition.isEmpty()) {
                    partition.deleteTable();
                }
            }
            updateResetTable(partition);
        }
    }

    public void deleteRange_nextValueLookupTable(final String hashKey) {
        final APersistentMap<HashRangeShiftUnitsKey, SingleValue> partition = getNextValueLookupTable(hashKey);
        if (getMapType().isRemoveFullySupported()) {
            partition.removeAll((key) -> {
                return hashKey.equals(key.getHashKey());
            });
        } else {
            //chronicle map does not really support deleting entries, the file size gets bloaded which causes significant I/O
            if (!partition.isEmpty()) {
                partition.deleteTable();
            }
        }
        updateResetTable(partition);
    }

    public void deleteRange_previousValueLookupTable(final String hashKey) {
        final APersistentMap<HashRangeShiftUnitsKey, SingleValue> partition = getPreviousValueLookupTable(hashKey);
        if (getMapType().isRemoveFullySupported()) {
            partition.removeAll((key) -> {
                return hashKey.equals(key.getHashKey());
            });
        } else {
            //chronicle map does not really support deleting entries, the file size gets bloaded which causes significant I/O
            if (!partition.isEmpty()) {
                partition.deleteTable();
            }
        }
        updateResetTable(partition);
    }

    public void deleteRange_previousValueLookupTable(final String hashKey, final FDate above) {
        if (above == null) {
            deleteRange_previousValueLookupTable(hashKey);
        } else {
            final APersistentMap<HashRangeShiftUnitsKey, SingleValue> partition = getPreviousValueLookupTable(hashKey);
            if (getMapType().isRemoveFullySupported()) {
                partition.removeAll((key) -> {
                    return hashKey.equals(key.getHashKey()) && key.getRangeKey().isAfterOrEqualToNotNullSafe(above);
                });
            } else {
                //chronicle map does not really support deleting entries, the file size gets bloaded which causes significant I/O
                if (!partition.isEmpty()) {
                    partition.deleteTable();
                }
            }
            updateResetTable(partition);
        }
    }

    /**
     * Drops this hash key's lookup partitions while blocking active partition readers. Unsupported-removal map types
     * defer {@link APersistentMap#deleteTable()} when its non-blocking write lock fails, which leaves stale entries for
     * the next consumer; closing first waits out active reads and deleting the partition also removes its disk file.
     */
    public void resetLookupPartitions(final String hashKey) {
        final String normalizedHashKey = partitionKey(hashKey);
        resetLookupPartition(latestValueLookupTables, normalizedHashKey,
                () -> newLatestValueLookupTable(normalizedHashKey));
        resetLookupPartition(nextValueLookupTables, normalizedHashKey,
                () -> newNextValueLookupTable(normalizedHashKey));
        resetLookupPartition(previousValueLookupTables, normalizedHashKey,
                () -> newPreviousValueLookupTable(normalizedHashKey));
    }

    private <K, V> void resetLookupPartition(final Map<String, APersistentMap<K, V>> partitions,
            final String normalizedHashKey, final Supplier<APersistentMap<K, V>> partitionFactory) {
        synchronized (partitions) {
            APersistentMap<K, V> partition = partitions.remove(normalizedHashKey);
            if (partition == null) {
                partition = partitionFactory.get();
            }
            partition.isEmpty();
            partition.close();
            partition.deleteTable();
            updateResetTable(partition);
        }
    }

    public SingleValue getOrLoad_latestValueLookupTable(final String hashKey, final int version, final int indexNumber,
            final FDate key, final Supplier<SingleValue> loadable) {
        return getLatestValueLookupTable(hashKey)
                .getOrLoad(new HashRangeKey(hashKey, version, indexNumber, key), loadable);
    }

    public SingleValue getOrLoad_nextValueLookupTable(final String hashKey, final int version, final int indexNumber,
            final FDate date, final int shiftForwardUnits, final Supplier<SingleValue> loadable) {
        return getNextValueLookupTable(hashKey).getOrLoad(
                new HashRangeShiftUnitsKey(hashKey, version, indexNumber, date, shiftForwardUnits), loadable);
    }

    public SingleValue getOrLoad_previousValueLookupTable(final String hashKey, final int version,
            final int indexNumber, final FDate date, final int shiftBackUnits, final Supplier<SingleValue> loadable) {
        return getPreviousValueLookupTable(hashKey).getOrLoad(
                new HashRangeShiftUnitsKey(hashKey, version, indexNumber, date, shiftBackUnits), loadable);
    }
}
