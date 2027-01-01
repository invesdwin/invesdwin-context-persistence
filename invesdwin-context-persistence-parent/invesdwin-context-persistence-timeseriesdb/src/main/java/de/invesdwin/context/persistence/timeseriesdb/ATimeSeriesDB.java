package de.invesdwin.context.persistence.timeseriesdb;

import java.io.File;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.ThreadSafe;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.integration.compression.ICompressionFactory;
import de.invesdwin.context.integration.compression.lz4.LZ4Streams;
import de.invesdwin.context.integration.persistentmap.CorruptedStorageException;
import de.invesdwin.context.integration.retry.RetryDisabledRuntimeException;
import de.invesdwin.context.integration.retry.RetryLaterRuntimeException;
import de.invesdwin.context.log.error.Err;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache.InconsistencyReason;
import de.invesdwin.context.persistence.timeseriesdb.directory.ITimeSeriesDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.TimeSeriesDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.ITimeSeriesDirectoryHashKey;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.data.ITimeSeriesDirectoryHashKeyVersionData;
import de.invesdwin.context.persistence.timeseriesdb.storage.TimeSeriesStorage;
import de.invesdwin.context.persistence.timeseriesdb.updater.ATimeSeriesUpdater;
import de.invesdwin.util.collections.iterable.ACloseableIterator;
import de.invesdwin.util.collections.iterable.EmptyCloseableIterator;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.loadingcache.ALoadingCache;
import de.invesdwin.util.collections.loadingcache.caffeine.ACaffeineLoadingCache;
import de.invesdwin.util.concurrent.lambda.callable.AFastLazyCallable;
import de.invesdwin.util.concurrent.lock.ILock;
import de.invesdwin.util.concurrent.lock.Locks;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLock;
import de.invesdwin.util.concurrent.lock.readwrite.IReentrantReadWriteLock;
import de.invesdwin.util.error.Throwables;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.finalizer.AFinalizer;
import de.invesdwin.util.lang.string.description.TextDescription;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDates;
import de.invesdwin.util.time.duration.Duration;

@ThreadSafe
public abstract class ATimeSeriesDB<K, V> implements ITimeSeriesDBInternals<K, V> {

    private final String name;
    private final Supplier<ISerde<V>> valueSerde;
    private final Supplier<Integer> valueFixedLength;
    private final ICompressionFactory compressionFactory;
    private final TimeSeriesLookupMode lookupMode;
    private final int batchFlushInterval;
    private final ITimeSeriesDirectory directory;
    private final ALoadingCache<K, TimeSeriesLookupStorageCache<K, V>> key_lookupTableCache;
    private final ALoadingCache<K, IReentrantReadWriteLock> key_tableLock = new ALoadingCache<K, IReentrantReadWriteLock>() {
        @Override
        protected IReentrantReadWriteLock loadValue(final K key) {
            return Locks.newReentrantReadWriteLock(ATimeSeriesDB.class.getSimpleName() + "_" + getName() + "_"
                    + innerHashKeyToString(key) + "_tableLock");
        }

        @Override
        protected boolean isHighConcurrency() {
            return true;
        }
    };
    private final Object storageLock = new Object();
    @GuardedBy("storageLock")
    private volatile TimeSeriesStorage storage;
    private final AtomicInteger lastResetIndex = new AtomicInteger();

    public ATimeSeriesDB(final String name) {
        this.name = name;
        this.valueSerde = new AFastLazyCallable<ISerde<V>>() {
            @Override
            protected ISerde<V> innerCall() {
                return newValueSerde();
            }
        };
        this.valueFixedLength = new AFastLazyCallable<Integer>() {
            @Override
            protected Integer innerCall() {
                return newValueFixedLength();
            }
        };
        this.compressionFactory = newCompressionFactory();
        this.lookupMode = newLookupMode();
        this.batchFlushInterval = newBatchFlushInterval();
        final ITimeSeriesBaseDirectory baseDirectory = getBaseDirectory();
        final String storageName = getStorageName(Files.normalizePath(getName()));
        this.directory = new TimeSeriesDirectory(baseDirectory, storageName);
        this.key_lookupTableCache = new ACaffeineLoadingCache<K, TimeSeriesLookupStorageCache<K, V>>() {
            @Override
            protected TimeSeriesLookupStorageCache<K, V> loadValue(final K key) {
                final String hashKey = hashKeyToString(key);
                return new TimeSeriesLookupStorageCache<K, V>(getStorage(), hashKey, getValueSerde(),
                        getValueFixedLength(), getCompressionFactory(), ATimeSeriesDB.this::extractEndTime,
                        getLookupMode(), getBatchFlushInterval());
            }

            @Override
            protected boolean isHighConcurrency() {
                return true;
            }

            @Override
            protected Boolean getSoftValues() {
                return true;
            }

            @Override
            protected Integer getInitialMaximumSize() {
                return TimeSeriesLookupStorageCache.MAXIMUM_SIZE;
            }

            @Override
            protected Duration getExpireAfterAccess() {
                return TimeSeriesProperties.STORAGE_CACHE_EVICTION_TIMEOUT;
            }

        };
    }

    public TimeSeriesStorage getStorage() {
        final TimeSeriesStorage current = storage;
        if (current != null) {
            return current;
        }
        synchronized (storageLock) {
            if (storage == null) {
                storage = corruptionHandlingNewStorage();
            }
            return storage;
        }
    }

    private TimeSeriesStorage corruptionHandlingNewStorage() {
        try {
            return newStorage(directory, getValueFixedLength(), compressionFactory);
        } catch (final Throwable t) {
            if (Throwables.isCausedByType(t, CorruptedStorageException.class)) {
                final File lockFile = new File(
                        new File(directory.getParent().getBaseDirectoryShared(), "deleteCorruptedStorageLocks"),
                        Files.normalizeFileName(getName() + ".lock"));
                try (HeartbeatFileChannelLock lock = new HeartbeatFileChannelLock(lockFile)) {
                    if (!lock.tryLock(TimeSeriesProperties.newAcquireFileLockTimeout())) {
                        throw new RetryLaterRuntimeException(
                                "Delete corrupted stroage file lock could not be acquired for table [" + getName()
                                        + "] in directory [" + directory
                                        + "]. Another process might be deleting the corrupted storage currently: "
                                        + lockFile.getAbsolutePath());
                    }
                    Err.process(new RuntimeException("Resetting table [" + getName() + "] in directory [" + directory
                            + "] because the storage has been corrupted"));
                    deleteCorruptedStorage(directory);
                    return newStorage(directory, getValueFixedLength(), compressionFactory);
                } catch (final InterruptedException e) {
                    throw new RuntimeException(e);
                }
            } else {
                throw Throwables.propagate(t);
            }
        }
    }

    protected void deleteCorruptedStorage(final ITimeSeriesDirectory directory) {
        directory.deleteCorruptedStorage();
        lastResetIndex.incrementAndGet();
    }

    @Override
    public ITimeSeriesDirectory getDirectory() {
        return directory;
    }

    public ITimeSeriesDirectoryHashKey getDirectoryVersionHashKey(final K key) {
        return getLookupTableCache(key).getDirectoryHashKey();
    }

    public ITimeSeriesDirectoryHashKeyVersionData getDirectoryHashKeyVersionMemory(final K key) {
        return getLookupTableCache(key).getDirectoryHashKeyVersionMemory();
    }

    protected TimeSeriesStorage newStorage(final ITimeSeriesDirectory directory, final Integer valueFixedLength,
            final ICompressionFactory compressionFactory) {
        return new TimeSeriesStorage(directory, valueFixedLength, compressionFactory);
    }

    @Override
    public ITimeSeriesBaseDirectory getBaseDirectory() {
        return getDefaultBaseDirectory();
    }

    protected String getStorageName(final String name) {
        return getDefaultStorageName(name);
    }

    public static String getDefaultStorageName(final String name) {
        return ATimeSeriesDB.class.getSimpleName() + "/" + name;
    }

    public static ITimeSeriesBaseDirectory getDefaultBaseDirectory() {
        final File baseDirectory = ContextProperties.getHomeDataDirectory();
        final File baseDirectoryPerNode = ContextProperties.getHomeDataDirectoryPerNode();
        return new TimeSeriesBaseDirectory(baseDirectory, baseDirectoryPerNode);
    }

    protected abstract Integer newValueFixedLength();

    @Override
    public Integer getValueFixedLength() {
        return valueFixedLength.get();
    }

    @Override
    public IReentrantReadWriteLock getTableLock(final K key) {
        return key_tableLock.get(key);
    }

    protected abstract ISerde<V> newValueSerde();

    protected ICompressionFactory newCompressionFactory() {
        //        return DisabledCompressionFactory.INSTANCE; //use this to enable flyweight mmap access
        return LZ4Streams.getDefaultCompressionFactory();
    }

    protected TimeSeriesLookupMode newLookupMode() {
        return TimeSeriesLookupMode.DEFAULT;
    }

    protected int newBatchFlushInterval() {
        return ATimeSeriesUpdater.DEFAULT_BATCH_FLUSH_INTERVAL;
    }

    @Override
    public abstract FDate extractEndTime(V value);

    @Override
    public ICloseableIterable<V> rangeValues(final K key, final FDate from, final FDate to) {
        return new RangeValues(key, from, to);
    }

    @Override
    public ICloseableIterable<V> rangeReverseValues(final K key, final FDate from, final FDate to) {
        return new RangeReverseValues(key, from, to);
    }

    @Override
    public V getLatestValue(final K key, final FDate date) {
        final ILock readLock = getTableLock(key).readLock();
        readLock.lock();
        try {
            final TimeSeriesLookupStorageCache<K, V> lookupTableCache = getLookupTableCache(key);
            if (date == null || date.isAfterOrEqualToNotNullSafe(FDates.MAX_DATE)) {
                return lookupTableCache.getLastValue();
            } else if (date.isBeforeOrEqualToNotNullSafe(FDates.MIN_DATE)) {
                return lookupTableCache.getFirstValue();
            } else {
                return lookupTableCache.getLatestValue(date);
            }
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public FDate getLatestValueKey(final K key, final FDate date) {
        final V value = getLatestValue(key, date);
        if (value == null) {
            return null;
        } else {
            return extractEndTime(value);
        }
    }

    @Override
    public long getLatestValueIndex(final K key, final FDate date) {
        final ILock readLock = getTableLock(key).readLock();
        readLock.lock();
        try {
            final TimeSeriesLookupStorageCache<K, V> lookupTableCache = getLookupTableCache(key);
            if (date == null || date.isAfterOrEqualToNotNullSafe(FDates.MAX_DATE)) {
                return lookupTableCache.size() - 1;
            } else if (date.isBeforeOrEqualToNotNullSafe(FDates.MIN_DATE)) {
                if (lookupTableCache.size() == 0) {
                    return -1L;
                } else {
                    return 0L;
                }
            } else {
                return lookupTableCache.getLatestValueIndex(date);
            }
        } finally {
            readLock.unlock();
        }
    }

    /**
     * Combined form of {@link #getLatestValueIndex(K, FDate)} followed by {@link #getLatestValue(K, long)}: the inner
     * table lock and segment result load are resolved once per candidate segment while the null, MIN and MAX
     * boundaries keep the same answers as the separate lookups.
     */
    public TimeSeriesLookupStorageCache.IndexedValue<V> getLatestValueIndexAndValue(final K key, final FDate date) {
        final ILock readLock = getTableLock(key).readLock();
        readLock.lock();
        try {
            final TimeSeriesLookupStorageCache<K, V> lookupTableCache = getLookupTableCache(key);
            if (date == null || date.isAfterOrEqualToNotNullSafe(FDates.MAX_DATE)) {
                final long index = lookupTableCache.size() - 1;
                return new TimeSeriesLookupStorageCache.IndexedValue<>(index, lookupTableCache.getLastValue());
            } else if (date.isBeforeOrEqualToNotNullSafe(FDates.MIN_DATE)) {
                if (lookupTableCache.size() == 0) {
                    return new TimeSeriesLookupStorageCache.IndexedValue<>(-1L, null);
                } else {
                    return new TimeSeriesLookupStorageCache.IndexedValue<>(0L,
                            lookupTableCache.getFirstValue());
                }
            } else {
                return lookupTableCache.getLatestValueIndexAndValue(date);
            }
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public V getLatestValue(final K key, final long index) {
        final ILock readLock = getTableLock(key).readLock();
        readLock.lock();
        try {
            final TimeSeriesLookupStorageCache<K, V> lookupTableCache = getLookupTableCache(key);
            if (index <= 0) {
                return lookupTableCache.getFirstValue();
            } else if (index >= lookupTableCache.size()) {
                return lookupTableCache.getLastValue();
            } else {
                return lookupTableCache.getLatestValue(index);
            }
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public FDate getLatestValueKey(final K key, final long index) {
        final V value = getLatestValue(key, index);
        if (value == null) {
            return null;
        } else {
            return extractEndTime(value);
        }
    }

    @Override
    public long size(final K key) {
        final ILock readLock = getTableLock(key).readLock();
        readLock.lock();
        try {
            return getLookupTableCache(key).size();
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public long size(final K key, final FDate from, final FDate to) {
        final ILock readLock = getTableLock(key).readLock();
        readLock.lock();
        try {
            return getLookupTableCache(key).size(from, to);
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public V getPreviousValue(final K key, final FDate date, final int shiftBackUnits) {
        final ILock readLock = getTableLock(key).readLock();
        readLock.lock();
        try {
            final TimeSeriesLookupStorageCache<K, V> lookupTableCache = getLookupTableCache(key);
            if (date == null) {
                return null;
            } else if (date.isBeforeOrEqualToNotNullSafe(FDates.MIN_DATE)) {
                return lookupTableCache.getFirstValue();
            } else {
                return lookupTableCache.getPreviousValue(date, shiftBackUnits);
            }
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public FDate getPreviousValueKey(final K key, final FDate date, final int shiftBackUnits) {
        final V value = getPreviousValue(key, date, shiftBackUnits);
        if (value == null) {
            return null;
        } else {
            return extractEndTime(value);
        }
    }

    @Override
    public boolean isEmptyOrInconsistent(final K key) {
        final ILock readLock = getTableLock(key).readLock();
        readLock.lock();
        try {
            return getLookupTableCache(key).isEmptyOrInconsistent();
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public InconsistencyReason getInconsistencyReason(final K key) {
        //no lock and no walk: this reads what the last isEmptyOrInconsistent pass on this cache recorded
        return getLookupTableCache(key).getLastInconsistencyReason();
    }

    @Override
    public V getNextValue(final K key, final FDate date, final int shiftForwardUnits) {
        final ILock readLock = getTableLock(key).readLock();
        readLock.lock();
        try {
            final TimeSeriesLookupStorageCache<K, V> lookupTableCache = getLookupTableCache(key);
            if (date == null || date.isAfterOrEqualToNotNullSafe(FDates.MAX_DATE)) {
                return lookupTableCache.getLastValue();
            } else {
                return lookupTableCache.getNextValue(date, shiftForwardUnits);
            }
        } finally {
            readLock.unlock();
        }
    }

    @Override
    public FDate getNextValueKey(final K key, final FDate date, final int shiftForwardUnits) {
        final V value = getNextValue(key, date, shiftForwardUnits);
        if (value == null) {
            return null;
        } else {
            return extractEndTime(value);
        }
    }

    @Override
    public void deleteRange(final K key) {
        final ILock writeLock = getTableLock(key).writeLock();
        final boolean locked = deleteRangeTryLock(getName(), key, writeLock);
        try {
            getLookupTableCache(key).deleteAll();
            lastResetIndex.incrementAndGet();
        } finally {
            if (locked) {
                writeLock.unlock();
            }
        }
    }

    public static boolean deleteRangeTryLock(final String tableName, final Object key, final ILock writeLock) {
        if (!writeLock.tryLock()) {
            final RuntimeException handleLockException = writeLock.getLockTrace()
                    .handleLockException(writeLock.getName(),
                            new RetryDisabledRuntimeException("Write lock could not be acquired for table [" + tableName
                                    + "] and key [" + key
                                    + "]. Please ensure all iterators are closed! Ignoring and forcing delete."));
            Err.process(handleLockException);
            return false;
        } else {
            return true;
        }
    }

    @Override
    public final String getName() {
        return name;
    }

    @Override
    public final TimeSeriesLookupStorageCache<K, V> getLookupTableCache(final K key) {
        return key_lookupTableCache.get(key);
    }

    @Override
    public final ISerde<V> getValueSerde() {
        return valueSerde.get();
    }

    @Override
    public final TimeSeriesLookupMode getLookupMode() {
        return lookupMode;
    }

    @Override
    public final int getBatchFlushInterval() {
        return batchFlushInterval;
    }

    @Override
    public final ICompressionFactory getCompressionFactory() {
        return compressionFactory;
    }

    @Override
    public final String hashKeyToString(final K key) {
        return Files.normalizeFileName(innerHashKeyToString(key));
    }

    @Override
    public abstract String innerHashKeyToString(K key);

    @Override
    public void close() {
        synchronized (storageLock) {
            if (storage != null) {
                storage.close();
                storage = null;
            }
        }
        key_lookupTableCache.clear();
        key_tableLock.clear();
    }

    private final class RangeReverseValues implements ICloseableIterable<V> {
        private final K key;
        private final FDate from;
        private final FDate to;

        private RangeReverseValues(final K key, final FDate from, final FDate to) {
            this.key = key;
            this.from = from;
            this.to = to;
        }

        @Override
        public ICloseableIterator<V> iterator() {
            return new ACloseableIterator<V>(new TextDescription("%s: %s(%s, %s, %s)",
                    ATimeSeriesDB.class.getSimpleName(), RangeReverseValues.class.getSimpleName(), key, from, to)) {

                private final RangeValuesFinalizer<V> finalizer = new RangeValuesFinalizer<>();

                {
                    this.finalizer.register(this);
                }

                private ICloseableIterator<V> getReadRangeValues() {
                    if (finalizer.readRangeValues == null) {
                        finalizer.readRangeValues = getLookupTableCache(key).readRangeValuesReverse(from, to,
                                getTableLock(key).readLock(), null);
                    }
                    return finalizer.readRangeValues;
                }

                @Override
                public boolean innerHasNext() {
                    return getReadRangeValues().hasNext();
                }

                @Override
                public V innerNext() {
                    return getReadRangeValues().next();
                }

                @Override
                protected void innerClose() {
                    finalizer.close();
                }
            };
        }

    }

    private final class RangeValues implements ICloseableIterable<V> {
        private final K key;
        private final FDate from;
        private final FDate to;

        private RangeValues(final K key, final FDate from, final FDate to) {
            this.key = key;
            this.from = from;
            this.to = to;
        }

        @Override
        public ICloseableIterator<V> iterator() {
            return new ACloseableIterator<V>(new TextDescription("%s: %s(%s, %s, %s)",
                    ATimeSeriesDB.class.getSimpleName(), RangeValues.class.getSimpleName(), key, from, to)) {

                private final RangeValuesFinalizer<V> finalizer = new RangeValuesFinalizer<>();

                {
                    this.finalizer.register(this);
                }

                private ICloseableIterator<V> getReadRangeValues() {
                    if (finalizer.readRangeValues == null) {
                        finalizer.readRangeValues = getLookupTableCache(key).readRangeValues(from, to,
                                getTableLock(key).readLock(), null);
                    }
                    return finalizer.readRangeValues;
                }

                @Override
                public boolean innerHasNext() {
                    return getReadRangeValues().hasNext();
                }

                @Override
                public V innerNext() {
                    return getReadRangeValues().next();
                }

                @Override
                protected void innerClose() {
                    finalizer.close();
                }

            };
        }
    }

    private static final class RangeValuesFinalizer<_V> extends AFinalizer {

        private ICloseableIterator<_V> readRangeValues;

        @Override
        protected void clean() {
            if (readRangeValues != null) {
                readRangeValues.close();
            }
            readRangeValues = EmptyCloseableIterator.getInstance();
        }

        @Override
        protected boolean isCleaned() {
            return readRangeValues instanceof EmptyCloseableIterator;
        }

        @Override
        public boolean isThreadLocal() {
            return true;
        }

    }

    public int getLastResetIndex() {
        return lastResetIndex.get();
    }

}
