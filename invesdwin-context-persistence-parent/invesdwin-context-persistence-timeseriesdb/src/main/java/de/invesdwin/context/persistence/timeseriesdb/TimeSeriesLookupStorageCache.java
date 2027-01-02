package de.invesdwin.context.persistence.timeseriesdb;

import java.io.File;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.Lock;
import java.util.function.Function;
import java.util.function.Supplier;

import javax.annotation.concurrent.NotThreadSafe;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.SerializationException;

import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.RemovalCause;
import com.github.benmanes.caffeine.cache.stats.CacheStats;

import de.invesdwin.context.integration.compression.DisabledCompressionFactory;
import de.invesdwin.context.integration.compression.ICompressionFactory;
import de.invesdwin.context.integration.filechannel.IFileChannel;
import de.invesdwin.context.integration.filechannel.registry.FileChannelRegistry;
import de.invesdwin.context.integration.retry.RetryLaterRuntimeException;
import de.invesdwin.context.log.Log;
import de.invesdwin.context.persistence.timeseriesdb.buffer.ArrayFileBufferCacheResult;
import de.invesdwin.context.persistence.timeseriesdb.buffer.FileBufferCache;
import de.invesdwin.context.persistence.timeseriesdb.buffer.IFileBufferCacheResult;
import de.invesdwin.context.persistence.timeseriesdb.buffer.source.ByteBufferFileBufferSource;
import de.invesdwin.context.persistence.timeseriesdb.buffer.source.IFileBufferSource;
import de.invesdwin.context.persistence.timeseriesdb.buffer.source.IterableFileBufferSource;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.ITimeSeriesDirectoryHashKey;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.TimeSeriesDirectoryHashKey;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.data.TimeSeriesDirectoryHashKeyVersionData;
import de.invesdwin.context.persistence.timeseriesdb.loop.AShiftBackUnitsLoopLongIndex;
import de.invesdwin.context.persistence.timeseriesdb.loop.AShiftForwardUnitsLoopLongIndex;
import de.invesdwin.context.persistence.timeseriesdb.storage.SingleValue;
import de.invesdwin.context.persistence.timeseriesdb.storage.TimeSeriesStorage;
import de.invesdwin.context.persistence.timeseriesdb.storage.cache.ALatestValueByIndexCache;
import de.invesdwin.context.persistence.timeseriesdb.storage.key.RangeShiftUnitsKey;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.ISkipMemoryFileSummaryFunction;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummary;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummaryByteBuffer;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFiles;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.lookup.ITimeSeriesMemoryFileLookupTable;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.lookup.MemoryFileMetadata;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.lookup.RefreshingTimeSeriesMemoryFileLookupTable;
import de.invesdwin.context.persistence.timeseriesdb.updater.ATimeSeriesUpdater;
import de.invesdwin.context.persistence.timeseriesdb.updater.TimeSeriesUpdateTransaction;
import de.invesdwin.context.system.properties.ICloseableProperties;
import de.invesdwin.util.collections.Collections;
import de.invesdwin.util.collections.eviction.EvictionMode;
import de.invesdwin.util.collections.factory.ILockCollectionFactory;
import de.invesdwin.util.collections.iterable.ACloseableIterator;
import de.invesdwin.util.collections.iterable.ATransformingIterator;
import de.invesdwin.util.collections.iterable.EmptyCloseableIterator;
import de.invesdwin.util.collections.iterable.FlatteningIterator;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.iterable.PeekingCloseableIterator;
import de.invesdwin.util.collections.iterable.skip.ASkippingIterator;
import de.invesdwin.util.collections.list.Lists;
import de.invesdwin.util.collections.loadingcache.ALoadingCache;
import de.invesdwin.util.collections.loadingcache.ILoadingCache;
import de.invesdwin.util.collections.loadingcache.historical.query.impl.ShiftBackUnitsLoop;
import de.invesdwin.util.collections.loadingcache.historical.query.impl.ShiftForwardUnitsLoop;
import de.invesdwin.util.concurrent.lock.ILock;
import de.invesdwin.util.concurrent.lock.disabled.DisabledLock;
import de.invesdwin.util.concurrent.reference.MutableSoftReference;
import de.invesdwin.util.concurrent.reference.WeakThreadLocalReference;
import de.invesdwin.util.error.Throwables;
import de.invesdwin.util.error.UnknownArgumentException;
import de.invesdwin.util.lang.Objects;
import de.invesdwin.util.lang.string.description.TextDescription;
import de.invesdwin.util.marshallers.serde.FromBufferDelegateSerde;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.math.Integers;
import de.invesdwin.util.math.Longs;
import de.invesdwin.util.streams.buffer.file.IMemoryMappedFile;
import de.invesdwin.util.streams.buffer.memory.delegate.SegmentedMemoryBuffer;
import de.invesdwin.util.streams.delegate.SimpleDelegateInputStream;
import de.invesdwin.util.streams.pool.PooledFastByteArrayOutputStream;
import de.invesdwin.util.streams.pool.buffered.BufferedFileDataInputStream;
import de.invesdwin.util.streams.pool.buffered.PreLockedBufferedFileDataInputStream;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FTimeUnit;

@NotThreadSafe
public class TimeSeriesLookupStorageCache<K, V> {
    public static final Integer MAXIMUM_SIZE = TimeSeriesProperties.STORAGE_CACHE_MAXIMUM_SIZE;
    public static final EvictionMode EVICTION_MODE = EvictionMode.ClearConcurrent;
    public static final boolean HIGH_CONCURRENCY = false;

    /**
     * Name of the data sub directory of a version directory holding the index generations, data files and update
     * markers of a key's store.
     */
    public static final String MEMORY_DATA_ID = "memory";
    public static final String UPDATE_PROGRESS_FILE_NAME = "update.progress";
    public static final String UPDATE_FINISHED_FILE_NAME = "update.finished";

    private static final String READ_RANGE_VALUES = "readRangeValues";
    private static final String READ_RANGE_VALUES_REVERSE = "readRangeValuesReverse";
    private final TimeSeriesStorage storage;
    private final RefreshingTimeSeriesMemoryFileLookupTable<V> memoryFileLookupTable;
    private final ILoadingCache<FDate, Long> latestValueIndexLookupCache = new ALoadingCache<FDate, Long>() {

        @Override
        protected Integer getInitialMaximumSize() {
            return MAXIMUM_SIZE;
        };

        @Override
        protected EvictionMode getEvictionMode() {
            return EVICTION_MODE;
        }

        @Override
        protected boolean isHighConcurrency() {
            return HIGH_CONCURRENCY;
        }

        @Override
        protected Long loadValue(final FDate key) {
            return latestValueIndexLookup(key);
        }
    };
    private final ILoadingCache<RangeShiftUnitsKey, IndexedValue<V>> previousValueIndexLookupCache = new ALoadingCache<RangeShiftUnitsKey, IndexedValue<V>>() {

        @Override
        protected Integer getInitialMaximumSize() {
            return MAXIMUM_SIZE;
        }

        @Override
        protected EvictionMode getEvictionMode() {
            return EVICTION_MODE;
        }

        @Override
        protected boolean isHighConcurrency() {
            return HIGH_CONCURRENCY;
        }

        @Override
        protected IndexedValue<V> loadValue(final RangeShiftUnitsKey key) {
            return previousValueIndexLookup(key.getRangeKey(), key.getShiftUnits());
        }
    };
    private final ILoadingCache<RangeShiftUnitsKey, IndexedValue<V>> nextValueIndexLookupCache = new ALoadingCache<RangeShiftUnitsKey, IndexedValue<V>>() {

        @Override
        protected Integer getInitialMaximumSize() {
            return MAXIMUM_SIZE;
        }

        @Override
        protected EvictionMode getEvictionMode() {
            return EVICTION_MODE;
        }

        @Override
        protected boolean isHighConcurrency() {
            return HIGH_CONCURRENCY;
        }

        @Override
        protected IndexedValue<V> loadValue(final RangeShiftUnitsKey key) {
            return nextValueIndexLookup(key.getRangeKey(), key.getShiftUnits());
        }
    };
    private final WeakThreadLocalReference<ALatestValueByIndexCache<V>> latestValueByIndexCacheHolder = new WeakThreadLocalReference<ALatestValueByIndexCache<V>>() {
        @Override
        protected ALatestValueByIndexCache<V> initialValue() {
            return new LatestValueByIndexCache();
        };
    };
    private final AtomicInteger lastResetIndex = new AtomicInteger();

    private volatile InconsistencyReason lastInconsistencyReason = InconsistencyReason.NONE;

    private final String hashKey;
    private final ISerde<V> valueSerde;
    private final Integer valueFixedLength;
    private final ICompressionFactory compressionFactory;
    private final Function<V, FDate> extractEndTime;
    private final boolean flyweight;
    private final TimeSeriesLookupMode lookupMode;
    private final int batchFlushInterval;

    private volatile Optional<V> cachedFirstValue;
    private volatile Optional<V> cachedLastValue;
    private volatile long cachedSize = -1L;
    /**
     * keeping the range keys outside of the concurrent linked hashmap of the ADelegateRangeTable with memory write
     * through to disk is still better for increased parallelity and for not having to iterate through each element of
     * the other hashkeys.
     */
    private final ILock allRangeKeysInitLock = ILockCollectionFactory.getInstance(true)
            .newLock(TimeSeriesLookupStorageCache.class.getSimpleName() + "_allRangeKeysInitLock");
    private final MutableSoftReference<ArrayFileBufferCacheResult<MemoryFileSummary>> cachedAllRangeKeys = new MutableSoftReference<ArrayFileBufferCacheResult<MemoryFileSummary>>(
            null);
    private final Log log = new Log(this);
    private final LoadingCache<ResultCacheKey, IFileBufferCacheResult<V>> resultCache;
    private int resultCacheLoadCount;
    private int resultCacheLookupCount;
    private Runnable resultCacheLoadedHook;
    private final ITimeSeriesDirectoryHashKey directoryHashKey;
    private final TimeSeriesDirectoryHashKeyVersionData directoryHashKeyVersionMemory;

    public TimeSeriesLookupStorageCache(final TimeSeriesStorage storage, final String hashKey,
            final ISerde<V> valueSerde, final Integer valueFixedLength, final ICompressionFactory compressionFactory,
            final Function<V, FDate> extractEndTime, final TimeSeriesLookupMode lookupMode,
            final int batchFlushInterval) {
        this.storage = storage;
        this.hashKey = hashKey;
        this.directoryHashKey = new TimeSeriesDirectoryHashKey(storage.getDirectory(), hashKey);
        this.directoryHashKeyVersionMemory = new TimeSeriesDirectoryHashKeyVersionData(
                directoryHashKey.getDirectoryHashKeyVersion(), MEMORY_DATA_ID);
        this.memoryFileLookupTable = new RefreshingTimeSeriesMemoryFileLookupTable<V>(this,
                directoryHashKeyVersionMemory);
        this.valueSerde = valueSerde;
        this.valueFixedLength = valueFixedLength;
        this.compressionFactory = compressionFactory;
        this.extractEndTime = extractEndTime;
        final boolean compressed = storage.getCompressionFactory() != DisabledCompressionFactory.INSTANCE;
        final boolean mmap = TimeSeriesProperties.FILE_BUFFER_CACHE_MMAP_ENABLED;
        this.flyweight = !compressed && mmap && valueFixedLength != null && valueFixedLength > 0;
        this.lookupMode = lookupMode;
        this.batchFlushInterval = batchFlushInterval;
        this.resultCache = Caffeine.newBuilder()
                .maximumSize(TimeSeriesProperties.FILE_BUFFER_CACHE_MIN_SEGMENTS_COUNT)
                .recordStats()
                /*
                 * evict more aggressively than the file buffer cache so that file buffer cache results are kept alive
                 * longer to keep the really hot segments longer in memory
                 */
                .weakValues()
                .expireAfterAccess(
                        TimeSeriesProperties.FILE_BUFFER_CACHE_EVICTION_TIMEOUT.longValue(FTimeUnit.MILLISECONDS),
                        TimeUnit.MILLISECONDS)
                .removalListener(this::resultCache_onRemoval)
                .<ResultCacheKey, IFileBufferCacheResult<V>> build(this::resultCache_load);
    }

    public int getBatchFlushInterval() {
        return batchFlushInterval;
    }

    public CacheStats getResultCacheStats() {
        return resultCache.stats();
    }

    public int getResultCacheLoadCount() {
        return resultCacheLoadCount;
    }

    public int getResultCacheLookupCount() {
        return resultCacheLookupCount;
    }

    public void resetResultCacheCounters() {
        resultCacheLoadCount = 0;
        resultCacheLookupCount = 0;
    }

    void setResultCacheLoadedHook(final Runnable resultCacheLoadedHook) {
        this.resultCacheLoadedHook = resultCacheLoadedHook;
    }

    private IFileBufferCacheResult<V> resultCache_load(final ResultCacheKey key) throws Exception {
        resultCacheLoadCount++;
        final Runnable hook = resultCacheLoadedHook;
        boolean hookRun = false;
        for (int attempt = 0; attempt < 16; attempt++) {
            final IFileBufferCacheResult<V> result = FileBufferCache.getResult(hashKey, key.getSummary(),
                    key.getSource());
            if (!hookRun && hook != null) {
                hookRun = true;
                hook.run();
            }
            if (FileBufferCache.acquireResultOwnerReference(result)) {
                return result;
            }
        }
        throw new RetryLaterRuntimeException(
                "Unable to acquire a live owner reference for the per-key result cache of [" + hashKey
                        + "] after repeated concurrent removals");
    }

    private void resultCache_onRemoval(final ResultCacheKey key, final IFileBufferCacheResult<V> value,
            final RemovalCause cause) {
        if (value instanceof ArrayFileBufferCacheResult) {
            final ArrayFileBufferCacheResult<?> cValue = (ArrayFileBufferCacheResult<?>) value;
            cValue.releaseReference();
        }
    }

    public ISerde<V> getValueSerde() {
        return valueSerde;
    }

    public Integer getValueFixedLength() {
        return valueFixedLength;
    }

    public ICompressionFactory getCompressionFactory() {
        return compressionFactory;
    }

    public FDate extractEndTime(final V value) {
        return extractEndTime.apply(value);
    }

    public ITimeSeriesDirectoryHashKey getDirectoryHashKey() {
        return directoryHashKey;
    }

    /**
     * The normalized hash key string this cache's store lives under inside the table's shared directory (the
     * directory name of its key).
     */
    public String getHashKey() {
        return hashKey;
    }

    public TimeSeriesDirectoryHashKeyVersionData getDirectoryHashKeyVersionMemory() {
        return directoryHashKeyVersionMemory;
    }

    public ITimeSeriesMemoryFileLookupTable getMemoryFileLookupTable() {
        return memoryFileLookupTable;
    }

    public File getUpdateProgressFile() {
        return new File(directoryHashKeyVersionMemory.getDirectoryHashKeyVersionDataShared(),
                UPDATE_PROGRESS_FILE_NAME);
    }

    public File getUpdateFinishedFile() {
        return new File(directoryHashKeyVersionMemory.getDirectoryHashKeyVersionDataShared(),
                UPDATE_FINISHED_FILE_NAME);
    }

    public MemoryFileSummary getLastRangeKey() {
        final List<MemoryFileSummary> list = getAllRangeKeys().getList();
        if (list.isEmpty()) {
            return null;
        } else {
            return list.get(list.size() - 1);
        }
    }

    public MemoryFileSummary getLatestRangeKeyCompleteOnly() {
        final List<MemoryFileSummary> list = getAllRangeKeys().getList();
        if (list.isEmpty()) {
            return null;
        } else {
            for (int i = list.size() - 1; i >= 0; i--) {
                final MemoryFileSummary summary = list.get(i);
                if (MemoryFiles.isIncompleteMemoryFile(summary.getMemoryResourceUri())) {
                    continue;
                }
                return summary;
            }
            return null;
        }
    }

    protected ICloseableIterable<MemoryFileSummary> readRangeFiles(final FDate from, final FDate to,
            final ILock readLock, final ISkipMemoryFileSummaryFunction skipFileFunction) {
        return new ICloseableIterable<MemoryFileSummary>() {

            @Override
            public ICloseableIterator<MemoryFileSummary> iterator() {
                final FDate usedFrom;
                if (from == null) {
                    final V firstValue = getFirstValue();
                    if (firstValue == null) {
                        return EmptyCloseableIterator.getInstance();
                    }
                    usedFrom = extractEndTime(firstValue);
                } else {
                    usedFrom = from;
                }
                return new ACloseableIterator<MemoryFileSummary>(new TextDescription("%s[%s]: readRangeFiles(%s, %s)",
                        TimeSeriesLookupStorageCache.class.getSimpleName(), hashKey, from, to)) {

                    //use latest time available even if delegate iterator has no values
                    private MemoryFileSummary latestFirstTime = getLatestRangeKey(usedFrom);
                    private final ICloseableIterator<MemoryFileSummary> delegate;

                    {
                        if (latestFirstTime == null) {
                            delegate = EmptyCloseableIterator.getInstance();
                        } else {
                            delegate = getRangeKeys(latestFirstTime.getFirstValueEndTime().addPicoseconds(1), to);
                        }
                    }

                    @Override
                    protected boolean innerHasNext() {
                        return latestFirstTime != null || delegate.hasNext();
                    }

                    private ICloseableIterator<MemoryFileSummary> getRangeKeys(final FDate from, final FDate to) {
                        final ArrayFileBufferCacheResult<MemoryFileSummary> rangeSource = getAllRangeKeys();
                        final ICloseableIterator<MemoryFileSummary> rangeFiltered = rangeSource
                                .iterator(MemoryFileSummary::getFirstValueEndTime, from, to);
                        if (skipFileFunction != null) {
                            return new ASkippingIterator<MemoryFileSummary>(rangeFiltered) {
                                @Override
                                protected boolean skip(final MemoryFileSummary element) {
                                    if (!rangeFiltered.hasNext()) {
                                        /*
                                         * cannot optimize this further for multiple segments because we don't know if a
                                         * segment further back might be empty or not and thus the last segment of
                                         * interest might have been the previous one from which we skipped the last file
                                         * falsely
                                         */
                                        return false;
                                    }
                                    return skipFileFunction.skipFile(element);
                                }
                            };
                        } else {
                            return rangeFiltered;
                        }
                    }

                    @Override
                    protected MemoryFileSummary innerNext() {
                        final MemoryFileSummary summary;
                        if (latestFirstTime != null) {
                            summary = latestFirstTime;
                            latestFirstTime = null;
                        } else {
                            summary = delegate.next();
                        }
                        return summary;
                    }

                    @Override
                    protected void innerClose() {
                        delegate.close();
                    }

                };
            }
        };
    }

    private MemoryFileSummary getLatestRangeKey(final FDate key) {
        final ArrayFileBufferCacheResult<MemoryFileSummary> allRangeKeys = getAllRangeKeys();
        return allRangeKeys.getLatestValueOrFallback(MemoryFileSummary::getFirstValueEndTime, key);
    }

    private MemoryFileSummary getLatestRangeKeyIndex(final long key) {
        return newLatestRangeKeyIndex(key);
    }

    private MemoryFileSummary newLatestRangeKeyIndex(final long key) {
        final ArrayList<MemoryFileSummary> rows = getAllRangeKeys().getList();
        if (rows.isEmpty()) {
            return null;
        }
        final MemoryFileSummary firstRow = rows.get(0);
        if (key <= 0) {
            return firstRow;
        }
        final int segmentSize = firstRow.getValueCount();
        final int segmentIndex = SegmentedMemoryBuffer.getSegmentIndex(key, segmentSize);
        if (segmentIndex >= rows.size()) {
            return rows.get(rows.size() - 1);
        } else {
            final MemoryFileSummary row = rows.get(segmentIndex);
            if (row.getPrecedingValueCount() <= key && key < row.getCombinedValueCount()) {
                return row;
            }
            throw new IllegalStateException("key [" + key + "] should be in the key range of the returned row ["
                    + row.getPrecedingValueCount() + " to " + row.getCombinedValueCount() + "]: " + row);
        }
    }

    protected ICloseableIterable<MemoryFileSummary> readRangeFilesReverse(final FDate from, final FDate to,
            final ILock readLock, final ISkipMemoryFileSummaryFunction skipFileFunction) {
        return new ICloseableIterable<MemoryFileSummary>() {

            @Override
            public ICloseableIterator<MemoryFileSummary> iterator() {
                final FDate usedFrom;
                if (from == null) {
                    final V lastValue = getLastValue();
                    if (lastValue == null) {
                        return EmptyCloseableIterator.getInstance();
                    }
                    usedFrom = extractEndTime(lastValue);
                } else {
                    usedFrom = from;
                }
                return new ACloseableIterator<MemoryFileSummary>(
                        new TextDescription("%s[%s]: readRangeFilesReverse(%s, %s)",
                                TimeSeriesLookupStorageCache.class.getSimpleName(), hashKey, from, to)) {

                    //use latest time available even if delegate iterator has no values
                    private MemoryFileSummary latestLastTime = getLatestRangeKey(usedFrom);
                    // add 1 ms to not collide with firstTime
                    private final ICloseableIterator<MemoryFileSummary> delegate;

                    {
                        if (latestLastTime == null) {
                            delegate = EmptyCloseableIterator.getInstance();
                        } else {
                            delegate = getRangeKeysReverse(latestLastTime.getFirstValueEndTime().addPicoseconds(-1),
                                    to);
                        }
                    }

                    @Override
                    protected boolean innerHasNext() {
                        return latestLastTime != null || delegate.hasNext();
                    }

                    private ICloseableIterator<MemoryFileSummary> getRangeKeysReverse(final FDate from,
                            final FDate to) {
                        final ArrayFileBufferCacheResult<MemoryFileSummary> rangeSource = getAllRangeKeys();
                        final ICloseableIterator<MemoryFileSummary> rangeFiltered = rangeSource
                                .reverseIterator(MemoryFileSummary::getFirstValueEndTime, from, to);
                        if (skipFileFunction != null) {
                            return new ASkippingIterator<MemoryFileSummary>(rangeFiltered) {

                                @Override
                                protected boolean skip(final MemoryFileSummary element) {
                                    if (!rangeFiltered.hasNext()) {
                                        /*
                                         * cannot optimize this further for multiple segments because we don't know if a
                                         * segment further back might be empty or not and thus the last segment of
                                         * interest might have been the previous one from which we skipped the last file
                                         * falsely
                                         */
                                        return false;
                                    }
                                    return skipFileFunction.skipFile(element);
                                }
                            };
                        } else {
                            return rangeFiltered;
                        }
                    }

                    @Override
                    protected MemoryFileSummary innerNext() {
                        final MemoryFileSummary summary;
                        if (latestLastTime != null) {
                            summary = latestLastTime;
                            latestLastTime = null;
                        } else {
                            summary = delegate.next();
                        }
                        return summary;
                    }

                    @Override
                    protected void innerClose() {
                        delegate.close();
                    }

                };
            }
        };
    }

    public ICloseableIterator<V> readRangeValues(final FDate from, final FDate to, final ILock readLock,
            final ISkipMemoryFileSummaryFunction skipFileFunction) {
        final PeekingCloseableIterator<MemoryFileSummary> fileIterator = new PeekingCloseableIterator<MemoryFileSummary>(
                readRangeFiles(from, to, readLock, skipFileFunction).iterator());
        final ICloseableIterator<ICloseableIterator<V>> chunkIterator = new ATransformingIterator<MemoryFileSummary, ICloseableIterator<V>>(
                fileIterator) {
            @Override
            protected ICloseableIterator<V> transform(final MemoryFileSummary value) {
                if (TimeSeriesProperties.FILE_BUFFER_CACHE_PRELOAD_ENABLED) {
                    if (fileIterator.hasNext()) {
                        preloadResultCached(READ_RANGE_VALUES, fileIterator.peek(), readLock);
                    }
                }
                try (IFileBufferCacheResult<V> serializingCollection = getResultCached(READ_RANGE_VALUES, value,
                        readLock)) {
                    return serializingCollection.iterator(extractEndTime, from, to);
                }
            }

        };

        final ICloseableIterator<V> rangeValues = new FlatteningIterator<V>(chunkIterator);
        return rangeValues;
    }

    public ICloseableIterator<V> readRangeValuesReverse(final FDate from, final FDate to, final ILock readLock,
            final ISkipMemoryFileSummaryFunction skipFileFunction) {
        final PeekingCloseableIterator<MemoryFileSummary> fileIterator = new PeekingCloseableIterator<MemoryFileSummary>(
                readRangeFilesReverse(from, to, readLock, skipFileFunction).iterator());
        final ICloseableIterator<ICloseableIterator<V>> chunkIterator = new ATransformingIterator<MemoryFileSummary, ICloseableIterator<V>>(
                fileIterator) {
            @Override
            protected ICloseableIterator<V> transform(final MemoryFileSummary value) {
                if (TimeSeriesProperties.FILE_BUFFER_CACHE_PRELOAD_ENABLED) {
                    if (fileIterator.hasNext()) {
                        preloadResultCached(READ_RANGE_VALUES_REVERSE, fileIterator.peek(), readLock);
                    }
                }
                try (IFileBufferCacheResult<V> serializingCollection = getResultCached(READ_RANGE_VALUES_REVERSE, value,
                        readLock)) {
                    return serializingCollection.reverseIterator(extractEndTime, from, to);
                }
            }

        };

        final ICloseableIterator<V> rangeValuesReverse = new FlatteningIterator<V>(chunkIterator);
        return rangeValuesReverse;
    }

    private IFileBufferCacheResult<V> getResultCached(final String method, final MemoryFileSummary summary,
            final ILock readLock) {
        resultCacheLookupCount++;
        //        return FileBufferCache.getResult(hashKey, summary, newResult(method, summary, readLock));
        return resultCache.get(new ResultCacheKey(this, method, summary, readLock));
    }

    private void preloadResultCached(final String method, final MemoryFileSummary summary, final ILock readLock) {
        final ResultCacheKey key = new ResultCacheKey(this, method, summary, readLock);
        if (resultCache.getIfPresent(key) != null) {
            return;
        }
        FileBufferCache.preloadResult(hashKey, summary, readLock, key);
    }

    private IFileBufferSource<V> newResult(final String method, final MemoryFileSummary summary, final ILock readLock) {
        if (flyweight) {
            final IMemoryMappedFile mmapFile = FileBufferCache.getFile(hashKey, summary.getMemoryResourceUri(), false);
            final MemoryFileSummaryByteBuffer buffer = new MemoryFileSummaryByteBuffer(summary);
            buffer.init(mmapFile);
            return new ByteBufferFileBufferSource<>(buffer, valueSerde, valueFixedLength);
        } else {
            return new IterableFileBufferSource<V>(newIterableResult(method, summary, readLock), readLock);
        }
    }

    private SerializingCollection<V> newIterableResult(final String method, final MemoryFileSummary summary,
            final ILock readLock) {
        final TextDescription name = new TextDescription("%s[%s]: %s(%s)",
                TimeSeriesLookupStorageCache.class.getSimpleName(), hashKey, method, summary);
        final File memoryFile = new File(summary.getMemoryResourceUri());
        return new SerializingCollection<V>(name, FileChannelRegistry.newFile(memoryFile), true) {

            @Override
            protected ISerde<V> newSerde() {
                return new FromBufferDelegateSerde<V>(valueSerde);
            }

            @Override
            protected InputStream newFileInputStream(final IFileChannel file) throws IOException {
                if (TimeSeriesProperties.FILE_BUFFER_CACHE_MMAP_ENABLED) {
                    readLock.lock();
                    final IMemoryMappedFile mmapFile = FileBufferCache.getFile(hashKey, summary.getMemoryResourceUri(),
                            true);
                    final boolean refCounted;
                    synchronized (mmapFile.getRefCountLock()) {
                        refCounted = mmapFile.incrementRefCount();
                    }
                    if (refCounted) {
                        return new MmapInputStream(readLock, summary.newBuffer(mmapFile).asInputStream(), mmapFile);
                    } else {
                        readLock.unlock();
                    }
                }
                if (TimeSeriesProperties.FILE_BUFFER_CACHE_SEGMENTS_ENABLED) {
                    readLock.lock();
                    //file buffer cache will close the file quickly
                    final PreLockedBufferedFileDataInputStream in = new PreLockedBufferedFileDataInputStream(readLock,
                            memoryFile);
                    in.position(summary.getMemoryOffset());
                    in.limit(summary.getMemoryOffset() + summary.getMemoryLength());
                    return in;
                } else {
                    //keep file input stream open as shortly as possible to prevent too many open files error
                    readLock.lock();
                    try (BufferedFileDataInputStream in = new BufferedFileDataInputStream(memoryFile)) {
                        in.position(summary.getMemoryOffset());
                        in.limit(summary.getMemoryOffset() + summary.getMemoryLength());
                        final PooledFastByteArrayOutputStream bos = PooledFastByteArrayOutputStream.newInstance();
                        IOUtils.copy(in, bos.asNonClosing());
                        return bos.asInputStream();
                    } catch (final FileNotFoundException e) {
                        //maybe retry because of this in the outer iterator?
                        throw new RetryLaterRuntimeException(
                                hashKey + ": File might have been deleted in the mean time between read locks: "
                                        + file.getAbsolutePath(),
                                e);
                    } finally {
                        readLock.unlock();
                    }
                }
            }

            @Override
            protected Integer newFixedLength() {
                return valueFixedLength;
            }

            @Override
            protected ICompressionFactory getCompressionFactory() {
                return storage.getCompressionFactory();
            }

            @Override
            protected OutputStream newCompressor(final OutputStream out) {
                return getCompressionFactory().newCompressor(out, ATimeSeriesUpdater.LARGE_COMPRESSOR);
            }

        };
    }

    public V getFirstValue() {
        Optional<V> cachedFirstValueCopy = cachedFirstValue;
        if (cachedFirstValueCopy == null) {
            final ArrayList<? extends MemoryFileSummary> list = getAllRangeKeys().getList();
            if (list.isEmpty()) {
                cachedFirstValueCopy = Optional.empty();
            } else {
                final MemoryFileSummary latestValue = list.get(0);
                final V firstValue;
                if (latestValue == null) {
                    firstValue = null;
                } else {
                    firstValue = latestValue.getFirstValue(valueSerde);
                }
                cachedFirstValueCopy = Optional.ofNullable(firstValue);
            }
            cachedFirstValue = cachedFirstValueCopy;
        }
        return cachedFirstValueCopy.orElse(null);
    }

    public V getLastValue() {
        Optional<V> cachedLastValueCopy = cachedLastValue;
        if (cachedLastValueCopy == null) {
            final ArrayList<? extends MemoryFileSummary> list = getAllRangeKeys().getList();
            if (list.isEmpty()) {
                cachedLastValueCopy = Optional.empty();
            } else {
                final MemoryFileSummary latestValue = list.get(list.size() - 1);
                final V lastValue;
                if (latestValue == null) {
                    lastValue = null;
                } else {
                    lastValue = latestValue.getLastValue(valueSerde);
                }
                cachedLastValueCopy = Optional.ofNullable(lastValue);
            }
            cachedLastValue = cachedLastValueCopy;
        }
        return cachedLastValueCopy.orElse(null);
    }

    public FDate getLastValueEndTime() {
        final V lastValue = getLastValue();
        if (lastValue == null) {
            return null;
        }
        return extractEndTime(lastValue);
    }

    public synchronized void deleteAll() {
        directoryHashKey.getDirectoryHashKeyVersion().incrementVersion();
        storage.deleteRange_latestValueLookupTable(hashKey);
        storage.deleteRange_nextValueLookupTable(hashKey);
        storage.deleteRange_previousValueLookupTable(hashKey);
        clearCaches();
    }

    /**
     * Discards the persistent lookup partitions together with this wrapper's in-memory metadata and lookup index
     * caches, so a consumer cannot observe indices computed by an earlier consumer even when this cache instance is
     * reused by the resolver. Payload result entries remain valid because stored rows were not changed.
     */
    public synchronized void resetLookupPartitions() {
        storage.resetLookupPartitions(hashKey);
        invalidateMetadataAndLookups();
    }

    /**
     * Full reset: the payload entries in FileBufferCache and the per-key result cache are dropped along with all
     * metadata/lookup state. Call on deleteAll/deleteRange, or after a publish that rewrote the chain or replaced its tail
     * record (the payload summaries those cached entries name are then gone).
     */
    public void clearCaches() {
        FileBufferCache.remove(hashKey);
        resultCache.invalidateAll();
        invalidateMetadataAndLookups();
    }

    /**
     * Invalidation after an append-only delta publish: the summaries already cached in FileBufferCache and this cache's
     * resultCache stay valid under their unchanged keys, so only the range/key list, boundary values, size, positional
     * lookup caches and the lookup table delegate are cleared and the new generation becomes visible.
     */
    public void clearCachesAfterAppend() {
        invalidateMetadataAndLookups();
    }

    private void invalidateMetadataAndLookups() {
        allRangeKeysInitLock.lock();
        try {
            cachedAllRangeKeys.set(null);
        } finally {
            allRangeKeysInitLock.unlock();
        }
        cachedFirstValue = null;
        cachedLastValue = null;
        cachedSize = -1L;
        latestValueIndexLookupCache.clear();
        nextValueIndexLookupCache.clear();
        previousValueIndexLookupCache.clear();
        memoryFileLookupTable.clear();
        lastResetIndex.incrementAndGet();
    }

    public V getLatestValue(final FDate date) {
        switch (lookupMode) {
        case Value:
            return getLatestValueByValue(date);
        case ValueUntilIndexAvailable:
        case Index:
            return getLatestValueByIndex(date);
        default:
            throw UnknownArgumentException.newInstance(TimeSeriesLookupMode.class, lookupMode);
        }
    }

    private V getLatestValueByIndex(final FDate date) {
        final ALatestValueByIndexCache<V> latestValueByIndexCache = latestValueByIndexCacheHolder.get();
        return latestValueByIndexCache.getLatestValueByIndex(date);
    }

    public long getLatestValueIndex(final FDate date) {
        final long valueIndex = latestValueIndexLookupCache.get(date);
        return valueIndex;
    }

    private long latestValueIndexLookup(final FDate date) {
        final MemoryFileSummary summary = getLatestRangeKey(date);
        if (summary == null) {
            return -1L;
        }
        try (IFileBufferCacheResult<V> result = getResultCached("latestValueLookupCache.loadValue", summary,
                DisabledLock.INSTANCE)) {
            final int latestValueIndex = result.getLatestValueIndex(extractEndTime, date);
            if (latestValueIndex == -1 && getFirstValue() != null) {
                return 0L;
            }
            if (latestValueIndex == -1) {
                return -1L;
            }
            return summary.getPrecedingValueCount() + latestValueIndex;
        }
    }

    public V getLatestValue(final long index) {
        if (index >= size() - 1) {
            return getLastValue();
        }
        if (index <= 0) {
            return getFirstValue();
        }
        final MemoryFileSummary summary = getLatestRangeKeyIndex(index);
        if (summary == null) {
            return null;
        }
        try (IFileBufferCacheResult<V> result = getResultCached("latestValueLookupCache.loadValue", summary,
                DisabledLock.INSTANCE)) {
            final long rowIndex = index - summary.getPrecedingValueCount();
            final V latestValue = result.getLatestValue(Integers.checkedCast(rowIndex));
            if (latestValue == null) {
                return getFirstValue();
            }
            return latestValue;
        }
    }

    /**
     * Resolves the position of the latest value at or before [date] together with that value from one loaded
     * segment result. A summary before the first value falls back to index zero and the first value (the same fallback
     * as {@link #latestValueIndexLookup(FDate)} followed by {@link #getLatestValue(long)}), and an empty range answers
     * index {@code -1} with a null value.
     */
    public IndexedValue<V> getLatestValueIndexAndValue(final FDate date) {
        final MemoryFileSummary summary = getLatestRangeKey(date);
        if (summary == null) {
            return new IndexedValue<>(-1L, null);
        }
        try (IFileBufferCacheResult<V> result = getResultCached("latestValueLookupCache.loadValue", summary,
                DisabledLock.INSTANCE)) {
            final int latestValueIndex = result.getLatestValueIndex(extractEndTime, date);
            if (latestValueIndex == -1) {
                final V firstValue = getFirstValue();
                if (firstValue != null) {
                    return new IndexedValue<>(0L, firstValue);
                }
                return new IndexedValue<>(-1L, null);
            }
            final long combinedIndex = summary.getPrecedingValueCount() + latestValueIndex;
            final V latestValue = result.getLatestValue(latestValueIndex);
            if (latestValue == null) {
                return new IndexedValue<>(combinedIndex, getFirstValue());
            }
            return new IndexedValue<>(combinedIndex, latestValue);
        }
    }

    private V getLatestValueByValue(final FDate date) {
        final int version = directoryHashKey.getDirectoryHashKeyVersion().getVersion();
        final int indexNumber = memoryFileLookupTable.getCurrentIndexNumber();
        final SingleValue value = storage.getOrLoad_latestValueLookupTable(hashKey, version, indexNumber, date, () -> {
            final MemoryFileSummary summary = getLatestRangeKey(date);
            if (summary == null) {
                return null;
            }
            try (IFileBufferCacheResult<V> result = getResultCached("latestValueLookupCache.loadValue", summary,
                    DisabledLock.INSTANCE)) {
                V latestValue = result.getLatestValue(extractEndTime, date);
                if (latestValue == null) {
                    latestValue = getFirstValue();
                }
                if (latestValue == null) {
                    return null;
                }
                return new SingleValue(valueSerde, latestValue);
            }
        });
        if (value == null) {
            return null;
        }
        return value.getValue(valueSerde);
    }

    public long size() {
        long cachedSizeCopy = cachedSize;
        if (cachedSizeCopy == -1L) {
            final ArrayList<? extends MemoryFileSummary> list = getAllRangeKeys().getList();
            if (list.isEmpty()) {
                cachedSizeCopy = 0;
            } else {
                final MemoryFileSummary lastValue = list.get(list.size() - 1);
                cachedSizeCopy = lastValue.getCombinedValueCount();
            }
            cachedSize = cachedSizeCopy;
        }
        return cachedSizeCopy;
    }

    public long size(final FDate from, final FDate to) {
        switch (lookupMode) {
        case Value:
            return sizeByValue(from, to);
        case ValueUntilIndexAvailable:
        case Index:
            return sizeByIndex(from, to);
        default:
            throw UnknownArgumentException.newInstance(TimeSeriesLookupMode.class, lookupMode);
        }
    }

    private long sizeByValue(final FDate from, final FDate to) {
        long size = 0L;
        try (ICloseableIterator<MemoryFileSummary> fileIterator = readRangeFiles(from, to, DisabledLock.INSTANCE, null)
                .iterator()) {
            boolean first = true;
            while (fileIterator.hasNext()) {
                final MemoryFileSummary summary = fileIterator.next();
                if (first) {
                    first = false;
                    try (IFileBufferCacheResult<V> serializingCollection = getResultCached(READ_RANGE_VALUES, summary,
                            DisabledLock.INSTANCE)) {
                        size += serializingCollection.size(extractEndTime, from, to);
                    }
                } else if (fileIterator.hasNext()) {
                    size += summary.getValueCount();
                } else {
                    try (IFileBufferCacheResult<V> serializingCollection = getResultCached(READ_RANGE_VALUES, summary,
                            DisabledLock.INSTANCE)) {
                        size += serializingCollection.size(extractEndTime, from, to);
                    }
                }
            }
        }
        return size;
    }

    private long sizeByIndex(final FDate from, final FDate to) {
        final long toIndex = getLatestValueIndex(to);
        if (toIndex < 0) {
            return 0L;
        }
        long fromIndex = Longs.max(0, getLatestValueIndex(from));
        final V fromValue = getLatestValue(fromIndex);
        final FDate fromValueKey = extractEndTime(fromValue);
        if (fromValueKey.isBeforeNotNullSafe(from)) {
            fromIndex++;
        }
        return toIndex - fromIndex + 1;
    }

    public V getPreviousValue(final FDate date, final int shiftBackUnits) {
        switch (lookupMode) {
        case Value:
            return getPreviousValueByValue(date, shiftBackUnits);
        case ValueUntilIndexAvailable:
        case Index:
            return getPreviousValueByIndex(date, shiftBackUnits);
        default:
            throw UnknownArgumentException.newInstance(TimeSeriesLookupMode.class, lookupMode);
        }
    }

    private V getPreviousValueByIndex(final FDate date, final int shiftBackUnits) {
        assertShiftUnitsPositiveNonZero(shiftBackUnits);
        final V firstValue = getFirstValue();
        if (firstValue == null) {
            return null;
        }
        final FDate firstTime = extractEndTime(firstValue);
        if (date.isBeforeOrEqualToNotNullSafe(firstTime)) {
            return firstValue;
        } else {
            final IndexedValue<V> valueIndex = previousValueIndexLookupCache
                    .get(new RangeShiftUnitsKey(date, shiftBackUnits));
            final V value = valueIndex.getValue();
            if (value != null) {
                return value;
            }
            return getLatestValue(valueIndex.getIndex());
        }
    }

    private IndexedValue<V> previousValueIndexLookup(final FDate date, final int shiftBackUnits) {
        final AShiftBackUnitsLoopLongIndex<V> shiftBackLoop = new AShiftBackUnitsLoopLongIndex<V>(date,
                shiftBackUnits) {
            @Override
            protected V getLatestValue(final long index) {
                return TimeSeriesLookupStorageCache.this.getLatestValue(index);
            }

            @Override
            protected long getLatestValueIndex(final FDate date) {
                return TimeSeriesLookupStorageCache.this.getLatestValueIndex(date);
            }

            @Override
            protected FDate extractEndTime(final V value) {
                return TimeSeriesLookupStorageCache.this.extractEndTime(value);
            }

            @Override
            protected long size() {
                return TimeSeriesLookupStorageCache.this.size();
            }
        };
        shiftBackLoop.loop();
        return new IndexedValue<>(shiftBackLoop.getPrevValueIndex(), shiftBackLoop.getPrevValue());
    }

    private V getPreviousValueByValue(final FDate date, final int shiftBackUnits) {
        assertShiftUnitsPositiveNonZero(shiftBackUnits);
        final V firstValue = getFirstValue();
        if (firstValue == null) {
            return null;
        }
        final FDate firstTime = extractEndTime(firstValue);
        if (date.isBeforeOrEqualToNotNullSafe(firstTime)) {
            return firstValue;
        } else {
            final int version = directoryHashKey.getDirectoryHashKeyVersion().getVersion();
            final int indexNumber = memoryFileLookupTable.getCurrentIndexNumber();
            final SingleValue value = storage.getOrLoad_previousValueLookupTable(hashKey, version, indexNumber, date,
                    shiftBackUnits, () -> {
                        final ShiftBackUnitsLoop<V> shiftBackLoop = new ShiftBackUnitsLoop<>(date, shiftBackUnits,
                                extractEndTime);
                        final ICloseableIterator<V> rangeValuesReverse = readRangeValuesReverse(date, null,
                                DisabledLock.INSTANCE, file -> {
                                    final boolean skip = shiftBackLoop.getPrevValue() != null
                                            && file.getValueCount() < shiftBackLoop.getShiftBackRemaining();
                                    if (skip) {
                                        shiftBackLoop.skip(file.getValueCount());
                                    }
                                    return skip;
                                });
                        shiftBackLoop.loop(rangeValuesReverse);
                        return new SingleValue(valueSerde, shiftBackLoop.getPrevValue());
                    });
            return value.getValue(valueSerde);
        }

    }

    public V getNextValue(final FDate date, final int shiftForwardUnits) {
        switch (lookupMode) {
        case Value:
            return getNextValueByValue(date, shiftForwardUnits);
        case ValueUntilIndexAvailable:
        case Index:
            return getNextValueByIndex(date, shiftForwardUnits);
        default:
            throw UnknownArgumentException.newInstance(TimeSeriesLookupMode.class, lookupMode);
        }
    }

    private V getNextValueByIndex(final FDate date, final int shiftForwardUnits) {
        assertShiftUnitsPositiveNonZero(shiftForwardUnits);
        final V lastValue = getLastValue();
        if (lastValue == null) {
            return null;
        }
        final FDate lastTime = extractEndTime(lastValue);
        if (date.isAfterOrEqualToNotNullSafe(lastTime)) {
            return lastValue;
        } else {
            final IndexedValue<V> valueIndex = nextValueIndexLookupCache
                    .get(new RangeShiftUnitsKey(date, shiftForwardUnits));
            final V value = valueIndex.getValue();
            if (value != null) {
                return value;
            }
            return getLatestValue(valueIndex.getIndex());
        }
    }

    private IndexedValue<V> nextValueIndexLookup(final FDate date, final int shiftForwardUnits) {
        final AShiftForwardUnitsLoopLongIndex<V> shiftForwardLoop = new AShiftForwardUnitsLoopLongIndex<V>(date,
                shiftForwardUnits) {
            @Override
            protected V getLatestValue(final long index) {
                return TimeSeriesLookupStorageCache.this.getLatestValue(index);
            }

            @Override
            protected long getLatestValueIndex(final FDate date) {
                return TimeSeriesLookupStorageCache.this.getLatestValueIndex(date);
            }

            @Override
            protected FDate extractEndTime(final V value) {
                return TimeSeriesLookupStorageCache.this.extractEndTime(value);
            }

            @Override
            protected long size() {
                return TimeSeriesLookupStorageCache.this.size();
            }
        };
        shiftForwardLoop.loop();
        return new IndexedValue<>(shiftForwardLoop.getNextValueIndex(), shiftForwardLoop.getNextValue());
    }

    private V getNextValueByValue(final FDate date, final int shiftForwardUnits) {
        assertShiftUnitsPositiveNonZero(shiftForwardUnits);
        final V lastValue = getLastValue();
        if (lastValue == null) {
            return null;
        }
        final FDate lastTime = extractEndTime(lastValue);
        if (date.isAfterOrEqualToNotNullSafe(lastTime)) {
            return lastValue;
        } else {
            final int version = directoryHashKey.getDirectoryHashKeyVersion().getVersion();
            final int indexNumber = memoryFileLookupTable.getCurrentIndexNumber();
            final SingleValue value = storage.getOrLoad_nextValueLookupTable(hashKey, version, indexNumber, date,
                    shiftForwardUnits, () -> {
                        final ShiftForwardUnitsLoop<V> shiftForwardLoop = new ShiftForwardUnitsLoop<>(date,
                                shiftForwardUnits, extractEndTime);
                        final ICloseableIterator<V> rangeValues = readRangeValues(date, null, DisabledLock.INSTANCE,
                                new ISkipMemoryFileSummaryFunction() {
                                    @Override
                                    public boolean skipFile(final MemoryFileSummary file) {
                                        final boolean skip = shiftForwardLoop.getNextValue() != null
                                                && file.getValueCount() < shiftForwardLoop.getShiftForwardRemaining();
                                        if (skip) {
                                            shiftForwardLoop.skip(file.getValueCount());
                                        }
                                        return skip;
                                    }
                                });
                        shiftForwardLoop.loop(rangeValues);
                        return new SingleValue(valueSerde, shiftForwardLoop.getNextValue());
                    });
            return value.getValue(valueSerde);
        }
    }

    /**
     * Which check indicted the store, or {@link #NONE} when nothing did. The boolean answer cannot drive recovery:
     * "inconsistent" today means "delete the key and re-fetch", and the reasons below differ in whether that is the
     * right act. Two of them deserve their ambiguity to be stated rather than coded around:
     * <ul>
     * <li>{@link #HIGH_WATER_AHEAD_OF_CHAIN} cannot distinguish an attestation left stale by an interrupted publish
     * from a chain that lost its tail WHOLE (payload file plus the summaries naming it, gone together) - in the second
     * case the shortened chain is self-consistent by construction and the attestation is the only witness that
     * anything was there. A read path has nothing else to ask, which is why the reset answer is kept for both;
     * resolving it needs a writer's intent, not a smarter reader.</li>
     * <li>{@link #FILES_BEYOND_HIGH_WATER} is the inverse: the files hold more bytes than any account of them, i.e. a
     * published file carrying unpublished trailing bytes, which the publish rules of
     * {@link TimeSeriesUpdateTransaction#commitSegmentBoundary} forbid.</li>
     * </ul>
     */
    public enum InconsistencyReason {
        NONE,
        NO_UPDATED_MARKER,
        INVALID_SERIALIZATION,
        NAMED_FILE_SHORTER_THAN_CLAIMED,
        CONTRADICTORY_SUMMARY,
        NO_SUMMARIES,
        CORRUPT_STORAGE,
        HIGH_WATER_AHEAD_OF_CHAIN,
        FILES_BEYOND_HIGH_WATER
    }

    /**
     * The reason of the most recent {@link #isEmptyOrInconsistent()} pass on this cache. Read without a second walk,
     * because the walk is the expensive part; a consumer that wants a fresh answer calls {@link
     * #isEmptyOrInconsistent()} first.
     */
    public InconsistencyReason getLastInconsistencyReason() {
        return lastInconsistencyReason;
    }

    public boolean isEmptyOrInconsistent() {
        // if the directory is not populated yet, we treat it as empty
        if (!directoryHashKey.getDirectoryHashKeyVersion().getUpdatedMarkerFile().exists()) {
            lastInconsistencyReason = InconsistencyReason.NO_UPDATED_MARKER;
            return true;
        }

        final InconsistencyReason serializationReason = getSerializationInconsistency();
        if (serializationReason != InconsistencyReason.NONE) {
            lastInconsistencyReason = serializationReason;
            return true;
        }
        final MemoryFileMetadata metadata = memoryFileLookupTable.getMetadata();
        final long expectedMemoryFileSize;
        final Integer attestedIndexNumber;
        try (ICloseableProperties properties = metadata.getProperties()) {
            expectedMemoryFileSize = metadata.getExpectedMemoryFileSize(properties);
            attestedIndexNumber = metadata.getExpectedMemoryFileGeneration(properties);
        }
        long calculatedMemoryFileSize = 0;
        long actualMemoryFileSize = 0;
        MemoryFileSummary prevSummary = null;
        File prevMemoryFile = null;

        try (ICloseableIterator<MemoryFileSummary> summaries = readRangeFiles(null, null, DisabledLock.INSTANCE, null)
                .iterator()) {
            boolean noFileFound = true;
            while (summaries.hasNext()) {
                final MemoryFileSummary summary = summaries.next();
                final File memoryFile = new File(summary.getMemoryResourceUri());
                final long memoryFileLength = memoryFile.length();
                calculatedMemoryFileSize = summary.getCombinedMemoryFileSize();
                if (!Objects.equals(prevMemoryFile, memoryFile)) {
                    actualMemoryFileSize += memoryFileLength;
                }
                if (calculatedMemoryFileSize > actualMemoryFileSize) {
                    lastInconsistencyReason = InconsistencyReason.NAMED_FILE_SHORTER_THAN_CLAIMED;
                    log.warn("Table data for [%s] is inconsistent and needs to be reset. Empty file: [%s]", hashKey,
                            summary);
                    return true;
                }
                try {
                    assertSummary(prevSummary, summary);
                } catch (final Throwable t) {
                    log.warn(
                            "Table data for [%s] is inconsistent and needs to be reset. Inconsistent summary file [%s]: [%s]",
                            hashKey, t.toString(), summary);
                    lastInconsistencyReason = InconsistencyReason.CONTRADICTORY_SUMMARY;
                    return true;
                }
                prevSummary = summary;
                prevMemoryFile = memoryFile;
                noFileFound = false;
            }
            if (noFileFound) {
                lastInconsistencyReason = InconsistencyReason.NO_SUMMARIES;
                return true;
            }
            if (expectedMemoryFileSize != MemoryFileMetadata.MISSING_EXPECTED_MEMORY_FILE_SIZE) {
                final int currentIndexNumber = memoryFileLookupTable.getCurrentIndexNumber();
                if (attestedIndexNumber != null && attestedIndexNumber.intValue() != currentIndexNumber) {
                    //The attestation names an index generation that is not the chain being read: the publish that
                    //wrote it was interrupted between the properties upload and the generation rename, so the
                    //high-water describes bytes this store never held. The chain that IS present has already been
                    //checked record by record against the files it names above; comparing it against another
                    //generation's attestation is a false positive, and its cost is a wiped key and a re-download.
                    //the success path below records NONE: a skip is not an indictment
                    log.debug(
                            "Skipping the ExpectedMemoryFileSize comparison for [%s]: the attestation names index generation [%s], the newest generation present is [%s]",
                            hashKey, attestedIndexNumber, currentIndexNumber);
                } else {
                    if (expectedMemoryFileSize != calculatedMemoryFileSize) {
                        lastInconsistencyReason = InconsistencyReason.HIGH_WATER_AHEAD_OF_CHAIN;
                        log.warn(
                                "Table data for [%s] is inconsistent and needs to be reset. ExpectedMemoryFileSize[%s] != CalculatedMemoryFileSize[%s]",
                                hashKey, expectedMemoryFileSize, calculatedMemoryFileSize);
                        return true;
                    }
                    if (actualMemoryFileSize != expectedMemoryFileSize) {
                        lastInconsistencyReason = InconsistencyReason.FILES_BEYOND_HIGH_WATER;
                        log.warn(
                                "Table data for [%s] is inconsistent and needs to be reset. ActualMemoryFileSize[%s] != ExpectedMemoryFileSize[%s]",
                                hashKey, actualMemoryFileSize, expectedMemoryFileSize);
                        return true;
                    }
                }
            }
            lastInconsistencyReason = InconsistencyReason.NONE;
            return false;
        }
    }

    /**
     * Which indictment a read of the chain produces, or {@link InconsistencyReason#NONE} when the chain decodes. The
     * two failure layers must not be collapsed into one boolean: a serde that cannot map a class code is a VERSION
     * mismatch (the bytes are intact, the meaning of them moved), while a stream that will not decode means the BYTES
     * themselves are suspect. A recovery that is allowed to keep an existing prefix behaves differently for the two,
     * which is the whole reason {@link InconsistencyReason#CORRUPT_STORAGE} exists - and until this split it was
     * declared and never assigned, so a corrupt stream was recorded as a serde failure.
     */
    private InconsistencyReason getSerializationInconsistency() {
        try {
            getFirstValue();
            getLastValue();
            return InconsistencyReason.NONE;
        } catch (final Throwable t) {
            if (Throwables.isCausedByType(t, SerializationException.class)) {
                //e.g. fst: unable to find class for code 88 after version upgrade
                log.warn(
                        "Table data for [%s] is inconsistent and needs to be reset. Exception during deserialization: %s",
                        hashKey, t.toString());
                return InconsistencyReason.INVALID_SERIALIZATION;
            }
            if (Throwables.isCausedByType(t, java.io.IOException.class)) {
                //The old else-branch assumed the serde can only throw SerializationException. It cannot: reading a
                //stored stream that has lost bytes to corruption fails in the compression layer with an IOException
                //("Stream is corrupted" from the LZ4 block reader), and propagating THAT out of the consistency check
                //means the state is never healed - the consumer asked whether the store is rebuildable, was handed an
                //exception instead of an answer, and the key stays broken. A store that cannot be read is by
                //definition inconsistent, whatever layer noticed it.
                log.warn(
                        "Table data for [%s] is inconsistent and needs to be reset. The stored stream cannot be read: %s",
                        hashKey, t.toString());
                return InconsistencyReason.CORRUPT_STORAGE;
            }
            //neither a serde failure nor a stream failure: this is our own bug, and hiding it as an inconsistency
            //would send the consumer to re-download data that was never damaged
            throw Throwables.propagate(t);
        }
    }

    public void assertSummary(final MemoryFileSummary prevSummary, final MemoryFileSummary summary) {
        final V firstValue = summary.getFirstValue(valueSerde);
        final FDate firstValueTime = extractEndTime(firstValue);

        final FDate summaryFirstValueEndTime = summary.getFirstValueEndTime();
        if (summaryFirstValueEndTime != null && !summaryFirstValueEndTime.equalsNotNullSafe(firstValueTime)) {
            throw new IllegalStateException("summary.firstValueEndTime[" + summaryFirstValueEndTime
                    + "] != summary.firstValue.endTime[" + firstValueTime + "]");
        }

        if (summary.getValueCount() < 0) {
            throw new IllegalStateException("valueCount[" + summary.getValueCount() + "] cannot be negative");
        }
        if (summary.getMemoryLength() < 0) {
            throw new IllegalStateException("memoryLength[" + summary.getMemoryLength() + "] cannot be negative");
        }
        if (summary.getMemoryOffset() < 0) {
            throw new IllegalStateException("memoryOffset[" + summary.getMemoryOffset() + "] cannot be negative");
        }

        if (prevSummary != null) {
            final V precedingLastValue = prevSummary.getLastValue(valueSerde);
            final FDate precedingLastValueTime = extractEndTime(precedingLastValue);

            if (precedingLastValueTime.isAfterNotNullSafe(firstValueTime)) {
                throw new IllegalStateException("precedingLastValueTime [" + precedingLastValueTime
                        + "] should not be after firstValueTime [" + firstValueTime + "]");
            }

            final long expectedPrecedingValueCount = prevSummary.getPrecedingValueCount() + prevSummary.getValueCount();
            if (summary.getPrecedingValueCount() != expectedPrecedingValueCount) {
                throw new IllegalStateException("precedingValueCount[" + summary.getPrecedingValueCount()
                        + "] != expectedPrecedingValueCount[" + expectedPrecedingValueCount + "]");
            }

            final long memoryOffset = summary.getPrecedingMemoryOffset() + summary.getMemoryOffset();
            final long expectedMemoryOffset = prevSummary.getCombinedMemoryFileSize();
            if (memoryOffset != expectedMemoryOffset) {
                throw new IllegalStateException(
                        "memoryOffset[" + memoryOffset + "] != expectedMemoryOffset[" + expectedMemoryOffset + "]");
            }
        } else {
            MemoryFiles.assertFirstSummary(summary.getPrecedingMemoryOffset(), summary.getMemoryOffset(),
                    summary.getPrecedingValueCount());
        }

        final V lastValue = summary.getLastValue(valueSerde);
        final FDate lastValueTime = extractEndTime(lastValue);
        if (firstValueTime.isAfterNotNullSafe(lastValueTime)) {
            throw new IllegalStateException("firstValueTime [" + firstValueTime
                    + "] should not be after lastValueTime [" + lastValueTime + "]");
        }
    }

    /**
     * When shouldRedoLastFile=true the last file is replaced by a new updated one (so the files do not get fragmented
     * too much between updates). The attempt local data files of this attempt make the redo safe: it writes files of
     * its own and leaves the replaced file of the previously published generation untouched.
     */
    public synchronized TimeSeriesUpdateTransaction<V> newUpdateTransaction(final boolean shouldRedoLastFile) {
        return newUpdateTransaction(shouldRedoLastFile, true);
    }

    /**
     * @param redoDropsLastValue whether the redo of an {@code '_incomplete_'} shard may drop that shard's last record.
     *        True is the long-standing behaviour and is right for a period-valued store, where the last record can be a
     *        bar whose window has not closed and the source is asked to answer that position again. For a point-valued
     *        store - ticks, trades - no record can be half written, and the drop is then pure loss: measured 2026-12-06
     *        a supply that answers the window with nothing costs one published record per redo pass, the published
     *        frontier moves backward, and the key still reports itself consistent
     *        (TimeSeriesSilentSupplyRedoLosesOneValuePerPassTest). A caller that passes false re-stages every record of
     *        the shard and asks the source strictly above the last one, so a silent supply can no longer shrink the
     *        chain and no coverage gap is reported.
     */
    public synchronized TimeSeriesUpdateTransaction<V> newUpdateTransaction(final boolean shouldRedoLastFile,
            final boolean redoDropsLastValue) {
        maybeUpdateIndex();
        final MemoryFileSummary latestSummary = getLastRangeKey();
        final String epochLocalDataId = MemoryFiles.newEpochLocalDataId();
        final FDate updateFrom;
        final List<V> lastValues;
        final long precedingMemoryOffset;
        final long memoryOffset;
        final long precedingValueCount;
        final FDate resumeAfterEndTime;
        if (latestSummary != null) {
            final FDate latestRangeKey;
            if (shouldRedoLastFile && MemoryFiles.isIncompleteMemoryFile(latestSummary.getMemoryResourceUri())) {
                lastValues = new ArrayList<V>();
                try (ICloseableIterator<V> lastColl = newIterableResult("prepareForUpdate", latestSummary,
                        DisabledLock.INSTANCE).iterator()) {
                    Lists.toListWithoutHasNext(lastColl, lastValues);
                }
                if (!lastValues.isEmpty()) {
                    final V lastValue;
                    if (redoDropsLastValue) {
                        //remove last value because it might be an incomplete bar
                        lastValue = lastValues.remove(lastValues.size() - 1);
                    } else {
                        //a point-valued store: the record cannot be half written, so keep it and re-ask above it
                        lastValue = lastValues.get(lastValues.size() - 1);
                    }
                    precedingMemoryOffset = latestSummary.getPrecedingMemoryOffset();
                    memoryOffset = latestSummary.getMemoryOffset();
                    precedingValueCount = latestSummary.getPrecedingValueCount();
                    updateFrom = extractEndTime(lastValue);
                    //the removed last value comes back from the source, everything before it is re-written from
                    //lastValues, so nothing is excluded by its end time. When it was NOT removed the opposite holds:
                    //the source re-offering that same position is a duplicate, and it must not be written twice
                    resumeAfterEndTime = redoDropsLastValue ? null : updateFrom;
                    latestRangeKey = latestSummary.getFirstValueEndTime();
                } else {
                    precedingMemoryOffset = latestSummary.getPrecedingMemoryOffset();
                    memoryOffset = latestSummary.getMemoryOffset() + latestSummary.getMemoryLength();
                    precedingValueCount = latestSummary.getPrecedingValueCount() + latestSummary.getValueCount();
                    updateFrom = latestSummary.getFirstValueEndTime();
                    resumeAfterEndTime = null;
                    latestRangeKey = latestSummary.getFirstValueEndTime().addPicoseconds(1);
                }
            } else {
                //the last published file is a complete one: a boundary commit publishes complete segments only, so an
                //attempt that continues such a store resumes a previous attempt that died mid-pass. The resume point
                //is the last value the store holds, not the first value of the last file - continuing at the first
                //value would hand the already stored values back to the writer and break the summary chain.
                final FDate lastPublishedValueEndTime = extractEndTime(latestSummary.getLastValue(valueSerde));
                lastValues = Collections.emptyList();
                precedingMemoryOffset = latestSummary.getPrecedingMemoryOffset();
                memoryOffset = latestSummary.getMemoryOffset() + latestSummary.getMemoryLength();
                precedingValueCount = latestSummary.getPrecedingValueCount() + latestSummary.getValueCount();
                updateFrom = lastPublishedValueEndTime;
                resumeAfterEndTime = lastPublishedValueEndTime;
                latestRangeKey = latestSummary.getFirstValueEndTime().addPicoseconds(1);
            }
            storage.deleteRange_latestValueLookupTable(hashKey, latestRangeKey);
            storage.deleteRange_nextValueLookupTable(hashKey); //we cannot be sure here about the date since shift keys can be arbitrarily large
            storage.deleteRange_previousValueLookupTable(hashKey, latestRangeKey);
            latestValueIndexLookupCache.clear();
            nextValueIndexLookupCache.clear();
            previousValueIndexLookupCache.clear();
            lastResetIndex.incrementAndGet();
        } else {
            updateFrom = null;
            lastValues = Collections.emptyList();
            precedingMemoryOffset = 0L;
            memoryOffset = 0L;
            precedingValueCount = 0L;
            resumeAfterEndTime = null;
        }
        //the attempt writes data files of its own, so its byte space starts at 0 while the preceding offset keeps the
        //running total over the files the published generation references
        final long transactionPrecedingMemoryOffset = precedingMemoryOffset + memoryOffset;
        final long transactionMemoryOffset = 0L;
        return new TimeSeriesUpdateTransaction<>(this, updateFrom, lastValues, transactionPrecedingMemoryOffset,
                transactionMemoryOffset, precedingValueCount, epochLocalDataId, resumeAfterEndTime);
    }

    public synchronized void maybeUpdateIndex() {
        if (!memoryFileLookupTable.isUpdatedIndexAvailable()) {
            return;
        }
        clearCaches();
    }

    private void assertShiftUnitsPositiveNonZero(final int shiftUnits) {
        if (shiftUnits < 0) {
            throw new IllegalArgumentException("shiftUnits needs to be a positive or zero value: " + shiftUnits);
        }
    }

    private ArrayFileBufferCacheResult<MemoryFileSummary> getAllRangeKeys() {
        ArrayFileBufferCacheResult<MemoryFileSummary> cachedAllRangeKeysCopy = cachedAllRangeKeys.get();
        if (cachedAllRangeKeysCopy == null) {
            allRangeKeysInitLock.lock();
            try {
                cachedAllRangeKeysCopy = cachedAllRangeKeys.get();
                if (cachedAllRangeKeysCopy == null) {
                    try (ICloseableIterator<MemoryFileSummary> range = memoryFileLookupTable.range()) {
                        final ArrayList<MemoryFileSummary> allRangeKeys = new ArrayList<>();
                        Lists.toListWithoutHasNext(range, allRangeKeys);
                        cachedAllRangeKeysCopy = new ArrayFileBufferCacheResult<MemoryFileSummary>(
                                new TextDescription("%s[%s].getAllRangeKeys()",
                                        TimeSeriesLookupStorageCache.class.getSimpleName(), hashKey),
                                allRangeKeys);
                        cachedAllRangeKeys.set(cachedAllRangeKeysCopy);
                    }
                }
            } finally {
                allRangeKeysInitLock.unlock();
            }
        }
        return cachedAllRangeKeysCopy;
    }

    private final class LatestValueByIndexCache extends ALatestValueByIndexCache<V> {
        @Override
        protected long getLatestValueIndex(final FDate key) {
            return TimeSeriesLookupStorageCache.this.getLatestValueIndex(key);
        }

        @Override
        protected V getLatestValue(final long index) {
            return TimeSeriesLookupStorageCache.this.getLatestValue(index);
        }

        @Override
        protected FDate extractEndTime(final V value) {
            return TimeSeriesLookupStorageCache.this.extractEndTime(value);
        }

        @Override
        protected int getLastResetIndex() {
            return lastResetIndex.get();
        }
    }

    private static final class MmapInputStream extends SimpleDelegateInputStream {
        private IMemoryMappedFile mmapFile;
        private Lock lock;

        private MmapInputStream(final Lock lock, final InputStream delegate, final IMemoryMappedFile mmapFile) {
            super(delegate);
            this.lock = lock;
            this.mmapFile = mmapFile;
        }

        /**
         * pattern similar to PreLockedDelegateInputStream
         */
        @Override
        public void close() throws IOException {
            if (lock != null) {
                synchronized (this) {
                    final Lock lockCopy = lock;
                    if (lockCopy != null) {
                        final IMemoryMappedFile mmapFileCopy = mmapFile;
                        if (mmapFileCopy != null) {
                            super.close();
                            synchronized (mmapFileCopy.getRefCountLock()) {
                                mmapFileCopy.decrementRefCount();
                            }
                            mmapFile = null;
                        }
                        lockCopy.unlock();
                        lock = null;
                    }
                }
            }
        }
    }

    /**
     * The resolved position and the value already loaded for it, so a caller can answer both from one result load.
     */
    public static final class IndexedValue<_V> {
        private final long index;
        private final _V value;

        public IndexedValue(final long index, final _V value) {
            this.index = index;
            this.value = value;
        }

        public long getIndex() {
            return index;
        }

        public _V getValue() {
            return value;
        }
    }

    @SuppressWarnings("rawtypes")
    static final class ResultCacheKey implements Supplier<IFileBufferSource> {

        private final TimeSeriesLookupStorageCache cache;
        private final String method;
        private final MemoryFileSummary summary;
        private final ILock readLock;
        private IFileBufferSource source;
        private final int hashCode;

        ResultCacheKey(final TimeSeriesLookupStorageCache cache, final String method, final MemoryFileSummary summary,
                final ILock readLock) {
            this.cache = cache;
            this.method = method;
            this.summary = summary;
            this.readLock = readLock;
            this.hashCode = Objects.hashCode(ResultCacheKey.class, summary);
        }

        ResultCacheKey(final MemoryFileSummary summary, final IFileBufferSource source) {
            this(null, null, summary, null);
            this.source = source;
        }

        @Override
        public IFileBufferSource get() {
            return getSource();
        }

        public MemoryFileSummary getSummary() {
            return summary;
        }

        public IFileBufferSource getSource() {
            if (source == null) {
                source = cache.newResult(method, summary, readLock);
            }
            return source;
        }

        @Override
        public int hashCode() {
            return hashCode;
        }

        @Override
        public boolean equals(final Object obj) {
            if (obj instanceof ResultCacheKey) {
                final ResultCacheKey cObj = (ResultCacheKey) obj;
                //hashCode alone only identifies the bucket - two different segment summaries must never compare
                //equal just because their hash codes collide, else one segment's cached result is served for the
                //other; MemoryFileSummary.equals covers exactly the fields that feed MemoryFileSummary.hashCode,
                //so value-equal summaries keep equal hashCodes and this stays hashCode-consistent
                return hashCode == cObj.hashCode && Objects.equals(summary, cObj.summary);
            }
            return false;
        }

    }

}
