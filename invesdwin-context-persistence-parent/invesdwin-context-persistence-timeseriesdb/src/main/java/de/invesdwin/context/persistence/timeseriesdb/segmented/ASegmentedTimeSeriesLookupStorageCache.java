package de.invesdwin.context.persistence.timeseriesdb.segmented;

import de.invesdwin.util.concurrent.lock.ILock;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Map.Entry;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.Callable;
import java.util.concurrent.CancellationException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.commons.lang3.SerializationException;
import org.springframework.retry.backoff.BackOffPolicy;

import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.lease.TimeSeriesDirectoryHashKeyVersionLeaseRegistry;
import de.invesdwin.context.integration.IntegrationProperties;
import de.invesdwin.context.integration.concurrent.DatabaseThreads;
import de.invesdwin.context.integration.retry.RetryLaterRuntimeException;
import de.invesdwin.context.integration.retry.fast.FastNonBlockingRetryLaterRuntimeException;
import de.invesdwin.context.integration.retry.task.ARetryCallable;
import de.invesdwin.context.integration.retry.task.BackOffPolicies;
import de.invesdwin.context.integration.retry.task.RetryOriginator;
import de.invesdwin.context.log.Log;
import de.invesdwin.context.log.error.Err;
import de.invesdwin.context.persistence.timeseriesdb.IncompleteUpdateRetryableException;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupMode;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache.InconsistencyReason;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesProperties;
import de.invesdwin.context.persistence.timeseriesdb.UpdateAttemptVerdict;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.ITimeSeriesDirectoryHashKey;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.TimeSeriesDirectoryHashKey;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.data.TimeSeriesDirectoryHashKeyVersionData;
import de.invesdwin.context.persistence.timeseriesdb.loop.AShiftBackUnitsLoopLongIndex;
import de.invesdwin.context.persistence.timeseriesdb.loop.AShiftForwardUnitsLoopLongIndex;
import de.invesdwin.context.persistence.timeseriesdb.segmented.finder.ISegmentFinder;
import de.invesdwin.context.persistence.timeseriesdb.segmented.status.ITimeSeriesSegmentStatusTable;
import de.invesdwin.context.persistence.timeseriesdb.segmented.status.RefreshingTimeSeriesSegmentStatusTable;
import de.invesdwin.context.persistence.timeseriesdb.storage.SingleValue;
import de.invesdwin.context.persistence.timeseriesdb.storage.cache.ALatestValueByIndexCache;
import de.invesdwin.context.persistence.timeseriesdb.storage.key.RangeShiftUnitsKey;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.ISkipMemoryFileSummaryFunction;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummary;
import de.invesdwin.context.persistence.timeseriesdb.updater.ALoggingTimeSeriesUpdater;
import de.invesdwin.context.persistence.timeseriesdb.updater.ITimeSeriesUpdater;
import de.invesdwin.context.persistence.timeseriesdb.updater.TimeSeriesUpdaterResult;
import de.invesdwin.util.collections.eviction.EvictionMode;
import de.invesdwin.util.collections.factory.ILockCollectionFactory;
import de.invesdwin.util.collections.iterable.ATransformingIterable;
import de.invesdwin.util.collections.iterable.EmptyCloseableIterable;
import de.invesdwin.util.collections.iterable.FlatteningIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.iterable.skip.ASkippingIterable;
import de.invesdwin.util.collections.loadingcache.ALoadingCache;
import de.invesdwin.util.collections.loadingcache.ILoadingCache;
import de.invesdwin.util.collections.loadingcache.historical.query.impl.ShiftBackUnitsLoop;
import de.invesdwin.util.collections.loadingcache.historical.query.impl.ShiftForwardUnitsLoop;
import de.invesdwin.util.concurrent.Executors;
import de.invesdwin.util.concurrent.Threads;
import de.invesdwin.util.concurrent.WrappedExecutorService;
import de.invesdwin.util.concurrent.future.Futures;
import de.invesdwin.util.concurrent.future.ImmutableFuture;
import de.invesdwin.util.concurrent.future.ThrowableFuture;
import de.invesdwin.util.concurrent.lock.ICloseableLock;
import de.invesdwin.util.concurrent.lock.Locks;
import de.invesdwin.util.concurrent.lock.disabled.DisabledLock;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLock;
import de.invesdwin.util.concurrent.lock.readwrite.IReadWriteLock;
import de.invesdwin.util.concurrent.lock.readwrite.IReentrantReadWriteLock;
import de.invesdwin.util.concurrent.reference.WeakThreadLocalReference;
import de.invesdwin.util.concurrent.taskinfo.provider.TaskInfoCallable;
import de.invesdwin.util.error.FastNoSuchElementException;
import de.invesdwin.util.error.Throwables;
import de.invesdwin.util.error.UnknownArgumentException;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.math.decimal.scaled.Percent;
import de.invesdwin.util.time.Instant;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDates;
import de.invesdwin.util.time.date.millis.FDateNanos;
import de.invesdwin.util.time.duration.Duration;
import de.invesdwin.util.time.range.TimeRange;

@NotThreadSafe
public abstract class ASegmentedTimeSeriesLookupStorageCache<K, V> implements Closeable {
    public static final Integer MAXIMUM_SIZE = TimeSeriesLookupStorageCache.MAXIMUM_SIZE;
    public static final EvictionMode EVICTION_MODE = TimeSeriesLookupStorageCache.EVICTION_MODE;
    public static final boolean HIGH_CONCURRENCY = TimeSeriesLookupStorageCache.HIGH_CONCURRENCY;

    private static final WrappedExecutorService LOAD_INDEX_EXECUTOR;
    private static final WrappedExecutorService MAYBE_INIT_SEGMENT_ASYNC_EXECUTOR;

    static {
        LOAD_INDEX_EXECUTOR = Executors
                .newFixedThreadPool(ASegmentedTimeSeriesLookupStorageCache.class.getSimpleName() + "_LOAD_INDEX", 1);
        MAYBE_INIT_SEGMENT_ASYNC_EXECUTOR = Executors.newFixedThreadPool(
                ASegmentedTimeSeriesLookupStorageCache.class.getSimpleName() + "_MAYBE_INIT_SEGMENT_ASYNC_EXECUTOR",
                Executors.getCpuThreadPoolCount());
    }

    private volatile boolean closed;
    private volatile Optional<V> cachedFirstValue;
    private volatile Optional<V> cachedLastValue;
    private volatile Optional<FDate> cachedPrevLastAvailableSegmentToWithoutLive;
    private volatile Optional<FDate> cachedPrevLastAvailableSegmentToWithLive;
    /**
     * Which check indicted this segmented store on the most recent {@link #isEmptyOrInconsistent()} pass, so a
     * recovery can be written per reason instead of all-or-nothing. Same enum as the non-segmented cache's answer:
     * the two must not drift into different vocabularies for the same states.
     */
    private volatile InconsistencyReason lastInconsistencyReason = InconsistencyReason.NONE;
    private final Log log = new Log(this);

    private final ASegmentedTimeSeriesDB<K, V>.SegmentedTable segmentedTable;
    private final ITimeSeriesDirectoryHashKey directoryHashKey;
    private final RefreshingTimeSeriesSegmentStatusTable segmentStatusTable;
    private final TimeSeriesLookupMode lookupMode;
    private final SegmentedTimeSeriesStorage storage;
    private final K key;
    private final String hashKey;
    private final ISerde<V> valueSerde;
    private final Function<SegmentedKey<K>, ICloseableIterable<? extends V>> source;
    private final Map<SegmentedKey<K>, Long> precedingValueCountCache = ILockCollectionFactory.getInstance(true)
            .newConcurrentMap();
    private final ILoadingCache<Long, IndexedSegmentedKey<K>> latestSegmentedKeyFromIndexCache = new ALoadingCache<Long, IndexedSegmentedKey<K>>() {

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
        protected IndexedSegmentedKey<K> loadValue(final Long key) {
            return newLatestSegmentedKeyFromIndex(key);
        }

    };
    private final ILoadingCache<FDate, Long> latestValueIndexLookupCache = new ALoadingCache<FDate, Long>() {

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
        protected Long loadValue(final FDate key) {
            return latestValueIndexLookup(key);
        }
    };
    private final ILoadingCache<RangeShiftUnitsKey, Long> previousValueIndexLookupCache = new ALoadingCache<RangeShiftUnitsKey, Long>() {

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
        protected Long loadValue(final RangeShiftUnitsKey key) {
            return previousValueIndexLookup(key.getRangeKey(), key.getShiftUnits());
        }
    };
    private final ILoadingCache<RangeShiftUnitsKey, Long> nextValueIndexLookupCache = new ALoadingCache<RangeShiftUnitsKey, Long>() {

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
        protected Long loadValue(final RangeShiftUnitsKey key) {
            return nextValueIndexLookup(key.getRangeKey(), key.getShiftUnits());
        }

    };
    private final WeakThreadLocalReference<ALatestValueByIndexCache<V>> latestValueByIndexCacheHolder = new WeakThreadLocalReference<ALatestValueByIndexCache<V>>() {
        @Override
        protected ALatestValueByIndexCache<V> initialValue() {
            return new LatestValueByIndexCache();
        };
    };
    private volatile boolean lookupByIndexAvailable;
    @GuardedBy("lookupByIndexAvailableLock")
    private Future<?> lookupByIndexAvailableFuture;
    @GuardedBy("lookupByIndexAvailableLock")
    private long lookupByIndexAvailableFutureLastRunNanos = Instant.DUMMY_NANOS;
    private final ILock lookupByIndexAvailableLock;
    private volatile boolean lookupByIndexAvailableFutureDisabled;
    private final ILock deleteLock;
    private final Map<SegmentedKey<K>, Future<?>> segmentedKey_maybeInitSegmentAsyncFuture = ILockCollectionFactory
            .getInstance(true)
            .newConcurrentMap();
    private final AtomicInteger lastResetIndex = new AtomicInteger();
    private volatile SegmentCountSnapshot segmentCountSnapshot;
    private final Object segmentCountSnapshotLock = new Object();

    public ASegmentedTimeSeriesLookupStorageCache(final ASegmentedTimeSeriesDB<K, V>.SegmentedTable segmentedTable,
            final SegmentedTimeSeriesStorage storage, final K key, final String hashKey) {
        this.storage = storage;
        this.segmentedTable = segmentedTable;
        this.directoryHashKey = new TimeSeriesDirectoryHashKey(storage.getDirectory(), hashKey);
        this.segmentStatusTable = new RefreshingTimeSeriesSegmentStatusTable(new TimeSeriesDirectoryHashKeyVersionData(
                directoryHashKey.getDirectoryHashKeyVersion(), "segmentStatus"));
        this.lookupMode = segmentedTable.getLookupMode();
        this.key = key;
        this.hashKey = hashKey;
        this.valueSerde = segmentedTable.getValueSerde();
        this.source = new Function<SegmentedKey<K>, ICloseableIterable<? extends V>>() {
            @Override
            public ICloseableIterable<? extends V> apply(final SegmentedKey<K> t) {
                return downloadSegmentElements(t);
            }
        };
        this.deleteLock = Locks.newReentrantLock(ASegmentedTimeSeriesLookupStorageCache.class.getSimpleName() + "_"
                + segmentedTable.getName() + "_" + hashKey + "_deleteLock");
        this.lookupByIndexAvailableLock = Locks.newReentrantLock(ASegmentedTimeSeriesLookupStorageCache.class.getSimpleName()
                + "_" + segmentedTable.getName() + "_" + hashKey + "_lookupByIndexAvailableLock");
    }

    public InconsistencyReason getLastInconsistencyReason() {
        return lastInconsistencyReason;
    }

    public ITimeSeriesDirectoryHashKey getDirectoryHashKey() {
        return directoryHashKey;
    }

    public ITimeSeriesSegmentStatusTable getSegmentStatusTable() {
        return segmentStatusTable;
    }

    public ICloseableIterable<V> readRangeValues(final FDate from, final FDate to, final ILock readLock,
            final ISkipMemoryFileSummaryFunction skipFileFunction) {
        final FDate firstAvailableSegmentFrom = getFirstAvailableSegmentFrom(key);
        if (firstAvailableSegmentFrom == null) {
            return EmptyCloseableIterable.getInstance();
        }
        final FDate lastAvailableSegmentTo = getLastAvailableSegmentTo(key, to);
        if (lastAvailableSegmentTo == null) {
            return EmptyCloseableIterable.getInstance();
        }
        return readRangeValues(from, to, readLock, skipFileFunction, firstAvailableSegmentFrom, lastAvailableSegmentTo);
    }

    private ICloseableIterable<V> readRangeValues(final FDate from, final FDate to, final ILock readLock,
            final ISkipMemoryFileSummaryFunction skipFileFunction, final FDate firstAvailableSegmentFrom,
            final FDate lastAvailableSegmentTo) {
        //adjust dates directly to prevent unnecessary segment calculations
        final FDate adjFrom = FDates.max(from, firstAvailableSegmentFrom);
        final FDate adjTo = FDates.min(to, lastAvailableSegmentTo);
        final ISegmentFinder segmentFinder = getSegmentFinder(key);
        final ICloseableIterable<TimeRange> segments = getSegments(segmentFinder, segmentFinder.getDay(adjFrom),
                segmentFinder.getDay(adjTo), lastAvailableSegmentTo);
        final ATransformingIterable<TimeRange, ICloseableIterable<V>> segmentQueries = new ATransformingIterable<TimeRange, ICloseableIterable<V>>(
                segments) {
            @Override
            protected ICloseableIterable<V> transform(final TimeRange value) {
                return new ICloseableIterable<V>() {
                    @Override
                    public ICloseableIterator<V> iterator() {
                        final SegmentedKey<K> segmentedKey = new SegmentedKey<K>(key, value);
                        maybeInitSegment(segmentedKey, firstAvailableSegmentFrom, lastAvailableSegmentTo);
                        final FDate segmentAdjFrom = FDates.max(adjFrom, value.getFrom());
                        final FDate segmentAdjTo = FDates.min(adjTo, value.getTo());
                        final ILock compositeReadLock = Locks.newCompositeLock(readLock,
                                segmentedTable.getTableLock(segmentedKey).readLock());
                        return segmentedTable.getLookupTableCache(segmentedKey)
                                .readRangeValues(segmentAdjFrom, segmentAdjTo, compositeReadLock, skipFileFunction);
                    }
                };
            }
        };
        final ICloseableIterable<V> rangeValues = new FlatteningIterable<V>(segmentQueries);
        return rangeValues;
    }

    private ICloseableIterable<TimeRange> getSegments(final ISegmentFinder segmentFinder, final FDate from,
            final FDate to, final FDate lastAvailableSegmentTo) {
        if (from == null || to == null) {
            return EmptyCloseableIterable.getInstance();
        }
        final TimeRange nextSegment = segmentFinder.getCacheQuery().getValue(to.addPicoseconds(1));
        final FDate adjTo;
        if (to.equalsNotNullSafe(lastAvailableSegmentTo) && nextSegment.getFrom().equalsNotNullSafe(to)) {
            //adjust for overlapping segments
            adjTo = to.addPicoseconds(-1);
        } else {
            adjTo = to;
        }
        final FDate adjFrom = from;
        final ICloseableIterable<TimeRange> segments = new ICloseableIterable<TimeRange>() {
            @Override
            public ICloseableIterator<TimeRange> iterator() {
                return new ICloseableIterator<TimeRange>() {

                    private TimeRange nextSegment = segmentFinder.getCacheQuery().getValue(adjFrom);

                    @Override
                    public boolean hasNext() {
                        return nextSegment != null && nextSegment.getFrom().isBeforeOrEqualToNotNullSafe(adjTo);
                    }

                    @Override
                    public TimeRange next() {
                        if (nextSegment == null) {
                            throw FastNoSuchElementException
                                    .getInstance("ASegmentedTimeSeriesStorageCache getSegments nextSegment is null");
                        }
                        final TimeRange curSegment = nextSegment;
                        //get one segment later
                        nextSegment = determineNextSegment(curSegment);
                        return curSegment;
                    }

                    private TimeRange determineNextSegment(final TimeRange curSegment) {
                        final FDate nextSegmentStart = nextSegment.getTo().addPicoseconds(1);
                        final TimeRange nextSegment = segmentFinder.getCacheQueryWithFutureNull()
                                .getValue(nextSegmentStart);
                        if (!curSegment.getTo().equalsNotNullSafe(nextSegment.getFrom())
                                && !nextSegmentStart.equalsNotNullSafe(nextSegment.getFrom())) {
                            //allow overlapping segments
                            throw new IllegalStateException("Segment start expected [" + curSegment.getTo() + " or "
                                    + nextSegmentStart + "] != found [" + nextSegment.getFrom() + "]");
                        }
                        return nextSegment;
                    }

                    @Override
                    public void close() {
                        nextSegment = null;
                    }
                };
            }
        };
        final ASkippingIterable<TimeRange> filteredSegments = new ASkippingIterable<TimeRange>(segments) {
            @Override
            protected boolean skip(final TimeRange element) {
                //though additionally skip ranges that exceed the available dates
                final FDate segmentTo = element.getTo();
                if (segmentTo.isBeforeNotNullSafe(adjFrom)) {
                    throw new IllegalStateException(
                            "segmentTo [" + segmentTo + "] should not be before adjFrom [" + adjFrom + "]");
                }
                final FDate segmentFrom = element.getFrom();
                if (segmentFrom.isAfterNotNullSafe(adjTo)) {
                    //no need to continue going higher
                    throw FastNoSuchElementException
                            .getInstance("ASegmentedTimeSeriesStorageCache getSegments end reached");
                }
                return false;
            }
        };
        return filteredSegments;
    }

    protected abstract ISegmentFinder getSegmentFinder(K key);

    public void maybeInitSegment(final SegmentedKey<K> segmentedKey) {
        maybeInitSegment(segmentedKey, null, null);
    }

    /**
     * Range callers that already resolved the availability bounds pass them so segment initialization and its validity
     * check do not recompute the boundary getters per candidate segment.
     */
    public void maybeInitSegment(final SegmentedKey<K> segmentedKey, final FDate firstAvailableSegmentFrom,
            final FDate lastAvailableSegmentTo) {
        if (DatabaseThreads.isThreadBlockingUpdateDatabaseDisabled()) {
            maybeInitSegmentAsync(segmentedKey, firstAvailableSegmentFrom, lastAvailableSegmentTo);
        } else {
            maybeInitSegmentSync(segmentedKey, source, firstAvailableSegmentFrom, lastAvailableSegmentTo);
        }
    }

    private boolean maybeInitSegmentAsync(final SegmentedKey<K> segmentedKey, final FDate firstAvailableSegmentFrom,
            final FDate lastAvailableSegmentTo) {
        //1. check segment status in series storage
        final IReadWriteLock segmentTableLock = segmentedTable.getTableLock(segmentedKey);
        final ILock segmentReadLock = segmentTableLock.readLock();
        if (!segmentReadLock.tryLockNoInterrupt(IntegrationProperties.NON_BLOCKING_ASYNC_WAIT_TIMEOUT)) {
            throw new FastNonBlockingRetryLaterRuntimeException(ASegmentedTimeSeriesLookupStorageCache.class.getSimpleName()
                    + ".maybeInitSegmentAsync: readlock could not be acquired for async update check while operating in non-blocking mode for segment "
                    + getElementsName() + ": " + segmentedKey);
        }
        final SegmentStatus status;
        try {
            status = segmentStatusTable.get(segmentedKey.getSegment());
        } finally {
            segmentReadLock.unlock();
        }
        //2. if not existing or false, set status to false -> start segment update -> after update set status to true
        if (status == null || status == SegmentStatus.INITIALIZING) {
            if (!assertValidSegment(segmentedKey, firstAvailableSegmentFrom, lastAvailableSegmentTo)) {
                return false;
            }
            Future<?> future = segmentedKey_maybeInitSegmentAsyncFuture.get(segmentedKey);
            final String reason;
            if (future == null || future.isDone()) {
                if (Threads.isInterrupted()) {
                    //abort when shutting down
                    return false;
                }
                //we can trigger or retry an async update
                future = MAYBE_INIT_SEGMENT_ASYNC_EXECUTOR.submit(() -> {
                    try {
                        if (Threads.isInterrupted()) {
                            //abort when shutting down
                            return;
                        }
                        maybeInitSegmentSync(segmentedKey, source, firstAvailableSegmentFrom,
                                lastAvailableSegmentTo);
                    } catch (final Throwable t) {
                        throw Err.process(t);
                    } finally {
                        segmentedKey_maybeInitSegmentAsyncFuture.remove(segmentedKey);
                    }
                });
                segmentedKey_maybeInitSegmentAsyncFuture.put(segmentedKey, future);
                if (future.isDone()) {
                    //make sure entry is removed even if async task finished before the put operation happened
                    segmentedKey_maybeInitSegmentAsyncFuture.remove(segmentedKey);
                }
                reason = "started";
            } else {
                reason = "is in progress";
            }

            try {
                Futures.waitNoInterrupt(future, IntegrationProperties.NON_BLOCKING_ASYNC_WAIT_TIMEOUT);
                //make sure entry is removed even if async task finished before the put operation happened
                segmentedKey_maybeInitSegmentAsyncFuture.remove(segmentedKey);
            } catch (final TimeoutException e) {
                throw new FastNonBlockingRetryLaterRuntimeException(
                        ASegmentedTimeSeriesLookupStorageCache.class.getSimpleName()
                                + ".maybeInitSegmentAsync: async update " + reason
                                + " while operating in non-blocking mode for segment " + getElementsName() + ": "
                                + segmentedKey);
            }
        }
        //3. if true do nothing
        return false;
    }

    public boolean maybeInitSegmentSync(final SegmentedKey<K> segmentedKey,
            final Function<SegmentedKey<K>, ICloseableIterable<? extends V>> source) {
        return maybeInitSegmentSync(segmentedKey, source, null, null);
    }

    /**
     * Same as {@link #maybeInitSegmentSync(SegmentedKey, Function)} with availability bounds already resolved by the
     * caller's range walk, so complete segments skip the check entirely and uninitialized segments avoid recomputing the
     * boundary getters.
     */
    public boolean maybeInitSegmentSync(final SegmentedKey<K> segmentedKey,
            final Function<SegmentedKey<K>, ICloseableIterable<? extends V>> source,
            final FDate firstAvailableSegmentFrom, final FDate lastAvailableSegmentTo) {
        //1. check segment status in series storage
        final IReentrantReadWriteLock segmentTableLock = segmentedTable.getTableLock(segmentedKey);
        SegmentStatus status = getSegmentStatusWithReadLock(segmentedKey, segmentTableLock);
        if (status != null && status != SegmentStatus.INITIALIZING) {
            return false;
        }
        if (!assertValidSegment(segmentedKey, firstAvailableSegmentFrom, lastAvailableSegmentTo)) {
            return false;
        }
        /*
         * Make sure to release read locks in current thread when trying to acquire write lock
         * (https://stackoverflow.com/a/464824/67492). Also readers should be unlocked before trying to lock the table
         * for write lock acquisition so that everyone interested in this update unlocks to give one thread the chance
         * to acquire the write lock.
         */
        final ILock segmentReadLock = segmentTableLock.readLock();
        final int readHoldCount = segmentTableLock.getReadHoldCount();
        for (int i = 0; i < readHoldCount; i++) {
            segmentReadLock.unlock();
        }
        try {
            /*
             * We need this synchronized block so that we don't collide on the write lock not being possible to be
             * acquired after 1 minute. The ReadWriteLock object should be safe to lock via synchronized keyword since
             * no internal synchronization occurs on that object itself
             */
            synchronized (segmentTableLock) {
                status = getSegmentStatusWithReadLock(segmentedKey, segmentTableLock);
                //2. if not existing or false, set status to false -> start segment update -> after update set status to true
                if (status == null || status == SegmentStatus.INITIALIZING) {
                    final ILock segmentWriteLock = segmentTableLock.writeLock();
                    if (!segmentWriteLock.tryLock(TimeSeriesProperties.ACQUIRE_WRITE_LOCK_TIMEOUT)) {
                        /*
                         * should not happen here because segment should not yet exist. Though if it happens we would
                         * rather like an exception instead of a deadlock!
                         */
                        throw segmentWriteLock.getLockTrace()
                                .handleLockException(segmentWriteLock.getName(),
                                        new RetryLaterRuntimeException("Write lock could not be acquired for table ["
                                                + segmentedTable.getName() + "] and key [" + segmentedKey
                                                + "]. Please ensure all iterators are closed!"));
                    }
                    try (HeartbeatFileChannelLock lock = segmentStatusTable
                            .newInitializationFileLock(segmentedKey.getSegment())) {
                        if (!lock.tryLock(TimeSeriesProperties.newAcquireFileLockTimeout())) {
                            throw new RetryLaterRuntimeException(
                                    "Initialization segment file lock could not be acquired for table ["
                                            + segmentedTable.getName() + "] and key [" + segmentedKey
                                            + "]. Another process might be initializating this segment currently.");
                        }
                        // no double checked locking required between read and write lock here because of the outer synchronized block
                        if (status == SegmentStatus.INITIALIZING) {
                            //initialization got aborted, retry from a fresh state
                            segmentedTable.deleteRange(segmentedKey);
                            segmentStatusTable.delete(segmentedKey.getSegment());
                        }
                        //initSegmentWithStatusHandling reports the outcome: when the completion publish was
                        //discarded (a deleteAll overtook the update) it wipes the segment and throws a
                        //RetryLaterRuntimeException, so no completion event is reported to listeners (and the
                        //live convertLiveSegmentToHistorical callers that consume this boolean) and the
                        //blocking read retries against the wiped fresh state instead of being answered with
                        //the segment silently missing. The false branch below stays defensive only.
                        if (initSegmentWithStatusHandling(segmentedKey, source, lastAvailableSegmentTo)) {
                            notifySegmentCompleted(segmentedKey, firstAvailableSegmentFrom, lastAvailableSegmentTo);
                            return true;
                        }
                        return false;
                    } finally {
                        //guarded: the nested update attempt inside this hold yields the whole reentrant chain of this
                        //thread's holds on the segment-keyed table lock, and a yield that does not take it back leaves
                        //this init route holding none of it
                        if (segmentWriteLock.isHeldByCurrentThread()) {
                            segmentWriteLock.unlock();
                        }
                    }
                }
            }
        } catch (final InterruptedException e) {
            throw new RuntimeException(e);
        } finally {
            for (int i = 0; i < readHoldCount; i++) {
                segmentReadLock.lock();
            }
        }
        //3. if already initialized or unable to acquire lock, do nothing
        return false;
    }

    private void notifySegmentCompleted(final SegmentedKey<K> segmentedKey, final FDate firstAvailableSegmentFrom,
            final FDate lastAvailableSegmentTo) {
        final ICloseableIterable<V> segmentValues;
        if (firstAvailableSegmentFrom != null && lastAvailableSegmentTo != null) {
            segmentValues = readRangeValues(segmentedKey.getSegment().getFrom(),
                    segmentedKey.getSegment().getTo(), DisabledLock.INSTANCE, null, firstAvailableSegmentFrom,
                    lastAvailableSegmentTo);
        } else {
            segmentValues = readRangeValues(segmentedKey.getSegment().getFrom(),
                    segmentedKey.getSegment().getTo(), DisabledLock.INSTANCE, null);
        }
        onSegmentCompleted(segmentedKey, segmentValues);
    }

    private boolean assertValidSegment(final SegmentedKey<K> segmentedKey, final FDate capturedFirstAvailableSegmentFrom,
            final FDate capturedLastAvailableSegmentTo) {
        final FDate firstAvailableSegmentFrom = capturedFirstAvailableSegmentFrom != null
                ? capturedFirstAvailableSegmentFrom : getFirstAvailableSegmentFrom(segmentedKey.getKey());
        if (firstAvailableSegmentFrom == null) {
            return false;
        }
        final FDate lastAvailableSegmentTo = capturedLastAvailableSegmentTo != null
                ? capturedLastAvailableSegmentTo
                : getLastAvailableSegmentTo(segmentedKey.getKey(), segmentedKey.getSegment().getTo());
        if (lastAvailableSegmentTo == null) {
            return false;
        }
        if (firstAvailableSegmentFrom.isAfterNotNullSafe(lastAvailableSegmentTo)) {
            throw new IllegalStateException(segmentedKey + ": firstAvailableSegmentFrom [" + firstAvailableSegmentFrom
                    + "] should not be after lastAvailableSegmentTo [" + lastAvailableSegmentTo + "]");
        }
        //throw error if a segment is being updated that is beyond the lastAvailableSegmentTo
        final FDate segmentFrom = segmentedKey.getSegment().getTo();
        if (segmentFrom.isBeforeNotNullSafe(firstAvailableSegmentFrom)) {
            throw new IllegalStateException(segmentedKey + ": segmentFrom [" + segmentFrom
                    + "] should not be before firstAvailableSegmentFrom [" + firstAvailableSegmentFrom + "]");
        }
        final FDate segmentTo = segmentedKey.getSegment().getTo();
        if (segmentTo.isAfterNotNullSafe(lastAvailableSegmentTo)) {
            //            throw new IllegalStateException(segmentedKey + ": segmentTo [" + segmentTo
            //                    + "] should not be after lastAvailableSegmentTo [" + lastAvailableSegmentTo + "]");
            //might happen very rarely when segment to is still initializing, for now just returning false to skip init
            //            Caused by: java.lang.IllegalStateException: SegmentedKey[key:FXCM:EURUSD|segment:2020-08-01T00:00:00.000 -> 2020-08-31T23:59:59.999 => P1MT23H59M59.999S]: segmentTo [2020-08-31T23:59:59.999] should not be after lastAvailableSegmentTo [2020-07-31T23:59:59.999]
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.ASegmentedTimeSeriesStorageCache.assertValidSegment(ASegmentedTimeSeriesStorageCache.java:454)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.ASegmentedTimeSeriesStorageCache.maybeInitSegment(ASegmentedTimeSeriesStorageCache.java:382)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.ASegmentedTimeSeriesStorageCache.maybeInitSegment(ASegmentedTimeSeriesStorageCache.java:377)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.ASegmentedTimeSeriesStorageCache$1$1.apply(ASegmentedTimeSeriesStorageCache.java:101)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.ASegmentedTimeSeriesStorageCache$1$1.apply(ASegmentedTimeSeriesStorageCache.java:1)
            //                    at de.invesdwin.context.persistence.timeseries.ezdb.ADelegateRangeTable.getOrLoad(ADelegateRangeTable.java:481)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.ASegmentedTimeSeriesStorageCache$1.loadValue(ASegmentedTimeSeriesStorageCache.java:85)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.ASegmentedTimeSeriesStorageCache$1.loadValue(ASegmentedTimeSeriesStorageCache.java:1)
            //                    at de.invesdwin.util.collections.loadingcache.ALoadingCache$1.apply(ALoadingCache.java:54)
            //                    at de.invesdwin.util.collections.loadingcache.map.ASynchronizedMapLoadingCache.get(ASynchronizedMapLoadingCache.java:38)
            //                    at de.invesdwin.util.collections.loadingcache.ADelegateLoadingCache.get(ADelegateLoadingCache.java:29)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.ASegmentedTimeSeriesStorageCache.getLatestValue(ASegmentedTimeSeriesStorageCache.java:772)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.ASegmentedTimeSeriesDB.getLatestValue(ASegmentedTimeSeriesDB.java:265)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.live.LiveSegmentedTimeSeriesStorageCache$2.apply(LiveSegmentedTimeSeriesStorageCache.java:43)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.live.LiveSegmentedTimeSeriesStorageCache$2.apply(LiveSegmentedTimeSeriesStorageCache.java:1)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.live.LiveSegmentedTimeSeriesStorageCache.getLatestValue(LiveSegmentedTimeSeriesStorageCache.java:171)
            //                    at de.invesdwin.context.persistence.timeseries.timeseriesdb.segmented.live.ALiveSegmentedTimeSeriesDB.getLatestValue(ALiveSegmentedTimeSeriesDB.java:326)
            //                    at de.invesdwin.trading.financialdata.live.bars.calculated.internal.LiveCalculatedTickCache.getLatestTick(LiveCalculatedTickCache.java:210)
            //                    at de.invesdwin.trading.financialdata.live.bars.FinancialdataLiveTickCache$DelegateTickCache.readLatestValueFor(FinancialdataLiveTickCache.java:194)
            //                    at de.invesdwin.trading.financialdata.live.bars.FinancialdataLiveTickCache$DelegateTickCache.readLatestValueFor(FinancialdataLiveTickCache.java:1)
            //                    at de.invesdwin.util.collections.loadingcache.historical.AGapHistoricalCache.readNewestValueFromDB(AGapHistoricalCache.java:523)
            //                    at de.invesdwin.util.collections.loadingcache.historical.AGapHistoricalCache.loadValue(AGapHistoricalCache.java:152)
            //                    at de.invesdwin.util.collections.loadingcache.historical.AHistoricalCache$InnerLoadingCache$1.apply(AHistoricalCache.java:465)
            //                    ... 52 common frames omitted
            return false;
        }
        return true;
    }

    private boolean initSegmentWithStatusHandling(final SegmentedKey<K> segmentedKey,
            final Function<SegmentedKey<K>, ICloseableIterable<? extends V>> source,
            final FDate capturedLastAvailableSegmentTo) {
        //Wipe before the update so that each publish is a replacement and never an append onto files a
        //racing deleteAll may have left in this generation: deleteAll iterates a point-in-time status
        //rangeKeys snapshot, so a segment whose INITIALIZING row lands after that snapshot gets its key
        //generation bumped while its data files (and its segment-level version) survive; appending the
        //fresh flush onto them would publish COMPLETE over the merge (resurrection/duplication) and no
        //version-equality check could ever see it. Same idiom as the INITIALIZING resume wipe in
        //maybeInitSegmentSync; deleteRange re-enters the segment write lock the caller already holds
        //and bumps the segment-level version, which the capture below records after it.
        segmentedTable.deleteRange(segmentedKey);
        segmentStatusTable.put(segmentedKey.getSegment(), SegmentStatus.INITIALIZING);
        maybePrepareForUpdate(segmentedKey.getSegment(), capturedLastAvailableSegmentTo);
        /*
         * Pin the completion publish to the generation this update was computed for (887fc597 idiom:
         * capture the directory version once per operation like the lookup-table read sites do). deleteAll
         * increments the key version while holding deleteLock and force-deletes each snapshotted segment
         * (bumping that segment's own version); it never waits on the segment write lock held here
         * (ATimeSeriesDB.deleteRange forces past busy locks), so deleteAll can overtake a running update.
         * The segmentStatus directory is version-scoped but re-resolved on every status call
         * (RefreshingTimeSeriesSegmentStatusTable.getDelegate), so publishing after such a bump would write
         * COMPLETE/COMPLETE_EMPTY into the NEW generation's directory - the one row deleteAll never removes
         * (clearCaches only drops the delegate reference) - and every later reader would then be served a
         * segment that claims complete while holding no values. Two tokens are compared because the
         * orphaning happens at two levels: deleteAll's per-segment wipe moves the SEGMENT version, while
         * the key-level incrementVersion can stay on the current version when the .updated marker is
         * absent (and the marker touch a status put performs is rate-gated and tryLock-skipped under
         * contention) - in that interleaving only the segment token moves. Captured after
         * maybePrepareForUpdate on purpose: an update whose long phase only begins once deleteAll is
         * through (maybePrepareForUpdate blocks there on deleteLock) still publishes normally; only
         * updates overtaken mid-flight are discarded. The guard is coherent per cache instance only:
         * deleteLock and the version objects are per-instance (distinct UniqueNameGenerator names), so no
         * cross-instance coverage is claimed.
         */
        final int versionAtUpdateStart = directoryHashKey.getDirectoryHashKeyVersion().getVersion();
        final int segmentVersionAtUpdateStart = segmentedTable.getLookupTableCache(segmentedKey)
                .getDirectoryHashKey().getDirectoryHashKeyVersion().getVersion();
        boolean discarded = false;
        int versionObservedAtPublish = versionAtUpdateStart;
        int segmentVersionObservedAtPublish = segmentVersionAtUpdateStart;
        try (TimeSeriesUpdaterResult result = initSegmentRetry(segmentedKey, source)) {
            //The re-check and the publish must be atomic against deleteAll: take deleteLock (the per-key
            //lock deleteAll holds across its rangeKeys loop and incrementVersion; the invalidation below
            //uses the same lock) BEFORE reading the publish-time tokens and hold it through
            //isEmptyOrInconsistent (disk I/O) and both status puts. Without it the check is decorative:
            //a deleteAll completing entirely between the re-check and the put still lands the poison row
            //in the new generation. With it, every deleteAll either completed before this region (a token
            //moved -> discard below) or waits for this region (the put lands in the captured generation,
            //is orphaned by the later bump and self-heals: the next reader resolves the new directory,
            //finds no row and re-initializes from a fresh wipe). The segment-write -> deleteLock order is
            //pre-existing (maybePrepareForUpdate, invalidateLookupTablesForSegment) and deleteAll never
            //blocks on any segment lock, so no new cycle is introduced.
            deleteLock.lock();
            try {
                versionObservedAtPublish = directoryHashKey.getDirectoryHashKeyVersion().getVersion();
                segmentVersionObservedAtPublish = segmentedTable.getLookupTableCache(segmentedKey)
                        .getDirectoryHashKey().getDirectoryHashKeyVersion().getVersion();
                if (versionObservedAtPublish != versionAtUpdateStart
                        || segmentVersionObservedAtPublish != segmentVersionAtUpdateStart) {
                    discarded = true;
                } else if (segmentedTable.isEmptyOrInconsistent(segmentedKey)) {
                    segmentStatusTable.put(segmentedKey.getSegment(), SegmentStatus.COMPLETE_EMPTY);
                } else {
                    segmentStatusTable.put(segmentedKey.getSegment(), SegmentStatus.COMPLETE);
                }
            } finally {
                deleteLock.unlock();
            }
        }
        //Readers that skipped this segment while it was initializing wrote lookup entries computed from
        //the state visible without its values, which are stale now that the segment is complete - the
        //invalidation in maybePrepareForUpdate ran before the update started, so entries written during
        //the update window stayed stale before; delete them after the update result is closed (segment
        //fully flushed). A discarded update takes the same invalidation path: racing readers can have
        //loaded the half-written segment at the new version, so its derived lookup rows and value caches
        //have to go as well.
        invalidateLookupTablesForSegment(segmentedKey.getSegment());
        if (discarded) {
            //The version moved while the update ran (a deleteAll raced it): the values this updater wrote
            //belong to a generation that was deleted. Wipe the segment (deleteRange re-enters the write
            //lock held here - same idiom as the resume wipe above - so no partial data survives into the
            //new generation) and drop the INITIALIZING row for completeness: any bump that forces a
            //discard necessarily postdates the INITIALIZING put above, so that row sits orphaned in the
            //OLD generation and this delete resolves the CURRENT directory and finds nothing - kept as a
            //defensive no-op, not as the row removal an earlier draft claimed; the next attempt therefore
            //sees no status row at all and takes the fresh-init branch (wipe first), not the INITIALIZING
            //resume. Throw a retryable signal (house precedent in maybeInitSegmentSync) instead of
            //returning quietly: a blocking-mode read whose values this thread just wiped must not complete
            //its current query with the segment silently missing - that is exactly the family symptom.
            //Cost bound: one wasted fetch+wipe per in-flight init per racing deleteAll, plus one bounded
            //NON_BLOCKING_ASYNC_WAIT_TIMEOUT parent wait per racing non-blocking read.
            Err.process(new RuntimeException(getElementsName() + ": discarding segment update for ["
                    + segmentedKey + "]: the directory version moved from [" + versionAtUpdateStart
                    + "] to [" + versionObservedAtPublish + "] and the segment version from ["
                    + segmentVersionAtUpdateStart + "] to [" + segmentVersionObservedAtPublish
                    + "] while the update ran (deleteAll raced it) - wiping the segment instead of"
                    + " publishing its completion status."));
            segmentedTable.deleteRange(segmentedKey);
            segmentStatusTable.delete(segmentedKey.getSegment());
            throw new RetryLaterRuntimeException(getElementsName() + ": segment update for ["
                    + segmentedKey + "] was discarded because the directory version moved while it ran"
                    + " (a deleteAll raced it) - retry the initialization from the wiped fresh state.");
        }
        return true;
    }

    /**
     * Deletes storage lookup table entries that readers can have written from the state visible before [segment]
     * became complete. The next table is deleted fully because its shift units can be arbitrarily large, the latest
     * and previous tables are deleted from the segment start on because entries keyed before that are computed from
     * values that the segment completion does not affect.
     */
    private void invalidateLookupTablesForSegment(final TimeRange segment) {
        deleteLock.lock();
        try {
            storage.deleteRange_latestValueLookupTable(hashKey, segment.getFrom());
            storage.deleteRange_nextValueLookupTable(hashKey); //we cannot be sure here about the date since shift keys can be arbitrarily large
            storage.deleteRange_previousValueLookupTable(hashKey, segment.getFrom());
            cachedFirstValue = null;
            cachedLastValue = null;
            clearValueCaches();
        } finally {
            deleteLock.unlock();
        }
    }

    private SegmentStatus getSegmentStatusWithReadLock(final SegmentedKey<K> segmentedKey,
            final IReadWriteLock segmentTableLock) {
        final ILock segmentReadLock = segmentTableLock.readLock();
        segmentReadLock.lock();
        try {
            return segmentStatusTable.get(segmentedKey.getSegment());
        } finally {
            segmentReadLock.unlock();
        }
    }

    private boolean isSegmentComplete(final SegmentedKey<K> segmentedKey) {
        //a status read only: never an initialisation. The completeness law of the index prefix must not be paid for
        //with a whole-history download from inside the index loader - see newPrecedingValueCount()
        final IReentrantReadWriteLock segmentTableLock = segmentedTable.getTableLock(segmentedKey);
        final SegmentStatus status = getSegmentStatusWithReadLock(segmentedKey, segmentTableLock);
        return status != null && status.isComplete();
    }

    private TimeSeriesUpdaterResult initSegmentRetry(final SegmentedKey<K> segmentedKey,
            final Function<SegmentedKey<K>, ICloseableIterable<? extends V>> source) {
        final ARetryCallable<Future<TimeSeriesUpdaterResult>> retryTask = new ARetryCallable<Future<TimeSeriesUpdaterResult>>(
                new RetryOriginator(ASegmentedTimeSeriesDB.class, "initSegment", segmentedKey)) {
            @Override
            protected Future<TimeSeriesUpdaterResult> callRetry() throws Exception {
                try {
                    if (closed) {
                        return ThrowableFuture.of(new RetryLaterRuntimeException(
                                ASegmentedTimeSeriesLookupStorageCache.class.getSimpleName() + " for [" + hashKey
                                        + "] is already closed."));
                    } else {
                        return ImmutableFuture.of(initSegment(segmentedKey, source));
                    }
                } catch (final Throwable t) {
                    if (closed) {
                        return ThrowableFuture.of(t);
                    } else {
                        throw t;
                    }
                }
            }

            @Override
            protected BackOffPolicy getBackOffPolicyOverride() {
                //randomize backoff to prevent race conditions between multiple processes
                return BackOffPolicies.randomFixedBackOff(Duration.ONE_SECOND);
            }
        };
        final Future<TimeSeriesUpdaterResult> resultFuture = retryTask.call();
        return Futures.getNoInterrupt(resultFuture);
    }

    private TimeSeriesUpdaterResult initSegment(final SegmentedKey<K> segmentedKey,
            final Function<SegmentedKey<K>, ICloseableIterable<? extends V>> source) {
        try {
            final ITimeSeriesUpdater<SegmentedKey<K>, V> updater = newSegmentUpdater(segmentedKey, source);
            final Callable<TimeSeriesUpdaterResult> task = new Callable<TimeSeriesUpdaterResult>() {
                @Override
                public TimeSeriesUpdaterResult call() throws Exception {
                    //write lock is reentrant
                    return updater.update();
                }
            };
            final String taskName = "Loading " + getElementsName() + " for " + hashKey;
            final Callable<Percent> progress = new Callable<Percent>() {
                @Override
                public Percent call() throws Exception {
                    return updater.getProgress();
                }
            };
            final TimeSeriesUpdaterResult result = TaskInfoCallable.of(taskName, task, progress).call();
            try {
                final FDate minTime = updater.getMinTime();
                if (minTime != null) {
                    final FDate segmentFrom = segmentedKey.getSegment().getFrom();
                    final TimeRange prevSegment = getSegmentFinder(segmentedKey.getKey()).getCacheQuery()
                            .getValue(segmentFrom.addPicoseconds(-1));
                    if (prevSegment.getTo().equalsNotNullSafe(segmentFrom)
                            && minTime.isBeforeOrEqualToNotNullSafe(segmentFrom)) {
                        throw new IllegalStateException(segmentedKey + ": minTime [" + minTime
                                + "] should not be before or equal to segmentFrom [" + segmentFrom
                                + "] when overlapping segments are used");
                    } else if (minTime.isBeforeNotNullSafe(segmentFrom)) {
                        throw new IllegalStateException(
                                segmentedKey + ": minTime [" + minTime + "] should not be before segmentFrom ["
                                        + segmentFrom + "] when non overlapping segments are used");
                    }
                    final FDate maxTime = updater.getMaxTime();
                    final FDate segmentTo = segmentedKey.getSegment().getTo();
                    if (maxTime.isAfterNotNullSafe(segmentTo)) {
                        throw new IllegalStateException(segmentedKey + ": maxTime [" + maxTime
                                + "] should not be after segmentTo [" + segmentTo + "]");
                    }
                }
                return result;
            } catch (final Throwable t) {
                result.close();
                throw t;
            }
        } catch (final Throwable t) {
            if (Throwables.isCausedByType(t, IncompleteUpdateRetryableException.class)) {
                //The wipe stays, and a cell written to remove it is what established that: a segment whose init died is
                //reset by the NEXT attempt anyway (the INITIALIZING branch above this call deletes range and status
                //under the write lock and the heartbeat file lock), so the only thing this delete changes is whether a
                //reader can be served a PARTIALLY initialised segment in between - and the invariant stated on
                //initSegmentWithStatusHandling is that a wiped fresh state is preferred over "being answered with the
                //segment silently missing". Measured, not assumed: with this line removed, a pass that published 8
                //values and died left those 8 unreadable all the same, because the retry path reset the segment; only
                //the window changed. What the window is worth is a partially served bar series.
                segmentedTable.deleteRange(new SegmentedKey<K>(segmentedKey.getKey(), segmentedKey.getSegment()));
                //classify, do not re-label: the marker says this pass did not finish, nothing more
                throw UpdateAttemptVerdict.forIncompleteUpdate(hashKey, t);
            } else {
                throw Throwables.propagate(t);
            }
        }
    }

    private ITimeSeriesUpdater<SegmentedKey<K>, V> newSegmentUpdater(final SegmentedKey<K> segmentedKey,
            final Function<SegmentedKey<K>, ICloseableIterable<? extends V>> source) {
        ITimeSeriesUpdater<SegmentedKey<K>, V> updater = newSegmentUpdaterOverride(segmentedKey, segmentedTable,
                source);
        if (updater == null) {
            updater = new ALoggingTimeSeriesUpdater<SegmentedKey<K>, V>(segmentedKey, segmentedTable, log) {

                @Override
                protected ICloseableIterable<? extends V> getSource(final FDate updateFrom) {
                    //a segment is always produced as a whole, so an attempt that continues a segment a previous
                    //attempt died in (it published a boundary first) gets that same whole-segment iterable: the update
                    //transaction's resume guard drops the values the store already holds
                    return source.apply(segmentedKey);
                }

                @Override
                protected FDate extractStartTime(final V element) {
                    return segmentedTable.extractStartTime(element);
                }

                @Override
                protected FDate extractEndTime(final V element) {
                    return segmentedTable.extractEndTime(element);
                }

                @Override
                protected String getElementsName() {
                    return "segment " + ASegmentedTimeSeriesLookupStorageCache.this.getElementsName();
                }

                @Override
                public Percent getProgress(final FDate minTime, final FDate maxTime) {
                    if (minTime == null) {
                        return null;
                    }
                    if (maxTime == null) {
                        return null;
                    }
                    final FDate estimatedTo = segmentedKey.getSegment().getTo();
                    return new Percent(new Duration(minTime, maxTime), new Duration(minTime, estimatedTo))
                            .orLower(Percent.ONE_HUNDRED_PERCENT);
                }
            };
        }
        return updater;
    }

    public void onSegmentCompleted(final SegmentedKey<K> segmentedKey, final ICloseableIterable<V> segmentValues) {
        clearValueCaches();
    }

    protected abstract ITimeSeriesUpdater<SegmentedKey<K>, V> newSegmentUpdaterOverride(SegmentedKey<K> segmentedKey,
            ASegmentedTimeSeriesDB<K, V>.SegmentedTable segmentedTable,
            Function<SegmentedKey<K>, ICloseableIterable<? extends V>> source);

    protected abstract String getElementsName();

    protected abstract ICloseableIterable<? extends V> downloadSegmentElements(SegmentedKey<K> segmentedKey);

    protected abstract FDate getLastAvailableSegmentTo(K key, FDate updateTo);

    protected abstract FDate getFirstAvailableSegmentFrom(K key);

    public ICloseableIterable<V> readRangeValuesReverse(final FDate from, final FDate to, final ILock readLock,
            final ISkipMemoryFileSummaryFunction skipFileFunction) {
        final FDate firstAvailableSegmentFrom = getFirstAvailableSegmentFrom(key);
        if (firstAvailableSegmentFrom == null) {
            return EmptyCloseableIterable.getInstance();
        }
        final FDate lastAvailableSegmentTo = getLastAvailableSegmentTo(key, to);
        if (lastAvailableSegmentTo == null) {
            return EmptyCloseableIterable.getInstance();
        }
        return readRangeValuesReverse(from, to, readLock, skipFileFunction, firstAvailableSegmentFrom,
                lastAvailableSegmentTo);
    }

    private ICloseableIterable<V> readRangeValuesReverse(final FDate from, final FDate to, final ILock readLock,
            final ISkipMemoryFileSummaryFunction skipFileFunction, final FDate firstAvailableSegmentFrom,
            final FDate lastAvailableSegmentTo) {
        //adjust dates directly to prevent unnecessary segment calculations
        final FDate adjFrom = FDates.min(from, lastAvailableSegmentTo);
        final FDate adjTo = FDates.max(to, firstAvailableSegmentFrom);
        final ISegmentFinder segmentFinder = getSegmentFinder(key);
        final ICloseableIterable<TimeRange> filteredSegments = getSegmentsReverse(segmentFinder,
                segmentFinder.getDay(adjFrom), segmentFinder.getDay(adjTo), lastAvailableSegmentTo);
        final ATransformingIterable<TimeRange, ICloseableIterable<V>> segmentQueries = new ATransformingIterable<TimeRange, ICloseableIterable<V>>(
                filteredSegments) {
            @Override
            protected ICloseableIterable<V> transform(final TimeRange value) {
                return new ICloseableIterable<V>() {
                    @Override
                    public ICloseableIterator<V> iterator() {
                        final SegmentedKey<K> segmentedKey = new SegmentedKey<K>(key, value);
                        maybeInitSegment(segmentedKey, firstAvailableSegmentFrom, lastAvailableSegmentTo);
                        final FDate segmentAdjFrom = FDates.min(adjFrom, value.getTo());
                        final FDate segmentAdjTo = FDates.max(adjTo, value.getFrom());
                        final ILock compositeReadLock = Locks.newCompositeLock(readLock,
                                segmentedTable.getTableLock(segmentedKey).readLock());
                        return segmentedTable.getLookupTableCache(segmentedKey)
                                .readRangeValuesReverse(segmentAdjFrom, segmentAdjTo, compositeReadLock,
                                        skipFileFunction);
                    }
                };
            }
        };
        final ICloseableIterable<V> rangeValues = new FlatteningIterable<V>(segmentQueries);
        return rangeValues;
    }

    private ICloseableIterable<TimeRange> getSegmentsReverse(final ISegmentFinder segmentFinder, final FDate from,
            final FDate to, final FDate lastAvailableSegmentTo) {
        if (from == null || to == null) {
            return EmptyCloseableIterable.getInstance();
        }
        final TimeRange nextSegment = segmentFinder.getCacheQuery().getValue(from.addPicoseconds(1));
        final FDate adjFrom;
        if (from.equalsNotNullSafe(lastAvailableSegmentTo) && nextSegment.getFrom().equalsNotNullSafe(from)) {
            //adjust for overlapping segments
            adjFrom = from.addPicoseconds(-1);
        } else {
            adjFrom = from;
        }
        final FDate adjTo = to;
        final ICloseableIterable<TimeRange> segments = new ICloseableIterable<TimeRange>() {
            @Override
            public ICloseableIterator<TimeRange> iterator() {
                return new ICloseableIterator<TimeRange>() {

                    private TimeRange nextSegment = segmentFinder.getCacheQuery().getValue(adjFrom);

                    @Override
                    public boolean hasNext() {
                        return nextSegment != null && nextSegment.getTo().isAfterNotNullSafe(adjTo);
                    }

                    @Override
                    public TimeRange next() {
                        final TimeRange curSegment = nextSegment;
                        if (curSegment == null) {
                            throw FastNoSuchElementException
                                    .getInstance("ASegmentedTimeSeriesStorageCache getSegments end reached null");
                        }
                        //get one segment earlier
                        nextSegment = segmentFinder.getCacheQueryWithFutureNull()
                                .getValue(nextSegment.getFrom().addPicoseconds(-1));
                        return curSegment;
                    }

                    @Override
                    public void close() {
                        nextSegment = null;
                    }
                };
            }
        };
        final ASkippingIterable<TimeRange> filteredSegments = new ASkippingIterable<TimeRange>(segments) {
            @Override
            protected boolean skip(final TimeRange element) {
                //though additionally skip ranges that exceed the available dates
                final FDate segmentTo = element.getTo();
                if (segmentTo.isBeforeNotNullSafe(adjTo)) {
                    //no need to continue going lower
                    throw FastNoSuchElementException
                            .getInstance("ASegmentedTimeSeriesStorageCache getSegments end reached adjTo");
                }
                //skip last value and continue with earlier ones
                final FDate segmentFrom = element.getFrom();
                return segmentFrom.isAfterNotNullSafe(adjFrom);
            }
        };
        return filteredSegments;
    }

    /**
     * Retires the version that was just bumped past.
     * <p>
     * Attempt the delete, wait for it only where we hold the lock, leave it to the holder otherwise: a segment whose
     * (hashKey, segment) table write lock is immediately free is unlinked now, so an uncontended reset still reclaims
     * disk at once; a segment another thread is publishing into is left alone. And when a foreign process holds a
     * lease on the retired version at all, nothing here is deleted - that runtime publishes into it and its own sweep
     * will reclaim it. What the old code did instead was wait up to ACQUIRE_WRITE_LOCK_TIMEOUT on a writer its own
     * teardown had just interrupted, and then delete while unlocked.
     * <p>
     * The status rows always go, in every branch: a surviving COMPLETE/COMPLETE_EMPTY row would serve a deleted
     * segment as complete-without-values to a later reader of the same key. Anything left on disk is reclaimed by
     * TimeSeriesDirectoryHashKeyVersionLease.cleanupObsoleteVersions, which is why requestEpochReclaim() is called -
     * to shorten the wait, not to duplicate the sweep's lease judgement here.
     */
    protected void retireCurrentVersionSegments(final int retiredVersion) {
        final boolean foreignLease = TimeSeriesDirectoryHashKeyVersionLeaseRegistry.isLeasedByForeignProcess(
                directoryHashKey, retiredVersion);
        int declined = 0;
        try (ICloseableIterator<TimeRange> iterator = segmentStatusTable.rangeKeys()) {
            while (iterator.hasNext()) {
                final TimeRange rangeKey = iterator.next();
                if (!foreignLease) {
                    final SegmentedKey<K> segmentedKey = new SegmentedKey<>(key, rangeKey);
                    final ILock writeLock = segmentedTable.getTableLock(segmentedKey).writeLock();
                    if (writeLock.tryLock()) {
                        try {
                            segmentedTable.deleteRange(segmentedKey);
                        } finally {
                            writeLock.unlock();
                        }
                    } else {
                        //The status row below is deleted either way, so a refused lock leaves the segment's DATA behind
                        //with no status pointing at it - reclaimable, but only by whoever looks. Until now the refusal
                        //was a bare no-else, so a retired generation with leftover segment files could not be told
                        //apart from one that was swept: not from the log, not from a suite cell. One line per range is
                        //a storm when a whole generation is retiring, so the per-range line is debug and the pass says
                        //how many it left.
                        declined++;
                        log.debug("Retiring version [%s] of table [%s]: the segment write lock for range [%s] is held",
                                retiredVersion, key, rangeKey);
                    }
                }
                segmentStatusTable.delete(rangeKey);
            }
        }
        if (declined > 0) {
            log.warn("Retiring version [%s] of table [%s]: [%s] segment write locks were refused, so that many data"
                    + " ranges stay behind while their status rows are gone - a later reclaim has to find them",
                    retiredVersion, key, Integer.valueOf(declined));
        }
        TimeSeriesDirectoryHashKeyVersionLeaseRegistry.requestEpochReclaim();
    }

    public void deleteAll() {
        lookupByIndexAvailableFutureDisabled = true;
        try {
            final Future<?> future;
            lookupByIndexAvailableLock.lock();
            try {
                future = lookupByIndexAvailableFuture;
            } finally {
                lookupByIndexAvailableLock.unlock();
            }
            if (future != null) {
                //abort parallel task to prevent write lock from taking too long to be acquired
                future.cancel(true);
                try {
                    Futures.waitNoInterrupt(future, TimeSeriesProperties.ACQUIRE_WRITE_LOCK_TIMEOUT);
                } catch (final CancellationException e) {
                    //success
                } catch (final TimeoutException e) {
                    throw new RetryLaterRuntimeException("Unable to cancel lookupByIndexAvailableFuture within: "
                            + TimeSeriesProperties.ACQUIRE_WRITE_LOCK_TIMEOUT, e);
                }
            }

            deleteLock.lock();
            try {
                //Copy-on-write reset: retire the version instead of deleting its segments in place. The table lock
                //is keyed by (hashKey, segment) - getTableLock(key) in ASegmentedTimeSeriesDB - so an inline
                //deleteRange of a segment contends with the very update attempt that is publishing into it, which is
                //what made this path wait on a cancelled writer and then force an unlocked delete. Bumping first
                //means no new reader can enter this version; the interrupted writer finishes into a version nobody
                //reads; and the old version directory is reclaimed by the existing lease machinery
                //(TimeSeriesDirectoryHashKeyVersionLease.cleanupObsoleteVersions, heartbeat-gated) rather than here.
                final int retiredVersion = directoryHashKey.getDirectoryHashKeyVersion().getVersion();
                directoryHashKey.getDirectoryHashKeyVersion().incrementVersion();
                retireCurrentVersionSegments(retiredVersion);
                storage.deleteRange_latestValueLookupTable(hashKey);
                storage.deleteRange_nextValueLookupTable(hashKey);
                storage.deleteRange_previousValueLookupTable(hashKey);
                clearCaches();
            } finally {
                deleteLock.unlock();
            }
        } finally {
            lookupByIndexAvailableFutureDisabled = false;
        }
    }

    private void clearCaches() {
        cachedFirstValue = null;
        cachedLastValue = null;
        cachedPrevLastAvailableSegmentToWithLive = null;
        cachedPrevLastAvailableSegmentToWithoutLive = null;
        clearValueCaches();
        segmentStatusTable.clear();
    }

    /**
     * Clears the caches derived from the table values: size, preceding value count and the
     * index/lookup position caches. Used on segment updates and as part of clearCaches().
     */
    private void clearValueCaches() {
        segmentCountSnapshot = null;
        precedingValueCountCache.clear();
        latestSegmentedKeyFromIndexCache.clear();
        latestValueIndexLookupCache.clear();
        nextValueIndexLookupCache.clear();
        previousValueIndexLookupCache.clear();
        lastResetIndex.incrementAndGet();
    }

    private static final class SegmentCountSnapshot {
        private final int resetIndex;
        private final long statusRevision;
        private final List<SegmentCountEntry> entries;
        private final Map<TimeRange, SegmentCountEntry> byRange;
        private final long completeValueCount;

        private SegmentCountSnapshot(final int resetIndex, final long statusRevision,
                final List<SegmentCountEntry> entries, final Map<TimeRange, SegmentCountEntry> byRange,
                final long completeValueCount) {
            this.resetIndex = resetIndex;
            this.statusRevision = statusRevision;
            this.entries = entries;
            this.byRange = byRange;
            this.completeValueCount = completeValueCount;
        }

        private int getResetIndex() {
            return resetIndex;
        }

        private long getStatusRevision() {
            return statusRevision;
        }

        private List<SegmentCountEntry> getEntries() {
            return entries;
        }

        private SegmentCountEntry getEntry(final TimeRange timeRange) {
            return byRange.get(timeRange);
        }

        private long getCompleteValueCount() {
            return completeValueCount;
        }
    }

    private static final class SegmentCountEntry {
        private final TimeRange timeRange;
        private final boolean complete;
        private final boolean completeOnly;
        private final long lookupSize;
        private final long precedingCompleteValueCount;

        private SegmentCountEntry(final TimeRange timeRange, final boolean complete, final boolean completeOnly,
                final long lookupSize, final long precedingCompleteValueCount) {
            this.timeRange = timeRange;
            this.complete = complete;
            this.completeOnly = completeOnly;
            this.lookupSize = lookupSize;
            this.precedingCompleteValueCount = precedingCompleteValueCount;
        }

        private TimeRange getTimeRange() {
            return timeRange;
        }

        private boolean isComplete() {
            return complete;
        }

        private boolean isCompleteOnly() {
            return completeOnly;
        }

        private long getLookupSize() {
            return lookupSize;
        }

        private long getPrecedingCompleteValueCount() {
            return precedingCompleteValueCount;
        }
    }

    public long getLatestValueIndex(final FDate pDate) {
        final FDate date = FDates.min(pDate, getLastAvailableSegmentTo(key, pDate));
        final long valueIndex = latestValueIndexLookupCache.get(date);
        return valueIndex;
    }

    private long latestValueIndexLookup(final FDate date) {
        final FDate firstAvailableSegmentFrom = getFirstAvailableSegmentFrom(key);
        if (firstAvailableSegmentFrom == null) {
            return -1L;
        }
        //already adjusted on the outside
        final FDate adjFrom = date;
        final FDate adjTo = firstAvailableSegmentFrom;
        final FDate lastAvailableSegmentTo = getLastAvailableSegmentTo(key, adjFrom);
        if (lastAvailableSegmentTo == null) {
            return -1L;
        }
        final ISegmentFinder segmentFinder = getSegmentFinder(key);
        final ICloseableIterable<TimeRange> segmentsReverse = getSegmentsReverse(segmentFinder,
                segmentFinder.getDay(adjFrom), segmentFinder.getDay(adjTo), lastAvailableSegmentTo);
        try (ICloseableIterator<TimeRange> it = segmentsReverse.iterator()) {
            long latestValueIndex = -1L;
            while (it.hasNext()) {
                final TimeRange segment = it.next();
                final SegmentedKey<K> segmentedKey = new SegmentedKey<K>(key, segment);
                maybeInitSegment(segmentedKey);
                final TimeSeriesLookupStorageCache.IndexedValue<V> newValueIndexAndValue = segmentedTable
                        .getLatestValueIndexAndValue(segmentedKey, date);
                final long newValueIndex = newValueIndexAndValue.getIndex();
                if (newValueIndex != -1L) {
                    final V newValue = newValueIndexAndValue.getValue();
                    final FDate newValueTime = segmentedTable.extractEndTime(newValue);
                    if (newValueTime.isBeforeOrEqualToNotNullSafe(date)) {
                        /*
                         * even if we got the first value in this segment and it is after the desired key we just
                         * continue to the beginning to search for an earlier value until we reach the overall
                         * firstValue
                         */
                        final long precedingValueCount = getPrecedingValueCount(segmentedKey);
                        if (precedingValueCount < 0L) {
                            //the sentinel must never be added to an index: a prefix gap here means "positional count
                            //unknown", which is the same outcome as finding nothing in this segment
                            break;
                        }
                        latestValueIndex = precedingValueCount + newValueIndex;
                        break;
                    }
                }
            }
            if (latestValueIndex == -1L && getFirstValue() != null) {
                return 0L;
            }
            if (latestValueIndex == -1L) {
                return -1L;
            }
            return latestValueIndex;
        }
    }

    public V getLatestValue(final FDate date) {
        switch (lookupMode) {
        case Value:
            return getLatestValueByValue(date);
        case ValueUntilIndexAvailable:
            if (isLookupByIndexAvailable()) {
                return getLatestValueByIndex(date);
            } else {
                return getLatestValueByValue(date);
            }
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

    private V getLatestValueByValue(final FDate pDate) {
        final FDate date = FDates.min(pDate, getLastAvailableSegmentTo(key, pDate));
        final int version = directoryHashKey.getDirectoryHashKeyVersion().getVersion();
        final int indexNumber = 0;
        final SingleValue value = storage.getOrLoad_latestValueLookupTable(hashKey, version, indexNumber, date, () -> {
            final FDate firstAvailableSegmentFrom = getFirstAvailableSegmentFrom(key);
            if (firstAvailableSegmentFrom == null) {
                return null;
            }
            //already adjusted on the outside
            final FDate adjFrom = date;
            final FDate adjTo = firstAvailableSegmentFrom;
            final FDate lastAvailableSegmentTo = getLastAvailableSegmentTo(key, adjFrom);
            if (lastAvailableSegmentTo == null) {
                return null;
            }
            final ISegmentFinder segmentFinder = getSegmentFinder(key);
            final ICloseableIterable<TimeRange> segmentsReverse = getSegmentsReverse(segmentFinder,
                    segmentFinder.getDay(adjFrom), segmentFinder.getDay(adjTo), lastAvailableSegmentTo);
            try (ICloseableIterator<TimeRange> it = segmentsReverse.iterator()) {
                V latestValue = null;
                while (it.hasNext()) {
                    final TimeRange segment = it.next();
                    final SegmentedKey<K> segmentedKey = new SegmentedKey<K>(key, segment);
                    maybeInitSegment(segmentedKey);
                    final V newValue = segmentedTable.getLatestValue(segmentedKey, date);
                    if (newValue != null) {
                        final FDate newValueTime = segmentedTable.extractEndTime(newValue);
                        if (newValueTime.isBeforeOrEqualToNotNullSafe(date)) {
                            /*
                             * even if we got the first value in this segment and it is after the desired key we just
                             * continue to the beginning to search for an earlier value until we reach the overall
                             * firstValue
                             */
                            latestValue = newValue;
                            break;
                        }
                    }
                }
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

    public V getLatestValue(final long index) {
        final long adjIndex = adjustIndex(index);
        final IndexedSegmentedKey<K> indexedSegmentedKey = getLatestSegmentedKeyFromIndex(adjIndex);
        if (indexedSegmentedKey == null) {
            return null;
        }
        final long segmentedIndex = adjIndex - indexedSegmentedKey.getPrecedingValueCount();
        final V latestValue = segmentedTable.getLatestValue(indexedSegmentedKey.getSegmentedKey(), segmentedIndex);
        return latestValue;
    }

    private long adjustIndex(final long index) {
        final long maxIndex = size() - 1L;
        if (index >= maxIndex) {
            return maxIndex;
        } else if (index <= 0) {
            return 0L;
        } else {
            return index;
        }
    }

    private IndexedSegmentedKey<K> getLatestSegmentedKeyFromIndex(final long index) {
        return latestSegmentedKeyFromIndexCache.get(index);
    }

    private IndexedSegmentedKey<K> newLatestSegmentedKeyFromIndex(final long index) {
        final SegmentCountSnapshot snapshot = getSegmentCountSnapshot();
        for (final SegmentCountEntry entry : snapshot.getEntries()) {
            if (!entry.isCompleteOnly()) {
                continue;
            }
            final long combinedValueCount = entry.getPrecedingCompleteValueCount() + entry.getLookupSize();
            if (combinedValueCount > index) {
                return new IndexedSegmentedKey<>(
                        new SegmentedKey<K>(key, entry.getTimeRange()), entry.getPrecedingCompleteValueCount());
            }
        }
        return null;
    }

    private SegmentCountSnapshot getSegmentCountSnapshot() {
        int epoch = lastResetIndex.get();
        long statusRevision = segmentStatusTable.getRevision();
        SegmentCountSnapshot snapshot = segmentCountSnapshot;
        if (snapshot != null && snapshot.getResetIndex() == epoch
                && snapshot.getStatusRevision() == statusRevision) {
            return snapshot;
        }
        synchronized (segmentCountSnapshotLock) {
            statusRevision = segmentStatusTable.getRevision();
            snapshot = segmentCountSnapshot;
            if (snapshot != null && snapshot.getResetIndex() == epoch
                    && snapshot.getStatusRevision() == statusRevision) {
                return snapshot;
            }
            //A snapshot built while an update/delete moved the reset generation is discarded and rebuilt so a completed,
            //deleted or reset segment is never served from a mixed scan; the epoch and status revision checks after
            //the walk close the window between a concurrent clear/external status change and cache publication.
            while (true) {
                final SegmentCountSnapshot rebuilt = newSegmentCountSnapshot(epoch, statusRevision);
                final int observedEpoch = lastResetIndex.get();
                final long observedStatusRevision = segmentStatusTable.getRevision();
                if (observedEpoch == epoch && observedStatusRevision == statusRevision) {
                    segmentCountSnapshot = rebuilt;
                    return rebuilt;
                }
                epoch = observedEpoch;
                statusRevision = observedStatusRevision;
            }
        }
    }

    private SegmentCountSnapshot newSegmentCountSnapshot(final int resetIndex, final long statusRevision) {
        final List<SegmentCountEntry> entries = new ArrayList<>();
        final Map<TimeRange, SegmentCountEntry> byRange = ILockCollectionFactory.getInstance(false).newMap();
        long precedingCompleteValueCount = 0L;
        try (ICloseableIterator<Entry<TimeRange, SegmentStatus>> rangeValues = segmentStatusTable.range()) {
            while (rangeValues.hasNext()) {
                final Entry<TimeRange, SegmentStatus> row = rangeValues.next();
                final TimeRange timeRange = row.getKey();
                final SegmentStatus status = row.getValue();
                final boolean complete = status != null && status.isComplete();
                final boolean completeOnly = status == SegmentStatus.COMPLETE;
                final long lookupSize;
                if (complete) {
                    final SegmentedKey<K> segmentedKey = new SegmentedKey<K>(key, timeRange);
                    lookupSize = segmentedTable.getLookupTableCache(segmentedKey).size();
                } else {
                    lookupSize = 0L;
                }
                final SegmentCountEntry entry = new SegmentCountEntry(timeRange, complete, completeOnly, lookupSize,
                        precedingCompleteValueCount);
                entries.add(entry);
                byRange.put(timeRange, entry);
                if (completeOnly) {
                    precedingCompleteValueCount += lookupSize;
                }
            }
        }
        return new SegmentCountSnapshot(resetIndex, statusRevision, entries, byRange, precedingCompleteValueCount);
    }

    public V getPreviousValue(final FDate date, final int shiftBackUnits) {
        switch (lookupMode) {
        case Value:
            return getPreviousValueByValue(date, shiftBackUnits);
        case ValueUntilIndexAvailable:
            if (isLookupByIndexAvailable()) {
                return getPreviousValueByIndex(date, shiftBackUnits);
            } else {
                return getPreviousValueByValue(date, shiftBackUnits);
            }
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
        final FDate firstTime = segmentedTable.extractEndTime(firstValue);
        if (date.isBeforeOrEqualToNotNullSafe(firstTime)) {
            return firstValue;
        } else {
            final long valueIndex = previousValueIndexLookupCache.get(new RangeShiftUnitsKey(date, shiftBackUnits));
            return getLatestValue(valueIndex);
        }
    }

    private long previousValueIndexLookup(final FDate date, final int shiftBackUnits) {
        final AShiftBackUnitsLoopLongIndex<V> shiftBackLoop = new AShiftBackUnitsLoopLongIndex<V>(date,
                shiftBackUnits) {
            @Override
            protected V getLatestValue(final long index) {
                return ASegmentedTimeSeriesLookupStorageCache.this.getLatestValue(index);
            }

            @Override
            protected long getLatestValueIndex(final FDate date) {
                return ASegmentedTimeSeriesLookupStorageCache.this.getLatestValueIndex(date);
            }

            @Override
            protected FDate extractEndTime(final V value) {
                return segmentedTable.extractEndTime(value);
            }

            @Override
            protected long size() {
                return ASegmentedTimeSeriesLookupStorageCache.this.size();
            }
        };
        shiftBackLoop.loop();
        return shiftBackLoop.getPrevValueIndex();
    }

    private V getPreviousValueByValue(final FDate date, final int shiftBackUnits) {
        assertShiftUnitsPositiveNonZero(shiftBackUnits);
        final V firstValue = getFirstValue();
        if (firstValue == null) {
            return null;
        }
        final FDate firstTime = segmentedTable.extractEndTime(firstValue);
        if (date.isBeforeOrEqualToNotNullSafe(firstTime)) {
            return firstValue;
        } else {
            final int version = directoryHashKey.getDirectoryHashKeyVersion().getVersion();
            final int indexNumber = 0;
            final SingleValue value = storage.getOrLoad_previousValueLookupTable(hashKey, version, indexNumber, date,
                    shiftBackUnits, () -> {
                        final ShiftBackUnitsLoop<V> shiftBackLoop = new ShiftBackUnitsLoop<>(date, shiftBackUnits,
                                segmentedTable::extractEndTime);
                        final ICloseableIterable<V> rangeValuesReverse = readRangeValuesReverse(date, null,
                                DisabledLock.INSTANCE, new ISkipMemoryFileSummaryFunction() {
                                    @Override
                                    public boolean skipFile(final MemoryFileSummary file) {
                                        final boolean skip = shiftBackLoop.getPrevValue() != null
                                                && file.getValueCount() < shiftBackLoop.getShiftBackRemaining();
                                        if (skip) {
                                            shiftBackLoop.skip(file.getValueCount());
                                        }
                                        return skip;
                                    }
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
            if (isLookupByIndexAvailable()) {
                return getNextValueByIndex(date, shiftForwardUnits);
            } else {
                return getNextValueByValue(date, shiftForwardUnits);
            }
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
        final FDate lastTime = segmentedTable.extractEndTime(lastValue);
        if (date.isAfterOrEqualToNotNullSafe(lastTime)) {
            return lastValue;
        } else {
            final long valueIndex = nextValueIndexLookupCache.get(new RangeShiftUnitsKey(date, shiftForwardUnits));
            return getLatestValue(valueIndex);
        }
    }

    private long nextValueIndexLookup(final FDate date, final int shiftForwardUnits) {
        final AShiftForwardUnitsLoopLongIndex<V> shiftForwardLoop = new AShiftForwardUnitsLoopLongIndex<V>(date,
                shiftForwardUnits) {
            @Override
            protected V getLatestValue(final long index) {
                return ASegmentedTimeSeriesLookupStorageCache.this.getLatestValue(index);
            }

            @Override
            protected long getLatestValueIndex(final FDate date) {
                return ASegmentedTimeSeriesLookupStorageCache.this.getLatestValueIndex(date);
            }

            @Override
            protected FDate extractEndTime(final V value) {
                return segmentedTable.extractEndTime(value);
            }

            @Override
            protected long size() {
                return ASegmentedTimeSeriesLookupStorageCache.this.size();
            }
        };
        shiftForwardLoop.loop();
        return shiftForwardLoop.getNextValueIndex();
    }

    private V getNextValueByValue(final FDate date, final int shiftForwardUnits) {
        assertShiftUnitsPositiveNonZero(shiftForwardUnits);
        final V lastValue = getLastValue();
        if (lastValue == null) {
            return null;
        }
        final FDate lastTime = segmentedTable.extractEndTime(lastValue);
        if (date.isAfterOrEqualToNotNullSafe(lastTime)) {
            return lastValue;
        } else {
            final int version = directoryHashKey.getDirectoryHashKeyVersion().getVersion();
            final int indexNumber = 0;
            final SingleValue value = storage.getOrLoad_nextValueLookupTable(hashKey, version, indexNumber, date,
                    shiftForwardUnits, () -> {
                        final ShiftForwardUnitsLoop<V> shiftForwardLoop = new ShiftForwardUnitsLoop<>(date,
                                shiftForwardUnits, segmentedTable::extractEndTime);
                        final ICloseableIterable<V> rangeValues = readRangeValues(date, null, DisabledLock.INSTANCE,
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

    private void maybePrepareForUpdate(final TimeRange segmentToBeInitialized) {
        maybePrepareForUpdate(segmentToBeInitialized, null);
    }

    private void maybePrepareForUpdate(final TimeRange segmentToBeInitialized,
            final FDate capturedLastAvailableSegmentTo) {
        try {
            deleteLock.lockInterruptibly();
        } catch (final InterruptedException e) {
            throw new RuntimeException(e);
        }
        try {
            final FDate maxLastAvailableSegmentToWithoutInitializing;
            if (segmentToBeInitialized == null) {
                maxLastAvailableSegmentToWithoutInitializing = getLastAvailableSegmentTo(key, null);
            } else {
                maxLastAvailableSegmentToWithoutInitializing = null;
            }
            final FDate prevLastAvailableSegmentTo = getPrevLastAvailableSegmentTo(
                    maxLastAvailableSegmentToWithoutInitializing);
            if (isNewSegmentAtTheEnd(maxLastAvailableSegmentToWithoutInitializing, prevLastAvailableSegmentTo,
                    segmentToBeInitialized, capturedLastAvailableSegmentTo)) {
                if (prevLastAvailableSegmentTo != null) {
                    storage.deleteRange_latestValueLookupTable(hashKey, prevLastAvailableSegmentTo);
                    storage.deleteRange_nextValueLookupTable(hashKey); //we cannot be sure here about the date since shift keys can be arbitrarily large
                    storage.deleteRange_previousValueLookupTable(hashKey, prevLastAvailableSegmentTo);
                }
                clearCaches();
            }
        } finally {
            deleteLock.unlock();
        }
    }

    private FDate getPrevLastAvailableSegmentTo(final FDate maxLastAvailableSegmentToWithoutLive) {
        if (maxLastAvailableSegmentToWithoutLive != null) {
            return getPrevLastAvailableSegmentToWithoutLive(maxLastAvailableSegmentToWithoutLive);
        } else {
            return getPrevLastAvailableSegmentToWithLive();
        }
    }

    private FDate getPrevLastAvailableSegmentToWithoutLive(final FDate maxLastAvailableSegmentToWithoutLive) {
        Optional<FDate> cachedPrevLastAvailableSegmentToWithoutLiveCopy = cachedPrevLastAvailableSegmentToWithoutLive;
        if (cachedPrevLastAvailableSegmentToWithoutLiveCopy == null) {
            Entry<TimeRange, SegmentStatus> latestRow = segmentStatusTable.getLatest();
            if (latestRow != null) {
                while (latestRow.getValue() == SegmentStatus.INITIALIZING
                        && maxLastAvailableSegmentToWithoutLive.isBeforeNotNullSafe(latestRow.getKey().getTo())) {
                    //this must be a live segment which we are not interested in here
                    final Entry<TimeRange, SegmentStatus> prevRow = segmentStatusTable
                            .getLatest(latestRow.getKey().subtractDuration(Duration.ONE_MILLISECOND));
                    if (prevRow == null) {
                        //no earlier segment available
                        break;
                    }
                    if (prevRow.getKey().getTo().isAfterOrEqualToNotNullSafe(latestRow.getKey().getTo())) {
                        //no earlier segment available
                        break;
                    }
                    latestRow = prevRow;
                }
                cachedPrevLastAvailableSegmentToWithoutLiveCopy = Optional.of(latestRow.getKey().getTo());
            } else {
                cachedPrevLastAvailableSegmentToWithoutLiveCopy = Optional.empty();
            }
            cachedPrevLastAvailableSegmentToWithoutLive = cachedPrevLastAvailableSegmentToWithoutLiveCopy;
        }
        return cachedPrevLastAvailableSegmentToWithoutLiveCopy.orElse(null);
    }

    private FDate getPrevLastAvailableSegmentToWithLive() {
        Optional<FDate> cachedPrevLastAvailableSegmentToWithLiveCopy = cachedPrevLastAvailableSegmentToWithLive;
        if (cachedPrevLastAvailableSegmentToWithLiveCopy == null) {
            final Entry<TimeRange, SegmentStatus> latestRow = segmentStatusTable.getLatest();
            if (latestRow != null) {
                cachedPrevLastAvailableSegmentToWithLiveCopy = Optional.of(latestRow.getKey().getTo());
            } else {
                cachedPrevLastAvailableSegmentToWithLiveCopy = Optional.empty();
            }
            cachedPrevLastAvailableSegmentToWithLive = cachedPrevLastAvailableSegmentToWithLiveCopy;
        }
        return cachedPrevLastAvailableSegmentToWithLiveCopy.orElse(null);
    }

    private boolean isNewSegmentAtTheEnd(final FDate maxLastAvailableSegmentToWithoutLive,
            final FDate prevLastAvailableSegmentTo, final TimeRange segmentToBeInitialized,
            final FDate capturedLastAvailableSegmentTo) {
        if (prevLastAvailableSegmentTo == null) {
            return true;
        }
        final FDate lastAvailableSegmentTo;
        if (segmentToBeInitialized == null) {
            lastAvailableSegmentTo = maxLastAvailableSegmentToWithoutLive;
        } else {
            lastAvailableSegmentTo = capturedLastAvailableSegmentTo != null ? capturedLastAvailableSegmentTo
                    : getLastAvailableSegmentTo(key, segmentToBeInitialized.getTo());
        }
        if (lastAvailableSegmentTo == null) {
            return false;
        }
        if (segmentToBeInitialized == null) {
            /*
             * prevLastAvailableSegmentToWithLive could be higher than lastAvailableSegmentTo after a restart when live
             * segment was in initializing state, thus we have to make sure to compare against the last initialized
             * segment if available and can not do equals check here against prevLastAvailableSegmentToWithoutLive
             */
            return lastAvailableSegmentTo.isAfterNotNullSafe(prevLastAvailableSegmentTo);
        } else {
            return !lastAvailableSegmentTo.equals(prevLastAvailableSegmentTo)
                    && segmentToBeInitialized.getFrom().isAfterNotNullSafe(prevLastAvailableSegmentTo);
        }
    }

    private void assertShiftUnitsPositiveNonZero(final int shiftUnits) {
        if (shiftUnits < 0) {
            throw new IllegalArgumentException("shiftUnits needs to be a positive or zero value: " + shiftUnits);
        }
    }

    public V getFirstValue() {
        if (cachedFirstValue != null) {
            maybePrepareForUpdate(null);
        }
        Optional<V> cachedFirstValueCopy = cachedFirstValue;
        if (cachedFirstValueCopy == null) {
            final FDate firstAvailableSegmentFrom = getFirstAvailableSegmentFrom(key);
            if (firstAvailableSegmentFrom == null) {
                cachedFirstValueCopy = Optional.empty();
            } else {
                FDate lastAvailableSegmentTo = getLastAvailableSegmentTo(key, null);
                final ISegmentFinder segmentFinder = getSegmentFinder(key);
                final TimeRange nextSegment = segmentFinder.getCacheQuery()
                        .getValue(lastAvailableSegmentTo.addPicoseconds(1));
                if (nextSegment.getFrom().equals(lastAvailableSegmentTo)) {
                    //adjust for overlapping segments
                    lastAvailableSegmentTo = lastAvailableSegmentTo.addPicoseconds(-1);
                }
                final TimeRange lastSegment = segmentFinder.getCacheQuery().getValue(lastAvailableSegmentTo);
                TimeRange segment = segmentFinder.getCacheQuery().getValue(firstAvailableSegmentFrom);
                if (!segment.getFrom().equalsNotNullSafe(firstAvailableSegmentFrom)) {
                    throw new IllegalStateException("segment.from [" + segment.getFrom()
                            + "] should be equal to firstAvailableSegmentFrom [" + firstAvailableSegmentFrom + "]");
                }
                while (cachedFirstValueCopy == null
                        && segment.getFrom().isBeforeOrEqualToNotNullSafe(lastSegment.getFrom())) {
                    final SegmentedKey<K> segmentedKey = new SegmentedKey<K>(key, segment);
                    maybeInitSegment(segmentedKey);
                    final V potentialFirstValue = segmentedTable.getLookupTableCache(segmentedKey).getFirstValue();
                    final V firstValue;
                    if (potentialFirstValue == null) {
                        segment = segmentFinder.getCacheQuery().getValue(segment.getTo().addPicoseconds(1));
                    } else {
                        firstValue = potentialFirstValue;
                        cachedFirstValueCopy = Optional.of(firstValue);
                    }
                }
                if (cachedFirstValueCopy == null) {
                    cachedFirstValueCopy = Optional.empty();
                }
            }
            cachedFirstValue = cachedFirstValueCopy;
        }
        return cachedFirstValueCopy.orElse(null);
    }

    public V getLastValue() {
        if (cachedLastValue != null) {
            maybePrepareForUpdate(null);
        }
        Optional<V> cachedLastValueCopy = cachedLastValue;
        if (cachedLastValueCopy == null) {
            final FDate lastAvailableSegmentTo = getLastAvailableSegmentTo(key, null);
            if (lastAvailableSegmentTo == null) {
                cachedLastValueCopy = Optional.empty();
            } else {
                final V lastValue = getLatestValue(FDates.MAX_DATE);
                cachedLastValueCopy = Optional.ofNullable(lastValue);
            }
            cachedLastValue = cachedLastValueCopy;
        }
        return cachedLastValueCopy.orElse(null);
    }

    public boolean isLookupByIndexAvailable() {
        if (lookupByIndexAvailable) {
            return true;
        }
        final boolean schedulePossible;
        lookupByIndexAvailableLock.lock();
        try {
            if (lookupByIndexAvailable) {
                return true;
            }
            if (lookupByIndexAvailableFutureDisabled) {
                return false;
            }
            final Future<?> future = lookupByIndexAvailableFuture;
            schedulePossible = future == null || future.isDone();
        } finally {
            lookupByIndexAvailableLock.unlock();
        }
        if (!schedulePossible) {
            return false;
        }
        final FDate lastAvailableSegmentTo = getLastAvailableSegmentTo(key, null);
        if (lastAvailableSegmentTo == null) {
            return false;
        }
        lookupByIndexAvailableLock.lock();
        try {
            if (lookupByIndexAvailable) {
                return true;
            }
            if (lookupByIndexAvailableFutureDisabled) {
                return false;
            }
            final Future<?> future = lookupByIndexAvailableFuture;
            if (future != null && !future.isDone()) {
                return false;
            }
            final long currentNanos = FDateNanos.elapsedNanos();
            if (TimeSeriesProperties.ACQUIRE_UPDATE_LOCK_TIMEOUT
                    .isGreaterThanNanos(currentNanos - lookupByIndexAvailableFutureLastRunNanos)) {
                return false;
            }
            lookupByIndexAvailableFutureLastRunNanos = currentNanos;
            lookupByIndexAvailableFuture = LOAD_INDEX_EXECUTOR.submit(new Runnable() {
                @Override
                public void run() {
                    try {
                        final ISegmentFinder segmentFinder = getSegmentFinder(key);
                        final TimeRange lastAvailableSegment = segmentFinder.getCacheQueryWithFuture()
                                .getValue(lastAvailableSegmentTo.addPicoseconds(-1));
                        final long prefixValueCount = getPrecedingValueCount(
                                new SegmentedKey<K>(key, lastAvailableSegment));
                        if (prefixValueCount < 0L) {
                            //-1L is the "no bounds / prefix incomplete" sentinel, not a count: the index stays
                            //unavailable, so reads keep using the value walk (case Value:) and the throttle at
                            //the top of this method retries once demand has built the missing segment
                            return;
                        }
                        lookupByIndexAvailable = true;
                    } catch (final Throwable t) {
                        if (Throwables.isCausedByInterrupt(t)) {
                            //ignore
                            return;
                        } else {
                            throw t;
                        }
                    }
                }
            });
        } finally {
            lookupByIndexAvailableLock.unlock();
        }
        return lookupByIndexAvailable;
    }

    public long getPrecedingValueCount(final SegmentedKey<K> beforeSegmentedKey) {
        /*
         * prevent deadlock with nested initSegment calls that clear the cache again, thus don't use computeIfAbsent or
         * a loadingCache
         */
        final Long existing = precedingValueCountCache.get(beforeSegmentedKey);
        if (existing != null) {
            return existing;
        }
        final long computed = newPrecedingValueCount(beforeSegmentedKey);
        precedingValueCountCache.put(beforeSegmentedKey, computed);
        return computed;
    }

    private long newPrecedingValueCount(final SegmentedKey<K> beforeSegmentedKey) {
        final FDate firstAvailableSegmentFrom = getFirstAvailableSegmentFrom(key);
        if (firstAvailableSegmentFrom == null) {
            return -1L;
        }
        final FDate lastAvailableSegmentTo = getLastAvailableSegmentTo(key, null);
        if (lastAvailableSegmentTo == null) {
            return -1L;
        }
        //adjust dates directly to prevent unnecessary segment calculations
        long precedingValueCount = 0L;
        final FDate adjFrom = firstAvailableSegmentFrom;
        final FDate adjTo = FDates.min(lastAvailableSegmentTo, beforeSegmentedKey.getSegment().getTo());
        final ISegmentFinder segmentFinder = getSegmentFinder(key);
        try (ICloseableIterator<TimeRange> segments = getSegments(segmentFinder, segmentFinder.getDay(adjFrom),
                segmentFinder.getDay(adjTo), lastAvailableSegmentTo).iterator()) {
            while (segments.hasNext()) {
                final TimeRange value = segments.next();
                if (value.equals(beforeSegmentedKey.getSegment())) {
                    break;
                }
                /*
                 * The prefix must be complete for an index count to be stable - that part of the law stays. What must
                 * not happen here is BUILDING it: this loop runs on the one-thread LOAD_INDEX pool (:103-104), and the
                 * thread that probes index availability is often inside a live-cache update round holding that
                 * cache's write lock, so an eager download of every earlier segment turns into a multi-minute wait for
                 * everyone else. Measured 2026-12-13 00:42 on the feed box (jstack harvest record): the pool
                 * thread was RUNNABLE here owning the store per-segment write lock 0x00000002177d1a00, while "main"
                 * sat in parking-to-wait-for on that same lock from getSegmentStatusWithReadLock(:742) via
                 * maybeInitSegmentSync(:479), itself already holding two other segment locks and
                 * LiveCacheUpdateLockPolicy.runUpdateRound's cache lock. The prefix walk is NOT a year of daily
                 * segments for that family: PeriodicalSegmentFinder gives a yearly period a segment unit of YEARS on a
                 * DECADES base (:213-216, and :278 for the plain-year case), so a DAILY-or-larger key walks whole years
                 * (two in the store's configured horizon), while the families that actually produce hundreds of segment
                 * loads are the sub-daily ones - measured in one cold arm's log: 1,323 lines naming
                 * Time[ONE_MIN] and 652 Time[FIVE_MINS] against 1 Time[DAILY]. 
                 * A missing prefix segment therefore voids THIS build by returning the same -1L "no bounds" sentinel
                 * the method already uses (:1707/:1711). It is a sentinel, not a count: isLookupByIndexAvailable()'s
                 * probe checks the value before flipping the flag, and latestValueIndexLookup() refuses to add it.
                 * Throwing here was tried and is wrong: getPrecedingValueCount has callers beyond the probe (it is
                 * reached from deleteAll and from the size paths), and an exception turned 39 cells of the module's
                 * own segmented-store suites red.
                 */
                final SegmentCountEntry entry = getSegmentCountSnapshot().getEntry(value);
                if (entry == null) {
                    //an external status row not in the snapshot range: keep the live completeness read but never build a prefix
                    final SegmentedKey<K> segmentedKey = new SegmentedKey<K>(key, value);
                    if (!isSegmentComplete(segmentedKey)) {
                        return -1L;
                    }
                    precedingValueCount += segmentedTable.getLookupTableCache(segmentedKey).size();
                } else {
                    if (!entry.isComplete()) {
                        return -1L;
                    }
                    precedingValueCount += entry.getLookupSize();
                }
            }
        }
        return precedingValueCount;
    }

    public long size() {
        return getSegmentCountSnapshot().getCompleteValueCount();
    }

    public long size(final FDate from, final FDate to) {
        switch (lookupMode) {
        case Value:
            return sizeByValue(from, to);
        case ValueUntilIndexAvailable:
            if (isLookupByIndexAvailable()) {
                return sizeByIndex(from, to);
            } else {
                return sizeByValue(from, to);
            }
        case Index:
            return sizeByIndex(from, to);
        default:
            throw UnknownArgumentException.newInstance(TimeSeriesLookupMode.class, lookupMode);
        }
    }

    private long sizeByValue(final FDate from, final FDate to) {
        final FDate firstAvailableSegmentFrom = getFirstAvailableSegmentFrom(key);
        if (firstAvailableSegmentFrom == null) {
            return 0L;
        }
        final FDate lastAvailableSegmentTo = getLastAvailableSegmentTo(key, to);
        if (lastAvailableSegmentTo == null) {
            return 0L;
        }
        //adjust dates directly to prevent unnecessary segment calculations
        final FDate adjFrom = FDates.max(from, firstAvailableSegmentFrom);
        final FDate adjTo = FDates.min(to, lastAvailableSegmentTo);
        final ISegmentFinder segmentFinder = getSegmentFinder(key);
        long size = 0L;
        try (ICloseableIterator<TimeRange> segments = getSegments(segmentFinder, segmentFinder.getDay(adjFrom),
                segmentFinder.getDay(adjTo), lastAvailableSegmentTo).iterator()) {
            while (segments.hasNext()) {
                final TimeRange rangeKey = segments.next();
                final SegmentedKey<K> segmentedKey = new SegmentedKey<K>(key, rangeKey);
                maybeInitSegment(segmentedKey);
                final FDate segmentAdjFrom = FDates.max(adjFrom, rangeKey.getFrom());
                final FDate segmentAdjTo = FDates.min(adjTo, rangeKey.getTo());
                try (ICloseableLock compositeReadLock = segmentedTable.getTableLock(segmentedKey).readLocked()) {
                    size += segmentedTable.getLookupTableCache(segmentedKey).size(segmentAdjFrom, segmentAdjTo);
                }
            }
        }
        return size;
    }

    private long sizeByIndex(final FDate from, final FDate to) {
        long fromIndex = getLatestValueIndex(from);
        if (fromIndex < 0) {
            return 0L;
        }
        final V fromValue = getLatestValue(fromIndex);
        final FDate fromValueKey = segmentedTable.extractEndTime(fromValue);
        if (fromValueKey.isBeforeNotNullSafe(from)) {
            fromIndex++;
        }
        final long toIndex = getLatestValueIndex(to);
        return toIndex - fromIndex + 1;
    }

    public boolean isEmptyOrInconsistent() {
        lastInconsistencyReason = InconsistencyReason.NONE;
        try {
            getFirstValue();
            getLastValue();
        } catch (final Throwable t) {
            if (Throwables.isCausedByType(t, SerializationException.class)) {
                //e.g. fst: unable to find class for code 88 after version upgrade
                log.warn("Table data for [%s] is inconsistent and needs to be reset. Exception during getLastValue: %s",
                        hashKey, t.toString());
                lastInconsistencyReason = InconsistencyReason.INVALID_SERIALIZATION;
                return true;
            } else if (Throwables.isCausedByType(t, IOException.class)) {
                //The assumption in the else-branch below, that a read can only fail as a serde failure, is the same one
                //TimeSeriesLookupStorageCache had to give up: a stored stream that lost bytes fails in the compression
                //layer with an IOException ("Stream is corrupted" from the LZ4 block reader). Letting that escape the
                //question "may this key be reset?" leaves the key broken forever, because the consumer that could
                //rebuild it is never given an answer. Measured here by SegmentedCorruptBytesRecoveryTest: a byte flip
                //inside a published index generation propagated as RuntimeException(IOException: Stream is corrupted).
                log.warn("Table data for [%s] is inconsistent and needs to be reset. The stored stream cannot be read: %s",
                        hashKey, t.toString());
                lastInconsistencyReason = InconsistencyReason.CORRUPT_STORAGE;
                return true;
            } else {
                //neither a serde failure nor a stream failure: our own bug. Recording it as an inconsistency would send
                //the consumer to re-download data that was never damaged
                throw Throwables.propagate(t);
            }
        }
        boolean empty = true;
        try (ICloseableIterator<Entry<TimeRange, SegmentStatus>> iterator = segmentStatusTable.range()) {
            while (iterator.hasNext()) {
                final Entry<TimeRange, SegmentStatus> row = iterator.next();
                final SegmentStatus status = row.getValue();
                if (status == SegmentStatus.COMPLETE) {
                    final SegmentedKey<K> segmentKey = new SegmentedKey<K>(key, row.getKey());
                    if (segmentedTable.isEmptyOrInconsistent(segmentKey)) {
                        //the per-segment check knows WHICH arm indicted it; take that answer rather than guessing from
                        //the aggregate boolean, or the reason a consumer reads is the segment finder's, not the
                        //segment's
                        lastInconsistencyReason = segmentedTable.getLookupTableCache(segmentKey)
                                .getLastInconsistencyReason();
                        return true;
                    }
                }
                empty = false;
            }
        }
        if (empty) {
            //no COMPLETE segment at all: this key was never built, which is a different act for a recovery than a key
            //whose chain contradicts itself - without a reason here a consumer reading true cannot tell "nothing to
            //heal" from "damaged", and the honest answer for a fresh key is that there is nothing to wipe
            lastInconsistencyReason = InconsistencyReason.NO_SUMMARIES;
        }
        return empty;
    }

    @Override
    public void close() {
        lookupByIndexAvailableFutureDisabled = true;
        final Future<?> future;
        lookupByIndexAvailableLock.lock();
        try {
            future = lookupByIndexAvailableFuture;
        } finally {
            lookupByIndexAvailableLock.unlock();
        }
        if (future != null) {
            future.cancel(true);
        }
        clearCaches();
        closed = true;
    }

    private final class LatestValueByIndexCache extends ALatestValueByIndexCache<V> {
        @Override
        protected long getLatestValueIndex(final FDate key) {
            return ASegmentedTimeSeriesLookupStorageCache.this.getLatestValueIndex(key);
        }

        @Override
        protected V getLatestValue(final long index) {
            return ASegmentedTimeSeriesLookupStorageCache.this.getLatestValue(index);
        }

        @Override
        protected FDate extractEndTime(final V value) {
            return segmentedTable.extractEndTime(value);
        }

        @Override
        protected int getLastResetIndex() {
            return lastResetIndex.get();
        }
    }

}
