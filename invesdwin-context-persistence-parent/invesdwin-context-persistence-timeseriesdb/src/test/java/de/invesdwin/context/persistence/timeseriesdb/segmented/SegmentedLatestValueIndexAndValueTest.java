package de.invesdwin.context.persistence.timeseriesdb.segmented;

import java.io.File;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.stats.CacheStats;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache.IndexedValue;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.segmented.finder.HistoricalCacheSegmentFinder;
import de.invesdwin.context.persistence.timeseriesdb.segmented.finder.ISegmentFinder;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.EmptyCloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.collections.loadingcache.historical.AHistoricalCache;
import de.invesdwin.util.concurrent.lock.Locks;
import de.invesdwin.util.concurrent.lock.trace.EnabledLockTrace;
import de.invesdwin.util.concurrent.lock.trace.ILockTrace;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.reflection.Reflections;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FDates;
import de.invesdwin.util.time.date.FTimeUnit;
import de.invesdwin.util.time.duration.Duration;
import de.invesdwin.util.time.range.TimeRange;

/**
 * Parity and load-count cells for the combined inner lookup that resolves the latest value and its global index from
 * one segment result load instead of calling {@code getLatestValueIndex} followed by {@code getLatestValue}.
 * <p>
 * The lock-trace cell counts inner table read-lock acquisitions for the candidate segment: the separate pair locks
 * twice (once per lookup), the combined accessor locks once. Mutations that restore the second segmented lookup or
 * drop the fallback-zero/value-time validation both turn a cell here red.
 */
@NotThreadSafe
public class SegmentedLatestValueIndexAndValueTest extends ATest {

    private static final String KEY = "k";

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY, SegmentedLatestValueIndexAndValueTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    /**
     * A middle date, a date before the segment's first value (fallback index zero), duplicates at one timestamp and the
     * null/MIN/MAX boundaries must keep the exact index/value pair the two separate lookups produce.
     */
    @Test
    public void parityAcrossMiddleFallbackDuplicatesAndBoundaries() throws Exception {
        final IndexedDB db = newIndexedDB("parity");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final TimeRange segment2015 = db.segmentOf(KEY, 2015);
            final TimeRange segment2016 = db.segmentOf(KEY, 2016);
            final TimeRange segment2018 = db.segmentOf(KEY, 2018);
            initSegment(db, cache, KEY, segment2015, daysOfMonth(2015, 1, 1, 10));
            initSegment(db, cache, KEY, segment2016, daysOfMonth(2016, 1, 1, 10));
            final List<FDate> duplicates = new ArrayList<>();
            duplicates.add(FDateBuilder.newDate(2018, 1, 1));
            duplicates.add(FDateBuilder.newDate(2018, 1, 1));
            duplicates.add(FDateBuilder.newDate(2018, 1, 1));
            duplicates.add(FDateBuilder.newDate(2018, 1, 2));
            duplicates.add(FDateBuilder.newDate(2018, 1, 3));
            initSegment(db, cache, KEY, segment2018, duplicates);

            final SegmentedKey<String> key2016 = new SegmentedKey<>(KEY, segment2016);
            assertParity(db, key2016, FDateBuilder.newDate(2016, 1, 6, 12, 0));
            //before the segment's first value: fallback index zero with the first value must be preserved
            assertParity(db, key2016, FDateBuilder.newDate(2015, 12, 31, 12, 0));
            assertParity(db, key2016, FDates.MIN_DATE);
            assertParity(db, key2016, (FDate) null);
            assertParity(db, key2016, FDates.MAX_DATE);

            //duplicate timestamps: highest index at the duplicate timestamp, same on both paths
            final SegmentedKey<String> key2018 = new SegmentedKey<>(KEY, segment2018);
            assertParity(db, key2018, FDateBuilder.newDate(2018, 1, 1, 12, 0));

            //weak result cache cleared between reads: a reloaded result still agrees, and the combined accessor loads
            //only that one segment result
            final TimeSeriesLookupStorageCache<SegmentedKey<String>, FDate> cacheInner = db.getSegmentedTable()
                    .getLookupTableCache(key2016);
            final IndexedValue<FDate> beforeClear = cacheInner.getLatestValueIndexAndValue(FDateBuilder.newDate(2016, 1, 6, 12, 0));
            cacheInner.clearCaches();
            final IndexedValue<FDate> afterClear = cacheInner.getLatestValueIndexAndValue(FDateBuilder.newDate(2016, 1, 6, 12, 0));
            Assertions.assertThat(afterClear.getIndex()).isEqualTo(beforeClear.getIndex());
            Assertions.assertThat(afterClear.getValue()).isEqualTo(beforeClear.getValue());
        } finally {
            db.close();
        }
    }

    /**
     * Empty segments answer index -1 with a null value for the middle range and every boundary, matching the separate
     * lookups without dereferencing missing summaries.
     */
    @Test
    public void emptyInnerSegmentAnswersMinusOneAndNullAtEveryBoundary() throws Exception {
        final IndexedDB db = newIndexedDB("emptyInner");
        try {
            final TimeRange segment2016 = db.segmentOf(KEY, 2016);
            final SegmentedKey<String> key2016 = new SegmentedKey<>(KEY, segment2016);
            assertParity(db, key2016, FDateBuilder.newDate(2016, 1, 6, 12, 0));
            assertParity(db, key2016, FDates.MIN_DATE);
            assertParity(db, key2016, (FDate) null);
            assertParity(db, key2016, FDates.MAX_DATE);
            final IndexedValue<FDate> combined = db.getSegmentedTable()
                    .getLatestValueIndexAndValue(key2016, FDateBuilder.newDate(2016, 1, 6, 12, 0));
            Assertions.assertThat(combined.getIndex()).isEqualTo(-1L);
            Assertions.assertThat(combined.getValue()).isNull();
        } finally {
            db.close();
        }
    }

    /**
     * Outer segmented integration: the candidate segment's first value lies after the requested date, so its value-time
     * validation must reject it and continue to the earlier segment (global index 9). Dropping that check would answer
     * 10 from the wrong side of the date; dropping the fallback zero would skip the first segment's own candidate in
     * the parity cell above.
     */
    @Test
    public void outerLatestValueIndexValidatesCandidateValueTimeAndKeepsEarlierSegmentIndex() throws Exception {
        final IndexedDB db = newIndexedDB("outerValidation");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final TimeRange segment2015 = db.segmentOf(KEY, 2015);
            final TimeRange segment2016 = db.segmentOf(KEY, 2016);
            initSegment(db, cache, KEY, segment2015, daysOfMonth(2015, 1, 1, 10));
            //segment 2016 starts at Jan 5: a Jan 2 date must fall back to the 2015 segment's last value at index 9
            initSegment(db, cache, KEY, segment2016, daysOfMonth(2016, 1, 5, 12));

            final long index = cache.getLatestValueIndex(FDateBuilder.newDate(2016, 1, 2, 12, 0));
            Assertions.assertThat(index).as("must continue to the previous segment instead of using a future value")
                    .isEqualTo(9L);
        } finally {
            db.close();
        }
    }

    /**
     * One candidate segment costs one inner read-lock acquisition: old two-call path acquires the candidate lock twice.
     */
    @SuppressWarnings("deprecation")
    @Test
    public void oneInnerReadLockAcquisitionPerCandidateSegment() throws Exception {
        final ILockTrace previousTrace = Locks.getDefaultLockTrace();
        final AtomicInteger candidateReadLocks = new AtomicInteger();
        final boolean[] counting = new boolean[1];
        final String[] candidateLockName = new String[1];
        final EnabledLockTrace trace = new EnabledLockTrace() {
            @Override
            public void locked(final String lockName) {
                if (counting[0] && candidateLockName[0] != null && candidateLockName[0].equals(lockName)
                        && isInnerLatestValueLookupCall()) {
                    candidateReadLocks.incrementAndGet();
                }
                super.locked(lockName);
            }
        };
        Locks.setDefaultLockTrace(trace);
        try {
            final IndexedDB db = newIndexedDB("lockCount");
            try {
                final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
                final TimeRange segment2015 = db.segmentOf(KEY, 2015);
                final TimeRange segment2016 = db.segmentOf(KEY, 2016);
                initSegment(db, cache, KEY, segment2015, daysOfMonth(2015, 1, 1, 10));
                initSegment(db, cache, KEY, segment2016, daysOfMonth(2016, 1, 1, 10));
                final SegmentedKey<String> key2016 = new SegmentedKey<>(KEY, segment2016);
                candidateLockName[0] = db.getSegmentedTable().getTableLock(key2016).readLock().getName();
                candidateReadLocks.set(0);
                counting[0] = true;
                final long index = cache.getLatestValueIndex(FDateBuilder.newDate(2016, 1, 6, 12, 0));
                counting[0] = false;
                Assertions.assertThat(index).isEqualTo(15L);
                Assertions.assertThat(candidateReadLocks.get())
                        .as("one candidate segment must resolve its latest index/value with one inner lookup, not once per separate lookup")
                        .isEqualTo(1);
            } finally {
                db.close();
            }
        } finally {
            Locks.setDefaultLockTrace(previousTrace);
        }
    }

    /**
     * Combined lookup performs exactly one result-cache lookup and one cache load per candidate segment, and the cache
     * configuration keeps values weakly referenced so a collected entry is evicted (not kept strongly forever).
     */
    @SuppressWarnings({ "unchecked", "rawtypes" })
    @Test
    public void combinedLookupCountsOneResultLookupAndResultCacheKeepsWeakValues() throws Exception {
        final IndexedDB db = newIndexedDB("resultCacheStats");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final TimeRange segment2016 = db.segmentOf(KEY, 2016);
            initSegment(db, cache, KEY, segment2016, daysOfMonth(2016, 1, 1, 10));
            final SegmentedKey<String> key2016 = new SegmentedKey<>(KEY, segment2016);
            final TimeSeriesLookupStorageCache<SegmentedKey<String>, FDate> cacheInner = db.getSegmentedTable()
                    .getLookupTableCache(key2016);
            cacheInner.clearCaches();
            cacheInner.resetResultCacheCounters();
            final CacheStats before = cacheInner.getResultCacheStats();
            final IndexedValue<FDate> result = cacheInner.getLatestValueIndexAndValue(
                    FDateBuilder.newDate(2016, 1, 6, 12, 0));
            Assertions.assertThat(result.getIndex()).isEqualTo(5L);
            Assertions.assertThat(result.getValue()).isEqualTo(FDateBuilder.newDate(2016, 1, 6));
            final CacheStats after = cacheInner.getResultCacheStats();
            Assertions.assertThat(after.loadCount() - before.loadCount())
                    .as("one candidate result load per combined lookup")
                    .isEqualTo(1L);
            Assertions.assertThat(cacheInner.getResultCacheLoadCount()).isEqualTo(1);
            Assertions.assertThat(cacheInner.getResultCacheLookupCount())
                    .as("two getResultCached invocations would perform a second pinned lookup")
                    .isEqualTo(1);

            final LoadingCache<Object, Object> resultCache = (LoadingCache<Object, Object>) Reflections
                    .getFieldValue(cacheInner, "resultCache");
            Assertions.assertThat(resultCache.asMap()).isNotEmpty();
            final Object innerCache = Reflections.getFieldValue(resultCache, "cache");
            Assertions.assertThat(innerCache).isNotNull();
            final Object nodeFactory = Reflections.getFieldValue(innerCache, "nodeFactory");
            Assertions.assertThat(nodeFactory).isNotNull();
            final Method weakValuesMethod = nodeFactory.getClass().getMethod("weakValues");
            weakValuesMethod.setAccessible(true);
            Assertions.assertThat((Boolean) weakValuesMethod.invoke(nodeFactory))
                    .as("resultCache must be configured with weakValues")
                    .isTrue();
        } finally {
            db.close();
        }
    }

    private static void assertParity(final IndexedDB db, final SegmentedKey<String> segmentedKey, final FDate date) {
        final long expectedIndex = db.getSegmentedTable().getLatestValueIndex(segmentedKey, date);
        final FDate expectedValue = expectedIndex == -1L ? null
                : db.getSegmentedTable().getLatestValue(segmentedKey, expectedIndex);
        final IndexedValue<FDate> actual = db.getSegmentedTable().getLatestValueIndexAndValue(segmentedKey, date);
        Assertions.assertThat(actual.getIndex()).isEqualTo(expectedIndex);
        Assertions.assertThat(actual.getValue()).isEqualTo(expectedValue);
    }

    private static List<FDate> daysOfMonth(final int year, final int month, final int fromDay, final int toDay) {
        final List<FDate> values = new ArrayList<>();
        for (int day = fromDay; day <= toDay; day++) {
            values.add(FDateBuilder.newDate(year, month, day));
        }
        return values;
    }

    private static boolean isInnerLatestValueLookupCall() {
        final StackTraceElement[] stack = Thread.currentThread().getStackTrace();
        for (final StackTraceElement element : stack) {
            if (element.getClassName().endsWith(".ATimeSeriesDB")) {
                final String methodName = element.getMethodName();
                if ("getLatestValueIndexAndValue".equals(methodName) || "getLatestValueIndex".equals(methodName)
                        || "getLatestValue".equals(methodName)) {
                    return true;
                }
            }
        }
        return false;
    }

    private IndexedDB newIndexedDB(final String name) throws Exception {
        final File dbDirectory = new File(baseDirectory, name);
        Files.deleteQuietly(dbDirectory);
        Files.forceMkdir(dbDirectory);
        IndexedDB.prepareBaseDirectory(dbDirectory);
        return new IndexedDB(name);
    }

    private static void initSegment(final IndexedDB db, final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache,
            final String key, final TimeRange segment, final List<FDate> values) {
        Assertions.checkTrue(cache.maybeInitSegmentSync(new SegmentedKey<>(key, segment),
                segmentedKey -> WrapperCloseableIterable.maybeWrap(values)), "the fixture must build segment " + segment);
    }

    @NotThreadSafe
    private static final class IndexedDB extends ASegmentedTimeSeriesDB<String, FDate> {

        private static File staticBaseDirectory;
        private final AHistoricalCache<TimeRange> segmentFinderCache;
        private final FDate firstBound = FDateBuilder.newDate(2015, 1, 1);
        private final FDate lastBound = FDateBuilder.newDate(2018, 12, 31);

        private IndexedDB(final String name) {
            super(name);
            this.segmentFinderCache = PeriodicalSegmentFinder.newCache(new Duration(1, FTimeUnit.YEARS), false);
        }

        private static void prepareBaseDirectory(final File baseDirectory) {
            staticBaseDirectory = baseDirectory;
        }

        private TimeRange segmentOf(final String key, final int year) {
            return getSegmentFinder(key).getCacheQuery().getValue(FDateBuilder.newDate(year, 1, 1));
        }

        @Override
        protected int newBatchFlushInterval() {
            return 100;
        }

        @Override
        protected String getElementsName() {
            return "IndexedDB";
        }

        @Override
        protected ICloseableIterable<? extends FDate> downloadSegmentElements(final SegmentedKey<String> segmentedKey) {
            return EmptyCloseableIterable.getInstance();
        }

        @Override
        public ISegmentFinder getSegmentFinder(final String key) {
            return new HistoricalCacheSegmentFinder(segmentFinderCache, null);
        }

        @Override
        protected ISerde<FDate> newValueSerde() {
            return FDateSerde.GET;
        }

        @Override
        protected Integer newValueFixedLength() {
            return FDateSerde.FIXED_LENGTH;
        }

        @Override
        public String innerHashKeyToString(final String key) {
            return key;
        }

        @Override
        public ITimeSeriesBaseDirectory getBaseDirectory() {
            return new TimeSeriesBaseDirectory(staticBaseDirectory);
        }

        @Override
        public FDate extractStartTime(final FDate value) {
            return value;
        }

        @Override
        public FDate extractEndTime(final FDate value) {
            return value;
        }

        @Override
        public FDate getFirstAvailableHistoricalSegmentFrom(final String key) {
            return getSegmentFinder(key).getCacheQuery().getValue(firstBound).getFrom();
        }

        @Override
        public FDate getLastAvailableHistoricalSegmentTo(final String key, final FDate updateTo) {
            return getSegmentFinder(key).getCacheQuery().getValue(lastBound).getTo();
        }

        @Override
        public void close() {
            super.close();
            Files.deleteQuietly(staticBaseDirectory);
        }

    }

}
