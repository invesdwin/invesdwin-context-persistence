package de.invesdwin.context.persistence.timeseriesdb.segmented;

import java.util.concurrent.atomic.AtomicInteger;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.segmented.finder.HistoricalCacheSegmentFinder;
import de.invesdwin.context.persistence.timeseriesdb.segmented.finder.ISegmentFinder;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.EmptyCloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.loadingcache.historical.AHistoricalCache;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FTimeUnit;
import de.invesdwin.util.time.duration.Duration;
import de.invesdwin.util.time.range.TimeRange;

/**
 * Pins the law this lane changed in {@code ASegmentedTimeSeriesLookupStorageCache.newPrecedingValueCount}: the
 * positional-index pre-warm may READ the status of a prefix segment and must never INITIALISE one.
 * <p>
 * The loop used to call {@code maybeInitSegment} for every earlier segment so the index would not shift under a
 * parallel query. That download runs on the one-thread {@code LOAD_INDEX} pool while the probing thread is typically
 * inside a live-cache update round holding that cache's write lock, so an eager prefix becomes a multi-minute wait for
 * every other requester. Measured on the feed box 2026-12-13 00:42 (jstack-cold-396901-1.txt): the pool thread owned
 * the store per-segment write lock {@code 0x00000002177d1a00} while {@code main} was {@code parking to wait for} that
 * same lock from {@code getSegmentStatusWithReadLock} via {@code maybeInitSegmentSync}, itself already holding two
 * other segment locks and the live-cache update lock; for a DAILY-or-larger bar config the derived finder's cache
 * interval is one year, so the loop can walk on the order of 365 segments for a single key.
 * <p>
 * The two cells are the pair that makes the change provable: a gap must VOID the build as a wait without downloading
 * anything (so the probe's {@code lookupByIndexAvailable} flag stays false and readers keep using the value walk), and
 * a complete prefix must still produce exactly the count it produced before.
 */
@NotThreadSafe
public class SegmentedIndexPrewarmNeverInitialisesTest extends ATest {

    @Test
    public void anIncompletePrefixvoidsTheBuildWithoutDownloadingOrThrowing() throws Exception {
        final PrewarmDB db = new PrewarmDB("prewarmGap");
        try {
            final String key = "k";
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db
                    .getSegmentedLookupTableCache(key);
            initSegment(db, cache, key, 2015, 8);
            initSegment(db, cache, key, 2019, 6);
            Assertions.assertThat(db.sourcesAsked.get()).as("two segments built by the fixture").isEqualTo(2);

            final TimeRange target = db.segmentOf(key, 2019, 6);
            //the sentinel contract: a prefix gap is reported as "no count", not as an exception (other callers of
            //this method - deleteAll, the size paths - must keep working) and not as a number
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(key, target)))
                    .as("a prefix gap voids the count").isEqualTo(-1L);
            Assertions.assertThat(db.sourcesAsked.get())
                    .as("the missing prefix segment must not have been initialised by the index loader").isEqualTo(2);
        } finally {
            db.close();
        }
    }

    @Test
    public void anIncompletePrefixneverFlipsTheIndexAvailableFlag() throws Exception {
        //the probe used to set lookupByIndexAvailable = true whatever the count was; with a voided build it must stay
        //false, because the only safe read path for a gapped prefix is the value walk
        final PrewarmDB db = new PrewarmDB("prewarmFlag");
        try {
            final String key = "k";
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db
                    .getSegmentedLookupTableCache(key);
            initSegment(db, cache, key, 2015, 8);
            initSegment(db, cache, key, 2019, 6);
            Assertions.checkTrue(!cache.isLookupByIndexAvailable(), "first probe: submits and answers false");
            //let the submitted build finish (it returns at once now - no prefix download), then read the flag again
            //inside the retry throttle, so this call cannot be a fresh submit that masks a stale flag
            Thread.sleep(1000L);
            Assertions.checkTrue(!cache.isLookupByIndexAvailable(),
                    "a voided build must leave the index unavailable; sourcesAsked="
                            + Integer.valueOf(db.sourcesAsked.get()));
            Assertions.assertThat(db.sourcesAsked.get()).as("still nothing downloaded by the loader").isEqualTo(2);
        } finally {
            db.close();
        }
    }

    @Test
    public void aPrefixGapNeverYieldsAPoisonedLatestValueIndex() throws Exception {
        //the guard in latestValueIndexLookup() exists so that the -1L sentinel is never ADDED to a position. The
        //assertion is about the failure mode, not about a correct answer: a gapped prefix must go down the
        //documented not-found path, not produce a plausible off-by-one index
        final PrewarmDB db = new PrewarmDB("prewarmLookupPoison");
        try {
            final String key = "k";
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db
                    .getSegmentedLookupTableCache(key);
            initSegment(db, cache, key, 2015, 8);
            initSegment(db, cache, key, 2019, 6);
            final TimeRange target = db.segmentOf(key, 2019, 6);
            final long idx = cache.getLatestValueIndex(target.getTo().addDays(30));
            Assertions.checkTrue(idx == -1L || idx == 0L,
                    "a prefix gap must fall back to the not-found path, not to a plausible index: "
                            + Long.valueOf(idx));
        } finally {
            db.close();
        }
    }

    @Test
    public void aCompletePrefixStillCountsAsBefore() throws Exception {
        final PrewarmDB db = new PrewarmDB("prewarmComplete");
        try {
            final String key = "k";
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db
                    .getSegmentedLookupTableCache(key);
            initSegment(db, cache, key, 2015, 8);
            initSegment(db, cache, key, 2017, 8);
            initSegment(db, cache, key, 2019, 6);
            final TimeRange target = db.segmentOf(key, 2019, 6);
            final long preceding = cache.getPrecedingValueCount(new SegmentedKey<>(key, target));
            //the expectation is the store's own range count, not arithmetic on the fixture: an index count that
            //disagrees with what the segments hold is the failure this cell is here for
            final long expected = db.size(key, db.firstAvailable(key), target.getFrom().addMilliseconds(-1));
            Assertions.checkTrue(expected > 0L, "the fixture holds nothing before the target segment: "
                    + Long.valueOf(expected));
            Assertions.assertThat(preceding)
                    .as("complete prefix: the index count must equal the store's range count").isEqualTo(expected);
        } finally {
            db.close();
        }
    }

    private static void initSegment(final PrewarmDB db,
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache, final String key, final int year,
            final int values) {
        final TimeRange segment = db.segmentOf(key, year, 6);
        Assertions.checkTrue(
                segment != null, "the fixture's segment finder has no segment for " + Integer.valueOf(year));
        final boolean initialised = cache.maybeInitSegmentSync(new SegmentedKey<>(key, segment),
                segmentedKey -> db.newSource(segment, values));
        Assertions.checkTrue(initialised, "the fixture must actually build segment [" + segment + "]");
    }

    /**
     * A segmented store whose sources are served from memory, counting how often a source is asked at all - the
     * counter is what proves the loader did not download the gap, rather than merely not logging it.
     */
    @NotThreadSafe
    private static final class PrewarmDB extends ASegmentedTimeSeriesDB<String, FDate> {

        private final AHistoricalCache<TimeRange> segmentFinderCache;
        private final AtomicInteger sourcesAsked = new AtomicInteger();
        private final FDate firstBound = FDateBuilder.newDate(2015, 1, 1);
        private final FDate lastBound = FDateBuilder.newDate(2020, 12, 31);

        private PrewarmDB(final String name) {
            super(name);
            this.segmentFinderCache = PeriodicalSegmentFinder.newCache(new Duration(2, FTimeUnit.YEARS), false);
        }

        @Override
        protected int newBatchFlushInterval() {
            return 100;
        }

        private FDate firstAvailable(final String key) {
            return getFirstAvailableHistoricalSegmentFrom(key);
        }

        private TimeRange segmentOf(final String key, final int year, final int month) {
            return getSegmentFinder(key).getCacheQuery().getValue(FDateBuilder.newDate(year, month, 1));
        }

        private ICloseableIterable<FDate> newSource(final TimeRange segment, final int values) {
            sourcesAsked.incrementAndGet();
            return new ICloseableIterable<FDate>() {

                @Override
                public ICloseableIterator<FDate> iterator() {
                    return new ICloseableIterator<FDate>() {

                        private int index;

                        @Override
                        public boolean hasNext() {
                            return this.index < values;
                        }

                        @Override
                        public FDate next() {
                            return segment.getFrom().addDays(this.index++);
                        }

                        @Override
                        public void close() {
                            //nothing to release
                        }

                    };
                }

            };
        }

        @Override
        protected String getElementsName() {
            return "PrewarmDB";
        }

        @Override
        protected ICloseableIterable<? extends FDate> downloadSegmentElements(final SegmentedKey<String> key) {
            //never reachable from the path under test: if the index loader downloads, it does so through
            //maybeInitSegment with a source, and the ask counter above is what notices
            return EmptyCloseableIterable.getInstance();
        }

        @Override
        public ISegmentFinder getSegmentFinder(final String key) {
            return new HistoricalCacheSegmentFinder(this.segmentFinderCache, null);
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
            return new TimeSeriesBaseDirectory(ContextProperties.TEMP_DIRECTORY);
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
            return getSegmentFinder(key).getCacheQuery().getValue(this.firstBound).getFrom();
        }

        @Override
        public FDate getLastAvailableHistoricalSegmentTo(final String key, final FDate updateTo) {
            return getSegmentFinder(key).getCacheQuery().getValue(this.lastBound).getTo();
        }

    }

}
