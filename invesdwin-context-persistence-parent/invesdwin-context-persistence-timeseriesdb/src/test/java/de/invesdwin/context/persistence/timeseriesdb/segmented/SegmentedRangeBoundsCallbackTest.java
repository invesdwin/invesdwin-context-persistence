package de.invesdwin.context.persistence.timeseriesdb.segmented;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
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
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.collections.loadingcache.historical.AHistoricalCache;
import de.invesdwin.util.concurrent.lock.disabled.DisabledLock;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FTimeUnit;
import de.invesdwin.util.time.duration.Duration;
import de.invesdwin.util.time.range.TimeRange;

/**
 * Range walks resolve the availability bounds once and pass them into segment initialization and validation. A range
 * spanning a complete segment and an uninitialized segment must therefore invoke each bound getter once per outer query,
 * including when the uninitialized segment's own completion read runs. A segment beyond the captured bounds is still
 * refused without asking its source.
 */
@NotThreadSafe
public class SegmentedRangeBoundsCallbackTest extends ATest {

    private static final String KEY = "k";

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY, SegmentedRangeBoundsCallbackTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    @Test
    public void forwardRangeWithCompleteAndUninitializedSegmentsCallsEachBoundOnce() throws Exception {
        final RangeDB db = newRangeDB("forward");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final TimeRange segment2015 = db.segmentOf(KEY, 2015);
            initSegment(cache, KEY, segment2015, days(2015, 1, 2, 3));
            db.resetBoundCallbackCounts();
            try (ICloseableIterator<FDate> it = cache.readRangeValues(FDateBuilder.newDate(2015, 1, 1),
                    FDateBuilder.newDate(2016, 12, 31), DisabledLock.INSTANCE, null).iterator()) {
                final List<FDate> values = new ArrayList<>();
                while (it.hasNext()) {
                    values.add(it.next());
                }
                Assertions.assertThat(values).as("both segments must contribute rows").hasSize(3);
            }
            Assertions.assertThat(db.firstBoundCallbacks.get())
                    .as("one availability start callback for the outer forward range").isEqualTo(1);
            Assertions.assertThat(db.lastBoundCallbacks.get())
                    .as("one availability end callback for the outer forward range" ).isEqualTo(1);
        } finally {
            db.close();
        }
    }

    @Test
    public void reverseRangeWithCompleteAndUninitializedSegmentsCallsEachBoundOnce() throws Exception {
        final RangeDB db = newRangeDB("reverse");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final TimeRange segment2015 = db.segmentOf(KEY, 2015);
            initSegment(cache, KEY, segment2015, days(2015, 1, 2, 3));
            db.resetBoundCallbackCounts();
            try (ICloseableIterator<FDate> it = cache.readRangeValuesReverse(FDateBuilder.newDate(2016, 12, 31),
                    FDateBuilder.newDate(2015, 1, 1), DisabledLock.INSTANCE, null).iterator()) {
                final List<FDate> values = new ArrayList<>();
                while (it.hasNext()) {
                    values.add(it.next());
                }
                Assertions.assertThat(values).as("both segments must contribute rows").hasSize(3);
            }
            Assertions.assertThat(db.firstBoundCallbacks.get())
                    .as("one availability start callback for the outer reverse range").isEqualTo(1);
            Assertions.assertThat(db.lastBoundCallbacks.get())
                    .as("one availability end callback for the outer reverse range").isEqualTo(1);
        } finally {
            db.close();
        }
    }

    /**
     * A segment whose end lies past the captured lastAvailableSegmentTo is refused by the captured validation without
     * touching the boundary getters or the source.
     */
    @Test
    public void segmentOutsideCapturedRangeIsRefusedWithoutCallbacksOrSource() throws Exception {
        final RangeDB db = newRangeDB("outside");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final TimeRange segment2015 = db.segmentOf(KEY, 2015);
            final TimeRange segment2016 = db.segmentOf(KEY, 2016);
            final TimeRange segment2017 = db.segmentOf(KEY, 2017);
            final AtomicInteger sourceAsked = new AtomicInteger();
            db.resetBoundCallbackCounts();
            final boolean initialized = cache.maybeInitSegmentSync(new SegmentedKey<>(KEY, segment2017),
                    segmentedKey -> {
                        sourceAsked.incrementAndGet();
                        return WrapperCloseableIterable.maybeWrap(
                                days(2017, 1, 2, 2));
                    }, segment2015.getFrom(), segment2016.getTo());
            Assertions.checkFalse(initialized, "a segment past the captured end must be refused");
            Assertions.assertThat(sourceAsked.get()).as("a refused segment must not ask its source").isZero();
            Assertions.assertThat(db.firstBoundCallbacks.get()).as("captured bounds must avoid the start callback")
                    .isZero();
            Assertions.assertThat(db.lastBoundCallbacks.get()).as("captured bounds must avoid the end callback")
                    .isZero();
        } finally {
            db.close();
        }
    }

    private RangeDB newRangeDB(final String name) throws Exception {
        final File dbDirectory = new File(baseDirectory, name);
        Files.deleteQuietly(dbDirectory);
        Files.forceMkdir(dbDirectory);
        RangeDB.prepareBaseDirectory(dbDirectory);
        return new RangeDB(name);
    }

    private static void initSegment(final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache, final String key,
            final TimeRange segment, final List<FDate> values) {
        Assertions.checkTrue(cache.maybeInitSegmentSync(new SegmentedKey<>(key, segment),
                segmentedKey -> WrapperCloseableIterable.maybeWrap(values)), "the fixture must build segment " + segment);
    }

    private static List<FDate> days(final int year, final int month, final int fromDay, final int toDay) {
        final List<FDate> values = new ArrayList<>();
        for (int day = fromDay; day <= toDay; day++) {
            values.add(FDateBuilder.newDate(year, month, day));
        }
        return values;
    }

    private static List<FDate> days(final int year, final int month, final int day) {
        final List<FDate> values = new ArrayList<>();
        values.add(FDateBuilder.newDate(year, month, day));
        return values;
    }

    @NotThreadSafe
    private static final class RangeDB extends ASegmentedTimeSeriesDB<String, FDate> {

        private static File staticBaseDirectory;
        private final AHistoricalCache<TimeRange> segmentFinderCache;
        private final FDate firstBound = FDateBuilder.newDate(2015, 1, 1);
        private final FDate lastBound = FDateBuilder.newDate(2017, 12, 31);
        private final AtomicInteger firstBoundCallbacks = new AtomicInteger();
        private final AtomicInteger lastBoundCallbacks = new AtomicInteger();

        private RangeDB(final String name) {
            super(name);
            this.segmentFinderCache = PeriodicalSegmentFinder.newCache(new Duration(1, FTimeUnit.YEARS), false);
        }

        private static void prepareBaseDirectory(final File baseDirectory) {
            staticBaseDirectory = baseDirectory;
        }

        private void resetBoundCallbackCounts() {
            firstBoundCallbacks.set(0);
            lastBoundCallbacks.set(0);
        }

        private TimeRange segmentOf(final String key, final int year) {
            return getSegmentFinder(key).getCacheQuery().getValue(FDateBuilder.newDate(year, 1, 1));
        }

        @Override
        protected int newBatchFlushInterval() {
            return 2;
        }

        @Override
        protected String getElementsName() {
            return "RangeDB";
        }

        @Override
        protected ICloseableIterable<? extends FDate> downloadSegmentElements(final SegmentedKey<String> segmentedKey) {
            //one value at the segment start lets an uninitialized segment complete during the range walk
            return WrapperCloseableIterable.maybeWrap(days(segmentedKey.getSegment().getFrom().getYear(),
                    segmentedKey.getSegment().getFrom().getMonth(), segmentedKey.getSegment().getFrom().getDay()));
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
            firstBoundCallbacks.incrementAndGet();
            return getSegmentFinder(key).getCacheQuery().getValue(firstBound).getFrom();
        }

        @Override
        public FDate getLastAvailableHistoricalSegmentTo(final String key, final FDate updateTo) {
            lastBoundCallbacks.incrementAndGet();
            return getSegmentFinder(key).getCacheQuery().getValue(lastBound).getTo();
        }

        @Override
        public void close() {
            super.close();
            Files.deleteQuietly(staticBaseDirectory);
        }
    }

}
