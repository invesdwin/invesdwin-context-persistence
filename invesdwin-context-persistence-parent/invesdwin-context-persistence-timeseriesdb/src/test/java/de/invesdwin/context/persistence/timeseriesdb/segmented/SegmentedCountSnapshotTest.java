package de.invesdwin.context.persistence.timeseriesdb.segmented;

import java.io.File;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.data.ITimeSeriesDirectoryHashKeyVersionData;
import de.invesdwin.context.persistence.timeseriesdb.segmented.finder.HistoricalCacheSegmentFinder;
import de.invesdwin.context.persistence.timeseriesdb.segmented.finder.ISegmentFinder;
import de.invesdwin.context.persistence.timeseriesdb.segmented.status.ITimeSeriesSegmentStatusTable;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.EmptyCloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.collections.loadingcache.historical.AHistoricalCache;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.reflection.Reflections;
import de.invesdwin.util.lang.string.Charsets;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FTimeUnit;
import de.invesdwin.util.time.date.millis.FDateMillis;
import de.invesdwin.util.time.duration.Duration;
import de.invesdwin.util.time.range.TimeRange;

/**
 * The cumulative segment-count snapshot backs size(), prefix counts and latest-index resolution without rescanning status
 * rows or instantiating lookup caches per call. The reset-generation token invalidates it on segment completion,
 * deletion/reset and concurrent completion/delete so no stale count, prefix or index survives.
 */
@NotThreadSafe
public class SegmentedCountSnapshotTest extends ATest {

    private static final String KEY = "k";

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY,
                SegmentedCountSnapshotTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    /**
     * Completion of a segment clears the cached snapshot: size, prefix count and latest index move to the new totals.
     */
    @Test
    public void segmentCompletionInvalidatesSnapshotSizePrefixAndLatestIndex() throws Exception {
        final SnapshotDB db = newSnapshotDB("completion");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final TimeRange segment2015 = db.segmentOf(KEY, 2015);
            final TimeRange segment2016 = db.segmentOf(KEY, 2016);
            final TimeRange segment2017 = db.segmentOf(KEY, 2017);
            initSegment(cache, KEY, segment2015, values(2015, 2, 3));
            Assertions.assertThat(cache.size()).as("only the first segment is complete").isEqualTo(2L);
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2016)))
                    .as("prefix before the uninitialized second segment").isEqualTo(2L);
            Assertions.assertThat(cache.getLatestValueIndex(FDateBuilder.newDate(2015, 1, 3)))
                    .as("latest index resolves against the snapshot built above").isEqualTo(1L);

            initSegment(cache, KEY, segment2016, values(2016, 2, 4));
            Assertions.assertThat(cache.size()).as("completion of segment 2016 adds its three rows").isEqualTo(5L);
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2017)))
                    .as("prefix before segment 2017 includes both complete segments").isEqualTo(5L);
            Assertions.assertThat(cache.getLatestValueIndex(FDateBuilder.newDate(2016, 1, 4)))
                    .as("latest index at the last 2016 row is the combined last index").isEqualTo(4L);
            Assertions.assertThat(cache.getLatestValue(FDateBuilder.newDate(2016, 1, 4)))
                    .as("latest value resolves through the rebuilt index snapshot")
                    .isEqualTo(FDateBuilder.newDate(2016, 1, 4));
            Assertions.assertThat(cache.getLatestValue(2L)).as("index 2 is the first value of segment 2016")
                    .isEqualTo(FDateBuilder.newDate(2016, 1, 2));
            Assertions.assertThat(cache.getLatestValue(4L)).as("index 4 is the last value of segment 2016")
                    .isEqualTo(FDateBuilder.newDate(2016, 1, 4));
        } finally {
            db.close();
        }
    }

    /**
     * deleteAll/deletion clears the snapshot and every lookup cache, so size is zero and a prefix becomes the -1 no-bounds
     * sentinel; rebuilding the segment invalidates again and restores the counts.
     */
    @Test
    public void deletionAndResetInvalidateSnapshotAndRebuildRestoresIt() throws Exception {
        final SnapshotDB db = newSnapshotDB("deletion");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final TimeRange segment2015 = db.segmentOf(KEY, 2015);
            final TimeRange segment2016 = db.segmentOf(KEY, 2016);
            final TimeRange segment2017 = db.segmentOf(KEY, 2017);
            initSegment(cache, KEY, segment2015, values(2015, 2, 3));
            initSegment(cache, KEY, segment2016, values(2016, 2, 4));
            Assertions.assertThat(cache.size()).isEqualTo(5L);
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2017)))
                    .isEqualTo(5L);
            Assertions.assertThat(cache.getLatestValueIndex(FDateBuilder.newDate(2016, 1, 4))).isEqualTo(4L);

            cache.deleteAll();
            Assertions.assertThat(cache.size()).as("deleted segments leave no rows in the snapshot").isZero();
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2016)))
                    .as("a deleted prefix segment voids the prefix sentinel").isEqualTo(-1L);

            initSegment(cache, KEY, segment2015, values(2015, 2, 3));
            Assertions.assertThat(cache.size()).as("re-initialized segment is counted again").isEqualTo(2L);
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2016)))
                    .as("rebuilt prefix sees only the complete re-initialized segment").isEqualTo(2L);
        } finally {
            db.close();
        }
    }

    /**
     * Concurrent completion and deletion while readers repeatedly query size, prefix and latest index never observes a
     * partial count; the epoch token discards any snapshot built across the transition and the final reads are exact.
     */
    @Test
    public void concurrentCompletionAndDeletionNeverServePartialSnapshotCounts() throws Exception {
        final SnapshotDB db = newSnapshotDB("concurrent");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final TimeRange segment2015 = db.segmentOf(KEY, 2015);
            final TimeRange segment2016 = db.segmentOf(KEY, 2016);
            final TimeRange segment2017 = db.segmentOf(KEY, 2017);
            initSegment(cache, KEY, segment2015, values(2015, 2, 3));
            Assertions.assertThat(cache.size()).isEqualTo(2L);
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2016)))
                    .isEqualTo(2L);
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2017)))
                    .as("the uninitialized 2016 segment voids the prefix before 2017").isEqualTo(-1L);

            final Thread completing = new Thread(() -> {
                try {
                    initSegment(cache, KEY, segment2016, values(2016, 2, 4));
                } catch (final Exception e) {
                    throw new RuntimeException(e);
                }
            });
            completing.start();
            final long deadline = FDateMillis.nowMillis() + 20000L;
            while (completing.isAlive() && FDateMillis.nowMillis() < deadline) {
                final long currentSize = cache.size();
                Assertions.checkTrue(currentSize == 2L || currentSize == 5L,
                        "a concurrent completion may only publish the old or complete new count: " + currentSize);
                final long prefix = cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2017));
                Assertions.checkTrue(prefix == -1L || prefix == 5L,
                        "prefix must be the old gap sentinel or complete new count, never partial: " + prefix);
            }
            completing.join();
            Assertions.assertThat(cache.size()).as("final size after concurrent completion").isEqualTo(5L);
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2017)))
                    .isEqualTo(5L);
            Assertions.assertThat(cache.getLatestValueIndex(FDateBuilder.newDate(2016, 1, 4))).isEqualTo(4L);

            final Thread deleting = new Thread(cache::deleteAll);
            deleting.start();
            while (deleting.isAlive() && FDateMillis.nowMillis() < deadline) {
                final long currentSize = cache.size();
                Assertions.checkTrue(currentSize == 5L || currentSize == 0L,
                        "a concurrent delete may only publish the full count or zero: " + currentSize);
            }
            deleting.join();
            Assertions.assertThat(cache.size()).as("final size after concurrent delete").isZero();
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2016)))
                    .isEqualTo(-1L);
        } finally {
            db.close();
        }
    }

    /**
     * External status-file deletion and completion change the rows without moving the local reset epoch; the status
     * revision token must rebuild size, prefix and latest-index lookups instead of serving the stale snapshot.
     */
    @Test
    public void externalStatusDeleteAndCompletionRebuildSnapshotWithoutResetEpoch() throws Exception {
        final SnapshotDB db = newSnapshotDB("externalStatus");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final TimeRange segment2015 = db.segmentOf(KEY, 2015);
            final TimeRange segment2016 = db.segmentOf(KEY, 2016);
            final TimeRange segment2017 = db.segmentOf(KEY, 2017);
            initSegment(cache, KEY, segment2015, values(2015, 2, 3));
            initSegment(cache, KEY, segment2016, values(2016, 2, 4));
            Assertions.assertThat(cache.size()).isEqualTo(5L);
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2017)))
                    .isEqualTo(5L);
            Assertions.assertThat(cache.getLatestValueIndex(FDateBuilder.newDate(2016, 1, 4))).isEqualTo(4L);

            final File statusDirectory = segmentStatusDirectory(cache);
            final File status2016 = statusFile(statusDirectory, segment2016);
            Assertions.assertThat(status2016).exists();
            Files.deleteQuietly(status2016);
            FTimeUnit.MILLISECONDS.sleep(15);

            Assertions.assertThat(cache.size())
                    .as("external status deletion must invalidate the cached segment-count snapshot")
                    .isEqualTo(2L);
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2016))).isEqualTo(2L);

            Files.writeStringToFile(status2016, SegmentStatus.COMPLETE.name(), Charsets.defaultCharset());
            FTimeUnit.MILLISECONDS.sleep(15);
            Assertions.assertThat(cache.size())
                    .as("externally completed segment must be counted by a rebuilt snapshot")
                    .isEqualTo(5L);
            Assertions.assertThat(cache.getPrecedingValueCount(new SegmentedKey<>(KEY, segment2017)))
                    .isEqualTo(5L);
            Assertions.assertThat(cache.getLatestValueIndex(FDateBuilder.newDate(2016, 1, 4)))
                    .as("latest index must see the externally completed segment")
                    .isEqualTo(4L);
            Assertions.assertThat(cache.getLatestValue(FDateBuilder.newDate(2016, 1, 4)))
                    .isEqualTo(FDateBuilder.newDate(2016, 1, 4));
            Assertions.assertThat(cache.getLatestValue(2L)).isEqualTo(FDateBuilder.newDate(2016, 1, 2));
        } finally {
            db.close();
        }
    }

    /**
     * Replacing the status revision delegate skips to a strictly larger token than the previous delegate's counter, so
     * a fresh delegate starting at zero cannot reuse the token the cached snapshot still carries.
     */
    @Test
    public void refreshedRevisionStaysMonotonicAcrossDelegateReplacement() throws Exception {
        final SnapshotDB db = newSnapshotDB("statusRevisionMonotonic");
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache = db.getSegmentedLookupTableCache(KEY);
            final ITimeSeriesSegmentStatusTable statusTable = cache.getSegmentStatusTable();
            final long beforeReplacement = statusTable.getRevision();
            final long oldDelegateRevision = 100L;
            Reflections.setFieldValue(statusTable, "revisionDelegate", revisionStub(oldDelegateRevision));
            final long replacementRevision = beforeReplacement + oldDelegateRevision + 1L;
            Assertions.assertThat(statusTable.getRevision())
                    .as("replacement delegate revision time must add one above the previous delegate counter")
                    .isEqualTo(replacementRevision);
            Assertions.assertThat(statusTable.getRevision())
                    .as("a stable delegate keeps the accumulated revision unchanged")
                    .isEqualTo(replacementRevision);
        } finally {
            db.close();
        }
    }

    /**
     * Only the previous delegate's revision counter participates in the replacement-offset cell.
     */
    private static ITimeSeriesSegmentStatusTable revisionStub(final long revision) {
        final InvocationHandler handler = (proxy, method, args) -> {
            if ("getRevision".equals(method.getName())) {
                return revision;
            }
            throw new UnsupportedOperationException(method.getName());
        };
        return (ITimeSeriesSegmentStatusTable) Proxy.newProxyInstance(
                ITimeSeriesSegmentStatusTable.class.getClassLoader(),
                new Class<?>[] { ITimeSeriesSegmentStatusTable.class }, handler);
    }

    private static File segmentStatusDirectory(final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache) {
        final ITimeSeriesDirectoryHashKeyVersionData statusData = (ITimeSeriesDirectoryHashKeyVersionData) Reflections
                .getFieldValue(cache.getSegmentStatusTable(), "directoryHashKeyVersionSegmentStatus");
        return statusData.getDirectoryHashKeyVersionDataShared();
    }

    private static File statusFile(final File directory, final TimeRange segment) {
        final String fileName = segment.getFrom().toString(FDate.FORMAT_NUMBER_DATE_TIME_PS) + "_"
                + segment.getTo().toString(FDate.FORMAT_NUMBER_DATE_TIME_PS) + ".status";
        return new File(directory, fileName);
    }

    private SnapshotDB newSnapshotDB(final String name) throws Exception {
        final File dbDirectory = new File(baseDirectory, name);
        Files.deleteQuietly(dbDirectory);
        Files.forceMkdir(dbDirectory);
        SnapshotDB.prepareBaseDirectory(dbDirectory);
        return new SnapshotDB(name);
    }

    private static void initSegment(final ASegmentedTimeSeriesLookupStorageCache<String, FDate> cache, final String key,
            final TimeRange segment, final List<FDate> values) {
        Assertions.checkTrue(cache.maybeInitSegmentSync(new SegmentedKey<>(key, segment),
                segmentedKey -> WrapperCloseableIterable.maybeWrap(values)), "the fixture must build segment " + segment);
    }

    private static List<FDate> values(final int year, final int fromDay, final int toDay) {
        final List<FDate> values = new ArrayList<>();
        for (int day = fromDay; day <= toDay; day++) {
            values.add(FDateBuilder.newDate(year, 1, day));
        }
        return values;
    }

    @NotThreadSafe
    private static final class SnapshotDB extends ASegmentedTimeSeriesDB<String, FDate> {

        private static File staticBaseDirectory;
        private final AHistoricalCache<TimeRange> segmentFinderCache;
        private final FDate firstBound = FDateBuilder.newDate(2015, 1, 1);
        private final FDate lastBound = FDateBuilder.newDate(2017, 12, 31);

        private SnapshotDB(final String name) {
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
            return 2;
        }

        @Override
        protected String getElementsName() {
            return "SnapshotDB";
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
