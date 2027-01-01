package de.invesdwin.context.persistence.timeseriesdb.segmented.live;

import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupMode;
import de.invesdwin.context.persistence.timeseriesdb.segmented.ASegmentedTimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.segmented.PeriodicalSegmentFinder;
import de.invesdwin.context.persistence.timeseriesdb.segmented.live.ALiveSegmentedTimeSeriesDBWithCacheTest.TestLiveSegmentedTimeSeriesDB;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.loadingcache.ILoadingCache;
import de.invesdwin.util.collections.loadingcache.historical.AHistoricalCache;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FTimeUnit;
import de.invesdwin.util.time.duration.Duration;
import de.invesdwin.util.time.range.TimeRange;

/**
 * Live previous-value routing keeps the selected lookup mode: Value and ValueUntilIndexAvailable-with-index-unavailable
 * read through the value route (and never initialize the historical index), while Index falls back to the historical
 * index route. The duplicate-timestamp-safe mixed range scan is shared by both routes without delegating Value to the
 * index method.
 */
@NotThreadSafe
public class LiveSegmentedPreviousLookupModeRoutingTest extends ATest {

    private static final String KEY = "KEY";
    private static final ThreadLocal<TimeSeriesLookupMode> LOOKUP_MODE_OVERRIDE = new ThreadLocal<>();

    @Test
    public void valueModeMixedRangeReadsValueRouteAndSkipsDuplicateTimestamp() throws Exception {
        final Fixture fixture = newFixture("LivePrevValueRoute", TimeSeriesLookupMode.Value);
        SpyLiveCache spy = null;
        try {
            spy = fixture.newSpyCache();
            feed(spy, fixture.liveEntities);
            final FDate previous = spy.getPreviousValue(fixture.duplicateLiveTimestamp, 1);
            Assertions.assertThat(previous).as("Value route must return the value before the duplicate timestamp")
                    .isEqualTo(fixture.liveBeforeDuplicate);
            Assertions.assertThat(spy.valueRouteCalls).as("Value mode must read through the value route").isEqualTo(1);
            Assertions.assertThat(spy.indexRouteCalls).as("Value mode must never call the index route").isZero();
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> lookup = lookupCacheOf(spy);
            assertIndexStateUntouched(lookup, "Value mode mixed scan");
        } finally {
            closeSpy(spy);
            fixture.closeDb();
        }
    }

    @Test
    public void valueUntilIndexUnavailableKeepsValueRouteInMixedAndHistoricalFallback() throws Exception {
        final Fixture fixture = newFixture("LivePrevUnavailableRoute", TimeSeriesLookupMode.ValueUntilIndexAvailable);
        SpyLiveCache mixedSpy = null;
        SpyLiveCache historicalSpy = null;
        try {
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> lookup = fixture.lookupCache();
            mockAsyncIndexUnavailable(lookup);
            mixedSpy = fixture.newSpyCache();
            feed(mixedSpy, fixture.liveEntities);
            final FDate mixedPrevious = mixedSpy.getPreviousValue(fixture.duplicateLiveTimestamp, 1);
            Assertions.assertThat(mixedPrevious)
                    .as("mixed range must keep duplicate-safe value lookup when the index is unavailable")
                    .isEqualTo(fixture.liveBeforeDuplicate);
            Assertions.assertThat(mixedSpy.valueRouteCalls).isEqualTo(1);
            Assertions.assertThat(mixedSpy.indexRouteCalls).isZero();
            assertIndexStateUntouched(lookup, "ValueUntilIndexAvailable mixed scan");

            historicalSpy = fixture.newSpyCache();
            final FDate historicalPrevious = historicalSpy.getPreviousValue(fixture.duplicateHistoricalTimestamp, 1);
            Assertions.assertThat(historicalPrevious)
                    .as("historical fallback must honor ValueUntilIndexAvailable-with-index-unavailable")
                    .isEqualTo(fixture.historicalBeforeDuplicate);
            Assertions.assertThat(historicalSpy.valueRouteCalls).isEqualTo(1);
            Assertions.assertThat(historicalSpy.indexRouteCalls).isZero();
            assertIndexStateUntouched(lookup, "ValueUntilIndexAvailable historical fallback");
        } finally {
            closeSpy(mixedSpy);
            closeSpy(historicalSpy);
            fixture.closeDb();
        }
    }

    @Test
    public void indexModeHistoricalFallbackInitializesAndUsesItsIndexRoute() throws Exception {
        final Fixture fixture = newFixture("LivePrevIndexRoute", TimeSeriesLookupMode.Index);
        SpyLiveCache historicalSpy = null;
        try {
            historicalSpy = fixture.newSpyCache();
            final FDate previous = historicalSpy.getPreviousValue(fixture.duplicateHistoricalTimestamp, 1);
            Assertions.assertThat(previous).as("Index mode historical fallback returns the pre-duplicate value")
                    .isEqualTo(fixture.historicalBeforeDuplicate);
            Assertions.assertThat(historicalSpy.indexRouteCalls).isEqualTo(1);
            Assertions.assertThat(historicalSpy.valueRouteCalls).isZero();
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> lookup = lookupCacheOf(historicalSpy);
            final ILoadingCache<?, ?> indexCache = previousValueIndexLookupCacheOf(lookup);
            Assertions.assertThat(indexCache.size())
                    .as("Index mode historical fallback must initialize its previous-value index cache").isGreaterThan(0);
        } finally {
            closeSpy(historicalSpy);
            fixture.closeDb();
        }
    }

    @Test
    public void indexModeMixedRangeUsesSharedDuplicateSafeScanWithoutInitializingHistoricalIndex() throws Exception {
        final Fixture fixture = newFixture("LivePrevIndexMixed", TimeSeriesLookupMode.Index);
        SpyLiveCache spy = null;
        try {
            spy = fixture.newSpyCache();
            feed(spy, fixture.liveEntities);
            final FDate previous = spy.getPreviousValue(fixture.duplicateLiveTimestamp, 1);
            Assertions.assertThat(previous).as("Index mode mixed scan skips the duplicate timestamp")
                    .isEqualTo(fixture.liveBeforeDuplicate);
            Assertions.assertThat(spy.indexRouteCalls)
                    .as("Index mode mixed range enters the index routing method").isEqualTo(1);
            Assertions.assertThat(spy.valueRouteCalls).isZero();
            assertIndexStateUntouched(lookupCacheOf(spy), "Index mode mixed scan");
        } finally {
            closeSpy(spy);
            fixture.closeDb();
        }
    }

    private Fixture newFixture(final String name, final TimeSeriesLookupMode lookupMode) {
        final List<FDate> entities = new ArrayList<>();
        final List<FDate> liveEntities = new ArrayList<>();
        final AHistoricalCache<TimeRange> segmentFinder = PeriodicalSegmentFinder
                .newCache(new Duration(2, FTimeUnit.YEARS), false);
        final TimeRange current = segmentFinder.query().getValue(FDateBuilder.newDate(2024, 6, 1));
        final TimeRange previous = segmentFinder.query().getValue(current.getFrom().addPicoseconds(-1));
        final FDate historicalBeforeDuplicate = previous.getFrom().addDays(1);
        final FDate duplicateHistoricalTimestamp = previous.getFrom().addDays(2);
        final FDate liveBeforeDuplicate = current.getFrom().addDays(1);
        final FDate duplicateLiveTimestamp = current.getFrom().addDays(2);
        final FDate liveAfterDuplicate = current.getFrom().addDays(3);
        entities.add(historicalBeforeDuplicate);
        entities.add(duplicateHistoricalTimestamp);
        entities.add(duplicateHistoricalTimestamp);
        entities.add(liveBeforeDuplicate);
        entities.add(duplicateLiveTimestamp);
        entities.add(duplicateLiveTimestamp);
        entities.add(liveAfterDuplicate);
        liveEntities.add(liveBeforeDuplicate);
        liveEntities.add(duplicateLiveTimestamp);
        liveEntities.add(duplicateLiveTimestamp);
        liveEntities.add(liveAfterDuplicate);

        LOOKUP_MODE_OVERRIDE.set(lookupMode);
        final TestLiveSegmentedTimeSeriesDB db;
        try {
            db = new TestLiveSegmentedTimeSeriesDB(name, entities) {
                @Override
                protected TimeSeriesLookupMode newLookupMode() {
                    final TimeSeriesLookupMode override = LOOKUP_MODE_OVERRIDE.get();
                    if (override != null) {
                        return override;
                    }
                    return super.newLookupMode();
                }
            };
        } finally {
            LOOKUP_MODE_OVERRIDE.remove();
        }
        return new Fixture(db, liveEntities, historicalBeforeDuplicate, duplicateHistoricalTimestamp,
                liveBeforeDuplicate, duplicateLiveTimestamp);
    }

    private static void feed(final SpyLiveCache spy, final List<FDate> liveEntities) {
        for (final FDate entity : liveEntities) {
            Assertions.checkTrue(spy.putNextLiveValue(entity), "fixture must accept live value " + entity);
        }
    }

    private static void mockAsyncIndexUnavailable(
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> lookup) throws Exception {
        final Field field = accessibleField(ASegmentedTimeSeriesLookupStorageCache.class,
                "lookupByIndexAvailableFutureDisabled");
        field.set(lookup, true);
    }

    private static void assertIndexStateUntouched(final ASegmentedTimeSeriesLookupStorageCache<String, FDate> lookup,
            final String route) throws Exception {
        final Field futureField = accessibleField(ASegmentedTimeSeriesLookupStorageCache.class,
                "lookupByIndexAvailableFuture");
        Assertions.checkTrue(futureField.get(lookup) == null,
                route + ": async index availability future must not be scheduled");
        final ILoadingCache<?, ?> indexCache = previousValueIndexLookupCacheOf(lookup);
        Assertions.assertThat(indexCache.size())
                .as(route + ": previous-value index initialization must remain untouched").isZero();
    }

    @SuppressWarnings("rawtypes")
    private static ILoadingCache<?, ?> previousValueIndexLookupCacheOf(
            final ASegmentedTimeSeriesLookupStorageCache<String, FDate> lookup) throws Exception {
        final Field field = accessibleField(ASegmentedTimeSeriesLookupStorageCache.class,
                "previousValueIndexLookupCache");
        final ILoadingCache cache = (ILoadingCache) field.get(lookup);
        return cache;
    }

    @SuppressWarnings("unchecked")
    private static ASegmentedTimeSeriesLookupStorageCache<String, FDate> lookupCacheOf(final SpyLiveCache spy)
            throws Exception {
        final Field field = accessibleField(ALiveSegmentedTimeSeriesStorageCache.class,
                "historicalSegmentLookupTableCache");
        return (ASegmentedTimeSeriesLookupStorageCache<String, FDate>) field.get(spy);
    }

    @SuppressWarnings({ "unchecked", "rawtypes" })
    private static ALiveSegmentedTimeSeriesDB<String, FDate>.HistoricalSegmentTable historicalTableOf(
            final ALiveSegmentedTimeSeriesDB<String, FDate> db) throws Exception {
        final Field field = accessibleField(ALiveSegmentedTimeSeriesDB.class, "historicalSegmentTable");
        return (ALiveSegmentedTimeSeriesDB<String, FDate>.HistoricalSegmentTable) field.get(db);
    }

    private static Field accessibleField(final Class<?> owner, final String name) throws Exception {
        final Field field = owner.getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }

    private static void closeSpy(final SpyLiveCache spy) {
        if (spy != null) {
            spy.close();
        }
    }

    private static final class Fixture {
        private final TestLiveSegmentedTimeSeriesDB db;
        private final List<FDate> liveEntities;
        private final FDate historicalBeforeDuplicate;
        private final FDate duplicateHistoricalTimestamp;
        private final FDate liveBeforeDuplicate;
        private final FDate duplicateLiveTimestamp;

        private Fixture(final TestLiveSegmentedTimeSeriesDB db, final List<FDate> liveEntities,
                final FDate historicalBeforeDuplicate, final FDate duplicateHistoricalTimestamp,
                final FDate liveBeforeDuplicate, final FDate duplicateLiveTimestamp) {
            this.db = db;
            this.liveEntities = liveEntities;
            this.historicalBeforeDuplicate = historicalBeforeDuplicate;
            this.duplicateHistoricalTimestamp = duplicateHistoricalTimestamp;
            this.liveBeforeDuplicate = liveBeforeDuplicate;
            this.duplicateLiveTimestamp = duplicateLiveTimestamp;
        }

        private void closeDb() {
            db.close();
        }

        private SpyLiveCache newSpyCache() throws Exception {
            return new SpyLiveCache(historicalTableOf(db), KEY, db.getBatchFlushInterval());
        }

        private ASegmentedTimeSeriesLookupStorageCache<String, FDate> lookupCache() throws Exception {
            final SpyLiveCache spy = newSpyCache();
            try {
                return lookupCacheOf(spy);
            } finally {
                spy.close();
            }
        }
    }

    private static final class SpyLiveCache extends ALiveSegmentedTimeSeriesStorageCache<String, FDate> {
        private int indexRouteCalls;
        private int valueRouteCalls;

        private SpyLiveCache(final ALiveSegmentedTimeSeriesDB<String, FDate>.HistoricalSegmentTable historicalTable,
                final String key, final int batchFlushInterval) {
            super(historicalTable, key, batchFlushInterval);
        }

        @Override
        protected FDate getPreviousValueByIndex(final FDate date, final int shiftBackUnits) {
            indexRouteCalls++;
            return super.getPreviousValueByIndex(date, shiftBackUnits);
        }

        @Override
        protected FDate getPreviousValueByValue(final FDate date, final int shiftBackUnits) {
            valueRouteCalls++;
            return super.getPreviousValueByValue(date, shiftBackUnits);
        }
    }
}
