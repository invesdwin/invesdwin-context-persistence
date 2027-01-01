package de.invesdwin.context.persistence.timeseriesdb;

import java.io.File;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import com.github.benmanes.caffeine.cache.LoadingCache;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.buffer.FileBufferCache;
import de.invesdwin.context.persistence.timeseriesdb.buffer.IFileBufferCacheResult;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummary;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFiles;
import de.invesdwin.context.persistence.timeseriesdb.updater.ATimeSeriesUpdater;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ITimeSeriesUpdateProgress;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.collections.list.Lists;
import de.invesdwin.util.concurrent.lock.disabled.DisabledLock;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.reflection.Reflections;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.math.decimal.scaled.Percent;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FDates;

/**
 * Append-only delta publishes leave every payload summary of the previous generation untouched, so the FileBufferCache
 * entries and the per-key resultCache entries keyed by those summaries stay live. A rewrite/replacement names its
 * payloads anew, and a deleteRange wipes the key, so both must purge those entries. The cells observe the key-index and
 * cached result identity directly (the same way an eviction would clear them), then confirm the appended rows are read.
 */
@NotThreadSafe
public class AppendPublishInvalidationTest extends ATest {

    private static final String KEY = "appendInvalidationKey";
    private static final int BATCH_FLUSH_INTERVAL = 2;

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY, AppendPublishInvalidationTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    /**
     * Append delta keeps the cached payload and then a deleteRange purges it, while the append-inclusive range read sees
     * the new rows.
     */
    @Test
    public void appendKeepsPayloadCacheAndDeletePurgesIt() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("appendRetention");
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
        newUpdater(table, newValues(1, 4), false).update().close();

        final MemoryFileSummary oldLastSummary = lookup.getLastRangeKey();
        Assertions.checkNotNull(oldLastSummary, "the first publish must leave a summary");
        Assertions.checkFalse(MemoryFiles.isIncompleteMemoryFile(oldLastSummary.getMemoryResourceUri()),
                "the append scenario needs a complete chain tail: " + oldLastSummary.getMemoryResourceUri());
        final WarmReferences warm = warmLookup(lookup, oldLastSummary);
        final String hashKey = lookup.getHashKey();
        Assertions.checkNotNull(warm.keys.get(hashKey), "the warm read must register the hash key in FileBufferCache");
        Assertions.assertThat(warm.keys.get(hashKey))
                .as("the warm read must cache the summary's payload entry").isNotEmpty();

        //appends two new rows onto the Jan 2..5 chain without replacing the complete tail (append-only delta publish)
        newUpdater(table, newValues(1, 6), false).update().close();

        Assertions.assertThat(resultKeysByHashKey().get(hashKey))
                .as("an append publish must keep the FileBufferCache payload entries for the key")
                .isNotNull();
        Assertions.assertThat(warm.resultCache.getIfPresent(warm.key))
                .as("an append publish must invalidate metadata lookups without evicting the cached payload result")
                .isSameAs(warm.cachedResult);
        final List<FDate> read = Lists.toListWithoutHasNext(table.rangeValues(KEY, null, null));
        Assertions.assertThat(read).as("the appended rows must be visible across the old and new generations")
                .isEqualTo(newValues(1, 6));

        table.deleteRange(KEY);
        Assertions.assertThat(resultKeysByHashKey().get(hashKey))
                .as("deleteRange must purge the key's FileBufferCache payload entries").isNull();
        Assertions.assertThat(warm.resultCache.getIfPresent(warm.key))
                .as("deleteRange must invalidate the per-key result cache").isNull();
        Assertions.assertThat(Lists.toListWithoutHasNext(table.rangeValues(KEY, null, null)))
                .as("the key must read empty after deleteRange").isEmpty();
    }

    /**
     * Rewriting the chain (redo of the standalone incomplete tail replaces the tail summary) must purge the payload and
     * result cache entries the old summaries named, and the replacement rows must still read.
     */
    @Test
    public void rewrittenChainPublishPurgesPayloadCacheEntries() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("rewritePurge");
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
        newUpdater(table, newValues(1, 3), true).update().close();

        final MemoryFileSummary oldLastSummary = lookup.getLastRangeKey();
        Assertions.checkNotNull(oldLastSummary, "the first publish must leave a summary");
        final WarmReferences warm = warmLookup(lookup, oldLastSummary);
        final String hashKey = lookup.getHashKey();
        Assertions.checkNotNull(warm.keys.get(hashKey), "the warm read must register the key's payload cache");

        //default redo path drops the incomplete tail's last value and re-answers it, so the publish replaces the chain tail
        newUpdater(table, newValues(1, 4), true).update().close();

        Assertions.assertThat(warm.resultCache.getIfPresent(warm.key))
                .as("a chain rewrite must purge the per-key result cache").isNull();
        final Map<String, Set<Object>> keys = resultKeysByHashKey();
        Assertions.assertThat(keys.get(hashKey))
                .as("a chain rewrite must purge the key's FileBufferCache payload entries").isNull();
        final List<FDate> read = Lists.toListWithoutHasNext(table.rangeValues(KEY, null, null));
        Assertions.assertThat(read).as("the rewritten chain must hold the re-answered tail and the new row")
                .isEqualTo(newValues(1, 4));
    }

    private WarmReferences warmLookup(final TimeSeriesLookupStorageCache<String, FDate> lookup,
            final MemoryFileSummary summary) {
        final long index = lookup.getLatestValueIndex(FDates.MAX_DATE);
        Assertions.checkTrue(index >= 0L, "the warm lookup must resolve an index");
        final LoadingCache<TimeSeriesLookupStorageCache.ResultCacheKey, IFileBufferCacheResult<FDate>> resultCache = resultCacheOf(
                lookup);
        final TimeSeriesLookupStorageCache.ResultCacheKey key = new TimeSeriesLookupStorageCache.ResultCacheKey(lookup,
                "latestValueLookupCache.loadValue", summary, DisabledLock.INSTANCE);
        final IFileBufferCacheResult<FDate> cachedResult = resultCache.getIfPresent(key);
        Assertions.checkNotNull(cachedResult, "the warm lookup must cache the summary's result");
        return new WarmReferences(resultKeysByHashKey(), resultCache, key, cachedResult);
    }

    @SuppressWarnings("unchecked")
    private static LoadingCache<TimeSeriesLookupStorageCache.ResultCacheKey, IFileBufferCacheResult<FDate>> resultCacheOf(
            final TimeSeriesLookupStorageCache<?, ?> lookup) {
        return (LoadingCache<TimeSeriesLookupStorageCache.ResultCacheKey, IFileBufferCacheResult<FDate>>) Reflections
                .getFieldValue(lookup, "resultCache");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Set<Object>> resultKeysByHashKey() {
        final Field field = Reflections.findDeclaredField(FileBufferCache.class, "RESULT_KEYS_BY_HASH_KEY");
        field.setAccessible(true);
        try {
            return (Map<String, Set<Object>>) field.get(null);
        } catch (final IllegalAccessException e) {
            throw new RuntimeException(e);
        }
    }

    private static final class WarmReferences {
        private final Map<String, Set<Object>> keys;
        private final LoadingCache<TimeSeriesLookupStorageCache.ResultCacheKey, IFileBufferCacheResult<FDate>> resultCache;
        private final TimeSeriesLookupStorageCache.ResultCacheKey key;
        private final IFileBufferCacheResult<FDate> cachedResult;

        private WarmReferences(final Map<String, Set<Object>> keys,
                final LoadingCache<TimeSeriesLookupStorageCache.ResultCacheKey, IFileBufferCacheResult<FDate>> resultCache,
                final TimeSeriesLookupStorageCache.ResultCacheKey key,
                final IFileBufferCacheResult<FDate> cachedResult) {
            this.keys = keys;
            this.resultCache = resultCache;
            this.key = key;
            this.cachedResult = cachedResult;
        }
    }

    private static List<FDate> newValues(final int fromDay, final int toDay) {
        final List<FDate> values = new ArrayList<>();
        for (int day = fromDay; day <= toDay; day++) {
            values.add(FDateBuilder.newDate(2020, 1, 1).addDays(day));
        }
        return values;
    }

    private ATimeSeriesDB<String, FDate> newTable(final String name) {
        return new ATimeSeriesDB<String, FDate>(name) {

            @Override
            protected ISerde<FDate> newValueSerde() {
                return FDateSerde.GET;
            }

            @Override
            protected Integer newValueFixedLength() {
                return FDateSerde.FIXED_LENGTH;
            }

            @Override
            protected int newBatchFlushInterval() {
                return BATCH_FLUSH_INTERVAL;
            }

            @Override
            public ITimeSeriesBaseDirectory getBaseDirectory() {
                return new TimeSeriesBaseDirectory(baseDirectory);
            }

            @Override
            public String innerHashKeyToString(final String key) {
                return key;
            }

            @Override
            public FDate extractStartTime(final FDate value) {
                return value;
            }

            @Override
            public FDate extractEndTime(final FDate value) {
                return value;
            }
        };
    }

    private ATimeSeriesUpdater<String, FDate> newUpdater(final ATimeSeriesDB<String, FDate> table,
            final List<FDate> values, final boolean shouldRedoLastFile) {
        return new ATimeSeriesUpdater<String, FDate>(KEY, table) {

            @Override
            protected ICloseableIterable<? extends FDate> getSource(final FDate updateFrom) {
                return WrapperCloseableIterable.maybeWrap(values);
            }

            @Override
            protected boolean shouldRedoLastFile() {
                return shouldRedoLastFile;
            }

            @Override
            protected void onUpdateStarted(final FDate updateStart) {}

            @Override
            protected void onUpdateFinished() {}

            @Override
            protected FDate extractStartTime(final FDate element) {
                return element;
            }

            @Override
            protected FDate extractEndTime(final FDate element) {
                return element;
            }

            @Override
            protected void onElement(final ITimeSeriesUpdateProgress relativeProgress, final long relativeCount) {}

            @Override
            protected void onFlush(final ITimeSeriesUpdateProgress relativeProgress, final long flushIndex) {}

            @Override
            public Percent getProgress(final FDate minTime, final FDate maxTime) {
                return null;
            }
        };
    }

}
