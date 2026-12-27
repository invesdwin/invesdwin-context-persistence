package de.invesdwin.context.persistence.timeseriesdb;

import java.io.File;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import com.github.benmanes.caffeine.cache.LoadingCache;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.buffer.ArrayFileBufferCacheResult;
import de.invesdwin.context.persistence.timeseriesdb.buffer.EmptyArrayFileBufferCacheResult;
import de.invesdwin.context.persistence.timeseriesdb.buffer.FileBufferCache;
import de.invesdwin.context.persistence.timeseriesdb.buffer.IFileBufferCacheResult;
import de.invesdwin.context.persistence.timeseriesdb.buffer.source.IterableFileBufferSource;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummary;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.iterable.collection.ListCloseableIterable;
import de.invesdwin.util.concurrent.lock.disabled.DisabledLock;
import de.invesdwin.util.concurrent.pool.IObjectPool;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.reflection.Reflections;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.millis.FDateNanos;

/**
 * The array result's reference count has two kinds of owners apart from active iterators: the constructor's initial count
 * belongs to FileBufferCache RESULT_CACHE and the TimeSeriesLookupStorageCache per-key result cache owns another while it
 * holds the result. Each iterator adds one usage reference while open and releases it on close. The ArrayList reaches
 * LIST_POOL only when the count reaches zero after both cache owners and all active iterators released, and exactly once.
 */
@NotThreadSafe
public class ArrayResultReferenceCountTest extends ATest {

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY,
                ArrayResultReferenceCountTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    /**
     * One consumer read wrapped in try-with-resources: the closeable consumer contract must not decrement the count; one
     * iterator usage reference does, LSC cache removal does, FileBufferCache removal does, leaving zero and pooling once.
     */
    @Test
    public void oneConsumerReadsBalancedAcrossIteratorCloseLscEvictionAndFileCacheRemoval() throws Exception {
        final String hashKey = "oneConsumerKey";
        final Run fixture = newRun("oneConsumer", hashKey);
        final ArrayFileBufferCacheResult<FDate> fileResult = fixture.fileResult;
        Assertions.assertThat(fixture.fileCountBeforeLscLoad).as("constructor count owned by FileBufferCache")
                .isEqualTo(1);
        final ArrayFileBufferCacheResult<FDate> lscResult = fixture.lscResult;
        Assertions.assertThat(lscResult).as("the LSC cache must load the FileBufferCache array result").isSameAs(fileResult);
        Assertions.assertThat(lscResult.getRefCount().get()).as("LSC cache owner added").isEqualTo(2);
        final int poolBeforePooling = fixture.poolSize();
        try (IFileBufferCacheResult<FDate> consumer = lscResult) {
            try (ICloseableIterator<FDate> iterator = consumer.iterator(ArrayResultReferenceCountTest::endTime, null,
                    null)) {
                Assertions.assertThat(lscResult.getRefCount().get()).as("active iterator usage reference")
                        .isEqualTo(3);
                Assertions.checkTrue(iterator.hasNext(), "the array iterator must hold the payload list");
                Assertions.assertThat(iterator.next()).isEqualTo(fixture.values.get(0));
            }
        }
        Assertions.assertThat(lscResult.getRefCount().get())
                .as("consumer close is a no-op: iterator close released only its usage reference")
                .isEqualTo(2);

        fixture.lscCache.invalidateAll();
        awaitRefCount(lscResult, 1);
        Assertions.assertThat(lscResult.getList()).as("FileBufferCache owner still holds the list")
                .containsExactlyElementsOf(fixture.payload);
        Assertions.checkTrue(lscResult.isUsed(), "the consumer iterator marked the result used");

        FileBufferCache.remove(hashKey);
        awaitRefCount(lscResult, 0);
        Assertions.assertThat(lscResult.getList()).as("the pooled list must be cleared").isEmpty();
        assertPoolDeltaOnce(poolBeforePooling, fixture.pool);
    }

    /**
     * Two concurrent consumers plus cache owners: however owners and iterators release, the list never pools while an
     * iterator is open, and returns exactly once when the last usage reference closes.
     */
    @Test
    public void twoConsumersKeepListUntilLastIteratorClosesEvenAfterBothCacheOwnersRelease() throws Exception {
        final String hashKey = "twoConsumerKey";
        final Run fixture = newRun("twoConsumers", hashKey);
        final ArrayFileBufferCacheResult<FDate> result = fixture.lscResult;
        Assertions.assertThat(result.getRefCount().get()).isEqualTo(2);
        final int poolBeforePooling = fixture.poolSize();

        final ICloseableIterator<FDate> first = result.iterator(ArrayResultReferenceCountTest::endTime, null, null);
        final ICloseableIterator<FDate> second = result.iterator(ArrayResultReferenceCountTest::endTime, null, null);
        Assertions.assertThat(result.getRefCount().get()).as("two active iterator usage references").isEqualTo(4);

        fixture.lscCache.invalidateAll();
        awaitRefCount(result, 3);
        FileBufferCache.remove(hashKey);
        awaitRefCount(result, 2);
        Assertions.assertThat(result.getList()).as("owners released but iterators active: list must not pool yet")
                .containsExactlyElementsOf(fixture.payload);

        first.close();
        Assertions.assertThat(result.getRefCount().get()).as("one iterator still active").isEqualTo(1);
        Assertions.assertThat(result.getList()).as("the remaining iterator still reads").containsExactlyElementsOf(
                fixture.payload);
        first.close();
        Assertions.assertThat(result.getRefCount().get()).as("closing a closed iterator is idempotent").isEqualTo(1);
        Assertions.checkTrue(second.hasNext(), "the second consumer must still read before release");
        second.close();
        Assertions.assertThat(result.getRefCount().get()).isZero();
        Assertions.assertThat(result.getList()).as("pooled list cleared after last iterator close").isEmpty();
        assertPoolDeltaOnce(poolBeforePooling, fixture.pool);
    }

    /**
     * The reverse release order (FileBufferCache removed before the LSC cache entry) must pool from the LSC removal too;
     * otherwise the pool branch would be unreachable for one owner order.
     */
    @Test
    public void fileCacheRemovalFirstStillPoolsWhenLscOwnerReleasesLast() throws Exception {
        final String hashKey = "reverseOrderKey";
        final Run fixture = newRun("reverseOrder", hashKey);
        final ArrayFileBufferCacheResult<FDate> result = fixture.lscResult;
        final int poolBeforePooling = fixture.poolSize();
        try (ICloseableIterator<FDate> iterator = result.iterator(ArrayResultReferenceCountTest::endTime, null, null)) {
            Assertions.checkTrue(iterator.hasNext(), "iterator marks the result used");
        }
        Assertions.assertThat(result.getRefCount().get()).isEqualTo(2);
        FileBufferCache.remove(hashKey);
        awaitRefCount(result, 1);
        Assertions.assertThat(result.getList()).as("LSC owner still holds the list").containsExactlyElementsOf(
                fixture.payload);
        fixture.lscCache.invalidateAll();
        awaitRefCount(result, 0);
        Assertions.assertThat(result.getList()).as("pooled after the last owner releases").isEmpty();
        assertPoolDeltaOnce(poolBeforePooling, fixture.pool);
    }

    /**
     * The empty singleton is not cache-owned through FILE_BUFFER_CACHE; its close contract is safe and never decrements
     * its reference into negative territory.
     */
    @Test
    public void emptySingletonCloseIsSafeAndKeepsItsOwnershipCount() throws Exception {
        final EmptyArrayFileBufferCacheResult<FDate> empty = EmptyArrayFileBufferCacheResult.getInstance();
        Assertions.assertThat(empty.getRefCount().get()).isEqualTo(1);
        empty.close();
        Assertions.assertThat(empty.getRefCount().get()).as("empty close must not release the owner count")
                .isEqualTo(1);
        final ICloseableIterator<FDate> iterator = empty.iterator(ArrayResultReferenceCountTest::endTime, null, null);
        Assertions.checkFalse(iterator.hasNext(), "the empty singleton yields no rows");
        iterator.close();
        empty.close();
        Assertions.assertThat(empty.getRefCount().get()).isEqualTo(1);
    }

    private Run newRun(final String name, final String key) throws Exception {
        final File directory = new File(baseDirectory, name);
        Files.deleteQuietly(directory);
        Files.forceMkdir(directory);
        final List<FDate> values = new ArrayList<>();
        for (int day = 1; day <= 3; day++) {
            values.add(FDateBuilder.newDate(2026, 1, 1).addDays(day));
        }
        final ATimeSeriesDB<String, FDate> table = new ATimeSeriesDB<String, FDate>(name + "Table") {

            @Override
            protected ISerde<FDate> newValueSerde() {
                return FDateSerde.GET;
            }

            @Override
            protected Integer newValueFixedLength() {
                return FDateSerde.FIXED_LENGTH;
            }

            @Override
            public ITimeSeriesBaseDirectory getBaseDirectory() {
                return new TimeSeriesBaseDirectory(directory);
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
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(key);
        final String hashKey = lookup.getHashKey();
        final MemoryFileSummary summary = new MemoryFileSummary(values.get(0), new byte[] { 1 }, new byte[] { 2 }, 0L,
                values.size(), "file:///" + name + ".data", 0L, 0L, 100L);
        final IDeserializingValues iterable = new IDeserializingValues(values);
        final IterableFileBufferSource<FDate> source = new IterableFileBufferSource<>(iterable, DisabledLock.INSTANCE);
        final IFileBufferCacheResult<FDate> fileLoaded = FileBufferCache.getResult(hashKey, summary, source);
        Assertions.checkTrue(fileLoaded instanceof ArrayFileBufferCacheResult,
                "the fixture must load the array-backed FileBufferCache result");
        final ArrayFileBufferCacheResult<FDate> fileResult = (ArrayFileBufferCacheResult<FDate>) fileLoaded;
        final int fileCountBeforeLscLoad = fileResult.getRefCount().get();

        final TimeSeriesLookupStorageCache.ResultCacheKey lscKey = new TimeSeriesLookupStorageCache.ResultCacheKey(lookup,
                "latestValueLookupCache.loadValue", summary, DisabledLock.INSTANCE);
        Reflections.setFieldValue(lscKey, "source", source);
        final IFileBufferCacheResult<FDate> lscLoaded = invokeLscResultCacheLoad(lookup, lscKey);
        Assertions.checkTrue(lscLoaded instanceof ArrayFileBufferCacheResult,
                "the LSC result cache must load the same array result");
        final ArrayFileBufferCacheResult<FDate> lscResult = (ArrayFileBufferCacheResult<FDate>) lscLoaded;
        final LoadingCache<TimeSeriesLookupStorageCache.ResultCacheKey, IFileBufferCacheResult<FDate>> lscCache = lscCacheOf(
                lookup);
        lscCache.asMap().put(lscKey, lscResult);
        return new Run(values, fileResult, lscResult, lscCache, pool(), fileCountBeforeLscLoad);
    }

    private static FDate endTime(final FDate value) {
        return value;
    }

    private static void awaitRefCount(final ArrayFileBufferCacheResult<?> result, final int expected) throws Exception {
        final long deadline = FDateNanos.elapsedNanos() + TimeUnit.SECONDS.toNanos(5);
        while (result.getRefCount().get() != expected && FDateNanos.elapsedNanos() < deadline) {
            Thread.sleep(10L);
        }
        Assertions.assertThat(result.getRefCount().get()).as("expected reference count " + expected).isEqualTo(expected);
    }

    private static void assertPoolDeltaOnce(final int sizeBeforeBorrow, final IObjectPool<?> pool) {
        final int expectedAfterPooling = sizeBeforeBorrow == 0 ? 1 : sizeBeforeBorrow;
        Assertions.assertThat(pool.size())
                .as("the cleared list must be returned to the pool exactly once after the borrow that preceded it")
                .isEqualTo(expectedAfterPooling);
    }

    @SuppressWarnings("unchecked")
    private static IFileBufferCacheResult<FDate> invokeLscResultCacheLoad(final TimeSeriesLookupStorageCache<?, ?> lookup,
            final TimeSeriesLookupStorageCache.ResultCacheKey key) {
        try {
            final Method method = TimeSeriesLookupStorageCache.class.getDeclaredMethod("resultCache_load",
                    TimeSeriesLookupStorageCache.ResultCacheKey.class);
            method.setAccessible(true);
            return (IFileBufferCacheResult<FDate>) method.invoke(lookup, key);
        } catch (final ReflectiveOperationException e) {
            throw new RuntimeException(e);
        }
    }

    @SuppressWarnings("unchecked")
    private static LoadingCache<TimeSeriesLookupStorageCache.ResultCacheKey, IFileBufferCacheResult<FDate>> lscCacheOf(
            final TimeSeriesLookupStorageCache<?, ?> lookup) {
        return (LoadingCache<TimeSeriesLookupStorageCache.ResultCacheKey, IFileBufferCacheResult<FDate>>) Reflections
                .getFieldValue(lookup, "resultCache");
    }

    private static IObjectPool<?> pool() {
        final Field field = Reflections.findDeclaredField(FileBufferCache.class, "LIST_POOL");
        field.setAccessible(true);
        try {
            return (IObjectPool<?>) field.get(null);
        } catch (final IllegalAccessException e) {
            throw new RuntimeException(e);
        }
    }

    private static final class Run {
        private final List<FDate> values;
        private final List<FDate> payload;
        private final ArrayFileBufferCacheResult<FDate> fileResult;
        private final ArrayFileBufferCacheResult<FDate> lscResult;
        private final LoadingCache<TimeSeriesLookupStorageCache.ResultCacheKey, IFileBufferCacheResult<FDate>> lscCache;
        private final IObjectPool<?> pool;
        private final int fileCountBeforeLscLoad;

        private Run(final List<FDate> values, final ArrayFileBufferCacheResult<FDate> fileResult,
                final ArrayFileBufferCacheResult<FDate> lscResult,
                final LoadingCache<TimeSeriesLookupStorageCache.ResultCacheKey, IFileBufferCacheResult<FDate>> lscCache,
                final IObjectPool<?> pool, final int fileCountBeforeLscLoad) {
            this.values = values;
            this.payload = new ArrayList<>(values);
            this.fileResult = fileResult;
            this.lscResult = lscResult;
            this.lscCache = lscCache;
            this.pool = pool;
            this.fileCountBeforeLscLoad = fileCountBeforeLscLoad;
        }

        private int poolSize() {
            return pool.size();
        }
    }

    private static final class IDeserializingValues implements IDeserializingCloseableIterable<FDate> {
        private final List<FDate> values;
        private final ListCloseableIterable<FDate> delegate;

        private IDeserializingValues(final List<FDate> values) {
            this.values = values;
            this.delegate = new ListCloseableIterable<>(values);
        }

        @Override
        public ICloseableIterator<FDate> iterator() {
            return delegate.iterator();
        }

        @Override
        public ICloseableIterator<FDate> reverseIterator() {
            return delegate.reverseIterator();
        }

        @Override
        public String getName() {
            return "ArrayResultReferenceCountTest";
        }

        @Override
        public int size() {
            return values.size();
        }

        @Override
        public ISerde<FDate> getSerde() {
            return FDateSerde.GET;
        }

        @Override
        public Integer getFixedLength() {
            return null;
        }

        @Override
        public InputStream newInputStream() {
            throw new UnsupportedOperationException();
        }
    }
}
