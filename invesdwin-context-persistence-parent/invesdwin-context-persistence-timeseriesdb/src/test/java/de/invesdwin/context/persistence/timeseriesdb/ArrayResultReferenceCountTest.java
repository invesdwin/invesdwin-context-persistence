package de.invesdwin.context.persistence.timeseriesdb;

import java.io.File;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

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
import de.invesdwin.util.lang.string.description.TextDescription;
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

    /**
     * A direct list-reading accessor must acquire a usage reference before its extractEndTime callback runs, so both
     * cache owners may release concurrently without clearing the list underneath the paused accessor.
     */
    @Test
    public void directAccessorKeepsListAliveWhenBothCacheOwnersReleaseDuringCallback() throws Exception {
        final Run fixture = newRun("directAccessorRace", "directAccessorKey");
        final ArrayFileBufferCacheResult<FDate> result = fixture.lscResult;
        Assertions.assertThat(result.getRefCount().get()).isEqualTo(2);
        try (ICloseableIterator<FDate> warm = result.iterator(ArrayResultReferenceCountTest::endTime, null, null)) {
            Assertions.checkTrue(warm.hasNext(), "the fixture iterator marks the result used");
            warm.next();
        }

        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicInteger extractCalls = new AtomicInteger();
        final Function<FDate, FDate> blockingExtract = value -> {
            if (extractCalls.getAndIncrement() == 0) {
                entered.countDown();
                try {
                    Assertions.checkTrue(release.await(10L, TimeUnit.SECONDS),
                            "the fixture callback was never released");
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
            return value;
        };
        final FDate lookupKey = fixture.values.get(fixture.values.size() - 1).addDays(1);
        final AtomicReference<FDate> returned = new AtomicReference<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread reader = new Thread(() -> {
            try {
                returned.set(result.getLatestValue(blockingExtract, lookupKey));
            } catch (final Throwable t) {
                failure.set(t);
            }
        }, "direct-accessor-reader");
        reader.start();
        Assertions.checkTrue(entered.await(10L, TimeUnit.SECONDS), "the accessor must reach extractEndTime");
        Assertions.assertThat(result.getRefCount().get())
                .as("direct accessor must acquire its usage reference before the callback")
                .isEqualTo(3);

        fixture.lscCache.invalidateAll();
        awaitRefCount(result, 2);
        FileBufferCache.remove("directAccessorKey");
        awaitRefCount(result, 1);

        Assertions.assertThat(result.getRefCount().get())
                .as("both cache owners released while the accessor usage reference remains")
                .isEqualTo(1);
        Assertions.assertThat(result.getList()).as("the blocked accessor still owns the live payload")
                .containsExactlyElementsOf(fixture.payload);

        release.countDown();
        reader.join(10L * 1000L);
        Assertions.assertThat(reader.isAlive()).isFalse();
        Assertions.checkNull(failure.get(), "the accessor must not observe a cleared or pooled list");
        Assertions.assertThat(returned.get()).isEqualTo(fixture.values.get(fixture.values.size() - 1));
        Assertions.assertThat(result.getRefCount().get()).isZero();
        Assertions.assertThat(result.getList()).as("pooled only after the accessor releases its reference").isEmpty();
    }

    /**
     * Iterator acquisition takes its usage reference before markUsed(), so a paused markUsed cannot let both cache
     * owners reach zero and pool the list the iterator delegate already captured.
     */
    @Test
    public void iteratorAcquiresReferenceBeforeMarkUsedBarrier() throws Exception {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final List<FDate> values = new ArrayList<>();
        for (int day = 1; day <= 3; day++) {
            values.add(FDateBuilder.newDate(2026, 1, 1).addDays(day));
        }
        @SuppressWarnings("unchecked")
        final ArrayList<FDate> backing = (ArrayList<FDate>) pool().borrowObject();
        backing.clear();
        backing.addAll(values);
        final ArrayFileBufferCacheResult<FDate> result = new ArrayFileBufferCacheResult<FDate>(
                new TextDescription("iterator-acquisition-barrier"), backing) {
            @Override
            public void markUsed() {
                super.markUsed();
                entered.countDown();
                try {
                    Assertions.checkTrue(release.await(10L, TimeUnit.SECONDS),
                            "the markUsed barrier was never released");
                } catch (final InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new RuntimeException(e);
                }
            }
        };
        //simulate both cache owners (constructor owner plus a consumer owner)
        result.getRefCount().incrementAndGet();
        Assertions.assertThat(result.getRefCount().get()).isEqualTo(2);

        final AtomicReference<ICloseableIterator<FDate>> iterator = new AtomicReference<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread opener = new Thread(() -> {
            try {
                iterator.set(result.iterator(ArrayResultReferenceCountTest::endTime, null, null));
            } catch (final Throwable t) {
                failure.set(t);
            }
        }, "iterator-acquisition-opener");
        opener.start();
        Assertions.checkTrue(entered.await(10L, TimeUnit.SECONDS), "iterator must pause inside markUsed");
        Assertions.assertThat(result.getRefCount().get())
                .as("iterator usage reference must already be held before markUsed")
                .isEqualTo(3);

        result.releaseReference();
        result.releaseReference();
        Assertions.assertThat(result.getRefCount().get()).isEqualTo(1);
        Assertions.assertThat(result.getList()).as("owners released while the iterator reference holds the list")
                .containsExactlyElementsOf(values);

        release.countDown();
        opener.join(10L * 1000L);
        Assertions.assertThat(opener.isAlive()).isFalse();
        Assertions.checkNull(failure.get(), "iterator construction must not fail on an evicted result");
        final ICloseableIterator<FDate> opened = iterator.get();
        Assertions.checkNotNull(opened, "the iterator must have been created");
        final List<FDate> read = new ArrayList<>();
        while (opened.hasNext()) {
            read.add(opened.next());
        }
        opened.close();
        Assertions.assertThat(read).as("live iterator must yield the original payload, not cleared nulls")
                .isEqualTo(values);
        Assertions.assertThat(result.getRefCount().get()).isZero();
        Assertions.assertThat(result.getList()).isEmpty();
    }

    /**
     * The per-key result cache registers its owner reference through the guarded handoff; if FileBufferCache removes
     * the first result while the load pauses before registration, acquisition refuses the pooled result and the loader
     * re-reads a live payload instead of resurrecting a cleared list.
     */
    @Test
    public void consumerOwnerHandoffRetriesAfterConcurrentFileCacheRemoval() throws Exception {
        final File directory = new File(baseDirectory, "handoffRetry");
        Files.deleteQuietly(directory);
        Files.forceMkdir(directory);
        final List<FDate> values = new ArrayList<>();
        for (int day = 1; day <= 3; day++) {
            values.add(FDateBuilder.newDate(2026, 1, 1).addDays(day));
        }
        final ATimeSeriesDB<String, FDate> table = new ATimeSeriesDB<String, FDate>("handoffRetryTable") {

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
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache("handoffKey");
        final String hashKey = lookup.getHashKey();
        final MemoryFileSummary summary = new MemoryFileSummary(values.get(0), new byte[] { 1 }, new byte[] { 2 },
                0L, values.size(), "file:///handoffRetry.data", 0L, 0L, 100L);
        final IDeserializingValues iterable = new IDeserializingValues(values);
        final IterableFileBufferSource<FDate> source = new IterableFileBufferSource<>(iterable, DisabledLock.INSTANCE);
        final IFileBufferCacheResult<FDate> firstLoaded = FileBufferCache.getResult(hashKey, summary, source);
        Assertions.checkTrue(firstLoaded instanceof ArrayFileBufferCacheResult,
                "fixture first load must be array-backed");
        final ArrayFileBufferCacheResult<FDate> firstResult = (ArrayFileBufferCacheResult<FDate>) firstLoaded;
        try (ICloseableIterator<FDate> warm = firstResult.iterator(ArrayResultReferenceCountTest::endTime, null, null)) {
            Assertions.checkTrue(warm.hasNext(), "marking the first result used enables pooling");
            warm.next();
        }
        Assertions.assertThat(firstResult.getRefCount().get()).isEqualTo(1);

        final TimeSeriesLookupStorageCache.ResultCacheKey lscKey = new TimeSeriesLookupStorageCache.ResultCacheKey(lookup,
                "latestValueLookupCache.loadValue", summary, DisabledLock.INSTANCE);
        Reflections.setFieldValue(lscKey, "source", source);
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        lookup.setResultCacheLoadedHook(() -> {
            entered.countDown();
            try {
                Assertions.checkTrue(release.await(10L, TimeUnit.SECONDS),
                        "the owner handoff barrier was never released");
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new RuntimeException(e);
            }
        });
        final AtomicReference<IFileBufferCacheResult<FDate>> loaded = new AtomicReference<>();
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final Thread loader = new Thread(() -> {
            try {
                loaded.set(invokeLscResultCacheLoad(lookup, lscKey));
            } catch (final Throwable t) {
                failure.set(t);
            }
        }, "consumer-owner-handoff-loader");
        try {
            loader.start();
            Assertions.checkTrue(entered.await(10L, TimeUnit.SECONDS),
                    "the loader must pause between FileBufferCache.getResult and owner registration");
            FileBufferCache.remove(hashKey);
            awaitRefCount(firstResult, 0);
            Assertions.assertThat(firstResult.getRefCount().get()).isZero();
            Assertions.assertThat(firstResult.getList()).as("removal pools the used first list").isEmpty();

            release.countDown();
            loader.join(10L * 1000L);
            Assertions.assertThat(loader.isAlive()).isFalse();
            Assertions.checkNull(failure.get(), "the loader must retry instead of failing on a pooled result");
            final ArrayFileBufferCacheResult<FDate> reloaded = (ArrayFileBufferCacheResult<FDate>) loaded.get();
            Assertions.assertThat(reloaded).isNotSameAs(firstResult);
            Assertions.assertThat(reloaded.getRefCount().get())
                    .as("reloaded result carries constructor and consumer-owner references")
                    .isEqualTo(2);
            try (ICloseableIterator<FDate> iterator = reloaded.iterator(ArrayResultReferenceCountTest::endTime, null,
                    null)) {
                Assertions.checkTrue(iterator.hasNext(), "mark reloaded result used for pooling");
                iterator.next();
            }
            Assertions.assertThat(reloaded.getRefCount().get()).isEqualTo(2);
            Assertions.assertThat(reloaded.getList())
                    .as("reloaded payload must not be the cleared pooled list")
                    .containsExactlyElementsOf(values);
            reloaded.releaseReference();
            FileBufferCache.remove(hashKey);
            awaitRefCount(reloaded, 0);
            Assertions.assertThat(reloaded.getRefCount().get()).isZero();
            Assertions.assertThat(reloaded.getList()).isEmpty();
        } finally {
            lookup.setResultCacheLoadedHook(null);
        }
    }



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
