package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.ATimeSeriesDB;
import de.invesdwin.context.persistence.timeseriesdb.IncompleteUpdateRetryableException;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummary;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.collections.list.Lists;
import de.invesdwin.util.concurrent.Executors;
import de.invesdwin.util.concurrent.WrappedExecutorService;
import de.invesdwin.util.concurrent.nested.ANestedExecutor;
import de.invesdwin.util.concurrent.lock.ILock;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FTimeUnit;
import de.invesdwin.util.time.date.millis.FDateMillis;
import de.invesdwin.util.time.duration.Duration;

/**
 * The window the publish-then-yield exists for, measured through the DEMAND entry point rather than through
 * ATimeSeriesUpdater.update() directly - and through the demand frame's OWN write hold, which is the whole point.
 * <p>
 * This cell is the acceptance instrument for the chain-releasing yield. Before it, the boundary commit performed one
 * unlock() on a hold count of 2 (the frame at ALazyDataUpdater.runUpdateAttemptUnderWriteLock plus the updater's own
 * re-acquire of the same object), so the lock was never actually free and the reader below landed only between
 * attempts - measured and recorded as inert on 2026-12-14, and the reason an earlier attempt to fix it by dropping the
 * frame's hold was reverted (that variant moved the derived caches' key wipe out of the exclusive region). Releasing
 * every level at the published boundary is what makes this reader land mid-body.
 * <p>
 * A demand attempt runs a pass that crosses publish boundaries while a competing reader of the same key asks for the
 * table read side. The reader must land: that is what "iterators parked on the key's read side get a window instead of
 * freezing this writer's frontier" means, and it is the convoy relief the store's write-lock machinery is for. The
 * attempt is started first and the reader only after the first generation is published, so a landing can only come
 * from a yield inside the running pass - never from the race before it starts.
 */
@NotThreadSafe
public class LazyDataUpdaterReaderWindowTest extends ATest {

    private static final int BATCH_FLUSH_INTERVAL = 4;
    private static final String KEY = "readerWindowKey";
    private static final Duration ATTEMPT_WRITE_LOCK_WAIT = new Duration(2, FTimeUnit.SECONDS);
    private static final Duration READER_ASK = new Duration(15, FTimeUnit.SECONDS);

    private File baseDirectory;
    private ANestedExecutor nestedExecutor;
    private final AtomicBoolean attemptBodyRunning = new AtomicBoolean();
    private final AtomicInteger attempts = new AtomicInteger();
    private final AtomicReference<Throwable> bodyFailure = new AtomicReference<>();

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY,
                LazyDataUpdaterReaderWindowTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
        nestedExecutor = new ANestedExecutor("readerWindowTest") {
            @Override
            protected WrappedExecutorService newNestedExecutor(final String nestedName) {
                return Executors.newFixedThreadPool(nestedName, 2);
            }
        };
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        if (nestedExecutor != null) {
            nestedExecutor.close();
        }
        Files.deleteQuietly(baseDirectory);
    }

    @Test
    public void testCompetingReaderLandsDuringADemandAttempt() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("readerWindow");
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
        final int commitInterval = TimeSeriesUpdateTransaction.PUBLISH_SEGMENTS_PER_GENERATION;
        //many boundaries' worth: the pass must outlast the reader's start-up by orders of magnitude, or the cell
        //measures thread scheduling instead of the window. Measured: at 240 values the pass ran 0.27 s in a warm
        //suite JVM and the reader could not land inside it at all - a false negative, not a finding.
        final List<FDate> values = newValues(40 * commitInterval * BATCH_FLUSH_INTERVAL);
        final TestUpdater updater = new TestUpdater(table, values);

        final AtomicReference<Throwable> attemptFailure = new AtomicReference<>();
        final Thread attempt = new Thread(() -> {
            try {
                updater.maybeUpdate(true);
            } catch (final Throwable t) {
                //a clean yield end surfaces as retryable; the window question is measured on the reader, not here
                attemptFailure.set(t);
            }
        }, getClass().getSimpleName() + "_attempt");
        attempt.start();

        //wait for the pass to be genuinely in flight: its first published generation. Polled at 1 ms so the ask is
        //issued within a millisecond of that boundary rather than within fifty.
        boolean inFlight = false;
        for (int i = 0; i < 5000 && attempt.isAlive(); i++) {
            if (countPublished(lookup) >= 1) {
                inFlight = true;
                break;
            }
            FTimeUnit.MICROSECONDS.sleep(1000);
        }
        Assertions.checkTrue(inFlight,
                "the demand attempt never published a generation - this cell measured nothing");

        final AtomicBoolean readerLanded = new AtomicBoolean();
        final AtomicBoolean readerMidAttempt = new AtomicBoolean();
        final AtomicInteger readerAttemptsSeen = new AtomicInteger();
        final AtomicInteger readerPublishedAtLanding = new AtomicInteger();
        final AtomicLong readerWaitMillis = new AtomicLong(-1);
        final Thread reader = new Thread(() -> {
            final ILock readLock = table.getTableLock(KEY).readLock();
            final long t0 = FDateMillis.nowMillis();
            try {
                if (readLock.tryLock(READER_ASK)) {
                    readerLanded.set(true);
                    readerWaitMillis.set(FDateMillis.nowMillis() - t0);
                    readerMidAttempt.set(attemptBodyRunning.get());
                    readerAttemptsSeen.set(attempts.get());
                    readerPublishedAtLanding.set(countPublished(lookup));
                    readLock.unlock();
                }
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }, getClass().getSimpleName() + "_reader");
        reader.start();
        reader.join(READER_ASK.longValue(FTimeUnit.MILLISECONDS) + 5000);
        attempt.join(300000);

        final int published = countPublished(lookup);
        //UNIT, learned the hard way: countPublished counts MemoryFileSummary rows = SEGMENTS. A generation is
        //published every PUBLISH_SEGMENTS_PER_GENERATION (10) segments, so 1600 values -> 400 segments -> 40 publish
        //boundaries. Calling the 400 "generations" multiplied every derived cost figure by 10.
        final int boundaries = published / commitInterval;
        Assertions.checkFalse(attempt.isAlive(), "the demand attempt did not finish within its bound");
        Assertions.checkFalse(reader.isAlive(), "the reader thread did not resolve its ask");
        Assertions.checkTrue(published >= commitInterval,
                "the pass must cross a publish boundary for the window question to mean anything: published="
                        + published + " want>=" + commitInterval);
        Assertions.checkTrue(readerLanded.get(),
                "a competing reader never got the key's read side at all during a demand that published " + published
                        + " segments (reader asked for " + READER_ASK + ")");
        //the window the publish-then-yield EXISTS for: inside the running attempt, not only in the gap the retry
        //loop leaves between attempts
        Assertions.checkTrue(readerMidAttempt.get(),
                "the reader only landed outside the update body - the boundary yield is not releasing the demand"
                        + " frame's level of the table write lock (segments=" + published
                        + ", boundaries=" + boundaries
                        + ", segments when it landed=" + readerPublishedAtLanding.get()
                        + ", wait=" + readerWaitMillis.get() + " ms, attempts seen=" + readerAttemptsSeen.get()
                        + "): while ONE attempt runs, the demand frame's own write hold (hold count 2 -> 1 at the"
                        + " boundary) keeps the read side refused for the whole attempt");
    }

    private static int countPublished(final TimeSeriesLookupStorageCache<String, FDate> lookupTable) {
        final List<MemoryFileSummary> summaries = new ArrayList<>();
        try (ICloseableIterator<MemoryFileSummary> it = lookupTable.getMemoryFileLookupTable().range()) {
            Lists.toListWithoutHasNext(it, summaries);
        }
        return summaries.size();
    }

    /**
     * A demand-path updater over a real store: the body lands its values through the store's lazy update route, and the
     * write-lock wait is shortened so the fixture stays bounded without changing who holds the lock when.
     */
    @NotThreadSafe
    private final class TestUpdater extends ALazyDataUpdater<String, FDate> {

        private final ATimeSeriesDB<String, FDate> table;
        private final List<FDate> values;

        private TestUpdater(final ATimeSeriesDB<String, FDate> table, final List<FDate> values) {
            super(KEY);
            this.table = table;
            this.values = values;
        }

        @Override
        protected void innerMaybeUpdate(final String key) {
            attempts.incrementAndGet();
            attemptBodyRunning.set(true);
            try {
                try (TimeSeriesUpdaterResult result = doUpdate(values.get(values.size() - 1))) {
                    Assertions.checkNotNull(result);
                } catch (final IncompleteUpdateRetryableException e) {
                    //a clean end at a published boundary is retryable, not a failure of this cell
                    bodyFailure.set(e);
                }
            } finally {
                attemptBodyRunning.set(false);
            }
        }

        @Override
        protected Duration newUpdateAttemptWriteLockWait() {
            return ATTEMPT_WRITE_LOCK_WAIT;
        }

        @Override
        protected ANestedExecutor getNestedExecutor() {
            return nestedExecutor;
        }

        @Override
        protected ATimeSeriesDB<String, FDate> getTable() {
            return table;
        }

        @Override
        protected ICloseableIterable<? extends FDate> downloadElements(final String key, final FDate fromDate) {
            return WrapperCloseableIterable.maybeWrap(values);
        }

        @Override
        protected String getElementsName() {
            return "reader window values";
        }

        @Override
        protected FDate extractStartTime(final FDate element) {
            return element;
        }

        @Override
        protected FDate extractEndTime(final FDate element) {
            return element;
        }
    }

    private static List<FDate> newValues(final int count) {
        final List<FDate> values = new ArrayList<>();
        for (int day = 1; day <= count; day++) {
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

}
