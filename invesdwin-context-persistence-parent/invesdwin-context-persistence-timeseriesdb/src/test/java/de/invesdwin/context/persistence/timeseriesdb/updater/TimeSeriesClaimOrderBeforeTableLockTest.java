package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicInteger;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import com.google.common.util.concurrent.CycleDetectingLockFactory.Policies;
import com.google.common.util.concurrent.CycleDetectingLockFactory.PotentialDeadlockException;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.ATimeSeriesDB;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummary;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ITimeSeriesUpdateProgress;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.collections.list.Lists;
import de.invesdwin.util.concurrent.graph.WaitForGraph;
import de.invesdwin.util.concurrent.lock.Locks;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLock;
import de.invesdwin.util.concurrent.loop.LoopInterruptedCheck;
import de.invesdwin.util.concurrent.lock.readwrite.IReentrantReadWriteLock;
import de.invesdwin.util.error.Throwables;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.math.decimal.scaled.Percent;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FDates;
import de.invesdwin.util.time.date.FTimeUnit;
import de.invesdwin.util.time.duration.Duration;

/**
 * The order in which one update attempt takes the key's cross-process claim and the key's table lock.
 * <p>
 * The claim must come first. The pass takes the table lock again from inside the claim (a nested segment init reads
 * the table under its own attempt, and every publish-then-yield re-acquires the write side), so an attempt that
 * claims from UNDER the write lock records both directions of the same lock identifier - the pair a detector-armed
 * live arm reported as `<key>/1/memory/update.progress.lock <-> ATimeSeriesDB_<key>_tableLock` (measured 2026-12-14
 * 02:03:29, on thread ChartView_LOADI: the chart view loader's own segment load, ERROR #00000007).
 * <p>
 * The order is also what an actual second updater of the same key pays: with the claim taken under the write lock, the
 * thread that loses the claim parks in {@code trackRemoteUpdate} while still HOLDING that write lock, and the claim
 * holder's read side then parks on it - an unbounded mutual wait between the two parties.
 */
@NotThreadSafe
public class TimeSeriesClaimOrderBeforeTableLockTest extends ATest {

    private static final int BATCH_FLUSH_INTERVAL = 4;
    private static final String KEY = "claimOrderKey";
    private static final Duration READ_WINDOW = new Duration(2, FTimeUnit.SECONDS);

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY,
                TimeSeriesClaimOrderBeforeTableLockTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    /**
     * A demand that loses the key's claim to a foreign holder must not be sitting on the key's table write lock while
     * it waits: the write lock stays free, the key's readers keep their window, and the attempt proceeds (and lands
     * its values) as soon as the claim is released.
     */
    @Test
    public void testLostClaimNeverWaitsOnTheTableWriteLock() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("claimOrder");
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
        //the probe below is only meaningful if the table hands out ONE lock per key (ATimeSeriesDB:57 key_tableLock)
        Assertions.assertThat(table.getTableLock(KEY)).isSameAs(table.getTableLock(KEY));

        final File updateLockFile = new File(lookup.getUpdateProgressFile().getAbsolutePath() + ".lock");
        final List<FDate> values = newValues(1, 12);
        final AtomicReference<Throwable> failure = new AtomicReference<>();
        final AtomicBoolean completed = new AtomicBoolean();

        final Thread demand = new Thread(() -> {
            try {
                newUpdater(table, KEY, WrapperCloseableIterable.maybeWrap(values), false).update().close();
                completed.set(true);
            } catch (final Throwable t) {
                failure.set(t);
            }
        }, getClass().getSimpleName() + "_demand");

        try (HeartbeatFileChannelLock foreignClaim = new HeartbeatFileChannelLock(updateLockFile) {
            @Override
            protected boolean isDeleteFileAfterUnlock() {
                //the fixture keeps the marker on disk: closing over the demand's own steal attempt is a different
                //race than the one this cell is about
                return false;
            }
        }) {
            Assertions.checkTrue(foreignClaim.tryLock(), "the fixture must hold the key's update claim");
            demand.start();

            //attest that this is really the lost-claim wait under test, before asserting anything about it
            final String graphKey = WaitForGraph.newKey(table.getName(), KEY);
            boolean witnessed = false;
            for (int i = 0; i < 100; i++) {
                if (WaitForGraph.describeAll().contains(graphKey)) {
                    witnessed = true;
                    break;
                }
                if (!demand.isAlive()) {
                    break;
                }
                FTimeUnit.MILLISECONDS.sleep(50);
            }
            Assertions.checkTrue(witnessed,
                    "the demand never reached the remote-claim wait - this cell measured nothing");

            //THE PROPERTY THE CLAIM-FIRST ORDER ESTABLISHES: a thread that lost the claim must not sit on the key's
            //table write lock while it waits for the foreign attempt. With the claim taken from under that write lock
            //both assertions below go red (the old order held it for the whole wait).
            final IReentrantReadWriteLock tableLock = table.getTableLock(KEY);
            Assertions.checkFalse(tableLock.writeLock().isLocked(),
                    "a demand that lost the claim holds the key's table write lock while it waits for the foreign"
                            + " attempt - the claim holder's read side can then never get through");
            final boolean readersWindow = tableLock.readLock().tryLock(READ_WINDOW);
            try {
                Assertions.checkTrue(readersWindow,
                        "the key's readers have no window while a demand waits on a foreign claim");
            } finally {
                if (readersWindow) {
                    tableLock.readLock().unlock();
                }
            }

            //the demand refuses on its own once it sees the claim is a live local one; it must not hang and must not
            //take over a key another holder owns
            demand.join(90000);
            Assertions.checkFalse(demand.isAlive(), "the lost-claim demand did not end within its refusal bound");
        }

        final Throwable demandFailure = failure.get();
        Assertions.checkFalse(completed.get(),
                "a demand that lost the claim must never run its own attempt over a live foreign holder");
        Assertions.checkNotNull(demandFailure, "the lost-claim demand ended without a verdict");
        Assertions.checkTrue(demandFailure.getClass().getSimpleName().contains("RetryLater"),
                "the lost-claim demand must end retryably, got: " + demandFailure);
        Assertions.assertThat(readValues(table, KEY)).as("the refused demand must not have mutated the store").isEmpty();
    }

    /**
     * The pair the cycle detector reported, reproduced deterministically instead of in a 12-minute live arm: with the
     * detector armed (Policies.THROW), an update attempt that crosses a publish-then-yield boundary commit records
     * claim -> table-write from inside its own pass. Pre-fix the attempt had already recorded table-write -> claim at
     * its start, so that second edge closed the cycle and the run threw; Guava books the edge from the set of locks
     * the thread holds, and a read/write lock's two sides are one node, so no second thread and no contention is
     * needed. Post-fix the only ordering ever recorded is claim -> table-write, which the factory has already
     * accepted, so the same pass lands every value.
     */
    @Test
    public void testDetectorArmedPassAcrossABoundaryCommitReportsNoPair() throws Exception {
        //armed BEFORE the locks exist: Locks consults the factory at lock-creation time (Locks.java:60-69)
        Locks.setCycleDetectingPolicy(Policies.THROW);
        try {
            final ATimeSeriesDB<String, FDate> table = newTable("claimOrderDetected");
            final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
            final int commitInterval = TimeSeriesUpdateTransaction.PUBLISH_SEGMENTS_PER_GENERATION;
            final int boundaryValues = commitInterval * BATCH_FLUSH_INTERVAL;
            //more than one boundary's worth: the attempt must reach a boundary commit, because that is where it
            //re-asks the table write lock while holding the claim
            final List<FDate> values = newValues(1, 2 * boundaryValues + BATCH_FLUSH_INTERVAL);

            final ATimeSeriesUpdater<String, FDate> updater = newUpdater(table, KEY,
                    WrapperCloseableIterable.maybeWrap(values), false);
            Throwable failure = null;
            try (TimeSeriesUpdaterResult result = updater.update()) {
                Assertions.checkNotNull(result);
            } catch (final Throwable t) {
                failure = t;
            }
            //the pass must really have crossed a boundary, otherwise the absence of a report means nothing
            Assertions.checkTrue(readPublishedSummaries(lookup).size() >= commitInterval,
                    "the attempt never reached a boundary commit - the detector was never given the second edge:"
                            + " published=" + readPublishedSummaries(lookup).size() + " want>=" + commitInterval);
            if (failure != null) {
                final Throwable cycle = Throwables.getCauseByType(failure, PotentialDeadlockException.class);
                Assertions.checkNull(cycle,
                        "the update attempt reports a claim/table lock cycle: " + failure.getMessage());
                throw new AssertionError("the armed-detector pass failed without a cycle report: " + failure);
            }
            Assertions.checkEquals(values.size(), readValues(table, KEY).size(),
                    "the attempt must land every value once the ordering is consistent");
        } finally {
            //the factory is JVM-static: leaving THROW armed would change every later cell in this fork
            Locks.setCycleDetectingPolicy(Policies.DISABLED);
        }
    }

    /**
     * The remote-claim polling loop samples the local claim-file predicate exactly once per polling iteration, and the
     * cycle-diagnostic/clock branch reuses that iteration value instead of re-reading the claim file.
     */
    @Test
    public void claimFilePredicateEvaluatedOncePerPollingIteration() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("claimEvaluationCount");
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
        final File updateLockFile = new File(lookup.getUpdateProgressFile().getAbsolutePath() + ".lock");
        final AtomicInteger evaluations = new AtomicInteger();
        final AtomicInteger iterations = new AtomicInteger();
        ATimeSeriesUpdater.setClaimEvaluationTrace(evaluations);
        ATimeSeriesUpdater.setClaimIterationTrace(iterations);
        try (HeartbeatFileChannelLock foreignClaim = new HeartbeatFileChannelLock(updateLockFile)) {
            Assertions.checkTrue(foreignClaim.tryLock(), "the fixture must hold the foreign update claim");
            final ATimeSeriesUpdater<String, FDate> updater = newUpdaterWithFastPoll(table, KEY,
                    WrapperCloseableIterable.maybeWrap(newValues(1, 4)), false);
            Throwable failure = null;
            try {
                updater.update().close();
            } catch (final Throwable t) {
                failure = t;
            }
            Assertions.checkNotNull(failure, "the claim owner must refuse the foreign demand retryably");
            Assertions.checkTrue(failure.getClass().getSimpleName().contains("RetryLater"),
                    "expected retry-later refusal, got: " + failure);
            Assertions.assertThat(iterations.get()).as("poll loop must have iterated").isGreaterThan(0);
            Assertions.assertThat(evaluations.get())
                    .as("one claim-file evaluation per polling iteration, including the clock-triggered refusal")
                    .isEqualTo(iterations.get());
        } finally {
            ATimeSeriesUpdater.setClaimEvaluationTrace(null);
            ATimeSeriesUpdater.setClaimIterationTrace(null);
        }
    }

    private ATimeSeriesUpdater<String, FDate> newUpdaterWithFastPoll(final ATimeSeriesDB<String, FDate> table,
            final String key, final ICloseableIterable<? extends FDate> source, final boolean parallel) {
        return new ATimeSeriesUpdater<String, FDate>(key, table) {

            @Override
            protected LoopInterruptedCheck newLoopInterruptedCheck() {
                return new LoopInterruptedCheck(new Duration(1, FTimeUnit.MILLISECONDS));
            }

            @Override
            protected ICloseableIterable<? extends FDate> getSource(final FDate updateFrom) {
                return source;
            }

            @Override
            protected boolean shouldWriteInParallel() {
                return parallel;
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

    private static List<MemoryFileSummary> readPublishedSummaries(
            final TimeSeriesLookupStorageCache<String, FDate> lookupTable) {
        final List<MemoryFileSummary> summaries = new ArrayList<>();
        try (ICloseableIterator<MemoryFileSummary> it = lookupTable.getMemoryFileLookupTable().range()) {
            Lists.toListWithoutHasNext(it, summaries);
        }
        return summaries;
    }

    private static List<FDate> newValues(final int fromDay, final int toDay) {
        final List<FDate> values = new ArrayList<>();
        for (int day = fromDay; day <= toDay; day++) {
            values.add(FDateBuilder.newDate(2020, 1, 1).addDays(day));
        }
        return values;
    }

    private static List<FDate> readValues(final ATimeSeriesDB<String, FDate> table, final String key) {
        final List<FDate> values = new ArrayList<>();
        try (ICloseableIterator<FDate> it = table.rangeValues(key, FDates.MIN_DATE, FDates.MAX_DATE).iterator()) {
            Lists.toListWithoutHasNext(it, values);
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

    private ATimeSeriesUpdater<String, FDate> newUpdater(final ATimeSeriesDB<String, FDate> table, final String key,
            final ICloseableIterable<? extends FDate> source, final boolean parallel) {
        return new ATimeSeriesUpdater<String, FDate>(key, table) {

            @Override
            protected ICloseableIterable<? extends FDate> getSource(final FDate updateFrom) {
                return source;
            }

            @Override
            protected boolean shouldWriteInParallel() {
                return parallel;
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
