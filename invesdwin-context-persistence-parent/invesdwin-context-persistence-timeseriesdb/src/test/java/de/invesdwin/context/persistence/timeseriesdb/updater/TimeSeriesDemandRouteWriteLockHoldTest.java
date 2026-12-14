package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import com.google.common.util.concurrent.CycleDetectingLockFactory.Policies;
import com.google.common.util.concurrent.CycleDetectingLockFactory.PotentialDeadlockException;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.ATimeSeriesDB;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ITimeSeriesUpdateProgress;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.concurrent.lock.ILock;
import de.invesdwin.util.concurrent.lock.Locks;
import de.invesdwin.util.error.Throwables;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.math.decimal.scaled.Percent;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;

/**
 * The demand route's write-lock hold does not re-create the claim/table cycle that the reordering in
 * ATimeSeriesUpdater.update() removed.
 * <p>
 * A demand layer reaches the updater while already holding the key's table write lock - that is exactly what
 * ALazyDataUpdater.runUpdateAttemptUnderWriteLock does for the whole attempt. (The segment-init route is NOT an
 * instance of this shape: ASegmentedTimeSeriesLookupStorageCache:500-544 holds
 * segmentedTable.getTableLock(segmentedKey), a SEGMENT-keyed lock object, while this lock is the per-key
 * ATimeSeriesDB.getTableLock(key) - two identities, so a cycle or a window statement about one does not transfer to
 * the other.)
 * The attempt yields that write lock at every publish boundary and re-asks it while holding its cross-process
 * claim, so this is the shape in which a claim -> table edge could still pair against a table -> claim edge.
 * Measured 2026-12-14, with the detector armed: no PotentialDeadlockException is reported, and the attempt lands
 * every value - because the demand frame still holds the write side, the re-acquire is by the current thread, and
 * Guava's CycleDetectingLockFactory records no edge for a lock the thread already holds
 * (isAcquiredByCurrentThread on a read/write lock is isWriteLockedByCurrentThread() || readHoldCount > 0).
 * <p>
 * The same hold is why the publish-then-yield opens NO reader window on this route: one unlock takes the reentrant
 * count 2 -> 1, the lock stays owned, and the re-acquire succeeds without waiting. Measured with the saved
 * discriminator (~/claude-scratch/20261214-edge-residual/evidence/LazyDataUpdaterReaderWindowTest.java): across 400
 * publish boundaries a competing reader of the same key never landed inside the update body. That is not fixed here
 * on purpose - the frame's hold is also what keeps the derived caches' reload WIPE exclusive: innerMaybeUpdate calls
 * ATimeSeriesDB.deleteRange (DetrendTimeBarsCache:263 and its siblings), and deleteRange asks the write lock with a
 * ZERO-wait tryLock and, on refusal, logs an Err record and forces the delete anyway (ATimeSeriesDB:427-438).
 * Releasing the frame before the body therefore lets a wipe land on a key a reader is holding, which is the shape
 * DetrendTimeBarsCache:218-224 already refuses for. A correct fix releases the WHOLE reentrant chain at the
 * boundary, which needs a hold-count accessor that ILock does not have (ILock.java exposes only
 * isHeldByCurrentThread) - so it is a util-side prerequisite, not a rider on this lane.
 * <p>
 * If this cell ever reports a cycle, the reordering is no longer sufficient on its own: something has started taking
 * a second table lock identity inside the attempt.
 */
@NotThreadSafe
public class TimeSeriesDemandRouteWriteLockHoldTest extends ATest {

    private static final int BATCH_FLUSH_INTERVAL = 4;
    private static final String KEY = "demandRouteKey";

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY,
                TimeSeriesDemandRouteWriteLockHoldTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    @Test
    public void testDemandRouteHoldingTheTableWriteLockReportsNoPair() throws Exception {
        Locks.setCycleDetectingPolicy(Policies.THROW);
        try {
            final ATimeSeriesDB<String, FDate> table = newTable("demandRouteHold");
            final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
            final int commitInterval = TimeSeriesUpdateTransaction.PUBLISH_SEGMENTS_PER_GENERATION;
            final List<FDate> values = newValues(1, 2 * commitInterval * BATCH_FLUSH_INTERVAL + BATCH_FLUSH_INTERVAL);

            //the demand shape: the caller holds the key's table write lock across the whole attempt
            final ILock writeLock = table.getTableLock(KEY).writeLock();
            Assertions.checkTrue(writeLock.tryLock(), "the probe must hold the key's table write lock");
            Throwable failure = null;
            try {
                final ATimeSeriesUpdater<String, FDate> updater = newUpdater(table, KEY,
                        WrapperCloseableIterable.maybeWrap(values), false);
                try (TimeSeriesUpdaterResult result = updater.update()) {
                    Assertions.checkNotNull(result);
                } catch (final Throwable t) {
                    failure = t;
                }
                //attest the pass really crossed a boundary commit: that is where the attempt releases and
                //re-asks the write lock the demand frame is still holding
                Assertions.checkTrue(readPublished(lookup) >= 1,
                        "the attempt never crossed a boundary commit - the probe proved nothing");
            } finally {
                writeLock.unlock();
            }

            final Throwable cycle = failure == null ? null
                    : Throwables.getCauseByType(failure, PotentialDeadlockException.class);
            Assertions.checkNull(failure, "the demand-shaped attempt must complete, got: " + failure);
            Assertions.checkNull(cycle, "the demand route reports a claim/table cycle: " + failure);
            Assertions.checkEquals(values.size(), readValues(table, KEY).size(),
                    "the attempt under a held write lock must land every value exactly once");
                        Assertions.checkNull(cycle, "the demand route still reports a claim/table cycle: " + failure);
        } finally {
            Locks.setCycleDetectingPolicy(Policies.DISABLED);
        }
    }

    private static List<FDate> readValues(final ATimeSeriesDB<String, FDate> table, final String key) {
        final List<FDate> values = new ArrayList<>();
        try (de.invesdwin.util.collections.iterable.ICloseableIterator<FDate> it = table.rangeValues(key,
                de.invesdwin.util.time.date.FDates.MIN_DATE, de.invesdwin.util.time.date.FDates.MAX_DATE).iterator()) {
            while (it.hasNext()) {
                values.add(it.next());
            }
        }
        return values;
    }

    private static int readPublished(
            final TimeSeriesLookupStorageCache<String, FDate> lookupTable) {
        try (de.invesdwin.util.collections.iterable.ICloseableIterator<
                de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummary> it = lookupTable
                        .getMemoryFileLookupTable().range()) {
            int n = 0;
            while (it.hasNext()) {
                it.next();
                n++;
            }
            return n;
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
