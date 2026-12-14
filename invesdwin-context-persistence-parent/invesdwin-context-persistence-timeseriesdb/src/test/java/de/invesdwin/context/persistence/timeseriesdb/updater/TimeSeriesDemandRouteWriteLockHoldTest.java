package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import com.google.common.util.concurrent.CycleDetectingLockFactory.Policies;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.ATimeSeriesDB;
import de.invesdwin.context.persistence.timeseriesdb.IncompleteUpdateRetryableException;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ITimeSeriesUpdateProgress;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.concurrent.Executors;
import de.invesdwin.util.concurrent.WrappedExecutorService;
import de.invesdwin.util.concurrent.nested.ANestedExecutor;
import de.invesdwin.util.concurrent.lock.Locks;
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
 * boundary: the demand layer now holds the key's attempt CLAIM before it ever asks the table write lock
 * (TimeSeriesAttemptClaim), and the updater adopts that claim instead of asking its own, so every acquisition on this
 * route reads claim -&gt; table. The lease's chain release stays for the nesting the store still has elsewhere, e.g. the
 * segment-init route holding the segment-keyed table lock across a nested attempt - and the hold count it needs is not
 * missing after all: IReentrantWriteLock.getHoldCount() exists, the lease just used to carry the narrower ILock handle.
 * <p>
 * If this cell ever reports a cycle, the reordering is no longer sufficient on its own: something has started taking
 * a second table lock identity inside the attempt.
 */
@NotThreadSafe
public class TimeSeriesDemandRouteWriteLockHoldTest extends ATest {

    private static final int BATCH_FLUSH_INTERVAL = 4;
    private static final String KEY = "demandRouteKey";

    private File baseDirectory;
    private ANestedExecutor nestedExecutor;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY,
                TimeSeriesDemandRouteWriteLockHoldTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
        nestedExecutor = new ANestedExecutor("demandRouteHoldTest") {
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

    /**
     * The demand route, driven the way the application drives it, with the cycle detector armed. Before the claim
     * moved up to the frame, this shape reported the pair in both directions - {@code table -> claim} from the frame
     * holding the table write lock across the attempt while the attempt asked its claim, and {@code claim -> table}
     * from the publish-then-yield taking the chain back - and the pass aborted retryably. With the frame claiming
     * first, the route must complete with no cycle at all.
     */
    @Test
    public void testTheDemandRouteReportsNoPairWhenDetectionIsArmed() throws Exception {
        Locks.setCycleDetectingPolicy(Policies.THROW);
        Throwable failure = null;
        try {
            final ATimeSeriesDB<String, FDate> table = newTable("demandRouteClaimFirst");
            final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
            final int commitInterval = TimeSeriesUpdateTransaction.PUBLISH_SEGMENTS_PER_GENERATION;
            final List<FDate> values = newValues(1, 2 * commitInterval * BATCH_FLUSH_INTERVAL + BATCH_FLUSH_INTERVAL);
            final DemandUpdater updater = new DemandUpdater(table, values, WrapperCloseableIterable.maybeWrap(values));
            try {
                updater.maybeUpdate(true);
            } catch (final Throwable t) {
                failure = t;
            }
            Assertions.checkTrue(readPublished(lookup) >= commitInterval,
                    "the demand attempt never crossed a publish boundary - the probe proved nothing: published="
                            + readPublished(lookup));
        } finally {
            Locks.setCycleDetectingPolicy(Policies.DISABLED);
        }
        Assertions.checkNull(failure, "the demand-shaped attempt must complete under an armed detector, got: "
                + failure);
    }

    /** The demand layer over a fixed source: {@code innerMaybeUpdate} is exactly what a derived cache does. */
    @NotThreadSafe
    private final class DemandUpdater extends ALazyDataUpdater<String, FDate> {

        private final ATimeSeriesDB<String, FDate> table;
        private final List<FDate> valueList;
        private final ICloseableIterable<? extends FDate> values;

        private DemandUpdater(final ATimeSeriesDB<String, FDate> table, final List<FDate> valueList,
                final ICloseableIterable<? extends FDate> values) {
            super(KEY);
            this.table = table;
            this.valueList = valueList;
            this.values = values;
        }

        @Override
        protected void innerMaybeUpdate(final String key) {
            try (TimeSeriesUpdaterResult result = doUpdate(valueList.get(valueList.size() - 1))) {
                Assertions.checkNotNull(result);
            } catch (final IncompleteUpdateRetryableException e) {
                throw new RuntimeException(e);
            }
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
            return values;
        }

        @Override
        protected String getElementsName() {
            return "demand route values";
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
