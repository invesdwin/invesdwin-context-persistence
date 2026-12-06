package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.io.File;
import java.util.ArrayList;
import java.util.List;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.ATimeSeriesDB;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ITimeSeriesUpdateProgress;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.math.decimal.scaled.Percent;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FDates;

/**
 * What a SILENT supply does to the redo of an {@code '_incomplete_'} tail, for the two kinds of value a store holds.
 * <p>
 * The existing {@code TimeSeriesRedoCoverageTest} pins the redo's contract while the source still serves the range -
 * the dropped tail position is re-asked, a hole further along is reported, a resume over a completed boundary loses
 * nothing. The arm nobody pinned is the one a live caching service actually meets when its feed is healthy but has
 * nothing in the window: the source answers nothing at all. Measured, that costs one published record per redo pass -
 * {@code newUpdateTransaction(true)} removes the last value of the incomplete shard before staging it
 * (TimeSeriesLookupStorageCache:1338-1344, "remove last value because it might be an incomplete bar") and expects the
 * source to answer that position again, so with a silent source the republished chain is one record shorter and the
 * frontier has moved BACKWARD while {@code isEmptyOrInconsistent()} still answers false. At production segment sizes
 * the branch repeats every pass: measured on a caching service, eight silent passes lost eight values (60 -> 53).
 * <p>
 * For a period-valued store that drop is defensible - the last record can be a bar whose window has not closed - and
 * the default keeps it, pinned by the first cell. A point-valued store (ticks, trades) has no half-written records,
 * so those callers take the {@code redoDropsLastValue()} opt-out; the other two cells pin that the opt-out loses
 * nothing to a silent supply and still appends what the source really answers.
 */
@NotThreadSafe
public class TimeSeriesSilentSupplyRedoTest extends ATest {

    private static final int BATCH_FLUSH_INTERVAL = 4;
    private static final String KEY = "silentSupplyKey";

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY,
                TimeSeriesSilentSupplyRedoTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    /**
     * The default (period-valued) policy, pinned so the opt-out below cannot be mistaken for a global change: a silent
     * supply does cost the tail record, the frontier recedes, and the store reports itself sound while it happens.
     */
    @Test
    public void theDefaultRedoStillDropsTheTailValueWhenTheSupplyIsSilent() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("silentSupplyDefault");
        newUpdater(table, newValues(1, 10), true).update().close();
        final long seeded = count(table);
        Assertions.assertThat(seeded).as("the seeding pass publishes its ten values").isEqualTo(10);
        final FDate frontierBefore = table.getLatestValueKey(KEY, FDates.MAX_DATE);

        final ATimeSeriesUpdater<String, FDate> silent = newUpdater(table, new ArrayList<FDate>(), true);
        silent.update().close();

        Assertions.assertThat(count(table))
                .as("the default redo drops the tail position a silent source cannot re-answer")
                .isEqualTo(seeded - 1);
        Assertions.assertThat(table.getLatestValueKey(KEY, FDates.MAX_DATE))
                .as("and the published frontier moves backward").isBefore(frontierBefore);
        Assertions.assertThat(silent.getLastRedoCoverageGap()).as("the loss is at least named").isNotNull();
        Assertions.checkFalse(table.getLookupTableCache(KEY).isEmptyOrInconsistent(),
                "the store reports itself sound while it loses content to supply silence - no consistency check "
                        + "catches this class of loss");
    }

    /**
     * The point-valued opt-out: every record of the shard is re-staged and the source is asked strictly above the last
     * one, so a silent supply - repeated - leaves the chain exactly as it was.
     */
    @Test
    public void aPointValuedStoreKeepsEveryRecordThroughASilentRedo() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("silentSupplyKept");
        newUpdater(table, newValues(1, 10), false).update().close();
        final long seeded = count(table);
        final FDate frontierBefore = table.getLatestValueKey(KEY, FDates.MAX_DATE);
        Assertions.assertThat(seeded).as("the seeding pass publishes its ten values").isEqualTo(10);

        for (int pass = 1; pass <= 3; pass++) {
            final ATimeSeriesUpdater<String, FDate> silent = newUpdater(table, new ArrayList<FDate>(), false);
            silent.update().close();
            Assertions.assertThat(count(table)).as("pass " + pass + " leaves a point-valued chain intact")
                    .isEqualTo(seeded);
            Assertions.assertThat(table.getLatestValueKey(KEY, FDates.MAX_DATE))
                    .as("pass " + pass + " leaves the frontier alone").isEqualTo(frontierBefore);
            Assertions.assertThat(silent.getLastRedoCoverageGap())
                    .as("pass " + pass + " has no gap to report - nothing was dropped").isNull();
        }
    }

    /**
     * The opt-out must not turn the store into a read-only one: a source that answers above the frontier still appends,
     * and a generous source that re-offers values the chain already holds does not duplicate them.
     */
    @Test
    public void aPointValuedStoreStillAppendsWhatTheSourceAnswersAfterTheFrontier() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("silentSupplyAppend");
        newUpdater(table, newValues(1, 10), false).update().close();
        final long seeded = count(table);
        Assertions.assertThat(seeded).as("seeded chain").isEqualTo(10);

        newUpdater(table, newValues(1, 13), false).update().close();
        Assertions.assertThat(count(table)).as("values at or below the frontier are not written twice")
                .isEqualTo(seeded + 3);
        Assertions.assertThat(table.getLatestValueKey(KEY, FDates.MAX_DATE))
                .as("the frontier advances to the newly answered value")
                .isEqualTo(FDateBuilder.newDate(2020, 1, 14));

        newUpdater(table, new ArrayList<FDate>(), false).update().close();
        Assertions.assertThat(count(table)).as("a silent pass after a growing pass still loses nothing")
                .isEqualTo(seeded + 3);
    }

    // ---- fixture (same shape as TimeSeriesPublishedChainHighWaterGuardTest) ----------------------------------

    private static long count(final ATimeSeriesDB<String, FDate> table) {
        return table.size(KEY, FDates.MIN_DATE, FDates.MAX_DATE);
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
            final List<FDate> values, final boolean redoDropsLastValue) {
        return new ATimeSeriesUpdater<String, FDate>(KEY, table) {

            @Override
            protected boolean redoDropsLastValue() {
                return redoDropsLastValue;
            }

            @Override
            protected ICloseableIterable<? extends FDate> getSource(final FDate updateFrom) {
                return WrapperCloseableIterable.maybeWrap(values);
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
