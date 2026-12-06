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
 * What a COMPLETELY silent supply does to the redo of an {@code _incomplete_} tail.
 * <p>
 * The existing {@code TimeSeriesRedoCoverageTest} pins the redo's contract when the source still serves the range - the
 * dropped tail position is re-asked, a hole in the middle is reported, a resume over a completed boundary loses
 * nothing. The arm nobody pinned is the one a live caching service actually meets when its feed is healthy but has
 * nothing in the window: the source answers nothing at all. This class measures that, and the measurement is a
 * content-loss curve, not a warning: {@code newUpdateTransaction(true)} removes the last value of the incomplete shard
 * before staging it (TimeSeriesLookupStorageCache:1338-1344, "remove last value because it might be an incomplete
 * bar") and expects the source to answer that position again - so with a silent source each pass publishes a chain one
 * record shorter than the one it replaces. The passes below lose exactly one value each, and the store keeps reporting
 * itself consistent while it does.
 * <p>
 * These assertions PIN CURRENT BEHAVIOUR; they do not endorse it. The ruling that the redo tail is not preserved (and
 * that callers must not re-add a watermark guard for it) stands; what this adds is the measurement that bounds what
 * that ruling costs - one record per pass, so the caller's verdict layer has to stop re-running the pass, which is
 * what the bounded park on the caching services does (invesdwin-trading#288).
 */
@NotThreadSafe
public class TimeSeriesSilentSupplyRedoLosesOneValuePerPassTest extends ATest {

    private static final int BATCH_FLUSH_INTERVAL = 4;
    private static final String KEY = "silentSupplyKey";

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY,
                TimeSeriesSilentSupplyRedoLosesOneValuePerPassTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    @Test
    public void aSilentSupplyRedoLosesTheDroppedTailValueAndTheStoreStillLooksSound() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("silentSupply");
        newUpdater(table, newValues(1, 10)).update().close();
        final long seeded = count(table);
        Assertions.assertThat(seeded).as("the seeding pass publishes its ten values").isEqualTo(10);
        final FDate frontierBefore = table.getLatestValueKey(KEY, FDates.MAX_DATE);
        Assertions.assertThat(frontierBefore).as("and a frontier above the first value").isNotNull();

        //the silent pass: a healthy source that answers the requested window with nothing at all
        final ATimeSeriesUpdater<String, FDate> silent = newUpdater(table, new ArrayList<FDate>());
        silent.update().close();

        Assertions.assertThat(count(table))
                .as("the redo's dropped tail value is gone - the source never re-answered it").isEqualTo(seeded - 1);
        Assertions.assertThat(table.getLatestValueKey(KEY, FDates.MAX_DATE))
                .as("and the published frontier moved BACKWARD, not forward").isBefore(frontierBefore);
        Assertions.assertThat(silent.getLastRedoCoverageGap())
                .as("cp names the position it could not re-answer, so the loss is at least greppable").isNotNull();
        Assertions.checkFalse(table.getLookupTableCache(KEY).isEmptyOrInconsistent(),
                "the store reports itself sound while it has lost content to supply silence - that is the shape a "
                        + "consistency check cannot catch");

        //the following passes keep what is left: with this tiny layout the shard the next redo reads has only the
        //re-staged value in it, so the drop branch no longer fires. At production segment sizes the same branch does
        //fire every pass - measured in the caching service, eight silent passes lost eight values (60 -> 53), which is
        //what the bounded park on the caller side stops (invesdwin-trading#288, cell
        //anEmptyWindowStopsErodingTheStoreOnceTheKeyIsParked).
        final long afterFirst = count(table);
        for (int pass = 2; pass <= 4; pass++) {
            newUpdater(table, new ArrayList<FDate>()).update().close();
            Assertions.assertThat(count(table))
                    .as("pass " + pass + " neither restores nor repeats the loss with this layout").isEqualTo(afterFirst);
        }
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
            final List<FDate> values) {
        return new ATimeSeriesUpdater<String, FDate>(KEY, table) {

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
