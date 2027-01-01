package de.invesdwin.context.persistence.timeseriesdb.segmented;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.segmented.finder.HistoricalCacheSegmentFinder;
import de.invesdwin.context.persistence.timeseriesdb.segmented.finder.ISegmentFinder;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.EmptyCloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.list.Lists;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.duration.Duration;
import de.invesdwin.util.time.date.FTimeUnit;

//CHECKSTYLE:OFF
@NotThreadSafe
public class EmptySegmentedQueryTest {
    //CHECKSTYLE:ON

    @Test
    public void emptyStoreQueriesReturnEmptyInsteadOfDereferencingNullBounds() {
        final EmptySegmentedDB db = new EmptySegmentedDB();
        final FDate from = new FDate(2L, 0);
        final FDate to = new FDate(4L, 0);
        Assertions.assertThat(Lists.toListWithoutHasNext(db.rangeValues("empty", from, to))).isEmpty();
        Assertions.assertThat(Lists.toListWithoutHasNext(db.rangeReverseValues("empty", from, to))).isEmpty();
        Assertions.assertThat(db.getPreviousValue("empty", to, 1)).isNull();
        Assertions.assertThat(db.getLatestValue("empty", from)).isNull();
        Assertions.assertThat(db.getLatestValueIndex("empty", from)).isEqualTo(-1L);
    }

    private static final class EmptySegmentedDB extends ASegmentedTimeSeriesDB<String, FDate> {
        private final ISegmentFinder segmentFinder;

        private EmptySegmentedDB() {
            super("empty-segmented-query-cell");
            this.segmentFinder = new HistoricalCacheSegmentFinder(
                    PeriodicalSegmentFinder.newCache(new Duration(2, FTimeUnit.YEARS), false), null);
        }

        @Override
        protected String getElementsName() {
            return "empty-segmented-query-cell";
        }

        @Override
        protected ICloseableIterable<? extends FDate> downloadSegmentElements(final SegmentedKey<String> segmentedKey) {
            return EmptyCloseableIterable.getInstance();
        }

        @Override
        public ISegmentFinder getSegmentFinder(final String key) {
            return segmentFinder;
        }

        @Override
        protected ISerde<FDate> newValueSerde() {
            return FDateSerde.GET;
        }

        @Override
        protected Integer newValueFixedLength() {
            return FDateSerde.FIXED_LENGTH;
        }

        @Override
        public String innerHashKeyToString(final String key) {
            return key;
        }

        @Override
        public ITimeSeriesBaseDirectory getBaseDirectory() {
            return new TimeSeriesBaseDirectory(ContextProperties.TEMP_DIRECTORY);
        }

        @Override
        public FDate extractStartTime(final FDate value) {
            return value;
        }

        @Override
        public FDate extractEndTime(final FDate value) {
            return value;
        }

        @Override
        public FDate getFirstAvailableHistoricalSegmentFrom(final String key) {
            return null;
        }

        @Override
        public FDate getLastAvailableHistoricalSegmentTo(final String key, final FDate updateTo) {
            return null;
        }
    }
}
