package de.invesdwin.context.persistence.timeseriesdb.storage.memory.lookup;

import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummary;
import de.invesdwin.util.collections.iterable.ICloseableIterator;

public interface ITimeSeriesMemoryFileLookupTable {

    /**
     * Publishes the staged summaries and returns true when the publish rewrote the chain (or replaced its tail record) and
     * false when it appended a delta generation onto the existing chain.
     */
    boolean put(ICloseableIterator<MemoryFileSummary> summaries);

    ICloseableIterator<MemoryFileSummary> range();

    MemoryFileMetadata getMetadata();

    boolean isUpdatedIndexAvailable();

    int getCurrentIndexNumber();

}
