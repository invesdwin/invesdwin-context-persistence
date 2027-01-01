package de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.data;

import java.io.File;
import java.io.IOException;

import javax.annotation.concurrent.Immutable;

import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.ITimeSeriesDirectoryHashKeyVersion;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.Objects;

@Immutable
public class TimeSeriesDirectoryHashKeyVersionData implements ITimeSeriesDirectoryHashKeyVersionData {

    private final ITimeSeriesDirectoryHashKeyVersion parent;
    private final String dataId;
    private volatile File directoryHashKeyVersionDataShared;
    private volatile File directoryHashKeyVersionDataPerNode;
    private volatile int version;

    public TimeSeriesDirectoryHashKeyVersionData(final ITimeSeriesDirectoryHashKeyVersion parent, final String dataId) {
        this.parent = parent;
        this.dataId = dataId;
        this.version = parent.getVersion();
    }

    @Override
    public ITimeSeriesDirectoryHashKeyVersion getParent() {
        return parent;
    }

    @Override
    public String getDataId() {
        return dataId;
    }

    @Override
    public File getDirectoryHashKeyVersionDataShared() {
        maybeReset();
        File copy = directoryHashKeyVersionDataShared;
        if (copy == null) {
            synchronized (this) {
                maybeReset();
                copy = directoryHashKeyVersionDataShared;
                if (copy == null) {
                    copy = new File(parent.getDirectoryHashKeyVersionShared(), dataId);
                    try {
                        Files.forceMkdir(copy);
                    } catch (final IOException e) {
                        throw new RuntimeException(e);
                    }
                    directoryHashKeyVersionDataShared = copy;
                }
            }
        }
        return copy;
    }

    @Override
    public File getDirectoryHashKeyVersionDataPerNode() {
        maybeReset();
        File copy = directoryHashKeyVersionDataPerNode;
        if (copy == null) {
            synchronized (this) {
                maybeReset();
                copy = directoryHashKeyVersionDataPerNode;
                if (copy == null) {
                    copy = new File(parent.getDirectoryHashKeyVersionPerNode(), dataId);
                    try {
                        Files.forceMkdir(copy);
                    } catch (final IOException e) {
                        throw new RuntimeException(e);
                    }
                    directoryHashKeyVersionDataPerNode = copy;
                }
            }
        }
        return copy;
    }

    private void maybeReset() {
        if (version != parent.getVersion()) {
            synchronized (this) {
                if (version != parent.getVersion()) {
                    directoryHashKeyVersionDataShared = null;
                    directoryHashKeyVersionDataPerNode = null;
                    version = parent.getVersion();
                }
            }
        }
    }

    @Override
    public String toString() {
        return Objects.toStringHelper(this).add("dataId", dataId).with(parent).toString();
    }

}
