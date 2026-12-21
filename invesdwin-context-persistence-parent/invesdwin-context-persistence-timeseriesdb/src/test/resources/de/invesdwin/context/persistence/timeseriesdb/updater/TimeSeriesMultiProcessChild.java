import java.io.File;
import java.io.IOException;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.List;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.ATimeSeriesDB;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.updater.ATimeSeriesUpdater;
import de.invesdwin.context.persistence.timeseriesdb.updater.TimeSeriesUpdaterResult;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ITimeSeriesUpdateProgress;
import de.invesdwin.instrument.DynamicInstrumentationProperties;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLock;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLockRegistry;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.math.decimal.scaled.Percent;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.millis.FDateMillis;
import de.invesdwin.util.time.date.timezone.FTimeZone;

/**
 * Child-JVM fixture for the multi-process cells in TimeSeriesMultiProcessTest. It is launched as a single-file source
 * program with this module's test classpath so it drives the same production types as the parent JVM.
 * <p>
 * Modes:
 * <ul>
 * <li>write: run a real ATimeSeriesUpdater on table/key/values, pause in the first onFlush until continueFlag exists,
 *   then publish and exit. Writes infoFile (owner, pid, host) at startup and doneFile/errorFile at the end.</li>
 * <li>reset: construct the same table and call deleteRange(key), creating the next version directory.</li>
 * <li>holdLease: open the table lookup and keep its version lease (and heartbeat file) until stopFlag exists.</li>
 * <li>holdLock: hold the given file with HeartbeatFileChannelLock until stopFlag exists, then close it.</li>
 * </ul>
 */
public final class TimeSeriesMultiProcessChild {

    private static final int BATCH_FLUSH_INTERVAL = 4;

    private TimeSeriesMultiProcessChild() {}

    public static void main(final String[] args) {
        ContextProperties.getHomeDataDirectory();
        try {
            final String mode = args[0];
            if ("write".equals(mode)) {
                runWrite(args);
            } else if ("reset".equals(mode)) {
                runReset(args);
            } else if ("holdLease".equals(mode)) {
                runHoldLease(args);
            } else if ("holdLock".equals(mode)) {
                runHoldLock(args);
            } else {
                throw new IllegalArgumentException("unknown mode: " + mode);
            }
        } catch (final Throwable t) {
            t.printStackTrace();
            System.exit(2);
        }
    }

    private static void runWrite(final String[] args) {
        final String tableName = args[1];
        final File baseDirectory = new File(args[2]);
        final String key = args[3];
        final int fromIndex = Integer.parseInt(args[4]);
        final int toIndex = Integer.parseInt(args[5]);
        final File readyFlag = new File(args[6]);
        final File continueFlag = new File(args[7]);
        final String infoFile = args[8];
        final File doneFlag = new File(args[9]);
        final File errorFlag = new File(args[10]);
        try {
            writeInfo(infoFile);
            final List<FDate> values = newValues(fromIndex, toIndex);
            final ATimeSeriesDB<String, FDate> table = newTable(tableName, baseDirectory);
            final ATimeSeriesUpdater<String, FDate> updater = new ATimeSeriesUpdater<String, FDate>(key, table) {

                private boolean paused;

                @Override
                protected ICloseableIterable<? extends FDate> getSource(final FDate updateFrom) {
                    return WrapperCloseableIterable.maybeWrap(values);
                }

                @Override
                protected boolean shouldWriteInParallel() {
                    return false;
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
                protected void onFlush(final ITimeSeriesUpdateProgress relativeProgress, final long flushIndex) {
                    if (!paused) {
                        paused = true;
                        writeText(readyFlag, "flush=" + flushIndex);
                        waitForFile(continueFlag, 60000L);
                    }
                }

                @Override
                public Percent getProgress(final FDate minTime, final FDate maxTime) {
                    return null;
                }
            };
            final TimeSeriesUpdaterResult result = updater.update();
            result.close();
            writeText(doneFlag, "done");
        } catch (final Throwable t) {
            writeError(errorFlag, t);
        }
    }

    private static void runReset(final String[] args) {
        final String tableName = args[1];
        final File baseDirectory = new File(args[2]);
        final String key = args[3];
        final File doneFlag = new File(args[4]);
        final File errorFlag = new File(args[5]);
        try {
            final ATimeSeriesDB<String, FDate> table = newTable(tableName, baseDirectory);
            table.deleteRange(key);
            writeText(doneFlag, "done");
        } catch (final Throwable t) {
            writeError(errorFlag, t);
        }
    }

    private static void runHoldLease(final String[] args) {
        final String tableName = args[1];
        final File baseDirectory = new File(args[2]);
        final String key = args[3];
        final File readyFlag = new File(args[4]);
        final File stopFlag = new File(args[5]);
        final String infoFile = args[6];
        try {
            writeInfo(infoFile);
            final ATimeSeriesDB<String, FDate> table = newTable(tableName, baseDirectory);
            final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(key);
            lookup.getDirectoryHashKey().getDirectoryHashKeyVersion().getVersion();
            writeText(readyFlag, "leased");
            waitForFile(stopFlag, 60000L);
        } catch (final Throwable t) {
            t.printStackTrace();
        }
    }

    private static void runHoldLock(final String[] args) {
        final File lockFile = new File(args[1]);
        final File readyFlag = new File(args[2]);
        final File stopFlag = new File(args[3]);
        final String infoFile = args[4];
        try {
            writeInfo(infoFile);
            final HeartbeatFileChannelLock lock = new HeartbeatFileChannelLock(lockFile);
            if (!lock.tryLock()) {
                throw new IllegalStateException("child could not lock " + lockFile + ": "
                        + lock.getLastTryLockFailureReason());
            }
            writeText(readyFlag, "locked");
            waitForFile(stopFlag, 60000L);
            lock.close();
        } catch (final Throwable t) {
            t.printStackTrace();
        }
    }

    private static void writeInfo(final String infoFile) throws IOException {
        final StringBuilder info = new StringBuilder();
        info.append("owner=").append(HeartbeatFileChannelLockRegistry.HEARTBEAT_OWNER).append("\n");
        info.append("pid=").append(DynamicInstrumentationProperties.getProcessId()).append("\n");
        info.append("host=").append(DynamicInstrumentationProperties.getProcessName()).append("\n");
        writeText(new File(infoFile), info.toString());
    }

    private static void writeError(final File errorFlag, final Throwable t) {
        try {
            final java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream();
            t.printStackTrace(new PrintWriter(buffer));
            writeText(errorFlag, buffer.toString());
        } catch (final Throwable ignored) {
        }
    }

    private static void writeText(final File file, final String text) {
        try {
            final File parent = file.getParentFile();
            if (parent != null) {
                org.apache.commons.io.FileUtils.forceMkdir(parent);
            }
            try (final PrintWriter out = new PrintWriter(file, "UTF-8")) {
                out.print(text);
            }
        } catch (final IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static void waitForFile(final File flag, final long timeoutMillis) {
        final long until = FDateMillis.nowMillis() + timeoutMillis;
        while (FDateMillis.nowMillis() < until) {
            if (flag.exists()) {
                return;
            }
            try {
                Thread.sleep(50L);
            } catch (final InterruptedException e) {
                throw new RuntimeException(e);
            }
        }
        throw new RuntimeException("timed out waiting for " + flag);
    }

    private static ATimeSeriesDB<String, FDate> newTable(final String tableName, final File baseDirectory) {
        return new ATimeSeriesDB<String, FDate>(tableName) {

            @Override
            protected ISerde<FDate> newValueSerde() {
                return FDateSerde.GET;
            }

            @Override
            protected Integer newValueFixedLength() {
                return Integer.valueOf(FDateSerde.FIXED_LENGTH);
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

    private static List<FDate> newValues(final int fromIndex, final int toIndex) {
        final List<FDate> values = new ArrayList<>();
        for (int i = fromIndex; i <= toIndex; i++) {
            values.add(FDateBuilder.newDate(2026, 1, 1, 0, i - 1, 0, 0, FTimeZone.UTC));
        }
        return values;
    }

}
