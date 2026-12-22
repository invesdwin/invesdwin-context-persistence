package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.io.File;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.ATimeSeriesDB;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesProperties;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.lease.TimeSeriesDirectoryHashKeyVersionLease;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.lease.TimeSeriesDirectoryHashKeyVersionLeaseRegistry;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ITimeSeriesUpdateProgress;
import de.invesdwin.context.system.properties.SystemProperties;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.collections.list.Lists;
import de.invesdwin.util.concurrent.graph.WaitForGraph;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLock;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLockRegistry;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.OperatingSystem;
import de.invesdwin.util.lang.string.Charsets;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.math.decimal.scaled.Percent;
import de.invesdwin.util.streams.resource.Resources;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FDates;
import de.invesdwin.util.time.date.FTimeUnit;
import de.invesdwin.util.time.date.millis.FDateMillis;
import de.invesdwin.util.time.date.timezone.FTimeZone;

/**
 * The multi-process capabilities of the timeseriesdb store, exercised with real second JVM processes rather than
 * planted marker files:
 * <ul>
 * <li>the update claim is the cross-process single-writer lock: a real child writer owns {@code update.progress.lock}
 * and its heartbeat, the parent updater loses the claim, waits, and adopts the child's published state without
 * writing its own source;</li>
 * <li>a child that dies mid-pass leaves the claim/heartbeat/progress markers behind; the OS releases the file lock, so
 * the next local attempt takes over the same-machine claim immediately and publishes the chain;</li>
 * <li>a paused child writer leaves only the previously published generation readable to another process until the
 * publish completes;</li>
 * <li>the version lease heartbeat is a cross-process claim too: a child owning a retired version keeps it from the
 * parent's cleanup sweep until its heartbeat ages past HEARTBEAT_TIMEOUT;</li>
 * <li>a version directory created by another process is adopted by incrementVersion instead of spawning a duplicate
 * version;</li>
 * <li>the update claim is per key: a local writer on another key proceeds while the child holds its key's claim;</li>
 * <li>a leftover claim owned by another machine is refused even when the OS lock is free, until its heartbeat goes
 * stale, which is the boundary of local claim takeover.</li>
 * </ul>
 * Each cell gets a fresh fixture directory under {@link ContextProperties#TEMP_DIRECTORY} and every child JVM is
 * launched from one source helper with this module's test classpath; failures on the child side are written to a flag
 * file and included in the assertion message with the child log.
 */
@NotThreadSafe
public class TimeSeriesMultiProcessTest extends ATest {

    private static final int BATCH_FLUSH_INTERVAL = 4;
    private static final String CHILD_SOURCE_RESOURCE =
            "de/invesdwin/context/persistence/timeseriesdb/updater/TimeSeriesMultiProcessChild.java";

    private File baseDirectory;
    private File childSourceFile;
    private String childJavaExecutable;
    private String childClasspath;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY, TimeSeriesMultiProcessTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);

        final String source = Resources.readResourceToString(new ClassPathResource(CHILD_SOURCE_RESOURCE));
        childSourceFile = new File(baseDirectory, "TimeSeriesMultiProcessChild.java");
        Files.writeStringToFile(childSourceFile, source, Charsets.UTF_8);

        final SystemProperties systemProperties = new SystemProperties();
        childJavaExecutable = new File(new File(systemProperties.getString("java.home"), "bin"),
                OperatingSystem.isWindows() ? "java.exe" : "java").getAbsolutePath();
        if (systemProperties.containsValue("surefire.test.class.path")) {
            childClasspath = systemProperties.getString("surefire.test.class.path");
        } else {
            childClasspath = systemProperties.getString("java.class.path");
        }
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    /**
     * One real child writer owns the key's update claim; the local updater loses it, waits in trackRemoteUpdate, and
     * adopts the child's finished published state. The claim and heartbeat files name the child's own owner string,
     * and the local updater's source values never reach the store.
     */
    @Test
    public void testARealChildWriterOwnsTheClaimAndTheLocalUpdaterAdoptsItsFinishedState() throws Exception {
        final String tableName = "crossProcessAdoption";
        final String key = "adoptionKey";
        final List<FDate> childValues = newValues(1, 8);
        final List<FDate> parentValues = newValues(50, 58);
        final File ready = flag("adopt-ready");
        final File continueFlag = flag("adopt-continue");
        final File info = flag("adopt-info");
        final File done = flag("adopt-done");
        final File error = flag("adopt-error");

        final ATimeSeriesDB<String, FDate> table = newFixtureTable(tableName);
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(key);
        ChildProcess child = null;
        try {
            child = startChild("adopt-write", "write", tableName, baseDirectory.getAbsolutePath(), key, "1", "8",
                    ready.getAbsolutePath(), continueFlag.getAbsolutePath(), info.getAbsolutePath(),
                    done.getAbsolutePath(), error.getAbsolutePath());
            Assertions.checkTrue(waitForFlag(ready, 30000L),
                    "child did not reach its first flush pause; log=" + readChildLog(child));

            final String childOwner = infoValue(info, "owner");
            final String childPid = infoValue(info, "pid");
            Assertions.checkFalse(HeartbeatFileChannelLockRegistry.HEARTBEAT_OWNER.equals(childOwner),
                    "the child must carry a distinct owner identity: " + childOwner);
            Assertions.checkTrue(childPid.length() > 0, "the child reported its process id");

            final File lockFile = new File(lookup.getUpdateProgressFile().getAbsolutePath() + ".lock");
            final File heartbeatFile = Files.setExtensionNormalizeFileName(lockFile,
                    HeartbeatFileChannelLockRegistry.HEARTBEAT_EXTENSION);
            Assertions.checkTrue(lockFile.exists(), "the child owns the update claim file: " + lockFile);
            Assertions.checkEquals(childOwner, Files.readFileToString(lockFile, Charsets.defaultCharset()).trim(),
                    "the claim file carries the child's owner identity");
            Assertions.checkTrue(heartbeatFile.exists(), "the child's heartbeat sibling exists: " + heartbeatFile);
            Assertions.checkEquals(childOwner,
                    Files.readFileToString(heartbeatFile, Charsets.defaultCharset()).trim(),
                    "the heartbeat file carries the child's owner identity");

            final HeartbeatFileChannelLock probe = new HeartbeatFileChannelLock(lockFile);
            try {
                Assertions.checkFalse(probe.tryLock(),
                        "the parent must be refused while the child process holds the OS file lock");
                Assertions.checkEquals("OS_LOCK_HELD_BY_OTHER_PROCESS", probe.getLastTryLockFailureReason(),
                        "the refusal must name the foreign OS lock, not a local overlap");
            } finally {
                probe.close();
            }

            final AtomicReference<FDate> parentUpdatedTo = new AtomicReference<>();
            final AtomicReference<Throwable> parentFailure = new AtomicReference<>();
            final Thread parentWriter = new Thread(() -> {
                try (TimeSeriesUpdaterResult result = newUpdater(table, key, parentValues).update()) {
                    parentUpdatedTo.set(result.getUpdatedTo());
                } catch (final Throwable t) {
                    parentFailure.set(t);
                }
            }, "multiProcessParentWriter");
            parentWriter.start();

            final String graphKey = WaitForGraph.newKey(tableName, key);
            final boolean witnessed = waitForGraphKey(graphKey, 10000L);
            Assertions.checkTrue(witnessed,
                    "the local updater did not enter the remote-claim wait: " + WaitForGraph.describeAll());

            Files.writeStringToFile(continueFlag, "continue", Charsets.UTF_8);
            parentWriter.join(30000L);
            Assertions.checkFalse(parentWriter.isAlive(), "the local updater did not finish after the child published");
            Assertions.checkNull(parentFailure.get(), "the local updater failed: " + parentFailure.get());
            Assertions.checkNotNull(parentUpdatedTo.get(), "the adopted updater must report updatedTo");
            Assertions.assertThat(parentUpdatedTo.get()).as("the adopted state is the child's published frontier")
                    .isEqualTo(childValues.get(childValues.size() - 1));

            Assertions.checkTrue(awaitExit(child, 30000L),
                    "the child writer did not exit; error=" + readChildError(error) + "; log=" + readChildLog(child));
            Assertions.checkFalse(error.exists(), "the child writer failed: " + readChildError(error));
            Assertions.checkTrue(done.exists(), "the child writer must report its done flag");
            Assertions.checkEquals(childValues, readValues(newFixtureTable(tableName), key),
                    "the store must hold exactly the child's values, never the losing updater's source");
        } finally {
            destroyChild(child);
        }
    }

    /**
     * While a real child writer is paused after its first flushed batch, a fresh local reader sees only the previously
     * published generation; the progress marker already names the child owner. After the child resumes and completes,
     * a fresh reader sees the cumulative published chain.
     */
    @Test
    public void testAPausedChildWriterLeavesOnlyThePublishedChainVisibleUntilItsPublishCompletes() throws Exception {
        final String tableName = "crossProcessVisibility";
        final String key = "visibilityKey";
        final List<FDate> initialValues = newValues(1, 4);
        final List<FDate> combinedValues = newValues(1, 12);

        final ATimeSeriesDB<String, FDate> table = newFixtureTable(tableName);
        newUpdater(table, key, initialValues).update().close();
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(key);

        final File ready = flag("visibility-ready");
        final File continueFlag = flag("visibility-continue");
        final File info = flag("visibility-info");
        final File done = flag("visibility-done");
        final File error = flag("visibility-error");
        ChildProcess child = null;
        try {
            child = startChild("visibility-write", "write", tableName, baseDirectory.getAbsolutePath(), key, "4", "12",
                    ready.getAbsolutePath(), continueFlag.getAbsolutePath(), info.getAbsolutePath(),
                    done.getAbsolutePath(), error.getAbsolutePath());
            Assertions.checkTrue(waitForFlag(ready, 30000L),
                    "child did not pause after its first flush; log=" + readChildLog(child));

            final String childOwner = infoValue(info, "owner");
            final TimeSeriesUpdaterProgress progress = TimeSeriesUpdaterProgress
                    .readUpdateProgress(lookup.getUpdateProgressFile());
            Assertions.checkNotNull(progress, "the child's update progress marker must be visible to the parent");
            Assertions.checkEquals(childOwner, progress.getOwner(),
                    "the progress marker carries the child writer's owner identity");

            final ATimeSeriesDB<String, FDate> pausedReader = newFixtureTable(tableName);
            Assertions.checkEquals(initialValues, readValues(pausedReader, key),
                    "another process reads only the published generation while the child freezes mid-pass");
            Assertions.checkFalse(pausedReader.getLookupTableCache(key).isEmptyOrInconsistent(),
                    "the published chain must stay consistent while the child stages uncommitted data");

            Files.writeStringToFile(continueFlag, "continue", Charsets.UTF_8);
            Assertions.checkTrue(awaitExit(child, 30000L),
                    "the child writer did not complete; error=" + readChildError(error) + "; log=" + readChildLog(child));
            Assertions.checkFalse(error.exists(), "the child writer failed: " + readChildError(error));
            Assertions.checkTrue(done.exists(), "the child writer must report its done flag");

            Assertions.checkEquals(combinedValues, readValues(newFixtureTable(tableName), key),
                    "after the child closes, a fresh reader sees the prior chain plus the child's published values");
        } finally {
            destroyChild(child);
        }
    }

    /**
     * A child writer is killed with the OS lock held and its claim, heartbeat and progress markers left fresh on disk.
     * The next local updater must take over the same-machine claim directly through the released OS lock, complete
     * without waiting out HEARTBEAT_TIMEOUT, and publish the chain.
     */
    @Test
    public void testAKilledChildWriterIsTakenOverImmediatelyByTheNextLocalUpdater() throws Exception {
        final String tableName = "crossProcessKilledWriter";
        final String key = "killedKey";
        final List<FDate> initialValues = newValues(1, 4);
        final List<FDate> recoveredValues = newValues(1, 12);

        final ATimeSeriesDB<String, FDate> table = newFixtureTable(tableName);
        newUpdater(table, key, initialValues).update().close();
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(key);

        final File ready = flag("killed-ready");
        final File continueFlag = flag("killed-continue");
        final File info = flag("killed-info");
        final File done = flag("killed-done");
        final File error = flag("killed-error");
        ChildProcess child = null;
        try {
            child = startChild("killed-write", "write", tableName, baseDirectory.getAbsolutePath(), key, "5", "12",
                    ready.getAbsolutePath(), continueFlag.getAbsolutePath(), info.getAbsolutePath(),
                    done.getAbsolutePath(), error.getAbsolutePath());
            Assertions.checkTrue(waitForFlag(ready, 30000L),
                    "child did not pause while holding the update claim; log=" + readChildLog(child));
            final File lockFile = new File(lookup.getUpdateProgressFile().getAbsolutePath() + ".lock");
            Assertions.checkTrue(lockFile.exists(), "the killed child must leave the claim file behind: " + lockFile);
            Assertions.checkTrue(lockFile.lastModified() > 0, "the claim mtime is fresh when the OS lock releases");

            destroyChild(child);
            child = null;

            final AtomicReference<FDate> localUpdatedTo = new AtomicReference<>();
            final AtomicReference<Throwable> localFailure = new AtomicReference<>();
            final Thread localWriter = new Thread(() -> {
                try (TimeSeriesUpdaterResult result = newUpdater(table, key, recoveredValues).update()) {
                    localUpdatedTo.set(result.getUpdatedTo());
                } catch (final Throwable t) {
                    localFailure.set(t);
                }
            }, "multiProcessLocalRecovery");
            localWriter.start();
            localWriter.join(30000L);
            Assertions.checkFalse(localWriter.isAlive(),
                    "the local updater did not take over the killed child's claim within 30 s");
            Assertions.checkNull(localFailure.get(), "the local recovery updater failed: " + localFailure.get());
            Assertions.checkNotNull(localUpdatedTo.get(), "the recovery updater must report updatedTo");
            Assertions.assertThat(localUpdatedTo.get()).as("the recovered frontier is the source's last value")
                    .isEqualTo(recoveredValues.get(recoveredValues.size() - 1));

            Assertions.checkEquals(recoveredValues, readValues(newFixtureTable(tableName), key),
                    "the recovered store holds the whole chain published by the local updater");
        } finally {
            destroyChild(child);
        }
    }

    /**
     * The update claim is per key and per process: while a real child writer pauses on key A, a local writer on key B
     * of the same table and base directory must finish without waiting on the child's lock, and the child later
     * publishes key A unchanged.
     */
    @Test
    public void testARealChildWriterOnOneKeyDoesNotBlockTheLocalWriterOfAnotherKey() throws Exception {
        final String tableName = "crossProcessPerKey";
        final String childKey = "perKeyChild";
        final String localKey = "perKeyLocal";
        final List<FDate> childValues = newValues(1, 8);
        final List<FDate> localValues = newValues(50, 58);

        final File ready = flag("isolation-ready");
        final File continueFlag = flag("isolation-continue");
        final File info = flag("isolation-info");
        final File done = flag("isolation-done");
        final File error = flag("isolation-error");
        ChildProcess child = null;
        try {
            child = startChild("isolation-write", "write", tableName, baseDirectory.getAbsolutePath(), childKey, "1",
                    "8", ready.getAbsolutePath(), continueFlag.getAbsolutePath(), info.getAbsolutePath(),
                    done.getAbsolutePath(), error.getAbsolutePath());
            Assertions.checkTrue(waitForFlag(ready, 30000L),
                    "child did not pause holding key A's update claim; log=" + readChildLog(child));

            final ATimeSeriesDB<String, FDate> table = newFixtureTable(tableName);
            final AtomicReference<Throwable> localFailure = new AtomicReference<>();
            final Thread localWriter = new Thread(() -> {
                try (TimeSeriesUpdaterResult result = newUpdater(table, localKey, localValues).update()) {
                    Assertions.checkNotNull(result.getUpdatedTo(), "the per-key local update must have published");
                } catch (final Throwable t) {
                    localFailure.set(t);
                }
            }, "multiProcessPerKeyLocal");
            localWriter.start();
            localWriter.join(10000L);
            Assertions.checkFalse(localWriter.isAlive(),
                    "the local writer of another key was blocked by the child's per-key claim");
            Assertions.checkNull(localFailure.get(), "the per-key local update failed: " + localFailure.get());
            Assertions.checkTrue(child.process.isAlive(),
                    "the child writer on the other key must still be paused in its pass");

            Assertions.checkEquals(localValues, readValues(newFixtureTable(tableName), localKey),
                    "the local writer published its own key while the child held another key");
            Assertions.checkTrue(readValues(newFixtureTable(tableName), childKey).isEmpty(),
                    "the paused child's key must still hold no published values");

            Files.writeStringToFile(continueFlag, "continue", Charsets.UTF_8);
            Assertions.checkTrue(awaitExit(child, 30000L),
                    "the child writer did not exit; error=" + readChildError(error) + "; log=" + readChildLog(child));
            Assertions.checkFalse(error.exists(), "the child writer failed: " + readChildError(error));
            Assertions.checkTrue(done.exists(), "the child writer must report its done flag");
            Assertions.checkEquals(childValues, readValues(newFixtureTable(tableName), childKey),
                    "the child published key A normally after the local key B write");
        } finally {
            destroyChild(child);
        }
    }

    /**
     * A real child holds a version lease through its lookup; its heartbeat file carries the published lease line and
     * the child's ProcessId header. The parent's reset retires that version, and the cleanup sweep keeps the aged
     * retired directory while the child lease is live.
     */
    @Test
    public void testARealChildVersionLeasePinsTheRetiredDirectoryUntilItsHeartbeatGoesStale() throws Exception {
        final String tableName = "crossProcessLease";
        final String key = "leaseKey";
        final List<FDate> seedValues = newValues(1, 4);

        final ATimeSeriesDB<String, FDate> table = newFixtureTable(tableName);
        newUpdater(table, key, seedValues).update().close();
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(key);
        final int versionWhileLeased = lookup.getDirectoryHashKey().getDirectoryHashKeyVersion().getVersion();
        Assertions.checkEquals(0, versionWhileLeased, "precondition: the store starts on version 0");
        final File keyDirectory = lookup.getDirectoryHashKey().getDirectoryHashKeyShared();
        final File version0 = new File(keyDirectory, String.valueOf(versionWhileLeased));
        Assertions.checkTrue(version0.exists(), "precondition: version 0 directory exists: " + version0);

        final File ready = flag("lease-ready");
        final File stop = flag("lease-stop");
        final File info = flag("lease-info");
        ChildProcess child = null;
        try {
            child = startChild("lease-holder", "holdLease", tableName, baseDirectory.getAbsolutePath(), key,
                    ready.getAbsolutePath(), stop.getAbsolutePath(), info.getAbsolutePath());
            Assertions.checkTrue(waitForFlag(ready, 30000L),
                    "child lease holder did not report ready; log=" + readChildLog(child));
            final String childOwner = infoValue(info, "owner");
            final String childPid = infoValue(info, "pid");

            final File heartbeatsDirectory = lookup.getDirectoryHashKey().getParent().getHeartbeatsDirectory();
            final String ownFileName = Files.setExtensionNormalizeFileName(HeartbeatFileChannelLockRegistry.HEARTBEAT_OWNER,
                    HeartbeatFileChannelLockRegistry.HEARTBEAT_EXTENSION);
            final File childHeartbeat = findForeignHeartbeat(heartbeatsDirectory, ownFileName);
            Assertions.checkNotNull(childHeartbeat, "the child process must publish its own heartbeat file");
            final String heartbeatContent = Files.readFileToString(childHeartbeat, Charsets.defaultCharset());
            Assertions.checkTrue(heartbeatContent.contains("ProcessId=" + childPid),
                    "the heartbeat header names the child's process id: " + heartbeatContent);
            final String registryKey = lookup.getHashKey() + "/" + versionWhileLeased;
            Assertions.checkTrue(heartbeatContent.contains(registryKey),
                    "the heartbeat publish lists the leased version: " + registryKey + " content=" + heartbeatContent);
            Assertions.checkFalse(heartbeatContent.contains(childOwner),
                    "the heartbeat header is a host/process record, not the lock owner string");
            Assertions.checkTrue(TimeSeriesDirectoryHashKeyVersionLeaseRegistry
                    .isLeasedByForeignProcess(lookup.getDirectoryHashKey(), versionWhileLeased),
                    "the parent must see the child's lease as a foreign live lease");

            //the parent reset retires version 0 and creates version 1
            table.deleteRange(key);
            Assertions.checkEquals(1, lookup.getDirectoryHashKey().getDirectoryHashKeyVersion().getVersion(),
                    "the parent reset moved the parent's own lease to version 1");
            final File version1 = new File(keyDirectory, "1");
            Assertions.checkTrue(version1.exists(), "precondition: version 1 exists after the reset");

            final long aged = FDateMillis.nowMillis()
                    - TimeSeriesProperties.RETAIN_OBSOLETE_VERSIONS_THRESHOLD.millisValue() - 60000L;
            Assertions.checkTrue(version0.setLastModified(aged), "fixture ages version 0 past retention");
            Assertions.checkTrue(version1.setLastModified(aged), "fixture ages version 1 past retention");

            final TimeSeriesDirectoryHashKeyVersionLease sweepLease = TimeSeriesDirectoryHashKeyVersionLeaseRegistry
                    .getOrCreate(lookup.getDirectoryHashKey(), 1);
            try {
                sweepLease.cleanupObsoleteVersions();
                Assertions.checkTrue(version0.exists(),
                        "the child's live lease pins version 0 even though it is retired and aged past retention");

                destroyChild(child);
                child = null;
                Assertions.checkTrue(isHeartbeatLive(childHeartbeat),
                        "precondition: the killed child's heartbeat mtime is still within timeout");
                sweepLease.cleanupObsoleteVersions();
                Assertions.checkTrue(version0.exists(),
                        "a dead process's heartbeat younger than HEARTBEAT_TIMEOUT still pins version 0");

                final long stale = FDateMillis.nowMillis()
                        - HeartbeatFileChannelLockRegistry.HEARTBEAT_TIMEOUT.millisValue() - 60000L;
                Assertions.checkTrue(childHeartbeat.setLastModified(stale),
                        "fixture ages the child's heartbeat past HEARTBEAT_TIMEOUT");
                Assertions.checkFalse(isHeartbeatLive(childHeartbeat),
                        "precondition: the aged heartbeat is no longer live");
                sweepLease.cleanupObsoleteVersions();
                Assertions.checkFalse(version0.exists(),
                        "once its heartbeat is stale, the dead child's lease no longer pins the retired version");
                Assertions.checkTrue(version1.exists(), "the current version directory is never swept");
            } finally {
                sweepLease.close();
            }
        } finally {
            destroyChild(child);
        }
    }

    /**
     * Version adoption across processes: a real child resets the key and creates version 1; the local reset sees that
     * higher directory already on disk and adopts it instead of creating a second duplicate version.
     */
    @Test
    public void testARealChildResetIsAdoptedAsTheVersionInsteadOfCreatingADuplicate() throws Exception {
        final String tableName = "crossProcessVersionAdoption";
        final String key = "adoptionVersionKey";
        final List<FDate> seedValues = newValues(1, 4);

        final ATimeSeriesDB<String, FDate> table = newFixtureTable(tableName);
        newUpdater(table, key, seedValues).update().close();
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(key);
        Assertions.checkEquals(0, lookup.getDirectoryHashKey().getDirectoryHashKeyVersion().getVersion(),
                "precondition: parent starts on version 0");
        final File keyDirectory = lookup.getDirectoryHashKey().getDirectoryHashKeyShared();
        Assertions.checkTrue(new File(keyDirectory, "0").exists(), "precondition: version 0 directory exists");

        final File done = flag("reset-done");
        final File error = flag("reset-error");
        ChildProcess child = null;
        try {
            child = startChild("reset-writer", "reset", tableName, baseDirectory.getAbsolutePath(), key,
                    done.getAbsolutePath(), error.getAbsolutePath());
            Assertions.checkTrue(waitForFlag(done, 30000L),
                    "child reset did not finish; error=" + readChildError(error) + "; log=" + readChildLog(child));
            Assertions.checkFalse(error.exists(), "the child reset failed: " + readChildError(error));
            Assertions.checkTrue(new File(keyDirectory, "1").exists(),
                    "the child reset created version 1 in the shared directory");

            table.deleteRange(key);
            Assertions.checkEquals(1, lookup.getDirectoryHashKey().getDirectoryHashKeyVersion().getVersion(),
                    "the parent reset adopted the higher version 1 created by the child process");
            Assertions.checkTrue(new File(keyDirectory, "0").exists(), "the retired version 0 directory remains");
            Assertions.checkTrue(new File(keyDirectory, "1").exists(), "the adopted version 1 directory remains");
            Assertions.checkFalse(new File(keyDirectory, "2").exists(),
                    "no duplicate version 2 may be created when version 1 already exists on disk");
        } finally {
            destroyChild(child);
        }
    }

    /**
     * The boundary of a local OS-lock takeover: a leftover claim owned by another machine is refused even when the OS
     * lock is free and its heartbeat file is still fresh; only after the heartbeat ages past HEARTBEAT_TIMEOUT may the
     * replacement claim be published. This is the remote-host protocol no local process check may second-guess.
     */
    @Test
    public void testAForeignMachineClaimIsRefusedUntilItsHeartbeatGoesStale() throws IOException {
        final File lockFile = flag("foreign-machine.lock");
        final File heartbeatFile = Files.setExtensionNormalizeFileName(lockFile,
                HeartbeatFileChannelLockRegistry.HEARTBEAT_EXTENSION);
        final String foreignOwner = "1234@foreign-host.invalid_00000000-0000-0000-0000-000000000000";
        Files.writeStringToFile(lockFile, foreignOwner, Charsets.UTF_8);
        Files.writeStringToFile(heartbeatFile, foreignOwner, Charsets.UTF_8);

        final HeartbeatFileChannelLock refused = new HeartbeatFileChannelLock(lockFile);
        try {
            Assertions.checkFalse(refused.tryLock(),
                    "a fresh foreign-machine claim must be refused while its heartbeat is live");
            Assertions.checkEquals("CLAIM_HELD_BY_OTHER_MACHINE", refused.getLastTryLockFailureReason(),
                    "the refusal must name the other-machine boundary, not a stale timeout");
        } finally {
            refused.close();
        }
        Assertions.checkEquals(foreignOwner, Files.readFileToString(lockFile, Charsets.defaultCharset()).trim(),
                "the refused attempt leaves the foreign claim content untouched");
        Assertions.checkEquals(foreignOwner,
                Files.readFileToString(heartbeatFile, Charsets.defaultCharset()).trim(),
                "and leaves the foreign heartbeat untouched");

        final long stale = FDateMillis.nowMillis()
                - HeartbeatFileChannelLockRegistry.HEARTBEAT_TIMEOUT.millisValue() - 60000L;
        Assertions.checkTrue(lockFile.setLastModified(stale), "fixture ages the foreign claim");
        Assertions.checkTrue(heartbeatFile.setLastModified(stale), "fixture ages the foreign heartbeat");

        final HeartbeatFileChannelLock takeover = new HeartbeatFileChannelLock(lockFile);
        try {
            Assertions.checkTrue(takeover.tryLock(),
                    "an other-machine claim becomes claimable once its heartbeat exceeds HEARTBEAT_TIMEOUT: "
                            + takeover.getLastTryLockFailureReason());
            Assertions.checkEquals(HeartbeatFileChannelLockRegistry.HEARTBEAT_OWNER,
                    Files.readFileToString(lockFile, Charsets.defaultCharset()).trim(),
                    "the takeover replaces the claim content with this JVM's owner");
            Assertions.checkEquals(HeartbeatFileChannelLockRegistry.HEARTBEAT_OWNER,
                    Files.readFileToString(heartbeatFile, Charsets.defaultCharset()).trim(),
                    "and replaces the heartbeat sibling too");
        } finally {
            takeover.close();
        }
        Assertions.checkFalse(lockFile.exists(), "closing the taken-over lock removes its claim file");
        Assertions.checkFalse(heartbeatFile.exists(), "and its heartbeat sibling");
    }

    // --- fixture and child-process helpers ---

    private ATimeSeriesDB<String, FDate> newFixtureTable(final String tableName) {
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

    private ATimeSeriesUpdater<String, FDate> newUpdater(final ATimeSeriesDB<String, FDate> table, final String key,
            final List<FDate> values) {
        return new ATimeSeriesUpdater<String, FDate>(key, table) {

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
            protected void onFlush(final ITimeSeriesUpdateProgress relativeProgress, final long flushIndex) {}

            @Override
            public Percent getProgress(final FDate minTime, final FDate maxTime) {
                return null;
            }
        };
    }

    private List<FDate> readValues(final ATimeSeriesDB<String, FDate> table, final String key) {
        final List<FDate> values = new ArrayList<>();
        try (ICloseableIterator<FDate> it = table.rangeValues(key, FDates.MIN_DATE, FDates.MAX_DATE).iterator()) {
            Lists.toListWithoutHasNext(it, values);
        }
        return values;
    }

    private static List<FDate> newValues(final int fromIndex, final int toIndex) {
        final List<FDate> values = new ArrayList<>();
        for (int i = fromIndex; i <= toIndex; i++) {
            values.add(FDateBuilder.newDate(2026, 1, 1, 0, i - 1, 0, 0, FTimeZone.UTC));
        }
        return values;
    }

    private File flag(final String name) {
        return new File(baseDirectory, name);
    }

    private ChildProcess startChild(final String label, final String... arguments) throws IOException {
        final File logFile = flag(label + ".child.log");
        final List<String> command = new ArrayList<>();
        command.add(childJavaExecutable);
        command.add("-cp");
        command.add(childClasspath);
        command.add(childSourceFile.getAbsolutePath());
        for (final String argument : arguments) {
            command.add(argument);
        }
        final ProcessBuilder builder = new ProcessBuilder(command);
        builder.directory(baseDirectory);
        builder.redirectErrorStream(true);
        builder.redirectOutput(logFile);
        return new ChildProcess(builder.start(), logFile);
    }

    private static boolean waitForFlag(final File flag, final long timeoutMillis) throws InterruptedException {
        final long until = FDateMillis.nowMillis() + timeoutMillis;
        while (FDateMillis.nowMillis() < until) {
            if (flag.exists()) {
                return true;
            }
            FTimeUnit.MILLISECONDS.sleep(50L);
        }
        return false;
    }

    private static boolean waitForGraphKey(final String graphKey, final long timeoutMillis) throws InterruptedException {
        final long until = FDateMillis.nowMillis() + timeoutMillis;
        while (FDateMillis.nowMillis() < until) {
            if (WaitForGraph.describeAll().contains(graphKey)) {
                return true;
            }
            FTimeUnit.MILLISECONDS.sleep(50L);
        }
        return false;
    }

    private static boolean awaitExit(final ChildProcess child, final long timeoutMillis) throws InterruptedException {
        if (child.process.waitFor(timeoutMillis, TimeUnit.MILLISECONDS)) {
            Assertions.checkEquals(0, child.process.exitValue(), "child exit code: log=" + readChildLog(child));
            return true;
        }
        return false;
    }

    private static void destroyChild(final ChildProcess child) {
        if (child == null) {
            return;
        }
        if (child.process.isAlive()) {
            child.process.destroyForcibly();
        }
        try {
            child.process.waitFor(10, TimeUnit.SECONDS);
        } catch (final InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private static boolean isHeartbeatLive(final File heartbeatFile) {
        return heartbeatFile.lastModified() > FDateMillis.nowMillis()
                - HeartbeatFileChannelLockRegistry.HEARTBEAT_TIMEOUT.millisValue();
    }

    private static String infoValue(final File infoFile, final String key) throws IOException {
        final String content = Files.readFileToString(infoFile, Charsets.defaultCharset());
        final String prefix = key + "=";
        for (final String line : content.split("\n")) {
            if (line.startsWith(prefix)) {
                return line.substring(prefix.length()).trim();
            }
        }
        throw new AssertionError("no " + prefix + " in " + infoFile + ": " + content);
    }

    private static File findForeignHeartbeat(final File heartbeatsDirectory, final String ownFileName) {
        final File[] files = heartbeatsDirectory.listFiles();
        if (files != null) {
            for (final File file : files) {
                if (file.isFile() && file.getName().endsWith(HeartbeatFileChannelLockRegistry.HEARTBEAT_EXTENSION)
                        && !ownFileName.equals(file.getName())) {
                    return file;
                }
            }
        }
        return null;
    }

    private static String readChildError(final File errorFile) {
        if (!errorFile.exists()) {
            return "<absent>";
        }
        try {
            return Files.readFileToString(errorFile, Charsets.defaultCharset());
        } catch (final Throwable t) {
            return "<unreadable error: " + t.getMessage() + ">";
        }
    }

    private static String readChildLog(final ChildProcess child) {
        try {
            return Files.readFileToString(child.logFile, Charsets.defaultCharset());
        } catch (final Throwable t) {
            return "<unreadable child log: " + t.getMessage() + ">";
        }
    }

    private static final class ChildProcess {
        private final Process process;
        private final File logFile;

        private ChildProcess(final Process process, final File logFile) {
            this.process = process;
            this.logFile = logFile;
        }
    }

}
