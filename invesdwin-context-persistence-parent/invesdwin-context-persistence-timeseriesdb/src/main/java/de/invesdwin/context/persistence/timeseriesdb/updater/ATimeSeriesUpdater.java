package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.io.File;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import javax.annotation.concurrent.GuardedBy;
import javax.annotation.concurrent.NotThreadSafe;

import de.invesdwin.context.log.Log;
import de.invesdwin.context.integration.retry.NonBlockingRetryLaterRuntimeException;
import de.invesdwin.context.integration.retry.RetryLaterPendingRuntimeException;
import de.invesdwin.context.integration.retry.fast.FastNonBlockingRetryLaterRuntimeException;
import de.invesdwin.context.integration.retry.fast.FastRetryLaterPendingRuntimeException;
import de.invesdwin.context.persistence.ezdb.table.range.ADelegateRangeTable;
import de.invesdwin.context.persistence.timeseriesdb.ITimeSeriesDB;
import de.invesdwin.context.persistence.timeseriesdb.ITimeSeriesDBInternals;
import de.invesdwin.context.persistence.timeseriesdb.IncompleteUpdateRetryableException;
import de.invesdwin.context.persistence.timeseriesdb.IncompleteUpdateYieldException;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesProperties;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ITimeSeriesUpdateProgress;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ITimeSeriesUpdaterInternalMethods;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ParallelUpdateProgress;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.SequentialChunkedUpdateProgress;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.SequentialContinuousUpdateProgress;
import de.invesdwin.util.collections.factory.ILockCollectionFactory;
import de.invesdwin.util.collections.iterable.FlatteningIterable;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.skip.ASkippingIterable;
import de.invesdwin.util.concurrent.Executors;
import de.invesdwin.util.concurrent.lock.ILock;
import de.invesdwin.util.concurrent.graph.WaitForGraph;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLock;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLockRegistry;
import de.invesdwin.util.concurrent.lock.readwrite.IReentrantReadWriteLock;
import de.invesdwin.util.concurrent.lock.readwrite.IReentrantWriteLock;
import de.invesdwin.util.concurrent.loop.LoopInterruptedCheck;
import de.invesdwin.util.concurrent.reference.IMutableReference;
import de.invesdwin.util.concurrent.reference.MutableReference;
import de.invesdwin.util.error.Throwables;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.math.decimal.scaled.Percent;
import de.invesdwin.util.streams.buffer.file.IMemoryMappedFile;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDates;
import de.invesdwin.util.time.date.millis.FDateMillis;

@NotThreadSafe
public abstract class ATimeSeriesUpdater<K, V> implements ITimeSeriesUpdater<K, V> {

    public static final int DEFAULT_BATCH_FLUSH_INTERVAL = ADelegateRangeTable.DEFAULT_BATCH_FLUSH_INTERVAL;
    public static final int BATCH_QUEUE_SIZE = 500_000 / DEFAULT_BATCH_FLUSH_INTERVAL;
    public static final boolean LARGE_COMPRESSOR = true;
    private static final Log LOG = new Log(ATimeSeriesUpdater.class);

    /**
     * Optional test counters for claim-file evaluations and polling iterations in trackRemoteUpdate; production leaves
     * both null.
     */
    private static volatile AtomicInteger claimEvaluationTrace;
    private static volatile AtomicInteger claimIterationTrace;

    private final ISerde<V> valueSerde;
    private final ITimeSeriesDBInternals<K, V> table;
    private final TimeSeriesLookupStorageCache<K, V> lookupTable;
    private final File updateProgressFile;
    private final File updateFinishedFile;

    private final K key;
    @GuardedBy("none for performance")
    private String keyStr;
    private volatile String owner = HeartbeatFileChannelLockRegistry.HEARTBEAT_OWNER;
    private volatile FDate updateStart;
    private volatile FDate minTime = null;
    private volatile FDate maxTime = null;
    private final AtomicLong unflushedValueCount = new AtomicLong();
    private final AtomicLong flushedValueCount = new AtomicLong();
    private final AtomicLong lastFlushIndex = new AtomicLong();
    private final AtomicLong lastWriteUpdateProgressMillis = new AtomicLong(FDates.MIN_DATE.millisValue());
    private final ILock writeUpdateProgressLock;
    //the id of this attempt's update transaction, used by the reclaim hooks (null only before doUpdate mints it)
    private volatile String epochId;
    private volatile FDate lastRedoCoverageGap;
    private volatile long lastLocalGhostFinalizeNudgeMillis;
    //diagnostic/nudge bookkeeping for orphaned local heartbeat claims (see trackRemoteUpdate)

    public ATimeSeriesUpdater(final K key, final ITimeSeriesDBInternals<K, V> table) {
        if (key == null) {
            throw new NullPointerException("key should not be null");
        }
        this.key = key;
        this.valueSerde = table.getValueSerde();
        this.table = table;
        this.lookupTable = table.getLookupTableCache(key);
        this.updateProgressFile = lookupTable.getUpdateProgressFile();
        this.updateFinishedFile = lookupTable.getUpdateFinishedFile();
        this.writeUpdateProgressLock = ILockCollectionFactory.getInstance(true)
                .newLock(updateProgressFile.getAbsolutePath() + "_writeUpdateProgressLock");
    }

    @Override
    public K getKey() {
        return key;
    }

    public final String getKeyStr() {
        if (keyStr == null) {
            keyStr = newKeyStr();
        }
        return keyStr;
    }

    protected String newKeyStr() {
        return table.innerHashKeyToString(key);
    }

    @Override
    public String getOwner() {
        return owner;
    }

    /**
     * The id minted for this attempt's data files (the epoch local layout, the only layout of this store); null only
     * while no update transaction of an attempt exists yet.
     */
    public String getEpochId() {
        return epochId;
    }

    @Override
    public FDate getMinTime() {
        return minTime;
    }

    @Override
    public FDate getMaxTime() {
        return maxTime;
    }

    @Override
    public long getValueCount() {
        return flushedValueCount.get() + unflushedValueCount.get();
    }

    @Override
    public final TimeSeriesUpdaterResult update() throws IncompleteUpdateRetryableException {
        final IReentrantReadWriteLock segmentTableLock = table.getTableLock(key);
        /*
         * Make sure to release read locks in current thread when trying to acquire write lock
         * (https://stackoverflow.com/a/464824/67492). Also readers should be unlocked before trying to lock the table
         * for write lock acquisition so that everyone interested in this update unlocks to give one thread the chance
         * to acquire the write lock.
         */
        final ILock segmentReadLock = segmentTableLock.readLock();
        final int readHoldCount = segmentTableLock.getReadHoldCount();
        for (int i = 0; i < readHoldCount; i++) {
            segmentReadLock.unlock();
        }
        try {
            //THE CLAIM FIRST, the table write lock second. This pass takes the key's table lock again from inside the
            //claim - a nested segment init reads the table under its own attempt (ATimeSeriesDB.isEmptyOrInconsistent
            //takes the read side, and every publish-then-yield re-acquires the write side) - so claiming the progress
            //lock from UNDER the write lock records the opposite direction onto the same lock identifier. The cycle
            //detector named that pair as `<key>/1/memory/update.progress.lock <-> ATimeSeriesDB_<key>_tableLock`
            //measured 2026-12-14 02:03:29, thread ChartView_LOADI, ERROR processing #00000007.
            //It is not only a graph edge: a thread that loses the claim used to park in trackRemoteUpdate WHILE
            //holding the write lock, and the claim holder parks on that very write lock with a plain lock() - an
            //unbounded mutual wait between two updaters of one key.
            //the claim + table-write prologue is a method of its own: this body was at 2,325 NPath against a 2,000
            //ceiling once the adoption branch landed, and the branch combinations that matter (adopt vs ask, refused
            //acquire, interrupted acquire) belong together anyway
            final UpdatePrologue prologue = prepareUpdatePrologue(segmentTableLock);
            if (prologue.remoteHandoffLock != null) {
                //another attempt owns this key's claim: read its markers and adopt its state, taking no table lock
                return trackRemoteUpdate(prologue.remoteHandoffLock, prologue.graphKey);
            }
            final HeartbeatFileChannelLock updateLock = prologue.updateLock;
            final String graphKey = prologue.graphKey;
            final boolean claimAdopted = prologue.claimAdopted;
            final TimeSeriesWriteLockYield writeLockYield = prologue.writeLockYield;
            try {
                try {
                    //the markers were already cleared with the claim (see above)
                    //a reused updater instance must not leak the previous attempt's id into the reclaim hooks before
                    //doUpdate mints the new one
                    this.epochId = null;
                    this.updateStart = FDate.now();
                    onUpdateStarted(updateStart);
                    writeUpdateProgress(updateProgressFile, true);
                    doUpdate(writeLockYield);
                    onUpdateFinished();
                    writeUpdateProgress(updateProgressFile, true);
                    //submit this key's dead-attempt garbage sweep to the version-cleanup thread (still no new global
                    //timer): a sweep parses every retained index generation of the key, measured at ~865 MB for one
                    //live key's directory, so it must not run here under the cache update lock. This attempt's own
                    //files are referenced by the generation it just published and stay; everything provably
                    //unreferenced and older than RETAIN_OBSOLETE_EPOCHS_THRESHOLD goes when the janitor gets to it.
                    TimeSeriesEpochReclaim.scheduleObsoleteEpochsReclaim(lookupTable);
                    //an adopted claim stays owned by the demand frame: handing the lock (and its pin) to the result
                    //would let result.close() release a claim the frame still needs for the rest of its attempt
                    return new TimeSeriesUpdaterResult(maxTime, claimAdopted ? null : updateLock, updateProgressFile,
                            updateFinishedFile, claimAdopted ? null : graphKey);
                } catch (final Throwable t) {
                    releaseClaimIfOwned(claimAdopted, graphKey, updateLock);
                    //this attempt's transaction published everything it FINISHED when it closed, so the abort leaves
                    //exactly one kind of garbage: the data file that was still open when the source died, which no
                    //published generation names. Reclaim it best effort right away; the published-generation reference
                    //check inside keeps every segment the aborted attempt landed.
                    TimeSeriesEpochReclaim.reclaimAbortedAttemptEpoch(lookupTable, epochId);
                    //and the same submission as on the success path: a failed attempt may be the first one since a
                    //crashed writer left garbage
                    TimeSeriesEpochReclaim.scheduleObsoleteEpochsReclaim(lookupTable);
                    final IncompleteUpdateYieldException yielded = Throwables.getCauseByType(t,
                            IncompleteUpdateYieldException.class);
                    if (yielded != null) {
                        //clean end of a publish-then-yield, not a failure: the attempt published its boundary, gave
                        //the readers their window and could not re-acquire the write lock - the published prefix is
                        //the resume point, so this attempt lost nothing and rides the same retryable rails as an
                        //aborted (source-death) attempt
                        throw new IncompleteUpdateRetryableException(
                                "Update attempt of table [" + table.getName() + "] and key [" + key
                                        + "] ended cleanly at a published segment boundary: it yielded the table write"
                                        + " lock for the readers of the key and could not re-acquire it within ["
                                        + TimeSeriesProperties.UPDATE_YIELD_ACQUIRE_WRITE_LOCK_TIMEOUT
                                        + "] - the next attempt of this key resumes from the published prefix",
                                yielded);
                    }
                    throw IncompleteUpdateRetryableException.propagateIncompleteUpdateException(t);
                }
            } finally {
                //the lease may already have released the write lock at a boundary commit and failed to take it back
                //(clean attempt end), so release through the lease, never blindly
                writeLockYield.releaseIfHeld();
            }
        } finally {
            for (int i = 0; i < readHoldCount; i++) {
                segmentReadLock.lock();
            }
        }
    }

    /**
     * Unwinds an attempt's claim and its wait-for-graph pin without running any reclaim: used by every path that
     * fails BEFORE the pass has mutated anything. With the claim taken before the table write lock, a failure of
     * that write-lock acquisition would otherwise leave a live, beating cross-process claim with no attempt behind
     * it - the registry keeps only a weak reference, so recovery would rest on GC timing.
     */
    private static void releaseClaim(final String graphKey, final HeartbeatFileChannelLock updateLock) {
        WaitForGraph.pinReleased(graphKey, Thread.currentThread());
        updateLock.close();
    }

    /**
     * The attempt's lock prologue: adopt the demand layer's claim or take one here, then take the key's table write
     * lock, and unwind the claim if anything between the two fails. Extracted from {@link #update()} both to keep that
     * body inside its complexity ceiling and because the three failure arms belong together: an interrupted acquire and
     * a refused acquire must both release a claim this attempt owns and must BOTH leave an adopted claim alone.
     * A non-null {@code remoteHandoffLock} means "somebody else owns the claim" and the caller defers to
     * {@link #trackRemoteUpdate}.
     */
    private UpdatePrologue prepareUpdatePrologue(final IReentrantReadWriteLock segmentTableLock) {
            final File updateLockFile = new File(updateProgressFile.getAbsolutePath() + ".lock");
            //the demand layer may already own this key's claim, taken BEFORE any table write lock so that every
            //acquisition on that route reads claim -> table and never the reverse. Adopting it here is not an
            //optimisation: asking again for the same claim file from the same JVM is refused by the overlapping-ask arm
            //(FileChannelLock:160-164), which would send this attempt down the remote-update adoption path for a claim
            //this very thread owns. The frame keeps ownership, so no path below may close an adopted claim.
            final TimeSeriesAttemptClaim outerClaim = TimeSeriesAttemptClaim.find(updateProgressFile);
            final boolean claimAdopted = outerClaim != null;
            final String graphKey = claimAdopted ? outerClaim.getGraphKey()
                    : WaitForGraph.newKey(table.getName(), newKeyStr());
            final HeartbeatFileChannelLock updateLock;
            if (claimAdopted) {
                updateLock = outerClaim.getUpdateLock();
            } else {
                updateLock = new HeartbeatFileChannelLock(updateLockFile) {
                    @Override
                    protected boolean isThreadLockEnabled() {
                        return true;
                    }
                };
                if (!updateLock.tryLock()) {
                    //trackRemoteUpdate only reads the progress markers and waits for the foreign attempt: it never
                    //touches the table, so on THIS route the wait no longer holds this key's write lock. Stated
                    //narrowly, because it is not the whole story: ASegmentedTimeSeriesLookupStorageCache still takes
                    //the segment-keyed write lock across initSegmentWithStatusHandling, and the publish-then-yield
                    //releases that whole chain at a boundary - TimeSeriesWriteLockYield exists for exactly that nesting.
                    return new UpdatePrologue(null, graphKey, false, null, updateLock);
                }
                //register the heartbeat pin in the wait-for graph at acquisition time (not at result construction): the chained-wait danger lives in the doUpdate() below, where nested source demands can otherwise close a cycle onto this very pin
                WaitForGraph.pinAcquired(graphKey);
            }
            final IReentrantWriteLock segmentWriteLock = segmentTableLock.writeLock();
            final boolean segmentWriteLockAcquired;
            try {
                //The previous attempt's markers go as soon as WE own the claim, not after the write-lock wait: a
                //second updater that loses the claim reads 'update.finished' in its very first loop iteration, and
                //with the delete still behind this wait it would adopt a stale boundary from an attempt that already
                //closed while the current holder has mutated nothing yet.
                Files.deleteQuietly(updateFinishedFile);
                Files.deleteQuietly(updateProgressFile);
                segmentWriteLockAcquired = segmentWriteLock.tryLock(TimeSeriesProperties.ACQUIRE_WRITE_LOCK_TIMEOUT);
            } catch (final InterruptedException e) {
                releaseClaimIfOwned(claimAdopted, graphKey, updateLock);
                throw new RuntimeException(e);
            } catch (final RuntimeException e) {
                //The claim is now taken BEFORE the write lock, so this is the one acquisition that can fail while a
                //live claim is held. It must unwind: an unclosed HeartbeatFileChannelLock keeps beating for
                //HEARTBEAT_TIMEOUT with no attempt behind it, the registry holds only a weak reference, and the
                //cycle detector's own THROW policy fires here (Guava runs aboutToAcquire before tryLock), so the
                //very diagnostic run would leak the key for two minutes.
                releaseClaimIfOwned(claimAdopted, graphKey, updateLock);
                throw e;
            }
            if (!segmentWriteLockAcquired) {
                //nothing of the attempt has started yet, so this unwinds the claim only - no reclaim, exactly as before
                releaseClaimIfOwned(claimAdopted, graphKey, updateLock);
                throw segmentWriteLock.getLockTrace()
                        .handleLockException(segmentWriteLock.getName(),
                                new FastRetryLaterPendingRuntimeException(RetryLaterPendingRuntimeException.PENDING_PREFIX +
                                        "Write lock could not be acquired for table [" + table.getName() + "] and key ["
                                                + key + "]. Please ensure all iterators are closed!"));
            }
            //publish-then-yield: the attempt owns the table write lock for its pass, but every boundary commit of its
            //update transaction releases EVERY level this thread holds on it (bounded re-acquisition) so iterators
            //parked on the key's read side get a window instead of freezing this writer's frontier - a single unlock is
            //not a window when the demand frame holds the same object reentrantly (a hold count of 2 goes to 1, still
            //owned, and the tryLock then succeeds by construction). A failed re-acquisition, an interrupted one, or a
            //wipe of this key's generation inside the window ends the attempt cleanly at the published boundary, and
            //the lease keeps every end path releasing exactly the levels it still holds - no enclosing finally may
            //unlock blindly any more, which is why ALazyDataUpdater's own release is guarded
            final TimeSeriesWriteLockYield writeLockYield = new TimeSeriesWriteLockYield(segmentWriteLock,
                    TimeSeriesProperties.UPDATE_YIELD_ACQUIRE_WRITE_LOCK_TIMEOUT,
                    () -> lookupTable.getDirectoryHashKeyVersionMemory().getParent().getVersion());
        return new UpdatePrologue(updateLock, graphKey, claimAdopted, writeLockYield, null);
    }

    @NotThreadSafe
    private static final class UpdatePrologue {
        private final HeartbeatFileChannelLock updateLock;
        private final String graphKey;
        private final boolean claimAdopted;
        private final TimeSeriesWriteLockYield writeLockYield;
        private final HeartbeatFileChannelLock remoteHandoffLock;

        private UpdatePrologue(final HeartbeatFileChannelLock updateLock, final String graphKey,
                final boolean claimAdopted, final TimeSeriesWriteLockYield writeLockYield,
                final HeartbeatFileChannelLock remoteHandoffLock) {
            this.updateLock = updateLock;
            this.graphKey = graphKey;
            this.claimAdopted = claimAdopted;
            this.writeLockYield = writeLockYield;
            this.remoteHandoffLock = remoteHandoffLock;
        }
    }

    /**
     * The same unwind, but only for a claim this attempt actually acquired. An adopted claim belongs to the demand
     * frame that took it before any table write lock was asked, and that frame's finally is the one that releases the
     * pin and closes the lock - closing it here would leave the frame's remaining work running with no claim at all.
     */
    private static void releaseClaimIfOwned(final boolean claimAdopted, final String graphKey,
            final HeartbeatFileChannelLock updateLock) {
        if (!claimAdopted) {
            releaseClaim(graphKey, updateLock);
        }
    }

    static void setClaimEvaluationTrace(final AtomicInteger trace) {
        claimEvaluationTrace = trace;
    }

    static void setClaimIterationTrace(final AtomicInteger trace) {
        claimIterationTrace = trace;
    }

    protected LoopInterruptedCheck newLoopInterruptedCheck() {
        return new LoopInterruptedCheck(HeartbeatFileChannelLockRegistry.HEARTBEAT_INTERVAL);
    }

    private TimeSeriesUpdaterResult trackRemoteUpdate(final HeartbeatFileChannelLock updateLock,
            final String graphKey) throws IncompleteUpdateRetryableException {
        final IMutableReference<TimeSeriesUpdaterProgress> prevProgress = new MutableReference<>(
                TimeSeriesUpdaterProgress.EMPTY);
        final LoopInterruptedCheck loopCheck = newLoopInterruptedCheck();
        //true when this very task/pin holder re-demands its own key: the pass must NOT go through adoption-or-refuse,
        //it proceeds with the current published state, whatever it is
        boolean selfServedDemand = false;
        //register the pin wait in the wait-for graph and refuse it the moment the chain would close back onto this thread's own lock/pin/task: deterministic cycle abort, no timeout guessing; the caller's @Retry re-attempts the whole update once the chain has unwound
        WaitForGraph.beginWait(graphKey);
        try {
            while (true) {
                final AtomicInteger iterationTrace = claimIterationTrace;
                if (iterationTrace != null) {
                    iterationTrace.incrementAndGet();
                }
                final boolean claimedByThisJvm = isLockClaimedByThisJvm(updateLock.getFile());
                if (claimedByThisJvm
                        && !HeartbeatFileChannelLockRegistry.hasLiveLocalInstance(updateLock.getFile())) {
                    //same-JVM claim without a live registered instance: an orphaned result is stuck in the
                    //finalizer queue (a quiet heap delays it indefinitely) - nudge it so the NEXT tryLock
                    //iteration can steal the ghost claim instead of refusing the demand as cyclic
                    final long nowMillis = FDateMillis.nowMillis();
                    if (nowMillis - lastLocalGhostFinalizeNudgeMillis > 60000) {
                        lastLocalGhostFinalizeNudgeMillis = nowMillis;
                        LOG.warn("Forcing finalization for orphaned local heartbeat claim of table [%s] key [%s] - an unclosed TimeSeriesUpdaterResult is awaiting the warning finalizer; lastTryLockFailure=[%s]", table.getName(), key, updateLock.getLastTryLockFailureReason());
                        System.gc();
                        System.runFinalization();
                    }
                }
                if (WaitForGraph.isOwnPinHeldKey(graphKey)) {
                    //the task serving this very key pins it and its nested work demands it again: waiting for that
                    //pin would deadlock onto ourselves, and adopting or refusing a state this very pass produced
                    //would bootstrap-deadlock the mutual re-entrant demands - the demand simply proceeds with the
                    //current published state (possibly empty: our own output lands when this pass commits)
                    LOG.warn("Self-served key [%s] pinned by this task: the nested demand proceeds on the current"
                            + " published state without adoption", key);
                    selfServedDemand = true;
                    break;
                }
                if (WaitForGraph.wouldCloseCycle(graphKey)) {
                    if (WaitForGraph.isCycleOwnedByOwnDemandTree(graphKey)) {
                        //pin held inside our own demand tree: the pinned store version is the one the tree is consuming; adopt the current state instead of waiting (see ALazyDataUpdater.maybeUpdate for the full rationale)
                        LOG.warn("Deferring update of table [%s] and key [%s]: the blocking heartbeat pin is held inside our own demand tree - continuing on the consistent in-tree state: %s", table.getName(), key, WaitForGraph.describeCycle(graphKey));
                        break;
                    }
                    if (!WaitForGraph.shouldFallThroughAsCycleVictim(graphKey)) {
                        //foreign cycle but not the designated victim edge: the max-key participant yields (see
                        //WaitForGraph.shouldFallThroughAsCycleVictim), this patience is finite in practice because
                        //the victim's unwind releases the pins this wait needs
                        continue;
                    }
                    //NonBlockingRetryLater (NOT IncompleteUpdateRetryableException): this wait happens BEFORE this task
                    //acquired its pin, so it has mutated nothing - a delete/rebuild at this point would destroy the
                    //concurrent rebuild we are waiting for. fallthrough (scope inherited from the submitting demand
                    //retry) makes the task-level @Retry propagate this instead of spinning, failing the future,
                    //waking the joiner and letting its pins close for a clean convergence later
                    throw new FastNonBlockingRetryLaterRuntimeException(
                            ATimeSeriesUpdater.class.getSimpleName() + ".trackRemoteUpdate: waiting for the heartbeat"
                                    + " pin of table [" + table.getName() + "] and key [" + key
                                    + "] would close a wait-for cycle inside this JVM - aborting this update attempt"
                                    + " retryably: " + WaitForGraph.describeCycle(graphKey)
                                    + " localClaim=[" + claimedByThisJvm
                                    + ",marker=" + readLockMarker(updateLock.getFile())
                                    + ",registered=" + HeartbeatFileChannelLockRegistry.describeLocalClaim(updateLock.getFile())
                                    + ",tryLockFail=[" + updateLock.getLastTryLockFailureReason() + "]] " + WaitForGraph.describeAll());
                }
                if (updateFinishedFile.exists()) {
                    readUpdateProgress(prevProgress, updateFinishedFile);
                    break;
                }
                readUpdateProgress(prevProgress, updateProgressFile);
                if (loopCheck.checkClockNoInterrupt()) {
                    if (updateLock.tryLock()) {
                        try {
                            if (updateFinishedFile.exists()) {
                                readUpdateProgress(prevProgress, updateFinishedFile);
                                break;
                            } else {
                                throw new FastRetryLaterPendingRuntimeException(RetryLaterPendingRuntimeException.PENDING_PREFIX +
                                        "Update of another process timed out for table [" + table.getName() + "] and key ["
                                                + key + "]: " + updateLock.getFile().getAbsolutePath());
                            }
                        } finally {
                            updateLock.close();
                        }
                    } else if (claimedByThisJvm
                            && !HeartbeatFileChannelLockRegistry.hasLiveLocalInstance(updateLock.getFile())) {
                        //same-JVM claim with no live registered instance: an orphaned result awaiting finalization.
                        //Nudge the phantom through once per key/minute (quiet heaps delay finalization for ages,
                        //keeping the abandoned heartbeat claim beating and the OS file lock held)
                        final long nowMillis = FDateMillis.nowMillis();
                        if (nowMillis - lastLocalGhostFinalizeNudgeMillis > 60000) {
                            lastLocalGhostFinalizeNudgeMillis = nowMillis;
                            LOG.warn("Forcing finalization for orphaned local heartbeat claim of table [%s] key [%s] - an unclosed TimeSeriesUpdaterResult is awaiting the warning finalizer", table.getName(), key);
                            System.gc();
                            System.runFinalization();
                        }
                    } else if (claimedByThisJvm) {
                        /*
                         * The beating update lock is claimed by a still-open HeartbeatFileChannelLock instance of this
                         * very JVM whose holder is not part of a cycle this thread can see (e.g. a long legitimate
                         * iteration of another run): the graph check above refuses only truly cyclic waits, so this
                         * patience is safe. If it never resolves anyway, look for the "Finalizing unclosed
                         * TimeSeriesUpdaterResult" WARN carrying the creation stack trace of the leaked instance.
                         */
                        throw new FastRetryLaterPendingRuntimeException(RetryLaterPendingRuntimeException.PENDING_PREFIX + "Update lock of table [" + table.getName() + "] and key ["
                                + key + "] is beaten by this very JVM (owner ["
                                + HeartbeatFileChannelLockRegistry.HEARTBEAT_OWNER
                                + "]) although no local update() is active for this key: an unclosed"
                                + " TimeSeriesUpdaterResult leaked its HeartbeatFileChannelLock at ["
                                + updateLock.getFile().getAbsolutePath()
                                + "] - a same-JVM steal can never succeed, see the leaked-result WARNs in the"
                                + " log for the creation stack trace");
                    }
                }
                ALoggingTimeSeriesUpdater.FLUSH_LOG_INTERVAL.sleepNoInterrupt();
            }
        } finally {
            WaitForGraph.endWait(graphKey);
        }
        return adoptRemoteState(graphKey, selfServedDemand);
    }

    /**
     * Completes a remote-tracking wait:
     * <ul>
     * <li>the published store always wins (unchanged legacy adoption);</li>
     * <li>a self-served demand (this very task/pin holder re-demands its own key) proceeds with the current
     * published state whatever it is - only here a null updatedTo may be reported: the demanding nested read is a
     * scheduling decision, not a value decision, and this pass's own output lands at its commit; the callers
     * tolerate a null updatedTo (ALazyDataUpdater.doUpdate null-checks it before use, and the live precalc driver
     * guards it on the trading side);</li>
     * <li>anything else keeps the loud 'Adoption found empty store' NonBlockingRetryLater unchanged.</li>
     * </ul>
     */
    private TimeSeriesUpdaterResult adoptRemoteState(final String graphKey, final boolean selfServedDemand)
            throws NonBlockingRetryLaterRuntimeException {
        lookupTable.clearCaches();
        final FDate updatedTo = lookupTable.getLastValueEndTime();
        if (updatedTo == null && !selfServedDemand) {
            //adoption found an EMPTY store (the pinning context wiped it for a clean-state recompute): nothing to
            //adopt and this task mutated nothing - plain retryable WITHOUT any delete on our side (wiping here would
            //race the in-progress rebuild)
            throw new FastNonBlockingRetryLaterRuntimeException("Adoption found empty store for table [" + table.getName() + "] and key [" + key + "] - retrying after the pinning update lands");
        }
        onUpdateFinished();
        return new TimeSeriesUpdaterResult(updatedTo, null, null, null, graphKey);
    }

    private void doUpdate(final TimeSeriesWriteLockYield writeLockYield) throws IncompleteUpdateRetryableException {
        try (TimeSeriesUpdateTransaction<V> updateTransaction = lookupTable
                .newUpdateTransaction(shouldRedoLastFile(), redoDropsLastValue())) {
            //this attempt holds the key's table write lock, so its boundary commits publish and then yield it
            updateTransaction.setWriteLockYield(writeLockYield);
            //consumers mirroring this store's frontier (if any) hear about every published boundary
            final ITimeSeriesBoundaryCommitListener boundaryCommitListener = newBoundaryCommitListener();
            if (boundaryCommitListener != null) {
                updateTransaction.setBoundaryCommitListener(boundaryCommitListener);
            }
            final FDate updateFrom = updateTransaction.getUpdateFrom();
            final List<V> lastValues = updateTransaction.getLastValues();
            final long initialPrecedingMemoryOffset = updateTransaction.getPrecedingMemoryOffset();
            final long initialMemoryOffset = updateTransaction.getMemoryOffset();
            final long initialPrecedingValueCount = updateTransaction.getPrecedingValueCount();
            this.epochId = updateTransaction.getEpochLocalDataId();
            final ICloseableIterable<? extends V> source = getSource(updateFrom);
            if (source == null) {
                throw new NullPointerException("source is null");
            }
            //Which position does this attempt's redo expect the source to re-answer? Only the branch of
            //newUpdateTransaction that re-reads an '_incomplete_' tail and drops its last value leaves
            //resumeAfterEndTime null while carrying lastValues: a resume over a completed boundary sets it, and a
            //fresh store has no updateFrom at all.
            final FDate redoDroppedPosition = updateTransaction.getResumeAfterEndTime() == null
                    && !lastValues.isEmpty() ? updateFrom : null;
            //The end time of the first value this attempt actually TAKES from its source - not of the first value it
            //is handed, since a generous source re-offers everything below updateFrom and those are duplicates to be
            //dropped. That first taken value is where the dropped tail position has to come back from.
            final AtomicReference<FDate> sourceFirstTaken = new AtomicReference<>();
            final ICloseableIterable<? extends V> skippingSource;
            if (updateFrom != null) {
                final FDate resumeAfterEndTime = updateTransaction.getResumeAfterEndTime();
                skippingSource = new ASkippingIterable<V>(source) {

                    @Override
                    protected boolean skip(final V element) {
                        final FDate endTime = extractEndTime(element);
                        if (resumeAfterEndTime != null && !endTime.isAfterNotNullSafe(resumeAfterEndTime)) {
                            //this attempt continues a published boundary of an attempt that died mid-pass: the store
                            //already holds everything up to that value, a source that hands it out again must not
                            //have it written a second time
                            return true;
                        }
                        //ensure we add no duplicate values
                        if (endTime.isBeforeNotNullSafe(updateFrom)) {
                            return true;
                        }
                        sourceFirstTaken.compareAndSet(null, endTime);
                        return false;
                    }
                };
            } else {
                skippingSource = source;
            }

            final ITimeSeriesUpdaterInternalMethods<K, V> internalMethods = new ITimeSeriesUpdaterInternalMethods<K, V>() {

                @Override
                public K getKey() {
                    return key;
                }

                @Override
                public ISerde<V> getValueSerde() {
                    return valueSerde;
                }

                @Override
                public TimeSeriesLookupStorageCache<K, V> getLookupTable() {
                    return lookupTable;
                }

                @Override
                public ITimeSeriesDB<K, V> getTable() {
                    return table;
                }

                @Override
                public FDate extractStartTime(final V element) {
                    return ATimeSeriesUpdater.this.extractStartTime(element);
                }

                @Override
                public FDate extractEndTime(final V element) {
                    return ATimeSeriesUpdater.this.extractEndTime(element);
                }

                @Override
                public void onFlush(final ITimeSeriesUpdateProgress relativeProgress, final long flushIndex) {
                    lastFlushIndex.set(flushIndex);
                    unflushedValueCount.set(0);
                    flushedValueCount.addAndGet(relativeProgress.getValueCount());
                    if (minTime == null) {
                        minTime = relativeProgress.getMinTime();
                    }
                    maxTime = relativeProgress.getMaxTime();
                    ATimeSeriesUpdater.this.onFlush(relativeProgress, flushIndex);
                    writeUpdateProgress(updateProgressFile, false);
                }

                @Override
                public void onElement(final ITimeSeriesUpdateProgress relativeProgress, final long relativeCount) {
                    unflushedValueCount.addAndGet(relativeCount);
                    ATimeSeriesUpdater.this.onElement(relativeProgress, relativeCount);
                    writeUpdateProgress(updateProgressFile, false);
                }

                @Override
                public boolean shouldRedoLastFile() {
                    return ATimeSeriesUpdater.this.shouldRedoLastFile();
                }

                @Override
                public String getEpochLocalDataId() {
                    return updateTransaction.getEpochLocalDataId();
                }

            };
            //A redo of the standalone '_incomplete_' shard drops that shard's last value and expects the source to
            //answer that position again: the pass replays the same input and regenerates that bar, so the redo path is
            //deliberately checkless - whatever the source answers for the position is what gets published. What it is
            //not is silent: lastValues are always staged (that is what makes redoDroppedPosition non-null), so this
            //attempt does replace the tail, and if the source cannot answer the dropped position the chain loses it.
            //The report below names that; guarding it is not this class's job - the fleet ruling puts supply silence
            //in the verdict layer.
            final FlatteningIterable<? extends V> flatteningSources = new FlatteningIterable<>(lastValues,
                    skippingSource);

            if (shouldWriteInParallel()) {
                ParallelUpdateProgress.doUpdate(updateTransaction, internalMethods, initialPrecedingMemoryOffset,
                        initialMemoryOffset, initialPrecedingValueCount, flatteningSources);
            } else {
                if (IMemoryMappedFile.isSegmentSizeExceeded(Long.MAX_VALUE)) {
                    SequentialChunkedUpdateProgress.doUpdate(updateTransaction, internalMethods,
                            initialPrecedingMemoryOffset, initialMemoryOffset, initialPrecedingValueCount,
                            flatteningSources);
                } else {
                    SequentialContinuousUpdateProgress.doUpdate(updateTransaction, internalMethods,
                            initialPrecedingMemoryOffset, initialMemoryOffset, initialPrecedingValueCount,
                            flatteningSources);
                }
            }
            //all values consumed without exception: publish the staged index now (close() alone must not commit a
            //possibly partial attempt)
            updateTransaction.commit();
            reportRedoCoverageGap(redoDroppedPosition, sourceFirstTaken.get());
        }
    }


    /**
     * A claim file deleted by its releasing holder between this wait's poll iterations is a normal absent state, not a
     * failure: util's {@code Files.readFileToStringNoThrow} rethrows the IOException despite its name, so the direct
     * call used to abort adoption when the child finished and removed the claim. Absent or unreadable means "not
     * claimed by this JVM"; a real same-JVM claim is still visible while its file exists.
     */
    private static boolean isLockClaimedByThisJvm(final File updateLockFile) {
        final AtomicInteger trace = claimEvaluationTrace;
        if (trace != null) {
            trace.incrementAndGet();
        }
        try {
            return HeartbeatFileChannelLockRegistry.isLockClaimedByThisJvm(updateLockFile);
        } catch (final RuntimeException e) {
            return false;
        }
    }

    private String readLockMarker(final File lockFile) {
        try {
            final File marker = new File(lockFile.getAbsolutePath()
                    + HeartbeatFileChannelLockRegistry.HEARTBEAT_EXTENSION);
            final File source = marker.exists() ? marker : lockFile;
            if (!source.exists()) {
                return "<none>";
            }
            final String content = Files.readFileToString(source);
            return content.length() > 200 ? content.substring(0, 200) : content;
        } catch (final Throwable t2) {
            return "<unreadable:" + t2.getMessage() + ">";
        }
    }

    private void writeUpdateProgress(final File updateProgressFile, final boolean forced) {
        if (forced) {
            writeUpdateProgressLock.lock();
            try {
                final long nowMillis = FDateMillis.nowMillis();
                TimeSeriesUpdaterProgress.writeUpdateProgress(updateProgressFile, updateStart, lastFlushIndex.get(),
                        flushedValueCount.get(), minTime, maxTime);
                lastWriteUpdateProgressMillis.set(nowMillis);
            } finally {
                writeUpdateProgressLock.unlock();
            }
        } else {
            final long nowMillis = FDateMillis.nowMillis();
            if (ALoggingTimeSeriesUpdater.FLUSH_LOG_INTERVAL
                    .isLessThanMillis(nowMillis - lastWriteUpdateProgressMillis.get())) {
                if (writeUpdateProgressLock.tryLock()) {
                    try {
                        TimeSeriesUpdaterProgress.writeUpdateProgress(updateProgressFile, updateStart,
                                lastFlushIndex.get(), flushedValueCount.get(), minTime, maxTime);
                        lastWriteUpdateProgressMillis.set(nowMillis);
                    } finally {
                        writeUpdateProgressLock.unlock();
                    }
                } else {
                    //The progress file is the only thing a waiter, another process, or a later reader can see about a
                    //long attempt. The interval gate above closes only on a SUCCESSFUL write, so this arm repeats at
                    //every flush interval while the lock is held elsewhere - hence debug, not warn.
                    LOG.debug("Update progress of table [%s] key [%s] not written: the progress lock is held",
                            table.getName(), key);
                }
            }
        }
    }

    private void readUpdateProgress(final IMutableReference<TimeSeriesUpdaterProgress> prevProgress,
            final File updateProgressFile) {
        final TimeSeriesUpdaterProgress progress = TimeSeriesUpdaterProgress.readUpdateProgress(updateProgressFile);
        if (progress == null) {
            return;
        }
        final TimeSeriesUpdaterProgress prevProgressValue = prevProgress.get();
        this.owner = progress.getOwner();
        final boolean firstProgress = this.updateStart == null;
        this.updateStart = progress.getUpdateStart();
        if (firstProgress) {
            onUpdateStarted(progress.getUpdateStart());
        }
        this.minTime = progress.getMinTime();
        this.maxTime = progress.getMaxTime();
        if (prevProgressValue.getFlushIndex() != progress.getFlushIndex()) {
            this.lastFlushIndex.set(progress.getFlushIndex());
            this.unflushedValueCount.set(0);
            this.flushedValueCount.set(progress.getValueCount());
            onFlush(progress.asRelativeProgress(prevProgressValue), progress.getFlushIndex());
        } else {
            final long unflushedValues = progress.getValueCount() - flushedValueCount.get();
            final long unflushedValuesBefore = unflushedValueCount.getAndSet(unflushedValues);
            final long relativeCount = unflushedValues - unflushedValuesBefore;
            onElement(progress.asRelativeProgress(prevProgressValue), relativeCount);
        }
    }

    protected boolean shouldWriteInParallel() {
        //LZ4HC should be compressed in parallel
        return Executors.getCpuThreadPoolCount() > 1;
    }

    /**
     * The boundary-commit notification attached to this attempt's update transaction (null = silent, the default):
     * every segment boundary the attempt publishes reports its new frontier to the listener, so consumers above
     * the store can advance mirrored frontier keys with each published segment instead of only after a complete
     * update. The hook is read once per attempt at transaction creation.
     */
    protected ITimeSeriesBoundaryCommitListener newBoundaryCommitListener() {
        return null;
    }

    /**
     * Did the source answer a redo with the position the redo dropped? The dropped value's own end time is what the
     * attempt re-asks from, so the healthy first value taken ends exactly there; a first value ending strictly later
     * means the source's coverage has moved past that position and the value will not come back into the republished
     * chain. Extracted as a pure function because the truth table is worth pinning without a store.
     */
    static boolean redoCoverageMissing(final FDate droppedPosition, final FDate firstTakenEndTime) {
        return droppedPosition != null && firstTakenEndTime != null
                && firstTakenEndTime.isAfterNotNullSafe(droppedPosition);
    }

    /**
     * One line per dropped position this attempt could not get back, written after the pass published. A redo always
     * stages its re-read tail, so when this runs the chain has genuinely been replaced - which is why a source that
     * took nothing at or above the position is also a loss (null first value). Not guarded, not retried: guarding it
     * would be the store-side immutability check the fleet ruled out, and the verdict layer above owns the supply
     * question. Bounded per position because the live subscription storages re-attempt the same frontier on their
     * check interval, and an unconditional WARN there is the repeat-noise shape this fleet has already paid for once.
     */
    private void reportRedoCoverageGap(final FDate droppedPosition, final FDate firstTakenEndTime) {
        if (droppedPosition == null) {
            return;
        }
        if (firstTakenEndTime != null && !redoCoverageMissing(droppedPosition, firstTakenEndTime)) {
            //the source answered the position itself - the healthy redo
            return;
        }
        if (droppedPosition.equals(lastRedoCoverageGap)) {
            //same frontier as the last report: the state has not changed
            return;
        }
        lastRedoCoverageGap = droppedPosition;
        LOG.warn("Redo of key [%s] dropped its '_incomplete_' tail position [%s] and the source did not answer it:"
                        + " the first value taken ends at [%s], so that value is missing from the republished chain",
                key, droppedPosition, firstTakenEndTime);
    }

    /**
     * The tail position the most recent update attempt of this updater could not re-ask during its redo, or null when
     * the redo got that position back. Reported for the same reason as the warning: otherwise the loss is
     * indistinguishable from a gap the series genuinely has.
     */
    public FDate getLastRedoCoverageGap() {
        return lastRedoCoverageGap;
    }

    protected boolean shouldRedoLastFile() {
        //redo last file so that we can update an incomplete last bar
        return true;
    }

    /**
     * Whether a redo of the {@code '_incomplete_'} tail shard may drop that shard's last record (see
     * {@code TimeSeriesLookupStorageCache.newUpdateTransaction}). True is the existing behaviour and belongs to
     * period-valued stores, where the last record can be a bar whose window has not closed. A point-valued store -
     * ticks, trades - has no half-written records, and for it the drop is silent content loss whenever the supply
     * cannot re-answer the position, so those callers override this to false.
     */
    protected boolean redoDropsLastValue() {
        return true;
    }

    protected abstract ICloseableIterable<? extends V> getSource(FDate updateFrom)
            throws IncompleteUpdateRetryableException;

    protected abstract void onUpdateStarted(FDate updateStart);

    protected abstract void onUpdateFinished();

    protected abstract FDate extractStartTime(V element);

    protected abstract FDate extractEndTime(V element);

    @Override
    public Percent getProgress() {
        return getProgress(getMinTime(), getMaxTime());
    }

    public File getUpdateProgressFile() {
        return updateProgressFile;
    }

    public File getUpdateFinishedFile() {
        return updateFinishedFile;
    }

    protected abstract void onFlush(ITimeSeriesUpdateProgress relativeProgress, long flushIndex);

    protected abstract void onElement(ITimeSeriesUpdateProgress relativeProgress, long pendingCount);

}
