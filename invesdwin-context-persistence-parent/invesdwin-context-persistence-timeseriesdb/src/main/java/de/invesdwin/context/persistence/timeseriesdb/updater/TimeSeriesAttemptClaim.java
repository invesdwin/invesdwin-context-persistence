package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.io.File;

import javax.annotation.concurrent.NotThreadSafe;

import de.invesdwin.context.log.Log;
import de.invesdwin.context.persistence.timeseriesdb.ITimeSeriesDB;
import de.invesdwin.util.collections.factory.ILockCollectionFactory;
import de.invesdwin.util.collections.fast.IFastIterableMap;
import de.invesdwin.util.concurrent.graph.WaitForGraph;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLock;

/**
 * The cross-process attempt claim of a key ({@code <update.progress>.lock}), when it is taken by the DEMAND layer
 * rather than by the innermost updater.
 * <p>
 * Why the layer matters: the store's lock-ordering law is that a claim is never asked while an outer lock region is
 * open, because the pass re-enters the key's table write lock from inside the claim - the two edges
 * {@code table -> claim} and {@code claim -> table} are one cycle to the detector, and the measured production case of
 * it was an unbounded mutual wait between two updaters of one key (2026-12-14 02:03:29, thread ChartView_LOADI).
 * The demand frame used to hold the table write lock across the whole attempt, so the attempt's claim ask happened
 * under it. Taking the claim FIRST, at the layer that also wants the table lock, makes every acquisition on this route
 * go the one way: claim, then table.
 * <p>
 * The claim is registered per thread and per claim file, so {@code ATimeSeriesUpdater.update()} can ADOPT it instead of
 * asking again: a second ask for the same file from the same JVM would be refused by the overlapping-ask arm and the
 * attempt would take the remote-update adoption path for a claim this very thread already owns. The owner of the claim
 * (the frame) is also the one that releases it, so no updater path may close an adopted claim - a beating claim with
 * no attempt behind it is the failure this pair of classes exists to avoid.
 */
@NotThreadSafe
final class TimeSeriesAttemptClaim {

    private static final Log LOG = new Log(TimeSeriesAttemptClaim.class);

    //house map factory, not java.util.HashMap: the checkstyle rule that bans the bare constructor applies here too
    private static final ThreadLocal<IFastIterableMap<String, TimeSeriesAttemptClaim>> CLAIMS_BY_THREAD =
            new ThreadLocal<IFastIterableMap<String, TimeSeriesAttemptClaim>>() {
        @Override
        protected IFastIterableMap<String, TimeSeriesAttemptClaim> initialValue() {
            return ILockCollectionFactory.getInstance(false).newFastIterableMap();
        }
    };

    private final HeartbeatFileChannelLock updateLock;
    private final String graphKey;
    private final String claimPath;

    private TimeSeriesAttemptClaim(final HeartbeatFileChannelLock updateLock, final String graphKey,
            final String claimPath) {
        this.updateLock = updateLock;
        this.graphKey = graphKey;
        this.claimPath = claimPath;
    }

    /**
     * Claims the key for an attempt without holding the key's table write lock. Null when another attempt already owns
     * the claim - the caller then defers exactly as {@code ATimeSeriesUpdater.update()} would.
     */
    static <K> TimeSeriesAttemptClaim acquire(final ITimeSeriesDB<K, ?> table, final K key,
            final File updateProgressFile) {
        final File claimFile = new File(updateProgressFile.getAbsolutePath() + ".lock");
        final HeartbeatFileChannelLock lock = new HeartbeatFileChannelLock(claimFile) {
            @Override
            protected boolean isThreadLockEnabled() {
                return true;
            }
        };
        if (!lock.tryLock()) {
            //read the reason before close(): after that the lock has no state left to ask, and the refusal is the only
            //evidence of WHY this attempt deferred to another one. The caller logs the deferral it acts on; without this
            //line the two shapes - foreign process holding the claim, and an overlapping ask from this JVM - are
            //indistinguishable in the log.
            LOG.debug("Attempt claim of table [%s] key [%s] declined at [%s]: %s", table.getName(), key, claimFile,
                    lock.getLastTryLockFailureReason());
            lock.close();
            return null;
        }
        final String keyStr = table.innerHashKeyToString(key);
        final String graphKey = WaitForGraph.newKey(table.getName(), keyStr);
        WaitForGraph.pinAcquired(graphKey);
        final TimeSeriesAttemptClaim claim = new TimeSeriesAttemptClaim(lock, graphKey, claimFile.getAbsolutePath());
        CLAIMS_BY_THREAD.get().put(claim.claimPath, claim);
        return claim;
    }

    /** The claim this thread already holds for this progress file, if any - the adoption lookup. */
    static TimeSeriesAttemptClaim find(final File updateProgressFile) {
        return CLAIMS_BY_THREAD.get().get(new File(updateProgressFile.getAbsolutePath() + ".lock").getAbsolutePath());
    }

    HeartbeatFileChannelLock getUpdateLock() {
        return updateLock;
    }

    String getGraphKey() {
        return graphKey;
    }

    /** Releases the pin and the claim; the acquirer calls this on every path, including a failed table acquire. */
    void release() {
        CLAIMS_BY_THREAD.get().remove(claimPath);
        WaitForGraph.pinReleased(graphKey, Thread.currentThread());
        updateLock.close();
    }

}
