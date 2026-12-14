package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.util.function.IntSupplier;

import javax.annotation.concurrent.NotThreadSafe;

import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesProperties;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.concurrent.lock.readwrite.IReentrantWriteLock;
import de.invesdwin.util.time.duration.Duration;

/**
 * Publish-then-yield: the handle through which one update attempt gives up the key's table write lock at a boundary
 * commit and takes it back before continuing with the next batch.
 * <p>
 * It releases EVERY level this thread holds on that lock, not one. The demand entry
 * ({@code ALazyDataUpdater.runUpdateAttemptUnderWriteLock}) takes the key's table write lock and the pass re-acquires
 * the same object inside {@code ATimeSeriesUpdater.update()}, so a single {@code unlock()} only moved the hold count
 * from 2 to 1: the lock stayed owned, {@code tryLock} succeeded reentrantly, and the window the yield exists for never
 * opened - measured on 2026-12-14 (a competing reader landed in 1 ms with one holder and never, across 51 boundaries,
 * with two). Releasing the whole chain is what gives iterators parked on the read side their window.
 * <p>
 * The re-acquire is bounded by {@link TimeSeriesProperties#UPDATE_YIELD_ACQUIRE_WRITE_LOCK_TIMEOUT}: a reader that
 * still holds the read side past that window ends the attempt cleanly instead of the writer convoying on its own key
 * forever - the published prefix is the resume point, so the clean end costs no progress.
 * <p>
 * Releasing the chain also lets a {@link #GENERATION_MOVED} verdict happen, and that is a feature rather than a cost:
 * a wipe of this key's generation ({@code ATimeSeriesDB.deleteRange} -&gt;
 * {@code TimeSeriesLookupStorageCache.deleteAll}, which takes no update claim and today may force its way through
 * anyway while the attempt still holds the table lock) moves the version lease, and {@code MemoryFiles} resolves the data directory per segment
 * from that lease. Continuing afterwards would write later segments into a NEW generation while the transaction's
 * offsets, {@code precedingValueCount} and {@code prevSummary} chain from the deleted one - an inconsistency that
 * {@code MemoryFiles.assertMaybeFirstSummary} cannot see (it only checks the internal consistency of the offset triple,
 * :144-168) and that {@code isEmptyOrInconsistent} later answers by wiping the whole directory. So a moved token ends
 * the attempt at the published boundary, exactly like a declined re-acquisition.
 */
@NotThreadSafe
final class TimeSeriesWriteLockYield {

    //after releasing the write lock, let the readers parked on it actually land in the read side before contending
    //for re-acquisition: on this non-fair read-write lock a writer that releases and immediately tryLocks usually
    //wins its own race, which would make the released window no window at all.
    //
    //This sleep is what a yield COSTS, and it is why the yield rides the publish cadence rather than running at every
    //completed segment: measured on a dev box 2026-11-14 with one 4,000 segment pass, yielding per segment takes 23,358 ms
    //against 4,705 ms when it happens once per 10 segments, with byte-identical index output (276,783 B) and identical
    //payload file counts (401) - the whole delta is this sleep. And since the attempt holds the key's heartbeat update
    //lock for its pass, a 5x longer pass makes every reader of the key wait longer in aggregate: finer windows here are
    //not a fairer store, they are a slower writer.
    private static final long WINDOW_GRACE_MILLIS = 5;

    /** Why one boundary's yield ended the way it did - reported so the attempt's end names the real cause. */
    enum YieldOutcome {
        /** the whole chain is back in this thread's hands; the pass continues single-writing */
        REACQUIRED,
        /** readers of the key kept the lock past the window */
        LOCK_KEPT_BY_READERS,
        /** somebody wiped this key's generation inside the window; continuing would bridge two generations */
        GENERATION_MOVED,
        /** this thread was interrupted, so neither the write nor the single-writer invariant can be re-established */
        INTERRUPTED
    }

    private final IReentrantWriteLock writeLock;
    private final Duration reacquireTimeout;
    private final IntSupplier generationLeaseVersion;

    private int expectedGenerationLease;
    /** How many levels of this lock the writing thread currently carries, per this lease's accounting. */
    private int heldLevels;
    /** Whether the attempt's OWN level is among them - the only one this lease may give back at the end. */
    private boolean ownsAttemptLevel;
    private Runnable windowObserver;

    TimeSeriesWriteLockYield(final IReentrantWriteLock writeLock,
            final Duration reacquireTimeout,
            final IntSupplier generationLeaseVersion) {
        this.writeLock = writeLock;
        this.reacquireTimeout = reacquireTimeout;
        this.generationLeaseVersion = generationLeaseVersion;
        //the token is captured when the lease is attached, i.e. before the pass stages its first segment. One number
        //is enough for the wipe paths: ATimeSeriesDB.deleteRange goes through
        //TimeSeriesLookupStorageCache.deleteAll(), whose first act is incrementVersion() on this same lease, so any
        //wipe of this key - claim-free or forced - moves it.
        this.expectedGenerationLease = generationLeaseVersion.getAsInt();
        this.heldLevels = writeLock.getHoldCount();
        this.ownsAttemptLevel = this.heldLevels > 0;
    }

    /** Test seam - see {@link #yieldAndTryReacquire()}: runs inside the released window, on the writing thread. */
    void setWindowObserver(final Runnable windowObserver) {
        this.windowObserver = windowObserver;
    }

    boolean isHeld() {
        return heldLevels > 0;
    }

    /** How many levels of this lock this thread still carries - in a chain-releasing world the frame's own finally needs it. */
    int getHeldLevels() {
        return heldLevels;
    }

    /**
     * Releases every level this thread holds on the table write lock at a published boundary and tries to take them
     * all back.
     */
    YieldOutcome yieldAndTryReacquire() {
        Assertions.checkTrue(heldLevels > 0, "the update attempt must hold the table write lock [%s] to yield it",
                writeLock.getName());
        final int depth = writeLock.getHoldCount();
        for (int i = 0; i < depth; i++) {
            writeLock.unlock();
        }
        heldLevels = 0;
        try {
            Thread.sleep(WINDOW_GRACE_MILLIS);
            if (windowObserver != null) {
                //measurement seam: runs at the point where this thread provably holds NO level of the lock. It exists
                //because the alternative is racing a 5 ms window from another thread, which measures scheduling rather
                //than the semantics under test - namely that the whole reentrant chain is out, not one level of it.
                windowObserver.run();
            }
            int taken = 0;
            for (int i = 0; i < depth; i++) {
                if (!writeLock.tryLock(reacquireTimeout)) {
                    //hand back whatever we did take, so after a failed yield this thread holds NO level of this lock
                    //and every enclosing finally can release through the lease or skip, never double-unlock
                    releaseLevels(taken);
                    return YieldOutcome.LOCK_KEPT_BY_READERS;
                }
                taken++;
            }
            heldLevels = taken;
            final int nowGeneration = generationLeaseVersion.getAsInt();
            if (nowGeneration != expectedGenerationLease) {
                releaseLevels(taken);
                return YieldOutcome.GENERATION_MOVED;
            }
            return YieldOutcome.REACQUIRED;
        } catch (final InterruptedException e) {
            //an interrupted attempt cannot continue writing nor re-establish the single-writer invariant: end it like
            //a failed re-acquisition, the published boundaries stay
            Thread.currentThread().interrupt();
            releaseLevels(heldLevels);
            return YieldOutcome.INTERRUPTED;
        }
    }

    /**
     * Attempt-end path: gives back the attempt's OWN level and no other. The boundary yield released the whole
     * reentrant chain and took the same number back, so at this point the count includes levels belonging to outer
     * holders (the demand frame, a segment-init route) whose own finallys release them - releasing them here instead
     * would leave those outer regions unprotected from the moment the attempt closed, which is a different and worse
     * invariant than the one this class exists to open.
     */
    void releaseIfHeld() {
        if (ownsAttemptLevel && heldLevels > 0) {
            writeLock.unlock();
            heldLevels--;
        }
        ownsAttemptLevel = false;
    }

    /**
     * A failed yield hands back every level it did take and owns nothing further: at that point the writing thread
     * holds no level of this lock at all, outer frames included - which is exactly why those frames' finallys must be
     * guarded. The published boundary stays, so the cost is one re-derived prefix, not corruption.
     */
    private void releaseLevels(final int levels) {
        for (int i = 0; i < levels; i++) {
            writeLock.unlock();
        }
        heldLevels = 0;
        ownsAttemptLevel = false;
    }

    String describeGenerationLease() {
        return "at attach=" + expectedGenerationLease + ", now=" + generationLeaseVersion.getAsInt();
    }

}
