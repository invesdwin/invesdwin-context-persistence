package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.io.File;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.ATimeSeriesDB;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.concurrent.Executors;
import de.invesdwin.util.concurrent.WrappedExecutorService;
import de.invesdwin.util.concurrent.nested.ANestedExecutor;
import de.invesdwin.util.concurrent.lock.ILock;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.FTimeUnit;
import de.invesdwin.util.time.duration.Duration;

/**
 * Who owns the attempt claim on the demand route.
 * <p>
 * The store's ordering law is that a claim is never asked while an outer lock region is open. On the demand route that
 * outer region used to be the frame's table write hold, with the attempt's claim ask underneath it - the mirror of the
 * {@code claim -> table} edge the publish-then-yield creates when it takes the chain back, and together the two edges
 * are one cycle to the detector (measured on 2026-12-14: a demand-shaped attempt under a held table lock reported
 * {@code table <-> claim} and aborted). The frame now claims FIRST and the updater adopts that claim, so every
 * acquisition on the route reads claim -&gt; table. These cells pin both halves: the adoption, and the unwind - no
 * path may leave a beating claim behind, least of all one that never reached its pass.
 */
@NotThreadSafe
public class LazyDataUpdaterAttemptClaimTest extends ATest {

    private static final String KEY = "claimOwnerKey";
    private File baseDirectory;
    private ANestedExecutor nestedExecutor;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY,
                LazyDataUpdaterAttemptClaimTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
        nestedExecutor = new ANestedExecutor("attemptClaimTest") {
            @Override
            protected WrappedExecutorService newNestedExecutor(final String nestedName) {
                return Executors.newFixedThreadPool(nestedName, 2);
            }
        };
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        if (nestedExecutor != null) {
            nestedExecutor.close();
        }
        Files.deleteQuietly(baseDirectory);
    }

    @Test
    public void testTheFrameHoldsTheClaimThroughThePassAndReleasesItAfterwards() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("adopted");
        final File progressFile = table.getLookupTableCache(KEY).getUpdateProgressFile();
        final AtomicReference<Object> claimSeenByThePass = new AtomicReference<>();
        final AtomicInteger passes = new AtomicInteger();

        final ClaimProbeUpdater updater = new ClaimProbeUpdater(table, progressFile, claimSeenByThePass, passes,
                nestedExecutor);
        updater.maybeUpdate(true);

        Assertions.assertThat(passes.get()).as("the pass must actually have run").isEqualTo(1);
        Assertions.assertThat(claimSeenByThePass.get())
                .as("from inside the pass, the claim this thread holds is the DEMAND layer's")
                .isNotNull();
        //a released claim unlinks its file; asking the registry instead would throw on the absent file
        //(readFileToStringNoThrow does NOT swallow - a fleet trap already on record)
        Assertions.assertThat(new File(progressFile.getAbsolutePath() + ".lock"))
                .as("the claim is gone once the attempt returns")
                .doesNotExist();
    }

    @Test
    public void testARefusedTableAcquireStillReleasesTheClaim() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("refusedAcquire");
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
        final File progressFile = lookup.getUpdateProgressFile();
        //a foreign read hold is what refuses an attempt's table acquire; it is taken from another thread because this
        //thread's own read holds get parked by the attempt on purpose
        final ILock readLock = table.getTableLock(KEY).readLock();
        final AtomicBoolean readHeld = new AtomicBoolean();
        final Thread holder = new Thread(() -> {
            final ILock rl = table.getTableLock(KEY).readLock();
            if (rl.tryLockNoInterrupt(new Duration(2, FTimeUnit.SECONDS))) {
                readHeld.set(true);
                try {
                    while (readHeld.get()) {
                        try {
                            FTimeUnit.MILLISECONDS.sleep(20);
                        } catch (final InterruptedException e) {
                            Thread.currentThread().interrupt();
                            break;
                        }
                    }
                } finally {
                    rl.unlock();
                }
            }
        }, "claimTestReader");
        holder.start();
        while (!readHeld.get() && holder.isAlive()) {
            try {
                FTimeUnit.MILLISECONDS.sleep(5);
            } catch (final InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        Assertions.checkTrue(readHeld.get(), "the fixture reader never got the read side");
        try {
            final AtomicInteger passes = new AtomicInteger();
            final ClaimProbeUpdater updater = new ClaimProbeUpdater(table, progressFile, new AtomicReference<>(),
                    passes, nestedExecutor);
            updater.setAttemptWriteLockWait(new Duration(1, FTimeUnit.SECONDS));
            Throwable failure = null;
            try {
                updater.maybeUpdate(true);
            } catch (final Throwable t) {
                failure = t;
            }
            Assertions.assertThat(failure).as("a refused table acquire must surface as a verdict, not silence")
                    .isNotNull();
            Assertions.assertThat(passes.get()).as("the pass must not run under a refused table lock").isZero();
        } finally {
            readHeld.set(false);
            holder.join(5000);
        }
        Assertions.assertThat(new File(progressFile.getAbsolutePath() + ".lock"))
                .as("the claim unwinds even on a path that never reached its pass")
                .doesNotExist();
    }

    /** An {@code ALazyDataUpdater} that records the claim state it sees from inside the attempt. */
    @NotThreadSafe
    private static final class ClaimProbeUpdater extends ALazyDataUpdater<String, FDate> {

        private final ATimeSeriesDB<String, FDate> table;
        private final File progressFile;
        private final AtomicReference<Object> claimSeenByThePass;
        private final AtomicInteger passes;
        private final ANestedExecutor nestedExecutor;
        private Duration attemptWriteLockWait;

        private ClaimProbeUpdater(final ATimeSeriesDB<String, FDate> table, final File progressFile,
                final AtomicReference<Object> claimSeenByThePass, final AtomicInteger passes,
                final ANestedExecutor nestedExecutor) {
            super(KEY);
            this.table = table;
            this.progressFile = progressFile;
            this.claimSeenByThePass = claimSeenByThePass;
            this.passes = passes;
            this.nestedExecutor = nestedExecutor;
        }

        private void setAttemptWriteLockWait(final Duration attemptWriteLockWait) {
            this.attemptWriteLockWait = attemptWriteLockWait;
        }

        @Override
        protected void innerMaybeUpdate(final String key) {
            passes.incrementAndGet();
            claimSeenByThePass.set(TimeSeriesAttemptClaim.find(progressFile));
            try (TimeSeriesUpdaterResult result = doUpdate(FDateBuilder.newDate(2020, 1, 2))) {
                Assertions.checkNotNull(result);
            } catch (final Exception e) {
                throw new RuntimeException(e);
            }
        }

        @Override
        protected Duration newUpdateAttemptWriteLockWait() {
            return attemptWriteLockWait != null ? attemptWriteLockWait : super.newUpdateAttemptWriteLockWait();
        }

        @Override
        protected ANestedExecutor getNestedExecutor() {
            return nestedExecutor;
        }

        @Override
        protected ATimeSeriesDB<String, FDate> getTable() {
            return table;
        }

        @Override
        protected ICloseableIterable<? extends FDate> downloadElements(final String key, final FDate fromDate) {
            return WrapperCloseableIterable.maybeWrap(List.of(FDateBuilder.newDate(2020, 1, 1),
                    FDateBuilder.newDate(2020, 1, 2)));
        }

        @Override
        protected String getElementsName() {
            return "claim probe values";
        }

        @Override
        protected FDate extractStartTime(final FDate element) {
            return element;
        }

        @Override
        protected FDate extractEndTime(final FDate element) {
            return element;
        }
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
                return 2;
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

}
