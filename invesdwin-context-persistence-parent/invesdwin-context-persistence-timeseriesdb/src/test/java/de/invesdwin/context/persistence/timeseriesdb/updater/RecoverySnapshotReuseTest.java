package de.invesdwin.context.persistence.timeseriesdb.updater;

import java.io.File;
import java.io.FileFilter;
import java.io.FilenameFilter;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.integration.compression.ICompressionFactory;
import de.invesdwin.context.integration.filechannel.nio.atomic.AtomicNioFileChannel;
import de.invesdwin.context.persistence.timeseriesdb.ATimeSeriesDB;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupMode;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesLookupStorageCache;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.data.TimeSeriesDirectoryHashKeyVersionData;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummary;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummarySerde;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFiles;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.lookup.AMemoryFileSummarySerializingCollection;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.lookup.MemoryFileMetadata;
import de.invesdwin.context.persistence.timeseriesdb.updater.progress.ITimeSeriesUpdateProgress;
import de.invesdwin.context.system.properties.ICloseableProperties;
import de.invesdwin.context.system.properties.IProperties;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.factory.ILockCollectionFactory;
import de.invesdwin.util.collections.iterable.ICloseableIterable;
import de.invesdwin.util.collections.iterable.WrapperCloseableIterable;
import de.invesdwin.util.concurrent.lock.file.HeartbeatFileChannelLockRegistry;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.string.Charsets;
import de.invesdwin.util.lang.string.description.TextDescription;
import de.invesdwin.util.marshallers.serde.ISerde;
import de.invesdwin.util.marshallers.serde.basic.FDateSerde;
import de.invesdwin.util.math.decimal.scaled.Percent;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.millis.FDateMillis;

/**
 * Counters for the recovery sweep's directory and properties snapshots: one directory listing per sweep (including a
 * prune-refused sweep and the abort path) and one lazily-loaded memory.properties wrapper per walk, shared by chain
 * base, attested generation and byte high-water reads. The trailing hasPublishedBytesWithoutIndex check reuses the
 * existing-name set instead of filtering directory listings again.
 */
@NotThreadSafe
public class RecoverySnapshotReuseTest extends ATest {

    private static final int BATCH_FLUSH_INTERVAL = 4;
    private static final String KEY = "snapshotReuseKey";

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY, RecoverySnapshotReuseTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    /**
     * A prune-refused sweep lists the directory once and lazily loads memory.properties once, even though chain base,
     * expected generation/size and the refused-generation protection walk all read it.
     */
    @Test
    public void pruneRefusedSweepListsAndLoadsPropertiesOnce() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("pruneRefusedSnapshot");
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
        for (int i = 1; i <= 3; i++) {
            newUpdater(table, KEY, WrapperCloseableIterable.maybeWrap(newValues(1, 4 * i)), false).update().close();
        }
        final File dataDirectory = lookup.getDirectoryHashKeyVersionMemory()
                .getDirectoryHashKeyVersionDataShared();
        final int chainBase = readChainBase(lookup);
        Assertions.checkTrue(chainBase >= 2, "the scenario needs a superseded range below the base: " + chainBase);

        final CountingFile countingDirectory = new CountingFile(dataDirectory);
        final CountingMetadata countingMetadata = new CountingMetadata(countingDirectory);
        final TimeSeriesLookupStorageCache<String, FDate> countingCache = countingLookup(table, lookup, countingDirectory);
        final String deadAttempt = attemptIdOf(FDateMillis.nowMillis() - TimeUnit.HOURS.toMillis(2), "refus001");
        awaitNoQueuedEpochReclaim();
        plantAttemptArtifacts(countingDirectory, deadAttempt);
        final File namedPayload = new File(dataDirectory,
                MemoryFiles.EPOCH_LOCAL_DATA_FILE_PREFIX + deadAttempt + ".data");
        final File unnamedSibling = new File(dataDirectory,
                MemoryFiles.EPOCH_LOCAL_DATA_FILE_PREFIX + deadAttempt + ".data_incomplete_0_planted.data");
        Assertions.checkTrue(namedPayload.exists() && unnamedSibling.exists(), "both planted files must exist");
        int lowestNumber = Integer.MAX_VALUE;
        for (final File generation : findGenerations(dataDirectory)) {
            final int generationNumber = AMemoryFileSummarySerializingCollection.indexNumberOf(generation.getName());
            if (generationNumber < lowestNumber) {
                lowestNumber = generationNumber;
            }
        }
        final File supersededGeneration = new File(dataDirectory,
                AMemoryFileSummarySerializingCollection.newIndexGenerationFileName(lowestNumber - 1));
        writeGeneration(supersededGeneration,
                List.of(new MemoryFileSummary(FDateBuilder.newDate(2020, 1, 2), FDateSerde.GET,
                        FDateBuilder.newDate(2020, 1, 2), FDateBuilder.newDate(2020, 1, 2), 0, 1,
                        namedPayload.getAbsolutePath(), 0, 0, 7L)),
                lookup);
        ageGenerations(dataDirectory, TimeUnit.HOURS.toMillis(2));
        final File progressFile = lookup.getUpdateProgressFile();
        TimeSeriesUpdaterProgress.writeUpdateProgress(progressFile,
                new FDate(FDateMillis.nowMillis() - TimeUnit.HOURS.toMillis(1)), 0, 0, null, null);
        plantFreshLockClaim(progressFile);

        countingDirectory.resetListCounts();
        countingMetadata.resetPropertyLoads();
        TimeSeriesEpochReclaim.reclaimObsoleteEpochs(countingCache, countingMetadata);

        Assertions.assertThat(supersededGeneration).as("the live-claim refusal keeps the superseded generation")
                .exists();
        Assertions.assertThat(namedPayload).as("refused generation protection keeps its named payload").exists();
        Assertions.assertThat(unnamedSibling).as("the sweep did run and reclaimed the unreferenced sibling")
                .doesNotExist();
        Assertions.assertThat(countingDirectory.listFilesCalls.get())
                .as("one directory listing snapshot for the whole prune-refused sweep").isEqualTo(1);
        Assertions.assertThat(countingDirectory.filteredListFilesCalls.get())
                .as("no filtered listing reappears").isZero();
        Assertions.assertThat(countingMetadata.propertiesWrapperLoads.get())
                .as("one lazy memory.properties wrapper for the whole generation walk").isEqualTo(1);
        Assertions.assertThat(countingMetadata.chainBaseReads.get()).as("chain base read from the snapshot")
                .isGreaterThan(0);
    }

    /**
     * The abort reclaim derives its attempt and generation files from one directory snapshot and reads the chain
     * attestation through one properties wrapper.
     */
    @Test
    public void abortReclaimListsAndLoadsPropertiesOnce() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("abortSnapshot");
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
        newUpdater(table, KEY, WrapperCloseableIterable.maybeWrap(newValues(1, 4)), false).update().close();
        final File dataDirectory = lookup.getDirectoryHashKeyVersionMemory()
                .getDirectoryHashKeyVersionDataShared();
        awaitNoQueuedEpochReclaim();
        final CountingFile countingDirectory = new CountingFile(dataDirectory);
        final CountingMetadata countingMetadata = new CountingMetadata(countingDirectory);
        final TimeSeriesLookupStorageCache<String, FDate> countingCache = countingLookup(table, lookup, countingDirectory);
        final String abortAttempt = attemptIdOf(FDateMillis.nowMillis() - TimeUnit.HOURS.toMillis(4), "abort001");
        plantAttemptArtifacts(countingDirectory, abortAttempt);
        plantAttemptArtifacts(countingDirectory, abortAttempt + "b");
        final File garbageB = new File(dataDirectory,
                MemoryFiles.EPOCH_LOCAL_DATA_FILE_PREFIX + abortAttempt + "b.data");
        Assertions.checkTrue(garbageB.exists(), "planted attempt artifacts must exist");

        countingDirectory.resetListCounts();
        countingMetadata.resetPropertyLoads();
        TimeSeriesEpochReclaim.reclaimAbortedAttemptEpoch(countingCache, abortAttempt + "b", countingMetadata);

        Assertions.assertThat(countingDirectory.listFilesCalls.get())
                .as("one directory snapshot through the abort reclaim").isEqualTo(1);
        Assertions.assertThat(countingDirectory.filteredListFilesCalls.get())
                .as("the abort path must not filter-list the directory").isZero();
        Assertions.assertThat(countingMetadata.propertiesWrapperLoads.get())
                .as("one lazy properties wrapper for the abort generation walk").isEqualTo(1);
        Assertions.assertThat(countingMetadata.chainBaseReads.get()).as("chain base read from the snapshot")
                .isGreaterThan(0);
        Assertions.assertThat(findAttemptDataFiles(countingDirectory, abortAttempt + "b"))
                .as("the unreferenced attempt artifacts must be reclaimed").isEmpty();
    }

    /**
     * The empty-reference hasPublishedBytes check must use the existing-name set, not a filtered directory listing.
     */
    @Test
    public void emptyReferenceHasPublishedBytesCheckAvoidsASecondListing() throws Exception {
        final ATimeSeriesDB<String, FDate> table = newTable("emptyRefSnapshot");
        final TimeSeriesLookupStorageCache<String, FDate> lookup = table.getLookupTableCache(KEY);
        final File realDirectory = lookup.getDirectoryHashKeyVersionMemory()
                .getDirectoryHashKeyVersionDataShared();
        Files.forceMkdir(realDirectory);
        final CountingFile countingDirectory = new CountingFile(realDirectory);
        final CountingMetadata countingMetadata = new CountingMetadata(countingDirectory);
        final File generation = new File(countingDirectory, AMemoryFileSummarySerializingCollection.newIndexGenerationFileName(0));
        writeGeneration(generation, List.of(), lookup);
        final String epochFile = "memory_" + (FDateMillis.nowMillis() - TimeUnit.HOURS.toMillis(3)) + "-ref0001.data";
        Files.writeStringToFile(new File(countingDirectory, epochFile), "published", Charsets.defaultCharset());
        final Set<String> existingNames = ILockCollectionFactory.getInstance(true).newLinkedSet();
        existingNames.add(generation.getName());
        existingNames.add(epochFile);
        countingDirectory.resetListCounts();
        countingMetadata.resetPropertyLoads();

        final TimeSeriesEpochReclaim.ReferenceSet referenceSet = TimeSeriesEpochReclaim.collectPublishedDataFileNames(
                countingDirectory, List.of(generation), existingNames, lookup.getValueFixedLength(),
                lookup.getCompressionFactory(), countingMetadata);

        Assertions.checkFalse(referenceSet.isReliable(), "an empty reference set with published bytes is unreliable");
        Assertions.assertThat(referenceSet.getUnreliableReason()).as("the fail-closed reason names the missing names")
                .contains("no generation names any of the published data files present");
        Assertions.assertThat(countingDirectory.filteredListFilesCalls.get())
                .as("hasPublishedBytesWithoutIndex must reuse the existing-name set instead of filtering files")
                .isZero();
        Assertions.assertThat(countingDirectory.listFilesCalls.get()).isZero();
        Assertions.assertThat(countingMetadata.propertiesWrapperLoads.get())
                .as("the empty-reference walk reads one properties wrapper").isEqualTo(1);
    }

    private static TimeSeriesLookupStorageCache<String, FDate> countingLookup(final ATimeSeriesDB<String, FDate> table,
            final TimeSeriesLookupStorageCache<String, FDate> lookup, final CountingFile countingDirectory) {
        final TimeSeriesDirectoryHashKeyVersionData realVersion = lookup.getDirectoryHashKeyVersionMemory();
        final TimeSeriesDirectoryHashKeyVersionData countingVersion = new TimeSeriesDirectoryHashKeyVersionData(
                realVersion.getParent(), realVersion.getDataId()) {
            @Override
            public File getDirectoryHashKeyVersionDataShared() {
                return countingDirectory;
            }
        };
        final TimeSeriesLookupMode lookupMode = table.getLookupMode();
        return new TimeSeriesLookupStorageCache<String, FDate>(table.getStorage(), lookup.getHashKey(),
                table.getValueSerde(), table.getValueFixedLength(), table.getCompressionFactory(),
                table::extractEndTime, lookupMode, table.getBatchFlushInterval()) {
            @Override
            public TimeSeriesDirectoryHashKeyVersionData getDirectoryHashKeyVersionMemory() {
                return countingVersion;
            }
        };
    }

    private static void plantFreshLockClaim(final File progressFile) throws Exception {
        final File lockFile = new File(progressFile.getAbsolutePath() + ".lock");
        Files.writeStringToFile(lockFile, HeartbeatFileChannelLockRegistry.HEARTBEAT_OWNER,
                Charsets.defaultCharset());
        Assertions.checkTrue(lockFile.setLastModified(FDateMillis.nowMillis()), "lock claim must be fresh");
    }

    private static void plantAttemptArtifacts(final File dataDirectory, final String attemptId) throws Exception {
        Files.writeStringToFile(new File(dataDirectory, MemoryFiles.EPOCH_LOCAL_DATA_FILE_PREFIX + attemptId + ".data"),
                "planted", Charsets.defaultCharset());
        Files.writeStringToFile(new File(dataDirectory, MemoryFiles.EPOCH_LOCAL_DATA_FILE_PREFIX + attemptId
                + ".data_incomplete_0_planted.data"), "planted", Charsets.defaultCharset());
    }

    private static List<File> findAttemptDataFiles(final File dataDirectory, final String attemptId) {
        final List<File> found = new ArrayList<>();
        final File[] files = dataDirectory.listFiles(
                (dir, name) -> name.startsWith(MemoryFiles.EPOCH_LOCAL_DATA_FILE_PREFIX + attemptId));
        if (files != null) {
            for (final File file : files) {
                found.add(file);
            }
        }
        return found;
    }

    private static String attemptIdOf(final long createdMillis, final String token) {
        return createdMillis + "-" + token;
    }

    private static void awaitNoQueuedEpochReclaim() {
        TimeSeriesEpochReclaim.runPendingObsoleteEpochsReclaims();
        Assertions.assertThat(TimeSeriesEpochReclaim.getPendingObsoleteEpochsReclaimCount()).isZero();
    }

    private static int readChainBase(final TimeSeriesLookupStorageCache<String, FDate> lookup) {
        final MemoryFileMetadata metadata = lookup.getMemoryFileLookupTable().getMetadata();
        try (ICloseableProperties properties = metadata.getProperties()) {
            return metadata.getChainBase(properties);
        }
    }

    private static List<File> findGenerations(final File dataDirectory) {
        final List<File> found = new ArrayList<>();
        final File[] files = dataDirectory.listFiles();
        if (files != null) {
            for (final File file : files) {
                if (AMemoryFileSummarySerializingCollection.isIndexGenerationFileName(file.getName())) {
                    found.add(file);
                }
            }
        }
        return found;
    }

    private static void ageGenerations(final File dataDirectory, final long ageMillis) {
        final long nowMillis = FDateMillis.nowMillis();
        for (final File generation : findGenerations(dataDirectory)) {
            Assertions.checkTrue(generation.setLastModified(nowMillis - ageMillis),
                    "generation must be ageable: " + generation);
        }
    }

    private static void writeGeneration(final File target, final List<MemoryFileSummary> summaries,
            final TimeSeriesLookupStorageCache<String, FDate> lookup) throws Exception {
        final Integer valueFixedLength = lookup.getValueFixedLength();
        final ICompressionFactory compressionFactory = lookup.getCompressionFactory();
        try (AMemoryFileSummarySerializingCollection collection = new AMemoryFileSummarySerializingCollection(
                new TextDescription("RecoverySnapshotReuseTest.writeGeneration: %s", target),
                AtomicNioFileChannel.newFile(target.toURI()), false) {

            @Override
            protected MemoryFileSummarySerde newSerde() {
                return new MemoryFileSummarySerde(valueFixedLength);
            }

            @Override
            protected ICompressionFactory getCompressionFactory() {
                return compressionFactory;
            }
        }) {
            for (final MemoryFileSummary summary : summaries) {
                collection.add(summary);
            }
            collection.closeWithEmptyWrite();
        }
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

    private ATimeSeriesUpdater<String, FDate> newUpdater(final ATimeSeriesDB<String, FDate> table, final String key,
            final ICloseableIterable<? extends FDate> source, final boolean parallel) {
        return new ATimeSeriesUpdater<String, FDate>(key, table) {

            @Override
            protected ICloseableIterable<? extends FDate> getSource(final FDate updateFrom) {
                return source;
            }

            @Override
            protected boolean shouldWriteInParallel() {
                return parallel;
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

    private static final class CountingFile extends File {
        private static final long serialVersionUID = 1L;
        private final AtomicInteger listFilesCalls = new AtomicInteger();
        private final AtomicInteger filteredListFilesCalls = new AtomicInteger();

        private CountingFile(final File file) {
            super(file.getAbsolutePath());
        }

        private void resetListCounts() {
            listFilesCalls.set(0);
            filteredListFilesCalls.set(0);
        }

        @Override
        public File[] listFiles() {
            listFilesCalls.incrementAndGet();
            return super.listFiles();
        }

        @Override
        public File[] listFiles(final FileFilter filter) {
            filteredListFilesCalls.incrementAndGet();
            return super.listFiles(filter);
        }

        @Override
        public File[] listFiles(final FilenameFilter filter) {
            filteredListFilesCalls.incrementAndGet();
            return super.listFiles(filter);
        }
    }

    private static final class CountingMetadata extends MemoryFileMetadata {
        private final AtomicInteger propertiesWrapperLoads = new AtomicInteger();
        private final AtomicInteger chainBaseReads = new AtomicInteger();
        private final AtomicInteger expectedSizeReads = new AtomicInteger();
        private final AtomicInteger expectedGenerationReads = new AtomicInteger();

        private CountingMetadata(final File dataDirectory) {
            super(dataDirectory);
        }

        private void resetPropertyLoads() {
            propertiesWrapperLoads.set(0);
            chainBaseReads.set(0);
            expectedSizeReads.set(0);
            expectedGenerationReads.set(0);
        }

        @Override
        public ICloseableProperties getProperties() {
            propertiesWrapperLoads.incrementAndGet();
            return super.getProperties();
        }

        @Override
        public int getChainBase(final IProperties properties) {
            chainBaseReads.incrementAndGet();
            return super.getChainBase(properties);
        }

        @Override
        public long getExpectedMemoryFileSize(final IProperties properties) {
            expectedSizeReads.incrementAndGet();
            return super.getExpectedMemoryFileSize(properties);
        }

        @Override
        public Integer getExpectedMemoryFileGeneration(final IProperties properties) {
            expectedGenerationReads.incrementAndGet();
            return super.getExpectedMemoryFileGeneration(properties);
        }
    }
}
