package de.invesdwin.context.persistence.timeseriesdb;

import java.io.File;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.integration.persistentmap.APersistentMap;
import de.invesdwin.context.integration.persistentmap.IPersistentMapFactory;
import de.invesdwin.context.persistence.chronicle.PersistentChronicleMapFactory;
import de.invesdwin.context.persistence.timeseriesdb.directory.TimeSeriesDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.TimeSeriesBaseDirectory;
import de.invesdwin.context.persistence.timeseriesdb.storage.SingleValue;
import de.invesdwin.context.persistence.timeseriesdb.storage.TimeSeriesStorage;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.factory.ILockCollectionFactory;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.string.Charsets;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;

/**
 * The lookup tables are partitioned per hash key: a range delete for key A touches only A's partition file/entries and
 * leaves key B's entries cached and persisted unchanged on ON_HEAP, MapDB, Chronicle and DISK_FAST map types. Reset
 * markers are per partition, so a mismatch on A resets only A and B still reloads its persisted entries without asking
 * the supplier.
 */
@NotThreadSafe
public class LookupStoragePartitionTest extends ATest {

    private static final IPersistentMapType CHRONICLE = new IPersistentMapType() {
        @Override
        public <K, V> IPersistentMapFactory<K, V> newFactory() {
            return new PersistentChronicleMapFactory<K, V>();
        }

        @Override
        public boolean isRemoveFullySupported() {
            //same contract as DISK_FAST when Chronicle is enabled
            return false;
        }
    };

    private File baseDirectory;

    @Override
    public void setUp() throws Exception {
        super.setUp();
        baseDirectory = new File(ContextProperties.TEMP_DIRECTORY, LookupStoragePartitionTest.class.getSimpleName());
        Files.deleteQuietly(baseDirectory);
        Files.forceMkdir(baseDirectory);
    }

    @Override
    public void tearDown() throws Exception {
        super.tearDown();
        Files.deleteQuietly(baseDirectory);
    }

    /**
     * All three lookup-table kinds (latest, previous, next) survive for key B when key A is deleted by range, full key
     * delete and partition delete under each map type; key A's below-range entry survives only on remove-supporting map
     * types and is reloaded from the supplier when its partition is destroyed.
     */
    @Test
    public void crossKeyEntriesSurviveDeleteForEveryMapType() throws Exception {
        final List<IPersistentMapType> mapTypes = new ArrayList<>();
        final List<String> typeNames = new ArrayList<>();
        mapTypes.add(PersistentMapType.ON_HEAP);
        typeNames.add("ON_HEAP");
        mapTypes.add(PersistentMapType.DISK_MEDIUM);
        typeNames.add("DISK_MEDIUM");
        mapTypes.add(CHRONICLE);
        typeNames.add("CHRONICLE");
        mapTypes.add(PersistentMapType.DISK_FAST);
        typeNames.add("DISK_FAST");
        final FDate d1 = FDateBuilder.newDate(2024, 1, 1);
        final FDate d2 = FDateBuilder.newDate(2024, 1, 2);
        final FDate d3 = FDateBuilder.newDate(2024, 1, 3);
        for (int i = 0; i < mapTypes.size(); i++) {
            final String typeName = typeNames.get(i);
            final File caseDirectory = new File(baseDirectory, typeName);
            Files.deleteQuietly(caseDirectory);
            Files.forceMkdir(caseDirectory);
            final TimeSeriesDirectory directory = new TimeSeriesDirectory(
                    new TimeSeriesBaseDirectory(caseDirectory), "lookup");
            final TimeSeriesStorage storage = newStorage(mapTypes.get(i), directory);
            try {
                final Map<String, AtomicInteger> calls = newCalls();
                assertValue("A1", latest(storage, "A", d1, "A1", calls));
                assertValue("A2", latest(storage, "A", d2, "A2", calls));
                assertValue("A3", latest(storage, "A", d3, "A3", calls));
                assertValue("B1", latest(storage, "B", d1, "B1", calls));
                assertValue("B2", latest(storage, "B", d2, "B2", calls));
                assertValue("AP1", previous(storage, "A", d1, "AP1", calls));
                assertValue("AP2", previous(storage, "A", d2, "AP2", calls));
                assertValue("AP3", previous(storage, "A", d3, "AP3", calls));
                assertValue("BP1", previous(storage, "B", d1, "BP1", calls));
                assertValue("BP2", previous(storage, "B", d2, "BP2", calls));
                assertValue("AN1", next(storage, "A", d1, "AN1", calls));
                assertValue("AN2", next(storage, "A", d2, "AN2", calls));
                assertValue("BN1", next(storage, "B", d1, "BN1", calls));
                assertValue("BN2", next(storage, "B", d2, "BN2", calls));
                assertCalls(calls, "BN2", 1, typeName);

                storage.deleteRange_latestValueLookupTable("A", d2);
                storage.deleteRange_previousValueLookupTable("A", d2);
                storage.deleteRange_nextValueLookupTable("A");
                final boolean removeSupported = mapTypes.get(i).isRemoveFullySupported();
                assertValue("A1", latest(storage, "A", d1, "A1", calls));
                assertValue("A2", latest(storage, "A", d2, "A2", calls));
                assertValue("A3", latest(storage, "A", d3, "A3", calls));
                assertValue("B1", latest(storage, "B", d1, "B1", calls));
                assertValue("B2", latest(storage, "B", d2, "B2", calls));
                assertValue("AP1", previous(storage, "A", d1, "AP1", calls));
                assertValue("AP2", previous(storage, "A", d2, "AP2", calls));
                assertValue("AP3", previous(storage, "A", d3, "AP3", calls));
                assertValue("BP1", previous(storage, "B", d1, "BP1", calls));
                assertValue("BP2", previous(storage, "B", d2, "BP2", calls));
                assertValue("AN1", next(storage, "A", d1, "AN1", calls));
                assertValue("AN2", next(storage, "A", d2, "AN2", calls));
                assertValue("BN1", next(storage, "B", d1, "BN1", calls));
                assertValue("BN2", next(storage, "B", d2, "BN2", calls));
                assertCalls(calls, "A1", removeSupported ? 1 : 2, typeName);
                //AP1/AP2/AP3 first loads used tokens AP1..; repeat loads above used token names A1/AP1 - check actual
                //counters on their own token keys below
                Assertions.assertThat(calls.get("A1").get())
                        .as(typeName + " latest A below-range entry: preserved only when removals are supported")
                        .isEqualTo(removeSupported ? 1 : 2);
                Assertions.assertThat(calls.get("A2").get()).as(typeName + " latest A at-range entry reloaded")
                        .isEqualTo(2);
                Assertions.assertThat(calls.get("A3").get()).isEqualTo(2);
                Assertions.assertThat(calls.get("B1").get()).as(typeName + " latest B untouched").isEqualTo(1);
                Assertions.assertThat(calls.get("B2").get()).isEqualTo(1);
                Assertions.assertThat(calls.get("AP1").get())
                        .as(typeName + " previous A below-range entry: preserved only when removals are supported")
                        .isEqualTo(removeSupported ? 1 : 2);
                Assertions.assertThat(calls.get("AP2").get()).isEqualTo(2);
                Assertions.assertThat(calls.get("AP3").get()).isEqualTo(2);
                Assertions.assertThat(calls.get("BP1").get()).isEqualTo(1);
                Assertions.assertThat(calls.get("BP2").get()).isEqualTo(1);
                Assertions.assertThat(calls.get("AN1").get()).as(typeName + " next A full delete reloaded").isEqualTo(2);
                Assertions.assertThat(calls.get("AN2").get()).isEqualTo(2);
                Assertions.assertThat(calls.get("BN1").get()).as(typeName + " next B untouched").isEqualTo(1);
                Assertions.assertThat(calls.get("BN2").get()).isEqualTo(1);

                //full latest delete reloads all A latest entries and keeps B cached
                storage.deleteRange_latestValueLookupTable("A");
                assertValue("A1", latest(storage, "A", d1, "A1", calls));
                assertValue("A2", latest(storage, "A", d2, "A2", calls));
                assertValue("A3", latest(storage, "A", d3, "A3", calls));
                assertValue("B1", latest(storage, "B", d1, "B1", calls));
                assertValue("B2", latest(storage, "B", d2, "B2", calls));
                Assertions.assertThat(calls.get("A1").get()).as(typeName + " full A latest delete reloads all").isEqualTo(
                        removeSupported ? 2 : 3);
                Assertions.assertThat(calls.get("A2").get()).isEqualTo(3);
                Assertions.assertThat(calls.get("A3").get()).isEqualTo(3);
                Assertions.assertThat(calls.get("B1").get()).isEqualTo(1);
                Assertions.assertThat(calls.get("B2").get()).isEqualTo(1);

                //previous full delete symmetrically reloads A and preserves B
                storage.deleteRange_previousValueLookupTable("A");
                assertValue("AP1", previous(storage, "A", d1, "AP1", calls));
                assertValue("BP1", previous(storage, "B", d1, "BP1", calls));
                Assertions.assertThat(calls.get("AP1").get())
                        .as(typeName + " full A previous delete reloads all").isEqualTo(removeSupported ? 2 : 3);
                Assertions.assertThat(calls.get("BP1").get()).isEqualTo(1);
            } finally {
                storage.close();
                Files.deleteQuietly(caseDirectory);
            }
        }
    }

    /**
     * Reset markers are keyed per partition: a shared/per-node mismatch on latestValueLookupTable_A deletes only A's
     * partition on re-open, while B's persisted partition reloads cached without asking its supplier.
     */
    @Test
    public void resetMarkerIsPerPartitionForPersistentMapTypes() throws Exception {
        final List<IPersistentMapType> mapTypes = new ArrayList<>();
        final List<String> typeNames = new ArrayList<>();
        mapTypes.add(PersistentMapType.DISK_MEDIUM);
        typeNames.add("DISK_MEDIUM");
        mapTypes.add(CHRONICLE);
        typeNames.add("CHRONICLE");
        mapTypes.add(PersistentMapType.DISK_FAST);
        typeNames.add("DISK_FAST");
        final FDate d1 = FDateBuilder.newDate(2024, 2, 1);
        for (int i = 0; i < mapTypes.size(); i++) {
            final String typeName = typeNames.get(i);
            final File sharedDirectory = new File(baseDirectory, typeName + "-reset-shared");
            final File perNodeDirectory = new File(baseDirectory, typeName + "-reset-per-node");
            Files.deleteQuietly(sharedDirectory);
            Files.deleteQuietly(perNodeDirectory);
            Files.forceMkdir(sharedDirectory);
            Files.forceMkdir(perNodeDirectory);
            final ITimeSeriesBaseDirectory base = new TimeSeriesBaseDirectory(sharedDirectory, perNodeDirectory);
            final TimeSeriesDirectory directory = new TimeSeriesDirectory(base, "lookup");
            final Map<String, AtomicInteger> calls = newCalls();
            final TimeSeriesStorage first = newStorage(mapTypes.get(i), directory);
            try {
                assertValue("MR1", latest(first, "A", d1, "MR1", calls));
                assertValue("MR1B", latest(first, "B", d1, "MR1B", calls));
                Assertions.assertThat(calls.get("MR1").get()).isEqualTo(1);
                Assertions.assertThat(calls.get("MR1B").get()).isEqualTo(1);
            } finally {
                first.close();
            }
            final String resetKeyA = "reset/latestValueLookupTable_A.reset";
            final String resetKeyB = "reset/latestValueLookupTable_B.reset";
            final FDate sharedA = directory.getStoragePropertiesShared().getDateOptional(resetKeyA);
            final FDate perNodeA = directory.getStoragePropertiesPerNode().getDateOptional(resetKeyA);
            final FDate sharedB = directory.getStoragePropertiesShared().getDateOptional(resetKeyB);
            final FDate perNodeB = directory.getStoragePropertiesPerNode().getDateOptional(resetKeyB);
            Assertions.checkNotNull(sharedA, "A reset marker must be persisted: " + typeName);
            Assertions.checkNotNull(perNodeA, "A per-node reset marker must be persisted: " + typeName);
            Assertions.checkNotNull(sharedB, "B reset marker must be persisted: " + typeName);
            Assertions.checkNotNull(perNodeB, "B per-node reset marker must be persisted: " + typeName);
            Assertions.assertThat(sharedA).isEqualTo(perNodeA);
            Assertions.assertThat(sharedB).isEqualTo(perNodeB);
            Assertions.checkFalse(sharedA.equalsNotNullSafe(sharedB),
                    "two keys must carry distinct per-partition reset markers: " + typeName);

            //a mismatch on A's marker only (per-node still carries A's old stamp): re-open resets A's partition
            directory.getStoragePropertiesShared().setDate(resetKeyA, new FDate(123456789012L));
            Assertions.checkFalse(
                    directory.getStoragePropertiesShared().getDateOptional(resetKeyA).equalsNotNullSafe(sharedA),
                    "forced A marker must differ from the original: " + typeName);
            Assertions.checkFalse(
                    directory.getStoragePropertiesShared().getDateOptional(resetKeyA).equalsNotNullSafe(perNodeA),
                    "forced A shared marker must differ from per-node: " + typeName + " shared="
                            + directory.getStoragePropertiesShared().getDateOptional(resetKeyA) + " perNode=" + perNodeA);
            final TimeSeriesStorage second = newStorage(mapTypes.get(i), directory);
            try {
                callsReset(calls);
                assertValue("MR1", latest(second, "A", d1, "MR1", calls));
                assertValue("MR1B", latest(second, "B", d1, "MR1B", calls));
                Assertions.assertThat(calls.get("MR1").get())
                        .as(typeName + " mismatched A partition resets and asks its supplier").isEqualTo(1);
                Assertions.assertThat(calls.get("MR1B").get())
                        .as(typeName + " B partition marker matches and reloads its cached entry").isZero();
                final FDate sharedA2 = directory.getStoragePropertiesShared().getDateOptional(resetKeyA);
                final FDate perNodeA2 = directory.getStoragePropertiesPerNode().getDateOptional(resetKeyA);
                Assertions.assertThat(sharedA2).as(typeName + " reset marker reconciled")
                        .isEqualTo(perNodeA2);
            } finally {
                second.close();
                Files.deleteQuietly(sharedDirectory);
                Files.deleteQuietly(perNodeDirectory);
            }
        }
    }

    /**
     * A corrupted per-node reset marker is reconciled to the shared timestamp, so the second open resets once and the
     * third open neither deletes nor reloads the partition; the untouched key keeps its persisted partition.
     */
    @Test
    public void corruptedPerNodeResetMarkerReconcilesAndThirdOpenDoesNotResetAgain() throws Exception {
        final PersistentMapType[] mapTypes = new PersistentMapType[] { PersistentMapType.DISK_MEDIUM,
                PersistentMapType.DISK_FAST };
        final FDate d1 = FDateBuilder.newDate(2024, 3, 1);
        for (final PersistentMapType mapType : mapTypes) {
            final File sharedDirectory = new File(baseDirectory, mapType.name() + "-corrupt-shared");
            final File perNodeDirectory = new File(baseDirectory, mapType.name() + "-corrupt-per-node");
            Files.deleteQuietly(sharedDirectory);
            Files.deleteQuietly(perNodeDirectory);
            Files.forceMkdir(sharedDirectory);
            Files.forceMkdir(perNodeDirectory);
            final ITimeSeriesBaseDirectory base = new TimeSeriesBaseDirectory(sharedDirectory, perNodeDirectory);
            final TimeSeriesDirectory openingDirectory = new TimeSeriesDirectory(base, "lookup");
            final Map<String, AtomicInteger> calls = newCalls();
            final TimeSeriesStorage first = newStorage(mapType, openingDirectory);
            final String resetKeyA;
            final String resetKeyB;
            try {
                assertValue("A1", latest(first, "A", d1, "A1", calls));
                assertValue("B1", latest(first, "B", d1, "B1", calls));
                resetKeyA = resetKey(first, "latestValueLookupTable", "A");
                resetKeyB = resetKey(first, "latestValueLookupTable", "B");
            } finally {
                first.close();
            }
            final FDate sharedA = openingDirectory.getStoragePropertiesShared().getDateOptional(resetKeyA);
            final FDate sharedB = openingDirectory.getStoragePropertiesShared().getDateOptional(resetKeyB);
            Assertions.checkNotNull(sharedA, "A shared reset marker is persisted");
            Assertions.checkNotNull(sharedB, "B shared reset marker is persisted");
            //corrupt only the per-node marker property file of A (nested under reset/)
            final File perNodePropertiesDirectory = new File(new File(perNodeDirectory, "lookup"),
                    "storageProperties");
            final File corruptedProperty = new File(perNodePropertiesDirectory, resetKeyA + ".property");
            Assertions.checkTrue(corruptedProperty.exists(),
                    "the per-node reset property file must exist at " + corruptedProperty);
            Files.writeStringToFile(corruptedProperty, "corrupted-reset-marker", Charsets.defaultCharset());

            final TimeSeriesDirectory secondDirectory = new TimeSeriesDirectory(base, "lookup");
            final TimeSeriesStorage second = newStorage(mapType, secondDirectory);
            try {
                callsReset(calls);
                assertValue("A1", latest(second, "A", d1, "A1", calls));
                assertValue("B1", latest(second, "B", d1, "B1", calls));
                Assertions.assertThat(calls.get("A1").get())
                        .as(mapType.name() + " corrupted per-node marker forces one A reload")
                        .isEqualTo(1);
                Assertions.assertThat(calls.get("B1").get()).as(mapType.name() + " B stays untouched").isZero();
                final FDate sharedAfter = secondDirectory.getStoragePropertiesShared().getDateOptional(resetKeyA);
                final FDate perNodeAfter = secondDirectory.getStoragePropertiesPerNode().getDateOptional(resetKeyA);
                Assertions.assertThat(sharedAfter).isNotNull();
                Assertions.assertThat(perNodeAfter).as(mapType.name() + " recovered per-node marker reconciled")
                        .isEqualTo(sharedAfter);
            } finally {
                second.close();
            }
            final TimeSeriesDirectory thirdDirectory = new TimeSeriesDirectory(base, "lookup");
            final TimeSeriesStorage third = newStorage(mapType, thirdDirectory);
            try {
                callsReset(calls);
                assertValue("A1", latest(third, "A", d1, "A1", calls));
                assertValue("B1", latest(third, "B", d1, "B1", calls));
                Assertions.assertThat(calls.get("A1").get())
                        .as(mapType.name() + " third open must not reset A again")
                        .isZero();
                Assertions.assertThat(calls.get("B1").get()).as(mapType.name() + " B cache reload").isZero();
                Assertions.assertThat(thirdDirectory.getStoragePropertiesPerNode().getDateOptional(resetKeyA))
                        .isEqualTo(thirdDirectory.getStoragePropertiesShared().getDateOptional(resetKeyA));
            } finally {
                third.close();
                Files.deleteQuietly(sharedDirectory);
                Files.deleteQuietly(perNodeDirectory);
            }
        }
    }

    /**
     * Long normalized hash keys (240 ASCII characters) receive bounded, digest-suffixed partition table names so no
     * persistent map path component exceeds NAME_MAX, and distinct keys still keep separate partitions and reset markers.
     */
    @Test
    public void longHashKeysCreateBoundedUniquePersistentPartitions() throws Exception {
        final File caseDirectory = new File(baseDirectory, "long-partition");
        Files.deleteQuietly(caseDirectory);
        Files.forceMkdir(caseDirectory);
        final ITimeSeriesBaseDirectory base = new TimeSeriesBaseDirectory(caseDirectory);
        final TimeSeriesDirectory directory = new TimeSeriesDirectory(base, "lookup");
        final TimeSeriesStorage storage = newStorage(PersistentMapType.DISK_FAST, directory);
        final String longKeyA = "k".repeat(240);
        final String longKeyB = "j".repeat(240);
        final FDate d1 = FDateBuilder.newDate(2024, 4, 1);
        final Map<String, AtomicInteger> calls = newCalls();
        try {
            final String tableLatestA = storage.partitionTableName("latestValueLookupTable",
                    Files.normalizeFileName(longKeyA));
            final String tableLatestB = storage.partitionTableName("latestValueLookupTable",
                    Files.normalizeFileName(longKeyB));
            Assertions.assertThat(tableLatestA.length()).isLessThanOrEqualTo(234);
            Assertions.assertThat(tableLatestB.length()).isLessThanOrEqualTo(234);
            Assertions.checkFalse(tableLatestA.equals(tableLatestB),
                    "distinct long keys must keep distinct bounded table names");
            assertValue("A1", latest(storage, longKeyA, d1, "A1", calls));
            assertValue("B1", latest(storage, longKeyB, d1, "B1", calls));
            assertValue("AP1", previous(storage, longKeyA, d1, "AP1", calls));
            assertValue("BP1", previous(storage, longKeyB, d1, "BP1", calls));
            assertValue("AN1", next(storage, longKeyA, d1, "AN1", calls));
            assertValue("BN1", next(storage, longKeyB, d1, "BN1", calls));
            final String resetLatestA = resetKey(storage, "latestValueLookupTable", longKeyA);
            final String resetLatestB = resetKey(storage, "latestValueLookupTable", longKeyB);
            Assertions.assertThat(directory.getStoragePropertiesShared().getDateOptional(resetLatestA))
                    .isNotNull();
            Assertions.assertThat(directory.getStoragePropertiesShared().getDateOptional(resetLatestB))
                    .isNotNull();
            Assertions.assertThat(directory.getStoragePropertiesPerNode().getDateOptional(resetLatestA))
                    .isEqualTo(directory.getStoragePropertiesShared().getDateOptional(resetLatestA));
            storage.deleteRange_latestValueLookupTable(longKeyA);
            storage.deleteRange_previousValueLookupTable(longKeyA);
            storage.deleteRange_nextValueLookupTable(longKeyA);
            callsReset(calls);
            assertValue("A1", latest(storage, longKeyA, d1, "A1", calls));
            assertValue("B1", latest(storage, longKeyB, d1, "B1", calls));
            Assertions.assertThat(calls.get("A1").get()).isEqualTo(1);
            Assertions.assertThat(calls.get("B1").get()).isEqualTo(0);
        } finally {
            storage.close();
        }
        final TimeSeriesDirectory reopenedDirectory = new TimeSeriesDirectory(base, "lookup");
        final TimeSeriesStorage reopened = newStorage(PersistentMapType.DISK_FAST, reopenedDirectory);
        try {
            callsReset(calls);
            assertValue("A1", latest(reopened, longKeyA, d1, "A1", calls));
            assertValue("B1", latest(reopened, longKeyB, d1, "B1", calls));
            Assertions.assertThat(calls.get("A1").get()).as("reopened long-key A partition stays persisted").isZero();
            Assertions.assertThat(calls.get("B1").get()).isZero();
        } finally {
            reopened.close();
            Files.deleteQuietly(caseDirectory);
        }
    }

    /**
     * Per-partition reset markers live under one nested reset/ directory, so sequential partition creation changes the
     * top-level properties directory at most once; the root entry count stays bounded instead of growing as 3N flat
     * property files (which made every AtomicFilesProperties lookup rescan all previously written markers).
     */
    @Test
    public void sequentialPartitionMarkersKeepPropertiesRootEntriesBounded() throws Exception {
        final File sharedDirectory = new File(baseDirectory, "marker-root-shared");
        final File perNodeDirectory = new File(baseDirectory, "marker-root-per-node");
        Files.deleteQuietly(sharedDirectory);
        Files.deleteQuietly(perNodeDirectory);
        Files.forceMkdir(sharedDirectory);
        Files.forceMkdir(perNodeDirectory);
        final ITimeSeriesBaseDirectory base = new TimeSeriesBaseDirectory(sharedDirectory, perNodeDirectory);
        final TimeSeriesDirectory directory = new TimeSeriesDirectory(base, "lookup");
        final TimeSeriesStorage storage = newStorage(PersistentMapType.ON_HEAP, directory);
        final Map<String, AtomicInteger> calls = newCalls();
        final int partitionCount = 400;
        final File sharedRoot = new File(new File(sharedDirectory, "lookup"), "storageProperties");
        final File perNodeRoot = new File(new File(perNodeDirectory, "lookup"), "storageProperties");
        try {
            for (int i = 0; i < partitionCount; i++) {
                final String key = "partitionMarkerKey_" + i;
                final FDate date = FDateBuilder.newDate(2024, 5, 1).addDays(i % 28);
                assertValue("A1", latest(storage, key, date, "A1", calls));
                calls.get("A1").set(0);
            }
            Assertions.assertThat(sharedRoot.listFiles().length)
                    .as("shared properties root holds the reset subdirectory, not 3N marker files")
                    .isLessThanOrEqualTo(4);
            Assertions.assertThat(perNodeRoot.listFiles().length)
                    .as("per-node properties root holds the reset subdirectory, not 3N marker files")
                    .isLessThanOrEqualTo(4);
            Assertions.checkTrue(new File(sharedRoot, "reset").isDirectory(),
                    "reset markers must be nested below the reset subdirectory");
            Assertions.assertThat(new File(sharedRoot, "reset").listFiles().length)
                    .isGreaterThanOrEqualTo(partitionCount);
        } finally {
            storage.close();
            Files.deleteQuietly(sharedDirectory);
            Files.deleteQuietly(perNodeDirectory);
        }
    }

    /**
     * Reset waits for an active reader holding the lookup partition lock instead of deferring deletion, then drops
     * that partition's entries from memory and disk while the other key keeps its cached partition.
     */
    @Test
    public void resetPartitionBlocksOnActiveReaderAndPurgesPersistedEntries() throws Exception {
        final File caseDirectory = new File(baseDirectory, "blocking-reset-chronicle");
        Files.deleteQuietly(caseDirectory);
        Files.forceMkdir(caseDirectory);
        final ITimeSeriesBaseDirectory base = new TimeSeriesBaseDirectory(caseDirectory);
        final TimeSeriesDirectory directory = new TimeSeriesDirectory(base, "lookup");
        final TimeSeriesStorage storage = newStorage(CHRONICLE, directory);
        final FDate d1 = FDateBuilder.newDate(2024, 6, 1);
        final Map<String, AtomicInteger> calls = newCalls();
        try {
            assertValue("A1", latest(storage, "A", d1, "A1", calls));
            assertValue("B1", latest(storage, "B", d1, "B1", calls));
            final java.lang.reflect.Field mapField = TimeSeriesStorage.class
                    .getDeclaredField("latestValueLookupTables");
            mapField.setAccessible(true);
            final Map<?, ?> partitions = (Map<?, ?>) mapField.get(storage);
            final APersistentMap<?, ?> partitionA = (APersistentMap<?, ?>) partitions
                    .get(Files.normalizeFileName("A"));
            final Map<?, ?> readerDelegate = partitionA.getPreLockedDelegate();
            Assertions.checkNotNull(readerDelegate, "partition read lock must be held");
            final CountDownLatch resetStarted = new CountDownLatch(1);
            final CountDownLatch resetDone = new CountDownLatch(1);
            final Thread resetThread = new Thread(() -> {
                resetStarted.countDown();
                storage.resetLookupPartitions("A");
                resetDone.countDown();
            }, "lookup-partition-reset");
            resetThread.start();
            resetStarted.await();
            Thread.sleep(50L);
            Assertions.assertThat(resetDone.getCount()).as("reset must wait for the active partition reader")
                    .isEqualTo(1);
            partitionA.getReadLock().unlock();
            resetThread.join(10L * 1000L);
            Assertions.assertThat(resetThread.isAlive()).as("reset thread completes after reader unlock").isFalse();
            callsReset(calls);
            assertValue("B1", latest(storage, "B", d1, "B1", calls));
            Assertions.assertThat(calls.get("B1").get()).as("B partition stays cached").isZero();
            assertValue("A1", latest(storage, "A", d1, "A1", calls));
            Assertions.assertThat(calls.get("A1").get()).as("A partition reloads after blocking reset")
                    .isEqualTo(1);
            storage.resetLookupPartitions("A");
        } finally {
            storage.close();
        }
        final TimeSeriesStorage reopened = newStorage(CHRONICLE, new TimeSeriesDirectory(base, "lookup"));
        try {
            callsReset(calls);
            assertValue("A1", latest(reopened, "A", d1, "A1", calls));
            assertValue("B1", latest(reopened, "B", d1, "B1", calls));
            Assertions.assertThat(calls.get("A1").get()).as("A partition file was discarded from disk")
                    .isEqualTo(1);
            Assertions.assertThat(calls.get("B1").get()).as("B partition persisted and reloads without supplier")
                    .isZero();
        } finally {
            reopened.close();
            Files.deleteQuietly(caseDirectory);
        }
    }

    private static String resetKey(final TimeSeriesStorage storage, final String tablePrefix, final String hashKey) {
        final String tableName = storage.partitionTableName(tablePrefix, Files.normalizeFileName(hashKey));
        return "reset/" + tableName + ".reset";
    }

    private TimeSeriesStorage newStorage(final IPersistentMapType mapType, final TimeSeriesDirectory directory) {
        return new TimeSeriesStorage(directory, null, null) {
            @Override
            protected IPersistentMapType getMapType() {
                return mapType;
            }
        };
    }

    private static SingleValue latest(final TimeSeriesStorage storage, final String hashKey, final FDate date,
            final String token, final Map<String, AtomicInteger> calls) {
        return storage.getOrLoad_latestValueLookupTable(hashKey, 0, 0, date, supplier(token, calls));
    }

    private static SingleValue previous(final TimeSeriesStorage storage, final String hashKey, final FDate date,
            final String token, final Map<String, AtomicInteger> calls) {
        return storage.getOrLoad_previousValueLookupTable(hashKey, 0, 0, date, 1, supplier(token, calls));
    }

    private static SingleValue next(final TimeSeriesStorage storage, final String hashKey, final FDate date,
            final String token, final Map<String, AtomicInteger> calls) {
        return storage.getOrLoad_nextValueLookupTable(hashKey, 0, 0, date, 1, supplier(token, calls));
    }

    private static Supplier<SingleValue> supplier(final String token, final Map<String, AtomicInteger> calls) {
        return () -> {
            final AtomicInteger counter = calls.get(token);
            final int count = counter.incrementAndGet();
            final SingleValue value = new SingleValue(token.getBytes(Charsets.UTF_8));
            return value;
        };
    }

    private static void assertValue(final String expectedToken, final SingleValue actual) {
        Assertions.checkNotNull(actual, "expected value " + expectedToken);
        Assertions.assertThat(new String(actual.getBytes(), Charsets.UTF_8))
                .as("stored payload of token " + expectedToken).isEqualTo(expectedToken);
    }

    private static void assertCalls(final Map<String, AtomicInteger> calls, final String token, final int expected,
            final String typeName) {
        Assertions.assertThat(calls.get(token).get()).as(typeName + " first-load supplier count for " + token)
                .isEqualTo(expected);
    }

    private static Map<String, AtomicInteger> newCalls() {
        final Map<String, AtomicInteger> calls = ILockCollectionFactory.getInstance(false).newMap();
        final String[] tokens = new String[] { "A1", "A2", "A3", "B1", "B2", "AP1", "AP2", "AP3", "BP1", "BP2", "AN1",
                "AN2", "BN1", "BN2", "MR1", "MR1B" };
        for (final String token : tokens) {
            calls.put(token, new AtomicInteger());
        }
        return calls;
    }

    private static void callsReset(final Map<String, AtomicInteger> calls) {
        for (final AtomicInteger counter : calls.values()) {
            counter.set(0);
        }
    }
}
