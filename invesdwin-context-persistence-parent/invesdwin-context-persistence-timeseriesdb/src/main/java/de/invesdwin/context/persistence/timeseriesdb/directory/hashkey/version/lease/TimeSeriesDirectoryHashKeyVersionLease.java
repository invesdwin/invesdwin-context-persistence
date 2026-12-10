package de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.version.lease;

import java.io.File;
import java.io.IOException;
import java.nio.file.DirectoryStream;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import javax.annotation.concurrent.ThreadSafe;

import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesProperties;
import de.invesdwin.context.persistence.timeseriesdb.directory.TimeSeriesDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.hashkey.ITimeSeriesDirectoryHashKey;
import de.invesdwin.util.collections.factory.pool.set.ICloseableSet;
import de.invesdwin.util.collections.factory.pool.set.PooledSet;
import de.invesdwin.util.error.RuntimeIOException;
import de.invesdwin.util.error.Throwables;
import de.invesdwin.util.lang.Files;
import de.invesdwin.util.lang.Objects;
import de.invesdwin.util.lang.string.Strings;
import de.invesdwin.util.streams.closeable.ISafeCloseable;
import de.invesdwin.util.time.date.millis.FDateMillis;

@ThreadSafe
public final class TimeSeriesDirectoryHashKeyVersionLease implements ISafeCloseable {

    public static final TimeSeriesDirectoryHashKeyVersionLease[] EMPTY_ARRAY = new TimeSeriesDirectoryHashKeyVersionLease[0];
    private static final String UPDATED_MARKER_FILE_NAME = ".updated";

    private final String registryKey;
    private final File directoryShared;
    private final File directoryPerNode;
    private final File heartbeatsDirectory;
    private final File directoryHashKeyVersionShared;
    private final File directoryHashKeyVersionPerNode;
    private final File updatedMarkerFile;
    private final int version;
    private final AtomicInteger refCount = new AtomicInteger(0);

    TimeSeriesDirectoryHashKeyVersionLease(final String registryKey, final ITimeSeriesDirectoryHashKey parent,
            final int version) {
        this.registryKey = registryKey;
        this.directoryShared = parent.getParent().getDirectoryShared();
        this.directoryPerNode = parent.getParent().getDirectoryPerNode();
        this.heartbeatsDirectory = parent.getParent().getHeartbeatsDirectory();
        this.directoryHashKeyVersionShared = new File(parent.getDirectoryHashKeyShared(), String.valueOf(version));
        this.directoryHashKeyVersionPerNode = new File(parent.getDirectoryHashKeyPerNode(), String.valueOf(version));
        this.updatedMarkerFile = new File(directoryHashKeyVersionShared, UPDATED_MARKER_FILE_NAME);
        this.version = version;
        try {
            Files.forceMkdir(directoryHashKeyVersionShared);
            Files.forceMkdir(directoryHashKeyVersionPerNode);
        } catch (final IOException e) {
            throw new RuntimeIOException(e);
        }
    }

    public String getRegistryKey() {
        return registryKey;
    }

    public File getHeartbeatsDirectory() {
        return heartbeatsDirectory;
    }

    public File getUpdatedMarkerFile() {
        return updatedMarkerFile;
    }

    public void retain() {
        refCount.incrementAndGet();
    }

    public int getVersion() {
        return version;
    }

    public File getDirectoryHashKeyVersionShared() {
        return directoryHashKeyVersionShared;
    }

    public File getDirectoryHashKeyVersionPerNode() {
        return directoryHashKeyVersionPerNode;
    }

    @Override
    public void close() {
        if (refCount.decrementAndGet() <= 0) {
            TimeSeriesDirectoryHashKeyVersionLeaseRegistry.remove(this);
        }
    }

    public void delete() {
        Files.deleteNative(directoryHashKeyVersionShared);
        if (!Objects.equals(directoryHashKeyVersionShared, directoryHashKeyVersionPerNode)) {
            Files.deleteNative(directoryHashKeyVersionPerNode);
        }
    }

    @Override
    public String toString() {
        return Objects.toStringHelper(this).addValue(directoryHashKeyVersionShared.getAbsolutePath()).toString();
    }

    /**
     * Scans heartbeat files and deletes all version directories that are currently not held by any active lease. To
     * prevent race conditions during version migration, it opportunistically preserves the highest stable version
     * (older than 1 hour), any intermediate newer versions, and the absolute maximum version. Unleased directories are
     * only deleted if they are older than 1 hour.
     */
    public void cleanupObsoleteVersions() {
        final Path sharedPath = directoryShared.toPath();
        if (!Files.exists(sharedPath)) {
            return;
        }

        try (ICloseableSet<String> activeLeases = PooledSet.getInstance()) {
            populateActiveHeartbeatLeases(activeLeases);

            // Directly stick to NIO streams to walk deeply nested, split hashKey subdirectories
            try (Stream<Path> pathStream = Files.walk(sharedPath)) {
                pathStream.filter(Files::isDirectory)
                        .filter(p -> !p.equals(sharedPath))
                        .filter(p -> !sharedPath.relativize(p).startsWith(TimeSeriesDirectory.HEARTBEATS_FOLDER_NAME))
                        .filter(p -> Strings.isInteger(p.getFileName().toString()))
                        .collect(Collectors.groupingBy(Path::getParent))
                        .forEach((parentDir, versionDirs) -> sweepVersionGroup(sharedPath, parentDir, versionDirs,
                                activeLeases));
            } catch (final Throwable t) {
                // Ignore concurrently deleted files or directories during tree traversal
                if (!Throwables.isCausedByType(t, NoSuchFileException.class)) {
                    throw Throwables.propagate(t);
                }
            }
        }
    }

    /**
     * One hashKey's version set, pruned: the newest version is always kept, the newest version older than
     * RETAIN_OBSOLETE_VERSIONS_THRESHOLD is kept as a crash fallback together with everything above it, and what sits
     * below that goes once no live lease names it.
     * <p>
     * Extracted from the walk rather than left inline: with the root-group guard in place the single method reached an
     * NPath complexity of 2,229 against the ceiling of 2,000, and that complexity is the two retention decisions times
     * the two loops, not the guard.
     */
    private void sweepVersionGroup(final Path sharedPath, final Path parentDir, final List<Path> versionDirs,
            final Set<String> activeLeases) {
        // Reconstruct the normalized hashKey path to perfectly match the lease registry
        final String hashKey = sharedPath.relativize(parentDir).toString().replace('\\', '/');
        if (isStoreRootKeyGroup(hashKey)) {
            return;
        }

        int maxVersion = -1;
        int stableMaxVersion = -1;
        for (final Path vDir : versionDirs) {
            try {
                final int v = Integer.parseInt(vDir.getFileName().toString());
                if (v > maxVersion) {
                    maxVersion = v;
                }
                final long ageInMillis = FDateMillis.nowMillis() - vDir.toFile().lastModified();
                if (TimeSeriesProperties.RETAIN_OBSOLETE_VERSIONS_THRESHOLD.isLessThanMillis(ageInMillis)
                        && v > stableMaxVersion) {
                    stableMaxVersion = v;
                }
            } catch (final NumberFormatException e) {
                // Ignore non-numeric structures
            }
        }

        for (final Path versionDir : versionDirs) {
            deleteObsoleteVersion(hashKey, versionDir, maxVersion, stableMaxVersion, activeLeases);
        }
    }

    /**
     * Whether this group of integer-named directories is the KEY set of the store root instead of a hashKey's version
     * set. A version directory is always a child of a hashKey directory, and
     * TimeSeriesDirectoryHashKey.getDirectoryHashKeyShared() is new File(directoryShared, hashKey), so a real key path
     * is at least one element below the shared root — an integer-named directory sitting directly on that root is a key.
     * <p>
     * Not a hypothetical shape: on 2026-12-10 at 09:33 a live run of this sweep deleted 19 of the 20 keys of an
     * InteractiveBrokers days store and 19 of the 20 of a minutes store — every conid-named directory except the
     * numerically largest, which is exactly what the maxVersion rule preserves — with the payload, the index, the
     * updater properties and the progress markers of those keys gone with them. The lease check could not have saved
     * one: this sweep looks a root-level key up as "" + "/" + "673277340" = "/673277340", while
     * TimeSeriesDirectoryHashKeyVersionLeaseRegistry.newRegistryKey() writes "673277340" + "/" + version, so the two
     * namespaces never meet. A store whose keys are all integers is therefore swept as if it had a single key with as
     * many versions as it has instruments.
     */
    private static boolean isStoreRootKeyGroup(final String hashKey) {
        return hashKey.isEmpty();
    }

    private void deleteObsoleteVersion(final String hashKey, final Path versionDir, final int maxVersion,
            final int stableMaxVersion, final Set<String> activeLeases) {
        final String versionStr = versionDir.getFileName().toString();
        try {
            final int v = Integer.parseInt(versionStr);
            if (v == maxVersion) {
                return; // Always preserve absolute latest version
            }
            if (stableMaxVersion != -1 && v >= stableMaxVersion) {
                return; // Preserve the stable max version and any intermediate newer versions
            }
        } catch (final NumberFormatException e) {
            // Fall through to lease check if parsing fails
        }

        final String registryKey = hashKey + "/" + versionStr;
        if (activeLeases.contains(registryKey)) {
            return;
        }

        final long ageInMillis = FDateMillis.nowMillis() - versionDir.toFile().lastModified();
        // Only delete if the directory is older than 1 hour
        if (!TimeSeriesProperties.RETAIN_OBSOLETE_VERSIONS_THRESHOLD.isLessThanMillis(ageInMillis)) {
            return;
        }

        Files.deleteNative(versionDir.toFile());
        final File perNodeVersionDir = new File(new File(directoryPerNode, hashKey), versionStr);
        if (perNodeVersionDir.exists() && !Objects.equals(versionDir.toFile(), perNodeVersionDir)) {
            Files.deleteNative(perNodeVersionDir);
        }
    }

    private void populateActiveHeartbeatLeases(final Set<String> activeLeases) {
        final Path heartbeatPath = heartbeatsDirectory.toPath();
        if (!Files.isDirectory(heartbeatPath)) {
            return;
        }

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(heartbeatPath,
                TimeSeriesDirectoryHashKeyVersionLeaseRegistry::isPublishedHeartbeat)) {
            for (final Path heartbeatFile : stream) {
                if (!TimeSeriesDirectoryHashKeyVersionLeaseRegistry.isHeartbeatLive(heartbeatFile.toFile())) {
                    //The writer died without cleaning up: nothing reaps these files, so a stale heartbeat would keep
                    //its claimed versions alive forever and the sweep would never reclaim them.
                    continue;
                }
                try {
                    final List<String> lines = Files.readAllLines(heartbeatFile);
                    for (int i = 1; i < lines.size(); i++) {
                        final String trimmed = lines.get(i).trim();
                        if (!Strings.isBlank(trimmed) && trimmed.contains("/")) {
                            activeLeases.add(trimmed);
                        }
                    }
                } catch (final IOException e) {
                    // Ignore concurrently deleted or modified heartbeat files
                }
            }
        } catch (final IOException e) {
            // Ignore directory stream errors
        }
    }

}