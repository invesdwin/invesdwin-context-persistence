package de.invesdwin.context.persistence.timeseriesdb.directory.hashkey;

import java.io.File;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.ContextProperties;
import de.invesdwin.context.persistence.timeseriesdb.directory.ITimeSeriesDirectory;
import de.invesdwin.context.persistence.timeseriesdb.directory.base.ITimeSeriesBaseDirectory;
import de.invesdwin.context.system.properties.IProperties;
import de.invesdwin.util.assertions.Assertions;

@NotThreadSafe
public class DirectoryHashKeyTest {

    @Test
    public void perNodeDirectoryIsDistinctFromSharedDirectory() {
        final File root = new File(ContextProperties.TEMP_DIRECTORY, "directory-hash-key-per-node-cell");
        final File sharedRoot = new File(root, "shared");
        final File perNodeRoot = new File(root, "pernode");
        final ITimeSeriesDirectory parent = new ITimeSeriesDirectory() {
            @Override
            public ITimeSeriesBaseDirectory getParent() {
                return null;
            }

            @Override
            public String getStorageName() {
                return "directory-hash-key-per-node-cell";
            }

            @Override
            public File getDirectoryShared() {
                return sharedRoot;
            }

            @Override
            public File getDirectoryPerNode() {
                return perNodeRoot;
            }

            @Override
            public File getHeartbeatsDirectory() {
                return root;
            }

            @Override
            public void deleteCorruptedStorage() {}

            @Override
            public IProperties getStoragePropertiesShared() {
                return null;
            }

            @Override
            public IProperties getStoragePropertiesPerNode() {
                return null;
            }
        };
        final TimeSeriesDirectoryHashKey key = new TimeSeriesDirectoryHashKey(parent, "converted");
        Assertions.assertThat(key.getDirectoryHashKeyShared()).isEqualTo(new File(sharedRoot, "converted"));
        final File perNode = key.getDirectoryHashKeyPerNode();
        Assertions.assertThat(perNode).isEqualTo(new File(perNodeRoot, "converted"));
        Assertions.assertThat(perNode).isNotEqualTo(key.getDirectoryHashKeyShared());
        Assertions.assertThat(perNode.isDirectory()).isTrue();
    }
}
