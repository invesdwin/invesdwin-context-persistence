package de.invesdwin.context.persistence.timeseriesdb;

import java.lang.reflect.Modifier;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.util.assertions.Assertions;

@NotThreadSafe
public class TimeSeriesDBStoragePublicationTest {

    @Test
    public void lazyStorageFieldIsVolatileForUnlockedFastPath() throws NoSuchFieldException {
        Assertions.assertThat(Modifier.isVolatile(ATimeSeriesDB.class.getDeclaredField("storage").getModifiers())).isTrue();
    }

}
