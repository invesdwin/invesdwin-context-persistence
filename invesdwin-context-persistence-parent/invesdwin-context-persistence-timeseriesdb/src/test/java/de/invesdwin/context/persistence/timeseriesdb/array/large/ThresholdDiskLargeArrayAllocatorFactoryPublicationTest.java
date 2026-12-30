package de.invesdwin.context.persistence.timeseriesdb.array.large;

import java.lang.reflect.Modifier;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.util.assertions.Assertions;

@NotThreadSafe
public class ThresholdDiskLargeArrayAllocatorFactoryPublicationTest {

    @Test
    public void lazyAllocatorFieldIsVolatileForDoubleCheckedPublication() throws NoSuchFieldException {
        Assertions.assertThat(Modifier.isVolatile(ThresholdDiskLargeArrayAllocatorFactory.class
                .getDeclaredField("allocator").getModifiers())).isTrue();
    }

}
