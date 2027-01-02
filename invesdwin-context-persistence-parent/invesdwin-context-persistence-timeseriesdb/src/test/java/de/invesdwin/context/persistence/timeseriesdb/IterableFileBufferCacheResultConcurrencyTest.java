package de.invesdwin.context.persistence.timeseriesdb;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import javax.annotation.concurrent.NotThreadSafe;

import org.junit.jupiter.api.Test;

import de.invesdwin.context.persistence.timeseriesdb.buffer.IterableFileBufferCacheResult;
import de.invesdwin.context.test.ATest;
import de.invesdwin.util.assertions.Assertions;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.iterable.IReverseCloseableIterable;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDateBuilder;
import de.invesdwin.util.time.date.millis.FDateNanos;

/**
 * The per-key result cache and the FileBufferCache fallback can make one IterableFileBufferCacheResult instance visible
 * to every arm thread. Positional index lookups must not share their last-value cache across those threads.
 */
@NotThreadSafe
public class IterableFileBufferCacheResultConcurrencyTest extends ATest {

    private static final int VALUE_COUNT = 16;
    private static final int THREAD_COUNT = 12;
    private static final Function<FDate, FDate> IDENTITY = value -> value;

    @Test
    public void concurrentPositionalLookupsReturnRequestedValues() throws Exception {
        final List<FDate> values = new ArrayList<>();
        final FDate base = FDateBuilder.newDate(2020, 1, 1);
        for (int i = 0; i < VALUE_COUNT; i++) {
            values.add(base.addDays(i));
        }
        final IterableFileBufferCacheResult<FDate> result = new IterableFileBufferCacheResult<>(
                new Delegate(values));
        final CountDownLatch start = new CountDownLatch(1);
        final AtomicBoolean stop = new AtomicBoolean(false);
        final AtomicReference<String> failure = new AtomicReference<>();
        final Thread[] threads = new Thread[THREAD_COUNT];
        final long deadline = FDateNanos.elapsedNanos() + 2_000_000_000L;
        for (int t = 0; t < threads.length; t++) {
            final int threadId = t;
            threads[t] = new Thread(() -> {
                try {
                    start.await();
                    int iteration = 0;
                    while (!stop.get() && FDateNanos.elapsedNanos() < deadline) {
                        final int indexByIndex = (iteration * 5 + threadId * 3) % VALUE_COUNT;
                        final int indexByDate = (iteration * 7 + threadId * 5) % VALUE_COUNT;
                        if (iteration % 2 == 0) {
                            final FDate got = result.getLatestValue(indexByIndex);
                            final FDate expected = values.get(indexByIndex);
                            if (!expected.equals(got)) {
                                failure.compareAndSet(null, "thread=" + threadId + " iteration=" + iteration
                                        + " getLatestValue(" + indexByIndex + ") got=[" + got + "] expected=["
                                        + expected + "]");
                                stop.set(true);
                                return;
                            }
                        } else {
                            final int gotIndex = result.getLatestValueIndex(IDENTITY, values.get(indexByDate));
                            if (gotIndex != indexByDate) {
                                failure.compareAndSet(null, "thread=" + threadId + " iteration=" + iteration
                                        + " getLatestValueIndex(" + indexByDate + ") got=" + gotIndex);
                                stop.set(true);
                                return;
                            }
                        }
                        iteration++;
                    }
                } catch (final Throwable e) {
                    failure.compareAndSet(null, e.toString());
                    stop.set(true);
                }
            }, "IterableFileBufferCacheResultConcurrencyTest-" + t);
            threads[t].start();
        }
        start.countDown();
        for (final Thread thread : threads) {
            thread.join(10L * 1000L);
            Assertions.assertThat(thread.isAlive()).as("worker thread must finish").isFalse();
        }
        Assertions.assertThat(failure.get()).as("concurrent positional lookups must stay isolated").isNull();
    }

    private static final class Delegate implements IReverseCloseableIterable<FDate> {

        private final List<FDate> values;

        private Delegate(final List<FDate> values) {
            this.values = values;
        }

        @Override
        public ICloseableIterator<FDate> iterator() {
            return new ICloseableIterator<FDate>() {
                private int index;

                @Override
                public boolean hasNext() {
                    return index < values.size();
                }

                @Override
                public FDate next() {
                    return values.get(index++);
                }

                @Override
                public void close() {
                }
            };
        }

        @Override
        public ICloseableIterator<FDate> reverseIterator() {
            return new ICloseableIterator<FDate>() {
                private int index = values.size();

                @Override
                public boolean hasNext() {
                    return index > 0;
                }

                @Override
                public FDate next() {
                    return values.get(--index);
                }

                @Override
                public void close() {
                }
            };
        }
    }

}
