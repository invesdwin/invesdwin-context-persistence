package de.invesdwin.context.persistence.timeseriesdb.buffer;

import java.io.Closeable;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;

import javax.annotation.concurrent.ThreadSafe;

import de.invesdwin.util.collections.iterable.EmptyCloseableIterator;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.collections.iterable.collection.arraylist.ArrayListCloseableIterable;
import de.invesdwin.util.collections.iterable.collection.arraylist.IArrayListCloseableIterable;
import de.invesdwin.util.collections.iterable.collection.arraylist.SynchronizedArrayListCloseableIterable;
import de.invesdwin.util.collections.iterable.refcount.RefCountReverseCloseableIterable;
import de.invesdwin.util.lang.string.description.TextDescription;
import de.invesdwin.util.math.Integers;
import de.invesdwin.util.time.date.BisectDuplicateKeyHandling;
import de.invesdwin.util.time.date.FDate;
import de.invesdwin.util.time.date.FDates;

@ThreadSafe
public class ArrayFileBufferCacheResult<V> extends RefCountReverseCloseableIterable<V>
        implements IFileBufferCacheResult<V>, Closeable {

    private final ArrayList<V> list;
    private final AtomicBoolean listPooled = new AtomicBoolean(false);
    private final Object referenceLock = new Object();

    public ArrayFileBufferCacheResult(final TextDescription name, final ArrayList<V> list) {
        super(name, new SynchronizedArrayListCloseableIterable<>(new ArrayListCloseableIterable<>(list)));
        //the constructor's initial reference is the FileBufferCache RESULT_CACHE owner; FileBufferCache removal releases it
        getRefCount().incrementAndGet();
        this.list = list;
    }

    @Override
    public IArrayListCloseableIterable<V> getDelegate() {
        return (IArrayListCloseableIterable<V>) super.getDelegate();
    }

    /**
     * Closing a cached result is not a reference release: cache owners release their reference when evicted
     * ({@link FileBufferCache} and the per-key result cache), and each active iterator releases its own usage reference
     * when closed. Try-with-resources consumers therefore stay safe without unbalancing the count.
     */
    @Override
    public void close() {
        //noop: cache owners and active iterators own the reference count, not the result's Closeable contract
    }

    /**
     * Marks that this result was read through an iterator, which is the precondition for returning its list to the pool
     * once every reference is released.
     */
    public void markUsed() {
        used = true;
    }

    /**
     * Acquires one temporary usage reference under the reference guard, refusing a result whose count already reached
     * zero or whose list was pooled instead of resurrecting it.
     */
    boolean acquireReference() {
        synchronized (referenceLock) {
            if (listPooled.get() || getRefCount().get() <= 0) {
                return false;
            }
            getRefCount().incrementAndGet();
            return true;
        }
    }

    /**
     * Releases one reference (a cache owner or a closed iterator usage reference) and returns the list to the pool when
     * the count reaches zero and the result had been used.
     */
    public void releaseReference() {
        synchronized (referenceLock) {
            if (getRefCount().decrementAndGet() == 0) {
                FileBufferCache.poolResultIfUnused(this);
            }
        }
    }

    boolean claimPoolList() {
        return listPooled.compareAndSet(false, true);
    }

    /**
     * Manual unprotected borrow of the backing list for legacy callers; a pooled list can still be cleared by a cache
     * owner, so new code must use {@link #addToList(List)} or an iterator which acquires a usage reference.
     */
    public ArrayList<V> getList() {
        return list;
    }

    ArrayList<V> getListForPooling() {
        return list;
    }

    @Override
    public void addToList(final List<V> toList) {
        if (!acquireReference()) {
            return;
        }
        try {
            toList.addAll(list);
        } finally {
            releaseReference();
        }
    }

    @Override
    public ICloseableIterator<V> iterator(final Function<V, FDate> extractEndTime, final FDate low, final FDate high) {
        if (!acquireReference()) {
            return EmptyCloseableIterator.getInstance();
        }
        try {
            if (list.isEmpty()) {
                return emptyIterator();
            }
            final int lowIndex = determineLowIndex(extractEndTime, low);
            final int lastIndex = list.size() - 1;
            if (lowIndex > lastIndex) {
                return emptyIterator();
            }
            final int highIndex = determineHighIndex(extractEndTime, high, lastIndex);
            if (highIndex < 0) {
                return emptyIterator();
            }
            if (lowIndex > highIndex) {
                return emptyIterator();
            }
            if (lowIndex == highIndex) {
                if (low != null) {
                    final FDate lowIndexTime = extractEndTime.apply(list.get(lowIndex));
                    if (lowIndexTime.isBeforeNotNullSafe(low)) {
                        return emptyIterator();
                    }
                }
                if (high != null) {
                    final FDate highIndexTime = extractEndTime.apply(list.get(highIndex));
                    if (highIndexTime.isAfterNotNullSafe(high)) {
                        return emptyIterator();
                    }
                }
            }
            markUsed();
            final ICloseableIterator<V> delegate = getDelegate().iterator(lowIndex, highIndex);
            return new ResultReferenceCloseableIterator<V>(this, delegate);
        } catch (final Throwable t) {
            releaseReference();
            throw t;
        }
    }

    @Override
    public ICloseableIterator<V> reverseIterator(final Function<V, FDate> extractEndTime, final FDate high,
            final FDate low) {
        if (!acquireReference()) {
            return EmptyCloseableIterator.getInstance();
        }
        try {
            if (list.isEmpty()) {
                return emptyIterator();
            }
            final int lowIndex = determineLowIndex(extractEndTime, low);
            final int lastIndex = list.size() - 1;
            if (lowIndex > lastIndex) {
                return emptyIterator();
            }
            final int highIndex = determineHighIndex(extractEndTime, high, lastIndex);
            if (highIndex < 0) {
                return emptyIterator();
            }
            if (lowIndex > highIndex) {
                return emptyIterator();
            }
            if (lowIndex == highIndex) {
                if (low != null) {
                    final FDate lowIndexTime = extractEndTime.apply(list.get(lowIndex));
                    if (lowIndexTime.isBeforeNotNullSafe(low)) {
                        return emptyIterator();
                    }
                }
                if (high != null) {
                    final FDate highIndexTime = extractEndTime.apply(list.get(highIndex));
                    if (highIndexTime.isAfterNotNullSafe(high)) {
                        return emptyIterator();
                    }
                }
            }
            markUsed();
            final ICloseableIterator<V> delegate = getDelegate().reverseIterator(highIndex, lowIndex);
            return new ResultReferenceCloseableIterator<V>(this, delegate);
        } catch (final Throwable t) {
            releaseReference();
            throw t;
        }
    }

    private ICloseableIterator<V> emptyIterator() {
        releaseReference();
        return EmptyCloseableIterator.getInstance();
    }

    @Override
    public V getLatestValue(final Function<V, FDate> extractEndTime, final FDate key) {
        if (!acquireReference()) {
            return null;
        }
        try {
            final int lastIndex = list.size() - 1;
            final int highIndex = determineHighIndex(extractEndTime, key, lastIndex);
            if (highIndex < 0) {
                return null;
            }
            return list.get(highIndex);
        } finally {
            releaseReference();
        }
    }

    @Override
    public V getLatestValueOrFallback(final Function<V, FDate> extractEndTime, final FDate key) {
        if (!acquireReference()) {
            return null;
        }
        try {
            final int lastIndex = list.size() - 1;
            final int highIndex = determineHighIndex(extractEndTime, key, lastIndex);
            if (highIndex < 0) {
                if (list.isEmpty()) {
                    return null;
                } else {
                    return list.get(0);
                }
            }
            return list.get(highIndex);
        } finally {
            releaseReference();
        }
    }

    @Override
    public int getLatestValueIndex(final Function<V, FDate> extractEndTime, final FDate key) {
        if (!acquireReference()) {
            return -1;
        }
        try {
            final int lastIndex = list.size() - 1;
            final int highIndex = determineHighIndex(extractEndTime, key, lastIndex);
            if (highIndex < 0) {
                return -1;
            }
            return highIndex;
        } finally {
            releaseReference();
        }
    }

    @Override
    public int getLatestValueIndexOrFallback(final Function<V, FDate> extractEndTime, final FDate key) {
        if (!acquireReference()) {
            return -1;
        }
        try {
            final int lastIndex = list.size() - 1;
            final int highIndex = determineHighIndex(extractEndTime, key, lastIndex);
            if (highIndex < 0) {
                if (list.isEmpty()) {
                    return -1;
                } else {
                    return 0;
                }
            }
            return highIndex;
        } finally {
            releaseReference();
        }
    }

    @Override
    public V getLatestValue(final int index) {
        if (!acquireReference()) {
            return null;
        }
        try {
            if (index < 0) {
                return null;
            }
            if (index >= list.size()) {
                return null;
            }
            return list.get(index);
        } finally {
            releaseReference();
        }
    }

    @Override
    public V getLatestValueOrFallback(final int index) {
        if (!acquireReference()) {
            return null;
        }
        try {
            if (index < 0) {
                if (list.isEmpty()) {
                    return null;
                } else {
                    return list.get(0);
                }
            }
            if (index >= list.size()) {
                if (list.isEmpty()) {
                    return null;
                } else {
                    return list.get(list.size() - 1);
                }
            }
            return list.get(index);
        } finally {
            releaseReference();
        }
    }

    @Override
    public int size(final Function<V, FDate> extractEndTime, final FDate from, final FDate to) {
        if (!acquireReference()) {
            return 0;
        }
        try {
            final int toIndex = getLatestValueIndex(extractEndTime, to);
            if (toIndex < 0) {
                return 0;
            }
            int fromIndex = Integers.max(0, getLatestValueIndex(extractEndTime, from));
            final V fromValue = getLatestValue(fromIndex);
            final FDate fromValueKey = extractEndTime.apply(fromValue);
            if (fromValueKey.isBeforeNotNullSafe(from)) {
                fromIndex++;
            }
            return toIndex - fromIndex + 1;
        } finally {
            releaseReference();
        }
    }

    private int determineLowIndex(final Function<V, FDate> extractEndTime, final FDate low) {
        final int lowIndex;
        if (low == null || low.isBeforeNotNullSafe(extractEndTime.apply(list.get(0)))) {
            lowIndex = 0;
        } else {
            final int potentialLowIndex = FDates.bisect(extractEndTime, list, low, BisectDuplicateKeyHandling.LOWEST);
            final FDate potentialLowTime = extractEndTime.apply(list.get(potentialLowIndex));
            if (potentialLowTime.isBeforeNotNullSafe(low)) {
                lowIndex = potentialLowIndex + 1;
            } else {
                lowIndex = potentialLowIndex;
            }
        }
        return lowIndex;
    }

    private int determineHighIndex(final Function<V, FDate> extractEndTime, final FDate high, final int lastIndex) {
        if (list.isEmpty()) {
            return -1;
        }
        final int highIndex;
        if (high == null || high.isAfterNotNullSafe(extractEndTime.apply(list.get(lastIndex)))) {
            highIndex = lastIndex;
        } else {
            final int potentialHighIndex = FDates.bisect(extractEndTime, list, high,
                    BisectDuplicateKeyHandling.HIGHEST);
            final FDate potentialHighTime = extractEndTime.apply(list.get(potentialHighIndex));
            if (potentialHighTime.isAfterNotNullSafe(high)) {
                highIndex = potentialHighIndex - 1;
            } else {
                highIndex = potentialHighIndex;
            }
        }
        return highIndex;
    }

    /**
     * Keep the result strongly referenced while iterating and hold one usage reference so its list can never be
     * returned to the pool while this iterator is still active.
     */
    private static final class ResultReferenceCloseableIterator<V> implements ICloseableIterator<V> {
        private final ArrayFileBufferCacheResult<V> result;
        private final ICloseableIterator<V> delegate;
        private boolean closed;

        private ResultReferenceCloseableIterator(final ArrayFileBufferCacheResult<V> result,
                final ICloseableIterator<V> delegate) {
            this.result = result;
            this.delegate = delegate;
        }

        @Override
        public boolean hasNext() {
            return delegate.hasNext();
        }

        @Override
        public V next() {
            return delegate.next();
        }

        @Override
        public void close() {
            if (!closed) {
                closed = true;
                delegate.close();
                result.releaseReference();
            }
        }
    }

}
