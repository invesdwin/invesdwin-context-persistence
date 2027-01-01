package de.invesdwin.context.persistence.timeseriesdb.buffer;

import java.io.File;
import java.io.IOException;
import java.lang.ref.SoftReference;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import javax.annotation.concurrent.ThreadSafe;

import com.github.benmanes.caffeine.cache.AsyncLoadingCache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.LoadingCache;
import com.github.benmanes.caffeine.cache.RemovalCause;

import de.invesdwin.context.beans.hook.ReinitializationHookManager;
import de.invesdwin.context.beans.hook.ReinitializationHookSupport;
import de.invesdwin.context.persistence.timeseriesdb.IDeserializingCloseableIterable;
import de.invesdwin.context.persistence.timeseriesdb.TimeSeriesProperties;
import de.invesdwin.context.persistence.timeseriesdb.buffer.source.IFileBufferSource;
import de.invesdwin.context.persistence.timeseriesdb.storage.memory.MemoryFileSummary;
import de.invesdwin.context.persistence.timeseriesdb.updater.ATimeSeriesUpdater;
import de.invesdwin.util.collections.factory.ILockCollectionFactory;
import de.invesdwin.util.collections.iterable.ICloseableIterator;
import de.invesdwin.util.concurrent.Executors;
import de.invesdwin.util.concurrent.WrappedExecutorService;
import de.invesdwin.util.concurrent.future.Futures;
import de.invesdwin.util.concurrent.lock.ILock;
import de.invesdwin.util.concurrent.pool.AgronaObjectPool;
import de.invesdwin.util.concurrent.pool.IObjectPool;
import de.invesdwin.util.concurrent.pool.MemoryLimit;
import de.invesdwin.util.lang.Objects;
import de.invesdwin.util.lang.string.description.TextDescription;
import de.invesdwin.util.streams.buffer.bytes.IByteBuffer;
import de.invesdwin.util.streams.buffer.file.IMemoryMappedFile;
import de.invesdwin.util.streams.buffer.file.MemoryMappedFile;
import de.invesdwin.util.time.date.FTimeUnit;

@SuppressWarnings({ "unchecked", "rawtypes" })
@ThreadSafe
public final class FileBufferCache {

    private static final WrappedExecutorService PRELOAD_EXECUTOR;
    private static final WrappedExecutorService LOAD_EXECUTOR;

    static {
        if (TimeSeriesProperties.FILE_BUFFER_CACHE_SEGMENTS_ENABLED
                && TimeSeriesProperties.FILE_BUFFER_CACHE_PRELOAD_ENABLED) {
            PRELOAD_EXECUTOR = Executors.newFixedThreadPool(FileBufferCache.class.getSimpleName() + "_PRELOAD", 1)
                    .setDynamicThreadName(false);
        } else {
            PRELOAD_EXECUTOR = null;
        }
        LOAD_EXECUTOR = Executors.newFixedCallerRunsThreadPool(FileBufferCache.class.getSimpleName() + "_LOAD", 1)
                .setDynamicThreadName(false);
    }

    private static final AsyncLoadingCache<ResultCacheKey, SoftReference<IFileBufferCacheResult>> RESULT_CACHE;
    private static final LoadingCache<FileCacheKey, IMemoryMappedFile> FILE_CACHE;
    private static final Map<String, Set<ResultCacheKey>> RESULT_KEYS_BY_HASH_KEY = ILockCollectionFactory
            .getInstance(true)
            .newConcurrentMap();
    private static final Map<String, Set<FileCacheKey>> FILE_KEYS_BY_HASH_KEY = ILockCollectionFactory
            .getInstance(true)
            .newConcurrentMap();

    private static final IObjectPool<ArrayList> LIST_POOL = new AgronaObjectPool<ArrayList>(
            () -> new ArrayList<>(ATimeSeriesUpdater.DEFAULT_BATCH_FLUSH_INTERVAL),
            TimeSeriesProperties.FILE_BUFFER_CACHE_MAX_SEGMENTS_COUNT);

    /**
     * Only allow one thread at a time to clear the cache.
     */
    private static final ILock RESULT_CACHE_CLEAR_LOCK = ILockCollectionFactory.getInstance(true)
            .newLock(FileBufferCache.class.getSimpleName() + "_RESULT_CACHE_CLEAR_LOCK");

    static {
        RESULT_CACHE = Caffeine.newBuilder()
                .maximumSize(TimeSeriesProperties.FILE_BUFFER_CACHE_MAX_SEGMENTS_COUNT)
                .expireAfterAccess(
                        TimeSeriesProperties.FILE_BUFFER_CACHE_EVICTION_TIMEOUT.longValue(FTimeUnit.MILLISECONDS),
                        TimeUnit.MILLISECONDS)
                .removalListener(FileBufferCache::resultCache_onRemoval)
                .executor(LOAD_EXECUTOR)
                .<ResultCacheKey, SoftReference<IFileBufferCacheResult>> buildAsync(FileBufferCache::resultCache_load);
        FILE_CACHE = Caffeine.newBuilder()
                .maximumSize(TimeSeriesProperties.FILE_BUFFER_CACHE_MAX_MMAP_COUNT)
                .expireAfterAccess(
                        TimeSeriesProperties.FILE_BUFFER_CACHE_EVICTION_TIMEOUT.longValue(FTimeUnit.MILLISECONDS),
                        TimeUnit.MILLISECONDS)
                .removalListener(FileBufferCache::fileCache_onRemoval)
                .<FileCacheKey, IMemoryMappedFile> build(FileBufferCache::fileCache_load);
        ReinitializationHookManager.register(new ReinitializationHookSupport() {
            @Override
            public void reinitializationStarted() {
                RESULT_CACHE.asMap().clear();
                FILE_CACHE.asMap().clear();
                RESULT_KEYS_BY_HASH_KEY.clear();
                FILE_KEYS_BY_HASH_KEY.clear();
            }
        });
    }

    private FileBufferCache() {}

    private static void resultCache_onRemoval(final ResultCacheKey key,
            final SoftReference<IFileBufferCacheResult> valueHolder, final RemovalCause cause) {
        removeResultKeyIndex(key);
        if (valueHolder == null) {
            return;
        }
        final IFileBufferCacheResult value = valueHolder.get();
        if (value instanceof ArrayFileBufferCacheResult) {
            final ArrayFileBufferCacheResult cValue = (ArrayFileBufferCacheResult) value;
            //this cache is the constructor owner; release it AFTER the valueHolder lookup so a collected soft reference
            //does not double-release, and BEFORE the zero check so the list pools only when both cache owners and all
            //active iterators are done
            cValue.releaseReference();
        }
    }

    /**
     * Returns the cleared list to {@link #LIST_POOL} exactly once when the last reference was released and the result had
     * been used through an iterator. Called from the result's reference release, whichever owner (this cache, the per-key
     * result cache or the last iterator) drove the count to zero.
     */
    static void poolResultIfUnused(final ArrayFileBufferCacheResult result) {
        if (!result.isUsed() || !result.claimPoolList()) {
            return;
        }
        final ArrayList arrayList = result.getListForPooling();
        arrayList.clear();
        LIST_POOL.returnObject(arrayList);
    }

    /**
     * Atomically acquires one owner reference on an array result for a consumer cache. Returns false when the result
     * already reached zero or its list was pooled, so callers must reload instead of resurrecting it.
     */
    public static boolean acquireResultOwnerReference(final IFileBufferCacheResult result) {
        if (result instanceof ArrayFileBufferCacheResult) {
            return ((ArrayFileBufferCacheResult) result).acquireReference();
        }
        return true;
    }

    private static SoftReference resultCache_load(final ResultCacheKey key) throws Exception {
        final IFileBufferSource source = key.getSource();
        final ILock readLock = source.getReadLock();
        if (!readLock.tryLock()) {
            //prevent async deadlock when write lock is active
            key.setSource(null);
            return null;
        }
        try {
            final IByteBuffer buffer = source.getBuffer();
            if (buffer != null) {
                return new SoftReference<IFileBufferCacheResult>(
                        new ByteBufferFileBufferCacheResult<>(buffer, source.getSerde(), source.getFixedLength()));
            } else {
                final IDeserializingCloseableIterable iterable = source.getIterable();
                if (TimeSeriesProperties.FILE_BUFFER_CACHE_FLYWEIGHT_ARRAY_ALLOCATOR != null
                        && iterable.getFixedLength() != null && iterable.getFixedLength() > 0) {
                    return new SoftReference<IFileBufferCacheResult>(new ByteBufferFileBufferCacheResult<>(
                            TimeSeriesProperties.FILE_BUFFER_CACHE_FLYWEIGHT_ARRAY_ALLOCATOR, iterable));
                } else {
                    key.setSource(null);
                    final ArrayList list = LIST_POOL.borrowObject();
                    try (ICloseableIterator it = iterable.iterator()) {
                        while (true) {
                            list.add(it.next());
                        }
                    } catch (final NoSuchElementException e) {
                        //end reached
                    }
                    return new SoftReference<IFileBufferCacheResult>(new ArrayFileBufferCacheResult(
                            new TextDescription("%s.resultCache_load(%s)", FileBufferCache.class.getSimpleName(), key),
                            list));
                }
            }
        } finally {
            readLock.unlock();
        }
    }

    private static void fileCache_onRemoval(final FileCacheKey key, final IMemoryMappedFile value,
            final RemovalCause cause) {
        removeFileKeyIndex(key);
        if (value == null) {
            return;
        }
        synchronized (value.getRefCountLock()) {
            if (value.getRefCount() == 0) {
                //close directly if possible if not in use
                value.close();
            } else {
                //if possible let the last refCount decrement close it, otherwise let the garbage collector and finalizer handle it later
                value.markForClose();
            }
        }
    }

    private static IMemoryMappedFile fileCache_load(final FileCacheKey key) {
        final File memoryFile = key.getMemoryFile();
        try {
            return MemoryMappedFile.map(key.isCloseAllowed(), memoryFile, 0L, memoryFile.length(), true, false);
        } catch (final IOException e) {
            throw new RuntimeException(e);
        }
    }

    private static Set<ResultCacheKey> resultKeysFor(final String hashKey) {
        return RESULT_KEYS_BY_HASH_KEY.computeIfAbsent(hashKey, k -> ConcurrentHashMap.newKeySet());
    }

    private static Set<FileCacheKey> fileKeysFor(final String hashKey) {
        return FILE_KEYS_BY_HASH_KEY.computeIfAbsent(hashKey, k -> ConcurrentHashMap.newKeySet());
    }

    private static void removeResultKeyIndex(final ResultCacheKey key) {
        if (key == null) {
            return;
        }
        final String hashKey = key.getHashKey();
        final Set<ResultCacheKey> keys = RESULT_KEYS_BY_HASH_KEY.get(hashKey);
        if (keys != null) {
            keys.remove(key);
            if (keys.isEmpty()) {
                RESULT_KEYS_BY_HASH_KEY.remove(hashKey, keys);
            }
        }
    }

    private static void removeFileKeyIndex(final FileCacheKey key) {
        if (key == null) {
            return;
        }
        final String hashKey = key.getHashKey();
        final Set<FileCacheKey> keys = FILE_KEYS_BY_HASH_KEY.get(hashKey);
        if (keys != null) {
            keys.remove(key);
            if (keys.isEmpty()) {
                FILE_KEYS_BY_HASH_KEY.remove(hashKey, keys);
            }
        }
    }

    public static void remove(final String hashKey) {
        final Set<ResultCacheKey> resultKeys = RESULT_KEYS_BY_HASH_KEY.remove(hashKey);
        if (resultKeys != null) {
            final ConcurrentMap<ResultCacheKey, ?> asMap = RESULT_CACHE.asMap();
            for (final ResultCacheKey key : resultKeys) {
                asMap.remove(key);
            }
        }
        final Set<FileCacheKey> fileKeys = FILE_KEYS_BY_HASH_KEY.remove(hashKey);
        if (fileKeys != null) {
            final ConcurrentMap<FileCacheKey, IMemoryMappedFile> asMap = FILE_CACHE.asMap();
            for (final FileCacheKey key : fileKeys) {
                asMap.remove(key);
            }
        }
    }

    public static <T> IFileBufferCacheResult<T> getResult(final String hashKey, final MemoryFileSummary summary,
            final IFileBufferSource source) {
        if (TimeSeriesProperties.FILE_BUFFER_CACHE_SEGMENTS_ENABLED) {
            if (source.getReadLock().isLocked()) {
                //prevent async deadlock when write lock is active
                return getResultNoCache(source);
            }
            final ResultCacheKey key = new ResultCacheKey(hashKey, summary, source);
            resultKeysFor(hashKey).add(key);
            final ConcurrentMap<ResultCacheKey, ?> asMap = RESULT_CACHE.asMap();
            if (MemoryLimit.isMemoryLimitReached() && !asMap.containsKey(key)) {
                if (!MemoryLimit.maybeClearCacheUnchecked(FileBufferCache.class, "RESULT_CACHE", RESULT_CACHE,
                        RESULT_CACHE_CLEAR_LOCK, TimeSeriesProperties.FILE_BUFFER_CACHE_MIN_SEGMENTS_COUNT)) {
                    maybeEvictOneResult(asMap);
                }
            }
            try {
                final SoftReference<IFileBufferCacheResult> valueHolder = Futures.getNoInterrupt(RESULT_CACHE.get(key),
                        TimeSeriesProperties.FILE_BUFFER_CACHE_ASYNC_TIMEOUT);
                if (valueHolder == null) {
                    RESULT_CACHE.asMap().remove(key);
                    return getResultNoCache(source);
                }
                final IFileBufferCacheResult value = valueHolder.get();
                if (value == null) {
                    RESULT_CACHE.asMap().remove(key);
                    return getResultNoCache(source);
                }
                return value;
            } catch (final TimeoutException e) {
                //prevent async deadlock when write lock just became active; also drop the cached
                //future - Futures.get() cancels it on timeout/interrupt, and leaving a cancelled
                //future in the cache would poison every later reader with a CancellationException
                RESULT_CACHE.asMap().remove(key);
                return getResultNoCache(source);
            } catch (final CancellationException e) {
                //the cached future was cancelled by an earlier timed-out reader (see above); evict
                //the poisoned entry and serve this read synchronously
                RESULT_CACHE.asMap().remove(key);
                return getResultNoCache(source);
            }
        } else {
            return getResultNoCache(source);
        }
    }

    protected static void maybeEvictOneResult(final ConcurrentMap<ResultCacheKey, ?> asMap) {
        if (asMap.size() >= TimeSeriesProperties.FILE_BUFFER_CACHE_MIN_SEGMENTS_COUNT
                && RESULT_CACHE_CLEAR_LOCK.tryLock()) {
            try {
                if (asMap.size() >= TimeSeriesProperties.FILE_BUFFER_CACHE_MIN_SEGMENTS_COUNT) {
                    /*
                     * either clear the whole cache in maybeClearCacheUnchecked or evict one element to make space for
                     * loading another element; don't know which order the iterator will go through the elements
                     * (hopefully least recently accessed/added), maybe picking a random one or using a heuristic based
                     * on time comparisons would be better (e.g. when this request is earlier, evict the newest and vice
                     * versa)
                     */
                    final Iterator<ResultCacheKey> iterator = asMap.keySet().iterator();
                    while (iterator.hasNext()) {
                        final ResultCacheKey first = iterator.next();
                        if (asMap.remove(first) != null) {
                            break;
                        }
                    }
                }
            } finally {
                RESULT_CACHE_CLEAR_LOCK.unlock();
            }
        }
    }

    private static <T> IFileBufferCacheResult<T> getResultNoCache(final IFileBufferSource source) {
        final IByteBuffer buffer = source.getBuffer();
        if (buffer != null) {
            return new ByteBufferFileBufferCacheResult<>(buffer, source.getSerde(), source.getFixedLength());
        } else {
            return new IterableFileBufferCacheResult(source.getIterable());
        }
    }

    public static IMemoryMappedFile getFile(final String hashKey, final String memoryFilePath,
            final boolean closeAllowed) {
        if (TimeSeriesProperties.FILE_BUFFER_CACHE_MMAP_ENABLED) {
            final FileCacheKey key = new FileCacheKey(hashKey, new File(memoryFilePath), closeAllowed);
            fileKeysFor(hashKey).add(key);
            final IMemoryMappedFile value = FILE_CACHE.get(key);
            return value;
        } else {
            return null;
        }
    }

    public static <T> void preloadResult(final String hashKey, final MemoryFileSummary summary,
            final IFileBufferSource source) {
        preloadResult(hashKey, summary, source.getReadLock(), () -> source);
    }

    public static <T> void preloadResult(final String hashKey, final MemoryFileSummary summary, final ILock readLock,
            final Supplier<IFileBufferSource> sourceSupplier) {
        if (PRELOAD_EXECUTOR == null) {
            return;
        }
        if (PRELOAD_EXECUTOR.getPendingCount() > 3) {
            return;
        }
        if (readLock.isLocked()) {
            //prevent async deadlock when write lock is active
            return;
        }
        PRELOAD_EXECUTOR.execute(() -> getResult(hashKey, summary, sourceSupplier.get()));
    }

    static final class ResultCacheKey {

        private final String hashKey;
        private final MemoryFileSummary summary;
        private IFileBufferSource source;
        private final int hashCode;

        ResultCacheKey(final String hashKey, final MemoryFileSummary summary, final IFileBufferSource source) {
            this.hashKey = hashKey;
            this.summary = summary;
            this.source = source;
            this.hashCode = Objects.hashCode(ResultCacheKey.class, hashKey, summary);
        }

        public String getHashKey() {
            return hashKey;
        }

        public MemoryFileSummary getSummary() {
            return summary;
        }

        public IFileBufferSource getSource() {
            return source;
        }

        public void setSource(final IFileBufferSource source) {
            this.source = source;
        }

        @Override
        public int hashCode() {
            return hashCode;
        }

        @Override
        public boolean equals(final Object obj) {
            if (obj instanceof ResultCacheKey) {
                final ResultCacheKey cObj = (ResultCacheKey) obj;
                //hashCode alone only identifies the bucket - hashKey and summary decide identity (the source is
                //deliberately not part of the identity, it is re-set via setSource on the shared entry); value-equal
                //hashKey/summary keep equal hashCodes, so this stays hashCode-consistent
                return hashCode == cObj.hashCode && Objects.equals(hashKey, cObj.hashKey)
                        && Objects.equals(summary, cObj.summary);
            }
            return false;
        }

    }

    private static final class FileCacheKey {

        private final String hashKey;
        private final File memoryFile;
        private final boolean closeAllowed;
        private final int hashCode;

        private FileCacheKey(final String hashKey, final File memoryFile, final boolean closeAllowed) {
            this.hashKey = hashKey;
            this.memoryFile = memoryFile;
            this.closeAllowed = closeAllowed;
            this.hashCode = Objects.hashCode(FileCacheKey.class, hashKey, memoryFile, closeAllowed);
        }

        public String getHashKey() {
            return hashKey;
        }

        public File getMemoryFile() {
            return memoryFile;
        }

        public boolean isCloseAllowed() {
            return closeAllowed;
        }

        @Override
        public int hashCode() {
            return hashCode;
        }

        @Override
        public boolean equals(final Object obj) {
            if (obj instanceof FileCacheKey) {
                final FileCacheKey cObj = (FileCacheKey) obj;
                return Objects.equals(hashKey, cObj.hashKey) && Objects.equals(memoryFile, cObj.memoryFile)
                        && Objects.equals(closeAllowed, cObj.closeAllowed);
            }
            return false;
        }

    }

}
