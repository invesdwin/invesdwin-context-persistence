# TimeseriesDB query lookup optimizations

This review targets lookup and deserialization work done by `ATimeSeriesDB`, `ASegmentedTimeSeriesDB`, `ALiveSegmentedTimeSeriesDB`, `TimeSeriesLookupStorageCache`, and the segmented/live lookup caches. `ResetCache` signals belong to the historical cache layer in `invesdwin-util`; this module throws none.

## Shared lookups and cached values

- `ATimeSeriesDB`, `ASegmentedTimeSeriesDB` and `ALiveSegmentedTimeSeriesDB` obtain `TimeSeriesLookupStorageCache`/segmented lookup cache once per locked query instead of once per date-bound branch.
- `TimeSeriesLookupStorageCache` keeps a `ResultCacheKey` carrying the cache, method, summary and lock; its source is materialized only by the loader on a miss. Cache hits and already-present preload checks no longer allocate a file/mmap source. `ResultCacheKey` identity remains summary-only, and preload uses a lazy supplier after checking executor capacity and lock state.
- `TimeSeriesLookupStorageCache` caches an `IndexedValue` for `previousValueIndexLookupCache` and `nextValueIndexLookupCache`, storing both the index the loop resolved and the value it already loaded. A miss or hit returns that value directly; only a null value falls back to `getLatestValue(index)`.

## Segmented and live lookups

- `ASegmentedTimeSeriesLookupStorageCache.maybeInitSegmentSync/Async` checks the terminal segment status before asserting availability bounds, so complete segments pay no repeated bound/source callbacks. Empty checks in `getPreviousValueByValue`, `readRangeValuesReverse`, `latestValueIndexLookup` and `getLatestValueByValue` return null/empty/-1 instead of dereferencing a null first/last segment bound.
- `ALiveSegmentedTimeSeriesStorageCache.getPreviousValueByValue` delegates to the `ShiftBackUnitsLoop` path, preserving duplicate-timestamp handling instead of consuming every value at the requested timestamp.
- `SwitchingLiveSegment.getLatestValueIndex` returns `size() - 1` for the last live value, checks live `inProgress` before older `persistent`, skips `-1` indices, loads the provider's own resolved index rather than a stale result, validates the fetched value time, and adds the persistent offset only for live values. `getLatestValue` also guards null provider results.
- `VersionedTimeSeriesSegmentStatusTable.put` removes terminal entries for non-complete statuses, and `syncCacheWithDirectory` prunes terminal entries for externally deleted ranges.

## Cache invalidation and boundaries

- `FileBufferCache` maintains a key-index per hash key for result and mmap entries; `remove(hashKey)` visits only that key's entries instead of scanning both global maps. Removal listeners prune the index, and reinitialization clears both. `TimeSeriesLookupStorageCache.clearCaches` also invalidates the per-key `resultCache`, so stale weak values cannot survive a generation reset. The segmented outer cache no longer calls `FileBufferCache.remove` with a key-level hash that cannot match segment-level entries.
- `TimeSeriesDirectoryHashKey.getDirectoryHashKeyPerNode` returns the per-node field, keeping JVM isolation and preventing one node's progress cleanup from deleting another node's temporary directory.
- Summary-only iterators in `sizeByValue` and range preload use `hasNext` instead of terminating every walk by catching `NoSuchElementException`.
- Recovery walks: remote update polling reads the claim predicate once per clock-triggered iteration; abort reclaim uses one directory snapshot; generation listing filters cheap candidate names so each caller parses the generation number once.

## Deliberately retained contracts

- Persistent lookup-table `deleteRange` still invalidates one hash key by destroying or scanning the shared lookup map on Chronicle/MapDB; partitioning that persistent store format is a separate architecture change.
- Segmented index-boundary searches and prefix-value count walks remain backed by their loading caches; the resolved-index cache assumes complete status rows and reset generation invalidation.
- Live-segment value methods that iterate serialized values keep direct `next()` termination, where a caught `NoSuchElementException` marks end-of-stream while a `SerializationException` still propagates corruption.
- Residual candidates left unchanged: full payload-buffer purge on publish, captured segment-bounds overloads, properties snapshot caching across generation walks, array-result cache/consumer reference-count separation, combined latest-index/value segmented lookup, and direct heartbeat-registry path indexing remain documented candidates because each changes cache ownership, race semantics or persistent layout and needs a dedicated contract cell.

## Regression coverage

- `DirectoryHashKeyTest` pins distinct shared/per-node directories.
- `EmptySegmentedQueryTest` pins empty forward/reverse range, previous-value, latest-value and latest-index behavior.
- Existing `ResultCacheKeyTest`, `SegmentedCorruptBytesRecoveryTest` and the cached/segmented/live DB suites cover result-key identity, recovery, lookup modes and live segment paths.
- Full lane suite: 2884 run, 0 failures, 0 errors, 2 skipped, 2:50 min; framebuffer fork attested.
