package io.github.neoionet.netty.mimalloc.micrometer;

import io.github.neoionet.netty.mimalloc.MiByteBufAllocator;
import io.github.neoionet.netty.mimalloc.MiByteBufAllocatorMetric;
import io.github.neoionet.netty.mimalloc.MiByteBufAllocatorMetric.MiMallocByteBufAllocatorMetric;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.binder.BaseUnits;
import io.micrometer.core.instrument.binder.MeterBinder;
import io.netty.util.internal.UnstableApi;

import java.util.Objects;
import java.util.function.ToDoubleFunction;

/**
 * {@link MeterBinder} for the metrics of a {@link MiByteBufAllocator}, beyond the used memory that Micrometer's
 * {@code NettyAllocatorMetrics} already reports (as {@code netty.allocator.memory.used}): bind both to get it too.
 * <p>
 * Every meter is tagged like the meters of {@code NettyAllocatorMetrics}: {@code id} (the allocator's
 * {@link Object#hashCode()}), {@code allocator.type} ({@code MiByteBufAllocator}) and {@code memory.type}
 * ({@code direct} or {@code heap}: the direct and the heap allocator have their own segments and heaps), plus the
 * tags given to the constructor.
 * <p>
 * The counters only grow while the allocator lives. The values are read one by one when the registry is scraped:
 * they are not a consistent snapshot of the allocator.
 * <p>
 * The names, tags and units of the meters may still change in a later release, which would break the dashboards
 * and alerts that use them: check the release notes when upgrading.
 */
@UnstableApi
public final class MiByteBufAllocatorMetrics implements MeterBinder {

    private static final String PREFIX = "mimalloc.";
    // The tag keys of Micrometer's `NettyAllocatorMetrics` (`NettyMeters`, whose key name enums are package-private),
    // so that the meters of both binders can be selected by the same tags.
    private static final String ID = "id";
    private static final String ALLOCATOR_TYPE = "allocator.type";
    private static final String MEMORY_TYPE = "memory.type";
    private static final String SEGMENT_KIND = "segment.kind";

    private final MiByteBufAllocator allocator;
    private final Iterable<Tag> extraTags;

    /**
     * Creates a binder for the given allocator.
     *
     * @param allocator the allocator to instrument: the instance the application allocates with
     */
    public MiByteBufAllocatorMetrics(MiByteBufAllocator allocator) {
        this(allocator, Tags.empty());
    }

    /**
     * Creates a binder for the given allocator, with tags added to every meter.
     *
     * @param allocator the allocator to instrument: the instance the application allocates with
     * @param tags      the tags to add to every meter
     */
    public MiByteBufAllocatorMetrics(MiByteBufAllocator allocator, Iterable<Tag> tags) {
        this.allocator = Objects.requireNonNull(allocator, "allocator");
        this.extraTags = Objects.requireNonNull(tags, "tags");
    }

    @Override
    public void bindTo(MeterRegistry registry) {
        Tags tags = Tags.of(extraTags).and(
                ID, String.valueOf(allocator.hashCode()),
                ALLOCATOR_TYPE, allocator.getClass().getSimpleName());
        // The metric objects are held by the allocator for its life, so the meters' weak references to them hold.
        MiByteBufAllocatorMetric metric = allocator.metric();
        bindTo(registry, metric.directMetric(), tags.and(memoryType("direct")));
        bindTo(registry, metric.heapMetric(), tags.and(memoryType("heap")));
    }

    private static Tag memoryType(String type) {
        return Tag.of(MEMORY_TYPE, type);
    }

    private static void bindTo(MeterRegistry registry, MiMallocByteBufAllocatorMetric m, Tags tags) {
        // ---- configuration ----
        gauge(registry, "segment.size", m, MiMallocByteBufAllocatorMetric::normalSegmentSize, tags,
                BaseUnits.BYTES, "The size of a normal segment");
        gauge(registry, "segment.cache.max", m, MiMallocByteBufAllocatorMetric::maxSegmentCacheSize, tags,
                BaseUnits.BYTES, "The most memory the cache of free segments keeps");

        // ---- gauges ----
        gauge(registry, "segment.cached", m, MiMallocByteBufAllocatorMetric::numCachedSegments, tags,
                null, "The free segments kept in the cache for reuse");
        gauge(registry, "segment.abandoned", m, MiMallocByteBufAllocatorMetric::numAbandonedSegments, tags,
                null, "The segments of exited threads, waiting to be reclaimed");
        gauge(registry, "memory.huge", m, MiMallocByteBufAllocatorMetric::usedHugeMemory, tags,
                BaseUnits.BYTES, "The memory of huge segments, each holding one buffer," +
                        " including buffers placed in a dedicated segment on shared-heap lock contention");
        gauge(registry, "local.heaps", m, MiMallocByteBufAllocatorMetric::numLocalHeaps, tags,
                null, "The thread-local heaps not abandoned yet");
        gauge(registry, "shared.heaps", m, MiMallocByteBufAllocatorMetric::numSharedHeaps, tags,
                null, "The shared heaps created");

        // ---- counters ----
        counter(registry, "segment.allocations", m, MiMallocByteBufAllocatorMetric::normalSegmentAllocations,
                tags.and(SEGMENT_KIND, "normal"), "Segments allocated");
        counter(registry, "segment.allocations", m, MiMallocByteBufAllocatorMetric::hugeSegmentAllocations,
                tags.and(SEGMENT_KIND, "huge"), "Segments allocated");
        counter(registry, "segment.deallocations", m, MiMallocByteBufAllocatorMetric::normalSegmentDeallocations,
                tags.and(SEGMENT_KIND, "normal"), "Segments deallocated");
        counter(registry, "segment.deallocations", m, MiMallocByteBufAllocatorMetric::hugeSegmentDeallocations,
                tags.and(SEGMENT_KIND, "huge"), "Segments deallocated");
        counter(registry, "segment.cache.hits", m, MiMallocByteBufAllocatorMetric::normalSegmentCacheHits,
                tags, "Segments taken from the cache instead of allocated");
        counter(registry, "segment.cache.returns", m, MiMallocByteBufAllocatorMetric::normalSegmentCacheReturns,
                tags, "Empty segments put in the cache instead of deallocated");
        counter(registry, "segment.reclaims", m, MiMallocByteBufAllocatorMetric::normalSegmentReclaims,
                tags, "Abandoned segments reclaimed by a heap (taken over, or freed/cached if empty)");
        counter(registry, "shared.heap.contention.fallbacks", m,
                MiMallocByteBufAllocatorMetric::sharedHeapContentionFallbacks, tags,
                "Allocations given a segment of their own, as no shared heap could be locked");
        counter(registry, "heap.abandons", m, MiMallocByteBufAllocatorMetric::heapAbandons,
                tags, "Heaps abandoned");
        counter(registry, "chunk.allocation.ooms", m, MiMallocByteBufAllocatorMetric::chunkAllocationOoms,
                tags, "Failed attempts to allocate the memory of a segment, retried or not");
    }

    private static void gauge(MeterRegistry registry, String name, MiMallocByteBufAllocatorMetric m,
                              ToDoubleFunction<MiMallocByteBufAllocatorMetric> f, Tags tags, String baseUnit,
                              String description) {
        Gauge.builder(PREFIX + name, m, f)
                .tags(tags)
                .baseUnit(baseUnit)
                .description(description)
                .register(registry);
    }

    private static void counter(MeterRegistry registry, String name, MiMallocByteBufAllocatorMetric m,
                                ToDoubleFunction<MiMallocByteBufAllocatorMetric> f, Tags tags, String description) {
        FunctionCounter.builder(PREFIX + name, m, f)
                .tags(tags)
                .description(description)
                .register(registry);
    }
}
