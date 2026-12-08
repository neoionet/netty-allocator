package io.github.neoionet.netty.mimalloc;

import io.netty.buffer.ByteBufAllocatorMetric;
import io.netty.util.internal.UnstableApi;

import java.util.Objects;

@UnstableApi
public final class MiByteBufAllocatorMetric implements ByteBufAllocatorMetric {

    private final MiMallocByteBufAllocatorMetric directMetric;
    private final MiMallocByteBufAllocatorMetric heapMetric;

    MiByteBufAllocatorMetric(MiMallocByteBufAllocator direct, MiMallocByteBufAllocator heap) {
        this.directMetric = new MiMallocByteBufAllocatorMetric(direct);
        this.heapMetric = new MiMallocByteBufAllocatorMetric(heap);
    }

    @Override
    public long usedDirectMemory() {
        return directMetric.usedMemory();
    }

    @Override
    public long usedHeapMemory() {
        return heapMetric.usedMemory();
    }

    public MiMallocByteBufAllocatorMetric directMetric() {
        return directMetric;
    }

    public MiMallocByteBufAllocatorMetric heapMetric() {
        return heapMetric;
    }

    @Override
    public String toString() {
        return "MiByteBufAllocatorMetric(direct: " + directMetric + "; heap: " + heapMetric + ')';
    }

    public static final class MiMallocByteBufAllocatorMetric {

        private final MiMallocByteBufAllocator allocator;

        MiMallocByteBufAllocatorMetric(MiMallocByteBufAllocator allocator) {
            Objects.requireNonNull(allocator, "allocator");
            this.allocator = allocator;
        }

        // gauge
        public long usedMemory() {
            return allocator.usedMemory();
        }

        // gauge
        public int normalSegmentSize() {
            return allocator.normalSegmentSize();
        }

        // gauge
        public long maxSegmentCacheSize() {
            return allocator.maxSegmentCacheSize();
        }

        // gauge
        public int numCachedSegments() {
            return allocator.numCachedSegments();
        }

        // gauge
        public long numAbandonedSegments() {
            return allocator.numAbandonedSegments();
        }

        // gauge
        public long usedHugeMemory() {
            return allocator.usedHugeMemory();
        }

        // gauge
        public long numLocalHeaps() {
            return allocator.numLocalHeaps();
        }

        // gauge
        public long numSharedHeaps() {
            return allocator.numSharedHeaps();
        }

        // counter
        public long normalSegmentAllocations() {
            return allocator.normalSegmentAllocations();
        }

        // counter
        public long normalSegmentDeallocations() {
            return allocator.normalSegmentDeallocations();
        }

        // counter
        public long normalSegmentCacheHits() {
            return allocator.normalSegmentCacheHits();
        }

        // counter
        public long normalSegmentCacheReturns() {
            return allocator.normalSegmentCacheReturns();
        }

        // counter
        public long normalSegmentReclaims() {
            return allocator.normalSegmentReclaims();
        }

        // counter
        public long hugeSegmentAllocations() {
            return allocator.hugeSegmentAllocations();
        }

        // counter
        public long hugeSegmentDeallocations() {
            return allocator.hugeSegmentDeallocations();
        }

        // counter
        public long sharedHeapContentionFallbacks() {
            return allocator.sharedHeapContentionFallbacks();
        }

        // counter
        public long heapAbandons() {
            return allocator.heapAbandons();
        }

        // counter
        public long chunkAllocationOoms() {
            return allocator.chunkAllocationOoms();
        }

        @Override
        public String toString() {
            return "usedMemory: " + usedMemory()
                    + ", usedHugeMemory: " + usedHugeMemory()
                    + ", segmentSize: " + normalSegmentSize()
                    + ", cachedSegments: " + numCachedSegments()
                    + ", abandonedSegments: " + numAbandonedSegments()
                    + ", localHeaps: " + numLocalHeaps()
                    + ", sharedHeaps: " + numSharedHeaps()
                    + ", normalSegmentAllocations: " + normalSegmentAllocations()
                    + ", normalSegmentDeallocations: " + normalSegmentDeallocations()
                    + ", hugeSegmentAllocations: " + hugeSegmentAllocations()
                    + ", hugeSegmentDeallocations: " + hugeSegmentDeallocations()
                    + ", sharedHeapContentionFallbacks: " + sharedHeapContentionFallbacks()
                    + ", chunkAllocationOoms: " + chunkAllocationOoms();
        }
    }
}
