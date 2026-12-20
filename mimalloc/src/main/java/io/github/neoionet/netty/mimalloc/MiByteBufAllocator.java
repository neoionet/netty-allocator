package io.github.neoionet.netty.mimalloc;

import io.netty.buffer.AbstractByteBuf;
import io.netty.buffer.AbstractByteBufAllocator;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufAllocatorMetricProvider;
import io.netty.buffer.ByteBufAllocatorMetric;
import io.netty.buffer.UnpooledByteBufAllocator;
import io.netty.buffer.UnpooledDirectByteBuf;
import io.netty.buffer.UnpooledHeapByteBuf;
import io.netty.util.internal.PlatformDependent;
import io.netty.util.internal.UnstableApi;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;

import java.util.Locale;
import java.util.Objects;

import static io.github.neoionet.netty.mimalloc.MiMallocOption.AllocType;
import static io.github.neoionet.netty.mimalloc.MiByteBufUtil.MiB;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.calculateMaxHeapWrapsLength;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.calculateSegmentSizeInBytes;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.PageSearchStrategy;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.HeapStrategy;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.getDefaultHeapIdleTrim;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.getDefaultHeapStrategy;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.getDefaultMaxSharedHeapWrapsLength;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.getDefaultPageSearchStrategy;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.getDefaultSegmentSizeInBytes;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.getDefaultSegmentCacheSizeInBytes;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.calculateSegmentCacheSizeInBytes;

/**
 * A Free-List {@link ByteBufAllocator} derived from `mimalloc`:
 * <a href="https://www.microsoft.com/en-us/research/wp-content/uploads/2019/06/mimalloc-tr-v1.pdf">mimalloc-paper</a>.
 * <a href="https://github.com/microsoft/mimalloc">mimalloc-code</a>
 * <p>
 *
 * <strong>Note:</strong> This allocator is <strong>experimental</strong>.
 * It is recommended to roll out usage slowly, and to carefully monitor application performance in the process.
 * <p>
 * See the {@link MiMallocByteBufAllocator} class documentation for implementation details.
 */
@UnstableApi
public final class MiByteBufAllocator extends AbstractByteBufAllocator
        implements ByteBufAllocatorMetricProvider, ByteBufAllocatorMetric {

    private final MiMallocByteBufAllocator direct;
    private final MiMallocByteBufAllocator heap;
    private final MiByteBufAllocatorMetric metric;

    /**
     * Creates a new instance of {@code MiByteBufAllocator} with the default settings.
     */
    public MiByteBufAllocator() {
        this(defaultPreferDirect());
    }

    /**
     * Creates a new instance of {@code MiByteBufAllocator} with the specified preference for direct buffers.
     */
    public MiByteBufAllocator(boolean preferDirect) {
        this(preferDirect, builder());
    }

    private MiByteBufAllocator(boolean preferDirect, Builder builder) {
        super(preferDirect);
        this.direct = new MiMallocByteBufAllocator(new DirectChunkAllocator(this), builder, AllocType.DIRECT);
        this.heap = new MiMallocByteBufAllocator(new HeapChunkAllocator(this), builder, AllocType.HEAP);
        this.metric = new MiByteBufAllocatorMetric(direct, heap);
    }

    @Override
    protected ByteBuf newHeapBuffer(int initialCapacity, int maxCapacity) {
        return toLeakAwareBuffer(heap.allocate(initialCapacity, maxCapacity));
    }

    @Override
    protected ByteBuf newDirectBuffer(int initialCapacity, int maxCapacity) {
        return toLeakAwareBuffer(direct.allocate(initialCapacity, maxCapacity));
    }

    @Override
    public boolean isDirectBufferPooled() {
        return true;
    }

    @Override
    public MiByteBufAllocatorMetric metric() {
        return metric;
    }

    /** @deprecated use {@code metric().usedDirectMemory()} */
    @Deprecated
    @Override
    public long usedDirectMemory() {
        return metric().usedDirectMemory();
    }

    /** @deprecated use {@code metric().usedHeapMemory()} */
    @Deprecated
    @Override
    public long usedHeapMemory() {
        return metric().usedHeapMemory();
    }

    private static boolean defaultPreferDirect() {
        return !PlatformDependent.isExplicitNoPreferDirect();
    }

    private static final class HeapChunkAllocator implements MiMallocByteBufAllocator.ChunkAllocator {
        private final ByteBufAllocator allocator;

        private HeapChunkAllocator(ByteBufAllocator allocator) {
            this.allocator = allocator;
        }

        @Override
        public UnpooledHeapByteBuf allocate(int initialCapacity, int maxCapacity) {
            return PlatformDependent.hasUnsafe() ?
                    new MiUnpooledUnsafeHeapByteBuf(allocator, initialCapacity, maxCapacity) :
                    new MiUnpooledHeapByteBuf(allocator, initialCapacity, maxCapacity);
        }

        @Override
        public boolean chunkHasArray() {
            return true;
        }

        @Override
        public boolean chunkHasMemoryAddress() {
            return false;
        }
    }

    private static final class DirectChunkAllocator implements MiMallocByteBufAllocator.ChunkAllocator {
        private static final InternalLogger logger = InternalLoggerFactory.getInstance(DirectChunkAllocator.class);
        private static final boolean DIRECT_CHUNK_HAS_MEMORY_ADDRESS = probeDirectChunkHasMemoryAddress();

        private static boolean probeDirectChunkHasMemoryAddress() {
            AbstractByteBuf chunk = null;
            try {
                chunk = MiByteBufUtil.newDirectByteBuf(UnpooledByteBufAllocator.DEFAULT, 1, 1);
                return chunk.hasMemoryAddress();
            } catch (Throwable t) {
                logger.debug("Failed to probe direct chunk memory address support", t);
                return false; // Assume no memory address.
            } finally {
                if (chunk != null) {
                    try {
                        chunk.release();
                    } catch (Throwable t) {
                        logger.error("Failed to release the direct chunk", t);
                        // Nothing we can do.
                    }
                }
            }
        }

        private final ByteBufAllocator allocator;

        private DirectChunkAllocator(ByteBufAllocator allocator) {
            this.allocator = allocator;
        }

        @Override
        public UnpooledDirectByteBuf allocate(int initialCapacity, int maxCapacity) {
            return MiByteBufUtil.newDirectByteBuf(allocator, initialCapacity, maxCapacity);
        }

        @Override
        public boolean chunkHasArray() {
            return false;
        }

        @Override
        public boolean chunkHasMemoryAddress() {
            return DIRECT_CHUNK_HAS_MEMORY_ADDRESS;
        }
    }

    public static final class Builder {
        private static final InternalLogger logger = InternalLoggerFactory.getInstance(Builder.class);
        int segmentSizeInBytes = getDefaultSegmentSizeInBytes();
        PageSearchStrategy pageSearchStrategy = getDefaultPageSearchStrategy();
        int maxSharedHeapWrapsLength = getDefaultMaxSharedHeapWrapsLength();
        HeapStrategy heapStrategy = getDefaultHeapStrategy();
        long directSegmentCacheSizeInBytes = getDefaultSegmentCacheSizeInBytes(true);
        long heapSegmentCacheSizeInBytes = getDefaultSegmentCacheSizeInBytes(false);
        boolean heapIdleTrim = getDefaultHeapIdleTrim();

        private Builder() {
            if (logger.isDebugEnabled()) {
                logger.debug("Default segmentSizeInMiB: {}, instance: {}",
                        segmentSizeInBytes / MiB, this);
                logger.debug("Default pageSearchStrategy: {}, instance: {}",
                        pageSearchStrategy.name().toLowerCase(Locale.ROOT), this);
                logger.debug("Default maxSharedHeaps: {}, instance: {}",
                        maxSharedHeapWrapsLength, this);
                logger.debug("Default heapStrategy: {}, instance: {}",
                        heapStrategy.name().toLowerCase(Locale.ROOT), this);
                logger.debug("Default directSegmentCacheSizeInBytes: {}, instance: {}",
                        directSegmentCacheSizeInBytes, this);
                logger.debug("Default heapSegmentCacheSizeInBytes: {}, instance: {}",
                        heapSegmentCacheSizeInBytes, this);
                logger.debug("Default heapIdleTrim: {}, instance: {}", heapIdleTrim, this);
            }
        }

        /**
         * Sets the size of a segment, in MiB: rounded up to a power of two, from 1 to 32 (default 2; larger values
         * are clamped to 32 with a warning).
         *
         * @param segmentSizeInMiB the segment size, in MiB
         * @return this builder
         */
        public Builder segmentSizeInMiB(int segmentSizeInMiB) {
            this.segmentSizeInBytes = calculateSegmentSizeInBytes(segmentSizeInMiB);
            return this;
        }

        /**
         * Sets how much memory of free segments is kept for reuse, in MiB.
         * <p>
         * The cache is shared by all the heaps of the allocator, whatever thread freed a segment: any thread can reuse
         * it. The direct and the heap allocator each have a cache of this size, rounded down to whole segments. A
         * segment that becomes empty while the cache is full, or (when {@link #heapIdleTrim(boolean)} is off) in the
         * heap of a thread that exits, is freed instead.
         * Every decay interval (10 s), up to half of the cached segments are freed, the oldest first, among those that
         * stayed in the cache for a whole interval (see {@link #heapIdleTrim(boolean)} for who does it). When a new
         * segment cannot be allocated for lack of memory, cached segments are freed first and the allocation is tried
         * once more.
         * <p>
         * Default: a quarter of the maximum direct memory for the direct allocator,
         * and an eighth of the maximum heap for the heap allocator, at most 1 GiB.
         * 0 keeps none: every segment that becomes empty is freed, and a new one is allocated (and zeroed) when
         * needed; use it only when memory matters more than allocation speed.
         * The default can be set with {@code -Dio.github.neoionet.allocator.mimalloc.segment.cache.size.mib},
         * which then applies to both allocators.
         *
         * @param segmentCacheSizeInMiB the free segments to keep for reuse, in MiB, per allocator
         * @return this builder
         */
        public Builder segmentCacheSizeInMiB(int segmentCacheSizeInMiB) {
            this.directSegmentCacheSizeInBytes = this.heapSegmentCacheSizeInBytes
                    = calculateSegmentCacheSizeInBytes(segmentCacheSizeInMiB);
            return this;
        }

        public Builder pageSearchStrategy(PageSearchStrategy pageSearchStrategy) {
            Objects.requireNonNull(pageSearchStrategy, "pageSearchStrategy");
            this.pageSearchStrategy = pageSearchStrategy;
            return this;
        }

        /**
         * Sets the number of shared heaps, used by the threads that do not get a thread-local heap
         * (see {@link MiMallocOption.HeapStrategy}): rounded up to a power of two (default: twice the number of
         * available processors, rounded up to a power of two).
         * rounded up to a power of two (default: twice the number of available processors, rounded up to a power
         * of two).
         * <p>
         * Each thread is given a heap in turn the first time it allocates, so that up to this many threads each have
         * a heap of their own; when its heap is busy, a thread allocates from the next free one.
         * A heap is created when first used. More heaps lower the lock contention between threads,
         * but every heap in use keeps at least one segment. Raise it when many threads allocate at the same time and
         * {@code sharedHeapContentionFallbacks} grows.
         * <p>
         * The default can be set with {@code -Dio.github.neoionet.allocator.mimalloc.maxSharedHeaps}.
         *
         * @param maxSharedHeaps the number of shared heaps, rounded up to a power of two
         * @return this builder
         */
        public Builder maxSharedHeaps(int maxSharedHeaps) {
            this.maxSharedHeapWrapsLength = calculateMaxHeapWrapsLength(maxSharedHeaps);
            return this;
        }

        public Builder heapStrategy(HeapStrategy heapStrategy) {
            Objects.requireNonNull(heapStrategy, "heapStrategy");
            this.heapStrategy = heapStrategy;
            return this;
        }

        /**
         * Sets whether cached memory is released while the allocator is idle (default {@code true}).
         * <p>
         * When {@code true}:
         * <ul>
         *   <li>each thread-local heap of an event loop is trimmed by a task on its own event loop, which stops once
         *       the heap has nothing more to release, so that the event loop can still suspend;</li>
         *   <li>a JVM-wide daemon thread ({@code mi-shared-heaps-trim}), started once the allocator allocates its first
         *       segment, trims the shared heaps, skipping the busy ones;</li>
         *   <li>every decay interval (10 seconds), up to half of the segments that stayed in the shared cache of free
         *       segments for a whole interval are freed, the oldest first, by an event loop's trim task, the daemon
         *       thread, or an allocation (a few segments at a time), whichever comes first: one pass per interval for
         *       the whole allocator.</li>
         * </ul>
         * When {@code false}, no task or thread is started: memory cached by a heap is only released by later
         * allocations of that heap; the shared cache of free segments by later allocations of any heap, a few
         * segments at a time. A heap whose thread exits then frees its empty segments rather than caching them.
         * <p>
         * The default can be set with {@code -Dio.github.neoionet.allocator.mimalloc.heap.idle.trim}.
         *
         * @param heapIdleTrim whether to release cached memory while the allocator is idle
         * @return this builder
         */
        public Builder heapIdleTrim(boolean heapIdleTrim) {
            this.heapIdleTrim = heapIdleTrim;
            return this;
        }

        /**
         * @return A {@code MiByteBufAllocator} instance, with specified {@code preferDirect}
         */
        public MiByteBufAllocator build(boolean preferDirect) {
            return new MiByteBufAllocator(preferDirect, this);
        }

        /**
         * @return A {@code MiByteBufAllocator} instance, with default {@code preferDirect}
         */
        public MiByteBufAllocator build() {
            return new MiByteBufAllocator(defaultPreferDirect(), this);
        }
    }

    /**
     * @return A default {@code Builder} instance.
     */
    public static Builder builder() {
        return new Builder();
    }
}
