package io.github.neoionet.netty.mimalloc;

import io.netty.buffer.AbstractByteBuf;
import io.netty.buffer.AbstractReferenceCountedByteBuf;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.buffer.ByteBufUtil;
import io.netty.util.ByteProcessor;
import io.netty.util.CharsetUtil;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.FastThreadLocal;
import io.netty.util.concurrent.FastThreadLocalThread;
import io.netty.util.internal.PlatformDependent;
import io.netty.util.internal.ThreadExecutorMap;
import io.netty.util.internal.logging.InternalLogger;
import io.netty.util.internal.logging.InternalLoggerFactory;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.lang.ref.WeakReference;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.channels.GatheringByteChannel;
import java.nio.channels.ScatteringByteChannel;
import java.nio.charset.Charset;
import java.util.ArrayDeque;
import java.util.Arrays;
import java.util.Locale;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.locks.LockSupport;

import static io.github.neoionet.netty.mimalloc.MiMallocByteBufAllocator.CollectType.ABANDON;
import static io.github.neoionet.netty.mimalloc.MiMallocByteBufAllocator.CollectType.FORCE;
import static io.github.neoionet.netty.mimalloc.MiMallocByteBufAllocator.CollectType.NORMAL;
import static io.github.neoionet.netty.mimalloc.MiMallocByteBufAllocator.Page.DELAYED_FREEING;
import static io.github.neoionet.netty.mimalloc.MiMallocByteBufAllocator.Page.INIT_EMPTY_THREAD_FREELIST;
import static io.github.neoionet.netty.mimalloc.MiMallocByteBufAllocator.Page.NEVER_DELAYED_FREE;
import static io.github.neoionet.netty.mimalloc.MiMallocByteBufAllocator.Page.NO_DELAYED_FREE;
import static io.github.neoionet.netty.mimalloc.MiMallocByteBufAllocator.Page.USE_DELAYED_FREE;
import static io.github.neoionet.netty.mimalloc.MiMallocByteBufAllocator.SegmentKind.SEGMENT_HUGE;
import static io.github.neoionet.netty.mimalloc.MiMallocByteBufAllocator.SegmentKind.SEGMENT_NORMAL;
import static io.github.neoionet.netty.mimalloc.MiByteBufUtil.KiB;
import static io.github.neoionet.netty.mimalloc.MiByteBufUtil.MiB;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.AllocType;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.HeapStrategy.AUTO;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.HeapStrategy.SHARED;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.PageSearchStrategy.BEST;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.PageSearchStrategy;
import static io.github.neoionet.netty.mimalloc.MiMallocOption.HeapStrategy;

final class MiMallocByteBufAllocator {

    private static final InternalLogger logger = InternalLoggerFactory.getInstance(MiMallocByteBufAllocator.class);
    // 8 bytes
    private static final int WORD_SIZE = 8;
    private static final int WORD_SIZE_MASK = WORD_SIZE - 1;

    // 64 KiB
    private static final int SEGMENT_SLICE_SHIFT = 16;
    // 64 KiB
    private static final int SMALL_PAGE_SHIFT = SEGMENT_SLICE_SHIFT;
    // 512 KiB
    private static final int MEDIUM_PAGE_SHIFT = 3 + SMALL_PAGE_SHIFT;

    // 4 KiB
    private static final int DEFAULT_OS_PAGE_SHIFT = 12;

    // Max size for fast path allocation: 1 KiB
    private static final int PAGES_FREE_DIRECT_SIZE_MAX = 1024;
    // Fast path allocation array size
    private static final int PAGES_FREE_DIRECT_ARRAY_SIZE = 128;

    // 64 KiB
    private static final int SEGMENT_SLICE_SIZE = 1 << SEGMENT_SLICE_SHIFT;

    // Small page size: 64 KiB, for small objects: [1 byte, 8 KiB]
    private static final int SMALL_PAGE_SIZE = 1 << SMALL_PAGE_SHIFT;
    // Medium page size: 512 KiB, for medium objects: (8 KiB, MEDIUM_BLOCK_SIZE_MAX KiB]
    private static final int MEDIUM_PAGE_SIZE = 1 << MEDIUM_PAGE_SHIFT;

    // 4 KiB
    private static final int DEFAULT_OS_PAGE_SIZE = 1 << DEFAULT_OS_PAGE_SHIFT;

    // 8 KiB
    private static final int SMALL_BLOCK_SIZE_MAX = SMALL_PAGE_SIZE >> 3;

    // 128 KiB
    private static final int MEDIUM_BLOCK_SIZE_MAX = MEDIUM_PAGE_SIZE >> 2;
    private static final int MEDIUM_BLOCK_WORD_SIZE_MAX = MEDIUM_BLOCK_SIZE_MAX >> 3;

    private static final int SPAN_QUEUE_MAX_INDEX = 31;

    private static final int MAX_PAGE_CANDIDATE_SEARCH = 5;
    private static final int MAX_FULL_PAGE_MOVE = 10;

    private static final int[] EMPTY_CACHE = new int[0];
    private static final Page EMPTY_PAGE = new Page();
    // 4 KiB
    private static final int PAGE_MAX_EXTEND_SIZE = 4 * 1024;

    private static final int PAGE_MIN_EXTEND_BLOCKS = 4;

    private static final int PAGE_QUEUE_BIN_LARGE_INDEX = 53;

    private static final int PAGE_QUEUE_BIN_FULL_INDEX = PAGE_QUEUE_BIN_LARGE_INDEX + 1;

    private final FastThreadLocal<LocalHeap> THREAD_LOCAL_HEAP;

    private final ConcurrentLinkedDeque<Segment> abandonedSegmentDeque;
    // Count of abandoned segments for this allocator.
    private final AtomicLong abandonedSegmentCount = new AtomicLong();

    private final ChunkAllocator chunkAllocator;

    private final int segmentSizeInBytesParam;
    private final int sliceCountParam;
    private final int largeBlockSizeMaxParam;
    private final PageSearchStrategy pageSearchStrategyParam;
    private final HeapStrategy heapStrategyParam;
    private final int maxCacheSegmentsCountParam;
    private final boolean heapIdleTrimParam;

    private static final Object RECLAIMED_SEGMENT_FLAG = new Object();

    // Collect heaps every N(default 10000) generic allocation calls.
    private static final int HEAP_GENERIC_COLLECT_COUNT = 10000;

    private final AtomicLong usedMemory = new AtomicLong();
    private final AtomicLong usedHugeMemory = new AtomicLong();
    private final AtomicLong localHeapsCount = new AtomicLong();
    private final AtomicLong heapAbandonCount = new AtomicLong();
    private final AtomicLong sharedHeapsCount = new AtomicLong();
    private final AtomicLong normalSegmentAllocCount = new AtomicLong();
    private final AtomicLong normalSegmentDeallocCount = new AtomicLong();
    private final AtomicLong normalSegmentCacheHitCount = new AtomicLong();
    private final AtomicLong normalSegmentCacheReturnCount = new AtomicLong();
    private final AtomicLong normalSegmentReclaimCount = new AtomicLong();
    private final AtomicLong hugeSegmentAllocCount = new AtomicLong();
    private final AtomicLong hugeSegmentDeallocCount = new AtomicLong();
    private final AtomicLong sharedHeapContentionFallbackCount = new AtomicLong();
    private final AtomicLong chunkAllocationOomCount = new AtomicLong();

    private final SharedHeapWrap[] sharedHeapWraps;
    // Gives out the shared heap a thread tries first, in turn, the first time the thread allocates from a shared heap
    // of this allocator: up to `sharedHeapWraps.length` threads then each have a heap of their own, whatever their ids.
    // Overflows to negative value is harmless, as only its low bits are used
    // (`& mask`, a power of two minus one), which go on in turn across the overflow.
    private final AtomicInteger nextSharedHeapIndex = new AtomicInteger();
    // Per allocator, not static: each allocator has its own shared heaps.
    private final ThreadLocal<Integer> sharedHeapIndex;

    private final AtomicBoolean sharedHeapsTrimTaskTriggered = new AtomicBoolean();

    // The number references the default value of `glibc.pthread.mutex_spin_count`, see:
    // https://sourceware.org/glibc/manual/latest/html_mono/libc.html
    private static final int MAX_SHARED_HEAP_LOCK_SPIN_COUNT = 100;

    // `Thread.threadId()` is documented to always return a positive value,
    // so -1L is safe to use as a sentinel for "no owner".
    private static final long NO_OWNER_THREAD_ID = -1L;

    private static final long SEGMENTS_DECAY_NANOS_INTERVAL = TimeUnit.SECONDS.toNanos(10);
    private static final long HEAP_TRIM_INTERVAL_MILLIS = TimeUnit.NANOSECONDS.toMillis(SEGMENTS_DECAY_NANOS_INTERVAL);
    // Collects at least this often when too few generic allocations trigger it by count.
    // Not above SEGMENTS_DECAY_NANOS_INTERVAL: the decay on the allocation path only runs right after a collect.
    private static final long HEAP_NORMAL_COLLECT_NANOS_INTERVAL = TimeUnit.SECONDS.toNanos(10);
    private static final long SEGMENT_ALLOC_COLLECT_NANOS_INTERVAL = TimeUnit.MILLISECONDS.toNanos(100);

    private final boolean chunkHasArray;
    private final boolean chunkHasMemoryAddress;

    // 63 * 64 = 4032: covers all 64 cache-line positions within a 4 KiB page.
    private static final int PAGE_MAX_START_OFFSET_CACHE_LINES = 63;
    // 8 lines (512 bytes).
    private static final int PAGE_MIN_START_OFFSET_CACHE_LINES = 8;
    // Only sacrifice a block for coloring when the page holds at least this many, capping the
    // memory cost at 1/16 = 6.25%.
    private static final int MIN_BLOCKS_TO_COLOR = 16;
    private static final int SIZE_2_KIB = 2 * KiB;

    private static final int FREE_LIST_CACHE_SIZE = 64;
    private static final int FAST_ALLOC_QUOTA = 64;

    // A page in the full queue is moved back only once at least 1/2^PAGE_UNFULL_MIN_FREE_SHIFT of its blocks
    // (and at least one) are free, so that it serves many allocations before it fills up again.
    private static final int PAGE_UNFULL_MIN_FREE_SHIFT = 2;

    private static final int HEAP_QUIET_TICKS_BEFORE_STOP = 3;

    private final ConcurrentLinkedDeque<Segment> reservedNormalSegmentDeque;
    private final AtomicInteger reservedNormalSegmentCount = new AtomicInteger();
    private final AtomicLong lastSegmentsDecayNano = new AtomicLong(System.nanoTime());
    // Segments the current pass may still free: half of the cache when the pass started, less those freed since.
    private final AtomicInteger decayBudget = new AtomicInteger();
    // One caller at a time: they would race on the tail.
    private final AtomicBoolean decaying = new AtomicBoolean();

    private static final ScheduledThreadPoolExecutor SHARED_HEAPS_TRIM_EXECUTOR =
            new ScheduledThreadPoolExecutor(1, r -> {
                Thread t = new Thread(r, "mi-shared-heaps-trim");
                t.setDaemon(true);
                t.setContextClassLoader(null);
                return t;
            });
    static {
        SHARED_HEAPS_TRIM_EXECUTOR.setKeepAliveTime(60, TimeUnit.SECONDS);
        SHARED_HEAPS_TRIM_EXECUTOR.allowCoreThreadTimeOut(true);
        SHARED_HEAPS_TRIM_EXECUTOR.setRemoveOnCancelPolicy(true);
    }

    /**
     * A tick collects the heap while its owner thread, an event loop, is idle, and gives the allocator's shared cache
     * of free segments a chance to decay (see {@link #decayReservedSegments}). The ticks go on while the heap still
     * changes: it allocated through the slow path since the last tick, or a collect freed some of its pages; they
     * stop after {@code HEAP_QUIET_TICKS_BEFORE_STOP} quiet ticks. The shared cache does not keep them going: it is
     * also decayed by allocations and by {@code mi-shared-heaps-trim}. Shared heaps have no ticks: that thread trims
     * them.
     * <p>
     * At most one tick is pending per heap: {@code tickPending} is a token, taken by a CAS before a tick is scheduled,
     * and returned when the ticks stop. A tick always runs on the owner thread, whoever scheduled it.
     * <pre>{@code
     * [owner thread]
     *   initialValue
     *   allocateGeneric
     *   freeBlockLocal (a page becomes empty)
     *   trimHeap (after returning the token, if the delayed list is not empty)
     *       -> ensureIdleTick (CAS takes the token)
     *           -> scheduleIdleTick
     *               -> executor.schedule(idleTickTask)
     *
     * [freeing thread]
     *   freeBlockDelayedMt (delayed list goes from empty to non-empty; idle trim on, not a shared heap)
     *       -> scheduleIdleTickFromDelayedFree (CAS takes the token)
     *           -> executor.schedule(idleTickTask)
     *
     * [owner thread, run by the executor after the interval]
     *   idleTickTask -> trimHeap
     *     |- not the heap of this thread -> return (the token is kept: the heap is gone)
     *     |- again == true               -> scheduleIdleTick (the token is still held)
     *     `- again == false              -> tickPending.set(false) (the token is returned)
     *                                        `- delayed list not empty -> ensureIdleTick (CAS again)
     * }</pre>
     * No tick is cancelled: a tick may run after its heap was abandoned, or on a new thread of a resumed event loop,
     * so {@code trimHeap} first checks that the heap is still the heap of the thread that runs it.
     */
    void trimHeap(LocalHeap heap) {
        // Skip a tick that is not for the heap of this thread. No tick is canceled, so a tick can run after its heap
        // was abandoned (`onRemoval`), or on the new thread of a resumed event loop, which has no heap or a new one.
        // The tick then leaves `tickPending` set: the abandoned heap gets no other tick, and the heap of this
        // thread, if any, is not touched. `getIfExists()` never creates a heap.
        // A freeing thread that read `trimExecutor` just before `onRemoval` cleared it may still schedule a tick,
        // which can resume a suspended event loop once; the tick then finds no heap, or a new one, and does nothing.
        if (THREAD_LOCAL_HEAP.getIfExists() != heap) {
            return;
        }
        boolean again;
        try {
            again = heap.idleTick();
        } catch (Throwable t) {
            again = false;
            logger.warn("Idle trim failed", t);
        }
        if (again && scheduleIdleTick(heap)) {
            return; // `tickPending` stays true.
        }
        heap.tickPending.set(false);
        // A thread that pushed a delayed free after the collect of this tick, but before the reset above, saw
        // `tickPending` set and did not wake us: check for it (both sides are volatile, so one of them sees the other).
        if (heap.threadDelayedFreeList.get() != null) {
            heap.ensureIdleTick();
        }
    }

    MiMallocByteBufAllocator(ChunkAllocator chunkAllocator, MiByteBufAllocator.Builder builder, AllocType allocType) {
        this.chunkAllocator = chunkAllocator;
        this.chunkHasArray = chunkAllocator.chunkHasArray();
        this.chunkHasMemoryAddress = chunkAllocator.chunkHasMemoryAddress();
        this.segmentSizeInBytesParam = builder.segmentSizeInBytes;
        long cacheBytes = allocType == AllocType.DIRECT
                ? builder.directSegmentCacheSizeInBytes : builder.heapSegmentCacheSizeInBytes;
        // Rounded down to whole segments: a cache smaller than one segment keeps none, so that it never holds more
        // than the size set (or the fraction of the memory that the default stands for).
        this.maxCacheSegmentsCountParam = (int) Math.min(Integer.MAX_VALUE, cacheBytes / segmentSizeInBytesParam);
        this.heapIdleTrimParam = builder.heapIdleTrim;
        this.sliceCountParam = segmentSizeInBytesParam / SEGMENT_SLICE_SIZE;
        // segmentSizeInBytesParam / 2
        this.largeBlockSizeMaxParam = segmentSizeInBytesParam >> 1;
        this.pageSearchStrategyParam = builder.pageSearchStrategy;
        int maxSharedHeapWrapsLengthParam = builder.maxSharedHeapWrapsLength;
        this.heapStrategyParam = builder.heapStrategy;
        this.abandonedSegmentDeque = new ConcurrentLinkedDeque<>();
        this.reservedNormalSegmentDeque = new ConcurrentLinkedDeque<>();
        this.THREAD_LOCAL_HEAP = new FastThreadLocal<LocalHeap>() {
            @Override
            protected LocalHeap initialValue() {
                // AUTO: with the idle trim on, only an event loop gets a thread-local heap,
                // as only it can run the idle trim ticks; other threads use the shared heaps,
                // which `mi-shared-heaps-trim` trims. With the idle trim off, nothing is trimmed while idle anyway,
                // so every thread that cleans up its FastThreadLocals gets one.
                // Decided once per thread.
                if ((heapIdleTrimParam && heapStrategyParam == AUTO && ThreadExecutorMap.currentExecutor() == null) ||
                        heapStrategyParam == SHARED) {
                    return null;
                }
                LocalHeap heap = new LocalHeap(MiMallocByteBufAllocator.this, null);
                localHeapsCount.incrementAndGet();
                heap.ensureIdleTick();
                return heap;
            }

            @Override
            protected void onRemoval(LocalHeap heap) {
                if (heap == null) {
                    return;
                }
                // No tick for a heap being abandoned: neither from this thread, nor woken by a freeing thread.
                heap.unSupportLocalThreadTrim = true;
                heap.trimExecutor = null;
                try {
                    heap.heapCollect(ABANDON);
                } finally {
                    localHeapsCount.decrementAndGet();
                }
            }
        };
        this.sharedHeapWraps = new SharedHeapWrap[builder.maxSharedHeapWrapsLength];
        this.sharedHeapIndex = ThreadLocal.withInitial(
                () -> nextSharedHeapIndex.getAndIncrement() & (sharedHeapWraps.length - 1));
        for (int i = 0; i < sharedHeapWraps.length; i++) {
            sharedHeapWraps[i] = new SharedHeapWrap();
        }
        // Init the first heap.
        sharedHeapWraps[0].heap = new LocalHeap(this, sharedHeapWraps[0]);
        sharedHeapsCount.incrementAndGet();
        if (logger.isDebugEnabled()) {
            logger.debug("allocType: " + allocType + ", effective segmentSizeInMiB: {}, instance: {}",
                    segmentSizeInBytesParam / MiB, this);
            logger.debug("allocType: " + allocType +
                    ", effective pageSearchStrategy: {}, instance: {}",
                    pageSearchStrategyParam.name().toLowerCase(Locale.ROOT), this);
            logger.debug("allocType: " + allocType +
                    ", effective maxSharedHeaps: {}, instance: {}",
                    maxSharedHeapWrapsLengthParam, this);
            logger.debug("allocType: " + allocType +
                    ", effective heapStrategy: {}, instance: {}",
                    heapStrategyParam.name().toLowerCase(Locale.ROOT), this);
            logger.debug("allocType: " + allocType + ", effective heapIdleTrim: {}, instance: {}",
                    heapIdleTrimParam, this);
            logger.debug("allocType: " + allocType + ", effective maxCacheSegmentsCount: {}, instance: {}",
                    maxCacheSegmentsCountParam, this);
        }
    }

    // Called on the owner thread, with `tickPending` set. Returns true if a tick is scheduled.
    private boolean scheduleIdleTick(LocalHeap heap) {
        assert heap.tickPending.get();
        if (heap.unSupportLocalThreadTrim) {
            return false;
        }
        EventExecutor executor = heap.trimExecutor;
        if (executor == null) {
            executor = ThreadExecutorMap.currentExecutor();
            if (executor == null || !executor.inEventLoop()) {
                heap.unSupportLocalThreadTrim = true;
                return false;
            }
            heap.trimExecutor = executor; // Published for `scheduleIdleTickFromDelayedFree`.
        }
        try {
            executor.schedule(heap.idleTickTask, HEAP_TRIM_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
            return true;
        } catch (RuntimeException e) {
            // The executor does not take scheduled tasks (shutting down, or not supported):
            // no idle trim for this heap, which is then trimmed only by its own allocations,
            // as without this task.
            heap.unSupportLocalThreadTrim = true;
            heap.trimExecutor = null;
            if (logger.isDebugEnabled()) {
                logger.debug("Could not schedule the idle trim on {}", executor, e);
            }
            return false;
        }
    }

    @SuppressWarnings("FinalizeDeclaration")
    @Override
    protected void finalize() throws Throwable {
        try {
            abandonAllSharedSegments();
            freeAllAbandonedSegments();
            freeAllReservedSegments();
        } finally {
            super.finalize();
        }
    }

    private abstract static class SharedHeapWrapLhsPadding {
        // Borrowed from JCTools.
        byte b000,b001,b002,b003,b004,b005,b006,b007;//  8b
        byte b010,b011,b012,b013,b014,b015,b016,b017;// 16b
        byte b020,b021,b022,b023,b024,b025,b026,b027;// 24b
        byte b030,b031,b032,b033,b034,b035,b036,b037;// 32b
        byte b040,b041,b042,b043,b044,b045,b046,b047;// 40b
        byte b050,b051,b052,b053,b054,b055,b056,b057;// 48b
        byte b060,b061,b062,b063,b064,b065,b066,b067;// 56b
        byte b070,b071,b072,b073,b074,b075,b076,b077;// 64b
        byte b100,b101,b102,b103,b104,b105,b106,b107;// 72b
        byte b110,b111,b112,b113,b114,b115,b116,b117;// 80b
        byte b120,b121,b122,b123,b124,b125,b126,b127;// 88b
        byte b130,b131,b132,b133,b134,b135,b136,b137;// 96b
        byte b140,b141,b142,b143,b144,b145,b146,b147;//104b
        byte b150,b151,b152,b153,b154,b155,b156,b157;//112b
        byte b160,b161,b162,b163,b164,b165,b166,b167;//120b
//        byte b170,b171,b172,b173,b174,b175,b176,b177;//128b
    }

    private abstract static class SharedHeapWrapValue extends SharedHeapWrapLhsPadding {
        // The lock of the shared heap: `LOCK_FREE`, `LOCK_HELD` or `LOCK_HANDED_OFF`, see `SharedHeapWrap`. It is a
        // field here, between the paddings of the wrap, rather than a lock object of its own:
        // it is written at every allocation and free on the heap,
        // and a separate lock object (it was a StampedLock) is placed anywhere by the GC, for example right after the
        // allocator, which every thread reads at every allocation; all the threads were then
        // slowed by the cache line moving between the cores.
        volatile int lockState;
        // How many threads wait in `lock()`. Read by every `unlock()`: it shares the cache line of `lockState`,
        // which the unlocking thread holds anyway, and is only written when the lock is contended.
        volatile int waiterCount;
        // When `unlock()` last handed the lock off: written just before `lockState` is set to `LOCK_HANDED_OFF`,
        // and only read by a waiter that saw it, so it is never read before its first write.
        volatile long handoffNanos;
        // A waiter that was handed the lock but did not take it within `LOCK_HANDOFF_TIMEOUT_NANOS`, so that another
        // waiter took it: `unlockSlow()` does not hand it the lock again until it took the lock (its thread may not
        // get to run), or null. Plain: only lock holders read and write it.
        LockWaiter missedHandoff;
        LocalHeap heap;
        // The threads waiting in `lock()`, oldest first, and at its head possibly some that took the lock since, which
        // `unlockSlow()` drops. The reference is final and never written again, so it does not move a cache line; the
        // queue itself is only touched when the lock is contended.
        final ConcurrentLinkedQueue<LockWaiter> waiters = new ConcurrentLinkedQueue<>();
    }

    private static final class LockWaiter {
        // The waiting thread, or null once it took the lock, `unlockSlow()` then drops this waiter from the head of
        // `waiters`. Cleared rather than the waiter removed from the queue, which would walk the queue while the lock
        // is held, and so that a waiter left queued after contention does not keep its thread reachable.
        Thread thread = Thread.currentThread();
        final long sinceNanos = System.nanoTime();
    }

    private static final class SharedHeapWrap extends SharedHeapWrapValue {
        private static final AtomicIntegerFieldUpdater<SharedHeapWrapValue> LOCK_STATE_UPDATER =
                AtomicIntegerFieldUpdater.newUpdater(SharedHeapWrapValue.class, "lockState");
        private static final AtomicIntegerFieldUpdater<SharedHeapWrapValue> WAITER_COUNT_UPDATER =
                AtomicIntegerFieldUpdater.newUpdater(SharedHeapWrapValue.class, "waiterCount");
        // How many times `lock()` retries before it parks: the lock is only held for one allocation or free.
        private static final int LOCK_SPINS = 100;
        // How long the first waiter may wait before `unlock()` hands the lock to it rather than releasing it.
        private static final long LOCK_HANDOFF_NANOS = TimeUnit.MILLISECONDS.toNanos(1);
        // How long a handed-off lock waits for the first waiter before any waiter may take it; that first waiter is
        // then not handed the lock again until it took it (see `missedHandoff`). Well above the time a woken thread
        // takes to run when there are more runnable threads than CPUs, so that it does not undo normal hand-offs.
        private static final long LOCK_HANDOFF_TIMEOUT_NANOS = TimeUnit.MILLISECONDS.toNanos(50);
        // How long a waiter parks before it looks at the lock again. `unlock()` wakes the first waiter, but an
        // `unlock()` that read `waiterCount` just before a thread started to wait does not: that thread then takes
        // the lock after at most this long. Rare, as the window is a few instructions wide.
        private static final long LOCK_PARK_NANOS = TimeUnit.MILLISECONDS.toNanos(10);

        // Nobody holds the lock: any thread may take it.
        private static final int LOCK_FREE = 0;
        // A thread holds the lock.
        private static final int LOCK_HELD = 1;
        // Free, but handed off to the first waiter: only it may take the lock, or any waiter once
        // `LOCK_HANDOFF_TIMEOUT_NANOS` has passed since the hand-off.
        private static final int LOCK_HANDED_OFF = 2;

        // Borrowed from JCTools.
        byte b000,b001,b002,b003,b004,b005,b006,b007;//  8b
        byte b010,b011,b012,b013,b014,b015,b016,b017;// 16b
        byte b020,b021,b022,b023,b024,b025,b026,b027;// 24b
        byte b030,b031,b032,b033,b034,b035,b036,b037;// 32b
        byte b040,b041,b042,b043,b044,b045,b046,b047;// 40b
        byte b050,b051,b052,b053,b054,b055,b056,b057;// 48b
        byte b060,b061,b062,b063,b064,b065,b066,b067;// 56b
        byte b070,b071,b072,b073,b074,b075,b076,b077;// 64b
        byte b100,b101,b102,b103,b104,b105,b106,b107;// 72b
        byte b110,b111,b112,b113,b114,b115,b116,b117;// 80b
        byte b120,b121,b122,b123,b124,b125,b126,b127;// 88b
        byte b130,b131,b132,b133,b134,b135,b136,b137;// 96b
        byte b140,b141,b142,b143,b144,b145,b146,b147;//104b
        byte b150,b151,b152,b153,b154,b155,b156,b157;//112b
        byte b160,b161,b162,b163,b164,b165,b166,b167;//120b
        byte b170,b171,b172,b173,b174,b175,b176,b177;//128b

        // Acquires the lock if it is free, without waiting.
        boolean tryLock() {
            return lockState == LOCK_FREE && LOCK_STATE_UPDATER.compareAndSet(this, LOCK_FREE, LOCK_HELD);
        }

        // Acquires the lock: spins a little, as the lock is only held for one allocation or free, then parks until
        // `unlock()` wakes it (or `LOCK_PARK_NANOS` passes).
        // Parking gives the CPU to the holder, which matters when there are more runnable
        // threads than CPUs: `Thread.yield()` does not, and could cost a whole scheduler round per attempt.
        void lock() {
            for (int i = 0; i < LOCK_SPINS; i++) {
                if (tryLock()) {
                    return;
                }
            }
            lockSlow();
        }

        private void lockSlow() {
            boolean interrupted = false;
            final LockWaiter waiter = new LockWaiter();
            // Queued before it is counted: an `unlock()` that sees the count finds this waiter in `waiters`.
            waiters.offer(waiter);
            // An atomic increment,
            // so that the state is read below only after it:
            // an `unlock()` that reads the count after this wakes the first waiter;
            // an `unlock()` that read it just before may release the lock without waking anyone,
            // and this thread then sees the release at its next look, after `LOCK_PARK_NANOS` at most.
            WAITER_COUNT_UPDATER.incrementAndGet(this);
            try {
                for (;;) {
                    int state = lockState;
                    if (state == LOCK_FREE) {
                        if (LOCK_STATE_UPDATER.compareAndSet(this, LOCK_FREE, LOCK_HELD)) {
                            return;
                        }
                        continue;
                    }
                    // Handed off: only the first waiter may take it, unless it has not done so for
                    // `LOCK_HANDOFF_TIMEOUT_NANOS`
                    // (its thread may not get to run, for example a pinned virtual thread).
                    if (state == LOCK_HANDED_OFF) {
                        final boolean isFirst = waiters.peek() == waiter;
                        if ((isFirst || System.nanoTime() - handoffNanos > LOCK_HANDOFF_TIMEOUT_NANOS)
                                && LOCK_STATE_UPDATER.compareAndSet(this, LOCK_HANDED_OFF, LOCK_HELD)) {
                            if (!isFirst) {
                                // The first waiter did not take the lock handed to it: do not hand it the lock
                                // again until it took it, or every hand-off to it would hold the lock up for
                                // `LOCK_HANDOFF_TIMEOUT_NANOS`. It is still first: only a holder drops waiters,
                                // and it cannot have taken the lock.
                                missedHandoff = waiters.peek();
                            }
                            return;
                        }
                    }
                    // The lock is held, or handed off to another waiter:
                    // wait until `unlock()` wakes this thread, or until `LOCK_PARK_NANOS` passes.
                    LockSupport.parkNanos(this, LOCK_PARK_NANOS);
                    // `parkNanos` returns at once while the interrupt flag is set:
                    // clear it here, and restore it in `finally`.
                    if (Thread.interrupted()) {
                        interrupted = true;
                    }
                }
            } finally {
                WAITER_COUNT_UPDATER.decrementAndGet(this);
                Thread thread = waiter.thread;
                assert thread != null;
                waiter.thread = null;
                if (interrupted) {
                    thread.interrupt();
                }
            }
        }

        void unlock() {
            if (waiterCount == 0) {
                // Uncontended: a release store, the writes made under the lock are visible to the next thread that
                // acquires it. A thread that starts to wait right now, after the count was read, is not woken, and
                // looks at the lock again after `LOCK_PARK_NANOS`.
                LOCK_STATE_UPDATER.lazySet(this, LOCK_FREE);
                return;
            }
            unlockSlow();
        }

        private void unlockSlow() {
            LockWaiter first;
            while ((first = waiters.peek()) != null && first.thread == null) {
                waiters.poll();
            }
            LockWaiter missed = missedHandoff;
            if (missed != null && missed.thread == null) {
                // It took the lock since: it may be handed the lock again.
                missedHandoff = missed = null;
            }
            long now;
            if (first != null && first != missed
                    && (now = System.nanoTime()) - first.sinceNanos > LOCK_HANDOFF_NANOS) {
                // The first waiter has waited too long:
                // hand the lock to it, so that spinning threads cannot keep taking it first (eventual fairness).
                // `handoffNanos` is written before `lockState`: a waiter that sees `LOCK_HANDED_OFF` also sees it.
                handoffNanos = now;
                lockState = LOCK_HANDED_OFF;
                LockSupport.unpark(first.thread);
                return;
            }
            // Release it and wake the first waiter; a spinning thread may still take it first. Also when the first
            // waiter missed a hand-off: then any waiter may take the lock, while that one's thread does not run.
            lockState = LOCK_FREE;
            if (first != null) {
                LockSupport.unpark(first.thread);
            }
        }
    }

    private void freeAllAbandonedSegments() {
        Segment segment;
        while ((segment = this.abandonedSegmentDeque.poll()) != null) {
            this.abandonedSegmentCount.decrementAndGet();
            segment.deallocate();
        }
    }

    private int freeAllReservedSegments() {
        Segment segment;
        int freedCount = 0;
        while ((segment = this.reservedNormalSegmentDeque.pollLast()) != null) {
            this.reservedNormalSegmentCount.decrementAndGet();
            freedCount++;
            segment.deallocate();
        }
        return freedCount;
    }

    // Frees cached segments, the oldest first, until at least `bytes` were freed or the cache is empty.
    // Returns whether any was freed: then the caller tries again, as the memory freed with the memory left
    // may be enough.
    private boolean tryFreeReservedSegments(int bytes) {
        Segment segment;
        long freedBytes = 0;
        while (freedBytes < bytes && (segment = this.reservedNormalSegmentDeque.pollLast()) != null) {
            this.reservedNormalSegmentCount.decrementAndGet();
            freedBytes += segment.segmentSize;
            segment.deallocate();
        }
        return freedBytes > 0;
    }

    private void abandonAllSharedSegments() {
        LocalHeap heap;
        for (SharedHeapWrap sharedHeapWrap : this.sharedHeapWraps) {
            sharedHeapWrap.lock();
            try {
                heap = sharedHeapWrap.heap;
                if (heap != null) {
                    heap.heapCollect(ABANDON);
                }
            } finally {
                sharedHeapWrap.unlock();
            }
        }
    }

    static final class SegmentTld {
        private final SpanQueue[] spanQueues = new SpanQueue[] {
            new SpanQueue(1, 0), // placeholder, not used.
            new SpanQueue(1, 1), new SpanQueue(2, 2),
            new SpanQueue(3, 3), new SpanQueue(4, 4),
            new SpanQueue(5, 5), new SpanQueue(6, 6),
            new SpanQueue(7, 7), new SpanQueue(10, 8),
            new SpanQueue(12, 9), new SpanQueue(14, 10),
            new SpanQueue(16, 11), new SpanQueue(20, 12),
            new SpanQueue(24, 13), new SpanQueue(28, 14),
            new SpanQueue(32, 15), new SpanQueue(40, 16),
            new SpanQueue(48, 17), new SpanQueue(56, 18),
            new SpanQueue(64, 19), new SpanQueue(80, 20),
            new SpanQueue(96, 21), new SpanQueue(112, 22),
            new SpanQueue(128, 23), new SpanQueue(160, 24),
            new SpanQueue(192, 25), new SpanQueue(224, 26),
            new SpanQueue(256, 27), new SpanQueue(320, 28),
            new SpanQueue(384, 29), new SpanQueue(448, 30),
            new SpanQueue(512, SPAN_QUEUE_MAX_INDEX)
        };
    }

    enum CollectType {
        NORMAL,
        FORCE,
        ABANDON
    }

    private static final class ArrayDequeBounded<E> {
        private final int capacity;
        private final ArrayDeque<E> arrayDeque;

        public ArrayDequeBounded(int capacity) {
            // A capacity of 0 keeps nothing: offerFirst() always fails, and the polls return null.
            assert capacity >= 0;
            this.capacity = capacity;
            this.arrayDeque = new ArrayDeque<>(capacity);
        }

        public boolean offerFirst(E e) {
            if (this.arrayDeque.size() >= this.capacity) {
                return false;
            }
            return this.arrayDeque.offerFirst(e);
        }

        public E pollFirst() {
            return this.arrayDeque.pollFirst();
        }

        public E pollLast() {
            return this.arrayDeque.pollLast();
        }

        public int size() {
            return this.arrayDeque.size();
        }

        public void clear() {
            this.arrayDeque.clear();
        }

        public boolean isEmpty() {
            return this.arrayDeque.isEmpty();
        }
    }

    // The paddings before the fields of `LocalHeap` (`LocalHeapPadBefore`) and after them (in `LocalHeap` itself) keep
    // other objects off their cache lines. The heap is allocated wherever its creating thread allocates at the time,
    // and the GC may move other objects next to it. An object written often by another thread (it was the tail of a
    // buffer array of the benchmark) then shares a cache line with the fields that every allocation and free on the
    // heap reads, and a shared heap is used by several threads. The fields of a superclass are laid out before those
    // of its subclasses, so the paddings are in classes of their own rather than among the fields.
    private abstract static class LocalHeapPadBefore {
        byte b000,b001,b002,b003,b004,b005,b006,b007;//  8b
        byte b010,b011,b012,b013,b014,b015,b016,b017;// 16b
        byte b020,b021,b022,b023,b024,b025,b026,b027;// 24b
        byte b030,b031,b032,b033,b034,b035,b036,b037;// 32b
        byte b040,b041,b042,b043,b044,b045,b046,b047;// 40b
        byte b050,b051,b052,b053,b054,b055,b056,b057;// 48b
        byte b060,b061,b062,b063,b064,b065,b066,b067;// 56b
        byte b070,b071,b072,b073,b074,b075,b076,b077;// 64b
        byte b100,b101,b102,b103,b104,b105,b106,b107;// 72b
        byte b110,b111,b112,b113,b114,b115,b116,b117;// 80b
        byte b120,b121,b122,b123,b124,b125,b126,b127;// 88b
        byte b130,b131,b132,b133,b134,b135,b136,b137;// 96b
        byte b140,b141,b142,b143,b144,b145,b146,b147;//104b
        byte b150,b151,b152,b153,b154,b155,b156,b157;//112b
        byte b160,b161,b162,b163,b164,b165,b166,b167;//120b
//        byte b170,b171,b172,b173,b174,b175,b176,b177;//128b
    }

    abstract static class LocalHeapFields extends LocalHeapPadBefore {
        final SegmentTld segmentTld;
        int pageCount; // total number of pages in the `pages` queues.
        int genericCount; // how often is `allocateGeneric` called
        int genericCollectCount; // how often is `allocateGeneric` called without collecting.
        int genericCalls;        // every call of allocateGeneric; wraps around, only compared for equality
        int lastTickGenericCalls;
        boolean unSupportLocalThreadTrim; // Owner thread only.
        int quietTicks;
        // The executor of the owner thread once a tick was scheduled, read by the freeing threads to wake the ticks;
        // null if there is no idle trim (not yet, not supported, or the heap is abandoned).
        volatile EventExecutor trimExecutor;
        // True while a tick is scheduled, queued or running, whoever scheduled it: at most one tick at a time.
        final AtomicBoolean tickPending = new AtomicBoolean();
        final Runnable idleTickTask;
        final Page[] pagesFreeDirect;
        // 8 bytes to 2 MiB.
        final PageQueue[] pageQueues;
        final MiMallocByteBufAllocator allocator;
        final AtomicReference<DelayedBlock> threadDelayedFreeList;

        // The wrap that holds this heap and its lock, or null if this is a thread-local heap.
        final SharedHeapWrap sharedHeapWrap;
        final ArrayDequeBounded<MiByteBuf> miBufLocalDeque;
        final Queue<MiByteBuf> miBufCrossThreadsQueue;
        final Queue<DelayedBlock> delayedBlockDeque;
        // Written by `newChunk(size, true)` and read by its caller within the same heap critical section.
        OutOfMemoryError lastOutOfMemoryError;
        final ArrayDequeBounded<int[]> cachePool;
        long lastHeapNormalCollectNano = System.nanoTime();
        // Set when the heap is abandoned while the idle trim is off: its empty segments are then freed rather than
        // cached, as nothing would decay the cache if no allocation followed (with the idle trim on,
        // `mi-shared-heaps-trim` does, and the segments stay for reuse, for example by a resumed event loop).
        boolean freeSegmentsOnAbandon;
        // A local free emptied a page since the last collect: the page waits in its queue (see `freeBlockLocal`).
        // Written in the heap critical section, like the page queues.
        boolean hasEmptyPages;

        LocalHeapFields(MiMallocByteBufAllocator allocator, SharedHeapWrap sharedHeapWrap) {
            this.segmentTld = new SegmentTld();
            this.pagesFreeDirect = new Page[PAGES_FREE_DIRECT_ARRAY_SIZE + 1];
            Arrays.fill(pagesFreeDirect, EMPTY_PAGE);
            this.allocator = allocator;
            this.threadDelayedFreeList = new AtomicReference<>();
            this.sharedHeapWrap = sharedHeapWrap;
            this.unSupportLocalThreadTrim = !allocator.heapIdleTrimParam || sharedHeapWrap != null;
            this.idleTickTask = () -> allocator.trimHeap((LocalHeap) this);
            this.miBufLocalDeque = new ArrayDequeBounded<>(1024);
            this.miBufCrossThreadsQueue = PlatformDependent.newFixedMpscQueue(1024);
            this.delayedBlockDeque = PlatformDependent.newFixedMpmcQueue(1024);
            this.cachePool = new ArrayDequeBounded<>(1024);
            this.pageQueues = new PageQueue[] {
                    new PageQueue(1, 0), // placeholder, not used.
                    new PageQueue(1, 1), new PageQueue(2, 2),
                    new PageQueue(3, 3), new PageQueue(4, 4),
                    new PageQueue(5, 5), new PageQueue(6, 6),
                    new PageQueue(7, 7), new PageQueue(8, 8),
                    new PageQueue(10, 9), new PageQueue(12, 10),
                    new PageQueue(14, 11), new PageQueue(16, 12),
                    new PageQueue(20, 13), new PageQueue(24, 14),
                    new PageQueue(28, 15), new PageQueue(32, 16),
                    new PageQueue(40, 17), new PageQueue(48, 18),
                    new PageQueue(56, 19), new PageQueue(64, 20),
                    new PageQueue(80, 21), new PageQueue(96, 22),
                    new PageQueue(112, 23), new PageQueue(128, 24),
                    new PageQueue(160, 25), new PageQueue(192, 26),
                    new PageQueue(224, 27), new PageQueue(256, 28),
                    new PageQueue(320, 29), new PageQueue(384, 30),
                    new PageQueue(448, 31), new PageQueue(512, 32),
                    new PageQueue(640, 33), new PageQueue(768, 34),
                    new PageQueue(896, 35), new PageQueue(1024, 36),
                    new PageQueue(1280, 37), new PageQueue(1536, 38),
                    new PageQueue(1792, 39), new PageQueue(2048, 40),
                    new PageQueue(2560, 41), new PageQueue(3072, 42),
                    new PageQueue(3584, 43), new PageQueue(4096, 44),
                    new PageQueue(5120, 45), new PageQueue(6144, 46),
                    new PageQueue(7168, 47), new PageQueue(8192, 48), // 64 KiB
                    new PageQueue(10240, 49), new PageQueue(12288, 50),
                    new PageQueue(14336, 51), new PageQueue(16384, 52), // 128 KiB
                    // Large queue
                    new PageQueue(MEDIUM_BLOCK_WORD_SIZE_MAX + 1, PAGE_QUEUE_BIN_LARGE_INDEX),
                    // Full queue
                    new PageQueue(MEDIUM_BLOCK_WORD_SIZE_MAX + 2, PAGE_QUEUE_BIN_FULL_INDEX)
            };
        }
    }

    static final class LocalHeap extends LocalHeapFields {
        byte b000,b001,b002,b003,b004,b005,b006,b007;//  8b
        byte b010,b011,b012,b013,b014,b015,b016,b017;// 16b
        byte b020,b021,b022,b023,b024,b025,b026,b027;// 24b
        byte b030,b031,b032,b033,b034,b035,b036,b037;// 32b
        byte b040,b041,b042,b043,b044,b045,b046,b047;// 40b
        byte b050,b051,b052,b053,b054,b055,b056,b057;// 48b
        byte b060,b061,b062,b063,b064,b065,b066,b067;// 56b
        byte b070,b071,b072,b073,b074,b075,b076,b077;// 64b
        byte b100,b101,b102,b103,b104,b105,b106,b107;// 72b
        byte b110,b111,b112,b113,b114,b115,b116,b117;// 80b
        byte b120,b121,b122,b123,b124,b125,b126,b127;// 88b
        byte b130,b131,b132,b133,b134,b135,b136,b137;// 96b
        byte b140,b141,b142,b143,b144,b145,b146,b147;//104b
        byte b150,b151,b152,b153,b154,b155,b156,b157;//112b
        byte b160,b161,b162,b163,b164,b165,b166,b167;//120b
        byte b170,b171,b172,b173,b174,b175,b176,b177;//128b

        private static final byte VISIT_TYPE_PAGE_MARK = 0;
        private static final byte VISIT_TYPE_PAGE_COLLECT = 1;
        private static final int MI_BUF_REFILL_BATCH = 32;

        LocalHeap(MiMallocByteBufAllocator allocator, SharedHeapWrap sharedHeapWrap) {
            super(allocator, sharedHeapWrap);
        }

        private void heapPageCollect(PageQueue pq, Page page, CollectType collectType) {
            boolean isForce = isForceCollect(collectType);
            page.pageFreeCollect(isForce);
            if (page.usedBlocks == 0) {
                // No more used blocks, free the page.
                // Local frees leave empty pages in their queue, so this is where they are freed.
                pageFree(page, pq);
            } else if (collectType == ABANDON) {
                // There are still used blocks, but the thread is done, abandon the page.
                page.pageAbandon(pq, this);
            }
        }

        private boolean isForceCollect(CollectType collectType) {
            return collectType == FORCE || collectType == ABANDON;
        }

        private void heapCollect(CollectType collectType) {
            boolean isAbandon = collectType == ABANDON;
            // If during abandoning, mark all pages to no longer add to the delayed-free list
            if (isAbandon) {
                allocator.heapAbandonCount.incrementAndGet();
                if (!allocator.heapIdleTrimParam) {
                    this.freeSegmentsOnAbandon = true;
                }
                heapVisitPages(collectType, VISIT_TYPE_PAGE_MARK);
            }
            // Free all current thread's delayed blocks.
            // If during abandoning, after this, there are no more thread-delayed references into the pages.
            heapDelayedFreeAll();
            // Collect all pages owned by this thread (a collect, whatever the collect type: the page mark above is
            // a visit of its own): this frees every empty page, also those the delayed frees above just emptied,
            // so none is left for `heapFreeEmptyPages`.
            this.hasEmptyPages = false;
            heapVisitPages(collectType, VISIT_TYPE_PAGE_COLLECT);
            // Collect abandoned segments.
            boolean isCollectAllAbandoned = collectType == FORCE;
            abandonedCollect(isCollectAllAbandoned);
            if (isAbandon) {
                this.miBufLocalDeque.clear();
                this.miBufCrossThreadsQueue.clear();
                this.delayedBlockDeque.clear();
            }
        }

        private void heapCollectNormal(long heapNormalCollectNano) {
            heapCollect(NORMAL);
            lastHeapNormalCollectNano = heapNormalCollectNano;
        }

        // Only called by the owner thread: start the ticks if none is pending.
        void ensureIdleTick() {
            if (!unSupportLocalThreadTrim && !tickPending.get()
                    && tickPending.compareAndSet(false, true)
                    && !allocator.scheduleIdleTick(this)) {
                tickPending.set(false);
            }
        }

        // Freeing thread: called once the first block of a batch was pushed on `threadDelayedFreeList`. If the
        // ticks of the owner have stopped, schedule one, as the owner may never allocate or free again by itself.
        void scheduleIdleTickFromDelayedFree() {
            EventExecutor executor = trimExecutor;
            if (executor == null || tickPending.get()
                    || !tickPending.compareAndSet(false, true)) {
                return;
            }
            try {
                // Not cancellable by the owner: `trimHeap` checks that the heap is still alive when it runs.
                executor.schedule(idleTickTask, HEAP_TRIM_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
            } catch (RuntimeException e) {
                tickPending.set(false); // The executor is shutting down: the heap is abandoned soon.
            }
        }

        boolean idleTick() {
            if (genericCalls != lastTickGenericCalls) {
                lastTickGenericCalls = genericCalls;
                quietTicks = 0;
                return true;
            }
            int pagesBeforeCollect = pageCount;
            long now = System.nanoTime();
            heapCollectNormal(now);
            allocator.decayReservedSegments(now, 8);
            if (pageCount != pagesBeforeCollect) {
                quietTicks = 0;
                return true;
            }
            // Saturates at HEAP_QUIET_TICKS_BEFORE_STOP: it is not reset when the ticks stop,
            // so a restarted chain that finds nothing to free stops at once.
            if (quietTicks < HEAP_QUIET_TICKS_BEFORE_STOP) {
                quietTicks++;
            }
            // Stop if quietTicks >= HEAP_QUIET_TICKS_BEFORE_STOP, let the event loop have a chance to suspend.
            return quietTicks < HEAP_QUIET_TICKS_BEFORE_STOP;
        }

        // Collect abandoned segments
        private void abandonedCollect(boolean isCollectAll) {
            Segment segment;
            long abandonedSegmentCount = allocator.abandonedSegmentCount.get();
            long maxTries = isCollectAll ? abandonedSegmentCount :
                    Math.min(1024, abandonedSegmentCount); // Limit latency
            while (maxTries-- > 0 && (segment = allocator.abandonedSegmentDeque.poll()) != null) {
                allocator.abandonedSegmentCount.decrementAndGet();
                segmentCheckFree(segment, 0, 0); // try to free up pages (due to concurrent frees)
                if (segment.usedPages == 0) {
                    // Free the segment (by forced reclaim) to make it available to other threads.
                    segmentReclaim(segment, 0, false);
                } else {
                    // Otherwise, push on the visited list.
                    segmentMarkAbandoned(segment);
                }
            }
        }

        private void heapDelayedFreeAll() {
            while (!heapDelayedFreePartial()) {
                Thread.yield();
            }
        }

        // Returns true if all delayed frees were processed
        private boolean heapDelayedFreePartial() {
            // Take over the list (note: no atomic exchange since it is often NULL)
            DelayedBlock delayedBlock = this.threadDelayedFreeList.get();
            while (delayedBlock != null && !this.threadDelayedFreeList.compareAndSet(delayedBlock, null)) {
                delayedBlock = this.threadDelayedFreeList.get();
            }
            boolean allFreed = true;
            // And free them all.
            while (delayedBlock != null) {
                DelayedBlock next = delayedBlock.nextDelayedBlock;
                // Use internal free instead of regular one to keep stats correct.
                if (!freeDelayedBlock(delayedBlock.page, delayedBlock.block)) {
                    // We might already start delayed freeing while another thread has not yet
                    // reset the delayed_freeing flag, in that case,
                    // delay it further by reinserting the current block into the delayed free list.
                    allFreed = false;
                    DelayedBlock current;
                    do {
                        current = this.threadDelayedFreeList.get();
                        delayedBlock.nextDelayedBlock = current;
                    } while (!this.threadDelayedFreeList.compareAndSet(current, delayedBlock));
                } else {
                    delayedBlock.page = null;
                    delayedBlock.block = -1;
                    delayedBlock.nextDelayedBlock = null;
                    this.delayedBlockDeque.offer(delayedBlock);
                }
                delayedBlock = next;
            }
            return allFreed;
        }

        /**
         * @return true if successful.
         */
        private boolean freeDelayedBlock(Page page, int block) {
            // Clear the no-delayed flag so delayed freeing is used again for this page.
            // This must be done before collecting the free lists on this page -- otherwise
            // some blocks may end up in the page `thread_free` list with no blocks in the
            // heap `thread_delayed_free` list which may cause the page to be never freed!
            // (it would only be freed if we happen to scan it in `pageQueueFindFreeEx`)
            if (!pageTryUseDelayedFree(page, USE_DELAYED_FREE, false)) {
                return false;
            }
            // Collect all other non-local frees (move from `thread_free` to `free`) to ensure up-to-date `used` count.
            page.pageFreeCollect(false);
            // Free the block (`usedBlocks` is updated),
            // which moves the page back from the full queue once enough of it is free.
            page.freeBlockLocal(block, true /* check for a full page */, this);
            return true;
        }

        // Visit all pages in a heap.
        private void heapVisitPages(CollectType collectType, byte visitType) {
            if (this.pageCount == 0) {
                return;
            }
            boolean isMarkPage = visitType == VISIT_TYPE_PAGE_MARK;
            // The full page queue is only visited for the page mark or abandoning: an empty page never stays there,
            // as both local frees and delayed frees (from other threads, processed by `heapCollect()` before this)
            // go through `freeBlockLocal`, which frees an empty large page and moves any other empty page back
            // to its regular queue.
            int maxBinIndex = isMarkPage || collectType == ABANDON ?
                    PAGE_QUEUE_BIN_FULL_INDEX : PAGE_QUEUE_BIN_FULL_INDEX - 1;
            for (int i = 0; i <= maxBinIndex; i++) {
                PageQueue pq = this.pageQueues[i];
                Page page = pq.firstPage;
                while (page != null) {
                    Page next = page.nextPage; // Save next in case the page gets removed from the queue.
                    if (isMarkPage) {
                        pageUseDelayedFree(page, NEVER_DELAYED_FREE, false);
                    } else {
                        heapPageCollect(pq, page, collectType);
                    }
                    page = next;
                }
            }
        }

        // Allocate a page.
        private Page findPage(int size) {
            // Large or Huge allocation.
            if (size > MEDIUM_BLOCK_SIZE_MAX) {
                return largeOrHugePageAlloc(size);
            } else {
                // Otherwise, find a page with free blocks in our size segregated queues.
                return findFreePage(size);
            }
        }

        private Page createHugePage(int size) {
            // Allocate the segment.
            AbstractByteBuf buf = allocator.newChunk(size, false, this);
            allocator.usedHugeMemory.addAndGet(size);
            allocator.hugeSegmentAllocCount.incrementAndGet();
            assert buf != null;
            // huge segment only needs 1 slice.
            Segment segment = new Segment(allocator, size, 1, SEGMENT_HUGE, buf, this);
            // Allocate a huge page which spans the entire segment.
            Page page = segmentHugeSpanAllocate(segment, size);
            // A fresh page was found, initialize it.
            page.reservedBlocks = 1;
            page.freeList = page.blockBase();
            ((MiByteBufAdapter) buf)._setInt(page.freeList, -1);
            page.capacityBlocks = 1;
            return page;
        }

        // Large and huge page allocation.
        // Huge pages contain just one block, and the segment contains just that page (as `SEGMENT_HUGE`).
        private Page largeOrHugePageAlloc(int size) {
            int blockSize = getGoodOsAllocSize(size);
            boolean isHuge = blockSize > allocator.largeBlockSizeMaxParam;
            PageQueue pq = isHuge ? null : pageQueue(blockSize);
            return pageFreshAlloc(pq, blockSize);
        }

        private PageQueue pageQueue(int size) {
            return this.pageQueues[pageQueueIndex(size)];
        }

        private Page findFreePage(int size) {
            PageQueue pq = pageQueue(size);
            if (pq.firstPage != null) {
                pq.firstPage.pageFreeCollect(false);
                if (pq.firstPage.immediateAvailable()) {
                    return pq.firstPage; // fast path
                }
            }
            return pageQueueFindFreeEx(pq, true);
        }

        private Page pageQueueSearch(PageQueue pq) {
            int candidateCount = 0;
            int fullPageMoveCount = 0;
            Page pageCandidate = null;
            Page page = pq.firstPage;
            PageSearchStrategy pageSearchStrategy = allocator.pageSearchStrategyParam;
            // Search through the pages in "next fit" order.
            while (page != null) {
                Page next = page.nextPage;
                candidateCount++;
                page.pageFreeCollect(false);
                if (pageSearchStrategy == BEST) {
                    // Search up to N pages for the best candidate
                    boolean immediateAvailable = page.immediateAvailable();
                    boolean isPageExpandable = page.isPageExpandable();
                    // If the page is completely full, move it to the `pages_full` queue,
                    // so we don't visit long-lived pages too often.
                    if (!immediateAvailable && !isPageExpandable) {
                        pageToFull(page, pq);
                        // Limit the full-page movements.
                        if (++fullPageMoveCount >= MAX_FULL_PAGE_MOVE) {
                            page = null;
                            break;
                        }
                    } else {
                        // The page has free space, make it a candidate.
                        // We prefer non-expandable pages with high usage as candidates
                        // (to increase the chance of freeing up pages).
                        if (pageCandidate == null) {
                            pageCandidate = page;
                            candidateCount = 0;
                        } else if (page.usedBlocks >= pageCandidate.usedBlocks && !page.isMostlyUsed()
                                && !isPageExpandable) {
                            // Prefer to reuse fuller pages (in the hope the less used page gets freed).
                            pageCandidate = page;
                        }
                        // If we find an immediate available candidate, or searched for N pages,
                        // return with the best candidate.
                        if (immediateAvailable || candidateCount >= MAX_PAGE_CANDIDATE_SEARCH) {
                            break;
                        }
                    }
                } else {
                    // First-fit algorithm
                    // If the page contains free blocks
                    if (page.immediateAvailable() || page.isPageExpandable()) {
                        break;  // Pick this one
                    }
                    // If the page is completely full, move it to the full
                    // queue so we don't visit long-lived pages too often.
                    assert !page.isInFull && !page.immediateAvailable();
                    pageToFull(page, pq);
                    // Limit the full-page movements.
                    if (++fullPageMoveCount >= MAX_FULL_PAGE_MOVE) {
                        page = null;
                        break;
                    }
                }
                page = next;
            }
            // Set the page to the best candidate.
            if (pageCandidate != null) {
                page = pageCandidate;
            }
            if (page != null) {
                if (!page.immediateAvailable()) {
                    if (!pageExtendFree(page)) {
                        page = null; // Failed to extend.
                    }
                }
            }
            return page;
        }

        private Page pageQueueFindFreeEx(PageQueue pq, boolean firstTry) {
            Page page = pageQueueSearch(pq);
            // Before taking a fresh page: blocks freed by other threads wait in the delayed list, and taking them may
            // move full pages of this queue back (`freeDelayedBlock`, at the 2nd place), so search the queue again.
            // Otherwise the heap carves a fresh page out of a free span while its full pages have free blocks, which
            // spreads the live blocks over more pages (and segments) under cross-thread frees.
            if (page == null && firstTry && threadDelayedFreeList.get() != null) {
                heapDelayedFreePartial();
                page = pageQueueSearch(pq);
            }
            if (page == null) {
                page = pageFresh(pq);
                if (page == null && firstTry) {
                    // out-of-memory or an abandoned page with free blocks was reclaimed, try once again.
                    page = pageQueueFindFreeEx(pq, false);
                }
            } else {
                // Move the page to the front of the queue.
                pageQueueMoveToFront(pq, page);
            }
            return page;
        }

        // Extend the capacity (up to reserved) by initializing a free list.
        // We do at most `MAX_EXTEND` to avoid touching too much memory.
        private boolean pageExtendFree(Page page) {
            if (page.immediateAvailable()) {
                return true;
            }
            if (page.capacityBlocks >= page.reservedBlocks) {
                return false;
            }
            // Calculate the extend count.
            int bSize = page.blockSize;
            int extend = page.reservedBlocks - page.capacityBlocks;
            int maxExtend = bSize >= PAGE_MAX_EXTEND_SIZE ? PAGE_MIN_EXTEND_BLOCKS : PAGE_MAX_EXTEND_SIZE / bSize;
            if (maxExtend < PAGE_MIN_EXTEND_BLOCKS) {
                maxExtend = PAGE_MIN_EXTEND_BLOCKS;
            }
            if (extend > maxExtend) {
                extend = maxExtend;
            }
            pageFreeListExtend(page, bSize, extend);
            page.capacityBlocks += extend;
            return true;
        }

        private DelayedBlock getDelayedBlock(Page page, int block) {
            DelayedBlock delayedBlock;
            if ((delayedBlock = delayedBlockDeque.poll()) != null) {
                delayedBlock.page = page;
                delayedBlock.block = block;
            } else {
                delayedBlock = new DelayedBlock(page, block);
            }
            return delayedBlock;
        }

        private void pageFreeListExtend(Page page, int bSize, int extend) {
            assert extend > 0;
            int start = page.blockBase() + page.capacityBlocks * bSize;
            // Fill the cache first; it is a LIFO stack, so push in reverse to pop the blocks in address order.
            int[] cache = page.cache;
            int top = page.cacheTop;
            int cached = Math.min(extend, cache.length - 1 - top);
            for (int i = cached - 1; i >= 0; i--) {
                cache[++top] = start + i * bSize;
            }
            page.cacheTop = top;
            if (cached == extend) {
                return;
            }
            // Link the rest into a sequential list and prepend it to the free list.
            MiByteBufAdapter delegate = (MiByteBufAdapter) page.delegate;
            int head = start + cached * bSize;
            int last = start + (extend - 1) * bSize;
            for (int block = head; block < last; block += bSize) {
                delegate._setInt(block, block + bSize);
            }
            assert page.freeList == -1;
            delegate._setInt(last, -1);
            page.freeList = head;
        }

        // Get a fresh page to use.
        private Page pageFresh(PageQueue pq) {
            return pageFreshAlloc(pq, pq.blockSize);
        }

        // Allocate a fresh page from a segment
        private Page pageFreshAlloc(PageQueue pq, int blockSize) {
            Page page = segmentPageAlloc(blockSize);
            if (page == null) {
                // This may be out-of-memory, or an abandoned page was reclaimed (and in our queue).
                return null;
            }
            // A fresh page was found, initialize it.
            pageInit(page, blockSize);
            assert (pq == null && page.isHuge) || (pq != null && !page.isHuge);
            if (!page.isHuge) {
                pageQueuePush(pq, page);
            }
            return page;
        }

        // Initialize a fresh page.
        private void pageInit(Page page, int blockSize) {
            assert page.capacityBlocks == 0 : page.capacityBlocks;
            assert page.freeList == -1 : page.freeList;
            assert page.localFreeList == -1 : page.localFreeList;
            assert page.usedBlocks == 0 : page.usedBlocks;
            assert Page.tfBlock(page.threadFreeList.get()) == -1 : page.threadFreeList.get();
            assert page.nextPage == null : page.nextPage;
            assert page.prevPage == null : page.prevPage;
            assert page.cache == EMPTY_CACHE : page.cache.length;
            assert page.cacheTop == -1 : page.cacheTop;
            // Set fields.
            if (page.isHuge) {
                assert page.adjustment == 0 : page.adjustment;
                assert page.startColor == 0 : page.startColor;
                page.reservedBlocks = 1;
                page.freeList = page.blockBase();
                ((MiByteBufAdapter) page.delegate)._setInt(page.freeList, -1);
                page.capacityBlocks = 1;
            } else {
                if (page.threadFreeList.get() != INIT_EMPTY_THREAD_FREELIST) {
                    page.threadFreeList.set(INIT_EMPTY_THREAD_FREELIST);
                }
                page.blockSize = blockSize;
                int pageSize = page.sliceCount * SEGMENT_SLICE_SIZE;
                int blocks = pageSize / blockSize;
                int cacheLines = startOffsetCacheLines(blockSize, pageSize, blocks);
                page.startColor = cacheLines > 0 ? ThreadLocalRandom.current().nextInt(cacheLines + 1) << 6 : 0;
                // Whatever the shift consumes is simply not available to blocks, so a shift reaching past
                // the page tail costs blocks instead of overflowing the page.
                page.reservedBlocks = (pageSize - page.startColor) / blockSize;
                int[] cache = this.cachePool.pollFirst();
                page.cache = cache != null ? cache : new int[FREE_LIST_CACHE_SIZE];
                page.cacheTop = -1;
                page.fastAllocQuota = FAST_ALLOC_QUOTA;
                assert (page.startColor & 63) == 0 : page.startColor;
                assert page.reservedBlocks > 0
                        : "No block left after coloring: startColor=" + page.startColor
                        + ", blockSize=" + blockSize + ", pageSize=" + pageSize;
                assert page.startColor + page.reservedBlocks * blockSize <= pageSize
                        : "Colored block area overflows the page: startColor=" + page.startColor
                        + ", reservedBlocks=" + page.reservedBlocks + ", blockSize=" + blockSize
                        + ", pageSize=" + pageSize;
                pageExtendFree(page);
            }
        }

        private static int startOffsetCacheLines(int blockSize, int pageSize, int blocks) {
            // Whatever the blocks leave at the end of the page is free to spend on the shift.
            int cacheLines = (pageSize - blocks * blockSize) >>> 6;
            if (blockSize < SIZE_2_KIB) {
                // A few cache lines cost of the page, so give every page a range even
                // when the blocks divide it exactly and leave no tail.
                cacheLines = Math.max(cacheLines, PAGE_MIN_START_OFFSET_CACHE_LINES);
            } else if (cacheLines == 0 && blocks >= MIN_BLOCKS_TO_COLOR) {
                // From 2 KiB up a block is too large to give away by the byte, so give up a whole one -
                // but only where the page holds enough blocks for that to stay cheap. Pages with fewer
                // blocks, and the single-block pages of the large classes, get no shift at all.
                cacheLines = blockSize >>> 6;
            }
            return Math.min(cacheLines, PAGE_MAX_START_OFFSET_CACHE_LINES);
        }

        private Page segmentPageAlloc(int blockSize) {
            Page page;
            if (blockSize <= SMALL_BLOCK_SIZE_MAX) { // <= 8 KiB
                page = segmentsPageAlloc(blockSize, blockSize);
            } else if (blockSize <= MEDIUM_BLOCK_SIZE_MAX) { // <= 128 KiB
                page = segmentsPageAlloc(MEDIUM_PAGE_SIZE, blockSize);
            } else if (blockSize <= allocator.largeBlockSizeMaxParam) { // <= largeBlockSizeMaxParam MiB
                page = segmentsPageAlloc(blockSize, blockSize);
            } else {
                page = segmentsHugePageAlloc(blockSize);
            }
            return page;
        }

        // Returns true if it freed or may have freed a span: the caller then looks for one again.
        private boolean tryCollectBeforeNewSegment() {
            long now = System.nanoTime();
            // Collect at once when other threads freed blocks into this heap since the delayed list was last taken
            // (they wait in it), as those may free a large enough span; otherwise not more often than the interval.
            if (threadDelayedFreeList.get() != null
                    || now - lastHeapNormalCollectNano >= SEGMENT_ALLOC_COLLECT_NANOS_INTERVAL) {
                heapCollectNormal(now);
                return true;
            }
            // Within the interval, still free the pages that local frees emptied since the last collect (but the first
            // page of each queue, see `heapFreeEmptyPages`), for example when the live set moves from one size class to
            // another: their spans can hold the new pages, and the heap takes no new segment for them. This frees only
            // these pages, and only reads the counts: it does not collect the thread-free lists of the pages or the
            // abandoned segments, which is what the interval limits.
            return hasEmptyPages && heapFreeEmptyPages();
        }

        // Frees the empty pages that wait in their queues (see `freeBlockLocal`). Returns true if it freed any.
        private boolean heapFreeEmptyPages() {
            this.hasEmptyPages = false;
            boolean freed = false;
            // Not the full queue: an empty page never stays there (see `heapVisitPages`).
            for (int i = 1; i < PAGE_QUEUE_BIN_FULL_INDEX; i++) {
                PageQueue pq = this.pageQueues[i];
                // Keep the first page of each queue: its size class allocates from it next. Freeing it would only
                // make that class take a fresh page, which may in turn free the empty first page of another class.
                Page page = pq.firstPage == null ? null : pq.firstPage.nextPage;
                while (page != null) {
                    Page next = page.nextPage; // Saved: the page is removed from the queue if freed.
                    // `usedBlocks` counts the blocks in the thread-free list too: 0 means no block is pending there.
                    if (page.usedBlocks == 0) {
                        pageFree(page, pq);
                        freed = true;
                    }
                    page = next;
                }
            }
            return freed;
        }

        private Page segmentsPageAlloc(int requiredSize, int blockSize) {
            int pageSize = alignUp(requiredSize,
                    requiredSize > MEDIUM_PAGE_SIZE ? MEDIUM_PAGE_SIZE : SEGMENT_SLICE_SIZE);
            int slicesNeeded = pageSize >> SEGMENT_SLICE_SHIFT;
            Page page = segmentsPageFindAndAllocate(slicesNeeded);
            if (page == null && tryCollectBeforeNewSegment()) {
                // the collect may have freed a large enough span.
                page = segmentsPageFindAndAllocate(slicesNeeded);
            }
            if (page == null) {
                // No free page, allocate a new segment and try again.
                if (segmentReclaimOrAlloc(slicesNeeded, blockSize) == null) {
                    // OOM or reclaimed a good page in the heap.
                    return null;
                } else {
                    // Otherwise, try again.
                    return segmentsPageAlloc(requiredSize, blockSize);
                }
            }
            return page;
        }

        private Segment segmentReclaimOrAlloc(int neededSlices, int blockSize) {
            // 1. Try to reclaim an abandoned segment.
            Object segment = segmentTryReclaim(neededSlices, blockSize);
            if (segment == RECLAIMED_SEGMENT_FLAG) {
                // Reclaimed the right page right into the heap.
                // Pretend out-of-memory as the page will be in the page queue of the heap with available blocks.
                return null;
            } else if (segment != null) {
                // Reclaimed a segment with a large enough empty span in it.
                return (Segment) segment;
            }
            // 2. Otherwise, allocate a fresh segment.
            return segmentAllocNormal();
        }

        private Object segmentTryReclaim(int neededSlices, int blockSize) {
            int maxTries = segmentGetReclaimTries();
            if (maxTries <= 0) {
                return null;
            }
            Object result = null;
            Segment segment;
            while (maxTries-- > 0 && (segment = allocator.abandonedSegmentDeque.poll()) != null) {
                allocator.abandonedSegmentCount.decrementAndGet();
                segment.abandonedVisits++;
                // Try to free up pages (due to concurrent frees).
                boolean hasPage = segmentCheckFree(segment, neededSlices, blockSize);
                if (segment.usedPages == 0) {
                    // Free the segment (by forced reclaim) to make it available to other threads.
                    // Note: we prefer to free a segment as that might lead to reclaiming another
                    // segment that is still partially used.
                    segmentReclaim(segment, 0, false);
                } else if (hasPage) {
                    // Found a large enough free span, or a page of the right blockSize with free space;
                    // we return the result of reclaim (which is usually `segment`) as it might free
                    // the segment due to concurrent frees (in which case `null` is returned).
                    result = segmentReclaim(segment, blockSize, true);
                    break;
                } else if (segment.abandonedVisits > 3) {
                    // Always reclaim on the 3rd visit to limit the abandoned segment count.
                    segmentReclaim(segment, 0, false);
                } else {
                    // Otherwise, push on the visited list so it gets not looked at too quickly again.
                    maxTries++; // Don't count this as a try since it was not suitable.
                    segmentMarkAbandoned(segment);
                }
            }
            return result;
        }

        // Mark a specific segment as abandoned,
        // and clears the ownerThreadId.
        private void segmentMarkAbandoned(Segment segment) {
            segment.ownerThreadId = NO_OWNER_THREAD_ID;
            segment.ownerHeap = null;
            segment.parent.abandonedSegmentDeque.offer(segment);
            segment.parent.abandonedSegmentCount.incrementAndGet();
        }

        // Reclaim an abandoned segment; returns null if the segment was freed.
        // Return `RECLAIMED_SEGMENT_FLAG` if it reclaimed a page of the right block size that was not full.
        private Object segmentReclaim(Segment segment, int requestedBlockSize, boolean checkRightPageReclaimed) {
            this.allocator.normalSegmentReclaimCount.incrementAndGet();
            segment.ownerThreadId = Thread.currentThread().getId();
            segment.ownerHeap = this;
            segment.abandonedVisits = 0;
            // For all slices
            Span slice = segment.slices[0];
            boolean reclaimed = false;
            while (slice.sliceIndex < segment.sliceEntries) {
                if (slice.blockSize > 0) {
                    assert slice.sliceOffset == 0;
                    assert slice.sliceCount > 0;
                    // In use: reclaim the page in our heap.
                    Page page = (Page) slice;
                    segment.abandonedPages--;
                    // Associate the heap with this page, and allow heap thread delayed free again.
                    pageUseDelayedFree(page, USE_DELAYED_FREE, true); // override never (after heap is set)
                    page.pageFreeCollect(false); // Ensure `usedBlocks` count is up to date.
                    if (page.usedBlocks == 0) {
                        // If everything free by now, free the page.
                        slice = segmentPageClear(page);   // Set slice again due to coalescing.
                    } else {
                        // Otherwise, reclaim it into the heap.
                        pageReclaim(page);
                        if (requestedBlockSize == page.blockSize && pageHasAnyAvailable(page)) {
                            if (checkRightPageReclaimed) {
                                reclaimed = true;
                            }
                        }
                    }
                } else {
                    // The span is free, add it to our span queues.
                    slice = segmentSpanFreeCoalesce(slice); // Set slice again due to coalescing.
                }
                assert slice.sliceOffset == 0;
                assert slice.sliceCount > 0;
                slice = segment.slices[slice.sliceIndex + slice.sliceCount];
            }
            if (segment.usedPages == 0) {  // due to `segmentPageClear()`
                segmentFree(segment);
                return null;
            } else if (reclaimed) {
                return RECLAIMED_SEGMENT_FLAG;
            } else {
                return segment;
            }
        }

        private void pageUseDelayedFree(Page page, int delayedFlag, boolean overrideNever) {
            while (!pageTryUseDelayedFree(page, delayedFlag, overrideNever)) {
                Thread.yield();
            }
        }

        private boolean pageTryUseDelayedFree(Page page, int delayedFlag, boolean overrideNever) {
            long xdelay;
            int oldDelay;
            int yieldCount = 0;
            do {
                xdelay = page.threadFreeList.get();
                oldDelay = Page.tfDelay(xdelay);
                if (oldDelay == DELAYED_FREEING) {
                    if (yieldCount >= 4) {
                        return false;  // Give up after 4 tries
                    }
                    yieldCount++;
                    Thread.yield(); // Delay until outstanding DELAYED_FREEING are done.
                } else if (delayedFlag == oldDelay) {
                    break; // Avoid atomic operation if already equal.
                } else if (!overrideNever && oldDelay == NEVER_DELAYED_FREE) {
                    break; // Leave never-delayed flag set.
                }
            } while ((oldDelay == DELAYED_FREEING)
                    || !page.threadFreeList.compareAndSet(xdelay, Page.tf(delayedFlag, Page.tfBlock(xdelay))));
            return true; // Success
        }

        private void segmentFree(Segment segment) {
            if (segment.kind != SEGMENT_HUGE) {
                // Remove the free spans.
                segmentClearFreeSpanFromQueue(segment);
                // Expensive assertion: the spanQueues should not contain this segment anymore.
                assert assertSegmentNotExistInSpanQueue(segment);
                if (!freeSegmentsOnAbandon
                        // Not atomic: concurrent frees may go over the limit by a few segments.
                        && allocator.reservedNormalSegmentCount.get() < allocator.maxCacheSegmentsCountParam) {
                    segment.freeAtNano = System.nanoTime();
                    segment.ownerHeap = null;
                    segment.ownerThreadId = NO_OWNER_THREAD_ID;
                    allocator.reservedNormalSegmentDeque.offerFirst(segment);
                    allocator.reservedNormalSegmentCount.incrementAndGet();
                    allocator.normalSegmentCacheReturnCount.incrementAndGet();
                    return;
                }
            }
            // Free it.
            segment.deallocate();
        }

        // Only used for assertion.
        private boolean assertSegmentNotExistInSpanQueue(Segment segment) {
            SpanQueue[] spanQueues = this.segmentTld.spanQueues;
            for (SpanQueue sq : spanQueues) {
                Span span = sq.firstSpan;
                while (span != null) {
                    if (span.segment == segment) {
                        return false;
                    }
                    span = span.nextSpan;
                }
            }
            return true;
        }

        // Called from segments when reclaiming abandoned pages.
        private void pageReclaim(Page page) {
            PageQueue pq = pageQueue(page.blockSize);
            pageQueuePush(pq, page);
        }

        // Possibly free pages and check if free space is available.
        private boolean segmentCheckFree(Segment segment, int slicesNeeded, int blockSize) {
            boolean hasPage = false;
            // For all slices
            Span slice = segment.slices[0];
            while (slice.sliceIndex < segment.sliceEntries) {
                if (slice.blockSize > 0) { // Used page
                    assert slice.sliceOffset == 0;
                    assert slice.sliceCount > 0;
                    // Ensure used count is up to date and collect potential concurrent frees.
                    Page page = (Page) slice;
                    page.pageFreeCollect(false);
                    if (page.usedBlocks == 0) {
                        // If this page is all free now, free it without adding to any queues (yet).
                        segment.abandonedPages--;
                        slice = segmentPageClear(page); // Re-assign slice due to coalesce.
                        if (slice.sliceCount >= slicesNeeded) {
                            hasPage = true;
                        }
                    } else if (page.blockSize == blockSize && pageHasAnyAvailable(page)) {
                        // A page has available free blocks of the right size.
                        hasPage = true;
                    }
                } else {
                    // Empty span.
                    if (slice.sliceCount >= slicesNeeded) {
                        hasPage = true;
                    }
                }
                slice = segment.slices[slice.sliceIndex + slice.sliceCount];
            }
            return hasPage;
        }

        // Are there any available blocks?
        private boolean pageHasAnyAvailable(Page page) {
            return page.usedBlocks < page.reservedBlocks || Page.tfBlock(page.threadFreeList.get()) != -1;
        }

        // Note: can be called on abandoned pages
        private Span segmentPageClear(Page page) {
            assert page.usedBlocks == 0;
            assert Page.tfBlock(page.threadFreeList.get()) == -1;
            page.blockSize = 1;
            page.capacityBlocks = 0;
            page.reservedBlocks = 0;
            int[] cache = page.cache;
            if (cache != EMPTY_CACHE) {
                this.cachePool.offerFirst(cache);
            }
            page.cache = EMPTY_CACHE;
            page.cacheTop = -1;
            page.freeList = -1;
            page.localFreeList = -1;
            page.isInFull = false;
            Segment segment = page.segment;
            // Free it
            Span slice = segmentSpanFreeCoalesce((Span) page);
            segment.usedPages--;
            return slice;
        }

        // Note: can be called on abandoned segments, through `segmentCheckFree`->segmentPageClear`.
        private Span segmentSpanFreeCoalesce(Span slice) {
            Segment segment = slice.segment;
            // For huge pages, just mark as free but don't add to the queues.
            if (segment.kind == SEGMENT_HUGE) {
                // `segment.usedPages` can be 0 if the huge page block was freed while abandoned
                // (reclaim will get here in that case).
                slice.blockSize = 0;  // Mark as free anyway.
                // We should mark the last slice `blockSize = 0` now to maintain invariants,
                // but we skip it because the segment is about to be freed.
                return slice;
            }
            // Otherwise, coalesce the span and add to the free span queues.
            boolean isAbandoned = isSegmentAbandoned(segment);
            int sliceCount = slice.sliceCount;
            Span next = segment.slices[slice.sliceIndex + slice.sliceCount];
            if (next.sliceIndex < segment.sliceEntries && next.blockSize == 0) {
                // Free the next slice -- remove it from free and merge.
                assert next.sliceCount > 0 && next.sliceOffset == 0;
                sliceCount += next.sliceCount; // extend
                if (!isAbandoned) {
                    segmentSpanRemoveFromQueue(next);
                }
            }
            if (slice.sliceIndex > 0) {
                Span prevFirst = sliceFirst(segment.slices, segment.slices[slice.sliceIndex - 1]);
                if (prevFirst.blockSize == 0) {
                    // Free previous slice -- remove it from free and merge.
                    assert prevFirst.sliceCount > 0 && prevFirst.sliceOffset == 0;
                    sliceCount += prevFirst.sliceCount;
                    slice.sliceCount = 0;
                    // Set the slice offset.
                    slice.sliceOffset = slice.sliceIndex - prevFirst.sliceIndex;
                    if (!isAbandoned) {
                        segmentSpanRemoveFromQueue(prevFirst);
                    }
                    slice = prevFirst;
                }
            }
            // Add the new free span.
            segmentSpanFree(segment, slice.sliceIndex, sliceCount);
            return slice;
        }

        private Span sliceFirst(Span[] slices, Span slice) {
            Span start = slices[slice.sliceIndex - slice.sliceOffset];
            assert start.sliceOffset == 0;
            assert start.sliceIndex + start.sliceCount > slice.sliceIndex;
            return start;
        }

        private void segmentSpanRemoveFromQueue(Span slice) {
            assert slice.sliceCount > 0 && slice.sliceOffset == 0 && slice.blockSize == 0;
            assert slice.segment.kind != SEGMENT_HUGE;
            SpanQueue sq = getSpanQueue(slice.sliceCount);
            spanQueueDelete(sq, slice);
        }

        private int segmentGetReclaimTries() {
            // Limit the tries to 10% (default) of the abandoned segments with at least 8 and at most 1024 tries.
            int perc = 10;
            long totalCount = allocator.abandonedSegmentCount.get();
            if (totalCount == 0) {
                return 0;
            }
            // Avoid overflow.
            long relativeCount = totalCount > 10000 ? (totalCount / 100) * perc : (totalCount * perc) / 100;
            long maxTries = relativeCount <= 1 ? 1 : (relativeCount > 1024 ? 1024 : relativeCount);
            if (maxTries < 8 && totalCount > 8) {
                maxTries = 8;
            }
            return (int) maxTries;
        }

        // Allocate a segment.
        private Segment segmentAllocNormal() {
            Segment segment;
            if ((segment = allocator.reservedNormalSegmentDeque.pollFirst()) == null) {
                int segmentSizeInBytesParam = allocator.segmentSizeInBytesParam;
                AbstractByteBuf chunk = allocator.newChunk(segmentSizeInBytesParam, true, this);
                if (chunk == null) {
                    return null; // Signal OOM
                }
                allocator.triggerSharedHeapsAndCacheSegmentsTrimIfNeeded();
                segment = new Segment(allocator, segmentSizeInBytesParam, allocator.sliceCountParam, SEGMENT_NORMAL,
                        chunk, this);
                allocator.normalSegmentAllocCount.incrementAndGet();
            } else {
                allocator.reservedNormalSegmentCount.decrementAndGet();
                allocator.normalSegmentCacheHitCount.incrementAndGet();
                segment.ownerThreadId = Thread.currentThread().getId();
                segment.ownerHeap = this;
                segment.abandonedVisits = 0;
            }
            // Initialize the initial free spans.
            segmentSpanFree(segment, 0, segment.sliceEntries);
            return segment;
        }

        // Allocate a huge page, which also means allocate a huge segment.
        private Page segmentsHugePageAlloc(int required) {
            int segmentSize = alignUp(required, SEGMENT_SLICE_SIZE);
            // Allocate the segment.
            AbstractByteBuf buf = allocator.newChunk(segmentSize, true, this);
            if (buf == null) {
                return null; // Signal OOM
            }
            allocator.usedHugeMemory.addAndGet(segmentSize);
            allocator.hugeSegmentAllocCount.incrementAndGet();
            // huge segment only needs 1 slice.
            Segment segment = new Segment(allocator, segmentSize, 1, SEGMENT_HUGE, buf, this);
            // Allocate a huge page which spans the entire segment.
            return segmentHugeSpanAllocate(segment, segmentSize);
        }

        private Page segmentsPageFindAndAllocate(int sliceCount) {
            // Search from best fit up.
            int sqIndex = spanQueueIndex(sliceCount);
            for (int i = sqIndex; i < this.segmentTld.spanQueues.length; i++) {
                SpanQueue sq = this.segmentTld.spanQueues[i];
                for (Span slice = sq.firstSpan; slice != null; slice = slice.nextSpan) {
                    if (slice.sliceCount >= sliceCount) { // Found a suitable page span.
                        spanQueueDelete(sq, slice);
                        Segment segment = slice.segment;
                        if (slice.sliceCount > sliceCount) {
                            segmentSliceSplit(segment, slice, sliceCount);
                        }
                        return segmentNormalSpanAllocate(segment, slice.sliceIndex, slice.sliceCount);
                    }
                }
            }
            // Could not find a page.
            return null;
        }

        private Page segmentNormalSpanAllocate(Segment segment, int sliceIndex, int sliceCount) {
            assert segment.kind == SEGMENT_NORMAL;
            assert sliceCount > 0;
            Span slice = segment.slices[sliceIndex];
            assert slice.blockSize == 1;
            slice.sliceOffset = 0;
            slice.sliceCount = sliceCount;
            if (sliceCount > 1) {
                int offset = sliceCount - 1;
                Span sliceNext = segment.slices[slice.sliceIndex + offset];
                sliceNext.sliceOffset = offset;
                sliceNext.sliceCount = 0;
                sliceNext.blockSize = 1;
            }
            // And initialize the page.
            segment.usedPages++;
            slice.isHuge = false;
            // Convert to Page.
            return slice;
        }

        private Page segmentHugeSpanAllocate(Segment segment, int blockSize) {
            assert segment.kind == SEGMENT_HUGE;
            assert segment.slices.length == 1;
            Span slice = segment.slices[0];
            // Convert the slices to a page.
            slice.sliceOffset = 0;
            slice.sliceCount = 1;
            slice.blockSize = blockSize;
            // And initialize the page.
            segment.usedPages++;
            slice.isHuge = true;
            // Convert to Page.
            return slice;
        }

        private void segmentSliceSplit(Segment segment, Span slice, int sliceCount) {
            if (slice.sliceCount <= sliceCount) {
                return;
            }
            int nextIndex = slice.sliceIndex + sliceCount;
            int nextCount = slice.sliceCount - sliceCount;
            segmentSpanFree(segment, nextIndex, nextCount);
            slice.sliceCount = sliceCount;
        }

        // Note: can be called on abandoned segments,
        // through `segmentCheckFree`->`segmentPageClear`->`segmentSpanFreeCoalesce`.
        private void segmentSpanFree(Segment segment, int sliceIndex, int sliceCount) {
            assert segment.kind != SEGMENT_HUGE;
            SpanQueue sq = isSegmentAbandoned(segment) ? null : getSpanQueue(sliceCount);
            // Set the first and last slice (the intermediates can be undetermined).
            Span slice = segment.slices[sliceIndex];
            slice.sliceCount = sliceCount;
            slice.sliceOffset = 0;
            if (sliceCount > 1) {
                int lastIndex = sliceIndex + sliceCount - 1;
                assert lastIndex < segment.sliceEntries;
                Span last = segment.slices[lastIndex];
                last.sliceCount = 0;
                last.sliceOffset = sliceCount - 1;
                last.blockSize = 0;
            }
            // And push it on the free span queue.
            if (sq != null) {
                spanQueuePush(sq, slice);
            } else {
                slice.blockSize = 0; // Mark the abandoned span as free anyway.
            }
        }

        private void spanQueuePush(SpanQueue sq, Span slice) {
            slice.prevSpan = null;
            slice.nextSpan = sq.firstSpan;
            sq.firstSpan = slice;
            if (slice.nextSpan != null) {
                slice.nextSpan.prevSpan = slice;
            } else {
                sq.lastSpan = slice;
            }
            slice.blockSize = 0; // free.
        }

        private boolean isSegmentAbandoned(Segment segment) {
            return segment.ownerThreadId == NO_OWNER_THREAD_ID;
        }

        private void spanQueueDelete(SpanQueue sq, Span span) {
            // Should work too if the queue does not contain span (which can happen during reclaim).
            if (span.prevSpan != null) {
                span.prevSpan.nextSpan = span.nextSpan;
            }
            if (span == sq.firstSpan) {
                sq.firstSpan = span.nextSpan;
            }
            if (span.nextSpan != null) {
                span.nextSpan.prevSpan = span.prevSpan;
            }
            if (span == sq.lastSpan) {
                sq.lastSpan = span.prevSpan;
            }
            span.prevSpan = null;
            span.nextSpan = null;
            span.blockSize = 1; // No more free.
        }

        private SpanQueue getSpanQueue(int sliceCount) {
            assert sliceCount <= allocator.sliceCountParam;
            int bin = spanQueueIndex(sliceCount);
            return this.segmentTld.spanQueues[bin];
        }

        // Free a page with no more used blocks.
        private void pageFree(Page page, PageQueue pq) {
            // Remove from the page list
            // (no need to do `heapDelayedFree` first as all blocks are already free).
            pageQueueRemove(pq, page);
            // And free it.
            segmentPageFree(page);
        }

        private void segmentPageFree(Page page) {
            Segment segment = page.segment;
            // Mark it as free now.
            segmentPageClear(page);
            if (segment.usedPages == 0) {
                // No more used pages; remove it from the free list and free the segment.
                segmentFree(segment);
            } else if (segment.usedPages == segment.abandonedPages) {
                assert segment.kind != SEGMENT_HUGE;
                // Only abandoned pages, remove it from the free list and abandon.
                segmentAbandon(segment);
            }
        }

        /* -----------------------------------------------------------
            Abandonment

            When threads terminate, they can leave segments with
            live blocks (reachable through other threads). Such segments
            are "abandoned" and will be reclaimed by other threads to
            reuse their pages and/or free them eventually. The
            `ownerThreadId` of such segments is null.

            Moreover, if threads are looking for a fresh segment, they
            will first consider abandoned segments.
            ----------------------------------------------------------- */

            /* -----------------------------------------------------------
               Abandon segment/page
            ----------------------------------------------------------- */
        private void segmentAbandon(Segment segment) {
            // Remove the free spans from the free span queues.
            segmentClearFreeSpanFromQueue(segment);
            // All pages in the segment are abandoned; add it to the abandoned list.
            segment.abandonedVisits = 1;   // From 0 to 1 to signify it is abandoned.
            segmentMarkAbandoned(segment);
        }

        private void segmentClearFreeSpanFromQueue(Segment segment) {
            Span slice = segment.slices[0];
            Span end = segment.slices[segment.sliceEntries];
            while (slice.sliceIndex < end.sliceIndex) {
                if (slice.blockSize == 0) { // a free span
                    segmentSpanRemoveFromQueue(slice);
                    slice.blockSize = 0; // but keep it free
                }
                assert slice.sliceCount > 0;
                slice = segment.slices[slice.sliceIndex + slice.sliceCount];
            }
        }

        private void segmentPageAbandon(Page page) {
            Segment segment = page.segment;
            segment.abandonedPages++;
            if (segment.usedPages == segment.abandonedPages) {
                // All pages are abandoned, abandon the entire segment.
                segmentAbandon(segment);
            }
        }

        private void pageQueueRemove(PageQueue pq, Page page) {
            if (page.prevPage != null) {
                page.prevPage.nextPage = page.nextPage;
            }
            if (page.nextPage != null) {
                page.nextPage.prevPage = page.prevPage;
            }
            if (page == pq.lastPage) {
                pq.lastPage = page.prevPage;
            }
            if (page == pq.firstPage) {
                pq.firstPage = page.nextPage;
                // Update first.
                heapQueueFirstUpdate(pq);
            }
            this.pageCount--;
            page.nextPage = null;
            page.prevPage = null;
            page.isInFull = false;
        }

        private void pageQueuePush(PageQueue pq, Page page) {
            page.isInFull = pq.index == PAGE_QUEUE_BIN_FULL_INDEX;
            page.nextPage = pq.firstPage;
            page.prevPage = null;
            if (pq.firstPage != null) {
                pq.firstPage.prevPage = page;
                pq.firstPage = page;
            } else {
                pq.firstPage = pq.lastPage = page;
            }
            // Update direct.
            heapQueueFirstUpdate(pq);
            this.pageCount++;
        }

        private void pageQueueMoveToFront(PageQueue pq, Page page) {
            if (pq.firstPage == page) {
                return;
            }
            pageQueueRemove(pq, page);
            pageQueuePush(pq, page);
        }

        private void pageQueueEnqueueFromFull(PageQueue to, PageQueue from, Page page) {
            // Insert at the 2nd place: the page just had a block freed, so its memory and metadata are likely still
            // in the CPU cache, and it is picked as soon as the current page runs out.
            pageQueueEnqueueFromEx(to, from, false, page);
        }

        private void pageQueueEnqueueFromEx(PageQueue to, PageQueue from, boolean enqueueAtEnd, Page page) {
            // Delete from `from` queue.
            if (page.prevPage != null) {
                page.prevPage.nextPage = page.nextPage;
            }
            if (page.nextPage != null) {
                page.nextPage.prevPage = page.prevPage;
            }
            if (page == from.lastPage) {
                from.lastPage = page.prevPage;
            }
            if (page == from.firstPage) {
                from.firstPage = page.nextPage;
                // Update first.
                heapQueueFirstUpdate(from);
            }
            // Insert into `to` queue
            if (enqueueAtEnd) {
                // Enqueue at the end.
                page.prevPage = to.lastPage;
                page.nextPage = null;
                if (to.lastPage != null) {
                    to.lastPage.nextPage = page;
                    to.lastPage = page;
                } else {
                    to.firstPage = page;
                    to.lastPage = page;
                    heapQueueFirstUpdate(to);
                }
            } else {
                if (to.firstPage != null) {
                    // Enqueue at 2nd place.
                    Page next = to.firstPage.nextPage;
                    page.prevPage = to.firstPage;
                    page.nextPage = next;
                    to.firstPage.nextPage = page;
                    if (next != null) {
                        next.prevPage = page;
                    } else {
                        to.lastPage = page;
                    }
                } else {
                    // Enqueue at the head (singleton list).
                    page.prevPage = null;
                    page.nextPage = null;
                    to.firstPage = page;
                    to.lastPage = page;
                    heapQueueFirstUpdate(to);
                }
            }
            page.isInFull = to.index == PAGE_QUEUE_BIN_FULL_INDEX;
        }

        // The current small page array is for efficiency, and for each
        // small size it points directly to the page for that
        // size without having to compute the bin. This means when the
        // current free page queue is updated for a small bin, we need to update a
        // range of entries in `pagesFreeDirect`.
        private void heapQueueFirstUpdate(PageQueue pq) {
            int size = pq.blockSize; // size >= 8
            assert size >= 8;
            if (size > PAGES_FREE_DIRECT_SIZE_MAX) {
                return;
            }
            Page page = pq.firstPage;
            if (page == null) {
                page = EMPTY_PAGE;
            }
            // Find index in the right direct page array.
            int start;
            int idx = toWordSize(size);
            if (this.pagesFreeDirect[idx] == page) {
                return;  // already set
            }
            // Find start slot.
            if (idx <= 1) { // size == 8
                assert size == 8;
                start = 1;
            } else { // size > 8
                assert size > 8;
                assert pq.index > 1;
                PageQueue prev = this.pageQueues[pq.index - 1];
                start = 1 + toWordSize(prev.blockSize);
                if (start > idx) {
                    start = idx;
                }
            }
            // Set size range to the right page
            for (int sz = start; sz <= idx; sz++) {
                this.pagesFreeDirect[sz] = page;
            }
        }

        private PageQueue heapPageQueueOf(Page page) {
            int bin = pageBin(page);
            return this.pageQueues[bin];
        }

        private void pageToFull(Page page, PageQueue pq) {
            if (page.isInFull) {
                return;
            }
            pageQueueEnqueueFrom(this.pageQueues[PAGE_QUEUE_BIN_FULL_INDEX], pq, page);
            page.isInFull = true;
            page.pageFreeCollect(false);
        }

        private void pageQueueEnqueueFrom(PageQueue to, PageQueue from, Page page) {
            pageQueueEnqueueFromEx(to, from, true, page);
        }

        private MiByteBuf getMiByteBuf() {
            MiByteBuf buf = this.miBufLocalDeque.pollFirst();
            return buf != null ? buf : getMiByteBufSlow();
        }

        // Rare: the local deque is empty.
        // Moves up to a batch of buffers from the cross-thread queue to the local deque, or, for a thread-local heap,
        // creates a batch if that queue is empty, so that this runs once per batch rather than once per allocation.
        // Being rare, its call site stays cold for the JIT,
        // which then does not inline this into the allocation fast path.
        private MiByteBuf getMiByteBufSlow() {
            MiByteBuf buf = miBufCrossThreadsQueue.poll();
            if (buf != null) {
                // Drain `miBufCrossThreadsQueue` to `miBufLocalDeque`.
                for (int i = 1; i < MI_BUF_REFILL_BATCH; i++) {
                    MiByteBuf next = miBufCrossThreadsQueue.poll();
                    if (next == null) {
                        break;
                    }
                    miBufLocalDeque.offerFirst(next);
                }
                return buf;
            }
            if (sharedHeapWrap == null) {
                // Thread-local heap: the buffers of a batch are all used by this thread,
                // so they may be contiguous in memory.
                // A shared heap creates them one at a time instead:
                // the contiguous buffers of one batch would be taken by different threads,
                // which would then write to the same cache lines.
                for (int i = 1; i < MI_BUF_REFILL_BATCH; i++) {
                    miBufLocalDeque.offerFirst(new MiByteBuf());
                }
            }
            return new MiByteBuf();
        }
    }

    static final class PageQueue {
        private Page firstPage;
        private Page lastPage;
        private final int blockSize;
        private final int index;

        PageQueue(int blockWords, int index) {
            this.blockSize = blockWords * WORD_SIZE;
            this.index = index;
        }
    }

    enum SegmentKind {
        SEGMENT_NORMAL, // `SEGMENT_SIZE` size with pages inside.
        SEGMENT_HUGE   // Segment with just one huge page inside.
    }

    private abstract static class PagePadBefore {
        byte b000,b001,b002,b003,b004,b005,b006,b007;//  8b
        byte b010,b011,b012,b013,b014,b015,b016,b017;// 16b
        byte b020,b021,b022,b023,b024,b025,b026,b027;// 24b
        byte b030,b031,b032,b033,b034,b035,b036,b037;// 32b
        byte b040,b041,b042,b043,b044,b045,b046,b047;// 40b
        byte b050,b051,b052,b053,b054,b055,b056,b057;// 48b
        byte b060,b061,b062,b063,b064,b065,b066,b067;// 56b
        byte b070,b071,b072,b073,b074,b075,b076,b077;// 64b
        byte b100,b101,b102,b103,b104,b105,b106,b107;// 72b
        byte b110,b111,b112,b113,b114,b115,b116,b117;// 80b
        byte b120,b121,b122,b123,b124,b125,b126,b127;// 88b
        byte b130,b131,b132,b133,b134,b135,b136,b137;// 96b
        byte b140,b141,b142,b143,b144,b145,b146,b147;//104b
        byte b150,b151,b152,b153,b154,b155,b156,b157;//112b
        byte b160,b161,b162,b163,b164,b165,b166,b167;//120b
//        byte b170,b171,b172,b173,b174,b175,b176,b177;//128b
    }

    private abstract static class PageHotFields extends PagePadBefore {
        final Segment segment;
        final AbstractByteBuf delegate;
        final MiMallocByteBufAllocator allocator;
        int capacityBlocks; // number of blocks created.
        int reservedBlocks; // number of blocks reserved.
        boolean isInFull;
        int freeList = -1;
        int localFreeList = -1;
        int usedBlocks; // number of blocks in use (including blocks in `thread-free list`)
        /**
         * <pre>
         * The flag is used to control how blocks are freed in a page.
         * The page can be in one of the following states:
         * - {@link #USE_DELAYED_FREE} - The page is using delayed free.
         * - {@link #DELAYED_FREEING} - The page is currently being freed in a delayed manner.
         * - {@link #NO_DELAYED_FREE} - The page is not using delayed free.
         * - {@link #NEVER_DELAYED_FREE} - The page is never using delayed free.
         *
         *
         *                                Initializing a page
         *                                         │
         *                                         ▼
         *                            ┌────────────────────────────┐
         *       ┌───────────────────►│      USE_DELAYED_FREE      │◄─────────────────────┐
         *       │                    │      (Delayed free)        │                      │
         *       │                    └────────────┬───────────────┘                      │
         *       │                                 │                                      │
         *       │                    First cross-thread free of the page                 │
         *       │                                 │                                      │
         *       │                                 ▼                                      │
         *       │                    ┌────────────────────────────┐                      │
         *       │                    │      DELAYED_FREEING       │         Before collecting the delayed list
         *       │                    │ (Currently processing free)│                      │
         *       │                    └────────────┬───────────────┘                      │
         * Before reclaim/free                     │                                      │
         * an abandoned segment         When freeing completes                            │
         *       │                                 │                                      │
         *       │                                 ▼                                      │
         *       │                    ┌────────────────────────────┐                      │
         *       │                    │      NO_DELAYED_FREE       │──────────────────────┘
         *       │                    │   (Delayed free disabled)  │
         *       │                    └────────────┬───────────────┘
         *       │                                 │
         *       │                          On heap abandon
         *       │                                 │
         *       │                                 ▼
         *       │                    ┌────────────────────────────┐
         *       │                    │    NEVER_DELAYED_FREE      │
         *       └────────────────────│ (Never use delayed free)   │
         *                            └────────────────────────────┘
         *
         *</pre>
         */
        static final int USE_DELAYED_FREE = 0, DELAYED_FREEING = 1, NO_DELAYED_FREE = 2, NEVER_DELAYED_FREE = 3;
        /**
         * Packs the page's thread-free list head and its delayed-free flag into a single atomic value,
         * so that checking the flag and pushing onto the list happen in one CAS (like mimalloc's `xthread_free`).
         * <pre>
         *  63                32 31                 0
         * +--------------------+--------------------+
         * |   delayed flag     |    block offset    |
         * +--------------------+--------------------+
         * </pre>
         * Use {@link Page#tf(int, int)} to pack, and {@link Page#tfBlock(long)} / {@link Page#tfDelay(long)} to unpack.
         */
        static final long INIT_EMPTY_THREAD_FREELIST = Page.tf(USE_DELAYED_FREE, -1);
        final AtomicLong threadFreeList = new AtomicLong(INIT_EMPTY_THREAD_FREELIST);
        Page nextPage;
        Page prevPage;
        int adjustment;
        int sliceCount;
        /**
         * Meaning of `blockSize`:
         * <p>
         * blockSize > 1:
         *       (1).Actual block size of a page, the page may exist in page queue,
         *           or not: page has been abandoned or is a huge page.
         * <p>
         * blockSize = 0:
         *      (1).A slice whose segment has just been created.
         *      (2).A free span in span queue.
         *      (3).An abandoned free span.
         *      (4).A huge page which has been marked as free.
         *      (5).The first and last slice of continuous slices which represents a free span in span queue,
         *          the intermediate spans can be ignored, as we use `span.sliceOffset` to skip intermediate spans.
         * <p>
         * blockSize = 1:
         *      (1).The last slice of a page.
         *      (2).The span which has been removed from span queue.
         *      (3).A span which is about to be pushed into span queue or not (due to spans coalescence),
         *          or is about to be marked as free if it's a huge page.
         */
        int blockSize;
        boolean isHuge; // `true` if the page is in a huge segment (segment.kind == SEGMENT_HUGE)

        // Offset the block area by a random multiple of the cache line size, so that pages of the same
        // size class do not place their blocks at the same low 12 address bits. The offset comes from
        // the page tail left over after the blocks; for sizes that divide the page exactly, `pageInit`
        // gives up one block to create that tail.
        // Unlike a per-allocation offset, this keeps the stride between consecutive blocks of a
        // page constant, so hardware prefetching only loses its stream at page boundaries rather
        // than at every buffer.
        // Eases 4K-aliasing and improves cache associativity.
        // See:
        // https://github.com/Kobzol/hardware-effects/blob/master/4k-aliasing/README.md
        // https://en.algorithmica.org/hpc/cpu-cache/associativity/
        int startColor;
        int[] cache = EMPTY_CACHE;
        int cacheTop = -1;
        int fastAllocQuota;
        final long delegateMemoryAddress;

        PageHotFields(Segment segment, AbstractByteBuf delegate, MiMallocByteBufAllocator allocator,
                      long delegateMemoryAddress) {
            this.segment = segment;
            this.delegate = delegate;
            this.allocator = allocator;
            this.delegateMemoryAddress = delegateMemoryAddress;
        }
    }

    static class Page extends PageHotFields {
        // Empty Page Constructor
        Page() {
            this(null, null, null);
        }

        Page(Segment segment, AbstractByteBuf delegate, MiMallocByteBufAllocator allocator) {
            super(segment, delegate, allocator, segment != null ? segment.delegateMemoryAddress : 0L);
        }

        boolean cacheIsEmpty() {
            return cacheTop < 0;
        }

        int cacheRemaining() {
            return cache.length - 1 - cacheTop;
        }

        int cachePop() {
            int top = cacheTop;
            if (top < 0) {
                return -1;
            }
            cacheTop = top - 1;
            return cache[top];
        }

        boolean cachePush(int block) {
            int[] c = cache;
            int top = cacheTop + 1;
            if (top == c.length) {
                return false;
            }
            c[top] = block;
            cacheTop = top;
            return true;
        }

        /** The offset of the first block: the page's own offset in the segment, plus its color. */
        private int blockBase() {
            return adjustment + startColor;
        }

        static long tf(int delay, int block) {
            return ((long) delay << 32) | (block & 0xFFFFFFFFL);
        }

        static int tfBlock(long value) {
            return (int) value;
        }

        static int tfDelay(long value) {
            return (int) (value >>> 32);
        }

        // Abandon a page with used blocks at the end of a thread.
        // Note: only call if it is ensured that no references exist from
        // the `page->heap->threadDelayedFreeList` into this page.
        // Currently only called through `heapCollectEx` which ensures this.
        private void pageAbandon(PageQueue pq, LocalHeap heap) {
            // page is no longer associated with heap.
            // remove from page queues.
            heap.pageQueueRemove(pq, this);
            // abandon it.
            heap.segmentPageAbandon(this);
        }

        // Regular free of a local thread block.
        private void freeBlockLocal(int block, boolean checkFull, LocalHeap heap) {
            // Actual free: push on the cache, or on the local free list once the cache is full.
            if (!this.cachePush(block)) {
                ((MiByteBufAdapter) this.delegate)._setInt(block, this.localFreeList);
                this.localFreeList = block;
            }
            // An empty page is not freed (retired) here, except a large page, see below.
            // Empty pages stay in their queue for reuse, and the next heap collect frees them, or the heap before it
            // takes a new segment (`tryCollectBeforeNewSegment`).
            --this.usedBlocks;
            assert this.usedBlocks >= 0;
            if (this.usedBlocks == 0) {
                heap.hasEmptyPages = true;
                heap.ensureIdleTick();   // an empty page waits for a collect
            }
            assert !this.isInFull || this.capacityBlocks == this.reservedBlocks;
            if (checkFull && this.isInFull) {
                if (this.usedBlocks == 0 && this.blockSize > MEDIUM_BLOCK_SIZE_MAX) {
                    // A large page holds one block, and largeOrHugePageAlloc never reuses a page of the queue,
                    // so free it now.
                    heap.pageFree(this, heap.heapPageQueueOf(this));
                } else if (this.usedBlocks == 0 // An empty page is always moved back.
                        || this.capacityBlocks - this.usedBlocks
                        >= this.capacityBlocks >>> PAGE_UNFULL_MIN_FREE_SHIFT) {
                    pageUnfull(heap);
                }
            }
        }

        // Move a page from the full list back to a regular list.
        private void pageUnfull(LocalHeap heap) {
            Page page = this;
            if (!page.isInFull) {
                return;
            }
            PageQueue pqFull = heap.pageQueues[PAGE_QUEUE_BIN_FULL_INDEX];
            page.isInFull = false; // to get the right queue by following method `heapPageQueueOf(page)`.
            PageQueue pq = heap.heapPageQueueOf(page);
            page.isInFull = true;
            heap.pageQueueEnqueueFromFull(pq, pqFull, page);
        }

        private void pageFreeCollect(boolean force) {
            // Collect the thread-free list.
            if (force || Page.tfBlock(this.threadFreeList.get()) != -1) {
                pageThreadFreeCollect();
            }
            if (this.localFreeList != -1) {
                if (this.freeList == -1) {
                    this.freeList = this.localFreeList;
                    this.localFreeList = -1;
                } else if (force) {
                    // Append -- only on shutdown or FORCE, as this is a linear operation.
                    int maxCount = this.capacityBlocks; // the local free list cannot be longer than capacity
                    int count = 1;
                    int tail = this.localFreeList;
                    checkFreeListBlock(tail);
                    int next;
                    MiByteBufAdapter delegate = (MiByteBufAdapter) this.delegate;
                    while ((next = delegate._getInt(tail)) != -1) {
                        // If `count > maxCount` there was a memory corruption
                        // (possibly a cyclic list due to a double local free).
                        if (++count > maxCount) {
                            String errMsg = String.format(
                                    "the localFreeList cannot be collected, count: [%d], maxCount: [%d]",
                                    count, maxCount);
                            PlatformDependent.throwException(new IllegalStateException(errMsg));
                        }
                        checkFreeListBlock(next);
                        tail = next;
                    }
                    delegate._setInt(tail, this.freeList);
                    this.freeList = this.localFreeList;
                    this.localFreeList = -1;
                }
            }
        }

        // Validate that `block` is a block start inside this page's initialized area.
        private void checkFreeListBlock(int block) {
            int off = block - blockBase();
            // Unsigned compare covers both `block < adjustment` and `block >= end` in one check.
            if (Integer.compareUnsigned(off, this.capacityBlocks * this.blockSize) >= 0
                    || off % this.blockSize != 0) {
                String errMsg = String.format("corrupted free list block: " +
                                "[%d], adjustment: [%d], capacityBlocks: [%d], blockSize: [%d], startColor: [%d]",
                        block, this.adjustment, this.capacityBlocks, this.blockSize, this.startColor);
                PlatformDependent.throwException(new IllegalStateException(errMsg));
            }
        }

        // Collect the local `thread_free` list using an atomic exchange.
        // Note: The exchange must be done atomically as this is used right after moving to the full list,
        // and we need to ensure that there was no race where the page became unfull just before the move.
        private void pageThreadFreeCollect() {
            long xHead;
            int head;
            do {
                xHead = this.threadFreeList.get();
                head = Page.tfBlock(xHead);
                // Only take the list, keep the delayed flag unchanged.
            } while (head != -1 && !this.threadFreeList.compareAndSet(xHead, tf(Page.tfDelay(xHead), -1)));
            // return if the list is empty
            if (head == -1) {
                return;
            }
            // Find the tail -- also to get a proper count (without data races)
            int maxCount = this.capacityBlocks; // cannot collect more than capacity
            int count = 1;
            int tail = head;
            int next;
            MiByteBufAdapter delegate = (MiByteBufAdapter) this.delegate;
            while ((next = delegate._getInt(tail)) != -1 && count <= maxCount) {
                count++;
                tail = next;
            }
            // If `count > maxCount` there was a memory corruption.
            // (possibly infinite list due to double multi-threaded free)
            if (count > maxCount) {
                // The thread-free items cannot be freed.
                String errMsg = String.format("the threadFreeList cannot be freed, count: [%d], maxCount: [%d]",
                        count, maxCount);
                PlatformDependent.throwException(new RuntimeException(errMsg));
            }
            // And append the current local free list
            delegate._setInt(tail, this.localFreeList);
            this.localFreeList = head;
            // Update counts now
            this.usedBlocks -= count;
        }

        // Is the page not yet used up to its reserved space?
        private boolean isPageExpandable() {
            return this.capacityBlocks < this.reservedBlocks;
        }

        private boolean immediateAvailable() {
            return !this.cacheIsEmpty() || this.freeList != -1;
        }

        private boolean isMostlyUsed() {
            int frac = this.reservedBlocks >> 3;
            return this.reservedBlocks - this.usedBlocks <= frac;
        }
    }

    static final class DelayedBlock {
        Page page;
        int block;
        private DelayedBlock nextDelayedBlock;
        DelayedBlock(Page page, int block) {
            this.page = page;
            this.block = block;
        }
    }

    /**
     * Allocates a chunk buffer.
     *
     * @param returnNullOnOom when {@code true}, an {@link OutOfMemoryError} is captured into
     *        {@link LocalHeap#lastOutOfMemoryError} of the given {@code heap} and {@code null} is returned
     *        instead of being thrown. The field is plain: it is written and then read by the caller within
     *        the same heap critical section (the shared heap's lock, or the owning thread of a thread-local heap).
     *        When {@code false}, the error propagates and the field is left untouched.
     * @param heap the heap performing the allocation.
     */
    private AbstractByteBuf newChunk(int size, boolean returnNullOnOom, LocalHeap heap) {
        AbstractByteBuf buf = null;
        try {
            buf = chunkAllocator.allocate(size, size);
        } catch (OutOfMemoryError e) {
            chunkAllocationOomCount.incrementAndGet();
            OutOfMemoryError outOfMemoryError = e;
            // The cache may hold the memory this needs: try to free that much and try once more.
            if (tryFreeReservedSegments(size)) {
                try {
                    buf = chunkAllocator.allocate(size, size);
                } catch (OutOfMemoryError e2) {
                    chunkAllocationOomCount.incrementAndGet();
                    if (e2 != e) {
                        e2.addSuppressed(e);
                    }
                    outOfMemoryError = e2;
                }
            }
            if (buf == null) {
                if (returnNullOnOom) {
                    heap.lastOutOfMemoryError = outOfMemoryError;
                    return null; // Signal OOM
                }
                // Do not touch `heap`: this path may run on a shared heap without holding its lock.
                throw outOfMemoryError;
            }
        }
        this.usedMemory.addAndGet(size);
        return buf;
    }

    private static final class SharedHeapTrimTask implements Runnable {
        private final WeakReference<MiMallocByteBufAllocator> allocRef;
        private volatile ScheduledFuture<?> future;

        SharedHeapTrimTask(MiMallocByteBufAllocator allocator) {
            allocRef = new WeakReference<>(allocator);
        }

        @Override
        public void run() {
            MiMallocByteBufAllocator allocator = allocRef.get();
            if (allocator == null) {
                ScheduledFuture<?> f = future;
                if (f != null) {
                    f.cancel(false);
                    future = null;
                }
                return;
            }
            allocator.trimSharedHeaps();
        }
    }

    private void trimSharedHeaps() {
        for (int i = this.sharedHeapWraps.length - 1; i >= 0; i--) {
            SharedHeapWrap heapWrap = this.sharedHeapWraps[i];
            if (heapWrap.heap == null) {
                continue;
            }
            if (heapWrap.tryLock()) {
                try {
                    LocalHeap heap = heapWrap.heap;
                    if (heap != null) {
                        // The result is ignored:
                        // the shared heaps are trimmed at a fixed delay, not by a chain of ticks that stops.
                        heap.idleTick();
                    }
                } catch (Throwable t) {
                    logger.warn("Shared heap trim failed", t);
                } finally {
                    heapWrap.unlock();
                }
            }
        }
        try {
            decayReservedSegments(System.nanoTime(), Integer.MAX_VALUE);
        } catch (Throwable t) {
            logger.warn("Segment cache trim failed", t);
        }
    }

    private void triggerSharedHeapsAndCacheSegmentsTrimIfNeeded() {
        if (!this.heapIdleTrimParam || sharedHeapsTrimTaskTriggered.get()) {
            return;
        }
        if (sharedHeapsTrimTaskTriggered.compareAndSet(false, true)) {
            try {
                SharedHeapTrimTask task = new SharedHeapTrimTask(this);
                task.future = SHARED_HEAPS_TRIM_EXECUTOR.scheduleWithFixedDelay(task,
                        HEAP_TRIM_INTERVAL_MILLIS, HEAP_TRIM_INTERVAL_MILLIS, TimeUnit.MILLISECONDS);
            } catch (Throwable t) {
                // Throwable: the first schedule starts the trim thread, and `Thread.start()` throws an OutOfMemoryError
                // when no native thread can be created. The chunk is already allocated: only the trim is lost,
                // do not fail the buffer allocation for it.
                logger.warn("Failed to schedule the shared heaps trim of {}", this, t);
            }
        }
    }

    static final class SpanQueue {
        private Span firstSpan;
        private Span lastSpan;
        SpanQueue(int sliceCount, int index) {}
    }

    private abstract static class SpanFields extends Page {
        Span prevSpan;
        Span nextSpan;
        final int sliceIndex;
        int sliceOffset; // Distance from the actual page data slice (0 if a page).

        SpanFields(Segment segment, int adjustment, int sliceCount, Span nextSpan, Span prevSpan, int sliceIndex) {
            super(segment, segment.delegate, segment.parent);
            this.adjustment = adjustment;
            this.sliceCount = sliceCount;
            this.nextSpan = nextSpan;
            this.prevSpan = prevSpan;
            this.sliceIndex = sliceIndex;
        }
    }

    private static final class Span extends SpanFields {
        byte b000,b001,b002,b003,b004,b005,b006,b007;//  8b
        byte b010,b011,b012,b013,b014,b015,b016,b017;// 16b
        byte b020,b021,b022,b023,b024,b025,b026,b027;// 24b
        byte b030,b031,b032,b033,b034,b035,b036,b037;// 32b
        byte b040,b041,b042,b043,b044,b045,b046,b047;// 40b
        byte b050,b051,b052,b053,b054,b055,b056,b057;// 48b
        byte b060,b061,b062,b063,b064,b065,b066,b067;// 56b
        byte b070,b071,b072,b073,b074,b075,b076,b077;// 64b
        byte b100,b101,b102,b103,b104,b105,b106,b107;// 72b
        byte b110,b111,b112,b113,b114,b115,b116,b117;// 80b
        byte b120,b121,b122,b123,b124,b125,b126,b127;// 88b
        byte b130,b131,b132,b133,b134,b135,b136,b137;// 96b
        byte b140,b141,b142,b143,b144,b145,b146,b147;//104b
        byte b150,b151,b152,b153,b154,b155,b156,b157;//112b
        byte b160,b161,b162,b163,b164,b165,b166,b167;//120b
        byte b170,b171,b172,b173,b174,b175,b176,b177;//128b

        Span(Segment segment, int adjustment, int sliceCount, Span nextSpan, Span prevSpan, int sliceIndex) {
            super(segment, adjustment, sliceCount, nextSpan, prevSpan, sliceIndex);
        }
    }

    static final class Segment {
        private final AbstractByteBuf delegate;
        private final MiMallocByteBufAllocator parent;
        private final int segmentSize;
        // For shared heap:
        //     The `ownerThreadId` is the id of the thread who create this segment.
        // For thread-local heap:
        //     (1).The `ownerThreadId` is the id of the thread who create/reclaim this segment.
        //     (2).If `ownerThreadId` is `NO_OWNER_THREAD_ID`,
        //         signals this segment is abandoned(the segment is in the abandoned queue), or it's a huge segment.
        private long ownerThreadId;
        // If `ownerThreadId` is not `NO_OWNER_THREAD_ID`, then the `ownerHeap` must not be null.
        // If `ownerThreadId` is `NO_OWNER_THREAD_ID`, then the `ownerHeap` might be null (segment in abandoned queue),
        // or not null(huge segment).
        private LocalHeap ownerHeap;
        private final Span[] slices;
        private final int sliceEntries; // Entries in the `slices` array, at most `SLICE_COUNT`.
        private int usedPages; // count of pages in use
        // Abandoned pages (i.e. the original owning thread stopped) (`abandoned <= used`)
        private int abandonedPages;
        // Count how often this segment is visited during abandoned reclamation (to force reclaim if it takes too long).
        private int abandonedVisits;
        private final SegmentKind kind;
        // Only used for huge segment freeing.
        private final AtomicLong hugeSegmentFreeOwnerThreadId = new AtomicLong(NO_OWNER_THREAD_ID);
        // The delegate's memory address, or 0 when it has none: it doesn't change while the delegate is in use.
        final long delegateMemoryAddress;
        long freeAtNano;

        Segment(MiMallocByteBufAllocator parent, int segmentSize, int segmentSlices, SegmentKind kind,
                AbstractByteBuf delegate, LocalHeap heap) {
            this.parent = parent;
            this.delegate = delegate;
            if (kind == SEGMENT_HUGE) {
                this.slices = new Span[1];
                this.ownerThreadId = NO_OWNER_THREAD_ID; // Huge segments are abandoned immediately.
            } else { // normal segment
                this.ownerThreadId = Thread.currentThread().getId();
                // one more slice for loop convenient.
                this.slices = new Span[segmentSlices + 1];
            }
            this.ownerHeap = heap;
            this.sliceEntries = segmentSlices;
            this.segmentSize = segmentSize;
            this.usedPages = 0;
            this.kind = kind;
            // Must be set before the slices are created: each Span copies it in the Page constructor.
            this.delegateMemoryAddress = delegate.hasMemoryAddress() ? delegate.memoryAddress() : 0L;
            for (int i = 0; i < slices.length; i++) {
                slices[i] = new Span(this, i * SEGMENT_SLICE_SIZE, 1, null, null, i);
            }
        }

        void deallocate() {
            AbstractByteBuf delegate = this.delegate;
            assert delegate != null;
            delegate.release();
            MiMallocByteBufAllocator allocator = this.parent;
            if (this.kind == SEGMENT_HUGE) {
                allocator.usedHugeMemory.addAndGet(-this.segmentSize);
                allocator.hugeSegmentDeallocCount.incrementAndGet();
            } else {
                allocator.normalSegmentDeallocCount.incrementAndGet();
            }
            allocator.usedMemory.addAndGet(-this.segmentSize);
        }
    }

    // gauge
    long usedMemory() {
        return usedMemory.get();
    }

    // config
    int normalSegmentSize() {
        return segmentSizeInBytesParam;
    }

    // config
    long maxSegmentCacheSize() {
        return (long) maxCacheSegmentsCountParam * (long) segmentSizeInBytesParam;
    }

    // gauge
    int numCachedSegments() {
        return reservedNormalSegmentCount.get();
    }

    // gauge
    long numAbandonedSegments() {
        return abandonedSegmentCount.get();
    }

    // gauge
    long usedHugeMemory() {
        return usedHugeMemory.get();
    }

    // gauge
    long numLocalHeaps() {
        return localHeapsCount.get();
    }

    // gauge
    long numSharedHeaps() {
        return sharedHeapsCount.get();
    }

    // counter
    long normalSegmentAllocations() {
        return normalSegmentAllocCount.get();
    }

    // counter
    long normalSegmentDeallocations() {
        return normalSegmentDeallocCount.get();
    }

    // counter
    long normalSegmentCacheHits() {
        return normalSegmentCacheHitCount.get();
    }

    // counter
    long normalSegmentCacheReturns() {
        return normalSegmentCacheReturnCount.get();
    }

    // counter
    long normalSegmentReclaims() {
        return normalSegmentReclaimCount.get();
    }

    // counter
    long hugeSegmentAllocations() {
        return hugeSegmentAllocCount.get();
    }

    // counter
    long hugeSegmentDeallocations() {
        return hugeSegmentDeallocCount.get();
    }

    // counter
    long sharedHeapContentionFallbacks() {
        return sharedHeapContentionFallbackCount.get();
    }

    // counter
    long heapAbandons() {
        return heapAbandonCount.get();
    }

    // counter
    long chunkAllocationOoms() {
        return chunkAllocationOomCount.get();
    }

    // Free a block.
    void free(Page page, int block, MiByteBuf buf) {
        assert page != null;
        Segment segment = page.segment;
        assert segment != null;
        LocalHeap ownerHeap = segment.ownerHeap;
        // If `segment.ownerThreadId == Thread.currentThread().getId()`, means the current thread owns the `ownerHeap`,
        // so the `ownerHeap` must not have been abandoned, so `ownerHeap` must not be null,
        // and the segment must not be a huge segment.
        if (segment.ownerThreadId == Thread.currentThread().getId() && ownerHeap.sharedHeapWrap == null) {
            // Event loop local free.
            freeLocal(page, block, buf, ownerHeap);
        } else {
            SharedHeapWrap sharedHeapWrap;
            if (!page.isHuge && ownerHeap != null && (sharedHeapWrap = ownerHeap.sharedHeapWrap) != null
                    && sharedHeapWrap.tryLock()) {
                try {
                    // Successfully acquired the lock, use local free.
                    freeLocal(page, block, buf, ownerHeap);
                } finally {
                    sharedHeapWrap.unlock();
                }
            } else {
                // Use the generic multi-threaded-free path.
                freeBlockMt(page, segment, block);
                // At a very low chance, the `ownerHeap` may already have been abandoned,
                // but it's OK, as in that case, the `ownerHeap.miBufCrossThreadsQueue` will be eventually GC'ed anyway.
                if (buf != null && ownerHeap != null) {
                    ownerHeap.miBufCrossThreadsQueue.offer(buf);
                }
            }
        }
    }

    private static void freeLocal(Page page, int block, MiByteBuf buf, LocalHeap ownerHeap) {
        assert ownerHeap != null;
        page.freeBlockLocal(block, page.isInFull, ownerHeap);
        if (buf != null) {
            ownerHeap.miBufLocalDeque.offerFirst(buf);
        }
    }

    // Multi-threaded-free, or free a huge block.
    private void freeBlockMt(Page page, Segment segment, int block) {
        if (page.isHuge) {
            // Huge page segments are always abandoned and can be freed immediately.
            segmentHugePageFree(segment, page, block);
        } else {
            // Free the actual block by pushing it on the owning heap thread_delayed free list,
            // or thread_free list.
            freeBlockDelayedMt(page, block);
        }
    }

    // Push a block that is owned by another thread on its page-local thread_free
    // list, or it's heap delayed free list. Such blocks are later collected by
    // the owning thread in `freeDelayedBlock`.
    private void freeBlockDelayedMt(Page page, int block) {
        // Try to put the block on either the page-local thread_free list,
        // or the heap delayed free list (if this is the first non-local free in that page).
        final AtomicLong threadFreeList = page.threadFreeList;
        boolean useDelayed;
        long xHead;
        do {
            xHead = threadFreeList.get();
            useDelayed = Page.tfDelay(xHead) == USE_DELAYED_FREE;
        } while (useDelayed && !threadFreeList.compareAndSet(xHead, Page.tf(DELAYED_FREEING, Page.tfBlock(xHead))));
        // If this was the first non-local free, we need to push it on the heap delayed free list.
        // `useDelayed` will only be true if the delayed flag of `threadFreeList` was `USE_DELAYED_FREE`.
        if (useDelayed) {
            LocalHeap wakeHeap = null;
            try {
                // Racy read on `heap`, but ok because `DELAYED_FREEING` is set.
                // (see `heapCollectAbandon`)
                LocalHeap heap = page.segment.ownerHeap;
                assert heap != null;
                DelayedBlock delayedBlock = heap.getDelayedBlock(page, block);
                // Add to the delayed free list of this heap.
                DelayedBlock dfree;
                do {
                    dfree = heap.threadDelayedFreeList.get();
                    delayedBlock.nextDelayedBlock = dfree;
                } while (!heap.threadDelayedFreeList.compareAndSet(dfree, delayedBlock));
                if (dfree == null) {
                    wakeHeap = heap;
                }
            } finally { // Make sure we always reset the `DELAYED_FREEING` to `NO_DELAYED_FREE`.
                // Other threads may push blocks, and the owner may take the list, while the flag is
                // `DELAYED_FREEING`, so only the flag is reset here, keeping the current list head.
                long xCurrent;
                do {
                    xCurrent = threadFreeList.get();
                    if (Page.tfDelay(xCurrent) != DELAYED_FREEING) {
                        // Should not happen.
                        PlatformDependent.throwException(
                                new IllegalStateException("Failed to reset DELAYED_FREEING flag"));
                    }
                } while (!threadFreeList.compareAndSet(xCurrent, Page.tf(NO_DELAYED_FREE, Page.tfBlock(xCurrent))));
            }
            if (heapIdleTrimParam && wakeHeap != null && wakeHeap.sharedHeapWrap == null) {
                // Not when the idle trim is off, nor for a shared heap: they have no ticks to wake
                // (`mi-shared-heaps-trim` trims the shared heaps).
                // The first delayed free since the owner took the list: wake its ticks if they have stopped.
                // Each page sends its first free of a batch here (the owner resets its flag to `USE_DELAYED_FREE`
                // when it frees that block), and a full page is only freed through here. Done after the flag reset,
                // so that the owner, which waits for `DELAYED_FREEING` to clear, never waits for this.
                // Safe on an abandoned heap: its `trimExecutor` is null, or `trimHeap` skips the tick.
                wakeHeap.scheduleIdleTickFromDelayedFree();
            }
        } else { // Common path
            MiByteBufAdapter delegate = (MiByteBufAdapter) page.delegate;
            long xCurrent;
            do {
                xCurrent = threadFreeList.get();
                delegate._setInt(block, Page.tfBlock(xCurrent));
            } while (!threadFreeList.compareAndSet(xCurrent, Page.tf(Page.tfDelay(xCurrent), block)));
        }
    }

    // Free huge block, either by another thread or current thread.
    private void segmentHugePageFree(Segment segment, Page page, int block) {
        // Huge page segments are always abandoned(`ownerThreadId` is null) after creation,
        // and can be freed immediately by any thread claim it and free.
        // If this is the last reference, the CAS should always succeed.
        if (segment.hugeSegmentFreeOwnerThreadId.compareAndSet(NO_OWNER_THREAD_ID, Thread.currentThread().getId())) {
            page.usedBlocks--;
            assert page.usedBlocks == 0;
            // The `segment.ownerHeap` should never be `null`,
            // as only normal segment's `ownerHeap` is set to `null` when offered to the `abandonedSegmentDeque`.
            // But a huge segment should never have been offered to the `abandonedSegmentDeque`.
            assert segment.ownerHeap != null;
            // This is safe.
            // After the `hugeSegmentFreeOwnerThreadId` CAS success,
            // this huge segment should be accessed only by current thread.
            segment.ownerHeap.segmentPageFree(page);
            assert segment.usedPages == 0;
            assert segment.delegate.refCnt() == 0;
        }
    }

    /**
     * Allocate into the given buffer. Used by {@link MiByteBuf#capacity(int)}.
     */
    void reallocate(int size, int maxCapacity, MiByteBuf into) {
        LocalHeap heap = getThreadLocalHeap();
        MiByteBuf result = heap != null
                ? allocate(size, maxCapacity, into, true, heap)
                : allocateShared(size, maxCapacity, into, true);
        assert result == into : "Re-allocation created separate buffer instance";
    }

    ByteBuf allocate(int size, int maxCapacity) {
        LocalHeap heap = getThreadLocalHeap();
        return heap != null
                ? allocate(size, maxCapacity, null, false, heap)
                : allocateShared(size, maxCapacity, null, false);
    }

    private LocalHeap getThreadLocalHeap() {
        switch (heapStrategyParam) {
            case TL:
                LocalHeap heap = THREAD_LOCAL_HEAP.get();
                assert heap != null;
                return heap;
            case SHARED:
                return null;
            case AUTO:
            default:
                return FastThreadLocalThread.currentThreadWillCleanupFastThreadLocals() ?
                        THREAD_LOCAL_HEAP.get() : null;
        }
    }

    private MiByteBuf allocateShared(int size, int maxCapacity, MiByteBuf byteBuf, boolean isReAlloc) {
        int goodAllocSize = 0;
        if (size <= MEDIUM_BLOCK_SIZE_MAX ||
                (goodAllocSize = getGoodOsAllocSize(size)) <= largeBlockSizeMaxParam) { // If not huge.
            int mask = this.sharedHeapWraps.length - 1;
            int index = sharedHeapIndex.get();
            SharedHeapWrap sharedHeapWrap;
            for (int i = 0; i < MAX_SHARED_HEAP_LOCK_SPIN_COUNT; i++) {
                sharedHeapWrap = this.sharedHeapWraps[index + i & mask];
                if (sharedHeapWrap.tryLock()) {
                    // Was able to allocate.
                    try {
                        return allocate(size, maxCapacity, byteBuf, isReAlloc, sharedHeapOf(sharedHeapWrap));
                    } finally {
                        sharedHeapWrap.unlock();
                    }
                }
                if ((i & 3) == 3) {
                    Thread.yield();
                }
            }
            sharedHeapContentionFallbackCount.incrementAndGet();
        }
        assert this.sharedHeapWraps[0] != null && this.sharedHeapWraps[0].heap != null;
        LocalHeap heap = this.sharedHeapWraps[0].heap;
        goodAllocSize = goodAllocSize > 0 ? goodAllocSize : getGoodOsAllocSize(size);
        return allocateFallback(size, goodAllocSize, maxCapacity, byteBuf, heap, isReAlloc);
    }

    // Caller holds the lock of `sharedHeapWrap`.
    private LocalHeap sharedHeapOf(SharedHeapWrap sharedHeapWrap) {
        LocalHeap heap = sharedHeapWrap.heap;
        if (heap == null) {
            heap = sharedHeapWrap.heap = new LocalHeap(this, sharedHeapWrap);
            sharedHeapsCount.incrementAndGet();
        }
        return heap;
    }

    private static int popFromFreeList(Page page) {
        int block = page.freeList;
        if (block == -1) {
            return -1;
        }
        MiByteBufAdapter adapter = (MiByteBufAdapter) page.delegate;
        int[] cache = page.cache;
        int top = page.cacheTop;
        int next = adapter._getInt(block);
        for (int n = page.cacheRemaining(); n > 0 && next != -1; n--) {
            cache[++top] = next;
            next = adapter._getInt(next);
        }
        page.cacheTop = top;
        page.freeList = next;
        return block;
    }

    // The fast path is kept small on purpose: C2 does not inline a method whose compiled code exceeds
    // `InlineSmallCode`, and when this one is not inlined, every allocation pays for a few
    // extra calls. So the rare cases are kept out of it: sizes above the direct array go through
    // `fastPageAboveDirect`, and an empty buffer deque is refilled in batches by `getMiByteBufSlow`,
    // whose call site then stays cold.
    private MiByteBuf allocate(int size, int maxCapacity, MiByteBuf byteBuf, boolean isReAlloc, LocalHeap heap) {
        Page page = size <= PAGES_FREE_DIRECT_SIZE_MAX
                ? heap.pagesFreeDirect[toWordSize(size)]
                : fastPageAboveDirect(heap, size);
        if (page.fastAllocQuota > 0) {
            // Fast path
            int block = page.cachePop();
            if (block == -1) {
                block = popFromFreeList(page);
            }
            if (block != -1) {
                assert checkBlock(page, block, "allocate fast path");
                if (byteBuf == null) {
                    byteBuf = heap.getMiByteBuf();
                }
                AbstractByteBuf delegate = page.delegate;
                byteBuf.init(page, block, size, maxCapacity, isReAlloc, delegate, chunkHasArray, chunkHasMemoryAddress);
                page.usedBlocks++;
                page.fastAllocQuota--;
                return byteBuf;
            }
        }
        return allocateGeneric(size, maxCapacity, byteBuf, heap, isReAlloc);
    }

    // Sizes above the direct array: the first page of the size class queue, so these sizes skip the generic path while
    // it has free blocks (the fast allocation quota still sends them through it regularly for its collection work).
    // Sizes above the medium block size, and empty queues, get EMPTY_PAGE,
    // whose quota of 0 sends them to the generic path.
    private static Page fastPageAboveDirect(LocalHeap heap, int size) {
        if (size <= MEDIUM_BLOCK_SIZE_MAX) {
            Page first = heap.pageQueues[pageQueueIndex(size)].firstPage;
            if (first != null) {
                return first;
            }
        }
        return EMPTY_PAGE;
    }

    // Only used for assertion.
    private static boolean checkBlock(Page page, int block, String where) {
        int base = page.blockBase();
        if (block >= base
                && block < base + page.capacityBlocks * page.blockSize
                && (block - base) % page.blockSize == 0) {
            return true;
        }
        throw new AssertionError(where + ": bad block: " + block + ", page.adjustment=" + page.adjustment
                + ", blockBase=" + base + ", capacityBlocks=" + page.capacityBlocks
                + ", blockSize=" + page.blockSize);
    }

    private MiByteBuf allocateGeneric(int size, int maxCapacity, MiByteBuf byteBuf, LocalHeap heap, boolean isReAlloc) {
        heap.genericCalls++; // for idleTick
        // Trigger idle trim on non-shared heap.
        heap.ensureIdleTick();
        // Do administrative tasks every N generic allocations.
        boolean heapCollected = false;
        long heapNormalCollectNano = 0;
        if (++heap.genericCount >= 100) {
            heap.genericCollectCount += heap.genericCount;
            heap.genericCount = 0;
            // Call potential deferred free routines,
            // free delayed frees from other threads (but skip contended ones).
            heap.heapDelayedFreePartial();
            heapNormalCollectNano = System.nanoTime();
            // Collect every once in a while.
            if (heap.genericCollectCount >= HEAP_GENERIC_COLLECT_COUNT
                    || heapNormalCollectNano - heap.lastHeapNormalCollectNano > HEAP_NORMAL_COLLECT_NANOS_INTERVAL) {
                heap.genericCollectCount = 0;
                heap.heapCollectNormal(heapNormalCollectNano);
                heapCollected = true;
            }
        }
        Page page = heap.findPage(size);
        if (page == null) { // First time out of memory, try to collect and retry the allocation once more.
            heap.heapCollect(FORCE);
            page = heap.findPage(size);
        }
        if (page == null) { // out of memory
            OutOfMemoryError e = heap.lastOutOfMemoryError;
            assert e != null;
            heap.lastOutOfMemoryError = null;
            throw e;
        }
        int block = page.cachePop();
        if (block == -1) {
            block = popFromFreeList(page);
        }
        assert block > -1;
        assert checkBlock(page, block, "allocateGeneric");
        if (byteBuf == null) {
            byteBuf = heap.getMiByteBuf();
        }
        AbstractByteBuf delegate =  page.delegate;
        byteBuf.init(page, block, size, maxCapacity, isReAlloc, delegate, chunkHasArray, chunkHasMemoryAddress);
        page.usedBlocks++;
        page.fastAllocQuota = FAST_ALLOC_QUOTA;
        // Move page to the full queue.
        if (!page.isHuge && page.reservedBlocks == page.usedBlocks) {
            heap.pageToFull(page, heap.heapPageQueueOf(page));
        }
        if (heapCollected) {
            try {
                decayReservedSegments(heapNormalCollectNano, 8);
            } catch (Throwable t) {
                logger.warn("Segment cache trim failed", t);
            }
        }
        return byteBuf;
    }

    private MiByteBuf allocateFallback(int size, int goodAllocSize, int maxCapacity, MiByteBuf buf,
                                       LocalHeap heap, boolean isReAlloc) {
        Page page = heap.createHugePage(goodAllocSize);
        int block = page.freeList;
        assert block == 0;
        if (buf == null) {
            buf = new MiByteBuf();
        }
        AbstractByteBuf delegate =  page.delegate;
        page.freeList = ((MiByteBufAdapter) delegate)._getInt(block);
        buf.init(page, block, size, maxCapacity, isReAlloc, delegate, chunkHasArray, chunkHasMemoryAddress);
        page.usedBlocks++;
        return buf;
    }

    // Frees up to half of the cached segments per interval, the oldest first (at the tail), among those that stayed
    // in the cache for a whole interval: at most `maxPerCall` per call; the next callers go on with the same pass.
    private void decayReservedSegments(long nowNano, int maxPerCall) {
        boolean isAboveInterval = nowNano - lastSegmentsDecayNano.get() >= SEGMENTS_DECAY_NANOS_INTERVAL;
        if (isAboveInterval || decayBudget.get() > 0) {
            if (!decaying.compareAndSet(false, true)) {
                return;
            }
            try {
                // Checked again under `decaying`:
                // another caller may have updated `lastSegmentsDecayNano` before the CAS.
                if (nowNano - lastSegmentsDecayNano.get() >= SEGMENTS_DECAY_NANOS_INTERVAL) {
                    lastSegmentsDecayNano.set(nowNano);
                    decayBudget.set(Math.max(1, reservedNormalSegmentCount.get() >> 1));  // renew decayBudget
                }
                int maxFreedCount = Math.min(maxPerCall, decayBudget.get());
                int freed = 0;
                Segment segment;
                while (freed < maxFreedCount && (segment = reservedNormalSegmentDeque.peekLast()) != null
                        && nowNano - segment.freeAtNano > SEGMENTS_DECAY_NANOS_INTERVAL) {
                    segment = reservedNormalSegmentDeque.pollLast();
                    if (segment == null) {
                        break;
                    }
                    if (nowNano - segment.freeAtNano <= SEGMENTS_DECAY_NANOS_INTERVAL) {
                        // The one seen was taken by an allocation in between, and this one is newer: keep it.
                        reservedNormalSegmentDeque.offerLast(segment);
                        break;
                    }
                    reservedNormalSegmentCount.decrementAndGet();
                    segment.deallocate();
                    freed++;
                }
                // Stopped before `maxFreedCount`: nothing old enough is left, so this pass is over.
                decayBudget.set(freed < maxFreedCount ? 0 : decayBudget.get() - freed);
            } finally {
                decaying.set(false);
            }
        }
    }

    private static int pageBin(Page page) {
        return page.isInFull ? PAGE_QUEUE_BIN_FULL_INDEX : page.isHuge ?
                PAGE_QUEUE_BIN_LARGE_INDEX : pageQueueIndex(page.blockSize);
    }

    private static int toWordSize(int size) {
        assert size >= 0;
        size = (size + WORD_SIZE_MASK) >> 3;
        return size == 0 ? 1 : size;
    }

    /**
     * Calculate the page queue index for a given size.
     * As the size increases, the index growth curve flattens out.
     */
    private static int pageQueueIndex(int size) {
        assert size >= 0;
        int wSize = toWordSize(size);
        if (wSize <= 9) {
            return wSize;
        }
        if (wSize > MEDIUM_BLOCK_WORD_SIZE_MAX) {
            return PAGE_QUEUE_BIN_LARGE_INDEX;
        }
        wSize--;
        // Find the highest bit position of wSize.
        int p = 31 - Integer.numberOfLeadingZeros(wSize);
        // Use the top 3 bits to determine the index.
        // Adjust with 3 because we already handled the first 8 wSizes, which each gets an exact index.
        return ((p << 2) | ((wSize >> (p - 2)) & 0x03)) - 3;
    }

    /**
     * Calculate the span queue index for a given sliceCount.
     * As the sliceCount increases, the index growth curve flattens out.
     */
    private static int spanQueueIndex(int sliceCount) {
        assert sliceCount > 0;
        if (sliceCount <= 8) {
            return sliceCount;
        }
        sliceCount--;
        // Find the highest bit position of sliceCount.
        int s = 31 - Integer.numberOfLeadingZeros(sliceCount);
        // Use the top 3 bits to determine the index.
        // Adjust with 4 because we already handled the first 7 sliceCounts, which each gets an exact index.
        return ((s << 2) | ((sliceCount >> (s - 2)) & 0x03)) - 4;
    }

    private static int alignUp(int size, int alignment) {
        assert size > 0;
        int mask = alignment - 1;
        int alignedSize;
        if ((alignment & mask) == 0) {  // If alignment is power of two.
            alignedSize = (size + mask) & ~mask;
        } else {
            alignedSize = ((size + mask) / alignment) * alignment;
        }
        // If alignedSize overflowed, return size.
        return alignedSize < 0 ? size : alignedSize;
    }

    // Round to a good OS allocation size (bounded by max 12.5% waste).
    static int getGoodOsAllocSize(int size) {
        int alignSize;
        if (size < 512 * KiB) {
            alignSize = DEFAULT_OS_PAGE_SIZE;
        } else if (size < 2 * MiB) {
            alignSize = 64 * KiB;
        } else if (size < 8 * MiB) {
            alignSize = 256 * KiB;
        } else if (size < 32 * MiB) {
            alignSize = MiB;
        } else {
            alignSize = 4 * MiB;
        }
        return alignUp(size, alignSize);
    }

    /**
     * The strategy for how {@link MiMallocByteBufAllocator} should allocate chunk buffers.
     */
    interface ChunkAllocator {
        /**
         * Allocate a buffer for a chunk. This can be any kind of {@link AbstractByteBuf} implementation.
         * @param initialCapacity The initial capacity of the returned {@link AbstractByteBuf}.
         * @param maxCapacity The maximum capacity of the returned {@link AbstractByteBuf}.
         * @return The buffer that represents the chunk memory.
         */
        AbstractByteBuf allocate(int initialCapacity, int maxCapacity);

        boolean chunkHasArray();

        boolean chunkHasMemoryAddress();
    }

    static final class MiByteBuf extends AbstractReferenceCountedByteBuf {
        private int length;
        private int maxFastCapacity;
        private AbstractByteBuf rootParent;
        private int adjustment;
        private ByteBuffer tmpNioBuf;
        private boolean hasArray;
        private boolean hasMemoryAddress;
        private Page page;

        MiByteBuf() {
            super(0);
        }

        void init(Page page, int block, int length, int maxCapacity, boolean isReAlloc,
                  AbstractByteBuf delegate, boolean hasArray, boolean hasMemoryAddress) {
            assert page != null;
            assert page.blockSize > 1;
            assert block > -1;
            if (!isReAlloc) {
                resetRefCnt();
                clear();
                markReaderIndex();
                markWriterIndex();
            }
            this.page =  page;
            this.length = length;
            this.maxFastCapacity = page.blockSize;
            this.adjustment = block;
            maxCapacity(maxCapacity);
            this.rootParent = delegate;
            this.tmpNioBuf = null;
            this.hasArray = hasArray;
            assert hasArray == delegate.hasArray();
            this.hasMemoryAddress = hasMemoryAddress;
            assert hasMemoryAddress == delegate.hasMemoryAddress();
        }

        @Override
        protected void deallocate() {
            assert this.adjustment > -1;
            this.rootParent = null;
            this.tmpNioBuf = null;
            this.hasArray = false;
            this.hasMemoryAddress = false;
            Page page = this.page;
            this.page = null;
            page.allocator.free(page, this.adjustment, this);
        }

        public ByteBuf capacity(int newCapacity) {
            checkNewCapacity(newCapacity);
            if (length <= newCapacity && newCapacity <= maxFastCapacity) {
                length = newCapacity;
                return this;
            }
            if (newCapacity < capacity()) {
                length = newCapacity;
                trimIndicesToCapacity(newCapacity);
                return this;
            }
            // Reallocation required.
            MiMallocByteBufAllocator allocator = this.page.allocator;
            Page oldPage = this.page;
            int oldBlock = this.adjustment;
            int baseOldRootIndex = adjustment;
            int oldCapacity = length;
            AbstractByteBuf oldRoot = rootParent;
            allocator.reallocate(newCapacity, maxCapacity(), this);
            oldRoot.getBytes(baseOldRootIndex, this, 0, oldCapacity);
            allocator.free(oldPage, oldBlock, null);
            return this;
        }

        @Override
        public int capacity() {
            return length;
        }

        @Override
        public int maxFastWritableBytes() {
            return Math.min(maxFastCapacity, maxCapacity()) - writerIndex();
        }

        @Override
        public ByteBufAllocator alloc() {
            return rootParent.alloc();
        }

        @Override
        public ByteOrder order() {
            return rootParent.order();
        }

        @Override
        public ByteBuf unwrap() {
            return null;
        }

        @Override
        public boolean isDirect() {
            return rootParent.isDirect();
        }

        @Override
        public int arrayOffset() {
            return idx(rootParent.arrayOffset());
        }

        @Override
        public boolean hasMemoryAddress() {
            return hasMemoryAddress;
        }

        @Override
        public long memoryAddress() {
            ensureAccessible();
            if (!hasMemoryAddress) {
                throw new UnsupportedOperationException();
            }
            return _memoryAddress();
        }

        long _memoryAddress() {
            // Use the address kept in the page instead of asking the root buffer, which would check its accessibility
            // on every call. The root stays accessible while this buffer is in use.
            // The address is 0 when the root buffer has none, and after deallocation.
            return hasMemoryAddress ? page.delegateMemoryAddress + adjustment : 0L;
        }

        @Override
        public ByteBuffer nioBuffer(int index, int length) {
            checkIndex(index, length);
            return rootParent.nioBuffer(idx(index), length);
        }

        @Override
        public ByteBuffer internalNioBuffer(int index, int length) {
            checkIndex(index, length);
            return (ByteBuffer) internalNioBuffer().position(index).limit(index + length);
        }

        private ByteBuffer internalNioBuffer() {
            if (tmpNioBuf == null) {
                tmpNioBuf = rootParent.nioBuffer(adjustment, maxFastCapacity);
            }
            return (ByteBuffer) tmpNioBuf.clear();
        }

        @Override
        public ByteBuffer[] nioBuffers(int index, int length) {
            checkIndex(index, length);
            return rootParent.nioBuffers(idx(index), length);
        }

        @Override
        public boolean hasArray() {
            return hasArray;
        }

        @Override
        public byte[] array() {
            ensureAccessible();
            return rootParent.array();
        }

        @Override
        public ByteBuf copy(int index, int length) {
            checkIndex(index, length);
            return rootParent.copy(idx(index), length);
        }

        @Override
        public int nioBufferCount() {
            return rootParent.nioBufferCount();
        }

        @Override
        protected byte _getByte(int index) {
            return ((MiByteBufAdapter) rootParent)._getByte(idx(index));
        }

        @Override
        protected short _getShort(int index) {
            return ((MiByteBufAdapter) rootParent)._getShort(idx(index));
        }

        @Override
        protected short _getShortLE(int index) {
            return ((MiByteBufAdapter) rootParent)._getShortLE(idx(index));
        }

        @Override
        protected int _getUnsignedMedium(int index) {
            return ((MiByteBufAdapter) rootParent)._getUnsignedMedium(idx(index));
        }

        @Override
        protected int _getUnsignedMediumLE(int index) {
            return ((MiByteBufAdapter) rootParent)._getUnsignedMediumLE(idx(index));
        }

        @Override
        protected int _getInt(int index) {
            return ((MiByteBufAdapter) rootParent)._getInt(idx(index));
        }

        @Override
        protected int _getIntLE(int index) {
            return ((MiByteBufAdapter) rootParent)._getIntLE(idx(index));
        }

        @Override
        protected long _getLong(int index) {
            return ((MiByteBufAdapter) rootParent)._getLong(idx(index));
        }

        @Override
        protected long _getLongLE(int index) {
            return ((MiByteBufAdapter) rootParent)._getLongLE(idx(index));
        }

        @Override
        public ByteBuf getBytes(int index, ByteBuf dst, int dstIndex, int length) {
            checkIndex(index, length);
            rootParent.getBytes(idx(index), dst, dstIndex, length);
            return this;
        }

        @Override
        public ByteBuf getBytes(int index, byte[] dst, int dstIndex, int length) {
            checkIndex(index, length);
            rootParent.getBytes(idx(index), dst, dstIndex, length);
            return this;
        }

        @Override
        public ByteBuf getBytes(int index, ByteBuffer dst) {
            checkIndex(index, dst.remaining());
            rootParent.getBytes(idx(index), dst);
            return this;
        }

        @Override
        protected void _setByte(int index, int value) {
            ((MiByteBufAdapter) rootParent)._setByte(idx(index), value);
        }

        @Override
        protected void _setShort(int index, int value) {
            ((MiByteBufAdapter) rootParent)._setShort(idx(index), value);
        }

        @Override
        protected void _setShortLE(int index, int value) {
            ((MiByteBufAdapter) rootParent)._setShortLE(idx(index), value);
        }

        @Override
        protected void _setMedium(int index, int value) {
            ((MiByteBufAdapter) rootParent)._setMedium(idx(index), value);
        }

        @Override
        protected void _setMediumLE(int index, int value) {
            ((MiByteBufAdapter) rootParent)._setMediumLE(idx(index), value);
        }

        @Override
        protected void _setInt(int index, int value) {
            ((MiByteBufAdapter) rootParent)._setInt(idx(index), value);
        }

        @Override
        protected void _setIntLE(int index, int value) {
            ((MiByteBufAdapter) rootParent)._setIntLE(idx(index), value);
        }

        @Override
        protected void _setLong(int index, long value) {
            ((MiByteBufAdapter) rootParent)._setLong(idx(index), value);
        }

        @Override
        protected void _setLongLE(int index, long value) {
            ((MiByteBufAdapter) rootParent)._setLongLE(idx(index), value);
        }

        @Override
        public ByteBuf setBytes(int index, byte[] src, int srcIndex, int length) {
            checkIndex(index, length);
            if (tmpNioBuf == null && PlatformDependent.javaVersion() >= 13) {
                AbstractByteBuf root = rootParent;
                ByteBuffer dstBuffer = root.internalNioBuffer(0, root.capacity());
                PlatformDependent.absolutePut(dstBuffer, idx(index), src, srcIndex, length);
            } else {
                ByteBuffer tmp = (ByteBuffer) internalNioBuffer().position(index);
                tmp.put(src, srcIndex, length);
            }
            return this;
        }

        @Override
        public ByteBuf setBytes(int index, ByteBuf src, int srcIndex, int length) {
            checkIndex(index, length);
            if (PlatformDependent.hasUnsafe() && hasMemoryAddress) {
                // Copies from a source with a memory address or an array without an NIO buffer view of the source,
                // which src.nioBuffer(...) below would allocate for each copy from a buffer of another kind, such
                // as a slice or a buffer of another allocator. Without Unsafe, a direct buffer can still have a
                // memory address (Java 25+), but the copy needs Unsafe; checking hasUnsafe() first lets the JIT
                // drop this branch then.
                MiByteBufUtil.setBytes(this, _memoryAddress() + index, index, src, srcIndex, length);
                return this;
            }
            if (src instanceof MiByteBuf && PlatformDependent.javaVersion() >= 16) {
                MiByteBuf srcBuf = (MiByteBuf) src;
                srcBuf.checkIndex(srcIndex, length);
                AbstractByteBuf dstRoot = rootParent;
                AbstractByteBuf srcRoot = srcBuf.rootParent;
                ByteBuffer dstBuffer = dstRoot.internalNioBuffer(0, dstRoot.capacity());
                ByteBuffer srcBuffer = srcRoot.internalNioBuffer(0, srcRoot.capacity());
                PlatformDependent.absolutePut(dstBuffer, idx(index), srcBuffer, srcBuf.idx(srcIndex), length);
            } else {
                ByteBuffer tmp = internalNioBuffer();
                tmp.position(index);
                tmp.put(src.nioBuffer(srcIndex, length));
            }
            return this;
        }

        @Override
        public ByteBuf setBytes(int index, ByteBuffer src) {
            int length = src.remaining();
            checkIndex(index, length);
            if (src == tmpNioBuf) {
                src = src.duplicate();
            }
            ByteBuffer tmp = internalNioBuffer();
            if (PlatformDependent.javaVersion() >= 16) {
                int offset = src.position();
                PlatformDependent.absolutePut(tmp, index, src, offset, length);
                src.position(offset + length);
            } else {
                tmp.position(index);
                tmp.put(src);
            }
            return this;
        }

        @Override
        public ByteBuf getBytes(int index, OutputStream out, int length) throws IOException {
            checkIndex(index, length);
            if (length != 0) {
                ByteBuffer tmp = internalNioBuffer();
                MiByteBufUtil.readBytes(alloc(), tmp.hasArray() ? tmp : tmp.duplicate(), index, length, out);
            }
            return this;
        }

        @Override
        public int getBytes(int index, GatheringByteChannel out, int length) throws IOException {
            checkIndex(index, length);
            ByteBuffer buf = internalNioBuffer().duplicate();
            buf.position(index).limit(index + length);
            return out.write(buf);
        }

        @Override
        public int getBytes(int index, FileChannel out, long position, int length) throws IOException {
            checkIndex(index, length);
            ByteBuffer buf = internalNioBuffer().duplicate();
            buf.position(index).limit(index + length);
            return out.write(buf, position);
        }

        @Override
        public int setBytes(int index, InputStream in, int length) throws IOException {
            checkIndex(index, length);
            if (rootParent.hasArray()) {
                return rootParent.setBytes(idx(index), in, length);
            }
            byte[] tmp = MiByteBufUtil.threadLocalTempArray(length);
            int readBytes = in.read(tmp, 0, length);
            if (readBytes <= 0) {
                return readBytes;
            }
            setBytes(index, tmp, 0, readBytes);
            return readBytes;
        }

        @Override
        public int setBytes(int index, ScatteringByteChannel in, int length) throws IOException {
            try {
                return in.read(internalNioBuffer(index, length));
            } catch (ClosedChannelException ignored) {
                return -1;
            }
        }

        @Override
        public int setBytes(int index, FileChannel in, long position, int length) throws IOException {
            try {
                return in.read(internalNioBuffer(index, length), position);
            } catch (ClosedChannelException ignored) {
                return -1;
            }
        }

        @Override
        public int setCharSequence(int index, CharSequence sequence, Charset charset) {
            return setCharSequence0(index, sequence, charset, false);
        }

        private int setCharSequence0(int index, CharSequence sequence, Charset charset, boolean expand) {
            if (charset.equals(CharsetUtil.UTF_8)) {
                int length = ByteBufUtil.utf8MaxBytes(sequence);
                if (expand) {
                    ensureWritable(length);
                    checkIndex(index, length);
                } else {
                    checkIndex(index, length);
                }
                return MiByteBufUtil.writeUtf8(this, index, length, sequence, sequence.length());
            }
            if (charset.equals(CharsetUtil.US_ASCII) || charset.equals(CharsetUtil.ISO_8859_1)) {
                int length = sequence.length();
                if (expand) {
                    ensureWritable(length);
                    checkIndex(index, length);
                } else {
                    checkIndex(index, length);
                }
                return MiByteBufUtil.writeAscii(this, index, sequence, length);
            }
            byte[] bytes = sequence.toString().getBytes(charset);
            if (expand) {
                ensureWritable(bytes.length);
                // setBytes(...) will take care of checking the indices.
            }
            setBytes(index, bytes);
            return bytes.length;
        }

        @Override
        public int writeCharSequence(CharSequence sequence, Charset charset) {
            int writerIndex = writerIndex();
            int written = setCharSequence0(writerIndex, sequence, charset, true);
            writerIndex += written;
            writerIndex(writerIndex);
            return written;
        }

        @Override
        public int forEachByte(int index, int length, ByteProcessor processor) {
            checkIndex(index, length);
            int ret = rootParent.forEachByte(idx(index), length, processor);
            return forEachResult(ret);
        }

        @Override
        public int forEachByteDesc(int index, int length, ByteProcessor processor) {
            checkIndex(index, length);
            int ret = rootParent.forEachByteDesc(idx(index), length, processor);
            return forEachResult(ret);
        }

        @Override
        public ByteBuf setZero(int index, int length) {
            checkIndex(index, length);
            rootParent.setZero(idx(index), length);
            return this;
        }

        @Override
        public ByteBuf writeZero(int length) {
            ensureWritable(length);
            int writerIndex = writerIndex();
            rootParent.setZero(idx(writerIndex), length);
            writerIndex += length;
            writerIndex(writerIndex);
            return this;
        }

        private int forEachResult(int ret) {
            if (ret < adjustment) {
                return -1;
            }
            return ret - adjustment;
        }

        @Override
        public boolean isContiguous() {
            return rootParent.isContiguous();
        }

        private int idx(int index) {
            return index + adjustment;
        }
    }
}
