package io.github.neoionet.netty.mimalloc.micrometer;

import io.github.neoionet.netty.mimalloc.MiByteBufAllocator;
import io.micrometer.core.instrument.FunctionCounter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.netty.buffer.ByteBuf;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class MiByteBufAllocatorMetricsTest {

    private static final int MiB = 1024 * 1024;

    private MiByteBufAllocator allocator;
    private MeterRegistry registry;

    @BeforeEach
    void setUp() {
        allocator = MiByteBufAllocator.builder().segmentSizeInMiB(2).build(true);
        registry = new SimpleMeterRegistry();
        new MiByteBufAllocatorMetrics(allocator, Tags.of("app", "test")).bindTo(registry);
    }

    @Test
    void registersTheMetersOfBothAllocators() {
        for (String memoryType : new String[] {"direct", "heap"}) {
            Tags tags = Tags.of("memory.type", memoryType);
            assertEquals(2 * MiB, gauge("mimalloc.segment.size", tags), 0);
            assertTrue(gauge("mimalloc.shared.heaps", tags) >= 1); // the first shared heap is created up front
            counter("mimalloc.segment.allocations", tags.and("segment.kind", "normal"));
            counter("mimalloc.segment.allocations", tags.and("segment.kind", "huge"));
            counter("mimalloc.shared.heap.contention.fallbacks", tags);
            counter("mimalloc.chunk.allocation.ooms", tags);
        }
    }

    @Test
    void tagsLikeNettyAllocatorMetrics() {
        Meter meter = registry.get("mimalloc.segment.size").tag("memory.type", "direct").meter();
        assertEquals(String.valueOf(allocator.hashCode()), meter.getId().getTag("id"));
        assertEquals("MiByteBufAllocator", meter.getId().getTag("allocator.type"));
        assertEquals("test", meter.getId().getTag("app"));
    }

    @Test
    void countsNormalSegments() {
        Tags normal = Tags.of("memory.type", "direct", "segment.kind", "normal");
        double before = counter("mimalloc.segment.allocations", normal)
                + counter("mimalloc.segment.cache.hits", Tags.of("memory.type", "direct"));
        ByteBuf buf = allocator.directBuffer(1024);
        try {
            double after = counter("mimalloc.segment.allocations", normal)
                    + counter("mimalloc.segment.cache.hits", Tags.of("memory.type", "direct"));
            assertEquals(before + 1, after, 0);
        } finally {
            buf.release();
        }
    }

    @Test
    void countsHugeSegments() {
        Tags direct = Tags.of("memory.type", "direct");
        Tags huge = direct.and("segment.kind", "huge");
        ByteBuf buf = allocator.directBuffer(4 * MiB);
        assertEquals(1, counter("mimalloc.segment.allocations", huge), 0);
        assertTrue(gauge("mimalloc.memory.huge", direct) >= 4 * MiB);
        buf.release();
        assertEquals(1, counter("mimalloc.segment.deallocations", huge), 0);
        assertEquals(0, gauge("mimalloc.memory.huge", direct), 0);
        // A huge allocation is not a contention fallback, though shared heaps allocate it the same way.
        assertEquals(0, counter("mimalloc.shared.heap.contention.fallbacks", direct), 0);
    }

    @Test
    void bindingTwiceKeepsOneMeterPerName() {
        int meters = registry.getMeters().size();
        new MiByteBufAllocatorMetrics(allocator, Tags.of("app", "test")).bindTo(registry);
        assertEquals(meters, registry.getMeters().size());
    }

    private double gauge(String name, Tags tags) {
        Gauge gauge = registry.get(name).tags(tags).gauge();
        return gauge.value();
    }

    private double counter(String name, Tags tags) {
        FunctionCounter counter = registry.get(name).tags(tags).functionCounter();
        return counter.count();
    }
}
