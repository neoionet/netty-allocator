package io.github.neoionet.netty.microbenchmark.metrics;

import com.sun.net.httpserver.HttpServer;
import io.github.neoionet.netty.mimalloc.MiByteBufAllocator;
import io.github.neoionet.netty.mimalloc.micrometer.MiByteBufAllocatorMetrics;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.binder.jvm.JvmMemoryMetrics;
import io.micrometer.core.instrument.binder.netty4.NettyAllocatorMetrics;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.util.concurrent.DefaultThreadFactory;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.SplittableRandom;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.concurrent.locks.LockSupport;

/**
 * Exposes the metrics of a {@link MiByteBufAllocator} at {@code http://localhost:9464/metrics} for Prometheus, while
 * a few threads allocate and release direct buffers.
 * <p>
 * The workload changes phase every 30 seconds (small, medium, then some large buffers), so that the segment
 * allocations, the cache and the huge memory move on the Grafana panels.
 * <p>
 * System properties: {@code metrics.port} (default 9464), {@code threads} (default 8). Half of the threads are
 * {@code FastThreadLocalThread}s, which get thread-local heaps; the others use the shared heaps.
 * <p>
 * Besides the allocator meters, it reports the bytes its live buffers hold, as {@code demo_live_bytes} with a
 * {@code kind} tag ({@code normal} or {@code huge}, by the segment a buffer of that size goes to), so that the
 * utilization of the normal segments can be queried, for example:
 * <pre>
 * sum(demo_live_bytes{kind="normal"})
 *   / sum(netty_allocator_memory_used{memory_type="direct"}
 *       - mimalloc_memory_huge_bytes{memory_type="direct"}
 *       - mimalloc_segment_cached{memory_type="direct"} * mimalloc_segment_size_bytes{memory_type="direct"})
 * </pre>
 * Buffers given a segment of their own on shared-heap lock contention are counted as {@code normal}: watch
 * {@code mimalloc_shared_heap_contention_fallbacks_total} when reading it.
 * <p>
 * Run with, for example:
 * {@code java -XX:MaxDirectMemorySize=2g
 * -cp benchmarks.jar io.github.neoionet.netty.microbenchmark.metrics.MetricsDemo}
 */
public final class MetricsDemo {

    private static final long PHASE_NANOS = TimeUnit.SECONDS.toNanos(30);
    // Buffers each thread keeps alive: a new one releases the oldest.
    private static final int WINDOW = 512;
    // Above this size a buffer gets a huge segment of its own: half of the segment size. Set in main() before the
    // threads start (Thread.start() publishes it).
    private static int hugeThreshold;

    // Bytes the workload holds in live buffers, by the kind of segment they go to: the data side of the utilization.
    private static final LongAdder LIVE_NORMAL_BYTES = new LongAdder();
    private static final LongAdder LIVE_HUGE_BYTES = new LongAdder();

    private MetricsDemo() {
    }

    public static void main(String[] args) throws Exception {
        int port = Integer.getInteger("metrics.port", 9464);
        int threads = Integer.getInteger("threads", 8);

        MiByteBufAllocator allocator = new MiByteBufAllocator();
        // The segment size in effect, whether from the default or -Dio.github.neoionet.allocator.mimalloc...
        hugeThreshold = allocator.metric().directMetric().normalSegmentSize() / 2;

        PrometheusMeterRegistry registry = new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
        // Used memory (netty_allocator_memory_used).
        new NettyAllocatorMetrics(allocator).bindTo(registry);
        // The mimalloc meters (mimalloc_*).
        new MiByteBufAllocatorMetrics(allocator).bindTo(registry);
        // Optional: JVM memory, including the direct buffer pool, to compare with the allocator's used memory.
        new JvmMemoryMetrics().bindTo(registry);
        // The bytes the workload holds (demo_live_bytes), to compare with the memory of the segments.
        Gauge.builder("demo.live", LIVE_NORMAL_BYTES, LongAdder::sum).tag("kind", "normal")
                .baseUnit("bytes").description("Bytes held in live buffers of normal segments").register(registry);
        Gauge.builder("demo.live", LIVE_HUGE_BYTES, LongAdder::sum).tag("kind", "huge")
                .baseUnit("bytes").description("Bytes held in live buffers of huge segments").register(registry);

        HttpServer server = startMetricsServer(registry, port);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> server.stop(0)));
        System.out.printf("Metrics at http://localhost:%d/metrics, %d allocating threads, huge above %d KiB%n",
                port, threads, hugeThreshold / 1024);

        ThreadFactory localHeapThreads = new DefaultThreadFactory("mi-local", true);
        for (int i = 0; i < threads; i++) {
            Runnable task = workload(allocator, i);
            Thread t = i % 2 == 0 ? localHeapThreads.newThread(task) : new Thread(task, "mi-shared-" + i);
            t.setDaemon(true);
            t.start();
        }

        Thread.currentThread().join(); // Runs until killed (Ctrl+C).
    }

    /**
     * Starts an HTTP server that answers {@code GET /metrics} with the registry in the Prometheus text format.
     */
    static HttpServer startMetricsServer(PrometheusMeterRegistry registry, int port) throws IOException {
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/metrics", exchange -> {
            byte[] body = registry.scrape().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream os = exchange.getResponseBody()) {
                os.write(body);
            }
        });
        server.start();
        return server;
    }

    private static Runnable workload(ByteBufAllocator allocator, long seed) {
        return () -> {
            SplittableRandom random = new SplittableRandom(seed);
            ByteBuf[] window = new ByteBuf[WINDOW];
            long start = System.nanoTime();
            int i = 0;
            try {
                while (!Thread.currentThread().isInterrupted()) {
                    int slot = i++ % WINDOW;
                    if (window[slot] != null) {
                        release(window[slot]);
                    }
                    int size = nextSize(random, start);
                    ByteBuf buf = allocator.directBuffer(size, size);
                    buf.setByte(0, 1); // Touch the memory.
                    liveBytes(size).add(size);
                    window[slot] = buf;
                    if ((i & 255) == 0) {
                        LockSupport.parkNanos(50_000); // Keep the CPU usage reasonable.
                    }
                }
            } finally {
                for (ByteBuf buf : window) {
                    if (buf != null) {
                        release(buf);
                    }
                }
            }
        };
    }

    private static void release(ByteBuf buf) {
        int size = buf.capacity();
        buf.release();
        liveBytes(size).add(-size);
    }

    private static LongAdder liveBytes(int size) {
        return size > hugeThreshold ? LIVE_HUGE_BYTES : LIVE_NORMAL_BYTES;
    }

    private static int nextSize(SplittableRandom random, long start) {
        long phase = (System.nanoTime() - start) / PHASE_NANOS % 3;
        if (phase == 0) {
            return 64 + random.nextInt(4 * 1024);                     // small: 64 B to 4 KiB
        }
        if (phase == 1 || random.nextInt(32) != 0) {
            return 16 * 1024 + random.nextInt(112 * 1024);            // medium: 16 KiB to 128 KiB
        }
        return 256 * 1024 + random.nextInt(4 * 1024 * 1024);          // large and huge: 256 KiB to 4.25 MiB
    }
}