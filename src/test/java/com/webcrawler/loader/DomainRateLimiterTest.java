package com.webcrawler.loader;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class DomainRateLimiterTest {

    @Test
    void enforcesBaseIntervalAndCrawlDelayMaxPerDomain() {
        assertEquals(500L, DomainRateLimiter.DEFAULT_BASE_INTERVAL_MS);

        DomainRateLimiter limiter = new DomainRateLimiter(80L);
        String url1 = "http://site-a.example/page1";
        String url2 = "http://site-a.example/page2";
        String otherDomainUrl = "http://site-b.example/page1";

        long startNanos = System.nanoTime();
        limiter.acquire(url1, 0L);
        limiter.acquire(otherDomainUrl, 0L);
        long afterFirstAcquireMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertTrue(afterFirstAcquireMs < 60L, "First acquire per domain should be immediate, took " + afterFirstAcquireMs + " ms");

        limiter.acquire(url2, 20L);
        long afterSecondAcquireMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        assertTrue(afterSecondAcquireMs >= 80L, "Expected >= 80 ms wait, got " + afterSecondAcquireMs + " ms");

        DomainRateLimiter crawlDelayLimiter = new DomainRateLimiter(50L);
        long t0 = System.nanoTime();
        crawlDelayLimiter.acquire("http://slow-site.example/1", 150L);
        crawlDelayLimiter.acquire("http://slow-site.example/2", 150L);
        long crawlDelayElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertTrue(crawlDelayElapsedMs >= 150L, "Expected >= 150 ms crawl delay, got " + crawlDelayElapsedMs + " ms");
    }

    @Test
    void withoutCrawlDelayBaseIntervalAppliesToEachNodeSeparately() throws Exception {
        long baseIntervalMs = 60L;
        int workers = 3;

        DomainRateLimiter clampCheck = new DomainRateLimiter(baseIntervalMs);
        clampCheck.setActiveWorkersCount(0);
        assertEquals(1, clampCheck.getActiveWorkersCount());

        DomainRateLimiter single = new DomainRateLimiter(baseIntervalMs);
        single.setActiveWorkersCount(workers);
        assertEquals(baseIntervalMs, single.computeEffectiveIntervalMs(0L));
        long t0 = System.nanoTime();
        single.acquire("https://example.com/1", 0L);
        single.acquire("https://example.com/2", 0L);
        single.acquire("https://example.com/3", 0L);
        long sequentialElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertTrue(sequentialElapsedMs >= 120L,
                "3 requests with 60 ms base interval must take >= 120 ms, took " + sequentialElapsedMs + " ms");
        assertTrue(sequentialElapsedMs < 300L,
                "Base interval must not be scaled by active nodes, took " + sequentialElapsedMs + " ms");

        List<Long> durations = runNodesInParallel(baseIntervalMs, workers, 0L);
        for (long durationMs : durations) {
            assertTrue(durationMs >= 120L, "Node must keep its own base interval, took " + durationMs + " ms");
            assertTrue(durationMs < 300L, "Node must not wait for other nodes, took " + durationMs + " ms");
        }
    }

    @Test
    void withCrawlDelayIntervalIsScaledByActiveNodesSoTotalRateDoesNotGrow() throws Exception {
        long baseIntervalMs = 20L;
        long crawlDelayMs = 60L;
        int workers = 3;

        DomainRateLimiter single = new DomainRateLimiter(baseIntervalMs);
        single.setActiveWorkersCount(workers);
        assertEquals(180L, single.computeEffectiveIntervalMs(crawlDelayMs));
        assertEquals(baseIntervalMs, single.computeEffectiveIntervalMs(5L));
        long t0 = System.nanoTime();
        single.acquire("https://example.com/1", crawlDelayMs);
        single.acquire("https://example.com/2", crawlDelayMs);
        single.acquire("https://example.com/3", crawlDelayMs);
        long sequentialElapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
        assertTrue(sequentialElapsedMs >= 360L,
                "3 requests with crawl-delay 60 ms and 3 nodes must take >= 360 ms, took " + sequentialElapsedMs + " ms");

        List<Long> durations = runNodesInParallel(baseIntervalMs, workers, crawlDelayMs);
        for (long durationMs : durations) {
            assertTrue(durationMs >= 360L,
                    "Node with scaled crawl-delay must take >= 360 ms for 3 requests, took " + durationMs + " ms");
        }
    }

    private static List<Long> runNodesInParallel(long baseIntervalMs, int workers, long crawlDelayMs)
            throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(workers);
        try {
            CountDownLatch startGate = new CountDownLatch(1);
            List<Future<Long>> futures = new ArrayList<>();
            for (int w = 0; w < workers; w++) {
                DomainRateLimiter nodeLimiter = new DomainRateLimiter(baseIntervalMs);
                nodeLimiter.setActiveWorkersCount(workers);
                futures.add(pool.submit(() -> {
                    startGate.await();
                    long nodeStart = System.nanoTime();
                    for (int r = 0; r < 3; r++) {
                        nodeLimiter.acquire("https://shared-target.example/p" + r, crawlDelayMs);
                    }
                    return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - nodeStart);
                }));
            }
            startGate.countDown();
            List<Long> durations = new ArrayList<>();
            for (Future<Long> future : futures) {
                durations.add(future.get(5, TimeUnit.SECONDS));
            }
            return durations;
        } finally {
            pool.shutdownNow();
        }
    }
}
