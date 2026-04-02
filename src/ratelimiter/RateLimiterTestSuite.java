package ratelimiter;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Comprehensive test suite for all rate limiter implementations.
 *
 * Covers:
 *   1. Basic correctness — single-threaded allow / reject
 *   2. Window / refill recovery
 *   3. Multi-threaded correctness (no over-admission)
 *   4. Throughput benchmark under contention
 *
 * Run with:  javac ratelimiter/*.java && java ratelimiter.RateLimiterTestSuite
 */
public class RateLimiterTestSuite {

    private static int passed = 0;
    private static int failed = 0;

    // ───────────────────────────── helpers ─────────────────────────────

    private static void assertCondition(String testName, boolean condition) {
        if (condition) {
            passed++;
            System.out.println("  [PASS] " + testName);
        } else {
            failed++;
            System.out.println("  [FAIL] " + testName);
        }
    }

    private static void section(String title) {
        System.out.println("\n=== " + title + " ===");
    }

    private static String repeat(String s, int count) {
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < count; i++) sb.append(s);
        return sb.toString();
    }

    // ──────────────────── 1. Basic correctness tests ────────────────────

    private static void testSimpleRateLimiter_basic() {
        section("SimpleRateLimiter — basic correctness");
        SimpleRateLimiter rl = new SimpleRateLimiter(5, 1000);

        for (int i = 0; i < 5; i++) {
            assertCondition("Request " + (i + 1) + " allowed", rl.tryAcquire());
        }
        assertCondition("Request 6 rejected", !rl.tryAcquire());
        assertCondition("Request 7 rejected", !rl.tryAcquire());
    }

    private static void testTokenBucket_basic() {
        section("TokenBucketRateLimiter — basic correctness");
        TokenBucketRateLimiter rl = new TokenBucketRateLimiter(5, 10);

        for (int i = 0; i < 5; i++) {
            assertCondition("Token " + (i + 1) + " consumed", rl.tryAcquire());
        }
        assertCondition("Token 6 rejected (bucket empty)", !rl.tryAcquire());
    }

    private static void testLeakyBucket_basic() {
        section("LeakyBucketRateLimiter — basic correctness");
        LeakyBucketRateLimiter rl = new LeakyBucketRateLimiter(5, 10);

        for (int i = 0; i < 5; i++) {
            assertCondition("Request " + (i + 1) + " enqueued", rl.tryAcquire());
        }
        assertCondition("Request 6 rejected (bucket full)", !rl.tryAcquire());
    }

    private static void testSlidingWindow_basic() {
        section("SlidingWindowRateLimiter — basic correctness");
        SlidingWindowRateLimiter rl = new SlidingWindowRateLimiter(5, 1000);

        for (int i = 0; i < 5; i++) {
            assertCondition("Request " + (i + 1) + " allowed", rl.tryAcquire());
        }
        assertCondition("Request 6 rejected", !rl.tryAcquire());
    }

    // ──────────────────── 2. Recovery / refill tests ────────────────────

    private static void testSimpleRateLimiter_recovery() throws InterruptedException {
        section("SimpleRateLimiter — window recovery");
        SimpleRateLimiter rl = new SimpleRateLimiter(3, 300);

        for (int i = 0; i < 3; i++) rl.tryAcquire();
        assertCondition("Exhausted — next rejected", !rl.tryAcquire());

        Thread.sleep(350);
        assertCondition("After window reset — allowed", rl.tryAcquire());
    }

    private static void testTokenBucket_refill() throws InterruptedException {
        section("TokenBucketRateLimiter — refill recovery");
        TokenBucketRateLimiter rl = new TokenBucketRateLimiter(3, 10); // 10/sec = 1/100ms

        for (int i = 0; i < 3; i++) rl.tryAcquire();
        assertCondition("Exhausted — next rejected", !rl.tryAcquire());

        Thread.sleep(250); // should refill ~2.5 tokens
        assertCondition("After 250ms — allowed (tokens refilled)", rl.tryAcquire());
    }

    private static void testLeakyBucket_drain() throws InterruptedException {
        section("LeakyBucketRateLimiter — drain recovery");
        LeakyBucketRateLimiter rl = new LeakyBucketRateLimiter(3, 10); // leak 10/sec

        for (int i = 0; i < 3; i++) rl.tryAcquire();
        assertCondition("Exhausted — next rejected", !rl.tryAcquire());

        Thread.sleep(350); // should leak ~3.5 requests
        assertCondition("After 350ms drain — allowed", rl.tryAcquire());
    }

    private static void testSlidingWindow_recovery() throws InterruptedException {
        section("SlidingWindowRateLimiter — sliding window recovery");
        SlidingWindowRateLimiter rl = new SlidingWindowRateLimiter(3, 300);

        for (int i = 0; i < 3; i++) rl.tryAcquire();
        assertCondition("Exhausted — next rejected", !rl.tryAcquire());

        Thread.sleep(350);
        assertCondition("After window slides — allowed", rl.tryAcquire());
    }

    // ────────── 3. Multi-threaded correctness (no over-admission) ──────────

    private static void testConcurrentCorrectness(RateLimiter limiter, int limit,
                                                   int threadCount, int requestsPerThread)
            throws InterruptedException {
        section(limiter.getName() + " — concurrent correctness (" +
                threadCount + " threads × " + requestsPerThread + " requests)");

        limiter.reset();
        AtomicInteger totalAllowed = new AtomicInteger(0);
        CyclicBarrier barrier = new CyclicBarrier(threadCount);
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < threadCount; t++) {
            futures.add(executor.submit(() -> {
                try { barrier.await(); } catch (Exception ignored) {}
                for (int r = 0; r < requestsPerThread; r++) {
                    if (limiter.tryAcquire()) {
                        totalAllowed.incrementAndGet();
                    }
                }
            }));
        }

        for (Future<?> f : futures) {
            try { f.get(5, TimeUnit.SECONDS); } catch (Exception e) {
                System.out.println("  [WARN] Thread did not complete: " + e.getMessage());
            }
        }
        executor.shutdown();

        int allowed = totalAllowed.get();
        System.out.printf("  Total allowed: %d (limit: %d)%n", allowed, limit);
        assertCondition("No over-admission (allowed <= limit)", allowed <= limit);
    }

    // ────────────────── 4. Throughput benchmark ──────────────────

    private static void benchmark(RateLimiter limiter, int threadCount, int totalRequests)
            throws InterruptedException {
        limiter.reset();
        int requestsPerThread = totalRequests / threadCount;
        AtomicInteger allowed = new AtomicInteger(0);
        AtomicInteger rejected = new AtomicInteger(0);

        CyclicBarrier barrier = new CyclicBarrier(threadCount);
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        long startTime = System.nanoTime();

        List<Future<?>> futures = new ArrayList<>();
        for (int t = 0; t < threadCount; t++) {
            futures.add(executor.submit(() -> {
                try { barrier.await(); } catch (Exception ignored) {}
                for (int r = 0; r < requestsPerThread; r++) {
                    if (limiter.tryAcquire()) {
                        allowed.incrementAndGet();
                    } else {
                        rejected.incrementAndGet();
                    }
                }
            }));
        }

        for (Future<?> f : futures) {
            try { f.get(10, TimeUnit.SECONDS); } catch (Exception e) {
                System.out.println("  [WARN] " + e.getMessage());
            }
        }
        executor.shutdown();

        long elapsedNs = System.nanoTime() - startTime;
        double elapsedMs = elapsedNs / 1_000_000.0;
        double throughput = totalRequests / (elapsedMs / 1000.0);

        System.out.printf("  %-38s | %,8d allowed | %,8d rejected | %8.2f ms | %,.0f req/s%n",
                limiter.getName(), allowed.get(), rejected.get(), elapsedMs, throughput);
    }

    // ──────────────── 5. Edge-case tests ────────────────

    private static void testResetBehavior() {
        section("Reset behaviour across all limiters");

        RateLimiter[] limiters = {
            new SimpleRateLimiter(2, 1000),
            new TokenBucketRateLimiter(2, 10),
            new LeakyBucketRateLimiter(2, 10),
            new SlidingWindowRateLimiter(2, 1000),
        };

        for (RateLimiter rl : limiters) {
            rl.tryAcquire();
            rl.tryAcquire();
            assertCondition(rl.getName() + " exhausted", !rl.tryAcquire());
            rl.reset();
            assertCondition(rl.getName() + " allows after reset", rl.tryAcquire());
        }
    }

    private static void testSingleCapacity() {
        section("Single-capacity limiters (edge case)");

        RateLimiter[] limiters = {
            new SimpleRateLimiter(1, 1000),
            new TokenBucketRateLimiter(1, 10),
            new LeakyBucketRateLimiter(1, 10),
            new SlidingWindowRateLimiter(1, 1000),
        };

        for (RateLimiter rl : limiters) {
            assertCondition(rl.getName() + " first request allowed", rl.tryAcquire());
            assertCondition(rl.getName() + " second request rejected", !rl.tryAcquire());
        }
    }

    private static void testInvalidParameters() {
        section("Invalid constructor parameters");

        try { new SimpleRateLimiter(0, 1000); assertCondition("SimpleRL(0,...) should throw", false); }
        catch (IllegalArgumentException e) { assertCondition("SimpleRL(0,...) throws IAE", true); }

        try { new TokenBucketRateLimiter(-1, 10); assertCondition("TokenBucket(-1,...) should throw", false); }
        catch (IllegalArgumentException e) { assertCondition("TokenBucket(-1,...) throws IAE", true); }

        try { new LeakyBucketRateLimiter(5, 0); assertCondition("LeakyBucket(...,0) should throw", false); }
        catch (IllegalArgumentException e) { assertCondition("LeakyBucket(...,0) throws IAE", true); }

        try { new SlidingWindowRateLimiter(5, -100); assertCondition("SlidingWindow(...,-100) should throw", false); }
        catch (IllegalArgumentException e) { assertCondition("SlidingWindow(...,-100) throws IAE", true); }
    }

    // ============================== MAIN ==============================

    public static void main(String[] args) throws InterruptedException {

        System.out.println("+----------------------------------------------------------+");
        System.out.println("|    Rate Limiter -- Comprehensive Test Suite & Benchmark  |");
        System.out.println("+----------------------------------------------------------+");

        // ── Part 1: Basic correctness ──
        testSimpleRateLimiter_basic();
        testTokenBucket_basic();
        testLeakyBucket_basic();
        testSlidingWindow_basic();

        // ── Part 2: Recovery / refill ──
        testSimpleRateLimiter_recovery();
        testTokenBucket_refill();
        testLeakyBucket_drain();
        testSlidingWindow_recovery();

        // ── Part 3: Edge cases ──
        testResetBehavior();
        testSingleCapacity();
        testInvalidParameters();

        // ── Part 4: Multi-threaded correctness ──
        // These use a large window so no refill happens during the test
        testConcurrentCorrectness(new SimpleRateLimiter(100, 60_000), 100, 10, 50);
        testConcurrentCorrectness(new TokenBucketRateLimiter(100, 0.001), 100, 10, 50);
        testConcurrentCorrectness(new LeakyBucketRateLimiter(100, 0.001), 100, 10, 50);
        testConcurrentCorrectness(new SlidingWindowRateLimiter(100, 60_000), 100, 10, 50);

        // Higher contention
        testConcurrentCorrectness(new SimpleRateLimiter(500, 60_000), 500, 50, 100);
        testConcurrentCorrectness(new TokenBucketRateLimiter(500, 0.001), 500, 50, 100);
        testConcurrentCorrectness(new LeakyBucketRateLimiter(500, 0.001), 500, 50, 100);
        testConcurrentCorrectness(new SlidingWindowRateLimiter(500, 60_000), 500, 50, 100);

        // ── Part 5: Throughput benchmark ──
        // Note: SlidingWindow stores a timestamp per request, so it uses a smaller
        //       dataset to avoid excessive memory/time overhead.
        section("Throughput Benchmark (8 threads, 1,000,000 total requests)");
        System.out.println("  " + repeat("-", 100));
        // Use generous limits so we mostly measure lock-contention overhead
        benchmark(new SimpleRateLimiter(1_000_000, 60_000), 8, 1_000_000);
        benchmark(new TokenBucketRateLimiter(1_000_000, 1_000_000), 8, 1_000_000);
        benchmark(new LeakyBucketRateLimiter(1_000_000, 1_000_000), 8, 1_000_000);
        System.out.println("  " + repeat("-", 100));

        section("Throughput Benchmark -- SlidingWindow (8 threads, 100,000 total requests)");
        System.out.println("  " + repeat("-", 100));
        benchmark(new SlidingWindowRateLimiter(100_000, 60_000), 8, 100_000);
        System.out.println("  " + repeat("-", 100));

        section("Throughput Benchmark -- high rejection (limit=100, 8 threads, 1,000,000 requests)");
        System.out.println("  " + repeat("-", 100));
        benchmark(new SimpleRateLimiter(100, 60_000), 8, 1_000_000);
        benchmark(new TokenBucketRateLimiter(100, 0.001), 8, 1_000_000);
        benchmark(new LeakyBucketRateLimiter(100, 0.001), 8, 1_000_000);
        benchmark(new SlidingWindowRateLimiter(100, 60_000), 8, 1_000_000);
        System.out.println("  " + repeat("-", 100));

        // ── Summary ──
        System.out.println("\n==========================================");
        System.out.printf("  RESULTS:  %d passed,  %d failed%n", passed, failed);
        System.out.println("==========================================\n");

        if (failed > 0) {
            System.exit(1);
        }
    }
}
