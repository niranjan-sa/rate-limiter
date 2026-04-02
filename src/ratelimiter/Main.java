package ratelimiter;

/**
 * Main driver that demonstrates each rate limiter algorithm in action.
 */
public class Main {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("+----------------------------------------------------------+");
        System.out.println("|           Rate Limiter Algorithms -- Demo Driver         |");
        System.out.println("+----------------------------------------------------------+\n");

        // --- 1. Fixed Window (Simple) Rate Limiter ---
        demo(new SimpleRateLimiter(5, 1000));         // 5 req / 1 sec

        // --- 2. Token Bucket Rate Limiter ---
        demo(new TokenBucketRateLimiter(10, 5));      // bucket=10, refill 5/sec

        // --- 3. Leaky Bucket Rate Limiter ---
        demo(new LeakyBucketRateLimiter(10, 5));      // capacity=10, leak 5/sec

        // --- 4. Sliding Window Log Rate Limiter ---
        demo(new SlidingWindowRateLimiter(5, 1000));  // 5 req / 1 sec

        // --- Cross-window / refill demonstration ---
        System.out.println("--- Demonstrating refill / window reset behaviour ---\n");
        demonstrateRefill();
    }

    /**
     * Sends 15 rapid-fire requests and prints accept/reject for each.
     */
    private static void demo(RateLimiter limiter) {
        System.out.println("-- " + limiter.getName() + " --");
        int accepted = 0, rejected = 0;

        for (int i = 1; i <= 15; i++) {
            boolean allowed = limiter.tryAcquire();
            if (allowed) accepted++; else rejected++;
            System.out.printf("  Request %2d -> %s%n", i, allowed ? "ALLOWED" : "REJECTED");
        }
        System.out.printf("  Summary: %d allowed, %d rejected out of 15%n%n", accepted, rejected);
    }

    /**
     * Shows that after waiting for token replenishment / window reset,
     * previously rejected requests start succeeding again.
     */
    private static void demonstrateRefill() throws InterruptedException {
        RateLimiter[] limiters = {
            new SimpleRateLimiter(3, 500),
            new TokenBucketRateLimiter(3, 6),
            new LeakyBucketRateLimiter(3, 6),
            new SlidingWindowRateLimiter(3, 500),
        };

        for (RateLimiter limiter : limiters) {
            System.out.println("-- " + limiter.getName() + " (refill test) --");

            // Exhaust the limiter
            int exhaustCount = 0;
            while (limiter.tryAcquire()) exhaustCount++;
            System.out.printf("  Exhausted after %d requests.%n", exhaustCount);

            // Should be rejected now
            System.out.println("  Immediate retry -> " + (limiter.tryAcquire() ? "ALLOWED" : "REJECTED"));

            // Wait for replenishment
            System.out.println("  Waiting 600ms for replenishment...");
            Thread.sleep(600);

            boolean afterWait = limiter.tryAcquire();
            System.out.println("  After wait -> " + (afterWait ? "ALLOWED" : "REJECTED"));
            System.out.println();
        }
    }
}
