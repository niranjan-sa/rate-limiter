package ratelimiter;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Fixed Window Rate Limiter.
 *
 * Divides time into fixed windows of a given duration and allows a maximum
 * number of requests per window. When the window expires, the counter resets.
 *
 * Pros: Simple, low memory footprint.
 * Cons: Burst traffic at window boundaries (a client can send 2x the limit
 *        across two adjacent windows).
 */
public class SimpleRateLimiter implements RateLimiter {

    private final int maxRequests;
    private final long windowSizeMillis;

    private final AtomicInteger counter = new AtomicInteger(0);
    private final AtomicLong windowStart = new AtomicLong(System.currentTimeMillis());

    /**
     * @param maxRequests     Maximum number of requests allowed per window.
     * @param windowSizeMillis Duration of each window in milliseconds.
     */
    public SimpleRateLimiter(int maxRequests, long windowSizeMillis) {
        if (maxRequests <= 0) throw new IllegalArgumentException("maxRequests must be > 0");
        if (windowSizeMillis <= 0) throw new IllegalArgumentException("windowSizeMillis must be > 0");
        this.maxRequests = maxRequests;
        this.windowSizeMillis = windowSizeMillis;
    }

    @Override
    public synchronized boolean tryAcquire() {
        long now = System.currentTimeMillis();
        long currentWindowStart = windowStart.get();

        // Check if current window has expired
        if (now - currentWindowStart >= windowSizeMillis) {
            counter.set(0);
            windowStart.set(now);
        }

        if (counter.get() < maxRequests) {
            counter.incrementAndGet();
            return true;
        }
        return false;
    }

    @Override
    public String getName() {
        return "Fixed Window (Simple) Rate Limiter";
    }

    @Override
    public synchronized void reset() {
        counter.set(0);
        windowStart.set(System.currentTimeMillis());
    }

    public int getMaxRequests() {
        return maxRequests;
    }

    public long getWindowSizeMillis() {
        return windowSizeMillis;
    }
}
