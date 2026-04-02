package ratelimiter;

import java.util.concurrent.ConcurrentLinkedDeque;

/**
 * Sliding Window Log Rate Limiter.
 *
 * Maintains a log of timestamps for each request. When a new request arrives,
 * expired entries (older than the window) are evicted, and the request is
 * allowed only if the remaining count is below the limit.
 *
 * Pros: Precise — no boundary-burst problem of the fixed window approach.
 * Cons: Higher memory usage (stores a timestamp per request within the window).
 */
public class SlidingWindowRateLimiter implements RateLimiter {

    private final int maxRequests;
    private final long windowSizeMillis;
    private final ConcurrentLinkedDeque<Long> requestLog = new ConcurrentLinkedDeque<>();

    /**
     * @param maxRequests     Maximum requests allowed within the sliding window.
     * @param windowSizeMillis Size of the sliding window in milliseconds.
     */
    public SlidingWindowRateLimiter(int maxRequests, long windowSizeMillis) {
        if (maxRequests <= 0) throw new IllegalArgumentException("maxRequests must be > 0");
        if (windowSizeMillis <= 0) throw new IllegalArgumentException("windowSizeMillis must be > 0");
        this.maxRequests = maxRequests;
        this.windowSizeMillis = windowSizeMillis;
    }

    @Override
    public synchronized boolean tryAcquire() {
        long now = System.currentTimeMillis();
        long windowStart = now - windowSizeMillis;

        // Evict expired entries
        while (!requestLog.isEmpty() && requestLog.peekFirst() <= windowStart) {
            requestLog.pollFirst();
        }

        if (requestLog.size() < maxRequests) {
            requestLog.addLast(now);
            return true;
        }
        return false;
    }

    @Override
    public String getName() {
        return "Sliding Window Log Rate Limiter";
    }

    @Override
    public synchronized void reset() {
        requestLog.clear();
    }

    public int getMaxRequests() {
        return maxRequests;
    }

    public long getWindowSizeMillis() {
        return windowSizeMillis;
    }
}
