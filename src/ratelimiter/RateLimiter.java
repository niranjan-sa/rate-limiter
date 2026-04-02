package ratelimiter;

/**
 * Common interface for all rate limiter implementations.
 */
public interface RateLimiter {

    /**
     * Attempts to acquire a permit.
     * @return true if the request is allowed, false if rate-limited.
     */
    boolean tryAcquire();

    /**
     * Returns the name/type of this rate limiter algorithm.
     */
    String getName();

    /**
     * Resets the rate limiter to its initial state.
     */
    void reset();
}
