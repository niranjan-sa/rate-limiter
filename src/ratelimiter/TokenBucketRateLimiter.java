package ratelimiter;

/**
 * Token Bucket Rate Limiter.
 *
 * A bucket holds up to {@code maxTokens} tokens. Tokens are added at a fixed
 * {@code refillRate} (tokens per second). Each request consumes one token.
 * If the bucket is empty the request is rejected.
 *
 * Pros: Allows controlled bursts up to the bucket capacity while enforcing
 *        a sustained average rate.
 * Cons: Requires careful tuning of bucket size and refill rate.
 */
public class TokenBucketRateLimiter implements RateLimiter {

    private final int maxTokens;
    private final double refillRatePerMillis; // tokens added per millisecond
    private double availableTokens;
    private long lastRefillTimestamp;

    /**
     * @param maxTokens       Maximum tokens the bucket can hold (burst capacity).
     * @param refillRatePerSec Tokens added per second.
     */
    public TokenBucketRateLimiter(int maxTokens, double refillRatePerSec) {
        if (maxTokens <= 0) throw new IllegalArgumentException("maxTokens must be > 0");
        if (refillRatePerSec <= 0) throw new IllegalArgumentException("refillRatePerSec must be > 0");
        this.maxTokens = maxTokens;
        this.refillRatePerMillis = refillRatePerSec / 1000.0;
        this.availableTokens = maxTokens; // start full
        this.lastRefillTimestamp = System.currentTimeMillis();
    }

    @Override
    public synchronized boolean tryAcquire() {
        refill();
        if (availableTokens >= 1.0) {
            availableTokens -= 1.0;
            return true;
        }
        return false;
    }

    private void refill() {
        long now = System.currentTimeMillis();
        long elapsed = now - lastRefillTimestamp;
        if (elapsed > 0) {
            double tokensToAdd = elapsed * refillRatePerMillis;
            availableTokens = Math.min(maxTokens, availableTokens + tokensToAdd);
            lastRefillTimestamp = now;
        }
    }

    @Override
    public String getName() {
        return "Token Bucket Rate Limiter";
    }

    @Override
    public synchronized void reset() {
        availableTokens = maxTokens;
        lastRefillTimestamp = System.currentTimeMillis();
    }

    public int getMaxTokens() {
        return maxTokens;
    }

    public double getRefillRatePerSec() {
        return refillRatePerMillis * 1000.0;
    }

    public synchronized double getAvailableTokens() {
        refill();
        return availableTokens;
    }
}
