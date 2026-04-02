package ratelimiter;

import java.util.LinkedList;
import java.util.Queue;

/**
 * Leaky Bucket Rate Limiter.
 *
 * Requests enter a FIFO queue (the "bucket") of fixed capacity. The bucket
 * "leaks" (processes) requests at a constant rate. If the bucket is full when
 * a new request arrives, the request is rejected.
 *
 * This implementation models the leaky bucket as a counter: incoming requests
 * increment the water level, and water drains at a fixed leak rate over time.
 *
 * Pros: Smooths out bursty traffic into a steady output rate.
 * Cons: Does not allow any bursts — even short ones. Old requests may
 *        experience higher latency.
 */
public class LeakyBucketRateLimiter implements RateLimiter {

    private final int bucketCapacity;
    private final double leakRatePerMillis; // requests leaked per millisecond
    private double waterLevel; // current number of requests in the bucket
    private long lastLeakTimestamp;

    /**
     * @param bucketCapacity Maximum number of requests the bucket can hold.
     * @param leakRatePerSec Number of requests that leak (are processed) per second.
     */
    public LeakyBucketRateLimiter(int bucketCapacity, double leakRatePerSec) {
        if (bucketCapacity <= 0) throw new IllegalArgumentException("bucketCapacity must be > 0");
        if (leakRatePerSec <= 0) throw new IllegalArgumentException("leakRatePerSec must be > 0");
        this.bucketCapacity = bucketCapacity;
        this.leakRatePerMillis = leakRatePerSec / 1000.0;
        this.waterLevel = 0;
        this.lastLeakTimestamp = System.currentTimeMillis();
    }

    @Override
    public synchronized boolean tryAcquire() {
        leak();

        if (waterLevel + 1.0 <= bucketCapacity) {
            waterLevel += 1.0;
            return true;
        }
        return false; // bucket is full — reject
    }

    private void leak() {
        long now = System.currentTimeMillis();
        long elapsed = now - lastLeakTimestamp;
        if (elapsed > 0) {
            double leaked = elapsed * leakRatePerMillis;
            waterLevel = Math.max(0, waterLevel - leaked);
            lastLeakTimestamp = now;
        }
    }

    @Override
    public String getName() {
        return "Leaky Bucket Rate Limiter";
    }

    @Override
    public synchronized void reset() {
        waterLevel = 0;
        lastLeakTimestamp = System.currentTimeMillis();
    }

    public int getBucketCapacity() {
        return bucketCapacity;
    }

    public double getLeakRatePerSec() {
        return leakRatePerMillis * 1000.0;
    }

    public synchronized double getCurrentWaterLevel() {
        leak();
        return waterLevel;
    }
}
