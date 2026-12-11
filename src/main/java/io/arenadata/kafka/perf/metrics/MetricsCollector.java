package io.arenadata.kafka.perf.metrics;

import java.util.concurrent.atomic.AtomicLong;

/**
 * Thread-safe metrics collector that tracks message and byte throughput.
 *
 * Two independent windows are maintained:
 *   - A sliding "reporting window" that resets each time {@link #printWindowStats()} is called.
 *   - A cumulative total used by {@link #printTotalStats()} at end-of-test.
 */
public class MetricsCollector {

    private final String     label;
    private final long       startTimeMs;

    private final AtomicLong totalMessages  = new AtomicLong(0);
    private final AtomicLong totalBytes     = new AtomicLong(0);
    private final AtomicLong windowMessages = new AtomicLong(0);
    private final AtomicLong windowBytes    = new AtomicLong(0);

    private volatile long windowStartMs;

    public MetricsCollector(String label) {
        this.label        = label;
        this.startTimeMs  = System.currentTimeMillis();
        this.windowStartMs = startTimeMs;
    }

    /**
     * Record one successfully processed message.
     *
     * @param bytes serialised bytes attributed to the processed message
     */
    public void record(long bytes) {
        totalMessages.incrementAndGet();
        totalBytes.addAndGet(bytes);
        windowMessages.incrementAndGet();
        windowBytes.addAndGet(bytes);
    }

    /**
     * Print throughput for the current reporting window and reset the window counters.
     * Safe to call from a single scheduled thread while {@link #record} is called from
     * multiple worker threads.
     */
    public void printWindowStats() {
        long now       = System.currentTimeMillis();
        long elapsedMs = now - windowStartMs;
        long msgs      = windowMessages.getAndSet(0);
        long bytes     = windowBytes.getAndSet(0);
        windowStartMs  = now;

        if (elapsedMs == 0 || msgs == 0) return;

        double msgPerSec = msgs  * 1_000.0 / elapsedMs;
        double mbPerSec  = bytes * 1_000.0 / elapsedMs / 1_048_576.0;

        System.out.printf("  [%-8s]  %10.1f msg/s  |  %8.3f MB/s%n",
            label, msgPerSec, mbPerSec);
    }

    /** Print overall averages since the collector was created. */
    public void printTotalStats() {
        long totalMs = System.currentTimeMillis() - startTimeMs;
        long msgs    = totalMessages.get();
        long bytes   = totalBytes.get();

        if (totalMs == 0) return;

        double msgPerSec = msgs  * 1_000.0 / totalMs;
        double mbPerSec  = bytes * 1_000.0 / totalMs / 1_048_576.0;

        System.out.printf("  [%-8s]  total %,d msgs  |  avg %.1f msg/s  |  %.3f MB/s%n",
            label, msgs, msgPerSec, mbPerSec);
    }

    public long getTotalMessages() { return totalMessages.get(); }
    public long getTotalBytes()    { return totalBytes.get(); }
}
