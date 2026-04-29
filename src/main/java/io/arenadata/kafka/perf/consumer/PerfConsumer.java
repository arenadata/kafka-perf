package io.arenadata.kafka.perf.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;

import io.arenadata.kafka.perf.metrics.MetricsCollector;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A single consumer worker.  Each instance owns its own {@link KafkaConsumer}.
 * {@link #stop()} is thread-safe and uses {@code wakeup()} to interrupt any
 * blocking {@code poll()} call immediately.
 *
 * <p>When {@code autoStop} is {@code true} the worker monitors end offsets and
 * signals shutdown (via the shared {@code running} flag) as soon as all
 * assigned partitions have been fully consumed.  This is intended for
 * consumer-only mode where no producer is adding new messages.
 */
public class PerfConsumer implements Runnable {

    /** Number of consecutive empty polls before checking end offsets. */
    private static final int EMPTY_POLL_THRESHOLD = 3;

    private final int                          id;
    private final String                       topic;
    private final KafkaConsumer<String,String> consumer;
    private final MetricsCollector             metrics;
    private final AtomicBoolean                running;
    private final boolean                      autoStop;

    public PerfConsumer(int id, String topic,
                        KafkaConsumer<String, String> consumer,
                        MetricsCollector metrics,
                        AtomicBoolean running,
                        boolean autoStop) {
        this.id       = id;
        this.topic    = topic;
        this.consumer = consumer;
        this.metrics  = metrics;
        this.running  = running;
        this.autoStop = autoStop;
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(Collections.singletonList(topic));

            int emptyPolls = 0;
            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));

                if (records.isEmpty()) {
                    if (autoStop && ++emptyPolls >= EMPTY_POLL_THRESHOLD && hasReachedEnd()) {
                        System.out.printf("[Consumer-%d] reached end of topic – signalling shutdown%n", id);
                        running.set(false);
                        break;
                    }
                } else {
                    emptyPolls = 0;
                    records.forEach(r -> {
                        int size = Math.max(0, r.serializedValueSize());
                        metrics.record(size);
                    });
                }
            }
        } catch (WakeupException e) {
            // expected during shutdown – do nothing
        } catch (Exception e) {
            if (running.get()) {
                System.err.printf("[Consumer-%d] unexpected error: %s%n", id, e.getMessage());
            }
        } finally {
            consumer.close();
        }
    }

    /**
     * Signal this consumer to stop.  May be called from any thread.
     * {@code wakeup()} is the only KafkaConsumer method that is thread-safe.
     */
    public void stop() {
        consumer.wakeup();
    }

    /**
     * Returns {@code true} when all assigned partitions have been consumed up
     * to their current end offset.  Must be called from the consumer thread.
     */
    private boolean hasReachedEnd() {
        Set<TopicPartition> assignment = consumer.assignment();
        if (assignment.isEmpty()) {
            return false;
        }
        Map<TopicPartition, Long> endOffsets = consumer.endOffsets(assignment);
        for (TopicPartition tp : assignment) {
            long end = endOffsets.getOrDefault(tp, Long.MAX_VALUE);
            if (consumer.position(tp) < end) {
                return false;
            }
        }
        return true;
    }
}
