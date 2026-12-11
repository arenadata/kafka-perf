package io.arenadata.kafka.perf.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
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
import java.util.concurrent.atomic.AtomicLong;

/**
 * A single consumer worker.  Each instance owns its own {@link KafkaConsumer}.
 * {@link #stop()} is thread-safe and uses {@code wakeup()} to interrupt any
 * blocking {@code poll()} call immediately.
 *
 * <p>When {@code autoStop} is {@code true} the worker monitors end offsets and
 * signals shutdown (via the shared {@code running} flag) as soon as all
 * assigned partitions have been fully consumed.  This is intended for
 * consumer-only mode where no producer is adding new messages.
 *
 * <p>When {@code pauseMs} is greater than zero the worker sleeps for that long
 * after every consumed record, emulating the time it takes to process a
 * message.  This artificially slows the consumer down so that consumer lag
 * can be emulated.  The sleep is split into short slices and checks the
 * {@code running} flag, so shutdown is not delayed by a long pause.
 */
public class PerfConsumer implements Runnable {

    /** Number of consecutive empty polls before checking end offsets. */
    private static final int EMPTY_POLL_THRESHOLD = 3;
    /** Upper bound of a single sleep slice, so a long pause stays responsive to stop(). */
    private static final long PAUSE_SLICE_MS = 100;

    private final int                          id;
    private final String                       topic;
    private final KafkaConsumer<String,String> consumer;
    private final MetricsCollector             metrics;
    private final AtomicBoolean                running;
    private final boolean                      autoStop;
    private final long                         pauseMs;
    private final long                         numMessages;
    private final AtomicLong                   messagesConsumed;

    public PerfConsumer(int id, String topic,
                        KafkaConsumer<String, String> consumer,
                        MetricsCollector metrics,
                        AtomicBoolean running,
                        boolean autoStop,
                        long pauseMs,
                        long numMessages,
                        AtomicLong messagesConsumed) {
        this.id              = id;
        this.topic           = topic;
        this.consumer        = consumer;
        this.metrics         = metrics;
        this.running         = running;
        this.autoStop        = autoStop;
        this.pauseMs         = pauseMs;
        this.numMessages      = numMessages;
        this.messagesConsumed = messagesConsumed;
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
                    for (ConsumerRecord<String, String> r : records) {
                        if (!running.get()) {
                            break;
                        }
                        if (!claimMessage()) {
                            running.set(false);
                            break;
                        }
                        int size = Math.max(0, r.serializedValueSize());
                        metrics.record(size);
                        pause();
                    }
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

    private boolean claimMessage() {
        if (numMessages < 0) {
            return true;
        }
        while (true) {
            long consumed = messagesConsumed.get();
            if (consumed >= numMessages) {
                return false;
            }
            if (messagesConsumed.compareAndSet(consumed, consumed + 1)) {
                if (consumed + 1 == numMessages) {
                    running.set(false);
                }
                return true;
            }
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
     * Sleep for {@code pauseMs} to emulate processing a single message,
     * waking up early if the test is stopped.
     */
    private void pause() throws InterruptedException {
        if (pauseMs <= 0) {
            return;
        }
        long deadline = System.currentTimeMillis() + pauseMs;
        long remaining;
        while (running.get() && (remaining = deadline - System.currentTimeMillis()) > 0) {
            Thread.sleep(Math.min(remaining, PAUSE_SLICE_MS));
        }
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
