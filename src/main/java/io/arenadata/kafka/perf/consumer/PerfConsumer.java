package io.arenadata.kafka.perf.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;

import io.arenadata.kafka.perf.metrics.MetricsCollector;

import java.time.Duration;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A single consumer worker.  Each instance owns its own {@link KafkaConsumer}.
 * {@link #stop()} is thread-safe and uses {@code wakeup()} to interrupt any
 * blocking {@code poll()} call immediately.
 */
public class PerfConsumer implements Runnable {

    private final int                          id;
    private final String                       topic;
    private final KafkaConsumer<String,String> consumer;
    private final MetricsCollector             metrics;
    private final AtomicBoolean                running;

    public PerfConsumer(int id, String topic,
                        KafkaConsumer<String, String> consumer,
                        MetricsCollector metrics,
                        AtomicBoolean running) {
        this.id       = id;
        this.topic    = topic;
        this.consumer = consumer;
        this.metrics  = metrics;
        this.running  = running;
    }

    @Override
    public void run() {
        try {
            consumer.subscribe(Collections.singletonList(topic));

            while (running.get()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                records.forEach(r -> {
                    int size = Math.max(0, r.serializedValueSize());
                    metrics.record(size);
                });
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
}
