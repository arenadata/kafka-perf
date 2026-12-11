package io.arenadata.kafka.perf.producer;

import io.arenadata.kafka.perf.generator.MessageGenerator;
import io.arenadata.kafka.perf.metrics.MetricsCollector;

import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A single producer worker. Each instance owns its own {@link Producer}
 * and key/value {@link MessageGenerator}s; workers share an atomic counter to enforce the
 * total message limit. The producer is closed cleanly (with a
 * final flush) when the run loop exits.
 */
public class PerfProducer implements Runnable {

    private final int                      id;
    private final String                   topic;
    private final Producer<byte[], byte[]> producer;
    private final MessageGenerator         keyGenerator;
    private final MessageGenerator         valueGenerator;
    private final MetricsCollector         metrics;
    private final AtomicBoolean            running;
    private final long                     numMessages;
    private final AtomicLong               messagesClaimed;

    public PerfProducer(int id, String topic,
                        Producer<byte[], byte[]> producer,
                        MessageGenerator keyGenerator,
                        MessageGenerator valueGenerator,
                        MetricsCollector metrics,
                        AtomicBoolean running,
                        long numMessages,
                        AtomicLong messagesClaimed) {
        this.id              = id;
        this.topic           = topic;
        this.producer        = producer;
        this.keyGenerator    = keyGenerator;
        this.valueGenerator  = valueGenerator;
        this.metrics         = metrics;
        this.running         = running;
        this.numMessages     = numMessages;
        this.messagesClaimed = messagesClaimed;
    }

    @Override
    public void run() {
        try {
            while (running.get() && claimMessage()) {
                byte[] key   = keyGenerator == null ? null : keyGenerator.generate();
                byte[] value = valueGenerator == null ? null : valueGenerator.generate();
                int    size  = (key == null ? 0 : key.length) + (value == null ? 0 : value.length);

                producer.send(
                    new ProducerRecord<>(topic, key, value),
                    (metadata, ex) -> {
                        if (ex == null) {
                            metrics.record(size);
                        } else {
                            System.err.printf("[Producer-%d] send error: %s%n", id, ex.getMessage());
                        }
                    }
                );
            }
        } catch (Exception e) {
            if (running.get()) {
                System.err.printf("[Producer-%d] unexpected error: %s%n", id, e.getMessage());
            }
        } finally {
            try { producer.flush(); } catch (Exception ignored) {}
            producer.close();
        }
    }

    private boolean claimMessage() {
        if (numMessages < 0) {
            return true;
        }
        while (true) {
            long claimed = messagesClaimed.get();
            if (claimed >= numMessages) {
                return false;
            }
            if (messagesClaimed.compareAndSet(claimed, claimed + 1)) {
                return true;
            }
        }
    }
}
