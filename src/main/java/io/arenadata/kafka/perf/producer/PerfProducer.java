package io.arenadata.kafka.perf.producer;

import io.arenadata.kafka.perf.generator.MessageGenerator;
import io.arenadata.kafka.perf.metrics.MetricsCollector;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

/**
 * A single producer worker. Each instance owns its own {@link KafkaProducer}
 * and {@link MessageGenerator}; workers share an atomic counter to enforce the
 * total message limit. The {@link KafkaProducer} is closed cleanly (with a
 * final flush) when the run loop exits.
 */
public class PerfProducer implements Runnable {

    private final int                           id;
    private final String                        topic;
    private final KafkaProducer<String, byte[]> producer;
    private final MessageGenerator              generator;
    private final MetricsCollector              metrics;
    private final AtomicBoolean                 running;
    private final long                          numMessages;
    private final AtomicLong                    messagesClaimed;

    public PerfProducer(int id, String topic,
                        KafkaProducer<String, byte[]> producer,
                        MessageGenerator generator,
                        MetricsCollector metrics,
                        AtomicBoolean running,
                        long numMessages,
                        AtomicLong messagesClaimed) {
        this.id              = id;
        this.topic           = topic;
        this.producer        = producer;
        this.generator       = generator;
        this.metrics         = metrics;
        this.running         = running;
        this.numMessages     = numMessages;
        this.messagesClaimed = messagesClaimed;
    }

    @Override
    public void run() {
        try {
            while (running.get() && claimMessage()) {
                byte[] value = generator.generate();
                int    size  = value.length;

                producer.send(
                    new ProducerRecord<>(topic, value),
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
