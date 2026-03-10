package io.arenadata.kafka.perf.producer;

import io.arenadata.kafka.perf.generator.MessageGenerator;
import io.arenadata.kafka.perf.metrics.MetricsCollector;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A single producer worker.  Each instance owns its own {@link KafkaProducer}
 * and {@link MessageGenerator}, so there is no shared mutable state between
 * workers.  The {@link KafkaProducer} is closed cleanly (with a final flush)
 * when the run loop exits.
 */
public class PerfProducer implements Runnable {

    private final int                           id;
    private final String                        topic;
    private final KafkaProducer<String, byte[]> producer;
    private final MessageGenerator              generator;
    private final MetricsCollector              metrics;
    private final AtomicBoolean                 running;

    public PerfProducer(int id, String topic,
                        KafkaProducer<String, byte[]> producer,
                        MessageGenerator generator,
                        MetricsCollector metrics,
                        AtomicBoolean running) {
        this.id        = id;
        this.topic     = topic;
        this.producer  = producer;
        this.generator = generator;
        this.metrics   = metrics;
        this.running   = running;
    }

    @Override
    public void run() {
        try {
            while (running.get()) {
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
}
