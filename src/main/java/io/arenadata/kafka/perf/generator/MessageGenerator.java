package io.arenadata.kafka.perf.generator;

/**
 * Common interface for message generators. Each call to {@link #generate()}
 * returns a new random message payload as raw bytes ready to be sent to Kafka.
 */
public interface MessageGenerator {
    byte[] generate();
}
