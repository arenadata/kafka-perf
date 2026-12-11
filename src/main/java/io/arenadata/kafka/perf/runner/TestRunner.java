package io.arenadata.kafka.perf.runner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.arenadata.kafka.perf.config.AppConfig;
import io.arenadata.kafka.perf.consumer.PerfConsumer;
import io.arenadata.kafka.perf.generator.AvroSchemaGenerator;
import io.arenadata.kafka.perf.generator.JsonMessageGenerator;
import io.arenadata.kafka.perf.generator.MessageGenerator;
import io.arenadata.kafka.perf.metrics.MetricsCollector;
import io.arenadata.kafka.perf.producer.PerfProducer;

import org.apache.avro.Schema;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;

import java.io.File;
import java.io.InputStream;
import java.time.LocalTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public class TestRunner {

    private static final DateTimeFormatter TIME_FMT = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final AppConfig    config;
    private final ObjectMapper mapper = new ObjectMapper();

    public TestRunner(AppConfig config) {
        this.config = config;
    }

    public void run() throws Exception {
        printHeader();

        boolean runProducers = config.mode.equals("producer") || config.mode.equals("both");
        boolean runConsumers = config.mode.equals("consumer") || config.mode.equals("both");

        // Load schema once; each producer gets its own MessageGenerator instance
        JsonNode jsonSchema = null;
        Schema   avroSchema = null;
        if (runProducers) {
            if ("avro".equals(config.schemaType)) {
                avroSchema = loadAvroSchema(config.schemaFile);
            } else {
                jsonSchema = loadJsonSchema(config.schemaFile);
            }
        }

        AtomicBoolean         running         = new AtomicBoolean(true);
        MetricsCollector      producerMetrics = new MetricsCollector("PRODUCER");
        MetricsCollector      consumerMetrics = new MetricsCollector("CONSUMER");
        List<PerfConsumer>    consumers       = new ArrayList<>();
        List<Future<?>>       producerTasks   = new ArrayList<>();
        AtomicLong            messagesClaimed  = new AtomicLong();
        AtomicLong            messagesConsumed = new AtomicLong();

        int totalThreads = (runProducers ? config.numProducers : 0)
                         + (runConsumers ? config.numConsumers : 0);

        ExecutorService          executor  = Executors.newFixedThreadPool(totalThreads);
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();

        // Start producers – each gets its own generator so Random is not shared
        if (runProducers) {
            log("Starting " + config.numProducers + " producer(s) on topic '" + config.topic + "'");
            final JsonNode finalJsonSchema = jsonSchema;
            final Schema   finalAvroSchema = avroSchema;
            for (int i = 0; i < config.numProducers; i++) {
                MessageGenerator gen = "avro".equals(config.schemaType)
                    ? new AvroSchemaGenerator(finalAvroSchema)
                    : new JsonMessageGenerator(finalJsonSchema);
                producerTasks.add(executor.submit(new PerfProducer(
                    i, config.topic, createKafkaProducer(), gen, producerMetrics, running,
                    config.numMessages, messagesClaimed)));
            }
        }

        // Start consumers
        boolean autoStop = config.mode.equals("consumer");
        if (runConsumers) {
            log("Starting " + config.numConsumers + " consumer(s) on topic '" + config.topic + "'"
                + (config.consumerPauseMs > 0 ? " with a " + config.consumerPauseMs + "ms pause per message" : ""));
            for (int i = 0; i < config.numConsumers; i++) {
                PerfConsumer pc = new PerfConsumer(
                    i, config.topic, createKafkaConsumer(i), consumerMetrics, running, autoStop,
                    config.consumerPauseMs, config.numMessages, messagesConsumed);
                consumers.add(pc);
                executor.submit(pc);
            }
        }

        log("Running for up to " + config.durationSeconds + "s"
            + (config.numMessages > 0 ? " or until " + config.numMessages + " messages per active role" : "")
            + ", reporting every " + config.reportIntervalSeconds + "s\n");

        // Periodic metrics reporting
        scheduler.scheduleAtFixedRate(() -> {
            System.out.printf("[%s]%n", LocalTime.now().format(TIME_FMT));
            if (runProducers) producerMetrics.printWindowStats();
            if (runConsumers) consumerMetrics.printWindowStats();
        }, config.reportIntervalSeconds, config.reportIntervalSeconds, TimeUnit.SECONDS);

        // Wait for the duration, a consumer signal, or producer-only completion
        long deadline = System.currentTimeMillis() + config.durationSeconds * 1_000L;
        while (running.get() && System.currentTimeMillis() < deadline) {
            if (!runConsumers && allDone(producerTasks)) {
                break;
            }
            Thread.sleep(250);
        }

        // Shutdown
        System.out.println();
        log(running.get() ? "Test complete – shutting down..." : "All messages consumed – shutting down early...");
        running.set(false);
        consumers.forEach(PerfConsumer::stop);

        scheduler.shutdown();
        executor.shutdown();
        boolean clean = executor.awaitTermination(15, TimeUnit.SECONDS);
        if (!clean) {
            System.err.println("Warning: some workers did not stop within the grace period.");
            executor.shutdownNow();
        }

        // Final summary
        System.out.println("\n=== Final Results ===");
        if (runProducers) producerMetrics.printTotalStats();
        if (runConsumers) consumerMetrics.printTotalStats();
        System.out.println();
    }

    private boolean allDone(List<Future<?>> tasks) {
        for (Future<?> task : tasks) {
            if (!task.isDone()) {
                return false;
            }
        }
        return true;
    }

    // -------------------------------------------------------------------------
    // Kafka client factories
    // -------------------------------------------------------------------------

    private KafkaProducer<String, byte[]> createKafkaProducer() {
        Properties props = new Properties();
        // Defaults
        props.setProperty("bootstrap.servers", config.bootstrapServers);
        props.setProperty("key.serializer",
            "org.apache.kafka.common.serialization.StringSerializer");
        props.setProperty("value.serializer",
            "org.apache.kafka.common.serialization.ByteArraySerializer");
        // User overrides
        config.producerConfig.forEach(props::setProperty);
        return new KafkaProducer<>(props);
    }

    private KafkaConsumer<String, String> createKafkaConsumer(int instanceId) {
        Properties props = new Properties();
        // Defaults
        props.setProperty("bootstrap.servers", config.bootstrapServers);
        props.setProperty("key.deserializer",
            "org.apache.kafka.common.serialization.StringDeserializer");
        props.setProperty("value.deserializer",
            "org.apache.kafka.common.serialization.StringDeserializer");
        props.setProperty("group.id",          "kafka-perf-group");
        props.setProperty("auto.offset.reset", "latest");
        // User overrides (may change group.id, auto.offset.reset, etc.)
        config.consumerConfig.forEach(props::setProperty);
        // Always assign a unique client.id so multiple instances don't clash
        props.setProperty("client.id", "kafka-perf-consumer-" + instanceId);
        return new KafkaConsumer<>(props);
    }

    // -------------------------------------------------------------------------
    // Schema loading
    // -------------------------------------------------------------------------

    /**
     * Load a JSON Schema from the filesystem, falling back to the classpath.
     */
    private JsonNode loadJsonSchema(String schemaPath) throws Exception {
        File file = new File(schemaPath);
        if (file.exists()) {
            return mapper.readTree(file);
        }
        try (InputStream is = getClass().getClassLoader().getResourceAsStream(schemaPath)) {
            if (is != null) {
                return mapper.readTree(is);
            }
        }
        throw new RuntimeException("JSON schema file not found: " + schemaPath);
    }

    /**
     * Load an Avro Schema (.avsc) from the filesystem, falling back to the classpath.
     */
    private Schema loadAvroSchema(String schemaPath) throws Exception {
        File file = new File(schemaPath);
        if (file.exists()) {
            return new Schema.Parser().parse(file);
        }
        try (InputStream is = getClass().getClassLoader().getResourceAsStream(schemaPath)) {
            if (is != null) {
                return new Schema.Parser().parse(is);
            }
        }
        throw new RuntimeException("Avro schema file not found: " + schemaPath);
    }

    // -------------------------------------------------------------------------
    // Output helpers
    // -------------------------------------------------------------------------

    private void printHeader() {
        System.out.println("=== Kafka Performance Test ===");
        System.out.printf("  Bootstrap servers  : %s%n",  config.bootstrapServers);
        System.out.printf("  Topic              : %s%n",  config.topic);
        System.out.printf("  Mode               : %s%n",  config.mode.toUpperCase());
        if (config.mode.equals("producer") || config.mode.equals("both"))
            System.out.printf("  Producers          : %d%n",  config.numProducers);
        if (config.mode.equals("consumer") || config.mode.equals("both")) {
            System.out.printf("  Consumers          : %d%n",  config.numConsumers);
            if (config.consumerPauseMs > 0)
                System.out.printf("  Consumer pause     : %dms%n", config.consumerPauseMs);
        }
        System.out.printf("  Duration           : %ds%n", config.durationSeconds);
        if (config.numMessages > 0)
            System.out.printf("  Messages per role  : %,d%n", config.numMessages);
        System.out.printf("  Report interval    : %ds%n", config.reportIntervalSeconds);
        if (config.mode.equals("producer") || config.mode.equals("both")) {
            System.out.printf("  Schema type        : %s%n", config.schemaType.toUpperCase());
            System.out.printf("  Schema file        : %s%n", config.schemaFile);
        }
        System.out.println();
    }

    private void log(String msg) {
        System.out.printf("[%s] %s%n", LocalTime.now().format(TIME_FMT), msg);
    }
}
