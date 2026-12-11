package io.arenadata.kafka.perf.runner;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.arenadata.kafka.perf.config.AppConfig;
import io.arenadata.kafka.perf.consumer.PerfConsumer;
import io.arenadata.kafka.perf.generator.AvroSchemaGenerator;
import io.arenadata.kafka.perf.generator.ConfluentWireFormatGenerator;
import io.arenadata.kafka.perf.generator.JsonMessageGenerator;
import io.arenadata.kafka.perf.generator.MessageGenerator;
import io.arenadata.kafka.perf.metrics.MetricsCollector;
import io.arenadata.kafka.perf.producer.PerfProducer;
import io.arenadata.kafka.perf.schema.SchemaRegistryClient;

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

        // Load schemas once; each producer gets its own MessageGenerator instances
        SchemaDefinition keySchema = null;
        SchemaDefinition valueSchema = null;
        if (runProducers) {
            if (useSchemaRegistry()) {
                SchemaRegistryClient registry = new SchemaRegistryClient(config.schemaRegistryUrl);
                String keySubject = config.topic + "-key";
                String valueSubject = config.topic + "-value";
                SchemaRegistryClient.SchemaMetadata keyMetadata = registry.getLatestSchema(keySubject);
                SchemaRegistryClient.SchemaMetadata valueMetadata = registry.getLatestSchema(valueSubject);
                if (keyMetadata == null && valueMetadata == null) {
                    throw new IllegalArgumentException("No schemas found for subjects '" + keySubject
                        + "' and '" + valueSubject + "'");
                }
                keySchema = keyMetadata == null ? null : loadRegistrySchema(keySubject, keyMetadata);
                valueSchema = valueMetadata == null ? null : loadRegistrySchema(valueSubject, valueMetadata);
            } else if ("avro".equals(config.schemaType)) {
                valueSchema = new SchemaDefinition(null, loadAvroSchema(config.schemaFile), null);
            } else {
                valueSchema = new SchemaDefinition(loadJsonSchema(config.schemaFile), null, null);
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

        // Start producers – each gets its own generators so Random is not shared
        if (runProducers) {
            log("Starting " + config.numProducers + " producer(s) on topic '" + config.topic + "'");
            final SchemaDefinition finalKeySchema = keySchema;
            final SchemaDefinition finalValueSchema = valueSchema;
            for (int i = 0; i < config.numProducers; i++) {
                MessageGenerator keyGenerator = finalKeySchema == null ? null : finalKeySchema.newGenerator();
                MessageGenerator valueGenerator = finalValueSchema == null ? null : finalValueSchema.newGenerator();
                producerTasks.add(executor.submit(new PerfProducer(
                    i, config.topic, createKafkaProducer(), keyGenerator, valueGenerator, producerMetrics, running,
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

    private KafkaProducer<byte[], byte[]> createKafkaProducer() {
        Properties props = new Properties();
        // Defaults
        props.setProperty("bootstrap.servers", config.bootstrapServers);
        props.setProperty("key.serializer",
            "org.apache.kafka.common.serialization.ByteArraySerializer");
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

    private boolean useSchemaRegistry() {
        return config.schemaRegistryUrl != null;
    }

    private SchemaDefinition loadRegistrySchema(
        String subject, SchemaRegistryClient.SchemaMetadata metadata) {
        if (!metadata.schemaType().equals("AVRO") && !metadata.schemaType().equals("JSON")) {
            throw new IllegalArgumentException("Unsupported schemaType '" + metadata.schemaType()
                + "' for subject '" + subject + "'");
        }
        try {
            if (metadata.schemaType().equals("AVRO")) {
                return new SchemaDefinition(null, new Schema.Parser().parse(metadata.schema()), metadata.id());
            }
            JsonNode jsonSchema = mapper.readTree(metadata.schema());
            if (jsonSchema == null || !jsonSchema.isObject()) {
                throw new IllegalArgumentException("JSON Schema must be an object");
            }
            return new SchemaDefinition(jsonSchema, null, metadata.id());
        } catch (Exception e) {
            throw new IllegalArgumentException("Failed to parse schema for subject '" + subject + "'", e);
        }
    }

    private record SchemaDefinition(JsonNode jsonSchema, Schema avroSchema, Integer schemaId) {
        private MessageGenerator newGenerator() {
            MessageGenerator generator = avroSchema == null
                ? new JsonMessageGenerator(jsonSchema)
                : new AvroSchemaGenerator(avroSchema);
            return schemaId == null ? generator : new ConfluentWireFormatGenerator(generator, schemaId);
        }
    }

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
            if (useSchemaRegistry()) {
                System.out.printf("  Schema registry    : %s%n", config.schemaRegistryUrl);
                System.out.printf("  Key subject        : %s-key%n", config.topic);
                System.out.printf("  Value subject      : %s-value%n", config.topic);
            } else {
                System.out.printf("  Schema type        : %s%n", config.schemaType.toUpperCase());
                System.out.printf("  Schema file        : %s%n", config.schemaFile);
            }
        }
        System.out.println();
    }

    private void log(String msg) {
        System.out.printf("[%s] %s%n", LocalTime.now().format(TIME_FMT), msg);
    }
}
