package io.arenadata.kafka.perf;

import io.arenadata.kafka.perf.config.AppConfig;
import io.arenadata.kafka.perf.runner.TestRunner;

public class Main {

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && (args[0].equals("--help") || args[0].equals("-h"))) {
            printHelp();
            return;
        }

        String configPath = args.length > 0 ? args[0] : "config.json";

        AppConfig config;
        try {
            config = AppConfig.load(configPath);
            config.validate();
        } catch (Exception e) {
            System.err.println("Failed to load config from '" + configPath + "': " + e.getMessage());
            System.exit(1);
            return;
        }

        new TestRunner(config).run();
    }

    private static void printHelp() {
        System.out.println("Usage: java -jar kafka-perf.jar [config.json]");
        System.out.println();
        System.out.println("Arguments:");
        System.out.println("  config.json   Path to configuration file (default: config.json)");
        System.out.println();
        System.out.println("Config fields:");
        System.out.println("  bootstrapServers   Kafka bootstrap servers (default: localhost:9092)");
        System.out.println("  topic              Target topic (default: perf-test)");
        System.out.println("  mode               producer | consumer | both (default: both)");
        System.out.println("  numProducers       Number of parallel producers (default: 1)");
        System.out.println("  numConsumers       Number of parallel consumers (default: 1)");
        System.out.println("  durationSeconds    Test duration in seconds (default: 60)");
        System.out.println("  numMessages        Total messages per active role, shared by its workers; -1 = unlimited (default: -1)");
        System.out.println("  reportIntervalSeconds  Metrics print interval (default: 5)");
        System.out.println("  consumerPauseMs    Synthetic per-message processing time in ms for consumers, emulates lag (default: 0)");
        System.out.println("  schemaType         json | avro for file-based message generation (default: json)");
        System.out.println("  schemaFile         Path to JSON or Avro schema for message generation (default: schema.json)");
        System.out.println("  schemaRegistryUrl  Schema Registry URL; uses latest {topic}-key and {topic}-value schemas");
        System.out.println("  producerConfig     Map of extra Kafka producer properties");
        System.out.println("  consumerConfig     Map of extra Kafka consumer properties");
    }
}
