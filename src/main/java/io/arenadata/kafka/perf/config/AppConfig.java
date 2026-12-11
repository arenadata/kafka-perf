package io.arenadata.kafka.perf.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Map;

@JsonIgnoreProperties(ignoreUnknown = true)
public class AppConfig {

    public String bootstrapServers = "localhost:9092";
    public String topic            = "perf-test";
    /** producer | consumer | both */
    public String mode             = "both";
    public int    numProducers     = 1;
    public int    numConsumers     = 1;
    public int    durationSeconds  = 60;
    /** Total messages per active role across all its workers; -1 = unlimited. */
    public long   numMessages      = -1;
    public int    reportIntervalSeconds = 5;
    /** Synthetic per-message processing time (ms) each consumer sleeps after every record; 0 = no pause. */
    public long   consumerPauseMs  = 0;
    public String schemaFile       = "schema.json";
    /** json | avro */
    public String schemaType       = "json";
    /** Fetch latest {topic}-key and {topic}-value schemas instead of using schemaFile. */
    public String schemaRegistryUrl;

    /** Extra Kafka producer properties (override defaults). */
    public Map<String, String> producerConfig = new HashMap<>();
    /** Extra Kafka consumer properties (override defaults). */
    public Map<String, String> consumerConfig = new HashMap<>();

    /**
     * Load configuration from a file path, falling back to the default values
     * if the file does not exist on disk.
     */
    public static AppConfig load(String path) throws Exception {
        Path configPath = Paths.get(path);
        if (Files.exists(configPath)) {
            String file = Files.readString(configPath);
            ObjectMapper mapper = new ObjectMapper();
            AppConfig cfg = mapper.readValue(file, AppConfig.class);
            cfg.mode       = cfg.mode.toLowerCase();
            cfg.schemaType = cfg.schemaType.toLowerCase();
            return cfg;
        }
        return new AppConfig();
    }

    public void validate() {
        if (!mode.equals("producer") && !mode.equals("consumer") && !mode.equals("both")) {
            throw new IllegalArgumentException(
                "mode must be 'producer', 'consumer', or 'both'; got: " + mode);
        }
        if (numProducers < 1)          throw new IllegalArgumentException("numProducers must be >= 1");
        if (numConsumers < 1)          throw new IllegalArgumentException("numConsumers must be >= 1");
        if (durationSeconds < 1)       throw new IllegalArgumentException("durationSeconds must be >= 1");
        if (numMessages == 0 || numMessages < -1)
            throw new IllegalArgumentException("numMessages must be >= 1 or -1 for unlimited");
        if (reportIntervalSeconds < 1) throw new IllegalArgumentException("reportIntervalSeconds must be >= 1");
        if (consumerPauseMs < 0)       throw new IllegalArgumentException("consumerPauseMs must be >= 0");
        if (!schemaType.equals("json") && !schemaType.equals("avro"))
            throw new IllegalArgumentException("schemaType must be 'json' or 'avro'; got: " + schemaType);
        if (schemaRegistryUrl != null) {
            if (schemaRegistryUrl.isBlank())
                throw new IllegalArgumentException("schemaRegistryUrl must not be blank");
            URI uri;
            try {
                uri = URI.create(schemaRegistryUrl);
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException("schemaRegistryUrl must be a valid HTTP(S) URL", e);
            }
            if (uri.getScheme() == null
                || !(uri.getScheme().equalsIgnoreCase("http") || uri.getScheme().equalsIgnoreCase("https")))
                throw new IllegalArgumentException("schemaRegistryUrl must be an HTTP(S) URL");
        }
    }
}
