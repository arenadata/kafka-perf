package io.arenadata.kafka.perf.config;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.File;
import java.io.InputStream;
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
    public int    reportIntervalSeconds = 5;
    public String schemaFile       = "schema.json";

    /** Extra Kafka producer properties (override defaults). */
    public Map<String, String> producerConfig = new HashMap<>();
    /** Extra Kafka consumer properties (override defaults). */
    public Map<String, String> consumerConfig = new HashMap<>();

    /**
     * Load configuration from a file path, falling back to a classpath resource
     * if the file does not exist on disk.
     */
    public static AppConfig load(String path) throws Exception {
        ObjectMapper mapper = new ObjectMapper();

        File file = new File(path);
        if (file.exists()) {
            AppConfig cfg = mapper.readValue(file, AppConfig.class);
            cfg.mode = cfg.mode.toLowerCase();
            return cfg;
        }

        try (InputStream is = AppConfig.class.getClassLoader().getResourceAsStream(path)) {
            if (is != null) {
                AppConfig cfg = mapper.readValue(is, AppConfig.class);
                cfg.mode = cfg.mode.toLowerCase();
                return cfg;
            }
        }

        throw new RuntimeException("Config file not found: " + path);
    }

    public void validate() {
        if (!mode.equals("producer") && !mode.equals("consumer") && !mode.equals("both")) {
            throw new IllegalArgumentException(
                "mode must be 'producer', 'consumer', or 'both'; got: " + mode);
        }
        if (numProducers < 1)          throw new IllegalArgumentException("numProducers must be >= 1");
        if (numConsumers < 1)          throw new IllegalArgumentException("numConsumers must be >= 1");
        if (durationSeconds < 1)       throw new IllegalArgumentException("durationSeconds must be >= 1");
        if (reportIntervalSeconds < 1) throw new IllegalArgumentException("reportIntervalSeconds must be >= 1");
    }
}
