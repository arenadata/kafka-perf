package io.arenadata.kafka.perf.generator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * Generates random JSON messages from a JSON Schema and serializes them to UTF-8 bytes.
 */
public class JsonMessageGenerator implements MessageGenerator {

    private final JsonSchemaGenerator generator = new JsonSchemaGenerator();
    private final ObjectMapper        mapper    = new ObjectMapper();
    private final JsonNode            schema;

    public JsonMessageGenerator(JsonNode schema) {
        this.schema = schema;
    }

    @Override
    public byte[] generate() {
        try {
            return mapper.writeValueAsBytes(generator.generate(schema));
        } catch (Exception e) {
            throw new RuntimeException("Failed to generate JSON message", e);
        }
    }
}
