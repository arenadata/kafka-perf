package io.arenadata.kafka.perf.generator;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.*;

import java.util.Random;

/**
 * Generates random JSON values that conform to a subset of JSON Schema Draft-07.
 *
 * Supported keywords:
 *   type        – string | integer | number | boolean | array | object | null
 *   enum        – array of literal values; one is picked at random
 *   minLength / maxLength  – for string
 *   minimum / maximum      – for integer and number
 *   minItems / maxItems    – for array
 *   items                  – schema for array elements
 *   properties             – object property schemas (all are emitted; "required" is ignored)
 */
public class JsonSchemaGenerator {

    private static final String CHARS =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

    private final Random       random;
    private final ObjectMapper mapper = new ObjectMapper();

    public JsonSchemaGenerator() {
        this.random = new Random();
    }

    public JsonSchemaGenerator(long seed) {
        this.random = new Random(seed);
    }

    /** Entry point – generate a random value matching {@code schema}. */
    public JsonNode generate(JsonNode schema) {
        if (schema == null || schema.isNull() || schema.isMissingNode()) {
            return NullNode.getInstance();
        }

        // enum takes priority over type
        if (schema.has("enum")) {
            ArrayNode values = (ArrayNode) schema.get("enum");
            if (values.isEmpty()) return NullNode.getInstance();
            return values.get(random.nextInt(values.size()));
        }

        if (!schema.has("type")) {
            return NullNode.getInstance();
        }

        return switch (schema.get("type").asText()) {
            case "object"  -> generateObject(schema);
            case "array"   -> generateArray(schema);
            case "string"  -> generateString(schema);
            case "integer" -> generateInteger(schema);
            case "number"  -> generateNumber(schema);
            case "boolean" -> BooleanNode.valueOf(random.nextBoolean());
            case "null"    -> NullNode.getInstance();
            default        -> NullNode.getInstance();
        };
    }

    // -------------------------------------------------------------------------
    // Type generators
    // -------------------------------------------------------------------------

    private ObjectNode generateObject(JsonNode schema) {
        ObjectNode node = mapper.createObjectNode();
        if (schema.has("properties")) {
            schema.get("properties").fields().forEachRemaining(e ->
                node.set(e.getKey(), generate(e.getValue()))
            );
        }
        return node;
    }

    private ArrayNode generateArray(JsonNode schema) {
        int minItems = schema.has("minItems") ? schema.get("minItems").asInt() : 1;
        int maxItems = schema.has("maxItems") ? schema.get("maxItems").asInt() : 5;
        if (maxItems < minItems) maxItems = minItems;

        int count = minItems + random.nextInt(maxItems - minItems + 1);
        JsonNode itemSchema = schema.has("items") ? schema.get("items") : mapper.createObjectNode();

        ArrayNode node = mapper.createArrayNode();
        for (int i = 0; i < count; i++) {
            node.add(generate(itemSchema));
        }
        return node;
    }

    private TextNode generateString(JsonNode schema) {
        int minLen = schema.has("minLength") ? schema.get("minLength").asInt() : 5;
        int maxLen = schema.has("maxLength") ? schema.get("maxLength").asInt() : 20;
        if (maxLen < minLen) maxLen = minLen;

        int length = minLen + random.nextInt(maxLen - minLen + 1);
        StringBuilder sb = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            sb.append(CHARS.charAt(random.nextInt(CHARS.length())));
        }
        return new TextNode(sb.toString());
    }

    private LongNode generateInteger(JsonNode schema) {
        long min = schema.has("minimum") ? schema.get("minimum").asLong() : 0L;
        long max = schema.has("maximum") ? schema.get("maximum").asLong() : 100_000L;
        if (max <= min) return new LongNode(min);

        // Use nextDouble for large ranges to avoid int overflow
        long value = min + (long)(random.nextDouble() * (max - min + 1));
        return new LongNode(Math.min(value, max)); // clamp due to floating-point edge cases
    }

    private DoubleNode generateNumber(JsonNode schema) {
        double min = schema.has("minimum") ? schema.get("minimum").asDouble() : 0.0;
        double max = schema.has("maximum") ? schema.get("maximum").asDouble() : 1000.0;
        return new DoubleNode(min + random.nextDouble() * (max - min));
    }
}
