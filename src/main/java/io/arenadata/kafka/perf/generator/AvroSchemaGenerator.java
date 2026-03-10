package io.arenadata.kafka.perf.generator;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.EncoderFactory;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;

/**
 * Generates random Avro messages conforming to the provided schema and
 * serializes them using Avro binary encoding.
 *
 * Supported Avro types:
 *   Primitives – null, boolean, int, long, float, double, bytes, string
 *   Complex    – record, enum, array, map, union, fixed
 */
public class AvroSchemaGenerator implements MessageGenerator {

    private static final String CHARS =
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

    private final Schema schema;
    private final Random random;

    public AvroSchemaGenerator(Schema schema) {
        this.schema = schema;
        this.random = new Random();
    }

    public AvroSchemaGenerator(Schema schema, long seed) {
        this.schema = schema;
        this.random = new Random(seed);
    }

    @Override
    public byte[] generate() {
        try {
            Object value = generateValue(schema);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            GenericDatumWriter<Object> writer = new GenericDatumWriter<>(schema);
            BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
            writer.write(value, encoder);
            encoder.flush();
            return out.toByteArray();
        } catch (Exception e) {
            throw new RuntimeException("Failed to generate Avro message", e);
        }
    }

    // -------------------------------------------------------------------------
    // Type generators
    // -------------------------------------------------------------------------

    private Object generateValue(Schema schema) {
        return switch (schema.getType()) {
            case RECORD  -> generateRecord(schema);
            case ARRAY   -> generateArray(schema);
            case MAP     -> generateMap(schema);
            case UNION   -> generateUnion(schema);
            case ENUM    -> generateEnum(schema);
            case FIXED   -> generateFixed(schema);
            case STRING  -> randomString(5, 20);
            case BYTES   -> ByteBuffer.wrap(randomBytes(4, 16));
            case INT     -> random.nextInt();
            case LONG    -> random.nextLong();
            case FLOAT   -> random.nextFloat() * 1000f;
            case DOUBLE  -> random.nextDouble() * 1000.0;
            case BOOLEAN -> random.nextBoolean();
            case NULL    -> null;
        };
    }

    private GenericRecord generateRecord(Schema schema) {
        GenericRecord record = new GenericData.Record(schema);
        for (Schema.Field field : schema.getFields()) {
            record.put(field.name(), generateValue(field.schema()));
        }
        return record;
    }

    private GenericData.Array<Object> generateArray(Schema schema) {
        int count = 1 + random.nextInt(5);
        GenericData.Array<Object> array = new GenericData.Array<>(count, schema);
        for (int i = 0; i < count; i++) {
            array.add(generateValue(schema.getElementType()));
        }
        return array;
    }

    private Map<String, Object> generateMap(Schema schema) {
        int count = 1 + random.nextInt(5);
        Map<String, Object> map = new HashMap<>();
        for (int i = 0; i < count; i++) {
            map.put(randomString(3, 10), generateValue(schema.getValueType()));
        }
        return map;
    }

    private Object generateUnion(Schema schema) {
        List<Schema> types = schema.getTypes();
        // Prefer non-null types so we don't generate empty messages by accident
        List<Schema> nonNull = types.stream()
            .filter(s -> s.getType() != Schema.Type.NULL)
            .toList();
        Schema picked = nonNull.isEmpty()
            ? types.get(random.nextInt(types.size()))
            : nonNull.get(random.nextInt(nonNull.size()));
        return generateValue(picked);
    }

    private GenericData.EnumSymbol generateEnum(Schema schema) {
        List<String> symbols = schema.getEnumSymbols();
        return new GenericData.EnumSymbol(schema, symbols.get(random.nextInt(symbols.size())));
    }

    private GenericData.Fixed generateFixed(Schema schema) {
        byte[] bytes = new byte[schema.getFixedSize()];
        random.nextBytes(bytes);
        return new GenericData.Fixed(schema, bytes);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

    private String randomString(int minLen, int maxLen) {
        int length = minLen + random.nextInt(maxLen - minLen + 1);
        StringBuilder sb = new StringBuilder(length);
        for (int i = 0; i < length; i++) {
            sb.append(CHARS.charAt(random.nextInt(CHARS.length())));
        }
        return sb.toString();
    }

    private byte[] randomBytes(int minLen, int maxLen) {
        byte[] bytes = new byte[minLen + random.nextInt(maxLen - minLen + 1)];
        random.nextBytes(bytes);
        return bytes;
    }
}
