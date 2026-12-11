package io.arenadata.kafka.perf.schema;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Locale;

public class SchemaRegistryClient {

    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(10);

    private final String       baseUrl;
    private final HttpClient   httpClient;
    private final ObjectMapper mapper = new ObjectMapper();

    public SchemaRegistryClient(String baseUrl) {
        this.baseUrl = baseUrl.replaceAll("/+$", "");
        this.httpClient = HttpClient.newBuilder()
            .connectTimeout(REQUEST_TIMEOUT)
            .build();
    }

    /** Returns the latest schema metadata, or null when the subject does not exist. */
    public SchemaMetadata getLatestSchema(String subject) throws IOException, InterruptedException {
        String encodedSubject = java.net.URLEncoder.encode(subject, StandardCharsets.UTF_8)
            .replace("+", "%20");
        URI uri = URI.create(baseUrl + "/subjects/" + encodedSubject + "/versions/latest");
        HttpRequest request = HttpRequest.newBuilder(uri)
            .timeout(REQUEST_TIMEOUT)
            .header("Accept", "application/vnd.schemaregistry.v1+json, application/json")
            .GET()
            .build();

        HttpResponse<String> response = httpClient.send(
            request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (response.statusCode() == 404 && isSubjectNotFound(response.body())) {
            return null;
        }
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("Failed to fetch schema for subject '" + subject
                + "': HTTP " + response.statusCode());
        }

        JsonNode metadata;
        try {
            metadata = mapper.readTree(response.body());
        } catch (Exception e) {
            throw new IOException("Invalid Schema Registry response for subject '" + subject + "'", e);
        }
        if (metadata == null || !metadata.isObject()) {
            throw new IOException("Invalid Schema Registry response for subject '" + subject + "'");
        }

        JsonNode id = metadata.get("id");
        JsonNode schema = metadata.get("schema");
        if (id == null || !id.isIntegralNumber() || !id.canConvertToInt() || id.intValue() <= 0) {
            throw new IOException("Schema Registry response for subject '" + subject
                + "' has an invalid id; expected a positive 32-bit integer");
        }
        if (schema == null || !schema.isTextual()) {
            throw new IOException("Schema Registry response for subject '" + subject + "' has no schema");
        }

        JsonNode schemaType = metadata.get("schemaType");
        String type = schemaType == null ? "AVRO" : schemaType.asText().toUpperCase(Locale.ROOT);
        return new SchemaMetadata(id.intValue(), type, schema.textValue());
    }

    private boolean isSubjectNotFound(String body) {
        try {
            JsonNode error = mapper.readTree(body);
            return error != null && error.path("error_code").asInt() == 40401;
        } catch (Exception e) {
            return false;
        }
    }

    public record SchemaMetadata(int id, String schemaType, String schema) {
    }
}
