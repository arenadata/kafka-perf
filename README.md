# kafka-perf

A lightweight Apache Kafka performance testing tool that runs configurable numbers of producers and consumers in parallel, generates random messages from a JSON Schema or Avro Schema, and reports throughput metrics (messages/s, MB/s).

## Prerequisites

| Requirement | Version |
|---|---|
| Java | 17+ |
| Maven | 3.8+ |
| Apache Kafka | 3.x (broker must be running separately) |

## Build

```bash
mvn package -q
```

Produces a self-contained fat JAR at `target/kafka-perf.jar`.

## Quick start

```bash
# edit config.json and schema.json (or schema.avsc) to match your environment, then:
java -jar target/kafka-perf.jar config.json
```

## Configuration

All settings live in a JSON file (default: `config.json` in the working directory).

```json
{
  "bootstrapServers": "localhost:9092",
  "topic":            "perf-test",
  "mode":             "both",
  "numProducers":     2,
  "numConsumers":     2,
  "durationSeconds":  60,
  "numMessages":      -1,
  "reportIntervalSeconds": 5,
  "consumerPauseMs":  0,
  "schemaType":       "json",
  "schemaFile":       "schema.json",
  "producerConfig": {
    "acks":             "1",
    "linger.ms":        "5",
    "batch.size":       "65536",
    "compression.type": "none"
  },
  "consumerConfig": {
    "group.id":         "kafka-perf-group",
    "auto.offset.reset":"latest"
  }
}
```

| Field | Type | Default | Description |
|---|---|---|---|
| `bootstrapServers` | string | `localhost:9092` | Kafka broker list |
| `topic` | string | `perf-test` | Topic to produce to / consume from |
| `mode` | string | `both` | `producer`, `consumer`, or `both` |
| `numProducers` | int | `1` | Number of parallel producer threads |
| `numConsumers` | int | `1` | Number of parallel consumer threads |
| `durationSeconds` | int | `60` | Maximum time to run the test |
| `numMessages` | long | `-1` | Total messages to produce and/or consume per active role, shared across that role's threads; `-1` means unlimited |
| `reportIntervalSeconds` | int | `5` | How often to print interval metrics |
| `consumerPauseMs` | long | `0` | Synthetic processing time (ms) each consumer sleeps after every message; used to emulate consumer lag |
| `schemaType` | string | `json` | File-based message format: `json` or `avro` |
| `schemaFile` | string | `schema.json` | Path to the schema file (required for file-based `producer`/`both` mode) |
| `schemaRegistryUrl` | string | — | Schema Registry base URL; fetches the latest `{topic}-key` and `{topic}-value` schemas instead of using `schemaFile` |
| `producerConfig` | map | — | Any extra [Kafka producer properties](https://kafka.apache.org/documentation/#producerconfigs) |
| `consumerConfig` | map | — | Any extra [Kafka consumer properties](https://kafka.apache.org/documentation/#consumerconfigs) |

**Parallelism:** each producer and each consumer runs in its own dedicated thread. Set `numProducers` / `numConsumers` to the desired thread count for each role.

**Message limit:** set `numMessages` to a positive value to stop after exactly that many messages per active role. The limit is shared across all producers or all consumers, rather than applied to each thread. In `both` mode, each role has its own limit, so the run can produce and consume up to `numMessages` messages. `durationSeconds` still acts as the maximum run time when fewer messages are available; use `-1` for the original duration-only behavior.

**Consumer group:** all consumer instances share the same `group.id`, so Kafka distributes partitions among them. For full parallelism ensure the topic has at least as many partitions as `numConsumers`.

**Emulating consumer lag:** set `consumerPauseMs` to a positive value to make every consumer sleep for that long after each message it reads, as if it were processing the message. With producers running at full speed this throttles consumption and lets lag build up in the consumer group. Each consumer then handles at most `1000 / consumerPauseMs` msg/s, so e.g. `"consumerPauseMs": 10` with 2 consumers caps consumption at about 200 msg/s. Because the pause is applied to every record in a poll, a single poll can take `max.poll.records × consumerPauseMs` ms (default `max.poll.records` is 500). Keep that product well below the Kafka consumer `max.poll.interval.ms` (default 300000), otherwise the broker will consider the consumer dead and rebalance the group. Lower `max.poll.records` in `consumerConfig` if you need long per-message pauses.

## JSON Schema

Set `schemaType` to `json` (the default) and point `schemaFile` at a JSON Schema file. A rich example is provided in `schema.json`.

Supported JSON Schema keywords:

| Keyword | Applies to |
|---|---|
| `type` | `string`, `integer`, `number`, `boolean`, `array`, `object`, `null` |
| `enum` | any type – one value is picked at random |
| `minLength` / `maxLength` | `string` |
| `minimum` / `maximum` | `integer`, `number` |
| `minItems` / `maxItems` | `array` |
| `items` | `array` – schema for each element |
| `properties` | `object` – all properties are always emitted |

Nesting is supported to arbitrary depth.

### Example JSON schema

```json
{
  "type": "object",
  "properties": {
    "id":        { "type": "string",  "minLength": 10, "maxLength": 20 },
    "action":    { "type": "string",  "enum": ["click", "view", "purchase"] },
    "amount":    { "type": "number",  "minimum": 0.01, "maximum": 9999.99 },
    "quantity":  { "type": "integer", "minimum": 1,    "maximum": 100 },
    "active":    { "type": "boolean" },
    "tags": {
      "type": "array",
      "items":    { "type": "string", "minLength": 3, "maxLength": 10 },
      "minItems": 1,
      "maxItems": 5
    }
  }
}
```

## Avro Schema

Set `schemaType` to `avro` and point `schemaFile` at an Avro Schema file (`.avsc`). File-based messages are serialized using raw Avro binary encoding. A rich example is provided in `schema.avsc`.

Supported Avro types:

| Category | Types |
|---|---|
| Primitives | `null`, `boolean`, `int`, `long`, `float`, `double`, `bytes`, `string` |
| Complex | `record`, `enum`, `array`, `map`, `fixed` |
| Union | `["null", "T"]` and multi-type unions – a non-null branch is always preferred |

Random values are generated for every field. Arrays and maps produce 1–5 elements per message. For `union` fields, a non-null type is always chosen so no fields are silently omitted.

### Example Avro schema (`schema.avsc`)

```json
{
  "type": "record",
  "name": "Event",
  "namespace": "io.arenadata.kafka.perf",
  "fields": [
    {"name": "id",        "type": "string"},
    {"name": "timestamp", "type": "long"},
    {"name": "action",    "type": {
      "type": "enum", "name": "Action",
      "symbols": ["CLICK", "VIEW", "PURCHASE", "LIKE", "SHARE"]
    }},
    {"name": "amount",   "type": "double"},
    {"name": "active",   "type": "boolean"},
    {"name": "tags",     "type": {"type": "array", "items": "string"}},
    {"name": "note",     "type": ["null", "string"], "default": null},
    {"name": "metadata", "type": {
      "type": "record", "name": "Metadata",
      "fields": [
        {"name": "source",  "type": {
          "type": "enum", "name": "Source",
          "symbols": ["WEB", "MOBILE", "API", "BATCH"]
        }},
        {"name": "version", "type": "int"},
        {"name": "region",  "type": "string"}
      ]
    }}
  ]
}
```

### Avro config example

```json
{
  "bootstrapServers": "localhost:9092",
  "topic":       "perf-test-avro",
  "mode":        "producer",
  "numProducers": 4,
  "schemaType":  "avro",
  "schemaFile":  "schema.avsc"
}
```

## Schema Registry

Set `schemaRegistryUrl` to discover schemas from a Confluent-compatible Schema Registry instead of a local file:

```json
{
  "bootstrapServers": "localhost:9092",
  "topic":            "perf-test",
  "mode":             "producer",
  "numProducers":     4,
  "schemaRegistryUrl": "http://localhost:8081"
}
```

For topic `perf-test`, the tool requests the latest versions of `perf-test-key` and `perf-test-value`. Either subject may be absent: an absent key produces null keys, while an absent value produces null values. At least one subject must exist. Avro and JSON Schema are supported, and the key and value may use different types. If the Registry response omits `schemaType`, it defaults to `AVRO`.

Each generated key and value uses the standard Confluent wire format: a magic byte, the four-byte schema ID returned by the Registry, and the JSON or Avro payload. Standard Schema Registry deserializers can therefore consume the records. Registry schemas are loaded once at startup, while each producer thread gets independent random generators.

When `schemaRegistryUrl` is set, `schemaFile` and `schemaType` are not used for message generation. Registry-backed schemas must be self-contained (without Registry references); Registry authentication and custom TLS configuration are not currently supported. Consumer-only runs do not fetch schemas.

## Running different modes

```bash
# Produce and consume simultaneously (default)
java -jar target/kafka-perf.jar config.json

# Produce only
java -jar target/kafka-perf.jar producer-only.json   # mode: "producer"

# Consume only (schema file is not required)
java -jar target/kafka-perf.jar consumer-only.json   # mode: "consumer"

# Print help
java -jar target/kafka-perf.jar --help
```

## Example output

```
=== Kafka Performance Test ===
  Bootstrap servers  : localhost:9092
  Topic              : perf-test
  Mode               : BOTH
  Producers          : 2
  Consumers          : 2
  Duration           : 60s
  Report interval    : 5s
  Schema type        : JSON
  Schema file        : schema.json

[10:15:00] Starting 2 producer(s) on topic 'perf-test'
[10:15:00] Starting 2 consumer(s) on topic 'perf-test'
[10:15:00] Running for 60s, reporting every 5s

[10:15:05]
  [PRODUCER]    94823.4 msg/s  |     9.043 MB/s
  [CONSUMER]    94701.2 msg/s  |     9.031 MB/s
[10:15:10]
  [PRODUCER]    96104.7 msg/s  |     9.165 MB/s
  [CONSUMER]    96089.3 msg/s  |     9.163 MB/s
...

=== Final Results ===
  [PRODUCER]  total 5,714,203 msgs  |  avg 95,236.7 msg/s  |  9.081 MB/s
  [CONSUMER]  total 5,713,988 msgs  |  avg 95,233.1 msg/s  |  9.081 MB/s
```

## Troubleshooting

### Consumer reads 0 messages despite existing data in the topic

**Symptom:** the test runs without errors but every interval line is blank and the final result shows `total 0 msgs`.

**Cause:** Kafka's `auto.offset.reset` setting only applies when a consumer group has **no committed offsets** for a partition. Once a group has consumed and committed offsets — even from a previous test run — Kafka always resumes from those committed positions. If the group previously reached the end of the topic, there is nothing left to read and `auto.offset.reset: earliest` has no effect.

Verify with the Kafka CLI:

```bash
kafka-consumer-groups.sh \
  --bootstrap-server <brokers> \
  --command-config ssl.properties \
  --describe --group kafka-perf-group
```

If `LAG` is `0` on all partitions the group is already at the end of the log.

**Fix 1 — reset offsets before the run (re-read existing messages):**

```bash
kafka-consumer-groups.sh \
  --bootstrap-server <brokers> \
  --command-config ssl.properties \
  --group kafka-perf-group \
  --topic <topic> \
  --reset-offsets --to-earliest --execute
```

**Fix 2 — use a unique group per run (no reset needed):**

Set a distinct `group.id` in `consumerConfig` for each test, for example:

```json
"consumerConfig": {
  "group.id": "kafka-perf-run-1"
}
```

A brand-new group has no committed offsets, so `auto.offset.reset: earliest` takes effect immediately.

**Fix 3 — measure real-time throughput instead of replay:**

Use `mode: both` so producers generate fresh messages while consumers run. Consumers will always have new data to read regardless of prior committed offsets.

---

## Project structure

```
kafka-perf/
├── pom.xml
├── config.json          # example configuration
├── schema.json          # example JSON Schema
├── schema.avsc          # example Avro Schema
└── src/main/java/io/arenadata/kafka/perf/
    ├── Main.java
    ├── config/
    │   └── AppConfig.java              # configuration POJO
    ├── generator/
    │   ├── MessageGenerator.java       # common interface
    │   ├── JsonMessageGenerator.java   # random JSON from JSON Schema
    │   ├── JsonSchemaGenerator.java    # JSON Schema traversal logic
    │   ├── AvroSchemaGenerator.java    # random messages from Avro Schema
    │   └── ConfluentWireFormatGenerator.java # schema-ID framing
    ├── schema/
    │   └── SchemaRegistryClient.java   # latest-subject discovery
    ├── metrics/
    │   └── MetricsCollector.java       # thread-safe throughput counters
    ├── producer/
    │   └── PerfProducer.java           # producer worker (Runnable)
    ├── consumer/
    │   └── PerfConsumer.java           # consumer worker (Runnable)
    └── runner/
        └── TestRunner.java             # orchestrator
```
