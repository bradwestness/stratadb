package io.stratadb.connect;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.kafka.common.config.AbstractConfig;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigDef.Importance;
import org.apache.kafka.common.config.ConfigDef.Type;
import org.apache.kafka.common.config.types.Password;

/** Shared Kafka Connect configuration for {@link StrataSourceConnector} and {@link StrataSinkConnector}. */
public final class StrataConnectorConfig extends AbstractConfig {
    public static final String ENDPOINT_CONFIG = "strata.endpoint";
    public static final String ADDITIONAL_ENDPOINTS_CONFIG = "strata.additional.endpoints";
    public static final String NAMESPACE_CONFIG = "strata.namespace";
    public static final String KEYSPACE_CONFIG = "strata.keyspace";
    public static final String BEARER_TOKEN_CONFIG = "strata.bearer.token";
    public static final String MAX_RETRIES_CONFIG = "strata.max.retries";
    public static final String TIMEOUT_MS_CONFIG = "strata.timeout.ms";

    public static final String CONSUMER_GROUP_CONFIG = "strata.consumer.group";
    public static final String PRINCIPAL_CONFIG = "strata.principal";
    public static final String TOPIC_CONFIG = "strata.topic";
    public static final String TOPIC_PREFIX_CONFIG = "strata.topic.prefix";
    public static final String START_MODE_CONFIG = "strata.start.mode";
    public static final String POLL_INTERVAL_MS_CONFIG = "strata.poll.interval.ms";
    public static final String BATCH_SIZE_CONFIG = "strata.batch.size";
    public static final String EMIT_ENVELOPE_CONFIG = "strata.emit.envelope";
    public static final String ASSIGNED_PARTITIONS_CONFIG = "strata.assigned.partitions";

    public static final String KEY_FIELDS_CONFIG = "strata.key.fields";
    public static final String DELETE_ON_NULL_CONFIG = "strata.delete.on.null";
    public static final String TTL_SECONDS_CONFIG = "strata.ttl.seconds";

    public static final String VERSION = "1.0.0-rc.1";
    public static final int MAX_BATCH_SIZE = 1_000;
    public static final long MAX_TTL_SECONDS = 4_294_967_295L;

    private static ConfigDef baseConfigDef() {
        return new ConfigDef()
                .define(
                        ENDPOINT_CONFIG,
                        Type.STRING,
                        "http://127.0.0.1:8080",
                        new ConfigDef.NonEmptyString(),
                        Importance.HIGH,
                        "StrataDB Connect/HTTP-JSON gateway URL (e.g. http://127.0.0.1:8080).")
                .define(
                        ADDITIONAL_ENDPOINTS_CONFIG,
                        Type.LIST,
                        List.of(),
                        Importance.MEDIUM,
                        "Optional comma-separated list of additional StrataDB node HTTP gateway URLs.")
                .define(
                        NAMESPACE_CONFIG,
                        Type.STRING,
                        "default",
                        new ConfigDef.NonEmptyString(),
                        Importance.HIGH,
                        "StrataDB namespace name.")
                .define(
                        KEYSPACE_CONFIG,
                        Type.STRING,
                        "default",
                        new ConfigDef.NonEmptyString(),
                        Importance.HIGH,
                        "StrataDB keyspace name.")
                .define(
                        BEARER_TOKEN_CONFIG,
                        Type.PASSWORD,
                        new Password(""),
                        Importance.MEDIUM,
                        "Optional static OIDC/JWT bearer token.")
                .define(
                        MAX_RETRIES_CONFIG,
                        Type.INT,
                        10,
                        ConfigDef.Range.atLeast(0),
                        Importance.LOW,
                        "Maximum SDK retry attempts on transient 429/503/MOVED responses.")
                .define(
                        TIMEOUT_MS_CONFIG,
                        Type.LONG,
                        30_000L,
                        ConfigDef.Range.atLeast(500L),
                        Importance.LOW,
                        "Per-operation timeout in milliseconds for StrataDB RPCs.");
    }

    public static ConfigDef sourceConfigDef() {
        return baseConfigDef()
                .define(
                        CONSUMER_GROUP_CONFIG,
                        Type.STRING,
                        "kafka_connect",
                        new ConfigDef.NonEmptyString(),
                        Importance.HIGH,
                        "Durable StrataDB consumer group name (must match [a-z][a-z0-9_]{0,62}).")
                .define(
                        PRINCIPAL_CONFIG,
                        Type.STRING,
                        "kafka_connect",
                        new ConfigDef.NonEmptyString(),
                        Importance.LOW,
                        "Principal identifier recorded on EnsureConsumer.")
                .define(
                        TOPIC_CONFIG,
                        Type.STRING,
                        "",
                        Importance.MEDIUM,
                        "Explicit destination Kafka topic; defaults to <strata.topic.prefix><namespace>.<keyspace>.")
                .define(
                        TOPIC_PREFIX_CONFIG,
                        Type.STRING,
                        "strata.",
                        Importance.MEDIUM,
                        "Topic name prefix used when strata.topic is empty.")
                .define(
                        START_MODE_CONFIG,
                        Type.STRING,
                        "snapshot_handoff",
                        ConfigDef.ValidString.in("snapshot_handoff", "earliest", "checkpoint", "latest"),
                        Importance.MEDIUM,
                        "Initial cursor mode when no offset exists (snapshot_handoff, earliest, checkpoint, latest).")
                .define(
                        POLL_INTERVAL_MS_CONFIG,
                        Type.LONG,
                        250L,
                        ConfigDef.Range.atLeast(10L),
                        Importance.LOW,
                        "Idle poll sleep interval in milliseconds when no new changes are available.")
                .define(
                        BATCH_SIZE_CONFIG,
                        Type.INT,
                        100,
                        ConfigDef.Range.between(1, MAX_BATCH_SIZE),
                        Importance.MEDIUM,
                        "Maximum documents or changes fetched per Snapshot or Subscribe poll (1..1000).")
                .define(
                        EMIT_ENVELOPE_CONFIG,
                        Type.BOOLEAN,
                        true,
                        Importance.MEDIUM,
                        "When true, emits a full CDC JSON envelope; when false, emits document JSON (and null on delete).")
                .define(
                        ASSIGNED_PARTITIONS_CONFIG,
                        Type.LIST,
                        List.of(),
                        Importance.LOW,
                        "Internal task configuration: assigned StrataDB partition IDs.");
    }

    public static ConfigDef sinkConfigDef() {
        return baseConfigDef()
                .define(
                        KEY_FIELDS_CONFIG,
                        Type.LIST,
                        List.of(),
                        Importance.MEDIUM,
                        "Optional comma-separated JSON field paths (e.g. tenant,id) forming the StrataDB tuple key; defaults to Kafka record key.")
                .define(
                        DELETE_ON_NULL_CONFIG,
                        Type.BOOLEAN,
                        true,
                        Importance.MEDIUM,
                        "When true, Kafka tombstone records (null value) delete the corresponding key in StrataDB.")
                .define(
                        TTL_SECONDS_CONFIG,
                        Type.LONG,
                        0L,
                        ConfigDef.Range.between(0L, MAX_TTL_SECONDS),
                        Importance.LOW,
                        "Optional document TTL in seconds (0 = keyspace default / no explicit TTL, max 4294967295).");
    }

    public StrataConnectorConfig(ConfigDef def, Map<String, String> originals) {
        super(def, originals);
    }

    public String endpoint() {
        return getString(ENDPOINT_CONFIG);
    }

    public List<String> additionalEndpoints() {
        return getList(ADDITIONAL_ENDPOINTS_CONFIG).stream()
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    public String namespace() {
        return getString(NAMESPACE_CONFIG);
    }

    public String keyspace() {
        return getString(KEYSPACE_CONFIG);
    }

    public String bearerToken() {
        Password pwd = getPassword(BEARER_TOKEN_CONFIG);
        String val = pwd == null ? "" : pwd.value();
        return val == null || val.isBlank() ? null : val;
    }

    public int maxRetries() {
        return getInt(MAX_RETRIES_CONFIG);
    }

    public Duration timeout() {
        return Duration.ofMillis(getLong(TIMEOUT_MS_CONFIG));
    }

    public String consumerGroup() {
        return getString(CONSUMER_GROUP_CONFIG);
    }

    public String principal() {
        return getString(PRINCIPAL_CONFIG);
    }

    public String resolvedTopic() {
        String explicit = getString(TOPIC_CONFIG);
        if (explicit != null && !explicit.isBlank()) {
            return explicit.trim();
        }
        return getString(TOPIC_PREFIX_CONFIG) + namespace() + "." + keyspace();
    }

    public String startMode() {
        return getString(START_MODE_CONFIG);
    }

    public long pollIntervalMs() {
        return getLong(POLL_INTERVAL_MS_CONFIG);
    }

    public int batchSize() {
        return getInt(BATCH_SIZE_CONFIG);
    }

    public boolean emitEnvelope() {
        return getBoolean(EMIT_ENVELOPE_CONFIG);
    }

    public List<String> assignedPartitions() {
        return getList(ASSIGNED_PARTITIONS_CONFIG).stream()
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    public List<String> keyFields() {
        return getList(KEY_FIELDS_CONFIG).stream()
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }

    public boolean deleteOnNull() {
        return getBoolean(DELETE_ON_NULL_CONFIG);
    }

    public long ttlSeconds() {
        return getLong(TTL_SECONDS_CONFIG);
    }

    public static List<String> splitCsv(String raw) {
        if (raw == null || raw.isBlank()) {
            return List.of();
        }
        return Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(s -> !s.isEmpty())
                .toList();
    }
}
