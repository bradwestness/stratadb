package io.stratadb.client;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;

/**
 * Brokerless competing-consumer client ({@code StrataFeed/Consume*}) supporting KEDA
 * {@code N >> partitions} worker scaling in {@code KEY_STICKY} (default) or {@code UNORDERED} mode.
 */
public final class CompetingFeedConsumer {
    private static final int MAX_PULL_RECORDS = 1024;

    public enum Mode {
        KEY_STICKY,
        UNORDERED
    }

    public record LeasedFeedRecord(
            String partitionId,
            long deliveryId,
            int opIndex,
            int attempt,
            long leaseExpiresAtMs,
            Map<String, Object> change) {}

    public record PullResult(
            List<LeasedFeedRecord> records,
            long ackedFloor,
            long lagEntries,
            long inFlight,
            List<String> sealedChildren) {}

    public record BatchOutcome(int processed, int nacked) {}

    private final StrataClient client;
    private final String namespace;
    private final String keyspace;
    private final String consumerGroup;
    private final String workerId;
    private final Mode mode;
    private final int maxRecords;
    private final int visibilityTimeoutMs;
    private final int maxDeliveryAttempts;
    private final Set<String> activePartitions = new TreeSet<>();
    private final Set<String> drainablePartitions = new TreeSet<>();
    private final Set<String> sealedPartitions = new TreeSet<>();

    public CompetingFeedConsumer(
            StrataClient client,
            String consumerGroup,
            String workerId,
            String namespace,
            String keyspace,
            Mode mode,
            int maxRecords,
            int visibilityTimeoutMs,
            int maxDeliveryAttempts) {
        this.client = Objects.requireNonNull(client, "client");
        this.consumerGroup = Objects.requireNonNull(consumerGroup, "consumerGroup");
        this.workerId = Objects.requireNonNull(workerId, "workerId");
        this.namespace =
                namespace == null || namespace.isEmpty() ? client.defaultNamespace() : namespace;
        this.keyspace =
                keyspace == null || keyspace.isEmpty() ? client.defaultKeyspaceName() : keyspace;
        this.mode = mode == null ? Mode.KEY_STICKY : mode;
        this.maxRecords = clampLimit(maxRecords <= 0 ? 32 : maxRecords);
        this.visibilityTimeoutMs = visibilityTimeoutMs <= 0 ? 30_000 : visibilityTimeoutMs;
        this.maxDeliveryAttempts = maxDeliveryAttempts <= 0 ? 5 : maxDeliveryAttempts;
    }

    public CompetingFeedConsumer(StrataClient client, String consumerGroup, String workerId) {
        this(client, consumerGroup, workerId, null, null, Mode.KEY_STICKY, 32, 30_000, 5);
    }

    public List<String> discoverPartitions() {
        StrataClient.CallResult res =
                client.postRpc(
                        "/strata.v1.StrataAdmin/GetRouting",
                        Map.of("keyspace", Map.of("namespace", namespace, "keyspace", keyspace)),
                        false);
        client.updateRoutesFor(namespace + "/" + keyspace, res.value());
        Object partsObj = res.value().get("partitions");
        if (partsObj instanceof List<?> list) {
            for (Object item : list) {
                if (item instanceof Map<?, ?> m) {
                    Object pid = m.get("partition_id");
                    if (pid instanceof String s && !s.isEmpty() && !sealedPartitions.contains(s)) {
                        activePartitions.add(s);
                    }
                }
            }
        }
        return new ArrayList<>(activePartitions);
    }

    @SuppressWarnings("unchecked")
    public PullResult pullPartition(String partitionId, int limit) {
        Objects.requireNonNull(partitionId, "partitionId");
        int effective = clampLimit(limit <= 0 ? maxRecords : limit);
        Map<String, Object> payload = basePayload(partitionId);
        payload.put("mode", mode.name());
        payload.put("max_records", effective);
        payload.put("visibility_timeout_ms", visibilityTimeoutMs);
        payload.put("max_delivery_attempts", maxDeliveryAttempts);

        StrataClient.CallResult res =
                client.postRpc("/strata.v1.StrataFeed/ConsumePull", payload, false);
        Map<String, Object> val = res.value();
        List<LeasedFeedRecord> records = new ArrayList<>();
        if (val.get("records") instanceof List<?> rawList) {
            for (Object item : rawList) {
                if (!(item instanceof Map<?, ?> m)) {
                    continue;
                }
                Map<String, Object> ch =
                        m.get("change") instanceof Map<?, ?> cm
                                ? (Map<String, Object>) cm
                                : Map.of();
                int attempt = clampInt(toLong(m.get("attempt")));
                records.add(
                        new LeasedFeedRecord(
                                partitionId,
                                toLong(m.get("delivery_id")),
                                clampInt(toLong(m.get("op_index"))),
                                Math.max(1, attempt),
                                toLong(m.get("lease_expires_at_ms")),
                                ch));
            }
        }
        if (!sealedPartitions.contains(partitionId)) {
            activePartitions.add(partitionId);
        }
        if (!records.isEmpty()) {
            drainablePartitions.add(partitionId);
        }
        List<String> sealedChildren = new ArrayList<>();
        if (val.get("sealed") instanceof Map<?, ?> sealed) {
            sealedPartitions.add(partitionId);
            activePartitions.remove(partitionId);
            if (sealed.get("child_partition_ids") instanceof List<?> children) {
                for (Object c : children) {
                    if (c instanceof String cid && !cid.isEmpty()) {
                        sealedChildren.add(cid);
                        if (!sealedPartitions.contains(cid)) {
                            activePartitions.add(cid);
                        }
                    }
                }
            }
        }
        return new PullResult(
                records,
                toLong(val.get("acked_floor")),
                toLong(val.get("lag_entries")),
                toLong(val.get("in_flight")),
                sealedChildren);
    }

    public List<LeasedFeedRecord> pull() {
        return pull(maxRecords);
    }

    public List<LeasedFeedRecord> pull(int limit) {
        if (activePartitions.isEmpty()) {
            discoverPartitions();
        }
        int remaining = clampLimit(limit <= 0 ? maxRecords : limit);
        List<LeasedFeedRecord> out = new ArrayList<>();
        for (String pid : new ArrayList<>(activePartitions)) {
            if (remaining <= 0) {
                break;
            }
            try {
                PullResult res = pullPartition(pid, remaining);
                out.addAll(res.records());
                remaining -= res.records().size();
            } catch (RuntimeException ex) {
                if (!out.isEmpty()) {
                    return out;
                }
                throw ex;
            }
        }
        return out;
    }

    public long ack(String partitionId, List<Long> deliveryIds) {
        Objects.requireNonNull(partitionId, "partitionId");
        Objects.requireNonNull(deliveryIds, "deliveryIds");
        if (deliveryIds.isEmpty()) {
            return 0;
        }
        Map<String, Object> payload = basePayload(partitionId);
        payload.put("delivery_ids", deliveryIds);
        StrataClient.CallResult res =
                client.postRpc("/strata.v1.StrataFeed/ConsumeAck", payload, false);
        return toLong(res.value().get("acked_count"));
    }

    public String nack(String partitionId, long deliveryId, String reason, boolean terminal) {
        Objects.requireNonNull(partitionId, "partitionId");
        Map<String, Object> payload = basePayload(partitionId);
        payload.put("delivery_id", deliveryId);
        payload.put("reason", reason == null ? "" : reason);
        payload.put("terminal", terminal);
        StrataClient.CallResult res =
                client.postRpc("/strata.v1.StrataFeed/ConsumeNack", payload, false);
        Object outcome = res.value().get("outcome");
        return outcome == null ? "stale" : outcome.toString();
    }

    public long extendLease(String partitionId, List<Long> deliveryIds) {
        Objects.requireNonNull(partitionId, "partitionId");
        Objects.requireNonNull(deliveryIds, "deliveryIds");
        if (deliveryIds.isEmpty()) {
            return 0;
        }
        Map<String, Object> payload = basePayload(partitionId);
        payload.put("delivery_ids", deliveryIds);
        StrataClient.CallResult res =
                client.postRpc("/strata.v1.StrataFeed/ConsumeExtendLease", payload, false);
        return toLong(res.value().get("extended_count"));
    }

    public long drain(boolean graceful) {
        long released = 0;
        Set<String> targets = new TreeSet<>(activePartitions);
        targets.addAll(drainablePartitions);
        for (String pid : targets) {
            Map<String, Object> payload = basePayload(pid);
            payload.put("graceful", graceful);
            StrataClient.CallResult res =
                    client.postRpc("/strata.v1.StrataFeed/ConsumeRelease", payload, false);
            released += toLong(res.value().get("released_count"));
            drainablePartitions.remove(pid);
        }
        return released;
    }

    public BatchOutcome pollAndProcess(Consumer<LeasedFeedRecord> handler) {
        return pollAndProcess(handler, maxRecords);
    }

    public BatchOutcome pollAndProcess(Consumer<LeasedFeedRecord> handler, int limit) {
        Objects.requireNonNull(handler, "handler");
        List<LeasedFeedRecord> records = pull(limit);
        Map<String, List<Long>> acks = new LinkedHashMap<>();
        int processed = 0;
        int nacked = 0;
        RuntimeException firstErr = null;
        for (LeasedFeedRecord rec : records) {
            try {
                handler.accept(rec);
                acks.computeIfAbsent(rec.partitionId(), k -> new ArrayList<>())
                        .add(rec.deliveryId());
                processed++;
            } catch (RuntimeException ex) {
                try {
                    nack(rec.partitionId(), rec.deliveryId(), ex.getMessage(), false);
                } catch (RuntimeException nackEx) {
                    if (firstErr == null) {
                        firstErr = nackEx;
                    }
                }
                nacked++;
            }
        }
        for (Map.Entry<String, List<Long>> entry : acks.entrySet()) {
            try {
                ack(entry.getKey(), entry.getValue());
            } catch (RuntimeException ackEx) {
                if (firstErr == null) {
                    firstErr = ackEx;
                }
            }
        }
        if (firstErr != null) {
            throw firstErr;
        }
        return new BatchOutcome(processed, nacked);
    }

    private Map<String, Object> basePayload(String partitionId) {
        Map<String, Object> m = new LinkedHashMap<>();
        m.put("keyspace", Map.of("namespace", namespace, "keyspace", keyspace));
        m.put("consumer_group", consumerGroup);
        m.put("partition_id", partitionId);
        m.put("worker_id", workerId);
        return m;
    }

    private static int clampLimit(int limit) {
        return Math.min(MAX_PULL_RECORDS, Math.max(1, limit));
    }

    private static int clampInt(long v) {
        if (v < 0) return 0;
        if (v > Integer.MAX_VALUE) return Integer.MAX_VALUE;
        return (int) v;
    }

    private static long toLong(Object v) {
        if (v instanceof Number n) {
            return n.longValue();
        }
        return 0L;
    }
}
