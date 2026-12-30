package io.stratadb.client;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Time-travel ({@code getAsOf}, {@code history}), server-side {@code aggregate} pushdown, and
 * live-query {@code watchBatch} client backed by {@link StrataClient}.
 */
public final class StrataQueryClient {
    private final StrataClient client;

    StrataQueryClient(StrataClient client) {
        this.client = client;
    }

    public StrataClient.CallResult getAsOf(
            List<Object> key,
            long asOfMicros,
            String consistency,
            String namespace,
            String keyspace) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("keyspace", ksRef(namespace, keyspace));
        payload.put("key", key);
        payload.put("as_of_micros", asOfMicros);
        if (consistency != null && !consistency.isEmpty()) {
            payload.put("consistency", consistency);
        }
        return client.postRpc("/strata.v1.StrataData/Get", payload, false);
    }

    public StrataClient.CallResult history(
            List<Object> key,
            Long asOfMicros,
            Long sinceMicros,
            int limit,
            boolean reverse,
            String namespace,
            String keyspace) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("keyspace", ksRef(namespace, keyspace));
        payload.put("key", key);
        payload.put("limit", limit);
        payload.put("reverse", reverse);
        if (asOfMicros != null) {
            payload.put("as_of_micros", asOfMicros);
        }
        if (sinceMicros != null) {
            payload.put("since_micros", sinceMicros);
        }
        return client.postRpc("/strata.v1.StrataData/History", payload, false);
    }

    public StrataClient.CallResult aggregate(
            List<Object> pattern,
            List<Map<String, Object>> metrics,
            List<String> groupBy,
            String filterCel,
            boolean includeMetrics,
            String namespace,
            String keyspace) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("keyspace", ksRef(namespace, keyspace));
        payload.put("pattern", pattern);
        payload.put("metrics", metrics);
        payload.put("include_metrics", includeMetrics);
        if (groupBy != null && !groupBy.isEmpty()) {
            payload.put("group_by", groupBy);
        }
        if (filterCel != null && !filterCel.isEmpty()) {
            payload.put("filter_cel", filterCel);
        }
        return client.postRpc("/strata.v1.StrataData/Aggregate", payload, false);
    }

    public StrataClient.CallResult watchBatch(
            List<Object> pattern,
            String filterCel,
            boolean includeInitial,
            String partitionId,
            int maxItems,
            int waitMs,
            String namespace,
            String keyspace) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("keyspace", ksRef(namespace, keyspace));
        payload.put("pattern", pattern);
        payload.put("include_initial", includeInitial);
        payload.put("max_items", maxItems);
        payload.put("wait_ms", waitMs);
        if (filterCel != null && !filterCel.isEmpty()) {
            payload.put("filter_cel", filterCel);
        }
        if (partitionId != null && !partitionId.isEmpty()) {
            payload.put("partition_id", partitionId);
        }
        return client.postRpc("/strata.v1.StrataFeed/Watch", payload, false);
    }

    private Map<String, String> ksRef(String namespace, String keyspace) {
        String ns = namespace == null || namespace.isEmpty() ? client.defaultNamespace() : namespace;
        String ks = keyspace == null || keyspace.isEmpty() ? client.defaultKeyspaceName() : keyspace;
        return Map.of("namespace", ns, "keyspace", ks);
    }
}
