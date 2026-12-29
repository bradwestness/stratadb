package io.stratadb.client;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Application-level keyspace schema, consumer lifecycle, and index-advice admin client backed by
 * {@link StrataClient}.
 */
public final class StrataAdminClient {
    private final StrataClient client;

    StrataAdminClient(StrataClient client) {
        this.client = client;
    }

    public StrataClient.CallResult createKeyspace(Map<String, Object> spec, boolean ifNotExists) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("spec", spec);
        payload.put("if_not_exists", ifNotExists);
        return client.postRpc("/strata.v1.StrataAdmin/CreateKeyspace", payload, false);
    }

    public StrataClient.CallResult applySchema(Map<String, Object> args) {
        Map<String, Object> payload = new LinkedHashMap<>(args);
        payload.putIfAbsent("namespace", client.defaultNamespace());
        return client.postRpc("/strata.v1.StrataAdmin/ApplySchema", payload, false);
    }

    public StrataClient.CallResult listKeyspaces(String namespace) {
        String ns = namespace == null || namespace.isEmpty() ? client.defaultNamespace() : namespace;
        return client.postRpc("/strata.v1.StrataAdmin/ListKeyspaces", Map.of("namespace", ns), false);
    }

    public StrataClient.CallResult dropKeyspace(String namespace, String keyspace, Long gracePeriodSeconds) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("keyspace", ksRef(namespace, keyspace));
        if (gracePeriodSeconds != null) {
            payload.put("grace_period_seconds", gracePeriodSeconds);
        }
        return client.postRpc("/strata.v1.StrataAdmin/DropKeyspace", payload, false);
    }

    public StrataClient.CallResult undropKeyspace(String namespace, String keyspace) {
        return client.postRpc(
                "/strata.v1.StrataAdmin/UndropKeyspace",
                Map.of("keyspace", ksRef(namespace, keyspace)),
                false);
    }

    public StrataClient.CallResult listConsumers(String namespace, String keyspace) {
        return client.postRpc(
                "/strata.v1.StrataAdmin/ListConsumers",
                Map.of("keyspace", ksRef(namespace, keyspace)),
                false);
    }

    public StrataClient.CallResult dropConsumer(
            String consumerGroup, boolean force, String namespace, String keyspace) {
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("keyspace", ksRef(namespace, keyspace));
        payload.put("consumer_group", consumerGroup);
        payload.put("force", force);
        return client.postRpc("/strata.v1.StrataAdmin/DropConsumer", payload, false);
    }

    public StrataClient.CallResult getIndexAdvice(String namespace, String keyspace) {
        return client.postRpc(
                "/strata.v1.StrataAdmin/GetIndexAdvice",
                Map.of("keyspace", ksRef(namespace, keyspace)),
                false);
    }

    private Map<String, String> ksRef(String namespace, String keyspace) {
        String ns = namespace == null || namespace.isEmpty() ? client.defaultNamespace() : namespace;
        String ks = keyspace == null || keyspace.isEmpty() ? client.defaultKeyspaceName() : keyspace;
        return Map.of("namespace", ns, "keyspace", ks);
    }
}
