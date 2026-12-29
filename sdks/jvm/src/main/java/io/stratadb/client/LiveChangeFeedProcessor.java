package io.stratadb.client;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;

/**
 * Live server-backed change-feed processor wiring {@code EnsureConsumer},
 * routing-aware multi-partition {@code StrataFeed/Subscribe}, single-record poison isolation,
 * {@code {ks}.deadletter.{consumer}} persistence ({@code dl:{pid}:{pos}:{op}}),
 * and batch-boundary-safe {@code StrataFeed/Checkpoint}.
 */
public final class LiveChangeFeedProcessor {
    private final StrataClient client;
    private final String namespace;
    private final String keyspace;
    private final String consumerGroup;
    private final ChangeFeedProcessor inner;
    private String deadLetterKeyspace;

    public LiveChangeFeedProcessor(
            StrataClient client,
            String consumerGroup,
            String namespace,
            String keyspace,
            String policy,
            int maxAttempts,
            Consumer<ChangeFeedProcessor.PoisonChange> onPoison) {
        this.client = client;
        this.consumerGroup = consumerGroup;
        this.namespace = namespace == null || namespace.isEmpty() ? "default" : namespace;
        this.keyspace = keyspace == null || keyspace.isEmpty() ? "default" : keyspace;
        this.inner = new ChangeFeedProcessor(consumerGroup, policy, maxAttempts, onPoison);
    }

    public StrataClient.CallResult start(String principal) {
        StrataClient.CallResult res =
                client.ensureConsumer(consumerGroup, principal, namespace, keyspace);
        if (res.value().get("deadletter_keyspace") instanceof String dl && !dl.isEmpty()) {
            this.deadLetterKeyspace = dl;
        }
        return res;
    }

    public ChangeFeedProcessor.BatchOutcome pollAndProcess(
            Consumer<ChangeFeedProcessor.FeedRecord> handler,
            boolean fromBeginning,
            int maxItems) {
        int effectiveMax = maxItems > 0 ? maxItems : 100;
        List<String> partitions = discoverActivePartitions();
        int totalProcessed = 0;
        List<ChangeFeedProcessor.PoisonChange> totalDead = new ArrayList<>();
        for (String pid : partitions) {
            ChangeFeedProcessor.BatchOutcome out =
                    pollPartition(pid, handler, fromBeginning, effectiveMax);
            totalProcessed += out.processed();
            totalDead.addAll(out.deadLettered());
        }
        return new ChangeFeedProcessor.BatchOutcome(totalProcessed, totalDead);
    }

    private List<String> discoverActivePartitions() {
        StrataClient.CallResult res;
        try {
            Map<String, Object> ksRef = Map.of("namespace", namespace, "keyspace", keyspace);
            res = client.postRpc("/strata.v1.StrataAdmin/GetRouting", Map.of("keyspace", ksRef), false);
        } catch (StrataException ex) {
            if ("NotFound".equals(ex.kind())) {
                List<String> fallback = new ArrayList<>(1);
                fallback.add(null);
                return fallback;
            }
            throw ex;
        }
        Set<String> seen = new LinkedHashSet<>();
        if (res.value().get("partitions") instanceof List<?> parts) {
            for (Object raw : parts) {
                if (!(raw instanceof Map<?, ?> part)) {
                    continue;
                }
                if (Boolean.TRUE.equals(part.get("sealed"))) {
                    continue;
                }
                if (part.get("partition_id") instanceof String pid && !pid.isEmpty()) {
                    seen.add(pid);
                }
            }
        }
        if (seen.isEmpty()) {
            List<String> fallback = new ArrayList<>(1);
            fallback.add(null);
            return fallback;
        }
        return new ArrayList<>(seen);
    }

    private ChangeFeedProcessor.BatchOutcome pollPartition(
            String partitionId,
            Consumer<ChangeFeedProcessor.FeedRecord> handler,
            boolean fromBeginning,
            int maxItems) {
        Map<String, Object> ksRef = Map.of("namespace", namespace, "keyspace", keyspace);
        Map<String, Object> subReq = new LinkedHashMap<>();
        subReq.put("keyspace", ksRef);
        subReq.put("consumer_group", consumerGroup);
        if (partitionId != null && !partitionId.isEmpty()) {
            subReq.put("partition_id", partitionId);
        }
        subReq.put("from_beginning", fromBeginning);
        subReq.put("from_checkpoint", !fromBeginning);
        subReq.put("max_items", maxItems);
        StrataClient.CallResult subRes = client.subscribeBatch(subReq);

        ParsedBatch parsed =
                parseSubscribeResponse(subRes.value(), partitionId == null ? "" : partitionId, maxItems);
        ChangeFeedProcessor.BatchOutcome outcome = inner.processBatch(parsed.records(), handler);
        for (ChangeFeedProcessor.PoisonChange poison : outcome.deadLettered()) {
            persistDeadLetter(poison);
        }
        if (!parsed.safeCursors().isEmpty()) {
            List<Map<String, Object>> curList = new ArrayList<>(parsed.safeCursors().size());
            for (Map.Entry<String, long[]> e : parsed.safeCursors().entrySet()) {
                curList.add(
                        Map.of(
                                "partition_id", e.getKey(),
                                "epoch", e.getValue()[0],
                                "position", e.getValue()[1]));
            }
            client.checkpoint(
                    Map.of(
                            "keyspace", ksRef,
                            "consumer_group", consumerGroup,
                            "cursors", curList));
        }
        return outcome;
    }

    private record ParsedBatch(
            List<ChangeFeedProcessor.FeedRecord> records, Map<String, long[]> safeCursors) {}

    private static long normalizeEpoch(long epoch, long pos) {
        return pos == 0L ? 0L : Math.max(1L, epoch);
    }

    @SuppressWarnings("unchecked")
    private static ParsedBatch parseSubscribeResponse(
            Map<String, Object> body, String fallbackPid, int maxItems) {
        List<ChangeFeedProcessor.FeedRecord> records = new ArrayList<>();
        Map<String, long[]> pending = new LinkedHashMap<>();
        Map<String, long[]> inferredSafe = new LinkedHashMap<>();
        if (body.get("items") instanceof List<?> items) {
            for (Object raw : items) {
                if (!(raw instanceof Map<?, ?> item)) {
                    continue;
                }
                Object itemType = item.get("type");
                Map<?, ?> cur = item.get("cursor") instanceof Map<?, ?> m ? m : Map.of();
                if ("change".equals(itemType)) {
                    String pid =
                            cur.get("partition_id") instanceof String s && !s.isEmpty()
                                    ? s
                                    : fallbackPid;
                    long epoch = cur.get("epoch") instanceof Number n ? n.longValue() : 1L;
                    long pos = cur.get("position") instanceof Number n ? n.longValue() : 0L;
                    if (!pid.isEmpty()) {
                        long[] prev = pending.get(pid);
                        if (prev != null && pos > prev[1]) {
                            inferredSafe.put(pid, prev);
                        }
                        pending.put(pid, new long[] {normalizeEpoch(epoch, pos), pos});
                    }
                    List<Object> key =
                            item.get("key") instanceof List<?> k
                                    ? (List<Object>) k
                                    : List.of("<unknown>");
                    records.add(new ChangeFeedProcessor.FeedRecord(pid, pos, key, item.get("payload")));
                } else if ("heartbeat".equals(itemType)) {
                    String pid =
                            cur.get("partition_id") instanceof String s && !s.isEmpty()
                                    ? s
                                    : fallbackPid;
                    long pos = cur.get("position") instanceof Number n ? n.longValue() : 0L;
                    long[] prev = pending.get(pid);
                    if (prev != null && pos >= prev[1]) {
                        inferredSafe.put(pid, prev);
                        pending.remove(pid);
                    }
                } else if ("sealed".equals(itemType)) {
                    String pid = item.get("partition_id") instanceof String s ? s : "";
                    long[] prev = pending.remove(pid);
                    if (prev != null) {
                        inferredSafe.put(pid, prev);
                    }
                }
            }
        }

        if (body.get("safe_cursors") instanceof List<?> explicitSafe) {
            Map<String, long[]> serverSafe = new LinkedHashMap<>();
            for (Object raw : explicitSafe) {
                if (!(raw instanceof Map<?, ?> cur)) {
                    continue;
                }
                String pid = cur.get("partition_id") instanceof String s ? s : "";
                if (pid.isEmpty()) {
                    continue;
                }
                long epoch = cur.get("epoch") instanceof Number n ? n.longValue() : 1L;
                long pos = cur.get("position") instanceof Number n ? n.longValue() : 0L;
                serverSafe.put(pid, new long[] {normalizeEpoch(epoch, pos), pos});
            }
            return new ParsedBatch(records, serverSafe);
        }

        if (records.size() < maxItems) {
            inferredSafe.putAll(pending);
        }
        return new ParsedBatch(records, inferredSafe);
    }

    public StrataClient.CallResult persistDeadLetter(ChangeFeedProcessor.PoisonChange poison) {
        String dlKs =
                deadLetterKeyspace != null
                        ? deadLetterKeyspace
                        : (keyspace + ".deadletter." + consumerGroup);
        Map<String, Object> doc = new LinkedHashMap<>();
        doc.put("partitionId", poison.record().partitionId());
        doc.put("position", poison.record().position());
        doc.put("reason", poison.reason());
        doc.put("attempts", poison.attempts());
        doc.put("idempotencyKey", poison.idempotencyKey());
        return client.put(
                Map.of(
                        "keyspace", Map.of("namespace", namespace, "keyspace", dlKs),
                        "key", List.of(poison.record().partitionId(), poison.record().position(), 0),
                        "json", doc,
                        "idempotency_key", poison.idempotencyKey()));
    }
}
