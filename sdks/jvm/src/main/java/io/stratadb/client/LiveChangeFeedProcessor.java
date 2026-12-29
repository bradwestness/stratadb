package io.stratadb.client;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/**
 * Live server-backed change-feed processor wiring {@code EnsureConsumer},
 * {@code StrataFeed/Subscribe}, single-record poison isolation,
 * {@code {ks}.deadletter.{consumer}} persistence ({@code dl:{pid}:{pos}:{op}}),
 * and {@code StrataFeed/Checkpoint}.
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

    @SuppressWarnings("unchecked")
    public ChangeFeedProcessor.BatchOutcome pollAndProcess(
            Consumer<ChangeFeedProcessor.FeedRecord> handler,
            boolean fromBeginning,
            int maxItems) {
        Map<String, Object> ksRef = Map.of("namespace", namespace, "keyspace", keyspace);
        Map<String, Object> subReq = new LinkedHashMap<>();
        subReq.put("keyspace", ksRef);
        subReq.put("consumer_group", consumerGroup);
        subReq.put("from_beginning", fromBeginning);
        subReq.put("from_checkpoint", !fromBeginning);
        subReq.put("max_items", maxItems > 0 ? maxItems : 100);
        StrataClient.CallResult subRes = client.subscribeBatch(subReq);

        List<ChangeFeedProcessor.FeedRecord> records = new ArrayList<>();
        Map<String, long[]> cursors = new LinkedHashMap<>();
        if (subRes.value().get("items") instanceof List<?> items) {
            for (Object raw : items) {
                if (!(raw instanceof Map<?, ?> item) || !"change".equals(item.get("type"))) {
                    continue;
                }
                String pid = "";
                long epoch = 1L;
                long pos = 0L;
                if (item.get("cursor") instanceof Map<?, ?> cur) {
                    if (cur.get("partition_id") instanceof String s) pid = s;
                    if (cur.get("epoch") instanceof Number n) epoch = n.longValue();
                    if (cur.get("position") instanceof Number n) pos = n.longValue();
                    if (!pid.isEmpty()) cursors.put(pid, new long[] {epoch, pos});
                }
                List<Object> key =
                        item.get("key") instanceof List<?> k
                                ? (List<Object>) k
                                : List.of("<unknown>");
                records.add(new ChangeFeedProcessor.FeedRecord(pid, pos, key, item.get("payload")));
            }
        }

        ChangeFeedProcessor.BatchOutcome outcome = inner.processBatch(records, handler);
        for (ChangeFeedProcessor.PoisonChange poison : outcome.deadLettered()) {
            persistDeadLetter(poison);
        }
        if (!cursors.isEmpty()) {
            List<Map<String, Object>> curList = new ArrayList<>(cursors.size());
            for (Map.Entry<String, long[]> e : cursors.entrySet()) {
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
