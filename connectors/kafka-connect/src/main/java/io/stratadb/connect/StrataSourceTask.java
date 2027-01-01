package io.stratadb.connect;

import static io.stratadb.connect.StrataSourceRecordBuilder.OFFSET_EPOCH;
import static io.stratadb.connect.StrataSourceRecordBuilder.OFFSET_POSITION;
import static io.stratadb.connect.StrataSourceRecordBuilder.OFFSET_RESUME_AFTER;
import static io.stratadb.connect.StrataSourceRecordBuilder.OFFSET_SNAPSHOT_DONE;
import static io.stratadb.connect.StrataSourceRecordBuilder.OFFSET_SNAP_CUT_EPOCH;
import static io.stratadb.connect.StrataSourceRecordBuilder.OFFSET_SNAP_CUT_POS;

import io.stratadb.client.StrataClient;
import io.stratadb.client.StrataException;
import io.stratadb.connect.StrataConnectUtil.CursorPos;
import io.stratadb.connect.StrataConnectUtil.SafeCursorResult;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

/**
 * Kafka Connect {@link SourceTask} executing gap-free {@code Snapshot -> Subscribe} CDC with
 * Kafka Connect offset integration and durable StrataDB {@code Checkpoint} commits.
 */
public final class StrataSourceTask extends SourceTask {
    private volatile StrataConnectorConfig cfg;
    private volatile StrataClient client;
    private List<String> partitions = List.of();
    private int nextPartIdx;

    private final Map<String, CursorPos> deliveredCursors = new LinkedHashMap<>();
    private final Map<String, Boolean> snapshotDone = new LinkedHashMap<>();
    private final Map<String, String> snapshotResume = new LinkedHashMap<>();
    private final Map<String, CursorPos> snapshotStartPos = new LinkedHashMap<>();
    private final Map<String, Boolean> latestAnchored = new LinkedHashMap<>();

    private final StrataAckTracker ackTracker = new StrataAckTracker();
    private final Object checkpointLock = new Object();
    private final AtomicBoolean stopped = new AtomicBoolean(false);

    @Override
    public String version() {
        return StrataConnectorConfig.VERSION;
    }

    @Override
    public void start(Map<String, String> props) {
        this.stopped.set(false);
        this.cfg = new StrataConnectorConfig(StrataConnectorConfig.sourceConfigDef(), props);
        StrataClient created = StrataConnectUtil.newClient(cfg);
        try {
            created.ensureConsumer(cfg.consumerGroup(), cfg.principal(), cfg.namespace(), cfg.keyspace());
            List<String> assigned = cfg.assignedPartitions();
            this.partitions = assigned.isEmpty() ? StrataSourceConnector.discoverPartitions(created) : assigned;
            Map<String, CursorPos> remoteCps =
                    StrataConnectUtil.parseCheckpoints(
                            created.getCheckpoints(cfg.consumerGroup(), cfg.namespace(), cfg.keyspace()).value());
            hydrateInitialState(remoteCps);
            this.client = created;
        } catch (RuntimeException e) {
            created.close();
            throw e;
        }
    }

    private void hydrateInitialState(Map<String, CursorPos> remoteCps) {
        deliveredCursors.clear();
        snapshotDone.clear();
        snapshotResume.clear();
        snapshotStartPos.clear();
        latestAnchored.clear();
        ackTracker.reset(remoteCps);

        Map<Map<String, String>, Map<String, Object>> kafkaOffsets = loadKafkaOffsets();
        for (String pid : partitions) {
            CursorPos remote = remoteCps.get(pid);
            if (remote != null && remote.position() > 0L) {
                deliveredCursors.put(pid, remote);
                snapshotDone.put(pid, true);
                latestAnchored.put(pid, true);
            }
            Map<String, Object> offset = kafkaOffsets.get(StrataSourceRecordBuilder.sourcePartition(cfg, pid));
            if (offset == null) {
                continue;
            }
            applyKafkaOffset(pid, offset);
        }
    }

    private Map<Map<String, String>, Map<String, Object>> loadKafkaOffsets() {
        if (context == null || context.offsetStorageReader() == null) {
            return Map.of();
        }
        List<Map<String, String>> spList = new ArrayList<>(partitions.size());
        for (String pid : partitions) {
            spList.add(StrataSourceRecordBuilder.sourcePartition(cfg, pid));
        }
        Map<Map<String, String>, Map<String, Object>> loaded =
                context.offsetStorageReader().offsets(spList);
        return loaded == null ? Map.of() : loaded;
    }

    private void applyKafkaOffset(String pid, Map<String, Object> offset) {
        boolean offSnapDone = Boolean.TRUE.equals(offset.get(OFFSET_SNAPSHOT_DONE));
        long offPos = StrataConnectUtil.toLong(offset.get(OFFSET_POSITION));
        long offEp = StrataConnectUtil.normalizeEpoch(StrataConnectUtil.toLong(offset.get(OFFSET_EPOCH)), offPos);
        if (offSnapDone) {
            snapshotDone.put(pid, true);
            latestAnchored.put(pid, true);
            if (offPos > 0L) {
                CursorPos offCur = new CursorPos(offEp, offPos);
                CursorPos existing = deliveredCursors.get(pid);
                if (existing == null || offCur.isAfter(existing)) {
                    deliveredCursors.put(pid, offCur);
                }
            }
            return;
        }
        if (Boolean.TRUE.equals(snapshotDone.get(pid))) {
            return;
        }
        String resume = StrataConnectUtil.asString(offset.get(OFFSET_RESUME_AFTER));
        if (!resume.isEmpty()) {
            snapshotResume.put(pid, resume);
        }
        long cutPos = StrataConnectUtil.toLong(offset.get(OFFSET_SNAP_CUT_POS));
        if (cutPos > 0L) {
            long cutEp =
                    StrataConnectUtil.normalizeEpoch(
                            StrataConnectUtil.toLong(offset.get(OFFSET_SNAP_CUT_EPOCH)), cutPos);
            snapshotStartPos.put(pid, new CursorPos(cutEp, cutPos));
        }
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        StrataClient c = this.client;
        if (stopped.get() || c == null || partitions.isEmpty()) {
            return null;
        }
        if (ackTracker.isBackpressured()) {
            sleepInterruptibly(cfg.pollIntervalMs());
            return null;
        }
        int total = partitions.size();
        for (int i = 0; i < total; i++) {
            if (stopped.get()) {
                return null;
            }
            String pid = partitions.get((nextPartIdx + i) % total);
            try {
                List<SourceRecord> batch = pollPartition(c, pid);
                if (batch != null && !batch.isEmpty()) {
                    nextPartIdx = (nextPartIdx + i + 1) % total;
                    return batch;
                }
            } catch (StrataException e) {
                if (isGracefulStopException(e)) {
                    if ("INTERRUPTED".equals(e.reason())) {
                        Thread.currentThread().interrupt();
                    }
                    return null;
                }
                throw StrataConnectUtil.wrapStrataException(e);
            }
        }
        sleepInterruptibly(cfg.pollIntervalMs());
        return null;
    }

    private List<SourceRecord> pollPartition(StrataClient c, String pid) {
        boolean needSnap = "snapshot_handoff".equals(cfg.startMode()) && !Boolean.TRUE.equals(snapshotDone.get(pid));
        if (needSnap) {
            return pollSnapshot(c, pid);
        }
        if ("latest".equals(cfg.startMode())
                && !Boolean.TRUE.equals(latestAnchored.get(pid))
                && !deliveredCursors.containsKey(pid)) {
            anchorLatest(c, pid);
        }
        return pollSubscribe(c, pid);
    }

    private void anchorLatest(StrataClient c, String pid) {
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", ksRef());
        req.put("partition_id", pid);
        req.put("batch_size", 1);
        req.put("max_batches", 1);
        StrataClient.CallResult res = c.snapshot(req);
        CursorPos pos = parseSnapshotPosition(res.value());
        latestAnchored.put(pid, true);
        if (pos != null && pos.position() > 0L) {
            deliveredCursors.put(pid, pos);
            if (ackTracker.attachOrPromoteCheckpoint(pid, pos)) {
                flushPendingCheckpoints(false);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private List<SourceRecord> pollSnapshot(StrataClient c, String pid) {
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", ksRef());
        req.put("partition_id", pid);
        req.put("batch_size", Math.min(cfg.batchSize(), StrataConnectorConfig.MAX_BATCH_SIZE));
        req.put("max_batches", 1);
        String prevResume = StrataConnectUtil.asString(snapshotResume.get(pid));
        if (!prevResume.isEmpty()) {
            req.put("resume_after", prevResume);
        }

        StrataClient.CallResult res = c.snapshot(req);
        Map<String, Object> val = res.value();
        List<Object> rawDocs = val.get("documents") instanceof List<?> l ? (List<Object>) l : List.of();
        List<Map<?, ?>> docs = new ArrayList<>(rawDocs.size());
        for (Object raw : rawDocs) {
            if (raw instanceof Map<?, ?> doc) {
                docs.add(doc);
            }
        }
        boolean done = Boolean.TRUE.equals(val.get("done"));
        String nextResume = StrataConnectUtil.asString(val.get("resume_after"));
        CursorPos pagePos = parseSnapshotPosition(val);
        // Preserve page-1 snapshot cut across multi-page snapshots so concurrent writes are never skipped.
        CursorPos cutPos = snapshotStartPos.computeIfAbsent(pid, k -> pagePos);
        if (cutPos == null && pagePos != null) {
            cutPos = pagePos;
            snapshotStartPos.put(pid, cutPos);
        }

        if (docs.isEmpty()) {
            if (done) {
                finishSnapshotState(pid, cutPos, true);
            } else if (!nextResume.isEmpty()) {
                snapshotResume.put(pid, nextResume);
            }
            return List.of();
        }

        List<SourceRecord> records = new ArrayList<>(docs.size());
        String lastValidDocResume = prevResume;
        for (int i = 0; i < docs.size(); i++) {
            Map<?, ?> doc = docs.get(i);
            boolean isLast = i == docs.size() - 1;
            String docResume = StrataConnectUtil.asString(doc.get("encoded_key"));
            if (!docResume.isEmpty()) {
                lastValidDocResume = docResume;
            }
            String recordResume =
                    isLast
                            ? (!nextResume.isEmpty()
                                    ? nextResume
                                    : (!docResume.isEmpty() ? docResume : lastValidDocResume))
                            : (!docResume.isEmpty() ? docResume : lastValidDocResume);

            Map<String, Object> offset =
                    StrataSourceRecordBuilder.snapshotOffset(done, isLast, cutPos, recordResume);
            SourceRecord rec = StrataSourceRecordBuilder.fromSnapshotDoc(cfg, pid, doc, offset);
            CursorPos commitCursor =
                    done && isLast && cutPos != null && cutPos.position() > 0L ? cutPos : null;
            ackTracker.track(pid, rec, commitCursor);
            records.add(rec);
        }

        if (done) {
            finishSnapshotState(pid, cutPos, false);
        } else if (!nextResume.isEmpty()) {
            snapshotResume.put(pid, nextResume);
        } else if (!lastValidDocResume.isEmpty()) {
            snapshotResume.put(pid, lastValidDocResume);
        }
        return records;
    }

    private void finishSnapshotState(String pid, CursorPos cutPos, boolean noRecordsEmitted) {
        snapshotDone.put(pid, true);
        snapshotResume.remove(pid);
        snapshotStartPos.remove(pid);
        if (cutPos != null && cutPos.position() > 0L) {
            deliveredCursors.put(pid, cutPos);
            if (noRecordsEmitted && ackTracker.attachOrPromoteCheckpoint(pid, cutPos)) {
                flushPendingCheckpoints(false);
            }
        }
    }

    @SuppressWarnings("unchecked")
    private List<SourceRecord> pollSubscribe(StrataClient strata, String pid) {
        Map<String, Object> req = new LinkedHashMap<>();
        req.put("keyspace", ksRef());
        req.put("consumer_group", cfg.consumerGroup());
        req.put("partition_id", pid);
        req.put("max_items", cfg.batchSize());

        CursorPos delivered = deliveredCursors.get(pid);
        if (delivered != null && delivered.position() > 0L) {
            req.put(
                    "cursor",
                    Map.of(
                            "partition_id", pid,
                            "epoch", delivered.epoch(),
                            "position", delivered.position()));
        } else if ("checkpoint".equals(cfg.startMode())) {
            req.put("from_checkpoint", true);
        } else {
            req.put("from_beginning", true);
        }

        StrataClient.CallResult res = strata.subscribeBatch(req);
        Map<String, Object> val = res.value();
        List<Object> items = val.get("items") instanceof List<?> l ? (List<Object>) l : List.of();
        SafeCursorResult safeRes = StrataConnectUtil.parseSafeCursors(val);

        List<Map<?, ?>> changes = new ArrayList<>();
        Map<String, CursorPos> inferredCursors = new LinkedHashMap<>();
        Map<String, Integer> lastIdxByPid = new LinkedHashMap<>();
        for (Object raw : items) {
            if (!(raw instanceof Map<?, ?> m) || !"change".equals(m.get("type"))) {
                continue;
            }
            int idx = changes.size();
            changes.add(m);
            Map<?, ?> cur = m.get("cursor") instanceof Map<?, ?> c ? c : Map.of();
            String itemPid = StrataConnectUtil.asString(cur.get("partition_id"));
            if (itemPid.isEmpty()) {
                itemPid = pid;
            }
            lastIdxByPid.put(itemPid, idx);
            long pos = StrataConnectUtil.toLong(cur.get("position"));
            long ep = StrataConnectUtil.normalizeEpoch(StrataConnectUtil.toLong(cur.get("epoch")), pos);
            if (pos > 0L) {
                CursorPos candidate = new CursorPos(ep, pos);
                CursorPos prev = inferredCursors.get(itemPid);
                if (prev == null || candidate.isAfter(prev)) {
                    inferredCursors.put(itemPid, candidate);
                }
            }
        }
        if (changes.isEmpty()) {
            return List.of();
        }

        Map<String, CursorPos> commitable = safeRes.explicitPresent() ? safeRes.cursors() : inferredCursors;
        List<SourceRecord> records = new ArrayList<>(changes.size());
        for (int i = 0; i < changes.size(); i++) {
            Map<?, ?> m = changes.get(i);
            Map<?, ?> cur = m.get("cursor") instanceof Map<?, ?> c ? c : Map.of();
            String itemPid = StrataConnectUtil.asString(cur.get("partition_id"));
            if (itemPid.isEmpty()) {
                itemPid = pid;
            }
            boolean isLastForPid = Integer.valueOf(i).equals(lastIdxByPid.get(itemPid));
            CursorPos safeCursor = commitable.get(itemPid);
            Map<String, Object> offset =
                    StrataSourceRecordBuilder.subscribeOffset(
                            isLastForPid, safeCursor, deliveredCursors.get(itemPid));
            SourceRecord rec = StrataSourceRecordBuilder.fromSubscribeChange(cfg, itemPid, m, offset);
            CursorPos commitCursor =
                    isLastForPid && safeCursor != null && safeCursor.position() > 0L ? safeCursor : null;
            ackTracker.track(itemPid, rec, commitCursor);
            records.add(rec);
        }

        for (Map.Entry<String, CursorPos> e : commitable.entrySet()) {
            CursorPos prev = deliveredCursors.get(e.getKey());
            if (prev == null || e.getValue().isAfter(prev)) {
                deliveredCursors.put(e.getKey(), e.getValue());
            }
        }
        return records;
    }

    @Override
    public void commitRecord(SourceRecord record, RecordMetadata metadata) {
        ackTracker.acknowledge(record);
    }

    @Override
    public void commit() {
        try {
            flushPendingCheckpoints(false);
        } catch (StrataException e) {
            if (isGracefulStopException(e)) {
                if ("INTERRUPTED".equals(e.reason())) {
                    Thread.currentThread().interrupt();
                }
                return;
            }
            throw StrataConnectUtil.wrapStrataException(e);
        }
    }

    private void flushPendingCheckpoints(boolean allowDuringStop) {
        synchronized (checkpointLock) {
            flushPendingCheckpointsLocked(allowDuringStop);
        }
    }

    private void flushPendingCheckpointsLocked(boolean allowDuringStop) {
        if (!allowDuringStop && stopped.get()) {
            return;
        }
        StrataClient c = this.client;
        if (c == null) {
            return;
        }
        Map<String, CursorPos> toSend = ackTracker.pendingToCommit();
        if (!toSend.isEmpty()) {
            commitCheckpointsNow(c, toSend);
        }
    }

    private void commitCheckpointsNow(StrataClient c, Map<String, CursorPos> cursors) {
        List<Map<String, Object>> arr = new ArrayList<>(cursors.size());
        for (Map.Entry<String, CursorPos> e : cursors.entrySet()) {
            arr.add(
                    Map.of(
                            "partition_id", e.getKey(),
                            "epoch", e.getValue().epoch(),
                            "position", e.getValue().position()));
        }
        c.checkpoint(
                Map.of(
                        "keyspace", ksRef(),
                        "consumer_group", cfg.consumerGroup(),
                        "cursors", arr));
        ackTracker.markCommitted(cursors);
    }

    @Override
    public void stop() {
        stopped.set(true);
        synchronized (checkpointLock) {
            try {
                flushPendingCheckpointsLocked(true);
            } catch (RuntimeException ignored) {
                // Best-effort checkpoint flush on task shutdown; Kafka Connect offset store retains state.
            } finally {
                StrataClient c = this.client;
                this.client = null;
                if (c != null) {
                    c.close();
                }
                ackTracker.clear();
            }
        }
    }

    private boolean isGracefulStopException(StrataException e) {
        return stopped.get()
                || "CLIENT_CLOSED".equals(e.reason())
                || "INTERRUPTED".equals(e.reason());
    }

    private Map<String, String> ksRef() {
        return Map.of("namespace", cfg.namespace(), "keyspace", cfg.keyspace());
    }

    private static CursorPos parseSnapshotPosition(Map<String, Object> val) {
        if (val == null || !(val.get("snapshot_position") instanceof Map<?, ?> sp)) {
            return null;
        }
        long pos = StrataConnectUtil.toLong(sp.get("position"));
        if (pos <= 0L) {
            return null;
        }
        return new CursorPos(StrataConnectUtil.normalizeEpoch(StrataConnectUtil.toLong(sp.get("epoch")), pos), pos);
    }

    private void sleepInterruptibly(long totalMs) throws InterruptedException {
        long remaining = Math.max(0L, totalMs);
        while (remaining > 0L && !stopped.get()) {
            long step = Math.min(remaining, 25L);
            Thread.sleep(step);
            remaining -= step;
        }
    }
}
