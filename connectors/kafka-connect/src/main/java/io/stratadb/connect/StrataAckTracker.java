package io.stratadb.connect;

import io.stratadb.connect.StrataConnectUtil.CursorPos;
import java.util.ArrayDeque;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.kafka.connect.source.SourceRecord;

/**
 * Per-partition FIFO tracker ensuring StrataDB checkpoints never advance past any unacknowledged
 * Kafka Connect {@link SourceRecord} even when Kafka broker acknowledgements arrive out of order
 * across multiple topic partitions or consecutive poll batches.
 */
final class StrataAckTracker {
    /** Maximum unacknowledged records tracked in memory before {@link StrataSourceTask#poll()} pauses. */
    static final int MAX_IN_FLIGHT_RECORDS = 10_000;

    private static final class PendingRecord {
        final String partitionId;
        CursorPos commitCursor;
        boolean acked;

        PendingRecord(String partitionId, CursorPos commitCursor) {
            this.partitionId = partitionId;
            this.commitCursor = commitCursor;
        }
    }

    private final Map<String, ArrayDeque<PendingRecord>> inFlightByPartition = new LinkedHashMap<>();
    private final IdentityHashMap<SourceRecord, PendingRecord> byRecord = new IdentityHashMap<>();
    private final Map<String, CursorPos> readyToCheckpoint = new LinkedHashMap<>();
    private final Map<String, CursorPos> committedCheckpoints = new LinkedHashMap<>();

    synchronized void reset(Map<String, CursorPos> initialCommitted) {
        inFlightByPartition.clear();
        byRecord.clear();
        readyToCheckpoint.clear();
        committedCheckpoints.clear();
        if (initialCommitted != null) {
            for (Map.Entry<String, CursorPos> e : initialCommitted.entrySet()) {
                if (e.getKey() != null && !e.getKey().isEmpty()
                        && e.getValue() != null && e.getValue().position() > 0L) {
                    committedCheckpoints.put(e.getKey(), e.getValue());
                }
            }
        }
    }

    synchronized void track(String pid, SourceRecord record, CursorPos commitCursor) {
        if (pid == null || pid.isEmpty() || record == null) {
            return;
        }
        CursorPos validCommit =
                commitCursor != null && commitCursor.position() > 0L ? commitCursor : null;
        PendingRecord entry = new PendingRecord(pid, validCommit);
        inFlightByPartition.computeIfAbsent(pid, k -> new ArrayDeque<>()).addLast(entry);
        byRecord.put(record, entry);
    }

    /**
     * Attaches {@code cursor} to the tail in-flight record for {@code pid} if any emitted records
     * remain unacknowledged, or promotes it immediately to {@code readyToCheckpoint} if the queue
     * is empty.
     *
     * @return {@code true} if promoted immediately (zero in-flight records), {@code false} if
     *     deferred behind unacknowledged records.
     */
    synchronized boolean attachOrPromoteCheckpoint(String pid, CursorPos cursor) {
        if (pid == null || pid.isEmpty() || cursor == null || cursor.position() <= 0L) {
            return false;
        }
        ArrayDeque<PendingRecord> q = inFlightByPartition.get(pid);
        if (q != null && !q.isEmpty()) {
            PendingRecord tail = q.peekLast();
            if (tail.commitCursor == null || cursor.isAfter(tail.commitCursor)) {
                tail.commitCursor = cursor;
            }
            return false;
        }
        advanceReady(pid, cursor);
        return true;
    }

    synchronized void acknowledge(SourceRecord record) {
        if (record == null) {
            return;
        }
        PendingRecord entry = byRecord.remove(record);
        if (entry == null) {
            return;
        }
        entry.acked = true;
        ArrayDeque<PendingRecord> q = inFlightByPartition.get(entry.partitionId);
        if (q == null) {
            return;
        }
        while (!q.isEmpty() && q.peekFirst().acked) {
            PendingRecord head = q.pollFirst();
            if (head.commitCursor != null && head.commitCursor.position() > 0L) {
                advanceReady(head.partitionId, head.commitCursor);
            }
        }
        if (q.isEmpty()) {
            inFlightByPartition.remove(entry.partitionId);
        }
    }

    synchronized Map<String, CursorPos> pendingToCommit() {
        Map<String, CursorPos> toSend = new LinkedHashMap<>();
        for (Map.Entry<String, CursorPos> e : readyToCheckpoint.entrySet()) {
            CursorPos committed = committedCheckpoints.get(e.getKey());
            if (committed == null || e.getValue().isAfter(committed)) {
                toSend.put(e.getKey(), e.getValue());
            }
        }
        return toSend;
    }

    synchronized void markCommitted(Map<String, CursorPos> cursors) {
        for (Map.Entry<String, CursorPos> e : cursors.entrySet()) {
            committedCheckpoints.merge(
                    e.getKey(), e.getValue(), (prev, next) -> next.isAfter(prev) ? next : prev);
        }
    }

    synchronized int inFlightCount() {
        return byRecord.size();
    }

    synchronized boolean isBackpressured() {
        return byRecord.size() >= MAX_IN_FLIGHT_RECORDS;
    }

    synchronized void clear() {
        inFlightByPartition.clear();
        byRecord.clear();
        readyToCheckpoint.clear();
        committedCheckpoints.clear();
    }

    private void advanceReady(String pid, CursorPos candidate) {
        readyToCheckpoint.merge(
                pid, candidate, (prev, next) -> next.isAfter(prev) ? next : prev);
    }
}
