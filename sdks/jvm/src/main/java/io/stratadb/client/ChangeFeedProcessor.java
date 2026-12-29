package io.stratadb.client;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.function.Consumer;

/** Scale-out ChangeFeedProcessor with single-record poison isolation and DLQ replay. */
public final class ChangeFeedProcessor {
    public record FeedRecord(String partitionId, long position, List<Object> key, Object payload) {}

    public record PoisonChange(FeedRecord record, String reason, int attempts, String idempotencyKey) {}

    public record BatchOutcome(int processed, List<PoisonChange> deadLettered) {}

    private final String policy;
    private final int maxAttempts;
    private final Consumer<PoisonChange> onPoison;
    private final List<PoisonChange> deadLetters = new ArrayList<>();

    public ChangeFeedProcessor(
            String consumerGroup,
            String policy,
            int maxAttempts,
            Consumer<PoisonChange> onPoison) {
        this.policy = policy == null ? "DeadLetter" : policy;
        this.maxAttempts = Math.max(1, maxAttempts);
        this.onPoison = onPoison;
    }

    /** Canonical spec DLQ idempotency key ({@code dl:{partitionId}:{position}:{opIndex}}). */
    public static String canonicalDeadLetterKey(String partitionId, long position, int opIndex) {
        return "dl:" + partitionId + ":" + position + ":" + opIndex;
    }

    public static String deadLetterIdempotencyKey(
            String consumerGroup, String partitionId, long position) {
        return canonicalDeadLetterKey(partitionId, position, 0);
    }

    public BatchOutcome processBatch(List<FeedRecord> records, Consumer<FeedRecord> handler) {
        int processed = 0;
        List<PoisonChange> newlyDead = new ArrayList<>();
        for (FeedRecord rec : records) {
            RuntimeException lastErr = null;
            int attempts = 0;
            boolean succeeded = false;
            for (int attempt = 1; attempt <= maxAttempts; attempt++) {
                attempts = attempt;
                try {
                    handler.accept(rec);
                    succeeded = true;
                    processed++;
                    break;
                } catch (RuntimeException ex) {
                    lastErr = ex;
                    if (ex instanceof StrataException se && "Deserialization".equals(se.kind())) {
                        break;
                    }
                }
            }
            if (!succeeded) {
                PoisonChange poison =
                        new PoisonChange(
                                rec,
                                lastErr == null ? "unknown error" : lastErr.getMessage(),
                                attempts,
                                canonicalDeadLetterKey(rec.partitionId(), rec.position(), 0));
                if ("Stop".equals(policy)) {
                    throw new StrataException(
                            "PoisonStop", poison.reason(), "POISON_STOP", false, attempts, null);
                }
                if ("Handler".equals(policy) && onPoison != null) {
                    onPoison.accept(poison);
                } else {
                    deadLetters.add(poison);
                    newlyDead.add(poison);
                }
            }
        }
        return new BatchOutcome(processed, newlyDead);
    }

    public int replayDeadLetters(Consumer<FeedRecord> handler) {
        List<PoisonChange> remaining = new ArrayList<>();
        int replayed = 0;
        for (PoisonChange item : deadLetters) {
            try {
                handler.accept(item.record());
                replayed++;
            } catch (RuntimeException ex) {
                remaining.add(item);
            }
        }
        deadLetters.clear();
        deadLetters.addAll(remaining);
        return replayed;
    }

    public List<PoisonChange> pendingDeadLetters() {
        return Collections.unmodifiableList(new ArrayList<>(deadLetters));
    }
}
