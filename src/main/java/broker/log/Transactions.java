package broker.log;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * The transactions in one log. Their messages are stored right away, and a marker at the end says whether they
 * count. This is rebuilt when the log is opened. One thread changes it while others read it.
 */
final class Transactions {
    private static final long NONE = Long.MAX_VALUE;

    /** The first offset of each unfinished transaction, by producer. A producer has at most one. */
    private final Map<Long, Long> ongoing = new HashMap<>();
    private volatile long firstOngoing = NONE;
    /** By the offset of their marker. */
    private final ConcurrentSkipListMap<Long, AbortedTransaction> aborted = new ConcurrentSkipListMap<>();

    /**
     * Call this for every batch before readers can see it.
     *
     * @param committed whether the batch is a marker that commits a transaction; ignored for other batches
     */
    void add(RecordBatch batch, boolean committed) {
        if (!batch.isTransactional()) {
            return;
        }
        if (batch.isControl()) {
            Long firstOffset = ongoing.remove(batch.producerId());
            if (firstOffset != null && !committed) {
                aborted.put(batch.baseOffset(), new AbortedTransaction(batch.producerId(), firstOffset));
            }
        } else {
            ongoing.putIfAbsent(batch.producerId(), batch.baseOffset());
        }
        // Set after the aborted ones, so readers that get past this offset also find out what to ignore.
        firstOngoing = ongoing.values().stream().mapToLong(Long::longValue).min().orElse(NONE);
    }

    boolean isOngoing(long producerId) {
        return ongoing.containsKey(producerId);
    }

    /** Returns the first offset that belongs to an unfinished transaction, or a huge number. */
    long firstOngoing() {
        return firstOngoing;
    }

    /** Returns the aborted transactions that ended at or after the offset, in the order of their markers. */
    List<AbortedTransaction> abortedAfter(long offset) {
        return List.copyOf(aborted.tailMap(offset, true).values());
    }

    /** Forgets the transactions that ended before the offset, because their messages were deleted. */
    void forgetBefore(long offset) {
        aborted.headMap(offset).clear();
    }
}
