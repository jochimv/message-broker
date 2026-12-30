package broker.log;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * The transactions in one log. Their messages are stored right away, and a marker at the end says whether they
 * count. This is rebuilt when the log is opened. One thread changes it while others read it.
 */
final class Transactions {
    private static final long NONE = Long.MAX_VALUE;

    /**
     * The first offset of each unfinished transaction, by producer. A producer has at most one. They are added in the
     * order of their offsets, so the first one here is always the oldest.
     */
    private final Map<Long, Long> ongoing = new LinkedHashMap<>();
    private volatile long firstOngoing = NONE;
    /** By the offset of their marker. */
    private final ConcurrentSkipListMap<Long, Aborted> aborted = new ConcurrentSkipListMap<>();

    /** @param laterOnesFrom no transaction that ended after this one starts before this offset */
    private record Aborted(AbortedTransaction transaction, long laterOnesFrom) {
    }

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
                aborted.put(batch.baseOffset(), new Aborted(new AbortedTransaction(batch.producerId(), firstOffset),
                        Math.min(findFirstOngoing(), batch.nextOffset())));
            }
        } else {
            ongoing.putIfAbsent(batch.producerId(), batch.baseOffset());
        }
        // Set after the aborted ones, so readers that get past this offset also find out what to ignore.
        firstOngoing = findFirstOngoing();
    }

    private long findFirstOngoing() {
        return ongoing.isEmpty() ? NONE : ongoing.values().iterator().next(); // there can be very many
    }

    boolean isOngoing(long producerId) {
        return ongoing.containsKey(producerId);
    }

    /** Returns the first offset that belongs to an unfinished transaction, or a huge number. */
    long firstOngoing() {
        return firstOngoing;
    }

    /** Returns the aborted transactions that overlap with these offsets, in the order of their markers. */
    List<AbortedTransaction> abortedBetween(long from, long to) {
        List<AbortedTransaction> result = new ArrayList<>();
        for (Aborted next : aborted.tailMap(from, true).values()) {
            if (next.transaction.firstOffset() < to) {
                result.add(next.transaction);
            }
            if (next.laterOnesFrom >= to) {
                break; // there can be very many
            }
        }
        return result;
    }

    /** Forgets the transactions that ended before the offset, because their messages were deleted. */
    void forgetBefore(long offset) {
        aborted.headMap(offset).clear();
    }
}
