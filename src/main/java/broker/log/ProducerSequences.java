package broker.log;

import broker.log.InvalidSequenceException.Reason;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Recognises batches that a producer sends again because it did not get the answer. Such producers number their
 * messages per partition. This class remembers the latest batches of each one. It is rebuilt from the log when the
 * log is opened. Not thread-safe, except that all logs share a {@link Limit}.
 */
final class ProducerSequences {
    /** Clients have at most this many unanswered requests, so no older batch is ever sent again. */
    static final int REMEMBERED_BATCHES = 5;

    /** Every log can remember at least this many producers. */
    private static final int ALWAYS_REMEMBERED = 10;
    /** About how much memory a producer needs in one log. */
    private static final int PRODUCER_BYTES = 400;

    /**
     * How many producers all logs remember together. Programs that start often are a new producer each time, so with
     * many partitions this could use up all memory.
     */
    static final class Limit {
        static final Limit OF_ALL_LOGS = new Limit(Runtime.getRuntime().maxMemory() / 8 / PRODUCER_BYTES);

        private final long max;
        private final AtomicLong count = new AtomicLong();

        Limit(long max) {
            this.max = max;
        }

        long count() {
            return count.get();
        }
    }

    private record StoredBatch(int firstSequence, int lastSequence, long baseOffset) {
    }

    private static final class Producer {
        private short epoch;
        private final Deque<StoredBatch> batches = new ArrayDeque<>(REMEMBERED_BATCHES + 1);
    }

    private final Limit limit;
    private final Map<Long, Producer> producers;

    /**
     * When there are too many producers, the one that was silent the longest is forgotten.
     *
     * @param maxProducers for this log
     * @param limit for this log together with others
     */
    ProducerSequences(int maxProducers, Limit limit) {
        this.limit = limit;
        this.producers = new LinkedHashMap<>(16, 0.75f, true) {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<Long, Producer> eldest) {
                boolean isTooMuch = size() > maxProducers
                        || size() > ALWAYS_REMEMBERED && limit.count.get() > limit.max;
                if (isTooMuch) {
                    limit.count.decrementAndGet();
                }
                return isTooMuch;
            }
        };
    }

    /**
     * Checks a batch before it is stored.
     *
     * @return the offset where this same batch is already stored, or -1 if it is new
     */
    long findDuplicate(RecordBatch batch) throws InvalidSequenceException {
        if (!batch.isNumbered()) {
            return -1;
        }
        Producer producer = producers.get(batch.producerId());
        if (producer == null) {
            return -1; // new here, or forgotten; then any number has to be accepted
        }
        if (batch.producerEpoch() < producer.epoch) {
            throw new InvalidSequenceException(Reason.OLD_EPOCH, "A newer producer with the same ID exists");
        }
        if (batch.producerEpoch() > producer.epoch) {
            if (batch.baseSequence() != 0) {
                throw new InvalidSequenceException(Reason.GAP, "The first number of a new epoch must be 0");
            }
            return -1;
        }
        for (StoredBatch stored : producer.batches) {
            if (stored.firstSequence == batch.baseSequence() && stored.lastSequence == batch.lastSequence()) {
                return stored.baseOffset;
            }
        }
        if (producer.batches.isEmpty()) {
            return -1; // only a marker is known, so any number has to be accepted
        }
        int last = producer.batches.getLast().lastSequence;
        int expected = next(last);
        if (batch.baseSequence() == expected) {
            return -1;
        }
        // Numbers start again at 0 after the largest int, so the distance decides what is old.
        boolean old = ((batch.baseSequence() - expected) & Integer.MAX_VALUE) > Integer.MAX_VALUE / 2;
        throw new InvalidSequenceException(old ? Reason.OLD_DUPLICATE : Reason.GAP,
                "Expected number " + expected + " but got " + batch.baseSequence());
    }

    /** Remembers a batch after it was stored. */
    void add(RecordBatch batch) {
        if (!batch.isNumbered()) {
            return;
        }
        Producer producer = producers.computeIfAbsent(batch.producerId(), id -> {
            limit.count.incrementAndGet();
            return new Producer();
        });
        if (producer.epoch != batch.producerEpoch()) {
            producer.epoch = batch.producerEpoch();
            producer.batches.clear();
        }
        if (batch.isControl()) {
            return; // markers have no numbers, but can have a new epoch, which locks out the old producer
        }
        producer.batches.addLast(new StoredBatch(batch.baseSequence(), batch.lastSequence(), batch.baseOffset()));
        if (producer.batches.size() > REMEMBERED_BATCHES) {
            producer.batches.removeFirst();
        }
    }

    /** Has to be called when the log is closed. */
    void clear() {
        limit.count.addAndGet(-producers.size());
        producers.clear();
    }

    private static int next(int sequence) {
        return sequence == Integer.MAX_VALUE ? 0 : sequence + 1;
    }
}
