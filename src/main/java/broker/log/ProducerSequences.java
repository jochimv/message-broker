package broker.log;

import broker.log.InvalidSequenceException.Reason;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Recognises batches that a producer sends again because it did not get the answer. Such producers number their
 * messages per partition. This class remembers the latest batches of each one. It is rebuilt from the log when the
 * log is opened. Not thread-safe.
 */
final class ProducerSequences {
    /** Clients have at most this many unanswered requests, so no older batch is ever sent again. */
    private static final int REMEMBERED_BATCHES = 5;

    private record StoredBatch(int firstSequence, int lastSequence, long baseOffset) {
    }

    private static final class Producer {
        private short epoch;
        private final Deque<StoredBatch> batches = new ArrayDeque<>();
    }

    private final Map<Long, Producer> producers;

    /** @param maxProducers when there are more, the one that was silent the longest is forgotten */
    ProducerSequences(int maxProducers) {
        this.producers = new LinkedHashMap<>(16, 0.75f, true) {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(Map.Entry<Long, Producer> eldest) {
                return size() > maxProducers;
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
        Producer producer = producers.computeIfAbsent(batch.producerId(), id -> new Producer());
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

    private static int next(int sequence) {
        return sequence == Integer.MAX_VALUE ? 0 : sequence + 1;
    }
}
