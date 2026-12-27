package broker.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.log.InvalidSequenceException.Reason;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests repeated batches through the log, because that is what clients see. */
class ProducerSequencesTest {
    private static final LogSettings SETTINGS = LogSettings.flushAlways(500);

    @TempDir
    Path dir;

    @Test
    void repeatedBatchIsStoredOnceEvenAfterReopening() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            for (int i = 0; i < 6; i++) {
                assertEquals(2 * i, append(log, 2, 7, 0, 2 * i));
            }
            for (int i = 1; i < 6; i++) { // the latest five are remembered
                assertEquals(2 * i, append(log, 2, 7, 0, 2 * i));
            }
            assertEquals(12, log.endOffset());
        }
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            assertEquals(10, append(log, 2, 7, 0, 10));
            assertEquals(12, append(log, 1, 7, 0, 12));
            assertEquals(13, log.endOffset());
        }
    }

    @Test
    void gapsAndOldBatchesAreRefused() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            for (int i = 0; i < 10; i++) {
                append(log, 1, 7, 0, i);
            }
            assertRefused(Reason.GAP, log, 1, 7, 0, 11);
            assertRefused(Reason.OLD_DUPLICATE, log, 1, 7, 0, 2);
            assertRefused(Reason.OLD_DUPLICATE, log, 2, 7, 0, 9); // starts like a known batch but is longer
            assertEquals(10, append(log, 1, 7, 0, 10));
        }
    }

    @Test
    void newEpochStartsAgainAtZeroAndReplacesTheOldOne() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            append(log, 1, 7, 3, 0);
            assertRefused(Reason.GAP, log, 1, 7, 4, 1);
            assertEquals(1, append(log, 1, 7, 4, 0));
            assertRefused(Reason.OLD_EPOCH, log, 1, 7, 3, 1);
        }
    }

    @Test
    void producersDoNotAffectEachOther() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            assertEquals(0, append(log, 1, 1, 0, 0));
            assertEquals(1, append(log, 1, 2, 0, 0));
            assertEquals(2, log.append(TestBatches.batch(1, new byte[0])));
            assertEquals(3, log.append(TestBatches.batch(1, new byte[0]))); // without numbers nothing is a repeat
            assertEquals(4, append(log, 1, 1, 0, 1));
        }
    }

    @Test
    void numbersContinueAtZeroAfterTheLargestInt() throws Exception {
        int max = Integer.MAX_VALUE;
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            append(log, 1, 7, 0, max - 2); // an unknown producer may start anywhere
            assertEquals(1, append(log, 3, 7, 0, max - 1)); // max - 1, max, 0
            assertEquals(1, append(log, 3, 7, 0, max - 1));
            assertRefused(Reason.OLD_DUPLICATE, log, 1, 7, 0, max);
            assertRefused(Reason.GAP, log, 1, 7, 0, 2);
            assertEquals(4, append(log, 1, 7, 0, 1));
        }
    }

    @Test
    void theOldestProducerIsForgottenWhenThereAreTooMany() throws Exception {
        ProducerSequences sequences = new ProducerSequences(2, new ProducerSequences.Limit(100));
        for (long id = 1; id <= 3; id++) {
            sequences.add(header(TestBatches.numbered(1, id, 0, 0)));
        }
        assertEquals(-1, sequences.findDuplicate(header(TestBatches.numbered(1, 1, 0, 0))));
        assertEquals(0, sequences.findDuplicate(header(TestBatches.numbered(1, 2, 0, 0))));
    }

    @Test
    void allLogsTogetherRememberOnlySomeProducers() throws Exception {
        ProducerSequences.Limit limit = new ProducerSequences.Limit(100);
        List<ProducerSequences> logs = new ArrayList<>();
        for (int i = 0; i < 4; i++) {
            ProducerSequences log = new ProducerSequences(80, limit);
            for (long id = 0; id < 200; id++) {
                log.add(header(TestBatches.numbered(1, id, 0, 0)));
                assertEquals(0, log.findDuplicate(header(TestBatches.numbered(1, id, 0, 0))));
            }
            logs.add(log);
        }
        assertEquals(80 + 20 + 10 + 10, limit.count());
        // The later logs still remember their latest ones.
        assertEquals(0, logs.get(3).findDuplicate(header(TestBatches.numbered(1, 190, 0, 0))));
        assertEquals(-1, logs.get(3).findDuplicate(header(TestBatches.numbered(1, 189, 0, 0))));
        logs.forEach(ProducerSequences::clear);
        assertEquals(0, limit.count());
    }

    @Test
    void numberedBatchesMustBeCompleteAndAlone() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            assertThrows(InvalidBatchException.class, () -> append(log, 1, 7, -1, 0));
            assertThrows(InvalidBatchException.class, () -> append(log, 1, 7, 0, -1));
            assertThrows(InvalidBatchException.class, () -> log.append(TestBatches.join(
                    TestBatches.numbered(1, 7, 0, 0), TestBatches.numbered(1, 7, 0, 1))));
            assertEquals(0, log.endOffset());
        }
    }

    /** A producer over a bad connection: requests and answers get lost, so it sends batches again. */
    @Test
    void retriesOverABadConnectionStoreEverythingOnceAndInOrder() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        List<Long> offsets = new ArrayList<>();
        PartitionLog log = PartitionLog.open(dir, SETTINGS);
        for (int i = 0; i < 500; i++) {
            boolean answered = false;
            while (!answered) {
                if (random.nextInt(4) == 0) {
                    continue; // the request got lost
                }
                long offset = append(log, 1, 7, 0, i);
                if (random.nextInt(50) == 0) {
                    log.close();
                    log = PartitionLog.open(dir, SETTINGS);
                }
                if (random.nextInt(4) != 0) {
                    offsets.add(offset);
                    answered = true;
                }
            }
        }
        for (int i = 0; i < 500; i++) {
            assertEquals(i, offsets.get(i), "seed " + seed);
        }
        assertEquals(500, log.endOffset(), "seed " + seed);
        log.close();
    }

    private static long append(PartitionLog log, int count, long producerId, int epoch, int sequence)
            throws Exception {
        return log.append(TestBatches.numbered(count, producerId, epoch, sequence));
    }

    private static void assertRefused(Reason reason, PartitionLog log, int count, long id, int epoch, int sequence) {
        long end = log.endOffset();
        assertEquals(reason,
                assertThrows(InvalidSequenceException.class, () -> append(log, count, id, epoch, sequence)).reason());
        assertEquals(end, log.endOffset());
    }

    private static RecordBatch header(byte[] batch) {
        return RecordBatch.readHeader(ByteBuffer.wrap(batch), 0);
    }
}
