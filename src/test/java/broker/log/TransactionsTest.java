package broker.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TransactionsTest {
    private static final LogSettings SETTINGS = LogSettings.flushAlways(500);
    private static final short EPOCH = 0;

    @TempDir
    Path dir;

    @Test
    void readersOfCommittedMessagesStopAtTheFirstUnfinishedTransaction() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            log.append(TestBatches.batch(2, new byte[0]));
            log.append(TestBatches.transactional(1, 7, 0, 0));  // offset 2
            log.append(TestBatches.transactional(1, 8, 0, 0));  // offset 3
            log.append(TestBatches.batch(1, new byte[0]));      // offset 4
            assertEquals(2, log.lastStableOffset());
            assertEquals(List.of(0L), offsets(log, 0, true));
            assertEquals(List.of(), offsets(log, 3, true));
            assertEquals(List.of(0L, 2L, 3L, 4L), offsets(log, 0, false));

            log.endTransaction(7, EPOCH, true, 1000);           // offset 5
            assertEquals(3, log.lastStableOffset());
            log.endTransaction(8, EPOCH, false, 1000);          // offset 6
            assertEquals(7, log.lastStableOffset());
            assertEquals(List.of(0L, 2L, 3L, 4L, 5L, 6L), offsets(log, 0, true));
            assertEquals(List.of(new AbortedTransaction(8, 3)), aborted(log, 0, 10_000));
            assertEquals(List.of(new AbortedTransaction(8, 3)), aborted(log, 6, 10_000));
            assertEquals(List.of(), aborted(log, 7, 10_000));
        }
    }

    @Test
    void readersOnlyHearAboutTransactionsInTheirMessages() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            log.append(TestBatches.transactional(1, 1, 0, 0));  // offset 0, ends last
            log.append(TestBatches.transactional(1, 2, 0, 0));  // offset 1
            log.endTransaction(2, EPOCH, false, 0);             // offset 2
            log.append(TestBatches.transactional(1, 2, 0, 1));  // offset 3
            log.endTransaction(2, EPOCH, false, 0);             // offset 4
            log.endTransaction(1, EPOCH, false, 0);             // offset 5
            log.append(TestBatches.transactional(1, 2, 0, 2));  // offset 6
            log.endTransaction(2, EPOCH, false, 0);             // offset 7
            AbortedTransaction first = new AbortedTransaction(1, 0);
            assertEquals(List.of(first), aborted(log, 0, 1));
            assertEquals(List.of(new AbortedTransaction(2, 1), first), aborted(log, 1, 1));
            assertEquals(List.of(new AbortedTransaction(2, 3), first), aborted(log, 3, 1));
            assertEquals(List.of(first), aborted(log, 5, 1));
            assertEquals(List.of(new AbortedTransaction(2, 6)), aborted(log, 6, 1));
        }
    }

    private static List<AbortedTransaction> aborted(PartitionLog log, long offset, int maxBytes) throws Exception {
        return log.abortedTransactions(offset, log.read(offset, maxBytes, true, true));
    }

    @Test
    void endingATransactionThatIsNotThereDoesNothing() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            log.endTransaction(7, EPOCH, true, 1000);
            log.append(TestBatches.transactional(1, 7, 0, 0));
            log.endTransaction(7, EPOCH, true, 1000);
            log.endTransaction(7, EPOCH, true, 1000);
            assertEquals(2, log.endOffset());
        }
    }

    @Test
    void numbersContinueAfterAMarkerAndANewEpochLocksOutTheOldProducer() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            log.append(TestBatches.transactional(2, 7, 0, 0));
            log.endTransaction(7, EPOCH, true, 1000);
            assertEquals(0, log.append(TestBatches.transactional(2, 7, 0, 0))); // a repeated batch
            assertEquals(3, log.append(TestBatches.transactional(1, 7, 0, 2)));
            log.endTransaction(7, (short) 1, false, 1000);
        }
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            assertThrows(InvalidSequenceException.class, () -> log.append(TestBatches.transactional(1, 7, 0, 3)));
            assertEquals(5, log.append(TestBatches.transactional(1, 7, 1, 0)));
        }
    }

    @Test
    void producersCannotWriteMarkers() throws Exception {
        byte[] marker = RecordBatch.marker(7, EPOCH, true, 0).array();
        byte[] withoutProducer = TestBatches.batch(1, new byte[0]);
        ByteBuffer.wrap(withoutProducer).putShort(21, (short) 0x10);
        TestBatches.withCrc(withoutProducer);
        try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
            assertThrows(InvalidBatchException.class, () -> log.append(marker));
            assertThrows(InvalidBatchException.class, () -> log.append(withoutProducer));
        }
    }

    @Test
    void markerBytesMatchTheDocumentation() {
        byte[] marker = RecordBatch.marker(7, (short) 2, true, 5).array();
        assertEquals("0000000000000000" + "00000042" + "00000000" + "02", HexFormat.of().formatHex(marker, 0, 17));
        assertEquals("0030" + "00000000" + "0000000000000005" + "0000000000000005" + "0000000000000007" + "0002"
                        + "ffffffff" + "00000001"
                        + "20" + "00" + "00" + "00" + "08" + "0000" + "0001" + "0c" + "0000" + "00000000" + "00",
                HexFormat.of().formatHex(marker, 21, marker.length));
        assertTrue(RecordBatch.readHeader(ByteBuffer.wrap(marker), 0).hasValidCrc(ByteBuffer.wrap(marker), 0));
    }

    /** Compares random transactions with a simple model, the way a client would read them, also after reopening. */
    @Test
    void readersSeeExactlyTheCommittedMessages() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        Map<Long, List<Long>> ongoing = new HashMap<>();
        Map<Long, Integer> sequences = new HashMap<>();
        Set<Long> visible = new HashSet<>();
        for (int round = 0; round < 20; round++) {
            try (PartitionLog log = PartitionLog.open(dir, SETTINGS)) {
                for (int i = 0; i < 40; i++) {
                    long producer = random.nextInt(4);
                    if (random.nextInt(4) == 0) {
                        visible.add(log.append(TestBatches.batch(1, new byte[0])));
                    } else if (random.nextInt(3) > 0) {
                        int sequence = sequences.merge(producer, 1, Integer::sum) - 1;
                        long offset = log.append(TestBatches.transactional(1, producer, 0, sequence));
                        ongoing.computeIfAbsent(producer, p -> new ArrayList<>()).add(offset);
                    } else {
                        boolean commit = random.nextBoolean();
                        log.endTransaction(producer, EPOCH, commit, 0);
                        List<Long> offsets = ongoing.remove(producer);
                        if (offsets != null && commit) {
                            visible.addAll(offsets);
                        }
                    }
                }
                long stable = ongoing.values().stream().mapToLong(offsets -> offsets.get(0)).min()
                        .orElse(log.endOffset());
                assertEquals(stable, log.lastStableOffset(), "seed " + seed);
                List<Long> expected = visible.stream().filter(offset -> offset < stable).sorted().toList();
                assertEquals(expected, readCommitted(log, random.nextInt(300) + 100), "seed " + seed);
            }
        }
    }

    /** Reads in small steps and ignores aborted messages like the clients do. */
    private static List<Long> readCommitted(PartitionLog log, int maxBytes) throws Exception {
        List<Long> result = new ArrayList<>();
        long next = 0;
        while (true) {
            byte[] batches = log.read(next, maxBytes, true, true);
            ByteBuffer data = ByteBuffer.wrap(batches);
            if (!data.hasRemaining()) {
                return result;
            }
            List<AbortedTransaction> aborted = new ArrayList<>(log.abortedTransactions(next, batches));
            Set<Long> ignored = new HashSet<>();
            for (int at = 0; at < data.limit(); ) {
                RecordBatch batch = RecordBatch.readHeader(data, at);
                aborted.removeIf(a -> a.firstOffset() <= batch.baseOffset() && ignored.add(a.producerId()));
                if (batch.isControl()) {
                    ignored.remove(batch.producerId());
                } else if (!batch.isTransactional() || !ignored.contains(batch.producerId())) {
                    result.add(batch.baseOffset());
                }
                at += (int) batch.totalBytes();
                next = batch.nextOffset();
            }
        }
    }

    private static List<Long> offsets(PartitionLog log, long from, boolean onlyStable) throws Exception {
        ByteBuffer data = ByteBuffer.wrap(log.read(from, 100_000, true, onlyStable));
        List<Long> offsets = new ArrayList<>();
        for (int at = 0; at < data.limit(); ) {
            RecordBatch batch = RecordBatch.readHeader(data, at);
            offsets.add(batch.baseOffset());
            at += (int) batch.totalBytes();
        }
        return offsets;
    }
}
