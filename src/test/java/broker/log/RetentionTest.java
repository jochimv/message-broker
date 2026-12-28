package broker.log;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class RetentionTest {
    private static final LogSettings TWO_PER_FILE = LogSettings.flushAlways(250);

    @TempDir
    Path dir;

    /** Appends batches of one message and 100 bytes, with the offset as the time. */
    private static void append(PartitionLog log, int count) throws Exception {
        for (int i = 0; i < count; i++) {
            log.append(TestBatches.batch(1, new byte[39], log.endOffset()));
        }
    }

    private static Retention maxAge(long millis) {
        return new Retention(millis, Retention.UNLIMITED);
    }

    private static Retention maxBytes(long bytes) {
        return new Retention(Retention.UNLIMITED, bytes);
    }

    @Test
    void oldFilesAreDeletedByAge() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            append(log, 10);
            assertEquals(0, log.deleteOldMessages(Retention.FOREVER, Long.MAX_VALUE));
            assertEquals(0, log.deleteOldMessages(maxAge(100), 101)); // message 1 is exactly 100 old
            assertEquals(1, log.deleteOldMessages(maxAge(100), 102));
            assertEquals(2, log.startOffset());
            assertEquals(3, log.deleteOldMessages(maxAge(100), 100_000));
            assertEquals(8, log.startOffset()); // the newest file stays
            assertEquals(10, log.endOffset());
        }
    }

    @Test
    void oldFilesAreDeletedBySize() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            append(log, 9);
            assertEquals(0, log.deleteOldMessages(maxBytes(701), 0));
            assertEquals(1, log.deleteOldMessages(maxBytes(700), 0));
            assertEquals(2, log.startOffset());
            assertEquals(3, log.deleteOldMessages(maxBytes(0), 0));
            assertEquals(8, log.startOffset());
        }
    }

    /** One producer with a wrong clock must not keep a whole partition forever. */
    @Test
    void messagesFromTheFutureGetOldToo() throws Exception {
        long before = System.currentTimeMillis();
        long future = before + 1_000_000_000_000L;
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            for (int i = 0; i < 6; i++) {
                log.append(TestBatches.batch(1, new byte[39], future + i));
            }
            assertEquals(0, log.deleteOldMessages(maxAge(1000), before + 1000));
            assertEquals(new PartitionLog.OffsetAndTime(0, future), log.findByTime(before + 1));
        }
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            assertEquals(0, log.deleteOldMessages(maxAge(1000), before + 1000));
            long after = System.currentTimeMillis();
            assertEquals(2, log.deleteOldMessages(maxAge(1000), after + 1001));
            assertStartsAt(log, 4, 6);
        }
    }

    @Test
    void messagesWithoutATimeAreNotOld() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            for (int i = 0; i < 5; i++) {
                log.append(TestBatches.batch(1, new byte[39], -1));
            }
            assertEquals(0, log.deleteOldMessages(maxAge(1), 1000));
        }
    }

    @Test
    void remainingMessagesStayReadableAlsoAfterReopening() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            append(log, 10);
            log.deleteOldMessages(maxBytes(300), 0);
            assertStartsAt(log, 6, 10);
        }
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            assertStartsAt(log, 6, 10);
            append(log, 5);
            log.deleteOldMessages(maxBytes(101), 0); // the newest file has 100
            assertStartsAt(log, 12, 15);
        }
    }

    private static void assertStartsAt(PartitionLog log, long start, long end) throws Exception {
        assertEquals(start, log.startOffset());
        assertEquals(end, log.endOffset());
        assertThrows(OffsetOutOfRangeException.class, () -> log.read(start - 1, 1000, true));
        assertEquals((end - start) * 100, log.read(start, 100_000, true).length);
        assertEquals(start, log.findByTime(0).offset());
    }

    @Test
    void messagesBeforeAnyOffsetCanBeDeleted() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            for (int i = 0; i < 6; i++) { // two batches of three messages in each file
                log.append(TestBatches.batch(3, new byte[39], 1000 + i));
            }
            log.deleteBefore(0);
            log.deleteBefore(7); // the second message of the third batch, which starts the second file
            assertFalse(Files.exists(dir.resolve(Segment.fileName(0))));
            log.deleteBefore(3); // nothing happens
            assertStartsInABatch(log);
            assertThrows(OffsetOutOfRangeException.class, () -> log.deleteBefore(19));
            assertThrows(OffsetOutOfRangeException.class, () -> log.deleteBefore(-1));
            assertEquals(0, log.deleteOldMessages(maxBytes(400), 0));
        }
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            assertStartsInABatch(log);
            log.deleteBefore(9);
            assertEquals(9, log.findByTime(1002).offset()); // the batch with this time is gone
            log.deleteBefore(18);
            assertEquals(0, log.read(18, 1000, true).length);
            assertNull(log.findByTime(0));
        }
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            assertEquals(18, log.startOffset());
            assertEquals(18, log.append(TestBatches.batch(1, new byte[39], 2000)));
            assertEquals(100, log.read(18, 1000, true).length);
        }
    }

    private static void assertStartsInABatch(PartitionLog log) throws Exception {
        assertEquals(7, log.startOffset());
        assertEquals(18, log.endOffset());
        assertThrows(OffsetOutOfRangeException.class, () -> log.read(6, 1000, true));
        assertEquals(6, ByteBuffer.wrap(log.read(7, 1000, true)).getLong(0)); // clients skip message 6
        assertEquals(7, log.findByTime(0).offset());
    }

    @Test
    void logThatEndsBeforeItsStartIsRefused() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            append(log, 4);
            log.deleteBefore(4);
        }
        Path last = dir.resolve(Segment.fileName(2));
        Files.write(last, Arrays.copyOf(Files.readAllBytes(last), 150));
        assertThrows(IOException.class, () -> PartitionLog.open(dir, TWO_PER_FILE));
    }

    @Test
    void crashDuringTheDeletionIsRepaired() throws Exception {
        Path first = dir.resolve(Segment.fileName(0));
        Path second = dir.resolve(Segment.fileName(2));
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            append(log, 10);
            byte[] content = Files.readAllBytes(second);
            log.deleteOldMessages(maxBytes(300), 0);
            assertFalse(Files.exists(second));
            Files.write(second, content); // the first file was deleted before the crash and the second was not
        }
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            assertStartsAt(log, 6, 10);
            assertFalse(Files.exists(first) || Files.exists(second));
        }
    }

    @Test
    void lostFilesAreStillNoticed() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            append(log, 10);
            log.deleteOldMessages(maxBytes(300), 0);
        }
        Files.delete(dir.resolve(Segment.fileName(6)));
        assertThrows(IOException.class, () -> PartitionLog.open(dir, TWO_PER_FILE));
        Files.delete(dir.resolve(Segment.fileName(8)));
        assertThrows(IOException.class, () -> PartitionLog.open(dir, TWO_PER_FILE));
    }

    @Test
    void nothingIsDeletedIfTheNewStartCannotBeSaved() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE)) {
            append(log, 10);
            Path obstacle = Files.createDirectory(dir.resolve("start.meta.tmp"));
            assertThrows(IOException.class, () -> log.deleteOldMessages(maxBytes(300), 0));
            assertEquals(1000, log.read(0, 100_000, true).length);
            Files.delete(obstacle);
            assertEquals(3, log.deleteOldMessages(maxBytes(300), 0));
        }
    }

    @Test
    void aLogWithDeletedMessagesCanBeDeletedItself() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir.resolve("log"), TWO_PER_FILE)) {
            append(log, 10);
            log.deleteOldMessages(maxBytes(300), 0);
        }
        PartitionLog.delete(dir.resolve("log"));
        assertFalse(Files.exists(dir.resolve("log")));
    }

    @Test
    void readersOnlyEverSeeTheRightMessagesOrThatTheyAreGone() throws Exception {
        AtomicBoolean done = new AtomicBoolean();
        try (PartitionLog log = PartitionLog.open(dir, TWO_PER_FILE);
                ExecutorService executor = Executors.newFixedThreadPool(3)) {
            List<Future<Void>> readers = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                readers.add(executor.submit(() -> {
                    while (!done.get()) {
                        long next = log.startOffset();
                        try {
                            log.findByTime(next);
                            ByteBuffer data = ByteBuffer.wrap(log.read(next, 1000, true));
                            for (int at = 0; at < data.limit(); at += 100) {
                                assertEquals(next++, data.getLong(at));
                            }
                        } catch (OffsetOutOfRangeException e) {
                            assertTrue(next < log.startOffset(), e.getMessage());
                        }
                    }
                    return null;
                }));
            }
            try {
                for (int i = 0; i < 1500; i++) {
                    append(log, 1);
                    if (i % 2 == 0) {
                        log.deleteOldMessages(maxBytes(200), 0);
                    } else {
                        log.deleteBefore(log.endOffset() - i % 3);
                    }
                }
            } finally {
                done.set(true);
            }
            for (Future<Void> reader : readers) {
                reader.get();
            }
        }
    }
}
