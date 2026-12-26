package broker.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** After a failure it is unknown what is on disk. So the log must refuse everything until it was checked again. */
class FailedWriteTest {
    private static final LogSettings ONE_PER_FILE = LogSettings.flushAlways(1);
    private static final LogSettings FLUSH_LATER = new LogSettings(1000, 60_000);

    @TempDir
    Path dir;

    private final PowerLossDisk disk = new PowerLossDisk();

    @Test
    void lackOfMemoryDuringAWrite() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, ONE_PER_FILE, disk)) {
            log.append(batch());
            disk.failNextWrite(new OutOfMemoryError("Cannot reserve direct buffer memory"));
            assertThrows(OutOfMemoryError.class, () -> log.append(batch()));
            assertRefusesWrites(log);
            assertArrayEquals(TestBatches.stored(batch(), 0), log.read(0, 1000, true));
        }
        assertWorksAgain(1);
    }

    @Test
    void lackOfMemoryDuringAFlush() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, ONE_PER_FILE, disk)) {
            failNextFlush();
            assertThrows(OutOfMemoryError.class, () -> log.append(batch()));
            assertRefusesWrites(log);
            assertEquals(0, log.endOffset());
        }
        assertWorksAgain(1); // it was written completely, but not confirmed
    }

    @Test
    void failedFlushInTheBackground() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, FLUSH_LATER, disk)) {
            log.append(batch());
            failNextFlush();
            assertThrows(OutOfMemoryError.class, log::flush);
            assertRefusesWrites(log);
        }
    }

    @Test
    void failedFlushBeforeMessagesAreDeleted() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, FLUSH_LATER, disk)) {
            log.append(batch());
            failNextFlush();
            assertThrows(OutOfMemoryError.class, () -> log.deleteBefore(1));
            assertRefusesWrites(log);
            assertEquals(0, log.startOffset());
        }
    }

    private void failNextFlush() {
        disk.duringNextFlush(() -> {
            throw new OutOfMemoryError("Cannot reserve direct buffer memory");
        });
    }

    private static void assertRefusesWrites(PartitionLog log) {
        assertThrows(IOException.class, () -> log.append(batch()));
        assertThrows(IOException.class, log::flush);
    }

    private void assertWorksAgain(long endOffset) throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, ONE_PER_FILE)) {
            assertEquals(endOffset, log.append(batch()));
        }
    }

    private static byte[] batch() {
        return TestBatches.batch(1, new byte[] {1, 2, 3});
    }
}
