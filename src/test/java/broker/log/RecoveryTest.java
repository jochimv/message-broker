package broker.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Random;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Opens logs that a crash or a broken disk could leave behind. */
class RecoveryTest {
    private static final int NO_LIMIT = Integer.MAX_VALUE;
    private static final byte[] FIRST = TestBatches.stored(TestBatches.batch(3, new byte[] {1, 2, 3}), 0);
    private static final byte[] SECOND = TestBatches.stored(TestBatches.batch(2, new byte[] {4, 5, 6, 7}), 3);
    private static final byte[] LAST = TestBatches.stored(TestBatches.batch(4, new byte[] {8, 9}), 5);

    @TempDir
    Path dir;

    private Path file;

    @BeforeEach
    void setFile() {
        file = dir.resolve("00000000000000000000.log");
    }

    @Test
    void batchCutAtAnyPositionIsRemovedAndEarlierOnesStay() throws Exception {
        for (int length = 0; length < LAST.length; length++) {
            Files.write(file, TestBatches.join(FIRST, SECOND, Arrays.copyOf(LAST, length)));
            assertOnlyLastBatchRemoved("cut to " + length + " bytes");
        }
    }

    @Test
    void lastBatchWithAnyChangedByteIsRemoved() throws Exception {
        for (int i = 0; i < LAST.length; i++) {
            byte[] changed = LAST.clone();
            changed[i] ^= 0x10;
            Files.write(file, TestBatches.join(FIRST, SECOND, changed));
            assertOnlyLastBatchRemoved("changed byte " + i);
        }
    }

    @Test
    void zerosAndGarbageAfterTheLastBatchAreRemoved() throws Exception {
        for (int length : new int[] {1, 60, 61, 5000, 3_000_000}) {
            byte[] tail = new byte[length];
            Files.write(file, TestBatches.join(FIRST, SECOND, tail));
            assertOnlyLastBatchRemoved(length + " zeros");
            new Random(length).nextBytes(tail);
            Files.write(file, TestBatches.join(FIRST, SECOND, tail));
            assertOnlyLastBatchRemoved(length + " random bytes");
        }
    }

    private void assertOnlyLastBatchRemoved(String context) throws Exception {
        byte[] kept = TestBatches.join(FIRST, SECOND);
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(NO_LIMIT))) {
            assertEquals(5, log.endOffset(), context);
            assertArrayEquals(kept, log.read(0, NO_LIMIT, true), context);
            assertArrayEquals(kept, Files.readAllBytes(file), context);
            assertEquals(5, log.append(TestBatches.batch(1, new byte[] {1})), context);
        }
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(NO_LIMIT))) {
            assertEquals(6, log.endOffset(), context);
        }
    }

    @Test
    void intactLogIsNotChanged() throws Exception {
        byte[] all = TestBatches.join(FIRST, SECOND, LAST);
        Files.write(file, all);
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(NO_LIMIT))) {
            assertEquals(9, log.endOffset());
        }
        assertArrayEquals(all, Files.readAllBytes(file));
    }

    @Test
    void batchesLargerThanTheScanChunkAreKept() throws Exception {
        byte[] records = new byte[2_500_000];
        new Random(1).nextBytes(records);
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(NO_LIMIT))) {
            for (int i = 0; i < 3; i++) {
                log.append(TestBatches.batch(1, new byte[700_000]));
                log.append(TestBatches.batch(1, records));
            }
        }
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(NO_LIMIT))) {
            assertEquals(6, log.endOffset());
        }
    }

    @Test
    void anyChangedByteInAnOlderSegmentIsRefusedAndNothingIsRemoved() throws Exception {
        Files.write(dir.resolve("00000000000000000005.log"), LAST);
        byte[] older = TestBatches.join(FIRST, SECOND);
        for (int i = 0; i < older.length; i++) {
            byte[] changed = older.clone();
            changed[i] ^= 0x10;
            Files.write(file, changed);
            assertThrows(IOException.class, () -> PartitionLog.open(dir, LogSettings.flushAlways(NO_LIMIT)), "changed byte " + i);
            assertArrayEquals(changed, Files.readAllBytes(file));
        }
        Files.write(file, older);
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(NO_LIMIT))) {
            assertEquals(9, log.endOffset());
        }
    }

    @Test
    void crashRightAfterStartingASegmentIsHarmless() throws Exception {
        Files.write(file, TestBatches.join(FIRST, SECOND));
        Files.createFile(dir.resolve("00000000000000000005.log"));
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(NO_LIMIT))) {
            assertEquals(5, log.append(TestBatches.batch(1, new byte[] {1})));
        }
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(NO_LIMIT))) {
            assertEquals(6, log.endOffset());
        }
    }
}
