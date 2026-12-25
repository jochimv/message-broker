package broker.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Killing the process does not test flushing, because the operating system still has the data. This does. */
class PowerLossTest {
    private static final long MAX_SEGMENT_BYTES = 700;

    @TempDir
    Path dir;

    @Test
    void confirmedMessagesSurviveAPowerLoss() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        List<byte[]> confirmed = new ArrayList<>();
        long end = 0;
        for (int round = 0; round < 100; round++) {
            String context = "seed " + seed + ", round " + round;
            PowerLossDisk disk = new PowerLossDisk();
            try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(MAX_SEGMENT_BYTES), disk)) {
                assertStored(confirmed, log, context);
                for (int i = random.nextInt(10); i > 0; i--) {
                    int count = 1 + random.nextInt(5);
                    byte[] batch = TestBatches.batch(count, new byte[random.nextInt(200)]);
                    log.append(batch.clone());
                    confirmed.add(TestBatches.stored(batch, end));
                    end += count;
                }
            }
            disk.losePower(random);
        }
    }

    /** Many threads share each flush. Whatever was confirmed or visible before the power loss is still there. */
    @Test
    @Timeout(120)
    void messagesFromManyThreadsSurviveAPowerLoss() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        int checked = 0;
        for (int round = 0; round < 30 || checked <= 100; round++) { // slow computers need more rounds
            String context = "seed " + seed + ", round " + round;
            Path copy = Files.createDirectories(dir.resolve("copy-" + round));
            int batchesPerFile = List.of(2, 3, 5, 10_000).get(random.nextInt(4));
            LogSettings settings = LogSettings.flushAlways(batchesPerFile * 64);
            PowerLossDisk disk = new PowerLossDisk(random.nextInt(3));
            Map<Long, byte[]> confirmed = new ConcurrentHashMap<>();
            Map<Long, byte[]> expected;
            long visibleEnd;
            AtomicBoolean done = new AtomicBoolean();
            try (PartitionLog log = PartitionLog.open(dir.resolve("log-" + round), settings, disk);
                    ExecutorService executor = Executors.newFixedThreadPool(8)) {
                List<Future<Void>> writers = new ArrayList<>();
                for (int i = 0; i < 8; i++) {
                    int producer = i;
                    writers.add(executor.submit(() -> {
                        for (int number = 0; !done.get(); number++) {
                            byte[] batch = TestBatches.numbered(1, producer, 0, number);
                            long offset = log.append(batch.clone());
                            assertTrue(log.endOffset() > offset);
                            assertEquals(offset, log.append(batch.clone())); // repeated
                            confirmed.put(offset, TestBatches.stored(batch, offset));
                        }
                        return null;
                    }));
                }
                Thread.sleep(random.nextInt(30));
                expected = Map.copyOf(confirmed);
                visibleEnd = log.endOffset();
                disk.copyAfterPowerLoss(random, copy);
                done.set(true);
                for (Future<Void> writer : writers) {
                    writer.get();
                }
                assertEquals(confirmed.size(), log.endOffset());
            }
            try (PartitionLog log = PartitionLog.open(copy, settings)) {
                assertTrue(log.endOffset() >= visibleEnd, context);
                for (Map.Entry<Long, byte[]> entry : expected.entrySet()) {
                    assertArrayEquals(entry.getValue(), log.read(entry.getKey(), 1, true), context);
                }
            }
            checked += expected.size();
        }
    }

    /** With interval flushing, everything up to the last flush survives, and the log always opens again. */
    @Test
    void messagesSurviveUpToTheLastBackgroundFlush() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int round = 0; round < 50; round++) {
            String context = "seed " + seed + ", round " + round;
            Path roundDir = dir.resolve("round-" + round);
            LogSettings settings = new LogSettings(MAX_SEGMENT_BYTES, 1000);
            PowerLossDisk disk = new PowerLossDisk();
            PartitionLog log = PartitionLog.open(roundDir, settings, disk);
            List<byte[]> flushed = new ArrayList<>();
            int flushAfter = random.nextInt(20);
            for (int i = 0; i < 20; i++) {
                byte[] batch = TestBatches.batch(1, new byte[random.nextInt(200)]);
                log.append(batch.clone());
                if (i < flushAfter) {
                    flushed.add(TestBatches.stored(batch, i));
                }
                if (i == flushAfter - 1) {
                    log.flush();
                }
            }
            disk.losePower(random); // before closing, because that would flush
            log.close();
            try (PartitionLog reopened = PartitionLog.open(roundDir, settings, new PowerLossDisk())) {
                assertStored(flushed, reopened, context);
            }
        }
    }

    private static void assertStored(List<byte[]> confirmed, PartitionLog log, String context) throws Exception {
        byte[] expected = TestBatches.join(confirmed.toArray(new byte[0][]));
        byte[] actual = log.read(0, Integer.MAX_VALUE, true);
        assertTrue(actual.length >= expected.length, context);
        assertArrayEquals(expected, Arrays.copyOf(actual, expected.length), context);
    }
}
