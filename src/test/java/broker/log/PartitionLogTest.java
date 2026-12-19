package broker.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Stream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PartitionLogTest {
    private static final int NO_LIMIT = Integer.MAX_VALUE;
    private static final long ONE_SEGMENT = Long.MAX_VALUE;

    @TempDir
    Path dir;

    @Test
    void newLogIsEmpty() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(ONE_SEGMENT))) {
            assertEquals(0, log.endOffset());
            assertEquals(0, log.read(0, NO_LIMIT, true).length);
        }
    }

    @Test
    void readsReturnTheWholeBatchThatContainsTheOffset() throws Exception {
        byte[] first = TestBatches.batch(3, new byte[] {1});
        byte[] second = TestBatches.batch(2, new byte[] {2, 2});
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(ONE_SEGMENT))) {
            assertEquals(0, log.append(first.clone()));
            assertEquals(3, log.append(second.clone()));
            assertEquals(5, log.endOffset());

            byte[] storedFirst = TestBatches.stored(first, 0);
            byte[] storedSecond = TestBatches.stored(second, 3);
            for (int offset = 0; offset < 3; offset++) {
                assertArrayEquals(TestBatches.join(storedFirst, storedSecond), log.read(offset, NO_LIMIT, true));
            }
            assertArrayEquals(storedSecond, log.read(3, NO_LIMIT, true));
            assertArrayEquals(storedSecond, log.read(4, NO_LIMIT, true));
            assertEquals(0, log.read(5, NO_LIMIT, true).length);
        }
    }

    @Test
    void offsetsOutsideTheLogAreRefused() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(ONE_SEGMENT))) {
            log.append(TestBatches.batch(2, new byte[0]));
            assertThrows(OffsetOutOfRangeException.class, () -> log.read(-1, NO_LIMIT, true));
            assertThrows(OffsetOutOfRangeException.class, () -> log.read(3, NO_LIMIT, true));
        }
    }

    @Test
    void severalBatchesInOneAppendGetConsecutiveOffsets() throws Exception {
        byte[] a = TestBatches.batch(3, new byte[] {1});
        byte[] b = TestBatches.batch(1, new byte[] {2});
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(ONE_SEGMENT))) {
            assertEquals(0, log.append(TestBatches.join(a, b)));
            assertEquals(4, log.endOffset());
            assertArrayEquals(TestBatches.stored(b, 3), log.read(3, NO_LIMIT, true));
        }
    }

    @Test
    void oneBadBatchMeansNothingIsStored() throws Exception {
        byte[] good = TestBatches.batch(1, new byte[] {1});
        byte[] bad = TestBatches.batch(1, new byte[] {2});
        bad[bad.length - 1] ^= 1;
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(ONE_SEGMENT))) {
            assertThrows(InvalidBatchException.class, () -> log.append(TestBatches.join(good, bad)));
            assertThrows(InvalidBatchException.class, () -> log.append(new byte[0]));
            assertEquals(0, log.endOffset());
            assertEquals(0, log.append(good));
        }
    }

    @Test
    void sizeLimitCutsBetweenBatches() throws Exception {
        byte[] batch = TestBatches.batch(1, new byte[39]); // 100 bytes
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(ONE_SEGMENT))) {
            for (int i = 0; i < 5; i++) {
                log.append(batch.clone());
            }
            assertEquals(200, log.read(0, 299, true).length);
            assertEquals(300, log.read(0, 300, true).length);
            assertEquals(100, log.read(0, 99, true).length);
            assertEquals(100, log.read(0, 0, true).length);
            assertEquals(0, log.read(0, 99, false).length);
            assertEquals(100, log.read(4, 1000, true).length);
        }
    }

    /** Compares random appends, reads and restarts with a plain list of batches. */
    @Test
    void behavesLikeAListInMemory() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        long maxSegmentBytes = 1 + random.nextInt(5000);
        List<byte[]> model = new ArrayList<>();
        long end = 0;
        PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(maxSegmentBytes));
        try {
            for (int step = 0; step < 3000; step++) {
                String context = "seed " + seed + ", step " + step;
                int action = random.nextInt(100);
                if (action < 30) {
                    byte[] records = new byte[random.nextInt(300)];
                    random.nextBytes(records);
                    int count = 1 + random.nextInt(20);
                    byte[] batch = TestBatches.batch(count, records);
                    assertEquals(end, log.append(batch.clone()), context);
                    model.add(TestBatches.stored(batch, end));
                    end += count;
                } else if (action < 98) {
                    long offset = random.nextLong(end + 1);
                    int maxBytes = random.nextInt(2000);
                    boolean atLeastOne = random.nextBoolean();
                    assertArrayEquals(expectedRead(model, offset, maxBytes, atLeastOne),
                            log.read(offset, maxBytes, atLeastOne), context);
                } else {
                    log.close();
                    log = PartitionLog.open(dir, LogSettings.flushAlways(maxSegmentBytes));
                }
                assertEquals(end, log.endOffset(), context);
            }
        } finally {
            log.close();
        }
    }

    private static byte[] expectedRead(List<byte[]> model, long offset, int maxBytes, boolean atLeastOne) {
        ByteArrayOutputStream expected = new ByteArrayOutputStream();
        for (byte[] batch : model) {
            ByteBuffer header = ByteBuffer.wrap(batch);
            if (header.getLong(0) + header.getInt(23) < offset) {
                continue;
            }
            boolean fits = expected.size() + batch.length <= maxBytes;
            if (!fits && !(atLeastOne && expected.size() == 0)) {
                break;
            }
            expected.writeBytes(batch);
        }
        return expected.toByteArray();
    }

    @Test
    void readersSeeOnlyCompleteBatchesWhileSeveralWritersAppend() throws Exception {
        int writers = 4;
        int appendsPerWriter = 100;
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(1000));
                ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<List<Long>>> written = new ArrayList<>();
            for (int w = 0; w < writers; w++) {
                written.add(executor.submit(() -> {
                    List<Long> offsets = new ArrayList<>();
                    for (int i = 0; i < appendsPerWriter; i++) {
                        offsets.add(log.append(TestBatches.batch(2, new byte[50])));
                    }
                    return offsets;
                }));
            }
            long total = 2L * writers * appendsPerWriter;
            Future<Void> reader = executor.submit(() -> {
                long next = 0;
                while (next < total) {
                    ByteBuffer data = ByteBuffer.wrap(log.read(next, 500, true));
                    for (int at = 0; at < data.limit(); at += 111) {
                        RecordBatch batch = RecordBatch.readFromProducer(data, at);
                        assertEquals(next, batch.baseOffset());
                        next = batch.nextOffset();
                    }
                }
                return null;
            });
            List<Long> offsets = new ArrayList<>();
            for (Future<List<Long>> result : written) {
                offsets.addAll(result.get());
            }
            reader.get();
            assertEquals(writers * appendsPerWriter, offsets.stream().distinct().count());
            assertEquals(total, log.endOffset());
        }
    }

    /** Every third append starts a new segment here, so readers often reach the end of one while the next appears. */
    @Test
    void readersNeverSkipMessagesWhileSegmentsAreAdded() throws Exception {
        int appends = 2000;
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(250));
                ExecutorService executor = Executors.newFixedThreadPool(4)) {
            List<Future<Void>> readers = new ArrayList<>();
            for (int r = 0; r < 3; r++) {
                readers.add(executor.submit(() -> {
                    long next = 0;
                    while (next < appends) {
                        ByteBuffer data = ByteBuffer.wrap(log.read(next, 1_000_000, true));
                        for (int at = 0; at < data.limit(); at += 100) {
                            assertEquals(next, data.getLong(at));
                            next++;
                        }
                    }
                    return null;
                }));
            }
            for (int i = 0; i < appends; i++) {
                log.append(TestBatches.batch(1, new byte[39]));
            }
            for (Future<Void> reader : readers) {
                reader.get();
            }
        }
    }

    @Test
    void findsTheFirstBatchFromATimeOn() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        int appends = 300;
        long[] times = new long[appends];
        LogSettings settings = LogSettings.flushAlways(50_000);
        try (PartitionLog log = PartitionLog.open(dir, settings)) {
            for (int i = 0; i < appends; i++) {
                times[i] = 10L * i + random.nextInt(200); // clocks differ, so times also go back
                log.append(TestBatches.batch(1, new byte[random.nextInt(3000)], times[i]));
            }
            assertFindsTimes(log, times, seed);
        }
        try (PartitionLog log = PartitionLog.open(dir, settings)) {
            assertFindsTimes(log, times, seed);
        }
    }

    private static void assertFindsTimes(PartitionLog log, long[] times, long seed) throws IOException {
        for (long time = 0; time < 3300; time++) {
            int expected = 0;
            while (expected < times.length && times[expected] < time) {
                expected++;
            }
            assertEquals(expected == times.length ? null : new PartitionLog.OffsetAndTime(expected, times[expected]),
                    log.findByTime(time), "time " + time + ", seed " + seed);
        }
    }

    @Test
    void startsANewSegmentWhenTheCurrentOneIsFull() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(250))) {
            for (int i = 0; i < 5; i++) {
                log.append(TestBatches.batch(10, new byte[39])); // 100 bytes
            }
            log.append(TestBatches.batch(1, new byte[400])); // larger than a segment, so it gets its own
            log.append(TestBatches.batch(1, new byte[39]));
        }
        assertEquals(List.of("00000000000000000000.log", "00000000000000000020.log", "00000000000000000040.log",
                "00000000000000000050.log", "00000000000000000051.log"), segmentFiles());

        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(250))) {
            assertEquals(52, log.endOffset());
            assertEquals(1061, log.read(0, NO_LIMIT, true).length); // reads continue across segments
            assertEquals(300, log.read(19, 350, true).length);
            assertEquals(20, ByteBuffer.wrap(log.read(20, 100, true)).getLong());
        }
    }

    @Test
    void missingSegmentIsRefused() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(1))) {
            for (int i = 0; i < 3; i++) {
                log.append(TestBatches.batch(1, new byte[10]));
            }
        }
        Files.delete(dir.resolve("00000000000000000001.log"));
        assertThrows(IOException.class, () -> PartitionLog.open(dir, LogSettings.flushAlways(1)));
    }

    private List<String> segmentFiles() throws IOException {
        try (Stream<Path> files = Files.list(dir)) {
            return files.map(file -> file.getFileName().toString()).sorted().toList();
        }
    }
}
