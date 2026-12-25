package broker.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CompactionTest {
    private static final int MANY = 1_000_000;
    private static final long NOW = 100 * Compaction.DELETION_MILLIS;
    private static final long LONG_AGO = NOW - 2 * Compaction.DELETION_MILLIS;
    private static final int NONE = 0;
    private static final int GZIP = 1;
    private static final int SNAPPY = 2;
    private static final int TRANSACTIONAL = 0x10;
    /** Every batch gets its own file. */
    private static final LogSettings ONE_PER_FILE = LogSettings.flushAlways(1);

    @TempDir
    Path dir;

    /** The key and value can be null. */
    private record Message(String key, String value, long time) {
    }

    @Test
    void onlyTheLatestMessageOfAKeyStays() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, ONE_PER_FILE)) {
            log.append(batch(NONE, message("a", "1"), message("b", "1"), message(null, "x"), message("a", "2")));
            log.append(batch(GZIP, message("a", "3"), message("c", "1")));
            log.append(batch(NONE, message("c", "2")));
            log.append(batch(NONE, message("b", "2"))); // the newest file is not looked at
            assertEquals(2, log.compact(NOW, MANY));
            assertEquals(Map.of(1L, "b=1", 2L, "null=x", 4L, "a=3", 6L, "c=2", 7L, "b=2"), readAll(log));
            assertEquals(0, log.compact(NOW, MANY)); // nothing is new
            assertEquals(8, log.endOffset());
        }
        try (PartitionLog log = PartitionLog.open(dir, ONE_PER_FILE)) {
            assertEquals(Map.of(1L, "b=1", 2L, "null=x", 4L, "a=3", 6L, "c=2", 7L, "b=2"), readAll(log));
        }
    }

    @Test
    void deletedKeysDisappearAfterADay() throws Exception {
        try (PartitionLog log = PartitionLog.open(dir, ONE_PER_FILE)) {
            log.append(batch(NONE, message("old", "1"), message("new", "1")));
            log.append(batch(NONE, new Message("old", null, LONG_AGO), new Message("new", null, NOW)));
            log.append(batch(NONE, message("z", "")));
            log.compact(NOW, MANY);
            assertEquals(Map.of(3L, "new=null", 4L, "z="), readAll(log));
        }
    }

    @Test
    void batchesThatCannotBeReadAreKeptAndSoAreLaterDeletions() throws Exception {
        for (int unreadable : List.of(SNAPPY, TRANSACTIONAL)) {
            Path logDir = dir.resolve("log-" + unreadable);
            try (PartitionLog log = PartitionLog.open(logDir, ONE_PER_FILE)) {
                Message deletion = new Message("a", null, LONG_AGO);
                log.append(batch(NONE, deletion));
                byte[] unknown = batch(unreadable, message("a", "1"));
                log.append(unknown.clone());
                log.append(batch(NONE, deletion));
                log.append(batch(NONE, message("z", "")));
                log.compact(NOW, MANY);
                assertArrayEquals(TestBatches.stored(unknown, 1), log.read(1, 1, true));
                assertEquals(1, header(log.read(2, 1, true)).recordCount());
                assertEquals(0, header(log.read(0, 1, true)).recordCount());
            }
        }
    }

    @Test
    void emptyBatchesAreJoinedAndTheNumbersOfProducersAreKept() throws Exception {
        LogSettings settings = LogSettings.flushAlways(2000);
        byte[] last = null;
        try (PartitionLog log = PartitionLog.open(dir, settings)) {
            for (int i = 0; i < 20; i++) {
                last = batch(NONE, message("k", "v"));
                ByteBuffer.wrap(last).putLong(43, 7).putShort(51, (short) 0).putInt(53, i);
                log.append(TestBatches.withCrc(last).clone());
            }
            while (log.compact(NOW, MANY) == 0) {
                log.append(batch(NONE, message("k", "x".repeat(500))));
            }
            RecordBatch first = header(log.read(0, 1, true));
            assertEquals(0, first.recordCount());
            assertEquals(15, first.nextOffset());
        }
        try (PartitionLog log = PartitionLog.open(dir, settings)) {
            assertEquals(19, log.append(last.clone())); // recognised as a repeated batch
        }
    }

    @Test
    void anInterruptedCompactionIsCleanedUp() throws Exception {
        PartitionLog.open(dir, ONE_PER_FILE).close();
        Path leftover = Files.writeString(dir.resolve(Segment.fileName(0) + ".compacting"), "half");
        PartitionLog.open(dir, ONE_PER_FILE).close();
        assertFalse(Files.exists(leftover));
        Files.writeString(leftover, "half");
        PartitionLog.delete(dir);
        assertFalse(Files.exists(dir));
    }

    /** Compares with a map, with few keys in memory, restarts, deleted messages and readers of every offset. */
    @Test
    void theLatestValuesNeverChange() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int round = 0; round < 6; round++) {
            String context = "seed " + seed + ", round " + round;
            Path logDir = dir.resolve("round-" + round);
            LogSettings settings = new LogSettings(200 + random.nextInt(2000), 1000); // flushing would be slow
            int keys = 1 + random.nextInt(60);
            boolean withUnreadable = random.nextBoolean();
            Map<Long, String> written = new TreeMap<>();
            Map<String, String> latest = new HashMap<>();
            PartitionLog log = PartitionLog.open(logDir, settings);
            int changedFiles = 0;
            try {
                for (int i = 0; i < 300; i++) {
                    Message[] messages = new Message[1 + random.nextInt(6)];
                    int type = withUnreadable && random.nextInt(20) == 0 ? SNAPPY : random.nextInt(2);
                    long offset = log.endOffset();
                    for (int j = 0; j < messages.length; j++) {
                        String key = type == SNAPPY ? "unknown" : random.nextInt(30) == 0 ? null : "k" + random.nextInt(keys);
                        String value = random.nextInt(4) == 0 ? null : "v" + random.nextInt(1000);
                        messages[j] = new Message(key, value, random.nextBoolean() ? NOW : LONG_AGO);
                        if (type != SNAPPY) {
                            written.put(offset + j, key + "=" + value);
                            if (key != null) {
                                latest.put(key, value);
                            }
                        }
                    }
                    log.append(batch(type, messages));
                    if (random.nextInt(10) == 0) {
                        changedFiles += log.compact(NOW, random.nextBoolean() ? MANY : 1 + random.nextInt(keys));
                        checkContent(log, written, latest, context);
                    }
                    if (random.nextInt(50) == 0) {
                        log.close();
                        log = PartitionLog.open(logDir, settings);
                        checkContent(log, written, latest, context);
                    }
                }
                assertTrue(changedFiles > 0, context);
            } finally {
                log.close();
            }
        }
    }

    private static void checkContent(PartitionLog log, Map<Long, String> written, Map<String, String> latest,
            String context) throws Exception {
        Map<Long, String> found = readAll(log);
        Map<String, String> state = new HashMap<>();
        for (Map.Entry<Long, String> entry : found.entrySet()) {
            assertEquals(written.get(entry.getKey()), entry.getValue(), context);
            String[] parts = entry.getValue().split("=", 2);
            state.put(parts[0], parts[1]);
        }
        written.forEach((offset, text) -> assertTrue(!text.startsWith("null=") || found.containsKey(offset), context));
        latest.forEach((key, value) -> { // a deleted key can be gone completely, but no old value may come back
            if (value != null || state.containsKey(key)) {
                assertEquals(String.valueOf(value), state.get(key), key + ", " + context);
            }
        });
        for (long offset = 0; offset < log.endOffset(); offset++) {
            RecordBatch batch = header(log.read(offset, 1, true));
            assertTrue(batch.baseOffset() <= offset && offset < batch.nextOffset(), context);
        }
    }

    @Test
    void filesCanBeReplacedWhileWritersWaitForAFlush() throws Exception {
        AtomicBoolean done = new AtomicBoolean();
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(200), new PowerLossDisk(1));
                ExecutorService executor = Executors.newFixedThreadPool(8)) {
            List<Future<Integer>> writers = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                String key = "k" + i;
                writers.add(executor.submit(() -> {
                    int count = 0;
                    for (; !done.get(); count++) {
                        log.append(batch(NONE, message(key, "v" + count)));
                    }
                    return count;
                }));
            }
            int changedFiles = 0;
            long end = System.nanoTime() + 1_500_000_000L;
            while (System.nanoTime() < end) {
                changedFiles += log.compact(NOW, MANY);
            }
            done.set(true);
            for (int i = 0; i < 8; i++) {
                int count = writers.get(i).get();
                assertTrue(count > 0);
                String last = "k" + i + "=v" + (count - 1);
                assertTrue(readAll(log).containsValue(last), last);
            }
            assertTrue(changedFiles > 0);
        }
    }

    @Test
    void aLogCanBeDeletedWhileItIsCompacted() throws Exception {
        Random random = new Random();
        for (int round = 0; round < 30; round++) {
            Path logDir = dir.resolve("round-" + round);
            PartitionLog log = PartitionLog.open(logDir, new LogSettings(300, 1000));
            for (int i = 0; i < 200; i++) {
                log.append(batch(NONE, message("k" + i % 3, "v" + i)));
            }
            Thread compaction = Thread.ofPlatform().start(() -> {
                try {
                    log.compact(NOW, MANY);
                } catch (IOException e) {
                    // closed meanwhile
                }
            });
            Thread.sleep(0, random.nextInt(1_000_000));
            Thread.sleep(random.nextInt(20));
            log.close();
            PartitionLog.delete(logDir);
            compaction.join();
            assertFalse(Files.exists(logDir), "round " + round);
        }
    }

    @Test
    void readersNeverMissAMessageWhileFilesAreReplaced() throws Exception {
        AtomicBoolean done = new AtomicBoolean();
        try (PartitionLog log = PartitionLog.open(dir, new LogSettings(500, 1000));
                ExecutorService executor = Executors.newFixedThreadPool(5)) {
            List<Future<Integer>> readers = new ArrayList<>();
            for (int i = 0; i < 4; i++) {
                readers.add(executor.submit(() -> {
                    int passes = 0;
                    while (!done.get()) {
                        long offset = 0;
                        while (offset < log.endOffset()) {
                            byte[] batches = log.read(offset, 700, true);
                            RecordBatch first = header(batches); // can start earlier if it was joined meanwhile
                            assertTrue(first.baseOffset() <= offset && offset < first.nextOffset());
                            offset = first.baseOffset();
                            for (int at = 0; at < batches.length; ) {
                                RecordBatch batch = RecordBatch.readHeader(ByteBuffer.wrap(batches), at);
                                assertEquals(offset, batch.baseOffset());
                                offset = batch.nextOffset();
                                at += (int) batch.totalBytes();
                            }
                        }
                        assertNull(log.findByTime(NOW + 1));
                        passes++;
                    }
                    return passes;
                }));
            }
            int changedFiles = 0;
            for (int i = 0; i < 2000; i++) {
                log.append(batch(NONE, message("k" + i % 7, "v" + i)));
                changedFiles += log.compact(NOW, MANY);
            }
            done.set(true);
            for (Future<Integer> reader : readers) {
                assertTrue(reader.get() > 0);
            }
            assertTrue(changedFiles > 10);
        }
    }

    /** Returns a batch with one message that has this key. */
    static byte[] keyed(String key) throws IOException {
        return batch(NONE, message(key, "value"));
    }

    private static Message message(String key, String value) {
        return new Message(key, value, NOW);
    }

    private static RecordBatch header(byte[] batches) {
        return RecordBatch.readHeader(ByteBuffer.wrap(batches), 0);
    }

    /** Returns "key=value" by offset, without the batches that the broker cannot read. */
    private static Map<Long, String> readAll(PartitionLog log) throws Exception {
        Map<Long, String> found = new TreeMap<>();
        long offset = 0;
        while (offset < log.endOffset()) {
            byte[] bytes = log.read(offset, 1, true);
            RecordBatch batch = header(bytes);
            assertTrue(batch.hasValidCrc(ByteBuffer.wrap(bytes), 0));
            offset = batch.nextOffset();
            if (!batch.isUncompressed() && !batch.isGzip() || batch.isTransactional()) {
                continue;
            }
            byte[] records = new byte[bytes.length - 61];
            System.arraycopy(bytes, 61, records, 0, records.length);
            ByteBuffer in = ByteBuffer.wrap(batch.isGzip()
                    ? new GZIPInputStream(new ByteArrayInputStream(records)).readAllBytes() : records);
            for (int i = 0; i < batch.recordCount(); i++) {
                readVarint(in);
                in.get();
                readVarint(in);
                long at = batch.baseOffset() + readVarint(in);
                String text = readText(in) + "=" + readText(in);
                assertEquals(0, readVarint(in));
                found.put(at, text);
            }
            assertFalse(in.hasRemaining());
        }
        return found;
    }

    private static byte[] batch(int attributes, Message... messages) throws IOException {
        ByteArrayOutputStream records = new ByteArrayOutputStream();
        long latest = Long.MIN_VALUE;
        for (int i = 0; i < messages.length; i++) {
            ByteArrayOutputStream content = new ByteArrayOutputStream();
            content.write(0);
            writeVarint(content, messages[i].time - messages[0].time);
            writeVarint(content, i);
            writeText(content, messages[i].key);
            writeText(content, messages[i].value);
            writeVarint(content, 0);
            writeVarint(records, content.size());
            records.writeBytes(content.toByteArray());
            latest = Math.max(latest, messages[i].time);
        }
        byte[] bytes = records.toByteArray();
        if (attributes == GZIP) {
            ByteArrayOutputStream compressed = new ByteArrayOutputStream();
            try (OutputStream out = new GZIPOutputStream(compressed)) {
                out.write(bytes);
            }
            bytes = compressed.toByteArray();
        }
        byte[] batch = TestBatches.batch(messages.length, bytes, messages[0].time);
        ByteBuffer.wrap(batch).putShort(21, (short) attributes).putLong(35, latest);
        if (attributes == TRANSACTIONAL) {
            ByteBuffer.wrap(batch).putLong(43, 5).putShort(51, (short) 0).putInt(53, 0);
        }
        return TestBatches.withCrc(batch);
    }

    private static void writeText(ByteArrayOutputStream out, String text) {
        if (text == null) {
            writeVarint(out, -1);
        } else {
            writeVarint(out, text.length());
            out.writeBytes(text.getBytes(StandardCharsets.US_ASCII));
        }
    }

    private static String readText(ByteBuffer in) {
        int length = (int) readVarint(in);
        if (length == -1) {
            return null;
        }
        byte[] text = new byte[length];
        in.get(text);
        return new String(text, StandardCharsets.US_ASCII);
    }

    private static void writeVarint(ByteArrayOutputStream out, long value) {
        long rest = value << 1 ^ value >> 63;
        while ((rest & ~0x7FL) != 0) {
            out.write((int) (rest & 0x7F | 0x80));
            rest >>>= 7;
        }
        out.write((int) rest);
    }

    private static long readVarint(ByteBuffer in) {
        long value = 0;
        int shift = 0;
        byte current;
        do {
            current = in.get();
            value |= (long) (current & 0x7F) << shift;
            shift += 7;
        } while (current < 0);
        return value >>> 1 ^ -(value & 1);
    }
}
