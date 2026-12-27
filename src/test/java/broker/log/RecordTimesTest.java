package broker.log;

import static org.junit.jupiter.api.Assertions.assertEquals;

import broker.log.PartitionLog.OffsetAndTime;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.zip.GZIPOutputStream;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RecordTimesTest {
    private static final int NONE = 0;
    private static final int GZIP = 1;
    private static final int SNAPPY = 2;
    private static final int LZ4 = 3;
    private static final int ZSTD = 4;

    @TempDir
    Path dir;

    @Test
    void readsRecordsWrittenByHand() throws Exception {
        // Each one: length, attributes, time delta, offset delta, no key, value "a", no headers.
        byte[] records = HexFormat.of().parseHex("10" + "00" + "00" + "00" + "01" + "02" + "61" + "00" + "00"
                + "10" + "00" + "8801" + "02" + "01" + "02" + "61" + "00");
        // The first record says 8 bytes, but the parts above are only 7, so one more zero byte fills it up.
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(10_000))) {
            log.append(batch(NONE, 2, records, 1000, 1068));
            assertEquals(new OffsetAndTime(0, 1000), log.findByTime(1000));
            assertEquals(new OffsetAndTime(1, 1068), log.findByTime(1001)); // 0x88 0x01 is 136, which means 68
        }
    }

    /** Compares with a simple search in a list, also for logs that start in the middle of a batch. */
    @Test
    void findsTheExactMessage() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        List<Long> times = new ArrayList<>();
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(5_000))) {
            for (int i = 0; i < 100; i++) {
                long first = times.size() + random.nextInt(100);
                List<Long> batchTimes = new ArrayList<>();
                int count = 1 + random.nextInt(20);
                for (int j = 0; j < count; j++) {
                    batchTimes.add(j == 0 ? first : first + random.nextInt(-50, 200));
                }
                log.append(batch(random.nextInt(4), batchTimes, random));
                times.addAll(batchTimes);
            }
            for (int start = 0; start < times.size(); start += 1 + random.nextInt(200)) {
                log.deleteBefore(start);
                for (long time = -60; time < times.size() + 400; time += 1 + random.nextInt(5)) {
                    assertEquals(expected(times, start, time), log.findByTime(time),
                            "time " + time + " from " + start + ", seed " + seed);
                }
            }
        }
    }

    private static OffsetAndTime expected(List<Long> times, int start, long time) {
        for (int i = start; i < times.size(); i++) {
            if (times.get(i) >= time) {
                return new OffsetAndTime(i, times.get(i));
            }
        }
        return null;
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "",                         // no record at all
        "00",                       // a length without content
        "0f 00 00 00",              // a negative length
        "02 00 00 00",              // a length that is too short for its fields
        "ffffffffffffffffffff 01",  // a number that never ends
        "10 00 00 08 00 00 00 00",  // the offset is not in this batch
        "feffffff0f 00 00 00",      // more data than there is
    })
    void unreadableRecordsLeadToTheStartOfTheBatch(String hex) throws Exception {
        byte[] records = HexFormat.of().parseHex(hex.replace(" ", ""));
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(1000))) {
            log.append(batch(NONE, 2, records, 500, 1000));
            log.append(batch(GZIP, 2, records, 1500, 2000)); // not even gzip
            log.append(batch(GZIP, 2, gzip(records), 2500, 3000));
            log.append(batch(ZSTD, 2, records, 3500, 4000));
            log.append(batch(SNAPPY, 2, records, 4500, 5000));
            log.append(batch(LZ4, 2, records, 5500, 6000));
            assertEquals(new OffsetAndTime(0, 500), log.findByTime(1000));
            assertEquals(new OffsetAndTime(2, 1500), log.findByTime(2000));
            assertEquals(new OffsetAndTime(4, 2500), log.findByTime(3000));
            assertEquals(new OffsetAndTime(6, 3500), log.findByTime(4000));
            assertEquals(new OffsetAndTime(8, 4500), log.findByTime(5000));
            assertEquals(new OffsetAndTime(10, 5500), log.findByTime(6000));
        }
    }

    @Test
    void stopsReadingWhenACompressedBatchIsEnormous() throws Exception {
        ByteArrayOutputStream records = new ByteArrayOutputStream();
        try (OutputStream out = new GZIPOutputStream(records)) {
            ByteArrayOutputStream start = new ByteArrayOutputStream();
            writeVarint(start, RecordTimes.MAX_BYTES + 100);
            start.writeBytes(new byte[] {0, 0, 0});
            out.write(start.toByteArray());
            for (long i = 0; i < 100; i++) {
                out.write(new byte[1024 * 1024]);
            }
        }
        try (PartitionLog log = PartitionLog.open(dir, LogSettings.flushAlways(10_000_000))) {
            log.append(batch(GZIP, 2, records.toByteArray(), 500, 1000));
            assertEquals(new OffsetAndTime(0, 500), log.findByTime(1000));
        }
    }

    private static byte[] batch(int compression, List<Long> times, Random random) throws IOException {
        ByteArrayOutputStream records = new ByteArrayOutputStream();
        for (int i = 0; i < times.size(); i++) {
            ByteArrayOutputStream content = new ByteArrayOutputStream();
            content.write(0);
            writeVarint(content, times.get(i) - times.get(0));
            writeVarint(content, i);
            content.writeBytes(new byte[random.nextInt(100)]);
            writeVarint(records, content.size());
            records.writeBytes(content.toByteArray());
        }
        byte[] bytes = TestCompression.compress(compression, records.toByteArray(), random);
        return batch(compression, times.size(), bytes, times.get(0),
                times.stream().mapToLong(Long::longValue).max().orElseThrow());
    }

    private static byte[] batch(int compression, int count, byte[] records, long firstTime, long latestTime) {
        byte[] batch = TestBatches.batch(count, records, firstTime);
        ByteBuffer.wrap(batch).putShort(21, (short) compression).putLong(35, latestTime);
        return TestBatches.withCrc(batch);
    }

    private static byte[] gzip(byte[] bytes) throws IOException {
        ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (OutputStream out = new GZIPOutputStream(compressed)) {
            out.write(bytes);
        }
        return compressed.toByteArray();
    }

    private static void writeVarint(ByteArrayOutputStream out, long value) {
        long rest = value << 1 ^ value >> 63;
        while ((rest & ~0x7FL) != 0) {
            out.write((int) (rest & 0x7F | 0x80));
            rest >>>= 7;
        }
        out.write((int) rest);
    }
}
