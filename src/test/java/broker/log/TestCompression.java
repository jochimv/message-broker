package broker.log;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.zip.GZIPOutputStream;

/** Compresses like a producer. It picks different features of the formats at random, and is not good at it. */
final class TestCompression {
    private static final int MAX_DISTANCE = 65_535;

    private TestCompression() {
    }

    static byte[] compress(int type, byte[] data, Random random) throws IOException {
        return switch (type) {
            case Compression.GZIP -> gzip(data);
            case Compression.SNAPPY -> random.nextBoolean() ? snappyBlock(data, random) : snappyWithSizes(data, random);
            case Compression.LZ4 -> lz4(data, random);
            default -> data;
        };
    }

    private static byte[] gzip(byte[] data) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        try (OutputStream gzip = new GZIPOutputStream(out)) {
            gzip.write(data);
        }
        return out.toByteArray();
    }

    /** Receives the parts of the data: first some new bytes, then some that repeat earlier ones. */
    private interface Parts {
        /** @param length 0 at the end */
        void add(int newStart, int newEnd, int distance, int length);
    }

    /** @param reach the index of the first byte that can be repeated */
    private static void split(byte[] data, int start, int end, int reach, Random random, Parts parts) {
        Map<Integer, Integer> seen = new HashMap<>();
        for (int i = reach; i < start; i++) {
            seen.put(four(data, i), i);
        }
        int newStart = start;
        for (int at = start; at + 4 <= end; ) {
            Integer earlier = seen.put(four(data, at), at);
            if (earlier == null || at - earlier > MAX_DISTANCE || random.nextInt(8) == 0) {
                at++;
                continue;
            }
            int length = 4;
            while (at + length < end && data[earlier + length] == data[at + length]) {
                length++;
            }
            parts.add(newStart, at, at - earlier, length);
            at += length;
            newStart = at;
        }
        parts.add(newStart, end, 0, 0);
    }

    private static int four(byte[] data, int at) {
        return ByteBuffer.wrap(Arrays.copyOfRange(data, at, at + 4)).getInt();
    }

    static byte[] snappyWithSizes(byte[] data, Random random) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        out.writeBytes(new byte[] {(byte) 0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0, 0, 0, 0, 1, 0, 0, 0, 1});
        for (int at = 0; at < data.length; ) {
            int end = Math.min(data.length, at + 1 + random.nextInt(40_000));
            byte[] block = snappyBlock(Arrays.copyOfRange(data, at, end), random);
            out.writeBytes(ByteBuffer.allocate(4).putInt(block.length).array());
            out.writeBytes(block);
            at = end;
        }
        return out.toByteArray();
    }

    static byte[] snappyBlock(byte[] data, Random random) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        int size = data.length;
        for (; size > 127; size >>>= 7) {
            out.write(size & 127 | 128);
        }
        out.write(size);
        split(data, 0, data.length, 0, random, (newStart, newEnd, distance, length) -> {
            if (newEnd > newStart) {
                int number = newEnd - newStart - 1;
                int smallest = number < 60 ? 0 : number < 1 << 8 ? 1 : number < 1 << 16 ? 2 : number < 1 << 24 ? 3 : 4;
                int bytes = random.nextInt(smallest, 5);
                out.write((bytes == 0 ? number : 59 + bytes) << 2);
                writeLowestFirst(out, number, bytes);
                out.write(data, newStart, newEnd - newStart);
            }
            while (length > 0) {
                int part = Math.min(length, 1 + random.nextInt(64));
                if (part >= 4 && part <= 11 && distance < 2048) {
                    out.write(distance >> 8 << 5 | part - 4 << 2 | 1);
                    out.write(distance);
                } else {
                    boolean isLong = random.nextBoolean();
                    out.write(part - 1 << 2 | (isLong ? 3 : 2));
                    writeLowestFirst(out, distance, isLong ? 4 : 2);
                }
                length -= part;
            }
        });
        return out.toByteArray();
    }

    static byte[] lz4(byte[] data, Random random) {
        boolean independent = random.nextBoolean();
        boolean blockChecksums = random.nextBoolean();
        boolean contentSize = random.nextBoolean();
        boolean contentChecksum = random.nextBoolean();
        int sizeCode = random.nextInt(4, 8);
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        writeLowestFirst(out, 0x184D2204, 4);
        out.write(0x40 | (independent ? 0x20 : 0) | (blockChecksums ? 0x10 : 0) | (contentSize ? 8 : 0)
                | (contentChecksum ? 4 : 0));
        out.write(sizeCode << 4);
        if (contentSize) {
            writeLowestFirst(out, data.length, 4);
            writeLowestFirst(out, 0, 4);
        }
        out.write(0); // the checksums are not correct, because nobody looks at them
        for (int at = 0; at < data.length; ) {
            int end = Math.min(data.length, at + 1 + random.nextInt(1 << 8 + 2 * sizeCode));
            byte[] block = lz4Block(data, at, end, independent ? at : Math.max(0, at - MAX_DISTANCE), random);
            if (block.length > end - at || random.nextInt(5) == 0) {
                writeLowestFirst(out, end - at | 1 << 31, 4);
                out.write(data, at, end - at);
            } else {
                writeLowestFirst(out, block.length, 4);
                out.writeBytes(block);
            }
            if (blockChecksums) {
                writeLowestFirst(out, 0, 4);
            }
            at = end;
        }
        writeLowestFirst(out, 0, contentChecksum ? 8 : 4);
        return out.toByteArray();
    }

    private static byte[] lz4Block(byte[] data, int start, int end, int reach, Random random) {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        split(data, start, end, reach, random, (newStart, newEnd, distance, length) -> {
            int added = newEnd - newStart;
            int repeated = Math.max(0, length - 4);
            out.write(Math.min(15, added) << 4 | Math.min(15, repeated));
            writeRest(out, added);
            out.write(data, newStart, added);
            if (length > 0) {
                writeLowestFirst(out, distance, 2);
                writeRest(out, repeated);
            }
        });
        return out.toByteArray();
    }

    /** The part of an LZ4 length that does not fit into four bits. */
    private static void writeRest(ByteArrayOutputStream out, int length) {
        if (length >= 15) {
            int rest = length - 15;
            for (; rest >= 255; rest -= 255) {
                out.write(255);
            }
            out.write(rest);
        }
    }

    private static void writeLowestFirst(ByteArrayOutputStream out, int value, int bytes) {
        for (int i = 0; i < bytes; i++) {
            out.write(i < 4 ? value >> 8 * i : 0);
        }
    }
}
