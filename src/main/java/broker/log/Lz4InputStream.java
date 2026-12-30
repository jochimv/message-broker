package broker.log;

import java.io.IOException;
import java.io.InputStream;

/**
 * Decompresses one LZ4 frame, see https://github.com/lz4/lz4/tree/dev/doc
 *
 * <p>The checksums inside are skipped, because the whole batch has one that was checked already.
 */
final class Lz4InputStream extends BlockInputStream {
    private static final int MAGIC = 0x184D2204;
    private static final int STORED_BLOCK = 1 << 31;
    /** A block can repeat this much from the blocks before it. */
    private static final int WINDOW_BYTES = 64 * 1024;
    private static final int MIN_REPEATED = 4;
    /** One byte can stand for at most so many. */
    private static final int MAX_RATIO = 255;

    private int maxBlock;
    private boolean isIndependent;
    private boolean hasBlockChecksums;
    private boolean started;
    private boolean finished;

    Lz4InputStream(InputStream in) {
        super(in);
    }

    @Override
    boolean readBlock() throws IOException {
        if (!started) {
            readHeader();
            started = true;
        }
        if (finished) {
            return false;
        }
        int size = readInt();
        if (size == 0) {
            finished = true;
            return false;
        }
        boolean isStored = (size & STORED_BLOCK) != 0;
        int length = size & ~STORED_BLOCK;
        check(length <= maxBlock);
        byte[] block = readCompressed(length);
        if (hasBlockChecksums) {
            readInt();
        }
        // The array starts with the end of the data so far.
        int history = isIndependent ? 0 : Math.min(limit, WINDOW_BYTES);
        // Every batch can claim to have the largest blocks, so only as much memory is used as this one can need.
        int maxPlain = (int) Math.min(maxBlock, isStored ? length : (long) length * MAX_RATIO);
        byte[] earlier = plain;
        if (plain.length < history + maxPlain) {
            plain = new byte[Math.min(WINDOW_BYTES + maxBlock, Math.max(history + maxPlain, 2 * plain.length))];
        }
        System.arraycopy(earlier, limit - history, plain, 0, history);
        position = history;
        limit = history; // nothing to read yet, in case this block is invalid
        if (isStored) {
            System.arraycopy(block, 0, plain, history, length);
            limit = history + length;
        } else {
            limit = decompress(block, history, history + maxPlain);
        }
        return true;
    }

    private void readHeader() throws IOException {
        check(readInt() == MAGIC);
        byte[] descriptor = readCompressed(2);
        int flags = descriptor[0];
        int sizeCode = descriptor[1] >> 4 & 7;
        boolean hasDictionary = (flags & 0x01) != 0;
        check((flags >> 6 & 3) == 1 && !hasDictionary && sizeCode >= 4);
        isIndependent = (flags & 0x20) != 0;
        hasBlockChecksums = (flags & 0x10) != 0;
        boolean hasContentSize = (flags & 0x08) != 0;
        readCompressed((hasContentSize ? Long.BYTES : 0) + 1); // and a checksum of the header
        maxBlock = 1 << 8 + 2 * sizeCode;
    }

    /** Lowest byte first. */
    private int readInt() throws IOException {
        byte[] bytes = readCompressed(Integer.BYTES);
        return bytes[0] & 0xFF | (bytes[1] & 0xFF) << 8 | (bytes[2] & 0xFF) << 16 | bytes[3] << 24;
    }

    /** Writes the data to the index {@code start} and returns the index after its end. */
    private int decompress(byte[] block, int start, int end) throws IOException {
        int to = start;
        int from = 0;
        while (true) {
            check(from < block.length);
            int token = block[from++] & 0xFF;
            int length = token >> 4;
            if (length == 15) {
                int next;
                do {
                    check(from < block.length);
                    next = block[from++] & 0xFF;
                    length += next; // cannot overflow, because a block has at most 4 MB
                } while (next == 255);
            }
            check(length <= block.length - from && length <= end - to);
            System.arraycopy(block, from, plain, to, length);
            from += length;
            to += length;
            if (from == block.length) {
                return to; // the last part has only new data
            }

            check(block.length - from >= Short.BYTES);
            int distance = block[from] & 0xFF | (block[from + 1] & 0xFF) << 8;
            from += Short.BYTES;
            length = token & 15;
            if (length == 15) {
                int next;
                do {
                    check(from < block.length);
                    next = block[from++] & 0xFF;
                    length += next;
                } while (next == 255);
            }
            length += MIN_REPEATED;
            check(distance > 0 && distance <= to && length <= end - to);
            repeat(plain, to, distance, length);
            to += length;
        }
    }
}
