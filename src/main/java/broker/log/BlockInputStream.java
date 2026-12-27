package broker.log;

import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.Objects;
import java.util.zip.ZipException;

/** Reads data that was compressed in blocks. The data comes from producers, so it can be anything. */
abstract class BlockInputStream extends InputStream {
    /** Larger blocks are refused, because a whole block has to be in memory. This is also the largest one of LZ4. */
    static final int MAX_BLOCK_BYTES = 4 * 1024 * 1024;

    final InputStream in;
    /** The current block is the part of this array from position to limit. */
    byte[] plain = {};
    int position;
    int limit;

    BlockInputStream(InputStream in) {
        this.in = in;
    }

    /** Sets the fields above to the next block, which may be empty. Returns false if there is none. */
    abstract boolean readBlock() throws IOException;

    private boolean hasMore() throws IOException {
        while (position == limit) {
            if (!readBlock()) {
                return false;
            }
        }
        return true;
    }

    @Override
    public int read() throws IOException {
        return hasMore() ? plain[position++] & 0xFF : -1;
    }

    @Override
    public int read(byte[] target, int offset, int length) throws IOException {
        Objects.checkFromIndexSize(offset, length, target.length);
        if (length == 0) {
            return 0;
        }
        if (!hasMore()) {
            return -1;
        }
        int count = Math.min(length, limit - position);
        System.arraycopy(plain, position, target, offset, count);
        position += count;
        return count;
    }

    byte[] readCompressed(int length) throws IOException {
        byte[] bytes = in.readNBytes(length);
        if (bytes.length < length) {
            throw new EOFException();
        }
        return bytes;
    }

    /** Repeats earlier data. The two parts can overlap, then the new data repeats itself. */
    static void repeat(byte[] data, int at, int distance, int length) {
        if (distance >= length) {
            System.arraycopy(data, at - distance, data, at, length);
        } else {
            for (int i = at; i < at + length; i++) {
                data[i] = data[i - distance];
            }
        }
    }

    static void check(boolean isValid) throws ZipException {
        if (!isValid) {
            throw new ZipException("The compressed data is invalid");
        }
    }
}
