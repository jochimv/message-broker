package broker.log;

import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;

/**
 * Decompresses snappy, see https://github.com/google/snappy/blob/main/format_description.txt
 *
 * <p>Some producers send a single block. The ones in Java send a header of 16 bytes, and then blocks that each come
 * after their size.
 */
final class SnappyInputStream extends BlockInputStream {
    private static final byte[] MAGIC = {(byte) 0x82, 'S', 'N', 'A', 'P', 'P', 'Y', 0};
    private static final int VERSIONS_BYTES = 8;
    /** Data that cannot be compressed gets a little larger. */
    private static final int MAX_COMPRESSED_BYTES = MAX_BLOCK_BYTES + MAX_BLOCK_BYTES / 6 + 32;
    /** Three bytes can stand for at most 64, so a block cannot claim to be much larger than this. */
    private static final int MAX_RATIO = 32;

    private boolean started;
    private boolean hasSizes;

    SnappyInputStream(InputStream in) {
        super(in);
    }

    @Override
    boolean readBlock() throws IOException {
        if (!started) {
            started = true;
            byte[] start = in.readNBytes(MAGIC.length);
            hasSizes = Arrays.equals(start, MAGIC);
            if (!hasSizes) {
                byte[] rest = in.readNBytes(MAX_COMPRESSED_BYTES + 1 - start.length);
                byte[] block = Arrays.copyOf(start, start.length + rest.length);
                System.arraycopy(rest, 0, block, start.length, rest.length);
                decompress(block);
                return true;
            }
            readCompressed(VERSIONS_BYTES);
        }
        if (!hasSizes) {
            return false;
        }
        byte[] size = in.readNBytes(Integer.BYTES);
        if (size.length == 0) {
            return false;
        }
        check(size.length == Integer.BYTES);
        int length = ByteBuffer.wrap(size).getInt();
        check(length >= 0 && length <= MAX_COMPRESSED_BYTES);
        decompress(readCompressed(length));
        return true;
    }

    private void decompress(byte[] block) throws IOException {
        check(block.length <= MAX_COMPRESSED_BYTES);
        int from = 0;
        long size = 0;
        for (int shift = 0; ; shift += 7) {
            check(from < block.length && shift < Integer.SIZE);
            byte current = block[from++];
            size |= (long) (current & 0x7F) << shift;
            if (current >= 0) {
                break;
            }
        }
        check(size <= MAX_BLOCK_BYTES && size <= (long) block.length * MAX_RATIO);
        byte[] out = new byte[(int) size];
        int to = 0;
        while (from < block.length) {
            int tag = block[from++] & 0xFF;
            int type = tag & 3;
            // How many bytes after the tag belong to a number: the length of new data, or the distance of old data.
            int extra = type == 0 ? Math.max(0, (tag >> 2) - 59) : type == 3 ? 4 : type;
            check(extra <= block.length - from);
            long number = 0;
            for (int i = 0; i < extra; i++) {
                number |= (block[from++] & 0xFFL) << 8 * i;
            }
            if (type == 0) {
                long length = 1 + (extra == 0 ? tag >> 2 : number);
                check(length <= block.length - from && length <= out.length - to);
                System.arraycopy(block, from, out, to, (int) length);
                from += (int) length;
                to += (int) length;
            } else {
                int length = type == 1 ? 4 + (tag >> 2 & 7) : 1 + (tag >> 2);
                long distance = type == 1 ? number | (tag >> 5) << 8 : number;
                check(distance > 0 && distance <= to && length <= out.length - to);
                repeat(out, to, (int) distance, length);
                to += length;
            }
        }
        check(to == out.length);
        plain = out;
        position = 0;
        limit = to;
    }
}
