package broker.log;

import java.io.IOException;
import java.io.InputStream;
import java.util.zip.GZIPInputStream;

/** How the messages of a batch are compressed. The numbers are part of the protocol. */
final class Compression {
    static final int NONE = 0;
    static final int GZIP = 1;
    static final int SNAPPY = 2;
    static final int LZ4 = 3;
    /** Java cannot read it, and it is much more complicated than the others. */
    static final int ZSTD = 4;

    private Compression() {
    }

    static boolean canRead(int type) {
        return type >= NONE && type < ZSTD;
    }

    /**
     * The stream throws a ZipException or an EOFException if the producer sent nonsense.
     *
     * @param type one that can be read
     */
    static InputStream decompress(int type, InputStream in) throws IOException {
        return switch (type) {
            case NONE -> in;
            case GZIP -> new GZIPInputStream(in);
            case SNAPPY -> new SnappyInputStream(in);
            case LZ4 -> new Lz4InputStream(in);
            default -> throw new IllegalArgumentException("Cannot read compression type " + type);
        };
    }
}
