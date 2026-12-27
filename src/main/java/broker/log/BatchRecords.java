package broker.log;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Predicate;
import java.util.zip.GZIPOutputStream;

/** The messages of one batch, to be able to leave some of them out. */
final class BatchRecords {
    /** Larger batches are not opened, because all their messages have to be in memory, more than once. */
    static final int MAX_BYTES = Math.clamp(Runtime.getRuntime().maxMemory() / 16, 1024 * 1024, 64 * 1024 * 1024);

    /**
     * One message. It takes the bytes from start to end.
     *
     * @param key null if it has none
     */
    record Entry(long offset, long time, ByteBuffer key, boolean hasValue, int start, int end) {
    }

    private final RecordBatch batch;
    private final byte[] header;
    private final byte[] plain;
    private final List<Entry> entries;

    private BatchRecords(RecordBatch batch, byte[] header, byte[] plain, List<Entry> entries) {
        this.batch = batch;
        this.header = header;
        this.plain = plain;
        this.entries = entries;
    }

    List<Entry> entries() {
        return entries;
    }

    /**
     * Returns null if the messages cannot be read, or if they belong to a transaction. Whether those count depends on
     * how it ends.
     */
    static BatchRecords open(Segment segment, long position, RecordBatch batch) throws IOException {
        return batch.totalBytes() > MAX_BYTES ? null : open(batch, segment.readBatch(position, batch));
    }

    private static BatchRecords open(RecordBatch batch, byte[] bytes) {
        if (batch.isTransactional() || batch.isControl() || batch.hasOneTimeForAll()
                || !Compression.canRead(batch.compression())) {
            return null;
        }
        try {
            byte[] plain = decompress(batch, bytes);
            if (plain.length > MAX_BYTES) {
                return null;
            }
            byte[] header = new byte[RecordBatch.HEADER_BYTES];
            System.arraycopy(bytes, 0, header, 0, header.length);
            return new BatchRecords(batch, header, plain, parse(batch, ByteBuffer.wrap(plain)));
        } catch (IOException | IllegalArgumentException | BufferUnderflowException e) {
            return null; // the producer sent nonsense, which only the readers have to deal with
        }
    }

    private static byte[] decompress(RecordBatch batch, byte[] bytes) throws IOException {
        InputStream records = new ByteArrayInputStream(bytes, RecordBatch.HEADER_BYTES,
                bytes.length - RecordBatch.HEADER_BYTES);
        try (InputStream in = Compression.decompress(batch.compression(), records)) {
            return in.readNBytes(MAX_BYTES + 1);
        }
    }

    private static List<Entry> parse(RecordBatch batch, ByteBuffer in) {
        List<Entry> entries = new ArrayList<>();
        long previousDelta = -1;
        while (in.hasRemaining()) {
            int start = in.position();
            int length = readLength(in);
            int end = in.position() + length;
            in.get(); // attributes, not used by any version so far
            long time = batch.firstTimestamp() + readVarint(in);
            long delta = readVarint(in);
            ByteBuffer key = readBytes(in);
            boolean hasValue = readBytes(in) != null;
            if (in.position() > end || delta <= previousDelta || delta > batch.lastOffsetDelta()) {
                throw new IllegalArgumentException();
            }
            in.position(end); // skips the headers of the message
            entries.add(new Entry(batch.baseOffset() + delta, time, key, hasValue, start, end));
            previousDelta = delta;
        }
        if (entries.size() != batch.recordCount()) {
            throw new IllegalArgumentException();
        }
        return entries;
    }

    private static int readLength(ByteBuffer in) {
        long length = readVarint(in);
        if (length < 0 || length > in.remaining()) {
            throw new IllegalArgumentException();
        }
        return (int) length;
    }

    /** Returns null for the length -1. */
    private static ByteBuffer readBytes(ByteBuffer in) {
        int start = in.position();
        if (readVarint(in) == -1) {
            return null;
        }
        in.position(start);
        int length = readLength(in);
        ByteBuffer bytes = in.slice(in.position(), length);
        in.position(in.position() + length);
        return bytes;
    }

    /** Seven bits per byte, the lowest ones first. The lowest bit of the result is the sign. */
    private static long readVarint(ByteBuffer in) {
        long value = 0;
        for (int shift = 0; shift < Long.SIZE; shift += 7) {
            byte current = in.get();
            value |= (long) (current & 0x7F) << shift;
            if (current >= 0) {
                return value >>> 1 ^ -(value & 1);
            }
        }
        throw new IllegalArgumentException();
    }

    /**
     * Returns a batch with only these messages. They keep their offsets and times, and it covers the same offsets. If
     * they were compressed they still are, but always with gzip, because Java can write only that.
     */
    byte[] keep(Predicate<Entry> filter) throws IOException {
        ByteArrayOutputStream records = new ByteArrayOutputStream();
        int count = 0;
        int compression = batch.compression() == Compression.NONE ? Compression.NONE : Compression.GZIP;
        try (OutputStream out = compression == Compression.GZIP ? new GZIPOutputStream(records) : records) {
            for (Entry entry : entries) {
                if (filter.test(entry)) {
                    out.write(plain, entry.start, entry.end - entry.start);
                    count++;
                }
            }
        }
        return count == 0 ? RecordBatch.withoutRecords(header)
                : RecordBatch.withRecords(header, count, compression, records.toByteArray());
    }
}
