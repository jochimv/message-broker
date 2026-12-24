package broker.log;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.zip.GZIPInputStream;
import java.util.zip.ZipException;

/** Looks for a message by its time inside one batch. This is the only code that reads single messages. */
final class RecordTimes {
    /** A small compressed batch can contain an enormous amount of data. Searching that would take too long. */
    static final long MAX_BYTES = 256 * 1024 * 1024;

    private final InputStream in;
    private long position;

    private RecordTimes(InputStream in) {
        this.in = in;
    }

    record Result(boolean isExact, PartitionLog.OffsetAndTime found) {
        /** The messages cannot be read: Java does not know the compression, or the producer sent nonsense. */
        private static final Result UNREADABLE = new Result(false, null);
    }

    /**
     * Finds the first message that has at least this time and this offset.
     *
     * @param records the bytes after the header of the batch
     * @return an exact result with null if the batch has no such message
     */
    static Result find(RecordBatch batch, InputStream records, long time, long startOffset) throws IOException {
        if (!batch.isUncompressed() && !batch.isGzip() || batch.hasOneTimeForAll()) {
            return Result.UNREADABLE;
        }
        try {
            InputStream plain = batch.isGzip() ? new GZIPInputStream(records) : records;
            return new Result(true, new RecordTimes(new BufferedInputStream(plain)).find(batch, time, startOffset));
        } catch (EOFException | ZipException | MalformedRecordException e) {
            return Result.UNREADABLE;
        }
    }

    private PartitionLog.OffsetAndTime find(RecordBatch batch, long time, long startOffset)
            throws IOException, MalformedRecordException {
        for (int i = 0; i < batch.recordCount(); i++) {
            long length = readVarint();
            long end = position + length;
            readByte(); // attributes, not used by any version so far
            long recordTime = batch.firstTimestamp() + readVarint();
            long offsetDelta = readVarint();
            if (length < 0 || position > end || end > MAX_BYTES || offsetDelta < 0
                    || offsetDelta > batch.lastOffsetDelta()) {
                throw new MalformedRecordException();
            }
            long offset = batch.baseOffset() + offsetDelta;
            if (recordTime >= time && offset >= startOffset) {
                return new PartitionLog.OffsetAndTime(offset, recordTime);
            }
            in.skipNBytes(end - position);
            position = end;
        }
        return null;
    }

    /** Seven bits per byte, the lowest ones first. The lowest bit of the result is the sign. */
    private long readVarint() throws IOException, MalformedRecordException {
        long value = 0;
        for (int shift = 0; shift < Long.SIZE; shift += 7) {
            int current = readByte();
            value |= (long) (current & 0x7F) << shift;
            if ((current & 0x80) == 0) {
                return value >>> 1 ^ -(value & 1);
            }
        }
        throw new MalformedRecordException();
    }

    private int readByte() throws IOException {
        int value = in.read();
        if (value == -1) {
            throw new EOFException();
        }
        position++;
        return value;
    }

    private static final class MalformedRecordException extends Exception {
        private static final long serialVersionUID = 1L;
    }
}
