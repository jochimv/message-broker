package broker.log;

import java.io.IOException;
import java.io.InputStream;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * One file of a partition log. Only the newest segment grows. Its size counts only batches that are completely
 * written, and flushed if every append is flushed, so readers never see more than that.
 */
final class Segment implements AutoCloseable {
    private static final Logger LOG = System.getLogger(Segment.class.getName());
    private static final String SUFFIX = ".log";
    private static final int SCAN_CHUNK_BYTES = 1024 * 1024;
    /** Java copies the data of each read or write to memory outside the heap, and keeps that much memory. */
    private static final int IO_CHUNK_BYTES = 256 * 1024;
    /** The largest array that every Java runtime can allocate. */
    private static final int MAX_BATCH_BYTES = Integer.MAX_VALUE - 8;

    interface BatchVisitor {
        /** @param at where the batch starts in the data */
        void visit(RecordBatch batch, ByteBuffer data, int at);
    }

    private final long baseOffset;
    private final Path file;
    private final FileChannel channel;
    private final OffsetIndex index = new OffsetIndex();
    private volatile long size;
    /** The latest time in any batch. Set before the size. */
    private volatile long latestTime = Long.MIN_VALUE;
    /**
     * The same, but never in the future. A producer with a wrong clock would otherwise keep messages from getting old.
     * After a restart it can be too late, but never too early.
     */
    private volatile long latestPastTime = Long.MIN_VALUE;

    private Segment(long baseOffset, Path file, FileChannel channel) {
        this.baseOffset = baseOffset;
        this.file = file;
        this.channel = channel;
    }

    /** The name is the first offset, padded so that names sort like numbers. */
    static String fileName(long baseOffset) {
        return String.format("%020d", baseOffset) + SUFFIX;
    }

    static boolean isSegmentFile(Path file) {
        return file.getFileName().toString().matches("\\d{20}\\.log");
    }

    /** Creates an empty segment that survives a power loss. */
    static Segment create(Path directory, long baseOffset, FileOpener opener) throws IOException {
        Path file = directory.resolve(fileName(baseOffset));
        FileChannel channel = opener.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ,
                StandardOpenOption.WRITE);
        try {
            Disk.flushDirectory(directory);
        } catch (IOException e) {
            channel.close();
            throw e;
        }
        return new Segment(baseOffset, file, channel);
    }

    /** Opens an existing file. It appears empty until {@link #scan} has checked it. */
    static Segment open(Path file, FileOpener opener) throws IOException {
        String name = file.getFileName().toString();
        long baseOffset;
        try {
            baseOffset = Long.parseLong(name.substring(0, name.length() - SUFFIX.length()));
        } catch (NumberFormatException e) {
            throw new IOException("Invalid log file name " + file, e);
        }
        return new Segment(baseOffset, file,
                opener.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE));
    }

    /**
     * Checks all batches from the beginning.
     *
     * @param cutDamagedEnd what to do at the first incomplete or damaged batch: cut the file there, which is
     *     right for the last segment, because a crash can leave a half-written batch; or refuse the file
     * @param visitor gets every intact batch
     * @return the offset after the last message
     * @throws IOException if the file cannot be read, or is damaged and may not be cut
     */
    long scan(boolean cutDamagedEnd, BatchVisitor visitor) throws IOException {
        long fileSize = channel.size();
        long position = 0;
        long nextOffset = baseOffset;
        long chunkBytes = SCAN_CHUNK_BYTES;
        long now = System.currentTimeMillis();
        while (position < fileSize) {
            ByteBuffer chunk = ByteBuffer.allocate((int) Math.min(chunkBytes, fileSize - position));
            readFully(chunk, position);
            chunkBytes = SCAN_CHUNK_BYTES;
            int at = 0;
            RecordBatch batch = null;
            while (chunk.limit() - at >= RecordBatch.HEADER_BYTES) {
                batch = RecordBatch.readHeader(chunk, at);
                if (!batch.isIntact(chunk, at, nextOffset, PartitionLog.LEADER_EPOCH)) {
                    break;
                }
                visitor.visit(batch, chunk, at);
                index.add(nextOffset, position + at, latestTime);
                latestTime = Math.max(latestTime, batch.maxTimestamp());
                latestPastTime = Math.max(latestPastTime, Math.min(batch.maxTimestamp(), now));
                nextOffset = batch.nextOffset();
                at += (int) batch.totalBytes();
            }
            position += at;
            if (at > 0) {
                continue; // the rest of the chunk is read again as the start of the next one
            }
            boolean continuesAfterChunk = batch != null && batch.totalBytes() > chunk.limit()
                    && batch.totalBytes() <= Math.min(fileSize - position, MAX_BATCH_BYTES);
            if (continuesAfterChunk) {
                chunkBytes = batch.totalBytes();
                continue;
            }
            if (!cutDamagedEnd) {
                throw new IOException("Damaged batch at position " + position + " of " + file
                        + ". Later segments exist, so this is not the result of a crash");
            }
            LOG.log(Level.WARNING, "Removing " + (fileSize - position) + " damaged or incomplete bytes from the end of "
                    + file + ". The next message gets offset " + nextOffset);
            channel.truncate(position);
            channel.force(true);
            break;
        }
        size = position;
        return nextOffset;
    }

    long baseOffset() {
        return baseOffset;
    }

    long size() {
        return size;
    }

    /** The time that decides when the messages are too old, or a negative number if they have no time. */
    long latestPastTime() {
        return latestPastTime;
    }

    Path file() {
        return file;
    }

    /**
     * Adds batches. After a failure nothing of them is visible.
     *
     * @param firstOffset the offset of the first message in them
     * @param newestTime the latest time in them
     */
    void append(ByteBuffer data, long firstOffset, long newestTime) throws IOException {
        long start = size;
        long position = start;
        try {
            int end = data.limit();
            while (position < start + end) {
                data.limit(Math.min(end, data.position() + IO_CHUNK_BYTES));
                position += channel.write(data, position);
                data.limit(end);
            }
        } catch (IOException e) {
            try {
                channel.truncate(start);
            } catch (IOException truncateFailure) {
                e.addSuppressed(truncateFailure);
            }
            throw e;
        }
        long latestTimeBefore = latestTime;
        latestTime = Math.max(latestTimeBefore, newestTime);
        latestPastTime = Math.max(latestPastTime, Math.min(newestTime, System.currentTimeMillis()));
        size = position;
        index.add(firstOffset, start, latestTimeBefore);
    }

    /**
     * Finds the first message between the offsets from this time or later, or returns null. If the messages of its
     * batch cannot be read, the start of the batch is the result.
     */
    PartitionLog.OffsetAndTime findByTime(long time, long startOffset, long endOffset) throws IOException {
        long available = size;
        if (latestTime < time) {
            return null;
        }
        long position = index.positionForTime(time);
        while (position < available) {
            RecordBatch batch = readHeader(position);
            if (batch.baseOffset() >= endOffset) {
                return null;
            }
            if (batch.maxTimestamp() >= time && batch.nextOffset() > startOffset) {
                RecordTimes.Result result = RecordTimes.find(batch, readRecords(position, batch), time, startOffset);
                if (!result.isExact()) {
                    return new PartitionLog.OffsetAndTime(Math.max(startOffset, batch.baseOffset()),
                            batch.firstTimestamp());
                }
                if (result.found() != null) {
                    return result.found();
                }
            }
            position += batch.totalBytes();
        }
        return null;
    }

    private InputStream readRecords(long batchPosition, RecordBatch batch) {
        return new InputStream() {
            private final long end = batchPosition + batch.totalBytes();
            private long position = batchPosition + RecordBatch.HEADER_BYTES;

            @Override
            public int read() throws IOException {
                byte[] single = new byte[1];
                return read(single, 0, 1) == -1 ? -1 : single[0] & 0xFF;
            }

            @Override
            public int read(byte[] target, int offset, int length) throws IOException {
                if (position == end) {
                    return -1;
                }
                int count = (int) Math.min(length, end - position);
                readFully(ByteBuffer.wrap(target, offset, count), position);
                position += count;
                return count;
            }

            @Override
            public long skip(long count) {
                long skipped = Math.clamp(count, 0, end - position);
                position += skipped;
                return skipped;
            }
        };
    }

    void flush() throws IOException {
        channel.force(false);
    }

    /** Finds the batch that contains the offset. The caller makes sure that this segment has one. */
    long findPosition(long offset) throws IOException {
        long position = index.floorPosition(offset);
        RecordBatch batch = readHeader(position);
        while (batch.nextOffset() <= offset) {
            position += batch.totalBytes();
            batch = readHeader(position);
        }
        return position;
    }

    RecordBatch readHeader(long position) throws IOException {
        ByteBuffer header = ByteBuffer.allocate(RecordBatch.HEADER_BYTES);
        readFully(header, position);
        return RecordBatch.readHeader(header, 0);
    }

    byte[] readBatch(long position, RecordBatch batch) throws IOException {
        ByteBuffer bytes = ByteBuffer.allocate(Math.toIntExact(batch.totalBytes()));
        readFully(bytes, position);
        return bytes.array();
    }

    void readFully(ByteBuffer target, long position) throws IOException {
        int start = target.position();
        int end = target.limit();
        while (target.position() < end) {
            target.limit(Math.min(end, target.position() + IO_CHUNK_BYTES));
            int count = channel.read(target, position + target.position() - start);
            target.limit(end);
            if (count < 0) {
                throw new IOException(file + " is shorter than expected");
            }
        }
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
