package broker.log;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

/**
 * One file of a partition log. Only the newest segment grows. Its size counts only batches that are flushed to
 * disk, so readers never see more than that.
 */
final class Segment implements AutoCloseable {
    private static final String SUFFIX = ".log";

    private final long baseOffset;
    private final Path file;
    private final FileChannel channel;
    private volatile long size;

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
    static Segment create(Path directory, long baseOffset) throws IOException {
        Path file = directory.resolve(fileName(baseOffset));
        FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ,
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
    static Segment open(Path file) throws IOException {
        String name = file.getFileName().toString();
        long baseOffset;
        try {
            baseOffset = Long.parseLong(name.substring(0, name.length() - SUFFIX.length()));
        } catch (NumberFormatException e) {
            throw new IOException("Invalid log file name " + file, e);
        }
        return new Segment(baseOffset, file,
                FileChannel.open(file, StandardOpenOption.READ, StandardOpenOption.WRITE));
    }

    /**
     * Walks through all batches, because only they say what the last offset is.
     *
     * @return the offset after the last message
     * @throws IOException if the file cannot be read or is damaged
     */
    long scan() throws IOException {
        long fileSize = channel.size();
        long position = 0;
        long nextOffset = baseOffset;
        while (position < fileSize) {
            RecordBatch batch = fileSize - position < RecordBatch.HEADER_BYTES ? null : readHeader(position);
            if (batch == null || batch.magic() != RecordBatch.MAGIC || batch.baseOffset() != nextOffset
                    || batch.totalBytes() < RecordBatch.HEADER_BYTES || batch.lastOffsetDelta() < 0
                    || batch.totalBytes() > fileSize - position) {
                throw new IOException("Damaged batch at position " + position + " of " + file);
            }
            nextOffset = batch.nextOffset();
            position += batch.totalBytes();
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

    Path file() {
        return file;
    }

    /** Adds the data to the end and flushes it. After a failure nothing of it is visible. */
    void append(ByteBuffer data) throws IOException {
        long start = size;
        long position = start;
        try {
            while (data.hasRemaining()) {
                position += channel.write(data, position);
            }
            channel.force(false);
        } catch (IOException e) {
            try {
                channel.truncate(start);
            } catch (IOException truncateFailure) {
                e.addSuppressed(truncateFailure);
            }
            throw e;
        }
        size = position;
    }

    /** Finds the batch that contains the offset. The caller makes sure that this segment has one. */
    long findPosition(long offset) throws IOException {
        long position = 0;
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

    void readFully(ByteBuffer target, long position) throws IOException {
        int start = target.position();
        while (target.hasRemaining()) {
            if (channel.read(target, position + target.position() - start) < 0) {
                throw new IOException(file + " is shorter than expected");
            }
        }
    }

    @Override
    public void close() throws IOException {
        channel.close();
    }
}
