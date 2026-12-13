package broker.log;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.Arrays;
import java.util.concurrent.locks.ReentrantLock;

/**
 * The messages of one partition, in a single file of record batches. Appends are serialised. Readers take no
 * lock and only see batches that are already flushed to disk.
 */
public final class PartitionLog implements AutoCloseable {
    /** Leadership never changes on a single server. */
    public static final int LEADER_EPOCH = 0;

    private static final String FILE_NAME = "00000000000000000000.log";

    /** Where the next batch goes. Both values change together, so a reader always gets a matching pair. */
    private record End(long offset, long position) {
    }

    private final Path file;
    private final FileChannel channel;
    private final ReentrantLock appendLock = new ReentrantLock();
    private volatile End end;
    private boolean failed; // guarded by appendLock

    private PartitionLog(Path file, FileChannel channel, End end) {
        this.file = file;
        this.channel = channel;
        this.end = end;
    }

    /**
     * Opens the log in this directory, creating it if needed.
     *
     * @throws IOException if the file cannot be read or is damaged
     */
    public static PartitionLog open(Path directory) throws IOException {
        boolean isNew = Files.notExists(directory);
        Files.createDirectories(directory);
        Path file = directory.resolve(FILE_NAME);
        FileChannel channel = FileChannel.open(file, StandardOpenOption.CREATE, StandardOpenOption.READ,
                StandardOpenOption.WRITE);
        try {
            if (isNew) {
                Disk.flushDirectory(directory);
                Disk.flushDirectory(directory.toAbsolutePath().getParent());
            }
            return new PartitionLog(file, channel, findEnd(file, channel));
        } catch (IOException | RuntimeException e) {
            channel.close();
            throw e;
        }
    }

    /** Walks through all batches, because only they say what the last offset is. */
    private static End findEnd(Path file, FileChannel channel) throws IOException {
        long size = channel.size();
        End end = new End(0, 0);
        while (end.position < size) {
            RecordBatch batch = size - end.position < RecordBatch.HEADER_BYTES
                    ? null : readHeader(channel, end.position);
            if (batch == null || batch.magic() != RecordBatch.MAGIC || batch.baseOffset() != end.offset
                    || batch.totalBytes() < RecordBatch.HEADER_BYTES || batch.lastOffsetDelta() < 0
                    || batch.totalBytes() > size - end.position) {
                throw new IOException("Damaged batch at position " + end.position + " of " + file);
            }
            end = new End(batch.nextOffset(), end.position + batch.totalBytes());
        }
        return end;
    }

    public long startOffset() {
        return 0;
    }

    /** The offset that the next message will get. */
    public long endOffset() {
        return end.offset;
    }

    /**
     * Stores one or more batches and returns after they are on disk. Either all of them are stored or none.
     *
     * @param batches the data from the producer; the offsets in it are overwritten
     * @return the offset of the first message
     */
    public long append(byte[] batches) throws InvalidBatchException, IOException {
        ByteBuffer data = ByteBuffer.wrap(batches);
        if (batches.length == 0) {
            throw new InvalidBatchException("There are no batches");
        }
        for (int at = 0; at < batches.length; ) {
            at += (int) RecordBatch.readFromProducer(data, at).totalBytes();
        }

        appendLock.lock();
        try {
            if (failed) {
                throw new IOException("An earlier write to " + file + " failed. Restart the broker to use it again");
            }
            End start = end;
            long nextOffset = start.offset;
            for (int at = 0; at < batches.length; ) {
                RecordBatch.assign(data, at, nextOffset, LEADER_EPOCH);
                RecordBatch batch = RecordBatch.readHeader(data, at);
                nextOffset = batch.nextOffset();
                at += (int) batch.totalBytes();
            }
            write(data, start.position);
            end = new End(nextOffset, start.position + batches.length);
            return start.offset;
        } finally {
            appendLock.unlock();
        }
    }

    private void write(ByteBuffer data, long position) throws IOException {
        try {
            long at = position;
            while (data.hasRemaining()) {
                at += channel.write(data, at);
            }
            channel.force(false);
        } catch (IOException e) {
            // It is unknown what reached the disk, and flushing again could wrongly report success.
            failed = true;
            try {
                channel.truncate(position);
            } catch (IOException truncateFailure) {
                e.addSuppressed(truncateFailure);
            }
            throw e;
        }
    }

    /**
     * Returns whole batches, starting with the one that contains the offset. That batch may begin before the
     * offset; clients skip the messages they did not ask for. At the end of the log the result is empty.
     *
     * @param maxBytes the size limit
     * @param atLeastOne whether to return the first batch even if it is over the limit
     */
    public byte[] read(long offset, int maxBytes, boolean atLeastOne) throws IOException, OffsetOutOfRangeException {
        End limit = end;
        if (offset < startOffset() || offset > limit.offset) {
            throw new OffsetOutOfRangeException(offset, startOffset(), limit.offset);
        }
        if (offset == limit.offset) {
            return new byte[0];
        }
        long position = 0;
        RecordBatch first = readHeader(channel, position);
        while (first.nextOffset() <= offset) {
            position += first.totalBytes();
            first = readHeader(channel, position);
        }
        if (first.totalBytes() > maxBytes && !atLeastOne) {
            return new byte[0];
        }
        int length = (int) Math.max(first.totalBytes(), Math.min(maxBytes, limit.position - position));
        ByteBuffer data = ByteBuffer.allocate(length);
        readFully(channel, data, position);
        return withoutIncompleteBatch(data);
    }

    private static byte[] withoutIncompleteBatch(ByteBuffer data) {
        int length = data.capacity();
        int complete = 0;
        while (length - complete >= RecordBatch.HEADER_BYTES) {
            long batchBytes = RecordBatch.readHeader(data, complete).totalBytes();
            if (batchBytes > length - complete) {
                break;
            }
            complete += (int) batchBytes;
        }
        return complete == length ? data.array() : Arrays.copyOf(data.array(), complete);
    }

    private static RecordBatch readHeader(FileChannel channel, long position) throws IOException {
        ByteBuffer header = ByteBuffer.allocate(RecordBatch.HEADER_BYTES);
        readFully(channel, header, position);
        return RecordBatch.readHeader(header, 0);
    }

    private static void readFully(FileChannel channel, ByteBuffer target, long position) throws IOException {
        while (target.hasRemaining()) {
            int count = channel.read(target, position + target.position());
            if (count < 0) {
                throw new IOException("The log file is shorter than expected");
            }
        }
    }

    @Override
    public void close() throws IOException {
        appendLock.lock();
        try {
            channel.close();
        } finally {
            appendLock.unlock();
        }
    }
}
