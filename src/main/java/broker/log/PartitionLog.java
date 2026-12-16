package broker.log;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

/**
 * The messages of one partition, split into segment files. Appends are serialised. Readers take no lock and only
 * see batches that are already flushed to disk.
 */
public final class PartitionLog implements AutoCloseable {
    /** Leadership never changes on a single server. */
    public static final int LEADER_EPOCH = 0;

    private final Path directory;
    private final long maxSegmentBytes;
    private final FileOpener opener;
    /** By first offset. The last one is the only one that grows. */
    private final ConcurrentSkipListMap<Long, Segment> segments = new ConcurrentSkipListMap<>();
    private final ReentrantLock appendLock = new ReentrantLock();
    /** Set after the segment size, so every offset before it can be read. */
    private volatile long endOffset;
    private boolean failed; // guarded by appendLock

    private PartitionLog(Path directory, long maxSegmentBytes, FileOpener opener) {
        this.opener = opener;
        this.directory = directory;
        this.maxSegmentBytes = maxSegmentBytes;
    }

    /**
     * Opens the log in this directory, creating it if needed. All batches are checked. A damaged end of the last
     * segment is what a crash leaves behind, so it is removed. Damage anywhere else is an error.
     *
     * @param maxSegmentBytes a new file starts when the current one would grow over this size
     * @throws IOException if the files cannot be read or are damaged
     */
    public static PartitionLog open(Path directory, long maxSegmentBytes) throws IOException {
        return open(directory, maxSegmentBytes, FileChannel::open);
    }

    static PartitionLog open(Path directory, long maxSegmentBytes, FileOpener opener) throws IOException {
        PartitionLog log = new PartitionLog(directory, maxSegmentBytes, opener);
        try {
            log.openSegments();
            return log;
        } catch (IOException | RuntimeException e) {
            log.close();
            throw e;
        }
    }

    private void openSegments() throws IOException {
        Files.createDirectories(directory);
        List<Path> files;
        try (Stream<Path> entries = Files.list(directory)) {
            files = entries.filter(Segment::isSegmentFile).sorted().toList();
        }
        if (files.isEmpty()) {
            segments.put(0L, Segment.create(directory, 0, opener));
            Disk.flushDirectory(directory.toAbsolutePath().getParent());
            return;
        }
        long expectedOffset = 0;
        for (Path file : files) {
            Segment segment = Segment.open(file, opener);
            segments.put(segment.baseOffset(), segment);
            if (segment.baseOffset() != expectedOffset) {
                throw new IOException("Messages are missing: " + file + " should start at offset " + expectedOffset);
            }
            boolean isLast = file.equals(files.get(files.size() - 1));
            expectedOffset = segment.scan(isLast);
        }
        endOffset = expectedOffset;
    }

    public long startOffset() {
        return segments.firstKey();
    }

    /** The offset that the next message will get. */
    public long endOffset() {
        return endOffset;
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
                throw new IOException("An earlier write to " + directory
                        + " failed. Restart the broker to use it again");
            }
            long baseOffset = endOffset;
            long nextOffset = baseOffset;
            for (int at = 0; at < batches.length; ) {
                RecordBatch.assign(data, at, nextOffset, LEADER_EPOCH);
                RecordBatch batch = RecordBatch.readHeader(data, at);
                nextOffset = batch.nextOffset();
                at += (int) batch.totalBytes();
            }
            try {
                segmentFor(batches.length).append(data, baseOffset);
            } catch (IOException e) {
                // It is unknown what reached the disk, and flushing again could wrongly report success.
                failed = true;
                throw e;
            }
            endOffset = nextOffset;
            return baseOffset;
        } finally {
            appendLock.unlock();
        }
    }

    private Segment segmentFor(int bytes) throws IOException {
        Segment current = segments.lastEntry().getValue();
        if (current.size() == 0 || current.size() + bytes <= maxSegmentBytes) {
            return current;
        }
        Segment next = Segment.create(directory, endOffset, opener);
        segments.put(next.baseOffset(), next);
        return next;
    }

    /**
     * Returns whole batches, starting with the one that contains the offset. That batch may begin before the
     * offset; clients skip the messages they did not ask for. At the end of the log the result is empty.
     *
     * @param maxBytes the size limit
     * @param atLeastOne whether to return the first batch even if it is over the limit
     */
    public byte[] read(long offset, int maxBytes, boolean atLeastOne) throws IOException, OffsetOutOfRangeException {
        long end = endOffset;
        if (offset < startOffset() || offset > end) {
            throw new OffsetOutOfRangeException(offset, startOffset(), end);
        }
        ByteArrayOutputStream result = new ByteArrayOutputStream();
        if (offset == end) {
            return result.toByteArray();
        }
        Segment segment = segments.floorEntry(offset).getValue();
        long position = segment.findPosition(offset);
        while (true) {
            // Looked up first: once a next segment exists, this one is complete and its size is final. The other
            // way around, messages added to this one in between would be skipped.
            var next = segments.higherEntry(segment.baseOffset());
            boolean reachedEnd = readBatches(segment, position, maxBytes, atLeastOne, result);
            if (!reachedEnd || next == null) {
                return result.toByteArray();
            }
            segment = next.getValue();
            position = 0;
        }
    }

    /** Adds batches to the result while they fit. Returns whether everything up to the end of the segment did. */
    private static boolean readBatches(Segment segment, long position, int maxBytes, boolean atLeastOne,
            ByteArrayOutputStream result) throws IOException {
        long available = segment.size() - position;
        if (available == 0) {
            return true;
        }
        long wanted = Math.min(available, maxBytes - result.size());
        if (atLeastOne && result.size() == 0) {
            wanted = Math.max(wanted, segment.readHeader(position).totalBytes());
        }
        if (wanted < RecordBatch.HEADER_BYTES) {
            return false;
        }
        ByteBuffer data = ByteBuffer.allocate((int) wanted);
        segment.readFully(data, position);
        int complete = 0;
        while (wanted - complete >= RecordBatch.HEADER_BYTES) {
            long batchBytes = RecordBatch.readHeader(data, complete).totalBytes();
            if (batchBytes > wanted - complete) {
                break;
            }
            complete += (int) batchBytes;
        }
        result.write(data.array(), 0, complete);
        return complete == available;
    }

    @Override
    public void close() throws IOException {
        appendLock.lock();
        try {
            for (Segment segment : segments.values()) {
                segment.close();
            }
        } finally {
            appendLock.unlock();
        }
    }
}
