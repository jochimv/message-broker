package broker.log;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.locks.ReentrantLock;
import java.util.stream.Stream;

/**
 * The messages of one partition, split into segment files. Appends are serialised. Readers take no lock and only
 * see confirmed batches.
 */
public final class PartitionLog implements AutoCloseable {
    /** Leadership never changes on a single server. */
    public static final int LEADER_EPOCH = 0;

    private static final int MAX_PRODUCERS = 10_000;

    /** An offset and the time of the message there. */
    public record OffsetAndTime(long offset, long time) {
    }

    private final Path directory;
    private final LogSettings settings;
    private final FileOpener opener;
    /** By first offset. The last one is the only one that grows. */
    private final ConcurrentSkipListMap<Long, Segment> segments = new ConcurrentSkipListMap<>();
    private final ReentrantLock appendLock = new ReentrantLock();
    private final ProducerSequences producers = new ProducerSequences(MAX_PRODUCERS); // guarded by appendLock
    /** Set after the segment size, so every offset before it can be read. */
    private volatile long endOffset;
    private boolean failed; // guarded by appendLock
    private boolean unflushed; // guarded by appendLock
    private boolean closed; // guarded by appendLock

    private PartitionLog(Path directory, LogSettings settings, FileOpener opener) {
        this.opener = opener;
        this.directory = directory;
        this.settings = settings;
    }

    /**
     * Opens the log in this directory, creating it if needed. All batches are checked. A damaged end of the last
     * segment is what a crash leaves behind, so it is removed. Damage anywhere else is an error.
     *
     * @throws IOException if the files cannot be read or are damaged
     */
    public static PartitionLog open(Path directory, LogSettings settings) throws IOException {
        return open(directory, settings, FileChannel::open);
    }

    static PartitionLog open(Path directory, LogSettings settings, FileOpener opener) throws IOException {
        PartitionLog log = new PartitionLog(directory, settings, opener);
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
            expectedOffset = segment.scan(isLast, producers::add);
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
     * Stores one or more batches, either all of them or none. With the default settings they are on disk when
     * this returns.
     *
     * @param batches the data from the producer; the offsets in it are overwritten
     * <p>If a producer numbers its messages and sends a batch again, it is not stored twice.
     *
     * @return the offset of the first message
     */
    public long append(byte[] batches) throws InvalidBatchException, InvalidSequenceException, IOException {
        ByteBuffer data = ByteBuffer.wrap(batches);
        if (batches.length == 0) {
            throw new InvalidBatchException("There are no batches");
        }
        RecordBatch first = RecordBatch.readFromProducer(data, 0);
        for (int at = (int) first.totalBytes(); at < batches.length; ) {
            RecordBatch batch = RecordBatch.readFromProducer(data, at);
            if (first.isNumbered() || batch.isNumbered()) {
                throw new InvalidBatchException("Numbered batches must be sent one at a time");
            }
            at += (int) batch.totalBytes();
        }

        appendLock.lock();
        try {
            requireUsable();
            long duplicateOffset = producers.findDuplicate(first);
            if (duplicateOffset >= 0) {
                return duplicateOffset;
            }
            long baseOffset = endOffset;
            long nextOffset = baseOffset;
            long latestTime = Long.MIN_VALUE;
            for (int at = 0; at < batches.length; ) {
                RecordBatch.assign(data, at, nextOffset, LEADER_EPOCH);
                RecordBatch batch = RecordBatch.readHeader(data, at);
                nextOffset = batch.nextOffset();
                latestTime = Math.max(latestTime, batch.maxTimestamp());
                at += (int) batch.totalBytes();
            }
            try {
                segmentFor(batches.length).append(data, baseOffset, latestTime, settings.flushesEveryAppend());
                unflushed = !settings.flushesEveryAppend();
            } catch (IOException e) {
                // It is unknown what reached the disk, and flushing again could wrongly report success.
                failed = true;
                throw e;
            }
            producers.add(RecordBatch.readHeader(data, 0));
            endOffset = nextOffset;
            return baseOffset;
        } finally {
            appendLock.unlock();
        }
    }

    /** Writes everything confirmed so far to disk. Only needed if appends are not flushed. */
    public void flush() throws IOException {
        appendLock.lock();
        try {
            requireUsable();
            flushIfNeeded();
        } catch (IOException e) {
            failed = true;
            throw e;
        } finally {
            appendLock.unlock();
        }
    }

    private void flushIfNeeded() throws IOException {
        if (unflushed) {
            segments.lastEntry().getValue().flush();
            unflushed = false;
        }
    }

    private void requireUsable() throws IOException {
        if (closed) {
            throw new ClosedChannelException();
        }
        if (failed) {
            throw new IOException("An earlier write to " + directory + " failed. Restart the broker to use it again");
        }
    }

    private Segment segmentFor(int bytes) throws IOException {
        Segment current = segments.lastEntry().getValue();
        if (current.size() == 0 || current.size() + bytes <= settings.maxSegmentBytes()) {
            return current;
        }
        flushIfNeeded(); // recovery only expects damage in the last segment
        Segment next = Segment.create(directory, endOffset, opener);
        segments.put(next.baseOffset(), next);
        return next;
    }

    /**
     * Finds where to start reading to get every message from this time on. It is the start of the first batch that
     * has such a message, so some earlier messages can come first. Returns null if there is none.
     */
    public OffsetAndTime findByTime(long time) throws IOException {
        long end = endOffset;
        for (Segment segment : segments.values()) {
            RecordBatch batch = segment.findByTime(time, end);
            if (batch != null) {
                return new OffsetAndTime(batch.baseOffset(), batch.firstTimestamp());
            }
        }
        return null;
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
            boolean reachedEnd = readBatches(segment, position, end, maxBytes, atLeastOne, result);
            if (!reachedEnd || next == null) {
                return result.toByteArray();
            }
            segment = next.getValue();
            position = 0;
        }
    }

    /**
     * Adds batches to the result while they fit. Returns whether everything up to the end of the segment did.
     *
     * @param endOffset where to stop. An append makes the segment larger before it moves the end of the log. A
     *     client that got such a batch too early could ask for the next offset and be told that it is invalid.
     */
    private static boolean readBatches(Segment segment, long position, long endOffset, int maxBytes,
            boolean atLeastOne, ByteArrayOutputStream result) throws IOException {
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
            RecordBatch batch = RecordBatch.readHeader(data, complete);
            long batchBytes = batch.totalBytes();
            if (batchBytes > wanted - complete || batch.baseOffset() >= endOffset) {
                break;
            }
            complete += (int) batchBytes;
        }
        result.write(data.array(), 0, complete);
        return complete == available;
    }

    /** After this, {@link #append} and {@link #read} fail with a {@link ClosedChannelException}. */
    @Override
    public void close() throws IOException {
        appendLock.lock();
        try {
            if (!failed && !closed) {
                flushIfNeeded();
            }
        } finally {
            closed = true;
            closeSegments();
        }
    }

    /** Deletes the files of a closed log and its directory. It does not matter if some are already gone. */
    public static void delete(Path directory) throws IOException {
        if (Files.notExists(directory)) {
            return;
        }
        List<Path> files;
        try (Stream<Path> entries = Files.list(directory)) {
            files = entries.filter(Segment::isSegmentFile).toList();
        }
        for (Path file : files) {
            Files.deleteIfExists(file);
        }
        Files.delete(directory); // fails if somebody else put a file there, which is better than deleting that too
    }

    private void closeSegments() throws IOException {
        try {
            for (Segment segment : segments.values()) {
                segment.close();
            }
        } finally {
            appendLock.unlock();
        }
    }
}
