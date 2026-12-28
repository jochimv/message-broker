package broker.log;

import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Arrays;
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

    private static final Logger LOG = System.getLogger(PartitionLog.class.getName());
    private static final int MAX_PRODUCERS = 10_000;
    private static final String START_FILE = "start.meta";
    private static final String COMPACTING_SUFFIX = ".compacting";
    private static final int MAX_READ_ATTEMPTS = 100;

    /** An offset and the time of the message there. */
    public record OffsetAndTime(long offset, long time) {
    }

    private final Path directory;
    private final LogSettings settings;
    private final FileOpener opener;
    /**
     * Holds the start offset once old messages were deleted. It is written before their files are deleted. So
     * files that are not needed any more can be told apart from files that got lost.
     */
    private final CheckedFile startFile;
    /** By first offset. The last one is the only one that grows. */
    private final ConcurrentSkipListMap<Long, Segment> segments = new ConcurrentSkipListMap<>();
    private final ReentrantLock appendLock = new ReentrantLock();
    /** Guarded by appendLock. */
    private final ProducerSequences producers =
            new ProducerSequences(MAX_PRODUCERS, ProducerSequences.Limit.OF_ALL_LOGS);
    private final Transactions transactions = new Transactions(); // changed under appendLock
    /** The offset after the last written message. */
    private long nextOffset; // guarded by appendLock
    /**
     * Every offset before it can be read. If every append has to be flushed, it only moves after that, so nobody sees
     * messages that a power loss could still remove.
     */
    private volatile long endOffset;
    /** Held while flushing for an append. Taken before appendLock, never while holding it. */
    private final ReentrantLock flushLock = new ReentrantLock();
    /** Older messages are deleted, even if their file still exists. Changed under appendLock. */
    private volatile long startOffset;
    private boolean failed; // guarded by appendLock
    private boolean unflushed; // guarded by appendLock
    private boolean closed; // guarded by appendLock
    /** Held during a whole compaction. Taken before appendLock, never while holding it. */
    private final ReentrantLock compactionLock = new ReentrantLock();
    private long compactedTo; // messages before this offset are compacted; guarded by compactionLock

    private PartitionLog(Path directory, LogSettings settings, FileOpener opener) {
        this.opener = opener;
        this.directory = directory;
        this.startFile = new CheckedFile(directory.resolve(START_FILE));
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
        } catch (IOException | RuntimeException | Error e) {
            log.close();
            throw e;
        }
    }

    private void openSegments() throws IOException {
        Files.createDirectories(directory);
        startOffset = readStartOffset();
        String startName = Segment.fileName(startOffset);
        List<Path> files;
        try (Stream<Path> entries = Files.list(directory)) {
            List<Path> all = entries.sorted().toList();
            files = new ArrayList<>(all.stream().filter(Segment::isSegmentFile).toList());
            for (Path file : all) {
                if (isCompacting(file)) {
                    Files.delete(file); // a crash interrupted it, and the original is still there
                }
            }
        }
        while (files.size() > 1 && files.get(1).getFileName().toString().compareTo(startName) <= 0) {
            Files.delete(files.remove(0)); // a crash interrupted its deletion
        }
        if (startOffset > 0
                && (files.isEmpty() || files.get(0).getFileName().toString().compareTo(startName) > 0)) {
            throw new IOException("Messages are missing: " + directory + " has no file with offset " + startOffset);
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
            if (startOffset > 0 && segments.size() == 1) {
                expectedOffset = segment.baseOffset(); // it can begin with some deleted messages
            }
            if (segment.baseOffset() != expectedOffset) {
                throw new IOException("Messages are missing: " + file + " should start at offset " + expectedOffset);
            }
            boolean isLast = file.equals(files.get(files.size() - 1));
            expectedOffset = segment.scan(isLast, this::remember);
        }
        if (expectedOffset < startOffset) {
            throw new IOException("Messages are missing: " + directory + " ends before offset " + startOffset);
        }
        nextOffset = expectedOffset;
        endOffset = expectedOffset;
        transactions.forgetBefore(startOffset);
    }

    private void remember(RecordBatch batch, ByteBuffer data, int at) {
        producers.add(batch);
        transactions.add(batch, batch.isCommitMarker(data, at));
    }

    private long readStartOffset() throws IOException {
        String content = startFile.read();
        if (content == null) {
            return 0;
        }
        try {
            return Long.parseLong(content.trim());
        } catch (NumberFormatException e) {
            throw startFile.damaged("unknown format");
        }
    }

    /**
     * Deletes the oldest files as far as the limits allow it.
     *
     * @param nowMillis the current time
     * @return the number of files
     * @throws IOException if the new start could not be saved; nothing is deleted then
     */
    public int deleteOldMessages(Retention retention, long nowMillis) throws IOException {
        appendLock.lock();
        try {
            requireUsable();
            long remainingBytes = sizeInBytes();
            long newStart = startOffset;
            for (Segment segment : segments.values()) {
                remainingBytes -= segment.size();
                // A negative time means that the producer did not set one.
                boolean tooOld = segment.latestPastTime() >= 0
                        && segment.latestPastTime() < nowMillis - retention.maxAgeMillis();
                Long next = segments.higherKey(segment.baseOffset());
                if (next == null || next > endOffset || !tooOld && remainingBytes < retention.maxBytes()) {
                    newStart = segment.baseOffset();
                    break;
                }
            }
            return newStart <= startOffset ? 0 : moveStart(newStart);
        } finally {
            appendLock.unlock();
        }
    }

    /**
     * Deletes all messages before the offset. The disk space becomes free when a whole file is not needed any more.
     * Does nothing if they are deleted already.
     *
     * @throws OffsetOutOfRangeException if the offset is after the end
     */
    public void deleteBefore(long offset) throws IOException, OffsetOutOfRangeException {
        appendLock.lock();
        try {
            requireUsable();
            if (offset < 0 || offset > endOffset) {
                throw new OffsetOutOfRangeException(offset, startOffset, endOffset);
            }
            if (offset > startOffset) {
                flushIfNeeded(); // after a power loss, the log must not end before its start
                moveStart(offset);
            }
        } finally {
            appendLock.unlock();
        }
    }

    /**
     * Deletes messages when a later one has the same key. The file that is written to stays as it is. To avoid
     * copying the same data all the time, this only happens when at least half of the other files are new.
     *
     * @param maxKeys about how many different keys fit in memory; more need several calls
     * @return the number of files that changed
     */
    public int compact(long nowMillis, int maxKeys) throws IOException {
        compactionLock.lock();
        try {
            return compactLocked(nowMillis, maxKeys);
        } finally {
            compactionLock.unlock();
        }
    }

    private int compactLocked(long nowMillis, int maxKeys) throws IOException {
        List<Segment> complete = new ArrayList<>(segments.values());
        complete.remove(complete.size() - 1);
        long newBytes = 0;
        long oldBytes = 0;
        for (Segment segment : complete) {
            Long next = segments.higherKey(segment.baseOffset());
            if (next != null && next > compactedTo) {
                newBytes += segment.size();
            } else {
                oldBytes += segment.size();
            }
        }
        if (newBytes == 0 || newBytes < oldBytes) {
            return 0;
        }
        Compaction compaction = new Compaction(maxKeys, nowMillis);
        int count = 0;
        try {
            for (Segment segment : complete) {
                compaction.learn(segment, compactedTo);
            }
            for (Segment segment : complete) {
                if (segment.baseOffset() < compaction.learnedTo() && compact(segment, compaction)) {
                    count++;
                }
            }
        } catch (ClosedChannelException e) {
            if (segments.get(complete.get(0).baseOffset()) == complete.get(0)) {
                throw e;
            }
            return count; // old messages were deleted meanwhile, so the next call tries again
        }
        compactedTo = compaction.learnedTo();
        return count;
    }

    private boolean compact(Segment segment, Compaction compaction) throws IOException {
        Path file = segment.file();
        Path copy = file.resolveSibling(file.getFileName() + COMPACTING_SUFFIX);
        try {
            boolean changed;
            try (FileChannel target = FileChannel.open(copy, StandardOpenOption.CREATE,
                    StandardOpenOption.TRUNCATE_EXISTING, StandardOpenOption.WRITE)) {
                changed = compaction.rewrite(segment, target);
                if (changed) {
                    target.force(true);
                }
            }
            if (changed) {
                replace(segment, copy);
            }
            return changed;
        } finally {
            Files.deleteIfExists(copy);
        }
    }

    /** Readers that use the old segment get a {@link ClosedChannelException} and wait for the lock. */
    private void replace(Segment segment, Path copy) throws IOException {
        appendLock.lock();
        try {
            requireUsable();
            if (segments.get(segment.baseOffset()) != segment) {
                throw new ClosedChannelException(); // deleted meanwhile
            }
            segment.close(); // Windows cannot replace an open file
            IOException failure = null;
            try {
                Files.move(copy, segment.file(), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                Disk.flushDirectory(directory);
            } catch (IOException e) {
                failure = e;
            }
            segments.put(segment.baseOffset(), openAgain(segment)); // readers must not see it before it is checked
            if (failure != null) {
                throw failure;
            }
        } finally {
            appendLock.unlock();
        }
    }

    /** Opens the current file of a closed segment. It is either the old or the new one, and both are complete. */
    private Segment openAgain(Segment closed) throws IOException {
        Segment segment = null;
        try {
            segment = Segment.open(closed.file(), opener);
            segment.scan(false, (batch, data, at) -> { });
            return segment;
        } catch (IOException | RuntimeException | Error e) {
            failed = true;
            if (segment != null) {
                segment.close();
            }
            throw e;
        }
    }

    private static boolean isCompacting(Path file) {
        return file.getFileName().toString().endsWith(COMPACTING_SUFFIX);
    }

    /** Waits if a file is just being replaced. Returns whether it makes sense to try again. */
    private boolean canReadAgain() {
        appendLock.lock();
        try {
            return !closed && !failed;
        } finally {
            appendLock.unlock();
        }
    }

    /** Returns the number of files that were deleted. The caller holds the lock. */
    private int moveStart(long newStart) throws IOException {
        startFile.write(newStart + "\n");
        startOffset = newStart; // set before files are closed, so readers can tell why they are
        int count = 0;
        for (Long second = segments.higherKey(segments.firstKey()); second != null && second <= newStart;
                second = segments.higherKey(second)) {
            Segment segment = segments.pollFirstEntry().getValue();
            count++;
            try {
                segment.close();
                Files.delete(segment.file());
            } catch (IOException e) {
                LOG.log(Level.WARNING, "Cannot delete an old file yet. The next start tries again", e);
            }
        }
        transactions.forgetBefore(newStart);
        LOG.log(Level.INFO, "Deleted " + count + " old files of " + directory + ". It now starts at offset "
                + newStart);
        return count;
    }

    public long startOffset() {
        return startOffset;
    }

    /** The offset that the next message will get. */
    public long endOffset() {
        return endOffset;
    }

    /** The size of all message files. */
    public long sizeInBytes() {
        return segments.values().stream().mapToLong(Segment::size).sum();
    }

    /**
     * Returns the offset where the first unfinished transaction starts, or {@link #endOffset} if there is none. All
     * messages before it are either committed or in {@link #abortedTransactions}.
     */
    public long lastStableOffset() {
        long end = endOffset; // read first: a new transaction is remembered before the end moves past it
        return Math.min(end, transactions.firstOngoing());
    }

    /**
     * Returns what readers of committed messages have to ignore in these messages.
     *
     * @param offset the offset that was asked for
     * @param batches the result of {@link #read}
     */
    public List<AbortedTransaction> abortedTransactions(long offset, byte[] batches) {
        ByteBuffer data = ByteBuffer.wrap(batches);
        long end = offset;
        for (int at = 0; at < batches.length; ) {
            RecordBatch batch = RecordBatch.readHeader(data, at);
            end = batch.nextOffset();
            at += (int) batch.totalBytes();
        }
        return transactions.abortedBetween(offset, end);
    }

    /** The producer of a transactional batch. */
    public record TransactionalProducer(long id, short epoch) {
    }

    /** Returns the producer if the data starts with a transactional batch, otherwise null. */
    public static TransactionalProducer transactionalProducer(byte[] batches) {
        if (batches.length < RecordBatch.HEADER_BYTES) {
            return null;
        }
        RecordBatch first = RecordBatch.readHeader(ByteBuffer.wrap(batches), 0);
        return first.isTransactional() ? new TransactionalProducer(first.producerId(), first.producerEpoch()) : null;
    }

    /** Ends the transaction of this producer. Does nothing if it has none here, so this can be repeated. */
    public void endTransaction(long producerId, short producerEpoch, boolean commit, long nowMillis)
            throws IOException {
        long writtenTo;
        appendLock.lock();
        try {
            requireUsable();
            if (transactions.isOngoing(producerId)) {
                write(RecordBatch.marker(producerId, producerEpoch, commit, nowMillis));
            }
            writtenTo = nextOffset;
        } finally {
            appendLock.unlock();
        }
        flushTo(writtenTo);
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

        long offset;
        long writtenTo;
        appendLock.lock();
        try {
            requireUsable();
            long duplicateOffset = producers.findDuplicate(first);
            offset = duplicateOffset >= 0 ? duplicateOffset : write(data);
            writtenTo = nextOffset; // also for a repeated batch, because the first one may not be flushed yet
        } finally {
            appendLock.unlock();
        }
        flushTo(writtenTo);
        return offset;
    }

    /**
     * Returns when everything before the offset is on disk and visible. While one thread flushes, others write their
     * messages and wait here. The next flush is then enough for all of them.
     */
    private void flushTo(long offset) throws IOException {
        if (endOffset >= offset) {
            return;
        }
        flushLock.lock();
        try {
            if (endOffset >= offset) {
                return; // somebody else did it
            }
            Segment segment;
            long flushedTo;
            appendLock.lock();
            try {
                requireUsable();
                segment = segments.lastEntry().getValue(); // the ones before were flushed when they were full
                flushedTo = nextOffset;
            } finally {
                appendLock.unlock();
            }
            flushOutsideLock(segment);
            appendLock.lock();
            try {
                if (nextOffset == flushedTo) {
                    unflushed = false; // not earlier: until then, a new segment must not be started without a flush
                }
                endOffset = flushedTo;
            } finally {
                appendLock.unlock();
            }
        } finally {
            flushLock.unlock();
        }
    }

    private void flushOutsideLock(Segment segment) throws IOException {
        try {
            segment.flush();
        } catch (IOException | RuntimeException | Error e) {
            appendLock.lock();
            try {
                boolean wasFull = segments.lastEntry().getValue() != segment;
                if (e instanceof ClosedChannelException && wasFull && !closed && !failed) {
                    return; // it was flushed when it was full, and then deleted or compacted
                }
                failed = true;
                throw e;
            } finally {
                appendLock.unlock();
            }
        }
    }

    /**
     * Writes valid batches and returns the offset of the first message. The caller holds the lock, and calls
     * {@link #flushTo} without it afterwards.
     */
    private long write(ByteBuffer data) throws IOException {
        long baseOffset = nextOffset;
        long newOffset = baseOffset;
        long latestTime = Long.MIN_VALUE;
        int size = data.limit();
        for (int at = 0; at < size; ) {
            RecordBatch.assign(data, at, newOffset, LEADER_EPOCH);
            RecordBatch batch = RecordBatch.readHeader(data, at);
            newOffset = batch.nextOffset();
            latestTime = Math.max(latestTime, batch.maxTimestamp());
            at += (int) batch.totalBytes();
        }
        try {
            segmentFor(size).append(data, baseOffset, latestTime);
            unflushed = true;
            remember(RecordBatch.readHeader(data, 0), data, 0); // numbered batches and markers always come alone
        } catch (IOException | RuntimeException | Error e) { // for example if there is not enough memory
            failed = true; // it is unknown what reached the disk
            throw e;
        }
        nextOffset = newOffset;
        if (!settings.flushesEveryAppend()) {
            endOffset = newOffset;
        }
        return baseOffset;
    }

    /** Writes everything confirmed so far to disk. Only needed if appends are not flushed. */
    public void flush() throws IOException {
        appendLock.lock();
        try {
            requireUsable();
            flushIfNeeded();
        } finally {
            appendLock.unlock();
        }
    }

    private void flushIfNeeded() throws IOException {
        if (unflushed) {
            try {
                segments.lastEntry().getValue().flush();
            } catch (IOException | RuntimeException | Error e) {
                failed = true; // flushing again could wrongly report success
                throw e;
            }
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
        Segment next = Segment.create(directory, nextOffset, opener);
        segments.put(next.baseOffset(), next);
        return next;
    }

    /**
     * Finds the first message from this time on, or returns null if there is none. Some types of compression cannot be
     * read here. Then the result is the start of the batch, so some earlier messages can come first.
     */
    public OffsetAndTime findByTime(long time) throws IOException {
        long end = endOffset;
        for (Long base : segments.keySet()) {
            OffsetAndTime found = findByTime(base, time, end);
            if (found != null) {
                return found;
            }
        }
        return null;
    }

    private OffsetAndTime findByTime(Long base, long time, long end) throws IOException {
        while (true) {
            Segment segment = segments.get(base);
            if (segment == null) {
                return null; // this file was just deleted because it is old, so continue with the next one
            }
            try {
                return segment.findByTime(time, startOffset, end);
            } catch (ClosedChannelException e) {
                if (!canReadAgain() || segments.get(base) == segment) {
                    throw e;
                }
            }
        }
    }

    /**
     * Returns whole batches, starting with the one that contains the offset. That batch may begin before the
     * offset; clients skip the messages they did not ask for. At the end of the log the result is empty.
     *
     * @param maxBytes the size limit
     * @param atLeastOne whether to return the first batch even if it is over the limit
     * @param onlyStable whether to stop at the {@link #lastStableOffset}
     */
    public byte[] read(long offset, int maxBytes, boolean atLeastOne, boolean onlyStable)
            throws IOException, OffsetOutOfRangeException {
        for (int attempt = 1; ; attempt++) {
            try {
                return readFrom(offset, maxBytes, atLeastOne, onlyStable);
            } catch (ClosedChannelException e) {
                if (offset < startOffset()) { // these messages were deleted while they were read
                    throw new OffsetOutOfRangeException(offset, startOffset(), endOffset);
                }
                if (attempt == MAX_READ_ATTEMPTS || !canReadAgain()) {
                    throw e;
                }
            }
        }
    }

    byte[] read(long offset, int maxBytes, boolean atLeastOne) throws IOException, OffsetOutOfRangeException {
        return read(offset, maxBytes, atLeastOne, false);
    }

    private byte[] readFrom(long offset, int maxBytes, boolean atLeastOne, boolean onlyStable)
            throws IOException, OffsetOutOfRangeException {
        long end = endOffset;
        if (offset < startOffset() || offset > end) {
            throw new OffsetOutOfRangeException(offset, startOffset(), end);
        }
        if (onlyStable) {
            end = Math.min(end, transactions.firstOngoing()); // in this order, see lastStableOffset
        }
        if (offset >= end) {
            return new byte[0];
        }
        var first = segments.floorEntry(offset);
        if (first == null) { // deleted since the check
            throw new OffsetOutOfRangeException(offset, startOffset(), end);
        }
        Segment segment = first.getValue();
        long position = segment.findPosition(offset);
        List<byte[]> result = new ArrayList<>(); // one element for each segment, usually only one
        int size = 0;
        while (true) {
            // Looked up first: once a next segment exists, this one is complete and its size is final. The other
            // way around, messages added to this one in between would be skipped.
            var next = segments.higherEntry(segment.baseOffset());
            long available = segment.size() - position;
            byte[] batches = readBatches(segment, position, end, maxBytes - size, atLeastOne && size == 0);
            result.add(batches);
            size += batches.length;
            if (batches.length < available || next == null) {
                return result.size() == 1 ? batches : join(result, size);
            }
            segment = next.getValue();
            position = 0;
        }
    }

    /**
     * Returns the batches that fit, or nothing.
     *
     * @param endOffset where to stop. An append makes the segment larger before it moves the end of the log. A
     *     client that got such a batch too early could ask for the next offset and be told that it is invalid.
     */
    private static byte[] readBatches(Segment segment, long position, long endOffset, int maxBytes,
            boolean atLeastOne) throws IOException {
        long available = segment.size() - position;
        long wanted = Math.min(available, maxBytes);
        if (atLeastOne && available > 0) {
            wanted = Math.max(wanted, segment.readHeader(position).totalBytes());
        }
        if (wanted < RecordBatch.HEADER_BYTES) {
            return new byte[0];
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
        return complete == wanted ? data.array() : Arrays.copyOf(data.array(), complete);
    }

    private static byte[] join(List<byte[]> parts, int size) {
        ByteBuffer joined = ByteBuffer.allocate(size);
        parts.forEach(joined::put);
        return joined.array();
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
            producers.clear();
            closeSegments();
        }
        // A compaction stops at the closed files. Afterwards nobody creates files here, so they can be deleted.
        compactionLock.lock();
        compactionLock.unlock();
    }

    /** Deletes the files of a closed log and its directory. It does not matter if some are already gone. */
    public static void delete(Path directory) throws IOException {
        if (Files.notExists(directory)) {
            return;
        }
        List<Path> files;
        try (Stream<Path> entries = Files.list(directory)) {
            files = entries.filter(file -> Segment.isSegmentFile(file)
                    || isCompacting(file)
                    || file.getFileName().toString().startsWith(START_FILE)) // also its temporary file
                    .toList();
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
