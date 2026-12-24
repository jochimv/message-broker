package broker.log;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HashMap;
import java.util.Map;

/**
 * Removes messages when a later one has the same key. First {@link #learn} finds the latest offset of each key, then
 * {@link #rewrite} copies the files without the outdated messages.
 *
 * <p>Offsets never change, and every offset still belongs to a batch. If nothing is left of a batch, its header
 * stays. Headers next to each other become one.
 *
 * <p>Some batches cannot be read here, see {@link BatchRecords#open}. They are copied as they are, and do not make
 * other messages outdated. So too much can remain, but never too little.
 */
final class Compaction {
    /** A message without a value says that its key was deleted. Readers have this much time to notice. */
    static final long DELETION_MILLIS = 24 * 60 * 60 * 1000;
    /** So many batches of a producer are needed to recognise repeated ones, see {@link ProducerSequences}. */
    private static final int NEEDED_BATCHES = ProducerSequences.REMEMBERED_BATCHES;

    /** 128 bits of a hash, so two keys never have the same in practice. */
    private record KeyHash(long first, long second) {
    }

    private final Map<KeyHash, Long> latestOffsets = new HashMap<>();
    /** How many batches of each producer were not reached yet by {@link #rewrite}. */
    private final Map<Long, Integer> batchesLeft = new HashMap<>();
    private final MessageDigest digest;
    private final int maxKeys;
    private final long nowMillis;
    private long learnedTo;
    /** Whether an earlier batch can contain messages that nobody knows of. */
    private boolean passedUnreadable;

    /** @param maxKeys about how many keys fit in memory */
    Compaction(int maxKeys, long nowMillis) {
        this.maxKeys = maxKeys;
        this.nowMillis = nowMillis;
        try {
            this.digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e); // every Java has it
        }
    }

    /**
     * Remembers the keys of a segment as long as they fit. All segments that can be rewritten have to come here first,
     * in the order of their offsets.
     *
     * @param firstOffset the keys before it are not needed, because an earlier compaction has handled them
     */
    void learn(Segment segment, long firstOffset) throws IOException {
        for (long position = 0; position < segment.size(); ) {
            RecordBatch batch = segment.readHeader(position);
            if (batch.isNumbered()) {
                batchesLeft.merge(batch.producerId(), 1, Integer::sum);
            }
            if (latestOffsets.size() < maxKeys) {
                if (batch.nextOffset() > firstOffset) {
                    learn(BatchRecords.open(segment, position, batch));
                }
                learnedTo = batch.nextOffset();
            }
            position += batch.totalBytes();
        }
    }

    private void learn(BatchRecords records) {
        if (records != null) {
            for (BatchRecords.Entry entry : records.entries()) {
                if (entry.key() != null) {
                    latestOffsets.put(hash(entry.key()), entry.offset());
                }
            }
        }
    }

    /** Later messages were not looked at, so nothing is known about them. */
    long learnedTo() {
        return learnedTo;
    }

    private KeyHash hash(ByteBuffer key) {
        digest.update(key.duplicate());
        ByteBuffer hash = ByteBuffer.wrap(digest.digest());
        return new KeyHash(hash.getLong(), hash.getLong());
    }

    /**
     * Copies what is still needed. Segments have to come in the order of their offsets, starting with the first.
     *
     * @return whether the copy differs. Then it has to replace the original, even if it is not smaller: later segments
     *     are copied without the messages that say what was deleted here.
     */
    boolean rewrite(Segment segment, FileChannel target) throws IOException {
        boolean changed = false;
        Output output = new Output(target);
        for (long position = 0; position < segment.size(); ) {
            RecordBatch batch = segment.readHeader(position);
            long start = position;
            position += batch.totalBytes();
            boolean isNeededForProducer = batch.isNumbered()
                    && batchesLeft.merge(batch.producerId(), -1, Integer::sum) < NEEDED_BATCHES;

            BatchRecords records = BatchRecords.open(segment, start, batch);
            if (records == null) {
                passedUnreadable = true;
            } else if (!records.entries().stream().allMatch(this::isNeeded)) {
                byte[] kept = records.keep(this::isNeeded);
                batch = RecordBatch.readHeader(ByteBuffer.wrap(kept), 0);
                changed = true;
                if (batch.recordCount() > 0 || isNeededForProducer) {
                    output.write(ByteBuffer.wrap(kept));
                    continue;
                }
            }
            if (records != null && batch.recordCount() == 0 && !isNeededForProducer) {
                changed |= output.writeEmpty(batch);
            } else {
                output.copy(segment, start, batch.totalBytes());
            }
        }
        output.finish();
        return changed;
    }

    private boolean isNeeded(BatchRecords.Entry entry) {
        if (entry.key() == null) {
            return true;
        }
        Long latest = latestOffsets.get(hash(entry.key()));
        if (latest != null && latest > entry.offset()) {
            return false;
        }
        // Once this is gone, nothing may be left that it deleted.
        return entry.hasValue() || passedUnreadable || entry.offset() >= learnedTo
                || entry.time() >= nowMillis - DELETION_MILLIS;
    }

    /** Joins empty batches. */
    private static final class Output {
        private static final int COPY_BYTES = 256 * 1024;

        private final FileChannel target;
        private RecordBatch firstEmpty;
        private RecordBatch lastEmpty;
        private long latestTime;

        Output(FileChannel target) {
            this.target = target;
        }

        /** Returns whether it was joined with the one before. */
        boolean writeEmpty(RecordBatch batch) throws IOException {
            if (firstEmpty != null && batch.nextOffset() - firstEmpty.baseOffset() > Integer.MAX_VALUE) {
                finish(); // one batch cannot cover more offsets
            }
            boolean joined = firstEmpty != null;
            latestTime = joined ? Math.max(latestTime, batch.maxTimestamp()) : batch.maxTimestamp();
            firstEmpty = joined ? firstEmpty : batch;
            lastEmpty = batch;
            return joined;
        }

        void write(ByteBuffer batch) throws IOException {
            finish();
            append(batch);
        }

        void copy(Segment source, long position, long length) throws IOException {
            finish();
            for (long done = 0; done < length; ) {
                ByteBuffer part = ByteBuffer.allocate((int) Math.min(COPY_BYTES, length - done));
                source.readFully(part, position + done);
                append(part.flip());
                done += part.capacity();
            }
        }

        void finish() throws IOException {
            if (firstEmpty != null) {
                append(RecordBatch.empty(firstEmpty.baseOffset(), lastEmpty.nextOffset(), latestTime));
                firstEmpty = null;
            }
        }

        private void append(ByteBuffer data) throws IOException {
            while (data.hasRemaining()) {
                target.write(data);
            }
        }
    }
}
