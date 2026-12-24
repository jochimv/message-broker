package broker.log;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

/**
 * The header of a record batch, format version 2. Only {@link RecordTimes} looks at the records after it.
 *
 * @param totalBytes the size of the whole batch; a long, because a damaged length can be any number
 */
record RecordBatch(long baseOffset, long totalBytes, int leaderEpoch, byte magic, int crc, short attributes,
        int lastOffsetDelta, long firstTimestamp, long maxTimestamp, long producerId, short producerEpoch,
        int baseSequence, int recordCount) {
    static final int HEADER_BYTES = 61;
    static final byte MAGIC = 2;

    private static final int LENGTH_AT = 8;
    private static final int LEADER_EPOCH_AT = 12;
    private static final int MAGIC_AT = 16;
    private static final int CRC_AT = 17;
    private static final int ATTRIBUTES_AT = 21;
    private static final int LAST_OFFSET_DELTA_AT = 23;
    private static final int FIRST_TIMESTAMP_AT = 27;
    private static final int MAX_TIMESTAMP_AT = 35;
    private static final int PRODUCER_ID_AT = 43;
    private static final int PRODUCER_EPOCH_AT = 51;
    private static final int BASE_SEQUENCE_AT = 53;
    private static final int RECORD_COUNT_AT = 57;

    /** The batch length does not count the base offset and the length field itself. */
    private static final int BYTES_BEFORE_LENGTH_COUNTS = 12;

    private static final int COMPRESSION_MASK = 0x07;
    private static final int LAST_COMPRESSION_TYPE = 4;
    private static final int ONE_TIME_MASK = 0x08;
    private static final int TRANSACTIONAL_MASK = 0x10;
    private static final int CONTROL_MASK = 0x20;

    /** The only record of a marker, see {@link #marker}. Its last part is the type: 0 to abort, 1 to commit. */
    private static final byte[] MARKER_RECORD_START = {
        32,         // record length 16, as a zigzag number like the ones below
        0, 0, 0,    // attributes, time delta, offset delta
        8,          // key length 4
        0, 0        // key: version
    };
    private static final int MARKER_TYPE_AT = HEADER_BYTES + MARKER_RECORD_START.length;
    private static final byte[] MARKER_RECORD_END = {
        12,         // value length 6
        0, 0,       // value: version
        0, 0, 0, 0, // value: coordinator epoch, which never changes on a single server
        0           // no headers
    };

    /** Reads the header that starts at the given index. The caller makes sure that all its bytes are there. */
    static RecordBatch readHeader(ByteBuffer buffer, int at) {
        return new RecordBatch(
                buffer.getLong(at),
                buffer.getInt(at + LENGTH_AT) + (long) BYTES_BEFORE_LENGTH_COUNTS,
                buffer.getInt(at + LEADER_EPOCH_AT),
                buffer.get(at + MAGIC_AT),
                buffer.getInt(at + CRC_AT),
                buffer.getShort(at + ATTRIBUTES_AT),
                buffer.getInt(at + LAST_OFFSET_DELTA_AT),
                buffer.getLong(at + FIRST_TIMESTAMP_AT),
                buffer.getLong(at + MAX_TIMESTAMP_AT),
                buffer.getLong(at + PRODUCER_ID_AT),
                buffer.getShort(at + PRODUCER_EPOCH_AT),
                buffer.getInt(at + BASE_SEQUENCE_AT),
                buffer.getInt(at + RECORD_COUNT_AT));
    }

    /**
     * Creates the batch that ends a transaction. It is a message too, with its own offset, but clients do not show
     * it. The offset is assigned later.
     */
    static ByteBuffer marker(long producerId, short producerEpoch, boolean committed, long timeMillis) {
        int size = MARKER_TYPE_AT + Short.BYTES + MARKER_RECORD_END.length;
        ByteBuffer batch = ByteBuffer.allocate(size);
        batch.putInt(LENGTH_AT, size - BYTES_BEFORE_LENGTH_COUNTS);
        batch.put(MAGIC_AT, MAGIC);
        batch.putShort(ATTRIBUTES_AT, (short) (TRANSACTIONAL_MASK | CONTROL_MASK));
        batch.putLong(FIRST_TIMESTAMP_AT, timeMillis);
        batch.putLong(MAX_TIMESTAMP_AT, timeMillis);
        batch.putLong(PRODUCER_ID_AT, producerId);
        batch.putShort(PRODUCER_EPOCH_AT, producerEpoch);
        batch.putInt(BASE_SEQUENCE_AT, -1);
        batch.putInt(RECORD_COUNT_AT, 1);
        batch.put(HEADER_BYTES, MARKER_RECORD_START);
        batch.putShort(MARKER_TYPE_AT, (short) (committed ? 1 : 0));
        batch.put(MARKER_TYPE_AT + Short.BYTES, MARKER_RECORD_END);
        updateCrc(batch);
        return batch;
    }

    private static void updateCrc(ByteBuffer batch) {
        CRC32C crc = new CRC32C();
        crc.update(batch.slice(ATTRIBUTES_AT, batch.capacity() - ATTRIBUTES_AT));
        batch.putInt(CRC_AT, (int) crc.getValue());
    }

    /** Returns a batch with other records but the same offsets, times, producer and compression. */
    static byte[] withRecords(byte[] header, int recordCount, byte[] records) {
        ByteBuffer batch = ByteBuffer.allocate(HEADER_BYTES + records.length);
        batch.put(0, header, 0, HEADER_BYTES);
        batch.put(HEADER_BYTES, records);
        batch.putInt(LENGTH_AT, batch.capacity() - BYTES_BEFORE_LENGTH_COUNTS);
        batch.putInt(RECORD_COUNT_AT, recordCount);
        updateCrc(batch);
        return batch.array();
    }

    /** Returns a batch that has no records any more, but covers the same offsets. */
    static byte[] withoutRecords(byte[] header) {
        ByteBuffer changed = ByteBuffer.wrap(header.clone());
        short attributes = changed.getShort(ATTRIBUTES_AT);
        changed.putShort(ATTRIBUTES_AT, (short) (attributes & ~COMPRESSION_MASK)); // compressed nothing is not empty
        return withRecords(changed.array(), 0, new byte[0]);
    }

    /** Creates a batch without records that covers these offsets. */
    static ByteBuffer empty(long baseOffset, long nextOffset, long time) {
        ByteBuffer batch = ByteBuffer.allocate(HEADER_BYTES);
        batch.putInt(LENGTH_AT, HEADER_BYTES - BYTES_BEFORE_LENGTH_COUNTS);
        batch.put(MAGIC_AT, MAGIC);
        batch.putInt(LAST_OFFSET_DELTA_AT, Math.toIntExact(nextOffset - baseOffset - 1));
        batch.putLong(FIRST_TIMESTAMP_AT, time);
        batch.putLong(MAX_TIMESTAMP_AT, time);
        batch.putLong(PRODUCER_ID_AT, -1);
        batch.putShort(PRODUCER_EPOCH_AT, (short) -1);
        batch.putInt(BASE_SEQUENCE_AT, -1);
        updateCrc(batch);
        assign(batch, 0, baseOffset, PartitionLog.LEADER_EPOCH);
        return batch;
    }

    /** Whether the batch at the given index is a marker that commits a transaction. */
    boolean isCommitMarker(ByteBuffer data, int at) {
        return isControl() && totalBytes >= MARKER_TYPE_AT + Short.BYTES && data.getShort(at + MARKER_TYPE_AT) == 1;
    }

    boolean isUncompressed() {
        return (attributes & COMPRESSION_MASK) == 0;
    }

    boolean isGzip() {
        return (attributes & COMPRESSION_MASK) == 1;
    }

    /** Whether the maximum time counts for all messages, not the time in each one. Producers do not send this. */
    boolean hasOneTimeForAll() {
        return (attributes & ONE_TIME_MASK) != 0;
    }

    boolean isTransactional() {
        return (attributes & TRANSACTIONAL_MASK) != 0;
    }

    /** Whether the batch was written by the broker itself, to end a transaction. */
    boolean isControl() {
        return (attributes & CONTROL_MASK) != 0;
    }

    /** Whether the producer numbers its messages, so that repeated ones are recognised. */
    boolean isNumbered() {
        return producerId >= 0;
    }

    /** The number of the last message. Numbers start again at 0 after the largest int. */
    int lastSequence() {
        return (baseSequence + lastOffsetDelta) & Integer.MAX_VALUE;
    }

    long nextOffset() {
        return baseOffset + lastOffsetDelta + 1;
    }

    /** The checksum covers everything from the attributes to the end of the batch. */
    boolean hasValidCrc(ByteBuffer buffer, int at) {
        CRC32C actual = new CRC32C();
        actual.update(buffer.slice(at + ATTRIBUTES_AT, (int) totalBytes - ATTRIBUTES_AT));
        return (int) actual.getValue() == crc;
    }

    /** Checks the batch at the given index of a producer's data and returns its header. */
    static RecordBatch readFromProducer(ByteBuffer data, int at) throws InvalidBatchException {
        int available = data.limit() - at;
        if (available < HEADER_BYTES) {
            throw new InvalidBatchException("The batch header is incomplete");
        }
        RecordBatch batch = readHeader(data, at);
        if (batch.magic != MAGIC) {
            throw new InvalidBatchException("Unsupported message format " + batch.magic);
        }
        if (batch.totalBytes < HEADER_BYTES || batch.totalBytes > available) {
            throw new InvalidBatchException("The batch length does not match the data");
        }
        if (!batch.hasValidCrc(data, at)) {
            throw new InvalidBatchException("The batch checksum does not match");
        }
        if ((batch.attributes & COMPRESSION_MASK) > LAST_COMPRESSION_TYPE) {
            throw new InvalidBatchException("Unknown compression type");
        }
        if (batch.isControl()) {
            throw new InvalidBatchException("Only the broker writes control batches");
        }
        if (batch.isTransactional() && !batch.isNumbered()) {
            throw new InvalidBatchException("A transactional batch needs a producer ID");
        }
        // A new batch has no gaps. Otherwise the offsets given out would not match the records.
        if (batch.recordCount < 1 || batch.lastOffsetDelta != batch.recordCount - 1) {
            throw new InvalidBatchException("The record count does not match the last offset");
        }
        if (batch.isNumbered() && (batch.producerEpoch < 0 || batch.baseSequence < 0)) {
            throw new InvalidBatchException("The producer epoch or sequence number is missing");
        }
        return batch;
    }

    /**
     * Returns whether the batch at the given index of a log file is complete, undamaged and has the right offset.
     * The caller makes sure that at least the header is there.
     */
    boolean isIntact(ByteBuffer data, int at, long expectedOffset, int expectedLeaderEpoch) {
        return magic == MAGIC && baseOffset == expectedOffset && leaderEpoch == expectedLeaderEpoch
                && totalBytes >= HEADER_BYTES && totalBytes <= data.limit() - at && lastOffsetDelta >= 0
                && hasValidCrc(data, at);
    }

    /** Both fields sit before the part covered by the checksum, which therefore stays valid. */
    static void assign(ByteBuffer data, int at, long baseOffset, int leaderEpoch) {
        data.putLong(at, baseOffset);
        data.putInt(at + LEADER_EPOCH_AT, leaderEpoch);
    }
}
