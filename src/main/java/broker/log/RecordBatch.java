package broker.log;

import java.nio.ByteBuffer;
import java.util.zip.CRC32C;

/**
 * The header of a record batch, format version 2. The records after it are never decoded here.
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
    private static final int TRANSACTIONAL_OR_CONTROL_MASK = 0x30;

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
        if ((batch.attributes & TRANSACTIONAL_OR_CONTROL_MASK) != 0) {
            throw new InvalidBatchException("Transactions are not supported");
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
