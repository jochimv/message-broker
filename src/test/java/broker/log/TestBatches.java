package broker.log;

import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.zip.CRC32C;

/**
 * Builds batches the way a producer would. The record bytes are usually nonsense, because the broker hardly ever reads
 * them.
 */
public final class TestBatches {
    private TestBatches() {
    }

    public static byte[] batch(int recordCount, byte[] records) {
        return batch(recordCount, records, 0L);
    }

    public static byte[] batch(int recordCount, byte[] records, long timestamp) {
        ByteBuffer buffer = ByteBuffer.allocate(61 + records.length);
        buffer.putLong(0);                             // base offset
        buffer.putInt(buffer.capacity() - 12);         // batch length
        buffer.putInt(-1);                             // partition leader epoch
        buffer.put((byte) 2);                          // magic
        buffer.putInt(0);                              // CRC, set below
        buffer.putShort((short) 0);                    // attributes
        buffer.putInt(recordCount - 1);                // last offset delta
        buffer.putLong(timestamp).putLong(timestamp);  // base and maximum timestamp
        buffer.putLong(-1).putShort((short) -1).putInt(-1); // producer ID, producer epoch, base sequence
        buffer.putInt(recordCount);
        buffer.put(records);
        return withCrc(buffer.array());
    }

    public static byte[] numbered(int recordCount, long producerId, int epoch, int firstSequence) {
        byte[] batch = batch(recordCount, new byte[] {1, 2, 3});
        ByteBuffer.wrap(batch).putLong(43, producerId).putShort(51, (short) epoch).putInt(53, firstSequence);
        return withCrc(batch);
    }

    public static byte[] transactional(int recordCount, long producerId, int epoch, int firstSequence) {
        byte[] batch = numbered(recordCount, producerId, epoch, firstSequence);
        ByteBuffer.wrap(batch).putShort(21, (short) 0x10);
        return withCrc(batch);
    }

    /** Recalculates the checksum after a test changed some field. */
    public static byte[] withCrc(byte[] batch) {
        CRC32C crc = new CRC32C();
        crc.update(batch, 21, batch.length - 21);
        ByteBuffer.wrap(batch).putInt(17, (int) crc.getValue());
        return batch;
    }

    /** Returns the batch as the log should store it. */
    public static byte[] stored(byte[] batch, long baseOffset) {
        byte[] copy = batch.clone();
        ByteBuffer.wrap(copy).putLong(0, baseOffset).putInt(12, 0);
        return copy;
    }

    public static byte[] join(byte[]... parts) {
        ByteArrayOutputStream joined = new ByteArrayOutputStream();
        Arrays.stream(parts).forEach(joined::writeBytes);
        return joined.toByteArray();
    }
}
