package broker.log;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;

class RecordBatchTest {
    private static final byte[] RECORDS = {1, 2, 3, 4, 5};

    @Test
    void readsTheHeader() throws InvalidBatchException {
        byte[] data = TestBatches.batch(3, RECORDS, 1234L);
        RecordBatch batch = RecordBatch.readFromProducer(ByteBuffer.wrap(data), 0);
        assertEquals(66, batch.totalBytes());
        assertEquals(3, batch.recordCount());
        assertEquals(2, batch.lastOffsetDelta());
        assertEquals(1234L, batch.maxTimestamp());
        assertEquals(3, batch.nextOffset());
    }

    @Test
    void assigningAnOffsetKeepsTheChecksumValid() {
        ByteBuffer data = ByteBuffer.wrap(TestBatches.batch(3, RECORDS));
        RecordBatch.assign(data, 0, 1_000_000_000_000L, 0);
        RecordBatch batch = RecordBatch.readHeader(data, 0);
        assertEquals(1_000_000_000_000L, batch.baseOffset());
        assertEquals(1_000_000_000_003L, batch.nextOffset());
        assertTrue(batch.hasValidCrc(data, 0));
    }

    @Test
    void refusesABatchCutAtAnyPosition() {
        byte[] valid = TestBatches.batch(3, RECORDS);
        for (int length = 0; length < valid.length; length++) {
            assertRefused(Arrays.copyOf(valid, length));
        }
    }

    @Test
    void refusesAnyChangedByteCoveredByTheChecksum() {
        byte[] valid = TestBatches.batch(3, RECORDS);
        for (int i = 16; i < valid.length; i++) { // from the magic byte on
            byte[] changed = valid.clone();
            changed[i] ^= 1;
            assertRefused(changed);
        }
    }

    @Test
    void refusesFieldsThatCannotBeStored() {
        for (int badLength : new int[] {Integer.MIN_VALUE, -12, 0, 48, Integer.MAX_VALUE}) {
            assertRefused(changed(b -> b.putInt(8, badLength)));
        }
        assertRefused(changed(b -> b.putShort(21, (short) 5)));    // unknown compression
        assertRefused(changed(b -> b.putShort(21, (short) 0x10))); // transactional
        assertRefused(changed(b -> b.putShort(21, (short) 0x20))); // control batch
        assertRefused(changed(b -> b.putInt(57, 4)));              // more records than offsets
        assertRefused(changed(b -> b.putInt(23, -1).putInt(57, 0)));
        assertRefused(changed(b -> b.putInt(23, -5).putInt(57, -4)));
    }

    @Test
    void acceptsEveryKnownCompression() {
        for (short type = 0; type <= 4; type++) {
            short attributes = type;
            byte[] data = changed(b -> b.putShort(21, attributes));
            assertDoesNotThrow(() -> RecordBatch.readFromProducer(ByteBuffer.wrap(data), 0));
        }
    }

    private static byte[] changed(Consumer<ByteBuffer> change) {
        byte[] data = TestBatches.batch(3, RECORDS);
        change.accept(ByteBuffer.wrap(data));
        return TestBatches.withCrc(data);
    }

    private static void assertRefused(byte[] data) {
        assertThrows(InvalidBatchException.class, () -> RecordBatch.readFromProducer(ByteBuffer.wrap(data), 0));
    }
}
