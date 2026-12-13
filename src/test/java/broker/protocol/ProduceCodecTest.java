package broker.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.protocol.ProduceRequest.PartitionData;
import broker.protocol.ProduceResponse.PartitionResult;
import broker.protocol.ProduceResponse.TopicResult;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The bytes are written by hand from the protocol documentation. */
class ProduceCodecTest {
    // null transactional ID, acks -1, timeout, topic "t" with partition 1 (3 bytes) and partition 2 (null)
    private static final String REQUEST = "ffff ffff 00007530 00000001 0001 74 00000002 "
            + "00000001 00000003 aabbcc 00000002 ffffffff";

    private static final ProduceResponse RESPONSE = new ProduceResponse(List.of(new TopicResult("t", List.of(
            new PartitionResult(1, ErrorCode.NONE, 5, 0, null),
            new PartitionResult(2, ErrorCode.CORRUPT_MESSAGE, -1, -1, "no")))));
    private static final String TOPIC = "00000001 0001 74 00000002 ";
    private static final String GOOD = "00000001 0000 0000000000000005 ffffffffffffffff ";
    private static final String BAD = "00000002 0002 ffffffffffffffff ffffffffffffffff ";
    private static final String THROTTLE = "00000000";

    @Test
    void request() {
        ByteReader in = Hex.reader(REQUEST);
        ProduceRequest request = ProduceRequest.read(in);
        in.expectEnd();
        assertEquals(-1, request.acks());
        assertEquals("t", request.topics().get(0).name());
        List<PartitionData> partitions = request.topics().get(0).partitions();
        assertEquals(1, partitions.get(0).index());
        assertArrayEquals(Hex.bytes("aabbcc"), partitions.get(0).records());
        assertEquals(2, partitions.get(1).index());
        assertNull(partitions.get(1).records());
    }

    @Test
    void requestCutAtAnyPositionIsRejected() {
        byte[] valid = Hex.bytes(REQUEST);
        for (int length = 0; length < valid.length; length++) {
            ByteReader in = new ByteReader(Arrays.copyOf(valid, length));
            assertThrows(ProtocolException.class, () -> ProduceRequest.read(in));
        }
    }

    @Test
    void responseVersions() {
        assertWritten(3, TOPIC + GOOD + BAD + THROTTLE);
        assertWritten(4, TOPIC + GOOD + BAD + THROTTLE);
        String start = "0000000000000000 ";
        String noStart = "ffffffffffffffff ";
        for (int version = 5; version <= 7; version++) {
            assertWritten(version, TOPIC + GOOD + start + BAD + noStart + THROTTLE);
        }
        assertWritten(8, TOPIC + GOOD + start + "00000000 ffff " + BAD + noStart + "00000000 0002 6e6f " + THROTTLE);
    }

    private static void assertWritten(int version, String hex) {
        assertEquals(Hex.compact(hex), Hex.written(out -> RESPONSE.write(out, (short) version)));
    }
}
