package broker.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;

import broker.protocol.FetchRequest.PartitionFetch;
import broker.protocol.FetchRequest.TopicFetch;
import broker.protocol.FetchResponse.PartitionResult;
import broker.protocol.FetchResponse.TopicResult;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The bytes are written by hand from the protocol documentation. */
class FetchCodecTest {
    // replica -1, wait 500 ms, at least 1 byte, at most 4096 bytes, isolation level 1
    private static final String LIMITS = "ffffffff 000001f4 00000001 00001000 01 ";
    private static final String SESSION = "00000000 ffffffff ";
    private static final String TOPIC = "00000001 0001 74 00000001 00000002 ";
    private static final String LEADER_EPOCH = "00000000 ";
    private static final String OFFSET = "0000000000000009 ";
    private static final String LOG_START = "ffffffffffffffff ";
    private static final String PARTITION_LIMIT = "00000800 ";
    private static final String FORGOTTEN = "00000001 0001 75 00000001 00000003 ";
    private static final String RACK = "0000 ";

    private static final FetchResponse RESPONSE = new FetchResponse(ErrorCode.NONE, List.of(new TopicResult("t",
            List.of(new PartitionResult(2, ErrorCode.NONE, 9, 8, 4, List.of(new FetchResponse.Aborted(7, 6)),
                    Hex.bytes("aabb"))))));

    @Test
    void requestVersions() {
        assertRead(4, LIMITS + TOPIC + OFFSET + PARTITION_LIMIT);
        assertRead(5, LIMITS + TOPIC + OFFSET + LOG_START + PARTITION_LIMIT);
        assertRead(6, LIMITS + TOPIC + OFFSET + LOG_START + PARTITION_LIMIT);
        assertRead(7, LIMITS + SESSION + TOPIC + OFFSET + LOG_START + PARTITION_LIMIT + FORGOTTEN);
        assertRead(8, LIMITS + SESSION + TOPIC + OFFSET + LOG_START + PARTITION_LIMIT + FORGOTTEN);
        assertRead(9, LIMITS + SESSION + TOPIC + LEADER_EPOCH + OFFSET + LOG_START + PARTITION_LIMIT + FORGOTTEN);
        assertRead(10, LIMITS + SESSION + TOPIC + LEADER_EPOCH + OFFSET + LOG_START + PARTITION_LIMIT + FORGOTTEN);
        assertRead(11, LIMITS + SESSION + TOPIC + LEADER_EPOCH + OFFSET + LOG_START + PARTITION_LIMIT + FORGOTTEN
                + RACK);
    }

    @Test
    void responseVersions() {
        String throttle = "00000000 ";
        String errorAndSession = "0000 00000000 ";
        String offsets = "0000 0000000000000009 0000000000000008 ";
        String start = "0000000000000004 ";
        String aborted = "00000001 0000000000000007 0000000000000006 ";
        String records = "00000002 aabb";
        assertWritten(4, throttle + TOPIC + offsets + aborted + records);
        assertWritten(5, throttle + TOPIC + offsets + start + aborted + records);
        assertWritten(6, throttle + TOPIC + offsets + start + aborted + records);
        for (int version = 7; version <= 10; version++) {
            assertWritten(version, throttle + errorAndSession + TOPIC + offsets + start + aborted + records);
        }
        assertWritten(11, throttle + errorAndSession + TOPIC + offsets + start + aborted + "ffffffff " + records);
    }

    private static void assertRead(int version, String hex) {
        ByteReader in = Hex.reader(hex);
        assertEquals(new FetchRequest(500, 1, 4096, true, 0,
                        List.of(new TopicFetch("t", List.of(new PartitionFetch(2, 9, 2048))))),
                FetchRequest.read(in, (short) version));
        in.expectEnd();
    }

    private static void assertWritten(int version, String hex) {
        assertEquals(Hex.compact(hex), Hex.written(out -> RESPONSE.write(out, (short) version)));
    }
}
