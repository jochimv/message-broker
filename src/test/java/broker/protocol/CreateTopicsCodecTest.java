package broker.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.protocol.CreateTopicsRequest.Assignment;
import broker.protocol.CreateTopicsRequest.Config;
import broker.protocol.CreateTopicsRequest.NewTopic;
import broker.protocol.CreateTopicsResponse.TopicResult;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The bytes are written by hand from the protocol documentation. */
class CreateTopicsCodecTest {
    // two topics: "t" with 3 partitions and factor 1; "u" with one assignment and one config; timeout; validate only
    private static final String REQUEST = "00000002 "
            + "0001 74 00000003 0001 00000000 00000000 "
            + "0001 75 ffffffff ffff 00000001 00000000 00000001 00000007 00000001 0001 6b ffff "
            + "00001388 01";

    @Test
    void request() {
        ByteReader in = Hex.reader(REQUEST);
        assertEquals(new CreateTopicsRequest(List.of(
                new NewTopic("t", 3, (short) 1, List.of(), List.of()),
                new NewTopic("u", -1, (short) -1, List.of(new Assignment(0, List.of(7))),
                        List.of(new Config("k", null)))), true), CreateTopicsRequest.read(in));
        in.expectEnd();
    }

    @Test
    void requestCutAtAnyPositionIsRejected() {
        byte[] valid = Hex.bytes(REQUEST);
        for (int length = 0; length < valid.length; length++) {
            ByteReader in = new ByteReader(Arrays.copyOf(valid, length));
            assertThrows(ProtocolException.class, () -> CreateTopicsRequest.read(in));
        }
    }

    @Test
    void response() {
        CreateTopicsResponse response = new CreateTopicsResponse(List.of(
                new TopicResult("t", ErrorCode.NONE, null),
                new TopicResult("u", ErrorCode.TOPIC_ALREADY_EXISTS, "no")));
        assertEquals(Hex.compact("00000000 00000002 0001 74 0000 ffff 0001 75 0024 0002 6e6f"),
                Hex.written(response::write));
    }
}
