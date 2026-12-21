package broker.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;

import broker.protocol.ListOffsetsRequest.PartitionQuery;
import broker.protocol.ListOffsetsRequest.TopicQuery;
import broker.protocol.ListOffsetsResponse.PartitionResult;
import broker.protocol.ListOffsetsResponse.TopicResult;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The bytes are written by hand from the protocol documentation. */
class ListOffsetsCodecTest {
    private static final String TOPIC = "00000001 0001 74 00000001 00000002 ";
    private static final ListOffsetsResponse RESPONSE = new ListOffsetsResponse(List.of(new TopicResult("t",
            List.of(new PartitionResult(2, ErrorCode.NONE, -1, 9, 0)))));

    @Test
    void requestVersions() {
        String latest = "ffffffffffffffff";
        assertRead(1, "ffffffff " + TOPIC + latest);
        assertRead(2, "ffffffff 00 " + TOPIC + latest);
        assertRead(3, "ffffffff 01 " + TOPIC + latest);
        assertRead(4, "ffffffff 00 " + TOPIC + "ffffffff " + latest);
        assertRead(5, "ffffffff 00 " + TOPIC + "00000000 " + latest);
    }

    @Test
    void responseVersions() {
        String result = TOPIC + "0000 ffffffffffffffff 0000000000000009 ";
        assertWritten(1, result);
        assertWritten(2, "00000000 " + result);
        assertWritten(3, "00000000 " + result);
        assertWritten(4, "00000000 " + result + "00000000");
        assertWritten(5, "00000000 " + result + "00000000");
    }

    private static void assertRead(int version, String hex) {
        ByteReader in = Hex.reader(hex);
        assertEquals(new ListOffsetsRequest(version == 3, List.of(new TopicQuery("t",
                List.of(new PartitionQuery(2, ListOffsetsRequest.LATEST))))), ListOffsetsRequest.read(in, (short) version));
        in.expectEnd();
    }

    private static void assertWritten(int version, String hex) {
        assertEquals(Hex.compact(hex), Hex.written(out -> RESPONSE.write(out, (short) version)));
    }
}
