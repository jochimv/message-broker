package broker.protocol;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import broker.protocol.MetadataResponse.Node;
import broker.protocol.MetadataResponse.Partition;
import broker.protocol.MetadataResponse.TopicEntry;
import java.util.List;
import org.junit.jupiter.api.Test;

/** The expected bytes are written by hand from the protocol documentation. */
class MetadataCodecTest {
    private static final MetadataResponse RESPONSE = new MetadataResponse(
            List.of(new Node(0, "h", 9092)), 0,
            List.of(new TopicEntry(ErrorCode.NONE, "t", List.of(new Partition(0, 0, 0, List.of(0), List.of(0)))),
                    new TopicEntry(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, "x", List.of())));

    // one broker: ID 0, host "h", port 9092, null rack
    private static final String BROKERS = "00000001 00000000 0001 68 00002384 ffff ";
    private static final String NULL_CLUSTER = "ffff ";
    private static final String CONTROLLER = "00000000 ";
    private static final String THROTTLE = "00000000 ";
    // topic: error, name, internal, partition count; partition: error, index, leader
    private static final String TOPIC_START = "0000 0001 74 00 00000001 0000 00000000 00000000 ";
    private static final String LEADER_EPOCH = "00000000 ";
    private static final String REPLICAS_AND_ISR = "00000001 00000000 00000001 00000000 ";
    private static final String NO_OFFLINE = "00000000 ";
    private static final String UNKNOWN_TOPIC = "0003 0001 78 00 00000000 ";
    private static final String NO_OPERATIONS = "80000000 ";

    @Test
    void requestVersions() {
        assertEquals(List.of("t", "u"), read("00000002 0001 74 0001 75", 1).topics());
        assertEquals(List.of(), read("00000000", 3).topics());
        assertNull(read("ffffffff", 1).topics());
        assertEquals(List.of("t"), read("00000001 0001 74 01", 4).topics());
        assertEquals(List.of("t"), read("00000001 0001 74 01 00 01", 8).topics());
    }

    @Test
    void responseVersions1To4() {
        String topics = "00000002 " + TOPIC_START + REPLICAS_AND_ISR + UNKNOWN_TOPIC;
        assertWritten(1, BROKERS + CONTROLLER + topics);
        assertWritten(2, BROKERS + NULL_CLUSTER + CONTROLLER + topics);
        assertWritten(3, THROTTLE + BROKERS + NULL_CLUSTER + CONTROLLER + topics);
        assertWritten(4, THROTTLE + BROKERS + NULL_CLUSTER + CONTROLLER + topics);
    }

    @Test
    void responseVersions5And6AddOfflineReplicas() {
        String expected = THROTTLE + BROKERS + NULL_CLUSTER + CONTROLLER
                + "00000002 " + TOPIC_START + REPLICAS_AND_ISR + NO_OFFLINE + UNKNOWN_TOPIC;
        assertWritten(5, expected);
        assertWritten(6, expected);
    }

    @Test
    void responseVersion7AddsLeaderEpoch() {
        assertWritten(7, THROTTLE + BROKERS + NULL_CLUSTER + CONTROLLER
                + "00000002 " + TOPIC_START + LEADER_EPOCH + REPLICAS_AND_ISR + NO_OFFLINE + UNKNOWN_TOPIC);
    }

    @Test
    void responseVersion8AddsAuthorizedOperations() {
        assertWritten(8, THROTTLE + BROKERS + NULL_CLUSTER + CONTROLLER
                + "00000002 " + TOPIC_START + LEADER_EPOCH + REPLICAS_AND_ISR + NO_OFFLINE + NO_OPERATIONS
                + UNKNOWN_TOPIC + NO_OPERATIONS + NO_OPERATIONS);
    }

    private static MetadataRequest read(String hex, int version) {
        ByteReader in = Hex.reader(hex);
        MetadataRequest request = MetadataRequest.read(in, (short) version);
        in.expectEnd();
        return request;
    }

    private static void assertWritten(int version, String hex) {
        assertEquals(Hex.compact(hex), Hex.written(out -> RESPONSE.write(out, (short) version)));
    }
}
