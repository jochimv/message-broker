package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;

import broker.log.Retention;
import broker.protocol.AlterConfigsRequest;
import broker.protocol.AlterConfigsRequest.Change;
import broker.protocol.AlterConfigsResponse;
import broker.protocol.ByteReader;
import broker.protocol.ByteWriter;
import broker.protocol.ConfigResource;
import broker.protocol.DescribeConfigsRequest;
import broker.protocol.DescribeConfigsRequest.Query;
import broker.protocol.DescribeConfigsResponse;
import broker.protocol.DescribeConfigsResponse.Entry;
import broker.protocol.ErrorCode;
import broker.protocol.Hex;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ConfigsTest {
    private static final ConfigResource TOPIC = new ConfigResource(ConfigResource.TOPIC, "t");
    private static final ConfigResource MISSING = new ConfigResource(ConfigResource.TOPIC, "x");
    private static final ConfigResource BROKER = new ConfigResource((byte) 4, "0");

    @TempDir
    Path dir;

    private ConfigsHandler handler;

    @BeforeEach
    void createTopic() throws IOException {
        TopicRegistry topics = TopicRegistry.open(dir);
        topics.create(new Topic("t", 1));
        handler = new ConfigsHandler(topics, new Retention(5000, Retention.UNLIMITED));
    }

    @Test
    void changesAreVisibleAndCanBeUndone() {
        assertEquals(List.of(new Entry("retention.ms", "5000", false), new Entry("retention.bytes", "-1", false),
                        new Entry("cleanup.policy", "delete", false)),
                describe(TOPIC, null).entries());
        assertEquals(ErrorCode.NONE, alter(TOPIC, false, set("retention.ms", "-1"), set("retention.bytes", "9"),
                set("cleanup.policy", "compact")));
        assertEquals(List.of(new Entry("retention.ms", "-1", true), new Entry("retention.bytes", "9", true),
                        new Entry("cleanup.policy", "compact", true)),
                describe(TOPIC, null).entries());
        assertEquals(ErrorCode.NONE,
                alter(TOPIC, false, new AlterConfigsRequest.Entry("retention.ms", AlterConfigsRequest.DELETE, null)));
        assertEquals(List.of(new Entry("retention.ms", "5000", false)),
                describe(TOPIC, List.of("retention.ms", "unknown")).entries());
    }

    @Test
    void veryLongNamesStillGetAnAnswer() {
        String name = "x".repeat(Short.MAX_VALUE);
        for (byte operation : new byte[] {AlterConfigsRequest.SET, 2}) {
            AlterConfigsResponse response = handler.alter(new AlterConfigsRequest(
                    List.of(new Change(TOPIC, List.of(new AlterConfigsRequest.Entry(name, operation, "1")))), false));
            assertEquals(ErrorCode.INVALID_CONFIG, response.results().get(0).error());
            response.write(new ByteWriter());
        }
    }

    @Test
    void invalidChangesHaveNoEffect() {
        assertEquals(ErrorCode.NONE, alter(TOPIC, true, set("retention.ms", "1")));
        assertEquals(ErrorCode.INVALID_CONFIG, alter(TOPIC, true, set("retention.ms", "x")));
        assertEquals(ErrorCode.INVALID_CONFIG, alter(TOPIC, false, set("retention.ms", "1"), set("other", "1")));
        assertEquals(ErrorCode.INVALID_CONFIG,
                alter(TOPIC, false, new AlterConfigsRequest.Entry("retention.ms", (byte) 2, "1")));
        assertEquals("5000", describe(TOPIC, null).entries().get(0).value());

        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, alter(MISSING, false, set("retention.ms", "1")));
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, describe(MISSING, null).error());
        assertEquals(ErrorCode.INVALID_REQUEST, alter(BROKER, false, set("retention.ms", "1")));
        assertEquals(ErrorCode.INVALID_REQUEST, describe(BROKER, null).error());
    }

    @Test
    void describeBytesMatchTheDocumentation() {
        for (short version = 1; version <= 3; version++) {
            short v = version;
            ByteReader in = Hex.reader("00000002 02 0001 74 ffffffff 02 0001 78 00000001 0001 61 01"
                    + (v >= 3 ? "00" : ""));
            assertEquals(new DescribeConfigsRequest(List.of(new Query(TOPIC, null), new Query(MISSING, List.of("a")))),
                    DescribeConfigsRequest.read(in, v));
            in.expectEnd();
            DescribeConfigsResponse response = new DescribeConfigsResponse(List.of(new DescribeConfigsResponse.Result(
                    TOPIC, ErrorCode.NONE, null, List.of(new Entry("a", "1", true), new Entry("b", "2", false)))));
            String end = v >= 3 ? "05 ffff " : "";
            assertEquals(Hex.compact("00000000 00000001 0000 ffff 02 0001 74 00000002 "
                            + "0001 61 0001 31 00 01 00 00000000 " + end + "0001 62 0001 32 00 04 00 00000000 " + end),
                    Hex.written(out -> response.write(out, v)));
        }
    }

    @Test
    void alterBytesMatchTheDocumentation() {
        ByteReader in = Hex.reader("00000001 02 0001 74 00000002 0001 61 00 0001 31 0001 62 01 ffff 01");
        assertEquals(new AlterConfigsRequest(List.of(new Change(TOPIC, List.of(set("a", "1"),
                        new AlterConfigsRequest.Entry("b", AlterConfigsRequest.DELETE, null)))), true),
                AlterConfigsRequest.read(in));
        in.expectEnd();
        assertEquals(Hex.compact("00000000 00000001 0028 0002 6e6f 02 0001 74"), Hex.written(new AlterConfigsResponse(
                List.of(new AlterConfigsResponse.Result(TOPIC, ErrorCode.INVALID_CONFIG, "no")))::write));
    }

    private static AlterConfigsRequest.Entry set(String name, String value) {
        return new AlterConfigsRequest.Entry(name, AlterConfigsRequest.SET, value);
    }

    private DescribeConfigsResponse.Result describe(ConfigResource resource, List<String> names) {
        return handler.describe(new DescribeConfigsRequest(List.of(new Query(resource, names)))).results().get(0);
    }

    private ErrorCode alter(ConfigResource resource, boolean validateOnly, AlterConfigsRequest.Entry... entries) {
        return handler.alter(new AlterConfigsRequest(List.of(new Change(resource, List.of(entries))), validateOnly))
                .results().get(0).error();
    }
}
