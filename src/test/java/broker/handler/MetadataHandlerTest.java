package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;

import broker.protocol.ErrorCode;
import broker.protocol.MetadataRequest;
import broker.protocol.MetadataResponse;
import broker.protocol.MetadataResponse.Node;
import broker.protocol.MetadataResponse.Partition;
import broker.protocol.MetadataResponse.TopicEntry;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class MetadataHandlerTest {
    @TempDir
    Path dir;

    private MetadataHandler handler;

    @BeforeEach
    void createTopics() throws IOException {
        TopicRegistry topics = TopicRegistry.open(dir);
        topics.create(new Topic("b", 1));
        topics.create(new Topic("a", 2));
        handler = new MetadataHandler(new BrokerIdentity(0, "example.org", 1234), topics);
    }

    @Test
    void thisServerIsTheOnlyBrokerAndLeadsEveryPartition() {
        MetadataResponse response = handler.handle(new MetadataRequest(List.of("a")));
        assertEquals(List.of(new Node(0, "example.org", 1234)), response.brokers());
        assertEquals(0, response.controllerId());
        assertEquals(List.of(new TopicEntry(ErrorCode.NONE, "a", List.of(
                new Partition(0, 0, 0, List.of(0), List.of(0)),
                new Partition(1, 0, 0, List.of(0), List.of(0))))), response.topics());
    }

    @Test
    void nullMeansAllTopicsAndEmptyMeansNone() {
        assertEquals(List.of("a", "b"), names(new MetadataRequest(null)));
        assertEquals(List.of(), names(new MetadataRequest(List.of())));
    }

    @Test
    void unknownTopicsGetAnErrorAndAreNotCreated() {
        MetadataResponse response = handler.handle(new MetadataRequest(List.of("missing", "b")));
        assertEquals(new TopicEntry(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, "missing", List.of()),
                response.topics().get(0));
        assertEquals(ErrorCode.NONE, response.topics().get(1).error());
        assertEquals(List.of("a", "b"), names(new MetadataRequest(null)));
    }

    @Test
    void repeatedNamesAreAnsweredOnce() {
        assertEquals(List.of("a", "b"), names(new MetadataRequest(List.of("a", "b", "a", "a"))));
    }

    private List<String> names(MetadataRequest request) {
        return handler.handle(request).topics().stream().map(TopicEntry::name).toList();
    }
}
