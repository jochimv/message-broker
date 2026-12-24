package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import broker.protocol.CreateTopicsRequest;
import broker.protocol.CreateTopicsRequest.Assignment;
import broker.protocol.CreateTopicsRequest.Config;
import broker.protocol.CreateTopicsRequest.NewTopic;
import broker.protocol.CreateTopicsResponse.TopicResult;
import broker.protocol.ErrorCode;
import broker.topic.TopicRegistry;
import broker.topic.TopicSettings;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CreateTopicsHandlerTest {
    @TempDir
    Path dir;

    private TopicRegistry topics;
    private CreateTopicsHandler handler;

    @BeforeEach
    void createHandler() throws IOException {
        topics = TopicRegistry.open(dir);
        handler = new CreateTopicsHandler(new BrokerIdentity(0, "localhost", 9092), topics);
    }

    @Test
    void createsATopic() {
        assertEquals(new TopicResult("a", ErrorCode.NONE, null), create(topic("a", 3, 1)));
        assertEquals(3, topics.find("a").partitionCount());
    }

    @Test
    void minusOneMeansTheDefault() {
        assertEquals(ErrorCode.NONE, create(topic("a", -1, -1)).error());
        assertEquals(1, topics.find("a").partitionCount());
    }

    @Test
    void creatingATopicTwiceFailsAndKeepsTheFirst() {
        create(topic("a", 3, 1));
        assertEquals(ErrorCode.TOPIC_ALREADY_EXISTS, create(topic("a", 5, 1)).error());
        assertEquals(3, topics.find("a").partitionCount());
    }

    @Test
    void settingsAreStored() throws IOException {
        assertEquals(ErrorCode.NONE, create(new NewTopic("a", 1, (short) 1, List.of(),
                List.of(new Config("retention.ms", "1000"), new Config("retention.bytes", null)))).error());
        assertEquals(TopicSettings.DEFAULT.with("retention.ms", "1000"), TopicRegistry.open(dir).find("a").settings());
    }

    @Test
    void refusesInvalidTopics() {
        assertRefused(ErrorCode.INVALID_TOPIC, topic("../a", 1, 1));
        assertRefused(ErrorCode.INVALID_TOPIC, topic("", 1, 1));
        assertRefused(ErrorCode.INVALID_PARTITIONS, topic("a", 0, 1));
        assertRefused(ErrorCode.INVALID_PARTITIONS, topic("a", -2, 1));
        assertRefused(ErrorCode.INVALID_PARTITIONS, topic("a", Integer.MAX_VALUE, 1));
        assertRefused(ErrorCode.INVALID_REPLICATION_FACTOR, topic("a", 1, 0));
        assertRefused(ErrorCode.INVALID_REPLICATION_FACTOR, topic("a", 1, 2));
        for (Config config : List.of(new Config("cleanup.policy", "compact,delete"), new Config("retention.ms", "x"),
                new Config("retention.ms", "-2"))) {
            assertRefused(ErrorCode.INVALID_CONFIG, new NewTopic("a", 1, (short) 1, List.of(), List.of(config)));
        }
    }

    @Test
    void acceptsAnAssignmentToThisBroker() {
        NewTopic topic = assigned(-1, new Assignment(1, List.of(0)), new Assignment(0, List.of(0)));
        assertEquals(ErrorCode.NONE, create(topic).error());
        assertEquals(2, topics.find("a").partitionCount());
    }

    @Test
    void refusesInvalidAssignments() {
        ErrorCode expected = ErrorCode.INVALID_REPLICA_ASSIGNMENT;
        assertRefused(expected, assigned(-1, new Assignment(0, List.of(1))));    // unknown broker
        assertRefused(expected, assigned(-1, new Assignment(0, List.of(0, 1)))); // two replicas
        assertRefused(expected, assigned(-1, new Assignment(0, List.of())));     // no replica
        assertRefused(expected, assigned(-1, new Assignment(1, List.of(0))));    // starts at 1
        assertRefused(expected, assigned(-1, new Assignment(0, List.of(0)), new Assignment(0, List.of(0))));
        assertRefused(expected, assigned(2, new Assignment(0, List.of(0))));     // counts disagree
    }

    @Test
    void validateOnlyChecksButCreatesNothing() {
        assertEquals(ErrorCode.NONE, handle(true, topic("a", 1, 1)).get(0).error());
        assertEquals(ErrorCode.INVALID_PARTITIONS, handle(true, topic("a", 0, 1)).get(0).error());
        assertNull(topics.find("a"));
    }

    @Test
    void oneBadTopicDoesNotAffectTheOthers() {
        List<ErrorCode> errors = handle(false, topic("a", 1, 1), topic("b", 0, 1), topic("a", 1, 1), topic("c", 1, 1))
                .stream().map(TopicResult::error).toList();
        assertEquals(List.of(ErrorCode.NONE, ErrorCode.INVALID_PARTITIONS, ErrorCode.TOPIC_ALREADY_EXISTS,
                ErrorCode.NONE), errors);
        assertNotNull(topics.find("c"));
    }

    @Test
    void reportsATopicThatCannotBeSaved() throws IOException {
        Files.createDirectory(dir.resolve("topics.meta.tmp")); // makes writing the temporary file fail
        assertRefused(ErrorCode.STORAGE_ERROR, topic("a", 1, 1));
    }

    private void assertRefused(ErrorCode expected, NewTopic topic) {
        TopicResult result = create(topic);
        assertEquals(expected, result.error());
        assertNotNull(result.message());
        assertNull(topics.find(topic.name()));
    }

    private TopicResult create(NewTopic topic) {
        return handle(false, topic).get(0);
    }

    private List<TopicResult> handle(boolean validateOnly, NewTopic... requested) {
        return handler.handle(new CreateTopicsRequest(List.of(requested), validateOnly)).topics();
    }

    private static NewTopic topic(String name, int partitions, int replicationFactor) {
        return new NewTopic(name, partitions, (short) replicationFactor, List.of(), List.of());
    }

    private static NewTopic assigned(int partitions, Assignment... assignments) {
        return new NewTopic("a", partitions, (short) -1, List.of(assignments), List.of());
    }
}
