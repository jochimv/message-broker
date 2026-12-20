package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;

import broker.protocol.ByteReader;
import broker.protocol.CreatePartitionsRequest;
import broker.protocol.CreatePartitionsRequest.TopicPartitions;
import broker.protocol.CreatePartitionsResponse;
import broker.protocol.CreatePartitionsResponse.TopicResult;
import broker.protocol.ErrorCode;
import broker.protocol.Hex;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class CreatePartitionsTest {
    @TempDir
    Path dir;

    private TopicRegistry topics;
    private CreatePartitionsHandler handler;

    @BeforeEach
    void createTopic() throws IOException {
        topics = TopicRegistry.open(dir);
        topics.create(new Topic("t", 2));
        handler = new CreatePartitionsHandler(new BrokerIdentity(0, "h", 9092), topics);
    }

    @Test
    void partitionsCanOnlyBeAdded() throws IOException {
        assertEquals(ErrorCode.NONE, handle(new TopicPartitions("t", 4, null), true));
        assertEquals(2, topics.find("t").partitionCount());
        assertEquals(ErrorCode.NONE, handle(new TopicPartitions("t", 4, null), false));
        assertEquals(4, TopicRegistry.open(dir).find("t").partitionCount());

        assertEquals(ErrorCode.INVALID_PARTITIONS, handle(new TopicPartitions("t", 4, null), false));
        assertEquals(ErrorCode.INVALID_PARTITIONS, handle(new TopicPartitions("t", 3, null), false));
        assertEquals(ErrorCode.INVALID_PARTITIONS, handle(new TopicPartitions("t", 10_001, null), false));
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, handle(new TopicPartitions("x", 4, null), false));
        assertEquals(4, topics.find("t").partitionCount());
    }

    @Test
    void newPartitionsMustBeOnThisBroker() {
        assertEquals(ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                handle(new TopicPartitions("t", 4, List.of(List.of(0))), false));
        assertEquals(ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                handle(new TopicPartitions("t", 4, List.of(List.of(0), List.of(1))), false));
        assertEquals(ErrorCode.NONE, handle(new TopicPartitions("t", 4, List.of(List.of(0), List.of(0))), false));
    }

    @Test
    void changeThatCannotBeSavedHasNoEffect() throws IOException {
        Files.createDirectory(dir.resolve("topics.meta.tmp")); // makes writing the temporary file fail
        assertEquals(ErrorCode.STORAGE_ERROR, handle(new TopicPartitions("t", 4, null), false));
        assertEquals(2, topics.find("t").partitionCount());
    }

    @Test
    void bytesMatchTheDocumentation() {
        ByteReader in = Hex.reader("00000002 0001 61 00000003 ffffffff"
                + "0001 62 00000004 00000001 00000002 00000000 00000001 00007530 01");
        assertEquals(new CreatePartitionsRequest(List.of(new TopicPartitions("a", 3, null),
                new TopicPartitions("b", 4, List.of(List.of(0, 1)))), true), CreatePartitionsRequest.read(in));
        in.expectEnd();
        assertEquals(Hex.compact("00000000 00000002 0001 61 0000 ffff 0001 62 0025 0002 6e6f"),
                Hex.written(new CreatePartitionsResponse(List.of(new TopicResult("a", ErrorCode.NONE, null),
                        new TopicResult("b", ErrorCode.INVALID_PARTITIONS, "no")))::write));
    }

    private ErrorCode handle(TopicPartitions requested, boolean validateOnly) {
        return handler.handle(new CreatePartitionsRequest(List.of(requested), validateOnly)).topics().get(0).error();
    }
}
