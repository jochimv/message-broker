package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.group.CommittedOffset;
import broker.group.OffsetStore;
import broker.group.TopicPartition;
import broker.log.LogSettings;
import broker.log.TestBatches;
import broker.protocol.ByteReader;
import broker.protocol.DeleteTopicsRequest;
import broker.protocol.DeleteTopicsResponse;
import broker.protocol.DeleteTopicsResponse.TopicResult;
import broker.protocol.ErrorCode;
import broker.protocol.Hex;
import broker.topic.PartitionLogs;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DeleteTopicsTest {
    private static final LogSettings SETTINGS = LogSettings.flushAlways(1_000_000);

    @TempDir
    Path dir;

    @Test
    void newTopicWithTheSameNameStartsEmpty() throws Exception {
        TopicRegistry topics = TopicRegistry.open(dir);
        try (PartitionLogs logs = PartitionLogs.open(dir, topics, SETTINGS); OffsetStore offsets = OffsetStore.open(dir)) {
            fill(topics, logs, offsets);
            DeleteTopicsHandler handler = new DeleteTopicsHandler(topics, logs, offsets, new AppendSignal());
            assertEquals(List.of(new TopicResult("t", ErrorCode.NONE),
                            new TopicResult("t", ErrorCode.UNKNOWN_TOPIC_OR_PARTITION),
                            new TopicResult("missing", ErrorCode.UNKNOWN_TOPIC_OR_PARTITION)),
                    handler.handle(new DeleteTopicsRequest(List.of("t", "t", "missing"))).topics());
            assertEmptyAfterCreating(topics, logs, offsets);
        }
    }

    @Test
    void interruptedDeletionIsFinishedLater() throws Exception {
        TopicRegistry topics = TopicRegistry.open(dir);
        Path obstacle = dir.resolve("t-1").resolve("obstacle");
        try (PartitionLogs logs = PartitionLogs.open(dir, topics, SETTINGS); OffsetStore offsets = OffsetStore.open(dir)) {
            fill(topics, logs, offsets);
            Files.createFile(obstacle);
            DeleteTopicsHandler handler = new DeleteTopicsHandler(topics, logs, offsets, new AppendSignal());
            assertEquals(ErrorCode.STORAGE_ERROR,
                    handler.handle(new DeleteTopicsRequest(List.of("t"))).topics().get(0).error());
            assertFalse(topics.create(new Topic("t", 2)));
        }
        Files.delete(obstacle);

        TopicRegistry reopened = TopicRegistry.open(dir);
        try (PartitionLogs logs = PartitionLogs.open(dir, reopened, SETTINGS); OffsetStore offsets = OffsetStore.open(dir)) {
            new DeleteTopicsHandler(reopened, logs, offsets, new AppendSignal()).finishInterrupted();
            assertEmptyAfterCreating(reopened, logs, offsets);
        }
    }

    @Test
    void bytesMatchTheDocumentation() {
        ByteReader in = Hex.reader("00000002 0001 61 0001 62 00007530");
        assertEquals(new DeleteTopicsRequest(List.of("a", "b")), DeleteTopicsRequest.read(in));
        in.expectEnd();
        assertEquals(Hex.compact("00000000 00000002 0001 61 0000 0001 62 0003"),
                Hex.written(new DeleteTopicsResponse(List.of(new TopicResult("a", ErrorCode.NONE),
                        new TopicResult("b", ErrorCode.UNKNOWN_TOPIC_OR_PARTITION)))::write));
    }

    private static void fill(TopicRegistry topics, PartitionLogs logs, OffsetStore offsets) throws Exception {
        topics.create(new Topic("t", 2));
        logs.find("t", 0).append(TestBatches.batch(5, new byte[0]));
        logs.find("t", 1).append(TestBatches.batch(5, new byte[0]));
        offsets.commit("g", Map.of(new TopicPartition("t", 1), new CommittedOffset(3, null)));
    }

    private static void assertEmptyAfterCreating(TopicRegistry topics, PartitionLogs logs, OffsetStore offsets)
            throws Exception {
        assertTrue(topics.create(new Topic("t", 2)));
        assertEquals(0, logs.find("t", 0).endOffset());
        assertEquals(0, logs.find("t", 1).endOffset());
        assertEquals(Map.of(), offsets.findAll("g"));
    }
}
