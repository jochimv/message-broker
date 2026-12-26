package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;

import broker.log.LogSettings;
import broker.log.TestBatches;
import broker.protocol.ErrorCode;
import broker.protocol.ListOffsetsRequest;
import broker.protocol.ListOffsetsRequest.PartitionQuery;
import broker.protocol.ListOffsetsRequest.TopicQuery;
import broker.protocol.ListOffsetsResponse.PartitionResult;
import broker.topic.PartitionLogs;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ListOffsetsHandlerTest {
    @TempDir
    Path dir;

    @Test
    void findsTheStartAndTheEnd() throws Exception {
        TopicRegistry topics = TopicRegistry.open(dir);
        topics.create(new Topic("t", 1));
        try (PartitionLogs logs = PartitionLogs.open(dir, topics, LogSettings.flushAlways(1_000_000))) {
            ListOffsetsHandler handler = new ListOffsetsHandler(logs);
            assertEquals(new PartitionResult(0, ErrorCode.NONE, -1, 0, 0), find(handler, "t", 0, -1));

            logs.find("t", 0).append(TestBatches.batch(5, new byte[0]));
            assertEquals(new PartitionResult(0, ErrorCode.NONE, -1, 5, 0), find(handler, "t", 0, -1));
            assertEquals(new PartitionResult(0, ErrorCode.NONE, -1, 0, 0), find(handler, "t", 0, -2));

            logs.find("t", 0).append(TestBatches.batch(2, new byte[0], 1000));
            assertEquals(new PartitionResult(0, ErrorCode.NONE, 1000, 5, 0), find(handler, "t", 0, 1000));
            assertEquals(new PartitionResult(0, ErrorCode.NONE, -1, -1, -1), find(handler, "t", 0, 1001));
            assertEquals(ErrorCode.INVALID_REQUEST, find(handler, "t", 0, -3).error());

            logs.find("t", 0).append(TestBatches.transactional(1, 7, 0, 0));
            assertEquals(8, find(handler, "t", 0, -1, false).offset());
            assertEquals(7, find(handler, "t", 0, -1, true).offset());
            assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, find(handler, "t", 1, -1).error());
            assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, find(handler, "missing", 0, -1).error());
        }
    }

    @Test
    void searchesAPartitionOnlyOncePerRequest() throws Exception {
        TopicRegistry topics = TopicRegistry.open(dir);
        topics.create(new Topic("t", 2));
        try (PartitionLogs logs = PartitionLogs.open(dir, topics, LogSettings.flushAlways(1_000_000))) {
            TopicQuery query = new TopicQuery("t", List.of(new PartitionQuery(0, 5), new PartitionQuery(1, 5),
                    new PartitionQuery(0, 6), new PartitionQuery(0, -1)));
            List<ErrorCode> errors = new ListOffsetsHandler(logs)
                    .handle(new ListOffsetsRequest(false, List.of(query, query))).topics().stream()
                    .flatMap(topic -> topic.partitions().stream()).map(PartitionResult::error).toList();
            ErrorCode ok = ErrorCode.NONE;
            ErrorCode refused = ErrorCode.INVALID_REQUEST;
            assertEquals(List.of(ok, ok, refused, ok, refused, refused, refused, ok), errors);
        }
    }

    private static PartitionResult find(ListOffsetsHandler handler, String topic, int partition, long timestamp) {
        return find(handler, topic, partition, timestamp, false);
    }

    private static PartitionResult find(ListOffsetsHandler handler, String topic, int partition, long timestamp,
            boolean onlyCommitted) {
        return handler.handle(new ListOffsetsRequest(onlyCommitted, List.of(new TopicQuery(topic,
                        List.of(new PartitionQuery(partition, timestamp))))))
                .topics().get(0).partitions().get(0);
    }
}
