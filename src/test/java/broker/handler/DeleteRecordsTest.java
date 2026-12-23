package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;

import broker.log.LogSettings;
import broker.log.PartitionLog;
import broker.log.TestBatches;
import broker.protocol.DeleteRecordsRequest;
import broker.protocol.DeleteRecordsRequest.PartitionOffset;
import broker.protocol.DeleteRecordsRequest.TopicOffsets;
import broker.protocol.DeleteRecordsResponse;
import broker.protocol.DeleteRecordsResponse.PartitionResult;
import broker.protocol.DeleteRecordsResponse.TopicResult;
import broker.protocol.ErrorCode;
import broker.protocol.Hex;
import broker.topic.Topic;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DeleteRecordsTest {

    @Test
    void deletesUpToTheOffset(@TempDir Path dir) throws Exception {
        try (Stores stores = Stores.open(dir, LogSettings.flushAlways(1_000_000), 60_000)) {
            stores.topics().create(new Topic("t", 1));
            PartitionLog log = stores.logs().find("t", 0);
            log.append(TestBatches.batch(5, new byte[10]));
            DeleteRecordsHandler handler = new DeleteRecordsHandler(stores.logs());
            assertEquals(new PartitionResult(0, 3, ErrorCode.NONE), delete(handler, "t", 0, 3));
            assertEquals(new PartitionResult(0, 3, ErrorCode.NONE), delete(handler, "t", 0, 1));
            assertEquals(new PartitionResult(0, -1, ErrorCode.OFFSET_OUT_OF_RANGE), delete(handler, "t", 0, 6));
            assertEquals(new PartitionResult(0, -1, ErrorCode.OFFSET_OUT_OF_RANGE), delete(handler, "t", 0, -2));
            assertEquals(new PartitionResult(1, -1, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION),
                    delete(handler, "t", 1, 0));
            assertEquals(3, log.startOffset());
            assertEquals(new PartitionResult(0, 5, ErrorCode.NONE), delete(handler, "t", 0, DeleteRecordsRequest.END));
        }
    }

    private static PartitionResult delete(DeleteRecordsHandler handler, String topic, int partition, long offset) {
        return handler.handle(new DeleteRecordsRequest(List.of(new TopicOffsets(topic,
                List.of(new PartitionOffset(partition, offset)))))).topics().get(0).partitions().get(0);
    }

    /** The bytes are written by hand from the protocol documentation. */
    @Test
    void bytesMatchTheDocumentation() {
        var in = Hex.reader("00000001 0001 74 00000001 00000002 0000000000000007 00001388");
        assertEquals(new DeleteRecordsRequest(List.of(new TopicOffsets("t", List.of(new PartitionOffset(2, 7))))),
                DeleteRecordsRequest.read(in));
        in.expectEnd();
        DeleteRecordsResponse response = new DeleteRecordsResponse(List.of(new TopicResult("t",
                List.of(new PartitionResult(2, 7, ErrorCode.OFFSET_OUT_OF_RANGE)))));
        assertEquals(Hex.compact("00000000 00000001 0001 74 00000001 00000002 0000000000000007 0001"),
                Hex.written(response::write));
    }
}
