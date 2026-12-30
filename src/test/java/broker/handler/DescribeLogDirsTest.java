package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.log.LogSettings;
import broker.log.TestBatches;
import broker.protocol.DescribeLogDirsRequest;
import broker.protocol.DescribeLogDirsResponse;
import broker.protocol.DescribeLogDirsResponse.Directory;
import broker.protocol.DescribeLogDirsResponse.PartitionSize;
import broker.protocol.DescribeLogDirsResponse.TopicSizes;
import broker.protocol.ErrorCode;
import broker.protocol.Hex;
import broker.topic.Topic;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class DescribeLogDirsTest {

    @Test
    void tellsTheSizeOfPartitions(@TempDir Path dir) throws Exception {
        try (Stores stores = Stores.open(dir, LogSettings.flushAlways(1_000_000), 60_000)) {
            stores.topics().create(new Topic("a", 2));
            stores.topics().create(new Topic("b", 1));
            byte[] batch = TestBatches.batch(5, new byte[10]);
            stores.logs().find("a", 1).append(batch);
            DescribeLogDirsHandler handler = new DescribeLogDirsHandler(stores.topics(), stores.logs());

            TopicSizes a = new TopicSizes("a", List.of(new PartitionSize(0, 0), new PartitionSize(1, batch.length)));
            TopicSizes b = new TopicSizes("b", List.of(new PartitionSize(0, 0)));
            Directory all = handler.handle(new DescribeLogDirsRequest(null)).directory();
            assertEquals(Set.of(a, b), Set.copyOf(all.topics()));
            assertEquals(dir.toAbsolutePath().normalize().toString(), all.path());
            assertTrue(all.freeBytes() > 0 && all.totalBytes() >= all.freeBytes());

            Directory some = handler.handle(new DescribeLogDirsRequest(
                    Map.of("a", Set.of(1, 2, -1), "missing", Set.of(0)))).directory();
            assertEquals(List.of(new TopicSizes("a", List.of(new PartitionSize(1, batch.length)))), some.topics());
        }
    }

    /** The bytes are written by hand from the protocol documentation. */
    @Test
    void bytesMatchTheDocumentation() {
        var in = Hex.reader("02 02 74 02 00000003 00 00");
        assertEquals(new DescribeLogDirsRequest(Map.of("t", Set.of(3))), DescribeLogDirsRequest.read(in));
        in.expectEnd();
        var all = Hex.reader("00 00");
        assertNull(DescribeLogDirsRequest.read(all).topics());
        all.expectEnd();

        DescribeLogDirsResponse response = new DescribeLogDirsResponse(ErrorCode.NONE, new Directory("/d",
                List.of(new TopicSizes("t", List.of(new PartitionSize(3, 7)))), 9, 8));
        String directory = "02 0000 03 2f64 02 02 74 02 00000003 0000000000000007 0000000000000000 00 00 00";
        assertEquals(Hex.compact("00000000 " + directory + " 00 00"), written(response, 2));
        assertEquals(Hex.compact("00000000 0000 " + directory + " 00 00"), written(response, 3));
        assertEquals(Hex.compact("00000000 0000 " + directory + " 0000000000000009 0000000000000008 00 00"),
                written(response, 4));
        assertEquals(Hex.compact("00000000 001f 01 00"),
                written(DescribeLogDirsResponse.failed(ErrorCode.CLUSTER_AUTHORIZATION_FAILED), 3));
    }

    private static String written(DescribeLogDirsResponse response, int version) {
        return Hex.written(out -> response.write(out, (short) version));
    }
}
