package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;

import broker.log.DiskSpace;
import broker.log.LogSettings;
import broker.log.TestBatches;
import broker.protocol.ErrorCode;
import broker.protocol.ProduceRequest;
import broker.protocol.ProduceRequest.PartitionData;
import broker.protocol.ProduceRequest.TopicData;
import broker.protocol.ProduceResponse.PartitionResult;
import broker.protocol.ProduceResponse.TopicResult;
import broker.topic.PartitionLogs;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class ProduceHandlerTest {
    @TempDir
    Path dir;

    private PartitionLogs logs;
    private ProduceHandler handler;

    @BeforeEach
    void open() throws IOException {
        TopicRegistry topics = TopicRegistry.open(dir);
        topics.create(new Topic("t", 3));
        Files.createDirectory(dir.resolve("t-2"));
        Files.write(dir.resolve("t-2").resolve("00000000000000000000.log"), new byte[100]); // damaged
        Files.createFile(dir.resolve("t-2").resolve("00000000000000000005.log")); // so the first is not the last
        logs = PartitionLogs.open(dir, topics, LogSettings.flushAlways(1_000_000));
        handler = new ProduceHandler(logs, new AppendSignal(), null, DiskSpace.UNLIMITED);
    }

    @AfterEach
    void close() throws IOException {
        logs.close();
    }

    @Test
    void returnsTheOffsetOfTheFirstMessage() throws IOException {
        assertEquals(new PartitionResult(0, ErrorCode.NONE, 0, 0, null), produce(1, "t", 0, batch(3)));
        assertEquals(new PartitionResult(0, ErrorCode.NONE, 3, 0, null), produce(-1, "t", 0, batch(1)));
        assertEquals(4, logs.find("t", 0).endOffset());
    }

    @Test
    void refusesWhatItCannotStore() throws IOException {
        byte[] damaged = batch(1);
        damaged[30] ^= 1;
        assertEquals(ErrorCode.CORRUPT_MESSAGE, produce(1, "t", 0, damaged).error());
        assertEquals(ErrorCode.CORRUPT_MESSAGE, produce(1, "t", 0, null).error());
        assertEquals(ErrorCode.INVALID_REQUIRED_ACKS, produce(2, "t", 0, batch(1)).error());
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, produce(1, "t", 3, batch(1)).error());
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, produce(1, "missing", 0, batch(1)).error());
        assertEquals(ErrorCode.STORAGE_ERROR, produce(1, "t", 2, batch(1)).error());
        assertEquals(0, logs.find("t", 0).endOffset());
    }

    @Test
    void refusesMessagesBeforeTheDiskIsFull() throws IOException {
        DiskSpace full = DiskSpace.watch(dir, Long.MAX_VALUE, () -> true);
        handler = new ProduceHandler(logs, new AppendSignal(), null, full);
        assertEquals(ErrorCode.STORAGE_ERROR, produce(1, "t", 0, batch(1)).error());
        assertEquals(0, logs.find("t", 0).endOffset());
        handler = new ProduceHandler(logs, new AppendSignal(), null, DiskSpace.UNLIMITED); // now there is space
        assertEquals(ErrorCode.NONE, produce(1, "t", 0, batch(1)).error());
    }

    @Test
    void partitionsSucceedOrFailOnTheirOwn() throws IOException {
        List<PartitionResult> results = handler.handle(new ProduceRequest((short) 1, List.of(new TopicData("t",
                List.of(new PartitionData(9, batch(1)), new PartitionData(1, batch(2)))))))
                .topics().get(0).partitions();
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, results.get(0).error());
        assertEquals(ErrorCode.NONE, results.get(1).error());
        assertEquals(2, logs.find("t", 1).endOffset());
    }

    @Test
    void manyPartitionsInOneRequestGetTheirOwnMessages() throws IOException {
        TopicRegistry topics = TopicRegistry.open(dir.resolve("many"));
        topics.create(new Topic("a", 60));
        topics.create(new Topic("b", 60));
        try (PartitionLogs many = PartitionLogs.open(dir.resolve("many"), topics, LogSettings.flushAlways(1_000_000))) {
            ProduceHandler all = new ProduceHandler(many, new AppendSignal(), null, DiskSpace.UNLIMITED);
            List<TopicData> data = List.of(new TopicData("b", increasingBatches()),
                    new TopicData("missing", increasingBatches()), new TopicData("a", increasingBatches()));
            for (int round = 0; round < 3; round++) {
                List<TopicResult> results = all.handle(new ProduceRequest((short) 1, data)).topics();
                assertEquals(List.of("b", "missing", "a"), results.stream().map(TopicResult::name).toList());
                for (TopicResult topic : results) {
                    assertEquals(60, topic.partitions().size());
                    for (int i = 0; i < 60; i++) {
                        PartitionResult expected = topic.name().equals("missing")
                                ? new PartitionResult(i, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, -1, -1,
                                        "There is no such partition")
                                : new PartitionResult(i, ErrorCode.NONE, round * (i + 1L), 0, null);
                        assertEquals(expected, topic.partitions().get(i));
                    }
                }
            }
            assertEquals(3 * 60, many.find("a", 59).endOffset());
        }
    }

    @Test
    void messagesForTheSamePartitionKeepTheirOrder() throws IOException {
        List<PartitionData> data = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            data.add(new PartitionData(i % 2, batch(i + 1)));
        }
        List<PartitionResult> results = handler.handle(new ProduceRequest((short) 1, List.of(new TopicData("t", data))))
                .topics().get(0).partitions();
        long[] next = new long[2];
        for (int i = 0; i < 40; i++) {
            assertEquals(next[i % 2], results.get(i).baseOffset());
            next[i % 2] += i + 1;
        }
    }

    /** Partition 0 gets one message, partition 1 gets two, and so on. */
    private static List<PartitionData> increasingBatches() {
        return IntStream.range(0, 60).mapToObj(i -> new PartitionData(i, batch(i + 1))).toList();
    }

    private PartitionResult produce(int acks, String topic, int partition, byte[] records) {
        return handler.handle(new ProduceRequest((short) acks,
                        List.of(new TopicData(topic, List.of(new PartitionData(partition, records))))))
                .topics().get(0).partitions().get(0);
    }

    private static byte[] batch(int records) {
        return TestBatches.batch(records, new byte[] {1, 2, 3});
    }
}
