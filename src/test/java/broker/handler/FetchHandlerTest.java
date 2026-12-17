package broker.handler;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.log.LogSettings;
import broker.log.TestBatches;
import broker.protocol.ErrorCode;
import broker.protocol.FetchRequest;
import broker.protocol.FetchRequest.PartitionFetch;
import broker.protocol.FetchRequest.TopicFetch;
import broker.protocol.FetchResponse;
import broker.protocol.FetchResponse.PartitionResult;
import broker.protocol.ProduceRequest;
import broker.protocol.ProduceRequest.PartitionData;
import broker.protocol.ProduceRequest.TopicData;
import broker.topic.PartitionLogs;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

@Timeout(60)
class FetchHandlerTest {
    private static final int BATCH_BYTES = 100;
    private static final int NO_LIMIT = Integer.MAX_VALUE;

    @TempDir
    Path dir;

    private PartitionLogs logs;
    private ProduceHandler producer;
    private FetchHandler handler;

    @BeforeEach
    void open() throws IOException {
        TopicRegistry topics = TopicRegistry.open(dir);
        topics.create(new Topic("t", 3));
        logs = PartitionLogs.open(dir, topics, LogSettings.flushAlways(1_000_000));
        AppendSignal signal = new AppendSignal();
        producer = new ProduceHandler(logs, signal);
        handler = new FetchHandler(logs, signal);
    }

    @AfterEach
    void close() throws IOException {
        logs.close();
    }

    @Test
    void returnsStoredMessages() {
        produce(0);
        produce(0);
        PartitionResult result = fetch(0, 1, NO_LIMIT, from(0, 0)).get(0);
        assertEquals(ErrorCode.NONE, result.error());
        assertEquals(2, result.endOffset());
        assertEquals(0, result.startOffset());
        assertArrayEquals(TestBatches.join(TestBatches.stored(batch(), 0), TestBatches.stored(batch(), 1)),
                result.records());
    }

    @Test
    void reportsErrorsWithoutWaiting() {
        long start = System.nanoTime();
        assertEquals(ErrorCode.OFFSET_OUT_OF_RANGE, fetch(30_000, 1, NO_LIMIT, from(0, 1)).get(0).error());
        assertEquals(ErrorCode.OFFSET_OUT_OF_RANGE, fetch(30_000, 1, NO_LIMIT, from(0, -1)).get(0).error());
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, fetch(30_000, 1, NO_LIMIT, from(7, 0)).get(0).error());
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(20));
    }

    @Test
    void fetchSessionsAreRefused() {
        FetchResponse response = handler.handle(new FetchRequest(0, 1, NO_LIMIT, 5, List.of()));
        assertEquals(ErrorCode.FETCH_SESSION_ID_NOT_FOUND, response.error());
    }

    @Test
    void sizeLimitIsSharedButTheFirstBatchAlwaysFits() {
        for (int partition = 0; partition < 3; partition++) {
            produce(partition);
            produce(partition);
        }
        assertSizes(List.of(200, 200, 200), fetch(0, 1, NO_LIMIT, from(0, 0), from(1, 0), from(2, 0)));
        assertSizes(List.of(200, 100, 0), fetch(0, 1, 350, from(0, 0), from(1, 0), from(2, 0)));
        assertSizes(List.of(100, 0, 0), fetch(0, 1, 1, from(0, 0), from(1, 0), from(2, 0)));
        // An empty partition does not use up the exception for the first batch.
        assertSizes(List.of(0, 100, 0), fetch(0, 1, 1, from(0, 2), from(1, 0), from(2, 0)));
        assertSizes(List.of(100, 100), fetch(0, 1, NO_LIMIT,
                new PartitionFetch(0, 0, 150), new PartitionFetch(1, 0, 150)));
        assertSizes(List.of(100), fetch(0, 1, -5, new PartitionFetch(0, 0, -5)));
    }

    @Test
    void waitsUntilTheTimeIsUp() {
        long start = System.nanoTime();
        assertSizes(List.of(0), fetch(300, 1, NO_LIMIT, from(0, 0)));
        assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(300));
    }

    @Test
    void newMessagesEndTheWait() throws Exception {
        CompletableFuture<List<PartitionResult>> waiting =
                CompletableFuture.supplyAsync(() -> fetch(50_000, 2 * BATCH_BYTES, NO_LIMIT, from(0, 0), from(1, 0)));
        Thread.sleep(100);
        produce(2); // another partition
        produce(0); // not enough yet
        Thread.sleep(100);
        assertTrue(!waiting.isDone());
        produce(1);
        assertSizes(List.of(100, 100), waiting.get(20, TimeUnit.SECONDS));
    }

    private void produce(int partition) {
        producer.handle(new ProduceRequest((short) 1, List.of(new TopicData("t",
                List.of(new PartitionData(partition, batch()))))));
    }

    private static byte[] batch() {
        return TestBatches.batch(1, new byte[BATCH_BYTES - 61]);
    }

    private static PartitionFetch from(int partition, long offset) {
        return new PartitionFetch(partition, offset, NO_LIMIT);
    }

    private List<PartitionResult> fetch(int waitMillis, int minBytes, int maxBytes, PartitionFetch... partitions) {
        return handler.handle(new FetchRequest(waitMillis, minBytes, maxBytes, 0,
                List.of(new TopicFetch("t", List.of(partitions))))).topics().get(0).partitions();
    }

    private static void assertSizes(List<Integer> expected, List<PartitionResult> results) {
        assertEquals(expected, results.stream().map(result -> result.records().length).toList());
    }
}
