package broker.handler;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.log.DiskSpace;
import broker.log.LogSettings;
import broker.log.PartitionLog;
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
    private final ResponseMemory enough = new ResponseMemory(Long.MAX_VALUE);

    @BeforeEach
    void open() throws IOException {
        TopicRegistry topics = TopicRegistry.open(dir);
        topics.create(new Topic("t", 3));
        logs = PartitionLogs.open(dir, topics, LogSettings.flushAlways(1_000_000));
        AppendSignal signal = new AppendSignal();
        producer = new ProduceHandler(logs, signal, null, DiskSpace.UNLIMITED);
        handler = new FetchHandler(logs, signal);
    }

    @AfterEach
    void close() throws IOException {
        logs.close();
    }

    @Test
    void waitsOnlyShortlyIfTheRequestNeedsTooMuchMemory() {
        FetchRequest request = new FetchRequest(20_000, 1, NO_LIMIT, false, 0,
                List.of(new TopicFetch("t", List.of(from(0, 0)))));
        long start = System.nanoTime();
        FetchResponse response = handler.handle(request, enough.newShare(), () -> false);
        assertEquals(0, response.topics().get(0).partitions().get(0).records().length);
        long millis = (System.nanoTime() - start) / 1_000_000;
        assertTrue(millis >= 100 && millis < 10_000, millis + " ms");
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
        FetchResponse response = handler.handle(new FetchRequest(0, 1, NO_LIMIT, false, 5, List.of()), enough.newShare(), () -> true);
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
        return handler.handle(new FetchRequest(waitMillis, minBytes, maxBytes, false, 0,
                List.of(new TopicFetch("t", List.of(partitions)))), enough.newShare(), () -> true)
                .topics().get(0).partitions();
    }

    @Test
    void returnsLessWhenMemoryIsShort() {
        for (int partition = 0; partition < 3; partition++) {
            produce(partition);
            produce(partition);
        }
        List<Integer> everything = List.of(200, 200, 200);
        ResponseMemory memory = new ResponseMemory(1000);
        ResponseMemory.Share others = memory.newShare();
        others.take(650);
        ResponseMemory.Share share = memory.newShare();
        long start = System.nanoTime();
        assertSizes(List.of(200, 100, 0), fetchAll(share)); // and does not wait for memory
        assertSizes(List.of(100, 0, 0), fetchAll(memory.newShare())); // nothing is free, but one batch always fits
        assertTrue(System.nanoTime() - start < TimeUnit.SECONDS.toNanos(20));

        others.close();
        share.close();
        assertSizes(everything, fetchAll(share));
        share.close();
        assertEquals(900, memory.newShare().takeUpTo(NO_LIMIT)); // only the 100 bytes that were never given back
    }

    @Test
    void waitingDoesNotUseUpMemory() {
        produce(0);
        ResponseMemory memory = new ResponseMemory(1000);
        ResponseMemory.Share share = memory.newShare();
        CompletableFuture<Void> producing = CompletableFuture.runAsync(() -> {
            for (int i = 0; i < 5; i++) {
                produce(1);
            }
        });
        // Every pass reads again what the pass before it read.
        assertSizes(List.of(100, 500, 0), fetch(share, 30_000, 600, from(0, 0), from(1, 0), from(2, 0)));
        producing.join();
        assertEquals(400, memory.newShare().takeUpTo(NO_LIMIT));
    }

    private List<PartitionResult> fetchAll(ResponseMemory.Share share) {
        return fetch(share, 30_000, 600, from(0, 0), from(1, 0), from(2, 0));
    }

    private List<PartitionResult> fetch(ResponseMemory.Share share, int waitMillis, int minBytes,
            PartitionFetch... partitions) {
        return handler.handle(new FetchRequest(waitMillis, minBytes, NO_LIMIT, false, 0,
                List.of(new TopicFetch("t", List.of(partitions)))), share, () -> true).topics().get(0).partitions();
    }

    @Test
    void readersCanLeaveOutUnfinishedAndAbortedTransactions() throws Exception {
        PartitionLog log = logs.find("t", 0);
        log.append(batch());
        log.append(TestBatches.transactional(1, 7, 0, 0));
        assertEquals(List.of(100, 2L, 1L, List.of()), committed(0));
        assertEquals(List.of(0, 2L, 1L, List.of()), committed(1));
        log.endTransaction(7, (short) 0, false, 0);
        int all = log.read(0, NO_LIMIT, true, false).length;
        assertEquals(List.of(all, 3L, 3L, List.of(new FetchResponse.Aborted(7, 1))), committed(0));
        assertEquals(List.of(), fetch(0, 1, NO_LIMIT, from(0, 0)).get(0).aborted());
    }

    private List<Object> committed(long offset) {
        PartitionResult result = handler.handle(new FetchRequest(0, 1, NO_LIMIT, true, 0,
                List.of(new TopicFetch("t", List.of(from(0, offset))))), enough.newShare(), () -> true).topics().get(0).partitions().get(0);
        return List.of(result.records().length, result.endOffset(), result.stableOffset(), result.aborted());
    }

    private static void assertSizes(List<Integer> expected, List<PartitionResult> results) {
        assertEquals(expected, results.stream().map(result -> result.records().length).toList());
    }
}
