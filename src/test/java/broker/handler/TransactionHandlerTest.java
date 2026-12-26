package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.group.CommittedOffset;
import broker.group.GroupCoordinator;
import broker.group.TopicPartition;
import broker.log.LogSettings;
import broker.log.PartitionLog;
import broker.log.TestBatches;
import broker.protocol.AddOffsetsToTxnRequest;
import broker.protocol.AddPartitionsToTxnRequest;
import broker.protocol.AddPartitionsToTxnRequest.TopicPartitions;
import broker.protocol.ByteReader;
import broker.protocol.DeleteTopicsRequest;
import broker.protocol.EndTxnRequest;
import broker.protocol.ErrorCode;
import broker.protocol.Hex;
import broker.protocol.InitProducerIdRequest;
import broker.protocol.InitProducerIdResponse;
import broker.protocol.OffsetCommitRequest.PartitionCommit;
import broker.protocol.OffsetCommitRequest.TopicCommit;
import broker.protocol.PartitionErrorsResponse;
import broker.protocol.PartitionErrorsResponse.PartitionResult;
import broker.protocol.PartitionErrorsResponse.TopicResult;
import broker.protocol.ProduceRequest;
import broker.protocol.ProduceRequest.PartitionData;
import broker.protocol.ProduceRequest.TopicData;
import broker.protocol.TxnOffsetCommitRequest;
import broker.topic.Topic;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TransactionHandlerTest {
    private static final LogSettings SETTINGS = LogSettings.flushAlways(1_000_000);

    @TempDir
    Path dir;

    private Stores stores;
    private InitProducerIdResponse producer;

    @BeforeEach
    void open() throws IOException {
        stores = Stores.open(dir, SETTINGS, 60_000);
        stores.topics().create(new Topic("t", 2));
        stores.topics().create(new Topic("gone", 1));
        producer = new InitProducerIdHandler(stores.producerIds(), stores.transactions())
                .handle(new InitProducerIdRequest("tx", 60_000));
    }

    @AfterEach
    void close() throws IOException {
        stores.close();
    }

    @Test
    void theEndReachesManyPartitionsEvenIfSomeFailAtFirst() throws Exception {
        int count = 40;
        stores.topics().create(new Topic("many", count));
        Set<TopicPartition> partitions = new HashSet<>();
        byte[] batch = TestBatches.transactional(2, 7, 0, 0);
        for (int i = 0; i < count; i++) {
            partitions.add(new TopicPartition("many", i));
            stores.logs().find("many", i).append(batch.clone());
        }
        partitions.add(new TopicPartition("missing", 0)); // as if it was deleted
        TransactionParticipants participants = new TransactionParticipants(stores.topics(), stores.logs(),
                stores.offsets(), new AppendSignal());

        stores.logs().find("many", 20).close();
        assertThrows(IOException.class, () -> participants.endTransaction(partitions, 7, (short) 0, true));
        for (int i = 0; i < count; i++) {
            if (i != 20) {
                PartitionLog log = stores.logs().find("many", i);
                assertEquals(3, log.lastStableOffset());
                assertEquals(3, log.endOffset());
            }
        }
        partitions.remove(new TopicPartition("many", 20));
        participants.endTransaction(partitions, 7, (short) 0, true); // again, which changes nothing
        assertEquals(3, stores.logs().find("many", 39).endOffset());
    }

    @Test
    void offsetsNeverOutliveTheirTopic() throws Exception {
        TransactionParticipants participants = new TransactionParticipants(stores.topics(), stores.logs(),
                stores.offsets(), new AppendSignal());
        DeleteTopicsHandler deletion = new DeleteTopicsHandler(stores.topics(), stores.logs(), stores.offsets(),
                new AppendSignal());
        TopicPartition partition = new TopicPartition("short", 0);
        Map<TopicPartition, CommittedOffset> offsets = new HashMap<>();
        offsets.put(partition, new CommittedOffset(5, null));
        for (int i = 0; i < 100_000; i++) { // storing takes a while, so the topic can disappear meanwhile
            offsets.put(new TopicPartition("t", i), new CommittedOffset(5, null));
        }
        try (ExecutorService executor = Executors.newSingleThreadExecutor()) {
            for (int i = 0; i < 20; i++) {
                stores.topics().create(new Topic("short", 1));
                Future<?> commit = executor.submit(() -> {
                    participants.commitOffsets("g", offsets);
                    return null;
                });
                Thread.sleep(i);
                deletion.handle(new DeleteTopicsRequest(List.of("short")));
                commit.get();
                assertNull(stores.offsets().find("g", partition), "round " + i);
            }
        }
    }

    @Test
    void messagesAndOffsetsCountTogether() throws IOException {
        assertEquals(ErrorCode.INVALID_TXN_STATE, produce(0, 0));
        assertEquals(List.of(ErrorCode.NONE), add("t", 0));
        assertEquals(ErrorCode.NONE, produce(0, 0));
        assertEquals(ErrorCode.INVALID_TXN_STATE, produce(1, 0));
        assertEquals(ErrorCode.NONE, commitOffset("t", 0, 5));
        PartitionLog log = stores.logs().find("t", 0);
        assertEquals(0, log.lastStableOffset());
        assertEquals(null, committed());

        assertEquals(ErrorCode.NONE, end(true));
        assertEquals(2, log.lastStableOffset());
        assertEquals(5L, committed());

        assertEquals(ErrorCode.NONE, handler().addOffsets(new AddOffsetsToTxnRequest("tx", producer.producerId(),
                producer.producerEpoch(), "g")).error());
        assertEquals(ErrorCode.NONE, commitOffset("t", 0, 9));
        assertEquals(ErrorCode.NONE, end(false));
        assertEquals(5L, committed());
    }

    @Test
    void unknownPartitionsAreRefused() {
        assertEquals(List.of(ErrorCode.OPERATION_NOT_ATTEMPTED, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION),
                add("t", 0, 2));
        assertEquals(ErrorCode.INVALID_TXN_STATE, produce(0, 0));
        add("t", 0);
        assertEquals(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, commitOffset("missing", 0, 1));
    }

    @Test
    void topicsDeletedDuringATransactionDoNotBlockIt() throws IOException {
        add("gone", 0);
        add("t", 0);
        produce(0, 0);
        commitOffset("gone", 0, 3);
        Topic topic = stores.topics().startDeletion("gone");
        stores.logs().delete(topic);
        stores.topics().finishDeletion(topic);
        assertEquals(ErrorCode.NONE, end(true));
        assertEquals(2, stores.logs().find("t", 0).lastStableOffset());
        assertEquals(null, stores.offsets().find("g", new TopicPartition("gone", 0)));
    }

    @Test
    void transactionContinuesAfterARestart() throws IOException {
        add("t", 0);
        produce(0, 0);
        stores.close();
        stores = Stores.open(dir, SETTINGS, 60_000);
        assertEquals(0, stores.logs().find("t", 0).lastStableOffset());
        assertEquals(ErrorCode.NONE, produce(0, 1));
        assertEquals(ErrorCode.NONE, end(true));
        assertEquals(3, stores.logs().find("t", 0).lastStableOffset());
    }

    @Test
    void onlyMembersOfAGroupCommitItsOffsets() {
        add("t", 0);
        TxnOffsetCommitRequest request = new TxnOffsetCommitRequest("tx", "g", producer.producerId(),
                producer.producerEpoch(), 1, "stranger", null, List.of(new TopicCommit("t",
                        List.of(new PartitionCommit(0, 5, null)))));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID,
                handler().commitOffsets(request).topics().get(0).partitions().get(0).error());
    }

    @Test
    void requestBytesMatchTheDocumentation() {
        String producerHex = "0000000000000007 0002 ";
        ByteReader in = Hex.reader("0001 78 " + producerHex + "00000001 0001 74 00000002 00000000 00000001");
        assertEquals(new AddPartitionsToTxnRequest("x", 7, (short) 2,
                List.of(new TopicPartitions("t", List.of(0, 1)))), AddPartitionsToTxnRequest.read(in));
        in.expectEnd();
        in = Hex.reader("0001 78 " + producerHex + "0001 67");
        assertEquals(new AddOffsetsToTxnRequest("x", 7, (short) 2, "g"), AddOffsetsToTxnRequest.read(in));
        in.expectEnd();
        in = Hex.reader("0001 78 " + producerHex + "01");
        assertEquals(new EndTxnRequest("x", 7, (short) 2, true), EndTxnRequest.read(in));
        in.expectEnd();

        List<TopicCommit> commits = List.of(new TopicCommit("t", List.of(new PartitionCommit(1, 5, "m"))));
        for (short version = 0; version <= 2; version++) {
            in = Hex.reader("0001 78 0001 67 " + producerHex + "00000001 0001 74 00000001 00000001 0000000000000005 "
                    + (version == 2 ? "00000000 " : "") + "0001 6d");
            assertEquals(new TxnOffsetCommitRequest("x", "g", 7, (short) 2, -1, "", null, commits),
                    TxnOffsetCommitRequest.read(in, version));
            in.expectEnd();
        }
        in = Hex.reader("02 78 02 67 " + producerHex + "00000003 02 6d 02 69 02 02 74 02 00000001 0000000000000005 "
                + "00000000 02 6d 00 00 00");
        assertEquals(new TxnOffsetCommitRequest("x", "g", 7, (short) 2, 3, "m", "i", commits),
                TxnOffsetCommitRequest.read(in, (short) 3));
        in.expectEnd();
    }

    @Test
    void responseBytesMatchTheDocumentation() {
        PartitionErrorsResponse response = new PartitionErrorsResponse(
                List.of(new TopicResult("t", List.of(new PartitionResult(1, ErrorCode.INVALID_TXN_STATE)))));
        assertEquals(Hex.compact("00000000 00000001 0001 74 00000001 00000001 0030"),
                Hex.written(out -> response.write(out, false)));
        assertEquals(Hex.compact("00000000 02 02 74 02 00000001 0030 00 00 00"),
                Hex.written(out -> response.write(out, true)));
    }

    private TransactionHandler handler() {
        return new TransactionHandler(stores.topics(), new GroupCoordinator(), stores.transactions());
    }

    private List<ErrorCode> add(String topic, Integer... partitions) {
        return handler().addPartitions(new AddPartitionsToTxnRequest("tx", producer.producerId(),
                        producer.producerEpoch(), List.of(new TopicPartitions(topic, List.of(partitions)))))
                .topics().get(0).partitions().stream().map(PartitionResult::error).toList();
    }

    private ErrorCode produce(int partition, int sequence) {
        byte[] batch = TestBatches.transactional(1, producer.producerId(), producer.producerEpoch(), sequence);
        return new ProduceHandler(stores.logs(), stores.signal(), stores.transactions(), stores.space())
                .handle(new ProduceRequest((short) -1,
                        List.of(new TopicData("t", List.of(new PartitionData(partition, batch))))))
                .topics().get(0).partitions().get(0).error();
    }

    private ErrorCode commitOffset(String topic, int partition, long offset) {
        return handler().commitOffsets(new TxnOffsetCommitRequest("tx", "g", producer.producerId(),
                        producer.producerEpoch(), -1, "", null,
                        List.of(new TopicCommit(topic, List.of(new PartitionCommit(partition, offset, null))))))
                .topics().get(0).partitions().get(0).error();
    }

    private ErrorCode end(boolean commit) {
        return handler().end(new EndTxnRequest("tx", producer.producerId(), producer.producerEpoch(), commit))
                .error();
    }

    private Long committed() {
        var offset = stores.offsets().find("g", new TopicPartition("t", 0));
        return offset == null ? null : offset.offset();
    }
}
