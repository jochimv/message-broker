package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.group.TopicPartition;
import broker.log.LogSettings;
import broker.protocol.ByteReader;
import broker.protocol.DescribeTransactionsRequest;
import broker.protocol.DescribeTransactionsResponse;
import broker.protocol.DescribeTransactionsResponse.TopicPartitions;
import broker.protocol.DescribeTransactionsResponse.Transaction;
import broker.protocol.ErrorCode;
import broker.protocol.Hex;
import broker.protocol.ListTransactionsRequest;
import broker.protocol.ListTransactionsResponse;
import broker.topic.Topic;
import broker.transaction.TransactionCoordinator.InitResult;
import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TransactionAdminTest {
    private static final LogSettings SETTINGS = LogSettings.flushAlways(1_000_000);

    @TempDir
    Path dir;

    private Stores stores;
    private InitResult running;
    private InitResult idle;

    @BeforeEach
    void open() throws IOException {
        stores = Stores.open(dir, SETTINGS, 60_000);
        stores.topics().create(new Topic("a", 3));
        stores.topics().create(new Topic("b", 1));
        running = stores.transactions().init("running", 60_000);
        idle = stores.transactions().init("idle", 5_000);
        assertEquals(ErrorCode.NONE, stores.transactions().addPartitions("running", running.producerId(),
                running.producerEpoch(), Set.of(new TopicPartition("b", 0), new TopicPartition("a", 2),
                        new TopicPartition("a", 0))));
    }

    @AfterEach
    void close() throws IOException {
        stores.close();
    }

    @Test
    void describesARunningTransaction() throws IOException {
        for (int i = 0; i < 2; i++) {
            Transaction found = describe("running");
            long age = System.currentTimeMillis() - found.startMillis();
            assertTrue(age >= 0 && age < 60_000, "age " + age);
            assertEquals(new Transaction(ErrorCode.NONE, "running", "Ongoing", 60_000, found.startMillis(),
                    running.producerId(), running.producerEpoch(),
                    List.of(new TopicPartitions("a", List.of(0, 2)), new TopicPartitions("b", List.of(0)))), found);
            stores.close(); // it goes on after a restart
            stores = Stores.open(dir, SETTINGS, 60_000);
        }
    }

    @Test
    void describesProgramsWithoutATransaction() {
        assertEquals(new Transaction(ErrorCode.NONE, "idle", "Empty", 5_000, -1, idle.producerId(),
                idle.producerEpoch(), List.of()), describe("idle"));
        assertEquals(ErrorCode.TRANSACTIONAL_ID_NOT_FOUND, describe("missing").error());
        stores.transactions().end("running", running.producerId(), running.producerEpoch(), true);
        assertEquals("CompleteCommit", describe("running").state());
        assertEquals(-1, describe("running").startMillis());
        assertEquals(List.of(), describe("running").topics());
    }

    @Test
    void listsWhatWasAskedFor() throws InterruptedException {
        assertEquals(Set.of("running", "idle"), list(Set.of(), Set.of(), -1));
        assertEquals(Set.of("running"), list(Set.of("Ongoing", "PrepareCommit"), Set.of(), -1));
        assertEquals(Set.of("idle"), list(Set.of(), Set.of(idle.producerId()), -1));
        assertEquals(Set.of(), list(Set.of("Ongoing"), Set.of(idle.producerId()), -1));
        assertEquals(Set.of(), list(Set.of(), Set.of(), 60_000));
        Thread.sleep(20);
        assertEquals(Set.of("running"), list(Set.of(), Set.of(), 5));
    }

    @Test
    void namesUnknownStates() {
        ListTransactionsResponse response = new TransactionAdminHandler(stores.transactions())
                .list(new ListTransactionsRequest(Set.of("Nonsense"), Set.of(), -1));
        assertEquals(new ListTransactionsResponse(List.of("Nonsense"), List.of()), response);
    }

    @Test
    void bytesMatchTheDocumentation() {
        ByteReader in = Hex.reader("03 02 78 02 79 00");
        assertEquals(new DescribeTransactionsRequest(List.of("x", "y")), DescribeTransactionsRequest.read(in));
        in.expectEnd();
        in = Hex.reader("02 02 78 02 0000000000000007 00");
        assertEquals(new ListTransactionsRequest(Set.of("x"), Set.of(7L), -1),
                ListTransactionsRequest.read(in, (short) 0));
        in.expectEnd();
        in = Hex.reader("01 01 0000000000000009 00");
        assertEquals(new ListTransactionsRequest(Set.of(), Set.of(), 9), ListTransactionsRequest.read(in, (short) 1));
        in.expectEnd();

        assertEquals(Hex.compact("00000000 0000 02 02 75 02 02 78 0000000000000007 02 73 00 00"),
                Hex.written(new ListTransactionsResponse(List.of("u"),
                        List.of(new ListTransactionsResponse.Transaction("x", 7, "s")))::write));
        assertEquals(Hex.compact("00000000 02 0000 02 78 02 73 00000005 0000000000000006 0000000000000007 0008 "
                        + "02 02 74 03 00000001 00000002 00 00 00"),
                Hex.written(new DescribeTransactionsResponse(List.of(new Transaction(ErrorCode.NONE, "x", "s", 5, 6, 7,
                        (short) 8, List.of(new TopicPartitions("t", List.of(1, 2))))))::write));
    }

    private Transaction describe(String id) {
        return new TransactionAdminHandler(stores.transactions())
                .describe(new DescribeTransactionsRequest(List.of(id))).transactions().get(0);
    }

    private Set<String> list(Set<String> states, Set<Long> producerIds, long minDurationMillis) {
        return Set.copyOf(new TransactionAdminHandler(stores.transactions())
                .list(new ListTransactionsRequest(states, producerIds, minDurationMillis)).transactions().stream()
                .map(ListTransactionsResponse.Transaction::transactionalId).toList());
    }
}
