package broker.transaction;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.group.CommittedOffset;
import broker.group.TopicPartition;
import broker.log.Journal;
import broker.log.ProducerIds;
import broker.protocol.ErrorCode;
import broker.transaction.TransactionCoordinator.InitResult;
import broker.transaction.TransactionCoordinator.Permit;
import broker.util.MemoryLimit;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TransactionCoordinatorTest {
    private static final TopicPartition A = new TopicPartition("a", 0);
    private static final TopicPartition B = new TopicPartition("b", 1);
    private static final int TIMEOUT_MILLIS = 60_000;
    private static final int EXPIRATION_MILLIS = 600_000;

    /** Writes down what happens and can be told to fail. */
    private static final class Recorder implements Participants {
        private final List<String> events = new ArrayList<>();
        private String failAt = "";

        @Override
        public synchronized void endTransaction(TopicPartition partition, long producerId, short producerEpoch,
                boolean commit) throws IOException {
            record(partition.topic() + (commit ? " commit" : " abort") + " epoch " + producerEpoch);
        }

        @Override
        public synchronized void commitOffsets(String group, Map<TopicPartition, CommittedOffset> offsets)
                throws IOException {
            record(group + " " + offsets.get(A).offset());
        }

        private void record(String event) throws IOException {
            if (!failAt.isEmpty() && event.startsWith(failAt)) {
                throw new IOException("Told to fail");
            }
            events.add(event);
        }

        private synchronized List<String> takeSorted() {
            List<String> taken = events.stream().sorted().toList();
            events.clear();
            return taken;
        }
    }

    @TempDir
    Path dir;

    private final Recorder recorder = new Recorder();
    private ProducerIds ids;
    private TransactionCoordinator coordinator;

    @BeforeEach
    void open() throws IOException {
        ids = ProducerIds.open(dir);
        coordinator = TransactionCoordinator.open(dir, ids, recorder, EXPIRATION_MILLIS);
    }

    @AfterEach
    void close() throws IOException {
        coordinator.close();
    }

    private void restart() throws IOException {
        coordinator.close();
        coordinator = TransactionCoordinator.open(dir, ids, recorder, EXPIRATION_MILLIS);
    }

    @Test
    void committedTransactionReachesAllParticipants() {
        InitResult p = init();
        assertEquals(ErrorCode.NONE, add(p, A));
        assertEquals(ErrorCode.NONE, add(p, B));
        assertEquals(ErrorCode.NONE, addOffset(p, 5));
        assertEquals(ErrorCode.NONE, addOffset(p, 6));
        assertEquals(List.of(), recorder.takeSorted());
        assertEquals(ErrorCode.NONE, end(p, true));
        assertEquals(List.of("a commit epoch 0", "b commit epoch 0", "g 6"), recorder.takeSorted());

        assertEquals(ErrorCode.NONE, end(p, true)); // the answer got lost
        assertEquals(ErrorCode.INVALID_TXN_STATE, end(p, false));
        assertEquals(List.of(), recorder.takeSorted());

        add(p, A);
        assertEquals(ErrorCode.NONE, end(p, true));
        assertEquals(List.of("a commit epoch 0"), recorder.takeSorted()); // nothing of the first one is left
    }

    @Test
    void abortedTransactionCommitsNoOffsets() {
        InitResult p = init();
        add(p, A);
        addOffset(p, 5);
        assertEquals(ErrorCode.NONE, end(p, false));
        assertEquals(List.of("a abort epoch 0"), recorder.takeSorted());
        assertEquals(ErrorCode.INVALID_TXN_STATE, end(p, true));
    }

    @Test
    void newInstanceAbortsAndLocksOutTheOldOne() {
        InitResult old = init();
        add(old, A);
        InitResult replacement = init();
        assertEquals(old.producerId(), replacement.producerId());
        assertEquals(List.of("a abort epoch 1"), recorder.takeSorted());
        assertEquals(2, replacement.producerEpoch());
        assertEquals(ErrorCode.INVALID_PRODUCER_EPOCH, add(old, A));
        assertEquals(ErrorCode.INVALID_PRODUCER_EPOCH, end(old, true));
        assertEquals(ErrorCode.INVALID_PRODUCER_EPOCH, permit(old, A));
        assertEquals(ErrorCode.NONE, add(replacement, B));
    }

    @Test
    void messagesNeedATransactionWithTheirPartition() {
        InitResult p = init();
        assertEquals(ErrorCode.INVALID_TXN_STATE, permit(p, A));
        add(p, A);
        assertEquals(ErrorCode.NONE, permit(p, A));
        assertEquals(ErrorCode.INVALID_TXN_STATE, permit(p, B));
        end(p, true);
        assertEquals(ErrorCode.INVALID_TXN_STATE, permit(p, A));
        assertEquals(ErrorCode.INVALID_PRODUCER_ID_MAPPING,
                permit(new InitResult(ErrorCode.NONE, p.producerId() + 1, (short) 0), A));
    }

    @Test
    void invalidRequestsAreRefused() {
        assertEquals(ErrorCode.INVALID_REQUEST, coordinator.init("", TIMEOUT_MILLIS).error());
        assertEquals(ErrorCode.INVALID_TRANSACTION_TIMEOUT, coordinator.init("t", 0).error());
        assertEquals(ErrorCode.INVALID_TRANSACTION_TIMEOUT, coordinator.init("t", Integer.MAX_VALUE).error());
        InitResult p = init();
        assertEquals(ErrorCode.INVALID_TXN_STATE, addOffset(p, 1));
        assertEquals(ErrorCode.INVALID_TXN_STATE, end(p, true));
        assertEquals(ErrorCode.INVALID_PRODUCER_ID_MAPPING,
                coordinator.end("other", p.producerId(), p.producerEpoch(), true));
        assertEquals(ErrorCode.INVALID_PRODUCER_ID_MAPPING,
                coordinator.end("t", p.producerId() + 1, p.producerEpoch(), true));
    }

    @Test
    void ongoingTransactionContinuesAfterARestart() throws IOException {
        InitResult p = init();
        add(p, A);
        addOffset(p, 5);
        restart();
        assertEquals(List.of(), recorder.takeSorted());
        assertEquals(ErrorCode.NONE, permit(p, A));
        assertEquals(ErrorCode.NONE, end(p, true));
        assertEquals(List.of("a commit epoch 0", "g 5"), recorder.takeSorted());
        restart();
        assertEquals(ErrorCode.NONE, end(p, true));
        assertEquals(List.of(), recorder.takeSorted());
    }

    @Test
    void decisionIsCarriedOutAfterAFailureAndNeverChanges() throws IOException {
        InitResult p = init();
        add(p, A);
        addOffset(p, 5);
        recorder.failAt = "g";
        assertEquals(ErrorCode.COORDINATOR_NOT_AVAILABLE, end(p, true));
        assertEquals(ErrorCode.INVALID_TXN_STATE, end(p, false));
        assertEquals(ErrorCode.CONCURRENT_TRANSACTIONS, add(p, B));
        recorder.takeSorted();
        restart(); // fails again, which must not prevent the start
        assertEquals(ErrorCode.COORDINATOR_NOT_AVAILABLE, init().error());
        recorder.failAt = "";
        recorder.takeSorted();
        restart();
        assertEquals(List.of("a commit epoch 0", "g 5"), recorder.takeSorted());
        assertEquals(1, init().producerEpoch());
    }

    @Test
    void decidedTransactionIsRetriedWithoutARestart() {
        InitResult p = init();
        add(p, A);
        recorder.failAt = "a";
        end(p, false);
        recorder.failAt = "";
        coordinator.checkDeadlines(System.nanoTime() + TimeUnit.SECONDS.toNanos(11));
        assertEquals(List.of("a abort epoch 0"), recorder.takeSorted());
        assertEquals(ErrorCode.NONE, end(p, false));
    }

    @Test
    void transactionThatTakesTooLongIsAborted() {
        InitResult p = init();
        add(p, A);
        long later = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(TIMEOUT_MILLIS);
        coordinator.checkDeadlines(later - TimeUnit.SECONDS.toNanos(5));
        assertEquals(List.of(), recorder.takeSorted());
        coordinator.checkDeadlines(later);
        assertEquals(List.of("a abort epoch 1"), recorder.takeSorted());
        assertEquals(ErrorCode.INVALID_PRODUCER_EPOCH, end(p, true));
        coordinator.checkDeadlines(later); // only once
        assertEquals(List.of(), recorder.takeSorted());
    }

    @Test
    void unusedProgramIsForgotten() throws IOException {
        InitResult p = init();
        add(p, A);
        end(p, true);
        long later = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(EXPIRATION_MILLIS);
        coordinator.checkDeadlines(later - TimeUnit.SECONDS.toNanos(5));
        assertEquals(ErrorCode.NONE, end(p, true));
        coordinator.checkDeadlines(later);
        assertEquals(ErrorCode.INVALID_PRODUCER_ID_MAPPING, add(p, A));
        assertEquals(ErrorCode.INVALID_PRODUCER_ID_MAPPING, permit(p, A));

        InitResult fresh = init();
        assertNotEquals(p.producerId(), fresh.producerId());
        assertEquals(0, fresh.producerEpoch());
        restart();
        assertEquals(ErrorCode.NONE, add(fresh, A));
        assertEquals(ErrorCode.INVALID_PRODUCER_ID_MAPPING, add(p, A));
    }

    @Test
    void programThatStartsWhileItIsForgottenIsKept() throws InterruptedException {
        long later = System.nanoTime() + 2 * TimeUnit.MILLISECONDS.toNanos(EXPIRATION_MILLIS);
        for (int i = 0; i < 300; i++) {
            init();
            Thread forgetting = Thread.ofPlatform().start(() -> coordinator.checkDeadlines(later));
            InitResult p = init();
            forgetting.join();
            // It was forgotten before, after or not at all. In every case a new start must work.
            InitResult next = add(p, A) == ErrorCode.NONE ? p : init();
            assertEquals(ErrorCode.NONE, add(next, A));
            assertEquals(ErrorCode.NONE, permit(next, A));
            assertEquals(ErrorCode.NONE, end(next, true));
        }
    }

    @Test
    void getsANewIdBeforeTheEpochsRunOut() throws IOException {
        long firstId = init().producerId();
        coordinator.close();
        try (Journal journal = new Journal(dir.resolve("transactions.journal"), 1000)) {
            short almostLast = Short.MAX_VALUE - 3;
            journal.replace(List.of(TransactionState.start(firstId, almostLast, TIMEOUT_MILLIS).encode("t")));
        }
        coordinator = TransactionCoordinator.open(dir, ids, recorder, EXPIRATION_MILLIS);
        InitResult last = init();
        assertEquals(firstId, last.producerId());
        assertEquals(Short.MAX_VALUE - 2, last.producerEpoch());
        InitResult next = init();
        assertNotEquals(firstId, next.producerId());
        assertEquals(0, next.producerEpoch());
        assertEquals(ErrorCode.INVALID_PRODUCER_ID_MAPPING, add(last, A));
        assertEquals(ErrorCode.INVALID_PRODUCER_ID_MAPPING, permit(last, A));
        restart();
        assertEquals(ErrorCode.NONE, add(next, A));
    }

    @Test
    void nothingChangesIfItCannotBeStored() throws IOException {
        InitResult p = init();
        coordinator.close(); // from now on the journal refuses everything
        assertEquals(ErrorCode.COORDINATOR_NOT_AVAILABLE, add(p, A));
        assertEquals(ErrorCode.INVALID_TXN_STATE, permit(p, A));
    }

    @Test
    void failedStepDoesNotShortenTheTimeOfATransaction() throws IOException {
        InitResult p = init();
        add(p, A);
        Files.createDirectory(dir.resolve("transactions.journal.tmp")); // makes the next replacement fail
        addOffset(p, 1);
        for (int i = 0; coordinator.addOffsets("t", p.producerId(), p.producerEpoch(), "x".repeat(20_000) + i,
                Map.of(A, new CommittedOffset(1, null))) == ErrorCode.NONE; i++) {
            // until the journal is large enough to be replaced
        }
        coordinator.checkDeadlines(System.nanoTime() + TimeUnit.SECONDS.toNanos(11));
        assertEquals(ErrorCode.NONE, permit(p, A));
    }

    /** Otherwise the broker could run out of memory, and then again at every start. */
    @Test
    void tooManyProgramsAreRefusedButKnownOnesGoOn() throws IOException {
        coordinator.close();
        MemoryLimit memory = new MemoryLimit("programs", 100_000);
        coordinator = TransactionCoordinator.open(dir, ids, recorder, EXPIRATION_MILLIS, memory);
        InitResult known = init();
        int others = 0;
        while (coordinator.init("p" + others, TIMEOUT_MILLIS).error() == ErrorCode.NONE) {
            others++;
            assertTrue(others < 1000);
        }
        assertTrue(others >= 20, others + " programs");
        assertTrue(memory.used() <= 50_000, memory.used() + " bytes");
        assertEquals(ErrorCode.COORDINATOR_NOT_AVAILABLE, coordinator.init("new", TIMEOUT_MILLIS).error());
        assertNull(coordinator.find("new"));

        long before = memory.used();
        assertEquals(ErrorCode.NONE, add(known, A));
        String note = "x".repeat(60_000);
        assertEquals(ErrorCode.COORDINATOR_NOT_AVAILABLE, coordinator.addOffsets("t", known.producerId(),
                known.producerEpoch(), "g", Map.of(A, new CommittedOffset(1, note))));
        assertEquals(ErrorCode.NONE, addOffset(known, 5));
        assertTrue(memory.used() > before);
        assertEquals(ErrorCode.NONE, end(known, true));
        assertEquals(before, memory.used());
        assertEquals(ErrorCode.NONE, init().error());

        coordinator.close();
        MemoryLimit again = new MemoryLimit("programs", 100_000);
        coordinator = TransactionCoordinator.open(dir, ids, recorder, EXPIRATION_MILLIS, again);
        assertEquals(before, again.used());
        coordinator.checkDeadlines(System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(EXPIRATION_MILLIS + 1000));
        assertEquals(0, again.used());
        assertEquals(ErrorCode.NONE, coordinator.init("new", TIMEOUT_MILLIS).error());
    }

    private InitResult init() {
        return coordinator.init("t", TIMEOUT_MILLIS);
    }

    private ErrorCode add(InitResult p, TopicPartition partition) {
        return coordinator.addPartitions("t", p.producerId(), p.producerEpoch(), Set.of(partition));
    }

    private ErrorCode addOffset(InitResult p, long offset) {
        return coordinator.addOffsets("t", p.producerId(), p.producerEpoch(), "g",
                Map.of(A, new CommittedOffset(offset, null)));
    }

    private ErrorCode end(InitResult p, boolean commit) {
        return coordinator.end("t", p.producerId(), p.producerEpoch(), commit);
    }

    private ErrorCode permit(InitResult p, TopicPartition partition) {
        try (Permit permit = coordinator.permitWrite(p.producerId(), p.producerEpoch(), partition)) {
            return permit.error();
        }
    }
}
