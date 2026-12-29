package broker.transaction;

import broker.group.CommittedOffset;
import broker.group.TopicPartition;
import broker.log.Journal;
import broker.log.JournalWriter;
import broker.log.ProducerIds;
import broker.protocol.ErrorCode;
import broker.transaction.TransactionState.Phase;
import broker.util.Background;
import broker.util.ErrorLog;
import broker.util.LogText;
import broker.util.MemoryLimit;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Keeps track of all transactions. Ending one takes three steps: the decision is stored, then every participant
 * learns about it, then the end is stored. After a crash or an error, the last two steps are repeated.
 *
 * <p>A transaction that takes too long is aborted, because it holds up the readers of committed messages. A program
 * that has not written transactions for a long time is forgotten. The time starts again when the broker starts.
 */
public final class TransactionCoordinator implements AutoCloseable {
    private static final Logger LOG = System.getLogger(TransactionCoordinator.class.getName());
    private static final int MAX_TIMEOUT_MILLIS = 15 * 60 * 1000;
    private static final long CHECK_MILLIS = 500;
    private static final long RETRY_NANOS = TimeUnit.SECONDS.toNanos(10);
    private static final long COMPACT_AFTER_BYTES = 1024 * 1024;
    /** Leaves room for the two steps that one start of a program can take. */
    private static final short LAST_EPOCH = Short.MAX_VALUE - 2;

    /** @param producerId -1 after an error */
    public record InitResult(ErrorCode error, long producerId, short producerEpoch) {

        static InitResult failed(ErrorCode error) {
            return new InitResult(error, -1, (short) -1);
        }
    }

    private static final class Entry {
        private final String transactionalId;
        /** Held during every step, so a transaction never ends while one of its messages is being stored. */
        private final ReentrantLock lock = new ReentrantLock();
        /**
         * Null until the first start is stored, and after the program was forgotten. Changed with the lock of the
         * journal, while the thread that wants the change also holds this lock.
         */
        private volatile TransactionState state;
        /** When to abort it if it is ongoing, try again to finish it, or forget the program. Guarded by lock. */
        private long deadline;
        /** When the current or latest transaction began. Only for administrators. */
        private volatile long startMillis = System.currentTimeMillis();

        Entry(String transactionalId) {
            this.transactionalId = transactionalId;
        }
    }

    private final MemoryLimit memory;
    private final Participants participants;
    private final ProducerIds producerIds;
    private final long expirationNanos;
    private final Map<String, Entry> byTransactionalId = new ConcurrentHashMap<>();
    private final Map<Long, Entry> byProducerId = new ConcurrentHashMap<>();
    private final ReentrantLock journalLock = new ReentrantLock();
    private final Journal journal; // guarded by journalLock
    private final JournalWriter writer;
    private volatile boolean closed;

    private TransactionCoordinator(Journal journal, ProducerIds producerIds, Participants participants,
            long expirationNanos, MemoryLimit memory) {
        this.memory = memory;
        this.expirationNanos = expirationNanos;
        this.journal = journal;
        this.writer = new JournalWriter(journal, journalLock, this::currentEntries);
        this.producerIds = producerIds;
        this.participants = participants;
    }

    /**
     * Finishes the transactions that were already decided. The others can go on.
     *
     * @param expirationMillis how long to remember a transactional ID that is not used
     */
    public static TransactionCoordinator open(Path dataDir, ProducerIds producerIds, Participants participants,
            long expirationMillis) throws IOException {
        return open(dataDir, producerIds, participants, expirationMillis,
                MemoryLimit.partOfAll("transactions and their programs", 8));
    }

    static TransactionCoordinator open(Path dataDir, ProducerIds producerIds, Participants participants,
            long expirationMillis, MemoryLimit memory) throws IOException {
        Journal journal = new Journal(dataDir.resolve("transactions.journal"), COMPACT_AFTER_BYTES);
        TransactionCoordinator coordinator = new TransactionCoordinator(journal, producerIds, participants,
                TimeUnit.MILLISECONDS.toNanos(expirationMillis), memory);
        journal.read(content -> {
            Map.Entry<String, TransactionState> stored = TransactionState.decode(content);
            Entry entry = coordinator.byTransactionalId.computeIfAbsent(stored.getKey(), Entry::new);
            coordinator.change(entry, stored.getValue());
        });
        long now = System.nanoTime();
        for (Entry entry : coordinator.byTransactionalId.values()) {
            coordinator.byProducerId.put(entry.state.producerId(), entry);
            entry.deadline = switch (entry.state.phase()) {
                case ONGOING -> now + timeoutNanos(entry.state);
                case COMMITTING, ABORTING -> now;
                case NEW, COMMITTED, ABORTED -> now + coordinator.expirationNanos;
            };
        }
        journal.replace(coordinator.currentEntries());
        coordinator.checkDeadlines(now);
        Background.repeat("transactions", CHECK_MILLIS, () -> coordinator.closed,
                () -> coordinator.checkDeadlines(System.nanoTime()));
        return coordinator;
    }

    /** Starts a new instance of a program. An earlier one is locked out, and its transaction is aborted. */
    public InitResult init(String transactionalId, int timeoutMillis) {
        if (transactionalId.isEmpty()) {
            return InitResult.failed(ErrorCode.INVALID_REQUEST);
        }
        if (timeoutMillis <= 0 || timeoutMillis > MAX_TIMEOUT_MILLIS) {
            return InitResult.failed(ErrorCode.INVALID_TRANSACTION_TIMEOUT);
        }
        Entry entry = lockOrCreate(transactionalId);
        try {
            if (entry.state != null && entry.state.phase() == Phase.ONGOING) {
                abortAndLockOut(entry);
            } else if (entry.state != null && entry.state.isDecided()) {
                finish(entry);
            }
            TransactionState old = entry.state;
            TransactionState started = old == null || old.producerEpoch() >= LAST_EPOCH
                    ? TransactionState.start(producerIds.next(), (short) 0, timeoutMillis)
                    : TransactionState.start(old.producerId(), (short) (old.producerEpoch() + 1), timeoutMillis);
            if (old == null && !memory.hasRoom(sizeOf(entry, started), true)) {
                return InitResult.failed(ErrorCode.COORDINATOR_NOT_AVAILABLE); // clients try again
            }
            save(entry, started);
            entry.deadline = System.nanoTime() + expirationNanos;
            if (old != null && old.producerId() != started.producerId()) {
                byProducerId.remove(old.producerId());
            }
            byProducerId.put(started.producerId(), entry);
            return new InitResult(ErrorCode.NONE, started.producerId(), started.producerEpoch());
        } catch (IOException e) {
            return InitResult.failed(tryAgain(entry, e));
        } finally {
            if (entry.state == null) {
                byTransactionalId.remove(transactionalId, entry); // it could not be stored
            }
            entry.lock.unlock();
        }
    }

    private Entry lockOrCreate(String transactionalId) {
        while (true) {
            Entry entry = byTransactionalId.computeIfAbsent(transactionalId, Entry::new);
            entry.lock.lock();
            if (byTransactionalId.get(transactionalId) == entry) {
                return entry;
            }
            entry.lock.unlock(); // it was removed while we waited for the lock
        }
    }

    /** Begins a transaction if there is none, and adds the partitions to it. An empty set only begins one. */
    public ErrorCode addPartitions(String transactionalId, long producerId, short producerEpoch,
            Set<TopicPartition> partitions) {
        return step(transactionalId, producerId, producerEpoch, entry -> {
            TransactionState state = entry.state;
            if (state.isDecided()) {
                return ErrorCode.CONCURRENT_TRANSACTIONS; // the client tries again
            }
            TransactionState changed = state.withPartitions(partitions);
            if (!hasRoom(entry, changed)) {
                return ErrorCode.COORDINATOR_NOT_AVAILABLE;
            }
            if (state.phase() != Phase.ONGOING) {
                entry.deadline = System.nanoTime() + timeoutNanos(state);
                entry.startMillis = System.currentTimeMillis();
            } else if (state.partitions().containsAll(partitions)) {
                return ErrorCode.NONE;
            }
            save(entry, changed);
            return ErrorCode.NONE;
        });
    }

    /** Remembers offsets that are committed only if the transaction is. */
    public ErrorCode addOffsets(String transactionalId, long producerId, short producerEpoch, String group,
            Map<TopicPartition, CommittedOffset> offsets) {
        return step(transactionalId, producerId, producerEpoch, entry -> {
            if (entry.state.phase() != Phase.ONGOING) {
                return ErrorCode.INVALID_TXN_STATE;
            }
            TransactionState changed = entry.state.withOffsets(group, offsets);
            if (!hasRoom(entry, changed)) {
                return ErrorCode.COORDINATOR_NOT_AVAILABLE;
            }
            save(entry, changed);
            return ErrorCode.NONE;
        });
    }

    /** Commits or aborts. A client that did not get the answer can ask again. */
    public ErrorCode end(String transactionalId, long producerId, short producerEpoch, boolean commit) {
        return step(transactionalId, producerId, producerEpoch, entry -> {
            Phase phase = entry.state.phase();
            if (phase == (commit ? Phase.COMMITTED : Phase.ABORTED)) {
                return ErrorCode.NONE;
            }
            if (phase == Phase.ONGOING) {
                save(entry, entry.state.decided(commit, producerEpoch));
            } else if (phase != (commit ? Phase.COMMITTING : Phase.ABORTING)) {
                return ErrorCode.INVALID_TXN_STATE;
            }
            finish(entry);
            return ErrorCode.NONE;
        });
    }

    /** Returns what is known about this transactional ID, or null. Does not wait for a step that is going on. */
    public TransactionInfo find(String transactionalId) {
        Entry entry = byTransactionalId.get(transactionalId);
        TransactionState state = entry == null ? null : entry.state;
        return state == null ? null : TransactionInfo.of(transactionalId, state, entry.startMillis);
    }

    public List<TransactionInfo> list() {
        return byTransactionalId.keySet().stream().map(this::find).filter(Objects::nonNull).toList();
    }

    /** Permission to store messages of a transaction. It cannot end until this is closed. */
    public static final class Permit implements AutoCloseable {
        private final ErrorCode error;
        private final Entry entry;

        private Permit(ErrorCode error, Entry entry) {
            this.error = error;
            this.entry = entry;
        }

        /** Returns why the messages must not be stored, or NONE. */
        public ErrorCode error() {
            return error;
        }

        @Override
        public void close() {
            if (entry != null) {
                entry.lock.unlock();
            }
        }
    }

    /** Messages may only be stored in partitions that were added. Otherwise they would never be committed. */
    public Permit permitWrite(long producerId, short producerEpoch, TopicPartition partition) {
        Entry entry = byProducerId.get(producerId);
        if (entry == null) {
            return new Permit(ErrorCode.INVALID_PRODUCER_ID_MAPPING, null);
        }
        entry.lock.lock();
        ErrorCode error = check(entry, producerId, producerEpoch);
        if (error == ErrorCode.NONE
                && (entry.state.phase() != Phase.ONGOING || !entry.state.partitions().contains(partition))) {
            error = ErrorCode.INVALID_TXN_STATE;
        }
        return new Permit(error, entry);
    }

    private interface Step {
        ErrorCode run(Entry entry) throws IOException;
    }

    private ErrorCode step(String transactionalId, long producerId, short producerEpoch, Step step) {
        Entry entry = byTransactionalId.get(transactionalId);
        if (entry == null) {
            return ErrorCode.INVALID_PRODUCER_ID_MAPPING;
        }
        entry.lock.lock();
        try {
            ErrorCode error = check(entry, producerId, producerEpoch);
            return error != ErrorCode.NONE ? error : step.run(entry);
        } catch (IOException e) {
            return tryAgain(entry, e);
        } finally {
            entry.lock.unlock();
        }
    }

    private static ErrorCode check(Entry entry, long producerId, short producerEpoch) {
        TransactionState state = entry.state;
        if (state == null || state.producerId() != producerId) {
            return ErrorCode.INVALID_PRODUCER_ID_MAPPING;
        }
        return state.producerEpoch() == producerEpoch ? ErrorCode.NONE : ErrorCode.INVALID_PRODUCER_EPOCH;
    }

    private static ErrorCode tryAgain(Entry entry, IOException e) {
        ErrorLog.error(LOG, "Cannot continue the transaction of " + LogText.of(entry.transactionalId), e);
        if (entry.state != null && entry.state.isDecided()) { // an ongoing one keeps its own time limit
            entry.deadline = System.nanoTime() + RETRY_NANOS;
        }
        return ErrorCode.COORDINATOR_NOT_AVAILABLE;
    }

    /** The new epoch makes sure that the program notices, instead of going on with the rest of the messages. */
    private void abortAndLockOut(Entry entry) throws IOException {
        save(entry, entry.state.decided(false, (short) (entry.state.producerEpoch() + 1)));
        finish(entry);
    }

    private void finish(Entry entry) throws IOException {
        TransactionState state = entry.state;
        boolean commit = state.phase() == Phase.COMMITTING;
        participants.endTransaction(state.partitions(), state.producerId(), state.producerEpoch(), commit);
        if (commit) {
            for (Map.Entry<String, Map<TopicPartition, CommittedOffset>> group : state.offsets().entrySet()) {
                participants.commitOffsets(group.getKey(), group.getValue());
            }
        }
        save(entry, state.finished());
        entry.deadline = System.nanoTime() + expirationNanos;
    }

    /** The journal still has the entry until it is compacted. If it comes back after a restart, that does no harm. */
    private void forget(Entry entry) {
        byProducerId.remove(entry.state.producerId(), entry);
        byTransactionalId.remove(entry.transactionalId, entry);
        journalLock.lock();
        try {
            change(entry, null);
        } finally {
            journalLock.unlock();
        }
    }

    private void save(Entry entry, TransactionState state) throws IOException {
        writer.add(state.encode(entry.transactionalId), () -> change(entry, state));
    }

    /** Called with the lock of the journal. */
    private void change(Entry entry, TransactionState state) {
        memory.change(sizeOf(entry, state) - sizeOf(entry, entry.state));
        entry.state = state;
    }

    private static long sizeOf(Entry entry, TransactionState state) {
        return state == null ? 0 : entry.transactionalId.length() + state.bytes();
    }

    private boolean hasRoom(Entry entry, TransactionState changed) {
        return memory.hasRoom(changed.bytes() - entry.state.bytes(), false);
    }

    private List<byte[]> currentEntries() {
        return byTransactionalId.values().stream()
                .filter(entry -> entry.state != null)
                .map(entry -> entry.state.encode(entry.transactionalId))
                .toList();
    }

    /**
     * Aborts transactions that take too long, finishes those that could not be finished before, and forgets programs
     * that have not written any for a long time.
     */
    void checkDeadlines(long now) {
        for (Entry entry : byTransactionalId.values()) {
            entry.lock.lock();
            try {
                if (closed || entry.state == null || now - entry.deadline < 0) {
                    continue;
                }
                if (entry.state.phase() == Phase.ONGOING) {
                    LOG.log(Level.WARNING, "Aborting the transaction of {0}, because it took too long",
                            LogText.of(entry.transactionalId));
                    abortAndLockOut(entry);
                } else if (entry.state.isDecided()) {
                    finish(entry);
                } else {
                    forget(entry);
                }
            } catch (IOException e) {
                tryAgain(entry, e);
            } finally {
                entry.lock.unlock();
            }
        }
    }

    private static long timeoutNanos(TransactionState state) {
        return TimeUnit.MILLISECONDS.toNanos(state.timeoutMillis());
    }

    @Override
    public void close() throws IOException {
        closed = true;
        journalLock.lock();
        try {
            journal.close();
        } finally {
            journalLock.unlock();
        }
    }
}
