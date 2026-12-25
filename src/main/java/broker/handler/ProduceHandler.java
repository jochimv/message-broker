package broker.handler;

import broker.group.TopicPartition;
import broker.log.InvalidBatchException;
import broker.log.InvalidSequenceException;
import broker.log.PartitionLog;
import broker.log.PartitionLog.TransactionalProducer;
import broker.protocol.ErrorCode;
import broker.protocol.ProduceRequest;
import broker.protocol.ProduceRequest.PartitionData;
import broker.protocol.ProduceRequest.TopicData;
import broker.protocol.ProduceResponse;
import broker.protocol.ProduceResponse.PartitionResult;
import broker.protocol.ProduceResponse.TopicResult;
import broker.topic.PartitionLogs;
import broker.transaction.TransactionCoordinator;
import broker.transaction.TransactionCoordinator.Permit;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/** Stores messages. Each partition in a request succeeds or fails on its own. */
public final class ProduceHandler {
    private static final Logger LOG = System.getLogger(ProduceHandler.class.getName());
    private static final long NONE = -1;
    /** Disks confirm several files at once much faster than one after another. More threads hardly help. */
    private static final int MAX_AT_ONCE = 16;

    private final PartitionLogs logs;
    private final AppendSignal signal;
    private final TransactionCoordinator transactions;

    public ProduceHandler(PartitionLogs logs, AppendSignal signal, TransactionCoordinator transactions) {
        this.logs = logs;
        this.signal = signal;
        this.transactions = transactions;
    }

    /** Returns after the messages are on disk. With a single broker, acks 1 and -1 mean the same. */
    public ProduceResponse handle(ProduceRequest request) {
        List<Supplier<PartitionResult>> tasks = new ArrayList<>();
        Set<TopicPartition> different = new HashSet<>();
        for (TopicData topic : request.topics()) {
            for (PartitionData partition : topic.partitions()) {
                different.add(new TopicPartition(topic.name(), partition.index()));
                tasks.add(() -> request.acks() < -1 || request.acks() > 1
                        ? failed(partition, ErrorCode.INVALID_REQUIRED_ACKS, "acks must be -1, 0 or 1")
                        : store(topic.name(), partition));
            }
        }
        // Messages for the same partition must keep their order.
        boolean atOnce = different.size() == tasks.size();
        Iterator<PartitionResult> stored = run(tasks, atOnce ? MAX_AT_ONCE : 1).iterator();
        List<TopicResult> results = new ArrayList<>();
        for (TopicData topic : request.topics()) {
            List<PartitionResult> partitions = new ArrayList<>();
            for (int i = 0; i < topic.partitions().size(); i++) {
                partitions.add(stored.next());
            }
            results.add(new TopicResult(topic.name(), partitions));
        }
        return new ProduceResponse(results);
    }

    /** Runs the tasks in up to this many threads, one of which is the caller's. Results keep the order of the tasks. */
    private static List<PartitionResult> run(List<Supplier<PartitionResult>> tasks, int threads) {
        PartitionResult[] results = new PartitionResult[tasks.size()];
        AtomicInteger next = new AtomicInteger();
        Runnable worker = () -> {
            for (int i = next.getAndIncrement(); i < results.length; i = next.getAndIncrement()) {
                results[i] = tasks.get(i).get();
            }
        };
        List<CompletableFuture<Void>> helpers = new ArrayList<>();
        for (int i = 1; i < Math.min(threads, results.length); i++) {
            helpers.add(CompletableFuture.runAsync(worker, Thread::startVirtualThread));
        }
        try {
            worker.run();
        } finally {
            // Unlike other ways to wait, join never interrupts the helpers, which would close the files they use.
            CompletableFuture.allOf(helpers.toArray(CompletableFuture[]::new)).join();
        }
        return Arrays.asList(results);
    }

    private PartitionResult store(String topic, PartitionData partition) {
        try {
            PartitionLog log = logs.find(topic, partition.index());
            if (log == null) {
                return failed(partition, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, "There is no such partition");
            }
            if (partition.records() == null) {
                return failed(partition, ErrorCode.CORRUPT_MESSAGE, "There are no batches");
            }
            TransactionalProducer producer = PartitionLog.transactionalProducer(partition.records());
            if (producer == null) {
                return append(log, partition);
            }
            try (Permit permit = transactions.permitWrite(producer.id(), producer.epoch(),
                    new TopicPartition(topic, partition.index()))) {
                return permit.error() == ErrorCode.NONE ? append(log, partition)
                        : failed(partition, permit.error(), "The producer has no such transaction");
            }
        } catch (InvalidBatchException e) {
            return failed(partition, ErrorCode.CORRUPT_MESSAGE, e.getMessage());
        } catch (InvalidSequenceException e) {
            return failed(partition, switch (e.reason()) {
                case GAP -> ErrorCode.OUT_OF_ORDER_SEQUENCE_NUMBER;
                case OLD_DUPLICATE -> ErrorCode.DUPLICATE_SEQUENCE_NUMBER;
                case OLD_EPOCH -> ErrorCode.INVALID_PRODUCER_EPOCH;
            }, e.getMessage());
        } catch (ClosedChannelException e) {
            return failed(partition, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, "The topic was deleted");
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot store messages in " + topic + "-" + partition.index(), e);
            return failed(partition, ErrorCode.STORAGE_ERROR, "The messages could not be stored");
        }
    }

    private PartitionResult append(PartitionLog log, PartitionData partition)
            throws InvalidBatchException, InvalidSequenceException, IOException {
        long baseOffset = log.append(partition.records());
        signal.signal();
        return new PartitionResult(partition.index(), ErrorCode.NONE, baseOffset, log.startOffset(), null);
    }

    private static PartitionResult failed(PartitionData partition, ErrorCode error, String message) {
        return new PartitionResult(partition.index(), error, NONE, NONE, message);
    }
}
