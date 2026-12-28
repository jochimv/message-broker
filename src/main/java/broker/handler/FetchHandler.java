package broker.handler;

import broker.group.TopicPartition;
import broker.log.OffsetOutOfRangeException;
import broker.log.PartitionLog;
import broker.protocol.ErrorCode;
import broker.protocol.FetchRequest;
import broker.protocol.FetchRequest.PartitionFetch;
import broker.protocol.FetchRequest.TopicFetch;
import broker.protocol.FetchResponse;
import broker.protocol.FetchResponse.Aborted;
import broker.protocol.FetchResponse.PartitionResult;
import broker.protocol.FetchResponse.TopicResult;
import broker.topic.PartitionLogs;
import java.io.IOException;
import java.lang.System.Logger.Level;
import java.lang.System.Logger;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;

/** Returns stored messages, waiting for new ones if there are not enough yet. */
public final class FetchHandler {
    private static final Logger LOG = System.getLogger(FetchHandler.class.getName());
    /** Protects the broker's memory from clients that set no useful limit. */
    private static final int MAX_RESPONSE_BYTES = 64 * 1024 * 1024;
    /** The broker does not notice when a client goes away meanwhile. Clients simply ask again. */
    private static final int MAX_WAIT_MILLIS = 60_000;
    /** For large requests that may not keep their memory for longer. Without a pause, clients would ask all the time. */
    private static final int SHORT_WAIT_MILLIS = 100;
    private static final byte[] NO_RECORDS = new byte[0];
    private static final long UNKNOWN = -1;

    private final PartitionLogs logs;
    private final AppendSignal signal;

    public FetchHandler(PartitionLogs logs, AppendSignal signal) {
        this.logs = logs;
        this.signal = signal;
    }

    /**
     * @param memory for the messages in the response. The caller gives it back once the response is sent.
     * @param mayWait asked before waiting for messages. If it says no, the answer comes soon, even without any
     */
    public FetchResponse handle(FetchRequest request, ResponseMemory.Share memory, BooleanSupplier mayWait) {
        if (request.sessionId() != 0) {
            return new FetchResponse(ErrorCode.FETCH_SESSION_ID_NOT_FOUND, List.of());
        }
        int maxBytes = Math.clamp(request.maxBytes(), 0, MAX_RESPONSE_BYTES);
        int minBytes = Math.min(request.minBytes(), maxBytes);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(Math.min(request.maxWaitMillis(), MAX_WAIT_MILLIS));
        AppendSignal.Listener listener = null; // most requests find messages at once and never need it
        try {
            while (true) {
                memory.close(); // what the previous pass read is not needed any more
                Reader reader = new Reader(minBytes, maxBytes, request.onlyCommitted(), memory);
                FetchResponse response = new FetchResponse(ErrorCode.NONE, reader.readAll(request.topics()));
                long nanosLeft = deadline - System.nanoTime();
                // Waiting for more messages is pointless if there is no memory for them.
                boolean outOfMemory = reader.memoryRanShort && reader.total > 0;
                if (reader.total >= minBytes || reader.failed || outOfMemory || nanosLeft <= 0) {
                    return response;
                }
                if (listener == null) {
                    if (!mayWait.getAsBoolean()) {
                        long shortWait = TimeUnit.MILLISECONDS.toNanos(SHORT_WAIT_MILLIS);
                        deadline = System.nanoTime() + Math.min(nanosLeft, shortWait);
                    }
                    listener = signal.listen(partitions(request)); // and then look again
                    continue;
                }
                try {
                    listener.await(nanosLeft);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return response;
                }
            }
        } finally {
            if (listener != null) {
                listener.close();
            }
        }
    }

    private static Set<TopicPartition> partitions(FetchRequest request) {
        Set<TopicPartition> partitions = new HashSet<>();
        for (TopicFetch topic : request.topics()) {
            for (PartitionFetch partition : topic.partitions()) {
                partitions.add(new TopicPartition(topic.name(), partition.index()));
            }
        }
        return partitions;
    }

    /** One pass over the requested partitions, sharing one size limit. */
    private final class Reader {
        private final int minBytes;
        private final int maxBytes;
        private final boolean onlyCommitted;
        private final ResponseMemory.Share memory;
        private long total;
        private boolean failed;
        private boolean memoryRanShort;

        Reader(int minBytes, int maxBytes, boolean onlyCommitted, ResponseMemory.Share memory) {
            this.minBytes = minBytes;
            this.maxBytes = maxBytes;
            this.onlyCommitted = onlyCommitted;
            this.memory = memory;
        }

        List<TopicResult> readAll(List<TopicFetch> topics) {
            List<TopicResult> results = new ArrayList<>();
            for (TopicFetch topic : topics) {
                List<PartitionResult> partitions = new ArrayList<>();
                for (PartitionFetch partition : topic.partitions()) {
                    partitions.add(read(topic.name(), partition));
                }
                results.add(new TopicResult(topic.name(), partitions));
            }
            return results;
        }

        private PartitionResult read(String topic, PartitionFetch fetch) {
            try {
                PartitionLog log = logs.find(topic, fetch.index());
                if (log == null) {
                    return failed(fetch, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
                }
                int limit = Math.clamp(maxBytes - total, 0, Math.max(0, fetch.maxBytes()));
                // The first batch is sent even if it is over the limit. Otherwise a client could never get past it.
                byte[] records = readWithinMemory(log, fetch.offset(), limit);
                total += records.length;
                List<Aborted> aborted = onlyCommitted
                        ? log.abortedTransactions(fetch.offset(), records).stream()
                                .map(transaction -> new Aborted(transaction.producerId(), transaction.firstOffset()))
                                .toList()
                        : List.of();
                return new PartitionResult(fetch.index(), ErrorCode.NONE, log.endOffset(), log.lastStableOffset(),
                        log.startOffset(), aborted, records);
            } catch (OffsetOutOfRangeException e) {
                return failed(fetch, ErrorCode.OFFSET_OUT_OF_RANGE);
            } catch (ClosedChannelException e) {
                return failed(fetch, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION); // the topic was deleted meanwhile
            } catch (IOException e) {
                LOG.log(Level.ERROR, "Cannot read " + topic + "-" + fetch.index(), e);
                return failed(fetch, ErrorCode.STORAGE_ERROR);
            }
        }

        private byte[] readWithinMemory(PartitionLog log, long offset, int limit)
                throws IOException, OffsetOutOfRangeException {
            int taken = memory.takeUpTo(limit);
            memoryRanShort |= taken < Math.min(limit, minBytes - total);
            int used = 0;
            try {
                byte[] records = log.read(offset, taken, total == 0, onlyCommitted);
                used = records.length;
                return records;
            } finally {
                if (used > taken) {
                    memory.take(used - taken);
                } else {
                    memory.giveBack(taken - used);
                }
            }
        }

        private PartitionResult failed(PartitionFetch fetch, ErrorCode error) {
            failed = true;
            return new PartitionResult(fetch.index(), error, UNKNOWN, UNKNOWN, UNKNOWN, List.of(), NO_RECORDS);
        }
    }
}
