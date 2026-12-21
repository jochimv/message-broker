package broker.handler;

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
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.channels.ClosedChannelException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Returns stored messages, waiting for new ones if there are not enough yet. */
public final class FetchHandler {
    private static final Logger LOG = System.getLogger(FetchHandler.class.getName());
    /** Protects the broker's memory from clients that set no useful limit. */
    private static final int MAX_RESPONSE_BYTES = 64 * 1024 * 1024;
    private static final byte[] NO_RECORDS = new byte[0];
    private static final long UNKNOWN = -1;

    private final PartitionLogs logs;
    private final AppendSignal signal;

    public FetchHandler(PartitionLogs logs, AppendSignal signal) {
        this.logs = logs;
        this.signal = signal;
    }

    public FetchResponse handle(FetchRequest request) {
        if (request.sessionId() != 0) {
            return new FetchResponse(ErrorCode.FETCH_SESSION_ID_NOT_FOUND, List.of());
        }
        int maxBytes = Math.clamp(request.maxBytes(), 0, MAX_RESPONSE_BYTES);
        int minBytes = Math.min(request.minBytes(), maxBytes);
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(request.maxWaitMillis());
        while (true) {
            long seen = signal.current();
            Reader reader = new Reader(maxBytes, request.onlyCommitted());
            FetchResponse response = new FetchResponse(ErrorCode.NONE, reader.readAll(request.topics()));
            long nanosLeft = deadline - System.nanoTime();
            if (reader.total >= minBytes || reader.failed || nanosLeft <= 0) {
                return response;
            }
            try {
                signal.await(seen, nanosLeft);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return response;
            }
        }
    }

    /** One pass over the requested partitions, sharing one size limit. */
    private final class Reader {
        private final int maxBytes;
        private final boolean onlyCommitted;
        private long total;
        private boolean failed;

        Reader(int maxBytes, boolean onlyCommitted) {
            this.maxBytes = maxBytes;
            this.onlyCommitted = onlyCommitted;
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
                byte[] records = log.read(fetch.offset(), limit, total == 0, onlyCommitted);
                total += records.length;
                List<Aborted> aborted = onlyCommitted && records.length > 0
                        ? log.abortedTransactions(fetch.offset()).stream()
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

        private PartitionResult failed(PartitionFetch fetch, ErrorCode error) {
            failed = true;
            return new PartitionResult(fetch.index(), error, UNKNOWN, UNKNOWN, UNKNOWN, List.of(), NO_RECORDS);
        }
    }
}
