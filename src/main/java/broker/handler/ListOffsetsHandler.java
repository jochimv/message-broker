package broker.handler;

import broker.group.TopicPartition;
import broker.log.PartitionLog;
import broker.protocol.ErrorCode;
import broker.protocol.ListOffsetsRequest;
import broker.protocol.ListOffsetsRequest.PartitionQuery;
import broker.protocol.ListOffsetsResponse;
import broker.protocol.ListOffsetsResponse.PartitionResult;
import broker.protocol.ListOffsetsResponse.TopicResult;
import broker.topic.PartitionLogs;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.channels.ClosedChannelException;
import java.util.HashSet;
import java.util.Set;

/** Tells clients where a partition starts and ends, and where to find the messages from some time on. */
public final class ListOffsetsHandler {
    private static final Logger LOG = System.getLogger(ListOffsetsHandler.class.getName());
    private static final int UNKNOWN = -1;

    private final PartitionLogs logs;

    public ListOffsetsHandler(PartitionLogs logs) {
        this.logs = logs;
    }

    public ListOffsetsResponse handle(ListOffsetsRequest request) {
        // Searching takes long if messages have to be decompressed, so nobody may ask for it thousands of times.
        Set<TopicPartition> searched = new HashSet<>();
        return new ListOffsetsResponse(request.topics().stream()
                .map(topic -> new TopicResult(topic.name(), topic.partitions().stream()
                        .map(partition -> find(topic.name(), partition, request.onlyCommitted(), searched))
                        .toList()))
                .toList());
    }

    private PartitionResult find(String topic, PartitionQuery query, boolean onlyCommitted,
            Set<TopicPartition> searched) {
        try {
            PartitionLog log = logs.find(topic, query.index());
            if (log == null) {
                return failed(query, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
            }
            long end = onlyCommitted ? log.lastStableOffset() : log.endOffset();
            if (query.timestamp() == ListOffsetsRequest.LATEST) {
                return found(query, end);
            }
            if (query.timestamp() == ListOffsetsRequest.EARLIEST) {
                return found(query, log.startOffset());
            }
            // Other special values belong to newer versions.
            if (query.timestamp() < 0 || !searched.add(new TopicPartition(topic, query.index()))) {
                return failed(query, ErrorCode.INVALID_REQUEST);
            }
            PartitionLog.OffsetAndTime found = log.findByTime(query.timestamp());
            return found == null || found.offset() >= end
                    ? new PartitionResult(query.index(), ErrorCode.NONE, UNKNOWN, UNKNOWN, UNKNOWN)
                    : new PartitionResult(query.index(), ErrorCode.NONE, found.time(), found.offset(),
                            PartitionLog.LEADER_EPOCH);
        } catch (ClosedChannelException e) {
            return failed(query, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION); // the topic was deleted meanwhile
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot read " + topic + "-" + query.index(), e);
            return failed(query, ErrorCode.STORAGE_ERROR);
        }
    }

    private static PartitionResult found(PartitionQuery query, long offset) {
        return new PartitionResult(query.index(), ErrorCode.NONE, UNKNOWN, offset, PartitionLog.LEADER_EPOCH);
    }

    private static PartitionResult failed(PartitionQuery query, ErrorCode error) {
        return new PartitionResult(query.index(), error, UNKNOWN, UNKNOWN, UNKNOWN);
    }
}
