package broker.handler;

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

/** Tells clients where a partition starts and ends. */
public final class ListOffsetsHandler {
    private static final Logger LOG = System.getLogger(ListOffsetsHandler.class.getName());
    private static final int UNKNOWN = -1;

    private final PartitionLogs logs;

    public ListOffsetsHandler(PartitionLogs logs) {
        this.logs = logs;
    }

    public ListOffsetsResponse handle(ListOffsetsRequest request) {
        return new ListOffsetsResponse(request.topics().stream()
                .map(topic -> new TopicResult(topic.name(), topic.partitions().stream()
                        .map(partition -> find(topic.name(), partition))
                        .toList()))
                .toList());
    }

    private PartitionResult find(String topic, PartitionQuery query) {
        try {
            PartitionLog log = logs.find(topic, query.index());
            if (log == null) {
                return failed(query, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
            }
            if (query.timestamp() == ListOffsetsRequest.LATEST) {
                return found(query, log.endOffset());
            }
            if (query.timestamp() == ListOffsetsRequest.EARLIEST) {
                return found(query, log.startOffset());
            }
            return failed(query, ErrorCode.UNSUPPORTED_FOR_MESSAGE_FORMAT); // searching by time is not supported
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
