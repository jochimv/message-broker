package broker.handler;

import broker.log.OffsetOutOfRangeException;
import broker.log.PartitionLog;
import broker.protocol.DeleteRecordsRequest;
import broker.protocol.DeleteRecordsRequest.PartitionOffset;
import broker.protocol.DeleteRecordsResponse;
import broker.protocol.DeleteRecordsResponse.PartitionResult;
import broker.protocol.DeleteRecordsResponse.TopicResult;
import broker.protocol.ErrorCode;
import broker.topic.PartitionLogs;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.nio.channels.ClosedChannelException;

/** Deletes the oldest messages of partitions, up to an offset that the client chooses. */
public final class DeleteRecordsHandler {
    private static final Logger LOG = System.getLogger(DeleteRecordsHandler.class.getName());
    private static final long UNKNOWN = -1;

    private final PartitionLogs logs;

    public DeleteRecordsHandler(PartitionLogs logs) {
        this.logs = logs;
    }

    public DeleteRecordsResponse handle(DeleteRecordsRequest request) {
        return new DeleteRecordsResponse(request.topics().stream()
                .map(topic -> new TopicResult(topic.name(), topic.partitions().stream()
                        .map(partition -> delete(topic.name(), partition))
                        .toList()))
                .toList());
    }

    private PartitionResult delete(String topic, PartitionOffset requested) {
        try {
            PartitionLog log = logs.find(topic, requested.index());
            if (log == null) {
                return failed(requested, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION);
            }
            log.deleteBefore(requested.offset() == DeleteRecordsRequest.END ? log.endOffset() : requested.offset());
            return new PartitionResult(requested.index(), log.startOffset(), ErrorCode.NONE);
        } catch (OffsetOutOfRangeException e) {
            return failed(requested, ErrorCode.OFFSET_OUT_OF_RANGE);
        } catch (ClosedChannelException e) {
            return failed(requested, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION); // the topic was deleted meanwhile
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot delete messages of " + topic + "-" + requested.index(), e);
            return failed(requested, ErrorCode.STORAGE_ERROR);
        }
    }

    private static PartitionResult failed(PartitionOffset requested, ErrorCode error) {
        return new PartitionResult(requested.index(), UNKNOWN, error);
    }
}
