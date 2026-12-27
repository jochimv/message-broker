package broker.handler;

import broker.group.OffsetStore;
import broker.group.TopicPartition;
import broker.protocol.DeleteTopicsRequest;
import broker.protocol.DeleteTopicsResponse;
import broker.protocol.DeleteTopicsResponse.TopicResult;
import broker.protocol.ErrorCode;
import broker.topic.PartitionLogs;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.concurrent.locks.ReentrantLock;

/** Deletes topics with their messages and committed offsets. Each one succeeds or fails on its own. */
public final class DeleteTopicsHandler {
    private static final Logger LOG = System.getLogger(DeleteTopicsHandler.class.getName());

    private final TopicRegistry topics;
    private final PartitionLogs logs;
    private final OffsetStore offsets;
    private final AppendSignal signal;
    private final ReentrantLock lock = new ReentrantLock(); // one deletion at a time

    public DeleteTopicsHandler(TopicRegistry topics, PartitionLogs logs, OffsetStore offsets, AppendSignal signal) {
        this.topics = topics;
        this.logs = logs;
        this.offsets = offsets;
        this.signal = signal;
    }

    public DeleteTopicsResponse handle(DeleteTopicsRequest request) {
        return new DeleteTopicsResponse(request.topics().stream()
                .map(name -> new TopicResult(name, delete(name)))
                .toList());
    }

    /** Continues the deletions that a crash or an error interrupted. */
    public void finishInterrupted() {
        for (Topic topic : topics.deleting()) {
            delete(topic.name());
        }
    }

    private ErrorCode delete(String name) {
        lock.lock();
        try {
            Topic topic = topics.startDeletion(name);
            if (topic == null) {
                return ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
            }
            for (int partition = 0; partition < topic.partitionCount(); partition++) {
                signal.signal(new TopicPartition(name, partition)); // readers that wait for it should give up
            }
            logs.delete(topic);
            offsets.deleteTopic(name);
            topics.finishDeletion(topic);
            return ErrorCode.NONE;
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot delete topic " + name + " completely. The next start tries again", e);
            return ErrorCode.STORAGE_ERROR;
        } finally {
            lock.unlock();
        }
    }
}
