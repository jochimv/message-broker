package broker.handler;

import broker.protocol.CreatePartitionsRequest;
import broker.protocol.CreatePartitionsRequest.TopicPartitions;
import broker.protocol.CreatePartitionsResponse;
import broker.protocol.CreatePartitionsResponse.TopicResult;
import broker.protocol.ErrorCode;
import broker.topic.TooManyPartitionsException;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import broker.util.ErrorLog;
import java.io.IOException;
import java.lang.System.Logger;
import java.util.List;

/** Adds partitions to topics. Each topic in a request succeeds or fails on its own. */
public final class CreatePartitionsHandler {
    private static final Logger LOG = System.getLogger(CreatePartitionsHandler.class.getName());

    private final BrokerIdentity identity;
    private final TopicRegistry topics;

    public CreatePartitionsHandler(BrokerIdentity identity, TopicRegistry topics) {
        this.identity = identity;
        this.topics = topics;
    }

    public CreatePartitionsResponse handle(CreatePartitionsRequest request) {
        return new CreatePartitionsResponse(request.topics().stream()
                .map(topic -> addPartitions(topic, request.validateOnly()))
                .toList());
    }

    private TopicResult addPartitions(TopicPartitions requested, boolean validateOnly) {
        String name = requested.name();
        int count = requested.count();
        Topic topic = topics.find(name);
        if (topic == null) {
            return new TopicResult(name, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, "There is no such topic");
        }
        if (count <= topic.partitionCount() || !Topic.isValidPartitionCount(count)) {
            return new TopicResult(name, ErrorCode.INVALID_PARTITIONS, "The topic has " + topic.partitionCount()
                    + " partitions. The new number must be higher, and at most " + Topic.MAX_PARTITIONS);
        }
        if (requested.assignments() != null) {
            boolean valid = requested.assignments().size() == count - topic.partitionCount()
                    && requested.assignments().stream().allMatch(List.of(identity.id())::equals);
            if (!valid) {
                return new TopicResult(name, ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                        "Place each new partition only on broker " + identity.id());
            }
        }
        try {
            if (validateOnly) {
                topics.requireRoomFor(count - topic.partitionCount());
            } else if (!topics.addPartitions(name, count)) {
                return new TopicResult(name, ErrorCode.INVALID_PARTITIONS,
                        "Another client changed the topic at the same time");
            }
        } catch (TooManyPartitionsException e) {
            return new TopicResult(name, ErrorCode.INVALID_PARTITIONS, e.getMessage());
        } catch (IOException e) {
            ErrorLog.error(LOG, "Cannot save topic " + name, e);
            return new TopicResult(name, ErrorCode.STORAGE_ERROR, "The change could not be saved");
        }
        return new TopicResult(name, ErrorCode.NONE, null);
    }
}
