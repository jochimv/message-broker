package broker.handler;

import broker.protocol.CreateTopicsRequest;
import broker.protocol.CreateTopicsRequest.Assignment;
import broker.protocol.CreateTopicsRequest.Config;
import broker.protocol.CreateTopicsRequest.NewTopic;
import broker.protocol.CreateTopicsResponse;
import broker.protocol.CreateTopicsResponse.TopicResult;
import broker.protocol.ErrorCode;
import broker.topic.TooManyPartitionsException;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import broker.topic.TopicSettings;
import broker.util.ErrorLog;
import java.io.IOException;
import java.lang.System.Logger;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Creates topics. Each topic in a request succeeds or fails on its own. */
public final class CreateTopicsHandler {
    private static final Logger LOG = System.getLogger(CreateTopicsHandler.class.getName());
    private static final int USE_DEFAULT = -1;
    private static final int DEFAULT_PARTITIONS = 1;

    private final BrokerIdentity identity;
    private final TopicRegistry topics;

    public CreateTopicsHandler(BrokerIdentity identity, TopicRegistry topics) {
        this.identity = identity;
        this.topics = topics;
    }

    public CreateTopicsResponse handle(CreateTopicsRequest request) {
        return new CreateTopicsResponse(request.topics().stream()
                .map(topic -> create(topic, request.validateOnly()))
                .toList());
    }

    private TopicResult create(NewTopic requested, boolean validateOnly) {
        String name = requested.name();
        if (!Topic.isValidName(name)) {
            return new TopicResult(name, ErrorCode.INVALID_TOPIC,
                    "Use 1 to 249 letters, digits, dots, underscores and hyphens, but not '.' or '..'");
        }
        if (topics.isTaken(name)) {
            return alreadyExists(name);
        }
        TopicSettings settings = TopicSettings.DEFAULT;
        try {
            for (Config config : requested.configs()) {
                settings = settings.with(config.name(), config.value());
            }
        } catch (IllegalArgumentException e) {
            // Refused instead of ignored, so nobody relies on a setting that does nothing.
            return new TopicResult(name, ErrorCode.INVALID_CONFIG, e.getMessage());
        }

        int partitionCount;
        if (requested.assignments().isEmpty()) {
            if (requested.replicationFactor() != USE_DEFAULT && requested.replicationFactor() != 1) {
                return new TopicResult(name, ErrorCode.INVALID_REPLICATION_FACTOR,
                        "The replication factor must be 1, because there is only one broker");
            }
            partitionCount = requested.partitionCount() == USE_DEFAULT
                    ? DEFAULT_PARTITIONS : requested.partitionCount();
        } else {
            if (!isValidAssignment(requested)) {
                return new TopicResult(name, ErrorCode.INVALID_REPLICA_ASSIGNMENT,
                        "Number the partitions from 0 without gaps and place each one only on broker "
                                + identity.id());
            }
            partitionCount = requested.assignments().size();
        }
        if (!Topic.isValidPartitionCount(partitionCount)) {
            return new TopicResult(name, ErrorCode.INVALID_PARTITIONS,
                    "The number of partitions must be from 1 to " + Topic.MAX_PARTITIONS);
        }

        try {
            if (validateOnly) {
                topics.requireRoomFor(partitionCount);
            } else if (!topics.create(new Topic(name, partitionCount, settings))) {
                return alreadyExists(name); // another client was faster
            }
        } catch (TooManyPartitionsException e) {
            return new TopicResult(name, ErrorCode.INVALID_PARTITIONS, e.getMessage());
        } catch (IOException e) {
            ErrorLog.error(LOG, "Cannot save topic " + name, e);
            return new TopicResult(name, ErrorCode.STORAGE_ERROR, "The topic could not be saved");
        }
        return new TopicResult(name, ErrorCode.NONE, null);
    }

    private boolean isValidAssignment(NewTopic requested) {
        int count = requested.assignments().size();
        if (requested.partitionCount() != USE_DEFAULT && requested.partitionCount() != count) {
            return false;
        }
        Set<Integer> seen = new HashSet<>();
        for (Assignment assignment : requested.assignments()) {
            int partition = assignment.partition();
            if (partition < 0 || partition >= count || !seen.add(partition)
                    || !assignment.brokerIds().equals(List.of(identity.id()))) {
                return false;
            }
        }
        return true;
    }

    private static TopicResult alreadyExists(String name) {
        return new TopicResult(name, ErrorCode.TOPIC_ALREADY_EXISTS,
                "A topic with this name already exists. Upper and lower case do not count");
    }
}
