package broker.handler;

import broker.group.CommittedOffset;
import broker.group.GroupCoordinator;
import broker.group.OffsetStore;
import broker.group.OffsetsFullException;
import broker.group.TopicPartition;
import broker.protocol.ErrorCode;
import broker.protocol.OffsetCommitRequest;
import broker.protocol.OffsetCommitRequest.PartitionCommit;
import broker.protocol.OffsetCommitRequest.TopicCommit;
import broker.protocol.OffsetCommitResponse;
import broker.protocol.OffsetFetchRequest;
import broker.protocol.OffsetFetchResponse;
import broker.protocol.OffsetFetchResponse.PartitionResult;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import broker.util.LogText;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Remembers how far each consumer group has read. */
public final class GroupOffsetsHandler {
    private static final Logger LOG = System.getLogger(GroupOffsetsHandler.class.getName());
    private static final int MAX_METADATA_CHARACTERS = 4096;
    private static final long NO_OFFSET = -1;

    private final TopicRegistry topics;
    private final GroupCoordinator groups;
    private final OffsetStore offsets;

    public GroupOffsetsHandler(TopicRegistry topics, GroupCoordinator groups, OffsetStore offsets) {
        this.topics = topics;
        this.groups = groups;
        this.offsets = offsets;
    }

    /** Partitions that do not exist are refused on their own. The rest is stored together or not at all. */
    public OffsetCommitResponse commit(OffsetCommitRequest request) {
        Map<TopicPartition, CommittedOffset> valid = new HashMap<>();
        for (TopicCommit topic : request.topics()) {
            for (PartitionCommit partition : topic.partitions()) {
                if (check(topic.name(), partition) == ErrorCode.NONE) {
                    valid.put(new TopicPartition(topic.name(), partition.index()),
                            new CommittedOffset(partition.offset(), partition.metadata()));
                }
            }
        }
        ErrorCode common = store(request, valid);
        List<OffsetCommitResponse.TopicResult> results = new ArrayList<>();
        for (TopicCommit topic : request.topics()) {
            results.add(new OffsetCommitResponse.TopicResult(topic.name(), topic.partitions().stream()
                    .map(partition -> {
                        ErrorCode own = check(topic.name(), partition);
                        return new OffsetCommitResponse.PartitionResult(partition.index(),
                                own == ErrorCode.NONE ? common : own);
                    })
                    .toList()));
        }
        return new OffsetCommitResponse(results);
    }

    private ErrorCode store(OffsetCommitRequest request, Map<TopicPartition, CommittedOffset> valid) {
        if (request.groupId().isEmpty()) {
            return ErrorCode.INVALID_GROUP_ID;
        }
        try {
            return groups.use(request.groupId(), group -> group.commit(request.generation(), request.memberId(),
                    request.instanceId(), () -> {
                        offsets.commit(request.groupId(), valid);
                        forgetDeletedTopics(topics, offsets, valid.keySet());
                    }));
        } catch (OffsetsFullException e) {
            return ErrorCode.COORDINATOR_NOT_AVAILABLE; // clients try again
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot store the offsets of group " + LogText.of(request.groupId()), e);
            return ErrorCode.STORAGE_ERROR;
        }
    }

    /** Has to be called after storing offsets for topics that existed a moment ago. */
    static void forgetDeletedTopics(TopicRegistry topics, OffsetStore offsets, Set<TopicPartition> stored)
            throws IOException {
        for (String topic : stored.stream().map(TopicPartition::topic).collect(Collectors.toSet())) {
            if (topics.find(topic) == null) {
                // Deleted since the check, so the deletion may not have seen these offsets.
                offsets.deleteTopic(topic);
            }
        }
    }

    private ErrorCode check(String topicName, PartitionCommit partition) {
        Topic topic = topics.find(topicName);
        if (topic == null || partition.index() < 0 || partition.index() >= topic.partitionCount()) {
            return ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
        }
        if (partition.metadata() != null && partition.metadata().length() > MAX_METADATA_CHARACTERS) {
            return ErrorCode.OFFSET_METADATA_TOO_LARGE;
        }
        return ErrorCode.NONE;
    }

    public OffsetFetchResponse fetch(OffsetFetchRequest request) {
        List<OffsetFetchResponse.TopicResult> results = new ArrayList<>();
        if (request.topics() == null) {
            Map<String, List<PartitionResult>> byTopic = new TreeMap<>();
            offsets.findAll(request.groupId()).forEach((partition, committed) ->
                    byTopic.computeIfAbsent(partition.topic(), t -> new ArrayList<>())
                            .add(describe(partition.partition(), committed)));
            byTopic.forEach((name, partitions) ->
                    results.add(new OffsetFetchResponse.TopicResult(name, partitions)));
        } else {
            for (OffsetFetchRequest.TopicQuery topic : request.topics()) {
                results.add(new OffsetFetchResponse.TopicResult(topic.name(), topic.partitions().stream()
                        .map(index -> describe(index,
                                offsets.find(request.groupId(), new TopicPartition(topic.name(), index))))
                        .toList()));
            }
        }
        return new OffsetFetchResponse(ErrorCode.NONE, results);
    }

    private static PartitionResult describe(int index, CommittedOffset committed) {
        return committed == null
                ? new PartitionResult(index, NO_OFFSET, "", ErrorCode.NONE)
                : new PartitionResult(index, committed.offset(), committed.metadata(), ErrorCode.NONE);
    }
}
