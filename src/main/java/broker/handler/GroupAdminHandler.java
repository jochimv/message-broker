package broker.handler;

import broker.group.Group;
import broker.group.GroupCoordinator;
import broker.group.OffsetStore;
import broker.group.TopicPartition;
import broker.protocol.DeleteGroupsRequest;
import broker.protocol.DeleteGroupsResponse;
import broker.protocol.DeleteGroupsResponse.GroupResult;
import broker.protocol.DescribeGroupsRequest;
import broker.protocol.DescribeGroupsResponse;
import broker.protocol.DescribeGroupsResponse.DescribedGroup;
import broker.protocol.DescribeGroupsResponse.Member;
import broker.protocol.ErrorCode;
import broker.protocol.ListGroupsResponse;
import broker.protocol.ListGroupsResponse.ListedGroup;
import broker.protocol.OffsetDeleteRequest;
import broker.protocol.OffsetDeleteRequest.TopicPartitions;
import broker.protocol.OffsetDeleteResponse;
import broker.protocol.OffsetDeleteResponse.PartitionResult;
import broker.protocol.OffsetDeleteResponse.TopicResult;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import broker.util.LogText;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/** Shows and deletes consumer groups. A group exists while it has members or committed offsets. */
public final class GroupAdminHandler {
    private static final Logger LOG = System.getLogger(GroupAdminHandler.class.getName());
    private static final String NOT_FOUND = "Dead"; // what clients expect for a group that does not exist

    private final TopicRegistry topics;
    private final GroupCoordinator groups;
    private final OffsetStore offsets;

    public GroupAdminHandler(TopicRegistry topics, GroupCoordinator groups, OffsetStore offsets) {
        this.topics = topics;
        this.groups = groups;
        this.offsets = offsets;
    }

    public ListGroupsResponse list() {
        Set<String> withOffsets = offsets.groupIds();
        Set<String> ids = new TreeSet<>(withOffsets);
        ids.addAll(groups.ids());
        List<ListedGroup> listed = new ArrayList<>();
        for (String id : ids) {
            Group.Description group = describe(id);
            if (!group.members().isEmpty() || withOffsets.contains(id)) {
                listed.add(new ListedGroup(id, group.protocolType()));
            }
        }
        return new ListGroupsResponse(listed);
    }

    public DescribeGroupsResponse describe(DescribeGroupsRequest request) {
        return new DescribeGroupsResponse(request.groups().stream().distinct().map(id -> {
            Group.Description group = describe(id);
            boolean exists = !group.members().isEmpty() || !offsets.findAll(id).isEmpty();
            return new DescribedGroup(ErrorCode.NONE, id, exists ? group.state() : NOT_FOUND, group.protocolType(),
                    group.protocol(),
                    group.members().stream()
                            .map(member -> new Member(member.id(), member.instanceId(), member.clientId(),
                                    member.metadata(), member.assignment()))
                            .toList());
        }).toList());
    }

    /** Only groups without members can be deleted. */
    public DeleteGroupsResponse delete(DeleteGroupsRequest request) {
        return new DeleteGroupsResponse(request.groups().stream()
                .map(id -> new GroupResult(id, delete(id)))
                .toList());
    }

    private ErrorCode delete(String id) {
        if (!describe(id).members().isEmpty()) {
            return ErrorCode.NON_EMPTY_GROUP;
        }
        if (offsets.findAll(id).isEmpty()) {
            return ErrorCode.GROUP_ID_NOT_FOUND;
        }
        try {
            return groups.use(id, group -> group.ifEmpty(() -> offsets.deleteGroup(id)));
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot delete group " + LogText.of(id), e);
            return ErrorCode.STORAGE_ERROR;
        }
    }

    /** Offsets of topics that members of the group are reading are kept, because they would commit them again. */
    public OffsetDeleteResponse deleteOffsets(OffsetDeleteRequest request) {
        String id = request.group();
        if (describe(id).members().isEmpty() && offsets.findAll(id).isEmpty()) {
            return new OffsetDeleteResponse(ErrorCode.GROUP_ID_NOT_FOUND, List.of());
        }
        List<TopicResult> results = new ArrayList<>();
        try {
            ErrorCode error = groups.use(id, group -> group.withTopics(inUse -> {
                Set<TopicPartition> deleted = new HashSet<>();
                for (TopicPartitions topic : request.topics()) {
                    List<PartitionResult> partitions = new ArrayList<>();
                    for (int index : topic.partitions()) {
                        ErrorCode problem = findProblem(topic.name(), index, inUse);
                        partitions.add(new PartitionResult(index, problem));
                        if (problem == ErrorCode.NONE) {
                            deleted.add(new TopicPartition(topic.name(), index));
                        }
                    }
                    results.add(new TopicResult(topic.name(), partitions));
                }
                offsets.delete(id, deleted);
            }));
            return new OffsetDeleteResponse(error, results);
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot delete offsets of group " + LogText.of(id), e);
            return new OffsetDeleteResponse(ErrorCode.STORAGE_ERROR, List.of());
        }
    }

    private ErrorCode findProblem(String topicName, int partition, Set<String> inUse) {
        Topic topic = topics.find(topicName);
        if (topic == null || partition < 0 || partition >= topic.partitionCount()) {
            return ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
        }
        return inUse.contains(topicName) ? ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC : ErrorCode.NONE;
    }

    private Group.Description describe(String id) {
        Group group = groups.find(id);
        return group == null ? Group.Description.EMPTY : group.describe();
    }
}
