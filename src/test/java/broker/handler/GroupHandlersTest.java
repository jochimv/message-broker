package broker.handler;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.group.CommittedOffset;
import broker.group.GroupCoordinator;
import broker.group.OffsetStore;
import broker.group.TopicPartition;
import broker.protocol.DeleteGroupsRequest;
import broker.protocol.DescribeGroupsRequest;
import broker.protocol.DescribeGroupsResponse.DescribedGroup;
import broker.protocol.ErrorCode;
import broker.protocol.FindCoordinatorRequest;
import broker.protocol.HeartbeatRequest;
import broker.protocol.JoinGroupRequest;
import broker.protocol.JoinGroupResponse;
import broker.protocol.LeaveGroupRequest;
import broker.protocol.LeaveGroupRequest.Leaving;
import broker.protocol.ListGroupsResponse.ListedGroup;
import broker.protocol.OffsetCommitRequest;
import broker.protocol.OffsetCommitRequest.PartitionCommit;
import broker.protocol.OffsetCommitRequest.TopicCommit;
import broker.protocol.OffsetCommitResponse;
import broker.protocol.OffsetDeleteRequest;
import broker.protocol.OffsetDeleteResponse;
import broker.protocol.OffsetFetchRequest;
import broker.protocol.OffsetFetchRequest.TopicQuery;
import broker.protocol.OffsetFetchResponse.PartitionResult;
import broker.protocol.SyncGroupRequest;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class GroupHandlersTest {
    @TempDir
    Path dir;

    private OffsetStore store;
    private GroupHandler groups;
    private GroupOffsetsHandler offsets;
    private GroupAdminHandler admin;

    @BeforeEach
    void open() throws IOException {
        TopicRegistry topics = TopicRegistry.open(dir);
        topics.create(new Topic("t", 2));
        topics.create(new Topic("other", 1));
        store = OffsetStore.open(dir);
        GroupCoordinator coordinator = new GroupCoordinator();
        groups = new GroupHandler(new BrokerIdentity(0, "h", 9092), coordinator);
        offsets = new GroupOffsetsHandler(topics, coordinator, store);
        admin = new GroupAdminHandler(topics, coordinator, store);
    }

    @AfterEach
    void close() throws IOException {
        store.close();
    }

    @Test
    void thisBrokerManagesEveryGroupAndTransaction() {
        var response = groups.findCoordinator(new FindCoordinatorRequest("g", (byte) 0));
        assertEquals(ErrorCode.NONE, response.error());
        assertEquals("h", response.host());
        assertEquals(9092, response.port());
        assertEquals(response, groups.findCoordinator(new FindCoordinatorRequest("t", (byte) 1)));
        assertEquals(ErrorCode.INVALID_REQUEST,
                groups.findCoordinator(new FindCoordinatorRequest("g", (byte) 2)).error());
    }

    @Test
    void groupsAreShownWhileTheyHaveMembersOrOffsets() {
        assertEquals(List.of(), admin.list().groups());
        assertEquals("Dead", describe("g").state());

        String member = join("g", 6000, "client").memberId();
        assertEquals("CompletingRebalance", describe("g").state());
        groups.sync(new SyncGroupRequest("g", 1, member, null, Map.of(member, new byte[] {1, 2})));
        DescribedGroup stable = describe("g");
        assertEquals("Stable", stable.state());
        assertEquals("consumer", stable.protocolType());
        assertEquals(1, stable.members().size());
        assertEquals(member, stable.members().get(0).id());
        assertEquals("client", stable.members().get(0).clientId());
        assertArrayEquals(new byte[] {1, 2}, stable.members().get(0).assignment());

        commit("offsets-only", -1, "", new PartitionCommit(0, 5, null));
        assertEquals(List.of(new ListedGroup("g", "consumer"), new ListedGroup("offsets-only", "")),
                admin.list().groups());
        assertEquals("Empty", describe("offsets-only").state());

        leave(member);
        assertEquals("Dead", describe("g").state());
        assertEquals(List.of(new ListedGroup("offsets-only", "")), admin.list().groups());
    }

    @Test
    void onlyGroupsWithoutMembersAreDeleted() throws IOException {
        commit("g", -1, "", new PartitionCommit(0, 5, null));
        String member = join("g", 6000, null).memberId();
        assertEquals(ErrorCode.NON_EMPTY_GROUP, delete("g"));
        leave(member);
        assertEquals(ErrorCode.NONE, delete("g"));
        assertEquals(ErrorCode.GROUP_ID_NOT_FOUND, delete("g"));
        assertEquals(ErrorCode.GROUP_ID_NOT_FOUND, delete("missing"));
        assertEquals(List.of(), admin.list().groups());
        store.close();
        store = OffsetStore.open(dir);
        assertEquals(Map.of(), store.findAll("g"));
    }

    private ErrorCode delete(String group) {
        return admin.delete(new DeleteGroupsRequest(List.of(group))).groups().get(0).error();
    }

    @Test
    void offsetsOfUnusedTopicsAreDeleted() throws IOException {
        assertEquals(new OffsetDeleteResponse(ErrorCode.GROUP_ID_NOT_FOUND, List.of()), deleteOffsets("t", 0));
        commit("g", -1, "", new PartitionCommit(0, 5, null), new PartitionCommit(1, 6, null));

        byte[] readsOther = HexFormat.of().parseHex("0000" + "00000001" + "0005" + "6f74686572" + "00000000");
        String member = join("g", readsOther).memberId();
        assertEquals(results("t", ErrorCode.NONE, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION,
                ErrorCode.UNKNOWN_TOPIC_OR_PARTITION), deleteOffsets("t", 0, 2, -1));
        assertEquals(results("other", ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC), deleteOffsets("other", 0));
        assertEquals(results("missing", ErrorCode.UNKNOWN_TOPIC_OR_PARTITION), deleteOffsets("missing", 0));
        leave(member);
        member = join("g", new byte[] {1}).memberId(); // nobody knows what this one reads
        assertEquals(new OffsetDeleteResponse(ErrorCode.NON_EMPTY_GROUP, List.of()), deleteOffsets("t", 1));
        leave(member);

        assertEquals(results("other", ErrorCode.NONE), deleteOffsets("other", 0)); // had no offset anyway
        store.close();
        store = OffsetStore.open(dir);
        assertEquals(Map.of(new TopicPartition("t", 1), new CommittedOffset(6, null)), store.findAll("g"));
        store.delete("g", Set.of(new TopicPartition("t", 1)));
        assertEquals(Set.of(), store.groupIds());
    }

    private OffsetDeleteResponse deleteOffsets(String topic, Integer... partitions) {
        OffsetDeleteResponse response = admin.deleteOffsets(new OffsetDeleteRequest("g",
                List.of(new OffsetDeleteRequest.TopicPartitions(topic, List.of(partitions)))));
        return new OffsetDeleteResponse(response.error(), response.topics().stream()
                .map(result -> new OffsetDeleteResponse.TopicResult(result.name(), result.partitions().stream()
                        .map(partition -> new OffsetDeleteResponse.PartitionResult(0, partition.error())).toList()))
                .toList());
    }

    /** The partition numbers do not matter here, only the order. */
    private static OffsetDeleteResponse results(String topic, ErrorCode... errors) {
        return new OffsetDeleteResponse(ErrorCode.NONE, List.of(new OffsetDeleteResponse.TopicResult(topic,
                Arrays.stream(errors).map(error -> new OffsetDeleteResponse.PartitionResult(0, error)).toList())));
    }

    private ErrorCode leave(String member) {
        return groups.leave(new LeaveGroupRequest("g", List.of(new Leaving(member, null)))).members().get(0).error();
    }

    private DescribedGroup describe(String group) {
        return admin.describe(new DescribeGroupsRequest(List.of(group))).groups().get(0);
    }

    @Test
    void refusesInvalidJoins() {
        assertEquals(ErrorCode.INVALID_GROUP_ID, join("", 6000, null).error());
        assertEquals(ErrorCode.INVALID_SESSION_TIMEOUT, join("g", 999, null).error());
        assertEquals(ErrorCode.INVALID_SESSION_TIMEOUT, join("g", Integer.MAX_VALUE, null).error());
    }

    @Test
    void memberIdStaysShortEnoughToSend() {
        assertTrue(join("g", 6000, "x".repeat(30_000)).memberId().length() < 300);
        assertTrue(join("h", 6000, null).memberId().startsWith("member-"));
    }

    @Test
    void groupsNobodyJoinedHaveNoMembers() {
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, groups.heartbeat(new HeartbeatRequest("g", 1, "m", null)).error());
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, leave("m"));
        assertEquals(ErrorCode.UNKNOWN_MEMBER_ID, groups.sync(new SyncGroupRequest("g", 1, "m", null, Map.of())).error());
    }

    @Test
    void committedOffsetsCanBeFetched() {
        assertEquals(List.of(ErrorCode.NONE, ErrorCode.NONE), commit("g", -1, "",
                new PartitionCommit(0, 5, "note"), new PartitionCommit(1, 6, null)));
        PartitionResult first = new PartitionResult(0, 5, "note", ErrorCode.NONE);
        assertEquals(List.of(first), fetch("g", List.of(new TopicQuery("t", List.of(0)))));
        assertEquals(2, fetch("g", null).size());
        assertEquals(List.of(new PartitionResult(0, -1, "", ErrorCode.NONE)),
                fetch("other", List.of(new TopicQuery("t", List.of(0)))));
        assertEquals(List.of(), offsets.fetch(new OffsetFetchRequest("other", null)).topics());
    }

    @Test
    void invalidPartitionsDoNotAffectTheOthers() {
        assertEquals(List.of(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, ErrorCode.NONE, ErrorCode.OFFSET_METADATA_TOO_LARGE),
                commit("g", -1, "", new PartitionCommit(2, 1, null), new PartitionCommit(0, 7, null),
                        new PartitionCommit(1, 1, "x".repeat(5000))));
        assertEquals(1, fetch("g", null).size());
    }

    @Test
    void onlyMembersCommitWhileAGroupIsActive() {
        JoinGroupResponse member = join("g", 6000, "c");
        groups.sync(new SyncGroupRequest("g", 1, member.memberId(), null, Map.of()));
        assertEquals(List.of(ErrorCode.UNKNOWN_MEMBER_ID), commit("g", -1, "", new PartitionCommit(0, 5, null)));
        assertEquals(List.of(ErrorCode.ILLEGAL_GENERATION),
                commit("g", 9, member.memberId(), new PartitionCommit(0, 5, null)));
        assertEquals(List.of(), offsets.fetch(new OffsetFetchRequest("g", null)).topics());
        assertEquals(List.of(ErrorCode.NONE), commit("g", 1, member.memberId(), new PartitionCommit(0, 5, null)));
    }

    private JoinGroupResponse join(String group, int sessionMillis, String clientId) {
        return join(group, sessionMillis, clientId, new byte[0]);
    }

    private JoinGroupResponse join(String group, byte[] metadata) {
        return join(group, 6000, null, metadata);
    }

    private JoinGroupResponse join(String group, int sessionMillis, String clientId, byte[] metadata) {
        return groups.join(new JoinGroupRequest(group, sessionMillis, 1000, "", null, "consumer",
                List.of(new JoinGroupRequest.Protocol("range", metadata))), clientId, false);
    }

    private List<ErrorCode> commit(String group, int generation, String member, PartitionCommit... partitions) {
        return offsets.commit(new OffsetCommitRequest(group, generation, member, null,
                        List.of(new TopicCommit("t", List.of(partitions)))))
                .topics().get(0).partitions().stream().map(OffsetCommitResponse.PartitionResult::error).toList();
    }

    private List<PartitionResult> fetch(String group, List<TopicQuery> topics) {
        return offsets.fetch(new OffsetFetchRequest(group, topics)).topics().get(0).partitions();
    }
}
