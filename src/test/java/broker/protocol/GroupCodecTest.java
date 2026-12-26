package broker.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.protocol.LeaveGroupRequest.Leaving;
import broker.protocol.OffsetCommitRequest.PartitionCommit;
import broker.protocol.OffsetCommitRequest.TopicCommit;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.jupiter.api.Test;

/** The bytes are written by hand from the protocol documentation. */
class GroupCodecTest {
    private static final String THROTTLE = "00000000 ";
    private static final String GROUP = "0001 67 ";
    private static final String MEMBER = "0001 6d ";
    private static final String NAME = "0001 66 "; // a fixed member name
    private static final String TOPIC = "00000001 0001 74 00000001 00000002 "; // one topic "t", one partition 2

    @Test
    void findCoordinator() {
        assertEquals(new FindCoordinatorRequest("g", (byte) 0), read(GROUP, in -> FindCoordinatorRequest.read(in, (short) 0)));
        for (short version = 1; version <= 2; version++) {
            short v = version;
            assertEquals(new FindCoordinatorRequest("g", (byte) 1), read(GROUP + "01", in -> FindCoordinatorRequest.read(in, v)));
        }
        FindCoordinatorResponse response = new FindCoordinatorResponse(ErrorCode.NONE, null, 0, "h", 9092);
        String node = "00000000 0001 68 00002384";
        assertBytes("0000 " + node, out -> response.write(out, (short) 0));
        assertBytes(THROTTLE + "0000 ffff " + node, out -> response.write(out, (short) 1));
        assertBytes(THROTTLE + "0000 ffff " + node, out -> response.write(out, (short) 2));
    }

    @Test
    void listGroups() {
        ListGroupsResponse response = new ListGroupsResponse(List.of(new ListGroupsResponse.ListedGroup("g", "c")));
        String body = "0000 00000001 " + GROUP + "0001 63";
        assertBytes(body, out -> response.write(out, (short) 0));
        assertBytes(THROTTLE + body, out -> response.write(out, (short) 1));
        assertBytes(THROTTLE + body, out -> response.write(out, (short) 2));
    }

    @Test
    void deleteGroups() {
        assertEquals(new DeleteGroupsRequest(List.of("g")), read("00000001 " + GROUP, DeleteGroupsRequest::read));
        assertBytes(THROTTLE + "00000001 " + GROUP + "0044", new DeleteGroupsResponse(
                List.of(new DeleteGroupsResponse.GroupResult("g", ErrorCode.NON_EMPTY_GROUP)))::write);
    }

    @Test
    void deleteOffsets() {
        assertEquals(new OffsetDeleteRequest("g", List.of(new OffsetDeleteRequest.TopicPartitions("t", List.of(1, 2)))),
                read(GROUP + "00000001 0001 74 00000002 00000001 00000002", OffsetDeleteRequest::read));
        assertBytes("0000 " + THROTTLE + "00000001 0001 74 00000001 00000001 0056", new OffsetDeleteResponse(
                ErrorCode.NONE, List.of(new OffsetDeleteResponse.TopicResult("t",
                        List.of(new OffsetDeleteResponse.PartitionResult(1, ErrorCode.GROUP_SUBSCRIBED_TO_TOPIC)))))::write);
    }

    @Test
    void describeGroups() {
        DescribeGroupsResponse response = new DescribeGroupsResponse(List.of(new DescribeGroupsResponse.DescribedGroup(
                ErrorCode.NONE, "g", "S", "c", "r", List.of(new DescribeGroupsResponse.Member("m", "f", "i", new byte[] {1}, new byte[] {2, 3})))));
        for (short version = 0; version <= 4; version++) {
            short v = version;
            assertEquals(new DescribeGroupsRequest(List.of("g")), read("00000001 " + GROUP + (v >= 3 ? "01" : ""),
                    in -> DescribeGroupsRequest.read(in, v)));
            assertBytes((v >= 1 ? THROTTLE : "") + "00000001 0000 " + GROUP + "0001 53 0001 63 0001 72 00000001 "
                    + MEMBER + (v >= 4 ? "0001 66 " : "") + "0001 69 0000 00000001 01 00000002 0203"
                    + (v >= 3 ? "80000000" : ""), out -> response.write(out, v));
        }
    }

    @Test
    void joinGroup() {
        String end = "0001 63 00000001 0001 72 00000002 aabb";
        for (short version = 0; version <= 5; version++) {
            short v = version;
            JoinGroupRequest request = read(GROUP + "00001770 " + (v >= 1 ? "00002710 " : "") + MEMBER
                    + (v >= 5 ? NAME : "") + end,
                    in -> JoinGroupRequest.read(in, v));
            assertEquals("g", request.groupId());
            assertEquals(6000, request.sessionTimeoutMillis());
            assertEquals(v >= 1 ? 10_000 : 6000, request.rebalanceTimeoutMillis());
            assertEquals("m", request.memberId());
            assertEquals(v >= 5 ? "f" : null, request.instanceId());
            assertEquals("c", request.protocolType());
            assertEquals("r", request.protocols().get(0).name());
            assertArrayEquals(Hex.bytes("aabb"), request.protocols().get(0).metadata());

            JoinGroupResponse response = new JoinGroupResponse(ErrorCode.NONE, 3, "r", "l", "m",
                    List.of(new JoinGroupResponse.Member("m", "f", Hex.bytes("cc"))));
            assertBytes((v >= 2 ? THROTTLE : "") + "0000 00000003 0001 72 0001 6c 0001 6d 00000001 0001 6d "
                            + (v >= 5 ? NAME : "") + "00000001 cc",
                    out -> response.write(out, v));
        }
    }

    @Test
    void syncGroup() {
        String assignments = "00000001 0001 6d 00000002 aabb";
        SyncGroupRequest request = read(GROUP + "00000003 " + MEMBER + assignments,
                in -> SyncGroupRequest.read(in, (short) 2));
        assertNull(request.instanceId());
        request = read(GROUP + "00000003 " + MEMBER + NAME + assignments, in -> SyncGroupRequest.read(in, (short) 3));
        assertEquals("f", request.instanceId());
        assertEquals("g", request.groupId());
        assertEquals(3, request.generation());
        assertEquals("m", request.memberId());
        assertArrayEquals(Hex.bytes("aabb"), request.assignments().get("m"));

        SyncGroupResponse response = new SyncGroupResponse(ErrorCode.REBALANCE_IN_PROGRESS, Hex.bytes("aa"));
        assertBytes("001b 00000001 aa", out -> response.write(out, (short) 0));
        assertBytes(THROTTLE + "001b 00000001 aa", out -> response.write(out, (short) 1));
        assertBytes(THROTTLE + "001b 00000001 aa", out -> response.write(out, (short) 2));
    }

    @Test
    void heartbeat() {
        assertEquals(new HeartbeatRequest("g", 3, "m", null),
                read(GROUP + "00000003 " + MEMBER, in -> HeartbeatRequest.read(in, (short) 2)));
        assertEquals(new HeartbeatRequest("g", 3, "m", "f"),
                read(GROUP + "00000003 " + MEMBER + NAME, in -> HeartbeatRequest.read(in, (short) 3)));
        ErrorOnlyResponse response = new ErrorOnlyResponse(ErrorCode.UNKNOWN_MEMBER_ID);
        assertBytes("0019", out -> response.write(out, (short) 0));
        assertBytes(THROTTLE + "0019", out -> response.write(out, (short) 1));
        assertBytes(THROTTLE + "0019", out -> response.write(out, (short) 2));
    }

    @Test
    void leaveGroup() {
        Leaving unnamed = new Leaving("m", null);
        Leaving named = new Leaving("", "f");
        assertEquals(new LeaveGroupRequest("g", List.of(unnamed)),
                read(GROUP + MEMBER, in -> LeaveGroupRequest.read(in, (short) 2)));
        assertEquals(new LeaveGroupRequest("g", List.of(unnamed, named)), read(
                GROUP + "00000002 " + MEMBER + "ffff 0000 " + NAME, in -> LeaveGroupRequest.read(in, (short) 3)));

        LeaveGroupResponse one = new LeaveGroupResponse(
                List.of(new LeaveGroupResponse.Result(unnamed, ErrorCode.UNKNOWN_MEMBER_ID)));
        assertBytes("0019", out -> one.write(out, (short) 0));
        assertBytes(THROTTLE + "0019", out -> one.write(out, (short) 2));
        LeaveGroupResponse two = new LeaveGroupResponse(
                List.of(new LeaveGroupResponse.Result(unnamed, ErrorCode.UNKNOWN_MEMBER_ID),
                        new LeaveGroupResponse.Result(named, ErrorCode.NONE)));
        assertBytes(THROTTLE + "0000 00000002 " + MEMBER + "ffff 0019 0000 " + NAME + "0000",
                out -> two.write(out, (short) 3));
    }

    @Test
    void offsetCommit() {
        String start = GROUP + "00000003 " + MEMBER;
        String offset = "0000000000000009 ";
        String metadata = "0001 6e";
        for (short version = 2; version <= 7; version++) {
            short v = version;
            OffsetCommitRequest expected = new OffsetCommitRequest("g", 3, "m", v >= 7 ? "f" : null,
                    List.of(new TopicCommit("t", List.of(new PartitionCommit(2, 9, "n")))));
            String hex = start + (v >= 7 ? NAME : "") + (v <= 4 ? "ffffffffffffffff " : "") + TOPIC + offset
                    + (v >= 6 ? "00000000 " : "") + metadata;
            assertEquals(expected, read(hex, in -> OffsetCommitRequest.read(in, v)));

            OffsetCommitResponse response = new OffsetCommitResponse(List.of(new OffsetCommitResponse.TopicResult("t",
                    List.of(new OffsetCommitResponse.PartitionResult(2, ErrorCode.ILLEGAL_GENERATION)))));
            assertBytes((v >= 3 ? THROTTLE : "") + TOPIC + "0016", out -> response.write(out, v));
        }
    }

    @Test
    void offsetFetch() {
        for (short version = 1; version <= 5; version++) {
            short v = version;
            assertEquals(new OffsetFetchRequest("g", List.of(new OffsetFetchRequest.TopicQuery("t", List.of(2)))),
                    read(GROUP + TOPIC, in -> OffsetFetchRequest.read(in, v)));

            OffsetFetchResponse response = new OffsetFetchResponse(ErrorCode.NONE,
                    List.of(new OffsetFetchResponse.TopicResult("t",
                            List.of(new OffsetFetchResponse.PartitionResult(2, 9, "n", ErrorCode.NONE)))));
            assertBytes((v >= 3 ? THROTTLE : "") + TOPIC + "0000000000000009 " + (v >= 5 ? "ffffffff " : "")
                    + "0001 6e 0000 " + (v >= 2 ? "0000" : ""), out -> response.write(out, v));
        }
        assertNull(read(GROUP + "ffffffff", in -> OffsetFetchRequest.read(in, (short) 2)).topics());
        assertThrows(ProtocolException.class,
                () -> read(GROUP + "ffffffff", in -> OffsetFetchRequest.read(in, (short) 1)));
    }

    private static <T> T read(String hex, Function<ByteReader, T> reader) {
        ByteReader in = Hex.reader(hex);
        T request = reader.apply(in);
        in.expectEnd();
        return request;
    }

    private static void assertBytes(String hex, Consumer<ByteWriter> writer) {
        assertEquals(Hex.compact(hex), Hex.written(writer));
    }
}
