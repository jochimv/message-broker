package broker.protocol;

import java.util.List;

public record DescribeGroupsResponse(List<DescribedGroup> groups) {
    private static final int NO_PERMISSIONS = Integer.MIN_VALUE;

    public record DescribedGroup(ErrorCode error, String id, String state, String protocolType,
            String protocol, List<Member> members) {
    }

    public record Member(String id, String instanceId, String clientId, byte[] metadata, byte[] assignment) {
    }

    public void write(ByteWriter out, short version) {
        if (version >= 1) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        out.writeInt32(groups.size());
        for (DescribedGroup group : groups) {
            out.writeInt16(group.error().code());
            out.writeString(group.id());
            out.writeString(group.state());
            out.writeString(group.protocolType());
            out.writeString(group.protocol());
            out.writeInt32(group.members().size());
            for (Member member : group.members()) {
                out.writeString(member.id());
                if (version >= 4) {
                    out.writeNullableString(member.instanceId());
                }
                out.writeString(member.clientId());
                out.writeString(""); // client host: not recorded
                out.writeBytes(member.metadata());
                out.writeBytes(member.assignment());
            }
            if (version >= 3) {
                out.writeInt32(NO_PERMISSIONS);
            }
        }
    }
}
