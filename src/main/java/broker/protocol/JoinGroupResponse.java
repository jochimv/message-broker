package broker.protocol;

import java.util.List;

/** @param members all members for the leader, and nobody for the others */
public record JoinGroupResponse(ErrorCode error, int generation, String protocol, String leaderId, String memberId,
        List<Member> members) {

    /** @param instanceId the fixed name of the member, or null */
    public record Member(String memberId, String instanceId, byte[] metadata) {
    }

    public static JoinGroupResponse failed(ErrorCode error, String memberId) {
        return new JoinGroupResponse(error, -1, "", "", memberId, List.of());
    }

    public void write(ByteWriter out, short version) {
        if (version >= 2) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        out.writeInt16(error.code());
        out.writeInt32(generation);
        out.writeString(protocol);
        out.writeString(leaderId);
        out.writeString(memberId);
        out.writeInt32(members.size());
        for (Member member : members) {
            out.writeString(member.memberId());
            if (version >= 5) {
                out.writeNullableString(member.instanceId());
            }
            out.writeBytes(member.metadata());
        }
    }
}
