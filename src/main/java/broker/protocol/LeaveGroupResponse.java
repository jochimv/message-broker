package broker.protocol;

import broker.protocol.LeaveGroupRequest.Leaving;
import java.util.List;

/** @param members one result for each member in the request */
public record LeaveGroupResponse(List<Result> members) {

    public record Result(Leaving member, ErrorCode error) {
    }

    public void write(ByteWriter out, short version) {
        if (version >= 1) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        if (version < LeaveGroupRequest.FIRST_VERSION_WITH_LIST) {
            out.writeInt16(members.get(0).error().code());
            return;
        }
        out.writeInt16(ErrorCode.NONE.code());
        out.writeInt32(members.size());
        for (Result result : members) {
            out.writeString(result.member().memberId());
            out.writeNullableString(result.member().instanceId());
            out.writeInt16(result.error().code());
        }
    }
}
