package broker.protocol;

import java.util.List;

public record ListGroupsResponse(List<ListedGroup> groups) {

    public record ListedGroup(String id, String protocolType) {
    }

    public void write(ByteWriter out, short version) {
        if (version >= 1) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        out.writeInt16(ErrorCode.NONE.code());
        out.writeInt32(groups.size());
        for (ListedGroup group : groups) {
            out.writeString(group.id());
            out.writeString(group.protocolType());
        }
    }
}
