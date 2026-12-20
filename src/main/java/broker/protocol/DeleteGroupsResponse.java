package broker.protocol;

import java.util.List;

public record DeleteGroupsResponse(List<GroupResult> groups) {

    public record GroupResult(String id, ErrorCode error) {
    }

    /** Versions 0 and 1 have the same layout. */
    public void write(ByteWriter out) {
        out.writeInt32(0); // throttle time: this broker never throttles
        out.writeInt32(groups.size());
        for (GroupResult group : groups) {
            out.writeString(group.id());
            out.writeInt16(group.error().code());
        }
    }
}
