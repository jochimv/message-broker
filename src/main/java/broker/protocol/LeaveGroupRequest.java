package broker.protocol;

import java.util.ArrayList;
import java.util.List;

public record LeaveGroupRequest(String groupId, List<Leaving> members) {
    /** From this version on, several members can leave at once. */
    static final short FIRST_VERSION_WITH_LIST = 3;

    /**
     * @param memberId can be empty if the member has a fixed name
     * @param instanceId the fixed name, or null
     */
    public record Leaving(String memberId, String instanceId) {
    }

    public static LeaveGroupRequest read(ByteReader in, short version) {
        String groupId = in.readString();
        if (version < FIRST_VERSION_WITH_LIST) {
            return new LeaveGroupRequest(groupId, List.of(new Leaving(in.readString(), null)));
        }
        int count = in.readArrayLength();
        List<Leaving> members = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            members.add(new Leaving(in.readString(), in.readNullableString()));
        }
        return new LeaveGroupRequest(groupId, members);
    }
}
