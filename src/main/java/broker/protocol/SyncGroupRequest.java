package broker.protocol;

import java.util.HashMap;
import java.util.Map;

/**
 * @param instanceId the fixed name of the member, or null
 * @param assignments what each member gets, by member ID; only the leader sends this
 */
public record SyncGroupRequest(String groupId, int generation, String memberId, String instanceId,
        Map<String, byte[]> assignments) {

    public static SyncGroupRequest read(ByteReader in, short version) {
        String groupId = in.readString();
        int generation = in.readInt32();
        String memberId = in.readString();
        String instanceId = version >= 3 ? in.readNullableString() : null;
        int count = in.readArrayLength();
        Map<String, byte[]> assignments = new HashMap<>();
        for (int i = 0; i < count; i++) {
            assignments.put(in.readString(), in.readBytes());
        }
        return new SyncGroupRequest(groupId, generation, memberId, instanceId, assignments);
    }
}
