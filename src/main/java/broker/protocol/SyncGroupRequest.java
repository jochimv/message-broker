package broker.protocol;

import java.util.HashMap;
import java.util.Map;

/** @param assignments what each member gets, by member ID; only the leader sends this */
public record SyncGroupRequest(String groupId, int generation, String memberId, Map<String, byte[]> assignments) {

    /** Versions 0 to 2 have the same layout. */
    public static SyncGroupRequest read(ByteReader in) {
        String groupId = in.readString();
        int generation = in.readInt32();
        String memberId = in.readString();
        int count = in.readArrayLength();
        Map<String, byte[]> assignments = new HashMap<>();
        for (int i = 0; i < count; i++) {
            assignments.put(in.readString(), in.readBytes());
        }
        return new SyncGroupRequest(groupId, generation, memberId, assignments);
    }
}
