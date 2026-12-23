package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** @param instanceId the fixed name of the member, or null */
public record JoinGroupRequest(String groupId, int sessionTimeoutMillis, int rebalanceTimeoutMillis, String memberId,
        String instanceId, String protocolType, List<Protocol> protocols) {

    /** A way to divide partitions that the member supports. Only the members understand the metadata. */
    public record Protocol(String name, byte[] metadata) {
    }

    public static JoinGroupRequest read(ByteReader in, short version) {
        String groupId = in.readString();
        int sessionTimeoutMillis = in.readInt32();
        int rebalanceTimeoutMillis = version >= 1 ? in.readInt32() : sessionTimeoutMillis;
        String memberId = in.readString();
        String instanceId = version >= 5 ? in.readNullableString() : null;
        String protocolType = in.readString();
        int count = in.readArrayLength();
        List<Protocol> protocols = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            protocols.add(new Protocol(in.readString(), in.readBytes()));
        }
        return new JoinGroupRequest(groupId, sessionTimeoutMillis, rebalanceTimeoutMillis, memberId, instanceId,
                protocolType, protocols);
    }
}
