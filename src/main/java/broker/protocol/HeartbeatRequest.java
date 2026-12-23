package broker.protocol;

/** @param instanceId the fixed name of the member, or null */
public record HeartbeatRequest(String groupId, int generation, String memberId, String instanceId) {

    public static HeartbeatRequest read(ByteReader in, short version) {
        return new HeartbeatRequest(in.readString(), in.readInt32(), in.readString(),
                version >= 3 ? in.readNullableString() : null);
    }
}
