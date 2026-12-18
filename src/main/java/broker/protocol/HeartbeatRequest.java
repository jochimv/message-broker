package broker.protocol;

public record HeartbeatRequest(String groupId, int generation, String memberId) {

    /** Versions 0 to 2 have the same layout. */
    public static HeartbeatRequest read(ByteReader in) {
        return new HeartbeatRequest(in.readString(), in.readInt32(), in.readString());
    }
}
