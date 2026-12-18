package broker.protocol;

public record LeaveGroupRequest(String groupId, String memberId) {

    /** Versions 0 to 2 have the same layout. */
    public static LeaveGroupRequest read(ByteReader in) {
        return new LeaveGroupRequest(in.readString(), in.readString());
    }
}
