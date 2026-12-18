package broker.protocol;

public record SyncGroupResponse(ErrorCode error, byte[] assignment) {

    public static SyncGroupResponse failed(ErrorCode error) {
        return new SyncGroupResponse(error, new byte[0]);
    }

    public void write(ByteWriter out, short version) {
        if (version >= 1) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        out.writeInt16(error.code());
        out.writeBytes(assignment);
    }
}
