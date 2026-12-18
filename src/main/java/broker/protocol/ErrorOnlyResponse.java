package broker.protocol;

/** The response to Heartbeat and LeaveGroup, versions 0 to 2. */
public record ErrorOnlyResponse(ErrorCode error) {

    public void write(ByteWriter out, short version) {
        if (version >= 1) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        out.writeInt16(error.code());
    }
}
