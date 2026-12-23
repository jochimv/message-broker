package broker.protocol;

/** A response with nothing but an error code, for example to Heartbeat. */
public record ErrorOnlyResponse(ErrorCode error) {

    public void write(ByteWriter out, short version) {
        if (version >= 1) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        out.writeInt16(error.code());
    }
}
