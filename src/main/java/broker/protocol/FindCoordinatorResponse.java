package broker.protocol;

public record FindCoordinatorResponse(ErrorCode error, String message, int nodeId, String host, int port) {

    public void write(ByteWriter out, short version) {
        if (version >= 1) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        out.writeInt16(error.code());
        if (version >= 1) {
            out.writeNullableString(message);
        }
        out.writeInt32(nodeId);
        out.writeString(host);
        out.writeInt32(port);
    }
}
