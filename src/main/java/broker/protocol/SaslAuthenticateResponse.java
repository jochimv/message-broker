package broker.protocol;

/** @param errorMessage null without an error */
public record SaslAuthenticateResponse(ErrorCode error, String errorMessage, byte[] message) {

    public void write(ByteWriter out, short version) {
        out.writeInt16(error.code());
        out.writeNullableString(errorMessage);
        out.writeBytes(message);
        if (version >= 1) {
            out.writeInt64(0); // the login does not expire
        }
    }
}
