package broker.protocol;

/** @param message the next message of the chosen mechanism */
public record SaslAuthenticateRequest(byte[] message) {

    /** Versions 0 and 1 have the same layout. */
    public static SaslAuthenticateRequest read(ByteReader in) {
        return new SaslAuthenticateRequest(in.readBytes());
    }
}
