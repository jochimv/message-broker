package broker.protocol;

/** @param mechanism how the client wants to prove who it is */
public record SaslHandshakeRequest(String mechanism) {

    public static SaslHandshakeRequest read(ByteReader in) {
        return new SaslHandshakeRequest(in.readString());
    }
}
