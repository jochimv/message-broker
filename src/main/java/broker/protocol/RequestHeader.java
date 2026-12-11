package broker.protocol;

/**
 * The start of every request header. These fields have the same layout in all header versions, so they can be
 * read before knowing whether the request version is supported. The rest is read by {@link #readClientId}.
 */
public record RequestHeader(short apiKey, short apiVersion, int correlationId) {

    public static RequestHeader read(ByteReader in) {
        return new RequestHeader(in.readInt16(), in.readInt16(), in.readInt32());
    }

    /**
     * Reads the rest of the header. The client ID keeps the old string encoding even in flexible versions;
     * only the tagged fields are added after it.
     */
    public static String readClientId(ByteReader in, boolean flexible) {
        String clientId = in.readNullableString();
        if (flexible) {
            in.skipTaggedFields();
        }
        return clientId;
    }
}
