package broker.protocol;

/** Asks for an ID that lets the producer number its messages. The transactional ID is null without transactions. */
public record InitProducerIdRequest(String transactionalId) {

    /** Versions 0 and 1 have the same layout. */
    public static InitProducerIdRequest read(ByteReader in) {
        InitProducerIdRequest request = new InitProducerIdRequest(in.readNullableString());
        in.readInt32(); // transaction timeout
        return request;
    }
}
