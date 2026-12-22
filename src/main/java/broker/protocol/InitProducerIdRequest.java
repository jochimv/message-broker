package broker.protocol;

/**
 * Asks for an ID that lets the producer number its messages.
 *
 * @param transactionalId null without transactions
 * @param timeoutMillis how long a transaction may take
 */
public record InitProducerIdRequest(String transactionalId, int timeoutMillis) {

    /** Versions 0 and 1 have the same layout. */
    public static InitProducerIdRequest read(ByteReader in) {
        return new InitProducerIdRequest(in.readNullableString(), in.readInt32());
    }
}
