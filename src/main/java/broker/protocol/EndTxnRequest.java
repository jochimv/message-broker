package broker.protocol;

public record EndTxnRequest(String transactionalId, long producerId, short producerEpoch, boolean commit) {

    /** Versions 0 to 2 have the same layout. */
    public static EndTxnRequest read(ByteReader in) {
        return new EndTxnRequest(in.readString(), in.readInt64(), in.readInt16(), in.readBoolean());
    }
}
