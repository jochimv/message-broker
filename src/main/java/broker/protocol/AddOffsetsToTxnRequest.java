package broker.protocol;

/** Announces that a transaction is going to commit offsets of a consumer group. */
public record AddOffsetsToTxnRequest(String transactionalId, long producerId, short producerEpoch, String groupId) {

    /** Versions 0 to 2 have the same layout. */
    public static AddOffsetsToTxnRequest read(ByteReader in) {
        return new AddOffsetsToTxnRequest(in.readString(), in.readInt64(), in.readInt16(), in.readString());
    }
}
