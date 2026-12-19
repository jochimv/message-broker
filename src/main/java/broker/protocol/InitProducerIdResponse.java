package broker.protocol;

public record InitProducerIdResponse(ErrorCode error, long producerId, short producerEpoch) {

    /** Versions 0 and 1 have the same layout. */
    public void write(ByteWriter out) {
        out.writeInt32(0); // throttle time: this broker never throttles
        out.writeInt16(error.code());
        out.writeInt64(producerId);
        out.writeInt16(producerEpoch);
    }
}
