package broker.protocol;

/** Asks which broker manages a consumer group or the transactions of a program. */
public record FindCoordinatorRequest(String key, byte keyType) {
    public static final byte GROUP = 0;
    public static final byte TRANSACTION = 1;

    public static FindCoordinatorRequest read(ByteReader in, short version) {
        return new FindCoordinatorRequest(in.readString(), version >= 1 ? in.readInt8() : GROUP);
    }
}
