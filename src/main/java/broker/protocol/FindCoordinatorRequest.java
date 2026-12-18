package broker.protocol;

/** Asks which broker manages a consumer group. */
public record FindCoordinatorRequest(String key, byte keyType) {
    public static final byte GROUP = 0;

    public static FindCoordinatorRequest read(ByteReader in, short version) {
        return new FindCoordinatorRequest(in.readString(), version >= 1 ? in.readInt8() : GROUP);
    }
}
