package broker.protocol;

/** What a setting belongs to. */
public record ConfigResource(byte type, String name) {
    public static final byte TOPIC = 2;

    static ConfigResource read(ByteReader in) {
        return new ConfigResource(in.readInt8(), in.readString());
    }

    void write(ByteWriter out) {
        out.writeInt8(type);
        out.writeString(name);
    }
}
