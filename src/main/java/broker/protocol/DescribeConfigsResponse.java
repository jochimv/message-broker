package broker.protocol;

import java.util.List;

public record DescribeConfigsResponse(List<Result> results) {
    private static final byte SET_ON_TOPIC = 1;
    private static final byte SET_ON_BROKER = 4;
    private static final byte TYPE_LONG = 5;

    /** @param message explains the error, or null */
    public record Result(ConfigResource resource, ErrorCode error, String message, List<Entry> entries) {
    }

    /** A setting with a number as its value. */
    public record Entry(String name, String value, boolean setOnTopic) {
    }

    public void write(ByteWriter out, short version) {
        out.writeInt32(0); // throttle time: this broker never throttles
        out.writeInt32(results.size());
        for (Result result : results) {
            out.writeInt16(result.error().code());
            out.writeNullableString(result.message());
            result.resource().write(out);
            out.writeInt32(result.entries().size());
            for (Entry entry : result.entries()) {
                out.writeString(entry.name());
                out.writeNullableString(entry.value());
                out.writeBoolean(false); // read-only
                out.writeInt8(entry.setOnTopic() ? SET_ON_TOPIC : SET_ON_BROKER);
                out.writeBoolean(false); // secret
                out.writeInt32(0); // other places the value could come from
                if (version >= 3) {
                    out.writeInt8(TYPE_LONG);
                    out.writeNullableString(null); // documentation
                }
            }
        }
    }
}
