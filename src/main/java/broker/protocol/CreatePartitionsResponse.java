package broker.protocol;

import java.util.List;

public record CreatePartitionsResponse(List<TopicResult> topics) {

    /** @param message explains the error, or null */
    public record TopicResult(String name, ErrorCode error, String message) {
    }

    /** Versions 0 and 1 have the same layout. */
    public void write(ByteWriter out) {
        out.writeInt32(0); // throttle time: this broker never throttles
        out.writeInt32(topics.size());
        for (TopicResult topic : topics) {
            out.writeString(topic.name());
            out.writeInt16(topic.error().code());
            out.writeNullableString(topic.message());
        }
    }
}
