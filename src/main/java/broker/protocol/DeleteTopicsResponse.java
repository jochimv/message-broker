package broker.protocol;

import java.util.List;

public record DeleteTopicsResponse(List<TopicResult> topics) {

    public record TopicResult(String name, ErrorCode error) {
    }

    /** Versions 1 to 3 have the same layout. */
    public void write(ByteWriter out) {
        out.writeInt32(0); // throttle time: this broker never throttles
        out.writeInt32(topics.size());
        for (TopicResult topic : topics) {
            out.writeString(topic.name());
            out.writeInt16(topic.error().code());
        }
    }
}
