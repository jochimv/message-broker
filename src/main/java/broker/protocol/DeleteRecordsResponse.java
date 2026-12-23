package broker.protocol;

import java.util.List;

public record DeleteRecordsResponse(List<TopicResult> topics) {

    public record TopicResult(String name, List<PartitionResult> partitions) {
    }

    /** @param startOffset the first offset that is left, or -1 after an error */
    public record PartitionResult(int index, long startOffset, ErrorCode error) {
    }

    /** Versions 0 and 1 have the same layout. */
    public void write(ByteWriter out) {
        out.writeInt32(0); // throttle time: this broker never throttles
        out.writeInt32(topics.size());
        for (TopicResult topic : topics) {
            out.writeString(topic.name());
            out.writeInt32(topic.partitions().size());
            for (PartitionResult partition : topic.partitions()) {
                out.writeInt32(partition.index());
                out.writeInt64(partition.startOffset());
                out.writeInt16(partition.error().code());
            }
        }
    }
}
