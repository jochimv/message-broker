package broker.protocol;

import java.util.List;

/** @param error a problem with the whole group; then there are no topics */
public record OffsetDeleteResponse(ErrorCode error, List<TopicResult> topics) {

    public record TopicResult(String name, List<PartitionResult> partitions) {
    }

    public record PartitionResult(int index, ErrorCode error) {
    }

    public void write(ByteWriter out) {
        out.writeInt16(error.code());
        out.writeInt32(0); // throttle time: this broker never throttles
        out.writeInt32(topics.size());
        for (TopicResult topic : topics) {
            out.writeString(topic.name());
            out.writeInt32(topic.partitions().size());
            for (PartitionResult partition : topic.partitions()) {
                out.writeInt32(partition.index());
                out.writeInt16(partition.error().code());
            }
        }
    }
}
