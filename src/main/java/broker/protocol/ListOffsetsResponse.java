package broker.protocol;

import java.util.List;

public record ListOffsetsResponse(List<TopicResult> topics) {

    public record TopicResult(String name, List<PartitionResult> partitions) {
    }

    /** Timestamp, offset and leader epoch are -1 if they are not known. */
    public record PartitionResult(int index, ErrorCode error, long timestamp, long offset, int leaderEpoch) {
    }

    public void write(ByteWriter out, short version) {
        if (version >= 2) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        out.writeInt32(topics.size());
        for (TopicResult topic : topics) {
            out.writeString(topic.name());
            out.writeInt32(topic.partitions().size());
            for (PartitionResult partition : topic.partitions()) {
                out.writeInt32(partition.index());
                out.writeInt16(partition.error().code());
                out.writeInt64(partition.timestamp());
                out.writeInt64(partition.offset());
                if (version >= 4) {
                    out.writeInt32(partition.leaderEpoch());
                }
            }
        }
    }
}
