package broker.protocol;

import java.util.List;

/** @param error an error of the whole request; only sent from version 2 on */
public record OffsetFetchResponse(ErrorCode error, List<TopicResult> topics) {
    private static final int UNKNOWN_LEADER_EPOCH = -1;

    public record TopicResult(String name, List<PartitionResult> partitions) {
    }

    /** @param offset the committed offset, or -1 if there is none */
    public record PartitionResult(int index, long offset, String metadata, ErrorCode error) {
    }

    public void write(ByteWriter out, short version) {
        if (version >= 3) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        out.writeInt32(topics.size());
        for (TopicResult topic : topics) {
            out.writeString(topic.name());
            out.writeInt32(topic.partitions().size());
            for (PartitionResult partition : topic.partitions()) {
                out.writeInt32(partition.index());
                out.writeInt64(partition.offset());
                if (version >= 5) {
                    out.writeInt32(UNKNOWN_LEADER_EPOCH);
                }
                out.writeNullableString(partition.metadata());
                out.writeInt16(partition.error().code());
            }
        }
        if (version >= 2) {
            out.writeInt16(error.code());
        }
    }
}
