package broker.protocol;

import java.util.List;

public record ProduceResponse(List<TopicResult> topics) {
    private static final long NO_TIMESTAMP = -1;

    public record TopicResult(String name, List<PartitionResult> partitions) {
    }

    /** @param message explains the error, or null */
    public record PartitionResult(int index, ErrorCode error, long baseOffset, long logStartOffset, String message) {
    }

    public void write(ByteWriter out, short version) {
        out.writeInt32(topics.size());
        for (TopicResult topic : topics) {
            out.writeString(topic.name());
            out.writeInt32(topic.partitions().size());
            for (PartitionResult partition : topic.partitions()) {
                out.writeInt32(partition.index());
                out.writeInt16(partition.error().code());
                out.writeInt64(partition.baseOffset());
                out.writeInt64(NO_TIMESTAMP); // log append time: messages keep the producer's timestamp
                if (version >= 5) {
                    out.writeInt64(partition.logStartOffset());
                }
                if (version >= 8) {
                    out.writeInt32(0); // errors of single records: a batch is stored or refused as a whole
                    out.writeNullableString(partition.message());
                }
            }
        }
        out.writeInt32(0); // throttle time: this broker never throttles
    }
}
