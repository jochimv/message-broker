package broker.protocol;

import java.util.List;

/** @param error an error of the whole request; only sent from version 7 on */
public record FetchResponse(ErrorCode error, List<TopicResult> topics) {
    private static final int NO_SESSION = 0;
    private static final int NO_PREFERRED_REPLICA = -1;

    public record TopicResult(String name, List<PartitionResult> partitions) {
    }

    /** @param endOffset the offset after the last message, or -1 if it is not known */
    public record PartitionResult(int index, ErrorCode error, long endOffset, long startOffset, byte[] records) {
    }

    public void write(ByteWriter out, short version) {
        out.writeInt32(0); // throttle time: this broker never throttles
        if (version >= 7) {
            out.writeInt16(error.code());
            out.writeInt32(NO_SESSION);
        }
        out.writeInt32(topics.size());
        for (TopicResult topic : topics) {
            out.writeString(topic.name());
            out.writeInt32(topic.partitions().size());
            for (PartitionResult partition : topic.partitions()) {
                out.writeInt32(partition.index());
                out.writeInt16(partition.error().code());
                out.writeInt64(partition.endOffset()); // high watermark
                out.writeInt64(partition.endOffset()); // last stable offset: the same without transactions
                if (version >= 5) {
                    out.writeInt64(partition.startOffset());
                }
                out.writeInt32(0); // aborted transactions
                if (version >= 11) {
                    out.writeInt32(NO_PREFERRED_REPLICA);
                }
                out.writeBytes(partition.records());
            }
        }
    }
}
