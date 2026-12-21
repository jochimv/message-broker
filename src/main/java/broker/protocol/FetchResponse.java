package broker.protocol;

import java.util.List;

/** @param error an error of the whole request; only sent from version 7 on */
public record FetchResponse(ErrorCode error, List<TopicResult> topics) {
    private static final int NO_SESSION = 0;
    private static final int NO_PREFERRED_REPLICA = -1;

    public record TopicResult(String name, List<PartitionResult> partitions) {
    }

    /**
     * @param endOffset the offset after the last message, or -1 if it is not known
     * @param stableOffset where the first unfinished transaction starts, or the end offset
     * @param aborted the transactions among the records that the client has to ignore
     */
    public record PartitionResult(int index, ErrorCode error, long endOffset, long stableOffset, long startOffset,
            List<Aborted> aborted, byte[] records) {
    }

    public record Aborted(long producerId, long firstOffset) {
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
                out.writeInt64(partition.stableOffset());
                if (version >= 5) {
                    out.writeInt64(partition.startOffset());
                }
                out.writeInt32(partition.aborted().size());
                for (Aborted transaction : partition.aborted()) {
                    out.writeInt64(transaction.producerId());
                    out.writeInt64(transaction.firstOffset());
                }
                if (version >= 11) {
                    out.writeInt32(NO_PREFERRED_REPLICA);
                }
                out.writeBytes(partition.records());
            }
        }
    }
}
