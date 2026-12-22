package broker.protocol;

import java.util.List;

/** The response to AddPartitionsToTxn and TxnOffsetCommit: one error code per partition. */
public record PartitionErrorsResponse(List<TopicResult> topics) {

    public record TopicResult(String name, List<PartitionResult> partitions) {
    }

    public record PartitionResult(int index, ErrorCode error) {
    }

    public void write(ByteWriter out, boolean flexible) {
        out.writeInt32(0); // throttle time: this broker never throttles
        writeLength(out, topics.size(), flexible);
        for (TopicResult topic : topics) {
            if (flexible) {
                out.writeCompactString(topic.name());
            } else {
                out.writeString(topic.name());
            }
            writeLength(out, topic.partitions().size(), flexible);
            for (PartitionResult partition : topic.partitions()) {
                out.writeInt32(partition.index());
                out.writeInt16(partition.error().code());
                endStructure(out, flexible);
            }
            endStructure(out, flexible);
        }
        endStructure(out, flexible);
    }

    private static void writeLength(ByteWriter out, int length, boolean flexible) {
        if (flexible) {
            out.writeCompactArrayLength(length);
        } else {
            out.writeInt32(length);
        }
    }

    private static void endStructure(ByteWriter out, boolean flexible) {
        if (flexible) {
            out.writeEmptyTaggedFields();
        }
    }
}
