package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** Deletes the messages before an offset in each partition. */
public record DeleteRecordsRequest(List<TopicOffsets> topics) {
    /** Instead of an offset: delete everything. */
    public static final long END = -1;

    public record TopicOffsets(String name, List<PartitionOffset> partitions) {
    }

    public record PartitionOffset(int index, long offset) {
    }

    /** Versions 0 and 1 have the same layout. */
    public static DeleteRecordsRequest read(ByteReader in) {
        int topicCount = in.readArrayLength();
        List<TopicOffsets> topics = new ArrayList<>();
        for (int i = 0; i < topicCount; i++) {
            String name = in.readString();
            int partitionCount = in.readArrayLength();
            List<PartitionOffset> partitions = new ArrayList<>();
            for (int j = 0; j < partitionCount; j++) {
                partitions.add(new PartitionOffset(in.readInt32(), in.readInt64()));
            }
            topics.add(new TopicOffsets(name, partitions));
        }
        in.readInt32(); // timeout: the response is sent when the deletion is complete
        return new DeleteRecordsRequest(topics);
    }
}
