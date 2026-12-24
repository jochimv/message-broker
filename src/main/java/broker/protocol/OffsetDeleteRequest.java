package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** Asks to forget what a consumer group committed for some partitions. */
public record OffsetDeleteRequest(String group, List<TopicPartitions> topics) {

    public record TopicPartitions(String name, List<Integer> partitions) {
    }

    public static OffsetDeleteRequest read(ByteReader in) {
        String group = in.readString();
        int topicCount = in.readArrayLength();
        List<TopicPartitions> topics = new ArrayList<>();
        for (int i = 0; i < topicCount; i++) {
            String name = in.readString();
            int partitionCount = in.readArrayLength();
            List<Integer> partitions = new ArrayList<>();
            for (int j = 0; j < partitionCount; j++) {
                partitions.add(in.readInt32());
            }
            topics.add(new TopicPartitions(name, partitions));
        }
        return new OffsetDeleteRequest(group, topics);
    }
}
