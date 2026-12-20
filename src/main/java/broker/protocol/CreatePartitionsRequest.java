package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** Asks for more partitions, or with validateOnly just to check whether that is possible. */
public record CreatePartitionsRequest(List<TopicPartitions> topics, boolean validateOnly) {

    /**
     * @param count the new total number of partitions
     * @param assignments the brokers of each new partition, or null to let the broker decide
     */
    public record TopicPartitions(String name, int count, List<List<Integer>> assignments) {
    }

    /** Versions 0 and 1 have the same layout. */
    public static CreatePartitionsRequest read(ByteReader in) {
        int topicCount = in.readArrayLength();
        List<TopicPartitions> topics = new ArrayList<>();
        for (int i = 0; i < topicCount; i++) {
            topics.add(new TopicPartitions(in.readString(), in.readInt32(), readAssignments(in)));
        }
        in.readInt32(); // timeout: the response is sent when the change is complete
        return new CreatePartitionsRequest(topics, in.readBoolean());
    }

    private static List<List<Integer>> readAssignments(ByteReader in) {
        int count = in.readNullableArrayLength();
        if (count < 0) {
            return null;
        }
        List<List<Integer>> assignments = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int brokerCount = in.readArrayLength();
            List<Integer> brokerIds = new ArrayList<>();
            for (int j = 0; j < brokerCount; j++) {
                brokerIds.add(in.readInt32());
            }
            assignments.add(brokerIds);
        }
        return assignments;
    }
}
