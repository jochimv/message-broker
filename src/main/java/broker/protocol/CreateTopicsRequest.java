package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** Asks to create topics, or with validateOnly just to check whether they could be created. */
public record CreateTopicsRequest(List<NewTopic> topics, boolean validateOnly) {

    /**
     * @param partitionCount -1 for the default, or if the partitions are listed in the assignments
     * @param replicationFactor -1 for the default, or if the replicas are listed in the assignments
     */
    public record NewTopic(String name, int partitionCount, short replicationFactor, List<Assignment> assignments,
            List<Config> configs) {
    }

    public record Assignment(int partition, List<Integer> brokerIds) {
    }

    public record Config(String name, String value) {
    }

    /** Versions 2 to 4 have the same layout. */
    public static CreateTopicsRequest read(ByteReader in) {
        int count = in.readArrayLength();
        List<NewTopic> topics = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            topics.add(new NewTopic(in.readString(), in.readInt32(), in.readInt16(), readAssignments(in),
                    readConfigs(in)));
        }
        in.readInt32(); // timeout: topics are created before the response is sent, so there is nothing to wait for
        return new CreateTopicsRequest(topics, in.readBoolean());
    }

    private static List<Assignment> readAssignments(ByteReader in) {
        int count = in.readArrayLength();
        List<Assignment> assignments = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int partition = in.readInt32();
            int brokerCount = in.readArrayLength();
            List<Integer> brokerIds = new ArrayList<>();
            for (int j = 0; j < brokerCount; j++) {
                brokerIds.add(in.readInt32());
            }
            assignments.add(new Assignment(partition, brokerIds));
        }
        return assignments;
    }

    private static List<Config> readConfigs(ByteReader in) {
        int count = in.readArrayLength();
        List<Config> configs = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            configs.add(new Config(in.readString(), in.readNullableString()));
        }
        return configs;
    }
}
