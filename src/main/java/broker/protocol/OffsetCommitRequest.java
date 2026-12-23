package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/**
 * @param generation -1, with an empty member ID, for a consumer that does not take part in a group
 * @param instanceId the fixed name of the member, or null
 */
public record OffsetCommitRequest(String groupId, int generation, String memberId, String instanceId,
        List<TopicCommit> topics) {

    public record TopicCommit(String name, List<PartitionCommit> partitions) {
    }

    public record PartitionCommit(int index, long offset, String metadata) {
    }

    public static OffsetCommitRequest read(ByteReader in, short version) {
        String groupId = in.readString();
        int generation = in.readInt32();
        String memberId = in.readString();
        String instanceId = version >= 7 ? in.readNullableString() : null;
        if (version <= 4) {
            in.readInt64(); // retention time: offsets are kept forever
        }
        int topicCount = in.readArrayLength();
        List<TopicCommit> topics = new ArrayList<>();
        for (int i = 0; i < topicCount; i++) {
            String name = in.readString();
            int partitionCount = in.readArrayLength();
            List<PartitionCommit> partitions = new ArrayList<>();
            for (int j = 0; j < partitionCount; j++) {
                int index = in.readInt32();
                long offset = in.readInt64();
                if (version >= 6) {
                    in.readInt32(); // leader epoch: it never changes
                }
                partitions.add(new PartitionCommit(index, offset, in.readNullableString()));
            }
            topics.add(new TopicCommit(name, partitions));
        }
        return new OffsetCommitRequest(groupId, generation, memberId, instanceId, topics);
    }
}
