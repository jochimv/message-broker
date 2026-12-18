package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** Asks for the committed offsets of a group. The topic list is null when the client wants all of them. */
public record OffsetFetchRequest(String groupId, List<TopicQuery> topics) {

    public record TopicQuery(String name, List<Integer> partitions) {
    }

    /** Versions 1 to 5 have the same layout, except that version 1 does not allow null. */
    public static OffsetFetchRequest read(ByteReader in, short version) {
        String groupId = in.readString();
        int topicCount = version >= 2 ? in.readNullableArrayLength() : in.readArrayLength();
        List<TopicQuery> topics = topicCount == -1 ? null : new ArrayList<>();
        for (int i = 0; i < topicCount; i++) {
            String name = in.readString();
            int partitionCount = in.readArrayLength();
            List<Integer> partitions = new ArrayList<>();
            for (int j = 0; j < partitionCount; j++) {
                partitions.add(in.readInt32());
            }
            topics.add(new TopicQuery(name, partitions));
        }
        return new OffsetFetchRequest(groupId, topics);
    }
}
