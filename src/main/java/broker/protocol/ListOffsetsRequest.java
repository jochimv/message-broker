package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** @param onlyCommitted whether to leave out messages of unfinished transactions */
public record ListOffsetsRequest(boolean onlyCommitted, List<TopicQuery> topics) {
    public static final long LATEST = -1;
    public static final long EARLIEST = -2;

    public record TopicQuery(String name, List<PartitionQuery> partitions) {
    }

    /** @param timestamp a time in milliseconds, or {@link #LATEST} or {@link #EARLIEST} */
    public record PartitionQuery(int index, long timestamp) {
    }

    public static ListOffsetsRequest read(ByteReader in, short version) {
        in.readInt32(); // replica ID: always a client, because there are no other brokers
        boolean onlyCommitted = version >= 2 && in.readInt8() == 1; // isolation level
        int topicCount = in.readArrayLength();
        List<TopicQuery> topics = new ArrayList<>();
        for (int i = 0; i < topicCount; i++) {
            String name = in.readString();
            int partitionCount = in.readArrayLength();
            List<PartitionQuery> partitions = new ArrayList<>();
            for (int j = 0; j < partitionCount; j++) {
                int index = in.readInt32();
                if (version >= 4) {
                    in.readInt32(); // current leader epoch: it never changes
                }
                partitions.add(new PartitionQuery(index, in.readInt64()));
            }
            topics.add(new TopicQuery(name, partitions));
        }
        return new ListOffsetsRequest(onlyCommitted, topics);
    }
}
