package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/**
 * @param maxWaitMillis how long to wait until at least minBytes are available
 * @param onlyCommitted whether to leave out messages of unfinished transactions
 * @param sessionId 0 unless the client wants to continue a fetch session, which this broker never starts
 */
public record FetchRequest(int maxWaitMillis, int minBytes, int maxBytes, boolean onlyCommitted, int sessionId,
        List<TopicFetch> topics) {

    public record TopicFetch(String name, List<PartitionFetch> partitions) {
    }

    public record PartitionFetch(int index, long offset, int maxBytes) {
    }

    public static FetchRequest read(ByteReader in, short version) {
        in.readInt32(); // replica ID: always a client, because there are no other brokers
        int maxWaitMillis = in.readInt32();
        int minBytes = in.readInt32();
        int maxBytes = in.readInt32();
        boolean onlyCommitted = in.readInt8() == 1; // isolation level
        int sessionId = 0;
        if (version >= 7) {
            sessionId = in.readInt32();
            in.readInt32(); // session epoch
        }
        int topicCount = in.readArrayLength();
        List<TopicFetch> topics = new ArrayList<>();
        for (int i = 0; i < topicCount; i++) {
            topics.add(new TopicFetch(in.readString(), readPartitions(in, version)));
        }
        if (version >= 7) {
            skipForgottenTopics(in);
        }
        if (version >= 11) {
            in.readString(); // rack ID: there is only one broker to read from
        }
        return new FetchRequest(maxWaitMillis, minBytes, maxBytes, onlyCommitted, sessionId, topics);
    }

    private static List<PartitionFetch> readPartitions(ByteReader in, short version) {
        int count = in.readArrayLength();
        List<PartitionFetch> partitions = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            int index = in.readInt32();
            if (version >= 9) {
                in.readInt32(); // current leader epoch: it never changes
            }
            long offset = in.readInt64();
            if (version >= 5) {
                in.readInt64(); // log start offset: only used between brokers
            }
            partitions.add(new PartitionFetch(index, offset, in.readInt32()));
        }
        return partitions;
    }

    /** Only means something inside a fetch session. */
    private static void skipForgottenTopics(ByteReader in) {
        int topicCount = in.readArrayLength();
        for (int i = 0; i < topicCount; i++) {
            in.readString();
            int partitionCount = in.readArrayLength();
            for (int j = 0; j < partitionCount; j++) {
                in.readInt32();
            }
        }
    }
}
