package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** @param acks 0 if the client does not want a response, otherwise 1 or -1 */
public record ProduceRequest(short acks, List<TopicData> topics) {

    public record TopicData(String name, List<PartitionData> partitions) {
    }

    /** @param records one or more record batches, or null */
    public record PartitionData(int index, byte[] records) {
    }

    /** Versions 3 to 8 have the same layout. */
    public static ProduceRequest read(ByteReader in) {
        in.readNullableString(); // transactional ID: transactional batches are refused when they are stored
        short acks = in.readInt16();
        in.readInt32(); // timeout: there are no other brokers to wait for
        int topicCount = in.readArrayLength();
        List<TopicData> topics = new ArrayList<>();
        for (int i = 0; i < topicCount; i++) {
            String name = in.readString();
            int partitionCount = in.readArrayLength();
            List<PartitionData> partitions = new ArrayList<>();
            for (int j = 0; j < partitionCount; j++) {
                partitions.add(new PartitionData(in.readInt32(), in.readNullableBytes()));
            }
            topics.add(new TopicData(name, partitions));
        }
        return new ProduceRequest(acks, topics);
    }
}
