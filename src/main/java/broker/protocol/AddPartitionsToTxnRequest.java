package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** Announces the partitions that a transaction is going to write to. */
public record AddPartitionsToTxnRequest(String transactionalId, long producerId, short producerEpoch,
        List<TopicPartitions> topics) {

    public record TopicPartitions(String name, List<Integer> partitions) {
    }

    /** Versions 0 to 2 have the same layout. */
    public static AddPartitionsToTxnRequest read(ByteReader in) {
        String transactionalId = in.readString();
        long producerId = in.readInt64();
        short producerEpoch = in.readInt16();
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
        return new AddPartitionsToTxnRequest(transactionalId, producerId, producerEpoch, topics);
    }
}
