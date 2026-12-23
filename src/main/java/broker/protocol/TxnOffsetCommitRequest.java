package broker.protocol;

import broker.protocol.OffsetCommitRequest.PartitionCommit;
import broker.protocol.OffsetCommitRequest.TopicCommit;
import java.util.ArrayList;
import java.util.List;

/**
 * Commits offsets together with a transaction.
 *
 * @param generation -1, with an empty member ID, if the client did not say which group member it is
 * @param instanceId the fixed name of the member, or null
 */
public record TxnOffsetCommitRequest(String transactionalId, String groupId, long producerId, short producerEpoch,
        int generation, String memberId, String instanceId, List<TopicCommit> topics) {
    private static final short FIRST_FLEXIBLE_VERSION = 3;

    public static TxnOffsetCommitRequest read(ByteReader in, short version) {
        boolean flexible = version >= FIRST_FLEXIBLE_VERSION;
        String transactionalId = readString(in, flexible);
        String groupId = readString(in, flexible);
        long producerId = in.readInt64();
        short producerEpoch = in.readInt16();
        int generation = -1;
        String memberId = "";
        String instanceId = null;
        if (flexible) {
            generation = in.readInt32();
            memberId = in.readCompactString();
            instanceId = in.readCompactNullableString();
        }
        int topicCount = readLength(in, flexible);
        List<TopicCommit> topics = new ArrayList<>();
        for (int i = 0; i < topicCount; i++) {
            String name = readString(in, flexible);
            int partitionCount = readLength(in, flexible);
            List<PartitionCommit> partitions = new ArrayList<>();
            for (int j = 0; j < partitionCount; j++) {
                int index = in.readInt32();
                long offset = in.readInt64();
                if (version >= 2) {
                    in.readInt32(); // leader epoch: it never changes
                }
                partitions.add(new PartitionCommit(index, offset,
                        flexible ? in.readCompactNullableString() : in.readNullableString()));
                endStructure(in, flexible);
            }
            topics.add(new TopicCommit(name, partitions));
            endStructure(in, flexible);
        }
        endStructure(in, flexible);
        return new TxnOffsetCommitRequest(transactionalId, groupId, producerId, producerEpoch, generation, memberId,
                instanceId, topics);
    }

    private static String readString(ByteReader in, boolean flexible) {
        return flexible ? in.readCompactString() : in.readString();
    }

    private static int readLength(ByteReader in, boolean flexible) {
        return flexible ? in.readCompactArrayLength() : in.readArrayLength();
    }

    private static void endStructure(ByteReader in, boolean flexible) {
        if (flexible) {
            in.skipTaggedFields();
        }
    }
}
