package broker.protocol;

import java.util.List;

public record MetadataResponse(List<Node> brokers, int controllerId, List<TopicEntry> topics) {
    /** Means "not provided" in the authorized operations fields. */
    private static final int OPERATIONS_UNKNOWN = Integer.MIN_VALUE;

    public record Node(int id, String host, int port) {
    }

    public record TopicEntry(ErrorCode error, String name, List<Partition> partitions) {
    }

    public record Partition(int index, int leaderId, int leaderEpoch, List<Integer> replicas,
            List<Integer> inSyncReplicas) {
    }

    public void write(ByteWriter out, short version) {
        if (version >= 3) {
            out.writeInt32(0); // throttle time: this broker never throttles
        }
        out.writeInt32(brokers.size());
        for (Node broker : brokers) {
            out.writeInt32(broker.id());
            out.writeString(broker.host());
            out.writeInt32(broker.port());
            out.writeNullableString(null); // rack
        }
        if (version >= 2) {
            out.writeNullableString(null); // cluster ID
        }
        out.writeInt32(controllerId);
        out.writeInt32(topics.size());
        for (TopicEntry topic : topics) {
            writeTopic(out, version, topic);
        }
        if (version >= 8) {
            out.writeInt32(OPERATIONS_UNKNOWN);
        }
    }

    private static void writeTopic(ByteWriter out, short version, TopicEntry topic) {
        out.writeInt16(topic.error().code());
        out.writeString(topic.name());
        out.writeBoolean(false); // internal
        out.writeInt32(topic.partitions().size());
        for (Partition partition : topic.partitions()) {
            out.writeInt16(ErrorCode.NONE.code());
            out.writeInt32(partition.index());
            out.writeInt32(partition.leaderId());
            if (version >= 7) {
                out.writeInt32(partition.leaderEpoch());
            }
            out.writeInt32Array(partition.replicas());
            out.writeInt32Array(partition.inSyncReplicas());
            if (version >= 5) {
                out.writeInt32Array(List.of()); // offline replicas
            }
        }
        if (version >= 8) {
            out.writeInt32(OPERATIONS_UNKNOWN);
        }
    }
}
