package broker.protocol;

import java.util.List;

/**
 * The space that partitions take on the disk.
 *
 * @param directory where they are; there is only one, or null after an error
 */
public record DescribeLogDirsResponse(ErrorCode error, Directory directory) {

    /** @param totalBytes the size of the disk, or -1 if it is unknown, like the free space */
    public record Directory(String path, List<TopicSizes> topics, long totalBytes, long freeBytes) {
    }

    public record TopicSizes(String topic, List<PartitionSize> partitions) {
    }

    public record PartitionSize(int partition, long bytes) {
    }

    public static DescribeLogDirsResponse failed(ErrorCode error) {
        return new DescribeLogDirsResponse(error, null);
    }

    public void write(ByteWriter out, short version) {
        out.writeInt32(0); // throttle time
        if (version >= 3) {
            out.writeInt16(error.code());
        }
        out.writeCompactArrayLength(directory == null ? 0 : 1);
        if (directory != null) {
            out.writeInt16(ErrorCode.NONE.code());
            out.writeCompactString(directory.path());
            out.writeCompactArrayLength(directory.topics().size());
            for (TopicSizes topic : directory.topics()) {
                out.writeCompactString(topic.topic());
                out.writeCompactArrayLength(topic.partitions().size());
                for (PartitionSize partition : topic.partitions()) {
                    out.writeInt32(partition.partition());
                    out.writeInt64(partition.bytes());
                    out.writeInt64(0); // how far a copy is behind; there are no copies
                    out.writeBoolean(false); // whether it is a copy that will replace this one
                    out.writeEmptyTaggedFields();
                }
                out.writeEmptyTaggedFields();
            }
            if (version >= 4) {
                out.writeInt64(directory.totalBytes());
                out.writeInt64(directory.freeBytes());
            }
            out.writeEmptyTaggedFields();
        }
        out.writeEmptyTaggedFields();
    }
}
