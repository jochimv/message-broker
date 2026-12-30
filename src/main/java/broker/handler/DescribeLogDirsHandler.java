package broker.handler;

import broker.protocol.DescribeLogDirsRequest;
import broker.protocol.DescribeLogDirsResponse;
import broker.protocol.DescribeLogDirsResponse.Directory;
import broker.protocol.DescribeLogDirsResponse.PartitionSize;
import broker.protocol.DescribeLogDirsResponse.TopicSizes;
import broker.protocol.ErrorCode;
import broker.topic.PartitionLogs;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.io.IOException;
import java.nio.file.FileStore;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/** Tells administrators how much space each partition takes. */
public final class DescribeLogDirsHandler {
    private static final long UNKNOWN = -1;

    private final TopicRegistry topics;
    private final PartitionLogs logs;

    public DescribeLogDirsHandler(TopicRegistry topics, PartitionLogs logs) {
        this.topics = topics;
        this.logs = logs;
    }

    /** Leaves out partitions that do not exist or are damaged, because there is no place for an error of their own. */
    public DescribeLogDirsResponse handle(DescribeLogDirsRequest request) {
        List<TopicSizes> sizes = new ArrayList<>();
        if (request.topics() == null) {
            for (Topic topic : topics.all()) {
                sizes.add(sizes(topic, null));
            }
        } else {
            request.topics().forEach((name, partitions) -> {
                Topic topic = topics.find(name);
                if (topic != null) {
                    sizes.add(sizes(topic, partitions));
                }
            });
        }
        Path path = logs.directory();
        long total = UNKNOWN;
        long free = UNKNOWN;
        try {
            FileStore disk = Files.getFileStore(path);
            total = disk.getTotalSpace();
            free = disk.getUsableSpace();
        } catch (IOException e) {
            // The sizes of the partitions are still useful.
        }
        return new DescribeLogDirsResponse(ErrorCode.NONE,
                new Directory(path.toAbsolutePath().normalize().toString(), sizes, total, free));
    }

    /** @param wanted the partitions, or null for all */
    private TopicSizes sizes(Topic topic, Set<Integer> wanted) {
        List<PartitionSize> sizes = new ArrayList<>();
        for (int partition = 0; partition < topic.partitionCount(); partition++) {
            if (wanted == null || wanted.contains(partition)) {
                long bytes = logs.sizeInBytes(topic.name(), partition);
                if (bytes >= 0) {
                    sizes.add(new PartitionSize(partition, bytes));
                }
            }
        }
        return new TopicSizes(topic.name(), sizes);
    }
}
