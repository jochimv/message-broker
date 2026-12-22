package broker.transaction;

import broker.group.CommittedOffset;
import broker.group.TopicPartition;
import java.io.IOException;
import java.util.Map;

/** Everything that has to learn about the end of a transaction. All of this can be repeated after a failure. */
public interface Participants {
    /** Does nothing if the partition was deleted or has no messages of this transaction. */
    void endTransaction(TopicPartition partition, long producerId, short producerEpoch, boolean commit)
            throws IOException;

    /** Leaves out partitions that were deleted. */
    void commitOffsets(String group, Map<TopicPartition, CommittedOffset> offsets) throws IOException;
}
