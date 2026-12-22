package broker.handler;

import broker.group.CommittedOffset;
import broker.group.OffsetStore;
import broker.group.TopicPartition;
import broker.log.PartitionLog;
import broker.topic.PartitionLogs;
import broker.topic.TopicRegistry;
import broker.transaction.Participants;
import java.io.IOException;
import java.nio.channels.ClosedChannelException;
import java.util.HashMap;
import java.util.Map;

/** Brings the end of a transaction to the logs, the committed offsets and the waiting readers. */
final class TransactionParticipants implements Participants {
    private final TopicRegistry topics;
    private final PartitionLogs logs;
    private final OffsetStore offsets;
    private final AppendSignal signal;

    TransactionParticipants(TopicRegistry topics, PartitionLogs logs, OffsetStore offsets, AppendSignal signal) {
        this.topics = topics;
        this.logs = logs;
        this.offsets = offsets;
        this.signal = signal;
    }

    @Override
    public void endTransaction(TopicPartition partition, long producerId, short producerEpoch, boolean commit)
            throws IOException {
        PartitionLog log = logs.find(partition.topic(), partition.partition());
        if (log == null) {
            return;
        }
        try {
            log.endTransaction(producerId, producerEpoch, commit, System.currentTimeMillis());
        } catch (ClosedChannelException e) {
            if (topics.find(partition.topic()) != null) {
                throw e;
            }
            // Otherwise the topic was just deleted, and the messages with it.
        }
        signal.signal(); // readers of committed messages may get further now
    }

    @Override
    public void commitOffsets(String group, Map<TopicPartition, CommittedOffset> committed) throws IOException {
        Map<TopicPartition, CommittedOffset> existing = new HashMap<>(committed);
        existing.keySet().removeIf(partition -> topics.find(partition.topic()) == null);
        offsets.commit(group, existing);
    }
}
