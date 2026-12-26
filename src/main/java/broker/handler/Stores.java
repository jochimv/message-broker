package broker.handler;

import broker.group.OffsetStore;
import broker.log.DiskSpace;
import broker.log.LogSettings;
import broker.log.ProducerIds;
import broker.topic.PartitionLogs;
import broker.topic.TopicRegistry;
import broker.transaction.TransactionCoordinator;
import java.io.IOException;
import java.nio.file.Path;

/** Everything in the data directory, opened and ready to use. */
public record Stores(TopicRegistry topics, PartitionLogs logs, OffsetStore offsets, ProducerIds producerIds,
        AppendSignal signal, TransactionCoordinator transactions, DiskSpace space) implements AutoCloseable {

    public static Stores open(Path dataDir, LogSettings settings, long transactionalIdExpirationMillis)
            throws IOException {
        return open(dataDir, settings, transactionalIdExpirationMillis, 0);
    }

    /** @param minFreeBytes refuse new messages when the disk has less space, see {@link DiskSpace} */
    public static Stores open(Path dataDir, LogSettings settings, long transactionalIdExpirationMillis,
            long minFreeBytes) throws IOException {
        TopicRegistry topics = TopicRegistry.open(dataDir);
        ProducerIds producerIds = ProducerIds.open(dataDir);
        AppendSignal signal = new AppendSignal();
        PartitionLogs logs = PartitionLogs.open(dataDir, topics, settings);
        OffsetStore offsets = null;
        try {
            offsets = OffsetStore.open(dataDir);
            TransactionCoordinator transactions = TransactionCoordinator.open(dataDir, producerIds,
                    new TransactionParticipants(topics, logs, offsets, signal), transactionalIdExpirationMillis);
            return new Stores(topics, logs, offsets, producerIds, signal, transactions,
                    DiskSpace.watch(dataDir, minFreeBytes, offsets::isClosed));
        } catch (IOException | RuntimeException e) {
            closeAll(logs, offsets, null, e);
            throw e;
        }
    }

    @Override
    public void close() throws IOException {
        IOException failure = new IOException("Cannot close everything properly");
        closeAll(logs, offsets, transactions, failure);
        if (failure.getSuppressed().length > 0) {
            throw failure;
        }
    }

    /** Closes all that are not null, in reverse order, even if closing one of them fails. */
    private static void closeAll(PartitionLogs logs, OffsetStore offsets, TransactionCoordinator transactions,
            Exception failure) {
        for (AutoCloseable each : new AutoCloseable[] {transactions, offsets, logs}) {
            if (each != null) {
                try {
                    each.close();
                } catch (Exception e) {
                    failure.addSuppressed(e);
                }
            }
        }
    }
}
