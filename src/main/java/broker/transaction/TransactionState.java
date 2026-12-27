package broker.transaction;

import broker.group.CommittedOffset;
import broker.group.OffsetStore;
import broker.group.TopicPartition;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * What is stored about one transactional ID, which belongs to one program that writes transactions.
 *
 * @param producerEpoch grows when a new instance of the program starts, which locks out the old one
 * @param partitions the partitions that the current transaction writes to
 * @param offsets the offsets that will be committed with the current transaction, by group
 */
record TransactionState(long producerId, short producerEpoch, int timeoutMillis, Phase phase,
        Set<TopicPartition> partitions, Map<String, Map<TopicPartition, CommittedOffset>> offsets) {

    private static final int STATE_BYTES = 1000;
    private static final int ITEM_BYTES = 200;

    /** The order is part of the file format. */
    enum Phase {
        /** There was no transaction yet with this epoch. */
        NEW,
        ONGOING,
        /** Decided, but not everybody knows yet. The decision never changes. */
        COMMITTING, ABORTING,
        COMMITTED, ABORTED
    }

    TransactionState {
        partitions = Set.copyOf(partitions);
        offsets = Map.copyOf(offsets);
    }

    static TransactionState start(long producerId, short producerEpoch, int timeoutMillis) {
        return new TransactionState(producerId, producerEpoch, timeoutMillis, Phase.NEW, Set.of(), Map.of());
    }

    boolean isDecided() {
        return phase == Phase.COMMITTING || phase == Phase.ABORTING;
    }

    /** Continues the transaction, or begins one. */
    TransactionState withPartitions(Set<TopicPartition> added) {
        Set<TopicPartition> all = new HashSet<>(phase == Phase.ONGOING ? partitions : Set.of());
        all.addAll(added);
        return new TransactionState(producerId, producerEpoch, timeoutMillis, Phase.ONGOING, all,
                phase == Phase.ONGOING ? offsets : Map.of());
    }

    TransactionState withOffsets(String group, Map<TopicPartition, CommittedOffset> added) {
        Map<TopicPartition, CommittedOffset> ofGroup = new HashMap<>(offsets.getOrDefault(group, Map.of()));
        ofGroup.putAll(added);
        Map<String, Map<TopicPartition, CommittedOffset>> all = new HashMap<>(offsets);
        all.put(group, Map.copyOf(ofGroup));
        return new TransactionState(producerId, producerEpoch, timeoutMillis, phase, partitions, all);
    }

    TransactionState decided(boolean commit, short epoch) {
        return new TransactionState(producerId, epoch, timeoutMillis, commit ? Phase.COMMITTING : Phase.ABORTING,
                partitions, offsets);
    }

    TransactionState finished() {
        return new TransactionState(producerId, producerEpoch, timeoutMillis,
                phase == Phase.COMMITTING ? Phase.COMMITTED : Phase.ABORTED, Set.of(), Map.of());
    }

    /** About how much memory it needs, besides its transactional ID. */
    long bytes() {
        long bytes = STATE_BYTES;
        for (TopicPartition partition : partitions) {
            bytes += ITEM_BYTES + partition.topic().length();
        }
        for (Map.Entry<String, Map<TopicPartition, CommittedOffset>> group : offsets.entrySet()) {
            bytes += ITEM_BYTES + group.getKey().length();
            for (Map.Entry<TopicPartition, CommittedOffset> offset : group.getValue().entrySet()) {
                String metadata = offset.getValue().metadata();
                bytes += ITEM_BYTES + offset.getKey().topic().length() + (metadata == null ? 0 : metadata.length());
            }
        }
        return bytes;
    }

    byte[] encode(String transactionalId) {
        ByteArrayOutputStream content = new ByteArrayOutputStream();
        try (DataOutputStream out = new DataOutputStream(content)) {
            out.writeUTF(transactionalId);
            out.writeLong(producerId);
            out.writeShort(producerEpoch);
            out.writeInt(timeoutMillis);
            out.writeByte(phase.ordinal());
            out.writeInt(partitions.size());
            for (TopicPartition partition : partitions) {
                out.writeUTF(partition.topic());
                out.writeInt(partition.partition());
            }
            out.writeInt(offsets.size());
            for (Map.Entry<String, Map<TopicPartition, CommittedOffset>> group : offsets.entrySet()) {
                out.writeUTF(group.getKey());
                OffsetStore.write(out, group.getValue());
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e); // only if a string is far longer than the protocol allows
        }
        return content.toByteArray();
    }

    /** The opposite of {@link #encode}. */
    static Map.Entry<String, TransactionState> decode(byte[] content) throws IOException {
        try (DataInputStream in = new DataInputStream(new ByteArrayInputStream(content))) {
            String transactionalId = in.readUTF();
            long producerId = in.readLong();
            short producerEpoch = in.readShort();
            int timeoutMillis = in.readInt();
            Phase phase = Phase.values()[in.readByte()];
            Set<TopicPartition> partitions = new HashSet<>();
            for (int i = in.readInt(); i > 0; i--) {
                partitions.add(new TopicPartition(in.readUTF(), in.readInt()));
            }
            Map<String, Map<TopicPartition, CommittedOffset>> offsets = new HashMap<>();
            for (int i = in.readInt(); i > 0; i--) {
                offsets.put(in.readUTF(), OffsetStore.read(in));
            }
            return Map.entry(transactionalId,
                    new TransactionState(producerId, producerEpoch, timeoutMillis, phase, partitions, offsets));
        }
    }
}
