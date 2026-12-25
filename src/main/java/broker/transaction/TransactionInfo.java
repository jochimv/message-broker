package broker.transaction;

import broker.group.TopicPartition;
import java.util.Set;

/**
 * What administrators can see about one program that writes transactions.
 *
 * @param state the name that admin tools know
 * @param startMillis when the current transaction began, or -1 if there is none. After a restart of the broker, the
 *         time of the restart
 * @param partitions the partitions of the current transaction
 */
public record TransactionInfo(String transactionalId, long producerId, short producerEpoch, int timeoutMillis,
        String state, long startMillis, Set<TopicPartition> partitions) {
    /** All values of {@link #state}. */
    public static final Set<String> STATES = Set.of("Empty", "Ongoing", "PrepareCommit", "PrepareAbort",
            "CompleteCommit", "CompleteAbort");

    static TransactionInfo of(String transactionalId, TransactionState state, long startMillis) {
        String name = switch (state.phase()) {
            case NEW -> "Empty";
            case ONGOING -> "Ongoing";
            case COMMITTING -> "PrepareCommit";
            case ABORTING -> "PrepareAbort";
            case COMMITTED -> "CompleteCommit";
            case ABORTED -> "CompleteAbort";
        };
        boolean unfinished = state.phase() == TransactionState.Phase.ONGOING || state.isDecided();
        return new TransactionInfo(transactionalId, state.producerId(), state.producerEpoch(), state.timeoutMillis(),
                name, unfinished ? startMillis : -1, state.partitions());
    }
}
