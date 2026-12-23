package broker.handler;

import broker.group.CommittedOffset;
import broker.group.Group;
import broker.group.GroupCoordinator;
import broker.group.TopicPartition;
import broker.protocol.AddOffsetsToTxnRequest;
import broker.protocol.AddPartitionsToTxnRequest;
import broker.protocol.AddPartitionsToTxnRequest.TopicPartitions;
import broker.protocol.EndTxnRequest;
import broker.protocol.ErrorCode;
import broker.protocol.ErrorOnlyResponse;
import broker.protocol.OffsetCommitRequest.PartitionCommit;
import broker.protocol.OffsetCommitRequest.TopicCommit;
import broker.protocol.PartitionErrorsResponse;
import broker.protocol.PartitionErrorsResponse.PartitionResult;
import broker.protocol.PartitionErrorsResponse.TopicResult;
import broker.protocol.TxnOffsetCommitRequest;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import broker.transaction.TransactionCoordinator;
import java.io.IOException;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Lets producers write to several partitions, and commit offsets, so that all of it counts or nothing does. */
public final class TransactionHandler {
    private static final int MAX_METADATA_CHARACTERS = 4096;

    private final TopicRegistry topics;
    private final GroupCoordinator groups;
    private final TransactionCoordinator transactions;

    public TransactionHandler(TopicRegistry topics, GroupCoordinator groups, TransactionCoordinator transactions) {
        this.topics = topics;
        this.groups = groups;
        this.transactions = transactions;
    }

    /** Adds all partitions or none. */
    public PartitionErrorsResponse addPartitions(AddPartitionsToTxnRequest request) {
        Set<TopicPartition> partitions = new HashSet<>();
        boolean allExist = true;
        for (TopicPartitions topic : request.topics()) {
            for (int index : topic.partitions()) {
                partitions.add(new TopicPartition(topic.name(), index));
                allExist &= exists(topic.name(), index);
            }
        }
        ErrorCode common = allExist
                ? transactions.addPartitions(request.transactionalId(), request.producerId(),
                        request.producerEpoch(), partitions)
                : ErrorCode.OPERATION_NOT_ATTEMPTED;
        return new PartitionErrorsResponse(request.topics().stream()
                .map(topic -> new TopicResult(topic.name(), topic.partitions().stream()
                        .map(index -> new PartitionResult(index, exists(topic.name(), index)
                                ? common : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION))
                        .toList()))
                .toList());
    }

    private boolean exists(String name, int partition) {
        Topic topic = topics.find(name);
        return topic != null && partition >= 0 && partition < topic.partitionCount();
    }

    /** The offsets themselves follow in another request, so this only begins the transaction. */
    public ErrorOnlyResponse addOffsets(AddOffsetsToTxnRequest request) {
        return new ErrorOnlyResponse(request.groupId().isEmpty() ? ErrorCode.INVALID_GROUP_ID
                : transactions.addPartitions(request.transactionalId(), request.producerId(),
                        request.producerEpoch(), Set.of()));
    }

    public ErrorOnlyResponse end(EndTxnRequest request) {
        return new ErrorOnlyResponse(transactions.end(request.transactionalId(), request.producerId(),
                request.producerEpoch(), request.commit()));
    }

    /** Partitions that do not exist are refused on their own. The rest is remembered together or not at all. */
    public PartitionErrorsResponse commitOffsets(TxnOffsetCommitRequest request) {
        Map<TopicPartition, CommittedOffset> valid = new HashMap<>();
        for (TopicCommit topic : request.topics()) {
            for (PartitionCommit partition : topic.partitions()) {
                if (check(topic.name(), partition) == ErrorCode.NONE) {
                    valid.put(new TopicPartition(topic.name(), partition.index()),
                            new CommittedOffset(partition.offset(), partition.metadata()));
                }
            }
        }
        ErrorCode common = remember(request, valid);
        return new PartitionErrorsResponse(request.topics().stream()
                .map(topic -> new TopicResult(topic.name(), topic.partitions().stream()
                        .map(partition -> {
                            ErrorCode own = check(topic.name(), partition);
                            return new PartitionResult(partition.index(), own == ErrorCode.NONE ? common : own);
                        })
                        .toList()))
                .toList());
    }

    private ErrorCode remember(TxnOffsetCommitRequest request, Map<TopicPartition, CommittedOffset> valid) {
        if (request.groupId().isEmpty()) {
            return ErrorCode.INVALID_GROUP_ID;
        }
        if (request.generation() < 0 && request.memberId().isEmpty()) {
            return add(request, valid); // older clients do not say which member they are, so there is no check
        }
        Group group = groups.find(request.groupId());
        if (group == null) {
            return ErrorCode.UNKNOWN_MEMBER_ID;
        }
        try {
            ErrorCode[] result = new ErrorCode[1];
            ErrorCode membership = group.commit(request.generation(), request.memberId(), request.instanceId(),
                    () -> result[0] = add(request, valid));
            return membership == ErrorCode.NONE ? result[0] : membership;
        } catch (IOException e) {
            throw new AssertionError("Adding offsets reports problems as error codes", e);
        }
    }

    private ErrorCode add(TxnOffsetCommitRequest request, Map<TopicPartition, CommittedOffset> valid) {
        return transactions.addOffsets(request.transactionalId(), request.producerId(), request.producerEpoch(),
                request.groupId(), valid);
    }

    private ErrorCode check(String topic, PartitionCommit partition) {
        if (!exists(topic, partition.index())) {
            return ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
        }
        return partition.metadata() != null && partition.metadata().length() > MAX_METADATA_CHARACTERS
                ? ErrorCode.OFFSET_METADATA_TOO_LARGE : ErrorCode.NONE;
    }
}
