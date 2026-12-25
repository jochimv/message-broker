package broker.handler;

import broker.group.TopicPartition;
import broker.protocol.DescribeTransactionsRequest;
import broker.protocol.DescribeTransactionsResponse;
import broker.protocol.DescribeTransactionsResponse.TopicPartitions;
import broker.protocol.DescribeTransactionsResponse.Transaction;
import broker.protocol.ErrorCode;
import broker.protocol.ListTransactionsRequest;
import broker.protocol.ListTransactionsResponse;
import broker.transaction.TransactionCoordinator;
import broker.transaction.TransactionInfo;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.stream.Collectors;

/** Shows administrators which transactions there are, for example one that keeps readers waiting. */
public final class TransactionAdminHandler {
    private final TransactionCoordinator transactions;

    public TransactionAdminHandler(TransactionCoordinator transactions) {
        this.transactions = transactions;
    }

    public ListTransactionsResponse list(ListTransactionsRequest request) {
        long now = System.currentTimeMillis();
        return new ListTransactionsResponse(
                request.states().stream().filter(state -> !TransactionInfo.STATES.contains(state)).sorted().toList(),
                transactions.list().stream()
                        .filter(info -> request.states().isEmpty() || request.states().contains(info.state()))
                        .filter(info -> request.producerIds().isEmpty()
                                || request.producerIds().contains(info.producerId()))
                        .filter(info -> request.minDurationMillis() < 0
                                || info.startMillis() >= 0 && now - info.startMillis() > request.minDurationMillis())
                        .map(info -> new ListTransactionsResponse.Transaction(info.transactionalId(),
                                info.producerId(), info.state()))
                        .toList());
    }

    public DescribeTransactionsResponse describe(DescribeTransactionsRequest request) {
        return new DescribeTransactionsResponse(request.transactionalIds().stream().distinct().map(id -> {
            TransactionInfo info = transactions.find(id);
            return info == null ? Transaction.failed(id, ErrorCode.TRANSACTIONAL_ID_NOT_FOUND)
                    : new Transaction(ErrorCode.NONE, id, info.state(), info.timeoutMillis(), info.startMillis(),
                            info.producerId(), info.producerEpoch(), byTopic(info));
        }).toList());
    }

    private static List<TopicPartitions> byTopic(TransactionInfo info) {
        Map<String, List<Integer>> topics = info.partitions().stream().sorted(
                Comparator.comparingInt(TopicPartition::partition)).collect(Collectors.groupingBy(
                        TopicPartition::topic, TreeMap::new,
                        Collectors.mapping(TopicPartition::partition, Collectors.toList())));
        return topics.entrySet().stream().map(topic -> new TopicPartitions(topic.getKey(), topic.getValue())).toList();
    }
}
