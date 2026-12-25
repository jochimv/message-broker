package broker.protocol;

import java.util.List;

public record DescribeTransactionsResponse(List<Transaction> transactions) {

    /** @param startMillis -1 if no transaction is running */
    public record Transaction(ErrorCode error, String transactionalId, String state, int timeoutMillis,
            long startMillis, long producerId, short producerEpoch, List<TopicPartitions> topics) {

        public static Transaction failed(String transactionalId, ErrorCode error) {
            return new Transaction(error, transactionalId, "", 0, -1, -1, (short) -1, List.of());
        }
    }

    public record TopicPartitions(String topic, List<Integer> partitions) {
    }

    public void write(ByteWriter out) {
        out.writeInt32(0); // throttle time
        out.writeCompactArrayLength(transactions.size());
        for (Transaction transaction : transactions) {
            out.writeInt16(transaction.error().code());
            out.writeCompactString(transaction.transactionalId());
            out.writeCompactString(transaction.state());
            out.writeInt32(transaction.timeoutMillis());
            out.writeInt64(transaction.startMillis());
            out.writeInt64(transaction.producerId());
            out.writeInt16(transaction.producerEpoch());
            out.writeCompactArrayLength(transaction.topics().size());
            for (TopicPartitions topic : transaction.topics()) {
                out.writeCompactString(topic.topic());
                out.writeCompactArrayLength(topic.partitions().size());
                for (int partition : topic.partitions()) {
                    out.writeInt32(partition);
                }
                out.writeEmptyTaggedFields();
            }
            out.writeEmptyTaggedFields();
        }
        out.writeEmptyTaggedFields();
    }
}
