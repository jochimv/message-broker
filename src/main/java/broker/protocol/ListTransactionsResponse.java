package broker.protocol;

import java.util.List;

/** @param unknownStates the requested states that do not exist */
public record ListTransactionsResponse(List<String> unknownStates, List<Transaction> transactions) {

    public record Transaction(String transactionalId, long producerId, String state) {
    }

    public void write(ByteWriter out) {
        out.writeInt32(0); // throttle time
        out.writeInt16(ErrorCode.NONE.code());
        out.writeCompactArrayLength(unknownStates.size());
        for (String state : unknownStates) {
            out.writeCompactString(state);
        }
        out.writeCompactArrayLength(transactions.size());
        for (Transaction transaction : transactions) {
            out.writeCompactString(transaction.transactionalId());
            out.writeInt64(transaction.producerId());
            out.writeCompactString(transaction.state());
            out.writeEmptyTaggedFields();
        }
        out.writeEmptyTaggedFields();
    }
}
