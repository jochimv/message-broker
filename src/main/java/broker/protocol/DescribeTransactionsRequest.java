package broker.protocol;

import java.util.ArrayList;
import java.util.List;

/** Asks for details about these transactional IDs. */
public record DescribeTransactionsRequest(List<String> transactionalIds) {

    public static DescribeTransactionsRequest read(ByteReader in) {
        List<String> transactionalIds = new ArrayList<>();
        for (int i = in.readCompactArrayLength(); i > 0; i--) {
            transactionalIds.add(in.readCompactString());
        }
        in.skipTaggedFields();
        return new DescribeTransactionsRequest(transactionalIds);
    }
}
