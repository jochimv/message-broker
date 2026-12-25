package broker.protocol;

import java.util.HashSet;
import java.util.Set;

/**
 * Asks for the programs that write transactions. Empty sets mean all of them.
 *
 * @param minDurationMillis only transactions that have been running for longer, or a negative number for all
 */
public record ListTransactionsRequest(Set<String> states, Set<Long> producerIds, long minDurationMillis) {

    public static ListTransactionsRequest read(ByteReader in, short version) {
        Set<String> states = new HashSet<>();
        for (int i = in.readCompactArrayLength(); i > 0; i--) {
            states.add(in.readCompactString());
        }
        Set<Long> producerIds = new HashSet<>();
        for (int i = in.readCompactArrayLength(); i > 0; i--) {
            producerIds.add(in.readInt64());
        }
        long minDurationMillis = version >= 1 ? in.readInt64() : -1;
        in.skipTaggedFields();
        return new ListTransactionsRequest(states, producerIds, minDurationMillis);
    }
}
