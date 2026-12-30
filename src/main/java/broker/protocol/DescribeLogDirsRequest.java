package broker.protocol;

import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;

/**
 * Asks how much space partitions take on the disk.
 *
 * @param topics the partitions by topic, or null for all
 */
public record DescribeLogDirsRequest(Map<String, Set<Integer>> topics) {

    public static DescribeLogDirsRequest read(ByteReader in) {
        int count = in.readCompactNullableArrayLength();
        Map<String, Set<Integer>> topics = count == -1 ? null : new LinkedHashMap<>();
        for (int i = count; i > 0; i--) {
            Set<Integer> partitions = topics.computeIfAbsent(in.readCompactString(), name -> new LinkedHashSet<>());
            for (int j = in.readCompactArrayLength(); j > 0; j--) {
                partitions.add(in.readInt32());
            }
            in.skipTaggedFields();
        }
        in.skipTaggedFields();
        return new DescribeLogDirsRequest(topics);
    }
}
