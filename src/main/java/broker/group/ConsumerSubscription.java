package broker.group;

import java.nio.BufferUnderflowException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

/** The start of the metadata that consumers send when they join: a version and the topics they want to read. */
final class ConsumerSubscription {
    private ConsumerSubscription() {
    }

    /**
     * Whether two members want the same topics. The rest of the metadata, such as the partitions they had until now,
     * differs between two starts of the same program.
     */
    static boolean hasSameTopics(byte[] metadata, byte[] other) {
        Set<String> topics = readTopics(metadata);
        return topics != null && topics.equals(readTopics(other));
    }

    /** Returns null if the metadata has a different format. */
    private static Set<String> readTopics(byte[] metadata) {
        ByteBuffer in = ByteBuffer.wrap(metadata);
        try {
            in.getShort(); // version
            Set<String> topics = new HashSet<>();
            for (int left = in.getInt(); left > 0; left--) {
                int length = in.getShort();
                if (length < 0 || length > in.remaining()) {
                    return null;
                }
                topics.add(new String(metadata, in.position(), length, StandardCharsets.UTF_8));
                in.position(in.position() + length);
            }
            return topics;
        } catch (BufferUnderflowException e) {
            return null;
        }
    }
}
