package broker.topic;

import java.util.regex.Pattern;

/** A topic with partitions numbered from 0. An instance always has a valid name and partition count. */
public record Topic(String name, int partitionCount, TopicSettings settings) {
    /** Five digits at most, so that a directory called name-partition fits in 255 characters. */
    public static final int MAX_PARTITIONS = 10_000;

    /** Topic names become directory names, so nothing that could leave the data directory is allowed. */
    private static final Pattern VALID_NAME = Pattern.compile("[a-zA-Z0-9._-]{1,249}");

    public Topic {
        if (!isValidName(name)) {
            throw new IllegalArgumentException("Invalid topic name");
        }
        if (!isValidPartitionCount(partitionCount)) {
            throw new IllegalArgumentException("Invalid partition count " + partitionCount);
        }
    }

    public Topic(String name, int partitionCount) {
        this(name, partitionCount, TopicSettings.DEFAULT);
    }

    public static boolean isValidName(String name) {
        return VALID_NAME.matcher(name).matches() && !name.equals(".") && !name.equals("..");
    }

    public static boolean isValidPartitionCount(int count) {
        return count >= 1 && count <= MAX_PARTITIONS;
    }
}
