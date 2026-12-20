package broker.topic;

import broker.log.Retention;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/** The settings of one topic. Those that are not set follow the broker's own settings. */
public record TopicSettings(Map<String, Long> values) {
    private static final String RETENTION_AGE = "retention.ms";
    private static final String RETENTION_BYTES = "retention.bytes";
    /** How clients write that there is no limit. */
    private static final long NO_LIMIT = -1;

    public static final List<String> NAMES = List.of(RETENTION_AGE, RETENTION_BYTES);
    public static final TopicSettings DEFAULT = new TopicSettings(Map.of());

    public TopicSettings {
        values = Map.copyOf(values);
    }

    /**
     * Returns these settings with one changed.
     *
     * @param value null to follow the broker again
     * @throws IllegalArgumentException if there is no such setting or the value is not valid
     */
    public TopicSettings with(String name, String value) {
        if (!NAMES.contains(name)) {
            throw new IllegalArgumentException("Unsupported setting " + name + ". There are: "
                    + String.join(", ", NAMES));
        }
        Map<String, Long> changed = new HashMap<>(values);
        if (value == null) {
            changed.remove(name);
        } else {
            changed.put(name, parse(name, value));
        }
        return new TopicSettings(changed);
    }

    private static long parse(String name, String value) {
        try {
            long number = Long.parseLong(value.trim());
            if (number >= NO_LIMIT) {
                return number;
            }
        } catch (NumberFormatException e) {
            // reported below, together with negative numbers
        }
        throw new IllegalArgumentException(name + " must be a number, or -1 for no limit");
    }

    public boolean isSet(String name) {
        return values.containsKey(name);
    }

    public Retention retention(Retention ofBroker) {
        return new Retention(limit(RETENTION_AGE, ofBroker.maxAgeMillis()),
                limit(RETENTION_BYTES, ofBroker.maxBytes()));
    }

    private long limit(String name, long ofBroker) {
        long limit = values.getOrDefault(name, ofBroker);
        return limit == NO_LIMIT ? Retention.UNLIMITED : limit;
    }

    /** Returns the value that applies to the topic, the way clients write it. */
    public String effective(String name, Retention ofBroker) {
        Retention retention = retention(ofBroker);
        long limit = name.equals(RETENTION_AGE) ? retention.maxAgeMillis() : retention.maxBytes();
        return String.valueOf(limit == Retention.UNLIMITED ? NO_LIMIT : limit);
    }
}
