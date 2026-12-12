package broker.topic;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;

/** All topics of this broker. A topic becomes visible only after it is safely on disk. */
public final class TopicRegistry {
    private final TopicFile file;

    /** Never modified, only replaced, so readers need no lock. */
    private volatile SortedMap<String, Topic> topics;

    private TopicRegistry(TopicFile file, SortedMap<String, Topic> topics) {
        this.file = file;
        this.topics = topics;
    }

    /** Loads the topics from the data directory, creating the directory if needed. */
    public static TopicRegistry open(Path dataDir) throws IOException {
        Files.createDirectories(dataDir);
        TopicFile file = new TopicFile(dataDir);
        SortedMap<String, Topic> topics = new TreeMap<>();
        for (Topic topic : file.load()) {
            topics.put(topic.name(), topic);
        }
        return new TopicRegistry(file, Collections.unmodifiableSortedMap(topics));
    }

    /**
     * @return false if a topic with this name already exists
     * @throws IOException if the topic could not be saved; it is then not created
     */
    public synchronized boolean create(Topic topic) throws IOException {
        if (topics.containsKey(topic.name())) {
            return false;
        }
        SortedMap<String, Topic> changed = new TreeMap<>(topics);
        changed.put(topic.name(), topic);
        file.save(changed.values());
        topics = Collections.unmodifiableSortedMap(changed);
        return true;
    }

    /** Returns the topic, or null if it does not exist. */
    public Topic find(String name) {
        return topics.get(name);
    }

    /** Returns all topics in name order. */
    public List<Topic> all() {
        return List.copyOf(topics.values());
    }
}
