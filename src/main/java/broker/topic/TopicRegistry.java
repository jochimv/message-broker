package broker.topic;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.SortedMap;
import java.util.TreeMap;
import java.util.function.UnaryOperator;
import java.util.stream.Stream;

/**
 * All topics of this broker. A topic becomes visible only after it is safely on disk.
 *
 * <p>Deleting one takes two steps. {@link #startDeletion} hides it for good, but keeps its name taken. After its
 * data is gone, {@link #finishDeletion} frees the name. So a new topic never gets the data of an old one, even if
 * the broker crashes in between.
 */
public final class TopicRegistry {
    private final TopicFile file;

    /** Never modified, only replaced, so readers need no lock. */
    private volatile SortedMap<String, Topic> topics;
    private SortedMap<String, Topic> deleting; // guarded by this, and replaced like topics

    private TopicRegistry(TopicFile file, SortedMap<String, Topic> topics, SortedMap<String, Topic> deleting) {
        this.file = file;
        this.topics = topics;
        this.deleting = deleting;
    }

    /** Loads the topics from the data directory, creating the directory if needed. */
    public static TopicRegistry open(Path dataDir) throws IOException {
        Files.createDirectories(dataDir);
        TopicFile file = new TopicFile(dataDir);
        TopicFile.Content content = file.load();
        return new TopicRegistry(file, byName(content.topics()), byName(content.deleting()));
    }

    private static SortedMap<String, Topic> byName(List<Topic> list) {
        SortedMap<String, Topic> map = new TreeMap<>();
        for (Topic topic : list) {
            map.put(topic.name(), topic);
        }
        return Collections.unmodifiableSortedMap(map);
    }

    /**
     * @return false if the name is taken, see {@link #isTaken}
     * @throws IOException if the topic could not be saved; it is then not created
     */
    public synchronized boolean create(Topic topic) throws IOException {
        if (isTaken(topic.name())) {
            return false;
        }
        SortedMap<String, Topic> changed = new TreeMap<>(topics);
        changed.put(topic.name(), topic);
        replace(changed, deleting);
        return true;
    }

    /**
     * Whether a topic with this name exists or is not completely deleted yet. Upper and lower case make no difference:
     * names become directories, and on Windows and macOS two such topics would write to the same files.
     */
    public synchronized boolean isTaken(String name) {
        return Stream.concat(topics.keySet().stream(), deleting.keySet().stream()).anyMatch(name::equalsIgnoreCase);
    }

    /**
     * @param partitionCount the new total
     * @return false if there is no such topic, or if it already has as many partitions
     * @throws IOException if the change could not be saved; nothing has changed then
     */
    public synchronized boolean addPartitions(String name, int partitionCount) throws IOException {
        Topic topic = topics.get(name);
        if (topic == null || partitionCount <= topic.partitionCount()) {
            return false;
        }
        SortedMap<String, Topic> changed = new TreeMap<>(topics);
        changed.put(name, new Topic(name, partitionCount, topic.settings()));
        replace(changed, deleting);
        return true;
    }

    /**
     * @param change gets the current settings and returns the new ones
     * @return false if there is no such topic
     * @throws IOException if the change could not be saved; nothing has changed then
     */
    public synchronized boolean changeSettings(String name, UnaryOperator<TopicSettings> change) throws IOException {
        Topic topic = topics.get(name);
        if (topic == null) {
            return false;
        }
        SortedMap<String, Topic> changed = new TreeMap<>(topics);
        changed.put(name, new Topic(name, topic.partitionCount(), change.apply(topic.settings())));
        replace(changed, deleting);
        return true;
    }

    /**
     * Hides the topic, also after a restart.
     *
     * @return the topic, also if its deletion had started before, or null if it does not exist
     * @throws IOException if this could not be saved; nothing has changed then
     */
    public synchronized Topic startDeletion(String name) throws IOException {
        Topic topic = topics.get(name);
        if (topic == null) {
            return deleting.get(name);
        }
        SortedMap<String, Topic> remaining = new TreeMap<>(topics);
        remaining.remove(name);
        SortedMap<String, Topic> marked = new TreeMap<>(deleting);
        marked.put(name, topic);
        replace(remaining, marked);
        return topic;
    }

    /** Frees the name. Call this when no data of the topic is left. */
    public synchronized void finishDeletion(Topic topic) throws IOException {
        SortedMap<String, Topic> marked = new TreeMap<>(deleting);
        marked.remove(topic.name());
        replace(topics, marked);
    }

    /** Returns the topics whose deletion has started but not finished. */
    public synchronized List<Topic> deleting() {
        return List.copyOf(deleting.values());
    }

    private void replace(SortedMap<String, Topic> newTopics, SortedMap<String, Topic> newDeleting)
            throws IOException {
        file.save(newTopics.values(), newDeleting.values());
        topics = Collections.unmodifiableSortedMap(newTopics);
        deleting = Collections.unmodifiableSortedMap(newDeleting);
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
