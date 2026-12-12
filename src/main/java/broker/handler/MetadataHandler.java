package broker.handler;

import broker.protocol.ErrorCode;
import broker.protocol.MetadataRequest;
import broker.protocol.MetadataResponse;
import broker.protocol.MetadataResponse.Node;
import broker.protocol.MetadataResponse.Partition;
import broker.protocol.MetadataResponse.TopicEntry;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.stream.IntStream;

/** Presents this server as the only broker, the controller, and the leader of every partition. */
public final class MetadataHandler {
    /** Leadership never changes on a single server. */
    private static final int LEADER_EPOCH = 0;

    private final BrokerIdentity identity;
    private final TopicRegistry topics;

    public MetadataHandler(BrokerIdentity identity, TopicRegistry topics) {
        this.identity = identity;
        this.topics = topics;
    }

    public MetadataResponse handle(MetadataRequest request) {
        List<TopicEntry> entries;
        if (request.topics() == null) {
            entries = topics.all().stream().map(this::describe).toList();
        } else {
            // Repeated names are answered once, so a small request cannot ask for a huge response.
            entries = new LinkedHashSet<>(request.topics()).stream().map(this::describe).toList();
        }
        Node self = new Node(identity.id(), identity.host(), identity.port());
        return new MetadataResponse(List.of(self), identity.id(), entries);
    }

    private TopicEntry describe(String name) {
        Topic topic = topics.find(name);
        if (topic == null) {
            return new TopicEntry(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, name, List.of());
        }
        return describe(topic);
    }

    private TopicEntry describe(Topic topic) {
        List<Integer> onlyThisBroker = List.of(identity.id());
        List<Partition> partitions = IntStream.range(0, topic.partitionCount())
                .mapToObj(i -> new Partition(i, identity.id(), LEADER_EPOCH, onlyThisBroker, onlyThisBroker))
                .toList();
        return new TopicEntry(ErrorCode.NONE, topic.name(), partitions);
    }
}
