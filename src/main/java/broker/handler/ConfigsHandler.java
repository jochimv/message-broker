package broker.handler;

import broker.log.Retention;
import broker.protocol.AlterConfigsRequest;
import broker.protocol.AlterConfigsRequest.Change;
import broker.protocol.AlterConfigsResponse;
import broker.protocol.ConfigResource;
import broker.protocol.DescribeConfigsRequest;
import broker.protocol.DescribeConfigsRequest.Query;
import broker.protocol.DescribeConfigsResponse;
import broker.protocol.DescribeConfigsResponse.Entry;
import broker.protocol.ErrorCode;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import broker.topic.TopicSettings;
import broker.util.LogText;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;
import java.util.List;

/** Shows and changes the settings of topics. The broker's own settings are only set at startup. */
public final class ConfigsHandler {
    private static final Logger LOG = System.getLogger(ConfigsHandler.class.getName());
    private static final String ONLY_TOPICS = "Only topics have settings that clients can use";
    private static final String NO_SUCH_TOPIC = "There is no such topic";

    private final TopicRegistry topics;
    private final Retention ofBroker;

    /** @param ofBroker applies to topics without their own settings */
    public ConfigsHandler(TopicRegistry topics, Retention ofBroker) {
        this.topics = topics;
        this.ofBroker = ofBroker;
    }

    public DescribeConfigsResponse describe(DescribeConfigsRequest request) {
        return new DescribeConfigsResponse(request.queries().stream().distinct().map(this::describe).toList());
    }

    private DescribeConfigsResponse.Result describe(Query query) {
        ConfigResource resource = query.resource();
        if (resource.type() != ConfigResource.TOPIC) {
            return new DescribeConfigsResponse.Result(resource, ErrorCode.INVALID_REQUEST, ONLY_TOPICS, List.of());
        }
        Topic topic = topics.find(resource.name());
        if (topic == null) {
            return new DescribeConfigsResponse.Result(resource, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, NO_SUCH_TOPIC,
                    List.of());
        }
        TopicSettings settings = topic.settings();
        return new DescribeConfigsResponse.Result(resource, ErrorCode.NONE, null, TopicSettings.NAMES.stream()
                .filter(name -> query.names() == null || query.names().contains(name))
                .map(name -> new Entry(name, settings.effective(name, ofBroker), settings.isSet(name)))
                .toList());
    }

    /** All changes of one topic are made together or not at all. */
    public AlterConfigsResponse alter(AlterConfigsRequest request) {
        return new AlterConfigsResponse(request.changes().stream()
                .map(change -> alter(change, request.validateOnly()))
                .toList());
    }

    private AlterConfigsResponse.Result alter(Change change, boolean validateOnly) {
        ConfigResource resource = change.resource();
        if (resource.type() != ConfigResource.TOPIC) {
            return new AlterConfigsResponse.Result(resource, ErrorCode.INVALID_REQUEST, ONLY_TOPICS);
        }
        try {
            boolean found;
            if (validateOnly) {
                apply(change, TopicSettings.DEFAULT);
                found = topics.find(resource.name()) != null;
            } else {
                found = topics.changeSettings(resource.name(), settings -> apply(change, settings));
            }
            return found ? new AlterConfigsResponse.Result(resource, ErrorCode.NONE, null)
                    : new AlterConfigsResponse.Result(resource, ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, NO_SUCH_TOPIC);
        } catch (IllegalArgumentException e) {
            return new AlterConfigsResponse.Result(resource, ErrorCode.INVALID_CONFIG, e.getMessage());
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot save the settings of topic " + resource.name(), e);
            return new AlterConfigsResponse.Result(resource, ErrorCode.STORAGE_ERROR, "The change could not be saved");
        }
    }

    private static TopicSettings apply(Change change, TopicSettings settings) {
        TopicSettings changed = settings;
        for (AlterConfigsRequest.Entry entry : change.entries()) {
            changed = switch (entry.operation()) {
                case AlterConfigsRequest.SET -> changed.with(entry.name(), entry.value());
                case AlterConfigsRequest.DELETE -> changed.with(entry.name(), null);
                default -> throw new IllegalArgumentException(LogText.of(entry.name()) + " is not a list");
            };
        }
        return changed;
    }
}
