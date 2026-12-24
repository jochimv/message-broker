package broker.app;

import broker.group.CommittedOffset;
import broker.group.TopicPartition;
import broker.handler.Stores;
import broker.log.PartitionLog;
import broker.net.BrokerServer;
import broker.protocol.ApiKey;
import broker.topic.Topic;
import java.util.Comparator;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.ToLongFunction;

/** Describes the running broker in the text format of Prometheus. Reading it changes nothing. */
final class MetricsPage {
    private static final Runtime RUNTIME = Runtime.getRuntime();

    private final StringBuilder text = new StringBuilder();

    private MetricsPage() {
    }

    static String write(BrokerServer server, Stores stores) {
        MetricsPage page = new MetricsPage();
        page.writeServer(server);
        page.writePartitions(stores);
        page.writeGroups(stores);
        return page.text.toString();
    }

    private void writeServer(BrokerServer server) {
        describe("broker_connections", "gauge", "Open connections of clients");
        add("broker_connections", "", server.connectionCount());
        describe("broker_memory_used_bytes", "gauge", "Memory used by Java objects, including unused ones");
        add("broker_memory_used_bytes", "", RUNTIME.totalMemory() - RUNTIME.freeMemory());
        describe("broker_memory_max_bytes", "gauge", "The limit for broker_memory_used_bytes");
        add("broker_memory_max_bytes", "", RUNTIME.maxMemory());

        writeTraffic("broker_requests_total", "Answered requests", api -> server.traffic().total(api).requests());
        writeTraffic("broker_received_bytes_total", "Size of the requests",
                api -> server.traffic().total(api).receivedBytes());
        writeTraffic("broker_sent_bytes_total", "Size of the responses",
                api -> server.traffic().total(api).sentBytes());
        describe("broker_request_seconds_total", "counter",
                "Time spent on requests, including the time that some wait for messages or group members");
        for (ApiKey api : ApiKey.values()) {
            add("broker_request_seconds_total", label("type", api.name()), server.traffic().total(api).seconds());
        }
    }

    private void writeTraffic(String name, String help, ToLongFunction<ApiKey> value) {
        describe(name, "counter", help);
        for (ApiKey api : ApiKey.values()) {
            add(name, label("type", api.name()), value.applyAsLong(api));
        }
    }

    private void writePartitions(Stores stores) {
        Map<String, PartitionLog> logs = new TreeMap<>();
        stores.logs().forEachOpen((topic, partition, log) -> logs.put(partitionLabels(topic, partition), log));
        writeLogs(logs, "broker_partition_start_offset", "Offset of the first message that is not deleted",
                PartitionLog::startOffset);
        writeLogs(logs, "broker_partition_end_offset", "Offset that the next message will get",
                PartitionLog::endOffset);
        writeLogs(logs, "broker_partition_bytes", "Size of the message files", PartitionLog::sizeInBytes);
        describe("broker_partitions_unavailable", "gauge", "Partitions that cannot be used, the log says why");
        add("broker_partitions_unavailable", "", stores.logs().unavailableCount());
    }

    private void writeLogs(Map<String, PartitionLog> logs, String name, String help,
            ToLongFunction<PartitionLog> value) {
        describe(name, "gauge", help);
        logs.forEach((labels, log) -> add(name, labels, value.applyAsLong(log)));
    }

    private void writeGroups(Stores stores) {
        Map<TopicPartition, Long> ends = new TreeMap<>(
                Comparator.comparing(TopicPartition::topic).thenComparing(TopicPartition::partition));
        stores.logs().forEachOpen((topic, partition, log) -> ends.put(new TopicPartition(topic, partition),
                log.endOffset()));
        StringBuilder lags = new StringBuilder();
        describe("broker_group_committed_offset", "gauge", "Offset of the next message that the group wants to read");
        for (String group : new TreeSet<>(stores.offsets().groupIds())) {
            Map<TopicPartition, CommittedOffset> offsets = stores.offsets().findAll(group);
            ends.forEach((partition, end) -> {
                CommittedOffset committed = offsets.get(partition);
                if (committed != null) {
                    String labels = label("group", group) + ","
                            + partitionLabels(partition.topic(), partition.partition());
                    add("broker_group_committed_offset", labels, committed.offset());
                    // Clients may commit any number, and may do so after the end was looked up.
                    appendLine(lags, "broker_group_lag", labels, String.valueOf(Math.max(0, end - committed.offset())));
                }
            });
        }
        describe("broker_group_lag", "gauge", "Messages that the group has not read yet");
        text.append(lags);
    }

    private static String partitionLabels(String topic, int partition) {
        return label("topic", topic) + "," + label("partition", String.valueOf(partition));
    }

    private void describe(String name, String type, String help) {
        text.append("# HELP ").append(name).append(' ').append(help).append('\n');
        text.append("# TYPE ").append(name).append(' ').append(type).append('\n');
    }

    private void add(String name, String labels, long value) {
        appendLine(text, name, labels, String.valueOf(value));
    }

    private void add(String name, String labels, double value) {
        appendLine(text, name, labels, String.valueOf(value));
    }

    private static void appendLine(StringBuilder target, String name, String labels, String value) {
        target.append(name);
        if (!labels.isEmpty()) {
            target.append('{').append(labels).append('}');
        }
        target.append(' ').append(value).append('\n');
    }

    /** Clients choose the names of groups, so they can contain anything. */
    static String label(String name, String value) {
        return name + "=\"" + value.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n") + "\"";
    }
}
