package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import broker.auth.Access;
import broker.auth.Permissions;
import broker.protocol.AddPartitionsToTxnRequest;
import broker.protocol.ConfigResource;
import broker.protocol.DescribeConfigsRequest;
import broker.protocol.DescribeConfigsResponse;
import broker.protocol.DescribeLogDirsRequest;
import broker.protocol.DescribeLogDirsResponse;
import broker.protocol.ErrorCode;
import broker.protocol.FetchRequest;
import broker.protocol.FetchResponse;
import broker.protocol.MetadataRequest;
import broker.protocol.MetadataResponse;
import broker.protocol.MetadataResponse.TopicEntry;
import broker.protocol.OffsetCommitRequest;
import broker.protocol.OffsetCommitResponse;
import broker.protocol.OffsetFetchRequest;
import broker.protocol.ProduceRequest;
import broker.protocol.ProduceResponse;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Requests that are partly allowed. RandomRequestsTest covers users who may do nothing. */
class GuardTest {
    private static final ErrorCode TOPIC = ErrorCode.TOPIC_AUTHORIZATION_FAILED;

    @TempDir
    Path dir;

    private Guard guard;

    @BeforeEach
    void createGuard() throws IOException {
        Path file = Files.writeString(dir.resolve("p"), "ann: read in, write out, group g, transaction x");
        guard = new Guard(Permissions.load(file).of("ann"));
    }

    @Test
    void theHandlerOnlySeesTopicsThatMayBeWritten() {
        ProduceRequest request = new ProduceRequest((short) 1, List.of("in", "out", "other").stream()
                .map(name -> new ProduceRequest.TopicData(name, List.of(new ProduceRequest.PartitionData(3, null))))
                .toList());
        List<String> seen = new ArrayList<>();
        ProduceResponse response = guard.produce(request, allowed -> {
            allowed.topics().forEach(topic -> seen.add(topic.name()));
            return new ProduceResponse(List.of());
        });
        assertEquals(List.of("out"), seen);
        assertEquals(List.of("in", "other"), response.topics().stream().map(ProduceResponse.TopicResult::name).toList());
        assertEquals(TOPIC, response.topics().get(0).partitions().get(0).error());
        assertEquals(3, response.topics().get(0).partitions().get(0).index());
    }

    @Test
    void onlyAdministratorsSeeWhereMessagesAreStored() {
        DescribeLogDirsRequest request = new DescribeLogDirsRequest(null);
        assertEquals(DescribeLogDirsResponse.failed(ErrorCode.CLUSTER_AUTHORIZATION_FAILED),
                guard.describeLogDirs(request, allowed -> {
                    throw new AssertionError("The handler must not be asked");
                }));
        DescribeLogDirsResponse answer = DescribeLogDirsResponse.failed(ErrorCode.NONE);
        assertEquals(answer, new Guard(Access.ALL).describeLogDirs(request, allowed -> answer));
    }

    @Test
    void refusedReadersDoNotWait() {
        FetchRequest request = new FetchRequest(5000, 1, 100, false, 0, List.of(
                new FetchRequest.TopicFetch("in", List.of()),
                new FetchRequest.TopicFetch("out", List.of(new FetchRequest.PartitionFetch(0, 0, 100)))));
        FetchResponse response = guard.fetch(request, allowed -> {
            assertEquals(List.of(new FetchRequest.TopicFetch("in", List.of())), allowed.topics());
            assertEquals(0, allowed.maxWaitMillis());
            return new FetchResponse(ErrorCode.NONE, List.of(new FetchResponse.TopicResult("in", List.of())));
        });
        assertEquals(List.of("in", "out"), response.topics().stream().map(FetchResponse.TopicResult::name).toList());
        assertEquals(TOPIC, response.topics().get(1).partitions().get(0).error());
    }

    @Test
    void otherTopicsAreNotListed() {
        MetadataResponse all = new MetadataResponse(List.of(), 0, List.of("in", "other", "out").stream()
                .map(name -> new TopicEntry(ErrorCode.NONE, name, List.of())).toList());
        assertEquals(List.of("in", "out"), guard.metadata(new MetadataRequest(null), request -> all).topics().stream()
                .map(TopicEntry::name).toList());
        assertEquals(List.of(new TopicEntry(TOPIC, "other", List.of()), new TopicEntry(TOPIC, "no such", List.of())),
                guard.metadata(new MetadataRequest(List.of("other", "no such", "other")),
                        request -> new MetadataResponse(List.of(), 0, List.of())).topics());
    }

    @Test
    void offsetsNeedTheGroupAndTheTopic() {
        List<OffsetCommitRequest.TopicCommit> topics = List.of(
                new OffsetCommitRequest.TopicCommit("in", List.of(new OffsetCommitRequest.PartitionCommit(0, 1, ""))),
                new OffsetCommitRequest.TopicCommit("out", List.of(new OffsetCommitRequest.PartitionCommit(0, 1, ""))));
        OffsetCommitResponse own = guard.commitOffsets(new OffsetCommitRequest("g", 1, "m", null, topics), allowed -> {
            assertEquals(topics.subList(0, 1), allowed.topics());
            return new OffsetCommitResponse(List.of());
        });
        assertEquals(TOPIC, own.topics().get(0).partitions().get(0).error());
        OffsetCommitResponse other = guard.commitOffsets(new OffsetCommitRequest("h", 1, "m", null, topics),
                GuardTest::mustNotBeCalled);
        assertTrue(other.topics().stream().allMatch(
                topic -> topic.partitions().get(0).error() == ErrorCode.GROUP_AUTHORIZATION_FAILED));
        assertEquals(2, other.topics().size());
        assertEquals(ErrorCode.GROUP_AUTHORIZATION_FAILED,
                guard.fetchOffsets(new OffsetFetchRequest("h", null), GuardTest::mustNotBeCalled).error());
    }

    @Test
    void partitionsAreAddedToATransactionTogetherOrNotAtAll() {
        List<AddPartitionsToTxnRequest.TopicPartitions> topics = List.of(
                new AddPartitionsToTxnRequest.TopicPartitions("out", List.of(0)),
                new AddPartitionsToTxnRequest.TopicPartitions("in", List.of(0)));
        assertEquals(List.of(ErrorCode.OPERATION_NOT_ATTEMPTED, TOPIC), errors("x", topics));
        ErrorCode refused = ErrorCode.TRANSACTIONAL_ID_AUTHORIZATION_FAILED;
        assertEquals(List.of(refused, refused), errors("y", topics));
    }

    private List<ErrorCode> errors(String id, List<AddPartitionsToTxnRequest.TopicPartitions> topics) {
        return guard.addPartitions(new AddPartitionsToTxnRequest(id, 1, (short) 0, topics), GuardTest::mustNotBeCalled)
                .topics().stream().map(topic -> topic.partitions().get(0).error()).toList();
    }

    @Test
    void settingsAreShownOnlyForVisibleTopics() {
        List<DescribeConfigsRequest.Query> queries = List.of(
                new DescribeConfigsRequest.Query(new ConfigResource(ConfigResource.TOPIC, "in"), null),
                new DescribeConfigsRequest.Query(new ConfigResource(ConfigResource.TOPIC, "other"), null),
                new DescribeConfigsRequest.Query(new ConfigResource((byte) 4, "in"), null));
        DescribeConfigsResponse response = guard.describeConfigs(new DescribeConfigsRequest(queries), allowed -> {
            assertEquals(queries.subList(0, 1), allowed.queries());
            return new DescribeConfigsResponse(List.of());
        });
        assertEquals(List.of(TOPIC, ErrorCode.CLUSTER_AUTHORIZATION_FAILED),
                response.results().stream().map(DescribeConfigsResponse.Result::error).toList());
    }

    @Test
    void nothingIsRefusedForAdministrators() {
        MetadataRequest request = new MetadataRequest(List.of("a", "b"));
        MetadataResponse response = new MetadataResponse(List.of(), 0, List.of());
        assertEquals(response, new Guard(Access.ALL).metadata(request, allowed -> {
            assertEquals(request, allowed);
            return response;
        }));
    }

    private static <T, R> R mustNotBeCalled(T request) {
        throw new AssertionError("The handler got " + request);
    }
}
