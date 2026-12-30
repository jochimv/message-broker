package broker.handler;

import broker.auth.Access;
import broker.protocol.AddOffsetsToTxnRequest;
import broker.protocol.AddPartitionsToTxnRequest;
import broker.protocol.AlterConfigsRequest;
import broker.protocol.AlterConfigsResponse;
import broker.protocol.ConfigResource;
import broker.protocol.CreatePartitionsRequest;
import broker.protocol.CreatePartitionsResponse;
import broker.protocol.CreateTopicsRequest;
import broker.protocol.CreateTopicsResponse;
import broker.protocol.DeleteGroupsRequest;
import broker.protocol.DeleteGroupsResponse;
import broker.protocol.DeleteRecordsRequest;
import broker.protocol.DeleteRecordsResponse;
import broker.protocol.DeleteTopicsRequest;
import broker.protocol.DeleteTopicsResponse;
import broker.protocol.DescribeConfigsRequest;
import broker.protocol.DescribeConfigsResponse;
import broker.protocol.DescribeGroupsRequest;
import broker.protocol.DescribeGroupsResponse;
import broker.protocol.DescribeLogDirsRequest;
import broker.protocol.DescribeLogDirsResponse;
import broker.protocol.DescribeTransactionsRequest;
import broker.protocol.DescribeTransactionsResponse;
import broker.protocol.EndTxnRequest;
import broker.protocol.ErrorCode;
import broker.protocol.ErrorOnlyResponse;
import broker.protocol.FetchRequest;
import broker.protocol.FetchResponse;
import broker.protocol.FindCoordinatorRequest;
import broker.protocol.FindCoordinatorResponse;
import broker.protocol.HeartbeatRequest;
import broker.protocol.InitProducerIdRequest;
import broker.protocol.InitProducerIdResponse;
import broker.protocol.JoinGroupRequest;
import broker.protocol.JoinGroupResponse;
import broker.protocol.LeaveGroupRequest;
import broker.protocol.LeaveGroupResponse;
import broker.protocol.ListGroupsResponse;
import broker.protocol.ListOffsetsRequest;
import broker.protocol.ListOffsetsResponse;
import broker.protocol.ListTransactionsResponse;
import broker.protocol.MetadataRequest;
import broker.protocol.MetadataResponse;
import broker.protocol.OffsetCommitRequest;
import broker.protocol.OffsetCommitResponse;
import broker.protocol.OffsetDeleteRequest;
import broker.protocol.OffsetDeleteResponse;
import broker.protocol.OffsetFetchRequest;
import broker.protocol.OffsetFetchResponse;
import broker.protocol.PartitionErrorsResponse;
import broker.protocol.ProduceRequest;
import broker.protocol.ProduceResponse;
import broker.protocol.SyncGroupRequest;
import broker.protocol.SyncGroupResponse;
import broker.protocol.TxnOffsetCommitRequest;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * Stands between a user and the handlers. A handler only gets the part of a request that the user may do, and the
 * answer says for the rest that it was refused. All decisions about this are here, so the handlers know nothing of it.
 */
public final class Guard {
    private static final ErrorCode TOPIC = ErrorCode.TOPIC_AUTHORIZATION_FAILED;
    private static final ErrorCode GROUP = ErrorCode.GROUP_AUTHORIZATION_FAILED;
    private static final ErrorCode TRANSACTION = ErrorCode.TRANSACTIONAL_ID_AUTHORIZATION_FAILED;
    private static final String MESSAGE = "This user is not allowed to do that";
    private static final int UNKNOWN = -1;

    private final Access access;

    public Guard(Access access) {
        this.access = access;
    }

    /** A request with several parts, for example topics. */
    private record Parts<T>(List<T> allowed, List<T> refused) {

        static <T> Parts<T> split(List<T> all, Predicate<T> isAllowed) {
            return new Parts<>(all.stream().filter(isAllowed).toList(),
                    all.stream().filter(isAllowed.negate()).toList());
        }

        <R> List<R> addRefused(List<R> results, Function<T, R> refusal) {
            if (refused.isEmpty()) {
                return results;
            }
            List<R> all = new ArrayList<>(results);
            refused.stream().map(refusal).forEach(all::add);
            return all;
        }
    }

    private static <P, R> List<R> forEach(List<P> partitions, Function<P, R> refusal) {
        return partitions.stream().map(refusal).toList();
    }

    // Messages

    public ProduceResponse produce(ProduceRequest request, Function<ProduceRequest, ProduceResponse> handler) {
        var topics = Parts.split(request.topics(), topic -> access.canWrite(topic.name()));
        ProduceResponse response = handler.apply(new ProduceRequest(request.acks(), topics.allowed));
        return new ProduceResponse(topics.addRefused(response.topics(),
                topic -> new ProduceResponse.TopicResult(topic.name(), forEach(topic.partitions(),
                        partition -> new ProduceResponse.PartitionResult(partition.index(), TOPIC, UNKNOWN, UNKNOWN,
                                MESSAGE)))));
    }

    public FetchResponse fetch(FetchRequest request, Function<FetchRequest, FetchResponse> handler) {
        var topics = Parts.split(request.topics(), topic -> access.canRead(topic.name()));
        // A refusal is worth telling at once, instead of waiting for messages in the other topics.
        FetchResponse response = handler.apply(new FetchRequest(topics.refused.isEmpty() ? request.maxWaitMillis() : 0,
                request.minBytes(), request.maxBytes(), request.onlyCommitted(), request.sessionId(), topics.allowed));
        return response.error() != ErrorCode.NONE ? response : new FetchResponse(ErrorCode.NONE,
                topics.addRefused(response.topics(),
                        topic -> new FetchResponse.TopicResult(topic.name(), forEach(topic.partitions(),
                                partition -> new FetchResponse.PartitionResult(partition.index(), TOPIC, UNKNOWN,
                                        UNKNOWN, UNKNOWN, List.of(), new byte[0])))));
    }

    public ListOffsetsResponse listOffsets(ListOffsetsRequest request,
            Function<ListOffsetsRequest, ListOffsetsResponse> handler) {
        var topics = Parts.split(request.topics(), topic -> access.canRead(topic.name()));
        ListOffsetsResponse response = handler.apply(new ListOffsetsRequest(request.onlyCommitted(), topics.allowed));
        return new ListOffsetsResponse(topics.addRefused(response.topics(),
                topic -> new ListOffsetsResponse.TopicResult(topic.name(), forEach(topic.partitions(),
                        partition -> new ListOffsetsResponse.PartitionResult(partition.index(), TOPIC, UNKNOWN,
                                UNKNOWN, UNKNOWN)))));
    }

    public DeleteRecordsResponse deleteRecords(DeleteRecordsRequest request,
            Function<DeleteRecordsRequest, DeleteRecordsResponse> handler) {
        var topics = Parts.split(request.topics(), topic -> access.isAdmin());
        return new DeleteRecordsResponse(topics.addRefused(
                handler.apply(new DeleteRecordsRequest(topics.allowed)).topics(),
                topic -> new DeleteRecordsResponse.TopicResult(topic.name(), forEach(topic.partitions(),
                        partition -> new DeleteRecordsResponse.PartitionResult(partition.index(), UNKNOWN, TOPIC)))));
    }

    // Topics

    /** A list of all topics leaves out those that the user may not see. */
    public MetadataResponse metadata(MetadataRequest request, Function<MetadataRequest, MetadataResponse> handler) {
        if (request.topics() == null) {
            MetadataResponse response = handler.apply(request);
            return new MetadataResponse(response.brokers(), response.controllerId(), response.topics().stream()
                    .filter(topic -> access.canSee(topic.name())).toList());
        }
        var topics = Parts.split(request.topics().stream().distinct().toList(), access::canSee);
        MetadataResponse response = handler.apply(new MetadataRequest(topics.allowed));
        return new MetadataResponse(response.brokers(), response.controllerId(), topics.addRefused(response.topics(),
                name -> new MetadataResponse.TopicEntry(TOPIC, name, List.of())));
    }

    public CreateTopicsResponse createTopics(CreateTopicsRequest request,
            Function<CreateTopicsRequest, CreateTopicsResponse> handler) {
        var topics = Parts.split(request.topics(), topic -> access.isAdmin());
        return new CreateTopicsResponse(topics.addRefused(
                handler.apply(new CreateTopicsRequest(topics.allowed, request.validateOnly())).topics(),
                topic -> new CreateTopicsResponse.TopicResult(topic.name(), TOPIC, MESSAGE)));
    }

    public CreatePartitionsResponse createPartitions(CreatePartitionsRequest request,
            Function<CreatePartitionsRequest, CreatePartitionsResponse> handler) {
        var topics = Parts.split(request.topics(), topic -> access.isAdmin());
        return new CreatePartitionsResponse(topics.addRefused(
                handler.apply(new CreatePartitionsRequest(topics.allowed, request.validateOnly())).topics(),
                topic -> new CreatePartitionsResponse.TopicResult(topic.name(), TOPIC, MESSAGE)));
    }

    public DeleteTopicsResponse deleteTopics(DeleteTopicsRequest request,
            Function<DeleteTopicsRequest, DeleteTopicsResponse> handler) {
        var topics = Parts.split(request.topics(), topic -> access.isAdmin());
        return new DeleteTopicsResponse(topics.addRefused(
                handler.apply(new DeleteTopicsRequest(topics.allowed)).topics(),
                name -> new DeleteTopicsResponse.TopicResult(name, TOPIC)));
    }

    public DescribeConfigsResponse describeConfigs(DescribeConfigsRequest request,
            Function<DescribeConfigsRequest, DescribeConfigsResponse> handler) {
        var queries = Parts.split(request.queries(),
                query -> access.isAdmin() || isTopic(query.resource()) && access.canSee(query.resource().name()));
        return new DescribeConfigsResponse(queries.addRefused(
                handler.apply(new DescribeConfigsRequest(queries.allowed)).results(),
                query -> new DescribeConfigsResponse.Result(query.resource(), refusal(query.resource()), MESSAGE,
                        List.of())));
    }

    public AlterConfigsResponse alterConfigs(AlterConfigsRequest request,
            Function<AlterConfigsRequest, AlterConfigsResponse> handler) {
        var changes = Parts.split(request.changes(), change -> access.isAdmin());
        return new AlterConfigsResponse(changes.addRefused(
                handler.apply(new AlterConfigsRequest(changes.allowed, request.validateOnly())).results(),
                change -> new AlterConfigsResponse.Result(change.resource(), refusal(change.resource()), MESSAGE)));
    }

    public DescribeLogDirsResponse describeLogDirs(DescribeLogDirsRequest request,
            Function<DescribeLogDirsRequest, DescribeLogDirsResponse> handler) {
        return access.isAdmin() ? handler.apply(request)
                : DescribeLogDirsResponse.failed(ErrorCode.CLUSTER_AUTHORIZATION_FAILED);
    }

    private static boolean isTopic(ConfigResource resource) {
        return resource.type() == ConfigResource.TOPIC;
    }

    private static ErrorCode refusal(ConfigResource resource) {
        return isTopic(resource) ? TOPIC : ErrorCode.CLUSTER_AUTHORIZATION_FAILED;
    }

    // Groups

    public FindCoordinatorResponse findCoordinator(FindCoordinatorRequest request,
            Function<FindCoordinatorRequest, FindCoordinatorResponse> handler) {
        ErrorCode refusal = switch (request.keyType()) {
            case FindCoordinatorRequest.GROUP -> access.canUseGroup(request.key()) ? null : GROUP;
            case FindCoordinatorRequest.TRANSACTION -> access.canUseTransaction(request.key()) ? null : TRANSACTION;
            default -> null; // the handler does not know it either
        };
        return refusal == null ? handler.apply(request)
                : new FindCoordinatorResponse(refusal, MESSAGE, UNKNOWN, "", UNKNOWN);
    }

    public JoinGroupResponse joinGroup(JoinGroupRequest request,
            Function<JoinGroupRequest, JoinGroupResponse> handler) {
        return access.canUseGroup(request.groupId()) ? handler.apply(request)
                : JoinGroupResponse.failed(GROUP, request.memberId());
    }

    public SyncGroupResponse syncGroup(SyncGroupRequest request,
            Function<SyncGroupRequest, SyncGroupResponse> handler) {
        return access.canUseGroup(request.groupId()) ? handler.apply(request) : SyncGroupResponse.failed(GROUP);
    }

    public ErrorOnlyResponse heartbeat(HeartbeatRequest request,
            Function<HeartbeatRequest, ErrorOnlyResponse> handler) {
        return access.canUseGroup(request.groupId()) ? handler.apply(request) : new ErrorOnlyResponse(GROUP);
    }

    public LeaveGroupResponse leaveGroup(LeaveGroupRequest request,
            Function<LeaveGroupRequest, LeaveGroupResponse> handler) {
        return access.canUseGroup(request.groupId()) ? handler.apply(request)
                : new LeaveGroupResponse(forEach(request.members(),
                        member -> new LeaveGroupResponse.Result(member, GROUP)));
    }

    /** Whoever commits an offset claims to have read the messages before it. */
    public OffsetCommitResponse commitOffsets(OffsetCommitRequest request,
            Function<OffsetCommitRequest, OffsetCommitResponse> handler) {
        boolean isMember = access.canUseGroup(request.groupId());
        var topics = Parts.split(request.topics(), topic -> isMember && access.canRead(topic.name()));
        List<OffsetCommitResponse.TopicResult> results = !isMember ? List.of()
                : handler.apply(new OffsetCommitRequest(request.groupId(), request.generation(), request.memberId(),
                        request.instanceId(), topics.allowed)).topics();
        return new OffsetCommitResponse(topics.addRefused(results,
                topic -> new OffsetCommitResponse.TopicResult(topic.name(), forEach(topic.partitions(),
                        partition -> new OffsetCommitResponse.PartitionResult(partition.index(),
                                isMember ? TOPIC : GROUP)))));
    }

    public OffsetFetchResponse fetchOffsets(OffsetFetchRequest request,
            Function<OffsetFetchRequest, OffsetFetchResponse> handler) {
        if (access.canUseGroup(request.groupId())) {
            return handler.apply(request);
        }
        List<OffsetFetchRequest.TopicQuery> topics = request.topics() == null ? List.of() : request.topics();
        return new OffsetFetchResponse(GROUP, topics.stream()
                .map(topic -> new OffsetFetchResponse.TopicResult(topic.name(), forEach(topic.partitions(),
                        index -> new OffsetFetchResponse.PartitionResult(index, UNKNOWN, "", GROUP))))
                .toList());
    }

    public ListGroupsResponse listGroups(Supplier<ListGroupsResponse> handler) {
        return new ListGroupsResponse(handler.get().groups().stream()
                .filter(group -> access.canUseGroup(group.id())).toList());
    }

    public DescribeGroupsResponse describeGroups(DescribeGroupsRequest request,
            Function<DescribeGroupsRequest, DescribeGroupsResponse> handler) {
        var groups = Parts.split(request.groups().stream().distinct().toList(), access::canUseGroup);
        return new DescribeGroupsResponse(groups.addRefused(
                handler.apply(new DescribeGroupsRequest(groups.allowed)).groups(),
                id -> new DescribeGroupsResponse.DescribedGroup(GROUP, id, "", "", "", List.of())));
    }

    public DeleteGroupsResponse deleteGroups(DeleteGroupsRequest request,
            Function<DeleteGroupsRequest, DeleteGroupsResponse> handler) {
        var groups = Parts.split(request.groups(), id -> access.isAdmin());
        return new DeleteGroupsResponse(groups.addRefused(
                handler.apply(new DeleteGroupsRequest(groups.allowed)).groups(),
                id -> new DeleteGroupsResponse.GroupResult(id, GROUP)));
    }

    public OffsetDeleteResponse deleteOffsets(OffsetDeleteRequest request,
            Function<OffsetDeleteRequest, OffsetDeleteResponse> handler) {
        return access.isAdmin() ? handler.apply(request) : new OffsetDeleteResponse(GROUP, List.of());
    }

    // Transactions

    /** Everybody may number messages. That needs an ID too, but not a transactional one. */
    public InitProducerIdResponse initProducerId(InitProducerIdRequest request,
            Function<InitProducerIdRequest, InitProducerIdResponse> handler) {
        return request.transactionalId() == null || access.canUseTransaction(request.transactionalId())
                ? handler.apply(request) : new InitProducerIdResponse(TRANSACTION, UNKNOWN, (short) UNKNOWN);
    }

    /** Partitions are added together or not at all. */
    public PartitionErrorsResponse addPartitions(AddPartitionsToTxnRequest request,
            Function<AddPartitionsToTxnRequest, PartitionErrorsResponse> handler) {
        boolean isOwner = access.canUseTransaction(request.transactionalId());
        if (isOwner && request.topics().stream().allMatch(topic -> access.canWrite(topic.name()))) {
            return handler.apply(request);
        }
        return new PartitionErrorsResponse(request.topics().stream().map(topic -> {
            ErrorCode error = !isOwner ? TRANSACTION
                    : access.canWrite(topic.name()) ? ErrorCode.OPERATION_NOT_ATTEMPTED : TOPIC;
            return new PartitionErrorsResponse.TopicResult(topic.name(), forEach(topic.partitions(),
                    index -> new PartitionErrorsResponse.PartitionResult(index, error)));
        }).toList());
    }

    public ErrorOnlyResponse addOffsets(AddOffsetsToTxnRequest request,
            Function<AddOffsetsToTxnRequest, ErrorOnlyResponse> handler) {
        if (!access.canUseTransaction(request.transactionalId())) {
            return new ErrorOnlyResponse(TRANSACTION);
        }
        return access.canUseGroup(request.groupId()) ? handler.apply(request) : new ErrorOnlyResponse(GROUP);
    }

    public ErrorOnlyResponse endTransaction(EndTxnRequest request,
            Function<EndTxnRequest, ErrorOnlyResponse> handler) {
        return access.canUseTransaction(request.transactionalId()) ? handler.apply(request)
                : new ErrorOnlyResponse(TRANSACTION);
    }

    public PartitionErrorsResponse commitTransactionOffsets(TxnOffsetCommitRequest request,
            Function<TxnOffsetCommitRequest, PartitionErrorsResponse> handler) {
        ErrorCode common = !access.canUseTransaction(request.transactionalId()) ? TRANSACTION
                : !access.canUseGroup(request.groupId()) ? GROUP : ErrorCode.NONE;
        var topics = Parts.split(request.topics(),
                topic -> common == ErrorCode.NONE && access.canRead(topic.name()));
        List<PartitionErrorsResponse.TopicResult> results = common != ErrorCode.NONE ? List.of()
                : handler.apply(new TxnOffsetCommitRequest(request.transactionalId(), request.groupId(),
                        request.producerId(), request.producerEpoch(), request.generation(), request.memberId(),
                        request.instanceId(), topics.allowed)).topics();
        return new PartitionErrorsResponse(topics.addRefused(results,
                topic -> new PartitionErrorsResponse.TopicResult(topic.name(), forEach(topic.partitions(),
                        partition -> new PartitionErrorsResponse.PartitionResult(partition.index(),
                                common == ErrorCode.NONE ? TOPIC : common)))));
    }

    public ListTransactionsResponse listTransactions(Supplier<ListTransactionsResponse> handler) {
        ListTransactionsResponse response = handler.get();
        return new ListTransactionsResponse(response.unknownStates(), response.transactions().stream()
                .filter(transaction -> access.canUseTransaction(transaction.transactionalId())).toList());
    }

    public DescribeTransactionsResponse describeTransactions(DescribeTransactionsRequest request,
            Function<DescribeTransactionsRequest, DescribeTransactionsResponse> handler) {
        var ids = Parts.split(request.transactionalIds().stream().distinct().toList(), access::canUseTransaction);
        return new DescribeTransactionsResponse(ids.addRefused(
                handler.apply(new DescribeTransactionsRequest(ids.allowed)).transactions(),
                id -> DescribeTransactionsResponse.Transaction.failed(id, TRANSACTION)));
    }
}
