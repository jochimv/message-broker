package broker.net;

import broker.group.GroupCoordinator;
import broker.group.OffsetExpiry;
import broker.group.OffsetStore;
import broker.handler.ApiVersionsHandler;
import broker.handler.AppendSignal;
import broker.handler.BrokerIdentity;
import broker.handler.ConfigsHandler;
import broker.handler.CreatePartitionsHandler;
import broker.handler.CreateTopicsHandler;
import broker.handler.DeleteRecordsHandler;
import broker.handler.DeleteTopicsHandler;
import broker.handler.FetchHandler;
import broker.handler.GroupAdminHandler;
import broker.handler.GroupHandler;
import broker.handler.GroupOffsetsHandler;
import broker.handler.InitProducerIdHandler;
import broker.handler.ListOffsetsHandler;
import broker.handler.Login;
import broker.handler.MetadataHandler;
import broker.handler.ProduceHandler;
import broker.handler.ResponseMemory;
import broker.handler.Stores;
import broker.handler.TransactionAdminHandler;
import broker.handler.TransactionHandler;
import broker.log.Retention;
import broker.protocol.AddOffsetsToTxnRequest;
import broker.protocol.AddPartitionsToTxnRequest;
import broker.protocol.AlterConfigsRequest;
import broker.protocol.ApiKey;
import broker.protocol.ApiVersionsRequest;
import broker.protocol.ApiVersionsResponse;
import broker.protocol.ByteReader;
import broker.protocol.ByteWriter;
import broker.protocol.CreatePartitionsRequest;
import broker.protocol.CreateTopicsRequest;
import broker.protocol.DeleteGroupsRequest;
import broker.protocol.DeleteRecordsRequest;
import broker.protocol.DeleteTopicsRequest;
import broker.protocol.DescribeConfigsRequest;
import broker.protocol.DescribeGroupsRequest;
import broker.protocol.DescribeTransactionsRequest;
import broker.protocol.EndTxnRequest;
import broker.protocol.FetchRequest;
import broker.protocol.FindCoordinatorRequest;
import broker.protocol.HeartbeatRequest;
import broker.protocol.InitProducerIdRequest;
import broker.protocol.JoinGroupRequest;
import broker.protocol.LeaveGroupRequest;
import broker.protocol.ListOffsetsRequest;
import broker.protocol.ListTransactionsRequest;
import broker.protocol.MetadataRequest;
import broker.protocol.OffsetCommitRequest;
import broker.protocol.OffsetDeleteRequest;
import broker.protocol.OffsetFetchRequest;
import broker.protocol.ProduceRequest;
import broker.protocol.ProduceResponse;
import broker.protocol.ProtocolException;
import broker.protocol.RequestHeader;
import broker.protocol.SaslAuthenticateRequest;
import broker.protocol.SaslHandshakeRequest;
import broker.protocol.SyncGroupRequest;
import broker.protocol.TxnOffsetCommitRequest;
import broker.topic.PartitionLogs;
import broker.topic.TopicRegistry;

/** Decodes one request frame, passes it to its handler and encodes the response frame. */
public final class RequestRouter {
    /** For responses that have had this field since version 0. */
    private static final short WITH_THROTTLE_TIME = 1;

    private final ApiVersionsHandler apiVersionsHandler = new ApiVersionsHandler();
    private final ProduceHandler produceHandler;
    private final FetchHandler fetchHandler;
    private final ListOffsetsHandler listOffsetsHandler;
    private final MetadataHandler metadataHandler;
    private final GroupHandler groupHandler;
    private final GroupOffsetsHandler groupOffsetsHandler;
    private final GroupAdminHandler groupAdminHandler;
    private final CreateTopicsHandler createTopicsHandler;
    private final DeleteTopicsHandler deleteTopicsHandler;
    private final DeleteRecordsHandler deleteRecordsHandler;
    private final CreatePartitionsHandler createPartitionsHandler;
    private final InitProducerIdHandler initProducerIdHandler;
    private final ConfigsHandler configsHandler;
    private final TransactionHandler transactionHandler;
    private final TransactionAdminHandler transactionAdminHandler;

    public RequestRouter(BrokerIdentity identity, Stores stores, Retention retention) {
        this(identity, stores, retention, Retention.UNLIMITED);
    }

    /** @param offsetsRetentionMillis how long to keep committed offsets of groups that are not used */
    public RequestRouter(BrokerIdentity identity, Stores stores, Retention retention, long offsetsRetentionMillis) {
        TopicRegistry topics = stores.topics();
        PartitionLogs logs = stores.logs();
        OffsetStore offsets = stores.offsets();
        AppendSignal signal = stores.signal();
        this.initProducerIdHandler = new InitProducerIdHandler(stores.producerIds(), stores.transactions());
        this.configsHandler = new ConfigsHandler(topics, retention);
        GroupCoordinator groups = new GroupCoordinator();
        if (offsetsRetentionMillis != Retention.UNLIMITED) {
            new OffsetExpiry(groups, offsets, offsetsRetentionMillis).start();
        }
        this.groupHandler = new GroupHandler(identity, groups);
        this.groupOffsetsHandler = new GroupOffsetsHandler(topics, groups, offsets);
        this.groupAdminHandler = new GroupAdminHandler(topics, groups, offsets);
        this.transactionHandler = new TransactionHandler(topics, groups, stores.transactions());
        this.transactionAdminHandler = new TransactionAdminHandler(stores.transactions());
        this.produceHandler = new ProduceHandler(logs, signal, stores.transactions());
        this.fetchHandler = new FetchHandler(logs, signal);
        this.listOffsetsHandler = new ListOffsetsHandler(logs);
        this.deleteRecordsHandler = new DeleteRecordsHandler(logs);
        this.metadataHandler = new MetadataHandler(identity, topics);
        this.createTopicsHandler = new CreateTopicsHandler(identity, topics);
        this.createPartitionsHandler = new CreatePartitionsHandler(identity, topics);
        this.deleteTopicsHandler = new DeleteTopicsHandler(topics, logs, offsets, signal);
        deleteTopicsHandler.finishInterrupted();
    }

    /** The type of a request that {@link #route} has accepted. */
    static ApiKey apiOf(byte[] frame) {
        return ApiKey.forId(new ByteReader(frame).readInt16());
    }

    /**
     * @param login of the connection that the request came from
     * @param memory for the response, to be given back once it is sent
     * @return the response without its length, or null if the client does not want one
     * @throws ProtocolException if the request is malformed or cannot be answered
     */
    ByteWriter route(byte[] frame, Login login, ResponseMemory.Share memory) {
        ByteReader in = new ByteReader(frame);
        RequestHeader header = RequestHeader.read(in);
        ApiKey api = ApiKey.forId(header.apiKey());
        if (api == null) {
            throw new ProtocolException("Unsupported API key " + header.apiKey());
        }
        if (!login.allows(api)) {
            throw new ProtocolException(api + " without a valid login");
        }

        ByteWriter out = new ByteWriter();
        out.writeInt32(header.correlationId());

        short version = header.apiVersion();
        if (!api.supports(version)) {
            if (api != ApiKey.API_VERSIONS) {
                throw new ProtocolException("Unsupported version " + version + " of " + api);
            }
            // The rest of the request has an unknown layout, so it is not read.
            apiVersionsHandler.handleUnsupportedVersion().write(out, (short) 0);
            return out;
        }

        String clientId = RequestHeader.readClientId(in, api.isFlexible(version));
        switch (api) {
            case PRODUCE -> {
                ProduceRequest request = ProduceRequest.read(in);
                in.expectEnd();
                ProduceResponse response = produceHandler.handle(request);
                if (request.acks() == 0) {
                    return null;
                }
                response.write(out, version);
            }
            case FETCH -> {
                FetchRequest request = FetchRequest.read(in, version);
                in.expectEnd();
                fetchHandler.handle(request, memory).write(out, version);
            }
            case LIST_OFFSETS -> {
                ListOffsetsRequest request = ListOffsetsRequest.read(in, version);
                in.expectEnd();
                listOffsetsHandler.handle(request).write(out, version);
            }
            case METADATA -> {
                MetadataRequest request = MetadataRequest.read(in, version);
                in.expectEnd();
                metadataHandler.handle(request).write(out, version);
            }
            case OFFSET_COMMIT -> {
                OffsetCommitRequest request = OffsetCommitRequest.read(in, version);
                in.expectEnd();
                groupOffsetsHandler.commit(request).write(out, version);
            }
            case OFFSET_FETCH -> {
                OffsetFetchRequest request = OffsetFetchRequest.read(in, version);
                in.expectEnd();
                groupOffsetsHandler.fetch(request).write(out, version);
            }
            case FIND_COORDINATOR -> {
                FindCoordinatorRequest request = FindCoordinatorRequest.read(in, version);
                in.expectEnd();
                groupHandler.findCoordinator(request).write(out, version);
            }
            case JOIN_GROUP -> {
                JoinGroupRequest request = JoinGroupRequest.read(in, version);
                in.expectEnd();
                // From version 4 on, clients know that a new member has to join twice.
                groupHandler.join(request, clientId, version >= 4).write(out, version);
            }
            case HEARTBEAT -> {
                HeartbeatRequest request = HeartbeatRequest.read(in, version);
                in.expectEnd();
                groupHandler.heartbeat(request).write(out, version);
            }
            case LEAVE_GROUP -> {
                LeaveGroupRequest request = LeaveGroupRequest.read(in, version);
                in.expectEnd();
                groupHandler.leave(request).write(out, version);
            }
            case SYNC_GROUP -> {
                SyncGroupRequest request = SyncGroupRequest.read(in, version);
                in.expectEnd();
                groupHandler.sync(request).write(out, version);
            }
            case DESCRIBE_GROUPS -> {
                DescribeGroupsRequest request = DescribeGroupsRequest.read(in, version);
                in.expectEnd();
                groupAdminHandler.describe(request).write(out, version);
            }
            case LIST_GROUPS -> {
                in.expectEnd(); // the request has no fields
                groupAdminHandler.list().write(out, version);
            }
            case CREATE_TOPICS -> {
                CreateTopicsRequest request = CreateTopicsRequest.read(in);
                in.expectEnd();
                createTopicsHandler.handle(request).write(out);
            }
            case DELETE_TOPICS -> {
                DeleteTopicsRequest request = DeleteTopicsRequest.read(in);
                in.expectEnd();
                deleteTopicsHandler.handle(request).write(out);
            }
            case ADD_PARTITIONS_TO_TXN -> {
                AddPartitionsToTxnRequest request = AddPartitionsToTxnRequest.read(in);
                in.expectEnd();
                transactionHandler.addPartitions(request).write(out, false);
            }
            case ADD_OFFSETS_TO_TXN -> {
                AddOffsetsToTxnRequest request = AddOffsetsToTxnRequest.read(in);
                in.expectEnd();
                transactionHandler.addOffsets(request).write(out, WITH_THROTTLE_TIME);
            }
            case END_TXN -> {
                EndTxnRequest request = EndTxnRequest.read(in);
                in.expectEnd();
                transactionHandler.end(request).write(out, WITH_THROTTLE_TIME);
            }
            case TXN_OFFSET_COMMIT -> {
                TxnOffsetCommitRequest request = TxnOffsetCommitRequest.read(in, version);
                in.expectEnd();
                boolean flexible = api.isFlexible(version);
                if (flexible) {
                    out.writeEmptyTaggedFields(); // the end of the response header
                }
                transactionHandler.commitOffsets(request).write(out, flexible);
            }
            case DESCRIBE_CONFIGS -> {
                DescribeConfigsRequest request = DescribeConfigsRequest.read(in, version);
                in.expectEnd();
                configsHandler.describe(request).write(out, version);
            }
            case INCREMENTAL_ALTER_CONFIGS -> {
                AlterConfigsRequest request = AlterConfigsRequest.read(in);
                in.expectEnd();
                configsHandler.alter(request).write(out);
            }
            case DELETE_RECORDS -> {
                DeleteRecordsRequest request = DeleteRecordsRequest.read(in);
                in.expectEnd();
                deleteRecordsHandler.handle(request).write(out);
            }
            case SASL_HANDSHAKE -> {
                SaslHandshakeRequest request = SaslHandshakeRequest.read(in);
                in.expectEnd();
                login.handshake(request).write(out);
            }
            case SASL_AUTHENTICATE -> {
                SaslAuthenticateRequest request = SaslAuthenticateRequest.read(in);
                in.expectEnd();
                login.authenticate(request).write(out, version);
            }
            case CREATE_PARTITIONS -> {
                CreatePartitionsRequest request = CreatePartitionsRequest.read(in);
                in.expectEnd();
                createPartitionsHandler.handle(request).write(out);
            }
            case INIT_PRODUCER_ID -> {
                InitProducerIdRequest request = InitProducerIdRequest.read(in);
                in.expectEnd();
                initProducerIdHandler.handle(request).write(out);
            }
            case DELETE_GROUPS -> {
                DeleteGroupsRequest request = DeleteGroupsRequest.read(in);
                in.expectEnd();
                groupAdminHandler.delete(request).write(out);
            }
            case OFFSET_DELETE -> {
                OffsetDeleteRequest request = OffsetDeleteRequest.read(in);
                in.expectEnd();
                groupAdminHandler.deleteOffsets(request).write(out);
            }
            case DESCRIBE_TRANSACTIONS -> {
                DescribeTransactionsRequest request = DescribeTransactionsRequest.read(in);
                in.expectEnd();
                out.writeEmptyTaggedFields(); // of the response header
                transactionAdminHandler.describe(request).write(out);
            }
            case LIST_TRANSACTIONS -> {
                ListTransactionsRequest request = ListTransactionsRequest.read(in, version);
                in.expectEnd();
                out.writeEmptyTaggedFields(); // of the response header
                transactionAdminHandler.list(request).write(out);
            }
            case API_VERSIONS -> {
                ApiVersionsRequest request = ApiVersionsRequest.read(in, version);
                in.expectEnd();
                // No tagged fields after the correlation ID: this response keeps the old header in every version.
                ApiVersionsResponse response = apiVersionsHandler.handle(request);
                response.write(out, version);
            }
        }
        return out;
    }
}
