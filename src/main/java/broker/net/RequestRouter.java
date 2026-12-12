package broker.net;

import broker.handler.ApiVersionsHandler;
import broker.handler.BrokerIdentity;
import broker.handler.CreateTopicsHandler;
import broker.handler.MetadataHandler;
import broker.protocol.ApiKey;
import broker.protocol.ApiVersionsRequest;
import broker.protocol.ApiVersionsResponse;
import broker.protocol.ByteReader;
import broker.protocol.ByteWriter;
import broker.protocol.CreateTopicsRequest;
import broker.protocol.MetadataRequest;
import broker.protocol.ProtocolException;
import broker.protocol.RequestHeader;
import broker.topic.TopicRegistry;

/** Decodes one request frame, passes it to its handler and encodes the response frame. */
public final class RequestRouter {
    private final ApiVersionsHandler apiVersionsHandler = new ApiVersionsHandler();
    private final MetadataHandler metadataHandler;
    private final CreateTopicsHandler createTopicsHandler;

    public RequestRouter(BrokerIdentity identity, TopicRegistry topics) {
        this.metadataHandler = new MetadataHandler(identity, topics);
        this.createTopicsHandler = new CreateTopicsHandler(identity, topics);
    }

    /**
     * @return the response without its length
     * @throws ProtocolException if the request is malformed or cannot be answered
     */
    byte[] route(byte[] frame) {
        ByteReader in = new ByteReader(frame);
        RequestHeader header = RequestHeader.read(in);
        ApiKey api = ApiKey.forId(header.apiKey());
        if (api == null) {
            throw new ProtocolException("Unsupported API key " + header.apiKey());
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
            return out.toByteArray();
        }

        RequestHeader.readClientId(in, api.isFlexible(version));
        switch (api) {
            case METADATA -> {
                MetadataRequest request = MetadataRequest.read(in, version);
                in.expectEnd();
                metadataHandler.handle(request).write(out, version);
            }
            case CREATE_TOPICS -> {
                CreateTopicsRequest request = CreateTopicsRequest.read(in);
                in.expectEnd();
                createTopicsHandler.handle(request).write(out);
            }
            case API_VERSIONS -> {
                ApiVersionsRequest request = ApiVersionsRequest.read(in, version);
                in.expectEnd();
                // No tagged fields after the correlation ID: this response keeps the old header in every version.
                ApiVersionsResponse response = apiVersionsHandler.handle(request);
                response.write(out, version);
            }
        }
        return out.toByteArray();
    }
}
