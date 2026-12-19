package broker.handler;

import broker.log.ProducerIds;
import broker.protocol.ErrorCode;
import broker.protocol.InitProducerIdRequest;
import broker.protocol.InitProducerIdResponse;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/** Gives producers the ID they need to number their messages. */
public final class InitProducerIdHandler {
    private static final Logger LOG = System.getLogger(InitProducerIdHandler.class.getName());
    private static final short NONE = -1;

    private final ProducerIds ids;

    public InitProducerIdHandler(ProducerIds ids) {
        this.ids = ids;
    }

    public InitProducerIdResponse handle(InitProducerIdRequest request) {
        if (request.transactionalId() != null) {
            return new InitProducerIdResponse(ErrorCode.INVALID_REQUEST, NONE, NONE); // no transactions
        }
        try {
            return new InitProducerIdResponse(ErrorCode.NONE, ids.next(), (short) 0);
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot reserve producer IDs", e);
            return new InitProducerIdResponse(ErrorCode.STORAGE_ERROR, NONE, NONE);
        }
    }
}
