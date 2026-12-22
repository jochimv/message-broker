package broker.handler;

import broker.log.ProducerIds;
import broker.protocol.ErrorCode;
import broker.protocol.InitProducerIdRequest;
import broker.protocol.InitProducerIdResponse;
import broker.transaction.TransactionCoordinator;
import broker.transaction.TransactionCoordinator.InitResult;
import java.io.IOException;
import java.lang.System.Logger;
import java.lang.System.Logger.Level;

/** Gives producers the ID they need to number their messages. */
public final class InitProducerIdHandler {
    private static final Logger LOG = System.getLogger(InitProducerIdHandler.class.getName());
    private static final short NONE = -1;

    private final ProducerIds ids;
    private final TransactionCoordinator transactions;

    public InitProducerIdHandler(ProducerIds ids, TransactionCoordinator transactions) {
        this.ids = ids;
        this.transactions = transactions;
    }

    public InitProducerIdResponse handle(InitProducerIdRequest request) {
        if (request.transactionalId() != null) {
            InitResult result = transactions.init(request.transactionalId(), request.timeoutMillis());
            return new InitProducerIdResponse(result.error(), result.producerId(), result.producerEpoch());
        }
        try {
            return new InitProducerIdResponse(ErrorCode.NONE, ids.next(), (short) 0);
        } catch (IOException e) {
            LOG.log(Level.ERROR, "Cannot reserve producer IDs", e);
            return new InitProducerIdResponse(ErrorCode.STORAGE_ERROR, NONE, NONE);
        }
    }
}
