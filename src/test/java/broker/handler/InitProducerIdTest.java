package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import broker.log.LogSettings;
import broker.protocol.ByteReader;
import broker.protocol.ErrorCode;
import broker.protocol.Hex;
import broker.protocol.InitProducerIdRequest;
import broker.protocol.InitProducerIdResponse;
import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class InitProducerIdTest {
    @TempDir
    Path dir;

    @Test
    void everyProducerGetsItsOwnId() throws IOException {
        try (Stores stores = Stores.open(dir, LogSettings.flushAlways(1_000_000), 60_000)) {
            InitProducerIdHandler handler = new InitProducerIdHandler(stores.producerIds(), stores.transactions());
            InitProducerIdResponse first = handler.handle(new InitProducerIdRequest(null, 0));
            assertEquals(ErrorCode.NONE, first.error());
            assertEquals(0, first.producerEpoch());
            InitProducerIdResponse transactional = handler.handle(new InitProducerIdRequest("tx", 1000));
            assertNotEquals(first.producerId(), transactional.producerId());
            assertEquals(new InitProducerIdResponse(ErrorCode.NONE, transactional.producerId(), (short) 1),
                    handler.handle(new InitProducerIdRequest("tx", 1000)));
            assertEquals(ErrorCode.INVALID_TRANSACTION_TIMEOUT,
                    handler.handle(new InitProducerIdRequest("tx", 0)).error());
        }
    }

    @Test
    void bytesMatchTheDocumentation() {
        ByteReader in = Hex.reader("ffff 0000ea60");
        assertEquals(new InitProducerIdRequest(null, 60_000), InitProducerIdRequest.read(in));
        in.expectEnd();
        assertEquals(Hex.compact("00000000 0000 0000000000000007 0000"),
                Hex.written(new InitProducerIdResponse(ErrorCode.NONE, 7, (short) 0)::write));
    }
}
