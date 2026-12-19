package broker.handler;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

import broker.log.ProducerIds;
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
        InitProducerIdHandler handler = new InitProducerIdHandler(ProducerIds.open(dir));
        InitProducerIdResponse first = handler.handle(new InitProducerIdRequest(null));
        assertEquals(ErrorCode.NONE, first.error());
        assertEquals(0, first.producerEpoch());
        assertNotEquals(first.producerId(), handler.handle(new InitProducerIdRequest(null)).producerId());
        assertEquals(ErrorCode.INVALID_REQUEST, handler.handle(new InitProducerIdRequest("tx")).error());
    }

    @Test
    void bytesMatchTheDocumentation() {
        ByteReader in = Hex.reader("ffff 0000ea60");
        assertEquals(new InitProducerIdRequest(null), InitProducerIdRequest.read(in));
        in.expectEnd();
        assertEquals(Hex.compact("00000000 0000 0000000000000007 0000"),
                Hex.written(new InitProducerIdResponse(ErrorCode.NONE, 7, (short) 0)::write));
    }
}
