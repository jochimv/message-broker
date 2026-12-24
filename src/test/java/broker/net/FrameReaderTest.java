package broker.net;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.protocol.ProtocolException;
import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.util.HexFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class FrameReaderTest {
    private static final int MAX = 8;

    @Test
    void readsSeveralFramesFromOneStream() throws IOException {
        FrameReader reader = reader("00000002 aabb 00000000 00000001 cc");
        assertArrayEquals(bytes("aabb"), readFrame(reader));
        assertArrayEquals(new byte[0], readFrame(reader));
        assertArrayEquals(bytes("cc"), readFrame(reader));
        assertEquals(-1, reader.readLength(MAX));
    }

    @Test
    void readsAFrameThatArrivesOneByteAtATime() throws IOException {
        InputStream slow = new ByteArrayInputStream(bytes("00000003 aabbcc 00000001 dd")) {
            @Override
            public synchronized int read(byte[] target, int offset, int length) {
                return super.read(target, offset, Math.min(length, 1));
            }
        };
        FrameReader reader = new FrameReader(slow);
        assertArrayEquals(bytes("aabbcc"), readFrame(reader));
        assertArrayEquals(bytes("dd"), readFrame(reader));
        assertEquals(-1, reader.readLength(MAX));
    }

    @Test
    void acceptsAFrameOfExactlyTheMaximumSize() throws IOException {
        assertArrayEquals(bytes("0102030405060708"), readFrame(reader("00000008 0102030405060708")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"00000009", "7fffffff", "ffffffff", "80000000"})
    void rejectsLengthsOutsideTheLimit(String length) {
        assertThrows(ProtocolException.class, () -> reader(length).readLength(MAX));
    }

    @ParameterizedTest
    @ValueSource(strings = {"00", "000000", "00000003", "00000003 aabb"})
    void reportsAStreamThatEndsInsideAFrame(String hex) {
        assertThrows(EOFException.class, () -> readFrame(reader(hex)));
    }

    private static byte[] readFrame(FrameReader reader) throws IOException {
        return reader.readBody(reader.readLength(MAX));
    }

    private static FrameReader reader(String hex) {
        return new FrameReader(new ByteArrayInputStream(bytes(hex)));
    }

    private static byte[] bytes(String hex) {
        return HexFormat.of().parseHex(hex.replace(" ", ""));
    }
}
