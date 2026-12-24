package broker.protocol;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.HexFormat;
import java.util.List;
import java.util.Random;
import java.util.function.Consumer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class PrimitiveTypesTest {

    @Test
    void integersAreBigEndian() {
        assertEncoded("0102 ff85", w -> {
            w.writeInt16(0x0102);
            w.writeInt16(-123);
        });
        assertEncoded("01020304 ffffffff", w -> {
            w.writeInt32(0x01020304);
            w.writeInt32(-1);
        });
        ByteReader reader = reader("0102 ff85 01020304 ffffffff");
        assertEquals(0x0102, reader.readInt16());
        assertEquals(-123, reader.readInt16());
        assertEquals(0x01020304, reader.readInt32());
        assertEquals(-1, reader.readInt32());
        reader.expectEnd();
    }

    @ParameterizedTest
    @CsvSource({"0,00", "1,01", "127,7f", "128,8001", "300,ac02", "16384,808001", "2147483647,ffffffff07", "-1,ffffffff0f"})
    void unsignedVarintMatchesKnownBytes(int value, String hex) {
        assertEncoded(hex, w -> w.writeUnsignedVarint(value));
        assertEquals(value, reader(hex).readUnsignedVarint());
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "80", "ffffffff", "ffffffff10", "ffffffff8f01"})
    void badVarintIsRejected(String hex) {
        assertThrows(ProtocolException.class, () -> reader(hex).readUnsignedVarint());
    }

    @Test
    void stringsMatchKnownBytes() {
        assertEncoded("0003 616263", w -> w.writeNullableString("abc"));
        assertEncoded("0000", w -> w.writeNullableString(""));
        assertEncoded("ffff", w -> w.writeNullableString(null));
        assertEncoded("04 616263", w -> w.writeCompactString("abc"));
        assertEncoded("01", w -> w.writeCompactString(""));
        assertEncoded("0002 c599", w -> w.writeNullableString("\u0159")); // length counts bytes, not characters

        assertEquals("abc", reader("0003 616263").readNullableString());
        assertNull(reader("ffff").readNullableString());
        assertEquals("abc", reader("04 616263").readCompactString());
        assertEquals("", reader("01").readCompactString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"fffe", "0005 6162", "0001 ff", "00"})
    void badNullableStringIsRejected(String hex) {
        assertThrows(ProtocolException.class, () -> reader(hex).readNullableString());
    }

    @ParameterizedTest
    @ValueSource(strings = {"00", "05 6162", "ffffffff0f 61", "8080808008 61"})
    void badCompactStringIsRejected(String hex) {
        assertThrows(ProtocolException.class, () -> reader(hex).readCompactString());
    }

    @Test
    void smallAndLargeIntegersMatchKnownBytes() {
        assertEncoded("0102030405060708 fffffffffffffffe", w -> {
            w.writeInt64(0x0102030405060708L);
            w.writeInt64(-2);
        });
        assertEquals(0x0102030405060708L, reader("0102030405060708").readInt64());
        assertEquals(-2, reader("fffffffffffffffe").readInt64());
        assertEquals(-1, reader("ff").readInt8());
        assertThrows(ProtocolException.class, () -> reader("01020304050607").readInt64());
        assertThrows(ProtocolException.class, () -> reader("").readInt8());
    }

    @Test
    void byteArraysMatchKnownBytes() {
        assertEncoded("00000002 aabb", w -> w.writeBytes(bytes("aabb")));
        assertArrayEquals(bytes("aabb"), reader("00000002 aabb").readNullableBytes());
        assertArrayEquals(new byte[0], reader("00000000").readNullableBytes());
        assertNull(reader("ffffffff").readNullableBytes());
        for (String bad : List.of("00000003 aabb", "7fffffff aabb", "fffffffe aabb")) {
            assertThrows(ProtocolException.class, () -> reader(bad).readNullableBytes());
        }
    }

    @Test
    void booleansMatchKnownBytes() {
        assertEncoded("01 00", w -> {
            w.writeBoolean(true);
            w.writeBoolean(false);
        });
        assertTrue(reader("01").readBoolean());
        assertTrue(reader("ff").readBoolean()); // any value except 0 is true
        assertFalse(reader("00").readBoolean());
    }

    @Test
    void nonNullStringsMatchKnownBytes() {
        assertEncoded("0003 616263", w -> w.writeString("abc"));
        assertEquals("abc", reader("0003 616263").readString());
        assertThrows(ProtocolException.class, () -> reader("ffff").readString());
    }

    @Test
    void arraysMatchKnownBytes() {
        assertEncoded("00000002 00000005 ffffffff", w -> w.writeInt32Array(List.of(5, -1)));
        assertEncoded("00000000", w -> w.writeInt32Array(List.of()));
        assertEquals(2, reader("00000002 aabb").readArrayLength());
        assertEquals(0, reader("00000000").readNullableArrayLength());
        assertEquals(-1, reader("ffffffff").readNullableArrayLength());
    }

    @Test
    void impossibleArrayLengthsAreRejected() {
        assertThrows(ProtocolException.class, () -> reader("ffffffff").readArrayLength());
        assertThrows(ProtocolException.class, () -> reader("00000003 aabb").readArrayLength());
        assertThrows(ProtocolException.class, () -> reader("7fffffff aabb").readNullableArrayLength());
        assertThrows(ProtocolException.class, () -> reader("fffffffe").readNullableArrayLength());
    }

    @Test
    void taggedFieldsAreSkipped() {
        // two fields: tag 0 with 2 bytes, tag 5 with 0 bytes; then the next value
        ByteReader reader = reader("02 00 02 aabb 05 00 0007");
        reader.skipTaggedFields();
        assertEquals(7, reader.readInt16());
        reader.expectEnd();
    }

    @ParameterizedTest
    @ValueSource(strings = {"01", "01 00 05 aa", "ffffffff0f 00 00", "01 00 ffffffff0f"})
    void badTaggedFieldsAreRejected(String hex) {
        assertThrows(ProtocolException.class, () -> reader(hex).skipTaggedFields());
    }

    @Test
    void truncatedIntegersAndLeftoverBytesAreRejected() {
        assertThrows(ProtocolException.class, () -> reader("01").readInt16());
        assertThrows(ProtocolException.class, () -> reader("010203").readInt32());
        assertThrows(ProtocolException.class, () -> reader("01").expectEnd());
    }

    @Test
    void randomValuesSurviveARoundTrip() {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int i = 0; i < 10_000; i++) {
            short int16 = (short) random.nextInt();
            int int32 = random.nextInt();
            int varint = random.nextInt() >>> random.nextInt(32);
            String text = randomString(random);

            ByteWriter writer = new ByteWriter();
            writer.writeInt16(int16);
            writer.writeInt32(int32);
            writer.writeUnsignedVarint(varint);
            writer.writeNullableString(text);
            writer.writeCompactString(text);

            ByteReader reader = new ByteReader(writer.toByteArray());
            String context = "seed " + seed + ", round " + i;
            assertEquals(int16, reader.readInt16(), context);
            assertEquals(int32, reader.readInt32(), context);
            assertEquals(varint, reader.readUnsignedVarint(), context);
            assertEquals(text, reader.readNullableString(), context);
            assertEquals(text, reader.readCompactString(), context);
            assertEquals(0, reader.remaining(), context);
        }
    }

    @Test
    void keepsTheOrderAroundLargeByteArrays() throws IOException {
        byte[] large = new byte[100_000];
        new Random(1).nextBytes(large);
        ByteWriter writer = new ByteWriter();
        writer.writeInt32(1);
        writer.writeBytes(large);
        writer.writeInt16((short) 2);
        writer.writeBytes(large);
        writer.writeBytes(new byte[] {3});

        ByteBuffer expected = ByteBuffer.allocate(4 + 4 + large.length + 2 + 4 + large.length + 4 + 1);
        expected.putInt(1).putInt(large.length).put(large).putShort((short) 2);
        expected.putInt(large.length).put(large).putInt(1).put((byte) 3);
        ByteArrayOutputStream written = new ByteArrayOutputStream();
        writer.writeTo(written);

        assertEquals(expected.capacity(), writer.size());
        assertArrayEquals(expected.array(), written.toByteArray());
        assertArrayEquals(expected.array(), writer.toByteArray());
    }

    private static String randomString(Random random) {
        return random.ints(random.nextInt(200), 0, Character.MAX_CODE_POINT + 1)
                .filter(c -> c < Character.MIN_SURROGATE || c > Character.MAX_SURROGATE)
                .collect(StringBuilder::new, StringBuilder::appendCodePoint, StringBuilder::append)
                .toString();
    }

    private static void assertEncoded(String hex, Consumer<ByteWriter> action) {
        ByteWriter writer = new ByteWriter();
        action.accept(writer);
        assertArrayEquals(bytes(hex), writer.toByteArray());
    }

    private static ByteReader reader(String hex) {
        return new ByteReader(bytes(hex));
    }

    private static byte[] bytes(String hex) {
        return HexFormat.of().parseHex(hex.replace(" ", ""));
    }
}
