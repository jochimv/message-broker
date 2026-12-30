package broker.log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.Random;
import java.util.zip.ZipException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

class CompressionTest {
    /** Written by hand from the descriptions of the formats. */
    @ParameterizedTest
    @CsvSource({
        "2, 00, ''",
        "2, 03 08 616263, abc",
        "2, 0b 08 616263 11 03, abcabcabcab",                       // 8 bytes from a distance of 3
        "2, 07 08 616263 0e 0300, abcabca",                         // the same with a distance of two bytes
        "2, 07 08 616263 0f 03000000, abcabca",                     // and of four
        "2, 03 f0 02 616263, abc",                                  // a length after the tag
        "2, 82534e4150505900 00000001 00000001 00000005 0308616263 00000003 020064 , ", // the second one is damaged
        "2, 82534e4150505900 00000001 00000001 00000005 0308616263 00000003 010064, abcd",
        "2, 82534e4150505900 00000001 00000001, ''",
        "3, 04224d18 60 40 82 00000000, ''",
        "3, 04224d18 60 40 82 03000080 616263 00000000, abc",       // stored as it is
        "3, 04224d18 60 40 82 04000000 30 616263 00000000, abc",
        "3, 04224d18 60 40 82 08000000 34 616263 0300 10 64 00000000, abcabcabcabd",
        "3, 04224d18 40 40 c0 03000080 616263 05000000 00 0300 10 64 00000000, abcabcad", // repeats another block
        "3, 04224d18 60 40 82 03000080 616263 05000000 00 0300 10 64 00000000, ",         // but may not do so here
    })
    void readsDataWrittenByHand(int type, String hex, String expected) throws Exception {
        byte[] data = HexFormat.of().parseHex(hex.replace(" ", ""));
        if (expected == null) {
            assertThrows(ZipException.class, () -> decompress(type, data));
        } else {
            assertEquals(expected, new String(decompress(type, data), StandardCharsets.US_ASCII));
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {Compression.NONE, Compression.GZIP, Compression.SNAPPY, Compression.LZ4})
    void readsWhatWasCompressed(int type) throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        for (int round = 0; round < 60; round++) {
            byte[] data = data(random, random.nextInt(1 << random.nextInt(1, 20)));
            assertArrayEquals(data, decompress(type, TestCompression.compress(type, data, random)),
                    "round " + round + ", seed " + seed);
        }
    }

    /** Anything else than these two exceptions would look like a problem of the disk, or like a bug. */
    @ParameterizedTest
    @ValueSource(ints = {Compression.GZIP, Compression.SNAPPY, Compression.LZ4})
    void damagedDataIsRefused(int type) throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        int refused = 0;
        for (int round = 0; round < 20_000; round++) {
            byte[] bytes = TestCompression.compress(type, data(random, random.nextInt(300)), random);
            for (int i = random.nextInt(4); i >= 0; i--) {
                bytes[random.nextInt(bytes.length)] = (byte) random.nextInt(256);
            }
            byte[] damaged = random.nextInt(4) > 0 ? bytes : Arrays.copyOf(bytes, random.nextInt(bytes.length));
            try {
                decompress(type, damaged);
            } catch (ZipException | EOFException e) {
                refused++;
            } catch (IOException | RuntimeException e) {
                throw new AssertionError("round " + round + ", seed " + seed, e);
            }
        }
        assertTrue(refused > 5_000, refused + " refused");
    }

    @Test
    void aFewBytesCannotClaimALotOfMemory() {
        byte[] fourMegabytes = HexFormat.of().parseHex("80808002" + "00".repeat(20));
        assertThrows(ZipException.class, () -> decompress(Compression.SNAPPY, fourMegabytes));
        byte[] twoGigabytes = HexFormat.of().parseHex("ffffffff07" + "00".repeat(20));
        assertThrows(ZipException.class, () -> decompress(Compression.SNAPPY, twoGigabytes));
    }

    @Test
    void aSmallLz4BlockTakesLittleMemory() throws Exception {
        // It says that its blocks can have 4 MB.
        byte[] small = HexFormat.of().parseHex("04224d18607000" + "04000000" + "30616263" + "00000000");
        try (Lz4InputStream in = new Lz4InputStream(new ByteArrayInputStream(small))) {
            assertEquals("abc", new String(in.readAllBytes(), StandardCharsets.US_ASCII));
            assertTrue(in.plain.length <= 4 * 255, in.plain.length + " bytes");
        }
    }

    private static byte[] decompress(int type, byte[] data) throws IOException {
        try (InputStream in = Compression.decompress(type, new ByteArrayInputStream(data))) {
            return in.readNBytes(20_000_000);
        }
    }

    /** A mix of new bytes and repeated ones. */
    private static byte[] data(Random random, int size) {
        byte[] data = new byte[size];
        for (int at = 0; at < size; ) {
            int length = Math.min(size - at, 1 + random.nextInt(1 << random.nextInt(1, 12)));
            boolean isNew = at == 0 || random.nextInt(3) == 0;
            int distance = isNew ? 0 : 1 + random.nextInt(Math.min(at, 1 << random.nextInt(1, 17)));
            for (int i = 0; i < length; i++, at++) {
                data[at] = isNew ? (byte) random.nextInt(256) : data[at - distance];
            }
        }
        return data;
    }
}
