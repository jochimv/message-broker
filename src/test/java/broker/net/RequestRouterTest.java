package broker.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import broker.handler.BrokerIdentity;
import broker.handler.Login;
import broker.handler.ResponseMemory;
import broker.handler.Stores;
import broker.log.LogSettings;
import broker.log.Retention;
import broker.protocol.Hex;
import broker.protocol.ProtocolException;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.Random;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** The expected bytes are written by hand from the protocol documentation, not produced by the code. */
class RequestRouterTest {
    // key 18, version, correlation ID 7, client ID "me"
    private static final String V0_REQUEST = "0012 0000 00000007 0002 6d65";
    private static final String V1_REQUEST = "0012 0001 00000007 0002 6d65";
    private static final String V2_REQUEST = "0012 0002 00000007 0002 6d65";
    // plus empty header tags, software name "lib", software version "1.0", empty body tags
    private static final String V3_REQUEST = "0012 0003 00000007 0002 6d65 00 04 6c6962 04 312e30 00";

    // the supported list: entry count, then key, minimum and maximum version of each entry
    private static final String APIS = "00000020 0000 0003 0008 0001 0004 000b 0002 0001 0005 0003 0001 0008 "
            + "0008 0002 0007 0009 0001 0005 000a 0000 0002 000b 0000 0005 "
            + "000c 0000 0003 000d 0000 0003 000e 0000 0003 000f 0000 0004 0010 0000 0002 0011 0001 0001 "
            + "0012 0000 0003 0013 0002 0004 0014 0001 0003 0015 0000 0001 0016 0000 0001 0018 0000 0002 0019 0000 0002 "
            + "001a 0000 0002 001c 0000 0003 0020 0001 0003 0023 0002 0004 0024 0000 0001 0025 0000 0001 "
            + "002a 0000 0001 002c 0000 0000 002f 0000 0000 0041 0000 0000 0042 0000 0001";
    // the same in the compact encoding: entry count + 1, and empty tags after every entry
    private static final String COMPACT_APIS = "21 0000 0003 0008 00 0001 0004 000b 00 0002 0001 0005 00 "
            + "0003 0001 0008 00 0008 0002 0007 00 0009 0001 0005 00 000a 0000 0002 00 000b 0000 0005 00 "
            + "000c 0000 0003 00 000d 0000 0003 00 000e 0000 0003 00 000f 0000 0004 00 0010 0000 0002 00 0011 0001 0001 00 "
            + "0012 0000 0003 00 0013 0002 0004 00 0014 0001 0003 00 0015 0000 0001 00 "
            + "0016 0000 0001 00 0018 0000 0002 00 0019 0000 0002 00 "
            + "001a 0000 0002 00 001c 0000 0003 00 0020 0001 0003 00 0023 0002 0004 00 "
            + "0024 0000 0001 00 0025 0000 0001 00 "
            + "002a 0000 0001 00 002c 0000 0000 00 002f 0000 0000 00 0041 0000 0000 00 0042 0000 0001 00";

    @TempDir
    Path dir;

    private Stores stores;
    private static final ResponseMemory.Share MEMORY = new ResponseMemory(Long.MAX_VALUE).newShare();

    private RequestRouter router;

    @BeforeEach
    void createRouter() throws IOException {
        stores = Stores.open(dir, LogSettings.flushAlways(1_000_000), 60_000);
        router = new RequestRouter(new BrokerIdentity(0, "host", 9092), stores, Retention.FOREVER);
    }

    @AfterEach
    void closeStores() throws IOException {
        stores.close();
    }

    @Test
    void produceWithoutAcknowledgementGetsNoResponse() {
        // Produce version 3: header, null transactional ID, acks, timeout, no topics
        assertNull(router.route(bytes("0000 0003 00000007 0002 6d65 ffff 0000 00000000 00000000"), Login.notNeeded(), MEMORY, RequestMemoryTest.none()));
        assertResponse("00000007 00000000 00000000", "0000 0003 00000007 0002 6d65 ffff 0001 00000000 00000000");
    }

    @Test
    void version0() {
        // correlation ID, error 0, supported list
        assertResponse("00000007 0000 " + APIS, V0_REQUEST);
    }

    @Test
    void versions1And2AddThrottleTime() {
        assertResponse("00000007 0000 " + APIS + " 00000000", V1_REQUEST);
        assertResponse("00000007 0000 " + APIS + " 00000000", V2_REQUEST);
    }

    @Test
    void version3IsFlexibleButKeepsTheOldResponseHeader() {
        // correlation ID with no tags, error 0, supported list, throttle time, tags
        assertResponse("00000007 0000 " + COMPACT_APIS + " 00000000 00", V3_REQUEST);
    }

    @Test
    void theOtherFlexibleResponsesHaveTheNewHeader() {
        // correlation ID, tags, throttle time, then the result, and tags
        assertResponse("00000007 00 00000000 01 00", "0041 0000 00000007 0002 6d65 00 01 00");
        assertResponse("00000007 00 00000000 0000 01 01 00",
                "0042 0001 00000007 0002 6d65 00 01 01 ffffffffffffffff 00");
        assertResponse("00000007 00 00000000 02 0000 "
                + directoryWithoutTopics() + " 00 00", "0023 0002 00000007 0002 6d65 00 00 00");
    }

    private String directoryWithoutTopics() {
        return Hex.written(out -> {
            out.writeCompactString(dir.toAbsolutePath().normalize().toString());
            out.writeCompactArrayLength(0);
        });
    }

    @Test
    void nullClientIdIsAccepted() {
        assertResponse("ffffffff 0000 " + APIS, "0012 0000 ffffffff ffff");
    }

    @Test
    void unknownTaggedFieldsAreIgnored() {
        // header tag 9 with one byte, body tag 1 with two bytes
        assertResponse("00000007 0000 " + COMPACT_APIS + " 00000000 00",
                "0012 0003 00000007 0002 6d65 01 09 01 aa 04 6c6962 04 312e30 01 01 02 bbcc");
    }

    @ParameterizedTest
    @ValueSource(strings = {"0004", "0005", "7fff", "ffff"})
    void unsupportedVersionGetsError35InVersion0Format(String version) {
        assertResponse("00000007 0023 " + APIS,
                "0012 " + version + " 00000007 0002 6d65 00 ffffffffffff");
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "",
            "0012 0000 0000",                     // ends inside the header
            "0012 0000 00000007 0005 6d65",       // client ID longer than the frame
            "0012 0000 00000007 0002 6d65 00",    // extra byte after the request
            "0012 0003 00000007 0002 6d65 00 04", // ends inside the software name
            "03e7 0000 00000007 0002 6d65",       // API key 999
            "0000 0009 00000007 0002 6d65",       // Produce in an unsupported version
            "0000 0003 00000007 0002 6d65"        // Produce without a body
    })
    void requestsThatCannotBeAnsweredAreRejected(String request) {
        assertThrows(ProtocolException.class, () -> router.route(bytes(request), Login.notNeeded(), MEMORY, RequestMemoryTest.none()));
    }

    @Test
    void randomBytesNeverCauseAnythingButAProtocolException() {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        byte[] valid = bytes(V3_REQUEST);
        for (int i = 0; i < 50_000; i++) {
            byte[] frame;
            if (i % 2 == 0) {
                frame = new byte[random.nextInt(64)];
                random.nextBytes(frame);
            } else { // damage a valid request, to get past the header checks
                frame = valid.clone();
                frame[random.nextInt(frame.length)] = (byte) random.nextInt();
            }
            try {
                router.route(frame, Login.notNeeded(), MEMORY, RequestMemoryTest.none());
            } catch (ProtocolException expected) {
                // rejecting the request is fine
            } catch (Throwable t) {
                throw new AssertionError("seed " + seed + ", frame " + HexFormat.of().formatHex(frame), t);
            }
        }
    }

    private void assertResponse(String expectedHex, String requestHex) {
        assertEquals(expectedHex.replace(" ", ""), HexFormat.of().formatHex(router.route(bytes(requestHex), Login.notNeeded(), MEMORY, RequestMemoryTest.none()).toByteArray()));
    }

    private static byte[] bytes(String hex) {
        return HexFormat.of().parseHex(hex.replace(" ", ""));
    }
}
