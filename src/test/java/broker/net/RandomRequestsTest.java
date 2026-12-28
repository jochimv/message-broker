package broker.net;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import broker.auth.Permissions;
import broker.auth.Users;
import broker.group.CommittedOffset;
import broker.group.TopicPartition;
import broker.handler.BrokerIdentity;
import broker.handler.Login;
import broker.handler.ResponseMemory;
import broker.handler.Stores;
import broker.log.LogSettings;
import broker.log.Retention;
import broker.log.TestBatches;
import broker.protocol.ApiKey;
import broker.protocol.ByteReader;
import broker.protocol.ByteWriter;
import broker.protocol.FetchRequest;
import broker.protocol.JoinGroupRequest;
import broker.protocol.ProtocolException;
import broker.protocol.SaslAuthenticateRequest;
import broker.protocol.SaslHandshakeRequest;
import broker.protocol.SyncGroupRequest;
import broker.topic.Topic;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

/** Sends random requests of every type. They must be answered or refused, but never cause an internal error. */
class RandomRequestsTest {
    /** These can wait for a long time, so only reading them is tested here. */
    private static final Set<ApiKey> WAITING = Set.of(ApiKey.FETCH, ApiKey.JOIN_GROUP, ApiKey.SYNC_GROUP);

    @TempDir
    Path dir;

    @Test
    @Timeout(60)
    void randomRequestsNeverCauseInternalErrors() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        int answered = 0;
        try (Stores stores = Stores.open(dir, LogSettings.flushAlways(1000), 60_000)) {
            RequestRouter router = new RequestRouter(new BrokerIdentity(0, "h", 9092), stores, Retention.FOREVER);
            ResponseMemory.Share memory = new ResponseMemory(1000).newShare();
            for (int i = 0; i < 200_000; i++) {
                if (i % 100 == 0) {
                    stores.topics().create(new Topic("t", 2)); // a random request may have deleted it
                }
                ApiKey api = ApiKey.values()[random.nextInt(ApiKey.values().length)];
                short version = (short) (api.minVersion() + random.nextInt(api.maxVersion() - api.minVersion() + 1));
                byte[] body = randomBody(random);
                try {
                    if (WAITING.contains(api)) {
                        readOnly(api, version, body);
                    } else {
                        router.route(frame(api, version, body), Login.notNeeded(), memory, RequestMemoryTest.none());
                    }
                    answered++;
                } catch (ProtocolException e) {
                    // refused, which closes the connection
                } catch (RuntimeException e) {
                    fail(api + " version " + version + " " + HexFormat.of().formatHex(body) + ", seed " + seed, e);
                }
            }
        }
        if (answered < 1000) {
            fail("Only " + answered + " requests were valid, so this did not test much");
        }
    }

    @Test
    @Timeout(60)
    void usersWithoutPermissionsChangeNothingAndLearnNothing() throws Exception {
        long seed = System.nanoTime();
        Random random = new Random(seed);
        Path users = dir.resolve("users");
        Users.save(users, "eve", "e");
        Path permissions = Files.writeString(dir.resolve("permissions"), "ann: admin\n");
        Login eve = Login.required(Users.load(users), Permissions.load(permissions), true, "test");
        eve.handshake(new SaslHandshakeRequest("PLAIN"));
        eve.authenticate(new SaslAuthenticateRequest("\0eve\0e".getBytes(StandardCharsets.UTF_8)));
        try (Stores stores = Stores.open(dir.resolve("data"), LogSettings.flushAlways(1000), 60_000)) {
            RequestRouter router = new RequestRouter(new BrokerIdentity(0, "h", 9092), stores, Retention.FOREVER);
            ResponseMemory.Share memory = new ResponseMemory(1000).newShare();
            stores.topics().create(new Topic("t", 2));
            for (int i = 0; i < 5; i++) {
                stores.logs().find("t", 0).append(TestBatches.batch(1, "SECRET".getBytes(StandardCharsets.UTF_8)));
            }
            Map<TopicPartition, CommittedOffset> offsets =
                    Map.of(new TopicPartition("t", 0), new CommittedOffset(3, "SECRET"));
            stores.offsets().commit("g", offsets);
            stores.transactions().init("t", 60_000);
            Object transaction = stores.transactions().find("t");
            int answered = 0;
            for (int i = 0; i < 200_000; i++) {
                ApiKey api = ApiKey.values()[random.nextInt(ApiKey.values().length)];
                short version = (short) (api.minVersion() + random.nextInt(api.maxVersion() - api.minVersion() + 1));
                byte[] body = randomBody(random);
                try {
                    if (api == ApiKey.FETCH) {
                        FetchRequest.read(new ByteReader(body), version); // skips those that cannot be read
                        ByteBuffer.wrap(body).putInt(4, 0); // do not wait
                    }
                    ByteWriter response = router.route(frame(api, version, body), eve, memory, RequestMemoryTest.none());
                    String text = response == null ? "" : new String(response.toByteArray(), StandardCharsets.UTF_8);
                    assertFalse(text.contains("SECRET"), () -> api + " " + HexFormat.of().formatHex(body));
                    answered++;
                } catch (ProtocolException e) {
                    // refused, which closes the connection
                }
            }
            assertTrue(answered > 1000);
            assertEquals(List.of(new Topic("t", 2)), stores.topics().all(), "seed " + seed);
            assertEquals(5, stores.logs().find("t", 0).endOffset(), "seed " + seed);
            assertEquals(0, stores.logs().find("t", 0).startOffset(), "seed " + seed);
            assertEquals(0, stores.logs().find("t", 1).endOffset(), "seed " + seed);
            assertEquals(Set.of("g"), stores.offsets().groupIds(), "seed " + seed);
            assertEquals(offsets, stores.offsets().findAll("g"), "seed " + seed);
            assertEquals(List.of(transaction), stores.transactions().list(), "seed " + seed);
        }
    }

    private static void readOnly(ApiKey api, short version, byte[] body) {
        ByteReader in = new ByteReader(body);
        switch (api) {
            case FETCH -> FetchRequest.read(in, version);
            case JOIN_GROUP -> JoinGroupRequest.read(in, version);
            default -> SyncGroupRequest.read(in, version);
        }
    }

    private static byte[] frame(ApiKey api, short version, byte[] body) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        out.writeShort(api.id());
        out.writeShort(version);
        out.writeInt(1);
        out.writeShort(-1); // no client ID
        if (api.isFlexible(version)) {
            out.writeByte(0);
        }
        out.write(body);
        return bytes.toByteArray();
    }

    /** Pieces that are common in real requests, so that many of them make sense by chance. */
    private static byte[] randomBody(Random random) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        DataOutputStream out = new DataOutputStream(bytes);
        int pieces = random.nextInt(12);
        for (int i = 0; i < pieces; i++) {
            switch (random.nextInt(8)) {
                case 0, 1 -> out.writeInt(random.nextInt(3));
                case 2 -> out.writeInt(1);
                case 3 -> out.writeUTF(new String[] {"t", "g", "", "retention.ms", "new", "-1"}[random.nextInt(6)]);
                case 4 -> out.writeByte(random.nextInt(4));
                case 5 -> out.writeInt(random.nextBoolean() ? -1 : random.nextInt());
                case 6 -> out.writeLong(random.nextBoolean() ? random.nextInt(5) - 2 : random.nextLong());
                default -> {
                    byte[] batch = TestBatches.batch(1 + random.nextInt(3), new byte[random.nextInt(50)]);
                    if (random.nextBoolean()) {
                        batch[random.nextInt(batch.length)] ^= (byte) (1 << random.nextInt(8));
                    }
                    out.writeInt(batch.length);
                    out.write(batch);
                }
            }
        }
        return bytes.toByteArray();
    }
}
