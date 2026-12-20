package broker.net;

import static org.junit.jupiter.api.Assertions.fail;

import broker.group.OffsetStore;
import broker.handler.BrokerIdentity;
import broker.log.LogSettings;
import broker.log.ProducerIds;
import broker.log.Retention;
import broker.log.TestBatches;
import broker.protocol.ApiKey;
import broker.protocol.ByteReader;
import broker.protocol.FetchRequest;
import broker.protocol.JoinGroupRequest;
import broker.protocol.ProtocolException;
import broker.protocol.SyncGroupRequest;
import broker.topic.PartitionLogs;
import broker.topic.Topic;
import broker.topic.TopicRegistry;
import java.io.ByteArrayOutputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.nio.file.Path;
import java.util.HexFormat;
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
        TopicRegistry topics = TopicRegistry.open(dir);
        topics.create(new Topic("t", 2));
        int answered = 0;
        try (PartitionLogs logs = PartitionLogs.open(dir, topics, LogSettings.flushAlways(1000));
                OffsetStore offsets = OffsetStore.open(dir)) {
            RequestRouter router = new RequestRouter(new BrokerIdentity(0, "h", 9092), topics, logs, offsets,
                    ProducerIds.open(dir), Retention.FOREVER);
            for (int i = 0; i < 200_000; i++) {
                if (i % 100 == 0) {
                    topics.create(new Topic("t", 2)); // a random request may have deleted it
                }
                ApiKey api = ApiKey.values()[random.nextInt(ApiKey.values().length)];
                short version = (short) (api.minVersion() + random.nextInt(api.maxVersion() - api.minVersion() + 1));
                byte[] body = randomBody(random);
                try {
                    if (WAITING.contains(api)) {
                        readOnly(api, version, body);
                    } else {
                        router.route(frame(api, version, body));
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

    private static void readOnly(ApiKey api, short version, byte[] body) {
        ByteReader in = new ByteReader(body);
        switch (api) {
            case FETCH -> FetchRequest.read(in, version);
            case JOIN_GROUP -> JoinGroupRequest.read(in, version);
            default -> SyncGroupRequest.read(in);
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
