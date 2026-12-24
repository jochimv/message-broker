package broker.net;

import broker.protocol.ApiKey;
import java.util.EnumMap;
import java.util.Map;
import java.util.concurrent.atomic.LongAdder;

/** Counts what a server has done since it started. */
public final class Traffic {
    private final Map<ApiKey, Counters> counters = new EnumMap<>(ApiKey.class);

    private static final class Counters {
        private final LongAdder requests = new LongAdder();
        private final LongAdder nanos = new LongAdder();
        private final LongAdder receivedBytes = new LongAdder();
        private final LongAdder sentBytes = new LongAdder();
    }

    /** @param seconds how long all requests took together, including the time they waited for something */
    public record Total(long requests, double seconds, long receivedBytes, long sentBytes) {
    }

    Traffic() {
        for (ApiKey api : ApiKey.values()) { // never changed later, so no lock is needed
            counters.put(api, new Counters());
        }
    }

    void count(ApiKey api, long nanos, long receivedBytes, long sentBytes) {
        Counters counter = counters.get(api);
        counter.requests.increment();
        counter.nanos.add(nanos);
        counter.receivedBytes.add(receivedBytes);
        counter.sentBytes.add(sentBytes);
    }

    public Total total(ApiKey api) {
        Counters counter = counters.get(api);
        return new Total(counter.requests.sum(), counter.nanos.sum() / 1e9, counter.receivedBytes.sum(),
                counter.sentBytes.sum());
    }
}
