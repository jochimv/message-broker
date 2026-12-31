package broker.topic;

import java.io.IOException;

/** All topics together would have more partitions than there is memory for. */
public final class TooManyPartitionsException extends IOException {
    private static final long serialVersionUID = 1L;

    TooManyPartitionsException(int limit) {
        super("All topics together can have at most " + limit + " partitions. More memory (-Xmx) allows more");
    }
}
