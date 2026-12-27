package broker.group;

import java.io.IOException;

/** There is no memory for more committed offsets. The ones that are there can still be changed. */
public final class OffsetsFullException extends IOException {
    private static final long serialVersionUID = 1L;

    OffsetsFullException() {
        super("There are too many committed offsets");
    }
}
