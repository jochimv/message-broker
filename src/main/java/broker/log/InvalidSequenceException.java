package broker.log;

/** A numbered batch does not continue where its producer left off. Nothing was written. */
public class InvalidSequenceException extends Exception {
    private static final long serialVersionUID = 1L;

    public enum Reason {
        /** An earlier batch is missing. Storing this one would change the order. */
        GAP,
        /** The batch was stored so long ago that its offset is no longer known. */
        OLD_DUPLICATE,
        /** The producer was replaced by a newer one with the same ID. */
        OLD_EPOCH
    }

    private final Reason reason;

    public InvalidSequenceException(Reason reason, String message) {
        super(message);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
