package broker.log;

/** A producer sent records that cannot be stored. Nothing was written. */
public class InvalidBatchException extends Exception {
    private static final long serialVersionUID = 1L;

    public InvalidBatchException(String message) {
        super(message);
    }
}
