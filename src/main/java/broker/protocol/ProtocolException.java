package broker.protocol;

/** The peer sent bytes that are not a valid message. The connection cannot be trusted afterwards. */
public class ProtocolException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public ProtocolException(String message) {
        super(message);
    }
}
