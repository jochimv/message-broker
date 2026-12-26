package broker.auth;

/** The messages with which one client proves who it is. */
public interface Exchange {

    /** Returns the answer to the next message of the client. */
    byte[] answer(byte[] message) throws LoginFailedException;

    /** Returns the name of the user once the client has proved it, and null before. */
    String user();

    /** Whether the login is complete, and the user still exists and has the same password. */
    boolean isValid();
}
