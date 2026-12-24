package broker.auth;

/** The client did not prove who it is. The message is for the log and says more than the client should know. */
public class LoginFailedException extends Exception {

    public LoginFailedException(String message) {
        super(message);
    }
}
