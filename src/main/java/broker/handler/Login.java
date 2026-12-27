package broker.handler;

import broker.auth.Access;
import broker.auth.Exchange;
import broker.auth.LoginFailedException;
import broker.auth.Permissions;
import broker.auth.PlainExchange;
import broker.auth.ScramExchange;
import broker.auth.Users;
import broker.protocol.ApiKey;
import broker.protocol.ErrorCode;
import broker.protocol.SaslAuthenticateRequest;
import broker.protocol.SaslAuthenticateResponse;
import broker.protocol.SaslHandshakeRequest;
import broker.protocol.SaslHandshakeResponse;
import broker.util.PeerLog;
import java.lang.System.Logger;
import java.util.List;
import java.util.Set;

/** What is known about the user of one connection. */
public final class Login {
    private static final Logger LOG = System.getLogger(Login.class.getName());
    private static final Set<ApiKey> ALWAYS_ALLOWED =
            Set.of(ApiKey.API_VERSIONS, ApiKey.SASL_HANDSHAKE, ApiKey.SASL_AUTHENTICATE);
    /** Slows down guessing. */
    private static final long FAILURE_MILLIS = 500;

    private final Users users; // null if everybody may connect
    private final Permissions permissions; // null if everybody may do everything
    private final boolean encrypted;
    private final String peer;
    private Exchange exchange;
    private boolean failed;

    private Login(Users users, Permissions permissions, boolean encrypted, String peer) {
        this.users = users;
        this.permissions = permissions;
        this.encrypted = encrypted;
        this.peer = peer;
    }

    public static Login notNeeded() {
        return new Login(null, null, false, "");
    }

    /**
     * @param permissions what each user may do, or null if that is everything
     * @param encrypted whether nobody else can read what the client sends
     * @param peer the address of the client, for the log
     */
    public static Login required(Users users, Permissions permissions, boolean encrypted, String peer) {
        return new Login(users, permissions, encrypted, peer);
    }

    /** The user may have been removed since the login. */
    public boolean allows(ApiKey api) {
        return users == null || ALWAYS_ALLOWED.contains(api) || exchange != null && exchange.isValid();
    }

    /** What the user may do now. The permissions may have changed since the login. */
    public Access access() {
        if (permissions == null) {
            return Access.ALL;
        }
        return isComplete() ? permissions.of(exchange.user()) : Access.NONE;
    }

    public boolean isComplete() {
        return users == null || exchange != null && exchange.user() != null;
    }

    /** Returns the name of the user, or null without a login. */
    public String user() {
        return exchange == null ? null : exchange.user();
    }

    /** Whether the connection has to be closed after the answer. */
    public boolean hasFailed() {
        return failed;
    }

    public SaslHandshakeResponse handshake(SaslHandshakeRequest request) {
        if (users == null || exchange != null) {
            return new SaslHandshakeResponse(ErrorCode.ILLEGAL_SASL_STATE, List.of());
        }
        List<String> mechanisms = encrypted ? List.of(ScramExchange.NAME, PlainExchange.NAME)
                : List.of(ScramExchange.NAME);
        if (!mechanisms.contains(request.mechanism())) {
            return new SaslHandshakeResponse(ErrorCode.UNSUPPORTED_SASL_MECHANISM, mechanisms);
        }
        exchange = request.mechanism().equals(PlainExchange.NAME) ? new PlainExchange(users)
                : new ScramExchange(users);
        return new SaslHandshakeResponse(ErrorCode.NONE, mechanisms);
    }

    public SaslAuthenticateResponse authenticate(SaslAuthenticateRequest request) {
        if (users == null || exchange == null || isComplete()) {
            return new SaslAuthenticateResponse(ErrorCode.ILLEGAL_SASL_STATE, "Not expected now", new byte[0]);
        }
        try {
            return new SaslAuthenticateResponse(ErrorCode.NONE, null, exchange.answer(request.message()));
        } catch (LoginFailedException e) {
            failed = true;
            PeerLog.warn(LOG, "Failed login from {0}: {1}", peer, e.getMessage());
            pause();
            return new SaslAuthenticateResponse(ErrorCode.SASL_AUTHENTICATION_FAILED, "Login failed", new byte[0]);
        }
    }

    private static void pause() {
        try {
            Thread.sleep(FAILURE_MILLIS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
