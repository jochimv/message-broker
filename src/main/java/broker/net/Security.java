package broker.net;

import broker.auth.Users;

/**
 * @param tls null to accept connections without encryption
 * @param users who may connect, or null for everybody
 */
public record Security(Tls tls, Users users) {
    public static final Security NONE = new Security(null, null);
}
