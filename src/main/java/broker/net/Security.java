package broker.net;

import broker.auth.Permissions;
import broker.auth.Users;

/**
 * @param tls null to accept connections without encryption
 * @param users who may connect, or null for everybody
 * @param permissions what each user may do, or null if that is everything
 */
public record Security(Tls tls, Users users, Permissions permissions) {
    public static final Security NONE = new Security(null, null, null);
}
