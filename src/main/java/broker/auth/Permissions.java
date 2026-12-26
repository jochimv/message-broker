package broker.auth;

import java.io.IOException;
import java.nio.file.Path;

/** What each user may do, from a {@link UserFile}. Users that are not in it may do nothing. */
public final class Permissions {
    private final UserFile<Access> file;

    private Permissions(UserFile<Access> file) {
        this.file = file;
    }

    /** @throws IOException if the file cannot be read or has an invalid line */
    public static Permissions load(Path file) throws IOException {
        return new Permissions(new UserFile<>(file, Access::parse));
    }

    /** Reads the file again, see {@link UserFile#refresh}. */
    public void refresh() {
        file.refresh();
    }

    public Access of(String user) {
        Access access = file.find(user);
        return access == null ? Access.NONE : access;
    }
}
