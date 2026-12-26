package broker.auth;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class AccessTest {
    @TempDir
    Path dir;

    @Test
    void onlyWhatIsListedIsAllowed() {
        Access access = Access.parse("read orders,  write logs-*, group shop, transaction *");
        assertTrue(access.canRead("orders") && access.canSee("orders"));
        assertFalse(access.canWrite("orders") || access.canRead("orders2") || access.canRead("order"));
        assertFalse(access.canRead("Orders"));
        assertTrue(access.canWrite("logs-") && access.canWrite("logs-a") && access.canSee("logs-a"));
        assertFalse(access.canWrite("logs") || access.canRead("logs-a") || access.canSee("other"));
        assertTrue(access.canUseGroup("shop"));
        assertFalse(access.canUseGroup("") || access.canUseGroup("shop1") || access.canUseGroup("orders"));
        assertTrue(access.canUseTransaction("anything") && access.canUseTransaction(""));
        assertFalse(access.isAdmin());
    }

    @Test
    void administratorsMayDoEverything() {
        Access access = Access.parse("admin");
        assertTrue(access.isAdmin() && access.canRead("a") && access.canWrite("a") && access.canUseGroup("a")
                && access.canUseTransaction("a"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"read", "read a b", "reads a", "Read a", "admin a", "read a,", ",", "read *a", "read a*b",
            "read **", "everything"})
    void mistakesAreReported(String text) throws IOException {
        assertThrows(IllegalArgumentException.class, () -> Access.parse(text));
        Path file = Files.writeString(dir.resolve("permissions"), "# comment\nann: " + text + "\n");
        String message = assertThrows(IOException.class, () -> Permissions.load(file)).getMessage();
        assertTrue(message.startsWith("Line 2 "), message);
    }

    @Test
    void changesInTheFileCountAtOnce() throws IOException {
        Path file = Files.writeString(dir.resolve("permissions"), "ann: read a\nbob:\n");
        Permissions permissions = Permissions.load(file);
        assertTrue(permissions.of("ann").canRead("a"));
        assertEquals(new Access(false, permissions.of("bob").rules()), Access.NONE);
        assertEquals(Access.NONE, permissions.of("eve"));

        Files.writeString(file, "ann: read a, nonsense\nbob: admin\n");
        permissions.refresh();
        assertTrue(permissions.of("ann").canRead("a"));
        assertFalse(permissions.of("bob").isAdmin());

        Files.writeString(file, "ann: write a\n");
        permissions.refresh();
        assertFalse(permissions.of("ann").canRead("a"));
    }
}
