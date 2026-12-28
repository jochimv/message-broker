package broker.auth;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Base64;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class LoginTest {
    // The example of RFC 7677: user "user", password "pencil"
    private static final String SALT = "W22ZaJ0SNY7soEsUEjb6gQ==";
    private static final String SERVER_NONCE = "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0";
    private static final String CLIENT_FIRST = "n,,n=user,r=rOprNGfwEbeRWgbNEkqO";
    private static final String SERVER_FIRST = "r=rOprNGfwEbeRWgbNEkqO" + SERVER_NONCE + ",s=" + SALT + ",i=4096";
    private static final String CLIENT_FINAL = "c=biws,r=rOprNGfwEbeRWgbNEkqO" + SERVER_NONCE
            + ",p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
    private static final String SERVER_FINAL = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";

    @TempDir
    Path dir;

    private Users exampleUsers() throws IOException {
        Credentials pencil = Credentials.create("pencil", Base64.getDecoder().decode(SALT), 4096);
        return Users.load(Files.writeString(dir.resolve("example"), "# comment\n\nuser:" + pencil.toText() + "\n"));
    }

    @Test
    void scramFollowsTheExampleOfTheStandard() throws Exception {
        ScramExchange exchange = new ScramExchange(exampleUsers(), SERVER_NONCE);
        assertEquals(SERVER_FIRST, answer(exchange, CLIENT_FIRST));
        assertNull(exchange.user());
        assertEquals(SERVER_FINAL, answer(exchange, CLIENT_FINAL));
        assertEquals("user", exchange.user());
        assertThrows(LoginFailedException.class, () -> answer(exchange, CLIENT_FINAL));
    }

    @Test
    void anyChangeInTheProofIsRefused() throws Exception {
        Users users = exampleUsers();
        Random random = new Random(1);
        for (int i = 0; i < 300; i++) {
            ScramExchange exchange = new ScramExchange(users, SERVER_NONCE);
            answer(exchange, CLIENT_FIRST);
            char[] changed = CLIENT_FINAL.toCharArray();
            int at = random.nextInt(changed.length - 2); // the last bits before the padding mean nothing
            changed[at] = changed[at] == 'A' ? 'B' : 'A';
            assertThrows(LoginFailedException.class, () -> answer(exchange, new String(changed)));
            assertNull(exchange.user());
        }
    }

    @Test
    void recordedLoginCannotBeRepeated() throws Exception {
        ScramExchange exchange = new ScramExchange(exampleUsers());
        assertNotEquals(SERVER_FIRST, answer(exchange, CLIENT_FIRST));
        assertThrows(LoginFailedException.class, () -> answer(exchange, CLIENT_FINAL));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "n", "n,,", "n,,n=user", "n,,r=abc,n=user", "p=tls-unique,,n=user,r=abc",
            "n,,m=ext,n=user,r=abc", "n,a=admin,n=user,r=abc", "x,,n=user,r=abc", "n,,n=,r=abc", "n,,n=user,r="})
    void malformedFirstMessagesAreRefused(String message) throws Exception {
        ScramExchange exchange = new ScramExchange(exampleUsers());
        assertThrows(LoginFailedException.class, () -> answer(exchange, message));
    }

    @Test
    void unknownUsersLookLikeKnownOnesUntilTheEnd() throws Exception {
        Users users = exampleUsers();
        String first = answer(new ScramExchange(users, "x"), "n,,n=nobody,r=abc");
        assertEquals(first, answer(new ScramExchange(users, "x"), "n,,n=nobody,r=abc"));
        assertTrue(first.matches("r=abcx,s=[A-Za-z0-9+/]{22}==,i=\\d+"), first);
        assertNotEquals(first, answer(new ScramExchange(users, "x"), "n,,n=somebody,r=abc"));
        assertThrows(LoginFailedException.class, () -> new PlainExchange(users).answer(utf8("\0nobody\0")));
    }

    @Test
    void plainChecksThePassword() throws Exception {
        Users users = exampleUsers();
        for (String valid : List.of("\0user\0pencil", "user\0user\0pencil")) {
            PlainExchange exchange = new PlainExchange(users);
            assertArrayEquals(new byte[0], exchange.answer(utf8(valid)));
            assertEquals("user", exchange.user());
        }
        for (String invalid : List.of("", "\0user\0Pencil", "\0user\0", "\0\0pencil", "\0user", "admin\0user\0pencil",
                "\0user\0pencil\0")) {
            PlainExchange exchange = new PlainExchange(users);
            assertThrows(LoginFailedException.class, () -> exchange.answer(utf8(invalid)), invalid);
            assertNull(exchange.user());
        }
    }

    @Test
    void usersAreSavedWithoutTheirPasswords() throws Exception {
        Path file = dir.resolve("users");
        Users.save(file, "alice", "first password");
        Users.save(file, "bob", "p\u00e4ssword: $,=");
        Users.save(file, "alice", "second password");
        assertFalse(Files.readString(file).contains("password"));
        Users users = Users.load(file);
        assertEquals(2, users.count());
        assertTrue(users.find("alice").matches("second password"));
        assertFalse(users.find("alice").matches("first password"));
        assertTrue(users.find("bob").matches("p\u00e4ssword: $,="));

        assertThrows(IllegalArgumentException.class, () -> Users.save(file, "a:b", "x"));
        assertThrows(IllegalArgumentException.class, () -> Users.save(file, "", "x"));
        assertThrows(IllegalArgumentException.class, () -> Users.save(file, "carol", ""));
        assertEquals(2, Users.load(file).count());
    }

    @Test
    void theRestOfTheFileStaysWhenAUserIsSaved() throws Exception {
        Path file = dir.resolve("users");
        Users.save(file, "zoe", "one");
        String zoe = Files.readString(file);
        Files.writeString(file, "# our people\n" + zoe + "\n#ann: left");
        Users.save(file, "ann", "two");
        Users.save(file, "bob", "three");
        Users.save(file, "ann", "four");
        List<String> lines = Files.readAllLines(file);
        assertEquals(List.of("# our people", zoe.strip(), "", "#ann: left"), lines.subList(0, 4));
        assertTrue(lines.get(4).startsWith("ann:") && lines.get(5).startsWith("bob:"));
        assertEquals(6, lines.size());
        assertTrue(Users.load(file).find("ann").matches("four"));

        Files.writeString(file, "nonsense");
        assertThrows(IOException.class, () -> Users.save(file, "ann", "five"));
        assertEquals("nonsense", Files.readString(file));
    }

    @ParameterizedTest
    @ValueSource(strings = {"user", "user:", "user:secret", ":SCRAM-SHA-256$1:YQ==$YQ==:YQ==",
            "user:SCRAM-SHA-256$1:YQ==$YQ==:YQ==", "user:SCRAM-SHA-256$0:YQ==$YQ==:YQ==",
            "user:SCRAM-SHA-256$4096:!$!:!"})
    void invalidFilesAreRefused(String line) throws IOException {
        Path file = Files.writeString(dir.resolve("users"), line);
        IOException e = assertThrows(IOException.class, () -> Users.load(file));
        assertFalse(e.getMessage().contains("secret"), e.getMessage());
    }

    @Test
    void changesInTheFileAreNoticed() throws Exception {
        Path file = dir.resolve("users");
        Users.save(file, "ann", "one");
        Users.save(file, "bob", "two");
        Users users = Users.load(file);
        PlainExchange ann = login(users, "ann", "one");
        PlainExchange bob = login(users, "bob", "two");

        Users.save(file, "carol", "three");
        users.refresh();
        assertTrue(login(users, "carol", "three").isValid() && ann.isValid() && bob.isValid());

        Users.save(file, "ann", "one"); // the same password, but stored with another salt
        List<String> lines = Files.readAllLines(file);
        Files.write(file, lines.stream().filter(line -> !line.startsWith("bob")).toList());
        users.refresh();
        assertFalse(ann.isValid());
        assertFalse(bob.isValid());
        assertThrows(LoginFailedException.class, () -> login(users, "bob", "two"));
        PlainExchange again = login(users, "ann", "one");

        Files.writeString(file, "nonsense");
        users.refresh();
        Files.delete(file);
        users.refresh();
        users.refresh();
        assertTrue(again.isValid());
        Files.writeString(file, "");
        users.refresh();
        assertFalse(again.isValid());
    }

    private static PlainExchange login(Users users, String name, String password) throws LoginFailedException {
        PlainExchange exchange = new PlainExchange(users);
        assertFalse(exchange.isValid());
        exchange.answer(utf8("\0" + name + "\0" + password));
        return exchange;
    }

    private static String answer(Exchange exchange, String message) throws LoginFailedException {
        return new String(exchange.answer(utf8(message)), StandardCharsets.UTF_8);
    }

    private static byte[] utf8(String text) {
        return text.getBytes(StandardCharsets.UTF_8);
    }
}
