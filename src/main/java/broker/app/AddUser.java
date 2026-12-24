package broker.app;

import broker.auth.Users;
import java.io.BufferedReader;
import java.io.Console;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/** The command that adds a user to a file, or changes the password. */
final class AddUser {
    static final String COMMAND = "add-user";

    private AddUser() {
    }

    /** Asks for the password, because everybody on the machine can see arguments. */
    static void run(String... args) throws IOException {
        if (args.length != 3) {
            throw new IllegalArgumentException("Usage: " + COMMAND + " <users file> <name>");
        }
        Users.save(Path.of(args[1]), args[2], readPassword());
        System.out.println("Saved. A running broker reads the file when it starts again.");
    }

    private static String readPassword() throws IOException {
        Console console = System.console();
        String password;
        if (console != null) {
            char[] typed = console.readPassword("Password: ");
            password = typed == null ? null : new String(typed);
        } else { // the input comes from another program
            password = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8)).readLine();
        }
        if (password == null) {
            throw new IOException("There was no password");
        }
        return password;
    }
}
