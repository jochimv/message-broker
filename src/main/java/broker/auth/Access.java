package broker.auth;

import java.util.ArrayList;
import java.util.List;
import java.util.Locale;

/**
 * What one user may do.
 *
 * @param isAdmin whether everything is allowed
 */
public record Access(boolean isAdmin, List<Rule> rules) {
    public static final Access ALL = new Access(true, List.of());
    public static final Access NONE = new Access(false, List.of());
    private static final String ADMIN = "admin";

    private enum Right {
        READ, WRITE, GROUP, TRANSACTION
    }

    /** @param pattern a name, or the start of one and then * */
    private record Rule(Right right, String pattern) {

        boolean allows(Right wanted, String name) {
            return right == wanted && (pattern.endsWith("*")
                    ? name.startsWith(pattern.substring(0, pattern.length() - 1)) : name.equals(pattern));
        }
    }

    /**
     * Reads for example {@code read orders, write logs-*, group shop} or {@code admin}.
     *
     * @throws IllegalArgumentException if the text is invalid
     */
    static Access parse(String text) {
        boolean isAdmin = false;
        List<Rule> rules = new ArrayList<>();
        for (String part : text.isEmpty() ? new String[0] : text.split(",", -1)) {
            String[] words = part.trim().split("\\s+");
            if (words.length == 1 && words[0].equals(ADMIN)) {
                isAdmin = true;
            } else {
                rules.add(parseRule(words, part.trim()));
            }
        }
        return new Access(isAdmin, List.copyOf(rules));
    }

    private static Rule parseRule(String[] words, String part) {
        for (Right right : Right.values()) {
            if (words.length == 2 && words[0].equals(right.name().toLowerCase(Locale.ROOT))) {
                int star = words[1].indexOf('*');
                if (star >= 0 && star < words[1].length() - 1) {
                    throw new IllegalArgumentException("Only the end of a name can be *, not: " + part);
                }
                return new Rule(right, words[1]);
            }
        }
        throw new IllegalArgumentException("Expected admin, or read, write, group or transaction and one name, not: "
                + part);
    }

    private boolean allows(Right right, String name) {
        return isAdmin || rules.stream().anyMatch(rule -> rule.allows(right, name));
    }

    public boolean canRead(String topic) {
        return allows(Right.READ, topic);
    }

    public boolean canWrite(String topic) {
        return allows(Right.WRITE, topic);
    }

    /** Whether the user may know that the topic exists. */
    public boolean canSee(String topic) {
        return canRead(topic) || canWrite(topic);
    }

    public boolean canUseGroup(String group) {
        return allows(Right.GROUP, group);
    }

    public boolean canUseTransaction(String transactionalId) {
        return allows(Right.TRANSACTION, transactionalId);
    }
}
