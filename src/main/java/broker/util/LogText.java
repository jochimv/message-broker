package broker.util;

/** Text from clients, made safe for the log and for error messages. */
public final class LogText {
    private static final int MAX_CHARACTERS = 300;

    private LogText() {
    }

    /**
     * Replaces everything that is not visible, and shortens long texts. Otherwise a client could add lines to the log
     * that look like ours, for example by naming a group so.
     */
    public static String of(String text) {
        StringBuilder safe = new StringBuilder();
        text.codePoints().limit(MAX_CHARACTERS)
                .forEach(character -> safe.appendCodePoint(isVisible(character) ? character : '?'));
        return text.codePointCount(0, text.length()) > MAX_CHARACTERS ? safe + "..." : safe.toString();
    }

    private static boolean isVisible(int character) {
        return switch (Character.getType(character)) {
            case Character.CONTROL, Character.FORMAT, Character.LINE_SEPARATOR, Character.PARAGRAPH_SEPARATOR,
                    Character.SURROGATE, Character.UNASSIGNED, Character.PRIVATE_USE -> false;
            default -> true;
        };
    }
}
