package broker.protocol;

import java.util.HexFormat;
import java.util.function.Consumer;

/** Helpers for tests that compare hand-written bytes. Spaces in the hex text are ignored. */
public final class Hex {
    private Hex() {
    }

    public static byte[] bytes(String hex) {
        return HexFormat.of().parseHex(hex.replace(" ", ""));
    }

    public static ByteReader reader(String hex) {
        return new ByteReader(bytes(hex));
    }

    public static String written(Consumer<ByteWriter> action) {
        ByteWriter out = new ByteWriter();
        action.accept(out);
        return HexFormat.of().formatHex(out.toByteArray());
    }

    public static String compact(String hex) {
        return hex.replace(" ", "");
    }
}
