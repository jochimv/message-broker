package broker.util;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

class LogTextTest {

    @Test
    void keepsNormalText() {
        assertEquals("p\u0159\u00edli\u0161 {0} \uD83D\uDE00", LogText.of("p\u0159\u00edli\u0161 {0} \uD83D\uDE00"));
        assertEquals("", LogText.of(""));
    }

    @Test
    void replacesWhatCouldLookLikeAnotherLine() {
        assertEquals("g??WARNING: x?[31m???", LogText.of("g\r\nWARNING: x\u001B[31m\u2028\u202E\uD83D"));
    }

    @Test
    void shortensLongText() {
        assertEquals("a".repeat(300), LogText.of("a".repeat(300)));
        assertEquals("a".repeat(300) + "...", LogText.of("a".repeat(301)));
    }
}
