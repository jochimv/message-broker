package broker.topic;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class TopicTest {

    @ParameterizedTest
    @ValueSource(strings = {"a", "orders", "Orders_2.new-v1", "...", "-"})
    void acceptsValidNames(String name) {
        assertTrue(Topic.isValidName(name));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", ".", "..", "a b", "a/b", "a\\b", "../x", "a\n", "a\u0000", "\u0159eka"})
    void rejectsInvalidNames(String name) {
        assertFalse(Topic.isValidName(name));
        assertThrows(IllegalArgumentException.class, () -> new Topic(name, 1));
    }

    @Test
    void limitsTheNameLength() {
        assertTrue(Topic.isValidName("x".repeat(249)));
        assertFalse(Topic.isValidName("x".repeat(250)));
    }

    @Test
    void limitsThePartitionCount() {
        assertTrue(Topic.isValidPartitionCount(1));
        assertTrue(Topic.isValidPartitionCount(10_000));
        for (int count : new int[] {Integer.MIN_VALUE, -1, 0, 10_001, Integer.MAX_VALUE}) {
            assertFalse(Topic.isValidPartitionCount(count));
            assertThrows(IllegalArgumentException.class, () -> new Topic("a", count));
        }
    }
}
