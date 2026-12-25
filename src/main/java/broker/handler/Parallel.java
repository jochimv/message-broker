package broker.handler;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

/** Does work for several partitions at the same time. */
final class Parallel {
    /** Disks confirm several files at once much faster than one after another. More threads hardly help. */
    static final int MAX_THREADS = 16;

    private Parallel() {
    }

    /**
     * Runs the tasks in up to this many threads, one of which is the caller's, and waits for all of them.
     *
     * @return the results in the order of the tasks
     */
    static <T> List<T> run(List<Supplier<T>> tasks, int threads) {
        List<T> results = Arrays.asList(newArray(tasks.size()));
        AtomicInteger next = new AtomicInteger();
        Runnable worker = () -> {
            for (int i = next.getAndIncrement(); i < tasks.size(); i = next.getAndIncrement()) {
                results.set(i, tasks.get(i).get());
            }
        };
        List<CompletableFuture<Void>> helpers = new ArrayList<>();
        for (int i = 1; i < Math.min(threads, tasks.size()); i++) {
            helpers.add(CompletableFuture.runAsync(worker, Thread::startVirtualThread));
        }
        try {
            worker.run();
        } finally {
            // Unlike other ways to wait, join never interrupts the helpers, which would close the files they use.
            CompletableFuture.allOf(helpers.toArray(CompletableFuture[]::new)).join();
        }
        return results;
    }

    @SuppressWarnings("unchecked")
    private static <T> T[] newArray(int size) {
        return (T[]) new Object[size]; // never leaves this class as an array
    }
}
