package rx;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

/**
 * Abstraction over a thread or thread pool that can execute {@link Runnable} tasks.
 */
public interface Scheduler {

    /** Schedule a task for execution on this scheduler. */
    void execute(Runnable task);

    // ── Built-in schedulers ────────────────────────────────────────────────

    /**
     * Backed by a cached thread pool ({@link Executors#newCachedThreadPool}).
     * Suitable for IO-bound work: network calls, file reads, database queries.
     * Spawns new threads on demand and reuses idle ones.
     */
    static Scheduler io() {
        return new IOThreadScheduler();
    }

    /**
     * Backed by a fixed thread pool sized to {@code Runtime.availableProcessors()}.
     * Suitable for CPU-bound (computation) work.
     * Using more threads than CPUs would only add context-switch overhead.
     */
    static Scheduler computation() {
        return new ComputationScheduler();
    }

    /**
     * Backed by a single-thread executor.
     * Guarantees serial execution of all tasks — useful for UI updates
     * or any resource that must be accessed from one thread.
     */
    static Scheduler single() {
        return new SingleThreadScheduler();
    }

    // ── Implementations ────────────────────────────────────────────────────

    final class IOThreadScheduler implements Scheduler {
        private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "rx-io-" + System.nanoTime());
            t.setDaemon(true);
            return t;
        });

        @Override
        public void execute(Runnable task) {
            executor.execute(task);
        }
    }

    final class ComputationScheduler implements Scheduler {
        private final ExecutorService executor = Executors.newFixedThreadPool(
                Runtime.getRuntime().availableProcessors(), r -> {
                    Thread t = new Thread(r, "rx-computation-" + System.nanoTime());
                    t.setDaemon(true);
                    return t;
                });

        @Override
        public void execute(Runnable task) {
            executor.execute(task);
        }
    }

    final class SingleThreadScheduler implements Scheduler {
        private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "rx-single");
            t.setDaemon(true);
            return t;
        });

        @Override
        public void execute(Runnable task) {
            executor.execute(task);
        }
    }
}
