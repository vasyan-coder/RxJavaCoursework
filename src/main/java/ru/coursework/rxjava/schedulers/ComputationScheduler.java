package ru.coursework.rxjava.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Шедулер для CPU-bound операций — аналог {@code Schedulers.computation()}.
 * Под капотом — {@link Executors#newFixedThreadPool(int)} с числом
 * потоков, равным числу доступных процессоров. Подходит для тяжёлых
 * вычислений: лишних потоков не создаёт и не страдает от context switch.
 */
public final class ComputationScheduler implements Scheduler {

    private static final AtomicInteger IDX = new AtomicInteger();
    private final ExecutorService executor;

    public ComputationScheduler() {
        this(Runtime.getRuntime().availableProcessors());
    }

    public ComputationScheduler(int threads) {
        this.executor = Executors.newFixedThreadPool(threads, r -> {
            Thread t = new Thread(r, "rx-computation-" + IDX.incrementAndGet());
            t.setDaemon(true);
            return t;
        });
    }

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }

    @Override
    public void shutdown() {
        executor.shutdown();
    }
}
