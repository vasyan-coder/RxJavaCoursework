package ru.coursework.rxjava.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Шедулер с единственным потоком — аналог {@code Schedulers.single()}.
 * Гарантирует, что все запланированные задачи выполняются строго
 * последовательно, в порядке поступления. Удобно для последовательного
 * обновления состояния, эмуляции «UI-потока» и сериализации событий.
 */
public final class SingleThreadScheduler implements Scheduler {

    private static final AtomicInteger IDX = new AtomicInteger();
    private final ExecutorService executor;

    public SingleThreadScheduler() {
        this.executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "rx-single-" + IDX.incrementAndGet());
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
