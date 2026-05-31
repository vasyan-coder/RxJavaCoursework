package ru.coursework.rxjava.schedulers;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Шедулер для I/O-bound операций — аналог {@code Schedulers.io()}.
 * Под капотом — {@link Executors#newCachedThreadPool()}: создаёт потоки
 * по мере необходимости и переиспользует ранее освободившиеся,
 * что хорошо подходит для большого числа коротких блокирующих вызовов
 * (сеть, диск, БД).
 */
public final class IOThreadScheduler implements Scheduler {

    private static final AtomicInteger IDX = new AtomicInteger();
    private final ExecutorService executor;

    public IOThreadScheduler() {
        this.executor = Executors.newCachedThreadPool(r -> {
            Thread t = new Thread(r, "rx-io-" + IDX.incrementAndGet());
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
