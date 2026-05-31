package ru.coursework.rxjava;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Тестовый {@link Observer}, который запоминает все полученные события
 * для последующих ассертов. Поддерживает многопоточные сценарии:
 * счётчики и списки потокобезопасны, есть {@link #await(long, TimeUnit)}
 * для ожидания терминального сигнала (onComplete / onError).
 */
public class TestObserver<T> implements Observer<T> {

    private final List<T> items = Collections.synchronizedList(new ArrayList<>());
    private final List<Throwable> errors = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger completions = new AtomicInteger(0);
    private final CountDownLatch terminal = new CountDownLatch(1);

    @Override public void onNext(T item) { items.add(item); }
    @Override public void onError(Throwable t) { errors.add(t); terminal.countDown(); }
    @Override public void onComplete() { completions.incrementAndGet(); terminal.countDown(); }

    public List<T> items() { return new ArrayList<>(items); }
    public List<Throwable> errors() { return new ArrayList<>(errors); }
    public int completions() { return completions.get(); }

    public boolean await(long timeout, TimeUnit unit) throws InterruptedException {
        return terminal.await(timeout, unit);
    }
}
