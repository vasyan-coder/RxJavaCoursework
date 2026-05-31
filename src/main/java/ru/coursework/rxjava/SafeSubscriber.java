package ru.coursework.rxjava;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Обёртка вокруг пользовательского {@link Observer}, гарантирующая
 * соблюдение реактивного контракта:
 * <ul>
 *     <li>после {@code onError} или {@code onComplete} никаких
 *         дальнейших уведомлений не будет;</li>
 *     <li>после вызова {@link #dispose()} события отбрасываются;</li>
 *     <li>исключение, брошенное самим подписчиком из {@code onNext},
 *         пробрасывается в {@code onError} и больше ничего не идёт.</li>
 * </ul>
 *
 * Этот же класс одновременно является {@link Disposable}, что позволяет
 * вернуть его из {@link Observable#subscribe(Observer)}.
 */
final class SafeSubscriber<T> implements Observer<T>, Disposable {

    private final Observer<? super T> downstream;
    private final AtomicBoolean disposed = new AtomicBoolean(false);
    private volatile boolean terminated = false;

    SafeSubscriber(Observer<? super T> downstream) {
        this.downstream = downstream;
    }

    @Override
    public void onNext(T item) {
        if (disposed.get() || terminated) return;
        try {
            downstream.onNext(item);
        } catch (Throwable ex) {
            onError(ex);
        }
    }

    @Override
    public void onError(Throwable t) {
        if (disposed.get() || terminated) return;
        terminated = true;
        try {
            downstream.onError(t);
        } finally {
            dispose();
        }
    }

    @Override
    public void onComplete() {
        if (disposed.get() || terminated) return;
        terminated = true;
        try {
            downstream.onComplete();
        } finally {
            dispose();
        }
    }

    @Override
    public void dispose() {
        disposed.set(true);
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
