package ru.coursework.rxjava;

import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Дескриптор подписки, который позволяет отменить дальнейшую обработку
 * элементов. После вызова {@link #dispose()} операторы должны прекратить
 * передачу событий вниз по цепочке.
 */
public interface Disposable {

    /** Отменяет подписку. Повторные вызовы должны быть безопасны. */
    void dispose();

    /** {@code true}, если подписка уже отменена. */
    boolean isDisposed();

    /** Возвращает примитивную реализацию на базе {@link AtomicBoolean}. */
    static Disposable empty() {
        return new SimpleDisposable();
    }

    /** Стандартная реализация: один атомарный флаг. */
    final class SimpleDisposable implements Disposable {
        private final AtomicBoolean disposed = new AtomicBoolean(false);

        @Override
        public void dispose() {
            disposed.set(true);
        }

        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
    }
}
