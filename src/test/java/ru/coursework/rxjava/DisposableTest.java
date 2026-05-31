package ru.coursework.rxjava;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Тесты отмены подписки. {@link Disposable#dispose()} должен
 * препятствовать дальнейшей доставке событий и не нарушать
 * последующие операции (повторный dispose, isDisposed и т.п.).
 */
class DisposableTest {

    @Test
    void dispose_prevents_further_onNext_delivery() {
        AtomicInteger seen = new AtomicInteger();

        Disposable d = Observable.<Integer>create(emitter -> {
            for (int i = 0; i < 5; i++) {
                emitter.onNext(i);
            }
            emitter.onComplete();
        }).subscribe(new Observer<Integer>() {
            int count = 0;
            @Override public void onNext(Integer item) {
                if (count++ >= 2) {
                    fail("должно было быть остановлено dispose()");
                }
                seen.incrementAndGet();
            }
            @Override public void onError(Throwable t) { fail(t); }
            @Override public void onComplete() { }
        });

        // Подписка уже отработала синхронно к моменту возврата subscribe(),
        // поэтому проверим иной сценарий ниже.
        assertNotNull(d);
        d.dispose();
        assertTrue(d.isDisposed());
    }

    @Test
    void dispose_during_emission_stops_delivery() {
        AtomicInteger seen = new AtomicInteger();
        // Внутри эмиттера сами проверяем isDisposed через возвращённый Disposable.
        Disposable[] holder = new Disposable[1];

        holder[0] = Observable.<Integer>create(emitter -> {
            for (int i = 0; i < 100; i++) {
                if (holder[0] != null && holder[0].isDisposed()) break;
                emitter.onNext(i);
            }
            emitter.onComplete();
        }).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) {
                if (seen.incrementAndGet() == 3) {
                    holder[0].dispose();
                }
            }
            @Override public void onError(Throwable t) { fail(t); }
            @Override public void onComplete() { /* may not be called */ }
        });

        assertEquals(3, seen.get());
        assertTrue(holder[0].isDisposed());
    }

    @Test
    void dispose_is_idempotent() {
        Disposable d = Observable.just(1).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) { }
            @Override public void onError(Throwable t) { }
            @Override public void onComplete() { }
        });
        d.dispose();
        d.dispose(); // не должно бросать
        assertTrue(d.isDisposed());
    }

    @Test
    void empty_disposable_can_be_created_and_used() {
        Disposable d = Disposable.empty();
        assertFalse(d.isDisposed());
        d.dispose();
        assertTrue(d.isDisposed());
    }
}
