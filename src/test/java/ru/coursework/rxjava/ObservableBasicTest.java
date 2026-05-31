package ru.coursework.rxjava;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Базовые сценарии: create, subscribe, доставка onNext/onComplete/onError,
 * контракт «после терминального события — никаких больше уведомлений».
 */
class ObservableBasicTest {

    @Test
    void create_emits_items_and_completes() {
        TestObserver<String> ob = new TestObserver<>();
        Observable.<String>create(emitter -> {
            emitter.onNext("a");
            emitter.onNext("b");
            emitter.onComplete();
        }).subscribe(ob);

        assertEquals(List.of("a", "b"), ob.items());
        assertEquals(1, ob.completions());
        assertTrue(ob.errors().isEmpty());
    }

    @Test
    void just_emits_all_arguments_in_order() {
        TestObserver<Integer> ob = new TestObserver<>();
        Observable.just(1, 2, 3).subscribe(ob);

        assertEquals(List.of(1, 2, 3), ob.items());
        assertEquals(1, ob.completions());
    }

    @Test
    void error_in_source_is_delivered_to_observer() {
        TestObserver<Integer> ob = new TestObserver<>();
        RuntimeException boom = new RuntimeException("boom");

        Observable.<Integer>create(emitter -> { throw boom; }).subscribe(ob);

        assertEquals(1, ob.errors().size());
        assertSame(boom, ob.errors().get(0));
        assertEquals(0, ob.completions());
    }

    @Test
    void error_factory_emits_only_error() {
        TestObserver<Integer> ob = new TestObserver<>();
        RuntimeException ex = new RuntimeException("x");

        Observable.<Integer>error(ex).subscribe(ob);

        assertEquals(List.of(ex), ob.errors());
        assertTrue(ob.items().isEmpty());
    }

    @Test
    void after_complete_further_onNext_is_ignored() {
        AtomicInteger received = new AtomicInteger();
        Observable.<Integer>create(emitter -> {
            emitter.onComplete();
            // Эта эмиссия должна быть отброшена SafeSubscriber'ом.
            emitter.onNext(42);
        }).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) { received.incrementAndGet(); }
            @Override public void onError(Throwable t) { fail("no error expected"); }
            @Override public void onComplete() { }
        });
        assertEquals(0, received.get());
    }

    @Test
    void exception_in_observer_onNext_is_routed_to_onError() {
        TestObserver<Integer> ob = new TestObserver<>() {
            @Override public void onNext(Integer item) {
                throw new IllegalStateException("downstream boom");
            }
        };
        Observable.just(1).subscribe(ob);

        assertEquals(1, ob.errors().size());
        assertInstanceOf(IllegalStateException.class, ob.errors().get(0));
    }
}
