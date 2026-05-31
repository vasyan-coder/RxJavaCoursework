package ru.coursework.rxjava;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import ru.coursework.rxjava.schedulers.ComputationScheduler;
import ru.coursework.rxjava.schedulers.IOThreadScheduler;
import ru.coursework.rxjava.schedulers.SingleThreadScheduler;

import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Тесты управления потоками: subscribeOn, observeOn и поведение
 * трёх вариантов {@link ru.coursework.rxjava.schedulers.Scheduler}.
 */
class SchedulersTest {

    private IOThreadScheduler io;
    private ComputationScheduler computation;
    private SingleThreadScheduler single;

    @BeforeEach
    void setUp() {
        io = new IOThreadScheduler();
        computation = new ComputationScheduler(2);
        single = new SingleThreadScheduler();
    }

    @AfterEach
    void tearDown() {
        io.shutdown();
        computation.shutdown();
        single.shutdown();
    }

    @Test
    void subscribeOn_runs_source_off_calling_thread() throws Exception {
        String mainName = Thread.currentThread().getName();
        AtomicReference<String> sourceThread = new AtomicReference<>();
        TestObserver<Integer> ob = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            sourceThread.set(Thread.currentThread().getName());
            emitter.onNext(1);
            emitter.onComplete();
        }).subscribeOn(io).subscribe(ob);

        assertTrue(ob.await(2, TimeUnit.SECONDS), "должны были дождаться onComplete");
        assertNotEquals(mainName, sourceThread.get());
        assertTrue(sourceThread.get().startsWith("rx-io-"),
                "source должен исполняться в rx-io пуле, был: " + sourceThread.get());
    }

    @Test
    void observeOn_switches_delivery_thread() throws Exception {
        AtomicReference<String> deliveryThread = new AtomicReference<>();
        TestObserver<Integer> ob = new TestObserver<>() {
            @Override public void onNext(Integer item) {
                if (deliveryThread.get() == null) {
                    deliveryThread.set(Thread.currentThread().getName());
                }
                super.onNext(item);
            }
        };

        Observable.just(1, 2, 3)
                .observeOn(single)
                .subscribe(ob);

        assertTrue(ob.await(2, TimeUnit.SECONDS));
        assertEquals(List.of(1, 2, 3), ob.items());
        assertTrue(deliveryThread.get().startsWith("rx-single-"),
                "доставка должна быть на rx-single, была: " + deliveryThread.get());
    }

    @Test
    void observeOn_preserves_order_under_multithreaded_scheduler() throws Exception {
        TestObserver<Integer> ob = new TestObserver<>();
        Observable.<Integer>create(emitter -> {
            for (int i = 0; i < 200; i++) emitter.onNext(i);
            emitter.onComplete();
        })
                .subscribeOn(io)
                .observeOn(computation)
                .subscribe(ob);

        assertTrue(ob.await(5, TimeUnit.SECONDS));
        assertEquals(200, ob.items().size());
        // SerialDispatcher должен сохранить FIFO даже на пуле из >1 потоков.
        for (int i = 0; i < 200; i++) {
            assertEquals(i, ob.items().get(i));
        }
    }

    @Test
    void subscribeOn_does_not_block_calling_thread() throws Exception {
        long start = System.currentTimeMillis();
        TestObserver<Integer> ob = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            Thread.sleep(200);
            emitter.onNext(1);
            emitter.onComplete();
        }).subscribeOn(io).subscribe(ob);

        long elapsedOnCaller = System.currentTimeMillis() - start;
        assertTrue(elapsedOnCaller < 100,
                "subscribe() не должен блокировать поток-вызыватель, заняло " + elapsedOnCaller + "ms");

        assertTrue(ob.await(2, TimeUnit.SECONDS));
        assertEquals(List.of(1), ob.items());
    }

    @Test
    void flatMap_with_subscribeOn_runs_inner_observables_in_parallel() throws Exception {
        TestObserver<Integer> ob = new TestObserver<>();
        long start = System.currentTimeMillis();

        Observable.just(1, 2, 3, 4)
                .flatMap(n -> Observable.<Integer>create(em -> {
                    Thread.sleep(150);
                    em.onNext(n * n);
                    em.onComplete();
                }).subscribeOn(computation))
                .subscribe(ob);

        assertTrue(ob.await(3, TimeUnit.SECONDS));
        long elapsed = System.currentTimeMillis() - start;

        // 4 элемента × 150мс при последовательной обработке = 600мс.
        // С 2 потоками computation ожидаем ≈ 300мс + издержки.
        assertTrue(elapsed < 600,
                "ожидался параллелизм, ушло " + elapsed + "ms");

        assertEquals(4, ob.items().size());
        assertTrue(ob.items().containsAll(List.of(1, 4, 9, 16)));
    }

    @Test
    void single_thread_scheduler_serializes_tasks_in_order() throws Exception {
        List<Integer> order = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
        java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(5);

        for (int i = 0; i < 5; i++) {
            final int n = i;
            single.execute(() -> {
                order.add(n);
                latch.countDown();
            });
        }
        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(List.of(0, 1, 2, 3, 4), order);
    }
}
