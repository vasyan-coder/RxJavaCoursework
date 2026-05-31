package ru.coursework.rxjava;

import ru.coursework.rxjava.schedulers.Scheduler;

import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Базовый источник реактивных событий. Создаётся через статический
 * {@link #create(OnSubscribe)}; цепочки строятся через операторы
 * {@link #map}, {@link #filter}, {@link #flatMap}, {@link #subscribeOn},
 * {@link #observeOn}. Подписка возвращает {@link Disposable} — отмену
 * можно вызвать в любой момент.
 *
 * <p>Класс холодный (cold): новая подписка приводит к новому вызову
 * {@link OnSubscribe#subscribe(Observer)}.
 *
 * @param <T> тип элементов потока
 */
public final class Observable<T> {

    private final OnSubscribe<T> source;

    private Observable(OnSubscribe<T> source) {
        this.source = source;
    }

    // ---------------------------------------------------------- factories

    /** Создать поток из лямбды-источника. */
    public static <T> Observable<T> create(OnSubscribe<T> source) {
        Objects.requireNonNull(source, "source");
        return new Observable<>(source);
    }

    /** Поток из перечисленных элементов. Удобно для тестов. */
    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        Objects.requireNonNull(items, "items");
        return create(observer -> {
            for (T it : items) {
                observer.onNext(it);
            }
            observer.onComplete();
        });
    }

    /** Поток, который сразу завершается ошибкой. */
    public static <T> Observable<T> error(Throwable t) {
        Objects.requireNonNull(t, "throwable");
        return create(observer -> observer.onError(t));
    }

    // -------------------------------------------------------- subscription

    /**
     * Подписать наблюдателя на источник. Возвращает {@link Disposable},
     * с помощью которого можно отменить дальнейшую обработку.
     */
    public Disposable subscribe(Observer<? super T> observer) {
        Objects.requireNonNull(observer, "observer");
        SafeSubscriber<T> safe = new SafeSubscriber<>(observer);
        try {
            source.subscribe(safe);
        } catch (Throwable ex) {
            safe.onError(ex);
        }
        return safe;
    }

    /** Удобный shortcut: подписаться только на onNext-события. */
    public Disposable subscribe(java.util.function.Consumer<? super T> onNext) {
        return subscribe(new Observer<T>() {
            @Override public void onNext(T item) { onNext.accept(item); }
            @Override public void onError(Throwable t) { t.printStackTrace(); }
            @Override public void onComplete() { }
        });
    }

    // ------------------------------------------------------------ operators

    /** Преобразует каждый элемент потока с помощью {@code mapper}. */
    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return create(downstream -> this.subscribe(new Observer<T>() {
            @Override public void onNext(T item) {
                R result;
                try {
                    result = mapper.apply(item);
                } catch (Throwable ex) {
                    downstream.onError(ex);
                    return;
                }
                downstream.onNext(result);
            }
            @Override public void onError(Throwable t) { downstream.onError(t); }
            @Override public void onComplete() { downstream.onComplete(); }
        }));
    }

    /** Пропускает только элементы, удовлетворяющие предикату. */
    public Observable<T> filter(Predicate<? super T> predicate) {
        Objects.requireNonNull(predicate, "predicate");
        return create(downstream -> this.subscribe(new Observer<T>() {
            @Override public void onNext(T item) {
                boolean keep;
                try {
                    keep = predicate.test(item);
                } catch (Throwable ex) {
                    downstream.onError(ex);
                    return;
                }
                if (keep) downstream.onNext(item);
            }
            @Override public void onError(Throwable t) { downstream.onError(t); }
            @Override public void onComplete() { downstream.onComplete(); }
        }));
    }

    /**
     * Превращает каждый элемент во вложенный {@link Observable} и
     * сливает их выходы в общий поток. Завершение наступает после
     * того, как завершится источник и все вложенные потоки.
     *
     * <p>Внутри используется синхронизация на downstream — внутренние
     * подписки могут выполняться параллельно при использовании
     * {@code subscribeOn} в маппере.
     */
    public <R> Observable<R> flatMap(Function<? super T, Observable<? extends R>> mapper) {
        Objects.requireNonNull(mapper, "mapper");
        return create(downstream -> {
            AtomicInteger active = new AtomicInteger(1);
            AtomicBoolean terminated = new AtomicBoolean(false);
            Object gate = new Object();

            Observer<T> upstream = new Observer<T>() {
                @Override public void onNext(T item) {
                    if (terminated.get()) return;
                    Observable<? extends R> inner;
                    try {
                        inner = mapper.apply(item);
                    } catch (Throwable ex) {
                        onError(ex);
                        return;
                    }
                    if (inner == null) return;
                    active.incrementAndGet();
                    inner.subscribe(new Observer<R>() {
                        @Override public void onNext(R i) {
                            if (terminated.get()) return;
                            synchronized (gate) {
                                if (!terminated.get()) downstream.onNext(i);
                            }
                        }
                        @Override public void onError(Throwable t) {
                            if (terminated.compareAndSet(false, true)) {
                                synchronized (gate) { downstream.onError(t); }
                            }
                        }
                        @Override public void onComplete() {
                            if (active.decrementAndGet() == 0
                                    && terminated.compareAndSet(false, true)) {
                                synchronized (gate) { downstream.onComplete(); }
                            }
                        }
                    });
                }
                @Override public void onError(Throwable t) {
                    if (terminated.compareAndSet(false, true)) {
                        synchronized (gate) { downstream.onError(t); }
                    }
                }
                @Override public void onComplete() {
                    if (active.decrementAndGet() == 0
                            && terminated.compareAndSet(false, true)) {
                        synchronized (gate) { downstream.onComplete(); }
                    }
                }
            };
            this.subscribe(upstream);
        });
    }

    // ------------------------------------------------------- threading

    /**
     * Подписка на источник выполняется в указанном шедулере. Поток,
     * на котором был вызван {@code subscribe}, не блокируется.
     */
    public Observable<T> subscribeOn(Scheduler scheduler) {
        Objects.requireNonNull(scheduler, "scheduler");
        return create(downstream ->
                scheduler.execute(() -> this.subscribe(downstream)));
    }

    /**
     * События доставляются вниз по цепочке через указанный шедулер.
     * Внутри используется трамплин-очередь, поэтому порядок элементов
     * сохраняется даже при многопоточном шедулере.
     */
    public Observable<T> observeOn(Scheduler scheduler) {
        Objects.requireNonNull(scheduler, "scheduler");
        return create(downstream -> {
            SerialDispatcher dispatcher = new SerialDispatcher(scheduler);
            this.subscribe(new Observer<T>() {
                @Override public void onNext(T item) {
                    dispatcher.schedule(() -> downstream.onNext(item));
                }
                @Override public void onError(Throwable t) {
                    dispatcher.schedule(() -> downstream.onError(t));
                }
                @Override public void onComplete() {
                    dispatcher.schedule(downstream::onComplete);
                }
            });
        });
    }

    /**
     * Сериализатор задач поверх произвольного {@link Scheduler}. Гарантирует
     * выполнение Runnable строго по порядку (FIFO), не блокируя поток-отправитель.
     */
    private static final class SerialDispatcher {
        private final Scheduler scheduler;
        private final Queue<Runnable> queue = new ConcurrentLinkedQueue<>();
        private final AtomicBoolean draining = new AtomicBoolean(false);

        SerialDispatcher(Scheduler scheduler) {
            this.scheduler = scheduler;
        }

        void schedule(Runnable r) {
            queue.offer(r);
            if (draining.compareAndSet(false, true)) {
                scheduler.execute(this::drain);
            }
        }

        private void drain() {
            try {
                Runnable r;
                while ((r = queue.poll()) != null) {
                    r.run();
                }
            } finally {
                draining.set(false);
                if (!queue.isEmpty() && draining.compareAndSet(false, true)) {
                    scheduler.execute(this::drain);
                }
            }
        }
    }
}
