package ru.coursework.rxjava.demo;

import ru.coursework.rxjava.Observable;
import ru.coursework.rxjava.Observer;
import ru.coursework.rxjava.schedulers.ComputationScheduler;
import ru.coursework.rxjava.schedulers.IOThreadScheduler;
import ru.coursework.rxjava.schedulers.SingleThreadScheduler;

/**
 * Демонстрация использования библиотеки. Все примеры показывают
 * один аспект API и предназначены для запуска руками.
 */
public final class Main {

    public static void main(String[] args) throws Exception {
        log("===== Demo: create + subscribe =====");
        Observable.create(observer -> {
            observer.onNext("hello");
            observer.onNext("world");
            observer.onComplete();
        }).subscribe(printer("basic"));

        log("===== Demo: map + filter =====");
        Observable.just(1, 2, 3, 4, 5)
                .filter(n -> n % 2 == 1)
                .map(n -> n * n)
                .subscribe(printer("oddSquares"));

        log("===== Demo: flatMap =====");
        Observable.just(1, 2, 3)
                .flatMap(n -> Observable.just(n, n * 10))
                .subscribe(printer("flatten"));

        log("===== Demo: subscribeOn(IO) + observeOn(single) =====");
        IOThreadScheduler io = new IOThreadScheduler();
        SingleThreadScheduler single = new SingleThreadScheduler();
        Observable.just("alpha", "beta", "gamma")
                .map(s -> {
                    log("map() runs on " + Thread.currentThread().getName());
                    return s.toUpperCase();
                })
                .subscribeOn(io)
                .observeOn(single)
                .subscribe(printer("threaded"));

        Thread.sleep(500);

        log("===== Demo: ComputationScheduler =====");
        ComputationScheduler comp = new ComputationScheduler();
        Observable.just(10, 20, 30)
                .subscribeOn(comp)
                .map(n -> {
                    log("compute on " + Thread.currentThread().getName());
                    return n * n;
                })
                .subscribe(printer("comp"));

        Thread.sleep(500);

        log("===== Demo: error propagation =====");
        Observable.just(1, 2, 0, 3)
                .map(n -> 10 / n)
                .subscribe(printer("err"));

        log("===== Demo: dispose() =====");
        var sub = Observable.<Integer>create(obs -> {
            for (int i = 0; i < 10; i++) {
                obs.onNext(i);
            }
            obs.onComplete();
        }).subscribe(new Observer<Integer>() {
            int seen = 0;
            @Override public void onNext(Integer v) {
                log("dispose-demo got " + v);
                if (++seen == 3) {
                    log("disposing after 3");
                }
            }
            @Override public void onError(Throwable t) { log("err: " + t); }
            @Override public void onComplete() { log("complete"); }
        });
        sub.dispose();

        io.shutdown();
        comp.shutdown();
        single.shutdown();
        log("===== Demo finished =====");
    }

    private static <T> Observer<T> printer(String tag) {
        return new Observer<T>() {
            @Override public void onNext(T item) { log("[" + tag + "] next=" + item); }
            @Override public void onError(Throwable t) { log("[" + tag + "] error=" + t); }
            @Override public void onComplete() { log("[" + tag + "] complete"); }
        };
    }

    private static void log(String msg) {
        System.out.println("[" + Thread.currentThread().getName() + "] " + msg);
    }
}
