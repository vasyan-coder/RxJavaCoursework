package ru.coursework.rxjava;

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Тесты операторов преобразования: map, filter, flatMap.
 * Проверяется и положительный сценарий, и распространение ошибок,
 * когда исключение возникает внутри функции-маппера/предиката.
 */
class OperatorsTest {

    @Test
    void map_transforms_each_item() {
        TestObserver<Integer> ob = new TestObserver<>();
        Observable.just(1, 2, 3).map(n -> n * 10).subscribe(ob);

        assertEquals(List.of(10, 20, 30), ob.items());
        assertEquals(1, ob.completions());
    }

    @Test
    void map_routes_thrown_exception_to_onError() {
        TestObserver<Integer> ob = new TestObserver<>();
        Observable.just(1, 2, 3)
                .map(n -> {
                    if (n == 2) throw new RuntimeException("bad");
                    return n;
                })
                .subscribe(ob);

        assertEquals(List.of(1), ob.items());
        assertEquals(1, ob.errors().size());
        assertEquals("bad", ob.errors().get(0).getMessage());
    }

    @Test
    void filter_keeps_only_matching_items() {
        TestObserver<Integer> ob = new TestObserver<>();
        Observable.just(1, 2, 3, 4, 5)
                .filter(n -> n % 2 == 0)
                .subscribe(ob);

        assertEquals(List.of(2, 4), ob.items());
        assertEquals(1, ob.completions());
    }

    @Test
    void filter_routes_predicate_exception_to_onError() {
        TestObserver<Integer> ob = new TestObserver<>();
        Observable.just(1, 2, 3)
                .filter(n -> { throw new IllegalArgumentException("nope"); })
                .subscribe(ob);

        assertEquals(0, ob.items().size());
        assertEquals(1, ob.errors().size());
        assertInstanceOf(IllegalArgumentException.class, ob.errors().get(0));
    }

    @Test
    void chain_of_map_and_filter_works_in_correct_order() {
        TestObserver<Integer> ob = new TestObserver<>();
        Observable.just(1, 2, 3, 4)
                .map(n -> n * n)        // 1, 4, 9, 16
                .filter(n -> n > 4)     // 9, 16
                .subscribe(ob);

        assertEquals(List.of(9, 16), ob.items());
    }

    @Test
    void flatMap_flattens_inner_observables_preserving_per_source_order() {
        TestObserver<Integer> ob = new TestObserver<>();
        Observable.just(1, 2, 3)
                .flatMap(n -> Observable.just(n, n * 10))
                .subscribe(ob);

        assertEquals(List.of(1, 10, 2, 20, 3, 30), ob.items());
        assertEquals(1, ob.completions());
    }

    @Test
    void flatMap_propagates_error_from_inner_observable() {
        TestObserver<Integer> ob = new TestObserver<>();
        RuntimeException inner = new RuntimeException("inner");
        Observable.just(1, 2, 3)
                .flatMap(n -> n == 2 ? Observable.<Integer>error(inner) : Observable.just(n))
                .subscribe(ob);

        assertEquals(1, ob.errors().size());
        assertSame(inner, ob.errors().get(0));
    }

    @Test
    void flatMap_propagates_exception_thrown_by_mapper() {
        TestObserver<Integer> ob = new TestObserver<>();
        Observable.just(1, 2, 3)
                .flatMap(n -> {
                    if (n == 2) throw new RuntimeException("mapper");
                    return Observable.just(n);
                })
                .subscribe(ob);

        assertEquals(1, ob.errors().size());
        assertEquals("mapper", ob.errors().get(0).getMessage());
    }
}
