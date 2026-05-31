# Курсовая работа: собственная мини-RxJava

Учебная реализация реактивной библиотеки на Java: интерфейс `Observer`,
класс `Observable`, операторы `map / filter / flatMap`, отмена подписки
через `Disposable`, переключение потоков через `subscribeOn` / `observeOn`
и три варианта `Scheduler` (IO, Computation, Single).

Покрыто JUnit 5-тестами (24 теста, все зелёные).

## Структура проекта

```
src/
├── main/java/ru/coursework/rxjava/
│   ├── Observer.java                — контракт получателя событий
│   ├── Observable.java              — источник + все операторы
│   ├── OnSubscribe.java             — функциональный интерфейс источника
│   ├── SafeSubscriber.java          — обёртка, соблюдающая Rx Contract
│   ├── Disposable.java              — отмена подписки
│   ├── schedulers/
│   │   ├── Scheduler.java
│   │   ├── IOThreadScheduler.java       — CachedThreadPool
│   │   ├── ComputationScheduler.java    — FixedThreadPool(N_CPU)
│   │   └── SingleThreadScheduler.java   — SingleThreadExecutor
│   └── demo/Main.java               — интерактивная демонстрация
└── test/java/ru/coursework/rxjava/
    ├── TestObserver.java            — потокобезопасный обозреватель для тестов
    ├── ObservableBasicTest.java     — create, subscribe, Rx Contract
    ├── OperatorsTest.java           — map / filter / flatMap + ошибки
    ├── DisposableTest.java          — отмена подписки
    └── SchedulersTest.java          — subscribeOn, observeOn, многопоточность
```

## Сборка и запуск

Требуется Java 17+ и Maven 3.8+.

```bash
# Запустить тесты (24 шт)
mvn test

# Запустить демонстрацию
mvn -q compile exec:java
```

## Архитектура

Реализация повторяет «классическую» модель Rx, но в максимально
сжатом виде. Главные сущности:

### Observer\<T\>

Интерфейс с тремя методами:
* `onNext(T)` — очередной элемент;
* `onError(Throwable)` — завершение по ошибке;
* `onComplete()` — нормальное завершение.

Любой `Observer` подчиняется **Rx Contract**: после `onError` или
`onComplete` дальнейших уведомлений не приходит. Соблюдение контракта
гарантирует не сам пользователь, а внутренний `SafeSubscriber`.

### Observable\<T\>

Холодный (cold) источник: каждый `subscribe()` приводит к новому
запуску лямбды-источника `OnSubscribe`. Создаётся через
`Observable.create(OnSubscribe)` или фабрики `just(...)` / `error(...)`.

Операторы возвращают **новый** `Observable`, который при подписке
оборачивает наблюдателя и подписывается на исходный. То есть цепочка
`a.map(...).filter(...).subscribe(observer)` — это «луковица» из
оболочек, и эмиссия течёт строго сверху вниз.

### SafeSubscriber

Внутренний адаптер, который:
* пропускает события только до первого терминального сигнала;
* перехватывает исключения, выброшенные внутри `onNext` потребителя,
  и направляет их в `onError`;
* одновременно реализует `Disposable` — пользователь получает его как
  результат `subscribe()` и может отменить подписку в любой момент.

### Disposable

Простой атомарный флаг с операциями `dispose()` / `isDisposed()`.
Используется и как «контракт отмены» от пользователя, и внутри
`Observable` (например, эмиттер может смотреть на `isDisposed()` и
прекращать генерацию).

### Операторы

* **map(Function)** — оборачивает источник новым `Observer`,
  применяет функцию в `onNext` и пробрасывает результат дальше.
  Исключение в `mapper` уходит в `onError`.
* **filter(Predicate)** — аналогично, но решает, пробрасывать ли элемент.
* **flatMap(Function -> Observable)** — для каждого элемента запускает
  внутренний `Observable` и сливает все эмиссии в общий downstream.
  Используется счётчик активных источников: терминал улетает только
  после завершения как «корневого» источника, так и всех внутренних.
  Доступ к downstream сериализован монитором (`synchronized(gate)`),
  чтобы выдержать конкурентные `onNext` от нескольких внутренних подписок.

### Schedulers и переключение потоков

`Scheduler` — простой интерфейс с одним методом `execute(Runnable)`.
Три реализации:

| Реализация | Под капотом | Применение |
|---|---|---|
| `IOThreadScheduler`     | `Executors.newCachedThreadPool()`    | блокирующий I/O: сеть, диск, БД; много коротких задач, потоки переиспользуются |
| `ComputationScheduler`  | `Executors.newFixedThreadPool(N_CPU)`| CPU-bound вычисления; число потоков ограничено числом ядер, нет лишних контекстов |
| `SingleThreadScheduler` | `Executors.newSingleThreadExecutor()`| гарантированно последовательное выполнение; имитация UI-потока, сериализация состояния |

Все три используют демон-потоки с осмысленными именами
(`rx-io-1`, `rx-computation-1`, `rx-single-1`) — это упрощает
отладку и не мешает JVM завершиться.

`subscribeOn(scheduler)` оборачивает источник так, что весь процесс
подписки на upstream запускается через `scheduler.execute(...)`.
Эффект «глобальный» — действует на самый верх цепочки. Повторный
`subscribeOn` ниже по цепочке игнорируется (стандарт RxJava).

`observeOn(scheduler)` переключает поток доставки событий вниз
по цепочке. Реализован через **`SerialDispatcher`** — трамплин-очередь
поверх произвольного `Scheduler`. Дисптачер гарантирует FIFO-порядок
событий даже на многопоточном пуле (IO/Computation): пока кто-то
обрабатывает очередь, новые задачи кладутся в неё, а не запускаются
параллельно. Это убирает гонки, которые иначе были бы возможны при
конкурентном `onNext` из разных потоков пула.

## Принципы работы Schedulers и где их применять

* **IO** — много коротких блокирующих задач, основное время —
  ожидание внешнего ресурса. Пул растёт «как надо», избыток потоков
  не страшен, потому что они большую часть времени спят.
* **Computation** — задачи упираются в CPU. Лишние потоки только
  навредят (context switch), поэтому используем фиксированный пул
  ровно по числу ядер.
* **Single** — последовательное выполнение, удобно для сериализации
  обращений к не-thread-safe ресурсу (например, обновление общей
  структуры данных) и как замена «main thread» в нативных приложениях.

Типичный паттерн:

```java
Observable.<String>create(emitter -> {
        // тяжёлый I/O — выполняется в rx-io
        emitter.onNext(fetchFromNetwork());
        emitter.onComplete();
    })
    .subscribeOn(new IOThreadScheduler())   // источник — на IO
    .map(s -> heavyParse(s))                 // парсинг там же
    .observeOn(new SingleThreadScheduler())  // обработка результата — в «UI»
    .subscribe(result -> updateUi(result));
```

## Примеры использования

Простой пайплайн:

```java
Observable.just(1, 2, 3, 4, 5)
    .filter(n -> n % 2 == 1)
    .map(n -> n * n)
    .subscribe(n -> System.out.println("got " + n));
// 1, 9, 25
```

`flatMap` — превращение каждого элемента в подпоток:

```java
Observable.just("foo", "bar")
    .flatMap(s -> Observable.just(s.toUpperCase(), s.toLowerCase()))
    .subscribe(System.out::println);
// FOO, foo, BAR, bar
```

Обработка ошибок: любой `throw` внутри `map / filter / flatMap`
или внутри пользовательского `OnSubscribe` автоматически попадает в
`onError`:

```java
Observable.just(1, 2, 0, 3)
    .map(n -> 10 / n)
    .subscribe(new Observer<Integer>() {
        public void onNext(Integer v) { System.out.println(v); }
        public void onError(Throwable t) { System.out.println("err: " + t); }
        public void onComplete() { }
    });
// 10, 5, err: java.lang.ArithmeticException: / by zero
```

Отмена подписки:

```java
Disposable sub = Observable.<Integer>create(emitter -> {
        for (int i = 0; i < 100; i++) {
            if (!emitter.equals(null)) emitter.onNext(i);
        }
        emitter.onComplete();
    }).subscribe(System.out::println);

sub.dispose();         // дальнейшие onNext игнорируются
sub.isDisposed();      // true
```

Многопоточность:

```java
new Observable...
    .subscribeOn(new IOThreadScheduler())     // источник — на пуле IO
    .observeOn(new SingleThreadScheduler())   // доставка — в один поток
    .subscribe(observer);
```

## Процесс тестирования

Тесты разбиты на четыре файла по смыслу:

### `ObservableBasicTest`
* `create_emits_items_and_completes` — корректный поток событий;
* `just_emits_all_arguments_in_order` — фабрика `just`;
* `error_in_source_is_delivered_to_observer` — исключение из `OnSubscribe`;
* `error_factory_emits_only_error` — фабрика `error`;
* `after_complete_further_onNext_is_ignored` — Rx Contract: после
  терминала ничего не доставляется;
* `exception_in_observer_onNext_is_routed_to_onError` — исключение
  у потребителя превращается в `onError`.

### `OperatorsTest`
* `map_transforms_each_item`;
* `map_routes_thrown_exception_to_onError`;
* `filter_keeps_only_matching_items`;
* `filter_routes_predicate_exception_to_onError`;
* `chain_of_map_and_filter_works_in_correct_order`;
* `flatMap_flattens_inner_observables_preserving_per_source_order`;
* `flatMap_propagates_error_from_inner_observable`;
* `flatMap_propagates_exception_thrown_by_mapper`.

### `DisposableTest`
* `dispose_prevents_further_onNext_delivery` — поведение после dispose;
* `dispose_during_emission_stops_delivery` — отмена «в середине» эмиссии;
* `dispose_is_idempotent` — повторный вызов безопасен;
* `empty_disposable_can_be_created_and_used` — фабрика `Disposable.empty()`.

### `SchedulersTest`
* `subscribeOn_runs_source_off_calling_thread` — проверяем, что
  источник реально исполняется на `rx-io-*`;
* `observeOn_switches_delivery_thread` — доставка `onNext` уходит на
  `rx-single-*`;
* `observeOn_preserves_order_under_multithreaded_scheduler` — 200
  элементов через многопоточный `Computation` приходят в исходном
  порядке (проверяет работу `SerialDispatcher`);
* `subscribeOn_does_not_block_calling_thread` — `subscribe()` возвращается
  сразу, даже если внутри источника `Thread.sleep(200)`;
* `flatMap_with_subscribeOn_runs_inner_observables_in_parallel` —
  4 задачи по 150мс на пуле из 2 потоков укладываются в < 600мс;
* `single_thread_scheduler_serializes_tasks_in_order` — FIFO-порядок
  на `SingleThreadScheduler`.

Многопоточные тесты используют вспомогательный `TestObserver` с
`CountDownLatch` для ожидания терминального сигнала вместо «слепых»
`Thread.sleep`.

Запуск:

```bash
mvn test
# [INFO] Tests run: 24, Failures: 0, Errors: 0, Skipped: 0
# [INFO] BUILD SUCCESS
```

## Формат сдачи

Содержимое каталога — полное решение:

* код библиотеки: `src/main/java/ru/coursework/rxjava/**`
* демонстрация: `ru.coursework.rxjava.demo.Main`
* отчёт: данный `README.md`
* юнит-тесты: `src/test/java/ru/coursework/rxjava/**`
* сборка: `pom.xml` (JUnit 5)
