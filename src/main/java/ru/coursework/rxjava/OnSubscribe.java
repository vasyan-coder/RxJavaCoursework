package ru.coursework.rxjava;

/**
 * Лямбда-точка генерации событий потока, передаваемая в
 * {@link Observable#create(OnSubscribe)}. Реализация получает
 * подписчика и вольна синхронно или асинхронно вызывать
 * {@code onNext/onError/onComplete}.
 */
@FunctionalInterface
public interface OnSubscribe<T> {

    /**
     * Производит события в данного подписчика.
     * Любые брошенные исключения будут перехвачены и переданы в
     * {@link Observer#onError(Throwable)}.
     */
    void subscribe(Observer<? super T> observer) throws Throwable;
}
