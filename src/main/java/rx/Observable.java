package rx;

import rx.schedulers.Scheduler;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Predicate;

public class Observable<T> {
    private final OnSubscribe<T> onSubscribe;

    public interface OnSubscribe<T> {
        void subscribe(Observer<T> observer);
    }

    private Observable(OnSubscribe<T> onSubscribe) {
        this.onSubscribe = onSubscribe;
    }

    public static <T> Observable<T> create(OnSubscribe<T> onSubscribe) {
        return new Observable<>(onSubscribe);
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(observer -> {
            for (T item : items) {
                observer.onNext(item);
            }
            observer.onComplete();
        });
    }

    public Disposable subscribe(Observer<T> observer) {
        AtomicBoolean disposed = new AtomicBoolean(false);

        Observer<T> wrappedObserver = new Observer<T>() {
            @Override
            public void onNext(T item) {
                if (!disposed.get()) {
                    observer.onNext(item);
                }
            }
            @Override
            public void onError(Throwable t) {
                if (!disposed.get()) {
                    observer.onError(t);
                }
            }
            @Override
            public void onComplete() {
                if (!disposed.get()) {
                    observer.onComplete();
                }
            }
        };

        try {
            onSubscribe.subscribe(wrappedObserver);
        } catch (Throwable t) {
            observer.onError(t);
        }

        return () -> disposed.set(true);
    }

    public Disposable subscribe(Consumer<T> onNext) {
        return subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) { onNext.accept(item); }
            @Override
            public void onError(Throwable t) { t.printStackTrace(); }
            @Override
            public void onComplete() { }
        });
    }

    // Добавленный метод для трёх параметров
    public Disposable subscribe(Consumer<T> onNext, Consumer<Throwable> onError, Runnable onComplete) {
        return subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) { onNext.accept(item); }
            @Override
            public void onError(Throwable t) { onError.accept(t); }
            @Override
            public void onComplete() { onComplete.run(); }
        });
    }

    public <R> Observable<R> map(Function<T, R> mapper) {
        return create(observer -> {
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        observer.onNext(mapper.apply(item));
                    } catch (Throwable t) {
                        observer.onError(t);
                    }
                }
                @Override
                public void onError(Throwable t) { observer.onError(t); }
                @Override
                public void onComplete() { observer.onComplete(); }
            });
        });
    }

    public Observable<T> filter(Predicate<T> predicate) {
        return create(observer -> {
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        if (predicate.test(item)) {
                            observer.onNext(item);
                        }
                    } catch (Throwable t) {
                        observer.onError(t);
                    }
                }
                @Override
                public void onError(Throwable t) { observer.onError(t); }
                @Override
                public void onComplete() { observer.onComplete(); }
            });
        });
    }

    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return create(observer -> {
            subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    try {
                        mapper.apply(item).subscribe(new Observer<R>() {
                            @Override
                            public void onNext(R innerItem) { observer.onNext(innerItem); }
                            @Override
                            public void onError(Throwable t) { observer.onError(t); }
                            @Override
                            public void onComplete() { }
                        });
                    } catch (Throwable t) {
                        observer.onError(t);
                    }
                }
                @Override
                public void onError(Throwable t) { observer.onError(t); }
                @Override
                public void onComplete() { observer.onComplete(); }
            });
        });
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(observer -> {
            scheduler.execute(() -> onSubscribe.subscribe(observer));
        });
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return create(observer -> {
            onSubscribe.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) { scheduler.execute(() -> observer.onNext(item)); }
                @Override
                public void onError(Throwable t) { scheduler.execute(() -> observer.onError(t)); }
                @Override
                public void onComplete() { scheduler.execute(() -> observer.onComplete()); }
            });
        });
    }
}