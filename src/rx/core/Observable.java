package rx.core;

import rx.disposable.Disposable;
import rx.disposable.SimpleDisposable;
import rx.schedulers.Scheduler;

import java.util.function.Function;
import java.util.function.Predicate;

public class Observable<T> {

    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source);
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(emitter -> {
            for (T item : items) {
                // Проверяем, не отменена ли подписка
                if (emitter instanceof EmitterImpl && ((EmitterImpl<?>) emitter).isDisposed()) {
                    break;
                }
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    public Disposable subscribe(Observer<T> observer) {
        SimpleDisposable disposable = new SimpleDisposable();

        Emitter<T> emitter = new EmitterImpl<>(disposable, observer);

        try {
            source.subscribe(emitter);
        } catch (Exception e) {
            emitter.onError(e);
        }

        return disposable;
    }

    private static class EmitterImpl<T> implements Emitter<T> {

        private final SimpleDisposable disposable;
        private final Observer<T> observer;

        EmitterImpl(SimpleDisposable disposable, Observer<T> observer) {
            this.disposable = disposable;
            this.observer = observer;
        }

        @Override
        public void onNext(T item) {
            if (!disposable.isDisposed()) {
                observer.onNext(item);
            }
        }

        @Override
        public void onError(Throwable t) {
            if (!disposable.isDisposed()) {
                observer.onError(t);
            }
        }

        @Override
        public void onComplete() {
            if (!disposable.isDisposed()) {
                observer.onComplete();
            }
        }

        @Override
        public boolean isDisposed() {
            return disposable.isDisposed();
        }
    }

    public Disposable subscribe(java.util.function.Consumer<T> onNext,
            java.util.function.Consumer<Throwable> onError,
            Runnable onComplete) {
        return subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                onNext.accept(item);
            }

            @Override
            public void onError(Throwable t) {
                onError.accept(t);
            }

            @Override
            public void onComplete() {
                onComplete.run();
            }
        });
    }

    public Disposable subscribe(java.util.function.Consumer<T> onNext) {
        return subscribe(onNext, Throwable::printStackTrace, () -> {
        });
    }

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        return create(emitter
                -> subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            emitter.onNext(mapper.apply(item));
                        } catch (Exception e) {
                            emitter.onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        emitter.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                })
        );
    }

    public Observable<T> filter(Predicate<? super T> predicate) {
        return create(emitter
                -> subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            if (predicate.test(item)) {
                                emitter.onNext(item);
                            }
                        } catch (Exception e) {
                            emitter.onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        emitter.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                })
        );
    }

    public <R> Observable<R> flatMap(Function<? super T, ? extends Observable<R>> mapper) {
        return create(emitter
                -> subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            Observable<R> inner = mapper.apply(item);
                            inner.subscribe(new Observer<R>() {
                                @Override
                                public void onNext(R r) {
                                    emitter.onNext(r);
                                }

                                @Override
                                public void onError(Throwable t) {
                                    emitter.onError(t);
                                }

                                @Override
                                public void onComplete() {
                                }
                            });
                        } catch (Exception e) {
                            emitter.onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable t) {
                        emitter.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                })
        );
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return create(emitter
                -> scheduler.execute(() -> {
                    try {
                        source.subscribe(emitter);
                    } catch (Exception e) {
                        emitter.onError(e);
                    }
                })
        );
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return create(emitter
                -> subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        scheduler.execute(() -> emitter.onNext(item));
                    }

                    @Override
                    public void onError(Throwable t) {
                        scheduler.execute(() -> emitter.onError(t));
                    }

                    @Override
                    public void onComplete() {
                        scheduler.execute(emitter::onComplete);
                    }
                })
        );
    }
}
