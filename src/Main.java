
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import rx.core.Observable;
import rx.disposable.Disposable;
import rx.schedulers.Schedulers;

public class Main {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== RxJava Library Demo ===\n");

        demo1_basicStream();
        demo2_mapOperator();
        demo3_filterOperator();
        demo4_mapAndFilter();
        demo5_flatMap();
        demo6_errorHandling();
        demo7_disposable();
        demo8_subscribeOn();
        demo9_observeOn();
        demo10_subscribeOnAndObserveOn();

        System.out.println("\n=== Demo Completed ===");
    }

    static void demo1_basicStream() {
        System.out.println("1. Basic Stream:");

        Observable.just(1, 2, 3, 4, 5)
                .subscribe(
                        item -> System.out.println("   Received: " + item),
                        error -> System.err.println("   Error: " + error.getMessage()),
                        () -> System.out.println("   Stream completed")
                );

        System.out.println();
    }

    static void demo2_mapOperator() {
        System.out.println("2. Map Operator (multiply by 2):");

        Observable.just(1, 2, 3, 4, 5)
                .map(x -> x * 2)
                .subscribe(
                        item -> System.out.println("   Result: " + item),
                        error -> System.err.println("   Error: " + error.getMessage()),
                        () -> System.out.println("   Stream completed")
                );

        System.out.println();
    }

    static void demo3_filterOperator() {
        System.out.println("3. Filter Operator (even numbers only):");

        Observable.just(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
                .filter(x -> x % 2 == 0)
                .subscribe(
                        item -> System.out.println("   Even number: " + item),
                        error -> System.err.println("   Error: " + error.getMessage()),
                        () -> System.out.println("   Stream completed")
                );

        System.out.println();
    }

    static void demo4_mapAndFilter() {
        System.out.println("4. Filter + Map Combination:");

        Observable.just(1, 2, 3, 4, 5, 6)
                .filter(x -> x > 3)
                .map(x -> x * 10)
                .subscribe(
                        item -> System.out.println("   Result: " + item),
                        error -> System.err.println("   Error: " + error.getMessage()),
                        () -> System.out.println("   Stream completed")
                );

        System.out.println();
    }

    static void demo5_flatMap() {
        System.out.println("5. FlatMap Operator (flatten nested streams):");

        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.just(x, x * 10, x * 100))
                .subscribe(
                        item -> System.out.println("   Item: " + item),
                        error -> System.err.println("   Error: " + error.getMessage()),
                        () -> System.out.println("   Stream completed")
                );

        System.out.println();
    }

    static void demo6_errorHandling() {
        System.out.println("6. Error Handling:");

        Observable.<Integer>create(emitter -> {
            emitter.onNext(10);
            emitter.onNext(20);
            throw new RuntimeException("Error occurred in data source!");
        }).subscribe(
                item -> System.out.println("   Received: " + item),
                error -> System.err.println("   Error caught: " + error.getMessage()),
                () -> System.out.println("   Stream completed")
        );

        System.out.println();
    }

    static void demo7_disposable() {
        System.out.println("7. Disposable (cancel subscription):");

        Disposable disposable = Observable.just(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
                .subscribe(
                        item -> {
                            System.out.println("   Received: " + item);
                            if (item == 5) {
                                System.out.println("   !!! Canceling subscription after receiving 5 !!!");
                            }
                        },
                        error -> System.err.println("   Error: " + error.getMessage()),
                        () -> System.out.println("   Stream completed")
                );

        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            e.printStackTrace();
        }
        disposable.dispose();
        System.out.println("   Subscription status (disposed): " + disposable.isDisposed());
        System.out.println();
    }

    static void demo8_subscribeOn() throws InterruptedException {
        System.out.println("8. SubscribeOn (async execution - subscription on separate thread):");

        CountDownLatch latch = new CountDownLatch(1);

        Observable.just(1, 2, 3, 4, 5)
                .map(x -> {
                    System.out.println("   Processing " + x + " in thread: " + Thread.currentThread().getName());
                    return x * 2;
                })
                .subscribeOn(Schedulers.io())
                .subscribe(
                        item -> System.out.println("   Result received: " + item),
                        error -> System.err.println("   Error: " + error.getMessage()),
                        () -> {
                            System.out.println("   All items processed");
                            latch.countDown();
                        }
                );

        latch.await(2, TimeUnit.SECONDS);
        System.out.println();
    }

    static void demo9_observeOn() throws InterruptedException {
        System.out.println("9. ObserveOn (observation on different thread):");

        CountDownLatch latch = new CountDownLatch(5);

        Observable.just(1, 2, 3, 4, 5)
                .map(x -> {
                    System.out.println("   Transformation in thread: " + Thread.currentThread().getName() + " - value: " + x);
                    return x * 2;
                })
                .observeOn(Schedulers.computation())
                .subscribe(
                        item -> {
                            System.out.println("   Result received in thread: " + Thread.currentThread().getName() + " - value: " + item);
                            latch.countDown();
                        },
                        error -> System.err.println("   Error: " + error.getMessage()),
                        () -> {
                            System.out.println("   Processing completed");
                        }
                );

        latch.await(2, TimeUnit.SECONDS);
        System.out.println();
    }

    static void demo10_subscribeOnAndObserveOn() throws InterruptedException {
        System.out.println("10. SubscribeOn + ObserveOn (different threads for subscription and observation):");

        CountDownLatch latch = new CountDownLatch(1);

        Observable.<Integer>create(emitter -> {
            System.out.println("   Source execution in thread: " + Thread.currentThread().getName());
            emitter.onNext(42);
            emitter.onComplete();
        })
                .subscribeOn(Schedulers.io())
                .observeOn(Schedulers.single())
                .subscribe(
                        item -> {
                            System.out.println("   Subscriber receives data in thread: " + Thread.currentThread().getName());
                            System.out.println("   Received value: " + item);
                            latch.countDown();
                        },
                        error -> {
                            System.err.println("   Error: " + error.getMessage());
                            latch.countDown();
                        },
                        () -> {
                            System.out.println("   Data stream completed");
                        }
                );

        latch.await(2, TimeUnit.SECONDS);
        System.out.println();
    }
}
