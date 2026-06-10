import org.junit.jupiter.api.Test;
import rx.Observable;
import rx.Disposable;
import rx.Observer;
import rx.schedulers.ComputationScheduler;
import rx.schedulers.IoScheduler;
import rx.schedulers.SingleThreadScheduler;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

public class RxJavaOperatorsTest {

    @Test
    void testMapOperator() {
        List<String> result = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5)
                .map(x -> "Number: " + x)
                .subscribe(result::add);

        assertEquals(Arrays.asList(
                "Number: 1", "Number: 2", "Number: 3", "Number: 4", "Number: 5"
        ), result);
    }

    @Test
    void testFilterOperator() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
                .filter(x -> x % 2 == 0)
                .filter(x -> x > 5)
                .subscribe(result::add);

        assertEquals(Arrays.asList(6, 8, 10), result);
    }

    @Test
    void testMapAndFilterCombined() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5)
                .filter(x -> x % 2 == 1)
                .map(x -> x * 10)
                .subscribe(result::add);

        assertEquals(Arrays.asList(10, 30, 50), result);
    }

    @Test
    void testFlatMap() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.just(x, x * 10, x * 100))
                .subscribe(result::add);

        assertEquals(Arrays.asList(1, 10, 100, 2, 20, 200, 3, 30, 300), result);
    }

    @Test
    void testSubscribeOn() throws InterruptedException {
        String mainThreadName = Thread.currentThread().getName();
        AtomicInteger threadNameCheck = new AtomicInteger(0);
        CountDownLatch latch = new CountDownLatch(1);

        Observable.just(1)
                .subscribeOn(new IoScheduler())
                .subscribe(x -> {
                    if (!Thread.currentThread().getName().equals(mainThreadName)) {
                        threadNameCheck.set(1);
                    }
                    latch.countDown();
                });

        latch.await(2, TimeUnit.SECONDS);
        assertEquals(1, threadNameCheck.get());
    }

    @Test
    void testObserveOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(3);
        List<String> threadNames = new ArrayList<>();

        Observable.just(1, 2, 3)
                .observeOn(new SingleThreadScheduler())
                .subscribe(x -> {
                    synchronized (threadNames) {
                        threadNames.add(Thread.currentThread().getName());
                    }
                    latch.countDown();
                });

        latch.await(2, TimeUnit.SECONDS);
        assertEquals(3, threadNames.size());

        String first = threadNames.get(0);
        for (String name : threadNames) {
            assertEquals(first, name);
        }
    }

    @Test
    void testSubscribeOnAndObserveOn() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Observable.just(1)
                .subscribeOn(new IoScheduler())
                .map(x -> x * 2)
                .observeOn(new ComputationScheduler())
                .subscribe(x -> {
                    threadName.set(Thread.currentThread().getName());
                    latch.countDown();
                });

        latch.await(2, TimeUnit.SECONDS);
        assertNotNull(threadName.get());
    }

    @Test
    void testErrorPropagation() {
        List<Integer> result = new ArrayList<>();
        AtomicReference<Throwable> errorRef = new AtomicReference<>();

        Observable.<Integer>create(observer -> {
                    observer.onNext(1);
                    observer.onNext(2);
                    throw new RuntimeException("Test error");
                })
                .map(x -> x * 10)
                .filter(x -> x > 0)
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) { result.add(item); }
                    @Override
                    public void onError(Throwable t) { errorRef.set(t); }
                    @Override
                    public void onComplete() { }
                });

        assertEquals(Arrays.asList(10, 20), result);
        assertNotNull(errorRef.get());
        assertEquals("Test error", errorRef.get().getMessage());
    }

    @Test
    void testDisposable() throws InterruptedException {
        List<Integer> result = new ArrayList<>();

        Disposable disposable = Observable.<Integer>create(observer -> {
                    try {
                        for (int i = 1; i <= 100; i++) {
                            observer.onNext(i);
                            Thread.sleep(5);
                        }
                        observer.onComplete();
                    } catch (InterruptedException e) {
                        observer.onError(e);
                    }
                })
                .subscribe(x -> {
                    synchronized (result) {
                        result.add(x);
                    }
                    if (x >= 5) {
                        throw new RuntimeException("Stop");
                    }
                });

        Thread.sleep(100);
        disposable.dispose();

        synchronized (result) {
            System.out.println("Received " + result.size() + " elements: " + result);
            assertTrue(result.size() <= 10, "Expected <= 10 elements, but got " + result.size());
        }
    }

    @Test
    void testChainOfOperators() {
        List<String> result = new ArrayList<>();

        Observable.just("Apple", "Banana", "Cherry", "Date", "Elderberry")
                .filter(fruit -> fruit.length() > 5)
                .map(String::toUpperCase)
                .flatMap(fruit -> Observable.just(fruit, fruit + "!"))
                .subscribe(result::add);

        assertEquals(Arrays.asList(
                "BANANA", "BANANA!",
                "CHERRY", "CHERRY!",
                "ELDERBERRY", "ELDERBERRY!"
        ), result);
    }
}