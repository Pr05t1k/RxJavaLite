import rx.Observable;
import rx.schedulers.ComputationScheduler;
import rx.schedulers.IoScheduler;
import rx.schedulers.SingleThreadScheduler;

public class RxJavaDemo {
    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== RxJava Lite Demo ===\n");

        // Пример 1: Базовый поток
        System.out.println("1. Базовый Observable:");
        Observable.just("Hello", "RxJava", "World")
                .subscribe(word -> System.out.println("  " + word));

        Thread.sleep(100);
        System.out.println();

        // Пример 2: Операторы map и filter
        System.out.println("2. Операторы map и filter:");
        Observable.just(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)
                .filter(n -> n % 2 == 0)
                .map(n -> n * 10)
                .subscribe(n -> System.out.println("  " + n));

        Thread.sleep(100);
        System.out.println();

        // Пример 3: flatMap
        System.out.println("3. Оператор flatMap:");
        Observable.just(1, 2, 3)
                .flatMap(n -> Observable.just(n, n * 2, n * 3))
                .subscribe(n -> System.out.println("  " + n));

        Thread.sleep(100);
        System.out.println();

        // Пример 4: Асинхронное выполнение с Schedulers
        System.out.println("4. Асинхронное выполнение:");
        Observable.just("Task 1", "Task 2", "Task 3")
                .subscribeOn(new IoScheduler())
                .map(task -> {
                    System.out.println("  Обработка " + task + " в потоке: " +
                            Thread.currentThread().getName());
                    return task + " completed";
                })
                .observeOn(new SingleThreadScheduler())
                .subscribe(result -> System.out.println("  Результат: " + result));

        Thread.sleep(500);
        System.out.println();

        // Пример 5: Обработка ошибок
        System.out.println("5. Обработка ошибок:");
        Observable.<String>create(observer -> {
                    observer.onNext("Start");
                    observer.onNext("Processing");
                    throw new RuntimeException("Something went wrong!");
                })
                .map(String::toUpperCase)
                .subscribe(
                        item -> System.out.println("  Получено: " + item),
                        error -> System.err.println("  Ошибка: " + error.getMessage()),
                        () -> System.out.println("  Завершено")
                );

        Thread.sleep(100);
        System.out.println();

        // Пример 6: Сложная цепочка операторов
        System.out.println("6. Сложная цепочка операторов:");
        Observable.just("apple", "banana", "cherry", "date")
                .filter(fruit -> fruit.length() > 4)
                .map(String::toUpperCase)
                .flatMap(fruit -> Observable.just(fruit, fruit + "!"))
                .subscribe(fruit -> System.out.println("  " + fruit));

        Thread.sleep(100);
        System.out.println("\n=== Demo завершена ===");
    }
}