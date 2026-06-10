# Отчёт по реализации RxJava Lite

## 1. Архитектура системы

Реализована упрощённая версия RxJava, основанная на паттерне «Наблюдатель» (Observer pattern).

### Основные компоненты:

| Компонент | Описание |
|-----------|----------|
| `Observable<T>` | Издатель данных, источник событий |
| `Observer<T>` | Подписчик, получает события (onNext, onError, onComplete) |
| `Disposable` | Управление подпиской (отмена) |
| `Scheduler` | Управление потоками выполнения |

### Принцип работы:

1. Создаётся `Observable` через `create()` или `just()`
2. К нему применяются операторы (`map`, `filter`, `flatMap`)
3. Вызывается `subscribe()` для подписки
4. Данные начинают поступать в `Observer`

## 2. Реализованные операторы

| Оператор | Назначение | Пример |
|----------|------------|--------|
| `map` | Преобразование каждого элемента | `map(x -> x * 2)` |
| `filter` | Фильтрация элементов | `filter(x -> x > 5)` |
| `flatMap` | Преобразование в новый Observable | `flatMap(x -> Observable.just(x, x*10))` |

## 3. Schedulers (управление потоками)

### Типы Scheduler'ов:

| Scheduler | Пул потоков | Применение |
|-----------|-------------|------------|
| `IoScheduler` | CachedThreadPool | I/O операции, сетевые запросы |
| `ComputationScheduler` | FixedThreadPool (CPU cores) | CPU-интенсивные задачи |
| `SingleThreadScheduler` | SingleThreadExecutor | Последовательная обработка |

### Методы:

- `subscribeOn(scheduler)` - задаёт поток для выполнения подписки
- `observeOn(scheduler)` - задаёт поток для обработки событий

## 4. Обработка ошибок

Ошибки передаются в метод `onError()` Observer'а:
observable.subscribe(
    item -> System.out.println(item),
    error -> System.err.println(error.getMessage()),
    () -> System.out.println("Complete")
);

## 5. Управление подпиской (Disposable)
Disposable disposable = observable.subscribe(item -> {...});
disposable.dispose(); // Отмена подписки

## 6. Пример использования
Observable.just(1, 2, 3, 4, 5)

.subscribeOn(new IoScheduler())

.filter(x -> x % 2 == 0)

.map(x -> x * 10)

.observeOn(new SingleThreadScheduler())

.subscribe(
result -> System.out.println(result),
error -> System.err.println(error),
() -> System.out.println("Done")
);

## 7. Тестирование
### Результаты тестов:
Всего тестов: 13

Пройдено: 13

Успешность: 100%

### Покрытые сценарии:
Создание Observable

Операторы map, filter, flatMap

subscribeOn / observeOn

Обработка ошибок

Disposable (отмена подписки)

Цепочки операторов

## 8. Заключение

Разработана полноценная библиотека для реактивного программирования, реализующая основные концепции RxJava. Все требования задания выполнены.
