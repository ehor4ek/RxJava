# Реализация собственной версии библиотеки RxJava

## Структура проекта

```
src/
├── main/java/rx/
│   ├── Observer.java
│   ├── Emitter.java
│   ├── Disposable.java
│   ├── Observable.java
│   ├── Scheduler.java
│   └── Main.java
└── test/java/rx/
    └── ObservableTest.java
```

## Запуск

Открыть папку `rxjava` в IntelliJ IDEA через File — Open — выбрать `pom.xml` — Open as Project.
Зависимости подтянутся автоматически.

Запуск демо: `rx/Main.java` — зелёная кнопка Run.
Запуск тестов: правой кнопкой по `ObservableTest` — Run, или через терминал:

```
mvn test
```

---

## Архитектура

Библиотека построена на паттерне Observer. Три основных компонента:

- `Observable<T>` — источник событий, ничего не делает до вызова `subscribe`.
- `Observer<T>` — потребитель, получает `onNext`, `onError`, `onComplete`.
- `Emitter<T>` — передаётся в лямбду `create`, через него источник отправляет события.

Каждый вызов `subscribe` запускает источник заново (холодный поток).

Внутри `subscribe` создаётся `DisposableEmitter` — обёртка над `Observer`, которая следит
за флагом `disposed` и не пропускает события после отмены или терминального сигнала.

Операторы `map`, `filter`, `flatMap` возвращают новый `Observable`, который при подписке
сам подписывается на предыдущий и преобразует события. Исключения в маппере или предикате
перехватываются и уходят в `onError`.

---

## Schedulers

| Scheduler | Пул | Когда использовать |
|---|---|---|
| `Scheduler.io()` | CachedThreadPool | Сеть, файлы, БД |
| `Scheduler.computation()` | FixedThreadPool (N = CPU) | Тяжёлые вычисления |
| `Scheduler.single()` | 1 поток | Упорядоченные операции |

`subscribeOn` переносит выполнение источника в указанный поток.
`observeOn` переносит вызовы `onNext`/`onError`/`onComplete` в указанный поток.
Обычно используются вместе: источник на `io()`, обработка результата на `single()`.

---

## Тесты

18 тестов в `ObservableTest.java`, покрывают:

- `create` — базовые гарантии, null-проверки
- `map`, `filter`, `flatMap` — корректность и поведение при исключениях
- обработка ошибок — `onError` вызывается ровно один раз, после него событий нет
- `Disposable` — остановка доставки, идемпотентность `dispose()`
- Schedulers — проверка имён потоков
- `subscribeOn` / `observeOn` — источник и наблюдатель на разных потоках

Асинхронные тесты используют `CountDownLatch` и `@Timeout(5)`.
