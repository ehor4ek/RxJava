package rx;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ObservableTest {

    // ── Helper ─────────────────────────────────────────────────────────────

    static class TestObserver<T> implements Observer<T> {
        final List<T> items = new ArrayList<>();
        Throwable error     = null;
        boolean completed   = false;

        @Override public void onNext(T item)       { items.add(item); }
        @Override public void onError(Throwable t) { error = t; }
        @Override public void onComplete()         { completed = true; }
    }

    // ── 1. create ──────────────────────────────────────────────────────────

    @Test
    void create_emitsItemsAndCompletes() {
        TestObserver<Integer> obs = new TestObserver<>();

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        });
        source.subscribe(obs);

        assertEquals(List.of(1, 2, 3), obs.items);
        assertTrue(obs.completed);
        assertNull(obs.error);
    }

    @Test
    void create_emptyStream_onlyCallsOnComplete() {
        TestObserver<String> obs = new TestObserver<>();

        Observable<String> source = Observable.<String>create(Emitter::onComplete);
        source.subscribe(obs);

        assertTrue(obs.items.isEmpty());
        assertTrue(obs.completed);
    }

    @Test
    void create_nullSourceThrows() {
        assertThrows(NullPointerException.class, () -> Observable.create(null));
    }

    // ── 2. map ─────────────────────────────────────────────────────────────

    @Test
    void map_transformsEveryItem() {
        TestObserver<String> obs = new TestObserver<>();

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onComplete();
        });
        source.map(x -> "n" + x).subscribe(obs);

        assertEquals(List.of("n1", "n2"), obs.items);
        assertTrue(obs.completed);
    }

    @Test
    void map_exceptionInMapper_forwardsToOnError() {
        TestObserver<Integer> obs = new TestObserver<>();

        Observable<Integer> source = Observable.<Integer>create(emitter -> emitter.onNext(0));
        source.map(x -> 10 / x).subscribe(obs);

        assertNotNull(obs.error);
        assertInstanceOf(ArithmeticException.class, obs.error);
    }

    @Test
    void map_nullMapperThrows() {
        Observable<Integer> source = Observable.<Integer>create(e -> {});
        assertThrows(NullPointerException.class, () -> source.map(null));
    }

    // ── 3. filter ──────────────────────────────────────────────────────────

    @Test
    void filter_keepsMatchingItems() {
        TestObserver<Integer> obs = new TestObserver<>();

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            for (int i = 1; i <= 6; i++) emitter.onNext(i);
            emitter.onComplete();
        });
        source.filter(x -> x % 2 == 0).subscribe(obs);

        assertEquals(List.of(2, 4, 6), obs.items);
        assertTrue(obs.completed);
    }

    @Test
    void filter_noneMatch_emitsOnlyOnComplete() {
        TestObserver<Integer> obs = new TestObserver<>();

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(3);
            emitter.onComplete();
        });
        source.filter(x -> x > 100).subscribe(obs);

        assertTrue(obs.items.isEmpty());
        assertTrue(obs.completed);
    }

    @Test
    void filter_exceptionInPredicate_forwardsToOnError() {
        TestObserver<String> obs = new TestObserver<>();

        Observable<String> source = Observable.<String>create(emitter -> emitter.onNext(null));
        source.filter(s -> s.isEmpty()).subscribe(obs);

        assertNotNull(obs.error);
        assertInstanceOf(NullPointerException.class, obs.error);
    }

    // ── 4. flatMap ─────────────────────────────────────────────────────────

    @Test
    void flatMap_expandsEachItem() {
        TestObserver<Integer> obs = new TestObserver<>();

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onComplete();
        });
        source.flatMap(n -> Observable.<Integer>create(inner -> {
            inner.onNext(n);
            inner.onNext(n * 10);
            inner.onComplete();
        })).subscribe(obs);

        assertEquals(List.of(1, 10, 2, 20), obs.items);
        assertTrue(obs.completed);
    }

    @Test
    void flatMap_errorInInner_propagates() {
        TestObserver<Integer> obs = new TestObserver<>();

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onComplete();
        });
        source.flatMap(n -> Observable.<Integer>create(inner ->
                inner.onError(new RuntimeException("inner error"))
        )).subscribe(obs);

        assertNotNull(obs.error);
        assertEquals("inner error", obs.error.getMessage());
    }

    // ── 5. Error handling ──────────────────────────────────────────────────

    @Test
    void onError_calledWhenSourceThrows() {
        TestObserver<Integer> obs = new TestObserver<>();

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            throw new IllegalStateException("boom");
        });
        source.subscribe(obs);

        assertNotNull(obs.error);
        assertInstanceOf(IllegalStateException.class, obs.error);
        assertFalse(obs.completed);
    }

    @Test
    void onError_noFurtherEventsAfterError() {
        TestObserver<Integer> obs = new TestObserver<>();

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onError(new RuntimeException("err"));
            emitter.onNext(2);
            emitter.onComplete();
        });
        source.subscribe(obs);

        assertEquals(List.of(1), obs.items);
        assertNotNull(obs.error);
        assertFalse(obs.completed);
    }

    // ── 6. Disposable ──────────────────────────────────────────────────────

    @Test
    void dispose_stopsDelivery() {
        List<Integer> received = new ArrayList<>();
        SimpleDisposable cancel = new SimpleDisposable();

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            for (int i = 1; i <= 10; i++) {
                if (emitter.isDisposed()) break;
                emitter.onNext(i);
            }
            emitter.onComplete();
        });

        source.subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                if (cancel.isDisposed()) return;
                received.add(item);
                if (item == 3) cancel.dispose();
            }
            @Override public void onError(Throwable t) {}
            @Override public void onComplete() {}
        });

        assertEquals(List.of(1, 2, 3), received);
        assertTrue(cancel.isDisposed());
    }

    @Test
    void dispose_idempotent() {
        TestObserver<String> obs = new TestObserver<>();
        Observable<String> source = Observable.<String>create(Emitter::onComplete);
        Disposable d = source.subscribe(obs);
        d.dispose();
        assertDoesNotThrow(d::dispose);
        assertTrue(d.isDisposed());
    }

    static class SimpleDisposable implements Disposable {
        private volatile boolean disposed = false;
        @Override public void dispose()       { disposed = true; }
        @Override public boolean isDisposed() { return disposed; }
    }

    // ── 7. Schedulers ──────────────────────────────────────────────────────

    @Test
    @Timeout(5)
    void ioScheduler_runsOnDifferentThread() throws InterruptedException {
        AtomicReference<String> threadName = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Scheduler.io().execute(() -> {
            threadName.set(Thread.currentThread().getName());
            latch.countDown();
        });

        latch.await();
        assertNotEquals(Thread.currentThread().getName(), threadName.get());
        assertTrue(threadName.get().startsWith("rx-io-"));
    }

    @Test
    @Timeout(5)
    void computationScheduler_runsOnDifferentThread() throws InterruptedException {
        AtomicReference<String> threadName = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Scheduler.computation().execute(() -> {
            threadName.set(Thread.currentThread().getName());
            latch.countDown();
        });

        latch.await();
        assertTrue(threadName.get().startsWith("rx-computation-"));
    }

    @Test
    @Timeout(5)
    void singleThreadScheduler_alwaysSameThread() throws InterruptedException {
        Scheduler single = Scheduler.single();
        List<String> names = new CopyOnWriteArrayList<>();
        int tasks = 10;
        CountDownLatch latch = new CountDownLatch(tasks);

        for (int i = 0; i < tasks; i++) {
            single.execute(() -> {
                names.add(Thread.currentThread().getName());
                latch.countDown();
            });
        }

        latch.await();
        assertEquals(1, names.stream().distinct().count(),
                "SingleThreadScheduler must always use the same thread");
    }

    // ── 8. subscribeOn / observeOn ─────────────────────────────────────────

    @Test
    @Timeout(5)
    void subscribeOn_sourceRunsOnSpecifiedScheduler() throws InterruptedException {
        AtomicReference<String> sourceThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            sourceThread.set(Thread.currentThread().getName());
            emitter.onNext(1);
            emitter.onComplete();
        });

        source.subscribeOn(Scheduler.io()).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) {}
            @Override public void onError(Throwable t) { latch.countDown(); }
            @Override public void onComplete()          { latch.countDown(); }
        });

        latch.await();
        assertTrue(sourceThread.get().startsWith("rx-io-"),
                "Source must run on io scheduler, was: " + sourceThread.get());
    }

    @Test
    @Timeout(5)
    void observeOn_observerReceivesOnSpecifiedScheduler() throws InterruptedException {
        List<String> observerThreads = new CopyOnWriteArrayList<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onComplete();
        });

        source.observeOn(Scheduler.computation()).subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) {
                observerThreads.add(Thread.currentThread().getName());
            }
            @Override public void onError(Throwable t) { latch.countDown(); }
            @Override public void onComplete()          { latch.countDown(); }
        });

        latch.await();
        assertTrue(observerThreads.stream().allMatch(n -> n.startsWith("rx-computation-")),
                "All onNext calls must be on computation threads");
    }

    @Test
    @Timeout(5)
    void subscribeOn_and_observeOn_useDifferentThreads() throws InterruptedException {
        AtomicReference<String> sourceThread   = new AtomicReference<>();
        AtomicReference<String> observerThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            sourceThread.set(Thread.currentThread().getName());
            emitter.onNext(42);
            emitter.onComplete();
        });

        source
                .subscribeOn(Scheduler.io())
                .observeOn(Scheduler.single())
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) {
                        observerThread.set(Thread.currentThread().getName());
                    }
                    @Override public void onError(Throwable t) { latch.countDown(); }
                    @Override public void onComplete()          { latch.countDown(); }
                });

        latch.await();
        assertTrue(sourceThread.get().startsWith("rx-io-"));
        assertEquals("rx-single", observerThread.get());
        assertNotEquals(sourceThread.get(), observerThread.get());
    }
}