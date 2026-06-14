package rx;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Demonstration of the custom RxJava library.
 * Covers: create, map, filter, flatMap, subscribeOn, observeOn, Disposable, error handling.
 */
public class Main {

    public static void main(String[] args) throws InterruptedException {
        demo1_basicStream();
        demo2_mapAndFilter();
        demo3_flatMap();
        demo4_errorHandling();
        demo5_schedulers();
        demo6_disposable();
    }

    // ── 1. Basic stream ────────────────────────────────────────────────────

    static void demo1_basicStream() {
        banner("1. Basic stream");

        Observable<String> obs = Observable.<String>create(emitter -> {
            emitter.onNext("hello");
            emitter.onNext("world");
            emitter.onComplete();
        });

        obs.subscribe(new Observer<String>() {
            @Override public void onNext(String item)  { System.out.println("  onNext: " + item); }
            @Override public void onError(Throwable t) { System.out.println("  onError: " + t.getMessage()); }
            @Override public void onComplete()          { System.out.println("  onComplete"); }
        });
    }

    // ── 2. map + filter ────────────────────────────────────────────────────

    static void demo2_mapAndFilter() {
        banner("2. map + filter");

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            for (int i = 1; i <= 6; i++) emitter.onNext(i);
            emitter.onComplete();
        });

        source
                .filter(x -> x % 2 == 0)
                .map(x -> "value=" + (x * 10))
                .subscribe(new Observer<String>() {
                    @Override public void onNext(String item)  { System.out.println("  onNext: " + item); }
                    @Override public void onError(Throwable t) { System.out.println("  onError: " + t.getMessage()); }
                    @Override public void onComplete()          { System.out.println("  onComplete"); }
                });
    }

    // ── 3. flatMap ─────────────────────────────────────────────────────────

    static void demo3_flatMap() {
        banner("3. flatMap");

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        });

        source
                .flatMap(n -> Observable.<Integer>create(inner -> {
                    inner.onNext(n);
                    inner.onNext(n * n);
                    inner.onComplete();
                }))
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) { System.out.println("  onNext: " + item); }
                    @Override public void onError(Throwable t) { System.out.println("  onError: " + t.getMessage()); }
                    @Override public void onComplete()          { System.out.println("  onComplete"); }
                });
    }

    // ── 4. Error handling ──────────────────────────────────────────────────

    static void demo4_errorHandling() {
        banner("4. Error handling");

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            emitter.onNext(10);
            emitter.onNext(0);
            emitter.onNext(5);
        });

        source
                .map(x -> 100 / x)
                .subscribe(new Observer<Integer>() {
                    @Override public void onNext(Integer item) { System.out.println("  onNext: " + item); }
                    @Override public void onError(Throwable t) { System.out.println("  onError caught: " + t); }
                    @Override public void onComplete()          { System.out.println("  onComplete"); }
                });
    }

    // ── 5. subscribeOn + observeOn ─────────────────────────────────────────

    static void demo5_schedulers() throws InterruptedException {
        banner("5. subscribeOn(io) + observeOn(computation)");

        CountDownLatch latch = new CountDownLatch(1);

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            System.out.println("  source runs on: " + Thread.currentThread().getName());
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        });

        Observable<Integer> result = source
                .subscribeOn(Scheduler.io())
                .observeOn(Scheduler.computation())
                .map(x -> x * 100);

        result.subscribe(new Observer<Integer>() {
            @Override public void onNext(Integer item) {
                System.out.println("  onNext " + item + " on: " + Thread.currentThread().getName());
            }
            @Override public void onError(Throwable t) {
                System.out.println("  onError: " + t.getMessage());
                latch.countDown();
            }
            @Override public void onComplete() {
                System.out.println("  onComplete on: " + Thread.currentThread().getName());
                latch.countDown();
            }
        });

        latch.await(5, TimeUnit.SECONDS);
    }

    // ── 6. Disposable ──────────────────────────────────────────────────────

    static void demo6_disposable() {
        banner("6. Disposable — cancel after 2 items");

        // SimpleDisposable allows the observer to cancel itself even when the
        // source is synchronous — i.e. before subscribe() has returned a value.
        SimpleDisposable cancel = new SimpleDisposable();

        Observable<Integer> source = Observable.<Integer>create(emitter -> {
            for (int i = 1; i <= 10; i++) {
                if (emitter.isDisposed()) break;
                emitter.onNext(i);
            }
            emitter.onComplete();
        });

        source.subscribe(new Observer<Integer>() {
            int count = 0;

            @Override
            public void onNext(Integer item) {
                if (cancel.isDisposed()) return;
                System.out.println("  onNext: " + item);
                if (++count == 2) {
                    System.out.println("  disposing after 2 items...");
                    cancel.dispose();
                }
            }
            @Override public void onError(Throwable t) { System.out.println("  onError: " + t); }
            @Override public void onComplete() {
                if (!cancel.isDisposed()) System.out.println("  onComplete");
            }
        });

        System.out.println("  isDisposed: " + cancel.isDisposed());
    }

    /** Simple manually-controlled Disposable for synchronous cancellation. */
    static class SimpleDisposable implements Disposable {
        private volatile boolean disposed = false;

        @Override public void dispose()       { disposed = true; }
        @Override public boolean isDisposed() { return disposed; }
    }

    // ── Helpers ────────────────────────────────────────────────────────────

    static void banner(String title) {
        System.out.println();
        System.out.println("=".repeat(55));
        System.out.println("  " + title);
        System.out.println("=".repeat(55));
    }
}