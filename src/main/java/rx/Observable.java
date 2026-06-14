package rx;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * A lazy, push-based stream of items.
 *
 * <p>Nothing happens until {@link #subscribe(Observer)} is called.
 * Each call to subscribe triggers an independent execution of the source.
 *
 * <p>Operator chain example:
 * <pre>{@code
 * Observable.create(emitter -> {
 *     emitter.onNext(1);
 *     emitter.onNext(2);
 *     emitter.onComplete();
 * })
 * .map(x -> x * 10)
 * .filter(x -> x > 5)
 * .subscribeOn(Scheduler.io())
 * .observeOn(Scheduler.computation())
 * .subscribe(observer);
 * }</pre>
 *
 * @param <T> the type of items in this stream
 */
public class Observable<T> {

    /** Functional interface for the source of events. */
    @FunctionalInterface
    public interface Source<T> {
        void subscribe(Emitter<T> emitter);
    }

    private final Source<T> source;

    private Observable(Source<T> source) {
        this.source = source;
    }

    // ── Factory ────────────────────────────────────────────────────────────

    /**
     * Create an Observable from a user-supplied source lambda.
     * The lambda receives an {@link Emitter} and should call
     * {@code onNext} / {@code onError} / {@code onComplete} on it.
     */
    public static <T> Observable<T> create(Source<T> source) {
        if (source == null) throw new NullPointerException("source must not be null");
        return new Observable<>(source);
    }

    // ── Subscription ───────────────────────────────────────────────────────

    /**
     * Subscribe to this Observable.
     *
     * @return a {@link Disposable} that can be used to cancel the subscription.
     */
    public Disposable subscribe(Observer<T> observer) {
        if (observer == null) throw new NullPointerException("observer must not be null");

        DisposableEmitter<T> emitter = new DisposableEmitter<>(observer);
        try {
            source.subscribe(emitter);
        } catch (Throwable t) {
            if (!emitter.isDisposed()) {
                observer.onError(t);
            }
        }
        return emitter;
    }

    // ── Operators ──────────────────────────────────────────────────────────

    /**
     * Transform each item emitted by this Observable using {@code mapper}.
     */
    public <R> Observable<R> map(Function<T, R> mapper) {
        if (mapper == null) throw new NullPointerException("mapper must not be null");
        return Observable.create(emitter ->
            this.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) return;
                    try {
                        emitter.onNext(mapper.apply(item));
                    } catch (Throwable t) {
                        emitter.onError(t);
                    }
                }

                @Override public void onError(Throwable t) { emitter.onError(t); }
                @Override public void onComplete()         { emitter.onComplete(); }
            })
        );
    }

    /**
     * Emit only items that satisfy {@code predicate}.
     */
    public Observable<T> filter(Predicate<T> predicate) {
        if (predicate == null) throw new NullPointerException("predicate must not be null");
        return Observable.create(emitter ->
            this.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) return;
                    try {
                        if (predicate.test(item)) {
                            emitter.onNext(item);
                        }
                    } catch (Throwable t) {
                        emitter.onError(t);
                    }
                }

                @Override public void onError(Throwable t) { emitter.onError(t); }
                @Override public void onComplete()         { emitter.onComplete(); }
            })
        );
    }

    /**
     * Transform each item into an inner Observable and merge all results
     * into a single stream (eager, no interleaving within one inner stream).
     */
    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        if (mapper == null) throw new NullPointerException("mapper must not be null");
        return Observable.create(emitter ->
            this.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) return;
                    try {
                        Observable<R> inner = mapper.apply(item);
                        inner.subscribe(new Observer<R>() {
                            @Override
                            public void onNext(R r) {
                                if (!emitter.isDisposed()) emitter.onNext(r);
                            }
                            @Override
                            public void onError(Throwable t) { emitter.onError(t); }
                            @Override
                            public void onComplete() { /* inner complete — outer continues */ }
                        });
                    } catch (Throwable t) {
                        emitter.onError(t);
                    }
                }

                @Override public void onError(Throwable t) { emitter.onError(t); }
                @Override public void onComplete()         { emitter.onComplete(); }
            })
        );
    }

    // ── Scheduler operators ────────────────────────────────────────────────

    /**
     * Run the source subscription (and upstream) on {@code scheduler}.
     * Downstream observers still receive events on whatever thread the source emits from.
     */
    public Observable<T> subscribeOn(Scheduler scheduler) {
        if (scheduler == null) throw new NullPointerException("scheduler must not be null");
        return Observable.create(emitter ->
            scheduler.execute(() -> {
                if (!emitter.isDisposed()) {
                    this.subscribe(new Observer<T>() {
                        @Override public void onNext(T item)    { if (!emitter.isDisposed()) emitter.onNext(item); }
                        @Override public void onError(Throwable t) { emitter.onError(t); }
                        @Override public void onComplete()         { emitter.onComplete(); }
                    });
                }
            })
        );
    }

    /**
     * Deliver downstream events on {@code scheduler}.
     * The source still executes on its own thread; only the observer callbacks
     * are re-scheduled.
     */
    public Observable<T> observeOn(Scheduler scheduler) {
        if (scheduler == null) throw new NullPointerException("scheduler must not be null");
        return Observable.create(emitter ->
            this.subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (!emitter.isDisposed()) {
                        scheduler.execute(() -> {
                            if (!emitter.isDisposed()) emitter.onNext(item);
                        });
                    }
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

    // ── Internal: DisposableEmitter ────────────────────────────────────────

    /**
     * Wraps an {@link Observer} and adds disposal tracking.
     * Once disposed, all further events are silently dropped.
     */
    static final class DisposableEmitter<T> implements Emitter<T>, Disposable {

        private final Observer<T>    downstream;
        private final AtomicBoolean  disposed = new AtomicBoolean(false);

        DisposableEmitter(Observer<T> downstream) {
            this.downstream = downstream;
        }

        @Override
        public void onNext(T item) {
            if (!disposed.get()) downstream.onNext(item);
        }

        @Override
        public void onError(Throwable t) {
            if (disposed.compareAndSet(false, true)) {
                downstream.onError(t);
            }
        }

        @Override
        public void onComplete() {
            if (disposed.compareAndSet(false, true)) {
                downstream.onComplete();
            }
        }

        @Override public void dispose()      { disposed.set(true); }
        @Override public boolean isDisposed() { return disposed.get(); }
    }
}
