package rx;

/**
 * Handle passed to the source lambda in {@link Observable#create}.
 * The source calls these methods to push events downstream.
 *
 * @param <T> the type of items to emit
 */
public interface Emitter<T> {

    void onNext(T item);

    void onError(Throwable t);

    void onComplete();

    /** Returns {@code true} if the downstream has been disposed. */
    boolean isDisposed();
}
