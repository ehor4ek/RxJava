package rx;

/**
 * Receives items and lifecycle events from an {@link Observable}.
 *
 * <ul>
 *   <li>{@link #onNext(Object)} — called for each emitted item.</li>
 *   <li>{@link #onError(Throwable)} — called once on a terminal error; no further events follow.</li>
 *   <li>{@link #onComplete()} — called once when the stream finishes normally; no further events follow.</li>
 * </ul>
 *
 * @param <T> the type of items observed
 */
public interface Observer<T> {

    void onNext(T item);

    void onError(Throwable t);

    void onComplete();
}
