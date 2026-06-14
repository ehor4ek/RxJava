package rx;

/**
 * Represents a subscription that can be cancelled.
 * Once {@link #dispose()} is called the observer must not receive any further events.
 */
public interface Disposable {

    /** Cancel the subscription. Idempotent — safe to call multiple times. */
    void dispose();

    /** Returns {@code true} if this subscription has already been disposed. */
    boolean isDisposed();
}
