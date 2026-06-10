package rx;

public interface Disposable {
    void dispose();

    default boolean isDisposed() {
        return false;
    }
}