package pr9;

public final class Promise<T> {
    private T value;
    private volatile boolean ready = false;

    public synchronized boolean complete(T newVal) {
        if (ready) return false;

        value = newVal;
        ready = true;
        notifyAll();
        return true;
    }

    public T get() throws InterruptedException {
        if (!ready) {
            synchronized (this) {
                while (!ready) {
                    wait();
                }
            }
        }
        return value;
    }

    public boolean isReady() {
        return ready;
    }

    public Future<T> toFuture() {
        return new Future<>(this);
    }
}
