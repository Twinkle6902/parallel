package pr9;

import java.util.concurrent.ExecutorService;
import java.util.function.Supplier;

public final class Future<T> {
    private final Promise<T> promise;

    public Future(Promise<T> promise) {
        this.promise = promise;
    }

    public Future() {
        this(new Promise<>());
    }

    public T await() throws InterruptedException {
        return promise.get();
    }

    public boolean isComplete() {
        return promise.isReady();
    }

    public Future<T> apply(Supplier<T> eval, ExecutorService ex) {
        ex.execute(() -> promise.complete(eval.get()));
        return this;
    }
}
