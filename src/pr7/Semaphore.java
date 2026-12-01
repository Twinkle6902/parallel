package pr7;

import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public class Semaphore {
    private final AtomicInteger permits;
    private final ConcurrentLinkedQueue<Thread> waiting = new ConcurrentLinkedQueue<>();

    public Semaphore(int permits) {
        if (permits < 0) {
            throw new IllegalArgumentException("Количество разрешений не может быть отрицательным");
        }
        this.permits = new AtomicInteger(permits);
    }

    public void acquire() {
        Thread current = Thread.currentThread();
        boolean interrupted = false;
        waiting.add(current);

        while (waiting.peek() != current || !tryTakePermit()) {
            LockSupport.park(this);
            if (Thread.interrupted()) {
                interrupted = true;
            }
        }

        waiting.remove();
        LockSupport.unpark(waiting.peek());
        if (interrupted) {
            current.interrupt();
        }
    }

    private boolean tryTakePermit() {
        int count = permits.get();
        while (count > 0) {
            if (permits.compareAndSet(count, count - 1)) {
                return true;
            }
            count = permits.get();
        }
        return false;
    }

    public void release() {
        permits.incrementAndGet();
        LockSupport.unpark(waiting.peek());
    }

    public int availablePermits() {
        return permits.get();
    }
}
