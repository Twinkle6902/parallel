package pr8;

public class Barrier {
    private final int n;
    private int arrived = 0;

    public Barrier(int n) {
        if (n <= 0) {
            throw new IllegalArgumentException("Число потоков должно быть положительным");
        }
        this.n = n;
    }

    public synchronized void await() throws InterruptedException {
        arrived++;

        if (arrived == n) {
            notifyAll();
        } else {
            while (arrived < n) {
                wait();
            }
        }
    }
}
