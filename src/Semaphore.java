import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.locks.LockSupport;

public class Semaphore {
    private final AtomicInteger permits = new AtomicInteger(5);
    private final ConcurrentLinkedQueue<Thread> waiters = new ConcurrentLinkedQueue<>();

    public void acquire(int n) throws InterruptedException {
        while (true) {
            int current = permits.get();
            if (current >= n && permits.compareAndSet(current, current - n)) {
                return;
            }

            waiters.add(Thread.currentThread());
            current = permits.get();
            if (current >= n && permits.compareAndSet(current, current - n)) {
                waiters.remove(Thread.currentThread());
                return;
            }
            LockSupport.park(this);

            if (Thread.interrupted()) {
                waiters.remove(Thread.currentThread());
                throw new InterruptedException();
            }
        }
    }

    public void release(int n) {
        permits.addAndGet(n);
        for (Thread waiter : waiters) {
            LockSupport.unpark(waiter);
        }
    }
    public static void main(String[] args) throws InterruptedException {
        Semaphore sem = new Semaphore();

        Thread t1 = new Thread(() -> {
            System.out.println("Поток 1: 1 пермит");
            try {
                sem.acquire(1);
                System.out.println("Поток 1: получил 1 пермит");
                Thread.sleep(500);
                sem.release(1);
                System.out.println("Поток 1: освободил 1 пермит");
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        });

        Thread t2 = new Thread(() -> {
            System.out.println("Поток 2: 3 пермита");
            try {
                sem.acquire(3);
                System.out.println("Поток 2: получил 3 пермита");
                Thread.sleep(300);
                sem.release(3);
                System.out.println("Поток 2: освободил 3 пермита");
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        });

        Thread t3 = new Thread(() -> {
            System.out.println("Поток 3: 3 пермита");
            try {
                sem.acquire(3);
                System.out.println("Поток 3: получил 3 пермита");
                Thread.sleep(200);
                sem.release(3);
                System.out.println("Поток 3: освободил 3 пермита");
            } catch (InterruptedException e) {
                e.printStackTrace();
            }
        });

        t1.start();
        t2.start();
        Thread.sleep(100);
        t3.start();

        t1.join();
        t2.join();
        t3.join();

        System.out.println("\nВсе потоки завершены");
    }
}
