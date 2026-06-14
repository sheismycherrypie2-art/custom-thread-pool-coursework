package ru.coursework.threadpool;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.Callable;
import java.util.concurrent.Future;
import java.util.concurrent.FutureTask;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class CustomThreadPool implements CustomExecutor {
    private final int corePoolSize;
    private final int maxPoolSize;
    private final long keepAliveTime;
    private final TimeUnit timeUnit;
    private final int queueSize;
    private final int minSpareThreads;
    private final NamedThreadFactory threadFactory;
    private final RejectedTaskPolicy rejectedTaskPolicy;

    private final List<Worker> workers = Collections.synchronizedList(new ArrayList<>());
    private final AtomicInteger roundRobinIndex = new AtomicInteger(0);
    private final AtomicBoolean shutdown = new AtomicBoolean(false);
    private final AtomicBoolean shutdownNow = new AtomicBoolean(false);

    public CustomThreadPool(
            int corePoolSize,
            int maxPoolSize,
            long keepAliveTime,
            TimeUnit timeUnit,
            int queueSize,
            int minSpareThreads,
            String poolName,
            RejectedTaskPolicy rejectedTaskPolicy
    ) {
        if (corePoolSize <= 0) {
            throw new IllegalArgumentException("corePoolSize must be positive");
        }
        if (maxPoolSize < corePoolSize) {
            throw new IllegalArgumentException("maxPoolSize must be greater than or equal to corePoolSize");
        }
        if (queueSize <= 0) {
            throw new IllegalArgumentException("queueSize must be positive");
        }
        if (minSpareThreads < 0) {
            throw new IllegalArgumentException("minSpareThreads must be non-negative");
        }

        this.corePoolSize = corePoolSize;
        this.maxPoolSize = maxPoolSize;
        this.keepAliveTime = keepAliveTime;
        this.timeUnit = Objects.requireNonNull(timeUnit);
        this.queueSize = queueSize;
        this.minSpareThreads = minSpareThreads;
        this.threadFactory = new NamedThreadFactory(poolName == null || poolName.isBlank() ? "MyPool" : poolName);
        this.rejectedTaskPolicy = rejectedTaskPolicy == null ? new AbortRejectedTaskPolicy() : rejectedTaskPolicy;

        for (int i = 0; i < corePoolSize; i++) {
            addWorker();
        }
    }

    @Override
    public void execute(Runnable command) {
        Objects.requireNonNull(command, "command");

        if (shutdown.get()) {
            rejectedTaskPolicy.reject(command, this);
            return;
        }

        ensureMinSpareThreads();

        Worker worker = chooseWorkerRoundRobin();
        boolean accepted = worker != null && worker.offer(command);

        if (!accepted && getWorkerCount() < maxPoolSize) {
            Worker newWorker = addWorker();
            accepted = newWorker.offer(command);
            worker = newWorker;
        }

        if (!accepted) {
            rejectedTaskPolicy.reject(command, this);
            return;
        }

        System.out.println("[Pool] Task accepted into queue #" + worker.getId() + ": " + command);
        ensureMinSpareThreads();
    }

    @Override
    public <T> Future<T> submit(Callable<T> callable) {
        Objects.requireNonNull(callable, "callable");
        FutureTask<T> futureTask = new FutureTask<>(callable);
        execute(futureTask);
        return futureTask;
    }

    @Override
    public void shutdown() {
        if (shutdown.compareAndSet(false, true)) {
            System.out.println("[Pool] Graceful shutdown started. New tasks will be rejected.");
            synchronized (workers) {
                for (Worker worker : workers) {
                    worker.wakeup();
                }
            }
        }
    }

    @Override
    public void shutdownNow() {
        shutdown.set(true);
        shutdownNow.set(true);
        System.out.println("[Pool] Immediate shutdown started. Queues will be cleared, workers interrupted.");

        synchronized (workers) {
            for (Worker worker : workers) {
                worker.clearQueue();
                worker.stopImmediately();
            }
        }
    }

    public boolean isShutdown() {
        return shutdown.get();
    }

    public int getWorkerCount() {
        synchronized (workers) {
            return workers.size();
        }
    }

    private Worker addWorker() {
        synchronized (workers) {
            if (workers.size() >= maxPoolSize) {
                throw new IllegalStateException("Cannot create more than maxPoolSize workers");
            }

            Worker worker = new Worker(workers.size() + 1);
            workers.add(worker);

            Thread thread = threadFactory.newThread(worker);
            worker.setThread(thread);
            thread.start();

            return worker;
        }
    }

    private void ensureMinSpareThreads() {
        if (shutdown.get()) {
            return;
        }

        while (getIdleWorkerCount() < minSpareThreads && getWorkerCount() < maxPoolSize) {
            addWorker();
        }
    }

    private int getIdleWorkerCount() {
        int count = 0;
        synchronized (workers) {
            for (Worker worker : workers) {
                if (worker.isIdle()) {
                    count++;
                }
            }
        }
        return count;
    }

    private Worker chooseWorkerRoundRobin() {
        synchronized (workers) {
            if (workers.isEmpty()) {
                return addWorker();
            }

            int size = workers.size();
            int start = Math.floorMod(roundRobinIndex.getAndIncrement(), size);

            for (int i = 0; i < size; i++) {
                Worker worker = workers.get((start + i) % size);
                if (worker.hasFreeQueueSpace()) {
                    return worker;
                }
            }

            return workers.get(start);
        }
    }

    private void removeWorker(Worker worker) {
        synchronized (workers) {
            workers.remove(worker);
        }
    }

    private class Worker implements Runnable {
        private final int id;
        private final BlockingQueue<Runnable> queue = new LinkedBlockingQueue<>(queueSize);
        private volatile Thread thread;
        private volatile boolean idle = true;

        Worker(int id) {
            this.id = id;
        }

        int getId() {
            return id;
        }

        void setThread(Thread thread) {
            this.thread = thread;
        }

        boolean isIdle() {
            return idle;
        }

        boolean hasFreeQueueSpace() {
            return queue.remainingCapacity() > 0;
        }

        boolean offer(Runnable task) {
            return queue.offer(task);
        }

        void wakeup() {
            if (thread != null) {
                thread.interrupt();
            }
        }

        void stopImmediately() {
            if (thread != null) {
                thread.interrupt();
            }
        }

        void clearQueue() {
            int removed = queue.size();
            queue.clear();
            if (removed > 0) {
                System.out.println("[Worker] " + getThreadName() + " cleared " + removed + " queued tasks.");
            }
        }

        @Override
        public void run() {
            try {
                while (!shutdownNow.get()) {
                    Runnable task = null;

                    try {
                        idle = true;
                        task = queue.poll(keepAliveTime, timeUnit);
                    } catch (InterruptedException ignored) {
                        if (shutdownNow.get()) {
                            break;
                        }
                    } finally {
                        idle = false;
                    }

                    if (task == null) {
                        if (shutdown.get() && queue.isEmpty()) {
                            break;
                        }

                        if (getWorkerCount() > corePoolSize) {
                            System.out.println("[Worker] " + getThreadName() + " idle timeout, stopping.");
                            break;
                        }

                        continue;
                    }

                    if (shutdown.get() && shutdownNow.get()) {
                        break;
                    }

                    System.out.println("[Worker] " + getThreadName() + " executes " + task);
                    try {
                        task.run();
                    } catch (RuntimeException ex) {
                        System.out.println("[Worker] " + getThreadName() + " task failed: " + ex.getMessage());
                    } catch (Error error) {
                        System.out.println("[Worker] " + getThreadName() + " fatal task error: " + error.getMessage());
                        throw error;
                    }
                }
            } finally {
                removeWorker(this);
                System.out.println("[Worker] " + getThreadName() + " terminated.");
            }
        }

        private String getThreadName() {
            return thread == null ? "unknown-worker-" + id : thread.getName();
        }
    }
}
