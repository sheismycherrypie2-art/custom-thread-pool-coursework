package ru.coursework.threadpool;

public class CallerRunsRejectedTaskPolicy implements RejectedTaskPolicy {
    @Override
    public void reject(Runnable task, CustomThreadPool pool) {
        if (!pool.isShutdown()) {
            System.out.println("[Rejected] Queue is overloaded. Task " + task + " will be executed in caller thread.");
            task.run();
        } else {
            System.out.println("[Rejected] Task " + task + " was rejected because pool is shutting down!");
        }
    }
}
