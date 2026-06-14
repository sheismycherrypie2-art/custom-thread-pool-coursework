package ru.coursework.threadpool;

import java.util.concurrent.RejectedExecutionException;

public class AbortRejectedTaskPolicy implements RejectedTaskPolicy {
    @Override
    public void reject(Runnable task, CustomThreadPool pool) {
        String message = "[Rejected] Task " + task + " was rejected due to overload!";
        System.out.println(message);
        throw new RejectedExecutionException(message);
    }
}
