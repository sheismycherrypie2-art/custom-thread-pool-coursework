package ru.coursework.threadpool;

public interface RejectedTaskPolicy {
    void reject(Runnable task, CustomThreadPool pool);
}
