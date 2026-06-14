package ru.coursework.threadpool;

public class DemoTask implements Runnable {
    private final String name;
    private final long workTimeMs;

    public DemoTask(String name, long workTimeMs) {
        this.name = name;
        this.workTimeMs = workTimeMs;
    }

    @Override
    public void run() {
        System.out.println("[Task] " + name + " started in " + Thread.currentThread().getName());
        try {
            Thread.sleep(workTimeMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.out.println("[Task] " + name + " interrupted.");
            return;
        }
        System.out.println("[Task] " + name + " finished in " + Thread.currentThread().getName());
    }

    @Override
    public String toString() {
        return "DemoTask{name='" + name + "', workTimeMs=" + workTimeMs + "}";
    }
}
