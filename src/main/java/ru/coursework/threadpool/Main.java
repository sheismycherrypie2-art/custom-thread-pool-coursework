package ru.coursework.threadpool;

import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

public class Main {
    public static void main(String[] args) throws Exception {
        System.out.println("===== Demo 1: normal work and graceful shutdown =====");

        CustomThreadPool pool = new CustomThreadPool(
                2,
                4,
                5,
                TimeUnit.SECONDS,
                5,
                1,
                "MyPool",
                new AbortRejectedTaskPolicy()
        );

        for (int i = 1; i <= 10; i++) {
            pool.execute(new DemoTask("normal-task-" + i, 1200));
        }

        Future<Integer> result = pool.submit(() -> {
            System.out.println("[Callable] Calculation started in " + Thread.currentThread().getName());
            Thread.sleep(700);
            return 42;
        });

        System.out.println("[Main] Callable result = " + result.get());

        Thread.sleep(4000);
        pool.shutdown();

        Thread.sleep(8000);

        System.out.println();
        System.out.println("===== Demo 2: overload and rejection policy =====");

        CustomThreadPool overloadedPool = new CustomThreadPool(
                2,
                4,
                3,
                TimeUnit.SECONDS,
                2,
                1,
                "OverloadPool",
                new AbortRejectedTaskPolicy()
        );

        for (int i = 1; i <= 25; i++) {
            try {
                overloadedPool.execute(new DemoTask("overload-task-" + i, 3000));
            } catch (RejectedExecutionException e) {
                System.out.println("[Main] Rejection caught for overload-task-" + i);
            }
        }

        Thread.sleep(10000);
        overloadedPool.shutdown();

        System.out.println("[Main] Demo finished.");
    }
}
