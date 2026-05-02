package com.executor;

import com.executor.core.TaskExecutor;
import com.executor.task.TaskFuture;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

public class Main {

    public static void main(String[] args) throws Exception {
        System.out.println("╔══════════════════════════════════════════════════╗");
        System.out.println("║   High-Performance Concurrent Task Executor     ║");
        System.out.println("╚══════════════════════════════════════════════════╝");

        int cores = Runtime.getRuntime().availableProcessors();
        System.out.println("\nAvailable cores: " + cores);

        // --- Demo 1: Priority Ordering ---
        System.out.println("\n--- Priority Ordering Demo ---");
        {
            TaskExecutor executor = new TaskExecutor(2);
            executor.start();

            List<TaskFuture<String>> futures = new ArrayList<>();

            // Submit tasks with different priorities
            futures.add(executor.submit(() -> {
                return "LOW done";
            }, 1, "low-priority"));

            futures.add(executor.submit(() -> {
                return "HIGH done";
            }, 10, "high-priority"));

            futures.add(executor.submit(() -> {
                return "MEDIUM done";
            }, 5, "medium-priority"));

            // Collect results
            for (var f : futures) {
                System.out.printf("  %s: %s%n", f.getTask().getName(), f.get());
            }

            executor.shutdownAndWait(5000);
            executor.printStats();
        }

        // --- Demo 2: Throughput Test ---
        System.out.println("\n--- Throughput Test (1K concurrent tasks) ---");
        {
            int taskCount = 1000;
            TaskExecutor executor = new TaskExecutor(cores);
            executor.start();

            AtomicLong sum = new AtomicLong(0);
            List<TaskFuture<Long>> futures = new ArrayList<>(taskCount);

            long start = System.nanoTime();

            for (int i = 0; i < taskCount; i++) {
                final int taskId = i;
                futures.add(executor.submit(() -> {
                    // Simulate some computation (Fibonacci)
                    long result = fib(25);
                    sum.addAndGet(result);
                    return result;
                }, taskId % 10, "task-" + taskId));
            }

            // Wait for all
            for (var f : futures) {
                f.get();
            }

            long elapsed = (System.nanoTime() - start) / 1_000_000;
            System.out.printf("  Completed %d tasks in %d ms (%,.0f tasks/sec)%n",
                    taskCount, elapsed, taskCount / (elapsed / 1000.0));
            System.out.printf("  Sum: %d%n", sum.get());

            executor.shutdownAndWait(5000);
            executor.printStats();
        }

        // --- Demo 3: Work-Stealing Effectiveness ---
        System.out.println("\n--- Work-Stealing Demo (uneven workload) ---");
        {
            int taskCount = 500;
            TaskExecutor executor = new TaskExecutor(cores);
            executor.start();

            List<TaskFuture<Integer>> futures = new ArrayList<>();

            for (int i = 0; i < taskCount; i++) {
                final int n = (i % 10 == 0) ? 35 : 20; // 10% heavy, 90% light
                futures.add(executor.submit(() -> (int) fib(n), 0, "fib-" + n));
            }

            for (var f : futures) {
                f.get();
            }

            executor.shutdownAndWait(5000);
            System.out.println("  Work-stealing stats:");
            executor.printStats();
        }

        // --- Demo 4: Comparison vs synchronized baseline ---
        System.out.println("\n--- Throughput Comparison: Lock-Free vs Synchronized ---");
        {
            int taskCount = 5000;
            int iterations = 3;

            // Our executor
            long ourTotal = 0;
            for (int iter = 0; iter < iterations; iter++) {
                TaskExecutor executor = new TaskExecutor(cores);
                executor.start();

                List<TaskFuture<Long>> futures = new ArrayList<>(taskCount);
                long start = System.nanoTime();

                for (int i = 0; i < taskCount; i++) {
                    futures.add(executor.submit(() -> fib(20), 0, "t" + i));
                }
                for (var f : futures) f.get();

                ourTotal += (System.nanoTime() - start) / 1_000_000;
                executor.shutdownAndWait(5000);
            }

            // Java's ForkJoinPool baseline
            long fjpTotal = 0;
            var fjp = new java.util.concurrent.ForkJoinPool(cores);
            for (int iter = 0; iter < iterations; iter++) {
                List<java.util.concurrent.Future<Long>> futures = new ArrayList<>(taskCount);
                long start = System.nanoTime();

                for (int i = 0; i < taskCount; i++) {
                    futures.add(fjp.submit(() -> fib(20)));
                }
                for (var f : futures) f.get();

                fjpTotal += (System.nanoTime() - start) / 1_000_000;
            }
            fjp.shutdown();

            long ourAvg = ourTotal / iterations;
            long fjpAvg = fjpTotal / iterations;
            System.out.printf("  Our Executor:    avg %d ms over %d iterations%n", ourAvg, iterations);
            System.out.printf("  ForkJoinPool:    avg %d ms over %d iterations%n", fjpAvg, iterations);
            System.out.printf("  Ratio (FJP/Ours): %.2fx%n", (double) fjpAvg / ourAvg);
        }

        System.out.println("\nDone.");
    }

    static long fib(int n) {
        if (n <= 1) return n;
        return fib(n - 1) + fib(n - 2);
    }
}
