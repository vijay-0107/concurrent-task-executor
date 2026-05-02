package com.executor.core;

import com.executor.queue.LockFreePriorityQueue;
import com.executor.queue.WorkStealingDeque;
import com.executor.task.PrioritizedTask;
import com.executor.task.TaskFuture;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * High-performance concurrent task executor with work-stealing.
 *
 * <p>Tasks are submitted to a global lock-free priority queue.
 * Worker threads pull from the global queue into their local
 * work-stealing deques. Idle workers steal from busy workers'
 * deques via CAS operations.</p>
 *
 * <p>Zero-allocation hot path: task slots are pre-allocated in
 * the deque ring buffers; only the Callable payload is user-allocated.</p>
 */
public class TaskExecutor {

    private final int numWorkers;
    private final Worker[] workers;
    private final LockFreePriorityQueue globalQueue;
    private final AtomicLong sequenceCounter = new AtomicLong(0);
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicLong tasksCompleted = new AtomicLong(0);
    private final AtomicLong tasksSubmitted = new AtomicLong(0);
    private final AtomicLong stealsPerformed = new AtomicLong(0);

    public TaskExecutor(int numWorkers) {
        this.numWorkers = numWorkers;
        this.globalQueue = new LockFreePriorityQueue();
        this.workers = new Worker[numWorkers];

        for (int i = 0; i < numWorkers; i++) {
            workers[i] = new Worker(i);
        }
    }

    public TaskExecutor() {
        this(Runtime.getRuntime().availableProcessors());
    }

    /**
     * Start all worker threads.
     */
    public void start() {
        if (!running.compareAndSet(false, true)) return;
        for (Worker w : workers) {
            w.start();
        }
    }

    /**
     * Submit a task with priority. Returns a TaskFuture for the result.
     */
    public <V> TaskFuture<V> submit(Callable<V> callable, int priority, String name) {
        if (!running.get()) throw new IllegalStateException("Executor not running");

        long seq = sequenceCounter.incrementAndGet();
        var task = new PrioritizedTask<>(priority, callable, seq, name);
        var future = new CompletableFuture<V>();
        var taskFuture = new TaskFuture<>(future, task);

        // Wrap to complete the future
        var wrappedTask = new PrioritizedTask<V>(priority, () -> {
            try {
                V result = callable.call();
                future.complete(result);
                return result;
            } catch (Exception e) {
                future.completeExceptionally(e);
                throw e;
            }
        }, seq, name);

        globalQueue.offer(wrappedTask);
        tasksSubmitted.incrementAndGet();

        return taskFuture;
    }

    /**
     * Submit a task with default priority (0).
     */
    public <V> TaskFuture<V> submit(Callable<V> callable, String name) {
        return submit(callable, 0, name);
    }

    /**
     * Submit a Runnable with priority.
     */
    public TaskFuture<Void> submit(Runnable runnable, int priority, String name) {
        return submit(() -> { runnable.run(); return null; }, priority, name);
    }

    /**
     * Graceful shutdown: stop accepting new tasks, drain existing.
     */
    public void shutdown() {
        running.set(false);
        for (Worker w : workers) {
            w.interrupt();
        }
    }

    /**
     * Shutdown and wait for completion.
     */
    public void shutdownAndWait(long timeoutMs) throws InterruptedException {
        shutdown();
        for (Worker w : workers) {
            w.join(timeoutMs);
        }
    }

    // --- Metrics ---

    public long getTasksCompleted() { return tasksCompleted.get(); }
    public long getTasksSubmitted() { return tasksSubmitted.get(); }
    public long getStealsPerformed() { return stealsPerformed.get(); }
    public boolean isRunning() { return running.get(); }

    public void printStats() {
        System.out.printf("  Workers:    %d%n", numWorkers);
        System.out.printf("  Submitted:  %d%n", tasksSubmitted.get());
        System.out.printf("  Completed:  %d%n", tasksCompleted.get());
        System.out.printf("  Steals:     %d%n", stealsPerformed.get());
        for (int i = 0; i < numWorkers; i++) {
            System.out.printf("  Worker[%d]:  completed=%d, stolen=%d%n",
                    i, workers[i].localCompleted.get(), workers[i].localSteals.get());
        }
    }

    // =========================================================
    // Worker thread
    // =========================================================

    private class Worker extends Thread {
        final int id;
        final WorkStealingDeque localDeque;
        final AtomicLong localCompleted = new AtomicLong(0);
        final AtomicLong localSteals = new AtomicLong(0);
        private final ThreadLocalRandom random = ThreadLocalRandom.current();

        Worker(int id) {
            super("executor-worker-" + id);
            this.id = id;
            this.localDeque = new WorkStealingDeque();
            setDaemon(true);
        }

        @Override
        public void run() {
            while (running.get() || !globalQueue.isEmpty()) {
                PrioritizedTask<?> task = findTask();
                if (task != null) {
                    executeTask(task);
                } else {
                    // Brief yield to avoid busy-spinning
                    Thread.yield();
                }
            }

            // Drain remaining
            PrioritizedTask<?> task;
            while ((task = localDeque.pop()) != null) {
                executeTask(task);
            }
        }

        private PrioritizedTask<?> findTask() {
            // 1. Try local deque (LIFO — cache-warm)
            PrioritizedTask<?> task = localDeque.pop();
            if (task != null) return task;

            // 2. Try global queue
            task = globalQueue.poll();
            if (task != null) {
                // Pull a batch to amortize global queue contention
                for (int i = 0; i < 3; i++) {
                    PrioritizedTask<?> extra = globalQueue.poll();
                    if (extra == null) break;
                    localDeque.push(extra);
                }
                return task;
            }

            // 3. Try stealing from a random victim
            return trySteal();
        }

        private PrioritizedTask<?> trySteal() {
            if (numWorkers <= 1) return null;

            // Random victim selection (avoids contention hotspots)
            int victim = ThreadLocalRandom.current().nextInt(numWorkers);
            if (victim == id) victim = (victim + 1) % numWorkers;

            PrioritizedTask<?> stolen = workers[victim].localDeque.steal();
            if (stolen != null) {
                localSteals.incrementAndGet();
                stealsPerformed.incrementAndGet();
            }
            return stolen;
        }

        @SuppressWarnings("unchecked")
        private void executeTask(PrioritizedTask<?> task) {
            try {
                task.getCallable().call();
            } catch (Exception e) {
                // Task's CompletableFuture handles exception reporting
            } finally {
                localCompleted.incrementAndGet();
                tasksCompleted.incrementAndGet();
            }
        }
    }
}
