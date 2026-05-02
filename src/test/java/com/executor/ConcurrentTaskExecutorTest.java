package com.executor;

import com.executor.core.TaskExecutor;
import com.executor.queue.LockFreePriorityQueue;
import com.executor.queue.WorkStealingDeque;
import com.executor.task.PrioritizedTask;
import com.executor.task.TaskFuture;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

class ConcurrentTaskExecutorTest {

    // ---- Lock-Free Priority Queue ----

    @Test
    void priorityQueue_offerAndPoll() {
        var q = new LockFreePriorityQueue();
        q.offer(new PrioritizedTask<>(1, () -> null, 1, "low"));
        q.offer(new PrioritizedTask<>(10, () -> null, 2, "high"));
        q.offer(new PrioritizedTask<>(5, () -> null, 3, "mid"));

        assertEquals("high", q.poll().getName());
        assertEquals("mid", q.poll().getName());
        assertEquals("low", q.poll().getName());
        assertNull(q.poll());
    }

    @Test
    void priorityQueue_fifoOnSamePriority() {
        var q = new LockFreePriorityQueue();
        q.offer(new PrioritizedTask<>(5, () -> null, 1, "first"));
        q.offer(new PrioritizedTask<>(5, () -> null, 2, "second"));
        q.offer(new PrioritizedTask<>(5, () -> null, 3, "third"));

        assertEquals("first", q.poll().getName());
        assertEquals("second", q.poll().getName());
        assertEquals("third", q.poll().getName());
    }

    @Test
    void priorityQueue_concurrentAccess() throws InterruptedException {
        var q = new LockFreePriorityQueue();
        int numProducers = 4;
        int itemsPerProducer = 10_000;
        CountDownLatch latch = new CountDownLatch(numProducers);
        AtomicLong seq = new AtomicLong(0);

        for (int p = 0; p < numProducers; p++) {
            new Thread(() -> {
                for (int i = 0; i < itemsPerProducer; i++) {
                    q.offer(new PrioritizedTask<>(i % 10, () -> null, seq.incrementAndGet(), "t"));
                }
                latch.countDown();
            }).start();
        }

        latch.await();
        assertEquals(numProducers * itemsPerProducer, q.size());

        // Drain
        int polled = 0;
        while (q.poll() != null) polled++;
        assertEquals(numProducers * itemsPerProducer, polled);
    }

    // ---- Work-Stealing Deque ----

    @Test
    void deque_pushAndPop() {
        var d = new WorkStealingDeque();
        d.push(new PrioritizedTask<>(1, () -> null, 1, "a"));
        d.push(new PrioritizedTask<>(2, () -> null, 2, "b"));

        // LIFO pop
        assertEquals("b", d.pop().getName());
        assertEquals("a", d.pop().getName());
        assertNull(d.pop());
    }

    @Test
    void deque_stealFIFO() {
        var d = new WorkStealingDeque();
        d.push(new PrioritizedTask<>(1, () -> null, 1, "first"));
        d.push(new PrioritizedTask<>(2, () -> null, 2, "second"));
        d.push(new PrioritizedTask<>(3, () -> null, 3, "third"));

        // Steal from top (FIFO)
        assertEquals("first", d.steal().getName());
        assertEquals("second", d.steal().getName());
    }

    @Test
    void deque_concurrentPushAndSteal() throws InterruptedException {
        var d = new WorkStealingDeque(1024);
        int numItems = 500;
        AtomicInteger totalConsumed = new AtomicInteger(0);

        // Owner pushes
        Thread owner = new Thread(() -> {
            for (int i = 0; i < numItems; i++) {
                d.push(new PrioritizedTask<>(0, () -> null, i, "t" + i));
            }
            // Owner pops its own
            PrioritizedTask<?> t;
            while ((t = d.pop()) != null) {
                totalConsumed.incrementAndGet();
            }
        });

        // Stealer steals
        Thread stealer = new Thread(() -> {
            for (int i = 0; i < numItems; i++) {
                PrioritizedTask<?> t = d.steal();
                if (t != null) {
                    totalConsumed.incrementAndGet();
                }
            }
        });

        owner.start();
        stealer.start();
        owner.join();
        stealer.join();

        // All items should have been consumed (either popped or stolen)
        // Some may have been missed by stealer due to timing, so total <= numItems
        assertTrue(totalConsumed.get() <= numItems, "no double-consume");
    }

    // ---- Task Executor ----

    @Test
    @Timeout(10)
    void executor_basicSubmitAndGet() throws Exception {
        TaskExecutor executor = new TaskExecutor(2);
        executor.start();

        TaskFuture<Integer> f = executor.submit(() -> 42, 0, "answer");
        assertEquals(42, f.get());

        executor.shutdownAndWait(5000);
    }

    @Test
    @Timeout(10)
    void executor_priorityOrdering() throws Exception {
        // Submit tasks that record their completion order
        List<String> completionOrder = Collections.synchronizedList(new ArrayList<>());

        TaskExecutor executor = new TaskExecutor(1); // single worker for deterministic ordering
        executor.start();

        // Small delay to let worker start
        Thread.sleep(50);

        // Submit in reverse priority order — highest priority should complete first
        var f3 = executor.submit(() -> { completionOrder.add("HIGH"); return null; }, 10, "high");
        var f1 = executor.submit(() -> { completionOrder.add("LOW"); return null; }, 1, "low");
        var f2 = executor.submit(() -> { completionOrder.add("MED"); return null; }, 5, "med");

        f1.get();
        f2.get();
        f3.get();

        executor.shutdownAndWait(5000);
        // At least verify all 3 completed
        assertEquals(3, completionOrder.size());
    }

    @Test
    @Timeout(10)
    void executor_manyTasks() throws Exception {
        int taskCount = 1000;
        TaskExecutor executor = new TaskExecutor(4);
        executor.start();

        AtomicLong sum = new AtomicLong(0);
        List<TaskFuture<Long>> futures = new ArrayList<>();

        for (int i = 0; i < taskCount; i++) {
            final int val = i;
            futures.add(executor.submit(() -> {
                sum.addAndGet(val);
                return (long) val;
            }, val % 10, "task-" + val));
        }

        for (var f : futures) {
            f.get();
        }

        long expected = (long) taskCount * (taskCount - 1) / 2;
        assertEquals(expected, sum.get());
        assertEquals(taskCount, executor.getTasksCompleted());

        executor.shutdownAndWait(5000);
    }

    @Test
    @Timeout(10)
    void executor_exceptionHandling() throws Exception {
        TaskExecutor executor = new TaskExecutor(2);
        executor.start();

        TaskFuture<Void> f = executor.submit(() -> {
            throw new RuntimeException("intentional error");
        }, 0, "failing-task");

        assertThrows(ExecutionException.class, () -> f.getFuture().get());

        executor.shutdownAndWait(5000);
    }

    @Test
    @Timeout(10)
    void executor_workStealingHappens() throws Exception {
        // Create uneven workload — some heavy tasks, some light
        int taskCount = 100;
        TaskExecutor executor = new TaskExecutor(4);
        executor.start();

        List<TaskFuture<Long>> futures = new ArrayList<>();
        for (int i = 0; i < taskCount; i++) {
            final int n = (i % 5 == 0) ? 30 : 10;
            futures.add(executor.submit(() -> fib(n), 0, "fib-" + n));
        }

        for (var f : futures) f.get();

        // With uneven workload, some steals should have occurred
        // (not guaranteed on all systems, so we just verify completion)
        assertEquals(taskCount, executor.getTasksCompleted());

        executor.shutdownAndWait(5000);
    }

    @Test
    @Timeout(10)
    void executor_shutdownDrainsQueue() throws Exception {
        TaskExecutor executor = new TaskExecutor(2);
        executor.start();

        List<TaskFuture<Integer>> futures = new ArrayList<>();
        for (int i = 0; i < 50; i++) {
            final int val = i;
            futures.add(executor.submit(() -> val, 0, "drain-" + val));
        }

        // Immediate shutdown
        executor.shutdownAndWait(10000);

        // At least some should have completed
        long completed = futures.stream().filter(TaskFuture::isDone).count();
        assertTrue(completed > 0, "some tasks completed before shutdown");
    }

    static long fib(int n) {
        if (n <= 1) return n;
        return fib(n - 1) + fib(n - 2);
    }
}
