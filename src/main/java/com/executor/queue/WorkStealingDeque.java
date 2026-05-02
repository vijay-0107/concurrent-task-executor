package com.executor.queue;

import com.executor.task.PrioritizedTask;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReferenceArray;

/**
 * Lock-free work-stealing deque (double-ended queue).
 * Owner pushes/pops from the bottom (LIFO), thieves steal from the top (FIFO).
 * Based on the Chase-Lev work-stealing deque algorithm.
 *
 * Uses CAS for the steal (top) end and relaxed operations for the
 * owner (bottom) end since only one thread pushes/pops.
 */
public class WorkStealingDeque {

    private static final int DEFAULT_CAPACITY = 4096;

    private volatile AtomicReferenceArray<PrioritizedTask<?>> buffer;
    private final AtomicInteger top = new AtomicInteger(0);    // steal end
    private final AtomicInteger bottom = new AtomicInteger(0); // owner end
    private volatile int capacity;

    public WorkStealingDeque() {
        this(DEFAULT_CAPACITY);
    }

    public WorkStealingDeque(int capacity) {
        // Round up to power of 2
        capacity = Integer.highestOneBit(capacity - 1) << 1;
        this.capacity = capacity;
        this.buffer = new AtomicReferenceArray<>(capacity);
    }

    /**
     * Push a task onto the bottom (owner only, single-threaded).
     */
    public void push(PrioritizedTask<?> task) {
        int b = bottom.get();
        int t = top.get();

        if (b - t >= capacity - 1) {
            // Queue full — grow (simplified: reject for now)
            throw new IllegalStateException("WorkStealingDeque full (capacity=" + capacity + ")");
        }

        buffer.set(b & (capacity - 1), task);
        bottom.set(b + 1); // Release store — makes task visible to stealers
    }

    /**
     * Pop a task from the bottom (owner only, single-threaded).
     * Returns null if empty.
     */
    public PrioritizedTask<?> pop() {
        int b = bottom.get() - 1;
        bottom.set(b);

        int t = top.get();
        if (t <= b) {
            // Non-empty
            PrioritizedTask<?> task = buffer.get(b & (capacity - 1));
            if (t < b) {
                return task; // More than one element — no race
            }
            // Last element — race with steal
            if (!top.compareAndSet(t, t + 1)) {
                // Lost race to stealer
                bottom.set(t + 1);
                return null;
            }
            bottom.set(t + 1);
            return task;
        } else {
            // Empty
            bottom.set(t);
            return null;
        }
    }

    /**
     * Steal a task from the top (called by other worker threads).
     * Returns null if empty or contended.
     */
    public PrioritizedTask<?> steal() {
        int t = top.get();
        int b = bottom.get();

        if (t >= b) {
            return null; // Empty
        }

        PrioritizedTask<?> task = buffer.get(t & (capacity - 1));
        if (!top.compareAndSet(t, t + 1)) {
            return null; // CAS failed — another stealer won
        }
        return task;
    }

    public int size() {
        int b = bottom.get();
        int t = top.get();
        return Math.max(0, b - t);
    }

    public boolean isEmpty() {
        return size() == 0;
    }
}
