package com.executor.queue;

import com.executor.task.PrioritizedTask;

import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lock-free priority queue backed by ConcurrentSkipListMap.
 * Provides O(log n) insert and O(log n) poll-min operations without locks.
 * Uses CAS-based operations internally via the skip list.
 */
public class LockFreePriorityQueue {

    // ConcurrentSkipListMap uses CAS internally — fully lock-free
    // Key = PrioritizedTask (uses natural ordering: highest priority, then FIFO)
    private final ConcurrentSkipListMap<PrioritizedTask<?>, Boolean> map =
            new ConcurrentSkipListMap<>();

    private final AtomicLong size = new AtomicLong(0);

    /**
     * Insert a task (lock-free via CAS in skip list).
     */
    public void offer(PrioritizedTask<?> task) {
        map.put(task, Boolean.TRUE);
        size.incrementAndGet();
    }

    /**
     * Remove and return the highest-priority task.
     * Returns null if empty. Lock-free via pollFirstEntry.
     */
    public PrioritizedTask<?> poll() {
        var entry = map.pollFirstEntry();
        if (entry != null) {
            size.decrementAndGet();
            return entry.getKey();
        }
        return null;
    }

    /**
     * Peek at the highest-priority task without removing.
     */
    public PrioritizedTask<?> peek() {
        var entry = map.firstEntry();
        return entry != null ? entry.getKey() : null;
    }

    public boolean isEmpty() {
        return map.isEmpty();
    }

    public long size() {
        return size.get();
    }
}
