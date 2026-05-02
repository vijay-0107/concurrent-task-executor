package com.executor.task;

import java.util.concurrent.Callable;

/**
 * A prioritized task that can be submitted to the executor.
 * Higher priority values are executed first.
 */
public final class PrioritizedTask<V> implements Comparable<PrioritizedTask<?>> {

    private final int priority;
    private final Callable<V> callable;
    private final long sequenceNumber; // tie-breaker for FIFO within same priority
    private final String name;

    public PrioritizedTask(int priority, Callable<V> callable, long sequenceNumber, String name) {
        this.priority = priority;
        this.callable = callable;
        this.sequenceNumber = sequenceNumber;
        this.name = name;
    }

    public int getPriority() { return priority; }
    public Callable<V> getCallable() { return callable; }
    public long getSequenceNumber() { return sequenceNumber; }
    public String getName() { return name; }

    /**
     * Higher priority first. On tie, lower sequence number first (FIFO).
     */
    @Override
    public int compareTo(PrioritizedTask<?> other) {
        int cmp = Integer.compare(other.priority, this.priority); // descending
        if (cmp != 0) return cmp;
        return Long.compare(this.sequenceNumber, other.sequenceNumber); // ascending
    }

    @Override
    public String toString() {
        return "Task[" + name + ", pri=" + priority + ", seq=" + sequenceNumber + "]";
    }
}
