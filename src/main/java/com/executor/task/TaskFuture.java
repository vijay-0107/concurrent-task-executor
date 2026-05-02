package com.executor.task;

import java.util.concurrent.CompletableFuture;

/**
 * A handle to a submitted task's result, wrapping CompletableFuture.
 */
public final class TaskFuture<V> {

    private final CompletableFuture<V> future;
    private final PrioritizedTask<V> task;

    public TaskFuture(CompletableFuture<V> future, PrioritizedTask<V> task) {
        this.future = future;
        this.task = task;
    }

    public CompletableFuture<V> getFuture() { return future; }
    public PrioritizedTask<V> getTask() { return task; }

    public V get() throws Exception {
        return future.get();
    }

    public V getNow(V defaultValue) {
        return future.getNow(defaultValue);
    }

    public boolean isDone() { return future.isDone(); }
    public boolean cancel() { return future.cancel(true); }
}
