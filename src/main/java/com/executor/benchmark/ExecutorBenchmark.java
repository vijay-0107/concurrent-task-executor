package com.executor.benchmark;

import com.executor.core.TaskExecutor;
import com.executor.queue.LockFreePriorityQueue;
import com.executor.task.PrioritizedTask;
import org.openjdk.jmh.annotations.*;
import org.openjdk.jmh.infra.Blackhole;

import java.util.ArrayList;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * JMH benchmarks for the concurrent task executor.
 * Run with: java -jar target/benchmarks.jar
 */
@State(Scope.Benchmark)
@OutputTimeUnit(TimeUnit.MICROSECONDS)
@BenchmarkMode(Mode.Throughput)
@Fork(1)
@Warmup(iterations = 3, time = 2)
@Measurement(iterations = 5, time = 3)
public class ExecutorBenchmark {

    private static final int CORES = Runtime.getRuntime().availableProcessors();

    // --- Lock-Free Priority Queue ---

    @Benchmark
    @Group("priorityQueue")
    @GroupThreads(2)
    public void pq_offer(Blackhole bh) {
        LockFreePriorityQueue q = new LockFreePriorityQueue();
        AtomicLong seq = new AtomicLong(0);
        q.offer(new PrioritizedTask<>(5, () -> null, seq.incrementAndGet(), "bench"));
        bh.consume(q.poll());
    }

    // --- TaskExecutor throughput ---

    @State(Scope.Benchmark)
    public static class ExecutorState {
        TaskExecutor executor;

        @Setup(Level.Trial)
        public void setup() {
            executor = new TaskExecutor(CORES);
            executor.start();
        }

        @TearDown(Level.Trial)
        public void teardown() throws InterruptedException {
            executor.shutdownAndWait(10000);
        }
    }

    @Benchmark
    public void executor_submitAndComplete(ExecutorState state, Blackhole bh) throws Exception {
        var f = state.executor.submit(() -> 42, 0, "bench");
        bh.consume(f.get());
    }

    // --- Comparison: our executor vs ForkJoinPool ---

    @State(Scope.Benchmark)
    public static class FJPState {
        ForkJoinPool pool;

        @Setup(Level.Trial)
        public void setup() {
            pool = new ForkJoinPool(CORES);
        }

        @TearDown(Level.Trial)
        public void teardown() {
            pool.shutdown();
        }
    }

    @Benchmark
    public void fjp_submitAndComplete(FJPState state, Blackhole bh) throws Exception {
        var f = state.pool.submit(() -> 42);
        bh.consume(f.get());
    }

    // --- Batch submission benchmark ---

    @Benchmark
    @OperationsPerInvocation(100)
    public void executor_batchSubmit(ExecutorState state, Blackhole bh) throws Exception {
        var futures = new ArrayList<com.executor.task.TaskFuture<Integer>>(100);
        for (int i = 0; i < 100; i++) {
            futures.add(state.executor.submit(() -> 42, i % 10, "batch"));
        }
        for (var f : futures) bh.consume(f.get());
    }

    @Benchmark
    @OperationsPerInvocation(100)
    public void fjp_batchSubmit(FJPState state, Blackhole bh) throws Exception {
        var futures = new ArrayList<Future<Integer>>(100);
        for (int i = 0; i < 100; i++) {
            futures.add(state.pool.submit(() -> 42));
        }
        for (var f : futures) bh.consume(f.get());
    }

    public static void main(String[] args) throws Exception {
        org.openjdk.jmh.Main.main(args);
    }
}
