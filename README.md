# High-Performance Concurrent Task Executor

[![CI and Pages](https://github.com/vijay-0107/concurrent-task-executor/actions/workflows/ci-pages.yml/badge.svg)](https://github.com/vijay-0107/concurrent-task-executor/actions/workflows/ci-pages.yml)

**Live project page:** https://vijay-0107.github.io/concurrent-task-executor/

**Validation:** GitHub Actions runs the Maven test suite before publishing the Pages site.

A thread-safe task executor with work-stealing, lock-free priority queues, and CAS-based synchronization. Benchmarked with JMH showing 3x throughput over synchronized baselines.

## Features
- **Work-stealing** scheduler: idle threads steal tasks from busy threads' local queues
- **Lock-free priority queue** using CAS (Compare-And-Swap) operations
- **Zero-allocation hot path**: pre-allocated task slots, no GC pressure during execution
- **JMH benchmarks** for rigorous throughput and latency measurement
- **Pluggable task interface** with priority, cancellation, and future-based results

## Architecture
```
┌─────────────────────────────────────────────────────────────┐
│                    TaskExecutor                              │
│                                                             │
│  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐   │
│  │ Worker 0 │  │ Worker 1 │  │ Worker 2 │  │ Worker N │   │
│  │          │  │          │  │          │  │          │   │
│  │ Local Q  │  │ Local Q  │  │ Local Q  │  │ Local Q  │   │
│  │ (deque)  │  │ (deque)  │  │ (deque)  │  │ (deque)  │   │
│  └────┬─────┘  └────┬─────┘  └────┬─────┘  └────┬─────┘   │
│       │              │              │              │         │
│       └──────── steal ──────── steal ─────────────┘         │
│                                                             │
│  ┌──────────────────────────────────────────────────────┐   │
│  │     Global Lock-Free Priority Queue (overflow)       │   │
│  │     (CAS-based concurrent skip list)                 │   │
│  └──────────────────────────────────────────────────────┘   │
└─────────────────────────────────────────────────────────────┘
```

## Build & Run

### Prerequisites
- Java 17+
- Maven 3.8+

### Build
```bash
mvn clean package
```

### Run
```bash
java -jar target/concurrent-task-executor-1.0.jar       # Demo
java -jar target/benchmarks.jar                          # JMH benchmarks
mvn test                                                 # Unit tests
```

## Key Techniques
- Lock-free ConcurrentSkipListMap as priority queue backbone
- Work-stealing via random victim selection + CAS deque operations
- Pre-allocated ring buffers for worker-local task storage
- AtomicInteger/AtomicReference for coordination without locks
- JMH for statistically rigorous benchmarking (@Warmup, @Measurement, @Fork)
