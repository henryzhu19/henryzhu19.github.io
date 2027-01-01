---
title: "MySQL 并行复制核心机制的 Java 实现"
date: 2026-12-12T20:26:00+08:00
lastmod: 2026-12-12T20:26:00+08:00
draft: false
categories: ["CDC"]
tags: ["mysql-binlog-connector-java", "MySQL", "并行复制", "源码"]
series: ["mysql-binlog-connector-java 源码解析"]
order: 6
ShowToc: false
---
> 代码版本：v0.31.0（commit `64f9a9a`）  
> 记录时间：2026-12-06  
> 相关文档：[complete-guide.md](/posts/cdc/mysql-binlog-connector-complete-guide/) 的 3.5.5 节。  
> Java 代码位于 `docs/examples/`，可独立编译运行（Java 8+），不依赖 `mysql-binlog-connector-java` 的运行时类。

## 目录

1. [总览](#1-总览)
2. [CommitOrderManager：提交排序闸门](#2-commitordermanager提交排序闸门)
3. [LogicalClockScheduler：last_committed 调度](#3-logicalclockschedulerlast_committed-调度)
4. [WriteSetDependencyTracker：WRITESET 依赖计算](#4-writesetdependencytrackerwriteset-依赖计算)
5. [组合运行](#5-组合运行)
6. [与 MySQL 的差异与简化](#6-与-mysql-的差异与简化)
7. [源码文件索引](#7-源码文件索引)

---

## 1. 总览

三个类分别对应 MySQL MTS 中三个不同层次的问题：

| 组件 | 解决的问题 | 输入 | 输出 |
|---|---|---|---|
| `WriteSetDependencyTracker` | 事务之间依赖谁 | 事务修改行/唯一键的 hash | `last_committed`、`sequence_number` |
| `LogicalClockScheduler` | 哪些事务可以并行 apply | `last_committed`、`sequence_number` | 并行 worker 的执行结果 |
| `CommitOrderManager` | 并行 apply 后按什么顺序提交 | 事务注册顺序 | 严格按序提交 |

```mermaid
flowchart LR
    A["Binlog Reader<br/>单线程顺序读"] --> B["WriteSetDependencyTracker<br/>计算 last_committed"]
    B -->|"last_committed / sequence_number"| C["LogicalClockScheduler<br/>依赖满足后派给 worker"]
    C --> D1["Worker 1 apply"]
    C --> D2["Worker 2 apply"]
    C --> D3["Worker 3 apply"]
    D1 --> E["CommitOrderManager<br/>按 sequence 提交"]
    D2 --> E
    D3 --> E
    E --> F["下游 / 存储"]
```

关键思想：

- **apply 并行**：`LogicalClockScheduler` 只要求依赖事务已经 apply 完成，不要求它们已经提交；
- **commit 串行**：`CommitOrderManager` 保证提交顺序与 relay log 一致；
- **两套水位线**：apply 水位线 `completedUpTo` 与 commit 水位线 `lastFinishedSequence` 相互独立。

---

## 2. CommitOrderManager：提交排序闸门

对应 MySQL 的 `Commit_order_manager`（`sql/rpl_replica_commit_order_manager.cc`）。

### 2.1 为什么普通锁不够

`ReentrantLock` / `synchronized` 只能保证「同一时刻只有一个事务提交」，不能保证「按 relay log 顺序提交」。worker 的完成顺序是乱序的：

```text
T2 先完成 → 先抢到锁 → 先提交
T1 后完成 → 后提交
```

MySQL 的解决方式是 **提交队列 + 提交序号**：每个事务登记一个 ticket，只有队头才允许提交，提交完成后唤醒下一个。

### 2.2 工作流程

```mermaid
sequenceDiagram
    autonumber
    participant C as Coordinator
    participant W1 as Worker 1 (T1)
    participant W2 as Worker 2 (T2)
    participant W3 as Worker 3 (T3)
    participant CM as CommitOrderManager

    C->>CM: registerTrx(W1, T1) → seq=1
    C->>CM: registerTrx(W2, T2) → seq=2
    C->>CM: registerTrx(W3, T3) → seq=3
    W1->>W1: apply T1
    W2->>W2: apply T2（可能先完成）
    W3->>W3: apply T3（可能先完成）
    W2->>CM: waitForItsTurn(W2) → 不是队头，等待
    W3->>CM: waitForItsTurn(W3) → 不是队头，等待
    W1->>CM: waitForItsTurn(W1) → 队头，获得提交权
    W1->>CM: finishOne(W1)
    CM-->>W2: 唤醒 W2
    W2->>CM: 提交 + finishOne(W2)
    CM-->>W3: 唤醒 W3
    W3->>CM: 提交 + finishOne(W3)
```

worker 状态：

```mermaid
stateDiagram-v2
    [*] --> REGISTERED
    REGISTERED --> FINISHED_APPLYING: apply 完成
    FINISHED_APPLYING --> COMMITTING: 已经是队头
    FINISHED_APPLYING --> REQUESTED_GRANT: 不是队头
    REQUESTED_GRANT --> COMMITTING: 前序 finishOne 唤醒
    COMMITTING --> DONE: 提交/回滚 + finishOne
    DONE --> [*]
```

### 2.3 关键代码

```java
// register_trx：分配 ticket 并进入提交队列
node.commitSequenceNr = commitSequenceGenerator.getAndIncrement();
commitQueue.addLast(workerId);

// wait_for_its_turn：不是队头就等待
while (!isHead(workerId)) {
    node.stage = WorkerStage.REQUESTED_GRANT;
    node.turn.await();
}

// finish_one：释放队头并唤醒下一个
commitQueue.removeFirst();
lastFinishedSequence = node.commitSequenceNr;
if (next.stage == WorkerStage.REQUESTED_GRANT ||
    next.stage == WorkerStage.FINISHED_APPLYING) {
    next.turn.signal();
}
```

注意：

- `waitForItsTurn` 校验提交序号连续：`commitSequenceNr == lastFinishedSequence + 1`；
- 回滚也必须调用 `finishOne`，否则队列头永远不释放；
- 建议在单独的 commit 线程执行提交，避免慢提交阻塞 worker。

### 2.4 完整代码

```java
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Java translation of the core logic of MySQL's replica-side
 * {@code Commit_order_manager} (sql/rpl_replica_commit_order_manager.cc).
 *
 * <p>Scope: this class implements only the commit-order gate. It does not
 * implement the coordinator's LOGICAL_CLOCK dependency scheduling, and it does
 * not model the binlog flush / sync / commit stages. In MySQL the gate is
 * entered before the BINLOG_FLUSH_STAGE; here it is entered before the
 * simulated commit.
 *
 * <p>MySQL counterparts:
 * <ul>
 *   <li>{@code register_trx}          -&gt; {@link #registerTrx(int, long)}</li>
 *   <li>{@code wait_for_its_turn}     -&gt; {@link #waitForItsTurn(int)}</li>
 *   <li>{@code finish_one}            -&gt; {@link #finishOne(int)}</li>
 *   <li>{@code m_commit_queue}        -&gt; {@link #commitQueue}</li>
 *   <li>{@code m_commit_sequence_generator} -&gt; {@link #commitSequenceGenerator}</li>
 * </ul>
 *
 * <p>Like MySQL, a worker may apply a transaction before earlier transactions
 * have committed, but it may not commit until it reaches the head of the
 * commit queue. A rollback must also call {@link #finishOne(int)}, otherwise
 * the queue head would stay occupied forever.
 */
public final class CommitOrderManager {

    /** Mirrors the worker stages used by the commit-order queue. */
    public enum WorkerStage {
        /** Transaction dispatched; worker is still applying events. */
        REGISTERED,
        /** Apply finished, but the worker has not requested the commit turn yet. */
        FINISHED_APPLYING,
        /** Waiting for its turn to commit. */
        REQUESTED_GRANT,
        /** Owns the commit turn. */
        COMMITTING,
        /** No transaction currently registered for this worker. */
        DONE
    }

    private static final class WorkerNode {
        WorkerStage stage = WorkerStage.DONE;
        long commitSequenceNr = -1;
        long transactionId = -1;
        final Condition turn;

        WorkerNode(ReentrantLock lock) {
            this.turn = lock.newCondition();
        }
    }

    private final ReentrantLock lock = new ReentrantLock();
    private final WorkerNode[] workers;
    private final Deque<Integer> commitQueue = new ArrayDeque<Integer>();
    private final AtomicLong commitSequenceGenerator = new AtomicLong(0);
    private long lastFinishedSequence = -1;

    public CommitOrderManager(int workerCount) {
        if (workerCount <= 0) {
            throw new IllegalArgumentException("workerCount must be > 0");
        }
        this.workers = new WorkerNode[workerCount];
        for (int i = 0; i < workerCount; i++) {
            this.workers[i] = new WorkerNode(lock);
        }
    }

    /**
     * MySQL {@code Commit_order_manager::register_trx}.
     *
     * <p>Called by the coordinator when a transaction is assigned to a worker.
     * The order of these calls defines the target commit order.
     *
     * @return the commit sequence number (ticket) assigned to the transaction
     */
    public long registerTrx(int workerId, long transactionId) {
        lock.lock();
        try {
            WorkerNode node = node(workerId);
            if (node.stage != WorkerStage.DONE) {
                throw new IllegalStateException(
                    "worker " + workerId + " already has a registered transaction");
            }
            node.stage = WorkerStage.REGISTERED;
            node.transactionId = transactionId;
            node.commitSequenceNr = commitSequenceGenerator.getAndIncrement();
            commitQueue.addLast(workerId);
            return node.commitSequenceNr;
        } finally {
            lock.unlock();
        }
    }

    /**
     * MySQL {@code Commit_order_manager::wait_for_its_turn}.
     *
     * <p>Called by a worker after it has applied the whole transaction and
     * before it enters commit. If the worker is not at the head of the commit
     * queue, it waits until the workers ahead of it have finished.
     *
     * <p>The loop predicate is checked while holding the lock, so a signal from
     * {@link #finishOne(int)} cannot be lost.
     */
    public void waitForItsTurn(int workerId) throws InterruptedException {
        lock.lock();
        try {
            WorkerNode node = node(workerId);
            if (node.stage != WorkerStage.REGISTERED &&
                node.stage != WorkerStage.FINISHED_APPLYING) {
                throw new IllegalStateException(
                    "worker " + workerId + " is not ready to commit: " + node.stage);
            }
            node.stage = WorkerStage.FINISHED_APPLYING;

            while (!isHead(workerId)) {
                node.stage = WorkerStage.REQUESTED_GRANT;
                node.turn.await();
            }

            // The head of the queue must also be the next commit-sequence
            // number. A mismatch would mean the queue and tickets diverged.
            if (node.commitSequenceNr != lastFinishedSequence + 1) {
                throw new IllegalStateException(
                    "commit sequence gap: expected " + (lastFinishedSequence + 1) +
                    " but got " + node.commitSequenceNr);
            }
            node.stage = WorkerStage.COMMITTING;
        } finally {
            lock.unlock();
        }
    }

    /**
     * MySQL {@code Commit_order_manager::finish_one}.
     *
     * <p>Must be called exactly once for every registered transaction after
     * commit or rollback. It releases the queue head and wakes the next worker
     * if that worker is already waiting.
     *
     * <p>A rollback must also call this method; otherwise the commit queue
     * would stall forever.
     */
    public void finishOne(int workerId) {
        lock.lock();
        try {
            WorkerNode node = node(workerId);
            if (node.stage != WorkerStage.COMMITTING) {
                throw new IllegalStateException(
                    "worker " + workerId + " does not own the commit turn: " + node.stage);
            }
            Integer head = commitQueue.peekFirst();
            if (head == null || head.intValue() != workerId) {
                throw new IllegalStateException(
                    "worker " + workerId + " is not at the commit-queue head: " + head);
            }

            commitQueue.removeFirst();
            node.stage = WorkerStage.DONE;
            node.transactionId = -1;
            lastFinishedSequence = node.commitSequenceNr;

            Integer nextId = commitQueue.peekFirst();
            if (nextId != null) {
                WorkerNode next = workers[nextId];
                // If the next worker is still applying, it will see itself at
                // the head when it later calls waitForItsTurn. If it is already
                // waiting, wake it now.
                if (next.stage == WorkerStage.REQUESTED_GRANT ||
                    next.stage == WorkerStage.FINISHED_APPLYING) {
                    next.turn.signal();
                }
            }
        } finally {
            lock.unlock();
        }
    }

    public WorkerStage stageOf(int workerId) {
        lock.lock();
        try {
            return node(workerId).stage;
        } finally {
            lock.unlock();
        }
    }

    public int headWorker() {
        lock.lock();
        try {
            Integer head = commitQueue.peekFirst();
            return head == null ? -1 : head.intValue();
        } finally {
            lock.unlock();
        }
    }

    private boolean isHead(int workerId) {
        Integer head = commitQueue.peekFirst();
        return head != null && head.intValue() == workerId;
    }

    private WorkerNode node(int workerId) {
        if (workerId < 0 || workerId >= workers.length) {
            throw new IllegalArgumentException("invalid worker id: " + workerId);
        }
        return workers[workerId];
    }
}
```

### 2.5 Demo 与输出

```java
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

/**
 * Demonstrates the commit-order gate with three workers.
 *
 * <p>Transactions are registered in relay-log order T1, T2, T3, but the later
 * workers finish applying first. The output shows T3/T2 waiting and the commit
 * order still being T1 -> T2 -> T3.
 */
public final class CommitOrderManagerDemo {

    public static void main(String[] args) throws Exception {
        final int workerCount = 3;
        final CommitOrderManager manager = new CommitOrderManager(workerCount);
        final ExecutorService pool = Executors.newFixedThreadPool(workerCount, new ThreadFactory() {
            private int index = 0;

            @Override
            public Thread newThread(Runnable runnable) {
                return new Thread(runnable, "worker-" + (++index));
            }
        });
        final CountDownLatch done = new CountDownLatch(workerCount);

        try {
            // Coordinator dispatches T1, T2, T3 in relay-log order.
            for (int i = 0; i < workerCount; i++) {
                final int workerId = i;
                final long transactionId = 100 + i;
                final long sequence = manager.registerTrx(workerId, transactionId);
                log("coordinator registers T" + transactionId +
                    " on worker " + workerId + ", seq=" + sequence);

                pool.submit(new Runnable() {
                    @Override
                    public void run() {
                        try {
                            // Later transactions finish applying earlier.
                            long applyMillis = (workerCount - workerId) * 300L;
                            log("T" + transactionId + " apply start (" + applyMillis + " ms)");
                            Thread.sleep(applyMillis);

                            log("T" + transactionId + " apply done; waiting for commit turn, head=" +
                                manager.headWorker() + " (" + manager.stageOf(workerId) + ")");
                            manager.waitForItsTurn(workerId);

                            log("T" + transactionId + " COMMIT start");
                            Thread.sleep(100); // simulate commit latency
                            log("T" + transactionId + " COMMIT done; releasing commit turn");
                            manager.finishOne(workerId);
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            done.countDown();
                        }
                    }
                });
            }

            done.await(10, TimeUnit.SECONDS);
        } finally {
            pool.shutdownNow();
        }
    }

    private static void log(String message) {
        System.out.println(Thread.currentThread().getName() + " | " + message);
    }
}
```

运行输出（线程调度可能略有差异，但提交顺序固定为 T100 → T101 → T102）：

```text
main | coordinator registers T100 on worker 0, seq=0
main | coordinator registers T101 on worker 1, seq=1
main | coordinator registers T102 on worker 2, seq=2
worker-2 | T101 apply start (600 ms)
worker-1 | T100 apply start (900 ms)
worker-3 | T102 apply start (300 ms)
worker-3 | T102 apply done; waiting for commit turn, head=0 (REGISTERED)
worker-2 | T101 apply done; waiting for commit turn, head=0 (REGISTERED)
worker-1 | T100 apply done; waiting for commit turn, head=0 (REGISTERED)
worker-1 | T100 COMMIT start
worker-1 | T100 COMMIT done; releasing commit turn
worker-2 | T101 COMMIT start
worker-2 | T101 COMMIT done; releasing commit turn
worker-3 | T102 COMMIT start
worker-3 | T102 COMMIT done; releasing commit turn
```

---

## 3. LogicalClockScheduler：last_committed 调度

对应 MySQL 从库 coordinator 在 `LOGICAL_CLOCK` 模式下的调度规则。

### 3.1 调度规则

事务带两个字段：

| 字段 | 含义 |
|---|---|
| `sequence_number` | binlog 中单调递增的序号，从 1 开始 |
| `last_committed` | 该事务依赖的最后一个事务序号；0 表示无依赖 |

规则：

> 事务可以开始 apply，当且仅当所有 `sequence_number <= last_committed` 的事务都已经 **apply 完成**。

- `last_committed` 相同的事务属于同一组，可以并行；
- 依赖只要求 apply 完成，不要求提交完成；
- 提交顺序由 `CommitOrderManager` 另行保证。

### 3.2 调度流程

```mermaid
flowchart TD
    A["reader 提交事务 tx"] --> B{"tx.lastCommitted <= completedUpTo ?"}
    B -->|否| C["等待 dependencyChanged"]
    C --> B
    B -->|是| D["获取空闲 worker"]
    D --> E["CommitOrderManager.registerTrx"]
    E --> F["worker apply"]
    F --> G["markApplied(seq)<br/>推进 completedUpTo"]
    G --> H["waitForItsTurn(workerId)"]
    H --> I["commit"]
    I --> J["finishOne + 归还 worker"]
```

两套水位线：

```text
apply 水位线 completedUpTo       → 决定下一个事务能否开始 apply
commit 水位线 lastFinishedSequence → 决定哪个事务可以提交
```

关键点：`markApplied(seq)` 必须在 `waitForItsTurn` **之前**调用。否则前序事务卡在提交队列时，依赖它的事务永远无法被调度，形成死锁。

### 3.3 关键代码

```java
// 依赖等待
while (lastCommitted > completedUpTo) {
    dependencyChanged.await();
}

// 连续 apply 水位线
applied.add(sequenceNumber);
while (applied.remove(completedUpTo + 1)) {
    completedUpTo++;
}
dependencyChanged.signalAll();
```

### 3.4 完整代码

```java
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Java translation of the coordinator-side LOGICAL_CLOCK scheduling rule.
 *
 * <p>Each transaction carries the pair written by the source into the binlog:
 * <ul>
 *   <li>{@code sequenceNumber}: monotonically increasing transaction number
 *       (starts at 1);</li>
 *   <li>{@code lastCommitted}: the sequence number of the last transaction
 *       this transaction depends on. Transactions with the same
 *       {@code lastCommitted} are independent and may run in parallel.</li>
 * </ul>
 *
 * <p>Scheduling rule: a transaction may start applying when all transactions
 * with sequence number &lt;= {@code lastCommitted} have finished applying.
 * This is tracked by a contiguous applied low-water mark, not by commit
 * completion. Commit order is enforced separately by
 * {@link CommitOrderManager}, so the overall pipeline is:
 *
 * <pre>
 *   apply in parallel (LOGICAL_CLOCK groups) -> commit in relay-log order
 * </pre>
 *
 * <p>This class models only the scheduling and in-process pipeline. It does
 * not parse GTID events; the caller supplies the last_committed /
 * sequence_number pair.
 */
public final class LogicalClockScheduler {

    public static final class Transaction {
        final long id;
        final long lastCommitted;
        final long sequenceNumber;
        final long applyMillis;
        final long commitMillis;

        public Transaction(long id, long lastCommitted, long sequenceNumber,
                           long applyMillis, long commitMillis) {
            if (sequenceNumber <= 0) {
                throw new IllegalArgumentException("sequenceNumber must start at 1");
            }
            if (lastCommitted < 0 || lastCommitted >= sequenceNumber) {
                throw new IllegalArgumentException(
                    "lastCommitted must satisfy 0 <= lastCommitted < sequenceNumber");
            }
            this.id = id;
            this.lastCommitted = lastCommitted;
            this.sequenceNumber = sequenceNumber;
            this.applyMillis = applyMillis;
            this.commitMillis = commitMillis;
        }
    }

    private final CommitOrderManager commitOrderManager;
    private final ExecutorService workerPool;
    private final BlockingQueue<Integer> idleWorkers;
    private final ReentrantLock lock = new ReentrantLock();
    private final Condition dependencyChanged = lock.newCondition();
    private final Set<Long> applied = new HashSet<Long>();
    private long completedUpTo = 0;
    private final CountDownLatch completed;
    private volatile Throwable failure;

    public LogicalClockScheduler(int workerCount, int transactionCount) {
        if (workerCount <= 0) {
            throw new IllegalArgumentException("workerCount must be > 0");
        }
        this.commitOrderManager = new CommitOrderManager(workerCount);
        this.idleWorkers = new ArrayBlockingQueue<Integer>(workerCount);
        for (int i = 0; i < workerCount; i++) {
            idleWorkers.add(i);
        }
        this.completed = new CountDownLatch(transactionCount);
        this.workerPool = Executors.newFixedThreadPool(workerCount, new ThreadFactory() {
            private int index = 0;

            @Override
            public Thread newThread(Runnable runnable) {
                return new Thread(runnable, "apply-" + (++index));
            }
        });
    }

    /**
     * Called by the single relay-log reader/coordinator thread, in relay-log
     * order. It blocks until the transaction's dependencies have been applied
     * and a worker slot is free, providing natural backpressure.
     */
    public void submit(Transaction tx) throws InterruptedException {
        awaitDependencies(tx.lastCommitted);

        final int workerId = idleWorkers.take();
        commitOrderManager.registerTrx(workerId, tx.id);
        workerPool.submit(new Runnable() {
            @Override
            public void run() {
                runWorker(workerId, tx);
            }
        });
    }

    /**
     * Waits until {@code lastCommitted <= completedUpTo}, i.e. all sequence
     * numbers up to lastCommitted have finished applying.
     */
    private void awaitDependencies(long lastCommitted) throws InterruptedException {
        lock.lock();
        try {
            while (lastCommitted > completedUpTo) {
                dependencyChanged.await();
            }
        } finally {
            lock.unlock();
        }
    }

    /**
     * Marks a transaction's apply phase as done and advances the contiguous
     * low-water mark. This must happen before the worker waits for its commit
     * turn, otherwise dependencies would never become schedulable while the
     * commit gate is blocked.
     */
    private void markApplied(long sequenceNumber) {
        lock.lock();
        try {
            applied.add(sequenceNumber);
            while (applied.remove(completedUpTo + 1)) {
                completedUpTo++;
            }
            dependencyChanged.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private void runWorker(int workerId, Transaction tx) {
        try {
            log("T" + tx.id + " apply start on slot " + workerId +
                " (last_committed=" + tx.lastCommitted + ", seq=" + tx.sequenceNumber + ")");
            Thread.sleep(tx.applyMillis);

            markApplied(tx.sequenceNumber);
            log("T" + tx.id + " apply done; completedUpTo=" + completedUpTo() +
                "; awaiting commit turn (head=" + commitOrderManager.headWorker() + ")");

            commitOrderManager.waitForItsTurn(workerId);
            log("T" + tx.id + " COMMIT start");
            Thread.sleep(tx.commitMillis);
            log("T" + tx.id + " COMMIT done; releasing commit turn");
            commitOrderManager.finishOne(workerId);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Throwable t) {
            failure = t;
        } finally {
            idleWorkers.add(workerId);
            completed.countDown();
        }
    }

    private long completedUpTo() {
        lock.lock();
        try {
            return completedUpTo;
        } finally {
            lock.unlock();
        }
    }

    public boolean awaitCompletion(long timeout, TimeUnit unit) throws InterruptedException {
        return completed.await(timeout, unit);
    }

    public Throwable failure() {
        return failure;
    }

    public void shutdown() {
        workerPool.shutdownNow();
    }

    private static void log(String message) {
        System.out.println(Thread.currentThread().getName() + " | " + message);
    }
}
```

### 3.5 Demo 与输出

```java
import java.util.concurrent.TimeUnit;

/**
 * Demonstrates MySQL LOGICAL_CLOCK scheduling plus ordered commit.
 *
 * <pre>
 * T1: last_committed=0, seq=1
 * T2: last_committed=0, seq=2   (independent of T1, same group)
 * T3: last_committed=1, seq=3   (depends on T1 only, not T2)
 * T4: last_committed=2, seq=4   (depends on T1,T2)
 * T5: last_committed=3, seq=5   (depends on T3)
 * </pre>
 *
 * Expected behavior:
 * - T1 and T2 apply in parallel.
 * - T3 starts as soon as T1 has *applied* (not necessarily committed), even
 *   if T2 is still applying.
 * - T4 waits until T2 has applied.
 * - Commits still happen in sequence order T1 -> T2 -> T3 -> T4 -> T5 via
 *   CommitOrderManager.
 */
public final class LogicalClockSchedulerDemo {

    public static void main(String[] args) throws Exception {
        int workerCount = 4;
        LogicalClockScheduler.Transaction[] transactions = new LogicalClockScheduler.Transaction[]{
            new LogicalClockScheduler.Transaction(1, 0, 1, 600, 100),
            new LogicalClockScheduler.Transaction(2, 0, 2, 1200, 100),
            new LogicalClockScheduler.Transaction(3, 1, 3, 100, 100),
            new LogicalClockScheduler.Transaction(4, 2, 4, 100, 100),
            new LogicalClockScheduler.Transaction(5, 3, 5, 100, 100)
        };

        LogicalClockScheduler scheduler =
            new LogicalClockScheduler(workerCount, transactions.length);

        try {
            for (LogicalClockScheduler.Transaction tx : transactions) {
                scheduler.submit(tx);
                System.out.println("reader | assigned T" + tx.id +
                    " (last_committed=" + tx.lastCommitted +
                    ", seq=" + tx.sequenceNumber + ")");
            }

            if (!scheduler.awaitCompletion(20, TimeUnit.SECONDS)) {
                System.out.println("TIMEOUT: transactions did not finish");
            }
            if (scheduler.failure() != null) {
                scheduler.failure().printStackTrace();
            }
        } finally {
            scheduler.shutdown();
        }
    }
}
```

运行输出（线程调度可能略有差异，但提交顺序固定为 T1 → T2 → T3 → T4 → T5）：

```text
reader | assigned T1 (last_committed=0, seq=1)
reader | assigned T2 (last_committed=0, seq=2)
apply-1 | T1 apply start on slot 0 (last_committed=0, seq=1)
apply-2 | T2 apply start on slot 1 (last_committed=0, seq=2)
apply-1 | T1 apply done; completedUpTo=1; awaiting commit turn (head=0)
reader | assigned T3 (last_committed=1, seq=3)
apply-1 | T1 COMMIT start
apply-3 | T3 apply start on slot 2 (last_committed=1, seq=3)
apply-3 | T3 apply done; completedUpTo=1; awaiting commit turn (head=0)
apply-1 | T1 COMMIT done; releasing commit turn
apply-2 | T2 apply done; completedUpTo=3; awaiting commit turn (head=1)
reader | assigned T4 (last_committed=2, seq=4)
apply-4 | T4 apply start on slot 3 (last_committed=2, seq=4)
reader | assigned T5 (last_committed=3, seq=5)
apply-2 | T2 COMMIT start
apply-1 | T5 apply start on slot 0 (last_committed=3, seq=5)
apply-4 | T4 apply done; completedUpTo=4; awaiting commit turn (head=1)
apply-2 | T2 COMMIT done; releasing commit turn
apply-1 | T5 apply done; completedUpTo=5; awaiting commit turn (head=1)
apply-3 | T3 COMMIT start
apply-3 | T3 COMMIT done; releasing commit turn
apply-4 | T4 COMMIT start
apply-4 | T4 COMMIT done; releasing commit turn
apply-1 | T5 COMMIT start
apply-1 | T5 COMMIT done; releasing commit turn
```

可以看到：

- T1、T2 并行 apply；
- T3 在 T1 apply 完成后就开始，不需要等 T2；
- T4 在 T2 apply 完成后开始；
- 提交仍然严格按 seq 顺序。

---

## 4. WriteSetDependencyTracker：WRITESET 依赖计算

对应 MySQL 的 `Writeset_trx_dependency_tracker::get_dependency`（`rpl_trx_tracking.cc`）。

### 4.1 WRITESET 解决什么问题

`LOGICAL_CLOCK` 的粒度是「组提交」。如果两个事务没有冲突，但提交时间相隔很远，它们仍然会被分到不同组，无法并行。

WRITESET 下沉到「行/唯一键」：主库把事务修改的行的主键/唯一键哈希写入 writeset，用 history 表找出每个 hash 上一次被哪个事务写过，从而计算出更小的 `last_committed`。

### 4.2 算法流程

```mermaid
flowchart TD
    A["当前事务 writeset hashes"] --> B["lastParent = historyStart"]
    B --> C{"还有 hash ?"}
    C -->|是| D{"history 中存在该 hash ?"}
    D -->|是| E["lastParent = max(lastParent, prevSeq)<br/>history[hash] = currentSeq"]
    D -->|否| F{"history 已满 ?"}
    F -->|否| G["history[hash] = currentSeq"]
    F -->|是| H["exceedsCapacity = true"]
    E --> C
    G --> C
    H --> C
    C -->|否| I{"有缺失主键/唯一键 ?"}
    I -->|否| J["lastCommitted = min(lastParent, commitOrderParent)"]
    I -->|是| K["lastCommitted = commitOrderParent"]
    J --> L{"exceedsCapacity 或不可用 ?"}
    K --> L
    L -->|是| M["historyStart = currentSeq<br/>history.clear()"]
    L -->|否| N["返回 Dependency"]
    M --> N
```

与 MySQL 对应的细节：

- `lastParent` 从 `historyStart` 开始，而不是从 0；
- 已存在的 hash 查找 `prevSeq < currentSeq` 的最大值，然后把 history 更新为当前事务；
- `lastCommitted = min(lastParent, commitOrderParent)`；
- 没有主键/唯一键，或 history 容量溢出时，清空 history，并把 `historyStart` 设为当前 `sequence_number`，让后续事务保守地依赖当前事务。

### 4.3 关键代码

```java
long lastParent = historyStart;
for (Long hash : distinct) {
    Long previous = history.get(hash);
    if (previous != null) {
        if (previous > lastParent && previous < sequence) {
            lastParent = previous;
        }
        history.put(hash, sequence);
    } else if (history.size() >= maxHistorySize) {
        exceedsCapacity = true;
    } else {
        history.put(hash, sequence);
    }
}

long lastCommitted = commitOrderParent;
if (canUseWriteSet && !hasMissingKeys) {
    lastCommitted = Math.min(lastParent, lastCommitted);
}

if (exceedsCapacity || !canUseWriteSet) {
    historyStart = sequence;
    history.clear();
}
```

### 4.4 完整代码

```java
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

/**
 * Java translation of the core of MySQL's
 * {@code Writeset_trx_dependency_tracker::get_dependency}
 * (rpl_trx_tracking.cc).
 *
 * <p>MySQL uses WRITESET to compute a smaller dependency for a transaction
 * than plain group-commit order: if the rows (primary/unique keys) modified by
 * two transactions do not overlap, the later transaction may run in parallel
 * with the earlier one. The source records the computed
 * {@code last_committed} / {@code sequence_number} pair in the GTID event.
 *
 * <p>This class consumes precomputed 64-bit write-set hashes. In MySQL those
 * hashes are produced from primary-key-equivalent values (XXHASH64); here the
 * hash function is left to the caller. {@link #hash64(String)} is a small
 * FNV-1a helper for the demo, not a replacement for MySQL's XXHASH64 format.
 *
 * <p>Core rules mirrored from MySQL:
 * <ul>
 *   <li>{@code last_parent} starts at {@code historyStart};</li>
 *   <li>for each write-set hash found in history, take the greatest previous
 *       sequence number that is less than the current sequence number;</li>
 *   <li>update every hash in history to the current sequence number;</li>
 *   <li>if the transaction has complete keys, set
 *       {@code lastCommitted = min(last_parent, commitOrderParent)};</li>
 *   <li>if the transaction has missing keys or history exceeds capacity,
 *       clear history and set {@code historyStart = sequenceNumber}, making
 *       the next transaction depend on this one conservatively.</li>
 * </ul>
 *
 * <p>Simplifications: {@code WRITESET_SESSION} is not implemented, and the
 * commit-order parent is supplied by the caller (the demo uses
 * {@code sequenceNumber - 1}, matching one transaction per commit group).
 */
public final class WriteSetDependencyTracker {

    public static final class Dependency {
        public final long sequenceNumber;
        public final long lastCommitted;
        public final boolean usedWriteSet;
        public final boolean historyReset;

        Dependency(long sequenceNumber, long lastCommitted,
                   boolean usedWriteSet, boolean historyReset) {
            this.sequenceNumber = sequenceNumber;
            this.lastCommitted = lastCommitted;
            this.usedWriteSet = usedWriteSet;
            this.historyReset = historyReset;
        }

        @Override
        public String toString() {
            return "last_committed=" + lastCommitted +
                ", sequence_number=" + sequenceNumber +
                (historyReset ? " [history reset]" : "");
        }
    }

    private final int maxHistorySize;
    private final Map<Long, Long> history = new HashMap<Long, Long>();
    private long sequenceNumber = 0;
    private long historyStart = 1;

    public WriteSetDependencyTracker(int maxHistorySize) {
        if (maxHistorySize <= 0) {
            throw new IllegalArgumentException("maxHistorySize must be > 0");
        }
        this.maxHistorySize = maxHistorySize;
    }

    /**
     * Demo convenience: starts from an empty history and lets the caller use
     * one-transaction-per-group commit order (parent = previous sequence).
     */
    public Dependency track(long[] writeSet, boolean hasMissingKeys) {
        return track(writeSet, hasMissingKeys, sequenceNumber);
    }

    /**
     * @param writeSet        64-bit hashes of the rows/keys modified by the transaction
     * @param hasMissingKeys  true if any modified table lacks a primary/unique key
     * @param commitOrderParent dependency computed by COMMIT_ORDER mode
     *                        (the previous transaction/group sequence number)
     */
    public Dependency track(long[] writeSet, boolean hasMissingKeys, long commitOrderParent) {
        long sequence = ++sequenceNumber;

        boolean canUseWriteSet = !hasMissingKeys && writeSet != null && writeSet.length > 0;
        long lastParent = historyStart;
        boolean exceedsCapacity = false;

        if (canUseWriteSet) {
            // A transaction can contain duplicate hashes; they must not create
            // a self-dependency, so process each hash once.
            Set<Long> distinct = new HashSet<Long>();
            for (long hash : writeSet) {
                distinct.add(hash);
            }

            for (Long hash : distinct) {
                Long previous = history.get(hash);
                if (previous != null) {
                    if (previous > lastParent && previous < sequence) {
                        lastParent = previous;
                    }
                    history.put(hash, sequence);
                } else if (history.size() >= maxHistorySize) {
                    exceedsCapacity = true;
                } else {
                    history.put(hash, sequence);
                }
            }
        }

        // COMMIT_ORDER's parent is the starting point. WRITESET can only make
        // it smaller, and only when all modified tables have usable keys.
        long lastCommitted = commitOrderParent;
        if (canUseWriteSet && !hasMissingKeys) {
            lastCommitted = Math.min(lastParent, lastCommitted);
        }

        boolean reset = exceedsCapacity || !canUseWriteSet;
        if (reset) {
            // Keep a conservative boundary: the next transaction depends on
            // this sequence number, even though the old history is gone.
            historyStart = sequence;
            history.clear();
        }

        return new Dependency(sequence, lastCommitted, canUseWriteSet, reset);
    }

    public int historySize() {
        return history.size();
    }

    /**
     * FNV-1a 64-bit hash helper for the demo. MySQL uses XXHASH64 over a
     * primary-key-equivalent encoding, which is not reproduced here.
     */
    public static long hash64(String value) {
        long hash = 0xcbf29ce484222325L;
        for (int i = 0; i < value.length(); i++) {
            hash ^= value.charAt(i);
            hash *= 0x100000001b3L;
        }
        return hash;
    }
}
```

### 4.5 Demo 与输出

```java
/**
 * Demonstrates WRITESET dependency calculation.
 *
 * <p>Transaction keys:
 * <pre>
 * T1: users:1
 * T2: users:2
 * T3: users:3
 * T4: users:2   (conflicts with T2)
 * T5: users:4
 * T6: users:1   (conflicts with T1)
 * </pre>
 *
 * <p>Expected last_committed values with WRITESET:
 * <pre>
 * T1 seq=1 last_committed=0
 * T2 seq=2 last_committed=1
 * T3 seq=3 last_committed=1
 * T4 seq=4 last_committed=2
 * T5 seq=5 last_committed=1
 * T6 seq=6 last_committed=1
 * </pre>
 *
 * <p>Without usable keys (or when history overflows), MySQL falls back to
 * conservative commit order; the second part of the demo shows the no-key
 * fallback.
 */
public final class WriteSetDependencyDemo {

    public static void main(String[] args) {
        System.out.println("=== WRITESET: primary/unique keys available ===");
        WriteSetDependencyTracker tracker = new WriteSetDependencyTracker(25000);

        String[] transactions = {
            "users:1",   // T1
            "users:2",   // T2
            "users:3",   // T3
            "users:2",   // T4 conflicts with T2
            "users:4",   // T5
            "users:1"    // T6 conflicts with T1
        };

        for (int i = 0; i < transactions.length; i++) {
            long id = i + 1;
            long[] writeSet = new long[]{WriteSetDependencyTracker.hash64(transactions[i])};
            WriteSetDependencyTracker.Dependency d =
                tracker.track(writeSet, false);
            System.out.println("T" + id + " key=" + transactions[i] + " -> " + d);
        }

        System.out.println();
        System.out.println("=== No primary/unique key: COMMIT_ORDER fallback ===");
        WriteSetDependencyTracker noKeys = new WriteSetDependencyTracker(25000);
        for (int i = 1; i <= 6; i++) {
            WriteSetDependencyTracker.Dependency d =
                noKeys.track(new long[0], true);
            System.out.println("T" + i + " (no key) -> " + d);
        }

        System.out.println();
        System.out.println("=== History capacity overflow (maxHistorySize=2) ===");
        WriteSetDependencyTracker small = new WriteSetDependencyTracker(2);
        for (int i = 1; i <= 4; i++) {
            long[] writeSet = new long[]{
                WriteSetDependencyTracker.hash64("orders:" + i)
            };
            WriteSetDependencyTracker.Dependency d =
                small.track(writeSet, false);
            System.out.println("T" + i + " key=orders:" + i +
                " -> " + d + ", historySize=" + small.historySize());
        }
    }
}
```

运行输出：

```text
=== WRITESET: primary/unique keys available ===
T1 key=users:1 -> last_committed=0, sequence_number=1
T2 key=users:2 -> last_committed=1, sequence_number=2
T3 key=users:3 -> last_committed=1, sequence_number=3
T4 key=users:2 -> last_committed=2, sequence_number=4
T5 key=users:4 -> last_committed=1, sequence_number=5
T6 key=users:1 -> last_committed=1, sequence_number=6

=== No primary/unique key: COMMIT_ORDER fallback ===
T1 (no key) -> last_committed=0, sequence_number=1 [history reset]
T2 (no key) -> last_committed=1, sequence_number=2 [history reset]
T3 (no key) -> last_committed=2, sequence_number=3 [history reset]
T4 (no key) -> last_committed=3, sequence_number=4 [history reset]
T5 (no key) -> last_committed=4, sequence_number=5 [history reset]
T6 (no key) -> last_committed=5, sequence_number=6 [history reset]

=== History capacity overflow (maxHistorySize=2) ===
T1 key=orders:1 -> last_committed=0, sequence_number=1, historySize=1
T2 key=orders:2 -> last_committed=1, sequence_number=2, historySize=2
T3 key=orders:3 -> last_committed=1, sequence_number=3 [history reset], historySize=0
T4 key=orders:4 -> last_committed=3, sequence_number=4, historySize=1
```

解释：

- `users:2` 的 T4 与 T2 冲突，`last_committed=2`；
- 独立 key 的 T2/T3/T5/T6 可以共享较小的 `last_committed=1`；
- 无主键时退化为 `0,1,2,3,4,5` 的 commit order；
- history 溢出时清空，并让下一个事务依赖当前 seq。

---

## 5. 组合运行

编译：

```bash
cd docs/examples
javac --release 8 -d build \
  CommitOrderManager.java CommitOrderManagerDemo.java \
  LogicalClockScheduler.java LogicalClockSchedulerDemo.java \
  WriteSetDependencyTracker.java WriteSetDependencyDemo.java
```

分别运行：

```bash
java -cp build CommitOrderManagerDemo
java -cp build LogicalClockSchedulerDemo
java -cp build WriteSetDependencyDemo
```

组合方式：

```java
WriteSetDependencyTracker tracker = new WriteSetDependencyTracker(25000);

WriteSetDependencyTracker.Dependency d =
    tracker.track(writeSetHashes, hasMissingKeys);

LogicalClockScheduler.Transaction tx =
    new LogicalClockScheduler.Transaction(
        transactionId,
        d.lastCommitted,
        d.sequenceNumber,
        applyMillis,
        commitMillis);

scheduler.submit(tx);
```

完整链路：

```text
写集 hash
  → WriteSetDependencyTracker 计算 last_committed
  → LogicalClockScheduler 按 last_committed 并行 apply
  → CommitOrderManager 按 sequence_number 串行提交
```

---

## 6. 与 MySQL 的差异与简化

| 主题 | MySQL | 本文实现 |
|---|---|---|
| 提交排序 | `Commit_order_manager` 接入 binlog `FLUSH → SYNC → COMMIT` 阶段 | 只模拟提交闸门，不模拟 group commit 阶段 |
| worker 管理 | coordinator + worker 线程 + relay log 队列 | 单 submit 线程 + 固定 worker 池 |
| 依赖调度 | `LOGICAL_CLOCK` / `WRITESET` / `WRITESET_SESSION` | 实现 `LOGICAL_CLOCK` + `WRITESET`，未实现 `WRITESET_SESSION` |
| 写集提取 | `add_pke` 从主键/唯一键提取，XXHASH64 | 接收预计算 hash；demo 用 FNV-1a |
| history 淘汰 | `binlog_transaction_dependency_history_size` 细节 | 超容量即清空，保留保守边界 |
| 回滚 | 有专门的 rollback/commit-order 处理 | 要求回滚也调用 `finishOne`，未实现完整错误路径 |
| 事务内并行 | 一个事务仍由一个 worker 执行 | 同样不拆分事务 |
| 持久化 | relay log + 元数据表 | 无持久化，仅内存示例 |

因此这份实现适合理解 MySQL 的调度/提交逻辑，不是生产级复制组件。

---

## 7. 源码文件索引

| 文件 | 说明 |
|---|---|
| [CommitOrderManager.java](examples/CommitOrderManager.java) | 提交排序闸门 |
| [CommitOrderManagerDemo.java](examples/CommitOrderManagerDemo.java) | 3 worker 乱序 apply、顺序提交 |
| [LogicalClockScheduler.java](examples/LogicalClockScheduler.java) | `last_committed` 依赖调度 |
| [LogicalClockSchedulerDemo.java](examples/LogicalClockSchedulerDemo.java) | LOGICAL_CLOCK 分组 + 顺序提交 |
| [WriteSetDependencyTracker.java](examples/WriteSetDependencyTracker.java) | WRITESET 依赖计算 |
| [WriteSetDependencyDemo.java](examples/WriteSetDependencyDemo.java) | 冲突、无主键、容量溢出示例 |

外部参考：

- MySQL `Commit_order_manager` 与 `replica_preserve_commit_order`：MySQL 8.4 Reference Manual — Replica Server Options and Variables。
- MySQL `Writeset_trx_dependency_tracker::get_dependency`：MySQL 8.0 源码 `sql/rpl_trx_tracking.cc`。
- MySQL WL#9556: Writeset-based MTS dependency tracking on master。
