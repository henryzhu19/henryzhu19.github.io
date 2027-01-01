---
title: "Apache ZooKeeper 场景设计题（手写实现）"
date: 2026-12-02T21:21:53+08:00
lastmod: 2026-12-02T21:21:53+08:00
draft: false
categories: ["ZooKeeper"]
tags: ["ZooKeeper", "设计题"]
order: 4
ShowToc: false
---
> 从 [INTERVIEW.md](/posts/zookeeper/zookeeper-interview/) 的「手写场景设计题」拆分而来，基于仓库 `master` 分支（`3.11.0-SNAPSHOT`）源码整理。
> 代码为示意实现（省略 import / 异常包装）；生产环境通常直接用 **Apache Curator**，但面试要求你能讲清底层为什么这样设计。

## 目录

- [通用正确性清单](#通用正确性清单先背这-7-条)
- [1. 手写分布式互斥锁](#1-手写分布式互斥锁临时顺序节点--watch-前驱)
- [2. 手写 Leader 选举](#2-手写-leader-选举最小顺序节点--fencing-token)
- [3. 设计配置中心](#3-设计配置中心持久节点--递归-watch--版本校验)
- [4. 设计分布式 FIFO 队列](#4-设计分布式-fifo-队列顺序节点--前驱-watch)
- [5. 设计分布式屏障 Barrier](#5-设计分布式屏障-barrier双屏障)
- [6. 设计分布式计数器 / 限流](#6-设计分布式计数器--限流版本-cas)

---

## 通用正确性清单（先背这 7 条）

1. **锁/选主/成员节点必须用 `EPHEMERAL`（或 `EPHEMERAL_SEQUENTIAL`）**，绑 session，进程挂了自动清；
2. **Watch 是一次性的**：收到通知后必须"**重新注册 + 重新读取**"（read-modify-watch 循环）；
3. **watch 前驱/相邻节点，而不是 watch 整个目录**，避免羊群效应；
4. **会话过期 = 锁/leader 失效**：业务必须感知 `KeeperState.Expired` 并停止临界区；
5. **GC 停顿会让"已失锁的进程"继续执行** → 下游资源用 **fencing token** 兜底；
6. **所有写操作要幂等**（ZK 不保证 exactly-once，重连会重发）；
7. **znode 只放小数据**（KB 级），大对象存外部、ZK 存指针。

---

## 1. 手写分布式互斥锁（临时顺序节点 + watch 前驱）

**考点**：顺序节点排序、watch 前驱避免羊群、会话回收、重入扩展。

```java
public class DistributedLock {
    private final ZooKeeper zk;
    private final String base = "/locks/order"; // 锁目录
    private volatile String myNode;             // 本客户端的临时顺序节点全路径

    public void lock() throws Exception {
        ensureBase(base);
        // 1) 创建临时顺序节点：路径形如 /locks/order/lock-0000000012
        myNode = zk.create(base + "/lock-", new byte[0],
                ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL_SEQUENTIAL);
        String me = myNode.substring(base.length() + 1);

        while (true) {
            // 2) 取全部子节点，按序号排序（ZNodeName 的 cseq 比较，见 recipes 的 ZNodeName）
            List<String> children = zk.getChildren(base, false);
            Collections.sort(children);
            int idx = children.indexOf(me);
            if (idx < 0) throw new IllegalStateException("lock node lost: " + me);

            if (idx == 0) return; // 我是最小 -> 持有锁

            // 3) 只 watch 前一个节点，而不是整个目录：前驱释放才唤醒我，避免羊群
            String prev = base + "/" + children.get(idx - 1);
            CountDownLatch latch = new CountDownLatch(1);
            Stat st = zk.exists(prev, e -> { if (e != null) latch.countDown(); });
            if (st == null) continue; // 前驱已释放，重新竞争
            latch.await();            // 被唤醒后必须回到循环重新判断
        }
    }

    public void unlock() throws Exception {
        if (myNode != null) zk.delete(myNode, -1); // 删除自己的临时节点
    }
}
```

**为什么正确**

- 全局只有一个**序号最小**的节点，且临时节点随 session 消失 → 天然互斥 + 自动释放；
- 每个等待者只 watch **前驱**，前驱删除时最多唤醒一个等待者 → 无羊群；
- `exists` 返回 `null` 说明前驱已走，必须重新读列表，避免"错过事件"。

**失败模式与追问**

- **羊群效应**：若改成 `getChildren(base, watcher)` watch 整个目录，一次释放会唤醒所有等待者，QPS 高时打爆 ZK；
- **会话过期**：锁节点被服务端删除，但业务可能还在执行 → 必须监听 `Expired` 并中止；对下游用 fencing token；
- **GC/停顿**：进程暂停期间锁被回收，恢复后仍以为持有锁 → fencing 兜底；
- **可重入锁**：节点 data 里存 `ownerId + count`，同 owner 再次加锁时用 `setData` CAS 递增计数（或本地 thread-local 计数），释放时递减到 0 再 delete；
- **读写锁**：读锁节点与写锁节点分两类；读锁只需等待"自己前面的写节点"，写锁等待所有前驱，从而读读并发。

---

## 2. 手写 Leader 选举（最小顺序节点 + fencing token）

**考点**：与互斥锁同构，但强调"旧 leader"问题；参考 `zookeeper-recipes-election` 的 `LeaderElectionSupport`。

```java
public class LeaderElection implements Watcher {
    private final ZooKeeper zk;
    private final String root = "/election";
    private volatile String myOffer;       // /election/n_0000000007
    private volatile boolean running = true;

    public void start() throws Exception {
        myOffer = zk.create(root + "/n_", new byte[0],
                ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL_SEQUENTIAL);
        elect();
    }

    private void elect() throws Exception {
        List<String> offers = zk.getChildren(root, false);
        Collections.sort(offers);
        String me = myOffer.substring(root.length() + 1);
        int idx = offers.indexOf(me);

        if (idx == 0) {
            onBecomeLeader(); // 自己是序号最小 -> leader
            return;
        }
        // 只 watch 前驱；前驱消失后重新选举判定
        String prev = root + "/" + offers.get(idx - 1);
        if (zk.exists(prev, this) == null) elect(); // 前驱已经没了，重新判断
    }

    private void onBecomeLeader() {
        // 1) 用 zxid / offer 序号作为 fencing token，下发给资源侧
        // 2) 启动 leader 循环；执行前确认自己仍是最小节点
    }

    @Override
    public void process(WatchedEvent e) {
        if (!running) return;
        if (e.getType() == Event.EventType.NodeDeleted) {
            try { elect(); } catch (Exception ex) { /* 重试 / 退出 */ }
        }
    }
}
```

**为什么不能只靠"选主"**

选主只能保证"**在 ZK 视角下**同一时刻一个 leader"。如果旧 leader 发生长 GC / 网络假死，
它可能**仍以为自己活着**并在临界区继续写 → 必须让**下游资源**用单调递增的 fencing token 拒绝旧 token：
- token 可用 `zxid`、或选举节点的序号、或每次当选时写入一个新的 epoch；
- 资源侧（DB / 存储）记录"见过的最大 token"，拒绝更小的写。

**追问**

- 为什么 watch 前驱而不是轮询？——ZK 不鼓励轮询；watch + 重读是标准模式；
- 前驱节点不存在时怎么办？——`exists` 返回 null 立即重新 `getChildren` 判定；
- 选举期间 `getChildren` 看到的顺序不连续？——序号可能因失败不连续，但**相对顺序**仍然正确。

---

## 3. 设计配置中心（持久节点 + 递归 Watch + 版本校验）

**考点**：Watch 一次性、递归 watch（3.6+）、读到旧值的处理、版本 CAS。

```java
public class ConfigCenter {
    private final ZooKeeper zk;

    // 3.6+：一次注册，子树任何变更都通知（PERSISTENT_RECURSIVE）
    public void watchTree(String root, Watcher w) throws Exception {
        zk.addWatch(root, w, AddWatchMode.PERSISTENT_RECURSIVE);
    }

    public byte[] read(String path) throws Exception {
        Stat stat = new Stat();
        return zk.getData(path, false, stat); // 需要时把 stat.version 一起返回给业务
    }

    // 基于版本号的 CAS 更新，避免并发覆盖
    public boolean update(String path, byte[] newData, int expectedVersion) throws Exception {
        try {
            zk.setData(path, newData, expectedVersion);
            return true;
        } catch (KeeperException.BadVersionException e) {
            return false; // 被别人改过，让调用方重读后重试
        }
    }
}
```

**设计要点**

- **一次性 watch 的坑**：普通 `getData(path, watcher)` 只触发一次；收到通知后必须**重新注册 + 重新读取**，
  否则会漏掉后续变更；
- **递归 watch**：`PERSISTENT_RECURSIVE` 适合"监听整棵配置子树"，避免为每个节点单独注册；
- **一致读**：Follower 可能读到旧值；需要"改完立即读到"的场景，读前先 `zk.sync()`（见 [INTERVIEW.md](/posts/zookeeper/zookeeper-interview/) 的 Q5）；
- **版本 CAS**：用 `Stat.version` 做乐观锁，避免两个发布系统互相覆盖；
- **大配置**：不要塞进单个 znode（1MB 上限），大对象放外部存储，ZK 存版本号/地址。

**追问**：配置变更如何做到"灰度 + 回滚"？——用版本化路径（`/config/app/v1`）+ 一个指向当前版本的指针节点，
切换指针即可原子生效/回滚。

---

## 4. 设计分布式 FIFO 队列（顺序节点 + 前驱 watch）

**考点**：`PERSISTENT_SEQUENTIAL` 保证入队顺序；出队竞争；至少一次 vs 至多一次。

```java
public class DistributedQueue {
    private final ZooKeeper zk;
    private final String dir;

    public void offer(byte[] data) throws Exception {
        // 入队：持久顺序节点，名字自带全局递增序号
        zk.create(dir + "/item-", data, ZooDefs.Ids.OPEN_ACL_UNSAFE,
                CreateMode.PERSISTENT_SEQUENTIAL);
    }

    public byte[] take() throws Exception {
        while (true) {
            List<String> children = zk.getChildren(dir, false);
            if (children.isEmpty()) {
                // 空队列：watch 目录变化后重试（注意：watch 是一次性的）
                CountDownLatch latch = new CountDownLatch(1);
                zk.getChildren(dir, e -> latch.countDown());
                latch.await();
                continue;
            }
            Collections.sort(children);
            String head = dir + "/" + children.get(0);

            // 先读数据 + 版本，再按版本删除：删除成功才算"取到"
            Stat stat = new Stat();
            byte[] data = zk.getData(head, false, stat);
            try {
                zk.delete(head, stat.getVersion());
                return data; // 删除成功 -> 消费成功（至多一次）
            } catch (KeeperException.NoNodeException | KeeperException.BadVersionException e) {
                // 被别人抢先消费了，重试（不要返回旧 data，否则会重复消费）
            }
        }
    }
}
```

**设计要点 / 追问**

- **顺序性**：`PERSISTENT_SEQUENTIAL` 的序号单调递增，按序号排序即 FIFO；
- **竞争**：多个消费者同时取队首，`delete(version)` 只有一个能成功 → 用版本做"原子认领"；
- **语义取舍**：删除成功后才返回数据是"至多一次"；若"删除后、处理前"崩溃会丢消息。
  要"至少一次"需业务侧 ack/去重（消息系统通常这样做）；
- **watch 前驱**：队列很长时不要每次都 watch 整个目录；可以 watch 队首/前驱，减少无效唤醒；
- 参考 `zookeeper-recipes-queue` 的 `DistributedQueue`。

---

## 5. 设计分布式屏障 Barrier（双屏障）

**考点**：用临时子节点计数实现"等待 N 个参与者到齐"，以及进入/离开两阶段。

```java
public class DoubleBarrier {
    private final ZooKeeper zk;
    private final String enterDir; // /barrier/enter
    private final String readyDir; // /barrier/ready
    private final int n;

    public void enter() throws Exception {
        // 1) 记录自己已到达（临时节点，挂了自动移除）
        zk.create(enterDir + "/p-", new byte[0],
                ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL_SEQUENTIAL);

        // 2) 等待所有 N 个参与者到齐
        while (true) {
            CountDownLatch latch = new CountDownLatch(1);
            List<String> arrived = zk.getChildren(enterDir, e -> latch.countDown());
            if (arrived.size() >= n) break;
            latch.await(); // 重新检查（watch 一次性）
        }
        // 3) 标记 ready（幂等）
        try { zk.create(readyDir, new byte[0], ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT); }
        catch (KeeperException.NodeExistsException ignored) { }

        // 4) 等待 ready 出现后一起放行
        while (true) {
            CountDownLatch latch = new CountDownLatch(1);
            if (zk.exists(readyDir, e -> latch.countDown()) != null) return;
            latch.await();
        }
    }

    public void leave() throws Exception {
        // 离开：删除自己的到达节点；最后一个离开者清理 ready
        // 实际实现需记录自己的到达节点路径
    }
}
```

**追问**

- 参与者崩溃怎么办？——临时节点自动移除，屏障会基于"实际存活数"推进（或超时放弃）；
- 为什么"到达节点"用临时节点？——避免崩溃后永远凑不齐；
- 惊群：`getChildren` watch 目录会让所有等待者同时被唤醒；参与者很多时可改用 watch 计数节点/前驱。

---

## 6. 设计分布式计数器 / 限流（版本 CAS）

**考点**：用 version CAS 做原子自增；与"顺序节点计数"的取舍。

```java
public class DistributedCounter {
    private final ZooKeeper zk;

    public long increment(String path) throws Exception {
        while (true) {
            Stat stat = new Stat();
            byte[] data = zk.getData(path, false, stat);
            long cur = Long.parseLong(new String(data));
            try {
                // 用读到的 version 做 CAS：期间被别人改过就抛 BadVersion 重试
                zk.setData(path, Long.toString(cur + 1).getBytes(), stat.getVersion());
                return cur + 1;
            } catch (KeeperException.BadVersionException e) {
                // 乐观锁失败，重读重试
            }
        }
    }
}
```

**设计要点 / 追问**

- **为什么不用 `getData + setData(-1)`**？——`-1` 表示不校验版本，会丢更新；必须带 `stat.version`；
- **ABA**：version 单调递增，不会 ABA；但业务状态回退要靠业务字段判断；
- **高并发热点**：单节点 CAS 在写多时冲突严重（重试风暴），可**分片计数**（`counter/0..N`，读时求和）；
- **限流**：可用"窗口时间戳 + 计数"节点做 CAS；但 ZK 不适合高频限流，**限流应在本地/Redis**，
  ZK 只做"低频率的全局配额/开关"；
- **顺序节点计数**：`EPHEMERAL_SEQUENTIAL` 的序号可用于"单调 token"，但删节点后不回收，且不适合作通用计数器。

---

返回 [INTERVIEW.md](/posts/zookeeper/zookeeper-interview/)
