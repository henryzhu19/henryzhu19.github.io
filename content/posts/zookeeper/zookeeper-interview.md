---
title: "Apache ZooKeeper 高频面试题（源码级解析）"
date: 2026-12-02T21:22:13+08:00
lastmod: 2026-12-02T21:22:13+08:00
draft: false
categories: ["ZooKeeper"]
tags: ["ZooKeeper", "面试", "源码"]
order: 3
ShowToc: false
---
> 基于仓库 `master` 分支（`3.11.0-SNAPSHOT`）源码整理，可作为面试复习 / 面试官题库使用。
> 文中链接为仓库内相对路径；行号以当前版本为准，升级后可能漂移。

## 目录

- [题目清单](#题目清单)
- [Q1. ZooKeeper 为什么能做分布式协调？核心保证是什么](#q1-zookeeper-为什么能做分布式协调核心保证是什么)
- [Q2. zxid 的结构与设计](#q2-zxid-的结构与设计)
- [Q3. FastLeaderElection 如何选主？为什么不会脑裂](#q3-fastleaderelection-如何选主为什么不会脑裂)
- [Q4. 写请求全链路 + 为什么过半才提交](#q4-写请求全链路--为什么过半才提交)
- [Q5. 读是强一致吗？sync() 解决什么](#q5-读是强一致吗sync-解决什么)
- [Q6. Watch 的实现与坑](#q6-watch-的实现与坑重点)
- [Q7. Session 与临时节点](#q7-session-与临时节点)
- [Q8. 持久化：WAL + 快照](#q8-持久化wal--快照)
- [Q9. 客户端 ClientCnxn 双线程与重试语义](#q9-客户端-clientcnxn-双线程与重试语义)
- [Q10. 为什么 1MB 限制？该不该用 ZK](#q10-为什么-1mb-限制该不该用-zk)
- [深度追问（源码级）](#深度追问源码级)
- [运维调优与故障排查](#运维调优与故障排查)
- [真实故障剧本](#真实故障剧本)
- [手写场景设计题（见 DESIGN_PATTERNS.md）](#手写场景设计题)
- [面试官收尾建议](#面试官收尾建议)

---

## 题目清单

| # | 问题 | 难度 | 考察点 |
|---|---|---|---|
| 1 | ZooKeeper 为什么能做分布式协调？它的核心保证是什么？ | ★★ | 数据模型、一致性语义 |
| 2 | zxid 的结构是怎样的？为什么要这么设计？ | ★★★ | 事务 ID、epoch |
| 3 | FastLeaderElection 如何选主？为什么不会选错、不会脑裂？ | ★★★★ | 选主、epoch 隔离 |
| 4 | 一条写请求的完整链路？为什么必须过半 ACK 才能提交？ | ★★★★ | Zab、两阶段、quorum |
| 5 | ZooKeeper 的读是强一致吗？`sync()` 解决什么问题？ | ★★★★ | 一致性语义 |
| 6 | Watch 是怎么实现的？有哪些坑？断线重连会丢 Watch 吗？ | ★★★★ | Watch 机制 |
| 7 | Session 如何管理？临时节点为什么能随断连删除？ | ★★★ | 会话、临时节点 |
| 8 | 事务日志和快照的关系？崩溃后如何恢复？ | ★★★★ | 持久化、WAL |
| 9 | 客户端 `ClientCnxn` 的双线程模型？重试会不会重复执行？ | ★★★★ | 客户端原理 |
| 10 | 为什么 znode 数据限制在 1MB？什么样的问题该/不该用 ZK？ | ★★ | 工程取舍 |

---

## Q1. ZooKeeper 为什么能做分布式协调？核心保证是什么

**参考回答**

ZooKeeper 对外只暴露一棵**内存 znode 树**和一组原子操作（create / delete / setData /
getData / getChildren / exists / multi），把"协调"这种易错的分布式问题收敛为
"对一棵树做有序原子操作 + 监听变化"。它能成立靠四条保证（官方语义）：

- **顺序一致性**：所有写按 zxid 全序应用；
- **原子性**：一个更新要么全部生效要么全不生效（`multi` 也原子）；
- **单一视图**：客户端连到任意节点看到的是同一份逻辑数据；
- **可靠性 + 实时性**：一旦写成功就持久化，且一段时间内保证客户端能看到最新值。

源码上，整棵树就是 `DataTree` 里的一个 `NodeHashMap`
（[DataTree.java:112](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L112)），
每个节点带 `Stat`（czxid / mzxid / version / cversion / aversion / ephemeralOwner / pzxid）。
临时节点、顺序节点、版本号（CAS）这些"协调原语"都在这一层实现。

**加分点**：能说清"ZK 不是数据库，它卖的是**协调原语 + 通知**，数据量要小、读多写少"。

---

## Q2. zxid 的结构与设计

**参考回答**

zxid 是一个 64 位 long，**高 32 位是 epoch（leader 任期），低 32 位是 counter（该任期内的事务计数）**：

```java
// ZxidUtils.java:23-31
public static long getEpochFromZxid(long zxid) { return zxid >> 32L; }
public static long getCounterFromZxid(long zxid) { return zxid & 0xffffffffL; }
public static long makeZxid(long epoch, long counter) {
    return (epoch << 32L) | (counter & 0xffffffffL);
}
```

见 [ZxidUtils.java:23](./zookeeper-server/src/main/java/org/apache/zookeeper/server/util/ZxidUtils.java#L23)。

**为什么要拆成两段：**

1. **全局单调、可比较**：直接按 long 比大小即可得到事务全序；
2. **任期隔离**：每次选主 `epoch+1`，新 leader 的 zxid 一定大于旧任期所有 zxid，
   于是"旧 leader 未提交的提案"在新 epoch 下天然失效，这是防脑裂的关键；
3. **选举时挑"数据最新"的节点**：比较 `(epoch, zxid, sid)` 三元组；
4. **恢复 / 日志回放**：快照记录 lastProcessedZxid，日志按 zxid 续放。

**追问：zxid 连续吗？** 不保证严格连续（会跳号，例如提案被丢弃），只保证**单调递增**。
counter 用尽（低 32 位全 1）会强制重新选主换 epoch，见
[Leader.java:1304](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L1304)。

---

## Q3. FastLeaderElection 如何选主？为什么不会脑裂

**参考回答**

所有处于 `LOOKING` 的节点互相发送投票 `(leader, zxid, epoch, sid)`，收到后用
**totalOrderPredicate** 判断"是否应该改投对方"：

```java
// FastLeaderElection.java:717-742
return ((newEpoch > curEpoch)
        || ((newEpoch == curEpoch) && ((newZxid > curZxid)
            || ((newZxid == curZxid) && (newId > curId)))));
```

即比较顺序：**epoch 大者优先 → epoch 相同比 zxid → zxid 相同比 server id**（打破平局）。
见 [FastLeaderElection.java:717](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/FastLeaderElection.java#L717)。

```mermaid
sequenceDiagram
    participant P1 as Peer1(LOOKING)
    participant P2 as Peer2(LOOKING)
    participant P3 as Peer3(LOOKING)
    P1->>P2: vote(leader=P2, zxid, epoch, sid)
    P1->>P3: vote(...)
    P2->>P1: vote(...)
    P2->>P3: vote(...)
    Note over P2: 收到过半相同投票 → 当选 Leader
    P2->>P1: LEADING (新 epoch)
    P2->>P3: LEADING (新 epoch)
```

**为什么能选出"数据最新"的节点**：zxid 大的节点包含更多已提交事务，选它当 leader 才不会丢已 commit 的写。

**为什么不会脑裂**：

1. **过半原则**：任意两个 quorum 必有交集，同一时刻不可能有两个 quorum 各自选出 leader；
2. **epoch 隔离**：新 leader 用 `acceptedEpoch+1` 作为新 epoch
   （[QuorumPeer.java:1273](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L1273) 初始化选票），
   旧 leader 的提案 epoch 更小，被拒绝；
3. **落选者进 LOOKING**：旧 leader 失去 quorum 后无法提交，最终退回 `LOOKING`。

状态机见 [QuorumPeer.java:578](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L578)。

**追问**：`acceptedEpoch` / `currentEpoch` 文件是干嘛的？——持久化任期，防止重启后 epoch 回退导致旧事务"复活"
（[QuorumPeer.java:1211](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L1211) 附近）。

---

## Q4. 写请求全链路 + 为什么过半才提交

**参考回答**

以 Leader 为例，一条写请求的链路
（[LeaderZooKeeperServer.java:64](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LeaderZooKeeperServer.java#L64)）：

```mermaid
flowchart LR
    LRP[LeaderRequestProcessor] --> PREP[PrepRequestProcessor<br/>生成txn+版本校验]
    PREP --> PROP[ProposalRequestProcessor]
    PROP -->|propose 广播| F1[Follower...]
    PROP --> SYNC[SyncRequestProcessor<br/>Leader本地写日志]
    SYNC --> ACK0[AckRequestProcessor<br/>Leader自投一票]
    F1 -->|落盘后 ACK| ACK[Leader.processAck]
    ACK0 --> ACK
    ACK -->|hasAllQuorums| COMMIT[tryToCommit]
    COMMIT -->|广播 COMMIT| CP[CommitProcessor]
    CP --> FINAL[FinalRequestProcessor<br/>应用到 DataTree]
```

关键代码：

```java
// ProposalRequestProcessor.java:79-89
if (shouldForwardToNextProcessor(request)) nextProcessor.processRequest(request);
if (request.getHdr() != null) {
    zks.getLeader().propose(request);      // 广播 PROPOSAL
    syncProcessor.processRequest(request); // 本地也落盘
}
```

Leader 收到 ACK 后：`p.addAck(sid)` → `tryToCommit`
（[Leader.java:1054](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L1054)）。
`tryToCommit` 的两个门槛
（[Leader.java:970](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L970)）：

```java
if (outstandingProposals.containsKey(zxid - 1)) return false; // 必须按 zxid 顺序提交
if (!p.hasAllQuorums()) return false;                         // 必须拿到 quorum
```

注意 **Leader 自己也计一票**：Leader 本地 `SyncRequestProcessor` 落盘后由 `AckRequestProcessor`
调用 `processAck(self.getMyId(), ...)`
（[AckRequestProcessor.java:44](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/AckRequestProcessor.java#L44)）。

**Follower 收到写**：`FollowerRequestProcessor` 先转发给 Leader，同时本地
`SyncRequestProcessor → SendAckRequestProcessor` 落盘后回 ACK
（[FollowerZooKeeperServer.java:66](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/FollowerZooKeeperServer.java#L66)）。

**为什么必须过半（N/2+1）**：

- 任意两个 quorum 有交集 → "已提交"的事务必然存在于下一个被选出的 leader 上 → **已提交写不丢**；
- 少数派分区凑不齐 quorum，无法提交 → **不会双主各自提交**；
- 这是 Zab 的"**Proposal（广播提案）→ Commit（过半后广播提交）**"两阶段本质：
  先达成"持久化多数"，再宣布生效。

**加分点**：Observer **不参与 ACK/投票**，所以加 Observer 只扩读、不改变 quorum 大小，不影响写可用性。

---

## Q5. 读是强一致吗？sync() 解决什么

**参考回答**

**不是线性一致的强读**。写是线性一致的（都过 Leader + quorum），但**读默认在本地节点执行**：
Follower / Observer 可能落后于 Leader，所以从某个 Follower 读可能读到**旧值（stale read）**。
ZK 只保证：

- 写全序 + 单客户端 FIFO：同一 Session 在同一连接上，写在下游提交后才回响应，
  所以"**自己写的一定能读到**"（read-your-writes）；
- 会话内单调读：不会读到比自己已见状态更旧的版本；
- 跨客户端 / 跨节点：不保证实时一致。

需要"看到之前某次写"之后的最新状态时，用 **`sync()`**：它把请求送到 Leader，等待该 Leader 之前的
outstanding proposal 都提交后再回，之后在该节点读即可看到之前的写
（`Leader.processSync`，[Leader.java:1343](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L1343)）。

只读降级模式另有 `ReadOnlyZooKeeperServer`，用 `ReadOnlyRequestProcessor` 丢弃写请求
（[ReadOnlyZooKeeperServer.java:69](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/ReadOnlyZooKeeperServer.java#L69)）。

**追问**：想强一致读怎么办？——读完前先 `sync()`，或直接用 Curator 的 `sync()` 包装；
但会牺牲可用性 / 延迟。

---

## Q6. Watch 的实现与坑（重点）

**参考回答**

**存储**：服务端按路径维护 `path -> watchers` 和反向索引 `watcher -> paths`
（[WatchManager.java:50](./zookeeper-server/src/main/java/org/apache/zookeeper/server/watch/WatchManager.java#L50)）；
`DataTree` 里分 **dataWatches 和 childWatches** 两套
（[DataTree.java:114](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L114)）。

**注册**：读操作带 watcher 时登记，如 `getData` 里 `dataWatches.addWatch(...)`
（[DataTree.java:728](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L728)）。

**触发**：注意——**触发发生在写路径（事务应用时），不是在读时**。例如 `setData` 末尾
`dataWatches.triggerWatch(path, NodeDataChanged, zxid, acl)`
（[DataTree.java:689](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L689)）。
触发时默认**一次性移除**，这就是 "one-shot"。

**顺序保证**：客户端 `EventThread` 串行分发通知，且保证"**先收到 Watch 事件，再看到对应新数据**"。

**断线会丢 Watch 吗？** —— 最容易被问倒的点。**客户端会在重连后自动重新注册**：
`SendThread.primeConnection` 后用 `setWatches / setWatches2` 把所有本地 watch 带上 `lastZxid` 重新下发
（[ClientCnxn.java:1029](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1029)、
[L1070](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1070)）。
服务端可据此判断"断线期间数据是否变过"，若变过则立即补发事件。

**常见坑**：

1. **one-shot 的竞态**：收到通知到重新注册之间可能错过新变更 → 正确姿势是"**重新注册 + 重新读取**"
   （read-modify-watch 循环）；
2. **羊群效应（herding）**：大量客户端 watch 同一节点，一次变更触发海量通知 →
   用"watch 前一个/相邻节点"（锁、队列）规避；
3. **3.6+ 持久化 Watch**：`addWatch` 支持 `PERSISTENT` / `PERSISTENT_RECURSIVE`（`WatcherMode`），
   适合配置监听、子树监听；
4. Session 过期会收到 `None/Expired` 事件，watcher 全部失效。

---

## Q7. Session 与临时节点

**参考回答**

- `tickTime` 是基本时间单位；客户端提议的 sessionTimeout 会被服务端 **clamp** 到
  `[2*tickTime, 20*tickTime]`
  （[ZooKeeperServer.java:1415](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1415) /
  [L1424](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1424)）。
- `SessionTrackerImpl` 用 **ExpiryQueue（按 tick 分桶）** 管理过期：`touchSession` 续期到新的桶；
  后台 `run()` 轮询到期桶，调用 `expirer.expire(s)`
  （[SessionTrackerImpl.java:158](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SessionTrackerImpl.java#L158)）。
- `expire` 会：删除该 session 的所有**临时节点**、触发相关 Watch、关闭连接。
  所以"临时节点 = 会话级租约"，进程崩溃 / 断连超时后自动清理，这是分布式锁、成员管理、Leader 选举的基础。
- 过期是**批量 / 按桶**的，实际过期时间在 `timeout` 与 `timeout+tick` 之间，不是精确到毫秒。

**追问**：临时节点能创建子节点吗？——不能（临时节点不能有子节点）。顺序临时节点常用于锁排队。

---

## Q8. 持久化：WAL + 快照

**参考回答**

设计是经典的 **WAL（write-ahead log）+ 周期快照**：

- 每个写事务先由 `SyncRequestProcessor` **append 到事务日志** `FileTxnLog`（顺序写），
  再按批 `commit()` 做一次 `fsync`（批量刷盘提升吞吐，
  [SyncRequestProcessor.java:156](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SyncRequestProcessor.java#L156) /
  批量 flush [L227](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SyncRequestProcessor.java#L227)）。
- 当写入事务数达到 `snapCount`（带随机化，避免所有节点同时快照）时：**rollLog + 异步 takeSnapshot**
  （`FileSnap`）→ 生成内存树的完整快照
  （[SyncRequestProcessor.java:182](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SyncRequestProcessor.java#L182)）。
- **恢复**：`FileTxnSnapLog.restore()` 先加载最新快照重建 `DataTree`，再**回放该快照 zxid 之后的日志**
  （[FileTxnSnapLog.java:253](./zookeeper-server/src/main/java/org/apache/zookeeper/server/persistence/FileTxnSnapLog.java#L253)）。

**关键点**：日志是"真相来源"，快照只是**加速恢复**；即使快照很旧，只要日志在就能恢复到最新已提交状态。
这也解释了为什么**临时节点数量 / 大快照会影响启动和同步时间**。

**追问**：为什么写日志要先于应用到内存？——因为要先拿到"多数派已持久化"的 ACK 才能提交；
顺序是"日志落盘 → 才对外可见"。

---

## Q9. 客户端 ClientCnxn 双线程与重试语义

**参考回答**

`ZooKeeper` 底层是 `ClientCnxn` 的**两个线程**
（[ClientCnxn.java:106](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L106)）：

- **SendThread**（[L881](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L881)）：
  负责连接、收发、心跳、重连、请求超时；`readTimeout = negotiatedSessionTimeout * 2 / 3`
  （[L1420](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1420)），
  按 `readTimeout/2` 发 ping（[L1253](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1253)）；
- **EventThread**（[L494](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L494)）：
  串行执行 Watch 事件和异步回调，保证回调有序、不并发。

**xid**：每个请求有单调递增的 `xid` 用于请求/响应配对；特殊值如 `PING_XID=-2`、通知用 `NOTIFICATION_XID`。
服务端对同 xid 的响应按序返回。

**重试语义（易错点）**：连接断开后客户端会重连并**可能重发未确认请求**。ZK **不保证 exactly-once**：
例如 `create` 顺序节点、非幂等的 `setData`，在网络分区 / 超时重试时可能**被执行两次**。
所以业务要自己做**幂等设计**（如用版本号 CAS、或用唯一节点 + 捕获 NodeExists）。

**追问**：会话在重连期间如何保持？——只要在 `sessionTimeout` 内重连到任意节点，
凭 `sessionId + passwd` 恢复；超时则会话失效、临时节点被清。

---

## Q10. 为什么 1MB 限制？该不该用 ZK

**参考回答**

- **硬限制来源**：jute 反序列化默认 `maxBuffer = 0xfffff`（1MB），`checkLength` 防止超大包导致 OOM / DoS
  （[BinaryInputArchive.java:35](./zookeeper-jute/src/main/java/org/apache/jute/BinaryInputArchive.java#L35)）。
  可通过 `jute.maxbuffer` 调，但**不建议**。
- **为什么不该存大对象**：ZK 的写要**广播到所有节点 + 全量持久化日志 + 常驻内存**，
  一个 1MB 的写会被放大 N 倍（网络、磁盘、内存），且快照 / 同步会变慢。
- **适用**：小元数据（KB 级）、读多写少、强一致的协调场景——配置、命名、成员列表、锁、选主、元数据指针。
- **不适用**：大文件 / 大消息（放 HDFS / S3 / DB，ZK 只存路径 / 指针）、高吞吐写、海量数据存储。

**追问（应用题）分布式锁用哪种？**

- 简单版：抢占临时节点，watch 它（简单但有羊群效应）；
- 推荐版：**临时顺序节点**，每个客户端 watch 自己**前一个**节点，前驱释放才轮到自己
  → 避免羊群、实现公平排队（对应 `zookeeper-recipes` 的 `WriteLock` / `DistributedQueue`）。

---

## 深度追问（源码级）

> 这一组用于区分"读过文档"和"读过源码"的候选人。建议按 D1→D9 逐层追问。

### D1. 新 Leader 上任要经历哪些阶段？为什么同步没完成不能对外服务

Zab 把"选主之后"拆成四个状态：`ELECTION → DISCOVERY → SYNCHRONIZATION → BROADCAST`
（[QuorumPeer.java:589](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L589)）。

`Leader.lead()` 的关键步骤
（[Leader.java:632](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L632)）：

1. `waitForEpochAck`：等待 quorum 确认新的 epoch（[L710](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L710)）；
2. 广播 `NEWLEADER`（携带 epoch + `lastSeenQuorumVerifier`），`waitForNewLeaderAck`
   等待 quorum 完成同步（[L716](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L716)）；
3. **同步完成前 `startZkServer()` 不会被调用**（[L741](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L741)），
   之后才进入 `BROADCAST` 对外服务。

若等不到 quorum 的 NEWLEADER ACK，会直接 `shutdown` 重新选举（[L718](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L718)）。

**为什么**：Leader 必须保证"自己对外承诺的状态"已经落在 quorum 上。如果同步未完成就服务，可能出现
"客户端读到一个随后会被 TRUNC 回滚的状态"，破坏"已提交不丢、单一视图"。

---

### D2. Follower 落后了怎么追？DIFF / TRUNC / SNAP 如何选

核心在 `LearnerHandler.syncFollower`
（[LearnerHandler.java:780](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LearnerHandler.java#L780)），
根据 `peerLastZxid` 与 leader 的 `minCommittedLog / maxCommittedLog / lastProcessedZxid` 分四种情况：

| 情况 | 判定 | 动作 |
|---|---|---|
| 已同步 | `lastProcessedZxid == peerLastZxid` | 发**空 DIFF**（[L849](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LearnerHandler.java#L849)） |
| follower 比 leader 还新（旧 leader 的未提交事务） | `peerLastZxid > maxCommittedLog && !isPeerNewEpochZxid` | 发 **TRUNC** 回滚到 `maxCommittedLog`（[L858](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LearnerHandler.java#L858)） |
| 落在 committedLog 区间 | `minCommittedLog <= peerLastZxid <= maxCommittedLog` | 发 **DIFF**，按 committedLog 续传（[L868](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LearnerHandler.java#L868)） |
| 落后太多 | 低于 `minCommittedLog` 或日志有缺口 | 尝试磁盘 txnlog+committedLog，仍不够则 **SNAP**（[L874](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LearnerHandler.java#L874) / [L920](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LearnerHandler.java#L920)） |

**细节追问**：为什么"新 leader 的 follower 有更多事务"反而要 TRUNC？——那些是旧 leader 上**未被 quorum 提交**的
proposal，新 leader 才是权威，必须砍掉。follower 收到 TRUNC 后调用
`FileTxnSnapLog.truncateLog`
（[FileTxnSnapLog.java:514](./zookeeper-server/src/main/java/org/apache/zookeeper/server/persistence/FileTxnSnapLog.java#L514)）截断日志。

**特殊点**：若 `peerLastZxid` 低 32 位为 0（`isPeerNewEpochZxid`），说明 follower 只有"新 epoch 标记"、
没有可截断的 txnlog，此时**不能 TRUNC，只能 DIFF/SNAP**（[L792](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LearnerHandler.java#L792)）。

---

### D3. `multi` 真的是原子的吗？怎么实现的

**是原子的，靠"同一 zxid + 预校验回滚 + 应用期整体短路"三重保证**：

1. **同一 zxid**：整个 multi 的每个子操作共用一个 zxid（[PrepRequestProcessor.java:877](./zookeeper-server/src/main/java/org/apache/zookeeper/server/PrepRequestProcessor.java#L877)），
   最终打包成一个 `MultiTxn`（[L930](./zookeeper-server/src/main/java/org/apache/zookeeper/server/PrepRequestProcessor.java#L930)）写进**一条**事务日志记录。
2. **预校验 + 回滚**：Prep 阶段先在影子 `ChangeRecord` 上校验所有子操作，任一失败就
   `rollbackPendingChanges`，把失败及后续操作标记为 error（[L919](./zookeeper-server/src/main/java/org/apache/zookeeper/server/PrepRequestProcessor.java#L919)）。
3. **应用期整体短路**：`DataTree` 应用 `MultiTxn` 时**先扫描是否存在 error 子事务**
   （[DataTree.java:1020](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L1020)）；一旦 `failed=true`，
   所有非 error 子事务都被改写为 `ErrorTxn` 而**不落地**
   （[L1061](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L1061)），只有 error 子事务被记录。

因此即使"前面几个 op 在 Prep 时已通过"，只要后面有一个失败，前面的效果也不会应用 —— 对外表现为
`MultiResponse` 里每个子结果分别是 OK/失败码，但**数据树要么全变要么全不变**。

---

### D4. 同一 session 的读会不会"越过"自己尚未提交的写

不会，这是 `CommitProcessor` 的职责
（[CommitProcessor.java:77](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/CommitProcessor.java#L77)）：

- 对每个请求判断 `needCommit(request) || pendingRequests.containsKey(sessionId)`
  （[L251](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/CommitProcessor.java#L251)）；
- 一旦某 session 有一个**未提交的写**，该 session 后续的读也会被压进 `pendingRequests`
  的 per-session 队列，**等对应 zxid 的 COMMIT 到达后才按顺序放行**。

这样保证**单会话 FIFO**：客户端不会读到自己还没提交的写之后的"更旧"状态。不同 session 之间没有这个约束。

**工程细节**：读多写少时，`maxReadBatchSize`（[L248](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/CommitProcessor.java#L248)）
限制一次连续处理多少读就要回头检查 commit，避免写入被读请求"饿死"。

---

### D5. 动态扩容 / reconfig 如何避免新旧配置各选一个 leader

Zab 用的是**联合共识（joint consensus）式**的过渡：

- 功能开关：`reconfigEnabled`（默认 `false`，[QuorumPeerConfig.java:73](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeerConfig.java#L73)）；
- 过渡期提案同时挂**旧配置**和**新配置**两个 QuorumVerifier
  （`Proposal.qvAcksetPairs`，[Leader.java:1317](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L1317)）；
- 提交条件是 `hasAllQuorums()`：**每个配置都必须各自满足 quorum**
  （[SyncedLearnerTracker.java:53](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/SyncedLearnerTracker.java#L53)）；
- 只有当"旧配置的 quorum + 新配置的 quorum"都确认后，reconfig 才提交，之后才切换到新配置
  （并用 designated leader 逻辑减少二次选举）。

这样过渡期间**任何一侧都无法单独凑够 quorum**，从根上杜绝"新旧配置各选一个 leader"。

---

### D6. 快照是"模糊快照（fuzzy snapshot）"吗？为什么仍然一致

是**模糊的**：快照由 `SyncRequestProcessor` 在后台线程异步触发
（[SyncRequestProcessor.java:182](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SyncRequestProcessor.java#L182)），
与写入并发；`DataTree.serialize`
（[DataTree.java:1411](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L1411)）
对每个节点是在其 `synchronized(n)` 内拷贝 data/children，所以不同节点处于**不同时间点**，不是某一瞬间的严格镜像
（源码注释见 [DataTree.java:1092](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L1092)）。

**为什么还一致**：快照会记录一个 `lastProcessedZxid`，它表示"这是某个 zxid 的合法前缀状态"；
恢复时用 `FileTxnSnapLog.restore`
（[FileTxnSnapLog.java:253](./zookeeper-server/src/main/java/org/apache/zookeeper/server/persistence/FileTxnSnapLog.java#L253)）
先加载快照，再回放该 zxid 之后的日志补齐。针对"父节点先被序列化、子节点随后增删"的边界，
代码会在回放时用 `setCversionPzxid` 修正 cversion/pzxid
（[DataTree.java:1626](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L1626)），避免状态错乱。

结论：**快照不追求瞬时一致，追求"可被日志补齐到一个确定 zxid"**。

---

### D7. 限流与背压：为什么"丢请求"不会破坏顺序

- **全局在途上限**：`globalOutstandingLimit` 默认 1000
  （[ZooKeeperServer.java:225](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L225) /
  [L1319](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1319)），防止请求无限堆积打爆内存。
- **RequestThrottler**（[RequestThrottler.java:140](./zookeeper-server/src/main/java/org/apache/zookeeper/server/RequestThrottler.java#L140)）：
  `in-process` 超阈值就睡眠限流；`dropStaleRequests` 默认 `true`
  （[L99](./zookeeper-server/src/main/java/org/apache/zookeeper/server/RequestThrottler.java#L99)），
  过期请求被丢弃并关闭连接。
- **顺序保证**：一旦某连接上有请求被丢弃，**该连接后续 in-flight 请求一并丢弃**
  （类注释 [L56](./zookeeper-server/src/main/java/org/apache/zookeeper/server/RequestThrottler.java#L56)），
  客户端看到连接关闭后重连重试，因此不会出现"乱序执行"。
- 另有 `maxClientCnxns` 限制单 IP 连接数，`BlueThrottle` 按 session 类型/权重做连接级限流。

**考点**：ZK 的背压是"**宁可丢弃+断连，也不无限排队**"，把压力反馈给客户端，而不是在服务端 OOM。

---

### D8. LocalSession 是什么？为什么要"升级"成 global session

`localSessionsEnabled` 默认 **关闭**（[QuorumPeerConfig.java:93](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeerConfig.java#L93)），
开启后 `LeaderSessionTracker.createSession`
（[LeaderSessionTracker.java:133](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LeaderSessionTracker.java#L133)）
会先创建**本地会话**：会话只记录在该节点，**不参与 quorum 复制**，从而省掉 createSession/closeSession 的写放大与延迟。

当这个会话需要"被全局感知"（例如要跨节点可见、或连接漂移到别的 server）时，就调用
`UpgradeableSessionTracker.upgradeSession`
（[UpgradeableSessionTracker.java:86](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/UpgradeableSessionTracker.java#L86)）
把它从 local tracker 摘除并纳入 global tracker（由 Leader 广播）。

**权衡**：local session 降低写放大、提升吞吐，但语义更弱（故障转移、跨节点可见性需要升级）；
所以默认关闭，需按场景开启。

---

### D9. Zab 与 Raft / Paxos 的关键区别（概念题）

- **角色模型**：Zab 是**主备（primary-backup）**，同一时刻只有一个 Leader 处理写；
  Raft 也是强 Leader，但日志复制与选举规则不同。
- **选主门槛**：Zab 选主比较 `(epoch, zxid, sid)`，**只有日志最全（zxid 最大）的节点才可能当选**
  （[FastLeaderElection.java:717](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/FastLeaderElection.java#L717)）；
  Raft 中任何拥有"大多数已提交日志"的节点都可当选，靠日志匹配（log matching）在 AppendEntries 时修复。
- **两阶段广播**：Zab 明确区分 **Proposal 阶段**（收集 quorum ACK）和 **Commit 阶段**（广播提交），
  且**严格按 zxid 顺序提交**（[Leader.java:978](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L978)）；
- **epoch 隔离**：Zab 用 epoch 显式隔离任期，配合持久化 `currentEpoch/acceptedEpoch` 防止旧 leader 复活；
- **形式化**：ZK 仓库自带 Zab 的 TLA+ 规范，便于模型验证（`zookeeper-specifications/protocol-spec/Zab.tla`）。

**一句话**：Zab 是为"主备 + 全序广播"优化的协议，语义上更接近"带 epoch 的两阶段主备复制"，
不是通用共识算法的直接实现。

---

## 运维调优与故障排查

> 这一组偏工程实战：如何在现场用四字命令 / metrics / 日志定位问题，以及常见故障的根因与处置。
> 四字命令的具体输出以 3.11 的 `zk_` 前缀 metrics 为准。

### O1. 线上"变慢 / 超时"，排查套路是什么

先用**只读命令**看全局健康度，再看日志，最后才动配置。核心入口是四字命令（4lw）：

```mermaid
flowchart TD
    A[ruok 是否存活] -->|imok| B[srvr/stat 看 Mode/Latency/Outstanding]
    A -->|无响应| Z[检查进程/端口/网络/GC]
    B --> C{Outstanding 持续高?}
    C -->|是| C1[处理不过来: 看 zk_avg_latency/磁盘 fsync/GC]
    C -->|否| D{Mode 是否频繁变化?}
    D -->|是| D1[选主风暴: 看 zabstate / voting_view / 网络分区]
    D -->|否| E[看 mntr: 连接/fd/watch/znode/数据量]
    E --> F[结合日志: fsync 告警 / JVM pause / TRUNC/SNAP]
```

**注意默认白名单**：4lw 里只有 `srvr` 默认开启（`isro` 在只读模式开启时开启），其余需要通过
`zookeeper.4lw.commands.whitelist` 显式放开
（[FourLetterCommands.java:194](./zookeeper-server/src/main/java/org/apache/zookeeper/server/command/FourLetterCommands.java#L194) /
`*` 全开 [L221](./zookeeper-server/src/main/java/org/apache/zookeeper/server/command/FourLetterCommands.java#L221)）。
生产建议只放开 `stat,ruok,conf,mntr` 等必要项。

另外可开启 **Admin HTTP**（`zookeeper.admin.enableServer`，默认端口 8080），
`/commands` 下提供 `snapshot`、`restore`、`zabstate`、`voting_view`、`watch` 等 REST 化入口
（[Commands.java:281](./zookeeper-server/src/main/java/org/apache/zookeeper/server/admin/Commands.java#L281)）。

---

### O2. `stat` / `mntr` 到底该看哪些字段

`stat` 输出的是 `ServerStats`
（[ServerStats.java:125](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ServerStats.java#L125)）：

```
Latency min/avg/max: ...
Received / Sent: ...
Connections: ...
Outstanding: ...
Zxid: 0x...
Mode: leader/follower/standalone
```

`mntr` 则把 metrics 以 `zk_` 前缀打印
（[MonitorCommand.java:59](./zookeeper-server/src/main/java/org/apache/zookeeper/server/command/MonitorCommand.java#L59)），
关键 gauge 在服务端注册
（[ZooKeeperServer.java:2010](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L2010)）：

| 指标 | 含义 | 异常信号 |
|---|---|---|
| `zk_outstanding_requests` | 在途请求数 | 持续高 → 处理不过来 / 下游磁盘慢 |
| `zk_avg_latency` / `max_latency` | 延迟 | 尖刺 → fsync/GC/网络 |
| `zk_num_alive_connections` | 活跃连接 | 暴涨 → 连接泄漏 / 重连风暴 |
| `zk_open_file_descriptor_count` vs `max_` | FD 使用 | 接近上限 → 连接/文件泄漏 |
| `zk_znode_count` / `approximate_data_size` | 数据规模 | 过大 → 快照大、启动/同步慢 |
| `zk_watch_count` | 服务端 watch 总数 | 过大 → 内存与通知压力 |
| `zk_global_sessions` / `local_sessions` | 会话数 | 异常高 → 会话风暴 |
| `zk_last/max_client_response_size` | 响应大小 | 过大 → 大节点/大响应 |

**考点**：能区分"延迟高"和"outstanding 高"——前者是单请求慢，后者是积压；两者根因不同。

---

### O3. 写延迟突然飙升，怎么判断是磁盘 fsync 抖动

ZK 的写必须落盘，理论上受 `fsync` 影响最大。关键开关与告警：

```java
// FileTxnLog.java:156  forceSync 默认 yes
private final boolean forceSync = !System.getProperty("zookeeper.forceSync", "yes").equals("no");
```

```java
// FileTxnLog.java:413-419  超过阈值打印告警
if (syncElapsedMS > fsyncWarningThresholdMS) {
    LOG.warn("fsync-ing the write ahead log in {} took {}ms which will adversely effect operation latency.", ...);
}
```

- `fsync.warningthresholdms` 默认 **1000ms**（[FileTxnLog.java:109](./zookeeper-server/src/main/java/org/apache/zookeeper/server/persistence/FileTxnLog.java#L109) 附近）；
- 日志出现上述告警 → 磁盘/文件系统慢（云盘抖动、IO 争用、`dataLogDir` 和快照/其他服务混盘）；
- **不要**为了"提速"把 `zookeeper.forceSync` 设成 `no`：那等于放弃 WAL 持久化，宕机/掉电会丢已提交写。

**处置**：事务日志独立 SSD/本地盘、避免与快照同盘、控制写入量、排查宿主机 IO、必要时换盘。

---

### O4. 怀疑 JVM/宿主机停顿，怎么发现

内置 `JvmPauseMonitor`（需开启）通过"睡眠 vs 实际时间"检测停顿
（[JvmPauseMonitor.java:51](./zookeeper-server/src/main/java/org/apache/zookeeper/server/util/JvmPauseMonitor.java#L51)）：

| 配置 | 默认 | 含义 |
|---|---|---|
| `jvm.pause.monitor` | 关 | 是否启用 |
| `jvm.pause.info-threshold.ms` | 1000 | 超过打 INFO |
| `jvm.pause.warn-threshold.ms` | 10000 | 超过打 WARN |
| `jvm.pause.sleep.time.ms` | 500 | 采样间隔 |

长停顿会直接导致：请求超时、心跳超时被判死、session 过期、甚至选主抖动。
**处置**：看 GC 日志、堆大小是否够（数据树 + 快照 + 连接 buffer 常驻内存）、换低停顿 GC、隔离 CPU/内存争用。

---

### O5. 快照 / 事务日志膨胀、磁盘写满怎么办

**自动清理**：`DatadirCleanupManager` 按 `autopurge.*` 定期清理，保留最近 N 个快照及对应日志
（[DatadirCleanupManager.java:31](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DatadirCleanupManager.java#L31)）。

| 配置 | 默认 | 说明 |
|---|---|---|
| `autopurge.purgeInterval` | **0（关闭）** | 单位默认小时 |
| `autopurge.snapRetainCount` | 3 | 至少保留 3 个 |

（[QuorumPeerConfig.java:108](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeerConfig.java#L108) /
[L338](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeerConfig.java#L338)）

**快照触发**：`snapCount` 默认 100000，且做了随机化（`snapCount/2 + rand`），避免所有节点同时快照
（[SyncRequestProcessor.java:143](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SyncRequestProcessor.java#L143) /
[ZooKeeperServer.java:224](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L224)）。

**手动清理**：`bin/zkCleanup.sh -n <count>`（底层 `PurgeTxnLog`
[PurgeTxnLog.java:173](./zookeeper-server/src/main/java/org/apache/zookeeper/server/PurgeTxnLog.java#L173)）。
**注意**：count 至少 3，别删正在使用的快照/日志；磁盘写满会导致整个集群拒写。

---

### O6. 会话大面积过期 / "会话风暴"怎么处理

`SessionTrackerImpl` 按 tick **批量**过期（[SessionTrackerImpl.java:158](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SessionTrackerImpl.java#L158)），
每次过期要：删临时节点 + 触发 Watch + 关连接（指标 `STALE_SESSIONS_EXPIRED`）。

**触发场景**：一次发布/网络抖动导致大量客户端同时断连；`sessionTimeout` 设置过短；`tickTime` 太小导致判定过激。

**风险**：瞬时大量写（删临时节点）+ 大量通知 → Leader/磁盘被打满，甚至引发二次故障。

**处置**：客户端重连**指数退避 + 抖动**；合理设置 `sessionTimeout`（服务端会 clamp 到
`[2*tickTime, 20*tickTime]`）；监控 `zk_global_sessions`、`zk_num_alive_connections`、`zk_outstanding_requests`；
必要时错峰发布。

---

### O7. 连接数暴涨 / 文件描述符耗尽如何排查

- **单 IP 连接上限**：`maxClientCnxns` 默认 **60**（[QuorumPeerConfig.java:86](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeerConfig.java#L86)）；
- **全局连接上限**：`zookeeper.maxCnxns`（[ServerCnxnFactory.java:47](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ServerCnxnFactory.java#L47)）；
- **FD 监控**：`zk_open_file_descriptor_count` / `zk_max_file_descriptor_count`。

**常见根因**：客户端频繁 `new ZooKeeper` 不复用、连接池配置错误、重连风暴、客户端 Watch 泄漏。
**处置**：复用单例客户端、连接池、提高 `ulimit -n`、用 `cons`/`dump` 看连接与未关闭会话、排查客户端。
**注意**：`maxClientCnxns=0` 表示不限制（谨慎）。

---

### O8. "选主反复 / Mode 抖动 / 集群不 available"怎么定位

**快速判断**：`srvr`/`stat` 的 `Mode` 是否在 `leader/follower/looking` 间抖动；
`mntr` 的 `zk_server_state`；Admin 的 `zabstate` / `voting_view`。

**常见根因**：

1. **网络分区/丢包**：follower 连不上 leader，心跳超时重新选主；
2. **GC 停顿或磁盘慢**：follower 同步慢、ACK 超时，被误判失联；
3. **配置不合理**：`initLimit/syncLimit * tickTime` 太小，正常同步被判失败；
4. **epoch 文件异常**：`currentEpoch/acceptedEpoch` 不一致导致启动/选主失败
   （[QuorumPeer.java:1211](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L1211) 附近）；
5. **新 leader 等不到 quorum 的 NEWLEADER ACK**，直接 shutdown 重选
   （[Leader.java:716](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L716)）。

**处置**：先修网络/磁盘/GC，**不要**只靠调大 `tickTime` 掩盖问题；结合 `LearnerHandler` 的 `DIFF/TRUNC/SNAP`
日志判断是"同步慢"还是"数据差太多"。

---

### O9. 生产配置调优 checklist

| 维度 | 建议 | 依据 |
|---|---|---|
| 时间参数 | `tickTime` 常用 2000ms；`sessionTimeout` 落在 `[2*tick,20*tick]` | [ZooKeeperServer.java:1415](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1415) |
| 持久化 | 生产 `zookeeper.forceSync=yes`；`dataLogDir` 独立盘 | [FileTxnLog.java:156](./zookeeper-server/src/main/java/org/apache/zookeeper/server/persistence/FileTxnLog.java#L156) |
| 快照 | `snapCount` 默认 100000；可用 `snapSizeLimitInKb` 控制 | [ZooKeeperServer.java:224](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L224) |
| 清理 | 开启 `autopurge.purgeInterval`，`snapRetainCount>=3` | [QuorumPeerConfig.java:108](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeerConfig.java#L108) |
| 连接 | `maxClientCnxns` 默认 60；按客户端规模调整 | [QuorumPeerConfig.java:86](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeerConfig.java#L86) |
| 请求保护 | `globalOutstandingLimit` 默认 1000；按需限流 | [ZooKeeperServer.java:225](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L225) |
| 数据规模 | 单 znode 控制在 KB 级；`jute.maxbuffer` 默认 1MB | [BinaryInputArchive.java:35](./zookeeper-jute/src/main/java/org/apache/jute/BinaryInputArchive.java#L35) |
| JVM | 堆足够容纳数据树；低停顿 GC；开启 pause monitor | [JvmPauseMonitor.java:51](./zookeeper-server/src/main/java/org/apache/zookeeper/server/util/JvmPauseMonitor.java#L51) |
| 拓扑 | 奇数节点；Observer 扩读；跨机架/可用区打散 | — |
| 可观测 | 开 `mntr`/metrics、四字命令白名单、Admin `/commands` | [Commands.java:281](./zookeeper-server/src/main/java/org/apache/zookeeper/server/admin/Commands.java#L281) |

---

## 真实故障剧本

> 下面 7 个剧本按"现象 → 关键日志/指标 → 排查路径 → 根因 → 处置 → 预防"组织。
> 日志文本取自源码中的实际打点格式，已标注出处，便于现场 grep。

**速查表**

| 症状 | 首查指标/命令 | 常见根因 |
|---|---|---|
| 写延迟飙升 | `zk_avg_latency`、`fsync` 告警 | 磁盘 / fsync 抖动 |
| Leader 反复退出、Mode 抖动 | `zabstate`、`voting_view`、NEWLEADER 日志 | 网络分区 / 同步慢 / GC |
| 连接被拒、FD 耗尽 | `connection_rejected`、FD gauge | 客户端连接泄漏 |
| 集群整体不可写 | 磁盘使用率、`No space left` | autopurge 未开 / 数据过大 |
| 大量 session 过期、写尖刺 | `zk_global_sessions`、`STALE_SESSIONS_EXPIRED` | 会话风暴 |
| 业务数据重复 / 进度错乱 | 客户端重试日志 | 非幂等 + 重发 |
| 新节点加入极慢 | `SNAP_COUNT`、Learner 同步日志 | 只能全量快照 |

---

### C1. 写延迟 P99 飙到数秒：fsync 抖动

**现象**：应用侧 `setData/create` 偶发数秒超时，集群不报错，`Mode` 正常。

**关键日志/指标**

```text
# 服务端 WARN（FileTxnLog.java:419）
fsync-ing the write ahead log in /data/zk/log/... took 2345ms which will adversely effect operation latency.
```

```text
# mntr
zk_avg_latency     8
zk_max_latency     3120
zk_outstanding_requests  1200
```

**排查路径**

1. `srvr` 看 `Mode` 正常、`Outstanding` 持续偏高 → 不是选主问题；
2. grep 日志出现 `fsync-ing the write ahead log ... took >1000ms` → 定位到磁盘；
3. 比对 `dataLogDir` 与快照盘/其他服务是否同盘，看宿主机 IO util、云盘 burst 额度。

**根因**：事务日志 `fsync` 变慢（云盘抖动 / IO 争用 / 快照写同一块盘）。

**处置**：事务日志换独立 SSD；错峰快照；降低写入放大。

**预防**：监控 `fsync.warningthresholdms`（默认 1000ms）告警；`dataLogDir` 独立盘。

> 反例：把 `zookeeper.forceSync` 设成 `no` 只是让 `fsync` 跳过，**宕机会丢已提交写**
> （[FileTxnLog.java:156](./zookeeper-server/src/main/java/org/apache/zookeeper/server/persistence/FileTxnLog.java#L156)），生产严禁。

---

### C2. 集群反复选主、Leader 刚当选就退出

**现象**：`Mode` 在 `looking/leading/following` 之间抖动，客户端频繁 `Disconnected`，偶发 `Expired`。

**关键日志/指标**

```text
# Leader 等不到 quorum 的 NEWLEADER ACK（Leader.java:718）
Lead shutdown: Waiting for a quorum of followers, only synced with sids: [ 2 ]

# Leader 失去 quorum（Leader.java:836）
Not sufficient followers synced, only synced with sids: [ 1, 2 ]

# Learner 同步慢（LearnerHandler.java:806 / 573）
Synchronizing with Learner sid: 3 maxCommittedLog=0x... minCommittedLog=0x... peerLastZxid=0x...
Sending snapshot last zxid of peer is 0x..., zxid of leader is 0x..., 8 concurrent snapshot sync, snapshot sync was not exempt from throttle
```

**排查路径**

1. `zabstate` / `voting_view` / `mntr zk_server_state` 确认是否在反复 LOOKING；
2. 看 `LearnerHandler`：是 `DIFF`（差得少）还是 `SNAPSHOT`（差太多）；
3. 同时检查网络（丢包/分区）、磁盘（同步时快照慢）、`JvmPauseMonitor` 是否报长停顿。

**根因**：follower 同步太慢或网络不通，导致新 leader 凑不齐 quorum 的 NEWLEADER ACK，
`Leader.lead()` 直接 `shutdown` 重选（[Leader.java:716](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L716)）。

**处置**：先修网络/磁盘/GC；数据量过大则先扩容磁盘、缩短停机时间；再评估 `initLimit/syncLimit`。
**不要**只调大 `tickTime` 掩盖问题。

**预防**：监控选主次数（`election_count` 类指标）、Learner 同步耗时、`SNAP_COUNT`、网络质量。

---

### C3. 客户端大量 "Too many connections"、FD 打满

**现象**：部分客户端连不上，报连接被关闭；服务端 FD 使用率接近上限。

**关键日志/指标**

```text
# 服务端 WARN（NettyServerCnxnFactory.java:223 / NIOServerCnxnFactory.java:269）
Too many connections from /10.0.0.12 - max is 60
```

```text
# mntr
zk_num_alive_connections          18000
zk_open_file_descriptor_count     102000
zk_max_file_descriptor_count      1048576
# metric
connection_rejected
```

**排查路径**

1. `cons`/`dump` 看连接分布，是否集中在少数 IP；
2. 对照 `maxClientCnxns`（默认 60/IP，[QuorumPeerConfig.java:86](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeerConfig.java#L86)）；
3. 看客户端是否每次请求 `new ZooKeeper`、是否连接池配置错误、是否发生重连风暴。

**根因**：客户端未复用连接 / 每请求新建客户端 / 重连风暴。

**处置**：客户端改成单例/连接池；提高 `ulimit -n`；按业务规模评估 `maxClientCnxns`。
（`maxClientCnxns=0` 表示不限，慎用；另有全局 `zookeeper.maxCnxns`。）

**预防**：接入连接数告警；客户端 SDK 层强制复用；压测验证连接模型。

---

### C4. 磁盘被写满，集群整体不可写

**现象**：突然所有写失败，客户端大量超时/连接异常；服务端日志出现 IO 异常。

**关键日志/指标**

```text
# 服务端 ERROR（文件系统返回）
java.io.IOException: No space left on device
    at org.apache.zookeeper.server.persistence.FileTxnLog.append(...)

# 快照线程被跳过（SyncRequestProcessor.java:188）
Too busy to snap, skipping
```

```text
# 主机
/data 使用率 100%
```

**排查路径**

1. 看 `dataDir` / `dataLogDir` 使用率与 inode；
2. 确认 `autopurge.purgeInterval` 是否为 **0（默认关闭）**
   （[QuorumPeerConfig.java:109](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeerConfig.java#L109)）；
3. 看快照数量与大小是否异常增长（数据量/临时节点暴增）。

**根因**：从未清理的历史快照/日志堆积；或单节点数据过大。

**处置**：立即扩容/清理（`bin/zkCleanup.sh -n 3`，至少保留 3 个，**不要删正在用的快照**）；
开启 autopurge；排查临时节点/大节点写入来源。

**预防**：磁盘与 inode 双告警；设置 `autopurge.snapRetainCount` 与 `purgeInterval`；
监控 `zk_approximate_data_size` 与 `zk_znode_count`。

---

### C5. 发布后会话风暴：临时节点被批量删除、写入尖刺

**现象**：一次滚动发布后，Leader 写入陡增、延迟抖动，大量锁/临时节点瞬间失效。

**关键日志/指标**

```text
# 服务端 INFO（ZooKeeperServer.java:752）
Expiring session 0x10000a3f2e1, timeout of 10000ms exceeded
# 连续大量出现

# 客户端 WARN（ClientCnxn.java:1237 / 1410）
Client session timed out, have not heard from server in 7000ms for session id 0x10000a3f2e1
Unable to reconnect to ZooKeeper service, session 0x10000a3f2e1 has expired
```

```text
# metrics
stale_sessions_expired  ↑
zk_outstanding_requests ↑
```

**排查路径**

1. 时间线对齐发布/网络事件；
2. 统计 `Expiring session` 速率与 `stale_sessions_expired`；
3. 检查客户端是否同一时刻全部断连、是否无退避地重连。

**根因**：大量客户端同时断连超过 `sessionTimeout` → 服务端**按 tick 批量过期**
（[SessionTrackerImpl.java:158](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SessionTrackerImpl.java#L158)），
集中删临时节点 + 触发 Watch，形成写风暴。

**处置**：客户端重连**指数退避 + 抖动**；分批次发布；适当放宽 `sessionTimeout`（注意服务端 clamp 到
`[2*tick,20*tick]`）；必要时临时扩容磁盘/限流。

**预防**：会话数、过期速率告警；客户端统一重连策略；避免所有实例同时重启。

---

### C6. 业务数据重复 / 进度错乱：重试不幂等

**现象**：网络抖动后，同一任务被执行两次；顺序节点出现"重复"；部分 `setData` 版本冲突。

**关键日志/指标**

```text
# 客户端 WARN（ClientCnxn.java:1312 / 1410）
State change: DISCONNECTED
Unable to reconnect to ZooKeeper service, session 0x... has expired
# 应用侧随后出现
KeeperErrorCode = NodeExists / BadVersion / NotEmpty
```

**排查路径**

1. 确认是否在 `Disconnected` 后重发了未确认请求；
2. 排查业务是否把 create/setData 当幂等操作；
3. 看是否有长耗时操作跨越了 session 过期。

**根因**：ZK 客户端会在重连后重发未确认请求，ZK **不保证 exactly-once**（见 Q9）。
`create` 顺序节点、非幂等 `setData` 在超时重试时可能被应用两次。

**处置**：业务做幂等——用 `Stat.version` 做 CAS；用固定名称节点 + 捕获 `NodeExists`；
分布式锁/选主用临时顺序节点并按前驱 watch；关键写加业务去重键。

**预防**：客户端封装统一幂等模板；避免在 ZK 上做重逻辑；对可重试异常做分类处理。

---

### C7. 新节点加入极慢：只能全量 SNAP 同步

**现象**：扩容/重启的 follower 长时间 `LOOKING`→同步，启动后落后很久；期间 `Mode` 抖动。

**关键日志/指标**

```text
# LearnerHandler.java:806
Synchronizing with Learner sid: 4 maxCommittedLog=0x1a0000002f minCommittedLog=0x1a00000010
  lastProcessedZxid=0x1a0000a1c3 peerLastZxid=0x19000000ff
# 只能发快照（LearnerHandler.java:573）
Sending snapshot last zxid of peer is 0x19000000ff, zxid of leader is 0x1a0000a1c3,
  send zxid of db as 0x1a0000a1c3, 4 concurrent snapshot sync, snapshot sync was not exempt from throttle
```

**排查路径**

1. 对比 `peerLastZxid` 与 `minCommittedLog/txnLog` 范围，判断为何不能 DIFF；
2. 看 `SNAP_COUNT`、并发快照数、快照大小与磁盘读带宽；
3. 看该节点是否停机过久 / 数据写入太快。

**根因**：follower 落后超出 leader 能提供的 `committedLog`（内存队列，
[ZKDatabase.java:98](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZKDatabase.java#L98)）
与磁盘 txnlog 范围（`zookeeper.txnLogSizeLimitInKb`，
[FileTxnLog.java:123](./zookeeper-server/src/main/java/org/apache/zookeeper/server/persistence/FileTxnLog.java#L123)），
只能全量快照；快照大 + 并发同步被限流 → 很慢。

**处置**：缩短节点停机时间；提升磁盘/网络；控制数据规模与写入速率；
必要时调大 txnlog 保留（代价是磁盘）或错峰扩容。

**预防**：扩容前预热/分批；监控 `SNAP_COUNT`、同步时长、快照大小；避免长时间停机。

---

## 手写场景设计题

> 本节已拆分到独立文档 [DESIGN_PATTERNS.md](/posts/zookeeper/zookeeper-design-patterns/)，包含通用正确性清单 + 6 道手写设计题
> （分布式锁、Leader 选举、配置中心、FIFO 队列、双屏障、计数器/限流）。
> 代码与失败模式请以独立文档为准。

## 面试官收尾建议

如果候选人能答出以下几点，基本是"真读过源码"而非背八股：

1. 清楚 **zxid = epoch + counter** 以及它在选主 / 脑裂中的作用；
2. 能画出 **Leader / Follower 两条处理链**，并说清 `tryToCommit` 的"顺序 + quorum"双条件；
3. 知道**读默认可能 stale**、`sync()` 的语义；
4. 知道 Watch **触发在写路径**、客户端 **SetWatches 重注册**；
5. 知道 **WAL 先于可见**、快照只是加速恢复；
6. 有"ZK 不适合大对象 / 高写吞吐"的工程判断。
