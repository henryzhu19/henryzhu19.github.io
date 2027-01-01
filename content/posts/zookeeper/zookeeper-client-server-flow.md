---
title: "Apache ZooKeeper 客户端到服务端全流程图示"
date: 2026-12-02T21:19:40+08:00
lastmod: 2026-12-02T21:19:40+08:00
draft: false
categories: ["ZooKeeper"]
tags: ["ZooKeeper", "源码"]
series: ["ZooKeeper 源码解析"]
order: 2
ShowToc: false
---
> 从 [ARCHITECTURE.md](/posts/zookeeper/zookeeper-architecture/) 第 12 节独立而来，基于仓库 `master` 分支（`3.11.0-SNAPSHOT`）源码整理。
> 文中链接为仓库内相对路径；行号以当前版本为准，升级后可能漂移。

## 目录

- [1. 全链路总览](#1-全链路总览)
- [2. 连接建立与会话创建](#2-连接建立与会话创建)
- [3. 写请求全流程](#3-写请求全流程以客户端连-follower-为例)
- [4. 读请求 + Watch 注册 / 通知](#4-读请求--watch-注册--通知)
- [5. 会话保活、过期与重连](#5-会话保活过期与重连)
- [6. 客户端内部线程与队列模型](#6-客户端内部线程与队列模型)
- [7. 全流程源码索引](#7-全流程源码索引)
- [8. Leader 切换期间的请求处理](#8-leader-切换期间的请求处理)
- [9. Observer 视角的 Leader 切换](#9-observer-视角的-leader-切换)
- [10. 只读模式的切换与降级](#10-只读模式的切换与降级)

---

## 1. 全链路总览

```mermaid
flowchart LR
    subgraph Client[客户端进程]
      API[ZooKeeper API<br/>同步 / 异步]
      CNXN[ClientCnxn]
      ST[SendThread<br/>连接 / 收发 / 心跳 / 重连]
      ET[EventThread<br/>回调与 Watch 串行分发]
      OQ[(outgoingQueue<br/>待发送)]
      PQ[(pendingQueue<br/>待响应)]
      API --> CNXN
      CNXN --> ST
      CNXN --> ET
      ST --> OQ
      ST --> PQ
    end

    subgraph Server[服务端进程]
      NC[ServerCnxn<br/>NIOServerCnxn / NettyServerCnxn]
      RT[RequestThrottler]
      PIPE[RequestProcessor 链]
      DB[(ZKDatabase / DataTree)]
      WAL[FileTxnLog]
      SNAP[FileSnap]
    end

    OQ -->|TCP 二进制帧| NC
    NC --> RT --> PIPE
    PIPE -->|读| DB
    PIPE -->|写| DB
    DB --> WAL
    DB --> SNAP
    PIPE -->|Response xid| NC
    NC -->|TCP| ST
    DB -->|写事务触发 Watch| NC
    NC -->|NOTIFICATION_XID| ST
    ST -->|queueEvent| ET
    ET -->|回调| API
```

## 2. 连接建立与会话创建

```mermaid
sequenceDiagram
    participant C as Client SendThread
    participant N as ServerCnxn
    participant Z as ZooKeeperServer
    participant S as SessionTracker
    participant P as RequestPipeline
    participant F as FinalRequestProcessor

    C->>N: TCP 建连 + ConnectRequest(sessId=0, lastZxid, timeout, readOnly)
    N->>Z: processConnectRequest
    Z->>Z: 校验 readOnly / lastZxid 是否超前 / clamp timeout
    Z->>S: createSession(timeout) 生成 sessionId + passwd
    S-->>Z: sessionId
    Z->>P: submitRequest(OpCode.createSession)
    Note over P: 全局会话经 Leader 复制<br/>本地会话仅本机处理
    P->>F: 管道提交后进入 Final
    F->>N: finishSessionInit 构造 ConnectResponse
    N-->>C: ConnectResponse(sessionId, passwd, timeout)
    C->>C: 保存会话，readTimeout = 2/3 × timeout
    Note over C: 重连时追加 SetWatches(lastZxid)<br/>重新注册本地 Watch
```

**关键点**

- 服务端会拒绝 `lastZxidSeen` 比本机新的客户端，让它换一个更新的节点
  （[ZooKeeperServer.java:1525](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1525)）；
- sessionTimeout 被 clamp 到 `[2*tickTime, 20*tickTime]`
  （[ZooKeeperServer.java:1541](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1541)）；
- 会话建立完成前会 `disableRecv()`，避免提前收包
  （[ZooKeeperServer.java:1552](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1552)）；
- 客户端在 `ClientCnxnSocket.readConnectResult` 中解析 `ConnectResponse`
  （[ClientCnxnSocket.java:131](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxnSocket.java#L131)）。

## 3. 写请求全流程（以客户端连 Follower 为例）

```mermaid
sequenceDiagram
    participant C as Client
    participant F as Follower
    participant L as Leader
    participant LS as LeaderLog SyncAck
    participant O as Other Followers
    participant P as Commit + Final
    participant D as DataTree

    C->>F: 写请求(xid)
    F->>F: processPacket → RequestThrottler → firstProcessor
    F->>L: FollowerRequestProcessor 转发写
    L->>L: LeaderRequestProcessor → PrepRequestProcessor<br/>生成 txn + zxid
    L->>LS: 本地写事务日志
    LS-->>L: 本地 ACK（Leader 自投一票）
    L->>O: PROPOSAL 广播(zxid)
    O->>O: SyncRequestProcessor 落盘
    O-->>L: ACK(zxid)
    L->>L: processAck → tryToCommit<br/>检查顺序 + quorum
    L->>O: COMMIT 广播
    L->>P: Leader CommitProcessor → Final
    P->>D: apply txn
    O->>P: Follower CommitProcessor → Final
    P->>D: apply txn
    F-->>C: Response(xid, zxid)
    C->>C: pendingQueue 按 xid 匹配 → finishPacket
```

**关键点**

- 写请求在 Follower 上先**转发**给 Leader（[FollowerZooKeeperServer.java:66](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/FollowerZooKeeperServer.java#L66)）；
- Leader 本地落盘后由 `AckRequestProcessor` 计入自己的 ACK
  （[AckRequestProcessor.java:44](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/AckRequestProcessor.java#L44)）；
- 只有 `hasAllQuorums()` 且按 zxid 顺序才提交
  （[Leader.java:970](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L970)）；
- 客户端连 Leader 时没有转发步骤，其余链路相同；
- 响应按 `xid` 严格顺序匹配，`pendingQueue` 里队首必须对应（[ClientCnxn.java:935](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L935)）。

## 4. 读请求 + Watch 注册 / 通知

```mermaid
sequenceDiagram
    participant C as Client API
    participant S as SendThread
    participant N as ServerCnxn
    participant D as DataTree
    participant W as WatchManager
    participant E as EventThread

    C->>S: getData(path, watcher)
    S->>N: Request
    N->>D: FinalRequestProcessor → getData
    D->>D: addWatch(path, watcher)
    D-->>N: data + Stat
    N-->>S: Response
    S->>S: finishPacket → watchRegistration.register
    Note over D: 之后某次写提交
    D->>W: setData → triggerWatch(NodeDataChanged)
    W->>N: watcher.process(event)
    N-->>S: NOTIFICATION_XID + WatchedEvent
    S->>E: queueEvent
    E->>C: watcher.process(event) 串行回调
    Note over C: Watch 已一次性移除<br/>必须重新注册 + 重读
```

**关键点**

- 读在本地节点执行，不经过 Leader（可能读到滞后值，见 [INTERVIEW.md](/posts/zookeeper/zookeeper-interview/) 的 Q5）；
- Watch 注册发生在读路径，**触发发生在写路径**
  （[DataTree.java:689](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L689)）；
- 服务端把事件以 `NOTIFICATION_XID` 发给客户端
  （[NettyServerCnxn.java:180](./zookeeper-server/src/main/java/org/apache/zookeeper/server/NettyServerCnxn.java#L180)）；
- 客户端只有收到成功响应后才会在本地登记 Watch
  （[ClientCnxn.java:749](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L749)）。

## 5. 会话保活、过期与重连

```mermaid
flowchart TD
    A[连接建立] --> B[SendThread 定时发送 ping]
    B --> C{readTimeout 内收到响应?}
    C -->|是| B
    C -->|否| D[关闭连接<br/>HostProvider 选下一个地址]
    D --> E[携带 sessionId + passwd 重连]
    E --> F{服务端校验会话}
    F -->|有效| G[续期会话 + SetWatches 重注册]
    G --> B
    F -->|已过期| H[ConnectResponse 返回无效<br/>客户端 KeeperState.Expired]
    H --> I[业务需重建会话与临时节点]

    subgraph Server
      J[SessionTracker 按 tick 批量过期] --> K[删除临时节点 + 触发 Watch + 关闭连接]
    end
```

**关键点**

- `readTimeout = 2/3 × negotiatedSessionTimeout`，ping 间隔约为 `readTimeout/2`
  （[ClientCnxn.java:1420](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1420) /
  [L1253](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1253)）；
- 服务端 `touchSession` 续期，过期由 `SessionTrackerImpl` 批量执行
  （[SessionTrackerImpl.java:158](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SessionTrackerImpl.java#L158)）；
- 重连时客户端用 `SetWatches/SetWatches2` 带上 `lastZxid` 重注册
  （[ClientCnxn.java:1029](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1029)）。

## 6. 客户端内部线程与队列模型

```mermaid
flowchart LR
    subgraph Caller[调用线程]
      API[ZooKeeper API]
    end

    API -->|queuePacket| OQ[(outgoingQueue)]
    API -->|同步调用等待| WAIT[packet.finished]
    OQ --> ST[SendThread]
    ST -->|readResponse| PQ[(pendingQueue)]
    PQ -->|同步: notifyAll| WAIT
    PQ -->|异步: queuePacket| ET[EventThread]
    ET -->|串行执行回调 / Watcher| API
    ST -->|ping / 重连| ST
```

- **同步请求**：调用线程阻塞在 `packet.wait()`，`finishPacket` 唤醒
  （[ClientCnxn.java:1572](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1572)）；
- **异步请求 / Watch**：统一进 `EventThread` 串行执行，保证回调有序。

## 7. 全流程源码索引

| 环节 | 关键类 / 方法 |
|---|---|
| 建连握手 | [ZooKeeperServer.processConnectRequest:1488](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1488) |
| 创建会话 | [ZooKeeperServer.createSession:1110](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1110) |
| 会话响应 | [ZooKeeperServer.finishSessionInit:1158](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1158) |
| 收包入链 | [ZooKeeperServer.processPacket:1731](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1731) |
| 限流 | [ZooKeeperServer.submitRequest:1229](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1229) → `RequestThrottler` |
| 写转发 | [FollowerZooKeeperServer:66](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/FollowerZooKeeperServer.java#L66) |
| 提案 / 提交 | [ProposalRequestProcessor:68](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/ProposalRequestProcessor.java#L68) / [Leader.processAck:1054](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L1054) |
| 应用事务 | [FinalRequestProcessor.processRequest:148](./zookeeper-server/src/main/java/org/apache/zookeeper/server/FinalRequestProcessor.java#L148) |
| 读 + Watch 注册 | [DataTree.getData:720](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L720) |
| Watch 触发 | [DataTree.setData:658](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L658) → [WatchManager.triggerWatch:140](./zookeeper-server/src/main/java/org/apache/zookeeper/server/watch/WatchManager.java#L140) |
| 通知下发 | [NettyServerCnxn.process:168](./zookeeper-server/src/main/java/org/apache/zookeeper/server/NettyServerCnxn.java#L168) / [NIOServerCnxn.process:710](./zookeeper-server/src/main/java/org/apache/zookeeper/server/NIOServerCnxn.java#L710) |
| 客户端收响应 | [ClientCnxn.readResponse:890](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L890) |
| 客户端回调 | [ClientCnxn.finishPacket:746](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L746) / [EventThread:494](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L494) |
| 会话过期 | [SessionTrackerImpl.run:158](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SessionTrackerImpl.java#L158) |

## 8. Leader 切换期间的请求处理

> 结论先行：**切换窗口内没有节点能承诺写**。客户端看到的是 `CONNECTIONLOSS`；已提交的写不会丢，
> 旧 leader 未提交的 proposal 会被丢弃；客户端重试可能重复，业务必须幂等。

```mermaid
sequenceDiagram
    participant C as Client
    participant OL as Old Leader
    participant F as Follower
    participant E as Election
    participant NL as New Leader

    C->>OL: 正常读 / 写
    OL->>OL: 崩溃 / GC 假死 / 失去 quorum
    Note over OL: Leader.shutdown<br/>closeAllConnections + zk.shutdown
    Note over C: 连接断开<br/>SendThread.cleanup 将 pending/outgoing 请求置为 CONNECTIONLOSS
    F->>F: followLeader 退出 → Learner.shutdown<br/>closeAllConnections + zk.shutdown
    F->>E: 状态切到 LOOKING，进入 FastLeaderElection
    C->>F: 重连（携带 sessionId + passwd）
    F-->>C: 节点尚未就绪，连接被关闭
    C->>C: HostProvider 轮询下一个地址
    E->>NL: 选出新 Leader（epoch + 1）
    NL->>NL: waitForEpochAck → 广播 NEWLEADER
    NL->>F: DIFF / TRUNC / SNAP 同步
    F-->>NL: UPTODATE
    NL->>NL: startZkServer → 进入 BROADCAST
    C->>NL: 重连成功 → ConnectResponse
    C->>NL: SetWatches(lastZxid) 重新注册 Watch
    C->>NL: 应用层重试此前失败的请求
```

### 8.1 切换期间请求会变成什么

```mermaid
flowchart TD
    A[请求遇到 Leader 切换] --> B{请求处于什么状态}
    B -->|已发送、未收到响应| C[ConnectionLoss<br/>可能已提交，也可能没提交]
    B -->|尚未发送| D[随 cleanup 一起失败<br/>或重连后再发送]
    B -->|切换后新建请求| E[客户端排队等待重连]
    C --> F[应用层决定是否重试]
    D --> F
    E --> G{session 是否过期}
    G -->|未过期| H[重连成功后续期<br/>SetWatches 恢复 Watch]
    G -->|已过期| I[SessionExpired<br/>临时节点已被删除]
    F --> J{业务是否幂等}
    J -->|否| K[可能重复执行<br/>用版本 CAS / 唯一键兜底]
    J -->|是| L[安全重试]
    H --> M[继续处理]
```

### 8.2 各角色在切换窗口的行为

| 角色 | 行为 |
|---|---|
| 旧 Leader | `Leader.shutdown`：`closeAllConnections` + `zk.shutdown`；未提交 proposal 不会生效（[Leader.java:861](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L861)） |
| Follower / Observer | `Learner.shutdown`：关闭客户端连接 + `zk.shutdown`，回到 `LOOKING` 参与选举（[Learner.java:910](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Learner.java#L910) / [QuorumPeer.java:1528](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L1528)） |
| 新 Leader | 必须等 `waitForEpochAck` + `NEWLEADER` quorum ACK，再 `startZkServer` 才对外服务（[Leader.java:716](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L716) / [L741](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L741)） |
| 客户端 | `cleanup()` 把 pending/outgoing 请求置 `CONNECTIONLOSS`（[ClientCnxn.java:1374](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1374) / [L803](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L803)）；重连时带 `sessionId + passwd + lastZxid`，并用 `SetWatches` 恢复 Watch（[L1029](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1029)） |
| 只读降级 | 若开启 `readonlymode.enabled`，LOOKING 节点在 `max(2000, tickTime)` 宽限期后启动 `ReadOnlyZooKeeperServer`，只服务读、拒绝写（[QuorumPeer.java:1532](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L1532)） |

### 8.3 关键机制

1. **已提交不丢**：commit 需要 quorum ACK，新 leader 必然包含所有已提交事务；
2. **未提交会丢**：旧 leader 上未达到 quorum 的 proposal 会被丢弃，落后 follower 在同步时被 `TRUNC`
   （[LearnerHandler.java:858](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LearnerHandler.java#L858)）；
3. **客户端不会自动重试**：已发送请求被置为 `CONNECTIONLOSS`，是否重试由应用决定；
4. **session 在 timeout 内可恢复**：临时节点与 Watch 不丢；超过 timeout 则 `Expired`，临时节点被清；
5. **防止连到落后节点**：服务端拒绝 `lastZxidSeen` 比自己新的客户端，要求换节点
   （[ZooKeeperServer.java:1525](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1525)）。

## 9. Observer 视角的 Leader 切换

> Observer 是**只读副本**：不投票、不参与写 ACK，因此切主时它既不会当选，也不影响 quorum；
> 它只需重新找到 Leader（或 ObserverMaster）并把数据追平。

```mermaid
sequenceDiagram
    participant C as Client
    participant O as Observer
    participant OM as ObserverMaster
    participant OL as Old Leader
    participant E as Election
    participant NL as New Leader

    C->>O: 读 / 写请求
    Note over O: 写请求由 ObserverRequestProcessor 转发给 Leader<br/>读请求在本地 DataTree 执行
    O->>OL: 订阅 INFORM / 转发写
    OL-->>O: INFORM / COMMIT（Observer 不回 ACK）

    OL->>OL: 崩溃 / 失去 quorum
    Note over OL: Leader.shutdown
    OL-->>O: 连接断开
    Note over O: observeLeader 退出 → shutdown<br/>closeAllConnections + zk.shutdown
    O->>E: 状态 → LOOKING（只学习选举结果，不投票）
    E->>NL: 投票选出新 Leader（epoch + 1）

    alt 直连 Leader
        O->>NL: findLearnerMaster 返回 Leader，连接并发送 OBSERVERINFO
        NL->>O: DIFF / TRUNC / SNAP
    else 配置了 observerMasterPort
        O->>OM: 轮询选择一个 ObserverMaster
        OM->>NL: 作为 Follower 已连上新 Leader
        OM-->>O: 转发 COMMIT / 提供同步数据
    end

    Note over O,NL: 同步完成（Observer 不发送 ACK，不阻塞提交）
    NL-->>O: INFORM / COMMIT
    C->>O: 重连（sessionId + passwd）→ 继续读
```

### 9.1 Observer 连谁：Leader 还是 ObserverMaster

```mermaid
flowchart TD
    A[Observer 需要重新同步] --> B{配置了 observerMasterPort?}
    B -->|否| C[findLearnerMaster 返回当前 Leader]
    B -->|是| D[observerMasters 列表轮询<br/>可指定 nextLearnerMaster]
    C --> E[OBSERVERINFO → DIFF/TRUNC/SNAP]
    D --> F[连接某个 Follower 上的 ObserverMaster]
    F --> E
    E --> G[进入 BROADCAST<br/>接收 INFORM/COMMIT]
```

| 维度 | 直连 Leader | 经 ObserverMaster |
|---|---|---|
| 适用 | 未配置 `observerMasterPort` | Follower 配置了 `observerMasterPort` |
| 广播压力 | 全部压在 Leader 上 | 由 Follower 分担 Observer 广播 |
| 同步数据源 | Leader 的 committedLog / txnlog / snapshot | ObserverMaster 缓存的 proposal/commit 队列 |
| 切主时 | 重连新 Leader 并重新同步 | 宿主的 Follower 重连新 Leader；`om.stop()` 后按配置重启，Observer 重新选 master |

### 9.2 关键点

1. **不投票**：选举只让 `PARTICIPANT` 投票；Observer 的 `learningState()` 始终返回 `OBSERVING`
   （[FastLeaderElection.java:835](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/FastLeaderElection.java#L835)）；
2. **不参与 ACK**：Leader 对 Observer 只发 `INFORM/COMMIT`，不等待其 ACK
   （[Leader.inform:1245](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L1245) /
   [sendObserverPacket:1206](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L1206)）；
3. **写仍转发**：Observer 上的写请求由 `ObserverRequestProcessor` 转发给 Leader
   （[ObserverRequestProcessor.java:92](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/ObserverRequestProcessor.java#L92)）；
4. **切主流程**：`observeLeader()` 退出 → `Learner.shutdown()` 关闭客户端连接并 `zk.shutdown`
   （[Learner.java:910](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Learner.java#L910)）→
   `updateServerState()` → `LOOKING`（[QuorumPeer.java:1658](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L1658)）→
   选出 leader 后 Observer 重新进入 `OBSERVING`；
5. **ObserverMaster**：由 Follower 托管，内部保留约 32MB 的 proposal/commit 队列用于 Observer 同步
   （`zookeeper.observerMaster.sizeLimit`，[ObserverMaster.java:87](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/ObserverMaster.java#L87)）；
   Follower 失去 leader 时在 `finally` 中 `om.stop()`，重连新 leader 后若配置了端口则重新 `om.start()`
   （[Follower.java:115](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Follower.java#L115) /
   [L135](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Follower.java#L135)）；
6. **防惊群**：Observer 重新选主/重连有抖动，`zookeeper.observer.election.DelayMs` 默认 200ms
   （[Observer.java:66](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Observer.java#L66)），
   `zookeeper.observer.reconnectDelayMs` 默认 0；
7. **客户端影响**：Observer 断开时客户端看到 `ConnectionLoss`；重连后可继续读，写仍转发 Leader；
   Observer 可能比 Leader 更落后，强一致读仍需 `sync()` 或读 Leader。

## 10. 只读模式的切换与降级

> 只读模式用于"节点与 quorum 失联、但本地已有数据仍可读"的场景。**默认关闭**，需要服务端
> `readonlymode.enabled=true`，且客户端显式开启 `canBeReadOnly=true`；否则客户端会被直接拒绝。

```mermaid
sequenceDiagram
    participant C as Client
    participant P as Partitioned Peer
    participant Q as Quorum
    participant RO as ReadOnlyServer

    C->>P: 正常读 / 写
    P->>Q: 跟随 Leader / 转发写
    Q-->>P: INFORM / COMMIT
    Note over P,Q: 网络分区：P 与 quorum 失联
    P->>P: followLeader 退出 → Learner.shutdown<br/>closeAllConnections + zk.shutdown
    P->>P: 状态 → LOOKING
    Note over P: readonlymode.enabled = true
    P->>RO: 创建 ReadOnlyZooKeeperServer
    Note over RO: 等待 max(2000, tickTime)<br/>期间若选主完成则不启动
    RO->>RO: 仍 LOOKING → startup()<br/>setZooKeeperServer(roZk)
    C->>RO: 重连 ConnectRequest(readOnly=true)
    RO-->>C: ConnectResponse(readOnly=true)
    Note over C: 状态 CONNECTEDREADONLY<br/>事件 KeeperState.ConnectedReadOnly
    C->>RO: getData / getChildren / exists
    RO-->>C: 本地 DataTree 数据（可能滞后）
    C->>RO: create / setData / multi / sync
    RO-->>C: NOTREADONLY
    Note over RO: 只接受 local session<br/>global session 重连被拒绝
    Q->>P: 重新连上 quorum / 新 Leader 产生
    P->>RO: roZk.shutdown()
    Note over RO: setZooKeeperServer(null)<br/>closeAllConnections
    C->>P: 重连到 RW 节点 → CONNECTED
    C->>P: 写请求恢复
```

### 10.1 降级决策流程

```mermaid
flowchart TD
    A[Peer 与 quorum 失联] --> B{readonlymode.enabled?}
    B -->|否| C[不提供读服务<br/>客户端换节点或重试]
    B -->|是| D[LOOKING 期间创建 RO server]
    D --> E{max 2s,tickTime 后仍 LOOKING?}
    E -->|否| F[选举完成 → 放弃启动 RO]
    E -->|是| G[RO server 启动]
    G --> H{客户端 canBeReadOnly?}
    H -->|否| I[拒绝连接]
    H -->|是| J[CONNECTEDREADONLY]
    J --> K[允许读: 本地 DataTree]
    J --> L[写/sync: NOTREADONLY]
    G --> M[重新加入 quorum / 选出 Leader]
    M --> N[roZk.shutdown → closeAllConnections]
    N --> O[客户端重连 RW 节点 → CONNECTED]
```

### 10.2 RO 模式下请求的允许与拒绝

| 请求类型 | RO 模式行为 |
|---|---|
| `ping` | 允许（维持连接） |
| `getData` / `getChildren` / `exists` / `multiRead` | 允许；读本地 DataTree，**可能滞后** |
| `create` / `delete` / `setData` / `setACL` / `multi` / `check` | 拒绝，返回 `NOTREADONLY` |
| `sync` | 拒绝（RO 模式无法向 Leader 对齐） |
| `reconfig` | 拒绝 |
| `createSession` / `closeSession` | 仅允许 **local session**；global session 拒绝 |
| 已有 global session 重连 | `validateSession` 直接拒绝 |

### 10.3 关键点

1. **双重开关**：服务端系统属性 `readonlymode.enabled`（[QuorumPeer.java:1532](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L1532)）；
   客户端构造参数 `canBeReadOnly=true`（[ZooKeeper.java:1233](./zookeeper-server/src/main/java/org/apache/zookeeper/ZooKeeper.java#L1233)），
   否则服务端直接拒绝非只读客户端（[ZooKeeperServer.java:1520](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1520)）；
2. **启动有宽限期**：LOOKING 后创建 RO server，等待 `max(2000, tickTime)`，期间若选举完成则不启动
   （[QuorumPeer.java:1543](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L1543)）；
3. **处理器链**：`ReadOnlyRequestProcessor → PrepRequestProcessor → FinalRequestProcessor`
   （[ReadOnlyZooKeeperServer.java:65](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/ReadOnlyZooKeeperServer.java#L65)），
   写类请求在入口即回 `NOTREADONLY`（[ReadOnlyRequestProcessor.java:77](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/ReadOnlyRequestProcessor.java#L77)）；
4. **会话限制**：RO 模式只接受 local session；global session 重连被拒
   （[ReadOnlyZooKeeperServer.java:101](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/ReadOnlyZooKeeperServer.java#L101) /
   [L122](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/ReadOnlyZooKeeperServer.java#L122)），
   因此实际启用通常配合 `localSessionsEnabled=true`；
5. **客户端状态**：只读连接进入 `CONNECTEDREADONLY`，并收到 `KeeperState.ConnectedReadOnly`
   （[ClientCnxn.java:1397](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1397)），
   写操作抛 `NotReadOnlyException`；
6. **退出与恢复**：选举完成或重新加入 quorum 后 `roZk.shutdown()`
   （[ReadOnlyZooKeeperServer.java:192](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/ReadOnlyZooKeeperServer.java#L192)），
   会 `setZooKeeperServer(null)` + `closeAllConnections`；客户端重连正常节点后状态回到 `CONNECTED`；
7. **一致性代价**：RO 读的是本地旧状态，`sync` 也不可用；**只能接受 stale read**，不能把它当作强一致读。
