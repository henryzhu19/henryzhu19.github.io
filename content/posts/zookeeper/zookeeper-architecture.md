---
title: "Apache ZooKeeper 架构梳理"
date: 2026-12-12T22:26:15+08:00
lastmod: 2026-12-12T22:26:15+08:00
draft: false
categories: ["ZooKeeper"]
tags: ["ZooKeeper", "架构", "源码"]
series: ["ZooKeeper 源码解析"]
order: 1
ShowToc: false
---
> 基于仓库 `master` 分支（`3.11.0-SNAPSHOT`）源码整理。
> 文中链接为仓库内相对路径，便于在 IDE / GitHub 中直接跳转。

## 目录

- [1. 项目定位](#1-项目定位)
- [2. 顶层模块划分](#2-顶层模块划分)
- [3. 运行角色架构（Quorum）](#3-运行角色架构quorum)
- [4. 核心运行时分层](#4-核心运行时分层)
- [5. 请求处理流水线](#5-请求处理流水线)
- [6. 数据模型与持久化](#6-数据模型与持久化)
- [7. 协议与序列化](#7-协议与序列化)
- [8. 客户端架构](#8-客户端架构)
- [9. 可扩展组件](#9-可扩展组件)
- [10. 典型启动路径](#10-典型启动路径)
- [11. 建议阅读顺序](#11-建议阅读顺序)
- [12. 客户端到服务端全流程图示](#12-客户端到服务端全流程图示)
- [13. 其他项目如何使用 ZooKeeper（案例）](#13-其他项目如何使用-zookeeper案例)

---

## 1. 项目定位

ZooKeeper 是分布式协调服务（配置管理、命名、分布式同步、组服务）。本质是一个
**内存目录树（znode）+ 高可用一致性复制（Zab 协议）+ 会话与 Watch 机制**的组合。

工程为 Maven 多模块结构，父 POM 见 [pom.xml](./pom.xml)。

## 2. 顶层模块划分

默认 reactor（`<modules>`）包含 8 个模块，其余为辅助目录：

```mermaid
flowchart TD
    parent[parent 3.11.0-SNAPSHOT]

    parent --> jute[zookeeper-jute<br/>jute 序列化编译器 + 协议 Record]
    parent --> server[zookeeper-server<br/>服务端 + Java 客户端核心]
    parent --> client[zookeeper-client<br/>C 客户端 zookeeper-client-c]
    parent --> metrics[zookeeper-metrics-providers<br/>Prometheus]
    parent --> recipes[zookeeper-recipes<br/>election/lock/queue]
    parent --> assembly[zookeeper-assembly<br/>打包 tar.gz]
    parent --> compat[zookeeper-compatibility-tests<br/>Curator 兼容性测试]
    parent --> website[zookeeper-website]

    server -.依赖.-> jute
    server -.依赖.-> metrics
```

| 模块 | 职责 | 关键内容 |
|---|---|---|
| `zookeeper-jute` | 序列化代码生成器 + 协议定义 | [zookeeper.jute](./zookeeper-jute/src/main/resources/zookeeper.jute)、`org.apache.jute.*` |
| `zookeeper-server` | **最核心**：服务端 + Java 客户端 | 约 395 个 Java 文件 |
| `zookeeper-client` | C 客户端（libzookeeper） | `src/zookeeper.c`、`include/zookeeper.h` |
| `zookeeper-metrics-providers` | 指标后端 | `PrometheusMetricsProvider` |
| `zookeeper-recipes` | 基于 znode 的经典用法 | LeaderElection、WriteLock、DistributedQueue |
| `zookeeper-assembly` | 发布物打包 | `bin-package.xml` / `lib-package.xml` |

辅助目录（不在默认 reactor 内）：

- `zookeeper-it`：压测 / 系统测试
- `zookeeper-contrib`：REST、zkui、zkpython、zkfuse 等
- `zookeeper-specifications`：Zab 的 TLA+ 形式化规范

> 注意：**Java 客户端**（`org.apache.zookeeper.ZooKeeper`、`ClientCnxn`）与**服务端**都位于
> `zookeeper-server` 模块；`zookeeper-client` 模块只包含 C 客户端。

## 3. 运行角色架构（Quorum）

服务端有两种启动形态：

- **单机**：[ZooKeeperServerMain.java](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServerMain.java)
- **集群（Quorum）**：[QuorumPeerMain.java](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeerMain.java)

集群中每个节点是一个 `QuorumPeer`，有 4 种状态
（[QuorumPeer.java:578](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L578)）：

```mermaid
flowchart LR
    L[LOOKING<br/>选主中] -->|当选| LD[LEADING<br/>Leader]
    L -->|跟随| F[FOLLOWING<br/>Follower]
    L -->|观察| O[OBSERVING<br/>Observer]
    LD --> L
    F --> L
    O --> L

    subgraph Quorum
      LD ---|Proposal/Commit| F
      LD ---|广播| O
    end
```

- **Leader**：唯一处理写请求、发起 Proposal、收集 ACK、决定 Commit。
- **Follower**：参与投票与写复制、可读、可转发写请求给 Leader。
- **Observer**：只读副本，**不参与投票、不参与写 ACK 法定人数**（用于扩容读能力）。
- 选主算法：[FastLeaderElection.java:53](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/FastLeaderElection.java#L53)
  （基于 TCP 的 Fast Paxos 式投票）。

## 4. 核心运行时分层

```mermaid
flowchart TD
    subgraph 接入层
      NIO[NIOServerCnxnFactory]
      NETTY[NettyServerCnxnFactory]
      SRV[ServerCnxn 每连接]
      ADMIN[AdminServer HTTP /commands]
      F4[四字命令 4lw]
    end

    subgraph 请求处理层 RequestProcessor 链
      PREP[PrepRequestProcessor]
      PROP[ProposalRequestProcessor]
      SYNC[SyncRequestProcessor]
      COMMIT[CommitProcessor]
      FINAL[FinalRequestProcessor]
    end

    subgraph 数据层
      DT[DataTree 内存 znode 树]
      DB[ZKDatabase]
      SNAP[FileSnap 快照]
      TXN[FileTxnLog 事务日志]
    end

    subgraph 会话 / Watch
      SESS[SessionTrackerImpl]
      WM[WatchManager]
    end

    NIO --> SRV
    NETTY --> SRV
    SRV --> PREP
    PREP --> PROP --> COMMIT --> FINAL
    PROP --> SYNC --> TXN
    FINAL --> DT
    DB --> DT
    DB --> SNAP
    DB --> TXN
    SESS --> SNAP
    FINAL --> WM
```

关键类所在包（`org.apache.zookeeper.server.*`）：

| 层 | 代表类 | 说明 |
|---|---|---|
| 连接接入 | `ServerCnxnFactory` / `NIOServerCnxnFactory` / `NettyServerCnxnFactory` | 默认 Netty，可配置为 NIO（[ServerCnxnFactory.java:222](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ServerCnxnFactory.java#L222)） |
| 处理器接口 | [RequestProcessor.java:33](./zookeeper-server/src/main/java/org/apache/zookeeper/server/RequestProcessor.java#L33) | 责任链，`processRequest` |
| 请求载体 | [Request.java:47](./zookeeper-server/src/main/java/org/apache/zookeeper/server/Request.java#L47) | 含 `sessionId/type/zxid/cnxn/hdr/txn` |
| 内存树 | [DataTree.java:97](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L97) | `NodeHashMap nodes` |
| 数据聚合 | [ZKDatabase.java:73](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZKDatabase.java#L73) | 整合 DataTree + sessions + FileTxnSnapLog |
| 持久化 | [FileTxnSnapLog.java:53](./zookeeper-server/src/main/java/org/apache/zookeeper/server/persistence/FileTxnSnapLog.java#L53) | `restore`(L253) / `save`(L475) |
| 会话 | [SessionTrackerImpl.java:45](./zookeeper-server/src/main/java/org/apache/zookeeper/server/SessionTrackerImpl.java#L45) | 按 tick 批量过期会话 |
| Watch | `server/watch/WatchManager` / `WatchManagerOptimized` | 服务端 Watch 管理 |

## 5. 请求处理流水线

请求处理采用 **RequestProcessor 责任链**，不同角色链路不同。

### 5.1 单机模式

单机链路（[ZooKeeperServer.java:855](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L855)）：

```java
// ZooKeeperServer.setupRequestProcessors()
RequestProcessor finalProcessor = new FinalRequestProcessor(this);
RequestProcessor syncProcessor  = new SyncRequestProcessor(this, finalProcessor); // 落 txnlog + 触发快照
firstProcessor = new PrepRequestProcessor(this, syncProcessor);                  // 校验/生成 txn
```

整体链路：

```
PrepRequestProcessor -> SyncRequestProcessor -> FinalRequestProcessor
```

### 5.2 Leader

Leader 链路（[LeaderZooKeeperServer.java:64](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LeaderZooKeeperServer.java#L64)）：

```java
// LeaderZooKeeperServer.setupRequestProcessors()
RequestProcessor finalProcessor = new FinalRequestProcessor(this);
RequestProcessor toBeApplied    = new Leader.ToBeAppliedRequestProcessor(finalProcessor, getLeader());
commitProcessor = new CommitProcessor(toBeApplied, ...);
ProposalRequestProcessor proposalProcessor = new ProposalRequestProcessor(this, commitProcessor);
prepRequestProcessor = new PrepRequestProcessor(this, proposalProcessor);
firstProcessor = new LeaderRequestProcessor(this, prepRequestProcessor);
```

```mermaid
flowchart LR
    A[LeaderRequestProcessor] --> B[PrepRequestProcessor] --> C[ProposalRequestProcessor]
    C --> D[CommitProcessor] --> E[ToBeApplied] --> F[FinalRequestProcessor]
    C --> S[SyncRequestProcessor]
    S --> ACK[AckRequestProcessor<br/>本地落盘后应答]
```

### 5.3 Follower

Follower 链路（[FollowerZooKeeperServer.java:66](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/FollowerZooKeeperServer.java#L66)）：

- 写请求先转发给 Leader；
- 本地走 `FollowerRequestProcessor → CommitProcessor → FinalRequestProcessor`；
- 事务经 `SyncRequestProcessor → SendAckRequestProcessor` 落盘后回 ACK。

### 5.4 Observer

Observer 链路（[ObserverZooKeeperServer.java:87](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/ObserverZooKeeperServer.java#L87)）：

```
ObserverRequestProcessor -> CommitProcessor -> FinalRequestProcessor
```

只应用、不投票、不进入写 ACK 法定人数。

### 5.5 小结

> 写请求在 Leader/Follower 经历「预处理 → 提案/复制 → 落盘 → 提交应用」；
> 读请求直接进入 `FinalRequestProcessor` 在内存树上执行。

## 6. 数据模型与持久化

- **数据模型**：分层 znode 树，节点含 data、ACL、Stat（version/czxid/mzxid 等），
  支持持久 / 临时 / 顺序 / 容器节点（`CreateMode`、`EphemeralType`）。
- **一致性日志**：每次写生成 `TxnHeader + txn`，zxid 单调递增。
  - 事务日志：`FileTxnLog`（append-only，可用 `TxnLogToolkit` 解析）
  - 快照：`FileSnap`（`SnapshotFormatter` / `SnapshotComparer` 用于离线分析）
  - 二者由 [FileTxnSnapLog.java](./zookeeper-server/src/main/java/org/apache/zookeeper/server/persistence/FileTxnSnapLog.java)
    统一封装，启动时 `restore()` 回放日志重建内存树。
- **会话**：`SessionTrackerImpl` 通过 `ExpiryQueue` 按 tick 批量过期；Leader 使用 `LeaderSessionTracker`。
- **Watch**：客户端注册一次性 Watch，服务端 `WatchManager` 在节点变更时触发 `WatchedEvent`。

## 7. 协议与序列化

- **Record 定义**：[zookeeper.jute](./zookeeper-jute/src/main/resources/zookeeper.jute)，
  在 `generate-sources` 阶段由 jute 编译器（[zookeeper-jute/pom.xml:88](./zookeeper-jute/pom.xml#L88)）生成：
  - Java：`org.apache.zookeeper.data / proto / txn`（如 `CreateRequest`、`TxnHeader`）
  - C：`zookeeper-client-c/generated/`
- **线上协议**：客户端 ↔ 服务端为自定义二进制帧（`ClientCnxn` 收发），支持 SASL / SSL。
- **共识协议 Zab**：形式化规范位于 `zookeeper-specifications/`
  （[Zab.tla](./zookeeper-specifications/protocol-spec/Zab.tla)、系统规范 `zk-3.7/*.tla`）。

## 8. 客户端架构

Java 客户端（位于 `zookeeper-server` 模块）：

```mermaid
flowchart LR
    API[ZooKeeper.java 同步/异步 API] --> CNXN[ClientCnxn]
    CNXN --> SEND[SendThread<br/>网络收发 + 心跳]
    CNXN --> EVT[EventThread<br/>回调 + Watch 事件串行分发]
    SEND --> SOCK[ClientCnxnSocketNetty / NIO]
    SEND --> HOST[StaticHostProvider<br/>地址轮询 / 重连]
```

- 入口类：[ZooKeeper.java:150](./zookeeper-server/src/main/java/org/apache/zookeeper/ZooKeeper.java#L150)
- 双线程模型：[ClientCnxn.java:106](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L106)
  - `SendThread`：负责 I/O（[L881](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L881)）
  - `EventThread`：保证回调串行、有序（[L494](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L494)）
- **C 客户端**：`zookeeper-client/zookeeper-client-c`，多线程实现，核心在 `src/zookeeper.c`，
  公共头文件 `include/zookeeper.h`。

## 9. 可扩展组件

| 能力 | 位置 |
|---|---|
| HTTP 管理接口 `/commands` | [JettyAdminServer.java:67](./zookeeper-server/src/main/java/org/apache/zookeeper/server/admin/JettyAdminServer.java#L67) |
| 四字命令（stat / ruok / mntr …） | `server/command/*`、`FourLetterCommands` |
| 认证 Provider（digest / IP / X509 / Kerberos / SASL） | `server/auth/*` + `ProviderRegistry` |
| 指标 SPI + Prometheus | `org.apache.zookeeper.metrics.*` + `zookeeper-metrics-providers` 模块 |
| 嵌入式运行模式 | `server/embedded/ZooKeeperServerEmbedded*` |
| 经典配方 | `zookeeper-recipes`：election / lock / queue |

## 10. 典型启动路径

```
QuorumPeerMain.main            (集群)
  └─ QuorumPeerConfig 解析 zoo.cfg
  └─ QuorumPeer.start → run
       └─ LOOKING → FastLeaderElection 选主
       └─ 依状态构建 Leader/Follower/ObserverZooKeeperServer
            └─ setupRequestProcessors() 组装处理链
            └─ ServerCnxnFactory 监听客户端端口

ZooKeeperServerMain.main       (单机)
  └─ ServerConfig → ZooKeeperServer → 同上单机链路
```

## 11. 建议阅读顺序

1. 请求链路：`ZooKeeperServer#setupRequestProcessors` → 各角色子类 → `RequestProcessor` 各实现
2. 复制与选主：`QuorumPeer` → `FastLeaderElection` → `LearnerHandler`
3. 存储：`ZKDatabase` → `FileTxnSnapLog` → `FileTxnLog` / `FileSnap` → `DataTree`
4. 客户端：`ZooKeeper` → `ClientCnxn`（SendThread / EventThread）

---

## 12. 客户端到服务端全流程图示

> 本节已导出为独立文档 [CLIENT_SERVER_FLOW.md](/posts/zookeeper/zookeeper-client-server-flow/)（内容相同，便于单独分享）。
> 后续如只更新其中一处，请以独立文档为准并同步回本节。

### 12.1 全链路总览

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

### 12.2 连接建立与会话创建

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

### 12.3 写请求全流程（以客户端连 Follower 为例）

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

### 12.4 读请求 + Watch 注册 / 通知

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

- 读在本地节点执行，不经过 Leader（可能读到滞后值，见 Q5）；
- Watch 注册发生在读路径，**触发发生在写路径**
  （[DataTree.java:689](./zookeeper-server/src/main/java/org/apache/zookeeper/server/DataTree.java#L689)）；
- 服务端把事件以 `NOTIFICATION_XID` 发给客户端
  （[NettyServerCnxn.java:180](./zookeeper-server/src/main/java/org/apache/zookeeper/server/NettyServerCnxn.java#L180)）；
- 客户端只有收到成功响应后才会在本地登记 Watch
  （[ClientCnxn.java:749](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L749)）。

### 12.5 会话保活、过期与重连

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

### 12.6 客户端内部线程与队列模型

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

### 12.7 全流程源码索引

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

### 12.8 Leader 切换期间的请求处理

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

#### 切换期间请求会变成什么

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

#### 各角色在切换窗口的行为

| 角色 | 行为 |
|---|---|
| 旧 Leader | `Leader.shutdown`：`closeAllConnections` + `zk.shutdown`；未提交 proposal 不会生效（[Leader.java:861](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L861)） |
| Follower / Observer | `Learner.shutdown`：关闭客户端连接 + `zk.shutdown`，回到 `LOOKING` 参与选举（[Learner.java:910](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Learner.java#L910) / [QuorumPeer.java:1528](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L1528)） |
| 新 Leader | 必须等 `waitForEpochAck` + `NEWLEADER` quorum ACK，再 `startZkServer` 才对外服务（[Leader.java:716](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L716) / [L741](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/Leader.java#L741)） |
| 客户端 | `cleanup()` 把 pending/outgoing 请求置 `CONNECTIONLOSS`（[ClientCnxn.java:1374](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1374) / [L803](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L803)）；重连时带 `sessionId + passwd + lastZxid`，并用 `SetWatches` 恢复 Watch（[L1029](./zookeeper-server/src/main/java/org/apache/zookeeper/ClientCnxn.java#L1029)） |
| 只读降级 | 若开启 `readonlymode.enabled`，LOOKING 节点在 `max(2000, tickTime)` 宽限期后启动 `ReadOnlyZooKeeperServer`，只服务读、拒绝写（[QuorumPeer.java:1532](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/QuorumPeer.java#L1532)） |

#### 关键机制

1. **已提交不丢**：commit 需要 quorum ACK，新 leader 必然包含所有已提交事务；
2. **未提交会丢**：旧 leader 上未达到 quorum 的 proposal 会被丢弃，落后 follower 在同步时被 `TRUNC`
   （[LearnerHandler.java:858](./zookeeper-server/src/main/java/org/apache/zookeeper/server/quorum/LearnerHandler.java#L858)）；
3. **客户端不会自动重试**：已发送请求被置为 `CONNECTIONLOSS`，是否重试由应用决定；
4. **session 在 timeout 内可恢复**：临时节点与 Watch 不丢；超过 timeout 则 `Expired`，临时节点被清；
5. **防止连到落后节点**：服务端拒绝 `lastZxidSeen` 比自己新的客户端，要求换节点
   （[ZooKeeperServer.java:1525](./zookeeper-server/src/main/java/org/apache/zookeeper/server/ZooKeeperServer.java#L1525)）。

### 12.9 Observer 视角的 Leader 切换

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

**Observer 连谁：Leader 还是 ObserverMaster**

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

**关键点**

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

### 12.10 只读模式的切换与降级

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

**降级决策流程**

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

**RO 模式下请求的允许与拒绝**

| 请求类型 | RO 模式行为 |
|---|---|
| `ping` | 允许（维持连接） |
| `getData` / `getChildren` / `exists` / `multiRead` | 允许；读本地 DataTree，**可能滞后** |
| `create` / `delete` / `setData` / `setACL` / `multi` / `check` | 拒绝，返回 `NOTREADONLY` |
| `sync` | 拒绝（RO 模式无法向 Leader 对齐） |
| `reconfig` | 拒绝 |
| `createSession` / `closeSession` | 仅允许 **local session**；global session 拒绝 |
| 已有 global session 重连 | `validateSession` 直接拒绝 |

**关键点**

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

---

## 13. 其他项目如何使用 ZooKeeper（案例）

> 关键认知：ZK 是**控制面（control plane）**，不是数据面。下面这些项目都把**业务数据**放在自己的
> 存储里（Kafka 日志、HBase HFile、HDFS 块、ClickHouse 数据、Pulsar ledger），只把
> **选主、成员、元数据、配置、锁**放在 ZK。
>
> 版本提示：Kafka 4.0 已完全移除 ZK；Pulsar 新集群推荐 Oxia；ClickHouse 推荐自研 Keeper。
> 但"用协调服务做选主/成员/元数据"的模式没有变，面试时更重要的是能讲清**模式**。

```mermaid
flowchart LR
    ZK[(ZooKeeper / Keeper<br/>协调与元数据)]

    K[Kafka ≤3.x<br/>Controller 选举 / 集群元数据]
    H[HBase<br/>Master / RegionServer / meta]
    HDFS[HDFS / YARN HA<br/>ZKFC 选主 + fencing]
    S[SolrCloud<br/>集群状态 / Leader / Overseer]
    D[Dubbo<br/>注册中心 / 配置]
    C[ClickHouse<br/>复制元数据 / 复制日志]
    P[Pulsar + BookKeeper<br/>元数据存储]
    F[Flink<br/>JobManager HA]

    K --- ZK
    H --- ZK
    HDFS --- ZK
    S --- ZK
    D --- ZK
    C --- ZK
    P --- ZK
    F --- ZK
```

### 13.1 总览对比

| 项目 | ZK 承担的角色 | 典型节点 / 操作 | 当前状态 |
|---|---|---|---|
| Apache Kafka（≤3.x） | Controller 选举、Broker 注册、Topic/Config/ACL 元数据 | `/controller`、`/brokers/ids`、`/brokers/topics`、`/config` | **4.0 已移除 ZK**，改用 KRaft |
| Apache HBase | Active Master 选举、RegionServer 注册/心跳、meta 表位置、复制配置 | `/hbase/master`、`/hbase/rs`、`/hbase/meta-region-server` | 仍依赖 ZK |
| Hadoop HDFS HA | Active/Standby NameNode 选举、故障检测、fencing | `/hadoop-ha/<nameservice>/ActiveStandbyElectorLock`（临时锁） | 仍依赖 ZK |
| Hadoop YARN HA | ResourceManager Active/Standby 选举、状态存储 | ZK 锁 + ZK state store | 仍依赖 ZK |
| Apache SolrCloud | 集群状态、Shard Leader / Overseer 选举、configset、分布式锁 | `/live_nodes`、`/collections/.../state.json`、`/overseer_elect`、`/configs` | 仍依赖 ZK（也支持内嵌） |
| Apache Dubbo | 注册中心：Provider/Consumer 注册与订阅、动态配置 | `/dubbo/{service}/providers`、`/consumers`、`/configurators` | 仍支持，Nacos 等可替代 |
| ClickHouse | ReplicatedMergeTree 的副本元数据、复制日志协调 | `/clickhouse/tables/{shard}/{db}/{table}/replicas/{replica}` | 推荐 ClickHouse Keeper，兼容 ZK 3.4.5+ |
| Apache Pulsar / BookKeeper | 元数据存储：topic/schema/ownership、ledger metadata | `metadataStoreUrl=zk:...` | 新集群推荐 Oxia，ZK 仍支持 |
| Apache Flink | JobManager HA 选主、服务发现、轻量状态指针 | `high-availability.type=zookeeper` | 仍支持，K8s HA 可选 |

### 13.2 Apache Kafka（ZK 模式的典型教科书案例）

**ZK 的作用**

- **Controller 选举**：Broker 竞争创建 `/controller` 临时节点，成功者成为 Controller；
- **成员管理**：每个 Broker 在 `/brokers/ids/<id>` 创建临时节点，Controller 通过 Watch 感知上下线；
- **元数据**：Topic、Partition、ISR、Config、ACL 等写入 `/brokers/topics`、`/config` 等路径，Controller 负责读写并推送。

**为什么用 ZK**：KRaft 之前，Kafka 自身没有共识层，需要外部系统提供"唯一 Controller + 一致元数据 + 成员心跳"，
ZK 的临时节点、Watch、Zab 正好覆盖。

**演进**：Kafka 2.8 引入 KRaft（预览）→ 3.3 生产可用 → 3.5 弃用 ZK → **4.0 完全移除 ZooKeeper**，
元数据改由 Kafka 自身的 Raft 日志管理（KIP-500）。这也是"协调能力内建化"的典型路径。

> ZK 从来不在 Kafka 的消息读写路径上，只承载控制面元数据。

参考：[Kafka Documentation](https://kafka.apache.org/documentation/)、
[KIP-500](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)。

### 13.3 Apache HBase

**ZK 的作用**

- **HMaster 选主**：多个 Master 竞争 `/hbase/master` 临时节点，成功者为 Active，其余 Standby 监听该节点；
- **RegionServer 注册**：每个 RS 在 `/hbase/rs/<host,port,startcode>` 创建临时节点，Master Watch 上下线；
  RS 崩溃 → session 过期 → 临时节点消失 → Master 触发 Region 迁移；
- **meta 表定位**：`/hbase/meta-region-server` 保存 `hbase:meta` 所在 RS 的地址，客户端据此路由；
- **复制/集群状态**：复制 peer 配置、split/merge 等协调信息也存放在 ZK。

**为什么用 ZK**：HBase 的数据在 HDFS，但"谁是 Master、哪些 RS 活着、meta 在哪"需要一个强一致的
小型状态源；ZK 的临时节点 + Watch 天然适配"成员心跳 + 故障通知"。

**注意**：HBase 可以自带 ZK，也可以接外部 ZK ensemble；生产通常独立部署 3/5 节点。

参考：[HBase Reference Guide - ZooKeeper](https://hbase.apache.org/book.html#zookeeper)、
[HBase Architecture](https://hbase.apache.org/book.html#arch.overview)。

### 13.4 Hadoop HDFS / YARN HA（ZKFC）

**ZK 的作用**

- 每个 NameNode 主机上运行 **ZKFC（ZKFailoverController）**；ZKFC 健康检查本地 NameNode；
- 健康的 ZKFC 通过 **ActiveStandbyElector** 竞争一个**临时锁 znode**（如
  `/hadoop-ha/<nameservice>/ActiveStandbyElectorLock`），持有锁者为 Active；
- Active 崩溃 → ZK session 过期 → 锁节点自动删除 → Standby 收到通知并抢锁 → 执行 **fencing**
  （ssh/shell 等，确保旧 Active 不再服务）→ 切换为 Active。

**为什么用 ZK**：HDFS 需要"自动故障转移 + 防止脑裂"。ZK 负责**故障检测 + 唯一 Active 选举**；
真正的数据一致性由 QJM（JournalNode quorum）保证，fencing 负责隔离旧主。

**YARN**：ResourceManager HA 同样用 ZK 做 Active/Standby 选举，并用 ZK 存储部分状态。

参考：[HDFS High Availability Using the QJM](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html)、
[YARN ResourceManager HA](https://hadoop.apache.org/docs/stable/hadoop-yarn/hadoop-yarn-site/ResourceManagerHA.html)。

### 13.5 Apache Solr / SolrCloud

**ZK 的作用**

- **集群状态**：Collection、Shard、Replica、Leader 等信息存放在 ZK（如
  `/collections/<collection>/state.json`），所有节点以 ZK 为准；
- **存活成员**：每个 Solr 节点在 `/live_nodes` 下创建临时节点，掉线自动移除；
- **Leader / Overseer 选举**：Shard Leader 与负责 Collection API 的 Overseer 都通过 ZK 选主；
- **配置与锁**：configset 存放在 `/configs`，Collection 操作使用分布式锁保证串行。

**为什么用 ZK**：SolrCloud 的核心是"一份全局一致的集群状态 + 每个 Shard 一个 Leader"，
ZK 的 Watch 能把状态变更推送给所有节点，避免每个节点各自维护不一致的视图。

参考：[Solr Reference Guide - Cluster Types](https://solr.apache.org/guide/solr/latest/getting-started/cluster-types.html)、
[ZooKeeper Ensemble Configuration](https://solr.apache.org/guide/solr/latest/deployment-guide/zookeeper-ensemble.html)。

### 13.6 Apache Dubbo

**ZK 的作用**

- **服务注册**：Provider 启动时把自身 URL 写入 `/dubbo/{service}/providers`（临时节点）；
- **服务订阅**：Consumer 订阅该路径并 Watch，同时把自己的 URL 写入 `/consumers`；
- **治理配置**：`/configurators`、`/routers` 存放动态配置与路由规则；
- **故障剔除**：Provider 宕机 → 临时节点随 session 消失 → Consumer 收到通知并更新本地地址列表。

Dubbo 3 还引入 **Metadata Center / Config Center**，ZK 仍可作为其中一种实现。

**为什么用 ZK**：典型的"注册中心"需求——注册、订阅、变更推送、健康检测，正好对应
临时节点 + Watch。

参考：[Dubbo ZooKeeper Registry](https://dubbo.apache.org/en/docs3-v2/java-sdk/reference-manual/registry/zookeeper/)。

### 13.7 ClickHouse（ReplicatedMergeTree）

**ZK 的作用**

- ReplicatedMergeTree 使用 **ClickHouse Keeper 或 ZooKeeper** 存储副本元数据与复制日志；
- 每张复制表的路径形如 `/clickhouse/tables/{shard}/{database}/{table}`，副本名为 `{replica}`；
- ZK 中记录副本状态、parts 元数据、复制队列等，副本之间通过它协调拉取/合并；
- 官方说明：每个 INSERT block 大约产生 **10 条 ZK 事务**；Keeper 不可用时复制表进入**只读**。

**为什么用 ZK**：ClickHouse 需要"多副本之间的复制日志 + 协调"，但不想自己实现共识；
Keeper 是 ZK 协议的重新实现，降低运维耦合。官方推荐 Keeper，同时仍支持 ZK 3.4.5+。

参考：[ClickHouse - Replicated table engines](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication)。

### 13.8 Apache Pulsar + BookKeeper

**ZK 的作用**

- Pulsar 的 **metadata store**（Oxia / ZooKeeper）保存 topic 元数据、schema、broker 负载、
  topic ownership 等协调信息；
- **configuration store** 保存 tenant、namespace 等实例级配置；
- BookKeeper 的 ledger metadata 也存放在元数据存储中。

**为什么用 ZK**：Broker 是无状态的，必须把"谁拥有哪个 topic、ledger 在哪"放在外部强一致存储；
ZK 只承载元数据，消息数据在 BookKeeper（bookies）中。

**演进**：新集群推荐 Oxia；ZK 仍是生产可用后端；单机可用 RocksDB。

参考：[Pulsar Architecture Overview](https://pulsar.apache.org/docs/next/concepts-architecture-overview/)。

### 13.9 Apache Flink（JobManager HA）

**ZK 的作用**

- 多个 JobManager 通过 ZK 做 **Leader 选举**，只有一个 Active；
- ZK 保存 **服务发现** 信息（当前 Leader 地址）和轻量状态**指针**；
- 真正的 JobManager 元数据（JobGraph、checkpoint 信息等）存放在
  `high-availability.storageDir`（HDFS/S3），ZK 只存指向它的地址。

**为什么用 ZK**：Flink 只需要"选主 + 找到 Leader + 少量协调数据"，不希望为此引入数据库；
这也是"ZK 只存指针、不存大状态"的典型示范。

参考：[Flink - ZooKeeper HA Services](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/ha/zookeeper_ha/)。

### 13.10 共性模式总结

| ZK 原语 | 典型用途 | 代表项目 |
|---|---|---|
| `EPHEMERAL` 节点 | 存活检测、成员注册、临时锁 | Kafka Broker、HBase RegionServer、Solr `/live_nodes`、Dubbo Provider、HDFS 锁 |
| `EPHEMERAL_SEQUENTIAL` | 公平选主、排队锁 | HDFS ZKFC / Curator 选主、Solr Leader、Flink JobManager |
| `PERSISTENT` + Watch | 元数据/配置发布订阅 | Kafka Topic/Config、Solr 集群状态、Dubbo configurators |
| 版本号 CAS | 乐观并发控制 | HBase 集群状态、Dubbo 配置、ClickHouse 副本状态 |
| `multi` 原子批操作 | 元数据批量变更 | Kafka Topic 创建、HBase Region 状态迁移 |

**三条结论**

1. **ZK 几乎从不存业务数据**，只存"谁活着、谁是主、元数据在哪、配置是什么"；
2. 绝大多数用法可归为五类：**选主、成员、元数据、配置、锁**；
3. 当元数据规模/延迟成为瓶颈时，系统会把协调能力**内建化**（Kafka KRaft、ClickHouse Keeper、
   Pulsar Oxia），但"临时节点选主、Watch 推送、版本 CAS"这些设计思想仍然是通用的。

### 13.11 参考链接

- Kafka：[Documentation](https://kafka.apache.org/documentation/) / [KIP-500](https://cwiki.apache.org/confluence/display/KAFKA/KIP-500%3A+Replace+ZooKeeper+with+a+Self-Managed+Metadata+Quorum)
- HBase：[Reference Guide - ZooKeeper](https://hbase.apache.org/book.html#zookeeper)
- Hadoop：[HDFS HA with QJM](https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HDFSHighAvailabilityWithQJM.html) / [YARN RM HA](https://hadoop.apache.org/docs/stable/hadoop-yarn/hadoop-yarn-site/ResourceManagerHA.html)
- Solr：[Cluster Types](https://solr.apache.org/guide/solr/latest/getting-started/cluster-types.html) / [ZooKeeper Ensemble](https://solr.apache.org/guide/solr/latest/deployment-guide/zookeeper-ensemble.html)
- Dubbo：[ZooKeeper Registry](https://dubbo.apache.org/en/docs3-v2/java-sdk/reference-manual/registry/zookeeper/)
- ClickHouse：[Replicated table engines](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication)
- Pulsar：[Architecture Overview](https://pulsar.apache.org/docs/next/concepts-architecture-overview/)
- BookKeeper：[Overview](https://bookkeeper.apache.org/docs/overview/)
- Flink：[ZooKeeper HA Services](https://nightlies.apache.org/flink/flink-docs-stable/docs/deployment/ha/zookeeper_ha/)
