---
title: "Kafka 3.7.0 消费者客户端全流程：从 poll() 到 Broker Fetch 与位移提交"
date: 2026-11-23T22:22:52+08:00
lastmod: 2026-11-23T22:22:52+08:00
draft: false
categories: ["Kafka"]
tags: ["Kafka", "消费者", "源码"]
series: ["Kafka 3.7.0 源码剖析"]
order: 2
---
> 源码基线：Apache Kafka 3.7.0。文中路径相对于仓库根目录，行号以当前源码为准。
>
> 本文以默认的 **classic 消费者组协议** 为主线；3.7 同时提供可选的 KIP-848 新协议（`group.protocol=consumer`），会在第 1 节说明差异。网络层细节与生产者共用 `NetworkClient/Selector`，可对照 [kafka-producer-send-flow.md](/posts/kafka/kafka-producer-send-flow/)。
>
> 流程图和时序图使用 Mermaid 语法，需在支持 Mermaid 的 Markdown 渲染器中查看。

---

## 0. 先记住五件事

1. **`poll()` 不只是“拉数据”**：它同时推进组协调（加入/重平衡/心跳检查）、初始化消费位置、发送 Fetch、解析响应、反序列化，最后才把 `ConsumerRecords` 返回给应用。
2. **classic 消费者有两个线程**：应用线程执行 `poll()` 和网络 I/O；后台 Heartbeat 线程负责定期心跳。消费者本身不是线程安全的，`wakeup()` 是少数可跨线程调用的方法。
3. **position 与 committed offset 是两回事**：position 是内存中“下一条要读的 offset”；committed offset 是提交到 `__consumer_offsets`、用于故障恢复和重平衡的 offset。
4. **拉取是长轮询**：Broker 没有足够数据时，`DelayedFetch` 会挂起请求，直到攒够 `fetch.min.bytes` 或达到 `fetch.max.wait.ms`。
5. **消费语义取决于提交时机**：先处理再提交是至少一次；先提交再处理是至多一次；配合事务生产者才能做到端到端精确一次。

---

## 1. 两套实现：classic 与 KIP-848

`KafkaConsumer` 只是门面，真正实现由 `ConsumerDelegateCreator` 根据 `group.protocol` 选择：

[ConsumerDelegateCreator.java:54](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerDelegateCreator.java#L54)

```java
GroupProtocol groupProtocol = GroupProtocol.valueOf(
        config.getString(ConsumerConfig.GROUP_PROTOCOL_CONFIG).toUpperCase(Locale.ROOT));

if (groupProtocol == GroupProtocol.CONSUMER)
    return new AsyncKafkaConsumer<>(config, keyDeserializer, valueDeserializer);
else
    return new LegacyKafkaConsumer<>(config, keyDeserializer, valueDeserializer);
```

| 维度 | classic（默认） | KIP-848（`group.protocol=consumer`） |
|---|---|---|
| 实现类 | `LegacyKafkaConsumer` | `AsyncKafkaConsumer` |
| 组协议 | JoinGroup / SyncGroup / Heartbeat | ConsumerGroupHeartbeat（服务端分配） |
| 分区分配 | 客户端 Leader 消费者执行 assignor | 服务端 Group Coordinator 分配 |
| 线程模型 | 应用线程 + Heartbeat 线程 | 应用线程 + ConsumerNetworkThread |
| 3.7 状态 | 默认、成熟 | 可选的新协议实现 |

`group.protocol` 默认是 `classic`，见 [ConsumerConfig.java:112](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L112)；枚举定义见 [GroupProtocol.java:21](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/GroupProtocol.java#L21)。

> 本文后续章节默认描述 classic 实现；KIP-848 的差异集中在本节和第 14 节。

---

## 2. 组件与线程模型

```mermaid
flowchart LR
  subgraph APP["应用线程"]
    A["KafkaConsumer.poll()"] --> B["LegacyKafkaConsumer"]
    B --> C["SubscriptionState / ConsumerMetadata"]
    B --> D["ConsumerCoordinator"]
    B --> E["Fetcher / OffsetFetcher"]
    E --> F["ConsumerNetworkClient"]
  end

  subgraph HB["Heartbeat 线程"]
    D --> G["HeartbeatThread"]
    G --> F
  end

  F --> H["NetworkClient / Selector"]
  H -->|TCP| I["Broker SocketServer"]
  I --> J["KafkaApis"]
  J --> K["GroupCoordinator"]
  J --> L["ReplicaManager"]
  L --> M["Partition / UnifiedLog"]
  K --> N["__consumer_offsets"]
  M --> O["日志段 / Page Cache"]

  J --> P["FetchResponse / JoinGroupResponse / OffsetCommitResponse"]
  P --> H
  H --> B
```

| 组件 | 职责 |
|---|---|
| `KafkaConsumer` | 对外 API 门面；委托给 `ConsumerDelegate` |
| `LegacyKafkaConsumer` | classic 实现：订阅、poll 循环、位置管理、协调器与 Fetcher 编排 |
| `SubscriptionState` | 订阅关系、分配的分区、position、pause 状态、offset reset 状态 |
| `ConsumerMetadata` | 集群/topic 元数据，供分区分配与 Fetch 路由使用 |
| `ConsumerCoordinator` | 组协调：FindCoordinator、JoinGroup、SyncGroup、Heartbeat、offset commit |
| `HeartbeatThread` | 后台定期发送 Heartbeat；检测 `max.poll.interval.ms` 超时 |
| `Fetcher` / `AbstractFetch` | 构造 Fetch 请求、管理 FetchSession、处理响应 |
| `FetchCollector` / `CompletedFetch` | 从响应中解析批次、过滤事务/控制记录、反序列化、推进 position |
| `OffsetFetcher` | 拉取 committed offset、ListOffsets 重置位置、Leader Epoch 校验 |
| `ConsumerNetworkClient` | 消费者侧网络封装；同步/异步请求、poll、wakeup |
| Broker `GroupCoordinator` | 组成员管理、重平衡、offset 存储 |
| Broker `ReplicaManager` | Fetch 读日志、DelayedFetch 长轮询 |

线程模型：

- **应用线程**：调用 `poll()`，执行组协调、发送 Fetch、解析响应、反序列化、执行拦截器与用户回调。
- **Heartbeat 线程**：classic 消费者专属；定期发 `Heartbeat`，并在 `max.poll.interval.ms` 超时后主动离组。
- **Broker 请求线程**：`KafkaRequestHandler` 处理 JoinGroup/SyncGroup/Fetch/OffsetCommit 等请求。
- **DelayedFetch 的 purgatory**：不是线程，而是延迟操作队列；由定时器和新数据到达触发完成。

消费者**不是线程安全的**；除了 `wakeup()`，不要在多个线程中同时调用消费者 API。

---

## 3. 消费者创建与订阅

### 3.1 创建

`KafkaConsumer` 构造时创建 `LegacyKafkaConsumer`（或 `AsyncKafkaConsumer`）：

[KafkaConsumer.java:524](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java#L524)

```java
public class KafkaConsumer<K, V> implements Consumer<K, V> {
    private final ConsumerDelegate<K, V> delegate;
    ...
}
```

`LegacyKafkaConsumer` 的关键组件在构造器中创建（[LegacyKafkaConsumer.java:156](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L156)）：

- `SubscriptionState`
- `ConsumerMetadata`
- `ConsumerNetworkClient`
- `ConsumerCoordinator`（有 `group.id` 时）
- `Fetcher`
- `OffsetFetcher`
- `Deserializers`
- `ConsumerInterceptors`
- 指标与 JMX

如果 `group.id` 为空：

- 不创建 `ConsumerCoordinator`；
- 只能使用 `assign()` 手动分配；
- 自动提交没有意义（没有组协调器）。

### 3.2 `subscribe()` 与 `assign()`

- `subscribe(topics)`：动态订阅；触发组协调与分区分配；支持 `ConsumerRebalanceListener`。
- `subscribe(pattern)`：按正则订阅；元数据变化导致匹配 topic 变化时，可能触发重平衡。
- `assign(partitions)`：手动分配；不参与组重平衡；如果设置了 `group.id`，仍然可以用 coordinator 提交 offset。

订阅入口见 [LegacyKafkaConsumer.java:416](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L416)，手动分配见 [LegacyKafkaConsumer.java:553](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L553)。

```text
subscribe(topics)
  → subscriptions.subscribe(...)
  → 元数据更新
  → 下一次 poll：发现需要 rejoin
  → JoinGroup / SyncGroup

assign(partitions)
  → subscriptions.assignFromUser(...)
  → 不触发组重平衡
```

---

## 4. `poll()` 主循环

### 4.1 调用链

[LegacyKafkaConsumer.java:589](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L589)

```text
poll(Duration)
  ├─ acquireAndEnsureOpen()
  ├─ 检查是否 subscribe/assign 过
  ├─ do {
  │    ├─ client.maybeTriggerWakeup()
  │    ├─ updateAssignmentMetadataIfNeeded(timer, false)
  │    │    ├─ coordinator.poll(timer, false)
  │    │    │    ├─ ensure coordinator
  │    │    │    ├─ 必要时 JoinGroup / SyncGroup
  │    │    │    └─ 自动提交 offset
  │    │    └─ updateFetchPositions(timer)
  │    │         ├─ OffsetFetch 拉取 committed offset
  │    │         └─ ListOffsets 按 auto.offset.reset 重置
  │    ├─ pollForFetches(timer)
  │    │    ├─ collectFetch() 取已缓冲数据
  │    │    ├─ sendFetches()
  │    │    ├─ client.poll(...) 等待 FetchResponse
  │    │    └─ collectFetch() 解析
  │    └─ 有数据时：发送下一轮 Fetch，interceptors.onConsume，返回
  └─ } while (timer.notExpired())
```

### 4.2 `updateAssignmentMetadataIfNeeded`

[LegacyKafkaConsumer.java:650](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L650)

```java
boolean updateAssignmentMetadataIfNeeded(final Timer timer, final boolean waitForJoinGroup) {
    if (coordinator != null && !coordinator.poll(timer, waitForJoinGroup)) {
        return false;
    }
    return updateFetchPositions(timer);
}
```

这段同时做两件事：

1. **组协调**：`coordinator.poll` 负责发现 coordinator、检查是否需要 rejoin、执行 JoinGroup/SyncGroup、自动提交。
2. **位置初始化**：`updateFetchPositions` 确保每个已分配分区都有有效的 `position`。

### 4.3 `pollForFetches`

[LegacyKafkaConsumer.java:661](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L661)

```java
private Fetch<K, V> pollForFetches(Timer timer) {
    long pollTimeout = coordinator == null ? timer.remainingMs() :
            Math.min(coordinator.timeToNextPoll(timer.currentTimeMs()), timer.remainingMs());

    Fetch<K, V> fetch = fetcher.collectFetch();   // 已有缓冲数据，立即返回
    if (!fetch.isEmpty()) return fetch;

    sendFetches();                                // 发送新 Fetch

    if (!cachedSubscriptionHasAllFetchPositions && pollTimeout > retryBackoffMs)
        pollTimeout = retryBackoffMs;

    Timer pollTimer = time.timer(pollTimeout);
    client.poll(pollTimer, () -> !fetcher.hasAvailableFetches());
    timer.update(pollTimer.currentTimeMs());

    return fetcher.collectFetch();
}
```

关键点：

- 如果 `FetchBuffer` 中已有数据，立即返回，不等待网络。
- 否则发送 Fetch，然后在 `client.poll` 中等待响应或超时。
- 如果还有分区缺少 position，不会长时间阻塞，最多等一个 `retry.backoff.ms`，避免 offset 查询失败时卡住。
- `poll(Duration)` 的超时包含元数据/协调阶段；但重平衡回调可能让实际耗时超过 timeout。

### 4.4 poll 流程图

```mermaid
flowchart TD
  A["poll(timeout)"] --> B["acquireAndEnsureOpen()"]
  B --> C{"已 subscribe 或 assign？"}
  C -->|否| C1["抛 IllegalStateException"]
  C -->|是| D["maybeTriggerWakeup()"]
  D --> E["updateAssignmentMetadataIfNeeded()"]
  E --> F{"coordinator.poll() 成功？"}
  F -->|否| G["组协调未完成；本轮可能没有可 Fetch 的 position"]
  F -->|是| H["updateFetchPositions()：OffsetFetch / ListOffsets"]
  H --> I["pollForFetches()"]
  G --> I
  I --> J["collectFetch()：缓冲中已有数据？"]
  J -->|是| P["准备返回记录"]
  J -->|否| L["sendFetches()"]
  L --> M["client.poll()：等待 FetchResponse 或超时"]
  M --> N["collectFetch()：解析 / 反序列化"]
  N --> O{"有记录？"}
  O -->|是| P
  P --> P1["发送下一轮 Fetch（流水线）"]
  P1 --> Q["interceptors.onConsume()"]
  Q --> K["返回 ConsumerRecords"]
  O -->|否| R
  R -->|否| D
  R -->|是| S["返回 ConsumerRecords.empty()"]
```

---

## 5. 组协调与重平衡（classic）

### 5.1 `ConsumerCoordinator.poll`

[ConsumerCoordinator.java:465](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L465)

主要逻辑：

1. 如果有 group 管理，确保 coordinator 已知（否则发 `FindCoordinator`）。
2. 检查 `rejoinNeededOrPending()`：
   - 订阅变化；
   - 元数据变化导致分配快照不匹配；
   - 心跳线程请求 rejoin；
   - 静态成员重启、session 过期等。
3. 需要时执行 `ensureActiveGroup` → `joinGroupIfNeeded`。
4. 执行自动提交 `maybeAutoCommitOffsetsAsync`（如果启用）。

### 5.2 发现 Coordinator

[AbstractCoordinator.java:262](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L262)

```text
ensureCoordinatorReady
  → lookupCoordinator
  → 向 leastLoadedNode 发送 FindCoordinator(group.id)
  → Broker 根据 group.id 计算 __consumer_offsets 分区
  → 返回该分区 Leader 作为 GroupCoordinator
```

`FindCoordinator` 的服务端处理见 [KafkaApis.scala:1588](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L1588)。

### 5.3 JoinGroup / SyncGroup

[AbstractCoordinator.java:456](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L456)

```text
joinGroupIfNeeded()
  ├─ onJoinPrepare()
  │    ├─ 自动提交 offset（如果启用）
  │    └─ 调用 onPartitionsRevoked（eager 或 cooperative）
  ├─ initiateJoinGroup()
  │    ├─ 普通成员：发送 JoinGroup，等待 Leader 分配
  │    └─ Leader：收集所有成员订阅，执行 assignor
  ├─ SyncGroup
  │    ├─ Leader 把分配结果发给 Coordinator
  │    └─ Follower 从 SyncGroupResponse 拿到自己的分配
  └─ onJoinComplete()
       ├─ subscriptions.assignFromSubscribed()
       ├─ 调用 onPartitionsAssigned
       └─ 启动 Heartbeat 线程
```

服务端：

- `KafkaApis.handleJoinGroupRequest`（[KafkaApis.scala:1762](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L1762)）→ `GroupCoordinator.handleJoinGroup`（[GroupCoordinator.scala:159](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L159)）。
- `KafkaApis.handleSyncGroupRequest` → `GroupCoordinator.handleSyncGroup`（[GroupCoordinator.scala:507](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L507)）。
- Group 状态机：`Empty → PreparingRebalance → CompletingRebalance → Stable`，异常时进入 `Dead`。状态定义见 [GroupMetadata.scala:53](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupMetadata.scala#L53)。

### 5.4 Heartbeat 与 `max.poll.interval.ms`

Heartbeat 线程在 [AbstractCoordinator.java:1469](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1469)：

```text
while (running) {
    client.pollNoWakeup();
    if (coordinatorUnknown) lookupCoordinator();
    else if (sessionTimeoutExpired) markCoordinatorUnknown();
    else if (pollTimeoutExpired) maybeLeaveGroup("consumer poll timeout has expired");
    else if (shouldHeartbeat) sendHeartbeatRequest();
    else wait(retryBackoffMs);
}
```

两类超时要区分：

| 配置 | 含义 | 触发方 |
|---|---|---|
| `session.timeout.ms` | Coordinator 认为成员死亡的会话超时 | Broker（收不到心跳） |
| `max.poll.interval.ms` | 应用两次 `poll()` 之间的最大间隔 | 客户端 Heartbeat 线程 |

`max.poll.interval.ms` 默认 300 秒；如果业务处理一批记录超过这个时间，Heartbeat 线程会主动离组，下一次 `poll()` 需要重新加入并可能重复消费。

### 5.5 Eager 与 Cooperative 重平衡

默认分配策略是 `[RangeAssignor, CooperativeStickyAssignor]`：

- **Eager**：所有成员先放弃全部分区，再重新分配；停顿较大。
- **Cooperative**：只撤销需要迁移的分区，分多轮完成；减少 stop-the-world。

`ConsumerCoordinator.onJoinComplete`（[ConsumerCoordinator.java:331](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L331)）会根据协议类型处理增量撤销与新增，并触发 `onPartitionsRevoked/Assigned` 回调。

### 5.6 重平衡时序图

```mermaid
sequenceDiagram
  autonumber
  participant App as 应用线程
  participant C as KafkaConsumer
  participant Coord as ConsumerCoordinator
  participant HB as HeartbeatThread
  participant B as GroupCoordinator
  participant Other as 其他消费者

  App->>C: poll()
  C->>Coord: poll()
  Coord->>B: FindCoordinator(group.id)
  B-->>Coord: coordinator 节点
  Note over Coord: 需要 rejoin
  Coord->>Coord: onJoinPrepare（自动提交 / revoke 回调）
  Coord->>B: JoinGroup
  Other->>B: JoinGroup
  B-->>Coord: JoinGroupResponse（Leader 或成员列表）
  alt 本机是 Leader
    Coord->>Coord: assignor.assign() 计算分配
    Coord->>B: SyncGroup(所有成员的 assignment)
    B-->>Other: SyncGroupResponse(各自 assignment)
  else 本机是 Follower
    Coord->>B: SyncGroup(空 assignment)
    B-->>Coord: SyncGroupResponse(自己的 assignment)
  end
  Coord->>Coord: onJoinComplete：assignFromSubscribed + onPartitionsAssigned
  Coord->>HB: startHeartbeatThreadIfNeeded()
  HB->>B: Heartbeat（周期）
  B-->>HB: HeartbeatResponse
  C-->>App: 继续 Fetch
```

---

## 6. 消费位置初始化与 offset reset

### 6.1 position 从哪里来

分区刚被分配时，`position` 还不存在。`updateFetchPositions`（[LegacyKafkaConsumer.java:1176](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L1176)）按顺序处理：

1. **Leader 变更校验**：`validatePositionsIfNeeded`，通过 Leader Epoch 检测日志是否发生截断。
2. **已全部有 position**：直接返回。
3. **拉取 committed offset**：`coordinator.initWithCommittedOffsetsIfNeeded`（[ConsumerCoordinator.java:899](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L899)）向 Coordinator 发 `OffsetFetch`。
4. **没有 committed offset**：按 `auto.offset.reset` 标记需要重置。
5. **ListOffsets**：`offsetFetcher.resetPositionsIfNeeded`（[OffsetFetcher.java:102](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/OffsetFetcher.java#L102)）向分区 Leader 查询 earliest/latest offset，并设置 position。

### 6.2 `auto.offset.reset`

| 值 | 行为 |
|---|---|
| `latest`（默认） | 没有 committed offset 时从日志末尾开始 |
| `earliest` | 从日志起始位置开始 |
| `none` | 不自动重置，抛 `NoOffsetForPartitionException` |

如果 committed offset 越界（`OFFSET_OUT_OF_RANGE`），同样按该策略处理；`none` 时抛异常。

### 6.3 位置初始化时序图

```mermaid
sequenceDiagram
  autonumber
  participant C as KafkaConsumer
  participant Coord as ConsumerCoordinator
  participant OF as OffsetFetcher
  participant B as GroupCoordinator
  participant L as Partition Leader

  C->>C: 分区分配完成
  C->>C: updateFetchPositions()
  C->>C: validatePositionsIfNeeded()
  alt 没有 committed offset
    C->>Coord: initWithCommittedOffsetsIfNeeded()
    Coord->>B: OffsetFetch(group, partitions)
    B-->>Coord: 已提交 offset / 无
  end
  alt 需要重置
    C->>OF: resetPositionsIfNeeded()
    OF->>L: ListOffsets(earliest/latest)
    L-->>OF: offset
    OF->>C: 设置 position
  else committed offset 有效
    C->>C: 使用 committed offset 作为 position
  end
  C->>C: 进入 Fetch 阶段
```

---

## 7. Fetch 请求与 Broker 读取

### 7.1 客户端构造 Fetch

[Fetcher.java:104](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Fetcher.java#L104)

```java
public synchronized int sendFetches() {
    Map<Node, FetchSessionHandler.FetchRequestData> fetchRequests = prepareFetchRequests();
    sendFetchesInternal(fetchRequests, successHandler, errorHandler);
    return fetchRequests.size();
}
```

`prepareFetchRequests`（[AbstractFetch.java:402](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java#L402)）会：

1. 选出 **fetchable** 分区：已分配、未暂停、有 position、没有缓冲数据。
2. 选择读取副本：优先使用 preferred read replica，否则使用 Leader。
3. 跳过连接不可用或已有 in-flight Fetch 的节点。
4. 为每个分区构造 `FetchRequest.PartitionData`：
   - `fetchOffset`
   - `logStartOffset`
   - `maxBytes`
   - `currentLeaderEpoch`
5. 通过 `FetchSessionHandler` 生成增量 Fetch 请求（KIP-227）。

请求构造见 [AbstractFetch.java:289](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java#L289)：

```java
FetchRequest.Builder request = FetchRequest.Builder
        .forConsumer(maxVersion, fetchConfig.maxWaitMs, fetchConfig.minBytes, requestData.toSend())
        .isolationLevel(fetchConfig.isolationLevel)
        .setMaxBytes(fetchConfig.maxBytes)
        .metadata(requestData.metadata())
        .removed(requestData.toForget())
        .replaced(requestData.toReplace())
        .rackId(fetchConfig.clientRackId);
```

关键参数：

| 参数 | 作用 |
|---|---|
| `fetch.min.bytes` | Broker 至少攒够多少字节才返回 |
| `fetch.max.wait.ms` | 数据不足时最长等多久 |
| `fetch.max.bytes` | 单次 FetchResponse 总大小上限 |
| `max.partition.fetch.bytes` | 单分区返回上限 |
| `max.poll.records` | 单次 `poll()` 最多返回多少条记录 |

### 7.2 Broker 处理 Fetch

请求路径：

```text
SocketServer
  → RequestChannel
  → KafkaRequestHandler
  → KafkaApis.handleFetchRequest
  → ReplicaManager.fetchMessages
  → Partition.fetchRecords
  → UnifiedLog.read
  → LogSegment.read
```

入口见 [KafkaApis.scala:741](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L741)。主要步骤：

1. **权限检查**：普通消费者需要 topic 的 `READ` 权限；副本 Fetch 需要 `CLUSTER_ACTION`。
2. **FetchSession**：`fetchManager.newContext(...)` 处理 sessionId/epoch，支持增量分区列表。
3. **Topic/Partition 校验**：不存在返回 `UNKNOWN_TOPIC_OR_PARTITION`。
4. **构造 `FetchParams`**：`maxWait`、`minBytes`、`maxBytes`、隔离级别。
5. **`ReplicaManager.fetchMessages`**（[ReplicaManager.scala:1636](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ReplicaManager.scala#L1636)）：
   - 先尝试从本地日志读取；
   - 如果已有足够数据、或 `maxWait <= 0`、或有错误，立即响应；
   - 否则创建 `DelayedFetch` 放入 purgatory。

`Partition.fetchRecords`（[Partition.scala:1402](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L1402)）最终调用 `UnifiedLog.read`（[UnifiedLog.scala:1234](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L1234)）读取日志段。

### 7.3 长轮询：DelayedFetch

[DelayedFetch.java:47](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/DelayedFetch.scala#L47)

`DelayedFetch.tryComplete`（[DelayedFetch.java:74](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/DelayedFetch.scala#L74)）会在以下情况完成：

- 累积可读字节数达到 `fetch.min.bytes`；
- 达到 `fetch.max.wait.ms` 超时；
- 分区不再是本机 Leader、epoch 被 fence、日志段变化等异常情况；
- 发现 diverging epoch，需要客户端截断。

效果：消费者在没有数据时不会频繁轮询 Broker，而是让请求挂起等待新数据。

### 7.4 隔离级别与事务可见性

`FetchRequest` 携带 `isolation.level`：

- `read_uncommitted`：读到 HW 之前的消息，包括未提交事务的数据。
- `read_committed`：最多读到 **LSO（Last Stable Offset）**，并返回 `abortedTransactions` 列表；客户端据此过滤已中止事务的批次。

Broker 侧使用 `FetchIsolation`：

- `LOG_END`
- `HIGH_WATERMARK`
- `TXN_COMMITTED`（对应 LSO）

响应中包含：

- `highWatermark`
- `lastStableOffset`
- `abortedTransactions`
- `records`
- `preferredReadReplica`
- `currentLeader`（新版本）

### 7.5 Fetch 时序图

```mermaid
sequenceDiagram
  autonumber
  participant App as 应用线程
  participant F as Fetcher
  participant NC as ConsumerNetworkClient
  participant B as Broker
  participant RM as ReplicaManager
  participant P as Partition
  participant LOG as UnifiedLog
  participant DF as DelayedFetch

  App->>F: sendFetches()
  F->>F: prepareFetchRequests() / FetchSessionHandler
  F->>NC: send(FetchRequest)
  NC->>B: TCP FetchRequest
  B->>B: KafkaApis.handleFetchRequest
  B->>RM: fetchMessages()
  RM->>P: fetchRecords()
  P->>LOG: read(fetchOffset, maxBytes, isolation)
  LOG-->>P: FileRecords / MemoryRecords
  P-->>RM: LogReadInfo
  alt 数据足够 / 超时为 0
    RM-->>B: responseCallback(partitionData)
  else 数据不足
    RM->>DF: 注册 DelayedFetch
    Note over DF: 等待 fetch.min.bytes 或 fetch.max.wait.ms
    DF-->>RM: 完成
    RM-->>B: responseCallback(partitionData)
  end
  B-->>NC: FetchResponse
  NC-->>F: handleFetchSuccess()
  F->>F: 生成 CompletedFetch，放入 FetchBuffer
  App->>F: collectFetch()
  F-->>App: ConsumerRecords
```

---

## 8. 响应解析、反序列化与 position 推进

### 8.1 `handleFetchSuccess`

[AbstractFetch.java:142](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java#L142)

```java
protected void handleFetchSuccess(Node fetchTarget,
                                  FetchSessionHandler.FetchRequestData data,
                                  ClientResponse resp) {
    FetchResponse response = (FetchResponse) resp.responseBody();
    FetchSessionHandler handler = sessionHandler(fetchTarget.id());
    if (!handler.handleResponse(response, requestVersion)) return;

    Map<TopicPartition, PartitionData> responseData =
            response.responseData(handler.sessionTopicNames(), requestVersion);
    for (Map.Entry<TopicPartition, PartitionData> entry : responseData.entrySet()) {
        CompletedFetch completedFetch = new CompletedFetch(...);
        fetchBuffer.add(completedFetch);
    }
}
```

同时处理：

- `NOT_LEADER_OR_FOLLOWER` / `FENCED_LEADER_EPOCH`：更新 Leader 信息，触发 position 校验；
- FetchSession 错误：重建 session；
- 指标：延迟、字节数、分区 lag。

### 8.2 `FetchCollector`

[FetchCollector.java:93](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java#L93)

```java
public Fetch<K, V> collectFetch(FetchBuffer fetchBuffer) {
    int recordsRemaining = fetchConfig.maxPollRecords;
    while (recordsRemaining > 0) {
        CompletedFetch next = fetchBuffer.nextInLineFetch();
        ...
        Fetch<K, V> nextFetch = fetchRecords(next, recordsRemaining);
        recordsRemaining -= nextFetch.numRecords();
        fetch.add(nextFetch);
    }
    return fetch;
}
```

它负责：

- 跳过已不再分配或暂停的分区；
- 检查 `CompletedFetch.nextFetchOffset` 是否与当前 position 对齐；
- 限制单次 `poll()` 的记录数；
- 更新 `SubscriptionState.position`。

### 8.3 `CompletedFetch` 解析

[CompletedFetch.java:254](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java#L254)

```java
<K, V> List<ConsumerRecord<K, V>> fetchRecords(FetchConfig fetchConfig,
                                               Deserializers<K, V> deserializers,
                                               int maxRecords) {
    for (int i = 0; i < maxRecords; i++) {
        lastRecord = nextFetchedRecord(fetchConfig);
        if (lastRecord == null) break;

        ConsumerRecord<K, V> record = parseRecord(deserializers, ...);
        records.add(record);
        nextFetchOffset = lastRecord.offset() + 1;
    }
    return records;
}
```

`nextFetchedRecord` 内部处理：

1. 遍历 `RecordBatch` 和 record；
2. `check.crcs=true` 时校验 CRC；
3. 跳过 `offset < nextFetchOffset` 的旧记录；
4. `read_committed` 时：
   - 跳过 control batch（事务标记）；
   - 跳过已中止事务的批次；
   - 遇到 abort marker 时清理 aborted producer 状态。
5. 逐条反序列化 key/value；
6. 生成 `ConsumerRecord`，包含 topic/partition/offset/timestamp/headers/leaderEpoch。

### 8.4 position 推进

`FetchCollector` 在返回记录前更新 position：

```java
SubscriptionState.FetchPosition nextPosition = new SubscriptionState.FetchPosition(
        nextInLineFetch.nextFetchOffset(),
        nextInLineFetch.lastEpoch(),
        position.currentLeader);
subscriptions.position(tp, nextPosition);
```

所以：

- **position 在记录返回给用户之前就前进了**；
- 如果用户处理失败，内存 position 不会回退；
- 自动提交提交的是这个 position；
- 这正是“至少一次/至多一次”语义的来源。

### 8.5 拦截器与返回

`LegacyKafkaConsumer.poll` 在返回前调用：

```java
return this.interceptors.onConsume(new ConsumerRecords<>(fetch.records()));
```

因此 `ConsumerInterceptor.onConsume` 在应用线程执行，可以修改或过滤记录。

---

## 9. 位移提交

### 9.1 自动提交

`ConsumerCoordinator.poll` 每轮检查：

[ConsumerCoordinator.java:1152](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1152)

```java
public void maybeAutoCommitOffsetsAsync(long now) {
    if (autoCommitEnabled && now >= nextAutoCommitTimer.deadlineMs()) {
        autoCommitOffsetRequestFuture = maybeAutoCommitOffsetsAsync();
        nextAutoCommitTimer.updateAndReset(autoCommitIntervalMs);
    }
}
```

自动提交的时机：

- 每次 `poll()` 的协调阶段；
- 重平衡前的 `onJoinPrepare`；
- 关闭消费者时（如果启用自动提交）。

自动提交提交的是 `subscriptions.allConsumed()`，即各分区当前 position。

### 9.2 手动提交

- `commitSync()`：阻塞直到提交完成或超时；失败可能抛 `CommitFailedException`。
- `commitAsync()`：异步提交，回调在后续 `poll()` 的网络处理中执行。
- 提交的 offset 应该是**下一条要消费的记录 offset**，通常是 `lastProcessedOffset + 1`。

客户端实现：

- [ConsumerCoordinator.java:1002](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1002) `commitOffsetsAsync`
- [ConsumerCoordinator.java:1096](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1096) `commitOffsetsSync`

### 9.3 Broker 端提交

```text
KafkaApis.handleOffsetCommitRequest
  → GroupCoordinator.handleCommitOffsets
  → GroupMetadataManager.storeOffsets
  → 追加到 __consumer_offsets
```

- `KafkaApis.handleOffsetCommitRequest`：[KafkaApis.scala:427](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L427)
- `GroupCoordinator.handleCommitOffsets`：[GroupCoordinator.scala:943](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L943)
- `GroupMetadataManager.storeOffsets`：[GroupMetadataManager.scala:453](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupMetadataManager.scala#L453)

Coordinator 会校验：

- `generationId` 是否匹配；
- `memberId` 是否有效；
- 静态成员 `group.instance.id` 是否被 fence；
- 是否处于 rebalance 中。

典型错误：

| 错误 | 含义 |
|---|---|
| `ILLEGAL_GENERATION` | 提交来自旧 generation，需要 rejoin |
| `UNKNOWN_MEMBER_ID` | 成员已不在组内 |
| `REBALANCE_IN_PROGRESS` | 正在重平衡，提交被拒绝 |
| `FENCED_INSTANCE_ID` | 静态成员被其他实例取代 |

### 9.4 提交时序图

```mermaid
sequenceDiagram
  autonumber
  participant App as 应用线程
  participant C as ConsumerCoordinator
  participant B as GroupCoordinator
  participant GM as GroupMetadataManager
  participant T as __consumer_offsets

  alt 自动提交
    App->>C: poll() → maybeAutoCommitOffsetsAsync()
  else 手动提交
    App->>C: commitSync() / commitAsync()
  end
  C->>B: OffsetCommit(group, generation, member, offsets)
  B->>B: 校验 generation / member / static instance
  B->>GM: storeOffsets()
  GM->>T: append offset records
  T-->>GM: append 成功
  GM-->>B: 存储完成
  B-->>C: OffsetCommitResponse
  C-->>App: 提交成功 / 回调和异常
```

---

## 10. 事务隔离：read_committed

### 10.1 LSO 与 aborted transactions

当 `isolation.level=read_committed`：

- Broker 只返回 offset 小于 **LSO（Last Stable Offset）** 的数据；
- LSO 之前的所有事务都必须已经提交或中止；
- FetchResponse 携带 `abortedTransactions` 列表；
- 客户端跳过这些事务对应的批次，不把已中止的数据返回给应用。

`read_uncommitted` 则只受 HW 限制，可能读到未提交事务的数据。

### 10.2 客户端过滤

[CompletedFetch.java:205](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java#L205)

```java
if (fetchConfig.isolationLevel == IsolationLevel.READ_COMMITTED && currentBatch.hasProducerId()) {
    consumeAbortedTransactionsUpTo(currentBatch.lastOffset());

    long producerId = currentBatch.producerId();
    if (containsAbortMarker(currentBatch)) {
        abortedProducerIds.remove(producerId);
    } else if (isBatchAborted(currentBatch)) {
        nextFetchOffset = currentBatch.nextOffset();
        continue;              // 跳过已中止事务的批次
    }
}
```

同时：

- **control batch 不会返回给用户**；
- tombstone（value 为 null 的普通记录）仍会返回；
- `sendOffsetsToTransaction` 可把消费位移写入事务，配合事务生产者实现 Kafka Streams 的精确一次。

---

## 11. 错误处理、长轮询与背压

### 11.1 Fetch 常见错误

| 错误 | 客户端行为 |
|---|---|
| `NOT_LEADER_OR_FOLLOWER` | 更新元数据，校验 position，重试 |
| `FENCED_LEADER_EPOCH` | 更新 Leader 信息，校验 position |
| `UNKNOWN_TOPIC_OR_PARTITION` | 刷新元数据；可能等待 topic 创建 |
| `OFFSET_OUT_OF_RANGE` | 按 `auto.offset.reset` 重置；`none` 则抛异常 |
| `TOPIC_AUTHORIZATION_FAILED` | 抛 `TopicAuthorizationException` |
| `FETCH_SESSION_ID_NOT_FOUND` / `INVALID_FETCH_SESSION_EPOCH` | 重建 FetchSession，发全量请求 |
| `KAFKA_STORAGE_ERROR` | 重试/更新元数据 |
| `UNSUPPORTED_COMPRESSION_TYPE` | 客户端不支持该压缩算法 |

### 11.2 Leader Epoch 与日志截断

当分区 Leader 变化时，客户端用 `OffsetsForLeaderEpoch` 校验当前 position 是否仍然有效：

- 如果发现日志截断（diverging epoch），需要把 position 回退到安全位置；
- 避免读到不一致的数据。

相关逻辑在 `OffsetFetcher.validatePositionsIfNeeded` 与 `SubscriptionState.maybeValidatePositionForCurrentLeader`。

### 11.3 长轮询与背压

- **长轮询**：`fetch.min.bytes` + `fetch.max.wait.ms` 让 Broker 在没数据时挂起请求。
- **单次 poll 限制**：`max.poll.records` 限制返回条数，避免一次处理过多。
- **FetchBuffer 背压**：某个分区已有缓冲数据时，`fetchablePartitions` 会排除它，不再继续拉取，防止内存无限增长。
- **pause/resume**：暂停的分区不会被 Fetch；已缓冲的数据会保留，恢复后继续返回。
- **max.poll.interval.ms**：应用处理太慢会被踢出组，触发重平衡。

### 11.4 wakeup 与 close

- `wakeup()` 可以从其他线程调用，让阻塞中的 `poll()` 尽快返回并抛 `WakeupException`。
- `close()` 会停止 Fetch、离开组（如果配置）、提交 offset（如果启用自动提交）、关闭网络连接。

---

## 12. 配置速查

| 配置 | 3.7 默认值 | 作用 |
|---|---|---|
| `group.id` | 无 | 消费者组；为空则不做组管理 |
| `group.protocol` | `classic` | classic 或 KIP-848 consumer 协议 |
| `auto.offset.reset` | `latest` | 无 committed offset/越界时的重置策略 |
| `enable.auto.commit` | `true` | 是否自动提交 offset |
| `auto.commit.interval.ms` | 5000 | 自动提交间隔 |
| `fetch.min.bytes` | 1 | Broker 最少返回字节数 |
| `fetch.max.wait.ms` | 500 | 数据不足时最长等待 |
| `fetch.max.bytes` | 50 MiB | 单次 Fetch 响应总上限 |
| `max.partition.fetch.bytes` | 1 MiB | 单分区返回上限 |
| `max.poll.records` | 500 | 单次 `poll()` 最多记录数 |
| `max.poll.interval.ms` | 300000 | 两次 `poll()` 最大间隔 |
| `session.timeout.ms` | 45000 | 组成员会话超时 |
| `heartbeat.interval.ms` | 3000 | 心跳间隔 |
| `partition.assignment.strategy` | Range + CooperativeSticky | 分区分配策略 |
| `isolation.level` | `read_uncommitted` | 事务隔离级别 |
| `check.crcs` | `true` | 是否校验记录 CRC |
| `allow.auto.create.topics` | `true` | 订阅不存在的 topic 时是否允许自动创建 |
| `group.instance.id` | 无 | 静态成员 ID |

默认值见 [ConsumerConfig.java:405](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L405) 至 [ConsumerConfig.java:636](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L636)。

---

## 13. 源码地图

| 主题 | 文件 | 关键位置 |
|---|---|---|
| 消费者门面 | [KafkaConsumer.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java) | [poll:873](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/KafkaConsumer.java#L873) |
| 实现选择 | [ConsumerDelegateCreator.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerDelegateCreator.java) | [create:56](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerDelegateCreator.java#L56) |
| classic 实现 | [LegacyKafkaConsumer.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java) | [poll:589](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L589) |
| 订阅 | [LegacyKafkaConsumer.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java) | [subscribe:416](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L416)，[assign:553](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L553) |
| 协调器 | [ConsumerCoordinator.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java) | [poll:465](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L465) |
| 加入组 | [AbstractCoordinator.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java) | [ensureActiveGroup:406](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L406)，[joinGroupIfNeeded:456](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L456) |
| 心跳线程 | [AbstractCoordinator.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java) | [HeartbeatThread.run:1469](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1469) |
| Fetch 客户端 | [Fetcher.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Fetcher.java) | [sendFetches:104](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/Fetcher.java#L104) |
| Fetch 请求 | [AbstractFetch.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java) | [prepareFetchRequests:402](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java#L402) |
| 记录解析 | [FetchCollector.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java) | [collectFetch:93](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java#L93) |
| 单分区解析 | [CompletedFetch.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java) | [fetchRecords:254](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java#L254) |
| 位移初始化 | [OffsetFetcher.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/OffsetFetcher.java) | [resetPositionsIfNeeded:102](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/OffsetFetcher.java#L102) |
| 自动提交 | [ConsumerCoordinator.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java) | [maybeAutoCommitOffsetsAsync:1152](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1152) |
| Broker Fetch | [KafkaApis.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala) | [handleFetchRequest:741](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L741) |
| 副本读取 | [ReplicaManager.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ReplicaManager.scala) | [fetchMessages:1636](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ReplicaManager.scala#L1636) |
| 分区读取 | [Partition.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala) | [fetchRecords:1402](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L1402) |
| 日志读取 | [UnifiedLog.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala) | [read:1234](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L1234) |
| 长轮询 | [DelayedFetch.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/DelayedFetch.scala) | [tryComplete:74](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/DelayedFetch.scala#L74) |
| 组协调器 | [GroupCoordinator.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala) | [handleJoinGroup:159](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L159) |
| 位移存储 | [GroupMetadataManager.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupMetadataManager.scala) | [storeOffsets:453](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupMetadataManager.scala#L453) |
| 配置 | [ConsumerConfig.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java) | [405](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L405) 起 |

---

## 14. KIP-848 新协议简述

如果配置：

```properties
group.protocol=consumer
```

则 `ConsumerDelegateCreator` 选择 `AsyncKafkaConsumer`（[AsyncKafkaConsumer.java:147](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AsyncKafkaConsumer.java#L147)），主要差异：

- **线程模型**：应用线程与 `ConsumerNetworkThread` 分离；应用通过事件队列提交订阅、poll、commit 等操作。
- **组协议**：使用 `ConsumerGroupHeartbeat` 维持成员状态；分区分配由服务端 Group Coordinator 完成，不再由客户端 Leader 执行 assignor。
- **请求管理**：`MembershipManager`、`FetchRequestManager`、`CommitRequestManager`、`HeartbeatRequestManager` 分工管理不同请求。
- **Broker 侧**：新协议由 `group-coordinator` 模块的 Group Coordinator 实现处理。
- **默认**：3.7 仍然默认 `group.protocol=classic`；新协议是可选项，需要 Broker/客户端版本匹配。

对于大多数现有应用，classic 流程仍然是默认路径；新协议的价值在于减少重平衡停顿、把分配逻辑集中到服务端。

---

## 15. 一页总结

1. `KafkaConsumer.poll()` 委托给 `LegacyKafkaConsumer`（默认）。
2. `poll()` 先做组协调：发现 Coordinator、必要时 JoinGroup/SyncGroup、自动提交。
3. 再确保每个分区有 position：OffsetFetch 拿 committed offset；没有则 ListOffsets 按 `auto.offset.reset` 重置。
4. `Fetcher.sendFetches()` 按 Leader/Preferred Replica 构造 Fetch，使用 FetchSession 做增量请求。
5. Broker `KafkaApis.handleFetchRequest` 校验权限和 topic，交给 `ReplicaManager.fetchMessages`。
6. `Partition.fetchRecords` 从 `UnifiedLog` 读取；数据不足时 `DelayedFetch` 长轮询。
7. 客户端 `CompletedFetch` 解析批次、校验 CRC、按隔离级别过滤事务/控制记录、反序列化。
8. `FetchCollector` 最多返回 `max.poll.records` 条，并在返回前推进 position。
9. 拦截器 `onConsume` 执行后，`ConsumerRecords` 返回应用。
10. 自动提交按 `auto.commit.interval.ms` 提交 position；手动提交用 `commitSync/commitAsync`。
11. 提交写入 `__consumer_offsets`，由 GroupCoordinator 管理；generation/member 校验失败会触发 rejoin。
12. `max.poll.interval.ms` 超时、心跳失败、订阅/元数据变化都会触发重平衡。
13. `read_committed` 只读到 LSO，客户端过滤已中止事务的批次。
14. KIP-848 可选地把分配与成员管理搬到服务端，默认 classic 流程保持不变。

---

## 16. 一句话总结

消费者不是“从 Broker 拉一条消息”这么简单：`poll()` 把 **组协调、位移初始化、Fetch、反序列化、位置推进、自动提交** 串成一个循环；Broker 侧再通过 **GroupCoordinator + ReplicaManager + DelayedFetch** 完成成员管理、日志读取与长轮询。理解这条链路，才能正确解释重平衡、重复消费、长轮询和消费延迟。
