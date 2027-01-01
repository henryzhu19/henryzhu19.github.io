---
title: "Kafka 3.7.0 生产者发送全流程：从 send() 到 Broker 落盘与应答"
date: 2026-12-31T22:09:01+08:00
lastmod: 2026-12-31T22:09:01+08:00
draft: false
categories: ["Kafka"]
tags: ["Kafka", "生产者", "源码"]
series: ["Kafka 3.7.0 源码剖析"]
order: 1
---
> 源码基线：Apache Kafka 3.7.0。文中路径相对于仓库根目录，行号以当前源码为准。
>
> 本文重点梳理**普通生产**的完整链路，并在最后补充**幂等生产者**与**事务生产者**的差异。压缩、攒批、零拷贝的底层细节可参考 [kafka-high-throughput-io.md](/posts/kafka/kafka-high-throughput-io/)。
>
> 文中的流程图和时序图使用 Mermaid 语法，需在支持 Mermaid 的 Markdown 渲染器（如 Qoder、GitHub、Typora 等）中查看。

---

## 0. 先记住三件事

1. **`send()` 不是“发网络请求”**：它只负责元数据检查、序列化、选分区、把记录追加到内存中的 `RecordAccumulator`，然后立刻返回一个 `Future`。
2. **真正的网络 I/O 在 Sender 线程**：后台 I/O 线程负责 `ready → drain → 组包 → 发送 → 收响应 → 完成/重试`。
3. **异步完成回调在 Sender 线程执行**：`Callback.onCompletion()` 通常由 Sender I/O 线程触发；只有 `send()` 在同步阶段直接抛出 `ApiException` 时，回调才会在调用线程执行。`Future.get()` 则会阻塞调用线程直到批次完成。

---

## 1. 角色与线程模型

```mermaid
flowchart LR
  subgraph APP["应用线程（调用 send 的线程）"]
    A["ProducerRecord"] --> B["KafkaProducer.send()"]
    B --> C["拦截器 / 序列化 / 选分区"]
    C --> D["RecordAccumulator.append()"]
    D --> E["FutureRecordMetadata 返回给应用"]
  end

  subgraph IO["Producer I/O 线程（Sender）"]
    D --> F["ready() / drain()"]
    F --> G["按 Broker 分组，构造 ProduceRequest"]
    G --> H["NetworkClient.send()"]
    H --> I["Selector：非阻塞连接/写/读"]
  end

  I -->|TCP| J["Broker SocketServer"]
  J --> K["RequestChannel → KafkaRequestHandler"]
  K --> L["KafkaApis.handleProduceRequest"]
  L --> M["ReplicaManager.appendRecords"]
  M --> N["Partition.appendRecordsToLeader"]
  N --> O["UnifiedLog.append（分配 offset、写日志）"]
  O --> P["Follower Fetch 复制"]
  P --> Q["HW 推进 / DelayedProduce 完成"]
  Q --> R["ProduceResponse"]
  R --> I
  I --> S["handleProduceResponse"]
  S --> T["completeBatch / retry / fail"]
  T --> E
```

| 角色 | 职责 |
|---|---|
| 应用线程 | 调用 `send()`；完成拦截、序列化、分区选择、内存追加；可能阻塞在元数据或缓冲区等待上 |
| Sender 线程 | 唯一的网络发送线程；负责攒批出队、请求构造、重试、响应处理、回调触发 |
| NetworkClient / Selector | 管理连接、请求版本协商、in-flight 请求、correlation id、请求超时、非阻塞读写 |
| Broker 网络层 | SocketServer（Acceptor/Processor）、RequestChannel、KafkaRequestHandlerPool |
| Broker 业务层 | `KafkaApis` 鉴权/校验，`ReplicaManager` 追加与复制，`UnifiedLog` 落盘 |
| Controller / 元数据 | 提供分区 Leader、Broker 列表、Leader Epoch 等信息 |

---

## 2. Producer 启动时发生了什么

`KafkaProducer` 构造时会创建并启动 Sender 线程：

[KafkaProducer.java:462](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L462)

```java
this.sender = newSender(logContext, kafkaClient, this.metadata);
String ioThreadName = NETWORK_THREAD_PREFIX + " | " + clientId;
this.ioThread = new KafkaThread(ioThreadName, this.sender, true);
this.ioThread.start();
```

主要组件：

- **序列化器**：`key.serializer` / `value.serializer`。
- **分区器**：显式指定、用户自定义 `Partitioner`，或内置分区器。
- **`ProducerMetadata`**：从 bootstrap servers 获取集群元数据。
- **`RecordAccumulator`**：按 topic-partition 维护待发送批次；内部使用 `BufferPool` 管理内存。
- **`NetworkClient`**：封装 `Selector`，管理连接和 in-flight 请求。
- **`TransactionManager`**：幂等/事务状态；3.7 默认开启幂等。
- **`Sender`**：实现 `Runnable`，在独立 I/O 线程中循环运行。

Sender 创建时的关键参数见 [KafkaProducer.java:518](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L518)：

```java
int maxInflightRequests = producerConfig.getInt(MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION);
...
return new Sender(logContext, client, metadata, accumulator,
        maxInflightRequests == 1,          // guaranteeMessageOrder
        maxRequestSize, acks, retries, ...);
```

---

## 3. `send()` 的同步阶段

### 3.1 调用链总览

```text
KafkaProducer.send(record, callback)
  └─ interceptors.onSend(record)
  └─ doSend(record, callback)
       ├─ throwIfProducerClosed()
       ├─ waitOnMetadata(topic, partition, max.block.ms)   // 可能阻塞
       ├─ keySerializer.serialize()
       ├─ valueSerializer.serialize()
       ├─ partition(record, key, value, cluster)
       ├─ estimateSizeInBytesUpperBound() / ensureValidRecordSize()
       ├─ accumulator.append(...)                          // 可能阻塞
       ├─ transactionManager.maybeAddPartition()           // 事务模式
       ├─ sender.wakeup()                                  // 批次满/新建批次
       └─ return FutureRecordMetadata
```

入口在 [KafkaProducer.java:961](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L961)，核心在 [KafkaProducer.java:986](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L986)。

### 3.2 元数据等待：`waitOnMetadata`

[KafkaProducer.java:1118](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L1118)

```java
Cluster cluster = metadata.fetch();
metadata.add(topic, nowMs);

Integer partitionsCount = cluster.partitionCountForTopic(topic);
if (partitionsCount != null && (partition == null || partition < partitionsCount))
    return new ClusterAndWaitTime(cluster, 0);       // 缓存命中，直接返回

do {
    metadata.add(topic, nowMs + elapsed);
    int version = metadata.requestUpdateForTopic(topic);
    sender.wakeup();                                  // 唤醒 Sender 去拉元数据
    metadata.awaitUpdate(version, remainingWaitMs);   // 应用线程阻塞等待
    ...
} while (partitionsCount == null || (partition != null && partition >= partitionsCount));
```

关键点：

- 元数据**命中**：直接返回，不会阻塞。
- 元数据**缺失**：应用线程在 `ProducerMetadata.awaitUpdate` 上等待；Sender 线程负责发 `MetadataRequest`，收到响应后更新元数据并唤醒应用线程。
- 等待上限是 `max.block.ms`（默认 60 秒），超时抛 `TimeoutException`。

`awaitUpdate` 的实现在 [ProducerMetadata.java:117](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerMetadata.java#L117)。

### 3.3 序列化与分区

```java
byte[] serializedKey = keySerializer.serialize(topic, headers, record.key());
byte[] serializedValue = valueSerializer.serialize(topic, headers, record.value());
int partition = partition(record, serializedKey, serializedValue, cluster);
```

分区规则见 [KafkaProducer.java:1419](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L1419)：

1. `record.partition()` 显式指定 → 直接使用。
2. 配置了自定义 `Partitioner` → 调用用户分区器。
3. 有 key 且未忽略 key → `BuiltInPartitioner.partitionForKey()` 做哈希。
4. 没有 key → 返回 `RecordMetadata.UNKNOWN_PARTITION`，由 `RecordAccumulator` 内部的 **粘性分区器（Sticky Partitioner）** 选择分区。

粘性分区器的目标是：在批次切换前尽量把数据写到同一个分区，从而形成更大的批次、降低延迟。实现见 [BuiltInPartitioner.java:39](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/BuiltInPartitioner.java#L39)。

### 3.4 记录大小校验

[KafkaProducer.java:1178](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L1178)

```java
private void ensureValidRecordSize(int size) {
    if (size > maxRequestSize)
        throw new RecordTooLargeException(... max.request.size ...);
    if (size > totalMemorySize)
        throw new RecordTooLargeException(... buffer.memory ...);
}
```

这里使用 `AbstractRecords.estimateSizeInBytesUpperBound(...)` 做**保守估算**，会考虑当前可用的最大 magic 版本和压缩类型。

### 3.5 追加到 `RecordAccumulator`

[RecordAccumulator.java:284](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L284)

核心步骤：

1. 取该 topic 的 `TopicInfo`，内部维护 `Map<partition, Deque<ProducerBatch>>`。
2. 如果分区是 `UNKNOWN_PARTITION`，用粘性分区器选一个分区。
3. 在分区锁内尝试追加到最后一个 `ProducerBatch`。
4. 如果没有空间，关闭当前批次，向 `BufferPool` 申请新 buffer。
5. 用 `MemoryRecordsBuilder` 创建新批次；记录写入时按 `compression.type` 压缩。
6. 返回 `RecordAppendResult`，其中包含每条记录的 `FutureRecordMetadata`、是否满批、是否新建批次等。

关键代码：

[RecordAccumulator.java:391](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L391)

```java
MemoryRecordsBuilder recordsBuilder = recordsBuilder(buffer, apiVersions.maxUsableProduceMagic());
ProducerBatch batch = new ProducerBatch(new TopicPartition(topic, partition), recordsBuilder, nowMs);
FutureRecordMetadata future = Objects.requireNonNull(
        batch.tryAppend(timestamp, key, value, headers, callbacks, nowMs));

dq.addLast(batch);
incomplete.add(batch);
```

### 3.6 `send()` 决策流程图

```mermaid
flowchart TD
  A["send(record)"] --> B["interceptors.onSend()"]
  B --> C{"Producer 已关闭？"}
  C -->|是| C1["抛 IllegalStateException"]
  C -->|否| D["waitOnMetadata()"]
  D --> E{"topic/partition 元数据已缓存？"}
  E -->|是| F["序列化 key/value"]
  E -->|否| G["requestUpdateForTopic() + sender.wakeup()"]
  G --> H["awaitUpdate(max.block.ms)<br/>应用线程阻塞"]
  H --> I{"在 max.block.ms 内更新成功？"}
  I -->|否| I1["抛 TimeoutException"]
  I -->|是| F
  F --> J["partition()：显式 / 自定义 / key 哈希 / 粘性"]
  J --> K["估算大小 + ensureValidRecordSize()"]
  K --> L{"超过 max.request.size<br/>或 buffer.memory？"}
  L -->|是| L1["抛 RecordTooLargeException"]
  L -->|否| M["accumulator.append()"]
  M --> N{"当前分区最后一个 batch<br/>还有空间？"}
  N -->|是| O["ProducerBatch.tryAppend()"]
  N -->|否| P["BufferPool.allocate()<br/>可能阻塞"]
  P --> Q["新建 ProducerBatch + MemoryRecordsBuilder"]
  Q --> R["写入记录"]
  O --> S{"批次已满或新建批次？"}
  R --> S
  S -->|是| T["sender.wakeup()"]
  S -->|否| U["返回 FutureRecordMetadata"]
  T --> U
```

### 3.7 元数据缺失时的时序图

```mermaid
sequenceDiagram
  autonumber
  participant App as 应用线程
  participant KP as KafkaProducer
  participant PM as ProducerMetadata
  participant S as Sender
  participant NC as NetworkClient
  participant B as Broker

  App->>KP: send(record)
  KP->>PM: add(topic)
  alt 元数据已缓存
    PM-->>KP: Cluster（立即返回）
  else 元数据缺失/不完整
    KP->>PM: requestUpdateForTopic(topic)
    KP->>S: wakeup()
    KP->>PM: awaitUpdate(version, max.block.ms)
    Note over KP,PM: 应用线程阻塞等待
    S->>NC: poll()
    NC->>B: MetadataRequest
    B-->>NC: MetadataResponse（分区、Leader、Epoch）
    NC->>PM: update()
    PM-->>KP: updateVersion 增加，唤醒等待线程
  end
  KP->>KP: 序列化 / 分区 / 大小校验
  KP->>KP: accumulator.append()
  KP-->>App: FutureRecordMetadata
```

---

## 4. 攒批、压缩与内存管理

`RecordAccumulator` 是生产者侧的“发件箱”。

### 4.1 关键参数

| 参数 | 默认值 | 作用 |
|---|---|---|
| `batch.size` | 16384 | 单批次大小上限；buffer 初始按该值分配 |
| `linger.ms` | 0 | 批次未满时最多等待多久再发送 |
| `buffer.memory` | 32 MiB | 所有未发送批次可用的总内存 |
| `compression.type` | `none` | 批次级压缩算法 |
| `max.request.size` | 1 MiB | 单个 ProduceRequest 的最大大小 |
| `max.block.ms` | 60s | `send()` 等待元数据/缓冲区的上限 |

默认值见 [ProducerConfig.java:356](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L356) 至 [ProducerConfig.java:376](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L376)。

### 4.2 批次何时算“就绪”

Sender 调用 `accumulator.ready(metadata, now)` 判断哪些分区可以发送，判断逻辑在 [RecordAccumulator.java:623](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L623)：

- 批次已满（`batch.isFull()`）；
- 或等待时间 `waitedTimeMs >= linger.ms`；
- 并且对应 Broker 可发送（连接就绪、in-flight 未超限、分区未被 mute）。

如果某个 topic 的 Leader 未知，Sender 会触发元数据刷新。

### 4.3 内存与阻塞

[BufferPool.java:111](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/BufferPool.java#L111)

- `BufferPool` 是固定大小的内存池，按 `batch.size` 分配 buffer。
- 内存不足时，`send()` 会在 `free.allocate(size, maxTimeToBlock)` 上阻塞，直到有批次被释放或 `max.block.ms` 超时。
- 超时抛 `TimeoutException`，表示生产速率超过了发送/释放速率。

### 4.4 一个请求里有什么

`Sender` 按 **目标 Broker** 聚合批次：

- 同一个 `ProduceRequest` 可以包含多个 topic、多个分区；
- 每个分区最多一个批次（`drainBatchesForOneNode`，[RecordAccumulator.java:864](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L864)）；
- 请求总大小受 `max.request.size` 限制；单个批次超过限制时仍会单独发送，并可能触发 Broker 的“批次过大”错误。

---

## 5. Sender 线程与网络发送

### 5.1 主循环

[Sender.java:243](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L243) 的 `run()` 不断调用 [runOnce()](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L314)：

```java
void runOnce() {
    // 1. 幂等/事务状态推进；必要时先发 InitProducerId/AddPartitionsToTxn/EndTxn
    // 2. 从 accumulator 取就绪批次
    long pollTimeout = sendProducerData(currentTimeMs);
    // 3. 执行网络 I/O，处理响应和超时
    client.poll(pollTimeout, currentTimeMs);
}
```

### 5.2 `sendProducerData`

[Sender.java:366](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L366)

```java
RecordAccumulator.ReadyCheckResult result = accumulator.ready(metadata, now);
...
Map<Integer, List<ProducerBatch>> batches =
        accumulator.drain(metadata, result.readyNodes, maxRequestSize, now);
...
sendProduceRequests(batches, now);
```

关键动作：

1. **ready**：找出可发送的 Broker 和分区；若 Leader 未知，请求元数据更新。
2. **client.ready**：检查连接是否建立、in-flight 是否超限；未连接则发起连接。
3. **drain**：从每个分区队列取出就绪批次，按节点聚合。
4. **过期检查**：超过 `delivery.timeout.ms` 的批次直接失败。
5. **发送**：为每个 Broker 构造并发送 `ProduceRequest`。

### 5.3 构造并发送 `ProduceRequest`

[Sender.java:869](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L869)

```java
ProduceRequest.Builder requestBuilder = ProduceRequest.forMagic(minUsedMagic,
        new ProduceRequestData()
                .setAcks(acks)
                .setTimeoutMs(timeout)
                .setTransactionalId(transactionalId)
                .setTopicData(tpd));

ClientRequest clientRequest = client.newClientRequest(
        nodeId, requestBuilder, now, acks != 0, requestTimeoutMs, callback);
client.send(clientRequest, now);
```

注意：

- `acks != 0` 决定是否期待响应。
- `timeout` 是 `request.timeout.ms`。
- `callback` 是 `handleProduceResponse`。
- 同一个 Broker 上的多个分区批次会放进同一个请求。

### 5.4 NetworkClient 与 Selector

[NetworkClient.java:481](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L481) 并不立刻写 socket，而是把请求放入 in-flight 队列并交给 Selector：

[NetworkClient.java:541](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L541)

```java
Send send = request.toSend(header);
InFlightRequest inFlightRequest = new InFlightRequest(...);
this.inFlightRequests.add(inFlightRequest);
selector.send(new NetworkSend(clientRequest.destination(), send));
```

`NetworkClient.doSend` 在真正发送之前会根据 `ApiVersions` 选择 broker 支持的请求版本；首次连接时客户端会发送 `ApiVersionsRequest` 完成版本协商，然后才会把 `ProduceRequest` 交给 Selector。

`NetworkClient.poll()`（[NetworkClient.java:570](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L570)）负责：

- 建立连接；
- 非阻塞写请求；
- 读取响应；
- 处理断连、请求超时；
- 通过 correlation id 匹配响应和回调。

### 5.5 Sender 循环流程图

```mermaid
flowchart TD
  A["Sender.run()"] --> B["runOnce()"]
  B --> C{"幂等/事务状态需要推进？"}
  C -->|是| D["maybeResolveSequences /<br/>bumpIdempotentEpoch / 事务请求"]
  D --> E{"事务请求已发送？"}
  E -->|是| F["client.poll() 等待响应"]
  E -->|否| G["sendProducerData()"]
  C -->|否| G
  G --> H["accumulator.ready()"]
  H --> I["client.ready()：检查连接和 in-flight"]
  I --> J["accumulator.drain()：按节点取批次"]
  J --> K["过期批次直接失败"]
  K --> L["sendProduceRequests()"]
  L --> M["client.poll()：写 socket / 读响应"]
  M --> N["handleCompletedReceives()"]
  N --> O["handleProduceResponse()"]
  O --> P{"成功？"}
  P -->|是| Q["completeBatch() / 触发回调"]
  P -->|可重试| R["reenqueue + metadata 刷新"]
  P -->|不可重试| S["failBatch()"]
  Q --> B
  R --> B
  S --> B
```

### 5.6 正常发送时序图

```mermaid
sequenceDiagram
  autonumber
  participant App as 应用线程
  participant KP as KafkaProducer
  participant RA as RecordAccumulator
  participant S as Sender
  participant NC as NetworkClient
  participant B as Broker
  participant L as Leader Log
  participant F as Follower

  App->>KP: send(record)
  KP->>KP: 拦截 / 序列化 / 分区 / 校验
  KP->>RA: append(...)
  RA-->>KP: FutureRecordMetadata
  KP-->>App: Future
  Note over App: send() 已返回，应用可继续

  S->>RA: ready() / drain()
  RA-->>S: 按 Broker 分组的 ProducerBatch
  S->>NC: send(ProduceRequest, acks=all)
  NC->>B: TCP ProduceRequest
  B->>B: KafkaApis → ReplicaManager → Partition
  B->>L: appendAsLeader（分配 offset）
  L-->>B: LogAppendInfo
  F->>B: 副本 Fetch
  B->>B: updateFollowerFetchState（记录 Follower LEO）
  B->>B: maybeIncrementLeaderHW（推进 HW）
  B-->>NC: ProduceResponse
  NC-->>S: handleProduceResponse()
  S->>RA: completeBatch / deallocate
  S-->>App: 回调执行 / Future 完成
```

> `acks=all` 时，Broker 要等 ISR 中所有副本都复制到 required offset 才返回；`acks=1` 时 Leader 本地追加后立即返回；`acks=0` 时请求发送完成即视为完成，不等待响应。

---

## 6. Broker 端处理

### 6.1 请求进入 Broker

```text
TCP
  → SocketServer（Acceptor / Processor）
  → RequestChannel.Request 队列
  → KafkaRequestHandlerPool 工作线程
  → KafkaApis.handle()
  → handleProduceRequest()
```

入口类见 [SocketServer.scala:76](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/network/SocketServer.scala#L76)、[KafkaRequestHandler.scala:105](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaRequestHandler.scala#L105)、[KafkaApis.scala:166](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L166)。

`KafkaApis` 按 API key 分发，Produce 走 [KafkaApis.scala:589](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L589)。

### 6.2 `handleProduceRequest`

核心步骤：

1. **事务鉴权**：如果请求包含事务记录，校验 `transactional.id` 的写权限。
2. **Topic ACL**：按 `WRITE` 权限过滤 topic；未授权返回 `TOPIC_AUTHORIZATION_FAILED`。
3. **Topic/Partition 存在性**：通过 `metadataCache.contains(tp)` 检查。
4. **批次校验**：`ProduceRequest.validateRecords(version, memoryRecords)` 检查批次格式、magic 版本、压缩类型、批次数等；CRC 和记录完整性会在日志追加校验阶段进一步检查。
5. **调用 `ReplicaManager.appendRecords`**。
6. **构造响应**：合并未授权、不存在、非法请求和实际追加结果；计算配额限流时间；发送响应。

```scala
ProduceRequest.validateRecords(request.header.apiVersion, memoryRecords)
...
replicaManager.appendRecords(
  timeout = produceRequest.timeout.toLong,
  requiredAcks = produceRequest.acks,
  internalTopicsAllowed = internalTopicsAllowed,
  origin = AppendOrigin.CLIENT,
  entriesPerPartition = authorizedRequestInfo,
  requestLocal = requestLocal,
  responseCallback = sendResponseCallback,
  transactionalId = produceRequest.transactionalId()
)
```

### 6.3 `ReplicaManager.appendRecords`

[ReplicaManager.scala:765](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ReplicaManager.scala#L765)

```text
appendRecords
  → 校验 acks（-1 / 0 / 1）
  → 事务分区验证（事务请求）
  → appendEntries
       → appendToLocalLog
            → Partition.appendRecordsToLeader
                 → UnifiedLog.appendAsLeader
```

### 6.4 `Partition.appendRecordsToLeader`

[Partition.scala:1349](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L1349)

```scala
val (info, leaderHWIncremented) = inReadLock(leaderIsrUpdateLock) {
  leaderLogIfLocal match {
    case Some(leaderLog) =>
      val minIsr = effectiveMinIsr(leaderLog)
      val inSyncSize = partitionState.isr.size

      if (inSyncSize < minIsr && requiredAcks == -1)
        throw new NotEnoughReplicasException(...)

      val info = leaderLog.appendAsLeader(records, leaderEpoch = this.leaderEpoch, ...)
      (info, maybeIncrementLeaderHW(leaderLog))
    case None =>
      throw new NotLeaderOrFollowerException(...)
  }
}
```

关键点：

- **只有 Leader 能追加**；非 Leader 返回 `NOT_LEADER_OR_FOLLOWER`。
- `acks=-1` 时检查 `min.insync.replicas`；ISR 不足直接拒绝写入。
- `UnifiedLog.appendAsLeader` 负责：校验批次、分配 offset、执行生产者状态/幂等检查、写入 active segment、更新 LEO。
- 追加成功后尝试推进 HW。

### 6.5 落盘与复制

`UnifiedLog.append`（[UnifiedLog.scala:762](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L762)）内部：

- `analyzeAndValidateRecords`：校验批次与 offset；
- `LogValidator`：分配 offset、按 Topic 的 `compression.type` 决定是否重压缩；
- `analyzeAndValidateProducerState`：幂等/事务状态检查；
- `localLog.append`：写入 active segment，进入 page cache；
- 更新 `logEndOffset`、producer state、事务索引。

Follower 通过 Fetch 从 Leader 拉取日志。Leader 在 [Partition.scala:896](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L896) 的 `updateFollowerFetchState` 中记录 Follower 的 LEO，并通过 [maybeIncrementLeaderHW](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L1150) 推进 HW：

```text
HW = min(ISR 中所有副本的 LEO)
```

HW 推进后，会尝试完成等待中的 `DelayedProduce`。

### 6.6 `acks=all` 的等待机制：DelayedProduce

[ReplicaManager.scala:1050](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ReplicaManager.scala#L1050)

- 只有 `acks == -1` 且至少一个分区追加成功时，才需要等待 ISR 复制。
- 创建 `DelayedProduce` 并放入 purgatory；响应回调暂时挂起。
- Follower 每次 Fetch 并推进 HW 后，会通过 `tryCompleteDelayedRequests` 触发检查。
- `DelayedProduce.tryComplete` 对每个分区调用 `checkEnoughReplicasReachOffset(requiredOffset)`：
  - `HW >= requiredOffset` 且 ISR 不少于 `min.insync.replicas` → 满足；
  - 否则继续等待，直到超时（`request.timeout.ms`，最终受 `delivery.timeout.ms` 约束）。
- 所有分区满足后，执行响应回调，发送 `ProduceResponse`。

`DelayedProduce` 实现在 [DelayedProduce.scala:58](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/DelayedProduce.scala#L58)，完成判断在 [DelayedProduce.scala:91](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/DelayedProduce.scala#L91)。

### 6.7 Broker 处理流程图

```mermaid
flowchart TD
  A["SocketServer 接收请求"] --> B["RequestChannel 入队"]
  B --> C["KafkaRequestHandler 取请求"]
  C --> D["KafkaApis.handle()"]
  D --> E["handleProduceRequest()"]
  E --> F{"事务请求鉴权 / Topic WRITE ACL"}
  F -->|失败| F1["TOPIC_AUTHORIZATION_FAILED 等"]
  F -->|通过| G{"Topic/Partition 存在？"}
  G -->|否| G1["UNKNOWN_TOPIC_OR_PARTITION"]
  G -->|是| H["ProduceRequest.validateRecords()"]
  H --> I["ReplicaManager.appendRecords()"]
  I --> J["Partition.appendRecordsToLeader()"]
  J --> K{"本机是 Leader？"}
  K -->|否| K1["NOT_LEADER_OR_FOLLOWER"]
  K -->|是| L{"acks=-1 且 ISR < min.insync.replicas？"}
  L -->|是| L1["NOT_ENOUGH_REPLICAS"]
  L -->|否| M["UnifiedLog.append：分配 offset、写日志"]
  M --> N{"acks"}
  N -->|0| O["不返回响应；有错误则关连接"]
  N -->|1| P["立即返回 ProduceResponse"]
  N -->|"-1 / all"| Q{"HW >= requiredOffset？"}
  Q -->|否| R["DelayedProduce 等待 purgatory"]
  R --> S["Follower Fetch → 推进 HW"]
  S --> Q
  Q -->|是| P
  P --> T["SocketServer 写回响应"]
```

### 6.8 Broker 内部时序图（`acks=all`）

```mermaid
sequenceDiagram
  autonumber
  participant SS as SocketServer
  participant RH as KafkaRequestHandler
  participant KA as KafkaApis
  participant RM as ReplicaManager
  participant P as Partition
  participant LOG as UnifiedLog
  participant F as Follower
  participant DP as DelayedProduce
  participant C as Producer Client

  C->>SS: ProduceRequest
  SS->>RH: RequestChannel.Request
  RH->>KA: handleProduceRequest()
  KA->>KA: ACL / Topic 校验 / validateRecords()
  KA->>RM: appendRecords()
  RM->>P: appendRecordsToLeader()
  P->>P: 检查 Leader / min.insync.replicas
  P->>LOG: appendAsLeader()
  LOG-->>P: LogAppendInfo（first/last offset）
  P-->>RM: 追加结果
  RM->>DP: acks=all 时注册 DelayedProduce
  F->>P: Fetch 拉取副本数据
  P->>P: updateFollowerFetchState（Follower LEO）
  P->>LOG: maybeIncrementLeaderHW（推进 HW）
  P->>DP: checkAndComplete()
  DP->>KA: responseCallback(responseStatus)
  KA->>SS: ProduceResponse
  SS-->>C: TCP 响应
```

---

## 7. 响应、重试与完成

### 7.1 客户端收到响应

`NetworkClient.poll` 解析响应后，通过 correlation id 找到原请求，触发 `handleProduceResponse`（[Sender.java:583](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L583)）。

分支：

| 情况 | 处理 |
|---|---|
| 请求超时 | 所有批次按 `REQUEST_TIMED_OUT` 处理 |
| 连接断开 | 所有批次按 `NETWORK_EXCEPTION` 处理 |
| 版本不匹配 | `UNSUPPORTED_VERSION` |
| 正常响应 | 按分区解析错误码、baseOffset、logAppendTime、logStartOffset、recordErrors、currentLeader |
| `acks=0` | 没有响应体，全部按成功完成 |

正常响应还会更新 Leader 信息（`metadata.updatePartitionLeadership`），用于后续路由。

### 7.2 `completeBatch`：成功、重试还是失败

[ Sender.java:663](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L663)

```java
if (error == Errors.MESSAGE_TOO_LARGE && batch.recordCount > 1 && ...) {
    // 拆分批次并重新入队
    accumulator.splitAndReenqueue(batch);
} else if (error != Errors.NONE) {
    if (canRetry(batch, response, now)) {
        reenqueueBatch(batch, now);           // 加入 accumulator，等待重试
    } else if (error == Errors.DUPLICATE_SEQUENCE_NUMBER) {
        completeBatch(batch, response);       // 幂等场景下视为成功
    } else {
        failBatch(batch, response, ...);      // 完成异常，触发回调
    }
} else {
    completeBatch(batch, response);           // 成功
}
```

`canRetry` 的条件（[Sender.java:849](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L849)）：

```java
!batch.hasReachedDeliveryTimeout(accumulator.getDeliveryTimeoutMs(), now)
&& batch.attempts() < retries
&& !batch.isDone()
&& (transactionManager == null
      ? response.error.exception() instanceof RetriableException
      : transactionManager.canRetry(response, batch))
```

可重试错误包括：`NOT_LEADER_OR_FOLLOWER`、`UNKNOWN_TOPIC_OR_PARTITION`、`NETWORK_EXCEPTION`、`REQUEST_TIMED_OUT`、`NOT_ENOUGH_REPLICAS` 等。遇到 `InvalidMetadataException` 时，还会触发元数据刷新。

### 7.3 批次完成与回调

成功时调用：

[ProducerBatch.java:218](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerBatch.java#L218)

```java
public boolean complete(long baseOffset, long logAppendTime) {
    return done(baseOffset, logAppendTime, null, null);
}
```

`done()` 会：

- 设置 `ProduceRequestResult` 的 baseOffset / logAppendTime；
- 完成该批次中每条记录的 `FutureRecordMetadata`；
- 触发用户 `Callback.onCompletion()`。

随后 Sender 会将该批次从 in-flight 列表移除，并把 buffer 归还 `BufferPool`（`maybeRemoveAndDeallocateBatch`）。

> **线程提醒**：这些回调在 Sender I/O 线程执行。回调里不要做长时间阻塞操作，否则会阻塞所有发送。

### 7.4 重试时序图

```mermaid
sequenceDiagram
  autonumber
  participant S as Sender
  participant NC as NetworkClient
  participant B as Broker（旧 Leader）
  participant M as ProducerMetadata

  S->>NC: ProduceRequest
  NC->>B: TCP 发送
  B-->>NC: NOT_LEADER_OR_FOLLOWER / 超时 / 断连
  NC-->>S: ClientResponse
  S->>S: handleProduceResponse()
  S->>S: completeBatch() → canRetry?
  alt 可重试且未超过 delivery.timeout.ms
    S->>M: requestUpdate()（元数据可能过期）
    S->>S: reenqueueBatch(batch, now)
    Note over S: attempts++，等待 retry.backoff.ms
    S->>S: 下一轮 ready/drain 重新发送
  else 不可重试或重试耗尽
    S->>S: failBatch()
    S-->>S: 完成 Future 异常 + 回调
  end
```

---

## 8. 幂等生产者与事务生产者

### 8.1 幂等生产者（3.7 默认开启）

相关配置：

```properties
enable.idempotence=true       # 默认 true
acks=all                      # 幂等要求
retries=Integer.MAX_VALUE     # 幂等要求 > 0
max.in.flight.requests.per.connection<=5
```

流程：

1. Sender 发现还没有 Producer ID，先发送 `InitProducerId`（`transactionalId=null`）。
2. Broker 返回 `producerId` 和 `producerEpoch`。
3. 每个批次在 drain 时分配 `baseSequence`；记录带 `producerId + epoch + sequence`。
4. Broker 的 `ProducerStateManager` 按生产者 ID 和序列号去重，重复批次返回成功或 `DUPLICATE_SEQUENCE_NUMBER`。
5. 客户端收到 `OUT_OF_ORDER_SEQUENCE` 等错误时，可能重置 PID 或重新初始化。

客户端侧逻辑见 [TransactionManager.java:553](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java#L553)，Broker 侧 `InitProducerId` 处理见 [KafkaApis.scala:2249](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L2249)。

> 幂等只能保证**单个 Producer 实例/会话（同一 producerId + epoch 生命周期）内**不重复；应用层重发（例如自己 catch 异常后重新 send）仍可能产生重复。

### 8.2 事务生产者

使用 `transactional.id` 后，发送流程在普通 Produce 之外增加事务协调：

```text
initTransactions()
  → FindCoordinator（找 TransactionCoordinator）
  → InitProducerId（带 transactional.id）

beginTransaction()

send(record)
  → 首次写入某分区前：AddPartitionsToTxn
  → ProduceRequest

commitTransaction() / abortTransaction()
  → EndTxn(COMMIT / ABORT)
  → TransactionCoordinator 写事务标记（WriteTxnMarkers）
```

Broker 端 `KafkaApis` 会根据 `transactionalId` 做额外鉴权；`ReplicaManager.appendRecords` 在开启事务分区验证时，会先通过 `AddPartitionsToTxnManager` 确认分区已加入事务。

消费端使用 `isolation.level=read_committed` 时，只会读到已提交事务的消息；`read_uncommitted` 会读到未提交/已中止事务的数据。

### 8.3 事务发送时序图

```mermaid
sequenceDiagram
  autonumber
  participant App as 应用
  participant S as Sender
  participant TC as TransactionCoordinator
  participant P as Partition Leader

  App->>S: initTransactions()
  S->>TC: FindCoordinator
  TC-->>S: coordinator 节点
  S->>TC: InitProducerId(transactional.id)
  TC-->>S: producerId / producerEpoch

  App->>S: beginTransaction()
  App->>S: send(record)
  S->>TC: AddPartitionsToTxn（首次写该分区）
  TC-->>S: OK
  S->>P: ProduceRequest
  P-->>S: ProduceResponse

  App->>S: commitTransaction()
  S->>TC: EndTxn(COMMIT)
  TC->>P: WriteTxnMarkers
  TC-->>S: EndTxnResponse
```

---

## 9. 端到端一页总结

1. 应用调用 `send()`。
2. 拦截器处理记录。
3. 检查 Producer 是否关闭。
4. 等待/获取 Topic 元数据；必要时应用线程阻塞。
5. 序列化 key/value。
6. 选择分区：显式 → 自定义 → key 哈希 → 粘性分区。
7. 估算大小，校验 `max.request.size` 和 `buffer.memory`。
8. 追加到 `RecordAccumulator` 的分区队列；必要时分配新 buffer、新建 `ProducerBatch`。
9. 返回 `FutureRecordMetadata`，`send()` 结束。
10. Sender 线程 `ready` / `drain`，按 Broker 聚合批次。
11. 构造 `ProduceRequest`，通过 `NetworkClient` / `Selector` 发送。
12. Broker `KafkaApis` 鉴权、校验，交给 `ReplicaManager`。
13. Leader 的 `UnifiedLog` 分配 offset、写 page cache。
14. Follower Fetch 复制；`acks=all` 时等待 HW 推进。
15. Broker 返回 `ProduceResponse`。
16. 客户端 `completeBatch`：成功完成 Future/回调，或重试，或失败。
17. 幂等模式下 Broker 按 PID + epoch + sequence 去重；事务模式额外走 `AddPartitionsToTxn` / `EndTxn`。

---

## 10. 关键配置与排查

### 10.1 配置速查

| 配置 | 默认值 | 影响 |
|---|---|---|
| `acks` | `all` | 0：不等待；1：Leader 本地；all/-1：等待 ISR |
| `retries` | `Integer.MAX_VALUE` | 可重试错误的最大尝试次数 |
| `delivery.timeout.ms` | 120000 | 从 `send()` 返回到成功/失败的总时限 |
| `request.timeout.ms` | 30000 | 单个请求等待响应的上限 |
| `max.block.ms` | 60000 | `send()` 等待元数据/缓冲区的上限 |
| `batch.size` | 16384 | 单批次大小上限 |
| `linger.ms` | 0 | 为凑批增加的等待 |
| `buffer.memory` | 32 MiB | 攒批总内存 |
| `max.request.size` | 1 MiB | 单请求最大字节数 |
| `compression.type` | `none` | 批次压缩算法 |
| `enable.idempotence` | `true` | 幂等发送，要求 acks=all 等 |
| `max.in.flight.requests.per.connection` | 5 | 单连接未确认请求数；=1 时严格保序 |
| `transactional.id` | 无 | 开启事务生产者 |

### 10.2 常见异常

| 异常/错误 | 常见原因 | 排查方向 |
|---|---|---|
| `TimeoutException: Topic ... not present in metadata` | Topic 不存在、Broker 不可达、ACL 限制 | 检查 `max.block.ms`、bootstrap、Topic 创建、网络/认证 |
| `TimeoutException: Failed to allocate memory` | `buffer.memory` 耗尽 | 提升发送能力/减少生产速率/增大 buffer，查看 Sender 是否卡住 |
| `RecordTooLargeException` | 单条记录超过 `max.request.size` 或 `buffer.memory` | 调整限制或减小消息 |
| `NOT_LEADER_OR_FOLLOWER` | Leader 切换、元数据过期 | 通常自动重试并刷新元数据；持续出现检查 Controller/Broker |
| `NOT_ENOUGH_REPLICAS` | ISR 小于 `min.insync.replicas` | 检查副本存活、ISR、`min.insync.replicas` |
| `NETWORK_EXCEPTION` / 断连 | 网络、Broker 重启、请求超时 | 检查网络、`request.timeout.ms`、Broker 日志 |
| `OUT_OF_ORDER_SEQUENCE_NUMBER` | 幂等序列异常 | 通常触发 PID 重置；检查是否应用层重复发送 |
| `DUPLICATE_SEQUENCE_NUMBER` | 幂等重试命中已写入批次 | 客户端视为成功，无需额外处理 |
| 回调执行慢 | 用户在 `Callback` 中阻塞 | 回调运行在 Sender 线程，避免重操作 |

---

## 11. 源码地图

| 主题 | 文件 | 关键位置 |
|---|---|---|
| Producer 入口 | [KafkaProducer.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java) | [send:961](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L961)，[doSend:986](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L986) |
| 元数据等待 | [KafkaProducer.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java) | [waitOnMetadata:1118](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L1118) |
| 分区选择 | [KafkaProducer.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java) | [partition:1419](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/KafkaProducer.java#L1419) |
| 攒批 | [RecordAccumulator.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java) | [append:284](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L284)，[drain:975](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L975) |
| 批次 | [ProducerBatch.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerBatch.java) | [tryAppend:144](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerBatch.java#L144)，[complete:218](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerBatch.java#L218) |
| Sender 主循环 | [Sender.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java) | [run:243](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L243)，[runOnce:314](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L314) |
| 发送数据 | [Sender.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java) | [sendProducerData:366](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L366) |
| 构造请求 | [Sender.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java) | [sendProduceRequest:869](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L869) |
| 响应处理 | [Sender.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java) | [handleProduceResponse:583](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L583)，[completeBatch:663](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L663) |
| 网络层 | [NetworkClient.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java) | [send:481](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L481)，[poll:570](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L570) |
| 元数据等待 | [ProducerMetadata.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerMetadata.java) | [awaitUpdate:117](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerMetadata.java#L117) |
| 幂等/事务 | [TransactionManager.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java) | [bumpIdempotentEpoch:553](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java#L553) |
| Broker 分发 | [KafkaApis.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala) | [handle:166](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L166) |
| Produce 处理 | [KafkaApis.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala) | [handleProduceRequest:589](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L589) |
| 副本追加 | [ReplicaManager.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ReplicaManager.scala) | [appendRecords:765](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ReplicaManager.scala#L765) |
| 分区追加 | [Partition.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala) | [appendRecordsToLeader:1349](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L1349) |
| 日志追加 | [UnifiedLog.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala) | [appendAsLeader:715](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L715)，[append:762](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L762) |
| 延迟应答 | [DelayedProduce.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/DelayedProduce.scala) | [tryComplete:91](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/DelayedProduce.scala#L91) |
| 配置默认值 | [ProducerConfig.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java) | [356](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L356) 起 |

---

## 12. 一句话总结

`send()` 完成的是“**选分区 + 写内存缓冲区**”，Sender 线程完成的是“**组包 + 网络 I/O + 重试 + 回调**”，Broker 完成的是“**鉴权校验 + Leader 追加 + ISR 复制 + 按 acks 应答**”。这三段异步协作，构成了 Kafka 生产者高吞吐、可重试、可幂等的完整发送链路。
