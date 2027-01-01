---
title: "Kafka 3.7.0 Leader 选举全流程与多集群场景"
date: 2026-12-03T23:22:39+08:00
lastmod: 2026-12-03T23:22:39+08:00
draft: false
categories: ["Kafka"]
tags: ["Kafka", "Leader 选举", "源码"]
series: ["Kafka 3.7.0 源码剖析"]
order: 4
ShowToc: false
---
> 源码基线：Apache Kafka 3.7.0。文中路径相对于仓库根目录，行号以当前源码为准。
>
> 本文覆盖两种元数据模式：**ZooKeeper 模式**与 **KRaft 模式**，并重点澄清“多集群环境下到底有没有跨集群 Leader 选举”。
>
> 流程图与时序图使用 Mermaid 语法，需在支持 Mermaid 的 Markdown 渲染器中查看。

---

## 目录

1. [先厘清：Kafka 里有三种 “Leader”](#1-先厘清kafka-里有三种-leader)
2. [控制器选举：控制面先要可用](#2-控制器选举控制面先要可用)
3. [分区 Leader 选举全流程](#3-分区-leader-选举全流程)
4. [哪些情况会触发 Leader 选举](#4-哪些情况会触发-leader-选举)
5. [多集群环境：没有跨集群 Leader](#5-多集群环境没有跨集群-leader)
6. [具体例子](#6-具体例子)
7. [关键配置与运维命令](#7-关键配置与运维命令)
8. [源码地图](#8-源码地图)
9. [一句话总结](#9-一句话总结)

---

## 1. 先厘清：Kafka 里有三种 “Leader”

讨论 Leader 选举前，必须先区分：

| 类型 | 作用 | 选举范围 |
|---|---|---|
| **分区 Leader（Partition Leader）** | 负责某个 Topic 分区的读写，Follower 从它复制 | 单个 Kafka 集群内 |
| **Controller Leader** | 管理集群元数据、Broker 注册、分区 Leader 选举 | 单个 Kafka 集群内 |
| **内部 Topic 的分区 Leader** | `__consumer_offsets`、`__transaction_state` 等内部 Topic 的 Leader | 仍是单集群内，只是承载 Coordinator |

![图6-1 分区、副本的逻辑和物理表示](/images/kafka/partition-replica-logical-physical.png)

> 图6-1：分区是逻辑单元，副本是物理分布；同一个分区的多个副本分布在不同的代理节点上。
>
> [SVG 矢量版](/images/kafka/partition-replica-logical-physical.svg)

### 1.1 默认分区/副本是怎么分布到 Broker 上的？

先区分两个“默认”：

- **Topic 默认参数**：`num.partitions=1`、`default.replication.factor=1`、`auto.create.topics.enable=true`。这是“没显式指定时”的默认值，生产环境通常显式指定分区数和 RF。
- **副本分配算法**：给定 Broker 列表、分区数、RF 后，Kafka 决定每个分区的 AR 顺序。

默认值见 [KafkaConfig.scala:121](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L121)、[KafkaConfig.scala:134](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L134)、[KafkaConfig.scala:138](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L138)。

#### ZooKeeper 模式：轮询 + 移位

入口：[AdminUtils.java:118](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/server-common/src/main/java/org/apache/kafka/admin/AdminUtils.java#L118)

如果没有配置机架信息，走 rack-unaware 算法：

[AdminUtils.java:140](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/server-common/src/main/java/org/apache/kafka/admin/AdminUtils.java#L140)

```java
int startIndex = fixedStartIndex >= 0 ? fixedStartIndex : RAND.nextInt(brokerList.size());
int currentPartitionId = Math.max(0, startPartitionId);
int nextReplicaShift = fixedStartIndex >= 0 ? fixedStartIndex : RAND.nextInt(brokerList.size());
for (int i = 0; i < nPartitions; i++) {
    if (currentPartitionId > 0 && (currentPartitionId % brokerList.size() == 0))
        nextReplicaShift += 1;
    int firstReplicaIndex = (currentPartitionId + startIndex) % brokerList.size();
    List<Integer> replicaBuffer = new ArrayList<>();
    replicaBuffer.add(brokerList.get(firstReplicaIndex));
    for (int j = 0; j < replicationFactor - 1; j++)
        replicaBuffer.add(brokerList.get(replicaIndex(firstReplicaIndex, nextReplicaShift, j, brokerList.size())));
    ret.put(currentPartitionId, replicaBuffer);
    currentPartitionId += 1;
}
```

Followers 的索引公式：

[AdminUtils.java:252](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/server-common/src/main/java/org/apache/kafka/admin/AdminUtils.java#L252)

```java
static int replicaIndex(int firstReplicaIndex, int secondReplicaShift, int replicaIndex, int nBrokers) {
    long shift = 1 + (secondReplicaShift + replicaIndex) % (nBrokers - 1);
    return (int) ((firstReplicaIndex + shift) % nBrokers);
}
```

特点：

- Leader 按 Broker 列表轮询；
- Follower 通过移位错开；
- 每经过一轮 Broker 数，`nextReplicaShift` 递增，避免每个分区重复同一组副本；
- `startIndex` 和 `nextReplicaShift` 默认随机，所以具体起点不固定，但分布模式稳定。

如果所有 Broker 都配置了 `broker.rack`，走 rack-aware 算法：先把 Broker 按机架交替排列，再轮询，尽量让一个分区的副本落在不同机架。

#### KRaft 模式：StripedReplicaPlacer

KRaft 默认使用 `StripedReplicaPlacer`：

[QuorumController.java:209](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/QuorumController.java#L209)

```java
private ReplicaPlacer replicaPlacer = new StripedReplicaPlacer(new Random());
```

[StripedReplicaPlacer.java:427](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/metadata/placement/StripedReplicaPlacer.java#L427)

```java
public TopicAssignment place(
    PlacementSpec placement,
    ClusterDescriber cluster
) throws InvalidReplicationFactorException {
    RackList rackList = new RackList(random, cluster.usableBrokers());
    throwInvalidReplicationFactorIfNonPositive(placement.numReplicas());
    throwInvalidReplicationFactorIfZero(rackList.numUnfencedBrokers());
    throwInvalidReplicationFactorIfTooFewBrokers(placement.numReplicas(),
        rackList.numTotalBrokers());

    List<List<Integer>> placements = new ArrayList<>(placement.numPartitions());
    for (int partition = 0; partition < placement.numPartitions(); partition++) {
        placements.add(rackList.place(placement.numReplicas()));
    }
    return new TopicAssignment(
        placements.stream().map(replicas -> new PartitionAssignment(replicas, cluster)).collect(Collectors.toList())
    );
}
```

特点：

- 先按机架分组，再在机架/ Broker 之间做条带化；
- 每个分区依次从不同机架选副本，尽量让副本分散；
- 没有机架信息时，等价于在 Broker 列表上做轮询；
- 随机起点，所以具体 Leader 不固定，但整体均衡。

#### 5 台 Broker 的例子

假设：

```text
Broker：1、2、3、4、5（没有配置 rack）
Topic：6 个分区
RF = 3
ZK 模式，且 startIndex / nextReplicaShift 恰好为 0
```

默认分配结果：

| 分区 | AR（副本顺序） | Leader（AR[0]） |
|---|---|---|
| P0 | [1, 2, 3] | 1 |
| P1 | [2, 3, 4] | 2 |
| P2 | [3, 4, 5] | 3 |
| P3 | [4, 5, 1] | 4 |
| P4 | [5, 1, 2] | 5 |
| P5 | [1, 3, 4] | 1 |

可以看到：

- **Leader 轮询分布**：1、2、3、4、5、1；
- 每个分区有 3 个不同副本；
- 到第 6 个分区（P5）时 `nextReplicaShift` 递增，所以 P5 不是简单地重复 `[1,2,3]`，而是 `[1,3,4]`；
- 最终副本数量大致均衡：Broker 1/3/4 各 4 个，Broker 2/5 各 3 个。

> 实际起点是随机的，所以可能是 2、3、4、5、1、2 这样的轮转，但“Leader 轮询 + Follower 错位”的规律不变。

#### 几个容易混淆的点

- **AR[0] 是 Preferred Replica**：创建 Topic 时通常就是初始 Leader；后续故障切换后，Preferred Leader 可能不是当前 Leader，需要 Preferred 选举迁回。
- **默认分配不考虑磁盘容量/负载**：它只做数量上的均匀分布；容量不均需要自定义分配或重分配。
- **RF=1 是“默认值”，但不是生产建议**：显式创建时通常设置 RF=3，并配置 `min.insync.replicas=2`。
- **rack-aware 需要所有 Broker 都有 `broker.rack`**：ZK 模式下部分 Broker 缺失 rack 会报错；KRaft 也会按 rack 分组，但缺少 rack 的 Broker 会被归入空 rack。
- **重分配可以覆盖默认算法**：`kafka-reassign-partitions.sh` 或 Admin API 可以指定任意 AR，默认算法只在创建/扩容时使用。

最关键的一句话：

> **Apache Kafka 没有“跨集群 Leader 选举”。**
>
> 每个集群有独立的 Controller/Controller Quorum、独立的元数据和独立的分区 Leader。多集群之间通常通过 MirrorMaker 2 做异步复制，复制关系不参与 Leader 选举，也不会自动把备集群“提升”为主集群。

---

## 2. 控制器选举：控制面先要可用

如果 Controller 本身不可用，就没有组件负责选分区 Leader。

### 2.1 ZooKeeper 模式

- 所有 Broker 竞争创建 `/controller` 临时节点。
- 创建成功的 Broker 成为 Active Controller。
- Controller 会递增 **Controller Epoch**，防止旧 Controller 继续发号施令。
- Controller 崩溃后，临时节点消失，其他 Broker 重新竞选。
- 依赖 ZooKeeper Ensemble 的多数派；ZK 没有多数派时，无法选出 Controller。

入口见 [KafkaController.scala:1547](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/KafkaController.scala#L1547) 的 `elect()`。

下面是简化版代码（省略了异常处理），并加上逐行中文注释：

```scala
private def elect(): Unit = {
  // 1. 从 ZooKeeper 的 /controller 节点读取当前 Controller 的 brokerId
  //    节点不存在时返回 -1，表示当前没有 Controller
  activeControllerId = zkClient.getControllerId.getOrElse(-1)

  // 2. 如果已经存在 Controller，说明别人已经当选，直接退出
  if (activeControllerId != -1) return

  // 3. 尝试注册自己为 Controller：
  //    创建 /controller 临时节点，并原子递增 /controller_epoch
  //    返回新的 Controller Epoch 和 /controller_epoch 的 ZK 版本号
  val (epoch, epochZkVersion) =
    zkClient.registerControllerAndIncrementControllerEpoch(config.brokerId)

  // 4. 把新的 Controller Epoch 记录到本地 ControllerContext
  controllerContext.epoch = epoch

  // 5. 记录 Controller Epoch 对应 znode 的版本号，后续用于条件写入
  controllerContext.epochZkVersion = epochZkVersion

  // 6. 在本地标记：当前 Broker 已经是 Active Controller
  activeControllerId = config.brokerId

  // 7. 执行“Controller 上任”逻辑：
  //    注册 watcher、加载元数据、启动状态机、通知 Broker 等
  onControllerFailover()
}
```

#### 逐行解释

##### 第 1 行：读取当前 Controller

```scala
activeControllerId = zkClient.getControllerId.getOrElse(-1)
```

ZooKeeper 中有一个特殊节点：

```text
/controller
```

它的内容通常是当前 Active Controller 的 Broker ID。

- 节点存在：返回对应 Broker ID；
- 节点不存在：返回 `None`，`getOrElse(-1)` 转成 `-1`。

所以：

```text
activeControllerId = 1   → 当前 Controller 是 Broker 1
activeControllerId = -1  → 当前没有 Controller
```

这只是本地快速判断，真正的权威状态在 ZooKeeper 的 `/controller` 节点里。

##### 第 2 行：已经有人当选就退出

```scala
if (activeControllerId != -1) return
```

如果 `/controller` 已存在，说明其他 Broker 已经是 Controller。

当前 Broker 不需要再抢，直接返回，避免重复执行 `onControllerFailover()` 和无谓的 ZK 写操作。

但这一步只是“快速检查”，真正防止并发抢主的是下一行的 ZK 原子操作。

##### 第 3 行：向 ZooKeeper 注册自己为 Controller

```scala
val (epoch, epochZkVersion) =
  zkClient.registerControllerAndIncrementControllerEpoch(config.brokerId)
```

这是整个选举最关键的一步。它内部大致做两件事：

1. 创建 `/controller` **临时节点**，内容为当前 Broker ID；
2. 递增 `/controller_epoch` 节点，生成新的 Controller Epoch。

ZooKeeper 的临时节点有一个特性：

> 创建成功的前提是节点不存在；多个 Broker 同时创建，只有一个能成功。

所以：

```text
Broker 1 ─┐
Broker 2 ─┼─ 同时创建 /controller
Broker 3 ─┘

只有一个 Broker 创建成功，成为 Controller；
其他 Broker 创建失败，收到 NodeExists / ControllerMovedException。
```

返回值：

- `epoch`：新的 Controller 纪元，例如从 5 变成 6；
- `epochZkVersion`：`/controller_epoch` 这个 ZK 节点的版本号，用于后续条件更新。

##### 第 4 行：更新本地 Controller Epoch

```scala
controllerContext.epoch = epoch
```

`controllerContext` 是 Controller 的内存上下文，保存当前集群的：

- Broker 列表；
- Topic/Partition 状态；
- Leader/ISR 信息；
- Controller Epoch；
- Controller Epoch 的 ZK 版本。

把新的 `epoch` 写进去后，当前 Controller 后续所有元数据写入都会带上这个 epoch。

其他 Broker 可以通过 epoch 判断：

```text
这个请求是不是来自当前最新 Controller？
```

如果 epoch 太旧，说明 Controller 已经换人，请求会被拒绝。

##### 第 5 行：记录 znode 版本

```scala
controllerContext.epochZkVersion = epochZkVersion
```

`epoch` 是逻辑上的“第几任 Controller”；`epochZkVersion` 是 ZooKeeper 节点的版本号。

两者用途不同：

| 名称 | 含义 | 用途 |
|---|---|---|
| `epoch` | Controller 纪元，每次换 Controller 递增 | 请求 fencing，拒绝旧 Controller |
| `epochZkVersion` | `/controller_epoch` 节点的 ZK 版本 | 条件写入 / CAS，防止并发覆盖 |
| `controllerId` | 当前 Controller 的 Broker ID | 标识谁是 Active Controller |

后续更新 LeaderAndIsr 等 ZK 数据时，会带上 `epochZkVersion` 做条件更新；如果版本不匹配，说明 Controller 已经变化，写入失败，避免旧 Controller 覆盖新状态。

##### 第 6 行：本地标记自己是 Controller

```scala
activeControllerId = config.brokerId
```

当前 Broker 已经成功抢到 `/controller`，所以本地记录：

> 我就是 Active Controller。

`activeControllerId` 是一个本地缓存，后续逻辑用它判断：

- 当前 Broker 是不是 Controller；
- 某些请求是否需要转发给 Controller；
- 收到 Controller 相关事件时是否需要处理。

真正的权威状态仍然在 ZooKeeper 的 `/controller` 节点里。

##### 第 7 行：执行 Controller 上任逻辑

```scala
onControllerFailover()
```

抢到 Controller 只是“拿到职位”，还什么都没干。

`onControllerFailover()`（[KafkaController.scala:285](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/KafkaController.scala#L285)）才是真正的“上任流程”，它会：

1. **注册 ZK watcher**
   - 监听 Broker 上下线；
   - 监听 Topic 创建/删除；
   - 监听分区重分配；
   - 监听 Preferred Leader 选举请求；
   - 监听 ISR 变化等。

2. **初始化 ControllerContext**
   - 从 ZK 读取当前所有 Broker、Topic、Partition、Leader/ISR 状态；
   - 构建内存中的集群元数据视图。

3. **清理旧的临时通知**
   - 删除过期的 log dir 事件通知；
   - 删除过期的 ISR 变更通知。

4. **发送 UpdateMetadataRequest**
   - 把当前集群元数据推给所有 Broker；
   - 让 Broker 更新本地 MetadataCache。

5. **启动状态机**
   - `replicaStateMachine.startup()`
   - `partitionStateMachine.startup()`
   - 把副本和分区状态恢复到正确状态。

6. **处理待办事项**
   - 处理未完成的分区重分配；
   - 处理待删除 Topic；
   - 执行待处理的 Preferred Leader 选举；
   - 如果开启 `auto.leader.rebalance.enable`，启动自动 Leader 均衡调度。

7. **对外宣告 Controller 就绪**
   - 之后 Controller 开始正常处理 Broker 事件和元数据变更。

#### 为什么需要 Controller Epoch？

假设：

```text
旧 Controller = Broker 1，epoch = 5
新 Controller = Broker 2，epoch = 6
```

Broker 1 网络抖动后“以为自己还是 Controller”，继续发 `LeaderAndIsr` 请求。

Broker 2 已经当选，epoch 是 6。

Broker 收到请求后发现：

```text
请求里的 controller epoch = 5
当前已知的 controller epoch = 6
```

于是拒绝旧请求，避免“双主”导致元数据错乱。

这就是 Controller Epoch 的作用：

> **用单调递增的 epoch 给 Controller 做 fencing，防止旧 Controller 继续写元数据。**

#### 这段代码的边界

- 这是 **ZooKeeper 模式**的 Controller 选举；KRaft 模式使用 Raft Quorum 选主，不走这段代码。
- 简化版省略了 `try/catch`：
  - 抢主失败会捕获 `ControllerMovedException`；
  - 其他异常会触发 `triggerControllerMove()`，让选举重新进行；
  - 如果 `onControllerFailover()` 失败，实际代码会 resign 或触发 Controller 迁移。
- Controller 崩溃后，`/controller` 临时节点因会话超时被删除，其他 Broker 的 watcher 会感知并重新执行 `elect()`。
- 依赖 ZooKeeper Ensemble 的多数派；ZK 没有多数派时，无法选出 Controller。

### 2.2 KRaft 模式

- Controller 组成 Raft Quorum。
- Raft 选举出 Controller Leader；Controller Leader 把元数据写入 `__cluster_metadata` 日志。
- 3 个 Controller 可容忍 1 个故障；5 个可容忍 2 个。
- 如果 Controller Quorum 失去多数派：
  - 不能产生新的 Controller Leader；
  - 不能写入新的元数据；
  - 因此无法产生新的分区 Leader、无法处理 Broker 上下线和 ISR 变更；
  - 已有 Leader 能否继续服务取决于 Broker 缓存元数据和租约，但不能保证故障切换。

入口：

- [KafkaRaftServer.scala:50](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaRaftServer.scala#L50)
- [ControllerServer.scala:84](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ControllerServer.scala#L84)
- QuorumController 创建：[ControllerServer.scala:241](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ControllerServer.scala#L241)

#### 2.2.1 KRaft Controller 选举的核心角色

KRaft 里没有 `/controller` 临时节点，Controller 选举由 **Raft Quorum** 完成。

参与角色：

| 角色 | 作用 |
|---|---|
| Controller voter | 有投票权，参与 Raft 选举和日志复制 |
| Controller observer | 只复制日志、不投票（KRaft 里通常 Broker 不参与 Controller 选举） |
| Active Controller | Raft Leader；其 `QuorumController` 处理元数据写入 |
| Standby Controller | Raft Follower；复制 `__cluster_metadata`，但不处理写请求 |

配置示例：

```properties
process.roles=controller
node.id=1
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093
```

`controller.quorum.voters` 定义 Quorum 成员；3 个 Controller 的多数派是 2，5 个的多数派是 3。

#### 2.2.2 Raft 状态机

KRaft 的 `QuorumState` 有以下状态：

```text
Unattached  → 暂时不知道 Leader / 尚未投票
Follower    → 跟随某个 Leader，持续 Fetch 元数据日志
Candidate   → 选举超时，正在拉票
Leader      → 赢得多数派，成为 Active Controller
Voted       → 在当前 epoch 已经投票给某个 Candidate
Resigned    → 主动辞去 Leader（受控关闭等）
```

状态转换的核心：

```text
Follower --fetch timeout--> Candidate
Candidate --majority votes--> Leader
Candidate --election timeout / rejected--> backoff --> Candidate
Leader --higher epoch / checkQuorum timeout--> Follower / Resigned
```

#### 2.2.3 选举完整流程

##### 第 1 步：启动，初始为 Follower / Unattached

每个 Controller 启动 `KafkaRaftClient`，从本地 `QuorumStateStore` 恢复：

- 上次见过的 epoch；
- 上次投票给谁；
- 本地日志的 last epoch / last offset。

如果之前没有有效 Leader，就处于 `Unattached`，等待选举超时；如果已知 Leader，则进入 `Follower` 并开始 Fetch。

##### 第 2 步：Follower 发现 Leader 失联

Follower 定期向 Leader 发 Fetch 元数据日志。

如果超过 `controller.quorum.fetch.timeout.ms`（默认 2000ms）没有成功 Fetch：

[KafkaRaftClient.java:2073](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/raft/src/main/java/org/apache/kafka/raft/KafkaRaftClient.java#L2073)

```java
private long pollFollowerAsVoter(FollowerState state, long currentTimeMs) {
    GracefulShutdown shutdown = this.shutdown.get();
    if (shutdown != null) {
        return 0;
    } else if (state.hasFetchTimeoutExpired(currentTimeMs)) {
        logger.info("Become candidate due to fetch timeout");
        transitionToCandidate(currentTimeMs);
        return 0L;
    } else {
        long backoffMs = maybeSendFetchOrFetchSnapshot(state, currentTimeMs);
        return Math.min(backoffMs, state.remainingFetchTimeMs(currentTimeMs));
    }
}
```

##### 第 3 步：变成 Candidate，epoch + 1，投自己一票

[QuorumState.java:407](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/raft/src/main/java/org/apache/kafka/raft/QuorumState.java#L407)

```scala
public void transitionToCandidate() {
    if (isObserver()) {
        throw new IllegalStateException("Cannot transition to Candidate since the local broker.id=" + localId +
            " is not one of the voters " + voters);
    } else if (isLeader()) {
        throw new IllegalStateException("Cannot transition to Candidate since the local broker.id=" + localId +
            " since this node is already a Leader with state " + state);
    }

    int retries = isCandidate() ? candidateStateOrThrow().retries() + 1 : 1;
    int newEpoch = epoch() + 1;
    int electionTimeoutMs = randomElectionTimeoutMs();

    durableTransitionTo(new CandidateState(
        time,
        localIdOrThrow(),
        newEpoch,
        voters,
        state.highWatermark(),
        retries,
        electionTimeoutMs,
        logContext
    ));
}
```

关键点：

- 每次选举 `epoch + 1`；
- Candidate 默认给自己投一票；
- `randomElectionTimeoutMs()` 生成随机选举超时，避免多个 Candidate 同时选举导致选票分裂；
- 随机范围默认是 `[electionTimeoutMs, 2 * electionTimeoutMs)`。

##### 第 4 步：向其他 voter 发送 VoteRequest

`VoteRequest` 包含：

- `candidateId`
- `candidateEpoch`
- `lastOffsetEpoch`
- `lastOffset`

最后两项用于判断 Candidate 的日志是否足够新。

##### 第 5 步：Voter 决定是否投票

[KafkaRaftClient.java:548](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/raft/src/main/java/org/apache/kafka/raft/KafkaRaftClient.java#L548)

```java
private VoteResponseData handleVoteRequest(
    RaftRequest.Inbound requestMetadata
) {
    VoteRequestData request = (VoteRequestData) requestMetadata.data;

    if (!hasValidClusterId(request.clusterId())) {
        return new VoteResponseData().setErrorCode(Errors.INCONSISTENT_CLUSTER_ID.code());
    }

    if (!hasValidTopicPartition(request, log.topicPartition())) {
        return new VoteResponseData().setErrorCode(Errors.INVALID_REQUEST.code());
    }

    VoteRequestData.PartitionData partitionRequest =
        request.topics().get(0).partitions().get(0);

    int candidateId = partitionRequest.candidateId();
    int candidateEpoch = partitionRequest.candidateEpoch();

    int lastEpoch = partitionRequest.lastOffsetEpoch();
    long lastEpochEndOffset = partitionRequest.lastOffset();
    if (lastEpochEndOffset < 0 || lastEpoch < 0 || lastEpoch >= candidateEpoch) {
        return buildVoteResponse(Errors.INVALID_REQUEST, false);
    }

    Optional<Errors> errorOpt = validateVoterOnlyRequest(candidateId, candidateEpoch);
    if (errorOpt.isPresent()) {
        return buildVoteResponse(errorOpt.get(), false);
    }

    if (candidateEpoch > quorum.epoch()) {
        transitionToUnattached(candidateEpoch);
    }

    OffsetAndEpoch lastEpochEndOffsetAndEpoch = new OffsetAndEpoch(lastEpochEndOffset, lastEpoch);
    boolean voteGranted = quorum.canGrantVote(
        candidateId,
        lastEpochEndOffsetAndEpoch.compareTo(endOffset()) >= 0
    );

    if (voteGranted && quorum.isUnattached()) {
        transitionToVoted(candidateId, candidateEpoch);
    }

    return buildVoteResponse(Errors.NONE, voteGranted);
}
```

投票条件：

1. Candidate 的 epoch 不能小于当前 epoch；
2. 当前节点在当前 epoch 没有投给其他 Candidate；
3. Candidate 的日志必须“至少一样新”：
   - 先比较 last epoch；
   - epoch 相同再比较 last offset；
4. 如果 Candidate 的 epoch 更高，当前节点先进入 `Unattached`，再决定是否投票。

##### 第 6 步：Candidate 统计票数

[CandidateState.java:81](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/raft/src/main/java/org/apache/kafka/raft/CandidateState.java#L81)

```java
public int majoritySize() {
    return voteStates.size() / 2 + 1;
}

public boolean isVoteGranted() {
    return numGranted() >= majoritySize();
}

public boolean isVoteRejected() {
    return numGranted() + numUnrecorded() < majoritySize();
}
```

- 3 个 voter：多数派 2；
- 5 个 voter：多数派 3；
- 收到多数派 `VoteResponse` 后，Candidate 变成 Leader。

[KafkaRaftClient.java:620](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/raft/src/main/java/org/apache/kafka/raft/KafkaRaftClient.java#L620)

```java
} else if (quorum.isCandidate()) {
    CandidateState state = quorum.candidateStateOrThrow();
    if (partitionResponse.voteGranted()) {
        state.recordGrantedVote(remoteNodeId);
        maybeTransitionToLeader(state, currentTimeMs);
    } else {
        state.recordRejectedVote(remoteNodeId);

        // If our vote is rejected, we go immediately to the random backoff. This
        // ensures that we are not stuck waiting for the election timeout when the
        // vote has become gridlocked.
        if (state.isVoteRejected() && !state.isBackingOff()) {
            logger.info("Insufficient remaining votes to become leader (rejected by {}). " +
                "We will backoff before retrying election again", state.rejectingVoters());

            state.startBackingOff(
                currentTimeMs,
                binaryExponentialElectionBackoffMs(state.retries())
            );
        }
    }
}
```

##### 第 7 步：Candidate 变成 Leader

[KafkaRaftClient.java:426](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/raft/src/main/java/org/apache/kafka/raft/KafkaRaftClient.java#L426)

```java
private void onBecomeLeader(long currentTimeMs) {
    long endOffset = log.endOffset().offset;

    BatchAccumulator<T> accumulator = new BatchAccumulator<>(
        quorum.epoch(),
        endOffset,
        raftConfig.appendLingerMs(),
        MAX_BATCH_SIZE_BYTES,
        memoryPool,
        time,
        CompressionType.NONE,
        serde
    );

    LeaderState<T> state = quorum.transitionToLeader(endOffset, accumulator);

    log.initializeLeaderEpoch(quorum.epoch());

    // 新 Leader 必须先写入一条自己 epoch 的记录，才能推进 HW
    state.appendLeaderChangeMessage(currentTimeMs);

    resetConnections();
    kafkaRaftMetrics.maybeUpdateElectionLatency(currentTimeMs);
}
```

成为 Leader 后：

- 向其他 voter 发送 `BeginQuorumEpoch`，宣告自己在新 epoch 的领导地位；
- 开始接收 Fetch，复制 `__cluster_metadata`；
- 写入 `LeaderChangeMessage` 控制记录；
- 只有多数派复制到新 epoch 的起点后，才推进 HW（High Watermark）；
- 此时 `QuorumController` 才真正成为 Active Controller，开始处理元数据写入。

##### 第 8 步：Leader 维护权威

Leader 会通过 checkQuorum 机制确认自己仍得到多数派支持：

- 如果超过 `1.5 * fetch.timeout.ms` 没有收到多数派 Fetch，Leader 会主动 resign；
- 其他节点可能已经选出更高 epoch 的 Leader；
- Leader 收到更高 epoch 的消息后会退位，避免“双主”。

#### 2.2.4 关键超时配置

[RaftConfig.java:64](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/raft/src/main/java/org/apache/kafka/raft/RaftConfig.java#L64)

```java
public static final String QUORUM_ELECTION_TIMEOUT_MS_CONFIG =
    QUORUM_PREFIX + "election.timeout.ms";
public static final int DEFAULT_QUORUM_ELECTION_TIMEOUT_MS = 1_000;

public static final String QUORUM_FETCH_TIMEOUT_MS_CONFIG =
    QUORUM_PREFIX + "fetch.timeout.ms";
public static final int DEFAULT_QUORUM_FETCH_TIMEOUT_MS = 2_000;

public static final String QUORUM_ELECTION_BACKOFF_MAX_MS_CONFIG =
    QUORUM_PREFIX + "election.backoff.max.ms";
public static final int DEFAULT_QUORUM_ELECTION_BACKOFF_MAX_MS = 1_000;
```

| 配置 | 默认值 | 作用 |
|---|---|---|
| `controller.quorum.election.timeout.ms` | 1000 | Candidate 随机选举超时基准 |
| `controller.quorum.fetch.timeout.ms` | 2000 | Follower 多久没 Fetch 成功就认为 Leader 失联 |
| `controller.quorum.election.backoff.max.ms` | 1000 | 选举失败后的最大退避时间 |

实际随机选举超时：

```java
private int randomElectionTimeoutMs() {
    if (electionTimeoutMs == 0)
        return 0;
    return electionTimeoutMs + random.nextInt(electionTimeoutMs);
}
```

即默认在 **1000ms 到 2000ms 之间**随机，降低多个节点同时竞选的概率。

#### 2.2.5 3 个 Controller 的例子

```text
Controller Quorum：c1、c2、c3
当前 Leader：c1
epoch = 5
```

c1 崩溃：

1. c2、c3 的 Fetch 超时（默认 2s）；
2. c2、c3 都可能进入 Candidate，epoch 变为 6；
3. 两者随机选举超时不同，假设 c2 先超时；
4. c2 给自己投票，并向 c3 发 VoteRequest；
5. c3 检查：
   - c2 的 epoch=6 >= 自己当前 epoch；
   - c2 的日志至少和自己一样新；
   - 本 epoch 没投给别人；
6. c3 投给 c2；
7. c2 获得 2/3 票，成为 Leader；
8. c2 发送 BeginQuorumEpoch，c3 成为 Follower；
9. c2 的 QuorumController 成为 Active Controller，开始写元数据。

如果 c1 只是网络隔离，后来恢复：

- c1 仍以为自己是 epoch=5 的 Leader；
- c2 已经是 epoch=6；
- c1 收到更高 epoch 的请求后必须退位；
- 旧 Leader 的未提交数据会被截断，避免脑裂。

#### 2.2.6 5 个 Controller 的容错

```text
Quorum：c1、c2、c3、c4、c5
多数派：3
```

- 容忍 2 个 Controller 故障；
- 只剩 2 个 Controller 时，无法选出 Leader；
- 没有 Leader 时：
  - 不能写元数据；
  - 不能选新的分区 Leader；
  - 不能处理 Broker 上下线和 ISR 变更；
  - 已有 Broker 可能继续用本地 MetadataCache 服务数据，但控制面不可用。

#### 2.2.7 Raft 选举与 ZK 选举的对比

| 维度 | ZK 模式 | KRaft 模式 |
|---|---|---|
| 选主机制 | 抢 `/controller` 临时节点 | Raft Quorum 多数派投票 |
| 任期 | Controller Epoch | Raft Epoch |
| 防止双主 | ZK 临时节点 + epoch | 多数派投票 + epoch + 日志新旧检查 |
| Leader 日志要求 | 无 Raft 日志 | 必须拥有所有已提交元数据 |
| 故障恢复 | 新 Controller 读 ZK 全量状态 | 新 Leader 从元数据日志/快照恢复 |
| 失去多数派 | ZK 不可用则无法选主 | Quorum 不可用则无法选主 |

关键区别：

> ZK 模式是“抢节点 + 读全量状态”；KRaft 是“Raft 多数派投票 + 复制日志 + 状态机恢复”。

### 2.3 控制器选举时序图

```mermaid
sequenceDiagram
  autonumber
  participant ZK as ZooKeeper
  participant B as Broker
  participant C1 as Controller A
  participant C2 as Controller B
  participant C3 as Controller C
  participant M as Metadata Log

  alt ZooKeeper 模式
    B->>ZK: create /controller (ephemeral)
    ZK-->>B: success, controller epoch + 1
    B->>B: onControllerFailover()
    B->>B: 注册 watcher / 初始化 ControllerContext
  else KRaft 模式
    C1->>C2: RequestVote
    C1->>C3: RequestVote
    C2-->>C1: Vote
    C3-->>C1: Vote
    C1->>M: 追加 Controller 元数据
    C1->>C1: QuorumController 开始处理事件
  end
```

### 2.4 两种模式对比

| 维度 | ZooKeeper 模式 | KRaft 模式 |
|---|---|---|
| Controller 角色 | 普通 Broker 兼任 | 独立的 Controller 进程/角色 |
| 选主方式 | 抢 `/controller` 临时节点 | Raft Quorum 选 Leader |
| 元数据存储 | ZooKeeper | `__cluster_metadata` 日志 |
| 多数派 | ZK Ensemble | Controller Quorum |
| 分区 Leader 状态同步 | `LeaderAndIsrRequest` / `UpdateMetadataRequest` | 元数据日志 + Broker 拉取 |
| 失去多数派 | 无法选 Controller | 无法选 Controller Leader |

---

## 3. 分区 Leader 选举全流程

分区 Leader 选举不是每个分区跑一轮 Raft，而是：

```text
Controller 检测故障
  → 从候选副本中选一个
  → 递增 Leader Epoch
  → 写入元数据
  → 通知 Broker / 客户端
```

### 3.1 第一步：检测 Leader 不可用

#### ZooKeeper 模式

- 每个 Broker 在 ZK 创建临时节点 `/brokers/ids/<id>`。
- Controller 监听 Broker 节点变化；Broker 崩溃或会话超时后，临时节点消失。
- Controller 收到 Broker 变更事件，把该 Broker 标记为离线，并触发相关分区选举。

#### KRaft 模式

- Broker 定期向 Controller 发送 `BrokerHeartbeat`。
- Controller 的 `BrokerHeartbeatManager` 维护 Broker 会话；超时、broker epoch 不匹配、被 fence 时，会触发 Broker 下线。
- `ReplicationControlManager` 处理 `handleBrokerFenced`、`handleBrokerUnregistered`，为受影响分区生成新的 Leader/ISR 记录。

核心代码：

- ZK 分区选举算法：[Election.scala:26](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/Election.scala#L26)、[PartitionStateMachine.scala:531](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L531)。
- KRaft Broker 故障处理：[ReplicationControlManager.java:1289](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java#L1289)、[1520](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java#L1520)。
- KRaft 分区选举逻辑：[PartitionChangeBuilder.java:223](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L223)。

### 3.2 第二步：确认候选副本集合

Kafka 的分区副本集合通常记为：

- **AR（Assigned Replicas）**：分区的全部副本，顺序很重要。
- **ISR（In-Sync Replicas）**：与 Leader 保持同步的副本。
- **ELR（Eligible Leader Replicas）**：KRaft 下可选的后备候选集合（3.7 默认关闭）。

### 3.3 第三步：Controller 选择新 Leader

#### ZooKeeper 模式的算法

[PartitionStateMachine.scala:531](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L531)：

```scala
object PartitionLeaderElectionAlgorithms {
  def offlinePartitionLeaderElection(assignment: Seq[Int], isr: Seq[Int],
                                     liveReplicas: Set[Int],
                                     uncleanLeaderElectionEnabled: Boolean,
                                     controllerContext: ControllerContext): Option[Int] = {
    assignment.find(id => liveReplicas.contains(id) && isr.contains(id)).orElse {
      if (uncleanLeaderElectionEnabled) {
        val leaderOpt = assignment.find(liveReplicas.contains)
        if (leaderOpt.isDefined)
          controllerContext.stats.uncleanLeaderElectionRate.mark()
        leaderOpt
      } else {
        None
      }
    }
  }
}
```

含义：

| 选举类型 | 候选规则 |
|---|---|
| **普通故障选举** | 按 **AR 顺序**，选第一个“存活且在 ISR 中”的副本 |
| **Preferred 选举** | 选 `AR[0]`，前提是它存活且在 ISR 中 |
| **副本重分配期间** | 按目标副本顺序，选第一个存活且在 ISR 中的副本 |
| **Controlled Shutdown** | 排除正在关闭的 Broker，从剩余 ISR 中按 AR 顺序选 |
| **Unclean 选举** | ISR 全部不可用时，如果允许，按 AR 顺序选第一个存活副本 |

注意：这里的“第一个”是**副本分配顺序**，不是随机选择。`AR[0]` 就是 Preferred Replica。

#### KRaft 模式的算法

[PartitionChangeBuilder.java:263](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L263)：

```java
private ElectionResult electAnyLeader() {
    if (isValidNewLeader(partition.leader)) {
        return new ElectionResult(partition.leader, false);
    }

    Optional<Integer> onlineLeader = targetReplicas.stream()
            .filter(this::isValidNewLeader)
            .findFirst();
    if (onlineLeader.isPresent()) {
        return new ElectionResult(onlineLeader.get(), false);
    }

    if (canElectLastKnownLeader()) {
        return new ElectionResult(partition.lastKnownElr[0], true);
    }

    if (election == Election.UNCLEAN) {
        Optional<Integer> uncleanLeader = targetReplicas.stream()
                .filter(replica -> isAcceptableLeader.test(replica))
                .findFirst();
        if (uncleanLeader.isPresent()) {
            return new ElectionResult(uncleanLeader.get(), true);
        }
    }

    return new ElectionResult(NO_LEADER, false);
}
```

`isValidNewLeader` 的核心条件：

- 副本在 ISR 中；
- 如果 ISR 为空，可在 ELR 中；
- 副本必须是“可接受 Leader”（存活、未被 fence、未被排除）。

KRaft 的三种 Election 类型：

| 类型 | 含义 |
|---|---|
| `PREFERRED` | 尽量选 Preferred Replica |
| `ONLINE` | 从 ISR/ELR 中选一个，保持分区在线 |
| `UNCLEAN` | ISR 不够时，允许从 ISR 外选，可能丢数据 |

### 3.4 第四步：递增 Epoch，写入元数据

选中新 Leader 后，必须解决“旧 Leader 还活着怎么办”。

Kafka 使用 **Leader Epoch**：

- 每次 Leader 变更递增 Partition Leader Epoch；
- ZK 模式还有 Controller Epoch；
- KRaft 模式还有 Broker Epoch / Metadata 版本。

新 Leader 的信息会写入：

- **ZK 模式**：`/brokers/topics/<topic>/partitions/<partition>/state` 等 ZK 节点；
- **KRaft 模式**：`__cluster_metadata` 日志中的 `PartitionChangeRecord`。

写入后：

- 新 Leader 开始服务；
- Follower 从新 Leader 拉取；
- 旧 Leader 如果恢复，会因 epoch 较低被 fence；
- 旧 Leader 需要截断与新 Leader 分歧的日志，再重新加入 ISR。

### 3.5 第五步：通知 Broker 和客户端

ZK 模式：

```text
Controller
  → 向相关 Broker 发送 LeaderAndIsrRequest
  → 向所有 Broker 发送 UpdateMetadataRequest
  → 客户端收到 MetadataResponse 更新
```

KRaft 模式：

```text
Controller
  → 把 PartitionChangeRecord 追加到 __cluster_metadata
  → Broker 拉取/接收元数据更新
  → 客户端刷新 Metadata
```

客户端行为：

- Producer 收到 `NOT_LEADER_OR_FOLLOWER` / `FENCED_LEADER_EPOCH` → 刷新元数据、重试；
- Consumer 收到同类错误 → 刷新元数据、校验 position、重新 Fetch；
- 分区暂时无 Leader → `LEADER_NOT_AVAILABLE`，客户端等待重试。

### 3.6 分区 Leader 选举流程图

```mermaid
flowchart TD
  A["触发事件：Broker 故障 / 关闭 / 重分配 / Preferred 选举等"] --> B{"Controller 可用？"}
  B -->|否| B1["先完成 Controller 选举<br/>ZK：/controller 临时节点<br/>KRaft：Raft Quorum 多数派"]
  B1 --> B2{"Controller 获得多数派？"}
  B2 -->|否| B3["控制面不可用<br/>无法产生新的分区 Leader"]
  B2 -->|是| C
  B -->|是| C["Controller 读取分区状态<br/>AR / ISR / ELR / Leader Epoch"]
  C --> D{"有存活的 ISR 副本？"}
  D -->|是| E["按 AR 顺序选第一个<br/>存活且在 ISR 的副本"]
  D -->|否| F{"允许 Unclean 选举？"}
  F -->|是| G["从存活 AR 中选一个<br/>可能丢失已提交消息"]
  F -->|否| H["No Leader<br/>分区离线"]
  E --> I["递增 Leader Epoch<br/>写入元数据"]
  G --> I
  I --> J["通知 Broker / 客户端"]
  J --> K["新 Leader 服务<br/>旧 Leader 被 fence 并截断日志"]
```

### 3.7 分区 Leader 选举时序图

```mermaid
sequenceDiagram
  autonumber
  participant B1 as Broker 1（旧 Leader）
  participant B2 as Broker 2（新 Leader）
  participant C as Controller
  participant M as 元数据存储
  participant P as Producer / Consumer

  B1->>C: 心跳/会话
  Note over C: 心跳超时或 Broker 被 fence
  C->>C: 标记 Broker 1 离线，ISR 收缩
  C->>C: 从 ISR 选 Broker 2，Leader Epoch + 1

  alt ZooKeeper 模式
    C->>M: 写 LeaderAndIsr / state
    C->>B2: LeaderAndIsrRequest
    C->>B2: UpdateMetadataRequest（广播给 Broker）
  else KRaft 模式
    C->>M: 追加 PartitionChangeRecord
    B2->>C: 拉取元数据更新
  end

  B2->>B2: 成为新 Leader，开始服务
  P->>B1: 带有旧元数据的 Produce/Fetch
  B1-->>P: NOT_LEADER_OR_FOLLOWER / FENCED_LEADER_EPOCH
  P->>B2: MetadataRequest
  B2-->>P: MetadataResponse（新 Leader）
  P->>B2: 重试 Produce/Fetch
  B1->>B2: 恢复后按新 Leader 截断日志
  B1->>B2: 追上后重新加入 ISR
```

---

## 4. 哪些情况会触发 Leader 选举

### 4.1 分区 Leader 选举的触发条件

| 触发场景 | 是否换分区 Leader | 说明 |
|---|---|---|
| Broker 崩溃、进程被杀 | 是 | 会话/心跳超时后 Controller 触发 |
| 机器宕机、网络隔离 | 是 | 只要 Controller 能判定 Broker 离线 |
| Broker 被 fence / epoch 不匹配 | 是 | KRaft 中 Broker 心跳/epoch 校验失败 |
| Leader 的日志目录故障 | 是 | 该副本不可用，需要换 Leader |
| Controlled Shutdown | 是 | Broker 正常重启前主动迁移 Leader |
| 分区副本重分配 | 可能 | 新副本追上后，Leader 可能切换到目标副本 |
| Preferred Leader 选举 | 是 | 手动或自动把 Leader 迁回 `AR[0]` |
| Unclean Leader 选举 | 是 | ISR 全挂时，从 ISR 外选 Leader |
| Topic 创建 / 分区扩容 | 初始选 Leader | 不是“故障选举”，但会确定初始 Leader |
| Controller 故障恢复 | 可能 | 新 Controller 可能为无 Leader 的分区补选 |
| 内部 Topic 分区变更 | 是 | 会影响 GroupCoordinator / TransactionCoordinator |
| 机架/数据中心故障 | 可能 | 取决于存活副本是否在 ISR 中 |
| ISR 收缩 | 通常否 | 只是候选集合变小；当前 Leader 仍有效时不会换 |
| `min.insync.replicas` 变化 | 否 | 影响写入可用性，不直接触发选举 |
| `ElectLeaders` API | 是 | 管理员主动触发 Preferred/Unclean 选举 |
| `auto.leader.rebalance.enable` | 是 | 周期性检查 Leader 分布，触发 Preferred 选举 |

特别注意：

- **ISR 收缩本身不一定会换 Leader**。例如某个 Follower 落后被踢出 ISR，Leader 仍然正常。
- **`min.insync.replicas` 不触发选举**。它只决定 ISR 不足时是否拒绝写入。
- **Controller 故障不等于所有分区都换 Leader**。KRaft 新 Controller 会从元数据日志恢复；只有确实需要变更的分区才会重新选 Leader。

### 4.2 Controller 选举的触发条件

这是控制面选举，不是分区 Leader 选举：

| 场景 | ZK 模式 | KRaft 模式 |
|---|---|---|
| 当前 Controller 崩溃 | `/controller` 临时节点消失，其他 Broker 竞选 | Raft Quorum 重新选 Leader |
| Controller 与 ZK 会话超时 | 临时节点删除 | 不适用 |
| Controller Quorum 失去多数派 | ZK Ensemble 无多数派 | Raft 无法选主 |
| Controller 重启 | 重新参与竞选 | 加入 Quorum，可能是 Follower |

---

## 5. 多集群环境：没有跨集群 Leader

### 5.1 独立多集群

假设有两个 Kafka 集群：

```mermaid
flowchart LR
  subgraph A["Cluster A（主集群）"]
    CA["Controller Quorum A"] --> PA["orders-0 Leader A1"]
    PA --> RA["Follower A2 / A3"]
  end

  subgraph B["Cluster B（备集群）"]
    CB["Controller Quorum B"] --> PB["orders-0 Leader B1"]
    PB --> RB["Follower B2 / B3"]
  end

  PA -. "MirrorMaker 2 异步复制" .-> PB
  CA -. "不互相管理" .- CB
  P1["Producer / Consumer A"] --> PA
  P2["Producer / Consumer B"] --> PB
```

关键结论：

- Cluster A 和 Cluster B 各自有 Controller Quorum 和分区 Leader。
- `orders-0` 在 A 中有 Leader A1，在 B 中有 Leader B1，**两个 Leader 互不相关**。
- MM2 只是把 A 的数据异步复制到 B，不会把 B 的副本加入 A 的 ISR。
- A 集群内部 Broker 故障时，只有 A 的 Controller 在 A 的 ISR 中选新 Leader；B 完全不受影响。
- **整个 A 集群故障时，B 不会自动“当选”为 A 的 Leader**；需要运维把客户端切到 B。

### 5.2 单集群跨数据中心

如果“多集群”其实是一个 Kafka 集群跨多个 DC/机架部署，例如 6 个 Broker 分布在 DC-A 和 DC-B：

- 分区 Leader 仍然由本集群 Controller 从 ISR 中选；
- 副本如何分布由 `broker.rack` 和机架感知分配决定；
- Leader 选举算法本身**不会优先选择某个 DC 的副本**，它只按 AR 顺序从 ISR 中选；
- 因此，是否能在 DC 故障后选出新 Leader，取决于**ISR 中是否有存活 DC 的副本**；
- Controller Quorum 是否存活，取决于多数派是否在存活 DC。

典型设计：

| 部署 | 能否承受 DC-A 全挂 |
|---|---|
| 控制器 3 个，2 个在 DC-A，1 个在 DC-B | 否，DC-A 故障后只剩 1/3，没有多数派 |
| 控制器 3 个，1 个在 DC-A，2 个在 DC-B | 是，DC-B 仍有 2/3 多数派 |
| 控制器 5 个，2/2/1 分布在 3 个 DC | 可承受任意一个 DC 故障 |

注意：2 个 DC 的对称部署无法同时承受任意一个 DC 全挂；必须选择“让哪个 DC 保留多数派”。

### 5.3 MirrorMaker 2 多集群：复制不是选举

MM2 的典型角色：

- `MirrorSourceConnector`：从源集群读，写到目标集群；
- `MirrorCheckpointConnector`：同步消费组 offset 检查点；
- `MirrorHeartbeatConnector`：心跳与复制延迟监控。

它不提供：

- 跨集群 Leader 选举；
- 自动主备切换；
- 跨集群 Consumer Group 成员管理；
- 全局消息顺序。

故障切换通常需要：

1. 确认目标集群复制延迟；
2. 停止旧集群生产；
3. 把 Producer/Consumer 的 bootstrap servers 切到目标集群；
4. 处理消费组 offset 和重复/丢失窗口；
5. 反向复制或重建复制关系。

---

## 6. 具体例子

### 例子 1：正常 Broker 故障

Topic `orders`，Partition 0：

```text
AR   = [1, 2, 3]
ISR  = [1, 2, 3]
Leader = 1
RF = 3
min.insync.replicas = 2
acks = all
```

Broker 1 崩溃：

1. Controller 检测到 Broker 1 离线；
2. ISR 变为 `[2, 3]`；
3. 按 AR 顺序，2 是第一个存活且在 ISR 的副本；
4. Leader 从 1 切到 2，Leader Epoch +1；
5. Producer/Consumer 收到 `NOT_LEADER_OR_FOLLOWER` 后刷新元数据，重试到 Broker 2；
6. Broker 1 恢复后作为 Follower 追上 Broker 2，重新加入 ISR。

这是“干净选举”，已提交消息不会丢。

### 例子 2：RF=2 且 min.insync.replicas 过低

```text
AR = [1, 2]
ISR = [1, 2]
Leader = 1
min.insync.replicas = 1
acks = all
```

过程：

1. Broker 2 挂了，ISR 变 `[1]`；
2. 因为 min ISR = 1，写入仍然成功；
3. 这些新消息只存在于 Broker 1；
4. Broker 1 随后挂了；
5. Broker 2 恢复，但不在 ISR 中；
6. 如果允许 Unclean 选举，Broker 2 成为 Leader，**第 3 步已确认的消息可能丢失**；
7. 如果禁止 Unclean 选举，分区保持离线，直到 Broker 1 恢复。

所以：**acks=all 并不天然保证不丢数据，min.insync.replicas 必须配合设置。**

### 例子 3：ISR 全部死亡后的 Unclean 选举

```text
AR = [1, 2, 3]
ISR = [1, 2]
Broker 1、2 都挂了
Broker 3 存活，但不在 ISR
```

- `unclean.leader.election.enable=false`：分区没有 Leader，保持离线；
- `unclean.leader.election.enable=true`：Broker 3 被选为 Leader，可能丢失 Broker 1/2 上的已提交消息。

### 例子 4：Preferred Leader 选举

```text
AR = [1, 2, 3]
Broker 1 故障后，Leader 变成 2
Broker 1 恢复并追上 ISR
```

此时：

- `AR[0]` 是 Broker 1；
- 手动执行 `kafka-leader-election.sh --election-type preferred`，或等待 `auto.leader.rebalance.enable` 触发；
- Controller 检查 Broker 1 存活且在 ISR 中，把 Leader 迁回 1；
- 如果 Broker 1 不在 ISR，Preferred 选举失败，返回 `PREFERRED_LEADER_NOT_AVAILABLE`。

### 例子 5：分区副本重分配

```text
原 AR = [1, 2, 3]
目标 AR = [2, 3, 4]
```

Controller 会：

1. 把 Broker 4 加入副本集合，开始追赶；
2. 等待新副本进入 ISR；
3. 在目标副本中选新 Leader（通常按目标 AR 顺序）；
4. 移除 Broker 1；
5. 期间如果旧 Leader 1 故障，Controller 会在当前 ISR/目标副本中重新选 Leader。

### 例子 6：Controlled Shutdown

Broker 1 需要正常重启：

- Broker 1 发送 Controlled Shutdown；
- Controller 把 Broker 1 领导的 Partition 迁移到 Broker 2/3；
- 迁移完成后 Broker 1 才停止；
- 如果 Controlled Shutdown 超时，Broker 直接停止，则走“会话超时 → 普通故障选举”。

### 例子 7：跨 DC 单集群

```text
DC-A：Broker 1、2、3
DC-B：Broker 4、5、6

Partition AR = [1, 4, 2]   // 两个副本在 A，一个在 B
ISR          = [1, 4, 2]
Leader       = 1
```

DC-A 整体故障：

- 存活副本是 4；
- ISR 变为 `[4]`；
- Controller 可以把 Leader 切到 4（前提是 Controller 仍可用）。

但如果：

```text
Controller Quorum = [c1(A), c2(A), c3(B)]
```

DC-A 故障后只剩 c3，失去多数派，**无法完成新的 Leader 选举**。

如果：

```text
Controller Quorum = [c1(A), c2(B), c3(B)]
```

DC-A 故障后 c2/c3 仍有多数派，可以选出 DC-B 的新 Leader。

如果分区 ISR 只有 DC-A 的副本：

```text
ISR = [1, 2]
```

DC-A 故障后没有存活 ISR 副本：

- `unclean=false` → 分区离线；
- `unclean=true` → 可能从 DC-B 副本选 Leader，但可能丢数据。

### 例子 8：主备多集群

```text
Cluster A：主集群，orders-0 Leader A1，ISR A1/A2/A3
Cluster B：备集群，orders-0 Leader B1，ISR B1/B2/B3
MM2：A → B 异步复制
```

- A 的 Broker 1 故障：A 的 Controller 在 A 内选 A2，B 不受影响；
- A 整个集群故障：B 的 orders-0 仍然由 B 自己的 Leader B1 服务，但**不会自动接管 A 的客户端**；
- 需要把生产者/消费者切到 B；
- B 可能落后于 A，切换会带来数据丢失窗口；
- Consumer Group 是集群本地的，切换后需要重新加入组、处理 offset 映射。

### 例子 9：双活多集群

```text
Cluster A 和 Cluster B 同时接收写入
A 的 orders-0 Leader = A1
B 的 orders-0 Leader = B1
```

- 两个 Leader 各自独立；
- 同一 key 在 A、B 被并发更新时，没有全局顺序；
- MM2 双向复制可能产生冲突；
- 消费端看到的顺序取决于所在集群；
- Kafka 不提供跨集群的“唯一 Leader”或全局事务。

---

## 7. 关键配置与运维命令

### 7.1 配置

| 配置 | 默认值 | 作用 |
|---|---|---|
| `unclean.leader.election.enable` | `false` | 是否允许 ISR 外副本当 Leader |
| `min.insync.replicas` | `1` | acks=all 时最少同步副本数 |
| `replica.lag.time.max.ms` | `30000` | Follower 落后多久被移出 ISR |
| `auto.leader.rebalance.enable` | `true` | 自动 Preferred Leader 均衡 |
| `leader.imbalance.per.broker.percentage` | `10` | 触发均衡的 Leader 不平衡阈值 |
| `leader.imbalance.check.interval.seconds` | `300` | 检查间隔 |
| `eligible.leader.replicas.enable` | `false` | KRaft ELR 候选机制 |

对应源码：

- 配置名：[KafkaConfig.scala:508](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L508)
- 默认值：[KafkaConfig.scala:139](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L139)、[KafkaConfig.scala:152](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L152)
- 配置定义：[KafkaConfig.scala:1358](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L1358)
- Topic 级默认值：[LogConfig.java:173](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L173)
- ElectLeaders API：[KafkaApis.scala:3287](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L3287)

### 7.2 常用运维命令

```bash
# 查看分区 Leader / ISR / 副本
kafka-topics.sh --bootstrap-server ... --describe --topic orders

# 触发 Preferred Leader 选举
kafka-leader-election.sh --bootstrap-server ... \
  --election-type preferred --all-topic-partitions

# 对指定分区触发 Preferred 选举
kafka-leader-election.sh --bootstrap-server ... \
  --election-type preferred --topic orders --partition 0

# 紧急 Unclean 选举（慎用，可能丢数据）
kafka-leader-election.sh --bootstrap-server ... \
  --election-type unclean --topic orders --partition 0

# KRaft 查看 Controller Quorum 状态
kafka-metadata-quorum.sh --bootstrap-server ... describe --status
```

重点监控：

- `UnderReplicatedPartitions`
- `OfflinePartitionsCount`
- `ActiveControllerCount`
- `UncleanLeaderElectionsPerSec`
- `LeaderCount` / Leader 分布
- `IsrShrinksPerSec` / `IsrExpandsPerSec`

---

## 8. 源码地图

| 主题 | 文件 | 关键位置 |
|---|---|---|
| ZK Controller 选举 | [KafkaController.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/KafkaController.scala) | [elect:1547](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/KafkaController.scala#L1547) |
| ZK Controller Failover | [KafkaController.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/KafkaController.scala) | [onControllerFailover:285](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/KafkaController.scala#L285) |
| ZK 分区选举入口 | [Election.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/Election.scala) | [offline:28](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/Election.scala#L28) |
| ZK 选举算法 | [PartitionStateMachine.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/PartitionStateMachine.scala) | [531](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L531) |
| KRaft Controller | [ControllerServer.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ControllerServer.scala) | [84](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ControllerServer.scala#L84) |
| KRaft Broker 故障 | [ReplicationControlManager.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java) | [handleBrokerFenced:1289](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java#L1289) |
| KRaft 分区选举 | [PartitionChangeBuilder.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java) | [electAnyLeader:263](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L263) |
| Broker 心跳管理 | [BrokerHeartbeatManager.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/BrokerHeartbeatManager.java) | [57](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/BrokerHeartbeatManager.java#L57) |
| ElectLeaders API | [KafkaApis.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala) | [3287](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L3287) |
| 关键配置 | [KafkaConfig.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala) | [508](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L508) / [1358](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L1358) |
| Topic 级默认值 | [LogConfig.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java) | [173](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L173) |

---

## 9. 一句话总结

**Kafka 的分区 Leader 选举是“单集群内的 Controller 从 ISR 中挑一个副本”**：Controller 负责检测故障、选择候选、递增 epoch、写元数据并通知 Broker/客户端；默认只从 ISR 选，以保证已提交消息不丢，ISR 全挂时是否允许 Unclean 选举由配置决定。

**多集群环境下不存在跨集群 Leader 选举**：每个集群独立选主；MirrorMaker 2 只做异步复制，主集群整体故障时需要人工/外部系统切换客户端，备集群不会自动“当选”。真正需要跨 DC 容灾时，要同时设计好 **副本分布、ISR、Controller Quorum 多数派和切换流程**。
