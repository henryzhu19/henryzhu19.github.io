---
title: "Kafka 集群崩溃与故障恢复：ZooKeeper 模式主线"
date: 2026-11-30T23:20:54+08:00
lastmod: 2026-11-30T23:20:54+08:00
draft: false
categories: ["Kafka"]
tags: ["Kafka", "故障恢复", "ZooKeeper"]
series: ["Kafka 3.7.0 源码剖析"]
order: 5
ShowToc: false
---
> 面向对象：Java 后端工程师  
> 分享时长：10 分钟（正文）+ 5 分钟问答  
> 源码基线：Apache Kafka 3.7.0  
> 主线：**ZooKeeper 模式**；**KRaft 模式单独放在第 6 章**对照  
> 源码路径均相对于本仓库根目录，行号以当前 checkout 为准  
> 关键节点附 Kafka 3.7.0 源码摘录；为突出恢复链路，省略了与本主题无关的异常处理和分支。

---

## 10 分钟时间轴

| 时间 | 内容 | 现场只讲这一句 |
|---|---|---|
| 0:00–0:50 | 定义“崩溃”与 RTO/RPO | Kafka 恢复不是重启进程，而是控制面、数据面、客户端三条链路同时恢复 |
| 0:50–2:30 | ZooKeeper Controller 故障切换 | Controller 是某个 Broker；ZK Ensemble 失去多数派，就不会有新的元数据决策 |
| 2:30–4:20 | 单个 Broker 崩溃 | ZK 临时节点消失 → Controller 选主 → 写 ZK → 下发 LeaderAndIsr → 客户端重试 |
| 4:20–5:30 | 整个集群重启 | 先恢复 ZK 多数派，再让 Broker 恢复日志、注册、重新选主 |
| 5:30–6:40 | KRaft 模式单独对照 | KRaft 把“ZK + Controller”换成 Controller Quorum + 内部元数据日志 |
| 6:40–8:40 | 5 Broker + 5 ZK 实战示例 | RF=5、minISR=3：坏 2 台还能写，坏 3 台 Kafka 写入闸门关闭，ZK 坏 3 台控制面冻结 |
| 8:40–9:30 | Java 客户端如何自愈 | `acks` 决定确认边界，`minISR` 决定写入闸门，客户端负责重试和重新发现 |
| 9:30–10:00 | 边界与检查清单 | Kafka 能自动恢复的是故障模型内的可用性，不是所有数据灾难 |

> 正文中的源码细节是备查材料；每个章节末尾的“口述”可直接作为讲稿。

---

## 目录

1. [先定义问题：到底什么“崩”了](#1-先定义问题到底什么崩了)
2. [ZooKeeper 模式全景：ZK 到底存了什么](#2-zookeeper-模式全景zk-到底存了什么)
3. [控制面：Controller 崩溃后谁来指挥](#3-控制面controller-崩溃后谁来指挥)
4. [数据面：单个 Broker 崩溃后的恢复流水线](#4-数据面单个-broker-崩溃后的恢复流水线)
5. [灾难面：整个集群重启先恢复什么](#5-灾难面整个集群重启先恢复什么)
6. [KRaft 模式单独对照](#6-kraft-模式单独对照)
7. [客户端：Java 应用如何真正恢复](#7-客户端java-应用如何真正恢复)
8. [边界：RTO、RPO 与自动恢复不了的情况](#8-边界rtorpo-与自动恢复不了的情况)
9. [实战示例：5 Broker + 5 ZK + RF=5 + minISR=3](#9-实战示例)
10. [生产检查清单](#10-生产检查清单)
11. [一页总结](#11-一页总结)
12. [附录 A：源码地图](#附录-a源码地图)
13. [附录 B：现场高频追问](#附录-b现场高频追问)

---

## 1. 先定义问题：到底什么“崩”了

凌晨两点，一个 Java 服务突然大量打印：

```text
org.apache.kafka.common.errors.NotLeaderOrFollowerException:
For requests intended only for the leader, this error indicates that the broker is not the current leader.
```

十几秒后又自己恢复了。另一次，同样的告警持续二十分钟，所有 Producer 都在超时。二者都可能被称为“Kafka 集群崩了”，但恢复机制完全不同。

ZooKeeper 模式下，Kafka 的故障恢复要拆成三个平面：

```mermaid
flowchart LR
    subgraph Meta["元数据面"]
        ZK[("ZooKeeper Ensemble")]
        CN["/controller<br/>/controller_epoch"]
        BN["/brokers/ids/id<br/>临时节点"]
        PS["/brokers/topics/.../state<br/>Leader + ISR"]
        ZK --- CN
        ZK --- BN
        ZK --- PS
    end

    subgraph Kafka["Kafka 集群"]
        CTRL["Active Controller<br/>某个 Broker"]
        B1["Broker 1<br/>分区 Leader"]
        B2["Broker 2<br/>分区 Follower"]
        B1 -->|"复制 Fetch"| B2
    end

    subgraph App["应用面"]
        P["Java Producer"]
        C["Java Consumer"]
    end

    CTRL <-->|"watch / 读写 znode"| ZK
    B1 -.->|"注册临时节点"| BN
    B2 -.->|"注册临时节点"| BN
    CTRL -->|"LeaderAndIsr / UpdateMetadata"| B1
    CTRL -->|"LeaderAndIsr / UpdateMetadata"| B2
    P <-->|"Produce / Metadata"| B1
    C <-->|"Fetch / Metadata"| B2
```

| 平面 | 负责什么 | 崩溃后的直接表现 |
|---|---|---|
| 元数据面 | Broker 存活、Controller、Topic、ISR/Leader | 不能创建 Topic、不能切主；已有数据面可能暂时继续 |
| 数据面 | 消息读写、Follower 复制 | 某个分区不可读写，或 `UnderReplicatedPartitions` 升高 |
| 应用面 | 发现新 Leader、重试、提交位点 | Java 端出现可重试异常、重平衡、重复消费 |

**RTO** 是从故障发生到服务恢复的时间；**RPO** 是故障中最多能接受丢多少数据。Kafka 不会给一个固定 SLA，它给的是**在不同故障模型下的行为**。

> **口述（约 40 秒）**：  
> 今天不把“Kafka 崩了”当成一个笼统问题。我们分三层看：谁管理元数据，谁保存副本，Java 客户端怎么重新找到路。ZooKeeper 模式下还要多记一层：ZK 不是消息存储，它是控制面的登记簿。

---

## 2. ZooKeeper 模式全景：ZK 到底存了什么

### 2.1 ZK 是控制面登记簿，不是消息库

ZooKeeper 模式中，Kafka 的集群元数据以 znode 形式保存在 ZK：

| znode | 作用 | 持久性 |
|---|---|---|
| `/controller` | 当前 active Controller 是哪个 Broker | 临时节点，Controller 的 ZK 会话结束就消失 |
| `/controller_epoch` | 防止旧 Controller 继续发号施令的纪元 | 持久节点 |
| `/brokers/ids/<id>` | Broker 注册信息和存活状态 | 临时节点，Broker 的 ZK 会话结束就消失 |
| `/brokers/topics/<topic>/partitions/<p>/state` | 分区的 Leader、ISR、Leader Epoch、Controller Epoch | 持久节点 |
| `/config` | Topic/Broker 动态配置 | 持久节点 |
| `/admin` | 删除 Topic、副本重分配、Preferred Leader 选举等管理任务 | 持久节点 |
| `/isr_change_notification` | ISR 变更通知，持久顺序节点 | 由 Controller 消费后清理 |

路径定义见：

- [ZkData.scala:58](core/src/main/scala/kafka/zk/ZkData.scala#L58)：`/controller`
- [ZkData.scala:85](core/src/main/scala/kafka/zk/ZkData.scala#L85)：`/controller_epoch`
- [ZkData.scala:98](core/src/main/scala/kafka/zk/ZkData.scala#L98)：`/brokers/ids`
- [ZkData.scala:370](core/src/main/scala/kafka/zk/ZkData.scala#L370)：TopicPartition 的 `state` 路径
- [KafkaZkClient.scala:1380](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L1380)：ISR 变更通知使用持久顺序节点

消息数据不在 ZK 里。消费者位点在 `__consumer_offsets` 这个内部 Topic 中，也不在 ZK 里（早期版本的 `/consumers` 机制已经是历史遗留）。这一点在排障时很重要：**ZK 恢复成功，不等于消息数据和消费位点自动恢复。**

### 2.2 Kafka 里有两个“Leader”

| 类型 | 是什么 | 选举方式 |
|---|---|---|
| **Controller** | 某个 Broker 兼任的管理者 | 抢 `/controller` 临时节点 |
| **分区 Leader** | 某个分区的读写入口 | Controller 按 AR/ISR 规则选出来，不跑 Raft |

这是 ZooKeeper 模式最核心的架构事实：

```text
ZooKeeper Ensemble 负责控制面的“多数派存储”
        ↓
一个 Broker 被选为 Active Controller
        ↓
Controller 读写 ZK，并通过 RPC 指挥其他 Broker
        ↓
Follower 从分区 Leader 复制消息，数据面不经过 ZK
```

所以，ZK Ensemble 不等于 Controller Quorum；分区 Leader 也不是 Raft Leader。把三种“Leader”混为一谈，后面的恢复路径一定讲错。

### 2.3 为什么 ZK 模式要关注 ZooKeeper 的多数派

Kafka 自己不能替代 ZK 的仲裁。ZK Ensemble 通常部署 3 或 5 个节点：

- 3 个 ZK 节点，容忍 1 个节点故障；
- 5 个 ZK 节点，容忍 2 个节点故障；
- 失去多数派后，Kafka 不能选 Controller，不能更新元数据，也不能安全地推进依赖 ZK 的状态机。

但已有 Broker 仍可能用本地缓存的元数据继续处理一部分 Produce/Fetch。**ZK 失联不等于数据面瞬间全部停摆，真正被冻结的是新的控制面决策。**

> **口述（约 50 秒）**：  
> ZooKeeper 不是 Kafka 的消息存储，它更像控制面的登记簿：哪些 Broker 活着、谁是 Controller、每个分区的 Leader 和 ISR 是什么，都记在 znode 里。ZooKeeper 模式有两个完全不同的 Leader：Controller 是某个 Broker，分区 Leader 由 Controller 选。ZK 没有多数派，Kafka 就不会再做新的元数据决策。

---

## 3. 控制面：Controller 崩溃后谁来指挥

### 3.1 Controller 选举不是 Kafka 内部的 Raft

ZK 模式下，每个 KafkaServer 启动时都会启动 `KafkaController` 的选举器。所有 Broker 都可能尝试创建 `/controller`，但只有一个能成功：

源码（节选，[KafkaZkClient.scala:151](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L151)）：

```scala
// 外层已计算 timestamp、newControllerEpoch、expectedControllerEpochZkVersion
def tryCreateControllerZNodeAndIncrementEpoch(): (Int, Int) = {
  val response = retryRequestUntilConnected(
    MultiRequest(Seq(
      // /controller 是临时节点：Controller 的 ZK Session 结束就消失
      CreateOp(ControllerZNode.path, ControllerZNode.encode(controllerId, timestamp),
        defaultAcls(ControllerZNode.path), CreateMode.EPHEMERAL),
      // /controller_epoch 是持久节点：用 zkVersion 做 CAS
      SetDataOp(ControllerEpochZNode.path, ControllerEpochZNode.encode(newControllerEpoch),
        expectedControllerEpochZkVersion)))
  )
  response.resultCode match {
    case Code.NODEEXISTS | Code.BADVERSION => checkControllerAndEpoch()
    case Code.OK =>
      val setDataResult = response.zkOpResults(1).rawOpResult.asInstanceOf[SetDataResult]
      (newControllerEpoch, setDataResult.getStat.getVersion)
    case code => throw KeeperException.create(code)
  }
}
```

`retryRequestUntilConnected` 内部创建的是 `MultiRequest`，所以“抢 `/controller`”和“递增 `/controller_epoch`”在同一个 ZK 事务里完成。完整实现见 [KafkaZkClient.scala:118](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L118) 和 [KafkaZkClient.scala:154](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L154)。

两个关键点：

1. `/controller` 是 **EPHEMERAL**，Controller 的 ZK 会话消失后节点自动删除；
2. `/controller` 的创建和 `/controller_epoch` 的递增放在同一个 ZK `MultiRequest` 中，避免“Controller 换了但 epoch 没换”的窗口。

`KafkaController.elect()` 的主流程：

```scala
private def elect(): Unit = {
  activeControllerId = zkClient.getControllerId.getOrElse(-1)
  if (activeControllerId != -1) return

  val (epoch, epochZkVersion) =
    zkClient.registerControllerAndIncrementControllerEpoch(config.brokerId)

  controllerContext.epoch = epoch
  controllerContext.epochZkVersion = epochZkVersion
  activeControllerId = config.brokerId
  onControllerFailover()
}
```

见 [KafkaController.scala:1547](core/src/main/scala/kafka/controller/KafkaController.scala#L1547)。

### 3.2 新 Controller 接管时做什么

`onControllerFailover()` 不是“改一个内存变量就开始工作”，它要先把控制面重建出来：

1. 注册 Broker/Topic/删除/ISR/日志目录等 ZK watcher；
2. 读取 ZK 中的 Broker、Topic、分区 assignment；
3. 从每个分区的 `/state` 恢复 Leader/ISR；
4. 启动 ControllerChannelManager；
5. 先向所有 Broker 发 `UpdateMetadataRequest`；
6. 再启动 ReplicaStateMachine 和 PartitionStateMachine；
7. 处理未完成的 Preferred 选举、副本重分配和 Topic 删除。

源码入口：[KafkaController.scala:285](core/src/main/scala/kafka/controller/KafkaController.scala#L285)、[KafkaController.scala:951](core/src/main/scala/kafka/controller/KafkaController.scala#L951)、[KafkaController.scala:1032](core/src/main/scala/kafka/controller/KafkaController.scala#L1032)。

关键源码（节选，[KafkaController.scala:285](core/src/main/scala/kafka/controller/KafkaController.scala#L285)）：

```scala
private def onControllerFailover(): Unit = {
  // 1. 先注册 watcher，避免初始化期间漏掉 Broker/Topic/ISR 变更
  val childChangeHandlers = Seq(brokerChangeHandler, topicChangeHandler, topicDeletionHandler,
    logDirEventNotificationHandler, isrChangeNotificationHandler)
  childChangeHandlers.foreach(zkClient.registerZNodeChildChangeHandler)

  // 2. 从 ZooKeeper 恢复 Broker、Topic、assignment、LeaderAndIsr
  initializeControllerContext()

  // 3. 先广播 UpdateMetadata，再启动状态机发 LeaderAndIsr
  sendUpdateMetadataRequest(controllerContext.liveOrShuttingDownBrokerIds.toSeq, Set.empty)
  replicaStateMachine.startup()
  partitionStateMachine.startup()
}
```

这段顺序不是装饰：Broker 必须先知道哪些 Broker 活着，才能处理后续 `LeaderAndIsrRequest`，源码注释见 [KafkaController.scala:309](core/src/main/scala/kafka/controller/KafkaController.scala#L309)。

### 3.3 旧 Controller 如何防止“双主”

Controller 失效后，可能出现两个候选人，也可能出现旧 Controller 还在处理请求的窗口。Kafka 用两层保护：

- **`/controller_epoch`**：新 Controller 递增 epoch；旧 epoch 的 Controller 写 ZK 状态时会被 zkVersion/CAS 拒绝；
- **Leader Epoch / Partition Epoch**：每次 Leader 变更递增，客户端和副本用 epoch 判断状态是否过期；Broker 同时校验 Controller Epoch 和 Partition Epoch，避免采纳旧决策。

在分区选举写状态时，如果 ZK 中的 `controllerEpoch` 已经大于本地 epoch，代码直接放弃：

```scala
if (leaderIsrAndControllerEpoch.controllerEpoch > controllerContext.epoch) {
  // 已有更新的 Controller 写过这个分区，当前 Controller 必须退出
  failedElections.put(partition, Left(new StateChangeFailedException(...)))
}
```

见 [PartitionStateMachine.scala:385](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L385)。

所以“旧 Controller 还活着”并不等于它能继续生效：只要它不能拿到当前 epoch 的合法 ZK 写，就无法继续指挥。

### 3.4 Controller 故障时数据面会怎样

| 场景 | 控制面 | 数据面 |
|---|---|---|
| Active Controller 所在 Broker 崩溃 | `/controller` 消失，其他 Broker 重新竞选 | 已有分区 Leader 多数可继续，故障切换短暂等待 |
| Controller 与 ZK 会话超时 | 临时节点删除，重新选举 | 同左；旧 Controller 的 ZK 写会被 epoch/CAS 拒绝 |
| ZK Ensemble 失去多数派 | 不能选 Controller，不能改元数据 | 已有 Leader 可能继续读写，但无法自动切主、扩 ISR |
| Controller 正常重启 | 先释放 Controller，再由任意 Broker 竞选 | 按 controlled shutdown 流程先迁移分区 Leader |

一个容易被忽略的细节：**Controller 故障后并不是所有分区都会重新选 Leader**。新 Controller 先从 ZK 恢复 `LeaderAndIsr` 缓存，只有原本没有 Leader、或者确实需要变更的分区才触发 `OnlinePartition`。这也是 ZK 模式 Controller failover 通常比较快的原因。

> **口述（约 2 分钟）**：  
> ZK 模式没有 Raft Controller Quorum。所有 Broker 都可能竞选 Controller，谁创建临时 `/controller` 成功，谁就是 active。新 Controller 会重新注册 watcher、读取 ZK 中的 Broker/Topic/ISR，再先发 UpdateMetadata、后发 LeaderAndIsr。旧 Controller 即使还活着，也会被 controller epoch 和 ZK 版本号挡住。ZK 失去多数派时，已有数据面可能还能跑，但不能做新的切主和元数据变更。

---

## 4. 数据面：单个 Broker 崩溃后的恢复流水线

假设一个 RF=3 的分区，Leader 在 B1，ISR 为 `{B1, B2, B3}`，`min.insync.replicas=2`。B1 进程崩溃。

```mermaid
sequenceDiagram
    autonumber
    participant ZK as ZooKeeper
    participant C as Controller Broker
    participant B1 as Old Leader B1
    participant B2 as Follower B2
    participant B3 as Follower B3
    participant P as Java Producer

    Note over B1: 进程崩溃，ZK 会话停止续约
    ZK-->>ZK: 会话超时，删除 /brokers/ids/B1
    ZK-->>C: 触发 broker children watch
    C->>ZK: 读取当前 broker 列表并对比
    C->>C: B1 标记离线，相关分区 ISR 收缩
    C->>ZK: 写 /controller_epoch 校验下的分区 state
    C->>B2: LeaderAndIsrRequest（become leader）
    C->>B2: UpdateMetadataRequest
    C->>B3: LeaderAndIsrRequest / UpdateMetadataRequest
    P->>B1: Produce 失败
    P->>B2: 刷新 Metadata 后重试
    B2-->>P: 写入成功
```

### 4.1 第一步：ZK 会话超时，Broker 临时节点消失

ZK 模式下，Broker 的存活不是靠 Kafka 心跳，而是靠 ZooKeeper 会话：

```scala
def registerBroker(brokerInfo: BrokerInfo): Long = {
  val path = brokerInfo.path
  val stat = checkedEphemeralCreate(path, brokerInfo.toJsonBytes)
  stat.getCzxid
}
```

见 [KafkaZkClient.scala:104](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L104)。路径是 `/brokers/ids/<id>`，由 [ZkData.scala:147](core/src/main/scala/kafka/zk/ZkData.scala#L147) 定义。

Broker 的 ZK 会话默认 `zookeeper.session.timeout.ms = 18000`，见 [KafkaConfig.scala:65](core/src/main/scala/kafka/server/KafkaConfig.scala#L65) 和配置定义 [KafkaConfig.scala:1209](core/src/main/scala/kafka/server/KafkaConfig.scala#L1209)。

边界很重要：

- 这是 Kafka 客户端 **向 ZK 申请的会话超时**，ZK Server 还会用自身的 `minSessionTimeout` / `maxSessionTimeout` 做钳制；
- Broker 进程崩溃、机器宕机、网络断开，只要 ZK 会话无法续约，临时节点都会消失；
- 所以实际检测时间不是一个固定 18 秒，而是**会话超时加 ZK 通知/Controller 处理时间**；
- 这是 Broker 与 ZK 的会话超时，不是 Consumer 的 `session.timeout.ms`，也不是 ZK Leader 选举的 tick 时间。

### 4.2 第二步：Controller 的 broker children watch 被触发

Controller 在激活时监听 `/brokers/ids` 的子节点变化：

```scala
class BrokerChangeHandler(eventManager: ControllerEventManager)
    extends ZNodeChildChangeHandler {
  override val path: String = BrokerIdsZNode.path
  override def handleChildChange(): Unit = {
    eventManager.put(BrokerChange)
  }
}
```

见 [KafkaController.scala:2674](core/src/main/scala/kafka/controller/KafkaController.scala#L2674)。

事件最终进入 `processBrokerChange()`，它重新读取当前 ZK 中的 broker 列表，并与 Controller 缓存做差。

源码（节选，[KafkaController.scala:1610](core/src/main/scala/kafka/controller/KafkaController.scala#L1610)）：

```scala
private def processBrokerChange(): Unit = {
  if (!isActive) return
  val curBrokerAndEpochs = zkClient.getAllBrokerAndEpochsInCluster
  val curBrokerIdAndEpochs = curBrokerAndEpochs map {
    case (broker, epoch) => (broker.id, epoch)
  }
  val curBrokerIds = curBrokerIdAndEpochs.keySet
  val liveOrShuttingDownBrokerIds = controllerContext.liveOrShuttingDownBrokerIds

  val newBrokerIds = curBrokerIds.diff(liveOrShuttingDownBrokerIds)
  val deadBrokerIds = liveOrShuttingDownBrokerIds.diff(curBrokerIds)
  val deadBrokerIdsSorted = deadBrokerIds.toSeq.sorted
  val bouncedBrokerIds = (curBrokerIds & liveOrShuttingDownBrokerIds)
    .filter(brokerId => curBrokerIdAndEpochs(brokerId) >
      controllerContext.liveBrokerIdAndEpochs(brokerId))

  // ... new/bounced 的注册处理见源码
  if (deadBrokerIds.nonEmpty) {
    controllerContext.removeLiveBrokers(deadBrokerIds)
    onBrokerFailure(deadBrokerIdsSorted)
  }
}
```

三种状态的含义：

- `new`：新 Broker；
- `dead`：旧 Broker 消失；
- `bounced`：同一个 Broker ID 重新注册，且 ZK 事务 xid（broker epoch）更大。

Broker epoch 来自创建临时节点时的 `czxid`，见 [KafkaZkClient.scala:109](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L109)。所以 Broker 重启不只是“重新上线”，Controller 会先把它当旧实例下线，再按新实例启动。

### 4.3 第三步：标记副本离线，收缩 ISR

`processBrokerChange()` 调用 `onBrokerFailure()`；后者找出该 Broker 上的所有副本，进入 `onReplicasBecomeOffline()`：

```scala
// 先让失去 Leader 的分区进入 OfflinePartition
partitionStateMachine.handleStateChanges(partitionsWithOfflineLeader.toSeq, OfflinePartition)
// 再尝试从剩余 ISR 中选新 Leader
val onlineStateChangeResults = partitionStateMachine.triggerOnlinePartitionStateChange()
// 把 Broker 上的副本标记为离线；OfflineReplica 会从 ISR 移除它
replicaStateMachine.handleStateChanges(newOfflineReplicasNotForDeletion.toSeq, OfflineReplica)
```

见 [KafkaController.scala:664](core/src/main/scala/kafka/controller/KafkaController.scala#L664) 和 [ReplicaStateMachine.scala:220](core/src/main/scala/kafka/controller/ReplicaStateMachine.scala#L220)。

如果崩溃的是 Follower，通常只会导致 ISR 收缩，当前 Leader 不变；如果崩溃的是 Leader，则需要进入下一步选主。

### 4.4 第四步：Controller 从 ISR 中选新 Leader

ZK 模式的分区选主是纯 Controller 规则，不是 Raft：

```scala
def offlinePartitionLeaderElection(
  assignment: Seq[Int],
  isr: Seq[Int],
  liveReplicas: Set[Int],
  uncleanLeaderElectionEnabled: Boolean,
  controllerContext: ControllerContext
): Option[Int] = {
  assignment.find(id => liveReplicas.contains(id) && isr.contains(id)).orElse {
    if (uncleanLeaderElectionEnabled) {
      val leaderOpt = assignment.find(liveReplicas.contains)
      if (leaderOpt.isDefined)
        controllerContext.stats.uncleanLeaderElectionRate.mark()
      leaderOpt
    } else None
  }
}
```

见 [PartitionStateMachine.scala:532](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L532)。

规则可以翻译成：

1. 按副本分配顺序 `AR` 找第一个“存活且在 ISR 中”的副本；
2. 如果没有，且 `unclean.leader.election.enable=true`，从存活的 AR 中选第一个；
3. 如果没有，且不允许 unclean，分区保持无 Leader，客户端收到 `LEADER_NOT_AVAILABLE` / `NOT_LEADER_OR_FOLLOWER`。

`unclean.leader.election.enable` 默认是 `false`，见 [LogConfig.java:173](storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L173)。打开它能提高可用性，但可能选到落后副本，造成已提交消息丢失；这是 ZK 模式与 KRaft 3.7 的重要差异，后面单独讲。

### 4.5 第五步：把结果写回 ZK，再通知 Broker

选主结果不是只在 Controller 内存里：

```scala
val UpdateLeaderAndIsrResult(finishedUpdates, updatesToRetry) =
  zkClient.updateLeaderAndIsr(
    adjustedLeaderAndIsrs,
    controllerContext.epoch,
    controllerContext.epochZkVersion)

finishedUpdates.forKeyValue { (partition, result) =>
  result.foreach { leaderAndIsr =>
    val leaderIsrAndControllerEpoch =
      LeaderIsrAndControllerEpoch(leaderAndIsr, controllerContext.epoch)
    controllerBrokerRequestBatch.addLeaderAndIsrRequestForBrokers(
      recipientsPerPartition(partition), partition,
      leaderIsrAndControllerEpoch, replicaAssignment, isNew = false)
  }
}
```

见 [PartitionStateMachine.scala:437](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L437)。

随后 `ControllerChannelManager` 为每个副本构造 `LeaderAndIsrRequest`，把同一个分区的状态发给：

- 新 Leader：让 `Partition.makeLeader()` 生效；
- Follower：让 `Partition.makeFollower()` 重新挂到新 Leader。

见 [ControllerChannelManager.scala:415](core/src/main/scala/kafka/controller/ControllerChannelManager.scala#L415) 和 [ControllerChannelManager.scala:514](core/src/main/scala/kafka/controller/ControllerChannelManager.scala#L514)。

同时，Controller 向所有存活 Broker 发 `UpdateMetadataRequest`，客户端下次 Metadata 请求就能看到新 Leader。发送顺序见 `sendRequestsToBrokers()`：

```scala
def sendRequestsToBrokers(controllerEpoch: Int): Unit = {
  sendLeaderAndIsrRequest(controllerEpoch, stateChangeLog)
  sendUpdateMetadataRequests(controllerEpoch, stateChangeLog)
  sendStopReplicaRequests(controllerEpoch, stateChangeLog)
}
```

见 [ControllerChannelManager.scala:741](core/src/main/scala/kafka/controller/ControllerChannelManager.scala#L741)。

这里有两层幂等保护：

- `updateLeaderAndIsr` 带 `controllerEpoch` 和 zkVersion，旧 Controller 的写入会失败/重试；
- `LeaderAndIsrRequest` 带 Leader Epoch，Broker 不接受旧 epoch 的状态变更。

### 4.6 第六步：客户端发现错误、刷新元数据、重试

Producer 收到 `NOT_LEADER_OR_FOLLOWER`（错误码 6，旧名 `NOT_LEADER_FOR_PARTITION`）后：

1. 根据响应中的当前 Leader 信息更新路由；
2. 如果是元数据类错误，调用 `metadata.requestUpdate(false)`；
3. 在 `delivery.timeout.ms` 内重新入队。

源码（节选，[Sender.java:663](clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L663)）：

```java
if (error != Errors.NONE) {
    if (canRetry(batch, response, now)) {
        // 没有超过 delivery.timeout / retries，重新入队
        reenqueueBatch(batch, now);
    } else if (error == Errors.DUPLICATE_SEQUENCE_NUMBER) {
        completeBatch(batch, response);
    } else {
        failBatch(batch, response, batch.attempts() < this.retries);
    }
    if (error.exception() instanceof InvalidMetadataException) {
        // Leader 路由类错误：标记 metadata 需要刷新
        metadata.requestUpdate(false);
    }
}
```

Producer 并不是所有可重试错误都刷新 metadata；`NOT_ENOUGH_REPLICAS` 只会重试，`NOT_LEADER_OR_FOLLOWER` 等 `InvalidMetadataException` 才会触发更新。错误码定义见 [Errors.java:177](clients/src/main/java/org/apache/kafka/common/protocol/Errors.java#L177)。

Consumer 侧遇到 `NOT_LEADER_OR_FOLLOWER`、`FENCED_LEADER_EPOCH`、`UNKNOWN_TOPIC_OR_PARTITION` 等错误，也会刷新元数据，见 [FetchCollector.java:313](clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java#L313)。

所以“Kafka 自动恢复”在客户端视角是：**Broker 端完成选主并广播元数据，客户端在重试窗口内重新找到新 Leader**。

### 4.7 第七步：旧 Broker 重启，恢复日志并重新进入 ISR

ZK 模式下 Broker 的启动顺序和 KRaft 不同，值得单独讲：

```text
连接 ZooKeeper
  → 读取 Topic 列表
  → LogManager.startup() 恢复本地日志
  → ReplicaManager.startup()
  → 注册 /brokers/ids/<id> 临时节点
  → 启动 KafkaController 选举器
  → 启动网络请求处理
```

源码对应：

- [KafkaServer.scala:226](core/src/main/scala/kafka/server/KafkaServer.scala#L226)：初始化 ZK 客户端；
- [KafkaServer.scala:318](core/src/main/scala/kafka/server/KafkaServer.scala#L318)：`logManager.startup(zkClient.getAllTopicsInCluster())`；
- [KafkaServer.scala:401](core/src/main/scala/kafka/server/KafkaServer.scala#L401)：`replicaManager.startup()`；
- [KafkaServer.scala:404](core/src/main/scala/kafka/server/KafkaServer.scala#L404)：`zkClient.registerBroker(brokerInfo)`；
- [KafkaServer.scala:412](core/src/main/scala/kafka/server/KafkaServer.scala#L412)：启动 Controller 选举器；
- [KafkaServer.scala:630](core/src/main/scala/kafka/server/KafkaServer.scala#L630)：状态切到 `RUNNING`，开始对外处理请求。

源码摘录（[KafkaServer.scala:317](core/src/main/scala/kafka/server/KafkaServer.scala#L317)）：

```scala
// 先恢复本地日志：此时使用 ZK 中的 Topic 列表和配置
_brokerState = BrokerState.RECOVERY
logManager.startup(zkClient.getAllTopicsInCluster())

// 启动副本管理器
_replicaManager = createReplicaManager(isShuttingDown)
replicaManager.startup()

// 再注册临时节点：注册成功后才会进入其他 Broker 的 live 列表
val brokerInfo = createBrokerInfo
val brokerEpoch = zkClient.registerBroker(brokerInfo)

// 所有 Broker 都启动 Controller 选举器，但最多一个能创建 /controller
_kafkaController = new KafkaController(config, zkClient, time, metrics, brokerInfo, brokerEpoch,
  tokenManager, brokerFeatures, metadataCache, threadNamePrefix)
kafkaController.startup()
```

这就是 ZK 模式的关键顺序：**Broker 先在本地恢复日志，再注册；它不会像 KRaft 那样等待一次元数据 image 发布才启动 `LogManager`。**

Follower 追日志时，`ReplicaFetcherThread` 会根据 Leader 返回的 epoch/offset 截断分叉：

```scala
override def truncate(tp: TopicPartition, offsetTruncationState: OffsetTruncationState): Unit = {
  val partition = replicaMgr.getPartitionOrException(tp)
  val log = partition.localLogOrException

  // 按 Leader 给出的截断点删除本地尾部
  partition.truncateTo(offsetTruncationState.offset, isFuture = false)

  if (offsetTruncationState.offset < log.highWatermark)
    warn(s"Truncating $tp to offset ${offsetTruncationState.offset} below high watermark " +
      s"${log.highWatermark}")
}
```

见 [ReplicaFetcherThread.scala:175](core/src/main/scala/kafka/server/ReplicaFetcherThread.scala#L175)。这段代码说明：Broker 重启不是“把本地文件打开就继续当 Leader”，而是先按新 Leader 的 epoch 对齐日志。

Broker 恢复本地日志时，`LogManager` 会检查 clean shutdown marker：

- 有 marker：跳过未刷盘段恢复；
- 没有 marker：从 recovery point 扫描未刷盘段，修复索引、截断损坏尾部；
- 见 [LogManager.scala:428](core/src/main/scala/kafka/log/LogManager.scala#L428) 和 [LogLoader.scala:409](core/src/main/scala/kafka/log/LogLoader.scala#L409)。

Controller 发现同一个 Broker ID 重新注册后，会：

1. 发送完整元数据，让新 Broker 知道全部分区；
2. 发送 `LeaderAndIsrRequest`，把它设置为对应分区的 Follower（除非它被选为 Leader）；
3. 让 Follower 从新 Leader 拉取；
4. 遇到日志分叉时按 Leader Epoch 截断；
5. 追到 Leader HW 后，由 Leader 发起 ISR 扩张，Controller 更新 `/state`。

Follower 截断入口见 [ReplicaFetcherThread.scala:175](core/src/main/scala/kafka/server/ReplicaFetcherThread.scala#L175)；ISR 扩张的条件见 [Partition.scala:1026](core/src/main/scala/kafka/cluster/Partition.scala#L1026)，核心条件是：

```scala
private def isFollowerInSync(followerReplica: Replica): Boolean = {
  leaderLogIfLocal.exists { leaderLog =>
    val followerEndOffset = followerReplica.stateSnapshot.logEndOffset
    followerEndOffset >= leaderLog.highWatermark &&
      leaderEpochStartOffsetOpt.exists(followerEndOffset >= _)
  }
}
```

### 4.8 正常重启应走 Controlled Shutdown

如果 Broker 是正常重启，不要直接 `kill -9` 等 ZK 会话超时。Kafka 默认开启 controlled shutdown：

- `controlled.shutdown.enable=true`，见 [KafkaConfig.scala:161](core/src/main/scala/kafka/server/KafkaConfig.scala#L161)；
- Broker 向 Controller 发 `ControlledShutdownRequest`；
- Controller 先把该 Broker 的 Leader 分区迁移到其他 ISR；
- Broker 再关闭，减少分区不可用窗口。

入口见 [KafkaServer.scala:905](core/src/main/scala/kafka/server/KafkaServer.scala#L905)；Controller 侧在 [KafkaController.scala:1355](core/src/main/scala/kafka/controller/KafkaController.scala#L1355) 处理请求，并用 `ControlledShutdownPartitionLeaderElectionStrategy` 给需要迁移的分区重新选主，见 [KafkaController.scala:1394](core/src/main/scala/kafka/controller/KafkaController.scala#L1394)。

源码（节选，[KafkaServer.scala:905](core/src/main/scala/kafka/server/KafkaServer.scala#L905)）：

```scala
if (startupComplete.get() && config.controlledShutdownEnable) {
  info("Starting controlled shutdown")
  _brokerState = BrokerState.PENDING_CONTROLLED_SHUTDOWN

  // 请求 Controller 把本 Broker 的 Leader 分区迁走；
  // 失败后按 controlledShutdownMaxRetries 重试
  val shutdownSucceeded = doControlledShutdown(config.controlledShutdownMaxRetries.intValue)
  if (!shutdownSucceeded)
    warn("Proceeding to do an unclean shutdown as all the controlled shutdown attempts failed")
}
```

正常重启走这条路，故障恢复窗口通常比“等 ZK Session 超时”更短，也不会把一次计划内操作变成一次非计划切主。

> **口述（约 2 分 30 秒）**：  
> ZK 模式下，Broker 崩溃不是 Controller 发心跳探测，而是 ZooKeeper 会话到期删除 `/brokers/ids/<id>` 临时节点，Controller 的 watch 被触发。Controller 重新读取 ZK，把 Broker 标记离线，先把受影响分区标成 Offline，再从 ISR 里按 AR 顺序选新 Leader。选主结果必须先写回 ZK，再给 Broker 发 LeaderAndIsr，再广播 UpdateMetadata。旧 Broker 重启后先恢复本地日志，再注册；它作为 Follower 从新 Leader 拉取，截断分叉，追上 HW 后重新进 ISR。整个过程中，客户端靠 metadata 刷新和重试接上。

---

## 5. 灾难面：整个集群重启先恢复什么

### 5.1 正确顺序：ZooKeeper 先行，Kafka 后行

整个 Kafka 集群和 ZooKeeper 一起重启时，推荐顺序是：

```mermaid
flowchart TD
    A["恢复 ZooKeeper Ensemble 多数派"] --> B["Broker 连接 ZooKeeper"]
    B --> C["读取 Topic 元数据"]
    C --> D["LogManager 恢复本地分区日志"]
    D --> E["ReplicaManager 启动"]
    E --> F["注册 /brokers/ids/id 临时节点"]
    F --> G["某个 Broker 竞选为 Controller"]
    G --> H["Controller 读取 ZK 全量元数据"]
    H --> I["向 Broker 发 UpdateMetadata / LeaderAndIsr"]
    I --> J["按 ISR 重新建立分区 Leader"]
    J --> K["Broker RUNNING，客户端恢复"]
```

为什么 ZK 必须先行？

- Broker 启动时需要从 ZK 读取 Topic 列表和动态配置；
- Controller 需要 ZK 才能竞选和保存分区状态；
- ZK 没有多数派时，Kafka 进程可能能启动，但控制面不能作出新的决策。

### 5.2 启动时所有状态从哪里来

| 状态 | 来源 | 恢复边界 |
|---|---|---|
| Broker 是否在线 | `/brokers/ids/<id>` 临时节点 | ZK 会话建立后才存在 |
| Topic 和分区分配 | `/brokers/topics/...` | ZK 持久节点 |
| Leader/ISR/Leader Epoch | `/brokers/topics/.../partitions/<p>/state` | ZK 持久节点 |
| Controller 合法性 | `/controller` + `/controller_epoch` | 临时节点 + 持久 epoch |
| 消息数据 | 各 Broker 的 `log.dirs` | 本地日志段、索引、recovery checkpoint |
| Consumer offset | `__consumer_offsets` 内部 Topic | 依赖该内部 Topic 的 Leader/ISR，不依赖 ZK |

这张表决定了故障恢复的分工：

- **ZK 恢复控制面元数据**；
- **Broker 日志恢复数据面消息**；
- **`__consumer_offsets` 恢复消费进度**；
- Kafka 不会从 Broker 的消息日志自动重建 ZK 中的 Topic/assignment，也不会从 ZK 恢复已经被删除的消息。

### 5.3 元数据恢复和数据恢复是两套事情

ZK 自身通过事务日志和快照恢复 Ensemble，Kafka 不负责修复 ZK 的数据。生产中要保证：

- ZK 使用奇数节点，磁盘可靠，避免和 Kafka 共用故障域；
- ZK 的 `dataDir` 和 `dataLogDir` 不做临时目录；
- 定期备份 ZK 数据，或者至少有从零重建集群元数据的预案。

Broker 本地日志恢复则看 `LogManager` / `LogLoader`：

- clean shutdown 有 marker，跳过未刷盘恢复；
- 非 clean shutdown，从 recovery point 扫描未刷盘段；
- 损坏的索引/尾部截断后重建；
- 不能仅凭本地文件判断哪份日志“正确”，最终要服从当前 Leader 的 epoch 和 offset。

### 5.4 如果 ZK 元数据丢了

最危险的情况不是 Kafka 进程全挂，而是 **Kafka 数据目录还在，但 ZK 元数据没了**：

- ZK 里没有 Topic assignment，Broker 不知道自己应该托管哪些分区；
- 用 Broker 本地目录手工重建 Topic/assignment 不是 Kafka 的自动能力；
- 这时候需要从备份恢复 ZK，或者按业务元数据重建集群并重新导入数据。

反过来，如果 ZK 元数据完整但所有 Broker 数据目录丢了，Kafka 也知道“应该有哪些副本”，但没有消息可读；要靠其他副本、备份或上游重放。

> **口述（约 1 分 30 秒）**：  
> 整个集群重启不是所有 Kafka 进程一起拉起来。ZooKeeper 先恢复多数派，Broker 才能读元数据、恢复本地日志、注册临时节点；然后某个 Broker 成为 Controller，从 ZK 恢复 Leader/ISR，重新发 LeaderAndIsr。ZK 存的是控制面元数据，Broker 日志存的是消息，consumer offset 在内部 Topic 里——三套东西不能混为一谈。最危险的是 ZK 数据丢了但消息盘还在，Kafka 不会自动从数据盘反推集群元数据。

---

## 6. KRaft 模式单独对照

> 这一章不是前面 ZK 流程的替代步骤，而是另一套实现。生产排障时先确认 `process.roles` 和元数据存储模式，不要把两套命令混用。

### 6.1 架构替换关系

| 维度 | ZooKeeper 模式 | KRaft 模式 |
|---|---|---|
| 元数据存储 | 外部 ZooKeeper Ensemble | 内部 `__cluster_metadata` Raft Log |
| 控制面选举 | 抢 `/controller` 临时节点 | Controller Quorum 选 Raft Leader |
| Controller 身份 | 某个 Broker 兼任 | 独立 Controller 角色，也可合并部署 |
| Broker 存活 | ZK 临时节点 + Controller watch | BrokerHeartbeat 会话 |
| 元数据传播 | `UpdateMetadataRequest` / `LeaderAndIsrRequest` | 元数据日志 + 本地 `MetadataLoader` |
| Broker 注册 | `/brokers/ids/<id>` 临时节点 | `BrokerRegistration` / broker epoch |
| 分区选主 | Controller 直接读写 ZK | Controller 写 `PartitionChangeRecord` |
| Controller 失联 | ZK 会话结束，重新抢节点 | Raft Quorum 重新选主 |

### 6.2 KRaft Controller 故障切换

KRaft 下，Controller 自己组成 Raft Quorum。新 Leader 先写入本 epoch 的 leader-change 记录，再推进 HWM：

```java
private void onBecomeLeader(long currentTimeMs) {
    long endOffset = log.endOffset().offset;
    ...
    LeaderState<T> state = quorum.transitionToLeader(endOffset, accumulator);

    log.initializeLeaderEpoch(quorum.epoch());

    // 新 Leader 必须先写一条本 epoch 记录，
    // 才能推进 HWM，暴露旧 epoch 的已提交记录
    state.appendLeaderChangeMessage(currentTimeMs);
    ...
}
```

见 [KafkaRaftClient.java:426](raft/src/main/java/org/apache/kafka/raft/KafkaRaftClient.java#L426)。

新 active Controller 通过 `QuorumController.handleLeaderChange` 认领或让位：

- 自己当选：`claim()`，通过 `CompleteActivationEvent` 恢复定时任务和控制状态；
- 自己不再是 Leader：`renounce()`，回退到 last stable offset，未完成写请求失败。

见 [QuorumController.java:1155](metadata/src/main/java/org/apache/kafka/controller/QuorumController.java#L1155)、[QuorumController.java:1211](metadata/src/main/java/org/apache/kafka/controller/QuorumController.java#L1211)、[QuorumController.java:1264](metadata/src/main/java/org/apache/kafka/controller/QuorumController.java#L1264)。

源码（节选，[QuorumController.java:1155](metadata/src/main/java/org/apache/kafka/controller/QuorumController.java#L1155)）：

```java
public void handleLeaderChange(LeaderAndEpoch newLeader) {
    appendRaftEvent("handleLeaderChange[" + newLeader.epoch() + "]", () -> {
        if (isActiveController()) {
            if (newLeader.isLeader(nodeId)) {
                curClaimEpoch = newLeader.epoch();
            } else {
                // 自己不再是 Leader：放弃 active 状态，未完成的事件失败
                renounce();
            }
        } else if (newLeader.isLeader(nodeId)) {
            // 自己新当选：从 metadata log 的 LEO 开始写入
            claim(newLeader.epoch(), raftClient.logEndOffset());
        }
    });
}
```

这体现了 KRaft 的接管方式：**从 Raft 已提交的元数据日志继续**，而不是像 ZK Controller 一样重新遍历 ZK 节点。

与 ZK 的最大差别：

- ZK Controller 每次 failover 都要重新注册 watcher、读取 ZK 状态；
- KRaft Controller 的元数据在 Raft 日志里，新 Leader 必须以“已有提交状态”为起点；
- KRaft 没有 `/controller` znode，也没有 LeaderAndIsrRequest 这种全量控制广播。

### 6.3 KRaft Broker 启动与恢复

KRaft Broker 必须先追上元数据日志，再启动 LogManager：

```text
Broker 启动
  → 向 Controller 注册
  → 等 controller 确认 metadata 已 caught up
  → 等首次元数据 image 发布
  → LogManager 恢复本地日志
  → ReplicaManager 启动
  → setReadyToUnfence()
  → STARTING → RECOVERY → RUNNING
```

源码：

- 启动时先创建但**不启动** `LogManager`，见 [BrokerServer.scala:172](core/src/main/scala/kafka/server/BrokerServer.scala#L172)；
- 等待 caught up 和首次元数据发布，见 [BrokerServer.scala:469](core/src/main/scala/kafka/server/BrokerServer.scala#L469)；
- 首次元数据发布后才启动 LogManager，见 [BrokerMetadataPublisher.scala:288](core/src/main/scala/kafka/server/metadata/BrokerMetadataPublisher.scala#L288)；
- 等 Controller unfence 后进入 RUNNING，见 [BrokerServer.scala:508](core/src/main/scala/kafka/server/BrokerServer.scala#L508) 和 [BrokerLifecycleManager.scala:486](core/src/main/scala/kafka/server/BrokerLifecycleManager.scala#L486)。

关键源码（节选，[BrokerServer.scala:469](core/src/main/scala/kafka/server/BrokerServer.scala#L469)）：

```scala
// 等 Controller 确认 Broker 已经追上元数据 HWM
FutureUtils.waitWithLogging(logger.underlying, logIdent,
  "the controller to acknowledge that we are caught up",
  lifecycleManager.initialCatchUpFuture, startupDeadline, time)

// 等首次元数据 image 发布，之后才启动 LogManager/ReplicaManager
FutureUtils.waitWithLogging(logger.underlying, logIdent,
  "the initial broker metadata update to be published",
  brokerMetadataPublisher.firstPublishFuture, startupDeadline, time)

// 向 Controller 表示本 Broker 已完成恢复，可以被 unfence
FutureUtils.waitWithLogging(logger.underlying, logIdent,
  "the broker to be unfenced",
  lifecycleManager.setReadyToUnfence(), startupDeadline, time)
```

这和 ZK 模式的关键差异是：**KRaft Broker 不会先启动 `LogManager` 再注册**，而是先拿全当前元数据，再恢复本地日志。源码入口见 [BrokerServer.scala:469](core/src/main/scala/kafka/server/BrokerServer.scala#L469) 和 [BrokerMetadataPublisher.scala:288](core/src/main/scala/kafka/server/metadata/BrokerMetadataPublisher.scala#L288)。

这和 ZK 模式有一个重要区别：

- ZK Broker 可以先恢复本地日志，再注册、等待 Controller 的 LeaderAndIsr；
- KRaft Broker 必须先追上元数据 HWM，才能安全地用当前 Topic/配置启动 LogManager。

### 6.4 KRaft 的分区选主与 unclean 边界

KRaft 的选主由 Controller 写元数据记录完成，基本规则仍是“从 ISR（或 ELR）里选存活副本”，见 [PartitionChangeBuilder.java:263](metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L263)。

但 Kafka 3.7 的 KRaft 有一个必须记住的实现边界：`uncleanLeaderElectionEnabledForTopic()` 固定返回 `false`，源码仍带 TODO：

```java
boolean uncleanLeaderElectionEnabledForTopic(String name) {
    return false; // TODO: support configuring unclean leader election.
}
```

见 [ConfigurationControlManager.java:498](metadata/src/main/java/org/apache/kafka/controller/ConfigurationControlManager.java#L498)。

所以在 3.7：

- ZK 模式可以通过 `unclean.leader.election.enable=true` 走经典 unclean 选主路径；
- KRaft 模式不能把 ZK 的这条经验直接套用；
- KRaft 没有可用 ISR 时，正确动作通常是恢复副本或走灾备，而不是期待一条配置立即强制选主。

### 6.5 KRaft 失去多数派与启动顺序

- Controller Quorum 失去多数派：无法选新 Controller，无法提交新的元数据；
- 已有 Broker 可能继续用缓存元数据服务数据请求，但无法完成新的元数据决策；
- 启动时 Controller 先启动、Broker 后启动，见 [KafkaRaftServer.scala:96](core/src/main/scala/kafka/server/KafkaRaftServer.scala#L96)；
- 合并部署关闭时先关 Broker，再关 Controller，见 [KafkaRaftServer.scala:104](core/src/main/scala/kafka/server/KafkaRaftServer.scala#L104)。

> **口述（约 1 分 30 秒）**：  
> KRaft 是另一套实现，不是 ZK 模式换了个配置。它没有 `/controller` znode，改用 Controller Quorum；Broker 不靠 ZK 临时节点，而靠 BrokerHeartbeat；元数据写在内部 `__cluster_metadata` 日志里，Broker 先追元数据到 HWM，才启动 LogManager。KRaft 3.7 的 unclean 选主实现固定关闭，所以 ZK 模式下的强制选主经验不能直接搬过来。

---

## 7. 客户端：Java 应用如何真正恢复

Broker 端恢复只是一半。另一半是 Java 客户端能否在窗口内重试、重新发现、避免重复。无论元数据后端是 ZK 还是 KRaft，客户端看到的接口都是 Produce/Fetch/Metadata，恢复动作基本相同。

### 7.1 Producer：确认边界与重试

Kafka 3.7 的 Producer 默认值：

| 配置 | 默认值 | 恢复含义 |
|---|---|---|
| `acks` | `all` | 等当前 ISR 收到并满足 minISR 后才确认 |
| `enable.idempotence` | `true` | 同一 Producer 会话内重试去重，保持分区顺序 |
| `retries` | `Integer.MAX_VALUE` | 重试次数不是主要限制 |
| `delivery.timeout.ms` | `120000` | 真正的总超时上限 |
| `max.in.flight.requests.per.connection` | `5` | 幂等模式下最多 5，且仍保序 |

见 [ProducerConfig.java:357](clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L357)、[ProducerConfig.java:442](clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L442)、[ProducerConfig.java:496](clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L496)。

一个容易踩的坑：**显式把 `acks` 改成 `1` 会破坏幂等前提**。如果用户没有显式开启幂等，Kafka 会自动关闭幂等并打日志；如果显式开启幂等又设置 `acks=1`，会抛 `ConfigException`。见 [ProducerConfig.java:536](clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L536)。

推荐的 Java 配置：

```java
Properties props = new Properties();
props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "b1:9092,b2:9092,b3:9092");
props.put(ProducerConfig.ACKS_CONFIG, "all");
props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, "true");
props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, "120000");
// minISR 是 Broker/Topic 配置，不会因为 acks=all 自动变成 2
```

`acks=all` 并不等于“所有副本”：它等于“当前 ISR 全部追平”，再由 `min.insync.replicas` 决定 ISR 太小时是否拒绝写入。

### 7.2 `min.insync.replicas` 才是写入闸门

Broker 在追加前检查：

```scala
val minIsr = effectiveMinIsr(leaderLog)
val inSyncSize = partitionState.isr.size

// ISR 不足，且客户端要求 acks=-1，直接拒绝写入
if (inSyncSize < minIsr && requiredAcks == -1) {
  throw new NotEnoughReplicasException(...)
}
```

见 [Partition.scala:1349](core/src/main/scala/kafka/cluster/Partition.scala#L1349)。

如果写入已经落在 Leader，随后 ISR 缩小导致 minISR 不满足，延迟 Produce 可能返回 `NOT_ENOUGH_REPLICAS_AFTER_APPEND`；此时消息可能已经写入，非幂等 Producer 重试就可能重复。见 [Partition.scala:1087](core/src/main/scala/kafka/cluster/Partition.scala#L1087)。

`min.insync.replicas` 默认是 1，见 [LogConfig.java:174](storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L174)。所以：

```text
RF=3 + acks=all + minISR=1
```

在“只剩 Leader 一个 ISR”时仍可能接受写入，单 Broker 再故障就会丢数据。对多数业务，建议至少：

```properties
replication.factor=3
min.insync.replicas=2
acks=all
enable.idempotence=true
```

另外，`minISR` 配得比 RF 还大不会被配置校验拒绝，运行时会被 clamp 到副本数，见 [Partition.scala:369](core/src/main/scala/kafka/cluster/Partition.scala#L369)。不要用错误配置制造“看起来安全”的假象。

### 7.3 Consumer：重平衡与位点恢复

Consumer 恢复涉及两个独立机制：

- **心跳线程**：发现 Coordinator 失联、会话超时；
- **应用 `poll()` 线程**：加入组、触发 rebalance、拉取消息。

经典协议下，心跳独立运行；如果应用处理消息太久，超过 `max.poll.interval.ms`，会被主动踢出组。见 [AbstractCoordinator.java:1503](clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1503)。Kafka 3.7 默认 `session.timeout.ms=45000`，见 [ConsumerConfig.java:405](clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L405)。

对 Java 工程师最重要的几件事：

1. `poll()` 不要被长时间业务处理阻塞；需要异步处理时，控制每次 `max.poll.records`。
2. 位点提交发生在业务处理之后，崩溃恢复后才不会丢失已处理消息。
3. Consumer 自动提交不等于“消费成功”，只代表“客户端认为可以提交”。
4. 重平衡后分区可能换人，消费位点、幂等、去重必须由业务兜底。
5. `__consumer_offsets` 的 Leader 所在 Broker 故障时，GroupCoordinator 也会受影响，重平衡可能变慢，这不是 ZK watcher 故障。

Fetch 错误恢复也不是“全部透明”：`NOT_LEADER_OR_FOLLOWER` 会刷新元数据；`OFFSET_OUT_OF_RANGE` 会按 `auto.offset.reset` 重置，默认 `latest` 可能直接跳过数据，见 [FetchCollector.java:313](clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java#L313)。

### 7.4 幂等、事务与 exactly-once

- `enable.idempotence=true`：解决 **Producer 重试导致的重复**；
- `transactional.id` + 事务：解决 **跨分区写入的原子可见性**；
- 业务侧消费—处理—生产：还需要把消费位点与业务状态放进同一事务，或做幂等表，才能谈端到端 exactly-once。

“Kafka 默认开启幂等”不等于“业务天然不重复”。故障恢复时，Consumer 仍可能重复消费，Producer 回调也可能失败后由业务重试。

> **口述（约 1 分钟）**：  
> 客户端不关心 Controller 是 ZK 还是 KRaft，它只认 Metadata 里的新 Leader。Producer 在 delivery.timeout.ms 内重试，但重试是否安全取决于 acks、minISR 和幂等；Consumer 会刷新元数据、重新加入组，但业务仍要保证重复消费安全。记住一句：acks=all 是确认边界，minISR 是写入闸门；本示例的闸门是 3。

---

## 8. 边界：RTO、RPO 与自动恢复不了的情况

### 8.1 故障模型矩阵：ZK 模式

| 故障 | Kafka 能否自动恢复 | 恢复前提 | 主要风险 |
|---|---|---|---|
| 单个 Follower 崩溃 | 能 | ZK 有 Controller，Leader 正常 | ISR 收缩，副本数下降 |
| 单个 Leader 崩溃 | 能 | 剩余 ISR 至少 1 个，Controller 能写 ZK | 短暂不可用；ISR 不足时写入被拒绝 |
| Active Controller 崩溃 | 能 | ZK 有多数派，其他 Broker 能竞选 | 元数据变更短时暂停 |
| Controller 所在 Broker 同时崩溃 | 能 | ZK 有多数派，其他 Broker 可接任 | 数据副本和控制面同时受损 |
| ZK 少数派故障 | 通常能 | 剩余 ZK 多数派 | Ensemble 性能和延迟可能抖动 |
| ZK 失去多数派 | 不能 | 人工恢复 ZK Quorum | 不能选 Controller、不能改元数据、不能切主 |
| 整个 Kafka 集群进程重启 | 能 | ZK 元数据完整、Broker 数据目录完整 | 启动时间长；需按顺序恢复 |
| 所有副本所在磁盘损坏 | 不能 | 外部备份 / 跨集群复制 / 业务重放 | 数据永久丢失 |
| 网络分区而非进程退出 | 有窗口地恢复 | ZK 会话超时、Controller epoch、Leader epoch | 旧 Leader/旧 Controller 可能短暂误判 |

### 8.2 RTO 不是固定 18 秒

`zookeeper.session.timeout.ms=18000` 只是 Broker 与 ZK 会话的默认值，不是总恢复时间。完整 RTO 还包括：

```text
ZK 会话超时 / 检测
  + ZK 通知 Controller
  + Controller 处理 broker change
  + 选主并写 ZK
  + 给 Broker 下发 LeaderAndIsr / UpdateMetadata
  + 客户端刷新元数据并重试成功
```

因此：

- 单 Broker 故障通常是**秒级到几十秒**；
- Controller 故障还取决于其他 Broker 的竞选和 ZK 写入延迟；
- 整个集群重启取决于 ZK 恢复、日志量、磁盘吞吐和副本追赶，通常是**分钟级**；
- 所有副本损坏则不适用“自动恢复”，只能走灾备。

### 8.3 RPO 不是由 Kafka 单方面保证

| 配置 | 单 Leader 崩溃时的 RPO | 说明 |
|---|---|---|
| `acks=0` | 可能丢失未确认数据 | Producer 不等待 Broker 确认 |
| `acks=1` | 可能丢失 Leader 尚未复制的数据 | Leader 确认即返回 |
| `acks=all` + `minISR=1` | 仍可能丢 | ISR 可能只剩 Leader |
| `acks=all` + `minISR=2` + RF=3 | 在“单 Broker 故障 + 其余副本可恢复”模型下，已确认消息不应丢 | 需要至少 2 个 ISR 才接受写入 |
| `unclean.leader.election.enable=true` | 选到落后副本时可能丢已提交数据 | 用耐久性换可用性 |
| 事务 + `read_committed` | 可见性更严格 | 解决跨分区原子可见，不等于跨系统 exactly-once |

还有一个物理边界：Kafka 默认不是逐条 `fsync`，见 [LogConfig.java:167](storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L167)。`acks=all` 保证的是“多个副本的 Kafka 进程确认”，不是“多个磁盘介质已完成持久化”。整机断电、云盘故障、文件系统损坏，要靠机架隔离、跨 AZ、跨集群复制和备份。

> **口述（约 50 秒）**：  
> 不要把 18 秒当成 RTO。那只是 ZK 会话超时的默认基线，后面还有 Controller 处理、选 ZK 写入、Broker 收请求、客户端重试。RPO 也不是 Kafka 单独保证的，RF、ISR、minISR、acks 和 unclean 配置共同决定。故障模型不同，答案完全不同。

---

## 9. 实战示例

以 **5 台 Kafka Broker + 5 台 ZooKeeper** 为例，Topic `orders` 使用 **RF=5、minISR=3、acks=all**。这个例子回答两个问题：最多坏几台，以及坏到什么程度时写入会被拒绝。

### 9.1 拓扑与配置假设

```mermaid
flowchart LR
    subgraph K["Kafka 集群：5 Broker"]
        B1["B1<br/>P0 Leader"]
        B2["B2<br/>P0 Replica"]
        B3["B3<br/>P0 Replica<br/>Active Controller"]
        B4["B4<br/>P0 Replica"]
        B5["B5<br/>P0 Replica"]
    end

    subgraph Z["ZooKeeper：5 节点"]
        ZQ["Z1 / Z2 / Z3 / Z4 / Z5<br/>Quorum = 3"]
    end

    B1 -.->|"ZK session"| ZQ
    B2 -.->|"ZK session"| ZQ
    B3 -.->|"/controller + ZK session"| ZQ
    B4 -.->|"ZK session"| ZQ
    B5 -.->|"ZK session"| ZQ
```

示例假设：

- 10 个进程/主机相互独立；如果 ZK 和 Kafka 混部，要按实际故障域重新计算；
- 5 个 ZK 节点组成一个 Ensemble，任意 3 个存活即可形成多数派；
- 5 个 Broker 都可以竞选 Controller，但同一时刻只有 1 个 active Controller；
- 分区 `P0` 的副本是 `[B1, B2, B3, B4, B5]`，初始 ISR 也是这 5 个；
- 示例中 `B1` 是 `P0` 的 Leader，`B3` 是 active Controller；
- `unclean.leader.election.enable=false`，正常重启开启 controlled shutdown。

```properties
# Kafka Broker：连接 5 节点 ZK
zookeeper.connect=zk1:2181,zk2:2181,zk3:2181,zk4:2181,zk5:2181/kafka

# Producer
acks=all
enable.idempotence=true
delivery.timeout.ms=120000

# Topic orders
replication.factor=5
min.insync.replicas=3
unclean.leader.election.enable=false
```

> 这里把 Producer 和 Topic 的关键值放在一起便于阅读；`replication.factor` 不是 `server.properties` 的 Broker 配置键，实际创建 Topic 时使用下面的参数或 Topic Config。

Topic 创建命令对应：

```bash
kafka-topics.sh --bootstrap-server b1:9092 \
  --create --topic orders --partitions 10 \
  --replication-factor 5 \
  --config min.insync.replicas=3
```

### 9.2 先算清楚三个“3”

| 门槛 | 数值 | 含义 |
|---|---|---|
| ZK Quorum | 3/5 | 任意 3 个 ZK 存活才能选 Controller、改元数据 |
| Kafka 写入最小 ISR | 3/5 | ISR 少于 3 时，`acks=all` 写入被拒绝 |
| Controller 数量 | 1/5 | 5 个 Broker 都可能竞选，但同时只有 1 个 active |

所以两套系统各自都能承受 **2 个节点故障**：

- 任意 2 台 ZK 故障，ZK 仍有 3/5，Kafka 控制面正常；
- 任意 2 台 Kafka 故障，理论上仍有 3 个副本可以组成 ISR，写入可以继续；
- 任意 1 台 Kafka + 1 台 ZK 故障（独立主机），两边都还剩 3 个，仍可用。

但不能说“任意 3 台都安全”：

- 3 台 Kafka 故障，只剩 2 个副本，低于 minISR=3，写入闸门关闭；
- 3 台 ZK 故障，只剩 2/5，没有 ZK 多数派，控制面冻结；
- 如果 5 台 Kafka 和 5 台 ZK 混部在 5 台机器上，1 台机器故障会同时损失 1 个 Kafka 和 1 个 ZK，任何 3 台机器故障都会同时打穿两个系统，必须按真实故障域重新计算。

### 9.3 `acks=all` 到底等几个副本

这里有一个非常容易讲错的点：

```text
ISR = 5 时，acks=all 等 5 个副本，不是只等 minISR=3 个
ISR = 4 时，acks=all 等 4 个副本
ISR = 3 时，acks=all 等 3 个副本
```

`min.insync.replicas=3` 是**接受写入的最低 ISR 门槛**，不是固定确认副本数。`acks=all` 等待的是当前 ISR；只有 ISR 小于 3 时，Broker 才会在追加前拒绝写入：

```scala
val minIsr = effectiveMinIsr(leaderLog)
val inSyncSize = partitionState.isr.size

if (inSyncSize < minIsr && requiredAcks == -1) {
  throw new NotEnoughReplicasException(...)
}
```

见 [Partition.scala:1349](core/src/main/scala/kafka/cluster/Partition.scala#L1349)。而 `acks=all` 的延迟确认条件，是当前 ISR 都追到 required offset；源码（节选，[Partition.scala:1087](core/src/main/scala/kafka/cluster/Partition.scala#L1087)）：

```scala
val minIsr = effectiveMinIsr(leaderLog)
val curMaximalIsr = partitionState.maximalIsr
if (leaderLog.highWatermark >= requiredOffset) {
  // HW 已到目标 offset，再检查当前有效 ISR 是否仍满足 minISR
  if (minIsr <= curMaximalIsr.size)
    (true, Errors.NONE)
  else
    (true, Errors.NOT_ENOUGH_REPLICAS_AFTER_APPEND)
} else {
  (false, Errors.NONE)
}
```

注意第二个分支：数据可能已经追加到 Leader，但 ISR 在等待期间缩小，客户端会收到 `NOT_ENOUGH_REPLICAS_AFTER_APPEND`；这就是为什么默认幂等 Producer 很重要。

### 9.4 单 Leader 故障的详细时间线（B1 崩溃）

| 时刻 | 发生什么 | 结果 |
|---|---|---|
| T+0 | `B1` 进程崩溃，TCP 断开 | `P0` 暂时不可写 |
| T+0~18s | `B1` 的 ZK 会话停止续约；实际超时受 ZK 协商值影响 | `/brokers/ids/B1` 临时节点被删除 |
| 检测后 | Controller `B3` 的 broker children watch 触发 | 从 ZK 重新读取 broker 列表，发现 B1 dead |
| 选主 | `P0` 当前 Leader B1 不可用，Controller 按 AR 顺序从 ISR 选 B2 | Leader=B2，ISR 从 5 收缩为 `[B2,B3,B4,B5]` |
| 通知 | 结果写回 ZK；Controller 给 B2 发 `LeaderAndIsrRequest`，并向所有存活 Broker 广播 `UpdateMetadataRequest` | B2 成为新 Leader |
| 客户端 | Producer 收到网络错误或 `NOT_LEADER_OR_FOLLOWER` | 刷新 Metadata，重试到 B2 |
| 恢复写入 | ISR=4，4 ≥ minISR=3 | `acks=all` 等 B2/B3/B4/B5 四个副本确认后返回成功 |
| B1 重启 | 恢复本地日志 → 注册临时节点 → 以 Follower 从 B2 拉取 | 截断分叉，追上 HW 后重新加入 ISR，ISR 回到 5 |

这就是前面说的 ZK 数据面恢复流水线，只是换成了具体数字。`acks=all` 在这里等 4 个副本，而不是“等 3 个就够了”。

### 9.5 故障组合对照表

以下假设 5 个副本初始都在 ISR，且故障是进程/机器故障而非磁盘永久损坏。

| 故障组合 | ZK 控制面 | `P0` 状态 | `acks=all` 写入 | 结论 |
|---|---|---|---|---|
| `B1`（Leader）故障 | 5/5 正常 | B2 当选，ISR=4 | 可写，等 4 个 ISR | 单 Broker 故障，自动恢复 |
| `B1、B2` 故障 | 5/5 正常 | B3 当选，ISR=3 | 可写，等 3 个 ISR | 2 台 Kafka 故障，写入余量刚好用尽 |
| `B1、B2、B3` 故障 | 5/5 正常，Controller 换人 | 若 B4/B5 仍在 ISR：B4 当选，ISR=2；否则可能无 Leader | **拒绝**，`NOT_ENOUGH_REPLICAS` | 3 台 Kafka 故障，写不可用；读可到旧 HW |
| Active Controller `B3` 单独故障 | 5/5 正常，其他 Broker 竞选 | B1 仍是 `P0` Leader，ISR=4 | 可写 | 控制面恢复；B3 上的副本同时离线 |
| 任意 2 台 ZK 故障 | 仍有 3/5 Quorum | 不受影响 | 可写 | ZK 仍有多数派 |
| 任意 3 台 ZK 故障 | 2/5，无 Quorum | Controller 不能改元数据 | 已有 Leader 可能短时服务，但无法自动切主 | 控制面冻结 |
| 2 台 Kafka + 2 台 ZK 故障 | 3/5 Quorum | 3 个 Kafka 副本，ISR=3 | 可写 | 假设两套系统主机独立，仍可工作 |
| 整个集群断电后重启 | 先恢复 ZK 3/5 Quorum | Broker 恢复日志、注册、重新选主 | 至少形成 3 个健康 ISR 后才恢复 | 启动时间取决于日志和 ZK 恢复 |

关于 3 台 Kafka 故障这一行：

- 如果存活的两个副本原本都在 ISR，Controller 仍可能选出一个 Leader，但 ISR=2 小于 minISR=3，`acks=all` 在追加前直接拒绝；
- 即使 Leader 还存在，`maybeIncrementLeaderHW()` 在 `isUnderMinIsr` 时不会推进 HW，见 [Partition.scala:1150](core/src/main/scala/kafka/cluster/Partition.scala#L1150)，所以新写入不会变成“可消费的已提交数据”；
- 如果存活副本不在当前 ISR，且 `unclean.leader.election.enable=false`，Controller 不会强行从 ISR 外选 Leader，分区保持无 Leader，直到副本回来。

### 9.6 故障场景时序图

> 图中展示的是逻辑顺序，ZK 会话超时和 Controller 处理时间受实际环境影响。10 分钟分享建议只展开场景 A、场景 C 和 ZK Quorum 三张，其余作为备查。

#### 9.6.1 场景 A：B1（Leader）崩溃，1 台 Kafka 故障

```mermaid
sequenceDiagram
    autonumber
    participant P as Java Producer
    participant B1 as B1 P0 Leader
    participant ZK as ZooKeeper Ensemble
    participant C as B3 Controller
    participant B2 as B2 New Leader
    participant F as B4 B5 Followers

    Note over B1: 进程崩溃，无法继续续约 ZK Session
    ZK->>ZK: 会话超时，删除 /brokers/ids/B1
    ZK-->>C: /brokers/ids children watch 触发
    C->>ZK: 读取当前存活 Broker 列表
    C->>C: 识别 B1 dead，P0 进入 OfflinePartition
    C->>C: ISR 5→4，按 AR 顺序选 B2
    C->>ZK: CAS 写入 P0 的 Leader/ISR
    ZK-->>C: 写入成功
    C->>B2: LeaderAndIsrRequest（become leader）
    C->>F: LeaderAndIsrRequest（become follower）
    C->>B2: UpdateMetadataRequest
    C->>F: UpdateMetadataRequest
    P->>B1: Produce（连接失败）
    P->>B2: 刷新 Metadata 后重试
    B2-->>P: acks=all 成功（等待 B2/B3/B4/B5 四个 ISR）
    Note over B2,F: B1 恢复后先以 Follower 拉取，截断分叉，追上 HW 后重新加入 ISR
```

关键点：分区选主是 `live ∩ ISR`，不是 Raft；写入确认等待当前 ISR，见 [PartitionStateMachine.scala:532](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L532) 和 [Partition.scala:1087](core/src/main/scala/kafka/cluster/Partition.scala#L1087)。

#### 9.6.2 场景 B：B1、B2 崩溃，2 台 Kafka 故障但还能写

```mermaid
sequenceDiagram
    autonumber
    participant P as Java Producer
    participant B1 as B1 P0 Leader
    participant B2 as B2 P0 Follower
    participant ZK as ZooKeeper Ensemble
    participant B3 as B3 Controller P0 Leader
    participant B4 as B4 Follower
    participant B5 as B5 Follower

    Note over B1,B2: B1、B2 故障
    ZK->>ZK: 两个临时节点会话超时删除
    ZK-->>B3: broker children watch 触发
    B3->>ZK: 读取存活 Broker 列表
    B3->>B3: 确认 B1/B2 dead，P0 的 ISR 收缩为 3
    B3->>B3: B3 成为 P0 新 Leader，同时仍是 active Controller
    B3->>ZK: CAS 写入 P0 的 Leader/ISR
    ZK-->>B3: 写入成功
    B3->>B4: LeaderAndIsrRequest（become follower）
    B3->>B5: LeaderAndIsrRequest（become follower）
    P->>B3: Produce 重试
    B3-->>P: acks=all 成功（等待 B3/B4/B5 三个 ISR）
    Note over B3: 写入余量刚好用尽；再坏 1 台 Broker，minISR 闸门关闭
```

#### 9.6.3 场景 C：B1、B2、B3 崩溃，3 台 Kafka 故障，写入被 minISR 拒绝

```mermaid
sequenceDiagram
    autonumber
    participant P as Java Producer
    participant B1 as B1 Down
    participant B2 as B2 Down
    participant B3 as B3 Down Controller
    participant ZK as ZooKeeper Ensemble
    participant B4 as B4 New Leader
    participant B5 as B5 New Controller

    Note over B1,B3: B1、B2、B3 故障；B3 是原 Active Controller
    ZK->>ZK: 三个临时节点删除，/controller 消失
    ZK-->>B5: controller watch 触发
    B5->>ZK: 创建 /controller 并递增 controller epoch
    B5->>ZK: 读取 Broker/Topic/ISR
    B5->>B5: 确认 B1/B2/B3 dead
    B5->>B5: 存活 ISR 为 B4/B5，示意选 B4 为 P0 Leader
    B5->>ZK: CAS 写入 P0 Leader/ISR（ISR=2）
    ZK-->>B5: 写入成功
    B5->>B4: LeaderAndIsrRequest（become leader）
    P->>B4: Produce（acks=all）
    B4->>B4: ISR=2 小于 minISR=3，追加前拒绝
    B4-->>P: NOT_ENOUGH_REPLICAS
    Note over B4: HW 不再推进；已有消息仍可读到旧 HW
    Note over P: 重试到 delivery.timeout.ms 仍失败，应用收到异常
```

关键点：`acks=all` 在追加前检查 ISR 是否满足 minISR，见 [Partition.scala:1349](core/src/main/scala/kafka/cluster/Partition.scala#L1349)；即使 Leader 还在，under-min-ISR 时 HW 也不会推进，见 [Partition.scala:1150](core/src/main/scala/kafka/cluster/Partition.scala#L1150)。

如果 B4/B5 不在当前 ISR，则不会出现“B4 当选”的画面；在 `unclean=false` 下，分区保持无 Leader，直到至少一个 ISR 副本恢复。

#### 9.6.4 场景 D：Active Controller B3 单独崩溃，分区 Leader 不变

```mermaid
sequenceDiagram
    autonumber
    participant P as Java Producer
    participant B1 as B1 P0 Leader
    participant B3 as B3 Old Controller
    participant ZK as ZooKeeper Ensemble
    participant B4 as B4 New Controller
    participant B5 as B5 Follower

    Note over B3: Active Controller 崩溃
    ZK->>ZK: /controller 和 /brokers/ids/B3 过期删除
    ZK-->>B4: controller watch 触发
    B4->>ZK: 创建 /controller 并递增 controller epoch
    B4->>ZK: 重新读取 Broker/Topic/ISR
    B4->>B4: B3 的副本离线；P0 Leader B1 仍有效，ISR 5→4
    B4->>B1: UpdateMetadataRequest
    B4->>B5: UpdateMetadataRequest
    P->>B1: Produce
    B1-->>P: acks=all 成功（等待 4 个 ISR）
    Note over B4: Controller failover 不会自动重选所有分区 Leader
```

关键点：Controller 由 Broker 兼任，Controller 故障同时意味着它上面的数据副本故障；但其余分区的 Leader 不必全部重选。Controller 选举与 epoch 见 [KafkaZkClient.scala:118](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L118) 和 [KafkaController.scala:1547](core/src/main/scala/kafka/controller/KafkaController.scala#L1547)。

#### 9.6.5 场景 E：ZK 2 台故障仍可用，3 台故障控制面冻结

```mermaid
sequenceDiagram
    autonumber
    participant P as Java Producer
    participant B1 as B1 P0 Leader
    participant C as B3 Active Controller
    participant ZK as ZooKeeper Ensemble

    Note over ZK: 先故障 2 台，剩 Z1/Z2/Z3 共 3/5
    C->>ZK: 写入 /controller_epoch 和分区状态
    ZK-->>C: Quorum OK
    P->>B1: Produce
    B1-->>P: acks=all 正常，控制面持续工作
    Note over ZK: 再故障 1 台，剩 2/5，无 Quorum
    C->>ZK: 写入新的元数据
    ZK-->>C: 写失败 / ZK Session 失效
    Note over C: 不能选 Controller、不能切主、不能改 ISR
    P->>B1: 已有 Leader 可能短时继续服务
    Note over B1: 再来一次 Broker 故障，无法自动完成切主
```

`2 台 Kafka + 2 台 ZK 故障`的组合场景不需要新机制：Kafka 侧等价于场景 B（剩 3 个 ISR），ZK 侧等价于本场景前半段（剩 3/5 Quorum）；只要两套系统的主机相互独立，写入和控制面都能继续。

#### 9.6.6 场景 F：整个集群断电后重启

```mermaid
sequenceDiagram
    autonumber
    participant O as Operator
    participant ZK as ZooKeeper Ensemble
    participant B1 as B1 Broker
    participant B3 as B3 Broker
    participant B5 as B5 Broker
    participant P as Java Producer

    O->>ZK: 启动至少 3 台 ZK，形成 3/5 Quorum
    O->>B1: 启动 Broker
    B1->>ZK: 读取 Topic 和动态配置
    B1->>B1: LogManager 恢复本地分区日志
    B1->>ZK: 注册 /brokers/ids/B1 临时节点
    O->>B3: 启动 Broker
    B3->>ZK: 恢复日志并注册临时节点
    B3->>ZK: 竞争 /controller，创建临时节点并递增 epoch
    ZK-->>B3: B3 成为 Active Controller
    B3->>ZK: 读取全量 Broker/Topic/ISR
    B3->>B1: UpdateMetadataRequest / LeaderAndIsrRequest
    O->>B5: 启动 Broker
    B5->>ZK: 恢复日志并注册临时节点
    B3->>B5: UpdateMetadataRequest / LeaderAndIsrRequest
    P->>B1: 获取 Metadata 后 Produce
    B1-->>P: 至少 3 个健康 ISR 后，acks=all 成功
    Note over B1,B5: B2、B4 同理；全部 5 台恢复后，副本冗余回到 2 台故障容忍
```

关键点：ZK Quorum 先恢复，Broker 才能稳定读取元数据、恢复日志、注册；Broker 恢复本地日志发生在注册之前，见 [KafkaServer.scala:318](core/src/main/scala/kafka/server/KafkaServer.scala#L318) 和 [KafkaServer.scala:404](core/src/main/scala/kafka/server/KafkaServer.scala#L404)。

在“进程崩溃、最终能重启、磁盘不损坏”的模型下：

- 1~2 台 Kafka 故障：已确认消息在至少 3 个 ISR 副本上有副本；通常不会因为这次故障而丢失；
- 3 台 Kafka 故障：写入停止；如果没有 `unclean`，Kafka 不会拿落后副本强行提供服务；
- 如果 3 台故障 Broker 永久损坏，而且故障前 ISR 恰好只有这 3 个副本，最近一批确认数据的副本可能一起消失；这时候需要从其他副本、备份或上游重放恢复；
- ZK 的 3/5 Quorum 也是一样：2 台 ZK 故障可以继续，3 台 ZK 永久损坏可能连元数据都恢复不出完整状态，需要 ZK 备份。

所以这个示例最准确的结论不是“坏 2 台没问题、坏 3 台有问题”这么简单，而是：

```text
ZK：5 台容忍 2 台故障（Quorum=3）
Kafka 写：5 副本、minISR=3，容忍 2 台 Broker 故障
Controller：不是额外节点；它运行在某台 Broker 上，Controller 故障也占用这 2 台 Kafka 故障预算
任意 3 台 Kafka 或 3 台 ZK 故障：对应的可用性门槛被击穿
```

### 9.7 RPO 和 `unclean` 的边界

在“进程崩溃、最终能重启、磁盘不损坏”的模型下：

- 1~2 台 Kafka 故障：已确认消息在至少 3 个 ISR 副本上有副本；通常不会因为这次故障而丢失；
- 3 台 Kafka 故障：写入停止；如果没有 `unclean`，Kafka 不会拿落后副本强行提供服务；
- 如果 3 台故障 Broker 永久损坏，而且故障前 ISR 恰好只有这 3 个副本，最近一批确认数据的副本可能一起消失；这时候需要从其他副本、备份或上游重放恢复；
- ZK 的 3/5 Quorum 也是一样：2 台 ZK 故障可以继续，3 台 ZK 永久损坏可能连元数据都恢复不出完整状态，需要 ZK 备份。

所以这个示例最准确的结论不是“坏 2 台没问题、坏 3 台有问题”这么简单，而是：

```text
ZK：5 台容忍 2 台故障（Quorum=3）
Kafka 写：5 副本、minISR=3，容忍 2 台 Broker 故障
Controller：不是额外节点；它运行在某台 Broker 上，Controller 故障也占用这 2 台 Kafka 故障预算
任意 3 台 Kafka 或 3 台 ZK 故障：对应的可用性门槛被击穿
```

### 9.8 这个配置的取舍

| 维度 | RF=5、minISR=3 |
|---|---|
| 存储成本 | 约 5 份消息数据 |
| 复制流量 | Leader 向 4 个 Follower 复制 |
| 写入延迟 | `acks=all` 要等当前 ISR；ISR=5 时要等 5 个确认 |
| Broker 故障容忍 | 2 台（剩余 ISR 仍 ≥ 3） |
| 第 3 台 Broker 故障 | 写入拒绝，读取保留；不会自动 unclean |
| 适用场景 | 对可用性和耐久性要求高，且能承担 5 副本成本 |
| 不适合 | 磁盘/网络预算紧、写入延迟敏感、只需要容忍 1 台故障 |

如果希望 5 台 Kafka 能容忍 3 台 Broker 故障且仍接受写入，只能把 minISR 降到 2，但这意味着确认写入的副本数也降低，RPO 保障随之下降。要同时保持 minISR=3 和容忍 3 台故障，需要至少 6 个副本/6 台 Broker。

> **口述（约 1 分 50 秒）**：  
> 这个例子里 ZK 的 5 台和 Kafka 的 5 台是两套独立的多数派。ZK 任意坏 2 台还能选 Controller；Kafka 的 RF=5、minISR=3 也允许坏 2 台 Broker，因为还剩 3 个 ISR。注意 acks=all 不是只等 3 个，ISR=5 时等 5 个，ISR 降到 3 时才等 3 个。坏 3 台 Kafka，写入会被 minISR 拒绝；坏 3 台 ZK，控制面没有 Quorum。所以这套配置的故障预算是每套系统 2 台，Controller 不是额外的一台。

---

## 10. 生产检查清单

### 10.1 ZooKeeper 与 Controller

- [ ] ZK Ensemble 使用 3 或 5 个节点，跨机架/可用区；
- [ ] ZK 的 `dataDir` / `dataLogDir` 使用可靠磁盘，不与 Kafka 日志共用高 IO 盘；
- [ ] 所有 Broker 配置相同的 `zookeeper.connect`，建议带 chroot；
- [ ] `zookeeper.session.timeout.ms` 与 ZK Server 的 `minSessionTimeout` / `maxSessionTimeout` 对齐；
- [ ] Broker JVM 的 Full GC 停顿明显小于 ZK 会话超时，否则会反复“假死下线”；
- [ ] Controller 候选 Broker 的稳定性、网络和磁盘优于普通 Broker；
- [ ] 监控 `ActiveControllerCount` 总和为 1；
- [ ] 监控 ZK 连接数、请求延迟、Outstanding Requests、磁盘和快照时间。

### 10.2 Broker / Topic

- [ ] Broker 至少 3 个；关键 Topic `replication.factor>=3`（本示例为 5）；
- [ ] 关键 Topic `min.insync.replicas>=2`（本示例为 3）；
- [ ] `unclean.leader.election.enable` 默认保持 `false`；需要可用性优先时单独评审；
- [ ] 正常重启开启 `controlled.shutdown.enable`（默认 true），并预留 `controlled.shutdown.max.retries` 的时间；
- [ ] 滚动重启一次只动一个 Broker，并先确认 ISR 恢复；
- [ ] `log.dirs` 容量和 IOPS 有余量，避免日志恢复阶段磁盘成为瓶颈；
- [ ] 不把全部副本放在同一机架/可用区。

### 10.3 Producer / Consumer

- [ ] 关键 Producer：`acks=all`、`enable.idempotence=true`；
- [ ] `delivery.timeout.ms` 与业务超时、重试策略对齐；
- [ ] 业务回调具备幂等键，处理 `NOT_ENOUGH_REPLICAS_AFTER_APPEND` 的不确定结果；
- [ ] 不为了提高吞吐随意把 `acks` 调成 1；
- [ ] 明确事务边界，不把“幂等”误当成“exactly-once”；
- [ ] Consumer 处理完成后再提交位点；
- [ ] 控制 `max.poll.records` 与单条处理时间，避免 `max.poll.interval.ms` 超时；
- [ ] 处理重平衡回调，及时释放资源；
- [ ] 对重复消费、乱序、位点回退做幂等。

### 10.4 监控指标

| 指标 | 说明 |
|---|---|
| `ActiveControllerCount` | 所有 Broker 求和应恰好为 1 |
| `OfflinePartitionsCount` | 有分区无 Leader，数据面不可用 |
| `UnderReplicatedPartitions` | 有副本未追上 Leader，持续大于 0 要告警 |
| `UnderMinIsrPartitionCount` | ISR 小于 minISR，写入可能被拒绝 |
| `IsrShrinksPerSec` / `IsrExpandsPerSec` | ISR 抖动，常见于 GC、网络、磁盘慢 |
| Produce/Fetch 错误率 | 区分 `NotLeaderOrFollower`、`NotEnoughReplicas`、`RequestTimedOut` |
| ZK `OutstandingRequests` / 延迟 | Controller 和 Broker 注册都依赖 ZK |
| `LogFlushRateAndTimeMs` / 磁盘延迟 | 判断非 clean shutdown 后的恢复瓶颈 |

### 10.5 故障现场动作

1. **先分层**：ZK 是否有多数派？是否有 active Controller？分区是否有 Leader？
2. **不要急着重启全部节点**：保留现场，先确认副本和 ZK 状态。
3. **不要删除 ZK 数据目录、Kafka 数据目录或 `/controller_epoch`**。
4. **不要盲目打开 unclean**：它可能造成已提交数据丢失，只在明确接受 RPO 时使用。
5. **恢复顺序**：ZK Quorum → Controller → Broker 注册 → 元数据下发 → 分区 Leader → 业务恢复。
6. **恢复后检查**：URP、UnderMinISR、ISR 抖动、Controller epoch、Consumer lag、重复消息。

---

## 11. 一页总结

```text
ZooKeeper 模式：
  ZK 保存控制面元数据，Broker 用临时节点证明存活
  Controller 是某个 Broker，靠 /controller 临时节点选举
  Broker 崩溃 → ZK session 超时 → Controller watch → ISR 选主
  选主结果写 ZK → LeaderAndIsrRequest → UpdateMetadataRequest → 客户端重试
  Broker 重启 → 本地日志恢复 → 注册 → Follower 拉取 → 截断分叉 → 重新进 ISR

KRaft 模式：
  Controller 是 Raft Quorum，元数据在 __cluster_metadata
  Broker heartbeat 代替 ZK 临时节点
  Broker 先追元数据 HWM，再启动 LogManager
  Kafka 3.7 的 KRaft unclean 实现固定关闭

共同点：
  acks=all 是确认边界，minISR 是写入闸门
  Kafka 副本不防“所有副本一起坏”
  Java 业务必须自己做重试、幂等和位点幂等

5 Broker + 5 ZK + RF=5 + minISR=3：
  ZK 坏 2 台仍可；坏 3 台控制面冻结
  Kafka 坏 2 台仍可写；坏 3 台写入被 minISR 拒绝
  Controller 不是额外节点，算在 Kafka 故障预算里
```

三句话收尾：

1. **ZooKeeper 模式恢复的核心是“ZK 临时节点 + Controller watch + ISR 选主”。**
2. **KRaft 不是 ZK 模式的补丁，而是另一套控制面实现，必须单独排障。**
3. **Kafka 自动恢复的是故障模型内的可用性；RPO 要靠副本、acks、minISR 和灾备共同保证。**

---

## 附录 A：源码地图

### ZooKeeper / Controller

| 主题 | 源码 |
|---|---|
| Broker 在 ZK 注册临时节点 | [KafkaZkClient.scala:104](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L104) |
| Broker 临时节点路径 | [ZkData.scala:147](core/src/main/scala/kafka/zk/ZkData.scala#L147) |
| Controller 创建临时 `/controller` 并递增 epoch | [KafkaZkClient.scala:118](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L118) |
| `/controller` 的 EPHEMERAL 创建 | [KafkaZkClient.scala:154](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L154) |
| `/controller` / `/controller_epoch` 路径 | [ZkData.scala:58](core/src/main/scala/kafka/zk/ZkData.scala#L58)、[ZkData.scala:85](core/src/main/scala/kafka/zk/ZkData.scala#L85) |
| Controller 选举入口 | [KafkaController.scala:1547](core/src/main/scala/kafka/controller/KafkaController.scala#L1547) |
| Controller failover | [KafkaController.scala:285](core/src/main/scala/kafka/controller/KafkaController.scala#L285) |
| Controller 重建 Broker/Topic/ISR 缓存 | [KafkaController.scala:951](core/src/main/scala/kafka/controller/KafkaController.scala#L951) |
| Broker 子节点 watch | [KafkaController.scala:2674](core/src/main/scala/kafka/controller/KafkaController.scala#L2674) |
| Broker 变更处理 | [KafkaController.scala:1610](core/src/main/scala/kafka/controller/KafkaController.scala#L1610) |
| Broker 失效处理 | [KafkaController.scala:635](core/src/main/scala/kafka/controller/KafkaController.scala#L635) |
| 离线副本/ISR 收缩 | [KafkaController.scala:664](core/src/main/scala/kafka/controller/KafkaController.scala#L664)、[ReplicaStateMachine.scala:220](core/src/main/scala/kafka/controller/ReplicaStateMachine.scala#L220) |
| Broker 重新上线处理 | [KafkaController.scala:572](core/src/main/scala/kafka/controller/KafkaController.scala#L572) |
| ZK 分区选主算法 | [PartitionStateMachine.scala:532](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L532) |
| 选主结果写 ZK 并构造请求 | [PartitionStateMachine.scala:437](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L437) |
| Controller 发送 LeaderAndIsr | [ControllerChannelManager.scala:514](core/src/main/scala/kafka/controller/ControllerChannelManager.scala#L514) |
| Controller 请求派发顺序 | [ControllerChannelManager.scala:741](core/src/main/scala/kafka/controller/ControllerChannelManager.scala#L741) |
| ZK 会话超时默认值 | [KafkaConfig.scala:65](core/src/main/scala/kafka/server/KafkaConfig.scala#L65) |

### ZooKeeper / Broker 启动与日志

| 主题 | 源码 |
|---|---|
| Broker 启动连接 ZK | [KafkaServer.scala:226](core/src/main/scala/kafka/server/KafkaServer.scala#L226) |
| 恢复本地日志 | [KafkaServer.scala:318](core/src/main/scala/kafka/server/KafkaServer.scala#L318) |
| ReplicaManager 启动 | [KafkaServer.scala:401](core/src/main/scala/kafka/server/KafkaServer.scala#L401) |
| Broker 注册临时节点 | [KafkaServer.scala:404](core/src/main/scala/kafka/server/KafkaServer.scala#L404) |
| Controller 启动 | [KafkaServer.scala:412](core/src/main/scala/kafka/server/KafkaServer.scala#L412) |
| Broker 进入 RUNNING | [KafkaServer.scala:630](core/src/main/scala/kafka/server/KafkaServer.scala#L630) |
| Controlled Shutdown | [KafkaServer.scala:905](core/src/main/scala/kafka/server/KafkaServer.scala#L905)、[KafkaController.scala:248](core/src/main/scala/kafka/controller/KafkaController.scala#L248) |
| clean shutdown marker | [LogManager.scala:428](core/src/main/scala/kafka/log/LogManager.scala#L428) |
| 非 clean shutdown 日志恢复 | [LogLoader.scala:409](core/src/main/scala/kafka/log/LogLoader.scala#L409) |
| Follower 截断分叉 | [ReplicaFetcherThread.scala:175](core/src/main/scala/kafka/server/ReplicaFetcherThread.scala#L175) |
| Follower 扩 ISR | [Partition.scala:1026](core/src/main/scala/kafka/cluster/Partition.scala#L1026) |
| `acks=all` 等待当前 ISR | [Partition.scala:1087](core/src/main/scala/kafka/cluster/Partition.scala#L1087) |
| ISR < minISR 时拒绝追加 | [Partition.scala:1349](core/src/main/scala/kafka/cluster/Partition.scala#L1349) |
| under-min-ISR 时不推进 HW | [Partition.scala:1150](core/src/main/scala/kafka/cluster/Partition.scala#L1150) |

### KRaft

| 主题 | 源码 |
|---|---|
| Controller 先于 Broker 启动 | [KafkaRaftServer.scala:96](core/src/main/scala/kafka/server/KafkaRaftServer.scala#L96) |
| 合并部署关闭顺序 | [KafkaRaftServer.scala:104](core/src/main/scala/kafka/server/KafkaRaftServer.scala#L104) |
| 新 Leader 写 leader-change 记录 | [KafkaRaftClient.java:426](raft/src/main/java/org/apache/kafka/raft/KafkaRaftClient.java#L426) |
| QuorumController 接管/让位 | [QuorumController.java:1155](metadata/src/main/java/org/apache/kafka/controller/QuorumController.java#L1155) |
| KRaft 分区选主 | [PartitionChangeBuilder.java:263](metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L263) |
| KRaft unclean 固定关闭 | [ConfigurationControlManager.java:498](metadata/src/main/java/org/apache/kafka/controller/ConfigurationControlManager.java#L498) |
| Broker 延迟启动 LogManager | [BrokerServer.scala:172](core/src/main/scala/kafka/server/BrokerServer.scala#L172) |
| 等待元数据 caught up | [BrokerServer.scala:469](core/src/main/scala/kafka/server/BrokerServer.scala#L469) |
| 首次发布后启动 LogManager | [BrokerMetadataPublisher.scala:288](core/src/main/scala/kafka/server/metadata/BrokerMetadataPublisher.scala#L288) |
| Broker unfence | [BrokerServer.scala:508](core/src/main/scala/kafka/server/BrokerServer.scala#L508) |
| Broker 生命周期状态 | [BrokerLifecycleManager.scala:486](core/src/main/scala/kafka/server/BrokerLifecycleManager.scala#L486) |

### 客户端

| 主题 | 源码 |
|---|---|
| Producer 默认 acks/retries/delivery timeout | [ProducerConfig.java:357](clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L357) |
| 幂等默认开启 | [ProducerConfig.java:496](clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L496) |
| 幂等与 acks/in-flight 校验 | [ProducerConfig.java:536](clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L536) |
| Producer 重试与刷新 metadata | [Sender.java:663](clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L663) |
| Consumer coordinator/rebalance | [ConsumerCoordinator.java:465](clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L465) |
| Consumer 心跳/会话超时 | [AbstractCoordinator.java:1503](clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1503) |
| Fetch 错误处理 | [FetchCollector.java:313](clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java#L313) |
| 错误码 6 定义 | [Errors.java:177](clients/src/main/java/org/apache/kafka/common/protocol/Errors.java#L177) |

---

## 附录 B：现场高频追问

### Q1：Broker 崩溃后，Kafka 是怎么知道它挂了的？

ZK 模式下靠 ZooKeeper 会话。Broker 在 `/brokers/ids/<id>` 创建临时节点；进程崩溃、机器故障或会话无法续约后，ZK 在会话超时后删除节点。Controller 的 `BrokerChangeHandler` 收到 children watch，调用 `processBrokerChange()` 对比 broker 列表。默认 `zookeeper.session.timeout.ms=18000`，但不是固定的总恢复时间。

### Q2：分区 Leader 是 Raft 选出来的吗？

不是。ZK 模式下只有 ZooKeeper Ensemble 负责控制面存储；分区 Leader 由 Controller 按副本分配顺序和 ISR 选出来，然后把结果写到 `/brokers/topics/.../state`，再发 `LeaderAndIsrRequest`。KRaft 下才是 Controller Quorum 使用 Raft。

### Q3：Controller 崩溃时怎么防止两个 Controller 同时指挥？

两个保护：`/controller` 是临时节点，同一时刻只能有一个成功；`/controller` 创建和 `/controller_epoch` 递增是原子操作，旧 Controller 用旧 epoch 写 ZK 会被 CAS/版本检查拒绝。Broker 侧还会校验 Controller Epoch、Partition Epoch 和 Leader Epoch，不会采纳过期状态。

### Q4：整个 Kafka 集群和 ZK 一起挂了，怎么恢复？

先恢复 ZK Ensemble 的多数派，再启动 Kafka Broker。Broker 连接 ZK、读取 Topic、恢复本地 LogManager、注册临时节点；随后某个 Broker 竞选 Controller，从 ZK 恢复 Leader/ISR，重新下发元数据。ZK 元数据和 Broker 数据目录都必须完整；只恢复其中一半不等于恢复集群。

### Q5：旧 Broker 重启后为什么不能直接继续当 Leader？

它可能持有旧 Leader epoch 的日志，还可能与新 Leader 分叉。恢复后它先作为 Follower 从新 Leader 拉取，按 epoch/offset 截断本地分叉，追到 HW 以上，再由 Leader 发起 ISR 扩张。直接恢复旧日志会制造脏数据和双主风险。

### Q6：`acks=all` 是不是一定不丢？

不是。它等当前 ISR，而 ISR 可能只有 Leader；默认 `min.insync.replicas=1` 时仍可能丢。关键生产 Topic 要 RF=3、minISR=2，并考虑断电、存储损坏等物理故障。Kafka 默认也不逐条 `fsync`。

### Q7：ZK 模式的 `unclean.leader.election.enable` 能不能开？

可以，但它是用耐久性换可用性：没有存活 ISR 时，从存活副本里选一个，可能丢已提交消息。默认是 `false`。Kafka 3.7 的 KRaft 实现中该方法固定返回 `false`，所以不要把 ZK 的 unclean 经验直接套到 KRaft。

### Q8：Controller 挂了但 Broker 还活着，为什么 Producer 有时还能写？

Controller 冻结的是新的元数据决策，不是所有数据请求。已有 Leader 仍能用本地缓存的元数据继续处理 Produce/Fetch；但 Broker 超时后无法 fence、无法选新 Leader、无法扩 ISR，故障会积累。不要用“还能写”判断控制面健康。

### Q9：ZK 元数据丢了，但消息盘还在，能自动恢复吗？

不能。Kafka 不会从 Broker 消息目录自动重建 Topic/assignment/ISR。需要从 ZK 备份恢复，或者按业务元数据重建集群并重新导入数据。消息盘只是数据副本，不是集群控制面元数据的完整备份。

### Q10：5 Broker、5 ZK、RF=5、minISR=3，到底能坏几台？

分两套系统看：ZK 是 3/5 Quorum，最多坏 2 台；Kafka 写入要求至少 3 个 ISR，也最多坏 2 台 Broker。任意 2 台（独立主机）故障，写入和控制面通常都能保持；第 3 台 Kafka 故障会让写入被 minISR 拒绝，第 3 台 ZK 故障会让控制面失去 Quorum。不要把它简化成“任意坏 3 台也没事”。Controller 是某台 Broker 兼任的，不是额外的第 6 台 Kafka。

### Q11：如果只讲一个源码入口，讲哪个？

ZK 模式讲 [PartitionStateMachine.scala:532](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L532) 的 `offlinePartitionLeaderElection()`：它同时体现了 ISR、存活副本、unclean 三个恢复边界。客户端再补 [Partition.scala:1349](core/src/main/scala/kafka/cluster/Partition.scala#L1349) 的 minISR 写入闸门，基本就能讲清“可用性”和“耐久性”的差别。

### Q12：5 台 Broker 坏 2 台时，Kafka 会记录所有分区选主完成的日志吗？Producer 会怎样？

先澄清一点：**不是所有分区都会选主**。只有 Leader 恰好位于故障 Broker 上的分区才会重新选 Leader；故障 Broker 只是 Follower 时，对应分区通常只做 ISR 收缩，Leader 不变。以示例中的 `P0` 为例，B1 是 Leader，所以 B1 故障会触发 P0 选主。

#### 1. 日志记录到什么粒度

Kafka **没有一条全局日志**写着“所有受影响分区选主完成”。实际是逐分区记录成功结果：

```scala
electionResults.foreach {
  case (partition, Right(leaderAndIsr)) =>
    stateChangeLog.info(
      s"Changed partition $partition from ${partitionState(partition)} to $targetState with state $leaderAndIsr"
    )
    controllerContext.putPartitionState(partition, OnlinePartition)
  case (_, Left(_)) => // 失败已在别处按分区记录 ERROR
}
```

见 [PartitionStateMachine.scala:246](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L246)。所以你能在日志里看到类似：

```text
Changed partition orders-0 from OfflinePartition to OnlinePartition
  with state LeaderAndIsr(Leader=2, leaderEpoch=..., isr=[2,3,4,5], ...)
```

同时，Controller 向每个 Broker 发请求时还有一条按 Broker 的汇总：

```text
Sending LeaderAndIsr request to broker 2 with 1 become-leader and 4 become-follower partitions
```

见 [ControllerChannelManager.scala:541](core/src/main/scala/kafka/controller/ControllerChannelManager.scala#L541)。

但这是“每个目标 Broker 的请求批次汇总”，不是“整个集群所有分区已全部完成”的事件。原因有三点：

1. 受影响分区是按批处理的，但 ZK 写入可能部分成功、部分因 BADVERSION 重试；
2. 某些分区可能因没有存活 ISR 保持无 Leader，不会打印成功日志；
3. Controller 日志、Broker 应用 `LeaderAndIsr` 的日志是不同进程、不同时间点，不存在一个跨 Broker 的统一完成点。

失败分区会由 `logFailedStateChange()` 按分区打 ERROR；ZK 版本冲突重试会打类似 `Retrying leader election ...` 的日志，见 [PartitionStateMachine.scala:524](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L524) 和 [PartitionStateMachine.scala:348](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L348)。

还有一个实际排障细节：这些成功日志走 `state.change.logger`，默认配置是 `INFO` 且输出到独立的 `state-change.log`，不是 `server.log`，见 [StateChangeLogger.scala:24](core/src/main/scala/kafka/controller/StateChangeLogger.scala#L24)、[log4j.properties:32](config/log4j.properties#L32) 和 [log4j.properties:90](config/log4j.properties#L90)。如果把该 logger 调到 WARN，逐分区成功日志就看不到。

因此，判断“是否全部完成”不能只 grep 一条汇总日志，应以 ZK 中每个分区的 `/state` 为准，同时看 `OfflinePartitionsCount`、`UnderReplicatedPartitions`、`UnderMinIsrPartitionCount` 和 Controller/Broker 的分区状态日志。

#### 2. 选主期间 Producer 会发生什么

Producer 是按分区向 Leader 发请求的。选主期间，未受影响分区继续发送；受影响分区会经历“连接失败或未知 Leader → 元数据刷新 → 等到新 Leader → 重试”：

| 阶段 | Producer 行为 | 结果 |
|---|---|---|
| 旧 Leader 已宕机 | 已有连接断开，in-flight 请求得到网络异常 | 批次进入重试流程 |
| 本地元数据还没有新 Leader | `RecordAccumulator.ready()` 将该 Topic 放入 `unknownLeaderTopics` | 消息留在 accumulator，不立即失败 |
| 元数据刷新后仍无 Leader | 收到/解析到 Leader 不可用 | 继续退避重试，等待新 Leader |
| 新 Leader 已选出 | 刷新 Metadata，批次重发到新 Leader | 在 `delivery.timeout.ms` 内成功则对业务透明 |

关键源码：

```java
// Sender.sendProducerData：没有 Leader 的分区不发送，先刷新元数据
if (!result.unknownLeaderTopics.isEmpty()) {
    for (String topic : result.unknownLeaderTopics)
        this.metadata.add(topic, now);
    this.metadata.requestUpdate(false);
}
```

见 [Sender.java:371](clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L371)。

```java
// RecordAccumulator.ready：Leader 为空时标记为 unknownLeaderTopics
if (leader == null) {
    unknownLeaderTopics.add(part.topic());
}
```

见 [RecordAccumulator.java:725](clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L725)。

Producer 的重试不是无限的：

```java
private boolean canRetry(ProducerBatch batch, ProduceResponse.PartitionResponse response, long now) {
    return !batch.hasReachedDeliveryTimeout(accumulator.getDeliveryTimeoutMs(), now) &&
        batch.attempts() < this.retries &&
        !batch.isDone() &&
        (transactionManager == null ?
            response.error.exception() instanceof RetriableException :
            transactionManager.canRetry(response, batch));
}
```

见 [Sender.java:849](clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L849)。`delivery.timeout.ms` 默认 120 秒，见 [ProducerConfig.java:370](clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L370)。

对示例配置的影响：

- 两台 Broker 故障后，P0 还剩 3 个 ISR，满足 `minISR=3`；新 Leader 选出后，`acks=all` 写入可以恢复，但每条请求要等当前 3 个 ISR 确认；
- 如果选主或 Broker 恢复超过 `delivery.timeout.ms`，批次会超时，应用收到 `TimeoutException`；
- 空闲分区和不含故障 Broker 的批次不受影响；但 Producer 到故障 Broker 的连接会短暂失败，相关分区一起受影响；
- 默认 `enable.idempotence=true` 时，自动重试不会产生重复记录，且分区内顺序在 `max.in.flight<=5` 下仍保持；如果关闭幂等并把 `max.in.flight` 调大，重试可能乱序；
- 回调超时后由业务再次发送时，幂等 Producer 的会话内去重不一定覆盖业务层重复，仍建议使用业务幂等键；
- 如果 `delivery.timeout.ms` 小于业务可接受恢复窗口，应在 Producer 侧增大该值或让上层做可重试的失败处理。

#### 3. 选主完成后会不会“立刻发送”

不会由 Controller 直接通知 Producer 发数据。Controller 只负责把新 Leader 写进元数据；Producer 必须自己刷新 Metadata，然后由 Sender 线程把批次重新发送到新 Leader。

准确地说：

1. Sender 发现 Leader 未知或旧 Leader 请求失败，调用 `metadata.requestUpdate(false)`；
2. Metadata 刷新本身可能受刷新退避影响，见 [Metadata.java:143](clients/src/main/java/org/apache/kafka/clients/Metadata.java#L143)；
3. 如果批次已经重试过，且 Leader epoch 发生变化，`shouldBackoff()` 会跳过普通 `retry.backoff`，见 [RecordAccumulator.java:807](clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L807)；
4. 新节点还需要连接就绪，批次还受 `linger.ms`、`max.in.flight` 和缓冲区状态影响；
5. 条件满足后，Sender 在下一轮 `sendProducerData()` 中 drain 并发送。

所以“选主完成”到“真正发送”不是一个原子动作，通常是**下一次 Metadata 刷新 + 下一轮 Sender 循环**，而不是等满 `delivery.timeout.ms`。如果 Producer 一直没有拿到新 Leader，它会持续重试 metadata，直到批次过期。

#### 4. 选主窗口的时序图

```mermaid
sequenceDiagram
    autonumber
    participant App as Application Thread
    participant KP as KafkaProducer
    participant S as Sender Thread
    participant B1 as B1 Old Leader
    participant B4 as B4 Live Broker
    participant ZK as ZooKeeper
    participant B3 as B3 New Leader Controller

    App->>KP: send(record)
    KP->>KP: 等待可用 Metadata，append 到 RecordAccumulator
    KP-->>App: 返回 Future（异步）

    Note over B1: B1/B2 故障，P0 暂时无 Leader
    S->>B1: 如果旧路由尚未失效，发送 Produce
    B1-->>S: 连接失败 / 网络异常

    S->>S: ready() 发现 Leader 未知，批次留在 accumulator
    S->>B4: MetadataRequest
    B4-->>S: Metadata 中 P0 仍无 Leader / Leader 过期
    S->>S: metadata.requestUpdate(false)

    ZK-->>B3: broker watch；B3 仍是 Controller
    B3->>ZK: 选主并 CAS 写入 P0 Leader/ISR
    B3->>B3: 应用 LeaderAndIsr（B3 成为 P0 Leader）

    S->>B4: 下一轮 MetadataRequest
    B4-->>S: MetadataResponse(Leader=B3)

    alt 选主在 delivery.timeout.ms 内完成
        Note over S: 下一轮 Sender loop；受 metadata 退避、连接、linger 影响
        S->>B3: Produce retry
        B3-->>S: ProduceResponse 成功
        S->>KP: completeBatch
        KP-->>App: Callback.onCompletion(metadata, null)
    else 选主一直未完成，或 delivery.timeout.ms 到期
        S->>S: expiredBatches -> failBatch(TimeoutException)
        S->>KP: completeExceptionally
        KP-->>App: Callback.onCompletion(null, TimeoutException)
        Note over S: 到期日志默认是 TRACE，不是 ERROR
        Note over App: 若没有 callback 且忽略 Future，可能看不到显式错误日志
    end
```

#### 5. 超时/失败到底有没有 ERROR 日志

答案要分客户端和服务端：

| 场景 | 客户端异常/回调 | 日志 |
|---|---|---|
| 可重试的 Produce 错误 | 批次继续重试 | Sender 打 WARN，例如 `Got error produce response ... retrying` |
| 选主期间没有 Leader | 批次继续等待/刷新 Metadata | 不一定是 ERROR，取决于后续是否超时 |
| `delivery.timeout.ms` 到期 | 回调收到 `TimeoutException` | 到期只打 TRACE，`failBatch` 本身不打 ERROR |
| 最终不可重试的 Broker 错误 | 回调收到对应的 `KafkaException` | 具体错误可能由应用 callback 记录 |
| callback 自己抛异常 | Producer 不应崩溃 | ProducerBatch 打 ERROR |
| 服务端无法选出 Leader | Producer 侧最终超时/失败 | Controller 的 state-change 日志打 ERROR |

批次到期源码（[Sender.java:421](clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L421)）：

```java
if (!expiredBatches.isEmpty())
    log.trace("Expired {} batches in accumulator", expiredBatches.size());
for (ProducerBatch expiredBatch : expiredBatches) {
    String errorMessage = "Expiring " + expiredBatch.recordCount + " record(s) for " +
        expiredBatch.topicPartition + ":" + (now - expiredBatch.createdMs) + " ms has passed since batch creation";
    failBatch(expiredBatch, new TimeoutException(errorMessage), false);
}
```

`failBatch()` 只记录指标并完成 Future/Callback，不打印 ERROR，见 [Sender.java:822](clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L822)。如果 callback 抛异常，ProducerBatch 才会打 ERROR，见 [ProducerBatch.java:315](clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerBatch.java#L315)。

所以生产环境必须满足至少一项：

- 使用 `send(record, callback)` 并在 callback 中记录失败；
- 使用 `send(record).get()` 或检查返回的 Future；
- 用 `record-error-rate`、`record-retry-rate` 监控；
- 不要把“Kafka 客户端没打 ERROR”误判为“消息发送成功”。

一句话：**选主日志是“逐分区成功/失败记录 + 按 Broker 的请求批次记录”，没有全局完成汇总；Producer 在窗口内是缓冲和重试，恢复后继续，窗口外则表现为超时或失败。**

### Q13：ZK 日志里能看到每个分区 `/state` 的具体记录吗？

先澄清三种东西，它们不是同一份数据：

| 对象 | 内容 | 怎么用 |
|---|---|---|
| ZooKeeper znode `/state` | 当前分区 Leader、ISR、Leader Epoch、Controller Epoch | 需要“当前最终状态”时直接读 |
| ZooKeeper 事务日志 / 快照 | ZK 自身的持久化格式，包含 `setData`、路径、数据、zxid/version 等底层操作 | 用于 ZK 恢复，不是 Kafka 可读的选主历史 |
| Kafka `state-change.log` | Controller/Broker 的 `LeaderAndIsr` 状态变更 | 需要可读的逐分区选举/应用记录时看它 |

#### 1. `/state` 里到底有什么

路径由 [ZkData.scala:370](core/src/main/scala/kafka/zk/ZkData.scala#L370) 定义：

```text
/brokers/topics/<topic>/partitions/<partition>/state
```

可以在 ZooKeeper CLI 中直接查看数据：

```bash
bin/zookeeper-shell.sh zk1:2181 \
  get -s /kafka/brokers/topics/orders/partitions/0/state
```

如果配置了 chroot，路径要带 `/kafka`；否则去掉 chroot 前缀。

返回的数据类似：

```json
{
  "version": 1,
  "leader": 2,
  "leader_epoch": 17,
  "controller_epoch": 42,
  "isr": [2, 3, 4, 5]
}
```

字段含义：

- `version`：`/state` 数据的 schema 版本，固定为 1，**不是分区 epoch**；
- `leader`：当前分区 Leader 的 Broker ID；
- `leader_epoch`：分区 Leader 的任期；
- `controller_epoch`：写入这次状态的 Controller 任期；
- `isr`：当前同步副本集合。

这些字段由 `TopicPartitionStateZNode.encode()` 写入，见 [ZkData.scala:373](core/src/main/scala/kafka/zk/ZkData.scala#L373)。

还有一个容易漏掉的字段：**分区 Partition Epoch 不在 JSON 里，而是 znode 的 `stat.version`**。读取时 Kafka 用 `stat.getVersion` 构造 `LeaderAndIsr`：

```scala
val zkPathVersion = stat.getVersion
LeaderIsrAndControllerEpoch(LeaderAndIsr(leader, epoch, isr, recovery, zkPathVersion), controllerEpoch)
```

见 [ZkData.scala:401](core/src/main/scala/kafka/zk/ZkData.scala#L401)。所以排查时不能只看 `get` 返回的 JSON，还要看 `stat` 里的 `version`、`mzxid` 等元数据。

#### 2. ZooKeeper 的事务日志会不会记录具体内容

会记录底层操作，但不能把它当成 Kafka 的“选主业务日志”：

- ZK 事务日志是 ZooKeeper 的内部持久化格式，记录 `create` / `setData` / `delete` 等事务；
- 对于 `/state`，底层会有一条 `setData` 记录，包含路径、数据、version 和 zxid；
- 它是二进制格式，通常用于 ZooKeeper 重启/恢复回放，不是给 Kafka 运维直接阅读的 `LeaderAndIsr` 文本；
- ZK 事务日志和快照会滚动、清理，**不能保证长期保留所有历史状态变更**；
- ZK 默认的 `zookeeper.out`/应用日志也不承诺把每次 `setData` 的完整 JSON 打出来；审计/请求日志是否记录取决于 ZK 的审计配置。

如果只想确认“现在谁是 Leader”，不需要翻 ZK 事务日志，直接读 znode：

```text
/zookeeper/.../state  → 当前值
```

Kafka 侧的写入入口是 `setTopicPartitionStatesRaw()` / `updateLeaderAndIsr()`，见 [KafkaZkClient.scala:294](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L294) 和 [KafkaZkClient.scala:349](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L349)。

#### 3. 为什么还不能把 `/state` 当成“所有 Broker 已可用”

`/state` 是 Controller 已经提交到 ZK 的**决策结果**，不是所有 Broker 已经应用完成的证明：

1. Controller 写 `/state`；
2. Controller 再给相关 Broker 发 `LeaderAndIsrRequest`；
3. Broker 处理并应用 `makeLeader` / `makeFollower`；
4. Broker 更新本地 MetadataCache，客户端才能拿到新 Leader。

所以：

- 判断 **Controller 是否选完主**：看每个分区的 `/state` 和 Controller 的 `state-change.log`；
- 判断 **Broker 是否应用完成**：看 Broker 的 `LeaderAndIsr` / `state-change` 日志；
- 判断 **客户端是否恢复**：看客户端收到的 `MetadataResponse`、`NotLeaderOrFollower` 错误是否停止；
- 判断 **端到端可用**：还要看 Producer 成功率和 Consumer Lag。

这就是为什么生产排障不能只看一条“选举完成”日志，也不能只看 `/state` 的 JSON。

#### 4. 想看可读的分区选举历史看哪里

看 Kafka 的 `state-change.log`，默认 logger 是：

```properties
log4j.logger.state.change.logger=INFO, stateChangeAppender
```

见 [log4j.properties:90](config/log4j.properties#L90)。成功切换会记录：

```text
Changed partition orders-0 from OfflinePartition to OnlinePartition
with state LeaderAndIsr(Leader=2, leaderEpoch=17, isr=[2,3,4,5], ...)
```

对应源码在 [PartitionStateMachine.scala:246](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L246)。但如前面所说：

- 这是逐分区记录，不是全量汇总；
- 若把 `state.change.logger` 调到 WARN，成功记录会消失；
- 它证明 Controller 完成了状态变更，不直接证明每个 Broker 已应用。

所以“以 ZK 中每个分区的 `/state` 为准”更准确的说法是：**以它作为 Controller 的当前权威决策状态；Broker 应用和客户端可见性要再往下一层验证。**

### Q14：Leader 选举具体要做哪些工作？耗时点在哪里？正常需要多少时间？

#### 1. 端到端分六个阶段

| 阶段 | 具体工作 | 主要源码 |
|---|---|---|
| 1. 故障检测 | Broker ZK Session 过期，`/brokers/ids/<id>` 临时节点删除，Controller watch 收到变更 | [KafkaConfig.scala:65](core/src/main/scala/kafka/server/KafkaConfig.scala#L65)、[KafkaController.scala:2674](core/src/main/scala/kafka/controller/KafkaController.scala#L2674) |
| 2. Controller 识别 | `processBrokerChange()` 重新读取 broker 列表，区分 new/dead/bounced，标记 Broker 离线 | [KafkaController.scala:1610](core/src/main/scala/kafka/controller/KafkaController.scala#L1610) |
| 3. 分区状态收缩 | 把丢失 Leader 的分区标为 Offline，把故障 Broker 上的副本从 ISR 移除 | [KafkaController.scala:664](core/src/main/scala/kafka/controller/KafkaController.scala#L664)、[ReplicaStateMachine.scala:220](core/src/main/scala/kafka/controller/ReplicaStateMachine.scala#L220) |
| 4. 选新 Leader | 读当前 Leader/ISR，按 AR 顺序从存活 ISR 中选副本，生成新的 LeaderAndIsr | [PartitionStateMachine.scala:532](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L532) |
| 5. 持久化并通知 | CAS 写入 ZK `/state`；成功率部分成功、部分 BADVERSION 重试；向副本发 `LeaderAndIsrRequest`，向所有 Broker 发 `UpdateMetadataRequest` | [KafkaZkClient.scala:349](core/src/main/scala/kafka/zk/KafkaZkClient.scala#L349)、[PartitionStateMachine.scala:437](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L437)、[ControllerChannelManager.scala:514](core/src/main/scala/kafka/controller/ControllerChannelManager.scala#L514) |
| 6. Broker/客户端生效 | Broker 执行 `makeLeader`/`makeFollower`，客户端刷新 Metadata 后重试 | [Partition.scala:698](core/src/main/scala/kafka/cluster/Partition.scala#L698)、[Sender.java:371](clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L371) |

注意：`processBrokerChange()` 处理的是**一次 Broker 变更事件**，在这个事件里会处理该 Broker 上的所有受影响分区。Controller 事件线程是串行的，见 [ControllerEventManager.scala:128](core/src/main/scala/kafka/controller/ControllerEventManager.scala#L128)：一个 `BrokerChange` 处理期间，其他 Controller 事件要排队。

#### 2. 选主本身其实很轻

真正“选一个副本”只是内存里的 AR/ISR 查找：

```scala
assignment.find(id => liveReplicas.contains(id) && isr.contains(id)).orElse {
  if (uncleanLeaderElectionEnabled) assignment.find(liveReplicas.contains) else None
}
```

见 [PartitionStateMachine.scala:532](core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L532)。所以“选主算法”通常不是瓶颈；耗时主要在**故障检测、批量状态变更、ZK 写入、RPC 通知和客户端刷新**。

#### 3. 耗时分解

```text
总感知时间
  ≈ ZK 会话检测
  + Controller 事件排队 EventQueueTimeMs
  + BrokerChange 事件处理 LeaderElectionRateAndTimeMs
  + LeaderAndIsr RPC / Broker 应用
  + 客户端 Metadata 刷新与重试
```

Controller 自带的计时点正好对应前两段：

```scala
eventQueueTimeHist.update(time.milliseconds() - dequeued.enqueueTimeMs)

rateAndTimeMetrics.get(state) match {
  case Some(timer) => timer.time(() => process())
  case None => process()
}
```

见 [ControllerEventManager.scala:128](core/src/main/scala/kafka/controller/ControllerEventManager.scala#L128)。

其中：

- `EventQueueTimeMs`：事件从入队到开始处理的等待时间；
- `LeaderElectionRateAndTimeMs`：`BrokerChange` 状态下的 Controller 处理计时器，见 [ControllerState.scala:46](core/src/main/scala/kafka/controller/ControllerState.scala#L46) 和 [KafkaController.scala:2784](core/src/main/scala/kafka/controller/KafkaController.scala#L2784)；
- **这个指标不包含** ZK Session 超时、Broker 应用 `LeaderAndIsr` 的时间、客户端 Metadata 刷新；不能把 `LeaderElectionRateAndTimeMs` 直接当成端到端 RTO。

#### 4. 可能的耗时点

| 耗时点 | 为什么会慢 | 影响 |
|---|---|---|
| ZK Session 超时 | Broker 崩溃后等会话过期；默认请求值是 18 秒，实际受 ZK 协商影响 | 通常是硬崩溃恢复的最大单项 |
| Controller 事件队列 | Controller 单线程处理事件；大规模 Topic/分区变更时事件排队 | 其他 Broker/Topic 事件也延迟 |
| 受影响分区数量 | 一个 Broker 上可能有大量 Leader 分区，需要批量选主、写 ZK | 数千分区时可能显著变长 |
| ZK 写入 / CAS 重试 | `setData` 需要 ZK Quorum 提交；BADVERSION 会重试 | 慢 ZK 或并发写会拉长 |
| `LeaderAndIsr` RPC | 网络、连接、Broker 处理请求；大批量请求更大 | Broker 应用慢会影响客户端可用 |
| 客户端 Metadata 刷新 | metadata 刷新退避、Producer retry backoff、连接建立 | 客户端可能比 Broker 晚感知 |
| 没有可用 ISR / ZK 无 Quorum | 无法选主或无法让 Controller 工作 | 不是“慢”，而是故障恢复被阻塞，可能无限等待 |
| 旧 Broker 恢复追赶 | 日志恢复、Follower Fetch、截断和 ISR 扩张 | 不影响新 Leader 选主，但影响副本冗余恢复 |

这里要区分两个时间：

- **选主完成时间**：Controller 写完 `/state` 并发出请求；
- **副本完整恢复时间**：旧 Broker 启动、追日志、重新进 ISR，可能远长于选主。

#### 5. 正常时间量级

Kafka 没有固定 SLA，下面是量级判断，不是承诺：

| 场景 | 正常量级 | 说明 |
|---|---|---|
| 计划内滚动重启（controlled shutdown） | 通常秒级 | 不等待 ZK Session 超时，Controller 先迁移 Leader |
| 单 Broker 硬崩溃，小中型集群 | 常见是几十秒量级 | 默认 18 秒会话超时通常占大头，剩余是 Controller/通知/客户端 |
| 5 Broker 示例，坏 2 台 | 通常仍是几十秒级 | 检测两个会话、批量处理受影响分区；P0 仍有 3 ISR |
| 大规模分区 / ZK 慢 / Controller 事件积压 | 数十秒到分钟级 | 主要受批量 ZK 写入、事件队列和 RPC 影响 |
| ZK 无 Quorum 或分区无 ISR | 可能无限等待 | 不能完成选主，必须恢复 Quorum/副本 |

因此：

- **“Leader 选举算法本身”**通常是毫秒级到秒级；
- **“客户端从硬崩溃中恢复”**通常由 18 秒 ZK Session 检测主导，常见在几十秒量级；
- **计划内 controlled shutdown**通常明显更快；
- **大集群或控制面拥塞**不能按小集群的时间估算；
- **没有可用 ISR** 时不要把等待时间称为“慢”，这是选主条件不成立。

#### 6. 现场怎么测

1. Controller 看 `EventQueueTimeMs`、`EventQueueSize`、`LeaderElectionRateAndTimeMs`；
2. `state-change.log` 看每个分区的选区开始/完成和 `LeaderAndIsr`；
3. Broker 看 `LeaderAndIsr` 应用日志；
4. Producer 看 `record-error-rate`、`record-retry-rate`、端到端 produce latency；
5. 对比 Controller 日志时间、Broker 应用时间、客户端成功时间，不要只用一个指标推断 RTO。

一句话：**选主动作本身不重，重的是故障检测、批量元数据写入/通知和客户端感知；硬崩溃的默认 18 秒会话检测通常是主要等待，完整恢复通常是几十秒到分钟量级，计划内重启可以做到秒级。**

### Q15：Producer 出现 WARN 日志，会影响发送吗？

**WARN 本身通常不会影响发送，它是重试或异常路径的结果，不是原因。** 是否真正影响消息，要看：

1. WARN 的类型；
2. 重试是否在 `delivery.timeout.ms` 内完成；
3. 最终 callback/Future 收到的是成功还是异常。

#### 1. 常见 WARN 的含义

| WARN 内容 | 含义 | 是否影响发送 |
|---|---|---|
| `Got error produce response ... retrying` | 遇到可重试的 Produce 错误，批次重新入队 | 只要最终成功，就不影响；通常选举期间会短暂出现 |
| `Received invalid metadata error ... Going to request metadata update now` | Leader/元数据已过期，需要刷新 Metadata | 选举窗口内正常；刷新后重试 |
| `Received unknown topic or partition error` | Topic 不存在、没有 Describe 权限，或元数据尚未传播 | 可能是暂时问题，也可能是配置/权限错误；持续出现要排查 |
| `Cancelled request ... due to a version mismatch` | Broker 与客户端协议版本不兼容 | 可能直接失败，需要升级/对齐版本 |
| Producer 配置告警（例如幂等被关闭） | 配置冲突，例如 `acks=1` 或 `retries=0` | 不阻止发送，但会改变重复/顺序保证 |

这些 WARN 的来源见 [Sender.java:663](clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L663) 一带的响应处理：

```java
if (canRetry(batch, response, now)) {
    log.warn("Got error produce response with correlation id {} on topic-partition {}, retrying ({} attempts left). Error: {}",
        correlationId, batch.topicPartition, this.retries - batch.attempts() - 1, formatErrMsg(response));
    reenqueueBatch(batch, now);
}
```

`canRetry()` 同时检查 `delivery.timeout`、重试次数和 `RetriableException`，见 [Sender.java:849](clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L849)。所以 WARN “retrying” 只表示：

```text
这次尝试失败 → 还没到 delivery.timeout → 批次重新排队
```

它不等于消息最终失败。最终结果看 callback/Future。

#### 2. 什么情况下 WARN 会变成真正失败

- 选主或 Broker 恢复超过 `delivery.timeout.ms`：批次过期，`TimeoutException` 交给 callback/Future；
- 遇到不可重试异常：直接失败；
- Topic 不存在或没有权限：重试也不能解决；
- 协议版本不兼容：可能直接失败。

注意：最终失败不一定是 ERROR 日志。`failBatch()` 默认只记录指标并完成 Future/Callback，见 [Sender.java:822](clients/src/main/java/org/apache/kafka/clients/producer/internals/Sender.java#L822)。如果没有 callback、也不检查 Future，可能只看到 WARN 停止，却不知道消息已经失败。

#### 3. WARN 量很大时有没有影响

有，但不是“WARN 本身导致消息丢失”，而是运维层面的次生影响：

- 大量 WARN 说明分区持续不可用或 Broker 持续异常，往往伴随重试率、延迟和缓冲区升高；
- 默认日志 appender 可能产生大量磁盘 I/O；如果业务日志框架配置为同步 appender，Sender 线程可能被日志写入拖慢；
- 大量 WARN 也可能掩盖真正的第一条根因日志。

建议：

1. 不要简单把 `org.apache.kafka.clients.producer` 调到 ERROR；
2. 用异步 appender 或采样/限流控制日志量；
3. 同时监控 `record-retry-rate`、`record-error-rate`、produce latency 和 buffer 使用；
4. 以 callback/Future 的最终结果作为消息成功/失败依据。

对应到 5 Broker、RF=5、minISR=3、坏 2 台的示例：

- 故障 Broker 上的 Leader 分区，Producer 可能出现 `NOT_LEADER_OR_FOLLOWER` 重试 WARN；
- 选主完成且 ISR 仍有 3 个时，重试会在 `delivery.timeout.ms` 内成功；
- 若 WARN 持续不停、或出现 `UNKNOWN_TOPIC_OR_PARTITION`、版本不兼容、权限错误，则不是正常选举窗口，要继续查控制面/配置。

一句话：**WARN 是“正在重试/遇到异常”的信号，不是消息失败的判决；看它是否可重试、能否在 delivery.timeout 内成功，以及 callback/Future 的最终结果。**

### Q16：客户端出现“节点不可达”的 WARN，是什么情况下产生的？

典型日志是：

```text
Connection to node 3 (b3/10.0.0.13:9092) could not be established. Node may not be available.
```

这条 WARN 来自客户端的 `NetworkClient.processDisconnection()`，触发条件是连接仍处于 `NOT_CONNECTED` 状态：

```java
case NOT_CONNECTED =>
  log.warn("Connection to node {} ({}) could not be established. Node may not be available.",
    nodeId, disconnectState.remoteAddress())
```

见 [NetworkClient.java:829](clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L829)。

`ChannelState` 的注释说明：`NOT_CONNECTED` 阶段的失败通常表示远端 endpoint 不可用，或者 endpoint 配置错误，见 [ChannelState.java:24](clients/src/main/java/org/apache/kafka/common/network/ChannelState.java#L24)。

#### 1. 哪些情况会触发

| 情况 | 说明 |
|---|---|
| Broker 进程确实宕机 | 端口没有监听，客户端连接被拒绝 |
| 主机宕机/网络不可达 | 连接超时、路由不可达 |
| 防火墙/安全组拦截 | TCP 连接建立失败 |
| 客户端缓存了旧 Leader | Controller 已经切主，但 Producer/Consumer 还没刷新 Metadata，仍尝试连接旧 Broker |
| bootstrap 列表包含死节点 | 客户端选取 bootstrap 节点做 Metadata 请求时命中死节点 |
| `advertised.listeners` 配错 | Broker 活着，但返回给客户端的地址客户端不可达；这是很常见的原因 |
| 连接建立超时 | Broker 过载或网络拥塞，TCP/握手在超时时间内没有完成 |

客户端在 `ready()` 时如果目标节点没有可用连接，会主动发起连接，见 [NetworkClient.java:301](clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L301)；连接失败后进入 `NOT_CONNECTED` 分支，产生这条 WARN。

在 5 Broker、坏 2 台的示例中：

- B1、B2 刚宕机，Controller 还在等 ZK Session 超时；
- Producer/Consumer 的 Metadata 仍可能指向 B1/B2；
- 客户端尝试连接 B1/B2，就会打这条 WARN；
- 新 Leader 选出、Metadata 刷新后，目标节点仍不可达的请求才会停止。

#### 2. 容易混淆的几条 WARN

| 日志 | 含义 |
|---|---|
| `Connection ... could not be established. Node may not be available.` | TCP 都没连上；节点不可达或 endpoint 配置错 |
| `Connection ... terminated during authentication` | TCP 连上了，但 SSL/SASL 认证阶段断开；优先查安全配置 |
| `Connection ... failed authentication`（ERROR） | 认证明确失败，例如凭证错误 |
| `Bootstrap broker ... disconnected` | bootstrap 连接建立过，但取 Metadata 前断开；常见于安全/endpoint 配置问题 |
| `Error while fetching metadata ...` | Metadata 响应包含错误，可能是 Topic/权限/超时 |

认证类分支见 [NetworkClient.java:823](clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L823)，bootstrap 断连见 [NetworkClient.java:1140](clients/src/main/java/org/apache/kafka/clients/NetworkClient.java#L1140)。

#### 3. 会不会影响发送

- **只命中一个死节点**：客户端会按 `reconnect.backoff` 退避，并使用其他 Broker 刷新 Metadata，通常不影响最终发送；
- **bootstrap 全部不可达**：客户端拿不到 Metadata，`send()` 可能阻塞到 `max.block.ms`，最终超时/失败；
- **只影响特定分区**：旧 Leader 分区会重试，其他分区继续；
- **持续出现**：说明故障没有收敛，或者 bootstrap 列表/`advertised.listeners`/DNS/防火墙配置有问题；
- **WARN 本身不等于消息失败**：最终仍以 callback/Future 和 `delivery.timeout` 为准。

所以这条 WARN 的准确含义是：**客户端曾经尝试连接某个 Broker，但 TCP 连接没有建立成功。** 它可能是正常故障窗口的一部分，也可能是长期配置错误；关键看它是否在新 Metadata 生效后停止。

### Q17：如何用一条命令看从 Leader 选举开始到结束的时间线？

把 `KAFKA_LOG_BASE` 换成 Kafka 日志根目录。下面命令会聚合所有节点的 `controller.log*` 和 `state-change.log*`，提取选主关键事件并按时间排序：

```bash
grep -hE 'Newly added brokers|Broker failure callback|New broker startup callback|Retrying leader election|Changed partition .*OnlinePartition|Sending LeaderAndIsr request|Handling LeaderAndIsr request|Finished LeaderAndIsr request|(Leader|Follower) .* starts at leader epoch|failed to change state' \
  "$KAFKA_LOG_BASE"/*/{controller,state-change}.log* 2>/dev/null \
  | LC_ALL=C sort
```

如果只有 Controller 节点的日志目录，可以使用：

```bash
grep -hE 'Newly added brokers|Broker failure callback|Retrying leader election|Changed partition .*OnlinePartition|Sending LeaderAndIsr request|Handling LeaderAndIsr request|Finished LeaderAndIsr request|(Leader|Follower) .* starts at leader epoch|failed to change state' \
  "$KAFKA_LOG_BASE"/{controller,state-change}.log* 2>/dev/null \
  | LC_ALL=C sort
```

时间线怎么读：

| 日志片段 | 含义 |
|---|---|
| `Newly added brokers: ..., deleted brokers: ...` | Controller 从 ZK 发现 Broker 集合变化 |
| `Broker failure callback for ...` | 开始处理故障 Broker 上的副本和分区 |
| `Changed partition ... OnlinePartition with state LeaderAndIsr(...)` | Controller 完成了某个分区的选主决策并写入 ZK |
| `Sending LeaderAndIsr request to broker ... with N become-leader ...` | Controller 向目标 Broker 下发批量状态 |
| `Handling LeaderAndIsr request ...` | 目标 Broker 开始应用 |
| `Leader ... starts at leader epoch ...` / `Follower ... starts at leader epoch ...` | 分区在 Broker 上完成 Leader/Follower 切换 |
| `Finished LeaderAndIsr request ... in Xms` | 该 Broker 批次处理完成，`Xms` 是单批 Broker 应用耗时 |
| `Retrying leader election` | ZK BADVERSION 等原因导致选主重试 |
| `failed to change state` | 某个分区选主失败，重点看具体原因 |

注意：

1. **没有一条全局“所有分区选主完成”日志**，完成要从逐分区 `Changed partition` 和 Broker 的 `Finished LeaderAndIsr` 汇总；
2. Controller 日志中的 `Sending LeaderAndIsr` 不等于 Broker 已经应用，Broker 侧的 `Finished` 才是应用完成；
3. 多节点日志汇总时，确认 NTP 同步，否则时间排序会被机器时钟误差影响；
4. 如果历史日志已压缩为 `.gz`，把 `grep` 改成 `zgrep`，并使用对应的日志路径；
5. 默认 `state.change.logger=INFO`，若被调到 WARN，成功切换日志会消失，需要先确认 `config/log4j.properties` 或实际日志配置。

如果想聚焦某个 Topic/分区：

```bash
... | grep -E 'orders-0|Broker failure callback'
```

这样既保留全局起点，又能看该分区的选主完成和应用完成。


---

## 参考的已有笔记

- [Kafka 3.7.0 Leader 选举全流程与多集群场景](/posts/kafka/kafka-leader-election/)
- [Kafka 3.7.0 生产者发送全流程](/posts/kafka/kafka-producer-send-flow/)
- [Kafka 3.7.0 消费者 Poll 流程](/posts/kafka/kafka-consumer-poll-flow/)
- [Kafka 面试题总结](/posts/kafka/kafka-interview-questions/)
