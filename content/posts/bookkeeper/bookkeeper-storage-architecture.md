---
title: "Apache BookKeeper 存储架构源码剖析（结合《得物技术对 BookKeeper 存储架构做源码级剖析》）"
date: 2026-12-27T16:17:04+08:00
lastmod: 2026-12-27T16:17:04+08:00
draft: false
categories: ["BookKeeper"]
tags: ["BookKeeper", "存储", "源码"]
order: 1
ShowToc: false
---
| 项目 | 内容 |
|---|---|
| 文档编号 | v5 |
| 代码基线 | `master` @ `3ada86719108bcc0400711f4220c9fc1fc9307fe`（2026-12-23，272 个新提交），[pom.xml](../pom.xml#L26) 版本 `4.18.0-SNAPSHOT` |
| 参考文章 | [技术探究 \| 得物技术对 BookKeeper 存储架构做源码级剖析](https://my.oschina.net/apachepulsar/blog/11206661)（Apache Pulsar 社区，2024-06-06） |
| 覆盖范围 | 客户端低层 API → Netty 收发 → `BookieRequestProcessor` → `BookieImpl` → `LedgerStorage`（`SortedLedgerStorage`/`InterleavedLedgerStorage`、`DbLedgerStorage`/`SingleDirectoryDbLedgerStorage`）→ `EntryLogger`、`Journal`、`LedgerCache`/`EntryLocationIndex`；含 checkpoint 与启动回放 |
| 不覆盖 | ZooKeeper/etcd 元数据、Ledger 创建与恢复协议、Ensemble 放置策略、GC/Compaction 细节、鉴权与 TLS |
| 引用约定 | `类#方法 文件:行号` 均指上述本地基线；链接为仓库相对路径；代码块均为节选（省略处用 `...` 标注），中文注释是本文添加的阅读说明 |

**版本记录**

| 文档编号 | 日期 | 变更 |
|---|---|---|
| v1 | 2026-12-24 | 初版：按参考文章六章脉络对照本地 4.18 源码重写，补充调用链、时序图、默认参数、源码索引与勘误 |
| v2 | 2026-12-26 | 同步代码基线到最新 `master`（`3ada867191`，2026-12-23），重锚全部 497 条源码链接并更新受 LightProto 迁移、日志改造、回调执行器、checkpoint 单调保护等影响的摘录；新增 8.3 节（基线升级变化）与第 9 章（通俗版架构 + Kafka 日志存储对比） |
| v3 | 2026-12-26 | 新增 9.6 节「高可用：某个 Bookie 断网会怎样」（写路径轮转多写、客户端 ensemble change、读副本失败重试、Auditor/ReplicationWorker 后台自愈、5 台 Bookie 故障推演与 Kafka 对照），原 9.6 总结顺延为 9.7；补充超时/替换/复制相关源码索引与术语 |
| v4 | 2026-12-26 | 新增第 10 章「Kafka partition 与 BookKeeper Ledger 的概念对标及使用示例」：概念映射表、BookKeeper 高层 API 读写示例、用 Ledger 模拟 partition 的滚动与游标示例、Pulsar/DistributedLog/HDFS/Pravega 等项目的使用方式；补充对应源码索引与术语 |
| v5 | 2026-12-26 | 新增 10.6 节「BookKeeper 中与 Kafka offset 对应的概念」：区分 `entryId` / `LAC` / 消费位点，给出与 Kafka offset 的对照表，并详解 Pulsar 用 `ManagedLedger`、`MessageId`、`ManagedCursor` 补齐 offset 语义与消费位点的方式；补充相关源码索引与术语 |

## 目录

- [1. 概述与阅读指南](#1-概述与阅读指南)
  - [1.1 参考文章与本地代码基线](#11-参考文章与本地代码基线)
  - [1.2 本文结构](#12-本文结构)
- [2. Pulsar 语境下的 BookKeeper 存储架构](#2-pulsar-语境下的-bookkeeper-存储架构)
  - [2.1 存算分离与组件关系](#21-存算分离与组件关系)
  - [2.2 Ledger 分段与写入 Quorum 模型](#22-ledger-分段与写入-quorum-模型)
  - [2.3 多副本分发方式对比](#23-多副本分发方式对比)
- [3. Bookie 存储架构总览](#3-bookie-存储架构总览)
  - [3.1 Journal、EntryLog 与 EntryIndex](#31-journalentrylog-与-entryindex)
  - [3.2 默认存储实现与配置项](#32-默认存储实现与配置项)
  - [3.3 为什么同一份数据写两遍](#33-为什么同一份数据写两遍)
- [4. 写入流程源码剖析](#4-写入流程源码剖析)
  - [4.1 客户端调用链与 Entry 包头](#41-客户端调用链与-entry-包头)
  - [4.2 服务端请求路由 BookieRequestProcessor](#42-服务端请求路由-bookierequestprocessor)
  - [4.3 WriteEntryProcessorV3 到 BookieImpl](#43-writeentryprocessorv3-到-bookieimpl)
  - [4.4 LedgerDescriptor 与 HandleFactory](#44-ledgerdescriptor-与-handlefactory)
  - [4.5 DbLedgerStorage 写路径](#45-dbledgerstorage-写路径)
  - [4.6 SingleDirectoryDbLedgerStorage 的 writeCache 与 checkpoint](#46-singledirectorydbledgerstorage-的-writecache-与-checkpoint)
  - [4.7 SortedLedgerStorage 与 EntryMemTable](#47-sortedledgerstorage-与-entrymemtable)
  - [4.8 LedgerCache 页式索引](#48-ledgercache-页式索引)
  - [4.9 Journal WAL 与 Group Commit](#49-journal-wal-与-group-commit)
  - [4.10 SyncThread、checkpoint 与启动回放](#410-syncthreadcheckpoint-与启动回放)
  - [4.11 写入流程总结](#411-写入流程总结)
- [5. 读取流程源码剖析](#5-读取流程源码剖析)
  - [5.1 服务端读请求路由](#51-服务端读请求路由)
  - [5.2 ReadEntryProcessorV3 到 LedgerStorage](#52-readentryprocessorv3-到-ledgerstorage)
  - [5.3 SortedLedgerStorage 的读取顺序](#53-sortedledgerstorage-的读取顺序)
  - [5.4 SingleDirectoryDbLedgerStorage 的读取与预读](#54-singledirectorydbledgerstorage-的读取与预读)
  - [5.5 DefaultEntryLogger 读取 Entry](#55-defaultentrylogger-读取-entry)
  - [5.6 读取流程总结](#56-读取流程总结)
- [6. 组件职责与调用链总览](#6-组件职责与调用链总览)
  - [6.1 组件模块表](#61-组件模块表)
  - [6.2 写入调用链](#62-写入调用链)
  - [6.3 读取调用链](#63-读取调用链)
- [7. 架构总结与设计取舍](#7-架构总结与设计取舍)
  - [7.1 三块存储各司其职](#71-三块存储各司其职)
  - [7.2 用户态缓存与 Page Cache](#72-用户态缓存与-page-cache)
  - [7.3 默认参数速查](#73-默认参数速查)
- [8. 文章与本地 4.18 源码差异与勘误](#8-文章与本地-418-源码差异与勘误)
  - [8.1 版本基线与行号偏移](#81-版本基线与行号偏移)
  - [8.2 行为表述勘误](#82-行为表述勘误)
  - [8.3 基线升级（2024-09 到 2026-12）的代码变化](#83-基线升级2024-09-到-2026-12的代码变化)
- [9. 通俗版整体架构与 Kafka 日志存储对比](#9-通俗版整体架构与-kafka-日志存储对比)
  - [9.1 一句话比喻](#91-一句话比喻)
  - [9.2 用仓库比喻理解 BookKeeper](#92-用仓库比喻理解-bookkeeper)
  - [9.3 Kafka 日志存储基线](#93-kafka-日志存储基线)
  - [9.4 BookKeeper 与 Kafka 对比总表](#94-bookkeeper-与-kafka-对比总表)
  - [9.5 五个关键差异](#95-五个关键差异)
  - [9.6 某个 Bookie 断网会怎样：高可用机制](#96-某个-bookie-断网会怎样高可用机制)
  - [9.7 一句话总结](#97-一句话总结)
- [10. Kafka partition 与 BookKeeper Ledger 的概念对标及使用示例](#10-kafka-partition-与-bookkeeper-ledger-的概念对标及使用示例)
  - [10.1 Kafka partition 在 BookKeeper 中的对应关系](#101-kafka-partition-在-bookkeeper-中的对应关系)
  - [10.2 代码示例一 BookKeeper 原生 API 的日志写入与读取](#102-代码示例一-bookkeeper-原生-api-的日志写入与读取)
  - [10.3 代码示例二 用 Ledger 模拟 partition 的滚动与游标](#103-代码示例二-用-ledger-模拟-partition-的滚动与游标)
  - [10.4 其他项目如何使用 BookKeeper](#104-其他项目如何使用-bookkeeper)
  - [10.5 小结](#105-小结)
  - [10.6 BookKeeper 中与 Kafka offset 对应的概念](#106-bookkeeper-中与-kafka-offset-对应的概念)
- [附录 A 源码索引](#附录-a-源码索引)
- [附录 B 术语表](#附录-b-术语表)

## 1. 概述与阅读指南

### 1.1 参考文章与本地代码基线

参考文章从 Apache Pulsar 的视角出发，先讲 Pulsar Broker 如何通过 BookKeeper 低层 API 把消息并行写到多个 Bookie，再沿着 `BookieRequestProcessor → BookieImpl → LedgerStorage → EntryLogger / Journal` 的顺序剖析写入链路与读取链路。文章的结论是：Bookie 用 **Journal（混合顺序写 WAL）+ EntryLog（按批次排序后的局部有序数据）+ EntryIndex（`ledgerId + entryId → location` 映射）** 三块拼出一个"写得快、读得也快"的单机存储引擎。

本文的工作方式：

1. 保留文章的章节骨架（Pulsar 架构 → Bookie 架构 → 写流程 → 读流程 → 调用链 → 总结）；
2. 所有结论重新以本仓库最新 `master`（`4.18.0-SNAPSHOT`，基线提交 2026-12-23）源码为准，给出 `文件:行号` 与短摘录；
3. 文章写于 2024-06，引用的类签名和行号与本地有偏移，且有个别行为表述不准确，统一汇总在[第 8 章](#8-文章与本地-418-源码差异与勘误)。

### 1.2 本文结构

| 章节 | 对应文章 | 解决的问题 |
|---|---|---|
| 第 2 章 | 一、Pulsar 存储架构简析 | 数据在 Pulsar 与 BookKeeper 之间如何分层、Ledger 如何分段、`(3,2,2)` 如何保证多副本 |
| 第 3 章 | 二、Bookie 的架构设计 | Journal / EntryLog / EntryIndex 各存什么、默认实现是什么 |
| 第 4 章 | 三、Bookie 的数据写入流程 | 一条 `addEntry` 从客户端到磁盘的完整路径与并发/刷盘语义 |
| 第 5 章 | 四、Bookie 的数据读取流程 | 一条 `readEntry` 如何穿过缓存与索引定位到 EntryLog 并读回 |
| 第 6 章 | 五、读写调用链分析 | 组件职责与两条调用链的一页速查 |
| 第 7 章 | 六、架构总结 | 设计取舍与默认参数 |
| 第 8 章 | —（新增） | 文章与本地 4.18 源码的差异、勘误清单，以及最新基线的重构说明 |
| 第 9 章 | —（新增） | 用仓库比喻讲清整体架构，并与 Kafka 日志存储逐项对比 |
| 第 10 章 | —（新增） | Kafka partition / offset 在 BookKeeper 中的对应概念、原生 API 代码示例及其他项目的使用示例 |

## 2. Pulsar 语境下的 BookKeeper 存储架构

### 2.1 存算分离与组件关系

Pulsar 的存算分离体现在 **Broker 负责流量调度、聚合与计算，Bookie 负责数据持久化**。根据参考文章：

- Broker 内置 BookKeeper 客户端（低层 API），与 Bookie 之间使用 TCP + Protobuf 通信；
- 一条消息保存几份由 Broker 侧配置决定，多副本的可用性由 Broker（客户端）保障，Bookie 只做单机存储引擎；
- 一个 topic（更准确说是 topic 的一个分区）在时间轴上被切成多个 **Ledger**，每个 Ledger 有全局唯一的 `ledgerId`；同一时刻只有一个 Ledger 处于可写状态，关闭的 Ledger 只读。

在本仓库里，客户端入口是 [BookKeeper.java:109](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L109)，低层 API 用法与文章一致：

```java
ClientConfiguration conf = new ClientConfiguration();
conf.setMetadataServiceUri("zk://" + zkServers + "/ledgers");
BookKeeper bkc = new BookKeeper(conf);
LedgerHandle ledger = bkc.createLedger(3, 2, 2, BookKeeper.DigestType.CRC32, new byte[]{'a', 'b'});
long entryId = ledger.addEntry("ABC".getBytes(UTF_8));
```

`BookKeeper#createLedger` 的重载关系见 [BookKeeper.java:916](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L916)、[BookKeeper.java:934](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L934)、[BookKeeper.java:954](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L954) 与 [BookKeeper.java:973](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L973)：底层 `createLedger(ensSize, writeQuorumSize, ackQuorumSize, ...)` 才是真正决定副本语义的入口。

```mermaid
%%{init: {'look': 'handDrawn'}}%%
flowchart LR
    subgraph PulsarSide["Pulsar 侧（文章语境，本仓库之外）"]
        C["Client"] --> B["Broker / ManagedLedger"]
    end
    B -->|"BookKeeper 低层 API / TCP Protobuf"| BK["BookKeeper Client<br/>BookKeeper / LedgerHandle"]
    subgraph Cluster["BookKeeper 集群（本仓库 bookkeeper-server）"]
        BK --> B1["Bookie 1<br/>Journal + LedgerStorage"]
        BK --> B2["Bookie 2<br/>Journal + LedgerStorage"]
        BK --> B3["Bookie 3<br/>Journal + LedgerStorage"]
        B1 -. 注册与元数据 .-> M[("Metadata Store<br/>ZooKeeper / etcd")]
        BK -. 读写 Ledger 元数据 .-> M
    end
```

> 说明：Pulsar 的 `ManagedLedgerImpl`、`OpAddEntry` 等类位于 Pulsar 仓库；本仓库中与之对应的是 BookKeeper 自己的 `LedgerHandle` 与 [PendingAddOp.java:55](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L55)。后文第 4 章会同时给出两条调用链的对应关系。

### 2.2 Ledger 分段与写入 Quorum 模型

一个分区在时间上的 Ledger 序列可以画成（数字仅示意）：

```mermaid
%%{init: {'look': 'handDrawn'}}%%
flowchart LR
    L1["ledger1<br/>已关闭 只读"] --> L3["ledger3<br/>已关闭 只读"] --> L7["ledger7<br/>已关闭 只读"] --> LN["ledgerN<br/>当前唯一可写"]
```

- **Ledger 分段**：文章提到单个 Ledger 默认可存 5 万条消息——这是 Pulsar ManagedLedger 侧的滚动配置，本仓库不包含该阈值；BookKeeper 侧只负责单个 Ledger 的读写与元数据。
- **`(3, 2, 2)` 的含义**：

| 参数 | 值 | 含义 |
|---|---|---|
| Ensemble size（`ensSize`） | 3 | Ledger 选定的 Bookie 集合大小，即候选 Bookie 有 3 台 |
| Write quorum（`writeQuorumSize`） | 2 | 每条 Entry 写入其中 2 台 Bookie（`(entryId + i) % ensembleSize` 轮转选写集合） |
| Ack quorum（`ackQuorumSize`） | 2 | 收到 2 台 Bookie 的成功确认即向客户端返回成功 |

含义：3 台 Bookie 中任意 1 台故障仍可继续写（其余 2 台覆盖全部 Entry 副本）且不丢已确认数据。客户端的写入重试、ensemble change 与 ack 统计都在 [PendingAddOp.java:278](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L278) 的 `writeComplete` 中处理。

### 2.3 多副本分发方式对比

文章对比了两种多副本实现，这个对比对理解延迟来源很有用：

| 维度 | 主从复制（RocketMQ、MySQL 等） | 并行多副本（BookKeeper / Pulsar） |
|---|---|---|
| 分发路径 | Master 收到写后二次分发到 Slave，Slave 的数据源只有 Master | 客户端/ Broker 直接把相同数据多路写入多个 Bookie |
| 写入延迟（同步复制） | Master 写延迟 + Slave 写延迟 | `max(Bookie1 延迟, Bookie2 延迟, ...)` |
| 实现复杂度 | 简单 | 复杂：需要处理单节点失败补偿、副本间一致性、恢复 |
| 典型保障 | 主从日志复制、切换 | Ensemble / WriteQuorum / AckQuorum + Bookie 恢复（Recovery Add） |

BookKeeper 属于后者，代价的复杂性集中在客户端 `PendingAddOp`：写失败时的 ack 撤销、ensemble change、重发与 `ackQuorum` 判定都在客户端完成；服务端只保证"单机收到即持久化（按刷盘配置）"。

## 3. Bookie 存储架构总览

### 3.1 Journal、EntryLog 与 EntryIndex

参考文章把 Bookie 的存储拆成三块，本仓库中的对应实现如下：

| 存储件 | 角色 | 写入形式 | 本仓库对应实现 |
|---|---|---|---|
| **Journal** | WAL，保证数据不丢并支撑低延迟写入 | 混合追加：多个 Ledger 的 Entry 顺序写入同一个 journal 文件；按 `ledgerId` 选择一个 journal 目录 | [Journal.java:70](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L70)、[BookieImpl.java:962-964](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L962-L964) |
| **EntryLog** | 实际数据的持久化文件 | 批次落盘时按 `(ledgerId, entryId)` 排序后写入，获得局部有序，利于消费端顺序读 | [EntryLogger 接口](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/EntryLogger.java#L39)、[DefaultEntryLogger.java:83](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L83)、[DbLedgerStorage 可选 DirectEntryLogger](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L197-L238) |
| **EntryIndex** | 保存 `(ledgerId, entryId) → location`，`location = (logId << 32) \| pos` | 每个 Entry 对应一条索引 | Db：`EntryLocationIndex` + RocksDB（[EntryLocationIndex.java:46](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L46)）；Sorted/Interleaved：`LedgerCacheImpl` 页式索引（[LedgerCacheImpl.java:42](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerCacheImpl.java#L42)） |

一个反直觉但重要的点（本地代码可见）：**同一份 Entry 在磁盘上通常存在两份**——一份在 Journal（WAL，混写），一份在 EntryLog（按 Ledger 局部有序）。Journal 负责"尽快落盘、不丢数据"，EntryLog 负责"消费时尽量顺序读"。

```mermaid
%%{init: {'look': 'handDrawn'}}%%
flowchart TB
    REQ["addEntry(ledgerId, entry)"]
    subgraph Bookie["Bookie（BookieImpl）"]
        LS["LedgerStorage<br/>写入内存缓冲：Db 的 writeCache / Sorted 的 memTable"]
        FL["后台 flush / checkpoint"]
        EL["EntryLogger → EntryLog 文件<br/>数据，按批次排序后写入"]
        IDX["EntryIndex<br/>RocksDB EntryLocationIndex 或 LedgerCache 页索引"]
        JQ["Journal 队列"]
        JT["Journal 写线程<br/>BufferedChannel 写缓冲 → page cache"]
        FWT["ForceWriteThread<br/>fileChannel.force → 磁盘"]
        LS --> FL
        FL -->|"entry bytes"| EL
        FL -->|"ledgerId + entryId → location"| IDX
        LS -->|"LedgerStorage 之后入队"| JQ
        JQ --> JT
        JT -->|"syncData / rollover / 定时"| FWT
        JT -.->|"启动时 readJournal 回放"| LS
    end
    REQ --> LS
```

### 3.2 默认存储实现与配置项

`ledgerStorageClass` 的默认值是 **`SortedLedgerStorage`**（[ServerConfiguration.java:63-75](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L63-L75)、[ServerConfiguration.java:3125-3139](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L3125-L3139)），可选 `InterleavedLedgerStorage` / `SortedLedgerStorage` / `DbLedgerStorage` 三者。`sortedLedgerStorageEnabled` 默认 `true`（[ServerConfiguration.java:2297-2299](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2297-L2299)），关闭时回退为 `InterleavedLedgerStorage`。

- `SortedLedgerStorage`：`EntryMemTable`（跳表）先缓冲，后台 flush 到 `InterleavedLedgerStorage`（EntryLog + `LedgerCache` 页索引）。
- `InterleavedLedgerStorage`：不经过跳表，写入直接 `entryLogger.addEntry` + `ledgerCache.putEntryOffset`。
- `DbLedgerStorage`：每个 ledger 目录一个 `SingleDirectoryDbLedgerStorage`，`writeCache` 缓冲，后台 flush 到 EntryLog + RocksDB 索引。文章提到 Pulsar 侧使用 `DbLedgerStorage`；该结论属于 Pulsar 配置，本仓库未包含，未在此核验。

与文章结论一致的"局部有序"来源：

- `SortedLedgerStorage` 的 `kvmap` 是 `ConcurrentSkipListMap`，按 `(ledgerId, entryId)` 排序，flush 时按序写入 EntryLog（[EntryMemTable.java:52-85](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L52-L85)、[EntryMemTable.java:241-268](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L241-L268)）。
- `DbLedgerStorage` 的 `SingleDirectoryDbLedgerStorage` 在 `checkpoint()` 中遍历 `writeCacheBeingFlushed` 写入 EntryLog；`WriteCache#forEach` 内部会先把这批条目按 `(ledgerId, entryId)` 排序，再逐个回调 `entryLogger.addEntry`（[SingleDirectoryDbLedgerStorage.java:824-828](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L824-L828)、[WriteCache.java:220-252](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/WriteCache.java#L220-L252)）。同一 Ledger 的 Entry 会集中在 EntryLog 的局部区域，读取时可利用 `fillReadAheadCache` 做顺序预读。

### 3.3 为什么同一份数据写两遍

| 需求 | 由谁满足 | 原因 |
|---|---|---|
| 低延迟写入、宕机可恢复 | Journal | 只需顺序追加到一颗盘（建议独立磁盘），多 Ledger 混写，写入即可返回/可快速 fsync |
| 消费时按 Ledger 顺序读 | EntryLog | Journal 混写了多个 Ledger，直接按 Ledger 读会产生随机 IO；EntryLog 按批次排序后同一 Ledger 的 Entry 局部连续 |
| 用户按 `(ledgerId, entryId)` 定位 Entry | EntryIndex | 写入 EntryLog 得到的 `location`（偏移）是物理位置，用户侧只知道逻辑 `entryId`，需要一层映射 |

这也是第 4 章要展开的主线：**写入先进入内存缓存（或跳表），Journal 负责 WAL 保障；后台 checkpoint 把缓存批量转写成 EntryLog 与 EntryIndex**。

## 4. 写入流程源码剖析

对应参考文章 第三章。本章按"客户端 → 网络层 → 请求路由 → BookieImpl → LedgerStorage → Journal"的顺序展开。

### 4.1 客户端调用链与 Entry 包头

文章给出的 Pulsar 侧调用链是：

```
ManagedLedgerImpl#asyncAddEntry
  → ManagedLedgerImpl#internalAsyncAddEntry
  → LedgerHandle#asyncAddEntry
  → OpAddEntry#initiate
  → LedgerHandle#doAsyncAddEntry
  → BookieClient#addEntry
```

在本仓库（BookKeeper 自身客户端）中，对应的链路是：

| 步骤 | 位置 | 要点 |
|---|---|---|
| 入口 `asyncAddEntry` | [LedgerHandle.java:1416](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1416)、[LedgerHandle.java:1469-1471](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1469-L1471) | 创建 `PendingAddOp` 并调用 `doAsyncAddEntry` |
| 分配 `entryId` | [LedgerHandle.java:1716-1732](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1716-L1732) | 在 `synchronized (this)` 内 `long entryId = ++lastAddPushed`，保证同一 Ledger 内 `entryId` 单调递增；`PendingAddOp` 加入 `pendingAddOps` 队列 |
| 发起写 | [LedgerHandle.java:1774](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1774) | 循环结束后 `op.initiate()` |
| 打包并扇出 | [PendingAddOp.java:246-275](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L246-L275) | `computeDigestAndPackageForSending(...)` 生成带摘要的待发送数据；按 `writeQuorumSize` 逐个调用 `sendWriteRequest` |
| 发送到 Bookie | [PendingAddOp.java:146-153](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L146-L153) → [BookieClient.java:198-200](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieClient.java#L198-L200) | 最终进入 Netty 连接发往目标 Bookie |

> 文章里的 `OpAddEntry` 属于 Pulsar 的 ManagedLedger；BookKeeper 自己的等价物是 `PendingAddOp`。两者职责一致：分配/携带 `entryId`、记录待确认写、在 `ackQuorum` 满足时回调业务。

> 最新代码还为客户端回调增加了"单线程绑定"：`LedgerHandle` 在构造时把 `executor` 绑定为 `ThreadBoundExecutor`（[LedgerHandle.java:109](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L109)、[LedgerHandle.java:236-240](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L236-L240)），`PendingAddOp.sendWriteRequest` 把 `lh.executor` 作为 `callbackExecutor` 传给 `BookieClient.addEntry`（[PendingAddOp.java:146-153](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L146-L153)、[BookieClient.java:185-200](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieClient.java#L185-L200)）；`BookieClient` 中不传 `callbackExecutor` 的重载等价于传 `null`。这样同一 Ledger 的响应、失败与超时回调都固定执行在该 Ledger 绑定的单线程上。

`doAsyncAddEntry` 的核心节选（[LedgerHandle.java:1716-1734](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1716-L1734)）：

```java
protected void doAsyncAddEntry(final PendingAddOp op) {
    if (throttler != null) {
        throttler.acquire();
    }

    boolean wasClosed = false;
    synchronized (this) {
        // 在同一把锁内检查可写性并递增 entryId
        if (isHandleWritable()) {
            long entryId = ++lastAddPushed;          // entryId 由客户端分配
            long currentLedgerLength = addToLength(op.payload.readableBytes());
            op.setEntryId(entryId);
            op.setLedgerLength(currentLedgerLength);
            pendingAddOps.add(op);                   // 记录待确认的追加请求
        } else {
            wasClosed = true;
        }
    }
    ...
    op.initiate();                                   // 打包并发送到 writeQuorum 个 Bookie
}
```

**Entry 的线上二进制布局**（V3 协议）来自 [DigestManager.java:169-181](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/checksum/DigestManager.java#L169-L181)：

| 偏移 | 长度 | 字段 | 说明 |
|---|---|---|---|
| 0 | 8 | `ledgerId` | 客户端写入的 Ledger ID |
| 8 | 8 | `entryId` | 客户端递增分配 |
| 16 | 8 | `lastAddConfirmed` | 客户端已知的 LAC |
| 24 | 8 | `length` | 数据长度 |
| 32 | 4 或 20 | `digest` | CRC32（4 字节）或 MAC（`MAC_CODE_LENGTH = 20`，见 [MacDigestManager.java:44](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/checksum/MacDigestManager.java#L44)） |
| 32+digest | 变长 | `payload` | 业务数据 |

这解释了后续 Bookie 端为何可以直接从 `entry` 的前 24 个字节读出 `ledgerId / entryId / lac`（例如 [SingleDirectoryDbLedgerStorage.java:472-474](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L472-L474)）。

```mermaid
%%{init: {'look': 'handDrawn'}}%%
sequenceDiagram
    autonumber
    participant App as 应用
    participant LH as LedgerHandle
    participant PAO as PendingAddOp
    participant BC as BookieClient
    participant B1 as Bookie 1
    participant B2 as Bookie 2
    App->>LH: asyncAddEntry(data)
    LH->>LH: synchronized: entryId = ++lastAddPushed
    LH->>PAO: create + initiate（交回 worker 线程后）
    PAO->>PAO: computeDigestAndPackageForSending（header + digest + payload）
    PAO->>BC: addEntry(bookieIndex 0)
    PAO->>BC: addEntry(bookieIndex 1)
    BC->>B1: ADD_ENTRY（Netty）
    BC->>B2: ADD_ENTRY（Netty）
    B1-->>PAO: add response（ack #1）
    B2-->>PAO: add response（ack #2，达到 ackQuorum=2）
    PAO-->>App: addComplete(entryId)
```

### 4.2 服务端请求路由 BookieRequestProcessor

服务端启动装配：[BookieServer.java:113-116](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieServer.java#L113-L116) 创建 `BookieRequestProcessor` 并交给 `BookieNettyServer`。

1. **Netty 入口**：[BookieRequestHandler.java:36](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestHandler.java#L36) 继承 `ChannelInboundHandlerAdapter`，其 `channelRead` 对（LightProto 生成的）`Request` 或旧版 `BookieProtocol.Request` 直接交给 `requestProcessor.processRequest(msg, this)`（[BookieRequestHandler.java:90-97](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestHandler.java#L90-L97)）。
2. **指令分发**：[BookieRequestProcessor.java:314-370](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L314-L370) 按 `header.getOperation()` 分发：`ADD_ENTRY → processAddRequestV3`、`READ_ENTRY → processReadRequestV3`、`WRITE_LAC / READ_LAC / FORCE_LEDGER / GET_BOOKIE_INFO / START_TLS ...`。
3. **写请求路由**：[BookieRequestProcessor.java:444-474](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L444-L474)：

```java
private void processAddRequestV3(final Request r, final BookieRequestHandler requestHandler) {
    WriteEntryProcessorV3 write = new WriteEntryProcessorV3(r, requestHandler, this);

    final OrderedExecutor threadPool;
    if (RequestUtils.isHighPriority(r)) {             // recovery add 等高优先级请求
        threadPool = highPriorityThreadPool;
    } else {
        threadPool = writeThreadPool;                 // 普通写线程池
    }

    if (null == threadPool) {
        write.run();                                  // 线程池关闭/未启用时在 IO 线程执行
    } else {
        try {
            threadPool.executeOrdered(r.getAddRequest().getLedgerId(), write); // 按 ledgerId 保序
        } catch (RejectedExecutionException e) {
            // 队列满：返回 ETOOMANYREQUESTS（见 459-472 行）
            ...
        }
    }
}
```

**OrderedExecutor 的作用**：`executeOrdered(orderingKey, task)` 把同一个 key（这里是 `ledgerId`）的任务哈希到固定的单线程 executor，保证同一 Ledger 的请求按提交顺序执行；不同 Ledger 之间可以并行（[OrderedExecutor.java:52-60](../bookkeeper-common/src/main/java/org/apache/bookkeeper/common/util/OrderedExecutor.java#L52-L60)、[OrderedExecutor.java:518-529](../bookkeeper-common/src/main/java/org/apache/bookkeeper/common/util/OrderedExecutor.java#L518-L529)）。这一点是后面 `synchronized(handle)` 之外的第二层"单 Ledger 串行化"。

线程池由 [BookieRequestProcessor.java:141-166](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L141-L166) 创建，默认值来自 `ServerConfiguration`：

| 线程池 | 配置键 | 默认值 | 代码 |
|---|---|---|---|
| 写线程池 `BookieWriteThreadPool` | `numAddWorkerThreads` | 1 | [ServerConfiguration.java:2060-2062](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2060-L2062) |
| 读线程池 `BookieReadThreadPool` | `numReadWorkerThreads` | 8 | [ServerConfiguration.java:2150-2152](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2150-L2152) |
| 长轮询线程池 `BookieLongPollThread` | `numLongPollWorkerThreads` | 0（复用读线程池，见 151-152 行） | [ServerConfiguration.java:2085-2087](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2085-L2087) |
| 高优先级线程池 `BookieHighPriorityThread` | `numHighPriorityWorkerThreads` | 8 | [ServerConfiguration.java:2107-2109](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2107-L2109) |

> 注意：默认写线程池只有 1 个线程并不意味着 Bookie 只能串行处理所有写——单次 `addEntry` 在服务端主要做内存写入与入队，真正的持久化由 Journal 线程与 `ForceWriteThread` 异步完成；高优先级的 recovery/fencing 请求则走独立的 8 线程池。

### 4.3 WriteEntryProcessorV3 到 BookieImpl

`WriteEntryProcessorV3`（[WriteEntryProcessorV3.java:36](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/WriteEntryProcessorV3.java#L36)）：

- `run()`（[WriteEntryProcessorV3.java:168-182](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/WriteEntryProcessorV3.java#L168-L182)）调用 `getAddResponse()`；如果返回非空（说明同步阶段就失败）立即发送错误响应；成功时返回 `null`，由 `WriteCallback` 在持久化后异步回包。
- `getAddResponse()`（[WriteEntryProcessorV3.java:45-166](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/WriteEntryProcessorV3.java#L45-L166)）关键分支：

```java
final boolean ackBeforeSync = writeFlags.contains(WriteFlag.DEFERRED_SYNC); // DEFERRED_SYNC 标志
...
if (RequestUtils.hasFlag(addRequest, AddRequest.Flag.RECOVERY_ADD)) {
    requestProcessor.getBookie().recoveryAddEntry(entryToAdd, wcb, requestHandler.ctx().channel(), masterKey);
} else {
    requestProcessor.getBookie().addEntry(entryToAdd, ackBeforeSync, wcb, requestHandler.ctx().channel(), masterKey);
}
```

- 异常映射（[WriteEntryProcessorV3.java:119-157](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/WriteEntryProcessorV3.java#L119-L157)）：`OperationRejectedException → ETOOMANYREQUESTS`、`IOException → EIO`、`LedgerFencedException / LedgerFencedAndDeletedException → EFENCED`、`BookieException → EUA`、其他 `Throwable → EBADREQ`。
- `WriteCallback.writeComplete`（[WriteEntryProcessorV3.java:68-99](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/WriteEntryProcessorV3.java#L68-L99)）在 Bookie 完成写入后构造 `AddResponse` 并发送，同时记录 `addEntry` 的成功/失败延迟统计。

`BookieImpl`（[BookieImpl.java:89](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L89)）的写入口：

| 方法 | 位置 | 说明 |
|---|---|---|
| `recoveryAddEntry` | [BookieImpl.java:1024-1051](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1024-L1051) | 恢复流程使用，允许写入已 fence 的 Ledger；同样 `synchronized (handle)` |
| `addEntry` | [BookieImpl.java:1112-1143](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1112-L1143) | 普通写：`getLedgerForEntry` → `synchronized (handle)` → `isFenced()` 检查 → `addEntryInternal` |
| `getLedgerForEntry` | [BookieImpl.java:955-960](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L955-L960) | 从 `entry` 头部读 `ledgerId`，`handles.getHandle(ledgerId, masterKey, false)` |
| `getJournal` | [BookieImpl.java:962-964](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L962-L964) | `journals.get(MathUtils.signSafeMod(ledgerId, journals.size()))`，按 `ledgerId` 绑定 journal 目录 |
| `addEntryInternal` | [BookieImpl.java:980-1016](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L980-L1016) | **先写 LedgerStorage，再写 Journal** |

两段核心摘录：

```java
// BookieImpl#addEntry — 1112-1143（节选）
LedgerDescriptor handle = getLedgerForEntry(entry, masterKey);
synchronized (handle) {                               // 同一 Ledger 的写入串行化
    if (handle.isFenced()) {
        throw BookieException.create(BookieException.Code.LedgerFencedException);
    }
    entrySize = entry.readableBytes();
    addEntryInternal(handle, entry, ackBeforeSync, cb, ctx, masterKey);
}
```

```java
// BookieImpl#addEntryInternal — 980-1016（节选）
long entryId = handle.addEntry(entry);                // 1) 先写 LedgerStorage（writeCache / memTable）

if (masterKeyCache.get(ledgerId) == null) {
    // 首次见到该 Ledger 时，把 masterKey（以及 fence / explicitLAC）作为元数据 Entry 记入 Journal，供回放重建
    ...
}

if (!writeDataToJournal) {                            // journalWriteData=false 时直接成功返回
    cb.writeComplete(0, ledgerId, entryId, null, ctx);
    ...
    return;
}

getJournal(ledgerId).logAddEntry(entry, ackBeforeSync, cb, ctx); // 2) 再写 Journal（WAL）队列
```

源码中的注释给出了顺序的原因（[BookieImpl.java:988-989](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L988-L989) 原文）：

> `journal addEntry should happen after the entry is added to ledger storage. otherwise the journal entry can potentially be rolled before the ledger is created in ledger storage.`

即：先确保 LedgerStorage 里已经有了该 Ledger 的状态（如首次创建时的元数据），再写 Journal，避免 Journal 滚动/回放时 Ledger 在存储侧尚不存在。

> 版本差异：文章引用 `BookieImpl#addEntry` 的 `synchronized` 在 1067 行、`addEntryInternal` 先写 LedgerStorage 在 930 行、`Journal extends BookieCriticalThread`；本地最新代码分别是 1119 行、984 行，且 `Journal` 改为组合 `BookieCriticalThread thread`（详见第 8 章）。

### 4.4 LedgerDescriptor 与 HandleFactory

`LedgerDescriptor` 是 Bookie 内"单个 Ledger 句柄"的抽象（[LedgerDescriptor.java:37-93](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptor.java#L37-L93)），有两个实现：

| 实现 | 位置 | 能力 |
|---|---|---|
| `LedgerDescriptorImpl` | [LedgerDescriptorImpl.java:40](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptorImpl.java#L40) | 读写：`addEntry` → `ledgerStorage.addEntry(entry)`（[150-158](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptorImpl.java#L150-L158)）；`readEntry` → `ledgerStorage.getEntry(ledgerId, entryId)`（[161-163](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptorImpl.java#L161-L163)） |
| `LedgerDescriptorReadOnlyImpl` | [LedgerDescriptorReadOnlyImpl.java:30-49](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptorReadOnlyImpl.java#L30-L49) | 继承前者，把 `setFenced` / `addEntry` / `checkAccess` 全部重写为抛出 `IOException("Invalid action on read only descriptor")` |

`HandleFactoryImpl`（[HandleFactoryImpl.java:31](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L31)）维护两个并发 Map：

- `ledgers`：可写句柄缓存，`getHandle` 创建 `LedgerDescriptorImpl` 并调用 `checkAccess(masterKey)` 校验密码（[HandleFactoryImpl.java:54-72](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L54-L72)）；
- `readOnlyLedgers`：只读句柄缓存，`getReadOnlyHandle` 先确认 `ledgerExists` 再创建只读描述符（[HandleFactoryImpl.java:75-84](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L75-L84)）；
- 额外还有一个 `recentlyFencedAndDeletedLedgers` 缓存（7 天），用于防止"fence 后删除"与"旧客户端继续写"之间的竞态（[HandleFactoryImpl.java:35-41](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L35-L41)）。

```mermaid
%%{init: {'look': 'handDrawn'}}%%
flowchart LR
    BI["BookieImpl.addEntry"] --> GFE["getLedgerForEntry: entry 头部读 ledgerId"]
    GFE --> HF["HandleFactoryImpl.getHandle(ledgerId, masterKey, false)"]
    HF --> MAP{"ledgers 缓存命中?"}
    MAP -- 否 --> CREATE["LedgerDescriptor.create -> new LedgerDescriptorImpl + setMasterKey"]
    MAP -- 是 --> CHK["handle.checkAccess(masterKey)"]
    CREATE --> CHK
    CHK --> SYNC["synchronized(handle)"]
    SYNC --> AL["LedgerDescriptorImpl.addEntry"] --> LS["ledgerStorage.addEntry(entry)"]
    BI2["BookieImpl.readEntry"] --> GH["handles.getReadOnlyHandle(ledgerId)"] --> RO["LedgerDescriptorReadOnlyImpl"]
    RO --> RE["ledgerStorage.getEntry(ledgerId, entryId)"]
```

### 4.5 DbLedgerStorage 写路径

`DbLedgerStorage`（[DbLedgerStorage.java:81](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L81)）把多个 ledger 目录映射为多个 `SingleDirectoryDbLedgerStorage`：

- 目录级分片：`ledgerStorageList.get(MathUtils.signSafeMod(ledgerId, numberOfDirs))`（[DbLedgerStorage.java:429-431](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L429-L431)）；
- 入口委托：`addEntry` 从 `entry` 读 `ledgerId` 后交给对应目录的 `SingleDirectoryDbLedgerStorage.addEntry`（[DbLedgerStorage.java:353-357](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L353-L357)）；
- 每目录构造：`WriteCache(max/2)` 与 `WriteCacheBeingFlushed(max/2)`、`ReadCache`、`LedgerMetadataIndex`、`EntryLocationIndex`（RocksDB）以及 `EntryLogger`（默认 `DefaultEntryLogger`，`dbStorage_directIOEntryLogger=true` 时用 `DirectEntryLogger`）（[SingleDirectoryDbLedgerStorage.java:154-236](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L154-L236)、[DbLedgerStorage.java:198-240](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L198-L240)）；
- 缓存预算默认各占最大直接内存的 1/4：`DEFAULT_WRITE_CACHE_MAX_SIZE_MB` / `DEFAULT_READ_CACHE_MAX_SIZE_MB`（[DbLedgerStorage.java:99-103](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L99-L103)），实际单目录 `writeCacheSize` 还会按目录数均分（[DbLedgerStorage.java:174-175](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L174-L175)）。

```mermaid
%%{init: {'look': 'handDrawn'}}%%
sequenceDiagram
    autonumber
    participant R as 请求线程（WriteEntryProcessorV3）
    participant B as BookieImpl
    participant DB as DbLedgerStorage
    participant SD as SingleDirectoryDbLedgerStorage
    participant EX as 后台 flush 线程（executor）
    participant EL as EntryLogger(EntryLog)
    participant IDX as EntryLocationIndex(RocksDB)
    participant J as Journal
    R->>B: addEntry(entry)
    B->>B: synchronized(handle)
    B->>DB: ledgerStorage.addEntry(entry)
    DB->>SD: addEntry（signSafeMod 选目录）
    SD->>SD: writeCache.put(ledgerId, entryId, entry)
    alt put 成功
        SD->>SD: updateCachedLacIfNeeded
    else writeCache 已满
        SD->>EX: triggerFlushAndAddEntry：提交 flush 并轮询重试 put
        EX->>SD: checkpoint()：swapWriteCache
        EX->>EL: 批量 addEntry + flush（forceWrite）
        EX->>IDX: addLocation(batch) + batch.flush()
        SD->>SD: put 成功后返回
    end
    SD-->>DB: entryId
    DB-->>B: entryId
    B->>J: logAddEntry(entry, ackBeforeSync, cb)
    J-->>R: （经 Journal/ForceWriteThread）writeComplete → 响应客户端
```

### 4.6 SingleDirectoryDbLedgerStorage 的 writeCache 与 checkpoint

**写入阶段**：[SingleDirectoryDbLedgerStorage.java:468-514](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L468-L514) 是全流程的核心。它先做乐观读 `writeCacheRotationLock`（避免每次都加读锁），`writeCache.put` 成功即返回；若 `stamp` 失效（说明此刻正在 `swapWriteCache`）或 `put` 失败（缓存满），则加读锁重试或走 `triggerFlushAndAddEntry`。

```java
// SingleDirectoryDbLedgerStorage#addEntry — 468-514（节选）
long ledgerId = entry.getLong(entry.readerIndex());
long entryId = entry.getLong(entry.readerIndex() + 8);
long lac = entry.getLong(entry.readerIndex() + 16);

long stamp = writeCacheRotationLock.tryOptimisticRead();
boolean inserted = false;
if (stamp != 0) {
    inserted = writeCache.put(ledgerId, entryId, entry);       // 先入 writeCache（内存）
}
if (stamp == 0 || !writeCacheRotationLock.validate(stamp)) {   // 期间发生了 swap
    stamp = writeCacheRotationLock.readLock();
    try {
        inserted = writeCache.put(ledgerId, entryId, entry);   // 读锁下重试
    } finally {
        writeCacheRotationLock.unlockRead(stamp);
    }
}
if (!inserted) {
    triggerFlushAndAddEntry(ledgerId, entryId, entry);         // 缓存满：触发 flush 并轮询重试
}
updateCachedLacIfNeeded(ledgerId, lac);                        // 更新 TransientLedgerInfo 缓存的 LAC
return entryId;
```

**缓存满时的限流**：`triggerFlushAndAddEntry`（[SingleDirectoryDbLedgerStorage.java:516-565](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L516-L565)）在 `maxThrottleTimeNanos` 内循环：

1. 如果没有正在进行的 flush 且尚未触发，则用 `executor.execute(this::flush)` 在后台线程提交一次 `flush()`（single-thread executor）；
2. 在读锁内反复尝试 `writeCache.put(...)`，每轮失败后 `Thread.sleep(1)` 等 `swapWriteCache` 腾出空间；
3. 超时仍放不进去，则抛出 `OperationRejectedException`（[564 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L564)），上层 `WriteEntryProcessorV3` 映射为 `ETOOMANYREQUESTS`。

这就是文章所说的"写入线程与刷盘线程隔离"：写线程只向缓存 `put`，满时被短暂节流等待刷盘切换缓存；真正的落盘由后台线程完成。

**flush 与 checkpoint**：`flush()` 本身很短（[SingleDirectoryDbLedgerStorage.java:909-916](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L909-L916)），只是构造 checkpoint 并调用核心方法 `checkpoint(cp)`：

```java
// SingleDirectoryDbLedgerStorage#flush — 909-916
@Override
public void flush() throws IOException {
    Checkpoint cp = checkpointSource.newCheckpoint();
    checkpoint(cp);
    if (singleLedgerDirs) {
        checkpointSource.checkpointComplete(cp, true);
    }
}
```

`checkpoint(Checkpoint)`（[SingleDirectoryDbLedgerStorage.java:790-886](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L790-L886)）的步骤：

| 步骤 | 行号 | 动作 |
|---|---|---|
| 1 | 792-795 | 若 `lastCheckpoint > 传入 checkpoint` 直接返回（水位线判断） |
| 2 | 798 | `flushMutex.lock()`：同一时刻只允许一个 flush |
| 3 | 809-814 | `writeCache.isEmpty()` 则返回；否则 `swapWriteCache()` 交换两个写缓存 |
| 4 | 824-828 | try-with-resources 创建 `Batch`，遍历 `writeCacheBeingFlushed`：`entryLogger.addEntry(ledgerId, entry)` 并把返回的 `location` 用 `entryLocationIndex.addLocation(batch, ledgerId, entryId, location)` 写入 RocksDB batch |
| 5 | 831 | `entryLogger.flush()`：`EntryLogManagerBase#flush` → `flushLogChannel` → `BufferedChannel#flushAndForceWrite` → `fileChannel.force`（见 4.9 节与 [EntryLogManagerBase.java:120-131](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L120-L131)） |
| 6 | 835-841 | `batch.flush()` 把本批索引写入 RocksDB；`Batch` 离开 try-with-resources 块时自动关闭 |
| 7 | 844 | `ledgerIndex.flush()`：Ledger 元数据索引刷盘 |
| 8 | 847-850 | `lastCheckpoint = thisCheckpoint`；`writeCacheBeingFlushed.clear()` |
| 9 | 866-884 | finally 中异步清理已删除 Ledger 的索引、`isFlushOngoing.set(false)`、`flushMutex.unlock()` |

`swapWriteCache` 是 `writeCacheBeingFlushed` 二元互换（[SingleDirectoryDbLedgerStorage.java:891-907](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L891-L907)）：

```java
private void swapWriteCache() {
    long stamp = writeCacheRotationLock.writeLock();
    try {
        WriteCache tmp = writeCacheBeingFlushed;
        writeCacheBeingFlushed = writeCache;   // 正在写入的变成"刷盘中"
        writeCache = tmp;                      // 空缓存变成新的"正在写入"
        isFlushOngoing.set(true);
        hasFlushBeenTriggered.set(false);
    } finally {
        writeCacheRotationLock.unlockWrite(stamp);
    }
}
```

两个关键推论：

- **写入低抖动**：交换只需要一次写锁，刷盘期间写线程继续往新的 `writeCache` 写，不被磁盘 IO 阻塞（除非新的缓存也满）。
- **读必须查两份写缓存**：`doGetEntry` 先查 `writeCache` 再查 `writeCacheBeingFlushed`，否则正在刷盘的那批数据会"消失"（见 5.4 节 [SingleDirectoryDbLedgerStorage.java:607-619](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L607-L619)）。
- **`flush()` 与 `entryLogger.flush()` 语义不同**：前者是 LedgerStorage 的完整刷新流程（写 EntryLog + 索引并 force）；后者仅作用于 EntryLogger 的当前/channel 缓冲（文章也提示了这一点）。

### 4.7 SortedLedgerStorage 与 EntryMemTable

`SortedLedgerStorage`（[SortedLedgerStorage.java:52-55](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L52-L55)）实现 `LedgerStorage, CacheCallback, SkipListFlusher, CompactableLedgerStorage, DefaultEntryLogger.EntryLogListener`，内部组合 `EntryMemTable memTable` 与 `InterleavedLedgerStorage interleavedLedgerStorage`（[SortedLedgerStorage.java:56-61](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L56-L61)）。默认 `EntryMemTable`；`entryLogPerLedgerEnabled=true` 时改用 `EntryMemTableWithParallelFlusher`（见 [SortedLedgerStorage.java:113-118](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L113-L118)）。

**写路径**：

```java
// SortedLedgerStorage#addEntry — 194-203
@Override
public long addEntry(ByteBuf entry) throws IOException {
    long ledgerId = entry.getLong(entry.readerIndex() + 0);
    long entryId = entry.getLong(entry.readerIndex() + 8);
    long lac = entry.getLong(entry.readerIndex() + 16);

    memTable.addEntry(ledgerId, entryId, entry.nioBuffer(), this);  // 只进内存跳表
    interleavedLedgerStorage.ledgerCache.updateLastAddConfirmed(ledgerId, lac);
    return entryId;
}
```

`EntryMemTable`（[EntryMemTable.java:48](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L48)）的数据结构与关键逻辑：

| 元素 | 位置 | 说明 |
|---|---|---|
| `EntrySkipList extends ConcurrentSkipListMap<EntryKey, EntryKeyValue>` | [EntryMemTable.java:52-85](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L52-L85) | key 与 value 相同（`putIfAbsent(v, v)`），排序由 `EntryKey.COMPARATOR` 决定，即按 `(ledgerId, entryId)` 有序 |
| `volatile EntrySkipList kvmap` / `snapshot` | [EntryMemTable.java:87-90](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L87-L90) | 当前写入表与刷盘快照 |
| `ReentrantReadWriteLock lock` | [EntryMemTable.java:95](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L95) | 保护 `kvmap` 与 `snapshot` 的交换、清理 |
| `skipListSizeLimit` | [EntryMemTable.java:100](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L100)、[ServerConfiguration.java:2307-2309](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2307-L2309) | 默认 64MB |
| `skipListSemaphore = new Semaphore(skipListSizeLimit * 2)` | [EntryMemTable.java:137-138](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L137-L138) | 为"正在刷盘的 snapshot + 正在写入的 kvmap"预留 2 倍额度，对应文章说的"最多兜住约 128MB 写入缓存" |

**addEntry 的并发语义**（[EntryMemTable.java:295-338](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L295-L338)）：

```java
public long addEntry(long ledgerId, long entryId, final ByteBuffer entry, final CacheCallback cb) throws IOException {
    if (isSizeLimitReached() || (!previousFlushSucceeded.get())) {   // 达到 64MB 或上次 flush 失败
        Checkpoint cp = snapshot();                                  // 在写锁下交换 kvmap/snapshot
        if ((null != cp) || (!previousFlushSucceeded.get())) {
            cb.onSizeLimitReached(cp);                               // 回调 SortedLedgerStorage 调度后台刷盘
        }
    }
    final int len = entry.remaining();
    if (!skipListSemaphore.tryAcquire(len)) {                        // 内存预算不足：按字节数阻塞限流
        ...
        skipListSemaphore.acquireUninterruptibly(len);
    }
    this.lock.readLock().lock();                                     // 写入用读锁
    try {
        EntryKeyValue toAdd = cloneWithAllocator(ledgerId, entryId, entry);
        size = internalAdd(toAdd);                                   // kvmap.putIfAbsent(toAdd, toAdd)
        ...
    } finally {
        this.lock.readLock().unlock();
    }
    ...
}
```

写入路径只持**读锁**，因为并发安全由 `ConcurrentSkipListMap` 自身的 `putIfAbsent` 保证（[EntryMemTable.java:345-352](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L345-L352)）；读写锁只在 `snapshot()` 交换 `kvmap`/`snapshot` 的瞬间（写锁，[166-197 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L166-L197)）、`clearSnapshot()`（写锁，[275-286 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L275-L286)）以及读取 `kvmap`/`snapshot`（读锁，[384-408 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L384-L408)）时起互斥作用。这正好回答了文章里的"为什么写入反而是读锁"。

**flush 与快照**：

- `onSizeLimitReached`（[SortedLedgerStorage.java:301-330](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L301-L330)）在后台 scheduler 中执行：`prepareEntryMemTableFlush()` → `memTable.flush(SortedLedgerStorage.this)` → `commitEntryMemTableFlush()`，成功则 `checkpointer.startCheckpoint(cp)`；失败则 `stateManager.transitionToReadOnlyMode()`。
- `EntryMemTable.flush(flusher, checkpoint)`（[EntryMemTable.java:219-231](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L219-L231)）先 `flushSnapshot(flusher, checkpoint)`，再尝试 `snapshot(checkpoint)`，若又产生新快照则继续 `flushSnapshot`。
- `flushSnapshot`（[EntryMemTable.java:241-268](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L241-L268)）只有当 `snapshot.cp < checkpoint` 才刷，遍历 `keyValues`，同一 Ledger 只切换时调用一次 `flusher.process(ledger, entryId, value)`；最后 `clearSnapshot(keyValues)`。
- `SortedLedgerStorage.process`（[SortedLedgerStorage.java:288-292](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L288-L292)）把批次中的每个 Entry 交给 `interleavedLedgerStorage.processEntry(ledgerId, entryId, buffer, false)`（`rollLog=false`）。

> 文章的原话是"EntryMemTable 所谓的 flush 只是把内存数据刷新到 InterleavedLedgerStorage 组件中"——这与本地代码一致：`SortedLedgerStorage.process` 只写到 EntryLog + `LedgerCache`，并不保证立刻 fsync；真正的 checkpoint 由 `SortedLedgerStorage.checkpoint`（[262-266 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L262-L266)）完成：`memTable.flush` → `prepareSortedLedgerStorageCheckpoint(numBytesFlushed)` → `interleavedLedgerStorage.checkpoint(checkpoint)`。

`InterleavedLedgerStorage` 的写入与落盘：

```java
// InterleavedLedgerStorage#processEntry — 549-565（节选）
somethingWritten.set(true);
long pos = entryLogger.addEntry(ledgerId, entry, rollLog);    // 追加到 EntryLog，返回 location
ledgerCache.putEntryOffset(ledgerId, entryId, pos);            // 记录 (ledgerId, entryId) -> location
```

`checkpoint` / `flush` 走 `flushOrCheckpoint`（[InterleavedLedgerStorage.java:448-478](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L448-L478)）：先 `ledgerCache.flushLedger(true)`，checkpoint 分支调用 `entryLogger.checkpoint()`（只刷已滚动日志），flush 分支调用 `entryLogger.flush()`；`flush()` 还由 `somethingWritten` 标志避免空刷（[490-495 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L490-L495)）。EntryLog 写满滚动时触发 `onRotateEntryLog` → `checkpointer.startCheckpoint(cp)`（[568-577 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L568-L577)）。

```mermaid
%%{init: {'look': 'handDrawn'}}%%
flowchart TD
    A["SortedLedgerStorage.addEntry"] --> B["EntryMemTable.addEntry"]
    B --> C{"kvmap 大小达 64MB<br/>或上次 flush 失败?"}
    C -- 是 --> D["snapshot() 交换 kvmap 与 snapshot"]
    D --> E["onSizeLimitReached(cp) → 后台 scheduler 调度"]
    C -- 否 --> F["skipListSemaphore 按字节限流"]
    E --> F
    F --> G["读锁内 kvmap.putIfAbsent（按 ledgerId/entryId 有序）"]
    E --> H["后台: memTable.flush → flushSnapshot"]
    H --> I["按 key 顺序遍历 snapshot → SortedLedgerStorage.process"]
    I --> J["InterleavedLedgerStorage.processEntry"]
    J --> K["entryLogger.addEntry(EntryLog) + ledgerCache.putEntryOffset(页索引)"]
    K --> L["commitEntryMemTableFlush 成功后 startCheckpoint(cp)"]
    L --> M["SortedLedgerStorage.checkpoint: prepareSortedLedgerStorageCheckpoint + interleaved.checkpoint"]
```

### 4.8 LedgerCache 页式索引

`SortedLedgerStorage` / `InterleavedLedgerStorage` 不使用 RocksDB，而是 `LedgerCacheImpl`（[LedgerCacheImpl.java:42](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerCacheImpl.java#L42)）维护的页式索引（文章称其为"Java 引擎实现的 KV"，更准确地说它是**内存页 LRU + 磁盘页文件**，并非通用 KV 引擎）。

```java
// LedgerCacheImpl 构造 — 54-62
public LedgerCacheImpl(ServerConfiguration conf, SnapshotMap<Long, Boolean> activeLedgers,
                       LedgerDirsManager ledgerDirsManager, StatsLogger statsLogger) throws IOException {
    this.pageSize = conf.getPageSize();            // 默认 8192 字节（ServerConfiguration:727-729）
    this.entriesPerPage = pageSize / 8;            // 每个 Entry 在页内占 8 字节：1024 条/页
    this.indexPersistenceManager = new IndexPersistenceMgr(pageSize, entriesPerPage, conf, activeLedgers,
            ledgerDirsManager, statsLogger);
    this.indexPageManager = new IndexInMemPageMgr(pageSize, entriesPerPage, conf,
            indexPersistenceManager, statsLogger);
}
```

- `IndexPersistenceMgr`：负责索引页面落盘与加载（`openFileLimit` 默认 20000，[ServerConfiguration.java:708-709](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L708-L709)）。
- `IndexInMemPageMgr`：内存页缓存，`InMemPageCollection` 使用 `LinkedHashMap(16, 0.75f, true)` 实现访问序 LRU（[IndexInMemPageMgr.java:72](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L72)）；`pageLimit` 未配置（`pageLimit <= 0`，默认 -1，[ServerConfiguration.java:729-731](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L729-L731)）时按 `(maxDirectMemory / 3) / pageSize` 计算（[IndexInMemPageMgr.java:352-356](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L352-L356)）。
- `LedgerEntryPage`：单页抽象，每个索引项占 8 字节（`indexEntrySize = 8`，[LedgerEntryPage.java:40](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerEntryPage.java#L40)），页内偏移 `offsetInPage * 8`（`setOffset`/`getOffset` 见 [163-179 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerEntryPage.java#L163-L179)）。

```java
// IndexInMemPageMgr#putEntryOffset — 564-580（节选）
int offsetInPage = (int) (entry % entriesPerPage);      // 页内逻辑下标
long pageEntry = entry - offsetInPage;                  // 该页的首个 entryId
LedgerEntryPage lep = getLedgerEntryPage(ledger, pageEntry); // 先查内存 LRU，未命中从磁盘加载
lep.setOffset(offset, offsetInPage * LedgerEntryPage.getIndexEntrySize()); // 写 8 字节 location
```

读取是逆过程 [IndexInMemPageMgr.java:583-596](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L583-L596)：

```java
int offsetInPage = (int) (entry % entriesPerPage);
long pageEntry = entry - offsetInPage;
LedgerEntryPage lep = getLedgerEntryPage(ledger, pageEntry);
return lep.getOffset(offsetInPage * LedgerEntryPage.getIndexEntrySize());
```

举例：`pageSize=8192`、`entry=1025` 时，`entriesPerPage=1024`，`offsetInPage=1`，`pageEntry=1024`，页内字节偏移 `1 * 8 = 8`。

### 4.9 Journal WAL 与 Group Commit

Journal 是写入延迟与可靠性的核心。对应源码：[Journal.java:70](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L70)（`public class Journal implements CheckpointSource`）。

**1）入队：`logAddEntry`**（[Journal.java:923-945](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L923-L945)）

```java
public void logAddEntry(long ledgerId, long entryId, ByteBuf entry,
                        boolean ackBeforeSync, WriteCallback cb, Object ctx) throws InterruptedException {
    entry.retain();                                                   // 引用计数保留，异步写完后释放
    journalStats.getJournalQueueSize().inc();
    memoryLimitController.reserveMemory(entry.readableBytes());       // Journal 内存上限限流（阻塞）
    queue.put(QueueEntry.create(entry, ackBeforeSync, ledgerId, entryId, cb, ctx,
            MathUtils.nowInNano(), journalStats.getJournalAddEntryStats(), callbackTime));
}
```

- 队列类型：`BlockingMpscQueue`（`busyWaitEnabled=true`）或 `BatchedArrayBlockingQueue`（默认），容量 `journalQueueSize` 默认 10000（[Journal.java:670-677](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L670-L677)、[ServerConfiguration.java:970-972](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L970-L972)）。
- 内存上限：`journalMaxMemorySizeMb` 默认取最大直接内存的 5%，并按 journal 目录数均分（[Journal.java:680-681](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L680-L681)、[ServerConfiguration.java:991-996](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L991-L996)）。
- 注意：在本地 4.18 中 `Journal` **不再**继承 `BookieCriticalThread`，而是持有 `private BookieCriticalThread thread`（[Journal.java:75](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L75)），由 `start()` 创建并启动执行 `run()`（[Journal.java:1332-1336](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1332-L1336)）；`BookieImpl.run()` 启动所有 journal（[BookieImpl.java:863-869](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L863-L869)）。

**2）Journal 写线程：`run()`**（[Journal.java:989-1270](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L989-L1270)）

```mermaid
%%{init: {'look': 'handDrawn'}}%%
sequenceDiagram
    autonumber
    participant Caller as BookieImpl.addEntryInternal
    participant Q as Journal.queue
    participant JW as Journal 写线程(run)
    participant BC as BufferedChannel(writeBuffer)
    participant FWT as ForceWriteThread
    participant CB as WriteCallback
    Caller->>Q: logAddEntry(entry, ackBeforeSync, cb)
    JW->>Q: takeAll / pollAll（组提交等待最多 groupWait）
    JW->>BC: 写入 4 字节长度 + entry 字节（仅到内存写缓冲）
    alt shouldFlush（maxGroupWait / buffered 阈值 / 队列空）
        JW->>BC: flush()（写缓冲 → 文件系统 page cache）
        alt !syncData 或 ackBeforeSync
            JW->>CB: writeComplete()（已到 page cache，未 fsync）
        else syncData 且非 ackBeforeSync
            JW->>FWT: put(ForceWriteRequest)
            FWT->>FWT: logFile.forceWrite(false) → fileChannel.force(false)
            FWT->>CB: writeComplete()（已 fsync）
        end
    end
```

关键代码（[Journal.java:1088-1187](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1088-L1187) 节选）：

```java
if (numEntriesToFlush > 0) {
    boolean shouldFlush = false;
    // 1) 最老的待刷 Entry 超过 maxGroupWait（默认 2ms）
    if (maxGroupWaitInNanos > 0 && !groupWhenTimeout
            && (MathUtils.elapsedNanos(toFlush.get(0).enqueueTime) > maxGroupWaitInNanos)) {
        groupWhenTimeout = true;
    } else if (maxGroupWaitInNanos > 0 && groupWhenTimeout
            && (qe == null || MathUtils.elapsedNanos(qe.enqueueTime) < maxGroupWaitInNanos)) {
        groupWhenTimeout = false; shouldFlush = true;
        ...
    } else if (qe != null
            && ((bufferedEntriesThreshold > 0 && toFlush.size() > bufferedEntriesThreshold)
            || (bc.position() > lastFlushPosition + bufferedWritesThreshold))) {
        // 2) 待刷字节超过 journalBufferedWritesThreshold（默认 512KB）或条目数超过阈值
        groupWhenTimeout = false; shouldFlush = true;
        ...
    } else if (qe == null && flushWhenQueueEmpty) {
        // 3) 队列为空且 flushWhenQueueEmpty=true（默认 false）
        groupWhenTimeout = false; shouldFlush = true;
        ...
    }

    if (shouldFlush) {
        ...
        bc.flush();                                   // 只写 page cache，不保证落盘
        for (int i = 0; i < toFlush.size(); i++) {
            QueueEntry entry = toFlush.get(i);
            if (entry != null && (!syncData || entry.ackBeforeSync)) {
                ... entry.run();                      // 非 syncData 或 DEFERRED_SYNC：此时就回调
            }
        }
        ...
        boolean shouldRolloverJournal = (lastFlushPosition > maxJournalSize);
        if (syncData                                  // 默认 true
                || shouldRolloverJournal
                || (System.currentTimeMillis() - lastFlushTimeMs >= journalPageCacheFlushIntervalMSec)) {
            forceWriteRequests.put(createForceWriteRequest(logFile, logId, lastFlushPosition,
                    toFlush, shouldRolloverJournal)); // 交给 ForceWriteThread 真正 fsync
            lastFlushTimeMs = System.currentTimeMillis();
        }
        ...
        if (shouldRolloverJournal) {
            logFile = null;                           // 下轮创建新文件；旧文件由 ForceWriteRequest 关闭
            continue;
        }
    }
}
```

**3）真正 fsync：`ForceWriteThread`**（[Journal.java:465-565](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L465-L565)）

- `ForceWriteThread.run`（485-543）：`forceWriteRequests.takeAll(localRequests)` 取一批请求 → `syncJournal(lastRequest)` → 依次 `req.process(writeHandlers)` 触发回调。
- `syncJournal`（545-557）→ `lastRequest.flushFileToDisk()` → `logFile.forceWrite(false)`（[Journal.java:398-403](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L398-L403)）→ [JournalChannel.java:42](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/JournalChannel.java#L42) 的 `bc` → `BufferedChannel#forceWrite`（[BufferedChannel.java:246-275](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L246-L275)）→ `fileChannel.force(forceMetadata)` → 更新 `lastLogMark`（[Journal.java:551](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L551)）。
- `ForceWriteRequest.process`（380-396）在 fsync 成功后依次 `qe.run()`（`QueueEntry` 负责执行回调并记录延迟），随后 `WriteHandlers.flushPendingResponse()` 合并回包。
- 最新代码里 `Journal.run` 改用双缓冲重载 `bc.write(lenBuff, qe.entry)`（[Journal.java:1238](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1238)），把 4 字节长度前缀和 entry 本体放在**同一次加锁**内写入 `BufferedChannel`（[BufferedChannel.java:137-147](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L137-L147)）；`BufferedChannel.write` 也相应拆分出 `copyIntoWriteBuffer` / `updatePositionAndFlushIfNeeded` 两个辅助方法（[BufferedChannel.java:117-178](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L117-L178)）。

**4）Journal 的关键配置**（均在 [ServerConfiguration.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java)）：

| 配置键 | 默认值 | 作用 | 位置 |
|---|---|---|---|
| `journalWriteData` | `true` | 是否写 Journal；关闭后写完 LedgerStorage 直接回调，有丢数据风险 | [L2388-2390](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2388-L2390) |
| `journalSyncData` | `true` | 回调前是否 fsync Journal | [L2377-2379](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2377-L2379) |
| `journalAdaptiveGroupWrites` | `true` | 是否启用组提交 | [L2428-2430](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2428-L2430) |
| `journalMaxGroupWaitMSec` | `2` | 组提交最长等待时间 | [L2447-2449](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2447-L2449) |
| `journalBufferedWritesThreshold` | 512KB | 组提交字节阈值 | [L2468-2470](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2468-L2470) |
| `journalBufferedEntriesThreshold` | `0` | 组提交条目阈值（0 表示不用） | [L2490-2492](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2490-L2492) |
| `journalFlushWhenQueueEmpty` | `false` | 队列空时是否立即 flush | [L2521-2523](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2521-L2523) |
| `journalMaxSizeMB` | `2048` | 单个 journal 文件滚动阈值 | [L844-846](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L844-L846) |
| `journalPreAllocSizeMB` | `16` | 预分配大小 | [L865-867](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L865-L867) |
| `journalWriteBufferSizeKB` | `64` | Journal 写缓冲 | [L874-876](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L874-L876) |
| `journalQueueSize` | `10000` | Journal 队列容量 | [L970-972](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L970-L972) |
| `journalPageCacheFlushIntervalMSec` | `1000` | `journalSyncData=false` 时触发 forceWrite 的间隔 | [L1015-1017](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L1015-L1017) |
| `journalMaxBackups` | `5` | 保留的历史 journal 文件数（GC） | [L894-896](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L894-L896) |
| `journalAlignmentSize` | `512` | Journal 写入对齐（边界填充） | [L916-918](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L916-L918) |

**回包语义小结**（与 `ackBeforeSync` 组合）：

| `journalSyncData` | `ackBeforeSync`（DEFERRED_SYNC） | 何时回调客户端 |
|---|---|---|
| `true`（默认） | `false` | `ForceWriteThread` 完成 `fileChannel.force` 之后（[Journal.java:517-522](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L517-L522)） |
| `true` | `true` | Journal 写线程 `bc.flush()` 之后（[Journal.java:1132-1143](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1132-L1143)），需后续 `forceLedger` 才保证落盘（[BookieImpl.java:1101-1107](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1101-L1107)） |
| `false` | 任意 | `bc.flush()` 之后即回调；`ForceWriteThread` 仍按 1s 或 rollover 定期 fsync |

### 4.10 SyncThread、checkpoint 与启动回放

这是文章表述容易误导的地方，单独展开。

**正常运行时**：在 [BookieImpl.java:470-491](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L470-L491) 中构造 `SyncThread` 并注入 `ledgerStorage.setCheckpointer(syncThread)`（[BookieImpl.java:502](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L502)）：

- 普通情况下（`SortedLedgerStorage` 默认路径），checkpoint 由 LedgerStorage 驱动：`EntryMemTable` 满 64MB 触发 `callbacks.onSizeLimitReached` → `SortedLedgerStorage` 后台 flush → `commitEntryMemTableFlush` 成功后 `checkpointer.startCheckpoint(cp)`（[SortedLedgerStorage.java:314-326](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L314-L326)、[InterleavedLedgerStorage.java:568-577](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L568-L577)）；`SyncThread.start()` 是空实现（[SyncThread.java:193-196](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SyncThread.java#L193-L196)）。
- 特例（`entryLogPerLedgerEnabled` 或 `DbLedgerStorage`）：`SyncThread.start()` 用 `executor.scheduleAtFixedRate` 每 `flushInterval`（默认 10000ms，[ServerConfiguration.java:651-653](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L651-L653)）执行 `doCheckpoint(checkpointSource.newCheckpoint())`（[BookieImpl.java:482-487](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L482-L487)）。

`SyncThread` 的全部逻辑集中在一个单线程调度器上（[SyncThread.java:61-196](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SyncThread.java#L61-L196)）：

```java
// SyncThread#checkpoint — 168-191（节选）
public void checkpoint(Checkpoint checkpoint) {
    if (null == checkpoint) return;
    try {
        ledgerStorage.checkpoint(checkpoint);            // 1) 刷 LedgerStorage：writeCache/memTable -> EntryLog + Index
    } catch (...) { ... }
    try {
        checkpointSource.checkpointComplete(checkpoint, true); // 2) 更新 journal 的 lastLogMark，并 GC 旧 journal 文件
    } catch (...) { ... }
}
```

**关键纠偏**：文章写"BookieImpl 中存在一个 SyncThread 对象……其逻辑为转写 journal 日志的数据到 entryLog 和 entryIndex"。按本地代码，这个说法不准确：

1. 转写 EntryLog 与 EntryIndex 的是 **LedgerStorage 自己的 checkpoint 实现**：`SingleDirectoryDbLedgerStorage.checkpoint`（[791-886 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L791-L886)）或 `SortedLedgerStorage` → `InterleavedLedgerStorage.checkpoint`（[SortedLedgerStorage.java:262-266](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L262-L266)、[InterleavedLedgerStorage.java:480-487](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L480-L487)）。数据来源是**内存中的 writeCache / memTable**，不是读取 journal 文件。
2. `SyncThread` 在 `checkpoint` 后调用 `checkpointSource.checkpointComplete(checkpoint, true)`。最新代码在 `Journal.checkpointComplete` 中加了 `checkpointLock` 与 `lastPersistedMark`（[Journal.java:632-633](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L632-L633)）：若传入 checkpoint 早于已持久化的 mark 直接跳过（防止 `lastLogMark` 回退，见 #4105），否则调用 `persistLastLogMark(mark)`（即 `mark.rollLog(mark)`）并删除早于 `lastLogMark` 的旧 journal 文件（保留 `maxBackupJournals=5` 个）——见 [Journal.java:786-821](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L786-L821)。
3. **Journal 文件的回放只发生在启动阶段**：`BookieImpl.start()` 先 `readJournal()`（[BookieImpl.java:687-694](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L687-L694)），对每个 journal 调 `replay()`（[BookieImpl.java:641-672](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L641-L672)），从 `lastLogMark` 记录的文件和偏移开始扫描：

```java
// BookieImpl#readJournal — 530-632（节选）
JournalScanner scanner = new JournalScanner() {
    @Override
    public void process(int journalVersion, long offset, ByteBuffer recBuff) throws IOException {
        long ledgerId = recBuff.getLong();
        long entryId = recBuff.getLong();
        if (entryId == METAENTRY_ID_LEDGER_KEY) { ... }        // 重建 masterKey
        else if (entryId == METAENTRY_ID_FENCE_KEY) { ... }    // 重建 fence 状态
        else if (entryId == METAENTRY_ID_LEDGER_EXPLICITLAC) { ... }
        else {
            ...
            LedgerDescriptor handle = handles.getHandle(ledgerId, key, true);
            recBuff.rewind();
            handle.addEntry(Unpooled.wrappedBuffer(recBuff));  // 回放：重新写入 LedgerStorage
        }
    }
};
for (Journal journal : journals) { replay(journal, scanner); }
```

回放完成后立即做一次完整 flush：`syncThread.requestFlush().get()`（[BookieImpl.java:696-706](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L696-L706)），随后才开始接受 IO。

```mermaid
%%{init: {'look': 'handDrawn'}}%%
flowchart LR
    subgraph Normal["运行期：LedgerStorage 驱动 / SyncThread 定时"]
        S1["onSizeLimitReached / 定时 flushInterval"] --> S2["SyncThread.doCheckpoint(cp)"]
        S2 --> S3["ledgerStorage.checkpoint(cp)"]
        S3 --> S4["Db: swapWriteCache + EntryLog + RocksDB<br/>Sorted: memTable.flush + Interleaved.checkpoint"]
        S4 --> S5["checkpointSource.checkpointComplete(cp, true)"]
        S5 --> S6["更新 lastLogMark，删除过期 journal 文件"]
    end
    subgraph Recovery["启动时：BookieImpl.start()"]
        R1["readJournal() 从 lastLogMark 扫描 journal"] --> R2["replay(): handle.addEntry(entry) 写回 LedgerStorage"]
        R2 --> R3["syncThread.requestFlush() 刷盘"]
        R3 --> R4["开始接受客户端请求"]
    end
```

### 4.11 写入流程总结

| # | 关键顺序点 | 证据 |
|---|---|---|
| 1 | `entryId` 由客户端在 `LedgerHandle` 内用 `++lastAddPushed` 分配 | [LedgerHandle.java:1722-1727](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1722-L1727) |
| 2 | 请求按 `ledgerId` 走 `OrderedExecutor.executeOrdered`，同 Ledger 保序 | [BookieRequestProcessor.java:458](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L458) |
| 3 | `BookieImpl.addEntry` 内 `synchronized(handle)` 二次保证单 Ledger 写串行 | [BookieImpl.java:1119](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1119) |
| 4 | 先写 LedgerStorage（内存 writeCache / memTable），再入 Journal 队列 | [BookieImpl.java:984](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L984)、[BookieImpl.java:1015](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1015) |
| 5 | LedgerStorage 的 addEntry 基本只碰内存（writeCache / 跳表），满时触发后台 flush 并节流重试 | [SingleDirectoryDbLedgerStorage.java:485-510](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L485-L510) |
| 6 | Journal 写线程只负责组批写入 page cache；fsync 由 `ForceWriteThread` 完成 | [Journal.java:1088-1187](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1088-L1187)、[Journal.java:485-557](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L485-L557) |
| 7 | 落盘后的真实数据在 EntryLog，索引在 EntryIndex；两者由后台 checkpoint 批量生成 | [SingleDirectoryDbLedgerStorage.java:824-844](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L824-L844) |
| 8 | 宕机恢复靠启动时 `readJournal()` 回放，不靠运行期 SyncThread | [BookieImpl.java:530-632](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L530-L632) |

## 5. 读取流程源码剖析

对应参考文章 第四章。读取链路比写入短，但涉及三层内存缓存、RocksDB 位置索引与 EntryLog 文件读取。

### 5.1 服务端读请求路由

入口仍是 [BookieRequestHandler.java:90-97](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestHandler.java#L90-L97) → [BookieRequestProcessor.java:327-329](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L327-L329) 分发到 `processReadRequestV3`（[BookieRequestProcessor.java:509-557](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L509-L557)）：

```java
private void processReadRequestV3(final Request r, final BookieRequestHandler requestHandler) {
    ExecutorService fenceThread = null == highPriorityThreadPool ? null :
            highPriorityThreadPool.chooseThread(requestHandler.ctx());

    final ReadEntryProcessorV3 read;
    final OrderedExecutor threadPool;
    if (RequestUtils.isLongPollReadRequest(r.getReadRequest())) {     // 长轮询读（读 LAC）
        ExecutorService lpThread = longPollThreadPool.chooseThread(requestHandler.ctx());
        read = new LongPollReadEntryProcessorV3(r, requestHandler, this, fenceThread, lpThread, requestTimer);
        threadPool = longPollThreadPool;
    } else {
        read = new ReadEntryProcessorV3(r, requestHandler, this, fenceThread);
        boolean isHighPriority = RequestUtils.isHighPriority(r)
                || hasFlag(r.getReadRequest(), ReadRequest.Flag.FENCE_LEDGER);
        if (isHighPriority) {
            threadPool = highPriorityThreadPool;                     // 恢复读 / fencing 读
        } else {
            threadPool = readThreadPool;                             // 普通读，默认 8 线程
        }
    }

    if (null == threadPool) {
        read.run();
    } else {
        try {
            threadPool.executeOrdered(r.getReadRequest().getLedgerId(), read); // 按 ledgerId 保序
        } catch (RejectedExecutionException e) {
            ... // 返回 ETOOMANYREQUESTS（见 541-555 行）
        }
    }
}
```

补充：

- **长轮询读**：`LongPollReadEntryProcessorV3 extends ReadEntryProcessorV3 implements Watcher<LastAddConfirmedUpdateNotification>`（[LongPollReadEntryProcessorV3.java:39](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/LongPollReadEntryProcessorV3.java#L39)），当读到 `LAST_ADD_CONFIRMED` 且请求带 `previousLAC` 时，可挂起等待 LAC 更新（[LongPollReadEntryProcessorV3.java:74-124](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/LongPollReadEntryProcessorV3.java#L74-L124)）。
- 读请求同样用 `OrderedExecutor.executeOrdered(ledgerId, ...)` 保持单 Ledger 顺序，普通读用 `readThreadPool`（默认 8 线程），高优先级读走 `highPriorityThreadPool`（默认 8 线程）。

### 5.2 ReadEntryProcessorV3 到 LedgerStorage

- `ReadEntryProcessorV3.run`（[ReadEntryProcessorV3.java:269-289](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/ReadEntryProcessorV3.java#L269-L289)）→ `executeOp`（[291-296 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/ReadEntryProcessorV3.java#L291-L296)）→ `getReadResponse()`（[194-266 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/ReadEntryProcessorV3.java#L194-L266)）。
- `getReadResponse` 先处理 `FENCE_LEDGER`（fencing 读），否则调用 `readEntry(...)`；`readEntry` 调用 `requestProcessor.getBookie().readEntry(ledgerId, entryId)` 并组装响应（[ReadEntryProcessorV3.java:167-189](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/ReadEntryProcessorV3.java#L167-L189)）：

```java
// ReadEntryProcessorV3#readEntry — 167-189（节选）
ByteBuf entryBody = requestProcessor.getBookie().readEntry(ledgerId, entryId);
if (null != fenceResult) {
    handleReadResultForFenceRead(entryBody, readResponseBuilder, entryId, startTimeSw);
    return null;
} else {
    try {
        readResponseBuilder.setBody(ByteBufUtil.getBytes(entryBody));
        if (readLACPiggyBack) {
            readResponseBuilder.setEntryId(entryId);
        } else {
            long knownLAC = requestProcessor.getBookie().readLastAddConfirmed(ledgerId);
            readResponseBuilder.setMaxLAC(knownLAC);      // 响应中顺带返回 Bookie 已知的 LAC
        }
        readResponseBuilder.setStatus(StatusCode.EOK);
        return readResponseBuilder;
    } finally {
        ReferenceCountUtil.release(entryBody);
    }
}
```

> LightProto 迁移后 `ReadResponse` 是直接可变的类型，不再有 `Builder` / `build()`；上面的 `readResponseBuilder` 参数类型就是 `ReadResponse`（详见 8.3 节）。

- `BookieImpl.readEntry`（[BookieImpl.java:1159-1188](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1159-L1188)）：`handles.getReadOnlyHandle(ledgerId)` → `handle.readEntry(entryId)` → 统计读延迟。
- `LedgerDescriptorImpl.readEntry`（[LedgerDescriptorImpl.java:161-163](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptorImpl.java#L161-L163)）直接委托 `ledgerStorage.getEntry(ledgerId, entryId)`，然后按 `LedgerStorage` 的具体实现分流：

```mermaid
%%{init: {'look': 'handDrawn'}}%%
flowchart TD
    A["ReadEntryProcessorV3.getReadResponse"] --> B["BookieImpl.readEntry(ledgerId, entryId)"]
    B --> C["handles.getReadOnlyHandle -> LedgerDescriptorReadOnlyImpl.readEntry"]
    C --> D["LedgerStorage.getEntry"]
    D --> E{"实现类型"}
    E -- "SortedLedgerStorage" --> F["SortedLedgerStorage.getEntry（5.3）"]
    E -- "DbLedgerStorage" --> G["DbLedgerStorage.getEntry -> getLedgerStorage(ledgerId)（5.4）"]
    G --> H["SingleDirectoryDbLedgerStorage.doGetEntry"]
    H --> I{"缓存命中?"}
    I -- "writeCache / writeCacheBeingFlushed / readCache" --> J["直接返回 ByteBuf"]
    I -- "未命中" --> K["entryLocationIndex.getLocation (RocksDB)"]
    K --> L["DefaultEntryLogger.readEntry -> internalReadEntry（5.5）"]
    L --> M["readCache.put + fillReadAheadCache"]
    M --> J
```

### 5.3 SortedLedgerStorage 的读取顺序

`SortedLedgerStorage.getEntry`（[SortedLedgerStorage.java:220-239](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L220-L239)）：

```java
@Override
public ByteBuf getEntry(long ledgerId, long entryId) throws IOException, BookieException {
    if (entryId == BookieProtocol.LAST_ADD_CONFIRMED) {
        return getLastEntryId(ledgerId);                 // 先查 memTable 最后一条，再回退 interleaved
    }
    ByteBuf buffToRet;
    try {
        buffToRet = interleavedLedgerStorage.getEntry(ledgerId, entryId);  // 先查已 flush 的数据
    } catch (Bookie.NoEntryException nee) {
        EntryKeyValue kv = memTable.getEntry(ledgerId, entryId);           // 未命中则查跳表内存
        if (null == kv) {
            // 可能在两次查询之间刚好被 flush，再查一次 interleaved；仍没有则抛出 NoEntryException
            buffToRet = interleavedLedgerStorage.getEntry(ledgerId, entryId);
        } else {
            buffToRet = kv.getValueAsByteBuffer();
        }
    }
    return buffToRet;
}
```

`InterleavedLedgerStorage.getEntry`（[InterleavedLedgerStorage.java:407-446](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L407-L446)）：

1. `entryId == LAST_ADD_CONFIRMED` 时先 `entryId = ledgerCache.getLastEntry(ledgerId)`（[412-414 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L412-L414)）；
2. `offset = ledgerCache.getEntryOffset(ledgerId, entryId)`（[420 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L420)）；`offset == 0` 抛 `NoEntryException`（[421-423 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L421-L423)）；
3. `entryLogger.readEntry(ledgerId, entryId, offset)` 从 EntryLog 读回数据（[436 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L436)）。

> 读取顺序是"**先 Interleaved，后 memTable**"而不是反过来：刚写入的 Entry 还只在 `EntryMemTable` 里，`InterleavedLedgerStorage.getEntry` 会因为 `LedgerCache` 里还查不到 offset 而抛 `NoEntryException`，从而落到 `memTable.getEntry`；已被 flush 的数据则在 `LedgerCache` 里能查到。若并发 flush 恰好发生在两次查询之间，代码再查一次 Interleaved 兜底。

### 5.4 SingleDirectoryDbLedgerStorage 的读取与预读

`DbLedgerStorage.getEntry`（[DbLedgerStorage.java:359-362](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L359-L362)）委托给当前 Ledger 对应的 `SingleDirectoryDbLedgerStorage.getEntry`（[SingleDirectoryDbLedgerStorage.java:567-578](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L567-L578)），核心是 `doGetEntry`（[SingleDirectoryDbLedgerStorage.java:580-663](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L580-L663)）：

| 顺序 | 条件 / 动作 | 行号 |
|---|---|---|
| 1 | `entryId == BookieProtocol.LAST_ADD_CONFIRMED`（-1）→ `getLastEntry(ledgerId)` | [586-588](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L586-L588) |
| 2 | 乐观读 `writeCacheRotationLock` 获取两个写缓存引用；若校验失败改用读锁 | [593-605](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L593-L605) |
| 3 | 查 `writeCache`（最新写入），命中即返回 | [607-612](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L607-L612) |
| 4 | 查 `writeCacheBeingFlushed`（正在刷盘的批次），命中即返回 | [614-619](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L614-L619) |
| 5 | 查预读缓存 `readCache`，命中即返回 | [623-628](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L623-L628) |
| 6 | 查 RocksDB 位置索引 `entryLocationIndex.getLocation(ledgerId, entryId)`；返回 0 则先 `throwIfLimbo` 再抛 `NoEntryException` | [632-646](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L632-L646) |
| 7 | `entryLogger.readEntry(ledgerId, entryId, entryLocation)` 读磁盘/当前写缓冲 | [648-654](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L648-L654) |
| 8 | 将读到的数据放入 `readCache`，并预读后续 Entry | [656-660](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L656-L660) |

```java
// SingleDirectoryDbLedgerStorage#doGetEntry — 580-663（节选）
if (entryId == BookieProtocol.LAST_ADD_CONFIRMED) {
    return getLastEntry(ledgerId);
}
...
ByteBuf entry = localWriteCache.get(ledgerId, entryId);              // 1) writeCache
if (entry != null) { ...; return entry; }
entry = localWriteCacheBeingFlushed.get(ledgerId, entryId);          // 2) 正在刷盘的缓存
if (entry != null) { ...; return entry; }
entry = readCache.get(ledgerId, entryId);                            // 3) readCache（预读结果）
if (entry != null) { ...; return entry; }

entryLocation = entryLocationIndex.getLocation(ledgerId, entryId);   // 4) RocksDB 位置索引
if (entryLocation == 0) {
    throwIfLimbo(ledgerId);
    throw new NoEntryException(ledgerId, entryId);
}
entry = entryLogger.readEntry(ledgerId, entryId, entryLocation);     // 5) EntryLog 读数据
readCache.put(ledgerId, entryId, entry);                             // 6) 放回 readCache

long nextEntryLocation = entryLocation + 4 /* size header */ + entry.readableBytes();
fillReadAheadCache(ledgerId, entryId + 1, nextEntryLocation);        // 7) 顺序预读
return entry;
```

**预读**：`fillReadAheadCache`（[SingleDirectoryDbLedgerStorage.java:665-712](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L665-L712)）从 `entryId + 1` 开始沿 EntryLog 连续读取，直到：

- 达到批量上限 `readAheadCacheBatchSize`（默认 100，[DbLedgerStorage.java:104-107](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L104-L107)）；或
- 预读数据量超过 `readCacheMaxSize / 2`（`maxReadAheadBytesSize = readCacheMaxSize / 2`，[SingleDirectoryDbLedgerStorage.java:190-191](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L190-L191)，`chargeReadAheadCache` 见 [714-723 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L714-L723)）；或
- 读到的 Entry 属于别的 Ledger 或跨越 EntryLog 文件（[675-696 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L675-L696)）。

因为 EntryLog 是按批次排序写入的、同一 Ledger 的 Entry 在局部连续，预读大概率连续命中，这就是"局部有序提升读性能"的落地方式。

> 文章提到"Broker 组件里还有一层缓存"——那属于 Pulsar ManagedLedger 侧（本仓库外）；在 BookKeeper Bookie 侧，读路径是 `writeCache → writeCacheBeingFlushed → readCache → RocksDB location index → EntryLogger`。

### 5.5 DefaultEntryLogger 读取 Entry

`DefaultEntryLogger.readEntry(ledgerId, entryId, entryLocation)`（[DefaultEntryLogger.java:834-843](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L834-L843)）→ `internalReadEntry`（[845-876](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L845-L876)）：

```java
private ByteBuf internalReadEntry(long ledgerId, long entryId, long location, boolean validateEntry)
        throws IOException, Bookie.NoEntryException {
    long entryLogId = logIdForOffset(location);          // location >> 32
    long pos = posForOffset(location);                   // location & 0xffffffffL

    BufferedReadChannel fc = getFCForEntryInternal(ledgerId, entryId, entryLogId, pos); // 按 logId 找/开 channel
    ByteBuf sizeBuff = readEntrySize(ledgerId, entryId, entryLogId, pos, fc);           // 从 pos-4 读 20 字节
    int entrySize = sizeBuff.getInt(0);                  // 前 4 字节 = entry 总长度
    if (validateEntry) {
        validateEntry(ledgerId, entryId, entryLogId, pos, sizeBuff); // 校验 ledgerId / entryId
    }

    ByteBuf data = allocator.buffer(entrySize, entrySize);
    int rc = readFromLogChannel(entryLogId, fc, data, pos);             // 从 pos 读 entry 本体
    if (rc != entrySize) {
        ReferenceCountUtil.release(data);
        throw new IOException("Bad entry read from log file id: " + entryLogId, ...);
    }
    data.writerIndex(entrySize);
    return data;
}
```

`location` 的拆解与 `20 字节` 的来历：

- `logIdForOffset(offset) = offset >> 32L`，`posForOffset(location) = location & 0xffffffffL`（[DefaultEntryLogger.java:700-706](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L700-L706)），对应写入时 `(logId << 32L) | pos`（[EntryLogManagerBase.java:82](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L82)）。`pos` 只有 4 字节，因此单个 EntryLog 文件最大不超过 4GB；默认滚动阈值为 1GB（`MAX_LOG_SIZE_LIMIT`，[BookKeeperConstants.java:59](../bookkeeper-server/src/main/java/org/apache/bookkeeper/util/BookKeeperConstants.java#L59)；硬上限校验 [EntryLogManagerBase.java:92-97](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L92-L97)）。
- `sizeBuffer` 容量为 `4 + 8 + 8 = 20` 字节（[DefaultEntryLogger.java:620-626](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L620-L626)）；`readEntrySize` 从 `pos - 4` 开始读 20 字节（[784-799 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L784-L799)），因此 `sizeBuff.getInt(0)` 是 4 字节长度，`sizeBuff.getLong(4)` 是 `ledgerId`，`sizeBuff.getLong(12)` 是 `entryId`，校验逻辑见 `validateEntry`（[809-832 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L809-L832)）。

`DefaultEntryLogger` 读路径上的记录格式（写入端对应 [EntryLogManagerBase.java:70-83](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L70-L83)）：

| EntryLog 文件内偏移 | 长度 | 内容 | 说明 |
|---|---|---|---|
| `pos - 4` | 4 | `entrySize` | `entry.readableBytes()`，写入时由 `sizeBuffer.writeInt(...)` 前置 |
| `pos + 0` | 8 | `ledgerId` | `entry` 的第 1 个字段 |
| `pos + 8` | 8 | `entryId` | `entry` 的第 2 个字段 |
| `pos + 16` | 8 | `lastAddConfirmed` | `entry` 的第 3 个字段 |
| `pos + 24` | 8 | `length` | `entry` 的第 4 个字段 |
| `pos + 32` | 4 / 20 | `digest` | CRC32 或 MAC |
| 其后 | 变长 | `payload` | 业务数据 |

其中 `location` 的 `pos` 指向 `ledgerId` 的起始位置，`entrySize` 覆盖从 `ledgerId` 到 `payload` 末尾的全部字节。

读取通道的两个细节：

- `readFromLogChannel`（[DefaultEntryLogger.java:386-397](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L386-L397)）会先看 `entryLogManager.getCurrentLogIfPresent(entryLogId)`：如果该 log 仍是当前可写日志，且读取范围落在被 `BufferedChannel` 写缓冲覆盖的区间（`pos + buff.writableBytes() >= bc.getFileChannelPosition()`），就直接从写缓冲读，避免"刚写入但尚未 flush 到文件"的读不到问题；否则走只读的 `BufferedReadChannel.read`。
- 只读通道由 `getChannelForLogId` 创建，读缓冲默认 512 字节（[DefaultEntryLogger.java:909-928](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L909-L928)、[ServerConfiguration.java:2026-2028](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2026-L2028)），实现见 [BufferedReadChannel.java:49-57](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedReadChannel.java#L49-L57) 与 [115 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedReadChannel.java#L115)。

> 文章还提到 `DirectEntryLogger`（直 IO 版本，依赖特定 C 库）。本地仓库中它位于 [DirectEntryLogger.java:66](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/directentrylogger/DirectEntryLogger.java#L66)，只有在 `DbLedgerStorage` 且配置 `dbStorage_directIOEntryLogger=true` 时启用（[DbLedgerStorage.java:198-240](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L198-L240)）；`SortedLedgerStorage` / `InterleavedLedgerStorage` 使用 `DefaultEntryLogger`（[InterleavedLedgerStorage.java:88](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L88)）。

### 5.6 读取流程总结

| 层级 | 命中位置 | 未命中时 | 证据 |
|---|---|---|---|
| L1 | `writeCache` | 查 `writeCacheBeingFlushed` | [SingleDirectoryDbLedgerStorage.java:607-619](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L607-L619) |
| L2 | `writeCacheBeingFlushed` | 查 `readCache` | 同上 |
| L3 | `readCache` | 查 `EntryLocationIndex`（RocksDB） | [623-646](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L623-L646) |
| Index | `entryLocationIndex.getLocation` 得到 `location` | 0 → `NoEntryException`（或 limbo 判定） | [632-642](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L632-L642) |
| Disk | `entryLogger.readEntry → DefaultEntryLogger.internalReadEntry` | 抛 `IOException` / `NoEntryException` | [DefaultEntryLogger.java:845-876](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L845-L876) |
| 回填 | `readCache.put` + `fillReadAheadCache` | — | [656-660](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L656-L660) |

## 6. 组件职责与调用链总览

对应参考文章 第五章。

### 6.1 组件模块表

| 组件 / 类 | 位置 | 职责 | 关键方法 |
|---|---|---|---|
| `BufferedReadChannel` | [BufferedReadChannel.java:33](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedReadChannel.java#L33) | 只读通道 + 读缓冲（默认 512B） | `read`（[115 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedReadChannel.java#L115)） |
| `BufferedChannel` | [BufferedChannel.java:36](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L36) | 继承 `BufferedReadChannel`，增加写缓冲 | `write`（[117-178](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L117-L178)）、`flush`（[231-238](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L231-L238)）、`forceWrite`（[246-275](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L246-L275)）、`flushAndForceWrite`（[205-208](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L205-L208)） |
| `EntryLogger` 接口 | [EntryLogger.java:39](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/EntryLogger.java#L39) | 定义 EntryLog 的读写、flush、compaction 日志接口 | `addEntry` / `readEntry` / `flush` |
| `DefaultEntryLogger` | [DefaultEntryLogger.java:83](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L83) | 默认 EntryLogger；封装 `EntryLogManager`，按 log 文件管理写入与读取 | `addEntry`（[607-618](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L607-L618)）、`readEntry`（[834-843](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L834-L843)）、`flush`（[602-605](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L602-L605)） |
| `DirectEntryLogger` | [DirectEntryLogger.java:66](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/directentrylogger/DirectEntryLogger.java#L66) | O_DIRECT 方式的 EntryLogger（DbLedgerStorage 可选） | 实现 `EntryLogger` |
| `EntryLogManagerBase` | [EntryLogManagerBase.java:40](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L40) | 统一 `addEntry`：写 4B 长度 + entry，返回 `(logId << 32) \| pos` | `addEntry`（[70-83](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L70-L83)）、`flush`（[120-124](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L120-L124)） |
| `EntryLogManagerForSingleEntryLog` | [EntryLogManagerForSingleEntryLog.java:42](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerForSingleEntryLog.java#L42) | 默认：所有 Ledger 共用当前活动 EntryLog 文件（`entryLogPerLedgerEnabled=false`，见 [DefaultEntryLogger.java:355-360](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L355-L360)） | `flushCurrentLogs`（[165-175](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerForSingleEntryLog.java#L165-L175)）、`prepareSortedLedgerStorageCheckpoint`（[251-261](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerForSingleEntryLog.java#L251-L261)） |
| `EntryLogManagerForEntryLogPerLedger` | [EntryLogManagerForEntryLogPerLedger.java:69](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerForEntryLogPerLedger.java#L69) | 每个 Ledger 独立 EntryLog 文件（`entryLogPerLedgerEnabled=true`） | 同上 |
| `LedgerStorage` 接口 | [LedgerStorage.java:44](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerStorage.java#L44) | 单机存储引擎抽象 | `addEntry` / `getEntry` / `flush` / `checkpoint` |
| `SortedLedgerStorage` | [SortedLedgerStorage.java:52](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L52) | 默认实现：`EntryMemTable`（跳表） + `InterleavedLedgerStorage` | `addEntry`（[194-203](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L194-L203)）、`checkpoint`（[261-266](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L261-L266)）、`process`（[288-292](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L288-L292)） |
| `InterleavedLedgerStorage` | [InterleavedLedgerStorage.java:86](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L86) | 直接写 EntryLog + `LedgerCache` 页式索引 | `addEntry`（[394-404](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L394-L404)）、`getEntry`（[406-446](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L406-L446)）、`processEntry`（[549-565](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L549-L565)） |
| `DbLedgerStorage` | [DbLedgerStorage.java:81](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L81) | 多目录包装：按 `ledgerId` 选择 `SingleDirectoryDbLedgerStorage` | `addEntry`（[353-357](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L353-L357)）、`getEntry`（[359-362](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L359-L362)）、`getLedgerStorage`（[429-431](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L429-L431)） |
| `SingleDirectoryDbLedgerStorage` | [SingleDirectoryDbLedgerStorage.java:91](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L91) | 单目录：`writeCache` / `writeCacheBeingFlushed` / `readCache` + RocksDB 索引 + EntryLogger | `addEntry`（[468-514](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L468-L514)）、`checkpoint`（[790-886](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L790-L886)）、`doGetEntry`（[580-663](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L580-L663)） |
| `LedgerCacheImpl` | [LedgerCacheImpl.java:42](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerCacheImpl.java#L42) | Sorted/Interleaved 的索引门面：内存页 + 持久化页 | `putEntryOffset`（[105-107](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerCacheImpl.java#L105-L107)）、`getEntryOffset`（[110-112](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerCacheImpl.java#L110-L112)） |
| `IndexInMemPageMgr` | [IndexInMemPageMgr.java:56](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L56) | 索引页内存 LRU 缓存（`LinkedHashMap` 访问序） | `putEntryOffset`（[564-580](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L564-L580)）、`getEntryOffset`（[583-596](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L583-L596)） |
| `IndexPersistenceMgr` | [IndexPersistenceMgr.java:52](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexPersistenceMgr.java#L52) | 索引页文件持久化与按 `openFileLimit` 管理打开文件 | `flushLedgerEntries`（调用见 [IndexInMemPageMgr.java:556](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L556)） |
| `EntryLocationIndex` | [EntryLocationIndex.java:46](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L46) | RocksDB `locations` 列族：`(ledgerId, entryId) → location` | `addLocation`（[160-176](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L160-L176)）、`getLocation`（[73-100](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L73-L100)） |
| `Journal` | [Journal.java:70](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L70) | WAL：队列 + 写线程 + 文件滚动 + `lastLogMark` | `logAddEntry`（[923-945](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L923-L945)）、`run`（[989-1270](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L989-L1270)）、`checkpointComplete`（[786-821](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L786-L821)） |
| `ForceWriteThread`（`Journal` 内部类） | [Journal.java:465](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L465) | 批量执行 `ForceWriteRequest`，真正 `fsync` 并触发回调 | `run`（[485-543](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L485-L543)）、`syncJournal`（[545-557](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L545-L557)） |
| `JournalChannel` | [JournalChannel.java:42](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/JournalChannel.java#L42) | 单个 journal 文件的抽象，持有 `BufferedChannel bc` 与文件头/预分配逻辑 | `newLogFile` 创建（[Journal.java:967-972](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L967-L972)） |
| `SyncThread` | [SyncThread.java:61](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SyncThread.java#L61) | 驱动 `ledgerStorage.checkpoint` 与 `checkpointSource.checkpointComplete` | `checkpoint`（[168-191](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SyncThread.java#L168-L191)） |
| `BookieImpl` | [BookieImpl.java:89](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L89) | 单机 Bookie 门面：持有 journals、ledgerStorage、handles、syncThread | `addEntry`（[1112-1143](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1112-L1143)）、`addEntryInternal`（[980-1016](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L980-L1016)）、`readEntry`（[1159-1188](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1159-L1188)）、`readJournal`（[530-632](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L530-L632)） |
| `LedgerDescriptor` / `HandleFactoryImpl` | [LedgerDescriptor.java:37](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptor.java#L37)、[HandleFactoryImpl.java:31](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L31) | 每 Ledger 一个句柄，读写分离并做 masterKey 校验 | `getHandle`（[54-72](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L54-L72)）、`getReadOnlyHandle`（[75-84](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L75-L84)） |
| `BookieRequestProcessor` | [BookieRequestProcessor.java:65](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L65) | Netty 请求分发、线程池与 OrderedExecutor 调度 | `processRequest`（[314-370](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L314-L370)）、`processAddRequestV3`（[444-474](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L444-L474)）、`processReadRequestV3`（[509-557](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L509-L557)） |
| `WriteEntryProcessorV3` / `ReadEntryProcessorV3` | [WriteEntryProcessorV3.java:36](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/WriteEntryProcessorV3.java#L36)、[ReadEntryProcessorV3.java:37](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/ReadEntryProcessorV3.java#L37) | 单个请求的任务对象：参数解析、调用 Bookie、组装响应与统计 | `getAddResponse`（[45-166](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/WriteEntryProcessorV3.java#L45-L166)）、`getReadResponse`（[194-266](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/ReadEntryProcessorV3.java#L194-L266)） |
| `BookieRequestHandler` | [BookieRequestHandler.java:36](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestHandler.java#L36) | Netty `ChannelInboundHandlerAdapter`，把请求交给 `BookieRequestProcessor` | `channelRead`（[90-97](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestHandler.java#L90-L97)） |

### 6.2 写入调用链

```
Client
  └─ LedgerHandle.asyncAddEntry                         [LedgerHandle.java:1283,1336]
       └─ LedgerHandle.doAsyncAddEntry（entryId = ++lastAddPushed，synchronized）
                                                         [LedgerHandle.java:1582-1598]
            └─ PendingAddOp.initiate（打包 header+digest+payload，按 writeQuorum 扇出）
                                                         [PendingAddOp.java:231-260]
                 └─ BookieClient.addEntry                [BookieClient.java:143-145]
                      └─ (Netty) BookieRequestHandler.channelRead
                                                         [BookieRequestHandler.java:84-91]
                           └─ BookieRequestProcessor.processRequest → processAddRequestV3
                                                         [BookieRequestProcessor.java:309-368, 443-476]
                                └─ WriteEntryProcessorV3.run → getAddResponse
                                                         [WriteEntryProcessorV3.java:163-178, 52-161]
                                     └─ BookieImpl.addEntry（synchronized(handle)）
                                                         [BookieImpl.java:1091-1122]
                                          ├─ LedgerDescriptorImpl.addEntry
                                          │    └─ LedgerStorage.addEntry
                                          │         ├─ DbLedgerStorage → SingleDirectoryDbLedgerStorage.addEntry
                                          │         │    ├─ writeCache.put / triggerFlushAndAddEntry
                                          │         │    └─ (后台) checkpoint → EntryLogger + EntryLocationIndex
                                          │         └─ SortedLedgerStorage.addEntry → EntryMemTable
                                          │              └─ (后台 flush) → InterleavedLedgerStorage.processEntry
                                          │                   └─ EntryLogger.addEntry + LedgerCache.putEntryOffset
                                          └─ Journal.logAddEntry → queue
                                               └─ Journal.run（写线程，BufferedChannel）
                                                    └─ ForceWriteThread（fileChannel.force）
                                                         └─ WriteCallback.writeComplete → 响应客户端
```

### 6.3 读取调用链

```
Client
  └─ (Netty) BookieRequestHandler.channelRead           [BookieRequestHandler.java:84-91]
       └─ BookieRequestProcessor.processRequest → processReadRequestV3
                                                         [BookieRequestProcessor.java:309-368, 516-567]
            └─ ReadEntryProcessorV3.run → getReadResponse → readEntry
                                                         [ReadEntryProcessorV3.java:250-279, 195-247, 168-190]
                 └─ BookieImpl.readEntry                [BookieImpl.java:1138-1166]
                      └─ handles.getReadOnlyHandle → LedgerDescriptorReadOnlyImpl.readEntry
                                                         [HandleFactoryImpl.java:71-80, LedgerDescriptorImpl.java:160-162]
                           └─ LedgerStorage.getEntry
                                ├─ SortedLedgerStorage.getEntry
                                │    ├─ InterleavedLedgerStorage.getEntry（LedgerCache.getEntryOffset → entryLogger.readEntry）
                                │    └─ 失败时回退 EntryMemTable.getEntry（再兜底查一次 Interleaved）
                                │         [SortedLedgerStorage.java:221-240]
                                └─ DbLedgerStorage.getEntry → SingleDirectoryDbLedgerStorage.doGetEntry
                                     ├─ writeCache → writeCacheBeingFlushed → readCache
                                     ├─ EntryLocationIndex.getLocation（RocksDB）
                                     ├─ DefaultEntryLogger.readEntry → internalReadEntry
                                     └─ readCache.put + fillReadAheadCache
                                          [SingleDirectoryDbLedgerStorage.java:579-661, 663-709]
```

## 7. 架构总结与设计取舍

对应参考文章 第六章。

### 7.1 三块存储各司其职

| 存储件 | 优化目标 | 关键机制 | 代价 / 约束 |
|---|---|---|---|
| Journal | 写入延迟 + 可靠性 | 混写顺序追加、组提交（默认 2ms / 512KB）、独立盘隔离、`ForceWriteThread` 批量 fsync | 以 Ledger 为单位随机读性能差（混写了多个 Ledger），所以只作 WAL |
| EntryLog | 消费时读性能 | 批次落盘前排序（跳表或有序写缓存），同一 Ledger 局部连续；默认 1GB 滚动 | 写入时需要额外的内存缓冲与后台 checkpoint；同一数据存在两份 |
| EntryIndex | `(ledgerId, entryId) → location` | Db：RocksDB；Sorted：内存页 LRU + 页文件 | 索引本身也需要刷盘（RocksDB batch / LedgerCache flush）与 GC |

- **Journal 与 EntryLog 的写入时序**：默认 `journalSyncData=true` 时，客户端收到成功响应时 Journal 已 fsync；EntryLog 的落盘由 checkpoint 异步完成，不影响单次写入的响应时间。若 `journalSyncData=false`，两者都先到 page cache，持久化时序不再有强先后关系（文章的说法在这个前提下成立）。
- **EntryId 与 offset 分离**：用户以 `(ledgerId, entryId)` 访问；EntryLog 实际是物理偏移 `location`。`entryId` 是逻辑序号（由客户端分配），`location` 是物理地址，二者之间的映射就是 EntryIndex。文章强调的"消费位点管理需要逻辑序列"正是这一层的由来。
- **Recovery / Fencing 语义**：`RECOVERY_ADD` 请求走 `highPriorityThreadPool` 与 `recoveryAddEntry`（允许写已 fence 的 Ledger），fence 状态与 masterKey 以特殊 Entry 记录在 Journal 中，启动回放时恢复（[BookieImpl.java:548-616](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L548-L616)）。

### 7.2 用户态缓存与 Page Cache

文章总结"Bookie 利用了大量的用户态缓存机制，相比 mmap 的 page cache 更灵活可控"。在本地代码中对应的用户态缓存有：

| 缓存 | 所属 | 作用 | 关键位置 |
|---|---|---|---|
| `writeCache` / `writeCacheBeingFlushed` | `SingleDirectoryDbLedgerStorage` | 写入缓冲 + 刷盘交换 | [SingleDirectoryDbLedgerStorage.java:102-105](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L102-L105) |
| `readCache` | `SingleDirectoryDbLedgerStorage` | 读缓存与预读结果 | [SingleDirectoryDbLedgerStorage.java:108](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L108) |
| `EntryMemTable` (`kvmap` / `snapshot`) | `SortedLedgerStorage` | 跳表写缓冲，按 `(ledgerId, entryId)` 有序 | [EntryMemTable.java:87-90](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L87-L90) |
| `LedgerEntryPage` LRU | `IndexInMemPageMgr` | 索引页内存缓存 | [IndexInMemPageMgr.java:72](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L72) |
| `BufferedChannel.writeBuffer` / `BufferedReadChannel.readBuffer` | Journal、EntryLog | 合并小 IO（Journal/EntryLog 写缓冲默认 64KB，EntryLog 读缓冲 512B） | [BufferedChannel.java:36-48](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L36-L48)、[BufferedReadChannel.java:49-57](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedReadChannel.java#L49-L57) |

这些缓存的共同点是：**容量、淘汰与刷盘时机由 Bookie 自己掌控**（配置项、交换、限流），而不完全依赖操作系统的 page cache 与 mmap 行为，因而在多容器共享宿主机、POD 互相争抢 page cache 的场景下行为更可预期。

### 7.3 默认参数速查

以下默认值全部来自 [ServerConfiguration.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java) 与对应实现类（行号均按本地 4.18 基线）：

| 类别 | 配置键 | 默认值 | 位置 |
|---|---|---|---|
| 存储 | `ledgerStorageClass` | `SortedLedgerStorage`（`sortedLedgerStorageEnabled=true` 时） | [L63-75](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L63-L75)、[L3125-3139](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L3125-L3139) |
| 存储 | `skipListSizeLimit` | 64 MB（信号量按 2× 预留） | [L2307-2309](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2307-L2309)、[EntryMemTable.java:137-138](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L137-L138) |
| 存储 | `pageSize` | 8192 B（`entriesPerPage = 1024`） | [L750-752](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L750-L752)、[LedgerCacheImpl.java:56-57](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerCacheImpl.java#L56-L57) |
| 存储 | `openFileLimit` / `pageLimit` | 20000 / -1（按 `maxDirectMemory/3/pageSize` 自动计算） | [L708-709](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L708-L709)、[L729-731](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L729-L731) |
| Db 缓存 | `dbStorage_writeCacheMaxSizeMb` | 最大直接内存的 25%（按目录均分） | [DbLedgerStorage.java:99-103](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L99-L103)、[152-154](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L152-L154) |
| Db 缓存 | `dbStorage_readAheadCacheMaxSizeMb` | 最大直接内存的 25% | 同上 |
| Db 缓存 | `dbStorage_readAheadCacheBatchSize` | 100 | [DbLedgerStorage.java:104-107](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L104-L107) |
| EntryLog | `logSizeLimit` | 1 GB（`MAX_LOG_SIZE_LIMIT`） | [L84-90](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L84-L90)、[BookKeeperConstants.java:59](../bookkeeper-server/src/main/java/org/apache/bookkeeper/util/BookKeeperConstants.java#L59) |
| EntryLog | `writeBufferSizeBytes` | 64 KB | [L2242-2244](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2242-L2244) |
| EntryLog | `readBufferBytes` | 512 B | [L2026-2028](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2026-L2028) |
| EntryLog | `flushEntrylogBytes` | 0（写满写缓冲才 flush；>0 时按字节阈值 flush+force） | [L678-680](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L678-L680)、[BufferedChannel.java:168-178](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L168-L178) |
| Journal | `journalWriteData` | `true` | [L2388-2390](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2388-L2390) |
| Journal | `journalSyncData` | `true` | [L2377-2379](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2377-L2379) |
| Journal | `journalMaxSizeMB` | 2048 MB | [L844-846](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L844-L846) |
| Journal | `journalPreAllocSizeMB` | 16 MB | [L865-867](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L865-L867) |
| Journal | `journalWriteBufferSizeKB` | 64 KB | [L874-876](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L874-L876) |
| Journal | `journalMaxGroupWaitMSec` | 2 ms | [L2447-2449](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2447-L2449) |
| Journal | `journalBufferedWritesThreshold` | 512 KB | [L2468-2470](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2468-L2470) |
| Journal | `journalBufferedEntriesThreshold` | 0（不使用） | [L2490-2492](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2490-L2492) |
| Journal | `journalFlushWhenQueueEmpty` | `false` | [L2521-2523](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2521-L2523) |
| Journal | `journalQueueSize` | 10000 | [L970-972](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L970-L972) |
| Journal | `journalPageCacheFlushIntervalMSec` | 1000 ms | [L1015-1017](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L1015-L1017) |
| Journal | `journalMaxBackups` | 5 | [L894-896](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L894-L896) |
| Journal | `journalAlignmentSize` | 512 B | [L916-918](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L916-L918) |
| 线程池 | `numAddWorkerThreads` | 1 | [L2060-2062](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2060-L2062) |
| 线程池 | `numReadWorkerThreads` | 8 | [L2150-2152](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2150-L2152) |
| 线程池 | `numHighPriorityWorkerThreads` | 8 | [L2107-2109](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2107-L2109) |
| 线程池 | `numLongPollWorkerThreads` | 0（复用读线程池） | [L2085-2087](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2085-L2087)、[BookieRequestProcessor.java:151-152](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L151-L152) |
| 检查点 | `flushInterval` | 10000 ms | [L651-653](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L651-L653) |

## 8. 文章与本地 4.18 源码差异与勘误

### 8.1 版本基线与行号偏移

文章发布于 2024-06-06，本文 v1 基线为 2024-09-16 的 `4.18.0-SNAPSHOT`（`222345f633`），v2 已同步到 2026-12-23 的最新 `master`（`3ada867191`，领先 272 个提交）。文章引用的行号是更早版本的，下表给出关键差分（"文章处"为文中描述，"本地 4.18 实际"为本文在最新基线上核实的结果）：

| 主题 | 文章描述 / 引用 | 本地 4.18 实际 | 影响 |
|---|---|---|---|
| 客户端调用链 | `ManagedLedgerImpl → ... → OpAddEntry#initiate → LedgerHandle#doAsyncAddEntry` | `OpAddEntry`、`ManagedLedgerImpl` 位于 Pulsar 仓库；本仓库对应 `LedgerHandle#doAsyncAddEntry` → `PendingAddOp#initiate`（[PendingAddOp.java:246-275](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L246-L275)） | 概念一致，类名需按仓库区分 |
| `entryId` 递增位置 | `LedgerHandle#doAsyncAddEntry` 第 729 行，`lastAddPushed++`，重量级锁 | [LedgerHandle.java:1722-1729](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1722-L1729)，`synchronized (this)` 内 `long entryId = ++lastAddPushed` | 行号偏移 |
| `Journal` 的类签名 | `public class Journal extends BookieCriticalThread implements CheckpointSource` | [Journal.java:70](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L70) `public class Journal implements CheckpointSource`，内部字段 `private BookieCriticalThread thread`（[L75](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L75)），`start()` 创建线程（[L1332-1336](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1332-L1336)） | 继承改为组合 |
| `BookieImpl#addEntry` 的锁 | 第 1067 行 `synchronized` | [BookieImpl.java:1119](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1119)（`recoveryAddEntry` 在 [L1031](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1031)） | 行号偏移 |
| 先 LedgerStorage 后 Journal | `addEntryInternal` 第 930 行先写 LedgerStorage，再写 Journal | [BookieImpl.java:984](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L984) 与 [L1015](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1015) | 行为一致，行号偏移 |
| 文章截图中的 `SingleDirectoryDbLedgerStorage` 行号 | 如 497 行 `triggerFlushAndAddEntry`、`flush` 调用、`checkpoint` | 本地 [506 行](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L506)、[910-916](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L910-L916)、[791-886](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L791-L886) | 行号偏移 |
| `Journal#run` 成员位置 | 文章称 `Journal#run` 位于类内直接执行 | 本地仍在 [Journal.java:989](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L989)，由 `start()` 起的线程执行 `run()` | 行为一致 |

### 8.2 行为表述勘误

| # | 文章表述 | 本地 4.18 源码结论 | 建议阅读方式 |
|---|---|---|---|
| 1 | "BookieImpl 中存在一个 SyncThread 对象，其逻辑为**转写 journal 日志的数据**到 entryLog 和 entryIndex" | **不准确**。`SyncThread.checkpoint` 只做 `ledgerStorage.checkpoint(checkpoint)` + `checkpointSource.checkpointComplete(checkpoint, true)`（[SyncThread.java:168-191](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SyncThread.java#L168-L191)）。把数据转成 EntryLog + EntryIndex 的是 LedgerStorage 的 checkpoint 实现，数据来源是内存里的 writeCache / memTable（[SingleDirectoryDbLedgerStorage.java:791-886](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L791-L886)、[SortedLedgerStorage.java:261-266](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L261-L266)）；Journal 的文件**只在启动时**由 `readJournal()` 回放（[BookieImpl.java:530-632](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L530-L632)） | 见本文 4.10 节 |
| 2 | "SortedLedgerStorage 的 KV 映射关系使用 Java 引擎实现（自带的 KV 引擎）" | 更准确：是 `LedgerCacheImpl` = `IndexInMemPageMgr`（内存页 LRU，`LinkedHashMap(..., true)`，[IndexInMemPageMgr.java:72](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L72)） + `IndexPersistenceMgr`（页文件持久化），每项 8 字节、按 `entry % entriesPerPage` 定位页内偏移（[IndexInMemPageMgr.java:564-596](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L564-L596)）。它**不是**通用 KV 引擎；RocksDB 只在 `DbLedgerStorage` 的 `EntryLocationIndex` / `LedgerMetadataIndex` 中使用 | 见本文 4.8 节 |
| 3 | "writeCache.put 成功后更新 LAC **并通知相关监听者**" | 本地 `SingleDirectoryDbLedgerStorage.addEntry` 成功 `put` 后只调用 `updateCachedLacIfNeeded`（[L510](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L510)、[L1048-1053](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L1048-L1053)）更新 `TransientLedgerInfo` 缓存；LAC 监听/等待机制在 `LedgerCache` / `IndexPersistenceMgr` 的 `waitForLastAddConfirmedUpdate` 一侧（[LedgerCacheImpl.java:89-102](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerCacheImpl.java#L89-L102)），不在 `addEntry` 方法里直接触发 | 见本文 4.6 节 |
| 4 | "写入顺序 entry 先写入 LedgerStorage，其次写入 journal，journal 关闭后不存在数据落盘逻辑" | 基本正确，但需补充：`journalWriteData=false` 时 `addEntryInternal` 直接 `cb.writeComplete(...)` 返回（[BookieImpl.java:1004-1010](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1004-L1010)），启动时 `readJournal()` 会打印警告（[L531-535](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L531-L535)）；此时可靠性完全依赖多副本写与其他 Bookie 的 EntryLog | 见本文 4.3、4.9 节 |
| 5 | "默认 Pulsar 使用 DbLedgerStorage" | 本仓库无法核验 Pulsar 配置；本地 `ServerConfiguration` 默认 `ledgerStorageClass` 是 `SortedLedgerStorage`（[L63-75](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L63-L75)），`DbLedgerStorage` 需要显式配置 | 区分 BookKeeper 默认与 Pulsar 配置 |
| 6 | "Journal / EntryLog 均可配置为异步刷盘，落盘时序没有先后之分" | 仅在 `journalSyncData=false` 时成立。默认 `journalSyncData=true`，客户端收到成功响应前 Journal 已经 `fsync`，而 EntryLog 由后台 checkpoint 异步落盘，两者在时间上有明确先后；`DEFERRED_SYNC`（`ackBeforeSync=true`）时本次写入只等到 `bc.flush()`（page cache），后续仍需 `forceLedger` 强制 Journal fsync（[BookieImpl.java:1101-1107](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1101-L1107)） | 见本文 4.9 节回包语义表 |
| 7 | "Journal 线程写 buffer，`ForceWriteThread` 负责真实落盘" | 正确。本地注释与代码一致（[Journal.java:1171-1187](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1171-L1187)、[Journal.java:398-403](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L398-L403)）；并且默认 `journalPageCacheFlushIntervalMSec=1000`，即便 `syncData=false`，`ForceWriteThread` 也会至少每 1 秒触发一次真实 forceWrite（[L1180-1187](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1180-L1187)） | 见本文 4.9 节 |
| 8 | "单个 entryLog 理论大小不超过 4G，默认 1G；4 字节 pos" | 正确：`posForOffset = location & 0xffffffffL`（[DefaultEntryLogger.java:704-706](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L704-L706)），硬上限 `Integer.MAX_VALUE`（[EntryLogManagerBase.java:92-97](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L92-L97)），默认 1GB（[BookKeeperConstants.java:59](../bookkeeper-server/src/main/java/org/apache/bookkeeper/util/BookKeeperConstants.java#L59)） | 见本文 4.9、5.5 节 |
| 9 | "entryLog 的 writeBuffer 默认 64KB；`FLUSH_ENTRYLOG_INTERVAL_BYTES` 默认 0" | 正确：本地键名为 `writeBufferSizeBytes`（默认 65536，[L2242-2244](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2242-L2244)）与 `flushEntrylogBytes`（常量名 `FLUSH_ENTRYLOG_INTERVAL_BYTES`，默认 0，[L678-680](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L678-L680)），用于 `EntryLoggerAllocator` 创建 `BufferedLogChannel`（[L188-190](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLoggerAllocator.java#L188-L190)） | 见本文 4.5、4.9 节 |
| 10 | "入口 `BookieRequestProcessor` 的普通线程池与高优线程池" | 正确，但本地还多一个长轮询线程池 `longPollThreadPool`（`numLongPollWorkerThreads` 默认 0 时复用 `readThreadPool`，[BookieRequestProcessor.java:151-152](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L151-L152)、[509-540](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L509-L540)） | 见本文 4.2、5.1 节 |

### 8.3 基线升级（2024-09 到 2026-12）的代码变化

v1 到 v2 之间本地代码前进了 272 个提交。逐文件比对后，与本文结论相关的实质变化如下（其余大量改动是日志与测试）：

| 变化 | 具体内容 | 对本文的影响 |
|---|---|---|
| 协议类迁移到 LightProto | `BookkeeperProtocol`（[#4780](https://github.com/apache/bookkeeper/pull/4780)）与 `DataFormats`（[#4779](https://github.com/apache/bookkeeper/pull/4779)）从 protobuf-java 迁移到 LightProto，后续升级到 `0.9.3`（[#4904](https://github.com/apache/bookkeeper/pull/4904)）。调用方从 `Request.newBuilder()...build()` 改为可变对象 `new Request()`、`resp.setHeader().copyFrom(...)`；`BookieClient` 侧新增了 `Completion` 系列回调对象 | 4.2/4.3/5.1/5.2 的代码摘录已改为最新写法；报文结构、字段与处理流程不变 |
| 日志改为 Lombok `@CustomLog` | 各 Bookie 类从 slf4j `LOG.info("{}", ...)` 改为结构化日志 `log.info().attr("k", v).log("...")`（`@CustomLog`），`BookieServer` 启动日志改为只打印被覆盖的配置项（[BookieServer.java:99-101](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieServer.java#L99-L101)） | 仅日志形式变化，不影响读写语义 |
| 客户端回调单线程绑定 | `LedgerHandle` 新增 `ThreadBoundExecutor executor`（[LedgerHandle.java:109](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L109)、[236-240](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L236-L240)）；`BookieClient.addEntry/readEntry/readLac/writeLac/forceLedger/...` 新增 `callbackExecutor` 参数，`PendingAddOp` 传入 `lh.executor`（[PendingAddOp.java:146-153](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L146-L153)、[BookieClient.java:185-200](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieClient.java#L185-L200)） | 同一 Ledger 的响应、失败、超时回调固定在同一线程执行；调用链不变（4.1 节补充说明） |
| Journal checkpoint 单调保护 | `Journal.checkpointComplete` 新增 `checkpointLock` 与 `lastPersistedMark`，新 checkpoint 早于已持久化 mark 时直接跳过，`rollLog` 抽为 `persistLastLogMark`（[Journal.java:632-633](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L632-L633)、[786-821](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L786-L821)） | 防止并发 checkpoint 导致 `lastLogMark` 回退（#4105）；4.10 节已更新 |
| Journal 写缓冲合并加锁 | `Journal.run` 用 `bc.write(lenBuff, qe.entry)` 一次锁内写入长度前缀和 entry（[Journal.java:1238](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1238)）；`BufferedChannel` 新增双参数 `write(ByteBuf, ByteBuf)`，并把 `write` 拆成 `copyIntoWriteBuffer` / `updatePositionAndFlushIfNeeded`（[BufferedChannel.java:117-178](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L117-L178)） | 只减少一次锁开销，Journal 格式与组提交逻辑不变 |
| 句柄工厂竞态修复 | `HandleFactoryImpl.getHandle` 在 `putIfAbsent` 竞争失败时使用已有句柄；fenced-and-deleted 场景改抛 `LedgerFencedAndDeletedException`（[HandleFactoryImpl.java:54-72](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L54-L72)） | 4.4 节的读写分离与 masterKey 校验结论不变 |
| RocksDB `Batch` 改用 try-with-resources | `SingleDirectoryDbLedgerStorage.checkpoint` 的索引批次、`EntryLocationIndex.addLocation` 均改为 `try (Batch batch = ...)` 自动关闭（[SingleDirectoryDbLedgerStorage.java:824-841](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L824-L841)、[EntryLocationIndex.java:149-156](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L149-L156)） | 4.6 节的 checkpoint 步骤与摘录已按新代码更新 |
| 默认值变化 | `readOnlyModeOnAnyDiskFullEnabled` 默认值由 `false` 改为 `true`；本文引用的存储、Journal、线程池默认值全部未变（例如 `journalSyncData=true`、`journalMaxGroupWaitMSec=2`、`logSizeLimit=1GB`） | 不影响本文结论 |

> 说明：以上合并请求链接为 Apache BookKeeper 官方 GitHub 上的 PR 编号，本地 `git log 222345f633..HEAD` 可复查对应提交；其中 `#4105` 为 `Journal.checkpointComplete` 注释中引用的 issue。

## 9. 通俗版整体架构与 Kafka 日志存储对比

> 本章是新增的入门视角：先用仓库比喻讲清 BookKeeper 整体架构，再与 Kafka 的日志存储逐项对比。Kafka 侧按 **Kafka 3.x 默认配置**描述（本仓库不含 Kafka 源码）；BookKeeper 侧链接与行号均按本文最新基线。

### 9.1 一句话比喻

- **Kafka**：每个 partition 是一本"由**主账房（leader）**记账的账本"。主账房写自己的 `.log`，几个学徒（follower）主动来抄；账本本身就是流水，没有另一本 WAL。
- **BookKeeper**：把"存账"外包给**专业仓库（Bookie）**。送账人（客户端）自己把同一条记录同时送到 2 个仓库，2 个仓库都回执就算成功；每个仓库内部有**流水登记簿**（Journal，先记下保命）、**归档大货架**（EntryLog，按账本整理）和**档案检索卡**（EntryIndex，查位置）。

### 9.2 用仓库比喻理解 BookKeeper

| 角色 | 比喻 | 职责 |
|---|---|---|
| Client（`LedgerHandle` / `PendingAddOp`） | 送账人 | 自己给记录编号（`entryId = ++lastAddPushed`，[LedgerHandle.java:1716-1732](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1716-L1732)），选好 3 个仓库（ensemble），决定每条记录送几家（writeQuorum）、几家回执算成功（ackQuorum），直接并行发出去（[PendingAddOp.java:246-275](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L246-L275)）；写失败时换仓库（ensemble change） |
| Bookie | 仓库 | 只认 `ledgerId + entryId`，不关心 topic、分区、消费位点；内部就是下面"三件套" |
| Metadata Store（ZK / etcd） | 户口本 | 记录 Ledger 元数据、有哪些 Bookie、分配 `ledgerId`；审计与修复任务也靠它协调 |

一个 topic 分区由上层（如 Pulsar 的 ManagedLedger）切成一段段 **Ledger**（只增不改的账本，写满或滚动就换下一本），BookKeeper 只负责单本账的读写。Bookie 的三件套：

| 组件 | 比喻 | 它做的事 | 源码 |
|---|---|---|---|
| **Journal** | 前台流水登记簿 | 所有账本的写入混在一起按到达顺序追加。默认组批 fsync 后就能回执（见下方"回包语义"），掉电重启靠它"补账" | [Journal.java:989-1270](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L989-L1270)、[Journal.java:1180-1187](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1180-L1187) |
| **EntryLog** | 归档大货架 | 后台 checkpoint 时把写缓存里的条目**按 `(ledgerId, entryId)` 排序**后批量写进大文件；同一本账的页挨在一起，以后顺序读能"顺藤摸瓜" | [SingleDirectoryDbLedgerStorage.java:824-828](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L824-L828)、[WriteCache.java:220-252](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/WriteCache.java#L220-L252)、[EntryMemTable.java:52-85](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L52-L85) |
| **EntryIndex** | 档案检索卡 | 记 `(ledgerId, entryId) → location`（哪个 EntryLog 文件 + 文件内哪个字节）。Db 路径用 RocksDB，Sorted 路径用内存页 LRU + 页文件 | [EntryLocationIndex.java:73-100](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L73-L100)、[EntryLocationIndex.java:160-176](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L160-L176) |

- **写一条记录**：先放 LedgerStorage 的内存缓存（Db 的 `writeCache`，纯内存操作很快），再入 Journal 队列（[BookieImpl.java:980-1016](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L980-L1016)）；Journal 写线程攒一小批（默认最多等 2ms 或攒到 512KB，[Journal.java:1180-1187](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1180-L1187)），写进页缓存后由 `ForceWriteThread` 真正 `fsync` 再回调；后台线程在缓存满或定时做 checkpoint，把这一批排序写入 EntryLog 并更新索引（[SingleDirectoryDbLedgerStorage.java:824-841](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L824-L841)）。
- **掉电 / 宕机**：Bookie 重启时从 `lastLogMark` 开始扫描 Journal，把还没来得及整理进 EntryLog 的记录重放回 LedgerStorage，再强制刷盘（[BookieImpl.java:530-632](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L530-L632)）；写失败由客户端换仓库，后台审计发现副本不足再补副本；换写者前先 fence。
- **读一条记录**：先翻内存缓存（`writeCache` → `writeCacheBeingFlushed` → `readCache`），都没命中就查索引卡拿 `location`，去 EntryLog 按"4 字节长度 + 条目内容"的格式读出来，并顺手预读后面几条（[SingleDirectoryDbLedgerStorage.java:580-663](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L580-L663)）。

> 两个容易记混的点：① 同一份记录在 Bookie 上通常存两份——Journal（混写 WAL）和 EntryLog（排序后数据）；② `entryId` 由**客户端**分配（`++lastAddPushed`），Bookie 只按它存储与建索引。

### 9.3 Kafka 日志存储基线

按 Kafka 3.x 默认配置：

- 一个 partition 对应一份日志，由若干 **segment** 组成（默认 1GB 一个）：`.log` 存记录，`.index` 是稀疏索引（约每 4KB 记一条 `offset → 物理位置`），`.timeindex` 是时间索引。
- **leader 写、follower 拉**：producer 只找分区 leader，leader 分配 offset 并追加到 `.log`（主要进 OS page cache，默认不逐条 fsync）；follower 副本主动向 leader 发 Fetch；`acks=all` 等 ISR 全部写入，`min.insync.replicas` 控制最小 ISR。
- 消费从 leader 按 offset 读 `.log`，用稀疏索引定位后小段扫描，靠 page cache + 零拷贝提速。
- 清理：按时间或大小整段删 segment；compacted topic 由 LogCleaner 按 key 去重整理。

### 9.4 BookKeeper 与 Kafka 对比总表

| 维度 | Kafka 日志存储 | BookKeeper 日志存储 | 通俗解释 |
|---|---|---|---|
| 顺序日志单元 | Partition（持续增长，切成 segment） | Ledger（本身有界，上层滚动换本）；Pulsar 的 ManagedLedger ≈ Kafka 的 partition | Kafka 的账本无限写，BookKeeper 一段一段换账本 |
| 磁盘数据文件 | `.log` segment，按基准 offset 命名，每分区独立 | EntryLog 文件，默认多个 Ledger 混放；可选按 Ledger 独立（`entryLogPerLedgerEnabled`） | Kafka 每个分区自己一套文件；Bookie 像公共货架 |
| 索引 | 稀疏：`offset → 物理位置`（约每 4KB 一条）+ 时间索引 | 稠密：`(ledgerId, entryId) → location`（RocksDB 或页索引） | Kafka 知道大概位置再扫几 KB；BookKeeper 每条都能一步定位 |
| 有无独立 WAL | 没有，`.log` 本身既是日志也是数据 | 有，Journal（混写 WAL）+ EntryLog（排序后数据）两份 | Kafka 记一次账；Bookie 先记流水簿，再整理上架 |
| 复制路径 | Leader 写本地，follower 主动拉取；ISR 动态变化 | 客户端直接并行写 Qw 个 Bookie，收 Qa 个回执；失败由后台恢复补副本 | Kafka 是"一个先生写，学生来抄"；BookKeeper 是"同时抄送多个仓库" |
| 确认语义 | `acks=all` 等 ISR 副本写入，多数是进页缓存，默认不逐条 fsync | 默认 Qa 个 Bookie 的 Journal **fsync 后才回执**（2ms/512KB 组提交，[Journal.java:1180-1187](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L1180-L1187)）；`DEFERRED_SYNC` 或 `journalSyncData=false` 时例外 | Kafka 靠"多副本 + OS 刷盘"，BookKeeper 强调"单机 WAL 先落稳" |
| 故障切换 | 分区级 leader；Controller 从 ISR 选新 leader；默认关闭 unclean 选举 | Ledger 无常驻 leader；写失败客户端换仓库；换写者前 fence + recovery | 两者都要防两个客户端同时写同一本账 |
| 读取 | 消费者从 leader 拉，offset 寻址，page cache / 零拷贝 | 向持有副本的 Bookie 按 `entryId` 读；三级缓存 + 索引 + 预读 | Kafka 读主副本顺序流；BookKeeper 任意副本可读，缓存自己管 |
| 保留与清理 | 分区级按时间 / 大小删 segment；按 key compaction | BookKeeper 核心不管保留策略，上层删 Ledger；Bookie GC / EntryLog compaction 只回收空间，不按 key 去重 | Kafka 自带全生命周期；BookKeeper 把"留多久"交给上层 |
| 存算分离 | Broker 兼任计算与存储，扩容要搬分区副本数据 | Bookie 只存；Pulsar Broker 无状态，新 Ledger 用新 Bookie，老数据等关闭 / 回收或恢复搬走 | Kafka 扩容要搬家；BookKeeper 加仓库就行 |
| 元数据 | ZK 或 KRaft 管集群、ISR、controller | ZK / etcd 管 Ledger 元数据、Bookie 注册、ID 分配 | 都需要一个"户口本" |

```mermaid
%%{init: {'look': 'handDrawn'}}%%
flowchart TB
    subgraph KafkaSide["Kafka：Leader 写本地，Follower 主动拉"]
        KP["Producer"] --> KL["Partition Leader 的 .log"]
        KL -.->|"Fetch 拉取"| KF1["Follower 1"]
        KL -.->|"Fetch 拉取"| KF2["Follower 2"]
    end
    subgraph BKQ["BookKeeper：客户端并行多写"]
        BP["BookKeeper Client"] --> BB1["Bookie 1 的 Journal"]
        BP --> BB2["Bookie 2 的 Journal"]
        BB1 -.->|"后台恢复补副本"| BR["Auditor / Recovery"]
        BB2 -.->|"后台恢复补副本"| BR
    end
```

### 9.5 五个关键差异

1. **谁做复制**：Kafka 是"leader 写一份，follower 来抄"，客户端简单、单分区写路径集中；BookKeeper 是"客户端同时抄送多家，等够份数回执"，延迟取决于最慢那家，但仓库本身完全不懂业务，副本替换与恢复由客户端与后台共同兜底。
2. **为什么 BookKeeper 要记两遍**：Kafka 的 `.log` 天然就是一个分区一段顺序写，写完就是最终数据；Bookie 是多租户共享仓库，很多账本混在一起，先把混序流水记入 Journal 马上回执，再后台按账本排序归档成 EntryLog——用"双份落盘 + 后台整理"换低写入延迟和按账本顺序读的局部性（[WriteCache.java:220-252](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/WriteCache.java#L220-L252)）。
3. **索引为什么一个稀一个密**：Kafka 的 offset 本身就接近物理顺序号，稀疏索引加小段扫描就够了；BookKeeper 的 `entryId` 是逻辑编号，EntryLog 又是多个 Ledger 混放、还可能分文件，所以要用稠密索引直接换算成物理位置，也方便做预读（[EntryLocationIndex.java:73-100](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L73-L100)、[DefaultEntryLogger.java:845-876](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L845-L876)）。
4. **"确认成功"保什么**：Kafka `acks=all` 保的是"ISR 都收下了"（多半还在 page cache），真正断电不丢依赖多副本和关闭 unclean 选举；BookKeeper 默认保的是"已有 Qa 份进了磁盘（fsync）"，代价是每次回执要等组提交 fsync（[ServerConfiguration.java:2377-2379](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L2377-L2379) 中 `journalSyncData` 默认为 `true`）。
5. **清理机制不同**：Kafka 分区自己决定保留多久、按大小删 segment，还能对 changelog topic 按 key compaction；BookKeeper 核心不提供"分区保留"，只在上层删除 Ledger 后由 Bookie 的 GC / compaction 回收 EntryLog 空间。

### 9.6 某个 Bookie 断网会怎样：高可用机制

**结论**：BookKeeper 没有 Kafka 那种"每个分区必须连接固定 leader"的问题。Bookie 在数据路径上没有主从、没有 leader：写由客户端驱动，按 `entryId` 轮转写到 `writeQuorum` 个 Bookie，收够 `ackQuorum` 就成功；读也由客户端按副本集合尝试，某台不可达就换下一台。但"连不上某台 Bookie，那一次请求会失败或超时"仍然存在——BookKeeper 的处理是**客户端本地触发 ensemble change，把坏 Bookie 换成集群里的健康 Bookie**，不需要 Controller 选主。前提是 metadata store（ZK/etcd）可用、集群里还有健康 Bookie 可替换、能凑够 `ackQuorum`。

**对照 Kafka**（5 台 Broker、分区 leader 分布在各节点）：

- 写和默认读都要找分区 leader；leader 节点断网后，要等 controller 判定 Broker 会话超时并从 ISR 选出新 leader，期间该分区写失败或重试，客户端刷新 metadata 后恢复；若 ISR 缩到低于 `min.insync.replicas`，`acks=all` 会继续失败以保一致性。
- 如果只是"某个 producer 到 leader 的网络不通"，而 leader 与 controller 心跳正常，controller 不会换 leader，该 producer 对这个分区只能重试直到网络恢复或 `delivery.timeout.ms`。
- Kafka 每个分区的副本集是固定 RF 份（如 RF=3），节点坏掉后不会自动从"空闲节点"给该分区补一份新副本，要靠节点回来追赶或人工 reassignment。

#### 写路径：没有固定 leader，轮转多写

写集合的选择是纯算术（[RoundRobinDistributionSchedule.java:58-60](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/RoundRobinDistributionSchedule.java#L58-L60)）：

```java
// RoundRobinDistributionSchedule.java:58-60
public int getWriteSetBookieIndex(long entryId, int writeSetIndex) {
    return (int) (entryId + writeSetIndex) % ensembleSize;
}
```

`PendingAddOp.initiate` 把第 `entryId` 条记录同时发给 `writeQuorum` 个 Bookie（[PendingAddOp.java:246-275](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L246-L275)）。以 `(E=3, Qw=2, Qa=2)` 为例，每条记录只写 3 台里的 2 台，写集合随 `entryId` 轮转。客户端在 `writeComplete` 中按 `ackSet` 统计成功回执，够 `ackQuorum` 就回调业务成功（[PendingAddOp.java:278-396](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L278-L396)）。

#### 失败处理：客户端驱动的 ensemble change

当 `writeComplete` 收到非 OK 错误（连接失败、`BookieHandleNotAvailableException`、超时等）时，默认走 `default` 分支直接触发换节点（[PendingAddOp.java:360-391](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L360-L391)）：

```java
// PendingAddOp#writeComplete — 360-391（节选）
default:
    lh.handleBookieFailure(ImmutableMap.of(bookieIndex, addr));
    return;
```

```mermaid
%%{init: {'look': 'handDrawn'}}%%
sequenceDiagram
    autonumber
    participant App as 应用或上层
    participant LH as LedgerHandle 与 PendingAddOp
    participant B1 as Bookie 1（可达）
    participant B2 as Bookie 2（断网）
    participant EW as EnsembleUtils 与 BookieWatcher
    participant MD as LedgerManager（ZK/etcd）
    participant B4 as Bookie 4（替换节点）
    App->>LH: asyncAddEntry(entryId=N)
    LH->>B1: ADD_ENTRY（writeSet 0）
    LH->>B2: ADD_ENTRY（writeSet 1）
    B1-->>LH: EOK（ack 1）
    B2-->>LH: 连接失败或默认 5s 超时
    Note over LH: ackQuorum=2 未满足，调用 handleBookieFailure
    LH->>EW: replaceBookiesInEnsemble（排除 B2）
    EW->>MD: MetadataUpdateLoop 写入新 ensemble
    MD-->>LH: ensemble = [B1, B4, B3]
    LH->>B4: 重发在途 entry N 到替换位点
    B4-->>LH: EOK（ack 2），回调成功
```

1. **`LedgerHandle.handleBookieFailure`**（[LedgerHandle.java:2293-2337](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2293-L2337)）：记录失败位点；如果已有一次 ensemble change 在进行，就把新的失败节点暂存到 `delayedWriteFailedBookies`，等本轮结束后继续处理。
2. **`ensembleChangeLoop`**（[LedgerHandle.java:2339-2455](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2339-L2455)）：
   - 调用 `EnsembleUtils.replaceBookiesInEnsemble`（[EnsembleUtils.java:37-90](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/EnsembleUtils.java#L37-L90)），把失败 Bookie 加进排除集，通过 `BookieWatcher.replaceBookie` 从可用 Bookie 中选一个新节点替换原位置；
   - 通过 `MetadataUpdateLoop` 把新 ensemble 写入 Ledger 元数据，从 `LAC + 1` 起生效（[LedgerHandle.java:2373-2394](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2373-L2394)）；
   - 成功后调用 `unsetSuccessAndSendWriteRequest(newEnsemble, replaced)`（[LedgerHandle.java:2450-2463](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2450-L2463)），把在途 entry 中写集合包含被替换位点的那部分**改发到新 Bookie**（[PendingAddOp.java:191-241](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L191-L241)）。
3. 旧 Bookie 之后即使恢复并回包，因为地址已不在当前 ensemble 中，响应会被直接忽略（[PendingAddOp.java:282-291](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L282-L291)）。

**检测时间与超时**：

- 连接被拒绝或重置：立刻报错、立刻换节点；
- "断网黑洞"（TCP 没断但没有响应）：按请求级超时处理。默认单请求超时 5 秒（`readTimeout` 默认 5s，`addEntryTimeout` 默认继承它，[ClientConfiguration.java:620-621](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L620-L621)、[646-647](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L646-L647)；超时判定见 [AddCompletion.java:98-106](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/AddCompletion.java#L98-L106)）。
- `addEntryQuorumTimeoutSec` 默认 `-1`（不启用，[ClientConfiguration.java:669-670](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L669-L670)）；如果显式开启，它触发的是整个 LedgerHandle 失败（[LedgerHandle.java:2180-2190](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2180-L2190)），而不是换节点，注意不要和普通请求超时混淆。
- 换节点不依赖 controller 判定 Bookie 死亡：写这本 Ledger 的客户端自己检测到就能换，哪怕集群其他客户端暂时还认为那台 Bookie 是活的。其他 Ledger 只要 ensemble 里没有它，完全不受影响。

**换节点也可能失败，以及相关约束**：

- 排除失败 Bookie 后找不到替换节点（`BKNotEnoughBookiesException`）或元数据更新失败时，`ensembleChangeLoop` 的异常处理会调用 `handleUnrecoverableErrorDuringAdd`（[LedgerHandle.java:2397-2404](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2397-L2404)、[2180-2190](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2180-L2190)），把在途写全部失败并关闭这个 LedgerHandle；此时上层（如 Pulsar ManagedLedger）会滚动到新 Ledger，纯 BookKeeper 应用需要捕获异常后新建 Ledger 重试。
- 写了 `WriteFlag.DEFERRED_SYNC` 的 Ledger 不允许 ensemble change，会直接以 `WriteException` 失败（[LedgerHandle.java:2305-2313](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2305-L2313)）。
- `delayEnsembleChange` 默认 `false`（[ClientConfiguration.java:1875-1876](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L1875-L1876)）；若打开它且失败没有打破 `ackQuorum`，可以延后换节点（例如 `Qw=3, Qa=2` 时坏一台仍可先继续写）。
- `maxNumEnsembleChanges` 默认 `Integer.MAX_VALUE`（即不限制，[ClientConfiguration.java:1985-1986](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L1985-L1986)），可配置为上限防止频繁换节点。

#### 读路径：副本失败自动换下一台

`LedgerHandle.getWriteSetForReadOperation(entryId)` 返回包含该 entry 副本的候选 Bookie 集合（[LedgerHandle.java:2508-2530](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L2508-L2530)）。`PendingReadOp` 的处理：

- `sendNextRead()` 依次尝试候选副本（[PendingReadOp.java:358-388](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingReadOp.java#L358-L388)）；
- 某个副本报错后 `logErrorAndReattemptRead` 换下一个副本，直到所有候选副本都失败才失败（[PendingReadOp.java:391-421](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingReadOp.java#L391-L421)）；
- 慢响应时还可提前发 speculative read（[PendingReadOp.java:334-351](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingReadOp.java#L334-L351)）。

所以某台 Bookie 断网，**只要这本 Ledger 的读集合里还有另一台可达，读就不会失败**，也不用等任何选主；只有这条记录的所有副本都不可达时读才会失败。

#### 关闭或空闲 Ledger：Auditor 与 ReplicationWorker 后台自愈

已经关闭或暂时没有 writer 的 Ledger，断掉的 Bookie 不会触发"客户端换节点"，副本数会变少；BookKeeper 用后台任务补：

- `Auditor` 监听元数据存储里的所有 Bookie：Bookie 掉线或会话超时后，把它承载的 Ledger 标记为 under-replicated（[Auditor.java:58-68](../bookkeeper-server/src/main/java/org/apache/bookkeeper/replication/Auditor.java#L58-L68)）；
- `ReplicationWorker` 从 under-replication manager 领取待修复 Ledger，打开后找出缺失副本的 fragment，调用 `admin.replicateLedgerFragment(...)` 从存活副本复制到新 Bookie（[ReplicationWorker.java:289-303](../bookkeeper-server/src/main/java/org/apache/bookkeeper/replication/ReplicationWorker.java#L289-L303)、[444-476](../bookkeeper-server/src/main/java/org/apache/bookkeeper/replication/ReplicationWorker.java#L444-L476)）。

也就是说：**在线写入靠客户端换节点（请求级失败即触发、按 Ledger 局部生效），离线数据靠 Auditor / ReplicationWorker 后台补副本（受元数据会话超时和审计周期影响，慢一些）。**

#### 5 台 Bookie 与 3-2-2 模型的故障推演

以 5 台 Bookie 运行 `(E=3, Qw=2, Qa=2)`（Pulsar 常见配置，每本 Ledger 从 5 台里选 3 台组成 ensemble）：

| 故障规模 | 健康 Bookie 数 | BookKeeper 的表现 |
|---|---|---|
| 坏 1 台 | 4 | 不在受影响 Ledger 的 ensemble 里的 Ledger 无感；在的 Ledger 把坏的那台换成剩余健康 Bookie，继续写 |
| 坏 2 台 | 3 | 若两个坏位都在某 Ledger 的 ensemble 里，可逐个替换成另外两台健康节点，新写入可继续；**但 Qw=2 只有 2 份副本，之前已确认的某条 entry 如果两份副本恰好都在坏掉的两台上，存在丢失风险** |
| 坏 3 台 | 2 | 健康节点数少于 ensemble 大小 3，无法补齐 ensemble；`replaceBookiesInEnsemble` 抛 `BKNotEnoughBookiesException`，写失败、LedgerHandle 关闭，新 Ledger 也建不出来 |

对照 Kafka（5 台 Broker、RF=3、`min.insync.replicas=2`、`acks=all`）：

- 坏 1 台：只有该节点当 leader 的分区需要等 controller 选主，其他分区不受影响，选主完成后 producer 重试成功；
- 坏 2 台且正好是某分区的 2 个副本：该分区剩余 1 个副本小于 `min.insync.replicas=2`，写会失败，直到节点恢复或副本追上；Kafka 不会自动用空闲节点补副本；
- 耐久性上 Kafka 该分区有 3 份副本，BookKeeper `(3,2,2)` 每条 entry 只有 2 份；如果要求"同时坏 2 台不丢数据"，需要把 `writeQuorum` 提到 3（如 `(3,3,2)`）或增加副本数 / 节点数。

#### 边界与前提

- **metadata store 必须可达**：首次 `openLedger`、`BookieWatcher` 维护可用 Bookie 视图（[BookieWatcherImpl.java:55-61](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookieWatcherImpl.java#L55-L61)）、`ensembleChangeLoop` 写入新 ensemble 都依赖元数据存储。已经打开的 Ledger 在不需要换节点时可以继续用内存中的 ensemble 读写。
- **需要足够多的健康 Bookie**：对 `(3,2,2)` 与 5 台机器，最多坏 2 台还能重建 ensemble 继续写；坏 3 台则无法保持 ensemble 大小 3。`Bookie` 是否存活注册在元数据存储里（会话超时判定），这会影响新 Ledger 选点和 Auditor 判死；而**已有 Ledger 的 writer 是按单次请求失败/超时本地判定并立即换节点**，无需等集群宣告 Bookie 死亡。
- **客户端自身**：如果本机到集群的网络整体断开，当然无法写入（与 Kafka producer 断网一样）；只是到个别 Bookie 不通时才走上述换节点。
- **单 writer 与 fencing**：同一本 Ledger 同时只有一个 writer；writer 客户端宕机后，新 writer 经 recovery + fence 接管，旧 writer 再写会收到 `LedgerFencedException` 并走不可恢复错误处理（[PendingAddOp.java:344-351](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L344-L351)）。
- **耐久性取舍**：`(3,2,2)` 的 `Qw=2` 换来了更低的网络/存储放大（每条 entry 2 份），但不如 RF=3 那样能承受任意 2 台永久损坏；对双点永久故障有要求时，应使用 `Qw=3`（如 `(3,3,2)`）或更多副本。

### 9.7 一句话总结

**Kafka 的日志存储是"一本由 leader 管理、follower 来抄的账本"；BookKeeper 是"客户端把账本复印件并行送进多个专业仓库，仓库先用流水簿保命，再后台整理上架并建索引"。** 所以 Kafka 简单直接、单分区顺序读写吞吐强，但计算存储绑在一起；BookKeeper 是更纯粹的共享 append-only 存储层，副本与调度在客户端和上层，扩展和解耦更好，代价是组件更多、写入双份落盘与后台整理。

## 10. Kafka partition 与 BookKeeper Ledger 的概念对标及使用示例

> 本章回答"Kafka 的 partition 对应 BookKeeper 的什么"，并给出可直接参考的 BookKeeper 客户端代码示例，以及 Pulsar、DistributedLog、HDFS、Pravega 等项目的具体用法。示例代码并非仓库源码，但用到的 API 签名已按本地最新基线核对（[api/BookKeeper.java:36-68](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/BookKeeper.java#L36-L68) 等）。

### 10.1 Kafka partition 在 BookKeeper 中的对应关系

**最直接对应：`Ledger`（账本）**——一段只追加、有唯一 `ledgerId`、条目按 `entryId` 顺序排列的有界日志，是复制（ensemble / writeQuorum / ackQuorum）、故障恢复与 fencing 的基本单位。

但按 Kafka 的完整语义要拆成两层看：

- **Kafka partition（逻辑上无限长的有序日志，被切成多个 segment）** ≈ **Pulsar 的 `ManagedLedger`**：由**多个 BookKeeper Ledger 顺序拼接**而成的逻辑日志，外加 cursor 与保留（retention）策略。
- **Kafka segment（有界日志段）** ≈ **一个 BookKeeper `Ledger`**：写满、按时间或写失败时关闭旧 Ledger 并创建新 Ledger；关闭后不可再追加。

```mermaid
%%{init: {'look': 'handDrawn'}}%%
flowchart TB
    subgraph K["Kafka topic-partition（逻辑日志，持续增长）"]
        direction LR
        KS0["segment 0<br/>offset 0..999"] --> KS1["segment 1<br/>offset 1000..1999"] --> KS2["segment 2（当前）<br/>offset 2000.."]
    end
    subgraph P["Pulsar ManagedLedger（一个 topic-partition）"]
        direction LR
        PL0["BookKeeper Ledger A<br/>entryId 0..N"] --> PL1["BookKeeper Ledger B<br/>entryId 0..M"] --> PL2["BookKeeper Ledger C（当前写入）"]
    end
```

| Kafka | BookKeeper / Pulsar | 说明 |
|---|---|---|
| topic-partition（逻辑日志） | **Ledger（内核单位）**；完整语义 ≈ Pulsar `ManagedLedger`（多个 Ledger） | BookKeeper 只有 Ledger，没有 topic / partition / retention，这些由上层实现 |
| segment（有界日志段） | **Ledger** | Ledger 有界、只追加：写满或上层主动滚动后 `close`，不可变 |
| offset（分区内位置） | `entryId`（Ledger 内递增）+ `ledgerId` 序列 | 经典 `addEntry` 自动从 0 递增（[LedgerHandle.java:1716-1732](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1716-L1732)）；`LedgerHandleAdv` 可显式指定 `entryId`（[BookKeeper.java:1008](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L1008)、[api/WriteAdvHandle.java:42-54](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/WriteAdvHandle.java#L42-L54)）；Pulsar 用 `(ledgerId, entryId)` 表示消息位置 |
| replica / leader / ISR | ensemble + writeQuorum + ackQuorum，无 leader | 客户端单 writer 轮转多写；失败由客户端 ensemble change（9.6 节） |
| retention / compaction | BookKeeper 无；上层删除 Ledger（Bookie GC / EntryLog compaction 只回收空间） | Pulsar 负责 retention、compaction、分层存储 |
| broker（存算一体） | Bookie（存储）+ metadata store + client | 计算与存储可分离 |

对应到 BookKeeper 客户端 API：

| Kafka 动作 | BookKeeper API | 代码位置 |
|---|---|---|
| 创建分区 / 日志段 | `newCreateLedgerOp().withEnsembleSize(3).withWriteQuorumSize(2).withAckQuorumSize(2)...execute()`，或低层 `BookKeeper#createLedger(...)` | [api/BookKeeper.java:36-68](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/BookKeeper.java#L36-L68)、[api/CreateBuilder.java:38-116](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/CreateBuilder.java#L38-L116)、[BookKeeper.java:954](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L954) |
| produce 追加 | `WriteHandle#append / appendAsync`（返回 `entryId`），或低层 `LedgerHandle#addEntry / asyncAddEntry` | [api/WriteHandle.java:50-105](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/WriteHandle.java#L50-L105)、[LedgerHandle.java:1416-1469](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1416-L1469) |
| consume 按位置读 | `newOpenLedgerOp().withLedgerId(id)...` → `ReadHandle#read(firstEntry, lastEntry)` / `readAsync` | [api/OpenBuilder.java:44-74](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/OpenBuilder.java#L44-L74)、[api/ReadHandle.java:46-74](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/ReadHandle.java#L46-L74) |
| 读取单条 | `LedgerEntries#iterator()`、`LedgerEntry#getEntryId() / getEntryBytes()` | [api/LedgerEntry.java:46-87](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/LedgerEntry.java#L46-L87) |
| 删除过期段 | `newDeleteLedgerOp().withLedgerId(id).execute()`，或低层 `BookKeeper#deleteLedger(id)` | [api/DeleteBuilder.java:43](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/DeleteBuilder.java#L43)、[BookKeeper.java:1452](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L1452) |

### 10.2 代码示例一 BookKeeper 原生 API 的日志写入与读取

下面示例使用高层客户端 API（与仓库测试 [BookKeeperApiTest.java:72-105](../bookkeeper-server/src/test/java/org/apache/bookkeeper/client/api/BookKeeperApiTest.java#L72-L105) 的用法一致）：创建 `(3,2,2)` 的 Ledger，追加 3 条记录（返回 `entryId`），关闭后打开只读，按 `entryId` 区间读取，最后删除。

```java
import org.apache.bookkeeper.client.api.*;
import org.apache.bookkeeper.conf.ClientConfiguration;

import java.nio.charset.StandardCharsets;

public class LedgerLogDemo {
    public static void main(String[] args) throws Exception {
        ClientConfiguration conf = new ClientConfiguration();
        conf.setMetadataServiceUri("zk://127.0.0.1:2181/ledgers"); // 按实际 metadata store 修改
        byte[] passwd = "ledger-pass".getBytes(StandardCharsets.UTF_8);

        try (BookKeeper bk = BookKeeper.newBuilder(conf).build()) {
            // 1) 创建 Ledger（≈ 一个日志段）：E=3, Qw=2, Qa=2
            long ledgerId;
            try (WriteHandle writer = bk.newCreateLedgerOp()
                    .withEnsembleSize(3)
                    .withWriteQuorumSize(2)
                    .withAckQuorumSize(2)
                    .withDigestType(DigestType.CRC32)
                    .withPassword(passwd)
                    .execute().get()) {

                ledgerId = writer.getId();
                for (int i = 0; i < 3; i++) {
                    byte[] msg = ("msg-" + i).getBytes(StandardCharsets.UTF_8);
                    long entryId = writer.append(msg);   // 返回 entryId，类似本段内的 offset
                    System.out.println("ledger=" + ledgerId + ", entryId=" + entryId);
                }
            } // close() 后 Ledger 不可再追加；上层可创建下一本 Ledger（类似 segment 滚动）

            // 2) 打开 Ledger 并顺序读取
            try (ReadHandle reader = bk.newOpenLedgerOp()
                    .withLedgerId(ledgerId)
                    .withDigestType(DigestType.CRC32)
                    .withPassword(passwd)
                    .withRecovery(false)
                    .execute().get()) {

                long lac = reader.getLastAddConfirmed();      // 最后一条已确认的 entryId（这里为 2）
                System.out.println("LAC = " + lac);
                try (LedgerEntries entries = reader.read(0, lac)) {
                    for (LedgerEntry e : entries) {
                        System.out.println("entryId=" + e.getEntryId()
                                + ", data=" + new String(e.getEntryBytes(), StandardCharsets.UTF_8));
                    }
                }
            }

            // 3) 删除 Ledger（类比删除过期 segment / 分区数据）
            bk.newDeleteLedgerOp().withLedgerId(ledgerId).execute().get();
        }
    }
}
```

输出示意（`ledgerId` 由集群分配）：

```text
ledger=3, entryId=0
ledger=3, entryId=1
ledger=3, entryId=2
LAC = 2
entryId=0, data=msg-0
entryId=1, data=msg-1
entryId=2, data=msg-2
```

> 异步追加：`writer.appendAsync(byte[])` 返回 `CompletableFuture<Long>`（[api/WriteHandle.java:94-95](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/WriteHandle.java#L94-L95)）；Pulsar 内部也是通过低层 `LedgerHandle.asyncAddEntry` 走这条路径。`execute()` 返回的是 `CompletableFuture`，示例中用 `.get()` 同步等待结果。

### 10.3 代码示例二 用 Ledger 模拟 partition 的滚动与游标

Kafka 的 offset 在分区内连续单调；BookKeeper 的 `entryId` 每本 Ledger 从 0 重新开始。要在 BookKeeper 上模拟 partition 语义，需要上层维护 **Ledger 列表 + `(ledgerId, entryId)` 游标**。下面是示意代码（省略恢复、元数据持久化、保留策略与并发控制）：

```java
import java.util.*;

class PartitionLog {
    private final BookKeeper bk;
    private final byte[] passwd = "ledger-pass".getBytes(StandardCharsets.UTF_8);
    private final int maxEntriesPerLedger = 1000;          // 类比 log.segment.bytes 的滚动阈值
    private final List<Long> ledgers = new ArrayList<>();  // 上层维护的 segment 列表
    private WriteHandle writer;
    private int countInLedger;

    // 生产：返回位置 (ledgerId, entryId)，类似 (segment, offset)
    long[] append(byte[] msg) throws Exception {
        if (writer == null || countInLedger >= maxEntriesPerLedger) {
            if (writer != null) {
                writer.close();                            // 关闭旧 Ledger，之后不可写
            }
            writer = bk.newCreateLedgerOp()
                    .withEnsembleSize(3).withWriteQuorumSize(2).withAckQuorumSize(2)
                    .withDigestType(DigestType.CRC32).withPassword(passwd)
                    .execute().get();
            ledgers.add(writer.getId());                   // 新 Ledger 作为下一个日志段
            countInLedger = 0;
        }
        long entryId = writer.append(msg);                 // 本 Ledger 内递增的 entryId
        countInLedger++;
        return new long[] { writer.getId(), entryId };
    }

    // 消费：从 (ledgerId, nextEntryId) 继续读，必要时跨到后续 Ledger
    List<byte[]> readFrom(long ledgerId, long nextEntryId, int max) throws Exception {
        List<byte[]> result = new ArrayList<>();
        int start = ledgers.indexOf(ledgerId);
        for (int i = start; i < ledgers.size() && result.size() < max; i++) {
            long lId = ledgers.get(i);
            long from = (lId == ledgerId) ? nextEntryId : 0;
            try (ReadHandle reader = bk.newOpenLedgerOp()
                    .withLedgerId(lId).withDigestType(DigestType.CRC32)
                    .withPassword(passwd).withRecovery(false).execute().get()) {
                long lac = reader.getLastAddConfirmed();
                if (from <= lac) {
                    try (LedgerEntries entries = reader.read(from, lac)) {
                        for (LedgerEntry e : entries) {
                            if (result.size() == max) break;
                            result.add(e.getEntryBytes());
                        }
                    }
                }
            }
        }
        return result;
    }
}
```

这就是 Pulsar `ManagedLedger` 的核心思路：**partition 的"连续 offset" = 上层维护的 Ledger 顺序 + 每本 Ledger 的 `entryId`**；滚动 Ledger 等价于 Kafka 切 segment；删除旧 Ledger 等价于 retention 过期清理。示意代码里读当前仍打开的 Ledger 只能看到已确认部分；生产环境需要按需开启 recovery、持久化 Ledger 列表与游标。

### 10.4 其他项目如何使用 BookKeeper

BookKeeper 官方 [README.md:7-14](../README.md#L7-L14) 列出的典型场景：WAL（HDFS NameNode、Pravega）、Message Store（Pulsar）、Offset/Cursor Store（Pulsar）、Object/Blob Store（状态机快照）。具体项目如下。

#### Apache Pulsar

- **映射**：一个 topic-partition → 一个 `ManagedLedger` → 多本 BookKeeper Ledger；每条消息 = Ledger 的一条 entry。Pulsar 的 [PIP-460](https://github.com/apache/pulsar/blob/master/pip/pip-460.md) 对 ManagedLedger 的定义就是 "Pulsar's abstraction over Apache BookKeeper, providing an append-only log with cursor-based consumption tracking"。
- **写入链路**（参考文章与本文第 4 章）：`ManagedLedgerImpl#asyncAddEntry → ... → LedgerHandle#asyncAddEntry → OpAddEntry#initiate → ... → BookieClient#addEntry`，最终按 `(E, Qw, Qa)` 写入多个 Bookie。
- **消费与游标**：`ManagedCursor` 记录消费位置（本质是 `(ledgerId, entryId)`）；新消费者从该位置继续读。
- **Ledger 滚动**：达到条目数 / 大小 / 时间阈值或写入失败时，关闭当前 Ledger 并创建新 Ledger，`ManagedLedger` 维护有序的 ledger 列表；过期后删除旧 Ledger 释放空间。
- **Broker 无状态**：存算分离，扩容 Broker 不搬数据；Bookie 扩容后新 Ledger 自然落到新节点。

#### Apache DistributedLog（本仓库 `stream/distributedlog`）

DistributedLog 的模型与本话题最贴近：**一个日志流（log stream）被切成多个 log segment，每个 log segment 就是一个 BookKeeper Ledger**。仓库里的真实代码 [BKLogSegmentEntryWriter.java:30-63](../stream/distributedlog/core/src/main/java/org/apache/distributedlog/impl/logsegment/BKLogSegmentEntryWriter.java#L30-L63) 直接把 `LedgerHandle` 当 segment writer 用：

```java
// 真实代码节选：stream/distributedlog/.../logsegment/BKLogSegmentEntryWriter.java:30-63
public class BKLogSegmentEntryWriter implements LogSegmentEntryWriter {
    private final LedgerHandle lh;

    public long getLogSegmentId() {                 // 日志段 ID 就是 ledgerId
        return lh.getId();
    }

    public void asyncAddEntry(ByteBuf entry, AsyncCallback.AddCallback callback, Object ctx) {
        lh.asyncAddEntry(entry, callback, ctx);     // 追加记录 = 追加 ledger entry
    }

    public long size() {                            // 段大小 = ledger 当前长度
        return lh.getLength();
    }
}
```

（构造函数、`getLedgerHandle()` 与 `asyncClose()` 等在节选中省略。）

#### HDFS NameNode edit log（BookKeeperJournalManager）

- HDFS NameNode 用 edit log 记录命名空间变更（WAL）。`JournalManager` 实现除默认的 QJM（QuorumJournalManager，JournalNode 方案）外，还有基于 BookKeeper 的 `BookKeeperJournalManager`（BKJM）方案（参考 [BookKeeper 与 Hadoop NameNode HA 的使用分析](https://m.blog.csdn.net/pelick/article/details/18559439)）。
- **映射**：一个 edit log 段 = 一个 BookKeeper Ledger；一条 `FSEditLogOp` 序列化后 = 一个 entry；Standby NameNode 按 Ledger 顺序读取并回放；日志滚动 = 关闭当前 Ledger、创建新 Ledger；旧 writer 通过 fence 防止双写。
- 结构示意（非 Hadoop 源码原文）：

```java
// HDFS BKJM 思路示意：edit log 段 <-> Ledger
LedgerHandle editLedger = bk.createLedger(3, 2, 2, DigestType.CRC32, passwd);
long txId = editLedger.addEntry(serialize(editLogOp)); // 一条 FSEditLogOp 对应一个 entry
// 日志滚动：editLedger.close(); 新建下一本 ledger；Standby 按 ledger 顺序回放
```

#### Apache Pravega

- Pravega Segment Store 的操作日志 / Durable Log（WAL）持久化在 BookKeeper Ledger 上：写请求先顺序追加到 BookKeeper，保证耐久后再确认；长期数据异步卸载到 HDFS / S3 等 Tier-2 存储（参见 [InfoQ：Pravega 与 BookKeeper](https://www.infoq.cn/article/TWdsrlP_OfRoVpdP9xi4) 与 [README.md:7-14](../README.md#L7-L14)）。
- 分工：BookKeeper 提供低延迟、多副本的"段日志"，Pravega 自己负责 Segment 切分 / 合并、弹性伸缩和 retention。

#### 仓库内的 Table Service 与 stream storage

`stream` 模块在 BookKeeper 的流存储之上提供 Table（KV）服务（[stream/README.md:1-3](../stream/README.md#L1-L3)），属于 BookKeeper 自带的"上层应用"，可以作为基于 Ledger 构建更高层抽象的参考。

### 10.5 小结

**Kafka 的 partition 是"一条由多个 segment 组成的逻辑日志"；BookKeeper 只有 segment 这一级的 `Ledger`；Pulsar 等上层用 `ManagedLedger` 把多本 Ledger 串成 partition 语义，并自己维护游标 `(ledgerId, entryId)`、滚动、恢复与保留策略。** 如果要用 BookKeeper 搭一个类似 Kafka 的系统，通常直接用 Pulsar / DistributedLog，而不是从裸 Ledger API 自己造。

### 10.6 BookKeeper 中与 Kafka offset 对应的概念

**结论**：BookKeeper 内核**没有** Kafka 那种"分区级连续 offset + 消费者提交位点（committed offset）"的一体化概念。它只有 **Ledger 内的 `entryId`**（一条记录在本 Ledger 内的位置）、**`ledgerId`**（这本 Ledger 的全局唯一 ID）以及 **`LAC`**（最后被 `ackQuorum` 确认写入的位置）。消费进度由上层（如 Pulsar 的 `ManagedCursor`）维护；README 中的 "Offset/Cursor Store, e.g. Apache Pulsar" 是指可以用 BookKeeper 来存 offset/cursor，而不是 BookKeeper 自带 offset 语义（[README.md:7-14](../README.md#L7-L14)）。

#### BookKeeper 里的"位置类"概念

| 概念 | 含义 | 是不是消费位点 |
|---|---|---|
| `entryId` | Ledger 内记录序号，**客户端分配**：`LedgerHandle` 中 `long entryId = ++lastAddPushed`（[LedgerHandle.java:1716-1732](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1716-L1732)），初始为 `INVALID_ENTRY_ID`（[LedgerHandle.java:163](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L163)），经典用法每本 Ledger 从 0 递增；`LedgerHandleAdv` / `WriteAdvHandle` 可显式指定（[BookKeeper.java:1008](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L1008)、[api/WriteAdvHandle.java:42-54](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/WriteAdvHandle.java#L42-L54)） | 不是。它是记录在**本 Ledger** 内的逻辑位置，作用类似 Kafka offset，但换一本 Ledger 就重新从 0 开始 |
| `ledgerId` | Ledger 唯一 ID；与 `entryId` 组成上层位置 `(ledgerId, entryId)` | 不是 |
| `LAC`（Last Add Confirmed） | 本 Ledger 最后被 `ackQuorum` 确认的 `entryId`；随 entry 头部传播（[DigestManager.java:169-181](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/checksum/DigestManager.java#L169-L181) 的 `lastAddConfirmed` 字段），Bookie 侧从 entry 偏移 16 读出 lac（[SingleDirectoryDbLedgerStorage.java:472-474](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L472-L474)）并更新缓存（[SingleDirectoryDbLedgerStorage.java:510](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L510)）；`ReadHandle#getLastAddConfirmed()` 可读（[api/ReadHandle.java:210](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/ReadHandle.java#L210)） | 不是。它是**写入确认 / 可见上界**，概念上更接近 Kafka 的 High Watermark |
| `LAST_ADD_CONFIRMED = -1` | 读请求传 `entryId = -1` 表示"读最后一条 / 查 LAC"（[BookieProtocol.java:57](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieProtocol.java#L57)、[SingleDirectoryDbLedgerStorage.java:586-588](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L586-L588)） | 不是，只是读取哨兵 |
| `lastLogMark` / checkpoint | Journal 回放起点与刷盘水位 | 内部恢复机制，与 offset 无关 |

从客户端 API 也能看出：`BookKeeper` 只有创建 / 打开 / 删除 / 列 Ledger 的操作（[api/BookKeeper.java:36-68](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/BookKeeper.java#L36-L68)），读数据必须显式给 `(ledgerId, 起始 entryId, 结束 entryId)`（[api/ReadHandle.java:46-74](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/ReadHandle.java#L46-L74)），**没有 `seek(offset)`，也没有 `commitOffset()` 这类消费组位点接口**。

#### 与 Kafka offset 的对照

| 维度 | Kafka | BookKeeper | Pulsar（典型上层） |
|---|---|---|---|
| 记录定位 | partition 内连续 `offset`，跨 segment 一直递增 | `(ledgerId, entryId)`；`entryId` 每本 Ledger 从 0 开始 | `MessageId` ≈ `(ledgerId, entryId)` + batchIndex |
| 谁分配 | leader 分配 offset | 客户端分配 `entryId`（`LedgerHandleAdv` 可显式指定） | BookKeeper 客户端 |
| 物理位置索引 | `.index`：`offset → 文件位置`（稀疏） | EntryIndex：`(ledgerId, entryId) → location`（稠密） | 同 BookKeeper |
| 写入确认水位 | LEO / HW | `LAC`（ackQuorum 确认的最后 entryId） | 同 BookKeeper |
| 消费位点保存 | Broker 端 `__consumer_offsets` | **没有**；内核不关心谁读到哪 | `ManagedCursor` 保存 `markDeletePosition` 等，由 Pulsar 持久化 |

#### Pulsar 是怎么使用（补齐 offset 语义与消费位点）

```mermaid
%%{init: {'look': 'handDrawn'}}%%
flowchart LR
    Prod["Pulsar Producer"] --> Broker["Broker<br/>ManagedLedgerImpl.asyncAddEntry"]
    Broker --> LA["BookKeeper Ledger A<br/>ledgerId=10"]
    LA -->|"写满 / 时间到 / 写失败时滚动"| LB["BookKeeper Ledger B<br/>ledgerId=15"]
    CA["Subscription A 的 ManagedCursor<br/>markDeletePosition=(10, 3)"] -.->|"按 (ledgerId, entryId) 读取"| LA
    CA -.->|"跨 Ledger 继续读"| LB
    CB["Subscription B 的 ManagedCursor<br/>markDeletePosition=(15, 1)"] -.->|"独立游标"| LB
```

1. **Topic-partition → ManagedLedger → 多本 Ledger**：Pulsar 的一个持久化 topic-partition 对应一个 `ManagedLedger`；Broker 收到消息后通过 `ManagedLedgerImpl.asyncAddEntry → ... → LedgerHandle.asyncAddEntry → PendingAddOp.initiate → BookieClient.addEntry` 追加到当前 Ledger（见 4.1 节）。达到条目数、大小、时间阈值或写入失败时，ManagedLedger 关闭旧 Ledger 并创建新 Ledger，内部维护 Ledger 的有序列表。Pulsar 的 [PIP-460](https://github.com/apache/pulsar/blob/master/pip/pip-460.md) 将 ManagedLedger 描述为"Pulsar's abstraction over Apache BookKeeper, providing an append-only log with cursor-based consumption tracking"。
2. **MessageId / Position 充当 offset 角色**：Pulsar 不把 offset 存成单个连续 long，而是用消息位置 `(ledgerId, entryId)`（批量消息再加 batchIndex）标识一条消息，即 `MessageId`（内部常见为 `PositionImpl`、`MessageIdImpl`、`BatchMessageIdImpl` 等）。它与 Kafka offset 一样能唯一定位一条消息、用于 seek 与恢复消费；换 Ledger 时 `ledgerId` 变化、`entryId` 从 0 开始，读者和游标用二元组继续，不依赖连续数字。
3. **消费进度由 ManagedCursor（订阅游标）维护**：Pulsar 中"消费者组"对应的概念是 **Subscription（订阅）**：同一订阅内多个 consumer 共享游标、负载分担；不同订阅各自拥有独立游标（类似多个 consumer group）。`ManagedCursor` 中记录：
   - `readPosition`：下一条要读的位置；
   - `markDeletePosition`：所有小于等于该位置的消息都已确认（cumulative ack 推进它）；
   - `individualDeletedMessages`：乱序 ack 的单条/区间（individual ack）。
   消费者 ack 只是推进 cursor 状态，**不会修改 BookKeeper 里已写入的 Ledger**（Ledger 关闭后不可变）。cursor 状态由 Pulsar 自己持久化（元数据存储 / 游标存储），BookKeeper 作为消息数据存储层，也可以承担 Offset/Cursor Store 的角色（[README.md:7-14](../README.md#L7-L14)）。
4. **Seek / reset / 起始位置**：
   - 订阅的初始位置（Earliest / Latest）、`consumer.seek(MessageId)`、Admin 的 `resetCursor`（按 MessageId 或按时间）等，本质都是把 cursor 的 `readPosition` 设为某个 `MessageId` 或按时间查出的 `(ledgerId, entryId)`；
   - Pulsar `Reader` 同样用 `startMessageId(MessageId.earliest / latest / 指定 MessageId)` 指定起点，最接近 Kafka 的"按 offset seek"；
   - 批量消息在 entry 内部还有 batchIndex，所以完整位置是 `(ledgerId, entryId, batchIndex)`。
5. **Retention 与 Ledger 删除**：只有当某本 Ledger 被所有相关订阅的 cursor 越过（全部确认），并满足 retention 时间 / 大小条件后，Pulsar 才删除整本 Ledger；cursor 位点因此也起到"阻止旧 Ledger 被过早回收"的作用（类似 Kafka 的 committed offset 阻止被 retention 删除）。

| Kafka 概念 | Pulsar 对应概念 | 说明 |
|---|---|---|
| topic-partition | topic-partition → ManagedLedger | ManagedLedger 由多本 BookKeeper Ledger 组成 |
| offset | `MessageId` / Position：`(ledgerId, entryId[, batchIndex])` | 定位消息与 seek 的依据；不是单个连续 long |
| consumer group | Subscription（订阅） | 同订阅内 consumer 共享游标；不同订阅独立游标 |
| committed offset | `ManagedCursor` 的 `markDeletePosition` / `readPosition` / `individualDeletedMessages` | 由 Pulsar 持久化，不写入消息 Ledger |
| `seek(offset)` | `consumer.seek(MessageId)` / Reader `startMessageId(...)` / Admin `resetCursor` | 都是修改 cursor 的读取位置 |
| offset 阻止删段 | cursor 未越过的 Ledger 不会被 retention 删除 | 所有相关 cursor 越过 + retention 到期后才删 Ledger |
| `__consumer_offsets` | Pulsar 元数据存储 / 游标存储（BookKeeper 也可作 Offset/Cursor Store） | 游标由 Pulsar 负责持久化 |

> 与 Kafka 的差别：Kafka 的 offset 是**单个连续 long**，同时承担"记录位置 + 消费进度"两件事；BookKeeper 把"记录位置"下放为 `(ledgerId, entryId)`，把"消费进度"留给上层；Pulsar 再把两者包装成 `MessageId` + `ManagedCursor`。这就是为什么 Pulsar 里看不到像 Kafka 那样单调递增的 offset 数字，但定位、seek、多订阅独立消费、retention 这些能力都齐全。裸 BookKeeper 上自行保存游标的示意见 10.3 节 `PartitionLog`；DistributedLog 则用 `DLSN = (logSegmentSeqNo, entryId, slotId)` 作为流内位置（[DLSN.java:28-40](../stream/distributedlog/protocol/src/main/java/org/apache/distributedlog/DLSN.java#L28-L40)）。

## 附录 A 源码索引

| 文件 | 关键符号 / 行号 | 用途 |
|---|---|---|
| [pom.xml](../pom.xml#L26) | `4.18.0-SNAPSHOT` | 版本基线 |
| [client/BookKeeper.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L109) | `createLedger` [916](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L916)/[954](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookKeeper.java#L954) | 客户端入口与 `(E, Qw, Qa)` API |
| [client/LedgerHandle.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1716) | `asyncAddEntry` [1416](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1416)/[1469](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1469)、`doAsyncAddEntry` [1716-1776](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/LedgerHandle.java#L1716-L1776) | 客户端分配 `entryId`、驱动 `PendingAddOp` |
| [client/PendingAddOp.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L146) | `sendWriteRequest` [146-153](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L146-L153)、`initiate` [246-275](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L246-L275)、`writeComplete` [278](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingAddOp.java#L278) | 扇出写入、ackQuorum 判定 |
| [client/RoundRobinDistributionSchedule.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/RoundRobinDistributionSchedule.java#L40) | `getWriteSetBookieIndex` [58-60](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/RoundRobinDistributionSchedule.java#L58-L60) | `(E, Qw, Qa)` 轮转写集合：`(entryId + i) % ensembleSize` |
| [client/EnsembleUtils.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/EnsembleUtils.java#L37) | `replaceBookiesInEnsemble` [37-90](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/EnsembleUtils.java#L37-L90) | 故障 Bookie 替换；无可用替换时抛 `BKNotEnoughBookiesException` |
| [client/PendingReadOp.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingReadOp.java#L358) | `sendNextRead` [358-388](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingReadOp.java#L358-L388)、`logErrorAndReattemptRead` [391-421](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingReadOp.java#L391-L421)、`maybeSendSpeculativeRead` [334-351](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/PendingReadOp.java#L334-L351) | 读副本失败后换下一台、提前 speculative read |
| [client/BookieWatcherImpl.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookieWatcherImpl.java#L55) | 可用 Bookie 视图说明 [55-61](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/BookieWatcherImpl.java#L55-L61) | 从元数据存储维护可用 Bookie 视图，供替换选点 |
| [conf/ClientConfiguration.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L620) | 默认超时 [620-621](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L620-L621)/[646-647](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L646-L647)、`getAddEntryQuorumTimeout` [669-670](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L669-L670)、`getDelayEnsembleChange` [1875-1876](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L1875-L1876)、`getMaxAllowedEnsembleChanges` [1985-1986](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ClientConfiguration.java#L1985-L1986) | 客户端超时与换节点相关开关 |
| [proto/AddCompletion.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/AddCompletion.java#L98) | `maybeTimeout` [98-106](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/AddCompletion.java#L98-L106) | 单个写请求超时（默认 5s）判定 |
| [replication/Auditor.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/replication/Auditor.java#L58) | Auditor 职责说明 [58-68](../bookkeeper-server/src/main/java/org/apache/bookkeeper/replication/Auditor.java#L58-L68) | 检测掉线 Bookie，标记 under-replicated Ledger |
| [replication/ReplicationWorker.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/replication/ReplicationWorker.java#L289) | `rereplicate` [289-303](../bookkeeper-server/src/main/java/org/apache/bookkeeper/replication/ReplicationWorker.java#L289-L303)、[444-476](../bookkeeper-server/src/main/java/org/apache/bookkeeper/replication/ReplicationWorker.java#L444-L476) | 后台从存活副本复制缺失 fragment 到新 Bookie |
| [proto/checksum/DigestManager.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/checksum/DigestManager.java#L169) | `computeDigestAndPackageForSendingV3` [169-181](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/checksum/DigestManager.java#L169-L181) | Entry 包头与摘要打包 |
| [proto/BookieServer.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieServer.java#L113) | `new BookieRequestProcessor` [113-116](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieServer.java#L113-L116) | 服务端装配 |
| [proto/BookieRequestHandler.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestHandler.java#L90) | `channelRead` [90-97](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestHandler.java#L90-L97) | Netty 入口 |
| [proto/BookieRequestProcessor.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L65) | `processRequest` [314-370](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L314-L370)、`processAddRequestV3` [444-474](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L444-L474)、`processReadRequestV3` [509-557](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieRequestProcessor.java#L509-L557) | 请求路由与线程池 |
| [proto/WriteEntryProcessorV3.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/WriteEntryProcessorV3.java#L45) | `getAddResponse` [45-166](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/WriteEntryProcessorV3.java#L45-L166)、`run` [168-182](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/WriteEntryProcessorV3.java#L168-L182) | 写请求处理 |
| [proto/ReadEntryProcessorV3.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/ReadEntryProcessorV3.java#L167) | `readEntry` [167-189](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/ReadEntryProcessorV3.java#L167-L189)、`getReadResponse` [194-266](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/ReadEntryProcessorV3.java#L194-L266) | 读请求处理 |
| [proto/LongPollReadEntryProcessorV3.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/LongPollReadEntryProcessorV3.java#L39) | `readEntry` [74-124](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/LongPollReadEntryProcessorV3.java#L74-L124) | LAC 长轮询 |
| [proto/BookieClient.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieClient.java#L198) | `addEntry` [198-200](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieClient.java#L198-L200) | 客户端发送接口 |
| [client/api/BookKeeper.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/BookKeeper.java#L36) | `newBuilder` [44](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/BookKeeper.java#L44)、`newCreateLedgerOp` [53](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/BookKeeper.java#L53)、`newOpenLedgerOp` [60](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/BookKeeper.java#L60)、`newDeleteLedgerOp` [67](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/BookKeeper.java#L67) | 高层客户端 API 入口（第 10 章示例） |
| [client/api/WriteHandle.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/WriteHandle.java#L50) | `appendAsync` / `append` [94-105](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/WriteHandle.java#L94-L105)、`close` [162-181](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/WriteHandle.java#L162-L181) | 追加 entry 与关闭 Ledger |
| [client/api/ReadHandle.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/ReadHandle.java#L46) | `readAsync` [46](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/ReadHandle.java#L46)、`read` [74](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/ReadHandle.java#L74)、`getLastAddConfirmed` [210](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/ReadHandle.java#L210) | 按 entryId 区间读取 |
| [client/api/CreateBuilder.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/CreateBuilder.java#L38) / [OpenBuilder.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/OpenBuilder.java#L44) / [DeleteBuilder.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/DeleteBuilder.java#L43) | `withEnsembleSize` [47](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/CreateBuilder.java#L47)、`withLedgerId` [44](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/OpenBuilder.java#L44)、`withRecovery` [54](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/OpenBuilder.java#L54)、`withLedgerId` [43](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/DeleteBuilder.java#L43) | 创建 / 打开 / 删除 Ledger 构建器 |
| [client/api/LedgerEntry.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/LedgerEntry.java#L46) | `getLedgerId` [46](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/LedgerEntry.java#L46)、`getEntryId` [53](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/LedgerEntry.java#L53)、`getEntryBytes` [67](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/LedgerEntry.java#L67) | 读取用 LedgerEntry |
| [client/api/BookKeeperApiTest.java](../bookkeeper-server/src/test/java/org/apache/bookkeeper/client/api/BookKeeperApiTest.java#L72) | `checkEntries` [72](../bookkeeper-server/src/test/java/org/apache/bookkeeper/client/api/BookKeeperApiTest.java#L72)、`createLedgerWithEntries` [81](../bookkeeper-server/src/test/java/org/apache/bookkeeper/client/api/BookKeeperApiTest.java#L81)、`openReadHandle` [96](../bookkeeper-server/src/test/java/org/apache/bookkeeper/client/api/BookKeeperApiTest.java#L96) | 仓库内高层 API 用法示例 |
| [stream/.../BKLogSegmentEntryWriter.java](../stream/distributedlog/core/src/main/java/org/apache/distributedlog/impl/logsegment/BKLogSegmentEntryWriter.java#L30) | `getLogSegmentId` [44-46](../stream/distributedlog/core/src/main/java/org/apache/distributedlog/impl/logsegment/BKLogSegmentEntryWriter.java#L44-L46)、`asyncAddEntry` [53-57](../stream/distributedlog/core/src/main/java/org/apache/distributedlog/impl/logsegment/BKLogSegmentEntryWriter.java#L53-L57)、`size` [59-62](../stream/distributedlog/core/src/main/java/org/apache/distributedlog/impl/logsegment/BKLogSegmentEntryWriter.java#L59-L62) | DistributedLog：log segment = Ledger（10.4 节） |
| [client/api/WriteAdvHandle.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/WriteAdvHandle.java#L42) | `writeAsync(long entryId, ...)` [52](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/WriteAdvHandle.java#L52)/[77](../bookkeeper-server/src/main/java/org/apache/bookkeeper/client/api/WriteAdvHandle.java#L77) | 显式指定 `entryId` 写入（10.6 节） |
| [proto/BookieProtocol.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieProtocol.java#L57) | `LAST_ADD_CONFIRMED = -1` [57](../bookkeeper-server/src/main/java/org/apache/bookkeeper/proto/BookieProtocol.java#L57) | 读取"最后一条 / LAC"的哨兵值（10.6 节） |
| [stream/distributedlog/protocol/.../DLSN.java](../stream/distributedlog/protocol/src/main/java/org/apache/distributedlog/DLSN.java#L28) | DLSN 三段组成说明 [28-40](../stream/distributedlog/protocol/src/main/java/org/apache/distributedlog/DLSN.java#L28-L40) | DistributedLog 流内位置 `(logSegmentSeqNo, entryId, slotId)`（10.6 节） |
| [bookie/BookieImpl.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L89) | `readJournal` [530-632](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L530-L632)、`replay` [641-672](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L641-L672)、`addEntryInternal` [980-1016](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L980-L1016)、`addEntry` [1112-1143](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1112-L1143)、`readEntry` [1159-1188](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BookieImpl.java#L1159-L1188) | 单机 Bookie 门面 |
| [bookie/LedgerDescriptorImpl.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptorImpl.java#L150) | `addEntry` [150-158](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptorImpl.java#L150-L158)、`readEntry` [161-163](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptorImpl.java#L161-L163) | Ledger 句柄委托 |
| [bookie/LedgerDescriptorReadOnlyImpl.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptorReadOnlyImpl.java#L30) | [30-49](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerDescriptorReadOnlyImpl.java#L30-L49) | 只读句柄 |
| [bookie/HandleFactoryImpl.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L31) | `getHandle` [54-72](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L54-L72)、`getReadOnlyHandle` [75-84](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/HandleFactoryImpl.java#L75-L84) | 句柄缓存与读写分离 |
| [bookie/SortedLedgerStorage.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L52) | `addEntry` [194-203](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L194-L203)、`getEntry` [220-239](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L220-L239)、`checkpoint` [261-266](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SortedLedgerStorage.java#L261-L266) | 默认存储实现 |
| [bookie/EntryMemTable.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L48) | `EntrySkipList` [52-85](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L52-L85)、`snapshot` [166-197](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L166-L197)、`flushSnapshot` [241-268](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L241-L268)、`addEntry` [295-338](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryMemTable.java#L295-L338) | 跳表写缓冲 |
| [bookie/InterleavedLedgerStorage.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L86) | `addEntry` [394-404](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L394-L404)、`getEntry` [406-446](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L406-L446)、`processEntry` [549-565](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/InterleavedLedgerStorage.java#L549-L565) | EntryLog + LedgerCache 实现 |
| [bookie/storage/ldb/DbLedgerStorage.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L81) | `addEntry` [353-357](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L353-L357)、`getEntry` [359-362](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L359-L362)、`getLedgerStorage` [429-431](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/DbLedgerStorage.java#L429-L431) | 多目录 Db 存储 |
| [bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L91) | `addEntry` [468-514](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L468-L514)、`triggerFlushAndAddEntry` [516-565](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L516-L565)、`checkpoint` [790-886](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L790-L886)、`doGetEntry` [580-663](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/SingleDirectoryDbLedgerStorage.java#L580-L663) | Db 单目录核心 |
| [bookie/storage/ldb/EntryLocationIndex.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L46) | `getLocation` [73-100](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L73-L100)、`addLocation` [160-176](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/EntryLocationIndex.java#L160-L176) | RocksDB 位置索引 |
| [bookie/storage/ldb/WriteCache.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/WriteCache.java#L53) | `forEach` 排序写入 [220-252](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/storage/ldb/WriteCache.java#L220-L252) | Db 写缓存；checkpoint 时按 `(ledgerId, entryId)` 排序后再写 EntryLog |
| [bookie/DefaultEntryLogger.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L83) | `addEntry` [607-618](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L607-L618)、`readEntry` [834-843](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L834-L843)、`internalReadEntry` [845-876](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L845-L876)、`readEntrySize` [784-799](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L784-L799)、`validateEntry` [809-832](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/DefaultEntryLogger.java#L809-L832) | 默认 EntryLogger |
| [bookie/EntryLogManagerBase.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L40) | `addEntry` [70-83](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L70-L83)、`flush` [120-124](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L120-L124)、`flushLogChannel` [126-131](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerBase.java#L126-L131) | EntryLog 写入格式与刷盘 |
| [bookie/EntryLogManagerForSingleEntryLog.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerForSingleEntryLog.java#L42) | `flushCurrentLogs` [165-175](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/EntryLogManagerForSingleEntryLog.java#L165-L175) | 默认单 EntryLog 管理器 |
| [bookie/BufferedChannel.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L36) | `write` [117-178](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L117-L178)、`flush` [231-238](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L231-L238)、`forceWrite` [246-275](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedChannel.java#L246-L275) | 写缓冲与落盘 |
| [bookie/BufferedReadChannel.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedReadChannel.java#L33) | 构造 [49-57](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/BufferedReadChannel.java#L49-L57) | 读缓冲（默认 512B） |
| [bookie/Journal.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L70) | `logAddEntry` [923-945](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L923-L945)、`run` [989-1270](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L989-L1270)、`ForceWriteThread` [465-565](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L465-L565)、`checkpointComplete` [786-821](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/Journal.java#L786-L821) | WAL 与组提交 |
| [bookie/SyncThread.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SyncThread.java#L61) | `doCheckpoint` [102-126](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SyncThread.java#L102-L126)、`checkpoint` [168-191](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/SyncThread.java#L168-L191) | checkpoint 驱动 |
| [bookie/LedgerCacheImpl.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerCacheImpl.java#L42) | 构造 [54-62](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerCacheImpl.java#L54-L62)、`putEntryOffset` [105-107](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerCacheImpl.java#L105-L107) | 页式索引门面 |
| [bookie/IndexInMemPageMgr.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L56) | `putEntryOffset` [564-580](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L564-L580)、`getEntryOffset` [583-596](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/IndexInMemPageMgr.java#L583-L596) | 索引页缓存 |
| [bookie/LedgerEntryPage.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerEntryPage.java#L38) | `getIndexEntrySize` [52-54](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerEntryPage.java#L52-L54)、`setOffset` [163-169](../bookkeeper-server/src/main/java/org/apache/bookkeeper/bookie/LedgerEntryPage.java#L163-L169) | 8 字节索引项 |
| [conf/ServerConfiguration.java](../bookkeeper-server/src/main/java/org/apache/bookkeeper/conf/ServerConfiguration.java#L63) | 见 7.3 节表格 | 默认配置 |
| [bookkeeper-common/.../OrderedExecutor.java](../bookkeeper-common/src/main/java/org/apache/bookkeeper/common/util/OrderedExecutor.java#L52) | [52-60](../bookkeeper-common/src/main/java/org/apache/bookkeeper/common/util/OrderedExecutor.java#L52-L60)、`executeOrdered` [518-529](../bookkeeper-common/src/main/java/org/apache/bookkeeper/common/util/OrderedExecutor.java#L518-L529) | 按 key 保序的线程池 |

## 附录 B 术语表

| 术语 | 含义 |
|---|---|
| Ledger | 只追加的日志单元，有唯一 `ledgerId`，由多个 Entry 顺序组成 |
| Entry | Ledger 中的一条记录，由客户端写入，`entryId` 客户端递增分配 |
| Bookie | 单个存储节点，运行 `BookieImpl` 与 Journal / LedgerStorage |
| Ensemble / Write Quorum / Ack Quorum | `(E, Qw, Qa)`：候选 Bookie 数 / 每条写入副本数 / 成功确认数 |
| LAC（Last Add Confirmed） | 最后一个被确认写入的 `entryId`；`entryId = -1` 的读取表示读 LAC |
| Explicit LAC | 客户端显式写入的 LAC（`WRITE_LAC` 请求），经 Journal 特殊 Entry 持久化 |
| Journal | WAL 日志；默认 `journalWriteData=true`、`journalSyncData=true` |
| EntryLog | 存放实际 Entry 数据的文件；默认单文件上限 1GB，`location` 低 32 位为 `pos` |
| EntryLocation | `location = (logId << 32) \| pos`，EntryIndex 中保存的值 |
| EntryIndex | `(ledgerId, entryId) → location` 映射；Db 用 RocksDB，Sorted/Interleaved 用 `LedgerCacheImpl` |
| Checkpoint | `ledgerStorage.checkpoint` 刷写缓存到 EntryLog + 索引；`SyncThread` 驱动并更新 Journal `lastLogMark` |
| `ackBeforeSync`（`DEFERRED_SYNC`） | 允许在 Journal `flush` 到 page cache 后即回包（不等 fsync），后续用 `forceLedger` 强制落盘 |
| `journalWriteData=false` | 关闭 Journal 写入；写完 LedgerStorage 立即回包，有丢数据风险 |
| High Priority | recovery add / fencing 读等请求，使用独立的高优先级线程池 |
| Fence | 封闭 Ledger，防止旧客户端继续写入；fence 状态与 masterKey 记录在 Journal 中，回放时恢复 |
| Long Poll Read | 对 LAC 的长轮询读取，等待 LAC 更新后再返回 |
| Ensemble change | 写入过程中某 Bookie 失败或不可达时，客户端把它从 ensemble 中替换为健康 Bookie、更新 Ledger 元数据并重发在途 entry（9.6 节） |
| Under-replicated | 某 Bookie 掉线后副本数不足的 Ledger；Auditor 标记，ReplicationWorker 从存活副本补到新 Bookie |
| `addEntryQuorumTimeoutSec` | 可选的写入 quorum 超时（默认 -1 关闭）；触发后整个 LedgerHandle 失败，而不是换节点 |
| ManagedLedger | Pulsar 对 BookKeeper 的上层抽象：一个 topic-partition 对应的连续日志，由多本 BookKeeper Ledger 顺序拼接，并管理 cursor 与 retention（10.1 节） |
| BKJM（BookKeeperJournalManager） | HDFS NameNode 基于 BookKeeper 的 edit log JournalManager 实现；一个 edit log 段对应一个 Ledger（10.4 节） |
| MessageId / Position（Pulsar） | Pulsar 的消息位置，本质 `(ledgerId, entryId)`（批量消息加 batchIndex），承担 Kafka offset 的定位角色（10.6 节） |
| ManagedCursor（Pulsar） | 订阅的游标：记录 `markDeletePosition`、`readPosition`、`individualDeletedMessages`，是消费位点的真正载体（10.6 节） |

---

*文档编号 v5，2026-12-26 更新。文中所有源码链接均以本地 `master`（`3ada867191`，2026-12-23）为准；如后续代码升级导致行号漂移，请以类/方法名重新定位。*
