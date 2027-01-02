---
title: "Debezium Oracle 连接器 LogMiner 事务缓冲源码解析"
date: 2027-01-02T22:03:45+08:00
lastmod: 2027-01-02T22:03:45+08:00
draft: false
categories: ["Debezium"]
tags: ["Debezium", "Oracle", "LogMiner", "CDC", "源码"]
series: ["Debezium 源码解析"]
ShowToc: false
---
> **文档编号**：v1（2027-01-02）
> **代码基线**：`debezium/debezium` `main` 分支 commit `fe6f815252`（2027-01-02）
> **覆盖范围**：`debezium-connector-oracle` 中 buffered LogMiner 的事务缓冲：`LogMinerTransactionCache` 接口族、`PackedLogMinerTransactionCache`、`Transaction`、`OracleEventFormat`、`OraclePayloadCodec`、`PayloadChunk`、`PackedTransaction`、`ChunkStore` 各实现、`ProcessedTransactions`、`PartialRollbackFilter`，以及 `BufferedLogMinerStreamingChangeEventSource` 中的写入、提交、回滚、重读与批次回滚逻辑
> **引用约定**：文中源码链接为相对本文件所在 `notes/` 目录的仓库路径，格式 `[文件:行号](../仓库路径#L行号)`，行号基于上述 commit 逐条核对；代码节选为节选，`// ...` 表示省略了分支、日志或异常处理

| 版本 | 日期 | 说明 |
| --- | --- | --- |
| v1 | 2027-01-02 | 首版：梳理 buffered LogMiner 事务缓存的存储布局、生命周期、重读去重、批次回滚与部分回滚算法 |

## 目录

- [1. 概述与设计目标](#1-概述与设计目标)
  - [1.1 为什么需要事务缓冲](#11-为什么需要事务缓冲)
  - [1.2 缓存要解决的问题与对应机制](#12-缓存要解决的问题与对应机制)
  - [1.3 核心类总览](#13-核心类总览)
- [2. 缓存接口与整体结构](#2-缓存接口与整体结构)
  - [2.1 LogMinerTransactionCache 接口](#21-logminertransactioncache-接口)
  - [2.2 AbstractLogMinerTransactionCache 共享簿记](#22-abstractlogminertransactioncache-共享簿记)
  - [2.3 PackedLogMinerTransactionCache 与后端装配](#23-packedlogminertransactioncache-与后端装配)
- [3. 事务元数据 Transaction 与事件位置](#3-事务元数据-transaction-与事件位置)
  - [3.1 事务对象字段](#31-事务对象字段)
  - [3.2 事件位置 event key](#32-事件位置-event-key)
  - [3.3 批次快照字段](#33-批次快照字段)
- [4. 事件列存 OracleEventFormat](#4-事件列存-oracleeventformat)
  - [4.1 列定义与内存占用](#41-列定义与内存占用)
  - [4.2 SCN 差值编码](#42-scn-差值编码)
  - [4.3 ROW_ID 与 RS_ID 打包](#43-row_id-与-rs_id-打包)
  - [4.4 扩容与截断](#44-扩容与截断)
  - [4.5 为 PartialRollbackFilter 提供的访问器](#45-为-partialrollbackfilter-提供的访问器)
- [5. 负载编码与 Chunk 存储](#5-负载编码与-chunk-存储)
  - [5.1 OraclePayloadCodec](#51-oraclepayloadcodec)
  - [5.2 PayloadChunk 状态机](#52-payloadchunk-状态机)
  - [5.3 PackedTransaction 事件定位与遍历](#53-packedtransaction-事件定位与遍历)
  - [5.4 直观示例](#54-直观示例)
- [6. ChunkStore 与缓冲后端](#6-chunkstore-与缓冲后端)
  - [6.1 三种存储实现](#61-三种存储实现)
  - [6.2 内存模型与容量估算](#62-内存模型与容量估算)
- [7. 事件写入与事务生命周期](#7-事件写入与事务生命周期)
  - [7.1 写入路径](#71-写入路径)
  - [7.2 提交路径](#72-提交路径)
  - [7.3 回滚路径](#73-回滚路径)
- [8. 重读、去重与 ProcessedTransactions](#8-重读去重与-processedtransactions)
  - [8.1 为什么需要重读](#81-为什么需要重读)
  - [8.2 位置匹配的幂等写入](#82-位置匹配的幂等写入)
  - [8.3 ProcessedTransactions](#83-processedtransactions)
- [9. Mining pass 与批次回滚](#9-mining-pass-与批次回滚)
  - [9.1 MiningPass 的三个动作](#91-miningpass-的三个动作)
  - [9.2 discardBatch 的精确回滚](#92-discardbatch-的精确回滚)
  - [9.3 示例](#93-示例)
- [10. 部分回滚 PartialRollbackFilter](#10-部分回滚-partialrollbackfilter)
  - [10.1 背景](#101-背景)
  - [10.2 构建与执行流程](#102-构建与执行流程)
  - [10.3 不读负载的依赖](#103-不读负载的依赖)
  - [10.4 语句布局与边界](#104-语句布局与边界)
- [11. 长事务、延迟事务与淘汰](#11-长事务延迟事务与淘汰)
  - [11.1 事务保留与 abandon](#111-事务保留与-abandon)
  - [11.2 事件数阈值与 drop-transaction](#112-事件数阈值与-drop-transaction)
  - [11.3 延迟事务开始](#113-延迟事务开始)
- [12. 配置项速查](#12-配置项速查)
- [13. 设计目的与权衡](#13-设计目的与权衡)
- [14. 源码索引](#14-源码索引)

---

## 1. 概述与设计目标

### 1.1 为什么需要事务缓冲

Oracle 把所有变更按发生顺序写进 redo 日志，包括之后被回滚的变更，并且并发事务的变更在 redo 里是交错写入的（见 [oracle.adoc:1362-1366](../documentation/modules/ROOT/pages/connectors/oracle.adoc#L1362-L1366)）。LogMiner 的查询结果同样是按时间交错的，连接器读到某一行时无法知道它所属的事务最终会提交还是回滚，因此必须先把未提交事务的事件按事务暂存，看到 `COMMIT` 才下发，看到 `ROLLBACK` 就整体丢弃。

除了这个基本前提，事务缓存还要应对三个额外麻烦：

1. **重读与乱序**：每个 mining pass 默认会从最老在途事务的起点重读（`log.mining.buffer.reread.transactions` 默认 `true`），同一行可能被读很多次；out-of-line LOB/XML 行甚至可能以比已读行更低的 SCN 后到（见 [OracleConnectorConfig.java:850-862](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L850-L862) 的字段说明）。
2. **部分回滚**：`ROLLBACK TO SAVEPOINT` 会在 redo 里留下 undo 行，被撤销的变更在事务提交时不应下发；Oracle 有时还会把一条 LOB/XML 语句回滚掉半截后重跑，redo 里两次尝试都在。
3. **Mining pass 失败**：redo 日志在收集后被切换或变化时，LogMiner 查询可能中途失败（`ORA-00308`、`ORA-00310`、`ORA-01368` 等），缓存必须能精确回到失败 pass 开始前的状态，让同一范围重读时不产生重复事件。

因此事务缓存不是 `Map<String, List<Event>>` 的简单包装，而是一套围绕“按事务缓冲、按位置回滚、可重读、可精确恢复、低内存”设计的紧凑结构。官方文档对缓冲行为的概括见 [oracle.adoc:1359-1396](../documentation/modules/ROOT/pages/connectors/oracle.adoc#L1359-L1396)。

### 1.2 缓存要解决的问题与对应机制

| 问题 | 对应机制 | 章节 |
| --- | --- | --- |
| 每个事件存什么、占多少内存 | 列存数组 + 变长编码负载 + 共享 chunk | 4、5 |
| 如何避免每个事件一个 Java 对象 | `PackedTransaction` 原始类型数组 + 列存格式 | 4、5.3 |
| 重读时如何幂等 | event key 即插入位置，已存在的位置直接忽略 | 8.2 |
| 如何识别已经提交/回滚的事务 | `ProcessedTransactions` 打包集合 | 8.3 |
| mining pass 失败后如何恢复 | `beginBatch` / `completeBatch` / `discardBatch` | 9 |
| 部分回滚的事件如何过滤 | `PartialRollbackFilter` 在提交时按列存回溯 | 10 |
| 长事务、只开不写的事务怎么办 | abandon 淘汰与延迟事务开始 | 11 |

### 1.3 核心类总览

| 类 | 角色 |
| --- | --- |
| [`LogMinerTransactionCache`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/LogMinerTransactionCache.java#L28) | 缓存接口，定义事务、事件、processed、abandoned、batch 的全部操作 |
| [`AbstractLogMinerTransactionCache`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/AbstractLogMinerTransactionCache.java#L21) | 共享簿记：回滚标志集合、processed 集合、abandoned 集合、batch 状态 |
| [`PackedLogMinerTransactionCache`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PackedLogMinerTransactionCache.java#L33) | 唯一实现：事务表 + 打包事件存储 |
| [`Transaction`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/Transaction.java#L20) | 事务元数据与事件位置计数器、批次快照 |
| [`PackedTransaction`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PackedTransaction.java#L30) / [`OracleEventFormat`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L39) | 一个事务的事件列存 + 负载 chunk 定位 |
| [`OraclePayloadCodec`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OraclePayloadCodec.java#L28) | 事件剩余字段的变长编码/解码 |
| [`PayloadChunk`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PayloadChunk.java#L26) / [`ChunkStore`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/ChunkStore.java#L17) | 负载 chunk 的封存、压缩与存储后端 |
| [`ProcessedTransactions`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java#L30) | 已结束事务的紧凑去重集合 |
| [`PartialRollbackFilter`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L59) | 提交时解析部分回滚的位置过滤 |
| [`BufferedLogMinerStreamingChangeEventSource`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java) | 驱动方：写入、提交、回滚、重读、批次回滚 |

完整源码索引见[第 14 章](#14-源码索引)。

---

## 2. 缓存接口与整体结构

### 2.1 LogMinerTransactionCache 接口

接口 [LogMinerTransactionCache.java:28](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/LogMinerTransactionCache.java#L28) 把操作分成几组：

| 分组 | 方法 | 说明 |
| --- | --- | --- |
| 事务读写 | `getTransaction`、`getAndRemoveTransaction`、`addTransaction`、`removeTransaction`、`containsTransaction`、`isEmpty`、`getTransactionCount`、`transactions`、`streamTransactionsAndReturn`、`getEldestTransactionScnDetailsInCache` | `getAndRemoveTransaction` 只把事务从“事务表”移除，不删除它的事件（[接口注释:40-46](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/LogMinerTransactionCache.java#L40-L46)），提交路径正是先取走事务、再用 `forEachEventFiltered` 按事务 ID 读事件 |
| 事件读写 | `addTransactionEvent`、`getTransactionEvent`、`forEachEvent`、`forEachEventFiltered`、`containsTransactionEvent`、`getTransactionEventCount`、`getTransactionEvents`、`removeTransactionEvents` | `forEachEventFiltered` 的注释明确：被位置过滤拒绝的事件不会从缓存读取（[接口注释:117-127](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/LogMinerTransactionCache.java#L117-L127)） |
| 回滚支持 | `hasRollbackEvents`、`getEventFormat` | 只有存在回滚行的事务才需要 `PartialRollbackFilter` 的撤销遍历 |
| 已结束事务 | `markTransactionProcessed`、`isTransactionProcessed`、`removeProcessedTransactionsBefore`、`getProcessedTransactionCount` | 重读去重 |
| 放弃事务 | `abandon`、`removeAbandonedTransaction`、`isAbandoned` | 长事务/超大事务淘汰 |
| 批次 | `beginBatch`、`completeBatch`、`discardBatch` | mining pass 级回滚，语义见[接口注释:250-278](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/LogMinerTransactionCache.java#L250-L278) |
| 其它 | `clear`、`resetTransactionToStart`、`syncTransaction` | `resetTransactionToStart` 用于重读；`syncTransaction` 为磁盘缓存的旧实现保留，当前打包缓存是空操作（[PackedLogMinerTransactionCache.java:183-185](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PackedLogMinerTransactionCache.java#L183-L185)） |

### 2.2 AbstractLogMinerTransactionCache 共享簿记

抽象基类 [AbstractLogMinerTransactionCache.java:21](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/AbstractLogMinerTransactionCache.java#L21) 不存事件，只保存与存储实现无关的簿记状态：

```java
// AbstractLogMinerTransactionCache.java:23-35
private final Set<String> abandonedTransactions = new HashSet<>();
// Transactions with a rollback row, the only ones whose events need the undo pass at commit time
private final Set<String> transactionsWithRollbacks = new HashSet<>();
private final ProcessedTransactions processedTransactions;

// The number of the mining pass in progress, 0 when there is none; each transaction keeps its own state at the
// start of the pass, see discardBatch
private int activeBatch;
private int lastBatch;

// Running total of the events cached across all transactions, maintained by the implementations
// so that it does not have to be computed by iterating all transactions on every enqueued event
protected int transactionEvents;
```

几个要点：

- `transactionsWithRollbacks`：事件写入时若带 `rollback` 标志就把事务 ID 记进来（[50-54](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/AbstractLogMinerTransactionCache.java#L50-L54)）。没有回滚行的事务在提交时直接接受全部位置，不做任何回溯，这是部分回滚的快速路径。
- `transactionEvents`：所有事务事件数的运行总和，由子类增量维护（[PackedLogMinerTransactionCache.java:136](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PackedLogMinerTransactionCache.java#L136)），供指标与阈值判断使用，避免每次入队都遍历全部事务重算。
- `processedTransactions`：构造函数注入上限 `processedTransactionsMax`（[38-42](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/AbstractLogMinerTransactionCache.java#L38-L42)）。
- `getEldestTransactionScnDetailsInCache` 只返回最老事务的 SCN 与 changeTime（按 startScn、再按 changeTime 比较，[164-178](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/AbstractLogMinerTransactionCache.java#L164-L178)），用于计算 mining 窗口起点。

### 2.3 PackedLogMinerTransactionCache 与后端装配

唯一的事件缓存实现 [PackedLogMinerTransactionCache.java:33](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PackedLogMinerTransactionCache.java#L33) 内部只有两个核心容器加两个共享对象（[35-40](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PackedLogMinerTransactionCache.java#L35-L40)）：

```java
private final Map<String, Transaction> transactionsByTransactionId = new HashMap<>();
private final PackedTransactionCache<LogMinerRedoEvent, OracleEventFormat> events;

// Shared by the event formats of the cache's transactions
private final TableDictionary tables = new TableDictionary();
private final OraclePayloadCodec codec = new OraclePayloadCodec();
```

事件写入入口的完整逻辑（[123-137](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PackedLogMinerTransactionCache.java#L123-L137)）：

```java
@Override
public void addTransactionEvent(Transaction transaction, int eventKey, LogMinerEvent event) {
    final int count = events.count(transaction.getTransactionId());
    if (eventKey < count) {
        // Already stored, as containsTransactionEvent reports by position
        return;
    }
    if (eventKey > count) {
        throw new IllegalArgumentException("Event key " + eventKey + " is not the next position of transaction " + transaction.getTransactionId());
    }
    super.addTransactionEvent(transaction, eventKey, event);
    events.append(transaction.getTransactionId(),
            () -> new OracleEventFormat(transaction.getStartScn(), tables, codec, events.getGrowthMax()),
            (LogMinerRedoEvent) event);
    transactionEvents++;
}
```

可以看到位置约束是严格的：`eventKey` 小于已存数量视为重读重复而静默忽略，大于已存数量则属于非法跳跃直接抛异常，只有恰好等于下一个位置才追加。`OracleEventFormat` 在事务第一条事件时懒创建，anchor 取事务的 `startScn`。

`getEldestTransactionScnDetailsInCache` 在这里被重写为普通循环而不是 stream，注释写明原因是每个提交都会调用（[171-180](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PackedLogMinerTransactionCache.java#L171-L180)）。

后端由 `CacheProvider` 按 `log.mining.buffer.type` 装配（枚举值见 [OracleConnectorConfig.java:1713-1717](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L1713-L1717)）：

```java
// MemoryCacheProvider.java:35-40
this.transactionCache = new PackedLogMinerTransactionCache(
        new HeapChunkStore(),
        connectorConfig.getLogMiningBufferChunkSize(),
        connectorConfig.getLogMiningBufferGrowthMax(),
        connectorConfig.getLogMiningBufferCompression(),
        connectorConfig.getLogMiningBufferProcessedTransactionsMax());
```

`EhcacheCacheProvider`（[194](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ehcache/EhcacheCacheProvider.java#L194)）、`EmbeddedInfinispanCacheProvider`（[88](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/infinispan/EmbeddedInfinispanCacheProvider.java#L88)）、`RemoteInfinispanCacheProvider`（[113](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/infinispan/RemoteInfinispanCacheProvider.java#L113)）做同样的构造，只是换成对应的 `ChunkStore`。

```mermaid
flowchart TD
    SRC["BufferedLogMinerStreamingChangeEventSource"] -->|"addTransactionEvent / forEachEventFiltered"| API["LogMinerTransactionCache 接口"]
    API --> ABS["AbstractLogMinerTransactionCache<br/>abandoned / rollback 标志 / processed / batch"]
    ABS --> PACKED["PackedLogMinerTransactionCache"]
    PACKED --> TXS["HashMap 事务ID 到 Transaction<br/>事务元数据"]
    PACKED --> EV["PackedTransactionCache<br/>事件容器"]
    PACKED --> SHARED["TableDictionary + OraclePayloadCodec<br/>缓存级共享"]
    EV --> PT["PackedTransaction<br/>3 个 int 数组定位负载 + chunk 列表"]
    EV --> FMT["OracleEventFormat<br/>按事件位置索引的列存数组"]
    PT --> CHUNKSTORE["ChunkStore<br/>已封存的负载 chunk"]
    CHUNKSTORE --> H["HeapChunkStore"]
    CHUNKSTORE --> E["EhcacheChunkStore"]
    CHUNKSTORE --> I["InfinispanChunkStore"]
    PROV["MemoryCacheProvider / EhcacheCacheProvider /<br/>EmbeddedInfinispanCacheProvider / RemoteInfinispanCacheProvider"] --> PACKED
```

---

## 3. 事务元数据 Transaction 与事件位置

### 3.1 事务对象字段

[Transaction.java:20-36](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/Transaction.java#L20-L36)：

```java
public class Transaction {

    private static final String UNKNOWN = "UNKNOWN";

    private final String transactionId;
    private final Scn startScn;
    private final Instant changeTime;
    private final String userName;
    private final Integer redoThreadId;
    private final String clientId;

    private int numberOfEvents;

    // The state at the start of the mining pass that last marked the transaction, which a discarded pass restores
    private int batch;
    private int numberOfEventsAtBatchStart;
    private int eventCountAtBatchStart;
```

| 字段 | 说明 |
| --- | --- |
| `transactionId` | 事务 ID，Oracle 通常是 undo 段号 + 槽号 + 序列号组成的十六进制字符串 |
| `startScn` / `changeTime` | 事务起始 SCN 与时间；`OracleEventFormat` 的 SCN 差值和 `ProcessedTransactions` 的排序都依赖它 |
| `userName` / `redoThreadId` / `clientId` | 事务属性，`userName` 为 `UNKNOWN` 时归一化为 `null`（[42](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/Transaction.java#L42)） |
| `numberOfEvents` | 下一个事件的插入位置计数器（不是缓存里实际事件数，见 3.2） |
| `batch` / `numberOfEventsAtBatchStart` / `eventCountAtBatchStart` | 批次回滚用的快照字段，见 3.3 |

`equals` / `hashCode` 只基于 `transactionId`（[187-202](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/Transaction.java#L187-L202)）。

### 3.2 事件位置 event key

事件的唯一标识不是独立 ID，而是它在事务内的**插入位置**：

```java
// Transaction.java:116-130
public String getEventId(int index) {
    if (index < 0 || index >= numberOfEvents) {
        throw new IndexOutOfBoundsException("Index " + index + "outside the transaction " + transactionId + " event list bounds");
    }
    return transactionId + "-" + index;
}

/**
 * Helper method to get the next event identifier for the transaction.
 *
 * @return the next event identifier
 */
public int getNextEventId() {
    return numberOfEvents++;
}
```

位置只追加、只在尾部截断，因此已分配的位置永远不变。这一点是重读幂等和 chunk 截断的基础。

`start()` 把计数器归零（[147-149](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/Transaction.java#L147-L149)），注释说明了它什么时候被调用：检测到事务的 `START` 事件时，LOB 支持开启的情况下需要重读已有事件（[142-146](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/Transaction.java#L142-L146)）。重读时 `numberOfEvents` 从 0 重新走一遍，缓存里已有的位置由 `containsTransactionEvent` 命中并跳过。

注意 `numberOfEvents` 不一定等于缓存中的事件数：一个被重读的事务会把计数器归零，再按位置匹配已经存在的事件（[179-182](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/Transaction.java#L179-L182)）。真正的事件数由 `PackedTransaction.count` 维护。

### 3.3 批次快照字段

```java
// Transaction.java:157-185（节选）
void markBatchStart(int batch, int eventCount) {
    this.batch = batch;
    this.numberOfEventsAtBatchStart = numberOfEvents;
    this.eventCountAtBatchStart = eventCount;
}

boolean isMarkedByBatch(int batch) {
    return this.batch == batch;
}

int getEventCountAtBatchStart() {
    return eventCountAtBatchStart;
}

void rewindToBatchStart() {
    numberOfEvents = numberOfEventsAtBatchStart;
}
```

每个 pass 开始时，`beginBatch` 会给当时缓存里所有事务打上本 pass 的编号，并记下它们的事件计数和位置计数器。若这个 pass 失败，`discardBatch` 用这些值把事务恢复到 pass 开始时的状态；没有被本 pass 标记过的事务就是本 pass 新建的，直接删除。详见[第 9 章](#9-mining-pass-与批次回滚)。

---

## 4. 事件列存 OracleEventFormat

### 4.1 列定义与内存占用

[OracleEventFormat.java:39](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L39) 是每个事务一份的列存格式，每个字段一个原始类型数组，下标就是事件位置：

```java
// OracleEventFormat.java:55-64
private int count;
private byte[] type = new byte[INITIAL_CAPACITY];
private long[] rowIdHigh = new long[INITIAL_CAPACITY];
private long[] rowIdLow = new long[INITIAL_CAPACITY];
private long[] rsIdBlockSequence = new long[INITIAL_CAPACITY];
private short[] rsIdOffset = new short[INITIAL_CAPACITY];
private int[] table = new int[INITIAL_CAPACITY];
private long[] sequence = new long[INITIAL_CAPACITY];
private long[] scnDelta = new long[INITIAL_CAPACITY];
private long[] changeTime = new long[INITIAL_CAPACITY];
```

| 数组 | 类型 | 每事件字节 | 编码方式 | 用途 |
| --- | --- | --- | --- | --- |
| `type` | `byte[]` | 1 | `EventType.ordinal() \| 0x80`（回滚标志在最高位） | 事件类型、回滚判断（[97](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L97)、[147-153](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L147-L153)） |
| `rowIdHigh` + `rowIdLow` | `long[]` × 2 | 16 | `RowIdCodec.Packed` 的 high/low | 同一行判定、ROW_ID 解码 |
| `rsIdBlockSequence` + `rsIdOffset` | `long[]` + `short[]` | 10 | `RsIdCodec.Packed`；`-1` 表示 NULL，`-2` 表示未打包（回退到 `unpackedRsIds` map） | 语句分组、回溯 |
| `table` | `int[]` | 4 | `TableDictionary.intern(TableId)` 返回的编号 | 同一表判定，避免每事件持有 `TableId` 引用 |
| `sequence` | `long[]` | 8 | 事务内序号 | 语句结束判定、告警 |
| `scnDelta` | `long[]` | 8 | 相对事务起始 SCN 的差值 | 排序、时间线与指标 |
| `changeTime` | `long[]` | 8 | `Instant.toEpochMilli()` | 告警、指标 |
| **合计** | | **55** | | javadoc 写明约 55 字节/事件（[29-31](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L29-L31)） |

再叠加 `PackedTransaction` 里定位负载的三个 `int` 数组（`payloadChunk`、`payloadOffset`、`payloadLength`，每事件 12 字节），一个已缓冲事件在堆上的固定部分是约 **67 字节**，没有每事件对象。官方文档给出的数字同样是约 67 字节/事件（[oracle.adoc:1406](../documentation/modules/ROOT/pages/connectors/oracle.adoc#L1406)）。

写入逻辑（[91-107](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L91-L107)）：

```java
@Override
public int append(LogMinerRedoEvent event) {
    if (count == type.length) {
        grow();
    }

    final int id = count++;
    type[id] = (byte) (event.getEventType().ordinal() | (event.isRollbackFlag() ? ROLLBACK_FLAG : 0));
    rowIdHigh[id] = event.getRowId().high();
    rowIdLow[id] = event.getRowId().low();
    storeRsId(id, event.getRsId());
    table[id] = tables.intern(event.getTableId());
    sequence[id] = event.getTransactionSequence();
    scnDelta[id] = packScn(event.getScn());
    changeTime[id] = event.getChangeTime().toEpochMilli();

    return codec.encode(event);
}
```

`append` 返回 `codec.encode(event)` 的结果，也就是负载字节数，由 `PackedTransaction` 接着写进 chunk。列存只保存“事务未提交期间要读的字段”，其余全部进负载，这是整块设计的核心划分。

### 4.2 SCN 差值编码

Oracle 的 SCN 是不断增长的大整数，但同一个事务内各事件的 SCN 只比起始 SCN 大一点点，所以 `OracleEventFormat` 以事务 `startScn` 为锚点只存 `long` 差值。构造时根据锚点位数决定走 `long` 还是 `BigInteger` 路径（[75-88](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L75-L88)）：

```java
// OracleEventFormat.java:269-279
private long packScn(Scn scn) {
    final BigInteger value = scn.asBigInteger();
    if (value == null) {
        throw new IllegalArgumentException("A stored event must have an SCN");
    }
    if (anchorBig == null && value.bitLength() < 64) {
        return Math.subtractExact(value.longValue(), anchor);
    }
    // Only reached for SCNs beyond 63 bits; longValueExact fails only when the span itself exceeds 63 bits
    return value.subtract(anchorBig == null ? BigInteger.valueOf(anchor) : anchorBig).longValueExact();
}
```

还原时 `scn(int id)` 先做 `anchor + delta`，用 `((anchor ^ value) & (delta ^ value)) >= 0` 判断加法是否溢出，溢出才回退到 `BigInteger`（[257-267](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L257-L267)）。绝大多数情况下读 SCN 就是一次 `long` 加法。

### 4.3 ROW_ID 与 RS_ID 打包

Oracle 的 ROW_ID 和 RS_ID 原本是形如 `AAAR3sAAUAAAVEMAAA` 的 Base64 字符串。`RowIdCodec` 和 `RsIdCodec` 把它们打包成原始类型：常见的 ROW_ID 可以拆成两个 `long`；RS_ID 打包成 `blockSequence` 加 `offset`。无法打包的 RS_ID 才放进旁路的 `unpackedRsIds`（`HashMap<Integer, String>`，按事件位置索引，[66-67](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L66-L67)、[236-255](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L236-L255)）。`NULL_RS_ID = -1`、`UNPACKED_RS_ID = -2` 两个哨兵值（[43-44](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L43-L44)）让 `hasRsId(id)` 无需解码字符串即可回答。

### 4.4 扩容与截断

所有列存数组初始容量 8，扩容时一起复制到新容量（[223-234](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L223-L234)），新容量由 `PackedTransaction.grownCapacity` 统一计算：

```java
// PackedTransaction.java:69-71
public static int grownCapacity(int capacity, int needed, int growthMax) {
    return Math.max(needed, capacity + Math.min(capacity, growthMax));
}
```

也就是先倍增，倍增的步长一旦达到 `growthMax` 就改为每步固定增加 `growthMax`。以 `growthMax = 1024` 为例：

| 当前容量 | 单步增量 | 新容量 |
| --- | --- | --- |
| 8 | 8 | 16 |
| 16 | 16 | 32 |
| 256 | 256 | 512 |
| 512 | 512 | 1024 |
| 1024 | 1024（封顶） | 2048 |
| 2048 | 1024（封顶） | 3072 |

这样小事务继续享受倍增的低拷贝次数，大事务的未使用槽位被限制在 `growthMax` 以内。默认 `growthMax` 为 64K 个槽（[OracleConnectorConfig.java:75-77](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L75-L77)），意味着一个几十万事件的大事务在扩容时最多浪费 64K 个槽的数组空间，而不会翻倍到 32 万、64 万。

截断 `truncateTo` 只降低 `count` 并把 `unpackedRsIds` 里 `>= newCount` 的条目删掉（[121-131](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L121-L131)），数组尾部的槽位留给下一次追加直接覆盖。

### 4.5 为 PartialRollbackFilter 提供的访问器

`OracleEventFormat` 对外暴露了一批不解码负载的判定方法，正是 `PartialRollbackFilter` 回溯时要用的：

| 方法 | 作用 |
| --- | --- |
| `eventType(id)` / `isRollback(id)` | 事件类型与回滚标志（[147-153](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L147-L153)） |
| `tableId(id)` / `sameTable(a, b)` | 表编号比较，不解码表名（[155-161](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L155-L161)） |
| `sameRowId(a, b)` / `rowIdHash(id)` | 比较两个事件是否同一行；哈希由两个 `long` 混合得到（[167-177](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L167-L177)） |
| `hasEmptyRowId(id)` / `hasEmptyRowLocation(id)` | 判断 ROW_ID 是否为空或没有行位置，用于 LOB/XML 语句的分组判定（[179-188](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L179-L188)） |
| `sameRsId(a, b)` / `hasRsId(id)` / `rsId(id)` | RS_ID 比较与按需解码（[194-217](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java#L194-L217)） |
| `sequence(id)` / `scn(id)` | 序号与 SCN 还原 |

这就是列存字段选择的原因：部分回滚解析完全依赖这些列，不读 redo SQL。

---

## 5. 负载编码与 Chunk 存储

### 5.1 OraclePayloadCodec

`OracleEventFormat` 没放进列存的字段全部由 [OraclePayloadCodec.java:28](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OraclePayloadCodec.java#L28) 编码：

```java
// OraclePayloadCodec.java:38-49
int encode(LogMinerRedoEvent event) {
    position = 0;
    writeVarLong(event.getStatus());
    writeVarLong(event.getObjectId());
    writeVarLong(event.getDataObjectId());
    writeVarLong(event.getThread());
    writeString(event.getTableName());
    writeString(event.getTablespaceName());
    writeString(event.getInfo());
    writeString(event.getRedoSql());
    return position;
}
```

编码规则：

- 整数：zigzag + 7 位变长（[88-96](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OraclePayloadCodec.java#L88-L96)），`(value << 1) ^ (value >> 63)` 把小负数映射成小正数，再每字节 7 位、最高位续位。
- 字符串：前缀写 `字节长度 + 1`，随后 UTF-8 字节；`null` 写前缀 0（[76-86](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OraclePayloadCodec.java#L76-L86)、[130-142](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OraclePayloadCodec.java#L130-L142)）。前缀本身也是 `writeVarLong`，所以也被 zigzag。
- 编码器只用一个复用缓冲区，调用方要在下一次 `encode` 之前把字节拷进 chunk（类注释 [22-24](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OraclePayloadCodec.java#L22-L24)）；解码时再把列存里的 `EventType`、`Scn`、`TableId`、`RowIdCodec.Packed`、`rsId`、`changeTime`、`sequence` 与负载合起来重建 `LogMinerRedoEvent`（[61-74](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OraclePayloadCodec.java#L61-L74)）。

一个字节级的小例子（`status=0`、`dataObjectId=-1`、`tableName="HR"`、`info=null`）：

| 值 | 编码 | 字节 |
| --- | --- | --- |
| `status = 0` | zigzag 0 | `0x00` |
| `dataObjectId = -1` | zigzag 1 | `0x01` |
| `tableName = "HR"` | 前缀 `2 + 1 = 3`，zigzag 3 = 6，再接 `H` `R` | `0x06 0x48 0x52` |
| `info = null` | 前缀 0 | `0x00` |

### 5.2 PayloadChunk 状态机

[PayloadChunk.java:26](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PayloadChunk.java#L26) 是一个只追加的字节缓冲区，同一事务的连续事件负载依次写入同一个 chunk。它有两种状态：

```java
// PayloadChunk.java:79-102（节选）
void seal() {
    if (!sealed) {
        final ByteBuffer bytes = compressor.compress(data, length);
        store.put(key, bytes.array(), bytes.remaining());
        data = null;
        sealed = true;
    }
}

byte[] open() {
    if (!sealed) {
        return data;
    }
    final byte[] stored = store.get(key);
    if (stored == null) {
        throw new DebeziumException("The transaction buffer no longer has the payload chunk '" + key + "'. " +
                "Its events cannot be read, so make sure that the cache that stores the buffer does not evict or expire entries.");
    }
    return compressor.decompress(stored, length);
}
```

```mermaid
stateDiagram-v2
    [*] --> Open: 新建 chunk，初始数组 1KB 或按事件大小分配
    Open --> Open: append 写入，数组倍增至容量上限
    Open --> Sealed: 下一个事件放不下，seal 压缩后写入 ChunkStore，堆上数组置 null
    Sealed --> Sealed: open 从 ChunkStore 取回并解压，只读
    Sealed --> Open: truncateTo 切到本 chunk，resetTo 读回并移出 ChunkStore
    Open --> [*]: release 丢弃数组
    Sealed --> [*]: release 从 ChunkStore 删除
```

关键细节：

- 构造参数（[44-50](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PayloadChunk.java#L44-L50)）：`capacity` 是 `max(chunkSize, 单事件字节数)`，`initialSize` 是 `max(1024, 单事件字节数)`。所以普通 chunk 虽然上限 64KB，但初始只分配 1KB，随写入倍增；只有超过 chunk 上限的巨型事件才会一次性拿到足够大的专属 chunk。
- `seal()` 之后 `data = null`，chunk 自己不再持有堆数组，占用只剩 store 里的压缩字节（[79-86](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PayloadChunk.java#L79-L86)）。
- `open()` 对已封存 chunk 每次都会从 store 读回并解压；批量读时由 `PackedTransaction.forEach` 保证每个 chunk 只 `open()` 一次。
- `resetTo(newLength)`（[111-118](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PayloadChunk.java#L111-L118)）：截断需要把某个已封存的 chunk 重新打开时，先 `open()` 读回并解压，再 `store.remove(key)`，把状态改回 Open 并按 `newLength` 截断。它保留原 key，下次写满再封存会存回同一个 key。
- `release()` 只对已封存 chunk 调 `store.remove`（[123-127](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PayloadChunk.java#L123-L127)），未封存 chunk 直接丢引用即可。
- store key 是 `transactionId + "-" + chunkIndex`（[PackedTransaction.java:195](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PackedTransaction.java#L195)）。

### 5.3 PackedTransaction 事件定位与遍历

[PackedTransaction.java:30](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PackedTransaction.java#L30) 持有列存格式、chunk 列表和三个定位数组（[42-46](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PackedTransaction.java#L42-L46)）：

```java
private int count;
private int[] payloadChunk = new int[INITIAL_CAPACITY];
private int[] payloadOffset = new int[INITIAL_CAPACITY];
private int[] payloadLength = new int[INITIAL_CAPACITY];
private final List<PayloadChunk> chunks = new ArrayList<>();
```

追加事件（[78-95](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PackedTransaction.java#L78-L95)）：

```java
int append(E event) {
    final int id = count;
    if (id == payloadChunk.length) {
        final int capacity = grownCapacity(payloadChunk.length, id + 1, growthMax);
        payloadChunk = Arrays.copyOf(payloadChunk, capacity);
        payloadOffset = Arrays.copyOf(payloadOffset, capacity);
        payloadLength = Arrays.copyOf(payloadLength, capacity);
    }

    final int length = format.append(event);
    final PayloadChunk chunk = writableChunk(length);
    payloadChunk[id] = chunks.size() - 1;
    payloadOffset[id] = chunk.append(format.buffer(), 0, length);
    payloadLength[id] = length;

    count++;
    return id;
}
```

选择可写 chunk 的逻辑在 `writableChunk`（[189-199](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PackedTransaction.java#L189-L199)）：当前 chunk 放不下时先 `seal()` 它，再新建一个；`Math.max(chunkSize, bytes)` 保证单个超大事件拥有能容纳它的专属 chunk，一个事件的负载永远不跨 chunk。

遍历（[130-147](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PackedTransaction.java#L130-L147)）：

```java
void forEach(IntPredicate positionFilter, InterruptiblePredicate<? super E> predicate) throws InterruptedException {
    int openChunk = -1;
    byte[] bytes = null;
    for (int id = 0; id < count; id++) {
        if (!positionFilter.test(id)) {
            continue;
        }

        if (payloadChunk[id] != openChunk) {
            openChunk = payloadChunk[id];
            bytes = chunks.get(openChunk).open();
        }

        if (!predicate.test(format.read(id, bytes, payloadOffset[id], payloadLength[id]))) {
            return;
        }
    }
}
```

过滤发生在 `format.read` 之前：被 `PartialRollbackFilter` 标记的位置直接 `continue`，既不解压也不解码。`open()` 只在进入新 chunk 的第一个被接受事件时调用一次，所以一个 chunk 最多解压一次。

截断（[160-179](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PackedTransaction.java#L160-L179)）：

```java
void truncateTo(int newCount) {
    if (newCount >= count) {
        return;
    }

    if (newCount == 0) {
        release();
    }
    else {
        final int lastKept = newCount - 1;
        final int keptChunk = payloadChunk[lastKept];
        final List<PayloadChunk> dropped = chunks.subList(keptChunk + 1, chunks.size());
        dropped.forEach(PayloadChunk::release);
        dropped.clear();
        chunks.get(keptChunk).resetTo(payloadOffset[lastKept] + payloadLength[lastKept]);
    }

    format.truncateTo(newCount);
    count = newCount;
}
```

截断只从尾部丢事件：保留事件之后的所有 chunk 直接释放，最后一个保留事件所在的 chunk 用 `resetTo(offset + length)` 重新打开，切点正好落在两个负载之间。

### 5.4 直观示例

设 `chunkSize = 1024`，一个事务依次收到 4 个事件，负载长度分别为 300、600、200、900 字节：

| 事件 | 位置 | 判断 | payloadChunk | payloadOffset | payloadLength | 结果 |
| --- | --- | --- | --- | --- | --- | --- |
| e1 | 0 | chunk0 不存在，新建 | 0 | 0 | 300 | chunk0 长度 300，保持 Open |
| e2 | 1 | 300 + 600 = 900 ≤ 1024，放得下 | 0 | 300 | 600 | chunk0 长度 900，保持 Open |
| e3 | 2 | 900 + 200 = 1100 > 1024，放不下 | 1 | 0 | 200 | 先 seal chunk0（压缩后存入 `tx-0`），新建 chunk1 |
| e4 | 3 | 200 + 900 = 1100 > 1024，放不下 | 2 | 0 | 900 | 先 seal chunk1（存入 `tx-1`），新建 chunk2 |

此时堆上是：chunk0、chunk1 已封存（数组已释放，占用在 store），chunk2 是 Open 状态留在堆上。

接着 `truncateTo(2)` 保留 e1、e2：

1. `lastKept = 1`，`keptChunk = payloadChunk[1] = 0`。
2. chunk1、chunk2 在 `dropped` 里被 `release()`：chunk1 已封存，从 store 删除 `tx-1`；chunk2 未封存，只丢引用。
3. chunk0 调用 `resetTo(300 + 600 = 900)`：因为它是封存状态，先 `open()` 从 store 取回 `tx-0` 并解压，再 `store.remove("tx-0")`，`sealed = false`，`length = 900`。
4. `format.truncateTo(2)` 把列存 `count` 降回 2。

之后若下一个事件负载 100 字节，因为 900 + 100 ≤ 1024，会直接追加在 chunk0 的偏移 900 处；若负载 200 字节，则 chunk0 再次被 seal 并以同一个 key `tx-0` 存回 store，再新建 chunk1。

---

## 6. ChunkStore 与缓冲后端

### 6.1 三种存储实现

`ChunkStore` 接口只负责已封存 chunk 的 `put / get / remove / clear`（[ChunkStore.java:17](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/ChunkStore.java#L17)），并声明自己是瞬态的：连接器启动时清空，从不读取上次运行写入的 chunk（[8-15](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/ChunkStore.java#L8-L15)）。

| `log.mining.buffer.type` | Provider | ChunkStore | 已封存 chunk 存放位置 | 特点 |
| --- | --- | --- | --- | --- |
| `memory`（默认） | `MemoryCacheProvider` | `HeapChunkStore` | JVM 堆上的 HashMap | seal 时直接把数组放进 map，零拷贝（[HeapChunkStore.java:22-25](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/HeapChunkStore.java#L22-L25)） |
| `ehcache` | `EhcacheCacheProvider` | `EhcacheChunkStore` | Ehcache 的 `events` 缓存 | 存入时只复制实际使用字节；一旦发生淘汰直接抛 `CacheCapacityExceededException`（[EhcacheChunkStore.java:32-40](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ehcache/EhcacheChunkStore.java#L32-L40)） |
| `infinispan_embedded` | `EmbeddedInfinispanCacheProvider` | `InfinispanChunkStore` | 内嵌 Infinispan 的 `events` 缓存 | 归档 chunk 可持久化到磁盘 |
| `infinispan_remote` | `RemoteInfinispanCacheProvider` | `InfinispanChunkStore` | 远程 Infinispan 集群 | Hot Rod 客户端通信 |

Ehcache 和 Infinispan 的 `put` 都只把前 `length` 个字节交给缓存（`length == bytes.length ? bytes : Arrays.copyOf(bytes, length)`，[EhcacheChunkStore.java:34](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ehcache/EhcacheChunkStore.java#L34)、[InfinispanChunkStore.java:30](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/infinispan/InfinispanChunkStore.java#L30)），因为缓存会把整个数组序列化。任意 chunk 丢失都会让所属事务无法重建，所以淘汰监听器发现淘汰后直接让连接器失败（类注释 [EhcacheChunkStore.java:18-19](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ehcache/EhcacheChunkStore.java#L18-L19)、`PayloadChunk.open` 的报错信息 [96-101](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PayloadChunk.java#L96-L101)）。

压缩由 `Lz4ChunkCompressor` 完成，使用 `LZ4Factory.fastestJavaInstance()` 的纯 Java 实现，避免加载本地库（[Lz4ChunkCompressor.java:20-35](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/Lz4ChunkCompressor.java#L20-L35)）。`log.mining.buffer.compression=none` 时使用恒等压缩器。

### 6.2 内存模型与容量估算

无论哪种后端，**堆上必有**的部分是：

1. `Transaction` 对象（每个事务约几十字节）；
2. 每事件的列存数组 + 定位数组，约 67 字节/事件；
3. 每个在途事务**最新的一个未封存 chunk**（初始 1KB，随写入倍增，上限通常为 `chunkSize`，超大事件除外）；
4. `PackedTransaction` 的 `chunks` 列表与 `PackedTransactionCache` 的 map。

**仅 `memory` 模式**还会把已封存的压缩 chunk 放在堆上；`ehcache` / `infinispan` 模式下它们在缓存里。

一个估算例子：50 万个已缓冲事件、2,000 个并发在途事务。

- 列存与定位数组：500,000 × 67 B ≈ 33.5 MB。
- 未封存 chunk：上限是 2,000 × 64 KB ≈ 128 MB，但 chunk 从 1KB 开始按实际写入量倍增，若平均每个在途事务写到 8 KB，实际约 16 MB。
- `memory` 模式下再加上已封存且 LZ4 压缩后的 chunk（取决于 redo SQL 大小与压缩率）。

官方文档对 Infinispan/Ehcache 模式的堆估算给出的口径相同：按缓存事件数 × 约 67 字节，加上每个在途事务最多一个 `chunkSize` 大小的未封存 chunk；并发大事务多时降低 `log.mining.buffer.chunk.size`（[oracle.adoc:1406-1408](../documentation/modules/ROOT/pages/connectors/oracle.adoc#L1406-L1408)）。

---

## 7. 事件写入与事务生命周期

### 7.1 写入路径

`BufferedLogMinerStreamingChangeEventSource` 处理事件的主入口是 `processEvent`（[485-488](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L485-L488)），它先解析事务 ID 再交给父类按事件类型分发。与缓存直接相关的分支：

- `START` → `handleStartEvent`（[491](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L491)）
- 行事件 → `handleRowEvent`（[417](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L417)）
- `COMMIT` → `handleCommitEvent`（[527](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L527)）
- `ROLLBACK` → `handleRollbackEvent`（[717](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L717)）

`handleRowEvent` 把普通 DML 交给 `storeForCommit`（[452-454](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L452-L454)），注释点出了另一个重要优化：

```java
// BufferedLogMinerStreamingChangeEventSource.java:445-454
/**
 * Stores the mined row with its transaction, unparsed. It is parsed when the transaction commits, so that a
 * transaction that rolls back, or that is discarded because it was already handled, is never parsed.
 *
 * @param event the mined row, should not be {@code null}
 * @throws InterruptedException if the thread is interrupted
 */
private void storeForCommit(LogMinerEventRow event) throws InterruptedException {
    enqueueEvent(event, new LogMinerRedoEvent(event));
}
```

也就是说，行在缓冲期只做存储，不做 DML 解析；只有提交时才在 `forEachEventFiltered` 的回调里通过 `resolveAtCommit` 解析（[474-482](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L474-L482)）。回滚的事务、被丢弃的事务、被部分回滚过滤掉的事件，解析开销都省掉了。

`enqueueEvent` 里与缓存交互的部分（[1274-1310](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1274-L1310)，节选）：

```java
Transaction transaction = getTransactionCache().getTransaction(transactionId);
if (transaction == null) {
    // Check if this transaction is in the deferred state and promote it
    if (!Strings.isNullOrEmpty(transactionId)) {
        final DeferredTransaction deferred = deferredTransactions.remove(transactionId);
        if (deferred != null) {
            LOGGER.trace("Promoting deferred transaction {} to the transaction cache.", transactionId);
            transaction = createTransaction(deferred);
            getTransactionCache().addTransaction(transaction);
            // ...
        }
        // ...
    }

    if (transaction == null) {
        LOGGER.trace("Transaction {} is not in cache, creating.", transactionId);
        transaction = new Transaction(event);
        getTransactionCache().addTransaction(transaction);
        // ...
    }
}

final int eventId = transaction.getNextEventId();
if (!getTransactionCache().containsTransactionEvent(transaction, eventId)) {
    // Add new event at eventId offset
    LOGGER.trace("Transaction {}, adding event reference at key {}", transactionId, transaction.getEventId(eventId));
    getTransactionCache().addTransactionEvent(transaction, eventId, dispatchedEvent);
    // ...
}
```

`containsTransactionEvent` 的实现是 `events.count(txid) > eventKey`（[PackedLogMinerTransactionCache.java:151-154](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PackedLogMinerTransactionCache.java#L151-L154)），即“位置已被分配就算存在”。位置从不复用，所以这一个比较就足以判断重读重复。

`handleStartEvent` 在延迟事务模式下的处理（[497-510](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L497-L510)）：如果事务已经提升过、重读又看到它的 START，就 `resetTransactionToStart` 把位置计数器归零重新匹配；否则把 START 记入 `deferredTransactions`，不创建 `Transaction`。

```mermaid
stateDiagram-v2
    [*] --> Deferred: 开启 deferred.transaction.start 时的 START
    [*] --> Active: START 或首个数据行
    Deferred --> Active: 首个 DML 事件，enqueueEvent 中提升
    Deferred --> [*]: COMMIT 或 ROLLBACK 且无 DML
    Active --> Active: 追加事件，位置递增
    Active --> Active: 重读时计数器归零，按位置匹配
    Active --> Committed: COMMIT，过滤部分回滚后下发
    Active --> RolledBack: ROLLBACK，删除全部事件
    Active --> Abandoned: 超过保留期或事件阈值，或 drop-transaction
    Abandoned --> [*]: 观察到该事务的 COMMIT 或 ROLLBACK
    Committed --> [*]
    RolledBack --> [*]
```

### 7.2 提交路径

`handleCommitEvent`（[527-714](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L527-L714)）的主干步骤：

1. `isRecentlyProcessed(transactionId)` 命中则直接跳过（[529-532](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L529-L532)），这是重读遇到已结束事务时的去重。
2. `getAndRemoveTransaction(transactionId)` 把事务从 map 中取出并移除（[534](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L534)）；事件暂时还在 `events` 里，供下面的遍历使用。
3. 事务为空时：若是延迟状态直接移除记录（[536-541](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L536-L541)）；同时清理 abandoned 标记（[550](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L550)），避免内存泄漏。
4. 如果该 redo 线程的提交 SCN 已经处理过，清理后返回（[555-568](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L555-L568)）。
5. 事件数大于 0 时，用 `forEachEventFiltered` 按位置顺序重建事件，配合 `PartialRollbackFilter` 与 `StatementGroupCommitConsumer` 解析并下发（[653-680](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L653-L680)）：

```java
try (StatementGroupCommitConsumer commitConsumer = new StatementGroupCommitConsumer(delegate,
        SequenceSource.DISPATCH_ORDER, getConfig(), getSchema(),
        (table, column, event) -> reselectLobValue(table, column, event, commitScn))) {
    getTransactionCache().forEachEventFiltered(transaction,
            PartialRollbackFilter.forTransaction(getTransactionCache(), transaction, getConfig().isLobEnabled()), event -> {
                if (!getContext().isRunning()) {
                    return false;
                }
                if (PartialRollbackFilter.isInternal(event.getEventType()) || event.isRollbackFlag()) {
                    // The filter only runs for a transaction with an undo, so these can reach here
                    return true;
                }
                if (isStoredSchemaChange(event)) {
                    // ...
                    commitConsumer.acceptBarrier(event, transactionId);
                }
                else {
                    resolveAtCommit((LogMinerRedoEvent) event, transactionId, resolved -> {
                        LOGGER.trace("Dispatching event {}", resolved.getEventType());
                        commitConsumer.accept(resolved, transactionId);
                    });
                }
                return true;
            });
}
```

6. 记录 commit 检查点、更新 offset 上下文并分发事务提交事件（[687-697](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L687-L697)）。
7. `finalizeTransaction(transactionId, commitScn, false)`，随后 `cleanupAfterTransactionRemovedFromCache(transaction, false)` 删除事件并更新指标（[701-707](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L701-L707)）。

`finalizeTransaction`（[1247-1263](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1247-L1263)）同时服务提交与回滚：

```java
private void finalizeTransaction(String transactionId, Scn eventScn, boolean rollbackEvent) {
    if (rollbackEvent) {
        final Transaction transaction = getTransactionCache().getTransaction(transactionId);
        if (transaction != null) {
            getTransactionCache().removeTransactionEvents(transaction);
            getTransactionCache().removeTransaction(transaction);
        }
    }

    getTransactionCache().removeAbandonedTransaction(transactionId);

    // An id without a sequence names only an undo segment and slot, which a later transaction reuses, so
    // remembering it would skip that transaction's rows; a re-read relies on the commit SCN instead
    if (!isWithoutSequence(transactionId)) {
        getTransactionCache().markTransactionProcessed(transactionId, eventScn);
    }
}
```

注意最后一段：没有序列号的 transaction ID 只代表 undo 段和槽位，会被后来的事务复用，所以不记入 processed，重读时的去重改由每个 redo 线程的 commit SCN 负责。

`cleanupAfterTransactionRemovedFromCache`（[1132-1140](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1132-L1140)）：

```java
private void cleanupAfterTransactionRemovedFromCache(Transaction transaction, boolean isAbandoned) {
    if (isAbandoned) {
        getTransactionCache().abandon(transaction);
    }
    else {
        getTransactionCache().removeAbandonedTransaction(transaction.getTransactionId());
    }
    getTransactionCache().removeTransactionEvents(transaction);
}
```

```mermaid
sequenceDiagram
    participant S as BufferedLogMinerStreamingChangeEventSource
    participant C as PackedLogMinerTransactionCache
    participant F as PartialRollbackFilter
    participant D as EventDispatcher
    S->>C: isTransactionProcessed(txid)
    alt 已处理，重读幂等
        S-->>S: 跳过本次提交
    else 未处理
        S->>C: getAndRemoveTransaction(txid)
        S->>F: forTransaction(cache, tx, lobEnabled)
        F->>C: hasRollbackEvents(tx) 与 getEventFormat(tx)
        S->>C: forEachEventFiltered(tx, filter, consumer)
        C-->>S: 按位置重建未被过滤的事件
        S->>S: resolveAtCommit 解析 DML
        S->>D: dispatchDataChangeEvent / dispatchSchemaChangeEvent
        S->>C: finalizeTransaction 标记 markTransactionProcessed(txid, commitScn)
        S->>C: cleanupAfterTransactionRemovedFromCache 删除事件
    end
```

### 7.3 回滚路径

`handleRollbackEvent`（[717-735](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L717-L735)）：事务在缓存里时调用 `finalizeTransaction(txid, scn, true)`，删除全部事件和事务对象，同时标记 abandoned 清除并记入 processed；若不在缓存但在延迟状态，直接删除延迟记录；都没有则忽略。记入 processed 的目的是重读时遇到该事务的旧行不再重新缓冲。

---

## 8. 重读、去重与 ProcessedTransactions

### 8.1 为什么需要重读

LogMiner 返回的行不保证严格按 SCN 有序：out-of-line LOB/XML 行可能比同一事务里更高 SCN 的行后到。为保证不漏掉这些迟到的低 SCN 行，连接器默认在执行 mining 窗口计算时，从最老在途事务的起点重新读（[BufferedLogMinerStreamingChangeEventSource.java:999-1006](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L999-L1006)）：

```java
// Out-of-line LOB/XML rows can arrive after rows with higher SCNs, so re-read buffered transactions.
// Only possible if the window still covers the eldest transaction's start.
final boolean rereadTransactions = getConfig().isLobEnabled()
        || (getConfig().isLogMiningBufferRereadTransactions() && miningSessionStartScn.compareTo(minCacheScn) < 0);
if (rereadTransactions) {
    resetTransactionsForReread(miningSessionStartScn);
}
return new ProcessResult(miningSessionStartScn, rereadTransactions ? miningSessionStartScn : endScn);
```

当缓存为空但延迟事务存在时，同样按最老延迟事务的起点重读（[974-980](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L974-L980)）。`log.mining.buffer.reread.transactions` 的字段说明还提示：关闭重读会减少重复读取，但在表含 out-of-line LOB 或 XML 列时可能静默丢变更（[OracleConnectorConfig.java:856-862](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L856-L862)）。

### 8.2 位置匹配的幂等写入

重读前，`resetTransactionsForReread` 把起始 SCN 晚于读起点的事务的位置计数器归零（[1027-1031](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1027-L1031)）：

```java
private void resetTransactionsForReread(Scn readStartScn) {
    final LogMinerTransactionCache cache = getTransactionCache();
    cache.streamTransactionsAndReturn(stream -> stream.filter(t -> t.getStartScn().compareTo(readStartScn) > 0).toList())
            .forEach(cache::resetTransactionToStart);
}
```

随后重读到的每一行重新从位置 0 开始编号：

- 位置小于已存数量：`containsTransactionEvent` 返回 `true`，`enqueueEvent` 不再写入；即使绕过这一层，`PackedLogMinerTransactionCache.addTransactionEvent` 里 `eventKey < count` 也直接 `return`。已存事件原样保留。
- 位置等于已存数量：新读到的事件（例如上次读漏的迟到行）追加到尾部。
- 位置大于已存数量：说明流出现缺口，直接抛 `IllegalArgumentException`，属于不变量破坏。

由于位置从不复用、只追加尾部，重读整个过程的写入是幂等的。

### 8.3 ProcessedTransactions

[ProcessedTransactions.java:30](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java#L30) 记住最近提交或回滚的事务，让重读再次遇到的旧行不再被缓冲。它的实现细节：

| 结构 | 说明 |
| --- | --- |
| `long[] keys` + `boolean[] occupied` | 开放寻址集合（线性探测），存放打包后的 16 位十六进制事务 ID（[247-253](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java#L247-L253)） |
| `Set<String> unpacked` | 非标准格式（长度不是 16 或含非十六进制字符）的事务 ID 回退用字符串存（[235-245](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java#L235-L245)） |
| `queueKey` + `queueUnpacked` + `queueScnOffset` 环形队列 | 按结束顺序排队，SCN 存成相对 anchor 的差值偏移，支持按 SCN 从头部淘汰（[53-55](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java#L53-L55)） |
| `anchor` / `anchorBig` | 第一个加入事务的结束 SCN，之后所有 SCN 都相对它存储（[214-233](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java#L214-L233)） |

核心操作：

```java
// ProcessedTransactions.java:81-112（节选）
public void add(String transactionId, Scn endScn) {
    if (contains(transactionId)) {
        return;
    }

    if (max > 0 && size == max) {
        removeOldest();
    }

    if (size == 0) {
        setAnchor(endScn);
    }
    // ... 写入集合与环形队列尾部，必要时扩容
}
```

```java
// ProcessedTransactions.java:121-131
public void removeBefore(Scn scn) {
    if (size == 0) {
        return;
    }

    final long threshold = offsetOf(scn);
    while (size > 0 && queueScnOffset[head] < threshold) {
        removeOldest();
    }
    shrinkIfSparse();
}
```

- `removeBefore` 按 SCN 从队头淘汰已经远早于当前读位置的事务，`shrinkIfSparse` 在队列不足 1/4、集合不足 1/8 时收缩容量，回收长事务突发带来的内存（[165-186](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java#L165-L186)）。
- 集合删除用回移法保持探测链可达（[282-302](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java#L282-L302)），插入时在装载因子超过 3/4 前扩容（[269-272](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java#L269-L272)）。
- 容量上限来自内部配置 `log.mining.buffer.processed.transactions.max`，默认 1,000,000（[OracleConnectorConfig.java:885-894](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L885-L894)、[78](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L78)），达到上限时先忘掉最老的。
- 遗忘永远是安全的：类注释写明忘了某个事务只会让它被重新缓冲，等它的提交被再次识别后这些行会被丢弃（[8-24](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java#L8-L24)、接口注释 [233-241](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/LogMinerTransactionCache.java#L233-L241)）。真正兜底的是 offset 里按 redo 线程维护的 commit SCN。
- 没有序列号的 transaction ID 不进入这个集合，原因见 7.2 的 `finalizeTransaction` 注释。

---

## 9. Mining pass 与批次回滚

### 9.1 MiningPass 的三个动作

`BufferedLogMinerStreamingChangeEventSource` 内部类 `MiningPass`（[1692-1749](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1692-L1749)）封装一次 mining pass 的生命周期：

- `begin()`：保存 `lastProcessedScn` 等读位置簿记，调用 `getTransactionCache().beginBatch()`（[1704-1711](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1704-L1711)）。
- `complete()`：读完整个结果集后调用 `completeBatch()`，此后不可再丢弃（[1716-1719](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1716-L1719)）。
- `discard()`：pass 失败时调用 `discardBatch()`，把位置簿记恢复为 pass 开始时的值，并在开启延迟事务时把被本 pass 提升的事务重新登记回 `deferredTransactions`（[1726-1749](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1726-L1749)）：

```java
// BufferedLogMinerStreamingChangeEventSource.java:1726-1749（节选）
void discard() {
    if (!active) {
        return;
    }

    final int eventsBefore = getTransactionCache().getTransactionEvents();
    final List<Transaction> removed = getTransactionCache().discardBatch();
    if (getConfig().isDeferredLogMinerTransactionStartBehaviorEnabled()) {
        for (Transaction transaction : removed) {
            deferredTransactions.putIfAbsent(transaction.getTransactionId(), new DeferredTransaction(transaction.getTransactionId(),
                    transaction.getStartScn(), transaction.getChangeTime(), transaction.getUserName(), transaction.getClientId(),
                    transaction.getRedoThreadId()));
        }
    }

    lastProcessedScn = startLastProcessedScn;
    lastProcessedScnChangeTime = startLastProcessedScnChangeTime;
    active = false;
    discarded = true;
    // ...
}
```

### 9.2 discardBatch 的精确回滚

`beginBatch` / `completeBatch` / `discardBatch` 在 [AbstractLogMinerTransactionCache.java:109-147](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/AbstractLogMinerTransactionCache.java#L109-L147)：

```java
@Override
public void beginBatch() {
    // Zero means that no pass is in progress, and a transaction never marked has the pass number zero
    lastBatch = lastBatch == Integer.MAX_VALUE ? 1 : lastBatch + 1;
    activeBatch = lastBatch;
    transactions(stream -> stream.forEach(transaction -> transaction.markBatchStart(activeBatch, getTransactionEventCount(transaction))));
}

@Override
public void completeBatch() {
    activeBatch = 0;
}

@Override
public List<Transaction> discardBatch() {
    if (activeBatch == 0) {
        return List.of();
    }

    // A transaction the pass did not mark was added by it
    final List<Transaction> added = streamTransactionsAndReturn(stream -> stream
            .filter(transaction -> !transaction.isMarkedByBatch(activeBatch))
            .toList());
    for (Transaction transaction : added) {
        removeTransactionEvents(transaction);
        removeTransaction(transaction);
    }

    // The others were in progress when the pass started; a transaction the pass committed is gone already.
    // A transaction keeps its place in transactionsWithRollbacks even when its only rollback rows came from
    // this pass: at worst its commit runs an undo pass that finds nothing, and the rows are usually read again
    transactions(stream -> stream.forEach(transaction -> {
        transactionEvents -= truncateTransactionEvents(transaction, transaction.getEventCountAtBatchStart());
        // The pass may have advanced the event keys without adding an event, so they rewind on their own
        transaction.rewindToBatchStart();
    }));

    activeBatch = 0;
    return added;
}
```

回滚分三类处理：

1. **本 pass 新增的事务**（缓存里存在但 `isMarkedByBatch(activeBatch) == false`）：连同事件从缓存和事件存储中删除。
2. **pass 开始前就在的事务**：`truncateTransactionEvents` 把事件截回 `eventCountAtBatchStart`（底层是 `PackedTransaction.truncateTo`，涉及 chunk 重开与 store 删除），`rewindToBatchStart` 把位置计数器恢复到 pass 开始值，让重读的同一批行拿到和上次相同的位置。
3. **本 pass 已提交、回滚或 abandon 的事务**：不回滚。它们已不在事务表里，`processedTransactions` 和 abandoned 集合也不清空，因为 pass 已经观察到了它们的结局，重读时能再次识别。

```mermaid
sequenceDiagram
    participant M as MiningPass
    participant C as AbstractLogMinerTransactionCache
    participant T as Transaction
    M->>C: begin()
    C->>T: markBatchStart(batchNo, eventCount)
    Note over C: pass 读取并追加事件
    alt pass 读完所有行
        M->>C: complete()
        C->>C: completeBatch 置 activeBatch 0
    else pass 中途失败
        M->>C: discard()
        C->>C: discardBatch
        C->>C: 删除本 pass 新增的事务及其事件
        C->>T: truncateTo(eventCountAtBatchStart) 并 rewindToBatchStart
        C-->>M: 返回被删除的新增事务
        M->>M: 恢复 lastProcessedScn，重新登记延迟事务
    end
```

### 9.3 示例

某个 pass 开始时缓存里有事务 X（已存 5 个事件，`numberOfEvents = 5`）。本 pass 的读取过程中：

- 事务 Y 出现并被新建，追加 3 个事件；
- 事务 X 又追加 2 个事件（位置 5、6），达到 7 个事件，`numberOfEvents = 7`；
- 事务 Z 的 `COMMIT` 出现，Z 被正常提交、标记 processed、事件清空。

随后该 pass 因 `ORA-00310` 失败，`discard()` 执行：

| 事务 | 处理 | 结果 |
| --- | --- | --- |
| Y | 未被 pass 标记，是 pass 新增 | 事务与 3 个事件全部删除 |
| X | 被 pass 标记，`eventCountAtBatchStart = 5` | 截回 5 个事件（位置 5、6 的负载所在 chunk 被截断或重开），`numberOfEvents` 回到 5 |
| Z | 已在 pass 内提交，不在事务表 | 保持已提交；`processedTransactions` 保留 Z |

下一轮 pass 重读同一范围：X 的行从位置 0 重新编号，前 5 个位置命中 `containsTransactionEvent` 被跳过，如果位置 5、6 的行再次出现会重新追加；Y 的行重新建立事务并追加；Z 的行或提交因为 `isTransactionProcessed` 命中而被跳过，不会重复提交。

---

## 10. 部分回滚 PartialRollbackFilter

### 10.1 背景

Oracle 的 `ROLLBACK TO SAVEPOINT` 不会删除已经写入 redo 的变更行，而是追加带 undo 标志的行表示撤销。被撤销的变更不能作为已提交变更下发，而连接器不在读入时删除事件（事务仍可能继续、可能被重读），而是在**事务提交时**统一解析撤销关系。这带来两个要求：

- 解析需要知道每个事件的类型、表、ROW_ID、RS_ID、序号、SCN，且可能要从后往前跳过大量事件，不能每次都解码 redo SQL。这正是 `OracleEventFormat` 列存字段的用途。
- 被撤销的位置要在遍历时直接从结果里剔除，避免对无用事件做 DML 解析和负载解压。

另外，Oracle 有时会把一条 LOB/XML 语句回滚掉半截后重新执行，LogMiner 会返回两次尝试；`PartialRollbackFilter` 也负责丢掉第一次的“abandoned attempt”（[205-218](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L205-L218)）。

### 10.2 构建与执行流程

[PartialRollbackFilter.java:124-158](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L124-L158)：

```java
public static IntPredicate forTransaction(LogMinerTransactionCache cache, Transaction transaction, boolean lobEnabled) throws InterruptedException {
    if (!cache.hasRollbackEvents(transaction)) {
        return ACCEPT_ALL;
    }

    final OracleEventFormat format = cache.getEventFormat(transaction);
    if (format == null) {
        return ACCEPT_ALL;
    }

    final PartialRollbackFilter filter = new PartialRollbackFilter(transaction.getTransactionId(), format,
            position -> cache.getTransactionEvent(transaction, position));
    filter.skipAbandonedAttempts();
    filter.skipInternalEventsNotRead(lobEnabled);

    for (int id = 0; id < format.count(); id++) {
        // An INTERNAL row with the undo flag is bookkeeping, not an undo of a stored change
        if (format.isRollback(id) && !isInternal(format.eventType(id))) {
            filter.skipRolledBackRange(id);
        }
        else if (filter.isIndexOrganizedUndo(id)) {
            filter.skipIndexOrganizedChange(id);
        }
    }

    // The filter is kept while the events are dispatched, and from here on it only reads the marked positions
    filter.runs.release();
    filter.multiRowInsertRows.release();
    return filter;
}

@Override
public boolean test(int position) {
    return !skipped.get(position);
}
```

流程要点：

- 快路径：事务没有回滚行（`hasRollbackEvents` 为 `false`），直接返回 `ACCEPT_ALL`，不读列存也不遍历。
- 慢路径准备工作：`skipAbandonedAttempts()` 丢掉被 Oracle 回滚后重跑的第一次尝试；`skipInternalEventsNotRead(lobEnabled)` 把 undo 不会读到的 `INTERNAL` 记账行标为跳过（例如带 undo 标志、无行位置或 `sequence == 1` 的 INTERNAL 行，见 [160-203](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L160-L203)）。
- 主循环按位置从小到大扫描：遇到带 undo 标志且不是 INTERNAL 的行，就调用 `skipRolledBackRange(id)`，从该回滚行向前回溯，把被它撤销的变更位置标记进 `skipped`（`BitSet`）；索引组织表的 undo 走 `skipIndexOrganizedChange`。
- 回溯依赖列存：按 ROW_ID、RS_ID、表编号、事件类型、序号匹配事件，必要时才通过 `eventLoader` 从缓存加载单个事件（通常仅用于告警追踪）。
- 结果是一个 `IntPredicate`：`test(position) = !skipped.get(position)`。提交路径把它作为 `positionFilter` 传给 `forEachEventFiltered`，被标记的位置在 `PackedTransaction.forEach` 里直接 `continue`，不会调用 `format.read`，也就不会解压对应 chunk。

```mermaid
flowchart TD
    A["提交事务"] --> B{"hasRollbackEvents?"}
    B -->|"否"| C["返回 ACCEPT_ALL<br/>所有位置直接通过"]
    B -->|"是"| D["取 OracleEventFormat 列存"]
    D --> E["skipAbandonedAttempts<br/>跳过回滚后重跑的第一次尝试"]
    E --> F["skipInternalEventsNotRead<br/>跳过 undo 不读的 INTERNAL 记账行"]
    F --> G["按位置扫描列存"]
    G --> H{"isRollback 且不是 INTERNAL?"}
    H -->|"是"| I["skipRolledBackRange<br/>向前回溯并把被撤销位置写入 BitSet"]
    H -->|"否，索引组织表 undo"| J["skipIndexOrganizedChange"]
    I --> G
    J --> G
    G -->|"扫描结束"| K["filter 传入 forEachEventFiltered"]
    K --> L["位置被拒绝的事件不解压、不解码"]
```

### 10.3 不读负载的依赖

`PartialRollbackFilter` 的构造函数只接收 `OracleEventFormat` 和一个按位置懒加载事件的函数（[106-111](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L106-L111)）：

```java
private PartialRollbackFilter(String transactionId, OracleEventFormat metadata, IntFunction<LogMinerEvent> eventLoader) {
    this.transactionId = transactionId;
    this.tx = metadata;
    this.eventLoader = eventLoader;
    this.skipped = new BitSet(metadata.count());
}
```

回溯时的判断全部走 `tx` 的列存访问器（`eventType`、`isRollback`、`tableId`、`sameTable`、`sameRowId`、`rowIdHash`、`sameRsId`、`hasRsId`、`hasEmptyRowId`、`hasEmptyRowLocation`、`sequence`、`scn`）。这意味着：

- 即使整个事务的回滚事件很多，过滤阶段也只读几百字节一事件的原始数组，不触碰可能几十 KB 的 redo SQL。
- 只有真正通过过滤的事件才走 `format.read(id, bytes, offset, length)` 重建 `LogMinerRedoEvent` 并解析 DML。
- 这反过来约束了 `OracleEventFormat` 的列选择：为了不回读负载，必须把回溯用到的一切判定字段放进列存（见 4.5）。

### 10.4 语句布局与边界

类注释（[32-55](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L32-L55)）说明了回溯所依赖的语句在缓冲里的布局：

- 带 LOB/XML 列的 `INSERT` / `UPDATE` 会被拆成多个事件：先一个空 ROW_ID 的事件持有普通列值；然后每个 out-of-line LOB 是 `SELECT_LOB_LOCATOR` + 一个或多个 `LOB_WRITE`（或 `EXTENDED_STRING_BEGIN` + `EXTENDED_STRING_WRITE`）；每个 out-of-line XML 是 `XML_BEGIN` + 多个 `XML_WRITE` + `XML_END`；最后是带真实 ROW_ID 的事件（内联 LOB/XML 值的 `UPDATE` 或 `sequence > 1` 的 `INTERNAL`）。
- 同一条语句的这些事件共享同一个 RS_ID，回溯据此确定语句边界。
- `DBMS_LOB` 过程调用有自己的一组事件形态，`lob.enabled` 决定回溯读哪些 `INTERNAL` 行（[50-55](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L50-L55)）。
- 多行插入使用 `MultiRowInsertCursor` 跟踪每行已被回滚到的进度（[85-89](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L85-L89)）；连续的回滚行被归并为“回滚段”以加速回溯（`RollbackRuns`，[91-92](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L91-L92)）。

边界与取舍：

- 撤销解析发生在提交时而不是读入时：类注释说明这样做无需从开放事务中删除任何东西，重读与乱序都不会破坏状态（[28-30](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L28-L30)）。
- `transactionsWithRollbacks` 只在事件带 rollback 标志时加入（[AbstractLogMinerTransactionCache.java:50-54](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/AbstractLogMinerTransactionCache.java#L50-L54)），批次丢弃时即使清掉整个事务的回滚事件也不移除它：最坏情况是提交时多跑一次找不到任何东西的 undo 遍历（[discardBatch 注释](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/AbstractLogMinerTransactionCache.java#L136-L139)）。
- `skipRolledBackRange` 按顺序访问回滚行，每个回滚行向前回溯时只经过前序回滚行尚未撤销的事件，把“匹配到的变更”到“结束当前这一串回滚行的回滚行”之间的位置全部标记；连续的若干回滚行会先归并成 `RollbackRuns`，回溯可以整段跨过（[类注释:26-30](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L26-L30)、[字段注释](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java#L91-L92)），避免回滚行很多时退化成平方复杂度。

---

## 11. 长事务、延迟事务与淘汰

### 11.1 事务保留与 abandon

未提交事务一直留在缓存里会占内存并钉住 mining 窗口起点。配置 `log.mining.transaction.retention.ms`（默认 0，表示不淘汰，[OracleConnectorConfig.java:191-200](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L191-L200)）后，每个 pass 会按时间换算出 SCN 阈值，把起始 SCN 早于阈值的事务放弃（[BufferedLogMinerStreamingChangeEventSource.java:1363-1424](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1363-L1424)）：

```java
// BufferedLogMinerStreamingChangeEventSource.java:1375-1400（节选）
Optional<Scn> lastScnToAbandonTransactions = getLastScnToAbandon(getStreamingConnection(), retention);
if (lastScnToAbandonTransactions.isPresent()) {
    Scn thresholdScn = lastScnToAbandonTransactions.get();
    if (thresholdScn.compareTo(smallestScn) >= 0) {
        Map<String, Transaction> abandoned = getTransactionCache().streamTransactionsAndReturn(stream -> stream
                .filter(t -> t.getStartScn().compareTo(thresholdScn) <= 0)
                .collect(Collectors.toMap(Transaction::getTransactionId, t -> t)));

        boolean first = true;
        for (Map.Entry<String, Transaction> entry : abandoned.entrySet()) {
            // ...
            cleanupAfterTransactionRemovedFromCache(value, true);
            getTransactionCache().removeTransaction(value);
            getMetrics().addAbandonedTransactionId(key);
        }
    }
}
```

abandon 的语义：

- `cleanupAfterTransactionRemovedFromCache(value, true)` 调用 `abandon(transaction)` 记住这个事务 ID，并删除它的事件；随后 `removeTransaction` 删除事务对象。
- 之后重读遇到该事务的事件时，`hasEventBeenProcessed` 检查 `isAbandoned(transactionId)`，命中就跳过（[1149-1150](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1149-L1150)）。
- 该事务的 `COMMIT` 或 `ROLLBACK` 出现时，`finalizeTransaction` 里的 `removeAbandonedTransaction` 清除标记（[1256](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1256)），提交路径在事务缺失时也会主动清一次（[550](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L550)），避免标记无限累积。
- 放弃事务不修改 offset，下一个 pass 会根据缓存里剩下的事务或最后一次提交/回滚重新推导读起点（方法注释 [1352-1358](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1352-L1358)）。

### 11.2 事件数阈值与 drop-transaction

`log.mining.buffer.transaction.events.threshold`（默认 0 表示不限制，[OracleConnectorConfig.java:456-466](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L456-L466)）用于限制超大事务占用的内存。事件处理前的检查里（[395-399](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L395-L399)），事务超过阈值就调用 `abandonTransactionOverEventThreshold`（[1344-1350](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1344-L1350)），走和保留期淘汰相同的 abandon 流程。被回滚到保存点撤销的变更在事务提交前也计入阈值（字段说明 [463-466](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L463-L466)）。

另外还可以通过信号表发送 `drop-transaction` 信号，在下一个 mining pass 开始时把指定事务从缓冲中移除，用于卡死或异常巨大的事务（[oracle.adoc:547-557](../documentation/modules/ROOT/pages/connectors/oracle.adoc#L547-L557)）。

### 11.3 延迟事务开始

很多会话只开启事务却长时间不写数据。如果为每个 `START` 都创建 `Transaction`，这些空事务会一直把 mining 窗口起点钉在最老位置。`log.mining.buffer.deferred.transaction.start`（默认 `false`，[OracleConnectorConfig.java:790-801](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L790-L801)）打开后：

- `START` 事件只记入 `deferredTransactions` 这个 `HashMap<String, DeferredTransaction>`，记录是一个轻量 record（[91-104](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L91-L104)）：

```java
private final Map<String, DeferredTransaction> deferredTransactions = new HashMap<>();

/**
 * Lightweight metadata record for a deferred transaction that has not yet emitted any DML events.
 */
private record DeferredTransaction(String transactionId, Scn startScn, Instant changeTime,
        String userName, Integer redoThreadId, String clientId) {
}
```

- 第一次看到该事务的 DML 事件时，`enqueueEvent` 把它从 map 中取出并提升为正式的 `Transaction`，加入事务缓存（[1276-1284](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1276-L1284)）。
- 事务提交或回滚时如果仍处于延迟状态，直接移除记录，不创建也没有事件需要丢弃（[536-541](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L536-L541)、[725-727](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L725-L727)）。
- 一直没有任何 DML 的延迟记录按 `log.mining.buffer.deferred.transaction.retention.ms`（默认 24 小时，[OracleConnectorConfig.java:803-812](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L803-L812)）在 `cleanupDeferredTransactions` 里清理（[1436](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1436)）。
- 字段说明点出了核心收益：“The mining window is not pinned by transactions, allowing a block-by-block sliding window”（[799-800](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L799-L800)）。窗口计算时最老延迟事务的起点仍会作为一个候选（[935-955](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L935-L955)），因为迟到的首个 DML 可能属于它。
- 失败 pass 被丢弃时，被本 pass 提升的事务会重新放回延迟 map，保证状态一致（[1733-1739](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L1733-L1739)）。
- 延迟记录如果被发现 undo 槽位已被复用（事务结束事件丢失），会在 pass 内报告一次并移除（[842-878](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java#L842-L878)）。

```mermaid
sequenceDiagram
    participant S as StreamingChangeEventSource
    participant DEF as deferredTransactions Map
    participant C as PackedLogMinerTransactionCache
    S->>DEF: START 事件，computeIfAbsent 轻量记录
    Note over S: 事务未写数据，不占事务缓存，不钉住窗口
    alt 首个 DML 到达
        S->>DEF: remove(txid) 取回 DeferredTransaction
        S->>C: createTransaction + addTransaction
        S->>C: addTransactionEvent 追加事件
    else 无 DML 直接提交或回滚
        S->>DEF: remove(txid)
        S-->>S: 无事件可下发，直接结束
    else 超过延迟保留期
        S->>DEF: cleanupDeferredTransactions 按 changeTime 清理
    end
```

---

## 12. 配置项速查

| 配置项 | 默认值 | 作用 | 定义位置 |
| --- | --- | --- | --- |
| `log.mining.buffer.type` | `memory` | 缓冲后端：`memory` / `ehcache` / `infinispan_embedded` / `infinispan_remote` | [OracleConnectorConfig.java:380-394](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L380-L394) |
| `log.mining.buffer.chunk.size` | `65536`（64KB） | 负载 chunk 容量上限，也决定每个在途事务未封存 chunk 的堆上限 | [OracleConnectorConfig.java:814-824](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L814-L824) |
| `log.mining.buffer.compression` | `lz4` | 封存 chunk 是否用 LZ4 压缩（`lz4` / `none`） | [OracleConnectorConfig.java:826-835](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L826-L835)、[1772-1781](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L1772-L1781) |
| `log.mining.buffer.growth.max` | `65536`，最小 `1024` | 列存数组倍增到该步长后改为线性增长，限制大事务的空槽浪费 | [OracleConnectorConfig.java:837-848](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L837-L848) |
| `log.mining.buffer.reread.transactions` | `true` | 每个 mining 步骤从最老在途事务起点重读，补齐迟到的低 SCN 行 | [OracleConnectorConfig.java:850-862](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L850-L862) |
| `log.mining.transaction.retention.ms` | `0`（不淘汰） | 起始 SCN 早于阈值的未提交事务会被 abandon | [OracleConnectorConfig.java:191-200](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L191-L200) |
| `log.mining.buffer.transaction.events.threshold` | `0`（不限制） | 单事务事件数超过阈值即 abandon | [OracleConnectorConfig.java:456-466](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L456-L466) |
| `log.mining.buffer.deferred.transaction.start` | `false` | 仅含 START 的事务只保留轻量元数据，首个 DML 才进入事务缓存 | [OracleConnectorConfig.java:790-801](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L790-L801) |
| `log.mining.buffer.deferred.transaction.retention.ms` | 24 小时 | 延迟事务元数据的保留时长 | [OracleConnectorConfig.java:803-812](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L803-L812) |
| `log.mining.buffer.processed.transactions.max`（内部） | `1000000` | 记住的已结束事务上限，超出先遗忘最老的 | [OracleConnectorConfig.java:885-894](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L885-L894) |

此外 `lob.enabled` 会强制开启重读，并影响 `PartialRollbackFilter` 对 `INTERNAL` 行的取舍（见 8.1、10.4）。

---

## 13. 设计目的与权衡

| 设计 | 收益 | 代价 / 权衡 |
| --- | --- | --- |
| 列存 + 负载分离 | 未提交期间要读的字段只有约 55 字节/事件；redo SQL 放负载，不被回溯触碰；没有每事件对象，GC 压力小 | 同一事件信息分散在两处，列存字段集合被 `PartialRollbackFilter` 的需求刚性约束（见 4.5） |
| 列存按位置索引、只尾截断 | 重读/批次回滚天然幂等，位置永不复用；截断无需移动其余事件 | 不支持从中间删除事件，恰好符合 Oracle 事务语义 |
| 行事件延迟解析（提交时解析） | 回滚、被丢弃、被部分回滚过滤的行都省掉解析；缓冲期 CPU 低 | 提交时需要一次性解析整个事务，提交路径更重；重读时靠列存和位置匹配来避免重复 |
| chunk 封存 + LZ4 | 已封存 chunk 只占压缩后的空间，`memory` 模式省堆，磁盘缓存模式省缓存容量；LZ4 编解码快且是纯 Java | 多一次压缩/解压 CPU 成本；`none` 选项留给数据本身不可压缩或空间充裕的场景 |
| chunk.size 默认 64KB | 大 redo SQL 聚合进大块，封存次数与 store 往返少 | 每个在途事务最多留一个未封存 chunk 在堆上，并发大事务多时堆压力大，官方建议此时调小（[oracle.adoc:1406-1408](../documentation/modules/ROOT/pages/connectors/oracle.adoc#L1406-L1408)）；chunk 初始 1KB 起步倍增，实际占用随写入量增长而非立即吃满 |
| 倍增后固定步长扩容 | 小事务拷贝少，大事务空槽浪费被 `growthMax` 限制 | 每次扩容都要复制全部列存数组；`growthMax` 调小会复制更频繁，调大则空槽更多（字段说明 [844-848](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L844-L848)） |
| `forEachEventFiltered` 先过滤后解码 | 被部分回滚剔除的事件不解压、不解码 | 过滤逻辑必须只依赖列存，列存与回溯算法强耦合 |
| 回滚在提交时解析 | 开放事务的事件永不删除，重读、乱序、批次失败都不会破坏状态 | 回溯可能遍历大量事件；靠回滚段归并、ROW_ID/RS_ID 哈希、多行插入游标等结构压复杂度 |
| 位置匹配 + processed 集合双保险 | 重读时旧行不重复缓冲、已结束事务不重复提交；忘掉 processed 也是安全的，commit SCN 兜底 | 没有序列号的 TXID 不能进 processed，只能依赖 commit SCN |
| 批次快照（begin/discardBatch） | pass 失败后缓存精确复原，不需要扫全量重放；事务和 chunk 截断都是 O(尾部) | 每个 pass 开始时遍历所有事务打标记（数组级操作，成本低）；回滚标志集合不清会多跑一次空 undo |
| 缓存淘汰即失败 | 丢失 chunk 或事件会让事务无法完整重建，宁可失败也不静默丢数据 | 用户需要按文档正确配置 Ehcache/Infinispan 容量，避免淘汰 |
| 延迟事务开始 | 只开不写的事务不占事务缓存，mining 窗口可以按块滑动 | 需要维护延迟 map 及其保留期、undo 槽位复用清理、失败 pass 回退等额外状态；关闭重读时 LOB/XML 可能丢变更（字段说明 [860-862](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java#L860-L862)） |
| abandon 保留 TXID 标记 | 释放内存、让窗口前进，同时跳过该事务后续到达的行，直到观察到它的结束 | 标记本身要等 COMMIT/ROLLBACK 才能清理；被放弃事务的变更不会下发，这是显式的容量/可用性取舍 |

---

## 14. 源码索引

| 文件 | 说明 |
| --- | --- |
| [`LogMinerTransactionCache.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/LogMinerTransactionCache.java) | 事务缓存接口 |
| [`AbstractLogMinerTransactionCache.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/AbstractLogMinerTransactionCache.java) | 共享簿记、batch 回滚 |
| [`PackedLogMinerTransactionCache.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PackedLogMinerTransactionCache.java) | 打包事务缓存实现 |
| [`Transaction.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/Transaction.java) | 事务元数据、事件位置与批次快照 |
| [`OracleEventFormat.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OracleEventFormat.java) | 事件列存格式 |
| [`OraclePayloadCodec.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/OraclePayloadCodec.java) | 负载变长编码/解码 |
| [`packed/PackedTransaction.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PackedTransaction.java) | 单事务事件定位、遍历、截断 |
| [`packed/PackedTransactionCache.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PackedTransactionCache.java) | 事务 ID 到 `PackedTransaction` 的容器 |
| [`packed/PayloadChunk.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/PayloadChunk.java) | 负载 chunk 的 Open/Sealed 状态机 |
| [`packed/ChunkStore.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/ChunkStore.java) | 已封存 chunk 存储接口 |
| [`packed/HeapChunkStore.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/HeapChunkStore.java) | 堆内存 chunk 存储 |
| [`packed/Lz4ChunkCompressor.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/Lz4ChunkCompressor.java) | LZ4 压缩（纯 Java） |
| [`packed/TableDictionary.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/packed/TableDictionary.java) | `TableId` 到 int 的共享字典 |
| [`ehcache/EhcacheChunkStore.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ehcache/EhcacheChunkStore.java) | Ehcache chunk 存储 |
| [`infinispan/InfinispanChunkStore.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/infinispan/InfinispanChunkStore.java) | Infinispan chunk 存储 |
| [`memory/MemoryCacheProvider.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/memory/MemoryCacheProvider.java) | 默认后端装配 |
| [`ehcache/EhcacheCacheProvider.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ehcache/EhcacheCacheProvider.java) | Ehcache 后端装配 |
| [`infinispan/EmbeddedInfinispanCacheProvider.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/infinispan/EmbeddedInfinispanCacheProvider.java)、[`RemoteInfinispanCacheProvider.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/infinispan/RemoteInfinispanCacheProvider.java) | Infinispan 后端装配 |
| [`ProcessedTransactions.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/ProcessedTransactions.java) | 已结束事务的打包集合 |
| [`PartialRollbackFilter.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/PartialRollbackFilter.java) | 部分回滚位置过滤 |
| [`BufferedLogMinerStreamingChangeEventSource.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/logminer/buffered/BufferedLogMinerStreamingChangeEventSource.java) | 写入、提交、回滚、重读、批次回滚、延迟事务驱动逻辑 |
| [`OracleConnectorConfig.java`](../debezium-connector-oracle/src/main/java/io/debezium/connector/oracle/OracleConnectorConfig.java) | 配置项定义与默认值 |
| [`oracle.adoc`](../documentation/modules/ROOT/pages/connectors/oracle.adoc)（Event buffering 一节） | 官方文档对缓冲行为的描述 |
