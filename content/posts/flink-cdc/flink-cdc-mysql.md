---
title: "Flink CDC MySQL 连接器详细解析"
date: 2026-12-24T22:01:09+08:00
lastmod: 2026-12-24T22:01:09+08:00
draft: false
categories: ["Flink CDC"]
tags: ["Flink CDC", "MySQL", "CDC", "源码"]
series: ["Flink CDC 连接器源码解析"]
order: 1
ShowToc: false
---
> **文档编号**：v12（2026-12-20）
> **代码基线**：`apache/flink-cdc` `master` 分支 commit `ddae637af`（3.8-SNAPSHOT）
> **覆盖范围**：`flink-connector-mysql-cdc`（Source Connector）与 `flink-cdc-pipeline-connector-mysql`（Pipeline Connector）
> **引用约定**：文中链接为相对 `notes/` 的仓库路径，行号基于上述 commit；代码节选中 `// ...` 表示省略了分支、日志或异常处理

| 版本 | 日期 | 说明 |
| --- | --- | --- |
| v1 | 2026-12-19 | 首版：基于源码梳理 MySQL Source / Pipeline 连接器架构与实现 |
| v2 | 2026-12-19 | 大幅扩写第 3 章 Watermark Signal 算法：信号事件协议、队列顺序、生命周期、回填合并、shouldEmit 过滤、边界语义、与 flink-cdc-base 对照及排障 |
| v3 | 2026-12-19 | 3.6 节扩充为典型场景示例集（UPDATE、INSERT/DELETE、HIGH 之后变更、多 split 完成时间不同、区间边界、backfill.skip 重复共 6 个示例） |
| v4 | 2026-12-19 | 3.6 节新增示例七：无主键表的 chunk key 配置、无主键合并分支，以及 chunk key 列不变/被更新两种场景的语义（exactly-once vs at-least-once） |
| v5 | 2026-12-19 | 3.3 节新增 3.3.1 LOW / HIGH 位点精确读取时机；3.6 节新增示例八：稍复杂的正常流程（多 split、多事务、混合 DML） |
| v6 | 2026-12-19 | 3.4 节深度扩写：pollWithBuffer 逐行拆解、upsertBinlog 逐分支拆解，并新增有主键/无主键表的缓冲合并逐步追踪示例与边界细节 |
| v7 | 2026-12-19 | 3.6 节新增 3.6.9：为什么必须按 per-split HIGH（而非全局 HIGH）过滤的详细解释（时间线、逐位点判定、全局最小/最大 HIGH 的反例） |
| v8 | 2026-12-19 | 新增 3.11 节：一致性算法的作用范围（split 级水位、表级+split 级过滤、Source 级协调、作业级 checkpoint） |
| v9 | 2026-12-19 | 3.4 节新增 3.4.6：回填合并的内存边界与 OOM 风险分析（单 split 生命周期、有界队列背压、有/无主键 map 增长、调优手段） |
| v10 | 2026-12-19 | 3.4 节新增 3.4.7：无主键表大字段（TEXT/CLOB/BLOB）的 key 判等机制（Struct 深比较/hash）与 OOM 风险及建议 |
| v11 | 2026-12-20 | 2.3 节新增 2.3.1–2.3.4：MySQL 快照切分具体 SQL 示例（前置查询、均匀切分、不均匀切分、快照读取模板与源码注意点） |
| v12 | 2026-12-20 | 2.3 节新增 2.3.5：均匀拆分与不均匀拆分的判定条件、对比与示例（连续自增 ID 均匀切分 vs 稀疏 ID 不均匀切分） |

## 目录

- [1. 概述与模块定位](#1-概述与模块定位)
  - [1.1 两种形态](#11-两种形态)
  - [1.2 核心类总览](#12-核心类总览)
- [2. Source Connector 架构](#2-source-connector-架构)
  - [2.1 入口类与启动模式选择](#21-入口类与启动模式选择)
  - [2.2 Split 类型与分配器](#22-split-类型与分配器)
  - [2.3 并行快照切分 MySqlChunkSplitter](#23-并行快照切分-mysqlchunksplitter)
    - [2.3.1 切分列选择与前置查询](#231-切分列选择与前置查询)
    - [2.3.2 均匀切分 SQL 示例](#232-均匀切分-sql-示例)
    - [2.3.3 不均匀切分 SQL 示例](#233-不均匀切分-sql-示例)
    - [2.3.4 快照读取 SQL 模板与注意点](#234-快照读取-sql-模板与注意点)
    - [2.3.5 均匀拆分与不均匀拆分示例](#235-均匀拆分与不均匀拆分示例)
  - [2.4 Enumerator 与 Reader 的协调](#24-enumerator-与-reader-的协调)
  - [2.5 MySqlSplitReader 的读取切换](#25-mysqlsplitreader-的读取切换)
- [3. 快照与 Binlog 一致性：Watermark Signal 算法](#3-快照与-binlog-一致性watermark-signal-算法)
  - [3.1 问题背景与核心思想](#31-问题背景与核心思想)
  - [3.2 信号事件格式与分发器 SignalEventDispatcher](#32-信号事件格式与分发器-signaleventdispatcher)
  - [3.3 快照 split 的完整生命周期](#33-快照-split-的完整生命周期)
    - [3.3.1 LOW 与 HIGH 的精确读取时机](#331-low-与-high-的精确读取时机)
  - [3.4 回填合并：pollWithBuffer 与 upsertBinlog](#34-回填合并pollwithbuffer-与-upsertbinlog)
    - [3.4.1 pollWithBuffer 逐行拆解](#341-pollwithbuffer-逐行拆解)
    - [3.4.2 upsertBinlog 逐分支拆解](#342-upsertbinlog-逐分支拆解)
    - [3.4.3 示例一：有主键表的缓冲合并逐步追踪](#343-示例一有主键表的缓冲合并逐步追踪)
    - [3.4.4 示例二：无主键表的列表合并与重复行](#344-示例二无主键表的列表合并与重复行)
    - [3.4.5 输出归一化与边界细节](#345-输出归一化与边界细节)
    - [3.4.6 回填合并的内存边界：会不会 OOM？](#346-回填合并的内存边界会不会-oom)
    - [3.4.7 无主键表大字段：key 判等方式与 OOM 风险](#347-无主键表大字段key-判等方式与-oom-风险)
  - [3.5 增量阶段过滤：shouldEmit](#35-增量阶段过滤shouldemit)
  - [3.6 典型场景示例集](#36-典型场景示例集)
    - [3.6.1 示例一：并发 UPDATE（快照窗口内）](#361-示例一并发-update快照窗口内)
    - [3.6.2 示例二：并发 INSERT 与 DELETE（快照窗口内）](#362-示例二并发-insert-与-delete快照窗口内)
    - [3.6.3 示例三：HIGH 之后的变更](#363-示例三high-之后的变更)
    - [3.6.4 示例四：多 split 完成时间不同](#364-示例四多-split-完成时间不同)
    - [3.6.5 示例五：区间边界与 key 归属](#365-示例五区间边界与-key-归属)
    - [3.6.6 示例六：backfill.skip=true 的重复](#366-示例六backfillskiptrue-的重复)
    - [3.6.7 示例七：无主键表（chunk key 列不变 vs 被更新）](#367-示例七无主键表chunk-key-列不变-vs-被更新)
    - [3.6.8 示例八：稍复杂的正常流程（多 split、多事务、混合 DML）](#368-示例八稍复杂的正常流程多-split多事务混合-dml)
    - [3.6.9 为什么必须用 per-split HIGH 而不是全局 HIGH](#369-为什么必须用-per-split-high-而不是全局-high)
  - [3.7 Checkpoint 与状态恢复](#37-checkpoint-与状态恢复)
  - [3.8 边界情况与一致性语义](#38-边界情况与一致性语义)
  - [3.9 与 flink-cdc-base 同源实现的对照](#39-与-flink-cdc-base-同源实现的对照)
  - [3.10 排障速查](#310-排障速查)
  - [3.11 一致性算法的作用范围：split 级、表级与作业级](#311-一致性算法的作用范围split-级表级与作业级)
- [4. Binlog 增量读取与 BinlogOffset](#4-binlog-增量读取与-binlogoffset)
  - [4.1 BinlogOffset 结构](#41-binlogoffset-结构)
  - [4.2 有界 Binlog 读取](#42-有界-binlog-读取)
  - [4.3 MySqlRecordEmitter 事件分派](#43-mysqlrecordemitter-事件分派)
- [5. 关键配置项与启动模式](#5-关键配置项与启动模式)
  - [5.1 MySqlSourceOptions 常用配置](#51-mysqlsourceoptions-常用配置)
  - [5.2 启动读取模式](#52-启动读取模式)
- [6. Pipeline Connector](#6-pipeline-connector)
  - [6.1 MySqlDataSource](#61-mysqldatasource)
  - [6.2 MySqlEventDeserializer 与 DDL 解析](#62-mysqleventdeserializer-与-ddl-解析)
  - [6.3 MySqlPipelineRecordEmitter](#63-mysqlpipelinerecordemitter)
  - [6.4 YAML 示例与启动读取位置](#64-yaml-示例与启动读取位置)
- [7. 前置条件与注意事项](#7-前置条件与注意事项)
- [8. 源码索引](#8-源码索引)

---

## 1. 概述与模块定位

### 1.1 两种形态

MySQL 连接器在仓库中有两种使用形态：

| 形态 | 模块目录 | 入口类 | 适用 API |
| --- | --- | --- | --- |
| Source Connector | `flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc` | [`source.MySqlSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlSource.java#L94-L96) | DataStream / FLIP-27 Source |
| SQL 打包模块 | `flink-sql-connector-mysql-cdc` | 对 `flink-connector-mysql-cdc` 的 SQL 侧封装 | Flink SQL Connector |
| Pipeline Connector | `flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql` | [`MySqlDataSource`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlDataSource.java#L42) | YAML Pipeline |

Pipeline 模块直接依赖 Source 模块，复用其抓取引擎（见 [pom.xml:37-44](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/pom.xml#L37-L44)），只在抓取结果之上做事件模型转换：

```mermaid
flowchart LR
    subgraph SOURCE["flink-connector-mysql-cdc"]
        S1["source.MySqlSource<br/>FLIP-27 Source"] --> S2["MySqlSourceEnumerator + MySqlSourceReader"]
        S2 --> S3["MySqlSplitReader<br/>SnapshotSplitReader / BinlogSplitReader"]
        S3 --> S4["MySqlRecordEmitter"]
    end
    subgraph PIPE["flink-cdc-pipeline-connector-mysql"]
        P1["MySqlDataSource"] --> P2["MySqlSource&lt;Event&gt;"]
        P3["MySqlEventDeserializer"] --> P4["MySqlPipelineRecordEmitter"]
    end
    P2 --> S1
    P4 -.复用.-> S4
```

需要注意：`org.apache.flink.cdc.connectors.mysql.MySqlSource` 是旧版 `SourceFunction` 构建器，类注释已标注 `@Deprecated`，官方建议改用 `source.MySqlSource`（支持并行快照等能力，见 [MySqlSource.java:36-44](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/MySqlSource.java#L36-L44)）。

### 1.2 核心类总览

| 角色 | 类 | 说明 |
| --- | --- | --- |
| Source 入口 | [`MySqlSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlSource.java#L94-L96) | 实现 Flink `Source<T, MySqlSplit, PendingSplitsState>` |
| 枚举器 | [`MySqlSourceEnumerator`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/enumerator/MySqlSourceEnumerator.java#L70-L71) | 分配 split、汇总快照完成事件、组织 binlog 元数据 |
| Split 分配器 | [`MySqlHybridSplitAssigner`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L151-L182) 等 | 协调快照 split 与全局唯一 binlog split |
| 快照切分 | [`MySqlChunkSplitter`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L112-L141) | 按 chunk key 把表切成多个快照 chunk |
| Reader | [`MySqlSourceReader`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlSourceReader.java#L73-L75) | 继承 `SingleThreadMultiplexSourceReaderBaseAdapter` |
| SplitReader | [`MySqlSplitReader`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlSplitReader.java#L51) | 在快照与 binlog 读取器之间切换 |
| 快照读取 | [`SnapshotSplitReader`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L132-L172) / [`MySqlSnapshotSplitReadTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L139-L205) | 快照扫描 + 水位回填 |
| Binlog 读取 | [`BinlogSplitReader`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L75) / [`MySqlBinlogSplitReadTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlBinlogSplitReadTask.java#L51) | 有界/无界 binlog 读取与过滤 |
| 事件发射 | [`MySqlRecordEmitter`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlRecordEmitter.java#L47) | 更新 split 位点并调用反序列化器 |
| 位点 | [`BinlogOffset`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/offset/BinlogOffset.java#L43-L55) | 文件/位点/GTID/跳过事件与行等 |
| Pipeline 入口 | [`MySqlDataSource`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlDataSource.java#L42) | 实现 `org.apache.flink.cdc.common.source.DataSource` |
| Pipeline 反序列化 | [`MySqlEventDeserializer`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlEventDeserializer.java#L57) | Debezium 事件 → CDC `Event` |
| Pipeline Emitter | [`MySqlPipelineRecordEmitter`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlPipelineRecordEmitter.java#L72) | 延迟发射 `CreateTableEvent`、组合 schema 变更 |

---

## 2. Source Connector 架构

### 2.1 入口类与启动模式选择

新 `MySqlSource` 基于 FLIP-27，类注释概括了三个特点：支持并行抓取、支持 split 级 checkpoint、不需要施加任何 MySQL 锁（见 [MySqlSource.java:66-74](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlSource.java#L66-L74)）。

`createEnumerator` 根据启动模式选择不同的 SplitAssigner：

```java
// MySqlSource.java:199-235（节选）
if (sourceConfig.getStartupOptions().isSnapshotOnly()) {
    // snapshot 模式：只有快照 split
    splitAssigner = new MySqlSnapshotSplitAssigner(...);
} else if (!sourceConfig.getStartupOptions().isStreamOnly()) {
    // initial 模式：先快照、后 binlog
    splitAssigner = new MySqlHybridSplitAssigner(...);
} else {
    // stream-only 模式：直接读 binlog
    splitAssigner = new MySqlBinlogSplitAssigner(sourceConfig);
}
```

对应地，`getBoundedness()` 在 snapshot-only 时返回 `BOUNDED`，否则为 `CONTINUOUS_UNBOUNDED`（[MySqlSource.java:150-158](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlSource.java#L150-L158)）。

`restoreEnumerator` 根据 checkpoint 中的 `PendingSplitsState` 类型恢复对应的分配器：`HybridPendingSplitsState` / `SnapshotPendingSplitsState` / `BinlogPendingSplitsState`（[MySqlSource.java:237-268](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlSource.java#L237-L268)）。

### 2.2 Split 类型与分配器

MySQL 的 split 只有两类：

- `MySqlSnapshotSplit`（[MySqlSnapshotSplit.java:35](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlSnapshotSplit.java#L35)）：描述一张表在 chunk key 上的一个闭开区间 `[splitStart, splitEnd)`，附带该表的 schema。
- `MySqlBinlogSplit`（[MySqlBinlogSplit.java:40](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlBinlogSplit.java#L40)）：全局唯一的增量 split，包含起始位点、结束位点（snapshot-only 时有界）以及所有已完成快照 split 的 `FinishedSnapshotSplitInfo` 列表。

`MySqlHybridSplitAssigner.getNext()` 的执行顺序保证了同一主键不会乱序：快照 split 未读完之前不会分配 binlog split（[MySqlHybridSplitAssigner.java:151-182](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L151-L182)）：

```java
// MySqlHybridSplitAssigner.java:157-168（节选）
if (snapshotSplitAssigner.noMoreSplits()) {
    if (isBinlogSplitAssigned) {
        return Optional.empty();
    } else if (AssignerStatus.isInitialAssigningFinished(
            snapshotSplitAssigner.getAssignerStatus())) {
        // 必须等快照分配完成再分配 binlog split，
        // 否则同主键的 binlog 事件可能与快照 split 乱序
        isBinlogSplitAssigned = true;
        return Optional.of(createBinlogSplit());
    }
}
```

`createBinlogSplit()` 使用所有已完成快照 split 的位点计算 binlog split 的起点与终点（[MySqlHybridSplitAssigner.java:314-365](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L314-L365)）：

- `startingOffset`：所有快照 split **high watermark 的最小值**（`minBinlogOffset`）
- `endingOffset`：普通模式下是 `BinlogOffset.ofNonStopping()`；snapshot-only 模式下取各 split high watermark 的**最大值**（`maxBinlogOffset`），读到该位点即结束
- `FinishedSnapshotSplitInfo` 数量超过 `chunk-meta.group.size`（默认 1000）时会分组传输，Reader 按组拉取后拼装

此外，Hybrid 分配器还包含两个较新的保护逻辑：`scan.newly-added-table.enabled` 与快照元数据释放（`scan.incremental.snapshot.metadata.release.enabled`）不能以矛盾状态恢复，否则在构造时直接抛 `IllegalStateException`（[MySqlHybridSplitAssigner.java:118-143](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L118-L143)）。

### 2.3 并行快照切分 MySqlChunkSplitter

快照阶段不使用全局读锁，而是按 chunk key 切块并行读取。切分流程（[MySqlChunkSplitter.java:112-141](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L112-L141)）：

1. `analyzeTable` 查询 split column、min/max 值和近似行数（[MySqlChunkSplitter.java:144-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L144-L160)）。split column 默认取主键，可由 `scan.incremental.snapshot.chunk.key-column` 指定（[MySqlSourceOptions.java:262-269](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L262-L269)），当前仅支持单列切分（[MySqlChunkSplitter.java:373](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L373)）。
2. `trySplitAllEvenlySizedChunks` 先尝试均匀切分（[MySqlChunkSplitter.java:218-243](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L218-L243)）：仅当 split 列类型可均匀切分，且分布因子落在 `[lowerBound, upperBound]`（默认 `0.05 ~ 1000.0`）之间时走均匀切分。
3. 均匀切分按 `dynamicChunkSize` 步长直接由 min/max 推导区间（[MySqlChunkSplitter.java:288-323](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L288-L323)）：

```java
// MySqlChunkSplitter.java:301-322（节选）
if (approximateRowCnt <= chunkSize) {
    // 行数不超过 chunk size，整表作为一个 split
    return Collections.singletonList(ChunkRange.all());
}
final List<ChunkRange> splits = new ArrayList<>();
Object chunkStart = null;
Object chunkEnd = ObjectUtils.plus(min, dynamicChunkSize);
while (ObjectUtils.compare(chunkEnd, max) <= 0) {
    splits.add(ChunkRange.of(chunkStart, chunkEnd));
    chunkStart = chunkEnd;
    chunkEnd = ObjectUtils.plus(chunkEnd, dynamicChunkSize); // 溢出时 break
}
splits.add(ChunkRange.of(chunkStart, null)); // 最后一个开区间
```

4. 若分布不均匀或类型不支持，退化为不均匀切分：每次执行 `SELECT ... ORDER BY splitColumn LIMIT chunkSize` 样的查询得到下一个 chunkEnd，查询间还可能 `maySleep` 避免压垮 MySQL（[MySqlChunkSplitter.java:163-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L163-L209)、[MySqlChunkSplitter.java:459](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L459)）。
5. 每个生成的 `MySqlSnapshotSplit` 都内嵌该表当前 schema（[MySqlChunkSplitter.java:365-380](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L365-L380)），保证快照读与后续 binlog 解析都有初始 schema 依据。

切分器自身也可 checkpoint：`snapshotState` 返回 `ChunkSplitterState`，记录当前切分表、下一 chunk 起点和 chunk id（[MySqlChunkSplitter.java:271-276](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L271-L276)）。

#### 2.3.1 切分列选择与前置查询

`ChunkUtils.getChunkKeyColumn`（[ChunkUtils.java:65-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/ChunkUtils.java#L65-L97)）决定切分列：

| 表 / 配置 | 切分列 |
| --- | --- |
| 有主键，未配置 `scan.incremental.snapshot.chunk.key-column` | 主键第一列（`primaryKeys.get(0)`） |
| 有主键，配置 `chunk.key-column` | 配置的列（须存在于表列中） |
| 无主键，未配置 `chunk.key-column` | 抛 `ValidationException`，提示设置 `scan.incremental.snapshot.chunk.key-column` |
| 无主键，配置 `chunk.key-column` | 配置的列 |

- MySQL 当前只支持**单列切分键**（`RowType` 仅包含一个字段，[MySqlChunkSplitter.java:365-380](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L365-L380)）
- Pipeline YAML 的 `scan.incremental.snapshot.chunk.key-column` 支持按表配置，格式为 `库.表:列`，多项用 `;` 分隔（[MySqlDataSourceFactory.java:267-293](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/factory/MySqlDataSourceFactory.java#L267-L293)）
- 无主键表的 `chunk.key-column` 被更新时只有 at-least-once 语义，且回填合并使用整行 envelope 作为 key，详见 3.4.4、3.4.7、3.6.7 节

示例表：

```sql
CREATE TABLE `inventory`.`orders` (
  `id`   BIGINT NOT NULL,
  `pid`  BIGINT,
  `name` VARCHAR(255),
  PRIMARY KEY (`id`)
);
-- 假设 20 行，id 取值 1..20
-- scan.incremental.snapshot.chunk.size = 5
```

切分前的公共查询：

```sql
-- StatementUtils.queryApproximateRowCnt（StatementUtils.java:61-79）
USE `inventory`;
SHOW TABLE STATUS LIKE 'orders';
-- 第 5 列 Rows 即近似行数（InnoDB 为估算值）

-- StatementUtils.queryMinMax（StatementUtils.java:41-59）
SELECT MIN(`id`), MAX(`id`) FROM `inventory`.`orders`;
```

分布因子与均匀切分判断（[MySqlChunkSplitter.java:388-417](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L388-L417)、[MySqlChunkSplitter.java:432-457](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L432-L457)）：

```text
distributionFactor = (max - min + 1) / approximateRowCnt
dynamicChunkSize   = max((int)(distributionFactor * chunkSize), 1)
```

- 仅 `BIGINT` / `INTEGER` / `DECIMAL` 类型可作为均匀切分列（[MySqlChunkSplitter.java:420-429](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L420-L429)）
- 默认分布因子上下界为 `[0.05, 1000.0]`（[MySqlSourceOptions.java:214-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L214-L236)），落入范围才走均匀切分
- 若 `min == max`（空表或仅一行）或均匀路径中 `approximateRowCnt <= chunkSize`，直接生成一个全表 split（无 WHERE 的 `SELECT *`）

#### 2.3.2 均匀切分 SQL 示例

表 `inventory.orders`：`id` 取 1..20（20 行），`chunkSize = 5`：

```text
distributionFactor = (20 - 1 + 1) / 20 = 1.0     -- 在 [0.05, 1000] 内
dynamicChunkSize   = max((int)(1.0 * 5), 1) = 5
```

`splitEvenlySizedChunks` 在 Java 侧按 `min + dynamicChunkSize` 递增生成区间，**不执行 `queryNextChunkMax`**（[MySqlChunkSplitter.java:288-323](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L288-L323)；20 > 5，不触发 `approximateRowCnt <= chunkSize` 的单 split 短路）：

| split | 区间 | 快照 SQL 与绑定 | 读取行 |
| --- | --- | --- | --- |
| 0 | `[null, 6)` | ``WHERE `id` <= ? AND NOT (`id` = ?)``（`6, 6`） | 1..5 |
| 1 | `[6, 11)` | ``WHERE `id` >= ? AND NOT (`id` = ?) AND `id` <= ?``（`6, 11, 11`） | 6..10 |
| 2 | `[11, 16)` | 同上（`11, 16, 16`） | 11..15 |
| 3 | `[16, null)` | ``WHERE `id` >= ?``（`16`） | 16..20 |

以 split 1 为例：

```sql
SELECT * FROM `inventory`.`orders`
WHERE `id` >= ? AND NOT (`id` = ?) AND `id` <= ?;
-- 参数：6, 11, 11 → 读取 id ∈ [6, 11) 即 6..10
```

快照 SQL 由 [StatementUtils.java:153-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L153-L209) 生成，由 [MySqlSnapshotSplitReadTask.java:245-267](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L245-L267) 执行。

#### 2.3.3 不均匀切分 SQL 示例

若 PK 是稀疏数值（分布因子超过上界）或 chunk key 为非数值列（如 `VARCHAR`），会退化为不均匀切分，每次调用 `splitOneUnevenlySizedChunk` 生成一个 split（[MySqlChunkSplitter.java:163-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L163-L209)）。

示例：`inventory.orders` 的 `id` 取稀疏值 `1, 10000, 20000, ..., 90000`（10 行），`chunkSize = 4`：

```text
SHOW TABLE STATUS Rows = 10
MIN(id) = 1, MAX(id) = 90000
distributionFactor = (90000 - 1 + 1) / 10 = 9000 > 1000
→ getDynamicChunkSize 返回 -1，进入不均匀切分
```

核心查询 `StatementUtils.queryNextChunkMax`（[StatementUtils.java:120-151](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L120-L151)）：

```sql
SELECT MAX(`id`) FROM (
  SELECT `id`
  FROM `inventory`.`orders`
  WHERE `id` >= ?
  ORDER BY `id` ASC
  LIMIT 4
) AS T;
-- 占位符 ? 首次绑定 MIN(id)=1，之后绑定上一个 chunkEnd
```

与 Oracle 不同，MySQL 用 `LIMIT chunkSize` 而不是 `ROWNUM <= chunkSize`。

| split | 参数 → 返回 | splitStart / splitEnd | 区间 |
| --- | --- | --- | --- |
| 0 | `1` → `30000` | `null / 30000` | `[null, 30000)` |
| 1 | `30000` → `60000` | `30000 / 60000` | `[30000, 60000)` |
| 2 | `60000` → `90000`（等于 max，`nextChunkEnd` 返回 null） | `60000 / null` | `[60000, ∞)` |

对应快照读取 SQL：

```sql
-- split 0：首个（splitStart == null）
SELECT * FROM `inventory`.`orders`
WHERE `id` <= ? AND NOT (`id` = ?);
-- 绑定：30000, 30000 → 等价 id < 30000 → 读取 1, 10000, 20000

-- split 1：中间
SELECT * FROM `inventory`.`orders`
WHERE `id` >= ? AND NOT (`id` = ?) AND `id` <= ?;
-- 绑定：30000, 60000, 60000 → 等价 30000 <= id < 60000 → 读取 30000, 40000, 50000

-- split 2：最后一个（splitEnd == null）
SELECT * FROM `inventory`.`orders`
WHERE `id` >= ?;
-- 绑定：60000 → 读取 60000, 70000, 80000, 90000
```

**重复边界处理**：当 chunk key 存在大量重复值导致 `previousChunkEnd.equals(chunkEnd)` 时，`nextChunkEnd` 会改查下一个更大的值（[MySqlChunkSplitter.java:326-363](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L326-L363)、[StatementUtils.java:99-118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L99-L118)）：

```sql
SELECT MIN(`id`) FROM `inventory`.`orders` WHERE `id` > ?;
```

若该查询返回 null（例如大小写不敏感排序下已达最大值），`nextChunkEnd` 直接返回 null 结束切分（[MySqlChunkSplitter.java:346-357](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L346-L357)）。绑定参数统一走 `setSafeObject`：当无符号 `BIGINT` 超过 `Long.MAX_VALUE` 时改用 `setBigDecimal`，避免溢出（[StatementUtils.java:84-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L84-L97)）。

#### 2.3.4 快照读取 SQL 模板与注意点

**通用 WHERE 模板与绑定**（[StatementUtils.java:153-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L153-L209)、[StatementUtils.java:211-245](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L211-L245)）：

| split 类型 | 生成条件 | PreparedStatement 绑定参数 |
| --- | --- | --- |
| 单个全表（start=null，end=null） | 无 WHERE，``SELECT * FROM `inventory`.`orders` `` | 无 |
| 首个（start=null，end=e） | `` `col` <= ? AND NOT (`col` = ?) `` | `e, e` |
| 中间（start=s，end=e） | `` `col` >= ? AND NOT (`col` = ?) AND `col` <= ? `` | `s, e, e` |
| 最后一个（start=s，end=null） | `` `col` >= ? `` | `s` |

- **单 split 场景**：空表、`min == max`、均匀路径 `approximateRowCnt <= chunkSize` 或不均匀路径首轮即到 max，均生成无 WHERE 的 `SELECT * FROM `inventory`.`orders``
- **不排序、不分页**：快照扫描 SQL 不带 `ORDER BY` / `LIMIT`，仅设置 `PreparedStatement.setFetchSize(sourceConfig.getFetchSize())`（默认 1024，[MySqlSnapshotSplitReadTask.java:257-267](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L257-L267)、[StatementUtils.java:255-261](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L255-L261)）
- **标识符反引号**：`StatementUtils.quote(...)` 给数据库、表、列加反引号（[StatementUtils.java:247-253](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L247-L253)），因此 SQL 形如 `` `inventory`.`orders` ``、`` `id` >= ? ``
- **`LIMIT` 下界包含关系**：`queryNextChunkMax` 中 `WHERE col >= ?` 包含下界行，边界值归下一个 split，所以中间 split 实际为 `chunkSize - 1` 行（示例中 3 行），最后一个 split 为剩余行
- **单列假设**：`addPrimaryKeyColumnsToCondition` 对多字段用 `AND` 拼接列条件（[StatementUtils.java:263-272](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L263-L272)），但 `ChunkUtils.getChunkKeyColumn` 仅返回单列，因此实际总是单列条件
- **无主键表**：必须先配置 `chunk.key-column`；MySQL 在 `SnapshotSplitReader.pollWithBuffer` 与 `RecordUtils.upsertBinlog` 中有专门的 null key 分支（用 `record.value()` 整行作 key），详见 3.4.1、3.4.2、3.4.4 节

#### 2.3.5 均匀拆分与不均匀拆分示例

**含义**：均匀 / 不均匀只描述 **chunk 边界如何计算**，两者生成的 `MySqlSnapshotSplit` 结构相同（`splitStart` / `splitEnd` + 区间扫描 SQL `[start, end)`）。

**判定条件**（[MySqlChunkSplitter.java:388-417](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L388-L417)、[MySqlChunkSplitter.java:420-429](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L420-L429)）：

1. 切分列类型必须是 `BIGINT` / `INTEGER` / `DECIMAL`；
2. `distributionFactor = (MAX(key) - MIN(key) + 1) / approximateRowCnt` 落在默认 `[0.05, 1000.0]`（[MySqlSourceOptions.java:214-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L214-L236)）内。

任一条件不满足（非数值列、数据稀疏/偏斜导致因子越界）→ 不均匀拆分。`approximateRowCnt` 来自 `SHOW TABLE STATUS` 第 5 列（InnoDB 为估算值，[StatementUtils.java:61-79](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L61-L79)）。

| 维度 | 均匀拆分 | 不均匀拆分 |
| --- | --- | --- |
| 触发 | 数值列 + 分布因子在 `[0.05, 1000]` | 非数值列（VARCHAR/UUID/DATE 等）或分布因子越界 |
| 边界计算 | Java 按 `min + k * dynamicChunkSize` 直接生成 | 每块执行 `queryNextChunkMax` 查真实边界 |
| 额外查询 | 仅 min/max + 近似行数 | min/max + 近似行数 + 每个 split 一次 `LIMIT chunkSize` 查询（重复边界再加 `queryMin`） |
| 每个 split 行数 | 均匀数据约等于 `chunkSize`；稀疏/偏斜时实际行数会偏离 | 中间 split 通常为 `chunkSize - 1` 行，最后一块为剩余行；重复值大量堆积时单 split 可能超过 `chunkSize` |
| 典型场景 | 连续自增整型主键、均匀数值键 | 字符串/UUID/日期键、稀疏或偏斜数值键、非主键列做 chunk key |

**示例 A：均匀拆分（连续自增 ID）**

表 `inventory.orders` 的 `id` 为 1..20 连续值，共 20 行，`chunkSize = 5`：

```text
MIN(id) = 1，MAX(id) = 20，approximateRowCnt = 20
distributionFactor = (20 - 1 + 1) / 20 = 1.0   -- 在 [0.05, 1000] 内
dynamicChunkSize   = max((int)(1.0 * 5), 1) = 5
```

`splitEvenlySizedChunks`（[MySqlChunkSplitter.java:288-323](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L288-L323)）直接生成 4 个 split，**不执行 `queryNextChunkMax`**：

| split | 区间 | 实际行 | 行数 |
| --- | --- | --- | --- |
| 0 | `[null, 6)` | id 1..5 | 5 |
| 1 | `[6, 11)` | id 6..10 | 5 |
| 2 | `[11, 16)` | id 11..15 | 5 |
| 3 | `[16, ∞)` | id 16..20 | 5 |

split 1 的扫描 SQL（[StatementUtils.java:153-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L153-L209)、[2.3.2 节](#232-均匀切分-sql-示例)）：

```sql
SELECT * FROM `inventory`.`orders`
WHERE `id` >= ? AND NOT (`id` = ?) AND `id` <= ?;
-- 绑定 6, 11, 11 → id ∈ [6, 11) → 6..10
```

**示例 B：不均匀拆分（稀疏数值 ID / 非数值列）**

同一张表，`id` 取值稀疏 `1, 10000, 20000, ..., 90000`（10 行），`chunkSize = 4`：

```text
MIN(id) = 1，MAX(id) = 90000，approximateRowCnt = 10
distributionFactor = (90000 - 1 + 1) / 10 = 9000 > 1000 → 回退不均匀拆分
```

每次调用 `splitOneUnevenlySizedChunk`（[MySqlChunkSplitter.java:163-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L163-L209)）执行 `queryNextChunkMax`（[StatementUtils.java:120-151](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L120-L151)）：

```sql
SELECT MAX(`id`) FROM (
  SELECT `id` FROM `inventory`.`orders`
  WHERE `id` >= ? ORDER BY `id` ASC LIMIT 4
) AS T;
```

| split | 参数 → 返回 | 区间 | 实际行 | 行数 |
| --- | --- | --- | --- | --- |
| 0 | `1` → `30000` | `[null, 30000)` | 1, 10000, 20000 | 3 |
| 1 | `30000` → `60000` | `[30000, 60000)` | 30000, 40000, 50000 | 3 |
| 2 | `60000` → `90000`（= MAX） | `[60000, ∞)` | 60000, 70000, 80000, 90000 | 4 |

- 中间 split 为 `chunkSize - 1 = 3` 行：`WHERE id >= ?` 把边界值 `30000` 计入下一批查询，而扫描区间 `[start, end)` 把边界值划到下一个 split
- 若 chunk key 为 `VARCHAR` / `UUID` / `DATE` 等非数值类型，`isEvenlySplitColumn` 直接返回 false，同样走不均匀路径
- 重复键值导致 `previousChunkEnd == chunkEnd` 时会调用 `queryMin` 查下一个更大值（[MySqlChunkSplitter.java:326-363](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L326-L363)、[StatementUtils.java:99-118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L99-L118)）；完整 SQL 见 2.3.3 节

### 2.4 Enumerator 与 Reader 的协调

`MySqlSourceEnumerator` 处理几类核心交互：

- **分配 split**：`handleSplitRequest` 将等待的 subtask 加入队列并调用 `assignSplits()`（[MySqlSourceEnumerator.java:113-121](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/enumerator/MySqlSourceEnumerator.java#L113-L121)）。
- **接收 Reader 上报**（`handleSourceEvent`，[MySqlSourceEnumerator.java:166-234](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/enumerator/MySqlSourceEnumerator.java#L166-L234)）：
  - `FinishedSnapshotSplitsReportEvent`：上报每个完成的快照 split 的 **high watermark**；Enumerator 更新分配器并回 ACK
  - `BinlogSplitMetaRequestEvent`：Reader 请求 binlog split 的分组元数据，Enumerator 分批下发
  - `BinlogSplitUpdateAckEvent`：新增表场景下 binlog split 已更新
- **故障回退**：`addSplitsBack` 把失败的 binlog split 交回后会重置 `binlogSplitTaskId` 并通知 Hybrid 分配器使正在进行的元数据拼装失效（[MySqlSourceEnumerator.java:124-146](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/enumerator/MySqlSourceEnumerator.java#L124-L146)）。

Reader 侧在 `MySqlSourceReader.reportFinishedSnapshotSplitsIfNeed` 中上报已完成 split 的 high watermark（[MySqlSourceReader.java:398-412](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlSourceReader.java#L398-L412)）：

```java
// MySqlSourceReader.java:400-404（节选）
final Map<String, BinlogOffset> finishedOffsets = new HashMap<>();
for (MySqlSnapshotSplit split : finishedUnackedSplits.values()) {
    // 完成位点取该快照 split 的 high watermark
    finishedOffsets.put(split.splitId(), split.getHighWatermark());
}
```

如果 binlog split 的 `FinishedSnapshotSplitInfo` 元数据被分成多组，Reader 会逐组请求并拼装，超过 `chunk-meta.group.size`（默认 1000）时走这条路径（[MySqlSourceReader.java:414-497](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlSourceReader.java#L414-L497)）。

### 2.5 MySqlSplitReader 的读取切换

`MySqlSplitReader.pollSplitRecords()` 管理快照与 binlog 两种读取器的优先级与切换（[MySqlSplitReader.java:102-171](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlSplitReader.java#L102-L171)）：

- 若队列中有 binlog split（初次分配或新增表场景被交回后重新分配），**优先启动 binlog 读取**
- 快照 split 存在时使用 `SnapshotSplitReader`；快照读完一个后继续取下一个
- binlog 读取过程中若收到新增表的 snapshot split，会先关闭 binlog reader、切换到 snapshot reader 读完新表，再恢复 binlog
- 读取器实例（`reusedSnapshotReader` / `reusedBinlogReader`）会被复用，避免频繁重建 Debezium 上下文

```mermaid
flowchart TD
    A["pollSplitRecords()"] --> B{"binlogSplits 非空?"}
    B -- 是 --> C["BinlogSplitReader<br/>读增量"]
    B -- 否 --> D{"snapshotSplits 非空?"}
    D -- 是 --> E["SnapshotSplitReader<br/>读快照 + 回填"]
    D -- 否 --> F["finishedSplit / 等待新 split"]
    E --> G{"新分配了 binlog split?"}
    G -- 是 --> C
    G -- 否 --> H["取下一个 snapshot split"]
    C --> I{"又有新增 snapshot split?"}
    I -- 是 --> E
    I -- 否 --> C
```

---

## 3. 快照与 Binlog 一致性：Watermark Signal 算法

这一章拆解 MySQL 连接器在不加全局读锁、并行读取快照的前提下，如何让快照数据与 binlog 增量流衔接并保证同主键事件的顺序、去重与不丢。算法名称与出处见 `SignalEventDispatcher` 类注释：*"The Watermark Signal Algorithm is inspired by https://arxiv.org/pdf/2010.12597v1.pdf"*（即 DBLog: A Watermark Based Change-Data-Capture Framework，见 [SignalEventDispatcher.java:33-38](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L33-L38)）。

> 注意：这里的 "Watermark" **不是** Flink 的 event-time watermark，而是插入事件流的信号记录（`LOW` / `HIGH` / `BINLOG_END`），用它们携带的 binlog 位点界定一次快照扫描的起止范围。

### 3.1 问题背景与核心思想

**要解决的问题**：快照阶段的多个 chunk 由不同 Reader 并行执行 JDBC 查询，读的是查询时刻的数据库视图（一致性读）；增量阶段读取 binlog。两者之间没有全局读锁，扫描期间业务事务仍在提交，因此同一行可能同时出现在「快照查询结果」与「binlog 变更流」中。系统必须保证：

1. 快照覆盖表的完整 chunk 范围（`[splitStart, splitEnd)`），不漏行；
2. `(LOW, HIGH)` 窗口内的并发变更既不丢、也不重复下发；
3. 快照完成后切入全局 binlog split 时，同主键事件仍按正确顺序输出；
4. 尽量不引入阻塞业务写入的全局锁（`FLUSH TABLES WITH READ LOCK`）。

**核心思想**（三句话）：

1. **用信号记录夹住一次快照扫描**：扫描前取当前 binlog 位点记为 `LOW`，扫描结束后取当前位点记为 `HIGH`；信号记录被插入到与数据**同一个 `ChangeEventQueue`** 中，队列的入队顺序就定义了「快照事件流」与「binlog 事件流」的先后关系。
2. **用回填窗口吸收并发变更**：快照查询结果是否包含 `(LOW, HIGH)` 内提交的事务是不确定的；因此扫描结束后再回放 `(LOW, HIGH)` 区间的 binlog，按主键 upsert 到快照结果上，输出就等价于 **HIGH 时刻**的一致视图。
3. **用 high watermark 过滤重复**：之后的全局 binlog split 从所有快照 split 的 high watermark 最小值开始读；对于「主键属于某个已完成快照 split 区间、且位点不晚于该 split 的 high watermark」的 binlog 事件直接丢弃（已在回填中消化），其余事件原样下发。

三类信号的职责：

| 信号 | 记录时刻 | 携带的位点 | 作用 |
| --- | --- | --- | --- |
| `LOW` | 快照查询开始前 | `DebeziumUtils.currentBinlogOffset()` 当时的位点 | 快照视图下界、回填区间起点 |
| `HIGH` | 快照查询完成后 | `DebeziumUtils.currentBinlogOffset()` 当时的位点 | 快照视图上界、回填区间终点、该 split 的「完成位点」 |
| `BINLOG_END` | 回填读取到达 HIGH 之后（或无需回填时直接派发） | 到达 HIGH 时的位点 | 终止回填事件流、封闭一次 split 的队列序列（内部信号，不会下发到下游） |

### 3.2 信号事件格式与分发器 SignalEventDispatcher

`SignalEventDispatcher` 负责构造信号 `SourceRecord` 并写入队列（[SignalEventDispatcher.java:39-126](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L39-L126)）：

```java
// SignalEventDispatcher.java:80-94（节选）
public void dispatchWatermarkEvent(
        MySqlSplit mySqlSplit, BinlogOffset watermark, WatermarkKind watermarkKind)
        throws InterruptedException {
    SourceRecord sourceRecord = new SourceRecord(
            sourcePartition,
            watermark.getOffset(),       // LOW/HIGH 位点放入 sourceOffset
            topic,
            signalEventKeySchema,        // {split_id, _split_watermark_signal_}
            signalRecordKey(mySqlSplit.splitId()),
            signalEventValueSchema,      // {split_id, watermark_kind}
            signalRecordValue(mySqlSplit.splitId(), watermarkKind));
    queue.enqueue(new DataChangeEvent(sourceRecord)); // 与数据事件同一个队列
}
```

信号记录的字段约定：

| 部分 | 内容 | 常量/行号 |
| --- | --- | --- |
| key schema 名 | `io.debezium.connector.flink.cdc.embedded.watermark.key` | [L50-51](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L50-L51) |
| key 字段 | `split_id`（STRING）、`_split_watermark_signal_`（BOOLEAN=true） | [L45-46](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L45-L46)、[L66-71](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L66-L71) |
| value schema 名 | `io.debezium.connector.flink.cdc.embedded.watermark.value` | [L52-53](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L52-L53) |
| value 字段 | `split_id`、`watermark_kind`（LOW / HIGH / BINLOG_END 的字符串） | [L72-77](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L72-L77) |
| `sourceOffset` | `watermark.getOffset()`，即 `BinlogOffset` 的原始 map（`file` / `pos` / `gtids` / `event` / `row` / `ts_sec` / `kind` 等） | [L84-93](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L84-L93) |

水位种类由 `WatermarkKind` 枚举定义：`LOW`、`HIGH`、`BINLOG_END`（[L110-125](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L110-L125)）。

`RecordUtils` 提供了识别与取值方法（[RecordUtils.java:256-287](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L256-L287)）：

- `isWatermarkEvent` / `isLowWatermarkEvent` / `isHighWatermarkEvent` / `isEndWatermarkEvent`：判断 value schema 名称是否为信号 schema，并读取 `watermark_kind`（[L459-466](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L459-L466)）
- `getWatermark`：从 `sourceOffset` 还原 `BinlogOffset`（[L285-287](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L285-L287)、[L440-451](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L440-L451)）

**为什么信号一定排在正确的数据前后**：`StatefulTaskContext` 为每个 task 只创建一个 `ChangeEventQueue<DataChangeEvent>`，同时交给 `EventDispatcherImpl`（数据/DDL 事件）与 `SignalEventDispatcher`（信号事件）使用（[StatefulTaskContext.java:164-196](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/context/StatefulTaskContext.java#L164-L196)）：

```java
// StatefulTaskContext.java:164-180（节选）
final int queueSize =
        mySqlSplit.isSnapshotSplit()
                ? sourceConfig.getSplitSize() + DEFAULT_BINLOG_QUEUE_SIZE_IN_SNAPSHOT_SCAN
                : connectorConfig.getMaxQueueSize();
this.queue =
        new ChangeEventQueue.Builder<DataChangeEvent>()
                .pollInterval(connectorConfig.getPollInterval())
                .maxBatchSize(connectorConfig.getMaxBatchSize())
                .maxQueueSize(queueSize)
                .maxQueueSizeInBytes(connectorConfig.getMaxQueueSizeInBytes())
                .loggingContextSupplier(...)
                // 不启用 Debezium 队列缓冲，改用 signal event 排序
                // .buffering()
                .build();
```

- 快照任务在单个线程中顺序派发：先入队 `LOW`，再通过 `EventDispatcherImpl` 入队快照行，最后入队 `HIGH`；随后在同一队列上启动回填入队 binlog 事件，最后入队 `BINLOG_END`。因此队列顺序严格是：`[LOW][snapshot rows][HIGH][binlog events (LOW, HIGH)][BINLOG_END]`。
- 快照 split 的队列容量特意按 `splitSize + DEFAULT_BINLOG_QUEUE_SIZE_IN_SNAPSHOT_SCAN` 配置，避免在快照+回填期间因队列过小阻塞或溢出（[L164-167](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/context/StatefulTaskContext.java#L164-L167)）。

### 3.3 快照 split 的完整生命周期

```mermaid
sequenceDiagram
    autonumber
    participant E as Enumerator / Assigner
    participant SR as SnapshotSplitReader
    participant ST as MySqlSnapshotSplitReadTask
    participant DB as MySQL
    participant Q as ChangeEventQueue
    participant BT as 回填 MySqlBinlogSplitReadTask
    participant RD as MySqlSourceReader / MySqlRecordEmitter
    E->>SR: 分配 MySqlSnapshotSplit（chunk 区间 [a, b)）
    SR->>ST: submitSplit 后台线程执行 snapshot()
    ST->>DB: currentBinlogOffset() 得到 LOW
    ST->>Q: 入队 LOW 信号(splitId, offset=LOW)
    ST->>DB: SELECT ... WHERE chunkKey ∈ [a, b)
    DB-->>ST: snapshot rows
    ST->>Q: 入队快照 READ 记录（EventDispatcherImpl）
    ST->>DB: currentBinlogOffset() 得到 HIGH
    ST->>Q: 入队 HIGH 信号(splitId, offset=HIGH)
    SR->>BT: backfill()：回放 (LOW, HIGH) 的 binlog
    BT->>Q: 入队 binlog 变更（CREATE/UPDATE/DELETE）
    BT->>Q: 位点到达 HIGH 后入队 BINLOG_END
    RD->>Q: pollWithBuffer() 消费并合并
    RD->>RD: 输出 [LOW][merged READ 记录][HIGH]
    RD->>E: FinishedSnapshotSplitsReportEvent（含 HIGH）
    E->>E: 记录完成位点，全部完成后构造 binlog split
```

**Step 1：提交 split，后台顺序执行「快照 + 回填」**

`SnapshotSplitReader.submitSplit` 初始化 `StatefulTaskContext` 与两个任务，在 `executorService` 中依次调用 `snapshot(sourceContext)` 与 `backfill(snapshotResult, sourceContext)`（[SnapshotSplitReader.java:132-172](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L132-L172)）：

```java
// SnapshotSplitReader.java:157-166（节选）
final SnapshotSplitChangeEventSourceContextImpl sourceContext =
        new SnapshotSplitChangeEventSourceContextImpl();
// Step 1: 执行快照读取任务
SnapshotResult<MySqlOffsetContext> snapshotResult = snapshot(sourceContext);
// Step 2: 回放 LOW 到 HIGH 之间的 binlog 事件并回填进快照
backfill(snapshotResult, sourceContext);
```

**Step 2：快照任务记录 LOW → 扫描 → HIGH**

`MySqlSnapshotSplitReadTask.doExecute` 的三步（[MySqlSnapshotSplitReadTask.java:139-205](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L139-L205)）：

```java
// MySqlSnapshotSplitReadTask.java:156-199（节选）
// Step 1: 记录 LOW 水位（当前 binlog 位点）并发出 LOW 信号
final BinlogOffset lowWatermark = DebeziumUtils.currentBinlogOffset(jdbcConnection);
((SnapshotSplitChangeEventSourceContextImpl) context).setLowWatermark(lowWatermark);
signalEventDispatcher.dispatchWatermarkEvent(
        snapshotSplit, lowWatermark, SignalEventDispatcher.WatermarkKind.LOW);

// Step 2: 扫描该 split 范围内的快照数据
createDataEvents(ctx, snapshotSplit.getTableId());

// Step 3: 记录 HIGH 水位；若跳过回填则直接令 HW = LW
BinlogOffset highWatermark = isBackfillSkipped
        ? lowWatermark
        : DebeziumUtils.currentBinlogOffset(jdbcConnection);
signalEventDispatcher.dispatchWatermarkEvent(
        snapshotSplit, highWatermark, SignalEventDispatcher.WatermarkKind.HIGH);
((SnapshotSplitChangeEventSourceContextImpl) context).setHighWatermark(highWatermark);
```

- Step 1 与 Step 3 之间还保留了 pre/post LOW 与 HIGH 的测试钩子（`SnapshotPhaseHooks`，[L153-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L153-L175)、[L201-203](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L201-L203)），用于在快照窗口内注入并发写入以验证一致性
- 实际扫描在 `createDataEvents → createDataEventsForTable`（[L236-306](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L236-L306)）：用 `StatementUtils.buildSplitScanQuery` 生成查询（[L245-250](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L245-L250)），用 `readTableSplitDataStatement` 绑定区间与 `fetchSize`（[L257-267](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L257-L267)），逐行生成快照 `SourceRecord` 并通过 `dispatcher.dispatchSnapshotEvent(...)` 入队（[L292-296](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L292-L296)）

查询区间是**左闭右开 `[splitStart, splitEnd)`**，与后续 binlog 过滤的 `SplitKeyUtils` 约定一致。`StatementUtils.buildSplitQuery` 按首/中/末块生成条件（[StatementUtils.java:165-193](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L165-L193)），`readTableSplitDataStatement` 绑定参数（[L211-245](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L211-L245)）：

| split 位置 | SQL 条件（单列 chunk key） | 等价区间 |
| --- | --- | --- |
| 首块且末块 | 无条件 | `(-∞, +∞)` |
| 首块 | `pk <= end AND NOT (pk = end)` | `(-∞, end)` |
| 中间块 | `pk >= start AND NOT (pk = end) AND pk <= end` | `[start, end)` |
| 末块 | `pk >= start` | `[start, +∞)` |

**Step 3：回填 (LOW, HIGH) 的 binlog**

`SnapshotSplitReader.backfill`（[SnapshotSplitReader.java:182-212](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L182-L212)）：

1. `createBackfillBinlogSplit` 构造一个临时 `MySqlBinlogSplit`，`startingOffset = lowWatermark`、`endingOffset = highWatermark`（[L221-230](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L221-L230)）
2. `isBackfillRequired` 判断是否需要回填：`!skipSnapshotBackfill && endingOffset.isAfter(startingOffset)`（[L214-219](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L214-L219)）；不需要回填时直接派发 `BINLOG_END`（[L188-193](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L188-L193)、[L260-271](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L260-L271)）
3. 需要回填时 `createBackfillBinlogReadTask` 构造回填任务（[L232-258](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L232-L258)）：
   - Debezium 配置里把 `table.include.list` 限定为**当前 split 的表**（否则其他表的事件找不到 schema）
   - 关闭心跳（`Heartbeat.HEARTBEAT_INTERVAL = 0`）
   - 用 `startingOffset` 还原 `MySqlOffsetContext` 后执行 `MySqlBinlogSplitReadTask`（[L196-207](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L196-L207)）
4. 有界读取：`MySqlBinlogSplitReadTask.handleEvent` 在每处理完一个事件后检查当前位点是否到达 `endingOffset`；到达即派发 `WatermarkKind.BINLOG_END` 并停止任务（[MySqlBinlogSplitReadTask.java:91-118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlBinlogSplitReadTask.java#L91-L118)）

```java
// MySqlBinlogSplitReadTask.java:99-117（节选）
if (isBoundedRead() && errorHandler.getProducerThrowable() == null) {
    final BinlogOffset currentBinlogOffset =
            RecordUtils.getBinlogPosition(offsetContext.getOffset());
    if (currentBinlogOffset.isAtOrAfter(binlogSplit.getEndingOffset())) {
        // 到达 HIGH（回填结束位点）：发送 BINLOG_END 信号并停止
        signalEventDispatcher.dispatchWatermarkEvent(
                binlogSplit, currentBinlogOffset,
                SignalEventDispatcher.WatermarkKind.BINLOG_END);
        ((StoppableChangeEventSourceContext) context).stopChangeEventSource();
    }
}
```

**Step 4：消费与上报**：`pollSplitRecords → pollWithBuffer` 合并后输出（见 3.4 节）；`MySqlRecordEmitter` 遇到 HIGH 信号只把它写入 `MySqlSnapshotSplitState.highWatermark`，**不会**把任何水位信号下发到下游（[MySqlRecordEmitter.java:84-123](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlRecordEmitter.java#L84-L123)）；split 完成后 Reader 以 `split.getHighWatermark()` 上报完成位点（见 3.7 节）。

#### 3.3.1 LOW 与 HIGH 的精确读取时机

LOW / HIGH 都在**该 split 的快照读取任务内**读取：分配 split 时不读、回填阶段也不读（只把两个位点当区间边界）：

| 位点 | 读取位置 | 读取方式 | 与其它步骤的关系 |
| --- | --- | --- | --- |
| `LOW` | `MySqlSnapshotSplitReadTask.doExecute` 开头（[L156-L164](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L156-L164)） | `DebeziumUtils.currentBinlogOffset(jdbcConnection)`：通过 JDBC 执行 `SHOW MASTER STATUS` / `SHOW BINARY LOG STATUS`（`jdbc.getShowBinaryLogStatement()`），读取 binlog 文件、位点与 GTID 集合（[DebeziumUtils.java:120-140](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/DebeziumUtils.java#L120-L140)） | 在 `createDataEvents`（chunk 的 JDBC 快照查询）之前；读完立即派发 `LOW` 信号 |
| `HIGH` | `createDataEvents` 返回后（[L177-L199](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L177-L199)） | 用同样方式再查一次；若 `scan.incremental.snapshot.backfill.skip=true` 则不查询，直接 `HIGH := LOW`（[L178-L186](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L178-L186)） | 该 split 所有快照行读完并派发之后、回填任务开始之前；读完立即派发 `HIGH` 信号 |

- 两次读取共用快照任务的 `jdbcConnection`；它们只是「读快照前后两个时刻」的数据库日志位点，**不绑定**快照查询自身的 MVCC 读视图，所以需要 `(LOW, HIGH)` 回填来补齐窗口内提交的变更
- 回填结束的 `BINLOG_END` 不是从数据库读的位点，而是 `MySqlBinlogSplitReadTask` 处理事件后检测到 `currentBinlogOffset.isAtOrAfter(endingOffset)` 时派发的信号（[MySqlBinlogSplitReadTask.java:99-117](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlBinlogSplitReadTask.java#L99-L117)）

### 3.4 回填合并：pollWithBuffer 与 upsertBinlog

`SnapshotSplitReader.pollWithBuffer` 负责把队列里的信号与数据流重排、合并成一份「HIGH 时刻确定视图」；`RecordUtils.upsertBinlog` 是其中每条回填 binlog 事件的合并算法。本节先逐行拆解这两个方法，再用两个逐步追踪示例演示 `snapshotRecords` 的演化。

```text
输入: [LOW][snapshot records][HIGH][binlog changes in (LOW, HIGH)][BINLOG_END]
输出: [LOW][normalized READ records（按主键/整行合并）][HIGH]
```

#### 3.4.1 pollWithBuffer 逐行拆解

入口是 `SnapshotSplitReader.pollSplitRecords()`：若 `hasNextElement` 为 true，则按 `isSkipSnapshotBackfill()` 选择 `pollWithoutBuffer` 或 `pollWithBuffer`；否则置 `reachEnd=true` 并返回 null（[SnapshotSplitReader.java:279-295](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L279-L295)）。`pollWithBuffer` 的执行要点：

1. **状态变量**（[L312-321](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L312-L321)）
   - `lowWatermark` / `highWatermark`（`SourceRecord`）：分别保存 LOW 信号与 HIGH 信号本身（其 `sourceOffset` 携带位点）
   - `snapshotRecords: Map<Struct, List<SourceRecord>>`：合并缓冲区（key 为 PK 或整行 value）
   - `reachBinlogStart`：遇到 HIGH 后置 true；`reachBinlogEnd`：遇到 `BINLOG_END` 后置 true 并跳出最外层循环
2. **按 batch 消耗队列**（[L322-325](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L322-L325)）：`queue.poll()` 返回 `List<DataChangeEvent>` 批次，逐条处理；每批开始调用 `checkReadException()` 检查后台快照/回填任务是否抛错
3. **第一条必须是 LOW**（[L327-331](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L327-L331)）：`lowWatermark == null` 时记录首条并 `assertLowWatermark` 校验 `watermark_kind == LOW`（[L394-400](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L394-L400)），随后 `continue`
4. **遇到 HIGH 切换阶段**（[L333-338](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L333-L338)）：记录 `highWatermark`、`reachBinlogStart = true`，`continue`
5. **遇到 BINLOG_END 结束**（[L340-344](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L340-L344)）：仅当 `reachBinlogStart` 为 true 时识别；`break` 跳出内层循环，外层 `while (!reachBinlogEnd)` 同时结束
6. **HIGH 之前——收集快照行**（[L346-356](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L346-L356)）：
   - 有主键（`record.key() != null`）：`snapshotRecords.put((Struct) record.key(), Collections.singletonList(record))`
   - 无主键：`snapshotRecords.computeIfAbsent((Struct) record.value(), key -> new LinkedList<>()).add(record)`，内容相同的多行进入同一个列表
7. **HIGH 之后——回填合并**（[L356-364](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L356-L364)）：每条事件调用 `RecordUtils.upsertBinlog(snapshotRecords, record, splitKeyType, nameAdjuster, splitStart, splitEnd)`；只有 chunk key 落在本 split 区间内的事件才会修改 map
8. **收束输出**（[L367-381](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L367-L381)）：`hasNextElement.set(false)`；构造 `normalizedRecords = [lowWatermark] + formatMessageTimestamp(flatMap(snapshotRecords.values())) + [highWatermark]`；返回只含这一批结果的迭代器

```java
// SnapshotSplitReader.java:346-381（节选）
if (!reachBinlogStart) {
    if (record.key() != null) {
        snapshotRecords.put((Struct) record.key(), Collections.singletonList(record));
    } else {
        snapshotRecords.computeIfAbsent((Struct) record.value(),
                key -> new LinkedList<>()).add(record);
    }
} else {
    RecordUtils.upsertBinlog(snapshotRecords, record,
            currentSnapshotSplit.getSplitKeyType(), nameAdjuster,
            currentSnapshotSplit.getSplitStart(), currentSnapshotSplit.getSplitEnd());
}
// ...
hasNextElement.set(false);
final List<SourceRecord> normalizedRecords = new ArrayList<>();
normalizedRecords.add(lowWatermark);
normalizedRecords.addAll(RecordUtils.formatMessageTimestamp(
        snapshotRecords.values().stream().flatMap(Collection::stream)
                .collect(Collectors.toList())));
normalizedRecords.add(highWatermark);
```

两个容易忽略的语义细节：

- `snapshotRecords` 的 value 是 `List`：有主键表每条 key 固定为 singleton 列表；无主键表用列表保存内容完全相同的多行
- 输出中保留了 LOW / HIGH（供 `MySqlRecordEmitter` 更新 split state），但 emitter 不会把它们下发下游；`BINLOG_END` 不会进入输出

#### 3.4.2 upsertBinlog 逐分支拆解

外层方法 `RecordUtils.upsertBinlog(...)`（[RecordUtils.java:96-172](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L96-L172)）按顺序做四件事：

1. **数据变更校验**：`isDataChangeRecord(binlogRecord)` 且 `value != null`（[L104-107](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L104-L107)）
2. **提取 chunk key 并做区间过滤**（[L107-111](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L107-L111)）：
   - `getStructContainsChunkKey(binlogRecord)`：CREATE/READ 取 AFTER 结构，UPDATE/DELETE 取 BEFORE 结构（[L84-94](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L84-L94)）
   - `SplitKeyUtils.getSplitKey(splitBoundaryType, nameAdjuster, chunkKeyStruct)` 取出单列 chunk key
   - `SplitKeyUtils.splitKeyRangeContains(key, splitStart, splitEnd)` 判断是否落在 `[splitStart, splitEnd)`；不在则整条事件**直接忽略**（例如示例八里 split-0 窗口内 @1500 的 `id=1500`）
3. **按操作类型计算定位 key**（[L112-162](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L112-L162)）：
   - 先求 `hasPrimaryKey = binlogRecord.key() != null`
   - `CREATE`：有主键用 `binlogRecord.key()`；无主键用 `createReadOpValue(AFTER)`；`isDelete=false`
   - `UPDATE`：先算 `structFromAfter = createReadOpValue(AFTER)`；无主键时先调用 `upsertBinlog(..., createReadOpValue(BEFORE), true)` 删除旧行（若 AFTER 的 chunk key 超出当前区间打 warning，仍继续）；再调用 `upsertBinlog(..., hasPrimaryKey ? binlogRecord.key() : structFromAfter, false)` 写入新行
   - `DELETE`：有主键用 `binlogRecord.key()`；无主键用 `createReadOpValue(BEFORE)`；`isDelete=true`
   - `READ`：抛 `IllegalStateException`（binlog 记录不应是 READ 操作）
4. **私有方法 `upsertBinlog(..., keyStruct, isDelete)` 修改 map**（[L174-211](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L174-L211)）：
   - `isDelete=true`：`snapshotRecords.get(keyStruct)` 为空 → 打 error `Deleting a record which is not in its split for tables without primary keys...`（[L181-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L181-L189)）；有主键 → `snapshotRecords.remove(keyStruct)`；无主键 → `snapshotRecords.get(keyStruct).remove(0)`（只删列表第一条）
   - `isDelete=false`：构造新的 `SourceRecord`（topic / offset / keySchema / key / valueSchema 沿用 binlog 记录，value 换成 `createReadOpValue(AFTER)` 的 READ 形态）；有主键 → `snapshotRecords.put(keyStruct, Collections.singletonList(record))`（整行覆盖）；无主键 → 取出或新建 `LinkedList` 后 `add(record)`（追加）

```java
// RecordUtils.java:112-162（节选）
boolean hasPrimaryKey = binlogRecord.key() != null;
Envelope.Operation operation = Envelope.Operation.forCode(
        value.getString(Envelope.FieldName.OPERATION));
switch (operation) {
    case CREATE:
        upsertBinlog(snapshotRecords, binlogRecord,
                hasPrimaryKey ? (Struct) binlogRecord.key()
                        : createReadOpValue(binlogRecord, Envelope.FieldName.AFTER),
                false);
        break;
    case UPDATE:
        Struct structFromAfter = createReadOpValue(binlogRecord, Envelope.FieldName.AFTER);
        if (!hasPrimaryKey) {
            upsertBinlog(snapshotRecords, binlogRecord,
                    createReadOpValue(binlogRecord, Envelope.FieldName.BEFORE), true);
            // AFTER chunk key 超出 split 区间时仅记录 warn，仍继续
        }
        upsertBinlog(snapshotRecords, binlogRecord,
                hasPrimaryKey ? (Struct) binlogRecord.key() : structFromAfter, false);
        break;
    case DELETE:
        upsertBinlog(snapshotRecords, binlogRecord,
                hasPrimaryKey ? (Struct) binlogRecord.key()
                        : createReadOpValue(binlogRecord, Envelope.FieldName.BEFORE),
                true);
        break;
    case READ:
        throw new IllegalStateException("Binlog record shouldn't use READ operation");
}
```

| binlog 操作 | 有主键表 | 无主键表 |
| --- | --- | --- |
| `CREATE` | 以 `binlogRecord.key()` 定位，把 AFTER 转为 READ 形态后覆盖（singleton 列表） | 以 AFTER 值作为 key，追加到列表 |
| `UPDATE` | 以 `binlogRecord.key()` 定位，把 AFTER 转为 READ 形态后覆盖整行 | 先按 BEFORE 定位并删除旧记录（`remove(0)`），再把 AFTER 作为新 key 追加；若 chunk key 被更新到区间外会打 warn 且只能保证 at-least-once（[L136-143](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L136-L143)） |
| `DELETE` | 从 map 中删除该 key | 删除该 key 对应列表的首条记录（记录不存在时打 error 日志，[L181-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L181-L189)） |

两个关键转换：

- **`createReadOpValue`**（[RecordUtils.java:213-221](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L213-L221)）：用 `Envelope.fromSchema(...).read(targetStruct, source, fetchTs)` 把 binlog 的 CREATE/UPDATE/DELETE 记录改写成 `op=READ` 形态，等价于「这条数据是在 HIGH 时刻读到的」，下游看到的是一份一致快照而不是待重放的增量变更：

```java
// RecordUtils.java:213-221
private static Struct createReadOpValue(SourceRecord binlogRecord, String beforeOrAfter) {
    Struct value = (Struct) binlogRecord.value();
    Envelope envelope = Envelope.fromSchema(binlogRecord.valueSchema());
    Struct source = value.getStruct(Envelope.FieldName.SOURCE);
    Struct targetStruct = value.getStruct(beforeOrAfter);
    Instant fetchTs = Instant.ofEpochMilli((Long) source.get(Envelope.FieldName.TIMESTAMP));
    return envelope.read(targetStruct, source, fetchTs); // op=READ，after=目标行
}
```

- **`formatMessageTimestamp`**（[RecordUtils.java:223-254](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L223-L254)）：把合并后所有记录的 `source.ts_ms` 置为 `0L`（表示快照阶段数据）、保留 envelope 的 `ts_ms`（fetch 时间），再用 `envelope.read(updateAfter, source, fetchTs)` 重建记录。`MySqlRecordEmitter` 中快照记录因 `currentMessageTimestamp <= 0` 不会上报 event-time lag（[MySqlRecordEmitter.java:154-177](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlRecordEmitter.java#L154-L177)）

#### 3.4.3 示例一：有主键表的缓冲合并逐步追踪

表 `users(id INT PRIMARY KEY, name VARCHAR(16))`，`split-0` 区间 `[0, 100)`。快照查询返回 3 行：`(1,'a')`、`(2,'b')`、`(3,'c')`。队列依次入队（`R` 表示 READ 形态记录）：

| 序号 | 队列事件 | pollWithBuffer 动作 | `snapshotRecords` 状态（key → value 列表） |
| --- | --- | --- | --- |
| 1 | `LOW(offset=1000)` | 记下 `lowWatermark`，校验通过，continue | `{}` |
| 2 | 快照行 `(1,'a')`（key=1） | `put(1, [R(1,'a')])` | `{1: [a]}` |
| 3 | 快照行 `(2,'b')`（key=2） | `put(2, [R(2,'b')])` | `{1: [a], 2: [b]}` |
| 4 | 快照行 `(3,'c')`（key=3） | `put(3, [R(3,'c')])` | `{1: [a], 2: [b], 3: [c]}` |
| 5 | `HIGH(offset=2000)` | 记下 `highWatermark`，`reachBinlogStart=true` | 不变 |
| 6 | binlog `UPDATE id=2`（before='b', after='b2'） | BEFORE chunk key=2 ∈ `[0,100)`；有主键 → 用 key `binlogRecord.key()=2` 覆盖 | `{1: [a], 2: [b2], 3: [c]}` |
| 7 | binlog `CREATE id=4 name='d'` | AFTER chunk key=4 ∈ 区间；key=4 → 写入 READ 记录 | `{1: [a], 2: [b2], 3: [c], 4: [d]}` |
| 8 | binlog `DELETE id=1`（before='a'） | BEFORE chunk key=1 ∈ 区间；`remove(1)` | `{2: [b2], 3: [c], 4: [d]}` |
| 9 | binlog `UPDATE id=50 ...` | BEFORE chunk key=50 ∉ `[0,100)` → 区间过滤直接忽略 | 不变 |
| 10 | `BINLOG_END` | `reachBinlogEnd=true`，跳出循环 | 不变 |
| 11 | 归一化输出 | `[LOW] + formatMessageTimestamp(flatMap([b2, c, d])) + [HIGH]`，`hasNextElement=false` | — |

最终输出：`[LOW][(2,'b2'), (3,'c'), (4,'d')][HIGH]`，全部为 READ 形态且 `source.ts_ms=0`。可以看到：`id=2` 被回填覆盖、`id=1` 被回填删除、`id=4` 由回填新增、区间外 `id=50` 被忽略。

#### 3.4.4 示例二：无主键表的列表合并与重复行

表 `logs(pid INT NOT NULL, msg VARCHAR(16))` 无主键，chunk key 配置为 `pid`，`split-0` 区间 `[0, 100)`。快照结果包含**两行内容完全相同**的 `(10,'x')` 以及一行 `(20,'y')`。队列与合并过程：

| 序号 | 队列事件 | pollWithBuffer / upsertBinlog 动作 | `snapshotRecords` 状态（value 结构 → 列表） |
| --- | --- | --- | --- |
| 1 | `LOW` | 记录 lowWatermark | `{}` |
| 2 | 快照行 `(10,'x')` 第 1 条 | 无 key → 以 value 为 key 新建列表并 add | `{V(10,x): [A1]}` |
| 3 | 快照行 `(10,'x')` 第 2 条（重复行） | 相同 value key → 追加 | `{V(10,x): [A1, A2]}` |
| 4 | 快照行 `(20,'y')` | 新建列表并 add | `{V(10,x): [A1, A2], V(20,y): [B]}` |
| 5 | `HIGH` | `reachBinlogStart=true` | 不变 |
| 6 | binlog `UPDATE (20,'y') → (20,'z')` | 无主键两段式：① BEFORE key `V(20,y)` 命中 → `remove(0)`，列表变空；② AFTER key `V(20,z)` 新建列表，add READ('z') | `{V(10,x): [A1,A2], V(20,y): [], V(20,z): [C]}` |
| 7 | binlog `DELETE (10,'x')` | BEFORE key `V(10,x)` 命中 → `remove(0)`，仅删第一条 | `{V(10,x): [A2], V(20,y): [], V(20,z): [C]}` |
| 8 | binlog `INSERT (30,'w')` | AFTER key `V(30,w)` 新建列表并 add | `{V(10,x): [A2], V(20,y): [], V(20,z): [C], V(30,w): [D]}` |
| 9 | `BINLOG_END` | 结束循环 | 不变 |
| 10 | 归一化输出 | `flatMap` 时空列表不产出记录 | `[LOW][(10,'x'), (20,'z'), (30,'w')][HIGH]` |

要点：

- 无主键时内容完全相同的多行共享同一个 map key，靠 `List` 保留重数；DELETE 只 `remove(0)` 一条，所以两行 `(10,'x')` 删除一条后仍剩一条
- 无主键 UPDATE 是「先删 BEFORE、再插 AFTER」：旧 key 对应列表变成空列表（仍留在 map 中，`flatMap` 后无输出），新值挂在新的 value key 下
- 若 UPDATE 同时改了 chunk key 且新值移出当前 split 区间，会打 warning 且语义降级（见 3.6.7）

#### 3.4.5 输出归一化与边界细节

- **单次返回**：`hasNextElement.set(false)` 后下一次 `pollSplitRecords` 直接返回 null（[SnapshotSplitReader.java:284-294](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L284-L294)）；该 split 的输出只在队列覆盖完整的 `[LOW ... BINLOG_END]` 序列后返回一次
- **信号的下游处理**：LOW / HIGH 被放入 `normalizedRecords` 交给 `MySqlRecordEmitter`；emitter 对 LOW 不做处理，对 HIGH 写入 `MySqlSnapshotSplitState.highWatermark`，两者都不触发反序列化、不下发（[MySqlRecordEmitter.java:84-123](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlRecordEmitter.java#L84-L123)）；`BINLOG_END` 不进入标准化输出
- **backfill.skip 路径**：`pollWithoutBuffer`（[SnapshotSplitReader.java:297-310](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L297-L310)）不做 map 合并、也不调用 `formatMessageTimestamp`，直接返回 `[LOW ... HIGH]` 序列直到遇到 `BINLOG_END`；语义降级为 at-least-once（见 3.6.6）
- **删除不存在的记录**：无主键表 `DELETE` 在 map 中找不到 key 时打 error 日志但不抛错（[RecordUtils.java:181-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L181-L189)），常见于无主键表 chunk key 在窗口内被修改（见 3.6.7）
- **读取异常**：每批前调用 `checkReadException()`；后台快照/回填任务产生的 `readException` 会以 `FlinkRuntimeException("Read split ... error due to ...")` 在 `pollSplitRecords` 抛出（[SnapshotSplitReader.java:384-392](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L384-L392)）
- **内存特征**：`snapshotRecords` 同时保存 HIGH 前的快照行与 `(LOW, HIGH)` 窗口的合并结果，chunk size 与并发窗口长度共同决定其峰值大小

#### 3.4.6 回填合并的内存边界：会不会 OOM？

结论：设计上不会随事件数无限增长——`snapshotRecords` 是**单个 split、单次 `pollWithBuffer` 调用内**的局部缓冲，队列也是有界的；但超大 chunk、宽行/大字段、超长快照窗口内的高频写入、高并行度叠加仍可能撑大内存。

**1）缓冲的生命周期是单 split**

- `snapshotRecords` 是 `pollWithBuffer` 的局部 `HashMap`（[L321](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L321)），只在 `[LOW … BINLOG_END]` 序列期间存活，方法返回后即可被 GC
- `hasNextElement=false` 后 `pollSplitRecords` 返回 null；一个 subtask 同一时刻只处理一个 split（`MySqlSplitReader.currentReader` 单实例，[MySqlSplitReader.java:102-171](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlSplitReader.java#L102-L171)）；快照/回填任务也在 `SnapshotSplitReader` 的单线程 executor 中顺序执行（[L120](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L120)）
- 数据行**不进入 checkpoint 状态**（状态只含 split 元数据/offset/HIGH 水位）；进程崩溃时内存 map 丢弃、该 split 重做

**2）队列有界并带背压**

- `StatefulTaskContext` 的快照队列：`maxQueueSize = splitSize + DEFAULT_BINLOG_QUEUE_SIZE_IN_SNAPSHOT_SCAN`（后者为 1024）（[StatefulTaskContext.java:81](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/context/StatefulTaskContext.java#L81)、[L164-L173](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/context/StatefulTaskContext.java#L164-L173)）
- 队列满时 `queue.enqueue` 阻塞生产者（快照/回填任务），消费后继续 → 不会把整个回填窗口的事件无限堆在内存里；`maxQueueSizeInBytes` 可通过 Debezium 属性限制字节数（默认通常不按字节限制，但有上面的条数上限）

**3）map 大小取决于「每个 key 的最终一行」，不是事件条数**

- **有主键表**（key=PK）：HIGH 前每个快照行一条；回填阶段 CREATE 新增/覆盖、UPDATE 覆盖原单元素列表（不增长）、DELETE `remove(key)`（减少）；同一行更新 1 万次仍只有 1 项。大小 ≈ chunk 范围内 HIGH 时刻存活行数（默认 chunk size 8096 行，[MySqlSourceOptions.java:103-106](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L103-L106) + 窗口内新插入且未删的行 − 删除的行）
- **无主键表**（key=整行 value）：内容相同的行存入同一列表；UPDATE 先删除旧 value 的列表首条、再以新 value 追加；DELETE `remove(0)` 后**不会删除 map key**（[RecordUtils.java:174-211](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L174-L211)、[L181-L189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L181-L189)）→ 高频 UPDATE 会累积大量「空列表的旧 value key」，map 大小随窗口内出现过的历史 value 数增长（这是最容易踩的内存增长点，但依然受 `(LOW, HIGH)` 窗口时长与更新频率限制，split 结束即释放）

**4）可能 OOM 的场景**

- 调大 `scan.incremental.snapshot.chunk.size`：单 split 行数上限变大，map 与队列容量同步变大；宽表/BLOB/TEXT 整行不裁剪，每条 `SourceRecord` 含完整行数据
- 快照窗口过长 + 写入风暴：`(LOW, HIGH)` 内新插入的行（无主键表还有历史 value）变多
- 高并行度：总内存 ≈ `parallelism × 单个 split 峰值`（每个 subtask 各自持有一个当前 split 的缓冲）
- 无主键表高频更新：上述空列表 key 累积
- 单行极大：即使队列条数受限（`splitSize + 1024`），大字段仍可能让队列/缓冲占用很高

**5）调优与防护**

- 调小 `scan.incremental.snapshot.chunk.size`（按需同时调小 `chunk-meta.group.size`），降低单 split 峰值；代价是 split 数/元数据变多
- 宽表/大字段：降低 chunk size 与 source 并行度，或增大 TaskManager 内存；`max.queue.size.in.bytes` 可限制队列字节数
- 无主键表尽量加主键，或选择不可变、带索引的 chunk key；下游按主键幂等
- `scan.incremental.close-idle-reader.enabled=true`：快照结束后及时关闭空闲 reader；`scan.incremental.snapshot.metadata.release.enabled=true`：进入 binlog 阶段后释放 coordinator 的快照元数据（`FinishedSnapshotSplitInfo` 列表按 chunk 数计，属另一处内存，不是行数据，[MySqlHybridSplitAssigner.java:227-254](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L227-L254)）
- `scan.incremental.snapshot.backfill.skip=true` 会走 `pollWithoutBuffer`、不构建 map，峰值内存更低，但语义降级为 at-least-once（仅在对语义无要求时考虑）
- 监控：关注快照阶段 TaskManager 内存/GC、split 数量与 `numSnapshotSplitsRemaining` 等指标，提前评估热点大表的 chunk 大小与写入速率

#### 3.4.7 无主键表大字段：key 判等方式与 OOM 风险

无主键表的 map key 是整条 `SourceRecord.value()` 的 Kafka Connect `Struct`（Debezium envelope）。这带来两个问题：大字段（TEXT/LONGTEXT/CLOB、BLOB）如何判等，以及是否更容易 OOM。

**1）大字段怎么判断是否相同**

Kafka Connect `Struct` 的 `equals` / `hashCode` 实现是「schema 相同 + 全部字段值深比较/深哈希」：

```java
// org.apache.kafka.connect.data.Struct（实现要点）
public boolean equals(Object obj) {
    // Objects.equals(schema, that.schema)
    //     && Arrays.deepEquals(values, that.values)
}
public int hashCode() {
    // Objects.hash(schema, Arrays.deepHashCode(values))
}
```

- **按内容深比较，不是按引用，也不是抽样/截断**：`values` 是 envelope 的全部字段数组，`Arrays.deepEquals` 递归比较嵌套 `Struct`（`before`/`after` 行数据、`source` 元数据）以及 `op`/`ts_ms` 等；TEXT/CLOB（`String`）走 `String.equals` 逐字符比较完整内容，BLOB（`byte[]`）走 `Arrays.equals` 逐字节比较
- **每次 `get/put/remove` 都要先算 `hashCode`**：`Arrays.deepHashCode` 遍历全部字段；`String.hashCode` 首次计算后缓存在该 String 对象上，`byte[]` 每次重算；命中同 bucket 后还要做完整 `equals` → 单次 map 操作复杂度为 `O(行大小)`，大字段会显著放大 CPU 开销
- 只要任一列（含大字段）或 envelope 元数据字段不同，就判定为不同 key；只有整个 value `Struct` 完全相等才会落到同一个 key/列表
- 注意 key 不是「仅业务列」：回填时定位旧行用的是 `createReadOpValue(BEFORE/AFTER)` 生成的 READ envelope，与快照行 value 是否命中取决于整个 `Struct` 深比较；若元数据字段（如 `source`/`ts_ms`）或任一列值不同就查不到旧 key（会打 `Deleting a record which is not in its split...` error，旧 key 仍留在 map 中并另增新 key）

**2）大字段下的内存风险**

无主键表把整行 value 作为 map key 会放大内存：

- **key 持有整行数据**：map 的 key 本身是包含大字段的 `Struct`；无主键 UPDATE 先删旧 value 列表项，但旧 key（空列表）**不会从 map 移除**（[RecordUtils.java:181-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L181-L189)）→ 窗口内每次更新产生一个旧 key，保留完整大字段对象直到 split 结束；高频更新大字段的表，内存 ≈ 历史版本数 × 单行大小，比有主键表（key 只有 PK）高得多
- **chunk size 按行数而非字节数**：默认 8096 行；若每行 TEXT/CLOB 达 KB/MB 级，单个 split 的 `snapshotRecords` 与队列（`splitSize + 1024` 条）都可能达到 GB 级；`HashMap` 扩容与 `hashCode` 重算还会短时叠加内存
- **内容相同的多行也不省内存**：重复行放在同一 key 的列表里，但列表里每条 `SourceRecord` 各自携带一份完整行数据
- **快照与 binlog 两侧都生效**：DML 的 before/after 镜像包含完整大字段，回填窗口内的事件先进入 `ChangeEventQueue` 再进入 map；即使 `backfill.skip=true` 不建 map，`pollWithoutBuffer` 返回的快照记录与队列同样持有完整大字段，chunk 过大时依然可能 OOM

**3）建议**

- 无主键表尽量补主键；确需无主键时避免把大字段表作为高频更新目标
- 对大字段表显著调小 `scan.incremental.snapshot.chunk.size`（按「单行最大字节数 × chunk size × 并行度」估算），必要时降低 source 并行度或增大 TaskManager 内存
- 配置 `max.queue.size.in.bytes` 限制队列字节数，让队列以背压而不是内存增长来应对大记录
- 监控 GC/内存与 split 指标；对极宽行优先考虑同步时裁剪列或使用专门的同步方案（CDC 按整行捕获）

### 3.5 增量阶段过滤：shouldEmit

快照结束后，全局 binlog split 由 `MySqlHybridSplitAssigner.createBinlogSplit` 构造（[MySqlHybridSplitAssigner.java:314-365](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L314-L365)）：

- 为每个已完成的快照 split 生成 `FinishedSnapshotSplitInfo(tableId, splitId, splitStart, splitEnd, highWatermark)`（[FinishedSnapshotSplitInfo.java:37-79](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/FinishedSnapshotSplitInfo.java#L37-L79)、[MySqlHybridSplitAssigner.java:328-345](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L328-L345)）
- `startingOffset` 取所有 high watermark 的**最小值**（[L326-336](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L326-L336)）
- `endingOffset` 普通模式为 `ofNonStopping()`，snapshot-only 模式为 high watermark 的**最大值**（[L347-353](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L347-L353)）
- `MySqlBinlogSplit` 持有 `startingOffset`、`endingOffset`、`finishedSnapshotSplitInfos` 等字段（[MySqlBinlogSplit.java:40-52](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlBinlogSplit.java#L40-L52)）

`BinlogSplitReader.submitSplit` 会先调用 `configureFilter` 建立过滤索引（[BinlogSplitReader.java:122-124](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L122-L124)）：

- 按表聚合 `FinishedSnapshotSplitInfo` 并**按 splitStart 排序**（供二分查找，[BinlogSplitReader.java:365-398](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L365-L398)）
- 记录每表最大的 high watermark（`maxSplitHighWatermarkMap`）；纯 stream 模式（无已完成快照 split）时直接把表的起始位点作为该表位点

`shouldEmit` 决定一条 binlog split 事件是否下发（[BinlogSplitReader.java:283-344](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L283-L344)）：

```java
// BinlogSplitReader.java:298-333（节选）
private boolean shouldEmit(SourceRecord sourceRecord) {
    if (RecordUtils.isDataChangeRecord(sourceRecord)) {
        TableId tableId = RecordUtils.getTableId(sourceRecord);
        if (pureBinlogPhaseTables.contains(tableId)) {
            return true; // 已进入纯 binlog 阶段
        }
        BinlogOffset position = RecordUtils.getBinlogPosition(sourceRecord);
        if (hasEnterPureBinlogPhase(tableId, position)) {
            return true; // 位点已超过该表最大 high watermark，切换并放行
        }
        if (finishedSplitsInfo.containsKey(tableId)) {
            if (isBackfillSkipped) {
                return true; // 跳过回填时不做过滤（at-least-once）
            }
            RowType splitKeyType = ...;
            Struct target = RecordUtils.getStructContainsChunkKey(sourceRecord);
            Object[] chunkKey = SplitKeyUtils.getSplitKey(
                    splitKeyType, statefulTaskContext.getSchemaNameAdjuster(), target);
            FinishedSnapshotSplitInfo matchedSplit =
                    SplitKeyUtils.findSplitByKeyBinary(finishedSplitsInfo.get(tableId), chunkKey);
            // 关键判定：事件属于该 split 区间，且位点在其 high watermark 之后
            return matchedSplit != null && position.isAfter(matchedSplit.getHighWatermark());
        }
        return false;
    } else if (RecordUtils.isSchemaChangeEvent(sourceRecord)) {
        // 仅下发捕获表的 table change，跳过 CREATE/DROP DATABASE 等
        ...
    }
    return true;
}
```

过滤决策流程：

```mermaid
flowchart TD
    A["BinlogSplitReader 收到事件"] --> B{"是否数据变更?"}
    B -- "否" --> B1{"是否 schema change?"}
    B1 -- "否" --> EMIT["下发"]
    B1 -- "是" --> B2{"是捕获表的 table change?"}
    B2 -- "是" --> EMIT
    B2 -- "否" --> DROP["丢弃"]
    B -- "是" --> C{"表已在纯 binlog 阶段<br/>或位点超过该表最大 HW?"}
    C -- "是" --> EMIT
    C -- "否" --> D{"表有已完成快照 split?"}
    D -- "否" --> DROP
    D -- "是" --> E{"backfill.skip=true?"}
    E -- "是" --> EMIT
    E -- "否" --> F["提取 chunk key<br/>findSplitByKeyBinary 二分定位 split"]
    F --> G{"matchedSplit != null<br/>且 position > highWatermark?"}
    G -- "是" --> EMIT
    G -- "否" --> DROP
```

`hasEnterPureBinlogPhase` 与 `configureFilter`（[BinlogSplitReader.java:346-398](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L346-L398)）：

- 当事件位点超过该表的最大 high watermark 后，表加入 `pureBinlogPhaseTables`，后续该表事件直接放行
- 未开启 `scan.newly-added-table.enabled` 时，位点表里不存在的新表（运行中新增的分表）也会走 `capturedTableFilter` 直接放行
- 开启前必须把 `finishedSplitsInfo` 中各表列表按 `splitStart` 升序排序，二分查找才正确（[SplitKeyUtils.java:89-113](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/SplitKeyUtils.java#L89-L113)）

**`SplitKeyUtils` 的区间与查找**（[SplitKeyUtils.java:32-246](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/SplitKeyUtils.java#L32-L246)）：

- `splitKeyRangeContains`（[L35-38](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/SplitKeyUtils.java#L35-L38)）与 `compareKeyWithRange`（[L197-226](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/SplitKeyUtils.java#L197-L226)）使用半开区间 `[splitStart, splitEnd)`；`splitStart=null` 视为 `-∞`，`splitEnd=null` 视为 `+∞`
- `getSplitKey` 当前只取 split key 的第一个字段（单列 chunk key，[L68-73](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/SplitKeyUtils.java#L68-L73)）
- `findSplitByKeyBinary`（[L129-184](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/SplitKeyUtils.java#L129-L184)）对自增主键这类追加重负载先检查首/尾 split，再对中间做二分查找；每个 split 的区间互不重叠且覆盖全表，因此每个 key 最多命中一个 split

**为什么按「每个 split 自己的 high watermark」过滤**：不同 split 并行完成，HIGH 各不相同。假设 split-0（区间 `[0,1000)`）在 2000 完成，split-1（区间 `[1000,2000)`）在 2100 完成：

| 事件 | 定位到的 split | 该 split 的 HIGH | `pos.isAfter(HW)` | 结果 |
| --- | --- | --- | --- | --- |
| `id=10` @1500 | split-0 | 2000 | false | 丢弃（已在 split-0 回填中合并） |
| `id=1500` @1800 | split-1 | 2100 | false | 丢弃（已在 split-1 回填中合并） |
| `id=10` @2050 | split-0 | 2000 | true | 下发（发生在 split-0 快照完成后，未回填） |
| 任意 @2150 | 进入纯 binlog 阶段 | — | — | 下发 |

### 3.6 典型场景示例集

下面用同一张表 `orders(id INT PRIMARY KEY, amount INT)` 与两块快照 split 搭建多个具体场景：

- `split-0`：`id ∈ [0, 1000)`
- `split-1`：`id ∈ [1000, 2000)`

为便于阅读，binlog 位点用递增整数简化表示（真实值形如 `mysql-bin.000003:1500`）。除非特别说明，回填默认开启。一个贯穿所有示例的关键前提：**全局 binlog split 从所有已完成 split 的 high watermark 最小值开始读取，小于该起点的位点根本不会被 binlog split 读到**；`shouldEmit` 的 per-split 过滤主要作用于「已达到全局起点、但尚未达到某个较慢 split 的 HIGH」的事件。

#### 3.6.1 示例一：并发 UPDATE（快照窗口内）

初始行 `id=10 amount=100`。split-0 在快照扫描期间遭遇并发更新：

```mermaid
sequenceDiagram
    participant R as SnapshotSplitReader (split-0)
    participant DB as MySQL
    participant Q as ChangeEventQueue
    R->>DB: 读取当前 binlog 位点（LOW = 1000）
    R->>Q: LOW 信号(split-0, offset=1000)
    R->>DB: SELECT * FROM orders WHERE id >= 0 AND id < 1000
    DB-->>R: 快照行（id=10 amount=100）
    DB->>DB: 并发事务 UPDATE id=10 SET amount=200（位点 1500）
    R->>DB: 读取当前 binlog 位点（HIGH = 2000）
    R->>Q: HIGH 信号(split-0, offset=2000)
    R->>DB: 回填任务读取 (1000, 2000) 的 binlog
    DB-->>R: UPDATE id=10 (before=100, after=200)
    R->>R: upsertBinlog：键 id=10 在区间内，用 AFTER 的 READ 形态覆盖
    R->>Q: BINLOG_END
    R->>Q: 输出 [LOW][id=10 amount=200 等快照 READ 行][HIGH]
```

| 环节 | 内容 |
| --- | --- |
| 快照输出 | `[LOW][id=10 amount=200][HIGH]`，等价于 HIGH 时刻的一致视图 |
| 完成上报 | split-0 上报 `highWatermark = 2000` |
| 全局 binlog split | 若 split-1 的 HIGH ≥ 2000，则从 2000 起读；位点 1500 小于起点不会被读到（已由回填消化，无重复） |
| 若快照查询恰好已看到 200 | 回填仍用 AFTER 的 READ 值覆盖为 200，结果不变且仍只有一行（覆盖式合并是幂等的） |

#### 3.6.2 示例二：并发 INSERT 与 DELETE（快照窗口内）

split-0 窗口 `LOW=1000, HIGH=2000`。快照查询返回 `id=10 amount=10` 与 `id=20 amount=20`。窗口内依次发生：

| 位点 | 操作 | 区间判断用的 chunk key | 是否落在 `[0, 1000)` |
| --- | --- | --- | --- |
| 1200 | `INSERT id=30 amount=30` | CREATE 取 AFTER：`30` | 是 |
| 1400 | `DELETE id=20` | DELETE 取 BEFORE：`20` | 是 |
| 1600 | `INSERT id=2500 amount=99` | CREATE 取 AFTER：`2500` | 否（属于 split-1） |

> `RecordUtils.getStructContainsChunkKey` 的规则：CREATE/READ 取 AFTER 结构，UPDATE/DELETE 取 BEFORE 结构来提取 chunk key（[RecordUtils.java:84-94](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L84-L94)）。

`pollWithBuffer` 的合并过程：

1. HIGH 之前：`snapshotRecords = { id=10 -> amount=10, id=20 -> amount=20 }`
2. `@1200 CREATE id=30`：区间内 → 以 AFTER 生成 READ 记录写入 `snapshotRecords[id=30]`（快照中新增一行）
3. `@1400 DELETE id=20`：区间内 → 从 `snapshotRecords` 移除键 `20`（快照中删除该行）
4. `@1600 CREATE id=2500`：不在 `[0, 1000)` → 忽略，留给 split-1 的回填/过滤
5. 归一化输出：`[LOW][id=10, id=30][HIGH]`（id=20 已删除、id=2500 不属于本 split）

后续 binlog split 从 min HIGH（此处为 2000）起读：位点 1200、1400 小于起点不会被读到；即使因全局起点更小而进入读取，`shouldEmit` 也会因命中 split-0 且 `position ≤ HIGH(2000)` 而丢弃。延伸：若窗口内还有 `@1700 INSERT id=40`、`@1800 DELETE id=40`，合并时先加后删，最终快照中没有 id=40。

#### 3.6.3 示例三：HIGH 之后的变更

沿用 split-0 `HIGH=2000`（假设 split-1 `HIGH=2100`，全局 binlog split 从 2000 起读）。在 HIGH 之后发生：

| 位点 | 操作 | `shouldEmit` 判定 | 结果 |
| --- | --- | --- | --- |
| 2050 | `UPDATE id=10 amount=300` | 命中 split-0（`[0,1000)`），`2050 > HIGH(2000)` | 下发 |
| 2060 | `DELETE id=30` | 命中 split-0，`2060 > 2000` | 下发 |
| 2150 | `INSERT id=40` | 命中 split-0；位点已超过该表最大 HIGH（2100）进入纯 binlog 阶段 | 下发 |

下游先得到 split-0 的 HIGH 时刻快照（`id=10 amount=200`），随后按位点顺序应用 UPDATE（`amount -> 300`）、DELETE、INSERT，快照与增量拼接成最终一致结果。

#### 3.6.4 示例四：多 split 完成时间不同

split-0 `[0,1000)` 很快完成：`LOW=1000, HIGH=2000`；split-1 `[1000,2000)` 较慢：`LOW=1200, HIGH=2500`。全局 binlog split 从 `min(2000, 2500) = 2000` 起读：

| 事件 | 所属区间 | 是否已被对应 split 回填 | binlog split 读取与判定 | 结果 |
| --- | --- | --- | --- | --- |
| 位点 2200，id=150 | split-0 | 否（2200 > split-0 HIGH 2000） | 读到；命中 split-0；`2200 > 2000` | 下发 |
| 位点 2200，id=1500 | split-1 | 是（`1200 < 2200 < 2500`） | 读到；命中 split-1；`2200 ≤ 2500` | 丢弃（避免重复） |
| 位点 2600，id=1500 | split-1 | 否 | 读到；命中 split-1；`2600 > 2500`，且已进入纯 binlog 阶段 | 下发 |

> 位点 1700 的 `id=1500` 变更落在 split-1 回填窗口内，但低于全局起点 2000，binlog split 不会读到，因此无需 `shouldEmit` 过滤。这个例子说明了「为什么要按每个 split 自己的 HIGH 过滤，而不是只用全局最小 HIGH」——窗口 `[minHIGH, maxHIGH)` 内的事件需要按 split 归属分别判断。

#### 3.6.5 示例五：区间边界与 key 归属

chunk 区间是**左闭右开** `[splitStart, splitEnd)`，三块并排如下：

| split | 源码 SQL 条件（单列 chunk key） | 等价区间 | `id=1000` 是否属于 |
| --- | --- | --- | --- |
| split-0 `[null, 1000)` | `id <= 1000 AND NOT (id = 1000)` | `id < 1000` | 否 |
| split-1 `[1000, 2000)` | `id >= 1000 AND NOT (id = 2000) AND id <= 2000` | `1000 <= id < 2000` | 是 |
| split-2 `[2000, null)` | `id >= 2000` | `id >= 2000` | 否 |

（SQL 生成与参数绑定见 [StatementUtils.java:165-193](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L165-L193)、[L211-245](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L211-L245)；区间比较见 `SplitKeyUtils.compareKeyWithRange`，[SplitKeyUtils.java:197-226](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/SplitKeyUtils.java#L197-L226)。）

因此快照查询、`upsertBinlog` 的 chunk key 区间判断、`shouldEmit` 的二分定位对边界 key 的归属完全一致：`id=1000` 的快照行、回填变更与增量过滤全部由 split-1 处理；split-0 的 `upsertBinlog` 遇到 `id=1000` 会因 `1000 ∉ [null, 1000)` 直接忽略。

#### 3.6.6 示例六：backfill.skip=true 的重复

`scan.incremental.snapshot.backfill.skip=true` 时，`HIGH` 直接等于 `LOW`，且不执行回填（[MySqlSnapshotSplitReadTask.java:177-199](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L177-L199)、[SnapshotSplitReader.java:214-219](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L214-L219)）：

| 时刻 | 事件 |
| --- | --- |
| T1 | split-0 记录 `LOW = 1000` |
| T2 | 事务 `UPDATE id=10 SET amount=200` 提交，binlog 位点 1200 |
| T3 | 快照查询开始，读到 `id=10 amount=200`（该提交对查询可见） |
| T4 | 快照查询结束；因 skip=true，`HIGH := LOW = 1000`，不启动回填；输出 `[LOW][id=10 amount=200][HIGH]` 并上报 HIGH=1000 |
| T5 | 全局 binlog split 从 min HIGH=1000 起读，读到位点 1200 的 UPDATE；`shouldEmit` 中 `isBackfillSkipped=true` 直接返回 `true`（[BinlogSplitReader.java:311-314](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L311-L314)）→ 再次下发该 UPDATE |

下游已经在快照中收到 `amount=200`，随后又收到同一条 UPDATE 事件，形成重复应用/重放——这正是该选项只保证 at-least-once 的原因。关闭 skip 时，同样场景下 `HIGH=2000`：`UPDATE@1200` 会被回填合并进快照（输出仍是 200），并在后续 binlog split 中被 HIGH 过滤，不会重复。

#### 3.6.7 示例七：无主键表（chunk key 列不变 vs 被更新）

**前置条件与限制**：无主键表必须显式配置 `scan.incremental.snapshot.chunk.key-column` 指定一个非空列作为 chunk key，否则切分阶段直接抛 `ValidationException`：`Table '...' has no primary key. To use incremental snapshot, please set 'scan.incremental.snapshot.chunk.key-column' for this table.`（[ChunkUtils.java:65-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/ChunkUtils.java#L65-L97)；选项定义见 [MySqlSourceOptions.java:262-269](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L262-L269)）。官方文档给出的结论：**不更新指定的 chunk key 列 → exactly-once；更新了该列 → at-least-once**（可在下游指定主键并做幂等写入纠正，[mysql-cdc.md:891-900](../docs/content/docs/connectors/flink-sources/mysql-cdc.md#L891-L900)）。

示例表（无主键；文档建议尽量选带索引的列作 chunk key）：

```sql
CREATE TABLE logs (
  pid INT NOT NULL,
  msg VARCHAR(32),
  KEY idx_pid (pid)
);
```

配置 `scan.incremental.snapshot.chunk.key-column = pid`，分两块：`split-0` 覆盖 `[0, 100)`，`split-1` 覆盖 `[100, 200)`。

**无主键时合并路径的变化**：`binlogRecord.key()` 为 null，`upsertBinlog` 走 `hasPrimaryKey=false` 分支（[RecordUtils.java:112-162](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L112-L162)）；快照行在 `pollWithBuffer` 中以**整行 value** 作为 map key、用列表保存多行（[SnapshotSplitReader.java:346-355](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L346-L355)）：

| binlog 操作 | 无主键处理（[RecordUtils.java:174-211](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L174-L211)） | 区间判断取的 chunk key |
| --- | --- | --- |
| CREATE | 以 AFTER 生成 READ 形态的 key，把新行加入列表 | AFTER 的 `pid`（[RecordUtils.java:84-94](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L84-L94)） |
| UPDATE | 先按 BEFORE 定位删除旧行，再按 AFTER 定位追加新行 | BEFORE 的 `pid` |
| DELETE | 按 BEFORE 定位，删除列表中第一条匹配记录（列表为空时打 error 日志，[L181-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L181-L189)） | BEFORE 的 `pid` |

**场景 A：窗口内没有更新 chunk key 列（exactly-once）**

split-0：`LOW=1000, HIGH=2000`，快照查到 `(pid=10, msg='a')` 与 `(pid=20, msg='b')`。窗口内：

| 位点 | 操作 | 无主键合并动作 | 快照结果变化 |
| --- | --- | --- | --- |
| 1200 | UPDATE `(20,'b') -> (20,'b2')`（仅改 msg） | BEFORE `(20,'b')` 删除旧行，AFTER `(20,'b2')` 追加新行 | `(20,'b')` 变成 `(20,'b2')` |
| 1300 | INSERT `(30,'c')` | AFTER 作为 key，追加新行 | 新增 `(30,'c')` |
| 1400 | DELETE `(10,'a')` | BEFORE 定位并删除列表首条 | 移除 `(10,'a')` |

输出：`[LOW][(20,'b2'), (30,'c')][HIGH]`，上报 `HIGH=2000`。这三个变更的位点都不超过 split-0 的 HIGH=2000；即便因其他 split 完成得更早而使全局 binlog split 起点更小、读到了它们，`shouldEmit` 也会命中 split-0 且因位点未超过 HIGH 而丢弃，不会重复。由于 `pid` 未变，每一行始终留在同一个 split 的区间内，回填与过滤都能按 pid 正确归属 → 结果与有主键表相同，exactly-once。

**场景 B：窗口内更新了 chunk key 列 pid（at-least-once）**

split-0 窗口内发生：`UPDATE logs SET pid = 120 WHERE pid = 20 AND msg = 'b'`（位点 1500，BEFORE `(20,'b')`、AFTER `(120,'b')`）：

1. 区间判断取 **BEFORE** 的 `pid=20 ∈ [0,100)` → 事件进入合并
2. 无主键分支先按 BEFORE 删除旧行 `(20,'b')`
3. 检查 AFTER 的 chunk key：`pid=120 ∉ [0,100)` → 打 warning：`The updated chunk key is out of the split range. Cannot provide exactly-once semantics.`（[RecordUtils.java:136-143](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L136-L143)）
4. 代码**仍会**把 AFTER 的 `(120,'b')` 写入 split-0 的快照结果（split-0 输出了一份 `pid=120` 的行）
5. 与此同时 split-1 `[100,200)` 的快照/回填也可能包含该行（例如 split-1 的快照查询在更新提交后执行、读到了 `pid=120`）→ 同一行可能由 split-0 与 split-1 各输出一次 → **重复**；且两个 split 的产出顺序不可控，pid 的旧/新值还可能出现竞争

这正是「更新了指定列时只保证 at-least-once」的由来；解决办法是按官方文档建议在下游指定主键并做幂等写入，或尽量为表定义主键。

**补充：有主键但把非主键列当 chunk key 的风险**

官方 Warning 给出了跨 split 不一致示例：表主键 `id`，chunk key 选 `pid`（非主键），`split-0: 1 < pid <= 3`、`split-1: 3 < pid <= 5`；并发把 `id=0` 的 `pid` 从 2 改为 4（更新处于两个 split 的水位窗口内），结果 split-0 输出 `[id=0, pid=2]`、split-1 输出 `[id=0, pid=4]`；由于处理顺序无法保证，最终 `pid` 可能是 2 或 4（[mysql-cdc.md:902-924](../docs/content/docs/connectors/flink-sources/mysql-cdc.md#L902-L924)）。因此 chunk key 应优先选主键，或选不可变、非空、带索引的列。

#### 3.6.8 示例八：稍复杂的正常流程（多 split、多事务、混合 DML）

场景：有主键表 `orders(id INT PRIMARY KEY, amount INT, status VARCHAR(8))`，默认配置（`backfill.skip=false`），三块等值快照 split：

- `split-0`：`[0, 1000)`
- `split-1`：`[1000, 2000)`
- `split-2`：`[2000, 3000)`

初始数据：`id=10(100,'new')`、`id=20(200,'new')`、`id=1500(1500,'new')`、`id=2500(2500,'new')`。三个 split 的快照窗口存在重叠（位点为示意值）：

| split | LOW | HIGH | 快照初始读到 |
| --- | --- | --- | --- |
| split-0 | 1000 | 1600 | `id=10(100)`、`id=20(200)` |
| split-1 | 1100 | 2000 | `id=1500(1500)` |
| split-2 | 1800 | 2200 | `id=2500(2500)` |

期间 binlog 依次发生：

| 位点 | 事务操作 | 所属 chunk 区间 |
| --- | --- | --- |
| 1200 | UPDATE id=10 SET amount=150, status='paid' | split-0 |
| 1300 | INSERT id=30(300,'new') | split-0 |
| 1400 | DELETE id=20 | split-0 |
| 1500 | UPDATE id=1500 SET amount=1600 | split-1 |
| 1700 | INSERT id=1505(1700,'new') | split-1 |
| 1800 | UPDATE id=1505 SET amount=1750 | split-1 |
| 1900 | DELETE id=1505 | split-1 |
| 1950 | UPDATE id=1500 SET amount=1700 | split-1 |
| 2050 | UPDATE id=2500 SET amount=2550 | split-2 |
| 2100 | UPDATE id=10 SET amount=999 | split-0 |
| 2100 | UPDATE id=1500 SET amount=1800 | split-1 |
| 2150 | INSERT id=2000(2000,'new') | split-2（边界 id=2000 属于 `[2000,3000)`） |
| 2300 | INSERT id=40(400,'new') | split-0 |
| 2310 | DELETE id=1500 | split-1 |

**第一步：各 split 回填自己的窗口**

- **split-0** 回填 `(1000, 1600)`：应用 @1200、@1300、@1400；@1500 的 `UPDATE id=1500` 因 key 不在 `[0,1000)` 被忽略
  - 输出 `{id=10(150,'paid'), id=30(300,'new')}`，上报 HIGH=1600
- **split-1** 回填 `(1100, 2000)`：依次应用 @1500、@1700、@1800、@1900、@1950
  - `id=1505` 在窗口内先 INSERT、再 UPDATE、再 DELETE，合并后**不出现**
  - `id=1500` 经 @1500(1600)、@1950(1700) 两次覆盖 → 最终 `id=1500(1700,'new')`
  - 输出 `{id=1500(1700,'new')}`，上报 HIGH=2000
- **split-2** 回填 `(1800, 2200)`：@2050 将 `id=2500` 改为 2550；@2150 插入 `id=2000`；窗口内的 @2100 事件属于其他 key 区间，被区间判断忽略
  - 输出 `{id=2000(2000,'new'), id=2500(2550,'new')}`，上报 HIGH=2200

**第二步：全局 binlog split 从最小 HIGH=1600 起读并做 per-split 过滤**

| 位点 | 事件 | 命中 split | 该 split HIGH | 判定 | 结果 |
| --- | --- | --- | --- | --- | --- |
| 1700 / 1800 / 1900 | id=1505 增改删 | split-1 | 2000 | pos ≤ 2000 | 丢弃（已在 split-1 回填） |
| 1950 | UPDATE id=1500 | split-1 | 2000 | 1950 ≤ 2000 | 丢弃 |
| 2050 | UPDATE id=2500 | split-2 | 2200 | 2050 ≤ 2200 | 丢弃（已在 split-2 回填） |
| 2100 | UPDATE id=10 | split-0 | 1600 | 2100 > 1600 | **下发** |
| 2100 | UPDATE id=1500 | split-1 | 2000 | 2100 > 2000 | **下发** |
| 2150 | INSERT id=2000 | split-2 | 2200 | 2150 ≤ 2200 | 丢弃（已在 split-2 回填） |
| 2300 | INSERT id=40 | split-0 | 1600 | 2300 > 1600（且已进入纯 binlog 阶段） | **下发** |
| 2310 | DELETE id=1500 | split-1 | 2000 | 2310 > 2000 | **下发** |

注意 @1700 等位点虽然 ≥ 全局起点 1600、会被 binlog split 读到，但它们命中 split-1 且 ≤ split-1 的 HIGH=2000，因此被过滤；@2150 命中 split-2 且 ≤ split-2 的 HIGH=2200，同样被过滤——这正是必须用「per-split HIGH」而非只用一个全局 HIGH 过滤的原因（逐位点推导与反例见 3.6.9 节）。

**最终结果（快照输出 + 下发事件合并）**

| id | 最终状态 | 来源 |
| --- | --- | --- |
| 10 | `amount=999, status='paid'` | split-0 回填到 `150/'paid'`，再应用 @2100 UPDATE |
| 20 | 已删除 | split-0 回填 @1400 DELETE |
| 30 | `300` | split-0 回填 @1300 INSERT |
| 40 | `400` | binlog @2300 INSERT |
| 1500 | 已删除 | split-1 回填到 1700，@2100 改为 1800，@2310 DELETE |
| 1505 | 不存在 | split-1 窗口内增删抵消 |
| 2000 | `2000` | split-2 回填 @2150 INSERT（binlog 中同事件被过滤，不重复） |
| 2500 | `2550` | split-2 回填 @2050 UPDATE |

每条主键变更只输出一次；各 split 快照输出等价于其 HIGH 时刻视图，快照输出与增量事件拼接得到最终一致状态。

#### 3.6.9 为什么必须用 per-split HIGH 而不是全局 HIGH

示例八中，三个 split 的快照窗口有重叠：`split-0 (1000→1600)`、`split-1 (1100→2000)`、`split-2 (1800→2200)`。全局 binlog split 为了不遗漏，必须从**最小 HIGH=1600** 开始读，于是 1600 之后的所有事件（包括落在较慢 split 回填窗口内、已被回填的事件）都会进入 `shouldEmit` 判断；1600 之前的事件（1200/1300/1400/1500）小于起点，binlog split 根本不会读到（已由各 split 的回填消化）。

```text
位点:       1000   1100        1600        2000   2200
split-0:    [LOW ───────────── HIGH]                      (窗口 1000→1600)
split-1:           [LOW ──────────────────── HIGH]        (窗口 1100→2000)
split-2:                          [LOW ─────────── HIGH]  (窗口 1800→2200)

全局 binlog split 起点 = min(1600, 2000, 2200) = 1600 ────────────►
```

**「命中 split-1 / split-2」的含义**：`BinlogSplitReader.shouldEmit` 处理一条数据变更时，先用 chunk key（这里是主键 id）经 `SplitKeyUtils.findSplitByKeyBinary` 定位到包含该 key 的已完成快照 split（id=1505 ∈ `[1000,2000)` → split-1；id=2000 ∈ `[2000,3000)` → split-2），再只与**这个 split 自己的 high watermark** 比较：`matchedSplit != null && position.isAfter(matchedSplit.getHighWatermark())`，不满足即丢弃（[BinlogSplitReader.java:298-333](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L298-L333)）。

逐位点判定：

| 位点与事件 | 所属 split | 该 split 的 HIGH | 是否 > HIGH | 是否已被回填 | 最终处理 |
| --- | --- | --- | --- | --- | --- |
| @1700 id=1505 | split-1 | 2000 | 否（1700 ≤ 2000） | 是（在 split-1 的 1100→2000 窗口内） | **丢弃**，避免重复 |
| @1800 / @1900 / @1950 | split-1 | 2000 | 否 | 是 | **丢弃** |
| @2100 UPDATE id=1500 | split-1 | 2000 | 是（2100 > 2000） | 否（发生在 split-1 快照完成之后） | **下发** |
| @2050 UPDATE id=2500 | split-2 | 2200 | 否（2050 ≤ 2200） | 是（在 split-2 的 1800→2200 窗口内） | **丢弃** |
| @2150 INSERT id=2000 | split-2 | 2200 | 否（2150 ≤ 2200） | 是 | **丢弃** |
| @2300 INSERT id=40 | split-0 | 1600 | 是（2300 > 1600） | 否 | **下发**（且已超过最大 HIGH=2200，进入纯 binlog 阶段） |

所以：

- `@1700` 等位点虽然 ≥ 全局起点 1600、会被 binlog split 读到，但它们命中 split-1 且 `1700 ≤ split-1 的 HIGH=2000`，说明它已经包含在 split-1 的回填结果里 → 丢弃
- `@2150` 命中 split-2 且 `2150 ≤ split-2 的 HIGH=2200`，同样已在 split-2 的回填里 → 丢弃

**为什么不能只用一个全局 HIGH**：每个 split 的回填窗口终点不同，只有「split 自己的 HIGH」才是该 key 是否已被回填的精确边界：

- **只用全局最小 HIGH（1600）当阈值**（`pos > 1600` 就发）：@1700、@2150 这类已被较慢 split 回填的事件会被再次下发 → **重复**
- **只用全局最大 HIGH（2200）当阈值**（`pos > 2200` 才发）：@2100 对 id=1500 的 UPDATE（split-1 的 HIGH=2000，事件发生在 split-1 快照完成之后，必须下发）会被误判为「还没超过 2200」而丢弃 → **丢掉数据**

只有「先按 key 找到所属 split（各 split 的 key 区间互不重叠），再和该 split 自己的 HIGH 比较」，才能既过滤掉落在 `LOW_i` 与 `HIGH_i` 之间、已由回填消化的事件，又放行每个 split 完成后新产生的变更。位点超过该表所有 split 的最大 HIGH（2200）后进入 `pureBinlogPhaseTables`，该表后续事件直接放行，不再做 per-split 判断（[BinlogSplitReader.java:346-363](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L346-L363)）。

### 3.7 Checkpoint 与状态恢复

- **快照 split 状态**：`MySqlSnapshotSplitState` 持有 `highWatermark` 字段（[MySqlSnapshotSplitState.java:25-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlSnapshotSplitState.java#L25-L41)），`toMySqlSplit()` 用它重建带 HIGH 的 `MySqlSnapshotSplit`（[L43-53](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlSnapshotSplitState.java#L43-L53)）；`MySqlRecordEmitter` 在遇到 HIGH 水位事件时将其写入 split state（[MySqlRecordEmitter.java:87-91](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlRecordEmitter.java#L87-L91)）
- **完成上报**：Reader 在 checkpoint 时对未确认的已完成快照 split 以 `split.getHighWatermark()` 作为完成位点上报（[MySqlSourceReader.java:398-412](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlSourceReader.java#L398-L412)），Enumerator 记录到分配器状态
- **Binlog split 状态**：`MySqlRecordEmitter` 随数据事件推进 `startingOffset`（[MySqlRecordEmitter.java:125-130](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlRecordEmitter.java#L125-L130)），并记录 schema change（[MySqlRecordEmitter.java:92-104](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlRecordEmitter.java#L92-L104)）
- **分配器状态**：`snapshotState` 输出 `HybridPendingSplitsState`，内含 `SnapshotPendingSplitsState`（未完成/已分配 split、已完成 split 的位点、chunk splitter 状态等）与 `isBinlogSplitAssigned`（[MySqlHybridSplitAssigner.java:226-241](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L226-L241)）；恢复时 `restoreEnumerator` 按状态类型重建分配器（[MySqlSource.java:237-268](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlSource.java#L237-L268)）
- **元数据释放**：开启 `scan.incremental.snapshot.metadata.release.enabled` 时，在覆盖「binlog split 已分配且 Reader 完成元数据拼装」的 checkpoint 完成后释放快照元数据，以降低 JobManager 内存（[MySqlHybridSplitAssigner.java:227-254](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L227-L254)）

恢复语义：checkpoint 覆盖的快照输出与 split 状态一起持久化；未完成的快照 split 会重新读取，已完成 split 的 HIGH 位点保存在状态中，恢复后构造 binlog split 时仍从各 split 的 HIGH 位点推导起点与过滤索引，因此过滤规则在重启前后保持一致。

### 3.8 边界情况与一致性语义

| 场景 | 源码行为 | 一致性语义 |
| --- | --- | --- |
| 有主键 + 默认回填开启 | 快照输出经 `(LOW, HIGH)` 回填合并；binlog split 按 per-split HIGH 过滤 | 在 Flink checkpoint 语义下 exactly-once：每条主键变更只输出一次，快照等价于 HIGH 时刻视图 |
| `scan.incremental.snapshot.backfill.skip=true` | HIGH 直接等于 LOW（[MySqlSnapshotSplitReadTask.java:178-186](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L178-L186)）；`isBackfillRequired` 为 false 直接发 `BINLOG_END`（[SnapshotSplitReader.java:214-219](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L214-L219)）；`shouldEmit` 对 `isBackfillSkipped` 直接放行（[BinlogSplitReader.java:311-314](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L311-L314)） | 降级为 **at-least-once**：快照期间发生的变更可能在后续 binlog 阶段重放 |
| 无主键表 | 必须配置 `scan.incremental.snapshot.chunk.key-column` 指定非空列，否则 [ChunkUtils.java:65-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/ChunkUtils.java#L65-L97) 抛 `ValidationException`；`upsertBinlog` 用整行 value 作 key、列表维护多行；UPDATE/DELETE 借助 BEFORE/AFTER 定位（[RecordUtils.java:174-211](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L174-L211)） | chunk key 列不更新 → exactly-once；更新出当前 split 区间 → at-least-once（打 warn「Cannot provide exactly-once semantics」，[L136-143](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L136-L143)；官方文档结论见 [mysql-cdc.md:891-900](../docs/content/docs/connectors/flink-sources/mysql-cdc.md#L891-L900)）；删除记录不存在时打 error 日志（[L181-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L181-L189)）；详见 3.6.7 节 |
| chunk key 列 | 默认主键，可由 `scan.incremental.snapshot.chunk.key-column` 指定；当前仅支持单列（[MySqlChunkSplitter.java:373](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L373)） | 应为稳定且唯一的列；chunk key 变化会造成区间判断困难 |
| 新增表（`scan.newly-added-table.enabled`） | 新表快照 split 加入后 binlog split 会被更新/重新提交，`submitSplit` 重新执行 `configureFilter` 加入新的 `FinishedSnapshotSplitInfo`；`MySqlSplitReader` 在读 binlog 与读新表快照间切换（[MySqlSplitReader.java:148-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlSplitReader.java#L148-L160)） | 同一套水位/过滤机制继续适用 |
| 快照 split 元数据 | `FinishedSnapshotSplitInfo` 由 `highWatermark` 等 5 个字段组成（[FinishedSnapshotSplitInfo.java:37-59](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/FinishedSnapshotSplitInfo.java#L37-L59)）；`RecordUtils.getSnapshotSplitInfo` 可从 HIGH 信号直接构造该信息（[RecordUtils.java:357-367](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L357-L367)） | 位点为 HIGH 的 `sourceOffset` 还原所得 |
| 大事务/事务内恢复 | `BinlogOffset` 带有 `event`/`row` 跳过字段（[BinlogOffset.java:38-55](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/offset/BinlogOffset.java#L38-L55)） | 支持事务内按事件/行粒度续读，避免整个事务重放 |

### 3.9 与 flink-cdc-base 同源实现的对照

PostgreSQL 与 Oracle 连接器复用的 `flink-cdc-base` 框架实现了同源的水位算法（详细见各自文档），类名与信号命名略有差异：

| 关注点 | MySQL 自研框架 | flink-cdc-base（Postgres / Oracle） |
| --- | --- | --- |
| 信号种类枚举 | `SignalEventDispatcher.WatermarkKind { LOW, HIGH, BINLOG_END }`（[SignalEventDispatcher.java:110-125](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L110-L125)） | `WatermarkKind { LOW, HIGH, END }`（[WatermarkKind.java:21-24](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkKind.java#L21-L24)） |
| 低/高水位记录与派发 | 快照任务直接调用 `DebeziumUtils.currentBinlogOffset` 并 `signalEventDispatcher.dispatchWatermarkEvent`（[MySqlSnapshotSplitReadTask.java:156-199](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L156-L199)） | 模板方法 `AbstractScanFetchTask.doExecute` 调用 `dialect.displayCurrentOffset` 并 `dispatchLowWaterMarkEvent` / `dispatchHighWaterMarkEvent` / `dispatchEndWaterMarkEvent`（[AbstractScanFetchTask.java:60-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L60-L112)） |
| 回填与合并 | `SnapshotSplitReader.pollWithBuffer` + `RecordUtils.upsertBinlog`（[SnapshotSplitReader.java:312-382](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L312-L382)、[RecordUtils.java:96-172](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L96-L172)） | `IncrementalSourceScanFetcher.pollWithBuffer` + `taskContext.rewriteOutputBuffer`（[IncrementalSourceScanFetcher.java:146-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L146-L185)、[FetchTask.java:88](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/FetchTask.java#L88)、[JdbcSourceFetchTaskContext.java:93](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L93)） |
| 增量事件过滤 | `BinlogSplitReader.shouldEmit`：`findSplitByKeyBinary` + `position.isAfter(highWatermark)`（[BinlogSplitReader.java:298-344](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L298-L344)） | `IncrementalSourceStreamFetcher.shouldEmit`：支持 `supportsSplitKeyOptimization` 二分优化或 `isRecordBetween` 线性遍历（[IncrementalSourceStreamFetcher.java:190-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L228)、[FetchTask.java:69](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/FetchTask.java#L69)） |
| 已完成快照 split 信息 | 内存中直接持有 `BinlogOffset highWatermark`（[FinishedSnapshotSplitInfo.java:37-59](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/FinishedSnapshotSplitInfo.java#L37-L59)） | 通用 `Offset` + `OffsetFactory` 序列化（[FinishedSnapshotSplitInfo.java:36-47](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/FinishedSnapshotSplitInfo.java#L36-L47)、[L80](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/FinishedSnapshotSplitInfo.java#L80)） |
| 有界读取结束判定 | `MySqlBinlogSplitReadTask.handleEvent` 位点到达 `endingOffset` 发 `BINLOG_END`（[MySqlBinlogSplitReadTask.java:91-118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlBinlogSplitReadTask.java#L91-L118)） | 各连接器流任务实现：如 Oracle `EventProcessorFactory.reachEndingOffset`、Postgres `PostgresStreamFetchTask` 有界流等 |

### 3.10 排障速查

| 现象 / 日志 | 可能原因 | 处理建议 |
| --- | --- | --- |
| `The first record should be low watermark signal event, but actual is ...`（[SnapshotSplitReader.java:394-400](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L394-L400)） | 快照任务输出的第一条事件不是 LOW：队列顺序被破坏、重复消费或任务实现异常 | 检查是否定制修改了 SnapshotSplitReader/Task、队列是否被缓冲或复用；升级后确认 signal schema 名称未被改名 |
| `The updated chunk key is out of the split range. Cannot provide exactly-once semantics.`（[RecordUtils.java:141-143](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L141-L143)） | 无主键表的 chunk key 列在一次 UPDATE 中被改到别的 split 区间 | 为表增加稳定主键；或把 chunk key 固定为不可变列（`scan.incremental.snapshot.chunk.key-column`） |
| `Deleting a record which is not in its split for tables without primary keys...`（[RecordUtils.java:183-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L183-L189)） | 无主键表在回填中出现对不上快照行的 DELETE（常见于 chunk key 被跨 split 修改） | 同上：增加主键或使用不可变 chunk key |
| 下游出现重复数据 | 开启了 `scan.incremental.snapshot.backfill.skip=true`；或无主键表 chunk key 越界 | 关闭 backfill.skip；对无主键表配置稳定主键/切分列 |
| 快照/回填耗时极长或失败 | `(LOW, HIGH)` 回填依赖 LOW 时刻的 binlog 仍可读；若 LOW 位点已被 purge 则回填失败 | 调大 binlog 保留时间与大小；结合 `heartbeat.interval`（默认 30s）推进空闲位点；必要时改为 `specific-offset`/`snapshot` 重新初始化 |
| 大表快照期间 checkpoint 超时 | 快照 split 队列容量/元数据较大、DDL 集中下发 | 调整 `scan.incremental.snapshot.chunk.size`、`chunk-meta.group.size`；Pipeline 侧关注 `MySqlPipelineRecordEmitter` 的懒发 `CreateTableEvent` 行为；必要时开启 `scan.incremental.snapshot.metadata.release.enabled` 释放元数据 |
| 快照后一段时间内转换被延迟（数据延迟上升） | 并行 split 完成时间不同，binlog split 从**最小** high watermark 起读，较慢 split 的区间要等其回填完成且被过滤后才能推进 | 合理设置 chunk size 使各 split 工作量均衡；关注 `numSnapshotSplitsRemaining` 等指标 |

### 3.11 一致性算法的作用范围：split 级、表级与作业级

Watermark Signal 算法不是「整张表一个一致性点」，也不是「整个 task 一把锁」，而是分层配合：

| 维度 | 粒度 | 说明 / 关键实现 |
| --- | --- | --- |
| 水位（LOW/HIGH）与回填 | **split 级（表 + chunk）** | 每个 `MySqlSnapshotSplit` 独立记录 LOW/HIGH 并回填自己的区间；`MySqlSnapshotSplitState` 按 split 保存 `highWatermark`（[MySqlSnapshotSplitState.java:25-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlSnapshotSplitState.java#L25-L41)）；`FinishedSnapshotSplitInfo` 记录所属 `TableId`、区间与 HIGH（[FinishedSnapshotSplitInfo.java:37-79](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/FinishedSnapshotSplitInfo.java#L37-L79)） |
| 增量过滤与纯 binlog 阶段 | **表级 + split 级** | `BinlogSplitReader` 用 `finishedSplitsInfo: Map<TableId, List<FinishedSnapshotSplitInfo>>` 按表聚合已完成 split，`shouldEmit` 先在表内二分定位 split 再比较该 split 的 HIGH（[BinlogSplitReader.java:298-344](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L298-L344)、[L365-398](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L365-L398)）；`pureBinlogPhaseTables` 按表独立推进（[L346-363](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L346-L363)） |
| 阶段切换与状态协调 | **单个 Source（连接器实例）级** | 一个 `MySqlSource` 一个 Enumerator 管理全部捕获表；等**所有表**的快照 split 完成才创建全局唯一 `binlog-split`（[MySqlHybridSplitAssigner.java:52](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L52)、[L151-182](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L151-L182)、[L314-365](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L314-L365)）；分配器状态 `HybridPendingSplitsState` / `SnapshotPendingSplitsState` / `BinlogPendingSplitsState` 以 source 为单位 checkpoint / 恢复 |
| 端到端一致性 | **Flink 作业级** | 多个 Source 实例各有各的水位与 binlog split、互不共享；作业级一致性由 Flink checkpoint 屏障统一对齐各 subtask 状态，再加 sink 的事务/两阶段提交保证 |

关键推论：

- **同一张表的不同 split 有各自的 HIGH**（完成时刻不同），不存在「整表统一快照时点」；每个 chunk 输出等价于自身 HIGH 时刻的视图，再由增量事件衔接
- **多表可处于不同阶段**：表 A 仍在快照回填窗口时，表 B 可能已进入纯 binlog 阶段；`shouldEmit` 的表级索引与 `pureBinlogPhaseTables` 互不影响
- **多个 Source 不共享水位**：不同 `MySqlSource` 或其他 CDC Source 实例各有各的 Enumerator、binlog split 与状态；跨源一致性交给 Flink checkpoint（及 sink 的 2PC）
- 全局唯一的 binlog split 仍由单个 reader 单线程消费（见 2.2 与第 4 节）：快照 split 可并行，但 binlog 阶段只由一个 reader 串行处理

---

## 4. Binlog 增量读取与 BinlogOffset

### 4.1 BinlogOffset 结构

`BinlogOffset` 描述的是一组细粒度的位点映射（[BinlogOffset.java:43-55](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/offset/BinlogOffset.java#L43-L55)）：

| 字段 key | 含义 |
| --- | --- |
| `file` | binlog 文件名 |
| `pos` | binlog 位点 |
| `event` | 恢复时跳过的事务内事件数（`getRestartSkipEvents`） |
| `row` | 恢复时跳过的事务内行数（`getRestartSkipRows`） |
| `gtids` | GTID 集合 |
| `ts_sec` | 用于时间戳定位的秒级时间 |
| `server_id` | 记录产生 offset 的 server id |
| `kind` | 特殊位点类型（EARLIEST / LATEST / TIMESTAMP / NON_STOPPING） |

`event` / `row` 用于事务内细粒度恢复：一个事务包含多个事件，每个事件包含多行，从中断的 offset 恢复时需要跳过已处理的事件和行（类 Javadoc，[BinlogOffset.java:38-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/offset/BinlogOffset.java#L38-L41)）。

构造入口（[BinlogOffset.java:66-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/offset/BinlogOffset.java#L66-L97)）：

- `ofBinlogFilePosition(filename, position)`
- `ofGtidSet(gtidSet)`
- `ofEarliest()` / `ofLatest()` / `ofTimestampSec(ts)` / `ofNonStopping()`

### 4.2 有界 Binlog 读取

`MySqlBinlogSplitReadTask` 继承 Debezium 的 `MySqlStreamingChangeEventSource`，在 `handleEvent` 中增加了有界读取判断（[MySqlBinlogSplitReadTask.java:91-118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlBinlogSplitReadTask.java#L91-L118)）：

```java
// MySqlBinlogSplitReadTask.java:91-117（节选）
protected void handleEvent(MySqlPartition partition,
        MySqlOffsetContext offsetContext, Event event) {
    if (errorHandler.getProducerThrowable() != null || !eventFilter.test(event)) {
        return;
    }
    super.handleEvent(partition, offsetContext, event);
    if (isBoundedRead() && errorHandler.getProducerThrowable() == null) {
        final BinlogOffset currentBinlogOffset =
                RecordUtils.getBinlogPosition(offsetContext.getOffset());
        if (currentBinlogOffset.isAtOrAfter(binlogSplit.getEndingOffset())) {
            // 到达 high watermark：发出 BINLOG_END 信号并停止任务
            signalEventDispatcher.dispatchWatermarkEvent(
                    binlogSplit, currentBinlogOffset,
                    SignalEventDispatcher.WatermarkKind.BINLOG_END);
            ((StoppableChangeEventSourceContext) context).stopChangeEventSource();
        }
    }
}
```

`isBoundedRead()` 判断 `endingOffset` 是否为 `NON_STOPPING`（[MySqlBinlogSplitReadTask.java:121-123](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlBinlogSplitReadTask.java#L121-L123)）：快照回填任务和 snapshot-only 模式使用有界读取；常规增量阶段为无界读取。

`BinlogSplitReader.submitSplit` 组装 `MySqlBinlogSplitReadTask`，并在独立线程中执行（[BinlogSplitReader.java:122-159](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L122-L159)）；`pollSplitRecords` 从 `queue` 拉取事件，遇到结束水位停止读取，并支持 `scan.parse.online.schema.changes.enabled` 模式下对 gh-ost 在线 DDL 的事件解析与合并（[BinlogSplitReader.java:167-281](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L167-L281)）。

### 4.3 MySqlRecordEmitter 事件分派

`MySqlRecordEmitter.processElement` 按事件类型分别处理（[MySqlRecordEmitter.java:84-123](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlRecordEmitter.java#L84-L123)）：

```java
// MySqlRecordEmitter.java:87-118（节选）
if (RecordUtils.isWatermarkEvent(element)) {
    if (RecordUtils.isHighWatermarkEvent(element) && splitState.isSnapshotSplitState()) {
        splitState.asSnapshotSplitState().setHighWatermark(watermark); // 记录 HIGH 水位
    }
} else if (RecordUtils.isSchemaChangeEvent(element) && splitState.isBinlogSplitState()) {
    // 反序列化 TableChanges 并记录到 binlog split state；includeSchemaChanges 时下发
} else if (RecordUtils.isDataChangeRecord(element)) {
    updateStartingOffsetForSplit(splitState, element);
    reportMetrics(element);
    emitElement(element, output);
} else if (RecordUtils.isHeartbeatEvent(element)) {
    updateStartingOffsetForSplit(splitState, element); // 心跳推进位点（可选下发）
} else if (RecordUtils.isTransactionMetadataEvent(element)) {
    updateStartingOffsetForSplit(splitState, element); // 事务元数据（可选下发）
}
```

心跳事件默认每 30 秒发送一次（`heartbeat.interval` 默认值见 [MySqlSourceOptions.java:187-190](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L187-L190)），用于推进空闲时的 binlog 位点，避免服务器过早清理 binlog。

---

## 5. 关键配置项与启动模式

### 5.1 MySqlSourceOptions 常用配置

以下均来自 `MySqlSourceOptions`（[MySqlSourceOptions.java](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java)）：

| 配置项 | 默认值 | 说明 | 行号 |
| --- | --- | --- | --- |
| `hostname` / `port` / `username` / `password` | 3306 | 连接信息 | [L30-54](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L30-L54) |
| `database-name` / `table-name` | 无 | Flink SQL 侧库表选择 | [L56-66](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L56-L66) |
| `server-time-zone` | 无 | 服务端时区 | [L68-74](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L68-L74) |
| `server-id` | 随机范围 | 并行读取时需为范围且不小于并行度 | [L76-88](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L76-L88) |
| `scan.incremental.snapshot.enabled` | `true` | 增量快照开关 | [L90-93](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L90-L93) |
| `scan.incremental.snapshot.chunk.size` | `8096` | 快照分块行数 | [L103-106](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L103-L106) |
| `scan.snapshot.fetch.size` | `1024` | 快照每批拉取行数 | [L110-113](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L110-L113) |
| `connect.timeout` / `connection.pool.size` / `connect.max-retries` | `30s` / `20` / `3` | 连接控制 | [L117-133](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L117-L133) |
| `scan.startup.mode` | `initial` | 启动读取模式 | [L137-140](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L137-L140) |
| `heartbeat.interval` | `30s` | 心跳事件周期 | [L187-190](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L187-L190) |
| `chunk-meta.group.size` | `1000` | 快照元数据分组大小 | [L205-208](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L205-L208) |
| `chunk-key.even-distribution.factor.upper-bound` | `1000.0` | 均匀分布的分布因子上界 | [L213-224](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L213-L224) |
| `chunk-key.even-distribution.factor.lower-bound` | `0.05` | 均匀分布的分布因子下界 | [L226-235](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L226-L235) |
| `scan.newly-added-table.enabled` | `false` | 运行中新增表自动追加快照 | [L239-242](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L239-L242) |
| `scan.incremental.snapshot.metadata.release.enabled` | `false` | 进入 binlog 阶段后释放快照元数据 | [L247-250](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L247-L250) |
| `scan.incremental.snapshot.chunk.key-column` | 无 | 指定 chunk key 列（默认主键） | [L262-269](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L262-L269) |
| `scan.incremental.close-idle-reader.enabled` | `false` | 快照阶段结束后关闭空闲 reader | [L271-274](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L271-L274) |
| `scan.incremental.snapshot.backfill.skip` | `false` | 跳过快照阶段回填（降级为 at-least-once） | [L281-287](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L281-L287) |
| `scan.parse.online.schema.changes.enabled` | `false` | 解析 gh-ost 在线 DDL | [L289-294](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L289-L294) |
| `scan.rate-limit.records-per-second` | `-1` | 限速（-1 不限速） | [L311-314](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L311-L314) |

### 5.2 启动读取模式

Pipeline 文档列出的有效枚举值（[mysql.md:395-423](../docs/content/docs/connectors/pipeline-connectors/mysql.md#L395-L423)）：

| 模式 | 行为 |
| --- | --- |
| `initial`（默认） | 首次启动先做全量快照，再继续读取最新 binlog |
| `earliest-offset` | 跳过快照，从最早可访问的 binlog 位点开始 |
| `latest-offset` | 不做快照，从当前 binlog 末尾开始，只捕获启动后的变更 |
| `specific-offset` | 跳过快照，从指定位点开始；可用 binlog 文件+位点或 GTID 集合指定 |
| `timestamp` | 跳过快照，从指定时间戳对应的位点开始 |
| `snapshot` | 只做快照阶段，完成后退出（bounded job） |

`specific-offset` 可用配置：`scan.startup.specific-offset.file` / `.pos` / `.gtid-set`，另有 `.skip-events` / `.skip-rows`；`timestamp` 使用 `scan.startup.timestamp-millis`（[MySqlSourceOptions.java:146-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java#L146-L185)）。

旧版 `connectors.mysql.MySqlSource` 通过 `snapshot.mode` 映射这些选项（[MySqlSource.java:200-242](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/MySqlSource.java#L200-L242)），新实现则直接在 `MySqlSplitAssigner` 层面区分。

---

## 6. Pipeline Connector

### 6.1 MySqlDataSource

`MySqlDataSource` 是 YAML Pipeline 的 MySQL 数据源入口（[MySqlDataSource.java:42-113](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlDataSource.java#L42-L113)）：

```java
// MySqlDataSource.java:79-90（节选）
MySqlSource<Event> source = new MySqlSource<>(
        configFactory,
        deserializer,
        (sourceReaderMetrics, sourceConfig) ->
                new MySqlPipelineRecordEmitter(
                        deserializer, sourceReaderMetrics, sourceConfig,
                        isTableIdCaseInsensitive));
return FlinkSourceProvider.of(source);
```

要点：

- 反序列化器固定使用 `DebeziumChangelogMode.ALL`（[MySqlDataSource.java:61-77](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlDataSource.java#L61-L77)）
- 支持的元数据列仅 `op_ts`（`OpTsMetadataColumn`，[MySqlDataSource.java:103-106](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlDataSource.java#L103-L106)）
- `isParallelMetadataSource()` 返回 `false`：MySQL 增量阶段只有一条 binlog 流，不会在不同分区并发产生 schema change（[MySqlDataSource.java:108-113](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlDataSource.java#L108-L113)）

### 6.2 MySqlEventDeserializer 与 DDL 解析

`MySqlEventDeserializer` 继承公共的 `DebeziumEventDeserializationSchema`（[MySqlEventDeserializer.java:57](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlEventDeserializer.java#L57)）：

- DDL 处理走自定义 ANTLR 解析器 `CustomMySqlAntlrDdlParser`，从 Debezium 的 `HistoryRecord` 中取库名和 DDL 文本解析为 `SchemaChangeEvent`（[MySqlEventDeserializer.java:105-130](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlEventDeserializer.java#L105-L130)）：

```java
// MySqlEventDeserializer.java:107-124（节选）
if (includeSchemaChanges) {
    if (customParser == null) {
        customParser = new CustomMySqlAntlrDdlParser(
                includeComments, tinyInt1isBit, isTableIdCaseInsensitive);
        tables = new Tables();
    }
    HistoryRecord historyRecord = getHistoryRecord(record);
    String databaseName = historyRecord.document()
            .getString(HistoryRecord.Fields.DATABASE_NAME);
    String ddl = historyRecord.document()
            .getString(HistoryRecord.Fields.DDL_STATEMENTS);
    customParser.setCurrentDatabase(databaseName);
    customParser.parse(ddl, tables);
    return customParser.getAndClearParsedEvents();
}
```

- 数据变更判断依据 Debezium envelope 的 `op` 字段（[MySqlEventDeserializer.java:132-140](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlEventDeserializer.java#L132-L140)）；schema change 的 key schema 名为 `io.debezium.connector.mysql.SchemaChangeKey`（[MySqlEventDeserializer.java:61-63](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlEventDeserializer.java#L61-L63)）
- 空间类型（`Point` / `Geometry`）的 WKB 会转为带 `type` / `coordinates` / `srid` 的 JSON 字符串（[MySqlEventDeserializer.java:174-204](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlEventDeserializer.java#L174-L204)）
- DDL 解析的监听器配套类：`CustomAlterTableParserListener`、`CustomColumnDefinitionParserListener`、`CustomMySqlAntlrDdlParserListener`（位于 pipeline 模块 `source/parser/`）

### 6.3 MySqlPipelineRecordEmitter

`MySqlPipelineRecordEmitter` 继承 `MySqlRecordEmitter<Event>`，重点解决 `CreateTableEvent` 的发送时机（[MySqlPipelineRecordEmitter.java:72-160](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlPipelineRecordEmitter.java#L72-L160)）：

- `applySplit`：把 split 带的 `TableChanges` 转成 `CreateTableEvent` 放入缓存，并应用到 deserializer 内部 schema（[MySqlPipelineRecordEmitter.java:112-127](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlPipelineRecordEmitter.java#L112-L127)）
- `processElement`：
  - `snapshot` 模式（bounded）：一次性输出所有缓存的 `CreateTableEvent`
  - `initial` 模式：在收到某表的 **LOW 水位事件**时才懒发送该表的 `CreateTableEvent`（避免启动时集中发大量 DDL 导致 checkpoint 超时，[MySqlPipelineRecordEmitter.java:133-149](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlPipelineRecordEmitter.java#L133-L149)）
  - 数据变更 / schema 变更前若该表尚未发送过 `CreateTableEvent`，则先补发（[MySqlPipelineRecordEmitter.java:150-160](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlPipelineRecordEmitter.java#L150-L160)）

### 6.4 YAML 示例与启动读取位置

Pipeline 文档中的最小示例（[mysql.md:58-79](../docs/content/docs/connectors/pipeline-connectors/mysql.md#L58-L79)）：

```yaml
source:
   type: mysql
   name: MySQL Source
   hostname: 127.0.0.1
   port: 3306
   username: admin
   password: pass
   tables: adb.\.*, bdb.user_table_[0-9]+, [app|web].order_\.*
   server-id: 5401-5404

sink:
  type: doris
  name: Doris Sink
  fenodes: 127.0.0.1:8030
  username: root
  password: pass

pipeline:
   name: MySQL to Doris Pipeline
   parallelism: 4
```

启动读取位置示例（[mysql.md:410-423](../docs/content/docs/connectors/pipeline-connectors/mysql.md#L410-L423)）：

```yaml
source:
  type: mysql
  scan.startup.mode: earliest-offset                    # 从最早位点开始
  scan.startup.mode: latest-offset                      # 从最新位点开始
  scan.startup.mode: specific-offset                    # 从指定位点开始
  scan.startup.mode: timestamp                          # 从指定时间戳开始
  scan.startup.mode: snapshot                           # 只读快照
  scan.startup.specific-offset.file: 'mysql-bin.000003' # specific-offset 的 binlog 文件
  scan.startup.specific-offset.pos: 4                   # specific-offset 的位点
  scan.startup.specific-offset.gtid-set: 24DA167-...    # specific-offset 的 GTID 集合
  scan.startup.timestamp-millis: 1667232000000          # timestamp 模式的毫秒时间戳
```

Pipeline 侧支持的选项还包括 `schema-change.enabled`、`tables.exclude`、`metadata.list`、`include-comments.enabled`、`treat-tinyint1-as-boolean.enabled`、`scan.incremental.snapshot.chunk.size`、`scan.newly-added-table.enabled`、`scan.incremental.snapshot.metadata.release.enabled` 等（[MySqlDataSourceOptions.java](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlDataSourceOptions.java)）；数据源工厂标识为 `mysql`（[MySqlDataSourceFactory.java:116](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/factory/MySqlDataSourceFactory.java#L116)）。

指标（metrics）方面提供按 `namespace.schema.table` 组的 `isSnapshotting`、`isStreamReading`、`numTablesSnapshotted`、`numTablesRemaining`、`numSnapshotSplitsProcessed`、`numSnapshotSplitsRemaining`、`numSnapshotSplitsFinished`、`snapshotStartTime`、`snapshotEndTime`（[mysql.md:425-442](../docs/content/docs/connectors/pipeline-connectors/mysql.md#L425-L442)）。

---

## 7. 前置条件与注意事项

- **Binlog 配置**：需要 MySQL 开启 binlog 并使用 ROW 格式（MySQL CDC 的通用前提）。
- **增量快照免全局锁**：增量快照算法不需要 `FLUSH TABLES WITH READ LOCK`，也不需要 `RELOAD` 权限（[mysql-cdc.md:626-652](../docs/content/docs/connectors/flink-sources/mysql-cdc.md#L626-L652)）。
- **并行度与 server-id**：并行读取时每个 reader 需要唯一 server id，`server-id` 需配置为范围（如 `5400-6400`）且范围不小于并行度（[mysql-cdc.md:631-632](../docs/content/docs/connectors/flink-sources/mysql-cdc.md#L631-L632)）。
- **GTID 高可用**：如需故障切换后从 checkpoint/savepoint 无遗漏恢复，建议开启 GTID（`gtid_mode=on`、`enforce_gtid_consistency=on`；监控从库时还需 `log-slave-updates=1`，见 [mysql-cdc.md:656-670](../docs/content/docs/connectors/flink-sources/mysql-cdc.md#L656-L670)）。
- **依赖打包**：由于 MySQL 驱动 GPLv2 协议与 Flink CDC 不兼容，预构建 connector jar 不包含 MySQL 驱动，使用 CLI 提交时需自行通过 `--jar` 传入 `mysql:mysql-connector-java`（[mysql.md:32-52](../docs/content/docs/connectors/pipeline-connectors/mysql.md#L32-L52)）。
- **模式切换约束**：开启元数据释放后不能回溯性启用 `scan.newly-added-table.enabled`；已释放元数据的作业恢复时也不能再关闭释放开关（[MySqlHybridSplitAssigner.java:118-143](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L118-L143)）。
- **binlog 保留**：空闲时靠心跳推进位点，但若作业长时间停机仍可能遇到 binlog 被清理的情况，需要结合位点/GTID 与保留策略规划启动方式。

---

## 8. 源码索引

| 文件 | 作用 | 关键行 |
| --- | --- | --- |
| [`source/MySqlSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlSource.java) | FLIP-27 Source 入口与枚举器/读取器创建 | [L94-96](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlSource.java#L94-L96)、[L191-235](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlSource.java#L191-L235) |
| [`MySqlSourceEnumerator.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/enumerator/MySqlSourceEnumerator.java) | 分配 split 与处理 Reader 事件 | [L113-121](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/enumerator/MySqlSourceEnumerator.java#L113-L121)、[L166-234](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/enumerator/MySqlSourceEnumerator.java#L166-L234) |
| [`MySqlHybridSplitAssigner.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java) | 快照/增量 split 协调、binlog split 构造 | [L151-182](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L151-L182)、[L314-365](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlHybridSplitAssigner.java#L314-L365) |
| [`MySqlChunkSplitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java) | 表切分为快照 chunk（均匀/不均匀） | [L112-141](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L112-L141)、[L288-323](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/assigners/MySqlChunkSplitter.java#L288-L323) |
| [`SnapshotSplitReader.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java) | 快照读取 + 回填合并 | [L132-172](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L132-L172)、[L312-382](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L312-L382) |
| [`MySqlSnapshotSplitReadTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java) | 低/高水位记录与快照扫描 | [L139-205](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlSnapshotSplitReadTask.java#L139-L205) |
| [`BinlogSplitReader.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java) | 增量读取与 high watermark 过滤 | [L122-159](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L122-L159)、[L283-398](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/BinlogSplitReader.java#L283-L398) |
| [`MySqlBinlogSplitReadTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlBinlogSplitReadTask.java) | 有界 binlog 读取 | [L91-118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/MySqlBinlogSplitReadTask.java#L91-L118) |
| [`MySqlRecordEmitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlRecordEmitter.java) | 事件分派与位点/水位状态更新 | [L84-130](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlRecordEmitter.java#L84-L130) |
| [`MySqlSplitReader.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlSplitReader.java) | 快照/binlog 读取器切换 | [L102-171](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlSplitReader.java#L102-L171) |
| [`BinlogOffset.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/offset/BinlogOffset.java) | 位点模型 | [L43-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/offset/BinlogOffset.java#L43-L97) |
| [`MySqlSourceOptions.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/config/MySqlSourceOptions.java) | Source 配置项与默认值 | 全文 |
| [`MySqlDataSource.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlDataSource.java) | Pipeline 数据源 | [L42-113](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlDataSource.java#L42-L113) |
| [`MySqlEventDeserializer.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlEventDeserializer.java) | CDC 事件反向序列化与 DDL 解析 | [L105-130](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/MySqlEventDeserializer.java#L105-L130) |
| [`MySqlPipelineRecordEmitter.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlPipelineRecordEmitter.java) | Pipeline Emitter 与 CreateTableEvent 时机 | [L112-160](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-mysql/src/main/java/org/apache/flink/cdc/connectors/mysql/source/reader/MySqlPipelineRecordEmitter.java#L112-L160) |
| [`SignalEventDispatcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java) | 水位信号事件协议与分发（LOW/HIGH/BINLOG_END） | [L33-125](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/dispatcher/SignalEventDispatcher.java#L33-L125) |
| [`RecordUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java) | 信号识别、`upsertBinlog` 回填合并、时间戳归一化 | [L96-287](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L96-L287)、[L357-367](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L357-L367)、[L440-466](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L440-L466) |
| [`SplitKeyUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/SplitKeyUtils.java) | split 区间判断、排序与二分查找 | [L35-226](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/SplitKeyUtils.java#L35-L226) |
| [`StatefulTaskContext.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/context/StatefulTaskContext.java) | 共享 `ChangeEventQueue` 与分发器初始化 | [L164-196](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/task/context/StatefulTaskContext.java#L164-L196) |
| [`StatementUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java) | 快照区间 SQL 与参数绑定（切分查询、扫描条件、`setSafeObject`） | [L41-151](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L41-L151)、[L158-245](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/StatementUtils.java#L158-L245) |
| [`ChunkUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/ChunkUtils.java) | chunk key 列选择（无主键表校验与 `chunk.key-column` 处理） | [L61-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/ChunkUtils.java#L61-L97) |
| [`FinishedSnapshotSplitInfo.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/FinishedSnapshotSplitInfo.java) | 已完成快照 split 的区间与 HIGH 水位 | [L37-79](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/FinishedSnapshotSplitInfo.java#L37-L79) |
| [`MySqlSnapshotSplitState.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlSnapshotSplitState.java) | 快照 split 状态（highWatermark） | [L25-53](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlSnapshotSplitState.java#L25-L53) |
| [`MySqlBinlogSplit.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlBinlogSplit.java) | binlog split 的起止位点与已完成 split 元数据 | [L40-52](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlBinlogSplit.java#L40-L52)、[L109-117](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/split/MySqlBinlogSplit.java#L109-L117) |
| [`flink-sources/mysql-cdc.md`](../docs/content/docs/connectors/flink-sources/mysql-cdc.md) | 官方 SQL Source 文档 | [L626-670](../docs/content/docs/connectors/flink-sources/mysql-cdc.md#L626-L670) |
| [`pipeline-connectors/mysql.md`](../docs/content/docs/connectors/pipeline-connectors/mysql.md) | 官方 Pipeline MySQL 文档 | [L32-79](../docs/content/docs/connectors/pipeline-connectors/mysql.md#L32-L79)、[L395-442](../docs/content/docs/connectors/pipeline-connectors/mysql.md#L395-L442) |
