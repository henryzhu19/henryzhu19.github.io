---
title: "SeaTunnel CDC 原理与流程：MySQL / PostgreSQL / Oracle"
date: 2026-12-15T22:05:50+08:00
lastmod: 2026-12-15T22:05:50+08:00
draft: false
categories: ["SeaTunnel"]
tags: ["SeaTunnel", "CDC", "源码"]
series: ["SeaTunnel CDC 源码解析"]
order: 1
ShowToc: false
---
> **文档编号**：v1  
> **创建日期**：2026-12-15  
> **代码基线**：`apache/seatunnel` `dev` 分支，提交 `b2bb2f8d7`（2025-08-20），版本 `2.3.12-SNAPSHOT`  
> **覆盖范围**：`seatunnel-connectors-v2/connector-cdc` 下的 `connector-cdc-base`、`connector-cdc-mysql`、`connector-cdc-postgres`、`connector-cdc-oracle`  
> **链接约定**：源码链接使用绝对路径 Markdown 链接（指向本机 `D:/Seatunnal/seatunnel` 代码），行号以本文档基线提交为准；文中代码片段均为标注了省略的节选

| 版本 | 日期 | 变更说明 |
|---|---|---|
| v1 | 2026-12-15 | 初版：共享增量快照基座 + MySQL-CDC / PostgreSQL-CDC / Oracle-CDC 原理与流程、横向对比、排查清单 |

**分册导航**（每个连接器的细粒度源码分析，含 MySQL `exactly_once` 回填、PostgreSQL 回填缺口、Oracle LogMiner 有界读取）：

- MySQL-CDC：[SeaTunnel_CDC_MySQL分册_v1.md](/posts/seatunnel/seatunnel-cdc-mysql/)
- PostgreSQL-CDC：[SeaTunnel_CDC_PostgreSQL分册_v1.md](/posts/seatunnel/seatunnel-cdc-postgresql/)
- Oracle-CDC：[SeaTunnel_CDC_Oracle分册_v1.md](/posts/seatunnel/seatunnel-cdc-oracle/)

---

## 目录

- [第 1 章 总览](#第-1-章-总览)
  - [1.1 三个连接器的定位](#11-三个连接器的定位)
  - [1.2 代码地图](#12-代码地图)
  - [1.3 版本基线与阅读说明](#13-版本基线与阅读说明)
- [第 2 章 共享基座：增量快照框架](#第-2-章-共享基座增量快照框架)
  - [2.1 设计目标与核心思想](#21-设计目标与核心思想)
  - [2.2 关键类与职责](#22-关键类与职责)
  - [2.3 Split 模型](#23-split-模型)
  - [2.4 枚举器与 SplitAssigner](#24-枚举器与-splitassigner)
  - [2.5 ChunkSplitter：表如何切成快照分片](#25-chunksplitter表如何切成快照分片)
  - [2.6 Reader / Fetcher / Watermark](#26-reader--fetcher--watermark)
  - [2.7 RecordEmitter：位点推进与状态更新](#27-recordemitter位点推进与状态更新)
  - [2.8 数据反序列化与 Schema 演进](#28-数据反序列化与-schema-演进)
  - [2.9 配置与语义速查](#29-配置与语义速查)
  - [2.10 设计目的与权衡](#210-设计目的与权衡)
- [第 3 章 MySQL-CDC 原理与流程](#第-3-章-mysql-cdc-原理与流程)
  - [3.1 总览](#31-总览)
  - [3.2 连接与 Debezium 配置装配](#32-连接与-debezium-配置装配)
  - [3.3 表发现与快照分片](#33-表发现与快照分片)
  - [3.4 快照阶段：low/high watermark 的产生](#34-快照阶段lowhigh-watermark-的产生)
  - [3.5 exactly_once 回填：快照与 binlog 的对齐](#35-exactly_once-回填快照与-binlog-的对齐)
  - [3.6 增量阶段：binlog 读取](#36-增量阶段binlog-读取)
  - [3.7 BinlogOffset 与位点比较](#37-binlogoffset-与位点比较)
  - [3.8 Schema 演进（DDL）](#38-schema-演进ddl)
  - [3.9 端到端示例：一条 UPDATE 的旅程](#39-端到端示例一条-update-的旅程)
  - [3.10 恢复与容错](#310-恢复与容错)
  - [3.11 前置条件、边界与常见问题](#311-前置条件边界与常见问题)
- [第 4 章 PostgreSQL-CDC 原理与流程](#第-4-章-postgresql-cdc-原理与流程)
  - [4.1 总览](#41-总览)
  - [4.2 连接与 Debezium 配置装配](#42-连接与-debezium-配置装配)
  - [4.3 表发现与前置检查](#43-表发现与前置检查)
  - [4.4 逻辑复制初始化：slot 与 publication](#44-逻辑复制初始化slot-与-publication)
  - [4.5 快照阶段：LSN watermark](#45-快照阶段lsn-watermark)
  - [4.6 增量阶段：WAL 逻辑解码](#46-增量阶段wal-逻辑解码)
  - [4.7 LsnOffset 与位点提交](#47-lsnoffset-与位点提交)
  - [4.8 对 Debezium 类的定制](#48-对-debezium-类的定制)
  - [4.9 端到端示例：一条 UPDATE 的旅程](#49-端到端示例一条-update-的旅程)
  - [4.10 恢复与容错](#410-恢复与容错)
  - [4.11 前置条件、边界与已知缺口](#411-前置条件边界与已知缺口)
- [第 5 章 Oracle-CDC 原理与流程](#第-5-章-oracle-cdc-原理与流程)
  - [5.1 总览](#51-总览)
  - [5.2 连接与 Debezium 配置装配](#52-连接与-debezium-配置装配)
  - [5.3 表发现与快照分片](#53-表发现与快照分片)
  - [5.4 快照阶段：SCN watermark](#54-快照阶段scn-watermark)
  - [5.5 exactly_once 回填：redo log 回补](#55-exactly_once-回填redo-log-回补)
  - [5.6 增量阶段：LogMiner](#56-增量阶段logminer)
  - [5.7 RedoLogOffset 与 SCN 比较](#57-redologoffset-与-scn-比较)
  - [5.8 Schema 演进（DDL）](#58-schema-演进ddl)
  - [5.9 端到端示例：一条 UPDATE 的旅程](#59-端到端示例一条-update-的旅程)
  - [5.10 恢复与容错](#510-恢复与容错)
  - [5.11 前置条件、边界与常见问题](#511-前置条件边界与常见问题)
- [第 6 章 三者横向对比](#第-6-章-三者横向对比)
  - [6.1 实现机制对比](#61-实现机制对比)
  - [6.2 语义与能力对比](#62-语义与能力对比)
  - [6.3 选型建议](#63-选型建议)
- [第 7 章 常见失败点与排查清单](#第-7-章-常见失败点与排查清单)
- [附录 A 源码索引](#附录-a-源码索引)
- [附录 B 术语表](#附录-b-术语表)

---

# 第 1 章 总览

## 1.1 三个连接器的定位

SeaTunnel 的 MySQL / PostgreSQL / Oracle CDC 都基于同一套 `connector-cdc-base` 增量快照框架，差异集中在三件事：**用哪个 Debezium Connector 抓日志**、**用什么 Offset 表示位点**、**快照与增量如何对齐**。

| 连接器 | `factoryIdentifier` | Source 类 | Debezium Connector | 变更来源 | Offset 类型 | Schema 演进 |
|---|---|---|---|---|---|---|
| MySQL-CDC | `MySQL-CDC` | [MySqlIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java#L58) | `io.debezium.connector.mysql.MySqlConnector` | binlog（ROW 格式） | `BinlogOffset`（file+pos / GTID） | 支持（`SupportSchemaEvolution`） |
| PostgreSQL-CDC | `Postgres-CDC` | [PostgresIncrementalSource.java:56](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSource.java#L56) | `io.debezium.connector.postgresql.PostgresConnector` | WAL 逻辑复制（默认 `pgoutput`） | `LsnOffset`（LSN + txId） | 不支持 |
| Oracle-CDC | `Oracle-CDC` | [OracleIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSource.java#L58) | `io.debezium.connector.oracle.OracleConnector` | Redo Log（LogMiner 解析） | `RedoLogOffset`（SCN） | 支持（`SupportSchemaEvolution`） |

三个 Source 都继承 `IncrementalSource<T, JdbcSourceConfig>`，实现 `SupportParallelism`（Oracle、MySQL 额外实现 `SupportSchemaEvolution`）。

## 1.2 代码地图

| 模块 | 关键路径 | 说明 |
|---|---|---|
| `connector-cdc-base` | `source/IncrementalSource.java` | 增量快照 Source 总编排 |
| | `source/enumerator/` | `IncrementalSourceEnumerator`、`HybridSplitAssigner`、`SnapshotSplitAssigner`、`IncrementalSplitAssigner`、`AbstractJdbcSourceChunkSplitter` |
| | `source/reader/` | `IncrementalSourceReader`、`IncrementalSourceSplitReader`、`IncrementalSourceRecordEmitter`、`external/IncrementalSourceScanFetcher`、`external/IncrementalSourceStreamFetcher` |
| | `source/split/` | `SnapshotSplit`、`IncrementalSplit`、`CompletedSnapshotSplitInfo`、状态类 |
| | `source/offset/` | `Offset`、`OffsetFactory` |
| | `dialect/` | `DataSourceDialect`、`JdbcDataSourceDialect`（方言 SPI） |
| | `config/` | `SourceConfig`、`JdbcSourceConfig`、`StartupConfig`、`StopConfig` |
| | `debezium/` 与 `debezium/row/` | Debezium 反序列化器、`SeaTunnelRowDebeziumDeserializeSchema` |
| | `schema/` | `AbstractSchemaChangeResolver`（Schema 演进） |
| `connector-cdc-mysql` | `source/`、`config/`、`source/offset/`、`source/reader/`、`source/parser/` | MySQL Dialect、`MySqlChunkSplitter`、`MySqlSnapshotFetchTask`、`MySqlBinlogFetchTask`、`BinlogOffset`、自定义 DDL 解析器 |
| | `src/main/java/io/debezium/connector/mysql/` | 从 Debezium 1.9.8 复制并修改的流式读取类（GTID 修复等） |
| `connector-cdc-postgres` | `source/`、`config/`、`option/`、`source/offset/`、`source/reader/` | PostgreSQL Dialect、`PostgresChunkSplitter`、`PostgresSnapshotFetchTask`、`PostgresWalFetchTask`、`LsnOffset` |
| | `src/main/java/io/debezium/connector/postgresql/` | 复制的 `PostgresOffsetContext`、`TypeRegistry`、`CustomPostgresValueConverter` 等 |
| `connector-cdc-oracle` | `source/`、`config/`、`source/offset/`、`source/reader/`、`source/parser/` | Oracle Dialect、`OracleChunkSplitter`、`OracleSnapshotFetchTask`、`OracleRedoLogFetchTask`、`RedoLogOffset`、自定义 DDL 解析器 |
| | `src/main/java/io/debezium/connector/oracle/logminer/` | 修改过的 LogMiner 流式读取、只读 flush 策略、事件处理器 |

## 1.3 版本基线与阅读说明

- 代码基线：`dev` 分支提交 `b2bb2f8d7`（2025-08-20），`pom.xml` 中 `<revision>2.3.12-SNAPSHOT</revision>`。
- Debezium 版本：五（本仓库共七个）CDC 连接器中关系型部分锁定 **Debezium 1.9.8.Final**，并在源码注释中明确标注了复制/修改点。
- 三个连接器的 Option 校验存在“**代码可选值 < 文档描述**”的情况（尤其是 Oracle 的 `startup.mode` / `stop.mode`），本文以代码为准并在第 6 章列明差异。
- 所有行号对应上述提交；若后续升级 SeaTunnel 版本，请以类名为准重新定位。

---

# 第 2 章 共享基座：增量快照框架

## 2.1 设计目标与核心思想

传统的“先锁表做全量快照，再切换到 binlog”的 CDC 方案有两个问题：快照期间阻塞写入、大表无法并行。SeaTunnel 的 CDC 基座采用 **增量快照（Incremental Snapshot）** 思路：

1. **无锁并行快照**：把表按主键区间切成多个 `SnapshotSplit`，多个 Reader 并行执行 `SELECT ... WHERE pk BETWEEN ? AND ?`，不加全局锁。
2. **用 watermark 对齐快照与增量**：每个快照分片读取前后各取一次日志位点（`lowWatermark` / `highWatermark`）。快照期间发生的变更可以通过重读 `[low, high]` 区间的日志来修正/补齐。
3. **增量起始位点可推导**：所有快照分片完成后，增量 `IncrementalSplit` 从“已完成分片 watermark 的最小值”开始消费；`exactly_once=true` 时取最小 `highWatermark`，否则取最小 `lowWatermark`（[IncrementalSplitAssigner.java:219](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L219)）。
4. **状态以 Split 为单位**：Reader 的 checkpoint 状态是 `SnapshotSplitState` / `IncrementalSplitState`，恢复时从 split 的位点继续，而不是从作业级全局位点重来。

> 从代码结构看，这套框架与 Flink CDC 2.x 的增量快照架构高度同源（`IncrementalSource`、`HybridSplitAssigner`、`SnapshotSplit`/`IncrementalSplit`、watermark 去重一一对应），并固定搭载 Debezium 1.9.8。

## 2.2 关键类与职责

| 类 | 职责 | 位置 |
|---|---|---|
| `IncrementalSource` | 创建 Enumerator / Reader、恢复状态、决定 `Boundedness`、产出 `CatalogTable` | [IncrementalSource.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/IncrementalSource.java#L85) |
| `IncrementalSourceEnumerator` | 向 Reader 分配 split、接收完成事件、保存 assigner 状态 | [IncrementalSourceEnumerator.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSourceEnumerator.java) |
| `SplitAssigner` 家族 | `HybridSplitAssigner`（快照+增量）、`SnapshotSplitAssigner`、`IncrementalSplitAssigner` | `source/enumerator/` |
| `ChunkSplitter` | 把一张表按主键切成 `SnapshotSplit` | [AbstractJdbcSourceChunkSplitter.java:52](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/splitter/AbstractJdbcSourceChunkSplitter.java#L52) |
| `DataSourceDialect` | 方言 SPI：发现表、切分、构造 FetchTask、Schema 解析、公用的 JDBC 操作 | [DataSourceDialect.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/dialect/DataSourceDialect.java) |
| `IncrementalSourceReader` | 管理当前 split 状态、上报完成事件、提交位点 | [IncrementalSourceReader.java:62](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceReader.java#L62) |
| `IncrementalSourceSplitReader` | 在同一 Reader 内切换 ScanFetcher / StreamFetcher | [IncrementalSourceSplitReader.java:44](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceSplitReader.java#L44) |
| `IncrementalSourceScanFetcher` | 跑快照分片读取任务、处理 watermark 与 exactly-once 合并 | [IncrementalSourceScanFetcher.java:54](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L54) |
| `IncrementalSourceStreamFetcher` | 跑增量日志读取任务、按 watermark 过滤事件 | [IncrementalSourceStreamFetcher.java:59](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L59) |
| `IncrementalSourceRecordEmitter` | 把 `SourceRecord` 反序列化并推进 split 位点 | [IncrementalSourceRecordEmitter.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceRecordEmitter.java#L63) |
| `SeaTunnelRowDebeziumDeserializeSchema` | 把 Debezium `SourceRecord` 转成 `SeaTunnelRow` 或 `SchemaChangeEvent` | [SeaTunnelRowDebeziumDeserializeSchema.java:66](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/debezium/row/SeaTunnelRowDebeziumDeserializeSchema.java#L66) |
| `AbstractSchemaChangeResolver` | 把 DDL 解析成 `AlterTableColumnsEvent` | [AbstractSchemaChangeResolver.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/schema/AbstractSchemaChangeResolver.java) |

## 2.3 Split 模型

### SnapshotSplit

字段定义见 [SnapshotSplit.java:30](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/split/SnapshotSplit.java#L30)：

| 字段 | 含义 |
|---|---|
| `splitId` | 分片 ID，通常为 `tableId:chunkId` |
| `tableId` | Debezium `TableId` |
| `splitKeyType` | 切分列（主键/唯一键）对应的 `SeaTunnelRowType` |
| `splitStart` / `splitEnd` | 主键区间闭开边界；可为 `null` 表示无下界/上界 |
| `lowWatermark` / `highWatermark` | 读取该分片前后采集到的日志位点；两者都非空表示快照读取完成（`isSnapshotReadFinished()`） |

### IncrementalSplit

字段定义见 [IncrementalSplit.java:33](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/split/IncrementalSplit.java#L33)：

| 字段 | 含义 |
|---|---|
| `tableIds` | 该增量分片负责捕获的表集合 |
| `startupOffset` | 增量起始位点（通常为快照分片 watermark 的最小值） |
| `stopOffset` | 停止位点（由 `stop.mode` 推导，默认 `NO_STOPPING_OFFSET`） |
| `completedSnapshotSplitInfos` | 已完成快照分片的 `splitId + 主键范围 + low/high watermark`，用于 exactly-once 过滤 |
| `historyTableChanges` | Debezium 表结构历史（Schema 变更的序列化结果） |
| `checkpointTables` | 恢复时使用的表结构快照 |

### 状态类

- `SnapshotSplitState`：保存 `lowWatermark`、`highWatermark`（[SnapshotSplitState.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/split/state/SnapshotSplitState.java)）。
- `IncrementalSplitState`：保存 `startupOffset`（随消费逐条推进）、`stopOffset`、`maxSnapshotSplitsHighWatermark`、`enterPureIncrementPhase`（[IncrementalSplitState.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/split/state/IncrementalSplitState.java)）。

## 2.4 枚举器与 SplitAssigner

`IncrementalSource.createEnumerator`（[IncrementalSource.java:233](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/IncrementalSource.java#L233)）先通过 `dataSourceDialect.discoverDataCollections(sourceConfig)` 发现需要捕获的表，然后按启动模式选择分配器：

- `startup.mode = initial` → `HybridSplitAssigner`（先快照后增量）。
- 其他模式（`earliest` / `latest` / `specific` 等）→ 直接 `IncrementalSplitAssigner`。

`restoreEnumerator` 的恢复逻辑：

- **快照阶段 checkpoint**（`HybridPendingSplitsState`）→ 与当前捕获表集合做差集：新增表加入 `remainingTables`，已删除表从状态中剔除，再构造 `HybridSplitAssigner`。
- **增量阶段 checkpoint**（`IncrementalPhaseState`）→ 直接构造 `IncrementalSplitAssigner`，增量分片会基于恢复的 split 状态重建。

```mermaid
flowchart TD
    A["IncrementalSource.createEnumerator"] --> B["discoverDataCollections<br/>发现捕获表"]
    B --> C{"startup.mode == INITIAL ?"}
    C -->|是| D["HybridSplitAssigner<br/>SnapshotSplitAssigner + IncrementalSplitAssigner"]
    C -->|否| E["IncrementalSplitAssigner"]
    D --> F["Enumerator 按 Reader 请求分配 split"]
    E --> F
    F --> G{"还有快照分片?"}
    G -->|有| H["分配 SnapshotSplit"]
    G -->|无| I{"快照阶段已完成<br/>并跨过 checkpoint?"}
    I -->|否| J["等待，不分配增量分片"]
    I -->|是| K["分配 IncrementalSplit"]
```

### 2.4.1 HybridSplitAssigner：快照优先，增量后行

核心逻辑在 [HybridSplitAssigner.java:95](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/HybridSplitAssigner.java#L95)：

```java
// HybridSplitAssigner.java:95-113（节选，附中文说明）
public Optional<SourceSplitBase> getNext() {
    if (!snapshotSplitAssigner.noMoreSplits()) {
        // 1. 优先发快照分片
        return snapshotSplitAssigner.getNext();
    }
    if (!snapshotSplitAssigner.isCompleted()) {
        // 2. 快照分片都发完了，但还没“完成”，等待
        return Optional.empty();
    }
    if (!incrementalSplitAssigner.noMoreSplits()) {
        // 3. 快照阶段完成后，才开始发增量分片
        return incrementalSplitAssigner.getNext();
    }
    return Optional.empty();
}
```

为什么要等快照阶段“完成”而不是“发完”？因为快照分片是并行读的，同一主键区间内如果增量先于快照发出，会产生乱序。`SnapshotSplitAssigner.isCompleted()` 只有在**所有已分配快照分片都读完，并且至少跨过一个完成的 checkpoint** 后才为 `true`（并行度为 1 时可直接完成）：

- `snapshotState` 时若发现所有分片已完成，记录 `checkpointIdToFinish`（[SnapshotSplitAssigner.java:247](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/SnapshotSplitAssigner.java#L247) 附近）。
- `notifyCheckpointComplete` 时，`checkpointId >= checkpointIdToFinish` 才把 `assignerCompleted` 置为 `true`（[SnapshotSplitAssigner.java:254](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/SnapshotSplitAssigner.java#L254) 附近）。

### 2.4.2 SnapshotSplitAssigner：按需切分整表

`SnapshotSplitAssigner.getNext()`（[SnapshotSplitAssigner.java:168](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/SnapshotSplitAssigner.java#L168)）不预先生成全部表的 chunk，而是：

1. 如果 `remainingSplits` 非空，弹出一个返回；
2. 否则从 `remainingTables` 取下一张表，调用 `chunkSplitter.generateSplits(nextTable)` 切出全部快照分片放入 `remainingSplits`，并记录到 `alreadyProcessedTables`，再递归返回一个 split。

`onCompletedSplits` 收集 Reader 上报的 `SnapshotSplitWatermark`，当 `remainingTables`、`remainingSplits` 为空且 `assignedSplits` 全部有完成记录时，认为所有分片已完成。

### 2.4.3 IncrementalSplitAssigner：增量起始位点与去重信息

`createIncrementalSplit`（[IncrementalSplitAssigner.java:204](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L204)）做三件事：

1. 把捕获表按 `i % incrementalParallelism` 轮询分给 `incrementalParallelism` 个增量分片；
2. 计算增量起始位点：遍历该分片负责的每个快照分片，`exactly_once=true` 取 `highWatermark`，否则取 `lowWatermark`，再在所有分片中取最小值；
3. 把每个快照分片的 `splitId / tableId / 主键范围 / low+high watermark` 打包成 `CompletedSnapshotSplitInfo` 放入增量分片。

```java
// IncrementalSplitAssigner.java:219-227（节选）
Offset splitOffset =
        sourceConfig.isExactlyOnce()
                ? splitWatermark.getHighWatermark()
                : splitWatermark.getLowWatermark();
if (minOffset == null || splitOffset.isBefore(minOffset)) {
    minOffset = splitOffset;
}
```

若没有任何快照分片（例如 `earliest` / `latest` / `specific` 启动），`minOffset` 为空，起始位点回退到 `sourceConfig.getStartupConfig().getStartupOffset(offsetFactory)`。

## 2.5 ChunkSplitter：表如何切成快照分片

入口 [AbstractJdbcSourceChunkSplitter.java:64](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/splitter/AbstractJdbcSourceChunkSplitter.java#L64)，流程如下：

1. **选切分列**（`getSplitColumn`，[AbstractJdbcSourceChunkSplitter.java:384](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/splitter/AbstractJdbcSourceChunkSplitter.java#L384)）：
   - 优先使用用户通过 `table-names-config` 配置的 `snapshotSplitColumn`，但必须是唯一键且类型可均匀切分（TINYINT/SMALLINT/INT/BIGINT/DECIMAL/STRING）；
   - 否则从主键中挑一个可均匀切分的列；
   - 再否则从唯一键中挑；
   - 都没有则返回 `null`：`exactly_once=true` 直接抛 `UnsupportedOperationException`；否则退化为**单分片全表扫描**。
2. **查最小/最大值**：`queryMinMax`（MySQL 走 `MySqlUtils`、PostgreSQL 走 `PostgresUtils`、Oracle 走 `OracleUtils`）。
   - 最小或最大为 `null`、或两者相等 → 整个表一个 `ChunkRange.all()`。
3. **估算行数与分布因子**：
   - `approximateRowCnt`：MySQL 用 `SHOW TABLE STATUS`（[MySqlUtils.java:75](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlUtils.java#L75)），PostgreSQL 用 `pg_class.reltuples`（[PostgresUtils.java:87](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresUtils.java#L87)），Oracle 用 `all_tables.NUM_ROWS`（可选先 `analyze table ... compute statistics`，或 `use_select_count` 走 `count(*)`，[OracleUtils.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleUtils.java#L85)）。
   - `distributionFactor = (max - min + 1) / approximateRowCnt`（[AbstractJdbcSourceChunkSplitter.java:343](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/splitter/AbstractJdbcSourceChunkSplitter.java#L343)）。
4. **选择切分策略**（[AbstractJdbcSourceChunkSplitter.java:149](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/splitter/AbstractJdbcSourceChunkSplitter.java#L149)）：
   - 分布因子落在 `[distributionFactorLower, distributionFactorUpper]` 内 → `splitEvenlySizedChunks`，按数值步长均匀切；
   - 分布不均且 `sampleShardingThreshold < approximateRowCnt / chunkSize` → `efficientShardingThroughSampling`：按 `1 / inverse-sampling.rate` 采样出锚点再分片（`inverse-sampling.rate` 大于 `chunkSize` 时，本次计算会把逆采样率压到 `chunkSize`）；
   - 其他情况 → `splitUnevenlySizedChunks`，不断 `queryNextChunkMax` 求下一片的最大值（`SELECT MAX(col) FROM (SELECT col FROM t WHERE col >= ? ORDER BY col LIMIT chunkSize)` 形式）。

```mermaid
flowchart TD
    A["generateSplits(tableId)"] --> B["获取切分列 getSplitColumn"]
    B --> C{"切分列存在?"}
    C -->|否| D{"exactly_once?"}
    D -->|是| E["抛 UnsupportedOperationException"]
    D -->|否| F["单个全表 SnapshotSplit"]
    C -->|是| G["queryMinMax"]
    G --> H{"min/max 为空或相等?"}
    H -->|是| F
    H -->|否| I["估算行数 approximateRowCnt"]
    I --> J["distributionFactor = (max-min+1)/rowCount"]
    J --> K{"在 lower/upper 区间内?"}
    K -->|是| L["splitEvenlySizedChunks<br/>动态步长均匀切分"]
    K -->|否| M{"行数/chunkSize > sampleShardingThreshold?"}
    M -->|是| N["efficientShardingThroughSampling<br/>采样锚点分片"]
    M -->|否| O["splitUnevenlySizedChunks<br/>逐步求下一片最大值"]
```

相关默认值（[SourceOptions.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/option/SourceOptions.java) 与 [JdbcSourceOptions.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/option/JdbcSourceOptions.java)）：

| 选项 | 默认值 | 说明 |
|---|---|---|
| `snapshot.split.size` | `8096` | 快照分片的目标行数 |
| `snapshot.fetch.size` | `1024` | 快照查询每次 fetch 的行数 |
| `incremental.parallelism` | `1` | 增量阶段的 Reader 并行度 |
| `chunk-key.even-distribution.factor.upper-bound` | `1000` | 分布因子上界 |
| `chunk-key.even-distribution.factor.lower-bound` | `0.05` | 分布因子下界 |
| `sample-sharding.threshold` | `1000` | 触发采样分片的分片数阈值 |
| `inverse-sampling.rate` | `1000` | 采样率的倒数（默认 `1/1000`） |

## 2.6 Reader / Fetcher / Watermark

### 2.6.1 IncrementalSourceReader

`IncrementalSource.createReader`（[IncrementalSource.java:201](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/IncrementalSource.java#L201)）为每个 Reader 创建独立的 `SourceConfig`：

```java
// IncrementalSource.java:203-217（节选）
C sourceConfig = configFactory.create(readerContext.getIndexOfSubtask());
BlockingQueue<RecordsWithSplitIds<SourceRecords>> elementsQueue = new LinkedBlockingQueue<>(2);
SchemaChangeResolver schemaChangeResolver = deserializationSchema.getSchemaChangeResolver();
Supplier<IncrementalSourceSplitReader<C>> splitReaderSupplier =
        () -> new IncrementalSourceSplitReader<>(
                readerContext.getIndexOfSubtask(), dataSourceDialect, sourceConfig, schemaChangeResolver);
return new IncrementalSourceReader<>(
        dataSourceDialect, elementsQueue, splitReaderSupplier,
        createRecordEmitter(sourceConfig, readerContext),
        new SourceReaderOptions(readonlyConfig), readerContext, sourceConfig, deserializationSchema);
```

`configFactory.create(subtaskIndex)` 是“每 Reader 差异化配置”的入口：MySQL 用它为每个 Reader 分配唯一 `server-id`（`server-id` 支持范围），PostgreSQL 用它设置独立的复制连接，Oracle 用它初始化自己的连接参数。

`IncrementalSourceReader` 的关键行为（[IncrementalSourceReader.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceReader.java)）：

- `addSplits`：如果收到的 `SnapshotSplit` 已经是 `isSnapshotReadFinished()`（恢复场景下从状态恢复的已完成分片），不重复读，直接放进 `finishedUnackedSplits` 并再次上报给 Enumerator。
- `onSplitFinished`：只有快照分片会“结束”；增量分片是长跑任务。每完成一个快照分片，就把 `splitId + lowWatermark + highWatermark` 通过 `CompletedSnapshotSplitsReportEvent` 发给 Enumerator（[IncrementalSourceReader.java:193](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceReader.java#L193) 附近）。
- `snapshotState`：正常合并 `super.snapshotState`，并把尚未确认完成的快照分片补进状态，避免“已经读完但 Enumerator 还没收到上报”时丢进度；若当前已进入增量阶段（状态中只有一个 `IncrementalSplit`），记录 `snapshotChangeLogOffset = incrementalSplit.getStartupOffset()`，供 `notifyCheckpointComplete` 时调用 `dataSourceDialect.commitChangeLogOffset(...)`（[IncrementalSourceReader.java:125](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceReader.java#L125)）。

### 2.6.2 IncrementalSourceSplitReader：扫描到流式的切换

[IncrementalSourceSplitReader.java:114](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceSplitReader.java#L114) 的 `checkSplitOrStartNext()` 决定当前用哪个 Fetcher：

- 若当前是 `IncrementalSourceStreamFetcher`：**保持不变**，增量流一直读到结束（例如 `stop.mode` 到达）。
- 当前 Fetcher 结束（`canAssignNextSplit()`）时取下一个 split：
  - 下一个是 `SnapshotSplit` → 若当前没有 Fetcher 则新建 `IncrementalSourceScanFetcher`；
  - 下一个是 `IncrementalSplit` → 关闭快照 Fetcher，新建 `IncrementalSourceStreamFetcher`；
  - 构造 `FetchTask` 的入口是 `dataSourceDialect.createFetchTask(split)`（MySQL 返回 `MySqlSnapshotFetchTask` / `MySqlBinlogFetchTask`；PostgreSQL 返回 `PostgresSnapshotFetchTask` / `PostgresWalFetchTask`；Oracle 返回 `OracleSnapshotFetchTask` / `OracleRedoLogFetchTask`）。

### 2.6.3 IncrementalSourceScanFetcher：快照读取的两种模式

ScanFetcher 把快照读取任务丢进单线程执行器（线程名 `debezium-snapshot-reader-<subtaskId>`），然后从 `ChangeEventQueue` 里轮询 `DataChangeEvent`。它区分两种模式（[IncrementalSourceScanFetcher.java:115](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L115)）：

**非 exactly-once**（`pollSplitRecordsIfNotExactlyOnce`，第 130 行）：

```text
输入: [low watermark][snapshot records...][high watermark]
输出: 一次性返回整批记录，遇到 high watermark 结束
```

**exactly-once**（`pollSplitRecordsIfExactlyOnce`，[IncrementalSourceScanFetcher.java:148](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L148)）：

```java
// IncrementalSourceScanFetcher.java:148-155（节选，注释为原文）
public Iterator<SourceRecords> pollSplitRecordsIfExactlyOnce() throws InterruptedException {
    // eg:
    // data input: [low watermark event][snapshot events][high watermark event][change
    // events][end watermark event]
    // data output: [low watermark event][normalized events][high watermark event]
```

具体做法：

1. 读到 `lowWatermark` 后先缓存；读到 `highWatermark` 之前的快照记录全部放入 `outputBuffer`（key 为 `Struct` 主键）；
2. `highWatermark` 之后进入“日志回补”段：对每条变更记录，若落在当前 chunk 的主键区间内，调用 `taskContext.rewriteOutputBuffer(outputBuffer, record)` 用变更后的记录覆盖/补充缓冲区；
3. 读到 `end watermark` 结束，输出 `[lowWatermark, 合并后的记录..., highWatermark]`。

> 注意：这个“日志回补段”是否真的有数据，取决于各连接器的 `SnapshotFetchTask` 是否实现了回补任务的执行。MySQL 与 Oracle 实现了真正的回补；PostgreSQL 目前是 TODO（见 4.5 节）。

### 2.6.4 IncrementalSourceStreamFetcher：增量过滤与 exactly-once

`IncrementalSourceStreamFetcher` 在 `submitTask` 时调用 `configureFilter()`（[IncrementalSourceStreamFetcher.java:267](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L267)）做两件事：

- 记录 `splitStartWatermark = currentIncrementalSplit.getStartupOffset()`；
- 计算每张表的 `maxSplitHighWatermark`：取该表所有已完成快照分片的 `highWatermark` 与增量起始位点的较大值，并保存在 `finishedSplitsInfo`。

每条 `SourceRecord` 是否向上游发射，由 `shouldEmit` 决定（[IncrementalSourceStreamFetcher.java:221](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L221)）：

- **非 exactly-once**：只要记录位点 `isAfter(splitStartWatermark)` 就发；
- **exactly-once**：
  1. 若该表已经进入“纯增量阶段”（位点 >= 该表 `maxSplitHighWatermark`，或之前判断过）→ 全部发；
  2. 否则遍历 `finishedSplitsInfo` 中该表的所有快照分片：若记录的主键落在该分片区间内，且记录位点 > 该分片的 `highWatermark` → 发；
  3. 其余记录丢弃（快照阶段已经覆盖，或者由快照分片自己的回补段处理）。

当某张表首次达到 `maxSplitHighWatermark` 时，`hasEnterPureBinlogPhase` 会把该表加入 `pureBinlogPhaseTables`，此后不再做 per-split 区间判断。

除此之外，`SchemaChangeStreamSplitter` 会把流中的事件按 Schema 变更切块，并在变更前后插入 `SCHEMA_CHANGE_BEFORE_WATERMARK` / `SCHEMA_CHANGE_AFTER_WATERMARK`，保证 Schema 事件与数据事件在 checkpoints 中的顺序一致（[IncrementalSourceStreamFetcher.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java) 中的 `SchemaChangeStreamSplitter`）。

### 2.6.5 快照到增量的完整时序

```mermaid
sequenceDiagram
    autonumber
    participant E as Enumerator
    participant RS as SnapshotSplitAssigner
    participant RI as IncrementalSplitAssigner
    participant R as Reader
    participant SF as ScanFetcher
    participant ST as StreamFetcher
    participant EM as RecordEmitter
    participant D as Deserializer

    E->>RS: getNext() 分配 SnapshotSplit
    E->>R: assignSplit(snapshotSplit)
    R->>SF: submitTask(SnapshotFetchTask)
    SF->>SF: 取 lowWatermark -> 读取快照数据 -> 取 highWatermark
    SF-->>EM: SourceRecords(low, snapshot..., high)
    EM->>D: deserialize 每条记录
    D-->>EM: SeaTunnelRow
    EM-->>R: emit
    R->>E: CompletedSnapshotSplitsReportEvent(splitId, low, high)
    E->>RS: onCompletedSplits(watermarks)
    Note over RS: 等所有分片完成 + checkpoint 完成
    E->>RI: getNext() 创建 IncrementalSplit
    Note over RI: startupOffset = min(exactlyOnce ? high : low)
    E->>R: assignSplit(incrementalSplit)
    R->>ST: 关闭 ScanFetcher, 创建 StreamFetcher
    ST->>ST: configureFilter 计算 maxSplitHighWatermark
    ST-->>EM: SourceRecords(change events...)
    EM->>D: deserialize
    D-->>EM: SeaTunnelRow
    EM-->>R: emit, 更新 IncrementalSplitState.startupOffset
```

## 2.7 RecordEmitter：位点推进与状态更新

`IncrementalSourceRecordEmitter.emitRecord` 逐条遍历 `SourceRecords`，`processElement`（[IncrementalSourceRecordEmitter.java:130](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceRecordEmitter.java#L130)）按记录类型处理：

| 记录类型 | 对状态的影响 | 是否发给下游 |
|---|---|---|
| LOW / HIGH watermark | `SnapshotSplitState.setLowWatermark / setHighWatermark` | 否（仅状态） |
| SCHEMA_CHANGE_BEFORE / AFTER watermark | 无 | 是（透传为 `markSchemaChangeBeforeCheckpoint` / `markSchemaChangeAfterCheckpoint`） |
| Schema 变更事件（增量阶段） | 更新 `IncrementalSplitState.startupOffset` 为当前位点 | 是（`SchemaChangeEvent`） |
| 数据变更 / heartbeat（增量阶段） | 更新 `IncrementalSplitState.startupOffset` 为当前位点 | 是（`SeaTunnelRow`） |
| 其他 | 无 | 是 |

关键点：

1. **位点随记录推进**：增量阶段的 `startupOffset` 在每条数据记录被反序列化前就会更新为这条记录在日志中的位点，因此 checkpoint 快照状态时保存的就是“已消费到的位置”。
2. **纯增量阶段切换**：`markEnterPureIncrementPhase`（[IncrementalSourceRecordEmitter.java:159](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceRecordEmitter.java#L159)）在增量记录位点达到 `maxSnapshotSplitsHighWatermark` 后，清空 `completedSnapshotSplitInfos`，并发送 `CompletedSnapshotPhaseEvent` 给 Enumerator，Enumerator 让两个 Assigner 清理对应的已完成快照记录。
3. **延迟指标**：反序列化时计算 `fetchTimestamp - messageTimestamp` 作为 delay，写入 `event_time` 与 `delay` 元数据列（`CommonOptions.EVENT_TIME` / `CommonOptions.DELAY`）。

## 2.8 数据反序列化与 Schema 演进

### 2.8.1 数据事件 → SeaTunnelRow

`SeaTunnelRowDebeziumDeserializeSchema.deserialize`（[SeaTunnelRowDebeziumDeserializeSchema.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/debezium/row/SeaTunnelRowDebeziumDeserializeSchema.java#L99)）的分支：

```text
isSchemaChangeBeforeWatermarkEvent -> collector.markSchemaChangeBeforeCheckpoint()
isSchemaChangeAfterWatermarkEvent  -> collector.markSchemaChangeAfterCheckpoint()
isSchemaChangeEvent                -> deserializeSchemaChangeRecord()
isDataChangeRecord                 -> deserializeDataChangeRecord()
其他                                -> 跳过
```

`deserializeDataChangeRecord` 按 Debezium `Envelope.Operation` 映射 `RowKind`：

| Debezium 操作 | 输出 |
|---|---|
| `CREATE` / `READ` | 1 条 `INSERT`（来自 `after`） |
| `DELETE` | 1 条 `DELETE`（来自 `before`） |
| `UPDATE` | 2 条：`UPDATE_BEFORE`（`before`）+ `UPDATE_AFTER`（`after`） |

每条 `SeaTunnelRow` 都会设置 `tableId`、`RowKind` 以及 `event_time`、`delay` 元数据。

### 2.8.2 Schema 演进流程

仅 MySQL 与 Oracle 实现了 `SupportSchemaEvolution`，共同依赖 `AbstractSchemaChangeResolver`：

```mermaid
flowchart TD
    A["SchemaChangeEvent 的 SourceRecord"] --> B["recordEmitter 投递给 Deserializer"]
    B --> C["deserializeSchemaChangeRecord"]
    C --> D["schemaChangeResolver.resolve(record, tables)"]
    D --> E{"support(record)?<br/>DDL 含 ALTER TABLE 且 tableChanges 非空"}
    E -->|否| F["返回 null, 跳过"]
    E -->|是| G["方言自定义 DDL 解析器<br/>CustomMySqlAntlrDdlParser / CustomOracleAntlrDdlParser"]
    G --> H["生成 AlterTableColumnEvent 列表<br/>add/drop/rename/modify column"]
    H --> I["包装为 AlterTableColumnsEvent<br/>附带 changeBefore / changeAfter"]
    I --> J["对 tables 中 CatalogTable 应用 TableSchemaChangeHandler"]
    J --> K["重建 tableRowConverters"]
    K --> L["collector.collect(schemaChangeEvent)<br/>向下游发送 DDL 事件"]
```

`AbstractSchemaChangeResolver.support` 只识别包含 `ALTER TABLE` 的 DDL，且 Debezium 解析出的 `tableChanges` 必须非空（[AbstractSchemaChangeResolver.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/schema/AbstractSchemaChangeResolver.java)）。解析出的 `AlterTableColumnsEvent` 会被 `deserializeSchemaChangeRecord` 应用到当前维护的 `tables` 列表，并重建行转换器；随后 collector 把 `SchemaChangeEvent` 发往下游（由 Sink 决定如何执行 schema 变更）。

官方文档说明当前仅支持 `add column`、`drop column`、`rename column`、`modify column` 四类（见 `MySQL-CDC.md` 与 `Oracle-CDC.md` 的 `schema-changes.enabled` 说明）。

## 2.9 配置与语义速查

### 2.9.1 公共选项

| 选项 | 默认值 | 作用 |
|---|---|---|
| `startup.mode` | `INITIAL` | 启动模式：`initial` / `earliest` / `latest` / `specific` / `timestamp`（各连接器可选值不同） |
| `stop.mode` | `NEVER` | 停止模式：`never` / `latest` / `specific` / `timestamp`（各连接器可选值不同） |
| `exactly_once` | `false` | 是否开启 exactly-once 语义（依赖回填 + watermark 过滤） |
| `format` | `default` | `default`（SeaTunnelRow）/ `compatible_debezium_json` |
| `schema-changes.enabled` | `false` | 是否把 DDL 变更发往下游（MySQL/Oracle 支持） |
| `debezium` | 无 | 透传给 Debezium 的原生配置（`dbzProperties`） |
| `snapshot.split.size` | `8096` | 快照分片目标行数 |
| `snapshot.fetch.size` | `1024` | 快照读取 fetch 大小 |
| `incremental.parallelism` | `1` | 增量读取并行度 |

### 2.9.2 各连接器实际可选模式（以代码 `SingleChoiceOption` 为准）

| 连接器 | `startup.mode` | `stop.mode` |
|---|---|---|
| MySQL | `INITIAL` / `EARLIEST` / `LATEST` / `SPECIFIC` | `LATEST` / `SPECIFIC` / `NEVER` |
| PostgreSQL | `INITIAL` / `EARLIEST` / `LATEST` | `NEVER` |
| Oracle | `INITIAL` / `LATEST` | `NEVER` |
| SQL Server（对照） | `INITIAL` / `EARLIEST` / `LATEST` | `NEVER` |
| MongoDB（对照） | `INITIAL` / `TIMESTAMP` | `NEVER` |

> Oracle 的选项描述与文档仍写到 `earliest` / `timestamp` / `specific`，但 `OracleSourceOptions` 的 `singleChoice` 实际只列了 `INITIAL`、`LATEST`（[OracleSourceOptions.java:31](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L31)），以配置校验时实际可选值为准。

### 2.9.3 `exactly_once` 的语义边界

- `exactly_once=true` 时：
  - 快照分片必须能选出可切分的主键/唯一键，否则启动报错；
  - 快照分片读取时的队列容量被设为 `Integer.MAX_VALUE`，缓冲整个快照分片的输出（[MySqlSourceFetchTaskContext.java:136](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L136) 附近；PostgreSQL / Oracle 的 FetchTaskContext 同理）；
  - 增量起始位点取所有快照分片 `highWatermark` 的最小值；
- 最终一致性仍依赖引擎的 checkpoint 机制：位点保存在 split 状态里，算子恢复时从最近一次成功 checkpoint 的状态重建。

## 2.10 设计目的与权衡

| 设计点 | 目的 | 代价 / 边界 |
|---|---|---|
| 按主键区间切分快照 | 多 Reader 并行读、不锁表、可断点续传 | 切分键分布高度不均时需要采样分片；无合适主键/唯一键时退化为单分片（并禁止 exactly_once） |
| low/high watermark | 用日志位点界定“快照期间可能不一致的窗口” | 每个快照分片需要读取两次位点；跨库位点类型必须可比较（每种 Offset 实现自己的 `compareTo`） |
| 快照完成后等待 checkpoint 才放行增量 | 保证并行快照全部确认完成后才分配增量，避免乱序 | 增加一个 checkpoint 周期延迟（并行度 > 1 时）；并行度为 1 可直接完成 |
| exactly-once 回填 + watermark 过滤 | 对同一主键区间，用日志回放把快照读取期间的变更合并进输出，避免漏/重 | 需要缓冲整片快照数据；依赖各连接器真正实现回填（PostgreSQL 当前为 TODO）；需要主键/唯一键 |
| Split 级状态而非全局位点 | 失败只回滚受影响的 split；可恢复任意 split 进度 | 状态数量与分片数成正比；Split State 序列化要带上 schema change history（`historyTableChanges`） |
| 方言 SPI（`DataSourceDialect`） | 同一套分配/读取框架复用于 MySQL、PostgreSQL、Oracle，甚至 MongoDB | 方言需自行实现表发现、切分 SQL、FetchTask、Schema 解析、位点提交等 |
| Schema 以 `ALTER TABLE` 白名单解析 | 把 DDL 转成 `SchemaChangeEvent` 驱动下游演进 | 只支持 4 类列变更；DDL 复杂时解析失败会跳过（catch 后 warn，不中断作业） |

---

# 第 3 章 MySQL-CDC 原理与流程

## 3.1 总览

MySQL-CDC 的实现 = **Debezium `MySqlConnector`（binlog）+ SeaTunnel 增量快照框架**。

- Source 类：[MySqlIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java#L58)，标识 `MySQL-CDC`，实现 `SupportParallelism` 与 `SupportSchemaEvolution`。
- 工厂：[MySqlIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSourceFactory.java) 负责 `OptionRule` 校验与创建/恢复 Source。
- 关键类：

| 类 | 作用 | 位置 |
|---|---|---|
| `MySqlIncrementalSource` | 组装 `MySqlSourceConfigFactory`、`MySqlDialect`、`BinlogOffsetFactory`、反序列化器 | [MySqlIncrementalSource.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java) |
| `MySqlDialect` | 发现表、查表结构、创建 `MySqlChunkSplitter` 与两种 FetchTask | [MySqlDialect.java:53](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlDialect.java#L53) |
| `MySqlChunkSplitter` | 继承通用切分算法，提供 MySQL 的 min/max、采样、近似行数 SQL | [MySqlChunkSplitter.java:39](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/enumerator/MySqlChunkSplitter.java#L39) |
| `MySqlSourceFetchTaskContext` | 每个 split 的 Debezium 上下文：连接、`BinaryLogClient`、Schema、offset、队列、dispatcher | [MySqlSourceFetchTaskContext.java:83](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L83) |
| `MySqlSnapshotFetchTask` | 快照分片读取；exactly-once 时执行 binlog 回填 | [MySqlSnapshotFetchTask.java:44](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotFetchTask.java#L44) |
| `MySqlSnapshotSplitReadTask` | 低/高 watermark 采集 + 分片 `SELECT` 扫描 | [MySqlSnapshotSplitReadTask.java:66](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotSplitReadTask.java#L66) |
| `MySqlBinlogFetchTask` | 增量分片读取；内部类 `MySqlBinlogSplitReadTask` 支持有界回填 | [MySqlBinlogFetchTask.java:54](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L54) |
| `BinlogOffset` / `BinlogOffsetFactory` | 位点模型与构造 | [BinlogOffset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/offset/BinlogOffset.java) |
| `MySqlSchemaChangeResolver` + `CustomMySqlAntlrDdlParser` | 把 DDL 转成 `AlterTableColumnsEvent` | [MySqlSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSchemaChangeResolver.java#L32) |
| `MySqlStreamingChangeEventSource` / `GtidUtils` | 从 Debezium 1.9.8 复制并修改的 binlog 流式读取与 GTID 修复 | [MySqlStreamingChangeEventSource.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/MySqlStreamingChangeEventSource.java#L99) |

## 3.2 连接与 Debezium 配置装配

`MySqlSourceConfigFactory.create(int subtask)` 把 SeaTunnel 配置翻译成 Debezium 属性（[MySqlSourceConfigFactory.java:60](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/config/MySqlSourceConfigFactory.java#L60) 起）：

```java
// MySqlSourceConfigFactory.java:60-90（节选，注释为原文）
props.setProperty("database.server.name", "mysql_binlog_source");
props.setProperty("database.hostname", checkNotNull(hostname));
props.setProperty("database.user", checkNotNull(username));
props.setProperty("database.password", checkNotNull(password));
props.setProperty("database.port", String.valueOf(port));
props.setProperty("database.fetchSize", String.valueOf(fetchSize));
props.setProperty("database.responseBuffering", "adaptive");
props.setProperty("database.serverTimezone", serverTimeZone);

// database history
props.setProperty("database.history", EmbeddedDatabaseHistory.class.getCanonicalName());
props.setProperty("database.history.instance.name", UUID.randomUUID() + "_" + subtaskId);
props.setProperty("database.history.skip.unparseable.ddl", String.valueOf(true));
props.setProperty("database.history.refer.ddl", String.valueOf(true));

props.setProperty("connect.timeout.ms", String.valueOf(connectTimeoutMillis));
// setting debezium capture mysql ddl
props.setProperty(SCHEMA_CHANGE_KEY, String.valueOf(schemaChangeEnabled));
// disable the offset flush totally
props.setProperty("offset.flush.interval.ms", String.valueOf(Long.MAX_VALUE));
// disable tombstones
props.setProperty("tombstones.on.delete", String.valueOf(false));
// use "precise" mode to avoid losing precision for unsigned bigint > 2^63
props.put("bigint.unsigned.handling.mode", "precise");
```

| 配置 | 含义 / 设计意图 |
|---|---|
| `database.server.name = mysql_binlog_source` | 固定逻辑名，作为 Debezium topic/partition 前缀 |
| `database.history = EmbeddedDatabaseHistory` | 表结构历史保存在内存中（按 `instance.name` 注册），不是 Kafa/文件；每个 split 的上下文在启动时用 `registerDatabaseHistory` 重新灌入 |
| `database.history.instance.name = UUID_subtaskId` | 每个 Reader 子任务独立实例，避免并发实例互相覆盖 |
| `offset.flush.interval.ms = Long.MAX_VALUE` | 关闭 Debezium 自身的 offset 落盘/提交；位点由 SeaTunnel 的 Split State 管理 |
| `include.schema.changes` | 是否捕获并发送 DDL，对应 `schema-changes.enabled` |
| `tombstones.on.delete = false` | 不发送 delete tombstone 事件 |
| `bigint.unsigned.handling.mode = precise` | 无符号 BIGINT 用 `BigDecimal` 精确表示，避免超出 `Long` 精度 |
| `database.server.id.range` / `database.server.id` | `server-id` 支持范围写法，`ServerIdRange.getServerId(subtaskId)` 为每个 Reader 分配唯一 id（[MySqlSourceConfigFactory.java:91](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/config/MySqlSourceConfigFactory.java#L91)） |
| `database.include.list` / `table.include.list` | 由 `database-names` / `table-names` 或对应的 pattern 配置转换而来 |
| `debezium` 透传 | 用户的 `dbzProperties` 在最后 `props.putAll`，可覆盖上述默认值 |

`MySqlSourceFetchTaskContext.configure(split)`（[MySqlSourceFetchTaskContext.java:112](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L112) 附近）会：

1. `super.registerDatabaseHistory(sourceSplitBase, connection)` 注册表结构历史：

   - 快照分片：用 `dialect.queryTableSchema` 查询当前表结构；
   - 增量分片：优先用 `IncrementalSplit.historyTableChanges` 反序列化出的 TableChange，缺失时查询当前表结构（[JdbcSourceFetchTaskContext.java:167](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java#L167)）。
2. 创建 `MySqlDatabaseSchema`、`MySqlOffsetContext`（用 `MySqlOffsetContext.Loader` 根据 split 起点加载）。
3. `validateAndLoadDatabaseHistory`：把历史与当前 schema 对齐，供 Debezium 反序列化使用。
4. 构造 `ChangeEventQueue`：当 split 是快照分片且 `exactly_once=true` 时，容量设为 `Integer.MAX_VALUE`（[MySqlSourceFetchTaskContext.java:136](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L136)），以便把整片快照与回补记录合并后再输出。

## 3.3 表发现与快照分片

- `MySqlDialect.discoverDataCollections`（[MySqlDialect.java:94](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlDialect.java#L94)）通过 `TableDiscoveryUtils.listTables(jdbcConnection, tableFilters)` 列出满足 `database.include.list` / `table.include.list` 的表。
- 切分由 `MySqlChunkSplitter` 完成（继承 `AbstractJdbcSourceChunkSplitter`，算法见 2.5 节）：
  - `queryMinMax` / `queryMin` / `queryNextChunkMax` → `MySqlUtils`；
  - `queryApproximateRowCnt` → `SHOW TABLE STATUS LIKE 'table'`（[MySqlUtils.java:75](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlUtils.java#L75)）；
  - `buildSplitScanQuery` → `SELECT ... FROM table WHERE pk >= ? AND pk < ?` 形式；
  - `fromDbzColumn` → `MySqlTypeUtils` 类型映射。
- `MySqlDialect.createFetchTask`（[MySqlDialect.java:120](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlDialect.java#L120)）：

```java
// MySqlDialect.java:120-128（节选）
if (sourceSplitBase.isSnapshotSplit()) {
    return new MySqlSnapshotFetchTask(sourceSplitBase.asSnapshotSplit());
} else {
    return new MySqlBinlogFetchTask(sourceSplitBase.asIncrementalSplit());
}
```

## 3.4 快照阶段：low/high watermark 的产生

`MySqlSnapshotSplitReadTask` 继承 Debezium 的 `AbstractSnapshotChangeEventSource`，重写了 `doExecute`（[MySqlSnapshotSplitReadTask.java:127](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotSplitReadTask.java#L127)）：

```java
// MySqlSnapshotSplitReadTask.java:137-160（节选，注释为中文说明）
final BinlogOffset lowWatermark = currentBinlogOffset(jdbcConnection);   // SELECT SHOW MASTER STATUS 等价
((SnapshotSplitChangeEventSourceContext) context).setLowWatermark(lowWatermark);
dispatcher.dispatchWatermarkEvent(
        ctx.partition.getSourcePartition(), snapshotSplit, lowWatermark, WatermarkKind.LOW);

// Snapshot step 2 - Snapshotting data
createDataEvents(ctx, snapshotSplit.getTableId());

final BinlogOffset highWatermark = currentBinlogOffset(jdbcConnection);
((SnapshotSplitChangeEventSourceContext) context).setHighWatermark(highWatermark);
dispatcher.dispatchWatermarkEvent(
        ctx.partition.getSourcePartition(), snapshotSplit, highWatermark, WatermarkKind.HIGH);
```

具体步骤：

1. **low watermark**：用 JDBC 连接执行 `SHOW MASTER STATUS`（通过 `MySqlConnectionUtils.currentBinlogOffset`）得到当前 binlog 文件与位置，包装成 `BinlogOffset`，以 `WatermarkKind.LOW` 投递到 `ChangeEventQueue`。
2. **快照读**：`createDataEvents` → `createDataEventsForTable`：

   - 用 `MySqlUtils.buildSplitScanQuery` 生成分片查询 SQL（根据 `splitStart` / `splitEnd` 是否为空拼接下界/上界条件）；
   - `readTableSplitDataStatement` 执行 `PreparedStatement`，设置 `fetchSize`；
   - 每行通过 Debezium `ColumnUtils` / `readField` 读成 `Object[]`，交给 `snapshotReceiver` 产出 Debezium `SourceRecord`（`op = r`，即 READ 事件）。

3. **high watermark**：数据扫描结束后再次取 `currentBinlogOffset`，以 `WatermarkKind.HIGH` 投递。

之后：

- **非 exactly-once**：`MySqlSnapshotFetchTask` 到此结束（`taskRunning = false`）；ScanFetcher 读到 `HIGH` 即结束当前分片。
- **exactly-once**：继续进入 3.5 节的回填流程。

```mermaid
sequenceDiagram
    autonumber
    participant SF as ScanFetcher
    participant T as MySqlSnapshotSplitReadTask
    participant DB as MySQL
    participant Q as ChangeEventQueue
    participant BF as MySqlBinlogSplitReadTask
    participant FS as IncrementalSourceScanFetcher

    SF->>T: execute(context)
    T->>DB: SHOW MASTER STATUS (low)
    T->>Q: WatermarkEvent(LOW, binlogOffset)
    T->>DB: SELECT ... WHERE pk >= ? AND pk < ?
    loop 每一行
        DB-->>T: row
        T->>Q: SourceRecord(op=r)
    end
    T->>DB: SHOW MASTER STATUS (high)
    T->>Q: WatermarkEvent(HIGH, binlogOffset)
    alt exactly_once = true 且 low != high
        T->>BF: execute(backfillSplit[low, high])
        BF->>Q: SourceRecord(update/insert/delete in [low, high])
        BF->>Q: WatermarkEvent(END, high)
    end
    FS->>Q: poll records
    FS->>FS: exactly-once: 用回补记录重写 outputBuffer<br/>输出 [LOW, normalized..., HIGH]
    FS-->>SF: SourceRecords
```

## 3.5 exactly_once 回填：快照与 binlog 的对齐

`MySqlSnapshotFetchTask.execute` 在快照读取成功后判断是否需要回填（[MySqlSnapshotFetchTask.java:82](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotFetchTask.java#L82)）：

```java
// MySqlSnapshotFetchTask.java:82-104（节选）
boolean changed =
        changeEventSourceContext.getHighWatermark()
                .isAfter(changeEventSourceContext.getLowWatermark());
if (!sourceFetchContext.isExactlyOnce()) {
    taskRunning = false;
    return;
}
final IncrementalSplit backfillSplit = createBackfillBinlogSplit(changeEventSourceContext);
// optimization that skip the binlog read when the low watermark equals high watermark
if (!changed) {
    dispatchBinlogEndEvent(backfillSplit, ...);
    taskRunning = false;
    return;
}
```

回填的关键细节：

1. **回填 split 的范围**：[lowWatermark, highWatermark]，`tableIds = [当前表]`，无 `completedSnapshotSplitInfos`（`createBackfillBinlogSplit`，第 121 行）。
2. **回填任务**：`createBackfillBinlogReadTask`（第 143 行）构造 `MySqlBinlogFetchTask.MySqlBinlogSplitReadTask`：

   - 用 `MySqlOffsetContext.Loader` 从 `lowWatermark` 加载起始位点；
   - 覆盖 Debezium 配置：关闭 schema changes（`include.schema.changes=false`）、`table.include.list` 只保留当前表、`HEARTBEAT.HEARTBEAT_INTERVAL=0` 关闭心跳；
   - `MySqlBinlogSplitReadTask.handleEvent` 每处理一个事件就用 `BinlogOffset.isAtOrAfter(binlogSplit.getStopOffset())` 判断是否到达 `highWatermark`，到达后发送 `WatermarkKind.END` 并停止（[MySqlBinlogFetchTask.java:114](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L114) 起的内部类）。
3. **ScanFetcher 的归并**：`IncrementalSourceScanFetcher.pollSplitRecordsIfExactlyOnce`（见 2.6.3）在读到 `HIGH` 后进入回补段，对 `taskContext.isRecordBetween(record, splitStart, splitEnd)` 的变更调用 `taskContext.rewriteOutputBuffer`：

   - `CREATE/UPDATE`：用回补事件的 `after` 覆盖 `outputBuffer` 中该主键的旧值；
   - `DELETE`：从 `outputBuffer` 移除该主键；
   - 并把快照记录的 `source.ts_ms` 置 0、`fetchTs` 保留为拉取时间（见 `JdbcSourceFetchTaskContext.formatMessageTimestamp`）。
4. **输出形态**：`[LOW watermark][合并后的快照/变更记录][HIGH watermark]`，即分片在 `highWatermark` 时刻的一致视图。

> **设计目的**：快照读取是一个持续一段时间的过程，读取期间源库可能继续更新同一行。若不回填，快照里可能是旧值；若简单从 `lowWatermark` 重放 binlog，又会与快照重复。回填 + 按主键重写缓冲区让每个分片输出“截至 highWatermark 的最新状态”，增量阶段再从最小 highWatermark 开始并跳过已覆盖区间，从而保证不重不漏。

**成本**：`exactly_once` 会让 ScanFetcher 等待“HIGH → 回补结束 → END”才输出整片结果，期间整个快照数据 + 变更记录都缓存在内存（依赖 `Integer.MAX_VALUE` 队列与 `outputBuffer`）；大分片需注意内存压力。

## 3.6 增量阶段：binlog 读取

`MySqlBinlogFetchTask.execute`（[MySqlBinlogFetchTask.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L63)）：

1. 使用 `MySqlSourceFetchTaskContext` 中的 `MySqlConnectorConfig`、`MySqlConnection`、`JdbcSourceEventDispatcher`、`ErrorHandler`、`MySqlTaskContextImpl`、`MySqlStreamingChangeEventSourceMetrics` 创建 `MySqlStreamingChangeEventSource`；
2. 注册 `BinaryLogClient` 生命周期监听：连接成功后关闭空闲的 JDBC 连接；
3. 调用 `mySqlStreamingChangeEventSource.execute(context, partition, offsetContext)` 开始阻塞式读取 binlog，直到 `stopOffset` 或外部 cancel。

`MySqlStreamingChangeEventSource` 是从 Debezium 1.9.8 复制并修改的版本（[MySqlStreamingChangeEventSource.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/MySqlStreamingChangeEventSource.java#L99)）：

- **修改点 1**：调整 GTID 合并逻辑，支持“作业启动时显式指定 starting offset，之后从 checkpoint 恢复”的场景；
- **修改点 2**：为部分异常补充更详细的错误信息；
- 配套 `GtidUtils.fixRestoredGtidSet(serverGtidSet, restoredGtidSet)`（[GtidUtils.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/GtidUtils.java#L38)）：用服务器当前 GTID 集合修正 checkpoint 恢复出来的 GTID，避免恢复的位点“超前”导致 binlog 客户端永久等待。

流事件经 `JdbcSourceEventDispatcher` 写入 `ChangeEventQueue` 后，由 `IncrementalSourceStreamFetcher` 轮询，并按 2.6.4 的 `shouldEmit` 做 exactly-once 过滤；Schema 变更事件会被 `SchemaChangeStreamSplitter` 切块并附加 before/after watermark 后向下游发射。

`MySqlSourceFetchTaskContext` 中的公共代码还负责 `JdbcSourceFetchTaskContext` 的 `rewriteOutputBuffer`（快照回填时的主键级合并）与 `formatMessageTimestamp`（快照记录时间元数据处理）（[JdbcSourceFetchTaskContext.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java)）。

## 3.7 BinlogOffset 与位点比较

`BinlogOffset` 继承 `Offset`，内部是一个 `Map<String, String>`（[BinlogOffset.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/offset/BinlogOffset.java#L32) 起）：

| Key | 含义 |
|---|---|
| `file` | binlog 文件名 |
| `pos` | binlog 位置 |
| `gtids` | GTID 集合（启用 GTID 时存在） |
| `event` / `row` | 事务内重启时需跳过的事件数 / 行数（用于大事务中途恢复） |
| `ts_sec` | binlog 事件时间戳（秒） |
| `server_id` | 生成该位点的 MySQL 实例 id |

特殊常量：

- `INITIAL_OFFSET`：`file=""`、`pos=0`；
- `NO_STOPPING_OFFSET`：`pos=Long.MIN_VALUE`，表示“不停止”。

`compareTo` 的比较规则（[BinlogOffset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/offset/BinlogOffset.java)）：

1. 任一方是 `NO_STOPPING_OFFSET` 时按最大位点处理；
2. 双方都带 GTID → 先比较 `GtidSet`：相等再比较 `restartSkipEvents`；否则用 `gtidSet.isContainedWithin(target)` 判断先后；
3. 仅一方带 GTID → 带 GTID 的视为更新（GTID 通常意味着已启用）；
4. 都无 GTID → 按 `(file, pos)` 比较；
5. 位点完全相同 → 比较 `restartSkipEvents`，再比较 `restartSkipRows`，用于事务内精确续读。

`BinlogOffsetFactory` 负责把 `earliest` / `latest` / `specific` / `timestamp` 等抽象位点翻译成 `BinlogOffset`（配合 `StartupConfig` / `StopConfig`）。

## 3.8 Schema 演进（DDL）

开启方式：`schema-changes.enabled = true`（默认 `false`）。`MySqlIncrementalSource.createDebeziumDeserializationSchema` 会给 `SeaTunnelRowDebeziumDeserializeSchema` 注入 `MySqlSchemaChangeResolver`（[MySqlIncrementalSource.java:115](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java#L115)）：

1. Debezium 在 binlog 中识别 DDL 后生成 `SchemaChangeEvent` 的 `SourceRecord`（`sourceOffset` 携带 DDL 文本与 `tableChanges`）。
2. `MySqlSchemaChangeResolver`（[MySqlSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSchemaChangeResolver.java#L32)）使用 `CustomMySqlAntlrDdlParser`（[CustomMySqlAntlrDdlParser.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/parser/CustomMySqlAntlrDdlParser.java#L38)，继承 Debezium `MySqlAntlrDdlParser`）解析 `ALTER TABLE`，通过自定义 listener 收集 `AlterTableColumnEvent`（add / drop / rename / modify column，由 `CustomAlterTableParserListener`、`CustomColumnDefinitionParserListener` 等实现）。
3. `AbstractSchemaChangeResolver.resolve` 把事件列表包装为 `AlterTableColumnsEvent`，附带 DDL 语句和方言名。
4. `SeaTunnelRowDebeziumDeserializeSchema.deserializeSchemaChangeRecord`（[SeaTunnelRowDebeziumDeserializeSchema.java:122](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/debezium/row/SeaTunnelRowDebeziumDeserializeSchema.java#L122) 附近）依次对每个列事件应用 `TableSchemaChangeHandler`，更新内存中的 `tables`（`CatalogTable` 列表），重建 `tableRowConverters`，并把变更前后的 schema 写进事件的 `changeBefore` / `changeAfter`，最后 `collector.collect(schemaChangeEvent)` 发给下游。
5. 流式读取侧由 `SchemaChangeStreamSplitter` 在 DDL 前后插入 `SCHEMA_CHANGE_BEFORE_WATERMARK` / `SCHEMA_CHANGE_AFTER_WATERMARK`，保证下游在 checkpoint 语义下看到正确的 schema 顺序。

```mermaid
flowchart LR
    A["binlog: ALTER TABLE orders ADD COLUMN pay_time DATETIME"] --> B["Debezium MySQL Connector<br/>SourceRecord(schema change)"]
    B --> C["SchemaChangeStreamSplitter<br/>before watermark + DDL + after watermark"]
    C --> D["RecordEmitter<br/>设置 IncrementalSplitState.startupOffset"]
    D --> E["SeaTunnelRowDebeziumDeserializeSchema"]
    E --> F["MySqlSchemaChangeResolver<br/>CustomMySqlAntlrDdlParser"]
    F --> G["AlterTableColumnsEvent<br/>AlterTableAddColumnEvent"]
    G --> H["更新 tables + 重建 tableRowConverters"]
    H --> I["collector.collect(SchemaChangeEvent)"]
```

限制：官方文档说明只支持 `add column`、`drop column`、`rename column`、`modify column`；`AbstractSchemaChangeResolver.support` 只识别包含 `ALTER TABLE` 的语句，其他 DDL（如 `CREATE TABLE`）会被忽略。

## 3.9 端到端示例：一条 UPDATE 的旅程

假设表 `shop.orders(id BIGINT PRIMARY KEY, status VARCHAR(16), amount DECIMAL(10,2))`，初始有一行 `(7, 'CREATED', 90.00)`。

```sql
UPDATE shop.orders SET status = 'PAID', amount = 100.00 WHERE id = 7;
```

### 阶段 A：快照读取（假设分片包含 id=7）

- `MySqlSnapshotSplitReadTask` 取 low/high watermark（binlog 位点 `B_low` / `B_high`）。
- `SELECT * FROM shop.orders WHERE id >= ? AND id < ?` 读到行 `(7, 'PAID', 100.00)`（取决于扫描时间点）。
- 若 `exactly_once=true`：回填任务读取 `[B_low, B_high]` 的 binlog，如果上述 UPDATE 发生在扫描之后，回补段会用 `after` 覆盖 `outputBuffer` 中 id=7 的记录，保证输出等于 `B_high` 时刻状态。
- 输出 `SeaTunnelRow(RowKind.INSERT, fields=[7, 'PAID', 100.00])`，并带 `tableId=shop.orders`、`event_time`、`delay`。

### 阶段 B：增量读取（UPDATE 发生在快照之后）

1. **binlog 事件**（`binlog_format=ROW`, `binlog_row_image=FULL`）：MySQL 记录 `Update_rows_log_event`，包含 before image 与 after image。
2. **Debezium 解析**：`MySqlStreamingChangeEventSource` 处理 `UpdateRowsEventData`，经 `JdbcSourceEventDispatcher` 生成 `SourceRecord`：

| 字段 | 内容（示意） |
|---|---|
| `topic` | `mysql_binlog_source.shop.orders` |
| `key` | `{"id": 7}` |
| `value.before` | `{"id": 7, "status": "CREATED", "amount": 90.00}` |
| `value.after` | `{"id": 7, "status": "PAID", "amount": 100.00}` |
| `value.op` | `"u"` |
| `value.source` | `file`, `pos`, `gtid`, `server_id`, `ts_ms`, `db`, `table` 等 |
| `sourceOffset` | 同一个 binlog 位点（`BinlogOffset` 的字段来源） |

3. **SeaTunnel 反序列化**：`SeaTunnelRowDebeziumDeserializeSchema.deserializeDataChangeRecord` 把 `Envelope.Operation.UPDATE` 拆成两条记录：

| 输出行 | `RowKind` | 字段 |
|---|---|---|
| 1 | `UPDATE_BEFORE` | `[7, 'CREATED', 90.00]` |
| 2 | `UPDATE_AFTER` | `[7, 'PAID', 100.00]` |

4. **位点推进**：`IncrementalSourceRecordEmitter` 在发射前把 `IncrementalSplitState.startupOffset` 更新为该 `SourceRecord` 的 `sourceOffset`。

> 说明：`event_time` 来自 `SourceRecord` 的 fetch timestamp，`delay = fetchTimestamp - messageTimestamp`；字段值以 Debezium 实际解析结果为准。

## 3.10 恢复与容错

- **快照阶段恢复**：
  - Enumerator 的状态是 `HybridPendingSplitsState`，包含 `SnapshotPhaseState`（`alreadyProcessedTables`、`remainingTables`、`remainingSplits`、`assignedSplits`、`splitCompletedOffsets`、`assignerCompleted` 等）与 `IncrementalPhaseState`。
  - `IncrementalSource.restoreEnumerator` 会把 checkpoint 时的捕获表与当前 `discoverDataCollections` 的结果做差集：
    - 新增表 → 加入 `remainingTables`；
    - 已删除表 → 从状态与未完成的 split 中移除；
  - 已完成的快照分片（`isSnapshotReadFinished()` 为 true）在 `Reader.addSplits` 中被识别为 finished，不重读，直接重新上报 watermark。
- **增量阶段恢复**：
  - Reader 状态是 `IncrementalSplitState`，其中 `startupOffset` 随每条记录推进并被写入 checkpoint；恢复时 `IncrementalSplit.toSourceSplit` 带回该 `startupOffset`。
  - `MySqlSourceFetchTaskContext.configure` 用 `MySqlOffsetContext.Loader` 按该位点加载 Debezium offset；`EmbeddedDatabaseHistory` 用当前表结构（或增量 split 的 `historyTableChanges`）重新注册，避免 Debezium 重新从 binlog 头解析 DDL。
  - `offset.flush.interval.ms=Long.MAX_VALUE` 确保 Debezium 不自行维护外部 offset，checkpoint 为唯一真相来源。
- **Schema 历史的恢复**：恢复增量分片时，`JdbcSourceFetchTaskContext.registerDatabaseHistory` 优先把 `IncrementalSplit.historyTableChanges` 里的序列化 TableChanges 反序列化后注册到 `EmbeddedDatabaseHistory`。

## 3.11 前置条件、边界与常见问题

**数据库前置条件**（参考 `docs/en/connector-v2/source/MySQL-CDC.md` 与 Debezium MySQL 要求）：

- `binlog_format = ROW`；
- `binlog_row_image = FULL`（UPDATE/DELETE 需要完整前镜像）；
- 开启 GTID（强烈建议，否则恢复依赖 file+pos + `events/rows to skip`）；
- 复制账号需要 `REPLICATION SLAVE`、`REPLICATION CLIENT`、`SELECT` 等权限；
- 每个 Reader 使用唯一 `server-id`：使用 `server-id` 范围配置，避免多 Reader 冲突；
- binlog 保留时间要覆盖快照与故障恢复窗口，否则回填/增量会因日志被清理而失败；
- 大表快照注意 `interactive_timeout` / `wait_timeout`（文档 Notes）。

**代码级边界**：

| 场景 | 行为 |
|---|---|
| 无主键/唯一键且 `exactly_once=true` | 启动时报 `Exactly once is enabled, but not found primary key or unique key for table ...` |
| 无主键/唯一键且 `exactly_once=false` | 单分片全表扫描（日志 warn） |
| 未开启 `schema-changes.enabled` | DDL 不会发往下游，Schema 变更记录被跳过 |
| `startup.mode` 可选值 | 代码 `SingleChoiceOption`：`initial` / `earliest` / `latest` / `specific`（[MySqlSourceOptions.java:29](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSourceOptions.java#L29)） |
| `stop.mode` 可选值 | `latest` / `specific` / `never`（[MySqlSourceOptions.java:44](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSourceOptions.java#L44)） |
| 大事务恢复 | 依赖 `BinlogOffset` 的 `event`/`row` 跳过计数，及 `MySqlStreamingChangeEventSource` 的 GTID 合并修复 |

---

# 第 4 章 PostgreSQL-CDC 原理与流程

## 4.1 总览

PostgreSQL-CDC = **Debezium `PostgresConnector`（WAL 逻辑复制）+ SeaTunnel 增量快照框架**。

- Source 类：[PostgresIncrementalSource.java:56](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSource.java#L56)，标识 `Postgres-CDC`，实现 `SupportParallelism`，**未实现** `SupportSchemaEvolution`。
- 工厂：[PostgresIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSourceFactory.java)。
- 变更来源：PostgreSQL 逻辑复制；默认解码插件 `pgoutput`，可选 `decoderbufs`、`wal2json`、`wal2json_rds`、`wal2json_streaming` 等（[PostgresOptions.java:27](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/option/PostgresOptions.java#L27)）。
- 复制槽：`slot.name`，默认 `seatunnel`（[PostgresOptions.java:36](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/option/PostgresOptions.java#L36)）。

| 关键类 | 作用 | 位置 |
|---|---|---|
| `PostgresDialect` | 表发现、`REPLICA IDENTITY FULL` 检查、创建 `PostgresChunkSplitter` / FetchTask / FetchTaskContext、提交位点 | [PostgresDialect.java:60](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L60) |
| `PostgresChunkSplitter` | PostgreSQL 的 min/max、采样、近似行数（`pg_class.reltuples`）实现 | [PostgresChunkSplitter.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/enumerator/PostgresChunkSplitter.java) |
| `PostgresSourceFetchTaskContext` | 每个 split 的 Debezium 上下文：连接、schema、offset、复制连接、ChangeEventQueue | [PostgresSourceFetchTaskContext.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/PostgresSourceFetchTaskContext.java) |
| `PostgresSnapshotFetchTask` | 快照分片读取（含未完成的 exactly-once 回填占位） | [PostgresSnapshotFetchTask.java:49](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotFetchTask.java#L49) |
| `PostgresSnapshotSplitReadTask` | low/high LSN watermark + 分片 `SELECT` 扫描 | [PostgresSnapshotSplitReadTask.java:117](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotSplitReadTask.java#L117) |
| `PostgresWalFetchTask` | 增量分片：启动 `PostgresStreamingChangeEventSource` 读 WAL | [PostgresWalFetchTask.java:37](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/wal/PostgresWalFetchTask.java#L37) |
| `LsnOffset` / `LsnOffsetFactory` | 位点模型与构造 | [LsnOffset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffset.java) |

## 4.2 连接与 Debezium 配置装配

`PostgresIncrementalSource.createSourceConfigFactory`（[PostgresIncrementalSource.java:81](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSource.java#L81)）从 JDBC URL 解析 host/port/origin，并设置 startup/stop 配置；`PostgresSourceConfigFactory.create(int subtask)` 拼装 Debezium 属性（[PostgresSourceConfigFactory.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/config/PostgresSourceConfigFactory.java#L58)）：

```java
// PostgresSourceConfigFactory.java:58-80（节选）
props.setProperty("connector.class", PostgresConnector.class.getCanonicalName());
props.setProperty("database.server.name", "postgres_cdc_source");
props.setProperty("database.hostname", checkNotNull(hostname));
props.setProperty("database.user", checkNotNull(username));
props.setProperty("database.password", checkNotNull(password));
props.setProperty("database.port", String.valueOf(port));
props.setProperty("database.dbname", checkNotNull(databaseList.get(0)));
props.setProperty("plugin.name", decodingPluginName);
props.setProperty("slot.name", slotName);

props.setProperty("database.history", EmbeddedDatabaseHistory.class.getCanonicalName());
props.setProperty("database.history.instance.name", UUID.randomUUID() + "_" + subtask);
props.setProperty("database.history.skip.unparseable.ddl", String.valueOf(true));
props.setProperty("database.history.refer.ddl", String.valueOf(true));
props.setProperty("database.tcpKeepAlive", String.valueOf(true));
props.setProperty("include.schema.changes", String.valueOf(false));
```

| 配置 | 含义 / 设计意图 |
|---|---|
| `database.server.name = postgres_cdc_source` | 固定逻辑名，作为 Debezium partition/topic 前缀 |
| `plugin.name = pgoutput`（默认） | 服务器端逻辑解码插件；`PG >= 10` 原生提供 `pgoutput`，`decoderbufs` / `wal2json*` 需在服务器安装 |
| `slot.name = seatunnel`（默认） | 逻辑复制槽名称；同一数据库多个 CDC 作业必须使用不同的 slot 名 |
| `database.history = EmbeddedDatabaseHistory` | 内存表结构历史，按 `UUID_subtask` 隔离 |
| `include.schema.changes = false`（硬编码） | PG 连接器不发 DDL，因此没有 `SupportSchemaEvolution` |
| `schema.include.list` | 由可选 `schema-name` 配置生成 |
| `table.include.list` | 由 `table-names` 生成；`schema.table` 原样保留，`db.schema.table` 会被裁剪为 `schema.table`（[PostgresSourceConfigFactory.java:86](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/config/PostgresSourceConfigFactory.java#L86) 起），格式非法则抛 `IllegalArgumentException` |
| `database.dbname = databaseList.get(0)` | 只使用 `database-names` 的第一个库名（Postgres 连接本身绑定单个 database） |
| `debezium` 透传 | `dbzProperties` 最后 `props.putAll`，可覆盖默认值（例如 `publication.autocreate.mode` 等 Debezium 原生参数） |

## 4.3 表发现与前置检查

`PostgresDialect.discoverDataCollections`（[PostgresDialect.java:104](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L104)）：

1. 用 `TableDiscoveryUtils.listTables(jdbcConnection, tableFilters)` 列出满足过滤条件的表；
2. 调用 `checkAllTablesEnabledCapture`（[PostgresDialect.java:118](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L118)），逐表读取 `REPLICA IDENTITY`，不是 `FULL` 就抛出：

```text
Table xxx does not have a full replica identity, please execute: ALTER TABLE xxx REPLICA IDENTITY FULL;
```

> 原因：逻辑复制在 UPDATE/DELETE 时需要旧行值（before image）来标识变更行；默认 `REPLICA IDENTITY DEFAULT` 只带主键列，无法提供完整 before image，Debezium 需要 `FULL`。

`createFetchTaskContext(split, config)`（[PostgresDialect.java:142](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L142)）：

- 用 `PostgresConnection` + 自定义 `CustomPostgresValueConverter`（带 `server-time-zone`）构建连接；
- 对快照分片查询该表当前 schema，对增量分片查询所有捕获表的 schema；
- 包装为 `PostgresSourceFetchTaskContext(sourceConfig, dialect, connection, tableChanges)`。

`createFetchTask`（[PostgresDialect.java:174](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L174)）：

- `SnapshotSplit` → `PostgresSnapshotFetchTask`；
- `IncrementalSplit` → 先对增量 split 涉及的表再做一次 `checkAllTablesEnabledCapture`，然后返回 `PostgresWalFetchTask`。

## 4.4 逻辑复制初始化：slot 与 publication

`PostgresSourceFetchTaskContext.configure(split)`（[PostgresSourceFetchTaskContext.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/PostgresSourceFetchTaskContext.java)）是每个 split（快照或增量）构建 Debezium 运行环境的入口：

1. `registerDatabaseHistory(split, dataConnection)`：注册表结构历史（与 MySQL 相同的 `EmbeddedDatabaseHistory` 机制）。
2. 创建 `snapshotter`、`databaseSchema`、`taskContext`、`offsetContext`（从 split 起点用 `PostgresOffsetContext.Loader` 加载）。
3. 查询复制槽状态 `dataConnection.getReplicationSlotState(slot.name, pluginName)`，失败只 warn（后续由 Debezium 尝试创建）。
4. `snapshotter.init(connectorConfig, offsetState, slotInfo)`：告诉 Debezium 是否需要快照/是否流式读取。
5. 若 `snapshotter.shouldStream()` 且尚未创建复制连接：

```java
// PostgresSourceFetchTaskContext.java:196-215（节选）
if (snapshotter.shouldStream()) {
    // we need to create the slot before we start streaming if it doesn't exist
    // otherwise we can't stream back changes happening while the snapshot is taking place
    if (this.replicationConnection == null) {
        this.replicationConnection =
                PostgresObjectUtils.createReplicationConnection(
                        this.taskContext, dataConnection, snapshotter.shouldSnapshot(), connectorConfig);
        try {
            // create the slot if it doesn't exist, otherwise update slot to add new table
            replicationConnection.createReplicationSlot().orElse(null);
        } catch (SQLException ex) {
            // "already exists" 只 warn，其他情况抛 DebeziumException
            ...
        }
    }
}
```

关键点：

- **先建 slot，再做快照**：逻辑复制槽会从创建时刻起保留 WAL，保证快照期间发生的变更在后续增量阶段仍可读到；否则快照期间产生的 WAL 可能已被回收。
- **publication**：由 Debezium 的 `PostgresConnector`/复制连接管理（在 `replicationConnection` 初始化与 `createReplicationSlot` 时确保存在）；默认未显式配置 `publication.name`，Debezium 会使用其默认 publication 创建策略（可由 `debezium` 透传属性覆盖）。
- **每 Reader 一份**：`createReader` 为每个 Reader 创建独立 `SourceConfig`，因此每个 Reader 各自执行上述初始化；同一个 slot 的冲突由 Debezium 的 "already exists" 分支处理并 warn。
- 队列容量：快照分片且 `exactly_once=true` 时为 `Integer.MAX_VALUE`，否则用 Debezium `max.queue.size`。

## 4.5 快照阶段：LSN watermark

`PostgresSnapshotSplitReadTask.doExecute`（[PostgresSnapshotSplitReadTask.java:117](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotSplitReadTask.java#L117)）：

```java
// PostgresSnapshotSplitReadTask.java:126-149（节选，注释为中文说明）
final LsnOffset lowWatermark = PostgresUtils.currentLsn(jdbcConnection);
((SnapshotSplitChangeEventSourceContext) context).setLowWatermark(lowWatermark);
dispatcher.dispatchWatermarkEvent(
        ctx.partition.getSourcePartition(), snapshotSplit, lowWatermark, WatermarkKind.LOW);

// Snapshot step 2 - Snapshotting data
createDataEvents(ctx, snapshotSplit.getTableId());

final LsnOffset highWatermark = PostgresUtils.currentLsn(jdbcConnection);
((SnapshotSplitChangeEventSourceContext) context).setHighWatermark(highWatermark);
dispatcher.dispatchWatermarkEvent(
        ctx.partition.getSourcePartition(), snapshotSplit, highWatermark, WatermarkKind.HIGH);
```

`PostgresUtils.currentLsn`（[PostgresUtils.java:296](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresUtils.java#L296)）的实现：

```java
// PostgresUtils.java:296-320（节选，附中文说明）
public static LsnOffset currentLsn(PostgresConnection jdbcConnection) {
    Long lsn;
    Long txId;
    try {
        lsn = jdbcConnection.currentXLogLocation();   // 当前 WAL 写入位置
        txId = jdbcConnection.currentTransactionId(); // 当前事务 id
    } catch (SQLException e) {
        throw new SeaTunnelException("Error getting current Lsn/txId " + e.getMessage(), e);
    }
    // ... commit 连接，避免长事务
    offsetMap.put(SourceInfo.LSN_KEY, lsn.toString());
    offsetMap.put(SourceInfo.TXID_KEY, txId.toString());
    offsetMap.put(SourceInfo.TIMESTAMP_USEC_KEY, String.valueOf(Conversions.toEpochMicros(Instant.MIN)));
    return LsnOffset.of(offsetMap);
}
```

快照数据读取：

- `createDataEventsForTable` 使用 `PostgresUtils.buildSplitScanQuery` 拼接 `SELECT ... WHERE splitKey ...` 的 SQL；
- `PreparedStatement` 设置 `snapshotSplit.getSplitStart()/getSplitEnd()` 与 `fetchSize`；
- 每行通过 Debezium 列读取逻辑生成快照 `SourceRecord`，snapshot 结束调用 `snapshotReceiver.completeSnapshot()`。

### 4.5.1 PostgreSQL 的 exactly-once 回填现状（重要）

`PostgresSnapshotFetchTask.execute` 在快照完成后（[PostgresSnapshotFetchTask.java:74](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotFetchTask.java#L74) 起）：

```java
// PostgresSnapshotFetchTask.java:74-96（节选，注释为原文）
boolean changed =
        changeEventSourceContext.getHighWatermark()
                .isAfter(changeEventSourceContext.getLowWatermark());
if (!context.isExactlyOnce()) {
    taskRunning = false;
    return;
}
final IncrementalSplit backfillSplit = createBackFillWalSplit(changeEventSourceContext);
// optimization that skip the binlog read when the low watermark equals high watermark
// todo Add backfill task
if (true) {
    dispatchBinlogEndEvent(backfillSplit, ...);
    taskRunning = false;
    return;
}
```

**结论**：在当前基线（`b2bb2f8d7`）中，PostgreSQL 连接器的快照回填任务**尚未实现**——即使 `exactly_once=true`，也不会真正读取 `[lowWatermark, highWatermark]` 区间的 WAL 来重写快照缓冲区，而是直接发送 `END watermark` 结束该分片。

这意味着：

- `IncrementalSourceScanFetcher` 在 exactly-once 模式下收到的序列是 `[LOW][snapshot][HIGH][END]`，不会与快照期间的 WAL 变更做合并/重写；
- 后续增量读取时 `shouldEmit` 会从 `min(highWatermark)` 开始、按“记录落在分片主键区间且位点 > 该分片 highWatermark”放行，因此**快照读取期间（low 到 high 之间）发生的、未被快照扫到的变更存在丢失/不一致风险**；
- 生产上使用 PostgreSQL-CDC 时，当前版本需谨慎对待 `exactly_once=true`；如果对一致性要求高，要么等回填实现，要么结合业务侧对账。MySQL 与 Oracle 的回填是实际执行的（见 3.5、5.5 节）。

```mermaid
sequenceDiagram
    autonumber
    participant SF as ScanFetcher
    participant T as PostgresSnapshotSplitReadTask
    participant DB as PostgreSQL
    participant Q as ChangeEventQueue
    participant F as PostgresSnapshotFetchTask
    participant R as Reader

    SF->>T: execute(context)
    T->>DB: currentXLogLocation / currentTransactionId (low)
    T->>Q: WatermarkEvent(LOW, LsnOffset)
    T->>DB: SELECT ... WHERE pk bounds
    loop 每一行
        DB-->>T: row
        T->>Q: SourceRecord(op=r)
    end
    T->>DB: currentXLogLocation / currentTransactionId (high)
    T->>Q: WatermarkEvent(HIGH, LsnOffset)
    F->>F: changed = high.isAfter(low)
    alt exactly_once = true
        Note over F: TODO: 本应执行 WAL 回填 [low, high]
        F->>Q: WatermarkEvent(END, high) 直接结束
    end
    SF->>Q: poll records
    SF-->>R: [LOW, snapshot..., HIGH]
```

## 4.6 增量阶段：WAL 逻辑解码

`PostgresWalFetchTask.execute`（[PostgresWalFetchTask.java:49](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/wal/PostgresWalFetchTask.java#L49)）：

```java
// PostgresWalFetchTask.java:49-75（节选）
streamingChangeEventSource =
        new PostgresStreamingChangeEventSource(
                sourceFetchContext.getDbzConnectorConfig(),
                sourceFetchContext.getSnapshotter(),
                sourceFetchContext.getDataConnection(),
                sourceFetchContext.getPgEventDispatcher(),
                sourceFetchContext.getErrorHandler(),
                Clock.SYSTEM,
                sourceFetchContext.getDatabaseSchema(),
                sourceFetchContext.getTaskContext(),
                sourceFetchContext.getReplicationConnection());
offsetContext = sourceFetchContext.getOffsetContext();
streamingChangeEventSource.execute(changeEventSourceContext, sourceFetchContext.getPartition(), offsetContext);
```

数据流：

1. `PostgresStreamingChangeEventSource` 通过 `PostgresReplicationConnection`（`ReplicationConnection` 接口）连接 PostgreSQL 复制协议，读取复制槽的 `START_REPLICATION SLOT <slot> LOGICAL ...` 流；
2. 服务器使用 `plugin.name` 指定的插件（默认 `pgoutput`）把 WAL 解码为逻辑消息（Begin / Relation / Insert / Update / Delete / Truncate / Commit 等）；
3. Debezium 的 `PostgresStreamingChangeEventSource` 把消息转换为 `SourceRecord`：`before` / `after` 镜像、`source.lsn`、`source.txId`、`source.ts_ms`、`op` 等；
4. `PgEventDispatcher` 将 `SourceRecord` 推入 `ChangeEventQueue`，再由 `IncrementalSourceStreamFetcher` 轮询并按 2.6.4 的 `shouldEmit` 过滤后发射。

**位点提交（与 MySQL 不同）**：PostgreSQL 的逻辑复制槽是一个外部状态，需要把已确认消费的 LSN 反馈给服务器（`confirmed_flush_lsn`），服务器才能回收 WAL。SeaTunnel 的链路是：

- `IncrementalSourceReader.snapshotState` 在增量阶段记录 `snapshotChangeLogOffset = incrementalSplit.getStartupOffset()`；
- checkpoint 完成时 `notifyCheckpointComplete` 调用 `dataSourceDialect.commitChangeLogOffset(snapshotChangeLogOffset)`（[IncrementalSourceReader.java:125](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceReader.java#L125)）；
- `PostgresDialect.commitChangeLogOffset`（[PostgresDialect.java:190](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L190)）转给 `PostgresWalFetchTask.commitCurrentOffset`；
- `commitCurrentOffset`（[PostgresWalFetchTask.java:78](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/wal/PostgresWalFetchTask.java#L78)）只在 LSN 前进时更新 `lastCommitLsn` 并调用 `streamingChangeEventSource.commitOffset(offsets)` 发送 standby status update。

> MySQL 的 `DataSourceDialect.commitChangeLogOffset` 默认是空实现（MySQL 没有复制槽，位点仅保存在 Split State），PostgreSQL 重写了它。

```mermaid
sequenceDiagram
    autonumber
    participant E as Enumerator
    participant R as Reader
    participant CTX as PostgresSourceFetchTaskContext
    participant PG as PostgreSQL
    participant W as PostgresWalFetchTask
    participant DBZ as PostgresStreamingChangeEventSource

    E->>R: 分配 IncrementalSplit(startupOffset=LSN_min)
    R->>CTX: configure(split)
    CTX->>PG: 查询复制槽状态 getReplicationSlotState
    CTX->>PG: createReplicationSlot()（不存在则创建）
    Note over CTX,PG: publication 由 Debezium 复制连接维护
    R->>W: execute(context)
    W->>DBZ: execute(partition, offsetContext)
    DBZ->>PG: START_REPLICATION SLOT ... LOGICAL
    PG-->>DBZ: pgoutput 消息流（Begin/Relation/Update/Commit...）
    DBZ-->>W: SourceRecord(before/after/lsn/txId)
    W-->>R: ChangeEventQueue
    R-->>R: checkpoint 完成
    R->>W: commitCurrentOffset(LsnOffset)
    W->>PG: standby status update / confirmed_flush_lsn
```

## 4.7 LsnOffset 与位点提交

`LsnOffset`（[LsnOffset.java:30](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffset.java#L30)）字段来自 Debezium `PostgresOffsetContext` 的 offset map：

| 字段 | 对应 key | 说明 |
|---|---|---|
| `lsn` | `SourceInfo.LSN_KEY` | WAL 位置（比较主键） |
| `txId` | `SourceInfo.TXID_KEY` | 事务 id（可选） |
| `xmin` | `SourceInfo.XMIN_KEY` | 复制槽 xmin（可选） |
| 时间戳 | `SourceInfo.TIMESTAMP_USEC_KEY` | 最后提交时间（微秒） |

特殊常量：

- `INITIAL_OFFSET`：`Lsn.INVALID_LSN`，`txId=null`，`Instant.MIN`；
- `NO_STOPPING_OFFSET`：`FFFFFFFF/FFFFFFFF`，`Instant.MAX`。

`compareTo` 只比较 LSN（[LsnOffset.java:95](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffset.java#L95)）：`NO_STOPPING_OFFSET` 视为最大；INVALID LSN 视为最小；否则 `thisLsn.compareTo(thatLsn)`。

`LsnOffsetFactory`（[LsnOffsetFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffsetFactory.java)）：

| 方法 | 返回 |
|---|---|
| `earliest()` | `LsnOffset.INITIAL_OFFSET` |
| `latest()` | 打开 JDBC 连接取 `PostgresUtils.currentLsn(...)` |
| `neverStop()` | `LsnOffset.NO_STOPPING_OFFSET` |
| `specific(Map)` | `new LsnOffset(offset)` |
| `specific(filename, position)` | 抛 `UnsupportedOperationException` |
| `timestamp(long)` | 抛 `UnsupportedOperationException` |

这也是 PostgreSQL 连接器 `startup.mode` 只提供 `initial` / `earliest` / `latest`、`stop.mode` 只提供 `never` 的底层原因：OffsetFactory 没有实现 timestamp / file+pos 形式的位点构造。

## 4.8 对 Debezium 类的定制

PostgreSQL 连接器在 `connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/` 下复制并修改了以下类：

| 类 | 修改点（源码注释） |
|---|---|
| `PostgresOffsetContext`（[PostgresOffsetContext.java:46](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/PostgresOffsetContext.java#L46)） | 修改 `Loader#readOptionalLong`，支持字符串类型的 offset 值（SeaTunnel split state 中 offset 以字符串保存） |
| `TypeRegistry`（[TypeRegistry.java:47](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/TypeRegistry.java#L47)） | 在 `SQL_TYPES` 查询条件中追加 `and t.typtypmod != 0`，修正带 typmod 的类型查询 |
| `CustomPostgresValueConverter`（[CustomPostgresValueConverter.java:28](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/CustomPostgresValueConverter.java#L28)） | 继承 Debezium `PostgresValueConverter`，支持传入 `server-time-zone` 的 `ZoneId`，统一时间类型转换 |
| `PostgresObjectUtils` | 构造 `PostgresSchema`、`PostgresTaskContext`、`PostgresReplicationConnection`、`PostgresEventMetadataProvider` 的工厂方法 |

这些类与 `PostgresSourceFetchTaskContext`、`PostgresDialect` 中的调用配合：例如 `newPostgresValueConverterBuilder` 返回 `CustomPostgresValueConverter`，并注入 `server-time-zone`。

## 4.9 端到端示例：一条 UPDATE 的旅程

沿用 `shop.orders(id BIGINT PRIMARY KEY, status VARCHAR(16), amount DECIMAL(10,2))`，执行：

```sql
UPDATE shop.orders SET status = 'PAID', amount = 100.00 WHERE id = 7;
```

1. **WAL 写入**：PostgreSQL 把事务写入 WAL（`wal_level=logical`），提交后事务记录对逻辑解码可见。
2. **逻辑解码**：复制槽上的 `pgoutput` 插件按 publication / `table.include.list` 过滤后输出逻辑消息，典型顺序（示意）：

```text
BEGIN ...
RELATION (public.shop.orders: columns id, status, amount; replica identity FULL)
UPDATE (old tuple: id=7, status='CREATED', amount=90.00; new tuple: id=7, status='PAID', amount=100.00)
COMMIT (lsn=0/1A2B3C4, end_lsn=...)
```

3. **Debezium 转换**：`PostgresStreamingChangeEventSource` 把消息转为 `SourceRecord`：

| 字段 | 内容（示意） |
|---|---|
| `topic` | `postgres_cdc_source.shop.orders` |
| `key` | `{"id": 7}` |
| `value.before` | `{"id": 7, "status": "CREATED", "amount": 90.00}` |
| `value.after` | `{"id": 7, "status": "PAID", "amount": 100.00}` |
| `value.op` | `"u"` |
| `value.source` | `lsn`, `txId`, `ts_usec`, `db`, `schema`, `table` 等 |
| `sourceOffset` | 对应 `LsnOffset` 的 `lsn` / `txId` / `ts_usec` 字段 |

4. **SeaTunnel 反序列化**：与 MySQL 相同的 `SeaTunnelRowDebeziumDeserializeSchema`：

| 输出行 | `RowKind` | 字段 |
|---|---|---|
| 1 | `UPDATE_BEFORE` | `[7, 'CREATED', 90.00]` |
| 2 | `UPDATE_AFTER` | `[7, 'PAID', 100.00]` |

5. **位点推进与提交**：`IncrementalSourceRecordEmitter` 把 `IncrementalSplitState.startupOffset` 更新为该记录的 LSN；checkpoint 完成后通过复制槽的 `confirmed_flush_lsn` 反馈给 PostgreSQL。

## 4.10 恢复与容错

- **快照阶段**：
  - 与 MySQL 相同，Enumerator 状态为 `HybridPendingSplitsState`，Reader 状态为 `SnapshotSplitState`（`lowWatermark`/`highWatermark`）。
  - 复制槽在快照开始前创建，保证快照期间的 WAL 不被回收。
  - 注意：由于 4.5.1 所述的回填缺口，快照分片恢复后的一致性边界仍存在。
- **增量阶段**：
  - `IncrementalSplitState.startupOffset` 是 `LsnOffset` 序列化后的字符串 map；恢复时 `PostgresSourceFetchTaskContext` 用 `PostgresOffsetContext.Loader` 读取，并调用 `snapshotter.init` 判断从 checkpoint 位点继续流式读取；
  - 复制槽本身在 PostgreSQL 侧保存 `confirmed_flush_lsn`（由 checkpoint 完成后的 `commitChangeLogOffset` 推进），WAL 保留依赖该槽；
  - SeaTunnel 的 Split State 是恢复起点，复制槽是服务端 WAL 保留的保障，两者配合实现断点续传。
- **前提**：如果 `LsnOffset.INITIAL_OFFSET` 被用作起点（如 `earliest`），`compareTo` 会把无效 LSN 视为最小，Debezium 会从槽当前可读的最早位置开始。

## 4.11 前置条件、边界与已知缺口

**数据库前置条件**：

- `wal_level = logical`（必须，否则无法做逻辑复制）；
- 捕获表 `REPLICA IDENTITY FULL`（SeaTunnel 在 `discoverDataCollections` 时强制检查）；
- 账号具备 `REPLICATION`（复制连接）与读取表的权限；创建 publication / slot 需相应权限；
- `max_replication_slots`、`max_wal_senders` 要足够；
- 服务器安装并配置所选解码插件：`pgoutput`（PG 10+ 内置）或 `wal2json` / `decoderbufs`；
- 复制槽会保留未消费的 WAL，消费者长期落后时需监控磁盘占用（`pg_replication_slots`）。

**代码级边界**：

| 场景 | 行为 |
|---|---|
| `startup.mode` 可选值 | 代码：`initial` / `earliest` / `latest`（[PostgresSourceOptions.java:29](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresSourceOptions.java#L29)） |
| `stop.mode` 可选值 | 代码：仅 `never`（[PostgresSourceOptions.java:43](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresSourceOptions.java#L43)） |
| `exactly_once` | 允许在 `startup.mode=initial` 时配置，但快照回填为 TODO，当前实现存在缺口（见 4.5.1） |
| Schema 变更 | `include.schema.changes` 硬编码 `false`，未实现 `SupportSchemaEvolution`；DDL 需用户自行处理 |
| 无主键/唯一键且 `exactly_once=true` | 通用基座在 `generateSplits` 阶段抛 `UnsupportedOperationException` |
| 多表格式 | `table-names` 支持 `schema.table` 或 `db.schema.table`（后者会被裁剪），非法格式启动报错 |
| 时区 | 通过 `server-time-zone` 注入 `CustomPostgresValueConverter`，影响时间类型转换结果 |

---

# 第 5 章 Oracle-CDC 原理与流程

## 5.1 总览

Oracle-CDC = **Debezium `OracleConnector`（LogMiner 解析 Redo Log）+ SeaTunnel 增量快照框架**。

- Source 类：[OracleIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSource.java#L58)，标识 `Oracle-CDC`，实现 `SupportParallelism` 与 `SupportSchemaEvolution`。
- 工厂：[OracleIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSourceFactory.java)。
- 变更来源：Oracle Redo Log；Debezium Oracle Connector 通过 **LogMiner** 读取 `V$LOGMNR_CONTENTS`（由 Debezium 管理 LogMiner 会话、日志文件与起点/终点 SCN）。
- 位点：`RedoLogOffset`（SCN / commit SCN / LCR position）。

| 关键类 | 作用 | 位置 |
|---|---|---|
| `OracleDialect` | 表发现（来自配置的表结构）、schema 查询、创建切分器/FetchTask | [OracleDialect.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleDialect.java) |
| `OracleChunkSplitter` | 继承通用切分算法，提供 Oracle 的 min/max、近似行数等 SQL | [OracleChunkSplitter.java:43](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/enumerator/OracleChunkSplitter.java#L43) |
| `OracleSourceFetchTaskContext` | 每个 split 的 Debezium 上下文（连接、schema、offset、队列、dispatcher） | [OracleSourceFetchTaskContext.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java) |
| `OracleSnapshotFetchTask` | 快照分片读取 + exactly-once 时的 redo log 回填 | [OracleSnapshotFetchTask.java:47](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L47) |
| `OracleSnapshotSplitReadTask` | low/high SCN watermark + 分片 `SELECT` 扫描 | [OracleSnapshotSplitReadTask.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotSplitReadTask.java#L58) |
| `OracleRedoLogFetchTask` | 增量分片读取；内部类 `RedoLogSplitReadTask extends LogMinerStreamingChangeEventSource` | [OracleRedoLogFetchTask.java:44](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/OracleRedoLogFetchTask.java#L44) |
| `EventProcessorFactory` | 定制 LogMiner 事件处理器；有界读取时到达 high watermark 就发 END 并停止 | [EventProcessorFactory.java:50](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/EventProcessorFactory.java#L50) |
| `RedoLogOffset` / `RedoLogOffsetFactory` | 位点模型与构造 | [RedoLogOffset.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffset.java#L32) |
| `OracleSchemaChangeResolver` + `CustomOracleAntlrDdlParser` | DDL 解析为 `AlterTableColumnsEvent` | [OracleSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSchemaChangeResolver.java#L32) |
| `io.debezium.connector.oracle.logminer.*` | 从 Debezium 1.9.8 复制/改造的 LogMiner 流式读取与只读 flush 策略 | `connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/` |

## 5.2 连接与 Debezium 配置装配

`OracleIncrementalSource.createSourceConfigFactory`（[OracleIncrementalSource.java:83](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSource.java#L83)）把 `schema-names`、`use_select_count`、`skip_analyze`、`url` 等传入 `OracleSourceConfigFactory`；`OracleSourceConfigFactory.create(int subtask)` 拼装 Debezium 属性（[OracleSourceConfigFactory.java:81](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L81)）：

```java
// OracleSourceConfigFactory.java:81-112（节选，注释为中文说明）
props.setProperty("connector.class", OracleConnector.class.getCanonicalName());
props.setProperty("database.server.name", "oracle_logminer");
props.setProperty("database.url", checkNotNull(originUrl));
props.setProperty("database.user", checkNotNull(username));
props.setProperty("database.password", checkNotNull(password));
props.setProperty("database.dbname", checkNotNull(databaseList.get(0)));

props.setProperty("database.history", EmbeddedDatabaseHistory.class.getCanonicalName());
props.setProperty("database.history.instance.name", UUID.randomUUID() + "_" + subtask);
props.setProperty("database.history.skip.unparseable.ddl", String.valueOf(true));
props.setProperty("database.history.refer.ddl", String.valueOf(true));

// setting debezium capture oracle ddl
props.setProperty(SCHEMA_CHANGE_KEY, String.valueOf(schemaChangeEnabled));
props.setProperty(
        LOG_MINING_STRATEGY_KEY,
        schemaChangeEnabled ? "redo_log_catalog" : LOG_MINING_STRATEGY_DEFAULT);  // online_catalog

props.setProperty("connect.timeout.ms", String.valueOf(connectTimeoutMillis));
props.setProperty("tombstones.on.delete", String.valueOf(false));
props.setProperty(LOG_MINING_READONLY_KEY, "true");
```

| 配置 | 含义 / 设计意图 |
|---|---|
| `connector.class = OracleConnector` | 使用 Debezium Oracle 连接器 |
| `database.server.name = oracle_logminer` | 固定逻辑名 |
| `database.url` | 用户传入的 Oracle JDBC URL；若未配置 url 则用 `hostname`/`port` 拼接 |
| `database.history` | 内存表结构历史（`EmbeddedDatabaseHistory`），按 `UUID_subtask` 隔离 |
| `include.schema.changes` | 对应 `schema-changes.enabled`，默认 `false` |
| `log.mining.strategy` | schema changes 关闭时默认 `online_catalog`；开启时强制 `redo_log_catalog`（[OracleSourceConfigFactory.java:43](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L43)） |
| `log.mining.read.only = true` | SeaTunnel 固定设置；LogMiner 使用只读 flush 策略，不向数据库写 LogMiner 会话表/不推进归档日志写入 |
| `tombstones.on.delete = false` | 不发送 delete tombstone |
| `schema.include.list` | 来自 `schema-names` |
| `table.include.list` | 由 `table-names` 生成；`schema.table` 原样保留，`db.schema.table` 裁剪为 `schema.table`（[OracleSourceConfigFactory.java:126](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L126) 起） |
| `debezium` 透传 | `dbzProperties` 最后 `props.putAll`；若用户同时开启 schema changes 又把 `log.mining.strategy` 覆写回 `online_catalog`，直接抛 `IllegalArgumentException`（[OracleSourceConfigFactory.java:150](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L150) 起） |

**配置校验**（`validateConfig`，[OracleSourceConfigFactory.java:186](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L186)）：

- 只支持单个 database（`databaseList.size() != 1` 直接抛错）；
- database 名必须全大写；
- 表名格式必须为 `${database}.${schema}.${table}` 或 `${schema}.${table}`，且必须全大写；
- 因此配置 Oracle 表名时不能用小写（Oracle 默认标识符大写）。

## 5.3 表发现与快照分片

- `OracleDialect.discoverDataCollections`（[OracleDialect.java:93](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleDialect.java#L93)）：

```java
// OracleDialect.java:93-100（节选）
String database = oracleSourceConfig.getDbzConnectorConfig().getDatabaseName();
return tableMap.keySet().stream()
        .map(tableId -> new TableId(database, tableId.schema(), tableId.table()))
        .collect(Collectors.toList());
```

  即 Oracle 的捕获表集合来自**用户配置/解析出的 `CatalogTable`**（`table-names` + `schema`），而不是从数据库枚举全部表。
- 大小写敏感判断：`isDataCollectionIdCaseSensitive` 仅当 Oracle 主版本为 11 时返回 `true`（[OracleDialect.java:73](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleDialect.java#L73)），供分配器的表名比较使用。
- 快照切分：`OracleChunkSplitter` 继承通用算法；`queryApproximateRowCnt` 由 `OracleUtils.queryApproximateRowCnt` 实现（[OracleUtils.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleUtils.java#L85)）：

```java
// OracleUtils.java:85-112（节选）
if (useSelectCount) {
    rowCountQuery = String.format("select count(*) from %s", quoteSchemaAndTable(tableId));
} else {
    rowCountQuery = String.format("select NUM_ROWS from all_tables where TABLE_NAME = '%s'", tableId.table());
    Boolean skipAnalyze = oracleSourceConfig.getSkipAnalyze();
    if (!skipAnalyze) {
        final String analyzeTable = String.format("analyze table %s compute statistics for table", quoteSchemaAndTable(tableId));
        jdbc.execute(analyzeTable);
    }
}
```

  | 选项 | 默认 | 行为 |
  |---|---|---|
  | `use_select_count` | `false` | `true` 时用 `count(*)` 精确统计（慢但准确） |
  | `skip_analyze` | `false` | `false` 时先执行 `analyze table ... compute statistics` 再读 `NUM_ROWS`；`true` 跳过 analyze 直接用现有统计信息 |

- `OracleDialect.createFetchTask`：`SnapshotSplit` → `OracleSnapshotFetchTask`；`IncrementalSplit` → `OracleRedoLogFetchTask`。
- `OracleSchema`（[OracleSchema.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleSchema.java#L38)）负责查询表结构（`queryTableSchema`）。

## 5.4 快照阶段：SCN watermark

`OracleSnapshotSplitReadTask.doExecute`（[OracleSnapshotSplitReadTask.java:121](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotSplitReadTask.java#L121)）：

```java
// OracleSnapshotSplitReadTask.java:130-155（节选，注释为中文说明）
final RedoLogOffset lowWatermark = OracleConnectionUtils.currentRedoLogOffset(jdbcConnection);
((SnapshotSplitChangeEventSourceContext) context).setLowWatermark(lowWatermark);
dispatcher.dispatchWatermarkEvent(
        ctx.partition.getSourcePartition(), snapshotSplit, lowWatermark, WatermarkKind.LOW);

// Snapshot step 2 - Snapshotting data
createDataEvents(ctx, snapshotSplit.getTableId());

final RedoLogOffset highWatermark = OracleConnectionUtils.currentRedoLogOffset(jdbcConnection);
((SnapshotSplitChangeEventSourceContext) context).setHighWatermark(highWatermark);
dispatcher.dispatchWatermarkEvent(
        ctx.partition.getSourcePartition(), snapshotSplit, highWatermark, WatermarkKind.HIGH);
```

`OracleConnectionUtils.currentRedoLogOffset`（[OracleConnectionUtils.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleConnectionUtils.java#L63)）：

```java
// OracleConnectionUtils.java:51, 63-85（节选）
private static final String SHOW_CURRENT_SCN = "SELECT CURRENT_SCN FROM V$DATABASE";

public static RedoLogOffset currentRedoLogOffset(JdbcConnection jdbc) {
    return jdbc.queryAndMap(SHOW_CURRENT_SCN, rs -> {
        if (rs.next()) {
            final String scn = rs.getString(1);
            return new RedoLogOffset(Scn.valueOf(scn).longValue());
        }
        throw new SeaTunnelException("Cannot read the scn via '" + SHOW_CURRENT_SCN + "'...");
    });
}
```

快照数据读取：

- `createDataEventsForTable` 使用 Oracle 的切分查询（按 `splitKey` 与 `splitStart/splitEnd`）执行 `SELECT`；
- 通过 `JdbcSourceEventDispatcher` 的 `SnapshotReceiver` 把每行转为 Debezium 快照 `SourceRecord`（`op = r`）；
- 队列容量规则与 MySQL 相同：快照分片 + `exactly_once=true` 时 `Integer.MAX_VALUE`。

## 5.5 exactly_once 回填：redo log 回补

Oracle 的 `OracleSnapshotFetchTask.execute`（[OracleSnapshotFetchTask.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L99)）实现了与 MySQL 对等的回填：

```java
// OracleSnapshotFetchTask.java:99-132（节选，注释为中文说明）
boolean changed = changeEventSourceContext.getHighWatermark()
        .isAfter(changeEventSourceContext.getLowWatermark());
if (!context.isExactlyOnce()) {
    taskRunning = false;
    return;
}
final IncrementalSplit backfillSplit = createBackfillRedoLogSplit(changeEventSourceContext);
// optimization that skip the redoLog read when the low watermark equals high watermark
if (!changed) {
    dispatchRedoLogEndEvent(backfillSplit, ...);
    taskRunning = false;
    return;
}
final OracleRedoLogFetchTask.RedoLogSplitReadTask backfillReadTask =
        createBackfillRedoLogReadTask(backfillSplit, sourceFetchContext);
OracleConnectorConfig oracleConnectorConfig = sourceFetchContext.getSourceConfig().getDbzConnectorConfig();
final OffsetContext.Loader<OracleOffsetContext> loader = new LogMinerOracleOffsetContextLoader(oracleConnectorConfig);
final OracleOffsetContext oracleOffsetContext = loader.load(backfillSplit.getStartupOffset().getOffset());
backfillReadTask.execute(new SnapshotRedoLogSplitChangeEventSourceContext(),
        sourceFetchContext.getPartition(), oracleOffsetContext);
```

流程：

1. 快照分片读完后，若 `exactly_once=false` 直接结束；否则构造 `[lowWatermark, highWatermark]` 的有界回填 split（`tableIds = [当前表]`）。
2. `low == high` 时无需回填，直接发 `WatermarkKind.END`。
3. 否则创建 `RedoLogSplitReadTask`，用 `LogMinerOracleOffsetContextLoader` 从 `lowWatermark`（SCN）加载 `OracleOffsetContext`，启动 LogMiner 有界读取。
4. 有界结束时（由 `EventProcessorFactory.reachEndingOffset` 判断，见 5.6），发送 `WatermarkKind.END` 并结束回填任务。
5. 与 MySQL 一样，`IncrementalSourceScanFetcher.pollSplitRecordsIfExactlyOnce` 会收集 `[LOW][snapshot][HIGH][redo changes][END]`，并用回补记录按主键重写快照缓冲区。

> 与 PostgreSQL 对照：Oracle 的 `if (!changed)` 分支之后是真正的回填执行；PostgreSQL 则是 `if (true)` 的 TODO 占位。

## 5.6 增量阶段：LogMiner

### 5.6.1 OracleRedoLogFetchTask 的启动

`OracleRedoLogFetchTask.execute`（[OracleRedoLogFetchTask.java:52](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/OracleRedoLogFetchTask.java#L52)）：

```java
// OracleRedoLogFetchTask.java:52-76（节选）
try (OracleConnection oracleConnection =
        OracleConnectionUtils.createOracleConnection(
                sourceFetchContext.getDbzConnectorConfig().getJdbcConfig())) {
    RedoLogSplitReadTask redoLogSplitReadTask =
            new RedoLogSplitReadTask(
                    dbzConnectorConfig,
                    oracleConnection,
                    sourceFetchContext.getDispatcher(),
                    sourceFetchContext.getErrorHandler(),
                    sourceFetchContext.getDatabaseSchema(),
                    sourceFetchContext.getSourceConfig().getOriginDbzConnectorConfig(),
                    sourceFetchContext.getStreamingChangeEventSourceMetrics(),
                    split);
    RedoLogSplitChangeEventSourceContext changeEventSourceContext =
            new RedoLogSplitChangeEventSourceContext();
    redoLogSplitReadTask.execute(changeEventSourceContext,
            sourceFetchContext.getPartition(), sourceFetchContext.getOffsetContext());
}
```

- `RedoLogSplitReadTask` 继承改造过的 `LogMinerStreamingChangeEventSource`（[OracleRedoLogFetchTask.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/OracleRedoLogFetchTask.java#L99)）。
- 重写 `createProcessor`（第 151 行）→ `EventProcessorFactory.createProcessor(...)`，注入当前 `redoLogSplit`，使事件处理器知道 `stopOffset`。

### 5.6.2 LogMiner 读取循环

Debezium 的 LogMiner 流式读取（SeaTunnel 复制并改造的 `LogMinerStreamingChangeEventSource`）大致做：

1. 根据起始 SCN（`RedoLogOffset.scn`）选择需要挖掘的归档日志/在线日志文件，启动/复用 LogMiner 会话；
2. 查询 `V$LOGMNR_CONTENTS` 得到 `LogMinerEventRow`（SCN、表、操作类型、`SQL_REDO`/`SQL_UNDO`/`CSF` 等）；
3. `AbstractLogMinerEventProcessor` 按事务聚合事件（`AbstractTransaction`），把 `LogMinerEventRow` 的 DML 解析为前后镜像，构造 Debezium `SourceRecord`：
   - INSERT → `CREATE`
   - UPDATE → `UPDATE`（before/after）
   - DELETE → `DELETE`
   - DDL → schema change 事件（开启时）
4. 通过 `JdbcSourceEventDispatcher` 写入 `ChangeEventQueue`，由 `IncrementalSourceStreamFetcher` 轮询与过滤。

**有界回填的停止条件**（`EventProcessorFactory.reachEndingOffset`，[EventProcessorFactory.java:257](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/EventProcessorFactory.java#L257)）：

```java
// EventProcessorFactory.java:257-286（节选）
public static boolean reachEndingOffset(
        OraclePartition partition, LogMinerEventRow row, IncrementalSplit redoLogSplit,
        ErrorHandler errorHandler, JdbcSourceEventDispatcher dispatcher,
        ChangeEventSource.ChangeEventSourceContext context) {
    if (isBoundedRead(redoLogSplit)) {
        final RedoLogOffset currentRedoLogOffset = new RedoLogOffset(row.getScn().longValue());
        if (currentRedoLogOffset.isAtOrAfter(redoLogSplit.getStopOffset())) {
            dispatcher.dispatchWatermarkEvent(
                    partition.getSourcePartition(), redoLogSplit, currentRedoLogOffset, WatermarkKind.END);
            ((OracleSnapshotFetchTask.SnapshotRedoLogSplitChangeEventSourceContext) context).finished();
            return true;
        }
    }
    return false;
}
```

- 处理器在 `processRow` 中先调用 `reachEndingOffset`，返回 `true` 时直接结束（不再调用 `super.processRow`）。
- `isBoundedRead` 判断条件：`!RedoLogOffset.NO_STOPPING_OFFSET.equals(redoLogSplit.getStopOffset())`。即全局增量读取（stopOffset = NO_STOPPING_OFFSET）不受此限制，只有快照回填这种有界 split 才会提前结束。

### 5.6.3 对 Debezium LogMiner 类的定制

| 类 | 修改点（源码注释） |
|---|---|
| `LogMinerStreamingChangeEventSource`（[LogMinerStreamingChangeEventSource.java:72](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerStreamingChangeEventSource.java#L72)） | ① `createProcessor` 改为 `protected`，便于子类注入自定义有界 processor；② `resolveFlushStrategy()`（[LogMinerStreamingChangeEventSource.java:1018](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerStreamingChangeEventSource.java#L1018)）在 `log.mining.read.only=true` 时返回 `ReadOnlyLogWriterFlushStrategy` |
| `ReadOnlyLogWriterFlushStrategy`（[ReadOnlyLogWriterFlushStrategy.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/logwriter/ReadOnlyLogWriterFlushStrategy.java)） | `flush(Scn)`、`close()` 都是 no-op：不调用 LGWR/不写数据库，适配只读账号或 ADG 备库场景 |
| `LogMinerAdapter`（[LogMinerAdapter.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerAdapter.java#L63)） | 把 SCN 比较的 `<` 改为 `<=`，以便快照期间当前 SCN 正好落在 START/INSERT/DELETE/UPDATE 事件上时仍能抓到进行中的事务 |
| `AbstractLogMinerEventProcessor` | 复制后配合 `EventProcessorFactory` 的子类扩展出 `processRow` 的有界停止逻辑 |

> `resolveFlushStrategy` 的完整分支：

```java
// LogMinerStreamingChangeEventSource.java:1018-1026（节选）
public LogWriterFlushStrategy resolveFlushStrategy() {
    if (connectorConfig.getConfig()
            .getBoolean(OracleSourceConfigFactory.LOG_MINING_READONLY_KEY, false)) {
        return new ReadOnlyLogWriterFlushStrategy();
    }
    if (connectorConfig.isRacSystem()) {
        return new RacCommitLogWriterFlushStrategy(connectorConfig, jdbcConfiguration, streamingMetrics);
    }
    return new CommitLogWriterFlushStrategy(jdbcConnection);
}
```

### 5.6.4 `log.mining.strategy`：online_catalog vs redo_log_catalog

- 默认 `online_catalog`：LogMiner 使用**在线数据字典**解析 redo；需要数据库处于 OPEN 状态；开销小。
- `redo_log_catalog`：LogMiner 使用**重做日志中的字典**（需要额外字典日志/较大 UNDO）；可在备库/只读打开场景使用，也是 Schema 变更与持续挖掘时的策略。
- SeaTunnel 在 `schema-changes.enabled=true` 时强制 `redo_log_catalog`（[OracleSourceConfigFactory.java:103](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L103)），否则若用户通过 `debezium` 显式把策略改回 `online_catalog` 就抛异常。

```mermaid
sequenceDiagram
    autonumber
    participant SF as ScanFetcher
    participant ST as OracleSnapshotSplitReadTask
    participant DB as Oracle
    participant Q as ChangeEventQueue
    participant BF as RedoLogSplitReadTask
    participant EP as EventProcessorFactory Processor

    SF->>ST: execute(context)
    ST->>DB: SELECT CURRENT_SCN FROM V$DATABASE (low)
    ST->>Q: WatermarkEvent(LOW, RedoLogOffset)
    ST->>DB: SELECT ... WHERE pk bounds
    loop 每一行
        DB-->>ST: row
        ST->>Q: SourceRecord(op=r)
    end
    ST->>DB: SELECT CURRENT_SCN FROM V$DATABASE (high)
    ST->>Q: WatermarkEvent(HIGH, RedoLogOffset)
    alt exactly_once = true 且 low != high
        ST->>BF: execute(backfillSplit[low, high])
        BF->>DB: LogMiner 会话挖掘 [low, high]
        loop 每个 LogMinerEventRow
            BF->>EP: processRow(row)
            EP->>EP: reachEndingOffset? row.scn >= high
            EP-->>Q: SourceRecord(update/insert/delete)
        end
        EP->>Q: WatermarkEvent(END, high)
    end
    SF->>Q: poll records
    SF->>SF: exactly-once: 按主键重写 outputBuffer
    SF-->>SF: 输出 [LOW, normalized..., HIGH]
```

## 5.7 RedoLogOffset 与 SCN 比较

`RedoLogOffset`（[RedoLogOffset.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffset.java#L32)）：

| 字段 Key | 含义 |
|---|---|
| `scn` | System Change Number，Redo Log 位点主键 |
| `commit_scn` | 事务提交 SCN（可选） |
| `lcr_position` | 事务内 LCR 位置（可选） |

特殊常量：

- `INITIAL_OFFSET = new RedoLogOffset(0L)`；
- `NO_STOPPING_OFFSET = new RedoLogOffset(Long.MIN_VALUE)`，在 `compareTo` 中作为最大位点处理。

`compareTo`（[RedoLogOffset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffset.java)）：

1. `NO_STOPPING_OFFSET` 参与时按最大处理（双方都是则相等）；
2. 否则比较 `scn`：用 Oracle `Scn.valueOf(...)` 比较数值大小；
3. 一方 `scn` 为空：空的一方视为更早（返回 `-1` / `1`）；
4. 都为空：相等（`0`）。

## 5.8 Schema 演进（DDL）

开启 `schema-changes.enabled=true` 时：

1. `OracleIncrementalSource.createDebeziumDeserializationSchema` 注入 `OracleSchemaChangeResolver`（`SeaTunnelRowDebeziumDeserializeSchema`），并设置 `tableIdStructMap = tableChanges()`（初始化时查询各表的当前 schema，作为 Debezium 初始表结构）。
2. Debezium Oracle Connector 在 LogMiner 事件中识别 DDL（redo 中的 DDL 记录），发出 schema change 的 `SourceRecord`。
3. `OracleSchemaChangeResolver`（[OracleSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSchemaChangeResolver.java#L32)）使用 `CustomOracleAntlrDdlParser`（[CustomOracleAntlrDdlParser.java:33](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/parser/CustomOracleAntlrDdlParser.java#L33)，继承 Debezium `OracleDdlParser`）解析 `ALTER TABLE`；自定义 listener（`CustomAlterTableParserListener`、`CustomColumnDefinitionParserListener` 等）收集 add / drop / rename / modify column 事件。
4. `AbstractSchemaChangeResolver.resolve` 生成 `AlterTableColumnsEvent`；`deserializeSchemaChangeRecord` 更新 `tables` 中的 `CatalogTable` 并重建 `tableRowConverters`，再发往下游。
5. 如果用户同时设置了 `schema-changes.enabled=true` 与 `debezium["log.mining.strategy"]=online_catalog`，启动时抛 `Debezium log mining strategy must be set to redo_log_catalog when schema changes are enabled`（[OracleSourceConfigFactory.java:150](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L150)）。

限制：官方文档说明仅支持 `add column`、`drop column`、`rename column`、`modify column`；与 MySQL 共用 `AbstractSchemaChangeResolver` 的 `ALTER TABLE` 白名单。

## 5.9 端到端示例：一条 UPDATE 的旅程

沿用 `SHOP.ORDERS(ID NUMBER PRIMARY KEY, STATUS VARCHAR2(16), AMOUNT NUMBER(10,2))`，执行：

```sql
UPDATE SHOP.ORDERS SET STATUS = 'PAID', AMOUNT = 100.00 WHERE ID = 7;
```

1. **Redo Log**：Oracle 把变更写入 online redo log（`ARCHIVELOG` 模式下归档）；变更向量（change vector）包含更新前后列值（列级 redo）。
2. **LogMiner**：Debezium 启动/更新 LogMiner 会话，从起始 SCN 开始挖掘：

```text
V$LOGMNR_CONTENTS 行（示意）:
  SCN=..., COMMIT_SCN=..., OPERATION=UPDATE, TABLE_NAME=ORDERS, OWNER=SHOP,
  SQL_REDO="update \""SHOP"\".\"ORDERS\" set ... where ...", CSF=...
```

   注：具体 `SQL_REDO` 文本取决于补充日志配置；`AbstractLogMinerEventProcessor` 解析 redo 中的列级数据得到前后镜像。
3. **Debezium 转换**：`OracleStreamingChangeEventSource`/`LogMinerStreamingChangeEventSource` 产生 `SourceRecord`：

| 字段 | 内容（示意） |
|---|---|
| `topic` | `oracle_logminer.SHOP.ORDERS` |
| `key` | `{"ID": 7}` |
| `value.before` | `{"ID": 7, "STATUS": "CREATED", "AMOUNT": 90.00}` |
| `value.after` | `{"ID": 7, "STATUS": "PAID", "AMOUNT": 100.00}` |
| `value.op` | `"u"` |
| `value.source` | `scn`, `commit_scn`, `ts_ms`, `user_name`, `table`, `schema` 等 |
| `sourceOffset` | 对应 `RedoLogOffset` 的 `scn` / `commit_scn` / `lcr_position` |

4. **SeaTunnel 反序列化**：`SeaTunnelRowDebeziumDeserializeSchema` 输出两条 `SeaTunnelRow`：

| 输出行 | `RowKind` | 字段 |
|---|---|---|
| 1 | `UPDATE_BEFORE` | `[7, 'CREATED', 90.00]` |
| 2 | `UPDATE_AFTER` | `[7, 'PAID', 100.00]` |

5. **位点推进**：`IncrementalSourceRecordEmitter` 把 `IncrementalSplitState.startupOffset` 更新为当前 `RedoLogOffset`（SCN）；checkpoint 时随 split state 保存。

> Oracle 的 `DataSourceDialect.commitChangeLogOffset` 使用默认空实现（无外部提交位点，LogMiner 的续读位点完全由 Split State 的 SCN 驱动）。

## 5.10 恢复与容错

- **快照阶段**：
  - Enumerator 状态 `HybridPendingSplitsState`；Reader 状态 `SnapshotSplitState`（low/high SCN）。
  - 恢复时已完成快照分片直接上报 watermark；未完成的快照分片重新扫描。
  - `exactly_once` 的回填 split 在恢复场景同样按 SCN 区间重放。
- **增量阶段**：
  - `IncrementalSplitState.startupOffset` 是 `RedoLogOffset` 的字符串 map（`scn` 等）；恢复时 `OracleSourceFetchTaskContext.configure` 通过 `LogMinerOracleOffsetContextLoader` 加载 `OracleOffsetContext`，LogMiner 从该 SCN 之后继续挖掘。
  - `EmbeddedDatabaseHistory` 的表结构历史来自 `IncrementalSplit.historyTableChanges`（若有）或当前查询的 schema。
- **事务聚合**：LogMiner 按提交顺序输出事件，`AbstractLogMinerEventProcessor` 负责把同一事务的行事件聚合、并在提交时按顺序发出；未提交事务的状态保存在 processor 内部（split 级），崩溃后基于起始 SCN 重放。

## 5.11 前置条件、边界与常见问题

**数据库前置条件**（参考 Debezium Oracle 与 `docs/en/connector-v2/source/Oracle-CDC.md`）：

- 数据库运行在 `ARCHIVELOG` 模式；
- 开启最小补充日志（`ALTER DATABASE ADD SUPPLEMENTAL LOG DATA`），并确保对应表的列日志（代码会检查 `ALL COLUMN LOGGING` 相关场景）；
- 创建专用 LogMiner 账号并授予权限：如 `CREATE SESSION`、`SELECT` 表权限、`LOGMINING`、`SELECT ON V_$DATABASE`、`SELECT ON V_$LOGMNR_CONTENTS`、`SELECT ON V_$ARCHIVED_LOG` 等（具体清单见官方文档）；
- 配置 `log.mining.continuous.mine` 是禁止的（文档 Notice：Debezium Oracle 连接器自行检测日志切换，不要设置该属性）；
- Oracle 表名、库名必须大写，表格式 `${database}.${schema}.${table}` 或 `${schema}.${table}`；
- 单 database 限制；
- 使用 `redo_log_catalog` 或 Schema 变更时注意 UNDO 保留与字典日志空间。

**代码级边界**：

| 场景 | 行为 |
|---|---|
| `startup.mode` 可选值 | 代码：`INITIAL` / `LATEST`（[OracleSourceOptions.java:31](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L31)）；描述/文档提到 `earliest`/`timestamp`/`specific`，但当前 `singleChoice` 未开放 |
| `stop.mode` 可选值 | 代码：仅 `NEVER`（[OracleSourceOptions.java:42](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L42)） |
| 表发现 | 来自用户配置/解析出的 `CatalogTable`（`tableMap`），不是全库自动发现；未配置的表不会被捕获 |
| `use_select_count` / `skip_analyze` | 控制快照切分的行数估算方式（见 5.3） |
| `log.mining.read.only` | 硬编码 `true`，只读 LogMiner，不写数据库 |
| Schema 变更 | 需 `schema-changes.enabled=true` 且 `log.mining.strategy=redo_log_catalog`；仅支持 4 类列变更 |
| 无主键/唯一键且 `exactly_once=true` | 通用基座抛 `UnsupportedOperationException` |
| `12c+` 与 `11g` 表名大小写 | `isDataCollectionIdCaseSensitive` 仅 11g 返回 true |

---

# 第 6 章 三者横向对比

## 6.1 实现机制对比

| 维度 | MySQL-CDC | PostgreSQL-CDC | Oracle-CDC |
|---|---|---|---|
| 底层捕获 | binlog（Debezium `MySqlConnector`） | WAL 逻辑复制（Debezium `PostgresConnector`，默认 `pgoutput`） | Redo Log（Debezium `OracleConnector` + LogMiner） |
| 快照读取任务 | `MySqlSnapshotSplitReadTask` | `PostgresSnapshotSplitReadTask` | `OracleSnapshotSplitReadTask` |
| low/high watermark 来源 | `SHOW MASTER STATUS`（binlog file+pos / GTID） | `currentXLogLocation()` + `currentTransactionId()`（LSN） | `SELECT CURRENT_SCN FROM V$DATABASE`（SCN） |
| 增量读取任务 | `MySqlBinlogFetchTask`（内部 `MySqlStreamingChangeEventSource`） | `PostgresWalFetchTask`（`PostgresStreamingChangeEventSource` + 复制连接） | `OracleRedoLogFetchTask`（内部 `RedoLogSplitReadTask extends LogMinerStreamingChangeEventSource`） |
| exactly-once 回填 | ✅ 实现：`MySqlBinlogSplitReadTask` 读 `[low, high]` binlog 并重写缓冲 | ❌ 未实现：`PostgresSnapshotFetchTask` 中 `// todo Add backfill task` + `if (true)` 直接发 END | ✅ 实现：`OracleRedoLogFetchTask.RedoLogSplitReadTask` 读 `[low, high]` redo 并重写缓冲 |
| 回填提前结束 | `low == high` 时跳过（发 END） | 无回填 | `low == high` 时跳过（发 END） |
| 增量提前结束条件 | `BinlogOffset.isAtOrAfter(stopOffset)`（`MySqlBinlogSplitReadTask` 内） | 由 Debezium `PostgresStreamingChangeEventSource` 处理 stop | `EventProcessorFactory.reachEndingOffset`：`row.scn >= stopOffset` 发 END 并停止 |
| 位点字段 | `file`、`pos`、`gtids`、`event`、`row`、`ts_sec`、`server_id` | `lsn`、`txId`、`xmin`、`ts_usec` | `scn`、`commit_scn`、`lcr_position` |
| 位点比较 | GTID 优先，否则 file+pos；再比 skip events/rows | 仅比较 LSN | 比较 SCN |
| 外部位点提交 | 无（`commitChangeLogOffset` 默认空实现） | 有：checkpoint 完成后更新复制槽 `confirmed_flush_lsn`（`PostgresDialect.commitChangeLogOffset` → `PostgresWalFetchTask.commitCurrentOffset`） | 无（默认空实现） |
| 服务端资源 | 无持久状态（binlog 保留受服务端配置控制） | 逻辑复制槽 + publication（槽会保留 WAL） | LogMiner 会话（只读 flush） |
| Schema 演进 | ✅ `SupportSchemaEvolution`，`MySqlSchemaChangeResolver` + `CustomMySqlAntlrDdlParser` | ❌ 未实现，`include.schema.changes` 硬编码 `false` | ✅ `SupportSchemaEvolution`，`OracleSchemaChangeResolver` + `CustomOracleAntlrDdlParser`；需 `redo_log_catalog` |
| 定制 Debezium 类 | `MySqlStreamingChangeEventSource`（GTID 合并修复）、`GtidUtils.fixRestoredGtidSet` | `PostgresOffsetContext`、`TypeRegistry`、`CustomPostgresValueConverter`、`PostgresObjectUtils` | `LogMinerAdapter`、`LogMinerStreamingChangeEventSource`、`ReadOnlyLogWriterFlushStrategy`、`AbstractLogMinerEventProcessor` |
| 表发现方式 | `TableDiscoveryUtils.listTables` + 过滤条件 | `TableDiscoveryUtils.listTables` + `REPLICA IDENTITY FULL` 强制检查 | 来自用户配置/解析出的 `CatalogTable`（`tableMap.keySet()`） |
| 近似行数 | `SHOW TABLE STATUS` 第 5 列 | `pg_class.reltuples` | `all_tables.NUM_ROWS`（可先 `analyze table`）或 `count(*)`（`use_select_count`） |
| 代码实际 `startup.mode` | `INITIAL` / `EARLIEST` / `LATEST` / `SPECIFIC` | `INITIAL` / `EARLIEST` / `LATEST` | `INITIAL` / `LATEST`（描述/文档还写了 earliest/timestamp/specific） |
| 代码实际 `stop.mode` | `LATEST` / `SPECIFIC` / `NEVER` | `NEVER` | `NEVER` |
| 默认 `exactly_once` | `false` | `false` | `false` |
| 默认 `schema-changes.enabled` | `false` | 不适用（硬编码 false） | `false` |
| 硬编码特殊配置 | `offset.flush.interval.ms=Long.MAX_VALUE`、`tombstones.on.delete=false`、`bigint.unsigned.handling.mode=precise` | `include.schema.changes=false` | `log.mining.read.only=true`、`tombstones.on.delete=false` |

## 6.2 语义与能力对比

| 能力 | MySQL-CDC | PostgreSQL-CDC | Oracle-CDC |
|---|---|---|---|
| 全量 + 增量一体化（INITIAL） | ✅ | ✅ | ✅ |
| 并行快照切分 | ✅ | ✅ | ✅ |
| `exactly_once`（理论/设计） | ✅ 配置项 + 回填实现 + watermark 过滤 | ⚠️ 有配置项与 watermark 过滤，但快照回填缺失 | ✅ 配置项 + 回填实现 + watermark 过滤 |
| Schema Evolution | ✅ 4 类列变更（add/drop/rename/modify） | ❌ | ✅ 4 类列变更（add/drop/rename/modify） |
| 输出 `compatible_debezium_json` | ✅（`format`） | ✅ | ✅ |
| `SupportParallelism` | ✅（`server-id` 范围分配给每个 Reader 唯一 id） | ✅（注意：一个逻辑复制槽同一时刻只允许一个活跃消费者，调大 `incremental.parallelism` 时需实测 slot 行为） | ✅（每个 Reader 独立 `SourceConfig` 与 LogMiner 上下文） |
| 需要主键/唯一键才能切分 | 是（否则单分片；exactly_once 禁止无键） | 是 | 是 |
| 数据库前置条件 | `binlog_format=ROW`、`binlog_row_image=FULL`、复制权限、binlog 保留、server-id | `wal_level=logical`、`REPLICA IDENTITY FULL`、复制权限、复制槽/发送器配额、解码插件 | `ARCHIVELOG`、补充日志、LogMiner 权限、专用账号、大写下表名、单 database |
| 表名/大小写 | 取决于 lower_case_table_names | `schema.table` 形式 | 必须全大写；12c+ 视为不区分大小写 |

## 6.3 选型建议

- **MySQL**：最成熟、功能最全（Schema 演进 + 完整回填）。注意 `server-id` 范围分配、GTID 与 binlog 保留。
- **PostgreSQL**：依赖逻辑复制槽与 `REPLICA IDENTITY FULL`，表结构变更需自行处理；当前版本不要盲目开启 `exactly_once`（回填 TODO）。
- **Oracle**：依赖 LogMiner 权限与归档/补充日志配置，资源投入最高（UNDO、归档、LogMiner 日志）；注意代码实际只开放 `INITIAL`/`LATEST` 两种启动模式，`schema-changes.enabled` 必须配合 `redo_log_catalog`。

---

# 第 7 章 常见失败点与排查清单

| 现象 / 报错 | 连接器 | 根因 | 排查 / 处理 |
|---|---|---|---|
| `Exactly once is enabled, but not found primary key or unique key for table xxx` | 通用 | 开启 `exactly_once=true`，但该表没有可用于切分的主键/唯一键 | 为表添加主键/唯一键，或关闭 `exactly_once` |
| `No evenly split column found for table xxx, use single split`（warn） | 通用 | 切分列不存在或类型不在 `TINYINT/SMALLINT/INT/BIGINT/DECIMAL/STRING` 中 | 单分片全表扫描；大表建议确认主键类型 |
| `Table xxx does not have a full replica identity, please execute: ALTER TABLE xxx REPLICA IDENTITY FULL;` | PostgreSQL | 捕获表 `REPLICA IDENTITY` 不是 `FULL` | 执行提示中的 SQL 或修改表 `REPLICA IDENTITY` |
| `Creation of replication slot failed` / `already exists`（warn） | PostgreSQL | 同一数据库/同名 slot 已存在，或权限不足、`max_replication_slots` 用尽 | 为每个作业配置唯一 `slot.name`；检查权限与 `pg_replication_slots` |
| `replication slot "xxx" is active for PID ...`（PG 服务端报错） | PostgreSQL | 同一 slot 被另一个连接占用（多个 Reader / 多个作业共用 slot） | 确认 `slot.name` 唯一；并发读取时检查 slot 是否被占用 |
| PostgreSQL 数据不一致 / `exactly_once=true` 无效 | PostgreSQL | `PostgresSnapshotFetchTask` 中回填为 `// todo Add backfill task` + `if (true)` 占位 | 当前基线需关闭 `exactly_once` 或做业务对账，等待回填实现 |
| `Debezium log mining strategy must be set to redo_log_catalog when schema changes are enabled` | Oracle | `schema-changes.enabled=true`，但 `debezium["log.mining.strategy"]` 仍是 `online_catalog` | 移除该透传配置或改为 `redo_log_catalog` |
| `Cannot read the scn via 'SELECT CURRENT_SCN FROM V$DATABASE'` | Oracle | 账号无 `V$DATABASE` 查询权限或数据库不可用 | 授予 `SELECT ON V_$DATABASE` 等权限 |
| `Oracle database name must be in all uppercase` / `Oracle table name must be in all uppercase` / `Oracle table name format must be is ...` | Oracle | 库名/表名小写或表名不是 `schema.table` / `db.schema.table` | 将表名改为大写并补全 schema |
| `Oracle only supports single database` | Oracle | `database-names` 配置了多个库 | 只保留一个 database |
| 配置了 `log.mining.continuous.mine` | Oracle | 文档明确禁止该属性（Debezium 自行检测日志切换） | 从 `debezium` 透传配置中删除 |
| `Failed to resolve schemaChangeEvent, just skip`（warn） | MySQL / Oracle | DDL 不受支持（非 `ALTER TABLE`）或表找不到、解析失败 | 查看日志中的 DDL；当前仅支持 4 类列变更 |
| `SQLException: ... server-id` / 多个 Reader 抢同一个 server-id | MySQL | `server-id` 未分配范围，多个 Reader 使用相同 server id | 配置 `server-id` 范围（如 `5400-5408`），确保范围长度 >= Reader 并行度 |
| 恢复后 binlog 卡住 / 等待不存在的 GTID | MySQL | checkpoint 中的 GTID 集合超前于服务器当前 GTID | 依赖 `GtidUtils.fixRestoredGtidSet` 修正；确认未手动改过 offset；检查 binlog 保留 |
| `ClassNotFoundException` / `NoSuchMethodError`（Debezium 相关） | 通用 | Debezium 版本不匹配；自行透传 `debezium` 属性启用了 `log.mining.continuous.mine`；依赖冲突 | 使用连接器内置 Debezium 1.9.8 兼容版本；检查 plugins/lib 目录依赖 |
| 快照期间连接超时 | MySQL | `interactive_timeout` / `wait_timeout` 过短，大表快照被服务端断开 | 调大服务端超时或减小分片/并发（文档 Notes） |
| 快照报内存压力 / OOM | 通用 | `exactly_once=true` 时快照队列 `Integer.MAX_VALUE` + `outputBuffer` 缓存整片数据 | 调小 `snapshot.split.size` 降低单分片大小，或评估关闭 exactly_once |
| `SchemaChangeEvent` 顺序错乱 / 下游 schema 不匹配 | MySQL / Oracle | DDL 与 DML 交错在同一个流中 | 确认为流式读取（非 `compatible_debezium_json`），下游支持 `SchemaChangeEvent`；检查 `schema-changes.enabled` |

---

# 附录 A 源码索引

## A.1 共享基座（connector-cdc-base）

| 主题 | 链接 |
|---|---|
| `IncrementalSource` 总编排 / `createReader` / `createEnumerator` / `restoreEnumerator` | [IncrementalSource.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/IncrementalSource.java#L85) |
| `HybridSplitAssigner.getNext` | [HybridSplitAssigner.java:95](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/HybridSplitAssigner.java#L95) |
| `SnapshotSplitAssigner` | [SnapshotSplitAssigner.java:53](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/SnapshotSplitAssigner.java#L53) |
| `IncrementalSplitAssigner` | [IncrementalSplitAssigner.java:53](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L53) |
| `AbstractJdbcSourceChunkSplitter.generateSplits` | [AbstractJdbcSourceChunkSplitter.java:64](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/splitter/AbstractJdbcSourceChunkSplitter.java#L64) |
| `IncrementalSourceReader` | [IncrementalSourceReader.java:62](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceReader.java#L62) |
| `IncrementalSourceSplitReader` | [IncrementalSourceSplitReader.java:44](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceSplitReader.java#L44) |
| `IncrementalSourceScanFetcher` | [IncrementalSourceScanFetcher.java:54](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L54) |
| `IncrementalSourceStreamFetcher`（`shouldEmit`） | [IncrementalSourceStreamFetcher.java:221](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L221) |
| `IncrementalSourceRecordEmitter` | [IncrementalSourceRecordEmitter.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceRecordEmitter.java#L63) |
| `SeaTunnelRowDebeziumDeserializeSchema` | [SeaTunnelRowDebeziumDeserializeSchema.java:66](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/debezium/row/SeaTunnelRowDebeziumDeserializeSchema.java#L66) |
| `AbstractSchemaChangeResolver` | [AbstractSchemaChangeResolver.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/schema/AbstractSchemaChangeResolver.java) |
| `JdbcSourceFetchTaskContext`（history 注册 / 回填重写） | [JdbcSourceFetchTaskContext.java:167](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java#L167) |
| `SnapshotSplit` / `IncrementalSplit` / `SnapshotSplitState` / `IncrementalSplitState` | [SnapshotSplit.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/split/SnapshotSplit.java) / [IncrementalSplit.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/split/IncrementalSplit.java) / [SnapshotSplitState.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/split/state/SnapshotSplitState.java) / [IncrementalSplitState.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/split/state/IncrementalSplitState.java) |
| 选项定义 | [SourceOptions.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/option/SourceOptions.java) / [JdbcSourceOptions.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/option/JdbcSourceOptions.java) |

## A.2 MySQL-CDC

| 主题 | 链接 |
|---|---|
| `MySqlIncrementalSource` | [MySqlIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java#L58) |
| `MySqlIncrementalSourceFactory` | [MySqlIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSourceFactory.java) |
| `MySqlSourceConfigFactory` | [MySqlSourceConfigFactory.java:60](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/config/MySqlSourceConfigFactory.java#L60) |
| `MySqlDialect` | [MySqlDialect.java:53](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlDialect.java#L53) |
| `MySqlChunkSplitter` | [MySqlChunkSplitter.java:39](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/enumerator/MySqlChunkSplitter.java#L39) |
| `MySqlSourceFetchTaskContext` | [MySqlSourceFetchTaskContext.java:83](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L83) |
| `MySqlSnapshotSplitReadTask`（low/high watermark） | [MySqlSnapshotSplitReadTask.java:127](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotSplitReadTask.java#L127) |
| `MySqlSnapshotFetchTask`（回填入口） | [MySqlSnapshotFetchTask.java:82](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotFetchTask.java#L82) |
| `MySqlBinlogFetchTask`（含 `MySqlBinlogSplitReadTask`） | [MySqlBinlogFetchTask.java:54](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L54) |
| `BinlogOffset` | [BinlogOffset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/offset/BinlogOffset.java) |
| `BinlogOffsetFactory` | [BinlogOffsetFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/offset/BinlogOffsetFactory.java) |
| `MySqlSchemaChangeResolver` / `CustomMySqlAntlrDdlParser` | [MySqlSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSchemaChangeResolver.java#L32) / [CustomMySqlAntlrDdlParser.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/parser/CustomMySqlAntlrDdlParser.java#L38) |
| `MySqlStreamingChangeEventSource`（Debezium 补丁） | [MySqlStreamingChangeEventSource.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/MySqlStreamingChangeEventSource.java#L99) |
| `GtidUtils` | [GtidUtils.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/GtidUtils.java#L38) |
| `MySqlSourceOptions` | [MySqlSourceOptions.java:29](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSourceOptions.java#L29) |

## A.3 PostgreSQL-CDC

| 主题 | 链接 |
|---|---|
| `PostgresIncrementalSource` | [PostgresIncrementalSource.java:56](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSource.java#L56) |
| `PostgresIncrementalSourceFactory` | [PostgresIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSourceFactory.java) |
| `PostgresSourceConfigFactory` | [PostgresSourceConfigFactory.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/config/PostgresSourceConfigFactory.java#L58) |
| `PostgresOptions` | [PostgresOptions.java:27](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/option/PostgresOptions.java#L27) |
| `PostgresDialect`（表发现 / 前置检查 / 位点提交） | [PostgresDialect.java:60](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L60) |
| `PostgresChunkSplitter` | [PostgresChunkSplitter.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/enumerator/PostgresChunkSplitter.java) |
| `PostgresSourceFetchTaskContext`（slot 初始化） | [PostgresSourceFetchTaskContext.java:196](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/PostgresSourceFetchTaskContext.java#L196) |
| `PostgresSnapshotSplitReadTask` | [PostgresSnapshotSplitReadTask.java:117](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotSplitReadTask.java#L117) |
| `PostgresSnapshotFetchTask`（回填 TODO） | [PostgresSnapshotFetchTask.java:74](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotFetchTask.java#L74) |
| `PostgresWalFetchTask` | [PostgresWalFetchTask.java:37](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/wal/PostgresWalFetchTask.java#L37) |
| `PostgresUtils.currentLsn` | [PostgresUtils.java:296](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresUtils.java#L296) |
| `LsnOffset` / `LsnOffsetFactory` | [LsnOffset.java:30](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffset.java#L30) / [LsnOffsetFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffsetFactory.java) |
| Debezium 定制类 | [PostgresOffsetContext.java:46](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/PostgresOffsetContext.java#L46) / [TypeRegistry.java:47](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/TypeRegistry.java#L47) / [CustomPostgresValueConverter.java:28](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/CustomPostgresValueConverter.java#L28) |
| `PostgresSourceOptions` | [PostgresSourceOptions.java:29](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresSourceOptions.java#L29) |

## A.4 Oracle-CDC

| 主题 | 链接 |
|---|---|
| `OracleIncrementalSource` | [OracleIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSource.java#L58) |
| `OracleIncrementalSourceFactory` | [OracleIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSourceFactory.java) |
| `OracleSourceConfigFactory` | [OracleSourceConfigFactory.java:81](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L81) |
| `OracleDialect` | [OracleDialect.java:93](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleDialect.java#L93) |
| `OracleChunkSplitter` / `OracleUtils.queryApproximateRowCnt` | [OracleChunkSplitter.java:43](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/enumerator/OracleChunkSplitter.java#L43) / [OracleUtils.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleUtils.java#L85) |
| `OracleSourceFetchTaskContext` | [OracleSourceFetchTaskContext.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java) |
| `OracleSnapshotSplitReadTask` | [OracleSnapshotSplitReadTask.java:121](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotSplitReadTask.java#L121) |
| `OracleSnapshotFetchTask`（回填） | [OracleSnapshotFetchTask.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L99) |
| `OracleRedoLogFetchTask`（含 `RedoLogSplitReadTask`） | [OracleRedoLogFetchTask.java:44](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/OracleRedoLogFetchTask.java#L44) |
| `EventProcessorFactory.reachEndingOffset` | [EventProcessorFactory.java:257](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/EventProcessorFactory.java#L257) |
| `OracleConnectionUtils.currentRedoLogOffset` | [OracleConnectionUtils.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleConnectionUtils.java#L63) |
| `RedoLogOffset` | [RedoLogOffset.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffset.java#L32) |
| `OracleSchemaChangeResolver` / `CustomOracleAntlrDdlParser` | [OracleSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSchemaChangeResolver.java#L32) / [CustomOracleAntlrDdlParser.java:33](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/parser/CustomOracleAntlrDdlParser.java#L33) |
| LogMiner 定制类 | [LogMinerAdapter.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerAdapter.java#L63) / [LogMinerStreamingChangeEventSource.java:72](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerStreamingChangeEventSource.java#L72) / [ReadOnlyLogWriterFlushStrategy.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/logwriter/ReadOnlyLogWriterFlushStrategy.java) / [AbstractLogMinerEventProcessor.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/processor/AbstractLogMinerEventProcessor.java) |
| `OracleSourceOptions` | [OracleSourceOptions.java:31](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L31) |

## A.5 官方文档

- [MySQL-CDC.md](file:///D:/Seatunnal/seatunnel/docs/en/connector-v2/source/MySQL-CDC.md)
- [PostgreSQL-CDC.md](file:///D:/Seatunnal/seatunnel/docs/en/connector-v2/source/PostgreSQL-CDC.md)
- [Oracle-CDC.md](file:///D:/Seatunnal/seatunnel/docs/en/connector-v2/source/Oracle-CDC.md)
- [CDC 基座 README（若有）]：`seatunnel-connectors-v2/connector-cdc/` 各模块 `pom.xml`

---

# 附录 B 术语表

| 术语 | 含义 |
|---|---|
| CDC（Change Data Capture） | 变更数据捕获：从数据库日志或变更流中捕获 INSERT/UPDATE/DELETE/DDL 并向下游输出 |
| 增量快照（Incremental Snapshot） | 无锁、可并行、可断点续传的全量快照；快照期间发生的变更通过日志回补/watermark 过滤对齐 |
| Split（分片） | SeaTunnel Source 的最小并行与状态单位；本文涉及 `SnapshotSplit`（快照分片）与 `IncrementalSplit`（增量分片） |
| Watermark | 本文指携带日志位点的内部标记事件：`LOW` / `HIGH` / `END`（以及 Schema 变更前后的 watermark） |
| `lowWatermark` / `highWatermark` | 快照分片读取前后采集的日志位点；决定回填区间 `[low, high]` 与增量起点 |
| exactly-once（SeaTunnel 语义） | 开启后：快照分片读 `[low, high]` 回填并按主键重写缓冲；增量从 `min(highWatermark)` 开始并按 per-split 范围过滤重复 |
| Debezium | 开源 CDC 平台；本仓库中 MySQL / PostgreSQL / Oracle 连接器底层使用 Debezium 1.9.8.Final 的 Connector |
| binlog | MySQL 二进制日志；`binlog_format=ROW` 时记录行级前后镜像 |
| GTID | MySQL 全局事务标识；`BinlogOffset.gtids` 用于跨实例/恢复的位点比较 |
| WAL | PostgreSQL 预写日志；`wal_level=logical` 时支持逻辑解码 |
| LSN（Log Sequence Number） | PostgreSQL WAL 中的位置标识；`LsnOffset.lsn` |
| 逻辑解码插件 | PostgreSQL 把 WAL 解码成逻辑变更的插件；`pgoutput`（内置）、`wal2json`、`decoderbufs` 等 |
| Replication Slot（复制槽） | PostgreSQL 服务端保留 WAL 的机制；`slot.name`，消费位点通过 `confirmed_flush_lsn` 反馈 |
| Publication | PostgreSQL 逻辑复制的发布集合，决定哪些表的变更被输出 |
| REPLICA IDENTITY FULL | PostgreSQL 表级设置，要求 UPDATE/DELETE 日志携带完整旧行；SeaTunnel 强制检查 |
| Redo Log | Oracle 重做日志；记录数据库所有变更 |
| SCN（System Change Number） | Oracle 数据库的逻辑时钟/位点；`RedoLogOffset.scn` |
| LogMiner | Oracle 提供的日志分析工具/包，可读取 redo log 中的变更记录（`V$LOGMN_CATALOG`、`V$LOGMNR_CONTENTS` 等） |
| `log.mining.strategy` | LogMiner 字典来源策略：`online_catalog`（在线字典）或 `redo_log_catalog`（redo 中字典） |
| Supplemental Logging | Oracle 补充日志配置；LogMiner 需要额外列信息才能重建完整前后镜像 |
| EmbeddedDatabaseHistory | SeaTunnel 复用的 Debezium 内存表结构历史，按 `database.history.instance.name` 注册；不依赖外部存储 |
| Schema Evolution | Source 把 DDL（`ALTER TABLE` 列变更）以 `SchemaChangeEvent` 向下游发送，并在内部更新 `CatalogTable` 与行转换器 |
| TCCL | Thread Context ClassLoader；连接器加载/反序列化依赖它 |
| ChangeEventQueue | 基于 Debezium `ChangeEventQueue` 的批处理队列，在 FetchTask 与 ScanFetcher/StreamFetcher 之间传递 `DataChangeEvent` |
| `offset.flush.interval.ms=Long.MAX_VALUE` | MySQL 连接器关闭 Debezium 自身 offset 刷新的做法；SeaTunnel 的 Split State 是唯一位点来源 |
