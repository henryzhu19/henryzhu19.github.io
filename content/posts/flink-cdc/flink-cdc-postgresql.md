---
title: "Flink CDC PostgreSQL 连接器详细解析"
date: 2026-12-24T22:02:49+08:00
lastmod: 2026-12-24T22:02:49+08:00
draft: false
categories: ["Flink CDC"]
tags: ["Flink CDC", "PostgreSQL", "CDC", "源码"]
series: ["Flink CDC 连接器源码解析"]
order: 2
ShowToc: false
---
> **文档编号**：v5（2026-12-20）
> **代码基线**：`apache/flink-cdc` `master` 分支 commit `ddae637af`（3.8-SNAPSHOT）
> **覆盖范围**：`flink-connector-postgres-cdc`（Source Connector）与 `flink-cdc-pipeline-connector-postgres`（Pipeline Connector），以及其复用的 `flink-cdc-base` 公共框架
> **引用约定**：文中链接为相对 `notes/` 的仓库路径，行号基于上述 commit；代码节选中 `// ...` 表示省略了分支、日志或异常处理

| 版本 | 日期 | 说明 |
| --- | --- | --- |
| v1 | 2026-12-19 | 首版：基于源码梳理 PostgreSQL Source / Pipeline 连接器架构与实现 |
| v2 | 2026-12-19 | 详细扩写 3.4 节 Watermark Signal 算法：信号事件、队列与回填复制槽、生命周期、回填合并、shouldEmit 过滤、LSN 与 checkpoint、边界语义与排障 |
| v3 | 2026-12-19 | 3.4 节新增 3.4.10：LOW / HIGH 位点的精确读取时机对照（含调用点与查询方式） |
| v4 | 2026-12-19 | 3.4 节新增 3.4.11：一致性算法的作用范围（split 级水位、表级+split 级过滤、Source 级协调、作业级 checkpoint） |
| v5 | 2026-12-20 | 3.1 节新增 3.1.1：均匀拆分与不均匀拆分的判定、PostgreSQL 切分 SQL 与示例（连续数值主键均匀 vs 稀疏/UUID/字符串键不均匀） |

## 目录

- [1. 概述与模块定位](#1-概述与模块定位)
  - [1.1 两种形态](#11-两种形态)
  - [1.2 核心类总览](#12-核心类总览)
- [2. Source Connector 架构](#2-source-connector-架构)
  - [2.1 入口类与 legacy PostgreSQLSource](#21-入口类与-legacy-postgresqlsource)
  - [2.2 flink-cdc-base 公共框架](#22-flink-cdc-base-公共框架)
  - [2.3 PostgresDialect](#23-postgresdialect)
  - [2.4 枚举器与复制槽](#24-枚举器与复制槽)
- [3. 快照读取与 WAL 流式读取](#3-快照读取与-wal-流式读取)
  - [3.1 PostgresChunkSplitter](#31-postgreschunksplitter)
    - [3.1.1 均匀拆分与不均匀拆分示例](#311-均匀拆分与不均匀拆分示例)
  - [3.2 PostgresScanFetchTask](#32-postgresscanfetchtask)
  - [3.3 PostgresStreamFetchTask](#33-postgresstreamfetchtask)
  - [3.4 Watermark Signal 算法：快照与 WAL 一致性](#34-watermark-signal-算法快照与-wal-一致性)
    - [3.4.1 问题背景与核心思想](#341-问题背景与核心思想)
    - [3.4.2 信号事件与队列机制](#342-信号事件与队列机制)
    - [3.4.3 快照 split 的完整生命周期](#343-快照-split-的完整生命周期)
    - [3.4.4 回填合并与 Postgres 专属回填复制槽](#344-回填合并与-postgres-专属回填复制槽)
    - [3.4.5 增量过滤：shouldEmit](#345-增量过滤shouldemit)
    - [3.4.6 完整示例：快照期间的并发 UPDATE](#346-完整示例快照期间的并发-update)
    - [3.4.7 Checkpoint、状态恢复与 LSN 提交](#347-checkpoint状态恢复与-lsn-提交)
    - [3.4.8 边界情况与一致性语义](#348-边界情况与一致性语义)
    - [3.4.9 排障速查](#349-排障速查)
    - [3.4.10 LOW 与 HIGH 的精确读取时机](#3410-low-与-high-的精确读取时机)
    - [3.4.11 作用范围：split 级、表级与作业级](#3411-作用范围split-级表级与作业级)
- [4. Offset 与 LSN 提交策略](#4-offset-与-lsn-提交策略)
  - [4.1 PostgresOffset](#41-postgresoffset)
  - [4.2 LSN 延迟提交](#42-lsn-延迟提交)
  - [4.3 commitCurrentOffset 的正确性](#43-commitcurrentoffset-的正确性)
  - [4.4 snapshot-only 清理复制槽](#44-snapshot-only-清理复制槽)
- [5. 解码插件、Replica Identity 与 Changelog Mode](#5-解码插件replica-identity-与-changelog-mode)
  - [5.1 逻辑解码插件](#51-逻辑解码插件)
  - [5.2 all 与 upsert 模式](#52-all-与-upsert-模式)
  - [5.3 DELETE 占位符](#53-delete-占位符)
  - [5.4 TOAST 值注意事项](#54-toast-值注意事项)
- [6. Schema Change 推断](#6-schema-change-推断)
  - [6.1 从 Relation 消息到 PostgresSchemaRecord](#61-从-relation-消息到-postgresschemarecord)
  - [6.2 PostgresPipelineRecordEmitter](#62-postgrespipelinerecordemitter)
  - [6.3 SchemaChangeUtil 最小编辑推断](#63-schemachangeutil-最小编辑推断)
- [7. Pipeline Connector 配置与示例](#7-pipeline-connector-配置与示例)
  - [7.1 PostgresDataSource](#71-postgresdatasource)
  - [7.2 YAML 示例与关键选项](#72-yaml-示例与关键选项)
  - [7.3 启动读取位置与元数据列](#73-启动读取位置与元数据列)
- [8. 前置条件与注意事项](#8-前置条件与注意事项)
- [9. 源码索引](#9-源码索引)

---

## 1. 概述与模块定位

### 1.1 两种形态

| 形态 | 模块目录 | 入口类 | 适用 API |
| --- | --- | --- | --- |
| Source Connector（增量快照框架） | `flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc` | [`PostgresSourceBuilder.PostgresIncrementalSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresSourceBuilder.java#L392-L399) | DataStream / FLIP-27 Source |
| Source Connector（旧版 SourceFunction） | 同上 | [`PostgreSQLSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java#L35-L36)（`@Deprecated`） | 旧版 DataStream / Flink SQL 表工厂 |
| SQL 打包模块 | `flink-sql-connector-postgres-cdc` | SQL 侧封装 | Flink SQL Connector |
| Pipeline Connector | `flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres` | [`PostgresDataSource`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSource.java#L48) | YAML Pipeline |

Pipeline 模块依赖 `flink-connector-postgres-cdc`（见 [pom.xml:39-43](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/pom.xml#L39-L43)），直接复用后者的抓取框架与反序列化基类：

```mermaid
flowchart LR
    subgraph BASE["flink-cdc-base"]
        B1["JdbcIncrementalSource"] --> B2["HybridSplitAssigner"]
        B1 --> B3["IncrementalSourceReader"]
        B3 --> B4["IncrementalSourceSplitReader"]
        B4 --> B5["IncrementalSourceScanFetcher / StreamFetcher"]
    end
    subgraph PG["flink-connector-postgres-cdc"]
        D["PostgresDialect"] --> F1["PostgresScanFetchTask"]
        D --> F2["PostgresStreamFetchTask"]
        E["PostgresSourceEnumerator<br/>创建/复用复制槽"] --> B2
        R["PostgresSourceReader<br/>LSN 延迟提交"] --> B3
    end
    subgraph PIPE["flink-cdc-pipeline-connector-postgres"]
        P1["PostgresDataSource"] --> P2["PostgresPipelineSource<br/>extends PostgresIncrementalSource"]
        P2 --> P3["PostgresPipelineRecordEmitter"]
        P4["PostgresEventDeserializer"] --> P3
    end
    P2 --> B1
    D --> B4
```

需要注意一个源码层面的细节：Flink SQL 的 `PostgreSQLTableFactory` 会用 `scan.incremental.snapshot.enabled` 在「旧版 `PostgreSQLSource`」和「新版 `PostgresIncrementalSource`」之间二选一，该选项默认值为 `false`（[PostgresSourceOptions.java:63-72](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L63-L72)，表工厂判断见 [PostgreSQLTableFactory.java:105](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/table/PostgreSQLTableFactory.java#L105) 与 [PostgreSQLTableFactory.java:154](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/table/PostgreSQLTableFactory.java#L154)）。DataStream 的 `PostgresSourceBuilder.build()` 与 Pipeline 的 `PostgresDataSource` 则始终使用增量快照框架。

### 1.2 核心类总览

| 角色 | 类 | 说明 |
| --- | --- | --- |
| Source 入口 | [`PostgresSourceBuilder.PostgresIncrementalSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresSourceBuilder.java#L392-L399) | 继承 `JdbcIncrementalSource` |
| 枚举器 | [`PostgresSourceEnumerator`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L47) | 继承 `IncrementalSourceEnumerator`，启动时创建/复用复制槽 |
| Split 分配器 | `HybridSplitAssigner` / `StreamSplitAssigner`（base） | initial 模式用 Hybrid，stream-only 模式用 Stream |
| 方言 | [`PostgresDialect`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L66) | 实现 `JdbcDataSourceDialect`，连接/切分/FetchTask/提交位点 |
| 快照切分 | [`PostgresChunkSplitter`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresChunkSplitter.java#L39) | 继承 `JdbcSourceChunkSplitter` |
| 快照任务 | [`PostgresScanFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L65) | 继承 `AbstractScanFetchTask`，JDBC 快照 + WAL 回填 |
| 流式任务 | [`PostgresStreamFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L54) | 包装 Debezium `PostgresStreamingChangeEventSource` |
| Reader | [`PostgresSourceReader`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L58-L59) | 继承 `IncrementalSourceReaderWithCommit`，LSN 延迟提交 |
| 任务上下文 | [`PostgresSourceFetchTaskContext`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L86) | 构建 Debezium schema / dispatcher / offset context |
| 位点 | [`PostgresOffset`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/offset/PostgresOffset.java#L35) | LSN + txId + 最后提交时间戳 |
| Source Emitter | [`PostgresSourceRecordEmitter`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceRecordEmitter.java#L40) | 识别 `PostgresSchemaRecord` 与 logical message |
| Schema 分发 | [`RelationAwarePostgresSchema`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/schema/RelationAwarePostgresSchema.java#L33) / [`CDCPostgresDispatcher`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/CDCPostgresDispatcher.java#L46) | Relation 变化 → `PostgresSchemaRecord` |
| Pipeline 入口 | [`PostgresDataSource`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSource.java#L48) | 实现 `DataSource` |
| Pipeline 反序列化 | [`PostgresEventDeserializer`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresEventDeserializer.java#L71) | all/upsert 两种 changelog 语义 |
| Pipeline Emitter | [`PostgresPipelineRecordEmitter`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresPipelineRecordEmitter.java#L67) | `CreateTableEvent` 管理与 schema 变更推断 |

---

## 2. Source Connector 架构

### 2.1 入口类与 legacy PostgreSQLSource

**旧版 `PostgreSQLSource`**（[PostgreSQLSource.java:35-186](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java#L35-L186)）：

- 类已标注 `@Deprecated`（[L35-36](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java#L35-L36)），构建的是 `DebeziumSourceFunction`
- 默认 `pluginName = "decoderbufs"`、`slotName = "flink"`（[L47-48](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java#L47-L48)）；`decodingPluginName` 的 Javadoc 列出了 `decoderbufs`、`wal2json` 系列与 `pgoutput`（[L60-63](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java#L60-L63)）
- 硬编码 `database.server.name=postgres_cdc_source`、`slot.name`、5 分钟心跳等（[L151-183](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java#L151-L183)）

**新版增量快照入口 `PostgresIncrementalSource`**（[PostgresSourceBuilder.java:379-399](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresSourceBuilder.java#L379-L399)）：

```java
// PostgresSourceBuilder.java:379-384（节选）
public PostgresIncrementalSource<T> build() {
    PostgresOffsetFactory offsetFactory = new PostgresOffsetFactory();
    PostgresDialect dialect = new PostgresDialect(configFactory.create(0));
    return new PostgresIncrementalSource<>(
            configFactory, checkNotNull(deserializer), offsetFactory, dialect);
}
```

`PostgresIncrementalSource.createEnumerator`（[PostgresSourceBuilder.java:401-437](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresSourceBuilder.java#L401-L437)）：

- 非 stream-only：`discoverDataCollections` 发现捕获表，构造 `HybridSplitAssigner`（快照 + 增量）
- stream-only：构造 `StreamSplitAssigner`
- 返回 `PostgresSourceEnumerator`，传入 `PostgresDialect` 与 boundedness

`createReader`（[PostgresSourceBuilder.java:475-506](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresSourceBuilder.java#L475-L506)）创建 `IncrementalSourceSplitReader` 并返回 `PostgresSourceReader`；`createRecordEmitter` 返回 `PostgresSourceRecordEmitter`（[L508-517](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresSourceBuilder.java#L508-L517)）。

`PostgresSourceOptions` 的关键选项（[PostgresSourceOptions.java](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java)）：

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `decoding.plugin.name` | `decoderbufs` | 逻辑解码插件，支持 `decoderbufs` 与 `pgoutput`（[L37-43](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L37-L43)） |
| `slot.name` | 无默认值 | 逻辑复制槽名称（[L45-52](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L45-L52)） |
| `changelog-mode` | `all` | `all` / `upsert`（[L54-61](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L54-L61)） |
| `scan.incremental.snapshot.enabled` | `false` | SQL 表工厂选择新旧实现的开关（[L63-72](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L63-L72)） |
| `heartbeat.interval.ms` | `30s` | 心跳周期（[L74-79](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L74-L79)） |
| `scan.lsn-commit.checkpoints-num-delay` | `3` | 提交 LSN 前延迟的 checkpoint 数量（[L81-89](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L81-L89)） |
| `scan.include-partitioned-tables.enabled` | `false` | 通过分区根表读取分区表（[L91-99](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L91-L99)） |
| `table-id.include-database` | `false` | TableId 是否包含数据库名（[L101-108](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L101-L108)） |

### 2.2 flink-cdc-base 公共框架

PostgreSQL 与 Oracle 共同复用 `flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base` 的增量快照框架：

| 类 | 作用 |
| --- | --- |
| [`JdbcIncrementalSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/jdbc/JdbcIncrementalSource.java#L32) | JDBC 类源统一入口，继承 `IncrementalSource`（[IncrementalSource.java:68](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L68)） |
| [`HybridSplitAssigner`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L51) | 协调 `SnapshotSplit` 与全局唯一 `StreamSplit` |
| [`IncrementalSourceEnumerator`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L71) | 枚举器基类 |
| [`IncrementalSourceReader`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L80) | Reader 基类；[`IncrementalSourceReaderWithCommit`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReaderWithCommit.java#L42) 增加 offset 提交控制 |
| [`IncrementalSourceSplitReader`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceSplitReader.java#L58) | 在 scan fetcher 与 stream fetcher 间切换 |
| [`IncrementalSourceScanFetcher`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L58) | 执行快照 FetchTask，`pollWithBuffer` 做回填合并 |
| [`IncrementalSourceStreamFetcher`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L55) | 执行流式 FetchTask，`shouldEmit` 过滤已回填事件 |
| [`AbstractScanFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L36) | 快照任务的模板：记录低/高水位并调度回填 |
| [`JdbcSourceFetchTaskContext`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L50) | FetchTask 上下文基类，提供 `isRecordBetween`（[L76](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L76)）与 `rewriteOutputBuffer`（[L93](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L93)） |

数据库差异被收敛到 `JdbcDataSourceDialect` 与 `FetchTask` 中，公共框架负责 split 生命周期、checkpoint 状态与水位算法。

`HybridSplitAssigner.createStreamSplit` 用已完成快照 split 的位点构造全局流 split（[HybridSplitAssigner.java:296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350)）：

```java
// HybridSplitAssigner.java:303-337（节选）
for (SchemalessSnapshotSplit split : assignedSnapshotSplit) {
    Offset changeLogOffset = splitFinishedOffsets.get(split.splitId());
    if (minOffset == null || changeLogOffset.isBefore(minOffset)) {
        minOffset = changeLogOffset; // 起点取所有已完成 split 位点的最小值
    }
    if (maxOffset == null || changeLogOffset.isAfter(maxOffset)) {
        maxOffset = changeLogOffset;
    }
    finishedSnapshotSplitInfos.add(new FinishedSnapshotSplitInfo(
            split.getTableId(), split.splitId(),
            split.getSplitStart(), split.getSplitEnd(),
            changeLogOffset, offsetFactory));
}
// snapshot-only 时以最高水位作为停止位点
Offset stoppingOffset = offsetFactory.createNoStoppingOffset();
if (sourceConfig.getStartupOptions().isSnapshotOnly()) {
    stoppingOffset = maxOffset;
}
```

`AbstractScanFetchTask` 实现了与 MySQL 同源的水位流程（[AbstractScanFetchTask.java:60-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L60-L112)）：

```java
// AbstractScanFetchTask.java:60-112（节选）
final Offset lowWatermark = dialect.displayCurrentOffset(sourceConfig);   // 当前 LSN/SCN
dispatchLowWaterMarkEvent(context, snapshotSplit, lowWatermark);          // LOW 信号
executeDataSnapshot(context);                                            // JDBC 快照
Offset highWatermark = context.getSourceConfig().isSkipSnapshotBackfill()
        ? lowWatermark
        : dialect.displayCurrentOffset(sourceConfig);                    // 当前 LSN/SCN
dispatchHighWaterMarkEvent(context, snapshotSplit, highWatermark);       // HIGH 信号
StreamSplit backfillStreamSplit = createBackfillStreamSplit(lowWatermark, highWatermark);
if (!streamBackfillRequired) {
    dispatchEndWaterMarkEvent(context, backfillStreamSplit, backfillStreamSplit.getEndingOffset());
} else {
    executeBackfillTask(context, backfillStreamSplit);                   // 子类实现
}
```

`IncrementalSourceRecordEmitter.processElement` 统一处理水位、schema 变更、数据变更与心跳（[IncrementalSourceRecordEmitter.java:94-127](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L94-L127)）：

- HIGH 水位事件：写入 snapshot split state 的 `highWatermark`（[L100-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L100-L103)）
- schema change 事件（流 split）：记录到 stream split state，`includeSchemaChanges` 为真才下发（[L104-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L104-L112)）
- 数据变更事件：推进 stream split 的 `startingOffset` 并下发（[L113-117](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L113-L117)）
- 心跳事件：仅用于推进位点（[L118-120](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L118-L120)）

### 2.3 PostgresDialect

`PostgresDialect` 实现 `JdbcDataSourceDialect`（[PostgresDialect.java:66-274](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L66-L274)），是连接 Debezium 与公共框架的适配层：

| 方法 | 行为 | 行号 |
| --- | --- | --- |
| `openJdbcConnection` | 用 Debezium `PostgresConnection` + 连接池工厂打开连接 | [L79-99](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L79-L99) |
| `openPostgresReplicationConnection` | 创建 `PostgresSchema` / `PostgresTaskContext`，通过 Debezium `createReplicationConnection` 得到复制连接 | [L105-127](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L105-L127) |
| `displayCurrentOffset` | 调用 Debezium `Utils.currentOffset(PostgresConnection)` 获取当前 LSN 位点 | [L134-143](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L134-L143) |
| `displayCommittedOffset` | 调用 `PostgresConnectionUtils.committedOffset(jdbc, slotName, pluginName)` 获取复制槽已确认位点 | [L145-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L145-L154) |
| `isDataCollectionIdCaseSensitive` | 固定返回 `true`（PostgreSQL 双引号标识符区分大小写） | [L156-163](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L156-L163) |
| `createChunkSplitter` | 返回 `PostgresChunkSplitter` | [L165-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L165-L175) |
| `discoverDataCollections` | 通过 `TableDiscoveryUtils.listTables` 发现捕获表，支持分区表选项 | [L177-191](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L177-L191) |
| `queryTableSchema` | 通过 `CustomPostgresSchema` 查询表结构 | [L212-226](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L212-L226) |
| `createFetchTask` | snapshot → `PostgresScanFetchTask`；stream → `PostgresStreamFetchTask` 并缓存引用 | [L228-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L228-L236) |
| `notifyCheckpointComplete` | 将 checkpoint 对应的 offset 交给 `streamFetchTask.commitCurrentOffset(offset)` 提交到复制槽 | [L243-248](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L243-L248) |
| `removeSlot` | 调用 `jdbc.dropReplicationSlot(slotName)`，失败返回 false | [L267-273](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L267-L273) |

`createFetchTask` 的代码很短，体现了框架插件化点（[PostgresDialect.java:228-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L228-L236)）：

```java
// PostgresDialect.java:229-235（节选）
public FetchTask<SourceSplitBase> createFetchTask(SourceSplitBase sourceSplitBase) {
    if (sourceSplitBase.isSnapshotSplit()) {
        return new PostgresScanFetchTask(sourceSplitBase.asSnapshotSplit());
    } else {
        this.streamFetchTask = new PostgresStreamFetchTask(sourceSplitBase.asStreamSplit());
        return this.streamFetchTask;
    }
}
```

### 2.4 枚举器与复制槽

`PostgresSourceEnumerator` 继承 `IncrementalSourceEnumerator`，在 `start()` 中**先创建全局复制槽再启动父类**（[PostgresSourceEnumerator.java:65-68](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L65-L68)）：

```java
// PostgresSourceEnumerator.java:65-68（节选）
@Override
public void start() {
    createSlotForGlobalStreamSplit();
    super.start();
}
```

`createSlotForGlobalStreamSplit` 的逻辑是「存在则复用，不存在则创建」（[PostgresSourceEnumerator.java:124-146](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L124-L146)）：

```java
// PostgresSourceEnumerator.java:124-140（节选）
private void createSlotForGlobalStreamSplit() {
    try (PostgresConnection connection = postgresDialect.openJdbcConnection()) {
        SlotState slotInfo = connection.getReplicationSlotState(
                postgresDialect.getSlotName(), postgresDialect.getPluginName());
        if (slotInfo != null) {
            return; // 复制槽已存在，直接复用
        }
        PostgresReplicationConnection replicationConnection =
                postgresDialect.openPostgresReplicationConnection(connection);
        replicationConnection.createReplicationSlot();
        replicationConnection.close(false);
    } catch (Throwable t) {
        throw new FlinkRuntimeException(
                String.format("Fail to get or create slot for global stream split, the slot name is %s. Due to: ",
                        postgresDialect.getSlotName()), t);
    }
}
```

所有启动模式都需要全局 stream split 来保证捕获变更，因此在枚举器启动阶段就打开复制槽。`PostgresSourceEnumerator` 还重写了 `assignSplits` 与 `handleSourceEvent`，用于 `scan.newly-added-table.enabled` 场景下协调「新增表快照完成前不提交 offset」（[PostgresSourceEnumerator.java:70-120](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L70-L120)）。

---

## 3. 快照读取与 WAL 流式读取

### 3.1 PostgresChunkSplitter

`PostgresChunkSplitter` 继承 `JdbcSourceChunkSplitter`（[PostgresChunkSplitter.java:35-89](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresChunkSplitter.java#L35-L89)），默认以主键作为 chunk key 或使用指定 split key，具体查询下沉到 `PostgresQueryUtils`：

- `queryNextChunkMax`（[L48-58](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresChunkSplitter.java#L48-L58)）
- `queryMinMax` / `queryMin`：重写了基类实现以适配 PostgreSQL 类型（如 UUID 等，[L60-73](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresChunkSplitter.java#L60-L73)）
- `queryApproximateRowCnt`（[L80-83](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresChunkSplitter.java#L80-L83)）
- `fromDbzColumn` 使用 `PostgresTypeUtils` 转换类型（[L86-88](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresChunkSplitter.java#L86-L88)）

切分算法（均匀/不均匀、动态 chunk size）完全复用基类 `JdbcSourceChunkSplitter`，与 MySQL 的 `MySqlChunkSplitter` 思路一致。

#### 3.1.1 均匀拆分与不均匀拆分示例

**含义**：均匀 / 不均匀只描述 **chunk 边界如何计算**，两者生成的 `SnapshotSplit` 结构相同（`splitStart` / `splitEnd` + 区间扫描 SQL `[start, end)`）。

**切分列**：PostgreSQL 由 `ChunkUtils.getSplitColumn` 选一个单列：默认主键第一列 `primaryKeys.get(0)`，也可用 `scan.incremental.snapshot.chunk.key-column` 指定单列；无主键表不配置该选项会抛 `ValidationException`（[ChunkUtils.java:44-72](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/utils/ChunkUtils.java#L44-L72)）。

**判定条件**：

1. 切分列 Flink 类型必须是 `BIGINT` / `INTEGER` / `DECIMAL`（基类 [JdbcSourceChunkSplitter.java:206-215](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L206-L215)）；
2. `distributionFactor = (MAX(key) - MIN(key) + 1) / approximateRowCnt` 落在默认 `[0.05, 1000.0]`（[SourceOptions.java:91-113](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L91-L113)）内。

命中两条走均匀拆分；任一不满足（字符串/UUID/日期列或数据稀疏、偏斜导致因子越界）走不均匀拆分，每块调用 `PostgresQueryUtils.queryNextChunkMax`（[PostgresQueryUtils.java:118-150](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/utils/PostgresQueryUtils.java#L118-L150)）。

| 维度 | 均匀拆分 | 不均匀拆分 |
| --- | --- | --- |
| 触发 | 数值列 + 分布因子在 `[0.05, 1000]` | 非数值列（VARCHAR/UUID/DATE 等）或分布因子越界 |
| 边界计算 | Java 按 `min + k * dynamicChunkSize` 直接生成（[JdbcSourceChunkSplitter.java:413-442](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L413-L442)） | 每块执行 `queryNextChunkMax` 查真实边界 |
| 额外查询 | 仅 min/max + 近似行数 | min/max + 近似行数 + 每个 split 一次 `LIMIT chunkSize` 查询（重复边界再加 `queryMin`） |
| 每个 split 行数 | 均匀数据约等于 `chunkSize`；稀疏/偏斜时实际行数会偏离 | 中间 split 通常为 `chunkSize - 1` 行，最后一块为剩余行；重复值大量堆积时单 split 可能超过 `chunkSize` |
| 典型场景 | 连续自增整型主键、均匀数值键 | 字符串/UUID/日期键、稀疏或偏斜数值键 |

**PostgreSQL 相关 SQL**：

```sql
-- 近似行数：PostgresQueryUtils.queryApproximateRowCnt（PostgresQueryUtils.java:64-91）
-- reltuples 需要先执行 ANALYZE / VACUUM，否则可能不准确
SELECT reltuples::bigint
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = ? AND c.relname = ?;   -- 绑定 public, orders

-- 最小 / 最大值：PostgresQueryUtils.queryMinMax（PostgresQueryUtils.java:44-62）
SELECT MIN("id"), MAX("id") FROM "public"."orders";

-- 不均匀切分的下一块上界：PostgresQueryUtils.queryNextChunkMax（PostgresQueryUtils.java:118-150）
SELECT MAX("id") FROM (
  SELECT "id" FROM "public"."orders"
  WHERE "id" >= ? ORDER BY "id" ASC LIMIT 5
) AS T;
```

> UUID 特殊处理：`PostgresQueryUtils.quoteForMinMax` 对 uuid 列转为 `("id")::text`，参数用 `(?)::uuid`（[PostgresQueryUtils.java:241-252](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/utils/PostgresQueryUtils.java#L241-L252)）；`PostgresChunkSplitter` 重写了 `queryMinMax` / `queryMin` 以适配这些类型（[PostgresChunkSplitter.java:60-73](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresChunkSplitter.java#L60-L73)）。

**示例 A：均匀拆分（连续自增 ID）**

表 `public.orders`，`id BIGINT PRIMARY KEY` 取 1..20 连续值，共 20 行，`chunkSize = 5`：

```text
MIN(id) = 1，MAX(id) = 20，approximateRowCnt = 20
distributionFactor = (20 - 1 + 1) / 20 = 1.0   -- 在 [0.05, 1000] 内
dynamicChunkSize   = max((int)(1.0 * 5), 1) = 5
```

`splitEvenlySizedChunks`（[JdbcSourceChunkSplitter.java:448-482](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L448-L482)）直接生成 4 个 split，**不执行 `queryNextChunkMax`**：

| split | 区间 | 实际行 | 行数 |
| --- | --- | --- | --- |
| 0 | `[null, 6)` | id 1..5 | 5 |
| 1 | `[6, 11)` | id 6..10 | 5 |
| 2 | `[11, 16)` | id 11..15 | 5 |
| 3 | `[16, ∞)` | id 16..20 | 5 |

扫描 SQL 由 `PostgresQueryUtils.buildSplitScanQuery` 生成（[PostgresScanFetchTask.java:293-320](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L293-L320)、[PostgresQueryUtils.java:161-199](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/utils/PostgresQueryUtils.java#L161-L199)），列名带双引号且显式列出：

```sql
SELECT "id", "pid", "name" FROM "public"."orders"
WHERE "id" >= ? AND NOT ("id" = ?) AND "id" <= ?;
-- 绑定 6, 11, 11 → id ∈ [6, 11) → 6..10
```

**示例 B：不均匀拆分（稀疏数值 ID / 非数值列）**

同一张表，`id` 取值稀疏 `1, 10000, 20000, ..., 90000`（10 行），`chunkSize = 4`：

```text
MIN(id) = 1，MAX(id) = 90000，approximateRowCnt = 10
distributionFactor = (90000 - 1 + 1) / 10 = 9000 > 1000 → 回退不均匀拆分
```

每次执行 `queryNextChunkMax`：

```sql
SELECT MAX("id") FROM (
  SELECT "id" FROM "public"."orders"
  WHERE "id" >= ? ORDER BY "id" ASC LIMIT 4
) AS T;
```

| split | 参数 → 返回 | 区间 | 实际行 | 行数 |
| --- | --- | --- | --- | --- |
| 0 | `1` → `30000` | `[null, 30000)` | 1, 10000, 20000 | 3 |
| 1 | `30000` → `60000` | `[30000, 60000)` | 30000, 40000, 50000 | 3 |
| 2 | `60000` → `90000`（= MAX） | `[60000, ∞)` | 60000, 70000, 80000, 90000 | 4 |

- 中间 split 为 `chunkSize - 1 = 3` 行：`WHERE id >= ?` 把边界值 `30000` 计入下一批查询，而扫描区间 `[start, end)` 把边界值划到下一个 split
- 若 chunk key 为 `VARCHAR` / `UUID` / `DATE` 等非数值类型，`isEvenlySplitColumn` 直接返回 false，同样走不均匀路径
- 重复键值导致 `previousChunkEnd == chunkEnd` 时会调用 `queryMin` 查下一个更大值（[JdbcSourceChunkSplitter.java:527-531](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L527-L531)、[PostgresQueryUtils.java:93-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/utils/PostgresQueryUtils.java#L93-L116)）

### 3.2 PostgresScanFetchTask

`PostgresScanFetchTask` 继承 `AbstractScanFetchTask`（[PostgresScanFetchTask.java:65](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L65)），只需实现两个钩子：

- `executeDataSnapshot`（[L97-123](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L97-L123)）：构造 `PostgresSnapshotSplitReadTask` 执行 JDBC 快照，结果非 completed 则抛错
- `executeBackfillTask`（[L125-...](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L125)）：用 `PostgresStreamFetchTask.StreamSplitReadTask` 回放 `(LOW, HIGH)` 之间的 WAL 变更，完成快照回填

低/高水位的记录、`LOW` / `HIGH` / `END` 水位事件的派发全部由父类 `AbstractScanFetchTask` 完成（见 [AbstractScanFetchTask.java:60-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L60-L112)），水位值来自 `PostgresDialect.displayCurrentOffset`（即当前 WAL LSN）。

### 3.3 PostgresStreamFetchTask

`PostgresStreamFetchTask` 包装 Debezium 的流式读取（[PostgresStreamFetchTask.java:54-248](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L54-L248)）：

- `execute`（[L72-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L72-L103)）：从 `PostgresSourceFetchTaskContext` 取配置、schema、复制连接等，创建 `StreamSplitReadTask` 并执行
- `StreamSplitReadTask`（[L169-248](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L169-L248)）继承 Debezium `PostgresStreamingChangeEventSource`：

```java
// PostgresStreamFetchTask.java:215-240（节选）
offsetContext.setStreamingStoppingLsn(
        ((PostgresOffset) streamSplit.getEndingOffset()).getLsn()); // snapshot-only 的停止 LSN
super.execute(context, partition, offsetContext);
if (isBoundedRead()) {
    final PostgresOffset currentOffset = PostgresOffset.of(offsetContext.getOffset());
    watermarkDispatcher.dispatchWatermarkEvent(
            partition.getSourcePartition(), streamSplit,
            currentOffset, WatermarkKind.END); // 发送 END 水位
    ((StoppableChangeEventSourceContext) context).stopChangeEventSource();
}
```

`isBoundedRead()` 取决于 `endingOffset` 是否等于 `NO_STOPPING_OFFSET`（[L243-247](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L243-L247)）：普通流阶段无界；snapshot-only 与快照回填有界，到达结束 LSN 后发 END 水位并停止。

`PostgresSourceFetchTaskContext` 负责搭建 Debezium 运行时上下文（[PostgresSourceFetchTaskContext.java:86-...](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L86)）：

- 构造表 schema 后创建 `RelationAwarePostgresSchema`（[L193-200](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L193-L200)）
- 组装 `PostgresEventDispatcher`（支持 `CDCPostgresDispatcher` 水位/ schema 能力，[L242-280](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L242-L280)）
- Postgres 未重写 `supportsSplitKeyOptimization`，沿用基类默认返回 `true`（[JdbcSourceFetchTaskContext.java:81-84](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L81-L84)）；`getSplitType` 使用 `ChunkUtils` 取 chunk key 的 split 类型（[PostgresSourceFetchTaskContext.java:292-296](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L292-L296)），`getStreamOffset` 返回 `PostgresOffset`（[L351-354](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L351-L354)）

### 3.4 Watermark Signal 算法：快照与 WAL 一致性

PostgreSQL 连接器不自己实现水位算法，而是复用 `flink-cdc-base` 中的通用实现；该实现与 MySQL 自研框架的 Watermark Signal 算法同源（MySQL 版本见 MySQL 文档第 3 章）。本节按「问题 → 信号 → 生命周期 → 回填合并 → 过滤 → 恢复」展开，并标出 PostgreSQL 特有的实现点（LSN 位点、回填复制槽、逻辑消息等）。

#### 3.4.1 问题背景与核心思想

**要解决的问题**：快照阶段多个 chunk 并行执行 JDBC 查询，增量阶段读取逻辑复制 WAL（位点为单调递增的 LSN，`PostgresOffset.compareTo` 只比较 LSN，[PostgresOffset.java:94-99](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/offset/PostgresOffset.java#L94-L99)）。两路读取之间没有全局锁，扫描期间业务事务仍在提交，因此同一行可能同时出现在快照结果与 WAL 流中。系统必须保证：

1. 快照 chunk 覆盖 `[splitStart, splitEnd)` 全范围，不漏行；
2. `(LOW, HIGH)` 窗口内的并发变更既不丢、也不重复下发；
3. 快照完成后切入全局 `StreamSplit` 时，同主键事件仍按正确顺序输出；
4. 不引入阻塞业务写入的全局锁。

**核心思想**（三句话）：

1. **信号记录夹住一次快照扫描**：扫描前取当前 WAL 位点记为 `LOW`，扫描结束后取当前位点记为 `HIGH`；信号记录插入到与数据**同一个 `ChangeEventQueue`** 中，队列顺序定义了两类事件的先后。
2. **回填窗口吸收并发变更**：快照读完后，再回放 `(LOW, HIGH)` 区间的 WAL 变更并按主键覆盖到快照结果上，输出等价于 **HIGH 时刻**的一致视图。
3. **high watermark 过滤重复**：全局 `StreamSplit` 从所有快照 split 的 high watermark 最小值开始读；对「主键属于某个已完成快照 split 区间、位点不晚于该 split high watermark」的事件直接丢弃，其余事件原样下发。

三类信号（base 框架命名）：

| 信号 | 记录时刻 | 携带的位点 | 作用 |
| --- | --- | --- | --- |
| `LOW` | 快照查询开始前 | `PostgresDialect.displayCurrentOffset()` 当时的 LSN | 快照视图下界、回填区间起点 |
| `HIGH` | 快照查询完成后 | `displayCurrentOffset()` 当时的 LSN | 快照视图上界、回填区间终点、split 的「完成位点」 |
| `END` | 回填读取到达 HIGH 后；或 snapshot-only 的流读取到达结束 LSN 时 | 当时的 LSN | 终止本次回填/有界流读取（内部信号，不下发下游） |

> 与 MySQL 的差异：MySQL 用 `BINLOG_END` 表示回填结束；base 框架统一为 `END`，且 Postgres 的有界**流**读取（snapshot-only）也用它收尾。

#### 3.4.2 信号事件与队列机制

base 框架通过 `WatermarkEvent` 构造信号记录（[WatermarkEvent.java:32-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L32-L116)），字段协议与 MySQL 版一致：

- key schema 名 `io.debezium.connector.flink.cdc.embedded.watermark.key`，含 `split_id`、`_split_watermark_signal_`（[L37-38](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L37-L38)、[L44-49](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L44-L49)）
- value schema 名 `io.debezium.connector.flink.cdc.embedded.watermark.value`，含 `split_id`、`watermark_kind`（[L39-40](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L39-L40)、[L51-56](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L51-L56)）
- `WatermarkKind` 枚举：`LOW`、`HIGH`、`END`（[WatermarkKind.java:21-24](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkKind.java#L21-L24)）

```java
// WatermarkEvent.java:58-72（节选）
public static SourceRecord create(
        Map<String, ?> sourcePartition,
        String topic,
        String splitId,
        WatermarkKind watermarkKind,
        Offset watermark) {
    return new SourceRecord(
            sourcePartition,
            watermark.getOffset(),       // LOW/HIGH/END 的 LSN/SCN 位点放入 sourceOffset
            topic,
            SIGNAL_EVENT_KEY_SCHEMA,     // {split_id, _split_watermark_signal_}
            signalRecordKey(splitId),
            SIGNAL_EVENT_VALUE_SCHEMA,   // {split_id, watermark_kind}
            signalRecordValue(splitId, watermarkKind));
}
```

识别方法：`isWatermarkEvent` / `isLowWatermarkEvent` / `isHighWatermarkEvent` / `isEndWatermarkEvent` 通过 value schema 名称与 `watermark_kind` 判断（[WatermarkEvent.java:74-101](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L74-L101)）。

**派发路径**：

- `JdbcSourceEventDispatcher.dispatchWatermarkEvent`（[JdbcSourceEventDispatcher.java:244-255](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L244-L255)）与 `CDCPostgresDispatcher.dispatchWatermarkEvent`（[CDCPostgresDispatcher.java:76-86](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/CDCPostgresDispatcher.java#L76-L86)）都调用 `WatermarkEvent.create(...)` 后执行 `queue.enqueue(new DataChangeEvent(sourceRecord))`
- `AbstractScanFetchTask` 的 `dispatchLowWaterMarkEvent` / `dispatchHighWaterMarkEvent` / `dispatchEndWaterMarkEvent` 统一通过 `JdbcSourceFetchTaskContext.getWaterMarkDispatcher().dispatchWatermarkEvent(partition.getSourcePartition(), split, offset, WatermarkKind.XXX)` 派发（[AbstractScanFetchTask.java:134-195](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L134-L195)）
- Postgres 的 `getWaterMarkDispatcher()` 返回 `CDCPostgresDispatcher`（[PostgresSourceFetchTaskContext.java:308-311](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L308-L311)）

**同一队列保证顺序**：`PostgresSourceFetchTaskContext` 为每个 fetch task 上下文创建一个 `ChangeEventQueue<DataChangeEvent>`，同样关闭 Debezium 缓冲并注释 `// do not buffer any element, we use signal event`（[PostgresSourceFetchTaskContext.java:220-232](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L220-L232)）；该队列同时注入 `CDCPostgresDispatcher`（数据、DDL 与水位事件共用，[L238-279](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L238-L279)）、metrics 与 error handler。快照任务在单线程中先入队 `LOW`、再入队快照行、最后入队 `HIGH`；回填任务随后在同一队列入队 WAL 变更与 `END`，因此队列顺序严格是 `[LOW][snapshot rows][HIGH][change events (LOW, HIGH)][END]`。

字节位置读取：Postgres 的 `getStreamOffset` 返回 `PostgresOffset.of(sourceRecord)`（[PostgresSourceFetchTaskContext.java:351-354](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L351-L354)），信号记录 `sourceOffset` 中保存的正是 `Offset.getOffset()` 的 LSN 映射。

#### 3.4.3 快照 split 的完整生命周期

```mermaid
sequenceDiagram
    autonumber
    participant E as IncrementalSourceEnumerator / HybridSplitAssigner
    participant F as IncrementalSourceScanFetcher / PostgresScanFetchTask
    participant D as PostgresDialect / PostgreSQL
    participant Q as ChangeEventQueue
    participant B as 回填 StreamSplitReadTask
    participant R as IncrementalSourceReader / RecordEmitter
    E->>F: 分配 SnapshotSplit（chunk 区间 [a, b)）
    F->>F: execute(): 创建回填专用复制槽（<slot.name>_<subtaskId>）
    F->>D: displayCurrentOffset() → LOW（WAL LSN）
    F->>Q: 入队 LOW 信号（splitId, offset=LOW）
    F->>D: JDBC 快照查询 chunk [a, b)
    D-->>F: snapshot rows
    F->>Q: 入队快照 READ 记录（CDCPostgresDispatcher）
    F->>D: displayCurrentOffset() → HIGH
    F->>Q: 入队 HIGH 信号（splitId, offset=HIGH）
    F->>B: executeBackfillTask: 回放 (LOW, HIGH) 的 WAL
    B->>Q: 入队 WAL 变更事件
    B->>Q: 到达 HIGH LSN 后入队 END 信号
    R->>Q: pollWithBuffer() 消费并合并
    R->>R: 输出 [LOW][merged READ 记录][HIGH]
    R->>E: FinishedSnapshotSplitsReportEvent（含 HIGH）
    E->>E: 记录完成位点，全部完成后 createStreamSplit()
```

**Step 1：全局复制槽先行创建**

`PostgresSourceEnumerator.start()` 在启动父类前调用 `createSlotForGlobalStreamSplit()`（[PostgresSourceEnumerator.java:65-68](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L65-L68)），检查并复用/创建全局复制槽（[L124-146](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L124-L146)）。它服务于后续的全局 `StreamSplit`，保证 WAL 从作业启动就被保留。

**Step 2：SnapshotScanFetcher 执行 PostgresScanFetchTask**

`IncrementalSourceSplitReader` 通过 `PostgresDialect.createFetchTask` 创建 `PostgresScanFetchTask`（[PostgresDialect.java:228-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L228-L236)），其 `execute` 在父类模板前后包了一层「回填专用复制槽」（[PostgresScanFetchTask.java:73-94](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L73-L94)）：

```java
// PostgresScanFetchTask.java:73-94（节选）
@Override
public void execute(Context context) throws Exception {
    PostgresSourceFetchTaskContext ctx = (PostgresSourceFetchTaskContext) context;
    PostgresSourceConfig sourceConfig = (PostgresSourceConfig) context.getSourceConfig();
    try {
        // 复制槽只能读取自身创建之后的 WAL，所以必须在快照开始前创建
        maybeCreateSlotForBackFillReadTask(
                ctx.getConnection(), ctx.getReplicationConnection(),
                sourceConfig.getSlotNameForBackfillTask(),
                ctx.getPluginName(), sourceConfig.isSkipSnapshotBackfill());
        super.execute(context); // LOW → 快照 → HIGH → 回填
    } finally {
        maybeDropSlotForBackFillReadTask(
                (PostgresReplicationConnection) ctx.getReplicationConnection(),
                sourceConfig.isSkipSnapshotBackfill());
    }
}
```

回填槽命名与生命周期见 3.4.4 节。

**Step 3：AbstractScanFetchTask 模板（LOW → 快照 → HIGH → 回填）**

base 框架的快照模板（[AbstractScanFetchTask.java:48-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L48-L116)）：

```java
// AbstractScanFetchTask.java:60-112（节选）
final Offset lowWatermark = dialect.displayCurrentOffset(sourceConfig); // Postgres: 当前 WAL LSN
dispatchLowWaterMarkEvent(context, snapshotSplit, lowWatermark);         // LOW 信号
executeDataSnapshot(context);                                            // JDBC 快照
Offset highWatermark = context.getSourceConfig().isSkipSnapshotBackfill()
        ? lowWatermark
        : dialect.displayCurrentOffset(sourceConfig);                    // Postgres: 当前 WAL LSN
dispatchHighWaterMarkEvent(context, snapshotSplit, highWatermark);       // HIGH 信号
StreamSplit backfillStreamSplit = createBackfillStreamSplit(lowWatermark, highWatermark);
if (!backfillStreamSplit.getEndingOffset().isAfter(backfillStreamSplit.getStartingOffset())) {
    dispatchEndWaterMarkEvent(context, backfillStreamSplit,
            backfillStreamSplit.getEndingOffset());                      // 无需回填，直接 END
} else {
    executeBackfillTask(context, backfillStreamSplit);                   // Postgres 实现
}
```

- 低/高水位数据源：`PostgresDialect.displayCurrentOffset` 调用 Debezium `Utils.currentOffset(PostgresConnection)` 得到当前 WAL 位点（[PostgresDialect.java:134-143](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L134-L143)）
- 快照扫描：`PostgresScanFetchTask.executeDataSnapshot` 构造 `PostgresSnapshotSplitReadTask` 并执行，完成后才记录 HIGH（[PostgresScanFetchTask.java:96-122](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L96-L122)）
- 是否需要回填：`backfillStreamSplit.getEndingOffset().isAfter(startingOffset)`；若 LOW 等于 HIGH（或配置跳过回填）则直接 `END`（[AbstractScanFetchTask.java:96-113](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L96-L113)）

**Step 4：回填任务 executeBackfillTask**

`PostgresScanFetchTask.executeBackfillTask` 用回填 `StreamSplit` 构造 `PostgresStreamFetchTask.StreamSplitReadTask` 并执行（[PostgresScanFetchTask.java:125-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L125-L154)）：

- 先用 `PostgresOffsetContext.Loader` 从 `backfillStreamSplit.getStartingOffset()`（即 LOW LSN）还原 `PostgresOffsetContext`
- `StreamSplitReadTask` 基于 Debezium `PostgresStreamingChangeEventSource` 读取 WAL；`execute` 中设置 `offsetContext.setStreamingStoppingLsn(endingOffset.getLsn())`（[PostgresStreamFetchTask.java:215-219](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L215-L219)）
- 到达 HIGH 后返回，若为有界读则派发 `WatermarkKind.END` 并停止（[L220-240](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L220-L240)）；`isBoundedRead()` 判断 `endingOffset != NO_STOPPING_OFFSET`（[L243-247](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L243-L247)）

**Step 5：消费、发射与上报**

- `IncrementalSourceScanFetcher.pollWithBuffer` 把 `[LOW][snapshot][HIGH][change][END]` 合并为 `[LOW][normalized][HIGH]`（见 3.4.4）
- `IncrementalSourceRecordEmitter.processElement` 遇到 `HIGH` 水位事件时将其写入快照 split state（[IncrementalSourceRecordEmitter.java:97-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L97-L103)）；水位信号本身不下发下游
- `IncrementalSourceReader.reportFinishedSnapshotSplitsIfNeed` 以 `split.getHighWatermark()` 上报完成位点（[IncrementalSourceReader.java:527-541](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L527-L541)）；Enumerator 调用 `splitAssigner.onFinishedSplits` 并回 ACK（[IncrementalSourceEnumerator.java:171-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L171-L185)）

#### 3.4.4 回填合并与 Postgres 专属回填复制槽

**pollWithBuffer 的状态机**（[IncrementalSourceScanFetcher.java:146-201](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L146-L201)）：

```text
输入: [LOW][snapshot records][HIGH][change records in (LOW, HIGH)][END]
输出: [LOW][normalized READ records（按 key 合并）][HIGH]
```

```java
// IncrementalSourceScanFetcher.java:180-187（节选）
if (!reachChangeLogStart) {
    // HIGH 之前：快照行按 record.key() 缓存
    outputBuffer.put((Struct) record.key(), record);
} else {
    if (isChangeRecordInChunkRange(record)) {
        // HIGH 之后、(LOW, HIGH) 窗口内的变更事件：覆盖快照行
        taskContext.rewriteOutputBuffer(outputBuffer, record);
    }
}
```

- 第一条记录必须是 `LOW`（`assertLowWatermark`，[L256-262](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L256-L262)）
- 是否属于当前 chunk：`isChangeRecordInChunkRange` 要求是数据变更事件、表 ID 与当前 split 一致，且满足 `taskContext.isRecordBetween(record, splitStart, splitEnd)`（[L265-277](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L265-L277)）。Postgres 未重写该方法，沿用基类默认实现：`getSplitKey(record)` + `SplitKeyUtils.splitKeyRangeContains` 半开区间 `[start, end)`（[JdbcSourceFetchTaskContext.java:76-90](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L76-L90)）
- 合并逻辑（基类默认，Postgres 直接复用）：`JdbcSourceFetchTaskContext.rewriteOutputBuffer` 把 binlog 的 `CREATE`/`UPDATE` 改写成 `op=READ`（`envelope.read(after, source, fetchTs)`）后按 key 覆盖 `outputBuffer`，`DELETE` 直接 `outputBuffer.remove(key)`，遇到 `READ` 抛异常（[JdbcSourceFetchTaskContext.java:93-130](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L93-L130)）：

```java
// JdbcSourceFetchTaskContext.java:98-128（节选）
Envelope.Operation operation =
        Envelope.Operation.forCode(value.getString(Envelope.FieldName.OPERATION));
switch (operation) {
    case CREATE:
    case UPDATE:
        Envelope envelope = Envelope.fromSchema(changeRecord.valueSchema());
        Struct source = value.getStruct(Envelope.FieldName.SOURCE);
        Struct after = value.getStruct(Envelope.FieldName.AFTER);
        Instant fetchTs = Instant.ofEpochMilli((Long) source.get(Envelope.FieldName.TIMESTAMP));
        SourceRecord record = new SourceRecord(..., envelope.read(after, source, fetchTs));
        outputBuffer.put(key, record); // 用 HIGH 时刻视图覆盖快照行
        break;
    case DELETE:
        outputBuffer.remove(key);      // 已删除的行从快照结果中移除
        break;
    case READ:
        throw new IllegalStateException("Data change record shouldn't use READ operation...");
}
```

- 归一化：`formatMessageTimestamp` 把所有快照阶段记录的 `source.ts_ms` 置为 0，并用 `envelope.read` 生成最终 `READ` 记录（[JdbcSourceFetchTaskContext.java:133-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L133-L160)）；`pollWithBuffer` 最终输出 `[lowWatermark] + normalized + [highWatermark]`（[IncrementalSourceScanFetcher.java:193-200](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L193-L200)）
- 若 `scan.incremental.snapshot.backfill.skip=true`：走 `pollWithoutBuffer`，只返回 HIGH 之前快照记录并在 `END` 处停止（[L131-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L131-L144)）；`AbstractScanFetchTask` 令 `HIGH = LOW` 并注释说明降级为 at-least-once（[AbstractScanFetchTask.java:76-86](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L76-L86)）

**Postgres 专属：为每个快照子任务创建独立的回填复制槽**

Postgres 的回填要解码 `(LOW, HIGH)` 窗口的 WAL，因此需要一个从快照开始前就存在的逻辑复制槽。源码为每个并行 subtask 创建独立的回填槽：

- 配置工厂注释说明：每个 snapshot reader 在回填阶段使用不同的槽名，原始 `slot.name` 留给 Enumerator 创建全局流 split 的槽（[PostgresSourceConfigFactory.java:80-83](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceConfigFactory.java#L80-L83)）
- 回填槽名规则：`<slot.name>_<subtaskId>`（[PostgresSourceConfig.java:147-149](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceConfig.java#L147-L149)）
- `maybeCreateSlotForBackFillReadTask`：跳过回填时直接返回；槽不存在则创建；创建后 `waitForReplicationSlotReady(30, ...)` 等待就绪；若报已存在则提示多连接器需使用不同 `slot.name`（[PostgresScanFetchTask.java:160-195](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L160-L195)）
- `maybeDropSlotForBackFillReadTask`：快照 split 结束后在 finally 中调用 `replicationConnection.close(true)` 删除回填槽（[L197-210](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L197-L210)），避免长期保留 WAL
- 原因（源码注释）：*"a slot can only read wal-log after its own creation"*（[L79-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L79-L80)）——必须在记录 `LOW` 之前创建，才能解码从 LOW 开始的 WAL

#### 3.4.5 增量过滤：shouldEmit

全局 `StreamSplit` 由 `HybridSplitAssigner.createStreamSplit` 构造：起点为所有已完成快照 split 的 high watermark **最小值**，snapshot-only 模式下终点为**最大值**，并携带所有 `FinishedSnapshotSplitInfo(tableId, splitId, splitStart, splitEnd, highWatermark)`（[HybridSplitAssigner.java:296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350)、[L330-336](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L330-L336)）。

`IncrementalSourceStreamFetcher` 负责消费全局流 split 并过滤（[IncrementalSourceStreamFetcher.java:55-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L55-L285)）：

- 字段初始化：`isBackfillSkipped = sourceConfig.isSkipSnapshotBackfill()`、`supportsSplitKeyOptimization = taskContext.supportsSplitKeyOptimization()`（[L82-83](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L82-L83)）。Postgres 继承基类默认值 **`true`**（[JdbcSourceFetchTaskContext.java:81-84](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L81-L84)），因此走二分查找优化
- `submitTask` 先 `configureFilter` 再启动流任务（[L88-108](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L88-L108)）；`configureFilter` 按表聚合已完成 split、记录每表最大 high watermark，并在支持优化时对每个表的 split 列表按 `splitStart` 排序（[L252-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L252-L285)）
- `pollSplitRecords` 收到 `END` 水位则停止读取并 `break`（[L116-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L116-L144)），其余事件经 `shouldEmit` 过滤

```java
// IncrementalSourceStreamFetcher.java:190-228（节选）
protected boolean shouldEmit(SourceRecord sourceRecord) {
    if (taskContext.isDataChangeRecord(sourceRecord)) {
        TableId tableId = taskContext.getTableId(sourceRecord);
        Offset position = taskContext.getStreamOffset(sourceRecord); // Postgres: PostgresOffset(LSN)
        if (hasEnterPureStreamPhase(tableId, position)) {
            return true; // 进入纯流阶段：不过滤
        }
        if (finishedSplitsInfo.containsKey(tableId)) {
            if (isBackfillSkipped) {
                return true;
            }
            List<FinishedSnapshotSplitInfo> tableSplits = finishedSplitsInfo.get(tableId);
            if (supportsSplitKeyOptimization) { // Postgres: true
                Object[] splitKey = taskContext.getSplitKey(sourceRecord);
                FinishedSnapshotSplitInfo matchedSplit =
                        SplitKeyUtils.findSplitByKeyBinary(tableSplits, splitKey);
                return matchedSplit != null
                        && position.isAfter(matchedSplit.getHighWatermark());
            } else {
                // 线性遍历 isRecordBetween（Oracle 走该分支）
                for (FinishedSnapshotSplitInfo splitInfo : tableSplits) {
                    if (taskContext.isRecordBetween(sourceRecord,
                                    splitInfo.getSplitStart(), splitInfo.getSplitEnd())
                            && position.isAfter(splitInfo.getHighWatermark())) {
                        return true;
                    }
                }
            }
        }
        return false;
    }
    // schema change 事件与信号事件始终下发（需要写入 Flink state）
    return true;
}
```

- `hasEnterPureStreamPhase`（[L230-250](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L230-L250)）：位点 `isAtOrAfter` 该表最大 high watermark 后加入 `pureStreamPhaseTables`；未启用 `scan.newly-added-table` 时，对无历史 split 的新捕获表（分表）也直接放行
- `position.isAfter(highWatermark)` 对 Postgres 即比较 LSN（`PostgresOffset.compareTo`，[PostgresOffset.java:94-99](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/offset/PostgresOffset.java#L94-L99)）
- 非数据变更事件（schema change、信号等）始终返回 true（[L225-227](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L225-L227)）。

按每个 split 自己的 high watermark 过滤的判定表（LSN 为示意值）：

| 事件 | 命中 split | 该 split HIGH | `position.isAfter(HIGH)` | 结果 |
| --- | --- | --- | --- | --- |
| key 属于 `[0,1000)`，LSN=1500 | split-0（HIGH=2000） | 2000 | false | 丢弃（已在 split-0 回填中合并） |
| key 属于 `[1000,2000)`，LSN=1800 | split-1（HIGH=2100） | 2100 | false | 丢弃（已在 split-1 回填中合并） |
| key 属于 `[0,1000)`，LSN=2050 | split-0（HIGH=2000） | 2000 | true | 下发（发生在 split-0 快照完成之后） |
| 任意，LSN ≥ 2100 | 进入纯流阶段 | — | — | 直接下发 |

**有界流读取（snapshot-only）与 END**：`PostgresStreamFetchTask.StreamSplitReadTask` 在 execute 中先设置 `offsetContext.setStreamingStoppingLsn(endingOffset.getLsn())`，Debezium 流读到该 LSN 后返回；随后若为有界读则派发 `WatermarkKind.END` 并停止 `ChangeEventSourceContext`（[PostgresStreamFetchTask.java:207-247](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L207-L247)）。`IncrementalSourceStreamFetcher` 收到 `END` 即结束该 split（[L124-131](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L124-L131)）。

#### 3.4.6 完整示例：快照期间的并发 UPDATE

假设表 `orders(id PK, amount)` 有两块快照 split：`split-0 [0,1000)` 与 `split-1 [1000,2000)`；LSN 为示意值（真实 `pg_lsn` 形如 `0/16B3748`）：

```mermaid
sequenceDiagram
    participant F as PostgresScanFetchTask
    participant DB as PostgreSQL WAL
    participant Q as ChangeEventQueue
    participant B as 回填 StreamSplitReadTask
    F->>F: 创建回填复制槽 <slot.name>_<subtaskId>
    F->>DB: displayCurrentOffset()（LOW = LSN 1000）
    F->>Q: LOW 信号(split-0, offset=LSN 1000)
    F->>DB: JDBC 快照读取 id ∈ [0, 1000)
    DB-->>F: 快照行 id=10 amount=100
    DB->>DB: 并发更新 id=10 amount=200（LSN 1500）
    DB->>DB: INSERT id=1500（LSN 1800）
    F->>DB: displayCurrentOffset()（HIGH = LSN 2000）
    F->>Q: HIGH 信号(split-0, offset=LSN 2000)
    F->>B: executeBackfillTask: 用回填槽解码 (1000, 2000) 的 WAL
    B->>Q: UPDATE id=10 / INSERT id=1500
    B->>Q: 到达 LSN 2000 → END 信号
    F->>F: pollWithBuffer: rewriteOutputBuffer 合并
    Note over F: id=10 覆盖为 200；id=1500 不在 [0,1000) 被忽略
    F->>Q: 输出 [LOW][id=10 amount=200 等 READ 行][HIGH]
    F->>F: finally 删除回填复制槽
```

后续：split-0 上报 `HIGH=LSN 2000`；若 split-1 的 `HIGH=LSN 2100`，全局 `StreamSplit` 从 `min` 即 LSN 2000 开始消费。对 `id=10 @1500`：命中 split-0，`1500.isAfter(2000)` 为 false → 丢弃；对 `id=1500 @1800`：命中 split-1，`1800.isAfter(2100)` 为 false → 丢弃；`id=10 @2050`：命中 split-0，`2050.isAfter(2000)` 为 true → 下发；LSN 超过 2100 后进入纯流阶段全部放行。最终每条主键变更恰好输出一次。

#### 3.4.7 Checkpoint、状态恢复与 LSN 提交

- **快照 split 状态**：base `SnapshotSplitState` 持有 `highWatermark`（[SnapshotSplitState.java:25-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java#L25-L41)）；`IncrementalSourceRecordEmitter` 在收到 HIGH 水位时写入该状态（[IncrementalSourceRecordEmitter.java:97-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L97-L103)）
- **流 split 状态**：数据变更事件推进流 split 的 `startingOffset`（`updateStreamSplitState`，[L113-117](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L113-L117)、[L139-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L139-L144)）；`getOffsetPosition` 通过 `OffsetFactory` 构造 `PostgresOffset`（[L150-161](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L150-L161)）
- **完成上报与全局流 split**：Reader 上报每个完成快照 split 的 high watermark（[IncrementalSourceReader.java:527-541](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L527-L541)）；Enumerator 更新分配器（[IncrementalSourceEnumerator.java:171-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L171-L185)）；全部分配完成且 initial assigning 结束后，`HybridSplitAssigner.getNext` 才分配 `StreamSplit`（[HybridSplitAssigner.java:170-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L170-L209)）
- **Postgres 的 LSN 提交与水位的关系**（详见 4.2-4.4 节）：
  - `PostgresSourceReader.notifyCheckpointComplete` 用最小堆按 `scan.lsn-commit.checkpoints-num-delay`（默认 3）延迟提交 checkpoint 位点（[PostgresSourceReader.java:131-152](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L131-L152)）
  - `PostgresDialect.notifyCheckpointComplete` 调 `streamFetchTask.commitCurrentOffset(offset)`，提交的是 **checkpoint 记录的 LSN** 而不是实时 offsetContext 的最新 LSN，避免把 checkpoint 之后到达的事务一并“提交”导致恢复丢数据（[PostgresDialect.java:243-248](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L243-L248)、[PostgresStreamFetchTask.java:126-161](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L126-L161)）。
  - 该机制保证复制槽 `confirmed_flush_lsn` 不超前于 checkpoint 状态；恢复时从 checkpoint state 中的 split 位点与 HIGH watermark 继续，`shouldEmit` 仍按保存的 HIGH 过滤，保证不丢不重
- **snapshot-only 收尾**：`StreamSplit` 的 `endingOffset` 为各 split 最大 HIGH（[HybridSplitAssigner.java:330-336](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L330-L336)），流任务到结束 LSN 发 END 后结束；Reader 的 `onSplitFinished` 检测到 snapshot-only 且流 split 结束（非挂起）时删除全局复制槽（[PostgresSourceReader.java:154-192](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L154-L192)）

#### 3.4.8 边界情况与一致性语义

| 场景 | 源码行为 | 一致性语义 |
| --- | --- | --- |
| 有主键 + 默认回填 | `pollWithBuffer` 回填合并；`StreamSplit` 按 per-split HIGH 过滤 | 在 Flink checkpoint 语义下 exactly-once：同一主键变更只输出一次，快照等价于各 split 的 HIGH 时刻视图 |
| `scan.incremental.snapshot.backfill.skip=true` | `HIGH = LOW`（[AbstractScanFetchTask.java:76-86](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L76-L86)）；`pollWithoutBuffer` 不合并（[IncrementalSourceScanFetcher.java:131-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L131-L144)）；`shouldEmit` 直接放行（[L199-202](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L199-L202)） | 降级为 **at-least-once**：快照期间的变更会在流阶段重放；同时不创建回填复制槽（[PostgresScanFetchTask.java:160-165](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L160-L165)） |
| snapshot-only | `StreamSplit` 结束位点为最大 HIGH；`StreamSplitReadTask` 设置 stopping LSN 并在到达后发 END；`onSplitFinished` 删除复制槽 | 只读快照后退出，不残留复制槽；若删除失败打印 warning 提示手工 `pg_drop_replication_slot`（[PostgresSourceReader.java:173-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L173-L189)） |
| 新增表（`scan.newly-added-table.enabled`） | 新表快照 split 完成后同样上报 HIGH；`StreamSplit` 更新并重新提交，重新 `configureFilter`；`PostgresSourceReader` 用 `isCommitOffset` 在新增表快照完成前暂停 offset 提交（[PostgresSourceReader.java:91-99](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L91-L99)、[L113-118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L113-L118)、[L194-197](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L194-L197)） | 新表走同一套 LOW/HIGH 回填与过滤规则 |
| 非数据变更事件（schema change / logical message） | `shouldEmit` 对非数据变更是 `return true`（需要写入 Flink state）；`PostgresSourceRecordEmitter` 负责把带前缀的 logical message 推进流位点并下发（[PostgresSourceRecordEmitter.java:58-67](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceRecordEmitter.java#L58-L67)） | 不受按主键水位过滤影响 |
| Pipeline 懒发 `CreateTableEvent` | 快照 split 的 LOW 水位事件触发 `sendCreateTableEventIfNeeded`（[PostgresPipelineRecordEmitter.java:104-118](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresPipelineRecordEmitter.java#L104-L118)） | 与水位机制协同，避免启动时集中发 DDL |
| 无主键/无 key 表 | Postgres 默认以主键作为 chunk key（[PostgresChunkSplitter.java:35-37](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresChunkSplitter.java#L35-L37)），基类 `outputBuffer` 直接以 `(Struct) record.key()` 作为 map key 做覆盖/删除（[JdbcSourceFetchTaskContext.java:95-121](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L95-L121)）；upsert 模式还要求每张表有主键（见 5.2 节） | 建议使用主键表；如需自定义切分列可用 chunk key column 配置（类型见 `getSplitType`，[PostgresSourceFetchTaskContext.java:292-296](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L292-L296)） |

#### 3.4.9 排障速查

| 现象 / 日志 | 可能原因 | 处理建议 |
| --- | --- | --- |
| `The first record should be low watermark signal event, but actual is ...`（[IncrementalSourceScanFetcher.java:256-262](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L256-L262)） | 快照输出首条事件不是 LOW：队列顺序被破坏、重复消费或任务实现异常 | 检查是否定制修改 FetchTask/队列；确认未启用 Debezium 队列缓冲（`// .buffering()` 被注释的原因） |
| `Read split ... error due to ...`（[IncrementalSourceScanFetcher.java:203-211](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L203-L211)、流侧 [IncrementalSourceStreamFetcher.java:146-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L146-L154)） | 快照/回填/流读取任务抛异常（如复制槽不可用、WAL 已被清理、解码失败） | 查看原始堆栈；确认回填复制槽创建成功、WAL 保留足够、slot.name 唯一 |
| 回填复制槽创建失败或 `already exists`（[PostgresScanFetchTask.java:160-195](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L160-L195)） | 多连接器共用同一 `slot.name`，或回填槽名 `<slot.name>_<subtaskId>` 冲突/残留 | 每个连接器设置独立 `slot.name`；检查残留槽并手工清理 |
| `replication slot "..." is active for PID ...`（[postgres-cdc.md:325](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L325)） | 同一复制槽被多个作业/连接占用 | 为不同表/作业配置不同 `slot.name` |
| 下游出现重复数据 | 开启了 `scan.incremental.snapshot.backfill.skip=true` | 关闭该选项，重新初始化快照 |
| 快照结束后 WAL 仍增长 / 复制槽残留 | 作业异常退出或 snapshot-only 清理失败（`Failed to remove replication slot` warning，[PostgresSourceReader.java:173-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L173-L189)） | 手工 `pg_drop_replication_slot` 清理；检查副本/权限 |
| 快照阶段 `lsn-commit` 延迟过大或位点未及时推进 | `scan.lsn-commit.checkpoints-num-delay`（默认 3）会延迟若干 checkpoint 才提交 LSN 到槽；或 `isCommitOffset` 因新增表未完成而暂停（[PostgresSourceReader.java:131-152](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L131-L152)、[L194-197](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L194-L197)） | 结合 checkpoint 周期评估该延迟；确认新增表快照吞吐；必要时调小该选项 |

#### 3.4.10 LOW 与 HIGH 的精确读取时机

LOW / HIGH 都在**该 split 的快照 FetchTask 内**读取：分配 split 时不读、回填阶段也不读（只把两个位点当区间边界）：

| 位点 | 读取位置 | 读取方式 | 与其它步骤的关系 |
| --- | --- | --- | --- |
| `LOW` | `AbstractScanFetchTask.execute` 开头（[L60-L65](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L60-L65)） | `dialect.displayCurrentOffset(sourceConfig)` → `PostgresDialect.displayCurrentOffset`（[L134-L143](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L134-L143)）→ Debezium `Utils.currentOffset(PostgresConnection)`，得到当前 WAL LSN | 在 `PostgresScanFetchTask.execute` 创建回填复制槽（[L73-L94](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L73-L94)）之后、`executeDataSnapshot`（JDBC 快照）之前；读完立即派发 `LOW` 信号 |
| `HIGH` | `executeDataSnapshot` 返回后（[L83-L91](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L83-L91)） | 再次调用 `displayCurrentOffset` 获取当前 LSN；若 `isSkipSnapshotBackfill()` 为 true 则不查询，直接 `HIGH := LOW` | 快照扫描（`PostgresSnapshotSplitReadTask`）全部完成后、回填 `StreamSplitReadTask` 开始之前；读完立即派发 `HIGH` 信号 |

- 两次读取都通过 `displayCurrentOffset` 打开 JDBC 连接直接向 PostgreSQL 查询当前位点；全局复制槽在枚举器 `start()` 时创建（[PostgresSourceEnumerator.java:65-68](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L65-L68)），每个快照 subtask 的回填槽则在 LOW 读取之前创建（见 3.4.4 节）
- 两次读取的是「读快照前后」两个时刻的 WAL LSN，不绑定 JDBC 快照视图，因此需要 `(LOW, HIGH)` 回填补齐窗口内提交的变更
- 回填/有界流读取的 `END` 不是从数据库读取的位点：`StreamSplitReadTask` 到达 stopping LSN / ending LSN 后派发 `WatermarkKind.END`（[PostgresStreamFetchTask.java:220-240](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L220-L240)）

#### 3.4.11 作用范围：split 级、表级与作业级

Watermark Signal 算法不是「整张表一个一致性点」，也不是「整个 task 一把锁」，而是分层配合：

| 维度 | 粒度 | 说明 / 关键实现 |
| --- | --- | --- |
| 水位（LOW/HIGH）与回填 | **split 级（表 + chunk）** | 每个 `SnapshotSplit` 独立记录 LOW/HIGH（[AbstractScanFetchTask.java:60-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L60-L112)）；`SnapshotSplitState` 按 split 保存 `highWatermark`（[SnapshotSplitState.java:25-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java#L25-L41)）；`FinishedSnapshotSplitInfo` 带 `TableId`、区间与 HIGH（[FinishedSnapshotSplitInfo.java:36-47](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/FinishedSnapshotSplitInfo.java#L36-L47)） |
| 增量过滤与纯流阶段 | **表级 + split 级** | `IncrementalSourceStreamFetcher` 的 `finishedSplitsInfo` 按 `TableId` 聚合；`shouldEmit` 先用 `taskContext.getTableId(record)` 找表，再按 split 区间与各自 HIGH 判断（[IncrementalSourceStreamFetcher.java:190-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L228)、[L252-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L252-L285)）；`pureStreamPhaseTables` 按表独立推进（[L230-250](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L230-L250)） |
| 阶段切换与状态协调 | **单个 Source（连接器实例）级** | 一个 PostgreSQL source 实例创建一个 `PostgresSourceEnumerator`（[PostgresSourceBuilder.java:401-437](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresSourceBuilder.java#L401-L437)），等全部快照 split 完成才分配全局唯一 `StreamSplit`（[HybridSplitAssigner.java:170-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L170-L209)、[L296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350)）；状态按 source 维度 checkpoint / 恢复 |
| 端到端一致性 | **Flink 作业级** | 不同 Source 实例水位独立；作业级一致性由 Flink checkpoint 屏障对齐各 subtask 状态 + sink 事务/两阶段提交保证 |

关键推论：

- 同一张表的不同 split 有各自的 HIGH，不存在「整表统一快照时点」；每个 chunk 输出等价于自身 HIGH 时刻视图，再由增量事件衔接
- 多表可处于不同阶段：表 A 仍在快照回填窗口时，表 B 可能已进入纯流阶段，表级过滤与 `pureStreamPhaseTables` 互不影响
- 多个 Source 不共享水位；跨源一致性交给 Flink checkpoint（及 sink 2PC）
- 全局唯一的 `StreamSplit` 由单个 reader 单线程消费（`IncrementalSourceStreamFetcher` 单线程执行器），只有快照 split 可以并行

---

## 4. Offset 与 LSN 提交策略

### 4.1 PostgresOffset

`PostgresOffset` 继承 base 的 `Offset`（[PostgresOffset.java:35-123](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/offset/PostgresOffset.java#L35-L123)）：

```java
// PostgresOffset.java:49-61（节选）
PostgresOffset(Long lsn, Long txId, Instant lastCommitTs) {
    Map<String, String> offsetMap = new HashMap<>();
    // key 与 Debezium PostgresOffsetContext.Loader 保持一致
    offsetMap.put(SourceInfo.LSN_KEY, lsn.toString());
    if (txId != null) {
        offsetMap.put(SourceInfo.TXID_KEY, txId.toString());
    }
    if (lastCommitTs != null) {
        offsetMap.put(SourceInfo.TIMESTAMP_USEC_KEY,
                String.valueOf(Conversions.toEpochMicros(lastCommitTs)));
    }
    this.offset = offsetMap;
}
```

- 特殊常量：`INITIAL_OFFSET` 使用 `Lsn.INVALID_LSN`，`NO_STOPPING_OFFSET` 使用 `Lsn.NO_STOPPING_LSN`（[L39-42](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/offset/PostgresOffset.java#L39-L42)）
- 访问器：`getLsn()`、`getTxid()`、`getLastCommitTs()`（[L78-91](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/offset/PostgresOffset.java#L78-L91)）
- `compareTo` **只按 LSN 比较**（[L94-99](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/offset/PostgresOffset.java#L94-L99)），因此水位、区间过滤与顺序判断都以 WAL 位置为准

### 4.2 LSN 延迟提交

选项 `scan.lsn-commit.checkpoints-num-delay`（默认 3）控制复制槽 `confirmed_flush_lsn` 的推进节奏（[PostgresSourceOptions.java:81-89](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L81-L89)）：

> The number of checkpoint delays before starting to commit the LSN offsets. By setting this to higher value, the offset that is consumed by global slot will be committed after multiple checkpoint delays instead of after each checkpoint completion.

实现位于 `PostgresSourceReader`（[PostgresSourceReader.java:65-197](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L65-L197)）：

```java
// PostgresSourceReader.java:131-152（节选）
@Override
public void notifyCheckpointComplete(long checkpointId) throws Exception {
    this.minHeap.add(checkpointId);
    if (this.minHeap.size() <= this.lsnCommitCheckpointsDelay) {
        // 累积的 checkpoint 数不足延迟阈值，暂不提交位点
        return;
    }
    final long checkpointIdToCommit = this.minHeap.poll(); // 取最早尚未提交的 checkpoint
    if (isCommitOffset()) {
        super.notifyCheckpointComplete(checkpointIdToCommit);
    }
}
```

- `minHeap`（`PriorityQueue<Long>`）记录待提交的 checkpoint id；只有堆大小超过 `lsnCommitCheckpointsDelay` 时，才提交最早的那个 checkpoint 对应的 offset
- `snapshotState` 中若当前不允许提交 offset（`!isCommitOffset()`），会从 `lastCheckpointOffsets` 中移除该 checkpoint 的位点，防止误提交（[L120-129](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L120-L129)）
- `isCommitOffset()` 仅在开启 `scan.newly-added-table.enabled` 时依赖协调器 ACK；未开启时恒为 true（[L194-197](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L194-L197)）；收到 `LatestFinishedSplitsNumberEvent` 后重新允许提交（[L113-118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L113-L118)）

### 4.3 commitCurrentOffset 的正确性

真正把 LSN 提交到复制槽发生在 `PostgresStreamFetchTask.commitCurrentOffset`（[PostgresStreamFetchTask.java:126-161](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L126-L161)），源码中的注释解释了一个容易踩坑的恢复正确性问题：

```java
// PostgresStreamFetchTask.java:135-159（节选）
if (streamSplitReadTask != null) {
    // 必须提交 checkpoint 的 LSN，而不是 postgresOffsetContext 的当前 LSN：
    // 若 checkpoint 完成之后、notifyCheckpointComplete 之前又到达一条 UPDATE 的 COMMIT 事件，
    // offsetContext 的 LSN 会被推进到该 COMMIT LSN；此时提交这个 LSN 的话，
    // 故障恢复从 checkpoint 重启时会从槽的 COMMIT LSN 之后开始消费，
    // 那条 UPDATE 就被跳过，造成数据丢失。
    long commitLsn = ((PostgresOffset) offsetToCommit).getLsn().asLong();
    if (lastCommitLsn == null
            || Lsn.valueOf(commitLsn).compareTo(Lsn.valueOf(lastCommitLsn)) > 0) {
        lastCommitLsn = commitLsn;
        Map<String, Object> offsets = new HashMap<>();
        offsets.put(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, lastCommitLsn);
        streamSplitReadTask.commitOffset(offsets);
    }
}
```

- `offsetToCommit` 为 null 时直接跳过提交，避免把 `postgresOffsetContext` 里可能超前于最新已完成的 checkpoint 的 LSN 提交出去（[L127-134](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L127-L134)）
- 提交值严格单调递增（与 `lastCommitLsn` 比较）
- 调用链：`PostgresDialect.notifyCheckpointComplete(checkpointId, offset)`（[PostgresDialect.java:243-248](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L243-L248)）→ `streamFetchTask.commitCurrentOffset(offset)`

### 4.4 snapshot-only 清理复制槽

snapshot-only 作业结束后，如果复制槽一直保留会钉住 WAL 文件。`PostgresSourceReader.onSplitFinished` 在流 split 结束时区分了「为新增表快照而挂起」与「真正读到结束位点」两种情况（[PostgresSourceReader.java:154-192](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L154-L192)）：

```java
// PostgresSourceReader.java:173-189（节选）
if (this.sourceConfig.getStartupOptions().isSnapshotOnly()
        && !incrementalSourceReaderContext.isStreamSplitReaderSuspended()) {
    PostgresDialect dialect = (PostgresDialect) this.dialect;
    String slotName = dialect.getSlotName();
    boolean removed = dialect.removeSlot(slotName);
    if (removed) {
        LOG.info("Removed replication slot '{}'.", slotName);
    } else {
        LOG.warn("Failed to remove replication slot '{}'. It will keep retaining WAL until it is dropped, ...",
                slotName);
    }
}
```

注意源码注释特别指出：快照 split 的起止位点无法可靠地区分「挂起」与「读完」，必须依赖 `isSnapshotOnly()` 与流读取器挂起状态判断。

---

## 5. 解码插件、Replica Identity 与 Changelog Mode

### 5.1 逻辑解码插件

- `PostgresSourceOptions.DECODING_PLUGIN_NAME`：key 为 `decoding.plugin.name`，默认 `decoderbufs`，支持 `decoderbufs` 与 `pgoutput`（[PostgresSourceOptions.java:37-43](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L37-L43)）
- 旧版 `PostgreSQLSource.decodingPluginName` 的 Javadoc 列出 `decoderbufs`、`wal2json`、`wal2json_rds`、`wal2json_streaming`、`wal2json_rds_streaming`、`pgoutput`（[PostgreSQLSource.java:60-63](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java#L60-L63)）
- 官方 SQL Source 选项表同样列出上述插件，默认 `decoderbufs`（[postgres-cdc.md:160-168](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L160-L168)）；示例建议 PostgreSQL 10+ 使用 `pgoutput`（[postgres-cdc.md:637](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L637)）
- `slot.name` 新选项无默认值（[PostgresSourceOptions.java:45-52](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L45-L52)），旧版默认 `"flink"`（[PostgreSQLSource.java:47-48](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java#L47-L48)）；官方文档建议不同表/作业使用不同 `slot.name`，避免 `replication slot "flink" is active for PID ...` 错误（[postgres-cdc.md:325](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L325)）

### 5.2 all 与 upsert 模式

`changelog-mode` 默认 `all`，可选 `upsert`（[PostgresSourceOptions.java:54-61](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L54-L61)）。官方文档对两种模式的语义与前置条件有完整说明（[postgres.md:334-388](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L334-L388)）：

**`all` 模式（默认）**

- UPDATE 输出 before + after，DELETE 输出 before；要拿到完整旧值，表需要配置 `REPLICA IDENTITY FULL`：

```sql
ALTER TABLE public.orders REPLICA IDENTITY FULL;
```

- 连接器读取前不会校验 replica identity；若 UPDATE/DELETE 因 before image 缺失而失败，异常会保留原始原因并给出表、操作、可能的 replica identity 原因和建议（与 `PostgresEventDeserializer` 的异常处理一致，见 [PostgresEventDeserializer.java:173-190](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresEventDeserializer.java#L173-L190)）

**`upsert` 模式**

```yaml
source:
  type: postgres
  changelog-mode: upsert
```

- 每张捕获表必须有**数据库主键**（仅 UNIQUE 索引不够）；支持 `REPLICA IDENTITY DEFAULT` 与 `FULL`；`USING INDEX` 仅在 identity 索引键列包含全部主键列时支持；不支持 `NOTHING`
- 主键在 Source 创建时校验；identity 索引在首次读表时校验（因为 Debezium 无法在旧键不在 replica identity 中时感知主键变更）
- 快照与 INSERT 事件包含完整新行；UPDATE 发出只含 after image 的 `REPLACE` 事件；主键值变化会发「旧键 DELETE + 新键 INSERT」；DELETE 保留旧主键和可用的非键值
- 发出的 CDC schema 保持源列的可空性（初始与 schema 演进期间）

`PostgresEventDeserializer.deserializeDataChangeRecord` 中的对应实现（[PostgresEventDeserializer.java:157-198](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresEventDeserializer.java#L157-L198)）：

```java
// PostgresEventDeserializer.java:160-196（节选）
if (changelogMode == DebeziumChangelogMode.UPSERT) {
    if (operation == Envelope.Operation.DELETE) {
        return Collections.singletonList(DataChangeEvent.deleteEvent(
                tableId, extractDeleteRecord(record, tableId), getMetadata(record)));
    }
    // 快照 READ 也要检查：回填可能把并发 UPDATE 合并进快照
    // 主键变化以 DELETE + CREATE 形式发出
    checkAfterValuesAvailable(record);
}
// ... ALL 模式下 before image 缺失时抛出带 replica identity 提示的 IllegalStateException
if (changelogMode == DebeziumChangelogMode.UPSERT
        && operation == Envelope.Operation.UPDATE) {
    DataChangeEvent event = events.get(0);
    return Collections.singletonList(
            DataChangeEvent.replaceEvent(tableId, event.after(), event.meta()));
}
```

### 5.3 DELETE 占位符

`upsert` 模式下，DELETE 事件中 NOT NULL 的非键列若为 null 或不可用，默认会报错（指明表与列）；可显式开启 `scan.delete.non-key-null-as-default.enabled: true` 用占位符填充（[PostgresDataSourceOptions.java:321-...](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L321)），该选项只能配合 `changelog-mode: upsert`（工厂校验见 [PostgresDataSourceFactory.java:113-118](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/factory/PostgresDataSourceFactory.java#L113-L118)）。

占位符取值表（摘自 [postgres.md:367-388](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L367-L388)）：

| CDC type | DELETE placeholder |
| --- | --- |
| BOOLEAN | `false` |
| TINYINT, SMALLINT, INT, BIGINT, FLOAT, DOUBLE, DECIMAL | 零值（保留数值类型与 decimal scale） |
| CHAR, VARCHAR / STRING | 空字符串 |
| BINARY, VARBINARY / BYTES | 空字节数组 |
| DATE | `1970-01-01` |
| TIME | `00:00:00` |
| TIMESTAMP | `1970-01-01 00:00:00` |
| TIMESTAMP_LTZ, TIMESTAMP_TZ | Unix epoch（TIMESTAMP_TZ 使用 UTC） |

限制：ARRAY、MAP、ROW、VARIANT 等类型没有占位符，仍会报错；占位符只满足 CDC 表示，不还原旧值，也不保证下游 sink 约束接受；该选项不会填充缺失的主键、不会覆盖可用值、不会填充 nullable 列的 null、也不会影响 INSERT/UPDATE 的 after image（[postgres.md:374-388](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L374-L388)）。

### 5.4 TOAST 值注意事项

在 `REPLICA IDENTITY DEFAULT` 下，未变更的 TOAST 列即使出现在 UPDATE 的 after image 中也可能缺失，Debezium 会给出 unavailable-value 占位符（[postgres.md:384-388](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L384-L388)）：

- `upsert` 模式下连接器不会把占位符当正常值发出，而是在 string/JSON/binary(bytes) 列上直接失败（包括快照行与并发更新合并时）；其他类型如数组会以 null 发出
- WAL 记录本身就没有该值，因此从 checkpoint 恢复时会在同一记录上再次失败；解决办法是对相关表配置 `REPLICA IDENTITY FULL` 并**从新的快照重新启动 pipeline**
- 实现上的检查位于 `PostgresEventDeserializer.checkAfterValuesAvailable` 与 `isUnavailableValue`（[PostgresEventDeserializer.java:205-220](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresEventDeserializer.java#L205-L220)、[L222-232](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresEventDeserializer.java#L222-L232)）
- 恢复/变更约束：恢复 checkpoint/savepoint 时保持相同 `changelog-mode`；运行期间不要修改 replica identity 或主键定义（[postgres.md:384-388](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L384-L388)）

---

## 6. Schema Change 推断

PostgreSQL 的 Pipeline Schema 演进不是靠解析 DDL 文本，而是**基于 Relation 消息携带的完整新表结构做差异推断**。

### 6.1 从 Relation 消息到 PostgresSchemaRecord

链路如下：

1. Debezium 解析逻辑复制中的 Relation 消息并更新 `PostgresSchema` 的表结构
2. `RelationAwarePostgresSchema` 重写 `applySchemaChangesForTable`：先调用父类应用变更，再把新 `Table` 通过 `dispatcher.dispatch(table)` 派发（过滤掉的表除外，[RelationAwarePostgresSchema.java:51-55](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/schema/RelationAwarePostgresSchema.java#L51-L55)）

```java
// RelationAwarePostgresSchema.java:50-55（节选）
@Override
public void applySchemaChangesForTable(int relationId, Table table) {
    super.applySchemaChangesForTable(relationId, table);
    if (dispatcher != null && !isFilteredOut(table.id())) {
        dispatcher.dispatch(table); // 把新表结构作为 schema 变更事件发出
    }
}
```

3. `CDCPostgresDispatcher` 同时实现 `WatermarkDispatcher` 与 `SchemaDispatcher`，`dispatch(Table)` 将表包装成 `PostgresSchemaRecord` 放入事件队列（[CDCPostgresDispatcher.java:46-47](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/CDCPostgresDispatcher.java#L46-L47)、[L89-95](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/CDCPostgresDispatcher.java#L89-L95)）
4. `PostgresSourceRecordEmitter` 识别 `PostgresSchemaRecord` 并转为 `TableChanges`（[PostgresSourceRecordEmitter.java:57-84](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceRecordEmitter.java#L57-L84)）；同时它支持按前缀过滤 logical decoding message（`logicalMessagePrefixes`，[L86-98](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceRecordEmitter.java#L86-L98)）

另外，`PostgresEventDeserializer.deserializeSchemaChangeRecord` 返回空、`isSchemaChangeRecord` 恒为 false（[PostgresEventDeserializer.java:384-386](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresEventDeserializer.java#L384-L386)、[L399-401](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresEventDeserializer.java#L399-L401)），说明 schema 事件完全走上文 `PostgresSchemaRecord` 这条路径，而不是传统 Debezium SchemaChange 记录。

### 6.2 PostgresPipelineRecordEmitter

`PostgresPipelineRecordEmitter` 继承 `PostgresSourceRecordEmitter`（[PostgresPipelineRecordEmitter.java:67-230](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresPipelineRecordEmitter.java#L67-L230)）：

- `processElement`（[L104-118](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresPipelineRecordEmitter.java#L104-L118)）：
  - 快照 split 收到 LOW 水位事件时，懒发送该表的 `CreateTableEvent`
  - 收到数据变更时确保 `CreateTableEvent` 已发送
  - 收到 schema change 且（`includeSchemaChanges` 为真或 `changelog-mode=upsert`）时进入 `handleSchemaChangeRecord`
- `handleSchemaChangeRecord`（[L126-182](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresPipelineRecordEmitter.java#L126-L182)）：

```java
// PostgresPipelineRecordEmitter.java:126-165（节选）
private void handleSchemaChangeRecord(SourceRecord element, ...) {
    if (!(element instanceof PostgresSchemaRecord)) {
        LOG.warn("Ignoring non-PostgresSchemaRecord schema change event: {}", element);
        return; // 只处理带完整表结构的 PostgresSchemaRecord
    }
    // upsert 模式：根据 replica identity 刷新「DELETE 中可用的旧值列」
    refreshDeleteBeforeColumns(...);
    if (!sourceConfig.isIncludeSchemaChanges()) {
        return;
    }
    // 从 split state 取变更前旧表结构
    Table schemaBefore = existedTableSchemas.containsKey(schemaAfter.id())
            ? existedTableSchemas.get(schemaAfter.id()).getTable() : null;
    if (schemaBefore != null) {
        sendCreateTableEventIfNeeded(schemaAfter.id(), output, splitState);
    }
    // 推断最小 schema 变更事件集合
    List<SchemaChangeEvent> schemaChangeEvents = inferSchemaChangeEvent(
            schemaAfter.id(), schemaBefore, schemaAfter,
            sourceConfig, getTypeRegistry());
    schemaChangeEvents.forEach(event -> output.collect((T) event));
    // 缓存最新的 CreateTableEvent 供后续新记录使用
}
```

注意：即使 `schema-change.enabled` 关闭，upsert 模式仍会先刷新 replica identity 信息（调用 `PostgresSchemaUtils.deleteBeforeColumns` / `replicaIdentityColumns` 查询 `pg_catalog`，[PostgresSchemaUtils.java:231-276](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/utils/PostgresSchemaUtils.java#L231-L276)），因为 upsert 需要区分「可用的 DELETE 旧值」与「SQL 默认值」。文档也提醒这些查询读到的是当前库的元数据，可能与缓冲 WAL 生成时的元数据不同（[postgres.md:388](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L388)）。

### 6.3 SchemaChangeUtil 最小编辑推断

`SchemaChangeUtil` 通过比较新旧 Debezium `Table` 推断最小化的 schema 变更事件序列（[SchemaChangeUtil.java:74-293](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/utils/SchemaChangeUtil.java#L74-L293)）：

- `inferSchemaChangeEvent`（[L79-98](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/utils/SchemaChangeUtil.java#L79-L98)）：无旧表时生成 `CreateTableEvent`，否则进入差异推断
- `inferMinimalSchemaChanges`（[L116-146](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/utils/SchemaChangeUtil.java#L116-L146)）：列对齐问题建模为最长公共子序列/最小编辑代价问题
- `minCost`（[L148](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/utils/SchemaChangeUtil.java#L148)）与 `tracebackEvents`（[L218](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/utils/SchemaChangeUtil.java#L218)）：用动态规划选择旧列匹配/新增/删除/修改的最优路径，回溯得到 `AddColumnEvent`、`AlterColumnEvent`、`DropColumnEvent` 等事件

这样做的好处是：PostgreSQL 逻辑复制本身不一定提供可解析的 DDL 文本（尤其 `pgoutput`），而 Relation 消息会给出完整的新表结构，比较前后结构即可稳定推导变更。

---

## 7. Pipeline Connector 配置与示例

### 7.1 PostgresDataSource

`PostgresDataSource` 实现 `DataSource`（[PostgresDataSource.java:48-180](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSource.java#L48-L180)）：

```java
// PostgresDataSource.java:87-113（节选）
public EventSourceProvider getEventSourceProvider() {
    String databaseName = postgresSourceConfig.getDatabaseList().get(0);
    boolean includeDatabaseInTableId = postgresSourceConfig.isIncludeDatabaseInTableId();
    DebeziumEventDeserializationSchema deserializer = new PostgresEventDeserializer(
            changelogMode, readableMetadataList, includeDatabaseInTableId,
            databaseName,
            postgresSourceConfig.getDbzConnectorConfig().getUnavailableValuePlaceholder(),
            postgresSourceConfig.getDbzConnectorConfig().getSanitizeFieldNames(),
            deleteNonKeyNullAsDefault);
    PostgresOffsetFactory postgresOffsetFactory = new PostgresOffsetFactory();
    PostgresDialect postgresDialect = new PostgresDialect(postgresSourceConfig);
    PostgresPipelineSource<Event> source = new PostgresPipelineSource<>(
            configFactory, deserializer, postgresOffsetFactory,
            postgresDialect, postgresSourceConfig);
    return FlinkSourceProvider.of(source);
}
```

- 内部类 `PostgresPipelineSource` 继承 `PostgresIncrementalSource`，把 `createRecordEmitter` 替换为 `PostgresPipelineRecordEmitter`（[L148-179](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSource.java#L148-L179)）
- 支持的元数据列：`op_ts`、`table_name`、`database_name`、`schema_name`（[L130-138](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSource.java#L130-L138)）
- `isParallelMetadataSource()` 返回 `false`：PostgreSQL 增量阶段只有一条 WAL 流（[L141-145](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSource.java#L141-L145)）
- 工厂 SPI 标识为 `postgres`（[PostgresDataSourceFactory.java:105](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/factory/PostgresDataSourceFactory.java#L105)）；`changelog-mode: upsert` 时会校验捕获表必须有主键（见 [PostgresDataSourceFactory.java:238-...](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/factory/PostgresDataSourceFactory.java#L238)）

### 7.2 YAML 示例与关键选项

Pipeline 文档示例（[postgres.md:36-64](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L36-L64)）：

```yaml
source:
   type: postgres
   name: Postgres Source
   hostname: 127.0.0.1
   port: 5432
   username: admin
   password: pass
   # make sure all the tables share same database.
   tables: adb.\.*.\.*
   decoding.plugin.name:  pgoutput
   slot.name: pgtest
   schema-change.enabled: true

sink:
  type: fluss
  name: Fluss Sink
  bootstrap.servers: localhost:9123
  # Security-related properties for the Fluss client
  properties.client.security.protocol: sasl
  properties.client.security.sasl.mechanism: PLAIN
  properties.client.security.sasl.username: developer
  properties.client.security.sasl.password: developer-pass

pipeline:
   name: Postgres to Fluss Pipeline
   parallelism: 4
   schema.change.behavior: lenient
```

`PostgresDataSourceOptions` 常用选项（行号见 [PostgresDataSourceOptions.java](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java)）：

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `hostname` / `port` / `username` / `password` | 5432 | 连接信息 |
| `tables` | 必填 | `database.schema.table` 形式的选择规则，所有表需属于同一个 database |
| `decoding.plugin.name` | `decoderbufs` | 逻辑解码插件（[L69](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L69)） |
| `slot.name` | — | 复制槽名（[L77](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L77)） |
| `scan.startup.mode` | `initial` | 启动模式（[L137](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L137)） |
| `scan.incremental.snapshot.chunk.size` | 默认行数分块 | 快照分块大小（[L103](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L103)） |
| `scan.snapshot.fetch.size` | — | 快照每批拉取行数（[L110](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L110)） |
| `scan.lsn-commit.checkpoints-num-delay` | `3` | LSN 延迟提交（[L242](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L242)） |
| `schema-change.enabled` | — | 是否发射 schema 变更事件（[L280](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L280)） |
| `changelog-mode` | `all` | `all` / `upsert`（[L306-307](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L306-L307)） |
| `scan.delete.non-key-null-as-default.enabled` | `false` | upsert 模式下填充 DELETE 旧值占位符（[L321-322](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L321-L322)） |
| `tables.exclude` | — | 排除表（[L231](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L231)） |
| `metadata.list` | — | 可读元数据列（[L253](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L253)） |
| `scan.rate-limit.records-per-second` | `-1` | 限速，-1 为不限速（[L299](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSourceOptions.java#L299)） |

### 7.3 启动读取位置与元数据列

`scan.startup.mode` 合法值（[postgres.md:390-399](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L390-L399)，工厂映射见 [PostgresDataSourceFactory.java:359-382](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/factory/PostgresDataSourceFactory.java#L359-L382)）：

| 模式 | 行为 |
| --- | --- |
| `initial`（默认） | 首次启动先做全量快照，然后继续从复制槽读取 |
| `latest-offset` | 不做快照，从逻辑复制流末尾开始，仅捕获启动后的变更 |
| `committed-offset` | 跳过快照，从复制槽的 `confirmed_flush_lsn` 位点开始 |
| `snapshot` | 只做快照阶段，完成后退出 |

SQL Source 的启动模式列表与之对应（[postgres-cdc.md:530-535](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L530-L535)）。Pipeline 支持的可读元数据列：`op_ts`、`table_name`、`database_name`、`schema_name`（[postgres.md:419-...](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L419)）。

---

## 8. 前置条件与注意事项

- **逻辑复制**：PostgreSQL 需要开启逻辑复制（`wal_level=logical`），并具备创建/使用逻辑复制槽的权限；连接器会在枚举器启动时自动检查并创建复制槽（[PostgresSourceEnumerator.java:124-146](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L124-L146)）
- **解码插件**：服务端需安装对应插件（`decoderbufs` 或 `pgoutput`），由 `decoding.plugin.name` 指定（[PostgresSourceOptions.java:37-43](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L37-L43)）；PostgreSQL 10+ 建议 `pgoutput`（[postgres-cdc.md:637](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L637)）
- **复制槽命名**：不同表/作业使用不同 `slot.name`，避免 `replication slot is active` 冲突（[postgres-cdc.md:325](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L325)）
- **Replica Identity**：`all` 模式要完整旧值需 `REPLICA IDENTITY FULL`；`upsert` 模式要求主键且主键在 Source 创建时校验（[postgres.md:334-388](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L334-L388)）
- **WAL 保留与复制槽清理**：作业长期停机时复制槽会持续保留 WAL；`snapshot` 模式作业结束会自动删除复制槽，删除失败会打印 warning 提示手工 `pg_drop_replication_slot`（[PostgresSourceReader.java:154-192](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L154-L192)）
- **限速警告**：官方文档提醒对增量阶段限速可能让连接器落后于变更流，导致 WAL/复制槽问题（[postgres-cdc.md:313](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L313)）
- **单库约束**：Pipeline 的 `tables` 需保证所有捕获表属于同一个 database（文档示例注释，[postgres.md:44-45](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L44-L45)）
- **结果一致性**：`scan.incremental.snapshot.backfill.skip=true` 会跳过回填，语义降级为 at-least-once（见 base 框架 `AbstractScanFetchTask` 与文档选项说明）

---

## 9. 源码索引

| 文件 | 作用 | 关键行 |
| --- | --- | --- |
| [`PostgreSQLSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java) | 旧版 SourceFunction 构建器（`@Deprecated`） | [L35-63](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java#L35-L63)、[L151-183](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/PostgreSQLSource.java#L151-L183) |
| [`PostgresSourceBuilder.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresSourceBuilder.java) | 新版增量快照 Source 构建与枚举器/读取器创建 | [L379-399](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresSourceBuilder.java#L379-L399)、[L401-517](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresSourceBuilder.java#L401-L517) |
| [`PostgresSourceOptions.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java) | Source 配置项与默认值 | [L29-108](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceOptions.java#L29-L108) |
| [`PostgresDialect.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java) | 连接/复制连接/切分/FetchTask/提交位点 | [L66-274](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDialect.java#L66-L274) |
| [`PostgresSourceEnumerator.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java) | 枚举器与复制槽创建 | [L47](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L47)、[L65-68](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L65-L68)、[L124-146](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/enumerator/PostgresSourceEnumerator.java#L124-L146) |
| [`PostgresSourceReader.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java) | LSN 延迟提交与快照结束清理复制槽 | [L58-197](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceReader.java#L58-L197) |
| [`PostgresChunkSplitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresChunkSplitter.java) | 快照 chunk 切分 | [L35-89](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresChunkSplitter.java#L35-L89) |
| [`PostgresScanFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java) | 快照读取与回填 | [L65-125](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresScanFetchTask.java#L65-L125) |
| [`PostgresStreamFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java) | WAL 流式读取、有界读、offset 提交 | [L54-248](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresStreamFetchTask.java#L54-L248) |
| [`PostgresSourceFetchTaskContext.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java) | FetchTask 上下文、schema/dispatcher 构建 | [L86-280](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/PostgresSourceFetchTaskContext.java#L86-L280) |
| [`PostgresOffset.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/offset/PostgresOffset.java) | LSN 位点模型 | [L35-123](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/offset/PostgresOffset.java#L35-L123) |
| [`PostgresSourceRecordEmitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceRecordEmitter.java) | 识别 PostgresSchemaRecord 与 logical message | [L40-99](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresSourceRecordEmitter.java#L40-L99) |
| [`RelationAwarePostgresSchema.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/schema/RelationAwarePostgresSchema.java) | Relation 变更派发 | [L33-55](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/schema/RelationAwarePostgresSchema.java#L33-L55) |
| [`CDCPostgresDispatcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/CDCPostgresDispatcher.java) | 水位与 schema 事件派发 | [L46-95](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/fetch/CDCPostgresDispatcher.java#L46-L95) |
| [`HybridSplitAssigner.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java) | base 公共分配器与 `createStreamSplit` | [L51](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L51)、[L296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350) |
| [`AbstractScanFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java) | 快照低/高水位模板 | [L36-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L36-L112) |
| [`IncrementalSourceScanFetcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java) | `pollWithBuffer` 回填合并 | [L58](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L58)、[L146-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L146-L185) |
| [`IncrementalSourceStreamFetcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java) | `shouldEmit` 增量过滤 | [L55](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L55)、[L175-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L175-L228) |
| [`IncrementalSourceRecordEmitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java) | 水位/schema/数据/心跳分派 | [L94-127](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L94-L127) |
| [`PostgresDataSource.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSource.java) | Pipeline 数据源 | [L48-180](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresDataSource.java#L48-L180) |
| [`PostgresEventDeserializer.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresEventDeserializer.java) | all/upsert 事件转换与 replica identity 检查 | [L71](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresEventDeserializer.java#L71)、[L157-232](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/PostgresEventDeserializer.java#L157-L232) |
| [`PostgresPipelineRecordEmitter.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresPipelineRecordEmitter.java) | CreateTableEvent 与 schema 变更推断 | [L67-182](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/source/reader/PostgresPipelineRecordEmitter.java#L67-L182) |
| [`SchemaChangeUtil.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/utils/SchemaChangeUtil.java) | 最小编辑 schema 变更推断 | [L74-293](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/utils/SchemaChangeUtil.java#L74-L293) |
| [`PostgresSchemaUtils.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/utils/PostgresSchemaUtils.java) | replica identity 元数据查询与 schema 转换 | [L55-310](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/utils/PostgresSchemaUtils.java#L55-L310) |
| [`PostgresDataSourceFactory.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/factory/PostgresDataSourceFactory.java) | Pipeline 工厂与启动模式映射 | [L105](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/factory/PostgresDataSourceFactory.java#L105)、[L359-382](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-postgres/src/main/java/org/apache/flink/cdc/connectors/postgres/factory/PostgresDataSourceFactory.java#L359-L382) |
| [`WatermarkEvent.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java) | 水位信号事件协议（LOW/HIGH/END） | [L32-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L32-L116) |
| [`WatermarkKind.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkKind.java) | base 水位枚举 | [L21-24](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkKind.java#L21-L24) |
| [`JdbcSourceFetchTaskContext.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java) | 默认 `isRecordBetween`/`rewriteOutputBuffer`/`formatMessageTimestamp`/split key 优化开关 | [L76-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L76-L160) |
| [`JdbcSourceEventDispatcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java) | 水位事件入队派发 | [L244-255](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L244-L255) |
| [`IncrementalSourceReader.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java) | 上报已完成快照 split 的 high watermark | [L527-541](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L527-L541) |
| [`IncrementalSourceEnumerator.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java) | 处理完成上报并回 ACK、下发流 split 元数据 | [L171-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L171-L185) |
| [`SnapshotSplitState.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java) | 快照 split 状态（highWatermark） | [L25-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java#L25-L41) |
| [`PostgresSourceConfig.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceConfig.java) | 回填复制槽命名 `<slot.name>_<subtaskId>` | [L143-149](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-postgres-cdc/src/main/java/org/apache/flink/cdc/connectors/postgres/source/config/PostgresSourceConfig.java#L143-L149) |
| [`flink-sources/postgres-cdc.md`](../docs/content/docs/connectors/flink-sources/postgres-cdc.md) | 官方 SQL Source 文档 | [L160-168](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L160-L168)、[L325](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L325)、[L530-535](../docs/content/docs/connectors/flink-sources/postgres-cdc.md#L530-L535) |
| [`pipeline-connectors/postgres.md`](../docs/content/docs/connectors/pipeline-connectors/postgres.md) | 官方 Pipeline PostgreSQL 文档 | [L36-64](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L36-L64)、[L334-399](../docs/content/docs/connectors/pipeline-connectors/postgres.md#L334-L399) |
