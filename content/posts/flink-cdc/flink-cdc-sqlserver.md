---
title: "Flink CDC SQL Server 连接器详细解析"
date: 2027-01-02T21:51:30+08:00
lastmod: 2027-01-02T21:51:30+08:00
draft: false
categories: ["Flink CDC"]
tags: ["Flink CDC", "SQL Server", "CDC", "源码"]
series: ["Flink CDC 连接器源码解析"]
ShowToc: false
---
> **文档编号**：v1（2027-01-02）
> **代码基线**：`apache/flink-cdc` `master` 分支 commit `ddae637af`（3.8-SNAPSHOT）
> **覆盖范围**：`flink-connector-sqlserver-cdc`（Source Connector）与 `flink-cdc-pipeline-connector-sqlserver`（Pipeline Connector），以及其复用的 `flink-cdc-base` 公共框架
> **引用约定**：文中链接为相对 `notes/` 的仓库路径，行号基于上述 commit；代码节选中 `// ...` 表示省略了分支、日志或异常处理

| 版本 | 日期 | 说明 |
| --- | --- | --- |
| v1 | 2027-01-02 | 首版：基于源码梳理 SQL Server Source / Pipeline 连接器架构、LSN 位点、快照切分与 CDC 流式读取、Watermark Signal 算法、Schema Change 与类型映射、配置与前置条件 |

## 目录

- [1. 概述与模块定位](#1-概述与模块定位)
  - [1.1 两种形态](#11-两种形态)
  - [1.2 核心类总览](#12-核心类总览)
- [2. Source Connector 架构](#2-source-connector-架构)
  - [2.1 入口类与 legacy SqlServerSource](#21-入口类与-legacy-sqlserversource)
  - [2.2 flink-cdc-base 公共框架与配置工厂](#22-flink-cdc-base-公共框架与配置工厂)
  - [2.3 SqlServerDialect](#23-sqlserverdialect)
  - [2.4 SqlServerSourceFetchTaskContext](#24-sqlserversourcefetchtaskcontext)
- [3. 快照读取与 CDC 流式读取](#3-快照读取与-cdc-流式读取)
  - [3.1 SQL Server CDC 机制速览](#31-sql-server-cdc-机制速览)
  - [3.2 SqlServerChunkSplitter 与切分 SQL](#32-sqlserverchunksplitter-与切分-sql)
    - [3.2.1 切分 SQL 与边界语义](#321-切分-sql-与边界语义)
    - [3.2.2 uniqueidentifier 排序与不均匀切分](#322-uniqueidentifier-排序与不均匀切分)
  - [3.3 SqlServerScanFetchTask 与快照 SQL](#33-sqlserverscanfetchtask-与快照-sql)
  - [3.4 SqlServerStreamFetchTask 与有界读取](#34-sqlserverstreamfetchtask-与有界读取)
  - [3.5 SqlServerStreamingChangeEventSource（Debezium 1.9.8 拷贝与改动）](#35-sqlserverstreamingchangeeventsourcedebezium-198-拷贝与改动)
- [4. Watermark Signal 算法：快照与 CDC 一致性](#4-watermark-signal-算法快照与-cdc-一致性)
  - [4.1 问题背景与核心思想](#41-问题背景与核心思想)
  - [4.2 信号事件与队列机制](#42-信号事件与队列机制)
  - [4.3 快照 split 的完整生命周期](#43-快照-split-的完整生命周期)
  - [4.4 回填合并与 SQL Server 特有处理](#44-回填合并与-sql-server-特有处理)
  - [4.5 增量过滤：shouldEmit](#45-增量过滤shouldemit)
  - [4.6 完整示例：快照期间的并发 UPDATE](#46-完整示例快照期间的并发-update)
  - [4.7 Checkpoint、状态恢复与 LSN 提交](#47-checkpoint状态恢复与-lsn-提交)
  - [4.8 边界情况与一致性语义](#48-边界情况与一致性语义)
  - [4.9 排障速查](#49-排障速查)
  - [4.10 LOW 与 HIGH 的精确读取时机](#410-low-与-high-的精确读取时机)
  - [4.11 作用范围：split 级、表级与作业级](#411-作用范围split-级表级与作业级)
- [5. Offset：LSN](#5-offsetlsn)
  - [5.1 LsnOffset](#51-lsnoffset)
  - [5.2 LsnFactory 与启动模式](#52-lsnfactory-与启动模式)
  - [5.3 SqlServerOffsetContext（Debezium 拷贝与改动）](#53-sqlserveroffsetcontextdebezium-拷贝与改动)
- [6. Schema Change 与类型映射](#6-schema-change-与类型映射)
  - [6.1 Source 侧：SqlServerSchemaChangeEventHandler 与数据库历史](#61-source-侧sqlserverschemachangeeventhandler-与数据库历史)
  - [6.2 Pipeline 侧：SqlServerEventDeserializer](#62-pipeline-侧sqlservereventdeserializer)
  - [6.3 SqlServerSchemaUtils 与类型映射](#63-sqlserverschemautils-与类型映射)
  - [6.4 SqlServerPipelineRecordEmitter](#64-sqlserverpipelinerecordemitter)
- [7. Pipeline Connector 配置与示例](#7-pipeline-connector-配置与示例)
  - [7.1 SqlServerDataSource 与 SqlServerPipelineSource](#71-sqlserverdatasource-与-sqlserverpipelinesource)
  - [7.2 配置项与 YAML 示例](#72-配置项与-yaml-示例)
  - [7.3 启动读取位置与 SQL 表工厂对比](#73-启动读取位置与-sql-表工厂对比)
- [8. 前置条件与注意事项](#8-前置条件与注意事项)
- [9. 源码索引](#9-源码索引)

---

## 1. 概述与模块定位

### 1.1 两种形态

| 形态 | 模块目录 | 入口类 | 适用 API |
| --- | --- | --- | --- |
| Source Connector（旧版 SourceFunction） | `flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc` | [`SqlServerSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L34-L158)（`@Deprecated`，内部构建 `DebeziumSourceFunction`） | 旧版 DataStream / Flink SQL 表工厂 |
| Source Connector（增量快照框架） | 同上 | [`SqlServerSourceBuilder.SqlServerIncrementalSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L268-L281) | DataStream / FLIP-27 Source |
| SQL 打包模块 | `flink-sql-connector-sqlserver-cdc` | SQL 侧封装 | Flink SQL Connector |
| Pipeline Connector | `flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver` | [`SqlServerDataSource`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSource.java#L38-L91) | YAML Pipeline |

Pipeline 模块依赖 `flink-connector-sqlserver-cdc`（见 [pom.xml:36-45](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/pom.xml#L36-L45)），直接复用后者的 `SqlServerSourceBuilder`、`SqlServerDialect`、`LsnFactory`、`SqlServerSourceConfigFactory` 等；Flink SQL 表源由 `scan.incremental.snapshot.enabled`（base 默认 `true`，[SourceOptions.java:28-31](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L28-L31)）在「新版 `SqlServerIncrementalSource`」与「旧版 `SqlServerSource`」之间二选一（[SqlServerTableSource.java:173-216](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableSource.java#L173-L216)）。注意：`timestamp` 启动模式与 `scan.rate-limit.records-per-second` 都只支持增量快照框架，关闭并行快照时会直接校验失败（[SqlServerTableFactory.java:159-169](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L159-L169)、[L288-300](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L288-L300)）。

```mermaid
flowchart LR
    subgraph BASE["flink-cdc-base"]
        B1["JdbcIncrementalSource"] --> B2["HybridSplitAssigner / StreamSplitAssigner"]
        B1 --> B3["IncrementalSourceReader"]
        B3 --> B4["IncrementalSourceSplitReader"]
        B4 --> B5["IncrementalSourceScanFetcher / StreamFetcher"]
    end
    subgraph SS["flink-connector-sqlserver-cdc"]
        SF["SqlServerSourceConfigFactory<br/>snapshot.mode 映射 / Dbz 属性"] --> B1
        D["SqlServerDialect"] --> F1["SqlServerScanFetchTask"]
        D --> F2["SqlServerStreamFetchTask"]
        D --> CS["SqlServerChunkSplitter"]
        O["LsnFactory / LsnOffset<br/>change_lsn + commit_lsn"] --> B2
        C["SqlServerSourceFetchTaskContext<br/>双连接 / Dbz schema / 队列"] --> F1
        C --> F2
        LEG["SqlServerSource (legacy DebeziumSourceFunction)"] -.-> V["SqlServerValidator"]
    end
    subgraph PIPE["flink-cdc-pipeline-connector-sqlserver"]
        P1["SqlServerDataSource"] --> P2["SqlServerPipelineSource<br/>extends SqlServerIncrementalSource"]
        P2 --> P3["SqlServerPipelineRecordEmitter"]
        P4["SqlServerEventDeserializer"] --> P3
        P5["SqlServerMetadataAccessor"] --> P6["SqlServerSchemaUtils"]
    end
    P2 --> B1
    D --> B4
```

### 1.2 核心类总览

| 角色 | 类 | 说明 |
| --- | --- | --- |
| Source 入口（增量） | [`SqlServerSourceBuilder.SqlServerIncrementalSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L268-L281) | 继承 `JdbcIncrementalSource`，构造参数为配置工厂、反序列化器、`LsnFactory`、`SqlServerDialect` |
| Source 入口（旧版） | [`SqlServerSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L34-L158) | 构建 Debezium `SqlServerConnector` + `DebeziumSourceFunction`，启动前用 `SqlServerValidator` 校验 |
| 配置 | [`SqlServerSourceConfigFactory`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L35-L136) / [`SqlServerSourceConfig`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfig.java#L34-L99) | 生成 Debezium 属性、`SqlServerConnectorConfig`；`snapshot.mode` 映射 |
| 方言 | [`SqlServerDialect`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L51-L175) | 实现 `JdbcDataSourceDialect`：连接、表发现、切分器、FetchTask、当前 LSN |
| 快照切分 | [`SqlServerChunkSplitter`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerChunkSplitter.java#L40-L82) | 继承 `JdbcSourceChunkSplitter`，实现 SQL Server 的 `TOP` 切分查询与行数估算 |
| 快照任务 | [`SqlServerScanFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L59-L352) | 继承 `AbstractScanFetchTask`：JDBC 快照 + CDC 回填 |
| 流式任务 | [`SqlServerStreamFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerStreamFetchTask.java#L48-L182) | 包装（Flink CDC 拷贝的）Debezium `SqlServerStreamingChangeEventSource` |
| 流式核心 | [`SqlServerStreamingChangeEventSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L62-L676) | 从 Debezium 1.9.8.Final 拷贝，新增 `afterHandleLsn` 与 LSN 区间失效（313）错误处理 |
| 位点上下文 | [`SqlServerOffsetContext`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L27-L240) | 从 Debezium 1.9.8.Final 拷贝，补丁：`Loader.load` 支持 String 形式的 `event_serial_no` |
| 位点 | [`LsnOffset`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnOffset.java#L29-L94) / [`LsnFactory`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L43-L202) | `change_lsn` + `commit_lsn` + `event_serial_no`；时间戳 → LSN 映射 |
| FetchTask 上下文 | [`SqlServerSourceFetchTaskContext`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L72-L330) | 双连接（数据/元数据）、Debezium schema、队列与 dispatcher |
| Schema 变更钩子 | [`SqlServerSchemaChangeEventHandler`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/handler/SqlServerSchemaChangeEventHandler.java#L36-L50) | 从 SchemaChangeEvent 的 source struct 提取 LSN 字段 |
| Pipeline 入口 | [`SqlServerDataSource`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSource.java#L38-L91) | 实现 `DataSource` |
| Pipeline Source | [`SqlServerPipelineSource`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerPipelineSource.java#L43-L68) | 继承 `SqlServerIncrementalSource<Event>`，替换 RecordEmitter |
| Pipeline Emitter | [`SqlServerPipelineRecordEmitter`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/SqlServerPipelineRecordEmitter.java#L57-L205) | `CreateTableEvent` 发射策略（bounded 全量 / 懒发射） |
| Pipeline 反序列化 | [`SqlServerEventDeserializer`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerEventDeserializer.java#L53-L190) | 数据变更 + Schema Change 记录 → CDC `Event` |
| Pipeline 工厂 | [`SqlServerDataSourceFactory`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L90-L434) | SPI 标识 `sqlserver`，表规则解析与 Agent 校验 |

---

## 2. Source Connector 架构

### 2.1 入口类与 legacy SqlServerSource

**旧版 `SqlServerSource`**（`@Deprecated`）只做一件事：把 Builder 参数拼成 Debezium 属性，然后返回 `DebeziumSourceFunction`（[SqlServerSource.java:118-156](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L118-L156)）：

| 属性 | 值 | 行号 |
| --- | --- | --- |
| `connector.class` | `io.debezium.connector.sqlserver.SqlServerConnector` | [L120](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L120) |
| `database.server.name` | 硬编码 `sqlserver_transaction_log_source` | [L37](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L37)、[L127](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L127) |
| `port` | 默认 `1433` | [L46](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L46) |
| `database.history.skip.unparseable.ddl` | `true` | [L132](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L132) |
| `snapshot.mode` | `initial`（INITIAL）/ `schema_only`（LATEST_OFFSET），其余启动模式抛 `UnsupportedOperationException` | [L139-148](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L139-L148) |

`DebeziumSourceFunction` 在启动时会把 `database.history` 覆盖为 Flink 状态化的 `FlinkDatabaseSchemaHistory`（无法兼容旧状态时回退 `FlinkDatabaseHistory`），因此 legacy 路径不依赖 Kafka（[DebeziumSourceFunction.java:393-396](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-debezium/src/main/java/org/apache/flink/cdc/debezium/DebeziumSourceFunction.java#L393-L396)、[L572-587](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-debezium/src/main/java/org/apache/flink/cdc/debezium/DebeziumSourceFunction.java#L572-L587)）。

legacy 路径的启动校验由 `SqlServerValidator` 完成（[SqlServerValidator.java:37-93](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerValidator.java#L37-L93)）：

- 数据库版本 `major >= 11`（SQL Server 2012 及以上），见 [L69-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerValidator.java#L69-L80)
- 数据库已启用 CDC：`select 1 from sys.databases where name = ? AND is_cdc_enabled = 1`，见 [L47-67](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerValidator.java#L47-L67)

> 增量快照框架路径没有调用 `SqlServerValidator`：CDC 是否开启、SQL Server Agent 是否运行等由 Pipeline 工厂（`validateSqlServerAgentRunning`，见 6.3）与 Debezium 运行时（无变更表/无 LSN 时告警或报错）间接暴露。

**新版 `SqlServerSourceBuilder`** 的 `build()` 顺序为：`configFactory.create(0)` → `new LsnFactory(sourceConfig)` → `new SqlServerDialect(sourceConfig)` → `new SqlServerIncrementalSource<>(...)`（[SqlServerSourceBuilder.java:259-265](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L259-L265)）。`SqlServerIncrementalSource` 只做构造透传并提供静态 `builder()`（[L268-281](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L268-L281)）；DataStream 侧没有自己的 Reader/RecordEmitter，全部复用 base。

Builder 中与 SQL Server 语义相关的选项：

| Builder 方法 | 作用 | 行号 |
| --- | --- | --- |
| `databaseList(...)` | 监控的数据库（正则）；但 Debezium `database.dbname` 只取第一个 | [L62-65](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L62-L65) |
| `tableList(...)` | `schema.table` 形式表规则 | [L72-75](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L72-L75) |
| `startupOptions(...)` | `initial` / `snapshot` / `latest-offset` / `timestamp` 四选一 | [L168-171](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L168-L171) |
| `chunkKeyColumn(...)` | 快照 chunk key 列（默认主键首列），声明必须属于主键 | [L177-180](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L177-L180) |
| `debeziumProperties(...)` | 透传 Debezium 属性（最终覆盖工厂默认） | [L183-186](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L183-L186) |
| `closeIdleReaders(...)` | 快照结束后关闭空闲 reader（依赖 FLIP-147） | [L208-211](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L208-L211) |
| `skipSnapshotBackfill(...)` | 跳过快照回填（降级 at-least-once） | [L224-227](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L224-L227) |
| `assignUnboundedChunkFirst(...)` | 先分配无上界 chunk（默认 base 为 true） | [L233-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L233-L236) |
| `scanRateLimitRecordsPerSecond(...)` | 限速（Flink 2.x） | [L238-242](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L238-L242) |
| `releaseSnapshotMetadataEnabled(...)` | 进入流阶段并完成 checkpoint 后释放快照元数据（FLINK-40697） | [L248-252](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L248-L252) |

### 2.2 flink-cdc-base 公共框架与配置工厂

**base 生命周期**（`IncrementalSource`，SQL Server 直接继承）：

1. `getBoundedness()`：`StartupOptions.isSnapshotOnly()` 时返回 `BOUNDED`，否则 `CONTINUOUS_UNBOUNDED`（[IncrementalSource.java:103-110](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L103-L110)）。
2. `createEnumerator`：`startupOptions.isStreamOnly()`（`LATEST_OFFSET` / `TIMESTAMP` 等，[StartupOptions.java:143-149](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/StartupOptions.java#L143-L149)）用 `StreamSplitAssigner`；否则先 `dialect.discoverDataCollections` 发现表，再用 `HybridSplitAssigner`（[IncrementalSource.java:145-181](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L145-L181)）。
3. `createReader`：创建 `IncrementalSourceReader`，内部 `IncrementalSourceSplitReader` + `createRecordEmitter(...)`（[L113-143](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L113-L143)）。SQL Server DataStream 路径不重写 `createRecordEmitter`，即使用 base 的 `IncrementalSourceRecordEmitter`；Pipeline 的 `SqlServerPipelineSource` 重写为 `SqlServerPipelineRecordEmitter`（见 7.1）。
4. 流式启动位点（`StreamSplitAssigner.createStreamSplit`，[StreamSplitAssigner.java:170-210](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/StreamSplitAssigner.java#L170-L210)）：
   - `LATEST_OFFSET` → `dialect.displayCurrentOffset(sourceConfig)`（SQL Server 为当前最大事务 LSN，见 2.3）
   - `TIMESTAMP` → `offsetFactory.createTimestampOffset(startupTimestampMillis)`（SQL Server 为 `fn_cdc_map_time_to_lsn` 映射，见 5.2）
5. `SNAPSHOT`（仅 Pipeline / DataStream Builder 接受）不是 stream-only：仍走 `HybridSplitAssigner`，快照 split 完成后由 `HybridSplitAssigner.createStreamSplit` 把 `stoppingOffset` 设为所有 split high watermark 的**最大值**（[HybridSplitAssigner.java:330-336](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L330-L336)）；同时 Debezium `snapshot.mode=initial_only` 使 `SqlServerStreamingChangeEventSource.executeIteration` 直接返回 `false`（不产生流式事件，[SqlServerStreamingChangeEventSource.java:160-163](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L160-L163)）；enumerator 在 `boundedness == BOUNDED && noMoreSplits()` 时对等待的 reader 发送 `signalNoMoreSplits`（[IncrementalSourceEnumerator.java:327-339](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L327-L339)）。

**`SqlServerSourceConfigFactory`**（[SqlServerSourceConfigFactory.java:35-136](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L35-L136)）做了什么：

- `startupOptions(...)` 仅接受 `INITIAL` / `SNAPSHOT` / `LATEST_OFFSET` / `TIMESTAMP`，其余抛 `UnsupportedOperationException`（[L40-51](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L40-L51)）；`SqlServerTableFactory` 只解析 `initial` / `latest-offset` / `timestamp`（[SqlServerTableFactory.java:252-286](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L252-L286)），Pipeline 工厂则四种都解析（[SqlServerDataSourceFactory.java:298-336](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L298-L336)）。
- `create(int subtask)`（[L53-135](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L53-L135)）构造 Debezium 属性：

| 属性 | 值 | 行号 |
| --- | --- | --- |
| `connector.class` | `io.debezium.connector.sqlserver.SqlServerConnector` | [L57](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L57) |
| `database.history` | `EmbeddedFlinkDatabaseHistory`（Flink CDC 的 Flink 状态化历史） | [L60-61](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L60-L61) |
| `database.history.instance.name` | `UUID + "_" + subtask`（每个快照 subtask 独立历史实例） | [L62](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L62) |
| `database.server.name` | 硬编码 `sqlserver_transaction_log_source` | [L37](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L37)、[L70](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L70) |
| `database.dbname` | `databaseList.get(0)`（**单库约束**：流式只读这一个库的 CDC 表） | [L76](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L76) |
| `table.include.list` | `String.join(",", tableList)` | [L78-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L78-L80) |
| `database.history.skip.unparseable.ddl` | `true` | [L75](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L75) |
| `snapshot.mode` | 见下表 | [L82-100](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L82-L100) |

| Flink 启动模式 | Debezium `snapshot.mode` | 含义 |
| --- | --- | --- |
| `INITIAL` | `initial` | 全量快照 + 持续流式 |
| `SNAPSHOT` | `initial_only` | 只做快照，不启动流式（`BOUNDED`） |
| `LATEST_OFFSET` | `schema_only` | 只取 schema，从当前最大 LSN 开始流式 |
| `TIMESTAMP` | `schema_only` | 只取 schema，起点由 `LsnFactory.createTimestampOffset` 按时间戳映射为 LSN |

- 用户通过 `debezium.*` 传入的属性最后 `props.putAll(dbzProperties)` 覆盖默认值（[L102-104](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L102-L104)）。
- `SqlServerSourceConfig.getDbzConnectorConfig()` 返回 `new SqlServerConnectorConfig(getDbzConfiguration())`（[SqlServerSourceConfig.java:95-98](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfig.java#L95-L98)）。
- 驱动类为 `com.microsoft.sqlserver.jdbc.SQLServerDriver`（[SqlServerSourceConfigFactory.java:38](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L38)）。

### 2.3 SqlServerDialect

`SqlServerDialect`（[SqlServerDialect.java:51-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L51-L175)）关键方法：

| 方法 | 行为 | 行号 |
| --- | --- | --- |
| `getName()` | 返回 `"SqlServer"` | [L63-66](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L63-L66) |
| `displayCurrentOffset(sourceConfig)` | 打开连接 → `SqlServerUtils.currentLsn(connection)`：`connection.getMaxTransactionLsn(db)` → `new LsnOffset(maxLsn, maxLsn, null)`（change_lsn 与 commit_lsn 都设为当前最大事务 LSN） | [L68-75](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L68-L75)、[SqlServerUtils.java:177-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L177-L185) |
| `isDataCollectionIdCaseSensitive(sourceConfig)` | `true`（SQL Server 标识符通常大小写不敏感，但这里按大小写敏感处理） | [L77-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L77-L80) |
| `openJdbcConnection(sourceConfig)` | `SqlServerConnectionUtils.createSqlServerConnection(dbzConfig)`：用 Debezium `SqlServerConnection`，注入 `sourceTimestampMode`、`SqlServerValueConverters`、`skippedOperations` | [L82-85](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L82-L85)、[SqlServerConnectionUtils.java:40-56](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerConnectionUtils.java#L40-L56) |
| `createChunkSplitter(...)` | 返回 `SqlServerChunkSplitter`（支持从 `ChunkSplitterState` 恢复） | [L87-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L87-L97) |
| `getPooledDataSourceFactory()` | `SqlServerPooledDataSourceFactory`，URL 模板 `jdbc:sqlserver://%s:%s;databaseName=%s`（取 `databaseList.get(0)`） | [L99-102](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L99-L102)、[SqlServerPooledDataSourceFactory.java:24-35](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerPooledDataSourceFactory.java#L24-L35) |
| `discoverDataCollections(sourceConfig)` | `SqlServerConnectionUtils.listTables(jdbc, tableFilters, databaseList)` | [L104-115](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L104-L115) |
| `discoverDataCollectionSchemas(sourceConfig)` | 遍历捕获表逐个 `queryTableSchema`，组装 `Map<TableId, TableChange>` | [L117-134](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L117-L134) |
| `queryTableSchema(jdbc, tableId)` | 委托 `SqlServerSchema.getTableSchema`：按 `TableId` 缓存在 `ConcurrentHashMap`，未命中时 `SqlServerConnection.readSchema(tables, catalog, schema, tableFilters, null, false)` 并包装为 `TableChange(CREATE, table)` | [L136-145](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L136-L145)、[SqlServerSchema.java:36-81](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerSchema.java#L36-L81) |
| `createFetchTaskContext(taskSourceConfig)` | 新建**两条** `SqlServerConnection`：`connection`（读 CDC 表）与 `metaDataConnection`（读 schema）；两条都是新建的，不共享 | [L147-156](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L147-L156) |
| `createFetchTask(split)` | 快照 split → `SqlServerScanFetchTask`；流 split → `SqlServerStreamFetchTask` | [L158-165](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L158-L165) |
| `isIncludeDataCollection` | 懒加载 `tableFilters.dataCollectionFilter()` 并判断 `isIncluded(tableId)` | [L167-174](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L167-L174) |

`SqlServerConnectionUtils.listTables` 的表发现逻辑（[SqlServerConnectionUtils.java:58-119](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerConnectionUtils.java#L58-L119)）：

1. 查询 `sys.databases`，只保留 `databaseList.contains(databaseName)` 的库——**精确匹配**，不走正则（源码注释说明 Debezium 的 SQL Server 表过滤器无法按库名过滤，所以在 JDBC 层过滤）。
2. 对每个库执行 `SELECT * FROM [db].INFORMATION_SCHEMA.TABLES WHERE TABLE_TYPE = 'BASE TABLE'`，用 `rs.getString(1..3)`（`TABLE_CATALOG` / `TABLE_SCHEMA` / `TABLE_NAME`）构造 `TableId(database, schema, table)`，再经 Debezium 的 `tableFilters.dataCollectionFilter().isIncluded(tableId)` 过滤（表规则是 `database.schema.table` 三段式语义）。
3. 单个库读表失败只记 warn 并跳过。

### 2.4 SqlServerSourceFetchTaskContext

`SqlServerSourceFetchTaskContext`（[SqlServerSourceFetchTaskContext.java:72-330](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L72-L330)）负责把一个 split 的 FetchTask 所需的 Debezium 组件装配起来。`configure(split)`（[L112-172](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L112-L172)）的执行顺序：

1. `topicSelector = SqlServerTopicSelector.defaultSelector(connectorConfig)`。
2. 把 split 携带的 `tableSchemas` 注册到 `EmbeddedFlinkDatabaseHistory`（实例名 `database.history.instance.name`）。
3. `databaseSchema = SqlServerUtils.createSqlServerDatabaseSchema(connectorConfig, connection)`（[SqlServerUtils.java:230-247](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L230-L247)）。
4. `offsetContext = loadStartingOffsetState(new Loader(connectorConfig), split)`（[L174-183](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L174-L183)）：
   - 快照 split → 使用 `LsnOffset.INITIAL_OFFSET`
   - 流 split → 使用 `split.getStartingOffset()`
   - 经 `SqlServerOffsetContext.Loader.load(map)` 转为 Debezium offset 上下文（[SqlServerOffsetContext.java:167-198](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L167-L198)）
5. `partition = new SqlServerPartition(serverName, dbName, false)`：`serverName` 为 `database.server.name`，`dbName` 取 `connectorConfig.getJdbcConfig().getDatabase()`。
6. `validateAndLoadDatabaseHistory(offset, schema)`：`schema.initializeStorage()` + `schema.recover(partition, offset)`（[L185-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L185-L189)）。
7. `taskContext = new SqlServerTaskContext(connectorConfig, databaseSchema)`。
8. 构建 `ChangeEventQueue<DataChangeEvent>`：`pollInterval` / `maxBatchSize` / `maxQueueSize` / `maxQueueSizeInBytes` 来自 `SqlServerConnectorConfig`，**不开启 buffering**（注释：`do not buffer any element, we use signal event`，[L136-148](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L136-L148)）。
9. `dispatcher = new JdbcSourceEventDispatcher<>(..., new SqlServerSchemaChangeEventHandler())`（[L149-159](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L149-L159)），同时作为 `WatermarkDispatcher` 使用（[L237-240](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L237-L240)）。
10. 快照/流式 metrics 与 `SqlServerErrorHandler`（[L161-171](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L161-L171)）。

其他要点：

- **双连接**：`connection` 用于读 CDC 变更表；`metaDataConnection` 专用于 schema 查询，注释引用微软文档：分开连接才能让 JDBC adaptive buffering 生效（[L76-86](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L76-L86)）。
- `getStreamOffset(record)` 返回 `SqlServerUtils.getLsn(record)`（从 `record.sourceOffset()` 解析 `change_lsn` / `commit_lsn` 构造 `LsnOffset`，`event_serial_no` 为 null，[SqlServerUtils.java:162-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L162-L175)）。
- `getSplitType(table)` 调用 `SqlServerUtils.getSplitColumn(table, chunkKeyColumn)`（**要求表有主键且 chunk key 是主键列**，见 4.4 与 8 的说明），再 `SqlServerUtils.getSplitType(splitColumn)`（[SqlServerSourceFetchTaskContext.java:211-215](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L211-L215)、[SqlServerUtils.java:126-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L126-L160)）。
- `SqlServerEventMetadataProvider`（[L285-329](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L285-L329)）：事件时间取 source struct 的 `SourceInfo.TIMESTAMP_KEY`；事件位点返回 `commit_lsn` + `change_lsn` 两键；事务 ID 取 `commit_lsn`。
- `close()` 分别关闭 `metaDataConnection` 与 `connection`（[L274-278](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L274-L278)）。

---

## 3. 快照读取与 CDC 流式读取

### 3.1 SQL Server CDC 机制速览

SQL Server 的 CDC 不是逻辑复制协议，而是基于事务日志 + **捕获进程（capture process）** 的实现，理解以下概念有助于看懂连接器代码：

- **启用与捕获实例**：`sys.sp_cdc_enable_db` 启用库级 CDC，`sys.sp_cdc_enable_table` 为每张表创建一个**捕获实例（capture instance）**（默认 `dbo_<table>`）。SQL Server Agent 的 capture job 异步读取事务日志，把行级变更写入变更表 `cdc.<capture_instance>_CT`（官方文档前置条件见 [sqlserver-cdc.md:54-86](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L54-L86)）。
- **变更表列**：`__$start_lsn`（事务提交 LSN）、`__$seqval`（事务内序号）、`__$operation`（`1`=DELETE、`2`=INSERT、`3`=UPDATE 前像、`4`=UPDATE 后像）以及被捕获的列。
- **读取函数**：Debezium 1.9.8 的 `SqlServerConnection` 对每个变更表执行
  `SELECT * FROM [db].cdc.[fn_cdc_get_all_changes_<capture_instance>](?, ?, N'all update old') order by [__$start_lsn] ASC, [__$seqval] ASC, [__$operation] ASC`
  （`all update old` 同时返回 UPDATE 前像与后像，排序保证同一事务按 `__$seqval` 顺序输出）。
- **提交 LSN**：连接器用 `cdc.lsn_time_mapping` 计算"当前最大事务 LSN"与"第 N 个事务 LSN"（Debezium `SqlServerConnection` 实现）：
  - `getMaxTransactionLsn(db)`：`SELECT MAX(start_lsn) FROM [db].cdc.lsn_time_mapping WHERE tran_id <> 0x00`
  - `getNthTransactionLsnFromBeginning(db, n)`：`SELECT MAX(start_lsn) FROM (SELECT TOP (?) start_lsn FROM [db].cdc.lsn_time_mapping WHERE tran_id <> 0x00 ORDER BY start_lsn) as next_lsns`
  - `getNthTransactionLsnFromLast(db, lsn, n)`：`SELECT MAX(start_lsn) FROM (SELECT TOP (? + 1) start_lsn FROM [db].cdc.lsn_time_mapping WHERE start_lsn >= ? AND tran_id <> 0x00 ORDER BY start_lsn) as next_lsns`
  - 增量步进：`sys.fn_cdc_increment_lsn(?)`；LSN↔时间映射：`sys.fn_cdc_map_lsn_to_time(?)`、`sys.fn_cdc_map_time_to_lsn('smallest greater than or equal', ?)`（后者见 [LsnFactory.java:45-47](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L45-L47)）。
- **捕获延迟**：捕获进程异步写变更表，事务"提交"与"出现在变更表里"之间存在内建延迟；源码测试注释明确提到这一点（[SqlServerSourceITCase.java:176-180](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceITCase.java#L190-L194)），这也是启用回填的两个用例被 `@Disabled`（FLINK-34833）的原因（见 4.4、4.8）。
- **Schema 变更与捕获实例切换**：SQL Server CDC 不直接记录 DDL。表结构变化时需新建捕获实例，旧实例停止；Debezium 检测到同一张表存在两个捕获实例后，先读完旧实例（`stopLsn` = 新实例 `startLsn`），再切换并派发 `ALTER` schema 变更事件（见 3.5）。
- **清理窗口**：CDC clean job 按保留期清理变更表与 `lsn_time_mapping`；如果保存的位点早于 `sys.fn_cdc_get_min_lsn('<capture_instance>')`，CDC 查询会报 313 错误（见 3.5、4.9）。

### 3.2 SqlServerChunkSplitter 与切分 SQL

`SqlServerChunkSplitter` 继承 base 的 `JdbcSourceChunkSplitter`，只覆盖了 5 个数据库方言钩子（[SqlServerChunkSplitter.java:40-82](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerChunkSplitter.java#L40-L82)）：

| 钩子 | SQL Server 实现 | 行号 |
| --- | --- | --- |
| `fromDbzColumn(Column)` | `SqlServerTypeUtils.fromDbzColumn`：决定 split key 的 Flink 类型（[SqlServerTypeUtils.java:34-85](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerTypeUtils.java#L34-L85)） | [L49-52](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerChunkSplitter.java#L49-L52) |
| `queryNextChunkMax(...)` | `SqlServerUtils.queryNextChunkMax`：`SELECT MAX(col) FROM (SELECT TOP (chunkSize) col FROM [schema].[table] WHERE col >= ? ORDER BY col ASC) AS T` | [L54-64](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerChunkSplitter.java#L54-L64)、[SqlServerUtils.java:93-124](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L93-L124) |
| `queryApproximateRowCnt(...)` | `SqlServerUtils.queryApproximateRowCnt`：`USE [db];` + `SELECT Total_Rows = SUM(st.row_count) FROM sys.dm_db_partition_stats st WHERE object_name(object_id) = 'table' AND index_id < 2;` | [L66-70](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerChunkSplitter.java#L66-L70)、[SqlServerUtils.java:65-87](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L65-L87) |
| `isChunkEndLeMax(...)` | `SqlServerUtils.compare(chunkEnd, max, splitColumn) <= 0` | [L72-75](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerChunkSplitter.java#L72-L75) |
| `isChunkEndGeMax(...)` | `SqlServerUtils.compare(chunkEnd, max, splitColumn) >= 0` | [L77-81](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerChunkSplitter.java#L77-L81) |

> 行数估算的源码注意点：`object_name(object_id) = 'table'` 只按表名、不带 schema 过滤；同一库不同 schema 下存在同名表时，`SUM(row_count)` 会把多张表的行数加在一起（静态推导，[SqlServerUtils.java:70-74](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L70-L74)）。行数只用于均匀拆分的分布因子判断，偏大/偏小只会影响是否走均匀优化。

**继承自 base 的切分流程**（[JdbcSourceChunkSplitter.java:105-140](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L105-L140)）：

1. `analyzeTable`：`dialect.queryTableSchema` → 取 chunk key 列（`getSplitColumn`）→ `queryMinMax`（`SELECT MIN(col), MAX(col) FROM ...`）→ `queryApproximateRowCnt`（[L359-371](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L359-L371)）。
2. `trySplitAllEvenlySizedChunks`（[L334-357](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L334-L357)）：
   - 表为空或只有一行 → 单个 `ChunkRange.all()`；
   - `isEvenlySplitColumn` 只对 **BIGINT / INTEGER / DECIMAL**（按 Flink 类型根判断）开放均匀优化（[L200-215](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L200-L215)）；
   - 分布因子 `(max - min + 1) / rowCount` 落在 `[0.05, 1000.0]` 内 → 均匀切分，`dynamicChunkSize = max((int)(factor * chunkSize), 1)`（[L413-442](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L413-L442)），边界按 `min + k * dynamicChunkSize` 直接生成，形如 `[null, b1), [b1, b2), ..., [bn, null)`（[L448-482](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L448-L482)）；
   - 否则走不均匀切分：每次用一个 `TOP(chunkSize)` 查询求下一个 chunk 上界，逐块生成（可断点续切），末块 `splitEnd = null`（[L374-407](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L374-L407)、[L512-537](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L512-L537)）；`nextChunkEnd` 中若相邻 chunk 边界相等会改用 `SELECT MIN(col) FROM ... WHERE col > ?` 跳过重复值，若 `chunkEnd >= max` 则返回 `null` 结束。
   - 每 10 次切分查询 sleep 0.1s（[L568-578](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L568-L578)）。

**chunk key 列选择**：切分器使用 base `JdbcChunkUtils.getSplitColumn(table, chunkKeyColumn)`（[JdbcChunkUtils.java:110-138](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/utils/JdbcChunkUtils.java#L110-L138)）：未配置时用主键首列；配置了 `chunk.key-column` 时**允许任意列**（FLINK-37332）；无主键且未配置时抛 `ValidationException`。

但 `SqlServerSourceFetchTaskContext.getSplitType(table)` 走的是 **`SqlServerUtils.getSplitColumn`**（[SqlServerUtils.java:126-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L126-L154)）：表无主键直接抛 `ValidationException`；配置了 `chunkKeyColumn` 时要求它**必须是主键列**，否则抛 `ValidationException`。两处规则不一致，会在「快照窗口内有并发写入的 无主键表 / 非主键 chunk key」场景暴露，详见 4.4、4.8。

`SqlServerUtils.quote` 用 T-SQL 的方括号转义标识符（`]` → `]]`，[SqlServerUtils.java:368-374](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L368-L374)），对应 FLINK-37774 对特殊字符表名/库名的修复。

#### 3.2.1 切分 SQL 与边界语义

不均匀切分的边界查询（[SqlServerUtils.java:100-111](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L100-L111)）：

```sql
SELECT MAX([id]) FROM (
    SELECT TOP (4) [id] FROM [dbo].[products] WHERE [id] >= ? ORDER BY [id] ASC
) AS T
```

快照扫描 SQL 由 `buildSplitScanQuery → buildSplitQuery(..., limitSize=-1, isScanningData=true)` 生成（[SqlServerUtils.java:188-191](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L188-L191)、[L263-313](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L263-L313)）：

| split 位置 | SQL 条件模板 | 绑定参数（单列主键） | 等价区间 |
| --- | --- | --- | --- |
| 唯一 split（first & last） | 无条件 | 无 | 全表 |
| 首 split | `id <= ? AND NOT (id = ?)` | `(end, end)` | `id < end`，即 `(-∞, end)` |
| 中间 split | `id >= ? AND NOT (id = ?) AND id <= ?` | `(start, end, end)` | `id >= start AND id <> end AND id <= end`，即 `[start, end)` |
| 末 split | `id >= ?` | `(start)` | `[start, +∞)` |

> **源码注意点**：SQL 模板与参数绑定顺序是错位的——中间 split 的 SQL 写作 `>= ? AND NOT (= ?) AND <= ?`，但 `readTableSplitDataStatement` 依次绑定 `(splitStart, splitEnd, splitEnd)`（[SqlServerUtils.java:194-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L194-L228)），所以实际语义是 `NOT (pk = splitEnd) AND pk <= splitEnd` 即 `pk < splitEnd`。最终各 split 覆盖 **`[splitStart, splitEnd)` 半开区间**，边界值不会重复也不会遗漏（与 PostgreSQL 的 JDBC 切分约定一致）。若直接阅读 `buildSplitQuery` 容易误读为 `(start, end]`。

用测试库 `inventory.dbo.products`（`id INTEGER IDENTITY(101,1)`，共 9 行 `101..109`，[inventory.sql:31-55](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/resources/ddl/inventory.sql#L31-L55)）和 `chunkSize=4` 走不均匀切分推演：

| 步骤 | `queryNextChunkMax` 输入下界 | `TOP(4)` 取到的 id | 返回值 | 判定 `isChunkEndGeMax(返回值, 109)` | 生成的 split |
| --- | --- | --- | --- | --- | --- |
| 1 | `101`（MIN） | 101,102,103,104 | 104 | `104 >= 109` 否 | `[null, 104)` |
| 2 | `104` | 104,105,106,107 | 107 | 否 | `[104, 107)` |
| 3 | `107` | 107,108,109 | 109 | `109 >= 109` 是 → `nextChunkEnd` 返回 `null` | `[107, null)`（末 split） |

对应扫描 SQL 与结果：

- `[null, 104)`：`WHERE id <= ? AND NOT (id = ?)`，参数 `(104, 104)` → `101,102,103`
- `[104, 107)`：`WHERE id >= ? AND NOT (id = ?) AND id <= ?`，参数 `(104, 107, 107)` → `104,105,106`
- `[107, null)`：`WHERE id >= ?`，参数 `(107)` → `107,108,109`

`readTableSplitDataStatement` 在 `initStatement` 中把连接设为 `autoCommit=false` 并 `setFetchSize(fetchSize)`（[SqlServerUtils.java:315-322](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L315-L322)）；`buildSelectWithBoundaryRowLimits`（`isScanningData=false` 分支）在 SQL Server 中没有调用方，`buildSplitScanQuery` 恒为 `isScanningData=true`。

#### 3.2.2 uniqueidentifier 排序与不均匀切分

- SQL Server 的 `uniqueidentifier`（GUID）比较顺序与 Java `UUID.compareTo` 不同：先按字节重排 `GUID_ORDER = {10,11,12,13,14,15, 8,9, 6,7, 4,5, 0,1,2,3}` 再做**无符号**字节比较，对应 .NET `SqlGuid.CompareTo` 语义（[SqlServerUtils.java:416-451](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L416-L451)）。
- `SqlServerChunkSplitter` 的 `isChunkEndLeMax` / `isChunkEndGeMax` 统一调用 `SqlServerUtils.compare(obj1, obj2, splitColumn)`：当 `splitColumn.typeName()` 为 `uniqueidentifier` 时走 `SQLServerUUIDComparator`，其余走 `ObjectUtils.compare`（[SqlServerUtils.java:408-414](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L408-L414)）。单测见 [SQLServerUUIDComparatorTest.java:29-64](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SQLServerUUIDComparatorTest.java#L29-L64)。
- `uniqueidentifier` 经 source 模块的 `SqlServerTypeUtils` 映射为 `STRING`（JDBC 类型落 `CHAR/VARCHAR` 分支，见 6.3），不属于 BIGINT/INTEGER/DECIMAL，因此 **永远走不均匀切分**（每块一次 `TOP` 查询），但块边界与 `max` 的比较仍使用 SQL Server 的 GUID 字节序，避免 Java 字符串字典序与数据库排序不一致导致错判「是否到达末块」。
- 并发场景提示：`LsnOffset` / `SqlServerUtils.getLsnPosition` 在流阶段用 split 区间做 `isRecordBetween` 时，split key 值从 Debezium 记录中按 Flink `RowType` 提取（`SplitKeyUtils.getSplitKey`，[JdbcSourceFetchTaskContext.java:87-90](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L87-L90)）；对 `uniqueidentifier` 这类类型，快照切分（SQL Server 字节序）与 Java 侧区间判断（`SplitKeyUtils` 对 `String` 的字典序）不是同一套顺序，属于源码层面的潜在边界差异（静态推导，未在测试中覆盖）。

### 3.3 SqlServerScanFetchTask 与快照 SQL

`AbstractScanFetchTask.execute` 提供快照 split 的统一模板（[AbstractScanFetchTask.java:48-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L48-L116)）：

```text
[可选 preLowWatermark hook]
lowWatermark  = dialect.displayCurrentOffset(sourceConfig)     // SqlServer: currentLsn -> LsnOffset(max, max, null)
dispatch LOW(lowWatermark)
[可选 postLowWatermark hook]
executeDataSnapshot(context)                                   // SqlServerScanFetchTask
[可选 preHighWatermark hook]
highWatermark = skipSnapshotBackfill ? lowWatermark : dialect.displayCurrentOffset(sourceConfig)
dispatch HIGH(highWatermark)
[可选 postHighWatermark hook]
backfillSplit = StreamSplit(splitId, lowWatermark, highWatermark, [], tableSchemas, 0)
if (!backfillSplit.endingOffset.isAfter(backfillSplit.startingOffset)) {
    dispatch END(endingOffset)          // 无需回填
} else {
    executeBackfillTask(context, backfillSplit)
}
```

`SqlServerScanFetchTask.executeDataSnapshot`（[SqlServerScanFetchTask.java:65-93](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L65-L93)）构造并执行 `SqlServerSnapshotSplitReadTask`；若 result 不是 completed/skipped 则抛 `IllegalStateException("Read snapshot for SqlServer split %s fail")`。

`SqlServerSnapshotSplitReadTask`（[L143-334](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L143-L334)）是 Debezium `AbstractSnapshotChangeEventSource` 的精简实现：

- `getSnapshottingTask` 返回 `new SnapshottingTask(false, true)`：**只做数据快照、不做 schema 快照**——表结构已随 split 的 `tableSchemas` 下发（[L224-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L224-L228)）。
- `doExecute` 直接调用 `createDataEvents(ctx, snapshotSplit.getTableId())`，返回 `SnapshotResult.completed(ctx.offset)`（[L208-222](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L208-L222)）。
- 快照读取（[L243-313](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L243-L313)）：

```java
// SqlServerScanFetchTask.java:256-278（节选）
final String selectSql =
        buildSplitScanQuery(
                snapshotSplit.getTableId(),
                snapshotSplit.getSplitKeyType(),
                snapshotSplit.getSplitStart() == null,
                snapshotSplit.getSplitEnd() == null);
try (PreparedStatement selectStatement =
                readTableSplitDataStatement(
                        jdbcConnection,
                        selectSql,
                        snapshotSplit.getSplitStart() == null,
                        snapshotSplit.getSplitEnd() == null,
                        snapshotSplit.getSplitStart(),
                        snapshotSplit.getSplitEnd(),
                        snapshotSplit.getSplitKeyType().getFieldCount(),
                        connectorConfig.getQueryFetchSize());
        ResultSet rs = selectStatement.executeQuery()) {
    ColumnUtils.ColumnArray columnArray = ColumnUtils.toArray(rs, table);
    while (rs.next()) {
        final Object[] row = jdbcConnection.rowToArray(table, databaseSchema, rs, columnArray);
        eventDispatcher.dispatchSnapshotEvent(
                snapshotContext.partition,
                table.id(),
                getChangeRecordEmitter(snapshotContext, table.id(), row),
                snapshotReceiver);
    }
    ...
}
```

- 每条快照记录通过 `SnapshotChangeRecordEmitter` 发出（`Envelope.Operation.READ`），发出前更新 `snapshotContext.offset.event(tableId, clock.currentTime())`（[L315-320](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L315-L320)）；全部行读完后调用 `snapshotReceiver.completeSnapshot()`（[L235-241](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L235-L241)）。
- 与 Debezium 原生快照不同，这里**没有表锁 / 事务级一致性快照**：每条 SQL 是普通 JDBC 查询（`autoCommit=false` + fetchSize），因此快照期间源表的并发写入可能出现「同一批数据前后读到不同版本」，由 LOW/HIGH 水位 + 回填合并来兜底（第 4 节）。
- 快照 split 的 offset 上下文由 `LsnOffset.INITIAL_OFFSET` 经 `SqlServerOffsetContext.Loader` 加载（见 2.4）；`SnapshotSplitState.highWatermark` 初值为 `null`，在收到 HIGH 信号后写入。
- SQL 的 `?` 参数行号见 [L188-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L188-L228)；测试 `SqlServerScanFetchTaskTest` 覆盖快照扫描期间并发 UPDATE/INSERT/DELETE、多 split 回填、`datetime` 主键（`TIMESTAMP(3)` split key）等（[SqlServerScanFetchTaskTest.java:64-310](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTaskTest.java#L64-L310)）。

### 3.4 SqlServerStreamFetchTask 与有界读取

`SqlServerStreamFetchTask` 同时服务于**回填**（有界，LOW→HIGH）与**主变更流**（无界，`NO_STOPPING_OFFSET`）（[SqlServerStreamFetchTask.java:48-182](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerStreamFetchTask.java#L48-L182)）：

```java
// SqlServerStreamFetchTask.java:57-81（节选）
public void execute(Context context) throws Exception {
    SqlServerSourceFetchTaskContext sourceFetchContext = (SqlServerSourceFetchTaskContext) context;
    if (split.isSnapshotCompleted()) {
        sourceFetchContext.getOffsetContext().preSnapshotCompletion();
    }
    taskRunning = true;
    StreamSplitReadTask redoLogSplitReadTask = new StreamSplitReadTask(..., split);
    RedoLogSplitChangeEventSourceContext changeEventSourceContext = new RedoLogSplitChangeEventSourceContext();
    redoLogSplitReadTask.execute(changeEventSourceContext, sourceFetchContext.getPartition(),
            sourceFetchContext.getOffsetContext());
}
```

- `split.isSnapshotCompleted()` 只在**快照全部完成后的主 StreamSplit** 上为 `true`（`HybridSplitAssigner.createStreamSplit` 以 8 参构造，`isSnapshotCompleted=true`，[HybridSplitAssigner.java:341-349](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L341-L349)）。此时 `preSnapshotCompletion()` 把 offsetContext 标记为「快照已完成」，流式循环的 `shouldIncreaseFromLsn` 初值随之为 `true`——首个迭代先用 `fn_cdc_increment_lsn` 把 `fromLsn` 推到起点之后，避免重放恰好位于起点 LSN 的事件（见 3.5）。
- 回填 split 由 `AbstractScanFetchTask.createBackfillStreamSplit` 以 6 参构造（`isSnapshotCompleted=false`，[AbstractScanFetchTask.java:118-126](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L118-L126)），`shouldIncreaseFromLsn` 初值为 `false`，首个迭代从 LOW 的 commit LSN **闭区间**开始读。
- `StreamSplitReadTask extends SqlServerStreamingChangeEventSource`（拷贝版），只重写 `execute`（保存 `context` 供 `finished()` 使用）和 `afterHandleLsn`（[L102-170](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerStreamFetchTask.java#L102-L170)）：

```java
// SqlServerStreamFetchTask.java:132-159（节选）
@Override
public void afterHandleLsn(SqlServerPartition partition, Lsn toLsn) {
    if (isBoundedRead()) {
        LsnOffset currentLsnOffset = new LsnOffset(null, toLsn, null);   // 只有 commit_lsn
        Offset endingOffset = lsnSplit.getEndingOffset();
        if (currentLsnOffset.isAtOrAfter(endingOffset)) {
            watermarkDispatcher.dispatchWatermarkEvent(
                    partition.getSourcePartition(), lsnSplit, currentLsnOffset, WatermarkKind.END);
            ((SqlServerSnapshotSplitChangeEventSourceContext) context).finished();
        }
    }
}

private boolean isBoundedRead() {
    return !NO_STOPPING_OFFSET.equals(lsnSplit.getEndingOffset());
}
```

- **有界（回填）读取的终止条件**：`StreamSplitReadTask` 每一批 CDC 事件处理完后回调 `afterHandleLsn(partition, toLsn)`（调用点见 [SqlServerStreamingChangeEventSource.java:453-458](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L453-L458)）。`toLsn` 是这一批查询的上界（commit LSN）。当 `toLsn >= endingOffset`（`LsnOffset.compareTo` 只比较 `commit_lsn`，见 5.1）时：派发 `END` 水位信号并 `context.finished()` 让读取循环退出。因为结束判定发生在**本批事件派发之后**，所以 `commit_lsn == HIGH` 的事务事件**会被包含在回填结果里**。
- 回填为什么只抓当前表：`SqlServerScanFetchTask.createBackFillLsnSplitReadTask` 会编辑 Debezium 配置：`table.include.list` 设为当前 split 表的 `schema.table`（`new TableId(null, schema, table)`），并把 `heartbeat.interval` 设为 `0`（[SqlServerScanFetchTask.java:113-141](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L113-L141)）；注释说明否则可能找不到对应的 schema。回填的起始 offsetContext 由 `SqlServerOffsetContext.Loader` 从回填 split 的 `startingOffset`（LOW）加载（[L95-111](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L95-L111)）。
- 主 StreamSplit 的 `endingOffset` 是 `NO_STOPPING_OFFSET`（`LsnOffset.NO_STOPPING_OFFSET`，[LsnOffset.java:33-34](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnOffset.java#L33-L34)），`isBoundedRead()` 为 `false`，`afterHandleLsn` 什么也不做，循环持续到外部 `context.isRunning()` 变 `false`（`close()`/reader 关闭）。
- 快照模式下（`StartupMode.SNAPSHOT`，`snapshot.mode=initial_only`）`HybridSplitAssigner` 仍会创建 `stoppingOffset = maxOffset` 的主 StreamSplit，但 `SqlServerStreamingChangeEventSource.executeIteration` 开头遇到 `SnapshotMode.INITIAL_ONLY` 直接 `return false`（不读 CDC 表、也不回调 `afterHandleLsn`，见 3.5 与 2.2）。

### 3.5 SqlServerStreamingChangeEventSource（Debezium 1.9.8 拷贝与改动）

本仓库把 Debezium 1.9.8.Final 的 `io.debezium.connector.sqlserver.SqlServerStreamingChangeEventSource` 拷贝进 connector 源码，类注释说明了改动点（[SqlServerStreamingChangeEventSource.java:39-61](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L39-L61)）：

1. 新增可重写方法 `afterHandleLsn(SqlServerPartition, Lsn)`（[L672-675](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L672-L675)），供 Flink CDC 做有界读取终止（3.4）。
2. 提供 `execute(...)` 主循环（[L133-152](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L133-L152)）：`while (context.isRunning()) { boolean streamedEvents = executeIteration(...); if (!streamedEvents) metronome.pause(); }`，每 `pollInterval` 无变化时休眠一次。
3. 相对上游 1.9.8 还补了 **CDC 查询窗口失效（错误码 313）** 的快速失败与提示（[L65-72](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L65-L72)、[L510-559](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L510-L559)）。

`executeIteration` 的主要流程（[L154-470](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L154-L470)）：

```mermaid
flowchart TD
    A["executeIteration(partition, offsetContext)"] --> B{"snapshot.mode == INITIAL_ONLY ?"}
    B -- 是 --> Z["return false（不流式）"]
    B -- 否 --> C["取/建 SqlServerStreamingExecutionContext<br/>schemaChangeCheckpoints / tablesSlot /<br/>lastProcessedPosition / shouldIncreaseFromLsn=offsetContext.isSnapshotCompleted()"]
    C --> D["commitTransaction：read-only 副本或超过<br/>max(1min, 3*pollInterval) 时 commit 数据/元数据连接"]
    D --> E["toLsn = getToLsn(...)<br/>0 → getMaxTransactionLsn；否则第 N 个事务 LSN"]
    E --> F{"toLsn 不可用？"}
    F -- 是 --> Z2["warn：SQL Server Agent 未运行？return false"]
    F -- 否 --> G{"toLsn <= lastProcessed.commitLsn<br/>且 shouldIncreaseFromLsn ?"}
    G -- 是 --> Z3["无变更 return false"]
    G -- 否 --> H["fromLsn = shouldIncreaseFromLsn ? incrementLsn(lastProcessed.commitLsn)<br/>: lastProcessed.commitLsn；随后 shouldIncreaseFromLsn=true"]
    H --> I["migrate 所有已入队 schemaChangeCheckpoints"]
    I --> J{"getNewChangeTables(db, fromLsn, toLsn) 非空？"}
    J -- 是 --> K["getChangeTablesToQuery + 记录 startLsn 在 (from,to] 的 capture table<br/>到 schemaChangeCheckpoints"]
    J -- 否 --> L["tablesSlot 为空时初始化 getChangeTablesToQuery"]
    K --> M["getChangesForTables(fromLsn, toLsn)<br/>每表结果集按最小 LSN 归并"]
    L --> M
    M --> N["跳过 / 迁移 / 派发事件（见下文）"]
    N --> O["lastProcessedPosition = TxLogPosition(toLsn)<br/>dataConnection.rollback()<br/>afterHandleLsn(partition, toLsn)"]
    O --> P["return true"]
    M -- SQLException --> Q["processErrorFromChangeTableQuery：<br/>缺 function（capture 实例被删）→ 过滤该实例；<br/>313 → IllegalStateException 快速失败"]
    Q --> P
```

**关键步骤详解**：

1. **执行上下文**（[L168-189](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L168-L189)）：按 `SqlServerPartition` 缓存 `SqlServerStreamingExecutionContext`（Debezium 类，非本仓库拷贝），包含：
   - `schemaChangeCheckpoints`：`PriorityQueue<SqlServerChangeTable>`，按 `stopLsn` 排序；
   - `tablesSlot`：当前查询的 `SqlServerChangeTable[]`；
   - `lastProcessedPosition`：`TxLogPosition`；
   - `changesStoppedBeingMonotonic`（`AtomicBoolean(false)`）；
   - `shouldIncreaseFromLsn` 初值 = `offsetContext.isSnapshotCompleted()`（注释：只在快照完成后的首轮递增 LSN，否则重启时可能跳过未完整读取的事务）。
   首次创建时日志打印 `Last position recorded in offsets is {}[{}]`（change position + eventSerialNo）。
2. **提交事务**（[L472-482](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L472-L482)）：只读 Always On 副本每次迭代都 commit（snapshot 隔离下 CDC 元数据对长事务不可见）；读写库按 `max(1min, 3*pollInterval)` 周期 commit 以控制 TempDB 体积。
3. **计算 `toLsn` / `fromLsn`**：
   - `getToLsn`（[L650-670](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L650-L670)）：`maxTransactionsPerIteration == 0`（默认 0）→ `getMaxTransactionLsn(db)`；否则从 `lsn_time_mapping` 取第 N 个事务的 LSN（见 3.1）。
   - `fromLsn`（[L230-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L230-L236)）：`shouldIncreaseFromLsn && commitLsn.isAvailable()` 时 `dataConnection.incrementLsn(db, commitLsn)`（`sys.fn_cdc_increment_lsn`），否则直接用上次处理位置；随后把 `shouldIncreaseFromLsn` 置 `true`。
   - `fn_cdc_get_all_changes_*` 的读取区间是**闭区间**，所以「上界相等时无变更」用 `toLsn <= lastProcessed.commitLsn` 判断（[L221-226](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L221-L226)）；而下界必须 `incrementLsn` 才能避免重复读取上一批的最后一个 LSN。
4. **Schema 变更检查点**：迭代开头先把已入队的 `schemaChangeCheckpoints` 逐个 `migrateTable`（[L238-240](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L238-L240)）；然后 `dataConnection.getNewChangeTables(db, fromLsn, toLsn)` 发现 `start_lsn BETWEEN fromLsn AND toLsn` 的新变更表（新 capture 实例），调用 `getChangeTablesToQuery` 重新组装 `tablesSlot`，并把 `startLsn` 落在本次区间内（`isBetween(fromLsn, toLsn)`）的表加入 `schemaChangeCheckpoints`（[L241-251](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L241-L251)）。
   - `getChangeTablesToQuery`（[L561-644](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L561-L644)）：先用 `tableFilters.dataCollectionFilter()` 过滤有 CDC 的表，再按源表分组：
     - 同一张表有两个 capture 实例（schema 变更后）时，按 `startLsn` 小的作为 `currentTable`、大的作为 `futureTable`；`currentTable.setStopLsn(futureTable.getStartLsn())`；future 的 `sourceTable` 从 `dataConnection.getTableSchemaFromTable` 读取；两者都加入 `tables`（即一段重叠期同时查新旧变更表）。
     - 对 `schema.tableFor(tableId) == null` 的新表：`offsetContext.event(tableId, Instant.now())`，并通过 `SqlServerSchemaChangeEventEmitter` 派发 `SchemaChangeEventType.CREATE`（[L615-634](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L615-L634)）。
     - `currentTable.setSourceTable(schema.tableFor(tableId))`（列重命名等场景先挂旧 schema，迁移时再修正，[L636-640](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L636-L640)）。
   - `migrateTable`（[L484-508](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L484-L508)）：从队列取一个检查点，`metadataConnection.getTableSchemaFromTable` 查新 schema；与旧 schema 相等则日志 `Migration skipped, no table schema changes detected.` 并返回；否则派发 `ALTER` 类型的 schema 变更事件并 `newTable.setSourceTable(tableSchema)`。
5. **查询并归并多表变更**（[L255-452](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L255-L452)）：`dataConnection.getChangesForTables(db, tablesSlot, fromLsn, toLsn, resultSets -> {...})` 为每个变更表拿到一个按 `__$start_lsn, __$seqval, __$operation` 排序的结果集，包装成 `SqlServerChangeTablePointer[]`。循环每轮挑**当前 LSN 最小**的指针，处理前依次做这些过滤：
   - LSN 为 NULL（异常数据）→ error 日志并 `next()` 跳过（[L294-304](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L294-L304)）；
   - 新事务到来时重置 `changesStoppedBeingMonotonic`；若出现「当前位置小于上一位置」的乱序则把 `changesStoppedBeingMonotonic` 置 `true` 以禁用后续的跳过逻辑（[L306-320](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L306-L320)）；
   - `!changesStoppedBeingMonotonic && position < lastProcessedPositionOnStart` → 跳过（[L324-335](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L324-L335)）；
   - 同位置且 `eventSerialNoInInitialTx <= lastProcessedEventSerialNoOnStart` → 跳过并自增序号（重启后不重复发出已处理事件，[L338-354](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L338-L354)）；
   - 变更表 `stopLsn` 有效且 `stopLsn <= 当前 commitLsn` → 跳过（旧 capture 实例已到终点，[L355-373](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L355-L373)）；
   - `schemaChangeCheckpoints` 队首的 `startLsn <= 当前 commitLsn` → 触发 `migrateTable`（[L378-392](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L378-L392)）；
   - **UPDATE 成对处理**：`__$operation = 3`（OP_UPDATE_BEFORE）之后必跟 `4`（OP_UPDATE_AFTER），两者合并为一条 UPDATE 记录（`eventCount = 2`），否则抛 `IllegalStateException`（[L400-426](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L400-L426)）；
   - `offsetContext.setChangePosition(changePosition, eventCount)` 更新 `change_lsn` / `commit_lsn` / `event_serial_no`；`offsetContext.event(tableId, timestamp)`；`dispatcher.dispatchDataChangeEvent(partition, tableId, new SqlServerChangeRecordEmitter(...))`（[L428-450](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L428-L450)）。
6. **收尾**：`setLastProcessedPosition(TxLogPosition.valueOf(toLsn))`；`dataConnection.rollback()`（注释：终止事务，否则无法为表关闭 CDC）；`afterHandleLsn(partition, toLsn)`（[L453-458](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L453-L458)）；`catch (Exception e) { errorHandler.setProducerThrowable(e); }`（[L465-467](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L465-L467)）。

**错误处理**（`processErrorFromChangeTableQuery`，[L510-535](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L510-L535)）：

- 匹配 `Invalid object name '(.*)\.cdc.fn_cdc_get_all_changes_(.*)'\.`（[L71-72](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L71-L72)）且库名一致 → 该 capture 实例已被删除（表被 drop/重命名/禁用 CDC），日志 `Table is no longer captured with capture instance {}` 并把它从 `tablesSlot` 中过滤掉。
- SQL Server 错误码 **313**（`INVALID_CDC_LSN_RANGE_ERROR_CODE`，注释：Msg 313 对 CDC 表值函数通常意味着请求的 LSN 区间已落后于清理窗口）→ 抛 `IllegalStateException`，消息包含库名、当前 offset、受影响的 capture 实例列表、以及处置建议（重新做快照或手工把位点推进到 `sys.fn_cdc_get_min_lsn('<capture_instance>')`）（[L537-559](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L537-L559)）。单测 [SqlServerStreamingChangeEventSourceTest.java:18-45](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSourceTest.java#L17-L38)。
- 其余 SQLException 原样抛出，由外层 `errorHandler.setProducerThrowable` 触发作业失败。

---

## 4. Watermark Signal 算法：快照与 CDC 一致性

> 本节聚焦 SQL Server 的实例化方式；算法的通用框架（信号事件协议、队列、split 生命周期）与 PostgreSQL / Oracle 文档中的对应章节同源，可交叉参考 [flink-cdc-postgresql-cdc.md](/posts/flink-cdc/flink-cdc-postgresql/) 3.4 节与 [flink-cdc-oracle-cdc.md](/posts/flink-cdc/flink-cdc-oracle/) 4.3 节。

### 4.1 问题背景与核心思想

并行快照按 chunk 切割表，各 split 在不同 subtask、不同时间点读取，期间源表仍在持续写入。为了在「不吃表锁」的前提下给出可重复的一致性视图，Flink CDC 把**变更流本身当作快照的修正来源**：

- 每个快照 split 在执行前后各记录一次当前位点：**LOW（低水位）**与 **HIGH（高水位）**；SQL Server 中它们都是 `getMaxTransactionLsn` 返回的**当前最大事务 LSN**（`change_lsn = commit_lsn = maxLsn`，[SqlServerUtils.java:177-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L177-L185)）。
- 快照扫描完成后再对 `(LOW, HIGH]` 区间做一次**有界 CDC 回填**（回填读取实为 `[LOW, HIGH]` 闭区间，因为 CDC 查询函数两端都是闭的，[SqlServerStreamFetchTask.java:132-155](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerStreamFetchTask.java#L132-L155)），按主键把快照 buffer 里的行「改写」为最终状态（INSERT/UPDATE 覆盖、DELETE 删除）。
- 全部快照 split 完成后，开始**全局主变更流**（从所有 split HIGH 的最小值起，首个迭代 `incrementLsn` 跳过该 LSN 本身），并按每个 split 自己的 HIGH 过滤「已由快照/回填保证」的时间段：`position.isAfter(splitHighWatermark)` 才下发。
- 水位信号（LOW / HIGH / END）与数据事件走同一条 Debezium `ChangeEventQueue`，因此它们的相对顺序就是生产者写入的顺序，不需要额外的同步机制。

### 4.2 信号事件与队列机制

信号事件由 base 的 `WatermarkEvent` 构造（[WatermarkEvent.java:32-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L32-L116)）：

| 组成部分 | 内容 | 行号 |
| --- | --- | --- |
| 常量 | `WATERMARK_SIGNAL = "_split_watermark_signal_"`、`SPLIT_ID_KEY = "split_id"`、`WATERMARK_KIND = "watermark_kind"` | [L34-36](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L34-L36) |
| key schema | struct `(split_id STRING, _split_watermark_signal_ BOOLEAN=true)` | [L44-49](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L44-L49)、[L103-108](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L103-L108) |
| value schema | struct `(split_id STRING, watermark_kind STRING)`，名称固定为 `io.debezium.connector.flink.cdc.embedded.watermark.value` | [L51-56](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L51-L56)、[L110-115](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L110-L115) |
| sourceOffset | 直接使用水位 `Offset.getOffset()`，对 SQL Server 即 `LsnOffset` 的 map（`change_lsn` / `commit_lsn`，`event_serial_no` 不在水位里） | [L58-72](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L58-L72)、[LsnOffset.java:36-50](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnOffset.java#L36-L50) |
| 判定 | `isWatermarkEvent` / `isLowWatermarkEvent` / `isHighWatermarkEvent` / `isEndWatermarkEvent` 通过 value schema 名称 + `watermark_kind` 判定 | [L74-101](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L74-L101) |

`WatermarkKind` 枚举只有 `LOW / HIGH / END` 三种（[WatermarkKind.java:21-24](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkKind.java#L21-L24)）。

派发入口是 `JdbcSourceEventDispatcher.dispatchWatermarkEvent`（[JdbcSourceEventDispatcher.java:243-255](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L243-L255)）：

```java
// JdbcSourceEventDispatcher.java:244-255（节选）
public void dispatchWatermarkEvent(
        Map<String, ?> sourcePartition,
        SourceSplitBase sourceSplit,
        Offset watermark,
        WatermarkKind watermarkKind)
        throws InterruptedException {
    SourceRecord sourceRecord =
            WatermarkEvent.create(
                    sourcePartition, topic, sourceSplit.splitId(), watermarkKind, watermark);
    queue.enqueue(new DataChangeEvent(sourceRecord));
}
```

SQL Server 的 `SqlServerSourceFetchTaskContext` 把 `dispatcher`（`JdbcSourceEventDispatcher`）同时当作 `WatermarkDispatcher` 返回（[SqlServerSourceFetchTaskContext.java:237-240](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L237-L240)）。每个 FetchTask 上下文持有**一条** `ChangeEventQueue<DataChangeEvent>`（`max.queue.size` / `max.queue.size.in.bytes` 等来自 Debezium 配置，[L135-148](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L135-L148)）；快照任务和回填任务都把事件写入这条队列，由 `IncrementalSourceScanFetcher.pollSplitRecords` 顺序消费，因此队列里记录的顺序天然是：

```text
回填 split（有回填时）: [LOW] [snapshot data events...] [HIGH] [cdc change events...] [END]
回填被跳过时           : [LOW] [snapshot data events...] [HIGH] [END]
主 stream split        : [cdc change events...]（无 END，除非 snapshot-only 且正常读到终点）
```

信号事件的 offset 在消费侧由 `offsetFactory.newOffset(map)` 还原：`IncrementalSourceRecordEmitter.getWatermark` 取 watermark 记录的 `sourceOffset`，转成字符串 map 后交给 `LsnFactory.newOffset(Map<String, String>)`（[IncrementalSourceRecordEmitter.java:146-161](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L146-L161)、[LsnFactory.java:59-68](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L59-L68)）。LOW/HIGH 水位的 map 里 `change_lsn`、`commit_lsn` 都存在（都等于当次 `maxLsn`）；END 水位是 `new LsnOffset(null, toLsn, null)`，只有 `commit_lsn`。`LsnFactory.newOffset` 对缺失键返回 `Lsn.NULL`，还原出的 `LsnOffset` 与原值等价（水位比较只看 `commit_lsn`，见 5.1）。

```mermaid
sequenceDiagram
    autonumber
    participant R as IncrementalSourceReader<br/>(subtask N)
    participant S as SqlServerScanFetchTask<br/>(AbstractScanFetchTask 模板)
    participant D as SqlServerDialect / SqlServerUtils
    participant Q as ChangeEventQueue
    participant B as 回填 StreamSplitReadTask<br/>(SqlServerStreamFetchTask)
    participant F as IncrementalSourceScanFetcher
    participant E as IncrementalSourceRecordEmitter
    participant C as Enumerator / HybridSplitAssigner

    R->>S: execute(snapshotSplit)
    S->>D: displayCurrentOffset() —— LOW
    D-->>S: LsnOffset(maxLsn, maxLsn, null)
    S->>Q: enqueue LOW(LOW)
    S->>S: executeDataSnapshot()（JDBC 扫描，dispatchSnapshotEvent）
    S->>Q: enqueue snapshot records
    S->>D: displayCurrentOffset() —— HIGH（skip backfill 时取 LOW）
    D-->>S: LsnOffset(maxLsn2, maxLsn2, null)
    S->>Q: enqueue HIGH(HIGH)
    alt HIGH > LOW（按 commit_lsn 比较）
        S->>B: executeBackfillTask(StreamSplit[LOW, HIGH])
        B->>Q: enqueue CDC change events [LOW, HIGH]
        B->>Q: enqueue END(toLsn >= HIGH 时)
    else HIGH == LOW 或 skip backfill
        S->>Q: enqueue END(HIGH)
    end
    F->>Q: poll batches
    F->>E: emitRecord([LOW, merged snapshot, HIGH])（pollWithBuffer）
    E->>E: HIGH 且为 SnapshotSplitState → setHighWatermark(HIGH)
    E-->>R: 输出快照记录
    R->>C: FinishedSnapshotSplitsReportEvent(splitId → HIGH)
    C->>C: onFinishedSplits → 全部完成后 createStreamSplit(min(HIGH)..NO_STOPPING)
    R->>R: 读取主 StreamSplit（isSnapshotCompleted=true）
```

### 4.3 快照 split 的完整生命周期

以单个快照 split `S` 为例，把 4.2 的时序拆成状态与代码层面的步骤：

1. **分配**：`IncrementalSourceEnumerator` 把 `SnapshotSplit` 分配给某个 reader 的 `IncrementalSourceSplitReader`（`SnapshotSplitState` 初始 `highWatermark = null`，[SnapshotSplitState.java:25-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java#L25-L41)）。
2. **LOW**：`AbstractScanFetchTask.execute` 在扫描**之前**调用 `dialect.displayCurrentOffset(sourceConfig)`（[AbstractScanFetchTask.java:57-65](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L57-L65)）。SQL Server 实现：`SqlServerDialect.displayCurrentOffset` → `SqlServerUtils.currentLsn` → `connection.getMaxTransactionLsn(connection.database())` → `new LsnOffset(maxLsn, maxLsn, null)`（[SqlServerDialect.java:68-75](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L68-L75)、[SqlServerUtils.java:177-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L177-L185)）。
3. **快照扫描**：`executeDataSnapshot` → `SqlServerSnapshotSplitReadTask.execute`，事件逐条 `dispatchSnapshotEvent` 进队列，最后 `completeSnapshot()`（3.3）。
4. **HIGH**：扫描**返回之后**再次 `displayCurrentOffset`，`skipSnapshotBackfill=true` 时直接复用 LOW（[AbstractScanFetchTask.java:73-91](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L73-L91)）。
5. **有界回填**：`createBackfillStreamSplit(low, high)` 构造 `StreamSplit(splitId, LOW, HIGH, [], tableSchemas, 0)`（6 参构造，`isSnapshotCompleted=false`，[AbstractScanFetchTask.java:118-126](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L118-L126)）；若 `endingOffset.isAfter(startingOffset)` 为假（LOW 与 HIGH 的 commit_lsn 相等，或 skip backfill），直接派发 `END` 不走回填（[L96-113](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L96-L113)）；否则执行 `SqlServerScanFetchTask.executeBackfillTask`（3.4），回填任务在 `afterHandleLsn` 判定到 `toLsn >= HIGH` 时派发 `END` 并停止。
6. **合并输出**：`IncrementalSourceScanFetcher.pollWithBuffer` 把队列内容拼成 `[LOW, normalized snapshot records, HIGH]` 一次性交给 emitter（[IncrementalSourceScanFetcher.java:146-201](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L146-L201)），合并细节见 4.4。
7. **状态推进**：emitter 处理 `HIGH` 时如果是快照 split 状态则 `setHighWatermark(watermark)`（[IncrementalSourceRecordEmitter.java:97-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L97-L103)）；`LOW` 不写入状态。
8. **上报完成**：reader 在 split 读完后调用 `reportFinishedSnapshotSplitsIfNeed()`，把 `finishedUnackedSplits` 里的每个 split 的 `splitId → highWatermark` 以 `FinishedSnapshotSplitsReportEvent` 发给 coordinator（[IncrementalSourceReader.java:527-541](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L527-L541)）；coordinator 在 `handleSourceEvent` 中调用 `splitAssigner.onFinishedSplits(finishedOffsets)` 并回 `FinishedSnapshotSplitsAckEvent`（[IncrementalSourceEnumerator.java:170-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L170-L185)）。
9. **生成主 StreamSplit**：所有快照 split 完成后（assigner 状态 `INITIAL_ASSIGNING_FINISHED`），`HybridSplitAssigner.createStreamSplit`（[HybridSplitAssigner.java:296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350)）：
   - 遍历已完成 split 的 `splitFinishedOffsets`，求 `minOffset` 与 `maxOffset`（按 `LsnOffset.compareTo` 即 commit_lsn）；
   - 生成 `FinishedSnapshotSplitInfo(tableId, splitId, splitStart, splitEnd, highWatermark)` 列表；
   - `stoppingOffset`：普通模式 `NO_STOPPING_OFFSET`；snapshot-only 模式 `maxOffset`（[L330-336](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L330-L336)）；
   - 以 `startingOffset = minOffset`、`isSuspended=false`、`isSnapshotCompleted=true` 构造全局 `stream-split`（[L341-349](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L341-L349)）；finished split 元数据过大时按 `chunk-meta.group.size` 分组传输。
10. **主变更流**：某个 reader 拿到 `stream-split`（同一时刻只有一个，`streamSplitTaskId` 由 `StreamSplitAssignedEvent` 记录），`SqlServerStreamFetchTask` 因 `isSnapshotCompleted=true` 先 `preSnapshotCompletion()`，首个迭代 `fromLsn = incrementLsn(minOffset.commitLsn)`，之后持续流式读取（3.5）。

### 4.4 回填合并与 SQL Server 特有处理

**回填任务配置**（[SqlServerScanFetchTask.java:113-141](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L113-L141)）：

```java
// SqlServerScanFetchTask.java:117-140（节选）
Configuration dezConf =
        context.getDbzConnectorConfig()
                .getConfig()
                .edit()
                // table.include.list is schema.table format
                .with("table.include.list",
                        new TableId(null, snapshotSplit.getTableId().schema(),
                                snapshotSplit.getTableId().table()))
                // Disable heartbeat event in snapshot split fetcher
                .with(Heartbeat.HEARTBEAT_INTERVAL, 0)
                .build();
return new SqlServerStreamFetchTask.StreamSplitReadTask(
        new SqlServerConnectorConfig(dezConf), context.getConnection(),
        context.getMetaDataConnection(), context.getEventDispatcher(),
        context.getWaterMarkDispatcher(), context.getErrorHandler(),
        context.getDatabaseSchema(), backfillBinlogSplit);
```

- 回填只抓当前 split 的表、关闭 heartbeat：避免在多表并行快照时把别的表事件混进本 split 的队列，也避免「找不到对应 schema」。
- 回填任务的 offsetContext 从 `backfillStreamSplit.getStartingOffset()`（即 LOW 的 `LsnOffset` map）加载（[L95-111](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L95-L111)）。
- 回填范围是 **`[LOW.commit_lsn, HIGH.commit_lsn]` 闭区间**：首迭代 `fromLsn = LOW.commit_lsn`（`shouldIncreaseFromLsn=false`），结束判定在每批事件派发之后（`afterHandleLsn`），因此 `commit_lsn == HIGH` 的事件也包含在回填里。

**合并逻辑**（base `IncrementalSourceScanFetcher.pollWithBuffer`，[IncrementalSourceScanFetcher.java:146-201](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L146-L201)）：

```text
输入（队列）: [LOW] [snapshot events...] [HIGH] [cdc change events (LOW, HIGH] ...] [END]
处理:
  - 第一条必须是 LOW（assertLowWatermark）
  - HIGH 之前到达的记录（快照记录）: outputBuffer.put((Struct) record.key(), record)
  - 遇到 HIGH: reachChangeLogStart = true
  - HIGH 之后的记录（回填变更）:
      若 isChangeRecordInChunkRange(record)  → taskContext.rewriteOutputBuffer(outputBuffer, record)
  - 遇到 END: 结束循环
输出: [LOW] + formatMessageTimestamp(outputBuffer.values()) + [HIGH]
```

- `isChangeRecordInChunkRange`（[L264-277](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L264-L277)）要求：是数据变更记录、记录的表与当前 split 表相同、且 `taskContext.isRecordBetween(record, splitStart, splitEnd)`。
- `rewriteOutputBuffer`（[JdbcSourceFetchTaskContext.java:92-130](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L92-L130)）：以 Debezium 记录 key（`Struct`）为键：

| 回填事件 | 对 outputBuffer 的影响 |
| --- | --- |
| `CREATE` / `UPDATE` | 用 `envelope.read(after, source, fetchTs)` 生成 READ 记录覆盖 `outputBuffer.put(key, record)` |
| `DELETE` | `outputBuffer.remove(key)` |
| `READ` | 抛 `IllegalStateException`（不应出现） |

- `formatMessageTimestamp`（[L132-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L132-L160)）把合并结果统一改写为 READ 信封，并把 `source.ts_ms` 置为 `0`（因此 SQL Server 快照/回填记录的 `op_ts` 元数据恒为 0，与官方文档一致），信封时间戳保留原 `ts_ms` 作为 fetch 时间。
- `skipSnapshotBackfill=true` 时：`AbstractScanFetchTask` 把 HIGH 设为 LOW → 不启动回填，直接派发 `END`（[AbstractScanFetchTask.java:83-113](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L83-L113)）；scan fetcher 走 `pollWithoutBuffer`，直接把 `[LOW, snapshot, HIGH]` 输出（[IncrementalSourceScanFetcher.java:119-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L119-L144)）；主变更流 `shouldEmit` 中 `isBackfillSkipped=true` 时直接放行所有变更事件（[IncrementalSourceStreamFetcher.java:198-202](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L198-L202)）。语义退化为 at-least-once，快照窗口内的事件会在流阶段重放。

**SQL Server 特有处理与注意点**：

1. **区间闭开差异**：回填读取是 `[LOW, HIGH]` 闭区间（CDC 函数两端闭 + 结束判定在事件派发之后），与大多数 docs/notes 里「回填 (LOW, HIGH]」的表述相比多了 `commit_lsn == LOW` 的事务；由于回填同样按 key 覆盖 buffer，包含 LOW 本身不会造成错误结果，只是可能多一次覆盖。
2. **`SqlServerUtils.getSplitColumn` 的主键约束**：回填合并里 `isChangeRecordInChunkRange → isRecordBetween`（base 默认实现）→ `getSplitKey(record)` → `getSplitType(table)` → `SqlServerUtils.getSplitColumn(table, chunkKeyColumn)`（[JdbcSourceFetchTaskContext.java:76-90](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L76-L90)、[SqlServerSourceFetchTaskContext.java:211-215](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L211-L215)）。该方法在「表无主键」或「`chunk.key-column` 不在主键列中」时抛 `ValidationException`（[SqlServerUtils.java:126-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L126-L154)）。SQL Server 没有像 Oracle 那样把 `supportsSplitKeyOptimization()` 重写为 `false` 并自定义 `isRecordBetween`（对比 [OracleSourceFetchTaskContext.java:233-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L233-L236)），因此：
   - **有主键且 chunk key 是主键列（默认或复合主键中的某列，如测试 `evenly_shopping_cart` 的 `product_kind` / `product_no`）**：一切正常，测试覆盖 `testCompositePkTableSplitsUnevenlyWithChunkKeyColumn`、`testCompositePkTableSplitsEvenlyWithChunkKeyColumn`（[SqlServerConnectorITCase.java:571-588](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerConnectorITCase.java#L572-L586)）。
   - **无主键表 + `chunk.key-column`**（官方文档称 3.4.0 起支持，[sqlserver-cdc.md:463-472](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L463-L472)）：切分器（`JdbcChunkUtils.getSplitColumn`）可以切；但只要快照窗口内在 `[LOW, HIGH]` 之间有该表的 DML 进入回填合并，`isRecordBetween → getSplitColumn` 就会抛 `ValidationException`（静态推导）。源码中名为 `testTableWithChunkColumnOfNoPrimaryKey` 的用例实际使用的是**有主键表** `dbo.customers`（`id INTEGER NOT NULL PRIMARY KEY`，[customer.sql:34-39](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/resources/ddl/customer.sql#L31-L36)），chunk key 设为非主键但非空的 `name` 列，且全程没有快照窗口内 DML（[SqlServerSourceITCase.java:312-327](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceITCase.java#L312-L326)），因此它并没有覆盖「无主键表在回填/流过滤路径」的行为（与 Oracle 文档中对 `testTableWithChunkColumnOfNoPrimaryKey` 的提醒同类）。
   - **非主键 chunk key + 有主键表**：官方 SQL 文档有专门 Warning（同一行在相邻 split 间移动导致两条不同版本，[sqlserver-cdc.md:474-496](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L474-L496)）；从源码看，这类配置在快照窗口内有 DML 时同样会在回填合并 / `shouldEmit` 里触发 `ValidationException`（因为 `getSplitColumn` 要求 chunk key 属于主键）。
3. **CDC 捕获延迟**：回填只查询到 HIGH 为止的变更表内容；由于 SQL Server 捕获进程异步写变更表，「已提交但尚未写入变更表」的事务可能不在回填结果中。启用回填的两个用例 `testEnableBackfillWithDMLPreHighWaterMark` / `testEnableBackfillWithDMLPostLowWaterMark` 因此被 `@Disabled("Disable enable backfill test until FLINK-34833 is resolved")`（[SqlServerSourceITCase.java:156-166](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceITCase.java#L158-L166)、[L195-206](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceITCase.java#L198-L206)）；跳回填的两个用例保持启用并明确断言了重复事件（如 `+I[15213, ...]` 出现两次，见 4.6）。
4. **`Keyless/non-PK chunk key` 下 `outputBuffer` 以 key 匹配**：`outputBuffer` 的键是 Debezium 记录 key（主键列 `Struct`）。无主键表若 key 为 null，`put(null, ...)` / `remove(null)` 也无法按行匹配——与 `getSplitColumn` 的约束相互印证，说明当前实现实际上依赖主键。

### 4.5 增量过滤：shouldEmit

主变更流的过滤在 base `IncrementalSourceStreamFetcher.pollSplitRecords → shouldEmit`（[IncrementalSourceStreamFetcher.java:190-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L228)）：

```java
// IncrementalSourceStreamFetcher.java:190-228（节选）
protected boolean shouldEmit(SourceRecord sourceRecord) {
    if (taskContext.isDataChangeRecord(sourceRecord)) {
        TableId tableId = taskContext.getTableId(sourceRecord);
        Offset position = taskContext.getStreamOffset(sourceRecord);   // SqlServer: LsnOffset(change_lsn, commit_lsn, null)
        if (hasEnterPureStreamPhase(tableId, position)) {
            return true;
        }
        if (finishedSplitsInfo.containsKey(tableId)) {
            if (isBackfillSkipped) {
                return true;
            }
            List<FinishedSnapshotSplitInfo> tableSplits = finishedSplitsInfo.get(tableId);
            if (supportsSplitKeyOptimization) {                             // SqlServer 继承默认值 true
                Object[] splitKey = taskContext.getSplitKey(sourceRecord);  // → getSplitType → SqlServerUtils.getSplitColumn
                FinishedSnapshotSplitInfo matchedSplit =
                        SplitKeyUtils.findSplitByKeyBinary(tableSplits, splitKey);
                return matchedSplit != null
                        && position.isAfter(matchedSplit.getHighWatermark());
            } else {
                // isRecordBetween + position.isAfter(splitInfo.getHighWatermark())
                ...
            }
        }
        return false;
    }
    // schema change event 与 signal event 总是放行
    return true;
}
```

- `taskContext.getStreamOffset(record)` 对 SQL Server 是 `SqlServerUtils.getLsn(record)`：`LsnOffset(change_lsn, commit_lsn, null)`（无 event_serial_no，[SqlServerSourceFetchTaskContext.java:201-204](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L201-L204)、[SqlServerUtils.java:162-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L162-L175)）。`position.isAfter(highWatermark)` 调用 `LsnOffset.compareTo`，只比较 `commit_lsn`（5.1）。
- `hasEnterPureStreamPhase(tableId, position)`（[L230-250](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L230-L250)）：
  1. 已在 `pureStreamPhaseTables` 缓存 → `true`；
  2. `maxSplitHighWatermarkMap`（该表所有 split HIGH 的最大值，`configureFilter` 构建，[L252-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L252-L285)）存在且 `position.isAtOrAfter(max)` → 加入缓存并 `true`（**表级纯流阶段**，不再做 split 级过滤）；
  3. 未开启 `scan.newly-added-table.enabled` 时，`maxSplitHighWatermarkMap` 里没有该表且被表过滤器包含 → `true`（未参与快照的新增/分片表直接流式输出）；
  4. 否则 `false`（开启 newly-added-table 时，新表事件要先等表发现/快照流程）。
- SQL Server 没有重写 `supportsSplitKeyOptimization()`，沿用 `JdbcSourceFetchTaskContext` 的默认实现 `true`（[JdbcSourceFetchTaskContext.java:81-84](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L81-L84)），因此走 **split key 二分查找** 分支：`taskContext.getSplitKey(sourceRecord)` → `getSplitType(table)` → `SqlServerUtils.getSplitColumn`（同 4.4 的主键约束）；`SplitKeyUtils.findSplitByKeyBinary` 在按 `splitStart` 排序的 `FinishedSnapshotSplitInfo` 列表中找包含该 key 的 split，再要求 `position.isAfter(split.highWatermark)`。
- 对于**未参与过滤**的记录：
  - schema change 事件（`isDataChangeRecord == false`）一律返回 `true`，保证 schema 事件进入 Flink 状态并下发；
  - 水位信号也返回 `true`（emitter 需要看到 HIGH 以更新 `SnapshotSplitState`）。
- 注意：`shouldEmit` 返回 `false` 的事件只是**不交给下游 emitter**，不会推进 `StreamSplitState.startingOffset`（offset 在 emitter 的 `processElement → updateStreamSplitState` 里更新，[IncrementalSourceRecordEmitter.java:139-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L139-L144)），所以被过滤的事件在 checkpoint 中不会被记为已读，重启后会被重新读取并再次过滤或放行。

### 4.6 完整示例：快照期间的并发 UPDATE

以下为**静态推演**（假设 SQL Server 捕获进程已把 HIGH 之前提交的事务写入变更表）。表 `dbo.t(id INT PRIMARY KEY, v VARCHAR(10))`，单个快照 split 覆盖全表；LSN 使用 `xxx:yyy:zzz` 形式（`Lsn.toString()` 格式）。

```text
时间线（LSN 为 commit LSN，L1 < L2 < L3）
────────────────────────────────────────────────────────────────────────────────
T0  初始数据: id=1,'A';  id=2,'B'                     已提交，lsn_time_mapping 最大 = L1
    │
T1  Reader 执行 split 的 FetchTask:
      LOW  = currentLsn() = LsnOffset(L1, L1, null)   → 入队 LOW(L1)
      开始 JDBC 快照扫描 SELECT * FROM [dbo].[t] WHERE ...
    │
T2  事务 Tx2: UPDATE dbo.t SET v='A2' WHERE id=1     提交，commit LSN = L2
    │
T3  快照扫描读到 id=1,'A2'（取决于扫描语句执行时刻）与 id=2,'B'
       → 入队 snapshot(id=1,'A2'), snapshot(id=2,'B')；completeSnapshot()
    │
T4  HIGH = currentLsn() = LsnOffset(L3, L3, null)     → 入队 HIGH(L3)
    │
T5  回填有界流 StreamSplit(LOW=L1, HIGH=L3):
      首迭代 shouldIncreaseFromLsn=false → fromLsn=L1
      fn_cdc_get_all_changes_<instance>(L1, L3, 'all update old')
        → 读到 Tx2: UPDATE before(id=1,'A') + after(id=1,'A2')
      回填任务内部 offsetContext 推进（不写 Flink 状态）、变更事件入队；toLsn=L3
      afterHandleLsn: new LsnOffset(null, L3, null).isAtOrAfter(HIGH=L3) → 入队 END
    │
T6  ScanFetcher pollWithBuffer 合并:
      outputBuffer: key{id=1} → snapshot(id=1,'A2') 被回填 UPDATE 覆盖为 after 最新值 'A2'
                    key{id=2} → snapshot(id=2,'B')
      输出: [LOW(L1), READ(id=1,'A2'), READ(id=2,'B'), HIGH(L3)]
    │
T7  Emitter:
      LOW  → 忽略
      READ → 下发
      HIGH → SnapshotSplitState.setHighWatermark(LsnOffset(L3,L3,null))
    │
T8  reader 上报 finished split (split → HIGH)。全部完成后生成主 StreamSplit:
      start = min(HIGH) = L3, isSnapshotCompleted=true
      首个迭代 shouldIncreaseFromLsn=true → fromLsn = fn_cdc_increment_lsn(L3)
      此后读取的变更 commit LSN 均 > L3；shouldEmit:
        若某 split 的 HIGH 为 L3 且该行在 split 区间内：position.isAfter(L3) 恒为真
        若 position < 表级 max(HIGH)：仍按 split key 二分匹配具体 split 的 HIGH
────────────────────────────────────────────────────────────────────────────────
```

其他变更类型在同一机制下的结果：

| 快照窗口内的变更 | 快照扫描是否读到 | 回填事件（key 在 split 区间内） | 最终输出 |
| --- | --- | --- | --- |
| `UPDATE id=1 'A'→'A2'` | 读到 `'A2'` | UPDATE after `'A2'` | 覆盖为 key{id=1} → `'A2'`（一条 READ） |
| `UPDATE id=1 'A'→'A2'` | 读到旧值 `'A'` | UPDATE after `'A2'` | 覆盖为 `'A2'` |
| `INSERT id=3` | 读到该行 | CREATE after | 覆盖为 key{id=3} 的 READ |
| `INSERT id=3` | 未读到 | CREATE after | `put(key{id=3})`，补进 buffer |
| `DELETE id=2` | 读到该行 | DELETE | `remove(key{id=2})`，下游看不到该行 |
| `DELETE id=2` | 未读到 | DELETE | `remove` 不存在的 key，无副作用 |

对照测试：

- `testSkipBackfillWithDMLPostLowWaterMark`（[SqlServerSourceITCase.java:274-310](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceITCase.java#L274-L310)）在 LOW 之后写入数据；因 `skipSnapshotBackfill=true`，HIGH=LOW，主变更流从 LOW 之后开始重放所有窗口内事件，测试期望中 `+I[15213, ...]` 出现两次、`2000` 先 UPDATE 后又在流中看到 `-U/+U`，注释明确说明这就是「跳回填只保证 at-least-once」。
- 启用回填的 `testEnableBackfillWithDMLPreHighWaterMark` / `testEnableBackfillWithDMLPostLowWaterMark`（[L157-235](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceITCase.java#L158-L235)）被禁用（FLINK-34833），原因是 SQL Server 捕获延迟导致「本该被忽略的日志在流阶段又被读到」（注释原文），说明真实环境下回填窗口与捕获进度的边界仍有已知问题。

### 4.7 Checkpoint、状态恢复与 LSN 提交

**状态组成**：

| 状态 | 内容 | 源码 |
| --- | --- | --- |
| `SnapshotSplitState` | `highWatermark`（HIGH 信号到达时由 emitter 写入；`null` 表示尚未读到 HIGH） | [SnapshotSplitState.java:25-56](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java#L25-L56) |
| `StreamSplitState` | `startingOffset`（随事件推进）、`endingOffset`、`tableSchemas`（schema 变更记录累积） | [StreamSplitState.java:31-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/StreamSplitState.java#L31-L78) |
| Reader 未完成 split | `super.snapshotState()` 未完成的 split + `finishedUnackedSplits`（已读完未收到 ACK 的快照 split，保留 HIGH）+ `uncompletedStreamSplits` + `suspendedStreamSplit` | [IncrementalSourceReader.java:176-195](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L176-L195) |
| Enumerator 状态 | `HybridPendingSplitsState` / `StreamPendingSplitsState`：assignedSplits、splitFinishedOffsets、remainingTables、isStreamSplitAssigned 等 | [IncrementalSourceEnumerator.java:223-227](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L223-L227) |

**LSN 如何进入状态**：

1. Debezium 的拷贝版 `SqlServerOffsetContext` 在每条记录派发时提供 `sourceOffset`（`getOffset()`）：流式分支包含 `commit_lsn`、`change_lsn`、`event_serial_no`（以及 Debezium 的 transaction / incremental snapshot 上下文键，[SqlServerOffsetContext.java:80-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L80-L103)）。
2. 只有进入 emitter 的记录会更新 `StreamSplitState.startingOffset`：`IncrementalSourceRecordEmitter.updateStreamSplitState` 在**数据变更记录与 heartbeat** 上调用 `getOffsetPosition(element)` → `offsetFactory.newOffset(offsetStrMap)` → `LsnFactory.newOffset` 解析 `change_lsn` / `commit_lsn` / `event_serial_no` 为 `LsnOffset`（[IncrementalSourceRecordEmitter.java:113-120](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L113-L120)、[L139-161](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L139-L161)、[LsnFactory.java:59-68](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L59-L68)）。被 `shouldEmit` 过滤的事件不会到达 emitter，因此**不会推进流位点**。
3. `SourceSplitSerializer` 序列化 `StreamSplit` 时写入 `isSuspended` 与 `isSnapshotCompleted`（旧版本状态读取时缺省 `false`，[SourceSplitSerializer.java:111-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SourceSplitSerializer.java#L111-L112)、[L181-198](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SourceSplitSerializer.java#L181-L198)），因此重启后主 stream split 的 `isSnapshotCompleted=true` 仍然保留。

**恢复时的行为**：

- 快照 split 状态恢复 `highWatermark`；未完成的快照 split 重新执行（重新读 LOW/HIGH/扫描/回填）。
- Stream split 恢复 `startingOffset`：`SqlServerSourceFetchTaskContext.loadStartingOffsetState` 用 `SqlServerOffsetContext.Loader.load(offset.getOffset())` 加载 `LsnOffset` 的 map（`change_lsn`/`commit_lsn`/`event_serial_no`；没有 `snapshot`/`snapshot_completed` 键 → 两个布尔均为默认 `false`）。
- `SqlServerStreamFetchTask.execute` 在 split 为 `isSnapshotCompleted=true` 时调用 `preSnapshotCompletion()`（3.4）→ 首个迭代 `shouldIncreaseFromLsn=true` → `fromLsn = incrementLsn(savedCommitLsn)`，因此**快照完成后的主 stream split 重启后从「已提交位点的下一个 LSN」继续**；而 `latest-offset` / `timestamp` 启动的 stream-only split（6 参构造，`isSnapshotCompleted=false`）重启后首迭代仍为 `shouldIncreaseFromLsn=false`，会从保存的 `commit_lsn` **闭区间**重读一遍，由下面的 Debezium 跳过逻辑按位置与 `event_serial_no` 去重。
- 副本版 `SqlServerStreamingChangeEventSource` 仍保留 Debezium 1.9.8 的去重状态机（[L306-354](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L306-L354)）：`lastProcessedPositionOnStart` 与 `lastProcessedEventSerialNoOnStart` 来自恢复的 offsetContext；当 CDC 返回的变更位置**不单调**（`isCurrentPositionSmallerThanPreviousPosition`）时打开 `changesStoppedBeingMonotonic`，把「位置小于上次记录」与「同位置且 `eventSerialNo <= lastProcessedEventSerialNoOnStart`」的跳过逻辑整体禁用，避免错误丢弃；当重新出现的区间不再乱序（新事务到来）时再把该标志复位。`event_serial_no` 在 `SqlServerOffsetContext.setChangePosition` 中按「同一 TxLogPosition 累加 `eventCount`，否则重置为 `eventCount`」维护（[SqlServerOffsetContext.java:123-132](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L123-L132)）。
- 拷贝版 `SqlServerOffsetContext.Loader` 修补了 `event_serial_no` 的读取：既接受 `Long`（内存中原始 offsetContext 的 map）也接受 `String`（经 Flink 状态序列化后/测试里的 map），缺失时默认 `0L`（[SqlServerOffsetContext.java:174-188](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L174-L188)）。
- 注意 SQL Server 与 MySQL/PostgreSQL/Oracle 不同：**没有延迟提交的 LSN**（没有 `SourceReaderWithCommit` 这类"仅在 safe point 提交 offset"的处理），`startingOffset` 直接随 emitter 每条记录推进；exactly-once 依赖 Flink checkpoint 与重放 + `shouldEmit` / `event_serial_no` 过滤共同保证。
- 外部约束：保存的 LSN 必须仍在 CDC 清理窗口内（`lsn_time_mapping` 与变更表未清理），否则重启后第一轮查询触发 313 错误快速失败（3.5、4.9）。

### 4.8 边界情况与一致性语义

| 场景 | 行为（源码依据） | 一致性 |
| --- | --- | --- |
| 正常快照 + 回填 + 主变更流 | LOW/HIGH 之间的变更经回填按主键覆盖快照；HIGH 之后由主变更流按 `position.isAfter(highWatermark)` 下发；主 stream 起点 `incrementLsn(min(HIGH))` | exactly-once（前提：捕获进程在回填查询 HIGH 之前已落盘 HIGH 之前的全部变更） |
| `scan.incremental.snapshot.backfill.skip=true` | HIGH = LOW，无回填；主变更流从 `incrementLsn(LOW)` 开始重放窗口内全部事件；`shouldEmit` 遇 `isBackfillSkipped` 直接放行 | at-least-once（重复：`+I[15213]` 两次，测试断言见 4.6） |
| 多个 split 的 HIGH 不同 | 主 stream 起点取所有 HIGH 的 min（[HybridSplitAssigner.java:309-328](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L309-L328)）；每个 split 按自身 HIGH 过滤，表进入 `position >= max(HIGH)` 的纯流阶段后不再过滤（4.5） | 每个 split 区间内 only-once；整体 exactly-once |
| 事件 commit LSN 恰好等于 HIGH | 回填在事件派发后才判定结束 → 包含在回填；主 stream 从 `incrementLsn(HIGH)` 起且 `shouldEmit` 用严格 `isAfter(HIGH)` → 不会重复 | 只输出一次 |
| 事件 commit LSN 恰好等于 LOW | 回填闭区间从 LOW 读起 → 会再覆盖一次 buffer | 结果不变（幂等覆盖） |
| snapshot-only（`StartupMode.SNAPSHOT`） | 仍执行快照 + 回填；主 stream split `stoppingOffset = max(HIGH)`，但 `snapshot.mode=initial_only` 使 `executeIteration` 直接返回 `false`，不读 CDC 表 | 只输出快照 + 回填后的结果；作业 `BOUNDED` |
| 表无主键 / 非主键 chunk key + 快照窗口内有 DML | 回填 `isRecordBetween → getSplitType → SqlServerUtils.getSplitColumn` 抛 `ValidationException`；`shouldEmit` 的 split key 优化分支同样会抛（4.4、4.5） | 源码路径不支持；仅当无并发 DML 或纯流阶段才绕过该分支 |
| 表无主键 + `backfill.skip=true` | `pollWithoutBuffer` 不合并、`shouldEmit` 直接放行 → 不触发 `getSplitColumn`；但 Debezium key 为 null，下游按什么主键处理需由 sink 决定 | at-least-once（且依赖下游幂等） |
| CDC 捕获延迟（提交尚未写入变更表） | 回填查询可能看不到该事务；高并发快照窗口下回填结果与预期可能偏差（相关回填用例被 `@Disabled`，FLINK-34833） | 已知风险，见 4.6 |
| 位点早于 CDC 清理窗口 | 查询报 313 → `buildInvalidCdcLsnRangeException` 快速失败并给出处置建议 | 作业失败（不静默丢数） |
| Schema 变更（新 capture 实例） | `getChangeTablesToQuery` 同时保留新旧实例（旧实例 `stopLsn`=新实例 `startLsn`）；`migrateTable` 在 `startLsn <= commitLsn` 时派发 ALTER | 流式中断但有 schema 事件衔接；快照期间 DDL 不在增量快照的保证范围内 |
| 位点比较只看 `commit_lsn` | `LsnOffset.compareTo` 忽略 `change_lsn` 与 `event_serial_no`（[LsnOffset.java:56-81](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnOffset.java#L56-L81)） | 同一事务内的事件共享 commit_lsn，水位比较按事务粒度进行 |

### 4.9 排障速查

| 现象 / 日志 | 来源 | 原因与处置 |
| --- | --- | --- |
| `SQL Server rejected the CDC query window for database '...' at offset '...' (error 313) ... saved offset is no longer valid ... sys.fn_cdc_get_min_lsn('<capture_instance>')` | [SqlServerStreamingChangeEventSource.java:537-559](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L537-L559)（单测 [SqlServerStreamingChangeEventSourceTest.java:18-45](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSourceTest.java#L17-L38)） | 保存的 LSN 已被 CDC clean job 清理（默认保留期很短，作业长时间停机常见）。按提示重做快照，或把位点推进到最小可用 LSN |
| `No maximum LSN recorded in the database; please ensure that the SQL Server Agent is running` | [SqlServerStreamingChangeEventSource.java:216-220](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L216-L220) | SQL Server Agent 未启动或 `lsn_time_mapping` 无事务记录 |
| `SQL Server Agent is not running. Please start SQL Server Agent before creating the SQL Server pipeline.` | [SqlServerSchemaUtils.java:70-86](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L70-L86)（Pipeline 工厂启动时校验） | 启动 Pipeline 前必须让 Agent 处于 Running |
| `SqlServer database %s do not enable cdc.` / `only supports SqlServer whose version is larger or equal to 11` | [SqlServerValidator.java:60-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerValidator.java#L60-L80)（仅 legacy 路径） | 库未启用 CDC 或版本过低（< SQL Server 2012） |
| `No table has enabled CDC or security constraints prevents getting the list of change tables` / `No whitelisted table has enabled CDC...` | [SqlServerStreamingChangeEventSource.java:567-570](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L567-L570)、[L590-593](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L590-L593) | 表未执行 `sp_cdc_enable_table`，或表过滤（`table.include.list` / `tableFilters`）把表排除，或用户无权限 |
| `Table is no longer captured with capture instance {}` | [SqlServerStreamingChangeEventSource.java:516-523](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L516-L523) | capture 实例被删除（表被 drop/重命名/禁用 CDC），连接器自动从 `tablesSlot` 移除该实例 |
| `Skipping change {} as its LSN is NULL which is not expected` | [SqlServerStreamingChangeEventSource.java:294-304](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L294-L304) | 变更表返回异常行（LSN 为空），跳过并继续 |
| `Migration skipped, no table schema changes detected.` | [SqlServerStreamingChangeEventSource.java:494-497](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L494-L497) | 新 capture 实例的 schema 与当前一致，无需派发 ALTER |
| `Multiple capture instances present for the same table: {} and {}` | [SqlServerStreamingChangeEventSource.java:610-613](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L610-L613) | 已对表做过 schema 变更并新建了 capture 实例；进入新旧实例重叠读取阶段 |
| `No change in the database`（debug） | [SqlServerStreamingChangeEventSource.java:221-226](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L221-L226) | 正常空闲轮询，`toLsn <= lastProcessed`。若持续如此且业务有写入，检查 Agent / capture job |
| `Read snapshot for SqlServer split %s fail` | [SqlServerScanFetchTask.java:88-92](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L88-L92) | 快照结果非 completed/skipped（如中途异常/中断） |
| `ValidationException: Incremental snapshot for tables requires primary key...` / `Chunk key column 'x' doesn't exist in the primary key...` | [SqlServerUtils.java:126-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L126-L154) | 无主键表或非主键 chunk key 在回填/流过滤路径（4.4、4.8） |
| `Option 'scan.rate-limit.records-per-second' requires option 'scan.incremental.snapshot.enabled' to be enabled` / `Option 'scan.startup.mode'='timestamp' requires 'scan.incremental.snapshot.enabled'='true'` | [SqlServerTableFactory.java:159-169](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L159-L169)、[L288-300](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L288-L300) | SQL 表工厂关闭并行快照时配置了仅增量框架支持的选项 |
| `To use timestamp startup mode, the startup timestamp millis 'scan.startup.timestamp-millis' must be set` | [SqlServerTableFactory.java:266-274](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L266-L274)、[SqlServerDataSourceFactory.java:315-323](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L315-L323) | 使用 `timestamp` 启动模式但未给时间戳 |

### 4.10 LOW 与 HIGH 的精确读取时机

LOW / HIGH 都是 **split 级**、**在 reader 执行该 split 的 FetchTask 时**读取（不是 enqueue split 时，也不是 coordinator 读取）：

| 位点 | 精确读取时机与调用点 | 调用链 | 底层查询 |
| --- | --- | --- | --- |
| **LOW** | `AbstractScanFetchTask.execute` 内、`executeDataSnapshot()`（快照扫描）**之前**（[AbstractScanFetchTask.java:57-65](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L57-L65)） | `dialect.displayCurrentOffset(sourceConfig)` → `SqlServerDialect.displayCurrentOffset`（[SqlServerDialect.java:68-75](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L68-L75)）→ `SqlServerUtils.currentLsn`（[SqlServerUtils.java:177-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L177-L185)） | 新建一条 JDBC 连接，`SqlServerConnection.getMaxTransactionLsn(db)`：`SELECT MAX(start_lsn) FROM [db].cdc.lsn_time_mapping WHERE tran_id <> 0x00`；返回 `LsnOffset(maxLsn, maxLsn, null)` |
| **HIGH** | `AbstractScanFetchTask.execute` 内、`executeDataSnapshot()` **返回之后**（快照所有行已 `dispatchSnapshotEvent` 且 `completeSnapshot()` 已完成），`dispatchHighWaterMarkEvent` 之前（[AbstractScanFetchTask.java:73-91](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L73-L91)） | 同 LOW | 同 LOW；当 `scan.incremental.snapshot.backfill.skip=true` 时不查询，直接令 `HIGH = LOW` |
| **回填 END** | 回填有界流每批 CDC 事件处理完后的 `afterHandleLsn`（[SqlServerStreamFetchTask.java:132-155](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerStreamFetchTask.java#L132-L155)，调用点 [SqlServerStreamingChangeEventSource.java:453-458](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L453-L458)） | `new LsnOffset(null, toLsn, null).isAtOrAfter(endingOffset)`，`endingOffset` 即 HIGH | 不额外查询；`toLsn` 来自本批 `getToLsn`（`getMaxTransactionLsn` 或第 N 个事务 LSN，[L650-670](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L650-L670)） |
| **主 StreamSplit 起点** | 所有快照 split 完成后由 coordinator/assigner 计算（非查询） | `HybridSplitAssigner.createStreamSplit` 取 `min(highWatermark)` / `max(highWatermark)`（[HybridSplitAssigner.java:309-343](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L309-L343)） | 无 SQL；比较基于各 split 上报的 HIGH 的 `commit_lsn` |
| **流式过滤位置** | 主变更流每条 CDC 记录（及 heartbeat）到达 `shouldEmit` 时 | `taskContext.getStreamOffset(record)` → `SqlServerUtils.getLsn(record)`（[L190-224](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L224)） | 不查询；取记录自带 `sourceOffset` 的 `commit_lsn` 与 split HIGH 比较 |

补充说明：

- LOW 与 HIGH 读取时 `LsnOffset` 的 `change_lsn` 与 `commit_lsn` 都等于当次 `maxLsn`；`event_serial_no` 不设置（`null` → 不写入 map）。
- `LsnOffset.compareTo` 只比较 `commit_lsn`，所以 `endingOffset.isAfter(startingOffset)`（是否回填）、`isAtOrAfter(endingOffset)`（END）、`isAfter(highWatermark)`（`shouldEmit`）、`isAtOrAfter(maxSplitHighWatermarkMap)`（纯流阶段）全部是 **commit LSN 比较**。
- 回填的「结束判定」在每批事件**派发之后**（`getChangesForTables` 回调完之后才调用 `afterHandleLsn`），所以包含 `toLsn == HIGH.commit_lsn` 的事件（见 3.4、4.4）。
- LOW 与 HIGH 两次 `displayCurrentOffset` 都在 FetchTask 执行线程内同步完成：LOW 在扫描 SQL 执行前，HIGH 在结果集遍历并 `completeSnapshot()` 之后；期间若有长扫描，HIGH 会相应后移，回填区间随之变长。

### 4.11 作用范围：split 级、表级与作业级

| 层级 | 载体 | 行为（SQL Server 实例化） | 源码 |
| --- | --- | --- | --- |
| **split 级水位** | 每个快照 split 各自一对 LOW / HIGH `LsnOffset`；有界回填以 `[LOW.commit_lsn, HIGH.commit_lsn]` 为窗口，`afterHandleLsn` 判定 `toLsn >= HIGH` 结束 | 并发/多 split 之间互不共享水位；单 split 结果 = 扫描结果经 `(LOW, HIGH]` 回填按 key 覆盖 | [AbstractScanFetchTask.java:48-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L48-L116)、[SqlServerStreamFetchTask.java:132-155](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerStreamFetchTask.java#L132-L155) |
| **表级 + split 级过滤** | `IncrementalSourceStreamFetcher.configureFilter` 构建 `finishedSplitsInfo`（表 → split 列表，按 splitStart 排序）与 `maxSplitHighWatermarkMap`（表 → max(HIGH)） | 未进入纯流阶段：按 `getSplitKey` 二分匹配 split，且要求 `position.isAfter(该 split HIGH)`；`position >= max(HIGH)` 后进入表级纯流阶段不再过滤；新表（未在 max 表中且未开 newly-added-table）直接放行 | [IncrementalSourceStreamFetcher.java:190-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L285) |
| **Source 级协调** | Enumerator 汇总各 subtask 上报的 `splitId → HIGH`（`FinishedSnapshotSplitsReportEvent` / ACK），全部快照完成后由 `HybridSplitAssigner.createStreamSplit` 生成**唯一**的全局 `stream-split`（`start=min(HIGH)`），只分配给一个 reader | 快照阶段并行（多 subtask、多 split）；流式阶段单读（全局一个 stream split）；`streamSplitTaskId` 跟踪持有者，reader 失败时 stream split 被回收/重建（`addSplitsBack`） | [IncrementalSourceEnumerator.java:131-221](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L131-L221)、[HybridSplitAssigner.java:296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350) |
| **作业级 checkpoint** | Flink checkpoint 保存 split 状态：`SnapshotSplitState.highWatermark`、`StreamSplitState.startingOffset`（含 `change_lsn`/`commit_lsn`/`event_serial_no`）、未完成/未 ACK split、assigner 的 `assignedSplits`/`splitFinishedOffsets` 等 | 故障恢复后从状态重放：快照 split 重做；流 split 从保存的 commit LSN 之后（`incrementLsn`）继续，`shouldEmit` 与 `event_serial_no` 跳过逻辑保证不重不漏；**LSN 必须仍在 CDC 清理窗口内**（否则 313 失败） | [IncrementalSourceReader.java:176-195](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L176-L195)、[SourceSplitSerializer.java:111-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SourceSplitSerializer.java#L111-L112)、[LsnOffset.java:56-81](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnOffset.java#L56-L81) |

---

## 5. Offset：LSN

### 5.1 LsnOffset

`LsnOffset` 继承 base 的 `Offset`（[LsnOffset.java:29-94](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnOffset.java#L29-L94)），底层就是一个 `Map<String, String>`：

| 字段 key | Debezium 常量 | 含义 |
| --- | --- | --- |
| `change_lsn` | `SourceInfo.CHANGE_LSN_KEY` | 事务内变更 LSN（`__$start_lsn` + `__$seqval` 组合进 `in_tx_lsn`） |
| `commit_lsn` | `SourceInfo.COMMIT_LSN_KEY` | 事务提交 LSN（`commit` 位置） |
| `event_serial_no` | `SourceInfo.EVENT_SERIAL_NO_KEY` | 事务内第几条事件（UU/UPDATE 计 2 条等） |

```java
// LsnOffset.java:31-54（节选）
public static final LsnOffset INITIAL_OFFSET =
        new LsnOffset(Lsn.valueOf(new byte[] {Byte.MIN_VALUE}));
public static final LsnOffset NO_STOPPING_OFFSET =
        new LsnOffset(Lsn.valueOf(new byte[] {Byte.MAX_VALUE}));

public LsnOffset(Lsn scn, Lsn commitScn, Long eventSerialNo) {
    Map<String, String> offsetMap = new HashMap<>();
    if (scn != null && scn.isAvailable()) {
        offsetMap.put(SourceInfo.CHANGE_LSN_KEY, scn.toString());
    }
    if (commitScn != null && commitScn.isAvailable()) {
        offsetMap.put(SourceInfo.COMMIT_LSN_KEY, commitScn.toString());
    }
    if (eventSerialNo != null) {
        offsetMap.put(SourceInfo.EVENT_SERIAL_NO_KEY, eventSerialNo.toString());
    }
    this.offset = offsetMap;
}

public LsnOffset(Lsn changeLsn) {
    this(changeLsn, null, null);
}
```

```java
// LsnOffset.java:56-81（节选）
@Override
public int compareTo(Offset offset) {
    LsnOffset that = (LsnOffset) offset;
    // the NO_STOPPING_OFFSET is the max offset
    if (NO_STOPPING_OFFSET.equals(that) && NO_STOPPING_OFFSET.equals(this)) {
        return 0;
    }
    if (NO_STOPPING_OFFSET.equals(this)) {
        return 1;
    }
    if (NO_STOPPING_OFFSET.equals(that)) {
        return -1;
    }

    Lsn lsn = Lsn.valueOf(this.offset.get(SourceInfo.COMMIT_LSN_KEY));
    Lsn targetLsn = Lsn.valueOf(that.offset.get(SourceInfo.COMMIT_LSN_KEY));
    if (targetLsn.isAvailable()) {
        if (lsn.isAvailable()) {
            return lsn.compareTo(targetLsn);
        }
        return -1;
    } else if (lsn.isAvailable()) {
        return 1;
    }
    return 0;
}
```

要点：

- **排序只看 `commit_lsn`**：`change_lsn` 与 `event_serial_no` 不参与 `compareTo`。Debezium 的 `Lsn.valueOf(String)` 对 `null` 返回 `Lsn.NULL`（`isAvailable() == false`），所以缺失 `commit_lsn` 的位点（如 `INITIAL_OFFSET`、`new LsnOffset(changeLsn)`、`new LsnOffset(null, toLsn, null)` 中的 change 侧）按「最小」处理。
- `INITIAL_OFFSET` / `NO_STOPPING_OFFSET` 用单字节 `Byte.MIN_VALUE` / `Byte.MAX_VALUE` 构造 `Lsn`，且只设置 `change_lsn`（没有 `commit_lsn`）；`NO_STOPPING_OFFSET` 在 `compareTo` 中被单独判定为**最大值**（`equals` 比较整张 map），所以它永远大于任何真实 LSN，用作主变更流的 `endingOffset`，并在 `afterHandleLsn` 的 `isBoundedRead()` 中作为「是否为有界回填」的判据（[SqlServerStreamFetchTask.java:157-159](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerStreamFetchTask.java#L157-L159)）。
- `equals` 比较 `offset` map 全量内容（[L83-93](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnOffset.java#L83-L93)）；`hashCode` 来自 `Offset` 基类。
- base 的 `Offset.isAfter/isAtOrAfter/isBefore/isAtOrBefore` 都是 `compareTo` 的封装（[Offset.java:67-81](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/offset/Offset.java#L67-L81)）。第 4 节所有水位比较（LOW/HIGH、END、`shouldEmit`、纯流判定）最终都落到 `commit_lsn` 的 `Lsn.compareTo`。
- 三种典型的 `LsnOffset` 形态：

| 来源 | change_lsn | commit_lsn | event_serial_no | 代码 |
| --- | --- | --- | --- | --- |
| `currentLsn()`（LOW / HIGH / LATEST_OFFSET 起点 / `displayCurrentOffset`） | 有（= maxLsn） | 有（= maxLsn） | 无 | [SqlServerUtils.java:177-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L177-L185) |
| 回填 END 判定 | 无 | 有（`toLsn`） | 无 | [SqlServerStreamFetchTask.java:136](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerStreamFetchTask.java#L136) |
| 流式记录/流 split 状态（`getLsnPosition` / `LsnFactory.newOffset`） | 有 | 有 | 取决于来源（`LsnFactory.newOffset(Map)` 会解析，`SqlServerUtils.getLsnPosition` 恒为 null） | [SqlServerUtils.java:162-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L162-L175)、[LsnFactory.java:59-68](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L59-L68) |
| 时间戳启动（`createTimestampOffset`） | 有（= mappedLsn） | 有（= mappedLsn） | 无 | [LsnFactory.java:82-147](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L82-L147) |

> 注意 `SqlServerUtils.getLsnPosition(Map)`（用于 `SqlServerSourceFetchTaskContext.getStreamOffset`，即 `shouldEmit` 的 `position`）把 `event_serial_no` 固定为 `null`；只有 emitter 的 `LsnFactory.newOffset(Map)` 会带上 `event_serial_no` 写进 `StreamSplitState.startingOffset`。

### 5.2 LsnFactory 与启动模式

`LsnFactory` 继承 base 的 `OffsetFactory`（[LsnFactory.java:43-202](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L43-L202)）：

| 方法 | 行为 | 行号 |
| --- | --- | --- |
| `newOffset(Map<String, String>)` | 解析 `change_lsn`（缺失/`"NULL"` → `Lsn.NULL`）、`commit_lsn`、`event_serial_no`（可选）构造 `LsnOffset` | [L59-68](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L59-L68) |
| `newOffset(String filename, Long position)` | 抛 `UnsupportedOperationException` | [L70-74](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L70-L74) |
| `newOffset(Long position)` | 抛 `UnsupportedOperationException` | [L76-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L76-L80) |
| `createTimestampOffset(long timestampMillis)` | 见下文；依赖构造时传入的 `SqlServerSourceConfig`，否则抛 `UnsupportedOperationException` | [L82-147](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L82-L147) |
| `createInitialOffset()` | `LsnOffset.INITIAL_OFFSET` | [L149-152](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L149-L152) |
| `createNoStoppingOffset()` | `LsnOffset.NO_STOPPING_OFFSET` | [L154-157](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L154-L157) |

**时间戳 → LSN（`createTimestampOffset`）**（[L82-147](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L82-L147)）：

1. 取 `databaseList.get(0)` 作为库名；`serverZoneId = ZoneId.of(sourceConfig.getServerTimeZone())`，把 `timestampMillis` 转成服务端时区的 `LocalDateTime` 仅用于日志（`serverLocalDateTime`）。
2. 构造 `Timestamp startupTimestamp = new Timestamp(timestampMillis)`（保留原始 instant），并配一个按 `serverZoneId` 创建的 `Calendar`，透传给 `PreparedStatement.setTimestamp(1, startupTimestamp, serverCalendar)`，让 JDBC 驱动按 SQL Server 会话时区渲染该时间（源码注释：`Preserve the original instant and let serverCalendar render it in the SQL Server zone.`）。
3. 查询：

```sql
SELECT [db].sys.fn_cdc_map_time_to_lsn('smallest greater than or equal', ?)
```

   `fn_cdc_map_time_to_lsn('smallest greater than or equal', t)` 返回「提交时间 ≥ t 的最小的 LSN」；没有符合条件的记录时返回 `NULL`（`Lsn.isAvailable() == false`）。
4. **回退策略**：映射结果不可用时，取 `connection.getMaxTransactionLsn(databaseName)`（当前最大事务 LSN）并 `LOG.warn("No LSN is mapped for startup timestamp {} on database {}, fallback to latest LSN {}.")`；连最大 LSN 也不可用时抛 `IllegalStateException`（[L117-131](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L117-L131)）。
5. 返回 `new LsnOffset(mappedLsn, mappedLsn, null)`（change_lsn 与 commit_lsn 都设为映射结果）。
6. `logResolvedStartupLsn`：再用 `SELECT [db].sys.fn_cdc_map_lsn_to_time(?)` 查该 LSN 的提交时间并打 INFO 日志；查询失败只 warn 不影响启动（[L159-201](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L159-L201)）。
7. 任何异常包装为 `IllegalStateException("Failed to create SQL Server offset from timestamp %s for database %s.")`（[L140-146](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L140-L146)）。

因为 `fn_cdc_map_time_to_lsn` 依赖 `cdc.lsn_time_mapping`，时间戳早于 CDC 保留窗口或未来时间都可能落到「无映射 → 回退最大 LSN」分支；`server-time-zone` 配置错误会导致映射偏移，需与 SQL Server 会话时区一致。

**各形态对启动模式的支持**（详见 7.3）：

| 形态 | 支持的启动模式 | 解析/校验位置 |
| --- | --- | --- |
| DataStream `SqlServerSourceBuilder` | `initial` / `snapshot` / `latest-offset` / `timestamp` | [SqlServerSourceConfigFactory.java:40-51](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L40-L51) |
| Flink SQL 表工厂（`sqlserver-cdc`） | `initial` / `latest-offset` / `timestamp`（无 `snapshot`）；`timestamp` 必须开启增量快照 | [SqlServerTableFactory.java:252-300](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L252-L300) |
| Pipeline（`sqlserver`） | `initial` / `latest-offset` / `snapshot` / `timestamp` | [SqlServerDataSourceFactory.java:298-336](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L298-L336) |
| legacy `SqlServerSource` | `initial` / `latest-offset` | [SqlServerSource.java:139-148](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L139-L148) |

`LATEST_OFFSET` 与 `TIMESTAMP` 都是 base 语义的 stream-only 模式（`StartupOptions.isStreamOnly()`），enumerator 直接使用 `StreamSplitAssigner`（不发现表、不做快照）；`LATEST_OFFSET` 的起点 `displayCurrentOffset` 即 `getMaxTransactionLsn` 的当前值，主 stream split 以 6 参构造（`isSnapshotCompleted=false`）→ 首迭代 `shouldIncreaseFromLsn=false`，从该 LSN **闭区间**开始读，不会遗漏恰好位于该 LSN 的事务（[StreamSplitAssigner.java:170-210](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/StreamSplitAssigner.java#L170-L210)）。

### 5.3 SqlServerOffsetContext（Debezium 拷贝与改动）

`io.debezium.connector.sqlserver.SqlServerOffsetContext` 从 Debezium 1.9.8.Final 拷贝，类注释说明唯一改动：`Loader#load(Map)` 支持从 offset map 读取**字符串形式**的 `event_serial_no`（原实现只支持 `Long`，[SqlServerOffsetContext.java:22-26](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L22-L26)、[L174-188](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L174-L188)）。

**offset map 键**（[SqlServerOffsetContext.java:80-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L80-L103)）：

| 分支 | 写入的键 |
| --- | --- |
| `sourceInfo.isSnapshot()` 为真 | `snapshot=true`、`snapshot_completed`、`commit_lsn` |
| 流式分支 | `commit_lsn`、`change_lsn`（可为 null）、`event_serial_no` + `transactionContext.store(...)` + `incrementalSnapshotContext.store(...)` 附加的键 |

**关键方法**：

- `setChangePosition(TxLogPosition position, int eventCount)`（[L123-132](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L123-L132)）：若新位置与当前 `getChangePosition()` 相等则 `eventSerialNo += eventCount`，否则 `eventSerialNo = eventCount`；随后更新 `sourceInfo` 的 `commitLsn`、`changeLsn`、`eventSerialNo`。流式循环对 UPDATE（before+after）传入 `eventCount=2`，其余 `1`（见 3.5）。
- `preSnapshotCompletion()` 只置 `snapshotCompleted = true`；`postSnapshotCompletion()` 把 `sourceInfo.snapshot` 置 `false`；`isSnapshotRunning()` 为 `sourceInfo.isSnapshot() && !snapshotCompleted`；`isSnapshotCompleted()` 返回 `snapshotCompleted`（[L134-157](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L134-L157)）。`SqlServerStreamFetchTask` 用 `preSnapshotCompletion()` 驱动 `shouldIncreaseFromLsn` 的初值（3.4）。
- `getChangePosition()` 由 `sourceInfo.getCommitLsn()` 和 `sourceInfo.getChangeLsn()` 组成 `TxLogPosition`（[L115-117](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L115-L117)）。
- `Loader.load`：读取 `change_lsn`、`commit_lsn`、`snapshot`、`snapshot_completed`、`event_serial_no`（`String` 或 `Long`，缺省 `0L`），并恢复 `TransactionContext` 与 `SignalBasedIncrementalSnapshotContext`（[L167-198](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L167-L198)）。
- `markLastSnapshotRecord()` / `incrementalSnapshotEvents()` 为 Debezium 接口实现，增量快照框架未使用增量快照信号（[L215-239](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L215-L239)）。

**Schema 变更事件的 offset 解析**：Schema Change 记录由 `JdbcSourceEventDispatcher` 的 `SchemaChangeEventReceiver` 写入队列，其 `historyRecord` 字段的 `source` 由 `SchemaChangeEventHandler.parseSource(event)` 生成；SQL Server 的 `SqlServerSchemaChangeEventHandler` 从 `event.getSource()` struct 取 `change_lsn`、`commit_lsn`、`event_serial_no` 三个键（[SqlServerSchemaChangeEventHandler.java:36-50](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/handler/SqlServerSchemaChangeEventHandler.java#L36-L50)、[JdbcSourceEventDispatcher.java:189-208](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L189-L208)）。

---

## 6. Schema Change 与类型映射

### 6.1 Source 侧：SqlServerSchemaChangeEventHandler 与数据库历史

Source 侧（DataStream/SQL）的 schema 信息有两条来源：

1. **快照阶段**：表结构随 `SnapshotSplit` 携带（`tableSchemas`，由 `SqlServerSchema.getTableSchema/readTableSchema` 通过 `SqlServerConnection.readSchema` 查询并缓存，[SqlServerSchema.java:44-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerSchema.java#L44-L80)）；`SqlServerPipelineSourceFetchTaskContext.configure` 时注册到 `EmbeddedFlinkDatabaseHistory`。
2. **流式阶段**：Debezium 拷贝版 `SqlServerStreamingChangeEventSource` 在发现新表（新 capture 实例）时派发 `CREATE`，在 `migrateTable` 时派发 `ALTER`（3.5）；两者都通过 `SqlServerSchemaChangeEventEmitter` 生成 `SchemaChangeEvent`，再由 `JdbcSourceEventDispatcher.SchemaChangeEventReceiver` 封装为带 `historyRecord` JSON 的 `SourceRecord` 入队（[JdbcSourceEventDispatcher.java:182-241](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L182-L241)）：

- `schemaChangeEventHandler.parseSource(event)` 生成 `HistoryRecord` 的 `source`（SQL Server 为三个 LSN 键）；
- `event.getOffset()` 作为 `SourceRecord.sourceOffset`；
- `value.put(HISTORY_RECORD_FIELD, historyStr)` 保存完整 `HistoryRecord`（含 `tableChanges`，供 Pipeline 反序列化）；
- 若 `schemaChangesHistoryEnabled`，`historizedSchema.applySchemaChange(event)` 会同步更新 Debezium 的 `SqlServerDatabaseSchema`。

**`EmbeddedFlinkDatabaseHistory`**（base，[EmbeddedFlinkDatabaseHistory.java:46-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java#L46-L159)）：

- 静态 `ConcurrentMap<String, Collection<TableChange>> TABLE_SCHEMAS`，以 `database.history.instance.name`（`UUID + "_" + subtask`）为键保存各 split 的表结构；
- `configure(...)` 时从 map 中 `removeHistory(instanceName)` 取出并装入本地 `tableSchemas`（[L57-74](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java#L57-L74)）；
- `recover(source, position, schema, ddlParser)` 直接把 `tableSchemas` 的值 `overwriteTable` 到 Debezium `Tables`（[L102-111](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java#L102-L111)）；
- `record(...)` 不再落盘，只通知 listener（历史实际保存在 Flink 状态/split 的 `tableSchemas` 中，[L81-100](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java#L81-L100)）；
- 工厂里设置 `database.history.skip.unparseable.ddl=true`（2.2）。

`SqlServerSourceFetchTaskContext.validateAndLoadDatabaseHistory` 的 `schema.initializeStorage(); schema.recover(partition, offset)`（2.4）就是让 Debezium 的 `SqlServerDatabaseSchema` 从注册的历史中恢复快照/流 split 已知的表结构。

### 6.2 Pipeline 侧：SqlServerEventDeserializer

`SqlServerEventDeserializer` 继承 `DebeziumEventDeserializationSchema`（[SqlServerEventDeserializer.java:53-190](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerEventDeserializer.java#L53-L190)），构造时固定 `DebeziumChangelogMode.ALL` 与 `SqlServerSchemaDataTypeInference`（后者未做 SQL Server 特化，沿用父类 `inferStruct`，[SqlServerSchemaDataTypeInference.java:28-36](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSchemaDataTypeInference.java#L28-L36)）。

**记录分类**：

| 方法 | 判定 | 行号 |
| --- | --- | --- |
| `isDataChangeRecord(record)` | value schema 存在 `op` 字段且 `value.getString("op") != null` | [L145-153](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerEventDeserializer.java#L145-L153) |
| `isSchemaChangeRecord(record)` | 复用 base `SourceRecordUtils.isSchemaChangeEvent(record)`（value 中含 `historyRecord`） | [L155-158](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerEventDeserializer.java#L155-L158) |
| `getTableId(record)` | `SourceRecordUtils.getTableId` 得到 Debezium `TableId(database, schema, table)` → `SqlServerSchemaUtils.toCdcTableId` 转成 CDC `TableId(namespace=database, schemaName, tableName)` | [L160-168](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerEventDeserializer.java#L160-L168)、[SqlServerSchemaUtils.java:310-325](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L310-L325) |

**Schema Change 反序列化**（`deserializeSchemaChangeRecord`，[L81-143](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerEventDeserializer.java#L81-L143)）：

1. `includeSchemaChanges=false`（`schema-change.enabled=false`）→ 返回空列表。
2. 从 `getHistoryRecord(record).document().getArray(TABLE_CHANGES)` 用 `FlinkJsonTableChangeSerializer.deserialize(..., true)` 还原 `TableChanges`。
3. 遍历每个 `TableChange`（`TableId` 转 CDC 命名空间格式）：
   - `CREATE` → `SqlServerSchemaUtils.toSchema(table)` 生成 `CreateTableEvent`，写入 `getCreateTableEventCache()`（`dbzTableId → CreateTableEvent`）；
   - `ALTER` → 有新 schema 的 `CreateTableEvent`：若缓存中有旧 `CreateTableEvent`，用 `SchemaMergingUtils.getSchemaDifference(tableId, oldSchema, newSchema)` 生成最小差异事件集合（加列/删列/改列/改主键/改注释等）；缓存中没有则直接输出新的 `CreateTableEvent`；然后更新缓存；
   - `DROP` → `DropTableEvent`，移除缓存；
   - 其他类型 → warn 忽略。
4. 任一步骤异常 → `IllegalStateException("Failed to deserialize SQL Server schema change event")`。

**元数据列**（`getMetadata`，[L170-189](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerEventDeserializer.java#L170-L189)）：遍历配置的 `readableMetadataList`，用 `SqlServerReadableMetadata` 枚举的 `MetadataConverter` 从 `SourceRecord` 读取；`op_ts` 额外把 `TimestampData` 转成毫秒字符串，其余 `String.valueOf(metadata)`。与 SQL 侧共用 `SqlServerReadableMetadata`（`table_name` / `schema_name` / `database_name` / `op_ts`，[SqlServerReadableMetadata.java:32-123](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerReadableMetadata.java#L32-L123)）。

### 6.3 SqlServerSchemaUtils 与类型映射

**`SqlServerSchemaUtils`（Pipeline 模块）**（[SqlServerSchemaUtils.java:44-326](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L44-L326)）：

| 方法 | 行为 | 行号 |
| --- | --- | --- |
| `listNamespaces` / `listSchemas` | 命名空间是**数据库**：`SELECT name FROM sys.databases`；schema：`SELECT SCHEMA_NAME FROM [db].INFORMATION_SCHEMA.SCHEMATA` | [L128-160](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L128-L160) |
| `listTables(sourceConfig, dbName, schemaName)` | 复用 `SqlServerConnectionUtils.listTables`（读 `sys.databases` + `[db].INFORMATION_SCHEMA.TABLES`），按 `schemaName` 过滤后转 CDC `TableId` | [L88-113](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L88-L113) |
| `getTableSchema(tableId, jdbc, dialect)` | `dialect.queryTableSchema` → `toSchema` | [L166-198](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L166-L198) |
| `toSchema` / `toColumn` | 列类型走 `SqlServerTypeUtils.fromDbzColumn`；保留 `comment`、`primaryKey(table.primaryKeyColumnNames())`；有默认值表达式时做归一化 | [L187-213](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L187-L213) |
| `normalizeDefaultValueExpression` | 循环剥掉最外层括号（正确跳过单引号字符串与 `''` 转义）；若结果是 `'...'` 或 `N'...'` 字符串字面量则解引号并还原 `''` → `'`；其余表达式原样保留 | [L215-301](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L215-L301) |
| `validateSqlServerAgentRunning` | `SELECT TOP(1) status_desc FROM sys.dm_server_services WHERE servicename LIKE 'SQL Server Agent (%'`，状态不是 `Running`（忽略大小写）则抛 `ValidationException("SQL Server Agent is not running. ...")` | [L70-86](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L70-L86) |
| `toDbzTableId` / `toCdcTableId` | `namespace(db) ↔ catalog`、`schema ↔ schema`、`table ↔ table` 双向转换 | [L303-325](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L303-L325) |

**Pipeline 类型映射（`org.apache.flink.cdc.connectors.sqlserver.utils.SqlServerTypeUtils`）**（[SqlServerTypeUtils.java:55-170](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerTypeUtils.java#L55-L170)）：先按 SQL Server 类型名特判，再按 JDBC 类型兜底；`column.isOptional()` 为假时加 `notNull()`。

| SQL Server 类型 | CDC `DataType` | 说明 |
| --- | --- | --- |
| `uniqueidentifier` / `xml` / `sql_variant` / `hierarchyid` / `geometry` / `geography` | `STRING` | 按类型名匹配（不区分大小写） |
| `money` / `smallmoney` | `DECIMAL(19, 4)` / `DECIMAL(10, 4)` | 常量 `MONEY_PRECISION` / `SMALL_MONEY_PRECISION` / `MONEY_SCALE` |
| `datetimeoffset` | `TIMESTAMP_LTZ(scale or 7)` | |
| `datetime2` | `TIMESTAMP(scale or 7)` | |
| `datetime` | `TIMESTAMP(3)` | |
| `smalldatetime` | `TIMESTAMP(0)` | |
| `image` / `timestamp` / `rowversion` | `BYTES` | SQL Server 的 `timestamp`/`rowversion` 是行版本二进制，不是时间 |
| `text` / `ntext` | `STRING` | |
| JDBC `BIT` / `BOOLEAN` | `BOOLEAN` | |
| JDBC `TINYINT` | `SMALLINT` | SQL Server `TINYINT` 是无符号 0–255 |
| JDBC `SMALLINT` / `INTEGER` / `BIGINT` | `SMALLINT` / `INT` / `BIGINT` | |
| JDBC `REAL` / `FLOAT` / `DOUBLE` | `FLOAT` / `DOUBLE` / `DOUBLE` | |
| JDBC `NUMERIC` / `DECIMAL` | `DECIMAL(p, s)`，`p` 在 `1..38`；否则 `DECIMAL(38, 0)` | 与官方 Pipeline 文档描述一致（[sqlserver.md:367-374](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md#L367-L374)） |
| JDBC `CHAR` / `NCHAR` | 有长度 → `CHAR(n)`，无长度 → `STRING` | |
| JDBC `VARCHAR` / `NVARCHAR` / `LONGVARCHAR` / `LONGNVARCHAR` | 有长度 → `VARCHAR(n)`，无长度 → `STRING` | |
| JDBC `CLOB` / `NCLOB` | `STRING` | |
| JDBC `BINARY` / `VARBINARY` / `LONGVARBINARY` / `BLOB` | `BYTES` | |
| JDBC `DATE` | `DATE` | |
| JDBC `TIME` / `TIME_WITH_TIMEZONE` | `TIME(max(scale, 0))` | |
| JDBC `TIMESTAMP` | `TIMESTAMP(scale or 6)` | |
| JDBC `TIMESTAMP_WITH_TIMEZONE` | `TIMESTAMP_LTZ(scale or 6)` | |
| JDBC `STRUCT` | `STRING` | |
| 其他 | 抛 `UnsupportedOperationException` | |

官方 Pipeline 文档的数据类型表见 [sqlserver.md:320-470](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md#L320-L470)，与代码逐条对应。

**Source 模块的 `SqlServerTypeUtils`**（[SqlServerTypeUtils.java:28-86](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerTypeUtils.java#L28-L86)）只服务于**快照切分键类型**（`fromDbzColumn` 用于 `getSplitType` 与 `SqlServerChunkSplitter.fromDbzColumn`），规则比 Pipeline 简化且不同：

- `CHAR`/`VARCHAR`/`NCHAR`/`NVARCHAR`/`STRUCT`/`CLOB` → `STRING()`；`BLOB` → `BYTES()`；
- `INTEGER`/`SMALLINT`/`TINYINT` → `INT()`；`BIGINT` → `BIGINT()`；
- `FLOAT`/`REAL`/`DOUBLE`/`NUMERIC`/`DECIMAL` → `DECIMAL(length, scale or 0)`；
- `DATE` → `DATE()`；`TIMESTAMP`/`TIMESTAMP_WITH_TIMEZONE` → `TIMESTAMP(scale or 默认)`；`BOOLEAN` → `BOOLEAN()`；
- 其余抛 `UnsupportedOperationException("Don't support SqlSever type ...")`。

例如 SQL Server `datetime` 主键列经 source 模块映射为 `TIMESTAMP(3)`，测试 `testDateTimePrimaryKey` 断言 split key 类型为 `ROW(FIELD("dt", TIMESTAMP(3).notNull()))`（[SqlServerScanFetchTaskTest.java:264-287](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTaskTest.java#L264-L287)）。注意与 Pipeline 的差异：`TINYINT` 在 source 模块映射为 `INT`，在 Pipeline 模板映射为 `SMALLINT`。

**Flink SQL 表源（`sqlserver-cdc`）的行数据转换**：SQL 侧列类型由用户 DDL 指定，`SqlServerTableSource` 用 `RowDataDebeziumDeserializeSchema`（物理 schema + 元数据转换器 + `serverTimeZone` + 自定义转换器工厂）把 Debezium 记录转为 `RowData`（[SqlServerTableSource.java:156-171](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableSource.java#L156-L171)）。SQL Server 自定义转换器只处理 `TIMESTAMP_WITH_LOCAL_TIME_ZONE`：Debezium 以 ISO-8601 带偏移字符串（`ISO_OFFSET_DATE_TIME`）给出值，转换器解析为 `Instant` 再 `TimestampData.fromInstant`（[SqlServerDeserializationConverterFactory.java:33-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerDeserializationConverterFactory.java#L33-L78)）。官方 SQL 文档的类型映射表（`char(n) → CHAR(n)`、`tinyint → SMALLINT`、`datetimeoffset → TIMESTAMP_LTZ(3)` 等）见 [sqlserver-cdc.md:518-611](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L518-L611)。

### 6.4 SqlServerPipelineRecordEmitter

`SqlServerPipelineRecordEmitter<T>` 继承 base 的 `IncrementalSourceRecordEmitter<T>`，目标是保证**下游在收到某张表的数据变更之前，一定已经收到该表的 `CreateTableEvent`**，同时避免快照阶段一次性下发大量 schema 事件导致 checkpoint 超时（[SqlServerPipelineRecordEmitter.java:57-205](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/SqlServerPipelineRecordEmitter.java#L57-L205)）。

**字段**（[L58-69](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/SqlServerPipelineRecordEmitter.java#L58-L69)）：

| 字段 | 含义 |
| --- | --- |
| `alreadySendCreateTableTables` | 已下发过 `CreateTableEvent` 的 Debezium `TableId` 集合 |
| `shouldEmitAllCreateTableEventsInSnapshotMode` | bounded（`scan.startup.mode=snapshot`）模式下首条记录时一次性发射所有已缓存 `CreateTableEvent` 的开关 |
| `isBounded` | `StartupOptions.snapshot().equals(sourceConfig.getStartupOptions())`（比较 `startupMode` 等字段，[StartupOptions.java:155-169](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/StartupOptions.java#L155-L169)） |
| `createTableEventCache` | 来自 `DebeziumEventDeserializationSchema.getCreateTableEventCache()` 的共享缓存 `dbzTableId → CreateTableEvent` |

**`processElement`**（[L91-115](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/SqlServerPipelineRecordEmitter.java#L91-L115)）在调用父类（更新 HIGH 水位 / 推进流位点 / 反序列化下发）之前先做 schema 发射：

1. 若 `element` 是 schema change 事件且当前是 stream split 状态 → `cacheCreateTableEventsFromSchemas(streamSplitState.tableSchemas)`（把流式阶段 Debezium 派发的 CREATE/ALTER 的 `TableChange` 建成 `CreateTableEvent` 放入缓存）。
2. `isBounded && shouldEmitAllCreateTableEventsInSnapshotMode` → `emitAllCreateTableEvents(output)`（把缓存中的 `CreateTableEvent` 全部下发并记入 `alreadySendCreateTableTables`，随后关闭开关）。
3. 否则，若是 **LOW 水位信号且处于 SnapshotSplitState** → `emitCreateTableEventIfNeeded(splitState.tableId)`：按需懒发射当前快照 split 表的 `CreateTableEvent`（注释：`In Snapshot phase of INITIAL startup mode, lazily send CreateTableEvent downstream to avoid checkpoint timeout.`）。
4. 否则，若是数据变更记录 → `emitCreateTableEventIfNeeded(getTableId(element))`：若该表尚未发过 `CreateTableEvent`，先从 `splitState.toSourceSplit().getTableSchemas()` 缓存并取出，找不到则抛 `IllegalStateException("Missing CreateTableEvent for table ... Table schema should have been restored before processing records.")`（[L136-155](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/SqlServerPipelineRecordEmitter.java#L136-L155)）。
5. 最后 `super.processElement(element, output, splitState)`。

**`applySplit`**（[L117-125](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/SqlServerPipelineRecordEmitter.java#L117-L125)）：在 reader 初始化 split 状态时调用（[IncrementalSourceReader.java:160-168](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L160-L168)）：

- bounded 模式且缓存为空且分配的是 `SnapshotSplit`：`generateCreateTableEvents()` 用一条新 JDBC 连接列出所有捕获表（`SqlServerConnectionUtils.listTables`）并逐表 `dialect.queryTableSchema`，构造所有 `CreateTableEvent` 放进缓存（[L188-204](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/SqlServerPipelineRecordEmitter.java#L188-L204)）——因为 bounded 快照的每个 split 只带自己表的 schema，需要在第一条记录前把所有表结构发射出去；
- 其他情况：`cacheCreateTableEventsFromSchemas(split.getTableSchemas())`。恢复状态下 split 携带的已恢复 schema 会覆盖同名缓存项（单测 `testApplySplitUsesRestoredSchemaOverExistingCache`，[SqlServerPipelineRecordEmitterTest.java:54-55](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/SqlServerPipelineRecordEmitterTest.java#L54-L55)）。

效果：INITIAL 模式下每个 split 在其 LOW 水位或第一条数据记录到达时，先下发一次该表的 `CreateTableEvent`，再下发快照数据；流式阶段遇到未见过的新表（DDL 建表后 CDC 捕获）则在 schema change 事件入缓存、数据到达前下发；同一张表不会重复下发 `CreateTableEvent`。

---

## 7. Pipeline Connector 配置与示例

### 7.1 SqlServerDataSource 与 SqlServerPipelineSource

`SqlServerDataSource` 实现 `DataSource`（[SqlServerDataSource.java:38-91](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSource.java#L38-L91)）：

```java
// SqlServerDataSource.java:57-85（节选）
@Override
public EventSourceProvider getEventSourceProvider() {
    SqlServerEventDeserializer deserializer =
            new SqlServerEventDeserializer(
                    DebeziumChangelogMode.ALL,
                    sqlServerSourceConfig.isIncludeSchemaChanges(),
                    readableMetadataList);

    LsnFactory lsnFactory = new LsnFactory(sqlServerSourceConfig);
    SqlServerDialect sqlServerDialect = new SqlServerDialect(sqlServerSourceConfig);

    SqlServerPipelineSource source =
            new SqlServerPipelineSource(
                    configFactory, deserializer, lsnFactory, sqlServerDialect);

    return FlinkSourceProvider.of(source);
}

@Override
public MetadataAccessor getMetadataAccessor() {
    return new SqlServerMetadataAccessor(sqlServerSourceConfig);
}

@Override
public boolean isParallelMetadataSource() {
    // During incremental stage, SQL Server never emits schema change events on different
    // partitions (since it has one transaction log stream only.)
    return false;
}
```

- Pipeline 固定 `DebeziumChangelogMode.ALL`，`includeSchemaChanges` 来自 `schema-change.enabled`（默认 `true`，[SqlServerDataSourceOptions.java:190-196](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L190-L196)）。
- `isParallelMetadataSource()` 返回 `false`（单事务日志流，schema 变更事件不会出现在不同分区上）。
- 构造时 `sqlServerSourceConfig = configFactory.create(0)`（[L49-55](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSource.java#L49-L55)）。

`SqlServerPipelineSource` 继承 `SqlServerSourceBuilder.SqlServerIncrementalSource<Event>`，只重写 `createRecordEmitter` 返回 `SqlServerPipelineRecordEmitter`（[SqlServerPipelineSource.java:43-68](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerPipelineSource.java#L43-L68)）：

```java
// SqlServerPipelineSource.java:56-67（节选）
@Override
protected RecordEmitter<SourceRecords, Event, SourceSplitState> createRecordEmitter(
        SourceConfig sourceConfig, SourceReaderMetrics sourceReaderMetrics) {
    SqlServerSourceConfig sqlServerSourceConfig = (SqlServerSourceConfig) sourceConfig;
    SqlServerDialect sqlServerDialect = (SqlServerDialect) dataSourceDialect;
    return new SqlServerPipelineRecordEmitter<>(
            deserializationSchema, sourceReaderMetrics, sqlServerSourceConfig,
            offsetFactory, sqlServerDialect);
}
```

`SqlServerMetadataAccessor`（[SqlServerMetadataAccessor.java:34-100](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerMetadataAccessor.java#L34-L100)）把 `MetadataAccessor` 的 `listNamespaces` / `listSchemas` / `listTables` / `getTableSchema` 全部委托给 `SqlServerSchemaUtils`；`namespace`（数据库）为 `null` 时 `listSchemas`/`listTables` 使用配置的 `databaseList.get(0)`（[L63-76](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerMetadataAccessor.java#L63-L76)），无配置库时抛 `ValidationException`。

### 7.2 配置项与 YAML 示例

官方 Pipeline 文档示例（[sqlserver.md:68-90](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md#L68-L90)）：

```yaml
source:
   type: sqlserver
   name: SQL Server Source
   hostname: 127.0.0.1
   port: 1433
   username: root
   password: 123456
   # The database must be a single fixed name; schema and table support regex to match multiple tables.
   tables: inventory.dbo.\.*
   schema-change.enabled: true

sink:
  type: doris
  name: Doris Sink
  fenodes: 127.0.0.1:8030
  username: root
  password: 123456

pipeline:
   name: SQL Server to Doris Pipeline
   parallelism: 4
```

`SqlServerDataSourceOptions` 选项（[SqlServerDataSourceOptions.java:29-238](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L29-L238)）：

| 选项 | 默认值 | 说明 | 行号 |
| --- | --- | --- | --- |
| `hostname` | 必填 | 主机名/ IP | [L31-35](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L31-L35) |
| `port` | `1433` | 端口 | [L37-41](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L37-L41) |
| `username` / `password` | 必填 | 连接凭据 | [L43-55](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L43-L55) |
| `tables` | 必填 | `database.schema.table` 三段式；**数据库必须是同一个固定字面量名**，schema/table 支持正则；逗号分隔，正则中的逗号用 `\` 转义，`.` 是分隔符（正则内匹配任意字符需 `\.`） | [L57-68](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L57-L68) |
| `tables.exclude` | 无 | 在 `tables` 结果中排除，规则同上且必须同库（`@Experimental`） | [L198-210](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L198-L210) |
| `schema-change.enabled` | `true` | 是否下发 schema 变更事件（`@Experimental`） | [L190-196](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L190-L196) |
| `server-time-zone` | 无 | 服务端时区；未设置时用 `ZoneId.systemDefault()` 并打 warn（与 SQL 表工厂默认 `UTC` **不同**） | [L70-76](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L70-L76)、[SqlServerDataSourceFactory.java:422-433](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L422-L433) |
| `scan.incremental.snapshot.chunk.key-column` | 无 | chunk key 列（文档说明必须是主键列） | [L78-85](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L78-L85) |
| `scan.incremental.snapshot.chunk.size` | `8096` | 每个 chunk 的行数 | [L87-92](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L87-L92) |
| `scan.snapshot.fetch.size` | `1024` | 快照 JDBC fetch size | [L94-99](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L94-L99) |
| `connect.timeout` / `connection.pool.size` / `connect.max-retries` | `30s` / `20` / `3` | 连接控制 | [L101-119](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L101-L119) |
| `scan.startup.mode` | `initial` | `initial` / `latest-offset` / `snapshot` / `timestamp` | [L121-127](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L121-L127) |
| `scan.startup.timestamp-millis` | 无 | `timestamp` 模式必填 | [L129-134](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L129-L134) |
| `scan.incremental.snapshot.backfill.skip` | `false` | 跳过快照回填（at-least-once） | [L136-141](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L136-L141) |
| `chunk-meta.group.size` | `1000` | 快照元数据分组大小（`@Experimental`） | [L146-152](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L146-L152) |
| `chunk-key.even-distribution.factor.upper-bound` / `lower-bound` | `1000.0` / `0.05` | 均匀分布因子上下界（`@Experimental`，兼容旧键 `split-key.*`） | [L154-178](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L154-L178) |
| `scan.incremental.close-idle-reader.enabled` | `false` | 快照结束后关闭空闲 reader（`@Experimental`，FLIP-147） | [L180-188](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L180-L188) |
| `metadata.list` | 无 | 透传到下游的元数据键：`database_name,schema_name,table_name,op_ts` | [L212-219](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L212-L219) |
| `scan.incremental.snapshot.unbounded-chunk-first.enabled` | `true` | 优先分配无上界 chunk（默认 `true`；与旧 Pipeline 行为兼容需显式设 `false`） | [L221-228](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L221-L228)、[sqlserver.md:273](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md#L273) |
| `scan.newly-added-table.enabled` | `false` | 从 savepoint/checkpoint 恢复时扫描新增表 | [L230-237](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L230-L237) |
| `debezium.*` | 无 | 透传 Debezium 属性（工厂用 `validateExcept` 放行前缀） | [SqlServerDataSourceFactory.java:98-99](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L98-L99) |
| `jdbc.properties.*` | 无 | 自定义 JDBC URL 属性，合并为 `debezium.database.<prop>` | [SqlServerDataSourceFactory.java:201-208](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L201-L208) |

> 与 SQL 表工厂相比，Pipeline 工厂的 `optionalOptions` **没有**暴露 `scan.incremental.snapshot.metadata.release.enabled` 与 `scan.rate-limit.records-per-second`（[SqlServerDataSourceFactory.java:244-268](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L244-L268)），这两项只存在于 `SqlServerTableFactory` / `SqlServerSourceBuilder`。

**`SqlServerDataSourceFactory` 启动流程**（[SqlServerDataSourceFactory.java:96-199](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L96-L199)）：

1. `FactoryHelper.validateExcept("jdbc.properties", "debezium")`，读取必填项 `hostname` / `username` / `password` / `tables`（[L234-242](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L234-L242)）与各可选项。
2. 数值校验：`chunk.size > 1`、`chunk-meta.group.size > 1`、`fetch.size > 1`、`pool.size > 1`、`max.retries > 0`、分布因子上下界（[L131-137](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L131-L137)、[L288-360](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L288-L360)）。
3. `getValidateDatabaseName(tables)`（[L371-415](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L371-L415)）：把 `tables` 按逗号/点拆分（`Predicates.RegExSplitterByComma` / `RegExSplitterByDot`），要求每项严格三段 `database.schema.table`、数据库名非空且长度 ≤ 128、所有项数据库名一致；返回这个唯一的库名。
4. 构建 `SqlServerSourceConfigFactory`：`databaseList(databaseName)`、`tableList(".*\\..*")`（先占位）、`debeziumProperties(getDebeziumProperties(configMap))`（`debezium.*` 透传 + `jdbc.properties.*` 合并）、其余快照/连接/回填选项（[L143-167](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L143-L167)）。
5. `configFactory.create(0)` 后 **`validateSqlServerAgentRunning(sourceConfig)`**（Agent 未运行直接失败，[L169-170](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L169-L170)）。
6. 用 `SqlServerSchemaUtils.listTables(sourceConfig, null, null)` 列出库中实际存在的表，`Selectors.SelectorsBuilder().includeTables(tables)` 匹配后映射为 `schema.table` 形式（[L275-286](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L275-L286)）；无匹配抛 `IllegalArgumentException("Cannot find any table by the option 'tables' = ...")`。
7. `tables.exclude` 非空时同理匹配并 `removeAll`；排除后为空抛 `IllegalArgumentException("Cannot find any table with by the option 'tables.exclude' = ...")`（[L180-192](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L180-L192)）。
8. `configFactory.tableList(capturedTables)` 把最终表清单写成 `schema.table` 列表（Debezium `table.include.list` 语义是 `schema.table`，不含库名）。
9. `metadata.list` 由 `listReadableMetadata` 校验并转换为枚举列表，未知键抛 `IllegalArgumentException("[...] cannot be found in SQL Server metadata.")`（[L210-232](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L210-L232)）。
10. 返回 `new SqlServerDataSource(configFactory, readableMetadataList)`。

单测 `SqlServerDataSourceFactoryTest` 覆盖上述校验：默认回填/无界 chunk 选项、无匹配表、排除表、排除全部、缺必填项、未知/可选选项、chunk key 选项、timestamp 启动与缺时间戳、`jdbc.properties` 透传、跨库/格式错误（[SqlServerDataSourceFactoryTest.java:64-380](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/test/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactoryTest.java#L64-L380)）。

### 7.3 启动读取位置与 SQL 表工厂对比

`scan.startup.mode` 合法值与行为（Pipeline 文档 [sqlserver.md:311-318](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md#L311-L318)，映射见 [SqlServerDataSourceFactory.java:298-336](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L298-L336)）：

| 模式 | 增量快照框架中的含义 | `snapshot.mode`（Debezium） | 起点 / 行为 |
| --- | --- | --- | --- |
| `initial`（默认） | `StartupOptions.initial()`：`HybridSplitAssigner` + 快照 + 主变更流 | `initial` | 快照 split 各自 LOW/HIGH + 回填；主变更流 `min(HIGH)` 之后 |
| `latest-offset` | `StartupOptions.latest()`：stream-only（`StreamSplitAssigner`） | `schema_only` | `displayCurrentOffset` = 当前 `getMaxTransactionLsn`；从该 LSN 闭区间开始读（首迭代不递增） |
| `snapshot` | `StartupOptions.snapshot()`：`BOUNDED`，只快照 | `initial_only` | 快照 + 回填；`HybridSplitAssigner` 的 `stoppingOffset = max(HIGH)`；`executeIteration` 直接返回 `false` 不读 CDC 表（Pipeline / DataStream 支持，SQL 表工厂不支持） |
| `timestamp` | `StartupOptions.timestamp(ms)`：stream-only | `schema_only` | `LsnFactory.createTimestampOffset(ms)`：`fn_cdc_map_time_to_lsn('smallest greater than or equal', ms)`，无映射回退当前最大 LSN（5.2） |

SQL 表工厂（`connector = 'sqlserver-cdc'`）与 Pipeline 的差异：

| 对比项 | SQL 表工厂 `SqlServerTableFactory` | Pipeline `SqlServerDataSourceFactory` |
| --- | --- | --- |
| 标识 | `sqlserver-cdc`（[SqlServerTableFactory.java:61](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L61)） | `sqlserver`（[SqlServerDataSourceFactory.java:94](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L94)） |
| 表粒度 | 单表：`database-name` + `table-name`（如 `dbo.orders`） | 多表：`tables` 三段式规则 + `tables.exclude` |
| 启动模式 | `initial` / `latest-offset` / `timestamp`（无 `snapshot`） | `initial` / `latest-offset` / `snapshot` / `timestamp` |
| `server-time-zone` 默认值 | `UTC`（[SqlServerTableFactory.java:100-104](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L100-L104)） | 未设置 → `ZoneId.systemDefault()` + warn（[SqlServerDataSourceFactory.java:422-433](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L422-L433)） |
| 并行开关 | `scan.incremental.snapshot.enabled` 决定走增量框架还是 legacy `SqlServerSource` | 恒为增量快照框架 |
| legacy 限制 | `timestamp` 与 `scan.rate-limit.records-per-second` 要求 `scan.incremental.snapshot.enabled=true`；`scan.startup.mode` 与 `debezium.snapshot.mode` 不要同时配置（官方文档 [sqlserver-cdc.md:383](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L383)） | 无 legacy 路径 |
| 元数据列 | `SqlServerReadableMetadata`：`table_name` / `schema_name` / `database_name` / `op_ts`（`TIMESTAMP_LTZ(3)`；快照记录为 0；Converter 从 source struct 读取，[SqlServerReadableMetadata.java:32-123](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerReadableMetadata.java#L32-L123)） | 同名键，经 `metadata.list` 配置，`SqlServerEventDeserializer.getMetadata` 以字符串写入事件 `meta`（`op_ts` 为毫秒字符串，[SqlServerEventDeserializer.java:170-189](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerEventDeserializer.java#L170-L189)） |
| 特有选项 | `scan.incremental.snapshot.metadata.release.enabled`、`scan.rate-limit.records-per-second`、`scan.incremental.snapshot.unbounded-chunk-first.enabled`（默认 true）、`scan.incremental.snapshot.backfill.skip`（默认 false）等（[SqlServerTableFactory.java:228-250](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L228-L250)） | 无 metadata release / rate limit；其余与 base 一致 |
| 运行形态 | `SqlServerTableSource` 根据开关返回 `SourceProvider.of(SqlServerIncrementalSource)` 或 `SourceFunctionProvider.of(DebeziumSourceFunction)`（[SqlServerTableSource.java:156-217](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableSource.java#L156-L217)） | `FlinkSourceProvider.of(SqlServerPipelineSource)` |

---

## 8. 前置条件与注意事项

- **启用 CDC 与 Agent**：数据库需执行 `sys.sp_cdc_enable_db`，每个捕获表执行 `sys.sp_cdc_enable_table`；**SQL Server Agent 必须运行**（capture job / clean job 依赖它）。SQL 文档前置条件见 [sqlserver-cdc.md:54-86](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L54-L86)，Pipeline 文档见 [sqlserver.md:32-62](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md#L32-L62)；Pipeline 工厂启动时会显式校验 Agent 状态（[SqlServerSchemaUtils.java:70-86](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L70-L86)），流式循环在拿不到最大 LSN 时给出 `Please ensure that the SQL Server Agent is running` 警告（[SqlServerStreamingChangeEventSource.java:216-220](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L216-L220)）。
- **版本与权限**：legacy 校验要求 SQL Server 版本 ≥ 11（2012）（[SqlServerValidator.java:69-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerValidator.java#L69-L80)）；捕获表需要 `db_owner` 或 `@role_name` 授权（官方文档）。
- **单库限制**：
  - `SqlServerSourceConfigFactory` 把 `database.dbname` 固定为 `databaseList.get(0)`，流式只读取这一个库的 CDC 表（[SqlServerSourceConfigFactory.java:76](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L76)）；
  - Pipeline 的 `tables` 要求所有规则属于同一个字面量数据库（否则工厂报 `not all table names have the same database name`，[SqlServerDataSourceFactory.java:371-415](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L371-L415)；文档 Limitations 见 [sqlserver.md:472-477](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md#L472-L476)）。
- **CDC 清理窗口**：CDC clean job 按保留期清理变更表与 `lsn_time_mapping`。作业停机时间过长或消费落后导致保存的 LSN 早于 `sys.fn_cdc_get_min_lsn('<capture_instance>')` 时，连接器不会静默跳过，而是抛包含处置建议的 313 错误（3.5、4.9）；需要重做快照或手工推进位点。
- **捕获延迟与回填**：SQL Server 捕获进程异步落变更表，快照窗口内提交的事务在回填查询时可能尚未出现在变更表；启用回填的两个 IT 用例因 FLINK-34833 被禁用（4.4、4.6）。`scan.incremental.snapshot.backfill.skip=true` 可绕过回填但语义降级为 at-least-once（[sqlserver-cdc.md:268-278](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L268-L278)）。
- **单一变更流**：SQL Server 只有一个事务日志流，增量阶段 schema 变更事件不会分布在不同分区（`SqlServerDataSource.isParallelMetadataSource()` 返回 `false`，[SqlServerDataSource.java:80-85](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSource.java#L80-L85)）；快照 split 可并行，但全局 `stream-split` 只分配给一个 reader（官方文档亦说明「Single Thread Reading」：[sqlserver-cdc.md:385-387](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L385-L387)）。
- **主键与 chunk key**：
  - 默认用主键首列切分；`SqlServerSourceFetchTaskContext.getSplitType` 使用 `SqlServerUtils.getSplitColumn`，要求**表有主键且 chunk key 属于主键**，否则在回填合并 / `shouldEmit` 的 split key 优化分支抛 `ValidationException`（4.4、4.8，[SqlServerUtils.java:126-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L126-L154)）。官方 SQL 文档声称 3.4.0 起支持无主键表（需配置 `scan.incremental.snapshot.chunk.key-column`），Pipeline 文档则明确「must be a primary key column」；二者与源码存在出入，按静态推导：无主键表仅在无快照窗口 DML / 跳过回填等不触发回填合并与 split key 过滤的路径可能工作。
  - 非主键 chunk key 的官方 Warning（同一行在两个并发 split 间移动导致数据不一致，[sqlserver-cdc.md:474-496](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L474-L496)）仍然成立；且源码的 `getSplitColumn` 约束会使这种配置在快照窗口有 DML 时直接失败。
- **时间类型**：SQL Server `timestamp`/`rowversion` 不是时间而是行版本二进制，映射为 `BYTES`；`datetimeoffset` 映射为 `TIMESTAMP_LTZ`；`datetime`→`TIMESTAMP(3)`、`datetime2`→`TIMESTAMP(scale)`、`smalldatetime`→`TIMESTAMP(0)`（6.3）。`server-time-zone` 必须与 SQL Server 会话时区一致：它影响 `datetimeoffset` 等值的解释与 `TIMESTAMP` 启动模式的时间戳→LSN 映射（5.2）；SQL 表工厂默认 `UTC`，Pipeline 默认系统时区并告警（7.3）。
- **`tables` 规则写法**：`tables` 中 `.` 是 `database/schema/table` 的分隔符，schema/table 中的正则点号要写成 `\.`；正则里的逗号用 `\` 转义（[SqlServerDataSourceOptions.java:57-68](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java#L57-L68)）。`table.include.list` 最终只包含 `schema.table`，数据库名通过 `database.dbname` 指定。
- **大小写**：`SqlServerDialect.isDataCollectionIdCaseSensitive` 返回 `true`（[SqlServerDialect.java:77-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L77-L80)），而 SQL Server 默认排序规则通常大小写不敏感——表/列名大小写与配置不一致时（正则、`table.include.list`、`chunk.key-column` 名称）可能匹配失败，建议按实际 DDL 大小写书写。
- **可选参数限制**：`scan.incremental.snapshot.metadata.release.enabled`（FLINK-40697）默认 `false`，开启后会在一轮成功 checkpoint 后释放 coordinator 上的快照元数据，减少 JobManager 内存；与 `scan.newly-added-table.enabled` 互斥（同时开启在构建配置时失败，[SqlServerSourceConfigFactoryTest.java:50-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/test/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactoryTest.java#L50-L69)），且关闭 checkpoint 时该选项无效（官方文档 [sqlserver-cdc.md:240-245](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L240-L245)）。
- **Flink 2.x 限速**：`scan.rate-limit.records-per-second` 仅 Flink 2.x 且仅增量快照启用时生效（[SqlServerTableFactory.java:159-169](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L159-L169)）；流式阶段限速可能落后于 CDC 清理窗口，带来 313 风险。
- **legacy 路径**：`scan.incremental.snapshot.enabled=false` 时走 `SqlServerSource`（`DebeziumSourceFunction`），只支持 `initial` / `latest-offset`，快照期间无法做 checkpoint（官方文档 [sqlserver-cdc.md:334-345](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L334-L345)），新特性（timestamp、回填、元数据释放、限速）均不可用。
- **Pipeline 兼容性**：为保持旧 Pipeline 版本行为，官方文档建议显式配置 `scan.incremental.snapshot.backfill.skip: true` 与 `scan.incremental.snapshot.unbounded-chunk-first.enabled: false`（[sqlserver.md:273](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md#L273)）；当前 Pipeline 默认值是 `backfill.skip=false`、`unbounded-chunk-first=true`。

---

## 9. 源码索引

| 文件 | 作用 | 关键行 |
| --- | --- | --- |
| [`SqlServerSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java) | 旧版 SourceFunction 构建器（`@Deprecated`） | [L34-158](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerSource.java#L34-L158) |
| [`SqlServerValidator.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerValidator.java) | legacy 启动校验（版本 ≥ 11、库启用 CDC） | [L37-93](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/SqlServerValidator.java#L37-L93) |
| [`SqlServerSourceBuilder.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java) | 增量快照 Source 构建器 | [L40-282](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSourceBuilder.java#L40-L282) |
| [`SqlServerSourceConfigFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java) | Debezium 属性与 `snapshot.mode` 映射 | [L40-51](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L40-L51)、[L53-135](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfigFactory.java#L53-L135) |
| [`SqlServerSourceConfig.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfig.java) | Source 配置、`SqlServerConnectorConfig` | [L34-99](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/config/SqlServerSourceConfig.java#L34-L99) |
| [`SqlServerDialect.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java) | 方言：连接/表发现/切分/FetchTask/当前 LSN | [L51-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerDialect.java#L51-L175) |
| [`SqlServerChunkSplitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerChunkSplitter.java) | SQL Server 切分钩子 | [L40-82](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerChunkSplitter.java#L40-L82) |
| [`SqlServerSchema.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerSchema.java) | 表结构查询与缓存 | [L36-81](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerSchema.java#L36-L81) |
| [`SqlServerPooledDataSourceFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerPooledDataSourceFactory.java) | JDBC URL 模板 | [L24-35](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/dialect/SqlServerPooledDataSourceFactory.java#L24-L35) |
| [`SqlServerUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java) | 行数估算/切分 SQL/快照 SQL/LSN 工具/UUID 比较 | [L65-124](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L65-L124)、[L126-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L126-L228)、[L408-451](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerUtils.java#L408-L451) |
| [`SqlServerConnectionUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerConnectionUtils.java) | 连接创建与跨库表发现 | [L40-119](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerConnectionUtils.java#L40-L119) |
| [`SqlServerTypeUtils.java`（source）](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerTypeUtils.java) | 切分键 Flink `DataType` 映射 | [L28-86](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/utils/SqlServerTypeUtils.java#L28-L86) |
| [`LsnOffset.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnOffset.java) | LSN 位点模型与比较 | [L29-94](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnOffset.java#L29-L94) |
| [`LsnFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java) | 位点工厂与时间戳 → LSN | [L43-202](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/offset/LsnFactory.java#L43-L202) |
| [`SqlServerScanFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java) | 快照扫描 + 回填任务 | [L59-352](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerScanFetchTask.java#L59-L352) |
| [`SqlServerStreamFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerStreamFetchTask.java) | 流式/回填读取与 END 判定 | [L48-182](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerStreamFetchTask.java#L48-L182) |
| [`SqlServerSourceFetchTaskContext.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java) | FetchTask 上下文（双连接/队列/dispatcher） | [L72-330](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/fetch/SqlServerSourceFetchTaskContext.java#L72-L330) |
| [`SqlServerSchemaChangeEventHandler.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/handler/SqlServerSchemaChangeEventHandler.java) | Schema Change source info 解析 | [L36-50](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/handler/SqlServerSchemaChangeEventHandler.java#L36-L50) |
| [`SqlServerStreamingChangeEventSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java) | Debezium 1.9.8 拷贝：CDC 主循环、capture 实例切换、313 错误 | [L39-61](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L39-L61)、[L154-470](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L154-L470)、[L510-559](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerStreamingChangeEventSource.java#L510-L559) |
| [`SqlServerOffsetContext.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java) | Debezium 1.9.8 拷贝：offset map 与 Loader 补丁 | [L22-26](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L22-L26)、[L80-132](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L80-L132)、[L167-198](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L167-L198) |
| [`SqlServerTableFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java) | SQL 表工厂（`sqlserver-cdc`） | [L59-335](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableFactory.java#L59-L335) |
| [`SqlServerTableSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableSource.java) | SQL 表源（增量/legacy 二选一） | [L58-360](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerTableSource.java#L58-L360) |
| [`SqlServerReadableMetadata.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerReadableMetadata.java) | 可读元数据枚举 | [L32-123](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerReadableMetadata.java#L32-L123) |
| [`SqlServerDeserializationConverterFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerDeserializationConverterFactory.java) | `TIMESTAMP_LTZ` 自定义转换 | [L33-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/org/apache/flink/cdc/connectors/sqlserver/table/SqlServerDeserializationConverterFactory.java#L33-L78) |
| [`SqlServerDataSource.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSource.java) | Pipeline 数据源 | [L38-91](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSource.java#L38-L91) |
| [`SqlServerPipelineSource.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerPipelineSource.java) | Pipeline Source（复用 `SqlServerIncrementalSource`） | [L43-68](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerPipelineSource.java#L43-L68) |
| [`SqlServerEventDeserializer.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerEventDeserializer.java) | 数据变更 + Schema Change 反序列化 | [L53-190](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerEventDeserializer.java#L53-L190) |
| [`SqlServerPipelineRecordEmitter.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/SqlServerPipelineRecordEmitter.java) | `CreateTableEvent` 发射策略 | [L57-205](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/reader/SqlServerPipelineRecordEmitter.java#L57-L205) |
| [`SqlServerDataSourceOptions.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerDataSourceOptions.java) | Pipeline 配置项与默认值 | 全文 |
| [`SqlServerDataSourceFactory.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java) | Pipeline 工厂（表规则/Agent 校验/JDBC 属性透传） | [L90-434](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/factory/SqlServerDataSourceFactory.java#L90-L434) |
| [`SqlServerMetadataAccessor.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerMetadataAccessor.java) | 元数据访问器 | [L34-100](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerMetadataAccessor.java#L34-L100) |
| [`SqlServerSchemaUtils.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java) | Schema 转换/默认值归一化/Agent 校验/表发现 | [L44-326](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerSchemaUtils.java#L44-L326) |
| [`SqlServerTypeUtils.java`（pipeline）](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerTypeUtils.java) | SQL Server → CDC 类型映射 | [L29-171](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/utils/SqlServerTypeUtils.java#L29-L171) |
| [`SqlServerSchemaDataTypeInference.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSchemaDataTypeInference.java) | Debezium Schema 类型推断（沿用父类） | [L28-36](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-sqlserver/src/main/java/org/apache/flink/cdc/connectors/sqlserver/source/SqlServerSchemaDataTypeInference.java#L28-L36) |
| [`AbstractScanFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java) | 快照低/高水位模板 | [L36-216](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L36-L216) |
| [`HybridSplitAssigner.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java) | `createStreamSplit`、snapshot-only 终止位点 | [L169-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L169-L209)、[L296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350) |
| [`StreamSplitAssigner.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/StreamSplitAssigner.java) | stream-only 启动位点 | [L170-210](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/StreamSplitAssigner.java#L170-L210) |
| [`JdbcSourceChunkSplitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java) | 均匀/不均匀切分公共实现 | [L105-140](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L105-L140)、[L334-537](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L334-L537) |
| [`JdbcChunkUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/utils/JdbcChunkUtils.java) | `getSplitColumn`（允许任意列 chunk key） | [L110-138](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/utils/JdbcChunkUtils.java#L110-L138) |
| [`IncrementalSourceScanFetcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java) | 回填合并 `pollWithBuffer` / `pollWithoutBuffer` | [L115-201](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L115-L201)、[L264-277](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L264-L277) |
| [`IncrementalSourceStreamFetcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java) | 增量过滤 `shouldEmit` / 纯流阶段 | [L190-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L285) |
| [`IncrementalSourceRecordEmitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java) | HIGH 入状态、位点推进、事件下发 | [L84-170](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L84-L170) |
| [`IncrementalSourceReader.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java) | 状态快照、上报 finished split、`applySplit` | [L160-195](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L160-L195)、[L527-541](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L527-L541) |
| [`IncrementalSourceEnumerator.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java) | 完成上报/ACK、bounded 关空闲 reader | [L131-221](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L131-L221)、[L327-339](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L327-L339) |
| [`WatermarkEvent.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java) | 水位信号事件协议 | [L32-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L32-L116) |
| [`WatermarkKind.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkKind.java) | 水位枚举 LOW/HIGH/END | [L21-24](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkKind.java#L21-L24) |
| [`JdbcSourceEventDispatcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java) | 水位入队、Schema Change 历史记录封装 | [L182-255](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L182-L255) |
| [`JdbcSourceFetchTaskContext.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java) | 默认 `isRecordBetween` / split key / `rewriteOutputBuffer` / `formatMessageTimestamp` | [L75-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L75-L160) |
| [`Offset.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/offset/Offset.java) | `isAfter` / `isAtOrAfter` 等比较封装 | [L67-81](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/offset/Offset.java#L67-L81) |
| [`StreamSplit.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/StreamSplit.java) | `isSnapshotCompleted` 字段与各构造工厂 | [L55-101](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/StreamSplit.java#L55-L101) |
| [`SnapshotSplitState.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java) | 快照 split 状态（highWatermark） | [L25-56](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java#L25-L56) |
| [`StreamSplitState.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/StreamSplitState.java) | 流 split 状态（startingOffset/tableSchemas） | [L31-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/StreamSplitState.java#L31-L78) |
| [`SourceSplitSerializer.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SourceSplitSerializer.java) | 序列化 `isSnapshotCompleted` | [L111-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SourceSplitSerializer.java#L111-L112)、[L181-198](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SourceSplitSerializer.java#L181-L198) |
| [`EmbeddedFlinkDatabaseHistory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java) | 状态化数据库历史 | [L46-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java#L46-L159) |
| [`IncrementalSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java) | base 枚举器/Reader 创建、boundedness | [L103-210](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L103-L210) |
| [`StartupOptions.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/StartupOptions.java) | 启动模式判定 | [L143-169](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/StartupOptions.java#L143-L169) |
| [`SourceOptions.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java) | 增量快照默认值 | [L28-167](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L28-L167) |
| [`flink-sources/sqlserver-cdc.md`](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md) | 官方 SQL Source 文档（前置条件/限制/类型映射/无主键警告） | [L54-86](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L54-L86)、[L334-496](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L334-L496)、[L518-611](../docs/content/docs/connectors/flink-sources/sqlserver-cdc.md#L518-L611) |
| [`pipeline-connectors/sqlserver.md`](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md) | 官方 Pipeline 文档 | [L32-90](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md#L32-L90)、[L273-470](../docs/content/docs/connectors/pipeline-connectors/sqlserver.md#L273-L470) |

**测试覆盖速览**（供对照源码行为）：

- Source 侧：`SqlServerSourceITCase`（单/多并行度、TM/JM failover、LATEST_OFFSET/TIMESTAMP 启动、skip backfill 断言、无主键命名用例、元数据释放）、`SqlServerConnectorITCase`（SQL 表源全流程、全类型、元数据列、复合主键 chunk key）、`SqlServerScanFetchTaskTest`（快照扫描并发 DML、回填、datetime 主键）、`SqlServerStreamingChangeEventSourceTest`（313 错误信息）、`SqlServerSourceConfigFactoryTest`（timestamp 映射、release 与 newly-added-table 互斥）、`SQLServerUUIDComparatorTest`（GUID 排序）、`SqlServerTableFactoryTest`（选项与校验）、`SqlServerTimezoneITCase`。
- Pipeline 侧：`SqlServerPipelineITCase`（initial / snapshot-only）、`SqlServerParallelizedPipelineITCase`、`SqlServerFullTypesITCase`（全类型/时间精度/流式更新）、`SqlServerOnlineSchemaMigrationITCase`（在线 schema 迁移）、`SqlServerMetadataAccessorITCase`（命名空间/schema/表/元数据）、`SqlServerPipelineNewlyAddedTableITCase`（新增表）、`SqlServerPipelineSavepointRestoreITCase`（savepoint 恢复）、`SqlServerTablePatternMatchingITCase`（表规则匹配）、`SqlServerPipelineRecordEmitterTest`、`SqlServerEventDeserializerTest`、`SqlServerDataSourceFactoryTest`、`SqlServerSchemaUtilsTest`、`SqlServerTypeUtilsTest`。
- E2E：`flink-cdc-source-e2e-tests` 的 `SqlServerE2eITCase` 与 `flink-cdc-pipeline-e2e-tests` 的 `SqlServerE2eITCase`。
