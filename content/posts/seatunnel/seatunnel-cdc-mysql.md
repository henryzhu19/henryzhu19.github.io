---
title: "SeaTunnel CDC 分册（一）：MySQL-CDC 深度解析"
date: 2026-12-15T21:59:53+08:00
lastmod: 2026-12-15T21:59:53+08:00
draft: false
categories: ["SeaTunnel"]
tags: ["SeaTunnel", "MySQL", "CDC", "源码"]
series: ["SeaTunnel CDC 源码解析"]
order: 2
ShowToc: false
---
> **文档编号**：v1  
> **创建日期**：2026-12-15  
> **分册说明**：本文是主文档 [SeaTunnel_CDC原理与流程_MySQL_PostgreSQL_Oracle_v1.md](/posts/seatunnel/seatunnel-cdc-overview/) 的 **MySQL 分册**，聚焦 MySQL-CDC 的细粒度源码分析（重点：`exactly_once` 回填）。共享基座、PostgreSQL、Oracle 与横向对比见主文档。  
> **代码基线**：`apache/seatunnel` `dev` 分支，提交 `b2bb2f8d7`（2025-08-20），版本 `2.3.12-SNAPSHOT`  
> **链接约定**：源码链接使用绝对路径 Markdown 链接（指向本机 `D:/Seatunnal/seatunnel` 代码），行号以基线提交为准；代码片段均为标注了省略的节选

| 版本 | 日期 | 变更说明 |
|---|---|---|
| v1 | 2026-12-15 | 初版：MySQL-CDC 配置装配、切分、快照、exactly_once 回填、binlog 增量、DDL、恢复、排障 |

---

## 目录

- [第 1 章 定位、调用链与源码地图](#第-1-章-定位调用链与源码地图)
  - [1.1 端到端数据路径](#11-端到端数据路径)
  - [1.2 核心类与源码地图](#12-核心类与源码地图)
  - [1.3 关键配置项](#13-关键配置项)
- [第 2 章 配置装配与上下文构建](#第-2-章-配置装配与上下文构建)
  - [2.1 MySqlSourceConfigFactory：Debezium 属性清单](#21-mysqlsourceconfigfactorydebezium-属性清单)
  - [2.2 MySqlSourceFetchTaskContext.configure 的处理步骤](#22-mysqlsourcefetchtaskcontextconfigure-的处理步骤)
  - [2.3 连接生命周期与资源释放](#23-连接生命周期与资源释放)
- [第 3 章 快照分片与扫描](#第-3-章-快照分片与扫描)
  - [3.1 切分列的选取](#31-切分列的选取)
  - [3.2 MySQL 切分 SQL 与边界语义](#32-mysql-切分-sql-与边界语义)
  - [3.3 low/high watermark 的获取](#33-lowhigh-watermark-的获取)
  - [3.4 快照扫描与 SourceRecord 产出](#34-快照扫描与-sourcerecord-产出)
- [第 4 章 exactly_once 回填（重点）](#第-4-章-exactly_once-回填重点)
  - [4.1 问题定义：为什么快照需要回填](#41-问题定义为什么快照需要回填)
  - [4.2 回填任务的构造](#42-回填任务的构造)
  - [4.3 有界 binlog 读取](#43-有界-binlog-读取)
  - [4.4 ScanFetcher 的归并算法](#44-scanfetcher-的归并算法)
  - [4.5 rewriteOutputBuffer：主键级合并](#45-rewriteoutputbuffer主键级合并)
  - [4.6 增量起点与 shouldEmit 过滤](#46-增量起点与-shouldemit-过滤)
  - [4.7 完整时序图](#47-完整时序图)
  - [4.8 边界情况清单](#48-边界情况清单)
  - [4.9 成本、内存与调优](#49-成本内存与调优)
  - [4.10 与非 exactly_once 的语义对比](#410-与非-exactly_once-的语义对比)
- [第 5 章 增量阶段：binlog 读取](#第-5-章-增量阶段binlog-读取)
  - [5.1 MySqlBinlogFetchTask 的启动](#51-mysqlbinlogfetchtask-的启动)
  - [5.2 事件流与反序列化](#52-事件流与反序列化)
  - [5.3 GTID 修复与恢复](#53-gtid-修复与恢复)
  - [5.4 BinlogOffset 字段与比较规则](#54-binlogoffset-字段与比较规则)
  - [5.5 stop.mode 的实际行为（代码观察）](#55-stopmode-的实际行为代码观察)
- [第 6 章 Schema 演进（DDL）](#第-6-章-schema-演进ddl)
  - [6.1 捕获与解析](#61-捕获与解析)
  - [6.2 应用、重建转换器与发送](#62-应用重建转换器与发送)
  - [6.3 流内顺序：SchemaChangeStreamSplitter](#63-流内顺序schemachangestreamsplitter)
  - [6.4 限制](#64-限制)
- [第 7 章 恢复与容错](#第-7-章-恢复与容错)
  - [7.1 Checkpoint 状态组成](#71-checkpoint-状态组成)
  - [7.2 快照阶段恢复](#72-快照阶段恢复)
  - [7.3 增量阶段恢复](#73-增量阶段恢复)
  - [7.4 表结构历史恢复](#74-表结构历史恢复)
- [第 8 章 端到端示例、排障与调优](#第-8-章-端到端示例排障与调优)
  - [8.1 一条 UPDATE 在 exactly_once 下的完整轨迹](#81-一条-update-在-exactly_once-下的完整轨迹)
  - [8.2 常见问题与排查](#82-常见问题与排查)
  - [8.3 调优清单](#83-调优清单)
- [附录 A 源码索引](#附录-a-源码索引)
- [附录 B 关键配置速查](#附录-b-关键配置速查)

---

# 第 1 章 定位、调用链与源码地图

## 1.1 端到端数据路径

MySQL-CDC（`MySQL-CDC`）的实现 = **Debezium `MySqlConnector`（binlog）+ SeaTunnel 增量快照框架**。Source 类 [MySqlIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java#L58) 继承 `IncrementalSource<T, JdbcSourceConfig>`，实现 `SupportParallelism` 与 `SupportSchemaEvolution`。

```mermaid
flowchart TD
    A["MySqlIncrementalSource"] --> B["createEnumerator<br/>discoverDataCollections"]
    A --> C["createReader(subtask)"]

    B --> D["HybridSplitAssigner<br/>INITIAL 模式"]
    D --> D1["SnapshotSplitAssigner"]
    D --> D2["IncrementalSplitAssigner"]
    D1 --> E["MySqlChunkSplitter.generateSplits"]
    E --> F["SnapshotSplit: pk 区间 + low/high watermark"]

    C --> G["IncrementalSourceReader"]
    G --> H["IncrementalSourceSplitReader"]
    H -->|SnapshotSplit| I["IncrementalSourceScanFetcher"]
    I --> J["MySqlSnapshotFetchTask"]
    J --> J1["MySqlSnapshotSplitReadTask<br/>low / snapshot SELECT / high"]
    J -->|exactly_once 且 low != high| J2["MySqlBinlogSplitReadTask<br/>有界回填 [low, high]"]
    J1 --> Q["ChangeEventQueue"]
    J2 --> Q
    Q --> I
    I -->|"合并后的 SourceRecords"| EM["IncrementalSourceRecordEmitter"]

    H -->|IncrementalSplit| K["IncrementalSourceStreamFetcher"]
    K --> L["MySqlBinlogFetchTask"]
    L --> M["MySqlStreamingChangeEventSource<br/>BinaryLogClient"]
    M --> Q2["ChangeEventQueue"]
    Q2 --> K
    K -->|"shouldEmit 过滤后的 SourceRecords"| EM

    EM --> DS["SeaTunnelRowDebeziumDeserializeSchema / DebeziumJsonDeserializeSchema"]
    DS --> ROW["SeaTunnelRow / SchemaChangeEvent"]
```

关键调用链（方法级）：

```text
IncrementalSource.createEnumerator
  ├─ MySqlDialect.discoverDataCollections            // 表发现
  ├─ StartupMode.INITIAL ? HybridSplitAssigner : IncrementalSplitAssigner
  └─ SnapshotSplitAssigner.getNext
       └─ MySqlChunkSplitter.generateSplits(tableId) // 切分
            └─ AbstractJdbcSourceChunkSplitter.generateSplits

IncrementalSource.createReader(subtask)
  ├─ MySqlSourceConfigFactory.create(subtask)         // 分配唯一 server-id
  └─ IncrementalSourceReader
       ├─ IncrementalSourceSplitReader.checkSplitOrStartNext
       │    ├─ MySqlSnapshotFetchTask.execute
       │    │    ├─ MySqlSnapshotSplitReadTask.execute      // low -> SELECT -> high
       │    │    └─ (exactly_once) MySqlBinlogSplitReadTask // 回填
       │    └─ MySqlBinlogFetchTask.execute
       │         └─ MySqlStreamingChangeEventSource.execute
       ├─ IncrementalSourceScanFetcher.pollSplitRecordsIfExactlyOnce  // 归并
       ├─ IncrementalSourceStreamFetcher.shouldEmit                  // 过滤
       └─ IncrementalSourceRecordEmitter.emitRecord
            └─ SeaTunnelRowDebeziumDeserializeSchema.deserialize
```

## 1.2 核心类与源码地图

| 类 | 职责 | 关键入口 |
|---|---|---|
| `MySqlIncrementalSource` | 组装配置工厂、方言、OffsetFactory、反序列化器 | [MySqlIncrementalSource.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java) |
| `MySqlIncrementalSourceFactory` | `OptionRule` 校验与创建/恢复 Source | [MySqlIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSourceFactory.java) |
| `MySqlSourceConfigFactory` | 把 SeaTunnel 配置翻译成 Debezium 属性 | [MySqlSourceConfigFactory.java:55](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/config/MySqlSourceConfigFactory.java#L55) |
| `MySqlDialect` | 表发现、表结构、切分器、FetchTask 工厂 | [MySqlDialect.java:53](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlDialect.java#L53) |
| `MySqlChunkSplitter` | MySQL 的 min/max、采样、近似行数 SQL | [MySqlChunkSplitter.java:39](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/enumerator/MySqlChunkSplitter.java#L39) |
| `MySqlSourceFetchTaskContext` | 每个 split 的 Debezium 运行环境 | [MySqlSourceFetchTaskContext.java:83](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L83) |
| `MySqlSnapshotFetchTask` | 快照读取 + exactly_once 回填调度 | [MySqlSnapshotFetchTask.java:44](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotFetchTask.java#L44) |
| `MySqlSnapshotSplitReadTask` | low/high watermark + 分片 `SELECT` 扫描 | [MySqlSnapshotSplitReadTask.java:66](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotSplitReadTask.java#L66) |
| `MySqlBinlogFetchTask` | 增量分片读取；内部类 `MySqlBinlogSplitReadTask` 支持有界回填 | [MySqlBinlogFetchTask.java:54](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L54) |
| `BinlogOffset` / `BinlogOffsetFactory` | 位点模型与构造 | [BinlogOffset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/offset/BinlogOffset.java) |
| `MySqlSchemaChangeResolver` + `CustomMySqlAntlrDdlParser` | DDL → `AlterTableColumnsEvent` | [MySqlSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSchemaChangeResolver.java#L32) |
| `io.debezium.connector.mysql.MySqlStreamingChangeEventSource` / `GtidUtils` | 从 Debezium 1.9.8 复制并修改的 binlog 流式读取 / GTID 修复 | [MySqlStreamingChangeEventSource.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/MySqlStreamingChangeEventSource.java#L99) / [GtidUtils.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/GtidUtils.java#L38) |
| `MySqlUtils` / `MySqlConnectionUtils` | 分片 SQL、采样、`SHOW MASTER STATUS` | [MySqlUtils.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlUtils.java) / [MySqlConnectionUtils.java:89](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlConnectionUtils.java#L89) |

## 1.3 关键配置项

`MySqlIncrementalSourceFactory.optionRule()`（[MySqlIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSourceFactory.java)）定义：

| 类别 | 选项 |
|---|---|
| 必填 | `username`、`password`、`url` |
| 二选一（互斥） | `table-names` 与 `table-pattern` |
| 可选 | `database-names`、`server-id`、`server-time-zone`、`connect-timeout-ms`、`connect-max-retries`、`connection-pool-size`、`chunk-key.even-distribution.factor.lower-bound`、`chunk-key.even-distribution.factor.upper-bound`、`sample-sharding.threshold`、`inverse-sampling.rate`、`table-names-config`、`schema-changes.enabled`、`int-type-narrowing` |
| 可选 | `startup.mode`、`stop.mode` |
| 条件：`startup.mode=initial` | `exactly_once` |
| 条件：`startup.mode=specific` | `startup.specific-offset.file`、`startup.specific-offset.pos` |
| 条件：`stop.mode=specific` | `stop.specific-offset.file`、`stop.specific-offset.pos` |

代码实际可选模式（[MySqlSourceOptions.java:29](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSourceOptions.java#L29) 与 [MySqlSourceOptions.java:44](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSourceOptions.java#L44)）：

| 选项 | 默认 | 代码允许值 |
|---|---|---|
| `startup.mode` | `INITIAL` | `INITIAL` / `EARLIEST` / `LATEST` / `SPECIFIC` |
| `stop.mode` | `NEVER` | `LATEST` / `SPECIFIC` / `NEVER` |

> `exactly_once` 只允许在 `startup.mode=initial` 下配置（`OptionRule.conditional` 约束）；没有快照阶段就没有回填的意义。

---

# 第 2 章 配置装配与上下文构建

## 2.1 MySqlSourceConfigFactory：Debezium 属性清单

`MySqlIncrementalSource.createSourceConfigFactory`（[MySqlIncrementalSource.java:82](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java#L82)）先调用 `configFactory.serverId(...)`，再 `fromReadonlyConfig(readonlyConfig)`，从 URL 解析 host/port/origin，并注入 `startupConfig` / `stopConfig`。`MySqlSourceConfigFactory.create(int subtaskId)` 在每次创建分片上下文时被调用，核心属性（[MySqlSourceConfigFactory.java:60](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/config/MySqlSourceConfigFactory.java#L60) 起）：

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

| 属性 | 设计意图与影响 |
|---|---|
| `database.server.name = mysql_binlog_source` | Debezium 的逻辑 server 名，决定 `SourceRecord.topic` 前缀与 partition 键 |
| `database.responseBuffering = adaptive` | binlog 客户端读取缓冲策略，兼顾大事务与内存 |
| `EmbeddedDatabaseHistory` + `UUID_subtaskId` | 表结构历史**不落外部存储**，每个 split 上下文用随机实例名注册，避免并行任务互相污染；恢复时由 `registerDatabaseHistory` 重新灌入（见 7.4） |
| `offset.flush.interval.ms = Long.MAX_VALUE` | 关闭 Debezium 自身周期性把 offset 写入 Kafka/文件的机制；SeaTunnel 以 Split State 为唯一真相来源，避免外部位点与 checkpoint 不一致 |
| `tombstones.on.delete=false` | Debezium 默认 DELETE 后会发一条 value=null 的 tombstone；关闭后只发 DELETE 记录 |
| `bigint.unsigned.handling.mode=precise` | 无符号 BIGINT 统一用 `BigDecimal` 表示，避免 `Long` 溢出丢精度 |
| `include.schema.changes` | 绑定 `schema-changes.enabled`；控制 Debezium 是否发 DDL 事件 |
| `database.server.id.range` / `database.server.id` | 若配置了 `server-id`（可为区间），按 `ServerIdRange.getServerId(subtaskId)` 为每个 Reader 分配唯一 server id（[MySqlSourceConfigFactory.java:91](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/config/MySqlSourceConfigFactory.java#L91)） |
| `database.include.list` / `table.include.list` | 分别由 `database-names`/pattern 与 `table-names`/pattern 转换；`table-names-config` 允许按表指定主键与切分列 |
| `debezium` 透传 | 用户 `dbzProperties` 在最后 `props.putAll(props)`，可覆盖以上任意默认值（高级用法，风险自担） |

## 2.2 MySqlSourceFetchTaskContext.configure 的处理步骤

`MySqlSourceFetchTaskContext`（[MySqlSourceFetchTaskContext.java:83](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L83)）在构造时：

1. `createMySqlConnection(sourceConfig.getDbzConfiguration())`：创建 Debezium `MySqlConnection`（JDBC，用于快照与元数据查询）；
2. `createBinaryClient(sourceConfig.getDbzConfiguration())`：创建 `BinaryLogClient`（binlog 协议客户端，初始化阶段不连接）；
3. `metadataProvider = new MySqlEventMetadataProvider()`。

随后 `IncrementalSourceSplitReader` 在切换到某个 split 时调用 `taskContext.configure(split)`（[MySqlSourceFetchTaskContext.java:112](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L112)），按顺序完成：

| 步骤 | 动作 | 说明 |
|---|---|---|
| 1 | `super.registerDatabaseHistory(split, connection)` | 把当前表结构 / 增量分片携带的历史注册到 `EmbeddedDatabaseHistory`（见 7.4） |
| 2 | `connection.isTableIdCaseSensitive()` | 读取 `lower_case_table_names` 语义，初始化 `MySqlDatabaseSchema` |
| 3 | `loadStartingOffsetState(new MySqlOffsetContext.Loader(config), split)` | 从 split 的起始位点加载 `MySqlOffsetContext`；快照分片为 null / 初始位点，增量分片为 `IncrementalSplit.startupOffset` |
| 4 | `validateAndLoadDatabaseHistory(offsetContext, databaseSchema)` | 把历史中的表结构应用到 `databaseSchema`，供 Debezium 事件解析使用 |
| 5 | `new MySqlTaskContextImpl(connectorConfig, databaseSchema, binaryLogClient)` | Debezium 运行时任务上下文（持有 binlog 客户端） |
| 6 | 构造 `ChangeEventQueue<DataChangeEvent>` | 关键分支：`split.isSnapshotSplit() && isExactlyOnce()` → `queueSize = Integer.MAX_VALUE`，否则使用 `max.queue.size`（[MySqlSourceFetchTaskContext.java:136](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L136)） |
| 7 | 构造 `JdbcSourceEventDispatcher` | 注入 `dataCollectionFilter`、`MetadataProvider`、`SchemaNameAdjuster`，把 Debezium 事件转成 `DataChangeEvent` 放入队列 |
| 8 | 构造 metrics 与 `MySqlErrorHandler` | 流式/快照指标与错误处理 |

```java
// MySqlSourceFetchTaskContext.java:133-145（节选，注释为原文）
// If in the snapshot read phase and enable exactly-once, the queue needs to be set to a
// maximum size of `Integer.MAX_VALUE` (buffered a current snapshot all data). otherwise,
// use the configuration queue size.
final int queueSize =
        sourceSplitBase.isSnapshotSplit() && isExactlyOnce()
                ? Integer.MAX_VALUE
                : getSourceConfig().getDbzConnectorConfig().getMaxQueueSize();
this.queue =
        new ChangeEventQueue.Builder<DataChangeEvent>()
                .pollInterval(connectorConfig.getPollInterval())
                .maxBatchSize(connectorConfig.getMaxBatchSize())
                .maxQueueSize(queueSize)
                .maxQueueSizeInBytes(connectorConfig.getMaxQueueSizeInBytes())
                ...
                .build();
```

> 队列容量是理解回填实现的关键：**exactly-once 下快照读取、回填都先写入同一个队列，ScanFetcher 要等到 END watermark 才一次性取走并合并**，生产者不能阻塞，因此把队列容量放成无界（`Integer.MAX_VALUE`）。代价是整片快照 + 回补事件在内存中驻留。

## 2.3 连接生命周期与资源释放

每个 `MySqlSourceFetchTaskContext` 持有一条 JDBC 连接（`MySqlConnection`）和一个 `BinaryLogClient`：

- **快照阶段**：`MySqlSnapshotSplitReadTask` 用 JDBC 连接做 `SHOW MASTER STATUS` 与分片 `SELECT`；回填任务用 JDBC 连接 + `BinaryLogClient` 读 low→high。
- **增量阶段**：`MySqlBinlogFetchTask.execute`（[MySqlBinlogFetchTask.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L63)）给 `BinaryLogClient` 注册生命周期监听：

```java
// MySqlBinlogFetchTask.java:80-95（节选）
sourceFetchContext.getBinaryLogClient().registerLifecycleListener(
        new BinaryLogClient.AbstractLifecycleListener() {
            @Override
            public void onConnect(BinaryLogClient client) {
                try {
                    sourceFetchContext.getConnection().close();
                    log.info("Binlog client connected, closed idle jdbc connection.");
                } catch (SQLException e) {
                    throw new RuntimeException(e);
                }
            }
        });
```

含义：一旦 binlog 客户端连上开始流式读取，不再需要那条 JDBC 连接（快照/表结构查询已完成），主动关闭以释放数据库连接。一个 Reader 并发处理多个 split 时，每个 split 的 Fetcher 用的是**同一个** `MySqlSourceFetchTaskContext`（`IncrementalSourceSplitReader` 复用 `currentFetcher` 与同一个 `taskContext`），所以连接是顺序复用而非并行新增。

`close()` 时会分别关闭 JDBC 连接并 `binaryLogClient.disconnect()`（[MySqlSourceFetchTaskContext.java:171](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L171) 附近）。

---

# 第 3 章 快照分片与扫描

## 3.1 切分列的选取

`AbstractJdbcSourceChunkSplitter.getSplitColumn`（[AbstractJdbcSourceChunkSplitter.java:384](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/splitter/AbstractJdbcSourceChunkSplitter.java#L384) 起）按优先级选择切分列：

1. **用户配置的 `snapshotSplitColumn`**（来自 `table-names-config`，key 为 `tableId.catalog() + "." + tableId.table()`）：
   - 必须在表的唯一键列集合中；不在则 warn 后忽略；
   - 类型必须属于 `TINYINT / SMALLINT / INT / BIGINT / DECIMAL / STRING`（`isEvenlySplitColumn`），否则 warn 后忽略；
   - 满足则直接返回。
2. **主键列**：`dialect.getPrimaryKey(jdbc, tableId)`，遍历主键列，过滤可均匀切分的类型，用 `columnComparable` + `sqlTypePriority` 选优先级最高的列（数值类型优先）。
3. **唯一键列**：`dialect.getUniqueKeys(jdbc, tableId)`，同样规则挑一个。
4. 都没有 → 返回 `null`，回到 `generateSplits`（[AbstractJdbcSourceChunkSplitter.java:64](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/splitter/AbstractJdbcSourceChunkSplitter.java#L64)）：
   - `exactly_once=true` → 抛 `UnsupportedOperationException("Exactly once is enabled, but not found primary key or unique key for table ...")`；
   - 否则创建一个 `splitStart=null, splitEnd=null` 的单分片（全表 `SELECT *`），warn 日志 `No evenly split column found for table ..., use single split ...`。

> 为什么必须是唯一键？快照分片的 `WHERE pk >= start AND pk < end` 若列不唯一，同一行可能在多个分片重复出现（或边界行被漏掉）；回填与 watermark 去重也依赖“主键范围 ↔ 记录”的一一对应。

## 3.2 MySQL 切分 SQL 与边界语义

`MySqlChunkSplitter`（[MySqlChunkSplitter.java:39](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/enumerator/MySqlChunkSplitter.java#L39)）把 SQL 细节委托给 `MySqlUtils`：

| 方法 | SQL（节选） | 用途 |
|---|---|---|
| `queryMinMax`（[MySqlUtils.java:55](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlUtils.java#L55)） | `SELECT MIN(col), MAX(col) FROM tbl` | 确定切分边界 |
| `queryApproximateRowCnt`（[MySqlUtils.java:75](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlUtils.java#L75)） | `USE db; SHOW TABLE STATUS LIKE 'table'` | 第 5 列 `Rows` 作为近似行数 |
| `queryNextChunkMax`（[MySqlUtils.java:195](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlUtils.java#L195)） | `SELECT MAX(col) FROM (SELECT col FROM tbl WHERE col >= ? ORDER BY col ASC LIMIT chunkSize) AS T` | 不均匀分布时“逐步找下一片上界” |
| `skipReadAndSortSampleData`（[MySqlUtils.java:142](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlUtils.java#L142)） | `SELECT col FROM tbl`（流式游标，`fetchSize=Integer.MIN_VALUE`） | 采样分片：每读 `inverseSamplingRate` 行取 1 个样本，由基类排序后生成锚点 |

切分决策（基类 [AbstractJdbcSourceChunkSplitter.java:149](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/splitter/AbstractJdbcSourceChunkSplitter.java#L149)）：

```text
min/max 为空或 min == max            -> 单 chunk（ChunkRange.all()）
distributionFactor = (max-min+1)/rowCount
lower <= factor <= upper             -> splitEvenlySizedChunks
   dynamicChunkSize = max((int)(factor * chunkSize), 1)
else:
   shardCount = (int)(approxRowCnt / chunkSize)
   sampleShardingThreshold < shardCount -> efficientShardingThroughSampling
       （inverseSamplingRate > chunkSize 时本次压到 chunkSize）
   else                                 -> splitUnevenlySizedChunks
```

### 分片扫描 SQL 的边界语义

`MySqlUtils.buildSplitScanQuery`（[MySqlUtils.java:228](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlUtils.java#L228)）与 `buildSplitQuery` 根据是否首/尾分片拼条件，`readTableSplitDataStatement`（[MySqlUtils.java:285](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlUtils.java#L285)）按位置绑定参数：

| 分片 | 条件（`isScanningData=true`，单列主键） | 绑定值 | 实际区间 |
|---|---|---|---|
| 首且尾（仅一片） | 无条件 | 无 | 全表 |
| 首片 | `pk <= ? AND NOT (pk = ?)` | `(end, end)` | `pk < end` |
| 中间片 | `pk >= ? AND NOT (pk = ?) AND pk <= ?` | `(start, end, end)` | `start <= pk < end` |
| 尾片 | `pk >= ?` | `(start)` | `pk >= start` |

多列主键时 `addPrimaryKeyColumnsToCondition` 把每一列的条件用 `AND` 拼接（每列 1~3 个占位符），`primaryKeyNum = splitKeyType.getTotalFields()` 决定参数偏移。这样所有分片两两不重叠且并集覆盖全表，下一片的 `start` 恰好等于上一片的 `end`。

## 3.3 low/high watermark 的获取

`MySqlConnectionUtils.currentBinlogOffset`（[MySqlConnectionUtils.java:89](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlConnectionUtils.java#L89)）：

```java
// MySqlConnectionUtils.java:89-101（节选）
public static BinlogOffset currentBinlogOffset(JdbcConnection jdbc) {
    final String showMasterStmt = "SHOW MASTER STATUS";
    JdbcConnection.ResultSetMapper<BinlogOffset> getCurrentBinlogOffset =
            rs -> {
                final String binlogFilename = rs.getString(1);
                final long binlogPosition = rs.getLong(2);
                final String gtidSet =
                        rs.getMetaData().getColumnCount() > 4 ? rs.getString(5) : null;
                return new BinlogOffset(
                        binlogFilename, binlogPosition, 0L, 0, 0, gtidSet, null);
            };
    return getBinlogOffset(jdbc, showMasterStmt, getCurrentBinlogOffset);
}
```

注意：

- 结果列含义：第 1 列 `File`、第 2 列 `Position`、第 5 列 `Executed_Gtid_Set`（存在时才读）；
- 生成的位点 `event=0`、`row=0`、`ts_sec=0`、`server_id=null`；
- `SHOW MASTER STATUS` 返回空 → 抛 `SeaTunnelException("Cannot read the binlog filename and position via 'SHOW MASTER STATUS'...")`；
- MySQL 8.0.26+ 可用 `SHOW BINARY LOG STATUS`，但基线代码固定使用 `SHOW MASTER STATUS`；若使用 `debezium` 透传修改了相关行为需自行验证。

`MySqlSnapshotSplitReadTask.doExecute`（[MySqlSnapshotSplitReadTask.java:127](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotSplitReadTask.java#L127)）：

```java
// MySqlSnapshotSplitReadTask.java:135-160（节选，注释为中文说明）
final BinlogOffset lowWatermark = currentBinlogOffset(jdbcConnection);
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

`SnapshotSplitChangeEventSourceContext`（[SnapshotSplitChangeEventSourceContext.java:24](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/SnapshotSplitChangeEventSourceContext.java#L24)）只是持有 `lowWatermark` / `highWatermark` 两个 `BinlogOffset` 并提供 getter/setter，供 `MySqlSnapshotFetchTask` 在快照结束后取出用于回填判断。

## 3.4 快照扫描与 SourceRecord 产出

`createDataEventsForTable`（[MySqlSnapshotSplitReadTask.java:185](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotSplitReadTask.java#L185)）逐行处理：

1. **生成 SQL**：`MySqlUtils.buildSplitScanQuery(tableId, splitKeyType, splitStart == null, splitEnd == null)`；
2. **准备语句**：`readTableSplitDataStatement(jdbcConnection, sql, isFirst, isLast, splitStart, splitEnd, splitKeyType, snapshotFetchSize)`；
3. **遍历 ResultSet**：
   - 用 `ColumnUtils.toArray(rs, table)` 建立“表列 ↔ 结果集位置”映射；
   - 每列调用 `readField(rs, i + 1, actualColumn, table)` 读为 `Object[] row`；
   - `dispatcher.dispatchSnapshotEvent(partition, tableId, getChangeRecordEmitter(...), snapshotReceiver)`；
   - `getChangeRecordEmitter`（[MySqlSnapshotSplitReadTask.java:257](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotSplitReadTask.java#L257)）创建 `SnapshotChangeRecordEmitter`（Debezium 的 READ/快照事件，`op=r`）；
   - 每 10 秒（`LOG_INTERVAL = Duration.ofMillis(10_000)`）打印一次 `Exported N records for split ...` 进度与 `snapshotProgressListener.rowsScanned`。
4. 结束调用 `snapshotReceiver.completeSnapshot()`，并返回 `SnapshotResult.completed(ctx.offset)`。

> 快照记录进入 `ChangeEventQueue` 的顺序是：`LOW watermark → 快照 SourceRecord ... → HIGH watermark`。

---

---

# 第 4 章 exactly_once 回填（重点）

## 4.1 问题定义：为什么快照需要回填

快照分片不是“瞬时的”：它是先取 `lowWatermark`（binlog 位点 `B_low`），再执行分片 `SELECT`，扫描完后再取 `highWatermark`（`B_high`）。在这段时间窗口内，源库可能持续对分片内的主键区间做 INSERT / UPDATE / DELETE。设某行主键 `K` 在扫描到它之前/之后发生了变更：

| 变更发生时刻 | 快照 `SELECT` 是否能看到 | 若不回填，靠增量流从 `low` 重放会怎样 |
|---|---|---|
| `low` 之前 | 看到 | 不重放（已包含） |
| `low` ~ 扫描到 `K` 之间 | 看到 | 若从 `low` 重放 → 同一变更再发一次（**重复**） |
| 扫描到 `K` 之后 ~ `high` 之间 | **看不到** | 若只从 `high` 开始增量 → **丢失**；从 `low` 重放 → 能补上但前面那些已看到的又会重复 |
| `high` 之后 | 看不到 | 增量正常处理 |

两种朴素方案都有缺陷：

- 从 `low` 重放：出现重复（at-least-once）；
- 从 `high` 重放：丢失 `(扫描时刻, high]` 的变更。

`exactly_once=true` 的回填方案把每个快照分片的输出**对齐到 `highWatermark` 时刻的一致状态**：

1. 快照扫描得到基础数据；
2. 读取该表 `[low, high]` 区间的 binlog，按主键合并进快照输出（UPDATE/INSERT 覆盖为 after 镜像，DELETE 删除该主键）；
3. 所有快照分片完成后，增量从所有分片 `highWatermark` 的**最小值**开始；增量流对每条记录按“主键落在哪个快照分片 + 位点是否 > 该分片的 high”过滤，高于 high 的才发，已由回填覆盖的区间丢弃。

```text
状态对齐目标：snapshot_output(K) = K 在 B_high 时刻的状态
增量发射条件：pos > 该主键所属快照分片的 highWatermark（直到整表进入纯增量阶段）
```

## 4.2 回填任务的构造

回填的调度在 `MySqlSnapshotFetchTask.execute`（[MySqlSnapshotFetchTask.java:82](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotFetchTask.java#L82)）：

```java
// MySqlSnapshotFetchTask.java:82-118（节选）
boolean changed =
        changeEventSourceContext.getHighWatermark()
                .isAfter(changeEventSourceContext.getLowWatermark());
if (!sourceFetchContext.isExactlyOnce()) {
    taskRunning = false;
    return;                                       // 非 exactly-once：快照读完即结束
}

final IncrementalSplit backfillSplit = createBackfillBinlogSplit(changeEventSourceContext);
// optimization that skip the binlog read when the low watermark equals high watermark
if (!changed) {
    dispatchBinlogEndEvent(backfillSplit, ...);   // low == high：直接发 END
    taskRunning = false;
    return;
}

final MySqlBinlogFetchTask.MySqlBinlogSplitReadTask backfillReadTask =
        createBackfillBinlogReadTask(backfillSplit, sourceFetchContext);
backfillReadTask.execute(
        new SnapshotBinlogSplitChangeEventSourceContext(),
        sourceFetchContext.getPartition(),
        sourceFetchContext.getOffsetContext());
```

`createBackfillBinlogSplit`（[MySqlSnapshotFetchTask.java:121](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotFetchTask.java#L121)）：

```java
// MySqlSnapshotFetchTask.java:121-129（节选）
return new IncrementalSplit(
        split.splitId(),                                  // 复用快照分片的 splitId
        Collections.singletonList(split.getTableId()),    // 只捕获当前表
        sourceContext.getLowWatermark(),                  // startupOffset = low
        sourceContext.getHighWatermark(),                 // stopOffset  = high
        new ArrayList<>());                               // 无 completedSnapshotSplitInfos
```

注意这里复用了 `IncrementalSplit` 数据结构来表达“有界的 binlog 读取区间”：`startupOffset=low`、`stopOffset=high`。因为 `stopOffset != NO_STOPPING_OFFSET`，`MySqlBinlogSplitReadTask.isBoundedRead()` 返回 true，从而触发到点停止逻辑。

`createBackfillBinlogReadTask`（[MySqlSnapshotFetchTask.java:143](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotFetchTask.java#L143)）对 Debezium 配置做**三处覆盖**，再新建任务：

```java
// MySqlSnapshotFetchTask.java:143-172（节选）
final MySqlOffsetContext.Loader loader =
        new MySqlOffsetContext.Loader(context.getSourceConfig().getDbzConnectorConfig());
final MySqlOffsetContext mySqlOffsetContext =
        (MySqlOffsetContext) loader.load(backfillBinlogSplit.getStartupOffset().getOffset());

Configuration dezConf =
        context.getSourceConfig()
                .getDbzConfiguration()
                .edit()
                .with(MySqlSourceConfigFactory.SCHEMA_CHANGE_KEY, "false")
                .with("table.include.list", split.getTableId().toString())
                .with(Heartbeat.HEARTBEAT_INTERVAL, 0)
                .build();

return new MySqlBinlogFetchTask.MySqlBinlogSplitReadTask(
        new MySqlConnectorConfig(dezConf),
        mySqlOffsetContext,
        context.getConnection(),
        context.getDispatcher(),
        context.getErrorHandler(),
        context.getTaskContext(),
        context.getStreamingChangeEventSourceMetrics(),
        backfillBinlogSplit);
```

| 覆盖项 | 值 | 目的 |
|---|---|---|
| `include.schema.changes` | `"false"` | 回填只取数据变更，不重复发 DDL；避免 DDL 事件在快照回补阶段破坏表结构状态 |
| `table.include.list` | 当前快照分片的 `TableId` | 只读当前表，避免“其他表缺少 schema 映射”导致 Debezium 报错（源码注释：`otherwise, we may can't find corresponding schema`） |
| `Heartbeat.HEARTBEAT_INTERVAL` | `0` | 关闭回填任务的心跳事件，避免心跳位点干扰有界读取的停止判断与队列内容 |
| 起始位点 | 用 `MySqlOffsetContext.Loader` 从 `lowWatermark.getOffset()` 加载 | 从 `low` 精确开始重放；`lowWatermark` 的 map 中若含 GTID 优先走 GTID |

复用同一个 `context.getConnection()`、`dispatcher`、`errorHandler`、`taskContext`、`metrics`：回填产生的 `SourceRecord` 与快照记录进入**同一个 `ChangeEventQueue`**，顺序严格为：

```text
LOW watermark → 快照 SourceRecord... → HIGH watermark → 回填 SourceRecord... → END watermark
```

## 4.3 有界 binlog 读取

`MySqlBinlogSplitReadTask`（[MySqlBinlogFetchTask.java:121](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L121)）继承改造后的 `MySqlStreamingChangeEventSource`，只重写 `execute`（转调父类）与 `handleEvent`（[MySqlBinlogFetchTask.java:164](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L164)）：

```java
// MySqlBinlogFetchTask.java:164-194（节选）
protected void handleEvent(
        MySqlPartition partition, MySqlOffsetContext offsetContext, Event event) {
    super.handleEvent(partition, offsetContext, event);          // ① 先交给 Debezium 处理并写队列
    if (isBoundedRead()) {
        final BinlogOffset currentBinlogOffset =
                getBinlogPosition(offsetContext.getOffset());
        if (currentBinlogOffset.isAtOrAfter(binlogSplit.getStopOffset())) {
            try {
                dispatcher.dispatchWatermarkEvent(
                        partition.getSourcePartition(), binlogSplit,
                        currentBinlogOffset, WatermarkKind.END);  // ② 发 END watermark
            } catch (InterruptedException e) { ... }
            ((MySqlSnapshotFetchTask.SnapshotBinlogSplitChangeEventSourceContext) context)
                    .finished();                                  // ③ taskRunning = false
        }
    }
}

private boolean isBoundedRead() {
    return !NO_STOPPING_OFFSET.equals(binlogSplit.getStopOffset());
}
```

执行栈与停止传播：

```mermaid
sequenceDiagram
    autonumber
    participant FT as MySqlSnapshotFetchTask
    participant BF as MySqlBinlogSplitReadTask
    participant BLC as BinaryLogClient
    participant Q as ChangeEventQueue
    participant CTX as SnapshotBinlogSplitChangeEventSourceContext

    FT->>BF: execute(SnapshotBinlogSplitChangeEventSourceContext)
    BF->>BLC: 连接并从 lowWatermark 开始 DUMP binlog
    loop 每个 binlog Event
        BLC-->>BF: Event(ROTATE/GTID/QUERY/ROWS/XID...)
        BF->>BF: super.handleEvent(...)<br/>Debezium 解析 → SourceRecord → 入队
        Note over BF: 此时 offsetContext 的 offset 已推进到该事件之后
        alt currentBinlogOffset >= stopOffset(high)
            BF->>Q: WatermarkEvent(END, currentBinlogOffset)
            BF->>CTX: finished()  → taskRunning=false
            Note over BF,BLC: 下游循环检查 context.isRunning() 为 false，退出
        end
    end
```

需要关注的细节：

1. **`super.handleEvent` 在停止判断之前调用**：到达（或越过）`stopOffset` 的那条 binlog 事件会先被 Debezium 完整处理并进入队列，然后才发 `END`。因此回填段可能包含“位点刚好到 high”的那条事件，`END` 是它的结束标记。
2. **停止条件是位点比较**：`isAtOrAfter` 是基类 `Offset` 的默认辅助方法（`compareTo(that) >= 0`，[Offset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/offset/Offset.java)）；`BinlogOffset.compareTo` 在有 GTID 时按 GTID 集合的包含关系比较，无 GTID 时按 `(file,pos)` 再比较 `event`/`row` 跳过计数。
3. **任务结束方式**：`SnapshotBinlogSplitChangeEventSourceContext.finished()` 把 `taskRunning` 置 false；`MySqlStreamingChangeEventSource` 的主循环以 `context.isRunning()` 为条件（类内多处 `while (context.isRunning())`），退出后 `finally` 中断开 `BinaryLogClient`。
4. **有界 vs 全局**：全局增量 `MySqlBinlogFetchTask.execute` 使用的是普通 `MySqlStreamingChangeEventSource`（不是 `MySqlBinlogSplitReadTask`），`isBoundedRead()` 不参与；也就是说 `stopOffset` 的停止逻辑只在这个内部类里实现（参见 5.5 的代码观察）。

## 4.4 ScanFetcher 的归并算法

`IncrementalSourceScanFetcher` 用单线程 executor（线程名 `debezium-snapshot-reader-<subtaskId>`）运行 `snapshotSplitReadTask.execute(taskContext)`，自己从 `ChangeEventQueue` 轮询。`pollSplitRecords()`（[IncrementalSourceScanFetcher.java:115](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L115)）在 `exactlyOnce=true` 时进入 `pollSplitRecordsIfExactlyOnce`（[IncrementalSourceScanFetcher.java:148](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L148)）：

```text
// 输入队列：[LOW][snapshot records...][HIGH][backfill change records...][END]
// 输出：    [LOW][normalized snapshot records...][HIGH]
```

逐行算法：

| 阶段 | 条件 | 动作 |
|---|---|---|
| 1 | 第一条记录 | 断言 `isLowWatermarkEvent`，暂存 `lowWatermark`（若首条不是 LOW 直接 `IllegalStateException`） |
| 2 | 尚未遇到 HIGH | 每条记录执行 `outputBuffer.put((Struct) record.key(), record)`（`LinkedHashMap<Struct, SourceRecord>`，保留快照扫描顺序） |
| 3 | 遇到 `isHighWatermarkEvent` | 暂存 `highWatermark`，`reachChangeLogStart = true` |
| 4 | HIGH 之后、END 之前 | 仅当 `isChangeRecordInChunkRange(record)` 时调用 `taskContext.rewriteOutputBuffer(outputBuffer, record)`；其余事件忽略 |
| 5 | 遇到 `isEndWatermarkEvent` | `reachChangeLogEnd = true; break;` |
| 6 | 循环结束 | `hasNextElement=false`；输出 `[lowWatermark] + taskContext.formatMessageTimestamp(outputBuffer.values()) + [highWatermark]`，包装为单个 `SourceRecords` 返回 |

关键代码（[IncrementalSourceScanFetcher.java:176-210](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L176) 附近节选）：

```java
if (reachChangeLogStart && isEndWatermarkEvent(record)) {
    reachChangeLogEnd = true;
    break;
}
if (!reachChangeLogStart) {
    outputBuffer.put((Struct) record.key(), record);
} else {
    if (isChangeRecordInChunkRange(record)) {
        // rewrite overlapping snapshot records through the record key
        taskContext.rewriteOutputBuffer(outputBuffer, record);
    }
}
...
normalizedRecords.add(lowWatermark);
normalizedRecords.addAll(taskContext.formatMessageTimestamp(outputBuffer.values()));
normalizedRecords.add(highWatermark);
```

`isChangeRecordInChunkRange`（[IncrementalSourceScanFetcher.java:255](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L255) 附近）内部是：

```text
taskContext.isDataChangeRecord(record)
  && taskContext.isRecordBetween(record, splitStart, splitEnd)
```

`isRecordBetween` 由 `JdbcSourceFetchTaskContext` 实现（[JdbcSourceFetchTaskContext.java:90](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java#L90)）：

```text
SeaTunnelRowType splitKeyType = getSplitType(databaseSchema.tableFor(tableId));
Object[] key = SourceRecordUtils.getSplitKey(splitKeyType, record, schemaNameAdjuster);
return SourceRecordUtils.splitKeyRangeContains(key, splitStart, splitEnd);
```

即从 `SourceRecord.key()` 的 Debezium `Struct` 中按切分列取主键值，再判断是否落在该分片的 `[splitStart, splitEnd)` 内。

`formatMessageTimestamp`（[JdbcSourceFetchTaskContext.java:138](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java#L138)）把缓冲区里的每条记录重写为 `envelope.read(updateAfter, source, fetchTs)`，同时把 `source.ts_ms` 置 0：

- 这样合并后的输出统一是 READ 语义，`SeaTunnelRowDebeziumDeserializeSchema` 收到后按 `RowKind.INSERT` 发射（快照/回填结果都是“当前状态行”）；
- `fetchTs` 作为记录时间戳（`SourceRecord.timestamp()`），用于下游 `event_time` 元数据。

异常路径：快照/回填任务运行时抛出的异常被 executor 捕获到 `readException`；ScanFetcher 每次 `pollSplitRecords` 先 `checkReadException()`，抛出 `SeaTunnelException("Read split <split> error due to <msg>.")`，由引擎触发失败恢复。

## 4.5 rewriteOutputBuffer：主键级合并

`JdbcSourceFetchTaskContext.rewriteOutputBuffer`（[JdbcSourceFetchTaskContext.java:98](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java#L98)）：

```java
// JdbcSourceFetchTaskContext.java:98-134（节选）
public void rewriteOutputBuffer(
        Map<Struct, SourceRecord> outputBuffer, SourceRecord changeRecord) {
    Struct key = (Struct) changeRecord.key();
    Struct value = (Struct) changeRecord.value();
    if (value != null) {
        Envelope.Operation operation =
                Envelope.Operation.forCode(value.getString(Envelope.FieldName.OPERATION));
        switch (operation) {
            case CREATE:
            case UPDATE:
                Envelope envelope = Envelope.fromSchema(changeRecord.valueSchema());
                Struct source = value.getStruct(Envelope.FieldName.SOURCE);
                Struct after = value.getStruct(Envelope.FieldName.AFTER);
                Instant fetchTs =
                        Instant.ofEpochMilli((Long) source.get(Envelope.FieldName.TIMESTAMP));
                SourceRecord record =
                        new SourceRecord(
                                changeRecord.sourcePartition(),
                                changeRecord.sourceOffset(),
                                changeRecord.topic(),
                                changeRecord.kafkaPartition(),
                                changeRecord.keySchema(),
                                changeRecord.key(),
                                changeRecord.valueSchema(),
                                envelope.read(after, source, fetchTs));
                outputBuffer.put(key, record);
                break;
            case DELETE:
                outputBuffer.remove(key);
                break;
            case READ:
                throw new IllegalStateException(
                        "Data change record shouldn't use READ operation ...");
        }
    }
}
```

对每个落入分片主键区间的回填事件：

| binlog 操作 | 对 `outputBuffer` 的影响 | 语义 |
|---|---|---|
| INSERT（Debezium `CREATE`） | `put(key, read(after))`：新增或覆盖为插入后的值 | 快照扫描之后新插入的行被补进输出 |
| UPDATE | `put(key, read(after))`：同一主键最后一次更新生效 | 快照扫到的旧值被 after 镜像覆盖 |
| DELETE | `remove(key)` | 快照扫到的行若随后被删除，则从输出中移除；不存在的 key 无副作用 |
| READ | 抛 `IllegalStateException` | 回填段不应出现 READ/快照事件 |

几点推论：

- 合并是**按主键值覆盖**，所以回填窗口内同一行被更新多次，只有最后一次的值进入输出；这正是“输出 = high 时刻状态”的体现。
- `outputBuffer` 的 key 是 Debezium 的 `Struct`（主键列构成），Java 中 `Struct` 实现了基于 schema+values 的 `equals`/`hashCode`，因此快照记录与回填记录的同主键可以互相命中。
- 回填事件经过 `envelope.read(...)` 改写后，`op` 从 `c/u` 变为 `r`（READ），反序列化阶段不会把它当作 `UPDATE` 展开成两条，而是输出一条最终状态行。

## 4.6 增量起点与 shouldEmit 过滤

快照分片全部完成后，`IncrementalSplitAssigner.createIncrementalSplit` 决定全局增量的起点（[IncrementalSplitAssigner.java:219](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L219)）：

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

| 模式 | 增量起始位点 | 原因 |
|---|---|---|
| `exactly_once=true` | 所有已完成快照分片 `highWatermark` 的**最小值** | 每个分片输出已对齐到自己的 high；从最小 high 开始即可覆盖之后所有变更，且不会重放已合并的窗口 |
| `exactly_once=false` | 所有已完成快照分片 `lowWatermark` 的最小值 | 没有回填，只能从最早的 low 重放；窗口内变更可能重复（至少一次语义） |

`IncrementalSplit` 同时携带 `completedSnapshotSplitInfos`（每个分片的 `splitId / tableId / splitKeyType / splitStart / splitEnd / SnapshotSplitWatermark`），供增量流做过滤。过滤逻辑在 `IncrementalSourceStreamFetcher.shouldEmit`（[IncrementalSourceStreamFetcher.java:221](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L221)）：

```java
// IncrementalSourceStreamFetcher.java:221-250（节选）
boolean shouldEmit(SourceRecord sourceRecord) {
    if (taskContext.isDataChangeRecord(sourceRecord)) {
        Offset position = taskContext.getStreamOffset(sourceRecord);
        TableId tableId = getTableId(sourceRecord);
        if (!taskContext.isExactlyOnce()) {
            return position.isAfter(splitStartWatermark);
        }
        if (hasEnterPureBinlogPhase(tableId, position)) {
            return true;
        }
        if (finishedSplitsInfo.containsKey(tableId)) {
            for (CompletedSnapshotSplitInfo splitInfo : finishedSplitsInfo.get(tableId)) {
                if (taskContext.isRecordBetween(
                                sourceRecord, splitInfo.getSplitStart(), splitInfo.getSplitEnd())
                        && position.isAfter(splitInfo.getWatermark().getHighWatermark())) {
                    return true;
                }
            }
        }
        return false;
    }
    return true;
}
```

`configureFilter`（[IncrementalSourceStreamFetcher.java:267](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L267)）在流式读取开始时建立两个结构：

- `finishedSplitsInfo`：`tableId → List<CompletedSnapshotSplitInfo>`；
- `maxSplitHighWatermarkMap`：`tableId → 该表所有快照分片 high 的最大值`（若没有快照分片则用 `startupOffset`）。

`hasEnterPureBinlogPhase`（[IncrementalSourceStreamFetcher.java:253](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L253)）：当某表的数据记录位点 >= 该表 `maxSplitHighWatermark`，把表加入 `pureBinlogPhaseTables`，此后该表所有数据记录都直接发射（不再逐分片判断）。

### 举例：两张分片

表按主键切成两个快照分片：

| 分片 | 主键区间 | low | high |
|---|---|---|---|
| A | `id < 100` | 1000 | 1200 |
| B | `id >= 100` | 1150 | 1400 |

`exactly_once=true` → 增量起点 `startupOffset = min(1200, 1400) = 1200`；`maxSplitHighWatermark = 1400`。

| 增量记录 | 位点 1250，主键 50（A 区间） | 位点 1250，主键 150（B 区间） | 位点 1450，主键 150 | 位点 1350，主键 150 |
|---|---|---|---|---|
| 判定 | 未进入纯增量；A.high=1200，1250 > 1200 → **发** | 未进入纯增量；B.high=1400，1250 不 > 1400 → **丢弃**（B 的快照回填已覆盖到 1400） | 位点 >= maxHigh(1400) → 进入纯增量阶段 → **发** | 同上：1350 不 > 1400 → 丢弃 |
| 正确性 | A 的回填只到 1200，1250 的记录必须发 | 已包含在 B 的输出中 | 纯增量 | 已包含在 B 的回填中 |

当整表首次达到 `maxSplitHighWatermark`（1400）后，`pureBinlogPhaseTables` 包含该表，后续所有记录（不论在哪个分片区间）都直接发射。

### 立即进入纯增量阶段

`IncrementalSplitState.autoEnterPureIncrementPhaseIfAllowed`（[IncrementalSplitState.java:91](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/split/state/IncrementalSplitState.java#L91)）：

```java
public synchronized boolean autoEnterPureIncrementPhaseIfAllowed() {
    if (!enterPureIncrementPhase
            && maxSnapshotSplitsHighWatermark.compareTo(startupOffset) == 0) {
        split.asIncrementalSplit().getCompletedSnapshotSplitInfos().clear();
        enterPureIncrementPhase = true;
        return true;
    }
    return false;
}
```

如果 `startupOffset == maxSnapshotSplitsHighWatermark`（例如只有一个快照分片，或所有分片 high 相同），启动增量时就直接清空 `completedSnapshotSplitInfos` 并发送 `CompletedSnapshotPhaseEvent`；此后 `shouldEmit` 走 `pureBinlogPhaseTables` 的快速路径。这一优化避免了无意义的 per-split 遍历。

## 4.7 完整时序图

```mermaid
sequenceDiagram
    autonumber
    participant E as Enumerator
    participant SS as SnapshotSplitAssigner
    participant R as Reader
    participant SF as ScanFetcher
    participant FT as MySqlSnapshotFetchTask
    participant RT as MySqlSnapshotSplitReadTask
    participant BF as MySqlBinlogSplitReadTask
    participant Q as ChangeEventQueue
    participant EM as RecordEmitter

    E->>SS: getNext()
    E->>R: assignSplit(SnapshotSplit)
    R->>SF: submitTask(MySqlSnapshotFetchTask)
    SF->>FT: execute(taskContext)（单线程 executor）
    FT->>RT: execute(SnapshotSplitChangeEventSourceContext)
    RT->>Q: WatermarkEvent(LOW, low)
    loop 扫描分片行
        RT->>Q: SourceRecord(op=r)
    end
    RT->>Q: WatermarkEvent(HIGH, high)
    alt exactly_once = true 且 high > low
        FT->>BF: execute(backfillSplit[low, high])
        BF->>Q: SourceRecord(change events in key range)
        BF->>Q: WatermarkEvent(END, high)
    else exactly_once = true 且 high == low
        FT->>Q: WatermarkEvent(END, high)
    else exactly_once = false
        Note over FT: 不回填、不发 END<br/>分片在 HIGH 处结束
    end
    SF->>Q: poll records (pollSplitRecordsIfExactlyOnce)
    SF->>SF: LOW..HIGH 之间按主键缓存到 outputBuffer<br/>HIGH..END 之间数据变更 rewriteOutputBuffer
    SF-->>EM: [LOW, normalized snapshot records, HIGH]
    EM->>EM: deserialize，SnapshotSplitState 记录 low/high
    R->>E: CompletedSnapshotSplitsReportEvent(splitId, low, high)
    E->>SS: onCompletedSplits(watermarks)
```

## 4.8 边界情况清单

| 场景 | 实际行为 | 说明 / 风险 |
|---|---|---|
| `low == high` | 不发回填任务，直接 `dispatchBinlogEndEvent` 发 END | 优化：窗口为空，快照输出无需合并 |
| `exactly_once=false` | 快照读完即结束，不发 END、不回填 | 增量从 min(low) 开始，可能重复 |
| 表无主键/唯一键 | 分片阶段抛 `UnsupportedOperationException` | 回填与过滤都依赖主键范围；无键无法 exactly-once |
| 回填期间任务异常 | executor 捕获 `readException`，ScanFetcher 抛 `SeaTunnelException` | 由引擎 checkpoint 恢复重跑该 split |
| 窗口内发生 DDL | 回填显式关闭 `include.schema.changes`，DDL 不会在回填输出中；正常增量流中 `shouldEmit` 对非数据记录返回 true | 快照窗口内 DDL 属高风险的边界场景：回填数据基于旧/新 schema 的映射可能不完整，且增量起点为 min(high)，建议避免快照期间做 DDL |
| 回填期间心跳事件 | `Heartbeat.HEARTBEAT_INTERVAL=0` 关闭 | 避免心跳位点干扰停止判断与缓冲 |
| 事务跨越 `high` | Debezium 按事务缓冲，COMMIT 在 high 之后的事务通常不会在回填任务中完整输出；后续增量流会从 min(high) 重放并处理 | 回填的有界读取可能把事务截断在窗口内，跨窗口事务依赖增量流补齐（因此增量起点是 min(high) 而不是 max） |
| 多次更新同一主键 | `outputBuffer` 按 key 覆盖，取最后一次 after | 输出等价于 high 时刻状态 |
| 窗口内 DELETE 快照未扫到的行 | `remove` 无副作用 | 行本就不在输出中 |
| Binlog 位点比较（GTID vs file+pos） | 有 GTID 用 `GtidSet` 包含比较；否则 file+pos + `event`/`row` 跳过计数 | `BinlogOffset.compareTo` 决定 `high` 边界与停止时机 |
| 内存 | 队列 `Integer.MAX_VALUE` + `outputBuffer` 持有一整片数据 | 大分片 + 高并行有 OOM 风险，见 4.9 |

## 4.9 成本、内存与调优

| 成本项 | 说明 |
|---|---|
| 额外 binlog 读取 | 每个快照分片在 `[low, high]` 区间内多读一次 binlog；Reader 用独立的 `server-id` 连接 MySQL 做 binlog dump，并行切分意味着并发 dump |
| 内存 | 快照分片 + 回填事件全部经 `ChangeEventQueue`（`Integer.MAX_VALUE`）传递，ScanFetcher 再维护 `outputBuffer`；窗口越大/分片越大，驻留内存越高 |
| 延迟 | 快照分片必须等到 `HIGH` 以及回填的 `END` 才输出第一批记录；首包延迟高于非 exactly_once |
| 对源库影响 | 多一次从 low 开始的 binlog 传输；与分片并行度、窗口内写入量成正比 |

调优建议：

- 降低 `snapshot.split.size`（默认 8096，[SourceOptions.java:33](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/option/SourceOptions.java#L33)）以缩小单片内存与回填窗口；
- `incremental.parallelism` 只影响增量分片数，不影响快照分片数（快照并行度来自 Source 并行度）；
- 配置足够的 `server-id` 区间（长度 >= Reader 并行度），否则多个 Reader 分配不到唯一 id；
- 大表高频写入场景评估关闭 `exactly_once` + 下游幂等（主键 UPSERT）是否更划算。

## 4.10 与非 exactly_once 的语义对比

| 维度 | `exactly_once=true` | `exactly_once=false` |
|---|---|---|
| 快照输出状态 | 对齐到分片 `highWatermark` | 对准扫描时点（`SELECT` 读到的瞬时值） |
| 是否读 `[low, high]` 回填 | 是（`MySqlBinlogSplitReadTask`） | 否 |
| 增量起点 | `min(highWatermark)` | `min(lowWatermark)` |
| 增量过滤 | per-split：主键在分片区间内且位点 > 该分片 high 才发，直到纯增量阶段 | 仅 `position > splitStartWatermark` |
| 重复 | 设计上无重复（依赖下游 checkpoint 语义） | 窗口内变更可能被快照和增量各发一次（at-least-once） |
| 丢数风险 | 正常无；窗口内 DDL 属边界 | 无（从最早的 low 重放） |
| 内存/延迟 | 高（无界队列 + 整片缓冲 + 等待回填） | 低（分片读到 HIGH 即输出） |
| 必需条件 | 主键/唯一键；`startup.mode=initial` | 无主键会退化单分片，但仍可运行 |

---

# 第 5 章 增量阶段：binlog 读取

## 5.1 MySqlBinlogFetchTask 的启动

`MySqlBinlogFetchTask.execute`（[MySqlBinlogFetchTask.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L63)）：

```java
// MySqlBinlogFetchTask.java:63-106（节选）
MySqlStreamingChangeEventSource mySqlStreamingChangeEventSource =
        new MySqlStreamingChangeEventSource(
                sourceFetchContext.getDbzConnectorConfig(),
                sourceFetchContext.getConnection(),
                sourceFetchContext.getDispatcher(),
                sourceFetchContext.getErrorHandler(),
                Clock.SYSTEM,
                sourceFetchContext.getTaskContext(),
                sourceFetchContext.getStreamingChangeEventSourceMetrics());

BinlogSplitChangeEventSourceContext changeEventSourceContext =
        new BinlogSplitChangeEventSourceContext();

sourceFetchContext.getBinaryLogClient()
        .registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
            @Override
            public void onConnect(BinaryLogClient client) {
                sourceFetchContext.getConnection().close();   // 释放空闲 JDBC 连接
            }
        });

mySqlStreamingChangeEventSource.execute(
        changeEventSourceContext, sourceFetchContext.getPartition(), sourceFetchContext.getOffsetContext());
```

- `BinlogSplitChangeEventSourceContext.isRunning()` 返回 `taskRunning`，外部 `shutdown()` 置 false 可以让流式循环退出；
- 起始位点来自 `MySqlSourceFetchTaskContext` 的 `offsetContext`（由 `IncrementalSplit.startupOffset` 加载）；
- `MySqlStreamingChangeEventSource` 是被修改过的 Debezium 1.9.8 版本，负责连接 `BinaryLogClient`、处理 binlog 事件并分发 `SourceRecord`。

## 5.2 事件流与反序列化

```mermaid
flowchart LR
    A["BinaryLogClient<br/>binlog dump"] --> B["MySqlStreamingChangeEventSource.handleEvent"]
    B --> C{"事件类型"}
    C -->|ROTATE / GTID / QUERY / XID| D["维护 offset / 分发 DDL / commit 语义"]
    C -->|WRITE_ROWS / UPDATE_ROWS / DELETE_ROWS| E["Debezium 解析前后镜像"]
    E --> F["JdbcSourceEventDispatcher → ChangeEventQueue"]
    F --> G["IncrementalSourceStreamFetcher.shouldEmit"]
    G --> H["IncrementalSourceRecordEmitter"]
    H --> I["SeaTunnelRowDebeziumDeserializeSchema"]
    I --> J["SeaTunnelRow / SchemaChangeEvent"]
```

反序列化映射（`SeaTunnelRowDebeziumDeserializeSchema.deserializeDataChangeRecord`）：

| Debezium `Envelope.Operation` | 输出 `RowKind` | 输出条数 |
|---|---|---|
| `CREATE`（INSERT）/ `READ`（快照/回填） | `INSERT` | 1 |
| `DELETE` | `DELETE` | 1 |
| `UPDATE` | `UPDATE_BEFORE` + `UPDATE_AFTER` | 2 |

同时写入 `tableId`、`event_time`（fetch timestamp）、`delay`（`fetchTimestamp - messageTimestamp`）元数据。`RecordEmitter` 在发射前把 `IncrementalSplitState.startupOffset` 更新为该记录的 `sourceOffset`。

## 5.3 GTID 修复与恢复

### 改造点（源码注释）

`MySqlStreamingChangeEventSource`（[MySqlStreamingChangeEventSource.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/MySqlStreamingChangeEventSource.java#L99)）：

```text
Copied from Debezium project(1.9.8.Final) to fix
https://github.com/ververica/flink-cdc-connectors/issues/1944.

Line 1427-1433 : Adjust GTID merging logic to support recovering from job which previously
specifying starting offset on start.

Line 1485 : Add more error details for some exceptions.
```

### 恢复时 GTID 合并的调用位置

在 `MySqlStreamingChangeEventSource` 内部（源码约 [MySqlStreamingChangeEventSource.java:1440](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/MySqlStreamingChangeEventSource.java#L1440) 附近），当 `gtidNewChannelPosition == EARLIEST` 时：

```java
// MySqlStreamingChangeEventSource.java:1440-1450（节选）
mergedGtidSet =
        GtidUtils.fixRestoredGtidSet(
                GtidUtils.mergeGtidSetInto(
                        relevantAvailableServerGtidSet.retainAll(
                                uuid -> knownGtidSet.forServerWithId(uuid) != null),
                        purgedServerGtid),
                filteredGtidSet);
```

`GtidUtils.fixRestoredGtidSet(serverGtidSet, restoredGtidSet)`（[GtidUtils.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/GtidUtils.java#L38)）：

1. 以服务器 GTID 集合为底放入 `newSet`；
2. 遍历恢复的 `restoredGtidSet`（来自 checkpoint 的 recorded offset）的每个 UUID interval：
   - 若该 UUID 在服务器集合中存在：取恢复集合该 UUID 的最大 interval end `restoredIntervalEnd`，对服务器该 UUID 的每个 interval 做裁剪——完整在 `restoredIntervalEnd` 之前的保留；跨越它的截断到 `restoredIntervalEnd`；之后的不保留；
   - 若 UUID 在服务器集合中不存在：原样放入 `newSet`（保留对未来新主库 UUID 的兼容）。
3. 结果是一个**不超过服务器当前实际 GTID** 的合并集合。

为什么需要：启动模式为 `earliest` / `timestamp` / `binlogfile`（即指定了起始位点）时，checkpoint 中记录的 GTID 可能不是从 `A:1` 开始（例如 `A:300-500`）。恢复时若直接用“记录的 GTID 与服务器可用 GTID 合并”，可能得到一个服务器并不存在或已 purge 的区间，导致 `BinaryLogClient` 请求服务器无法满足的 GTID 而卡住/报错。`fixRestoredGtidSet` 把恢复集合裁剪到服务器真实范围之内，避免恢复卡死。`mergeGtidSetInto(base, toMerge)` 则只把 base 中不存在的 UUID 从 toMerge 补进来，不覆盖已有元素。

> 与 GTID 配合：checkpoint 中保存的 `BinlogOffset` 仍携带 `gtids` 字段；`BinlogOffset.compareTo` 在有 GTID 时以 GTID 集合包含关系为主。

## 5.4 BinlogOffset 字段与比较规则

`BinlogOffset`（[BinlogOffset.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/offset/BinlogOffset.java#L32)）：

| Key | 常量 | 含义 |
|---|---|---|
| `file` | `BINLOG_FILENAME_OFFSET_KEY` | binlog 文件名 |
| `pos` | `BINLOG_POSITION_OFFSET_KEY` | binlog 位置 |
| `event` | `EVENTS_TO_SKIP_OFFSET_KEY` | 事务内重启时跳过的事件数 |
| `row` | `ROWS_TO_SKIP_OFFSET_KEY` | 事务内重启时跳过的行数 |
| `gtids` | `GTID_SET_KEY` | GTID 集合（启用 GTID 时有值） |
| `ts_sec` | `TIMESTAMP_KEY` | binlog 时间戳（秒） |
| `server_id` | `SERVER_ID_KEY` | 生成该位点的 MySQL server id |

特殊常量：

```text
INITIAL_OFFSET       = new BinlogOffset("", 0)            // 最早位点
NO_STOPPING_OFFSET   = new BinlogOffset("", Long.MIN_VALUE) // 不停止
```

`compareTo` 规则（[BinlogOffset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/offset/BinlogOffset.java)，参考 Debezium `HistoryRecordComparator` 思路）：

```text
1. 任一方是 NO_STOPPING_OFFSET -> 该方视为最大（双方都是则 0）
2. 双方都带 GTID:
      GtidSet 相等        -> 比较 restartSkipEvents
      GtidSet 不相等      -> gtidSet.isContainedWithin(target) ? -1 : 1
3. 只有目标方带 GTID（本方无 GTID）-> -1（带 GTID 的视为更新）
4. 只有本方带 GTID -> 1
5. 双方都无 GTID:
      比较 file 名 -> 比较 pos -> 比较 restartSkipEvents -> 比较 restartSkipRows
```

`Offset` 基类提供 `isBefore / isAfter / isAtOrBefore / isAtOrAfter`（[Offset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/offset/Offset.java)），均基于 `compareTo`；回填停止判断 `currentBinlogOffset.isAtOrAfter(stopOffset)` 正是 `compareTo >= 0`。

`BinlogOffsetFactory` 把 `StartupConfig` / `StopConfig` 的抽象位点翻译成 `BinlogOffset`（earliest→INITIAL_OFFSET、neverStop→NO_STOPPING_OFFSET、latest/specific/timestamp 按配置构造）。

## 5.5 stop.mode 的实际行为（代码观察）

基线代码中，`stop.mode` 的允许值是 `LATEST` / `SPECIFIC` / `NEVER`（[MySqlSourceOptions.java:44](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSourceOptions.java#L44)），`IncrementalSplitAssigner` 也会把 `stopConfig.getStopOffset(offsetFactory)` 写入 `IncrementalSplit.stopOffset`（[IncrementalSplitAssigner.java:256](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L256) 附近）。但需要注意：

- 正常增量读取使用 `MySqlBinlogFetchTask` 内部的普通 `MySqlStreamingChangeEventSource`，**没有消费 `stopOffset` 的停止检查**；
- 唯一读取 `stopOffset` 做判断的地方是内部类 `MySqlBinlogSplitReadTask`（第 4.3 节），而它只用于快照回填；
- `IncrementalSourceSplitReader.checkNeedStopBinlogReader()` 为空实现，注释为 `// TODO Currently not supported`（[IncrementalSourceSplitReader.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceSplitReader.java)）。

**结论**：在本基线中，MySQL 的 `stop.mode=latest/specific` 虽然能通过配置校验并写入 `IncrementalSplit.stopOffset`，但正常增量流路径未实现按 `stopOffset` 停止；只有回填任务会把 `stopOffset` 当 `highWatermark` 使用。生产若依赖 `stop.mode` 结束作业，需要自行验证或改造（例如在 `MySqlStreamingChangeEventSource` 中增加与有界读取相同的判断）。这一条也说明了为什么总文档中把 `stop.mode` 标注为“代码允许值”而不是“已实现语义”。

---

---

# 第 6 章 Schema 演进（DDL）

## 6.1 捕获与解析

开启 `schema-changes.enabled = true`（默认 `false`）后，`MySqlIncrementalSource.createDebeziumDeserializationSchema`（[MySqlIncrementalSource.java:97](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java#L97)）给 `SeaTunnelRowDebeziumDeserializeSchema` 注入 `MySqlSchemaChangeResolver`（[MySqlIncrementalSource.java:115](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java#L115)），并把启动时查询到的表结构序列化进 `tableChanges()`（作为 Debezium 处理 DDL 的初始表结构）：

```java
// MySqlIncrementalSource.java:97-119（节选）
Map<TableId, Struct> tableIdTableChangeMap = tableChanges();
...
return (DebeziumDeserializationSchema<T>)
        SeaTunnelRowDebeziumDeserializeSchema.builder()
                .setTables(catalogTables)
                .setServerTimeZone(ZoneId.of(zoneId))
                .setTableIdTableChangeMap(tableIdTableChangeMap)
                .setSchemaChangeResolver(
                        new MySqlSchemaChangeResolver(createSourceConfigFactory(config)))
                .build();
```

捕获链路：

1. `MySqlSourceConfigFactory` 把 `include.schema.changes = schemaChangeEnabled` 传给 Debezium（[MySqlSourceConfigFactory.java:81](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/config/MySqlSourceConfigFactory.java#L81)）；
2. `MySqlStreamingChangeEventSource` 在 binlog 中处理 `QueryEventData` 时，如果该 SQL 是 DDL 且未被过滤，调用 `dispatcher.dispatchSchemaChangeEvent(...)` 产出 schema change 的 `SourceRecord`（`SourceRecordUtils.isSchemaChangeEvent` 依据 `value.op`/schema 判断，`SourceRecordUtils.getDdl(record)` 读取 DDL 文本）；
3. 与 DDL 同处一个流中的还有前后插入的 `SCHEMA_CHANGE_BEFORE_WATERMARK` / `SCHEMA_CHANGE_AFTER_WATERMARK`（见 6.3）。

`MySqlSchemaChangeResolver`（[MySqlSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSchemaChangeResolver.java#L32)）：

```java
public class MySqlSchemaChangeResolver extends AbstractSchemaChangeResolver {
    @Override
    protected DdlParser createDdlParser(TablePath tablePath) {
        return new CustomMySqlAntlrDdlParser(tablePath, this.jdbcSourceConfig.getDbzConnectorConfig());
    }
    @Override
    protected List<AlterTableColumnEvent> getAndClearParsedEvents() {
        return ((CustomMySqlAntlrDdlParser) ddlParser).getAndClearParsedEvents();
    }
    @Override
    protected String getSourceDialectName() {
        return DatabaseIdentifier.MYSQL;
    }
}
```

`CustomMySqlAntlrDdlParser`（[CustomMySqlAntlrDdlParser.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/parser/CustomMySqlAntlrDdlParser.java#L38)）继承 Debezium 的 `MySqlAntlrDdlParser`，内部维护 `LinkedList<AlterTableColumnEvent> parsedEvents`，通过自定义 listener 把 ANTLR 语法树中的列变更转换成 SeaTunnel 事件：

| 文件 | 作用 |
|---|---|
| [CustomMySqlAntlrDdlParserListener.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/parser/CustomMySqlAntlrDdlParserListener.java) | 解析器主监听器，协调 ALTER TABLE 子句监听 |
| [CustomAlterTableParserListener.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/parser/CustomAlterTableParserListener.java) | `ALTER TABLE ... ADD/DROP/RENAME/MODIFY/CHANGE` 列事件 |
| [CustomColumnDefinitionParserListener.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/parser/CustomColumnDefinitionParserListener.java) | 列定义 → `Column` 类型 |
| [CustomDefaultValueParserListener.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/parser/CustomDefaultValueParserListener.java) | 默认值解析 |

`AbstractSchemaChangeResolver.resolve`（[AbstractSchemaChangeResolver.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/schema/AbstractSchemaChangeResolver.java)）：

1. `support(record)`：DDL 文本非空、包含 `ALTER TABLE`（`SUPPORT_DDL` 白名单）、`value.tableChanges` 非空；
2. 设置 parser 的 currentDatabase/currentSchema 为 `TablePath`；
3. `ddlParser.parse(ddl, tables)` 解析 DDL；
4. `getAndClearParsedEvents()` 取出列事件；`completionEvent(...)` 为 `AlterTableChangeColumnEvent` 补全新列的数据类型（从 `catalogTables` 中查旧列 `oldColumn.rename(newName)`）；
5. 给每个事件设置 `sourceDialectName`，包装为 `AlterTableColumnsEvent(tableIdentifier, parsedEvents)`，并设置原始 `statement`；
6. 事件列表为空时返回 `null`（调用方会 warn 并跳过）。

## 6.2 应用、重建转换器与发送

`SeaTunnelRowDebeziumDeserializeSchema.deserializeSchemaChangeRecord`（[SeaTunnelRowDebeziumDeserializeSchema.java:122](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/debezium/row/SeaTunnelRowDebeziumDeserializeSchema.java#L122) 起）：

1. 调用 `schemaChangeResolver.resolve(record, tables)`；异常或返回 null → `warn` 日志 `Failed to resolve schemaChangeEvent, just skip.` / `Unsupported resolve schemaChangeEvent ..., just skip.` 并返回；
2. 在当前 `tables`（`CatalogTable` 列表）中按 `schemaChangeEvent.tablePath()` 找到对应表；找不到 → `error` 日志 `Not found table ..., skip schema change event ...`；
3. 若事件是 `SCHEMA_CHANGE_UPDATE_COLUMNS`（即 `AlterTableColumnsEvent`），对其中每个 `AlterTableColumnEvent` 依次：

   ```text
   changeAfterSchema = tableSchemaChangeHandler.reset(changeBefore.getTableSchema()).apply(event);
   changeAfter = CatalogTable.of(changeBefore.getTableId(), changeAfterSchema, options, partitionKeys, comment);
   event.setChangeAfter(changeAfter);
   changeBefore = changeAfter;   // 下一个列事件基于上一次变更后的 schema
   ```

   否则对整表事件单步 apply；
4. `tables.set(i, changeAfter)`，并 `schemaChangeEvent.setChangeAfter(changeAfter)`；
5. `tableRowConverters = createTableRowConverters(tables, metadataConverters, serverTimeZone, userDefinedConverterFactory)`：**重建所有表的行转换器**，保证后续数据事件按新表结构反序列化；
6. `collector.collect(schemaChangeEvent)`：把 `SchemaChangeEvent` 发往下游（Sink 负责演进目标表）。

`SeaTunnelRowDebeziumDeserializeSchema` 在构造时用 `tableIdTableChangeMap` 初始化 `tables`，所以新增列、删除列、重命名列、修改列之后的行转换器与列位置都能在运行期自洽。

## 6.3 流内顺序：SchemaChangeStreamSplitter

`IncrementalSourceStreamFetcher` 中内部类 `SchemaChangeStreamSplitter`（[IncrementalSourceStreamFetcher.java:300](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L300)）负责把批量事件流切成“数据块”和“DDL 块”，并在 DDL 前后插入 watermark 事件：

- 处理到 `isSchemaChangeEvent(currentRecord)` 时：
  - 若 `schemaChangeResolver.support(currentRecord)` 为 false → **直接丢弃**（不支持/无关表的 DDL 不进下游）；
  - 在 DDL 前插入 `WatermarkEvent.createSchemaChangeBeforeWatermark(currentRecord)` 并 `flipBlock()`；
  - 把 DDL 放入新块；
- 处理到数据/心跳事件时：如果上一条是 DDL，先 `endBlock(previousRecord)` 结束 DDL 块并开新数据块；
- 输出块序列：`... 数据块, SCHEMA_CHANGE_BEFORE watermark, DDL, SCHEMA_CHANGE_AFTER watermark, 数据块 ...`

在 `SeaTunnelRowDebeziumDeserializeSchema.deserialize` 中：

```java
if (isSchemaChangeBeforeWatermarkEvent(record)) {
    collector.markSchemaChangeBeforeCheckpoint();
    return;
}
if (isSchemaChangeAfterWatermarkEvent(record)) {
    collector.markSchemaChangeAfterCheckpoint();
    return;
}
if (isSchemaChangeEvent(record)) {
    deserializeSchemaChangeRecord(record, collector);
    return;
}
```

`markSchemaChangeBeforeCheckpoint()` / `markSchemaChangeAfterCheckpoint()` 会让引擎在 checkpoint 中记录 schema 变更边界（DDL 事件与数据事件在状态恢复时不会错位）。

`RecordEmitter` 对 Schema 变更事件（增量阶段）的额外处理：

```java
} else if (isSchemaChangeEvent(element) && splitState.isIncrementalSplitState()) {
    Offset position = getOffsetPosition(element);
    splitState.asIncrementalSplitState().setStartupOffset(position);
    emitElement(element, output);
}
```

即 DDL 事件也会推进 `IncrementalSplitState.startupOffset`，避免恢复时重复发送 DDL。

## 6.4 限制

- 只支持 `ALTER TABLE` 且仅 4 类列变更：`add column`、`drop column`、`rename column`、`modify column`（官方文档 `MySQL-CDC.md` 的 `schema-changes.enabled` 说明）；
- `CREATE TABLE` / `DROP TABLE` / 索引、约束等 DDL 不在 `SUPPORT_DDL` 白名单中，`support()` 返回 false，事件被跳过（`SchemaChangeStreamSplitter` 中直接 `continue`）；
- 解析异常被 `deserializeSchemaChangeRecord` 捕获后只 warn 跳过，不会中断作业——因此 DDL 失败后下游表结构可能不再匹配，需监控该 warn 日志；
- 回填任务固定 `include.schema.changes=false`，快照窗口内的 DDL 不会进入回填输出（见 4.8 的边界说明）。

---

# 第 7 章 恢复与容错

## 7.1 Checkpoint 状态组成

MySQL-CDC 的恢复依赖 SeaTunnel 的 Split State（Debezium 自身 offset 刷写被 `offset.flush.interval.ms=Long.MAX_VALUE` 关闭）：

| 层级 | 状态 | 内容 |
|---|---|---|
| Enumerator | `HybridPendingSplitsState`（[HybridSplitAssigner.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/HybridSplitAssigner.java) 的 `snapshotState`） | `SnapshotPhaseState`（`alreadyProcessedTables`、`remainingTables`、`remainingSplits`、`assignedSplits`、`splitCompletedOffsets`、`assignerCompleted`、`isTableIdCaseSensitive`、`isRemainingTablesCheckpointed`）+ `IncrementalPhaseState` |
| Enumerator（非 INITIAL） | `IncrementalPhaseState` | 标记已进入增量阶段（不保存增量 split 细节，恢复时重建） |
| Reader | `SnapshotSplitState` | `lowWatermark`、`highWatermark` |
| Reader | `IncrementalSplitState` | `startupOffset`（随记录推进）、`stopOffset`、`maxSnapshotSplitsHighWatermark`、`enterPureIncrementPhase` |

`SnapshotSplitAssigner.snapshotState`（[SnapshotSplitAssigner.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/SnapshotSplitAssigner.java)）：

```java
// SnapshotSplitAssigner.java:233-250（节选）
SnapshotPhaseState state = new SnapshotPhaseState(
        alreadyProcessedTables, remainingSplits, assignedSplits, splitCompletedOffsets,
        assignerCompleted, remainingTables, isTableIdCaseSensitive, true);
// we need a complete checkpoint before mark this assigner to be completed
if (checkpointIdToFinish == null && !assignerCompleted && allSplitsCompleted()) {
    checkpointIdToFinish = checkpointId;
}
```

## 7.2 快照阶段恢复

`IncrementalSource.restoreEnumerator`（[IncrementalSource.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/IncrementalSource.java) `restoreEnumerator` 方法）对 `HybridPendingSplitsState`：

1. 用 `dataSourceDialect.discoverDataCollections(sourceConfig)` 重新发现当前捕获表集合 `capturedTables`；
2. `restore(capturedTables, checkpointState)` 做差集：
   - **新表**（captured 有、checkpoint 无）→ 加入 `remainingTables`；
   - **已删除表**（checkpoint 有、captured 无）→ 从 `remainingTables`、`alreadyProcessedTables`、`remainingSplits`、`assignedSplits` 中移除；
   - 同时清理对应的 `splitCompletedOffsets`、`deletedSplitIds`；
3. 用 `HybridSplitAssigner(context, ..., checkpointSnapshotState, dialect, offsetFactory)` 重建分配器；后续恢复 `assignedSplits` 等状态。

Reader 侧 `IncrementalSourceReader.addSplits`（[IncrementalSourceReader.java:129](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceReader.java#L129)）：

- 若收到的 `SnapshotSplit.isSnapshotReadFinished()` 为 true（`lowWatermark`、`highWatermark` 都已保存）→ 放入 `finishedUnackedSplits`，不重复读，并通过 `reportFinishedSnapshotSplitsIfNeed()` 重新上报；
- 未完成的快照分片 → `super.addSplits(...)` 正常读取；
- 若所有到达的 split 都已完成，设置 `needSendSplitRequest=true`，在下一次 `pollNext` 时重新 `context.sendSplitRequest()`（避免死锁）。

Reader 的 `snapshotState`（[IncrementalSourceReader.java:237](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceReader.java#L237)）会把 `finishedUnackedSplits` 中尚未确认完成的快照分片补入状态，保证“读完但尚未被 Enumerator 记录”的分片进度不丢。

`SnapshotSplitAssigner` 的完成判定需要**一次完整 checkpoint**（[SnapshotSplitAssigner.java:247](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/SnapshotSplitAssigner.java#L247) / [SnapshotSplitAssigner.java:254](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/SnapshotSplitAssigner.java#L254)）：并行度 > 1 时，`checkpointIdToFinish` 记录“所有快照分片完成”时的 checkpoint id，必须等到 `notifyCheckpointComplete(checkpointId >= checkpointIdToFinish)` 才把 `assignerCompleted` 置 true，之后 `HybridSplitAssigner` 才会分配增量分片。

## 7.3 增量阶段恢复

1. **位点推进**：`IncrementalSourceRecordEmitter.processElement` 在发射每条增量数据/DDL 记录前，把 `IncrementalSplitState.startupOffset` 更新为当前 `sourceOffset`（`OffsetFactory.specific(map)` 构造 `BinlogOffset`）；
2. **状态序列化**：`IncrementalSplitState.toSourceSplit()` 返回携带最新 `startupOffset` 的 `IncrementalSplit`（`completedSnapshotSplitInfos` 也一并保留，直到进入纯增量阶段并清空）；
3. **恢复加载**：`IncrementalSource.replaceEnumerator / restoreEnumerator` 遇到 `IncrementalPhaseState` 时直接构造 `IncrementalSplitAssigner`；`IncrementalSplitAssigner.addSplits` 把恢复分片的 `completedSnapshotSplitInfos` 写回 `context.getSplitCompletedOffsets()` 与 `context.getAssignedSnapshotSplit()`，并把 `tableWatermarks` 设置为恢复分片的 `startupOffset`，同时 `startWithSnapshotMinimumOffset=false`，使重建的增量分片从 checkpoint 位点继续，而不是重新计算最小值；
4. **新的 Reader 读取**：`MySqlSourceFetchTaskContext.configure` 中 `loadStartingOffsetState(new MySqlOffsetContext.Loader(config), split)` 用 `IncrementalSplit.startupOffset` 的 map（`file/pos/gtids/event/row...`）构造 `MySqlOffsetContext`；
5. **快照阶段读到一半的恢复**：`SnapshotSplitState` 保留 `lowWatermark`/`highWatermark`，只有两者都非空才算完成；否则重新执行 `MySqlSnapshotFetchTask`（重新取 low/high 并扫描 + 回填）。

MySQL 的 `DataSourceDialect.commitChangeLogOffset` 是默认空实现（基类 [DataSourceDialect.java:60](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/dialect/DataSourceDialect.java#L60)），不像 PostgreSQL 那样在 `notifyCheckpointComplete` 时向复制槽提交 `confirmed_flush_lsn`；MySQL 没有任何外部位点状态需要提交，恢复完全依赖 Split State。

## 7.4 表结构历史恢复

Debezium 处理行事件时依赖 `databaseSchema`；SeaTunnel 用 `EmbeddedDatabaseHistory` 在内存中维护，并在每个 split 的上下文配置时重新灌入。`JdbcSourceFetchTaskContext.registerDatabaseHistory`（[JdbcSourceFetchTaskContext.java:167](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java#L167)）：

```java
// JdbcSourceFetchTaskContext.java:167-212（节选）
protected void registerDatabaseHistory(
        SourceSplitBase sourceSplitBase, JdbcConnection connection) {
    List<TableChanges.TableChange> engineHistory = new ArrayList<>();
    if (sourceSplitBase instanceof SnapshotSplit) {
        SnapshotSplit snapshotSplit = (SnapshotSplit) sourceSplitBase;
        engineHistory.add(
                dataSourceDialect.queryTableSchema(connection, snapshotSplit.getTableId()));
    } else {
        IncrementalSplit incrementalSplit = (IncrementalSplit) sourceSplitBase;
        Map<TableId, byte[]> historyTableChanges = incrementalSplit.getHistoryTableChanges();
        for (TableId tableId : incrementalSplit.getTableIds()) {
            if (historyTableChanges != null && historyTableChanges.containsKey(tableId)) {
                SchemaAndValue schemaAndValue =
                        jsonConverter.toConnectData("topic", historyTableChanges.get(tableId));
                Struct deserializedStruct = (Struct) schemaAndValue.value();
                TableChanges tableChanges =
                        tableChangeSerializer.deserialize(
                                Collections.singletonList(deserializedStruct), false);
                // ... 取出唯一的 TableChange 放入 engineHistory
                continue;
            }
            engineHistory.add(dataSourceDialect.queryTableSchema(connection, tableId));
        }
    }

    EmbeddedDatabaseHistory.registerHistory(
            sourceConfig.getDbzConfiguration()
                    .getString(EmbeddedDatabaseHistory.DATABASE_HISTORY_INSTANCE_NAME),
            engineHistory);
}
```

要点：

- **快照分片**：直接查询当前表结构作为历史；
- **增量分片**：优先反序列化 `IncrementalSplit.historyTableChanges` 中该表的 `TableChanges`；缺失则查询当前表结构；
- 通过 `database.history.instance.name`（配置为 `UUID_subtaskId`，每个 `SourceConfig` 独立）把 `engineHistory` 注册到 `EmbeddedDatabaseHistory`；
- 这样 Debezium 不需要从 binlog 头部重放 DDL 来重建 schema，从任意 split 位点启动都能正确解析行事件。

---

# 第 8 章 端到端示例、排障与调优

## 8.1 一条 UPDATE 在 exactly_once 下的完整轨迹

表 `shop.orders(id BIGINT PRIMARY KEY, status VARCHAR(16), amount DECIMAL(10,2))`，已有行 `(7, 'CREATED', 90.00)`；配置 `startup.mode=initial`、`exactly_once=true`、`snapshot.split.size` 使得 id=7 落在分片所在 chunk。

```sql
-- T_idle：偶发执行
UPDATE shop.orders SET status = 'PAID', amount = 100.00 WHERE id = 7;
```

假设时间线：

| 时刻 | 事件 | binlog 位点 |
|---|---|---|
| T0 | 分片取 `lowWatermark` | `B_low = (mysql-bin.000010, 4000, gtid=A:1-100)` |
| T1 | 分片 `SELECT ... WHERE id < 100000` 扫过 id=7（读到 `CREATED, 90.00`） | — |
| T2 | 业务执行上面的 UPDATE | 位点 `(..., 4200)` |
| T3 | 分片扫描结束，取 `highWatermark` | `B_high = (..., 4300)` |

exactly-once 下的输出：

1. **快照队列**：`LOW(B_low)` → snapshot record `(id=7, CREATED, 90)`（op=r）→ 其他行 → `HIGH(B_high)`；
2. **回填任务**：从 `B_low` 开始读 binlog，读到 T2 的 UPDATE 事件 → `SourceRecord(op=u, before=(7,CREATED,90), after=(7,PAID,100), sourceOffset≈4200)`；继续读到 `BinlogOffset >= B_high` → 发 `END`；
3. **ScanFetcher 合并**：`outputBuffer[7]` 先被快照记录占据，回填段的 UPDATE 命中分片主键区间 → `rewriteOutputBuffer` 用 `envelope.read(after)` 覆盖 `outputBuffer[7]`；输出 `[LOW, (7, PAID, 100) + 其他行, HIGH]`；
4. **反序列化**：`UPDATE_BEFORE`/`UPDATE_AFTER`？不是——回填后的记录是 `envelope.read`（READ），`SeaTunnelRowDebeziumDeserializeSchema` 对 `READ` 只输出一条 `RowKind.INSERT` 的 `(7, PAID, 100)`；
5. **增量阶段**（`startupOffset = min(highWatermark)` = `B_high`）：
   - 后续对 id=7 的 UPDATE（位点 > B_high）在未进入纯增量阶段前，因为主键在分片区间内且位点 > 该分片 high → `shouldEmit=true`，正常输出 `UPDATE_BEFORE/UPDATE_AFTER`；
   - 若某个分片 high 更大，则增量流里位点在 (minHigh, 该分片 high] 且主键落入该分片区间的记录会被 `shouldEmit` 丢弃（其效果已包含在对应分片的回填里）。

如果没有回填（`exactly_once=false`），同一时间线会出现：快照输出 `(7, CREATED, 90)`；增量从 `B_low` 开始重放，会把 T2 的 UPDATE 再发一次（`UPDATE_BEFORE CREATED, UPDATE_AFTER PAID`）。对下游 upsert 来说结果正确，但对追加型 sink 会出现“先 CREATED 插入、再 CREATED→PAID 更新”的重复语义——这就是 at-least-once 与 exactly-once 在数据上的差异。

## 8.2 常见问题与排查

| 现象 / 报错 | 根因 | 处理 |
|---|---|---|
| `Exactly once is enabled, but not found primary key or unique key for table xxx` | 分片列找不到：无主键/唯一键或 `snapshotSplitColumn` 不在唯一键中 | 加主键/唯一键，或关闭 `exactly_once`，或配置合法 `snapshotSplitColumn` |
| `Cannot read the binlog filename and position via 'SHOW MASTER STATUS'` | binlog 未开启、账号无权限、或结果为空 | 检查 `log_bin=ON`、`REPLICATION CLIENT` 权限 |
| 多个 Reader 报 server-id 冲突 / 重复连接 | `server-id` 为单值，Reader 并行度 > 1 | 配置范围（如 `5400-5416`），范围长度 >= Reader 并行度 |
| 快照/回填阶段 OOM | `exactly_once=true` 无界队列 + `outputBuffer` 持有一整片数据 | 降低 `snapshot.split.size`；减少源并行度；评估关闭 exactly_once |
| `Read split <split> error due to ...` | 快照/回填任务抛异常（如 binlog 被 purge、权限、DDL 解析） | 查看 cause；确认 binlog 保留时间 ≥ 快照/恢复窗口；修复后从 checkpoint 重跑 |
| `Failed to resolve schemaChangeEvent, just skip.`（warn） | DDL 不在白名单 / 属于未捕获表 / 解析失败 | 查看 DDL 原文；当前只支持 ALTER TABLE 的 4 类列变更 |
| `Not found table ..., skip schema change event ...`（error） | DDL 指向的表不在 `tables`（未配置捕获） | 检查 `table-names` / schema |
| 恢复后 binlog 卡住 / 等不存在的 GTID | checkpoint 的 GTID 集合与服务器不一致（如手工改过 offset、主从切换） | 依赖 `GtidUtils.fixRestoredGtidSet` 裁剪；确认主库 GTID 已保留；必要时从新快照启动 |
| `stop.mode=specific/latest` 作业不结束 | 基线代码正常流式路径未实现 stopOffset 停止判断（见 5.5） | 不要依赖 stop.mode 停止；用作业取消或外部调度 |
| 增量记录出现 `binlog_format=STATEMENT` 解析异常 | 非 ROW 格式无法提供行镜像 | 设置 `binlog_format=ROW`、`binlog_row_image=FULL` |

## 8.3 调优清单

| 目标 | 建议 |
|---|---|
| 降低快照内存 | 调小 `snapshot.split.size`（默认 8096）与 `snapshot.fetch.size`（默认 1024），或降低 Reader 并行度 |
| 提升快照吞吐 | 增大并行度（同时准备足够长度的 `server-id` 范围）；确保主键为递增/均匀分布的 `BIGINT`；分布不均时利用 `sample-sharding.threshold` / `inverse-sampling.rate` |
| 控制回填开销 | 回填窗口 ≈ 单分片读取耗时；缩短单分片扫描时间（并发 + 合理分片大小）可减少窗口内 binlog 量 |
| 大事务/位点恢复 | 开启 GTID（`gtid_mode=ON`、`enforce_gtid_consistency=ON`），避免手工改位点；保证 `binlog_expire_logs_seconds` 大于最长恢复窗口 |
| 增量延迟 | 调整 `incremental.parallelism` 与任务并行度；监控 `CDCRecordFetchDelay` / `CDCRecordEmitDelay` 指标 |
| 高可用 | 保证 `server-id` 范围足够；关注 `debezium` 透传不要覆盖 `offset.flush.interval.ms`、`database.history` 等关键属性 |

---

# 附录 A 源码索引

## A.1 connector-cdc-base（与 MySQL 相关的共享类）

| 主题 | 链接 |
|---|---|
| `IncrementalSource`（createReader/createEnumerator/restoreEnumerator） | [IncrementalSource.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/IncrementalSource.java#L85) |
| `HybridSplitAssigner` | [HybridSplitAssigner.java:95](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/HybridSplitAssigner.java#L95) |
| `SnapshotSplitAssigner`（checkpoint 完成判定） | [SnapshotSplitAssigner.java:247](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/SnapshotSplitAssigner.java#L247) |
| `IncrementalSplitAssigner`（起始位点） | [IncrementalSplitAssigner.java:219](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L219) |
| `AbstractJdbcSourceChunkSplitter`（切分列/切分策略） | [AbstractJdbcSourceChunkSplitter.java:64](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/splitter/AbstractJdbcSourceChunkSplitter.java#L64) |
| `IncrementalSourceScanFetcher`（exactly_once 归并） | [IncrementalSourceScanFetcher.java:148](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L148) |
| `IncrementalSourceStreamFetcher`（shouldEmit / configureFilter） | [IncrementalSourceStreamFetcher.java:221](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L221) |
| `IncrementalSourceRecordEmitter` | [IncrementalSourceRecordEmitter.java:130](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceRecordEmitter.java#L130) |
| `JdbcSourceFetchTaskContext`（rewriteOutputBuffer / registerDatabaseHistory） | [JdbcSourceFetchTaskContext.java:98](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java#L98) |
| `IncrementalSplitState`（pure increment phase） | [IncrementalSplitState.java:77](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/split/state/IncrementalSplitState.java#L77) |
| `AbstractSchemaChangeResolver` | [AbstractSchemaChangeResolver.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/schema/AbstractSchemaChangeResolver.java) |
| `SeaTunnelRowDebeziumDeserializeSchema` | [SeaTunnelRowDebeziumDeserializeSchema.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/debezium/row/SeaTunnelRowDebeziumDeserializeSchema.java#L99) |
| `Offset`（isAtOrAfter 等） | [Offset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/offset/Offset.java) |

## A.2 connector-cdc-mysql

| 主题 | 链接 |
|---|---|
| `MySqlIncrementalSource` | [MySqlIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSource.java#L58) |
| `MySqlIncrementalSourceFactory` | [MySqlIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlIncrementalSourceFactory.java) |
| `MySqlSourceConfigFactory` | [MySqlSourceConfigFactory.java:60](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/config/MySqlSourceConfigFactory.java#L60) |
| `MySqlDialect` | [MySqlDialect.java:53](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlDialect.java#L53) |
| `MySqlChunkSplitter` | [MySqlChunkSplitter.java:39](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/enumerator/MySqlChunkSplitter.java#L39) |
| `MySqlSourceFetchTaskContext` | [MySqlSourceFetchTaskContext.java:112](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/MySqlSourceFetchTaskContext.java#L112) |
| `MySqlSnapshotSplitReadTask` | [MySqlSnapshotSplitReadTask.java:127](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotSplitReadTask.java#L127) |
| `MySqlSnapshotFetchTask`（回填调度） | [MySqlSnapshotFetchTask.java:82](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/scan/MySqlSnapshotFetchTask.java#L82) |
| `MySqlBinlogFetchTask` / `MySqlBinlogSplitReadTask` | [MySqlBinlogFetchTask.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L63) / [MySqlBinlogFetchTask.java:121](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/reader/fetch/binlog/MySqlBinlogFetchTask.java#L121) |
| `BinlogOffset` | [BinlogOffset.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/offset/BinlogOffset.java#L32) |
| `MySqlUtils`（切分 SQL） | [MySqlUtils.java:55](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlUtils.java#L55) |
| `MySqlConnectionUtils.currentBinlogOffset` | [MySqlConnectionUtils.java:89](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/utils/MySqlConnectionUtils.java#L89) |
| `MySqlSchemaChangeResolver` / `CustomMySqlAntlrDdlParser` | [MySqlSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/MySqlSchemaChangeResolver.java#L32) / [CustomMySqlAntlrDdlParser.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/mysql/source/parser/CustomMySqlAntlrDdlParser.java#L38) |
| `MySqlStreamingChangeEventSource` / `GtidUtils` | [MySqlStreamingChangeEventSource.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/MySqlStreamingChangeEventSource.java#L99) / [GtidUtils.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-mysql/src/main/java/io/debezium/connector/mysql/GtidUtils.java#L38) |

---

# 附录 B 关键配置速查

| 配置 | 默认 | 说明 |
|---|---|---|
| `url` | — | JDBC URL（必填） |
| `username` / `password` | — | 账号（必填） |
| `database-names` / `table-names` / `table-pattern` | — | 捕获范围（`table-names` 与 `table-pattern` 互斥） |
| `server-id` | — | 可为单值或范围；每个 Reader 需唯一 |
| `server-time-zone` | 系统时区 | 传给 Debezium 的 `database.serverTimezone` 与反序列化时区 |
| `startup.mode` | `INITIAL` | `INITIAL` / `EARLIEST` / `LATEST` / `SPECIFIC` |
| `stop.mode` | `NEVER` | `LATEST` / `SPECIFIC` / `NEVER`（基线中停止逻辑未在正常流式路径实现，见 5.5） |
| `exactly_once` | `false` | 仅 `startup.mode=initial` 可用；开启后走 4.x 的回填逻辑 |
| `schema-changes.enabled` | `false` | 是否发 DDL（仅 4 类列变更） |
| `snapshot.split.size` | `8096` | 快照分片目标行数 |
| `snapshot.fetch.size` | `1024` | 快照读取 fetch size |
| `incremental.parallelism` | `1` | 增量分片/Reader 数 |
| `sample-sharding.threshold` | `1000` | 触发采样分片的阈值 |
| `inverse-sampling.rate` | `1000` | 采样率倒数（1/1000） |
| `chunk-key.even-distribution.factor.lower-bound` | `0.05` | 分布因子下界 |
| `chunk-key.even-distribution.factor.upper-bound` | `1000` | 分布因子上界 |
| `debezium` | — | 透传 Debezium 原生属性（可覆盖上面任何内部属性，谨慎使用） |
