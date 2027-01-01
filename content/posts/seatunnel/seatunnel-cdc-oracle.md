---
title: "SeaTunnel CDC 分册（三）：Oracle-CDC 深度解析"
date: 2026-12-15T22:06:39+08:00
lastmod: 2026-12-15T22:06:39+08:00
draft: false
categories: ["SeaTunnel"]
tags: ["SeaTunnel", "Oracle", "CDC", "源码"]
series: ["SeaTunnel CDC 源码解析"]
order: 4
ShowToc: false
---
> **文档编号**：v1  
> **创建日期**：2026-12-15  
> **分册说明**：本文是主文档 [SeaTunnel_CDC原理与流程_MySQL_PostgreSQL_Oracle_v1.md](/posts/seatunnel/seatunnel-cdc-overview/) 的 **Oracle 分册**，聚焦 Oracle-CDC 的细粒度源码分析（重点：LogMiner 有界读取）。共享基座、MySQL、PostgreSQL 与横向对比见主文档。  
> **代码基线**：`apache/seatunnel` `dev` 分支，提交 `b2bb2f8d7`（2025-08-20），版本 `2.3.12-SNAPSHOT`  
> **链接约定**：源码链接使用绝对路径 Markdown 链接（指向本机 `D:/Seatunnal/seatunnel` 代码），行号以基线提交为准；代码片段均为标注了省略的节选

| 版本 | 日期 | 变更说明 |
|---|---|---|
| v1 | 2026-12-15 | 初版：Oracle-CDC 配置校验、LogMiner 策略、SCN 快照、LogMiner 有界读取、Schema 演进、RedoLogOffset、恢复与排障 |

---

## 目录

- [第 1 章 定位、调用链与源码地图](#第-1-章-定位调用链与源码地图)
  - [1.1 端到端数据路径](#11-端到端数据路径)
  - [1.2 核心类与源码地图](#12-核心类与源码地图)
  - [1.3 关键配置项](#13-关键配置项)
- [第 2 章 配置装配与校验](#第-2-章-配置装配与校验)
  - [2.1 OracleSourceConfigFactory：属性清单与设计意图](#21-oraclesourceconfigfactory属性清单与设计意图)
  - [2.2 配置校验 validateConfig](#22-配置校验-validateconfig)
  - [2.3 LogMiner 策略：online_catalog vs redo_log_catalog](#23-logminer-策略online_catalog-vs-redo_log_catalog)
  - [2.4 表发现、切分与行数估算](#24-表发现切分与行数估算)
- [第 3 章 快照阶段：SCN、扫描与回填入口](#第-3-章-快照阶段scn扫描与回填入口)
  - [3.1 low/high watermark：CURRENT_SCN](#31-lowhigh-watermarkcurrent_scn)
  - [3.2 快照扫描与快照上下文](#32-快照扫描与快照上下文)
  - [3.3 回填入口：OracleSnapshotFetchTask](#33-回填入口oraclesnapshotfetchtask)
- [第 4 章 LogMiner 有界读取（重点）](#第-4-章-logminer-有界读取重点)
  - [4.1 为什么需要“有界读取”](#41-为什么需要有界读取)
  - [4.2 RedoLogSplitReadTask：从有界 split 到专用 processor](#42-redologsplitreadtask从有界-split-到专用-processor)
  - [4.3 EventProcessorFactory：按 buffer 类型包装 CDC processor](#43-eventprocessorfactory按-buffer-类型包装-cdc-processor)
  - [4.4 reachEndingOffset：停止条件与 END watermark](#44-reachendingoffset停止条件与-end-watermark)
  - [4.5 停止如何沿调用栈传播](#45-停止如何沿调用栈传播)
  - [4.6 触发停止的行为什么不被处理（边界语义）](#46-触发停止的行为什么不被处理边界语义)
  - [4.7 事务跨越 high watermark 的行为](#47-事务跨越-high-watermark-的行为)
  - [4.8 与常规增量流的分界：NO_STOPPING_OFFSET](#48-与常规增量流的分界no_stopping_offset)
  - [4.9 只读 flush 与 LogMinerAdapter 的 <= 修复](#49-只读-flush-与-logmineradapter-的--修复)
  - [4.10 完整时序图与排查要点](#410-完整时序图与排查要点)
- [第 5 章 增量阶段：LogMiner 常规读取](#第-5-章-增量阶段logminer-常规读取)
  - [5.1 OracleRedoLogFetchTask 的启动](#51-oracleredologfetchtask-的启动)
  - [5.2 LogMinerStreamingChangeEventSource 主循环](#52-logminerstreamingchangeeventsource-主循环)
  - [5.3 Processor 如何消费 LogMinerEventRow](#53-processor-如何消费-logminereventrow)
  - [5.4 Oracle 的 stopOffset 与流结束](#54-oracle-的-stopoffset-与流结束)
- [第 6 章 Schema 演进（DDL）](#第-6-章-schema-演进ddl)
  - [6.1 硬约束：redo_log_catalog](#61-硬约束redo_log_catalog)
  - [6.2 解析、应用与发送](#62-解析应用与发送)
  - [6.3 限制与边界](#63-限制与边界)
- [第 7 章 RedoLogOffset、选项与恢复](#第-7-章-redologoffset选项与恢复)
  - [7.1 RedoLogOffset 字段与比较](#71-redologoffset-字段与比较)
  - [7.2 RedoLogOffsetFactory 与可选模式](#72-redologoffsetfactory-与可选模式)
  - [7.3 恢复与容错](#73-恢复与容错)
- [第 8 章 前置条件、端到端示例与排障](#第-8-章-前置条件端到端示例与排障)
  - [8.1 数据库前置条件](#81-数据库前置条件)
  - [8.2 一条 UPDATE 的旅程](#82-一条-update-的旅程)
  - [8.3 常见问题与排查](#83-常见问题与排查)
  - [8.4 调优清单](#84-调优清单)
- [附录 A 源码索引](#附录-a-源码索引)
- [附录 B 关键配置速查](#附录-b-关键配置速查)

---

# 第 1 章 定位、调用链与源码地图

## 1.1 端到端数据路径

Oracle-CDC（`Oracle-CDC`）= **Debezium `OracleConnector`（LogMiner 解析 Redo Log）+ SeaTunnel 增量快照框架**。Source 类 [OracleIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSource.java#L58) 继承 `IncrementalSource<T, JdbcSourceConfig>`，实现 `SupportParallelism` 与 `SupportSchemaEvolution`。

```mermaid
flowchart TD
    A["OracleIncrementalSource"] --> B["createEnumerator<br/>OracleDialect.discoverDataCollections"]
    A --> C["createReader(subtask)"]

    B --> D["HybridSplitAssigner / IncrementalSplitAssigner"]
    D --> E["OracleChunkSplitter.generateSplits"]
    E --> F["SnapshotSplit: pk 区间 + low/high SCN"]

    C --> G["IncrementalSourceReader"]
    G --> H["IncrementalSourceSplitReader"]
    H -->|SnapshotSplit| I["IncrementalSourceScanFetcher"]
    I --> J["OracleSnapshotFetchTask"]
    J --> J1["OracleSnapshotSplitReadTask<br/>low SCN / SELECT / high SCN"]
    J -->|"exactly_once 且 low != high"| J2["OracleRedoLogFetchTask.RedoLogSplitReadTask<br/>LogMiner 有界读取 (low, high)"]
    J1 --> Q["ChangeEventQueue"]
    J2 --> Q
    Q --> I
    I -->|"合并后的 SourceRecords"| EM["IncrementalSourceRecordEmitter"]

    H -->|IncrementalSplit| K["IncrementalSourceStreamFetcher"]
    K --> L["OracleRedoLogFetchTask"]
    L --> M["LogMinerStreamingChangeEventSource<br/>LogMiner 会话"]
    M --> Q2["ChangeEventQueue"]
    Q2 --> K
    K -->|"shouldEmit 过滤"| EM

    EM --> DS["SeaTunnelRowDebeziumDeserializeSchema / DebeziumJsonDeserializeSchema"]
    DS --> ROW["SeaTunnelRow / SchemaChangeEvent"]
```

## 1.2 核心类与源码地图

| 类 | 职责 | 关键入口 |
|---|---|---|
| `OracleIncrementalSource` | 组装配置工厂、方言、OffsetFactory、反序列化器 | [OracleIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSource.java#L58) |
| `OracleIncrementalSourceFactory` | `OptionRule` 与创建 Source | [OracleIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSourceFactory.java) |
| `OracleSourceConfigFactory` | Debezium 属性装配（LogMiner 策略、只读、历史等） | [OracleSourceConfigFactory.java:81](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L81) |
| `OracleSourceOptions` | `startup.mode`/`stop.mode`/`schema-names`/`use_select_count`/`skip_analyze` | [OracleSourceOptions.java:31](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L31) |
| `OracleDialect` | 表发现（来自 `tableMap`）、schema、FetchTask 工厂、大小写判断 | [OracleDialect.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleDialect.java) |
| `OracleChunkSplitter` | Oracle 切分 SQL 委托 | [OracleChunkSplitter.java:43](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/enumerator/OracleChunkSplitter.java#L43) |
| `OracleSourceFetchTaskContext` | 每个 split 的 Debezium 上下文 | [OracleSourceFetchTaskContext.java:72](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L72) |
| `OracleSnapshotFetchTask` | 快照读取 + exactly_once 回填调度 | [OracleSnapshotFetchTask.java:47](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L47) |
| `OracleSnapshotSplitReadTask` | low/high SCN watermark + 分片 `SELECT` | [OracleSnapshotSplitReadTask.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotSplitReadTask.java#L58) |
| `OracleRedoLogFetchTask` | 增量/回填的 LogMiner 读取任务；内部类 `RedoLogSplitReadTask` | [OracleRedoLogFetchTask.java:44](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/OracleRedoLogFetchTask.java#L44) |
| `EventProcessorFactory` | 按 buffer 类型返回包装过的 CDC processor；有界停止逻辑 | [EventProcessorFactory.java:50](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/EventProcessorFactory.java#L50) |
| `RedoLogOffset` / `RedoLogOffsetFactory` | SCN 位点模型与构造 | [RedoLogOffset.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffset.java#L32) / [RedoLogOffsetFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffsetFactory.java) |
| `OracleSchemaChangeResolver` + `CustomOracleAntlrDdlParser` | DDL → `AlterTableColumnsEvent` | [OracleSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSchemaChangeResolver.java#L32) |
| `io.debezium.connector.oracle.logminer.*` | 从 Debezium 1.9.8 复制/改造的 LogMiner 读取、只读 flush、processor | [LogMinerStreamingChangeEventSource.java:72](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerStreamingChangeEventSource.java#L72) |

## 1.3 关键配置项

`OracleIncrementalSourceFactory.optionRule()`：

| 类别 | 选项 |
|---|---|
| 必填 | `username`、`password` |
| 成组（bundled） | `hostname` + `port`（当不使用 `url` 时） |
| 可选 | `url`、`database-names`、`schema-names`、`use_select_count`、`skip_analyze`、`server-time-zone`、`connect-timeout-ms`、`connect-max-retries`、`connection-pool-size`、`chunk-key.even-distribution.factor.lower-bound`、`chunk-key.even-distribution.factor.upper-bound`、`sample-sharding.threshold`、`table-names-config`、`schema-changes.enabled` |
| 可选 | `startup.mode`、`stop.mode` |
| 条件项（OptionRule 中声明） | `startup.mode=specific` → `startup.specific-offset.pos`；`stop.mode=specific` → `stop.specific-offset.pos`；`startup.mode=timestamp` → `startup.timestamp`；`stop.mode=timestamp` → `stop.timestamp`；`startup.mode=initial` → `exactly_once` |

代码实际可选模式（[OracleSourceOptions.java:31](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L31) 与 [OracleSourceOptions.java:42](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L42)）：

| 选项 | 默认 | `singleChoice` 实际允许值 |
|---|---|---|
| `startup.mode` | `INITIAL` | `INITIAL` / `LATEST` |
| `stop.mode` | `NEVER` | 仅 `NEVER` |

> 注意：`OptionRule` 里保留了 `specific` / `timestamp` 的条件项，`description` 也写了 `earliest` / `timestamp` / `specific`，但 `singleChoice` 只列了 `INITIAL`、`LATEST`（stop 只有 `NEVER`），因此配置校验层面这些模式目前不可达。根因在 `RedoLogOffsetFactory`：`specific(filename,pos)` 与 `timestamp(long)` 都抛 `UnsupportedOperationException`（见 7.2）。

---

# 第 2 章 配置装配与校验

## 2.1 OracleSourceConfigFactory：属性清单与设计意图

`OracleIncrementalSource.createSourceConfigFactory`（[OracleIncrementalSource.java:83](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSource.java#L83)）把 `schema-names`、`use_select_count`、`skip_analyze`、`originUrl` 注入 `OracleSourceConfigFactory`；`OracleSourceConfigFactory.create(int subtask)` 拼装 Debezium 属性（[OracleSourceConfigFactory.java:81](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L81) 起）：

```java
// OracleSourceConfigFactory.java:81-112（节选，注释为中文说明）
props.setProperty("connector.class", OracleConnector.class.getCanonicalName());
props.setProperty("database.server.name", "oracle_logminer");
props.setProperty("database.url", checkNotNull(originUrl));
props.setProperty("database.user", checkNotNull(username));
props.setProperty("database.password", checkNotNull(password));
props.setProperty("database.dbname", checkNotNull(databaseList.get(0)));

// database history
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

| 属性 | 说明 | 设计意图 |
|---|---|---|
| `connector.class = OracleConnector` | Debezium Oracle Connector | 基于 LogMiner 的 Oracle CDC |
| `database.server.name = oracle_logminer` | 固定逻辑名 | Debezium topic/partition 前缀 |
| `database.url` | 原始 JDBC URL（`originUrl`） | 用户 URL 优先；未配置时用 `hostname` + `port` 拼接（[OracleSourceConfigFactory.java:113](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L113)） |
| `database.dbname = databaseList.get(0)` | 单库名 | Oracle 连接绑定单个数据库（`validateConfig` 强制 `databaseList.size()==1`） |
| `database.history = EmbeddedDatabaseHistory` | 内存表结构历史，实例名 `UUID_subtask` | 同 MySQL：不走外部 schema history 存储 |
| `include.schema.changes` | `schemaChangeEnabled` | 控制是否发出 DDL 事件 |
| `log.mining.strategy` | 默认 `online_catalog`（常量 `LOG_MINING_STRATEGY_DEFAULT = "online_catalog"`，[OracleSourceConfigFactory.java:43](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L43)）；开启 schema changes 时强制 `redo_log_catalog` | 见 2.3 |
| `log.mining.read.only = true` | **硬编码**（[OracleSourceConfigFactory.java:110](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L110)） | LogMiner 使用只读 flush 策略，见 4.9 |
| `tombstones.on.delete=false` | 不发送 delete tombstone | — |
| `schema.include.list` | 来自 `schema-names` | — |
| `table.include.list` | 由 `table-names` 生成；`db.schema.table` 裁剪为 `schema.table`（[OracleSourceConfigFactory.java:125](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L125) 起） | Oracle 标识符约定 `schema.table` |
| `debezium` 透传 | `dbzProperties` 最后 `props.putAll`；若开启 schema changes 而透传把 `log.mining.strategy` 改回 `online_catalog`，直接抛 `IllegalArgumentException` | 见 2.3 |

## 2.2 配置校验 validateConfig

`OracleSourceConfigFactory.validateConfig`（[OracleSourceConfigFactory.java:186](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L186)）：

| 校验 | 规则 | 违反时异常 |
|---|---|---|
| database 数量 | `databaseList.size() == 1` | `Oracle only supports single database, databaseList: ...` |
| database 名 | 所有字母必须大写 | `Oracle database name must be in all uppercase, database: ...` |
| 表名格式 | 分割后 3 段（`db.schema.table`）或 2 段（`schema.table`） | `Oracle table name format must be is: ${database}.${schema}.${table} or ${schema}.${table}, table: ...` |
| 表名大小写 | 所有字母必须大写 | `Oracle table name must be in all uppercase, table: ...` |

原因：Oracle 未加引号的标识符默认以大写存储；Debezium Oracle 的 `table.include.list` 与 `TableId` 匹配依赖大写名称。小写名称会被校验提前拦截，避免运行时匹配不到表。

## 2.3 LogMiner 策略：online_catalog vs redo_log_catalog

`log.mining.strategy` 决定 LogMiner 从哪里读取数据字典来解析 redo：

| 策略 | 数据字典来源 | 特点 / 适用 |
|---|---|---|
| `online_catalog`（默认） | 当前数据库的在线数据字典（`SYSTEM` 表空间） | 无需额外字典 redo；要求数据库处于 OPEN 状态；开销较小 |
| `redo_log_catalog` | 重做日志中记录的字典（字典 redo） | 可在只读/备库/受限打开状态下挖掘；需要更多 UNDO/字典日志空间；**Schema 变更必须使用** |

SeaTunnel 的设置逻辑（[OracleSourceConfigFactory.java:102](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L102)）：

```text
props.setProperty(SCHEMA_CHANGE_KEY, String.valueOf(schemaChangeEnabled));
props.setProperty(LOG_MINING_STRATEGY_KEY,
        schemaChangeEnabled ? "redo_log_catalog" : LOG_MINING_STRATEGY_DEFAULT);
```

以及透传冲突检查（[OracleSourceConfigFactory.java:144](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L144) 起）：

```java
// OracleSourceConfigFactory.java:144-156（节选）
if (dbzProperties != null) {
    String debeziumSchemaChanges =
            dbzProperties.getProperty(SCHEMA_CHANGE_KEY, String.valueOf(schemaChangeEnabled));
    String debeziumLogMiningStrategy = dbzProperties.getProperty(LOG_MINING_STRATEGY_KEY);
    if (Boolean.parseBoolean(debeziumSchemaChanges)
            && LOG_MINING_STRATEGY_DEFAULT.equals(debeziumLogMiningStrategy)) {
        throw new IllegalArgumentException(
                "Debezium log mining strategy must be set to redo_log_catalog when schema changes are enabled");
    }
    props.putAll(dbzProperties);
}
```

- 开启 `schema-changes.enabled` 时，如果你同时用 `debezium["log.mining.strategy"] = "online_catalog"` 覆盖，启动就抛 `IllegalArgumentException`；
- 未显式设置 `log.mining.strategy` 时，开启 schema changes 会自动选 `redo_log_catalog`，关闭时选 `online_catalog`。

## 2.4 表发现、切分与行数估算

### 表发现

`OracleDialect.discoverDataCollections`（[OracleDialect.java:93](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleDialect.java#L93)）：

```java
// OracleDialect.java:93-100（节选）
OracleSourceConfig oracleSourceConfig = (OracleSourceConfig) sourceConfig;
String database = oracleSourceConfig.getDbzConnectorConfig().getDatabaseName();
return tableMap.keySet().stream()
        .map(tableId -> new TableId(database, tableId.schema(), tableId.table()))
        .collect(Collectors.toList());
```

- **不会枚举数据库里的全部表**：捕获表集合来自 `tableMap`，即用户配置的 `table-names`（以及 `schema-names`）解析出的 `CatalogTable`；
- `isDataCollectionIdCaseSensitive`（[OracleDialect.java:73](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleDialect.java#L73)）只在 Oracle 11 返回 `true`（11g 的未加引号标识符大小写行为与 12c+ 不同），供分配器比较表名；
- `OracleSchema`（[OracleSchema.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleSchema.java#L38)）负责 `queryTableSchema(jdbc, tableId)` 读取表结构。

### 切分 SQL

`OracleChunkSplitter`（[OracleChunkSplitter.java:43](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/enumerator/OracleChunkSplitter.java#L43)）继承通用切分算法，委托 `OracleUtils`：

| 方法 | SQL（节选） | 说明 |
|---|---|---|
| `queryMinMax`（[OracleUtils.java:65](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleUtils.java#L65)） | `SELECT MIN(col), MAX(col) FROM schema.tbl` | 边界 |
| `queryApproximateRowCnt`（[OracleUtils.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleUtils.java#L85)） | 见下 | 行数估算策略可配 |
| `sampleDataFromColumn`（[OracleUtils.java:143](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleUtils.java#L143)） | `SELECT col FROM tbl WHERE MOD((col - (SELECT MIN(col) FROM tbl)), ?) = 0 ORDER BY col` | 服务端按模数采样 |
| `queryNextChunkMax`（[OracleUtils.java:220](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleUtils.java#L220)） | `SELECT MAX(col) FROM (SELECT col FROM tbl WHERE col >= ? ORDER BY col ASC) WHERE ROWNUM <= ?` | 不均匀分布逐片求上界 |

`queryApproximateRowCnt`（[OracleUtils.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleUtils.java#L85)）：

```java
// OracleUtils.java:85-112（节选）
Boolean useSelectCount = oracleSourceConfig.getUseSelectCount();
String rowCountQuery;
if (useSelectCount) {
    rowCountQuery = String.format("select count(*) from %s", quoteSchemaAndTable(tableId));
} else {
    rowCountQuery = String.format(
            "select NUM_ROWS from all_tables where TABLE_NAME = '%s'", tableId.table());
    Boolean skipAnalyze = oracleSourceConfig.getSkipAnalyze();
    if (!skipAnalyze) {
        final String analyzeTable = String.format(
                "analyze table %s compute statistics for table", quoteSchemaAndTable(tableId));
        jdbc.execute(analyzeTable);   // 先收集统计信息
    }
}
return jdbc.queryAndMap(rowCountQuery, rs -> rs.next() ? rs.getLong(1) : throw ...);
```

| 选项 | 默认 | 语义 |
|---|---|---|
| `use_select_count`（[OracleSourceOptions.java:57](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L57)） | `false` | `true` → `SELECT count(*)`（精确，但全表/索引扫描，大表慢且对源库有压力） |
| `skip_analyze`（[OracleSourceOptions.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L63)） | `false` | `false` → 先 `analyze table ... compute statistics for table` 再读 `all_tables.NUM_ROWS`；`true` → 直接用现有统计信息 |

> 生产注意：`skip_analyze=false` 时的 `ANALYZE TABLE` 会在源库上产生计算统计信息的开销/锁；对超大片或高峰期敏感的表，可设 `skip_analyze=true` 并确保统计信息较新，或使用 `use_select_count` 时应评估对源库压力。

---

# 第 3 章 快照阶段：SCN、扫描与回填入口

## 3.1 low/high watermark：CURRENT_SCN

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
    try {
        return jdbc.queryAndMap(SHOW_CURRENT_SCN, rs -> {
            if (rs.next()) {
                final String scn = rs.getString(1);
                return new RedoLogOffset(Scn.valueOf(scn).longValue());
            } else {
                throw new SeaTunnelException("Cannot read the scn via '" + SHOW_CURRENT_SCN + "'...");
            }
        });
    } catch (SQLException e) {
        throw new SeaTunnelException("Cannot read the redo log position via '" + SHOW_CURRENT_SCN + "'...", e);
    }
}
```

要点：

- 位点类型是 `RedoLogOffset`，这里只填了 `scn`（`commit_scn`、`lcr_position` 为空）；
- 需要账号对 `V$DATABASE` 有 SELECT 权限，否则 `ORA-00942` 被包装为 `SeaTunnelException`；
- `lowWatermark` 在 SELECT 扫描开始前取；`highWatermark` 在扫描完成后取；两者之间的 redo log 就是回填区间。

## 3.2 快照扫描与快照上下文

- `OracleSnapshotSplitReadTask` 继承 Debezium `AbstractSnapshotChangeEventSource<OraclePartition, OracleOffsetContext>`，`getSnapshottingTask` 返回 `new SnapshottingTask(false, true)`；
- `createDataEvents(ctx, tableId)` → `createDataEventsForTable`：构造针对切分列区间的 `SELECT`，`PreparedStatement` 绑定 `splitStart/splitEnd`，通过 `JdbcSourceEventDispatcher` 的 `SnapshotReceiver` 生成快照 `SourceRecord`（`op=r`）；
- `OracleSnapshotFetchTask` 将 `OracleSnapshotSplitReadTask` 与 `SnapshotSplitChangeEventSourceContext`（记录 low/high）配合使用，执行 `snapshotSplitReadTask.execute(changeEventSourceContext, partition, offsetContext)`。

`OracleSourceFetchTaskContext.configure`（[OracleSourceFetchTaskContext.java:98](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L98)）：

- 创建/复用 `OracleConnection`（子类构造时 `createOracleConnection(sourceConfig.getDbzConnectorConfig().getJdbcConfig())`，[OracleSourceFetchTaskContext.java:93](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L93)）；
- `registerDatabaseHistory(sourceSplitBase, connection)`（与其他连接器共用基类逻辑）；
- 创建 `OracleDatabaseSchema`（`OracleUtils.createOracleDatabaseSchema`）、`OraclePartition`、`OracleTaskContext`；
- **加载 offset 使用 `LogMinerOracleOffsetContextLoader`**（[OracleSourceFetchTaskContext.java:110](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L110)）：与 MySQL 的 `MySqlOffsetContext.Loader`、PG 的 `PostgresOffsetContext.Loader` 对应，从 split 起点（快照为 null；增量为 `RedoLogOffset`）构造 `OracleOffsetContext`；
- 队列容量：快照分片且 `exactly_once=true` → `Integer.MAX_VALUE`；否则用 `max.queue.size`；
- 创建 `JdbcSourceEventDispatcher`、快照/流式 metrics、`ErrorHandler`。

## 3.3 回填入口：OracleSnapshotFetchTask

`OracleSnapshotFetchTask.execute`（[OracleSnapshotFetchTask.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L99)）：

```java
// OracleSnapshotFetchTask.java:99-132（节选）
boolean changed =
        changeEventSourceContext.getHighWatermark()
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

`createBackfillRedoLogSplit`（[OracleSnapshotFetchTask.java:145](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L145)）：

```text
new IncrementalSplit(
    split.splitId(),                                  // 复用快照分片 splitId
    Collections.singletonList(split.getTableId()),    // 只处理当前表
    sourceContext.getLowWatermark(),                  // startupOffset = low SCN
    sourceContext.getHighWatermark(),                 // stopOffset  = high SCN
    new ArrayList<>())                                // 无 completedSnapshotSplitInfos
```

`createBackfillRedoLogReadTask`（[OracleSnapshotFetchTask.java:155](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L155)）对 Debezium 配置做三处覆盖后构造 `RedoLogSplitReadTask`：

```java
// OracleSnapshotFetchTask.java:155-182（节选）
Configuration dezConf =
        context.getSourceConfig()
                .getDbzConfiguration()
                .edit()
                .with(OracleSourceConfigFactory.SCHEMA_CHANGE_KEY, "false")
                .with("table.include.list",
                        split.getTableId().toString()
                                .substring(split.getTableId().toString().indexOf(".") + 1))
                // Disable heartbeat event in snapshot split fetcher
                .with(Heartbeat.HEARTBEAT_INTERVAL, 0)
                .build();
return new OracleRedoLogFetchTask.RedoLogSplitReadTask(
        new OracleConnectorConfig(dezConf),
        context.getConnection(),
        context.getDispatcher(),
        context.getErrorHandler(),
        context.getDatabaseSchema(),
        context.getSourceConfig().getOriginDbzConnectorConfig(),
        context.getStreamingChangeEventSourceMetrics(),
        backfillRedoLogSplit);
```

| 覆盖项 | 值 | 目的 |
|---|---|---|
| `include.schema.changes` | `"false"` | 回填不发 DDL，只合并数据变更 |
| `table.include.list` | `split.getTableId().toString()` 去掉第一个 `.` 及之前部分 | `TableId.toString()` 形如 `db.schema.table`，Oracle 的 `table.include.list` 需要 `schema.table`；只捕获当前表 |
| `Heartbeat.HEARTBEAT_INTERVAL` | `0` | 关闭心跳，避免有界读取被心跳干扰 |

`context.getConnection()`：回填任务复用 `OracleSourceFetchTaskContext` 的 `OracleConnection`；而常规增量 `OracleRedoLogFetchTask.execute` 会**另开**一条 `OracleConnection`（见 5.1）。回填事件与快照事件进入同一个 `ChangeEventQueue`，顺序与 MySQL 相同：

```text
LOW watermark → snapshot records... → HIGH watermark → backfill change records... → END watermark
```

---

---

# 第 4 章 LogMiner 有界读取（重点）

## 4.1 为什么需要“有界读取”

Oracle 的增量通道是 LogMiner：Debezium 启动一个 LogMiner 会话，持续从 `V$LOGMNR_CONTENTS` 拉取 `LogMinerEventRow`，直到作业停止。这与 MySQL 的“长期 binlog dump 连接”本质相同——**它是一个无限的流**。

但快照回填（3.3 节）需要的是一个**有界**的读取：从 `lowWatermark`（SCN）读到 `highWatermark`（SCN）就停止，并向下游发 `END` watermark，让 `IncrementalSourceScanFetcher.pollSplitRecordsIfExactlyOnce` 结束归并。实现这一点的难点在于：

1. LogMiner 的流式循环（`LogMinerStreamingChangeEventSource`）是按“时间窗口 + 事务聚合”设计的，本身没有“读到某个 SCN 就退出”的下推参数；
2. 停止必须发生在**事件已从结果集取出、但尚未进入事务缓冲/分发之前**的精确位置，且要让外层循环（`while (context.isRunning())`）优雅退出；
3. 正常增量流与回填任务共用同一套 `LogMinerStreamingChangeEventSource`，有界逻辑不能影响正常流。

SeaTunnel 的解法是 **“processor 拦截 + context 标志位”**：

```text
RedoLogSplitReadTask（LogMinerStreamingChangeEventSource 子类）
   └─ createProcessor() 改为调用 EventProcessorFactory.createProcessor(..., redoLogSplit)
        └─ 返回 CDCMemory/CDCEmbeddedInfinispan/CDCRemoteInfinispan LogMinerEventProcessor
              └─ 重写 processRow():
                     if (reachEndingOffset(...)) return;   // 到达 high：发 END、finished、不再处理该行
                     super.processRow(partition, row);
```

`reachEndingOffset` 里调用 `context.finished()` 把 `OracleSnapshotFetchTask.taskRunning` 置为 false → `context.isRunning()` 返回 false：

- `AbstractLogMinerEventProcessor.processResults` 的 `while (context.isRunning() && hasNextWithMetricsUpdate(resultSet))` 退出；
- `processor.process(partition, startScn, endScn)` 返回；
- `LogMinerStreamingChangeEventSource` 外层 `while (context.isRunning())` 退出；
- try-with-resources 关闭 processor，`execute` 返回，回填任务结束。

## 4.2 RedoLogSplitReadTask：从有界 split 到专用 processor

`OracleRedoLogFetchTask` 的内部静态类 `RedoLogSplitReadTask`（[OracleRedoLogFetchTask.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/OracleRedoLogFetchTask.java#L99)）：

```java
// OracleRedoLogFetchTask.java:99-166（节选）
public static class RedoLogSplitReadTask extends LogMinerStreamingChangeEventSource {

    private final IncrementalSplit redoLogSplit;         // 携带 startupOffset(low) / stopOffset(high)
    private final JdbcSourceEventDispatcher<OraclePartition> dispatcher;
    private final ErrorHandler errorHandler;
    private ChangeEventSourceContext context;
    private final OracleConnectorConfig connectorConfig;
    private final OracleConnection connection;
    private final OracleDatabaseSchema schema;
    private final OracleStreamingChangeEventSourceMetrics metrics;

    public RedoLogSplitReadTask(..., IncrementalSplit redoLogSplit) {
        super(connectorConfig, connection, dispatcher, errorHandler, Clock.SYSTEM, schema, jdbcConfig, metrics);
        ...
    }

    @Override
    public void execute(ChangeEventSourceContext context, OraclePartition oraclePartition,
                        OracleOffsetContext offsetContext) {
        this.context = context;
        super.execute(context, oraclePartition, offsetContext);
    }

    @Override
    protected LogMinerEventProcessor createProcessor(
            ChangeEventSourceContext context,
            OraclePartition partition,
            OracleOffsetContext offsetContext) {
        return EventProcessorFactory.createProcessor(
                context, connectorConfig, connection, dispatcher, partition,
                offsetContext, schema, metrics, errorHandler, redoLogSplit);
    }
}
```

要点：

| 点 | 说明 |
|---|---|
| 继承关系 | `RedoLogSplitReadTask extends LogMinerStreamingChangeEventSource`：复用 Debezium/SeaTunnel 的 LogMiner 主循环（连接、挖掘会话、批次、事务聚合） |
| 唯一的“有界”输入 | `redoLogSplit`（`IncrementalSplit`）：`startupOffset` 用于加载 `OracleOffsetContext`（在 `OracleSnapshotFetchTask.execute` 里用 `LogMinerOracleOffsetContextLoader` 从 `backfillSplit.getStartupOffset()` 构造），`stopOffset` 用于停止判断 |
| 重写的工厂方法 | `createProcessor` 不再走父类默认的 `bufferType.createProcessor(...)`，而是走 `EventProcessorFactory`，把 `redoLogSplit` 注入 processor |
| 父类前置改动 | 父类 `createProcessor` 由 `private` 改为 `protected`（见 4.9 的源码注释），子类才能覆盖 |
| 无额外停止 API | 不需要给 LogMiner 传“结束 SCN”，停止完全在客户端 processor 层完成 |

`OracleSnapshotFetchTask` 在执行回填时创建的是 `SnapshotRedoLogSplitChangeEventSourceContext`（[OracleSnapshotFetchTask.java:200](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L200)）：

```java
// OracleSnapshotFetchTask.java:200-211（节选）
public class SnapshotRedoLogSplitChangeEventSourceContext
        implements ChangeEventSource.ChangeEventSourceContext {
    public void finished() {
        taskRunning = false;
    }
    @Override
    public boolean isRunning() {
        return taskRunning;
    }
}
```

## 4.3 EventProcessorFactory：按 buffer 类型包装 CDC processor

`EventProcessorFactory.createProcessor`（[EventProcessorFactory.java:55](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/EventProcessorFactory.java#L55)）：

```java
// EventProcessorFactory.java:55-97（节选）
public static LogMinerEventProcessor createProcessor(
        ChangeEventSource.ChangeEventSourceContext context,
        OracleConnectorConfig connectorConfig,
        OracleConnection jdbcConnection,
        JdbcSourceEventDispatcher<OraclePartition> dispatcher,
        OraclePartition partition,
        OracleOffsetContext offsetContext,
        OracleDatabaseSchema schema,
        OracleStreamingChangeEventSourceMetrics metrics,
        ErrorHandler errorHandler,
        IncrementalSplit redoLogSplit) {
    final OracleConnectorConfig.LogMiningBufferType bufferType =
            connectorConfig.getLogMiningBufferType();
    if (bufferType.equals(OracleConnectorConfig.LogMiningBufferType.MEMORY)) {
        return new CDCMemoryLogMinerEventProcessor(..., redoLogSplit);
    } else if (bufferType.equals(OracleConnectorConfig.LogMiningBufferType.INFINISPAN_EMBEDDED)) {
        return new CDCEmbeddedInfinispanLogMinerEventProcessor(..., redoLogSplit);
    } else if (bufferType.equals(OracleConnectorConfig.LogMiningBufferType.INFINISPAN_REMOTE)) {
        return new CDCRemoteInfinispanLogMinerEventProcessor(..., redoLogSplit);
    } else {
        throw new IllegalArgumentException("not support this type of bufferType: " + bufferType);
    }
}
```

三类 processor 的继承关系与包装：

| Debezium buffer 类型 | 基类（Debezium） | SeaTunnel 包装类 | 有界逻辑 |
|---|---|---|---|
| `MEMORY` | `MemoryLogMinerEventProcessor` | `CDCMemoryLogMinerEventProcessor`（[EventProcessorFactory.java:108](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/EventProcessorFactory.java#L108)） | 重写 `processRow` |
| `INFINISPAN_EMBEDDED` | `EmbeddedInfinispanLogMinerEventProcessor` | `CDCEmbeddedInfinispanLogMinerEventProcessor` | 同上 |
| `INFINISPAN_REMOTE` | `RemoteInfinispanLogMinerEventProcessor` | `CDCRemoteInfinispanLogMinerEventProcessor` | 同上 |

三个包装类的 `processRow` 实现完全一致（仅基类不同）：

```java
// EventProcessorFactory.java（三个 CDC processor 中的 processRow，节选）
@Override
protected void processRow(OraclePartition partition, LogMinerEventRow row)
        throws SQLException, InterruptedException {
    if (reachEndingOffset(
            partition, row, redoLogSplit, errorHandler, dispatcher, context)) {
        return;                       // 已到 stopOffset：发 END 并 finished，该行不再处理
    }
    super.processRow(partition, row); // 正常交给 Debezium 的事务缓冲/分发逻辑
}
```

- `bufferType` 由 Debezium 配置 `log.mining.buffer.type` 控制（这是 Debezium Oracle 的标准配置，可由 SeaTunnel 的 `debezium` 透传覆盖）；无论选哪种 buffer，有界停止的行为一致；
- 除 `processRow` 外，其余（事务事件缓存、`handleCommit` 分发、DDL、LOB 等）完全沿用 Debezium 调用栈。

## 4.4 reachEndingOffset：停止条件与 END watermark

`EventProcessorFactory.reachEndingOffset`（[EventProcessorFactory.java:257](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/EventProcessorFactory.java#L257)）：

```java
// EventProcessorFactory.java:257-294（节选，注释为中文说明）
public static boolean reachEndingOffset(
        OraclePartition partition,
        LogMinerEventRow row,
        IncrementalSplit redoLogSplit,
        ErrorHandler errorHandler,
        JdbcSourceEventDispatcher dispatcher,
        ChangeEventSource.ChangeEventSourceContext context) {
    // check do we need to stop for fetch redo log for snapshot split.
    if (isBoundedRead(redoLogSplit)) {
        final RedoLogOffset currentRedoLogOffset = new RedoLogOffset(row.getScn().longValue());
        // reach the high watermark, the redo log fetcher should be finished
        if (currentRedoLogOffset.isAtOrAfter(redoLogSplit.getStopOffset())) {
            try {
                dispatcher.dispatchWatermarkEvent(
                        partition.getSourcePartition(),
                        redoLogSplit,
                        currentRedoLogOffset,          // END watermark 携带当前行的 SCN
                        WatermarkKind.END);
            } catch (InterruptedException e) {
                LOG.error("Send signal event error.", e);
                errorHandler.setProducerThrowable(
                        new DebeziumException("Error processing redo log signal event", e));
            }
            // tell fetcher the redo log task finished
            ((OracleSnapshotFetchTask.SnapshotRedoLogSplitChangeEventSourceContext) context)
                    .finished();                   // taskRunning = false
            return true;
        }
    }
    return false;
}

private static boolean isBoundedRead(IncrementalSplit redoLogSplit) {
    return !RedoLogOffset.NO_STOPPING_OFFSET.equals(redoLogSplit.getStopOffset());
}
```

逐项拆解：

| 步骤 | 细节 |
|---|---|
| 1. 是否处于“有界模式” | `isBoundedRead`：只要 `stopOffset != RedoLogOffset.NO_STOPPING_OFFSET` 就认为是回填（有界）读取；正常增量的 `stopOffset` 是 `NO_STOPPING_OFFSET`（见 4.8） |
| 2. 当前行位点 | `new RedoLogOffset(row.getScn().longValue())`：只取 `LogMinerEventRow.getScn()` 构造位点（不关心 commit_scn/lcr_position） |
| 3. 是否到达上界 | `currentRedoLogOffset.isAtOrAfter(redoLogSplit.getStopOffset())`：基类 `Offset.isAtOrAfter` 即 `compareTo >= 0`；`RedoLogOffset.compareTo` 按 `Scn` 数值比较，因此 **SCN 等于 stopOffset 的行也会触发停止** |
| 4. 发 END | `dispatcher.dispatchWatermarkEvent(partition.getSourcePartition(), redoLogSplit, currentRedoLogOffset, WatermarkKind.END)`：进入同一个 `ChangeEventQueue`，`ScanFetcher` 读到 END 就结束归并 |
| 5. 标记任务结束 | 把 `context` 强转为 `OracleSnapshotFetchTask.SnapshotRedoLogSplitChangeEventSourceContext`，调用 `finished()` → `OracleSnapshotFetchTask.taskRunning=false` → `context.isRunning()` 变 false |
| 6. 拦截该行 | 返回 `true` 后，`CDC*LogMinerEventProcessor.processRow` 直接 `return`，不会调用 `super.processRow(partition, row)` |

> 注意第 5 步的强转：只有回填场景才会同时满足“有界 + Snapshot context”。正常增量流使用的是 `OracleRedoLogFetchTask.RedoLogSplitChangeEventSourceContext`，但因为 `stopOffset = NO_STOPPING_OFFSET`，`isBoundedRead` 为 false，永远不会走到强转。

## 4.5 停止如何沿调用栈传播

`AbstractLogMinerEventProcessor.processResults`（[AbstractLogMinerEventProcessor.java:267](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/processor/AbstractLogMinerEventProcessor.java#L267)）：

```java
// AbstractLogMinerEventProcessor.java:267-278（节选）
protected void processResults(OraclePartition partition, ResultSet resultSet)
        throws SQLException, InterruptedException {
    while (context.isRunning() && hasNextWithMetricsUpdate(resultSet)) {
        counters.rows++;
        processRow(
                partition,
                LogMinerEventRow.fromResultSet(
                        resultSet, getConfig().getCatalogName(), isTrxIdRawValue()));
    }
}
```

`LogMinerStreamingChangeEventSource` 的主循环（[LogMinerStreamingChangeEventSource.java:181](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerStreamingChangeEventSource.java#L181) 起）：

```java
// LogMinerStreamingChangeEventSource.java:180-260（节选，注释为中文说明）
try (LogMinerEventProcessor processor = createProcessor(context, partition, offsetContext)) {
    ...
    int retryAttempts = 1;
    Stopwatch sw = Stopwatch.accumulating().start();
    while (context.isRunning()) {
        ...
        endScn = calculateEndScn(jdbcConnection, startScn, endScn);
        ...
        flushStrategy.flush(jdbcConnection.getCurrentScn());
        ...
        if (context.isRunning()) {
            if (!startMiningSession(jdbcConnection, startScn, endScn, retryAttempts)) {
                retryAttempts++;
            } else {
                retryAttempts = 1;
                startScn = processor.process(partition, startScn, endScn);  // 内部 processResults 逐行 processRow
                ...
            }
            pauseBetweenMiningSessions();
        }
    }
}
```

把 4.4 的 `finished()` 放回调用链看，终止是**层层条件检查自然退出**的：

```mermaid
sequenceDiagram
    autonumber
    participant FT as OracleSnapshotFetchTask
    participant RT as RedoLogSplitReadTask
    participant SRC as LogMinerStreamingChangeEventSource 主循环
    participant P as CDC LogMinerEventProcessor
    participant DB as Oracle V$LOGMNR_CONTENTS
    participant Q as ChangeEventQueue

    FT->>RT: execute(SnapshotRedoLogSplitChangeEventSourceContext)
    RT->>SRC: super.execute(...)
    SRC->>P: createProcessor(... redoLogSplit)（重写点）
    loop while (context.isRunning())
        SRC->>DB: startMiningSession(startScn, endScn)
        SRC->>P: processor.process(partition, startScn, endScn)
        loop while (context.isRunning() && hasNext)
            P->>DB: 读取下一行 LogMinerEventRow
            P->>P: CDC processRow → reachEndingOffset(...)?
            alt row.scn < stopOffset
                P->>P: super.processRow → 事务缓冲/分发
            else row.scn >= stopOffset
                P->>Q: WatermarkEvent(END, currentRedoLogOffset)
                P->>FT: context.finished() → taskRunning=false
                P-->>P: return（该行不处理）
                Note over P: processResults while 条件失败
            end
        end
        SRC->>SRC: processor.process 返回 → 外层 while 条件失败，退出
    end
    SRC->>SRC: try-with-resources 关闭 processor，execute 返回
    FT->>FT: taskRunning=false, return
```

## 4.6 触发停止的行为什么不被处理（边界语义）

`reachEndingOffset` 返回 true 后，`CDC*LogMinerEventProcessor.processRow` 直接 `return`，**没有调用 `super.processRow`**。所以：

- 设 `stopOffset = highWatermark`（SCN = H）；
- 回填任务实际处理的 `LogMinerEventRow` 是 `row.scn < H` 的行；
- 第一个满足 `row.scn >= H` 的行被拦截：它自身不会被放进事务缓冲，也不会进入 `super.processRow` 的 `switch (row.getEventType())` 分支。

对比 MySQL 的实现（`MySqlBinlogSplitReadTask.handleEvent` 先 `super.handleEvent` 再判断停止）：MySQL 在到达 high 时**还会处理**那条 binlog 事件；Oracle 在到达 high 时**不处理**那条 LogMiner 行。两者的边界语义不完全对称，但都通过 `WatermarkKind.END` 标记回填段的结束，`ScanFetcher` 只关心“END 之前的数据变更按主键重写”这个协议。

> 这也意味着：回填输出近似为 `(low, high)` 区间内、且其所在事务的 COMMIT 行 SCN 也 `< high` 的事务；边界行由增量阶段接管。

## 4.7 事务跨越 high watermark 的行为

Debezium 的 LogMiner processor 不会在收到 DML 行时立刻分发，而是：

1. DML/DDL 行进入 processor 的事务缓冲（`MemoryLogMinerEventProcessor` / Infinispan 等）；
2. 收到 `COMMIT` 行（`handleCommit`）时，才按事务顺序把缓存的事件通过 `dispatcher.dispatchDataChangeEvent(...)` 逐条发出（`AbstractLogMinerEventProcessor.handleCommit`，[AbstractLogMinerEventProcessor.java:483](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/processor/AbstractLogMinerEventProcessor.java#L483) 附近也有 `if (!context.isRunning()) return;` 的检查）。

由此产生的事务级行为：

| 事务的 COMMIT 行 SCN | 回填任务中的结果 |
|---|---|
| `commit_scn < highWatermark` | 提交行通过 `reachEndingOffset`（未达停止条件）→ `super.processRow` → `handleCommit` 分发事务事件 → 进入回填输出并被合并 |
| `commit_scn >= highWatermark` | 提交行到达时被 `reachEndingOffset` 拦截 → `handleCommit` 不会执行 → 该事务的事件不会出现在回填输出中；processor 关闭后事务缓冲丢弃 |

第二类事务随后由**全局增量流**处理：增量流的 `startupOffset = min(highWatermark)`，该事务在增量流继续挖掘时会被完整读取并提交（其记录位点 > 该分片的 high 时 `shouldEmit` 放行）。这保证“回填阶段只输出已经提交、且在 high 之前完成提交的事务”，跨边界事务不会被截断成半个事务。

> 极端边界：若 `commit_scn == highWatermark`（恰好相等），`isAtOrAfter` 成立，该事务在回填中不处理，依赖增量流从 `min(high)` 接管；位点相等的精确归属取决于 LogMiner 查询的 SCN 上下界与偏移量比较，需要结合具体 Oracle 版本做端到端验证。

## 4.8 与常规增量流的分界：NO_STOPPING_OFFSET

`IncrementalSplitAssigner` 在创建增量分片时把 `stopOffset` 设为 `sourceConfig.getStopConfig().getStopOffset(offsetFactory)`（[IncrementalSplitAssigner.java:256](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L256) 附近）。

对于 Oracle：

- `stop.mode` 只能取 `NEVER`（[OracleSourceOptions.java:42](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L42)）→ `StopConfig.getStopOffset` 调 `offsetFactory.neverStop()` → `RedoLogOffset.NO_STOPPING_OFFSET`；
- `NO_STOPPING_OFFSET = new RedoLogOffset(Long.MIN_VALUE)`；`RedoLogOffset.compareTo` 把 `NO_STOPPING_OFFSET` 视为**最大**位点（任何真实 SCN 都 `isBefore(NO_STOPPING_OFFSET)`，永远到不了 `isAtOrAfter`）；
- 因此正常增量流的 `isBoundedRead(redoLogSplit)` 为 `false`：`reachEndingOffset` 每次调用都直接返回 `false`，processor 行为与 Debezium 原生完全相同；
- 只有回填 split（`stopOffset = highWatermark`）才进入有界分支。

| 分片 | stopOffset | `isBoundedRead` | context 类型 | 停止方式 |
|---|---|---|---|---|
| 回填 split | `highWatermark`（真实 SCN） | `true` | `OracleSnapshotFetchTask.SnapshotRedoLogSplitChangeEventSourceContext` | `reachEndingOffset` → END + `finished()` |
| 正常增量 split | `NO_STOPPING_OFFSET`（`Long.MIN_VALUE` 哨兵） | `false` | `OracleRedoLogFetchTask.RedoLogSplitChangeEventSourceContext` | 不通过 stopOffset；由 `shutdown()` 置 `taskRunning=false` 或错误终止 |

## 4.9 只读 flush 与 LogMinerAdapter 的 <= 修复

### 4.9.1 只读 flush 策略

`LogMinerStreamingChangeEventSource` 是从 Debezium 1.9.8 复制并改造的（[LogMinerStreamingChangeEventSource.java:72](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerStreamingChangeEventSource.java#L72)），源码注释说明：

```text
Copied from Debezium 1.9.8.Final. A StreamingChangeEventSource based on Oracle's LogMiner
utility. The event handler loop is executed in a separate executor.

Diff: Make createProcessor method as protected to produce a LogMinerEventProcessor with
enhanced processRow method to distinguish whether is bounded.
```

除把 `createProcessor` 改为 `protected` 外，SeaTunnel 还加了只读 flush 分支（[LogMinerStreamingChangeEventSource.java:1018](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerStreamingChangeEventSource.java#L1018)）：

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

- 默认的 `CommitLogWriterFlushStrategy` / `RacCommitLogWriterFlushStrategy` 会在挖掘前通过数据库操作触发日志写盘/切换，可能需要额外权限并对数据库产生写入；
- `ReadOnlyLogWriterFlushStrategy`（[ReadOnlyLogWriterFlushStrategy.java:23](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/logwriter/ReadOnlyLogWriterFlushStrategy.java#L23)）的 `flush(Scn currentScn)` / `close()` 都是空操作，`getHost()` 直接抛异常；
- `OracleSourceConfigFactory.create` 固定设置 `log.mining.read.only=true`（[OracleSourceConfigFactory.java:110](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L110)），因此 SeaTunnel 的 Oracle-CDC 始终走只读 flush，不在主库执行 flush/切换日志操作。主循环里仍会调用 `flushStrategy.flush(jdbcConnection.getCurrentScn())`，只是空实现直接返回。

### 4.9.2 LogMinerAdapter 的 `<` → `<=`

`LogMinerAdapter` 也是从 Debezium 复制并修改的（[LogMinerAdapter.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerAdapter.java#L63)）：

```text
Copied from Debezium 1.9.8.Final.

Line 369: Replace < condition with <= to be able to catch ongoing transactions during snapshot
if current SCN points to START/INSERT/DELETE/UPDATE event.
```

含义：计算挖掘起始 SCN 时，原实现用 `<` 排除“正好等于当前 SCN 的事件”，SeaTunnel 改成 `<=`，这样当快照的 SCN 恰好停在某个事务的 `START` / `INSERT` / `DELETE` / `UPDATE` 事件上时，正在进行的（进行中的）事务也能被 LogMiner 捕获。这是快照回填/增量衔接的另一个边界修正，与 4.7 的事务级边界配合。

## 4.10 完整时序图与排查要点

### 回填全链路（快照 → 回填 → 合并）

```mermaid
sequenceDiagram
    autonumber
    participant E as Enumerator
    participant R as Reader
    participant SF as IncrementalSourceScanFetcher
    participant OFT as OracleSnapshotFetchTask
    participant OST as OracleSnapshotSplitReadTask
    participant RLT as OracleRedoLogFetchTask.RedoLogSplitReadTask
    participant PM as CDC LogMinerEventProcessor
    participant DB as Oracle LogMiner
    participant Q as ChangeEventQueue
    participant EM as RecordEmitter

    E->>R: assignSplit(SnapshotSplit)
    R->>SF: submitTask(OracleSnapshotFetchTask)
    SF->>OFT: execute(taskContext)
    OFT->>OST: execute(SnapshotSplitChangeEventSourceContext)
    OST->>DB: SELECT CURRENT_SCN (low)
    OST->>Q: WatermarkEvent(LOW, low SCN)
    OST->>DB: SELECT 分片行
    OST->>Q: SourceRecord(op=r)...
    OST->>DB: SELECT CURRENT_SCN (high)
    OST->>Q: WatermarkEvent(HIGH, high SCN)
    alt exactly_once = true 且 high > low
        OFT->>RLT: execute(SnapshotRedoLogSplitChangeEventSourceContext, offset=low)
        RLT->>PM: createProcessor(..., redoLogSplit[low, high])
        loop while context.isRunning()
            RLT->>DB: LogMiner 会话挖掘
            DB-->>PM: LogMinerEventRow (scn < high)
            PM->>PM: super.processRow → 事务缓冲
            DB-->>PM: LogMinerEventRow (scn >= high)
            PM->>Q: WatermarkEvent(END, row.scn)
            PM->>OFT: context.finished() → taskRunning=false
            Note over PM,RLT: 该行不处理；processResults 与主循环退出
        end
    else exactly_once = true 且 high == low
        OFT->>Q: WatermarkEvent(END, high)
    else exactly_once = false
        Note over OFT: 不回填，分片在 HIGH 处结束
    end
    SF->>Q: poll: [LOW, snapshot..., HIGH, backfill..., END]
    SF->>SF: exactly_once 归并：HIGH..END 变更按主键 rewriteOutputBuffer
    SF-->>EM: [LOW, normalized..., HIGH]
```

### 排查要点

| 现象 | 检查位置 / 手段 |
|---|---|
| 回填不结束 / 卡在 LogMiner | `reachEndingOffset` 的 `isAtOrAfter` 是否触发？`stopOffset` 是否正常（非 `NO_STOPPING_OFFSET`）？挖掘区间是否包含 `high` SCN（`high` 之后的归档日志/在线日志是否可用）？ |
| 回填快照分片没有回填事件 | `exactly_once` 是否开启且 `low < high`？`createBackfillRedoLogReadTask` 的 `table.include.list` 是否与 `TableId` 匹配？`LogMinerAdapter` 的 `<=` 是否生效（低版本 Debezium 依赖？） |
| 报 `ClassCastException: ... RedoLogSplitChangeEventSourceContext cannot be cast to SnapshotRedoLogSplitChangeEventSourceContext` | 有界读取被用在了普通增量 context 上；正常情况下 `isBoundedRead` 为 false 不会触发，出现说明 `stopOffset` 被错误设为真实 SCN（检查 `IncrementalSplit.stopOffset` 来源） |
| `Cannot read the scn via 'SELECT CURRENT_SCN FROM V$DATABASE'` | 账号缺少 `V$DATABASE` 的 SELECT 权限，或数据库不可用 |
| LogMiner 报需要 redo_log_catalog / 字典不可用 | `schema-changes.enabled=true` 时必须 `log.mining.strategy=redo_log_catalog`（2.3）；使用 `online_catalog` 时数据库需处于 OPEN 状态 |
| 日志出现 `Error processing redo log signal event` | `dispatcher.dispatchWatermarkEvent` 被中断/异常，errorHandler 已设置 producer throwable，检查线程中断与队列状态 |
| 回填窗口内的事务未出现在回填输出 | 可能是 COMMIT 行 SCN >= high（4.7），应由增量流接管；对照事务的 commit SCN 与 `highWatermark` |

---

---

# 第 5 章 增量阶段：LogMiner 常规读取

## 5.1 OracleRedoLogFetchTask 的启动

`OracleRedoLogFetchTask.execute`（[OracleRedoLogFetchTask.java:52](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/OracleRedoLogFetchTask.java#L52)）：

```java
// OracleRedoLogFetchTask.java:52-77（节选）
OracleSourceFetchTaskContext sourceFetchContext = (OracleSourceFetchTaskContext) context;
taskRunning = true;
OracleConnectorConfig dbzConnectorConfig = sourceFetchContext.getDbzConnectorConfig();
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
    redoLogSplitReadTask.execute(
            changeEventSourceContext,
            sourceFetchContext.getPartition(),
            sourceFetchContext.getOffsetContext());
}
```

| 观察点 | 说明 |
|---|---|
| 独立连接 | `execute` 内部 `new` 一条 `OracleConnection`（`try-with-resources` 管理），与 `OracleSourceFetchTaskContext` 的 `connection` 分开；snapshot 的连接用于快照 SELECT，这里用于 LogMiner 查询 |
| 起始位点 | `sourceFetchContext.getOffsetContext()` 是 `configure` 里用 `LogMinerOracleOffsetContextLoader` 从 `IncrementalSplit.startupOffset` 加载的 `OracleOffsetContext` |
| `getOriginDbzConnectorConfig()` | `OracleSourceConfig.getOriginDbzConnectorConfig()` 返回原始 `Configuration`（`super.getDbzConfiguration()`），而 `getDbzConnectorConfig()` 会 `new OracleConnectorConfig(getDbzConfiguration())`（[OracleSourceConfig.java:99-106](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfig.java#L99)） |
| 任务上下文 | `RedoLogSplitChangeEventSourceContext.isRunning()` 返回 `taskRunning`；`shutdown()` 置 false，LogMiner 主循环据此退出 |
| 内部类 | 用的是 `RedoLogSplitReadTask`（而不是直接 `LogMinerStreamingChangeEventSource`），因此与回填共用同一个 processor 包装（`EventProcessorFactory`） |

## 5.2 LogMinerStreamingChangeEventSource 主循环

`RedoLogSplitReadTask` 继承的 `LogMinerStreamingChangeEventSource`（[LogMinerStreamingChangeEventSource.java:72](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerStreamingChangeEventSource.java#L72)）是从 Debezium 1.9.8 复制的，核心 execute 流程（节选 [LogMinerStreamingChangeEventSource.java:180](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerStreamingChangeEventSource.java#L180) 起）：

```text
1. 用 offsetContext 计算初始 startScn（挖掘起点）；检查 online/archive 日志是否覆盖该 SCN，
   不覆盖则抛 DebeziumException("Online REDO LOG files or archive log files do not contain
   the offset scn ... Please perform a new snapshot.")
2. setNlsSessionParameters / checkDatabaseAndTableState
3. try (LogMinerEventProcessor processor = createProcessor(...)) {
     initializeRedoLogsForMining(jdbcConnection, false, startScn)
     while (context.isRunning()) {
         endScn = calculateEndScn(jdbcConnection, startScn, endScn);   // 批次边界
         flushStrategy.flush(jdbcConnection.getCurrentScn());          // 只读模式为 no-op
         if (日志切换发生或会话超时) {
             endMiningSession(...); initializeRedoLogsForMining(..., true, startScn);
         }
         if (!startMiningSession(jdbcConnection, startScn, endScn, retryAttempts)) {
             retryAttempts++;
         } else {
             retryAttempts = 1;
             startScn = processor.process(partition, startScn, endScn); // 内部 processResults 逐行 processRow
         }
         pauseBetweenMiningSessions();
     }
   }
```

关键点：

- **批次与事务**：每一轮挖掘窗口 `[startScn, endScn]` 由 `calculateEndScn` 计算；`processor.process` 查询 `V$LOGMNR_CONTENTS` 并按 `LogMinerEventRow` 逐行喂给 `processRow`；DML/DDL 先进入事务缓冲，等 `COMMIT` 行才分发。
- **日志切换**：`hasLogSwitchOccurred()` 时 `endMiningSession` 并重新 `initializeRedoLogsForMining`，避免单个 LogMiner 会话的 PGA 持续膨胀。
- **会话超时**：`log.mining.maximum.session` 配置时，超过时长强制重启会话。
- **有界模式**：回填 split 下，`processor.process` 在遇到 `row.scn >= stopOffset` 时由 `reachEndingOffset` 发 END 并把 `context.isRunning()` 置 false；主循环的 `while (context.isRunning())` 在 `processor.process` 返回后退出。
- **常规模式**：正常增量 split 的 `stopOffset = NO_STOPPING_OFFSET`，`reachEndingOffset` 永远返回 false，行为与 Debezium 原生一致。

## 5.3 Processor 如何消费 LogMinerEventRow

`AbstractLogMinerEventProcessor`（`io.debezium.connector.oracle.logminer.processor.AbstractLogMinerEventProcessor`，仓库中同样有复制版本）核心逻辑：

```java
// AbstractLogMinerEventProcessor.java:267-278（processResults，节选）
protected void processResults(OraclePartition partition, ResultSet resultSet)
        throws SQLException, InterruptedException {
    while (context.isRunning() && hasNextWithMetricsUpdate(resultSet)) {
        counters.rows++;
        processRow(partition,
                LogMinerEventRow.fromResultSet(resultSet, getConfig().getCatalogName(), isTrxIdRawValue()));
    }
}
```

`processRow`（[AbstractLogMinerEventProcessor.java:284](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/processor/AbstractLogMinerEventProcessor.java#L284) 起）主要做：

1. 记录 `lastProcessedScn`（`MISSING_SCN` 除外）；
2. 过滤快照已覆盖的范围：`row.getScn().compareTo(offsetContext.getSnapshotScn()) < 0` 且事务不在 `snapshotPendingTransactions` → 跳过（`Skipping event ... because it is already encompassed by the initial snapshot`）；
3. 按 `row.getEventType()` 分派：

| EventType | 处理 |
|---|---|
| `START` | 开启事务缓冲（`handleStart`） |
| `INSERT` / `UPDATE` / `DELETE` 等 DML | 解析 `SQL_REDO`/CSF 为 `LogMinerEvent`，放入事务缓冲 |
| `COMMIT` | `handleCommit`：按事务顺序分发 DML 事件（`dispatcher.dispatchDataChangeEvent`）、更新 `offsetContext.getCommitScn().recordCommit(row)`、发事务提交/心跳事件、清理事务缓存 |
| `ROLLBACK` | 丢弃事务缓冲 |
| `DDL` | `handleSchemaChange` → 解析 DDL / 分发 schema change |
| `SELECT_LOB_LOCATOR` / `LOB_WRITE` 等 | LOB 变更处理 |
| `MISSING_SCN` | 异常处理 |

`handleCommit` 的分发细节（[AbstractLogMinerEventProcessor.java:483](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/processor/AbstractLogMinerEventProcessor.java#L483) 附近）：

- 事务内逐事件用 `TransactionCommitConsumer` 处理（`LogMinerChangeRecordEmitter` 产生 before/after 行，经 `dispatcher.dispatchDataChangeEvent` 写入队列）；
- 每次循环检查 `if (!context.isRunning()) return;`，所以有界模式下 `finished()` 之后不会继续分发；
- 提交后 `dispatcher.dispatchTransactionCommittedEvent` 或 `dispatchHeartbeatEvent`，并更新指标、清理事务。

SeaTunnel 侧的 `CDC*LogMinerEventProcessor` 只是在最外层 `processRow` 入口插入 `reachEndingOffset` 判断（4.3），其余完全复用上述逻辑。

## 5.4 Oracle 的 stopOffset 与流结束

| 场景 | stopOffset | 停止机制 |
|---|---|---|
| 正常增量 split | `NO_STOPPING_OFFSET`（`RedoLogOffset(Long.MIN_VALUE)`，在 `compareTo` 中视为最大） | 不按位点停；由 `OracleRedoLogFetchTask.shutdown()` 把 `taskRunning=false` → `RedoLogSplitChangeEventSourceContext.isRunning()` 变 false → 主循环退出；或异常经 `errorHandler.setProducerThrowable` 终止 |
| 回填 split | `highWatermark`（真实 SCN） | `reachEndingOffset` → 发 END + `SnapshotRedoLogSplitChangeEventSourceContext.finished()`（4.4-4.6） |

- Oracle 的 `stop.mode` 只允许 `NEVER`（[OracleSourceOptions.java:42](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L42)），所以不存在 MySQL 那种“`stop.mode=latest/specific` 过了校验但正常流式路径没实现停止判断”的错位；
- `OracleRedoLogFetchTask.execute` 在正常模式下 `taskRunning=true` 后会阻塞在 `redoLogSplitReadTask.execute(...)` 中直到停止/异常；`shutdown()` 从外部置 flag 触发退出。

---

# 第 6 章 Schema 演进（DDL）

## 6.1 硬约束：redo_log_catalog

- `schema-changes.enabled=true` → `OracleSourceConfigFactory` 设置 `include.schema.changes=true`，并强制 `log.mining.strategy=redo_log_catalog`（[OracleSourceConfigFactory.java:102](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L102)）；
- 如果用户同时通过 `debezium` 透传 `log.mining.strategy=online_catalog`，抛 `IllegalArgumentException("Debezium log mining strategy must be set to redo_log_catalog when schema changes are enabled")`（[OracleSourceConfigFactory.java:150](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L150)）。
- 原因：在线字典（`online_catalog`）反映的是“当前”表结构，无法为历史 redo 中的 DDL 提供变更前的字典上下文；重做日志字典（`redo_log_catalog`）能还原每个 SCN 时刻的字典，DDL 演进解析才准确。

## 6.2 解析、应用与发送

实现与 MySQL 共用 `AbstractSchemaChangeResolver` 框架：

1. `OracleIncrementalSource.createDebeziumDeserializationSchema`（[OracleIncrementalSource.java:97](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSource.java#L97)）把 `OracleSchemaChangeResolver` 注入 `SeaTunnelRowDebeziumDeserializeSchema`（[OracleIncrementalSource.java:112](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSource.java#L112)），并用 `tableChanges()` 查询各表当前 schema 作为 Debezium 初始结构；
2. `OracleSchemaChangeResolver`（[OracleSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSchemaChangeResolver.java#L32)）的 `createDdlParser` 返回 `CustomOracleAntlrDdlParser`（[CustomOracleAntlrDdlParser.java:33](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/parser/CustomOracleAntlrDdlParser.java#L33)，继承 Debezium `OracleDdlParser`）；
3. 自定义解析监听器：

| 文件 | 作用 |
|---|---|
| [CustomAlterTableParserListener.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/parser/CustomAlterTableParserListener.java) | 处理 `ALTER TABLE` 的 `ADD` / `DROP` / `RENAME` / `MODIFY` 列子句，产出 `AlterTableAddColumnEvent` / `AlterTableDropColumnEvent` / `AlterTableChangeColumnEvent` / `AlterTableModifyColumnEvent` 等 |
| [CustomColumnDefinitionParserListener.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/parser/CustomColumnDefinitionParserListener.java) | 解析列定义（类型、长度、精度、默认值）为 SeaTunnel `Column` |
| [BaseParserListener.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/parser/BaseParserListener.java) | 公共监听器基类 |

4. `AbstractSchemaChangeResolver.resolve`：仅支持 `ALTER TABLE` 且 `tableChanges` 非空；调用 `ddlParser.parse(ddl, tables)`，收集 `AlterTableColumnEvent`，包装为 `AlterTableColumnsEvent`（附带原始 `statement` 与方言名）；
5. `SeaTunnelRowDebeziumDeserializeSchema.deserializeSchemaChangeRecord`：把事件应用到 `tables` 中的 `CatalogTable`（`tableSchemaChangeHandler.reset(...).apply(event)`），重建 `tableRowConverters`，`collector.collect(schemaChangeEvent)` 发往下游；
6. `SchemaChangeStreamSplitter`（基类内）在 DDL 前后插入 `SCHEMA_CHANGE_BEFORE_WATERMARK` / `SCHEMA_CHANGE_AFTER_WATERMARK`，`RecordEmitter` 对 Schema 变更事件推进 `IncrementalSplitState.startupOffset` 并发射。

## 6.3 限制与边界

- 文档说明仅支持 `add column`、`drop column`、`rename column`、`modify column` 四类列变更；`AbstractSchemaChangeResolver.SUPPORT_DDL` 只认 `ALTER TABLE`；
- `CREATE TABLE` / `DROP TABLE` / 约束/索引变更等不在白名单，`support()` 返回 false 被跳过；
- 解析失败在 `deserializeSchemaChangeRecord` 中 catch 后 warn 跳过（`Failed to resolve schemaChangeEvent, just skip.`），不会中断作业——需要监控日志；
- 回填任务固定 `include.schema.changes=false`，快照窗口内 DDL 不会出现在回填输出；
- `schema-changes.enabled=true` 的额外代价：必须使用 `redo_log_catalog`（字典 redo），对归档/UNDO 空间与 LogMiner 性能有影响（见 8.4）。

---

# 第 7 章 RedoLogOffset、选项与恢复

## 7.1 RedoLogOffset 字段与比较

`RedoLogOffset`（[RedoLogOffset.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffset.java#L32)）：

| Key | 常量 | 含义 |
|---|---|---|
| `scn` | `SCN_KEY` | System Change Number，主位点 |
| `commit_scn` | `COMMIT_SCN_KEY` | 事务提交 SCN（可选） |
| `lcr_position` | `LCR_POSITION_KEY` | 事务内 LCR 位置（可选） |

特殊常量：

```java
public static final RedoLogOffset INITIAL_OFFSET = new RedoLogOffset(0L);
public static final RedoLogOffset NO_STOPPING_OFFSET = new RedoLogOffset(Long.MIN_VALUE);
```

`compareTo`（[RedoLogOffset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffset.java)）：

```text
1. 双方都是 NO_STOPPING_OFFSET -> 0
2. 本方是 NO_STOPPING_OFFSET -> 1（视为最大）
3. 对方是 NO_STOPPING_OFFSET -> -1
4. 比较 scn（字符串形式）：
     targetScn 非空:
         thisScn 非空 -> Scn.valueOf(scn).compareTo(Scn.valueOf(targetScn))
         thisScn 为空 -> -1
     targetScn 为空:
         thisScn 非空 -> 1
         都为空 -> 0
```

要点：

- `NO_STOPPING_OFFSET` 用一个**极小值** `Long.MIN_VALUE` 表示，但在 `compareTo` 里被魔法地当作“最大位点”——不是一个真实可比较的 SCN；
- `commit_scn`、`lcr_position` 不参与 `compareTo`，只保存在 offset map 中用于 Debezium 事务提交/恢复语义；
- 基类 `Offset.isAtOrAfter` = `compareTo >= 0`，`reachEndingOffset` 的停止判断与 `IncrementalSplitAssigner` 的最小值选择都依赖它。

## 7.2 RedoLogOffsetFactory 与可选模式

`RedoLogOffsetFactory`（[RedoLogOffsetFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffsetFactory.java)）：

| 方法 | 返回 | 说明 |
|---|---|---|
| `earliest()` | `RedoLogOffset.INITIAL_OFFSET` | SCN=0 |
| `neverStop()` | `RedoLogOffset.NO_STOPPING_OFFSET` | 不停止哨兵 |
| `latest()` | `OracleConnectionUtils.currentRedoLogOffset(dialect.openJdbcConnection(sourceConfig))` | `SELECT CURRENT_SCN FROM V$DATABASE` |
| `specific(Map<String,String>)` | `new RedoLogOffset(offset)` | 反序列化 Split State 位点 |
| `specific(String filename, Long position)` | 抛 `UnsupportedOperationException("not supported create new Offset by filename and position.")` | Oracle 没有 file+pos 位点形式 |
| `timestamp(long timestamp)` | 抛 `UnsupportedOperationException("not supported create new Offset by timestamp.")` | 不支持时间戳位点 |

这解释了为什么 `OracleSourceOptions` 的 `singleChoice` 只开放 `startup.mode ∈ {INITIAL, LATEST}` 与 `stop.mode ∈ {NEVER}`：

- `EARLIEST` 虽可由 `earliest()` 构造，但 `singleChoice` 未列；
- `SPECIFIC` 依赖 `specific(filename,pos)`（不支持）；
- `TIMESTAMP` 依赖 `timestamp()`（不支持）；
- `stop.mode=LATEST/SPECIFIC/TIMESTAMP` 同样不可用。

`OptionRule` 中的 `specific`/`timestamp` 条件项在当前校验下不可达，属于“规则声明与 `singleChoice` 不一致”的冗余配置；以配置校验实际通过值为准。

## 7.3 恢复与容错

- **快照状态**：`SnapshotSplitState` 保存 `lowWatermark` / `highWatermark`（`RedoLogOffset`，通常只有 `scn`）；两者非空表示分片已完成；恢复时已完成分片重新上报 watermark，未完成分片重新执行 `OracleSnapshotFetchTask`。
- **增量状态**：`IncrementalSplitState.startupOffset` 随每条发出的记录更新为 `taskContext.getStreamOffset(record)`；Oracle 的实现是：

  ```java
  // OracleSourceFetchTaskContext.java:234-237
  @Override
  public Offset getStreamOffset(SourceRecord sourceRecord) {
      return OracleUtils.getRedoLogPosition(sourceRecord);
  }
  ```

  `OracleUtils.getRedoLogPosition(record)` 从 `SourceRecord.sourceOffset()` 提取 SCN 构造 `RedoLogOffset`。
- **恢复加载 offset**：`OracleSourceFetchTaskContext.loadStartingOffsetState`（[OracleSourceFetchTaskContext.java:241](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L241) 附近）：

  ```text
  Offset offset = oracleSplit.isSnapshotSplit()
          ? RedoLogOffset.INITIAL_OFFSET
          : oracleSplit.asIncrementalSplit().getStartupOffset();
  OracleOffsetContext ctx = (OracleOffsetContext) loader.load(offset.getOffset());
  ```

  `loader` 是 `LogMinerOracleOffsetContextLoader`（在 `configure` 第 110 行注入）。恢复增量时以 `IncrementalSplit.startupOffset` 的 SCN 重新启动 LogMiner 挖掘。
- **检查点/位点提交**：Oracle 没有外部复制槽/位点存储，`OracleDialect.commitChangeLogOffset` 使用基类默认空实现；恢复完全依赖 Split State 中的 `RedoLogOffset`。
- **枚举器恢复**：`IncrementalSource.restoreEnumerator` 对 `HybridPendingSplitsState` 做捕获表差集（新增表加入 `remainingTables`、删除表从状态和分片移除）并重建 `HybridSplitAssigner`；`IncrementalSplitAssigner.addSplits` 对恢复的增量分片把 `completedSnapshotSplitInfos` 写回 `context`，并置 `startWithSnapshotMinimumOffset=false`，保证从 checkpoint 的 SCN 继续而不是重新算最小 high。
- **表结构历史恢复**：`registerDatabaseHistory` 快照分片查询当前 schema；增量分片优先 `IncrementalSplit.historyTableChanges`，缺失时查询当前 schema（无 Schema 演进事件时通常走查询路径，若停机期间有 DDL 需人工对齐或重做快照）。
- **回填失败**：与 MySQL 相同，ScanFetcher 捕获 `readException` 并抛 `SeaTunnelException("Read split ... error due to ...")`，由引擎失败恢复重跑分片。

---

# 第 8 章 前置条件、端到端示例与排障

## 8.1 数据库前置条件

（参考 Debezium Oracle 文档与 `docs/en/connector-v2/source/Oracle-CDC.md`，文件位置 [Oracle-CDC.md](file:///D:/Seatunnal/seatunnel/docs/en/connector-v2/source/Oracle-CDC.md)）

| 项目 | 要求 |
|---|---|
| 归档模式 | 数据库必须运行在 `ARCHIVELOG` 模式（`ALTER DATABASE ARCHIVELOG`） |
| 补充日志 | 开启最小补充日志（`ALTER DATABASE ADD SUPPLEMENTAL LOG DATA`）及必要的表/列补充日志，确保 UPDATE/DELETE 的旧值可还原 |
| LogMiner 权限 | 账号需要 `CREATE SESSION`、`SELECT` 表权限、`LOGMINING`（或 `EXECUTE ON DBMS_LOGMNR`）、`SELECT ON V_$DATABASE`、`V_$LOGMNR_CONTENTS`、`V_$LOGMNR_LOGS`、`V_$ARCHIVED_LOG` 等视图权限；文档给出创建专用 `logminer_user` 的步骤 |
| 禁止配置 | 文档 Notice 明确：`log.mining.continuous.mine` 不能设置（Debezium 自行检测日志切换） |
| 标识符 | database/schema/table 名称大写；表名格式 `${database}.${schema}.${table}` 或 `${schema}.${table}`；仅支持单个 database |
| 驱动 | Oracle JDBC 驱动（`ojdbc8` 等）；如需 i18n 字符集把 `orai18n.jar` 放入 `plugins/`（文档） |
| 存储/资源 | 归档日志与 UNDO 保留要覆盖快照 + 故障恢复窗口；`redo_log_catalog` 模式需要更多 UNDO/字典日志空间 |
| 只读模式 | SeaTunnel 固定 `log.mining.read.only=true`（只读 flush），但 LogMiner 本身仍需上述权限与归档日志 |

## 8.2 一条 UPDATE 的旅程

表 `SHOP.ORDERS(ID NUMBER PRIMARY KEY, STATUS VARCHAR2(16), AMOUNT NUMBER(10,2))`，已有行 `(7, 'CREATED', 90.00)`，执行：

```sql
UPDATE SHOP.ORDERS SET STATUS = 'PAID', AMOUNT = 100.00 WHERE ID = 7;
```

1. **Redo Log**：Oracle 把变更写入 online redo log（`ARCHIVELOG` 模式下归档）；
2. **LogMiner**：Debezium 在挖掘窗口内查询 `V$LOGMNR_CONTENTS`，得到类似（示意）：

```text
SCN=..., COMMIT_SCN=..., OPERATION=UPDATE, OWNER=SHOP, TABLE_NAME=ORDERS,
SQL_REDO="update \"SHOP\".\"ORDERS\" set \"STATUS\" = 'PAID' ... where ...", CSF=...
```

   `AbstractLogMinerEventProcessor` 解析列级 redo/CSF 得到旧值/新值，先放入事务缓冲；收到该事务的 `COMMIT` 行后按顺序 `dispatcher.dispatchDataChangeEvent(...)`；
3. **Debezium → SourceRecord**：

| 字段 | 内容（示意） |
|---|---|
| `topic` | `oracle_logminer.SHOP.ORDERS` |
| `key` | `{"ID": 7}` |
| `value.before` | `{"ID": 7, "STATUS": "CREATED", "AMOUNT": 90.00}` |
| `value.after` | `{"ID": 7, "STATUS": "PAID", "AMOUNT": 100.00}` |
| `value.op` | `"u"` |
| `value.source` | `scn`, `commit_scn`, `ts_ms`, `user_name`, `schema`, `table` 等 |
| `sourceOffset` | `RedoLogOffset` 的 `scn` / `commit_scn` / `lcr_position` 来源 |

4. **反序列化**（`SeaTunnelRowDebeziumDeserializeSchema`）：

| 输出行 | `RowKind` | 字段 |
|---|---|---|
| 1 | `UPDATE_BEFORE` | `[7, 'CREATED', 90.00]` |
| 2 | `UPDATE_AFTER` | `[7, 'PAID', 100.00]` |

5. **位点推进**：`IncrementalSourceRecordEmitter` 在发射前通过 `getStreamOffset(record)` 取 `RedoLogOffset` 更新 `IncrementalSplitState.startupOffset`；checkpoint 时随 split state 保存；
6. **若该 UPDATE 落在快照窗口**（`low < SCN < high`）：exactly_once 时由回填的 `RedoLogSplitReadTask`（第四章）在回填段输出并合并；否则由全局增量流重放。

## 8.3 常见问题与排查

| 现象 / 报错 | 根因 | 处理 |
|---|---|---|
| `Oracle only supports single database` / 库名表名小写报错 | 配置了多个 database，或名称含小写 | 只保留一个 database；所有库名/表名改为大写；表名补全为 `schema.table` 或 `db.schema.table` |
| `Cannot read the scn via 'SELECT CURRENT_SCN FROM V$DATABASE'` | 无 `V$DATABASE` 查询权限、数据库不可用 | 授予 `SELECT ON V_$DATABASE`；检查实例状态 |
| `Debezium log mining strategy must be set to redo_log_catalog when schema changes are enabled` | `schema-changes.enabled=true` 且 `debezium["log.mining.strategy"]` 覆盖为 `online_catalog` | 删除该透传，或改为 `redo_log_catalog` |
| `Online REDO LOG files or archive log files do not contain the offset scn ... Please perform a new snapshot.` | checkpoint 起始 SCN 的日志已被删除/归档缺失，或 offset 被错误指定 | 保证归档保留覆盖恢复窗口；必要时重新初始化（新快照） |
| 账号权限不足 / `ORA-00942` 访问 `V$LOGMNR_*` / `ORA-01031` | LogMiner 权限缺少 | 授予 `LOGMINING`、`SELECT ON V_$LOGMNR_CONTENTS`、`V_$LOGMNR_LOGS`、`V_$ARCHIVED_LOG` 等（参见官方文档授权脚本） |
| 配置了 `log.mining.continuous.mine` | 文档禁止（Debezium 自行管理日志切换） | 从 `debezium` 透传中删除该属性 |
| `IllegalArgumentException: not support this type of bufferType: ...` | 透传了不支持的 `log.mining.buffer.type` | 使用 `MEMORY`（或已支持的 INFINISPAN 类型），见 4.3 |
| `ClassCastException: ... RedoLogSplitChangeEventSourceContext cannot be cast to SnapshotRedoLogSplitChangeEventSourceContext` | 有界读取被非快照 context 触发（停止条件误配置） | 检查 `IncrementalSplit.stopOffset` 来源；正常增量应为 `NO_STOPPING_OFFSET`（4.8） |
| 回填没有数据 / `exactly_once=true` 异常 | `low == high` 跳过回填、`table.include.list` 不匹配大写表名、没有可用 redo 区间 | 检查 `low/high` SCN 与日志；确认表名大写与 schema 前缀；查看 `OracleSnapshotFetchTask` 日志 |
| `Failed to resolve schemaChangeEvent, just skip.`（warn） | DDL 不受支持（非 `ALTER TABLE` / 非 4 类列变更）或解析失败 | 查看 DDL 原文；必要时手工处理目标表结构 |
| 快照慢/卡住 | `analyze table` 计算统计、`count(*)` 全表扫描、分片过大 | 调整 `skip_analyze` / `use_select_count`、`snapshot.split.size`（8.4） |
| 作业停止后重新运行报 ORA-01555 / UNDO 不足 | 回填/挖掘窗口长，UNDO 保留不足（`redo_log_catalog` 更敏感） | 增大 UNDO 表空间与 `undo_retention`；缩短快照窗口；避免长事务 |

## 8.4 调优清单

| 目标 | 建议 |
|---|---|
| 快照行数估算 | 大表优先 `skip_analyze=true` + 保证统计信息不过期（避免 `ANALYZE TABLE` 开销）；需要精确且能接受源库压力时用 `use_select_count=true` |
| 快照并行/内存 | `snapshot.split.size`（默认 8096）控制分片大小与回填内存；并行度受 `server` 侧资源与 LogMiner 会话数约束 |
| 回填开销 | 回填窗口 = 快照扫描时间；减小分片、加速扫描可缩短 `(low, high)` 内的 redo 量；`exactly_once` 下队列为 `Integer.MAX_VALUE`，注意堆内存 |
| LogMiner 策略 | 非必要不开 `schema-changes.enabled`（保持 `online_catalog`）；开启时必须 `redo_log_catalog`，预留 UNDO/归档空间 |
| 只读优势 | `log.mining.read.only=true` 已固定，不在主库触发日志切换/LGWR flush；但仍需 `ARCHIVELOG` 与归档保留 |
| 位点与恢复 | Split State 保存最新 SCN；无需配置外部槽；保证归档日志保留时间 > 最长恢复窗口；监控 `V$LOGMNR_SESSION`/`V$LOGMNR_LOGS`（如启用） |
| 增量并行度 | `incremental.parallelism` 会创建多个增量 split，每个 Reader 启动独立 LogMiner 上下文/连接，按 Oracle 资源与归档容量评估 |
| 闪回/长事务 | 监控长事务与 UNDO；避免在快照窗口内执行 DDL（见 6.3） |

---

# 附录 A 源码索引

## A.1 connector-cdc-base（与 Oracle 相关的共享类）

| 主题 | 链接 |
|---|---|
| `IncrementalSource` | [IncrementalSource.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/IncrementalSource.java#L85) |
| `HybridSplitAssigner` | [HybridSplitAssigner.java:95](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/HybridSplitAssigner.java#L95) |
| `IncrementalSplitAssigner`（起点/stopOffset） | [IncrementalSplitAssigner.java:219](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L219) / [IncrementalSplitAssigner.java:256](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L256) |
| `IncrementalSourceScanFetcher.pollSplitRecordsIfExactlyOnce` | [IncrementalSourceScanFetcher.java:148](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L148) |
| `IncrementalSourceStreamFetcher.shouldEmit` | [IncrementalSourceStreamFetcher.java:221](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L221) |
| `IncrementalSourceReader` | [IncrementalSourceReader.java:62](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceReader.java#L62) |
| `IncrementalSourceRecordEmitter` | [IncrementalSourceRecordEmitter.java:130](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceRecordEmitter.java#L130) |
| `JdbcSourceFetchTaskContext` | [JdbcSourceFetchTaskContext.java:98](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java#L98) |
| `AbstractSchemaChangeResolver` | [AbstractSchemaChangeResolver.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/schema/AbstractSchemaChangeResolver.java) |
| `SeaTunnelRowDebeziumDeserializeSchema` | [SeaTunnelRowDebeziumDeserializeSchema.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/debezium/row/SeaTunnelRowDebeziumDeserializeSchema.java#L99) |
| `Offset`（isAtOrAfter） | [Offset.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/offset/Offset.java) |

## A.2 connector-cdc-oracle

| 主题 | 链接 |
|---|---|
| `OracleIncrementalSource` | [OracleIncrementalSource.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSource.java#L58) |
| `OracleIncrementalSourceFactory` | [OracleIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleIncrementalSourceFactory.java) |
| `OracleSourceOptions` | [OracleSourceOptions.java:31](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSourceOptions.java#L31) |
| `OracleSourceConfigFactory`（属性/策略/校验） | [OracleSourceConfigFactory.java:81](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L81) / [OracleSourceConfigFactory.java:102](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L102) / [OracleSourceConfigFactory.java:144](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L144) / [OracleSourceConfigFactory.java:186](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/config/OracleSourceConfigFactory.java#L186) |
| `OracleDialect` | [OracleDialect.java:93](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleDialect.java#L93) |
| `OracleChunkSplitter` / `OracleUtils` | [OracleChunkSplitter.java:43](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/enumerator/OracleChunkSplitter.java#L43) / [OracleUtils.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleUtils.java#L85) |
| `OracleConnectionUtils.currentRedoLogOffset` | [OracleConnectionUtils.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/utils/OracleConnectionUtils.java#L63) |
| `OracleSourceFetchTaskContext`（configure / loader / getStreamOffset） | [OracleSourceFetchTaskContext.java:98](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L98) / [OracleSourceFetchTaskContext.java:235](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L235) |
| `OracleSnapshotSplitReadTask` | [OracleSnapshotSplitReadTask.java:121](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotSplitReadTask.java#L121) |
| `OracleSnapshotFetchTask`（回填入口/上下文类） | [OracleSnapshotFetchTask.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L99) / [OracleSnapshotFetchTask.java:155](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L155) / [OracleSnapshotFetchTask.java:200](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/scan/OracleSnapshotFetchTask.java#L200) |
| `OracleRedoLogFetchTask`（常规/回填读取） | [OracleRedoLogFetchTask.java:52](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/OracleRedoLogFetchTask.java#L52) / [OracleRedoLogFetchTask.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/OracleRedoLogFetchTask.java#L99) |
| `EventProcessorFactory`（createProcessor / reachEndingOffset） | [EventProcessorFactory.java:55](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/EventProcessorFactory.java#L55) / [EventProcessorFactory.java:257](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/reader/fetch/logminer/EventProcessorFactory.java#L257) |
| `RedoLogOffset` / `RedoLogOffsetFactory` | [RedoLogOffset.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffset.java#L32) / [RedoLogOffsetFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/offset/RedoLogOffsetFactory.java) |
| `OracleSchemaChangeResolver` / `CustomOracleAntlrDdlParser` | [OracleSchemaChangeResolver.java:32](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/OracleSchemaChangeResolver.java#L32) / [CustomOracleAntlrDdlParser.java:33](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/oracle/source/parser/CustomOracleAntlrDdlParser.java#L33) |
| LogMiner 定制类 | [LogMinerAdapter.java:63](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerAdapter.java#L63) / [LogMinerStreamingChangeEventSource.java:72](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/LogMinerStreamingChangeEventSource.java#L72) / [ReadOnlyLogWriterFlushStrategy.java:23](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/logwriter/ReadOnlyLogWriterFlushStrategy.java#L23) / [AbstractLogMinerEventProcessor.java:267](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-oracle/src/main/java/io/debezium/connector/oracle/logminer/processor/AbstractLogMinerEventProcessor.java#L267) |
| 官方文档 | [Oracle-CDC.md](file:///D:/Seatunnal/seatunnel/docs/en/connector-v2/source/Oracle-CDC.md) |

---

# 附录 B 关键配置速查

| 配置 | 默认 | 说明 |
|---|---|---|
| `url` | — | Oracle JDBC URL（与 `hostname`+`port` 二选一，`url` 优先） |
| `username` / `password` | — | 账号（必填） |
| `database-names` | — | 仅允许 1 个，且必须大写 |
| `table-names` | — | `${database}.${schema}.${table}` 或 `${schema}.${table}`，必须大写 |
| `schema-names` | — | 生成 `schema.include.list` |
| `startup.mode` | `INITIAL` | 代码实际允许：`INITIAL` / `LATEST`（描述里的 earliest/timestamp/specific 未在 `singleChoice` 开放） |
| `stop.mode` | `NEVER` | 代码实际允许：仅 `NEVER` |
| `exactly_once` | `false` | 仅 `startup.mode=initial`；开启回填（第 3-4 章） |
| `schema-changes.enabled` | `false` | 开启时必须 `redo_log_catalog`；仅 4 类列变更 |
| `use_select_count` | `false` | `true` → `count(*)` 估算行数 |
| `skip_analyze` | `false` | `false` → 先 `analyze table ... compute statistics` 再读 `NUM_ROWS` |
| `snapshot.split.size` | `8096` | 快照分片目标行数 |
| `snapshot.fetch.size` | `1024` | 快照读取 fetch size |
| `incremental.parallelism` | `1` | 增量分片/Reader 数 |
| `debezium` | — | 透传 Debezium 原生属性（`log.mining.buffer.type`、`log.mining.batch.size.*` 等；不要设置 `log.mining.continuous.mine`） |
