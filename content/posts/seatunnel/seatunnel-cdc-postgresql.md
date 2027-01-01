---
title: "SeaTunnel CDC 分册（二）：PostgreSQL-CDC 深度解析"
date: 2026-12-15T22:06:38+08:00
lastmod: 2026-12-15T22:06:38+08:00
draft: false
categories: ["SeaTunnel"]
tags: ["SeaTunnel", "PostgreSQL", "CDC", "源码"]
series: ["SeaTunnel CDC 源码解析"]
order: 3
ShowToc: false
---
> **文档编号**：v1  
> **创建日期**：2026-12-15  
> **分册说明**：本文是主文档 [SeaTunnel_CDC原理与流程_MySQL_PostgreSQL_Oracle_v1.md](/posts/seatunnel/seatunnel-cdc-overview/) 的 **PostgreSQL 分册**，聚焦 PostgreSQL-CDC 的细粒度源码分析（重点：`exactly_once` 回填缺口）。共享基座、MySQL、Oracle 与横向对比见主文档。  
> **代码基线**：`apache/seatunnel` `dev` 分支，提交 `b2bb2f8d7`（2025-08-20），版本 `2.3.12-SNAPSHOT`  
> **链接约定**：源码链接使用绝对路径 Markdown 链接（指向本机 `D:/Seatunnal/seatunnel` 代码），行号以基线提交为准；代码片段均为标注了省略的节选

| 版本 | 日期 | 变更说明 |
|---|---|---|
| v1 | 2026-12-15 | 初版：PostgreSQL-CDC 配置装配、slot/publication 初始化、LSN 快照、exactly_once 回填缺口分析、WAL 增量与位点提交、恢复、排障 |

---

## 目录

- [第 1 章 定位、调用链与源码地图](#第-1-章-定位调用链与源码地图)
  - [1.1 端到端数据路径](#11-端到端数据路径)
  - [1.2 核心类与源码地图](#12-核心类与源码地图)
  - [1.3 关键配置项](#13-关键配置项)
- [第 2 章 配置装配与前置检查](#第-2-章-配置装配与前置检查)
  - [2.1 PostgresSourceConfigFactory：属性与表过滤](#21-postgressourceconfigfactory属性与表过滤)
  - [2.2 表发现与 REPLICA IDENTITY FULL 检查](#22-表发现与-replica-identity-full-检查)
  - [2.3 FetchTaskContext 与 Schema 构造](#23-fetchtaskcontext-与-schema-构造)
  - [2.4 OptionRule 与可选模式](#24-optionrule-与可选模式)
- [第 3 章 逻辑复制初始化：slot 与 publication](#第-3-章-逻辑复制初始化slot-与-publication)
  - [3.1 为什么必须先建 slot 再做快照](#31-为什么必须先建-slot-再做快照)
  - [3.2 configure 中的槽初始化流程](#32-configure-中的槽初始化流程)
  - [3.3 ReplicationConnection 的创建与重试](#33-replicationconnection-的创建与重试)
  - [3.4 多 Reader、多作业与 slot 互斥](#34-多-reader多作业与-slot-互斥)
- [第 4 章 快照阶段：LSN watermark 与扫描](#第-4-章-快照阶段lsn-watermark-与扫描)
  - [4.1 PostgreSQL 的切分 SQL 与采样](#41-postgresql-的切分-sql-与采样)
  - [4.2 currentLsn：low/high watermark 的来源](#42-currentlsnlowhigh-watermark-的来源)
  - [4.3 快照扫描与 SourceRecord](#43-快照扫描与-sourcerecord)
  - [4.4 SnapshotFetchTask 的结束路径](#44-snapshotfetchtask-的结束路径)
- [第 5 章 exactly_once 回填缺口深度分析（重点）](#第-5-章-exactly_once-回填缺口深度分析重点)
  - [5.1 代码事实：TODO + if (true)](#51-代码事实todo--if-true)
  - [5.2 逐条追踪：ScanFetcher 实际收到的序列](#52-逐条追踪scanfetcher-实际收到的序列)
  - [5.3 与增量过滤的交互：哪些记录会被丢弃](#53-与增量过滤的交互哪些记录会被丢弃)
  - [5.4 举例分析：丢失窗口怎么产生](#54-举例分析丢失窗口怎么产生)
  - [5.5 为什么 exactly_once=true 的风险更高](#55-为什么-exactly_oncetrue-的风险更高)
  - [5.6 如果要补上回填：设计推演（非基线实现）](#56-如果要补上回填设计推演非基线实现)
  - [5.7 当前版本的应对策略](#57-当前版本的应对策略)
- [第 6 章 增量阶段：WAL 逻辑解码](#第-6-章-增量阶段wal-逻辑解码)
  - [6.1 PostgresWalFetchTask 的启动](#61-postgreswalfetchtask-的启动)
  - [6.2 逻辑复制与 pgoutput 消息流](#62-逻辑复制与-pgoutput-消息流)
  - [6.3 位点提交：confirmed_flush_lsn](#63-位点提交confirmed_flush_lsn)
- [第 7 章 LsnOffset、选项与 Debezium 定制](#第-7-章-lsnoffset选项与-debezium-定制)
  - [7.1 LsnOffset 字段与比较](#71-lsnoffset-字段与比较)
  - [7.2 LsnOffsetFactory 与模式限制](#72-lsnoffsetfactory-与模式限制)
  - [7.3 定制的 Debezium 类](#73-定制的-debezium-类)
  - [7.4 PostgresSchema 与表结构合并](#74-postgresschema-与表结构合并)
- [第 8 章 恢复与容错](#第-8-章-恢复与容错)
  - [8.1 快照阶段恢复](#81-快照阶段恢复)
  - [8.2 增量阶段恢复与复制槽](#82-增量阶段恢复与复制槽)
  - [8.3 表结构历史恢复](#83-表结构历史恢复)
- [第 9 章 端到端示例、排障与调优](#第-9-章-端到端示例排障与调优)
  - [9.1 一条 UPDATE 的旅程](#91-一条-update-的旅程)
  - [9.2 常见问题与排查](#92-常见问题与排查)
  - [9.3 调优清单](#93-调优清单)
- [附录 A 源码索引](#附录-a-源码索引)
- [附录 B 关键配置速查](#附录-b-关键配置速查)

---

# 第 1 章 定位、调用链与源码地图

## 1.1 端到端数据路径

PostgreSQL-CDC（`Postgres-CDC`）= **Debezium `PostgresConnector`（WAL 逻辑复制）+ SeaTunnel 增量快照框架**。Source 类 [PostgresIncrementalSource.java:56](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSource.java#L56) 继承 `IncrementalSource<T, JdbcSourceConfig>`，实现 `SupportParallelism`，**未实现 `SupportSchemaEvolution`**。

```mermaid
flowchart TD
    A["PostgresIncrementalSource"] --> B["createEnumerator<br/>PostgresDialect.discoverDataCollections"]
    A --> C["createReader(subtask)"]

    B --> D["HybridSplitAssigner / IncrementalSplitAssigner"]
    D --> E["PostgresChunkSplitter.generateSplits"]
    E --> F["SnapshotSplit: pk 区间 + low/high LSN"]

    C --> G["IncrementalSourceReader"]
    G --> H["IncrementalSourceSplitReader"]
    H -->|SnapshotSplit| I["IncrementalSourceScanFetcher"]
    I --> J["PostgresSnapshotFetchTask"]
    J --> J1["PostgresSnapshotSplitReadTask<br/>low LSN / SELECT / high LSN"]
    J1 --> Q["ChangeEventQueue"]
    Q --> I
    I -->|"[LOW, snapshot..., HIGH]"| EM["IncrementalSourceRecordEmitter"]

    H -->|IncrementalSplit| K["IncrementalSourceStreamFetcher"]
    K --> L["PostgresWalFetchTask"]
    L --> M["PostgresStreamingChangeEventSource<br/>ReplicationConnection + pgoutput"]
    M --> Q2["ChangeEventQueue"]
    Q2 --> K
    K -->|"shouldEmit 过滤"| EM

    EM --> DS["SeaTunnelRowDebeziumDeserializeSchema"]
    DS --> ROW["SeaTunnelRow"]

    R -->|"checkpoint complete"| PG["PostgresDialect.commitChangeLogOffset<br/>→ PostgresWalFetchTask.commitCurrentOffset<br/>→ 复制槽 confirmed_flush_lsn"]
```

## 1.2 核心类与源码地图

| 类 | 职责 | 关键入口 |
|---|---|---|
| `PostgresIncrementalSource` | 组装配置工厂、方言、OffsetFactory、反序列化器 | [PostgresIncrementalSource.java:56](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSource.java#L56) |
| `PostgresIncrementalSourceFactory` | `OptionRule` 与创建 Source | [PostgresIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSourceFactory.java) |
| `PostgresSourceConfigFactory` | Debezium 属性装配（`plugin.name` / `slot.name` / `table.include.list` 等） | [PostgresSourceConfigFactory.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/config/PostgresSourceConfigFactory.java#L58) |
| `PostgresOptions` | `decoding.plugin.name`、`slot.name`、`schema-name` | [PostgresOptions.java:27](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/option/PostgresOptions.java#L27) |
| `PostgresDialect` | 表发现、`REPLICA IDENTITY FULL` 检查、FetchTask 工厂、位点提交 | [PostgresDialect.java:60](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L60) |
| `PostgresChunkSplitter` | PostgreSQL 切分 SQL 委托 | [PostgresChunkSplitter.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/enumerator/PostgresChunkSplitter.java) |
| `PostgresSourceFetchTaskContext` | 每个 split 的 Debezium 上下文：连接、schema、offset、复制连接、队列 | [PostgresSourceFetchTaskContext.java:109](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/PostgresSourceFetchTaskContext.java#L109) |
| `PostgresSnapshotFetchTask` | 快照分片读取 + 未完成的回填占位 | [PostgresSnapshotFetchTask.java:49](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotFetchTask.java#L49) |
| `PostgresSnapshotSplitReadTask` | low/high LSN watermark + 分片 `SELECT` | [PostgresSnapshotSplitReadTask.java:117](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotSplitReadTask.java#L117) |
| `PostgresWalFetchTask` | 增量分片：启动 `PostgresStreamingChangeEventSource` | [PostgresWalFetchTask.java:37](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/wal/PostgresWalFetchTask.java#L37) |
| `LsnOffset` / `LsnOffsetFactory` | 位点模型与构造 | [LsnOffset.java:30](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffset.java#L30) / [LsnOffsetFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffsetFactory.java) |
| `PostgresUtils` | 切分 SQL、采样、`currentLsn`、`getLsnPosition` | [PostgresUtils.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresUtils.java) |
| 复制的 Debezium 类 | `PostgresOffsetContext`、`TypeRegistry`、`CustomPostgresValueConverter`、`PostgresObjectUtils` | [PostgresOffsetContext.java:46](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/PostgresOffsetContext.java#L46) |

## 1.3 关键配置项

`PostgresIncrementalSourceFactory.optionRule()`：

| 类别 | 选项 |
|---|---|
| 必填 | `username`、`password`、`url` |
| 二选一（互斥） | `table-names` 与 `table-pattern` |
| 可选 | `database-names`、`server-time-zone`、`connect-timeout-ms`、`connect-max-retries`、`connection-pool-size`、`decoding.plugin.name`、`slot.name`、`chunk-key.even-distribution.factor.lower-bound`、`chunk-key.even-distribution.factor.upper-bound`、`sample-sharding.threshold`、`table-names-config` |
| 可选 | `startup.mode`、`stop.mode` |
| 条件：`startup.mode=initial` | `exactly_once` |

代码实际可选模式（[PostgresSourceOptions.java:29](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresSourceOptions.java#L29) 与 [PostgresSourceOptions.java:43](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresSourceOptions.java#L43)）：

| 选项 | 默认 | 代码允许值 |
|---|---|---|
| `startup.mode` | `INITIAL` | `INITIAL` / `EARLIEST` / `LATEST` |
| `stop.mode` | `NEVER` | 仅 `NEVER` |

> 为什么 PG 没有 `timestamp` / `specific`：`LsnOffsetFactory` 的 `specific(filename, pos)` 与 `timestamp(long)` 直接抛 `UnsupportedOperationException`（见 7.2）。

---

# 第 2 章 配置装配与前置检查

## 2.1 PostgresSourceConfigFactory：属性与表过滤

`PostgresIncrementalSource.createSourceConfigFactory`（[PostgresIncrementalSource.java:81](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSource.java#L81)）从 `url` 解析 host/port/origin，注入 startup/stop 配置；`PostgresSourceConfigFactory.create(int subtask)` 组装 Debezium 属性（[PostgresSourceConfigFactory.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/config/PostgresSourceConfigFactory.java#L58)）：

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

| 属性 | 说明 |
|---|---|
| `database.server.name = postgres_cdc_source` | 固定逻辑名（`PostgresSourceConfigFactory.DATABASE_SERVER_NAME`） |
| `database.dbname = databaseList.get(0)` | 一个连接只对应一个 database，取 `database-names` 的第一项 |
| `plugin.name` | 逻辑解码插件，默认 `pgoutput`；可选 `decoderbufs`、`wal2json`、`wal2json_rds`、`wal2json_streaming`、`wal2json_rds_streaming`（[PostgresOptions.java:27](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/option/PostgresOptions.java#L27)） |
| `slot.name` | 复制槽名，默认 `seatunnel`（[PostgresOptions.java:36](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/option/PostgresOptions.java#L36)） |
| `database.history` | `EmbeddedDatabaseHistory`，实例名 `UUID_subtask`，每个分片上下文独立 |
| `database.tcpKeepAlive=true` | 长连接保活，减少逻辑复制连接被中间设备断开 |
| `include.schema.changes=false` | 硬编码关闭：PG 连接器不发 DDL，也没有 `SupportSchemaEvolution` |
| `schema.include.list` | 来自可选 `schema-name`（[PostgresSourceConfigFactory.java:82](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/config/PostgresSourceConfigFactory.java#L82)） |
| `table.include.list` | 来自 `table-names`；2 段 `schema.table` 原样保留，3 段 `db.schema.table` 裁剪为 `schema.table`，否则抛 `IllegalArgumentException`（[PostgresSourceConfigFactory.java:86](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/config/PostgresSourceConfigFactory.java#L86) 起） |
| `debezium` 透传 | `dbzProperties` 最后 `props.putAll`，可覆盖 `publication.*`、`snapshot.mode` 等 Debezium 原生属性 |

> 注意：配置里没有显式设置 `publication.name` / `publication.autocreate.mode`，因此使用 Debezium 的默认 publication 行为；需要自定义 publication 名或创建策略时，通过 `debezium` 透传。

`PostgresIncrementalSource.createDebeziumDeserializationSchema`（[PostgresIncrementalSource.java:95](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSource.java#L95)）只设置 `tables`、`serverTimeZone`、`tableIdTableChangeMap`，**不设置 SchemaChangeResolver**（对比 MySQL 的 `setSchemaChangeResolver`），所以 DDL 事件在反序列化端也没有解析器。

## 2.2 表发现与 REPLICA IDENTITY FULL 检查

`PostgresDialect.discoverDataCollections`（[PostgresDialect.java:104](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L104)）：

```java
// PostgresDialect.java:104-116（节选）
PostgresSourceConfig postgresSourceConfig = (PostgresSourceConfig) sourceConfig;
try (JdbcConnection jdbcConnection = openJdbcConnection(sourceConfig)) {
    List<TableId> tables =
            TableDiscoveryUtils.listTables(jdbcConnection, postgresSourceConfig.getTableFilters());
    this.checkAllTablesEnabledCapture(jdbcConnection, tables);
    return tables;
} catch (SQLException e) { ... }
```

`checkAllTablesEnabledCapture`（[PostgresDialect.java:118](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L118)）：

```text
for (TableId tableId : tableIds) {
    ReplicaIdentity identity = ((PostgresConnection) jdbcConnection).readReplicaIdentityInfo(tableId);
    if (!ReplicaIdentity.FULL.equals(identity)) {
        throw new SeaTunnelException(
            "Table %s does not have a full replica identity, please execute: ALTER TABLE %s REPLICA IDENTITY FULL;");
    }
}
```

为什么必须是 `FULL`：

- PostgreSQL 逻辑解码默认使用表的 replica identity 来标识 UPDATE/DELETE 的目标行；
- 默认 `REPLICA IDENTITY DEFAULT` 只记录主键列，Debezium 需要完整旧行（before image）来生成 `UPDATE_BEFORE`/`DELETE` 事件；
- `FULL` 会把所有列的旧值写入 WAL，Debezium 才能还原 before 镜像。代价是 WAL 体积增加。

`PostgresDialect.createFetchTaskContext`（[PostgresDialect.java:142](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L142)）：

- 用 `newPostgresValueConverterBuilder(...)`（`PostgresConnectionUtils`）创建带 `server-time-zone` 的 `PostgresConnection` 与 `CustomPostgresValueConverter`；
- 若是 `SnapshotSplit` → 查询该表 schema；若是 `IncrementalSplit` → 查询该 split 所有表的 schema（`PostgresSchema.getTableSchema` 内部走 `PostgresConnection.readSchema` 并与用户配置的 `CatalogTable` 合并，见 7.4）；
- 返回 `new PostgresSourceFetchTaskContext(sourceConfig, dialect, jdbcConnection, tableChangeList)`。

`PostgresDialect.createFetchTask`（[PostgresDialect.java:174](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L174)）：

- `SnapshotSplit` → `PostgresSnapshotFetchTask`；
- `IncrementalSplit` → 再次 `checkAllTablesEnabledCapture(jdbcConnection, tables)`（防止建 slot 前表结构被改），返回 `PostgresWalFetchTask`。

## 2.3 FetchTaskContext 与 Schema 构造

`PostgresSourceFetchTaskContext`（[PostgresSourceFetchTaskContext.java:109](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/PostgresSourceFetchTaskContext.java#L109) 构造）：

- `dataConnection`：`PostgresConnection`，用于 JDBC 查询、读取表结构、读取复制槽状态；
- `metadataProvider = PostgresObjectUtils.newEventMetadataProvider()`；
- `engineHistory`：`Collection<TableChanges.TableChange>`，由 `PostgresDialect.createFetchTaskContext` 提前查好的表结构；
- `postgresValueConverterBuilder`：`newPostgresValueConverterBuilder(getDbzConnectorConfig(), "postgres-source-fetch-task-context", serverTimeZone)`。

`configure(split)`（[PostgresSourceFetchTaskContext.java:126](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/PostgresSourceFetchTaskContext.java#L126) 起）步骤：

| 步骤 | 动作 |
|---|---|
| 1 | `super.registerDatabaseHistory(split, dataConnection)`：注册表结构历史 |
| 2 | 解析 `snapshot.mode`，创建 `snapshotter`（默认 `initial` 时含快照 + 流式） |
| 3 | 创建 `PostgresTopicSelector`、`TypeRegistry`、`PostgresSchema`（`PostgresObjectUtils.newSchema`）、`PostgresTaskContext` |
| 4 | `loadStartingOffsetState(new PostgresOffsetContext.Loader(connectorConfig), split)` |
| 5 | 创建 `PostgresPartition(connectorConfig.getLogicalName())` |
| 6 | 队列：`split.isSnapshotSplit() && isExactlyOnce()` → `Integer.MAX_VALUE`，否则 `max.queue.size` |
| 7 | 查询复制槽状态 `dataConnection.getReplicationSlotState(slotName, pluginName)`（失败只 warn） |
| 8 | `snapshotter.init(connectorConfig, offsetState, slotInfo)`：决定是否快照/是否流式 |
| 9 | 若 `snapshotter.shouldStream()`：懒创建 `replicationConnection` 并 `createReplicationSlot().orElse(null)`（见 3.2） |
| 10 | 创建 `ChangeEventQueue`、`JdbcSourceEventDispatcher`、`PostgresEventDispatcher`、metrics、`PostgresErrorHandler` |

注意 `getStreamOffset`（[PostgresSourceFetchTaskContext.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/PostgresSourceFetchTaskContext.java)）：

```java
@Override
public Offset getStreamOffset(SourceRecord sourceRecord) {
    return PostgresUtils.getLsnPosition(sourceRecord);   // LsnOffset.of(record.sourceOffset())
}
```

即 `IncrementalSourceStreamFetcher.shouldEmit` 里比较的位点对象是 `LsnOffset`。

## 2.4 OptionRule 与可选模式

`PostgresIncrementalSourceFactory.optionRule()`：

- 条件规则只在 `startup.mode=INITIAL` 时放开 `exactly_once`；
- 没有 `timestamp`/`specific` 相关条件项；
- 当 `startup.mode=EARLIEST/LATEST` 时跳过快照阶段，`IncrementalSource.createEnumerator` 直接使用 `IncrementalSplitAssigner`（`createIncrementalSplits` 中 `minOffset == null`，回退到 `startupConfig.getStartupOffset(offsetFactory)`）。

`PostgresSourceOptions` 的 `singleChoice` 决定了配置校验的最终结果：`startup.mode ∈ {INITIAL, EARLIEST, LATEST}`、`stop.mode ∈ {NEVER}`；文档与代码一致，没有 MySQL 那种“文档写了但校验不接受”的情况。

---

# 第 3 章 逻辑复制初始化：slot 与 publication

## 3.1 为什么必须先建 slot 再做快照

PostgreSQL 的逻辑复制槽（logical replication slot）会：

- 记录消费者已确认的 `confirmed_flush_lsn`；
- 在消费者未确认之前**保留 WAL**，防止 `max_wal_size` 回收或 pg_wal 归档清理掉尚未读取的日志；
- 同一时刻只允许一个活跃的 walsender 连接消费同一个 slot。

如果在快照完成之后才建 slot，从快照开始到建 slot 之间的 WAL 可能已被回收，快照期间的变更无法补齐。因此 `PostgresSourceFetchTaskContext.configure` 在 `snapshotter.shouldStream()` 为 true 时，**先创建（或确保存在）复制槽，再执行快照/增量**。

## 3.2 configure 中的槽初始化流程

[PostgresSourceFetchTaskContext.java:196-216](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/PostgresSourceFetchTaskContext.java#L196)：

```java
// PostgresSourceFetchTaskContext.java:196-215（节选）
if (snapshotter.shouldStream()) {
    // we need to create the slot before we start streaming if it doesn't exist
    // otherwise we can't stream back changes happening while the snapshot is taking place
    if (this.replicationConnection == null) {
        this.replicationConnection =
                PostgresObjectUtils.createReplicationConnection(
                        this.taskContext,
                        dataConnection,
                        snapshotter.shouldSnapshot(),
                        connectorConfig);
        try {
            // create the slot if it doesn't exist, otherwise update slot to add new table
            replicationConnection.createReplicationSlot().orElse(null);
        } catch (SQLException ex) {
            String message = "Creation of replication slot failed";
            if (ex.getMessage().contains("already exists")) {
                message += "; when setting up multiple connectors for the same database host, please make sure to use a distinct replication slot name for each.";
                log.warn(message);     // 已存在只告警，不抛异常
            } else {
                throw new DebeziumException(message, ex);
            }
        }
    }
}
```

几个细节：

1. **`getReplicationSlotState` 提前探测**：如果 slot 已存在，`snapshotter.init(..., slotInfo)` 拿到其状态；随后 `createReplicationSlot()` 在 Debezium 内部是“存在则复用/更新表集合、不存在则创建”，`orElse(null)` 表示 slot 已存在时可能没有新创建结果。
2. **`already exists` 只 warn**：多作业/多 Reader 共用同名 slot 时这里不立即失败，而是提示使用不同的 `slot.name`；真正的冲突会在后续复制连接激活时出现（见 3.4）。
3. **publication**：由 Debezium 的 `PostgresReplicationConnection` 在初始化时维护（`publication.autocreate.mode` 默认行为；SeaTunnel 未显式指定 publication 名，用户可通过 `debezium` 透传覆盖，如 `publication.name`、`publication.autocreate.mode`）。若账号没有创建 publication 权限或需要复用已有 publication，需要自行配置。
4. **懒加载**：`replicationConnection` 在 `shouldStream()` 时才创建；仅快照模式（如某些 snapshot-only 配置）不会建复制连接。
5. **每个 split 的上下文**：`configure` 在每个 split 的 `FetchTask` 启动前都会被调用，同一读者处理不同 split 时会重新配置（同一 `PostgresSourceFetchTaskContext` 实例复用，`replicationConnection` 字段已被缓存）。

## 3.3 ReplicationConnection 的创建与重试

`PostgresObjectUtils.createReplicationConnection`（[PostgresObjectUtils.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/PostgresObjectUtils.java)）是对 Debezium 包内可见构造方法的封装（源码注释：`It is a hack to access package-private constructor in debezium.`）：

```java
// PostgresObjectUtils.java:75-112（节选）
public static ReplicationConnection createReplicationConnection(
        PostgresTaskContext taskContext,
        PostgresConnection postgresConnection,
        boolean doSnapshot,
        PostgresConnectorConfig connectorConfig) {
    int maxRetries = connectorConfig.maxRetries();
    Duration retryDelay = connectorConfig.retryDelay();
    final Metronome metronome = Metronome.parker(retryDelay, Clock.SYSTEM);
    short retryCount = 0;
    while (retryCount <= maxRetries) {
        try {
            return taskContext.createReplicationConnection(doSnapshot, postgresConnection);
        } catch (SQLException ex) {
            retryCount++;
            if (retryCount > maxRetries) {
                throw new ConnectException(ex);
            }
            metronome.pause();   // 等待 retryDelay 后重试
        }
    }
    throw new SeaTunnelRuntimeException(CREATE_REPLICATION_CONNECTION_FAILED, "" + taskContext);
}
```

- `maxRetries` / `retryDelay` 来自 Debezium `PostgresConnectorConfig`（可由 `debezium` 透传的 `connect.max.retries`、`connect.retry.delay` 等控制）；
- 重试耗尽抛 `ConnectException` 或 `SeaTunnelRuntimeException(CREATE_REPLICATION_CONNECTION_FAILED)`。

## 3.4 多 Reader、多作业与 slot 互斥

这一节是 PostgreSQL 生产使用最容易踩的坑，虽然代码里没有直接的并发冲突检测逻辑，但由 PostgreSQL 复制协议决定：

1. **一个逻辑复制槽同一时刻只能有一个活跃消费者（walsender）**。如果两个 Reader/两个作业使用相同的 `slot.name` 并发运行，后建立的复制连接会被服务端拒绝（`replication slot "..." is active for PID ...`）。
2. **SeaTunnel 的分片模型**：`incremental.parallelism` 创建多个 `IncrementalSplit`（每个 `splitId = incremental-split-N`），分别分配给不同 Reader；每个分片启动时 `PostgresSourceFetchTaskContext.configure` 都会用同一个 `slot.name` 去建/复用复制连接。因此把 `incremental.parallelism` 调大前必须确认这组 Reader 不会同时激活同一 slot（实际行为取决于引擎如何调度与复用的 Reader 数，建议在目标版本上实测验证；保守配置为 1，或确保同一时刻只有一个 Reader 持有该 slot）。
3. **多作业隔离**：同一数据库上多个 PG-CDC 作业必须各自配置唯一的 `slot.name`（源码中的 warn 已提示：`please make sure to use a distinct replication slot name for each`）。
4. **快照阶段的 slot**：快照分片也会触发 `shouldStream()` 并走 `createReplicationSlot`（因为 `snapshotter.shouldSnapshot()` 与 `shouldStream()` 在 `initial` 模式下都为 true）；所以快照 Reader 也会尝试建/连接复制槽。好的一面是快照期间 WAL 已被保留；需要警惕的是并行快照拆分（多 Reader 同时配置上下文）时对同一 slot 的竞争。

> 如果确认并行读取与单 slot 冲突，可以考虑：保持 `incremental.parallelism=1`；或按表拆分多个作业各用独立 slot；或通过 `debezium` 透传自定义策略（超出本文基线的默认实现）。

---

# 第 4 章 快照阶段：LSN watermark 与扫描

## 4.1 PostgreSQL 的切分 SQL 与采样

`PostgresChunkSplitter` 继承 `AbstractJdbcSourceChunkSplitter`，SQL 委托 `PostgresUtils`：

| 方法 | SQL（节选） | 说明 |
|---|---|---|
| `queryMinMax` | `SELECT MIN(col), MAX(col) FROM tbl` | 边界 |
| `queryApproximateRowCnt`（[PostgresUtils.java:87](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresUtils.java#L87)） | `SELECT reltuples FROM pg_class r WHERE relkind = 'r' AND relname = '...'` | 统计信息估算行数（不扫表，可能滞后） |
| `sampleDataFromColumn`（[PostgresUtils.java:137](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresUtils.java#L137)） | `SELECT col FROM tbl WHERE MOD((col - (SELECT MIN(col) FROM tbl)), ?) = 0 ORDER BY col` | 在 SQL 层按模数采样锚点，无需把整列拉回客户端 |
| `queryNextChunkMax`（[PostgresUtils.java:225](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresUtils.java#L225)） | `SELECT MAX(col) FROM (SELECT col FROM tbl WHERE col >= ? ORDER BY col ASC LIMIT chunkSize) AS T` | 不均匀分布逐片求上界 |
| `buildSplitScanQuery`（[PostgresUtils.java:325](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresUtils.java#L325)） | 与 MySQL 相同的首/中/尾区间拼接 | 分片扫描 SQL |

对比 MySQL：MySQL 的采样是客户端流式游标 `fetchSize=Integer.MIN_VALUE` + 每 N 行取一条；PostgreSQL 用 `MOD(col - MIN(col), rate) = 0` 在服务端过滤（但子查询 `MIN(col)` 会走索引优化；无索引时仍是全表条件扫描）。两者最后由基类 `efficientShardingThroughSampling` 排序样本并切锚点。

## 4.2 currentLsn：low/high watermark 的来源

`PostgresUtils.currentLsn`（[PostgresUtils.java:296](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresUtils.java#L296)）：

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
    try {
        jdbcConnection.commit();                      // 提交查询事务，避免长事务
    } catch (SQLException e) {
        throw new SeaTunnelException("JDBC connection fails to commit: " + e.getMessage(), e);
    }
    Map<String, Object> offsetMap = new HashMap<>();
    offsetMap.put(SourceInfo.LSN_KEY, lsn.toString());
    if (txId != null) {
        offsetMap.put(SourceInfo.TXID_KEY, txId.toString());
    }
    offsetMap.put(SourceInfo.TIMESTAMP_USEC_KEY,
            String.valueOf(Conversions.toEpochMicros(Instant.MIN)));
    return LsnOffset.of(offsetMap);
}
```

`currentXLogLocation()` 底层对应 `pg_current_wal_lsn()`（PG 10+）；`currentTransactionId()` 对应 `pg_current_xact_id()`（Debezium `PostgresConnection` 封装）。`txId` 可能为 null（例如当前没有事务）。生成的 `LsnOffset` 的 `ts_usec` 固定为 `Instant.MIN` 的微秒值。

## 4.3 快照扫描与 SourceRecord

`PostgresSnapshotSplitReadTask.doExecute`（[PostgresSnapshotSplitReadTask.java:117](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotSplitReadTask.java#L117)）：

```java
// PostgresSnapshotSplitReadTask.java:126-149（节选）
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

`createDataEvents`（[PostgresSnapshotSplitReadTask.java:164](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotSplitReadTask.java#L164)）→ `createDataEventsForTable`（[PostgresSnapshotSplitReadTask.java:176](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotSplitReadTask.java#L176)）：

- 因为 `PostgresSchema` 的表是 `catalog=null` 形式，扫描前会构造 `new TableId(null, schema, table)` 取表定义；
- 用 `PostgresUtils.buildSplitScanQuery` 拼 `SELECT * FROM ... WHERE pk 区间`；
- `PreparedStatement` 绑定 `splitStart/splitEnd` 与 `fetchSize`；
- 每行经 `PostgresValueConverter` 转为 `Object[]`，通过 `dispatcher.dispatchSnapshotEvent(..., SnapshotChangeRecordEmitter, snapshotReceiver)` 产出 READ `SourceRecord`；
- 完成后 `snapshotReceiver.completeSnapshot()`。

`PostgresSnapshotSplitReadTask` 继承 Debezium 的 `AbstractSnapshotChangeEventSource`，`getSnapshottingTask` 返回 `new SnapshottingTask(false, true)`（不导出快照、只做数据）。

## 4.4 SnapshotFetchTask 的结束路径

`PostgresSnapshotFetchTask.execute`（[PostgresSnapshotFetchTask.java:49](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotFetchTask.java#L49)）：

```java
// PostgresSnapshotFetchTask.java:49-97（节选）
snapshotSplitReadTask = new PostgresSnapshotSplitReadTask(...);
SnapshotResult snapshotResult = snapshotSplitReadTask.execute(
        changeEventSourceContext, sourceFetchContext.getPartition(), sourceFetchContext.getOffsetContext());
if (!snapshotResult.isCompletedOrSkipped()) {
    taskRunning = false;
    throw new IllegalStateException(String.format("Read snapshot for split %s fail", split));
}
boolean changed =
        changeEventSourceContext.getHighWatermark()
                .isAfter(changeEventSourceContext.getLowWatermark());
if (!context.isExactlyOnce()) {
    taskRunning = false;
    return;
}

final IncrementalSplit backfillSplit = createBackFillWalSplit(changeEventSourceContext);
// optimization that skip the binlog read when the low watermark equals high
// watermark
// todo Add backfill task
if (true) {
    dispatchBinlogEndEvent(
            backfillSplit,
            ((PostgresSourceFetchTaskContext) context).getPartition().getSourcePartition(),
            ((PostgresSourceFetchTaskContext) context).getDispatcher());
    taskRunning = false;
    return;
}
```

对比 MySQL / Oracle 的同名类：

| 连接器 | `!exactlyOnce` | `exactlyOnce && low == high` | `exactlyOnce && low < high` |
|---|---|---|---|
| MySQL | 直接 return | 发 END，返回 | 构造并执行 `MySqlBinlogSplitReadTask` 回填 |
| Oracle | 直接 return | 发 END，返回 | 构造并执行 `OracleRedoLogFetchTask.RedoLogSplitReadTask` 回填 |
| PostgreSQL | 直接 return | 发 END，返回 | **`// todo Add backfill task` + `if (true)` 发 END 返回，没有回填** |

这张表是理解 PG 分册第 5 章的前提：PG 的早退分支与 MySQL/Oracle 长得一样，但 `low < high` 分支没有真正执行回填任务。

---

---

# 第 5 章 exactly_once 回填缺口深度分析（重点）

## 5.1 代码事实：TODO + if (true)

再看 `PostgresSnapshotFetchTask.execute` 的关键分支（[PostgresSnapshotFetchTask.java:86-96](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotFetchTask.java#L86)）：

```java
// PostgresSnapshotFetchTask.java:86-96（节选，注释为原文）
final IncrementalSplit backfillSplit = createBackFillWalSplit(changeEventSourceContext);
// optimization that skip the binlog read when the low watermark equals high
// watermark
// todo Add backfill task
if (true) {
    dispatchBinlogEndEvent(
            backfillSplit,
            ((PostgresSourceFetchTaskContext) context).getPartition().getSourcePartition(),
            ((PostgresSourceFetchTaskContext) context).getDispatcher());
    taskRunning = false;
    return;
}
```

- `createBackFillWalSplit` 只是构造了 `IncrementalSplit(splitId, [tableId], low, high, [])`，**没有任何地方调用它去执行读取**；
- `if (true)` 是硬编码常量，后面的“读取 WAL 回填”代码在仓库中不存在；
- 该分支只做了 `dispatchBinlogEndEvent`：用 `backfillSplit.stopOffset`（= `highWatermark`）作为位点，向 `ChangeEventQueue` 投递 `WatermarkKind.END`。

因此，在基线提交 `b2bb2f8d7` 中，PostgreSQL 连接器**没有快照回填实现**——这与 MySQL（`MySqlBinlogSplitReadTask`）和 Oracle（`OracleRedoLogFetchTask.RedoLogSplitReadTask`）形成直接对比。

## 5.2 逐条追踪：ScanFetcher 实际收到的序列

`IncrementalSourceScanFetcher.pollSplitRecords()` 在 `taskContext.isExactlyOnce()` 为真时走 `pollSplitRecordsIfExactlyOnce()`（[IncrementalSourceScanFetcher.java:148](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L148)）。它期望的输入/输出是：

```text
// 设计期望（MySQL / Oracle 满足）：
input : [LOW][snapshot records...][HIGH][backfill change records...][END]
output: [LOW][normalized records...][HIGH]

// PostgreSQL 在 exactly_once=true 时实际入队的序列：
input : [LOW][snapshot records...][HIGH][END]
```

`pollSplitRecordsIfExactlyOnce` 的状态机对 PG 的执行：

| 记录 | 状态变化 |
|---|---|
| `LOW` | 暂存 `lowWatermark`，`reachChangeLogStart` 仍为 false |
| 快照记录 1..N | `outputBuffer.put(key, record)` |
| `HIGH` | 暂存 `highWatermark`，`reachChangeLogStart = true` |
| `END`（紧跟 HIGH 之后） | `reachChangeLogEnd = true`，立即 `break` |
| 循环结束 | `normalizedRecords = [LOW] + formatMessageTimestamp(outputBuffer.values()) + [HIGH]` |

由于 HIGH 与 END 之间没有任何回填事件，第 4 阶段（`rewriteOutputBuffer`）一次也不会执行。**输出就是原始快照扫描结果**（经过 `formatMessageTimestamp` 包装为 READ 语义并置 `source.ts_ms=0`）。

对比 MySQL：MySQL 在这个位置会执行 `MySqlBinlogSplitReadTask`，让 HIGH 与 END 之间出现回填事件，ScanFetcher 才有机会调用 `rewriteOutputBuffer` 按主键覆盖/删除。

## 5.3 与增量过滤的交互：哪些记录会被丢弃

回填缺失后，快照输出停留在“扫描时点”，而增量阶段的起点与过滤仍然按 exactly-once 假设运行（`exactly_once=true` 的配置不会因为 PG 没实现回填而改变）：

1. **起点**：`IncrementalSplitAssigner.createIncrementalSplit`（[IncrementalSplitAssigner.java:219](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L219)）取 `min(highWatermark)`（而不是 `min(lowWatermark)`）；
2. **过滤**：`IncrementalSourceStreamFetcher.shouldEmit`（[IncrementalSourceStreamFetcher.java:221](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L221)）在 `exactly_once=true` 时：

```text
if (hasEnterPureBinlogPhase(tableId, position)) return true;        // 位点 >= 该表 maxSplitHighWatermark
for (splitInfo : finishedSplitsInfo[tableId]) {
    if (keyInSplitRange(record, splitInfo) && position > splitInfo.highWatermark) return true;
}
return false;
```

3. 因此，对于某快照分片 `S`（主键区间 `R_S`，`high_S`）：

| 记录位置 | 是否会被增量流发射 |
|---|---|
| `pos <= startupOffset`（= min high） | 增量流根本不读这些位点（起点如此） |
| `startupOffset < pos <= high_S` 且 key ∈ `R_S` | 读到了，但 `pos > high_S` 不成立 → **丢弃** |
| `pos > high_S` 且 key ∈ `R_S` | 发射 |
| `pos >= maxSplitHighWatermark`（该表） | 进入纯增量阶段，`hasEnterPureBinlogPhase` 直接返回 true → 发射 |
| 非数据记录（DDL watermark 等） | `shouldEmit` 返回 true |

**关键点**：增量过滤的设计前提是“`high_S` 时刻的状态已经由回填合并进快照输出，所以 `(startup, high_S]` 的变更可以安全丢弃”。在 PG 当前实现里这个前提不成立——回填没做，`outputBuffer` 还是扫描时点的值，但过滤依然把 `(startup, high_S]` 的记录丢掉了。

```mermaid
sequenceDiagram
    autonumber
    participant R as Reader
    participant SF as IncrementalSourceScanFetcher
    participant FT as PostgresSnapshotFetchTask
    participant RT as PostgresSnapshotSplitReadTask
    participant Q as ChangeEventQueue
    participant E as Enumerator
    participant ST as IncrementalSourceStreamFetcher

    R->>SF: submitTask(PostgresSnapshotFetchTask)
    SF->>FT: execute(taskContext)
    FT->>RT: execute(SnapshotSplitChangeEventSourceContext)
    RT->>Q: WatermarkEvent(LOW, lsn_low)
    loop 分片 SELECT 扫描
        RT->>Q: SourceRecord(op=r)
    end
    RT->>Q: WatermarkEvent(HIGH, lsn_high)
    Note over FT: exactly_once=true：todo Add backfill task<br/>if (true) 直接发 END，没有任何回填事件
    FT->>Q: WatermarkEvent(END, lsn_high)
    SF->>Q: pollSplitRecordsIfExactlyOnce
    Note over SF: HIGH 之后立即读到 END<br/>rewriteOutputBuffer 一次都不会执行
    SF-->>R: [LOW, 原始快照记录, HIGH]
    R->>E: CompletedSnapshotSplitsReportEvent(low, high)
    E->>ST: 分配 IncrementalSplit(startupOffset = min(high))
    Note over ST: 位点在 (startup, high_S] 且 key 属于分片 S 的记录<br/>被 shouldEmit 丢弃 → 丢失窗口
```

## 5.4 举例分析：丢失窗口怎么产生

### 场景 A：单表单分片（最容易看清）

表 `orders` 只有一个快照分片 `S`（主键全范围）：

| 时刻 | 事件 | 位点 |
|---|---|---|
| T0 | 取 `lowWatermark` | L0 = 0x100 |
| T1 | SELECT 扫描到行 id=7（读到 `status=CREATED`） | — |
| T2 | 其他会话执行 `UPDATE orders SET status='PAID' WHERE id=7` 并提交 | 0x140 |
| T3 | 快照扫描结束，取 `highWatermark` | H = 0x180 |

当前 PG 实现（`exactly_once=true`）：

- 快照输出：`(id=7, CREATED)`（扫描时点值）；队列顺序 `LOW, snapshot..., HIGH, END`，无回填；
- 增量起点 = `min(high) = 0x180`；`maxSplitHighWatermark` 也 = 0x180；`IncrementalSplitState.autoEnterPureIncrementPhaseIfAllowed` 发现 `startupOffset == maxSnapshotSplitsHighWatermark` → 立即进入纯增量阶段；
- 增量流从 **0x180 之后** 开始读取 → T2 的 UPDATE（0x140）既不在快照输出里，也不在增量读取范围内 → **永久丢失**。

如果 `exactly_once=false`：增量起点 = `min(low) = 0x100`；`shouldEmit` 只看 `pos > 0x100`，T2 的 UPDATE（0x140）会被发射 → 快照里是 CREATED，增量又发一次 CREATED→PAID 的更新，下游按主键 upsert 后得到 PAID；对追加型 sink 会有重复/中间态，但**不丢数据**。

### 场景 B：两分片、high 不同

同一张表切成两个快照分片：

| 分片 | 主键区间 | low | high |
|---|---|---|---|
| A | id < 100 | 0x100 | 0x180 |
| B | id >= 100 | 0x150 | 0x200 |

`exactly_once=true` → 增量起点 `min(high) = 0x180`；`maxSplitHighWatermark = 0x200`。

| 变更事件 | 位点 | 结果 |
|---|---|---|
| A 区间 id=7 在扫描后、0x180 前被更新 | 0x170 | 不在快照里（扫描在更新前）；增量流从 0x180 开始 → 读不到 → **丢失** |
| B 区间 id=150 在扫描后、0x200 前被更新 | 0x1A0 | 位点 0x1A0 在 `(0x180, 0x200]`：增量流能读到，但 `pos > high_B(0x200)` 不成立 → 被 `shouldEmit` 丢弃；快照 B 又是扫描时点值 → **丢失** |
| A 区间 id=7 位点 0x1C0 的更新 | 0x1C0 | `pos > high_A(0x180)` → 发射（但这是更新后的新事件，不是上面丢掉的那次） |
| 任意区间位点 0x210 | 0x210 | 表进入纯增量阶段 → 发射 |

**结论**：只要变更发生在“该行所在快照分片被 SELECT 扫描到之后、该分片 `highWatermark` 之前”，且 `exactly_once=true`，在 PG 当前实现下这条变更就存在丢失风险（或至少与快照输出不一致）。窗口大小 = 快照分片扫描耗时。

## 5.5 为什么 exactly_once=true 的风险更高

| 维度 | `exactly_once=false` | `exactly_once=true`（PG 基线） |
|---|---|---|
| 快照输出 | 扫描时点值 | 扫描时点值（**没有回填**） |
| 增量起点 | `min(low)` | `min(high)` |
| 窗口内变更 | 位点 > min(low) 就发 → 不会丢，可能重复 | 位点在 (start, high] 的按分片丢弃 → 可能**丢** |
| 一致性语义 | at-least-once（重复可被幂等下游消化） | 名义 exactly-once，实际存在静默丢数窗口 |
| 主键要求 | 无键可跑（单分片） | 无键/唯一键直接报错 |

所以在当前基线版本上：

- 对 PostgreSQL 不要仅凭“`exactly_once` 看起来更可靠”就打开它；如果没有补齐回填，**`exactly_once=true` 反而是一个正确性风险**；
- 若业务能接受重复并用主键幂等（UPSERT / `INSERT ... ON CONFLICT` / Merge），`exactly_once=false` 是更安全的选择（不丢数据）；
- 若必须严格 exactly-once，应先验证目标 SeaTunnel 版本是否补齐 5.6 的回填，或自行打补丁。

> 与 MySQL/Oracle 对照：MySQL 与 Oracle 都真实实现了回填任务，因此 `exactly_once=true` 的设计前提成立；PG 是本基线中三个连接器里唯一把回填写成 TODO 的。

## 5.6 如果要补上回填：设计推演（非基线实现）

> 以下内容是根据 MySQL/Oracle 的实现与现有基座接口做的设计推演，**不是仓库中已存在的代码**，仅用于理解缺口与评估修复工作量。

从基座现有能力看，补齐 PG 回填需要四块：

1. **有界 WAL 读取任务**（对应 MySQL 的 `MySqlBinlogSplitReadTask` / Oracle 的 `RedoLogSplitReadTask`）：
   - 输入：`backfillSplit = [low, high]`（`createBackFillWalSplit` 已经构造好，目前未使用）；
   - 用 `PostgresOffsetContext.Loader` 从 `low` 构造 offset；
   - 用 `PostgresStreamingChangeEventSource`（或包装子类）从该 LSN 开始消费逻辑复制流；
   - 在事件分发前/后判断 `PostgresUtils.getLsnPosition(record).isAtOrAfter(stopOffset)`，到达 `high` 时投递 `WatermarkKind.END` 并停止（与 MySQL 的 `handleEvent`、Oracle 的 `reachEndingOffset` 对应）；
   - 对 Debezium 配置做与 MySQL/Oracle 类似的三处覆盖：`include.schema.changes=false`、`table.include.list=当前表`、心跳/无关表过滤。
2. **PostgreSQL 特殊难点——从任意 LSN 启动逻辑解码**：
   - 逻辑解码必须通过复制槽；主槽同一时刻只能有一个活跃消费者，回填任务如果直接复用主 `slot.name` 会与正在建的流冲突；
   - 常见做法是创建一个**临时复制槽**（PostgreSQL 支持创建临时逻辑槽，会话结束自动释放）并从 `low` 的 LSN 开始消费到 `high`，或者在 `PostgresSourceFetchTaskContext` 中为回填单独维护专用临时连接；
   - 需要确认 `plugin.name` 对应的解码插件支持以指定 LSN 创建槽（`CREATE_REPLICATION_SLOT ... LOGICAL ...` 的 `confirmed_flush_lsn` 起点）以及 publication 过滤在临时槽上仍生效。
3. **合并**：基座 `JdbcSourceFetchTaskContext.rewriteOutputBuffer` 已经按 `Envelope.Operation` 实现 CREATE/UPDATE/DELETE 对主键的覆盖/删除，与 PostgreSQL 的 `SourceRecord` 结构通用（PG 与 MySQL 共用 `SeaTunnelRowDebeziumDeserializeSchema`）。只要回填事件进入同一个 `ChangeEventQueue` 且顺序为 `...HIGH → 回填事件 → END`，`IncrementalSourceScanFetcher.pollSplitRecordsIfExactlyOnce` 无需修改。
4. **配置覆盖与清理**：回填任务不应发出 DDL/心跳；回填结束后关闭临时复制连接/槽；回填失败要抛出 `readException` 让引擎重试。

补齐后即可恢复 `exactly_once=true` 的设计前提：快照输出对齐 `highWatermark`，增量从 `min(high)` 开始并按分片过滤。

## 5.7 当前版本的应对策略

| 策略 | 说明 |
|---|---|
| 使用 `exactly_once=false` | 接受 at-least-once（窗口内可能重复），下游按主键幂等写入；不丢数据 |
| 升级/打补丁验证 | 升级到包含 PG 回填实现的 SeaTunnel 版本，或自行按 5.6 补齐；升级前回归验证 `PostgresSnapshotFetchTask` 的 `if (true)` 是否已移除 |
| 缩小/监控窗口 | 降低 `snapshot.split.size`、提高快照读取速度、避免快照期间高写入；窗口越短丢数概率越低（但风险仍在） |
| 上线前对账 | 同步完成后做全量校验（行数 + 主键级 checksum/抽样比对），尤其对 `EXACTLY_ONCE` 标记的作业 |
| 避免快照期间 DDL | PG 本来也不支持 Schema 演进（`include.schema.changes=false`），DDL 需停作业重跑或人工处理 |

---

# 第 6 章 增量阶段：WAL 逻辑解码

## 6.1 PostgresWalFetchTask 的启动

`PostgresWalFetchTask.execute`（[PostgresWalFetchTask.java:49](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/wal/PostgresWalFetchTask.java#L49)）：

```java
// PostgresWalFetchTask.java:49-76（节选）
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

TransactionLogSplitChangeEventSourceContext changeEventSourceContext =
        new TransactionLogSplitChangeEventSourceContext();

log.info("Start streaming change event source for postgres wal split: {}",
        split.getStartupOffset().toString());
streamingChangeEventSource.execute(changeEventSourceContext, sourceFetchContext.getPartition(), offsetContext);
```

- 依赖 `sourceFetchContext.getReplicationConnection()`：该连接在 `configure` 中创建（见第 3 章），`createReplicationSlot()` 已确保复制槽存在；
- 起始位点在 `PostgresSourceFetchTaskContext.configure` 中由 `offsetContext`（`LsnOffset`）加载，`PostgresStreamingChangeEventSource.execute` 据此启动复制流；
- `isRunning()` 返回 `taskRunning`，`shutdown()` 置 false → 流式循环退出。

## 6.2 逻辑复制与 pgoutput 消息流

可以按阶段理解（Debezium 内部实现，SeaTunnel 复用其 `PostgresConnector` 代码）：

1. **启动复制**：`PostgresReplicationConnection` 通过复制协议（replication mode）发出 `START_REPLICATION SLOT <slot> LOGICAL <lsn>`，携带 `proto_version`、`publication_names` 等参数（`pgoutput` 插件）。
2. **服务端解码**：PostgreSQL 从 `confirmed_flush_lsn` 开始解码 WAL，按 publication 过滤表，把事务编码为逻辑消息流：

```text
BEGIN
RELATION (oid=16385, namespace=public, name=orders, replica identity=FULL, columns...)
UPDATE (old tuple: id=7, status='CREATED', amount=90.00 | new tuple: id=7, status='PAID', amount=100.00)
COMMIT (commit_lsn=0/1A2B3C4, end_lsn=0/1A2B3C8, commit_time=...)
```

3. **Debezium 解析**：`PostgresStreamingChangeEventSource` 把消息转成 `SourceRecord`（`value.before/after`、`value.op`、`value.source.lsn/txId/ts_usec`、`sourceOffset` 对应 `LsnOffset` 的字段），`PgEventDispatcher` 写入 `ChangeEventQueue`。
4. **SeaTunnel 过滤/发射**：`IncrementalSourceStreamFetcher` 调用 `shouldEmit`（`getStreamOffset(record)` 返回 `PostgresUtils.getLsnPosition(sourceRecord)` 构造的 `LsnOffset`），通过的记录交给 `IncrementalSourceRecordEmitter` → `SeaTunnelRowDebeziumDeserializeSchema`。

`REPLICA IDENTITY FULL` 的作用在此体现：`old tuple` 带全部列，Debezium 才能生成完整的 `before` 行（`UPDATE_BEFORE` / `DELETE` 需要）。

## 6.3 位点提交：confirmed_flush_lsn

PostgreSQL 的复制槽是服务端持久状态：消费者必须把已确认消费的 LSN 反馈给服务端（`confirmed_flush_lsn`），服务端才能回收对应的 WAL。SeaTunnel 的提交链路是**与 checkpoint 绑定**的：

```text
IncrementalSourceReader.snapshotState(checkpointId)
  └─ 进入增量阶段（状态里只有一个 IncrementalSplit）时：
        snapshotChangeLogOffset = incrementalSplit.getStartupOffset()
IncrementalSourceReader.notifyCheckpointComplete(checkpointId)
  └─ dataSourceDialect.commitChangeLogOffset(snapshotChangeLogOffset)
        └─ PostgresDialect.commitChangeLogOffset(offset)          // PostgresDialect.java:190
              └─ postgresWalFetchTask.commitCurrentOffset((LsnOffset) offset)
                    └─ 只增不减地更新 lastCommitLsn，并调用
                       streamingChangeEventSource.commitOffset(map)   // 发送 Standby Status Update
```

`PostgresWalFetchTask.commitCurrentOffset`（[PostgresWalFetchTask.java:78](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/wal/PostgresWalFetchTask.java#L78)）：

```java
// PostgresWalFetchTask.java:78-101（节选）
public void commitCurrentOffset(LsnOffset offset) {
    if (streamingChangeEventSource != null && offset != null) {
        // only extracting and storing the lsn of the last commit
        Long commitLsn = offset.getLsn().asLong();
        if (commitLsn != null
                && (lastCommitLsn == null
                        || Lsn.valueOf(commitLsn).compareTo(Lsn.valueOf(lastCommitLsn)) > 0)) {
            lastCommitLsn = commitLsn;
            Map<String, Object> offsets = new HashMap<>();
            offsets.put(PostgresOffsetContext.LAST_COMMIT_LSN_KEY, lastCommitLsn);
            log.info("Committing offset {} for {}", Lsn.valueOf(lastCommitLsn), split);
            streamingChangeEventSource.commitOffset(offsets);
        }
    }
}
```

`PostgresDialect.commitChangeLogOffset`（[PostgresDialect.java:190](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L190)）：

```java
@Override
public void commitChangeLogOffset(Offset offset) throws Exception {
    if (postgresWalFetchTask != null) {
        postgresWalFetchTask.commitCurrentOffset((LsnOffset) offset);
    }
}
```

设计含义：

| 设计点 | 原因 |
|---|---|
| 只在 `notifyCheckpointComplete` 提交 | 只有 checkpoint 完成才说明这批数据的状态已经被引擎持久化；提前确认 LSN 会在故障时丢失 WAL（数据丢失） |
| 只增不减（`compareTo > 0`） | 避免迟到的旧 checkpoint 回调把 `confirmed_flush_lsn` 回退 |
| 与 SeaTunnel Split State 的关系 | Split State 保存的是恢复起点；复制槽 `confirmed_flush_lsn` 只决定服务端保留 WAL 的起点。即使 checkpoint 完成后还没提交槽，WAL 只是多保留一会儿，不会丢 |
| 与其他连接器对比 | MySQL / Oracle 没有外部槽，`commitChangeLogOffset` 是基类默认空实现；只有 PostgreSQL 重写了它 |

```mermaid
sequenceDiagram
    autonumber
    participant E as Enumerator
    participant R as IncrementalSourceReader
    participant CTX as PostgresSourceFetchTaskContext
    participant PG as PostgreSQL
    participant W as PostgresWalFetchTask
    participant DBZ as PostgresStreamingChangeEventSource

    E->>R: 分配 IncrementalSplit(startupOffset)
    R->>CTX: configure(split)
    CTX->>PG: getReplicationSlotState(slot.name, plugin.name)
    CTX->>PG: createReplicationSlot()（不存在则创建）
    R->>W: execute(context)
    W->>DBZ: execute(partition, offsetContext)
    DBZ->>PG: START_REPLICATION SLOT ... LOGICAL lsn
    PG-->>DBZ: pgoutput 消息（BEGIN/RELATION/UPDATE/COMMIT）
    DBZ-->>W: SourceRecord(before/after/lsn)
    W-->>R: ChangeEventQueue → shouldEmit → 下游
    Note over R: checkpoint 完成（notifyCheckpointComplete）
    R->>W: PostgresDialect.commitChangeLogOffset(snapshotChangeLogOffset)
    W->>DBZ: commitOffset(lsn_commit)
    DBZ->>PG: Standby Status Update
    Note over PG: confirmed_flush_lsn 推进，开始回收更早的 WAL
```

---

# 第 7 章 LsnOffset、选项与 Debezium 定制

## 7.1 LsnOffset 字段与比较

`LsnOffset`（[LsnOffset.java:30](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffset.java#L30)）：

| 字段 | offset map key | 说明 |
|---|---|---|
| `lsn` | `SourceInfo.LSN_KEY` | WAL 位置，`compareTo` 的唯一依据 |
| `txId` | `SourceInfo.TXID_KEY` | 事务 id（可能为 null） |
| `xmin` | `SourceInfo.XMIN_KEY` | 复制槽 xmin（可选） |
| `lastCommitTs` | `SourceInfo.TIMESTAMP_USEC_KEY` | 提交时间（微秒） |

构造（节选）：

```java
// LsnOffset.java:56-70（节选）
public LsnOffset(Long lsn, Long txId, Instant lastCommitTs) {
    Map<String, String> offsetMap = new HashMap<>();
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

特殊常量：

```text
INITIAL_OFFSET     = new LsnOffset(Lsn.INVALID_LSN.asLong(), null, Instant.MIN)
NO_STOPPING_OFFSET = new LsnOffset(Lsn.valueOf("FFFFFFFF/FFFFFFFF").asLong(), null, Instant.MAX)
```

`compareTo`（[LsnOffset.java:95](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffset.java#L95)）：

```text
1. 任一方 NO_STOPPING_OFFSET -> 该方最大（双方都是则 0）
2. thatLsn.isValid() ?
      thisLsn.isValid() -> thisLsn.compareTo(thatLsn)
      否则 -> -1
   否则 -> thisLsn.isValid() ? 1 : 0
```

注意 `compareTo` **只比较 LSN**，不比较 `txId`；`equals` 比较整个 offset map。`LsnOffset.getTxId()` 直接 `Long.parseLong(offset.get(SourceInfo.TXID_KEY))`——若 txId 为 null 时被调用会 NPE，因此业务代码中需要 txId 时需先判空（当前 SeaTunnel 的过滤/停止逻辑只用 LSN）。

## 7.2 LsnOffsetFactory 与模式限制

`LsnOffsetFactory`（[LsnOffsetFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffsetFactory.java)）：

| 方法 | 返回 | 说明 |
|---|---|---|
| `earliest()` | `LsnOffset.INITIAL_OFFSET` | 无效 LSN，Debezium 从槽可读最早位置开始 |
| `latest()` | 打开 JDBC 连接调用 `PostgresUtils.currentLsn` | 当前 WAL 写入位置 |
| `neverStop()` | `LsnOffset.NO_STOPPING_OFFSET` | 用于 `stop.mode=never` |
| `specific(Map<String,String>)` | `new LsnOffset(offset)` | 用于反序列化 Split State 中的位点 |
| `specific(String filename, Long position)` | 抛 `UnsupportedOperationException("not supported create new Offset by filename and position.")` | 没有 file+pos 等价物 |
| `timestamp(long timestamp)` | 抛 `UnsupportedOperationException("not supported create new Offset by timestamp.")` | 不支持时间戳位点 |

这直接解释了：

- 为什么 `PostgresSourceOptions` 的 `startup.mode` 只开放 `INITIAL` / `EARLIEST` / `LATEST`（`SPECIFIC`、`TIMESTAMP` 无法构造位点）；
- 为什么 `stop.mode` 只开放 `NEVER`（`LATEST`/`SPECIFIC`/`TIMESTAMP` 需要 `stopConfig.getStopOffset(offsetFactory)`，后两者不支持，而 `stop.mode=latest` 也被选项校验禁用）。

## 7.3 定制的 Debezium 类

| 类 | 源码注释中的修改点 | 作用 |
|---|---|---|
| `PostgresOffsetContext`（[PostgresOffsetContext.java:46](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/PostgresOffsetContext.java#L46)） | `Line 228 ~ 241 : Modify method PostgresOffsetContext.Loader#readOptionalLong to support string type offset value.` | SeaTunnel 的 Split State 把 offset map 持久化为字符串；恢复时 `Loader` 需要能把字符串解析回 long（LSN、txId 等）。同时保留了 Debezium 的 `lastCommitLsn` / `lsn_proc` 等语义 |
| `TypeRegistry`（[TypeRegistry.java:47](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/TypeRegistry.java#L47)） | `Line 91 : For TypeRegistry#SQL_TYPES add condition and t.typtypmod != 0.` | 查询自定义/带 typmod 类型时的 SQL 条件修正，避免把 typmod 为 0 的行误匹配，解决部分列类型解析失败 |
| `CustomPostgresValueConverter`（[CustomPostgresValueConverter.java:28](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/CustomPostgresValueConverter.java#L28)） | 继承 `PostgresValueConverter`；`of(...)` 接收 `ZoneId` | 统一按 `server-time-zone` 做时间类型（timestamp/timestamptz/date 等）转换，保证 SeaTunnel 行类型与时区语义一致 |
| `PostgresObjectUtils` | 工厂类（注释：`It is a hack to access package-private constructor in debezium.`） | 在 `io.debezium.connector.postgresql` 包内构造 `PostgresSchema`、`PostgresTaskContext`、`PostgresReplicationConnection`、`PostgresEventMetadataProvider`；带重试的 `createReplicationConnection` |

## 7.4 PostgresSchema 与表结构合并

`PostgresSchema`（[PostgresSchema.java:38](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresSchema.java) 是 SeaTunnel 自己的类，位于 `.../cdc/postgres/utils/`，与 Debezium 同名类不同）：

```text
getTableSchema(jdbc, tableId):
  1. 先查缓存 schemasByTableId
  2. 未命中 -> readTableSchema:
       - 去掉 catalog（Postgres 的 catalog 为空）
       - postgresConnection.readSchema(tables, null, schema, dataCollectionFilter, null, false)
       - 遍历读到的表：idWithCatalog = (tableId.catalog, id.schema, id.table)
         Table merged = CatalogTableUtils.mergeCatalogTableConfig(tables.forTable(id), tableMap.get(idWithCatalog));
         放入缓存
       - 目标表仍未命中 -> 抛 SeaTunnelException("Can't obtain schema for table ...")
```

- `tableMap` 来自 `CatalogTableUtils.convertTables(catalogTables)`：用户在 `schema`/`table-names-config` 中提供的列定义、主键等会合并进数据库读到的表结构；
- `PostgresDialect.createFetchTaskContext` 在构建 `PostgresSourceFetchTaskContext` 前调用 `queryTableSchema`（[PostgresDialect.java:158](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L158) 附近），结果作为 `engineHistory` 传给 `registerDatabaseHistory`。

---

# 第 8 章 恢复与容错

## 8.1 快照阶段恢复

- Enumerator 状态与共享基座一致：`HybridPendingSplitsState`（快照阶段）或 `IncrementalPhaseState`（增量阶段）；
- Reader 的 `SnapshotSplitState` 保存 `lowWatermark` / `highWatermark`（`LsnOffset`），只有 `isSnapshotReadFinished()`（两者都非空）才被视为完成；
- 已完成快照分片在 `IncrementalSourceReader.addSplits` 中被识别为 finished，重新上报 watermark；未完成的重新执行 `PostgresSnapshotFetchTask`（重新取 low/high、重新 SELECT、发 HIGH 与（若 exactly_once）END）；
- 快照期间复制槽已创建（第 3 章），因此重新执行快照/后续增量所需 WAL 都被保留；
- 注意：由于 PG 回填缺失（第 5 章），快照分片恢复后的语义与首次执行一致——依然没有窗口内变更的回填。

## 8.2 增量阶段恢复与复制槽

1. **状态保存**：`IncrementalSplitState.startupOffset` 随每条记录更新为当前 `sourceOffset`（`LsnOffset`）；`IncrementalSourceReader.snapshotState` 还记录 `snapshotChangeLogOffset = incrementalSplit.getStartupOffset()` 用于 checkpoint 完成后的槽提交；
2. **状态恢复**：`IncrementalSplitAssigner.addSplits` 把恢复分片的 `completedSnapshotSplitInfos` / `tableWatermarks` 写回上下文，`startWithSnapshotMinimumOffset=false`，重建增量分片时沿用恢复的 `startupOffset`；
3. **加载 offset**：`PostgresSourceFetchTaskContext.configure` 中 `loadStartingOffsetState(new PostgresOffsetContext.Loader(connectorConfig), split)`；`PostgresOffsetContext.Loader` 的 `readOptionalLong` 已补丁支持字符串值（见 7.3），因此从 Split State 反序列化出的字符串 map 可以正常生成 `PostgresOffsetContext`；
4. **复制槽状态**：`snapshotter.init(connectorConfig, offsetContext.asOffsetState(), slotInfo)` 让 Debezium 根据已保存 offset 判断从槽的哪个位置继续；槽的 `confirmed_flush_lsn` 由 checkpoint 完成后的 `commitChangeLogOffset` 推进（6.3）；
5. **容错语义**：如果作业失败发生在 checkpoint 完成之前，`confirmed_flush_lsn` 尚未推进 → 服务端保留 WAL → 恢复后从 Split State 的 LSN 重放；若失败发生在 checkpoint 完成之后、`commitChangeLogOffset` 之前，WAL 多保留，恢复仍从 Split State 位点读，无数据丢失。提交槽是“保守滞后”的，只会增加 WAL 保留量，不会导致早删 WAL。

## 8.3 表结构历史恢复

与 MySQL 共用 `JdbcSourceFetchTaskContext.registerDatabaseHistory`（[JdbcSourceFetchTaskContext.java:167](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java#L167)）：

- 快照分片：`dataSourceDialect.queryTableSchema(connection, tableId)` 查询当前表结构（`PostgresDialect.queryTableSchema` 走 `PostgresSchema`，合并用户 `CatalogTable`）；
- 增量分片：优先 `IncrementalSplit.historyTableChanges`，缺失时查询表结构；
- 注册到 `EmbeddedDatabaseHistory`（实例名 `UUID_subtask`），让 Debezium 从任意 LSN 启动时都能正确解析行事件。

因为 PG 连接器没有 `historyTableChanges` 的构造来源（无 Schema 演进/Schema 变更事件），增量恢复时通常落到“查询当前表结构”分支——如果在作业停止期间发生了 DDL 且与 checkpoint 时的表结构不一致，恢复后可能出现类型解析偏差，需要停作业重做快照或人工对齐。

---

# 第 9 章 端到端示例、排障与调优

## 9.1 一条 UPDATE 的旅程

表 `shop.orders(id BIGINT PRIMARY KEY, status VARCHAR(16), amount DECIMAL(10,2))`，执行：

```sql
UPDATE shop.orders SET status = 'PAID', amount = 100.00 WHERE id = 7;
```

1. **WAL**：事务写入 WAL（`wal_level=logical`），提交后对逻辑解码可见；
2. **逻辑解码**：复制槽上的 `pgoutput` 插件按 publication / `table.include.list` 过滤后输出逻辑消息（顺序示意）：

```text
BEGIN
RELATION oid=16385 public.orders REPLICA IDENTITY FULL  columns: id, status, amount
UPDATE old_tuple=(7,'CREATED',90.00) new_tuple=(7,'PAID',100.00)
COMMIT commit_lsn=0/1A2B3C4 end_lsn=0/1A2B3C8
```

3. **Debezium → SourceRecord**：

| 字段 | 内容（示意） |
|---|---|
| `topic` | `postgres_cdc_source.shop.orders` |
| `key` | `{"id": 7}` |
| `value.before` | `{"id": 7, "status": "CREATED", "amount": 90.00}` |
| `value.after` | `{"id": 7, "status": "PAID", "amount": 100.00}` |
| `value.op` | `"u"` |
| `value.source` | `lsn`, `txId`, `ts_usec`, `db`, `schema`, `table` 等 |
| `sourceOffset` | `lsn` / `txId` / `ts_usec` 等（由 `LsnOffset` 读取） |

4. **反序列化**（`SeaTunnelRowDebeziumDeserializeSchema`）：

| 输出行 | `RowKind` | 字段 |
|---|---|---|
| 1 | `UPDATE_BEFORE` | `[7, 'CREATED', 90.00]` |
| 2 | `UPDATE_AFTER` | `[7, 'PAID', 100.00]` |

5. **位点与提交**：`RecordEmitter` 把 `IncrementalSplitState.startupOffset` 更新为该记录的 `LsnOffset`；checkpoint 完成 → `PostgresDialect.commitChangeLogOffset` → `PostgresWalFetchTask.commitCurrentOffset` → `streamingChangeEventSource.commitOffset`（standby status update，`confirmed_flush_lsn` 推进到 `lsn_commit`）。

> 如果这条 UPDATE 发生在快照分片扫描到 id=7 之后、该分片 highWatermark 之前，在 PG 当前的 `exactly_once=true` 路径上它会落入 5.4 的丢失窗口；`exactly_once=false` 时会被增量流重放（下游可能看到一次重复的更新）。

## 9.2 常见问题与排查

| 现象 / 报错 | 根因 | 处理 |
|---|---|---|
| `Table xxx does not have a full replica identity, please execute: ALTER TABLE xxx REPLICA IDENTITY FULL;` | 捕获表 replica identity 不是 FULL | 执行 `ALTER TABLE ... REPLICA IDENTITY FULL;`；或为表设置唯一键并评估旧值需求（SeaTunnel 强制 FULL） |
| `logical decoding requires wal_level >= logical` / 无法创建逻辑槽 | `wal_level` 不是 `logical` | `ALTER SYSTEM SET wal_level='logical';` 并重启 PostgreSQL |
| `Creation of replication slot failed` / `permission denied to create replication slot` | 账号缺少 REPLICATION / 创建槽权限，或 `max_replication_slots` 用尽 | 授予相应角色；增加 `max_replication_slots` / `max_wal_senders`；检查 `debezium` 透传是否配置了不存在的 publication |
| `replication slot "xxx" is active for PID ...` | 同一 slot 被其他连接占用（多 Reader/多作业共用 slot.name） | 每个作业使用唯一 `slot.name`；`incremental.parallelism` 调大前验证 slot 行为（见 3.4） |
| `could not access file "wal2json"` / `decoderbufs` 不存在 | 选择了解码插件但服务器未安装 | 使用内置 `pgoutput`，或安装对应插件并设为 `shared_preload_libraries` |
| `Invalid table name: ... Postgres identifier is of the form schemaName.tableName` | `table-names` 格式不对（既非 2 段也非 3 段） | 改为 `schema.table` 或 `db.schema.table` |
| WAL 目录持续膨胀 / 磁盘告警 | 复制槽未被消费（作业停了/卡住），`confirmed_flush_lsn` 不推进 | 查询 `pg_replication_slots` 的 `active`、`restart_lsn`、`confirmed_flush_lsn` 与 `pg_wal_lsn_diff`；恢复作业或删除废弃槽 |
| `exactly_once=true` 后数据对不上 / 少数据 | 回填 TODO 导致窗口内变更丢失（第 5 章） | 改用 `exactly_once=false` + 幂等下游，或升级/打补丁；做全量对账 |
| 并发读取报错/卡住 | 单复制槽只允许一个活跃消费者，而多 Reader 使用同名 slot | 降低 `incremental.parallelism` 或拆分作业用不同 slot |
| 快照阶段连接中断 | 源库/网络问题或 statement 时间过长被回收 | 检查日志与网络；降低分片大小；必要时调整 `debezium` 透传的超时/重试参数 |

## 9.3 调优清单

| 目标 | 建议 |
|---|---|
| 降低快照内存/缩短窗口 | 调小 `snapshot.split.size`（默认 8096）；`snapshot.fetch.size`（默认 1024）按行宽调整；控制源并行度 |
| 提升快照速度 | 主键选递增均匀分布类型；`pg_class.reltuples` 统计过旧时 ANALYZE 或调 `sample-sharding.threshold` / `inverse-sampling.rate` |
| WAL 保留与槽 | 监控 `pg_replication_slots` 的 `confirmed_flush_lsn` 与磁盘；设置合理的 `max_slot_wal_keep_size`（PG 13+）避免无限保留把磁盘撑爆；不要随意手动删槽 |
| 复制连接参数 | 通过 `debezium` 透传 Debezium 原生项（如 `publication.name`、`publication.autocreate.mode`、`slot.temporary` 等需结合 Debezium 版本验证） |
| 时区与类型 | `server-time-zone` 必须与数据库/业务时区一致；依赖 `CustomPostgresValueConverter` 的时区转换 |
| 位点提交 | 保持 checkpoint 间隔合理：checkpoint 越频繁，`confirmed_flush_lsn` 推进越及时、WAL 保留越少，但开销更大 |

---

# 附录 A 源码索引

## A.1 connector-cdc-base（与 PostgreSQL 相关的共享类）

| 主题 | 链接 |
|---|---|
| `IncrementalSource` | [IncrementalSource.java:85](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/IncrementalSource.java#L85) |
| `HybridSplitAssigner` | [HybridSplitAssigner.java:95](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/HybridSplitAssigner.java#L95) |
| `IncrementalSplitAssigner`（起点：high vs low） | [IncrementalSplitAssigner.java:219](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/enumerator/IncrementalSplitAssigner.java#L219) |
| `IncrementalSourceScanFetcher.pollSplitRecordsIfExactlyOnce` | [IncrementalSourceScanFetcher.java:148](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceScanFetcher.java#L148) |
| `IncrementalSourceStreamFetcher.shouldEmit` | [IncrementalSourceStreamFetcher.java:221](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/IncrementalSourceStreamFetcher.java#L221) |
| `IncrementalSourceReader` | [IncrementalSourceReader.java:62](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceReader.java#L62) |
| `IncrementalSourceRecordEmitter` | [IncrementalSourceRecordEmitter.java:130](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/IncrementalSourceRecordEmitter.java#L130) |
| `JdbcSourceFetchTaskContext.registerDatabaseHistory` | [JdbcSourceFetchTaskContext.java:167](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/base/source/reader/external/JdbcSourceFetchTaskContext.java#L167) |
| `SeaTunnelRowDebeziumDeserializeSchema` | [SeaTunnelRowDebeziumDeserializeSchema.java:99](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-base/src/main/java/org/apache/seatunnel/connectors/cdc/debezium/row/SeaTunnelRowDebeziumDeserializeSchema.java#L99) |

## A.2 connector-cdc-postgres

| 主题 | 链接 |
|---|---|
| `PostgresIncrementalSource` | [PostgresIncrementalSource.java:56](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSource.java#L56) |
| `PostgresIncrementalSourceFactory` | [PostgresIncrementalSourceFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresIncrementalSourceFactory.java) |
| `PostgresSourceConfigFactory` | [PostgresSourceConfigFactory.java:58](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/config/PostgresSourceConfigFactory.java#L58) |
| `PostgresOptions` | [PostgresOptions.java:27](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/option/PostgresOptions.java#L27) |
| `PostgresDialect`（表发现 / Replica Identity / commit） | [PostgresDialect.java:104](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L104) / [PostgresDialect.java:118](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L118) / [PostgresDialect.java:190](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresDialect.java#L190) |
| `PostgresSourceFetchTaskContext`（configure / slot） | [PostgresSourceFetchTaskContext.java:126](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/PostgresSourceFetchTaskContext.java#L126) / [PostgresSourceFetchTaskContext.java:196](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/PostgresSourceFetchTaskContext.java#L196) |
| `PostgresSnapshotSplitReadTask` | [PostgresSnapshotSplitReadTask.java:117](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotSplitReadTask.java#L117) |
| `PostgresSnapshotFetchTask`（回填 TODO） | [PostgresSnapshotFetchTask.java:86](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/snapshot/PostgresSnapshotFetchTask.java#L86) |
| `PostgresWalFetchTask` | [PostgresWalFetchTask.java:49](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/wal/PostgresWalFetchTask.java#L49) / [PostgresWalFetchTask.java:78](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/reader/wal/PostgresWalFetchTask.java#L78) |
| `PostgresUtils`（currentLsn / 切分 SQL） | [PostgresUtils.java:296](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresUtils.java#L296) |
| `LsnOffset` / `LsnOffsetFactory` | [LsnOffset.java:30](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffset.java#L30) / [LsnOffsetFactory.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/offset/LsnOffsetFactory.java) |
| `PostgresSchema`（utils 下的 SeaTunnel 类） | [PostgresSchema.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/utils/PostgresSchema.java) |
| Debezium 定制类 | [PostgresOffsetContext.java:46](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/PostgresOffsetContext.java#L46) / [TypeRegistry.java:47](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/TypeRegistry.java#L47) / [CustomPostgresValueConverter.java:28](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/CustomPostgresValueConverter.java#L28) / [PostgresObjectUtils.java](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/io/debezium/connector/postgresql/PostgresObjectUtils.java) |
| `PostgresSourceOptions` | [PostgresSourceOptions.java:29](file:///D:/Seatunnal/seatunnel/seatunnel-connectors-v2/connector-cdc/connector-cdc-postgres/src/main/java/org/apache/seatunnel/connectors/seatunnel/cdc/postgres/source/PostgresSourceOptions.java#L29) |

---

# 附录 B 关键配置速查

| 配置 | 默认 | 说明 |
|---|---|---|
| `url` | — | JDBC URL（必填） |
| `username` / `password` | — | 账号（必填） |
| `database-names` | — | 只取第一个作为 `database.dbname` |
| `table-names` / `table-pattern` | — | 捕获范围（互斥）；`schema.table` 或 `db.schema.table` |
| `decoding.plugin.name` | `pgoutput` | 逻辑解码插件 |
| `slot.name` | `seatunnel` | 复制槽名，多作业必须唯一 |
| `schema-name` | — | 限定 schema，生成 `schema.include.list` |
| `server-time-zone` | 系统时区 | 反序列化与 `CustomPostgresValueConverter` 时区 |
| `startup.mode` | `INITIAL` | `INITIAL` / `EARLIEST` / `LATEST`（代码校验） |
| `stop.mode` | `NEVER` | 仅 `NEVER` |
| `exactly_once` | `false` | 仅 `initial` 可配；**基线中回填缺失，谨慎使用（第 5 章）** |
| `snapshot.split.size` | `8096` | 快照分片目标行数 |
| `snapshot.fetch.size` | `1024` | 快照读取 fetch size |
| `incremental.parallelism` | `1` | 增量分片数；注意单复制槽单消费者限制（3.4） |
| `debezium` | — | 透传 Debezium 原生属性（`publication.name` 等） |
