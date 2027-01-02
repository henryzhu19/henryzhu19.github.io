---
title: "Flink CDC DB2 连接器详细解析"
date: 2027-01-02T22:11:34+08:00
lastmod: 2027-01-02T22:11:34+08:00
draft: false
categories: ["Flink CDC"]
tags: ["Flink CDC", "DB2", "CDC", "源码"]
series: ["Flink CDC 连接器源码解析"]
ShowToc: false
---
> **文档编号**：v1（2027-01-02）
> **代码基线**：`apache/flink-cdc` `master` 分支 commit `ddae637af`（3.8-SNAPSHOT）
> **覆盖范围**：`flink-connector-db2-cdc`（Source Connector：SQL 表源 + 增量快照 Source + legacy Source）、`flink-sql-connector-db2-cdc`（SQL 打包模块），及其复用的 `flink-cdc-base` 公共框架与 `debezium-connector-db2` 1.9.8.Final；DB2 **没有** Pipeline Connector
> **引用约定**：文中链接为相对 `notes/` 的仓库路径，行号基于上述 commit；代码节选中 `// ...` 表示省略了分支、日志或异常处理

| 版本 | 日期 | 说明 |
| --- | --- | --- |
| v1 | 2027-01-02 | 首版：基于源码梳理 DB2 Source 连接器架构、ASNCDC 变更表与 LSN 位点、快照切分与流式读取、Watermark Signal、Schema Change 与类型映射、SQL 表工厂配置与前置条件 |

## 目录

- [1. 概述与模块定位](#1-概述与模块定位)
  - [1.1 形态与依赖](#11-形态与依赖)
  - [1.2 核心类总览](#12-核心类总览)
- [2. Source Connector 架构](#2-source-connector-架构)
  - [2.1 入口类：legacy Db2Source 与 Db2SourceBuilder](#21-入口类legacy-db2source-与-db2sourcebuilder)
  - [2.2 配置：Db2SourceConfigFactory 与 Db2SourceConfig](#22-配置db2sourceconfigfactory-与-db2sourceconfig)
  - [2.3 Db2Dialect](#23-db2dialect)
  - [2.4 Db2SourceFetchTaskContext](#24-db2sourcefetchtaskcontext)
- [3. 快照读取与 CDC 流式读取](#3-快照读取与-cdc-流式读取)
  - [3.1 DB2 SQL Replication（ASNCDC）机制速览](#31-db2-sql-replicationasncdc机制速览)
  - [3.2 Db2ChunkSplitter 与切分 SQL](#32-db2chunksplitter-与切分-sql)
    - [3.2.1 行数估算、切分 SQL 与不均匀切分](#321-行数估算切分-sql-与不均匀切分)
    - [3.2.2 快照扫描 SQL 与边界语义](#322-快照扫描-sql-与边界语义)
  - [3.3 Db2ScanFetchTask 与快照读取](#33-db2scanfetchtask-与快照读取)
  - [3.4 Db2StreamFetchTask 与有界读取](#34-db2streamfetchtask-与有界读取)
  - [3.5 Db2StreamingChangeEventSource（Debezium 1.9.8 拷贝与改动）](#35-db2streamingchangeeventsourcedebezium-198-拷贝与改动)
  - [3.6 Db2Connection（Debezium 1.9.8 拷贝）](#36-db2connectiondebezium-198-拷贝)
- [4. Watermark Signal 算法：快照与 CDC 一致性](#4-watermark-signal-算法快照与-cdc-一致性)
  - [4.1 问题背景与核心思想](#41-问题背景与核心思想)
  - [4.2 信号事件与队列机制](#42-信号事件与队列机制)
  - [4.3 快照 split 的完整生命周期](#43-快照-split-的完整生命周期)
  - [4.4 回填合并与 DB2 特有处理](#44-回填合并与-db2-特有处理)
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
  - [5.3 Db2OffsetContext 与 Loader](#53-db2offsetcontext-与-loader)
- [6. Schema Change、类型映射与可读元数据](#6-schema-change类型映射与可读元数据)
  - [6.1 Source 侧：Db2SchemaChangeEventHandler 与数据库历史](#61-source-侧db2schemachangeeventhandler-与数据库历史)
  - [6.2 类型映射：Db2TypeUtils 与 Debezium Db2ValueConverters](#62-类型映射db2typeutils-与-debezium-db2valueconverters)
  - [6.3 可读元数据：Db2ReadableMetaData](#63-可读元数据db2readablemetadata)
  - [6.4 与 Pipeline Connector 的关系](#64-与-pipeline-connector-的关系)
- [7. SQL 表工厂与配置](#7-sql-表工厂与配置)
  - [7.1 Db2TableSourceFactory 与 Db2TableSource](#71-db2tablesourcefactory-与-db2tablesource)
  - [7.2 配置项与 DDL 示例](#72-配置项与-ddl-示例)
  - [7.3 启动读取位置与 legacy 对比](#73-启动读取位置与-legacy-对比)
- [8. 前置条件与注意事项](#8-前置条件与注意事项)
- [9. 源码索引](#9-源码索引)

---

## 1. 概述与模块定位

### 1.1 形态与依赖

DB2 与 MySQL/PostgreSQL/Oracle/SQL Server 不同：它**只有 Source（读）侧连接器**，没有 `flink-cdc-pipeline-connector-db2`（Pipeline Connectors 目录下没有 DB2 模块），也没有 E2E 独立模块。现有形态如下：

| 形态 | 模块目录 | 入口类 | 适用 API |
| --- | --- | --- | --- |
| Source Connector（旧版 SourceFunction） | `flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc` | [`Db2Source`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L32-L136)（未标注 `@Deprecated`，内部构建 `DebeziumSourceFunction`） | 旧版 DataStream / Flink SQL 表工厂 |
| Source Connector（增量快照框架） | 同上 | [`Db2SourceBuilder.Db2IncrementalSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L272-L285)（`@PublicEvolving`） | DataStream / FLIP-27 Source |
| SQL 表源 | 同上 | [`Db2TableSourceFactory`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L58-L299)（SPI 标识 `db2-cdc`） | Flink SQL |
| SQL 打包模块 | `flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-db2-cdc` | Maven Shade 重打包（`flink-connector-db2-cdc` + `db2jcc`，kafka-clients 做 relocation） | Flink SQL Client |
| Pipeline Connector | **无** | — | YAML Pipeline 不支持 DB2 |

模块依赖（[pom.xml:32-77](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/pom.xml#L32-L77)）：`flink-cdc-base`、`flink-connector-debezium`、`flink-cdc-common`、`io.debezium:debezium-connector-db2:1.9.8.Final`，以及 IBM JDBC 驱动 `com.ibm.db2.jcc:db2jcc:db2jcc4`（非 test scope，随连接器一起编译）。根 pom 中 `debezium.version=1.9.8.Final`（[pom.xml:91](../pom.xml#L91)）。

官方文档对支持的数据库版本标注为 DB2 11.5、驱动 11.5.0.0（[db2-cdc.md:33-37](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L33-L37)），并提示因 DB2 驱动 IPLA 许可与 Apache 协议不兼容，SQL Client 场景需要自行把 `com.ibm.db2.jcc:db2jcc:db2jcc4` 放到 `<FLINK_HOME>/lib/`（[db2-cdc.md:60-82](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L60-L82)）；不过 `flink-sql-connector-db2-cdc` 构件本身在 Maven 中央仓可下载，官方教程示例引用 `flink-sql-connector-db2-cdc-3.7.0-1.20.jar`（[db2-tutorial.md:86-91](../docs/content/docs/connectors/flink-sources/tutorials/db2-tutorial.md#L86-L91)）。

```mermaid
flowchart LR
    subgraph BASE["flink-cdc-base"]
        B1["JdbcIncrementalSource"] --> B2["HybridSplitAssigner / StreamSplitAssigner"]
        B1 --> B3["IncrementalSourceReader"]
        B3 --> B4["IncrementalSourceSplitReader"]
        B4 --> B5["IncrementalSourceScanFetcher / StreamFetcher"]
    end
    subgraph DB2["flink-connector-db2-cdc"]
        CF["Db2SourceConfigFactory<br/>snapshot.mode 映射 / Dbz 属性"] --> B1
        D["Db2Dialect"] --> F1["Db2ScanFetchTask<br/>Db2SnapshotSplitReadTask"]
        D --> F2["Db2StreamFetchTask<br/>StreamSplitReadTask (extends Db2StreamingChangeEventSource)"]
        D --> CS["Db2ChunkSplitter"]
        O["LsnFactory / LsnOffset<br/>change_lsn + commit_lsn + event_serial_no"] --> B2
        C["Db2SourceFetchTaskContext<br/>双 Db2Connection / Db2DatabaseSchema / 队列"] --> F1
        C --> F2
        LEG["Db2Source (legacy DebeziumSourceFunction)"] -.-> DBZJAR["debezium-connector-db2 1.9.8<br/>Db2Connection / Db2StreamingChangeEventSource 同包覆盖"]
        F2 --> DBZJAR
        DT["Db2TableSourceFactory (db2-cdc)"] --> P1["Db2TableSource"]
        P1 -->|scan.incremental.snapshot.enabled=true| B1
        P1 -->|false| LEG
    end
```

### 1.2 核心类总览

| 角色 | 类 | 说明 |
| --- | --- | --- |
| Source 入口（增量） | [`Db2SourceBuilder.Db2IncrementalSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L272-L285) | 继承 `JdbcIncrementalSource`，构造参数为配置工厂、反序列化器、`LsnFactory`、`Db2Dialect` |
| Source 入口（旧版） | [`Db2Source`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L32-L136) | 构建 Debezium `Db2Connector` + `DebeziumSourceFunction`；没有专属 Validator |
| 配置 | [`Db2SourceConfigFactory`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L33-L111) / [`Db2SourceConfig`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfig.java#L34-L98) | 生成 Debezium 属性、`Db2ConnectorConfig`；`snapshot.mode` 映射 |
| 方言 | [`Db2Dialect`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L53-L183) | 实现 `JdbcDataSourceDialect`：连接、表发现、切分器、FetchTask、当前 LSN |
| 快照切分 | [`Db2ChunkSplitter`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2ChunkSplitter.java#L39-L70) | 继承 `JdbcSourceChunkSplitter`，实现 DB2 的 `FETCH FIRST` 切分查询与行数估算 |
| 快照任务 | [`Db2ScanFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L60-L348) | 继承 `AbstractScanFetchTask`：JDBC 快照 + 有界回填 |
| 流式任务 | [`Db2StreamFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2StreamFetchTask.java#L47-L177) | 包装（Flink CDC 拷贝的）Debezium `Db2StreamingChangeEventSource` |
| 流式核心 | [`Db2StreamingChangeEventSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L60-L502) | 从 Debezium 1.9.8.Final 拷贝，新增 `afterHandleLsn` 钩子（用于有界回填终止） |
| 连接 | [`Db2Connection`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L40-L604) | 从 Debezium 1.9.8.Final 拷贝：最大 LSN、变更表查询、schema 读取 |
| 位点上下文 | `io.debezium.connector.db2.Db2OffsetContext`（来自 Debezium jar，未拷贝） | offset map 与 `Loader`；DB2 未像 SQL Server 那样打补丁 |
| 位点 | [`LsnOffset`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnOffset.java#L29-L95) / [`LsnFactory`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L29-L69) | `change_lsn` + `commit_lsn` + `event_serial_no`；**不支持**时间戳映射 |
| FetchTask 上下文 | [`Db2SourceFetchTaskContext`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L70-L317) | 双连接（数据/元数据）、`Db2DatabaseSchema`、队列与 dispatcher |
| Schema 变更钩子 | [`Db2SchemaChangeEventHandler`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/handler/Db2SchemaChangeEventHandler.java#L35-L47) | 从 SchemaChangeEvent 的 source struct 提取 `change_lsn`、`commit_lsn` |
| 工具 | [`Db2Utils`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L56-L400) / [`Db2ConnectionUtils`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2ConnectionUtils.java#L37-L83) / [`Db2TypeUtils`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2TypeUtils.java#L28-L83) / [`Db2Schema`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Schema.java#L36-L80) | 切分/快照 SQL、表发现、chunk key 类型映射、schema 缓存 |
| SQL 表工厂 | [`Db2TableSourceFactory`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L58-L299) / [`Db2TableSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSource.java#L53-L345) | SPI 标识 `db2-cdc`，增量/legacy 二选一 |
| 可读元数据 | [`Db2ReadableMetaData`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2ReadableMetaData.java#L32-L124) | `table_name` / `schema_name` / `database_name` / `op_ts` |
| 池化连接工厂 | [`Db2PooledDataSourceFactory`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2PooledDataSourceFactory.java#L24-L35) | JDBC URL 模板 `jdbc:db2://%s:%s/%s`（类注释误写为 SQL Server） |

---

## 2. Source Connector 架构

### 2.1 入口类：legacy Db2Source 与 Db2SourceBuilder

**旧版 `Db2Source`** 把 Builder 参数拼成 Debezium 属性，返回 `DebeziumSourceFunction`（[Db2Source.java:56-88](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L56-L88)）：

| 属性 | 值 | 行号 |
| --- | --- | --- |
| `connector.class` | `io.debezium.connector.db2.Db2Connector` | [L58](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L58) |
| `database.hostname` / `database.port` | 默认端口 `50000` | [L46](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L46)、[L59-60](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L59-L60) |
| `database.user` / `database.password` / `database.dbname` | 必填，`checkNotNull` | [L61-63](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L61-L63) |
| `database.server.name` | 硬编码 `db2_cdc_source` | [L33](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L33)、[L64](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L64) |
| `database.history.skip.unparseable.ddl` | `true` | [L65](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L65) |
| `table.include.list` | `tableList` 逗号拼接（`schema.table`） | [L67-69](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L67-L69) |
| `dbzProperties` | `putAll` 覆盖上面的默认值 | [L70-72](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L70-L72) |
| `snapshot.mode` | `INITIAL` → `initial`；`LATEST_OFFSET` → `schema_only`；其余抛 `UnsupportedOperationException` | [L73-84](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L73-L84) |

`DebeziumSourceFunction` 在启动时会把 `database.history` 覆盖为 Flink 状态化的 `FlinkDatabaseSchemaHistory`（不兼容旧状态时回退 `FlinkDatabaseHistory`，[DebeziumSourceFunction.java:388-396](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-debezium/src/main/java/org/apache/flink/cdc/debezium/DebeziumSourceFunction.java#L388-L396)、[L572-588](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-debezium/src/main/java/org/apache/flink/cdc/debezium/DebeziumSourceFunction.java#L572-L588)），因此 legacy 路径不依赖 Kafka 历史 topic。与 SQL Server 不同，legacy DB2 只传 `Validator.getDefaultValidator()`（[Db2Source.java:86-87](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L86-L87)），启动时不校验 DB2 版本、ASNCDC 是否配置、表是否已加入 CDC。

**新版 `Db2SourceBuilder`** 的 `build()` 顺序为：`new LsnFactory()` → `new Db2Dialect(configFactory.create(0))` → `new Db2IncrementalSource<>(configFactory, checkNotNull(deserializer), offsetFactory, dialect)`（[Db2SourceBuilder.java:264-269](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L264-L269)）。`Db2IncrementalSource` 只做构造透传并提供静态 `builder()`（[L272-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L272-L285)）；DataStream 侧没有自定义 Reader/RecordEmitter，全部复用 base。

Builder 中与 DB2 语义相关的选项：

| Builder 方法 | 作用 | 行号 |
| --- | --- | --- |
| `databaseList(...)` | 监控的数据库名；Debezium `database.dbname` 只取第一个 | [L67-70](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L67-L70) |
| `tableList(...)` | `schema.table` 形式表规则（正则） | [L77-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L77-L80) |
| `serverTimeZone(...)` | 影响 `TIMESTAMP` 转 `STRING` 时的时区解释 | [L99-102](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L99-L102) |
| `startupOptions(...)` | 仅 `initial` / `latest-offset`（`StartupMode.INITIAL` / `LATEST_OFFSET`），其余在配置工厂 `create` 时抛异常 | [L174-177](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L174-L177) |
| `chunkKeyColumn(...)` | 快照 chunk key 列（默认主键首列） | [L183-186](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L183-L186) |
| `debeziumProperties(...)` | 透传 Debezium 属性（最终覆盖工厂默认） | [L189-192](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L189-L192) |
| `closeIdleReaders(...)` | 快照结束后关闭空闲 reader（依赖 FLIP-147） | [L214-217](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L214-L217) |
| `skipSnapshotBackfill(...)` | 跳过快照回填（降级 at-least-once） | [L230-233](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L230-L233) |
| `assignUnboundedChunkFirst(...)` | 快照阶段优先分配无界（尾）chunk | [L239-242](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L239-L242) |
| `scanRateLimitRecordsPerSecond(...)` | Flink 2.x 限速（FLINK-39386） | [L244-247](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L244-L247) |
| `releaseSnapshotMetadataEnabled(...)` | 流阶段释放快照元数据（FLINK-40697） | [L253-257](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L253-L257) |

> Builder **没有** `scanNewlyAddedTableEnabled(...)` 方法，`Db2SourceConfig` 构造时把该开关硬编码为 `false`（[Db2SourceConfig.java:88](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfig.java#L88)），即增量快照路径不支持「动态发现新增表」。

### 2.2 配置：Db2SourceConfigFactory 与 Db2SourceConfig

`Db2SourceConfigFactory.create(int subtask)`（[Db2SourceConfigFactory.java:38-110](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L38-L110)）先校验 `closeIdleReaders` 对 Flink 版本/checkpoint 配置的要求（`checkSupportCheckpointsAfterTasksFinished`，[L40](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L40)、[EnvironmentUtils.java:37-43](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/utils/EnvironmentUtils.java#L37-L43)），然后生成 Debezium 属性：

| 属性 | 值 | 行号 |
| --- | --- | --- |
| `connector.class` | `io.debezium.connector.db2.Db2Connector` | [L42](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L42) |
| `database.history` | `EmbeddedFlinkDatabaseHistory`（base 提供的状态化历史） | [L45-46](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L45-L46) |
| `database.history.instance.name` | `UUID.randomUUID() + "_" + subtask`（每个 subtask 独立实例名） | [L47](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L47) |
| `database.server.name` | 硬编码 `Db2_transaction_log_source`（注意首字母大写 `Db2`；注释仍写 SQL Server） | [L35](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L35)、[L55](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L55) |
| `database.hostname` / `database.user` / `database.password` / `database.port` | 必填，端口默认来自父类字段（表工厂/Builer 传入） | [L56-59](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L56-L59) |
| `database.history.skip.unparseable.ddl` | `true` | [L60](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L60) |
| `database.dbname` | `databaseList.get(0)`（只支持单库） | [L61](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L61) |
| `table.include.list` | `tableList` 逗号拼接（非空时设置） | [L63-65](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L63-L65) |
| `snapshot.mode` | `INITIAL` → `initial`；`LATEST_OFFSET` → `schema_only`；默认分支抛 `UnsupportedOperationException` | [L67-76](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L67-L76) |
| `dbzProperties` | `putAll` 在 `snapshot.mode` 之后执行，因此 `debezium.snapshot.mode` 会**覆盖** `scan.startup.mode` 的映射（与官方文档提醒一致，[db2-cdc.md:352](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L352)） | [L78-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L78-L80) |

驱动类固定为 `com.ibm.db2.jcc.DB2Driver`（[L36](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L36)），最终 `Configuration.from(props)` 交给 `Db2SourceConfig`。

`Db2SourceConfig` 继承 `JdbcSourceConfig`（[Db2SourceConfig.java:34-98](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfig.java#L34-L98)）：

- 构造时 `schemaList` 传 `null`（[L66](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfig.java#L66)），`isScanNewlyAddedTableEnabled` 传 `false`（[L88](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfig.java#L88)）；
- `getDbzConnectorConfig()` 返回 `new Db2ConnectorConfig(getDbzConfiguration())`（[L94-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfig.java#L94-L97)），`Db2ConnectorConfig` 默认端口 `50000`（Debezium 1.9.8）；
- 父类 `JdbcSourceConfig` 会校验 `scan.newly-added-table.enabled` 与 `scan.incremental.snapshot.metadata.release.enabled` 不能同时为真（[JdbcSourceConfig.java:96-101](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/config/JdbcSourceConfig.java#L96-L101)）；DB2 由于新增表开关恒为 `false`，该组合不会冲突。

### 2.3 Db2Dialect

[`Db2Dialect`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L53-L183) 实现 `JdbcDataSourceDialect`：

| 方法 | 行为 | 行号 |
| --- | --- | --- |
| `getName()` | 返回 `"Db2"` | [L64-67](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L64-L67) |
| `displayCurrentOffset()` | 打开一条连接调用 `Db2Utils.currentLsn` → `connection.getMaxLsn()`，返回 `LsnOffset(maxLsn, maxLsn, null)`；异常包装为 `FlinkRuntimeException("Read the redoLog offset error")`（文案沿用 SQL Server） | [L69-76](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L69-L76)、[Db2Utils.java:178-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L178-L185) |
| `isDataCollectionIdCaseSensitive()` | 固定返回 `true`（[IncrementalSource.java:155](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L155) 把该值交给 `HybridSplitAssigner`） | [L78-81](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L78-L81) |
| `openJdbcConnection()` | `Db2ConnectionUtils.createDb2Connection(dbzConnectorConfig)`：用 `connectorConfig.getJdbcConfig()` 适配后 `new Db2Connection(JdbcConfiguration.adapt(...))` | [L83-86](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L83-L86)、[Db2ConnectionUtils.java:41-45](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2ConnectionUtils.java#L41-L45) |
| `createChunkSplitter()` | `new Db2ChunkSplitter(sourceConfig, this, state)` | [L88-98](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L88-L98) |
| `getPooledDataSourceFactory()` | `Db2PooledDataSourceFactory`，URL `jdbc:db2://%s:%s/%s`（`databaseList.get(0)`） | [L100-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L100-L103)、[Db2PooledDataSourceFactory.java:26-34](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2PooledDataSourceFactory.java#L26-L34) |
| `discoverDataCollections()` | `Db2ConnectionUtils.listTables`：查询 `SELECT TABSCHEMA, TABNAME FROM SYSCAT.TABLES WHERE TYPE = 'T'`，用 `Db2Connection.getRealDatabaseName()` 作为 catalog 构造 `TableId`，再按 `tableFilters.dataCollectionFilter().isIncluded` 过滤；SQL 异常被 catch 只打 warn（返回已收集结果） | [L105-114](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L105-L114)、[Db2ConnectionUtils.java:47-82](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2ConnectionUtils.java#L47-L82) |
| `discoverDataCollectionSchemas()` | 对发现的每个表调用 `queryTableSchema` 收集 `TableChange` | [L116-132](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L116-L132) |
| `queryTableSchema()` | 懒初始化 `Db2Schema`（`transient` 字段，每 subtask 一份缓存），`Db2Schema.getTableSchema` 先查 `ConcurrentHashMap` 缓存，未命中时 `Db2Connection.readSchema(tables, null, tableId.schema(), tableFilters, null, false)` 读表结构并包成 `TableChange(CREATE, table)` | [L134-143](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L134-L143)、[Db2Schema.java:44-79](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Schema.java#L44-L79) |
| `createFetchTask()` | `SnapshotSplit` → `Db2ScanFetchTask`；否则 `Db2StreamFetchTask` | [L145-152](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L145-L152) |
| `createFetchTaskContext()` | **打开两条 `Db2Connection`**（数据连接 + 元数据连接）构造 `Db2SourceFetchTaskContext` | [L159-167](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L159-L167) |
| `isIncludeDataCollection()` | 首次调用时缓存 `sourceConfig.getTableFilters().dataCollectionFilter()`，再 `isIncluded(tableId)` | [L175-182](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L175-L182) |

### 2.4 Db2SourceFetchTaskContext

[`Db2SourceFetchTaskContext.configure(SourceSplitBase)`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L101-L160) 是每个 split 读取前的初始化入口（每次 `Fetcher.submitTask` 都会调用）：

1. `topicSelector = Db2TopicSelector.defaultSelector(connectorConfig)`；
2. `EmbeddedFlinkDatabaseHistory.registerHistory(instanceName, sourceSplitBase.getTableSchemas().values())`：把 split 携带的表结构注册到静态 `TABLE_SCHEMAS`，供 Debezium 的 `Db2DatabaseSchema` 恢复（`database.history.instance.name` 来自配置，[L106-110](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L106-L110)、[EmbeddedFlinkDatabaseHistory.java:148-150](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java#L148-L150)）；
3. `databaseSchema = Db2Utils.createDb2DatabaseSchema(connectorConfig, connection)`（[Db2Utils.java:230-237](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L230-L237)）；
4. `offsetContext = loadStartingOffsetState(new Loader(connectorConfig), sourceSplitBase)`：快照 split 用 `LsnOffset.INITIAL_OFFSET`，流 split 用 `streamSplit.getStartingOffset()`，然后 `Db2OffsetContext.Loader.load(offset.getOffset())`（[L162-171](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L162-L171)）——见 5.3 的 `event_serial_no` 类型问题；
5. `partition = new Db2Partition(serverName)`（`serverName = connectorConfig.getLogicalName()`，即 `Db2_transaction_log_source`）；
6. `schema.initializeStorage(); schema.recover(partition, offsetContext)`（[L173-176](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L173-L176)）；
7. `taskContext = new Db2TaskContext(connectorConfig, databaseSchema)`；
8. 建队列：快照 split 的 `maxQueueSize = splitSize`，流 split 用 `connectorConfig.getMaxQueueSize()`；**不启用** `.buffering()`（注释说明用 signal event 代替，[L122-136](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L122-L136)）；
9. `JdbcSourceEventDispatcher`：传入 `connectorConfig`、`topicSelector`、`databaseSchema`、`queue`、表过滤、`DataChangeEvent::new`、`metadataProvider`、`schemaNameAdjuster`、**`new Db2SchemaChangeEventHandler()`**（[L137-147](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L137-L147)）；
10. `snapshotReceiver = dispatcher.getSnapshotChangeEventReceiver()`、snapshot/streaming metrics、`ErrorHandler(Db2Connector.class, connectorConfig, queue)`（[L149-159](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L149-L159)）。

其余接口：

| 方法 | 行为 | 行号 |
| --- | --- | --- |
| `getStreamOffset(record)` | `Db2Utils.getLsn(record)` → `getLsnPosition(record.sourceOffset())`：把 `sourceOffset` 的所有值 `toString()` 后解析 `change_lsn`/`commit_lsn`/`event_serial_no` 成 `LsnOffset` | [L188-191](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L188-L191)、[Db2Utils.java:158-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L158-L175) |
| `getSplitType(table)` | `Db2Utils.getSplitColumn(table, chunkKeyColumn)`（**要求主键，且 chunkKeyColumn 必须属于主键**，见 3.2.1）→ `Db2Utils.getSplitType(splitColumn)`（单列 `RowType`） | [L198-202](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L198-L202)、[Db2Utils.java:122-156](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L122-L156) |
| `close()` | 先 `metaDataConnection.commit()`、`connection.commit()` 再分别 close（结束 DB2 读事务，避免 CDC 表被读锁占用） | [L259-265](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L259-L265) |
| `Db2EventMetadataProvider` | 事件时间取 `source.timestamp`；事件位置为 `{commit_lsn, change_lsn}`；事务 ID 取 `commit_lsn`（[L273-316](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L273-L316)，从 Debezium 拷贝以便访问） | — |

---

## 3. 快照读取与 CDC 流式读取

### 3.1 DB2 SQL Replication（ASNCDC）机制速览

Debezium 的 DB2 连接器基于 **IBM DB2 SQL Replication（ASNCDC）的 Capture 程序**，而不是数据库原生日志 API：

- 需要先把源表注册进复制：`CALL ASNCDC.ADDTABLE('DB2INST1', 'CUSTOMERS')`，再 `VALUES ASNCDC.ASNCDCSERVICES('reinit','asncdc')` 重初始化服务（见测试 DDL [customers.sql:46-50](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/resources/db2_server/customers.sql#L46-L50)、[inventory.sql:36-40](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/resources/db2_server/inventory.sql#L36-L40)）；移除表用 `CALL ASNCDC.REMOVETABLE(...)` + `ASNCDCSERVICES('reinit','asncdc')`（[Db2TestBase.java:145-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/java/org/apache/flink/cdc/connectors/db2/Db2TestBase.java#L145-L154)）。
- Capture 程序把源表的 `INSERT/UPDATE/DELETE` 异步写入**变更表（change table）**，命名规则 `ASNCDC.<SOURCE_OWNER>_<SOURCE_TABLE>`（`Db2Connection.cdcNameForTable` 把 `schema + '_' + table` 做 `quoteNameIfNecessary`，[Db2Connection.java:283-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L283-L285)）。
- 注册元数据表 `ASNCDC.IBMSNAP_REGISTER` 关键列：`SOURCE_OWNER`、`SOURCE_TABLE`、`CD_OWNER`、`CD_TABLE`、`CD_NEW_SYNCHPOINT`、`CD_OLD_SYNCHPOINT`（[Db2Connection.java:75-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L75-L78)）。
- 变更表行的关键列：`IBMSNAP_OPERATION`（`I/D/U`）、`IBMSNAP_COMMITSEQ`（事务提交 LSN）、`IBMSNAP_INTENTSEQ`（事务内序号）；查询时用 `LEAD/LAG` 把 UPDATE 拆成相邻的一对（见 3.6 的 `GET_ALL_CHANGES_FOR_TABLE`）。
- 当前最大 LSN：`GET_MAX_LSN` 取 `ASNCDC.IBMSNAP_REGISTER` 中 `CD_NEW_SYNCHPOINT` 与 `SYNCHPOINT` 并集的最大值（[Db2Connection.java:50-55](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L50-L55)）。
- **BOOLEAN 限制**：DB2 SQL Replication 不支持 `BOOLEAN` 列，含 BOOLEAN 列的表只能快照、无法做流式 CDC（官方文档 [db2-cdc.md:93-96](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L93-L96)；测试中 `BOOLEAN_C` 列被注释掉并引用 DBZ-2587，[Db2ConnectorITCase.java:217-219](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/java/org/apache/flink/cdc/connectors/db2/table/Db2ConnectorITCase.java#L217-L219)）。

测试容器 `Db2TestBase` 基于 `icr.io/db2_community/db2:11.5.9.0` 构建自定义镜像（测试资源 `db2_server/Dockerfile`、`asncdc.c`、`asncdc_UDF.sql`、`dbsetup.sh` 等），启动时编译并注册 ASNCDC UDF，并等待容器日志出现 `The asncdc program enable finished`（[Db2TestBase.java:63-105](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/java/org/apache/flink/cdc/connectors/db2/Db2TestBase.java#L63-L105)）。

### 3.2 Db2ChunkSplitter 与切分 SQL

[`Db2ChunkSplitter`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2ChunkSplitter.java#L39-L70) 只覆写 base `JdbcSourceChunkSplitter` 的三个钩子：

| 钩子 | 实现 | 行号 |
| --- | --- | --- |
| `fromDbzColumn(Column)` | `Db2TypeUtils.fromDbzColumn`（chunk key 列的 Flink 类型） | [L48-51](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2ChunkSplitter.java#L48-L51) |
| `queryNextChunkMax(...)` | `Db2Utils.queryNextChunkMax` | [L53-63](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2ChunkSplitter.java#L53-L63) |
| `queryApproximateRowCnt(...)` | `Db2Utils.queryApproximateRowCnt` | [L65-69](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2ChunkSplitter.java#L65-L69) |

#### 3.2.1 行数估算、切分 SQL 与不均匀切分

**行数估算**（`SYSCAT.TABLES.CARD`，[Db2Utils.java:62-83](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L62-L83)）：

```sql
SELECT CARD FROM SYSCAT.TABLES WHERE TABSCHEMA='<schema>' and TABNAME='<table>';
```

**不均匀切分**的下一块上界（[Db2Utils.java:89-120](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L89-L120)）：

```sql
SELECT MAX("col") FROM (
  SELECT "col" FROM "SCHEMA"."TABLE" WHERE "col" >= ? ORDER BY "col" ASC FETCH FIRST ? ROWS ONLY
) AS T
```

（代码里占位符写成 `FETCH FIRST %S ROWS ONLY`——大写 `%S` 对整数参数没有影响，会被 `String.format` 转成同样的数字串。）

**切分流程**（base，[JdbcSourceChunkSplitter.java:107-140](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L107-L140)）：

1. `analyzeTable`：`dialect.queryTableSchema` 得到 `Table` → `getSplitColumn(table, chunkKeyColumn)` → `getSplitType`（`Db2ChunkSplitter.fromDbzColumn`）→ `queryMinMax`（base 公共 `SELECT MIN(col), MAX(col) FROM ...`）→ `queryApproximateRowCnt`（[L359-371](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L359-L371)）。
2. 空表或 `min == max`：直接生成 `ChunkRange.all()` 单 chunk（[L334-342](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L334-L342)）。
3. 均匀切分：`isEvenlySplitColumn` 为真且分布因子 `(MAX-MIN+1)/rowCount` 落在 `[lower-bound, upper-bound]` 时，`dynamicChunkSize = max((int)(factor * chunkSize), 1)`，按数值步长生成长度为 `dynamicChunkSize` 的区间，最后一段无界（[L413-482](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L413-L482)）。
4. 否则退化为不均匀切分：每次用 `queryNextChunkMax` 取「从 `previousChunkEnd` 起前 `chunkSize` 行的最大值」作为 `chunkEnd`，`chunkStart` 为上一次的 `chunkEnd`；`chunkEnd >= max` 时最后一块无界（[L485-537](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L485-L537)）。

**不均匀切分的边界语义（peek-ahead）**：`WHERE col >= lower ORDER BY col FETCH FIRST n ROWS ONLY` 取的是包含 `lower` 在内的 n 行，其最大值作为「不包含的上界」。例如 `chunkSize=5`、id 连续 1..10：

- 第 1 次：`col >= min(1)` 的前 5 行 {1,2,3,4,5} → `chunkEnd=5` → 区间 `[null, 5)` → 扫描条件 `id < 5` → 实际 4 行（1..4）；
- 第 2 次：`col >= 5` 的前 5 行 {5,6,7,8,9} → `chunkEnd=9` → 区间 `[5, 9)` → 4 行（5..8）；
- 第 3 次：`col >= 9` 的前 5 行 {9,10} → 最大值 10 >= max → 尾块 `[9, +∞)` → `id >= 9` → 2 行（9,10）。

即每个有界块实际行数约为 `chunkSize - 1`，第 n 行的值被当作开区间上界留在下一块，块与块之间不重不漏（扫描 SQL 的边界见 3.2.2）。

**chunk key 列选择的两套规则（重要）**：

- **切分器侧**：继承 base `JdbcSourceChunkSplitter.getSplitColumn` → `JdbcChunkUtils.getSplitColumn(table, chunkKeyColumn)`（[JdbcSourceChunkSplitter.java:260-262](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L260-L262)、[JdbcChunkUtils.java:110-138](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/utils/JdbcChunkUtils.java#L110-L138)）：未配置时取主键首列；配置了 `chunk.key-column` 时**允许任意列**（FLINK-37347 文档改动即针对此），无主键且未配置时抛 `ValidationException`。
- **读取器侧**：`Db2SourceFetchTaskContext.getSplitType(table)` 走的是 **`Db2Utils.getSplitColumn`**（[Db2Utils.java:122-150](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L122-L150)）：表无主键直接抛 `ValidationException("Incremental snapshot for tables requires primary key...")`；配置了 `chunkKeyColumn` 时要求它**必须是主键列**，否则抛 `ValidationException("Chunk key column '%s' doesn't exist in the primary key ...")`。

两处规则不一致（与 SQL Server 连接器完全相同的问题，见 [flink-cdc-sqlserver-cdc.md](/posts/flink-cdc/flink-cdc-sqlserver/) §4.4/§8）：切分器可以切出「无主键表 / 非主键 chunk key」的 split，但只要这些表在快照窗口内有 DML 进入回填合并，或进入 `shouldEmit` 的 split key 优化分支，`getSplitKey → getSplitType → Db2Utils.getSplitColumn` 就会抛 `ValidationException`。官方 SQL 文档声称 3.4.0 起 DB2 支持无主键表（需配置 `scan.incremental.snapshot.chunk.key-column`，[db2-cdc.md:451-460](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L451-L460)），并给出非主键 chunk key 的数据不一致 Warning（[db2-cdc.md:462-485](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L462-L485)）；按源码静态推导，这一能力只在「不触发回填合并与 split key 过滤」的路径（无快照窗口 DML、`backfill.skip=true` 或已进入纯流阶段）才可能工作。测试未覆盖无主键表：`Db2SourceITCase`/`Db2ConnectorITCase` 只用了带主键的 `customers`、`products`、`full_types`。

**chunk key 类型**：`Db2Utils.getSplitType` 用 `Db2TypeUtils.fromDbzColumn(splitColumn)` 生成单列 `RowType`（[Db2Utils.java:152-156](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L152-L156)）。`Db2TypeUtils` 不支持的类型（如 `TIME`）作为 chunk key 会在 `convertFromColumn` 抛 `UnsupportedOperationException`（见 6.2）。

#### 3.2.2 快照扫描 SQL 与边界语义

快照扫描由 `Db2Utils.buildSplitScanQuery` → `buildSplitQuery(..., limit=-1, isScanningData=true)` 生成（[Db2Utils.java:188-191](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L188-L191)、[L253-304](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L253-L304)），SQL 形如 `SELECT * FROM "SCHEMA"."TABLE" WHERE <condition>`（`limit=-1` 不追加 `FETCH FIRST`，[L327-346](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L327-L346)）；参数绑定在 `readTableSplitDataStatement`（[L194-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L194-L228)）。DB2 的 split key 恒为单列（`getSplitColumn` 只返回一列），四种分支等价区间如下：

| split 位置 | 条件（chunk key 记作 `k`） | `readTableSplitDataStatement` 绑定参数 | 等价区间 |
| --- | --- | --- | --- |
| 唯一 split（first && last） | 无 WHERE | 无 | `(-∞, +∞)` |
| 首 split | `k <= ? AND NOT (k = ?)` | `[splitEnd, splitEnd]` | `(-∞, splitEnd)` |
| 中间 split | `k >= ? AND NOT (k = ?) AND k <= ?` | `[splitStart, splitEnd, splitEnd]` | `[splitStart, splitEnd)` |
| 尾 split | `k >= ?` | `[splitStart]` | `[splitStart, +∞)` |

与 3.2.1 的切分区间 `[start, end)` 完全一致：`NOT (k = ?)` 只是用来表达 `< splitEnd`（沿用 SQL Server 拷贝过来的写法，对单列 split key 无歧义）。

其他细节：

- 表名/列名用 `Db2Utils.quote` 统一加双引号并转义 `"`（[L359-365](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L359-L365)）；由于 DB2 默认把未加引号的标识符折叠为大写，这要求 Debezium 读出的 `TableId` 与实际大小写一致（DB2 的 `SYSCAT` 中通常为大写）。
- `initStatement` 会把连接设为 `setAutoCommit(false)` 并设置 `fetchSize`（[L306-313](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L306-L313)）。
- `buildSelectWithBoundaryRowLimits`（`isScanningData=false` 分支）存在拼接缺空格的问题（`ORDER BY` 后直接跟 `FETCH FIRST`，[L395-397](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L395-L397)），但当前唯一调用方 `buildSplitScanQuery` 固定传 `isScanningData=true`，属于死代码。

### 3.3 Db2ScanFetchTask 与快照读取

[`Db2ScanFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L60-L348) 继承 base `AbstractScanFetchTask`，LOW/HIGH 水位与回填触发由 base 的 `execute` 模板完成（见第 4 节），DB2 侧只提供两段实现：

**1）`executeDataSnapshot`**（[L66-92](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L66-L92)）：构造 `Db2SnapshotSplitReadTask` 并执行；结果不是 `completed/skipped` 时抛 `IllegalStateException("Read snapshot for Db2 split %s fail")`。

`Db2SnapshotSplitReadTask` 继承 Debezium `AbstractSnapshotChangeEventSource<Db2Partition, Db2OffsetContext>`（[L142-330](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L142-L330)）：

- `getSnapshottingTask` 返回 `SnapshottingTask(false, true)`（不做 schema 快照、只做数据快照，[L220-224](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L220-L224)）；
- `doExecute` 直接调用 `createDataEvents(ctx, snapshotSplit.getTableId())`，完成后返回 `SnapshotResult.completed(ctx.offset)`（[L205-218](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L205-L218)）；
- `createDataEventsForTable`（[L240-309](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L240-L309)）：
  - 用 `buildSplitScanQuery` 生成扫描 SQL 并打 INFO 日志；
  - `readTableSplitDataStatement(jdbcConnection, sql, isFirst, isLast, splitStart, splitEnd, pkCount, connectorConfig.getQueryFetchSize())` 创建 `PreparedStatement`；
  - `ColumnUtils.toArray(rs, table)` + 逐行 `jdbcConnection.rowToArray(table, databaseSchema, rs, columnArray)` 做 Debezium 值转换；
  - 每行 `dispatcher.dispatchSnapshotEvent(partition, tableId, new SnapshotChangeRecordEmitter(...), snapshotReceiver)`；
  - 每 10s 打一次进度日志并回调 `snapshotProgressListener.rowsScanned`（[L148](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L148)、[L278-294](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L278-L294)）；
  - 读完调用 `snapshotReceiver.completeSnapshot()`（[L231-237](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L231-L237)）。
- 快照记录的 `offsetContext` 来自 split 配置阶段加载的 `INITIAL_OFFSET`（`LsnOffset(Lsn([0x80]))` → map 只有 `change_lsn="80"`），`Db2OffsetContext.getOffset()` 在 `sourceInfo.isSnapshot()` 为真时输出 `{snapshot=true, snapshot_completed, commit_lsn="NULL"}`；这些记录只走快照分支，不推进 flink 状态里的流位点。

**2）`executeBackfillTask`**（[L95-109](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L95-L109)）：从 `backfillStreamSplit.getStartingOffset()`（即 LOW）用 `Db2OffsetContext.Loader` 加载 `Db2OffsetContext`，再执行 `StreamSplitReadTask`（与主变更流同一个类，但带结束位点）：

```java
// Db2ScanFetchTask.java:111-139（节选）
Configuration dezConf =
        context.getDbzConnectorConfig()
                .getConfig()
                .edit()
                // table.include.list is schema.table format
                .with("table.include.list",
                        new TableId(null, snapshotSplit.getTableId().schema(), snapshotSplit.getTableId().table()))
                // Disable heartbeat event in snapshot split fetcher
                .with(Heartbeat.HEARTBEAT_INTERVAL, 0)
                .build();
return new StreamSplitReadTask(
        new Db2ConnectorConfig(dezConf),
        context.getConnection(),
        context.getMetaDataConnection(),
        context.getEventDispatcher(),
        context.getWaterMarkDispatcher(),
        context.getErrorHandler(),
        context.getDatabaseSchema(),
        backfillBinlogSplit);
```

- 回填只抓**当前 split 的表**（`table.include.list` 改成单个 `schema.table`，避免多表并行快照时混入其他表事件、找不到 schema）；关闭 heartbeat（[L111-139](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L111-L139)）。
- 回填用 `new Db2SnapshotSplitChangeEventSourceContext()`：一个 `taskRunning` 标志位，供 `afterHandleLsn` 调 `finished()` 结束循环（[L336-347](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L336-L347)）。
- 若 LOW 与 HIGH 的 `commit_lsn` 相同（`endingOffset.isAfter(startingOffset)` 为假），base 直接派发 END 不走回填（[AbstractScanFetchTask.java:96-113](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L96-L113)）。

### 3.4 Db2StreamFetchTask 与有界读取

[`Db2StreamFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2StreamFetchTask.java#L47-L177)：

```java
// Db2StreamFetchTask.java:56-77（节选）
public void execute(Context context) throws Exception {
    Db2SourceFetchTaskContext sourceFetchContext = (Db2SourceFetchTaskContext) context;
    sourceFetchContext.getOffsetContext().preSnapshotCompletion();
    taskRunning = true;
    StreamSplitReadTask streamSplitReadTask = new StreamSplitReadTask(...);
    RedoLogSplitChangeEventSourceContext changeEventSourceContext =
            new RedoLogSplitChangeEventSourceContext();
    streamSplitReadTask.execute(changeEventSourceContext, sourceFetchContext.getPartition(),
            sourceFetchContext.getOffsetContext());
}
```

- `preSnapshotCompletion()` 把 `offsetContext.snapshotCompleted` 置 `true`（Debezium 原版 `Db2OffsetContext`，见 5.3）→ 主变更流首个迭代 `shouldIncreaseFromLsn = true` → `fromLsn = incrementLsn(commitLsn)`，避免重读恰好等于起点的事务（5.2、3.5）。
- `StreamSplitReadTask extends Db2StreamingChangeEventSource`（拷贝版，[L98-168](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2StreamFetchTask.java#L98-L168)），只重写 `execute`（保存 `context` 供 `finished()` 使用）和 `afterHandleLsn`：

```java
// Db2StreamFetchTask.java:128-157（节选）
@Override
public void afterHandleLsn(Db2Partition partition, Lsn toLsn) {
    // check do we need to stop for fetch redo logs for snapshot split.
    if (isBoundedRead()) {
        LsnOffset currentLsnOffset = new LsnOffset(null, toLsn, null);
        Offset endingOffset = lsnSplit.getEndingOffset();
        if (currentLsnOffset.isAtOrAfter(endingOffset)) {
            // send streaming end event
            watermarkDispatcher.dispatchWatermarkEvent(
                    partition.getSourcePartition(), lsnSplit, currentLsnOffset, WatermarkKind.END);
            // tell fetcher the streaming task finished
            ((Db2ScanFetchTask.Db2SnapshotSplitChangeEventSourceContext) context).finished();
        }
    }
}

private boolean isBoundedRead() {
    return !NO_STOPPING_OFFSET.equals(lsnSplit.getEndingOffset());
}
```

- **有界（回填）读取的终止条件**：`Db2StreamingChangeEventSource` 每一批 CDC 事件处理完后回调 `afterHandleLsn(partition, currentMaxLsn)`（调用点 [Db2StreamingChangeEventSource.java:345-349](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L345-L349)）。`LsnOffset.compareTo` 只比较 `commit_lsn`（5.1），所以 `toLsn >= HIGH` 时派发 `END` 并 `finished()`。因为结束判定发生在**本批事件派发之后**，`IBMSNAP_COMMITSEQ == HIGH` 的事件也会被包含在回填里（见 4.4、4.8）。
- 主 StreamSplit 的 `endingOffset` 是 `NO_STOPPING_OFFSET` → `isBoundedRead()` 恒为 `false`，`afterHandleLsn` 什么都不做；循环靠外部 `context.isRunning()`（`close()` 置 `taskRunning=false`）退出。`afterHandleLsn` 里把 `context` 强转为 `Db2SnapshotSplitChangeEventSourceContext` 只在有界回填路径执行，这条路径只由 `Db2ScanFetchTask` 创建，类型安全。
- DB2 不支持 `snapshot`（`StartupMode.SNAPSHOT`）启动模式，因此不存在「主变更流被 `stoppingOffset=max(HIGH)` 截断」的场景（见 5.2）。

### 3.5 Db2StreamingChangeEventSource（Debezium 1.9.8 拷贝与改动）

[`io.debezium.connector.db2.Db2StreamingChangeEventSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L60-L502) 从 Debezium 1.9.8.Final 拷贝到连接器同包名下（运行时覆盖依赖 jar 中的同名类）。与 jar 内原版对比，唯一的功能性新增是可重写的 `afterHandleLsn(Db2Partition, Lsn)`（[L499-501](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L499-L501)）以及每批事件处理完后的调用点（[L349](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L349)）。

`execute` 主循环（[L108-357](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L108-L357)）：

```mermaid
flowchart TD
    S["execute(context, partition, offsetContext)"] --> A{"connectorConfig.getSnapshotMode().shouldStream()"}
    A -- 否 --> A1["直接返回（日志: Streaming is not enabled）"]
    A -- 是 --> B["getCdcTablesToQuery():<br/>listOfChangeTables() 过滤/双 capture 实例处理/新表派发 CREATE"]
    B --> C["记录 lastProcessedPositionOnStart / lastProcessedEventSerialNoOnStart<br/>shouldIncreaseFromLsn = offsetContext.isSnapshotCompleted()"]
    C --> D["while (context.isRunning())"]
    D --> E["currentMaxLsn = dataConnection.getMaxLsn()<br/>不可用则 warn 暂停；与 lastProcessed.commitLsn 相等且 shouldIncrease 则暂停"]
    E --> F["fromLsn = shouldIncrease ? increment(commitLsn) : commitLsn<br/>shouldIncreaseFromLsn = true"]
    F --> G["schemaChangeCheckpoints 逐个 migrateTable()"]
    G --> H["listOfNewChangeTables(fromLsn, currentMaxLsn)<br/>（SQL 带 1=0，恒为空）"]
    H --> I["getChangesForTables(tables, fromLsn, currentMaxLsn)<br/>每表一个结果集，按最小 TxLogPosition 归并、过滤、派发"]
    I --> J["lastProcessedPosition = TxLogPosition(currentMaxLsn)<br/>dataConnection.rollback()<br/>afterHandleLsn(partition, currentMaxLsn)"]
    J --> D
    I -- SQLException --> K["processErrorFromChangeTableQuery()<br/>匹配不上则抛出 → errorHandler"]
```

逐段说明：

1. **`shouldStream` 检查**（[L114-117](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L114-L117)）：Debezium `Db2ConnectorConfig.SnapshotMode` 只有 `INITIAL`、`INITIAL_ONLY`、`SCHEMA_ONLY` 三个值（已用 `javap` 核对 jar），`INITIAL`/`SCHEMA_ONLY` 时 `shouldStream()=true`。Flink CDC 只映射出 `initial` 与 `schema_only`，因此恒为 `true`。
2. **拿到待查询的变更表**（`getCdcTablesToQuery`，[L391-465](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L391-L465)）：
   - `dataConnection.listOfChangeTables()` 返回 `ASNCDC.IBMSNAP_REGISTER` 里所有已注册表（3.6）；为空时 warn `No table has enabled CDC or security constraints prevents getting the list of change tables`；
   - 按 `connectorConfig.getTableFilters().dataCollectionFilter()` 过滤后按源 `TableId` 分组；都为空时 warn `NO_CAPTURED_DATA_COLLECTIONS_WARNING`；
   - 同一表有多个 capture 实例（schema 变更后新建）时：按 `startLsn` 比较，小的是 `currentTable`、大的是 `futureTable`；`currentTable.setStopLsn(futureTable.getStartLsn())`，两个都加入待查列表（`tables.add(futureTable)` 后再 `tables.add(currentTable)`，[L423-462](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L423-L462)）；
   - 对 schema 里还不认识的表（`schema.tableFor(sourceTableId) == null`）：`offsetContext.event(tableId, Instant.now())` 防 NPE，然后派发 `SchemaChangeEventType.CREATE`（表结构用 `dataConnection.getTableSchemaFromTable(currentTable)` 从源表读取，因为变更表拿不到 nullability）。
3. **起始去重状态**（[L126-137](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L126-L137)）：`lastProcessedPositionOnStart = offsetContext.getChangePosition()`（`commitLsn` + `inTxLsn`），`lastProcessedEventSerialNoOnStart = offsetContext.getEventSerialNo()`；`shouldIncreaseFromLsn = offsetContext.isSnapshotCompleted()`。
4. **每轮迭代**（[L138-352](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L138-L352)）：
   - `currentMaxLsn = dataConnection.getMaxLsn()`；不可用时 warn `No maximum LSN recorded in the database; please ensure that the DB2 Agent is running` 并 `metronome.pause()`（[L141-148](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L141-L148)）；
   - 无新变化：`currentMaxLsn.equals(lastProcessedPosition.getCommitLsn()) && shouldIncreaseFromLsn` → debug `No change in the database` 后暂停（[L150-155](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L150-L155)）；
   - `fromLsn`：只有 `commitLsn` 可用且 `shouldIncreaseFromLsn=true` 才 `incrementLsn`（= `Lsn.increment()`，BigInteger 加 1 的 16 字节 LSN，[Db2Connection.java:224-226](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L224-L226)），之后 `shouldIncreaseFromLsn` 恒为 `true`（[L157-163](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L157-L163)）。也就是说：**重启后的第一轮从已保存的 `commit_lsn` 闭区间重读**（依赖下面的位置/`event_serial_no` 跳过逻辑去重），只有紧接快照完成或主变更流首次启动时才从 `commit_lsn + 1` 开始；
   - `migrateTable`：`schemaChangeCheckpoints`（按 `stopLsn` 排序的优先队列）在每轮开头全部迁移（[L165-167](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L165-L167)、[L359-375](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L359-L375)）；
   - `listOfNewChangeTables`（[L168-177](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L168-L177)）：注意其 SQL 里带 `AND 1=0`（[Db2Connection.java:81-87](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L81-L87)），**恒返回空**——这是 Debezium 原版遗留的禁用逻辑，DB2 的 schema 变更完全依赖 `getCdcTablesToQuery` 的「双 capture 实例」机制；
   - `getChangesForTables(tables, fromLsn, currentMaxLsn, consumer)`（[L179-344](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L179-L344)）：
     - 每个变更表一个结果集（`ASNCDC.<capture>` 的 `IBMSNAP_COMMITSEQ >= ? AND <= ?`，按 `IBMSNAP_COMMITSEQ, IBMSNAP_INTENTSEQ` 排序，[Db2Connection.java:62-73](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L62-L73)），包装成 `ChangeTablePointer`（列偏移：`COL_OPERATION=1`、`COL_COMMIT_LSN=2`、`COL_ROW_LSN=3`、`COL_DATA=5`，[L63-66](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L63-L66)、[L476-496](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L476-L496)）；
     - 多路归并：每轮在所有未耗尽指针里选 `TxLogPosition` 最小者（[L196-211](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L196-L211)）；
     - 过滤规则（按顺序）：
       1. `changePosition` 或 `inTxLsn` 不可用 → error 日志 `Skipping change {} as its LSN is NULL which is not expected` 并跳过（[L213-223](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L213-L223)）；
       2. 位置 `< lastProcessedPositionOnStart` → 跳过（重启后重读到已处理位置之前的事件，[L226-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L226-L236)）；
       3. 位置 `== lastProcessedPositionOnStart` 且本轮事务计数 `eventSerialNoInInitialTx <= lastProcessedEventSerialNoOnStart` → 跳过（重启后同一事务内已处理的事件，[L239-254](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L239-L254)）；
       4. 表的 `stopLsn` 可用且 `stopLsn <= commitLsn` → 跳过（旧 capture 实例在 `futureTable.startLsn` 之后不再处理，[L255-273](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L255-L273)）；
       5. 队列非空且 `commitLsn >= 队首 stopLsn` → 先 `migrateTable` 再处理当前事件（[L275-289](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L275-L289)）；
     - UPDATE 配对：`operation == OP_UPDATE_BEFORE(3)` 时要求指针下一条必须是 `OP_UPDATE_AFTER(4)`，否则抛 `IllegalStateException("The update before event at ... was not followed by after event...")`；`dataNext` 取 after 行，`eventCount=2`（[L301-319](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L301-L319)）。操作码映射（来自 `GET_ALL_CHANGES_FOR_TABLE` 的 `LEAD/LAG` 计算，[Db2Connection.java:62-73](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L62-L73)）：

| 变更表中相邻行（同 `IBMSNAP_COMMITSEQ`，按 `IBMSNAP_INTENTSEQ`） | SQL 计算出的 opcode | `Db2ChangeRecordEmitter` 常量 | Debezium Operation |
| --- | --- | --- | --- |
| `D` 且下一条（LEAD）是 `I` | 3 | `OP_UPDATE_BEFORE` | `UPDATE`（旧值） |
| `I` 且上一条（LAG）是 `D` | 4 | `OP_UPDATE_AFTER` | `UPDATE`（新值） |
| 单独的 `D` | 1 | `OP_DELETE` | `DELETE` |
| 单独的 `I` | 2 | `OP_INSERT` | `CREATE` |

     - 推进位点：`offsetContext.setChangePosition(position, eventCount)`（同一 `TxLogPosition` 累加 `eventSerialNo`，否则重置为 `eventCount`，5.3），`offsetContext.event(tableId, metadataConnection.timestampOfLsn(commitLsn))` 设置事件时间（用**元数据连接**查 LSN→时间，[L321-330](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L321-L330)）；
     - 派发：`dispatcher.dispatchDataChangeEvent(partition, tableId, new Db2ChangeRecordEmitter(partition, offsetContext, operation, data, dataNext, clock))`，然后指针前进（[L332-342](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L332-L342)）。
   - 收尾：`lastProcessedPosition = TxLogPosition.valueOf(currentMaxLsn)`（只带 commit Lsn，inTx 为 null）；`dataConnection.rollback()`（注释：终止事务否则无法为表关闭 CDC）；`afterHandleLsn(partition, currentMaxLsn)`（[L345-349](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L345-L349)）；捕获 `SQLException` 交 `processErrorFromChangeTableQuery`（[L350-352](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L350-L352)）；其他异常 `errorHandler.setProducerThrowable(e)`（[L354-356](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L354-L356)）。
5. **`processErrorFromChangeTableQuery`**（[L377-389](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L377-L389)）：匹配 `Invalid object name 'cdc.fn_cdc_get_all_changes_(.*)'\.` 时把对应 capture 实例从待查列表移除。该正则是 SQL Server 的错误文案（Debezium 1.9.8 原版中也有），DB2 表不存在通常报 `SQL0204N`，匹配不上会直接抛出由 `errorHandler` 处理——即「删除 capture 表」在 DB2 上大概率不是自愈而是失败，需重建 capture 或重启作业。
6. **`migrateTable`**（[L359-375](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L359-L375)）：用 `metadataConnection.getTableSchemaFromTable(newTable)` 读源表最新结构，派发 `SchemaChangeEventType.ALTER` 的 `Db2SchemaChangeEventEmitter`。

### 3.6 Db2Connection（Debezium 1.9.8 拷贝）

[`io.debezium.connector.db2.Db2Connection`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L40-L604) 同样从 Debezium 1.9.8.Final 拷贝（方法列表与 jar 内原版一致），提供 DB2 CDC 的全部 SQL：

| 常量 / 方法 | 行为 | 行号 |
| --- | --- | --- |
| `GET_MAX_LSN` | `SELECT max(t.SYNCHPOINT) FROM (SELECT CD_NEW_SYNCHPOINT AS SYNCHPOINT FROM ASNCDC.IBMSNAP_REGISTER UNION ALL SELECT SYNCHPOINT AS SYNCHPOINT FROM ASNCDC.IBMSNAP_REGISTER) t` | [L50-55](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L50-L55) |
| `GET_ALL_CHANGES_FOR_TABLE` | `CASE WHEN IBMSNAP_OPERATION='D' AND LEAD(...)='I' THEN 3 WHEN 'I' AND LAG(...)='D' THEN 4 WHEN 'D' THEN 1 WHEN 'I' THEN 2 END OPCODE, cdc.* FROM ASNCDC.# cdc WHERE IBMSNAP_COMMITSEQ >= ? AND IBMSNAP_COMMITSEQ <= ? ORDER BY IBMSNAP_COMMITSEQ, IBMSNAP_INTENTSEQ` | [L62-73](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L62-L73) |
| `GET_LIST_OF_CDC_ENABLED_TABLES` | `IBMSNAP_REGISTER r LEFT JOIN SYSCAT.TABLES t`，返回 `SOURCE_OWNER, SOURCE_TABLE, CD_OWNER, CD_TABLE, CD_NEW_SYNCHPOINT, CD_OLD_SYNCHPOINT, TBSPACEID, TABLEID, CAST(TBSPACEID*65536+TABLEID AS INTEGER)` | [L75-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L75-L78) |
| `GET_LIST_OF_NEW_CDC_ENABLED_TABLES` | 同上加 `AND 1=0`（恒空，见 3.5） | [L81-87](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L81-L87) |
| `GET_LIST_OF_KEY_COLUMNS` | 用 `tbspaceid*65536+tableid` 反查 `SYSCAT.COLUMNS` 中 `KEYSEQ > 0` 的主键列 | [L89-95](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L89-L95) |
| `getMaxLsn()` | 查询 `GET_MAX_LSN`，返回 `Lsn.valueOf(rs.getBytes(1))` | [L140-150](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L140-L150) |
| `getChangesForTable(s)` | 替换占位符为 `cdcNameForTable(tableId)`（`schema_table`），按 `fromLsn <= IBMSNAP_COMMITSEQ <= toLsn` 闭区间查；多表版为每表准备一条语句（`prepareQuery(String[], StatementPreparer[], BlockingMultiResultSetConsumer)`） | [L161-173](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L161-L173)、[L184-215](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L184-L215) |
| `incrementLsn()` | `lsn.increment()` | [L224-226](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L224-L226) |
| `timestampOfLsn()` | `SELECT CURRENT TIMEstamp FROM sysibm.sysdummy1 WHERE ? > X'000...0'`（二进制比较），带 100 条 `BoundedConcurrentHashMap<Lsn, Instant>` 缓存 | [L235-263](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L235-L263) |
| `lockTable()` | `SELECT * FROM # WITH CS`；Flink CDC 路径未调用 | [L278-281](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L278-L281) |
| `listOfChangeTables()` | 读取 `IBMSNAP_REGISTER`：`TableId(realDatabaseName, 1=SOURCE_OWNER, 2=SOURCE_TABLE)`、`capture=4=CD_TABLE`、`objectId=9`、`startLsn=5=CD_NEW_SYNCHPOINT`、`stopLsn=6=CD_OLD_SYNCHPOINT`（注释里保留了旧版用 3/4/6/7 列名的草稿） | [L311-337](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L311-L337) |
| `listOfNewChangeTables()` | 查询恒空的 `GET_LIST_OF_NEW_CDC_ENABLED_TABLES` | [L339-360](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L339-L360) |
| `getTableSchemaFromTable()` | JDBC `DatabaseMetaData.getColumns` + `readPrimaryKeyNames` 得到源表 `Table`（带 nullability） | [L362-386](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L362-L386) |
| `getTableSchemaFromChangeTable()` | 读变更表列，去掉前 4 列 CDC 元数据（注释称「前 5 列和最后一列是元数据」，实际 `sublist(4, size)` 保留最后一列），再用 `GET_LIST_OF_KEY_COLUMNS` 查主键 | [L388-436](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L388-L436) |
| `getRealDatabaseName()` / `resolveCatalogName()` | 构造时执行 `SELECT CURRENT SERVER FROM SYSIBM.SYSDUMMY1`；`readTableNames` 用真实库名作为 catalog | [L42-43](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L42-L43)、[L452-460](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L452-L460)、[L482-484](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L482-L484) |
| `quotedTableIdString()` | 用 `Db2ObjectNameQuoter.quoteNameIfNecessary`（必要时才加引号），与 `Db2Utils.quote` 的始终加引号不同 | [L472-480](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L472-L480) |

**`startLsn` / `stopLsn` 的来源**：`Db2ChangeTable(TableId, String changeTable, int objectId, Lsn startLsn, Lsn stopLsn)` 的构造参数顺序由 Debezium `Db2ChangeTable` 决定（`startLsn` 为 final、`stopLsn` 可变），`listOfChangeTables` 传入 `CD_NEW_SYNCHPOINT` 作 `startLsn`、`CD_OLD_SYNCHPOINT` 作 `stopLsn`；流式循环用 `startLsn` 区分新旧 capture 实例并把旧实例的 `stopLsn` 设为新实例的 `startLsn`。这是 Debezium 1.9.8 原版行为（jar 内字节码列索引与拷贝版一致），理解 schema 迁移时需要对照 IBMSNAP_REGISTER 两列的实际取值（`CD_OLD_SYNCHPOINT` 为捕获起点、`CD_NEW_SYNCHPOINT` 为捕获推进中的同步点，Debezium 这里的命名与 IBM 文档的语义容易混淆）。

---

## 4. Watermark Signal 算法：快照与 CDC 一致性

### 4.1 问题背景与核心思想

增量快照框架把每张表切成分片（split）并行扫描；扫描期间数据库仍在发生变更。为了让「并行快照 + 后续 CDC 流」既不重也不漏，base 框架采用 **Watermark Signal**：

- 每个快照 split 在扫描前读一次当前位点作为 **LOW**，扫描后读一次作为 **HIGH**；
- `[LOW, HIGH]` 之间的 CDC 事件由**回填（backfill）**重新读取并按主键/记录 key 覆盖到快照结果上；
- `HIGH` 之后的事件由**主变更流**读取，只在下发位点「晚于（`isAfter`）所属 split 的 HIGH」时才放行；
- 所有 watermark 都是普通 `SourceRecord`，与数据记录走同一条队列，进入 Flink 状态后才对恢复可见——从而把「快照一致性」与「checkpoint 位点」统一成 Flink 的 exactly-once 状态语义。

base 模板在 `AbstractScanFetchTask.execute`（[AbstractScanFetchTask.java:48-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L48-L116)），DB2 侧只提供 `displayCurrentOffset`（→ `getMaxLsn`）、回填任务（3.3）与 `afterHandleLsn`（3.4）。

### 4.2 信号事件与队列机制

`JdbcSourceEventDispatcher.dispatchWatermarkEvent(sourcePartition, sourceSplit, watermark, kind)` 用 `WatermarkEvent.create(...)` 构造一条 `SourceRecord`，再 `queue.enqueue(new DataChangeEvent(sourceRecord))`（[JdbcSourceEventDispatcher.java:244-255](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L244-L255)）；`WatermarkEvent` 的 value 里承载 splitId、`WatermarkKind`（LOW/HIGH/END）和 offset map。DB2 三种信号的来源：

| 信号 | 派发点 | offset | 源码 |
| --- | --- | --- | --- |
| LOW | `AbstractScanFetchTask` 在快照扫描前，经 `Db2SourceFetchTaskContext.getWaterMarkDispatcher()`（即 `dispatcher`） | `dialect.displayCurrentOffset` → `currentLsn()` = `LsnOffset(maxLsn, maxLsn, null)` | [AbstractScanFetchTask.java:57-65](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L57-L65)、[Db2Dialect.java:69-76](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L69-L76) |
| HIGH | 快照扫描返回后；`backfill.skip=true` 时直接等于 LOW | 同上 | [AbstractScanFetchTask.java:73-91](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L73-L91) |
| END | `Db2StreamFetchTask.StreamSplitReadTask.afterHandleLsn`（有界回填批次结束后） | `new LsnOffset(null, toLsn, null)`（只有 `commit_lsn`） | [Db2StreamFetchTask.java:128-153](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2StreamFetchTask.java#L128-L153) |

信号在 emitter 侧的处理：LOW 忽略；HIGH 在快照 split 状态下写入 `SnapshotSplitState.highWatermark`（[IncrementalSourceRecordEmitter.java:94-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L94-L103)）；END 仅被 scan fetcher 用于结束合并循环（4.4），不进入状态。

### 4.3 快照 split 的完整生命周期

```text
Db2ScanFetchTask.execute()（base 模板）:
  1. LOW  = displayCurrentOffset() → getMaxLsn() → LsnOffset(L_low, L_low, null)   → 入队 LOW
  2. executeDataSnapshot()  → Db2SnapshotSplitReadTask：SELECT ... 扫描 → 入队 snapshot 记录 → completeSnapshot()
  3. HIGH = skipSnapshotBackfill ? LOW : displayCurrentOffset() → LsnOffset(L_high, L_high, null) → 入队 HIGH
  4. backfillStreamSplit = StreamSplit(splitId, LOW, HIGH, [], tableSchemas, 0)
     若 HIGH.isAfter(LOW) 为真 → executeBackfillTask()：有界流 [LOW, HIGH] → 逐个入队 CDC 事件 → afterHandleLsn 入队 END
     否则直接派发 END（不启动回填）
  5. ScanFetcher.pollWithBuffer 合并 [LOW, snapshot..., HIGH, cdc..., END] → 输出 [LOW, READ..., HIGH]
```

（第 1~4 步见 [AbstractScanFetchTask.java:48-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L48-L116)；第 5 步见 [IncrementalSourceScanFetcher.java:146-201](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L146-L201)。）

- DB2 的 LOW/HIGH 都来自 `getMaxLsn()`，即 `ASNCDC.IBMSNAP_REGISTER` 中 `CD_NEW_SYNCHPOINT`/`SYNCHPOINT` 的当前最大值；两者都带 `change_lsn = commit_lsn = maxLsn`，**不带 `event_serial_no`**。
- `skipSnapshotBackfill=true` 时 HIGH=LOW → 回填被跳过，窗口内的变更全部留给主变更流重放（4.8），语义降级为 at-least-once。
- 快照 split 结束后由 reader 上报 `splitId → HIGH`；coordinator 在所有快照 split 完成后生成全局唯一的 `stream-split`，起点为所有 HIGH 的 **min**（[HybridSplitAssigner.java:296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350)）。`latest-offset` 启动直接用 `StreamSplitAssigner`：起点为 `displayCurrentOffset()`（[StreamSplitAssigner.java:170-210](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/StreamSplitAssigner.java#L170-L210)）。

### 4.4 回填合并与 DB2 特有处理

**回填任务配置**（[Db2ScanFetchTask.java:95-139](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L95-L139)，代码见 3.3）：

- 回填 offsetContext 从 `backfillStreamSplit.getStartingOffset()`（LOW，`{change_lsn, commit_lsn}`，无 `event_serial_no`）经 `Db2OffsetContext.Loader` 加载，`snapshotCompleted=false` → 首迭代 `shouldIncreaseFromLsn=false` → `fromLsn = LOW.commit_lsn`；
- 查询条件 `IBMSNAP_COMMITSEQ >= fromLsn AND IBMSNAP_COMMITSEQ <= currentMaxLsn`，`afterHandleLsn` 在**整批派发完**之后判断 `toLsn >= HIGH` 才停止 → 回填实际覆盖 **`[LOW, HIGH]` 闭区间**；
- 只查询当前 split 涉及的表、关闭 heartbeat，避免跨表事件混入本 split 队列。

**合并逻辑**（base `IncrementalSourceScanFetcher.pollWithBuffer`，[IncrementalSourceScanFetcher.java:146-201](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L146-L201)）：

```text
输入（队列）: [LOW] [snapshot events...] [HIGH] [cdc change events ...] [END]
处理:
  - 第一条必须是 LOW（assertLowWatermark）
  - HIGH 之前: outputBuffer.put((Struct) record.key(), record)        // 快照行以记录 key 为键
  - HIGH 之后: 若 isChangeRecordInChunkRange(record) → taskContext.rewriteOutputBuffer(outputBuffer, record)
  - END: 结束
输出: [LOW] + formatMessageTimestamp(outputBuffer.values()) + [HIGH]
```

- `isChangeRecordInChunkRange`（[IncrementalSourceScanFetcher.java:264-277](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L264-L277)）要求：数据变更记录、表与当前 split 相同、且 `taskContext.isRecordBetween(record, splitStart, splitEnd)`（base 默认实现 `getSplitKey(record)` → `getSplitType(table)` → **`Db2Utils.getSplitColumn`**，[JdbcSourceFetchTaskContext.java:76-90](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L76-L90)、[Db2SourceFetchTaskContext.java:198-202](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L198-L202)）。
- `rewriteOutputBuffer`（[JdbcSourceFetchTaskContext.java:92-130](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L92-L130)）：用 Debezium 记录 key（`Struct`，即主键列）做替换：

| 回填事件 | 对 outputBuffer 的影响 |
| --- | --- |
| `CREATE` / `UPDATE` | 用 `envelope.read(after, source, fetchTs)` 生成 READ 记录覆盖 `outputBuffer.put(key, record)` |
| `DELETE` | `outputBuffer.remove(key)` |
| `READ` | 抛 `IllegalStateException`（不应出现） |

- `formatMessageTimestamp` 把合并结果改写成 READ 信封且 `source.ts_ms = 0`（快照/回填记录的 `op_ts` 恒为 0，与官方文档 [db2-cdc.md:335-338](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L335-L338) 一致，[JdbcSourceFetchTaskContext.java:132-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L132-L160)）。

**DB2 特有的注意点（静态推导）**：

1. **区间闭开**：回填读取是 `[LOW, HIGH]` 闭区间（SQL 两端 `>=` / `<=`，且 `afterHandleLsn` 在派发之后）。`commitseq == LOW` 重读一次只多一次幂等覆盖；`commitseq == HIGH` 会被回填消化，主变更流从 `increment(min(HIGH))` 起且 `shouldEmit` 用严格 `isAfter` —— 不重复。
2. **回填可能「超读」HIGH 之后的事件（overshoot）**：`Db2StreamingChangeEventSource` 每轮 `currentMaxLsn = getMaxLsn()` 后一次性查询 `[fromLsn, currentMaxLsn]` 并全部派发，**然后**才 `afterHandleLsn(currentMaxLsn)` 判定结束（[Db2StreamingChangeEventSource.java:139-177](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L139-L177)、[L345-349](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L345-L349)）。若回填启动时 `currentMaxLsn > HIGH`（HIGH 是在扫描结束后读的，而回填任务要随后才启动，期间的新事务会使 `getMaxLsn()` 前进），则 `(HIGH, currentMaxLsn]` 的事件也会在 END 之前入队；`pollWithBuffer` 的 `isChangeRecordInChunkRange` 只检查 split key 范围、**不检查位点是否 ≤ HIGH**，这些事件会被合并进快照 buffer。而主变更流从 `increment(min(HIGH))` 起仍会再读一遍这些事件（`position > HIGH` 时 `shouldEmit` 放行）→ 对应 key 的记录**可能重复**（对按主键 upsert、幂等的下游最终状态一致；对 append-only 下游会出现重复事件）。这是源码层面的边界风险，现有 IT 用例在快照完成之后才发 DML，未覆盖该时间窗。
3. **`Db2Utils.getSplitColumn` 的主键约束**：回填合并 `isRecordBetween → getSplitType` 在「表无主键」或「chunk key 不属于主键」时抛 `ValidationException`（3.2.1），意味着官方文档宣称的无主键 / 任意列 chunk key 能力，只要快照窗口内有该表 DML 进入回填就会失败。
4. **outputBuffer 以 Debezium key 匹配**：键是主键列的 `Struct`；无主键表 key 为 null 时 `put/remove` 无法按行匹配，与上面的约束互相印证——当前实现实际上依赖主键。

### 4.5 增量过滤：shouldEmit

主变更流读取器（`IncrementalSourceStreamFetcher`）过滤逻辑（[IncrementalSourceStreamFetcher.java:190-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L285)）：

```java
// IncrementalSourceStreamFetcher.java:190-228（节选）
protected boolean shouldEmit(SourceRecord sourceRecord) {
    if (taskContext.isDataChangeRecord(sourceRecord)) {
        TableId tableId = taskContext.getTableId(sourceRecord);
        Offset position = taskContext.getStreamOffset(sourceRecord);
        if (hasEnterPureStreamPhase(tableId, position)) {
            return true;
        }
        if (finishedSplitsInfo.containsKey(tableId)) {
            if (isBackfillSkipped) {
                return true;
            }
            List<FinishedSnapshotSplitInfo> tableSplits = finishedSplitsInfo.get(tableId);
            if (supportsSplitKeyOptimization) {
                Object[] splitKey = taskContext.getSplitKey(sourceRecord);
                FinishedSnapshotSplitInfo matchedSplit =
                        SplitKeyUtils.findSplitByKeyBinary(tableSplits, splitKey);
                return matchedSplit != null && position.isAfter(matchedSplit.getHighWatermark());
            } else {
                for (FinishedSnapshotSplitInfo splitInfo : tableSplits) {
                    if (taskContext.isRecordBetween(sourceRecord, splitInfo.getSplitStart(), splitInfo.getSplitEnd())
                            && position.isAfter(splitInfo.getHighWatermark())) {
                        return true;
                    }
                }
            }
        }
        return false;
    }
    return true; // schema change / signal 事件始终放行
}
```

DB2 下的要点：

- `position = taskContext.getStreamOffset(record)` → `Db2Utils.getLsn(record)` → `getLsnPosition(record.sourceOffset())`，解析出 `LsnOffset(change_lsn, commit_lsn, event_serial_no)`（[Db2Utils.java:158-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L158-L175)）。**注意这里保留了 `event_serial_no`** 写进 position，但 `LsnOffset.compareTo` 只比较 `commit_lsn`，所以 `position.isAfter(highWatermark)` 等价于 `record.commit_lsn > highWatermark.commit_lsn`。同一事务（同一 `IBMSNAP_COMMITSEQ`）内的事件视为同一位置，不会「部分晚于 HIGH」。
- DB2 没有重写 `supportsSplitKeyOptimization()`，沿用 `JdbcSourceFetchTaskContext` 默认 `true`（[JdbcSourceFetchTaskContext.java:81-84](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L81-L84)），因此走 **split key 二分查找**：`getSplitKey(record)` → `getSplitType(table)` → `Db2Utils.getSplitColumn`（主键约束同样作用于这里，4.8）。
- `hasEnterPureStreamPhase`（[L230-250](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L230-L250)）：
  - 该表事件位点 `>= max(HIGH)`（表级最大 HIGH）后加入 `pureStreamPhaseTables`，之后直接放行；
  - 非快照 split 涉及的表（且未开启新增表扫描）：`!maxSplitHighWatermarkMap.containsKey(tableId) && tableFilter.isIncluded(tableId)` → 直接放行。DB2 不支持新增表扫描（`isScanNewlyAddedTableEnabled()=false`），但流式 `getDatabaseSchema()` 只为被捕获表建 schema，全新表在 `getCdcTablesToQuery` 里会走 CREATE 派发（3.5），这里的行为与 SQL Server 相同。
- 只有进入 emitter 的数据变更（以及 heartbeat）才推进 `StreamSplitState.startingOffset`（[IncrementalSourceRecordEmitter.java:113-120](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L113-L120)、[L139-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L139-L144)）；被 `shouldEmit` 过滤掉的事件不推进位点。

### 4.6 完整示例：快照期间的并发 UPDATE

以下为**静态推演**（假设 DB2 ASNCDC Capture 进程已把 HIGH 之前提交的事务写入变更表）。表 `DB2INST1.CUSTOMERS(ID INT PRIMARY KEY, ADDRESS VARCHAR)`，10 行（ID 1..10），`scan.incremental.snapshot.chunk.size=5`。LSN 用 16 字节、`Lsn.toString()` 的 `8hex:8hex:8hex:8hex` 形式，为便于书写用别名 `L0..L5`：

```text
L0 = 00000000:00000000:00000000:00001000      L1 = ...:00002000
L2 = ...:00003000                             L3 = ...:00004000
L4 = ...:00005000                             L5 = ...:00006000
incrementLsn(L3) = L3 + 1 = 00000000:00000000:00000000:00004001
```

```text
时间线（LSN 为 commit LSN，L0 < L1 < ... < L5）
────────────────────────────────────────────────────────────────────────────
T0  初始 10 行；IBMSNAP_REGISTER 最大同步点 = L0
    │
T1  两个快照 split（不均匀切分，见 3.2.1）：
      split-0: [null, 5)   → SELECT * FROM "DB2INST1"."CUSTOMERS" WHERE "ID" <= 5 AND NOT ("ID" = 5)
      split-1: [5, null)   → ... WHERE "ID" >= 5
    │
T2  subtask A 执行 split-0：
      LOW = currentLsn() = LsnOffset(L1, L1, null) → 入队 LOW(L1)
      扫描：读到 id=1..4（id=1 的 ADDRESS 仍为 'SH'）
    │
T3  事务 Tx2: UPDATE CUSTOMERS SET ADDRESS='HZ' WHERE ID=1   提交，commitseq = L2
    │
T4  split-0 扫描返回 → HIGH = currentLsn() = LsnOffset(L3, L3, null) → 入队 HIGH(L3)
    │
T5  subtask A 回填 split-0（有界流 startingOffset=LOW(L1), endingOffset=HIGH(L3)）：
      Loader 加载 LOW → snapshotCompleted=false → 首轮 fromLsn = L1（不 +1）
      SELECT ... FROM ASNCDC.DB2INST1_CUSTOMERS
        WHERE IBMSNAP_COMMITSEQ >= L1 AND IBMSNAP_COMMITSEQ <= L3
      → 读到 Tx2 的 UPDATE：opcode 3(before id=1,'SH') + opcode 4(after id=1,'HZ')
        → 派发 -U[1,'SH'] / +U[1,'HZ']（eventCount=2，event_serial_no 递增）
      afterHandleLsn(partition, L3)：
        new LsnOffset(null, L3, null).isAtOrAfter(endingOffset=L3) 为真
        → 入队 END(L3) → context.finished() 停止回填循环
    │
T6  subtask B（并发）执行 split-1：
      LOW = LsnOffset(L2, L2, null) → 扫描 id=5..10 → HIGH = LsnOffset(L5, L5, null)
      回填 [L2, L5] 读到 Tx2（key=1 不在 split-1 区间，被 isChangeRecordInChunkRange 丢弃）
      → 入队 END(L5)
    │
T7  ScanFetcher.pollWithBuffer（split-0 的队列）合并：
      outputBuffer: key{id=1} 快照行 'SH' 被回填 UPDATE after 覆盖为 'HZ'
                    key{id=2..4} 保持快照值
      输出: [LOW(L1), READ(1,'HZ'), READ(2..4), HIGH(L3)]
      split-1 输出: [LOW(L2), READ(5..10), HIGH(L5)]
    │
T8  coordinator 收齐两个 split 的 HIGH 后生成唯一 stream-split：
      startingOffset = min(HIGH) = L3，endingOffset = NO_STOPPING_OFFSET，isSnapshotCompleted=true
      Db2StreamFetchTask.execute 先 preSnapshotCompletion() → snapshotCompleted=true
      首轮 shouldIncreaseFromLsn=true → fromLsn = incrementLsn(L3) = ...4001
      （不会重读 commitseq == L3 的事务；这些事务已由各自的回填/快照消化）
    │
T9  ｜ Tx4: UPDATE CUSTOMERS SET ADDRESS='BJ' WHERE ID=3   commitseq = L4
    ｜ 主变更流读到 position(L4)：
    ｜   hasEnterPureStreamPhase? 表级 max(HIGH)=L5，L4 < L5 → 否
    ｜   findSplitByKeyBinary(key=3) → split-0；position(L4).isAfter(L3) → 是 → 放行
    ｜   （无需等 split-1 的 HIGH=L5 之后才放行 split-0 区间的事件）
    │
T10 ｜ Tx5: UPDATE ... WHERE ID=8  commitseq = L5（恰等于 split-1 的 HIGH）
    ｜ position(L5).isAfter(L5) = false → 被 shouldEmit 过滤（应由 split-1 的回填消化）
    ｜ 之后 position >= L5 → 该表进入纯流阶段，不再过滤
────────────────────────────────────────────────────────────────────────────
```

其他变更类型在同一机制下的结果：

| 快照窗口内的变更（key 在 split 区间内） | 快照扫描是否读到 | 回填事件 | 最终输出 |
| --- | --- | --- | --- |
| `UPDATE id=1 'SH'→'HZ'` | 读到新值 | UPDATE before+after | 覆盖为 key{id=1} 的 `'HZ'`（一条 READ） |
| `UPDATE id=1 'SH'→'HZ'` | 读到旧值 `'SH'` | UPDATE before+after | 覆盖为 `'HZ'` |
| `INSERT id=3` | 读到该行 | INSERT（opcode 2） | 覆盖为 key{id=3} 的 READ |
| `INSERT id=3` | 未读到 | INSERT（opcode 2） | `put(key{id=3})`，补进 buffer |
| `DELETE id=2` | 读到该行 | DELETE（opcode 1） | `remove(key{id=2})`，下游看不到该行 |
| `DELETE id=2` | 未读到 | DELETE（opcode 1） | `remove` 不存在的 key，无副作用 |

对照测试与源码缺口：

- `Db2SourceITCase` 覆盖单/多并行度快照 + 流式事件（`testReadSingleTableWithSingleParallelism`、`testReadSingleTableWithMultipleParallelism`）、TM/JM failover（快照/流阶段）、`skipSnapshotBackfill=true`（[Db2SourceITCase.java:66-117](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceITCase.java#L66-L117)）；但所有用例都是在**读完快照之后**才执行 DML（[L224-240](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceITCase.java#L224-L240)），没有「快照窗口内并发 DML + 回填合并」的断言，也没有无主键/非主键 chunk key 用例。因此 4.4 中的「overshoot 重复」「`Db2Utils.getSplitColumn` 主键约束」仅停留在静态推导层面，未被用例覆盖。
- `skipSnapshotBackfill=true` 的 IT 用例只覆盖 failover，不校验重复事件的具体形态。

### 4.7 Checkpoint、状态恢复与 LSN 提交

**状态组成**：

| 状态 | 内容 | 源码 |
| --- | --- | --- |
| `SnapshotSplitState` | `highWatermark`（HIGH 到达时由 emitter 写入） | [IncrementalSourceRecordEmitter.java:97-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L97-L103) |
| `StreamSplitState` | `startingOffset`（随数据变更/heartbeat 推进）、`endingOffset`、`tableSchemas` | [StreamSplitState.java:32-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/StreamSplitState.java#L32-L78) |
| Reader 状态 | 未完成 split、`finishedUnackedSplits`、`uncompletedStreamSplits`、`suspendedStreamSplit` | `IncrementalSourceReader`（base） |
| Enumerator 状态 | `HybridPendingSplitsState` / `StreamPendingSplitsState`（`assignedSplits`、`splitFinishedOffsets`、`remainingTables`、`isStreamSplitAssigned`） | `IncrementalSourceEnumerator`（base） |
| 数据库历史 | split 携带的 `TableChange` 经 `EmbeddedFlinkDatabaseHistory.registerHistory` 恢复（静态 map + 随 split 序列化进 Flink 状态） | [EmbeddedFlinkDatabaseHistory.java:46-159](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java#L46-L159) |

**LSN 如何进入状态**：

1. 流式记录的 `sourceOffset` 来自 `Db2OffsetContext.getOffset()`（Debezium 1.9.8，见 5.3）：非快照分支为 `{commit_lsn, change_lsn, event_serial_no}`（外加 transaction/incremental snapshot 上下文键）。
2. `IncrementalSourceRecordEmitter.updateStreamSplitState` 对数据变更与 heartbeat 调用 `getOffsetPosition(element)` → `offsetFactory.newOffset(offsetStrMap)`（值全部 `toString()`）→ `LsnFactory.newOffset` 解析 `change_lsn`/`commit_lsn`/`event_serial_no` 为 `LsnOffset`（[IncrementalSourceRecordEmitter.java:139-161](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L139-L161)、[LsnFactory.java:32-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L32-L41)）；之后 `StreamSplitState.startingOffset` 的 map 里**会带上字符串形式的 `event_serial_no`**。
3. Leader 侧 `LsnOffset.compareTo` 只比较 `commit_lsn`，`event_serial_no` 仅通过 `equals`（整张 map）参与比较。

**恢复时的行为**：

- 快照 split：重做（重新读 LOW/HIGH/扫描/回填）。
- 流 split：`StreamSplitState.toSourceSplit()` 产出带更新后 `startingOffset` 的 `StreamSplit`；`StreamFetcher.submitTask` 调 `taskContext.configure(currentStreamSplit)`（[IncrementalSourceStreamFetcher.java:88-94](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L88-L94)）→ `Db2SourceFetchTaskContext.loadStartingOffsetState` → `Db2OffsetContext.Loader.load(offset.getOffset())`。
- **`Loader` 的 `event_serial_no` 类型问题（静态推导，重点）**：Debezium 1.9.8 原版 `Db2OffsetContext.Loader.load(Map)` 对 `event_serial_no` 执行 `(Long) offset.get("event_serial_no")`（已用 `javap -c` 核对 jar：`checkcast java/lang/Long`，缺失时默认 `0L`）；而 Flink CDC 的 `LsnOffset.getOffset()` 把该值存为 `String`（[LsnOffset.java:37-51](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnOffset.java#L37-L51)）。因此：**一旦流 split 在某个 checkpoint 前处理过至少一条流式数据（`startingOffset` 含 `event_serial_no`），从该 checkpoint/savepoint 恢复时 `configure()` 里的 `loader.load(...)` 会抛 `ClassCastException: String cannot be cast to Long`**。SQL Server 连接器在 FLINK-36086 中拷贝了 `SqlServerOffsetContext` 并补丁 `Loader.load` 同时接受 `String` 与 `Long`（[SqlServerOffsetContext.java:174-199](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L174-L199)），DB2 未做同样处理（没有拷贝 `Db2OffsetContext`）。`Db2SourceITCase` 的流阶段 failover 用例在 DML 后 200ms 触发 failover、checkpoint 间隔 1000ms，通常恢复的是「尚未包含 `event_serial_no`」的旧状态，因而未暴露；`latest-offset` 启动首轮起点来自 `displayCurrentOffset`（无 `event_serial_no`）也不触发。这是一个**测试未覆盖的潜在恢复缺陷**（若上游修复，需要像 SQL Server 一样拷贝并补丁 `Db2OffsetContext.Loader`，或在 `LsnOffset` 中保持该值类型）。
- 流 split 的「快照完成标记」：`StreamSplit` 6 参构造的 `isSnapshotCompleted`（快照后生成的 stream-split 为 `true`，快照回填 split 与 stream-only split 为 `false`）。`Db2StreamFetchTask.execute` 无条件调用 `preSnapshotCompletion()`，因此**DB2 的主变更流总是以 `shouldIncreaseFromLsn=true` 启动**（从保存位点 +1 开始），不会像 SQL Server 那样对 `latest-offset` 的 stream split 走闭区间重读。代价是：`Db2StreamingChangeEventSource` 中依赖 `lastProcessedPositionOnStart` / `eventSerialNoInInitialTx` 的「同事务续读」逻辑对 DB2 主变更流基本用不上（除非位点恰好落在事务中间且 `incrementLsn` 未越过该事务的 commitseq——`increment()` 只是对 commit LSN 加 1，如果 `commit_lsn` 相同而事件仍未读全，这部分去重才会生效）。
- 没有延迟提交（无 `SourceReaderWithCommit` 之类「只在 safe point 提交 offset」的机制），`startingOffset` 随 emitter 每条记录推进；exactly-once 依赖 Flink checkpoint 重放 + `shouldEmit` + 回填合并。

### 4.8 边界情况与一致性语义

| 场景 | 行为（源码依据） | 一致性 |
| --- | --- | --- |
| 正常快照 + 回填 + 主变更流 | LOW/HIGH 之间的变更经回填按记录 key 覆盖；HIGH 之后由主变更流按 `position.isAfter(highWatermark)` 下发；主 stream 从 `incrementLsn(min(HIGH))` 起 | exactly-once（前提：Capture 进程在回填查询 HIGH 之前已把 HIGH 之前的变更写入变更表） |
| `scan.incremental.snapshot.backfill.skip=true` | HIGH=LOW，无回填；主变更流从 `incrementLsn(LOW)` 开始重放窗口内全部事件；`shouldEmit` 遇 `isBackfillSkipped` 直接放行 | at-least-once（窗口内事件会与快照重复） |
| 多个 split 的 HIGH 不同 | 主 stream 起点取 min(HIGH)（[HybridSplitAssigner.java:309-343](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L309-L343)）；每个 split 按自身 HIGH 过滤；表位点 ≥ max(HIGH) 后进入纯流阶段不再过滤 | 每个 split 区间内 only-once；整体 exactly-once |
| 事件 commitseq 恰好等于 HIGH | 回填结束判定在派发之后 → 包含在回填；主 stream 从 `incrementLsn(HIGH)` 起且 `shouldEmit` 用严格 `isAfter` → 不重复 | 只输出一次 |
| 事件 commitseq 恰好等于 LOW | 回填闭区间从 LOW 读起 → 再覆盖一次 buffer | 结果不变（幂等覆盖） |
| 回填首轮 `currentMaxLsn > HIGH`（overshoot） | 同批 `(HIGH, currentMaxLsn]` 事件也会被派发；`pollWithBuffer` 只按 split key 判断是否合并 → 合并进快照；主变更流随后会再次读到并放行（4.4 第 2 点） | 对应 key 可能重复（at-least-once 风险，未覆盖测试） |
| 表无主键 / 非主键 chunk key + 快照窗口内有 DML | 切分器（`JdbcChunkUtils.getSplitColumn`）可以切；回填合并 `isRecordBetween → getSplitType → Db2Utils.getSplitColumn` 抛 `ValidationException`；`shouldEmit` 的 split key 优化分支同样会抛（3.2.1、4.4） | 源码路径不支持；仅无并发 DML / `backfill.skip=true` / 纯流阶段绕过 |
| 表无主键 + `backfill.skip=true` | `pollWithoutBuffer` 不合并、`shouldEmit` 直接放行 → 不触发 `getSplitColumn`；但 Debezium key 为 null，下游如何按行去重取决于 sink | at-least-once（依赖下游幂等） |
| CDC Capture 延迟（事务已提交但尚未写入变更表） | 回填只查询当时已落入变更表的数据；Capture 异步入表导致窗口边界可能与提交顺序错位 | 已知类级别风险（SQL Server 同源 FLINK-34833） |
| 位点早于 CDC 变更表清理/重建 | 查询报 DB2 错误（如 `SQL0204N` 表不存在）→ `processErrorFromChangeTableQuery` 的 SQL Server 风格正则不匹配 → 抛给 `errorHandler`，作业失败 | 快速失败（不静默丢数） |
| Schema 变更（新建 capture 实例） | `getCdcTablesToQuery` 保留新旧两个实例（旧实例 `stopLsn`=新实例 `startLsn`）；事件 commitseq ≥ 队首 `stopLsn` 时先 `migrateTable` 派发 ALTER，之后旧实例事件被 `stopLsn <= commitLsn` 跳过 | 流式中断但由 schema 事件衔接；快照期间 DDL 不在增量快照保证范围 |
| 位点比较只看 `commit_lsn` | `LsnOffset.compareTo` 忽略 `change_lsn` 与 `event_serial_no`（[LsnOffset.java:57-82](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnOffset.java#L57-L82)） | 同一事务（同 commitseq）的事件作为同一位置参与水位比较 |
| 流阶段 checkpoint 后恢复 | 若状态中的 `StreamSplitState.startingOffset` 含字符串 `event_serial_no`，`Db2OffsetContext.Loader.load` 强转 `Long` 失败（4.7、5.3） | 潜在恢复缺陷（测试未覆盖） |
| `latest-offset` 启动 | `StreamSplitAssigner` 用 `displayCurrentOffset()`（当前 `getMaxLsn()`）作起点；`Db2StreamFetchTask` 无条件 `preSnapshotCompletion()` → 首轮 `fromLsn=incrementLsn(L)`，从当前最大 LSN 之后读起 | 只捕获启动后新提交的事务 |
| `timestamp` / `snapshot` 启动 | `Db2SourceConfigFactory` 的 switch 只认 `INITIAL`/`LATEST_OFFSET`；SQL 表工厂也只解析 `initial`/`latest-offset`；`LsnFactory.createTimestampOffset` 抛 `UnsupportedOperationException` | 不支持 |

### 4.9 排障速查

| 现象 / 日志 | 来源 | 原因与处置 |
| --- | --- | --- |
| `No maximum LSN recorded in the database; please ensure that the DB2 Agent is running` | [Db2StreamingChangeEventSource.java:143-147](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L143-L147) | ASNCDC Capture 程序未运行、未执行 `ASNCDCSERVICES('reinit','asncdc')`，或 `IBMSNAP_REGISTER` 没有已注册表 |
| `No table has enabled CDC or security constraints prevents getting the list of change tables` / `No whitelisted table has enabled CDC...` | [Db2StreamingChangeEventSource.java:396-421](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L396-L421) | 表未执行 `ASNCDC.ADDTABLE`，或 `table.include.list` 把表过滤排除，或用户无 `ASNCDC` schema 读权限 |
| `The update before event at ... was not followed by after event.` | [Db2StreamingChangeEventSource.java:302-315](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L302-L315) | 变更表被截断/并发写入导致 UPDATE 的 before/after 行不连续（同 commitseq 下 intentseq 排序被打乱） |
| `Skipping change {} as its LSN is NULL which is not expected` | [Db2StreamingChangeEventSource.java:213-223](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L213-L223) | 变更表返回异常行（`IBMSNAP_COMMITSEQ`/`INTENTSEQ` 为空），跳过继续 |
| `Multiple capture instances present for the same table: {} and {}` | [Db2StreamingChangeEventSource.java:436-439](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L436-L439) | 表做过 schema 变更并新建了 capture（变更表），进入新旧实例重叠读取阶段 |
| `Table {} is new to be monitored by capture instance {}` | [Db2StreamingChangeEventSource.java:441-460](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L441-L460) | 首次发现该表的 capture，派发 `CREATE` schema 事件 |
| `Invalid object name 'cdc.fn_cdc_get_all_changes_...'` 或 DB2 `SQL0204N`（表/对象不存在） | [Db2StreamingChangeEventSource.java:68-69](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L68-L69)、[L377-389](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L377-L389) | 变更表被删除/重建；DB2 错误不会被该正则匹配，直接失败，需要重建 capture 或重启作业 |
| `Read snapshot for Db2 split %s fail` | [Db2ScanFetchTask.java:87-91](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L87-L91) | 快照结果非 completed/skipped（中途异常/中断） |
| `Read the redoLog offset error` | [Db2Dialect.java:69-76](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L69-L76) | `getMaxLsn()` 查询异常（连接失败 / `IBMSNAP_REGISTER` 不可访问） |
| `ValidationException: Incremental snapshot for tables requires primary key...` / `Chunk key column 'x' doesn't exist in the primary key...` | [Db2Utils.java:122-150](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L122-L150) | 无主键表或非主键 chunk key 进入回填合并 / `shouldEmit` 的 split key 路径（3.2.1、4.8） |
| `Don't support DB2 type '%s' yet, jdbcType:'%s'.` | [Db2TypeUtils.java:77-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2TypeUtils.java#L77-L80) | chunk key 列类型不在 `Db2TypeUtils` 的 switch 中（如 `TIME`），见 6.2 |
| `Option 'scan.rate-limit.records-per-second' requires option 'scan.incremental.snapshot.enabled' to be enabled...` | [Db2TableSourceFactory.java:150-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L150-L160) | SQL 表工厂关闭并行快照却配置了限速 |
| `Invalid value for option 'scan.startup.mode'. Supported values are [initial, latest-offset]` | [Db2TableSourceFactory.java:245-264](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L245-L264) | 传了 `snapshot`、`timestamp` 等 DB2 未实现的模式 |
| `ClassCastException: java.lang.String cannot be cast to java.lang.Long`（恢复流 split 时） | `Db2OffsetContext$Loader`（Debezium jar） | 4.7 / 5.3 的潜在恢复缺陷：状态中 `event_serial_no` 为 String |

### 4.10 LOW 与 HIGH 的精确读取时机

LOW / HIGH 都是 **split 级**、由 reader 执行该 split 的 `Db2ScanFetchTask` 时读取：

| 位点 | 精确读取时机与调用点 | 调用链 | 底层查询 |
| --- | --- | --- | --- |
| **LOW** | `AbstractScanFetchTask.execute` 内、`executeDataSnapshot()`（快照扫描）**之前**（[AbstractScanFetchTask.java:57-65](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L57-L65)） | `dialect.displayCurrentOffset(sourceConfig)` → `Db2Utils.currentLsn` → `Db2Connection.getMaxLsn()` | `GET_MAX_LSN`：`ASNCDC.IBMSNAP_REGISTER` 的 `CD_NEW_SYNCHPOINT`/`SYNCHPOINT` 最大值的字节串；返回 `LsnOffset(maxLsn, maxLsn, null)` |
| **HIGH** | `executeDataSnapshot()` **返回之后**（全部快照行已 `dispatchSnapshotEvent` 且 `completeSnapshot()`），`dispatchHighWaterMarkEvent` 之前（[AbstractScanFetchTask.java:73-91](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L73-L91)） | 同 LOW | 同 LOW；`backfill.skip=true` 时不查询，直接令 HIGH=LOW |
| **回填 END** | 回填有界流每批 CDC 事件派发完之后（[Db2StreamFetchTask.java:128-153](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2StreamFetchTask.java#L128-L153)，调用点 [Db2StreamingChangeEventSource.java:345-349](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L345-L349)） | `new LsnOffset(null, toLsn, null).isAtOrAfter(endingOffset=HIGH)` | 不额外查询；`toLsn` 是本轮 `getMaxLsn()` 的结果（[L139](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L139)） |
| **主 StreamSplit 起点** | 所有快照 split 完成后由 assigner 计算（非查询） | `HybridSplitAssigner.createStreamSplit` 取 `min(HIGH)` / `max(HIGH)`（[HybridSplitAssigner.java:309-343](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L309-L343)） | 无 SQL；比较基于各 split 上报 HIGH 的 `commit_lsn` |
| **流式过滤位置** | 主变更流每条 CDC 记录（及 heartbeat）进入 `shouldEmit` 时 | `taskContext.getStreamOffset(record)` → `Db2Utils.getLsn(record)`（[Db2Utils.java:158-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L158-L175)） | 不查询；取记录 `sourceOffset` 的 `commit_lsn` 与 split HIGH 比较 |

补充：

- LOW 与 HIGH 的 `change_lsn`、`commit_lsn` 都等于当次 `getMaxLsn()`，`event_serial_no` 不设置。
- `LsnOffset.compareTo` 只比较 `commit_lsn`，所以 `endingOffset.isAfter(startingOffset)`（是否回填）、`isAtOrAfter(endingOffset)`（END）、`isAfter(highWatermark)`（`shouldEmit`）、`isAtOrAfter(maxSplitHighWatermarkMap)`（纯流阶段）全部是 commit LSN 比较。
- LOW/HIGH 两次 `getMaxLsn()` 都在 FetchTask 执行线程内同步完成：LOW 在扫描 SQL 执行前，HIGH 在结果集遍历并 `completeSnapshot()` 之后；长扫描会使 HIGH 后移。
- DB2 回填的 `endingOffset` 判定使用的是**本轮的 `currentMaxLsn`**（不是 HIGH 本身），所以闭合判定条件为 `currentMaxLsn >= HIGH`（4.4 的 overshoot 由此而来）。

### 4.11 作用范围：split 级、表级与作业级

| 层级 | 载体 | 行为（DB2 实例化） | 源码 |
| --- | --- | --- | --- |
| **split 级水位** | 每个快照 split 各自一对 LOW / HIGH `LsnOffset`；回填以 `[LOW.commit_lsn, HIGH.commit_lsn]` 为窗口，`afterHandleLsn` 判定 `currentMaxLsn >= HIGH` | 各 split 互不共享水位；单 split 结果 = 扫描结果经 `[LOW, HIGH]` 回填按 key 覆盖 | [AbstractScanFetchTask.java:48-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L48-L116)、[Db2StreamFetchTask.java:128-153](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2StreamFetchTask.java#L128-L153) |
| **表级 + split 级过滤** | `IncrementalSourceStreamFetcher.configureFilter` 构建 `finishedSplitsInfo`（表→split 列表，按 splitStart 排序）与 `maxSplitHighWatermarkMap`（表→max(HIGH)） | 未进入纯流阶段：按 `getSplitKey` 二分匹配 split 且 `position.isAfter(split HIGH)`；`position >= max(HIGH)` 后进入表级纯流阶段；未在 split 表中的新表按 `scanNewlyAddedTableEnabled=false` 直接放行 | [IncrementalSourceStreamFetcher.java:190-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L285) |
| **Source 级协调** | Enumerator 汇总各 subtask 上报的 `splitId → HIGH`，快照全部完成后由 `HybridSplitAssigner.createStreamSplit` 生成**唯一**全局 `stream-split`（起点 `min(HIGH)`），只分配给一个 reader | 快照阶段并行（多 subtask、多 split）；流式阶段单读（全局一个 stream split）；reader 失败时 stream split 被回收重建 | [IncrementalSource.java:145-186](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L145-L186)、[HybridSplitAssigner.java:296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350) |
| **作业级 checkpoint** | Flink checkpoint 保存 split 状态与 assigner 状态：`SnapshotSplitState.highWatermark`、`StreamSplitState.startingOffset`（含 `change_lsn`/`commit_lsn`/`event_serial_no`）、`finishedUnackedSplits`、`assignedSplits`/`splitFinishedOffsets` 等 | 恢复后快照 split 重做；流 split 从保存的 `commit_lsn + 1` 继续（`preSnapshotCompletion()` 使 `shouldIncreaseFromLsn=true`）；保存位点必须在 ASNCDC 变更表保留范围内；含 `event_serial_no` 的流状态恢复存在 5.3 的类型问题 | [StreamSplitState.java:32-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/StreamSplitState.java#L32-L78)、[IncrementalSourceRecordEmitter.java:139-161](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L139-L161) |

---

## 5. Offset：LSN

### 5.1 LsnOffset

`LsnOffset` 继承 base 的 `Offset`（底层 `Map<String, String>`，[LsnOffset.java:29-95](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnOffset.java#L29-L95)）：

| 字段 key | Debezium 常量 | 含义 |
| --- | --- | --- |
| `change_lsn` | `SourceInfo.CHANGE_LSN_KEY` | 事务内变更 LSN（对应 `IBMSNAP_INTENTSEQ`，`TxLogPosition.inTxLsn`） |
| `commit_lsn` | `SourceInfo.COMMIT_LSN_KEY` | 事务提交 LSN（对应 `IBMSNAP_COMMITSEQ`，`TxLogPosition.commitLsn`） |
| `event_serial_no` | 字符串常量 `"event_serial_no"`（[L35](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnOffset.java#L35)） | 事务内第几条事件（UPDATE 的 before+after 计 2 条） |

```java
// LsnOffset.java:31-55（节选）
public static final LsnOffset INITIAL_OFFSET =
        new LsnOffset(Lsn.valueOf(new byte[] {Byte.MIN_VALUE}));
public static final LsnOffset NO_STOPPING_OFFSET =
        new LsnOffset(Lsn.valueOf(new byte[] {Byte.MAX_VALUE}));

public LsnOffset(Lsn changeLsn, Lsn commitLsn, Long eventSerialNo) {
    Map<String, String> offsetMap = new HashMap<>();
    if (changeLsn != null && changeLsn.isAvailable()) {
        offsetMap.put(SourceInfo.CHANGE_LSN_KEY, changeLsn.toString());
    }
    if (commitLsn != null && commitLsn.isAvailable()) {
        offsetMap.put(SourceInfo.COMMIT_LSN_KEY, commitLsn.toString());
    }
    if (eventSerialNo != null) {
        offsetMap.put(EVENT_SERIAL_NO_KEY, String.valueOf(eventSerialNo));
    }
    this.offset = offsetMap;
}

public LsnOffset(Lsn changeLsn) {
    this(changeLsn, null, null);
}
```

```java
// LsnOffset.java:57-82（节选）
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

要点（`Lsn` 与 `TxLogPosition` 的行为已用 `javap -c` 对 `debezium-connector-db2-1.9.8.Final.jar` 核对）：

- **`Lsn` 表示**：`Lsn` 包装 16 字节二进制；`toString()` 按无符号字节转十六进制、在字节下标 3 和 7 后插入 `:`（形如 `8hex:8hex:8hex:8hex`）；`valueOf(String)` 去掉 `:` 后 `Strings.hexStringToByteArray`，`null` 或 `"NULL"` 返回 `Lsn.NULL`（`isAvailable()==false`）；`compareTo` 按无符号字节逐位比较，不可用的 `NULL` 视为最小；`increment()` 把整串十六进制转 `BigInteger` 加 1 再左补零回 16 字节。
- **排序只看 `commit_lsn`**：`change_lsn` 与 `event_serial_no` 不参与 `compareTo`。缺失 `commit_lsn`（如 `INITIAL_OFFSET`、`LsnOffset(Lsn)` 构造的 `{change_lsn:"80"}`）视为最小。
- `INITIAL_OFFSET` 用单字节 `Byte.MIN_VALUE`（`0x80`）构造，`toString()` 为 `"80"`，map 里**只有 `change_lsn`**；`NO_STOPPING_OFFSET` 用 `Byte.MAX_VALUE`（`0x7f`），map 里也只有 `change_lsn`，但在 `compareTo` 中被特判为最大值（`equals` 比较整张 map），是主变更流 `endingOffset` 的标记值，也用于 `isBoundedRead()` 判断（[Db2StreamFetchTask.java:155-157](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2StreamFetchTask.java#L155-L157)）。
- `equals` 比较 `offset` map 全量内容（[L84-94](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnOffset.java#L84-L94)）；`hashCode` 来自 `Offset` 基类。
- base 的 `isAfter/isAtOrAfter/isBefore/isAtOrBefore` 都是 `compareTo` 的封装（[Offset.java:67-81](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/offset/Offset.java#L67-L81)）；第 4 节所有水位比较最终都落到 `commit_lsn` 的 `Lsn.compareTo`。
- 典型的 `LsnOffset` 形态：

| 来源 | change_lsn | commit_lsn | event_serial_no | 代码 |
| --- | --- | --- | --- | --- |
| `currentLsn()`（LOW / HIGH / `latest-offset` 起点 / `displayCurrentOffset`） | 有（= maxLsn） | 有（= maxLsn） | 无 | [Db2Utils.java:178-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L178-L185) |
| 回填 END 判定 | 无 | 有（`toLsn`） | 无 | [Db2StreamFetchTask.java:132](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2StreamFetchTask.java#L132) |
| 流式记录（`getStreamOffset` → `getLsnPosition`） | 有 | 有 | 记录 `sourceOffset` 有则带上（值为 String） | [Db2Utils.java:162-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L162-L175) |
| 流 split 状态（`LsnFactory.newOffset(Map)`） | 有 | 有 | 有则解析为 Long | [LsnFactory.java:32-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L32-L41) |
| `INITIAL_OFFSET` | 有（`"80"`） | 无 | 无 | [LsnOffset.java:31-32](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnOffset.java#L31-L32) |

### 5.2 LsnFactory 与启动模式

`LsnFactory` 继承 base 的 `OffsetFactory`（[LsnFactory.java:29-69](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L29-L69)）：

| 方法 | 行为 | 行号 |
| --- | --- | --- |
| `newOffset(Map<String, String>)` | 解析 `change_lsn`（缺失/`"NULL"` → `Lsn.NULL`）、`commit_lsn`、`event_serial_no`（可选，`Long.valueOf`）构造 `LsnOffset` | [L32-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L32-L41) |
| `newOffset(String filename, Long position)` | 抛 `UnsupportedOperationException` | [L43-47](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L43-L47) |
| `newOffset(Long position)` | 抛 `UnsupportedOperationException` | [L49-53](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L49-L53) |
| `createTimestampOffset(long timestampMillis)` | 抛 `UnsupportedOperationException`（DB2 无时间戳→LSN 映射） | [L55-58](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L55-L58) |
| `createInitialOffset()` | `LsnOffset.INITIAL_OFFSET` | [L60-63](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L60-L63) |
| `createNoStoppingOffset()` | `LsnOffset.NO_STOPPING_OFFSET` | [L65-68](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L65-L68) |

**各形态对启动模式的支持**：

| 形态 | 支持的启动模式 | 解析/校验位置 |
| --- | --- | --- |
| DataStream `Db2SourceBuilder` / 配置工厂 | `initial` / `latest-offset`（`INITIAL` → `snapshot.mode=initial`；`LATEST_OFFSET` → `schema_only`；其他抛 `UnsupportedOperationException`） | [Db2SourceConfigFactory.java:67-76](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L67-L76) |
| Flink SQL 表工厂（`db2-cdc`） | `initial`（默认）/ `latest-offset`；其他值抛 `ValidationException` | [Db2TableSourceFactory.java:245-264](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L245-L264) |
| legacy `Db2Source` | `initial` / `latest-offset`；其他抛 `UnsupportedOperationException` | [Db2Source.java:73-84](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L73-L84) |
| `table` 包内 `StartupOptions`（未被使用） | 仅 `INITIAL` / `LATEST_OFFSET`，其他构造时抛 `UnsupportedOperationException` | [StartupOptions.java:25-74](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/StartupOptions.java#L25-L74) |

- 与 SQL Server 相比，DB2 **没有** `snapshot`（只快照）、`timestamp`（时间戳定位）、`specific-offset`、`committed-offsets`、`earliest-offset`：`Db2SourceConfigFactory` 的 switch 只有两个分支；`LsnFactory` 的 `createTimestampOffset`/`newOffset(filename,pos)`/`newOffset(pos)` 全部抛 `UnsupportedOperationException`；base `StartupOptions` 中 `isStreamOnly()` 的 `EARLIEST_OFFSET`/`COMMITTED_OFFSETS`/`SPECIFIC_OFFSETS`/`TIMESTAMP` 与 `isSnapshotOnly()` 的 `SNAPSHOT` 在 DB2 都无法到达（[StartupOptions.java:143-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/StartupOptions.java#L143-L154)）。
- `initial`：`HybridSplitAssigner` 发现表 → 快照 split 并行读取 + 回填 → 主变更流从 `min(HIGH)+1` 起。
- `latest-offset`：`isStreamOnly()=true` → `StreamSplitAssigner` 直接用 `displayCurrentOffset()`（当前 `getMaxLsn()`）作起点，不做快照；主变更流在 `Db2StreamFetchTask.execute` 里 `preSnapshotCompletion()` 后首轮 `fromLsn = incrementLsn(起点)`（3.4、3.5），即从当前最大 LSN 的下一个 LSN 开始读。
- `debezium.snapshot.mode` 与 `scan.startup.mode` 同时配置时，前者在 `dbzProperties.putAll` 中覆盖后者（2.2）；官方文档明确提醒不要同时使用（[db2-cdc.md:352](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L352)）。若只通过 `debezium.snapshot.mode=initial_only` 之类的属性绕开，仍会受 `Db2StreamingChangeEventSource` 的 `shouldStream()` 影响（`INITIAL_ONLY` 时不流式），但 `StartupOptions` 仍是 `initial`，框架仍会创建快照 split 与主 stream split——属于不支持的组合，避免使用。

### 5.3 Db2OffsetContext 与 Loader

DB2 连接器**没有拷贝** `io.debezium.connector.db2.Db2OffsetContext`，直接使用 `debezium-connector-db2:1.9.8.Final` jar 中的实现（对比 SQL Server 拷贝并打补丁）。以下行为来自 `javap -c` 反编译：

**offset map 键**（`Db2OffsetContext.getOffset()`）：

| 分支 | 写入的键 |
| --- | --- |
| `sourceInfo.isSnapshot()` 为真（快照记录） | `snapshot=true`、`snapshot_completed`（boolean）、`commit_lsn`（字符串，未设置时为 `"NULL"`） |
| 流式分支 | `commit_lsn`、`change_lsn`（可为 null）、`event_serial_no`（`Long`）+ `transactionContext.store(...)` + `incrementalSnapshotContext.store(...)` 附加的键 |

**关键方法**：

- 构造：`Db2OffsetContext(config, TxLogPosition position, boolean snapshot, boolean snapshotCompleted, long eventSerialNo, TransactionContext, IncrementalSnapshotContext)`；`sourceInfo.setCommitLsn(position.getCommitLsn())`、`setChangeLsn(position.getInTxLsn())`；`snapshotCompleted=true` 时调用 `postSnapshotCompletion()`（把 `sourceInfo.snapshot` 设为 false），否则按 `snapshot` 参数设置 `SnapshotRecord.TRUE/FALSE`。
- `getChangePosition()`：`TxLogPosition.valueOf(sourceInfo.getCommitLsn(), sourceInfo.getChangeLsn())`；`TxLogPosition.compareTo` 先比 `commitLsn` 再比 `inTxLsn`；`inTxLsn` 即 DB2 的 `IBMSNAP_INTENTSEQ`（行 LSN）。
- `setChangePosition(TxLogPosition position, int eventCount)`：若新旧 `TxLogPosition` 相等则 `eventSerialNo += eventCount`，否则 `eventSerialNo = eventCount`，然后更新 `sourceInfo` 的 `commitLsn`/`changeLsn`。
- `preSnapshotCompletion()` 只置 `snapshotCompleted=true`；`isSnapshotCompleted()` 返回该字段；`isSnapshotRunning()` = `sourceInfo.isSnapshot() && !snapshotCompleted`。
- `Loader.load(Map<String, ?>)`：读取 `change_lsn`、`commit_lsn`、`snapshot`、`snapshot_completed`、`event_serial_no`，恢复 `TransactionContext.load` 与 `SignalBasedIncrementalSnapshotContext.load(offset, false)`。

**`event_serial_no` 类型不匹配（静态推导，重点）**：

- `Loader.load` 对 `event_serial_no` 的取值是 `Long eventSerialNo = (Long) offset.get("event_serial_no"); if (eventSerialNo == null) eventSerialNo = 0L;`（jar 字节码为 `checkcast java/lang/Long`）。
- Flink CDC 侧 `LsnOffset` 的所有值都是 `String`：`LsnOffset.getOffset()` 返回 `Map<String, String>`，`event_serial_no` 被存为 `String.valueOf(eventSerialNo)`（[LsnOffset.java:46-48](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnOffset.java#L46-L48)）。
- `Db2SourceFetchTaskContext.loadStartingOffsetState` 把 `offset.getOffset()`（`Map<String, String>`）直接交给 `Loader.load`（[Db2SourceFetchTaskContext.java:162-171](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L162-L171)）。因此：
  - 快照 split 用 `INITIAL_OFFSET`（无 `event_serial_no`）→ 正常；
  - 回填 split 起点是 LOW（`currentLsn()`，无 `event_serial_no`）→ 正常；
  - 主变更流**首次启动**起点是 `min(HIGH)` 或 `displayCurrentOffset()`（均无 `event_serial_no`）→ 正常；
  - 主变更流**恢复**时，若 checkpoint 前已处理过流式记录，`StreamSplitState.startingOffset` 含 `"event_serial_no": "N"`（`LsnFactory.newOffset` 解析并保留）→ `Loader.load` 强转 `String` 为 `Long` 抛 `ClassCastException`。
- 对照：SQL Server 连接器在 FLINK-36086 中拷贝 `SqlServerOffsetContext` 并让 `Loader.load` 同时接受 `String` 与 `Long`（[SqlServerOffsetContext.java:174-199](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-sqlserver-cdc/src/main/java/io/debezium/connector/sqlserver/SqlServerOffsetContext.java#L174-L199)），DB2 没有该补丁；`Db2SourceITCase` 的流阶段 failover 在 DML 后 200ms 触发（checkpoint 间隔 1000ms），通常恢复到不含 `event_serial_no` 的旧状态，未暴露该问题。修复方向：拷贝并补丁 `Db2OffsetContext.Loader`，或在 `LsnOffset` 中对该键保持 `Long` 类型（与 SQL Server 保持一致的前者）。

**Schema 变更事件的 offset 解析**：Schema Change 记录由 `JdbcSourceEventDispatcher` 的 `SchemaChangeEventReceiver` 写入队列，其 history record 的 `source` 由 `SchemaChangeEventHandler.parseSource(event)` 生成（[JdbcSourceEventDispatcher.java:186-241](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L186-L241)）；DB2 的 `Db2SchemaChangeEventHandler` 从 `event.getSource()` struct 取 `change_lsn` 与 `commit_lsn` 两个键（不含 `event_serial_no`，对比 SQL Server 取三个键，[Db2SchemaChangeEventHandler.java:37-46](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/handler/Db2SchemaChangeEventHandler.java#L37-L46)）。

---

## 6. Schema Change、类型映射与可读元数据

### 6.1 Source 侧：Db2SchemaChangeEventHandler 与数据库历史

- **历史存储**：`Db2SourceConfigFactory` 设置 `database.history=EmbeddedFlinkDatabaseHistory`、`database.history.instance.name=<UUID>_<subtask>`（2.2）；`Db2SourceFetchTaskContext.configure` 在读取每个 split 前把 split 自带的 `TableChange` 注册进静态 `TABLE_SCHEMAS`（[Db2SourceFetchTaskContext.java:106-110](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L106-L110)），`schema.initializeStorage(); schema.recover(partition, offsetContext)` 让 Debezium 的 `Db2DatabaseSchema` 恢复表结构（[L173-176](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L173-L176)、[EmbeddedFlinkDatabaseHistory.java:58-110](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java#L58-L110)）。`database.history.skip.unparseable.ddl=true` 跳过无法解析的 DDL（[Db2SourceConfigFactory.java:60](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L60)）。
- **表结构发现**：`Db2Dialect.discoverDataCollectionSchemas` → `queryTableSchema` → `Db2Schema.readTableSchema` 用 Debezium `JdbcConnection.readSchema(tables, null, schema, tableFilters, null, false)` 读源表结构并包成 `TableChange(CREATE, table)`（[Db2Schema.java:55-79](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Schema.java#L55-L79)）；结果缓存在 `ConcurrentHashMap<TableId, TableChange>`。
- **流式 schema 变更**：完全依赖 Debezium 1.9.8 的「双 capture 实例」机制（3.5）：同一源表出现两个变更表时，`currentTable.stopLsn = futureTable.startLsn`，事件 `commitseq >= 队首 stopLsn` 时 `migrateTable` 派发 `ALTER`（用 `metadataConnection.getTableSchemaFromTable(newTable)` 读**源表**最新结构）；新捕获表首次发现时派发 `CREATE`（`getTableSchemaFromTable`）。`Db2SchemaChangeEventHandler.parseSource` 只回填 `change_lsn`/`commit_lsn`，使 schema 记录与数据记录共享同类 offset 结构（[Db2SchemaChangeEventHandler.java:37-46](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/handler/Db2SchemaChangeEventHandler.java#L37-L46)）。
- `listOfNewChangeTables` 的 SQL 带 `1=0` 恒为空，所以 3.5 中「检测新 capture 实例」的分支实际不会触发 schema 迁移；迁移只能靠 `getCdcTablesToQuery` 在下一轮/遇到 `stopLsn` 时完成（3.5、4.8）。
- schema 变更记录进入流状态：`IncrementalSourceRecordEmitter.processElement` 对 stream split 状态下的 schema 记录调用 `recordSchema(tableId, tableChange)` 累积到 `StreamSplitState.tableSchemas`，受 `includeSchemaChanges` 决定是否下发（[IncrementalSourceRecordEmitter.java:104-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L104-L112)）。

### 6.2 类型映射：Db2TypeUtils 与 Debezium Db2ValueConverters

需要区分两条链路：

1. **chunk key（split key）类型**：`Db2TypeUtils.fromDbzColumn`，只用于把 chunk key 列映射为 Flink `DataType` 构造 `splitType`（`Db2ChunkSplitter.fromDbzColumn`、`Db2Utils.getSplitType`，3.2.1）。普通列的数据转换不走这里。
2. **表数据列类型**：快照由 Debezium 的 `JdbcConnection.rowToArray` → `TableSchemaBuilder`/`Db2ValueConverters` 生成 Kafka Connect `Struct`，再经 `RowDataDebeziumDeserializeSchema` 转 Flink `RowData`；SQL DDL 只需声明与 Debezium schema 兼容的 Flink SQL 类型（如 `testAllTypes` 中 `TIME_C TIME(0)` 可用，[Db2ConnectorITCase.java:210-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/java/org/apache/flink/cdc/connectors/db2/table/Db2ConnectorITCase.java#L210-L236)）。

[`Db2TypeUtils.convertFromColumn`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2TypeUtils.java#L44-L82) 的映射（注释说明拷贝自 `Db2ValueConverters#converter`）：

| JDBC `Types` | Flink `DataType` |
| --- | --- |
| `CHAR`、`VARCHAR`、`SQLXML`、`CLOB` | `STRING` |
| `BLOB`、`BINARY`、`VARBINARY` | `BYTES` |
| `TINYINT`、`SMALLINT` | `SMALLINT` |
| `INTEGER` | `INT` |
| `BIGINT` | `BIGINT` |
| `FLOAT`、`REAL` | `FLOAT` |
| `DOUBLE` | `DOUBLE` |
| `DECIMAL`、`NUMERIC` | `DECIMAL(column.length(), scale)` |
| `DATE` | `DATE` |
| `TIMESTAMP` | `column.length() >= 0 ? TIMESTAMP(length) : TIMESTAMP()` |
| 其他 | 抛 `UnsupportedOperationException("Don't support DB2 type '%s' yet, jdbcType:'%s'.")` |

`fromDbzColumn` 对非 nullable 列调用 `notNull()`（[L31-38](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2TypeUtils.java#L31-L38)）。

与官方文档类型表（[db2-cdc.md:488-608](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L488-L608)）的差异：

- 官方表列出 `TIME → TIME`、`DBCLOB → BYTES`、`BLOB/CLOB → BYTES`、`VARGRAPHIC/XML → STRING`、`CHAR(n) → CHAR(n)`、`VARCHAR(n) → VARCHAR(n)`、`BINARY(n) → BINARY(n)`、`VARBINARY(n) → VARBINARY(n)`。实际 Flink SQL 列类型由 Debezium `Db2ValueConverters`（继承 `JdbcValueConverters`）结合用户 DDL 决定，`testAllTypes` 期望 `CHAR/CHARACTER/VARCHAR → STRING`、`TIME → TIME(0)`、`TIMESTAMP(9) → TIMESTAMP(9)`（[Db2ConnectorITCase.java:291-296](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/java/org/apache/flink/cdc/connectors/db2/table/Db2ConnectorITCase.java#L291-L296)）。
- `Db2TypeUtils`（chunk key 路径）中 **`TIME` 没有映射分支**：如果拿 `TIME` 列做 chunk key，会在 `convertFromColumn` 的 `default` 抛 `UnsupportedOperationException`；`CLOB` 映射为 `STRING`，而文档写 `BLOB/CLOB/DBCLOB → BYTES`，两者不一致（`Db2TypeUtils` 实际只在 chunk key 路径生效，普通列不受影响）。
- `BOOLEAN`：Debezium 的 DB2 连接器（SQL Replication）不支持 BOOLEAN 列，测试把 `BOOLEAN_C` 注释掉（[Db2ConnectorITCase.java:217-219](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/java/org/apache/flink/cdc/connectors/db2/table/Db2ConnectorITCase.java#L217-L219)、[db2-cdc.md:93-96](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L93-L96)）。
- 缺少 `TIME`、`BOOLEAN` 等分支也意味着 `Db2TypeUtils` 无法覆盖所有 DB2 类型作为 chunk key；默认主键列通常是整型等可映射类型。

### 6.3 可读元数据：Db2ReadableMetaData

`Db2ReadableMetaData`（[L32-124](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2ReadableMetaData.java#L32-L124)）提供 4 个只读元数据列（与官方文档 [db2-cdc.md:305-340](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L305-L340) 一致）：

| key | 类型 | 取值来源 |
| --- | --- | --- |
| `table_name` | `STRING NOT NULL` | `source.table`（`AbstractSourceInfo.TABLE_NAME_KEY`） |
| `schema_name` | `STRING NOT NULL` | `source.schema` |
| `database_name` | `STRING NOT NULL` | `source.db`（DB2 的 `databaseName`） |
| `op_ts` | `TIMESTAMP_LTZ(3) NOT NULL` | `source.timestamp`；快照/回填记录被 `formatMessageTimestamp` 置为 0，因此 `op_ts` 恒为 0（[JdbcSourceFetchTaskContext.java:132-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L132-L160)） |

`Db2TableSource.getMetadataConverters` 按声明的 metadata keys 匹配枚举并转成 `MetadataConverter[]`（[Db2TableSource.java:209-223](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSource.java#L209-L223)）；测试 `testMetadataColumns` 断言快照与流式记录的 `database_name/schema_name/table_name` 均为 `testdb/DB2INST1/PRODUCTS`（[Db2ConnectorITCase.java:446-463](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/java/org/apache/flink/cdc/connectors/db2/table/Db2ConnectorITCase.java#L446-L463)）。

### 6.4 与 Pipeline Connector 的关系

- `flink-cdc-connect/flink-cdc-pipeline-connectors/` 下**没有** DB2 连接器模块，也没有 `db2` 的 `DataSourceFactory` / `EventDeserializer` / `PipelineRecordEmitter` / 类型映射工具。YAML Pipeline 无法直接以 DB2 作为 source；SQL 表源（`flink-cdc-runtime` 的 `TableSource` 转换）与 DataStream 是仅有的使用方式。
- `flink-sql-connector-db2-cdc` 只做打包：依赖 `flink-connector-db2-cdc` 与 `db2jcc`，用 `maven-shade-plugin` 把依赖打进 jar（`*:*` include、对 kafka-clients 做 relocation，[pom.xml:33-90](../flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-db2-cdc/pom.xml#L33-L90)）；模块内只有一个 `DummyDocs` 类用于生成空 javadoc jar 通过 OSS 仓库规则。
- 若要补齐 DB2 Pipeline Connector，最小工作量包括：`Db2DataSourceFactory`（`db2` 标识、表规则 → `databaseList`/`tableList`、merge `debezium.*` 属性）、`Db2EventDeserializer`（Debezium 记录 → CDC `Event`）、`Db2PipelineRecordEmitter`（`CreateTableEvent` 派发策略）、继承 `Db2IncrementalSource<Event>` 的 `Db2PipelineSource` 与 `Db2DataTypeUtils`；目前这些均不存在。

---

## 7. SQL 表工厂与配置

### 7.1 Db2TableSourceFactory 与 Db2TableSource

[`Db2TableSourceFactory`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L58-L299) 实现 `DynamicTableSourceFactory`，SPI 标识 `db2-cdc`（[L60](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L60)）；`META-INF/services/org.apache.flink.table.factories.Factory` 注册该类。

- `requiredOptions`：`hostname`、`database-name`、`table-name`、`username`、`password`（[L207-216](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L207-L216)）。
- `optionalOptions`：`port`（默认 50000）、`server-time-zone`（默认 `UTC`）、`scan.startup.mode`（默认 `initial`）、增量快照/切分/连接池/限速/元数据释放/无界 chunk 优先等 base 选项（[L218-240](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L218-L240)）；`helper.validateExcept(DEBEZIUM_OPTIONS_PREFIX)` 允许 `debezium.*` 透传（[L118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L118)），`getDebeziumProperties` 把 `debezium.` 前缀去掉后放入 `dbzProperties`（[L183](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L183)）。
- 校验逻辑（[L150-170](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L150-L170)）：
  - `scan.incremental.snapshot.enabled=false` 时不允许配置 `scan.rate-limit.records-per-second`（抛 `ValidationException`）；
  - 开启并行快照时要求：`chunk-size > 1`、`fetch-size > 1`、`chunk-meta.group.size > 1`、`connection-pool-size > 1`、`connect-max-retries >= 0`、`distribution-factor-upper >= 1.0`、`distribution-factor-lower ∈ [0, 1]`（后三者用 `checkState`，[L266-298](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L266-L298)）。
- `OptionUtils.printOptions` 会打印脱敏后的连接器配置（[OptionUtils.java:35-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/utils/OptionUtils.java#L35-L41)）。
- `table-name` 的文档描述为「不应包含 schema 名」（[L93-98](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L93-L98)），但官方 DDL 示例与测试都写成 `DB2INST1.PRODUCTS` 形式（[db2-cdc.md:109-122](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L109-L122)）；该值直接作为 `tableList` → `table.include.list`，DB2 的表过滤按 `schema.table` 正则匹配，**实际必须带 schema**（否则 `TableId` 的 schema 不匹配）。
- `Db2TableSource.getScanRuntimeProvider`（[L148-207](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSource.java#L148-L207)）：`enableParallelRead=true` 时用 `Db2SourceBuilder.Db2IncrementalSource`（`SourceProvider`）；否则用 legacy `Db2Source`（`SourceFunctionProvider.of(sourceFunction, false)`，不感知 checkpoint 结束）。`Db2TableSource` 实现 `SupportsReadingMetadata`、`getChangelogMode` 返回 `ChangelogMode.all()`（[L143-146](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSource.java#L143-L146)）。
- `table/StartupOptions.java`（[L25-74](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/StartupOptions.java#L25-L74)）是未被引用的遗留类（表工厂与表源都使用 base 的 `org.apache.flink.cdc.connectors.base.options.StartupOptions`）。

### 7.2 配置项与 DDL 示例

SQL 表工厂实际支持的选项及默认值（`SourceOptions` / `JdbcSourceOptions` + 工厂自有选项）：

| 选项 | 默认值 | 说明 | 定义 |
| --- | --- | --- | --- |
| `connector` | — | 固定 `db2-cdc` | [Db2TableSourceFactory.java:60](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L60) |
| `hostname` / `username` / `password` / `database-name` / `table-name` | 必填 | 连接与捕获范围 | [L62-98](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L62-L98) |
| `port` | `50000` | 端口 | [L68-72](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L68-L72) |
| `server-time-zone` | `UTC` | TIMESTAMP 解释时区 | [L100-104](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L100-L104) |
| `scan.startup.mode` | `initial` | 仅 `initial` / `latest-offset` | [L106-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L106-L112) |
| `scan.incremental.snapshot.enabled` | `true` | 是否走增量快照框架（false 走 legacy） | [SourceOptions.java:28-31](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L28-L31) |
| `scan.incremental.snapshot.chunk.size` | `8096` | split 行数（文档未列出） | [SourceOptions.java:40-43](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L40-L43) |
| `scan.snapshot.fetch.size` | `1024` | 快照 `Statement.setFetchSize`（文档未列出） | [SourceOptions.java:47-50](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L47-L50) |
| `chunk-meta.group.size` | `1000` | split 元数据分组大小 | [SourceOptions.java:84-87](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L84-L87) |
| `chunk-key.even-distribution.factor.lower-bound` / `upper-bound` | `0.05d` / `1000.0d` | 均匀切分判定 | [SourceOptions.java:91-106](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L91-L106) |
| `scan.incremental.snapshot.chunk.key-column` | 无 | chunk key 列（默认主键首列） | [JdbcSourceOptions.java:106-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/JdbcSourceOptions.java#L106-L112) |
| `scan.incremental.close-idle-reader.enabled` | `false` | 快照结束关闭空闲 reader | [SourceOptions.java:116-119](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L116-L119) |
| `scan.incremental.snapshot.backfill.skip` | `false` | 跳过回填（at-least-once） | [SourceOptions.java:126-129](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L126-L129) |
| `scan.incremental.snapshot.unbounded-chunk-first.enabled` | `true` | 优先分配无界 chunk | [SourceOptions.java:155-159](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L155-L159) |
| `scan.incremental.snapshot.metadata.release.enabled` | `false` | 流阶段释放快照元数据 | [SourceOptions.java:141-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L141-L144) |
| `scan.rate-limit.records-per-second` | `-1d` | Flink 2.x 限速 | [JdbcSourceOptions.java:114-117](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/JdbcSourceOptions.java#L114-L117) |
| `connect.timeout` / `connect.max-retries` / `connection.pool.size` | `30s` / `3` / `20` | 连接参数 | [JdbcSourceOptions.java:86-102](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/JdbcSourceOptions.java#L86-L102) |
| `debezium.*` | 无 | 透传 Debezium 属性 | [L118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L118) |

> 官方文档 [db2-cdc.md:128-303](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L128-L303) 的选项表遗漏了 `scan.incremental.snapshot.chunk.size` 与 `scan.snapshot.fetch.size`（两者都在 `optionalOptions` 中，[L224-227](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L224-L227)），且 `server-time-zone` 默认值文档写 `(none)` 实为 `UTC`。

Flink SQL DDL 示例（[db2-cdc.md:104-122](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L104-L122)、[db2-tutorial.md:100-116](../docs/content/docs/connectors/flink-sources/tutorials/db2-tutorial.md#L100-L116)）：

```sql
CREATE TABLE products (
    ID INT NOT NULL,
    NAME STRING,
    DESCRIPTION STRING,
    WEIGHT DECIMAL(10,3),
    PRIMARY KEY(ID) NOT ENFORCED
) WITH (
    'connector' = 'db2-cdc',
    'hostname' = 'localhost',
    'port' = '50000',
    'username' = 'db2inst1',
    'password' = 'admin',
    'database-name' = 'TESTDB',
    'table-name' = 'DB2INST1.PRODUCTS'
);
```

DataStream 示例：legacy 形式用 `Db2Source.<String>builder()...deserializer(new JsonDebeziumDeserializationSchema()).build()` 得到 `DebeziumSourceFunction<String>`（[db2-cdc.md:354-389](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L354-L389)）；增量快照形式用 `new Db2SourceBuilder().hostname(...).databaseList(...).tableList(...).startupOptions(StartupOptions.initial()).deserializer(...).build()` 得到 `Db2IncrementalSource<String>`，再 `env.fromSource(source, WatermarkStrategy.noWatermarks(), "Db2IncrementalSource")`（[db2-cdc.md:391-429](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L391-L429)）。

### 7.3 启动读取位置与 legacy 对比

| 维度 | 增量快照框架（`scan.incremental.snapshot.enabled=true`） | legacy（`false`） |
| --- | --- | --- |
| 入口 | `Db2SourceBuilder.Db2IncrementalSource`（`JdbcIncrementalSource`） | `Db2Source` → `DebeziumSourceFunction` |
| 启动模式 | `initial` / `latest-offset`；`snapshot`/`timestamp` 均不支持 | `initial` / `latest-offset` |
| 快照并行 | 支持（按 split 切分、多 subtask） | 单线程 Debezium 快照 |
| 回填/水位 | 有（Watermark Signal） | 无（Debezium 快照后直接从快照位点继续流式，不产生回填） |
| 状态化历史 | `EmbeddedFlinkDatabaseHistory`（split 携带） | `DebeziumSourceFunction` 覆盖为 `FlinkDatabaseSchemaHistory`/`FlinkDatabaseHistory` |
| 限速 / 元数据释放 / close-idle-reader | 支持 | 不支持（表工厂校验 rate-limit 组合） |
| 校验 | 无 Validator；依赖运行期 Debezium 报错 | `Validator.getDefaultValidator()`（基本不校验） |
| 与表工厂的关系 | 默认路径（`SourceProvider`） | `SourceFunctionProvider.of(sourceFunction, false)` |

（对照：[Db2TableSource.java:163-206](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSource.java#L163-L206)、[Db2TableSourceFactory.java:150-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L150-L160)、[Db2Source.java:39-88](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L39-L88)）

---

## 8. 前置条件与注意事项

- **启用 DB2 SQL Replication（ASNCDC）**：需要按 Debezium DB2 文档安装/配置 Capture 过程（官方文档直接指向 Debezium：[db2-cdc.md:84-88](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L84-L88)）。测试镜像的做法：编译 `asncdc` 例程、bind `db2schema.bnd`、创建 `ASNCDC` UDF 与表（`asncdctables.sql`、`asncdc_UDF.sql`、`asncdcaddremove.sql`），启动 `asncdc` 服务；每个待捕获表要 `CALL ASNCDC.ADDTABLE('SCHEMA','TABLE')` 并 `VALUES ASNCDCSERVICES('reinit','asncdc')`（[db2_server/dbsetup.sh](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/resources/db2_server/dbsetup.sh)、[customers.sql:46-50](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/resources/db2_server/customers.sql#L46-L50)）。DB2 服务重启后需要重新拉起 `asncdc`（应用直接报错见 4.9）。
- **驱动与许可**：JDBC 驱动 `com.ibm.db2.jcc:db2jcc:db2jcc4` 是 IPLA 许可，官方文档提示不能随预构建包分发、需手动加入 `<FLINK_HOME>/lib/`（[db2-cdc.md:60-82](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L60-L82)）；`flink-connector-db2-cdc` 模块自身带 `db2jcc` 依赖（[pom.xml:73-77](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/pom.xml#L73-L77)），`flink-sql-connector-db2-cdc` 通过 shade 打包。教程 Docker 镜像使用 `ruanhang/db2-cdc-demo:v1`（[db2-tutorial.md:33-44](../docs/content/docs/connectors/flink-sources/tutorials/db2-tutorial.md#L33-L44)）。
- **版本**：官方仅列出 DB2 11.5、驱动 11.5.0.0（[db2-cdc.md:33-37](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L33-L37)）；测试基于 `icr.io/db2_community/db2:11.5.9.0` 自定义镜像（`db2_server/Dockerfile`）。
- **单库限制**：`database.dbname = databaseList.get(0)`（[Db2SourceConfigFactory.java:61](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L61)），JDBC URL 与表发现也都只针对这一个库。
- **BOOLEAN 列**：DB2 SQL Replication 不支持，含 BOOLEAN 列的表无法流式 CDC，只能快照；考虑改用其他类型（[db2-cdc.md:93-96](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L93-L96)）。
- **主键与 chunk key**：
  - 切分器（`JdbcChunkUtils.getSplitColumn`）与读取器（`Db2Utils.getSplitColumn`）规则不一致：前者允许任意列/无主键（需配 `chunk.key-column`），后者要求表有主键且 chunk key 属于主键，否则在回填合并 / `shouldEmit` 的 split key 优化分支抛 `ValidationException`（3.2.1、4.4、4.5）。官方 SQL 文档宣称 3.4.0 起支持无主键表并按 `chunk.key-column` 语义给出 Warning（[db2-cdc.md:451-485](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L451-L485)），与源码存在出入；无主键表仅在无快照窗口 DML / `backfill.skip=true` 等路径可能工作（测试未覆盖无主键表）。
  - 非主键 chunk key 的官方 Warning（同一行在相邻 split 间移动导致两条不同版本）仍然成立；并且源码还会使这种配置在快照窗口内有 DML 时直接失败。
- **不等长切分但每块完整**：切分 SQL 的 `FETCH FIRST n ROWS ONLY` 把第 n 行的值作为开区间上界，有界块约 `n-1` 行、尾块包含剩余行（3.2.1）；均匀/不均匀判定由 `(MAX-MIN+1)/rowCount` 与 `[0.05, 1000]` 决定。
- **大小写**：`Db2Dialect.isDataCollectionIdCaseSensitive` 返回 `true`，`SYSCAT` 返回的表名/列名为大写（测试注释强调 DDL 需用大写，[Db2ConnectorITCase.java:211-212](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/test/java/org/apache/flink/cdc/connectors/db2/table/Db2ConnectorITCase.java#L211-L212)）；`Db2Utils` 生成的扫描 SQL 用双引号引用标识符，chunk key 列名大小写必须与库中一致。
- **CDC 变更表清理**：ASNCDC Capture 会按保留策略清理变更表数据；作业长时间停机或回填读的 LSN 过于陈旧时，查询可能因行被清掉而漏数据（无像 SQL Server 313 那样显式检测），或者变更表被重建报 `SQL0204N` 直接失败（4.9）。`scan.rate-limit.records-per-second` 在流阶段限速也可能让连接器落后于清理窗口（官方文档同样给出告警，[db2-cdc.md:291-300](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L291-L300)）。
- **schema 变更**：依赖「同一源表出现两个 capture 实例」的手工机制（`ASNCDC.ADDTABLE` 重新注册会生成新的变更表），`getCdcTablesToQuery` 用 `startLsn`（实际取自 `CD_NEW_SYNCHPOINT`）区分新旧实例并用 `stopLsn` 截断旧实例；`listOfNewChangeTables` 恒为空，不会自动发现新 capture。变更表命名用 `schema_table`（3.6），列删除/重命名后旧事件按旧 schema 解析，`database.history.skip.unparseable.ddl=true` 只跳过解析不了的 DDL（[Db2SourceConfigFactory.java:60](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L60)）。
- **可恢复性风险**：流 split 状态含 `event_serial_no` 字符串时，Debezium 原版 `Db2OffsetContext.Loader` 强转 `Long` 抛 `ClassCastException`（4.7、5.3，SQL Server 已在 FLINK-36086 修补，DB2 未修补）；另外回填首轮 `currentMaxLsn > HIGH` 时 `(HIGH, currentMaxLsn]` 的事件可能既被回填合并又被主变更流下发，造成重复（4.4、4.8）。两者均属静态推导，当前测试未覆盖。
- **不支持的能力**：没有 Pipeline Connector（6.4）；不支持 `snapshot`（只快照）、`timestamp`、`specific-offset`、`committed-offsets`、`earliest-offset` 启动模式；不支持新增表扫描（`scanNewlyAddedTableEnabled` 硬编码 `false`，[Db2SourceConfig.java:88](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfig.java#L88)）；`Db2TypeUtils` 不支持 `TIME` 等类型作为 chunk key（6.2）。
- **凭据与日志**：`OptionUtils.printOptions` 通过 `ConfigurationUtils.hideSensitiveValues` 脱敏打印（[OptionUtils.java:35-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/utils/OptionUtils.java#L35-L41)）；`table.include.list` 最终写成 `schema.table` 形式，`table-name` 必须带 schema（7.1）。

---

## 9. 源码索引

| 文件 | 作用 | 关键行 |
| --- | --- | --- |
| [`Db2Source.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java) | legacy SourceFunction 构建器 | [L32-136](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/Db2Source.java#L32-L136) |
| [`Db2SourceBuilder.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java) | 增量快照 Source 构建器 | [L41-286](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/Db2SourceBuilder.java#L41-L286) |
| [`Db2SourceConfigFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java) | Debezium 属性与 `snapshot.mode` 映射 | [L33-111](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfigFactory.java#L33-L111) |
| [`Db2SourceConfig.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfig.java) | Source 配置、`Db2ConnectorConfig` | [L34-98](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/config/Db2SourceConfig.java#L34-L98) |
| [`Db2Dialect.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java) | 方言：连接/表发现/切分/FetchTask/当前 LSN | [L53-183](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Dialect.java#L53-L183) |
| [`Db2ChunkSplitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2ChunkSplitter.java) | DB2 切分钩子 | [L39-70](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2ChunkSplitter.java#L39-L70) |
| [`Db2Schema.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Schema.java) | 表结构查询与缓存 | [L36-80](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2Schema.java#L36-L80) |
| [`Db2PooledDataSourceFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2PooledDataSourceFactory.java) | JDBC URL 模板 | [L24-35](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/dialect/Db2PooledDataSourceFactory.java#L24-L35) |
| [`Db2Utils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java) | 行数估算/切分 SQL/扫描 SQL/LSN 工具 | [L62-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L62-L185)、[L188-399](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2Utils.java#L188-L399) |
| [`Db2ConnectionUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2ConnectionUtils.java) | 连接创建与表发现 | [L37-83](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2ConnectionUtils.java#L37-L83) |
| [`Db2TypeUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2TypeUtils.java) | chunk key 的 Flink `DataType` 映射 | [L28-83](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/utils/Db2TypeUtils.java#L28-L83) |
| [`LsnOffset.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnOffset.java) | LSN 位点模型与比较 | [L29-95](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnOffset.java#L29-L95) |
| [`LsnFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java) | 位点工厂 | [L29-69](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/offset/LsnFactory.java#L29-L69) |
| [`Db2ScanFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java) | 快照扫描 + 有界回填任务 | [L60-348](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2ScanFetchTask.java#L60-L348) |
| [`Db2StreamFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2StreamFetchTask.java) | 流式/回填读取与 END 判定 | [L47-177](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2StreamFetchTask.java#L47-L177) |
| [`Db2SourceFetchTaskContext.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java) | FetchTask 上下文（双连接/队列/dispatcher） | [L70-317](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/fetch/Db2SourceFetchTaskContext.java#L70-L317) |
| [`Db2SchemaChangeEventHandler.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/handler/Db2SchemaChangeEventHandler.java) | Schema Change source info 解析 | [L35-47](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/source/handler/Db2SchemaChangeEventHandler.java#L35-L47) |
| [`Db2StreamingChangeEventSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java) | Debezium 1.9.8 拷贝：CDC 主循环、双 capture 实例、`afterHandleLsn` | [L60-502](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2StreamingChangeEventSource.java#L60-L502) |
| [`Db2Connection.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java) | Debezium 1.9.8 拷贝：最大 LSN/变更表查询/schema 读取 | [L40-604](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/io/debezium/connector/db2/Db2Connection.java#L40-L604) |
| [`Db2TableSourceFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java) | SQL 表工厂（`db2-cdc`） | [L58-299](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSourceFactory.java#L58-L299) |
| [`Db2TableSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSource.java) | SQL 表源（增量/legacy 二选一） | [L53-345](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2TableSource.java#L53-L345) |
| [`Db2ReadableMetaData.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2ReadableMetaData.java) | 可读元数据枚举 | [L32-124](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/Db2ReadableMetaData.java#L32-L124) |
| [`StartupOptions.java`（table，未使用）](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/StartupOptions.java) | 遗留枚举包装 | [L25-74](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/table/StartupOptions.java#L25-L74) |
| [`OptionUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/utils/OptionUtils.java) | 配置脱敏打印 | [L28-42](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-db2-cdc/src/main/java/org/apache/flink/cdc/connectors/db2/utils/OptionUtils.java#L28-L42) |
| [`flink-sql-connector-db2-cdc/pom.xml`](../flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-db2-cdc/pom.xml) | SQL 打包模块（shade + db2jcc） | [L28-90](../flink-cdc-connect/flink-cdc-source-connectors/flink-sql-connector-db2-cdc/pom.xml#L28-L90) |
| [`AbstractScanFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java) | 快照低/高水位与回填模板 | [L36-216](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L36-L216) |
| [`HybridSplitAssigner.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java) | `createStreamSplit`（min/max HIGH） | [L296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350) |
| [`StreamSplitAssigner.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/StreamSplitAssigner.java) | stream-only 启动位点 | [L170-210](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/StreamSplitAssigner.java#L170-L210) |
| [`JdbcSourceChunkSplitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java) | 均匀/不均匀切分公共实现 | [L105-140](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L105-L140)、[L334-537](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L334-L537) |
| [`JdbcChunkUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/utils/JdbcChunkUtils.java) | `getSplitColumn`（切分器侧任意列规则） | [L110-138](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/utils/JdbcChunkUtils.java#L110-L138) |
| [`IncrementalSourceScanFetcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java) | 回填合并 `pollWithBuffer` / `pollWithoutBuffer` | [L115-201](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L115-L201)、[L264-277](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L264-L277) |
| [`IncrementalSourceStreamFetcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java) | 增量过滤 `shouldEmit` / 纯流阶段 | [L88-94](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L88-L94)、[L190-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L285) |
| [`IncrementalSourceRecordEmitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java) | HIGH 入状态、位点推进、事件下发 | [L84-161](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L84-L161) |
| [`JdbcSourceFetchTaskContext.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java) | 默认 `isRecordBetween` / split key / `rewriteOutputBuffer` / `formatMessageTimestamp` | [L75-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L75-L160) |
| [`JdbcSourceEventDispatcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java) | 水位入队、Schema Change 历史记录封装 | [L186-255](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L186-L255) |
| [`Offset.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/offset/Offset.java) | `isAfter` / `isAtOrAfter` 等比较封装 | [L67-81](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/offset/Offset.java#L67-L81) |
| [`StreamSplitState.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/StreamSplitState.java) | 流 split 状态（startingOffset/tableSchemas） | [L32-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/StreamSplitState.java#L32-L78) |
| [`EmbeddedFlinkDatabaseHistory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java) | 状态化数据库历史 | [L46-159](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/EmbeddedFlinkDatabaseHistory.java#L46-L159) |
| [`IncrementalSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java) | base 枚举器/Reader 创建、大小写敏感传入 | [L125-215](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L125-L215) |
| [`StartupOptions.java`（base）](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/StartupOptions.java) | 启动模式判定 | [L143-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/StartupOptions.java#L143-L154) |
| [`SourceOptions.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java) | 增量快照默认值 | [L28-167](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L28-L167) |
| [`JdbcSourceOptions.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/JdbcSourceOptions.java) | JDBC 选项默认值 | [L29-121](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/JdbcSourceOptions.java#L29-L121) |
| [`flink-sources/db2-cdc.md`](../docs/content/docs/connectors/flink-sources/db2-cdc.md) | 官方 SQL Source 文档（选项/元数据/类型表/无主键警告） | [L33-96](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L33-L96)、[L128-303](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L128-L303)、[L305-608](../docs/content/docs/connectors/flink-sources/db2-cdc.md#L305-L608) |
| [`flink-sources/tutorials/db2-tutorial.md`](../docs/content/docs/connectors/flink-sources/tutorials/db2-tutorial.md) | 官方 DB2 → Elasticsearch 教程 | [L27-160](../docs/content/docs/connectors/flink-sources/tutorials/db2-tutorial.md#L27-L160) |

**测试覆盖速览**（供对照源码行为）：

- `Db2SourceTest`：legacy `Db2Source` + `DebeziumSourceFunction`（`testConsumingAllEvents`：快照、INSERT、改主键产生 DELETE+INSERT、UPDATE、ALTER ADD COLUMN；`testCheckpointAndRestore`：快照不可 checkpoint、流式 checkpoint 恢复）。
- `Db2SourceITCase`：增量快照框架（单/多并行度、TM/JM failover 快照与流阶段、`skipSnapshotBackfill=true`）。
- `Db2ConnectorITCase`：SQL 表源，参数化 `incrementalSnapshot=true/false`（`testConsumingAllEvents`、`testAllTypes`、`testStartupFromLatestOffset`、`testMetadataColumns`）。
- `Db2TableSourceFactoryTest`：必填/可选选项、非法端口、未知选项、元数据列、`scan.rate-limit` 需开启增量快照。
- `Db2ParallelSourceExampleTest`：`@Disabled` 的手动用例（增量快照 Source 示例）。
- 未覆盖：快照窗口内并发 DML 的回填合并与冲突边界（4.4/4.6）、无主键 / 非主键 chunk key（3.2.1）、schema 变更（双 capture 实例）、流阶段 checkpoint 含 `event_serial_no` 后的恢复（4.7/5.3）、`TIME` 等作为 chunk key（6.2）。
