---
title: "Flink CDC Oracle 连接器详细解析"
date: 2026-12-24T22:01:44+08:00
lastmod: 2026-12-24T22:01:44+08:00
draft: false
categories: ["Flink CDC"]
tags: ["Flink CDC", "Oracle", "CDC", "源码"]
series: ["Flink CDC 连接器源码解析"]
order: 3
ShowToc: false
---
> **文档编号**：v7（2026-12-20）
> **代码基线**：`apache/flink-cdc` `master` 分支 commit `ddae637af`（3.8-SNAPSHOT）
> **覆盖范围**：`flink-connector-oracle-cdc`（Source Connector）与 `flink-cdc-pipeline-connector-oracle`（Pipeline Connector），以及其复用的 `flink-cdc-base` 公共框架
> **引用约定**：文中链接为相对 `notes/` 的仓库路径，行号基于上述 commit；代码节选中 `// ...` 表示省略了分支、日志或异常处理

| 版本 | 日期 | 说明 |
| --- | --- | --- |
| v1 | 2026-12-19 | 首版：基于源码梳理 Oracle Source / Pipeline 连接器架构与实现 |
| v2 | 2026-12-19 | 详细扩写 4.3 节 Watermark Signal 算法：信号事件、队列、生命周期、LogMiner 回填与 SCN 有界读取、ROWID 过滤特判、边界语义与排障 |
| v3 | 2026-12-19 | 4.3 节新增 4.3.10：LOW / HIGH 位点的精确读取时机对照（含调用点与查询方式） |
| v4 | 2026-12-19 | 4.3 节新增 4.3.11：一致性算法的作用范围（split 级水位、表级+split 级过滤、Source 级协调、作业级 checkpoint） |
| v5 | 2026-12-20 | 4.3 节新增 4.3.12：Oracle 无主键表与 ROWID 的关系（chunk key 选择规则、官方语义与警告、与 MySQL 无主键合并逻辑的差异及 null key 风险） |
| v6 | 2026-12-20 | 4.1 节新增 4.1.1–4.1.5：快照切分具体 SQL 示例（前置查询、ROWID 不均匀切分、均匀切分、非 ROWID 不均匀切分、快照扫描模板与源码注意点） |
| v7 | 2026-12-20 | 4.1 节新增 4.1.6：均匀拆分与不均匀拆分的判定、对比与示例（默认 ROWID 不均匀 vs 数值 chunk key 均匀） |

## 目录

- [1. 概述与模块定位](#1-概述与模块定位)
  - [1.1 两种形态](#11-两种形态)
  - [1.2 核心类总览](#12-核心类总览)
- [2. Source Connector 架构](#2-source-connector-架构)
  - [2.1 入口类：OracleSource 与 OracleIncrementalSource](#21-入口类oraclesource-与-oracleincrementalsource)
  - [2.2 OracleDialect](#22-oracledialect)
  - [2.3 OracleSourceFetchTaskContext](#23-oraclesourcefetchtaskcontext)
- [3. LogMiner 流式读取](#3-logminer-流式读取)
  - [3.1 OracleStreamFetchTask 与 RedoLogSplitReadTask](#31-oraclestreamfetchtask-与-redologsplitreadtask)
  - [3.2 EventProcessorFactory 与三种 LogMiner buffer](#32-eventprocessorfactory-与三种-logminer-buffer)
  - [3.3 有界读取：reachEndingOffset](#33-有界读取reachendingoffset)
- [4. 快照读取、ROWID 切分与回填](#4-快照读取rowid-切分与回填)
  - [4.1 OracleChunkSplitter](#41-oraclechunksplitter)
    - [4.1.1 切分列选择与前置查询](#411-切分列选择与前置查询)
    - [4.1.2 不均匀切分 SQL 与 ROWID 示例](#412-不均匀切分-sql-与-rowid-示例)
    - [4.1.3 均匀切分示例](#413-均匀切分示例)
    - [4.1.4 非 ROWID 不均匀切分示例](#414-非-rowid-不均匀切分示例)
    - [4.1.5 快照读取 SQL 模板与源码注意点](#415-快照读取-sql-模板与源码注意点)
    - [4.1.6 均匀拆分与不均匀拆分示例](#416-均匀拆分与不均匀拆分示例)
  - [4.2 OracleScanFetchTask](#42-oraclescanfetchtask)
  - [4.3 Watermark Signal 算法：快照与 Redo Log 一致性](#43-watermark-signal-算法快照与-redo-log-一致性)
    - [4.3.1 问题背景与核心思想](#431-问题背景与核心思想)
    - [4.3.2 信号事件与队列机制](#432-信号事件与队列机制)
    - [4.3.3 快照 split 的完整生命周期](#433-快照-split-的完整生命周期)
    - [4.3.4 回填合并与 Oracle 特有处理](#434-回填合并与-oracle-特有处理)
    - [4.3.5 增量过滤：shouldEmit 与 ROWID 特判](#435-增量过滤shouldemit-与-rowid-特判)
    - [4.3.6 完整示例：快照期间的并发 UPDATE](#436-完整示例快照期间的并发-update)
    - [4.3.7 Checkpoint 与状态恢复](#437-checkpoint-与状态恢复)
    - [4.3.8 边界情况与一致性语义](#438-边界情况与一致性语义)
    - [4.3.9 排障速查](#439-排障速查)
    - [4.3.10 LOW 与 HIGH 的精确读取时机](#4310-low-与-high-的精确读取时机)
    - [4.3.11 作用范围：split 级、表级与作业级](#4311-作用范围split-级表级与作业级)
    - [4.3.12 Oracle 无主键表与 ROWID 的关系](#4312-oracle-无主键表与-rowid-的关系)
- [5. Offset：SCN](#5-offsetscn)
  - [5.1 RedoLogOffset](#51-redologoffset)
  - [5.2 RedoLogOffsetFactory 的约束](#52-redologoffsetfactory-的约束)
- [6. Schema Change 处理](#6-schema-change-处理)
  - [6.1 Source 侧 OracleSchemaChangeEventHandler](#61-source-侧-oracleschemachangeeventhandler)
  - [6.2 OracleEventDeserializer 与 OracleAntlrDdlParser](#62-oracleeventdeserializer-与-oracleantlrddlparser)
  - [6.3 OraclePipelineRecordEmitter](#63-oraclepipelinerecordemitter)
- [7. Pipeline Connector 配置与示例](#7-pipeline-connector-配置与示例)
  - [7.1 OracleDataSource 与 OracleTableSourceReader](#71-oracledatasource-与-oracletablesourcereader)
  - [7.2 配置项与 YAML 示例](#72-配置项与-yaml-示例)
  - [7.3 启动读取位置](#73-启动读取位置)
- [8. 前置条件与注意事项](#8-前置条件与注意事项)
- [9. 源码索引](#9-源码索引)

---

## 1. 概述与模块定位

### 1.1 两种形态

| 形态 | 模块目录 | 入口类 | 适用 API |
| --- | --- | --- | --- |
| Source Connector（经典） | `flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc` | [`org.apache.flink.cdc.connectors.oracle.OracleSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/OracleSource.java#L35-L44)（基于 `DebeziumSourceFunction`） | 旧版 DataStream Source |
| Source Connector（增量快照框架） | 同上 | [`OracleSourceBuilder.OracleIncrementalSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleSourceBuilder.java#L292-L305) | DataStream / FLIP-27 Source |
| SQL 打包模块 | `flink-sql-connector-oracle-cdc` | SQL 侧封装 | Flink SQL Connector |
| Pipeline Connector | `flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle` | [`OracleDataSource`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSource.java#L46) | YAML Pipeline |

Pipeline 模块依赖 `flink-connector-oracle-cdc`（见 [pom.xml:154-155](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/pom.xml#L154-L155)）。Flink SQL 表源侧同样使用 `OracleSourceBuilder.OracleIncrementalSource`（[OracleTableSource.java:179](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/table/OracleTableSource.java#L179)）。

```mermaid
flowchart LR
    subgraph BASE["flink-cdc-base"]
        B1["JdbcIncrementalSource / IncrementalSource"] --> B2["HybridSplitAssigner<br/>IncrementalSourceEnumerator"]
        B1 --> B3["IncrementalSourceReader + SplitReader"]
        B3 --> B4["ScanFetcher / StreamFetcher"]
    end
    subgraph ORA["flink-connector-oracle-cdc"]
        D["OracleDialect"] --> F1["OracleScanFetchTask<br/>JDBC 快照 + Redo 回填"]
        D --> F2["OracleStreamFetchTask<br/>LogMinerStreamingChangeEventSource"]
        F2 --> EP["EventProcessorFactory<br/>MEMORY / INFINISPAN"]
        O["RedoLogOffsetFactory + RedoLogOffset(SCN)"]
        C["OracleSourceFetchTaskContext<br/>LogMinerOracleOffsetContextLoader"]
    end
    subgraph PIPE["flink-cdc-pipeline-connector-oracle"]
        P1["OracleDataSource"] --> P2["OracleTableSourceReader<br/>extends OracleIncrementalSource"]
        P2 --> P3["OraclePipelineRecordEmitter"]
        P4["OracleEventDeserializer<br/>OracleAntlrDdlParser"] --> P3
    end
    P2 --> B1
    D --> B4
```

### 1.2 核心类总览

| 角色 | 类 | 说明 |
| --- | --- | --- |
| Source 构建器 | [`OracleSourceBuilder`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleSourceBuilder.java#L43) | `@Internal`，`build()` 生成 `OracleIncrementalSource` |
| Source 入口 | [`OracleSourceBuilder.OracleIncrementalSource`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleSourceBuilder.java#L292-L305) | 继承 `JdbcIncrementalSource`，未重写枚举器/读取器创建逻辑 |
| 方言 | [`OracleDialect`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L54) | 实现 `JdbcDataSourceDialect` |
| 快照切分 | [`OracleChunkSplitter`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L46) | 继承 `JdbcSourceChunkSplitter`，默认以 ROWID 切分 |
| 快照任务 | [`OracleScanFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L60) | JDBC 快照 + Redo Log 回填 |
| 流式任务 | [`OracleStreamFetchTask`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleStreamFetchTask.java#L44) | 包装 LogMiner 流式读取 |
| LogMiner 处理 | [`EventProcessorFactory`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L52) | 按 buffer 类型创建增强的 LogMinerEventProcessor |
| 任务上下文 | [`OracleSourceFetchTaskContext`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L78) | 构建 Debezium schema、LogMiner offset loader、dispatcher |
| 位点 | [`RedoLogOffset`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffset.java#L31) / [`RedoLogOffsetFactory`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffsetFactory.java#L26) | SCN / commit_scn / lcr_position |
| Schema 变更钩子 | [`OracleSchemaChangeEventHandler`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/handler/OracleSchemaChangeEventHandler.java#L34) | 从 SchemaChangeEvent 中提取 SCN |
| Pipeline 入口 | [`OracleDataSource`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSource.java#L46) | 实现 `DataSource` |
| Pipeline 读取器 | [`OracleTableSourceReader`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OracleTableSourceReader.java#L41-L69) | 继承 `OracleIncrementalSource`，替换 Emitter |
| Pipeline 反序列化 | [`OracleEventDeserializer`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleEventDeserializer.java#L56) | DDL 交给 `OracleAntlrDdlParser` |
| Pipeline Emitter | [`OraclePipelineRecordEmitter`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OraclePipelineRecordEmitter.java#L53) | 管理 `CreateTableEvent` 发射时机 |

---

## 2. Source Connector 架构

### 2.1 入口类：OracleSource 与 OracleIncrementalSource

**经典入口 `org.apache.flink.cdc.connectors.oracle.OracleSource`**（[OracleSource.java:35-199](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/OracleSource.java#L35-L199)）：

- 构建 `DebeziumSourceFunction`，`database.server.name` 固定为 `oracle_logminer`（[L37](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/OracleSource.java#L37)），默认端口 1521（[L46](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/OracleSource.java#L46)）
- 强制设置 `internal.log.mining.transaction.snapshot.boundary.mode=all`，注释说明这是为了在快照切到流式读取时不丢事务（[L170-171](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/OracleSource.java#L170-L171)）
- 启动模式只支持 `INITIAL`（映射 `snapshot.mode=initial`）与 `LATEST_OFFSET`（映射 `snapshot.mode=schema_only`），其他模式抛 `UnsupportedOperationException`（[L173-184](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/OracleSource.java#L173-L184)）

**增量快照入口 `OracleSourceBuilder.OracleIncrementalSource`**（[OracleSourceBuilder.java:42-305](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleSourceBuilder.java#L42-L305)）：

```java
// OracleSourceBuilder.java:284-305（节选）
public OracleIncrementalSource<T> build() {
    this.offsetFactory = new RedoLogOffsetFactory();
    this.dialect = new OracleDialect();
    return new OracleIncrementalSource<T>(
            configFactory, checkNotNull(deserializer), offsetFactory, dialect);
}

public static class OracleIncrementalSource<T> extends JdbcIncrementalSource<T> {
    // ... 仅重写静态 builder()
}
```

- `OracleIncrementalSource` 没有重写 `createEnumerator` / `createReader`，枚举器、分配器、Reader、SplitReader 全部来自 `flink-cdc-base`（[JdbcIncrementalSource.java:32](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/jdbc/JdbcIncrementalSource.java#L32)、[IncrementalSource.java:146-207](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L146-L207)），数据库差异完全由 `OracleDialect` + `RedoLogOffsetFactory` 注入
- `OracleSourceBuilder` 提供 `hostname` / `url` / `port` / `databaseList` / `schemaList` / `tableList` / `username` / `password` / `serverTimeZone` / `splitSize` / `splitMetaGroupSize` / 分布因子 / `releaseSnapshotMetadataEnabled` 等构建方法（[OracleSourceBuilder.java:50-277](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleSourceBuilder.java#L50-L277)）
- `OracleSourceOptions` 仅定义 `url`（无默认值）与 `port`（默认 1521），其余选项继承 `JdbcSourceOptions`（[OracleSourceOptions.java:25-39](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/config/OracleSourceOptions.java#L25-L39)）
- `OracleSourceConfigFactory` 把 Debezium 的 database history 换成 Flink 内嵌的 `EmbeddedFlinkDatabaseHistory`，并设置 `database.history.skip.unparseable.ddl=true` 与 `database.history.refer.ddl=true`（[OracleSourceConfigFactory.java:77-84](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/config/OracleSourceConfigFactory.java#L77-L84)）

### 2.2 OracleDialect

`OracleDialect` 实现 `JdbcDataSourceDialect`（[OracleDialect.java:54-168](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L54-L168)）：

| 方法 | 行为 | 行号 |
| --- | --- | --- |
| `displayCurrentOffset` | 调用 `OracleConnectionUtils.currentRedoLogOffset(jdbcConnection)` 获取当前 SCN 位点 | [L67-73](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L67-L73) |
| `isDataCollectionIdCaseSensitive` | Oracle 11 返回 `true`，其他版本返回 `false`（通过 `OracleSourceConnection.getOracleVersion().getMajor()` 判断） | [L76-83](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L76-L83) |
| `openJdbcConnection` | 通过 `OracleConnectionUtils.createOracleConnection` 打开连接 | [L86-89](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L86-L89) |
| `createChunkSplitter` | 返回 `OracleChunkSplitter` | [L92-101](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L92-L101) |
| `getPooledDataSourceFactory` | 返回 `OraclePooledDataSourceFactory` | [L104-106](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L104-L106) |
| `discoverDataCollections` | 调用 `OracleConnectionUtils.listTables(jdbc, tableFilters)` | [L109-117](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L109-L117) |
| `discoverDataCollectionSchemas` | 逐表通过 `OracleSchema` 查询结构 | [L120-136](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L120-L136) |
| `queryTableSchema` | 懒初始化 `OracleSchema` 并查询表结构 | [L139-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L139-L144) |
| `createFetchTaskContext` | 返回 `OracleSourceFetchTaskContext` | [L147-149](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L147-L149) |
| `createFetchTask` | snapshot → `OracleScanFetchTask`；stream → `OracleStreamFetchTask` | [L152-158](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L152-L158) |
| `isIncludeDataCollection` | 按 table filter 判断表是否被捕获 | [L161-167](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L161-L167) |

与 Postgres 不同，`OracleDialect` 没有复制槽的概念，也未实现 `notifyCheckpointComplete`；增量位点只保存在 Flink 状态（split state / checkpoint）中。

```java
// OracleDialect.java:152-158
@Override
public FetchTask<SourceSplitBase> createFetchTask(SourceSplitBase sourceSplitBase) {
    if (sourceSplitBase.isSnapshotSplit()) {
        return new OracleScanFetchTask(sourceSplitBase.asSnapshotSplit());
    } else {
        return new OracleStreamFetchTask(sourceSplitBase.asStreamSplit());
    }
}
```

### 2.3 OracleSourceFetchTaskContext

`OracleSourceFetchTaskContext` 继承 `JdbcSourceFetchTaskContext`（[OracleSourceFetchTaskContext.java:78-...](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L78)），在 `configure` 中搭建 LogMiner 读取所需上下文（[L105-156](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L105-L156)）：

```java
// OracleSourceFetchTaskContext.java:113-122（节选）
// 用 split 携带的 TableChanges 注册 Debezium 表结构
this.databaseSchema = OracleUtils.createOracleDatabaseSchema(connectorConfig, connection);
// todo logMiner or xStream
this.offsetContext = new OracleOffsetContext.Loader ...
// 实际使用 LogMiner 的 offset loader 从 split 起始位点加载 SCN
new LogMinerOracleOffsetContextLoader(connectorConfig), sourceSplitBase);
validateAndLoadDatabaseHistory(offsetContext, databaseSchema);
this.taskContext = new OracleTaskContext(connectorConfig, databaseSchema);
```

要点：

- 代码注释保留了 `// todo logMiner or xStream`（[L115](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L115)），当前 Source/Stream 路径以 LogMiner 为主
- `LogMinerOracleOffsetContextLoader` 用于从 split 的 `RedoLogOffset`（SCN）还原 Debezium `OracleOffsetContext`（[L117-118](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L117-L118)）
- 构造带 `OracleSchemaChangeEventHandler` 的事件分发器（[L144-150](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L144-L150)）
- 暴露 `getSplitType`、`isRecordBetween`、`getStreamOffset` 等供 base 框架水位过滤/回填使用（[L204-266](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L204-L266)）

---

## 3. LogMiner 流式读取

### 3.1 OracleStreamFetchTask 与 RedoLogSplitReadTask

`OracleStreamFetchTask` 实现 `FetchTask`（[OracleStreamFetchTask.java:44-169](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleStreamFetchTask.java#L44-L169)）：

```java
// OracleStreamFetchTask.java:53-74（节选）
@Override
public void execute(Context context) throws Exception {
    OracleSourceFetchTaskContext sourceFetchContext = (OracleSourceFetchTaskContext) context;
    taskRunning = true;
    RedoLogSplitReadTask redoLogSplitReadTask = new RedoLogSplitReadTask(
            sourceFetchContext.getDbzConnectorConfig(),
            sourceFetchContext.getConnection(),
            sourceFetchContext.getEventDispatcher(),
            sourceFetchContext.getWaterMarkDispatcher(),
            sourceFetchContext.getErrorHandler(),
            sourceFetchContext.getDatabaseSchema(),
            sourceFetchContext.getSourceConfig().getOriginDbzConnectorConfig(),
            sourceFetchContext.getStreamingChangeEventSourceMetrics(),
            split);
    StoppableChangeEventSourceContext changeEventSourceContext =
            new StoppableChangeEventSourceContext();
    redoLogSplitReadTask.execute(
            changeEventSourceContext,
            sourceFetchContext.getPartition(),
            sourceFetchContext.getOffsetContext());
}
```

`RedoLogSplitReadTask` 继承 Debezium 的 `LogMinerStreamingChangeEventSource`（[L95-168](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleStreamFetchTask.java#L95-L168)），其核心改动是重写 `createProcessor`，把 LogMiner 事件处理器的创建委托给 `EventProcessorFactory`（[L150-167](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleStreamFetchTask.java#L150-L167)）：

```java
// OracleStreamFetchTask.java:150-167（节选）
@Override
protected LogMinerEventProcessor createProcessor(
        ChangeEventSourceContext context, OraclePartition partition,
        OracleOffsetContext offsetContext) {
    return EventProcessorFactory.createProcessor(
            context, connectorConfig, connection, eventDispatcher,
            watermarkDispatcher, partition, offsetContext, schema,
            metrics, errorHandler, redoLogSplit);
}
```

因此 Oracle 的流式读取依然是 Debezium Oracle connector 的 LogMiner 会话：从 offset context 的起始 SCN 开始挖掘 Redo Log，逐行产出的 `LogMinerEventRow` 被增强后的 Processor 处理，再通过 `EventDispatcher` 转成 `SourceRecord` 进入队列。

### 3.2 EventProcessorFactory 与三种 LogMiner buffer

`EventProcessorFactory.createProcessor` 根据 `OracleConnectorConfig.getLogMiningBufferType()` 选择处理器（[EventProcessorFactory.java:57-115](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L57-L115)）：

```java
// EventProcessorFactory.java:69-114（节选）
final OracleConnectorConfig.LogMiningBufferType bufferType =
        connectorConfig.getLogMiningBufferType();
if (bufferType.equals(OracleConnectorConfig.LogMiningBufferType.MEMORY)) {
    return new CDCMemoryLogMinerEventProcessor(...);
} else if (bufferType.equals(OracleConnectorConfig.LogMiningBufferType.INFINISPAN_EMBEDDED)) {
    return new CDCEmbeddedInfinispanLogMinerEventProcessor(...);
} else if (bufferType.equals(OracleConnectorConfig.LogMiningBufferType.INFINISPAN_REMOTE)) {
    return new CDCRemoteInfinispanLogMinerEventProcessor(...);
} else {
    throw new IllegalArgumentException("not support this type of bufferType: " + bufferType);
}
```

- 三个 CDC 子类分别继承 Debezium 的 `MemoryLogMinerEventProcessor`、`EmbeddedInfinispanLogMinerEventProcessor`、`RemoteInfinispanLogMinerEventProcessor`
- 每个子类都重写了 `processRow`，在执行父类处理之前先调用 `reachEndingOffset(...)`（例如内存版 [L155-163](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L155-L163)，三处分别在 [L155](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L155)、[L205](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L205)、[L255](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L255)）
- 这让「快照回填 / snapshot-only 的有界 LogMiner 读取」可以在达到高水位 SCN 时精确停止，而不改变 Debezium 原生的三种 buffer 实现

### 3.3 有界读取：reachEndingOffset

`reachEndingOffset` 是整个 LogMiner 有界读取的关键（[EventProcessorFactory.java:266-296](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L266-L296)）：

```java
// EventProcessorFactory.java:266-296（节选）
public static boolean reachEndingOffset(
        OraclePartition partition, LogMinerEventRow row, StreamSplit redoLogSplit,
        ErrorHandler errorHandler, WatermarkDispatcher dispatcher,
        ChangeEventSource.ChangeEventSourceContext context) {
    if (isBoundedRead(redoLogSplit)) {
        final RedoLogOffset currentRedoLogOffset =
                new RedoLogOffset(row.getScn().longValue());
        // 到达 high watermark 时结束本次 Redo Log 读取
        if (currentRedoLogOffset.isAtOrAfter(redoLogSplit.getEndingOffset())) {
            dispatcher.dispatchWatermarkEvent(
                    partition.getSourcePartition(), redoLogSplit,
                    currentRedoLogOffset, WatermarkKind.END); // 发送 END 水位
            ((StoppableChangeEventSourceContext) context).stopChangeEventSource();
            return true;
        }
    }
    return false;
}
```

- 每行 `LogMinerEventRow` 都带 SCN，构造 `RedoLogOffset(scn)` 后与 `streamSplit.getEndingOffset()` 比较（`isAtOrAfter` 基于 `RedoLogOffset.compareTo` 的 SCN 顺序）
- 有界判断 `isBoundedRead`：`endingOffset != NO_STOPPING_OFFSET`（[L298-300](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L298-L300)）
- 到达高水位后发出 `END` 水位事件并停止 `ChangeEventSource`，对应上游 `StoppableChangeEventSourceContext`

```mermaid
sequenceDiagram
    participant FT as OracleStreamFetchTask
    participant LM as LogMinerStreamingChangeEventSource
    participant EP as EventProcessor (CDC 子类)
    participant Q as 队列
    FT->>LM: execute(partition, offsetContext) 起始 SCN = LOW
    loop 每个 LogMinerEventRow
        LM->>EP: processRow(partition, row)
        EP->>EP: reachEndingOffset(row.scn >= endingOffset ?)
        alt 未到结束 SCN
            EP->>Q: 转换/派发事件（Debezium pipeline）
        else 到达结束 SCN
            EP->>Q: dispatchWatermarkEvent(END)
            EP->>LM: stopChangeEventSource()
        end
    end
```

---

## 4. 快照读取、ROWID 切分与回填

### 4.1 OracleChunkSplitter

`OracleChunkSplitter` 继承 `JdbcSourceChunkSplitter`（[OracleChunkSplitter.java:46-175](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L46-L174)），Oracle 特有点如下：

- **默认切分列是 ROWID**（[L170-174](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L170-L174)）：

```java
// OracleChunkSplitter.java:170-174
@Override
protected Column getSplitColumn(Table table, @Nullable String chunkKeyColumn) {
    // Use the ROWID column as the chunk key column by default for oracle cdc connector
    return ChunkUtils.getChunkKeyColumn(table, chunkKeyColumn);
}
```

- `ROWID` 类型不会被视为均匀分布列（[L98-105](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L98-L105)），因此默认配置下 Oracle 表通常走不均匀切分（每次查下一个 chunk 上界）
- 查询方法适配 Oracle 方言：
  - `queryMinMax` 使用 `JdbcChunkUtils.queryMinMax(jdbc, quoteSchemaAndTable, quotedColumn)`（[L56-63](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L56-L63)）
  - `queryNextChunkMax` 使用 `OracleUtils.queryNextChunkMax`（[L75-85](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L75-L85)）
  - `queryApproximateRowCnt` 使用 `OracleUtils.queryApproximateRowCnt`（[L87-90](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L87-L90)）
  - `fromDbzColumn` 使用 `OracleTypeUtils`（[L93-94](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L93-L94)）
  - 重写 `isChunkEndLeMax` / `isChunkEndGeMax` 以适配 Oracle 类型比较（[L109](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L109)、[L140](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L140)）
- 切分算法（均匀 chunk / 动态 chunk size / 不均匀退化）复用基类 `JdbcSourceChunkSplitter`；Pipeline 侧默认 chunk size 为 8096（[OracleDataSourceOptions.java:94-99](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L94-L99)）

#### 4.1.1 切分列选择与前置查询

`ChunkUtils.getChunkKeyColumn`（[ChunkUtils.java:49-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/util/ChunkUtils.java#L49-L78)）决定切分列：

| 表 / 配置 | 切分列 |
| --- | --- |
| 有主键，未配 `scan.incremental.snapshot.chunk.key-column` | `ROWID` |
| 有主键，配置 `chunk.key-column='ID'` | `"ID"` |
| 无主键，未配 `chunk.key-column` | 抛 `ValidationException` |
| 无主键，配置 `chunk.key-column='NAME'` | `"NAME"`（不能直接填 `ROWID`，它不在 `table.columns()` 中） |

Oracle 当前切分键总是**单列**，示例表：

```sql
CREATE TABLE "DEBEZIUM"."CUSTOMERS" (
  "ID"           NUMBER(10) PRIMARY KEY,
  "NAME"         VARCHAR2(255) NOT NULL,
  "ADDRESS"      VARCHAR2(1024),
  "PHONE_NUMBER" VARCHAR2(512)
);
-- 假设 21 行，按 ROWID 升序记为 r1 < r2 < ... < r21
-- scan.incremental.snapshot.chunk.size = 5
```

切分前的公共查询：

```sql
-- OracleUtils.queryApproximateRowCnt（OracleUtils.java:51-72）
ANALYZE TABLE "DEBEZIUM"."CUSTOMERS" COMPUTE STATISTICS FOR TABLE;

SELECT NUM_ROWS FROM all_tables WHERE TABLE_NAME = 'CUSTOMERS';

-- OracleChunkSplitter.queryMinMax → JdbcChunkUtils.queryMinMax
SELECT MIN("ROWID"), MAX("ROWID") FROM "DEBEZIUM"."CUSTOMERS";

-- 配置 chunk.key-column = 'PID' 时
SELECT MIN("PID"), MAX("PID") FROM "DEBEZIUM"."ORDERS";
```

对应的源码位置：[queryApproximateRowCnt](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/utils/OracleUtils.java#L51-L72)、[queryMinMax](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L56-L62)。

是否走均匀切分由 [getDynamicChunkSize](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L413-L442) 判断：

```text
distributionFactor = (max - min + 1) / approximateRowCnt
dynamicChunkSize   = max((int)(distributionFactor * chunkSize), 1)
```

- `ROWID` 在 [OracleChunkSplitter.java:98-105](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L98-L105) 中恒为**不可均匀切分**，默认 ROWID 一定走不均匀路径
- 配置列只有 Flink 类型为 `BIGINT` / `INT` / `DECIMAL` 才是候选均匀列，且 `distributionFactor ∈ [0.05, 1000]`（默认上下界，[SourceOptions.java:91-113](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L91-L113)）才走均匀切分
- 若 `min == max` 或表为空，直接生成一个全表 split（无 WHERE 的 `SELECT *`）

#### 4.1.2 不均匀切分 SQL 与 ROWID 示例

不均匀路径每调用一次 `splitOneUnevenlySizedChunk` 生成一个 split（[JdbcSourceChunkSplitter.java:373-407](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L373-L407)），核心查询是 `OracleUtils.queryNextChunkMax`（[OracleUtils.java:74-105](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/utils/OracleUtils.java#L74-L105)）：

```sql
SELECT MAX("ROWID") FROM (
  SELECT "ROWID"
  FROM "DEBEZIUM"."CUSTOMERS"
  WHERE "ROWID" >= ?
  ORDER BY "ROWID" ASC
) WHERE ROWNUM <= 5
```

- 占位符 `?` 绑定查询下界：第一次是 `MIN` 值，之后是上一个 `chunkEnd`
- `ROWNUM <= 5` 中的 `5` 即 `scan.incremental.snapshot.chunk.size`

ROWID 边界比较（[OracleChunkSplitter.java:108-167](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L108-L167)）：

```sql
-- isChunkEndLeMax：判断 chunkEnd <= max
SELECT CHARTOROWID(?) ROWIDS FROM DUAL
UNION
SELECT CHARTOROWID(?) ROWIDS FROM DUAL
ORDER BY ROWIDS ASC;

-- isChunkEndGeMax：判断 chunkEnd >= max，仅排序方向改为 DESC
SELECT CHARTOROWID(?) ROWIDS FROM DUAL
UNION
SELECT CHARTOROWID(?) ROWIDS FROM DUAL
ORDER BY ROWIDS DESC;
```

21 行（`r1..r21`）、`chunkSize = 5` 时的切分过程：

| split | `queryNextChunkMax` 参数 → 返回 | splitStart / splitEnd | 区间 |
| --- | --- | --- | --- |
| 0 | `r1` → `r5` | `null / r5` | `[null, r5)` |
| 1 | `r5` → `r9` | `r5 / r9` | `[r5, r9)` |
| 2 | `r9` → `r13` | `r9 / r13` | `[r9, r13)` |
| 3 | `r13` → `r17` | `r13 / r17` | `[r13, r17)` |
| 4 | `r17` → `r21`（等于 max，`nextChunkEnd` 返回 null） | `r17 / null` | `[r17, ∞)` |

对应快照读取 SQL（由 [OracleUtils.java:107-163](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/utils/OracleUtils.java#L107-L163) 生成）：

```sql
-- split 0：首个（splitStart == null）
SELECT * FROM "DEBEZIUM"."CUSTOMERS"
WHERE ROWID <= ? AND NOT (ROWID = ?)
-- 绑定：r5, r5 → 等价 ROWID < r5 → 实际读取 r1..r4（4 行）

-- split 1：中间
SELECT * FROM "DEBEZIUM"."CUSTOMERS"
WHERE ROWID >= ? AND NOT (ROWID = ?) AND ROWID <= ?
-- 绑定：r5, r9, r9 → 等价 r5 <= ROWID < r9 → r5..r8（4 行）

-- split 4：最后一个（splitEnd == null）
SELECT * FROM "DEBEZIUM"."CUSTOMERS"
WHERE ROWID >= ?
-- 绑定：r17 → r17..r21（5 行）
```

单列条件下 `<= ? AND NOT (= ?)` 等价于 `< ?`，因此区间语义为 `[splitStart, splitEnd)`，最后一个 split 为 `[splitStart, ∞)`。

#### 4.1.3 均匀切分示例

表 `"DEBEZIUM"."T"`，`"ID"` 取值 1..20，配置：

```text
'scan.incremental.snapshot.chunk.key-column' = 'ID'
'scan.incremental.snapshot.chunk.size' = 5
```

前置查询：

```sql
ANALYZE TABLE "DEBEZIUM"."T" COMPUTE STATISTICS FOR TABLE;
SELECT NUM_ROWS FROM all_tables WHERE TABLE_NAME = 'T';   -- 20
SELECT MIN("ID"), MAX("ID") FROM "DEBEZIUM"."T";           -- 1, 20
```

计算：

```text
distributionFactor = (20 - 1 + 1) / 20 = 1.0     -- 在 [0.05, 1000] 内
dynamicChunkSize   = max((int)(1.0 * 5), 1) = 5
```

`splitEvenlySizedChunks` 在 Java 侧直接按 `min + dynamicChunkSize` 递增生成区间，**不执行 `queryNextChunkMax`**（[JdbcSourceChunkSplitter.java:448-482](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L448-L482)）：

| split | 区间 | 快照 SQL 与绑定 | 读取行 |
| --- | --- | --- | --- |
| 0 | `[null, 6)` | `WHERE ID <= ? AND NOT (ID = ?)`（`6, 6`） | 1..5 |
| 1 | `[6, 11)` | `WHERE ID >= ? AND NOT (ID = ?) AND ID <= ?`（`6, 11, 11`） | 6..10 |
| 2 | `[11, 16)` | 同上（`11, 16, 16`） | 11..15 |
| 3 | `[16, null)` | `WHERE ID >= ?`（`16`） | 16..20 |

以 split 1 为例：

```sql
SELECT * FROM "DEBEZIUM"."T"
WHERE ID >= ? AND NOT (ID = ?) AND ID <= ?;
-- 参数：6, 11, 11 → 读取 ID ∈ [6, 11) 即 6..10
```

#### 4.1.4 非 ROWID 不均匀切分示例

配置 `chunk.key-column = 'PID'`，PID 仍为 `NUMBER`（`DECIMAL`），但数据稀疏导致分布因子超出上界：

```text
表 DEBEZIUM.ORDERS：PID 取值 1, 10000, 20000, ..., 90000（10 行）
approximateRowCnt = 10，chunkSize = 4
distributionFactor = (90000 - 1 + 1) / 10 = 9000 > 1000
→ getDynamicChunkSize 返回 -1，回退到不均匀路径
```

前置查询：

```sql
SELECT MIN("PID"), MAX("PID") FROM "DEBEZIUM"."ORDERS";  -- 1, 90000
```

循环查询：

```sql
SELECT MAX("PID") FROM (
  SELECT "PID" FROM "DEBEZIUM"."ORDERS"
  WHERE "PID" >= ? ORDER BY "PID" ASC
) WHERE ROWNUM <= 4;
```

| split | 参数 → 返回 | 区间 | 快照 SQL 与绑定 | 读取行 |
| --- | --- | --- | --- | --- |
| 0 | `1` → `30000` | `[null, 30000)` | `WHERE PID <= ? AND NOT (PID = ?)`（`30000, 30000`） | 1, 10000, 20000 |
| 1 | `30000` → `60000` | `[30000, 60000)` | `WHERE PID >= ? AND NOT (PID = ?) AND PID <= ?`（`30000, 60000, 60000`） | 30000, 40000, 50000 |
| 2 | `60000` → `90000`（= max） | `[60000, null)` | `WHERE PID >= ?`（`60000`） | 60000, 70000, 80000, 90000 |

若 `chunk.key-column` 为 `VARCHAR2`（如 `NAME`），`isEvenlySplitColumn` 直接返回 false，也走不均匀路径；此时边界比较在 Java 侧用 `ObjectUtils.compare`，不执行 `CHARTOROWID` SQL。

#### 4.1.5 快照读取 SQL 模板与源码注意点

**通用 WHERE 模板与绑定**（单列切分键，[OracleUtils.java:107-163](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/utils/OracleUtils.java#L107-L163)、[OracleUtils.java:165-199](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/utils/OracleUtils.java#L165-L199)）：

| split 类型 | 生成条件 | PreparedStatement 绑定参数 |
| --- | --- | --- |
| 单个全表（start=null，end=null） | 无 WHERE，`SELECT * FROM ...` | 无 |
| 首个（start=null，end=e） | `col <= ? AND NOT (col = ?)` | `e, e` |
| 中间（start=s，end=e） | `col >= ? AND NOT (col = ?) AND col <= ?` | `s, e, e` |
| 最后一个（start=s，end=null） | `col >= ?` | `s` |

- **`ROWNUM <= chunkSize` 的包含关系**：`WHERE col >= ?` 包含下界行，`queryNextChunkMax` 返回这批行的最大值作为下一 split 的开区间上界，因此中间 split 实际输出 `chunkSize - 1` 行（示例中 4 行），最后一个 split 为剩余行
- **快照扫描不排序、不分页**：`OracleScanFetchTask` 只生成 `SELECT * FROM ... WHERE ...`，`readTableSplitDataStatement` 设置 `connection.setAutoCommit(false)` 与 `statement.setFetchSize(fetchSize)`（[OracleScanFetchTask.java:266-288](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L266-L288)）
- **标识符大小写**：表名由 `quoteSchemaAndTable` 加双引号（`"DEBEZIUM"."CUSTOMERS"`），`queryNextChunkMax` 中列名由 `quote(...)` 加双引号（`"ROWID"` / `"PID"`）；快照 WHERE 条件由 `RowType` 字段名直接拼接（`PID >= ?`），依赖 Oracle 对大写列名的解析
- **`queryMin` 的源码注意点**：`nextChunkEnd` 在 `previousChunkEnd.equals(chunkEnd)`（chunk key 大量重复值导致边界不前进）时会调用 `queryMin`（[JdbcSourceChunkSplitter.java:527-531](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L527-L531)）；而当前 [OracleChunkSplitter.java:64-72](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L64-L72) 调用 `JdbcChunkUtils.queryMin` 时把 `jdbc.quotedTableIdString(tableId)` 传给了第 3 个参数（列名参数），理论上会生成类似下面的异常 SQL：

```sql
SELECT MIN("DEBEZIUM"."ORDERS") FROM "DEBEZIUM"."ORDERS"
WHERE "DEBEZIUM"."ORDERS" > ?;
```

因此非唯一 chunk key 列（尤其大量重复值）有风险，建议优先使用主键/唯一列或默认 `ROWID`。关于无主键表的 chunk key 约束与 null key 合并问题见 4.3.12 节。

#### 4.1.6 均匀拆分与不均匀拆分示例

**含义**：均匀 / 不均匀只描述 **chunk 边界如何计算**，两者生成的 `SnapshotSplit` 结构相同（`splitStart` / `splitEnd` + 区间扫描 SQL `[start, end)`）。

**判定条件**：

1. 切分列类型必须是 `BIGINT` / `INTEGER` / `DECIMAL`（基类 [JdbcSourceChunkSplitter.java:206-215](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L206-L215)）；Oracle `ROWID` 被显式排除（[OracleChunkSplitter.java:98-105](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L98-L105)）
2. `distributionFactor = (MAX(key) - MIN(key) + 1) / approximateRowCnt` 落在默认 `[0.05, 1000.0]`（[SourceOptions.java:91-113](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/options/SourceOptions.java#L91-L113)）内

`dynamicChunkSize = max((int)(distributionFactor * chunkSize), 1)`；任一条件不满足即走不均匀拆分（每块调用 `queryNextChunkMax`，[JdbcSourceChunkSplitter.java:413-442](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L413-L442)）。Oracle 默认 `ROWID` 永远不满足第 1 条，因此**默认一定是不均匀拆分**。

| 维度 | 均匀拆分 | 不均匀拆分 |
| --- | --- | --- |
| 触发 | 配置的数值 chunk key + 分布因子在 `[0.05, 1000]` | 默认 ROWID、非数值列（VARCHAR/DATE 等）或分布因子越界 |
| 边界计算 | Java 按 `min + k * dynamicChunkSize` 直接生成 | 每块执行 `queryNextChunkMax`（Oracle 用 `ROWNUM <= chunkSize`） |
| 额外查询 | 仅 `ANALYZE`/`NUM_ROWS` + min/max | min/max + 近似行数 + 每个 split 一次查询（重复边界再加 `queryMin`） |
| 每个 split 行数 | 均匀数据约等于 `chunkSize`；稀疏/偏斜时实际行数会偏离 | 中间 split 通常为 `chunkSize - 1` 行，最后一块为剩余行；重复值大量堆积时单 split 可能超过 `chunkSize` |
| 典型场景 | 配置均匀数值列（如自增 `ID`）作 `chunk.key-column` | Oracle 默认 ROWID、字符串/日期等非数值列、稀疏或偏斜数值列 |

**示例 A：不均匀拆分（Oracle 默认 ROWID）**

表 `DEBEZIUM.CUSTOMERS` 共 21 行，默认 `scan.incremental.snapshot.chunk.key-column` 未配置（使用 `ROWID`），`chunkSize = 5`：

```text
splitStart / splitEnd 使用 ROWID：r1 < r2 < ... < r21
queryNextChunkMax SQL：SELECT MAX("ROWID") FROM (
  SELECT "ROWID" FROM "DEBEZIUM"."CUSTOMERS"
  WHERE "ROWID" >= ? ORDER BY "ROWID" ASC
) WHERE ROWNUM <= 5
```

| split | 参数 → 返回 | 区间 | 实际行 | 行数 |
| --- | --- | --- | --- | --- |
| 0 | `r1` → `r5` | `[null, r5)` | r1..r4 | 4 |
| 1 | `r5` → `r9` | `[r5, r9)` | r5..r8 | 4 |
| 2 | `r9` → `r13` | `[r9, r13)` | r9..r12 | 4 |
| 3 | `r13` → `r17` | `[r13, r17)` | r13..r16 | 4 |
| 4 | `r17` → `r21`（= MAX，`nextChunkEnd` 返回 null） | `[r17, ∞)` | r17..r21 | 5 |

- 中间 split 为 `chunkSize - 1 = 4` 行：`WHERE "ROWID" >= ?` 把边界 ROWID 计入下一批查询，而扫描区间 `[start, end)` 把边界值划到下一个 split
- ROWID 大小比较由 `CHARTOROWID` 在 Oracle 内完成（见 4.1.2 节），不能用 Java 字符串直接比较
- 完整 SQL 见 [4.1.2 节](#412-不均匀切分-sql-与-rowid-示例)

**示例 B：均匀拆分（配置数值 chunk key）**

表 `DEBEZIUM.T` 配置 `'scan.incremental.snapshot.chunk.key-column' = 'ID'`，`ID` 取 1..20 连续值，共 20 行，`chunkSize = 5`：

```text
ANALYZE TABLE "DEBEZIUM"."T" COMPUTE STATISTICS FOR TABLE;
SELECT NUM_ROWS FROM all_tables WHERE TABLE_NAME = 'T';   -- 20
SELECT MIN("ID"), MAX("ID") FROM "DEBEZIUM"."T";           -- 1, 20
distributionFactor = (20 - 1 + 1) / 20 = 1.0               -- 在 [0.05, 1000] 内
dynamicChunkSize   = max((int)(1.0 * 5), 1) = 5
```

`splitEvenlySizedChunks`（[JdbcSourceChunkSplitter.java:448-482](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/splitter/JdbcSourceChunkSplitter.java#L448-L482)）直接生成 4 个 split，**不执行 `queryNextChunkMax`**：

| split | 区间 | 实际行 | 行数 |
| --- | --- | --- | --- |
| 0 | `[null, 6)` | ID 1..5 | 5 |
| 1 | `[6, 11)` | ID 6..10 | 5 |
| 2 | `[11, 16)` | ID 11..15 | 5 |
| 3 | `[16, ∞)` | ID 16..20 | 5 |

split 1 的快照 SQL（见 [4.1.3 节](#413-均匀切分示例)）：

```sql
SELECT * FROM "DEBEZIUM"."T"
WHERE ID >= ? AND NOT (ID = ?) AND ID <= ?;
-- 绑定 6, 11, 11 → ID ∈ [6, 11) → 6..10
```

**示例 C：非 ROWID 但不均匀**

配置 `chunk.key-column = 'PID'`，`PID` 取值稀疏 `1, 10000, ..., 90000`（10 行），`chunkSize = 4`：

```text
distributionFactor = (90000 - 1 + 1) / 10 = 9000 > 1000
→ 回退不均匀拆分：split 为 [null, 30000)、[30000, 60000)、[60000, ∞)，实际行数 3 / 3 / 4
```

若 `chunk.key-column` 为 `VARCHAR2` 等非数值列，`isEvenlySplitColumn` 直接返回 false，同样走不均匀路径；完整 SQL 见 [4.1.4 节](#414-非-rowid-不均匀切分示例)。

### 4.2 OracleScanFetchTask

`OracleScanFetchTask` 继承 `AbstractScanFetchTask`（[OracleScanFetchTask.java:60-...](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L60)），实现两个阶段钩子：

```java
// OracleScanFetchTask.java:66-109（节选）
@Override
protected void executeDataSnapshot(Context context) throws Exception {
    OracleSourceFetchTaskContext sourceFetchContext = (OracleSourceFetchTaskContext) context;
    OracleSnapshotSplitReadTask snapshotSplitReadTask = new OracleSnapshotSplitReadTask(
            sourceFetchContext.getDbzConnectorConfig(),
            sourceFetchContext.getOffsetContext(),
            sourceFetchContext.getSnapshotChangeEventSourceMetrics(),
            sourceFetchContext.getDatabaseSchema(),
            sourceFetchContext.getConnection(),
            sourceFetchContext.getEventDispatcher(),
            snapshotSplit);
    SnapshotResult<OracleOffsetContext> snapshotResult = snapshotSplitReadTask.execute(
            new StoppableChangeEventSourceContext(),
            sourceFetchContext.getPartition(),
            sourceFetchContext.getOffsetContext());
    if (!snapshotResult.isCompletedOrSkipped()) {
        throw new IllegalStateException(
                String.format("Read snapshot for oracle split %s fail", snapshotSplit));
    }
}

@Override
protected void executeBackfillTask(Context context, StreamSplit backfillStreamSplit)
        throws Exception {
    OracleSourceFetchTaskContext sourceFetchContext = (OracleSourceFetchTaskContext) context;
    final RedoLogSplitReadTask backfillRedoLogReadTask =
            createBackfillRedoLogReadTask(backfillStreamSplit, sourceFetchContext);
    final LogMinerOracleOffsetContextLoader loader =
            new LogMinerOracleOffsetContextLoader(
                    sourceFetchContext.getDbzConnectorConfig());
    final OracleOffsetContext oracleOffsetContext =
            loader.load(backfillStreamSplit.getStartingOffset().getOffset());
    backfillRedoLogReadTask.execute(
            new StoppableChangeEventSourceContext(),
            sourceFetchContext.getPartition(),
            oracleOffsetContext);
}
```

- 快照读取任务 `OracleSnapshotSplitReadTask` 继承 `AbstractSnapshotChangeEventSource`（[L148-...](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L148)），按 split 区间执行 JDBC 查询（`readTableSplitDataStatement`，[L279](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L279)）
- 回填任务 `createBackfillRedoLogReadTask` 构造一个限定在 `[LOW, HIGH]` SCN 区间的 `RedoLogSplitReadTask`（[L111-145](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L111-L145)）

### 4.3 Watermark Signal 算法：快照与 Redo Log 一致性

Oracle 连接器复用 `flink-cdc-base` 的通用水位实现（与 MySQL 自研框架的 Watermark Signal 算法同源，MySQL 版本见 MySQL 文档第 3 章），但位点模型是 SCN（`RedoLogOffset`），增量与回填均基于 LogMiner，并带有 ROWID 切分键特判等 Oracle 差异。本节按「问题 → 信号 → 生命周期 → 回填合并 → 过滤 → 恢复」展开。

#### 4.3.1 问题背景与核心思想

**要解决的问题**：快照阶段多个 chunk 并行执行 JDBC 查询，增量阶段通过 LogMiner 挖掘 Redo Log；两路读取之间没有全局锁，扫描期间业务事务仍在提交，同一行可能同时出现在快照结果与 Redo 变更流中。系统必须保证：

1. 快照 chunk 覆盖 `[splitStart, splitEnd)` 全范围，不漏行；
2. `(LOW, HIGH)` 窗口内的并发变更既不丢、也不重复下发；
3. 快照完成后切入全局 `StreamSplit` 时，同主键/ROWID 事件仍按正确顺序输出；
4. 不阻塞业务写入。

**核心思想**（三句话）：

1. **信号记录夹住一次快照扫描**：扫描前取当前 SCN 记为 `LOW`，扫描结束后取当前 SCN 记为 `HIGH`；信号记录插入到与数据**同一个 `ChangeEventQueue`** 中，队列顺序定义了两类事件的先后。
2. **回填窗口吸收并发变更**：快照读完后，再用 LogMiner 回放 `(LOW, HIGH)` 区间的 Redo Log 变更并按 key 覆盖到快照结果上，输出等价于 **HIGH 时刻（SCN）**的一致视图。
3. **high watermark 过滤重复**：全局 `StreamSplit` 从所有快照 split 的 high watermark 最小值（SCN）开始读取；对「key 属于某个已完成快照 split 区间、SCN 不晚于该 split high watermark」的事件直接丢弃，其余事件原样下发。

三类信号（base 框架命名）：

| 信号 | 记录时刻 | 携带的位点 | 作用 |
| --- | --- | --- | --- |
| `LOW` | 快照查询开始前 | `OracleDialect.displayCurrentOffset()` 返回的当前 SCN | 快照视图下界、回填区间起点 |
| `HIGH` | 快照查询完成后 | `displayCurrentOffset()` 返回的当前 SCN | 快照视图上界、回填区间终点、split 的「完成位点」 |
| `END` | LogMiner 读到 SCN ≥ `endingOffset` 时 | 触发结束时的 SCN | 终止回填/有界流读取（内部信号，不下发下游） |

位点模型为 `RedoLogOffset`（`scn` / `commit_scn` / `lcr_position` 三个字段，[RedoLogOffset.java:35-40](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffset.java#L35-L40)），`compareTo` 按 SCN 比较（[L70-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffset.java#L70-L97)）；`displayCurrentOffset` 通过 `OracleConnectionUtils.currentRedoLogOffset` 获取当前 SCN（[OracleDialect.java:67-73](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L67-L73)）。

#### 4.3.2 信号事件与队列机制

base 框架通过 `WatermarkEvent` 构造信号记录（[WatermarkEvent.java:32-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L32-L116)），协议与 MySQL/Postgres 完全一致：

- key schema：`io.debezium.connector.flink.cdc.embedded.watermark.key`，字段 `split_id`、`_split_watermark_signal_`（[L37-38](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L37-L38)、[L44-49](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L44-L49)）
- value schema：`io.debezium.connector.flink.cdc.embedded.watermark.value`，字段 `split_id`、`watermark_kind`（[L39-40](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L39-L40)、[L51-56](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L51-L56)）
- `WatermarkKind`：`LOW`、`HIGH`、`END`（[WatermarkKind.java:21-24](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkKind.java#L21-L24)）

```java
// WatermarkEvent.java:58-72（节选）
public static SourceRecord create(
        Map<String, ?> sourcePartition, String topic, String splitId,
        WatermarkKind watermarkKind, Offset watermark) {
    return new SourceRecord(
            sourcePartition,
            watermark.getOffset(),       // SCN 位点（RedoLogOffset map）放入 sourceOffset
            topic,
            SIGNAL_EVENT_KEY_SCHEMA,     // {split_id, _split_watermark_signal_}
            signalRecordKey(splitId),
            SIGNAL_EVENT_VALUE_SCHEMA,   // {split_id, watermark_kind}
            signalRecordValue(splitId, watermarkKind));
}
```

**派发路径**：Oracle 在 `OracleSourceFetchTaskContext.configure` 中构造 `JdbcSourceEventDispatcher`（[OracleSourceFetchTaskContext.java:140-150](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L140-L150)），`getWaterMarkDispatcher()` 直接返回该 dispatcher（[L243-246](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L243-L246)）。`JdbcSourceEventDispatcher.dispatchWatermarkEvent` 用 `WatermarkEvent.create(...)` 生成信号并 `queue.enqueue(new DataChangeEvent(sourceRecord))`（[JdbcSourceEventDispatcher.java:244-255](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L244-L255)）。`AbstractScanFetchTask` 的 LOW/HIGH/END 派发统一走 `getWaterMarkDispatcher().dispatchWatermarkEvent(...)`（[AbstractScanFetchTask.java:134-195](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L134-L195)）。

**同一队列保证顺序**：`OracleSourceFetchTaskContext.configure` 创建 `ChangeEventQueue<DataChangeEvent>`，队列容量在快照 split 时取 `splitSize`、流 split 时取 Debezium `maxQueueSize`（[OracleSourceFetchTaskContext.java:123-126](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L123-L126)）；同样禁用 Debezium 缓冲并注释 `// do not buffer any element, we use signal event`（[L137-138](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L137-L138)）。快照任务单线程按顺序入队 `LOW` → 快照行 → `HIGH`；随后回填 LogMiner 任务继续向同一队列入队 Redo 变更与 `END`，队列顺序严格是 `[LOW][snapshot rows][HIGH][redo changes (LOW, HIGH)][END]`。

记录位点读取：`OracleSourceFetchTaskContext.getStreamOffset` 返回 `OracleUtils.getRedoLogPosition(sourceRecord)`（[L262-265](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L262-L265)），即 `RedoLogOffset`，比较按 SCN。

#### 4.3.3 快照 split 的完整生命周期

```mermaid
sequenceDiagram
    autonumber
    participant E as IncrementalSourceEnumerator / HybridSplitAssigner
    participant F as IncrementalSourceScanFetcher / OracleScanFetchTask
    participant D as OracleDialect / Oracle
    participant Q as ChangeEventQueue
    participant B as 回填 RedoLogSplitReadTask (LogMiner)
    participant R as IncrementalSourceReader / RecordEmitter
    E->>F: 分配 SnapshotSplit（chunk 区间 [a, b)）
    F->>D: displayCurrentOffset() → LOW（SCN）
    F->>Q: 入队 LOW 信号（splitId, offset=LOW）
    F->>D: JDBC 快照查询 chunk [a, b)
    D-->>F: snapshot rows
    F->>Q: 入队快照 READ 记录（JdbcSourceEventDispatcher）
    F->>D: displayCurrentOffset() → HIGH
    F->>Q: 入队 HIGH 信号（splitId, offset=HIGH）
    F->>B: executeBackfillTask: LogMiner 回放 (LOW, HIGH)
    B->>Q: 入队 Redo 变更事件（CREATE/UPDATE/DELETE）
    B->>Q: 行 SCN >= HIGH 时入队 END 信号并停止
    R->>Q: pollWithBuffer() 消费并合并
    R->>R: 输出 [LOW][merged READ 记录][HIGH]
    R->>E: FinishedSnapshotSplitsReportEvent（含 HIGH）
    E->>E: 记录完成位点，全部完成后 createStreamSplit()
```

**Step 1：分配器与枚举器（复用 base）**

`OracleIncrementalSource` 没有重写枚举器/分配器创建逻辑，完全使用 base `IncrementalSource` 的 `HybridSplitAssigner` / `StreamSplitAssigner` 与 `IncrementalSourceEnumerator`（[IncrementalSource.java:146-207](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L146-L207)）。Oracle 没有复制槽概念，因此没有类似 Postgres 的枚举器建槽步骤。

**Step 2：OracleDialect 创建 FetchTask**

`OracleDialect.createFetchTask` 对快照 split 返回 `OracleScanFetchTask`，对流 split 返回 `OracleStreamFetchTask`（[OracleDialect.java:152-158](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L152-L158)）。

**Step 3：AbstractScanFetchTask 模板（LOW → 快照 → HIGH → 回填）**

Oracle 与 Postgres 共用 base 模板（[AbstractScanFetchTask.java:48-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L48-L116)）：

```java
// AbstractScanFetchTask.java:60-112（节选）
final Offset lowWatermark = dialect.displayCurrentOffset(sourceConfig); // Oracle: 当前 SCN
dispatchLowWaterMarkEvent(context, snapshotSplit, lowWatermark);         // LOW 信号
executeDataSnapshot(context);                                            // JDBC 快照
Offset highWatermark = context.getSourceConfig().isSkipSnapshotBackfill()
        ? lowWatermark
        : dialect.displayCurrentOffset(sourceConfig);                    // Oracle: 当前 SCN
dispatchHighWaterMarkEvent(context, snapshotSplit, highWatermark);       // HIGH 信号
StreamSplit backfillStreamSplit = createBackfillStreamSplit(lowWatermark, highWatermark);
if (!backfillStreamSplit.getEndingOffset().isAfter(backfillStreamSplit.getStartingOffset())) {
    dispatchEndWaterMarkEvent(context, backfillStreamSplit,
            backfillStreamSplit.getEndingOffset());                      // 无需回填，直接 END
} else {
    executeBackfillTask(context, backfillStreamSplit);                   // Oracle 实现
}
```

- LOW / HIGH 的位点由 `OracleDialect.displayCurrentOffset` 提供，即当前 SCN（[OracleDialect.java:67-73](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L67-L73)）
- 快照扫描：`OracleScanFetchTask.executeDataSnapshot` 构造 `OracleSnapshotSplitReadTask` 执行 JDBC 快照并校验结果（[OracleScanFetchTask.java:66-90](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L66-L90)）
- 是否需要回填：`backfillStreamSplit.getEndingOffset().isAfter(startingOffset)`；若 LOW == HIGH（或跳过回填）则直接 `END`（[AbstractScanFetchTask.java:96-113](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L96-L113)）

**Step 4：回填任务 executeBackfillTask（LogMiner 有界读取）**

`OracleScanFetchTask.executeBackfillTask` 用回填 `StreamSplit` 执行 LogMiner（[OracleScanFetchTask.java:93-109](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L93-L109)）：

```java
// OracleScanFetchTask.java:93-108（节选）
protected void executeBackfillTask(Context context, StreamSplit backfillStreamSplit) throws Exception {
    OracleSourceFetchTaskContext sourceFetchContext = (OracleSourceFetchTaskContext) context;
    final RedoLogSplitReadTask backfillRedoLogReadTask =
            createBackfillRedoLogReadTask(backfillStreamSplit, sourceFetchContext);
    // 从回填 split 的 startingOffset（LOW SCN）加载 LogMiner offset context
    final LogMinerOracleOffsetContextLoader loader =
            new LogMinerOracleOffsetContextLoader(sourceFetchContext.getDbzConnectorConfig());
    final OracleOffsetContext oracleOffsetContext =
            loader.load(backfillStreamSplit.getStartingOffset().getOffset());
    backfillRedoLogReadTask.execute(
            new StoppableChangeEventSourceContext(),
            sourceFetchContext.getPartition(), oracleOffsetContext);
}
```

- `createBackfillRedoLogReadTask` 构造 `RedoLogSplitReadTask`（继承 Debezium `LogMinerStreamingChangeEventSource`，[OracleStreamFetchTask.java:95-168](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleStreamFetchTask.java#L95-L168)），起止 SCN 即 `(LOW, HIGH)`（[OracleScanFetchTask.java:111-145](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L111-L145)）
- 有界读取（详见 4.3.4）：`EventProcessorFactory.reachEndingOffset` 对每条 `LogMinerEventRow` 的 `row.getScn()` 构造 `RedoLogOffset(scn)`，与 `endingOffset`（HIGH）比较，到达后派发 `WatermarkKind.END` 并停止 `ChangeEventSourceContext`（[EventProcessorFactory.java:266-296](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L266-L296)）

**Step 5：消费、发射与上报**

- `IncrementalSourceScanFetcher.pollWithBuffer` 合并（见 4.3.4）
- base `IncrementalSourceRecordEmitter.processElement`：HIGH 水位事件把 SCN 写入快照 split state（[IncrementalSourceRecordEmitter.java:94-127](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L94-L127)）；水位信号不下发
- `IncrementalSourceReader.reportFinishedSnapshotSplitsIfNeed` 以 `split.getHighWatermark()` 上报 High SCN（[IncrementalSourceReader.java:527-541](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L527-L541)）；Enumerator 调 `splitAssigner.onFinishedSplits` 并回 ACK（[IncrementalSourceEnumerator.java:171-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L171-L185)）

#### 4.3.4 回填合并与 Oracle 特有处理

**pollWithBuffer 的状态机**（[IncrementalSourceScanFetcher.java:146-201](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L146-L201)）：

```text
输入: [LOW][snapshot records][HIGH][redo change records in (LOW, HIGH)][END]
输出: [LOW][normalized READ records（按 key 合并）][HIGH]
```

```java
// IncrementalSourceScanFetcher.java:180-187（节选）
if (!reachChangeLogStart) {
    outputBuffer.put((Struct) record.key(), record); // HIGH 之前的快照行
} else {
    if (isChangeRecordInChunkRange(record)) {
        taskContext.rewriteOutputBuffer(outputBuffer, record); // HIGH 之后的回填变更
    }
}
```

- 第一条记录必须是 `LOW`（`assertLowWatermark`，[L256-262](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L256-L262)）
- 是否属于当前 chunk：`isChangeRecordInChunkRange` 要求是数据变更事件、表 ID 与当前 split 一致，并调用 `taskContext.isRecordBetween(record, splitStart, splitEnd)`（[L265-277](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L265-L277)）
- 合并逻辑（base 默认实现，Oracle 直接复用）：`JdbcSourceFetchTaskContext.rewriteOutputBuffer` 把 `CREATE`/`UPDATE` 转成 `op=READ`（`envelope.read(after, source, fetchTs)`）按 key 覆盖，`DELETE` 按 key 移除，遇到 `READ` 抛异常（[JdbcSourceFetchTaskContext.java:93-130](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L93-L130)）；`formatMessageTimestamp` 将快照阶段 `source.ts_ms` 置 0 并输出 READ 记录（[L133-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L133-L160)）
- 若 `scan.incremental.snapshot.backfill.skip=true`：走 `pollWithoutBuffer`，只返回 HIGH 之前快照记录并在 `END` 停止（[IncrementalSourceScanFetcher.java:131-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L131-L144)）；`AbstractScanFetchTask` 令 `HIGH = LOW` 并注释说明降级为 at-least-once（[AbstractScanFetchTask.java:76-86](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L76-L86)）

**Oracle 特有处理 1：chunk 区间判定要处理 ROWID**

Oracle 默认以 `ROWID` 作为 chunk key（[OracleChunkSplitter.java:170-174](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L170-L174)），而 `ROWID` 不在普通列结构里，而是携带在 Kafka Connect 记录的 **headers** 中。因此 Oracle 重写了 `getSplitType` 与 `isRecordBetween`（[OracleSourceFetchTaskContext.java:204-231](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L204-L231)）：

```java
// OracleSourceFetchTaskContext.java:210-231（节选）
@Override
public boolean isRecordBetween(SourceRecord record, Object[] splitStart, Object[] splitEnd) {
    RowType splitKeyType =
            getSplitType(getDatabaseSchema().tableFor(SourceRecordUtils.getTableId(record)));
    // 默认 ROWID chunk key：从 ConnectHeaders 中取出 ROWID 与区间比较
    if (splitKeyType.getFieldNames().contains(ROWID.class.getSimpleName())) {
        ConnectHeaders headers = (ConnectHeaders) record.headers();
        ROWID rowId = new ROWID(headers.iterator().next().value().toString());
        Object[] rowIds = new ROWID[] {rowId};
        return SplitKeyUtils.splitKeyRangeContains(rowIds, splitStart, splitEnd);
    } else {
        Object[] key = SplitKeyUtils.getSplitKey(splitKeyType, record, getSchemaNameAdjuster());
        return SplitKeyUtils.splitKeyRangeContains(key, splitStart, splitEnd);
    }
}
```

**Oracle 特有处理 2：回填任务的 Debezium 配置**

- `createBackfillRedoLogReadTask` 把 `table.include.list` 特化为 **`schema.table`（不带 database 前缀）**，注释说明 LogMiner 查询 Redo Log 时内部表名不带 database 前缀，带前缀会导致回填失败并影响一致性；同时关闭心跳（[OracleScanFetchTask.java:111-133](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L111-L133)）
- 用 `LogMinerOracleOffsetContextLoader` 从回填 split 的 `startingOffset`（LOW SCN）还原 `OracleOffsetContext`（[L100-104](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L100-L104)）
- **没有复制槽**：与 Postgres 不同，Oracle 没有逻辑复制槽来钉住日志；回填 `(LOW, HIGH)` 依赖 **归档日志** 仍可读（归档日志保留策略是 Oracle 的运维前提，见第 8 节）

**Oracle 特有处理 3：LogMiner 行级 SCN 有界停止**

`OracleStreamFetchTask.RedoLogSplitReadTask` 继承 `LogMinerStreamingChangeEventSource`，其 `createProcessor` 委托 `EventProcessorFactory.createProcessor`（[OracleStreamFetchTask.java:150-167](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleStreamFetchTask.java#L150-L167)）；`EventProcessorFactory` 按 LogMiner buffer 类型（`MEMORY` / `INFINISPAN_EMBEDDED` / `INFINISPAN_REMOTE`）创建对应 CDC 子类（[EventProcessorFactory.java:57-115](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L57-L115)），每个子类在 `processRow` 开头先调用 `reachEndingOffset`（[L155-163](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L155-L163)、[L205-213](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L205-L213)、[L255-263](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L255-L263)）。`reachEndingOffset` 在有界读时（`endingOffset != NO_STOPPING_OFFSET`，[L298-300](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L298-L300)）逐行判断 `new RedoLogOffset(row.getScn())` 是否 `isAtOrAfter(endingOffset)`，到达即派发 `WatermarkKind.END` 并停止（[L266-296](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L266-L296)）。

#### 4.3.5 增量过滤：shouldEmit 与 ROWID 特判

全局 `StreamSplit` 由 `HybridSplitAssigner.createStreamSplit` 构造：起点为所有已完成快照 split 的 high watermark **最小值**（SCN），snapshot-only 模式下终点为**最大值**，并携带 `FinishedSnapshotSplitInfo`（[HybridSplitAssigner.java:296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350)、[L330-336](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L330-L336)）。

`IncrementalSourceStreamFetcher`（[IncrementalSourceStreamFetcher.java:55-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L55-L285)）：

- 初始化：`isBackfillSkipped = sourceConfig.isSkipSnapshotBackfill()`、`supportsSplitKeyOptimization = taskContext.supportsSplitKeyOptimization()`（[L82-83](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L82-L83)）
- **Oracle 的 `supportsSplitKeyOptimization()` 返回 `false`**（[OracleSourceFetchTaskContext.java:233-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L233-L236)），因为 chunk key 默认是 ROWID 且要从 headers 提取；因此 `shouldEmit` 走**线性遍历**分支，`configureFilter` 也不会对表内 split 排序（[L252-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L252-L285)）
- `submitTask` 先 `configureFilter` 再启动流任务（[L88-108](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L88-L108)）；`pollSplitRecords` 遇到 `END` 水位停止并 `break`（[L116-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L116-L144)）

```java
// IncrementalSourceStreamFetcher.java:190-228（节选，Oracle 走 else 分支）
protected boolean shouldEmit(SourceRecord sourceRecord) {
    if (taskContext.isDataChangeRecord(sourceRecord)) {
        TableId tableId = taskContext.getTableId(sourceRecord);
        Offset position = taskContext.getStreamOffset(sourceRecord); // Oracle: RedoLogOffset(SCN)
        if (hasEnterPureStreamPhase(tableId, position)) {
            return true;
        }
        if (finishedSplitsInfo.containsKey(tableId)) {
            if (isBackfillSkipped) {
                return true;
            }
            List<FinishedSnapshotSplitInfo> tableSplits = finishedSplitsInfo.get(tableId);
            if (supportsSplitKeyOptimization) {
                // MySQL/Postgres 等支持 split key 优化的通道
                ...
            } else {
                // Oracle：逐 split 用 isRecordBetween（内部处理 ROWID）判断区间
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
    // schema change 事件与信号事件始终下发
    return true;
}
```

- `position.isAfter(highWatermark)` 对 Oracle 是 **SCN 比较**（`RedoLogOffset.compareTo`，[RedoLogOffset.java:70-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffset.java#L70-L97)）
- `hasEnterPureStreamPhase`：位点 `isAtOrAfter` 该表最大 high watermark 后进入 `pureStreamPhaseTables`，后续直接放行（[IncrementalSourceStreamFetcher.java:230-250](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L230-L250)）
- 非数据变更事件（schema change、信号）总是返回 true（[L225-227](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L225-L227)）

按每个 split 自己的 high watermark 过滤的判定表（SCN 为示意值）：

| 事件 | 命中 split | 该 split HIGH | `position.isAfter(HIGH)` | 结果 |
| --- | --- | --- | --- | --- |
| key ∈ `[0,1000)`，SCN=1500 | split-0（HIGH=2000） | 2000 | false | 丢弃（已在 split-0 回填中合并） |
| key ∈ `[1000,2000)`，SCN=1800 | split-1（HIGH=2100） | 2100 | false | 丢弃（已在 split-1 回填中合并） |
| key ∈ `[0,1000)`，SCN=2050 | split-0（HIGH=2000） | 2000 | true | 下发 |
| 任意，SCN ≥ 2100 | 进入纯流阶段 | — | — | 直接下发 |

**有界流读取（snapshot-only）与 END**：普通增量时 `StreamSplit.endingOffset = NO_STOPPING_OFFSET`；snapshot-only 时为各 split 最大 HIGH。`RedoLogSplitReadTask` 对两种流 split 一视同仁，由 `EventProcessorFactory.reachEndingOffset` 在行 SCN 达到 `endingOffset` 时派发 `WatermarkKind.END` 并停止（[EventProcessorFactory.java:266-296](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L266-L296)）。

#### 4.3.6 完整示例：快照期间的并发 UPDATE

假设表 `orders` 两块快照 split（按默认 ROWID 切分）：`split-0` 覆盖 ROWID 区间 `[a, b)`，`split-1` 覆盖 `[b, c)`；SCN 为实现示意值：

```mermaid
sequenceDiagram
    participant F as OracleScanFetchTask
    participant DB as Oracle Redo Log
    participant Q as ChangeEventQueue
    participant B as 回填 RedoLogSplitReadTask (LogMiner)
    F->>DB: displayCurrentOffset()（LOW = SCN 1000）
    F->>Q: LOW 信号(split-0, offset=SCN 1000)
    F->>DB: JDBC 快照读取 split-0 的 [a, b)
    DB-->>F: 快照行（某行 id=10 amount=100）
    DB->>DB: 并发更新 id=10 amount=200（SCN 1500）
    DB->>DB: INSERT id=1500（SCN 1800）
    F->>DB: displayCurrentOffset()（HIGH = SCN 2000）
    F->>Q: HIGH 信号(split-0, offset=SCN 2000)
    F->>B: executeBackfillTask: LogMiner 读取 (1000, 2000)
    B->>Q: UPDATE id=10 / INSERT id=1500
    B->>Q: 行 SCN >= 2000 → END 信号并停止
    F->>F: pollWithBuffer: rewriteOutputBuffer 合并
    Note over F: id=10 被覆盖为 200；不在 split 区间的变更被忽略
    F->>Q: 输出 [LOW][id=10 amount=200 等 READ 行][HIGH]
```

后续：split-0 上报 `HIGH=SCN 2000`；若 split-1 的 `HIGH=SCN 2100`，全局 `StreamSplit` 从 SCN 2000 开始 LogMiner 读取。对 `id=10 @1500`：命中 split-0，`1500.isAfter(2000)` 为 false → 丢弃；对 `id=1500 @1800`：命中 split-1，`1800.isAfter(2100)` 为 false → 丢弃；`id=10 @2050`：命中 split-0，`2050.isAfter(2000)` 为 true → 下发；SCN 超过 2100 后进入纯流阶段全部放行。

#### 4.3.7 Checkpoint 与状态恢复

- **快照 split 状态**：base `SnapshotSplitState` 持有 `highWatermark`（[SnapshotSplitState.java:25-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java#L25-L41)）；`IncrementalSourceRecordEmitter` 在收到 HIGH 水位时写入（[IncrementalSourceRecordEmitter.java:97-103](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L97-L103)）
- **流 split 状态**：数据变更推进流 split 的 `startingOffset`（[IncrementalSourceRecordEmitter.java:113-117](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L113-L117)、[L139-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L139-L144)）；`getOffsetPosition` 通过 `OffsetFactory`（`RedoLogOffsetFactory`）构造 `RedoLogOffset`（[L150-161](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L150-L161)）
- **完成上报与全局流 split**：Reader 上报每个完成快照 split 的 HIGH SCN（[IncrementalSourceReader.java:527-541](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L527-L541)）；Enumerator 更新分配器并回 ACK（[IncrementalSourceEnumerator.java:171-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L171-L185)）；`HybridSplitAssigner.getNext` 等到 initial assigning 结束才分配 `StreamSplit`（[HybridSplitAssigner.java:170-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L170-L209)），`createStreamSplit` 计算起点/终点（[L296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350)）
- **Oracle 无外部 offset 存储**：没有复制槽或日志位点提交；SCN 位点只保存在 Flink split state/checkpoint 中。`OracleSourceFetchTaskContext.loadStartingOffsetState` 对快照 split 使用 `RedoLogOffset.INITIAL_OFFSET`，对流 split 使用其 `startingOffset`（[L273-281](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L273-L281)）。因此恢复时依赖 checkpoint 中的 split 状态；同时回填所需的归档日志必须仍可访问
- **snapshot-only**：`endingOffset` 为各 split 最大 HIGH（[HybridSplitAssigner.java:330-336](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L330-L336)），`reachEndingOffset` 到点发 END 后结束，无需像 Postgres 那样清理复制槽

#### 4.3.8 边界情况与一致性语义

| 场景 | 源码行为 | 一致性语义 |
| --- | --- | --- |
| 有主键/ROWID + 默认回填 | `pollWithBuffer` 回填合并；`StreamSplit` 按 per-split HIGH 过滤（SCN 比较） | 在 Flink checkpoint 语义下 exactly-once：每条 key 变更只输出一次，快照等价于各 split 的 HIGH(SCN) 时刻视图 |
| `scan.incremental.snapshot.backfill.skip=true` | `HIGH = LOW`（[AbstractScanFetchTask.java:76-86](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L76-L86)）；`pollWithoutBuffer` 不合并（[IncrementalSourceScanFetcher.java:131-144](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L131-L144)）；`shouldEmit` 直接放行（[IncrementalSourceStreamFetcher.java:199-202](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L199-L202)） | 降级为 **at-least-once**：快照期间的变更会在流阶段重放 |
| snapshot-only | `StreamSplit.endingOffset = max HIGH`；`reachEndingOffset` 到点派发 END 并停止 | 只读快照后退出；无外部复制槽需要清理 |
| ROWID 切分键（默认） | `getSplitType` 返回 ROWID 类型；`isRecordBetween` 从 `ConnectHeaders` 读取 ROWID 判断区间（[OracleSourceFetchTaskContext.java:210-231](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L210-L231)）；`supportsSplitKeyOptimization=false`（[L233-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L233-L236)） | 流过滤为逐 split 线性扫描；不依赖普通列值，但当 split 数量很大时开销更高 |
| 回填依赖归档日志 | `RedoLogSplitReadTask` 播放 `(LOW, HIGH)` 的 Redo Log；Oracle 无复制槽，日志保留靠归档策略 | 归档日志被清理会导致回填失败；需按第 8 节配置归档与保留 |
| 非数据变更事件（schema change 等） | `shouldEmit` 对非数据变更返回 true（[IncrementalSourceStreamFetcher.java:225-227](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L225-L227)）；Source 侧由 `OracleSchemaChangeEventHandler` 处理 source info | 不受按 key 水位过滤影响 |
| Pipeline 懒发 `CreateTableEvent` | 快照 split 的 LOW 水位触发 `sendCreateTableEvent`（[OraclePipelineRecordEmitter.java:105-144](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OraclePipelineRecordEmitter.java#L105-L144)） | 与水位机制协同，避免启动时集中发送 DDL |
| Chunk key 变更/非 ROWID | 非 ROWID 时 `isRecordBetween` 走 `SplitKeyUtils.getSplitKey` + 区间比较（[OracleSourceFetchTaskContext.java:226-230](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L226-L230)） | key 应为稳定列；与 MySQL 一样，chunk key 变动会影响精确一次语义；无主键表另见 4.3.12 |

#### 4.3.9 排障速查

| 现象 / 日志 | 可能原因 | 处理建议 |
| --- | --- | --- |
| `The first record should be low watermark signal event, but actual is ...`（[IncrementalSourceScanFetcher.java:256-262](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L256-L262)） | 快照输出首条事件不是 LOW：队列顺序被破坏或任务异常 | 检查是否定制改动 FetchTask/队列；确认未开启 Debezium 队列缓冲 |
| `Read split ... error due to ...`（[IncrementalSourceScanFetcher.java:203-211](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L203-L211)、流侧 [IncrementalSourceStreamFetcher.java:146-154](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L146-L154)） | 快照/回填/流读取任务异常：归档日志缺失、LogMiner 权限不足、补充日志未开启等 | 查看原始堆栈；按第 8 节检查归档、补充日志与 LogMiner 权限 |
| `{} can not convert to RowId`（[OracleSourceFetchTaskContext.java:219-223](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L219-L223)） | `isRecordBetween` 从 `ConnectHeaders` 解析 ROWID 失败 | 确认 Debezium 记录头包含合法 ROWID；检查是否改过 chunk key 或 header 处理 |
| `Data change record shouldn't use READ operation...`（[JdbcSourceFetchTaskContext.java:123-127](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L123-L127)） | 回填 `rewriteOutputBuffer` 收到不应出现的 READ 操作记录 | 通常意味着记录构造异常或被错误改写；检查来源事件类型 |
| 回填失败 / 数据缺失 | 快照期间所需归档日志已被清理（Oracle 无复制槽保留日志）；或补充日志未开启导致 before 缺失 | 调大归档日志保留时间/空间；执行 `ALTER DATABASE/TABLE ADD SUPPLEMENTAL LOG DATA`；新增一致快照重新初始化 |
| 下游出现重复数据 | 开启 `scan.incremental.snapshot.backfill.skip=true` | 关闭该选项，重新初始化快照 |
| 快照/过滤阶段 CPU 偏高 | `supportsSplitKeyOptimization=false`，流过滤对每个表逐 split 调 `isRecordBetween` | 合理增大 chunk size 减少 split 数量；关注 split 数量与并行度 |

#### 4.3.10 LOW 与 HIGH 的精确读取时机

LOW / HIGH 都在**该 split 的快照 FetchTask 内**读取：分配 split 时不读、回填阶段也不读（只把两个位点当区间边界）：

| 位点 | 读取位置 | 读取方式 | 与其它步骤的关系 |
| --- | --- | --- | --- |
| `LOW` | `AbstractScanFetchTask.execute` 开头（[L60-L65](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L60-L65)） | `dialect.displayCurrentOffset` → `OracleDialect.displayCurrentOffset`（[L67-L73](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L67-L73)）→ `OracleConnectionUtils.currentRedoLogOffset`（[L67-L89](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/utils/OracleConnectionUtils.java#L67-L89)）执行 `SELECT CURRENT_SCN FROM V$DATABASE`（SQL 常量见 [L50](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/utils/OracleConnectionUtils.java#L50)），得到 `RedoLogOffset(scn)` | 在 `executeDataSnapshot`（`OracleSnapshotSplitReadTask` 的 JDBC 快照）之前；Oracle 没有建槽等前置步骤；读完立即派发 `LOW` 信号 |
| `HIGH` | `executeDataSnapshot` 返回后（[L83-L91](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L83-L91)） | 再次执行 `SELECT CURRENT_SCN FROM V$DATABASE` 获取当前 SCN；若 `isSkipSnapshotBackfill()` 为 true 则不查询，直接 `HIGH := LOW` | 快照扫描全部完成后、LogMiner 回填 `RedoLogSplitReadTask` 开始之前；读完立即派发 `HIGH` 信号 |

- 两次读取都通过 JDBC 向 Oracle 查询当前 SCN，只是「读快照前后两个时刻」的日志位点，不绑定快照查询自身的读视图，因此需要 `(LOW, HIGH)` 回填
- 回填/有界流读取的 `END` 不是从数据库读的位点：`EventProcessorFactory.reachEndingOffset` 在 `LogMinerEventRow.getScn()` 达到 `endingOffset` 时派发 `WatermarkKind.END`（[EventProcessorFactory.java:266-296](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L266-L296)）

#### 4.3.11 作用范围：split 级、表级与作业级

Watermark Signal 算法不是「整张表一个一致性点」，也不是「整个 task 一把锁」，而是分层配合：

| 维度 | 粒度 | 说明 / 关键实现 |
| --- | --- | --- |
| 水位（LOW/HIGH）与回填 | **split 级（表 + chunk）** | 每个 `SnapshotSplit` 独立记录 LOW/HIGH（SCN，[AbstractScanFetchTask.java:60-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L60-L112)）；`SnapshotSplitState` 按 split 保存 `highWatermark`（[SnapshotSplitState.java:25-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java#L25-L41)）；`FinishedSnapshotSplitInfo` 带 `TableId`、区间与 HIGH（[FinishedSnapshotSplitInfo.java:36-47](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/FinishedSnapshotSplitInfo.java#L36-L47)） |
| 增量过滤与纯流阶段 | **表级 + split 级** | `IncrementalSourceStreamFetcher` 的 `finishedSplitsInfo` 按 `TableId` 聚合；`shouldEmit` 先用 `taskContext.getTableId(record)` 找表，再按 split 区间与各自 HIGH 判断（[IncrementalSourceStreamFetcher.java:190-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L228)、[L252-285](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L252-L285)）；Oracle `supportsSplitKeyOptimization=false`，按表线性遍历各自 split（见 4.3.5 节）；`pureStreamPhaseTables` 按表独立推进（[L230-250](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L230-L250)） |
| 阶段切换与状态协调 | **单个 Source（连接器实例）级** | `OracleIncrementalSource` 复用 base `IncrementalSource.createEnumerator`（[IncrementalSource.java:146-207](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L146-L207)），一个 source 实例一个 Enumerator；等全部快照 split 完成才分配全局唯一 `StreamSplit`（[HybridSplitAssigner.java:170-209](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L170-L209)、[L296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350)）；状态按 source 维度 checkpoint / 恢复 |
| 端到端一致性 | **Flink 作业级** | 不同 Source 实例水位独立；作业级一致性由 Flink checkpoint 屏障对齐各 subtask 状态 + sink 事务/两阶段提交保证 |

关键推论：

- 同一张表的不同 split 有各自的 HIGH（SCN），不存在「整表统一快照时点」；每个 chunk 输出等价于自身 HIGH 时刻视图，再由增量事件衔接
- 多表可处于不同阶段：表 A 仍在快照回填窗口时，表 B 可能已进入纯流阶段，表级过滤与 `pureStreamPhaseTables` 互不影响
- 多个 Source 不共享水位；跨源一致性交给 Flink checkpoint（及 sink 2PC）
- 全局唯一的 `StreamSplit` 由单个 reader 单线程消费（`IncrementalSourceStreamFetcher` 单线程执行器 + LogMiner 读取），只有快照 split 可以并行

#### 4.3.12 Oracle 无主键表与 ROWID 的关系

**结论**：Oracle 表同样存在无主键表；官方文档从 3.4.0 起声明支持（[oracle-cdc.md:756-789](../docs/content/docs/connectors/flink-sources/oracle-cdc.md#L756-L789)），但 Oracle 的 `ROWID` 只用于 **chunk key 与 split 归属判定**，并不会自动成为 Debezium 的 record key，因此 Oracle 的无主键路径与 MySQL 有明显差异。

**1. chunk key 选择规则**

`ChunkUtils.getChunkKeyColumn`（[ChunkUtils.java:49-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/util/ChunkUtils.java#L49-L78)）：

```java
// ChunkUtils.java:49-78（节选）
public static Column getChunkKeyColumn(Table table, @Nullable String chunkKeyColumn) {
    List<Column> primaryKeys = table.primaryKeyColumns();

    if (primaryKeys.isEmpty() && chunkKeyColumn == null) {
        throw new ValidationException(
                "To use incremental snapshot, 'scan.incremental.snapshot.chunk.key-column' must be set when the table doesn't have primary keys.");
    }

    List<Column> searchColumns = table.columns();
    if (chunkKeyColumn != null) {
        // 在全部列中查找，不限于主键列
        ...
    }
    // Use the ROWID column as the chunk key column by default for oracle cdc connector
    return Column.editor().jdbcType(Types.VARCHAR).name(ROWID.class.getSimpleName()).create();
}
```

| 表结构 / 配置 | 切分列 | 说明 |
| --- | --- | --- |
| 有主键，未配 `chunk.key-column` | **ROWID** | Oracle 默认按 ROWID 不均匀切分，不是主键第一列（与 MySQL/Postgres 不同） |
| 有主键，配置 `chunk.key-column=X` | `X` | `X` 可为任意已存在列；文档警告非主键列被更新时可能跨 split 产生不一致 |
| 无主键，未配 `chunk.key-column` | — | 抛 `ValidationException`，提示无主键表必须设置 `scan.incremental.snapshot.chunk.key-column` |
| 无主键，配置 `chunk.key-column=X` | `X` | 必须是表中的真实列；不能直接填 `ROWID`（`ROWID` 不在 `table.columns()` 元数据中） |

ROWID 作为默认 chunk key 的配套实现：

- **切分**：`OracleChunkSplitter` 把 ROWID 视为非均匀列，并用 `CHARTOROWID(?) ... ORDER BY ROWIDS` 比较 ROWID 大小（[OracleChunkSplitter.java:98-105](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L98-L105)、[L109-167](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L109-L167)）
- **快照 SQL**：`OracleUtils.buildSplitScanQuery` 以 `splitKeyType` 生成 `ROWID <= ?` / `ROWID >= ?` 等条件，扫描仍是 `SELECT *`，不会选出 ROWID 列（[OracleUtils.java:107-163](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/utils/OracleUtils.java#L107-L163)）
- **流式记录带 ROWID**：`LogMinerChangeRecordEmitter` 把 `dmlEvent.getRowId()`（[AbstractLogMinerEventProcessor.java:431-464](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/io/debezium/connector/oracle/logminer/processor/AbstractLogMinerEventProcessor.java#L431-L464)）写入记录的 `ConnectHeaders`（[LogMinerChangeRecordEmitter.java:95-100](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/io/debezium/connector/oracle/logminer/LogMinerChangeRecordEmitter.java#L95-L100)）
- **归属判定**：`OracleSourceFetchTaskContext.isRecordBetween` 在 split key 含 `ROWID` 时从 headers 取 ROWID 与 split 区间比较；非 ROWID 时走 `SplitKeyUtils.getSplitKey`，从 `record.key()` 取值（[OracleSourceFetchTaskContext.java:211-230](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L211-L230)）
- **无二分优化**：`supportsSplitKeyOptimization()` 返回 false，流过滤对每张表线性遍历 split（[OracleSourceFetchTaskContext.java:233-236](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L233-L236)）

也就是说，`ROWID` 只存在于 Oracle 物理行与 LogMiner header 中，**不进入 Debezium record 的 key/value Struct**；下游看到的主键仍由 Oracle 表的主键约束决定。

**2. 官方无主键表语义与警告**

官方文档（[oracle-cdc.md:756-789](../docs/content/docs/connectors/flink-sources/oracle-cdc.md#L756-L789)）：

- 无主键表必须配置 `scan.incremental.snapshot.chunk.key-column`，并指定一个非空字段；若表上有索引，尽量选择索引中的列以加快查询
- 处理语义由该列行为决定：
  - 该列不发生更新：保证 exactly-once；
  - 该列发生更新：仅保证 at-least-once，可下游指定主键并做幂等处理
- Warning：有主键表（PK `id`）却把非主键列（如 `pid`）作为 `chunk.key-column` 时，如 `pid` 从 2 更新为 4 且发生在两个 split 的 LOW/HIGH 之间，Split 0 会读到 `[id=0, pid=2]`、Split 1 会读到 `[id=0, pid=4]`；两者处理顺序无法保证，最终 `pid` 可能是 2 或 4，产生数据不一致

**3. 与 MySQL 无主键合并逻辑的差异**

MySQL 对 `record.key() == null` 有专门处理，Oracle 复用的 `flink-cdc-base` 没有：

| 环节 | MySQL（自研框架） | Oracle（`flink-cdc-base`） |
| --- | --- | --- |
| 快照缓冲 | `Map<Struct, List<SourceRecord>>`；`record.key() != null` 用 key，否则用 `record.value()` 整个 envelope 作 key（[SnapshotSplitReader.java:346-364](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/debezium/reader/SnapshotSplitReader.java#L346-L364)） | 只有 `Map<Struct, SourceRecord> outputBuffer`，直接 `put((Struct) record.key(), record)`（[IncrementalSourceScanFetcher.java:146-201](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L146-L201)） |
| 回填合并 | `RecordUtils.upsertBinlog` 按 `hasPrimaryKey = binlogRecord.key() != null` 分支；无主键时用 BEFORE/AFTER 转 READ envelope 做删除/替换，并保留空 key 列表（[RecordUtils.java:96-172](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L96-L172)、[L174-211](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L174-L211)、[L213-221](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-mysql-cdc/src/main/java/org/apache/flink/cdc/connectors/mysql/source/utils/RecordUtils.java#L213-L221)） | `JdbcSourceFetchTaskContext.rewriteOutputBuffer` 按 `changeRecord.key()`：CREATE/UPDATE 用 `envelope.read(after...)` 覆盖，DELETE 移除（[JdbcSourceFetchTaskContext.java:93-130](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L93-L130)） |
| 非 ROWID chunk key 取值 | `SplitKeyUtils.getSplitKey(RowType, adjuster, chunkKeyStruct)` 从 BEFORE/AFTER Struct 取 | `SplitKeyUtils.getSplitKey(splitBoundaryType, dataRecord, adjuster)` 固定取 `((Struct) dataRecord.key()).get(field)`（[SplitKeyUtils.java:236-242](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/utils/SplitKeyUtils.java#L236-L242)） |
| 大字段 key 内存风险 | 无主键时整行 envelope value 作 key，TEXT/CLOB/BLOB 参与 `Struct` 深比较/深哈希，历史空 key 可能堆积 | base 路径没有整行 value key，风险形式不同（仍受快照队列行内存影响） |

**4. 当前实现中的 null key 风险（基于 master 源码静态推导）**

- Debezium Oracle 版本为 `1.9.8.Final`（[pom.xml:91](../pom.xml#L91)）。Debezium `TableSchemaBuilder` 的 key 只来自主键列或自定义 `keyMapper`（`msg.key.columns`）：无主键且未配置 `msg.key.columns` 时，`keySchema` 与 `keyGenerator` 均为 null，`TableSchema.keyFromColumnData` 返回 null，因此 snapshot 与 LogMiner 变更记录的 `SourceRecord.key()` 都是 `null`（通过本地 `debezium-core-1.9.8.Final.jar` 的 `TableSchemaBuilder` / `TableSchema` 字节码确认）
- 对 base 合并与过滤链路的影响：
  1. `pollWithBuffer` 快照阶段执行 `outputBuffer.put((Struct) record.key(), record)`（[IncrementalSourceScanFetcher.java:180-187](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L180-L187)）：key 为 null 时同一 split 的所有快照行落入同一个 `null` 槽位并互相覆盖，只保留最后一条；
  2. `rewriteOutputBuffer` 同样按 `(Struct) changeRecord.key()` 做 `put/remove`（[JdbcSourceFetchTaskContext.java:93-130](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L93-L130)），无主键变更记录同样共用 null key；
  3. 非 ROWID chunk key 的 `isRecordBetween` 调用 `SplitKeyUtils.getSplitKey`，内部执行 `((Struct) dataRecord.key()).get(field)`（[SplitKeyUtils.java:236-242](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/utils/SplitKeyUtils.java#L236-L242)）：null key 会直接 NPE；即使表有主键但 `chunk.key-column` 是非主键列（如 `CUSTOMERS` 的 `NAME`）且 Debezium key 只有 `{ID}`，`Struct.get("NAME")` 也会抛 `DataException: NAME is not a valid field name`（Kafka Connect `Struct.lookupField` 行为），除非通过 Debezium `msg.key.columns` 把该列加入 key；
  4. 这些判断不限于快照合并：流阶段未进入纯流期时，`shouldEmit` 也会逐 split 调用 `isRecordBetween`（[IncrementalSourceStreamFetcher.java:190-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L228)）
- 测试覆盖情况：`OracleSourceITCase.testTableWithChunkColumnOfNoPrimaryKey`（[OracleSourceITCase.java:386-399](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/test/java/org/apache/flink/cdc/connectors/oracle/source/OracleSourceITCase.java#L386-L399)）使用的 `CUSTOMERS` 表其实有 `PRIMARY KEY(ID)`（[customer.sql:21-27](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/test/resources/ddl/customer.sql#L21-L27)），且 DML 在快照数据读取完之后才写入；它验证的是“有主键表 + 非主键 chunk key”，并未覆盖真正无主键表在并发回填窗口内的合并。官方文档的 "Tables Without primary keys" 小节与 `scan.incremental.snapshot.chunk.key-column` 说明来自文档更新（[oracle-cdc.md:439-447](../docs/content/docs/connectors/flink-sources/oracle-cdc.md#L439-L447)），按当前 master 代码，真正无主键表不能只依赖这两个文档说明。

**5. 大字段影响与实践建议**

- Oracle base 路径没有把整行 envelope 作为 map key，因此 MySQL 3.4.7 的“整行 Struct 深比较 + 大字段占内存 + 历史空 key 堆积”问题不会以同样形式出现
- 但 Oracle 快照队列仍持有完整行（快照模式队列大小取 `getSplitSize()`，[OracleSourceFetchTaskContext.java:123-132](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L123-L132)），CLOB/BLOB 行仍会占内存；若为无主键表配置 `msg.key.columns` 且包含大字段，则 key 的 `Struct.equals/hashCode` 同样会对这些字段做深比较/深哈希
- Pipeline 侧无主键表生成的 CDC Schema 主键列表为空（[OracleSchemaUtils.java:143-158](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/utils/OracleSchemaUtils.java#L143-L158)；`getTablePks` 查询 `all_constraints ... constraint_type = 'P'`，[L193-203](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/utils/OracleSchemaUtils.java#L193-L203)），需要 UPSERT 的下游 sink 通常要求主键

建议：

1. 尽量为 Oracle 表建立主键或唯一索引
2. 确实无主键时，按文档配置 `chunk.key-column`，选择非空、稳定、有索引的列；该列被更新会降级为 at-least-once，下游加主键做幂等
3. 按当前 master 代码，真正无主键表还需额外确保 Debezium key 非空（例如通过 Debezium 属性配置 `msg.key.columns` 并让 key 包含 `chunk.key-column`），并在并发 DML + checkpoint 场景下验证合并与过滤行为
4. 大字段表配合调小 `scan.incremental.snapshot.chunk.size`，并监控快照队列与内存占用

---

## 5. Offset：SCN

### 5.1 RedoLogOffset

`RedoLogOffset` 继承 base 的 `Offset`（[RedoLogOffset.java:31-110](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffset.java#L31-L110)）：

| 字段 key | 常量 | 含义 |
| --- | --- | --- |
| `scn` | `SCN_KEY` | 当前位点 SCN |
| `commit_scn` | `COMMIT_SCN_KEY` | 提交 SCN |
| `lcr_position` | `LCR_POSITION_KEY` | LCR 位置（可为 null） |

关键代码（[L35-56](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffset.java#L35-L56)、[L70-97](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffset.java#L70-L97)）：

```java
// RedoLogOffset.java:35-56（节选）
public static final String SCN_KEY = "scn";
public static final String COMMIT_SCN_KEY = "commit_scn";
public static final String LCR_POSITION_KEY = "lcr_position";
public static final RedoLogOffset INITIAL_OFFSET = new RedoLogOffset(0L);
public static final RedoLogOffset NO_STOPPING_OFFSET = new RedoLogOffset(Long.MIN_VALUE);

public RedoLogOffset(Long scn, Long commitScn, @Nullable String lcrPosition) {
    Map<String, String> offsetMap = new HashMap<>();
    offsetMap.put(SCN_KEY, String.valueOf(scn));
    offsetMap.put(COMMIT_SCN_KEY, String.valueOf(commitScn));
    offsetMap.put(LCR_POSITION_KEY, lcrPosition);
    this.offset = offsetMap;
}
```

```java
// RedoLogOffset.java:70-97（节选）
@Override
public int compareTo(Offset offset) {
    RedoLogOffset that = (RedoLogOffset) offset;
    // NO_STOPPING_OFFSET 被视为最大位点
    if (NO_STOPPING_OFFSET.equals(that) && NO_STOPPING_OFFSET.equals(this)) {
        return 0;
    }
    if (NO_STOPPING_OFFSET.equals(this)) {
        return 1;
    }
    if (NO_STOPPING_OFFSET.equals(that)) {
        return -1;
    }
    String scnStr = this.getScn();
    String targetScnStr = that.getScn();
    if (StringUtils.isNotEmpty(targetScnStr)) {
        if (StringUtils.isNotEmpty(scnStr)) {
            Scn scn = Scn.valueOf(scnStr);
            Scn targetScn = Scn.valueOf(targetScnStr);
            return scn.compareTo(targetScn); // 按 SCN 排序
        }
        return -1;
    } else if (StringUtils.isNotEmpty(scnStr)) {
        return 1;
    }
    return 0;
}
```

- `NO_STOPPING_OFFSET` 用 `Long.MIN_VALUE` 作哨兵值，在 `compareTo` 中被单独判定为最大值，保证它永远大于真实 SCN
- 所有水位比较（LOW/HIGH/ENDING）最终都落到 SCN 的数值比较上

### 5.2 RedoLogOffsetFactory 的约束

`RedoLogOffsetFactory` 继承 base 的 `OffsetFactory`（[RedoLogOffsetFactory.java:26-64](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffsetFactory.java#L26-L64)）：

| 方法 | 行为 | 行号 |
| --- | --- | --- |
| `newOffset(Map<String, String>)` | 返回 `new RedoLogOffset(offset)` | [L33-35](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffsetFactory.java#L33-L35) |
| `newOffset(String filename, Long position)` | 抛 `UnsupportedOperationException` | [L38-42](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffsetFactory.java#L38-L42) |
| `newOffset(Long position)` | 抛 `UnsupportedOperationException` | [L44-48](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffsetFactory.java#L44-L48) |
| `createTimestampOffset(long)` | 抛 `UnsupportedOperationException` | [L50-54](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffsetFactory.java#L50-L54) |
| `createInitialOffset()` | 返回 `RedoLogOffset.INITIAL_OFFSET` | [L56-59](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffsetFactory.java#L56-L59) |
| `createNoStoppingOffset()` | 返回 `RedoLogOffset.NO_STOPPING_OFFSET` | [L61-64](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffsetFactory.java#L61-L64) |

结论：Oracle 的增量快照框架不支持按文件/位点/时间戳构造 offset，这与 Pipeline 只支持 `initial` / `latest-offset` / `snapshot` 三种启动模式相吻合（见 [oracle.md:293-310](../docs/content/docs/connectors/pipeline-connectors/oracle.md#L293-L310) 与 [OracleDataSourceFactory.java:262-284](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/factory/OracleDataSourceFactory.java#L262-L284)）。

---

## 6. Schema Change 处理

### 6.1 Source 侧 OracleSchemaChangeEventHandler

- `OracleSourceConfigFactory` 设置 `database.history` 为 `EmbeddedFlinkDatabaseHistory` 并开启 `database.history.skip.unparseable.ddl`、`database.history.refer.ddl`（[OracleSourceConfigFactory.java:77-84](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/config/OracleSourceConfigFactory.java#L77-L84)）
- `OracleSourceFetchTaskContext` 在 `EventDispatcher` 装配时使用 `OracleSchemaChangeEventHandler`（[OracleSourceFetchTaskContext.java:144-150](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L144-L150)）
- 该 handler 的 `parseSource` 从 Debezium `SchemaChangeEvent` 的 source struct 里取出 `SCN_KEY` 作为 source info（[OracleSchemaChangeEventHandler.java:34-46](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/handler/OracleSchemaChangeEventHandler.java#L34-L44)）：

```java
// OracleSchemaChangeEventHandler.java:36-43（节选）
@Override
public Map<String, Object> parseSource(SchemaChangeEvent event) {
    Map<String, Object> source = new HashMap<>();
    Struct sourceInfo = event.getSource();
    String scn = sourceInfo.getString(SCN_KEY);
    source.put(SCN_KEY, scn);
    return source;
}
```

### 6.2 OracleEventDeserializer 与 OracleAntlrDdlParser

`OracleEventDeserializer` 继承 `DebeziumEventDeserializationSchema`（[OracleEventDeserializer.java:56-210](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleEventDeserializer.java#L56-L210)）：

- schema change 事件 key schema 名为 `io.debezium.connector.oracle.SchemaChangeKey`（[L60-61](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleEventDeserializer.java#L60-L61)、[L139-143](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleEventDeserializer.java#L139-L143)）
- `deserializeSchemaChangeRecord` 从 `HistoryRecord` 中取 `TABLE_CHANGES` 与 DDL 文本，交给自定义 ANTLR 解析器 `OracleAntlrDdlParser`（[L85-127](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleEventDeserializer.java#L85-L127)）：

```java
// OracleEventDeserializer.java:94-121（节选）
if (customParser == null) {
    customParser = new OracleAntlrDdlParser(databaseName, schemaName);
    tables = new Tables();
}
Array tableChanges = historyRecord.document()
        .getArray(HistoryRecord.Fields.TABLE_CHANGES);
if (tableChanges != null) {
    TableChanges changes = TABLE_CHANGE_SERIALIZER.deserialize(tableChanges, true);
    for (TableChanges.TableChange tableChange : changes) {
        switch (tableChange.getType()) {
            case CREATE:
            case ALTER:
                tables.overwriteTable(tableChange.getTable());
                break;
            case DROP:
                // 保持现有缓存逻辑：DROP 交给下游事件处理
                break;
        }
    }
}
String ddl = historyRecord.document()
        .getString(HistoryRecord.Fields.DDL_STATEMENTS);
customParser.setCurrentDatabase(databaseName);
customParser.parse(ddl, tables);
return customParser.getAndClearParsedEvents();
```

- DDL 解析相关监听器：`OracleAlterTableParserListener`、`ColumnDefinitionParserListener`、`OracleAntlrDdlParserListener`（位于 pipeline 模块 `source/parser/`）
- `getTableId` 通过 `record.topic().split("\\.")` 取 `parts[1], parts[2]` 构造 `TableId`（[L145-149](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleEventDeserializer.java#L145-L149)）
- 空间类型 `Geometry` 的 WKB 使用 JTS `WKBReader` 解析后转成带 `type` / `coordinates` / `srid` 的 JSON 字符串（[L168-204](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleEventDeserializer.java#L168-L204)）

### 6.3 OraclePipelineRecordEmitter

`OraclePipelineRecordEmitter` 继承 `IncrementalSourceRecordEmitter<Event>`（[OraclePipelineRecordEmitter.java:53-157](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OraclePipelineRecordEmitter.java#L53-L157)）：

- 构造器预先用 JDBC 查询所有捕获表的 schema，建立 `createTableEventCache`，并记录是否 snapshot-only（[L64-102](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OraclePipelineRecordEmitter.java#L64-L102)）
- `processElement`（[L105-144](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OraclePipelineRecordEmitter.java#L105-L144)）的 `CreateTableEvent` 策略：
  - `snapshot` 模式（bounded）：首次处理时一次性输出所有表的 `CreateTableEvent`，之后不再重复
  - `initial` 模式：快照 split 收到 **LOW 水位事件**时才为该表查询 schema 并发送 `CreateTableEvent`（懒发送，避免启动时集中发 DDL）
  - 数据变更 / schema 变更到达前若该表尚未发过 `CreateTableEvent`，先补发缓存中的事件
- `sendCreateTableEvent` 用 `OracleSchemaUtils.getSchema(jdbc, tableId)` 查询当前结构并发射（[L146-156](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OraclePipelineRecordEmitter.java#L146-L156)）

---

## 7. Pipeline Connector 配置与示例

### 7.1 OracleDataSource 与 OracleTableSourceReader

`OracleDataSource` 实现 `DataSource`（[OracleDataSource.java:46-107](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSource.java#L46-L107)）：

```java
// OracleDataSource.java:69-81（节选）
@Override
public EventSourceProvider getEventSourceProvider() {
    OracleDialect oracleDialect = new OracleDialect();
    OracleEventDeserializer deserializer =
            new OracleEventDeserializer(DebeziumChangelogMode.ALL, true, readableMetadataList);
    RedoLogOffsetFactory offsetFactory = new RedoLogOffsetFactory();
    OracleTableSourceReader oracleChangeEventSource = new OracleTableSourceReader(
            configFactory, deserializer, offsetFactory, oracleDialect);
    return FlinkSourceProvider.of(oracleChangeEventSource);
}
```

- Pipeline 固定使用 `DebeziumChangelogMode.ALL` 且 `includeSchemaChanges=true`（[L73-75](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSource.java#L73-L75)）；工厂创建配置时同样调用 `configFactory.includeSchemaChanges(true)`（[OracleDataSourceFactory.java:141](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/factory/OracleDataSourceFactory.java#L141)）
- `OracleTableSourceReader` 继承 `OracleIncrementalSource<Event>`（[OracleTableSourceReader.java:41-70](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OracleTableSourceReader.java#L41-L70)）：`createReader` 直接委托父类；`createRecordEmitter` 返回 `OraclePipelineRecordEmitter`
- 元数据访问器为 `OracleMetadataAccessor`（[OracleDataSource.java:83-86](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSource.java#L83-L86)、[OracleMetadataAccessor.java:33-82](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleMetadataAccessor.java#L33-L82)）；Pipeline 的 `metadata.list` 目前列出可读元数据 `op_ts`（[OracleDataSourceOptions.java:204-207](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L204-L207)）
- 工厂 SPI 标识为 `oracle`（[OracleDataSourceFactory.java:62](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/factory/OracleDataSourceFactory.java#L62)）；工厂会把 `debezium.database.connection.adapter` 与 `log.mining.strategy` 传入 Debezium properties（[L103-107](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/factory/OracleDataSourceFactory.java#L103-L107)）

### 7.2 配置项与 YAML 示例

Pipeline 文档示例（[oracle.md:37-58](../docs/content/docs/connectors/pipeline-connectors/oracle.md#L37-L58)）：

```yaml
source:
   type: oracle
   name: Oracle Source
   hostname: 127.0.0.1
   port: 1521
   username: debezium
   password: password
   database: ORCLDB
   tables: testdb.\.*, testdb.user_table_[0-9]+, [app|web].order_\.*

sink:
  type: doris
  name: Doris Sink
  fenodes: 127.0.0.1:8030
  username: root
  password: password

pipeline:
   name: Oracle to Doris Pipeline
   parallelism: 4
```

`OracleDataSourceOptions` 常用选项（[OracleDataSourceOptions.java](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java)）：

| 选项 | 默认值 | 说明 | 行号 |
| --- | --- | --- | --- |
| `jdbc.url` | 无 | 直接指定 JDBC URL（可选替代 hostname/port） | [L35-39](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L35-L39) |
| `hostname` / `port` / `username` / `password` | port `1521` | 连接信息 | [L42-66](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L42-L66) |
| `database` | 必填 | Oracle 数据库名 | [L68-72](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L68-L72) |
| `tables` | 必填 | 捕获表规则 | [L75-83](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L75-L83) |
| `server-time-zone` | 无 | 服务端时区 | [L86-90](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L86-L90) |
| `scan.incremental.snapshot.chunk.size` | `8096` | 快照分块行数 | [L94-99](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L94-L99) |
| `scan.snapshot.fetch.size` | `1024` | 快照每批拉取行数 | [L101-105](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L101-L105) |
| `connect.timeout` / `connection.pool.size` / `connect.max-retries` | `30s` / `20` / `3` | 连接控制 | [L108-125](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L108-L125) |
| `scan.startup.mode` | `initial` | 启动模式：`initial` / `latest-offset` / `snapshot` | [L128-135](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L128-L135) |
| `chunk-meta.group.size` | — | 快照元数据分组大小 | [L137-142](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L137-L142) |
| `debezium.database.connection.adapter` | `logminer` | 流式适配器：`logminer` / `xstream`（`@Experimental`） | [L181-188](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L181-L188) |
| `debezium.log.mining.strategy` | `online_catalog` | LogMiner 字典/挖掘策略（`@Experimental`） | [L189-193](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L189-L193) |
| `scan.incremental.snapshot.backfill.skip` | `false` | 跳过快照回填 | [L196-200](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L196-L200) |
| `metadata.list` | 无 | 可读元数据列（`op_ts`） | [L204-207](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L204-L207) |
| `scan.rate-limit.records-per-second` | `-1` | 限速，-1 不限速（仅 Flink 2.x） | [L212-...](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L212) |

### 7.3 启动读取位置

`scan.startup.mode` 的合法值（[oracle.md:293-310](../docs/content/docs/connectors/pipeline-connectors/oracle.md#L293-L310)，工厂映射见 [OracleDataSourceFactory.java:262-284](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/factory/OracleDataSourceFactory.java#L262-L284)）：

| 模式 | 行为 |
| --- | --- |
| `initial`（默认） | 首次启动先对捕获表做全量快照，然后继续读取最新归档日志 |
| `latest-offset` | 首次启动不做快照，只从归档日志末尾开始，仅读取启动后的变更 |
| `snapshot` | 只做快照阶段，完成后退出 |

与 MySQL/Postgres 不同，Oracle 没有 `specific-offset`、`timestamp` 或 `committed-offset` 模式，原因见 5.2 节 `RedoLogOffsetFactory` 的限制。

---

## 8. 前置条件与注意事项

- **归档日志**：Oracle 需要开启归档模式（ARCHIVELOG）；归档日志会占用磁盘空间，需要规划清理策略（[oracle-cdc.md:108-116](../docs/content/docs/connectors/flink-sources/oracle-cdc.md#L108-L116)）
- **补充日志**：捕获表或数据库需要开启 supplemental logging，否则变更事件可能缺少 before 状态；示例：

```sql
-- 为指定表开启补充日志
ALTER TABLE inventory.customers ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;
-- 或为数据库开启
ALTER DATABASE ADD SUPPLEMENTAL LOG DATA;
```

  （见 [oracle-cdc.md:118-126](../docs/content/docs/connectors/flink-sources/oracle-cdc.md#L118-L126)）
- **LogMiner 权限**：需要为连接用户创建表空间并授予 LogMiner 相关权限（`CREATE SESSION`、`FLASHBACK ANY TABLE`、`SELECT ON V_$DATABASE` 等，完整脚本见 [oracle-cdc.md:134-145](../docs/content/docs/connectors/flink-sources/oracle-cdc.md#L134-L145)）
- **LogMiner 适配器**：`debezium.database.connection.adapter` 默认 `logminer`（`@Experimental`，可选 `xstream`，[OracleDataSourceOptions.java:181-188](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L181-L188)）；`OracleSourceFetchTaskContext` 仍保留 `// todo logMiner or xStream` 注释（[L115](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L115)）
- **Redo Log 保留**：SCN 位点保存在 Flink 状态中，作业长时间停机可能导致所需归档日志被清理，需要结合归档保留策略规划
- **快照切分键**：表有主键且未配置时默认使用 `ROWID` 切分（走不均匀切分路径）；无主键表必须配置 `chunk.key-column`，且当前 base 框架的合并/过滤链路对 null key 存在限制，详见 4.3.12
- **回填一致性**：与 MySQL/Postgres 相同，`scan.incremental.snapshot.backfill.skip=true` 会跳过回填、降级为 at-least-once 语义（[OracleDataSourceOptions.java:196-200](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java#L196-L200)）
- **Pipeline 更新语义**：Pipeline 的 Oracle 连接器固定使用 `DebeziumChangelogMode.ALL`（[OracleDataSource.java:73-75](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSource.java#L73-L75)），不像 Postgres 提供 `upsert` 模式

---

## 9. 源码索引

| 文件 | 作用 | 关键行 |
| --- | --- | --- |
| [`OracleSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/OracleSource.java) | 经典 SourceFunction 构建器 | [L35-44](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/OracleSource.java#L35-L44)、[L170-184](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/OracleSource.java#L170-L184) |
| [`OracleSourceBuilder.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleSourceBuilder.java) | 增量快照 Source 构建器 | [L43](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleSourceBuilder.java#L43)、[L284-305](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleSourceBuilder.java#L284-L305) |
| [`OracleDialect.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java) | 方言：连接/切分/FetchTask | [L54-168](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDialect.java#L54-L168) |
| [`OracleSourceFetchTaskContext.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java) | FetchTask 上下文与 LogMiner loader | [L78-280](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleSourceFetchTaskContext.java#L78-L280) |
| [`OracleStreamFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleStreamFetchTask.java) | LogMiner 流式任务 | [L44-169](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleStreamFetchTask.java#L44-L169) |
| [`EventProcessorFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java) | buffer 类型分派与有界读取 | [L52-115](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L52-L115)、[L266-300](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/EventProcessorFactory.java#L266-L300) |
| [`OracleChunkSplitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java) | ROWID 默认切分与 Oracle 查询适配 | [L46-174](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/assigner/splitter/OracleChunkSplitter.java#L46-L174) |
| [`ChunkUtils.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/util/ChunkUtils.java) | 无主键约束与 chunk key 选择（默认 ROWID） | [L49-78](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/util/ChunkUtils.java#L49-L78) |
| [`OracleScanFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java) | 快照读取与 Redo 回填 | [L60-145](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/fetch/OracleScanFetchTask.java#L60-L145) |
| [`RedoLogOffset.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffset.java) | SCN 位点模型 | [L31-110](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffset.java#L31-L110) |
| [`RedoLogOffsetFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffsetFactory.java) | 位点工厂与不支持的类型 | [L26-64](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/meta/offset/RedoLogOffsetFactory.java#L26-L64) |
| [`OracleSourceConfigFactory.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/config/OracleSourceConfigFactory.java) | database history 与 Debezium 属性 | [L77-84](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/config/OracleSourceConfigFactory.java#L77-L84) |
| [`OracleSchemaChangeEventHandler.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/handler/OracleSchemaChangeEventHandler.java) | SchemaChange source info 解析（SCN） | [L34-44](../flink-cdc-connect/flink-cdc-source-connectors/flink-connector-oracle-cdc/src/main/java/org/apache/flink/cdc/connectors/oracle/source/handler/OracleSchemaChangeEventHandler.java#L34-L44) |
| [`OracleDataSource.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSource.java) | Pipeline 数据源 | [L46-107](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSource.java#L46-L107) |
| [`OracleTableSourceReader.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OracleTableSourceReader.java) | Pipeline 读取器（复用 OracleIncrementalSource） | [L41-70](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OracleTableSourceReader.java#L41-L70) |
| [`OracleEventDeserializer.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleEventDeserializer.java) | DDL 解析与事件转换 | [L56-204](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleEventDeserializer.java#L56-L204) |
| [`OraclePipelineRecordEmitter.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OraclePipelineRecordEmitter.java) | CreateTableEvent 发射策略 | [L53-157](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/reader/OraclePipelineRecordEmitter.java#L53-L157) |
| [`OracleSchemaUtils.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/utils/OracleSchemaUtils.java) | Pipeline Schema 与主键提取（`all_constraints`） | [L143-158](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/utils/OracleSchemaUtils.java#L143-L158)、[L193-203](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/utils/OracleSchemaUtils.java#L193-L203) |
| [`OracleDataSourceOptions.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/source/OracleDataSourceOptions.java) | Pipeline 配置项与默认值 | 全文 |
| [`OracleDataSourceFactory.java`](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/factory/OracleDataSourceFactory.java) | 工厂、启动模式与 Debezium 属性传递 | [L62](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/factory/OracleDataSourceFactory.java#L62)、[L103-107](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/factory/OracleDataSourceFactory.java#L103-L107)、[L262-284](../flink-cdc-connect/flink-cdc-pipeline-connectors/flink-cdc-pipeline-connector-oracle/src/main/java/org/apache/flink/cdc/connectors/oracle/factory/OracleDataSourceFactory.java#L262-L284) |
| [`AbstractScanFetchTask.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java) | 快照低/高水位模板 | [L36-112](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/AbstractScanFetchTask.java#L36-L112) |
| [`HybridSplitAssigner.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java) | 公共分配器 `createStreamSplit` | [L296-350](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/assigner/HybridSplitAssigner.java#L296-L350) |
| [`IncrementalSourceScanFetcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java) | 回填合并 `pollWithBuffer` | [L146-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceScanFetcher.java#L146-L185) |
| [`IncrementalSourceStreamFetcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java) | 增量过滤 `shouldEmit` | [L190-228](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/IncrementalSourceStreamFetcher.java#L190-L228) |
| [`WatermarkEvent.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java) | 水位信号事件协议（LOW/HIGH/END） | [L32-116](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkEvent.java#L32-L116) |
| [`WatermarkKind.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkKind.java) | base 水位枚举 | [L21-24](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/wartermark/WatermarkKind.java#L21-L24) |
| [`JdbcSourceEventDispatcher.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java) | 水位事件入队派发 | [L244-255](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/relational/JdbcSourceEventDispatcher.java#L244-L255) |
| [`JdbcSourceFetchTaskContext.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java) | 默认 `isRecordBetween`/`rewriteOutputBuffer`/`formatMessageTimestamp` | [L76-160](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/external/JdbcSourceFetchTaskContext.java#L76-L160) |
| [`IncrementalSourceRecordEmitter.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java) | HIGH 水位入状态、位点推进与事件下发 | [L94-161](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceRecordEmitter.java#L94-L161) |
| [`IncrementalSourceReader.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java) | 上报已完成快照 split 的 high watermark | [L527-541](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/reader/IncrementalSourceReader.java#L527-L541) |
| [`IncrementalSourceEnumerator.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java) | 处理完成上报并回 ACK、下发流 split 元数据 | [L171-185](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/enumerator/IncrementalSourceEnumerator.java#L171-L185) |
| [`SnapshotSplitState.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java) | 快照 split 状态（highWatermark） | [L25-41](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/meta/split/SnapshotSplitState.java#L25-L41) |
| [`IncrementalSource.java`](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java) | base 枚举器/分配器创建（Oracle 直接复用） | [L146-207](../flink-cdc-connect/flink-cdc-source-connectors/flink-cdc-base/src/main/java/org/apache/flink/cdc/connectors/base/source/IncrementalSource.java#L146-L207) |
| [`flink-sources/oracle-cdc.md`](../docs/content/docs/connectors/flink-sources/oracle-cdc.md) | 官方 SQL Source 文档（归档/补充日志/权限） | [L108-145](../docs/content/docs/connectors/flink-sources/oracle-cdc.md#L108-L145) |
| [`pipeline-connectors/oracle.md`](../docs/content/docs/connectors/pipeline-connectors/oracle.md) | 官方 Pipeline Oracle 文档 | [L37-58](../docs/content/docs/connectors/pipeline-connectors/oracle.md#L37-L58)、[L293-310](../docs/content/docs/connectors/pipeline-connectors/oracle.md#L293-L310) |
