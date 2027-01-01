---
title: "TRANSACTION_PAYLOAD 与 GTID 处理"
date: 2026-12-06T01:05:32+08:00
lastmod: 2026-12-06T01:05:32+08:00
draft: false
categories: ["CDC"]
tags: ["mysql-binlog-connector-java", "MySQL", "GTID", "源码"]
series: ["mysql-binlog-connector-java 源码解析"]
order: 5
ShowToc: false
---
> 代码版本：v0.31.0（commit `64f9a9a`）  
> 记录时间：2026-12-06  
> 关联文档：[GTID 解析链路](/posts/cdc/mysql-binlog-connector-gtid-parsing-chain/)、[项目整体流程](/posts/cdc/mysql-binlog-connector-overall-flow/)；本文是其第 7 章的完整展开版，源码引用均来自本仓库。  
> 本文已合并进单文件版 [complete-guide.md](/posts/cdc/mysql-binlog-connector-complete-guide/)，此处保留为专题分册。

## 目录

1. [结论先行](#1-结论先行)
2. [MySQL 侧的压缩格式规则](#2-mysql-侧的压缩格式规则)
3. [代码路径与关键类](#3-代码路径与关键类)
4. [包络（envelope）解析](#4-包络envelope解析)
5. [默认模式：GTID 可见，提交点不可见](#5-默认模式gtid-可见提交点不可见)
6. [透明模式：内部事件升级为顶层事件](#6-透明模式内部事件升级为顶层事件)
7. [GTID 状态机跨包络](#7-gtid-状态机跨包络)
8. [内层反序列化器的隔离性](#8-内层反序列化器的隔离性)
9. [checksum 与内层事件流](#9-checksum-与内层事件流)
10. [错误处理与事务原子性](#10-错误处理与事务原子性)
11. [离线模式：BinaryLogFileReader](#11-离线模式binarylogfilereader)
12. [测试、开启方式与排查](#12-测试开启方式与排查)
13. [源码索引](#13-源码索引)

---

## 1. 结论先行

MySQL 8.0.20+ 的 `binlog_transaction_compression=ON` 会把事务体压进单个 `TRANSACTION_PAYLOAD`（事件号 40）。但它**不会压缩 GTID 事件**：`GTID_LOG_EVENT` 作为普通事件单独写在包络之前，`XID` 留在包络内。这个「暂存在包外、提交在包内」的拆分，是连接器两种行为差异的根源。

| 结论 | 说明 |
|---|---|
| GTID 事件位置 | `TRANSACTION_PAYLOAD` 之前，未压缩、带自己的 checksum |
| 提交点位置 | 包络内（`XID` / `QUERY COMMIT`） |
| 默认模式（`transparentlyDecompressTransactions=false`） | GTID 会被暂存，但 `XID` 不可见，`commitGtid()` 不执行 → `getGtidSet()` 不前进 |
| 透明模式（`true`） | 包内事件逐个下发，`XID` 触发提交 → `gtidSet` 正常前进 |
| 包内 checksum | 不逐条写；checksum 覆盖整个 payload 和未压缩的 GTID 等事件 |
| 包内反序列化器 | 全新实例，只继承 `CompatibilityMode`，不继承自定义 deserializer / TableMap 缓存 |
| 包内事件位点 | `eventLength` / `nextPosition` 被改写为外层包络的值 |
| 中途失败 | 已下发的内部事件无法撤回，可能产生半成品事务 |

> 官方规则依据：[MySQL 8.0 Reference Manual §7.4.4.5 Binary Log Transaction Compression](https://dev.mysql.com/doc/refman/8.0/en/binary-log-transaction-compression.html)。

---

## 2. MySQL 侧的压缩格式规则

开启 `binlog_transaction_compression` 后，一个行格式事务在 binlog 中的形态是：

```mermaid
sequenceDiagram
    autonumber
    participant S as MySQL Server
    participant B as binlog 文件/流
    S->>B: GTID_LOG_EVENT（未压缩，独立 checksum）
    S->>B: TRANSACTION_PAYLOAD(40)<br/>包内：QUERY BEGIN / TABLE_MAP / rows / XID
    Note over B: 包内事件无独立 checksum<br/>checksum 覆盖整个 payload 事件
```

以下事件**不参与压缩**，始终以未压缩形式写入：

- GTID 相关事件（包括 `ANONYMOUS_GTID`）；
- 其他控制事件，如 view change、heartbeat；
- incident 事件及其所在事务；
- 非事务表事件及其所在事务；
- 语句级（statement-based）binlog 事件。

因此 `DDL`、语句级事务、非事务表事务都不会出现「包内 DDL」；包内主要是 `BEGIN`、`TABLE_MAP`、行变更和 `XID`。

另一个运维相关的规则：压缩事务在复制流中按**单个 packet** 发送，`max_allowed_packet` / `replica_max_allowed_packet` 按压缩后大小 + 事件头计算。一个未压缩时能复制的超大事务，开启压缩后可能因单个 packet 超限而中断复制。

---

## 3. 代码路径与关键类

```mermaid
flowchart TD
    A["GTID_LOG_EVENT<br/>（包外，普通事件）"] --> B["TRANSACTION_PAYLOAD(40)"]
    B --> C{"EventDeserializer.nextEvent<br/>transparentlyDecompressTransactions?"}
    C -->|"false（默认）"| D["TransactionPayloadEventData<br/>压缩载荷 bytes / InputStream"]
    D --> E["监听器：GTID + 1 个包络<br/>无 XID，gtid 悬空"]
    C -->|"true"| F["TransactionPayloadEventBuffer.open<br/>只解析 envelope 头"]
    F --> G["TransactionPayloadEventDataDeserializer.iterator<br/>ZstdInputStream + 新 EventDeserializer"]
    G --> H["InnerEventIterator.next<br/>逐个解压/解析内部事件"]
    H --> I["stampOuterEventCoordinates<br/>改写 eventLength / nextPosition"]
    I --> J["BinaryLogClient.handleEvent<br/>updateGtidSet → notify → position"]
    J --> K["内部 XID：commitGtid()<br/>gtidSet 前进"]
    A -. "GTID 事件暂存 gtid" .-> K
```

| 类 | 职责 |
|---|---|
| `EventDeserializer` | 识别 `TRANSACTION_PAYLOAD`，决定走包络还是透明流式路径；持有 `TransactionPayloadEventBuffer` |
| `TransactionPayloadEventDataDeserializer` | 解析 envelope 头；创建内部事件迭代器 `InnerEventIterator` |
| `TransactionPayloadEventBuffer` | 单次 payload 的流式状态机：`open` / `next` / `close`，负责坐标改写与失败收尾 |
| `TransactionPayloadEventData` | 包络数据：压缩类型、压缩/未压缩大小、payload bytes 或 `InputStream` |
| `BinaryLogClient` | 决定是否透明解压；把内部事件送入 GTID 状态机；保证一个包内的内部事件全部吐完 |

关键入口：

- `EventDeserializer#nextEvent`（[EventDeserializer.java:239](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L239)）
- `EventDeserializer` 的 `TRANSACTION_PAYLOAD` 分支（[EventDeserializer.java:260](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L260)）
- `TransactionPayloadEventBuffer#open`（[TransactionPayloadEventBuffer.java:61](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L61)）

---

## 4. 包络（envelope）解析

envelope 头采用 TLV 形式（type + length + value），字段类型与含义：

| 字段 type | 含义 | 读取方式 |
|---|---|---|
| 0 | Header 结束标记 | 停止解析 |
| 1 | `payload_size`（压缩后大小） | packed long |
| 2 | `compression_type` | packed int，`0=ZSTD`、`255=NONE` |
| 3 | `uncompressed_size`（解压后大小） | packed long，0 时回退为 payload size |
| 其他 | 未知字段 | 按 `fieldLen` 跳过 |

解析代码在 `TransactionPayloadEventDataDeserializer#deserialize`（[TransactionPayloadEventDataDeserializer.java:55](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L55)，节选）：

```java
while (inputStream.available() > 0) {
    int fieldType = 0, fieldLen = 0;
    if (inputStream.available() >= 1) {
        fieldType = inputStream.readPackedInteger();
    }
    if (fieldType == OTW_PAYLOAD_HEADER_END_MARK) {
        break;
    }
    if (inputStream.available() >= 1) {
        fieldLen = inputStream.readPackedInteger();
    }
    switch (fieldType) {
        case OTW_PAYLOAD_SIZE_FIELD:
            eventData.setPayloadSize(inputStream.readPackedLong());
            break;
        case OTW_PAYLOAD_COMPRESSION_TYPE_FIELD:
            eventData.setCompressionType(inputStream.readPackedInteger());
            break;
        case OTW_PAYLOAD_UNCOMPRESSED_SIZE_FIELD:
            eventData.setUncompressedSize(inputStream.readPackedLong());
            break;
        default:
            inputStream.read(fieldLen);   // 未知字段跳过
    }
}
```

读取载荷有两种方式：

- `deserialize(inputStream)`（public，[TransactionPayloadEventDataDeserializer.java:51](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L51)）：`materializePayload=true`。payload 大小 ≤ `Integer.MAX_VALUE` 时读成 `byte[]`，否则退化为 `BoundedInputStream`。
- `deserialize(inputStream, false)`（包内可见，供 `TransactionPayloadEventBuffer` 使用）：**不物化**，直接把剩余载荷包成 `BoundedInputStream`，供后续按需解压。

```java
if (materializePayload && eventData.getPayloadSizeLong() <= Integer.MAX_VALUE) {
    eventData.setPayload(inputStream.read((int) eventData.getPayloadSizeLong()));
} else {
    eventData.setPayloadInputStream(
        new BoundedInputStream(inputStream, eventData.getPayloadSizeLong()));
}
```

注意：`TransactionPayloadEventData.getUncompressedEvents()` 在流式重构后**始终为空**。`EventDeserializer#deserializeTransactionPayloadEventData`（[EventDeserializer.java:325](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L325)）保留下来只是为了兼容「自定义 TRANSACTION_PAYLOAD deserializer 仍然物化内部事件」的场景，标准路径不会调用它。

---

## 5. 默认模式：GTID 可见，提交点不可见

`transparentlyDecompressTransactions` 在两层都默认 `false`：

- `EventDeserializer` 字段（[EventDeserializer.java:52](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L52)）
- `BinaryLogClient` 字段（[BinaryLogClient.java:151](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L151)）

此时 `EventDeserializer.nextEvent` 的 `TRANSACTION_PAYLOAD` 分支不满足透明条件（[EventDeserializer.java:262](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L262)），回落到普通 `deserializeEventData`，返回一个包络事件。

### 5.1 事件流与监听器

| 事件 | 是否下发 | 监听器可见 |
|---|---|---|
| `GTID_LOG_EVENT` | 是 | 是，`GtidEventData` |
| `TRANSACTION_PAYLOAD` | 是 | 是，`TransactionPayloadEventData` |
| 包内 `BEGIN` / `TABLE_MAP` / rows | 否 | 否 |
| 包内 `XID` / `QUERY COMMIT` | 否 | 否 |

`BinaryLogClient.updateGtidSet` 的 switch 没有 `TRANSACTION_PAYLOAD` 分支（[BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283)）：

```java
case GTID:
    gtid = gtidEventData.getMySqlGtid();   // 包外事件，正常暂存
    break;
case XID:
    commitGtid();                          // 包内 XID 看不到，不会走到这里
    tx = false;
    break;
```

结果是：压缩事务的 GTID 被暂存到 `gtid` 字段，但没有任何可见的提交事件调用 `commitGtid()`。这个 `gtid` 会一直悬空，直到下一个事务的 GTID 事件把它覆盖；`gtidSet` 永远不会包含这个压缩事务。

### 5.2 后果

- `getGtidSet()` 从第一个压缩事务开始**停止前进**；
- 把它当 checkpoint 持久化，断线重连或换实例续传时，服务器会从旧集合重发压缩事务 → 重复消费，严重时看起来「永远追不上」；
- 文件位点仍会随包络事件正常前进到末尾，所以 file/pos 模式的定位不受这个特定问题影响（但仍需自行解压）；
- 监听器若把「收到 GTID 事件」当作事务开始并持久化 `gtid`，要小心：该 GTID 可能永远不会通过 `commitGtid()` 完成，不能单独作为提交凭证。

### 5.3 手动处理包络

默认模式适合**压缩载荷 ≤ 2GB** 的场景：`deserialize(inputStream)` 会把压缩载荷物化为 `byte[]`，可以自行解压：

```java
TransactionPayloadEventData data = (TransactionPayloadEventData) event.getData();
InputStream in = new java.io.ByteArrayInputStream(data.getPayload());
InputStream decompressed = data.getCompressionType() == 0 ? new ZstdInputStream(in) : in;
// 用独立的 EventDeserializer 逐个 readEvent
```

超过 2GB 时，public `deserialize` 会退化为 `BoundedInputStream`，而外层 `deserializeEventData` 在返回事件前会 `skipToTheEndOfTheBlock()`，事后读取该流已经越过了事件边界；这种场景应直接使用透明流式模式，而不是默认模式 + 手动读取。

另外，手动路径需要自己维护内部 `EventDeserializer` 的 TableMap 缓存和 GTID 状态机；这正是透明模式替你完成的工作。

---

## 6. 透明模式：内部事件升级为顶层事件

开启方式见第 12 节。核心实现分三步。

### 6.1 `open`：只解析 envelope 头

`TransactionPayloadEventBuffer#open`（[TransactionPayloadEventBuffer.java:61](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L61)）先 `enterBlock(dataLength - checksumLength)`，再调用 `deserialize(inputStream, false)` 只读头，压缩载荷留在原流上：

```java
TransactionPayloadEventData eventData = deserializeEnvelope(deserializer, inputStream, eventHeader,
    checksumLength);
this.eventHeader = eventHeader;
this.inputStream = inputStream;
this.checksumLength = checksumLength;
this.iterator = deserializer.iterator(eventData);
```

### 6.2 `iterator`：懒解压 + 内部 deserializer

`TransactionPayloadEventDataDeserializer#iterator`（[TransactionPayloadEventDataDeserializer.java:127](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L127)）：

```java
public InnerEventIterator iterator(TransactionPayloadEventData eventData) throws IOException {
    EventDeserializer innerEventDeserializer = new EventDeserializer();
    setCompatibilityMode(innerEventDeserializer);
    ByteArrayInputStream stream = new ByteArrayInputStream(getDecompressedInputStream(eventData));
    return new InnerEventIterator(innerEventDeserializer, stream, eventData.getUncompressedSize());
}
```

- `ZstdInputStream` 包装 `BoundedInputStream`，解压是增量的；
- 每调用一次 `InnerEventIterator#next()`（[TransactionPayloadEventDataDeserializer.java:245](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L245)），只解压并解析出一个内部事件；
- 通过 `uncompressedSize` 判断结束，并检测内部事件越界读取。

### 6.3 `next`：坐标改写与收尾

`TransactionPayloadEventBuffer#next`（[TransactionPayloadEventBuffer.java:77](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L77)）在返回前改写坐标：

```java
stampOuterEventCoordinates(eventHeader, innerEvent);
```

```java
private static void stampOuterEventCoordinates(EventHeader outerHeader, Event innerEvent) {
    EventHeader innerHeader = innerEvent.getHeader();
    if (outerHeader instanceof EventHeaderV4 && innerHeader instanceof EventHeaderV4) {
        EventHeaderV4 outerHeaderV4 = (EventHeaderV4) outerHeader;
        EventHeaderV4 innerHeaderV4 = (EventHeaderV4) innerHeader;
        innerHeaderV4.setEventLength(outerHeaderV4.getEventLength());
        innerHeaderV4.setNextPosition(outerHeaderV4.getNextPosition());
    }
}
```

（[TransactionPayloadEventBuffer.java:152](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L152)）

只改 `eventLength` 和 `nextPosition`，`timestamp`、`serverId`、`flags`、`eventType` 保留内部事件的值。

`BinaryLogClient.listenForEventPackets` 用 `hasPendingTransactionPayloadEvent()` 保证同一包络内的内部事件全部输出后再读下一个包（[BinaryLogClient.java:1179](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1179)）。离线 `BinaryLogFileReader` 不需要这个判断，因为 `EventDeserializer.nextEvent` 每次都会先检查 `TransactionPayloadEventBuffer.hasPending()`。

---

## 7. GTID 状态机跨包络

### 7.1 状态流转

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Staged: GTID_LOG_EVENT（包外）gtid = MySqlGtid
    Staged --> Staged: TRANSACTION_PAYLOAD 包络（默认模式）无提交点
    Staged --> Commit: 包内 XID（透明模式）commitGtid()
    Staged --> Commit: QUERY BEGIN → XID / COMMIT
    Commit --> Idle: tx=false
```

### 7.2 序列

```mermaid
sequenceDiagram
    autonumber
    participant S as MySQL
    participant C as BinaryLogClient
    participant D as EventDeserializer
    participant B as TransactionPayloadEventBuffer
    participant L as EventListener

    S-->>C: GTID_LOG_EVENT (GNO=101，未压缩)
    C->>C: updateGtidSet → gtid 暂存
    C-->>L: GtidEventData
    S-->>C: TRANSACTION_PAYLOAD(40)
    alt transparent = true
        C->>D: nextEvent()
        D->>B: open(envelope) + next()
        B-->>D: inner QUERY BEGIN / TABLE_MAP / rows
        D-->>C: 内部事件（nextPosition=包络末尾）
        C-->>L: 普通 Event
        B-->>D: inner XID
        D-->>C: XidEventData
        C->>C: updateGtidSet → commitGtid() → gtidSet=101
        C-->>L: XidEventData（此时 getGtidSet 已含 101）
    else transparent = false
        C-->>L: TransactionPayloadEventData（无 XID）
        Note over C: gtid 悬空，gtidSet 不前进
    end
```

### 7.3 关键差异

| 行为 | 默认（`false`） | 透明（`true`） |
|---|---|---|
| `GTID`（包外） | 正常暂存 | 正常暂存 |
| 包内 `XID` / `QUERY COMMIT` | 不可见，`gtid` 悬空 | `commitGtid()`，`gtidSet` 前进 |
| `getGtidSet()` | 压缩事务不推进 | 与普通事务一致 |
| 监听器看到的事件 | `GTID` + 1 个包络 | `GTID` + 内部事件逐个下发 |
| `nextPosition` | `GTID` 指向下一事件（通常为包络起始）；包络指向末尾 | 内部事件也被改写为包络末尾 |
| 自定义 `EventDataDeserializer` | 只作用于包外事件 | **不**作用于包内事件 |
| checksum | 包外事件和包络都有 | 同上；包内无独立 checksum |
| 内存 | 载荷物化（≤2GB）或 `BoundedInputStream` | 增量解压，峰值 ≈ 解压缓冲 + 1 个事件 |

### 7.4 位点语义

- 包外 `GTID` 事件的 `nextPosition` 指向下一个事件，通常是 `TRANSACTION_PAYLOAD` 的起始；
- 包络事件的 `nextPosition` 指向整个压缩事务之后；
- 包内每个事件被改写为包络的 `nextPosition`，因此消费方看到的位点始终按「事务边界」推进，不会出现解压流内部的偏移；
- `handleEvent` 的顺序是 `updateGtidSet → notifyEventListeners → updateClientBinlogFilenameAndPosition`（[BinaryLogClient.java:1201](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1201)）。位置更新在监听器回调之后执行；包内 `XID` 的 `nextPosition` 已改写为包络末尾，因此 XID 处理结束后位点会推进到整个压缩事务之后。监听器若在 XID 回调中读取 `getBinlogPosition()`，读到的是上一条内部事件处理后的值（通常也已是包络末尾，因为内部事件使用同一坐标）。

---

## 8. 内层反序列化器的隔离性

内部 `EventDeserializer` 是 `new EventDeserializer()`，不是外层实例的克隆。它带来两个重要差异。

### 8.1 只继承 `CompatibilityMode`

`TransactionPayloadEventDataDeserializer` 只保存兼容模式数组（[TransactionPayloadEventDataDeserializer.java:42](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L42)），`iterator()` 通过 `setCompatibilityMode` 传给内部实例。外层 `EventDeserializer#setCompatibilityMode` 会在 `ensureCompatibility` 中把模式同步给已注册的 payload deserializer（[EventDeserializer.java:230](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L230)）。

因此：

- `DATE_AND_TIME_AS_LONG`、`CHAR_AND_BINARY_AS_BYTE_ARRAY` 等兼容模式**会**作用于内部事件；
- 自定义的 `EventDataDeserializer`（例如用户替换了 `QUERY` / `TABLE_MAP` / 行事件 / `XID` 解析器）**不会**作用于内部事件；
- 内部事件使用标准 `EventData`，这保证了 `BinaryLogClient.updateGtidSet` 能直接读取内部 `XID` / `QUERY` 数据；
- 如果监听器依赖自定义反序列化器把数据转换成特殊格式，压缩事务内部的事件会绕过这个转换，产生不一致。

### 8.2 TableMap 缓存独立

内部实例有自己的 `tableMapEventByTableId` LRU 缓存。包内的 `TABLE_MAP` 事件按流顺序填充它，后续行事件在同一内部实例中解析，因此行数据可以正确还原；外层缓存不会因为包内 `TABLE_MAP` 而更新。

流式路径下 `TransactionPayloadEventData.getUncompressedEvents()` 为空，`EventDeserializer#deserializeTransactionPayloadEventData` 里那段「把包内 TABLE_MAP 填入外层缓存」的循环是空操作；它只为自定义的「物化式」payload deserializer 保留。

### 8.3 自定义 TRANSACTION_PAYLOAD deserializer

透明路径要求注册的 deserializer 是标准 `TransactionPayloadEventDataDeserializer` 实例（[EventDeserializer.java:262](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L262)）。如果用户替换了 `EventType.TRANSACTION_PAYLOAD` 的 deserializer，透明解压不会触发，只会走自定义逻辑。想保留透明解压，就不要替换它。

---

## 9. checksum 与内层事件流

- 包外事件（包括 `GTID_LOG_EVENT`）按外层 `FORMAT_DESCRIPTION` 学到的 `checksumLength` 正常裁剪；
- 包内事件**没有**独立 checksum，整个 `TRANSACTION_PAYLOAD` 有一个 checksum；
- 内部 `EventDeserializer` 的 `checksumLength` 初始为 0（[EventDeserializer.java:44](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L44)），包内没有 FDE，所以它始终保持 0，按无 checksum 解析；
- 包络的 checksum 在 payload 全部 drain 后由 `TransactionPayloadEventBuffer#finishBlock` 统一 skip：[TransactionPayloadEventBuffer.java:137](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L137)；
- 如果 payload 解析失败，`finishBlock` 同样会把剩余载荷和外层 checksum 跳掉，保证下一条事件对齐。

这与 MySQL 官方规则一致：压缩时只为完整 payload 和未压缩事件写 checksum，包内事件不逐条写。

---

## 10. 错误处理与事务原子性

`TransactionPayloadEventBuffer#next` 捕获内部解压/解析异常后的处理（[TransactionPayloadEventBuffer.java:84](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L84)，节选）：

```java
try {
    innerEvent = iterator.next();
} catch (IOException | RuntimeException e) {
    // 不能像单个坏事件那样干净跳过：前面的内部事件已经发出去了
    close();
    throw new IOException("Failed to deserialize inner event of TRANSACTION_PAYLOAD", e);
}
```

- 异常被包装成普通 `IOException`，**刻意避免** `EOFException` / `SocketException`，避免 `BinaryLogClient` 误判为通信故障去重连、重取同一个 payload 再次失败；
- `close()` 会释放 Zstd 原生上下文，并把剩余载荷 + 外层 checksum 跳掉，使流对齐到下一条事件；
- `BinaryLogClient` 收到反序列化失败后会回调 `onEventDeserializationFailure`，然后继续读下一个包；
- 但失败前已经下发的内部事件无法撤回，且位点已被改写为包络末尾。因此这是一次**部分事务**：如果消费端要求事务原子性，应把这类失败视为不可恢复（停止并告警），而不是像普通单事件失败那样跳过继续；
- 离线 `BinaryLogFileReader` 会把异常直接抛给调用方；由于 Buffer 已 drain，调用方捕获后继续 `readEvent()` 仍能读到后续事件，但同样要注意半成品事务。

---

## 11. 离线模式：BinaryLogFileReader

`BinaryLogFileReader`（[BinaryLogFileReader.java:35](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L35)）复用同一个 `EventDeserializer`，因此两种模式在离线场景同样成立：

| 场景 | 默认 | 透明解压开启 |
|---|---|---|
| 读到的事件 | `GTID` + 1 个 `TRANSACTION_PAYLOAD` | `GTID` + 包内事件逐个返回 |
| 包内 `XID` | 不可见 | 可见 |
| 调用方重建 `GtidSet` | 只能暂存 GTID，无法提交 | 可按主线文档 [gtid-parsing-chain.md](/posts/cdc/mysql-binlog-connector-gtid-parsing-chain/) 第 6.2 节的重建代码正确提交 |
| 位点 | 包络末尾 | 每个内部事件都指向包络末尾 |

开启方式：

```java
EventDeserializer eventDeserializer = new EventDeserializer();
eventDeserializer.setTransparentlyDecompressTransactions(true);
BinaryLogFileReader reader = new BinaryLogFileReader(file, eventDeserializer);
for (Event event; (event = reader.readEvent()) != null; ) {
    ...
}
```

测试 `testNextEventCompressed`（[BinaryLogFileReaderIntegrationTest.java:52](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L52)）验证了这一点：一个 `TRANSACTION_PAYLOAD` 被展开为 8 个顶层事件，`TRANSACTION_PAYLOAD` 不再出现，且包含 `EXT_UPDATE_ROWS` 和 `XID`。

注意：reader 本身**不维护 `GtidSet`**，无论透明与否；透明模式只是让提交点可见，集合仍需调用方自己维护。

---

## 12. 测试、开启方式与排查

### 12.1 开启透明解压

在线：

```java
BinaryLogClient client = new BinaryLogClient(host, port, user, password);
client.setTransparentlyDecompressTransactions(true);
client.connect();
```

重要陷阱：`setupConnection()` 会用 client 的字段覆盖 `EventDeserializer` 上的同名开关（[BinaryLogClient.java:731](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L731)）：

```java
eventDeserializer.setTransparentlyDecompressTransactions(transparentlyDecompressTransactions);
```

如果只设置了 `EventDeserializer` 而没设置 client，连接时会被重置为默认 `false`。**以 client setter 为准**；离线则直接在 `EventDeserializer` 上设置。

### 12.2 测试证据

| 测试 | 内容 | 位置 |
|---|---|---|
| `TransactionPayloadIntegrationTest` | MySQL 8.0.20+，开启 `--binlog-transaction-compression=ON`，构造约 2GB 未压缩的大事务，验证内部 `WRITE_ROWS` 逐个流式到达并以 `XID` 结束 | [TransactionPayloadIntegrationTest.java:31](../src/test/java/com/github/shyiko/mysql/binlog/TransactionPayloadIntegrationTest.java#L31) |
| 集成测试客户端配置 | `client.setTransparentlyDecompressTransactions(true)` | [AbstractIntegrationTest.java:43](../src/test/java/com/github/shyiko/mysql/binlog/AbstractIntegrationTest.java#L43) |
| `testNextEventCompressed` | 离线读取压缩 binlog，验证 8 个内部事件、无包络、包含行事件与 XID | [BinaryLogFileReaderIntegrationTest.java:52](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L52) |

### 12.3 排查清单

| 现象 | 可能原因 | 处理 |
|---|---|---|
| `getGtidSet()` 在压缩事务后不前进 | `transparentlyDecompressTransactions=false`，包内 `XID` 不可见 | 用 client setter 开启透明解压 |
| 监听器收到 `TRANSACTION_PAYLOAD` 而非普通事件 | 开关未生效，或被 `setupConnection()` 覆盖 | 确认 client 字段为 `true`，或不要在连接前只设置 deserializer |
| 包内事件没有应用自定义反序列化器 | 内部 deserializer 是独立实例，只继承兼容模式 | 不要在包内依赖自定义 `EventDataDeserializer`，或在消费端统一转换 |
| 包内事件 `nextPosition` 都相同 | 坐标被改写为外层包络末尾 | 预期行为；按事务边界做 checkpoint |
| 反序列化失败后事务只消费了一半 | 已下发的内部事件无法撤回 | 视为不可恢复，停止并告警，必要时重建消费位点 |
| 大事务复制中断 | 开启压缩后按单个 packet 发送，超过 `max_allowed_packet` | 调整 packet 上限或拆分事务 |

---

## 13. 源码索引

| 主题 | 位置 |
|---|---|
| 事件类型 `TRANSACTION_PAYLOAD(40)` | [EventType.java:209](../src/main/java/com/github/shyiko/mysql/binlog/event/EventType.java#L209) |
| 透明解压开关（默认 false） | [EventDeserializer.java:52](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L52) / [BinaryLogClient.java:151](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L151) |
| `EventDeserializer.nextEvent` 的包络分支 | [EventDeserializer.java:239](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L239) / [EventDeserializer.java:260](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L260) |
| 包络 TLV 解析 | [TransactionPayloadEventDataDeserializer.java:55](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L55) |
| 内部事件迭代器创建 | [TransactionPayloadEventDataDeserializer.java:127](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L127) |
| 内部事件逐个解析 | [TransactionPayloadEventDataDeserializer.java:245](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L245) |
| Buffer `open` / `next` / 失败收尾 | [TransactionPayloadEventBuffer.java:61](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L61) / [TransactionPayloadEventBuffer.java:77](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L77) / [TransactionPayloadEventBuffer.java:84](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L84) |
| 坐标改写 | [TransactionPayloadEventBuffer.java:152](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L152) |
| 外层 checksum 收尾 | [TransactionPayloadEventBuffer.java:137](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L137) |
| 包内事件全部吐完再读下一包 | [BinaryLogClient.java:1179](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1179) |
| GTID 状态机 | [BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283) |
| `handleEvent` 顺序 | [BinaryLogClient.java:1201](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1201) |
| 兼容模式传播 | [EventDeserializer.java:230](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L230) |
| 离线读文件入口 | [BinaryLogFileReader.java:35](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L35) / [BinaryLogFileReader.java:82](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L82) |
| 在线压缩事务测试 | [TransactionPayloadIntegrationTest.java:31](../src/test/java/com/github/shyiko/mysql/binlog/TransactionPayloadIntegrationTest.java#L31) |
| 离线压缩事务测试 | [BinaryLogFileReaderIntegrationTest.java:52](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L52) |

> 外部依据：[MySQL 8.0 Reference Manual §7.4.4.5 Binary Log Transaction Compression](https://dev.mysql.com/doc/refman/8.0/en/binary-log-transaction-compression.html)。
