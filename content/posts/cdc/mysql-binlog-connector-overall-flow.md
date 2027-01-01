---
title: "mysql-binlog-connector-java 整体流程"
date: 2026-12-06T01:05:32+08:00
lastmod: 2026-12-06T01:05:32+08:00
draft: false
categories: ["CDC"]
tags: ["mysql-binlog-connector-java", "MySQL", "Binlog", "源码"]
series: ["mysql-binlog-connector-java 源码解析"]
order: 3
ShowToc: false
---
> 代码版本：v0.31.0（commit `64f9a9a`）  
> 记录时间：2026-12-06  
> 相关专题：[GTID 解析链路](/posts/cdc/mysql-binlog-connector-gtid-parsing-chain/)、[TRANSACTION_PAYLOAD 与 GTID 处理](/posts/cdc/mysql-binlog-connector-transaction-payload/)。  
> 本文覆盖在线 `BinaryLogClient` 与离线 `BinaryLogFileReader` 的建连、收包、解析、处理、断线与续传流程；源码引用均为本仓库文件。  
> 本文已合并进单文件版 [complete-guide.md](/posts/cdc/mysql-binlog-connector-complete-guide/)，此处保留为专题分册。

## 目录

1. [总览与分层](#1-总览与分层)
2. [在线建连流程](#2-在线建连流程)
3. [收包流程](#3-收包流程)
4. [解析流程](#4-解析流程)
5. [处理流程](#5-处理流程)
6. [断线、重连与续传](#6-断线重连与续传)
7. [离线流程](#7-离线流程)
8. [可观测性与故障定位](#8-可观测性与故障定位)
9. [源码阅读顺序](#9-源码阅读顺序)
10. [附录：关键位置索引](#10-附录关键位置索引)

---

## 1. 总览与分层

项目有两个入口，共用同一套事件模型和反序列化引擎：

- **在线**：`BinaryLogClient` 通过 MySQL 客户端协议建立复制连接，持续接收 binlog 事件流；
- **离线**：`BinaryLogFileReader` 直接读取 binlog 文件，不涉及网络与客户端状态。

```mermaid
flowchart LR
    subgraph Online["在线模式"]
        App1["应用"] --> BLC["BinaryLogClient<br/>鉴权 / GTID 协商 / 心跳 / 重连"]
        BLC --> PC["PacketChannel<br/>3B 长度 + 1B 序号"]
        PC --> S["MySQL Server"]
    end
    subgraph Offline["离线模式"]
        App2["应用"] --> FR["BinaryLogFileReader<br/>魔数校验 / 单文件"]
        FR --> F["binlog 文件"]
    end
    PC --> ED["EventDeserializer"]
    FR --> ED
    ED --> EV["Event<br/>EventHeaderV4 + EventData"]
    EV --> BLC
    BLC --> L["EventListener / LifecycleListener"]
    ED -. "复用" .-> EV
```

| 层 | 包 / 类 | 职责 |
|---|---|---|
| 入口层 | `BinaryLogClient` / `BinaryLogFileReader` | 会话管理、生命周期、事件分发 |
| 网络协议层 | `network`、`network.protocol`、`network.protocol.command` | TCP、握手、TLS、认证、命令、MySQL 包分帧 |
| 事件解码层 | `event.deserialization` | 事件头/事件体解码、checksum、TableMap 缓存、行事件解码 |
| 事件模型层 | `event` | `Event`、`EventHeaderV4`、`EventType`、各 `EventData` |
| 支撑设施 | `io`、`jmx` | 字节流原语、JMX 统计 |

---

## 2. 在线建连流程

### 2.1 总时序

```mermaid
sequenceDiagram
    autonumber
    participant App as 应用
    participant C as BinaryLogClient
    participant S as MySQL Server
    participant A as Authenticator

    App->>C: connect() 或 connect(timeout)
    C->>C: connectLock.tryLock()
    C->>S: TCP connect(host, port, connectTimeout)
    S-->>C: GreetingPacket(version, threadId, capabilities, scramble, plugin)
    C->>C: resolveDatabaseVersion
    opt SSLMode != DISABLED 且服务端支持 SSL
        C->>S: SSLRequestCommand
        C->>C: upgradeToSSL + 可选主机名校验
    end
    C->>A: authenticate()
    A->>S: 认证命令（native / caching_sha2）
    S-->>A: OK / switch plugin / fast auth / RSA 公钥
    A-->>C: 认证完成
    C->>C: setupGtidSet 或 fetchBinlogFilenameAndPosition
    C->>S: setupConnection 查询（checksum / server_id / heartbeat / timeout）
    C->>S: COM_BINLOG_DUMP 或 COM_BINLOG_DUMP_GTID
    C-->>App: LifecycleListener.onConnect
    C->>C: spawnKeepAliveThread
    S-->>C: binlog 事件包
```

### 2.2 建立连接与握手

`connect()`（[BinaryLogClient.java:627](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L627)）：

1. `connectLock.tryLock()` 保证单连接；拿不到锁直接抛 `IllegalStateException`。
2. `openChannel()`（[BinaryLogClient.java:748](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L748)）创建 `Socket`，用 `connectTimeout`（默认 3s）连接 `hostname:port`。
3. 若连接阶段可能超时，`scheduleDisconnectIn` 安排一个兜底线程，在超时后强制关闭 channel；握手完成后取消。
4. `receiveGreeting()`（[BinaryLogClient.java:802](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L802)）读取服务端 Greeting：服务端版本、连接 ID（threadId）、能力位、字符集、scramble、认证插件。
5. `resolveDatabaseVersion()`（[BinaryLogClient.java:722](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L722)）解析版本，后续用于 MariaDB 分支和 MySQL 8.4+ 的 `SHOW BINARY LOG STATUS`。

### 2.3 TLS 升级

`tryUpgradeToSSL()`（[BinaryLogClient.java:809](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L809)）在**认证之前**执行：

- `SSLMode` 默认 `DISABLED`（[BinaryLogClient.java:140](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L140)），可选 `PREFERRED` / `REQUIRED` / `VERIFY_CA` / `VERIFY_IDENTITY`（[SSLMode.java:22](../src/main/java/com/github/shyiko/mysql/binlog/network/SSLMode.java#L22)）；
- 服务端不支持 SSL 而客户端要求 `REQUIRED` 及以上 → 直接 `IOException`；
- 支持则发送 `SSLRequestCommand`，通过 `PacketChannel.upgradeToSSL`（[PacketChannel.java:96](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L96)）完成握手；
- `VERIFY_IDENTITY` 额外校验服务端证书主机名。

### 2.4 认证

`Authenticator.authenticate()`（[Authenticator.java:56](../src/main/java/com/github/shyiko/mysql/binlog/network/Authenticator.java#L56)）：

- Greeting 的插件是 `caching_sha2_password` → `AuthenticateSHA2Command`；
- 否则走 `AuthenticateSecurityPasswordCommand`（`mysql_native_password` 的 scramble 逻辑）；
- 读取认证结果：
  - `0x00` 成功；
  - `0xFF` 抛 `AuthenticationException`；
  - `0xFE` 服务端要求切换插件，`switchAuthentication` 支持 native / caching_sha2；
  - caching_sha2 的 fast auth（`0x03`）或 full auth（`0x04`）：full auth 在 SSL 上直接发送明文密码，否则下载 RSA 公钥并发送加密密码（[Authenticator.java:116](../src/main/java/com/github/shyiko/mysql/binlog/network/Authenticator.java#L116)）。
- 认证完成后 `channel.authenticationComplete()`，`PacketChannel` 从这里开始把序号重置为 0（[PacketChannel.java:62](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L62)）。

### 2.5 起始位置解析

认证后按「GTID 模式 / file+pos 模式」决定从哪里开始收流：

| 场景 | 行为 |
|---|---|
| 调用过 `setGtidSet(...)` | `gtidEnabled=true`，且 `binlogFilename` 被置为 `""`；`connect()` 调用 `setupGtidSet()`（[BinaryLogClient.java:1077](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1077)） |
| 未设置文件也未设置 GTID | `binlogFilename == null` → `fetchBinlogFilenameAndPosition()`（[BinaryLogClient.java:1101](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1101)），执行 `SHOW MASTER STATUS`（MySQL 8.4+ 为 `SHOW BINARY LOG STATUS`） |
| 显式设置文件/位点 | 直接使用；位点 < 4 会被校正为 4（binlog 魔数之后） |
| GTID 模式 + 空集合 | MySQL 从空集开始；若 `gtid_purged` 非空会失败，可启用 `gtidSetFallbackToPurged` 用 purge 点作起点（[BinaryLogClient.java:1068](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1068)） |
| MariaDB | `setupGtidSet()` 强制使用 `MariadbGtidSet`，类型不匹配直接抛异常 |

GTID 集合如何编码、右开区间、`COM_BINLOG_DUMP_GTID` 的线格式，详见 [gtid-parsing-chain.md](/posts/cdc/mysql-binlog-connector-gtid-parsing-chain/) 第 2 章。

### 2.6 会话初始化：`setupConnection`

`setupConnection()`（[BinaryLogClient.java:730](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L730)）在请求 binlog 流之前完成：

```java
eventDeserializer.setTransparentlyDecompressTransactions(transparentlyDecompressTransactions);
ChecksumType checksumType = fetchBinlogChecksum();
if (checksumType != ChecksumType.NONE) {
    confirmSupportOfChecksum(checksumType);
}
setMasterServerId();
if (heartbeatInterval > 0) {
    enableHeartbeat();
}
if (netWriteTimeout > 0) {
    setNetWriteTimeoutOnServer();
}
if (netReadTimeout > 0) {
    setNetReadTimeoutOnServer();
}
```

- **checksum**：查询 `SHOW GLOBAL VARIABLES LIKE 'binlog_checksum'`（[BinaryLogClient.java:1117](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1117)），再执行 `SET @master_binlog_checksum= @@global.binlog_checksum`（[BinaryLogClient.java:1126](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1126)）；
- **server_id**：`SELECT @@server_id` 记录主库 server id；
- **heartbeat**：`SET @master_heartbeat_period=<interval 微秒>`；
- **net timeout**：可选设置服务端 `net_write_timeout` / `net_read_timeout`；
- **透明解压开关**：把 client 上的 `transparentlyDecompressTransactions` 复制给 EventDeserializer（见 [transaction-payload-gtid-handling.md](/posts/cdc/mysql-binlog-connector-transaction-payload/)）。

### 2.7 请求 binlog 流

`requestBinaryLogStream()`（[BinaryLogClient.java:863](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L863)）按数据库类型分流：

- **MySQL**（[BinaryLogClient.java:871](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L871)）：
  - GTID 模式 → `DumpBinaryLogGtidCommand`（`COM_BINLOG_DUMP_GTID`）；
  - 否则 → `DumpBinaryLogCommand`（`COM_BINLOG_DUMP` 文件 + 位点）。
- **MariaDB**（[BinaryLogClient.java:886](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L886)）：
  - 先 `SET @mariadb_slave_capability`；
  - GTID 模式再设置 `@slave_connect_state`、`@slave_gtid_strict_mode=0`、`@slave_gtid_ignore_duplicates=0`；
  - 最后发送普通 `COM_BINLOG_DUMP`（文件 `""`、位置 0）。

细节：`serverId = blocking ? this.serverId : 0`，非阻塞模式下传 0 以绕开 MySQL bug 71178。

### 2.8 连接完成

发送 dump 命令后：

- `connected = true`，打印 `Connected to <host>:<port> at <position>`；
- 回调 `LifecycleListener.onConnect`；
- 默认 `keepAlive=true`，启动 keep-alive 线程（[BinaryLogClient.java:937](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L937)）；
- 确保 `ROTATE` 的反序列化器是标准的；GTID 模式还要确保 `GTID` / `QUERY` / `ANNOTATE_ROWS` / `MARIADB_GTID` / `MARIADB_GTID_LIST` 的 deserializer 可用（[BinaryLogClient.java:912](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L912)、[BinaryLogClient.java:929](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L929)）；
- 进入 `listenForEventPackets()` 阻塞收流。

`connect()` 与 `connect(timeout)` 的区别：

- `connect()` 在当前线程阻塞收流；
- `connect(timeout)`（[BinaryLogClient.java:1013](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1013)）把 `connect()` 放到独立线程，等待 `onConnect` 或超时；超时会调用 `terminateConnect()` 并抛 `TimeoutException`。

---

## 3. 收包流程

### 3.1 MySQL 包分帧

`PacketChannel`（[PacketChannel.java:35](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L35)）负责握手/查询阶段的标准包读写：

```java
public byte[] read() throws IOException {
    int length = inputStream.readInteger(3);
    int sequence = inputStream.read(); // sequence
    if ( sequence != packetNumber++ ) {
        throw new IOException("unexpected sequence #" + sequence);
    }
    return inputStream.read(length);
}
```

- 帧格式：`3 字节长度（小端） + 1 字节序号 + payload`；
- 认证阶段严格校验序号；认证完成后写命令会把序号重置为 0（[PacketChannel.java:62](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L62)）；
- binlog 流阶段由 `BinaryLogClient.listenForEventPackets` 直接读裸流，跳过序号检查。

### 3.2 事件包循环

`listenForEventPackets()`（[BinaryLogClient.java:1133](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1133)）的骨架：

```java
int packetLength = inputStream.readInteger(3);
inputStream.skip(1);                       // 序号
int marker = inputStream.read();           // payload 首字节
if (marker == 0xFF) {                      // ERR 包
    ErrorPacket errorPacket = new ErrorPacket(inputStream.read(packetLength - 1));
    throw new ServerException(...);
}
if (marker == 0xFE && !blocking) {         // 非阻塞模式下的 EOF
    completeShutdown = true;
    break;
}
ByteArrayInputStream eventStream = packetLength == MAX_PACKET_LENGTH ?
    new ByteArrayInputStream(new PacketPayloadInputStream(inputStream, packetLength - 1, true)) :
    inputStream;
```

要点：

- **`0xFF`**：服务端错误包（`ErrorPacket`，[ErrorPacket.java:25](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/ErrorPacket.java#L25)），转成 `ServerException`；
- **`0xFE` 且非阻塞**：dump 结束，走完整关闭流程；
- **`packetLength == MAX_PACKET_LENGTH`（0xFFFFFF）**：MySQL 大包分片机制。`PacketPayloadInputStream`（[BinaryLogClient.java:1207](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1207)）会在当前分片读完后继续读取后续 `3 字节长度 + 1 字节序号 + payload`，直到分片长度小于 0xFFFFFF；
- 普通包直接把当前流交给 `EventDeserializer.nextEvent`。

### 3.3 解析与失败处理

每个包内循环调用 `nextEvent`：

- 返回 `null` → 视为 EOF，抛 `EOFException`；
- 抛异常时：
  - `EventDataDeserializationException` 会取 cause；如果 cause 是 `EOFException` / `SocketException`，按通信故障抛出；
  - 否则回调 `LifecycleListener.onEventDeserializationFailure`，然后 `break` 当前包，继续读下一个包（不会断开连接）；
- 成功则 `eventLastSeen = now`，交给 `handleEvent`；
- `do...while (hasPendingTransactionPayloadEvent())` 保证一个 `TRANSACTION_PAYLOAD` 展开出的所有内部事件都处理完，再读下一个网络包。

```mermaid
flowchart TD
    A["读取 3B 长度 + 1B 序号 + 首字节"] --> B{"首字节 0xFF?"}
    B -->|是| C["ErrorPacket → ServerException"]
    B -->|否| D{"0xFE 且非阻塞?"}
    D -->|是| E["completeShutdown = true"]
    D -->|否| F{"长度 == 0xFFFFFF?"}
    F -->|是| G["PacketPayloadInputStream<br/>拼接后续分片"]
    F -->|否| H["当前包作为 eventStream"]
    G --> I["EventDeserializer.nextEvent"]
    H --> I
    I --> J{"成功?"}
    J -->|否，非 EOF/Socket| K["onEventDeserializationFailure<br/>跳过当前包"]
    J -->|否，EOF/Socket| L["onCommunicationFailure"]
    J -->|是| M["handleEvent"]
    M --> N{"还有 payload 内部事件?"}
    N -->|是| I
    N -->|否| A
```

### 3.4 收流结束

`finally` 中：

- `completeShutdown` → `disconnect()`，连同 keep-alive 线程一起关闭；
- 否则 → `disconnectChannel()`，只标记断开并关闭 socket；
- 如果发生了通信异常，先回调 `onCommunicationFailure`；
- `connect()` 的 `finally` 再回调 `onDisconnect` 并释放 `connectLock`。

---

## 4. 解析流程

### 4.1 事件头

`EventHeaderV4Deserializer`（[EventHeaderV4Deserializer.java:30](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventHeaderV4Deserializer.java#L30)）固定读取 19 字节：

| 字段 | 长度 | 说明 |
|---|---|---|
| timestamp | 4 | 秒级时间戳，代码中乘 1000 转毫秒 |
| event_type | 1 | 映射为 `EventType`（[EventType.java:25](../src/main/java/com/github/shyiko/mysql/binlog/event/EventType.java#L25)） |
| server_id | 4 | 产生事件的实例 |
| event_length | 4 | 含 header 与 checksum |
| next_position | 4 | 下一事件位点 |
| flags | 2 | 事件标志 |

### 4.2 `EventDeserializer.nextEvent` 的分派

`EventDeserializer.nextEvent`（[EventDeserializer.java:239](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L239)）先处理上一个 `TRANSACTION_PAYLOAD` 未吐完的内部事件，再读取新事件头：

```java
EventHeader eventHeader = eventHeaderDeserializer.deserialize(inputStream);
switch (eventHeader.getEventType()) {
    case FORMAT_DESCRIPTION:
        eventData = deserializeFormatDescriptionEventData(inputStream, eventHeader);
        break;
    case TABLE_MAP:
        eventData = deserializeTableMapEventData(inputStream, eventHeader);
        break;
    case TRANSACTION_PAYLOAD:
        // 透明解压开启时走 TransactionPayloadEventBuffer
        // 否则回落到普通 deserializeEventData
    default:
        eventData = deserializeEventData(inputStream, eventHeader,
            getEventDataDeserializer(eventHeader.getEventType()));
}
```

三类特殊事件：

| 事件 | 特殊处理 |
|---|---|
| `FORMAT_DESCRIPTION` | 用完整 `dataLength` 进入 block，解析出版本与 `ChecksumType`，学习 `checksumLength`（0 或 4），再跳到事件末尾（[EventDeserializer.java:287](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L287)） |
| `TABLE_MAP` | 解析后把 `TableMapEventData` 放入 `tableMapEventByTableId` LRU（初始容量 100、最大 10000，[EventDeserializer.java:77](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L77)），供后续行事件解析列类型（[EventDeserializer.java:348](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L348)） |
| `TRANSACTION_PAYLOAD` | 透明开关打开时走 `TransactionPayloadEventBuffer` 流式展开；否则返回包络（详见 [transaction-payload-gtid-handling.md](/posts/cdc/mysql-binlog-connector-transaction-payload/)） |

普通事件在 `deserializeEventData`（[EventDeserializer.java:369](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L369)）中处理：

```java
long eventBodyLength = eventHeader.getDataLength() - checksumLength;
inputStream.enterBlock(eventBodyLength);
try {
    eventData = eventDataDeserializer.deserialize(inputStream);
} finally {
    inputStream.skipToTheEndOfTheBlock();
    inputStream.skip(checksumLength);
}
```

即：**先按 `dataLength - checksumLength` 限定事件体边界，解析后跳到事件体末尾，再跳过 checksum**。这保证即使某个 deserializer 没有读完全部字段，游标仍会与下一条事件对齐。

### 4.3 默认 deserializer 注册表

`registerDefaultEventDataDeserializers`（[EventDeserializer.java:95](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L95)）注册：

- `FORMAT_DESCRIPTION`、`ROTATE`、`INTVAR`、`QUERY`、`TABLE_MAP`、`XID`；
- `WRITE_ROWS` / `UPDATE_ROWS` / `DELETE_ROWS` 及其 `EXT_*` 版本；
- `ROWS_QUERY`、`GTID`、`PREVIOUS_GTIDS`、`XA_PREPARE`；
- MariaDB 的 `ANNOTATE_ROWS`、`MARIADB_GTID`、`MARIADB_GTID_LIST`、`BINLOG_CHECKPOINT`；
- `TRANSACTION_PAYLOAD`。

没有注册的事件类型落到 `NullEventDataDeserializer`，返回 `null` 数据而不是报错。使用者可以通过 `setEventDataDeserializer`（[EventDeserializer.java:143](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L143)）替换任意类型的解析器，或设置为 `ByteArrayEventDataDeserializer` / `NullEventDataDeserializer` 做透传/跳过。

### 4.4 行事件解析

`AbstractRowsEventDataDeserializer`（[AbstractRowsEventDataDeserializer.java:67](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/AbstractRowsEventDataDeserializer.java#L67)）负责：

1. 读取 `tableId`，从 `TableMapEventData` 取得列类型与元数据；
2. 读取列 bitmap（`includedColumns` / `nullColumns`）；
3. 按 `ColumnType`（[ColumnType.java:24](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/ColumnType.java#L24)）逐列解码；
4. JSON 列走 `JsonBinary`（[JsonBinary.java:151](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/json/JsonBinary.java#L151)）解析 MySQL JSONB。

注意：binlog **不包含列名**，只包含 `tableId` + 列类型；行事件之前必须先有 `TABLE_MAP`。`TableMapEventData` 里有库名/表名，列名需要查 `INFORMATION_SCHEMA.COLUMNS`（README FAQ）。

### 4.5 自定义解析与兼容模式

- `setCompatibilityMode`（[EventDeserializer.java:186](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L186)）影响日期时间/字符/整数的返回类型；
- 当用户替换 `TABLE_MAP` / `FORMAT_DESCRIPTION` / GTID / QUERY 等关键解析器时，内部会用 `EventDataWrapper.Deserializer` 保留一份「标准解析」结果：状态机（checksum 学习、TableMap 缓存、GTID 推进）用 internal，监听器拿到 external；
- `BinaryLogClient` 在连接完成后会确保 `ROTATE`、`GTID`、`QUERY` 等关键事件的标准解析器存在（[BinaryLogClient.java:912](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L912)、[BinaryLogClient.java:929](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L929)）。

---

## 5. 处理流程

### 5.1 `handleEvent` 的三步

`handleEvent`（[BinaryLogClient.java:1201](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1201)）：

```java
void handleEvent(Event event) {
    updateGtidSet(event);                          // 1. GTID 状态机
    notifyEventListeners(event);                   // 2. 业务监听器
    updateClientBinlogFilenameAndPosition(event);  // 3. 位点推进
}
```

```mermaid
flowchart TD
    A["Event"] --> B["updateGtidSet"]
    B --> C["notifyEventListeners"]
    C --> D["updateClientBinlogFilenameAndPosition"]
    B -. "GTID" .-> B1["暂存 gtid"]
    B -. "QUERY BEGIN" .-> B2["tx = true"]
    B -. "XID / COMMIT / DDL" .-> B3["commitGtid() → gtidSet"]
    D -. "ROTATE" .-> D1["binlogFilename + binlogPosition"]
    D -. "非 TABLE_MAP 的 V4 事件" .-> D2["binlogPosition = nextPosition"]
```

### 5.2 GTID 状态机

`updateGtidSet`（[BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283)）：

- `GTID`：暂存 `gtid = MySqlGtid`；
- `XID`：`commitGtid()`，`tx = false`；
- `QUERY`：`BEGIN` 置 `tx=true`；`COMMIT` / `ROLLBACK` 提交；非事务语句（典型 DDL）在 `!tx` 时立即提交；
- MariaDB：`MARIADB_GTID` 用事件头的 `serverId` 补齐，`MARIADB_GTID_LIST` 更新集合字符串。

集合的合并算法、右开区间、续传语义见 [gtid-parsing-chain.md](/posts/cdc/mysql-binlog-connector-gtid-parsing-chain/) 第 4 章。

### 5.3 位点推进

`updateClientBinlogFilenameAndPosition`（[BinaryLogClient.java:1264](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1264)）：

```java
if (eventType == EventType.ROTATE) {
    binlogFilename = rotateEventData.getBinlogFilename();
    binlogPosition = rotateEventData.getBinlogPosition();
} else if (eventType != EventType.TABLE_MAP && eventHeader instanceof EventHeaderV4) {
    long nextBinlogPosition = trackableEventHeader.getNextPosition();
    if (nextBinlogPosition > 0) {
        binlogPosition = nextBinlogPosition;
    }
}
```

- `ROTATE` 直接切换文件名与位点；
- 其他 V4 事件用 `nextPosition` 推进；
- **刻意跳过 `TABLE_MAP`**：重连时（尤其换一个新的 client 实例）要保证先重新看到 `TABLE_MAP`，再遇到行事件，否则行事件会因缺少表映射而无法解析；
- `TRANSACTION_PAYLOAD` 的内部事件 `nextPosition` 已被改写为包络末尾（见 TRANSACTION_PAYLOAD 文档），因此位点按事务边界推进。

### 5.4 监听器分发

`notifyEventListeners`（[BinaryLogClient.java:1399](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1399)）：

- 用 `CopyOnWriteArrayList` 保存 listener，注册/注销与分发可以并发；
- 如果数据是 `EventDataWrapper`，先换成 `getExternal()`，用户只看到自定义解析结果；
- 单个 listener 抛异常只记录 WARNING，不影响其他 listener，也不影响收流。

### 5.5 事务语义与 checkpoint

典型事务事件序列：`GTID` → `QUERY BEGIN` → `TABLE_MAP` → 行事件 → `XID` / `QUERY COMMIT`。

- `updateGtidSet` 在 `notifyEventListeners` **之前**执行：监听器收到 `XID` / `COMMIT` 时，`getGtidSet()` 已包含该事务；
- `updateClientBinlogFilenameAndPosition` 在 `notifyEventListeners` **之后**执行：监听器在事件回调中读到的 `binlogPosition` 通常等于当前事件的起始位点（由上一条事件的 `nextPosition` 写入）；当前事件自己的 `nextPosition` 要等回调返回后才写入；
- 因此用 `getGtidSet()` 做 checkpoint 是「至少一次」语义；用 `binlogPosition` 做 checkpoint 时，建议在回调返回后（或下一条事件）持久化；
- 行事件必须能解析出 `TableMapEventData`，否则会抛 `MissingTableMapEventException`（离线/在线都可能遇到损坏或不完整的文件/流）。

---

## 6. 断线、重连与续传

### 6.1 故障分类

| 故障 | 触发点 | 行为 |
|---|---|---|
| 通信异常 | `listenForEventPackets` 外层 catch | 回调 `onCommunicationFailure`，关闭 channel；`connect()` 的 finally 回调 `onDisconnect` |
| 事件反序列化失败 | `nextEvent` 抛非 EOF/Socket 异常 | 回调 `onEventDeserializationFailure`，跳过当前包，连接保持 |
| 服务端错误包 | `marker == 0xFF` | 抛 `ServerException`（如 GTID 被 purge 的 1236），按通信异常处理 |
| 非阻塞 dump 结束 | `marker == 0xFE && !blocking` | `completeShutdown=true` → `disconnect()` |
| 连接建连超时 | `scheduleDisconnectIn` | 强制关闭 channel，抛出连接失败 |

### 6.2 `disconnect()` 的状态保留

`disconnect()`（[BinaryLogClient.java:1455](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1455)）：

- 先停止 keep-alive 线程；
- 再循环加锁并关闭 channel（`terminateConnect`）；
- **不清空** `binlogFilename` / `binlogPosition` / `gtidSet`，因此同一实例再次 `connect()` 会从上次位置继续。

### 6.3 keep-alive 与自动重连

默认 `keepAlive=true`、间隔 1 分钟（[BinaryLogClient.java:167](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L167)、[BinaryLogClient.java:168](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L168)）。keep-alive 线程（[BinaryLogClient.java:937](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L937)）每 `keepAliveInterval` 检查一次：

- 如果开启了 heartbeat（`heartbeatInterval > 0`）：用 `eventLastSeen` 判断是否超过 `keepAliveInterval` 没收到任何事件；
- 否则发送 `PingCommand`（`COM_PING`），根据是否抛 `IOException` 判断连接存活；
- 判断连接丢失后：
  1. `terminateConnect(useNonGracefulDisconnect)`，可选把 socket 设为 `SO_LINGER(0)` 强制 RST（[PacketChannel.java:124](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L124)）；
  2. `connect(connectTimeout)` 重新握手、认证、按保留的 GTID set 或 file+pos 请求流；
  3. 若失败，记录 warning，下个间隔继续重试。

```mermaid
sequenceDiagram
    autonumber
    participant K as KeepAlive 线程
    participant C as BinaryLogClient
    participant S as MySQL Server
    loop 每 keepAliveInterval
        alt heartbeatInterval > 0
            K->>K: now - eventLastSeen > keepAliveInterval?
        else
            K->>S: COM_PING
            S-->>K: OK / IOException
        end
        opt 连接丢失
            K->>C: terminateConnect(useNonGracefulDisconnect)
            K->>C: connect(connectTimeout)
            C->>S: TCP + greeting + auth
            C->>S: COM_BINLOG_DUMP[_GTID]（保留的位点/集合）
        end
    end
```

注意：keep-alive 只在**已经连接成功**后启动；首次连接失败不会自动重试，需要调用方自己重连。

### 6.4 续传语义

- **GTID 模式**：`gtidSet` 只在提交事件（XID / COMMIT / DDL）时增长；重连时把当前集合发给服务器，服务器从第一个缺失事务开始发流。若缺失区间已被 purge，服务器报 1236，需启用 `gtidSetFallbackToPurged` 或补齐数据。
- **file+pos 模式**：`binlogFilename` / `binlogPosition` 持续更新（`ROTATE` 切文件，其余事件用 `nextPosition`）；重连从该位点继续。
- **离线**：没有自动续传；reader 读完一个文件就结束，多文件需要调用方自己遍历。

GTID 续传的细节（`COM_BINLOG_DUMP_GTID` 编码、`useBinlogFilenamePositionInGtidMode`、purged 回退）见 [gtid-parsing-chain.md](/posts/cdc/mysql-binlog-connector-gtid-parsing-chain/) 第 2、5 章。

---

## 7. 离线流程

`BinaryLogFileReader`（[BinaryLogFileReader.java:35](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L35)）的流程非常短：

```mermaid
flowchart LR
    A["File / InputStream"] --> B["校验魔数 0xFE 'b' 'i' 'n'"]
    B --> C["EventDeserializer.nextEvent"]
    C --> D{"返回 null?"}
    D -->|否| E["返回 Event 给调用方"]
    E --> C
    D -->|是| F["EOF，关闭 reader"]
```

- 构造时校验 binlog 魔数 `0xfe 'b' 'i' 'n'`（常量定义 [BinaryLogFileReader.java:37](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L37)，校验逻辑 [BinaryLogFileReader.java:63](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L63)），不匹配抛 `Not a valid binary log`；
- `readEvent()`（[BinaryLogFileReader.java:82](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L82)）直接调用 `eventDeserializer.nextEvent(inputStream)`，读完返回 `null`；
- 解析层与在线完全共用：`FORMAT_DESCRIPTION` 学习 checksum、`TABLE_MAP` 缓存、行事件解码、GTID 事件解析、`TRANSACTION_PAYLOAD` 流式解压（需手动开启）；
- 没有连接、认证、TLS、心跳、生命周期监听、keep-alive、GTID 集合维护；
- 反序列化异常直接抛给调用方；`EventDeserializer` 的 `finally` 会跳到事件末尾，因此捕获异常后通常还能继续读下一条事件；
- 只读单个文件；多文件要自己遍历目录并为每个文件新建 reader。

与在线模式的完整对比见 [gtid-parsing-chain.md](/posts/cdc/mysql-binlog-connector-gtid-parsing-chain/) 第 6 章。

---

## 8. 可观测性与故障定位

### 8.1 监听器

| 接口 | 回调 | 用途 |
|---|---|---|
| `EventListener`（[BinaryLogClient.java:1519](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1519)） | `onEvent(Event)` | 业务事件处理；异常只记 WARNING，不影响收流 |
| `LifecycleListener`（[BinaryLogClient.java:1527](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1527)） | `onConnect` / `onCommunicationFailure` / `onEventDeserializationFailure` / `onDisconnect` | 连接状态、故障处理、监控 |

### 8.2 JMX

- `BinaryLogClient` 实现 `BinaryLogClientMXBean`（[BinaryLogClientMXBean.java:24](../src/main/java/com/github/shyiko/mysql/binlog/jmx/BinaryLogClientMXBean.java#L24)），可直接注册到 MBeanServer；
- `BinaryLogClientStatistics`（[BinaryLogClientStatistics.java:29](../src/main/java/com/github/shyiko/mysql/binlog/jmx/BinaryLogClientStatistics.java#L29)）同时实现 `EventListener` 与 `LifecycleListener`，累计事件数、接收字节数、跳过事件、断连次数等统计，并通过 `BinaryLogClientStatisticsMXBean` 暴露。

注册方式见 README 的 “Exposing BinaryLogClient through JMX”。

### 8.3 日志关键字

| 日志 | 位置 | 含义 |
|---|---|---|
| `Connected to <host>:<port> at <position> (sid:..., cid:...)` | `connect()` | 建连成功，position 可能是 GTID 集合或 file/pos |
| `Keepalive: Trying to restore lost connection to <host>:<port>` | keep-alive 线程 | 检测到连接丢失并尝试重连 |
| `keepalive: Failed to restore connection... Next attempt in ...` | keep-alive 线程 | 重连失败，下个周期再试 |
| `Failed to connect to MySQL on <host>:<port>` | `connect()` | TCP/握手阶段失败 |
| `<listener> choked on <event>` | `notifyEventListeners` | 业务监听器抛异常（收流继续） |

### 8.4 常见症状

| 症状 | 可能原因 | 排查方向 |
|---|---|---|
| `AuthenticationException` | 密码/插件/SSL 配置错误 | 检查 `caching_sha2_password`、SSLMode、RSA/SSL 路径 |
| `ServerException` 1236 | 请求的 GTID/file 已被 purge | 启用 `gtidSetFallbackToPurged` 或重建位点 |
| `unexpected sequence #` | 协议层错位，通常出现在握手/查询阶段 | 检查代理/中间件是否改写 MySQL 包 |
| `getGtidSet()` 不前进 | 压缩事务未开启透明解压，或没有提交事件 | 参考 [TRANSACTION_PAYLOAD 文档](/posts/cdc/mysql-binlog-connector-transaction-payload/) |
| 行事件缺少表映射 | `TABLE_MAP` 丢失/事件损坏 | 检查起始位点是否落在行事件中间 |
| 监听器没收到事件 | 监听器注册在错误实例、或连接已断开 | 检查 `isConnected()` 与生命周期回调 |

---

## 9. 源码阅读顺序

| 顺序 | 文件 | 关注点 |
|---|---|---|
| 1 | [BinaryLogClient.java](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java) | `connect` / `listenForEventPackets` / `handleEvent` / `disconnect` |
| 2 | [PacketChannel.java](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java) | 3+1 分帧、序号、TLS 升级 |
| 3 | [Authenticator.java](../src/main/java/com/github/shyiko/mysql/binlog/network/Authenticator.java) | native / caching_sha2 / 插件切换 / RSA |
| 4 | [EventDeserializer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java) | 事件分派、FDE/checksum、TableMap 缓存、payload 分支 |
| 5 | [EventHeaderV4Deserializer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventHeaderV4Deserializer.java) | 19 字节事件头 |
| 6 | [AbstractRowsEventDataDeserializer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/AbstractRowsEventDataDeserializer.java) | 行事件 bitmap 与列解码 |
| 7 | [BinaryLogFileReader.java](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java) | 离线入口与单文件边界 |
| 8 | [gtid-parsing-chain.md](/posts/cdc/mysql-binlog-connector-gtid-parsing-chain/) | GTID 集合、事件、提交状态机 |
| 9 | [transaction-payload-gtid-handling.md](/posts/cdc/mysql-binlog-connector-transaction-payload/) | 压缩事务与 GTID 的交叉行为 |

---

## 10. 附录：关键位置索引

| 主题 | 位置 |
|---|---|
| 在线入口 / 连接主流程 | [BinaryLogClient.java:97](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L97) / [BinaryLogClient.java:627](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L627) |
| 打开 Socket | [BinaryLogClient.java:748](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L748) |
| 接收 greeting / 解析版本 | [BinaryLogClient.java:802](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L802) / [BinaryLogClient.java:722](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L722) |
| TLS 升级 | [BinaryLogClient.java:809](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L809) / [PacketChannel.java:96](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L96) |
| 认证 | [Authenticator.java:56](../src/main/java/com/github/shyiko/mysql/binlog/network/Authenticator.java#L56) |
| 起始位置解析 | [BinaryLogClient.java:1077](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1077) / [BinaryLogClient.java:1101](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1101) |
| 会话初始化 | [BinaryLogClient.java:730](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L730) |
| checksum 协商 | [BinaryLogClient.java:1117](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1117) / [BinaryLogClient.java:1126](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1126) |
| 请求 binlog 流 | [BinaryLogClient.java:863](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L863) / [BinaryLogClient.java:871](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L871) / [BinaryLogClient.java:886](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L886) |
| keep-alive | [BinaryLogClient.java:937](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L937) |
| 异步连接 | [BinaryLogClient.java:1013](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1013) |
| 收包循环 | [BinaryLogClient.java:1133](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1133) |
| 大包拼接 | [BinaryLogClient.java:1207](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1207) |
| 事件处理 | [BinaryLogClient.java:1201](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1201) |
| 位点推进 | [BinaryLogClient.java:1264](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1264) |
| GTID 状态机 | [BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283) |
| 监听器分发 | [BinaryLogClient.java:1399](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1399) |
| 断开 | [BinaryLogClient.java:1455](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1455) |
| 包读写 / 帧格式 | [PacketChannel.java:66](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L66) / [PacketChannel.java:75](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L75) |
| 最大包长度 | [Packet.java:24](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/Packet.java#L24) |
| 事件头解析 | [EventHeaderV4Deserializer.java:30](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventHeaderV4Deserializer.java#L30) |
| 事件分派 | [EventDeserializer.java:239](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L239) |
| FDE / checksum | [EventDeserializer.java:287](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L287) |
| TableMap 缓存 | [EventDeserializer.java:348](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L348) |
| 普通事件体边界 | [EventDeserializer.java:369](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L369) |
| 行事件解码 | [AbstractRowsEventDataDeserializer.java:67](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/AbstractRowsEventDataDeserializer.java#L67) |
| 离线入口 | [BinaryLogFileReader.java:35](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L35) / [BinaryLogFileReader.java:82](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L82) |
| JMX | [BinaryLogClientMXBean.java:24](../src/main/java/com/github/shyiko/mysql/binlog/jmx/BinaryLogClientMXBean.java#L24) / [BinaryLogClientStatistics.java:29](../src/main/java/com/github/shyiko/mysql/binlog/jmx/BinaryLogClientStatistics.java#L29) |
