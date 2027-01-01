---
title: "mysql-binlog-connector-java 深度解析"
date: 2026-12-12T20:26:14+08:00
lastmod: 2026-12-12T20:26:14+08:00
draft: false
categories: ["CDC"]
tags: ["mysql-binlog-connector-java", "MySQL", "Binlog", "源码"]
series: ["mysql-binlog-connector-java 源码解析"]
order: 2
ShowToc: false
---
> 代码版本：v0.31.0（commit `64f9a9a`）  
> 记录时间：2026-12-06  
> 说明：本文由「整体流程」「GTID 解析链路」「TRANSACTION_PAYLOAD 与 GTID」三份专题合并而成，作为单文件版本；源码引用均为本仓库文件，行号以当前版本为准。

## 目录

- [第一部分：整体流程](#第一部分整体流程)
  - [1. 总览与分层](#1-总览与分层)
  - [2. 在线建连流程](#2-在线建连流程)
  - [3. 收包流程](#3-收包流程)
  - [4. 解析流程](#4-解析流程)
  - [5. 处理流程](#5-处理流程)
  - [6. 断线、重连与续传](#6-断线重连与续传)
  - [7. 离线流程](#7-离线流程)
  - [8. 可观测性与故障定位](#8-可观测性与故障定位)
- [第二部分：GTID 解析链路](#第二部分gtid-解析链路)
  - [9. GTID 解析链路总览](#9-gtid-解析链路总览)
  - [10. 客户端侧：GTID set 如何进入连接](#10-客户端侧gtid-set-如何进入连接)
  - [11. 事件解析：GTID_LOG_EVENT 的字节布局](#11-事件解析gtid_log_event-的字节布局)
  - [12. 集合推进：GTID 何时算「已执行」](#12-集合推进gtid-何时算已执行)
  - [13. 断线重连与 GTID 续传](#13-断线重连与-gtid-续传)
  - [14. 离线模式对比：BinaryLogFileReader](#14-离线模式对比binarylogfilereader)
  - [15. TRANSACTION_PAYLOAD 与 GTID 事件处理差异](#15-transaction_payload-与-gtid-事件处理差异)
  - [16. GTID 边界与已知限制](#16-gtid-边界与已知限制)
- [第三部分：TRANSACTION_PAYLOAD 与 GTID](#第三部分transaction_payload-与-gtid)
  - [17. 结论先行](#17-结论先行)
  - [18. MySQL 侧的压缩格式规则](#18-mysql-侧的压缩格式规则)
  - [19. 代码路径与关键类](#19-代码路径与关键类)
  - [20. 包络（envelope）解析](#20-包络envelope解析)
  - [21. 默认模式：GTID 可见，提交点不可见](#21-默认模式gtid-可见提交点不可见)
  - [22. 透明模式：内部事件升级为顶层事件](#22-透明模式内部事件升级为顶层事件)
  - [23. GTID 状态机跨包络](#23-gtid-状态机跨包络)
  - [24. 内层反序列化器的隔离性](#24-内层反序列化器的隔离性)
  - [25. checksum 与内层事件流](#25-checksum-与内层事件流)
  - [26. 错误处理与事务原子性](#26-错误处理与事务原子性)
  - [27. 离线模式：BinaryLogFileReader](#27-离线模式binarylogfilereader)
  - [28. 测试、开启方式与排查](#28-测试开启方式与排查)
- [第四部分：附录](#第四部分附录)
  - [29. 源码阅读顺序](#29-源码阅读顺序)
  - [30. 核心源码索引](#30-核心源码索引)
  - [31. 外部参考](#31-外部参考)

---

## 第一部分：整体流程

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

GTID 集合如何编码、右开区间、`COM_BINLOG_DUMP_GTID` 的线格式，详见本文第 10 章。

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
- **heartbeat**：`SET @master_heartbeat_period=<heartbeatInterval × 1,000,000>`（服务端单位是**纳秒**；API 的 `heartbeatInterval` 是毫秒，见 [BinaryLogClient.java:837](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L837)）。开启后服务器会在 binlog 空闲时周期发送 `HEARTBEAT` 事件，客户端的 keep-alive 线程改用 `eventLastSeen` 判断连接是否存活，不再发送 `COM_PING`（[BinaryLogClient.java:962](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L962)）。`heartbeatInterval` 必须小于 `keepAliveInterval`（[BinaryLogClient.java:481](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L481)）。
- **net timeout**：`netWriteTimeout` / `netReadTimeout` 大于 0 时，在当前会话执行 `SET net_write_timeout=<秒>` / `SET net_read_timeout=<秒>`。它们是**服务端会话变量**，单位是秒，不是 Java socket 超时；0 表示沿用服务端默认值（[BinaryLogClient.java:519](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L519)、[BinaryLogClient.java:537](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L537)）。
- **透明解压开关**：把 client 上的 `transparentlyDecompressTransactions` 复制给 EventDeserializer（见第三部分，第 17–28 章）。

> 两者解决的是不同问题：heartbeat 是**服务器 → 客户端**的应用层存活信号，避免数据库长时间无事务时无法区分「空闲」与「断线」；`net_write_timeout` / `net_read_timeout` 是**服务器侧**的 I/O 看门狗，避免慢客户端或半开连接长期占用服务器资源。客户端侧的重连由 keep-alive 线程负责。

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
- 确保 `ROTATE` 的反序列化器是标准的；GTID 模式还要确保 `GTID` / `QUERY` / `ANNOTATE_ROWS` / `MARIADB_GTID` / `MARIADB_GTID_LIST` 的 deserializer 可用（[BinaryLogClient.java:912](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L912)、[BinaryLogClient.java:929](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L929)），原因见 4.6；
- 进入 `listenForEventPackets()` 阻塞收流。

`connect()` 与 `connect(timeout)` 的区别：

- `connect()` 在当前线程阻塞收流；
- `connect(timeout)`（[BinaryLogClient.java:1013](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1013)）把 `connect()` 放到独立线程，等待 `onConnect` 或超时；超时会调用 `terminateConnect()` 并抛 `TimeoutException`。

### 2.9 连接原理：为什么 MySQL 会接受这个客户端

一句话：**MySQL 复制不是一套独立协议**，而是「普通客户端协议 + 一条复制命令」。本项目在 TCP 之上自己实现了 MySQL wire protocol，所以服务器会把它当成一个普通客户端；认证通过并发送 `COM_BINLOG_DUMP` 后，服务器又把它当成一个「从库」。

```mermaid
flowchart LR
    A["TCP connect(host:3306)"] --> B["读取 Initial Handshake<br/>protocol 10 / scramble / auth plugin"]
    B --> C["发送 HandshakeResponse41<br/>capabilities + username + auth response"]
    C --> D{"认证结果"}
    D -->|"0x00 成功"| E["普通命令阶段"]
    D -->|"0xFF 错误"| F["AuthenticationException<br/>如 1045"]
    D -->|"0xFE / 0x04"| G["插件切换 / full auth<br/>TLS 明文或 RSA 加密"]
    G --> D
    E --> H["SHOW / SET / SELECT<br/>checksum / server_id / heartbeat"]
    H --> I["COM_BINLOG_DUMP[_GTID]"]
    I --> J{"REPLICATION SLAVE<br/>log_bin / 位点或 GTID 有效?"}
    J -->|"否"| K["ServerException<br/>如 1227 / 1236"]
    J -->|"是"| L["服务器进入复制推流模式<br/>持续发送 binlog 事件包"]
```

**第一步：读服务端 Greeting。** 连接建立后是服务器先开口，`GreetingPacket`（[GreetingPacket.java:36](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/GreetingPacket.java#L36)）解析 Initial Handshake，拿到版本、连接 ID、scramble、能力位和认证插件（节选）：

```java
this.protocolVersion = buffer.readInteger(1);
this.serverVersion = buffer.readZeroTerminatedString();
this.threadId = buffer.readLong(4);
...
this.serverCapabilities = buffer.readInteger(2);
this.serverCollation = buffer.readInteger(1);
this.serverStatus = buffer.readInteger(2);
...
this.pluginProvidedData = buffer.readZeroTerminatedString();
```

代码按 MySQL 4.1+（协议版本 10）的布局解析，但并没有显式校验 `protocolVersion == 10`；它依赖后面的包结构与本库支持的能力集匹配。

**第二步：回 HandshakeResponse41。** 以 `mysql_native_password` 为例，`AuthenticateSecurityPasswordCommand`（[AuthenticateSecurityPasswordCommand.java:54](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/AuthenticateSecurityPasswordCommand.java#L54)）构造的正是 MySQL 的 HandshakeResponse41（简化节选，省略了 `clientCapabilities` 非 0 的分支）：

```java
clientCapabilities = ClientCapabilities.LONG_FLAG |
    ClientCapabilities.PROTOCOL_41 |
    ClientCapabilities.SECURE_CONNECTION |
    ClientCapabilities.PLUGIN_AUTH;
if (schema != null) {
    clientCapabilities |= ClientCapabilities.CONNECT_WITH_DB;
}
buffer.writeInteger(clientCapabilities, 4);
buffer.writeInteger(0, 4);          // max packet length
buffer.writeInteger(collation, 1);
for (int i = 0; i < 23; i++) buffer.write(0);   // reserved
buffer.writeZeroTerminatedString(username);

byte[] passwordSHA1 = passwordCompatibleWithMySQL411(password, salt);
buffer.writeInteger(passwordSHA1.length, 1);
buffer.write(passwordSHA1);

if (schema != null) buffer.writeZeroTerminatedString(schema);
buffer.writeZeroTerminatedString("mysql_native_password");
```

能力位定义见 [ClientCapabilities.java:34](../src/main/java/com/github/shyiko/mysql/binlog/network/ClientCapabilities.java#L34)。`caching_sha2_password` 由 `AuthenticateSHA2Command`（[AuthenticateSHA2Command.java:58](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/AuthenticateSHA2Command.java#L58)）构造同结构的响应，只是认证数据和插件名不同。

**第三步：完成认证。** `Authenticator`（[Authenticator.java:56](../src/main/java/com/github/shyiko/mysql/binlog/network/Authenticator.java#L56)）处理服务端返回的 `0x00` / `0xFF` / `0xFE`；遇到缓存 SHA2 的 full auth 时，有 TLS 就直接发明文密码，无 TLS 则请求 RSA 公钥后加密密码。认证成功后才进入普通命令阶段。

**第四步：发送复制命令。** 认证只是「能登录」；真正让服务器开始推 binlog 的是 `COM_BINLOG_DUMP`（[DumpBinaryLogCommand.java:45](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/DumpBinaryLogCommand.java#L45)，节选）：

```java
buffer.writeInteger(CommandType.BINLOG_DUMP.ordinal(), 1); // COM_BINLOG_DUMP
buffer.writeLong(this.binlogPosition, 4);
buffer.writeInteger(binlogFlags, 2);
buffer.writeLong(this.serverId, 4);
buffer.writeString(this.binlogFilename);
```

GTID 模式则发送 `COM_BINLOG_DUMP_GTID`（[DumpBinaryLogGtidCommand.java:42](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/DumpBinaryLogGtidCommand.java#L42)）。这正是 MySQL 从库 IO 线程会发送的命令；服务器校验权限、binlog 和位点后，就把该连接标记为复制连接，持续发送事件包。客户端随后在 `listenForEventPackets()` 中按 `3 字节长度 + 1 字节序号 + payload` 读取，而不是通过 JDBC ResultSet。

**为什么不用 JDBC？** JDBC 是「发 SQL、拿结果集」的客户端 API，而 `COM_BINLOG_DUMP` 返回的是无限事件流，JDBC 驱动没有暴露这条复制命令。因此本库直接实现 wire protocol；`pom.xml` 里的 `mysql-connector-java` 只是 **test scope**（[pom.xml:62](../pom.xml#L62)），运行时并不依赖 JDBC。

### 2.10 服务端前置条件与常见连接失败

连接能否建立，不只取决于客户端代码，还取决于服务端配置与账号权限：

| 条件 | 说明 |
|---|---|
| 复制权限 | 账号必须有 `REPLICATION SLAVE`；自动解析文件名/位点还需要 `REPLICATION CLIENT`（[README.md:60](../README.md#L60)） |
| `log_bin=ON` | 未开启 binlog 时无法建立复制流 |
| `server_id` | MySQL 复制拓扑要求非 0；多个客户端应使用唯一 `serverId`，默认 65535 |
| `binlog_format=ROW` | 要消费行事件通常需要 ROW；statement 格式不会产生 `WRITE_ROWS` 等事件 |
| GTID 模式 | 传 GTID set 时需要 `gtid_mode=ON`、`enforce_gtid_consistency=ON` |
| 认证插件 | 支持 `mysql_native_password` 与 `caching_sha2_password`；后者首次 full auth 需要 TLS 或 RSA 公钥 |
| 网络与账号 host | 防火墙、`bind-address`、`'user'@'host'` 匹配 |
| `max_allowed_packet` | 大事务/大包受它限制；压缩事务按单个 packet 计算 |

连接/认证阶段常见失败：

| 报错或现象 | 原因 |
|---|---|
| `Access denied for user ... (1045)` | 用户名/密码/host 不匹配，或认证插件不匹配 |
| `Access denied; you need the REPLICATION SLAVE privilege (1227)` | 账号缺少复制权限 |
| `Could not find first log file name in binary log index file (1236)` | 文件名/位点错误，或 GTID 区间已被 purge |
| `SSL connection error` / `Server does not support SSL` | 服务端要求 SSL，但客户端 `SSLMode` 配置不匹配 |
| caching_sha2 full auth 失败 | 无 TLS 且服务端 RSA 公钥不可用 |
| 连上后立刻被断开 | 多个客户端 `serverId` 冲突，或与主库 server_id 冲突 |
| `Unknown command` / `unexpected sequence #` | 中间件/代理改写了 MySQL 协议包 |

运行期问题（收流、解析、GTID 不前进等）见 8.4。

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

### 3.5 单线程模型与并行读取/处理

#### 3.5.1 单个客户端只有一个读线程

`listenForEventPackets()`（[BinaryLogClient.java:1133](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1133)）在一个循环里完成「读包 → 反序列化 → `handleEvent`」，监听器回调也在同一个线程中顺序执行（[BinaryLogClient.java:1399](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1399)）：

| 线程 | 作用 | 是否读事件 |
|---|---|---|
| `connect()` 调用线程 | 收包、解析、回调 | 是 |
| `connect(timeout)` 启动的线程（[BinaryLogClient.java:1013](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1013)） | 把 `connect()` 放到独立线程，仍只有一个 reader | 是（仅此一个） |
| keep-alive 线程（[BinaryLogClient.java:937](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L937)） | 定时 PING / 心跳检查 / 触发重连 | 否 |

因此：

- 监听器里做重活会**阻塞收流**；服务器写不出去时可能触发 `net_write_timeout` 断开；
- 收到 `XID` / `COMMIT` / DDL 回调时，`getGtidSet()` 已包含当前事务（`updateGtidSet` 在通知之前，[BinaryLogClient.java:1201](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1201)）；但它仍是「读到的位置」，不是「业务处理完的位置」。

#### 3.5.2 为什么不能并行解析同一条流

| 依赖 | 说明 |
|---|---|
| GTID / 事务 | `GTID` 暂存、`XID`/`COMMIT` 才提交；乱序会破坏 GTID 集合 |
| `TABLE_MAP` | 行事件只带 `tableId`，必须依赖之前同一上下文里的 `TABLE_MAP` |
| DDL 屏障 | DDL 改变表结构，后续 DML 必须按顺序处理 |
| 事务原子性 | 同一事务的多个行事件必须一起提交 |
| binlog 位点 | 位点按事件顺序推进，乱序无法正确 checkpoint |

库没有「多线程解析一条流」的开关；`PacketChannel` 也是单 socket 顺序读。单个客户端不能通过多线程调用 `connect()` 来加速——`connectLock` 会拒绝第二个连接。

#### 3.5.3 并行方案 A：多个 BinaryLogClient 实例

每个客户端独立连接、独立收流：

```mermaid
flowchart LR
    S["MySQL Server"] --> C1["BinaryLogClient #1<br/>serverId=101"]
    S --> C2["BinaryLogClient #2<br/>serverId=102"]
    S --> C3["BinaryLogClient #3<br/>serverId=103"]
    C1 --> P1["独立 EventDeserializer<br/>独立 gtidSet"]
    C2 --> P2["独立 EventDeserializer<br/>独立 gtidSet"]
    C3 --> P3["独立 EventDeserializer<br/>独立 gtidSet"]
```

注意点：

1. **`serverId` 必须唯一**（默认 65535，[setServerId](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L282)）；多个客户端共用同一个 `serverId` 可能被服务器踢掉。
2. **每个 client 有自己的 `EventDeserializer`**（默认在字段里 `new EventDeserializer()`，[BinaryLogClient.java:153](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L153)）。不要共享：内部有 TableMap LRU、`checksumLength` 等可变状态。
3. **监听器实例如果注册到多个 client，会被多个线程同时调用**，必须线程安全。
4. **每个 client 独立 checkpoint**，不要共享 `gtidSet` / 位点；它们的推进速度不同。
5. **服务端每个连接一个 Binlog Dump 线程**，注意 `max_connections`、网络带宽、dump 线程数量。
6. **从同一 GTID 起点启动多个 client 不会分摊事件**：每个都会收到相同事务，除非在客户端过滤或按文件范围拆分。`COM_BINLOG_DUMP` 没有表级过滤，每个连接都收到完整 binlog 流。

并行回填（backfill）：

- 用 file+pos 模式，把 binlog 文件范围分给多个 client/线程；
- MySQL 保证**一个事务不会被拆分到两个 binlog 文件**，所以按文件边界切分是事务安全的（大事务可能让单个文件超过 `max_binlog_size`）；
- 每个 client 从 `(file, 4)` 开始，读到边界后自行停止；
- 下游仍要处理跨范围的事务顺序/幂等（如果多个范围写同一张表，建议按范围顺序提交或按主键分区）。

#### 3.5.4 并行方案 B：单读线程 + worker 池（并行处理）

保持一个 `BinaryLogClient` 读流，把「处理」并行化：

```mermaid
flowchart LR
    R["Reader 线程<br/>listenForEventPackets"] --> Q["有界队列<br/>按事务分组"]
    Q --> W1["Worker 1<br/>table/key 分区 A"]
    Q --> W2["Worker 2<br/>table/key 分区 B"]
    Q --> W3["Worker 3<br/>table/key 分区 C"]
    W1 --> WM["完成水位线"]
    W2 --> WM
    W3 --> WM
    WM --> CP["checkpoint"]
```

注意点：

1. **按事务分组**：`GTID` → `BEGIN` → 行事件 → `XID`/`COMMIT` 是一个整体，不能把单条行事件拆给不同 worker 随意乱序执行。
2. **按 key/table 分区保序**：同一张表、同一主键的变更必须串行；不同分区可以并行。类似 Kafka 的 partition key。
3. **DDL 是屏障**：DDL 必须等受影响的表上之前的事务完成，并阻塞后续 DML；不要和其他 DML 并行。
4. **checkpoint 用「完成水位线」**：不能用 `client.getGtidSet()` 直接做 checkpoint，因为它在 reader 线程里已经前进，而 worker 可能还没处理完。要记录每个事务的完成情况，只有连续完成到某个 GTID/序号才推进 checkpoint。
5. **有界队列 + 背压**：队列满了要阻塞 reader（自然背压），否则内存会爆；但 reader 长时间阻塞会触发服务端 `net_write_timeout` 断连，需要监控队列深度并调大超时。
6. **TableMap 快照**：每个事务/行事件要带上当时的 `TableMapEventData` 快照；不要依赖全局可变缓存，否则 DDL/后一个 `TABLE_MAP` 会覆盖前一个。
7. **错误处理**：worker 失败不能推进水位线；需要重试/死信/暂停消费，避免 checkpoint 越过失败事务。
8. **幂等**：并行 + 重试下，下游必须幂等；要做到严格一次，把业务写入和 checkpoint 放在同一个下游事务里。

#### 3.5.5 时序锁：并行处理 + 串行提交

先澄清：**单条 binlog 流不能并行读取**，能并行的是「处理」。所谓「并行读取、串行提交」通常落地为：

- 一个 reader 顺序读流并按事务分组 → 多 worker 并行处理 → 按序号串行提交；
- 或者多个 reader 读**互不重叠的文件范围**（回填场景），再由全局 sequencer 串行提交。

而且，**普通互斥锁不够**：`synchronized` / `ReentrantLock` 只能保证「同一时刻只有一个提交」，不能保证「按 binlog 顺序提交」。worker 完成顺序本来就是乱序的，公平锁也只能保证等待线程的 FIFO，无法恢复事件顺序。需要的是 **序号分配 + 重排缓冲 + 提交闸门（sequencer / reorder buffer / commit gate）**。

```mermaid
flowchart LR
    R["Reader 线程<br/>顺序读 binlog"] --> S["事务分组 + 分配 seq<br/>seq=1,2,3..."]
    S --> Q["有界队列 / Semaphore<br/>限制在途事务"]
    Q --> W1["Worker 1"]
    Q --> W2["Worker 2"]
    Q --> W3["Worker 3"]
    W1 --> RB["重排缓冲<br/>按 seq 等待"]
    W2 --> RB
    W3 --> RB
    RB --> CG["串行提交闸门<br/>nextCommit=1,2,3..."]
    CG --> CP["checkpoint = 已提交水位线"]
```

关键角色：

1. **Sequencer**：在事务边界（`XID` / `COMMIT` / DDL）给事务分配单调递增 `seq`；
2. **Worker pool**：并行执行业务处理/转换；
3. **Reorder buffer**：保存已完成但还不能提交的结果，等待前驱 `seq`；
4. **Commit gate**：只有一个提交者，严格按 `nextCommit` 递增提交；
5. **Checkpoint watermark**：只记录「已提交到哪个 seq / GTID」，不能用 reader 的 `getGtidSet()`。后者在 reader 线程里已经前进（[BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283)），而 worker 可能还没处理完。

**用 `CompletableFuture` 链实现串行提交**（`reader.nextTransaction()` 是应用层封装：库只提供事件流，需要按 `GTID`/`BEGIN`→`XID` 自己分组）：

```java
ExecutorService workers = Executors.newFixedThreadPool(8);
ExecutorService committer = Executors.newSingleThreadExecutor(); // 串行提交
Semaphore inFlight = new Semaphore(64);                           // 背压窗口

CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);
AtomicReference<Throwable> fatal = new AtomicReference<>();

for (Transaction tx; (tx = reader.nextTransaction()) != null; ) {
    inFlight.acquire();                       // 在途事务过多则阻塞 reader

    CompletableFuture<Result> processed =
        CompletableFuture.supplyAsync(() -> process(tx), workers);

    tail = tail.thenCombineAsync(processed, (ignored, result) -> {
        if (fatal.get() == null) {
            commit(result);                   // 串行、按 tx 顺序
            checkpoint(tx);                   // 提交成功后才推进
        }
        return (Void) null;
    }, committer).whenComplete((v, ex) -> {
        if (ex != null) fatal.compareAndSet(null, ex);
        inFlight.release();
    });
}

tail.join();
```

- `tail` 按读取顺序串成链；即使 `processed` 先完成，`thenCombineAsync` 也要等前一个 `tail`；
- combiner 在单线程 `committer` 上执行，保证提交严格串行且有序；
- `Semaphore` 限制在途事务数，防止 reader 无限超前导致内存膨胀；
- 生产环境还需要失败重试、停止 dispatch、DLQ、commit 失败回滚和监控。

**用显式 `CommitGate` 实现**（最小示意）：

```java
class CommitGate {
    private long next = 0;
    private final TreeMap<Long, Runnable> pending = new TreeMap<>();

    synchronized void submit(long seq, Runnable commit) {
        pending.put(seq, commit);
        while (true) {
            Runnable ready = pending.get(next);
            if (ready == null) return;
            ready.run();          // 只有一个线程持有锁，天然串行
            pending.remove(next);
            next++;
        }
    }
}
```

- `next` 是提交水位线，不能跳跃；
- 先完成的 `seq=5` 会暂存在 `pending`，直到 1..4 都提交；
- 如果某个 seq 永远不完成，会**队头阻塞**，必须有超时/故障中止；
- 示例在调用者线程执行提交，慢提交会阻塞 worker；生产环境建议放到单独的 commit 线程，并处理失败（失败时不推进 `next`）。

**LOGICAL_CLOCK 的 last_committed 调度**：MySQL 在主库写入 binlog 时，为每个事务记录 `last_committed` 和 `sequence_number`（GTID 事件里也能看到）。从库 coordinator 按下面的规则决定事务能否开始 apply：

| 字段 | 含义 |
|---|---|
| `sequence_number` | 事务在 binlog 中单调递增的序号 |
| `last_committed` | 该事务依赖的最后一个事务序号；`last_committed=0` 表示无依赖 |
| 同组 | `last_committed` 相同的事务相互独立，可以并行 apply |

调度条件不是「前一个事务提交完成」，而是「**所有 `sequence_number <= last_committed` 的事务都已经 apply 完成**」。可以用连续 apply 水位线 `completedUpTo` 表示：

```java
while (tx.lastCommitted > completedUpTo) {
    dependencyChanged.await();   // 依赖还没 apply 完
}
```

和 commit gate 组合后是两套水位线：

- **apply 水位线**：`completedUpTo`，决定下一个事务能否开始 apply；
- **commit 水位线**：`nextCommit`，决定哪个事务可以提交。

这允许 T3 在 T1 apply 完成后就开始（即使 T2 还在 apply），但 T3 仍要等 T1、T2 提交后才能提交。实现见 [LogicalClockScheduler.java](examples/LogicalClockScheduler.java) 与 [LogicalClockSchedulerDemo.java](examples/LogicalClockSchedulerDemo.java)。

**WRITESET 依赖计算**：LOGICAL_CLOCK 的粒度是「组提交」，WRITESET 进一步下沉到「行/唯一键」——主库把事务修改的行的主键/唯一键哈希写入 writeset，再用 history 表计算更小的 `last_committed`：

1. `lastParent` 从 `historyStart` 开始；
2. 对当前事务 writeset 中的每个 hash，在 `history` 中查上一次写它的 `sequence_number`，取满足 `prev > lastParent && prev < currentSeq` 的最大值；
3. 把 `history[hash]` 更新为当前 `sequence_number`；新 hash 在容量允许时插入；
4. `lastCommitted = min(lastParent, commitOrderParent)`，其中 `commitOrderParent` 来自 COMMIT_ORDER；
5. 如果事务包含无主键/无唯一键的表，或 history 超过 `binlog_transaction_dependency_history_size`，则清空 history，并把 `historyStart` 设为当前 `sequence_number`（保守地让后续事务依赖当前事务）。

示例（有主键）：

```text
T1 key=users:1 -> last_committed=0, seq=1
T2 key=users:2 -> last_committed=1, seq=2
T3 key=users:3 -> last_committed=1, seq=3
T4 key=users:2 -> last_committed=2, seq=4   // 与 T2 冲突
T5 key=users:4 -> last_committed=1, seq=5
T6 key=users:1 -> last_committed=1, seq=6   // 与 T1 冲突
```

实现见 [WriteSetDependencyTracker.java](examples/WriteSetDependencyTracker.java) 与 [WriteSetDependencyDemo.java](examples/WriteSetDependencyDemo.java)。算出的 `(lastCommitted, sequenceNumber)` 可直接喂给 `LogicalClockScheduler.Transaction`。

前置条件：`binlog_transaction_dependency_tracking=WRITESET`、`transaction_write_set_extraction=XXHASH64`、ROW 格式、`binlog_row_image=FULL`，且表有主键/非空唯一键；否则会回退到 COMMIT_ORDER 或清空 history。

**多 reader 的全局顺序**：多个 reader 读不相交文件范围时，用 `(fileIndex, position)` 或 `(rangeId, seq)` 作为全局顺序键，commit gate 用 `TreeMap<OrderKey, Runnable>` 按该键提交。后面的 range 可以先读、先处理，但提交要等前面的 range；如果 range 之间没有依赖（不同表/不同下游），可以每个 range 一个 commit gate 提高并行度。多个 reader 读同一条 GTID 流没有意义：每个 client 都收到完整流，只会增加网络和 CPU 开销。

**串行提交的代价**：

| 问题 | 说明 |
|---|---|
| 提交成为瓶颈 | 串行提交吞吐上限 ≈ 1 / commit 延迟；并行处理只在转换/计算占大头时有效 |
| 队头阻塞 | 一个慢事务或失败事务会卡住后面所有提交；需要超时、停止消费、DLQ |
| DDL 屏障 | DDL 必须等受影响的表上之前事务全部完成，并暂停后续 DML dispatch；仅靠提交顺序不够，还要防止 worker 用旧 schema 处理后续事件 |
| TableMap 快照 | 每个事务要带上当时的 `TableMapEventData`；不能共享全局可变缓存 |
| checkpoint 水位线 | 只用「已提交」的 seq/GTID；reader 的 `getGtidSet()` 已跑在前面 |
| 背压 | 在途事务必须有界；队列满时阻塞 reader，否则内存爆；reader 长时间阻塞可能触发服务端 `net_write_timeout` |
| 幂等 / 至少一次 | 提交成功但 checkpoint 落盘前崩溃会重放；严格一次要把业务写入与 checkpoint 放在同一事务 |
| 跨 key 约束 | 按主键/表分区可以并行，但唯一索引、外键、DDL 可能引入跨分区依赖，需要自行判断 |

推荐落地：**一个 `BinaryLogClient` 顺序读 + 有界 worker 池并行处理 + seq/commit gate 串行提交**；checkpoint 用已提交水位线；DDL 单独做屏障；如果不需要全局顺序，按 key/table 分区使用多个 commit gate 以提高并行度。

> 可运行的 Java 对照实现：[CommitOrderManager.java](examples/CommitOrderManager.java)（提交排序器）、[CommitOrderManagerDemo.java](examples/CommitOrderManagerDemo.java)（3 个 worker 乱序执行、顺序提交）、[LogicalClockScheduler.java](examples/LogicalClockScheduler.java)（last_committed 调度）、[LogicalClockSchedulerDemo.java](examples/LogicalClockSchedulerDemo.java)（LOGICAL_CLOCK 分组 + 顺序提交）、[WriteSetDependencyTracker.java](examples/WriteSetDependencyTracker.java)（WRITESET 依赖计算）与 [WriteSetDependencyDemo.java](examples/WriteSetDependencyDemo.java)（冲突/无主键/容量溢出示例）。完整讲解、流程图和全部源码见独立文档 [commit-order-writeset-java.md](/posts/cdc/mysql-binlog-connector-commit-order-writeset/)。

#### 3.5.6 并行方案 C：离线多文件

`BinaryLogFileReader` 每个文件独立读取，天然适合多线程：

- 一个文件一个线程/reader；
- 每个文件有自己的 `FORMAT_DESCRIPTION`、checksum 和 TableMap 缓存；
- 文件头 `PREVIOUS_GTIDS` 可用于恢复该文件之前的 GTID 上下文；
- 跨文件的**全局事务顺序**仍需调用方保证（尤其是同一张表的写入）。

适合归档回放/ETL，不适合实时增量。

#### 3.5.7 常见误区

| 误区 | 正确理解 |
|---|---|
| 「多个线程读同一个 client 就能加速」 | 一个 client 只有一个 socket 和一个 reader 线程，多线程调用 `connect()` 会抛 `IllegalStateException` |
| 「多个 client 从同一 GTID 起点会分摊负载」 | 每个 client 收到完整流；需要客户端过滤或按范围拆分 |
| 「监听器里 `getGtidSet()` 就是处理完成位置」 | 它在 reader 线程中已推进，异步 worker 场景要自己维护完成水位线 |
| 「可以把 `EventDeserializer` 做成单例共享」 | 内部有可变状态，不要跨 client/线程共享 |
| 「多个 client 用默认 serverId 即可」 | 默认都是 65535，会冲突；必须设置唯一值 |
| 「行事件可以直接并行 apply」 | 同表/同主键必须保序，DDL 是屏障；并行需要按 key 分区 |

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
| `TRANSACTION_PAYLOAD` | 透明开关打开时走 `TransactionPayloadEventBuffer` 流式展开；否则返回包络（详见第三部分，第 17–28 章） |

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
- `BinaryLogClient` 在连接完成后会确保 `ROTATE`、`GTID`、`QUERY` 等关键事件的标准解析器存在（[BinaryLogClient.java:912](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L912)、[BinaryLogClient.java:929](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L929)），原因见 4.6。

### 4.6 关键事件的 internal/external 包装：ensure 机制

用户可以通过 `EventDeserializer.setEventDataDeserializer(...)` 把任意事件改成 `ByteArrayEventDataDeserializer`、`NullEventDataDeserializer` 或自定义解析器（README 明确鼓励这种用法）。但 `BinaryLogClient` 的内部状态机需要读事件体并做强制类型转换；如果直接用用户的自定义结果，就会 `ClassCastException` 或 NPE。

`ensure...` 的目的就是：**内部状态机永远拿到标准数据，监听器仍然拿到用户自定义数据。**

| 事件 | 内部使用点 | 强转的数据类型 | 何时 ensure |
|---|---|---|---|
| `ROTATE` | `updateClientBinlogFilenameAndPosition` 更新文件名/位点 | `RotateEventData` | **总是** |
| `GTID` | `updateGtidSet` 暂存 `gtid` | `GtidEventData` | GTID 模式 |
| `QUERY` | `commitGtid(sql)` 判断 BEGIN/COMMIT/DDL | `QueryEventData` | GTID 模式 |
| `ANNOTATE_ROWS` | MariaDB 行事件携带 SQL，参与提交判定 | `AnnotateRowsEventData` | GTID 模式 |
| `MARIADB_GTID` | 更新 MariaDB GTID 位置 | `MariadbGtidEventData` | GTID 模式 |
| `MARIADB_GTID_LIST` | 更新 MariaDB GTID 集合 | `MariadbGtidListEventData` | GTID 模式 |
| `XID` | 只调用 `commitGtid()`，不读 data | 无 | 不需要 |
| `FORMAT_DESCRIPTION` / `TABLE_MAP` | checksum 学习 / TableMap 缓存 | 内部数据类型 | `EventDeserializer` 自己包装 |

`ensureEventDataDeserializer`（[BinaryLogClient.java:912](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L912)，节选）：

```java
EventDataDeserializer current = eventDeserializer.getEventDataDeserializer(eventType);
if (current.getClass() != standardClass &&
    current.getClass() != EventDataWrapper.Deserializer.class) {

    EventDataDeserializer internal = standardClass.newInstance();
    eventDeserializer.setEventDataDeserializer(eventType,
        new EventDataWrapper.Deserializer(internal, current));
}
```

- 已经是标准解析器 → 不动；
- 已经是包装器（例如重连时再次 ensure）→ 不重复包装；
- 否则创建「标准内部解析器 + 用户外部解析器」的包装器。

`EventDataWrapper.Deserializer`（[EventDeserializer.java:481](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L481)）把事件体复制成字节数组，解析两次：

```java
byte[] bytes = inputStream.read(inputStream.available());
EventData internalEventData = internal.deserialize(new ByteArrayInputStream(bytes));
EventData externalEventData = external.deserialize(new ByteArrayInputStream(bytes));
return new EventDataWrapper(internalEventData, externalEventData);
```

随后：

- 状态机通过 `EventDataWrapper.internal(...)`（[EventDeserializer.java:472](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L472)）取标准数据；
- `notifyEventListeners` 在通知前用 `getExternal()` 换成用户自定义结果（[BinaryLogClient.java:1399](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1399)）。

为什么只 ensure 这几个事件？因为它们正好对应客户端内部**必须读取事件体**的地方：`ROTATE` 在任何模式都需要推进文件/位点；GTID 相关事件只在 GTID 模式需要（`updateGtidSet` 在 `gtidSet == null` 时直接返回）；`XID` 只触发提交、不读 data。`FORMAT_DESCRIPTION` / `TABLE_MAP` 已经在 `EventDeserializer.afterEventDataDeserializerSet` 里做了同样的 internal/external 包装，因此不需要 `BinaryLogClient` 再 ensure。

调用时机在 `connect()` 成功建连、位置解析和 `setupConnection()` 之后、进入收流循环之前（[BinaryLogClient.java:705](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L705)）：此时用户的 deserializer 配置已经完成；重连会再次执行，但包装器检查避免重复包装。**连接后再替换这些关键事件的反序列化器就不受保护了**，应避免。

一个具体例子：用户把 `QUERY` 改成 `NullEventDataDeserializer`：

- 没有 ensure：`(QueryEventData) event.getData()` 失败，GTID 集合无法提交；
- 有 ensure：内部仍解析出标准 `QueryEventData` 判断 BEGIN/COMMIT，监听器拿到 `null`，符合用户意图。

### 4.7 具体语句的解析示例：DDL 与 DML

以下示例假设：`binlog_format=ROW`、`binlog_row_image=FULL`、`gtid_mode=ON`、InnoDB、未开启事务压缩。表结构：

```sql
CREATE TABLE app.users (
  id   INT PRIMARY KEY,
  name VARCHAR(32)
) ENGINE=InnoDB;
```

#### 4.7.1 SQL → 事件序列总表

| SQL | 典型事件序列 | GTID 何时提交 | 监听器主要数据 |
|---|---|---|---|
| `CREATE TABLE` / `ALTER TABLE` / `DROP` / `TRUNCATE` | `GTID` → `QUERY` | `QUERY` 时立即提交（DDL 自动提交） | `QueryEventData` |
| `INSERT` | `GTID` → `QUERY BEGIN` → `TABLE_MAP` → `WRITE_ROWS` → `XID` | `XID` | `WriteRowsEventData` |
| `UPDATE` | `GTID` → `QUERY BEGIN` → `TABLE_MAP` → `UPDATE_ROWS` → `XID` | `XID` | `UpdateRowsEventData` |
| `DELETE` | `GTID` → `QUERY BEGIN` → `TABLE_MAP` → `DELETE_ROWS` → `XID` | `XID` | `DeleteRowsEventData` |
| 显式多语句事务 | `GTID` → `BEGIN` → 多组 `TABLE_MAP`/行事件 → `XID` | `XID` | 多个行事件 |
| `binlog_format=STATEMENT` 的 DML | `GTID` → `QUERY BEGIN` → `QUERY SQL` → 提交事件 | 提交事件 | `QueryEventData`，无行事件 |

补充：

- `binlog_rows_query_log_events=ON` 时，DML 在 `TABLE_MAP` 前多一个 `ROWS_QUERY`（29），解析为 `RowsQueryEventData.query`（[RowsQueryEventDataDeserializer.java:28](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/RowsQueryEventDataDeserializer.java#L28)）。
- 行事件可能是 `WRITE_ROWS`(23) 或 `EXT_WRITE_ROWS`(30)，两者都已注册默认 deserializer。
- 某些引擎/版本可能省略 `BEGIN`，或使用 `QUERY COMMIT` 代替 `XID`；GTID 状态机以实际的提交事件为准。

#### 4.7.2 INSERT：`INSERT INTO users VALUES (1, 'alice')`

```mermaid
sequenceDiagram
    autonumber
    participant S as MySQL
    participant C as BinaryLogClient
    participant D as EventDeserializer
    participant L as EventListener

    S-->>C: GTID(gno=101)
    C->>C: updateGtidSet → gtid 暂存
    S-->>C: QUERY "BEGIN"
    C->>C: tx = true
    S-->>C: TABLE_MAP(tableId=108, app.users)
    C->>D: nextEvent()
    D->>D: 解析列类型/元数据并写入 TableMap 缓存
    D-->>C: TableMapEventData
    C-->>L: TableMapEventData
    S-->>C: WRITE_ROWS(tableId=108)
    C->>D: nextEvent()
    D->>D: 用 TableMap 解码每一行
    D-->>C: WriteRowsEventData
    C-->>L: WriteRowsEventData rows=[[1, "alice"]]
    S-->>C: XID
    C->>C: commitGtid() → gtidSet=uuid:101
    C-->>L: XidEventData
```

**`TABLE_MAP` 的解析**（[TableMapEventDataDeserializer.java:34](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TableMapEventDataDeserializer.java#L34)）：

| 字段 | 读取方式 |
|---|---|
| `tableId` | 6 字节小端 |
| 跳过 3 字节 | 2 字节保留 + 1 字节库名长度 |
| `database` | 零终止字符串 |
| 跳过 1 字节 | 表名长度 |
| `table` | 零终止字符串 |
| 列数 | packed integer |
| `columnTypes` | 每列 1 字节，如 `INT=3`、`VARCHAR=15` |
| 元数据长度 | packed integer |
| `columnMetadata` | 按列类型读取（VARCHAR 读 2 字节等） |
| `columnNullability` | BitSet |
| 可选元数据 | MySQL 8.0 `binlog_row_metadata`，解析为 `TableMapEventMetadata` |

解析结果被放入 `EventDeserializer` 的 LRU 缓存 `tableMapEventByTableId`（[EventDeserializer.java:348](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L348)），供后续行事件解码；**监听器不会自动拿到表名与行事件的关联**，需要自己缓存（见 4.7.7）。

示例对象（元数据值为示意）：

```java
TableMapEventData {
  tableId = 108,
  database = "app",
  table = "users",
  columnTypes = [3, 15],          // INT, VARCHAR
  columnMetadata = [0, 32],
  columnNullability = {0}         // id 非空
}
```

**`WRITE_ROWS` 的解析**（[WriteRowsEventDataDeserializer.java:46](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/WriteRowsEventDataDeserializer.java#L46)）：

1. 读 6 字节 `tableId`；
2. 跳过 2 字节保留位；`EXT_WRITE_ROWS` 还要读额外信息长度并跳过；
3. 读列数（packed integer）；
4. 读 `includedColumns` BitSet（哪些列出现在行数据里）；
5. 循环到事件体末尾，每行先读 null bitmap，再按 `TableMapEventData.columnTypes` 逐列解码。

核心行解码在 `AbstractRowsEventDataDeserializer.deserializeRow`（[AbstractRowsEventDataDeserializer.java:105](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/AbstractRowsEventDataDeserializer.java#L105)）。示例：

```java
WriteRowsEventData {
  tableId = 108,
  includedColumns = {0, 1},
  rows = [ [1, "alice"] ]
}
```

类型注意：

- `INT`（`LONG=3`）→ `Integer`；
- `VARCHAR` 默认 → `String`；开启 `CompatibilityMode.CHAR_AND_BINARY_AS_BYTE_ARRAY` 后 → `byte[]`（[AbstractRowsEventDataDeserializer.java:393](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/AbstractRowsEventDataDeserializer.java#L393)）；
- `BLOB` / `TEXT` → `byte[]`；
- `JSON` → 由 `JsonBinary` 解析；
- `DATETIME` / `TIMESTAMP` 默认 `Date`/`Timestamp`，开启 `DATE_AND_TIME_AS_LONG` 后变 `long`。

**处理顺序**：`GTID` 暂存 → `BEGIN` 置 `tx=true` → `TABLE_MAP` 填缓存 → `WRITE_ROWS` 通知监听器 → `XID` 调用 `commitGtid()`，`gtidSet` 变为 `uuid:101`。监听器可以按下面的方式自行关联表信息：

```java
switch (event.getHeader().getEventType()) {
    case TABLE_MAP:
        TableMapEventData tm = (TableMapEventData) event.getData();
        tableMap.put(tm.getTableId(), tm);
        break;
    case WRITE_ROWS:
    case EXT_WRITE_ROWS:
        WriteRowsEventData w = (WriteRowsEventData) event.getData();
        TableMapEventData t = tableMap.get(w.getTableId());
        // t.getDatabase() + "." + t.getTable()
        for (Serializable[] row : w.getRows()) {
            // row[0] = 1, row[1] = "alice"
        }
        break;
}
```

#### 4.7.3 UPDATE：`UPDATE users SET name='bob' WHERE id=1`

事件序列：

```
GTID(102) → QUERY "BEGIN" → TABLE_MAP(tableId=108) → UPDATE_ROWS → XID
```

`UpdateRowsEventDataDeserializer`（[UpdateRowsEventDataDeserializer.java:47](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/UpdateRowsEventDataDeserializer.java#L47)）读取两个 bitmap：

- `includedColumnsBeforeUpdate`：before image 中出现哪些列；
- `includedColumns`：after image 中出现哪些列。

然后按「before 行 + after 行」成对读取。示例：

```java
UpdateRowsEventData {
  tableId = 108,
  includedColumnsBeforeUpdate = {0, 1},
  includedColumns = {0, 1},
  rows = [ Entry([1, "alice"], [1, "bob"]) ]
}
```

`binlog_row_image` 的影响：

- `FULL`：before/after 都包含全部列；
- `MINIMAL`：只包含主键 + 被修改列，未包含的位置在数组中是 `null`；
- `NOBLOB`：BLOB/TEXT 未修改时可能不出现。

#### 4.7.4 DELETE：`DELETE FROM users WHERE id=1`

事件序列：

```
GTID(103) → QUERY "BEGIN" → TABLE_MAP(tableId=108) → DELETE_ROWS → XID
```

`DeleteRowsEventDataDeserializer`（[DeleteRowsEventDataDeserializer.java:46](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/DeleteRowsEventDataDeserializer.java#L46)）只有 before image：

```java
DeleteRowsEventData {
  tableId = 108,
  includedColumns = {0, 1},
  rows = [ [1, "bob"] ]
}
```

#### 4.7.5 DDL：`ALTER TABLE users ADD COLUMN age INT`

DDL 在 `binlog_format=ROW` 下**仍然按语句记录**，不会产生 `TABLE_MAP` / 行事件。

事件序列：

```
GTID(104) → QUERY("ALTER TABLE app.users ADD COLUMN age INT")
```

`QueryEventDataDeserializer`（[QueryEventDataDeserializer.java:29](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/QueryEventDataDeserializer.java#L29)）解析：

```java
QueryEventData {
  threadId = ...,
  executionTime = ...,
  errorCode = 0,
  database = "app",
  sql = "ALTER TABLE app.users ADD COLUMN age INT"
}
```

处理路径：

- `GTID`：暂存；
- `QUERY`：SQL 不是 `BEGIN`/`COMMIT`/`ROLLBACK`，且 `tx == false`（DDL 自动提交），立即 `commitGtid()`；
- 监听器收到 `QueryEventData`；
- 没有 `XID`，也没有行事件。

`CREATE TABLE`、`DROP TABLE`、`TRUNCATE`、`CREATE INDEX`、`GRANT` 等 DDL/DCL 都走类似路径：**GTID + QUERY**。如果业务需要同步表结构，必须解析 `QueryEventData.sql`，或者查询 `INFORMATION_SCHEMA`；本库不会执行 SQL。

#### 4.7.6 多语句事务

```sql
BEGIN;
INSERT INTO users VALUES (2, 'carol');
UPDATE users SET name='dave' WHERE id=2;
COMMIT;
```

事件序列：

```
GTID(105)
QUERY "BEGIN"
TABLE_MAP + WRITE_ROWS
TABLE_MAP + UPDATE_ROWS
XID
```

- 整个事务只有**一个 GTID**；
- `tx` 在 `BEGIN` 置 true，期间的行事件都不提交 GTID；
- `XID` 到达时一次性 `commitGtid()`；
- 监听器应把同一 GTID 下的多个行事件当成一个事务处理，checkpoint 落在 `XID` 之后。

#### 4.7.7 STATEMENT、压缩事务与 MariaDB

**`binlog_format=STATEMENT`**：

```
GTID(106) → QUERY "BEGIN" → QUERY "INSERT INTO users VALUES (1,'alice')" → QUERY "COMMIT"（或 XID）
```

没有 `TABLE_MAP` / 行事件，监听器只能拿到 `QueryEventData`；消费端需要自己解析/执行 SQL。`MIXED` 模式可能在同一流里混合语句事件和行事件。

**`binlog_transaction_compression=ON`**：

```
GTID(107)                      -- 未压缩，单独下发
TRANSACTION_PAYLOAD(40)        -- 包内：BEGIN / TABLE_MAP / WRITE_ROWS / XID
```

默认 `transparentlyDecompressTransactions=false` 时，监听器只看到包络，GTID 暂存但 `XID` 不可见，`gtidSet` 不会前进；开启透明解压后包内事件逐个下发，`XID` 完成提交。详见第三部分第 17–28 章。

**MariaDB 行格式 DML**：

```
MARIADB_GTID(162) → ANNOTATE_ROWS(160)（可选）→ TABLE_MAP → WRITE_ROWS → XID
```

- `MARIADB_GTID` 事件体是 `sequence/domain_id/flags`，`serverId` 从事件头补齐；
- 开启 `setUseSendAnnotateRowsEvent(true)` 后，`ANNOTATE_ROWS` 携带原始 SQL，解析为 `AnnotateRowsEventData.rowsQuery`；
- DDL 仍是 `MARIADB_GTID + QUERY`。

#### 4.7.8 常见坑

1. **行事件只有 `tableId`**：库内部的 TableMap 缓存只用于解码列类型，不会把库名/表名塞进行事件；监听器要自己维护映射。
2. **`TABLE_MAP` 不会推进位点**：`updateClientBinlogFilenameAndPosition` 刻意跳过它，方便重连时先重建表映射。
3. **`binlog_row_image` 决定行数组内容**：`MINIMAL` 下会出现 `null` 占位，不要假设数组总是全列。
4. **列名默认不在 binlog 里**：需要 MySQL 8.0 `binlog_row_metadata=FULL` 并在 `TableMapEventMetadata` 中读取，否则只能查 `INFORMATION_SCHEMA.COLUMNS`。
5. **DDL 和 STATEMENT 格式需要 SQL 解析**：本库只负责把 SQL 文本放进 `QueryEventData`。
6. **离线读文件从中间开始**：如果起点落在 `TABLE_MAP` 之前/之后不完整，行事件会抛 `MissingTableMapEventException`。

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

集合的合并算法、右开区间、续传语义见本文第 12 章。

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

GTID 续传的细节（`COM_BINLOG_DUMP_GTID` 编码、`useBinlogFilenamePositionInGtidMode`、purged 回退）见本文第 10、13 章。具体代码示例见 6.5。

### 6.5 断点续传代码示例：GTID 与 file+pos

断点续传分两层：

- **同进程重连**：`BinaryLogClient` 自己保留 `gtidSet` / `binlogFilename` / `binlogPosition`，再次 `connect()` 即可续传；
- **跨进程重启**：库不会自动持久化，必须由应用把 checkpoint 写到外部存储，启动时再恢复。

#### 6.5.1 两种模式对比

| 维度 | GTID | file + position |
|---|---|---|
| 起点表示 | `uuid:1-100,...` | 文件名 + 位点 |
| 库的 API | `setGtidSet` / `getGtidSet` | `setBinlogFilename` / `setBinlogPosition` |
| 服务端命令 | `COM_BINLOG_DUMP_GTID` | `COM_BINLOG_DUMP` |
| 续传粒度 | 事务级 | 可到事件级，但建议事务边界 |
| 主从切换 | 更适合 | 文件名可能变化，需额外处理 |
| 主要风险 | 区间被 purge → 1236 | 从 `TABLE_MAP` 之后恢复 → 缺表映射 |
| 推荐度 | **优先** | 无 GTID 环境使用 |

#### 6.5.2 GTID checkpoint 示例

保存时机：

- `getGtidSet()`（[BinaryLogClient.java:337](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L337)）在 `updateGtidSet` 之后、监听器回调之前已经更新，所以收到 **XID / QUERY COMMIT / DDL** 时集合已包含该事务；
- 不要在 `GTID` 事件回调里保存：此时只是暂存，集合还没变；
- 保存动作放在**业务处理完成之后**，否则可能「checkpoint 前进了、业务数据没落库」。

```java
public class GtidResumeDemo {

    static final Path CHECKPOINT = Paths.get("checkpoint.gtid");

    public static void main(String[] args) throws Exception {
        String saved = Files.exists(CHECKPOINT)
            ? new String(Files.readAllBytes(CHECKPOINT), StandardCharsets.UTF_8).trim()
            : "";

        BinaryLogClient client = new BinaryLogClient("127.0.0.1", 3306, "repl", "repl");
        client.setServerId(12345);                            // 唯一 server id
        client.setKeepAlive(false);                           // 示例自己管理重连
        client.setTransparentlyDecompressTransactions(true);  // 有压缩事务时必须
        client.setGtidSet(saved);                             // "" 表示从空集开始
        client.setGtidSetFallbackToPurged(true);              // 仅对空/未设置集合生效

        AtomicReference<String> lastSaved = new AtomicReference<>(saved);

        client.registerEventListener(event -> {
            // 1) 先做业务处理/下游提交
            process(event);

            // 2) 集合确实前进了再落盘
            String current = client.getGtidSet();
            if (current != null && !current.equals(lastSaved.get())) {
                try {
                    atomicWrite(CHECKPOINT, current);
                    lastSaved.set(current);
                } catch (IOException e) {
                    // 不更新 lastSaved：崩溃后最多重复消费，保证至少一次
                    e.printStackTrace();
                }
            }
        });

        while (!Thread.currentThread().isInterrupted()) {
            try {
                client.connect();          // 阻塞直到断开
            } catch (Exception e) {
                Thread.sleep(3000);        // 生产环境应加退避与错误分类
            }
        }
    }

    static void atomicWrite(Path path, String value) throws IOException {
        Path tmp = path.resolveSibling(path.getFileName() + ".tmp");
        Files.write(tmp, value.getBytes(StandardCharsets.UTF_8),
            StandardOpenOption.CREATE, StandardOpenOption.WRITE,
            StandardOpenOption.TRUNCATE_EXISTING);
        try (FileChannel ch = FileChannel.open(tmp, StandardOpenOption.WRITE)) {
            ch.force(true);
        }
        try {
            Files.move(tmp, path,
                StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tmp, path, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    static void process(Event event) {
        // 你的业务处理；需要幂等
    }
}
```

要点：

- `setGtidSet(saved)`（[BinaryLogClient.java:353](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L353)）把客户端切到 GTID 模式，重连时发送 `COM_BINLOG_DUMP_GTID`；
- `setGtidSetFallbackToPurged(true)`（[BinaryLogClient.java:386](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L386)）**只在 `gtidSet == null` 时生效**：空串会保持 null，`setupGtidSet` 才会用 `gtid_purged` 作起点；如果 checkpoint 非空但服务端已 purge 到更后面，fallback 不会救你，仍会报 1236。

首次启动怎么选起点：

| 需求 | 做法 |
|---|---|
| 从现存最早 binlog 开始 | `setGtidSet("")`，且服务端 `gtid_purged` 为空 |
| 从「现在」开始 | 先读主库 `gtid_executed` 作为起点 |
| 从一致性快照之后开始 | 取快照时记录 `gtid_executed`，消费端从该集合开始 |
| 允许跳过已 purge 的事务 | `setGtidSet("")` + `setGtidSetFallbackToPurged(true)`（有丢数据风险） |

#### 6.5.3 file + position checkpoint 示例

为什么建议只在事务边界保存：

- `handleEvent` 的顺序是 `updateGtidSet → notify → updateClientBinlogFilenameAndPosition`（[BinaryLogClient.java:1201](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1201)），监听器回调里读到的 `getBinlogPosition()` 往往还是**当前事件起点**；
- 不要在 `TABLE_MAP` 之后保存：新客户端 TableMap 缓存是空的，从「TABLE_MAP 已过、行事件未到」的位置恢复会抛 `MissingTableMapEventException`。库自己更新位点时也刻意跳过 `TABLE_MAP`（[BinaryLogClient.java:1264](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1264)）；
- 推荐在 `XID` / `COMMIT` / DDL 的末尾保存，用事件头的 `nextPosition` 作为位置。

```java
class PosCheckpoint {
    final String file;
    final long position;
    PosCheckpoint(String file, long position) { this.file = file; this.position = position; }
}

PosCheckpoint saved = loadPos(cpFile);
BinaryLogClient client = new BinaryLogClient("127.0.0.1", 3306, "repl", "repl");
client.setServerId(12345);
client.setKeepAlive(false);
if (saved != null) {
    client.setBinlogFilename(saved.file);      // 必须同时设置
    client.setBinlogPosition(saved.position);
}

AtomicBoolean inTx = new AtomicBoolean(false);
client.registerEventListener(event -> {
    EventHeader header = event.getHeader();
    EventType type = header.getEventType();

    // 先处理业务
    process(event);

    boolean boundary = false;
    if (type == EventType.XID) {
        inTx.set(false);
        boundary = true;
    } else if (type == EventType.QUERY) {
        String sql = ((QueryEventData) event.getData()).getSql();
        if ("BEGIN".equals(sql)) {
            inTx.set(true);
        } else if ("COMMIT".equals(sql) || "ROLLBACK".equals(sql)) {
            inTx.set(false);
            boundary = true;
        } else if (!inTx.get()) {
            // DDL / 自动提交语句
            boundary = true;
        }
    }

    if (boundary) {
        long next = ((EventHeaderV4) header).getNextPosition(); // 事务结束后的位置
        savePos(new PosCheckpoint(client.getBinlogFilename(), next));
    }
});
```

说明：

- `EventHeaderV4.getNextPosition()`（[EventHeaderV4.java:72](../src/main/java/com/github/shyiko/mysql/binlog/event/EventHeaderV4.java#L72)）对 XID 就是「事务结束后的位置」；
- `loadPos` / `savePos` 与 GTID 示例一样使用「临时文件 + fsync + 原子 rename」，示例省略具体实现；
- 恢复时 `setBinlogFilename` + `setBinlogPosition`（[BinaryLogClient.java:305](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L305)、[BinaryLogClient.java:322](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L322)）必须成对设置；只设 position 会被 `fetchBinlogFilenameAndPosition()` 覆盖；
- 不设 checkpoint 时，客户端会执行 `SHOW MASTER STATUS`，**从当前位置开始**，不是从最早 binlog 开始；
- 上面示例假定 ROW 格式。STATEMENT 格式下 QUERY 事件可能是事务内语句，不能直接在非 XID/COMMIT 的 QUERY 后保存，最好改用 GTID。

#### 6.5.4 同进程重连：利用库自带状态

如果不跨进程，最简单：

```java
BinaryLogClient client = new BinaryLogClient(host, port, user, password);
client.setGtidSet(savedSet);
client.registerEventListener(...);

while (true) {
    try {
        client.connect();     // 断开后返回
    } catch (IOException e) {
        Thread.sleep(1000);
        // 再次 connect()：gtidSet / binlogFilename / binlogPosition 都还在
    }
}
```

- `disconnect()` 明确不清空 `binlogFilename` / `binlogPosition` / `gtidSet`（[BinaryLogClient.java:1455](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1455)）；
- 默认 `keepAlive=true`，库自带 1 分钟一次的自动重连（[BinaryLogClient.java:937](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L937)）。如果自己写了重连循环，建议 `setKeepAlive(false)`，避免两套重连叠加；
- 进程退出后内存状态丢失，**必须**依赖外部 checkpoint。

#### 6.5.5 续传语义与常见坑

- 库提供的是**至少一次（at-least-once）**：checkpoint 落盘前崩溃，重启后会重放最后一次 checkpoint 之后的事务；
- 对多事件事务，下游应在 `XID` / `COMMIT` 时一次性提交该事务的所有变更和 checkpoint；不要在收到单条行事件时就提交并推进 checkpoint；
- 想做到「业务数据 + checkpoint 原子提交」，可以把 checkpoint 写进下游数据库的**同一个事务**（例如一张 `consume_checkpoint` 表），而不是单独写文件；这样能获得严格一次（exactly-once）效果；
- 如果业务处理是异步的，checkpoint 必须等异步写入完成后再保存，否则会丢数据。

| 坑 | 正确做法 |
|---|---|
| 在 `GTID` 事件回调保存集合 | 在 `XID` / COMMIT / DDL 且业务处理完成后保存 |
| 在监听器里读 `getBinlogPosition()` 保存 | 用 `EventHeaderV4.getNextPosition()`，或在回调返回后保存 |
| 在 `TABLE_MAP` 后保存 file+pos | 只在事务边界保存，避免新进程缺表映射 |
| checkpoint 写文件非原子 | 临时文件 + fsync + `ATOMIC_MOVE` |
| 不设 checkpoint 就启动 | 默认从主库当前位置开始；要重放历史需显式设置起点 |
| checkpoint 非空但 GTID 被 purge | `gtidSetFallbackToPurged` 不生效，会报 1236；需重新快照 |
| 压缩事务未开透明解压 | `getGtidSet()` 不前进，重连会重复消费；见第三部分 |
| 多个客户端共用 serverId | 设置唯一 `setServerId(...)` |
| 只设 `setBinlogPosition` 不设文件名 | 文件名会被 `SHOW MASTER STATUS` 覆盖，导致起点错误 |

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

与在线模式的完整对比见本文第 14 章。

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
| `getGtidSet()` 不前进 | 压缩事务未开启透明解压，或没有提交事件 | 参考第三部分 |
| 行事件缺少表映射 | `TABLE_MAP` 丢失/事件损坏 | 检查起始位点是否落在行事件中间 |
| 监听器没收到事件 | 监听器注册在错误实例、或连接已断开 | 检查 `isConnected()` 与生命周期回调 |

---

## 第二部分：GTID 解析链路

## 9. GTID 解析链路总览

GTID 链路可以拆成三段：

1. **建连协商**：客户端把 GTID set 编码进 `COM_BINLOG_DUMP_GTID`（MariaDB 走会话变量），服务器据此计算起始事务；
2. **事件解析**：从 binlog 流中解析 `GTID_LOG_EVENT`，得到 `UUID + GNO`（SID 大端、GNO 小端）；
3. **位点推进**：GTID 事件只做「暂存」，事务真正提交（XID / COMMIT / DDL 自动提交）时才把 GTID 合入内存集合，供 `getGtidSet()` 和断线重连续传使用。

```mermaid
flowchart TD
    A["setGtidSet(String)<br/>gtidEnabled=true, binlogFilename=''"] --> B["connect()"]
    B --> C{"databaseVersion.isMariaDb()?"}
    C -->|"MySQL"| D["setupGtidSet()<br/>gtidSet==null 时用空串或 gtid_purged"]
    C -->|"MariaDB"| E["setupGtidSet()<br/>强制 MariadbGtidSet"]
    D --> F["requestBinaryLogStreamMysql()"]
    E --> G["SET @slave_connect_state='...'<br/>+ COM_BINLOG_DUMP"]
    F --> H["DumpBinaryLogGtidCommand<br/>COM_BINLOG_DUMP_GTID (0x1e)"]
    H --> I["服务器从第一个不在 set 里的事务开始发流"]
    I --> J["PacketChannel 拆包<br/>EventDeserializer.nextEvent()"]
    J --> K["EventHeaderV4 + 按 dataLength-checksumLength 切事件体"]
    K --> L["GtidEventDataDeserializer"]
    L --> M["GtidEventData<br/>(MySqlGtid, flags, 逻辑时钟...)"]
    M --> N["updateGtidSet: gtid 暂存（staged）"]
    N --> O{"事务结束？"}
    O -->|"XID"| P["commitGtid()<br/>gtidSet.addGtid(gtid)"]
    O -->|"QUERY COMMIT/ROLLBACK"| P
    O -->|"DDL/非事务语句"| P
    P --> Q["getGtidSet() / 断线后重连起点"]
```

MySQL 与 MariaDB 在本库中是两套并行实现：

| 维度 | MySQL | MariaDB |
|---|---|---|
| GTID 形态 | `uuid:gno` 区间集合 | `domain_id-server_id-sequence` |
| 客户端模型 | `GtidSet` / `MySqlGtid` | `MariadbGtidSet` / `MariaGtid` |
| 起始位置下发 | `COM_BINLOG_DUMP_GTID` 二进制编码 | `SET @slave_connect_state` + `COM_BINLOG_DUMP` |
| GTID 事件 | `GTID`（33） | `MARIADB_GTID`（162） |
| 文件头集合 | `PREVIOUS_GTIDS`（35） | `MARIADB_GTID_LIST`（163） |

---

## 10. 客户端侧：GTID set 如何进入连接

### 10.1 开关：`setGtidSet`

入口见 `BinaryLogClient#setGtidSet`（[BinaryLogClient.java:353](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L353)）：

```java
public void setGtidSet(String gtidStr) {
    if ( gtidStr == null ) return;
    this.gtidEnabled = true;
    if (this.binlogFilename == null) {
        this.binlogFilename = "";
    }
    synchronized (gtidSetAccessLock) {
        if ( !gtidStr.equals("") ) {
            if ( MariadbGtidSet.isMariaGtidSet(gtidStr) ) {
                this.gtidSet = new MariadbGtidSet(gtidStr);
            } else {
                this.gtidSet = new GtidSet(gtidStr);
            }
        }
    }
}
```

三个关键语义：

- **任何非 null 值（包括空串）都会打开 GTID 模式**，并把 `binlogFilename` 置为 `""`，作为后续 `connect()` 中走 GTID 而不是 file/pos 的开关。
- 空串**不会立即建立集合**：`gtidSet` 保持 `null`，留给 `connect()` 时的 `setupGtidSet()` 根据服务端类型决定用空集还是 `gtid_purged`。
- 字符串格式用正则自动判别 MariaDB，正则定义在 `MariadbGtidSet#isMariaGtidSet`（[MariadbGtidSet.java:55](../src/main/java/com/github/shyiko/mysql/binlog/MariadbGtidSet.java#L55)）：`\d{1,10}-\d{1,10}-\d{1,20}` 的重复模式；否则按 MySQL 的 `uuid:interval[:interval]` 解析。

### 10.2 连接时补齐集合：`setupGtidSet`

`connect()` 中的触发点（[BinaryLogClient.java:659](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L659)）：

```java
if ("".equals(binlogFilename)) {
    setupGtidSet();
}
if (binlogFilename == null) {
    fetchBinlogFilenameAndPosition();  // show master status / show binary log status
}
```

`setupGtidSet()` 本体（[BinaryLogClient.java:1077](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1077)，节选）：

```java
if ( this.databaseVersion.isMariaDb() ) {
    if ( gtidSet == null ) {
        gtidSet = new MariadbGtidSet("");
    } else if ( !(gtidSet instanceof MariadbGtidSet) ) {
        throw new RuntimeException("Connected to MariaDB but given a mysql GTID set!");
    }
} else {
    if ( gtidSet == null && gtidSetFallbackToPurged ) {
        gtidSet = new GtidSet(fetchGtidPurged());
    } else if ( gtidSet == null ){
        gtidSet = new GtidSet("");
    } else if ( gtidSet instanceof MariadbGtidSet ) {
        throw new RuntimeException("Connected to Mysql but given a MariaDB GTID set!");
    }
}
```

要点：

- **类型必须匹配数据库**，否则直接抛 `RuntimeException`。
- 空串 GTID + 空 `gtid_purged`：从空集开始，服务器会重放现存 binlog 的全部事务。
- 空串 GTID + 非空 `gtid_purged`：连接会失败（服务器 1236，要求的事务已被 purge）。`setGtidSetFallbackToPurged(true)` 会通过 `show global variables like 'gtid_purged'` 读取 purge 点作为起点（[BinaryLogClient.java:1068](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1068)），代价是**静默跳过已 purge 的事务**，用「可能丢数据」换「能连上」。
- 一个边界组合：先 `setGtidSet("")` 再显式 `setBinlogFilename(...)`，会跳过 `setupGtidSet()` 且 `gtidSet` 仍为 `null`，最终在 `DumpBinaryLogGtidCommand` 中 NPE。空 GTID + 显式文件名在本实现中不成立。

### 10.3 请求包：`COM_BINLOG_DUMP_GTID` 的线格式

MySQL 分支在 `requestBinaryLogStreamMysql`（[BinaryLogClient.java:871](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L871)）：

```java
dumpBinaryLogCommand = new DumpBinaryLogGtidCommand(serverId,
    useBinlogFilenamePositionInGtidMode ? binlogFilename : "",
    useBinlogFilenamePositionInGtidMode ? binlogPosition : 4,
    gtidSet);
```

默认 `useBinlogFilenamePositionInGtidMode=false`，即文件名空串、位置 4，完全由 GTID 集合决定起点；置为 `true` 时同时携带显式文件/位点，适用于特殊场景。

编码实现见 `DumpBinaryLogGtidCommand#toByteArray`（[DumpBinaryLogGtidCommand.java:42](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/DumpBinaryLogGtidCommand.java#L42)），所有整数按小端写入：

| 字段 | 长度 | 说明 |
|---|---|---|
| command | 1 | `CommandType.BINLOG_DUMP_GTID` 序号 = 30 = `0x1e` |
| flags | 2 | 固定 0 |
| server_id | 4 | `blocking ? serverId : 0`（绕 MySQL bug 71178） |
| filename_len + filename | 4+N | 默认为空串 |
| position | 8 | 默认 4 |
| data_size | 4 | 后续 GTID 块的字节数 |
| n_sids | 8 | UUID 个数 |
| 每个 SID | 16 | UUID 去掉横线后的原始 16 字节 |
| n_intervals | 8 | 该 SID 的区间数 |
| 每个区间 | 16 | `start`(8) + `end+1`(8) |

区间编码是链路里最容易写错的地方（[DumpBinaryLogGtidCommand.java:62](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/DumpBinaryLogGtidCommand.java#L62)）：

```java
buffer.writeLong(interval.getStart(), 8);
buffer.writeLong(interval.getEnd() + 1 /* right-open */, 8);
```

- **协议里是右开区间 `[start, end+1)`**，而文本 `gtid_executed` 是闭区间 `start-end`；
- 反方向解析 `PREVIOUS_GTIDS` 时也要做对应转换：`end - 1`（见 11.4）。

服务器拿到集合后，会定位「第一个不在集合中的事务」作为发送起点。因此 GTID 模式下重连不需要文件名和位点——**集合本身就是位点**。

### 10.4 MariaDB 的建连方式

MariaDB 分支在 `requestBinaryLogStreamMaria`（[BinaryLogClient.java:886](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L886)）。GTID 模式下发的是文本，而不是二进制：

```sql
SET @mariadb_slave_capability = <n>
SET @slave_connect_state = '<domain-server-seq,...>'
SET @slave_gtid_strict_mode = 0
SET @slave_gtid_ignore_duplicates = 0
-- 然后发送 COM_BINLOG_DUMP（文件 ''、位置 0）
```

`@slave_connect_state` 取的是 `gtidSet.toString()`，即每个 domain 的**当前位置**，不是完整 seen 集合（见 12.3）。

---

## 11. 事件解析：GTID_LOG_EVENT 的字节布局

### 11.1 先切事件体，再去 checksum

`EventDeserializer.nextEvent()`（[EventDeserializer.java:239](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L239)）先读取 19 字节的 `EventHeaderV4`（timestamp 4、type 1、server_id 4、event_length 4、next_position 4、flags 2），普通事件再走 `deserializeEventData`（[EventDeserializer.java:369](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L369)）：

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

`checksumLength`（0 或 4）来自 `FORMAT_DESCRIPTION_EVENT` 解析时学到的 `ChecksumType`（[EventDeserializer.java:315](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L315)）。所以 GTID 反序列化器看到的流**已经排除了 CRC32**；`enterBlock` 同时给了一个逻辑边界，`available()` 返回的就是「本事件体还剩多少字节」，这是版本字段探测的基础。

### 11.2 GTID 事件体

核心代码见 `GtidEventDataDeserializer#deserialize`（[GtidEventDataDeserializer.java:46](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/GtidEventDataDeserializer.java#L46)）：

```java
byte flags = (byte) inputStream.readInteger(1);
long sourceIdMostSignificantBits = readLongBigEndian(inputStream);
long sourceIdLeastSignificantBits = readLongBigEndian(inputStream);
long transactionId = inputStream.readLong(8);
```

第一个「面试级」细节：**同一个事件里两种字节序**。

- SID（UUID）的 16 字节是**大端/网络序**，因此手写 `readLongBigEndian` 逐字节 `<< 8` 拼接；
- GNO（transaction_id）是 binlog 通用整数格式，**小端**，使用 `ByteArrayInputStream#readLong`（[ByteArrayInputStream.java:63](../src/main/java/com/github/shyiko/mysql/binlog/io/ByteArrayInputStream.java#L63)，按 `i << 3` 移位）。

写反的话，UUID 会变成字节逆序的乱码，GNO 会变成天文数字。

完整布局及版本演进：

| 偏移 | 长度 | 字节序 | 字段 | 引入版本 |
|---|---|---|---|---|
| 0 | 1 | - | `flags`（bit0 = `FL_STANDALONE`；常量名为 `COMMIT_FLAG`） | 5.6 |
| 1 | 16 | 大端 | SID（`source_id` UUID） | 5.6 |
| 17 | 8 | 小端 | GNO（`transaction_id`） | 5.6 |
| 25 | 1 | - | 逻辑时钟 typecode，固定值 2 | 5.7.6 |
| 26 | 16 | 小端 | `last_committed` + `sequence_number`（组提交并行复制） | 5.7.6 |
| 42 | 7 | 小端 | `immediate_commit_timestamp`，最高位表示是否后跟 original | 8.0.1 |
| 42/49 | 7 | 小端 | `original_commit_timestamp`（标志未置位时等于 immediate） | 8.0.1 |
| 变长 | 1–9 | - | `transaction_length`（packed long，包含本 GTID 事件） | 8.0.2 |
| 变长 | 4 | 小端 | `immediate_server_version`，bit31 表示是否后跟 original | 8.0.14 |
| 变长 | 4 | 小端 | `original_server_version`（未定义时为 999999） | 8.0.14 |

解析结果封装为 `MySqlGtid`（[MySqlGtid.java:5](../src/main/java/com/github/shyiko/mysql/binlog/event/MySqlGtid.java#L5)）：`UUID serverId` + `long transactionId`，文本形式即 `uuid:gno`。二进制路径直接构造对象，不做字符串往返；`MySqlGtid#fromString`（[MySqlGtid.java:14](../src/main/java/com/github/shyiko/mysql/binlog/event/MySqlGtid.java#L14)）只服务 `GtidSet.add(String)` 这类文本入口。

### 11.3 版本嗅探策略

可选字段不是靠服务器版本号判断，而是靠事件体内的**剩余字节数**（[GtidEventDataDeserializer.java:73](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/GtidEventDataDeserializer.java#L73)）：

```java
if (inputStream.peek() == LOGICAL_TIMESTAMP_TYPECODE) { ... }
if (inputStream.available() >= IMMEDIATE_COMMIT_TIMESTAMP_LENGTH) { ... }
if (inputStream.available() >= TRANSACTION_LENGTH_MIN_LENGTH) { ... }
if (inputStream.available() >= IMMEDIATE_SERVER_VERSION_LENGTH) { ... }
```

- 5.6 的事件在 GNO 后就结束了，`peek()` 返回 -1，不会误判 typecode；
- 8.0 的字段按版本顺序追加，长度够就继续读。

这是一种「格式自描述 + 长度嗅探」的兼容策略，前提是 MySQL 始终按版本顺序**连续追加**字段——当前实现确实如此。

### 11.4 配套事件：`PREVIOUS_GTIDS_LOG_EVENT`

每个 binlog 文件开头（紧随 FORMAT_DESCRIPTION）有事件号 35 的 `PREVIOUS_GTIDS`，记录「本文件之前已执行过的 GTID 集合」。反序列化见 `PreviousGtidSetDeserializer#deserialize`（[PreviousGtidSetDeserializer.java:31](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/PreviousGtidSetDeserializer.java#L31)）：

```java
int nUuids = inputStream.readInteger(8);
// 每个 SID：16 字节原始 UUID + nIntervals(8)
long start = inputStream.readLong(8);
long end = inputStream.readLong(8);
intervals[j] = start + "-" + (end - 1);   // 右开转闭区间
```

结果是一个文本 GTID set（`PreviousGtidSetEventData`）。注意：`BinaryLogClient#updateGtidSet` 的 switch 中**没有** `PREVIOUS_GTIDS` 分支，它不会自动灌入客户端的 `gtidSet`，只是作为普通事件交给监听器；需要的话要自行处理。

### 11.5 自定义反序列化器不影响位点推进

如果使用者替换了 GTID / QUERY 等事件的反序列化器，客户端仍能推进 GTID set，因为 `ensureGtidEventDataDeserializer()`（[BinaryLogClient.java:929](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L929)）会用 `EventDataWrapper.Deserializer` 把「内部标准解析」和「用户自定义解析」包在一起：

- `updateGtidSet` 取 `EventDataWrapper.internal(...)` 做位点计算；
- `notifyEventListeners` 在通知前换成 `getExternal()`（[BinaryLogClient.java:1399](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1399)），用户只看到自己的自定义数据。

---

## 12. 集合推进：GTID 何时算「已执行」

### 12.1 暂存 + 提交两段式

`handleEvent` 的执行顺序（[BinaryLogClient.java:1201](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1201)）：

```java
updateGtidSet(event);
notifyEventListeners(event);
updateClientBinlogFilenameAndPosition(event);
```

`updateGtidSet`（[BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283)，节选）：

```java
case GTID:
    gtid = gtidEventData.getMySqlGtid();   // 只暂存，不加入集合
    break;
case XID:
    commitGtid();                          // InnoDB 提交点
    tx = false;
    break;
case QUERY:
    String sql = queryEventData.getSql();
    commitGtid(sql);                       // BEGIN/COMMIT/ROLLBACK/DDL 分流
    break;
```

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Staged: GTID 事件（gtid = 新事务）
    Staged --> InTx: QUERY "BEGIN"（tx=true）
    InTx --> Idle: XID / QUERY COMMIT 或 ROLLBACK（commitGtid + tx=false）
    Staged --> Idle: DDL 或非事务语句（commitGtid）
    InTx --> InTx: TABLE_MAP / 行事件（集合不变）
```

`commitGtid(String sql)` 的判定（[BinaryLogClient.java:1328](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1328)）：

```java
if ("BEGIN".equals(sql))          { tx = true; }
else if ("COMMIT".equals(sql) || "ROLLBACK".equals(sql)) { commitGtid(); tx = false; }
else if (!tx)                     { commitGtid(); }  // 自动提交，典型是 DDL
```

设计意图：**`gtidSet` 只代表已提交事务**，与服务器 `gtid_executed` 对齐。GTID 事件仅表示事务开始；若立即合入集合，断线重连会从这个事务之后开始，丢掉未完成的事务。

细节：

- `commitGtid()` 执行后**不会清空 `gtid`**（[BinaryLogClient.java:1342](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1342)）。后续无前置 GTID 的提交事件会重复 `add`，依赖 `UUIDSet.add` 的幂等性兜底。
- `ROLLBACK` 也会加入集合。正常回滚事务不写 binlog，这里更多是 XA ROLLBACK 等「确实执行过」的场景；语义是「已执行」而非「已生效」。
- 非 GTID 模式（`gtidSet == null`）时整个方法直接返回。

### 12.2 监听器视角的可见性

由于 `updateGtidSet` 在 `notifyEventListeners` 之前执行：

| 监听器收到的事件 | `getGtidSet()` 是否已包含该事务 |
|---|---|
| `GTID`（新事务开始） | 否（仅 staged） |
| `QUERY BEGIN` / 行事件 / `TABLE_MAP` | 否 |
| `XID` / `QUERY COMMIT` / `QUERY ROLLBACK` | **是**（先 add 再通知） |
| DDL 的 `QUERY` | **是** |
| 下一事务的 `GTID` | 是（上一事务已提交） |

结论：把 `getGtidSet()` 当 checkpoint 持久化时，语义是**至少一次**。若在事务中途崩溃，重启后会从该事务的 GTID 处重新消费，消费端需要幂等。

### 12.3 `GtidSet` 数据结构与算法

MySQL 侧见 `GtidSet`（[GtidSet.java:35](../src/main/java/com/github/shyiko/mysql/binlog/GtidSet.java#L35)）：

```java
private final Map<UUID, UUIDSet> map = new LinkedHashMap<UUID, UUIDSet>();
```

- `UUIDSet` 持有一个**按 start 升序**的闭区间列表 `List<Interval>`；
- 构造文本 set 时（[GtidSet.java:49](../src/main/java/com/github/shyiko/mysql/binlog/GtidSet.java#L49)）：`uuid:1-191:192-199` 会先解析再 `joinAdjacentIntervals` 合并为 `1-199`；单值 `5` 归一化为 `5-5`；
- 运行期 `add`（[GtidSet.java:213](../src/main/java/com/github/shyiko/mysql/binlog/GtidSet.java#L213)）用二分查找定位插入点：

```java
if (interval.start == transactionId + 1) {      // 向前扩展
    interval.start = transactionId;
} else if (interval.end + 1 == transactionId) { // 向后扩展
    interval.end = transactionId;
} else if (interval.start <= transactionId && transactionId <= interval.end) {
    return false;                                // 已存在，幂等
}
...
joinAdjacentIntervals(index);                    // 跨区间合并
```

复杂度：查找 O(log n)，合并只检查相邻区间。因此 `getGtidSet().toString()` 的输出总是**规范化**的（区间有序、相邻合并、UUID 按插入顺序），不保证与输入字符串逐字节相同，但语义等价。

其他方法：

- `isContainedWithin`（[GtidSet.java:132](../src/main/java/com/github/shyiko/mysql/binlog/GtidSet.java#L132)）逐 UUIDSet、逐区间判断包含关系；
- `hashCode` 只对 UUID key 求哈希（[GtidSet.java:152](../src/main/java/com/github/shyiko/mysql/binlog/GtidSet.java#L152)），不同区间同 UUID 会碰撞，但 `equals` 正确；
- 所有写操作和连接请求构造都在 `gtidSetAccessLock` 下；`getGtidSet()` 加锁后转字符串快照。

### 12.4 MariaDB 的并行实现

MariaDB 没有 SID/GNO 区间，而是 `domain_id-server_id-sequence` 三元组。`MariadbGtidSet`（[MariadbGtidSet.java:14](../src/main/java/com/github/shyiko/mysql/binlog/MariadbGtidSet.java#L14)）维护两张表：

| 结构 | 含义 | 用途 |
|---|---|---|
| `positionMap: domainId → MariaGtid` | 每个 domain 的**当前位置**（重复 domain 后者覆盖前者） | `toString()`，即发送给服务器的 `@slave_connect_state` |
| `seenMap: domainId → (serverId → MariaGtid)` | 该 domain 下见过的**所有 server 位置**（多主场景） | `toSeenString()`、`isContainedWithin()` |

- `toString()` 输出 position（当前位点），`toSeenString()` 输出完整 seen 集合，二者不可混用；
- `isContainedWithin` 按 domain+server 比较 sequence：对方缺 domain/server 或 sequence 更小即不包含（[MariadbGtidSet.java:139](../src/main/java/com/github/shyiko/mysql/binlog/MariadbGtidSet.java#L139)）；
- 父类 `GtidSet` 的 UUID 方法全部重写为 `UnsupportedOperationException`，这也是 MariaDB 不能用 `DumpBinaryLogGtidCommand` 的原因。

事件侧：

- `MARIADB_GTID`（162）事件体：`sequence`(8) + `domain_id`(4) + `flags`(1)，全部小端（[MariadbGtidEventDataDeserializer.java:26](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/MariadbGtidEventDataDeserializer.java#L26)）。事件体**没有 server_id**，所以 `updateGtidSet` 用事件头的 `serverId` 补齐（[BinaryLogClient.java:1316](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1316)）。
- `MARIADB_GTID_LIST`（163）：`count(4) + [domain(4) + server(4) + seq(8)] × n`（[MariadbGtidListEventDataDeserializer.java:26](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/MariadbGtidListEventDataDeserializer.java#L26)），对应文件头部的全量位置。
- `ANNOTATE_ROWS`（160）携带原始 SQL，也会进入 `commitGtid(sql)` 的判定。

### 12.5 一个完整示例

初始集合：`3E11FA47-71CA-11E1-9E33-C80AA9429562:1-100`。

| 事件序列 | 处理动作 | 事件后的集合 |
|---|---|---|
| `GTID`（SID 同上，GNO=101，flags=0） | `gtid = MySqlGtid(uuid, 101)` | 1-100 |
| `QUERY "BEGIN"` | `tx = true` | 1-100 |
| `TABLE_MAP` / `WRITE_ROWS` | 无 GTID 变化 | 1-100 |
| `XID` | `commitGtid()`，`tx = false` | **1-101** |
| `GTID`（GNO=102，flags=1） | `gtid = MySqlGtid(uuid, 102)` | 1-101 |
| `QUERY "CREATE TABLE ..."` | `!tx` → 立即 `commitGtid()` | **1-102** |

若在 GNO=101 的 `XID` 之前断线，内存集合仍是 1-100；重连后服务器会从 101 重新发送，体现「至少一次」。

---

## 13. 断线重连与 GTID 续传

`disconnect()` 的注释写得很明确（[BinaryLogClient.java:1455](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1455)）：

> This does not cause binlogFilename/binlogPosition to be cleared out. As the result following `connect()` resumes client from where it left off.

GTID 模式下的闭环：

1. 每个提交事件把 GTID 合入 `gtidSet`；
2. 断线时 `gtidSet`、`binlogFilename`、`binlogPosition` 均保留；
3. 同一实例再次 `connect()`，`binlogFilename` 仍是 `""` → 跳过 `fetchBinlogFilenameAndPosition` → `DumpBinaryLogGtidCommand` 携带累积后的集合；
4. 服务器从第一个缺失事务重新发流。

失败场景：断线期间服务器 purge 了客户端缺失区间 → 服务器报 1236。此时要么补齐数据，要么启用 `gtidSetFallbackToPurged` 接受跳过。这是 GTID 自动定位的固有取舍，连接器本身无法消除。

```mermaid
sequenceDiagram
    autonumber
    participant App as 应用
    participant C as BinaryLogClient
    participant S as MySQL Server
    participant D as EventDeserializer

    App->>C: setGtidSet("uuid:1-100")
    App->>C: connect()
    C->>C: setupGtidSet()
    C->>S: COM_BINLOG_DUMP_GTID(uuid:1-100)
    S-->>C: GTID_LOG_EVENT (GNO=101)
    C->>D: nextEvent()
    D-->>C: GtidEventData
    C->>C: gtid = MySqlGtid (staged)
    S-->>C: QUERY BEGIN / TABLE_MAP / WRITE_ROWS
    S-->>C: XID
    C->>D: nextEvent()
    D-->>C: XidEventData
    C->>C: commitGtid() → uuid:1-101
    C-->>App: EventListener.onEvent(XID)
    Note over App,C: 监听器收到 XID 时 getGtidSet() 已包含 101
```

---

## 14. 离线模式对比：BinaryLogFileReader

`BinaryLogFileReader`（[BinaryLogFileReader.java:35](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L35)）复用同一套 `EventDeserializer`，但**去掉了整个 `BinaryLogClient` 客户端层**：没有网络、没有 GTID 协商、也没有内建的集合维护。两者关系可以概括为：

```mermaid
flowchart LR
    subgraph Online["在线模式"]
        A["BinaryLogClient<br/>鉴权 / GTID 协商 / 心跳 / 重连"] --> P["PacketChannel"]
        P --> ED1["EventDeserializer"]
        A --> GS["GtidSet 自动维护<br/>提交时合入"]
    end
    subgraph Offline["离线模式"]
        B["BinaryLogFileReader<br/>魔数校验 / 文件流"] --> F["File / InputStream"]
        F --> ED2["EventDeserializer"]
        B -. "不维护，调用方自理" .-> GS2["GtidSet（可选）"]
    end
    ED1 --> EV["Event(EventHeaderV4 + EventData)"]
    ED2 --> EV
```

### 14.1 入口与生命周期

构造器先校验 binlog 魔数 `0xfe 'b' 'i' 'n'`（[BinaryLogFileReader.java:37](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L37)、[BinaryLogFileReader.java:63](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L63)），不匹配直接抛 `Not a valid binary log`：

```java
byte[] magicHeader = this.inputStream.read(MAGIC_HEADER.length);
if (!Arrays.equals(magicHeader, MAGIC_HEADER)) {
    throw new IOException("Not a valid binary log");
}
```

`readEvent()` 只是 `eventDeserializer.nextEvent(inputStream)`（[BinaryLogFileReader.java:82](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L82)）：

- 读完返回 `null`，调用方负责 `close()`；
- 事件通过**拉取式** `readEvent()` 返回，没有 `EventListener` / `LifecycleListener`；
- 异常（包括反序列化失败）直接抛给调用方，没有 `onEventDeserializationFailure` 之类的兜底；
- 只能读**单个文件**。多文件需要自己遍历目录、为每个文件新建 reader；它不会像在线模式那样处理 `ROTATE` 并自动切到下一个文件；
- 没有连接、认证、SSL、心跳、keep-alive、断线重连等概念。

### 14.2 GTID 状态：没有「客户端集合」

这是两种模式最本质的差异：

| 维度 | 在线 `BinaryLogClient` | 离线 `BinaryLogFileReader` |
|---|---|---|
| `gtidSet` 字段 | 有，`updateGtidSet` 在提交事件时自动合入 | **不存在** |
| 起始点 | 由传入的 GTID set / file+pos 决定，服务器计算 | 固定从文件第一个事件开始 |
| `getGtidSet()` | 有，返回当前累积集合 | 无 |
| 断点续传 | `disconnect()` 保留状态，重连续传 | 无内建，需自己持久化 |
| `PREVIOUS_GTIDS` | 作为普通事件下发，**不会**合入集合 | 同样是普通事件，但它是离线唯一的「文件前集合」来源 |

离线侧要得到「读到某个位置时已执行的 GTID」，必须自己复刻 12.1 的提交状态机。一个最小示例如下（MySQL，省略异常与 MariaDB 分支）：

```java
GtidSet executed = new GtidSet("");          // MariaDB 场景改用 MariadbGtidSet
MySqlGtid pending = null;
boolean inTx = false;
EventDeserializer deserializer = new EventDeserializer();
try (BinaryLogFileReader reader = new BinaryLogFileReader(file, deserializer)) {
    for (Event event; (event = reader.readEvent()) != null; ) {
        switch (event.getHeader().getEventType()) {
            case PREVIOUS_GTIDS:              // 文件头集合，通常是第一个事件之一
                executed = new GtidSet(
                    ((PreviousGtidSetEventData) event.getData()).getGtidSet());
                break;
            case GTID:
                pending = ((GtidEventData) event.getData()).getMySqlGtid();
                break;
            case QUERY:
                String sql = ((QueryEventData) event.getData()).getSql();
                if ("BEGIN".equals(sql)) { inTx = true; }
                else if ("COMMIT".equals(sql) || "ROLLBACK".equals(sql)) {
                    if (pending != null) executed.addGtid(pending);
                    pending = null; inTx = false;
                } else if (!inTx && pending != null) {   // DDL / 自动提交
                    executed.addGtid(pending); pending = null;
                }
                break;
            case XID:
                if (pending != null) executed.addGtid(pending);
                pending = null; inTx = false;
                break;
            default:
        }
    }
}
```

需要注意：

- `PREVIOUS_GTIDS` 不一定存在（例如某些 MariaDB 文件用 `MARIADB_GTID_LIST`），也可能为空；用它初始化集合前要判空。
- `ANONYMOUS_GTID`（事件号 34）默认没有对应的 DataDeserializer，会落到 `NullEventDataDeserializer`，`getData()` 为 `null`。这类事务没有 GTID，无法纳入 `GtidSet`，离线重建时要单独标记。
- 事件头 `EventHeaderV4#getNextPosition()` 提供了每个事件的结束位点，离线调用方可用它做自己的 checkpoint；在线模式则由 `updateClientBinlogFilenameAndPosition()` 自动维护（[BinaryLogClient.java:1264](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1264)），并且刻意跳过 `TABLE_MAP` 事件以避免重连时表映射未重建。

### 14.3 checksum 与 TRANSACTION_PAYLOAD：获取开关的路径不同

两者最终都依赖 `EventDeserializer` 的同一套逻辑，但「开关从哪来」不同。

**checksum**

- 离线：`EventDeserializer` 的 `checksumLength` 初始为 0（[EventDeserializer.java:44](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L44)），解析文件内的 `FORMAT_DESCRIPTION_EVENT` 时读取 `ChecksumType` 并设置校验和长度（[EventDeserializer.java:315](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L315)）。FDE 自身的校验和也在同一次 `enterBlock` 中被消费掉。整个过程**不需要服务器**，文件自描述。
- 在线：`setupConnection()` 额外执行 `SHOW GLOBAL VARIABLES LIKE 'binlog_checksum'`（[BinaryLogClient.java:1117](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1117)），再发送 `SET @master_binlog_checksum= @@global.binlog_checksum`（[BinaryLogClient.java:1126](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1126)），与服务器完成协议协商后才开始收流。

**TRANSACTION_PAYLOAD**

- 压缩事务的透明解压默认关闭：`EventDeserializer` 字段默认 `false`（[EventDeserializer.java:51](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L51)）。
- 在线：调用 `BinaryLogClient#setTransparentlyDecompressTransactions(true)` 后，`setupConnection()` 会把它传给内部的 `EventDeserializer`（[BinaryLogClient.java:731](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L731)）。
- 离线：直接在 `EventDeserializer` 上调用 `setTransparentlyDecompressTransactions(true)`（[EventDeserializer.java:54](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L54)），再交给 reader。测试 `testNextEventCompressed` 正是这样做的（[BinaryLogFileReaderIntegrationTest.java:52](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L52)）：一个 `TRANSACTION_PAYLOAD` 外壳被展开为 BEGIN / TABLE_MAP / 行变更 / XID 等 8 个顶层事件。
- 无论在线还是离线，展开逻辑都复用 `TransactionPayloadEventBuffer` 的流式实现，差别只在开关从哪里设置。

### 14.4 错误处理对比

- **在线**：单个事件反序列化失败会回调 `LifecycleListener#onEventDeserializationFailure`，跳过当前包继续读流（[BinaryLogClient.java:1170](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1170)）；通信层异常会回调 `onCommunicationFailure` 并断开（[BinaryLogClient.java:1184](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1184)），由调用方决定是否重连。
- **离线**：`readEvent()` 直接把 `IOException` 抛给调用方，是否继续、跳过多少字节完全由调用方决定。`testUnsupportedEventType` 演示了「捕获异常后继续 `readEvent()`」的用法（[BinaryLogFileReaderIntegrationTest.java:100](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L100)）：遇到无法解析的事件（如 Aurora padding）抛错后，下一次读取仍能拿到后续的 `QUERY` 事件——因为 `deserializeEventData` 的 `finally` 已用 `skipToTheEndOfTheBlock()` + `skip(checksumLength)` 把游标推到了事件末尾。

### 14.5 能力对照表

| 能力 | 在线 `BinaryLogClient` | 离线 `BinaryLogFileReader` |
|---|---|---|
| 数据源 | MySQL TCP binlog 流 | 本地文件 / 任意 `InputStream`（支持 gzip） |
| 起始位置 | GTID set 或 file+pos，服务器计算 | 固定从文件头事件开始 |
| 协议 / 鉴权 / TLS | 有 | 无 |
| GTID 集合维护 | 自动（提交时合入） | 无，调用方自行维护 |
| 位点推进 | 自动更新 `binlogFilename` / `binlogPosition` | 调用方用 `EventHeaderV4#getNextPosition()` |
| checksum 感知 | 查询 + `SET @master_binlog_checksum` 协商 | 从文件内 FDE 学习 |
| TRANSACTION_PAYLOAD 解压 | 通过 client setter 传入 deserializer | 直接设置 `EventDeserializer` |
| 反序列化失败 | 生命周期回调，继续读流 | 异常抛给调用方 |
| 多文件 / 旋转 | 处理 `ROTATE`，断线可取新位点 | 单文件，需自己遍历目录 |
| 断点续传 | `disconnect()` 保留状态，重连续传 | 无内建，需持久化位点或集合 |
| 事件消费方式 | `EventListener` 回调 | `readEvent()` 拉取 |
| 典型场景 | CDC、持续复制、实时同步 | 归档分析、离线回放、测试、审计 |

一句话：**离线模式 = 去掉客户端层、只保留事件解码层**。GTID 事件本身照常解析，但「集合怎么初始化、何时合入、断点存哪里」全部从框架职责变成了调用方职责。

---

## 15. TRANSACTION_PAYLOAD 与 GTID 事件处理差异

> 本章为精简版；包络格式、模式对照、错误处理、测试与排查的完整分析见本文第三部分（第 17–28 章）。

MySQL 8.0.20+ 的 `binlog_transaction_compression=ON` 会把事务体事件（`BEGIN`、`TABLE_MAP`、行事件、`XID` 等）压进一个 `TRANSACTION_PAYLOAD`（事件号 40，[EventType.java:209](../src/main/java/com/github/shyiko/mysql/binlog/event/EventType.java#L209)）。**GTID 相关事件不参与压缩**：`GTID_LOG_EVENT` 会作为普通事件单独写在 payload 之前，包内只有事务体；对应地，包内事件不逐条写 checksum，checksum 只写在完整 payload 和未压缩的 GTID 等事件上（见 [MySQL 8.0 Reference Manual §7.4.4.5](https://dev.mysql.com/doc/refman/8.0/en/binary-log-transaction-compression.html)）。因此「GTID 暂存」发生在包络外，「提交点」XID 在包络内——这正是两种开关下行为不同的根源。开关 `transparentlyDecompressTransactions` 在 `BinaryLogClient` 和 `EventDeserializer` 中**默认都是 `false`**。

```mermaid
flowchart TD
    G["GTID_LOG_EVENT<br/>（不压缩，单独下发）"] --> A["TRANSACTION_PAYLOAD(40)<br/>包内：BEGIN / TABLE_MAP / rows / XID"]
    A --> B{"transparentlyDecompressTransactions?"}
    B -->|"false（默认）"| C["TransactionPayloadEventData 包络<br/>payload bytes / InputStream"]
    C --> D["监听器看到 GTID + 包络<br/>XID 不可见 → gtidSet 无法提交"]
    B -->|"true"| E["TransactionPayloadEventBuffer.open<br/>只解析 envelope 头"]
    E --> F["ZstdInputStream 增量解压"]
    F --> H["内部 EventDeserializer"]
    H --> I["inner QUERY / TABLE_MAP / rows / XID"]
    I --> J["restamp eventLength / nextPosition = 外层"]
    J --> K["handleEvent：GTID 已暂存（外层）<br/>XID 触发 commitGtid（内层）"]
    G -. "updateGtidSet 暂存" .-> K
```

### 15.1 默认模式：GTID 可见，但提交点不可见

- `EventDeserializer.nextEvent` 的 `TRANSACTION_PAYLOAD` 分支只有在透明开关打开**且**反序列化器是标准 `TransactionPayloadEventDataDeserializer` 时才走 Buffer（[EventDeserializer.java:262](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L262)）；否则回落到普通 `deserializeEventData`，得到包络数据 `TransactionPayloadEventData`。
- 标准 deserializer 只解析 envelope 头的 TLV（payload size、compression type、uncompressed size，其中压缩类型支持 ZSTD(0) 与 NONE(255)），把压缩载荷读成 `byte[]` 或 `BoundedInputStream`（[TransactionPayloadEventDataDeserializer.java:55](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L55)、[TransactionPayloadEventDataDeserializer.java:107](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L107)）。流式重构后 `uncompressedEvents` 保持为空，内部事件不会主动物化。
- `BinaryLogClient.updateGtidSet` 的 switch 没有 `TRANSACTION_PAYLOAD` 分支（[BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283)），所以包络内的 `XID` / `COMMIT` 不会触发 `commitGtid()`。包络前的 `GTID` 事件仍会被正常暂存（`gtid = ...`），但随后没有可见的提交点，`gtid` 一直悬空。
- 监听器会收到包络外的 `GTID` 事件和 1 个 `TRANSACTION_PAYLOAD` 包络；包络内的 `BEGIN`、行事件和 `XID` 都看不到。
- 后果：`binlog_transaction_compression=ON` + GTID 模式下，`getGtidSet()` 从第一个压缩事务开始就**停止前进**。把它当 checkpoint 持久化，断线重连或换实例续传时服务器会从旧集合重发压缩事务，表现为重复消费甚至「永远追不上」。文件位点仍会正常前进到 envelope 末尾，因此 file/pos 模式不受这个特定问题影响（但仍需自行解压）。
- 要读内部事件，只能自行对 `getPayload()` / `getPayloadInputStream()` 做 ZSTD 解压并用独立 `EventDeserializer` 解析，或显式开启透明解压。

### 15.2 透明模式：内部事件升级为顶层事件

关键是 `EventDeserializer` + `TransactionPayloadEventBuffer`：

1. `open()` 只解析 envelope 头，压缩载荷留在原流上，不物化；`iterator()` 懒创建 `ZstdInputStream`（[TransactionPayloadEventDataDeserializer.java:127](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L127)）。
2. 内部事件由**新建的** `EventDeserializer` 解析（[TransactionPayloadEventDataDeserializer.java:128](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L128)）。它注册标准 deserializer，因此包内的 `QUERY`、`TABLE_MAP`、行事件、`XID` 都得到标准 `EventData`；`GTID` 不在包内，早已作为普通事件通过外层 deserializer 解析。
3. 每个内部事件返回前，Buffer 会把 `eventLength` 和 `nextPosition` 改写为**外层 envelope** 的值（[TransactionPayloadEventBuffer.java:152](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L152)）。timestamp、serverId、flags、eventType 保留内部值。
4. 内部事件以普通 `Event` 交给 `BinaryLogClient.handleEvent`：`GTID` 事件（包络外）先由 `updateGtidSet` 暂存，包络内的 `XID` / `COMMIT` 随后触发 `commitGtid()`，状态机跨包络衔接，`gtidSet` 正常前进。外层 `GTID` 的 `nextPosition` 指向包络起始，包络内 `XID` 被改写为包络末尾；XID 处理结束后位点推进到整个压缩事务之后。
5. `BinaryLogClient.listenForEventPackets` 通过 `hasPendingTransactionPayloadEvent()` 保证一个包里的内部事件全部吐完再读下一个包（[BinaryLogClient.java:1179](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1179)）。
6. 外层 checksum 在 payload 全部 drain 后由 Buffer 统一 skip（[TransactionPayloadEventBuffer.java:137](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L137)）；内层流不包含 FDE，内部 `EventDeserializer` 的 `checksumLength` 保持 0，即内层事件按无 checksum 解析。

两个容易忽略的隔离性差异：

- **只传播 `CompatibilityMode`**：`iterator()` 新建内部 deserializer 时只复制兼容模式（`EventDeserializer.ensureCompatibility` 负责把模式传给 payload deserializer，[EventDeserializer.java:230](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L230)）。外层通过 `setEventDataDeserializer` 注册的自定义反序列化器**不会**作用到内部事件；内部 `TABLE_MAP` 缓存也是内部 deserializer 自己的，不复用外层缓存。
- **坐标系被改写**：内部事件头里的 `nextPosition` 原本相对解压流，改写后统一指向 envelope 末尾。因此无论是 `getBinlogPosition()` 还是 `EventHeaderV4#getNextPosition()`，压缩事务的位点都按「事务边界」推进，而不是解压流内部偏移。

### 15.3 两种模式下的 GTID 行为对照

| 事件 / 行为 | 默认（`transparent=false`） | 透明（`transparent=true`） |
|---|---|---|
| `GTID`（包络外） | 正常暂存 `gtid` | 正常暂存 `gtid` |
| 内部 `QUERY "BEGIN"` | 不可见 | `tx = true` |
| 内部 `XID` / `QUERY COMMIT` | 不可见，`gtid` 悬空 | `commitGtid()`，`gtidSet` 前进 |
| 内部行事件 / `TABLE_MAP` | 不可见 | 正常下发并按标准 deserializer 解析 |
| 监听器看到的事件 | `GTID` + 1 个 `TRANSACTION_PAYLOAD` | `GTID` + 内部事件逐个下发 |
| `getGtidSet()` | 压缩事务不推进 | 与普通事务一致 |
| `nextPosition` | `GTID` 指向包络起始；包络指向末尾 | 内部事件也被改写为包络末尾 |
| 自定义 `EventDataDeserializer` | 只作用于包络外事件（若配置） | **不**作用于包络内事件（仅兼容模式传播） |
| checksum | GTID 等未压缩事件有；包络有 | 同上；包络内无 checksum |
| 内存 | 载荷物化（≤2GB）或 `BoundedInputStream` | 增量解压，峰值 ≈ 解压缓冲 + 1 个事件 |

补充：按 MySQL 的压缩规则，DDL、语句级事务、非事务表事务、含 incident 的事务都不参与压缩，因此不存在「包内 DDL」这种场景。

### 15.4 错误处理：可能产生半成品事务

内部反序列化失败时，Buffer 会 `close()`、丢弃剩余载荷并 skip 外层 checksum，然后抛普通 `IOException`（刻意避免 `EOFException` / `SocketException`，[TransactionPayloadEventBuffer.java:84](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L84)），让客户端走 `onEventDeserializationFailure` 而不是误判为传输故障去重连。

但此前已经下发的内部事件无法撤回，位点也已按 envelope 末尾改写。对于要求事务原子性的消费端，应把 payload 中途失败视为不可恢复（停止并告警），而不是像普通单事件失败那样跳过继续。

### 15.5 离线模式与压缩事务

- `BinaryLogFileReader` 复用同一 `EventDeserializer`：默认拿到包络外的 `GTID` 事件和 1 个 `TRANSACTION_PAYLOAD` 包络；调用 `setTransparentlyDecompressTransactions(true)` 后包络被展开为内部事件（[BinaryLogFileReaderIntegrationTest.java:52](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L52)）。
- reader 本身不维护 `GtidSet`，无论透明与否。透明模式下 `GTID`（包络外）和内部 `XID` 都可见，14.2 的重建代码能正确提交压缩事务；不透明模式下只能看到 `GTID`、看不到 `XID`，重建代码会把 `gtid` 悬空，集合同样会漏掉这些事务。注意每个内部事件的位置都是 envelope 末尾，不能拿它做事务内部的细粒度位点。
- 因此离线重建时，压缩事务能否被正确计入集合，不取决于 GTID 事件（它总在包外），而取决于提交点是否随透明解压一起打开。

### 15.6 实践建议

- MySQL 8.0.20+ + `binlog_transaction_compression=ON` + GTID：连接前调用 `client.setTransparentlyDecompressTransactions(true)`。注意 `setupConnection()` 会用 client 的字段覆盖 `EventDeserializer` 上的同名开关（[BinaryLogClient.java:731](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L731)）：只设置 deserializer 而不设置 client，会在连接时被重置为默认 `false`。
- 不透明模式下，压缩事务的 `GTID` 事件仍会到达并暂存，但 `getGtidSet()` 不会包含它；不要用 `getGtidSet()` 判断消费进度，应以 `XID` / `COMMIT` 事件或业务数据为准。
- checkpoint 只在 `XID` / `COMMIT` 事件后落盘；payload 中途失败时不要继续使用旧 checkpoint。
- MariaDB 没有 `TRANSACTION_PAYLOAD`，其 GTID 链路不受本节影响。

---

## 16. GTID 边界与已知限制

1. **`PREVIOUS_GTIDS` 不参与客户端集合推进**：`updateGtidSet` 没有对应分支，文件头集合只作为事件数据暴露。以文件模式中途接入时，客户端集合从实际消费的事件开始增长。
2. **MySQL 8.3+ 的 GTID tag 未适配**：`GtidSet` 把 `uuid:` 之后每段都当数字区间解析（`Long.parseLong`），`uuid:tag:1-5` 会抛 `NumberFormatException`；`EventType` 也只到 40 + MariaDB 160–163，没有 tagged GTID 事件类型。
3. **MariaDB 格式判别有长度上限**：`\d{1,10}-\d{1,10}-\d{1,20}` 仅用于格式识别，超长数字会被误判为 MySQL set，随后解析失败。正常取值范围不会触发。
4. **`GtidEventData.COMMIT_FLAG = 1` 命名有误导**：它实际对应 MySQL 的 `FL_STANDALONE`（独立事务，无 BEGIN/COMMIT 包裹）。驱动提交判定的是事件类型序列，flags 只透传给使用方。
5. **区间 `end+1` 溢出**：文本区间若真到 `Long.MAX_VALUE`，`end + 1` 会回绕为负数。MySQL GNO 实际远达不到，但自研实现需注意协议用有符号 64 位。
6. **`GtidSet` 假设输入区间有序**：构造器只合并相邻区间、不排序（与 `add` 的二分查找保持一致的前提是列表按 start 升序）。MySQL 的 `gtid_executed` 输出保证有序，手工构造输入时需要自己保证。
7. **空 GTID + 显式文件名组合不可用**：`setupGtidSet()` 被跳过导致 `gtidSet == null`，在 `DumpBinaryLogGtidCommand` 中 NPE（见 10.2）。

---

## 第三部分：TRANSACTION_PAYLOAD 与 GTID

## 17. 结论先行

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

## 18. MySQL 侧的压缩格式规则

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

## 19. 代码路径与关键类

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

## 20. 包络（envelope）解析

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

## 21. 默认模式：GTID 可见，提交点不可见

`transparentlyDecompressTransactions` 在两层都默认 `false`：

- `EventDeserializer` 字段（[EventDeserializer.java:52](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L52)）
- `BinaryLogClient` 字段（[BinaryLogClient.java:151](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L151)）

此时 `EventDeserializer.nextEvent` 的 `TRANSACTION_PAYLOAD` 分支不满足透明条件（[EventDeserializer.java:262](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L262)），回落到普通 `deserializeEventData`，返回一个包络事件。

### 21.1 事件流与监听器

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

### 21.2 后果

- `getGtidSet()` 从第一个压缩事务开始**停止前进**；
- 把它当 checkpoint 持久化，断线重连或换实例续传时，服务器会从旧集合重发压缩事务 → 重复消费，严重时看起来「永远追不上」；
- 文件位点仍会随包络事件正常前进到末尾，所以 file/pos 模式的定位不受这个特定问题影响（但仍需自行解压）；
- 监听器若把「收到 GTID 事件」当作事务开始并持久化 `gtid`，要小心：该 GTID 可能永远不会通过 `commitGtid()` 完成，不能单独作为提交凭证。

### 21.3 手动处理包络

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

## 22. 透明模式：内部事件升级为顶层事件

开启方式见第 28 章。核心实现分三步。

### 22.1 `open`：只解析 envelope 头

`TransactionPayloadEventBuffer#open`（[TransactionPayloadEventBuffer.java:61](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L61)）先 `enterBlock(dataLength - checksumLength)`，再调用 `deserialize(inputStream, false)` 只读头，压缩载荷留在原流上：

```java
TransactionPayloadEventData eventData = deserializeEnvelope(deserializer, inputStream, eventHeader,
    checksumLength);
this.eventHeader = eventHeader;
this.inputStream = inputStream;
this.checksumLength = checksumLength;
this.iterator = deserializer.iterator(eventData);
```

### 22.2 `iterator`：懒解压 + 内部 deserializer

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

### 22.3 `next`：坐标改写与收尾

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

## 23. GTID 状态机跨包络

### 23.1 状态流转

```mermaid
stateDiagram-v2
    [*] --> Idle
    Idle --> Staged: GTID_LOG_EVENT（包外）gtid = MySqlGtid
    Staged --> Staged: TRANSACTION_PAYLOAD 包络（默认模式）无提交点
    Staged --> Commit: 包内 XID（透明模式）commitGtid()
    Staged --> Commit: QUERY BEGIN → XID / COMMIT
    Commit --> Idle: tx=false
```

### 23.2 序列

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

### 23.3 关键差异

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

### 23.4 位点语义

- 包外 `GTID` 事件的 `nextPosition` 指向下一个事件，通常是 `TRANSACTION_PAYLOAD` 的起始；
- 包络事件的 `nextPosition` 指向整个压缩事务之后；
- 包内每个事件被改写为包络的 `nextPosition`，因此消费方看到的位点始终按「事务边界」推进，不会出现解压流内部的偏移；
- `handleEvent` 的顺序是 `updateGtidSet → notifyEventListeners → updateClientBinlogFilenameAndPosition`（[BinaryLogClient.java:1201](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1201)）。位置更新在监听器回调之后执行；包内 `XID` 的 `nextPosition` 已改写为包络末尾，因此 XID 处理结束后位点会推进到整个压缩事务之后。监听器若在 XID 回调中读取 `getBinlogPosition()`，读到的是上一条内部事件处理后的值（通常也已是包络末尾，因为内部事件使用同一坐标）。

---

## 24. 内层反序列化器的隔离性

内部 `EventDeserializer` 是 `new EventDeserializer()`，不是外层实例的克隆。它带来两个重要差异。

### 24.1 只继承 `CompatibilityMode`

`TransactionPayloadEventDataDeserializer` 只保存兼容模式数组（[TransactionPayloadEventDataDeserializer.java:42](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L42)），`iterator()` 通过 `setCompatibilityMode` 传给内部实例。外层 `EventDeserializer#setCompatibilityMode` 会在 `ensureCompatibility` 中把模式同步给已注册的 payload deserializer（[EventDeserializer.java:230](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L230)）。

因此：

- `DATE_AND_TIME_AS_LONG`、`CHAR_AND_BINARY_AS_BYTE_ARRAY` 等兼容模式**会**作用于内部事件；
- 自定义的 `EventDataDeserializer`（例如用户替换了 `QUERY` / `TABLE_MAP` / 行事件 / `XID` 解析器）**不会**作用于内部事件；
- 内部事件使用标准 `EventData`，这保证了 `BinaryLogClient.updateGtidSet` 能直接读取内部 `XID` / `QUERY` 数据；
- 如果监听器依赖自定义反序列化器把数据转换成特殊格式，压缩事务内部的事件会绕过这个转换，产生不一致。

### 24.2 TableMap 缓存独立

内部实例有自己的 `tableMapEventByTableId` LRU 缓存。包内的 `TABLE_MAP` 事件按流顺序填充它，后续行事件在同一内部实例中解析，因此行数据可以正确还原；外层缓存不会因为包内 `TABLE_MAP` 而更新。

流式路径下 `TransactionPayloadEventData.getUncompressedEvents()` 为空，`EventDeserializer#deserializeTransactionPayloadEventData` 里那段「把包内 TABLE_MAP 填入外层缓存」的循环是空操作；它只为自定义的「物化式」payload deserializer 保留。

### 24.3 自定义 TRANSACTION_PAYLOAD deserializer

透明路径要求注册的 deserializer 是标准 `TransactionPayloadEventDataDeserializer` 实例（[EventDeserializer.java:262](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L262)）。如果用户替换了 `EventType.TRANSACTION_PAYLOAD` 的 deserializer，透明解压不会触发，只会走自定义逻辑。想保留透明解压，就不要替换它。

---

## 25. checksum 与内层事件流

- 包外事件（包括 `GTID_LOG_EVENT`）按外层 `FORMAT_DESCRIPTION` 学到的 `checksumLength` 正常裁剪；
- 包内事件**没有**独立 checksum，整个 `TRANSACTION_PAYLOAD` 有一个 checksum；
- 内部 `EventDeserializer` 的 `checksumLength` 初始为 0（[EventDeserializer.java:44](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L44)），包内没有 FDE，所以它始终保持 0，按无 checksum 解析；
- 包络的 checksum 在 payload 全部 drain 后由 `TransactionPayloadEventBuffer#finishBlock` 统一 skip：[TransactionPayloadEventBuffer.java:137](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L137)；
- 如果 payload 解析失败，`finishBlock` 同样会把剩余载荷和外层 checksum 跳掉，保证下一条事件对齐。

这与 MySQL 官方规则一致：压缩时只为完整 payload 和未压缩事件写 checksum，包内事件不逐条写。

---

## 26. 错误处理与事务原子性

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

## 27. 离线模式：BinaryLogFileReader

`BinaryLogFileReader`（[BinaryLogFileReader.java:35](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L35)）复用同一个 `EventDeserializer`，因此两种模式在离线场景同样成立：

| 场景 | 默认 | 透明解压开启 |
|---|---|---|
| 读到的事件 | `GTID` + 1 个 `TRANSACTION_PAYLOAD` | `GTID` + 包内事件逐个返回 |
| 包内 `XID` | 不可见 | 可见 |
| 调用方重建 `GtidSet` | 只能暂存 GTID，无法提交 | 可按第 14.2 节的重建代码正确提交 |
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

## 28. 测试、开启方式与排查

### 28.1 开启透明解压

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

### 28.2 测试证据

| 测试 | 内容 | 位置 |
|---|---|---|
| `TransactionPayloadIntegrationTest` | MySQL 8.0.20+，开启 `--binlog-transaction-compression=ON`，构造约 2GB 未压缩的大事务，验证内部 `WRITE_ROWS` 逐个流式到达并以 `XID` 结束 | [TransactionPayloadIntegrationTest.java:31](../src/test/java/com/github/shyiko/mysql/binlog/TransactionPayloadIntegrationTest.java#L31) |
| 集成测试客户端配置 | `client.setTransparentlyDecompressTransactions(true)` | [AbstractIntegrationTest.java:43](../src/test/java/com/github/shyiko/mysql/binlog/AbstractIntegrationTest.java#L43) |
| `testNextEventCompressed` | 离线读取压缩 binlog，验证 8 个内部事件、无包络、包含行事件与 XID | [BinaryLogFileReaderIntegrationTest.java:52](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L52) |

### 28.3 排查清单

| 现象 | 可能原因 | 处理 |
|---|---|---|
| `getGtidSet()` 在压缩事务后不前进 | `transparentlyDecompressTransactions=false`，包内 `XID` 不可见 | 用 client setter 开启透明解压 |
| 监听器收到 `TRANSACTION_PAYLOAD` 而非普通事件 | 开关未生效，或被 `setupConnection()` 覆盖 | 确认 client 字段为 `true`，或不要在连接前只设置 deserializer |
| 包内事件没有应用自定义反序列化器 | 内部 deserializer 是独立实例，只继承兼容模式 | 不要在包内依赖自定义 `EventDataDeserializer`，或在消费端统一转换 |
| 包内事件 `nextPosition` 都相同 | 坐标被改写为外层包络末尾 | 预期行为；按事务边界做 checkpoint |
| 反序列化失败后事务只消费了一半 | 已下发的内部事件无法撤回 | 视为不可恢复，停止并告警，必要时重建消费位点 |
| 大事务复制中断 | 开启压缩后按单个 packet 发送，超过 `max_allowed_packet` | 调整 packet 上限或拆分事务 |

---

## 第四部分：附录

## 29. 源码阅读顺序

| 顺序 | 文件 | 关注点 |
|---|---|---|
| 1 | [BinaryLogClient.java](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java) | `connect` / `listenForEventPackets` / `handleEvent` / `disconnect` |
| 2 | [PacketChannel.java](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java) | 3+1 分帧、序号、TLS 升级 |
| 3 | [Authenticator.java](../src/main/java/com/github/shyiko/mysql/binlog/network/Authenticator.java) | native / caching_sha2 / 插件切换 / RSA |
| 4 | [EventDeserializer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java) | 事件分派、FDE/checksum、TableMap 缓存、payload 分支 |
| 5 | [EventHeaderV4Deserializer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventHeaderV4Deserializer.java) | 19 字节事件头 |
| 6 | [AbstractRowsEventDataDeserializer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/AbstractRowsEventDataDeserializer.java) | 行事件 bitmap 与列解码 |
| 7 | [BinaryLogFileReader.java](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java) | 离线入口与单文件边界 |
| 8 | 本文第 9–16 章 | GTID 集合、事件、提交状态机 |
| 9 | 本文第 17–28 章 | 压缩事务与 GTID 的交叉行为 |

## 30. 核心源码索引

### 30.1 通用流程

| 主题 | 位置 |
|---|---|
| 在线入口 / 连接主流程 | [BinaryLogClient.java:97](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L97) / [BinaryLogClient.java:627](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L627) |
| 打开 Socket | [BinaryLogClient.java:748](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L748) |
| 接收 greeting / 解析版本 | [BinaryLogClient.java:802](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L802) / [BinaryLogClient.java:722](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L722) |
| TLS 升级 | [BinaryLogClient.java:809](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L809) / [PacketChannel.java:96](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L96) |
| 认证 | [Authenticator.java:56](../src/main/java/com/github/shyiko/mysql/binlog/network/Authenticator.java#L56) |
| Greeting 解析 | [GreetingPacket.java:36](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/GreetingPacket.java#L36) |
| 客户端能力位 | [ClientCapabilities.java:34](../src/main/java/com/github/shyiko/mysql/binlog/network/ClientCapabilities.java#L34) |
| HandshakeResponse41（native） | [AuthenticateSecurityPasswordCommand.java:54](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/AuthenticateSecurityPasswordCommand.java#L54) |
| HandshakeResponse41（caching_sha2） | [AuthenticateSHA2Command.java:58](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/AuthenticateSHA2Command.java#L58) |
| `COM_BINLOG_DUMP` 编码 | [DumpBinaryLogCommand.java:45](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/DumpBinaryLogCommand.java#L45) |
| 复制权限要求 | [README.md:60](../README.md#L60) |
| 起始位置解析 | [BinaryLogClient.java:1077](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1077) / [BinaryLogClient.java:1101](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1101) |
| 会话初始化 | [BinaryLogClient.java:730](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L730) |
| checksum 协商 | [BinaryLogClient.java:1117](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1117) / [BinaryLogClient.java:1126](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1126) |
| 请求 binlog 流 | [BinaryLogClient.java:863](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L863) / [BinaryLogClient.java:871](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L871) / [BinaryLogClient.java:886](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L886) |
| keep-alive | [BinaryLogClient.java:937](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L937) |
| 异步连接 | [BinaryLogClient.java:1013](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1013) |
| 默认 EventDeserializer（每 client 独立） | [BinaryLogClient.java:153](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L153) |
| `setServerId`（多客户端唯一） | [BinaryLogClient.java:282](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L282) |
| 收包循环 | [BinaryLogClient.java:1133](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1133) |
| 大包拼接 | [BinaryLogClient.java:1207](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1207) |
| 事件处理 | [BinaryLogClient.java:1201](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1201) |
| 位点推进 | [BinaryLogClient.java:1264](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1264) |
| GTID 状态机 | [BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283) |
| 监听器分发 | [BinaryLogClient.java:1399](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1399) |
| ensure 关键事件标准解析器 | [BinaryLogClient.java:912](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L912) |
| ensure 调用时机 | [BinaryLogClient.java:705](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L705) |
| `EventDataWrapper.Deserializer` 双解析 | [EventDeserializer.java:481](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L481) |
| `EventDataWrapper.internal` | [EventDeserializer.java:472](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L472) |
| 断开 | [BinaryLogClient.java:1455](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1455) |
| 包读写 / 帧格式 | [PacketChannel.java:66](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L66) / [PacketChannel.java:75](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/PacketChannel.java#L75) |
| 最大包长度 | [Packet.java:24](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/Packet.java#L24) |
| 事件头解析 | [EventHeaderV4Deserializer.java:30](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventHeaderV4Deserializer.java#L30) |
| 事件分派 | [EventDeserializer.java:239](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L239) |
| FDE / checksum | [EventDeserializer.java:287](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L287) |
| TableMap 缓存 | [EventDeserializer.java:348](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L348) |
| 普通事件体边界 | [EventDeserializer.java:369](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L369) |
| 行事件解码 | [AbstractRowsEventDataDeserializer.java:67](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/AbstractRowsEventDataDeserializer.java#L67) |
| `QUERY` 事件解码 | [QueryEventDataDeserializer.java:29](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/QueryEventDataDeserializer.java#L29) |
| `TABLE_MAP` 事件体解码 | [TableMapEventDataDeserializer.java:34](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TableMapEventDataDeserializer.java#L34) |
| `WRITE_ROWS` 行解码 | [WriteRowsEventDataDeserializer.java:46](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/WriteRowsEventDataDeserializer.java#L46) |
| `UPDATE_ROWS` 行解码 | [UpdateRowsEventDataDeserializer.java:47](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/UpdateRowsEventDataDeserializer.java#L47) |
| `DELETE_ROWS` 行解码 | [DeleteRowsEventDataDeserializer.java:46](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/DeleteRowsEventDataDeserializer.java#L46) |
| `ROWS_QUERY` 解码 | [RowsQueryEventDataDeserializer.java:28](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/RowsQueryEventDataDeserializer.java#L28) |
| 离线入口 | [BinaryLogFileReader.java:35](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L35) / [BinaryLogFileReader.java:82](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L82) |
| JMX | [BinaryLogClientMXBean.java:24](../src/main/java/com/github/shyiko/mysql/binlog/jmx/BinaryLogClientMXBean.java#L24) / [BinaryLogClientStatistics.java:29](../src/main/java/com/github/shyiko/mysql/binlog/jmx/BinaryLogClientStatistics.java#L29) |

### 30.2 GTID 专题

| 主题 | 位置 |
|---|---|
| `setGtidSet` / GTID 模式开关 | [BinaryLogClient.java:353](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L353) |
| `setupGtidSet` | [BinaryLogClient.java:1077](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1077) |
| `fetchGtidPurged` | [BinaryLogClient.java:1068](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1068) |
| `requestBinaryLogStreamMysql` | [BinaryLogClient.java:871](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L871) |
| `requestBinaryLogStreamMaria` | [BinaryLogClient.java:886](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L886) |
| `ensureGtidEventDataDeserializer` | [BinaryLogClient.java:929](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L929) |
| `updateGtidSet` | [BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283) |
| `commitGtid(String)` / `commitGtid()` | [BinaryLogClient.java:1328](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1328) / [BinaryLogClient.java:1342](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1342) |
| GTID 事件反序列化 | [GtidEventDataDeserializer.java:46](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/GtidEventDataDeserializer.java#L46) |
| `PREVIOUS_GTIDS` 反序列化 | [PreviousGtidSetDeserializer.java:31](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/PreviousGtidSetDeserializer.java#L31) |
| `GtidSet` 构造 / 区间合并 | [GtidSet.java:49](../src/main/java/com/github/shyiko/mysql/binlog/GtidSet.java#L49) / [GtidSet.java:213](../src/main/java/com/github/shyiko/mysql/binlog/GtidSet.java#L213) |
| `COM_BINLOG_DUMP_GTID` 编码 | [DumpBinaryLogGtidCommand.java:42](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/DumpBinaryLogGtidCommand.java#L42) |
| `MariadbGtidSet` | [MariadbGtidSet.java:14](../src/main/java/com/github/shyiko/mysql/binlog/MariadbGtidSet.java#L14) |
| MariaDB GTID 事件解码 | [MariadbGtidEventDataDeserializer.java:26](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/MariadbGtidEventDataDeserializer.java#L26) |
| MariaDB GTID_LIST 解码 | [MariadbGtidListEventDataDeserializer.java:26](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/MariadbGtidListEventDataDeserializer.java#L26) |

### 30.3 TRANSACTION_PAYLOAD 专题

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
| 兼容模式传播 | [EventDeserializer.java:230](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L230) |
| 在线压缩事务测试 | [TransactionPayloadIntegrationTest.java:31](../src/test/java/com/github/shyiko/mysql/binlog/TransactionPayloadIntegrationTest.java#L31) |
| 离线压缩事务测试 | [BinaryLogFileReaderIntegrationTest.java:52](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L52) |

### 30.4 断点续传

| 主题 | 位置 |
|---|---|
| `getGtidSet` / `setGtidSet` | [BinaryLogClient.java:337](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L337) / [BinaryLogClient.java:353](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L353) |
| `setGtidSetFallbackToPurged` | [BinaryLogClient.java:386](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L386) |
| `getBinlogFilename` / `setBinlogFilename` | [BinaryLogClient.java:291](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L291) / [BinaryLogClient.java:305](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L305) |
| `getBinlogPosition` / `setBinlogPosition` | [BinaryLogClient.java:314](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L314) / [BinaryLogClient.java:322](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L322) |
| `EventHeaderV4.getNextPosition` | [EventHeaderV4.java:72](../src/main/java/com/github/shyiko/mysql/binlog/event/EventHeaderV4.java#L72) |
| `disconnect()` 保留状态 | [BinaryLogClient.java:1455](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1455) |
| keep-alive 自动重连 | [BinaryLogClient.java:937](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L937) |
| `setTransparentlyDecompressTransactions` | [BinaryLogClient.java:560](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L560) |
| `useBinlogFilenamePositionInGtidMode` | [BinaryLogClient.java:403](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L403) |

## 31. 外部参考

- [MySQL 8.0 Reference Manual §7.4.4.5 Binary Log Transaction Compression](https://dev.mysql.com/doc/refman/8.0/en/binary-log-transaction-compression.html)
