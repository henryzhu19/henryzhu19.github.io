---
title: "mysql-binlog-connector-java GTID 解析链路"
date: 2026-12-06T01:05:32+08:00
lastmod: 2026-12-06T01:05:32+08:00
draft: false
categories: ["CDC"]
tags: ["mysql-binlog-connector-java", "MySQL", "GTID", "源码"]
series: ["mysql-binlog-connector-java 源码解析"]
order: 4
ShowToc: false
---
> 代码版本：v0.31.0（commit `64f9a9a`）  
> 记录时间：2026-12-06  
> 说明：文中源码引用均为本仓库文件，行号以当前版本为准；代码块为节选，省略了与主题无关的分支。  
> 相关专题：[TRANSACTION_PAYLOAD 与 GTID 处理](/posts/cdc/mysql-binlog-connector-transaction-payload/)、[项目整体流程](/posts/cdc/mysql-binlog-connector-overall-flow/)。  
> 本文已合并进单文件版 [complete-guide.md](/posts/cdc/mysql-binlog-connector-complete-guide/)，此处保留为专题分册。

## 目录

1. [总览](#1-总览)
2. [客户端侧：GTID set 如何进入连接](#2-客户端侧gtid-set-如何进入连接)
3. [事件解析：GTID_LOG_EVENT 的字节布局](#3-事件解析gtid_log_event-的字节布局)
4. [集合推进：GTID 何时算「已执行」](#4-集合推进gtid-何时算已执行)
5. [断线重连与 GTID 续传](#5-断线重连与-gtid-续传)
6. [离线模式对比：BinaryLogFileReader](#6-离线模式对比binarylogfilereader)
7. [TRANSACTION_PAYLOAD 与 GTID 事件处理差异](#7-transaction_payload-与-gtid-事件处理差异)
8. [边界与已知限制](#8-边界与已知限制)
9. [源码阅读路线](#9-源码阅读路线)
10. [附录：关键位置索引](#10-附录关键位置索引)

---

## 1. 总览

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

## 2. 客户端侧：GTID set 如何进入连接

### 2.1 开关：`setGtidSet`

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

### 2.2 连接时补齐集合：`setupGtidSet`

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

### 2.3 请求包：`COM_BINLOG_DUMP_GTID` 的线格式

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
- 反方向解析 `PREVIOUS_GTIDS` 时也要做对应转换：`end - 1`（见 3.4）。

服务器拿到集合后，会定位「第一个不在集合中的事务」作为发送起点。因此 GTID 模式下重连不需要文件名和位点——**集合本身就是位点**。

### 2.4 MariaDB 的建连方式

MariaDB 分支在 `requestBinaryLogStreamMaria`（[BinaryLogClient.java:886](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L886)）。GTID 模式下发的是文本，而不是二进制：

```sql
SET @mariadb_slave_capability = <n>
SET @slave_connect_state = '<domain-server-seq,...>'
SET @slave_gtid_strict_mode = 0
SET @slave_gtid_ignore_duplicates = 0
-- 然后发送 COM_BINLOG_DUMP（文件 ''、位置 0）
```

`@slave_connect_state` 取的是 `gtidSet.toString()`，即每个 domain 的**当前位置**，不是完整 seen 集合（见 4.3）。

---

## 3. 事件解析：GTID_LOG_EVENT 的字节布局

### 3.1 先切事件体，再去 checksum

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

### 3.2 GTID 事件体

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

### 3.3 版本嗅探策略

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

### 3.4 配套事件：`PREVIOUS_GTIDS_LOG_EVENT`

每个 binlog 文件开头（紧随 FORMAT_DESCRIPTION）有事件号 35 的 `PREVIOUS_GTIDS`，记录「本文件之前已执行过的 GTID 集合」。反序列化见 `PreviousGtidSetDeserializer#deserialize`（[PreviousGtidSetDeserializer.java:31](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/PreviousGtidSetDeserializer.java#L31)）：

```java
int nUuids = inputStream.readInteger(8);
// 每个 SID：16 字节原始 UUID + nIntervals(8)
long start = inputStream.readLong(8);
long end = inputStream.readLong(8);
intervals[j] = start + "-" + (end - 1);   // 右开转闭区间
```

结果是一个文本 GTID set（`PreviousGtidSetEventData`）。注意：`BinaryLogClient#updateGtidSet` 的 switch 中**没有** `PREVIOUS_GTIDS` 分支，它不会自动灌入客户端的 `gtidSet`，只是作为普通事件交给监听器；需要的话要自行处理。

### 3.5 自定义反序列化器不影响位点推进

如果使用者替换了 GTID / QUERY 等事件的反序列化器，客户端仍能推进 GTID set，因为 `ensureGtidEventDataDeserializer()`（[BinaryLogClient.java:929](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L929)）会用 `EventDataWrapper.Deserializer` 把「内部标准解析」和「用户自定义解析」包在一起：

- `updateGtidSet` 取 `EventDataWrapper.internal(...)` 做位点计算；
- `notifyEventListeners` 在通知前换成 `getExternal()`（[BinaryLogClient.java:1399](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1399)），用户只看到自己的自定义数据。

---

## 4. 集合推进：GTID 何时算「已执行」

### 4.1 暂存 + 提交两段式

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

### 4.2 监听器视角的可见性

由于 `updateGtidSet` 在 `notifyEventListeners` 之前执行：

| 监听器收到的事件 | `getGtidSet()` 是否已包含该事务 |
|---|---|
| `GTID`（新事务开始） | 否（仅 staged） |
| `QUERY BEGIN` / 行事件 / `TABLE_MAP` | 否 |
| `XID` / `QUERY COMMIT` / `QUERY ROLLBACK` | **是**（先 add 再通知） |
| DDL 的 `QUERY` | **是** |
| 下一事务的 `GTID` | 是（上一事务已提交） |

结论：把 `getGtidSet()` 当 checkpoint 持久化时，语义是**至少一次**。若在事务中途崩溃，重启后会从该事务的 GTID 处重新消费，消费端需要幂等。

### 4.3 `GtidSet` 数据结构与算法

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

### 4.4 MariaDB 的并行实现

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

### 4.5 一个完整示例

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

## 5. 断线重连与 GTID 续传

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

## 6. 离线模式对比：BinaryLogFileReader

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

### 6.1 入口与生命周期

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

### 6.2 GTID 状态：没有「客户端集合」

这是两种模式最本质的差异：

| 维度 | 在线 `BinaryLogClient` | 离线 `BinaryLogFileReader` |
|---|---|---|
| `gtidSet` 字段 | 有，`updateGtidSet` 在提交事件时自动合入 | **不存在** |
| 起始点 | 由传入的 GTID set / file+pos 决定，服务器计算 | 固定从文件第一个事件开始 |
| `getGtidSet()` | 有，返回当前累积集合 | 无 |
| 断点续传 | `disconnect()` 保留状态，重连续传 | 无内建，需自己持久化 |
| `PREVIOUS_GTIDS` | 作为普通事件下发，**不会**合入集合 | 同样是普通事件，但它是离线唯一的「文件前集合」来源 |

离线侧要得到「读到某个位置时已执行的 GTID」，必须自己复刻 4.1 的提交状态机。一个最小示例如下（MySQL，省略异常与 MariaDB 分支）：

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

### 6.3 checksum 与 TRANSACTION_PAYLOAD：获取开关的路径不同

两者最终都依赖 `EventDeserializer` 的同一套逻辑，但「开关从哪来」不同。

**checksum**

- 离线：`EventDeserializer` 的 `checksumLength` 初始为 0（[EventDeserializer.java:44](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L44)），解析文件内的 `FORMAT_DESCRIPTION_EVENT` 时读取 `ChecksumType` 并设置校验和长度（[EventDeserializer.java:315](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L315)）。FDE 自身的校验和也在同一次 `enterBlock` 中被消费掉。整个过程**不需要服务器**，文件自描述。
- 在线：`setupConnection()` 额外执行 `SHOW GLOBAL VARIABLES LIKE 'binlog_checksum'`（[BinaryLogClient.java:1117](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1117)），再发送 `SET @master_binlog_checksum= @@global.binlog_checksum`（[BinaryLogClient.java:1126](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1126)），与服务器完成协议协商后才开始收流。

**TRANSACTION_PAYLOAD**

- 压缩事务的透明解压默认关闭：`EventDeserializer` 字段默认 `false`（[EventDeserializer.java:51](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L51)）。
- 在线：调用 `BinaryLogClient#setTransparentlyDecompressTransactions(true)` 后，`setupConnection()` 会把它传给内部的 `EventDeserializer`（[BinaryLogClient.java:731](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L731)）。
- 离线：直接在 `EventDeserializer` 上调用 `setTransparentlyDecompressTransactions(true)`（[EventDeserializer.java:54](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L54)），再交给 reader。测试 `testNextEventCompressed` 正是这样做的（[BinaryLogFileReaderIntegrationTest.java:52](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L52)）：一个 `TRANSACTION_PAYLOAD` 外壳被展开为 BEGIN / TABLE_MAP / 行变更 / XID 等 8 个顶层事件。
- 无论在线还是离线，展开逻辑都复用 `TransactionPayloadEventBuffer` 的流式实现，差别只在开关从哪里设置。

### 6.4 错误处理对比

- **在线**：单个事件反序列化失败会回调 `LifecycleListener#onEventDeserializationFailure`，跳过当前包继续读流（[BinaryLogClient.java:1170](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1170)）；通信层异常会回调 `onCommunicationFailure` 并断开（[BinaryLogClient.java:1184](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1184)），由调用方决定是否重连。
- **离线**：`readEvent()` 直接把 `IOException` 抛给调用方，是否继续、跳过多少字节完全由调用方决定。`testUnsupportedEventType` 演示了「捕获异常后继续 `readEvent()`」的用法（[BinaryLogFileReaderIntegrationTest.java:100](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L100)）：遇到无法解析的事件（如 Aurora padding）抛错后，下一次读取仍能拿到后续的 `QUERY` 事件——因为 `deserializeEventData` 的 `finally` 已用 `skipToTheEndOfTheBlock()` + `skip(checksumLength)` 把游标推到了事件末尾。

### 6.5 能力对照表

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

## 7. TRANSACTION_PAYLOAD 与 GTID 事件处理差异

> 本章为精简版；包络格式、模式对照、错误处理、测试与排查的完整分析见独立文档 [TRANSACTION_PAYLOAD 与 GTID 处理](/posts/cdc/mysql-binlog-connector-transaction-payload/)。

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

### 7.1 默认模式：GTID 可见，但提交点不可见

- `EventDeserializer.nextEvent` 的 `TRANSACTION_PAYLOAD` 分支只有在透明开关打开**且**反序列化器是标准 `TransactionPayloadEventDataDeserializer` 时才走 Buffer（[EventDeserializer.java:262](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L262)）；否则回落到普通 `deserializeEventData`，得到包络数据 `TransactionPayloadEventData`。
- 标准 deserializer 只解析 envelope 头的 TLV（payload size、compression type、uncompressed size，其中压缩类型支持 ZSTD(0) 与 NONE(255)），把压缩载荷读成 `byte[]` 或 `BoundedInputStream`（[TransactionPayloadEventDataDeserializer.java:55](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L55)、[TransactionPayloadEventDataDeserializer.java:107](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L107)）。流式重构后 `uncompressedEvents` 保持为空，内部事件不会主动物化。
- `BinaryLogClient.updateGtidSet` 的 switch 没有 `TRANSACTION_PAYLOAD` 分支（[BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283)），所以包络内的 `XID` / `COMMIT` 不会触发 `commitGtid()`。包络前的 `GTID` 事件仍会被正常暂存（`gtid = ...`），但随后没有可见的提交点，`gtid` 一直悬空。
- 监听器会收到包络外的 `GTID` 事件和 1 个 `TRANSACTION_PAYLOAD` 包络；包络内的 `BEGIN`、行事件和 `XID` 都看不到。
- 后果：`binlog_transaction_compression=ON` + GTID 模式下，`getGtidSet()` 从第一个压缩事务开始就**停止前进**。把它当 checkpoint 持久化，断线重连或换实例续传时服务器会从旧集合重发压缩事务，表现为重复消费甚至「永远追不上」。文件位点仍会正常前进到 envelope 末尾，因此 file/pos 模式不受这个特定问题影响（但仍需自行解压）。
- 要读内部事件，只能自行对 `getPayload()` / `getPayloadInputStream()` 做 ZSTD 解压并用独立 `EventDeserializer` 解析，或显式开启透明解压。

### 7.2 透明模式：内部事件升级为顶层事件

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

### 7.3 两种模式下的 GTID 行为对照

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

### 7.4 错误处理：可能产生半成品事务

内部反序列化失败时，Buffer 会 `close()`、丢弃剩余载荷并 skip 外层 checksum，然后抛普通 `IOException`（刻意避免 `EOFException` / `SocketException`，[TransactionPayloadEventBuffer.java:84](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L84)），让客户端走 `onEventDeserializationFailure` 而不是误判为传输故障去重连。

但此前已经下发的内部事件无法撤回，位点也已按 envelope 末尾改写。对于要求事务原子性的消费端，应把 payload 中途失败视为不可恢复（停止并告警），而不是像普通单事件失败那样跳过继续。

### 7.5 离线模式与压缩事务

- `BinaryLogFileReader` 复用同一 `EventDeserializer`：默认拿到包络外的 `GTID` 事件和 1 个 `TRANSACTION_PAYLOAD` 包络；调用 `setTransparentlyDecompressTransactions(true)` 后包络被展开为内部事件（[BinaryLogFileReaderIntegrationTest.java:52](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L52)）。
- reader 本身不维护 `GtidSet`，无论透明与否。透明模式下 `GTID`（包络外）和内部 `XID` 都可见，6.2 的重建代码能正确提交压缩事务；不透明模式下只能看到 `GTID`、看不到 `XID`，重建代码会把 `gtid` 悬空，集合同样会漏掉这些事务。注意每个内部事件的位置都是 envelope 末尾，不能拿它做事务内部的细粒度位点。
- 因此离线重建时，压缩事务能否被正确计入集合，不取决于 GTID 事件（它总在包外），而取决于提交点是否随透明解压一起打开。

### 7.6 实践建议

- MySQL 8.0.20+ + `binlog_transaction_compression=ON` + GTID：连接前调用 `client.setTransparentlyDecompressTransactions(true)`。注意 `setupConnection()` 会用 client 的字段覆盖 `EventDeserializer` 上的同名开关（[BinaryLogClient.java:731](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L731)）：只设置 deserializer 而不设置 client，会在连接时被重置为默认 `false`。
- 不透明模式下，压缩事务的 `GTID` 事件仍会到达并暂存，但 `getGtidSet()` 不会包含它；不要用 `getGtidSet()` 判断消费进度，应以 `XID` / `COMMIT` 事件或业务数据为准。
- checkpoint 只在 `XID` / `COMMIT` 事件后落盘；payload 中途失败时不要继续使用旧 checkpoint。
- MariaDB 没有 `TRANSACTION_PAYLOAD`，其 GTID 链路不受本节影响。

---

## 8. 边界与已知限制

1. **`PREVIOUS_GTIDS` 不参与客户端集合推进**：`updateGtidSet` 没有对应分支，文件头集合只作为事件数据暴露。以文件模式中途接入时，客户端集合从实际消费的事件开始增长。
2. **MySQL 8.3+ 的 GTID tag 未适配**：`GtidSet` 把 `uuid:` 之后每段都当数字区间解析（`Long.parseLong`），`uuid:tag:1-5` 会抛 `NumberFormatException`；`EventType` 也只到 40 + MariaDB 160–163，没有 tagged GTID 事件类型。
3. **MariaDB 格式判别有长度上限**：`\d{1,10}-\d{1,10}-\d{1,20}` 仅用于格式识别，超长数字会被误判为 MySQL set，随后解析失败。正常取值范围不会触发。
4. **`GtidEventData.COMMIT_FLAG = 1` 命名有误导**：它实际对应 MySQL 的 `FL_STANDALONE`（独立事务，无 BEGIN/COMMIT 包裹）。驱动提交判定的是事件类型序列，flags 只透传给使用方。
5. **区间 `end+1` 溢出**：文本区间若真到 `Long.MAX_VALUE`，`end + 1` 会回绕为负数。MySQL GNO 实际远达不到，但自研实现需注意协议用有符号 64 位。
6. **`GtidSet` 假设输入区间有序**：构造器只合并相邻区间、不排序（与 `add` 的二分查找保持一致的前提是列表按 start 升序）。MySQL 的 `gtid_executed` 输出保证有序，手工构造输入时需要自己保证。
7. **空 GTID + 显式文件名组合不可用**：`setupGtidSet()` 被跳过导致 `gtidSet == null`，在 `DumpBinaryLogGtidCommand` 中 NPE（见 2.2）。

---

## 9. 源码阅读路线

| 顺序 | 文件 | 关注点 |
|---|---|---|
| 1 | [GtidSet.java](../src/main/java/com/github/shyiko/mysql/binlog/GtidSet.java) | 集合模型、区间合并、二分查找 |
| 2 | [GtidEventDataDeserializer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/GtidEventDataDeserializer.java) | 字节布局与版本嗅探 |
| 3 | [PreviousGtidSetDeserializer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/PreviousGtidSetDeserializer.java) | 右开区间与文件头集合 |
| 4 | [BinaryLogClient.java](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java) | `setGtidSet` / `setupGtidSet` / `updateGtidSet` / `commitGtid` |
| 5 | [DumpBinaryLogGtidCommand.java](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/DumpBinaryLogGtidCommand.java) | 线格式编码 |
| 6 | [MariadbGtidSet.java](../src/main/java/com/github/shyiko/mysql/binlog/MariadbGtidSet.java) + [MariadbGtidEventDataDeserializer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/MariadbGtidEventDataDeserializer.java) | MariaDB 另一套语义 |
| 7 | [BinaryLogFileReader.java](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java) | 离线入口、单文件边界、与在线模式的职责差异 |
| 8 | [TransactionPayloadEventDataDeserializer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java) + [TransactionPayloadEventBuffer.java](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java) | 压缩事务包络、内部事件流式解压、位置改写与内部提交点处理 |

一句话总结：**MySQL GTID 链路 = 集合建连（右开区间、小端）+ 事件解码（SID 大端、GNO 小端）+ 提交事件驱动集合合并**；MariaDB 则是 domain-server-seq 文本位置 + 会话变量协商，两者共用提交状态机但不共用数据结构；离线模式复用事件解码层，但把集合维护与断点管理交给调用方；压缩事务的 GTID 事件在包络外单独下发，只有透明解压开启后包内 XID 才能完成集合提交。

---

## 10. 附录：关键位置索引

| 主题 | 位置 |
|---|---|
| `setGtidSet` / GTID 模式开关 | [BinaryLogClient.java:353](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L353) |
| `connect()` 主流程 | [BinaryLogClient.java:627](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L627) |
| `setupGtidSet` | [BinaryLogClient.java:1077](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1077) |
| `fetchGtidPurged` | [BinaryLogClient.java:1068](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1068) |
| `requestBinaryLogStreamMysql` | [BinaryLogClient.java:871](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L871) |
| `requestBinaryLogStreamMaria` | [BinaryLogClient.java:886](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L886) |
| `ensureGtidEventDataDeserializer` | [BinaryLogClient.java:929](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L929) |
| `handleEvent` | [BinaryLogClient.java:1201](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1201) |
| `updateGtidSet` | [BinaryLogClient.java:1283](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1283) |
| `commitGtid(String)` / `commitGtid()` | [BinaryLogClient.java:1328](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1328) / [BinaryLogClient.java:1342](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1342) |
| `disconnect()` | [BinaryLogClient.java:1455](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L1455) |
| GTID 事件反序列化 | [GtidEventDataDeserializer.java:46](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/GtidEventDataDeserializer.java#L46) |
| `PREVIOUS_GTIDS` 反序列化 | [PreviousGtidSetDeserializer.java:31](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/PreviousGtidSetDeserializer.java#L31) |
| 事件体切分 / checksum | [EventDeserializer.java:369](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L369) |
| FDE 解析并学习 checksum 长度 | [EventDeserializer.java:315](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L315) |
| TRANSACTION_PAYLOAD 透明解压开关 | [EventDeserializer.java:54](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L54) |
| 在线 setupConnection（checksum 协商 / 解压开关） | [BinaryLogClient.java:730](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L730) |
| TRANSACTION_PAYLOAD 默认开关（false） | [BinaryLogClient.java:151](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogClient.java#L151) / [EventDeserializer.java:52](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/EventDeserializer.java#L52) |
| Payload envelope 解析 | [TransactionPayloadEventDataDeserializer.java:55](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L55) |
| Payload 内部事件迭代器 | [TransactionPayloadEventDataDeserializer.java:127](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L127) / [TransactionPayloadEventDataDeserializer.java:245](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventDataDeserializer.java#L245) |
| Payload Buffer / 内部事件坐标改写 | [TransactionPayloadEventBuffer.java:61](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L61) / [TransactionPayloadEventBuffer.java:152](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L152) |
| Payload 中途失败处理 | [TransactionPayloadEventBuffer.java:84](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/TransactionPayloadEventBuffer.java#L84) |
| 压缩事务集成测试 | [TransactionPayloadIntegrationTest.java:31](../src/test/java/com/github/shyiko/mysql/binlog/TransactionPayloadIntegrationTest.java#L31) |
| 集成测试客户端开启透明解压 | [AbstractIntegrationTest.java:43](../src/test/java/com/github/shyiko/mysql/binlog/AbstractIntegrationTest.java#L43) |
| 离线读文件入口 / 魔数校验 | [BinaryLogFileReader.java:35](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L35) / [BinaryLogFileReader.java:37](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L37) |
| 离线 `readEvent()` | [BinaryLogFileReader.java:82](../src/main/java/com/github/shyiko/mysql/binlog/BinaryLogFileReader.java#L82) |
| 离线压缩事务测试 | [BinaryLogFileReaderIntegrationTest.java:52](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L52) |
| 离线未知事件后继续读取测试 | [BinaryLogFileReaderIntegrationTest.java:100](../src/test/java/com/github/shyiko/mysql/binlog/BinaryLogFileReaderIntegrationTest.java#L100) |
| `GtidSet` 构造 / 区间合并 | [GtidSet.java:49](../src/main/java/com/github/shyiko/mysql/binlog/GtidSet.java#L49) / [GtidSet.java:213](../src/main/java/com/github/shyiko/mysql/binlog/GtidSet.java#L213) |
| `COM_BINLOG_DUMP_GTID` 编码 | [DumpBinaryLogGtidCommand.java:42](../src/main/java/com/github/shyiko/mysql/binlog/network/protocol/command/DumpBinaryLogGtidCommand.java#L42) |
| `MariadbGtidSet` | [MariadbGtidSet.java:14](../src/main/java/com/github/shyiko/mysql/binlog/MariadbGtidSet.java#L14) |
| MariaDB GTID 事件解码 | [MariadbGtidEventDataDeserializer.java:26](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/MariadbGtidEventDataDeserializer.java#L26) |
| MariaDB GTID_LIST 解码 | [MariadbGtidListEventDataDeserializer.java:26](../src/main/java/com/github/shyiko/mysql/binlog/event/deserialization/MariadbGtidListEventDataDeserializer.java#L26) |

> 外部依据：[MySQL 8.0 Reference Manual §7.4.4.5 Binary Log Transaction Compression](https://dev.mysql.com/doc/refman/8.0/en/binary-log-transaction-compression.html)——GTID 相关事件不参与压缩、包内事件不写独立 checksum、DDL / 语句级 / 非事务事务不压缩。
