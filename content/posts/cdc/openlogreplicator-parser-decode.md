---
title: "OpenLogReplicator 源码解析：项目结构、Parser OpCode 分派与 DML 解码"
date: 2026-12-06T19:51:09+08:00
lastmod: 2026-12-06T19:51:09+08:00
draft: false
categories: ["CDC"]
tags: ["OpenLogReplicator", "Oracle", "CDC", "源码"]
order: 1
ShowToc: false
---
> 适用版本：master（v2.0.0，devel）
> 整理日期：2026-12-06
> 说明：本文所有字段偏移、分派逻辑、行号均来自当前仓库源码；第 3、4 章的字节值为讲解构造的示例（NUMBER 编码按 Oracle 规则真实计算），可用 `dump-redo-log` 对照真实 dump。

## 目录

- [1. 项目结构与运行架构](#1-项目结构与运行架构)
- [2. Parser OpCode 分派机制](#2-parser-opcode-分派机制)
- [3. UPDATE 逐字段解码](#3-update-逐字段解码0501--0b05)
- [4. INSERT 逐字段解码](#4-insert-逐字段解码0501--0b02)
- [5. Oracle 版本差异](#5-oracle-版本差异)
- [6. 多租户（CDB/PDB）处理](#6-多租户cdbpdb处理)
- [7. 附录](#7-附录)

---

## 1. 项目结构与运行架构

### 1.1 项目定位

OpenLogReplicator 是一个 C++17 编写的 Oracle 数据库 **CDC（变更数据捕获）** 工具：

- 不查询业务表，直接解析 Oracle **redo log 二进制文件**（在线/归档）；
- 将事务以 JSON（含 Debezium 格式）或 Protobuf 输出到 Kafka、文件、网络流（TCP/ZeroMQ）或 discard；
- 项目版本 2.0.0，README 标注 1.9 为稳定线、2.0 为 devel。

### 1.2 顶层目录

```
OpenLogReplicator/
├── CMakeLists.txt            # 顶层构建：版本 2.0.0、编译选项、依赖探测
├── config.h.in               # 生成的编译期常量（版本/构建时间）
├── src/                      # 全部 C++ 源码，211 个文件（135 .h + 75 .cpp）
├── proto/OraProtoBuf.proto   # Protobuf 消息定义，兼容 Debezium Oracle 连接器
├── scripts/                  # JSON 配置示例（kafka/file/network/batch/...）+ 授权 SQL
├── documentation/            # AsciiDoc 文档：用户手册、JSON 配置参考、metrics、日志消息
├── .github/                  # Issue 模板
└── CHANGELOG / README.md / LICENSE（AGPL-3.0）/ SPONSORS.md
```

### 1.3 src 模块分层

```
入口层    main.cpp ──► OpenLogReplicator.cpp（配置解析 + 组件装配 + 生命周期）
                        │
调度层    replicator/   Replicator（线程，调度中心，Replicator.h:48）
                        ├─ ReplicatorOnline   OCI 连库：在线 redo、归档列表、数据字典
                        ├─ ReplicatorBatch    离线批量 redo 文件
                        └─ DatabaseConnection / Environment / Statement：OCI 封装
                        │
读取层    reader/       Reader（线程基类，Reader.h:34）+ ReaderFilesystem
                        按块读 redo 文件、块头/CRC 校验、双缓冲、休眠等待文件变为 current
                        │
解析层    parser/       Parser + 24 个 OpCode 处理器 + Transaction / TransactionBuffer
                        解析 redo record → 重建事务 → 按提交 SCN 排序
                        │
输出层    builder/      Builder + BuilderJson / BuilderProtobuf + SystemTransaction
          writer/       Writer（线程）+ File / Kafka / Stream / Discard
          stream/       StreamNetwork / StreamZeroMQ
                        │
支撑层    metadata/     Metadata、Schema、Checkpoint（线程）、Serializer(Json)、RedoLog
          state/        State + StateDisk（状态文件持久化）
          common/       Ctx、MemoryManager、DbTable/DbColumn、LOB、types(Scn/Xid/RowId/...)、
                        expression（表过滤）、metrics；common/table 为 SYS.* 数据字典表结构
          locales/      20+ 种 Oracle 字符集转换器
```

### 1.4 运行时数据流

```
配置 OpenLogReplicator.json
  └─ OpenLogReplicator::run() 装配
       ├─ source → Metadata + MemoryManager + TransactionBuffer
       │           + Checkpoint + Replicator + Builder
       └─ target → Writer，按 alias 绑定 source
                   （File/Kafka/Stream/Discard，运行时按类型创建）

Reader 线程 ─redo块→ Parser ─事务数据块→ TransactionBuffer
        ─commit 后按 SCN 排序→ Builder ─JSON/Protobuf→ Writer 线程 ─→ Kafka/文件/网络
```

组件装配点（`src/OpenLogReplicator.cpp`）：Locales `:146`，Metadata `:609`，StateDisk `:621`，Checkpoint `:627`，MemoryManager `:632`，TransactionBuffer `:638`，BuilderJson `:873`，ReplicatorOnline `:952` / Replicator `:961` / ReplicatorBatch `:967`，Writer `:1159-1207`。

### 1.5 线程模型

| 线程 | 职责 |
|---|---|
| main | 解析配置、装配组件、启动各线程、信号处理 |
| reader × N | 每个 redo 文件一个读取线程，大多休眠至文件成为 current |
| parser | 全局唯一（运行在 Replicator 线程内），唯一 CPU 密集处 |
| checkpoint | 周期性写 checkpoint 状态 |
| writer × N | I/O 密集，消费 Builder 队列 |

### 1.6 构建系统

- CMake ≥ 3.16，C++17；每个模块编译为 OBJECT library（`src/CMakeLists.txt:132`），主目标 `OpenLogReplicator`；启用 Protobuf 时额外构建 `StreamClient`。
- 可选依赖开关：`WITH_RAPIDJSON`（必需）、`WITH_OCI`、`WITH_PROTOBUF`、`WITH_RDKAFKA`、`WITH_ZEROMQ`、`WITH_PROMETHEUS`、`WITH_STATIC`、`CPU_ARCH`、`THREAD_INFO`，通过 `LINK_LIBRARY_*` 宏控制条件编译。
- 产物：`OpenLogReplicator` 主程序；启用 Protobuf 时额外生成 `StreamClient`（网络流消费端）。

### 1.7 配置与文档

- 配置示例：`scripts/OpenLogReplicator-example*.json`，schema 版本 `2.0.0`。
- 配置参考：`documentation/json/` 下 11 篇（source/reader/format/filter/table/target/writer/memory/metrics/state）。
- 协议定义：`proto/OraProtoBuf.proto`，预生成代码位于 `src/common/OraProtoBuf.pb.cpp`。

---

## 2. Parser OpCode 分派机制

### 2.1 一句话概括

分派分三层：

1. **2 字节 redo opCode**（如 `0x05.01`）→ `OpCodeXXXX::processXXXX` 处理器；
2. `0x0501` 内部再按 **`opc` 子码**分派（0x0A16 / 0x0B01 / 0x1A01 / 0x0E08）；
3. 行变更记录再按 **KDO `op`**（IRP/DRP/URP…）选择行数据布局解析器。

解析结果按"undo + redo 向量配对"规则写入 `TransactionBuffer`，提交时再按 **op pair key** 分派给 Builder 输出。

### 2.2 调用链

```mermaid
flowchart TD
    A["Replicator::processArchivedRedoLogs / processOnlineRedoLogs"] --> B["Parser::parse()"]
    B --> C["从 Reader 环形缓冲逐块扫描<br/>跨块拼接完整 redo record"]
    C --> D["LwnMember 最小堆<br/>按 scn/subScn/block/offset 排序"]
    D --> E["analyzeLwn(member)<br/>解析记录头 + 字段长度表"]
    E --> F{"switch(opCode)"}
    F -->|"0x0501/0502/0504/..."| G["OpCode0501/0502/... 处理器"]
    F -->|"0x0Axx/0x0Bxx/0x13xx/0x18xx/0x1Axx"| H["对应 OpCode 处理器"]
    F -->|"未知/加密表空间"| I["OpCode::process<br/>仅 dump，不解析"]
    G --> J["appendToTransaction*<br/>向量配对"]
    H --> J
    J --> K["TransactionBuffer<br/>op key = (op1<<16)|op2"]
    K --> L["COMMIT 时 Transaction::flush<br/>switch(op key)"]
    L --> M["Builder::processBegin/processDml/processDdl/processCommit"]
```

`parse()` 由 Replicator 线程直接调用（`src/replicator/Replicator.cpp:779`、`:886`），调度入口在 `src/parser/Parser.cpp:1264`。

### 2.3 LWN 组装与排序

- 一个 **LWN（Log Write Unit，多块）** 内的 redo record 先全部收集进 `LwnMember` 最小堆，排序键：`scn → subScn → block → pageOffset`（`src/parser/Parser.h:46`）。
- 堆插入见 `src/parser/Parser.cpp:1427`；LWN 结束时按序弹出、逐条 `analyzeLwn`（`:1462-1511`），随后触发 checkpoint（`:1516-1526`）。
- 这样可解决 RAC 多实例、事务交织导致的物理顺序与 SCN 顺序不一致问题。

### 2.4 redo record 头与字段表

`analyzeLwn` 先解析 record 头，再逐 vector 解析（`src/parser/Parser.cpp:213-308`）：

```cpp
// Parser.cpp:255 —— 2 字节 opcode，高字节.低字节
redoLogRecord[vectorCur].opCode = (static_cast<typeOp1>(data[offset + 0]) << 8) | data[offset + 1];
// Parser.cpp:273 —— 字段数
redoLogRecord[vectorCur].fieldCnt = (ctx->read16(...fieldSizesDelta...) - 2) / 2;
// Parser.cpp:274-285 —— 字段数据起点 + 遍历长度表累加总长
redoLogRecord[vectorCur].fieldPos = fieldOffset + ((ctx->read16(...) + 2) & 0xFFFC);
for (typeField i = 1; i <= fieldCnt; ++i)
    size += (ctx->read16(fieldList + (i * 2)) + 3) & 0xFFFC;
```

vector 头布局（12.1+ 版本）：

| vector 内偏移 | 大小 | 字段 |
|---|---|---|
| 0 | 2 | **opCode**（如 `05 01` / `0B 05`） |
| 2 | 2 | cls |
| 4 | 4 | afn |
| 8 | 4 | dba |
| 12 | 6/8 | scnRecord |
| 20 | 1 | seq |
| 21 | 1 | typ（bit7 = 加密表空间） |
| 24 | 2 | conId（12.1+） |
| 28 | 2 | flgRecord（12.1+） |
| 32 / 24 | - | 字段长度表起始（12.1+ / 更早） |

任何越界立即抛 `RedoLogException(50005/50006/50046/50061)`，异常消息带 `fileOffset` 精确定位。

### 2.5 第一层分派：`switch(opCode)`

`src/parser/Parser.cpp:310-313`：

```cpp
if (unlikely(redoLogRecord[vectorCur].encryptedTablespace))
    OpCode::process(ctx, &redoLogRecord[vectorCur]);   // 加密表空间：只 dump
else
    switch (redoLogRecord[vectorCur].opCode) {
        case 0x0501: OpCode0501::process0501(ctx, &redoLogRecord[vectorCur]); break;
        case 0x0502: OpCode0502::process0502(ctx, &redoLogRecord[vectorCur]); break;
        ...
        default:     OpCode::process(ctx, &redoLogRecord[vectorCur]); break;
    }
```

加密标志在记录头解析时被剥掉并置 `encryptedTablespace=true`（`:230-233`），数据无法解码，直接跳过。

全部 24 个处理器（均为 header-only 静态类，共享基类 `OpCode.h` 中的解析工具）：

| opCode | 处理器 | 语义 |
|---|---|---|
| `0x0501` | OpCode0501 | Undo 记录（DML 前像/rowid 来源），内部再分派 |
| `0x0502` | OpCode0502 | 事务开始（ktudh + pdb） |
| `0x0504` | OpCode0504 | 提交/回滚（ktucm，`FLG_ROLLBACK_OP0504` 区分） |
| `0x0506` | OpCode0506 | 部分回滚（ktuxvoff） |
| `0x050B` | OpCode050B | 回滚记录（ktub，19c 前后格式不同） |
| `0x0513/0x0514` | OpCode0513/0514 | 会话信息 → 事务属性（user/client info 等） |
| `0x0A02/0A08/0A12` | OpCode0A02/0A08/0A12 | 索引 REDO：插入叶行 / 初始化头 / 更新行键值 |
| `0x0B02` | OpCode0B02 | 数据块插入行片（IRP） |
| `0x0B03` | OpCode0B03 | 删除行片（DRP） |
| `0x0B04` | OpCode0B04 | 锁定行片（LKR） |
| `0x0B05` | OpCode0B05 | 更新行片（URP） |
| `0x0B06` | OpCode0B06 | 覆盖行片（ORP） |
| `0x0B08` | OpCode0B08 | 修改行迁移地址（CFA） |
| `0x0B0B/0B0C` | OpCode0B0B/0B0C | 批量插入 / 批量删除（QMI/QMD） |
| `0x0B10` | OpCode0B10 | 更新补充日志 |
| `0x0B16` | OpCode0B16 | LogMiner 支持（KDOCMP） |
| `0x1301` | OpCode1301 | LOB（Direct Loader block redo） |
| `0x1A02` | OpCode1A02 | 12c+ LOB 索引与 LOB redo |
| `0x1A06` | OpCode1A06 | LOB（KDLI 格式） |
| `0x1801` | OpCode1801 | DDL |
| default | OpCode::process | 只按版本格式 dump，不解析（`OpCode.h:2279`） |

### 2.6 处理器通用模式

每个处理器都是同一套路（以 `0x0B05` 为例，`src/parser/OpCode0B05.h:29`）：

```cpp
static void process0B05(const Ctx* ctx, RedoLogRecord* redoLogRecord) {
    process(ctx, redoLogRecord);                    // 基类 dump 头信息
    RedoLogRecord::nextField(ctx, ..., 0x0B0501);   // Field 1: KTB Redo
    ktbRedo(ctx, redoLogRecord, fieldPos, fieldSize);
    if (!RedoLogRecord::nextFieldOpt(ctx, ..., 0x0B0502)) return; // Field 2: KDO OpCode
    kdoOpCode(ctx, redoLogRecord, fieldPos, fieldSize);
    ...
}
```

字段游标辅助函数（`src/common/RedoLogRecord.h:212-253`）：

```cpp
static bool nextFieldOpt(...) {   // 可选字段：越界/不存在返回 false
    if (fieldNum >= redoLogRecord->fieldCnt) return false;
    ++fieldNum;
    fieldPos = (fieldNum == 1) ? redoLogRecord->fieldPos : fieldPos + ((fieldSize + 3) & 0xFFFC);
    fieldSize = ctx->read16(...fieldSizesDelta + (fieldNum * 2));
    if (fieldPos + fieldSize > redoLogRecord->size) throw RedoLogException(50005, ...);
    return true;
}
```

处理器把解析出的语义写入 `RedoLogRecord`：`xid`（ktudb/ktucm/ktbRedo）、`obj/dataObj`（ktub）、`opc/flg`（ktub）、`bdba`、`cc`（列数）、`suppLog*`（补充日志）等。错误码 `0x0B0201` 这类编号用于精确报告"哪个处理器、第几个字段"出错。

### 2.7 第二层分派：`0x0501` 内部按 `opc`

`opc` 在 `ktub` 字段偏移 16-17 处读取（`src/parser/OpCode.h:1791`），在 `src/parser/OpCode0501.h:509-549` 二次分派：

```cpp
switch (redoLogRecord->opc) {
    case 0x0A16: ktbRedo(...); opc0A16(...); break;      // 索引 undo（插入/更新键）
    case 0x0B01: ktbRedo(...); opc0B01(...); break;      // KDO undo（删除/更新前像）
    case 0x1A01: ... kdliCommon(...); kdli(...); break;  // KDLI undo（LOB）
    case 0x0E08: kteoputrn(...); break;                  // truncate 刷出 undo
}
```

`0x0501` 若带 `FLG_MULTIBLOCKUNDOHEAD/TAIL/MID` 标志会提前返回（`OpCode0501.h:501-503`），分块 undo 由 `TransactionBuffer` 合并（`mergeBlocks`，`TransactionBuffer.cpp:150-176`）。

进入事务前还有过滤：只有 `opc ∈ {0x0501, 0x0A16, 0x0B01}` 的 undo 记录才被接受，否则记日志丢弃（`Parser.cpp:691-694`）。

### 2.8 第三层分派：KDO `op`

行变更记录里的 `op` 字段（由 `kdoOpCode` 读取，`OpCode.h:1200`）决定列数据如何排布。低 5 位是操作码：

| op (低5位) | 常量 | 含义 | 子解析器 |
|---|---|---|---|
| 0x02 | OP_IRP | Insert Row Piece | kdoOpCodeIRP |
| 0x03 | OP_DRP | Delete Row Piece | kdoOpCodeDRP |
| 0x04 | OP_LKR | Lock Row | kdoOpCodeLKR |
| 0x05 | OP_URP | Update Row Piece | kdoOpCodeURP |
| 0x06 | OP_ORP | Overwrite Row Piece | kdoOpCodeORP |
| 0x08 | OP_CFA | Change Forwarding Address | kdoOpCodeCFA |
| 0x09 | OP_CKI | Change Cluster key Index | kdoOpCodeSKL |
| 0x0B/0x0C | OP_QMI/QMD | Quick Multi-row Insert/Delete | kdoOpCodeQM |

分派代码在 `OpCode.h:1391-1426`：

```cpp
switch (redoLogRecord->op & 0x1F) {
    case RedoLogRecord::OP_IRP: kdoOpCodeIRP(ctx, redoLogRecord, fieldPos, fieldSize); break;
    case RedoLogRecord::OP_DRP: kdoOpCodeDRP(...); break;
    case RedoLogRecord::OP_URP: kdoOpCodeURP(...); break;
    ...
}
```

注意：高层语义（INSERT/UPDATE/DELETE）不在这里定，而是由后面的 redo opCode 配对决定（见 2.10）。

### 2.9 向量配对状态机

一个 redo record 含多个 vector，`analyzeLwn` 用 `vectorCur`（0/1 交替）和 `vectorPrev`（上一条）配对（`src/parser/Parser.cpp:493-569`）：

```mermaid
flowchart TD
    S["vector 循环开始<br/>cur = 1 - prev"] --> P{"上一条是 0x0501?"}
    P -->|"是"| A{"当前是 0Axx / 1A02?"}
    A -->|"是"| A1["appendToTransactionIndex(undo, redo)<br/>索引变更（非 LOB 跳过）"]
    P -->|"是"| B{"当前是 0Bxx / 0513 / 0514?"}
    B -->|"是"| B1["appendToTransaction(undo, redo)<br/>DML / 会话属性"]
    P -->|"是"| C{"当前也是 0x0501?"}
    C -->|"是"| C1["appendToTransaction(单条 undo)"]
    P -->|"否"| D{"上一条 0Bxx 且当前 0506/050B?"}
    D -->|"是"| D1["appendToTransactionRollback<br/>撤销上一条操作"]
    P -->|"否"| E{"当前是 0502/0504/1301/1A06/1801?"}
    E -->|"是"| E1["begin / commit / LOB / DDL"]
    E -->|"否"| F["继续下一条"]
    A1 --> Z["vectorCur = -1<br/>本轮消费完，重新开始配对"]
    B1 --> Z
    C1 --> Z
    D1 --> Z
```

要点：

- **配对是"后一条消费前一条"**：先解析当前 vector 的 opcode 处理器，再检查与上一条的关系；消费后 `vectorCur = -1`，避免一条 undo 被重复配对。
- **单条记录处理**：`0x0502`→begin、`0x0504`→commit、`0x1301/0x1A06`→LOB、`0x1801`→DDL、分块 undo（TAIL/MID）→单条入事务（`Parser.cpp:528-569`）；记录末尾残留的 `0x0501` 也单条入事务（`:573-575`）。
- **为何要配对**：删除/更新前像与 rowid 在 undo（0501）里，后像列数据在 redo（0Bxx）里；`TransactionBuffer` 把两者作为一条 chunk 一起存储（`ROW_HEADER_TOTAL` = op + 两条记录头）。

### 2.10 事务缓存与 op key 分派

写入事务时，把两条记录拼成 32 位 key（`src/parser/TransactionBuffer.cpp:184`）：

```cpp
*reinterpret_cast<typeOp2*>(lastTc->buffer + lastTc->size + ROW_HEADER_OP) =
    (redoLogRecord1->opCode << 16) | redoLogRecord2->opCode;   // 单条时 opCode << 16
```

提交时 `Transaction::flush` 再按这个 key 分派（`src/parser/Transaction.cpp:278-515`）：

| op key | 语义 | 输出动作 |
|---|---|---|
| `0x05010000` / `0x05010513` / `0x05010514` | 单条 undo / 会话信息 | 忽略 |
| `0x05010B02` | INSERT | `processDml(..., INSERT)` |
| `0x05010B03` | DELETE | `processDml(..., DELETE)` |
| `0x05010B05/06/08/10/16` | UPDATE 及补充日志变体 | `processDml(..., UPDATE)` |
| `0x05010B0B` / `0x05010B0C` | 批量插入 / 批量删除 | `processInsertMultiple` / `processDeleteMultiple` |
| `0x18010000` | DDL | `builder->processDdl` |
| `0x13010000` / `0x1A060000` / `0x1A020000` / `0x05011A02` | LOB 数据/索引 | LobCtx 组装，附到对应列 |
| `0x05010A02/0A08/0A12` | LOB 索引叶行变更 | LobCtx 页映射 |

事务完成链路（`Parser.cpp:792-876`）：

```cpp
transaction->commitSequence/commitScn/commitTimestamp = ...;
if (flg & FLG_ROLLBACK_OP0504) transaction->rollback = true;
if (commitScn > metadata->firstDataScn && transaction->begin) {
    transaction->flush(metadata, builder);   // → processBegin + 逐条 processDml + processCommit
} else if (!transaction->begin)
    ctx->warning(60011, "skipping transaction with no beginning: ...");
transactionBuffer->dropTransaction(xid, conId);
```

回滚事务在 `flush` 开头直接返回（`Transaction.cpp:207-210`），不产生输出；超过 `transaction-size-max` 的事务整条跳过（`Parser.cpp:716-726`）。

### 2.11 健壮性设计

- 所有字段访问都先校验边界，异常携带 record 文件偏移，可精确定位坏块；
- `IGNORE_DATA_ERRORS` 标志下，`DataException/RedoLogException` 降级为错误日志继续处理（`Parser.cpp:1471-1483`）；
- 未知 opCode 走 `OpCode::process` 仅 dump；未知 op pair 抛 `RedoLogException(50057)`（`Transaction.cpp:513-515`）；
- 加密表空间无法解析，直接跳过；
- 每个 LWN 处理完触发 checkpoint（含未提交事务的最小 sequence/offset/xid），保证重启恢复点正确（`Parser.cpp:1516-1526`）；
- `OpCode.h:21` 的 "STABILITY ANCHOR" 警告：该模块对应未公开的 redo 二进制格式，改动需完整回归验证。

---

## 3. UPDATE 逐字段解码（0501 + 0B05）

### 3.1 示例场景

```sql
-- SCOTT.EMP: EMPNO NUMBER(4) PK, ENAME VARCHAR2(10), SAL NUMBER(7,2), COMM NUMBER(7,2)
UPDATE SCOTT.EMP SET SAL = 3000, COMM = NULL WHERE EMPNO = 7369;
COMMIT;
```

| 量 | 示例值 | 说明 |
|---|---|---|
| xid | `0x0009.003.0000568e` | usn=9, slt=3, sqn=0x568e |
| obj / dataObj | `73123` | SCOTT.EMP 的对象号 |
| bdba / slot | `0x0180008A` / `5` | 行所在数据块与槽位 |
| 变更列 | SAL（0 基列 2）、COMM（0 基列 3） | nnew = 2 |
| 前像 | SAL=2900 → `C3 1E`；COMM=400 → `C3 05` | |
| 后像 | SAL=3000 → `C3 1F`；COMM=NULL（零长度字段） | |
| 主键前像 | EMPNO=7369 → `C3 4A 46` | 最小补充日志 |

关键点：**UPDATE 的前像不在 redo 里，而在同一 redo record 的 undo vector（0501）里**；redo vector（0B05）只带后像。Parser 把两者配对后才组成一条完整的行变更。

```mermaid
sequenceDiagram
    participant P as Parser::analyzeLwn
    participant U as OpCode0501 (undo)
    participant R as OpCode0B05 (redo)
    participant TB as TransactionBuffer
    participant T as Transaction::flush
    participant B as Builder

    P->>U: switch opCode = 0x0501
    U->>U: ktudb→xid, ktub→obj/dataObj/opc=0x0B01<br/>KDO undo→URP/bdba/slot/cc/nulls<br/>前像列 + supp 主键前像
    P->>R: switch opCode = 0x0B05
    R->>R: KTB op F→xid, KDO URP→bdba/slot/cc/nulls<br/>后像列
    P->>TB: 配对 prev=0501, cur=0B05<br/>op key = 0x05010B05
    Note over TB: 未提交的事务驻留内存页/换出磁盘
    P->>T: 遇到 0x0504 COMMIT → flush
    T->>B: 按 op key 分派 → processDml(UPDATE)
    B->>B: undo→BEFORE, redo→AFTER, supp→BEFORE_SUPP/AFTER_SUPP
    B-->>B: 合并 → processUpdate → JSON
```

### 3.2 Vector 1：`0x0501` Undo（前像）

完整字段序：`ktudb → ktub → KTB undo → KDO undo → colNums → 列前像 → [rowDeps] → [supp log]`，由 `process0501` 驱动（`src/parser/OpCode0501.h:485`）：

```cpp
static void process0501(Ctx* ctx, RedoLogRecord* redoLogRecord) {
    init(ctx, redoLogRecord);
    process(ctx, redoLogRecord);
    RedoLogRecord::nextField(ctx, ..., 0x050112);   // Field 1
    ktudb(ctx, redoLogRecord, fieldPos, fieldSize); // → xid
    if (!RedoLogRecord::nextFieldOpt(ctx, ..., 0x050113)) return;
    ktub(ctx, redoLogRecord, fieldPos, fieldSize, true); // Field 2 → obj/dataObj/opc/flg
    if ((redoLogRecord->flg & (FLG_MULTIBLOCKUNDOHEAD | ...)) != 0) return;
    if (!RedoLogRecord::nextFieldOpt(ctx, ..., 0x050114)) return;
    switch (redoLogRecord->opc) {
        case 0x0B01: ktbRedo(...); opc0B01(...); break; // 本例走这里
        ...
    }
}
```

#### Field 1 `ktudb` — 从事务槽拿到 xid

| 字段内偏移 | 大小 | 字段 | 解析 |
|---|---|---|---|
| +0 / +2 / +4 | 2/2/2 | siz / spc / flg | 仅 dump |
| **+8** | 2 | **usn** | `Xid(read16(+8), read16(+10), read32(+12))` |
| **+10** | 2 | **slt** | |
| **+12** | 4 | **sqn** | |

结果：`xid = 0x0009.003.0000568e`。Parser 用它 `findTransaction`（`Parser.cpp:684`）。

#### Field 2 `ktub` — 定位对象与子操作码

| 偏移 | 大小 | 字段 | 解析结果（示例） |
|---|---|---|---|
| +0 | 4 | obj | 73123 |
| +4 | 4 | dataObj | 73123 |
| +8 | 4 | tsn | dump |
| +12 | 4 | undo | dump |
| **+16** | 2 | **opc** | **0x0B01**（KDO undo） |
| +18 | 1 | slt | 3 |
| +19 | 1 | rci | 0 |
| +20 | 2 | flg | 0x0000（普通 undo，非多块） |

代码：`src/parser/OpCode.h:1783-1793`。

#### Field 3 KTB undo 记录

由 `ktbRedo` 按 `ktbOp` 分支解析（`OpCode.h:136-303`）。本例为 `op Z (0x03)`，无附加数据；`op L/F` 的布局为：

| startPos+ | 大小 | op F 字段 |
|---|---|---|
| +0 | 2 | usn |
| +2 | 2 | slt |
| +4 | 4 | sqn → xid |
| +8 | 7 | uba |

（`startPos = (flg & 0x08) ? 8 : 4`）

#### Field 4 KDO undo 记录（URP 布局）

`opc0B01` → `kdoOpCode` → `kdoOpCodeURP`（`OpCode0501.h:316`、`OpCode.h:1566`）：

| KDO 头偏移 | 大小 | 字段 | 示例 |
|---|---|---|---|
| +0 | 4 | bdba | 0x0180008A |
| +4 | 4 | hdba | 0x01000041 |
| +8 | 2 | maxFr | 0x0198 |
| **+10** | 1 | **op** | **0x05 = URP（Update Row Piece）** |
| +11 | 1 | flags | 0x00（bit7=KDOM2 压缩列） |
| +12 | 1 | itli | 1 |
| +13 | 1 | ispac | 0 |
| +16 | 1 | fb | 0x00 |
| +17 | 1 | lock | 2 |
| +18 | 1 | ckix | 0 |
| +19 | 1 | tabn | 0 |
| +20 | 2 | slot | 5 |
| +22 | 1 | ncol | 4 |
| **+23** | 1 | **nnew（=cc）** | **2** |
| +24 | 2 | size（有符号行长变化） | -2（示例） |
| **+26** | ⌈cc/8⌉ | **null 位图** | `0x00`（两列前像均非 NULL） |

#### Field 5 `colNums` — 变更列号表

2 字节/项，Oracle dump 风格的 0 基列号：`[0x0002, 0x0003]` = SAL、COMM。Parser 只记录 `colNumsDelta`；Builder 统一换算（见 3.5）。

#### Field 6-7 列前像

`nulls` 位为 0 的列消费一个字段；为 1 时该列无数据（`skipEmptyFields`，`OpCode0501.h:344-364`）：

| 字段 | 列 | 字节 | 解码 |
|---|---|---|---|
| 6 | SAL | `C3 1E` | 2900 |
| 7 | COMM | `C3 05` | 400 |

#### Field 8+ 补充日志（最小补充日志的主键前像）

`suppLog()` 解析（`OpCode0501.h:161-232`）：

| supp 头偏移 | 大小 | 字段 | 示例 |
|---|---|---|---|
| +0 | 1 | suppLogType | 1 |
| +1 | 1 | fb | 0x04（含 `FB_L`=最后一段） |
| +2 | 2 | suppLogCC | 1 |
| +6 | 2 | suppLogBefore | 3 |
| +8 | 2 | suppLogAfter | 3 |
| +20 | 4 | suppLogBdba | 0x0180008A |
| +24 | 2 | suppLogSlot | 5 |

之后：`colNums` 字段（**1 基**，`[1]`=EMPNO）→ 列数据字段 `C3 4A 46`（7369）。Builder 读取时 `colNum = read16(colNums) - 1`（`Builder.cpp:1081`）。

**本 vector 汇总**：`xid=9.3.568e, obj=73123, dataObj=73123, opc=0x0B01, flg=0, bdba=0x0180008A, slot=5, ncol=4, cc=2, colNums=[2,3], 前像={2:2900, 3:400}, supp={0:7369}`。

### 3.3 Vector 2：`0x0B05` Redo（后像）

字段序：`KTB Redo → KDO OpCode → colNums → 列后像`，处理器 `src/parser/OpCode0B05.h:29`。

#### Field 1 KTB Redo（op F）— redo 侧的事务身份

| startPos+ | 大小 | 字段 | 示例 |
|---|---|---|---|
| +0 | 2 | usn | 9 |
| +2 | 2 | slt | 3 |
| +4 | 4 | sqn | 0x568e |
| +8 | 7 | uba | 0x008004f1.0151.0b |

注：该 vector 没有 `ktub`，**xid 由 KTB op F 给出**（`OpCode.h:286-302`）。

#### Field 2 KDO OpCode（URP）

布局与 undo 侧完全相同，示例值：

| 字段 | 值 | 含义 |
|---|---|---|
| bdba / slot | 0x0180008A / 5 | 同一行 |
| op | 0x05 | URP |
| flags | 0x00 | 非 KDOM2 压缩更新 |
| itli / ispac | 1 / 0 | |
| ncol / nnew | 4 / 2 | 共 4 列，修改 2 列 |
| size | +2 | 行长变化（示例） |
| **nulls** | **`0x02`** | bit0=0（SAL 有值），bit1=1（COMM 为 NULL） |

`kdoOpCodeURP` 同时算出 `ccData`：最后一个非 NULL 列的下标+1 = **1**（`OpCode.h:1579-1590`）——即只有 1 列真正带数据字段。

#### Field 3 `colNums`

`[0x0002, 0x0003]`（SAL、COMM）。

#### Field 4 列后像

处理器按 `i < ccData` 决定是否消费字段，NULL 列字段长度为 0（`OpCode0B05.h:60-85`）：

| 字段 | 列 | 字节 | 解码 |
|---|---|---|---|
| 4 | SAL | `C3 1F` | 3000 |
| 5 | COMM | 长度 0 | NULL |

**本 vector 汇总**：`xid=9.3.568e, bdba=0x0180008A, slot=5, op=URP, cc=2, ccData=1, nulls=0x02, colNums=[2,3], 后像={2:3000, 3:NULL}`。

### 3.4 配对与入事务

`analyzeLwn` 处理完当前 vector 后检查与前一条的关系（`Parser.cpp:493-513`）：

```cpp
if (redoLogRecord[vectorPrev].opCode == 0x0501) {
    if ((redoLogRecord[vectorCur].opCode & 0xFF00) == 0x0A00 || ... == 0x1A02)
        appendToTransactionIndex(&redoLogRecord[vectorPrev], &redoLogRecord[vectorCur]);
    else if ((redoLogRecord[vectorCur].opCode & 0xFF00) == 0x0B00 || ... == 0x0513 || ... == 0x0514)
        appendToTransaction(&redoLogRecord[vectorPrev], &redoLogRecord[vectorCur]);  // ← 本例
    ...
    vectorCur = -1;   // 一对消费完，重新配对
    continue;
}
```

`appendToTransaction` 用 undo 的 `xid` 找到/创建事务（事务大小超限则整条跳过，`Parser.cpp:716-726`），然后 `TransactionBuffer::addTransactionChunk` 把两条记录原样拷贝进事务块，并写入 **op key**（`TransactionBuffer.cpp:184`）：

```cpp
*reinterpret_cast<typeOp2*>(lastTc->buffer + lastTc->size + ROW_HEADER_OP) =
    (redoLogRecord1->opCode << 16) | redoLogRecord2->opCode;   // = 0x05010B05
```

块内布局（`TransactionBuffer.h:52-56`）：

```
[op:4B][RedoLogRecord#1 头][data#1][RedoLogRecord#2 头][data#2][chunkSize]
      └─ undo 0501 ──┘                └─ redo 0B05 ──┘
```

### 3.5 提交时按 op key 分派，再到 Builder 解码

遇到 `0x0504`（COMMIT）→ `appendToTransactionCommit` → `transaction->flush`（`Parser.cpp:827-830`）。`flush` 按 op key 分派（`Transaction.cpp:419-441`）：

```cpp
case 0x05010B05:                 // 本例
case 0x05010B06:
...
    transactionType = UPDATE;
    ...
    if ((redoLogRecord1->suppLogFb & RedoLogRecord::FB_L) != 0) {
        builder->processDml(..., redo1, redo2, transactionType, ...);  // Transaction.cpp:487-490
    }
```

`Builder::processDml` 对每一对记录做三段读取（`Builder.cpp:962-1251`）：

| 段 | 来源 | 代码 | 本例结果 |
|---|---|---|---|
| UNDO | 0501 的列数据 | `valueSet(BEFORE, colNum, ...)` | BEFORE: col2=2900, col3=400 |
| UNDO SUP | 0501 的 supp log 列 | 0B05 同时满足 `AFTER_SUPP` 与 `BEFORE_SUPP` 条件（Builder.cpp:1132-1140） | EMPNO=7369 → before + after |
| REDO | 0B05 的列数据 | `valueSet(AFTER, colNum, ...)` | AFTER: col2=3000, col3=null |

列号换算（两处一致，`Builder.cpp:976-983`、`:1158-1165`）：

```cpp
colShift = suppLogBefore/After - 1;          // 基准
colShift -= ctx->read16(colNums);            // 以列表首项归一化
...
colNum = ctx->read16(colNums) + colShift;    // 得到 0 基绝对列号
```

UPDATE 合并规则（默认 `column-format=changed`，`OpenLogReplicator.cpp:674`）：

- 只有一侧有值的列，另一侧补 NULL（`Builder.cpp:1531-1542`）；
- 非主键且前后值相同的列被移除（`Builder.cpp:1467-1485`）；
- 主键列永远保留。

本例输出：EMPNO 保留（PK，supp 提供前后值），SAL/COMM 有变化保留。随后 `processUpdate` 生成 JSON（`BuilderJson.cpp:543-582`，before/after 结构见 `BuilderJson.h:837-911`）：

```json
{
  "op": "u",
  "schema": {"owner": "SCOTT", "table": "EMP", "obj": 73123, "columns": [...]},
  "before": {"EMPNO": 7369, "SAL": 2900, "COMM": 400},
  "after":  {"EMPNO": 7369, "SAL": 3000, "COMM": null}
}
```

（外层还有 `scn`/`tm`/`xid`/`db` 等消息头字段，由 `format` 配置决定；`rid` 默认关闭，`OpenLogReplicator.cpp:680`。）

### 3.6 本例总结图

```mermaid
flowchart LR
    subgraph V1["Vector 1: opCode 0x0501"]
        A1["ktudb<br/>xid=9.3.568e"] --> A2["ktub<br/>obj=73123 opc=0x0B01"]
        A2 --> A3["KTB undo (op Z)"]
        A3 --> A4["KDO undo URP<br/>bdba/slot/ncol=4/nnew=2<br/>nulls=0x00"]
        A4 --> A5["colNums [2,3]"]
        A5 --> A6["前像 SAL=C3 1E(2900)<br/>COMM=C3 05(400)"]
        A6 --> A7["supp log<br/>EMPNO=C3 4A 46(7369)"]
    end
    subgraph V2["Vector 2: opCode 0x0B05"]
        B1["KTB op F<br/>xid=9.3.568e"] --> B2["KDO URP<br/>bdba/slot/ncol=4/nnew=2<br/>nulls=0x02 ccData=1"]
        B2 --> B3["colNums [2,3]"]
        B3 --> B4["SAL=C3 1F(3000)<br/>COMM=NULL(0 长字段)"]
    end
    V1 --> C["配对: appendToTransaction<br/>op key=0x05010B05"]
    V2 --> C
    C --> D["COMMIT → flush<br/>case 0x05010B05 → UPDATE"]
    D --> E["Builder: BEFORE/AFTER/SUPP 合并"]
    E --> F["JSON: before{SAL:2900,COMM:400}<br/>after{SAL:3000,COMM:null}"]
```

---

## 4. INSERT 逐字段解码（0501 + 0B02）

> 与 UPDATE 同一套框架，但有两个关键不同：**undo 里记录的是反向操作 DRP、且没有前像**；**redo 的列数据按列顺序排列、没有 colNums 列表**。

### 4.1 示例场景

```sql
INSERT INTO SCOTT.EMP (EMPNO, ENAME, SAL, COMM) VALUES (7499, 'ALLEN', 1600, 300);
COMMIT;
```

| 量 | 示例值 | 说明 |
|---|---|---|
| xid | `0x0009.004.00005693` | usn=9, slt=4, sqn=0x5693 |
| obj / dataObj | `73123` | 由 undo 的 ktub 给出，Parser 回填给 redo 记录 |
| bdba / slot | `0x0180008A` / `6` | 新行位置 |
| 列值 | EMPNO=7499 → `C3 4B 64`；ENAME='ALLEN' → `41 4C 4C 45 4E`；SAL=1600 → `C3 11`；COMM=300 → `C3 04` | 4 列全非 NULL |

```mermaid
sequenceDiagram
    participant P as Parser::analyzeLwn
    participant U as OpCode0501 (undo)
    participant R as OpCode0B02 (redo)
    participant TB as TransactionBuffer
    participant T as Transaction::flush
    participant B as Builder

    P->>U: switch opCode = 0x0501
    U->>U: ktub → opc=0x0B01<br/>KDO undo = DRP（反向操作）<br/>cc=0，只有 rowid（bdba/slot/tabn）
    P->>R: switch opCode = 0x0B02
    R->>R: KTB op F → xid<br/>KDO = IRP（插入行片）<br/>4 列数据按列顺序
    P->>TB: 配对 op key = 0x05010B02
    Note over TB: 事务块驻留，直到 COMMIT
    P->>T: 0x0504 COMMIT → flush
    T->>B: case 0x05010B02 → processDml(INSERT)
    B->>B: 只用 redo 列（undo 无数据）<br/>默认丢弃 NULL 非 PK 列
    B-->>B: processInsert → JSON（只有 after）
```

### 4.2 与 UPDATE 的差异速览

| 维度 | INSERT | UPDATE |
|---|---|---|
| undo 的 KDO op | **DRP（反向删除）**，cc=0，仅 rowid | URP，cc=nnew，带前像列 |
| undo 布局 | `kdoOpCodeDRP`：slot@+16、tabn@+18 | `kdoOpCodeURP`：fb/slot/cc/nulls@+16.. |
| redo opCode | `0x0B02`（IRP） | `0x0B05`（URP） |
| redo 列数据 | **全部列，按列顺序，无 colNums** | 仅变更列，带 colNums 列表 |
| 补充日志去向 | 主键值 → `AFTER_SUPP` | 主键值 → `BEFORE_SUPP` + `AFTER_SUPP` |
| op key | `0x05010B02` | `0x05010B05` |
| Builder 输出 | 只有 `after`；默认丢弃 NULL 非 PK 列 | `before` + `after`；丢弃未变化非 PK 列 |

### 4.3 Vector 1：`0x0501` Undo（反向操作，无前像）

入口 `OpCode0501.h:485`；`ktub` 里 `opc=0x0B01` → 走 `OpCode0501.h:520-528` 的 `ktbRedo + opc0B01` 分支。

#### Field 1 `ktudb` — xid

| 偏移 | 大小 | 字段 | 示例 |
|---|---|---|---|
| +8 | 2 | usn | 9 |
| +10 | 2 | slt | 4 |
| +12 | 4 | sqn | 0x5693 |

（解析代码同 3.2，`OpCode0501.h:47-53`）

#### Field 2 `ktub` — obj/opc

| 偏移 | 大小 | 字段 | 示例 |
|---|---|---|---|
| +0 | 4 | obj | 73123 |
| +4 | 4 | dataObj | 73123 |
| +16 | 2 | **opc** | **0x0B01**（KDO undo） |
| +18 | 1 | slt | 4 |
| +20 | 2 | flg | 0x0000 |

#### Field 3 KTB undo 记录

`op Z (0x03)`，只有 op/flg 字节，无附加数据（`OpCode.h:179-184`）。

#### Field 4 KDO undo 记录：**DRP**

插入的 undo 不保存行数据，只保存"回滚时删除该行"所需的物理定位，因此 KDO op 是 **DRP（Delete Row Piece，0x03）**，由 `kdoOpCodeDRP` 解析（`OpCode.h:1534-1547`）：

| KDO 头偏移 | 大小 | 字段 | 示例 |
|---|---|---|---|
| +0 | 4 | bdba | 0x0180008A |
| +4 | 4 | hdba | 0x01000041 |
| +8 | 2 | maxFr | 0x0198 |
| **+10** | 1 | **op** | **0x03 = DRP** |
| +11 | 1 | flags | 0x00 |
| +12 / +13 | 1 / 1 | itli / ispac | 1 / 0 |
| **+16** | 2 | **slot** | 6 |
| **+18** | 1 | **tabn** | 0 |

`opc0B01` 的 DRP 分支只做可选 rowDeps 和 supp log 解析，**没有任何列数据字段**（`OpCode0501.h:374-380`）。

#### Field 5+ 尾部 supp log 段（触发出库的关键）

`suppLog()` 在两个地方起作用（`OpCode0501.h:161-232`）：

1. 解析头：`type@+0、fb@+1、cc@+2、before@+6、after@+8、bdba@+20、slot@+24`；
2. 紧跟 `colNums`（**1 基列号**）与主键列数据。

对 INSERT，Builder 把这些列归入 `AFTER_SUPP`（`Builder.cpp:1132-1135`）。示例：cc=1，colNums=[1]，数据 `C3 4B 64`（EMPNO=7499），头部 fb 含 `FB_L`（0x04）。

**为什么这个段重要**：`Transaction::flush` 只有在 `(redoLogRecord1->suppLogFb & FB_L) != 0` 时才调用 `builder->processDml`（`Transaction.cpp:486-490`）——它同时承担"最后一个行片"的判定。OLR 要求开启最小补充日志，该段才会存在。

**本 vector 汇总**：`xid=9.4.5693, obj=73123, opc=0x0B01, KDO op=DRP, bdba=0x0180008A, slot=6, tabn=0, cc=0, 无前像`。

### 4.4 Vector 2：`0x0B02` Redo（插入行片 IRP）

处理器 `src/parser/OpCode0B02.h:29`。

#### Field 1 KTB Redo（op F）

| startPos+ | 大小 | 字段 | 示例 |
|---|---|---|---|
| +0 | 2 | usn | 9 |
| +2 | 2 | slt | 4 |
| +4 | 4 | sqn | 0x5693 |
| +8 | 7 | uba | 0x008004f1.0151.0c |

#### Field 2 KDO OpCode（IRP）

`kdoOpCodeIRP`（`OpCode.h:1429-1531`）：

| KDO 头偏移 | 大小 | 字段 | 示例 |
|---|---|---|---|
| +0 | 4 | bdba | 0x0180008A |
| +4 | 4 | hdba | 0x01000041 |
| +8 | 2 | maxFr | 0x0198 |
| **+10** | 1 | **op** | **0x02 = IRP** |
| +11 | 1 | flags | 0x00（非 KDOM2 压缩） |
| +12 / +13 | 1 / 1 | itli / ispac | 1 / 0 |
| **+16** | 1 | **fb** | **0x2C = `--H-FL--`**（有行头 H、首片 F、末片 L） |
| +17 | 1 | lb | 0x02 |
| **+18** | 1 | **cc** | **4**（4 列） |
| +40 | 2 | sizeDelt | 22（行片大小，示例） |
| **+42** | 2 | **slot** | 6 |
| +44 | 1 | tabn | 0 |
| **+45** | ⌈cc/8⌉ | **null 位图** | `0x00` → `ccData=4` |

（`fb` 含 H 时无 hrid 字段；含 L 时无 nrid 字段。）

#### Field 3-6 列数据（按列顺序，**没有 colNums 字段**）

`rowData = 3`，字段 3/4/5/6 依次对应列 0/1/2/3（`OpCode0B02.h:46-73`）：

| 字段 | 列 | 字节 | 解码 |
|---|---|---|---|
| 3 | EMPNO | `C3 4B 64` | 7499 |
| 4 | ENAME | `41 4C 4C 45 4E` | "ALLEN" |
| 5 | SAL | `C3 11` | 1600 |
| 6 | COMM | `C3 04` | 300 |

边界情况：若第一个字段长度恰好等于 `sizeDelt` 且 `cc > 1`，会被视为**压缩行**（`compressed=true`，整个行块一次性解码，`OpCode0B02.h:50-53`）。

**本 vector 汇总**：`xid=9.4.5693, bdba=0x0180008A, slot=6, op=IRP, fb=0x2C, cc=4, nulls=0x00, 后像={0:7499, 1:'ALLEN', 2:1600, 3:300}`。

注意：redo 记录本身不解析 obj/dataObj，`Parser::appendToTransaction` 会从配对的 undo 记录复制过去（`Parser.cpp:894-903`），并校验两侧 bdba 一致（不一致抛 50045）。

### 4.5 索引向量去哪儿了？

如果表上还有主键/普通索引，同一次 INSERT 还会产生索引向量（`0x0501` 且 opc=0x0A16 的 index undo + `0x0A02` 插入叶行）。Parser 的配对规则把它们交给 `appendToTransactionIndex`（`Parser.cpp:1071`），非 LOB 索引直接静默返回（`Parser.cpp:1109-1118`）——它们不参与行数据输出。这与 UPDATE 相同。

### 4.6 配对、op key 与 flush 分派

配对逻辑与 UPDATE 完全一致（`Parser.cpp:493-513`）：`prev=0x0501`、`cur` 高字节为 `0x0B` → `appendToTransaction(undo, redo)`。

事务块里的 op key（`TransactionBuffer.cpp:184`）：

```cpp
(redoLogRecord1->opCode << 16) | redoLogRecord2->opCode;   // 0x05010B02
```

提交时（`Transaction.cpp:419-441`）：

```cpp
case 0x05010B02:
    if (op == 0x05010B02)
        transactionType = Format::TRANSACTION_TYPE::INSERT;
    ...
    if ((redoLogRecord1->suppLogFb & RedoLogRecord::FB_L) != 0)
        builder->processDml(..., INSERT, ...);
```

### 4.7 Builder 解码与 INSERT 合并规则

`Builder::processDml`（`Builder.cpp:896`）：

| 段 | 本例行为 | 代码 |
|---|---|---|
| INSERT 定位行片 | 在 redo 队列找 `fb & FB_F` 的记录取 obj/bdba/slot | Builder.cpp:914-934 |
| UNDO 列 | **跳过**（`rowData=0`，undo 无数据） | Builder.cpp:968 |
| UNDO 补充列 | 主键列 → `AFTER_SUPP`（0B02 命中该条件） | Builder.cpp:1132-1135 |
| REDO 列 | `colNums=nullptr` → `colNum = i + colShift`，按列序 `valueSet(AFTER, ...)` | Builder.cpp:1147-1250 |
| 缺失列处理 | 默认 `column-format=changed`：**丢弃 NULL 的非 PK 列；缺失的 PK 列补 NULL** | Builder.cpp:1591-1624 |

由于本例 4 列全部非 NULL，4 列全部保留。最终 `processInsert` 输出（`BuilderJson.cpp:503-541`）——注意 **INSERT 没有 before，只有 after**：

```json
{
  "op": "c",
  "schema": {"owner": "SCOTT", "table": "EMP", "obj": 73123, "columns": [...]},
  "after": {"EMPNO": 7499, "ENAME": "ALLEN", "SAL": 1600, "COMM": 300}
}
```

如果插入时省略 COMM（`INSERT ... (EMPNO, ENAME, SAL)`），redo 的 `cc` 会小于 4（尾随 NULL 列不存字段），默认配置下输出中不会出现 COMM；若配置 `column-format` 为 `full-ins-dec`，则会显式补 `"COMM": null`。

---

## 5. Oracle 版本差异

> 结论先行：真正的二进制解析差异集中在 12.1（PDB/向量头）、12.2（SCN/记录头/行依赖）、19c（会话属性）；23ai 主要是列上限和新类型；**DML 行数据布局（IRP/URP/DRP）从 11.2 到 26ai 基本稳定**，这是 OLR 能用一套 `OpCode*` 处理器覆盖全版本的原因。

### 5.1 版本检测与支持范围

- 版本**不是**取自数据库连接，而是取自 **redo 文件头的 compatVsn**（`Reader::reloadHeader`，`src/reader/Reader.cpp:258-279`），并校验所有 redo 文件版本一致（不一致报 40007）。
- 支持的 compat 区间：11.2.0.0 ～ 23.26.2.0（0x171A2000，覆盖 23free/23ai/26ai），见 `Reader.cpp:268-275`。文档声明的版本列表：11.2、12.1、12.2、18c、19c、21c、23c、23ai、26ai（`documentation/installation/installation.adoc:36`）。
- 版本号字符串格式分水岭在 18c：`<18` 为 `a.b.c.d`，`>=18` 为 `a.b.c`（`Reader.cpp:304-310`）。
- 版本阈值常量（`src/common/RedoLogRecord.h:70-74`）：`REDO_VERSION_12_1=0x0C100000`、`12_2=0x0C200000`、`18_0=0x12000000`、`19_0=0x13000000`、`23_0=0x17000000`。

```mermaid
timeline
    title OLR 对 Oracle 版本的适配节点
    11.2 : 6 字节 SCN : 向量头无 conId : 字段表偏移 24
    12.1 : 向量头 conId/flgRecord : 字段表偏移 32 : begin 记录带 PDB id
    12.2 : 8 字节 big SCN : 记录头 68 字节 : 行依赖 6→8 字节 : LOB FLG2 语义分叉
    18c : 版本号格式 a.b.c : 索引 redo dump 变化
    19c : 会话属性布局变化 : 050B ktub 标志 : LOB 修复
    21c : 列上限仍 1000
    23c/23ai : 列上限 4096 : JSON/BOOLEAN 类型 : XMLType 限制
    26ai : 仅 compat 范围扩展
```

### 5.2 影响解析结果的差异

| 版本 | 差异 | 代码位置 |
|---|---|---|
| **12.1+** | vector 头新增 `conId`(+24) 与 `flgRecord`(+28)，字段表偏移 24→32；`<12.1` 时 `conId=0, flgRecord=0` | `Parser.cpp:236-244` |
| **12.1+** | begin 记录（5.2）带 PDB 字段，Parser 按 `dbId`/`conId` 过滤其他 PDB 的向量 | `OpCode0502.h:118-132`、`Parser.cpp:773-775`、`:879-881` |
| **12.1+** | 字典读取切换：CDB/PDB 信息（`V$PDBS`、`SYS_CONTEXT CON_ID`）；`SYS.ECOL$` 有 `GUARD_ID`，11g 用 `-1 AS GUARD_ID` 的另一套 SQL | `ReplicatorOnline.cpp:161-180`、`:890-930`、`ReplicatorOnline.h:315-338` |
| **12.2+** | SCN 从 6 字节变 8 字节（big SCN）。OLR 在 `readScn` 里按值自描述检测（bit7 标志），**不需要版本分支**；只有 dump 宽度 `to48/to64` 分版本 | `Ctx.h:421-451` |
| **12.2+** | 记录头可能为 68 字节（VLD 标志 bit2，含 CON_UID），`<12.2` 为 24 字节；解析按标志而非版本选择 | `Parser.cpp:138-141`、`:153-158` |
| **12.2+** | 行依赖（ROW DEPENDENCIES）字段由 6 字节变 8 字节——只影响 **QMI/QMD 批量插入/删除** 的列数据定位 | `Builder.cpp:735-740`、`:826-831` |
| **19c+** | 会话属性记录（5.13）布局变化：session number 从 2 字节@+0 变为 4 字节@+4（影响事务 attributes，不影响行数据） | `OpCode0513.h:51-59` |
| **23c/23ai+** | 列上限 1000 → 4096（按 redo 版本自动设置）；新增 `JSON(119)`、`BOOLEAN(252)` 类型 | `Reader.cpp:300-301`、`Ctx.h:142-143`、`SysCol.h:69-91` |

补充 23ai 类型处理：

- BOOLEAN 按 1 字节解码（`Builder.cpp:591-598`）；
- JSON 列按 LOB 读取，但受 `EXPERIMENTAL_JSON` 开关控制（`Builder.cpp:154-158`），未开启时输出 `"?"`；文档标注二进制 XMLType 在 23c 不支持。

### 5.3 仅影响 dump/展示的差异

这些版本分支大量存在，但都在 `dumpRedoLog >= 1` 的代码块里，数据解析不受影响：

- `ktub/ktubl` 的逆操作类型文案、KTB Redo `op L/R/F` 的 ITL 打印（`OpCode.h:1803-2054`）；
- KDLI/LOB 的 12.1 vs 12.2 标志位**展示**（`KDLI_FLG2_121_*` / `_122_*`，`OpCode.h:514-861`）——LOB 数据本身的解析偏移是固定的；
- 索引 redo `0A02` 在 18c 后多打印一个 code 字节（`OpCode0A02.h:64`）；
- `OpCode050B` 在 19c 前后给 `ktub` 传不同的 `isKtubl` 参数（`OpCode050B.h:51-54`）——只改 dump 文案；
- `0x0501` 的 23ai 换行、rowDeps SCN 宽度等（`OpCode0501.h:96`、`:154`）；
- Reader 的 `printHeaderInfo` 中 to48/to64、Container ID 等（`Reader.cpp:856-999`）。

### 5.4 与版本无关的稳定内核

以下部分从 11.2 到 26ai 使用同一套逻辑，没有版本分支，这也是第 3、4 章的解码示例可以跨版本通用的原因：

- KDO 行操作布局：IRP/DRP/LKR/URP/ORP 的字段偏移（`OpCode.h:1429-1715`）；
- ktudb/ktub 主体字段、KTB op F/C/Z/L；
- 向量配对规则、op key 编码、事务缓存与 flush 分派；
- 补充日志段（supp log）的头部与列数据布局；
- Builder 的 before/after 合并与 JSON 输出。

### 5.5 26ai 的变化

提交 `34bfe296` 只有一处变化：把 redo compat 版本上限从 `0x171A0000` 扩到 `0x171A2000`（`Reader.cpp:274`）。也就是说 26ai 的 redo 二进制格式与 23ai 同系，没有新增解析分支。

### 5.6 对运维的实际影响

1. **升级数据库后**：compatVsn 变化会导致版本校验失败（40006/40007），需要重新初始化或确认 checkpoint 来源；schema 缓存文件名按版本区分（`base-<versionStr>.json`，`Metadata.cpp:630`）。
2. **12.2+ 的 SCN**：checkpoint/JSON 中含 8 字节 SCN，dump 输出位数变长属正常。
3. **多租户（12.1+）**：OLR 只解析当前 PDB 的向量，其他 PDB 的向量会在 Parser 层被过滤；11g 无此逻辑。
4. **23ai 宽表**：只有在 redo 版本为 23+ 时列上限才放开到 4096；老版本 redo 仍按 1000 列限制并可能报 50060。
5. **19c LOB**：CHANGELOG 记录过多次 19c LOB 修复（如 "LOB handing improvement for database version 19c"），涉及 LOB 的场景建议使用最新版本。

---

## 6. 多租户（CDB/PDB）处理

> 结论先行：OLR 的多租户模型是**每个 source 绑定一个容器**；在共享 redo 流上做三级过滤——begin 按 **PDB DBID** 丢弃其他 PDB 的事务、DML/回滚/索引按**向量 conId** 快速过滤、事务缓存按 **(conId, usn, slt)** 建键；schema、checkpoint、输出全部以目标 PDB 为准。

### 6.1 概念

Oracle 12c 引入 **CDB/PDB 架构**：一个数据库实例（一组后台进程、**一套在线 redo 日志和归档**）内部承载多个"容器"：

| 容器 | CON_ID | 说明 |
|---|---|---|
| CDB$ROOT | 1 | 根容器，公共字典、公共用户（C## 用户） |
| PDB$SEED | 2 | 模板，只读 |
| PDB | 3 起 | 业务库，可插拔；每个 PDB 有**独立的数据字典**和**自己的 DBID** |

对 CDC 来说有三个关键事实：

1. **redo 是共享的**：所有 PDB 的变更向量写在同一个 redo 流里，交织出现。12.1+ 每个 change vector 头里带 2 字节 **conId**，用来标识它属于哪个容器（`Parser.cpp:236-244`）。
2. **标识会跨 PDB 重复**：`OBJ#`/`DATAOBJ#` 只在各自 PDB 的字典内唯一；事务槽编号（usn/slt）也可能在不同 PDB 中同时相同。如果只用 obj 或 xid 做全局键，就会串库——OLR 在 2.0 修过这个 bug（release notes：*"multitenant db: transaction shared among PDBs causes replication to freeze"*，`documentation/release-notes/release-notes.adoc:37`）。
3. **字典是容器隔离的**：`SYS.OBJ$`、`SYS.COL$` 等查询只对"当前会话所在容器"生效，schema 快照必须从目标 PDB 读。

另外，`CON_ID` 是容器编号（root=1、seed=2、PDB≥3），而 **PDB DBID** 是该 PDB 在 `V$PDBS` 中的独立数据库标识；12.1+ 的事务 begin 记录（5.2）里携带这个 PDB DBID。

```mermaid
flowchart TD
    CDB["CDB 实例<br/>一套在线 redo / 归档"] --> R["CDB$ROOT (CON_ID=1)"]
    CDB --> S["PDB$SEED (CON_ID=2)"]
    CDB --> P1["PDB1 (CON_ID=3)<br/>DBID_A，独立字典"]
    CDB --> P2["PDB2 (CON_ID=4)<br/>DBID_B，独立字典"]
    R --> RV["redo vector: con_id=1"]
    P1 --> P1V["redo vector: con_id=3"]
    P2 --> P2V["redo vector: con_id=4"]
    RV --> F{"OLR Parser 过滤<br/>begin: dbId / DML: conId"}
    P1V --> F
    P2V --> F
    F -->|"匹配当前连接的容器"| OUT["进入事务缓存 → 输出"]
    F -->|"其他容器"| DROP["直接丢弃"]
```

### 6.2 启动：连接哪个容器，就以哪个容器为准

- 安装文档明确要求：**多租户环境在 PDB 内创建用户并授权**（`documentation/installation/installation.adoc:240`），包括 `SYS.V_$PDBS` 的 SELECT 权限。连接串形如 `//host:1521/pdb1`，OCI 会话本身就落在该 PDB 里。
- 启动时先判断 banner：不是 `Oracle Database 11g` → 置 `ctx->version12 = true`（`Ctx.h:246`），执行 `SQL_GET_CON_INFO`（`ReplicatorOnline.cpp:158-184`、`ReplicatorOnline.h:104-113`）：

```sql
SELECT SYS_CONTEXT('USERENV','CON_ID'),
       SYS_CONTEXT('USERENV','CON_NAME'),
       NVL(SYS_CONTEXT('USERENV','CDB_NAME'), SYS_CONTEXT('USERENV','DB_NAME')),
       (SELECT P.DBID FROM SYS.V_$PDBS P WHERE P.CON_ID = SYS_CONTEXT('USERENV','CON_ID'))
FROM DUAL
```

得到并保存四元组（`Metadata.h:88-90`）：

| 字段 | 含义 | 用途 |
|---|---|---|
| `conId` | 当前容器 CON_ID | DML 向量过滤 |
| `conName` | PDB 名 | 输出 JSON/Protobuf 的 `"db"` 字段、授权提示 |
| `context` | CDB 名（NVL(CDB_NAME, DB_NAME)） | standby 归档路径 `.../<CDB名>/archivelog`（`Replicator.cpp:460`） |
| `dbId` | 当前 PDB 的 DBID（V$PDBS） | begin 记录过滤 |

- 11g：整段跳过，`dbId=0, conId=0, version12=false`，后续所有多租户过滤逻辑自动失效（天然兼容单租户）。
- 启动日志会打印 `con_id: N, con_name: XXX`（`ReplicatorOnline.cpp:186-188`），可直接确认连到了哪个容器。

### 6.3 解析层：三级过滤

| 过滤层 | 位置 | 判断 | 作用 |
|---|---|---|---|
| **begin 记录（5.2）** | `Parser.cpp:773-775` | `metadata->dbId > 0 && record.dbId != dbId` → 丢弃 | 12.1+ begin 记录带 PDB DBID（`OpCode0502.h:96-105`、`:118`）。其他 PDB 的事务**从源头不会建立**；后续其 DML/DDL 因找不到事务（默认 `add=false`）被跳过 |
| **DML / 回滚 / 索引向量** | `Parser.cpp:879-881`（DML）、`:981-983`（回滚）、`:1071-1074`（索引） | `metadata->conId > 0 && record.conId != conId` → 丢弃 | conId 来自 12.1+ 向量头 +24（`Parser.cpp:236-244`）；是效率更高的第一道闸 |
| **事务身份** | `TransactionBuffer.cpp:57-60` | `XidMap = (conId << 32) \| (xid >> 32)` → 键为 **(conId, usn, slt)** | 不同 PDB 的相同 XID 不会互相覆盖/卡死；这是 2.0 的 multitenant 修复 |

几个实现细节：

- 事务键只用 `usn + slt`（丢掉 sqn），因为 `usn/slt` 才是事务槽身份；conId 放在高 32 位，见 `Parser.cpp:742`、`:809`、`:989` 同样的拼法。
- DDL（`appendToTransactionDdl`）、commit、LOB 没有显式 conId 判断，但都通过 `findTransaction(xid, conId)` 查找——其他 PDB 事务因 begin 被过滤而不存在，自然跳空；开启 `SHOW_INCOMPLETE_TRANSACTIONS` 时最多创建出无 begin 的事务，commit 时按"缺 begin"告警 60011 丢弃，不会输出。
- 索引 undo（0501+0A02）和 LOB 索引同样按 redo 向量的 conId 过滤，避免把其他 PDB 的索引变更当成当前库的 LOB 数据。

### 6.4 字典与 schema

- 每个 source（每个 OCI 连接）拥有自己的 `Metadata/Schema`，字典查询全部在**目标 PDB 内**执行；因此建用户、授权、`SYS.ECOL$` 等都必须在该 PDB 完成。
- 12c+ 与 11g 的字典差异：`SYS.ECOL$` 在 12c+ 有 `GUARD_ID`，11g 用 `-1 AS GUARD_ID`（`ReplicatorOnline.cpp:890-930`、`ReplicatorOnline.h:315-338`），由 `version12` 分支选择。
- 授权失败时给出的修复提示会带上容器名：`ALTER SESSION SET CONTAINER = <conName>;` 再 GRANT（`ReplicatorOnline.cpp:437-439`）。

### 6.5 输出与离线模式

- JSON/Protobuf 的 `"db"` 字段输出的是 **conName（PDB 名）**，不是 CDB 名（`BuilderJson.h:330-334`、`BuilderProtobuf.h:190`）。
- checkpoint/state JSON 会持久化 `db-id`、`con-id`、`con-name`、`context`（`SerializerJson.cpp:71-74`）；离线启动时原样恢复（`:650-652`），过滤行为与在线一致。

### 6.6 拓扑约束与限制

- **一个 source = 一个容器**。OLR 没有"单实例内按 PDB 路由到多个输出"的配置；`conId` 是启动时从当前会话固定的。
- 要同时捕获多个 PDB：为每个 PDB 各配一个 source（甚至各起一个实例），各自连接对应 PDB 服务；它们可以读同一批在线/归档 redo，各自做过滤。
- 连接 **CDB$ROOT** 不是推荐用法：`V$PDBS` 里没有 CON_ID=1 的行（root 不是 PDB），`dbId` 子查询取不到值，begin 的 PDB 过滤（`dbId > 0` 才生效）就退化为只靠 conId；同时 root 没有业务 schema。实际上文档要求"在 PDB 内建用户"。

### 6.7 相关修复记录

- 1.3.0：*"fix: PDB/CDB support"*（`documentation/release-notes/release-notes.adoc:156`）
- 2.0：*"fix: multitenant db: transaction shared among PDBs causes replication to freeze"*（`:37`）——就是引入 conId 参与事务键的修复
- 12.1+ 才解析向量头 conId 与 begin 的 PDB 字段；11g 全走单租户分支。

---

## 7. 附录

### 7.1 INSERT vs UPDATE 全景对照

```mermaid
flowchart TD
    subgraph I["INSERT: 0501 + 0B02"]
        I1["undo: KDO DRP<br/>cc=0 仅 rowid"] --> I2["redo: KDO IRP<br/>全列按序，无 colNums"]
        I2 --> I3["op key 0x05010B02<br/>→ INSERT"]
        I3 --> I4["Builder: 只取 redo<br/>→ after"]
    end
    subgraph U["UPDATE: 0501 + 0B05"]
        U1["undo: KDO URP<br/>cc=nnew 前像"] --> U2["redo: KDO URP<br/>变更列 + colNums"]
        U2 --> U3["op key 0x05010B05<br/>→ UPDATE"]
        U3 --> U4["Builder: undo=before<br/>redo=after"]
    end
```

| 对比点 | INSERT | UPDATE |
|---|---|---|
| undo 是否含数据 | 否（DRP + rowid） | 是（URP 前像） |
| redo 列定位 | 位置顺序 | colNums + null 位图 |
| 输出内容 | `after` | `before` + `after` |
| 默认列裁剪 | 丢弃 NULL 非 PK | 丢弃未变化非 PK |
| 补充日志作用 | `AFTER_SUPP` 兜底 | 前后侧都参与 |

### 7.2 关键源码索引

| 文件 | 内容 |
|---|---|
| `src/parser/Parser.cpp` | 主循环、`analyzeLwn`、第一层 switch、配对规则、事务 append |
| `src/parser/Parser.h` | `LwnMember` 排序键、Parser 字段 |
| `src/parser/OpCode.h` | 基类、ktbRedo/ktudb/ktub/kdoOpCode/kdli 共享解析、KDO 子分派 |
| `src/parser/OpCode0501.h` | undo 记录解析 + `opc` 二级分派 + supp log |
| `src/parser/OpCode0B02.h` | INSERT 行片解析 |
| `src/parser/OpCode0B05.h` | UPDATE 行片解析 |
| `src/parser/OpCode0502.h` / `OpCode0504.h` | begin / commit |
| `src/parser/Transaction.cpp` | `flush` 按 op key 分派、回滚逻辑 |
| `src/parser/TransactionBuffer.cpp` | 事务 chunk 存储、多块 undo 合并、op key 编码 |
| `src/common/RedoLogRecord.h` | 字段游标、KDO op / fb 常量 |
| `src/builder/Builder.cpp` | DML 前像/后像/补充列合并、列裁剪 |
| `src/builder/BuilderJson.cpp` | JSON 消息输出 |
| `src/common/Format.h` | `VALUE_TYPE`、`COLUMN_FORMAT` 枚举 |

### 7.3 dump 验证方法

在配置顶层加（`OpenLogReplicator.cpp:204-219`）：

```json
{
  "version": "2.0.0",
  "dump-redo-log": 1,
  "dump-raw-data": 1,
  "dump-path": "dump"
}
```

dump 输出到 `dump/<sequence>.olr`（`Parser.cpp:1276`），格式与本文一致（`CHANGE #n ... OP:5.1 / OP:11.2 / OP:11.5`、`KTB Redo`、`KDO Op code: IRP/URP/DRP`、`col n:` 等）。再配合 `"trace"` 打开 DML/TRANSACTION 位，可看到 `UNDO / UNDO SUP / REDO` 的分段日志（`Builder.cpp:967-970`、`:1146-1149`）。

预期（UPDATE 示例）：

```
CHANGE #1 ... OP:5.1
undo record: KTB Redo ... op: Z
KDO Op code: URP ... tabn: 0 slot: 5(0x5) flag: 0x00 lock: 2 ckix: 0
ncol: 4 nnew: 2 size: -2
col 2: [ 2] c3 1e
col 3: [ 2] c3 05
CHANGE #2 ... OP:11.5
KTB Redo op: 0x01 ... op: F xid: 0x0009.003.0000568e
KDO Op code: URP ... ncol: 4 nnew: 2 size: 2
col 2: [ 2] c3 1f
col 3: [ 0]  NULL
```

预期（INSERT 示例）：

```
CHANGE #1 ... OP:5.1
undo record: KTB Redo ... op: Z
KDO Op code: DRP ... tabn: 0 slot: 6(0x6)
CHANGE #2 ... OP:11.2
KTB Redo op: 0x01 ... op: F xid: 0x0009.004.00005693
KDO Op code: IRP ... fb: --H-FL-- lb: 0x2 cc: 4
col 0: [ 3] c3 4b 64
col 1: [ 5] 41 4c 4c 45 4e
col 2: [ 2] c3 11
col 3: [ 2] c3 04
```

### 7.4 参考资料

- Oracle Core：基本数据改变（URP redo/undo dump 示例）
- Oracle Redo Log 二进制格式分析（文件头、DML、DDL）
- Redo Level 11 – Table Operation (DML)（IRP/DRP/URP 操作码与 dump）
- Oracle Undo 回滚机制解析（INSERT 的 undo 是反向 DRP 指令）
- [面试宝典：介绍下 Oracle 动态性能视图 V$PDBS](https://blog.csdn.net/chenoracle/article/details/150639384)
- [Oracle 19C CDB 和 PDB 常用命令详解](https://m.blog.csdn.net/tuning_optmization/article/details/108254774)
- [Oracle 12C R2 的 CDB 与 PDB 简单管理操作](https://m.blog.csdn.net/weixin_34504277/article/details/116341992)
- 仓库内文档：`documentation/user-manual/2.architecture-and-components.adoc`、`documentation/user-manual/3.output-format.adoc`

### 7.5 术语表

| 术语 | 含义 |
|---|---|
| LWN | Log Write Unit，一组连续写入的 redo 块 |
| KTB | Kernel Transaction Block 相关 redo（事务/ITL/undo 头） |
| KDO | Kernel Data Operation，行级操作 redo 头 |
| KDO op | 行操作类型：IRP 插入 / DRP 删除 / URP 更新 / ORP 覆盖 / LKR 锁定… |
| opc | 0x0501 记录内 ktub 携带的子操作码（0x0A16 / 0x0B01 / 0x1A01 / 0x0E08） |
| op key | `(opCode1 << 16) | opCode2`，事务块内用于 flush 分派的 32 位键 |
| supp log | 补充日志段，记录主键/键列的前后像，满足行识别需求 |
| FB_L / FB_F / FB_H | 行片标志：Last / First / Has header |
