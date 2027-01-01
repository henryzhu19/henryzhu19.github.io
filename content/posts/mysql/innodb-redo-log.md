---
title: "庖丁解 InnoDB 之 REDO Log（源码整理版）"
date: 2026-12-29T00:23:35+08:00
lastmod: 2026-12-29T00:23:35+08:00
draft: false
categories: ["MySQL"]
tags: ["InnoDB", "Redo Log", "MySQL", "源码"]
series: ["庖丁解 MySQL 源码整理"]
order: 4
ShowToc: false
---
> **文档编号：v4**
>
> 源码基线：MySQL **26.10.0 Innovation** trunk（本仓库 [MYSQL_VERSION:1-6](MYSQL_VERSION#L1-L6)，上一 LTS 为 9.7.0）
>
> 整理骨架：CatKang《庖丁解InnoDB之REDO LOG》（2020-02-27，基于 MySQL 8.0）。本文沿用原文的章节顺序与核心论点，逐节回到本仓库源码重新核对，并补充当前 trunk 的结构体、常量、布局、函数调用链与行号证据。
>
> v2 说明：每个章节改为“**先一句话通俗理解 → 再拆机制 → 最后落到源码**”的叙述顺序；新增 REDO 全景速览图；Mermaid 流程图统一手绘风与语义配色，时序图采用同色系配色（`handDrawn` 仅作用于 flowchart）。
>
> v3 说明：在“全景速览”之后新增[第 0 章：一条 SQL 的 REDO 之旅](#0-一条-sql-的-redo-之旅通俗例子)，用一条 `UPDATE` 先串起整体流程直觉，不涉及源码；后续章节再逐步展开实现细节。
>
> v4 说明：新增[第 8 章：延伸问答——REDO 与 Binlog 的职责边界](#8-延伸问答redo-与-binlog-的职责边界)，解释 redo 在运行时的作用、binlog 为什么不能替代 redo 做崩溃恢复，以及两者在 2PC 恢复中的配合。
>
> 阅读约定：
> - 文内形如 `[log0buf.cc:890-925](storage/innobase/log/log0buf.cc#L890-L925)` 的链接指向本仓库源码；行号以当前工作区为准，升级后可能漂移，请以函数名为准。
> - 代码块均为源码**节选**，有省略时会显式标注；中文注释为本文添加。
> - 原文基于 MySQL 8.0；本仓库为 26.10.0 trunk，其中 Redo Log 已升级为 MySQL 8.0.30 引入的新文件格式/容量管理体系。能由当前源码直接验证的差异集中汇总在[附录 A](#附录-a-版本差异速查)。

| 版本 | 日期 | 变更摘要 |
| --- | --- | --- |
| v1 | 2026-12-23 | 按 CatKang 原文目录重建 REDO Log 专题文档；基于 MySQL 26.10.0 trunk 源码补充记录格式、Log Block/Segment 布局、新文件格式、写入链路、Checkpoint 回收机制与 8.0→trunk 差异速查 |
| v2 | 2026-12-28 | 全文按“先通俗理解、再源码落地”重排每一节；新增 REDO 全景速览图；统一美化全部 Mermaid 图并保留原有源码证据 |
| v3 | 2026-12-28 | 新增“0. 一条 SQL 的 REDO 之旅（通俗例子）”：以一条 `UPDATE` 串起改内存页、写 redo、提交落盘、脏页刷盘、Checkpoint 回收与崩溃恢复的完整流程 |
| v4 | 2026-12-28 | 新增“8. 延伸问答：REDO 与 Binlog 的职责边界”：说明 redo 不只用于崩溃恢复、binlog 为何不能替代 redo 做页级恢复，以及两者在 2PC 恢复中的配合 |

---

## 目录

- [全景速览：把 REDO 当成一本“改动流水账”](#全景速览把-redo-当成一本改动流水账)
- [0. 一条 SQL 的 REDO 之旅（通俗例子）](#0-一条-sql-的-redo-之旅通俗例子)
- [1. 为什么需要记录 REDO](#1-为什么需要记录-redo)
- [2. 需要什么样的 REDO](#2-需要什么样的-redo)
- [3. REDO 中记录了什么内容](#3-redo-中记录了什么内容)
  - [3.1 作用于 Page 的 REDO](#31-作用于-page-的-redo)
  - [3.2 作用于 Space 的 REDO](#32-作用于-space-的-redo)
  - [3.3 提供额外信息的 Logic REDO](#33-提供额外信息的-logic-redo)
- [4. REDO 是如何组织的](#4-redo-是如何组织的)
  - [4.1 逻辑 REDO 层](#41-逻辑-redo-层)
  - [4.2 物理 REDO 层](#42-物理-redo-层)
  - [4.3 文件层](#43-文件层)
- [5. 如何高效地写 REDO](#5-如何高效地写-redo)
  - [5.1 REDO 产生](#51-redo-产生)
  - [5.2 写入 InnoDB Log Buffer](#52-写入-innodb-log-buffer)
  - [5.3 写入 Page Cache](#53-写入-page-cache)
  - [5.4 刷盘](#54-刷盘)
  - [5.5 唤醒用户线程](#55-唤醒用户线程)
- [6. 如何安全地清除 REDO](#6-如何安全地清除-redo)
  - [6.1 Checkpoint 位置的两条约束](#61-checkpoint-位置的两条约束)
  - [6.2 Checkpointer 线程：何时写、写到哪](#62-checkpointer-线程何时写写到哪)
  - [6.3 回收文件：`log_files_governor`](#63-回收文件log_files_governor)
- [7. 总结](#7-总结)
  - [7.1 三层数据组织](#71-三层数据组织)
  - [7.2 LSN 家族与写入流水线](#72-lsn-家族与写入流水线)
  - [7.3 与原文概念对照](#73-与原文概念对照)
- [8. 延伸问答：REDO 与 Binlog 的职责边界](#8-延伸问答redo-与-binlog-的职责边界)
  - [8.1 REDO 不只是“崩溃后用的日志”](#81-redo-不只是崩溃后用的日志)
  - [8.2 为什么 Binlog 不能做崩溃恢复？](#82-为什么-binlog-不能做崩溃恢复)
  - [8.3 Binlog 在崩溃恢复中的真实角色](#83-binlog-在崩溃恢复中的真实角色)
  - [8.4 一句话总结](#84-一句话总结)
- [附录 A 版本差异速查](#附录-a-版本差异速查)
- [附录 B 源码索引](#附录-b-源码索引)
- [参考](#参考)

---

## 全景速览：把 REDO 当成一本“改动流水账”

先不用急着记结构体。把 InnoDB 想象成在**草稿纸（Buffer Pool）**上改数据、改完再誊到**正式档案（磁盘数据页）**：

- 草稿纸比正式档案新的时候，如果突然断电，没誊过去的修改就丢了；
- 与其每次改一个字段就立刻写正式档案，不如先在旁边记一本**改动流水账（Redo Log）**：改了什么页、页里哪一处、改成什么；
- 这本流水账写起来连续、便宜；只要它没丢，重启后就能照着它把草稿纸上的修改补回来；
- 流水账写满后不能随便撕，只有确认“这一页之前的变化已经落到正式档案”之后，前面的旧账才可以清掉（Checkpoint）。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":7,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":26,"rankSpacing":38,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    START(["SQL / DDL / 恢复操作"]):::startEnd
    subgraph S1["① 产生：改页时顺手记账（§5.1）"]
        direction LR
        MTR["mtr：一次原子修改<br/><small>改 Buffer Pool 页 + 收集多条 redo</small>"]:::action
        MARK{"mtr 内有几条日志？"}:::decision
        ONE["单条：类型字节或上<br/>MLOG_SINGLE_REC_FLAG"]:::action
        MANY["多条：末尾追加<br/>MLOG_MULTI_REC_END"]:::action
        DIRTY["给页打脏标记<br/><small>oldest_modification = 第一次修改的 LSN<br/>newest_modification = 最后一次修改的 LSN</small>"]:::muted
        MTR --> MARK
        MARK -->|"1 条"| ONE --> DIRTY
        MARK -->|"多条"| MANY --> DIRTY
    end
    subgraph S2["② 暂存与落盘：一条环形流水线（§5.2–§5.5）"]
        direction LR
        RSV["占号<br/><small>sn.fetch_add(len) 预留一段 LSN</small>"]:::action
        CPY["抄写<br/><small>按 LSN 取模写入 Log Buffer</small>"]:::action
        LNK["报到完成<br/><small>recent_written 记下这段已写完</small>"]:::key
        WR["log_writer<br/><small>补块头/校验和 → Page Cache → write_lsn</small>"]:::action
        FL["log_flusher<br/><small>fsync → flushed_to_disk_lsn</small>"]:::action
        NT["notifier / 事件槽<br/><small>叫醒等待中的提交线程</small>"]:::key
        RSV --> CPY --> LNK --> WR --> FL --> NT
    end
    subgraph S3["③ 刷页与回收：确认刷盘后才能擦掉旧账（§6）"]
        direction LR
        CK["log_checkpointer<br/><small>算安全水位，交替写两个 Checkpoint Header</small>"]:::key
        PF["page cleaner<br/><small>刷脏页前确认 redo 已持久到 newest LSN</small>"]:::danger
        GOV["log_files_governor<br/><small>回收 checkpoint 之前的旧文件，维持容量</small>"]:::action
        PF --> GOV
        CK -->|"checkpoint 推进后旧文件可回收"| GOV
    end
    REC(["崩溃重启：从最大合法 checkpoint_lsn 重放"]):::startEnd
    DONE(["事务提交返回 / 数据持久化"]):::startEnd
    START --> MTR
    DIRTY --> RSV
    NT --> DONE
    DIRTY --> PF
    CK --> REC
    GOV -.->|"文件就绪"| REC
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef decision fill:#fff8e1,stroke:#ef6c00,color:#e65100,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
    classDef muted fill:#eceff1,stroke:#78909c,color:#37474f,stroke-width:1.5px;
    style S1 fill:#f4faf5,stroke:#81c784,stroke-width:1.2px;
    style S2 fill:#f4f8fd,stroke:#64b5f6,stroke-width:1.2px;
    style S3 fill:#fffaf2,stroke:#ffb74d,stroke-width:1.2px;
```

> 接下来的第 0 章先用一条 SQL 把整体流程串一遍，不涉及源码；第 1–3 章回答“**记什么、为什么这么记**”，第 4 章回答“**怎么排成一条流水线**”，第 5–6 章回答“**怎么写进去、怎么安全擦掉**”。每节开头都有一句“一句话理解”，赶时间可以只读这些句子和表格。

---

## 0. 一条 SQL 的 REDO 之旅（通俗例子）

先不急着看结构体和函数，用一条最常见的更新语句，把 Redo 从产生到恢复的完整流程走一遍：

```sql
-- account 表：id 是主键，id=1 的余额原来是 1000
UPDATE account SET balance = balance - 100 WHERE id = 1;
COMMIT;
```

最终效果是：**id=1 的那条记录从 1000 变成 900**。但 InnoDB 不会立刻去改磁盘上的数据文件，而是走下面这条流水线。

### 0.1 先找到要改的数据页

InnoDB 先在内存的 **Buffer Pool** 里找到 id=1 所在的聚簇索引页。如果这一页还不在内存里，就先把磁盘上的页读进来。

此时这张页只是“内存里的草稿纸”，磁盘上的正式数据还是旧值。

### 0.2 改内存页，同时写一条“改动小票”

InnoDB 不会直接裸改页，而是把这次修改包进一个 **mtr（mini-transaction）**：

- 把页里 id=1 的余额从 1000 改成 900；
- 同时生成一条 redo 记录，大意是：“**某个表空间的第 N 页，某条记录里的余额字段改成了 900**”；
- 如果这次操作动了多个地方（比如还要改页头、更新辅助信息），这些小票会打成一组，要么整组生效，要么整组不生效。

这时发生两件事：

- 内存里的页变成**脏页**；
- 这个页会记下两个位置：**它最早是从哪个日志位置开始变脏的**、**它最新改到了哪个日志位置**。

### 0.3 把 redo 放进内存里的环形账本

redo 不会每条都直接写磁盘，而是先进入 **Log Buffer**，可以理解成一条环形传送带：

- 多个事务可以同时往上面写，各自先“占一段位置”，再往自己的位置里抄内容；
- 写完的人打个“我这段完成了”的标记；
- 后台的 **writer** 只把“从最早位置开始、连续都写完”的那一段，补上块头、块尾和校验信息，写进操作系统的文件缓存。

注意：写到操作系统缓存还不等于真正落盘。

### 0.4 提交时，等 redo 真正落盘

`COMMIT` 默认情况下会等 **flusher** 把 redo `fsync` 到磁盘，然后才告诉客户端“提交成功”。

所以事务返回成功时，实际状态是：

| 位置 | 状态 |
| --- | --- |
| 内存数据页 | 已经是 900（脏页） |
| 磁盘数据页 | 可能还是 1000 |
| Redo 日志 | **已经持久化，丢了也能恢复** |

这就是 WAL 的核心：**先保证账本落盘，再慢慢改正式档案**。

### 0.5 脏页之后再慢慢刷盘

内存里的脏页不会马上写回磁盘，page cleaner 会在合适的时候批量刷。

但刷之前有一条规矩：

> 如果这个页最新改到的日志位置是 L，那么 L 之前的 redo 必须已经在磁盘上，才能把这个页写回磁盘。

否则就会出现“数据页已经是新值，但保护它的 redo 丢了”的危险情况。

### 0.6 Checkpoint 推进，旧 redo 才能回收

Redo 文件也不是无限大的，需要循环回收。

`checkpointer` 会不断计算一个安全位置：**这个位置之前的脏页都已经刷盘、都已经登记好，并且对应的 redo 也已经落盘**。这个位置就是 **Checkpoint**。

Checkpoint 之前的 redo，恢复时已经用不到了，后台的 governor 就可以回收这些旧文件，腾出空间给新 redo。

### 0.7 如果这时候断电会怎样？

分几种情况看：

- **redo 还没落盘、COMMIT 也没返回**：客户端没收到成功，事务可以当作没提交，恢复时不需要这条修改。
- **redo 已经落盘、COMMIT 已经返回，但数据页还没刷盘**：重启后会从最近的 Checkpoint 开始重放 redo，把 id=1 的余额重新改成 900。
- **恢复过程中又断电**：页头会记录“这一页已经应用到哪个日志位置”，已经吸收过的 redo 直接跳过，不会把 1000 再减一次变成 800。

### 0.8 一句话总结

`UPDATE` 修改的是内存页，**redo 是一本按顺序记录的改动流水账**；提交时先把流水账落盘，数据页可以晚点再刷；崩溃后从最近的 Checkpoint 开始照着流水账补作业，确认都补完了，前面的旧流水账才能安全回收。

有了这个整体印象，下面第 1 章开始回答“为什么非要这么设计”，并逐节回到当前源码验证细节。

---

## 1. 为什么需要记录 REDO

> **一句话理解**：数据页先在内存里改，磁盘上的正式文件晚点再追；中间万一断电，就靠 Redo 这本“改动流水账”把没来得及写回磁盘的修改重新做一遍。

先看没有 Redo 会怎样：InnoDB 为了读写性能，把数据页缓存在内存中的 **Buffer Pool** 里；对数据的修改先发生在内存页上，脏页的刷盘可以延迟、合并、批量进行。只要内存页比磁盘新，进程或机器崩溃就会丢失这部分修改。

有了 Redo，规则变成两条：

1. **先记账，后改正式档案**：修改页之前，先把“对页做了什么修改”记录到 Redo Log；
2. **账本没落盘，就不许正式档案抢先落盘**：即 **WAL（Write Ahead Log）**。`buf_flush_write_block_low()` 在真正写页前，会强制把 redo 持久化到该页的 `newest_modification` LSN 之后（[buf0flu.cc:971-994](storage/innobase/buf/buf0flu.cc#L971-L994)）。

这样既保住了 **原子性（A）** 和 **持久性（D）**，又不用为每次修改付出随机写数据页的代价：崩溃重启时，从最近的 **Checkpoint LSN** 开始重放 Redo Log，把数据页恢复到崩溃前的一致状态（`recv_recovery_from_checkpoint_start()`，[log0recv.cc:2387](storage/innobase/log/log0recv.cc#L2387)）。

源码里的架构文档也是这么定义的（[log0log.cc:143-222](storage/innobase/log/log0log.cc#L143-L222)）：

> The redo log is a write ahead log of changes applied to contents of data pages. It provides durability for all changes applied to the pages. In case of crash, it is used to recover modifications to pages that were modified but have not been flushed to disk.
>
> Every change to content of a data page must be done through a mini-transaction (so called mtr - mtr_t), which in mtr_commit() writes all its log records to the redo log.

“先写 redo 再刷页”在源码里的两条支撑：

1. **每个修改数据页的 mtr 提交时**，会把日志写入 Redo Log 并给页打上 LSN 区间：页的 `oldest_modification` 记为第一次修改时的 `start_lsn`，`newest_modification` 记为最后一次修改的 `end_lsn`（[buf0buf.h:1353-1378](storage/innobase/include/buf0buf.h#L1353-L1378)、[log0buf.cc:333-365](storage/innobase/log/log0buf.cc#L333-L365)）。脏页靠这两个 LSN 进入 flush list。
2. **刷脏页前**，`buf_flush_write_block_low()` 用 `newest_modification` 作为目标 LSN，若尚未落盘则调用 `ib::redo::handler->persist_smaller_than(..., FULLY_PERSISTED, Origin::PAGE_FLUSHING)`（[buf0flu.cc:971-994](storage/innobase/buf/buf0flu.cc#L971-L994)），最终走到 `log_write_up_to()`（[log0handler.cc:476-491](storage/innobase/log/log0handler.cc#L476-L491)）。这保证了：**数据页落盘时，保护它的 redo 一定已经在磁盘上**。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":11,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":26,"rankSpacing":38,"padding":10,"htmlLabels":true}}}%%
flowchart LR
    MTR["mtr 修改 Buffer Pool 数据页<br/><small>页变脏：oldest / newest LSN</small>"]:::action
    LB["redo 记录写入 Log Buffer<br/><small>只是内存里的环形账本</small>"]:::action
    WD["log_writer：写系统 Page Cache<br/><small>推进 write_lsn</small>"]:::action
    FD["log_flusher：fsync<br/><small>推进 flushed_to_disk_lsn</small>"]:::key
    COMMIT(["事务提交返回"]):::startEnd
    PF["允许脏页落盘<br/><small>写页前要求 redo 已持久到 newest LSN</small>"]:::danger
    CRASH["崩溃重启"]:::danger
    RC(["从 checkpoint_lsn 开始重放 redo<br/>恢复页到一致状态"]):::startEnd
    MTR --> LB --> WD --> FD
    FD --> COMMIT
    FD --> PF
    WD -.->|"掉电 / OS 崩溃"| CRASH
    FD -.->|"redo 未落盘"| CRASH
    CRASH --> RC
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
```

崩溃恢复阶段，InnoDB 读页时会检查页上的 `FIL_PAGE_LSN`：只有 `recv->start_lsn >= page_lsn` 的 redo 记录才会被应用到页上（[log0recv.cc:1652](storage/innobase/log/log0recv.cc#L1652)、[log0recv.cc:1715-1727](storage/innobase/log/log0recv.cc#L1715-L1727)），应用后把页的 newest LSN 推进到这批 redo 的 `end_lsn` 并重新登记为脏页（[log0recv.cc:1767-1778](storage/innobase/log/log0recv.cc#L1767-L1778)）。这就是[第 2 章](#2-需要什么样的-redo)要解释的“幂等”。

---

## 2. 需要什么样的 REDO

> **一句话理解**：好的流水账要同时满足三件事——**写得省**（别拖慢提交）、**重复照做也不出错**（崩溃后分不清哪些做过）、**能拆开并行补**（重启恢复要快）。

原文提出的三个约束，翻译成大白话和源码设计分别是：

| 约束 | 通俗理解 | 源码里的做法 |
| --- | --- | --- |
| **数据量尽量少** | 流水账在提交的关键路径上，每多写 1 个字节，吞吐和延迟都要买单 | 页内按**逻辑方式**记录变化：只记“第几个字段、多长、新值是什么”，或只记函数编号和参数 |
| **重放必须幂等** | 崩溃时不知道哪些页已经刷盘、已经包含哪条记录；同一条账重复做一遍不能把结果改坏 | 每条 redo 有全局递增的 **LSN**；页头 `FIL_PAGE_LSN` 相当于页自己的“已处理到第几号”印章；恢复时跳过 `rec_lsn < page_lsn` 的记录 |
| **按 Page 组织，便于并发重放** | 重启后可以多线程一起补作业，但前提是每个人只改自己的那本练习册 | 日志按 **(Space ID, Page Number)** 定位页；恢复时同一页的记录聚在一起处理 |

把这三条合起来，就是 **Physiological Logging（物理-逻辑日志）**：

- **“物理”在页这一级**：先说清楚改哪个表空间的哪一页，所以恢复时能按页并行；
- **“逻辑”在页内部**：不把整页新旧内容都抄一遍，只写页内哪个位置变成了什么，或者执行了哪个自包含操作。

打个比方：搬迁仓库时，不用把整个仓库拍照重印，只需要写“**3 号仓、第 5 排货架，把 A 换成 B**”——地址是物理的，货架内的动作是逻辑的。

源码文档说明（[log0log.cc:161-170](storage/innobase/log/log0log.cc#L161-L170)）：大部分修改通过 `mlog_write_ulint()` 等写“偏移 + 新值”，一些页级操作则只把函数编号与参数写入 redo（例如 `trx_undo_header_create()` 这类自包含的页变换函数），以此减小日志体积。

原文给出的 `MLOG_REC_UPDATE_IN_PLACE` 示例可以抽象成：

```text
(Type, Space ID, Page Number, Record Offset, (Field 1, Value 1) ... (Field i, Value i) ...)
```

本仓库 trunk 中的实际格式更复杂一些（含索引元数据、系统列与 flags，详见 [3.1](#31-作用于-page-的-redo)），但“Page 定位 + 页内逻辑修改”的本质一致。

Physiological Logging 有两个副作用需要额外兜底，否则“便宜”和“可重复”会落空：

**1）先保证页本身是完整的：Doublewrite（防止“半新半旧”的撕裂页）**

一个页默认 16KB，而文件系统/磁盘通常只保证 4KB 写入的原子性。如果刷脏页刷到一半断电，磁盘上可能出现“前半页是新的、后半页是旧的”的**撕裂页（torn page）**——这时拿一条“页内偏移修改”的 redo 去套，只会越修越乱。

InnoDB 用 **Doublewrite Buffer** 解决：刷脏页时先把整页写一份到 doublewrite 区域，再写回数据文件；恢复时若发现数据页损坏，就从 doublewrite 里找回完整的那一版（`buf_flush_write_block_low()` 中调用 `dblwr::write()`，[buf0flu.cc:1031](storage/innobase/buf/buf0flu.cc#L1031)；接口与模式见 [buf0dblwr.h:42-60](storage/innobase/include/buf0dblwr.h#L42-L60)、[buf0dblwr.h:298-340](storage/innobase/include/buf0dblwr.h#L298-L340)）。可以理解为：**先留一张完整备份照，再动正式档案**，这样重放 redo 时总能找到一个合法的页版本。

**2）重复重放不能做两遍：LSN 与页头 `FIL_PAGE_LSN`**

LSN 像流水账的连续编号，而页头的 `FIL_PAGE_LSN` 像这页盖的“我已经吸收到第几号”的章：

- 每次修改页的 mtr 都会分配一段全局递增的 LSN 区间；
- 页刷盘时，`buf_flush_init_for_writing()` 把最新的 `newest_lsn` 写进页头 `FIL_PAGE_LSN`（[buf0flu.cc:758-840](storage/innobase/buf/buf0flu.cc#L758-L840)，关键行 [buf0flu.cc:824-831](storage/innobase/buf/buf0flu.cc#L824-L831)；常量 `FIL_PAGE_LSN = 16` 见 [fil0types.h:67](storage/innobase/include/fil0types.h#L67)）；
- 恢复时读到该页的 `page_lsn`，**只应用 `recv->start_lsn >= page_lsn` 的 redo 记录**（[log0recv.cc:1715-1727](storage/innobase/log/log0recv.cc#L1715-L1727)），相当于“号比我已经处理过的还旧，就跳过”；应用完后页的“已吸收 LSN”推进到 redo 批次的 `end_lsn`。

所以即便同一条 redo 被重放多次（例如崩溃发生在恢复过程中），也只是被页头的印章挡回去，不会把修改做两遍。

---

## 3. REDO 中记录了什么内容

> **一句话理解**：绝大多数 redo 记录 = **一张快递面单 + 一份页内改动说明书**；面单上写“什么类型、送到哪个页”，说明书里写“页里哪里改成什么”。还有两类特殊快递：一类改整个表空间（文件操作），另一类不送货、只给流水线打辅助标记。

先看“快递面单”的原料：Redo 记录的类型枚举是 `enum mlog_id_t`（[mtr0types.h:59-281](storage/innobase/include/mtr0types.h#L59-L281)）。按本仓库源码统计：

- 枚举共 **66** 个成员；
- 其中 19 个是带 `OBSOLETE_` 前缀的旧格式兼容/废弃类型（如 `OBSOLETE_MLOG_REC_INSERT_8027 = 9`）；
- `MLOG_SINGLE_REC_FLAG = 128` 是类型字节上的**标志位**而非记录类型，`MLOG_BIGGEST_TYPE` 是用于断言的别名哨兵；
- 当前**有效**的日志类型为 **45** 种（值域 1..76，中间有空洞）。

原文写作“到 MySQL 8.0 为止已有多达 65 种”，trunk 的类型集合在此基础上经历了 8.0.28/8.0.30 的格式演进（大量 compact 专用类型被 `OBSOLETE_*` 取代，新增了统一的 `MLOG_REC_INSERT` 等新编号）。

不管哪种类型，开头都长一个样：**类型 1 字节 + 变长压缩的 Space ID + 变长压缩的 Page Number**，这就是所有页级 redo 记录的**公共头**（[mtr0log.ic:140-162](storage/innobase/include/mtr0log.ic#L140-L162)）：

```cpp
// [mtr0log.ic:147-162] 节选（有省略）：所有页级 Redo Record 的公共头
static inline byte *mlog_write_initial_log_record_low(mlog_id_t type,
                                                      space_id_t space_id,
                                                      page_no_t page_no,
                                                      byte *log_ptr,
                                                      mtr_t *mtr) {
  ut_ad(type <= MLOG_BIGGEST_TYPE);
  mach_write_to_1(log_ptr, type);                       // 1 字节：记录类型
  log_ptr++;
  log_ptr += mach_write_compressed(log_ptr, space_id);  // 变长压缩：space id
  log_ptr += mach_write_compressed(log_ptr, page_no);   // 变长压缩：page no
  mtr->added_rec();
  return (log_ptr);
}
```

实际写页级日志时，通常调用 `mlog_write_initial_log_record()` / `mlog_write_initial_log_record_fast()`：后者直接从页帧的 `FIL_PAGE_ARCH_LOG_NO_OR_SPACE_ID` 和 `FIL_PAGE_OFFSET` 读出 Space ID 与 Page Number（[mtr0log.ic:165-201](storage/innobase/include/mtr0log.ic#L165-L201)），并会**跳过 doublewrite buffer 所在页**（`space == 0` 且页号落在 doublewrite 区域时不记 redo，[mtr0log.ic:189-198](storage/innobase/include/mtr0log.ic#L189-L198)）。解析侧是 `mlog_parse_initial_log_record()`（[mtr0log.cc:134-161](storage/innobase/mtr/mtr0log.cc#L134-L161)）。

按作用对象，可以把这些类型分为三大类：**改页的（3.1，占绝大多数）**、**改文件的（3.2）**、**打辅助的（3.3）**。

### 3.1 作用于 Page 的 REDO

> **一句话理解**：这是“送货到页”的普通快递——99% 的日志都在这里。按页的类型可细分为 Index Page、Undo Page、R-tree Page、Compressed Page、SDI Page、Ibuf Bitmap Page 等，常见代表如下：

| 类型 | 值 | 作用 | 写入位置 |
| --- | --- | --- | --- |
| `MLOG_1BYTE / 2BYTES / 4BYTES / 8BYTES` | 1 / 2 / 4 / 8 | 页内任意 1/2/4/8 字节的原地写 | `mlog_write_ulint()` / `mlog_write_ull()`（[mtr0log.cc:258-324](storage/innobase/mtr/mtr0log.cc#L258-L324)） |
| `MLOG_WRITE_STRING` | 30 | 页内字符串写 | `mlog_log_string()`（[mtr0log.cc:347](storage/innobase/mtr/mtr0log.cc#L347)） |
| `MLOG_REC_INSERT` | 67 | 索引页插入记录 | `page0cur.cc`（[page0cur.cc:983](storage/innobase/page/page0cur.cc#L983) 起） |
| `MLOG_REC_CLUST_DELETE_MARK` | 68 | 聚簇索引记录打删除标记 | `btr_cur_del_mark_set_clust_rec()` |
| `MLOG_REC_DELETE` | 69 | 删除索引页记录 | `page_cur_delete_rec()` |
| `MLOG_REC_UPDATE_IN_PLACE` | 70 | 原地更新记录（字段长度不变） | `btr_cur_update_in_place_log()`（[btr0cur.cc:3133-3181](storage/innobase/btr/btr0cur.cc#L3133-L3181)） |
| `MLOG_PAGE_CREATE` / `MLOG_COMP_PAGE_CREATE` | 19 / 37 | 创建索引页 | `btr_page_create()` 等 |
| `MLOG_PAGE_REORGANIZE` / `MLOG_ZIP_PAGE_REORGANIZE` | 72 / 73 | 页重组 | `btr_page_reorganize()` 等 |
| `MLOG_UNDO_INSERT` / `MLOG_UNDO_INIT` / `MLOG_UNDO_HDR_CREATE` 等 | 20..25 | Undo Page 上的记录、页初始化、日志头创建/复用 | Undo 子系统（详见 Undo 篇） |

其中 `MLOG_1BYTE/2BYTES/4BYTES/8BYTES` 的页内格式最直观：在公共头之后是 **2 字节页内偏移 + 变长压缩的新值**（[mtr0log.cc:284-295](storage/innobase/mtr/mtr0log.cc#L284-L295)、[mtr0log.cc:312-323](storage/innobase/mtr/mtr0log.cc#L312-L323)）。

#### 示例：`MLOG_REC_UPDATE_IN_PLACE` 在 trunk 中的真实记录内容

> 通俗地说：这条日志在说“**把某页的某条记录原地改成下面的字段新值**”。但 trunk 里它比原文示意图多了两样东西——**索引结构说明**（让恢复时不用查数据字典也能读懂记录）和**系统列的新值**（事务 ID、回滚指针）。

原文的图把它简化成 `Type + Space ID + Page Number + Record Offset + Update Field Count + (Field Number, Length, Data)...`。在本仓库 trunk 中，这条记录由 `btr_cur_update_in_place_log()`（[btr0cur.cc:3133-3181](storage/innobase/btr/btr0cur.cc#L3133-L3181)）生成，像一份“按顺序填写的表单”，实际由以下几段组成：

| 顺序 | 内容 | 编码方式 | 源码位置 |
| --- | --- | --- | --- |
| 1 | 公共头：`type=70`、`space_id`、`page_no` | 1 字节 + 两个变长压缩 | [mtr0log.ic:147-162](storage/innobase/include/mtr0log.ic#L147-L162) |
| 2 | **索引元数据**：index log version、index flag（instant/versioned/compact）、列数、每个字段的 `fixed_len / NOT_NULL` | 由 `mlog_open_and_write_index()` 写出 | [mtr0log.cc:704-859](storage/innobase/mtr/mtr0log.cc#L704-L859)（辅助函数 [mtr0log.cc:503-660](storage/innobase/mtr/mtr0log.cc#L503-L660)） |
| 3 | `flags`（1 字节，如 `BTR_KEEP_SYS_FLAG`） | 原始 1 字节 | `btr_cur_update_in_place_log()` |
| 4 | 系统列：聚簇索引写 `trx_id 位置(压缩) + roll_ptr(7B) + trx_id(压缩)`；二级索引写 3 个哑值 0 | 见 `row_upd_write_sys_vals_to_log()` | [row0upd.cc:558-573](storage/innobase/row/row0upd.cc#L558-L573) |
| 5 | `Record Offset` | **原始 2 字节** `page_offset(rec)` | `btr_cur_update_in_place_log()` |
| 6 | Update Vector：`info_bits`(1B) + 变长压缩的 `n_fields` + 每个字段 `field_no(压缩) + len(压缩) + data` | 见 `row_upd_index_write_log()` | [row0upd.cc:603-680](storage/innobase/row/row0upd.cc#L603-L680) |

解析侧 `btr_cur_parse_update_in_place()`（[btr0cur.cc:3184](storage/innobase/btr/btr0cur.cc#L3184)）严格按上面的顺序读回：`flags` → `row_upd_parse_sys_vals()`（[row0upd.cc:578-600](storage/innobase/row/row0upd.cc#L578-L600)）→ 2 字节记录偏移 → `row_upd_index_parse()`（[row0upd.cc:683-754](storage/innobase/row/row0upd.cc#L683-L754)），然后若未带 `BTR_KEEP_SYS_FLAG` 就先恢复记录的系统列，再调用 `row_upd_rec_in_place()` 应用字段新值。分派入口在 `log0redo.cc` 的 `case MLOG_REC_UPDATE_IN_PLACE`（[log0redo.cc:541-552](storage/innobase/log/log0redo.cc#L541-L552)）。

```text
MLOG_REC_UPDATE_IN_PLACE（trunk 实际布局，逻辑示意）
┌────────┬──────────────┬──────────────────────────────────────────────┐
│ type   │ space_id     │ page_no │ index metadata │ flags │ sys vals │
│ 1B=70  │ compressed   │ compressed │ (索引结构描述) │  1B   │ 可变     │
├────────┴──────────────┴─────────┴────────────────┴───────┴──────────┤
│ rec_offset(2B) │ info_bits(1B) │ n_fields │ field_no, len, data ...  │
└───────────────────────────────────────────────────────────────────────┘
```

为什么需要“索引元数据”？因为恢复时只有 redo 与页，不能依赖数据字典里一定存在对应的 `dict_index_t`。`mlog_open_and_write_index()` 把恢复应用这条记录所需的索引结构（字段数、固定长度、是否 compact、instant/versioned 信息）一并写进日志，解析侧用 `parse_index()`（[log0redo.cc:878-899](storage/innobase/log/log0redo.cc#L878-L899)）构造“轻量索引对象”来解析与 `row_upd_rec_in_place()` 应用。这是 trunk 与原文简化图的最大差别，详见[附录 A](#附录-a-版本差异速查)。

### 3.2 作用于 Space 的 REDO

> **一句话理解**：这类不是“改某一页的某个字段”，而是“**对一整个表空间文件做操作**”——建文件、改名、删文件、扩文件；所以 Page Number 恒写 0。可以把它们看成档案管理员层面的指令，而不是修改某页内容。

当前 trunk 中的空间级类型：

| 类型 | 值 | 含义 |
| --- | --- | --- |
| `MLOG_FILE_CREATE` | 33 | 创建表空间文件 |
| `MLOG_FILE_RENAME` | 34 | 重命名表空间文件 |
| `MLOG_FILE_DELETE` | 35 | 删除表空间文件 |
| `MLOG_INDEX_LOAD` | 61 | 声明某索引在不逐页写 redo 的情况下被批量加载（恢复时特殊处理） |
| `MLOG_FILE_EXTEND` | 65 | 扩展表空间文件（offset + size） |

写入函数是 `fil_op_write_log()`（[fil0fil.cc:4130-4184](storage/innobase/fil/fil0fil.cc#L4130-L4184)）：公共头之后，**CREATE** 先写 4 字节 `flags`，再写 2 字节文件名长度 + 以 `\0` 结尾的文件名；**RENAME** 依次写旧文件名、新文件名（各自 2 字节长度 + 字符串）；**DELETE** 只写文件名。`MLOG_FILE_EXTEND` 由 `fil_op_write_space_extend()`（[fil0fil.cc:4536-4565](storage/innobase/fil/fil0fil.cc#L4536-L4565)）写 8 字节 offset + 8 字节 size。

```text
MLOG_FILE_CREATE：type(33) | space_id | page_no=0 | flags(4B) | name_len(2B) | name + '\0'
MLOG_FILE_RENAME：type(34) | space_id | page_no=0 | old_len(2B) | old_name | new_len(2B) | new_name
MLOG_FILE_DELETE：type(35) | space_id | page_no=0 | name_len(2B) | name
MLOG_FILE_EXTEND：type(65) | space_id | page_no=0 | offset(8B) | size(8B)
```

恢复侧在 `log0redo.cc` 中通过 `is_space_record()`（[log0redo.cc:848-870](storage/innobase/log/log0redo.cc#L848-L870)）把这几类交给 `fil_tablespace_redo_create/rename/delete/extend`（[fil0fil.cc:9470](storage/innobase/fil/fil0fil.cc#L9470)、[fil0fil.cc:9511](storage/innobase/fil/fil0fil.cc#L9511)、[fil0fil.cc:9618](storage/innobase/fil/fil0fil.cc#L9618)、[fil0fil.cc:9769](storage/innobase/fil/fil0fil.cc#L9769)），而不再走“读页 → 应用页记录”的路径（`Redo_applier::Impl::apply()` 中有断言确保 space 记录不会进入页应用，[log0redo.cc:121-127](storage/innobase/log/log0redo.cc#L121-L127)）。

与原文“文件操作结束后才记录 redo”的说法略有不同：在本仓库中，重命名是**先写 redo 再真正重命名**（`fil_name_write_rename()` 的注释明确写着“write the redo log record ... Note: A checkpoint can take place here too before we have physically renamed the file”，[fil0fil.cc:4511-4527](storage/innobase/fil/fil0fil.cc#L4511-L4527)）。恢复逻辑因此需要把这几类记录当作检查/驱动文件状态的特殊逻辑处理，而不是当作页修改。这一点记录在[附录 A](#附录-a-版本差异速查)。

### 3.3 提供额外信息的 Logic REDO

> **一句话理解**：这类记录不负责“把某个页改成什么样”，只负责**帮日志协议本身打辅助**——比如标记“这一组记录到此结束”、塞一条占位记录推进文件消费、或者记录表级动态元数据。它们像账本里的“分页线”和“备注”，不直接改数据页。

| 类型 | 值 | 作用 |
| --- | --- | --- |
| `MLOG_SINGLE_REC_FLAG` | 128（标志位） | OR 到类型字节最高位，表示整个 mtr 组只有这一条记录（无需 `MLOG_MULTI_REC_END`） |
| `MLOG_MULTI_REC_END` | 31 | 一个 mtr 组有多条记录时，追加在最后一条记录之后作为组结束标记 |
| `MLOG_DUMMY_RECORD` | 32 | 填充/占位记录（例如 files governor 为了推进文件消费而生成 dummy 记录） |
| `MLOG_TABLE_DYNAMIC_META` | 62 | 持久化动态元数据（表自增计数器等）变更 |
| `MLOG_TEST` | 66 | 单元测试专用 |

源码中的分组逻辑：

- `mtr_t::Command::prepare_write()`（[mtr0mtr.cc:673-713](storage/innobase/mtr/mtr0mtr.cc#L673-L713)）：如果 `m_n_log_recs <= 1`，把第一条记录的类型字节 OR 上 `MLOG_SINGLE_REC_FLAG`；否则在 `m_log` 末尾追加 `MLOG_MULTI_REC_END`。
- 恢复解析 `Redo_applier::Impl::parse_mtr()`（[log0redo.cc:81-119](storage/innobase/log/log0redo.cc#L81-L119)）：遇到带 `MLOG_SINGLE_REC_FLAG` 的记录或遇到 `MLOG_MULTI_REC_END` 即结束一个 mtr 组，从而保证“恢复时要么整组重放、要么整组跳过”。

`MLOG_DUMMY_RECORD` 在 trunk 还有一个新用途：`log_files_governor` 在需要更快消费当前日志文件（推进文件轮转）时，会周期性生成 `LOG_FILES_DUMMY_INTAKE_SIZE`（4KB）的 dummy redo（常量见 [log0constants.h:382-387](storage/innobase/include/log0constants.h#L382-L387)，调用见 [log0files_governor.cc:1373-1376](storage/innobase/log/log0files_governor.cc#L1373-L1376)）。

---

## 4. REDO 是如何组织的

> **一句话理解**：同一本流水账有三种“数页码”的方式——
> - **sn**：只数“正文写了多少字”，不管每页纸的页眉页脚，适合高并发抢位置；
> - **lsn**：把每页纸的页眉页脚也算进去的“块序列地址”，适合内存/磁盘按 512B 块定位；
> - **文件 offset**：在 lsn 基础上再加上每个分册自己的封面目录（2048B），适合对文件 `pread/pwrite`。

原文把 Redo 从上到下分为**逻辑 REDO 层、物理 REDO 层、文件层**。本仓库 trunk 仍然是这三层，但具体数据结构与文件管理在 8.0.30 之后有重大升级。

```text
逻辑 REDO 层（按 sn 索引） ： [record][record]... [record][record]...    ← mtr 记录组
        ↓ 每 496 字节数据 + 12B Block Header + 4B Block Trailer 组成 512B Log Block
物理 REDO 层（按 lsn 索引）： [块头|数据(496B)|块尾][块头|数据(496B)|块尾] ...
        ↓ 顺序写入若干个按需创建的 Redo 文件（每个文件以 4 个 Block 的 Header 区开始）
文件层（按文件内 offset 索引）： #innodb_redo/#ib_redo0, #ib_redo1, ...
```

### 4.1 逻辑 REDO 层

> **一句话理解**：这一层是流水账的**纯正文流**——多个不同类型的 Redo Record 首尾相连；`sn` 就是这条正文流的连续下标。

源码中文档的解释（[log0log.cc:198-209](storage/innobase/log/log0log.cc#L198-L209)）可以直接翻译成两组对照：

| 概念 | 数的是什么 | 通俗理解 |
| --- | --- | --- |
| **sn** | 只枚举“数据字节”，跳过每个 Log Block 的头尾字节 | 纯正文字数：稿纸的页眉页脚不占正文编号 |
| **lsn** | 枚举 log buffer / 文件中出现的所有字节（包括块头和块尾） | 含页眉页脚的总位置：每写 496B 正文，位置前进 512B |

具体字段与函数：

- `log_t::sn` 是当前已预留的数据字节总数（[log0sys.h:98-103](storage/innobase/include/log0sys.h#L98-L103)），`log_get_lsn(log)` 返回当前 lsn（[log0log.h:155-169](storage/innobase/include/log0log.h#L155-L169)）；
- 每次 mtr 提交，用自己的日志字节数 `len` 通过原子 `fetch_add` 扩大 `log.sn`，从而拿到独享的 sn 区间（见 [5.2](#52-写入-innodb-log-buffer)）。

sn 与 lsn 的换算就是原文给出的那段代码，本仓库完全一致（[log0log.h:74-90](storage/innobase/include/log0log.h#L74-L90)）：

```cpp
// [log0log.h:86-89] 逐字：sn -> lsn
// 每 496 字节正文占一个 512 字节块；余数部分再加上 12 字节块头偏移
constexpr inline lsn_t log_translate_sn_to_lsn(sn_t sn) {
  return sn / LOG_BLOCK_DATA_SIZE * OS_FILE_LOG_BLOCK_SIZE +
         sn % LOG_BLOCK_DATA_SIZE + LOG_BLOCK_HDR_SIZE;
}
```

其中 `OS_FILE_LOG_BLOCK_SIZE = 512`（[os0file.h:192](storage/innobase/include/os0file.h#L192)）、`LOG_BLOCK_HDR_SIZE = 12`、`LOG_BLOCK_TRL_SIZE = 4`、`LOG_BLOCK_DATA_SIZE = 512 - 12 - 4 = 496`（[log0constants.h:296-313](storage/innobase/include/log0constants.h#L296-L313)）。反向换算由 `log_translate_lsn_to_sn()` 完成（[log0log.h:95-122](storage/innobase/include/log0log.h#L95-L122)）。

补充：LSN 计数不是从 0 开始，`LOG_START_LSN = 16 * OS_FILE_LOG_BLOCK_SIZE = 8192`（[log0constants.h:152-159](storage/innobase/include/log0constants.h#L152-L159)），`LSN_MAX = (1ULL << 63) - 1`；`SN_LOCKED = 1ULL << 63` 用 sn 的最高位表示当前有线程持锁。

同一个 mtr 产生的多条 Redo Record 构成一个**组**（Record Group），保证“一次原子修改在账本里也连在一起”：

- 只有 1 条记录：类型字节带 `MLOG_SINGLE_REC_FLAG`；
- 多条记录：连续排列，最后跟一条 `MLOG_MULTI_REC_END`。

组内记录必须连续，才能保证恢复时原子地整组重放（[log0log.cc:172-196](storage/innobase/log/log0log.cc#L172-L196)）。逻辑层的“地址”由 `sn` 决定，物理层的“地址”由 `lsn` 决定，两者的差别只有每个 Block 的 16 字节开销。

### 4.2 物理 REDO 层

> **一句话理解**：内存里的正文最后要按磁盘喜欢的方式装订。InnoDB 把正文切成 **512 字节一页（Log Block）**：每页 12B 页眉写块号/长度等元信息，中间最多 496B 放正文，页尾 4B 放校验和；一条太长的记录可以跨两页（甚至更多页）接着放。

磁盘是块设备，InnoDB 用 **Log Block** 为最小写入单位组织日志。每个 Block 固定 512 字节（等于一个磁盘扇区）：
- `OS_FILE_LOG_BLOCK_SIZE` 实际位于 [os0file.h:192](storage/innobase/include/os0file.h#L192)；
- 头部 12 字节、尾部 4 字节、中间 496 字节为数据。

Block 的字节偏移与字段定义（[log0constants.h:247-313](storage/innobase/include/log0constants.h#L247-L313)，结构体 `Log_data_block_header` 与内联访问器见 [log0types.h:241-263](storage/innobase/include/log0types.h#L241-L263)、[log0files_io.h:462-654](storage/innobase/include/log0files_io.h#L462-L654)）：

| 块内偏移 | 大小 | 常量 | 字段 | 说明 |
| --- | --- | --- | --- | --- |
| 0 | 4 | `LOG_BLOCK_HDR_NO` | `hdr_no` | 块编号；按 1G 回绕（`LOG_BLOCK_MAX_NO`）。旧版本最高位是“一次 IO 首块”的 Flush Bit（`LOG_BLOCK_FLUSH_BIT_MASK = 0x80000000`），trunk 仍保留该位定义但仅用于屏蔽/兼容 |
| 4 | 2 | `LOG_BLOCK_HDR_DATA_LEN` | `data_len` | 本块已写到哪个偏移（含 12B 头）：0=空块（结束恢复）；512=满块；`(12, 508)`=最后一块不完整块。最高位 `0x8000` 为加密标志 |
| 6 | 2 | `LOG_BLOCK_FIRST_REC_GROUP` | `first_rec_group` | 本块中**第一个 mtr 记录组起点**的偏移（含块头）；0 表示本块没有组起点 |
| 8 | 4 | `LOG_BLOCK_EPOCH_NO` | `epoch_no` | 块所属 Epoch（按 `LOG_BLOCK_MAX_NO` 个块为一个 epoch 计数）；`<epoch_no, hdr_no>` 唯一标识一个 Block（8.0.30 新格式用来替代旧的 checkpoint_no 字段） |
| 12 | 496 | `LOG_BLOCK_DATA_SIZE` | log data | 真正存放 Redo Record 字节的区域 |
| 508 | 4 | `LOG_BLOCK_CHECKSUM` | checksum | 对 `[0, 508)` 计算的校验和（CRC32 或 `LOG_NO_CHECKSUM_MAGIC = 0xDEADBEEF`），写块前由 writer 计算写入 |

```text
512 字节 Log Block
┌────────────────────────────── 512 B ──────────────────────────────┐
│ hdr_no(4B) | data_len(2B) | first_rec_group(2B) | epoch_no(4B)     │ 12B Header
├────────────────────────────────────────────────────────────────────┤
│                    Redo 数据（最多 496 B）                            │
│   可以包含多个完整 Redo Record，也可以是一条记录的一部分                │
├────────────────────────────────────────────────────────────────────┤
│                     checksum(4B)                                     │ 4B Trailer
└────────────────────────────────────────────────────────────────────┘
```

几个源码要点：

1. **块内字段的语义**（文档 [log0write.cc:604-683](storage/innobase/log/log0write.cc#L604-L683)）：
   - `data_len` 包含 12 字节块头，所以满块写 `512`，不完整块写实际结束偏移；`log_block_get_data_len()` 读到的就是这个值（[log0files_io.h:495-504](storage/innobase/include/log0files_io.h#L495-L504)）。
   - `hdr_no` 由 LSN 推导：`1 + lsn/512 % LOG_BLOCK_MAX_NO`（[log0files_io.h:546-555](storage/innobase/include/log0files_io.h#L546-L555)）；`epoch_no` 由 `1 + lsn/512/LOG_BLOCK_MAX_NO` 推导（[log0files_io.h:537-544](storage/innobase/include/log0files_io.h#L537-L544)）。恢复时读到不连续的 `hdr_no`/错误的 `epoch_no` 就认为日志到尾巴（或读到了被复用的旧块）。
   - `first_rec_group` 只能由**写日志的用户线程**设置：记录组结束时若跨了块，由 `log_buffer_set_first_record_group()` 把组尾所在块（或下一块）头部填上组起点偏移（[log0buf.cc:1142-1172](storage/innobase/log/log0buf.cc#L1142-L1172)，文档 [log0buf.cc:239-243](storage/innobase/log/log0buf.cc#L239-L243) 与 [log0write.cc:219-231](storage/innobase/log/log0write.cc#L219-L231)）。`log_writer` 负责在写块前填 `hdr_no/data_len/epoch_no/checksum`（`log_data_block_header_serialize()`，[log0files_io.h:630-641](storage/innobase/include/log0files_io.h#L630-L641)）。
2. **Redo Record 可以跨 Block**：一个 496 字节的数据区放不下整条记录时，记录被拆到连续多个 Block 的数据区（每个 Block 头尾不参与放数据）。`log_buffer_write()` 在拷贝时逐块计算剩余数据字节 `left = 512 - 4 - offset`，写满当前块后跳过下一块的 12+4 字节继续（[log0buf.cc:970-1066](storage/innobase/log/log0buf.cc#L970-L1066)，关键行 [log0buf.cc:998-1010](storage/innobase/log/log0buf.cc#L998-L1010)）。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":17,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":24,"rankSpacing":36,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    subgraph B1["Log Block N（512B，前一块）"]
        direction LR
        H1["Header 12B<br/><small>hdr_no / data_len /<br/>first_rec_group / epoch_no</small>"]:::muted
        D1["data（496B 数据区）<br/><small>记录 A 的前半段 ⋯⋯</small>"]:::action
        T1["Trailer 4B<br/><small>checksum</small>"]:::muted
        H1 --> D1 --> T1
    end
    subgraph B2["Log Block N+1（512B，下一块）"]
        direction LR
        H2["Header 12B<br/><small>新的一块，块内偏移重新开始</small>"]:::muted
        D2["data（496B 数据区）<br/><small>记录 A 的后半段 + 记录 B 的开头</small>"]:::action
        T2["Trailer 4B<br/><small>checksum</small>"]:::muted
        H2 --> D2 --> T2
    end
    D1 -.->|"同一 Redo Record 跨块续写<br/>中间跳过 12B 头 + 4B 尾"| D2
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef muted fill:#eceff1,stroke:#78909c,color:#37474f,stroke-width:1.5px;
    style B1 fill:#f4f8fd,stroke:#64b5f6,stroke-width:1.2px;
    style B2 fill:#f4faf5,stroke:#81c784,stroke-width:1.2px;
```

Block 与物理文件的对应（由文件层决定）：Block 的 LSN 序列排除了文件头（每个文件开头的 `LOG_FILE_HDR_SIZE` 字节），文件中第 k 个数据 Block 对应 `lsn = file_start_lsn + k * 512`，文件内偏移为 `LOG_FILE_HDR_SIZE + k * 512`。

### 4.3 文件层

> **一句话理解**：文件层负责把这些 512B 的块装进**若干本分册**。原文的 8.0 是固定两个文件循环覆盖；trunk 改成了**按需创建 `#ib_redoN` 分册 + 一个总容量预算（`innodb_redo_log_capacity`）+ 后台 governor 回收旧分册**，每个分册开头还都有自己的封面、双份 checkpoint 书签和加密头。

#### 文件命名与容量

在本仓库的当前格式（`Log_format::CURRENT = VERSION_8_0_30`，[log0types.h:137-168](storage/innobase/include/log0types.h#L137-L168)）下：

- Redo 文件位于数据目录（或 `innodb_log_group_home_dir`）下的 `#innodb_redo/` 子目录，文件名 `#ib_redo0`、`#ib_redo1`、……（常量 `LOG_DIRECTORY_NAME` / `LOG_FILE_BASE_NAME`，[log0constants.h:72-80](storage/innobase/include/log0constants.h#L72-L80)；路径拼接函数 `log_directory_path()` / `log_file_name()` / `log_file_path()`，[log0files_io.cc:672-711](storage/innobase/log/log0files_io.cc#L672-L711)）。新建中的文件先以 `_tmp` 后缀存在，准备完成后改名去掉后缀（[log0files_io.cc:713-716](storage/innobase/log/log0files_io.cc#L713-L716)）。
- 旧格式（`PRE_8_0_30`：`ib_logfile0`、`ib_logfile1`……固定文件数、预创建、循环覆盖）在 trunk 中仅保留 `Log_files_ruleset` 枚举、旧文件名生成与格式校验（[log0types.h:170-190](storage/innobase/include/log0types.h#L170-L190)、[log0pre_8_0_30.cc:45-70](storage/innobase/log/log0pre_8_0_30.cc#L45-L70)），正常的读写/新建都走当前格式。原文描述的正是旧格式。

当前格式的容量由 **`innodb_redo_log_capacity`** 一个系统变量控制（`srv_redo_log_capacity`，默认 100MB，最小 `LOG_CAPACITY_MIN = 8MB`，最大 `LOG_CAPACITY_MAX = 512GB`，[ha_innodb.cc:22839-22844](storage/innobase/handler/ha_innodb.cc#L22839-L22844)、[log0constants.h:93-97](storage/innobase/include/log0constants.h#L93-L97)）：

- 目标文件数 `LOG_N_FILES = 32`（[log0constants.h:82-83](storage/innobase/include/log0constants.h#L82-L83)）；下一个文件的大小由 `Log_files_capacity::next_file_size()` 计算，约等于 `innodb_redo_log_capacity / LOG_N_FILES`（[log0files_capacity.h:104-137](storage/innobase/include/log0files_capacity.h#L104-L137)）。
- **逻辑容量**（用户线程可写入的数据量）小于物理容量：`soft_logical_capacity` 约等于 `(LOG_N_FILES - 2) / LOG_N_FILES * 物理容量`，为日志轮转留出 2 个文件的余量（文档 [log0files_capacity.h:126-153](storage/innobase/include/log0files_capacity.h#L126-L153)）。`log_free_check()` / `m_free_check_limit_lsn` 在容量将满时让用户线程等待，避免把 redo 文件空间写爆（[log0sys.h:580-596](storage/innobase/include/log0sys.h#L580-L596)、[log0log.cc:332-401](storage/innobase/log/log0log.cc#L332-L401)）。
- 文件**按需创建，文件内不再循环回绕**：`log_writer` 写满当前文件后调用 `start_next_file()`（[log0write.cc:1342-1356](storage/innobase/log/log0write.cc#L1342-L1356)）→ `log_files_produce_file()`（[log0files_governor.cc:1059](storage/innobase/log/log0files_governor.cc#L1059)）；后台的 `log_files_governor` 线程（[log0files_governor.cc:1378-1420](storage/innobase/log/log0files_governor.cc#L1378-L1420)）负责预先创建 `_tmp` 文件、把已消费（被 checkpoint 超过）的旧文件标记/回收/重命名，使总容量维持在目标值附近。
- 内存中的文件元数据是 `Log_files_dict`（[log0files_dict.h:55-170](storage/innobase/include/log0files_dict.h#L55-L170)），每个 `Log_file` 记录 `m_id`、`m_size_in_bytes`、`m_start_lsn`、`m_end_lsn`、`m_consumed`、`m_full`（[log0types.h:458-575](storage/innobase/include/log0types.h#L458-L575)）。`log.m_current_file` 指向当前正在写的文件（[log0sys.h:277-301](storage/innobase/include/log0sys.h#L277-L301)）。

#### 每个文件的 Header 区（4 个 Block）

> **一句话理解**：每个分册开头留 2048B 当“封面区”：第 1 块是文件身份证（格式版本、UUID、起始 LSN），第 2、4 块是两份轮流写的 checkpoint 书签，第 3 块是加密头。两份书签交替写，写坏一份还有另一份保底。

每个 Redo 文件开头固定预留 `LOG_FILE_HDR_SIZE = 4 * OS_FILE_LOG_BLOCK_SIZE = 2048` 字节（[log0constants.h:164-176](storage/innobase/include/log0constants.h#L164-L176)）：

| 文件内偏移 | 大小 | 内容 |
| --- | --- | --- |
| 0 | 512 | **File Header Block**：文件格式/标识信息（见下表），其余填 0，尾部 4B CRC32 校验 |
| 512（`LOG_CHECKPOINT_1`） | 512 | **Checkpoint Header 1**：`checkpoint_lsn` @8（8B），其余填 0，尾部 CRC32 |
| 1024（`LOG_ENCRYPTION`） | 512 | Encryption Header（开启 redo 加密时使用） |
| 1536（`LOG_CHECKPOINT_2`） | 512 | **Checkpoint Header 2**：`checkpoint_lsn` @8（8B），其余填 0，尾部 CRC32 |
| 2048 | —— | 第一个数据 Log Block（其 LSN = 本文件的 `m_start_lsn`） |

File Header Block 字段（偏移常量见 [log0constants.h:178-239](storage/innobase/include/log0constants.h#L178-L239)，序列化见 `log_file_header_serialize()` [log0files_io.cc:433-450](storage/innobase/log/log0files_io.cc#L433-L450)）：

| 偏移 | 大小 | 常量 | 含义 |
| --- | --- | --- | --- |
| 0 | 4 | `LOG_HEADER_FORMAT` | 文件格式版本，当前 `Log_format::CURRENT = VERSION_8_0_30 = 6` |
| 4 | 4 | `LOG_HEADER_LOG_UUID` | 本组 redo 文件的 UUID，用于识别混入了其他数据目录的日志文件（[log0constants.h:185-189](storage/innobase/include/log0constants.h#L185-L189)） |
| 8 | 8 | `LOG_HEADER_START_LSN` | 本文件第一个 Log Block 的 LSN（512 对齐）；把文件内偏移与 LSN 相互换算 |
| 16 | 32 | `LOG_HEADER_CREATOR` | 创建者字符串（最多 31 字符 + `\0`），正常为 `MySQL 26.10.0...`；MEB 可为 `MySQL Clone` 等 |
| 48 | 4 | `LOG_HEADER_FLAGS` | 标志位：`NO_LOGGING`(bit1)、`CRASH_UNSAFE`(bit2)、`NOT_INITIALIZED`(bit3)、`FILE_FULL`(bit4) |
| 52 | —— | `LOG_HEADER_SIZE` | 其余填 0，尾部 4B 校验和 |

Checkpoint Header 在本仓库中的内容比原文旧格式简单：`Log_checkpoint_header` 只有 `m_checkpoint_lsn` 一个字段（[log0types.h:235-239](storage/innobase/include/log0types.h#L235-L239)），序列化时只往偏移 `LOG_CHECKPOINT_LSN = 8` 写 8 字节 `checkpoint_lsn`（[log0constants.h:241-245](storage/innobase/include/log0constants.h#L241-L245)、[log0files_io.cc:556-570](storage/innobase/log/log0files_io.cc#L556-L570)）。两个 Checkpoint Header 交替写（`Log_checkpoint_header_no::HEADER_1/HEADER_2`，[log0types.h:94-101](storage/innobase/include/log0types.h#L94-L101)；切换函数 `log_next_checkpoint_header()`，[log0chkp.cc:387-397](storage/innobase/log/log0chkp.cc#L387-L397)）：写其中一份时崩溃，另一份仍是上一个有效 checkpoint。

> **与原文的差异**：原文写的是 `ib_logfile0` 固定文件，每个文件以 4 个 Block 开始，只有 0 号文件用中间 3 个 Block 存 checkpoint 信息，其他文件留空；Checkpoint Block 里还有 `Checkpoint Number`、`Checkpoint LSN`、`Checkpoint Offset`、`Buffer Size` 四个 8 字节字段。trunk 的当前格式改为：**每个文件都有自己的 File Header / Encryption Header / 两个 Checkpoint Header**，且 checkpoint 会写到对应 `checkpoint_lsn` 所在文件的两个 Checkpoint Header 之一，里面只保留 `checkpoint_lsn`。恢复时扫描所有文件、找出“LSN 落在本文件范围内”的最大合法 checkpoint（`recv_find_max_checkpoint()`，[log0handler.cc:1236-1313](storage/innobase/log/log0handler.cc#L1236-L1313)）。详见[附录 A](#附录-a-版本差异速查)。

#### LSN 与文件 offset 的换算

> **一句话理解**：封面区 2048B 不参与 LSN 编号，所以**文件内偏移 = 2048 + (lsn − 本文件起始 lsn)**，一步加法就能从全局块地址换到文件读写位置。

对任意一个 `Log_file`，给定落在 `[m_start_lsn, m_end_lsn]` 内的 LSN，文件内偏移为（[log0types.h:522-538](storage/innobase/include/log0types.h#L522-L538)）：

```cpp
// [log0types.h:531-538] 逐字：LSN -> 文件内 offset
static os_offset_t offset(lsn_t lsn, lsn_t file_start_lsn) {
  return LOG_FILE_HDR_SIZE + (lsn - file_start_lsn);
}
```

也就是说：**文件头的 2048 字节不计入 LSN 序列**；`m_end_lsn = m_start_lsn + m_size_in_bytes - LOG_FILE_HDR_SIZE`，且两端都 512 对齐。写入时 `log_write_buffer()` 用 `log.m_current_file.offset(start_lsn)` 算出真实文件偏移（[log0write.cc:1725-1729](storage/innobase/log/log0write.cc#L1725-L1729)），这与原文的 `current_file_real_offset + (lsn - current_file_lsn)` 是同一含义，只是 trunk 把当前文件的那两个变量收敛成了 `Log_file m_current_file`（内部有 `m_start_lsn` 与 `offset()`）。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":23,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":26,"rankSpacing":38,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    subgraph FILE["一个 Redo 文件 #ib_redoN（文件内按 offset 索引）"]
        direction TB
        F0["offset 0：File Header Block<br/><small>格式版本 / UUID / 起始 LSN / creator / flags</small>"]:::muted
        F1["offset 512：Checkpoint Header 1<br/><small>8B checkpoint_lsn + 校验和</small>"]:::key
        F2["offset 1024：Encryption Header<br/><small>仅在开启 redo 加密时使用</small>"]:::muted
        F3["offset 1536：Checkpoint Header 2<br/><small>与 Header 1 交替写，互为备份</small>"]:::key
        D0["offset 2048：Data Block k<br/><small>LSN = m_start_lsn</small>"]:::action
        D1["offset 2560：Data Block k+1<br/><small>LSN = m_start_lsn + 512</small>"]:::action
        F0 --> F1 --> F2 --> F3 --> D0 --> D1
    end
    SN["数据字节 sn"]:::decision -->|"log_translate_sn_to_lsn"| LSN["块序列中的 LSN"]:::action
    LSN -->|"Log_file::offset<br/>= 2048 + lsn − m_start_lsn"| OFFSET["文件内 offset"]:::key
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef decision fill:#fff8e1,stroke:#ef6c00,color:#e65100,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef muted fill:#eceff1,stroke:#78909c,color:#37474f,stroke-width:1.5px;
    style FILE fill:#f4f8fd,stroke:#64b5f6,stroke-width:1.2px;
```

---

## 5. 如何高效地写 REDO

> **一句话理解**：Redo 必须在事务提交返回前保证落盘（是否 fsync 取决于 `innodb_flush_log_at_trx_commit`），所以“从产生到持久化”的链路直接决定写入性能。可以把这条链路想成一条**分工明确的流水线**：
>
> 1. **产线工人（业务线程 / mtr）**：改页时顺手把改动写成小票，离开前盖个“整组结束”的章；
> 2. **取号 + 抄写（业务线程 + Log Buffer）**：在环形账本上先原子抢占一段号（`sn.fetch_add`），再往对应格子里抄内容，抄完在 `recent_written` 打卡；
> 3. **装订工（`log_writer`）**：只处理“连续打卡完毕”的部分，补齐 512B 块的页眉和校验和，写进操作系统 Page Cache；
> 4. **公证员（`log_flusher`）**：调用 `fsync` 把 Page Cache 真正刷进磁盘；
> 5. **叫号员（notifier / 事件槽）**：按 LSN 所在 Log Block 分组，叫醒在等“我的号到了没”的提交线程。

原文把这条链路分成五段：**REDO 产生 → 写入 InnoDB Log Buffer → 写入操作系统 Page Cache → 刷盘 → 唤醒用户线程**。本仓库 trunk 仍然保持这条流水线，且各段职责由五个后台线程与一套无锁预留机制承担：

| 阶段 | 谁负责 | 核心动作 | 推进/产出的水位 | 对应小节 |
| --- | --- | --- | --- | --- |
| 产生 | 业务线程 / mtr | 收集 redo、打组标记、登记脏页 | `oldest/newest_modification` | [5.1](#51-redo-产生) |
| 入 Log Buffer | 业务线程 | `sn.fetch_add` 占位 → 写环形缓冲 → `recent_written` 打卡 | `sn`、`ready_for_write_lsn` | [5.2](#52-写入-innodb-log-buffer) |
| 写 Page Cache | `log_writer` | 补块头/校验和，`pwrite` 进操作系统缓存 | `write_lsn` | [5.3](#53-写入-page-cache) |
| 刷盘 | `log_flusher` | `fsync` 文件 | `flushed_to_disk_lsn` | [5.4](#54-刷盘) |
| 唤醒 | notifier + 事件槽 | 按块唤醒等待 `write_lsn` / `flushed_to_disk_lsn` 的线程 | 提交线程返回 | [5.5](#55-唤醒用户线程) |

### 5.1 REDO 产生

> **一句话理解**：一个 mtr 就像一辆“**原子购物车**”。一次页修改往往要动好几个地方（比如页分裂动多页、插入一条记录还要改页头/目录/目录槽），把这些改动和小票一起装车；到 `mtr_commit()` 时统一结账——要么整车的 redo 作为一组一起写进账本，恢复时也整组生效。

#### mtr：一条原子操作的容器

一次需要原子恢复的操作（例如一次 B-tree 页分裂涉及多个页的修改）由 **mini-transaction（mtr）** 包裹：

- `mtr_start()` / `mtr_commit()` 是 `mtr_t::start()` / `mtr_t::commit()` 的宏（[mtr0mtr.h:50-56](storage/innobase/include/mtr0mtr.h#L50-L56)）；
- `mtr_t` 内部 `Impl` 持有两个动态缓冲：`m_memo`（锁/页 latch 的栈）与 `m_log`（本次 mtr 收集的 redo 记录）（[mtr0mtr.h:173-220](storage/innobase/include/mtr0mtr.h#L173-L220)）；`mtr_buf_t` 是 `dyn_buf_t<DYN_ARRAY_DATA_SIZE>`——由多个固定大小 block 组成的可增长缓冲（[dyn0buf.h:416](storage/innobase/include/dyn0buf.h#L416)）；
- `mtr_t::start()` 清空/重建 `m_log`、`m_memo`，把 `m_n_log_recs` 置 0（[mtr0mtr.cc:480-517](storage/innobase/mtr/mtr0mtr.cc#L480-L517)）；
- 修改页时调用的 `mlog_write_ulint()` / `mlog_write_ull()` / `mlog_write_string()` / `mlog_open_and_write_index()` 等，在真正修改内存页的同时把对应的 redo 记录追加到 `mtr->get_log()`（[mtr0log.cc:61-67](storage/innobase/mtr/mtr0log.cc#L61-L67)、[mtr0log.cc:258-324](storage/innobase/mtr/mtr0log.cc#L258-L324)）。

mtr 保证同一原子操作产生的所有 redo 记录**连续地作为一个 Record Group** 写入日志（文档 [log0log.cc:172-196](storage/innobase/log/log0log.cc#L172-L196)）。

#### mtr_commit：打组标记并写入 Log Buffer

> **一句话理解**：结账分五步——**先给购物车封口**（单条打 flag / 多条补结束标记），**再占号抄写**，**最后给动过的页贴“已记账”的 LSN 标签并松开所有 latch**。

`mtr_t::commit()`（[mtr0mtr.cc:577-601](storage/innobase/mtr/mtr0mtr.cc#L577-L601)）在存在日志记录或脏页时构造 `mtr_t::Command` 并调用 `execute()`（[mtr0mtr.cc:781-800](storage/innobase/mtr/mtr0mtr.cc#L781-L800)）：

| 步骤 | 做法 | 作用 |
| --- | --- | --- |
| ① 打组标记 `prepare_write()` | 1 条记录：类型字节 OR 上 `MLOG_SINGLE_REC_FLAG`；多条：末尾追加 `MLOG_MULTI_REC_END` | 让恢复流程知道“一个 mtr 到哪里结束”，实现整组原子重放 |
| ② 准备写出 `write()` | 把 `m_log` 的各个 block 交给 `Handler::write_mtr()` | 把内存片段变成可以连续拷贝到 Log Buffer 的缓冲区 |
| ③ 预留并拷贝 | `log_buffer_reserve` 占号 → `log_buffer_write` 抄写 → `log_buffer_write_completed` 打卡 → 需要时补 `first_rec_group` | 日志进入环形 Log Buffer，并对 writer 宣告完成 |
| ④ 标记脏页 | `mtr_has_dirtied_pages(start_lsn, end_lsn, ...)` | 第一次变脏：`oldest_modification = start_lsn` 并挂入 flush list；每次更新 `newest_modification = end_lsn` |
| ⑤ 收尾 | 记录 `m_commit_lsn = end_lsn`，`release_all()` / `release_resources()` | 释放 mtr 持有的全部 latch 与页引用 |

落到代码（[mtr0mtr.cc:577-601](storage/innobase/mtr/mtr0mtr.cc#L577-L601)、[mtr0mtr.cc:673-800](storage/innobase/mtr/mtr0mtr.cc#L673-L800)）：

1. **`prepare_write()`**（[mtr0mtr.cc:673-713](storage/innobase/mtr/mtr0mtr.cc#L673-L713)）：把本 mtr 的 `m_log` 整理成一个“组”——只有一条记录时给类型字节 OR 上 `MLOG_SINGLE_REC_FLAG`，有多条时在末尾追加 `MLOG_MULTI_REC_END`；
2. **`write()`**（[mtr0mtr.cc:715-764](storage/innobase/mtr/mtr0mtr.cc#L715-L764)）：把 `m_log` 的每个 `mtr_buf_t::block_t` 描述为 `{begin, used}` 的 buffer 数组，调用 `ib::redo::handler->write_mtr({buffers, count}, start_lsn, end_lsn)`；
3. **`Handler::write_mtr()`**（[log0handler.cc:263-329](storage/innobase/log/log0handler.cc#L263-L329)）：累计日志总长 → `log_buffer_reserve(log, total_len)` 预留连续 LSN 区间 → 逐块 `log_buffer_write()` → 若组尾跨了 log block 则 `log_buffer_set_first_record_group()` → 每写完一个 fragment 调 `log_buffer_write_completed(..., is_last_block)`；
4. **标记脏页**：`execute()` 把 `[start_lsn, end_lsn)` 交给 `pages_persistence->mtr_has_dirtied_pages(...)`（[mtr0mtr.cc:785-796](storage/innobase/mtr/mtr0mtr.cc#L785-L796)）。对 mtr 修改过的每个页：第一次变脏时 `oldest_modification = start_lsn`，并挂入对应 buffer pool 的 flush list；`newest_modification` 更新为 `end_lsn`（[log0buf.cc:333-365](storage/innobase/log/log0buf.cc#L333-L365)）；
5. 记录 `m_commit_lsn = end_lsn`，最后释放 mtr memo 中的所有 latch / 页引用（`release_all()`、`release_resources()`）。

```cpp
// [mtr0mtr.cc:698-710] 逐字：单条 vs 多条日志记录的组标记
if (n_recs <= 1) {
  /* Flag the single log record as the
  only record in this mini-transaction. */

  *m_impl->m_log.front()->begin() |= MLOG_SINGLE_REC_FLAG;

} else {
  /* Because this mini-transaction comprises
  multiple log records, append MLOG_MULTI_REC_END
  at the end. */

  mlog_catenate_ulint(&m_impl->m_log, MLOG_MULTI_REC_END, MLOG_1BYTE);
}
```

```cpp
// [mtr0mtr.cc:785-796] 节选（有省略）：写日志 → 标记脏页
const auto handle = prepare_write() ? write() : Log_handle{};
// ...
pages_persistence->mtr_has_dirtied_pages(handle.start_lsn, handle.end_lsn,
                                         m_impl->m_flush_observer,
                                         &iterate_over_dirty_pages);
m_impl->m_mtr->m_commit_lsn = handle.end_lsn;
```

### 5.2 写入 InnoDB Log Buffer

> **一句话理解**：Log Buffer 是一条**按 LSN 取模循环使用的环形传送带**。业务线程不用抢同一把大锁：先在取号机 `sn.fetch_add(len)` 领一段专属号段，再往这段号对应的格子里抄 redo；抄完后在 `recent_written` 公告板上贴一张“我这区间写完了”。writer 只从最早的位置出发，顺着连续贴满的公告一路往前搬，碰到空洞就停下等。

#### Log Buffer 的结构与无锁预留

先把 `log_t` 里和“写”有关的几个字段对上号（[log0sys.h:98-149](storage/innobase/include/log0sys.h#L98-L149)）：

| 字段 | 通俗含义 | 细节 |
| --- | --- | --- |
| `sn`（`atomic_sn_t`） | **取号机当前叫到几号**（只数正文数据字节） | 最高位 `SN_LOCKED` 用作 log buffer 锁标志，`sn_locked` 保存锁定时 sn |
| `buf` / `buf_size` / `buf_size_sn` | 环形传送带本体 | 内存按 512 对齐；`buf_size` 含块头尾，`buf_size_sn` 只计数据字节；默认大小 `innodb_log_buffer_size = 64MB`（[log0constants.h:484-491](storage/innobase/include/log0constants.h#L484-L491)，系统变量定义见 [ha_innodb.cc:22832-22838](storage/innobase/handler/ha_innodb.cc#L22832-L22838)） |
| `recent_written` | **完成公告板**：记录哪些号段已经抄完 | `Link_buf<lsn_t>`，跟踪并发写入 Log Buffer 的完成情况（见下节）；大小 `innodb_log_recent_written_size`，默认 1MB（[log0constants.h:493-500](storage/innobase/include/log0constants.h#L493-L500)） |
| `buf_limit_sn` | 传送带还能放多少的安全上限 | 受二者共同约束：log buffer 剩余空间与 log files 剩余空间 |

`log_buffer_reserve(log, len)`（[log0buf.cc:890-925](storage/innobase/log/log0buf.cc#L890-L925)）完成空间预留：

```cpp
// [log0buf.cc:550-584] 节选（有省略）：log.sn 的原子 fetch_add
static inline sn_t log_buffer_s_lock_enter_reserve(log_t &log, size_t len) {
  /* Reserve space in sequence of data bytes: */
  sn_t start_sn = log.sn.fetch_add(len);
  if (UNIV_UNLIKELY((start_sn & SN_LOCKED) != 0)) {
    start_sn &= ~SN_LOCKED;
    /* log.sn is locked. Should wait for unlocked. */
    log_buffer_s_lock_wait(log, start_sn);
  }
  // ...
  return start_sn;
}

// [log0buf.cc:890-925] 节选（有省略）
Log_handle log_buffer_reserve(log_t &log, size_t len) {
  Log_handle handle;
  const sn_t start_sn = log_buffer_s_lock_enter_reserve(log, len);
  const sn_t end_sn = start_sn + len;
  handle.start_lsn = log_translate_sn_to_lsn(start_sn);
  handle.end_lsn = log_translate_sn_to_lsn(end_sn);
  if (unlikely(end_sn > log.buf_limit_sn.load())) {
    log_wait_for_space_after_reserving(log, handle);
  }
  return handle;
}
```

要点：

- 每个 mtr 用一次 `fetch_add(len)` **独占**一段逻辑序列，得到 `start_lsn / end_lsn`（`Log_handle`，[log0buf.h:68-74](storage/innobase/include/log0buf.h#L68-L74)）。不同 mtr 不需要互斥即可并发；日志在缓冲区里的并发写入通过 `recent_written` 链路来“收敛”为连续前缀；
- 如果预留范围超过 `buf_limit_sn`，`log_wait_for_space_after_reserving()` / `log_wait_for_space_in_log_buf()` 会等待 log writer 把 `write_lsn` 推上来（等待 log buffer 环形空间释放）或等待 checkpoint 推进（等待 log files 空间释放），细节见文档 [log0buf.cc:111-207](storage/innobase/log/log0buf.cc#L111-L207) 与代码 [log0buf.cc:863-888](storage/innobase/log/log0buf.cc#L863-L888)；
- `log_t::buf` 是一个**以 LSN 取模寻址的环形缓冲区**：某个 lsn 的字节存放在 `log.buf + (lsn % log.buf_size)`，因此无需搬移/压缩数据即可高并发写入（[log0buf.cc:211-244](storage/innobase/log/log0buf.cc#L211-L244)）。

#### 拷贝数据：`log_buffer_write()`

> **一句话理解**：号段已经占好，接下来只管把正文抄进自己的格子；碰到 512B 块的页眉/页尾就**跳过去**，从下一块的正文区接着抄。因为每个 mtr 只写自己占的号段，所以不需要加锁。

拿到预留区间后，`Handler::write_mtr()` 对 `m_log` 的每个 block 调用 `log_buffer_write(log, data, len, lsn)`（[log0buf.cc:937-1074](storage/innobase/log/log0buf.cc#L937-L1074)）：

- 从 `ptr = log.buf + (start_lsn % log.buf_size)` 开始，按当前块内偏移 `offset = lsn % OS_FILE_LOG_BLOCK_SIZE` 计算本块还能放多少数据字节：`left = 512 - LOG_BLOCK_TRL_SIZE - offset`（[log0buf.cc:973-985](storage/innobase/log/log0buf.cc#L973-L985)）；
- 若本块放不下当前 fragment，就写到本块数据区末尾，然后令 `lsn_diff = left + LOG_BLOCK_TRL_SIZE + LOG_BLOCK_HDR_SIZE`，**跳过下一块的 12 字节头部和上一块的 4 字节尾部**，继续在下个块的数据区写（[log0buf.cc:998-1010](storage/innobase/log/log0buf.cc#L998-L1010)）；
- 跨块时把下一块头部的 `first_rec_group` 先清 0（若本 mtr 的记录组在新块中开始，随后会由 `log_buffer_set_first_record_group()` 填上，[log0buf.cc:1037-1055](storage/innobase/log/log0buf.cc#L1037-L1055)、[log0buf.cc:1142-1172](storage/innobase/log/log0buf.cc#L1142-L1172)）；
- 整个拷贝过程只写自己预留的 LSN 区间，不加日志互斥锁。

#### 宣告写完：`recent_written` Link Buffer

> **一句话理解**：并发抄写会导致“后面的号段先写完、前面的号段还在抄”。`recent_written` 是一块“打卡公告板”：谁抄完谁贴一条 `start → end`；writer 从最早没搬走的号开始，顺着贴纸一路跳到**连续完成的最大位置**才敢落盘——否则会把还没抄完的空洞写进磁盘。

`log_buffer_write_completed(log, start_lsn, end_lsn, is_last_block)`（[log0buf.cc:1076-1140](storage/innobase/log/log0buf.cc#L1076-L1140)）在数据写完后调用：

1. 等待 `log.recent_written.has_space(start_lsn)`：保证自己这个区间在环形 link buffer 里还有槽位（[log0buf.cc:1084-1093](storage/innobase/log/log0buf.cc#L1084-L1093)）；
2. `std::atomic_thread_fence(std::memory_order_release)`，防止数据写入被重排到通告之后（[log0buf.cc:1099-1108](storage/innobase/log/log0buf.cc#L1099-L1108)）；
3. 若是本 mtr 最后一个 fragment，释放 log buffer 的“假想 S 锁”（[log0buf.cc:1115-1119](storage/innobase/log/log0buf.cc#L1115-L1119)）；
4. `log.recent_written.add_link_advance_tail(start_lsn, end_lsn)`：在槽位 `start_lsn % capacity` 记录“`start_lsn → end_lsn` 已经写完”，并尝试推进 `tail`（[log0buf.cc:1123](storage/innobase/log/log0buf.cc#L1123)、[ut0link_buf.h:277-302](storage/innobase/include/ut0link_buf.h#L277-L302)）；
5. `tail()` 就是 `log_buffer_ready_for_write_lsn(log)`（[log0buf.h:232-235](storage/innobase/include/log0buf.h#L232-L235)）：到此 LSN 为止，Log Buffer 里的数据都是连续的、可以交给 writer 落盘。

`Link_buf` 的核心抽象（[ut0link_buf.h:45-195](storage/innobase/include/ut0link_buf.h#L45-L195)）：

- 环形数组 `m_links[capacity]`，槽位下标 `position & (capacity - 1)`（[ut0link_buf.h:419-422](storage/innobase/include/ut0link_buf.h#L419-L422)），容量必须是 2 的幂（`innodb_log_recent_written_size` 默认 1MB）；
- 槽位里存的是该区间**结束位置**（即 `end_lsn`）；`0` 表示没有链接；
- `tail` 从一个已知连续位置出发，沿 `tail → next → ...` 一路跳跃，直到遇到空槽（空洞）或 `stop_condition` 满足为止（`advance_tail_until()`，[ut0link_buf.h:304-387](storage/innobase/include/ut0link_buf.h#L304-L387)）。

**一个小例子**：假设 mtr A 领到 `[1000, 1100)`、mtr B 领到 `[1100, 1200)`。B 先抄完，在公告板贴 `1100 → 1200`，但 `1000` 位置的贴纸还是空的，所以 writer 只能停在 `1000`；等 A 抄完贴上 `1000 → 1100` 后，writer 从 `1000` 跳到 `1100`，再顺着 B 的贴纸一步跳到 `1200`，这两段才一起变成“可落盘”。

```text
以 LSN 为位置的 recent_written（槽位按 lsn % capacity 映射，容量 1MB）

LSN 位置:      write_lsn              tail(ready_for_write_lsn)      当前 sn
                 │                        │                             │
已落盘数据 ......│████████████████████████│  空洞   ██████████  ████████│
                 │                        │   ▲       ▲            ▲
                 │                        │   │       │            │
                                          │  mtr A    mtr B 已完成   mtr C 已完成
                                          │ 预留未写完  (slot 有 link)  (slot 有 link)
                                          │
writer 沿 link 走：在 tail 位置槽位为空 → 停在 tail；A 完成后写入
slot[A.start]=A.end，tail 顺着已有的 B、C link 一次性推进到 sn
```

### 5.3 写入 Page Cache

> **一句话理解**：`log_writer` 是“**装订工**”：它不碰业务页、也不做 fsync，只负责把 `recent_written` 宣布“连续抄完”的那一段正文，补上 512B 块的块头（块号/长度/epoch）和校验和，然后按文件偏移 `pwrite` 进操作系统 Page Cache，并推进 `write_lsn`。

负责把 Log Buffer 数据写入操作系统 Page Cache 的是单独的 **`log_writer` 线程**（[log0write.cc:2237-2327](storage/innobase/log/log0write.cc#L2237-L2327)），它由 `log_start_background_threads()` 与其他后台线程一起启动（[log0log.cc:760-801](storage/innobase/log/log0log.cc#L760-L801)）。

主循环步骤：

1. **等待可写数据**：在 `writer_event` 上等待，条件是 `log.write_lsn < log_buffer_ready_for_write_lsn(log)`（[log0write.cc:2252-2286](storage/innobase/log/log0write.cc#L2252-L2286)）；
2. **推进 ready_for_write_lsn**：调用 `log_advance_ready_for_write_lsn(log)`（[log0buf.cc:1253-1297](storage/innobase/log/log0buf.cc#L1253-L1297)），它用 `log.recent_written.advance_tail_until(stop_condition)` 沿链路推进尾部，`stop_condition` 限制单次最多推进 `srv_log_write_max_size`（默认 4096 字节，[log0constants.h:412-413](storage/innobase/include/log0constants.h#L412-L413)、[ha_innodb.cc:23042-23046](storage/innobase/handler/ha_innodb.cc#L23042-L23046)），从而避免一次写太多或长时间卡在一个巨大的 mtr 上；
3. **写出**：`log_writer_write_buffer(log, ready_lsn)`（[log0write.cc:2123-2219](storage/innobase/log/log0write.cc#L2123-L2219)）：
   - 计算 `start_offset/end_offset = write_lsn/ready_lsn % log.buf_size`；若环形缓冲发生回绕（`start_offset >= end_offset`），本次只写到缓冲区尾部（[log0write.cc:2139-2148](storage/innobase/log/log0write.cc#L2139-L2148)）；
   - `log_writer_wait_on_checkpoint()`：等待 redo 文件空间足够（如果写到了文件尾部，需要 checkpointer 推进 checkpoint、governor 回收旧文件）；再等 archiver 与 log consumers；[log0write.cc:2153-2185](storage/innobase/log/log0write.cc#L2153-L2185)；
   - 调用 `log_write_buffer(log, buf_begin, size, aligned_start_lsn)`（[log0write.cc:1715-1827](storage/innobase/log/log0write.cc#L1715-L1827)）。

`log_write_buffer()` 内部完成“块级整理 + 真正 pwrite”：

- `real_offset = log.m_current_file.offset(start_lsn)` 换算当前文件内的偏移（[log0write.cc:1725-1729](storage/innobase/log/log0write.cc#L1725-L1729)）；
- `compute_how_much_to_write()`（[log0write.cc:1385-1441](storage/innobase/log/log0write.cc#L1385-L1441)）：确保一次写入不跨文件；若已到当前文件末尾，返回 0，由外层 `start_next_file()` 切换到下一个文件（[log0write.cc:1342-1356](storage/innobase/log/log0write.cc#L1342-L1356)、[log0files_governor.cc:1059-1117](storage/innobase/log/log0files_governor.cc#L1059-L1117)）；
- `prepare_full_blocks()`（[log0write.cc:1505](storage/innobase/log/log0write.cc#L1505) 起）：把要写的完整块头部字段（`data_len`、`hdr_no`、`epoch_no`）补齐，计算尾部的 checksum；
- **完整块**直接从 `log.buf` 写；如果只写了最后一块**不完整块**，或需要 write-ahead：
  - `copy_to_write_ahead_buffer()`（[log0write.cc:1611-1660](storage/innobase/log/log0write.cc#L1611-L1660)）把不完整块复制到 `log.write_ahead_buf`，剩余部分填 `0x00`，整理头部并计算 checksum；
  - `prepare_for_write_ahead()` 按 `innodb_log_write_ahead_size`（默认 8192B，[log0constants.h:520-528](storage/innobase/include/log0constants.h#L520-L528)）对齐写入长度并填零，避免小写入触发文件系统的 read-on-write；
- `write_blocks()`（[log0write.cc:1538-1559](storage/innobase/log/log0write.cc#L1538-L1559)）→ `log_data_blocks_write()`（[log0files_io.cc:648-653](storage/innobase/log/log0files_io.cc#L648-L653)）→ `Log_file_handle::write()`（`pwrite` 到文件，此时只是进入 OS Page Cache）；
- 写成功后把 `log.write_lsn` 推进到 `new_write_lsn`（[log0write.cc:1792-1799](storage/innobase/log/log0write.cc#L1792-L1799)），调用 `notify_about_advanced_write_lsn()`（[log0write.cc:1561-1609](storage/innobase/log/log0write.cc#L1561-L1609)）：在 `srv_flush_log_at_trx_commit == 1` 时 `os_event_set(log.flusher_event)` 唤醒 flusher；并按单个槽位/多槽位决定是直接 `os_event_set(write_events[slot])` 还是唤醒 `log_write_notifier`；同时 `log_update_buf_limit()` 更新 log buffer 可写上限（[log0write.cc:1801-1803](storage/innobase/log/log0write.cc#L1801-L1803)、[log0buf.cc:853-861](storage/innobase/log/log0buf.cc#L853-L861)）。

原文的 `write_lsn` / `buf_ready_for_write_lsn` / `current_lsn` 三个位置，在当前源码中正好对应：`log.write_lsn`、`log_buffer_ready_for_write_lsn()`（即 `log.recent_written.tail()`）、`log_get_lsn(log)`（由 `log.sn` 换算）。它们的先后关系与原文图一致：`write_lsn <= ready_for_write_lsn <= current_lsn`。

### 5.4 刷盘

> **一句话理解**：`log_writer` 只是把数据交给了操作系统，进程崩了可能没事，但机器掉电仍可能丢；`log_flusher` 才是“**公证员**”——它调用 `fsync` 把 `write_lsn` 之前的 Page Cache 内容真正压进磁盘，推进 `flushed_to_disk_lsn`，再通知等“持久化”的线程。注意 **redo 刷盘和脏页刷盘是两件独立的事**：flusher 只管 redo；page cleaner 刷页前会自己在 `buf_flush_write_block_low()` 等 redo 到该页的 newest LSN。

**`log_flusher` 线程**（[log0write.cc:2502-2627](storage/innobase/log/log0write.cc#L2502-L2627)）负责真正的 `fsync()`：

- 主循环等待 `flushed_to_disk_lsn < write_lsn`（[log0write.cc:2533-2578](storage/innobase/log/log0write.cc#L2533-L2578)）；当 `srv_flush_log_at_trx_commit != 1` 时，还会按 `innodb_flush_log_at_timeout`（默认 1s，[ha_innodb.cc:22355-22358](storage/innobase/handler/ha_innodb.cc#L22355-L22358)）节流，不随每次写都刷（[log0write.cc:2580-2613](storage/innobase/log/log0write.cc#L2580-L2613)）；
- 调用 `log_flush_low(log)`（[log0write.cc:2428-2500](storage/innobase/log/log0write.cc#L2428-L2500)）：
  1. `os_event_reset(log.flusher_event)`；
  2. `flush_up_to_lsn = log.write_lsn.load()`；若与 `flushed_to_disk_lsn` 相等则返回；
  3. 需要时对当前文件句柄 `log.m_current_file_handle.fsync()`（[log0write.cc:2447-2453](storage/innobase/log/log0write.cc#L2447-L2453)）；
  4. `log.flushed_to_disk_lsn.store(flush_up_to_lsn)`（[log0write.cc:2472](storage/innobase/log/log0write.cc#L2472)）；
  5. 通知用户线程：若需要通知的 LSN 区间落在同一个 event 槽位，则直接 `os_event_set(log.flush_events[first_slot])`；否则 `os_event_set(log.flush_notifier_event)` 交给 `log_flush_notifier` 线程逐个槽位通知（[log0write.cc:2477-2495](storage/innobase/log/log0write.cc#L2477-L2495)）。

**提交路径如何驱动刷盘**：事务提交时 `trx_commit_in_memory()` 在 `mtr` 提交后调用 `trx_flush_log_if_needed(lsn, trx)`（[trx0trx.cc:2110-2119](storage/innobase/trx/trx0trx.cc#L2110-L2119)）→ `trx_flush_log_if_needed_low()`（[trx0trx.cc:1769-1799](storage/innobase/trx/trx0trx.cc#L1769-L1799)）：

```cpp
// [trx0trx.cc:1781-1799] 逐字：innodb_flush_log_at_trx_commit 的三种语义
switch (srv_flush_log_at_trx_commit) {
  case 2:
    /* Write the log but do not flush it to disk */
    flush = false;
    [[fallthrough]];
  case 1:
    ib::redo::must_succeed(
        ib::redo::handler->persist_smaller_than(
            lsn,
            flush ? Durability::FULLY_PERSISTED : Durability::OUTLIVE_PROCESS,
            Origin::TRX_COMMIT),
        UT_LOCATION_HERE);
    return;
  case 0:
    /* Do nothing */
    return;
}
```

- `= 1`（默认值，[srv0srv.cc:384](storage/innobase/srv/srv0srv.cc#L384)、[ha_innodb.cc:22360-22367](storage/innobase/handler/ha_innodb.cc#L22360-L22367)）：`FULLY_PERSISTED`，**等 redo 真正 fsync 到磁盘后事务才返回**（最安全，也最慢）；
- `= 2`：`OUTLIVE_PROCESS`，**只等 redo 写入操作系统 Page Cache**（MySQL 进程崩溃不丢，但机器掉电 / OS 崩溃可能丢）；`log_write_up_to()` 发现 `srv_flush_log_at_trx_commit != 1` 时会主动唤醒 flusher（[log0write.cc:1128-1144](storage/innobase/log/log0write.cc#L1128-L1144)）；
- `= 0`：**提交时什么都不等**，由后台每秒刷；崩溃可能丢失最近约 1 秒事务。

可以用一句话记住三档：`1` = 每次提交都公证，`2` = 每次提交只交给操作系统、每秒公证，`0` = 提交不管、后台每秒处理。

`Handler::persist_smaller_than()`（[log0handler.cc:476-491](storage/innobase/log/log0handler.cc#L476-L491)）只是把 `FULLY_PERSISTED` 映射为 `flush_to_disk = true` 并调用 `log_write_up_to()`（[log0write.cc:1058-1170](storage/innobase/log/log0write.cc#L1058-L1170)），具体等待逻辑见 [5.5](#55-唤醒用户线程)。日志刷盘与数据页刷盘是解耦的：**flusher 只做 redo 的 fsync；脏页由 page cleaner 负责，但刷页前会先在 `buf_flush_write_block_low()` 等待 redo 持久化到该页的 newest LSN**（[buf0flu.cc:971-994](storage/innobase/buf/buf0flu.cc#L971-L994)）。

### 5.5 唤醒用户线程

> **一句话理解**：提交线程喊一句“我的 LSN 到了叫醒我”，然后去睡觉。等待被拆成约 **2048 个按 Log Block 编号取模的事件槽**，同一个 512B 块里的等待者共用一盏“灯”；writer/flusher 推进水位后，把本次跨过的槽位逐个点亮。点亮一个槽位就自己顺手做，跨多个槽位才交给专门的 notifier 线程。

#### `log_write_up_to()`：等待某个 LSN 落盘

大量用户线程在提交时等待 `log.flushed_to_disk_lsn >= end_lsn`（或只等 `write_lsn >= end_lsn`）。入口是 `log_write_up_to(log, end_lsn, flush_to_disk)`（[log0write.cc:1058-1170](storage/innobase/log/log0write.cc#L1058-L1170)）：

1. 若 `log.writer_threads_paused`（对应 `innodb_log_writer_threads = OFF`，由每个用户线程自己写/刷），走 `log_self_write_up_to()`（[log0write.cc:953](storage/innobase/log/log0write.cc#L953)）；该参数默认值按 CPU 数与 binlog 开关在初始化时决定（[ha_innodb.cc:22866-22875](storage/innobase/handler/ha_innodb.cc#L22866-L22875)、[ha_innodb.cc:22920-22940](storage/innobase/handler/ha_innodb.cc#L22920-L22940)）；
2. `flush_to_disk == true`：检查 `flushed_to_disk_lsn >= end_lsn`，不满足则 `log_wait_for_flush()`；
3. `flush_to_disk == false`：检查 `write_lsn >= end_lsn`，不满足则 `log_wait_for_write()`。

等待本身基于**按 Log Block 划分的事件数组**（原文的“拆分为多个条件变量”）：

- `log.write_events` 与 `log.flush_events` 是指向 `os_event_t` 的循环数组，长度 `write_events_size` / `flush_events_size`（= `innodb_log_events`，默认 2048，[log0constants.h:511-518](storage/innobase/include/log0constants.h#L511-L518)、[log0sys.h:170-181](storage/innobase/include/log0sys.h#L170-L181)、[log0sys.h:204-216](storage/innobase/include/log0sys.h#L204-L216)）；
- 等待某 LSN 的线程选择槽位（[log0write.cc:766-804](storage/innobase/log/log0write.cc#L766-L804)）：

  ```cpp
  // [log0write.cc:779-785] 节选：等待事件槽位 = 所在 Log Block 编号按数组长度取模
  static inline size_t log_compute_wait_event_slot(lsn_t lsn, size_t events_n) {
    return ((lsn - 1) / OS_FILE_LOG_BLOCK_SIZE) & (events_n - 1);
  }
  ```

- `log_wait_for_write()`（[log0write.cc:850-886](storage/innobase/log/log0write.cc#L850-L886)）与 `log_wait_for_flush()`（[log0write.cc:893-945](storage/innobase/log/log0write.cc#L893-L945)）通过 `os_event_wait_for(log.write_events[slot], max_spins, timeout, stop_condition)` 等待；`stop_condition` 中检查 `write_lsn >= lsn` 或 `flushed_to_disk_lsn >= lsn`，允许虚假唤醒后重试；
- **`log_write_notifier` 线程**（[log0write.cc:2639-2749](storage/innobase/log/log0write.cc#L2639-L2749)）被 writer 通过 `write_notifier_event` 唤醒后，从旧的 `write_lsn + 1` 开始，对区间内的每个 Log Block 槽位 `os_event_set(log.write_events[slot])`；
- **`log_flush_notifier` 线程**（[log0write.cc:2761-2871](storage/innobase/log/log0write.cc#L2761-L2871)）对称地负责 `flush_events`；
- 避免通知线程开销的优化：`notify_about_advanced_write_lsn()`（[log0write.cc:1591-1603](storage/innobase/log/log0write.cc#L1591-L1603)）与 `log_flush_low()`（[log0write.cc:2477-2495](storage/innobase/log/log0write.cc#L2477-L2495)）如果在本次推进区间内只涉及**同一个槽位**，就由 writer/flusher 自己直接 `os_event_set()` 对应事件，否则才唤醒 notifier 线程。这正是原文“超过一个条件变量需要被唤醒时才通知专门线程”的实现。

> 正如原文所说，用户线程在 `os_event` 上等待时，**一个 Log Block 内的等待者共享同一个事件**；若 notify 了某个 LSN 所在块但该块内其他等待者的 LSN 还没全部写完，它们醒来后会检查自己的条件并继续等（允许虚假唤醒）。

#### 完整时序图

```mermaid
%%{init: {"theme":"base","themeVariables":{"actorBkg":"#e3f2fd","actorBorder":"#1565c0","actorTextColor":"#0d47a1","signalColor":"#455a64","signalTextColor":"#37474f","labelBoxBkgColor":"#fff8e1","labelBoxBorderColor":"#ef6c00","labelTextColor":"#5d4037","noteBkgColor":"#fff3e0","noteBorderColor":"#fb8c00","noteTextColor":"#5d4037","activationBkgColor":"#bbdefb","activationBorderColor":"#1565c0"},"sequence":{"mirrorActors":false,"actorMargin":30,"messageMargin":28,"boxMargin":8,"noteMargin":8,"wrap":true}}}%%
sequenceDiagram
    autonumber
    participant U as 业务线程
    participant H as write_mtr
    participant LB as Log Buffer
    participant W as log_writer
    participant F as log_flusher
    participant N as notifier
    participant C as 提交等待

    rect rgb(240, 248, 255)
    Note over U,LB: ① 抄写：领号 → 写缓冲 → 打卡
    U->>H: mtr_commit
    H->>LB: reserve：sn.fetch_add
    H->>LB: write：拷贝各片段
    H->>LB: completed：记完成区间
    Note over U,LB: 标记脏页 oldest / newest LSN
    end

    rect rgb(244, 250, 245)
    Note over W,N: ② 装订：补块头 → 写 Page Cache
    W->>LB: 推进 ready 水位
    W->>W: 整理 512B 块 + pwrite
    W->>LB: 更新 write_lsn
    W-->>F: trx=1 时唤醒 flusher
    W-->>N: 多槽位才唤醒 notifier
    end

    rect rgb(255, 250, 242)
    Note over F,N: ③ 公证：fsync 落盘并推进水位
    F->>F: fsync redo 文件
    F->>LB: 更新 flushed_to_disk_lsn
    F-->>N: 通知 flush 槽位
    end

    rect rgb(243, 229, 245)
    Note over C,U: ④ 叫号：等 LSN 持久后返回
    C->>H: persist_smaller_than
    C->>LB: 等 flush_events[slot]
    N-->>C: 按槽位唤醒
    C-->>U: redo 已持久 → 返回
    end
```

---

## 6. 如何安全地清除 REDO

> **一句话理解**：Checkpoint 是账本上的“**已归档凭证**”。一旦把 checkpoint 标到 LSN = L，意思就是“L 之前的所有修改都已经安全落进数据页，恢复时从 L 之后重放就够了”。但 L 不能拍脑袋定：标得太靠后，会把还没刷盘的修改漏掉；标得太靠前，又清不掉旧文件。第 6 章讲的就是**安全水位怎么算、谁来写、写到哪、谁来回收文件**。

Redo 文件空间有限，且恢复只从最近的 Checkpoint 开始重放。**Checkpoint 之前的 Redo 已经没有单独保留的必要**——只要 checkpoint 的位置选得足够安全，旧文件/旧数据就可以被回收复用。原文围绕“checkpoint 位点如何算、如何写、写到哪里”展开，trunk 在同样原则下做了更高并发的设计。

整体约束可以记成一条不等式链：

```text
last_checkpoint_lsn  <=  available_for_checkpoint_lsn  <=  min(dpa_lsn, lwm_lsn, flushed_lsn)
   已写进文件的书签          下一个可安全书签的上界                    三个“别越界”的护栏
```

### 6.1 Checkpoint 位置的两条约束

> **一句话理解**：要让恢复可以从 L 开始，必须保证两件事都做完——**L 之前的脏页已经刷盘**（不然恢复跳过它们就丢数据），以及**L 之前的脏页都已经登记进 flush list**（不然算最小值时根本看不见它，会被误判成“没有脏页”而越过去）。

一个安全的 checkpoint LSN 必须同时满足：

1. **所有 `oldest_modification <= checkpoint_lsn` 的脏页都已经刷盘**：每个脏页的 `oldest_modification` 是它第一次被修改时的 LSN。如果某页还欠着 `<= L` 的修改没刷盘，恢复却从 L 之后开始，就会丢掉这些页的修改。
2. **所有 `oldest_modification <= checkpoint_lsn` 的脏页都已经加入 flush list**：这里有个很短但危险的“空窗期”——用户线程可能**刚写完 redo、还没把脏页挂进 flush list** 就被调度出去。页面此时不在 flush list 中，算“最小 oldest_modification”时看不到它；如果 checkpointer 直接拿 flush list 的最小值当 checkpoint，就可能越过这个“悬空页”的 LSN。

因此在 trunk 里用两个更保守的护栏一起算（[log0log.cc:360-423](storage/innobase/log/log0log.cc#L360-L423)）：

- **`dpa_lsn`**（dirty pages added）：**脏页都已加入 flush list** 的连续边界。来源是 `buf_flush_list_added->smallest_not_added_lsn()`，“这个号之前的页都已完成入队”。
- **`lwm_lsn`**（low watermark）：从 flush list 尾部估一个“最小 oldest_modification”，再**减去最大乱序窗口**，得到保守下界。来源是 `buf_pool_get_oldest_modification_lwm()`。

计算逻辑在 `log_compute_available_for_checkpoint_lsn()`（[log0chkp.cc:143-243](storage/innobase/log/log0chkp.cc#L143-L243)）：

```cpp
// [log0chkp.cc:162-201] 节选（有省略）：计算可用于 checkpoint 的 LSN
const lsn_t dpa_lsn = buf_flush_list_added->smallest_not_added_lsn();

log_sync_point("log_get_available_for_chkp_lsn_before_buf_pool");

lsn_t lwm_lsn = buf_pool_get_oldest_modification_lwm();

/* 不能超过 dpa_lsn：可能有 mtr 已经写完 log buffer，
   但脏页还没加入 flush list。 */
if (lwm_lsn == 0) {
  /* Empty flush list. */
  lwm_lsn = dpa_lsn;
} else {
  ut_ad(log_is_data_lsn(lwm_lsn));
  lwm_lsn = std::min(lwm_lsn, dpa_lsn);
}

/* 不能越过已经 flushed 的 LSN。 */
const lsn_t flushed_lsn = ib::redo::handler->peek_first_nonpersisted_lsn();
ut_ad(log_is_data_lsn(lwm_lsn));
lsn_t lsn = std::min(lwm_lsn, flushed_lsn);
```

**把三个数放到一起看（数值为示意）**：假设 `flushed_lsn = 1200`，`dpa_lsn = 1100`，flush list 估出的最小值减掉乱序窗口后 `lwm_lsn = 1000`；那么安全上界是 `min(1000, 1100, 1200) = 1000`。三个数分别代表“**刷页水位**”“**入队水位**”“**redo 落盘水位**”，谁最保守就听谁的。

#### `buf_flush_list_added`：原 `recent_closed`，解决“脏页入 flush list 的乱序”

> **一句话理解**：多个线程往 flush list 挂脏页的先后顺序可能颠倒：号段 `[1100,1200)` 的页先挂好，号段 `[1000,1100)` 的线程还没挂完。如果直接用 flush list 里最小的 LSN 当 checkpoint，就会把前者当成“所有脏页都已入队”。`buf_flush_list_added` 和 `recent_written` 是同款**打卡公告板**：记录“哪些 LSN 之前的脏页已经全部完成入队”，只有连续贴满才推进 `dpa_lsn`。

因为 mtr 提交后把脏页挂入 flush list 的顺序是并发的、可能乱序的，trunk 用一个 `Link_buf` 来追踪“哪些 LSN 范围的脏页已经全部加入 flush list”：

- 类 `Buf_flush_list_added_lsns` 的注释明确写着 **“Earlier it was known as recent_closed buffer”**（[buf0flu.h:375-445](storage/innobase/include/buf0flu.h#L375-L445)）；原文的 `log.recent_closed` 在当前源码中就是全局对象 `buf_flush_list_added`；
- 内部是 `Link_buf<lsn_t> m_buf_added_lsns`，容量 `srv_buf_flush_list_added_size`，由系统变量 `innodb_buf_flush_list_added_size` 控制（默认 2MB，[log0constants.h:502-509](storage/innobase/include/log0constants.h#L502-L509)、[ha_innodb.cc:23006-23014](storage/innobase/handler/ha_innodb.cc#L23006-L23014)）；
- 用户线程把所有被 mtr 修改的页加入 flush list 后，调用 `report_added(oldest_modification, newest_modification)`（即 `m_buf_added_lsns.add_link_advance_tail(...)`，[buf0flu.cc:4135-4151](storage/innobase/buf/buf0flu.cc#L4135-L4151)）；在加入前会 `wait_to_add()` 限制乱序窗口不超过 `order_lag()`（[buf0flu.cc:4163-4176](storage/innobase/buf/buf0flu.cc#L4163-L4176)）；
- `smallest_not_added_lsn()` 推进并返回 link buffer 的 tail（[buf0flu.cc:4153-4161](storage/innobase/buf/buf0flu.cc#L4153-L4161)）——即 `dpa_lsn`；
- `order_lag()` 返回标称容量（[buf0flu.cc:4153-4156](storage/innobase/buf/buf0flu.cc#L4153-L4156)），这就是原文说的 `recent_closed.capacity()`。

#### `buf_pool_get_oldest_modification_lwm()`：保守的脏页下界

> **一句话理解**：flush list 是从尾部倒着找“可能最老的脏页”的，但插入顺序不等于 `oldest_modification` 的严格顺序，所以直接取尾部最小值可能偏大。这个函数先估一个最小值，再**减去最大乱序窗口 `lag`**，相当于“宁可把 checkpoint 往回退一点，也不冒险越界”。

`buf_pool_get_oldest_modification_approx()`（[buf0buf.cc:436-487](storage/innobase/buf/buf0buf.cc#L436-L487)）遍历每个 Buffer Pool 实例的 flush list，取“最后添加的页”（通过 `oldest_hp` 缓存或 `UT_LIST_GET_LAST`）的 `oldest_modification`，再在各实例间取最小，跳过系统临时表空间的页；由于 flush list 的插入顺序可能不是严格按 `oldest_modification` 递增，这个最小值可能不是真正的最小值。

`buf_pool_get_oldest_modification_lwm()`（[buf0buf.cc:489-512](storage/innobase/buf/buf0buf.cc#L489-L512)）在 approx 的基础上减去最大乱序量：

```cpp
// [buf0buf.cc:489-512] 节选（有省略）
lsn_t buf_pool_get_oldest_modification_lwm(void) {
  const lsn_t lsn = buf_pool_get_oldest_modification_approx();
  if (lsn == 0) return 0;
  const lsn_t lag = buf_flush_list_added->order_lag();
  const lsn_t checkpoint_lsn = pages_persistence->get_checkpoint_lsn();
  if (lsn > lag) {
    return std::max(checkpoint_lsn, lsn - lag);
  } else {
    return checkpoint_lsn;
  }
}
```

因此 `lwm_lsn` 已经内置了“减掉乱序容量”的处理（原文第二段代码里的 `lwm_lsn = lsn - lag` 现在封装在这个函数中），之后只需和 `dpa_lsn` 取 min。

另外，`log_compute_available_for_checkpoint_lsn()` 还做了两步保守限制（[log0chkp.cc:186-240](storage/innobase/log/log0chkp.cc#L186-L240)）：

- 以 `flushed_lsn = peek_first_nonpersisted_lsn()`（即 `log.flushed_to_disk_lsn`）为上限：不能写出比“redo 已落盘位置”还大的 checkpoint，避免与等待 checkpoint 的 log writer 死锁；
- 若 `flushed_lsn < lwm_lsn`，需要把 lsn 退回到某个 Log Block 数据区内部（`log_is_data_lsn(lsn)`），保证 `checkpoint_lsn` 指向数据字节而不是块头/尾，这样恢复时能通过 `first_rec_group` 找到下一个 mtr 组的起点；
- 最终结果不小于当前已有 checkpoint，并单调保存在 `m_available_for_checkpoint_lsn` 中（`update_available_for_checkpoint_lsn()`，[log0chkp.cc:245-270](storage/innobase/log/log0chkp.cc#L245-L270)）。

### 6.2 Checkpointer 线程：何时写、写到哪

> **一句话理解**：`log_checkpointer` 是唯一被允许往磁盘写 checkpoint 的线程。它像铁路调度员，按三种信号决定“现在要不要推进书签”：有人请求、checkpoint 太老了、或者到了固定检查时间。写书签前它会先确认数据页的 fsync 已完成，再把 8 字节的 `checkpoint_lsn` 轮流写进两个书签槽之一。

**`log_checkpointer` 线程**（[log0chkp.cc:851-928](storage/innobase/log/log0chkp.cc#L851-L928)）是唯一被允许写 checkpoint 的线程（用户线程只通过 `request_checkpoint/request_sharp_checkpoint` 提请求）。其循环（`Log_checkpointing::do_work()`）：

1. `update_limits()`（[log0chkp.cc:951-958](storage/innobase/log/log0chkp.cc#L951-L958)）：根据当前 checkpoint 更新 `log_free_check()` 使用的限额；
2. `consider_sync_flush()`（[log0chkp.cc:755-777](storage/innobase/log/log0chkp.cc#L755-L777)）：如果 checkpoint age 接近容量上限，要求 page cleaner 立即同步 flush 脏页；
3. `consider_checkpoint()`（[log0chkp.cc:843-849](storage/innobase/log/log0chkp.cc#L843-L849)）：`should_checkpoint()` 为真时调用 `create_checkpoint()`。

`should_checkpoint()`（[log0chkp.cc:779-841](storage/innobase/log/log0chkp.cc#L779-L841)）判断三个条件：

- 有请求的目标 LSN，且 `oldest_lsn >= requested_checkpoint_lsn`；
- **checkpoint age**（`current_lsn + margin - last_checkpoint_lsn`）达到 `aggressive_checkpoint_min_age()`（checkpoint 越老、越接近容量上限，越激进地写）；
- 周期性检查：距离上次 checkpoint 超过 `innodb_log_checkpointer_every`（默认 1000ms，[log0constants.h:415-416](storage/innobase/include/log0constants.h#L415-L416)、[ha_innodb.cc:23060-23063](storage/innobase/handler/ha_innodb.cc#L23060-L23063)）。

其中“checkpoint age 越大 flush 越激进”的分档阈值（adaptive flush min/max、aggressive checkpoint min）定义在 `log0chkp.h:260-296` 与 [log0chkp.cc:663-688](storage/innobase/log/log0chkp.cc#L663-L688)，会被 page cleaner 用来加速刷脏页。

`create_checkpoint()`（[log0chkp.cc:416-494](storage/innobase/log/log0chkp.cc#L416-L494)）的核心步骤：

1. `checkpoint_lsn = determine_checkpoint_lsn()`，即 `m_available_for_checkpoint_lsn`（[log0chkp.cc:272-282](storage/innobase/log/log0chkp.cc#L272-L282)）；
2. `buf_flush_fsync()`（[log0chkp.cc:436](storage/innobase/log/log0chkp.cc#L436)）：对数据文件执行 fsync（`fil_flush_file_spaces()`，[buf0flu.cc:3349](storage/innobase/buf/buf0flu.cc#L3349)），确保**此前已经写完的脏页数据**落盘；注意 checkpointer 本身不负责刷脏页，只是确认应该已经落盘的脏页写操作完成后再写 checkpoint 头；
3. `save_checkpoint_value(checkpoint_lsn)`（[log0chkp.cc:960-1010](storage/innobase/log/log0chkp.cc#L960-L1010)）→ `ib::redo::handler->store_metadata(CHECKPOINT, ...)` → `log_files_next_checkpoint()`；
4. `update_limits()`、`log_update_exported_lsns()` 更新对外可见的状态变量。

#### 写入 Checkpoint Header：写到含该 LSN 的文件，两个 Header 交替

> **一句话理解**：书签要贴在“它所指的那一页账本”里——用 `log.m_files.find(checkpoint_lsn)` 找到包含这个 LSN 的文件，然后往它的两个书签槽（偏移 512 和 1536）里轮流写。为什么写两份？因为写书签的过程中也可能断电，交替写保证总有一份是上一次的完整旧书签。

`log_files_next_checkpoint(log, next_checkpoint_lsn)`（[log0chkp.cc:284-361](storage/innobase/log/log0chkp.cc#L284-L361)）：

- 加 `writer_mutex`、`m_files_mutex`；
- `next_file = log.m_files.find(next_checkpoint_lsn)`：**找到包含该 checkpoint LSN 的那个文件**；
- 若与上一次 checkpoint 不在同一文件，先往新文件写 Encryption Header（若开启加密），并唤醒 governor（旧文件可能已经可以回收）；
- `log_files_write_checkpoint_low()`（[log0chkp.cc:399-414](storage/innobase/log/log0chkp.cc#L399-L414)）→ `log_checkpoint_header_write()`（[log0files_io.cc:572-609](storage/innobase/log/log0files_io.cc#L572-L609)）：根据 `log.next_checkpoint_header_no` 写到偏移 `LOG_CHECKPOINT_1 (512)` 或 `LOG_CHECKPOINT_2 (1536)`；
- `next_file_handle.fsync()`（[log0chkp.cc:332](storage/innobase/log/log0chkp.cc#L332)）；
- 翻转 `log.next_checkpoint_header_no`（`log_next_checkpoint_header()`，[log0chkp.cc:387-397](storage/innobase/log/log0chkp.cc#L387-L397)），`log_checkpointing->set_checkpoint(next_checkpoint_lsn)`。

Checkpoint Header 在本仓库的序列化只有 8 字节的 `checkpoint_lsn`（偏移 `LOG_CHECKPOINT_LSN = 8`）+ 尾部校验和（[log0files_io.cc:556-570](storage/innobase/log/log0files_io.cc#L556-L570)、[log0types.h:235-239](storage/innobase/include/log0types.h#L235-L239)）。这和原文描述的 8.0 旧格式（Checkpoint Number / LSN / Offset / Buffer Size 四个 8 字节字段）不同：trunk 用 `log.m_files.find(lsn)` 得到“文件 + offset”，不再需要在 checkpoint 里存 offset；用 `Log_file::m_start_lsn` 即可把 LSN 换算到文件偏移；`checkpoint_no` 与 `buf_size` 字段已不再存在（详见[附录 A](#附录-a-版本差异速查)）。

恢复时定位最新 checkpoint 由 `recv_find_max_checkpoint()`（[log0handler.cc:1236-1313](storage/innobase/log/log0handler.cc#L1236-L1313)）完成：

- 遍历 `log.m_files` 中的每个文件；
- 对每个文件读 `HEADER_1`、`HEADER_2` 两个 Checkpoint Header，解析 `checkpoint_lsn` 并校验 checksum；
- 只接受 `file.contains(checkpoint_lsn)` 的记录（LSN 必须落在该文件 LSN 范围内，否则说明文件与 checkpoint 不匹配或文件是旧的）；
- 取其中最大的 `checkpoint_lsn`。`read_checkpoint()`（[log0handler.cc:1104-1177](storage/innobase/log/log0handler.cc#L1104-L1177)）与 `recv_recovery_from_checkpoint_start()`（[log0recv.cc:2387](storage/innobase/log/log0recv.cc#L2387)）从该位点开始恢复。

由于 `Log_format::VERSION_8_0_3` 起 `checkpoint_lsn` 可以指向记录组中间的任意数据字节（[log0types.h:150-152](storage/innobase/include/log0types.h#L150-L152)），恢复时会先用 Log Block 头部的 `first_rec_group` 找到“严格大于 checkpoint_lsn 的下一个组起点”再开始应用（细节文档见 [log0write.cc:551-576](storage/innobase/log/log0write.cc#L551-L576)）。

### 6.3 回收文件：`log_files_governor`

> **一句话理解**：`log_files_governor` 是 redo 文件的“大管家”。一个文件只要同时满足“checkpoint 已经越过它”且“其他日志消费者（归档/克隆等）不再需要它”，就变成 **consumed**，可以被改造成待用的 `_tmp` 或直接删掉；另一边，当正在写的文件快满时，它负责提前创建下一本分册。目标只有一个：**让 `#innodb_redo/` 的磁盘占用稳定在 `innodb_redo_log_capacity` 附近，同时保证写入不断档**。

文件空间的回收在 trunk 由 **`log_files_governor` 线程**（[log0files_governor.cc:1378-1420](storage/innobase/log/log0files_governor.cc#L1378-L1420)）负责，逻辑上取代了原文“达到 checkpoint 后文件循环复用”的旧文件管理：

- 线程循环（每轮最多睡 10ms 或被事件唤醒）调用 `log_files_governor_iteration()`（[log0files_governor.cc:1333-1376](storage/innobase/log/log0files_governor.cc#L1333-L1376)）：
  - 根据当前 checkpoint、registered consumers（MEB/Clone/归档等）与容量目标，决定哪些文件已“consumed”（不再需要），调用 `log_files_mark_consumed_files()`（[log0files_governor.cc:808](storage/innobase/log/log0files_governor.cc#L808)）；
  - `log_files_process_consumed_files()`（[log0files_governor.cc:1011](storage/innobase/log/log0files_governor.cc#L1011)）：把 consumed 文件重命名/改造成 `_tmp` 的 unused file，或删除多余文件，使磁盘上的 redo 总大小符合 `innodb_redo_log_capacity`；
  - 需要更多文件时（`log_writer` 当前文件快满/已满），`log_files_produce_file()`（[log0files_governor.cc:1059-1117](storage/innobase/log/log0files_governor.cc#L1059-L1117)）会创建新文件并切换 `log.m_current_file`；
- `Log_files_capacity`（[log0files_capacity.h:56-200](storage/innobase/include/log0files_capacity.h#L56-L200)）根据 `innodb_redo_log_capacity` 计算 `soft_logical_capacity()` / `hard_logical_capacity()` 与下一个文件大小；当用户线程触达容量限制时，`log_free_check()` 与 writer 的 extra margin（[log0constants.h:332-366](storage/innobase/include/log0constants.h#L332-L366)）会让写入等待 checkpoint 推进，直到页 cleaner 把旧页刷出。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":29,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":28,"rankSpacing":40,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    W["log_writer 推进 write_lsn<br/><small>持续消费当前文件</small>"]:::action
    FULL{"当前文件写满？"}:::decision
    G1["log_files_produce_file<br/><small>创建下一本分册并切换 m_current_file</small>"]:::action
    FILES[("#innodb_redo/#ib_redoN<br/><small>当前 / 待用 / 已消费文件集合</small>")]:::key
    CK["log_checkpointer 线程<br/><small>定期 / 按年龄 / 按请求</small>"]:::action
    CLSN["计算安全 checkpoint_lsn<br/><small>min(lwm_lsn, dpa_lsn, flushed_lsn)</small>"]:::key
    CP["写入含该 LSN 文件的<br/>Checkpoint Header 之一并 fsync"]:::key
    GOV["log_files_governor 线程<br/><small>标记 consumed 文件并调整容量</small>"]:::action
    REC(["崩溃恢复：recv_find_max_checkpoint<br/>从最大合法 checkpoint_lsn 重放"]):::startEnd
    W --> FULL
    FULL -->|"是"| G1 --> FILES
    CK --> CLSN --> CP
    CP -->|"checkpoint 推进"| GOV
    GOV -->|"创建新文件 / 回收为 _tmp / 删除多余"| FILES
    CP --> REC
    FILES -.->|"重启后扫描所有分册"| REC
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef decision fill:#fff8e1,stroke:#ef6c00,color:#e65100,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
```

---

## 7. 总结

> **一句话带走**：改页先记账（mtr）→ 账本按三层编号（sn 纯正文、lsn 含块头尾、文件 offset 再加 2048B 封面）排好 → 业务线程无锁抢号写环形 Log Buffer，writer 装订、flusher 公证、notifier 叫号 → checkpoint 只推进到“脏页已入队、已刷盘、redo 已落盘”三者中最保守的位置，再交给 governor 回收旧分册。

如果用五句话复习整篇文档：

1. **为什么**：Buffer Pool 里的修改比磁盘新，崩溃会丢；Redo 用 WAL 先记账，重启从 checkpoint 重放。
2. **记什么**：Physiological Logging——页级定位（Space/Page）保证可并行，页内只记变化保证日志小；再用 LSN + `FIL_PAGE_LSN` 保证幂等，用 Doublewrite 防止撕裂页。
3. **怎么排**：逻辑层按 `sn` 排正文，物理层每 496B 正文包成 512B Log Block（12B 头 + 4B 尾），文件层按需生成 `#ib_redoN` 分册。
4. **怎么写**：占号（`sn.fetch_add`）→ 抄写 → `recent_written` 打卡 → writer 写 Page Cache → flusher fsync → 按 Log Block 事件槽唤醒提交线程。
5. **怎么擦**：checkpoint = `min(dpa_lsn, lwm_lsn, flushed_lsn)`，写到含该 LSN 的文件的两个 Checkpoint Header 之一；旧文件由 `log_files_governor` 回收。

原文的结论是：Redo Log 通过 **Physiological Logging** 在“小数据量”和“幂等、可按页并发重放”之间取得平衡，并用 **逻辑层（sn）→ 物理层（lsn、Log Block）→ 文件层（offset）** 三层组织写入磁盘，再通过 **Log Buffer 无锁并发写入 + writer/flusher/notifier 流水线 + checkpoint 回收**支撑高并发写入。回到本仓库 trunk，可以用下面三张表收束。

### 7.1 三层数据组织

| 层级 | 编号/索引 | 数据结构 | 关键常量/函数 |
| --- | --- | --- | --- |
| 逻辑 REDO 层 | `sn`（只枚举数据字节） | 多个 Redo Record 连成的 mtr 组；单条带 `MLOG_SINGLE_REC_FLAG`，多条以 `MLOG_MULTI_REC_END` 结束 | `log_t::sn`（[log0sys.h:103](storage/innobase/include/log0sys.h#L103)）、`log_translate_sn_to_lsn()`（[log0log.h:86-89](storage/innobase/include/log0log.h#L86-L89)）、`MLOG_SINGLE_REC_FLAG` / `MLOG_MULTI_REC_END` |
| 物理 REDO 层 | `lsn`（枚举块头块尾 + 数据） | 512B Log Block：12B Header（hdr_no / data_len / first_rec_group / epoch_no）+ 496B data + 4B checksum | `OS_FILE_LOG_BLOCK_SIZE=512`、`LOG_BLOCK_HDR_SIZE=12`、`LOG_BLOCK_TRL_SIZE=4`、`LOG_BLOCK_DATA_SIZE=496`（[log0constants.h:296-313](storage/innobase/include/log0constants.h#L296-L313)） |
| 文件层 | 文件内 `offset` | `#innodb_redo/#ib_redoN` 文件；每个文件前 2048B 为 4 个 header 区 Block；文件按需创建、由 governor 回收 | `LOG_FILE_HDR_SIZE=2048`、`Log_file::offset()`（[log0types.h:531-538](storage/innobase/include/log0types.h#L531-L538)）、`innodb_redo_log_capacity` |

### 7.2 LSN 家族与写入流水线

| 名称 | 通俗理解 / 含义 | 更新者 | 源码 |
| --- | --- | --- | --- |
| `log.sn` | **取号机**：已预留的正文字节总数（不含块头尾） | 用户线程 `fetch_add` | [log0sys.h:98-103](storage/innobase/include/log0sys.h#L98-L103)、[log0buf.cc:565](storage/innobase/log/log0buf.cc#L565) |
| `log_buffer_ready_for_write_lsn()` | **连续抄完的水位**：所有并发写 Log Buffer 已完成的最大 LSN（`recent_written.tail()`） | `log_writer` 调 `log_advance_ready_for_write_lsn()` | [log0buf.h:232-235](storage/innobase/include/log0buf.h#L232-L235)、[log0buf.cc:1253-1297](storage/innobase/log/log0buf.cc#L1253-L1297) |
| `log.write_lsn` | **已交给操作系统的水位**：已写入 Page Cache 的 LSN 末尾 | `log_writer` | [log0sys.h:166-168](storage/innobase/include/log0sys.h#L166-L168)、[log0write.cc:1797](storage/innobase/log/log0write.cc#L1797) |
| `log.flushed_to_disk_lsn` | **已真正落盘的水位**：已 fsync 到磁盘的 LSN 末尾 | `log_flusher` | [log0sys.h:223-224](storage/innobase/include/log0sys.h#L223-L224)、[log0write.cc:2472](storage/innobase/log/log0write.cc#L2472) |
| `buf_flush_list_added->smallest_not_added_lsn()` | **脏页入队水位**：脏页都已加入 flush list 的 LSN 边界（旧称 `dpa_lsn`；原 `recent_closed`） | 用户线程 `report_added()` + `advance_tail()` | [buf0flu.h:419-423](storage/innobase/include/buf0flu.h#L419-L423)、[buf0flu.cc:4147-4161](storage/innobase/buf/buf0flu.cc#L4147-L4161) |
| `m_available_for_checkpoint_lsn` | **安全 checkpoint 上界**：`min(lwm_lsn, dpa_lsn, flushed_lsn)` | `log_checkpointer` | [log0chkp.cc:143-270](storage/innobase/log/log0chkp.cc#L143-L270) |
| `log.last_checkpoint_lsn` | **已落笔的书签**：已写入磁盘 checkpoint header 的恢复起点 | `log_checkpointer` | [log0chkp.cc:284-361](storage/innobase/log/log0chkp.cc#L284-L361) |

### 7.3 与原文概念对照

| 原文概念 | 本仓库 trunk 对应实现 |
| --- | --- |
| `mtr_start` / `mtr_commit` 收集 `m_log` | `mtr_t::start()/commit()` + `Command::prepare_write/write/execute`（[mtr0mtr.cc:480-800](storage/innobase/mtr/mtr0mtr.cc#L480-L800)） |
| `log_buffer_reserve` 的 `log.sn.fetch_add(len)` | `log_buffer_reserve()` → `log_buffer_s_lock_enter_reserve()` 中的 `sn.fetch_add(len)`（[log0buf.cc:550-584](storage/innobase/log/log0buf.cc#L550-L584)、[log0buf.cc:890-925](storage/innobase/log/log0buf.cc#L890-L925)） |
| `link_buf` / `log.recent_written` / `write_lsn` / `buf_ready_for_write_lsn` | `Link_buf<lsn_t> log.recent_written` + `log.write_lsn` + `log_buffer_ready_for_write_lsn()`（[ut0link_buf.h:77-195](storage/innobase/include/ut0link_buf.h#L77-L195)、[log0write.cc:2237-2327](storage/innobase/log/log0write.cc#L2237-L2327)） |
| `log_writer` / `log_flusher` / notifier 线程与 `log_write_up_to` | 五个后台线程 + 按 Log Block 的 event 数组（[log0write.cc:850-945](storage/innobase/log/log0write.cc#L850-L945)、[log0write.cc:2639-2871](storage/innobase/log/log0write.cc#L2639-L2871)） |
| `log_checkpointer`、`lwm_lsn`、`dpa_lsn`、`recent_closed.capacity()` | `Log_checkpointing` + `buf_pool_get_oldest_modification_lwm()` + `buf_flush_list_added->order_lag()`（[log0chkp.cc:143-243](storage/innobase/log/log0chkp.cc#L143-L243)、[buf0buf.cc:489-512](storage/innobase/buf/buf0buf.cc#L489-L512)） |
| 双 Checkpoint Block（0 号文件、字段含 Number/LSN/Offset/BufSize） | 每个文件都有两个 Checkpoint Header，只存 8 字节 `checkpoint_lsn`，由 `log_files_next_checkpoint()` 写到包含该 LSN 的文件（[log0chkp.cc:284-361](storage/innobase/log/log0chkp.cc#L284-L361)、[log0files_io.cc:556-609](storage/innobase/log/log0files_io.cc#L556-L609)） |
| 固定 `ib_logfile0..N` 循环复用 | `#innodb_redo/#ib_redoN` 按需创建 + `innodb_redo_log_capacity` + `log_files_governor` 回收（[log0files_governor.cc:1378-1420](storage/innobase/log/log0files_governor.cc#L1378-L1420)、[log0files_capacity.h:56-200](storage/innobase/include/log0files_capacity.h#L56-L200)） |
| MLOG 记录类型（"多达 65 种"） | `mlog_id_t` 66 个枚举项中 45 个有效类型 + 19 个 OBSOLETE + 2 个特殊值（[mtr0types.h:59-281](storage/innobase/include/mtr0types.h#L59-L281)） |

至此，原文各章的核心论点在 trunk 源码中都能找到对应实现；差异主要集中在**文件格式与容量管理（8.0.30+）**、**Checkpoint Header 内容**、**`recent_closed`→`buf_flush_list_added` 命名与实现**，以及 **`MLOG_REC_UPDATE_IN_PLACE` 增加了索引元数据与系统列**。这些都在[附录 A](#附录-a-版本差异速查)逐项列出。

---

## 8. 延伸问答：REDO 与 Binlog 的职责边界

> **一句话理解**：redo 是 InnoDB 的“**页级修复手册**”，binlog 是 Server 层的“**事务交付清单**”。redo 的主要用途是崩溃恢复，但它的职责不止于崩溃恢复；binlog 也替代不了 redo 做崩溃恢复。

### 8.1 REDO 不只是“崩溃后用的日志”

崩溃恢复是 redo 最核心的用途，但 redo 在正常运行时也一直在发挥作用：

- **让数据页可以延迟刷盘**：修改只写连续顺序的 redo，脏页可以批量、延后写回，避免每次 SQL 都随机写数据页；
- **保证 WAL 和持久性**：提交时 redo 落盘，事务才算持久化；
- **保证 mtr 级别的原子性**：一次页分裂/合并涉及多个页的修改，靠 redo 整组重放恢复；
- **支撑物理备份、Clone 追平**：备份/克隆时用 redo 把拷贝期间的变化补齐；
- 崩溃恢复是最核心的用途，但不是唯一用途。

### 8.2 为什么 Binlog 不能做崩溃恢复？

关键在于：**崩溃可能把 InnoDB 页留在“物理上半新半旧”的状态，只有 redo 知道怎么把页修回一致；binlog 只知道逻辑上发生了什么。**

| 维度 | redo | binlog |
| --- | --- | --- |
| 所在层 | InnoDB 存储引擎层 | MySQL Server 层 |
| 记录内容 | 页级物理-逻辑修改：“哪个页、页内哪里、改成什么” | 逻辑变更：SQL 语句或行变更事件 |
| 覆盖面 | 所有 InnoDB 持久页修改，包括页分裂合并、undo、change buffer、系统页维护等内部操作 | 事务级数据变更、DDL 等；**不记录引擎内部页维护** |
| 是否必须开启 | InnoDB 必须持续维护 | 可以被关闭，还可以指定不同 binlog 格式 |
| 幂等手段 | 页头 `FIL_PAGE_LSN` + LSN，能跳过已应用的 redo | 没有页级 LSN，不能判断某个页内修改是否已经做过 |
| 能否修复不完整页 | 能，因为记录的是页内操作 | 不能，逻辑事件不知道怎么修一个写坏了一半的页 |

具体来说：

1. **binlog 不记录物理页维护操作**  
   一次插入可能导致页分裂、目录槽调整、页头指针变化；后台 purge、change buffer merge、undo 页维护也有大量内部修改。这些不会作为业务行事件写进 binlog，但崩溃恢复必须把它们修正确。

2. **逻辑日志无法安全地“半途重做”**  
   崩溃时，一个 UPDATE 可能已经把聚簇索引页改了，二级索引页还没改；或者页写到一半变成撕裂页。binlog 里的行事件只能告诉你去“改哪一行”，无法判断这个页当前物理结构缺了哪一块，重复执行还可能把已做过的修改再做一遍。

3. **redo 是 WAL 和延迟刷页的基础**  
   因为 redo 足够小、顺序写、带 LSN，InnoDB 才能先改内存页、晚点再刷盘，并保证“刷页前 redo 已落盘”。binlog 记录的是逻辑事件，不能取代这一层页保护。

4. **binlog 可能根本不存在**  
   binlog 是 Server 层可关闭的功能，也不是每个存储引擎都依赖它；而 InnoDB 必须用自己的 redo 独立完成引擎恢复，不能假设 binlog 一定开启且格式合适。

5. **binlog 缺少“页面已应用到哪”的位置信息**  
   redo 重放时可以看页头记录的 LSN，决定哪些记录跳过；binlog 没有这种页级进度，做不到物理重放的幂等。

### 8.3 Binlog 在崩溃恢复中的真实角色

binlog 并不是和崩溃恢复完全无关。崩溃恢复时两者是**配合关系**：

- **InnoDB 先用 redo 做引擎恢复**：把数据页恢复成崩溃前的物理一致状态；
- **Server 层再用 binlog/事务状态处理提交与回滚**：尤其是事务提交的两阶段提交（2PC）过程中，有些事务可能处于“redo 已 prepare，但还没写 binlog”或“binlog 已写，但还没最终提交”的状态；恢复时要结合 binlog 判断这个事务应该提交还是回滚，保证引擎数据和 binlog 一致。

分工可以记成：

> **redo 负责“把页修好”，binlog 负责“把事务交付出去”。**  
> 崩溃恢复时，先把页修到一致，再决定哪些事务算提交成功、哪些要回滚；复制、CDC、按时间点恢复则主要依赖 binlog。

### 8.4 一句话总结

redo 的用途不止于崩溃恢复，但在崩溃恢复上不可替代：它是**引擎内部的页级修复手册**；binlog 是**事务提交后的逻辑变更清单**，适合复制和审计，却无法修复半成品的物理页。

---

## 附录 A 版本差异速查

> 原文《庖丁解InnoDB之REDO LOG》写于 2020-02-27，基于 MySQL 8.0。本仓库为 MySQL 26.10.0 Innovation trunk，Redo Log 在 8.0.30 引入了新文件格式（`Log_format::VERSION_8_0_30`）与容量管理。下表只列出能在当前源码中**直接验证**的差异或补充；未列出的原则（WAL、Physiological Logging、LSN 幂等、per-block event 唤醒、双 checkpoint header 交替）trunk 与原文一致。

| 主题 | 原文（8.0）描述 | 本仓库 trunk（26.10.0） | 源码依据 |
| --- | --- | --- | --- |
| Redo 文件命名与管理 | `ib_logfile0`、`ib_logfile1`……；`innodb_log_files_in_group` 指定文件个数；预创建固定文件并**循环使用**；每个文件开头 4 个 Block 预留，只有 0 号文件的中间 Block 存 Checkpoint，其他文件留空 | `#innodb_redo/#ib_redoN`（先以 `_tmp` 创建再改名）；按需创建，当前文件写满后由 `log_files_produce_file()` 切到新文件，不在文件内回绕；总容量由 `innodb_redo_log_capacity` 控制（默认 100MB，范围 8MB..512GB），目标 `LOG_N_FILES = 32`；`Log_files_capacity` 计算 soft/hard logical capacity（约物理容量的 `(32-2)/32`）与下一文件大小；`log_files_governor` 线程回收 consumed 文件；**每个文件都有 File Header、两个 Checkpoint Header、Encryption Header**。旧格式仅保留识别/校验用的 `Log_files_ruleset::PRE_8_0_30` 枚举、旧文件名生成与格式校验（[log0pre_8_0_30.cc:45-70](storage/innobase/log/log0pre_8_0_30.cc#L45-L70)） | [log0types.h:137-190](storage/innobase/include/log0types.h#L137-L190)、[log0constants.h:72-103](storage/innobase/include/log0constants.h#L72-L103)、[ha_innodb.cc:22839-22844](storage/innobase/handler/ha_innodb.cc#L22839-L22844)、[log0files_io.cc:672-711](storage/innobase/log/log0files_io.cc#L672-L711)、[log0files_capacity.h:104-153](storage/innobase/include/log0files_capacity.h#L104-L153)、[log0files_governor.cc:1378-1420](storage/innobase/log/log0files_governor.cc#L1378-L1420) |
| Log Block Header 第 4 个字段 & 数据区大小 | 12B Header：4B `hdr_no`（最高位 Flush Flag）+ 2B `data_len` + 2B `first_rec_group` + **4B `checkpoint_no`**；中间数据区 **498 字节** | 12B Header 的第 4 个字段是 **`epoch_no`**（`LOG_BLOCK_EPOCH_NO` @8，与 `hdr_no` 共同 `<epoch_no, hdr_no>` 唯一标识块）；旧 Flush Bit 只保留常量 `LOG_BLOCK_FLUSH_BIT_MASK`，`log_block_get_hdr_no()` 会屏蔽它；`data_len` 最高位 `0x8000` 是加密标志；数据区大小为 `LOG_BLOCK_DATA_SIZE = 512 - 12 - 4 = 496`（原文 498 应系笔误） | [log0constants.h:247-313](storage/innobase/include/log0constants.h#L247-L313)、[log0files_io.h:462-535](storage/innobase/include/log0files_io.h#L462-L535)、[log0files_io.h:604-628](storage/innobase/include/log0files_io.h#L604-L628) |
| Checkpoint Header 内容 | 每个 Checkpoint Block 含 4 个 8 字节字段：Checkpoint Number、Checkpoint LSN、Checkpoint Offset、Log Buffer Size | `Log_checkpoint_header` 只有 `m_checkpoint_lsn`；`log_checkpoint_header_serialize()` 只写偏移 `LOG_CHECKPOINT_LSN = 8` 的 8 字节 + 尾部 CRC32；offset 由 `Log_file::offset()`/`Log_files_dict` 推导，不再存 number/offset/buf_size；`log_files_next_checkpoint()` 写到包含该 checkpoint_lsn 的文件中 | [log0types.h:235-239](storage/innobase/include/log0types.h#L235-L239)、[log0constants.h:241-245](storage/innobase/include/log0constants.h#L241-L245)、[log0files_io.cc:556-570](storage/innobase/log/log0files_io.cc#L556-L570)、[log0chkp.cc:284-361](storage/innobase/log/log0chkp.cc#L284-L361) |
| Checkpoint 计算公式 | 第一版 `min(lwm_lsn, dpa_lsn)`；第二版 `lwm_lsn = buf_pool_get_oldest_modification_approx() - recent_closed.capacity()`；`dpa_lsn = log_buffer_dirty_pages_added_up_to_lsn(log)` | `dpa_lsn = buf_flush_list_added->smallest_not_added_lsn()`；`lwm_lsn = buf_pool_get_oldest_modification_lwm()`（内部已减去 `buf_flush_list_added->order_lag()` 并下限为上次 checkpoint）；再与 `flushed_lsn = peek_first_nonpersisted_lsn()`（即 `flushed_to_disk_lsn`）取 min，并调整到合法数据 LSN；结果单调递增保存于 `m_available_for_checkpoint_lsn` | [log0chkp.cc:143-270](storage/innobase/log/log0chkp.cc#L143-L270)、[buf0buf.cc:436-512](storage/innobase/buf/buf0buf.cc#L436-L512)、[log0chkp.cc:199-240](storage/innobase/log/log0chkp.cc#L199-L240) |
| `recent_closed` 命名与实现 | `log.recent_closed`，一个 `Link_buf`，容量为“最大乱序范围”，通过 `recent_closed.capacity()` 减去 | `log_t` 中已无 `recent_closed` 字段；改为全局 `buf_flush_list_added`（类 `Buf_flush_list_added_lsns`，注释明确 “Earlier it was known as recent_closed buffer”），内部 `Link_buf<lsn_t> m_buf_added_lsns`，容量 `innodb_buf_flush_list_added_size`（默认 2MB），由 `order_lag()` 返回 | [buf0flu.h:375-447](storage/innobase/include/buf0flu.h#L375-L447)、[buf0flu.cc:4129-4176](storage/innobase/buf/buf0flu.cc#L4129-L4176)、[log0constants.h:502-509](storage/innobase/include/log0constants.h#L502-L509)、[ha_innodb.cc:23006-23014](storage/innobase/handler/ha_innodb.cc#L23006-L23014) |
| Redo 类型数量与编号 | “到 MySQL 8.0 为止已有多达 65 种”；示例用 `MLOG_REC_INSERT`、`MLOG_REC_UPDATE_IN_PLACE`、`MLOG_REC_DELETE` | `enum mlog_id_t` 共 66 个枚举项：45 个有效类型 + 19 个 `OBSOLETE_*` + `MLOG_SINGLE_REC_FLAG`(128) + `MLOG_BIGGEST_TYPE` 哨兵；`MLOG_REC_INSERT=67`、`MLOG_REC_CLUST_DELETE_MARK=68`、`MLOG_REC_DELETE=69`、`MLOG_REC_UPDATE_IN_PLACE=70`，旧编号如 `OBSOLETE_MLOG_REC_UPDATE_IN_PLACE_8027=13` 已废弃；公共头仍为 `type(1B) + 压缩 space_id + 压缩 page_no`（单记录时 type 带 `0x80` 标志） | [mtr0types.h:59-281](storage/innobase/include/mtr0types.h#L59-L281)、[mtr0log.ic:140-162](storage/innobase/include/mtr0log.ic#L140-L162)、[mtr0log.cc:134-161](storage/innobase/mtr/mtr0log.cc#L134-L161) |
| `MLOG_REC_UPDATE_IN_PLACE` 记录体 | `Type + Space ID + Page Number + Record Offset + Update Field Count + (Field Number, Data Length, Data)...` | 公共头之后依次为：`mlog_open_and_write_index()` 的**索引元数据**（index log version / flag / 列数 / 字段 fixed_len+NOT_NULL / instant-versioned 信息）→ `flags`(1B) → 系统列（聚簇：压缩 trx_id 位置 + 7B roll_ptr + 压缩 trx_id；二级：3 个 dummy 0）→ 2B `Record Offset`（**未压缩**）→ `row_upd_index_write_log()` 的 `info_bits`(1B) + 压缩 `n_fields` + 每字段 `field_no(压缩) + len(压缩) + data`；解析见 `btr_cur_parse_update_in_place()` | [btr0cur.cc:3133-3181](storage/innobase/btr/btr0cur.cc#L3133-L3181)、[btr0cur.cc:3184](storage/innobase/btr/btr0cur.cc#L3184)、[mtr0log.cc:704-859](storage/innobase/mtr/mtr0log.cc#L704-L859)、[row0upd.cc:558-600](storage/innobase/row/row0upd.cc#L558-L600)、[row0upd.cc:603-754](storage/innobase/row/row0upd.cc#L603-L754)、[log0redo.cc:541-552](storage/innobase/log/log0redo.cc#L541-L552) |
| MTR → Log Buffer 入口 | `mtr_commit` 收集 `m_log` 并调用 `log_buffer_reserve` / `log_buffer_write` | `mtr_commit` → `mtr_t::Command::execute()` → `prepare_write()`（单记录置 `MLOG_SINGLE_REC_FLAG`，多记录追加 `MLOG_MULTI_REC_END`）→ `write()` → `ib::redo::handler->write_mtr()` → `log_buffer_reserve()` / `log_buffer_write()` / `log_buffer_write_completed()`；`mtr_t::Impl::m_log` 是 `mtr_buf_t`（`dyn_buf_t<DYN_ARRAY_DATA_SIZE>`）；Handler 还负责 `first_rec_group` 设置与释放 S 锁 | [mtr0mtr.cc:577-601](storage/innobase/mtr/mtr0mtr.cc#L577-L601)、[mtr0mtr.cc:673-800](storage/innobase/mtr/mtr0mtr.cc#L673-L800)、[log0handler.cc:263-329](storage/innobase/log/log0handler.cc#L263-L329)、[dyn0buf.h:416](storage/innobase/include/dyn0buf.h#L416) |
| `log.sn.fetch_add(len)` 预留 | 直接 `fetch_add` 得到 `start_sn` | `log_buffer_reserve()` 调 `log_buffer_s_lock_enter_reserve()` 做 `log.sn.fetch_add(len)`；若返回值带最高位 `SN_LOCKED`（`log.sn` 被 x-lock，例如 log buffer 扩容），需 `log_buffer_s_lock_wait()` 等待解锁后继续；返回 `Log_handle{start_lsn, end_lsn}` | [log0buf.cc:550-584](storage/innobase/log/log0buf.cc#L550-L584)、[log0buf.cc:890-925](storage/innobase/log/log0buf.cc#L890-L925)、[log0constants.h:161-162](storage/innobase/include/log0constants.h#L161-L162)、[log0sys.h:98-109](storage/innobase/include/log0sys.h#L98-L109) |
| 后台日志线程与 `innodb_log_writer_threads` | 固定 `log_writer`、`log_flusher`、`log_write_notifier`、`log_flush_notifier`；以及 `log_checkpointer` | `log_start_background_threads()` 启动 writer / flusher / write_notifier / flush_notifier / **`log_files_governor`** 五个线程，`log_checkpointer` 由 `Log_checkpointing::start_thread()` 单独启动；新增 `innodb_log_writer_threads`：OFF 时用户线程在 `log_write_up_to()` 中走 `log_self_write_up_to()` 自己写/刷（默认值按 vCPU 数与 binlog 开关决定）；另有 `write_ahead_buf`（`innodb_log_write_ahead_size`，默认 8KB）避免 read-on-write | [log0log.cc:760-801](storage/innobase/log/log0log.cc#L760-L801)、[log0chkp.cc:930-936](storage/innobase/log/log0chkp.cc#L930-L936)、[ha_innodb.cc:22866-22875](storage/innobase/handler/ha_innodb.cc#L22866-L22875)、[ha_innodb.cc:22920-22940](storage/innobase/handler/ha_innodb.cc#L22920-L22940)、[log0write.cc:953](storage/innobase/log/log0write.cc#L953)、[log0constants.h:520-528](storage/innobase/include/log0constants.h#L520-L528) |
| 作用于 Space 的 REDO 语义 | `MLOG_FILE_CREATE / DELETE / RENAME`，声称“文件操作结束后才记录”，恢复时主要做检查 | 新增 `MLOG_FILE_EXTEND`(65) 与 `MLOG_INDEX_LOAD`(61)；`fil_op_write_log()` 写 `type + space_id + page_no=0 + [flags 4B(仅 CREATE)] + name_len(2B) + 名称`（RENAME 追加新名称，EXTEND 为 8B offset + 8B size）；`fil_name_write_rename()` 注释表明重命名是**先写 redo 再物理 rename**（checkpoint 可发生在两者之间）；恢复时 `is_space_record()` 将这几类分流给 `fil_tablespace_redo_*`，不走页应用 | [mtr0types.h:153-160](storage/innobase/include/mtr0types.h#L153-L160)、[mtr0types.h:243-244](storage/innobase/include/mtr0types.h#L243-L244)、[fil0fil.cc:4130-4184](storage/innobase/fil/fil0fil.cc#L4130-L4184)、[fil0fil.cc:4511-4527](storage/innobase/fil/fil0fil.cc#L4511-L4527)、[fil0fil.cc:4536-4565](storage/innobase/fil/fil0fil.cc#L4536-L4565)、[log0redo.cc:848-870](storage/innobase/log/log0redo.cc#L848-L870) |
| 重放幂等与 Doublewrite | 页 LSN 记录在 `FIL_PAGE_LSN`，重放跳过已应用 redo；Doublewrite 保证找到正确 Page 状态 | 原则一致，当前落点：`FIL_PAGE_LSN = 16`；`buf_flush_init_for_writing()` 把 `newest_lsn` 写入页头；刷页走 `dblwr::write()`；恢复时 `page_lsn = mach_read_from_8(page + FIL_PAGE_LSN)`，仅 `recv->start_lsn >= page_lsn` 才应用 | [fil0types.h:67](storage/innobase/include/fil0types.h#L67)、[buf0flu.cc:758-840](storage/innobase/buf/buf0flu.cc#L758-L840)、[buf0flu.cc:943-1035](storage/innobase/buf/buf0flu.cc#L943-L1035)、[log0recv.cc:1652-1778](storage/innobase/log/log0recv.cc#L1652-L1778) |

---

## 附录 B 源码索引

| 文件 | 主要内容 | 关键符号 / 行号 |
| --- | --- | --- |
| [log0constants.h](storage/innobase/include/log0constants.h) | Redo 所有布局常量、默认值 | 文件命名/容量 [L72-103](storage/innobase/include/log0constants.h#L72-L103)；文件头/Checkpoint/Block 常量 [L141-322](storage/innobase/include/log0constants.h#L141-L322)；margin 与各 sysvar 默认值 [L324-529](storage/innobase/include/log0constants.h#L324-L529) |
| [log0types.h](storage/innobase/include/log0types.h) | 基础类型、`Log_format`、文件/Checkpoint/Block 元数据结构与 `Log_file::offset` | `Log_format` [L137-168](storage/innobase/include/log0types.h#L137-L168)；`Log_files_ruleset` [L170-190](storage/innobase/include/log0types.h#L170-L190)；`Log_data_block_header` [L241-263](storage/innobase/include/log0types.h#L241-L263)；`Log_file`/`offset` [L458-575](storage/innobase/include/log0types.h#L458-L575) |
| [log0sys.h](storage/innobase/include/log0sys.h) | 全局 `log_t` 定义（sn、缓冲区、LSN 指针、线程信号、文件集合、checkpoint 状态） | 写入侧字段 [L80-194](storage/innobase/include/log0sys.h#L80-L194)；flusher/notifier 字段 [L196-401](storage/innobase/include/log0sys.h#L196-L401)；文件管理 [L403-482](storage/innobase/include/log0sys.h#L403-L482) |
| [log0log.h](storage/innobase/include/log0log.h) | `sn↔lsn` 换算、`log_get_lsn`、日志系统初始化/线程控制 | `log_translate_sn_to_lsn` [L86-89](storage/innobase/include/log0log.h#L86-L89)；`log_translate_lsn_to_sn` [L95-122](storage/innobase/include/log0log.h#L95-L122)；`log_get_lsn` [L167-169](storage/innobase/include/log0log.h#L167-L169) |
| [log0buf.h](storage/innobase/include/log0buf.h) | Log Buffer API | `Log_handle` [L68-74](storage/innobase/include/log0buf.h#L68-L74)；`log_buffer_reserve/write/write_completed/set_first_record_group` [L84-158](storage/innobase/include/log0buf.h#L84-L158)；`log_buffer_ready_for_write_lsn` [L232-235](storage/innobase/include/log0buf.h#L232-L235)；`log_advance_ready_for_write_lsn` [L250-253](storage/innobase/include/log0buf.h#L250-L253) |
| [log0write.h](storage/innobase/include/log0write.h) | 写/刷盘线程与 `log_write_up_to` 声明 | `log_write_up_to` [L58-63](storage/innobase/include/log0write.h#L58-L63)；线程入口 [L109-123](storage/innobase/include/log0write.h#L109-L123) |
| [log0chkp.h](storage/innobase/include/log0chkp.h) | `Log_checkpointing` 类、checkpoint/刷脏阈值、checkpoint 写入接口 | `Log_checkpointing` [L109-396](storage/innobase/include/log0chkp.h#L109-L396)；checkpoint age [L400-427](storage/innobase/include/log0chkp.h#L400-L427)；`log_files_next_checkpoint` 等 [L450-490](storage/innobase/include/log0chkp.h#L450-L490) |
| [log0files_io.h](storage/innobase/include/log0files_io.h) | Log Block Header/Trailer & checksum 内联访问器 | `log_block_get/set_*` [L462-628](storage/innobase/include/log0files_io.h#L462-L628)；`log_data_block_header_serialize/deserialize` [L630-654](storage/innobase/include/log0files_io.h#L630-L654) |
| [log0files_dict.h](storage/innobase/include/log0files_dict.h) | 内存中的 Redo 文件字典 | `Log_files_dict` [L55-170](storage/innobase/include/log0files_dict.h#L55-L170)；`find(lsn)` [log0files_dict.cc L80-100](storage/innobase/log/log0files_dict.cc#L80-L100) |
| [log0files_capacity.h](storage/innobase/include/log0files_capacity.h) | 容量计算与 resize 目标 | `Log_files_capacity` [L56-200](storage/innobase/include/log0files_capacity.h#L56-L200) |
| [log0recv.h](storage/innobase/include/log0recv.h) | Recovery 数据结构与接口 | `recv_t` [L306](storage/innobase/include/log0recv.h#L306)；`recv_sys_t` [L422](storage/innobase/include/log0recv.h#L422) |
| [mtr0mtr.h](storage/innobase/include/mtr0mtr.h) | `mtr_t`、`Command`、日志模式 | `mtr_start/mtr_commit` [L50-56](storage/innobase/include/mtr0mtr.h#L50-L56)；`mtr_t::Impl` [L173-220](storage/innobase/include/mtr0mtr.h#L173-L220) |
| [mtr0types.h](storage/innobase/include/mtr0types.h) | `mlog_id_t` 全部 Redo 记录类型 | `enum mlog_id_t` [L59-281](storage/innobase/include/mtr0types.h#L59-L281)；`MLOG_MULTI_REC_END`/`MLOG_FILE_*`/`MLOG_REC_UPDATE_IN_PLACE` 等 [L146-277](storage/innobase/include/mtr0types.h#L146-L277) |
| [mtr0log.h](storage/innobase/include/mtr0log.h) / [mtr0log.ic](storage/innobase/include/mtr0log.ic) | 写日志的公共头、`mlog_open`、`mlog_write_initial_log_record_low/fast` | `mlog_write_initial_log_record_low` [L147-162](storage/innobase/include/mtr0log.ic#L147-L162)；`mlog_write_initial_log_record_fast` [L169-201](storage/innobase/include/mtr0log.ic#L169-L201) |
| [dyn0buf.h](storage/innobase/include/dyn0buf.h) | `mtr_buf_t` 的定义 | `mtr_buf_t` [L416](storage/innobase/include/dyn0buf.h#L416) |
| [ut0link_buf.h](storage/innobase/include/ut0link_buf.h) | `Link_buf` 无锁区间追踪 | `Link_buf` [L77-195](storage/innobase/include/ut0link_buf.h#L77-L195)；`add_link_advance_tail` [L277-302](storage/innobase/include/ut0link_buf.h#L277-L302)；`advance_tail_until` [L304-387](storage/innobase/include/ut0link_buf.h#L304-L387) |
| [buf0buf.h](storage/innobase/include/buf0buf.h) / [buf0flu.h](storage/innobase/include/buf0flu.h) | 页 LSN 字段、脏页 LSN 水位、`Buf_flush_list_added_lsns` | `get_oldest/newest_lsn` [buf0buf.h L1353-1378](storage/innobase/include/buf0buf.h#L1353-L1378)；`buf_pool_get_oldest_modification_lwm` [buf0buf.h L317-348](storage/innobase/include/buf0buf.h#L317-L348)；`Buf_flush_list_added_lsns` [buf0flu.h L375-447](storage/innobase/include/buf0flu.h#L375-L447) |
| [fil0types.h](storage/innobase/include/fil0types.h) | 页头 `FIL_PAGE_LSN` 等常量 | `FIL_PAGE_LSN = 16` [L67](storage/innobase/include/fil0types.h#L67) |
| [log0log.cc](storage/innobase/log/log0log.cc) | Redo 架构文档、`log_sys`、后台线程启动、初始化 | 架构文档 `PAGE_INNODB_REDO_LOG` [L143-431](storage/innobase/log/log0log.cc#L143-L431)；`log_start_background_threads` [L760-801](storage/innobase/log/log0log.cc#L760-L801)；`log_sys_init` [L1494](storage/innobase/log/log0log.cc#L1494) |
| [log0buf.cc](storage/innobase/log/log0buf.cc) | Log Buffer 文档与预留/写入/完成/推进实现 | `PAGE_INNODB_REDO_LOG_BUF` [L93-473](storage/innobase/log/log0buf.cc#L93-L473)；`log_buffer_s_lock_enter_reserve` [L550-584](storage/innobase/log/log0buf.cc#L550-L584)；`log_buffer_reserve` [L890-925](storage/innobase/log/log0buf.cc#L890-L925)；`log_buffer_write` [L937-1074](storage/innobase/log/log0buf.cc#L937-L1074)；`log_buffer_write_completed` [L1076-1140](storage/innobase/log/log0buf.cc#L1076-L1140)；`log_advance_ready_for_write_lsn` [L1253-1297](storage/innobase/log/log0buf.cc#L1253-L1297) |
| [log0write.cc](storage/innobase/log/log0write.cc) | 后台写线程文档、writer/flusher/notifier、`log_write_up_to` | 线程与格式文档 [L108-683](storage/innobase/log/log0write.cc#L108-L683)；`log_write_up_to` [L1058-1170](storage/innobase/log/log0write.cc#L1058-L1170)；`log_writer_write_buffer` [L2123-2219](storage/innobase/log/log0write.cc#L2123-L2219)；`log_writer` [L2237-2327](storage/innobase/log/log0write.cc#L2237-L2327)；`log_flush_low` [L2428-2500](storage/innobase/log/log0write.cc#L2428-L2500)；`log_flusher` [L2502-2627](storage/innobase/log/log0write.cc#L2502-L2627)；两个 notifier [L2639-2871](storage/innobase/log/log0write.cc#L2639-L2871) |
| [log0chkp.cc](storage/innobase/log/log0chkp.cc) | Checkpoint 计算、写入、线程循环 | `log_compute_available_for_checkpoint_lsn` [L143-243](storage/innobase/log/log0chkp.cc#L143-L243)；`log_files_next_checkpoint` [L284-361](storage/innobase/log/log0chkp.cc#L284-L361)；`create_checkpoint` [L416-494](storage/innobase/log/log0chkp.cc#L416-L494)；`should_checkpoint` [L779-841](storage/innobase/log/log0chkp.cc#L779-L841)；`do_work` [L851-928](storage/innobase/log/log0chkp.cc#L851-L928) |
| [log0handler.cc](storage/innobase/log/log0handler.cc) | MTR 写入口 `write_mtr`、commit 等待持久化、checkpoint 读取 | `Handler::write_mtr` [L263-329](storage/innobase/log/log0handler.cc#L263-L329)；`persist_smaller_than` [L476-491](storage/innobase/log/log0handler.cc#L476-L491)；`read_checkpoint` [L1104-1177](storage/innobase/log/log0handler.cc#L1104-L1177)；`recv_find_max_checkpoint` [L1236-1313](storage/innobase/log/log0handler.cc#L1236-L1313) |
| [log0files_io.cc](storage/innobase/log/log0files_io.cc) | 文件头/Checkpoint/Block IO 序列化、路径/文件名校验 | `log_file_header_serialize/deserialize` [L433-475](storage/innobase/log/log0files_io.cc#L433-L475)；`log_checkpoint_header_serialize/deserialize/write/read` [L556-629](storage/innobase/log/log0files_io.cc#L556-L629)；`log_data_blocks_write` [L648-653](storage/innobase/log/log0files_io.cc#L648-L653)；`log_directory_path/log_file_name/log_file_path` [L672-711](storage/innobase/log/log0files_io.cc#L672-L711) |
| [log0files_governor.cc](storage/innobase/log/log0files_governor.cc) | 文件生产/回收/容量迭代线程 | `log_files_mark_consumed_files` [L808](storage/innobase/log/log0files_governor.cc#L808)；`log_files_process_consumed_files` [L1011](storage/innobase/log/log0files_governor.cc#L1011)；`log_files_produce_file` [L1059-1117](storage/innobase/log/log0files_governor.cc#L1059-L1117)；`log_files_governor_iteration` [L1333-1376](storage/innobase/log/log0files_governor.cc#L1333-L1376)；`log_files_governor` [L1378-1420](storage/innobase/log/log0files_governor.cc#L1378-L1420) |
| [log0recv.cc](storage/innobase/log/log0recv.cc) | Recovery 入口、页级 redo 应用与 LSN 幂等 | `recv_recover_page_func` [L1522](storage/innobase/log/log0recv.cc#L1522)；`page_lsn` 读取 [L1652](storage/innobase/log/log0recv.cc#L1652)；`recv->start_lsn >= page_lsn` [L1715-1727](storage/innobase/log/log0recv.cc#L1715-L1727)；`recv_recovery_from_checkpoint_start` [L2387](storage/innobase/log/log0recv.cc#L2387) |
| [log0redo.cc](storage/innobase/log/log0redo.cc) | Redo 记录/组解析与应用分派 | `parse_mtr` [L81-119](storage/innobase/log/log0redo.cc#L81-L119)；`parse_record` [L205-287](storage/innobase/log/log0redo.cc#L205-L287)；`is_space_record` [L848-870](storage/innobase/log/log0redo.cc#L848-L870)；`parse_index` [L878](storage/innobase/log/log0redo.cc#L878) |
| [mtr0mtr.cc](storage/innobase/mtr/mtr0mtr.cc) | `mtr_start/commit`、打组标记、写 Log Buffer、标脏页 | `mtr_t::start` [L480-517](storage/innobase/mtr/mtr0mtr.cc#L480-L517)；`mtr_t::commit` [L577-601](storage/innobase/mtr/mtr0mtr.cc#L577-L601)；`prepare_write` [L673-713](storage/innobase/mtr/mtr0mtr.cc#L673-L713)；`write` [L715-764](storage/innobase/mtr/mtr0mtr.cc#L715-L764)；`execute` [L781-800](storage/innobase/mtr/mtr0mtr.cc#L781-L800) |
| [mtr0log.cc](storage/innobase/mtr/mtr0log.cc) | 页级/索引级 redo 记录写入 | `mlog_write_initial_log_record` [L73-93](storage/innobase/mtr/mtr0log.cc#L73-L93)；`mlog_parse_initial_log_record` [L134-161](storage/innobase/mtr/mtr0log.cc#L134-L161)；`mlog_write_ulint` [L258-296](storage/innobase/mtr/mtr0log.cc#L258-L296)；`mlog_write_ull` [L300-324](storage/innobase/mtr/mtr0log.cc#L300-L324)；`mlog_open_and_write_index` [L704-859](storage/innobase/mtr/mtr0log.cc#L704-L859) |
| [btr0cur.cc](storage/innobase/btr/btr0cur.cc) / [row0upd.cc](storage/innobase/row/row0upd.cc) | `MLOG_REC_UPDATE_IN_PLACE` 的写入与解析 | `btr_cur_update_in_place_log` [btr0cur.cc L3133-3181](storage/innobase/btr/btr0cur.cc#L3133-L3181)；`btr_cur_parse_update_in_place` [btr0cur.cc L3184](storage/innobase/btr/btr0cur.cc#L3184)；`row_upd_write_sys_vals_to_log`/`row_upd_parse_sys_vals` [row0upd.cc L558-600](storage/innobase/row/row0upd.cc#L558-L600)；`row_upd_index_write_log`/`row_upd_index_parse` [row0upd.cc L603-754](storage/innobase/row/row0upd.cc#L603-L754) |
| [fil0fil.cc](storage/innobase/fil/fil0fil.cc) | Space 级 redo 写入与恢复处理 | `fil_op_write_log` [L4130-4184](storage/innobase/fil/fil0fil.cc#L4130-L4184)；`fil_name_write_rename` [L4511-4527](storage/innobase/fil/fil0fil.cc#L4511-L4527)；`fil_op_write_space_extend` [L4536-4565](storage/innobase/fil/fil0fil.cc#L4536-L4565)；`fil_tablespace_redo_create` [L9470](storage/innobase/fil/fil0fil.cc#L9470)；`fil_tablespace_redo_rename` [L9511](storage/innobase/fil/fil0fil.cc#L9511)；`fil_tablespace_redo_extend` [L9618](storage/innobase/fil/fil0fil.cc#L9618)；`fil_tablespace_redo_delete` [L9769](storage/innobase/fil/fil0fil.cc#L9769) |
| [buf0flu.cc](storage/innobase/buf/buf0flu.cc) / [buf0buf.cc](storage/innobase/buf/buf0buf.cc) | 页刷盘前等待 redo、Doublewrite、脏页 LSN 水位 | `buf_flush_init_for_writing` [buf0flu.cc L758-840](storage/innobase/buf/buf0flu.cc#L758-L840)；`buf_flush_write_block_low` [buf0flu.cc L943-1035](storage/innobase/buf/buf0flu.cc#L943-L1035)；`Buf_flush_list_added_lsns` 方法 [buf0flu.cc L4135-4176](storage/innobase/buf/buf0flu.cc#L4135-L4176)；`buf_pool_get_oldest_modification_approx` [buf0buf.cc L436-487](storage/innobase/buf/buf0buf.cc#L436-L487)；`buf_pool_get_oldest_modification_lwm` [buf0buf.cc L489-512](storage/innobase/buf/buf0buf.cc#L489-L512) |
| [trx0trx.cc](storage/innobase/trx/trx0trx.cc) | 事务提交时按 `innodb_flush_log_at_trx_commit` 等待日志持久化 | `trx_flush_log_if_needed_low` [L1769-1799](storage/innobase/trx/trx0trx.cc#L1769-L1799)；`trx_flush_log_if_needed` [L1803-1824](storage/innobase/trx/trx0trx.cc#L1803-L1824)；提交调用点 [L2110-2119](storage/innobase/trx/trx0trx.cc#L2110-L2119) |
| [ha_innodb.cc](storage/innobase/handler/ha_innodb.cc) | Redo 相关系统变量与默认值 | `innodb_redo_log_capacity` [L22839-22844](storage/innobase/handler/ha_innodb.cc#L22839-L22844)；`innodb_log_buffer_size` [L22832-22838](storage/innobase/handler/ha_innodb.cc#L22832-L22838)；`innodb_log_recent_written_size` [L23000-23004](storage/innobase/handler/ha_innodb.cc#L23000-L23004)；`innodb_buf_flush_list_added_size` [L23006-23014](storage/innobase/handler/ha_innodb.cc#L23006-L23014)；`innodb_log_write_max_size` [L23042-23046](storage/innobase/handler/ha_innodb.cc#L23042-L23046)；`innodb_log_checkpointer_every` [L23060-23063](storage/innobase/handler/ha_innodb.cc#L23060-L23063)；`innodb_flush_log_at_trx_commit` [L22360-22367](storage/innobase/handler/ha_innodb.cc#L22360-L22367) |

---

## 参考

原文（CatKang《庖丁解InnoDB之REDO LOG》）所列参考：

1. [MySQL 8.0.11 Source Code Documentation: Format of redo log](https://dev.mysql.com/doc/dev/mysql-server/8.0.11/PAGE_INNODB_REDO_LOG_FORMAT.html)
2. [MySQL 8.0: New Lock free, scalable WAL design](https://mysqlserverteam.com/mysql-8-0-new-lock-free-scalable-wal-design/)
3. [How InnoDB handles REDO logging](https://www.percona.com/blog/2011/02/03/how-innodb-handles-redo-logging/)
4. [MySQL Source Code](https://github.com/mysql/mysql-server)
5. [数据库故障恢复机制的前世今生](http://catkang.github.io/2019/01/16/crash-recovery.html)

本文使用的本地源码基线：

- 仓库：`D:\MySQL\mysql-server-trunk\mysql-server-trunk`（`MYSQL_VERSION` = 26.10.0 Innovation，见 [MYSQL_VERSION](MYSQL_VERSION)）
- 主要目录：`storage/innobase/log`、`storage/innobase/mtr`、`storage/innobase/include`、`storage/innobase/buf`、`storage/innobase/fil`、`storage/innobase/trx`、`storage/innobase/handler`
- 配套文档：[庖丁解 InnoDB 之 Undo Log（源码整理版）](/posts/mysql/innodb-undo-log/)
