---
title: "庖丁解 MySQL 之 Binlog（源码整理版）"
date: 2026-12-31T21:45:31+08:00
lastmod: 2026-12-31T21:45:31+08:00
draft: false
categories: ["MySQL"]
tags: ["MySQL", "Binlog", "源码"]
series: ["庖丁解 MySQL 源码整理"]
order: 6
ShowToc: false
---
> **文档编号：v2**
>
> 源码基线：MySQL **26.10.0 Innovation** trunk（本仓库 [MYSQL_VERSION:1-6](MYSQL_VERSION#L1-L6)，上一 LTS 为 9.7.0）
>
> 整理骨架：仿照《庖丁解 InnoDB 之 REDO Log（源码整理版）》的章节组织——**全景速览 → 一条 SQL 的通俗之旅 → 为什么需要 → 需要什么样 → 记什么 → 怎么组织 → 怎么写 → 怎么安全清除 → 总结 → 延伸问答 → 附录**，每节保持“**先一句话通俗理解 → 再拆机制 → 最后落到源码**”的叙述顺序。Binlog 属于 MySQL Server 层，没有与 REDO 篇对应的 CatKang 原文可循，各章问题按 Binlog 自身的生命周期重新提出。
>
> v2 说明：统一美化全部 Mermaid 图（手绘风、语义配色与图例；组提交时序图补充锁接力与阶段说明；2PC 图拆成“正常时间线 + 崩溃点裁决”）；并在第 0、3、4、5、6 章补充具体示例——一笔 `UPDATE` 的事件流、FDE/GTID/Table_map/Update_rows 的字段与字节长度、cache→文件的位点与长度变化、组提交三事务、purge 只删最老可用文件、崩溃截断与 XID 裁决。
>
> 阅读约定：
> - 文内形如 `[binlog.cc:7530](sql/binlog.cc#L7530)` 的链接指向本仓库源码；行号以当前工作区为准，升级后可能漂移，请以函数名为准。
> - 代码块均为源码**节选**，有省略时会显式标注；中文注释为本文添加。
> - 本仓库为 26.10.0 trunk：事件格式定义已从 `libbinlogevents/` 迁移到 `libs/mysql/binlog/event/`（`libbinlogevents/include/*.h` 只剩转发头），组提交引入了 BGC 票据（`Bgc_ticket_manager`），相关差异集中汇总在[附录 A](#附录-a-版本差异速查)。

| 版本 | 日期 | 变更摘要 |
| --- | --- | --- |
| v1 | 2026-12-31 | 首版：仿照 REDO 篇的结构整理 MySQL Server 层 Binlog 专题文档，基于 26.10.0 trunk 源码覆盖事件格式、binlog cache、组提交与 BGC 票据、与 InnoDB 的 2PC 配合、Rotate/Index/Purge 与崩溃恢复，并给出“8.0 通用认知 → trunk”的差异速查 |
| v2 | 2026-12-31 | 美化全部 Mermaid 图（手绘风 + 语义配色 + 图例）并补充具体示例：事件字节布局与校验、GTID/Table_map/Rows 数值示例、cache 与文件位点推演、组提交三事务、2PC 崩溃点裁决、purge 与崩溃恢复场景 |

---

## 目录

- [全景速览：把 Binlog 当成一本“事务交付清单”](#全景速览把-binlog-当成一本事务交付清单)
- [0. 一条 SQL 的 Binlog 之旅（通俗例子）](#0-一条-sql-的-binlog-之旅通俗例子)
  - [0.1 改完数据，先记一笔“交付单”](#01-改完数据先记一笔交付单)
  - [0.2 事件先进线程私有的 binlog cache](#02-事件先进线程私有的-binlog-cache)
  - [0.3 提交时补齐事务的“头”和“尾”](#03-提交时补齐事务的头和尾)
  - [0.4 组提交三阶段](#04-组提交三阶段)
  - [0.5 日志写满就换新文件](#05-日志写满就换新文件)
  - [0.6 副本如何读走这份清单](#06-副本如何读走这份清单)
  - [0.7 如果这时候断电会怎样？](#07-如果这时候断电会怎样)
  - [0.8 一句话总结](#08-一句话总结)
- [1. 为什么需要记录 Binlog](#1-为什么需要记录-binlog)
- [2. 需要什么样的 Binlog](#2-需要什么样的-binlog)
- [3. Binlog 中记录了什么内容](#3-binlog-中记录了什么内容)
  - [3.1 Event 的公共头、Post-Header 与校验尾](#31-event-的公共头post-header-与校验尾)
  - [3.2 控制事件：FDE、Rotate、Previous_gtids 与 GTID](#32-控制事件fderotateprevious_gtids-与-gtid)
  - [3.3 数据变更事件：Statement 与 Rows](#33-数据变更事件statement-与-rows)
  - [3.4 其他事件与整事务压缩](#34-其他事件与整事务压缩)
- [4. Binlog 是如何组织的](#4-binlog-是如何组织的)
  - [4.1 Event 层：v4 事件格式与编号](#41-event-层v4-事件格式与编号)
  - [4.2 事务层：binlog cache 与事务组](#42-事务层binlog-cache-与事务组)
  - [4.3 文件层：binlog 文件、Rotate 与 index](#43-文件层binlog-文件rotate-与-index)
- [5. 如何高效地写 Binlog](#5-如何高效地写-binlog)
  - [5.1 产生：把事件写进 binlog cache](#51-产生把事件写进-binlog-cache)
  - [5.2 提交：把 cache 刷进 binlog 文件](#52-提交把-cache-刷进-binlog-文件)
  - [5.3 组提交三阶段](#53-组提交三阶段)
  - [5.4 与 InnoDB 2PC 的配合](#54-与-innodb-2pc-的配合)
  - [5.5 唤醒与复制发送](#55-唤醒与复制发送)
- [6. 如何安全地清除 Binlog](#6-如何安全地清除-binlog)
  - [6.1 什么时候可以删：过期策略与消费者约束](#61-什么时候可以删过期策略与消费者约束)
  - [6.2 Purging：先从索引文件删，再从磁盘删](#62-purging先从索引文件删再从磁盘删)
  - [6.3 崩溃恢复：把没写完的事务截掉](#63-崩溃恢复把没写完的事务截掉)
- [7. 总结](#7-总结)
  - [7.1 三层数据组织](#71-三层数据组织)
  - [7.2 写入流水线与关键位置](#72-写入流水线与关键位置)
  - [7.3 与 REDO 篇对照](#73-与-redo-篇对照)
- [8. 延伸问答：Binlog 与 Redo 的职责边界](#8-延伸问答binlog-与-redo-的职责边界)
  - [8.1 Binlog 不只是“给从库用的日志”](#81-binlog-不只是给从库用的日志)
  - [8.2 为什么 Binlog 不能替代 Redo 做崩溃恢复？](#82-为什么-binlog-不能替代-redo-做崩溃恢复)
  - [8.3 崩溃恢复时 Binlog 的真实角色：2PC 的裁判](#83-崩溃恢复时-binlog-的真实角色2pc-的裁判)
  - [8.4 一句话总结](#84-一句话总结)
- [附录 A 版本差异速查](#附录-a-版本差异速查)
- [附录 B 源码索引](#附录-b-源码索引)
- [参考](#参考)

---

## 全景速览：把 Binlog 当成一本“事务交付清单”

REDO 篇把 Redo Log 比作 InnoDB 内部的“改动流水账”。Binlog 则站在 **MySQL Server 层**，可以把它理解成一本**按事务开具、按顺序编号的“交付清单”**：

- 数据在引擎里怎么改（页怎么分裂、undo 怎么维护），Binlog 不关心；它只记录“**哪个事务、对哪张表、把哪一行改成了什么样子**”（行格式），或者“**执行了哪条 SQL**”（语句格式）；
- 清单按事务为单元交付：一个事务 = 事务头（GTID / BEGIN）+ 若干变更事件 + 事务尾（XID / COMMIT），头尾之间要么全有、要么全无；
- 一份清单同时在服务三类消费者：**副本**（复制）、**时间点恢复工具**（mysqlbinlog + 全量备份）、**审计 / CDC**；
- 为了高并发下还能保持全局顺序，Server 层用 **binlog cache + 组提交流水线** 批量写、批量刷；
- 文件写满就换新分册（Rotate），旧分册只有在**过期且没有消费者还在读**时才能删掉；
- 崩溃重启时，Binlog 只做一件事：**把最后一个文件截到最后一条完整事务**，并把“清单里有哪些 XID”交给 InnoDB，帮助它在引擎崩溃恢复时判断哪些 prepare 事务该提交、哪些该回滚。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":17,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":28,"rankSpacing":44,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    START(["DML / DDL / 事务提交"]):::startEnd
    subgraph S1["① 产生：把逻辑变更记成 Event（§5.1）"]
        direction LR
        ROWFMT["行格式<br/><small>Table_map + Write / Update / Delete_rows<br/>binlog_row_image 决定镜像列</small>"]:::action
        STMTFMT["语句格式 / DDL<br/><small>Query_event（+ Intvar / Rand / User_var）</small>"]:::action
        PEND["pending 行事件<br/><small>同表同类型攒到 binlog_row_event_max_size</small>"]:::muted
        CACHE[("线程私有 binlog cache<br/><small>trx_cache / stmt_cache<br/>内存 → 临时文件</small>")]:::key
        ROWFMT --> PEND --> CACHE
        STMTFMT --> CACHE
    end
    subgraph S2["② 提交：封口 + 组提交三阶段（§5.2–§5.4）"]
        direction LR
        FIN["finalize 封口<br/><small>补 XID / XA_PREPARE / COMMIT<br/>可选整事务压缩</small>"]:::action
        FL["FLUSH（leader，LOCK_log）<br/><small>ha_flush_logs → 分配 GTID → 写 GTID 事件<br/>拷 cache 字节 → 补 end_log_pos / CRC32</small>"]:::key
        SY["SYNC（leader，LOCK_sync）<br/><small>sync_binlog 计数到点 → fsync</small>"]:::key
        CM["COMMIT（leader，LOCK_commit）<br/><small>引擎提交 → GTID 进 gtid_executed<br/>after_commit → 唤醒整组</small>"]:::action
        FIN --> FL --> SY --> CM
    end
    subgraph S3["③ 目录、轮转与保留（§4.3、§6）"]
        direction LR
        FILE[("binlog.000001<br/>binlog.000002 …")]:::key
        ROT["轮转<br/><small>旧文件尾写 Rotate 指向下一本<br/>新文件头写 FDE + Previous_gtids</small>"]:::action
        IDX["binlog.index<br/><small>crash-safe 追加 / 原子替换</small>"]:::muted
        PURGE["过期清理<br/><small>auto_purge / PURGE BINARY LOGS<br/>跳过活动文件与被读文件</small>"]:::danger
        FILE --> ROT --> PURGE
        ROT -.->|"追加新文件名"| IDX
        ROT -.->|"切换当前文件"| FILE
    end
    subgraph S4["④ 消费与恢复（§5.5、§6.3、§8）"]
        direction LR
        DUMP["Binlog dump 线程<br/><small>按位点 / GTID 发送事件</small>"]:::action
        RELAY["副本 relay log → 重放<br/><small>GTID 已执行则整笔跳过</small>"]:::action
        REC["崩溃重启：Binlog_recovery<br/><small>截到最后完整事务 + 用 XID 列表裁决 prepare</small>"]:::danger
        DUMP --> RELAY
    end
    subgraph LG["图例：节点颜色含义"]
        direction LR
        LG1["业务动作 / 普通处理"]:::action
        LG2["关键落点 / 状态推进"]:::key
        LG3["清理 / 风险 / 崩溃"]:::danger
        LG4["只读辅助 / 中间缓冲"]:::muted
    end
    START --> ROWFMT
    START --> STMTFMT
    CACHE --> FIN
    CM --> FILE
    FILE --> DUMP
    FILE --> REC
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
    classDef muted fill:#eceff1,stroke:#78909c,color:#37474f,stroke-width:1.5px;
    style S1 fill:#f4faf5,stroke:#81c784,stroke-width:1.2px;
    style S2 fill:#f4f8fd,stroke:#64b5f6,stroke-width:1.2px;
    style S3 fill:#fffaf2,stroke:#ffb74d,stroke-width:1.2px;
    style S4 fill:#f3e5f5,stroke:#ba68c8,stroke-width:1.2px;
    style LG fill:#fafafa,stroke:#bdbdbd,stroke-width:1px,stroke-dasharray:4 3;
```

> 接下来的第 0 章先用一条 SQL 把整体流程串一遍，不涉及源码；第 1–2 章回答“**为什么要记、需要记成什么样**”，第 3–4 章回答“**记什么、分几层组织**”，第 5–6 章回答“**怎么写进去、怎么安全删掉**”。每节开头都有一句“一句话理解”，赶时间可以只读这些句子和表格。

---

## 0. 一条 SQL 的 Binlog 之旅（通俗例子）

先不急着看结构体和函数，用一条最常见的更新语句，把 Binlog 从产生到被消费的完整流程走一遍：

```sql
-- account 表：id 是主键，id=1 的余额原来是 1000
-- 前提：log_bin=ON、binlog_format=ROW（trunk 默认值）、gtid_mode=ON、sync_binlog=1；
--       redo 与 binlog 同时开启，InnoDB 作为参与者、binlog 作为事务协调者（2PC）
UPDATE account SET balance = balance - 100 WHERE id = 1;
COMMIT;
```

最终效果是：**id=1 的那条记录从 1000 变成 900**。下面看 Server 层为此准备的“交付清单”是怎么一步步写成的。

### 0.1 改完数据，先记一笔“交付单”

InnoDB 直接在内存页上把余额改成 900。与此同时，Server 层在事务缓存里记下两组事件：

- 一条 **Table_map 事件**：给“account 表”发一个临时编号（表映射 ID），并描述它的列数和列类型；
- 一条 **Update_rows 事件**：带上被改行的“前镜像”（改之前那一行）和“后镜像”（改之后那一行）。

如果是语句格式或 DDL，这里记的就是一条 **Query 事件**（原始 SQL 文本）。无论哪种格式，记下的都是**逻辑变更**——副本拿到后重新执行一遍也能得到同样结果。

注意：此时这些事件只存在于**内存/临时文件**里，还没写进 binlog 文件。

### 0.2 事件先进线程私有的 binlog cache

每个连接线程都有自己私有的 **binlog cache**（严格说分 `trx_cache` 和 `stmt_cache` 两个）：

- 事件先序列化成字节流，按顺序追加到 cache 里；
- 普通表（InnoDB）的变更进事务缓存；非事务引擎（如 MyISAM）的语句进语句缓存；
- 如果事务很大，cache 超过 `binlog_cache_size`（默认 32KB）后会**自动落盘到临时文件**，避免吃光内存；因此“大事务”慢往往也能看到临时文件的身影。

在 cache 里，每个事件已经写好了公共头、类型和正文，但 **`end_log_pos` 还是 0、校验和也还没算**——因为最终落在文件里的位置必须等提交时排到队才有定论。

### 0.3 提交时补齐事务的“头”和“尾”

`COMMIT` 来临，Server 层先给事务 cache 补上“封口”：

- 事务尾巴补一条 **XID 事件**（普通事务）——它带着 InnoDB 的事务号，是“这笔事务到此结束”的凭证；
- 如果开了 GTID，还会在事务开头补一条 **GTID 事件**（提交时才生成，因为它要等组提交分配）；
- 如果开了整事务压缩（`binlog_transaction_compression`），中间的 Table_map / Rows 等事件会被整体压成一个 **Transaction_payload 事件**。

至此，cache 里是一条**首尾完整的事务**：`[GTID] → 事件… → XID`。一旦开始提交，这个 cache 就不再接受新事件。

#### 示例：这笔 UPDATE 在 binlog 里长什么样

先不看源码，把上面这笔事务“交付”到 binlog 文件后的样子摆出来（字段值为示意，长度在 §4.3 完整推演）：

```text
#1  GTID_LOG_EVENT      GTID = 3e11fa47-71ca-11e1-9e33-c80aa9429562:184
                        last_committed=73, sequence_number=74
                        transaction_length=213
#2  TABLE_MAP_EVENT     table_id=108, db=shop, table=account
                        columns: id INT, balance INT（2 列）
#3  UPDATE_ROWS_EVENT   table_id=108, flags=STMT_END_F
                        before: (id=1, balance=1000)
                        after : (id=1, balance=900)
#4  XID_EVENT           xid=4218903   ← 事务到此结束
```

- `transaction_length=213`：从 `#1` 的 GTID 事件起点算起，到 `#4` 的 XID 事件结束为止，整笔事务共 213 字节；副本若发现该 GTID 已执行，可凭它直接跳过这 213 字节；
- 如果把 `binlog_row_image` 改成 `MINIMAL`，`#3` 的前镜像只保留主键 `id=1`、后镜像只保留被修改的 `balance=900`，事件会更小（§3.3 给出两种镜像的对比示例）；
- 如果开启 `binlog_transaction_compression`，`#2`、`#3`、`#4` 会被压进一个 `TRANSACTION_PAYLOAD_EVENT`，但 `#1` 的 GTID 事件仍留在外面。

### 0.4 组提交三阶段

提交不是各写各的，而是把同时在提交的一批事务攒成一个“组”，由组提交（Binlog Group Commit）队列里选出的 **leader** 带着大家走三个阶段：

| 阶段 | leader 干了什么 | 结果 |
| --- | --- | --- |
| **FLUSH** | 把本组每个事务的 cache 按顺序拷进 binlog 文件（操作系统缓存），顺带写 GTID 事件、算校验和、填 `end_log_pos` | 事件进入 Page Cache，位置推进到 `flush_end_pos` |
| **SYNC** | 按 `sync_binlog` 的计数决定这次要不要 `fsync` | `sync_binlog=1` 时，本组事务**真正落盘** |
| **COMMIT** | 让各事务在引擎里完成提交（InnoDB 写 redo commit 记录、释放锁），并把 GTID 记入 `gtid_executed` | 事务生效、对副本可见 |

组提交的核心算盘：**一次刷盘服务整组事务**。并发越高，平摊到每个事务的 fsync 越便宜；同时 FLUSH→SYNC→COMMIT 的接力顺序保证了“**先写 binlog，再让引擎提交**”。

对刚才那条 `UPDATE` 来说：`COMMIT` 返回时，binlog 里已经有一笔完整事件（GTID → Table_map → Update_rows → XID），并且已经 `fsync` 到磁盘。

### 0.5 日志写满就换新文件

Binlog 按序号分文件：`binlog.000001`、`binlog.000002`……当当前文件超过 `max_binlog_size`（默认 1GB），或者有人执行 `FLUSH LOGS`：

1. 先在**旧文件末尾**补一条 **Rotate 事件**，指明“下一本分册叫什么”；
2. 关闭旧文件，打开新文件，往新文件里写 **Format_desc（格式说明）** 和 **Previous_gtids（此前已经写过的 GTID 集合）**；
3. 把新文件名追加到 **index 文件**（`binlog.index`）里。

所以任何一个 binlog 文件都是**自描述的**：只看这一个文件，就能知道事件格式、校验算法和历史 GTID。

### 0.6 副本如何读走这份清单

副本连上来后，主库的 **binlog dump 线程**按副本报出的位点或 GTID 集合，从对应文件里顺序读事件发过去。副本收到后先写自己的 **relay log**，再由 SQL 线程/worker 重放：

- 行事件：按 Table_map 找到表，把前镜像/后镜像重新应用到表上；
- 语句事件：重新执行 SQL；
- 每个事务开始时先看 GTID——**如果自己已经执行过，就整笔跳过**。这就是 binlog 做“断点续传”和“幂等重放”的方式。

### 0.7 如果这时候断电会怎样？

分几种情况看：

- **事务还没提交，binlog 也没写**：客户端没收到成功，事务当没发生；binlog 缓存被丢弃。
- **binlog 已经写完并 fsync，但 COMMIT 阶段还没来得及让引擎提交**：重启后 InnoDB 会发现这笔事务还停留在 prepare 状态；Server 层扫描 binlog，发现它的 XID 已经完整写在 binlog 里，于是**让它提交**——这段事务在 binlog 里是“完整交付”的。
- **引擎已经 prepare，但 binlog 没写或只写了一半**：Server 层扫描 binlog 找不到它的 XID，于是**让它回滚**；同时把 binlog 文件截到最后一个完整事务的边界，把残尸清掉。
- **binlog 文件里最后一个事务写了一半**：加载时会识别出“文件处于未正常关闭状态”（文件头有个 in-use 标记），扫描到半截事务就把文件截断到上一个完整事务的末尾。

这就引出 Binlog 在崩溃恢复里的真正角色：**它不是用来修数据页的，而是用来裁决“哪些 prepare 事务算数”的**（详见[第 8 章](#8-延伸问答binlog-与-redo-的职责边界)）。

### 0.8 一句话总结

`UPDATE` 改的是引擎里的数据和 redo；Binlog 记的是“**这笔事务逻辑上改了什么**”。事件先在自己线程的 cache 里攒好，提交时补上 GTID 头与 XID 尾，跟着组提交做“写文件 → 刷盘 → 引擎提交”的三段接力；文件写满就轮转、过期且没人读了才清理；崩溃后靠它**截掉半截事务、裁决引擎里的 prepare 事务**，平时则把同一份清单交付给副本、审计与恢复工具。

有了这个整体印象，下面第 1 章开始回答“为什么非要再记一本 Binlog”，并逐节回到当前源码验证细节。

---

## 1. 为什么需要记录 Binlog

> **一句话理解**：Redo 是 InnoDB 自己的“页级修复手册”，只解决引擎不丢数据；但 MySQL 还需要一本**跨引擎、跨实例、人类与副本都能读懂的变更交付清单**——用来做主从复制、时间点恢复、CDC/审计，并在开启 binlog 时充当多引擎事务的协调者（2PC）。

先看只有 Redo 会缺什么：

1. **Redo 只属于 InnoDB，且是物理-逻辑的页级记录**：它记录“哪个表空间的哪一页、页内哪里改成什么”，强依赖 InnoDB 的页格式与版本。副本即使拿到 redo，也无法用另一种引擎、另一个版本去“重放业务语义”；而且 redo 不记录“哪一行、哪张业务表”的完整语义。
2. **没有跨实例的增量记录**：全量备份 + 增量重放是最基本的恢复手段，需要一个**按提交顺序连续、可异地重放**的日志。
3. **多引擎/Server 层事务需要一个协调者**：一次事务可能涉及 InnoDB、临时表/非事务引擎、甚至 DDL；Server 层需要一份所有参与者都认同的“最终裁决记录”，这正是 Binlog 在 2PC 中的角色。

源码里这也直接写在了类定义与接口上：

- `MYSQL_BIN_LOG` 继承自事务协调者接口 `TC_LOG`（[binlog.h:108](sql/binlog.h#L108)），开启 binlog 时 Server 层的提交会走到 `TC_LOG::commit`；
- binlog 以**伪存储引擎（handlerton）**的身份注册进事务系统：`binlog_init()` 填入了 `prepare / commit / rollback / savepoint` 等回调（[binlog.cc:1178-1195](sql/binlog.cc#L1178-L1195)），`log_bin=OFF` 时它只是 `SHOW_OPTION_NO`（[binlog.cc:1180](sql/binlog.cc#L1180)），不参与提交流程；
- `MYSQL_BIN_LOG::commit()` 的注释把它的职责说得很直白：在二进制日志和存储引擎中提交事务，并把提交拆成“补齐并 finalize 缓存 → 有序 flush/commit（由 `ordered_commit` 完成）→ 检查错误”三部分（[binlog.cc:6781-6806](sql/binlog.cc#L6781-L6806)）。

与 Redo 的定位对比如下：

| 维度 | Redo Log | Binlog |
| --- | --- | --- |
| 所在层 | InnoDB 引擎内部 | MySQL Server 层（`MYSQL_BIN_LOG`） |
| 记录内容 | 页级物理-逻辑修改（表空间 + 页 + 页内变化） | 事务级逻辑变更（行事件 / SQL 语句 / DDL） |
| 主要用途 | 崩溃恢复、WAL、延迟刷脏页 | 复制、时间点恢复（PITR）、审计 / CDC；2PC 的裁决记录 |
| 写盘时机 | 事务提交时按 `innodb_flush_log_at_trx_commit` 持久化 | 事务提交时按 `sync_binlog` 持久化（组提交） |
| 能否关闭 | 不能，InnoDB 必须持续维护 | 可以（`log_bin=OFF`） |
| 生命周期 | 环形复用，靠 checkpoint 回收 | 按序号分文件，按过期/手动 purge 清理 |

换句话说：**Redo 保证“已经提交的事务不丢”，Binlog 保证“提交过的事务能按逻辑再次交付出去”**。两者服务的目标不同，却在“提交”这个点上交汇——这就必然引出 2PC（见 §5.4 与[第 8 章](#8-延伸问答binlog-与-redo-的职责边界)）。

---

## 2. 需要什么样的 Binlog

> **一句话理解**：好的“交付清单”要同时满足五件事——**写得省、别人读得懂、能断点续传、按事务原子交付、可安全清理**。这五条决定了 Binlog 必须是“**自描述的逻辑日志**”，而不能照搬 Redo 的物理格式。

把约束翻译成大白话和源码设计：

| 约束 | 通俗理解 | 源码里的做法 |
| --- | --- | --- |
| **逻辑记录，跨引擎可重放** | 副本、PITR 工具要在别的实例甚至别的版本上重新执行，不能依赖 InnoDB 的页格式 | 行格式记 `Table_map` + `Rows`（列类型/元数据随事件走）；语句格式记 `Query_event`（SQL 原文） |
| **自描述** | 拿到一个文件，不用问别人就知道格式、校验算法、历史 GTID | 每个文件头先写 `FORMAT_DESCRIPTION_EVENT`（版本、头长度、各事件 post-header 长度、校验算法）和 `PREVIOUS_GTIDS`；事件自带 19 字节公共头与类型号 |
| **可断点续传、可幂等跳过** | 副本断线重连从上次位置继续；换主后能判断哪些事务已经做过 | `(filename, pos)` 位点 + GTID；每个事务以 `GTID_LOG_EVENT` 开头，并用 `transaction_length` 记录整笔事务字节数，副本可整笔跳过已执行的 GTID |
| **按事务原子交付** | 复制/恢复不能只生效半笔事务 | 事务有明确边界：`GTID/BEGIN → 变更事件 → XID/COMMIT`；每个文件开头以事务边界对齐；恢复时按事务边界截断 |
| **写入快、顺序一致** | 提交是关键路径；并发事务写日志不能乱序 | 线程私有 cache 先攒；组提交三阶段（FLUSH/SYNC/COMMIT）批量写、批量 fsync，并保证 binlog 顺序与引擎提交顺序一致 |
| **可校验、可安全清理** | 防止半截事件被当成合法数据；删旧文件不能删掉别人正在读的文件 | 每事件 4 字节 CRC32 校验（`binlog_checksum` 默认 CRC32）；`binlog.index` 崩溃安全重建；purge 跳过活动文件与正在被 dump 读取的文件 |

把这五条合起来，Binlog 的格式与 Redo 形成了鲜明对照：

| 对比点 | Redo（Physiological） | Binlog（Logical / v4 Event） |
| --- | --- | --- |
| 定位粒度 | 表空间 + 页号（物理） | 表（Table_map 里的 table_id）+ 行变化 / SQL（逻辑） |
| 页内变化 | 偏移 + 新值 / 自包含页操作 | 前镜像 / 后镜像列值，或语句文本 |
| 幂等手段 | 页头 `FIL_PAGE_LSN` + LSN 去重 | GTID 去重（副本已执行集合）+ 事务边界 |
| 校验 | Log Block CRC | 每事件 CRC32（可选算法，FDE 里登记） |
| 版本兼容 | 引擎内部格式，随版本升级 | 自描述：FDE 声明头长度与各事件 post-header 长度 |
| 私有元数据 | 索引元数据写进每条页级 redo | 表结构元数据通过 `Table_map` 事件传递（可选 `binlog_row_metadata=FULL` 更完整） |

源码里的基础常量也限定了 Binlog 的“粒度”：单个事件的公共头固定 19 字节（`LOG_EVENT_HEADER_LEN`，[binlog_event.h:436](libs/mysql/binlog/event/binlog_event.h#L436)），事件最大尺寸与 `max_allowed_packet` 同级，上限 1GB（`max_log_event_size = 1024 * 1024 * 1024`，[binlog_event.h:438-441](libs/mysql/binlog/event/binlog_event.h#L438-L441)）；行事件按 `binlog_row_event_max_size`（默认 8KB，[sys_vars.cc:7213-7220](sql/sys_vars.cc#L7213-L7220)）把多行拆成多个事件，避免单个事件无限膨胀（见 §3.3）。

> 注意 Binlog 并不追求“重复重放也不出错”这种页级幂等：同一笔逻辑事务如果被原样重放两遍，`INSERT` 就会撞主键、`UPDATE` 可能重复累加。因此它把“别做两遍”的责任交给了**事务级的 GTID 去重**和**副本的严格事务边界**，而不是像 Redo 那样在页头盖 LSN 印章。

---

## 3. Binlog 中记录了什么内容

> **一句话理解**：Binlog 文件是**一串首尾相接的事件（Event）**。每个事件 = 19 字节公共头 + 类型相关的 post-header + 事件体 +（可选）4 字节校验尾；记录“发生了什么”的事件分成四族：**控制族**（格式、轮转、GTID、心跳）、**事务边界族**（GTID、BEGIN/COMMIT 的 Query、XID、XA_PREPARE）、**数据变更族**（Table_map、Rows、Query、整事务压缩包）、**辅助族**（自增/随机数/用户变量、Incident、LOAD DATA 等）。

先看“事件类型”的原料：`enum Log_event_type`（[binlog_event.h:279-373](libs/mysql/binlog/event/binlog_event.h#L279-L373)）。按本仓库源码统计：

- 枚举值从 `UNKNOWN_EVENT = 0` 到 `ENUM_END_EVENT`（结束哨兵），实际登记在 `post_header_len` 表里的类型编号是 **1..42**，表长 `LOG_EVENT_TYPES = ENUM_END_EVENT - 1 = 42`（[binlog_event.h:852-859](libs/mysql/binlog/event/binlog_event.h#L852-L859)）；
- `START_EVENT_V3 = 1` 只是占位符（8.0.2 起废弃），`OBSOLETE_*_ROWS_EVENT_V1 = 23/24/25` 是 V1 行事件的历史编号（8.2.0 起不再生成、8.4.0 起被 applier 拒绝，[binlog_event.h:312-318](libs/mysql/binlog/event/binlog_event.h#L312-L318)）；
- 当前仍在活跃使用的类型约 30 种，下面按职责列出代表：

| 族 | 事件（编号） | 作用 | 谁来写 |
| --- | --- | --- | --- |
| 控制 | `FORMAT_DESCRIPTION_EVENT` (15) | 文件级“格式说明书”：binlog 版本、公共头长度、各类型 post-header 长度、校验算法 | `open_binlog()` / 轮转 |
| 控制 | `ROTATE_EVENT` (4) | 指向下一本分片文件 | `new_file_impl()` |
| 控制 | `PREVIOUS_GTIDS_LOG_EVENT` (35) | 本文件之前已经写过的 GTID 集合 | `open_binlog()` |
| 控制 | `HEARTBEAT_LOG_EVENT` (27) / `_V2` (41) | dump 线程空闲时的心跳（不一定写入 binlog 文件） | `Binlog_sender` |
| 事务头 | `GTID_LOG_EVENT` (33) / `ANONYMOUS_GTID_LOG_EVENT` (34) / `GTID_TAGGED_LOG_EVENT` (42) | 事务的 GTID、逻辑时钟（`last_committed/sequence_number`）、提交时间戳、事务长度 | `write_transaction()` |
| 事务头 | `QUERY_EVENT` (2) 中的 `BEGIN` | 语句格式事务的开始（行格式事务也可能只有 GTID 没有 BEGIN） | 语句执行 / cache |
| 事务尾 | `XID_EVENT` (16) | 普通事务的结束凭证（InnoDB 事务号） | `MYSQL_BIN_LOG::commit()` finalize |
| 事务尾 | `XA_PREPARE_LOG_EVENT` (38) | XA 事务 prepare 阶段的结束凭证 | `MYSQL_BIN_LOG::commit()` finalize（XA） |
| 事务尾 | `QUERY_EVENT` (2) 中的 `COMMIT` / `ROLLBACK` / `XA …` | 非事务或语句格式事务的边界 | 语句执行 / cache |
| 数据 | `TABLE_MAP_EVENT` (19) | 表映射：table_id + 库名/表名 + 列类型/元数据 | `THD::binlog_write_table_map()` |
| 数据 | `WRITE_ROWS_EVENT` (30) / `UPDATE_ROWS_EVENT` (31) / `DELETE_ROWS_EVENT` (32) / `PARTIAL_UPDATE_ROWS_EVENT` (39) | 行级增/改/删（前后镜像） | `THD::binlog_write_row/update_row/delete_row()` |
| 数据 | `QUERY_EVENT` (2)（DML/DDL） | 语句格式的 DML 与全部 DDL（含原子 DDL） | `THD::binlog_query()` |
| 数据 | `TRANSACTION_PAYLOAD_EVENT` (40) | 整事务压缩后的容器 | `Binlog_cache_compressor` |
| 辅助 | `INTVAR_EVENT` (5) / `RAND_EVENT` (13) / `USER_VAR_EVENT` (14) | 语句格式所需的上下文：自增值、随机数种子、用户变量 | `MYSQL_BIN_LOG::write_event()` 自动补齐 |
| 辅助 | `ROWS_QUERY_LOG_EVENT` (29) | 行事件对应的原始 SQL（`binlog_rows_query_log_events=ON` 时） | `THD::binlog_write_table_map()` |
| 辅助 | `INCIDENT_EVENT` (26) | 声明“前面可能有事件丢了” | cache 事故处理 |
| 辅助 | `APPEND_BLOCK` (9) / `BEGIN_LOAD_QUERY` (17) / `EXECUTE_LOAD_QUERY` (18) / `DELETE_FILE` (11) | `LOAD DATA INFILE` 的分块与执行 | LOAD DATA 路径 |

### 3.1 Event 的公共头、Post-Header 与校验尾

> **一句话理解**：所有事件都长着同一张“快递面单”（19 字节公共头），面单之后是各类型自己的“固定字段段”（post-header）和“正文”（body），最后可能贴一张 4 字节 CRC32 校验尾。知道类型号，就能从面单里找到正文长度，从 FDE 里查到 post-header 长度，把整个事件完整切开。

事件在磁盘上的四段式结构写在库文档里（[binlog_event.h:788-805](libs/mysql/binlog/event/binlog_event.h#L788-L805)），公共头字段表见 [binlog_event.h:619-677](libs/mysql/binlog/event/binlog_event.h#L619-L677)，字段偏移常量见 [binlog_event.h:420-428](libs/mysql/binlog/event/binlog_event.h#L420-L428)：

| 偏移 | 大小 | 字段 | 含义 |
| --- | --- | --- | --- |
| 0 | 4 | `when.tv_sec` | 事件发生/语句开始时的 Unix 时间戳（秒） |
| 4 | 1 | `type_code` | 事件类型（`Log_event_type`） |
| 5 | 4 | `unmasked_server_id` | 产生事件的服务器 `server_id` |
| 9 | 4 | `data_written` | 整个事件的总字节数（含头、post-header、body、校验尾） |
| 13 | 4 | `log_pos` | **下一个事件**的起始位置（即本事件的 `end_log_pos`）；写入 cache 时为 0，落文件时补齐 |
| 17 | 2 | `flags` | 标志位：`LOG_EVENT_BINLOG_IN_USE_F(0x1)`、`THREAD_SPECIFIC_F(0x4)`、`SUPPRESS_USE_F(0x8)`、`ARTIFICIAL_F(0x20)`、`RELAY_LOG_F(0x40)`、`IGNORABLE_F(0x80)` 等 |

`flags` 的常量分布在两处：`LOG_EVENT_BINLOG_IN_USE_F` 在公共库（[binlog_event.h:253-274](libs/mysql/binlog/event/binlog_event.h#L253-L274)），其余在 Server 侧 `log_event.h`（`LOG_EVENT_THREAD_SPECIFIC_F` 0x4 到 `LOG_EVENT_RELAY_LOG_F` 0x40，[log_event.h:245-285](sql/log_event.h#L245-L285)）。

```text
一个 Event 的完整布局（v4）

┌────────────────────────────── 19 字节公共头 ──────────────────────────────┐
│ when(4B) │ type(1B) │ server_id(4B) │ data_written(4B) │ log_pos(4B) │ flags(2B) │
├──────────────────────────────┬───────────────────────────────┬──────────────┤
│ post-header（长度由 FDE 的     │ body（事件体，变长）           │ checksum     │
│ post_header_len[type-1] 给出） │                               │ (4B CRC32，可关)│
└──────────────────────────────┴───────────────────────────────┴──────────────┘
data_written = 19 + post-header + body + (4 若开启校验)
```

**解码流程**（`Log_event_header` 与 `Log_event_footer`，[binlog_event.cpp:234-290](libs/mysql/binlog/event/binlog_event.cpp#L234-L290)、[binlog_event.cpp:90-160](libs/mysql/binlog/event/binlog_event.cpp#L90-L160)）：

1. 先固定读 19 字节公共头（`LOG_EVENT_MINIMAL_HEADER_LEN = 19`，[binlog_event.h:450](libs/mysql/binlog/event/binlog_event.h#L450)）：`when → type → server_id → data_written → log_pos → flags`，并用 `data_written` 裁剪 `Event_reader` 的长度；
2. 若是普通事件，从当前 FDE 继承 `checksum_alg`；若算法不是 `OFF/UNDEF`，把 reader 的长度收缩 `BINLOG_CHECKSUM_LEN(4)` 字节（[binlog_event.cpp:90-107](libs/mysql/binlog/event/binlog_event.cpp#L90-L107)）；
3. 若是 `FORMAT_DESCRIPTION_EVENT` 自身，校验算法描述符不在 FDE 之外，而是**嵌在 FDE 末尾**：`get_checksum_alg()` 从事件尾部 `len - (1 + 4)` 处读 1 字节描述符（[binlog_event.cpp:131-160](libs/mysql/binlog/event/binlog_event.cpp#L131-L160)）；
4. 校验：`event_checksum_test()` 对 `[0, event_len - 4)` 重算 CRC32 并与尾部 4 字节比较；校验 FDE 时会先把 `LOG_EVENT_BINLOG_IN_USE_F` 这一位临时摘掉再算（[binlog_event.cpp:174-232](libs/mysql/binlog/event/binlog_event.cpp#L174-L232)）。

几个容易忽略的细节：

- **FDE 和 ROTATE 事件的公共头是“冻结”的**：它们的公共头恒为 19 字节，因为读它们的时候还不知道该文件的 `common_header_len`（注释见 [control_events.cpp:183-200](libs/mysql/binlog/event/control_events.cpp#L183-L200)）；
- **RBR 事件里用“Packed Integer”压缩整数**：首字节 0–250 直接表示数值，252/253/254 表示后面再跟 2/3/8 字节（[binlog_event.h:807-846](libs/mysql/binlog/event/binlog_event.h#L807-L846)）；
- `post_header_len` 是**按类型号索引**的一字节表：FDE 为每个事件类型登记固定字段段的长度（如 `QUERY_HEADER_LEN=13`、`ROTATE_HEADER_LEN=8`、`TABLE_MAP_HEADER_LEN=8`、`ROWS_HEADER_LEN_V2=10`，[binlog_event.h:865-895](libs/mysql/binlog/event/binlog_event.h#L865-L895)）；
- 校验算法枚举只有 `OFF=0`、`CRC32=1`（及 `UNDEF=255` 哨兵），长度固定为 4 字节（[binlog_event.h:455-478](libs/mysql/binlog/event/binlog_event.h#L455-L478)）；Server 变量 `binlog_checksum` 默认 `CRC32`（[sys_vars.cc:4655-4662](sql/sys_vars.cc#L4655-L4662)）。

#### 示例：一个 Update_rows 事件的公共头与校验尾

以 §0 那条 UPDATE 的 `UPDATE_ROWS_EVENT`（落文件后共 54 字节）为例，公共头 19 字节的取值如下（示意，长度推演见 §4.3）：

| 偏移 | 字段 | 示例值 | 怎么来的 |
| --- | --- | --- | --- |
| 0 | `when` | `1767225600`（2026-01-01 00:00:00 UTC） | 语句开始时刻 |
| 4 | `type_code` | `31`（`UPDATE_ROWS_EVENT`） | 事件类型 |
| 5 | `server_id` | `1` | 产生事件的实例 |
| 9 | `data_written` | `54` | 19（头）+ 10（post-header）+ 21（body）+ 4（CRC） |
| 13 | `log_pos` | `380` | 本事件结束、下一个事件开始的位置 |
| 17 | `flags` | `0` | 最后一条行事件才会置 `STMT_END_F(0x1)` |
| 50–53 | CRC32 | `crc32(event[0..50))` | 覆盖公共头 + post-header + body，不含校验尾自身 |

在事务 cache 里，这颗事件的 `data_written` 是 **50**（没有 4 字节校验尾）、`log_pos` 是 **0**；落文件时 `Binlog_event_writer` 把长度改成 54、回填 `log_pos` 并把校验尾追加在末尾——这就是“cache 里的事件”与“文件里的事件”最直观的差别（[binlog.cc:1100-1116](sql/binlog.cc#L1100-L1116)）。

### 3.2 控制事件：FDE、Rotate、Previous_gtids 与 GTID

> **一句话理解**：控制事件不直接改数据，却决定“怎么读这份清单、下一本分册在哪、此前哪些事务已经交付、本笔事务的身份证号是什么”。

#### Format_description_event：每个文件的“格式说明书”

`Format_description_event` 的字段与布局见类文档（[control_events.h:177-238](libs/mysql/binlog/event/control_events.h#L177-L238)、[control_events.h:240-364](libs/mysql/binlog/event/control_events.h#L240-L364)）。Server 侧写出时（`Format_description_log_event::write()`，[log_event.cc:5379-5460](sql/log_event.cc#L5379-L5460)）的 post-header 是：

```text
FORMAT_DESCRIPTION_EVENT 的 post-header + body（约 99 字节）+ 1B 校验算法 + 4B CRC
┌──────────────┬──────────────┬───────────────────────┬──────────────────┬──────────────────────┐
│ binlog_ver 2B│ server_ver 50B│ created_timestamp 4B  │ header_len 1B    │ post_header_len[n]   │
│ =4           │ 版本字符串补 0 │ 首次创建时=时间戳；轮转=0│ =19 (LOG_EVENT_HEADER_LEN) │ 每个类型 1 字节，n = LOG_EVENT_TYPES = 42 │
└──────────────┴──────────────┴───────────────────────┴──────────────────┴──────────────────────┘
+ 1B checksum_alg 描述符 + 4B CRC32
```

- 静态长度表来自 `server_event_header_length[]` 数组（[control_events.cpp:79-151](libs/mysql/binlog/event/control_events.cpp#L79-L151)），它按类型号 1..42 依次给出每个事件的 post-header 长度；
- 源码注释解释了 `created` 字段的潜规则：首个 binlog 写入时 `created = 创建时间戳`；由 `FLUSH LOGS` 或自动轮转打开的新文件 `created = 0`——副本据此判断“主库是不是刚重启过”，从而决定是否清理临时表/回滚未完成事务（[control_events.h:242-259](libs/mysql/binlog/event/control_events.h#L242-L259)）；
- FDE 自己的 `flags` 在文件打开时被置上 `LOG_EVENT_BINLOG_IN_USE_F`（[binlog.cc:4575-4580](sql/binlog.cc#L4575-L4580)），正常关闭时再清掉——这就是“文件是否崩溃残留”的判据（详见 §6.3）；
- **FDE 永远带校验**，即使 `binlog_checksum=NONE`：此时描述符写 `OFF`，但 FDE 自身仍按 CRC32 附 4 字节校验（[log_event.cc:5432-5458](sql/log_event.cc#L5432-L5458)）。

#### Rotate_event：换分册的指路牌

`Rotate_event` 的 post-header 只有一个 8 字节 `position`（新文件里下一个事件的起点，通常就是 4，即魔数之后），body 是新文件名 `new_log_ident`（[control_events.h:62-116](libs/mysql/binlog/event/control_events.h#L62-L116)）。轮转时它被写到**旧文件末尾**（`Rotate_log_event r(new_name + dirname_length(new_name), 0, LOG_EVENT_OFFSET, ...)`，[binlog.cc:5504-5533](sql/binlog.cc#L5504-L5533)）。dump 线程在读文件时如果遇到 Rotate，就知道该切到哪个文件继续读。

#### Previous_gtids_event 与 GTID 事件

- `PREVIOUS_GTIDS_LOG_EVENT`：新文件开头写入，内容是“截至上一本文件结束，已经写入过 binlog 的 GTID 集合”（由 `logged_gtids_binlog = executed_gtids - gtids_only_in_table` 计算，[binlog.cc:4624-4641](sql/binlog.cc#L4624-L4641)）。它的意义是：只读某一个 binlog 文件，也能知道“这个文件之前已经交付到哪”，用于 GTID 集合审计与换主判定。
- `GTID_LOG_EVENT`（以及 `ANONYMOUS_GTID_LOG_EVENT`、trunk 新增的 `GTID_TAGGED_LOG_EVENT`）：事务的“身份证”。`Gtid_event` 的字段表见 [control_events.h:927-1015](libs/mysql/binlog/event/control_events.h#L927-L1015)，固定长度部分（post-header）为 `POST_HEADER_LENGTH = 1 + 16 + 8 + 1 + 16 = 42` 字节（[control_events.h:1196-1260](libs/mysql/binlog/event/control_events.h#L1196-L1260)）：

```text
GTID_LOG_EVENT（普通/匿名）：post-header 42B + 变长 body
┌──────────┬────────────┬─────────┬──────────────┬──────────────────────────────┐
│ gtid_flags│ SID/UUID   │ GNO     │ ts_typecode  │ last_committed(8B)           │
│ 1B       │ 16B        │ 8B      │ 1B           │ sequence_number(8B)          │
├──────────┴────────────┴─────────┴──────────────┴──────────────────────────────┤
│ body：immediate_commit_timestamp(7B, 最高位作“非本源”标志)                       │
│       [original_commit_timestamp(7B)，仅当与原库不同时写入]                      │
│       transaction_length（1–9B，net_store_length）                              │
│       immediate_server_version(4B, 最高位作标志) [original_server_version(4B)]  │
│       [commit_group_ticket(8B)，仅 BGC 票据非默认值时写入]                       │
└────────────────────────────────────────────────────────────────────────────────┘
```

Server 侧的写入逻辑在 `Gtid_log_event::write_body_to_memory()`（[log_event.cc:13661-13724](sql/log_event.cc#L13661-L13724)）：7 字节提交时间戳的最高位被借用作“immediate 与 original 是否相同”的标志；`transaction_length` 用 `net_store_length` 压缩编码；`commit_group_ticket` 是 trunk 新增字段，带的是 BGC 票据（见 §5.3）。

`transaction_length` 是**整笔事务**（从本 GTID 事件开始到事务尾）的字节数，在 flush 时由 `gtid_event.set_trx_length_by_cache_size(...)` 结合 cache 长度、事件个数和是否启用校验算出（[binlog.cc:1460-1463](sql/binlog.cc#L1460-L1463)）。副本据此可以在“GTID 已执行”时**直接跳过整笔事务的字节**而不必逐个解码。

> 为什么 GTID 事件不在语句执行时写，而是提交时才生成？因为 `last_committed / sequence_number` 这两个给多线程复制（MTS）排依赖的逻辑时钟要在**组提交队列**里才确定（`m_dependency_tracker.get_dependency(...)`，[binlog.cc:1354-1357](sql/binlog.cc#L1354-L1357)），GTID 的 GNO 也是在 flush 组里批量分配的（`assign_automatic_gtids_to_flush_group()`，[binlog.cc:1277-1326](sql/binlog.cc#L1277-L1326)）。

#### 示例一：Format_desc 与 Rotate 的字节数

- **FDE**：`binlog_version=4`、`server_version="26.10.0"` 且校验开启时，`Format_description_log_event::write()` 写出的负载为 100 字节 = 99（`FORMAT_DESCRIPTION_HEADER_LEN = 2 + 50 + 4 + 1 + 42`）+ 1（校验算法描述符），再加 19 字节公共头与 4 字节 CRC，**整个 FDE 固定 123 字节**。因此 `binlog.000007` 开头 magic(4B) 之后，FDE 占 `[4, 127)`，下一个事件从 127 开始（[log_event.cc:5379-5460](sql/log_event.cc#L5379-L5460)）；
- **Rotate**：轮转时旧文件末尾的 `Rotate_log_event` 指向 `binlog.000008`（文件名 13 字节），长度 = 19（头）+ 8（position）+ 13（文件名）+ 4（CRC）= **44 字节**。dump 线程读到它就知道该切到 `binlog.000008`。

#### 示例二：一笔 UPDATE 的 GTID 事件（77 字节）

沿用 §0 的例子：`binlog_format=ROW`、GTID 开启、无 tag、事务仅在当前实例提交过（`original == immediate` 的时间戳与版本）、未写 BGC 票据。

```text
GTID_LOG_EVENT（共 77 字节 = 19 头 + 42 post-header + 12 body + 4 CRC）
头：       type=33，data_written=77，log_pos=275
post-header（42B）：
  gtid_flags            = 0x00           （事务全为行事件，不含 SBR）
  SID                   = 3e11fa47-71ca-11e1-9e33-c80aa9429562（16B）
  GNO                   = 184             （8B）
  ts_typecode           = 2               （逻辑时钟类型）
  last_committed        = 73              （8B）
  sequence_number       = 74              （8B）
body（12B）：
  immediate_commit_timestamp = ...        （7B；因与 original 相同，不再写第二个时间戳）
  transaction_length    = 213             （net_store_length 占 1B，因为 213 ≤ 250）
  immediate_server_version   = 261000     （4B；与 original 相同，不再写第二个版本号）
  （commit_group_ticket 未启用，不写）
```

- 42 + 7 + 1 + 4 = 54 字节数据，加 19 字节头和 4 字节 CRC，合计 **77 字节**；
- `transaction_length=213` 必须把 **GTID 事件自身与后面所有事件的 4 字节校验尾**都算进去：cache 里的 3 个事件共 47 + 50 + 27 = 124 字节，FLUSH 时生成的 GTID 事件（无校验）73 字节，再加 4 个事件各 4 字节校验尾共 16 字节，124 + 73 + 16 = 213（推演见 §4.3）；
- `last_committed / sequence_number` 的直观含义（MTS 依赖示例）：T1 独立提交取 `(1, 1)`；T2 与 T1 无冲突可取 `(1, 2)`；T3 依赖 T2 的修改则为 `(2, 3)`——`last_committed` 指出“我这笔依赖到哪个 sequence 为止”，副本 worker 据此保证 T3 不会跑在 T2 前面。

### 3.3 数据变更事件：Statement 与 Rows

> **一句话理解**：数据变更有两种记法——**语句格式**把 SQL 原文记成 `Query_event`；**行格式**把“哪张表（Table_map）+ 哪几行怎么变（Rows 事件的前后镜像）”记成二进制。trunk 默认 `binlog_format=ROW`（且该变量已标记弃用），DDL 无论格式如何都以 `Query_event` 记录。

#### Query_event：语句格式与 DDL

`Query_event` 的 post-header 固定 13 字节：`thread_id(4)`、`query_exec_time(4)`、`db_len(1)`、`error_code(2)`、`status_vars_len(2)`；body 依次是状态变量块、以 `\0` 结尾的当前库名、SQL 文本（[statement_events.h:64-164](libs/mysql/binlog/event/statement_events.h#L64-L164)）。语句格式下，写事件前 `MYSQL_BIN_LOG::write_event()` 会自动前置补齐依赖上下文的事件：自增 `Intvar_log_event`、随机数 `Rand_log_event`、用户变量 `User_var_log_event`（[binlog.cc:5984-6028](sql/binlog.cc#L5984-L6028)）——它们是语句正确重放的前提。

- 语句格式（`binlog_format=STATEMENT` 或 MIXED 下的不安全外情况）走 `THD::binlog_query()` → `Query_log_event` → `mysql_bin_log.write_event(&qinfo)`（[binlog.cc:10379-10396](sql/binlog.cc#L10379-L10396)）；
- DDL 一定以 `QML` 类型的 `Query_log_event` 记录；**原子 DDL** 会把 XID 写进事件里（`is_atomic_ddl_event()` 通过 `ddl_xid != INVALID_XID` 判定，[log_event.h:4608-4613](sql/log_event.h#L4608-L4613)），并在 cache 中打上 `with_xid` 标志，从而在崩溃恢复时按普通事务那样以 XID 裁决（见 §6.3）。

#### Table_map_event：行格式的“表字典”

行事件本身只带 `table_id`，不带库表名和列结构；这些信息由紧挨着的前置 `Table_map_event` 提供。它的布局（[rows_event.h:525-706](libs/mysql/binlog/event/rows_event.h#L525-L706)）为：

```text
TABLE_MAP_EVENT
post-header（8B）： table_id(6B) | flags(2B)
body：                db_len(1B) | db_name('\0') | table_len(1B) | table_name('\0')
                      | column_count(net_length) | column_types[colcnt]（每列 1B 类型码）
                      | metadata_len(net_length) | metadata_block（每列的精度/长度等元数据）
                      | null_bits[(colcnt+7)/8]（可为 NULL 的列位图）
                      | [optional_metadata]（binlog_row_metadata=FULL 时附列名/字符集/主键等）
```

- `table_id` 在事件里只占 6 字节（`Table_id`，上限 `~0ULL >> 16`，[table_id.h:42-53](libs/mysql/binlog/event/table_id.h#L42-L53)），是语句/事务范围内的临时编号，由 Server 的 table map 机制分配与复用；
- Server 侧写入口是 `THD::binlog_write_table_map()`（[binlog.cc:8242-8274](sql/binlog.cc#L8242-L8274)）：构造 `Table_map_log_event`、必要时先写 `Rows_query_log_event`，再调用 `cache_data->write_event()`；写完后 `binlog_table_maps++`；
- 序列化细节见 `Table_map_log_event::write_data_header()` / `write_data_body()`（[log_event.cc:11264-11314](sql/log_event.cc#L11264-L11314)）：`int6store` 写 table_id，`net_store_length` 写各长度，可选的 `optional_metadata` 用 TLV（type + length + value）格式追加。

#### Rows 事件：前镜像、后镜像与“按表分批”

`Rows_event` 的 post-header 与 body 结构见类文档（[rows_event.h:725-880](libs/mysql/binlog/event/rows_event.h#L725-L880)、[rows_event.h:882-970](libs/mysql/binlog/event/rows_event.h#L882-L970)）：

```text
WRITE / UPDATE / DELETE / PARTIAL_UPDATE_ROWS（v2）：post-header 10B + 变长
post-header： table_id(6B) | flags(2B) | var_header_len(2B，含自身)
变长头部：    columns_before_image[(width+7)/8] | columns_after_image[(width+7)/8]
行数据：      每行 = NULL 位图(按“用到且非 NULL 的列”) + 非 NULL 列的列值（按列类型编码）
             UPDATE 每行成对出现：before 镜像行 + after 镜像行
```

- `flags` 里最常用的是 `STMT_END_F(1<<0)`：标记“这是本语句最后一个行事件”；`COMPLETE_ROWS_F(1<<3)` 表示行镜像包含全部列（[rows_event.h:891-910](libs/mysql/binlog/event/rows_event.h#L891-L910)）；
- `columns_before_image` / `columns_after_image` 是**列使用位图**：DELETE 只有前镜像、INSERT 只有后镜像、UPDATE 两者都有（文档表格 [rows_event.h:840-848](libs/mysql/binlog/event/rows_event.h#L840-L848)）；
- Server 侧生成入口（行格式）：`THD::binlog_write_row()`（[binlog.cc:9888-9911](sql/binlog.cc#L9888-L9911)）、`THD::binlog_update_row()`（[binlog.cc:9913-9984](sql/binlog.cc#L9913-L9984)）、`THD::binlog_delete_row()`（[binlog.cc:9986-10032](sql/binlog.cc#L9986-L10032)），通过 `pack_row()` 把记录打包进行缓冲区再 `add_row_data()`；
- `binlog_prepare_row_images()` 根据 `binlog_row_image`（默认 `FULL`）裁剪前镜像列：`MINIMAL` 只保留主键列，`NOBLOB` 去掉非主键的 BLOB 列（[binlog.cc:10034-10090](sql/binlog.cc#L10034-L10090)，变量定义 [sys_vars.cc:1612-1625](sql/sys_vars.cc#L1612-L1625)）；
- **多行攒一个事件**：`THD::binlog_prepare_pending_rows_event()` 在满足“同一 server_id、同一 table_id、同一类型、列位图一致、追加后不超过 `binlog_row_event_max_size`、额外行信息一致”时复用待发事件，否则先把旧的刷进 cache 再新建（[binlog.cc:9592-9648](sql/binlog.cc#L9592-L9648)）；刷入点是 `flush_and_set_pending_rows_event()`（[binlog.cc:5869-5904](sql/binlog.cc#L5869-L5904)）与 `flush_pending_event()`（[binlog.cc:605-612](sql/binlog.cc#L605-L612)）；
- 特定场景：JSON 部分更新（`binlog_row_value_options=PARTIAL_JSON`，[sys_vars.cc:7037-7049](sql/sys_vars.cc#L7037-L7049)）会改用 `PARTIAL_UPDATE_ROWS_EVENT(39)`，只记录 JSON 被修改的部分；分区表把 `partition_id` 放进 `Extra_row_info`（[log_event.cc:10591-10662](sql/log_event.cc#L10591-L10662)）。

#### 示例：shop.account 的 Table_map 与 Update_rows（FULL vs MINIMAL）

```sql
-- shop.account(id INT NOT NULL, balance INT NOT NULL)，主键 id
UPDATE account SET balance = balance - 100 WHERE id = 1;   -- (1, 1000) → (1, 900)
-- binlog_checksum=CRC32, binlog_row_image=FULL, binlog_row_metadata=MINIMAL（默认值）
```

**TABLE_MAP_EVENT：51 字节**

```text
头 19B + post-header 8B + body 20B + CRC 4B = 51B
post-header： table_id=108 (6B) | flags=0 (2B)
body：        db_len=4 | "shop\0" | table_len=7 | "account\0"
              | colcnt=2 | coltype=[3(LONG), 3(LONG)]
              | metadata_len=0 | metadata=(空) | null_bits=0x00（两列均 NOT NULL）
              | optional_metadata=(空，MINIMAL 不附带列名等可选元数据)
```

**UPDATE_ROWS_EVENT（FULL）：54 字节**

```text
头 19B + post-header 10B + body 21B + CRC 4B = 54B
post-header： table_id=108 (6B) | flags=STMT_END_F=0x01 (2B) | var_header_len=2 (2B)
body：        width=2 (1B)
              columns_before_image = 0b11 (1B，两列都记前镜像)
              columns_after_image  = 0b11 (1B，两列都记后镜像)
              before：null_bitmap=0b00 (1B) | id=1 (4B) | balance=1000 (4B)
              after ：null_bitmap=0b00 (1B) | id=1 (4B) | balance=900  (4B)
```

**换成 `binlog_row_image=MINIMAL`：行值内容减半，事件总长 46 字节**

| 字段 | FULL | MINIMAL |
| --- | --- | --- |
| `columns_before_image` | `0b11`（id、balance） | `0b01`（只含主键 id） |
| `columns_after_image` | `0b11`（id、balance） | `0b10`（只含被修改的 balance） |
| before 镜像行 | `id=1, balance=1000`（8B 值 + 1B null 位图） | `id=1`（4B 值 + 1B null 位图） |
| after 镜像行 | `id=1, balance=900`（8B 值 + 1B null 位图） | `balance=900`（4B 值 + 1B null 位图） |
| 两行数据合计 | 18B | 10B |
| 事件总长 | 54B（19+10+21+4） | 46B（19+10+17+4） |

> MINIMAL 的可重放前提是“副本能靠主键定位到那一行”；若表没有主键，前镜像会退化为记录整行。`NOBLOB` 介于两者之间：前镜像仍是全列，但非主键 BLOB 列在未修改时可以不记。以上长度按源码布局逐字段核算（`int6store`、`net_store_length`、位图按 `(width+7)/8` 取整，见 [log_event.cc:11264-11314](sql/log_event.cc#L11264-L11314)、[log_event.cc:10591-10697](sql/log_event.cc#L10591-L10697)），仅作示例，实际长度随库表名与列类型元数据变化。

### 3.4 其他事件与整事务压缩

> **一句话理解**：除了核心的“控制 / 边界 / 数据”三类，还有一批**辅助事件**处理上下文（自增、随机数、用户变量、LOAD DATA 分块、事故声明）；而 trunk 支持把一笔事务中间的所有事件**整体压缩**成一个 `TRANSACTION_PAYLOAD_EVENT`，给大事务瘦身。

**辅助事件**（按需出现，不改变核心事务骨架）：

| 事件 | 何时出现 | 源码 |
| --- | --- | --- |
| `INTVAR` / `RAND` / `USER_VAR` | 语句格式写事件前由 `write_event()` 自动补齐 | [binlog.cc:5984-6028](sql/binlog.cc#L5984-L6028)、[log_event.h:1635-1720](sql/log_event.h#L1635-L1720) |
| `ROWS_QUERY` | `binlog_rows_query_log_events=ON`，在 Table_map 前写入原始 SQL 便于审计/诊断 | [binlog.cc:8263-8268](sql/binlog.cc#L8263-L8268)、[log_event.h:3799-3810](sql/log_event.h#L3799-L3810) |
| `INCIDENT` | cache 写入失败但语句不可安全回滚，或引擎通知事件丢失；说明“这之后的 binlog 可能不完整”，副本遇到应停止 | [binlog.cc:2023-2074](sql/binlog.cc#L2023-L2074)、[log_event.h:3636-3650](sql/log_event.h#L3636-L3650) |
| `APPEND_BLOCK` / `BEGIN_LOAD_QUERY` / `EXECUTE_LOAD_QUERY` / `DELETE_FILE` | `LOAD DATA INFILE` 的二进制日志表示（分块传数据 + 最后执行） | [binlog_event.h:298-308](libs/mysql/binlog/event/binlog_event.h#L298-L308)、[log_event.h:2125-2360](sql/log_event.h#L2125-L2360) |
| `TRANSACTION_CONTEXT` / `VIEW_CHANGE` | Group Replication 事务上下文 / 组成员变更 | [binlog_event.h:350-352](libs/mysql/binlog/event/binlog_event.h#L350-L352) |
| `HEARTBEAT` / `HEARTBEAT_V2` | dump 线程空闲时发给副本的保活事件（不写入 binlog 文件） | [rpl_binlog_sender.cc:566-571](sql/rpl_binlog_sender.cc#L566-L571) |

**整事务压缩（`binlog_transaction_compression`，默认 OFF）**：开启后，`binlog_cache_data::finalize()` 在写完事务尾事件后调用 `this->compress(thd)`（[binlog.cc:1990-2001](sql/binlog.cc#L1990-L2001)），由 `Binlog_cache_compressor` 尝试把事务 cache 里的全部事件用 ZSTD 压成一个 `TRANSACTION_PAYLOAD_EVENT`（[binlog.cc:1743-1968](sql/binlog.cc#L1743-L1968)）：

- 只有“足够干净”的事务才压：不能有 incident、不能改过非事务表、不能含 SBR 事件（`shall_compress()`，[binlog.cc:1801-1836](sql/binlog.cc#L1801-L1836)）；
- 压缩成功后 `overwrite_cache_with_payload_event()` 把原 cache 截空、写回一个 payload 事件（[binlog.cc:1928-1945](sql/binlog.cc#L1928-L1945)）；事务的 **GTID 事件不放进 payload**，仍留在外面作为事务头；
- payload 事件类型为 `TRANSACTION_PAYLOAD_EVENT(40)`，post-header 长度为 0，body 前是一段“payload data header”（压缩类型、压缩后大小、未压缩大小、end mark，均用 `net_store_length` 编码），随后是压缩数据（[control_events.h:736-830](libs/mysql/binlog/event/control_events.h#L736-L830)）；Server 侧类见 [log_event.h:3901-3952](sql/log_event.h#L3901-L3952)；
- 压缩失败会安全回退为不压缩（`compress()` 的注释明确区分“可回退”与“已截断不可回退”两个阶段，[binlog.cc:1778-1793](sql/binlog.cc#L1778-L1793)）；ZSTD 压缩级别由 `binlog_transaction_compression_level_zstd` 控制（[sys_vars.cc:1648-1662](sql/sys_vars.cc#L1648-L1662)）。

#### 示例：同一个事务开启压缩后的事件序列

`binlog_transaction_compression=ON` 时，§0 那笔事务在文件里变成：

```text
#1  GTID_LOG_EVENT            ← 不进压缩包，仍是事务头
#2  TRANSACTION_PAYLOAD_EVENT body = payload data header + ZSTD 压缩数据
      ├─ compression_type   = 0 (ZSTD，net_store_length 编码)
      ├─ payload_size       = 压缩后的字节数
      ├─ uncompressed_size  = 未压缩的总字节数（Table_map + Update_rows + XID …）
      ├─ end_mark
      └─ payload            = 压缩后的 [TABLE_MAP][UPDATE_ROWS][XID]… 原始事件字节
```

- 压缩类型枚举只有 `ZSTD = 0` 与 `NONE = 255`（[base.h:40-46](libs/mysql/binlog/event/compression/base.h#L40-L46)）；
- 副本与恢复扫描侧用解压流（如 `Decompressing_event_object_istream`，见 §6.3）透明还原内部事件；
- **GTID 留在压缩包外面**：副本不必解压就能判断“这笔 GTID 是否已执行”，已执行时直接按 GTID 事件的 `transaction_length` 整段跳过。

---

## 4. Binlog 是如何组织的

> **一句话理解**：和 Redo 一样可以从三个层面看 Binlog——
> - **Event 层**：一条条自描述事件（19B 头 + post-header + body + 4B 校验尾），靠 `data_written` 与 `log_pos` 首尾相接；
> - **事务层**：线程私有的 binlog cache 把事件攒成**以 GTID 开头、以 XID/COMMIT 结尾**的事务，提交前可以整体压缩、回滚到 savepoint；
> - **文件层**：`basename.000001` 这样的序号分片文件 + `binlog.index` 清单 + 旧文件末尾的 `Rotate` 事件接力。

```text
Event 层（自描述事件流）：
  [FDE][Prev_gtids][GTID][Table_map][Update_rows(STMT_END_F)][XID][GTID][Query...][XID] ...
       ↑ 文件头固定两个控制事件                        ↑ 一个事务（GTID 头 → XID 尾）

事务层（提交前）：
  线程 T1: binlog_cache_mngr ── trx_cache（InnoDB 等事务表）  /  stmt_cache（非事务表语句）
  线程 T2: ...
  提交时按组（group）汇集 → FLUSH → SYNC → COMMIT

文件层（磁盘）：
  binlog.index : binlog.000001 / binlog.000002 / ...
  binlog.000001: [magic 4B][FDE][Prev_gtids][事务…][Rotate 指向 000002]
  binlog.000002: [magic 4B][FDE(created=0)][Prev_gtids][事务…]
```

### 4.1 Event 层：v4 事件格式与编号

> **一句话理解**：Binlog 文件本质上是**一个 4 字节魔数后面紧跟一条首尾相接的事件流**。每个事件自带长度（`data_written`）和“下一个事件的起点”（`log_pos`），再配上 FDE 里的 `post_header_len` 与校验算法，任何消费者都能不靠外部信息把事件流切开。

- **魔数**：任何 binlog 文件都以 4 字节 `BINLOG_MAGIC "\xfe\x62\x69\x6e"`（字符串 “bin” 前加 `0xFE`）开头（[log_event.h:212-214](sql/log_event.h#L212-L214)），长度即 `BIN_LOG_HEADER_SIZE = 4`（[binlog_event.h:83-89](libs/mysql/binlog/event/binlog_event.h#L83-L89)）；因此文件的第一个事件从偏移 4 开始；
- **格式版本**：`BINLOG_VERSION = 4`（MySQL 5.0 起沿用至今，[binlog_event.h:92-98](libs/mysql/binlog/event/binlog_event.h#L92-L98)）；v4 与旧版的区别在于用 `FORMAT_DESCRIPTION_EVENT` 携带“公共头长度 + 各事件 post-header 长度”，让不同版本的主从也能互相解析；
- **事件定位**：读事件时先读公共头里的 `data_written`，即可跳过整条事件；`log_pos` 记录下一个事件的起点。写 cache 时 `log_pos` 是无意义的 0，落文件时由 `Binlog_event_writer` 回填（[log_event.cc:1270-1284](sql/log_event.cc#L1270-L1284)、[binlog.cc:1100-1116](sql/binlog.cc#L1100-L1116)）；
- **类型编号**：`Log_event_type` 的编号一旦发布就不再变化；新增类型必须显式赋值并同步更新 FDE 的 post-header 长度表（源码注释 [binlog_event.h:279-286](libs/mysql/binlog/event/binlog_event.h#L279-L286)）；
- **校验**：算法登记在 FDE 尾部（`binlog_checksum` 默认 CRC32）；读侧 `Binlog_event_object_istream::read_event_object()` 可带 `m_verify_checksum` 决定是否校验（[binlog_reader.h:582-590](sql/binlog_reader.h#L582-L590)），底层比较逻辑是 `Log_event_footer::event_checksum_test()`（[binlog_event.cpp:174-232](libs/mysql/binlog/event/binlog_event.cpp#L174-L232)）；
- **向前兼容**：FDE 写出时若本地 `post_header_len` 比 `LOG_EVENT_TYPES` 长（新主库对旧从库），只写前 `LOG_EVENT_TYPES` 个；短则按实际长度写（[log_event.cc:5392-5419](sql/log_event.cc#L5392-L5419)）——表长不同也能安全解析。

### 4.2 事务层：binlog cache 与事务组

> **一句话理解**：每个线程有一个 `binlog_cache_mngr`，里面并排放着**事务缓存 `trx_cache`**（改事务引擎，如 InnoDB）和**语句缓存 `stmt_cache`**（改非事务引擎/语句格式）。事件先序列化进 cache；提交时 cache 被 finalize（补事务尾、可选压缩），然后整块刷进 binlog 文件。一个 cache 从空到 finalize 就是一个事务组。

**`binlog_cache_mngr`：线程私有、挂在伪引擎槽位上的缓存管理器**

- 它存在 `THD` 的 `ha_data[binlog_hton->slot]` 里，`thd_get_cache_mngr()` 用伪引擎句柄取出（[binlog.cc:971-978](sql/binlog.cc#L971-L978)）；
- 两个成员：`binlog_stmt_cache_data stmt_cache`、`binlog_trx_cache_data trx_cache`（[binlog.cc:963-964](sql/binlog.cc#L963-L964)）；`init()` 分别用 `binlog_cache_size / max_binlog_cache_size` 与 `binlog_stmt_cache_size / max_binlog_stmt_cache_size` 打开（[binlog.cc:863-867](sql/binlog.cc#L863-L867)），前两者的默认值分别是 32KB（[sys_vars.cc:1296-1304](sql/sys_vars.cc#L1296-L1304)）与 `(ULLONG_MAX / IO_SIZE) * IO_SIZE`（[sys_vars.cc:2823-2829](sql/sys_vars.cc#L2823-L2829)）；
- 首次写事件时 `binlog_start_trans_and_stmt()` 初始化 cache manager，并在 cache 为空时补一条 **`BEGIN`（XA 事务则补 `XA START <xid>`）的 `Query_log_event`**；原子 DDL 例外，不打 BEGIN（[binlog.cc:8162-8239](sql/binlog.cc#L8162-L8239)）；
- `flush()` 先刷 `stmt_cache` 再刷 `trx_cache`（[binlog.cc:921-945](sql/binlog.cc#L921-L945)）。如果两者都非空，它们会被当作**两笔先后事务**写入 binlog，第二笔的 `last_committed` 继承第一笔（相关注释见 [binlog.cc:1359-1370](sql/binlog.cc#L1359-L1370)、[binlog.cc:2113-2123](sql/binlog.cc#L2113-L2123)）。

**`binlog_cache_data`：一个事务缓存的内部结构**

| 成员 / 方法 | 作用 | 源码 |
| --- | --- | --- |
| `Binlog_cache_storage m_cache` | 字节存储：内存缓冲（初始 `binlog_cache_size`）按需涨到 `max_binlog_cache_size`，超过就落临时文件；实现是 `Binlog_cache_storage` 包着 `IO_CACHE_binlog_cache_storage` | [binlog.cc:698-702](sql/binlog.cc#L698-L702)、[binlog_ostream.h:70-167](sql/binlog_ostream.h#L70-L167)、[binlog_ostream.h:169-239](sql/binlog_ostream.h#L169-L239) |
| `Rows_log_event *m_pending` | “正在攒”的行事件：多行先拼在同一事件里，换表/换类型/超 `binlog_row_event_max_size` 才落 cache | [binlog.cc:704-708](sql/binlog.cc#L704-L708)、[binlog.cc:5869-5904](sql/binlog.cc#L5869-L5904) |
| `flags` 位域 | `transactional`、`immediate`、`finalized`、`with_xid`、`with_sbr`、`with_rbr`、`with_start`、`with_end`、`with_content` | [binlog.cc:622-677](sql/binlog.cc#L622-L677) |
| `cache_state_map` + `m_event_counter` | 每个 SAVEPOINT 记一份 cache 位置与状态；`ROLLBACK TO SAVEPOINT` 时截断 cache 并恢复标志。`m_event_counter` 还用于计算事务总长度（含校验） | [binlog.cc:573-583](sql/binlog.cc#L573-L583)、[binlog.cc:425-462](sql/binlog.cc#L425-L462) |
| `write_event()` | 序列化事件写入 `m_cache`，并按事件类型更新 flags（XID/XA_PREPARE/原子 DDL 置 `with_xid`；行/语句内容置 `with_rbr/with_sbr`；`starts_group()/ends_group()` 置 `with_start/with_end`） | [binlog.cc:1216-1267](sql/binlog.cc#L1216-L1267) |
| `finalize()` | 刷 pending 行事件（补 `STMT_END_F`）→ 写事务尾事件 → 尝试整事务压缩 → 置 `finalized` | [binlog.cc:1990-2001](sql/binlog.cc#L1990-L2001)、[binlog.cc:605-612](sql/binlog.cc#L605-L612) |
| `flush()` | 仅当已 finalize：构造 `Binlog_event_writer` → `write_transaction()` → `reset()` | [binlog.cc:2090-2171](sql/binlog.cc#L2090-L2171) |
| `reset()` / `truncate()` | 提交后清空复用；语句回滚/回滚到 savepoint 时按记录的位置截断 | [binlog.cc:468-498](sql/binlog.cc#L468-L498)、[binlog.cc:594-600](sql/binlog.cc#L594-L600) |

几个容易混淆的点：

- **事务尾事件不是一种，而是四种**，由 `MYSQL_BIN_LOG::commit()` 在 finalize 时按事务类型决定（[binlog.cc:6928-6990](sql/binlog.cc#L6928-L6990)）：
  1. `XA_PREPARE_LOG_EVENT`：XA PREPARE / XA COMMIT ONE PHASE（[binlog.cc:6944-6949](sql/binlog.cc#L6944-L6949)）；
  2. 无尾事件：原子 DDL，其 XID 已在 `Query_log_event` 里（`is_atomic_ddl_event()`，[log_event.h:4608-4613](sql/log_event.h#L4608-L4613)），`finalize(thd, nullptr)`（[binlog.cc:6958-6960](sql/binlog.cc#L6958-L6960)）；
  3. `Xid_log_event`：真正的事务且分配了 XID 且涉及多个引擎（`real_trans && xid && rw_ha_count > 1 && !no_2pc`，[binlog.cc:6972-6976](sql/binlog.cc#L6972-L6976)）；
  4. `Query_log_event("COMMIT")`：其余情况，如单引擎事务/语句缓存（[binlog.cc:6984-6987](sql/binlog.cc#L6984-L6987)）。
- **语句缓存默认也以 COMMIT 收尾**：`binlog_stmt_cache_data::finalize()` 在非 immediate 时补写 `COMMIT` 查询事件（[binlog.cc:751-760](sql/binlog.cc#L751-L760)）；
- **XA 事务的 cache 在 prepare 前补 `XA END <xid>`**：`finalize(thd, end_event, xs)` 先写入 `XA END` 的 `Query_log_event` 再走普通 finalize（[binlog.cc:2010-2020](sql/binlog.cc#L2010-L2020)）；
- **写 cache 失败要兜底**：如果失败发生在不可安全回滚的语句上，cache 被标上 `incident`；后续 flush 时用一条 `Incident_log_event` 替换掉残缺内容并强制轮转，告诉副本“这里可能少事件了”（`handle_deferred_cache_write_incident()`，[binlog.cc:2046-2074](sql/binlog.cc#L2046-L2074)）。

#### 示例：SAVEPOINT 回滚如何截断 cache

```sql
BEGIN;
INSERT INTO account VALUES (2, 500);   -- cache: BEGIN, Table_map, Write_rows(2,500)
SAVEPOINT s1;                          -- 记下当前 cache 位置与 flags（before_stmt_pos）
INSERT INTO account VALUES (3, 700);   -- 继续追加事件
ROLLBACK TO SAVEPOINT s1;              -- restore_savepoint：截断回 s1 位置，恢复 flags
COMMIT;                                -- binlog 里最终只有 id=2 的插入 + XID
```

- `SAVEPOINT s1` 会调用 `set_prev_position(pos)`，把当前 cache 偏移存入 `before_stmt_pos` 并做一次 `cache_state_checkpoint()`（记录当时的 `with_rbr/with_start/with_end/with_content` 与事件计数，[binlog.cc:788-795](sql/binlog.cc#L788-L795)、[binlog.cc:425-437](sql/binlog.cc#L425-L437)）；
- `ROLLBACK TO SAVEPOINT s1` 调 `restore_savepoint(pos)`：`truncate(pos)` 把第二条 INSERT 的字节从 cache 截掉，`cache_state_rollback(pos)` 把 flags 与 `m_event_counter` 恢复回 s1 时的快照（[binlog.cc:812-820](sql/binlog.cc#L812-L820)、[binlog.cc:439-462](sql/binlog.cc#L439-L462)）；
- 因此被回滚的语句**不会在 binlog 里留下任何痕迹**，也不会被算进 `transaction_length`。

### 4.3 文件层：binlog 文件、Rotate 与 index

> **一句话理解**：一个 binlog 文件 = **4 字节魔数 + FDE + Previous_gtids + 事务事件… (+ Rotate)**；新文件按序号命名，文件名登记在 `binlog.index` 里。打开新文件、轮转、正常关闭、崩溃恢复四种路径对文件头里那个 `LOG_EVENT_BINLOG_IN_USE_F` 标志和索引文件做了精细的崩溃安全处理。

**打开一个新 binlog 文件（`MYSQL_BIN_LOG::open_binlog()`，[binlog.cc:4504-4766](sql/binlog.cc#L4504-L4766)）**

1. 生成/确定文件名，并在 index 的“待更新清单”里登记（[binlog.cc:4516-4543](sql/binlog.cc#L4516-L4543)、[binlog.cc:4713-4737](sql/binlog.cc#L4713-L4737)）；
2. 若文件为空，先写 4 字节魔数 `BINLOG_MAGIC`（[binlog.cc:4561-4573](sql/binlog.cc#L4561-L4573)）；
3. 写 `Format_description_log_event`，并在非 relay log 时把它的 `flags` 置上 `LOG_EVENT_BINLOG_IN_USE_F`（[binlog.cc:4575-4580](sql/binlog.cc#L4575-L4580)、[binlog.cc:4596-4600](sql/binlog.cc#L4596-L4600)）；
4. 写 `Previous_gtids_log_event`：普通 binlog 的集合是 `logged_gtids_binlog = executed_gtids - gtids_only_in_table`（[binlog.cc:4624-4641](sql/binlog.cc#L4624-L4641)）；
5. `flush_and_sync()` 落盘（[binlog.cc:4711](sql/binlog.cc#L4711)）；把文件名正式追加进 index（[binlog.cc:4713-4737](sql/binlog.cc#L4713-L4737)）；
6. 置 `LOG_OPENED`、通知依赖跟踪器完成本文件的计数基准（[binlog.cc:4739-4748](sql/binlog.cc#L4739-L4748)）。

**正常关闭（`MYSQL_BIN_LOG::close()`，[binlog.cc:6465-6536](sql/binlog.cc#L6465-L6536)）**

- 若带 `LOG_CLOSE_STOP_EVENT`（服务器正常退出时），先写一条 `Stop_log_event` 并 flush（[binlog.cc:6476-6492](sql/binlog.cc#L6476-L6492)）；
- 把文件里 **FDE 的 `flags` 字节清 0**（偏移 `BIN_LOG_HEADER_SIZE + FLAGS_OFFSET`），也就是清掉 `LOG_EVENT_BINLOG_IN_USE_F`（[binlog.cc:6494-6499](sql/binlog.cc#L6494-L6499)）——下一次启动时，看到这个标志还在，就知道上次是**崩溃退出**；
- `flush_and_sync()` 后关闭文件与索引（[binlog.cc:6501-6528](sql/binlog.cc#L6501-L6528)）。

**轮转（`new_file_impl()`，[binlog.cc:5403-5624](sql/binlog.cc#L5403-L5624)）**

1. `wait_for_prep_xids()`：等待所有已 prepare 但还没提交的 XID 完成，避免把 XA prepare 事务切在两个文件之间（[binlog.cc:5425-5433](sql/binlog.cc#L5425-L5433)、[binlog.cc:5353-5373](sql/binlog.cc#L5353-L5373)）；
2. 锁住 index，`ha_flush_logs(true)` 刷引擎日志，并把上一文件涉及的 GTID 落到 `mysql.gtid_executed`（`gtid_state->save_gtids_of_last_binlog_into_table()`，[binlog.cc:5435-5480](sql/binlog.cc#L5435-L5480)）；
3. 生成新文件名（`generate_new_name()`，[binlog.cc:3450-3464](sql/binlog.cc#L3450-L3464)），在**旧文件末尾**写 `Rotate_log_event` 并 flush（[binlog.cc:5504-5533](sql/binlog.cc#L5504-L5533)）；
4. 关闭旧文件与 index，重新打开 index，用 `open_binlog(old_name, new_name, ..., null_created_arg=true, ...)` 打开新文件——`created=0` 告诉副本“这是轮转出来的新文件，不是主库刚重启”（[binlog.cc:5537-5573](sql/binlog.cc#L5537-L5573)、[binlog.cc:5553-5560](sql/binlog.cc#L5553-L5560)）。

**什么时候会轮转？** 提交后的 `ordered_commit` 末尾统一处理：每个事务在 flush 阶段检查文件大小是否达到 `max_binlog_size`，把结论放在 `Binlog_group_commit_ctx::set_max_size_exceeded()`（[binlog_tc_log.cc:151-155](sql/binlog/binlog_tc_log.cc#L151-L155)）；提交完成时聚合整组的结论（`aggregate_rotate_settings()`，[rpl_context.cc:297-306](sql/rpl_context.cc#L297-L306)），若超过或强制则加锁调用 `rotate()`，必要时再 `auto_purge()`（[binlog.cc:7814-7840](sql/binlog.cc#L7814-L7840)）。`rotate()` 本身只是“到点就 `new_file_without_locking()`”（[binlog.cc:6073-6089](sql/binlog.cc#L6073-L6089)）；`FLUSH LOGS` 语句走 `rotate_and_purge()`（[binlog.cc:6163-6193](sql/binlog.cc#L6163-L6193)）。

#### 示例：一笔事务从 cache 到文件的位点与长度推演

沿用 §0/§3 的 `shop.account` 例子（`UPDATE ... WHERE id=1`；CRC32 开启、`binlog_row_metadata=MINIMAL`、GTID 开启、无 tag、未压缩、未写 BGC 票据）。假设 `binlog.000007` 刚落盘，`PREVIOUS_GTIDS` 对应 1 个 TSID、1 段区间（编码长度 = 8 + 16 + 8 + 16 = 48 字节）。

**① 在文件里的位置（示意）**

| 起始位点 | 长度 | 事件 | 结束位点 = `end_log_pos` | 说明 |
| --- | --- | --- | --- | --- |
| 0 | 4 | magic `\xfe bin` | — | 文件魔数 |
| 4 | 123 | `FORMAT_DESCRIPTION_EVENT` | 127 | 头 19 + 负载 99 + 算法描述 1 + CRC 4 |
| 127 | 71 | `PREVIOUS_GTIDS` | 198 | 内容 48 + 头 19 + CRC 4 |
| 198 | 77 | `GTID_LOG_EVENT` | 275 | `transaction_length=213` |
| 275 | 51 | `TABLE_MAP_EVENT` | 326 | table_id=108，shop.account，2 个 INT 列 |
| 326 | 54 | `UPDATE_ROWS_EVENT` | 380 | FULL 镜像：before(1,1000) → after(1,900) |
| 380 | 31 | `XID_EVENT` | 411 | 头 19 + xid 8 + CRC 4 |

校验：`213 = 77 + 51 + 54 + 31`，正好等于 GTID 事件起点 198 到事务结束 411 的距离——GTID 事件里的 `transaction_length` 就是“整笔事务含校验尾”的字节数，副本据此可以从 198 一步跳到 411。

**② 同一批事件在 cache 里 vs 落文件后**

| 事件 | cache 中 `data_written`（无 CRC） | 落文件后 `data_written`（+4） | 落文件后 `log_pos` |
| --- | --- | --- | --- |
| `GTID_LOG_EVENT` | —（不在 cache；FLUSH 时生成，无校验长度 73） | 77 | 275 |
| `TABLE_MAP_EVENT` | 47 | 51 | 326 |
| `UPDATE_ROWS_EVENT` | 50 | 54 | 380 |
| `XID_EVENT` | 27 | 31 | 411 |
| 合计 | cache 124 + GTID 73 = 197 | 213 | — |

cache 里 3 个事件的 `log_pos` 全是 0、长度各少 4 字节（合计 124）；FLUSH 阶段先由 `write_transaction()` 生成 73 字节（无校验）的 GTID 事件，再由 `Binlog_event_writer` 逐个把 `data_written` 加 4、回填 `log_pos` 并追加 CRC（[binlog.cc:1100-1116](sql/binlog.cc#L1100-L1116)），最终共 197 + 4×4 = 213 字节，与 GTID 事件里预先写好的 `transaction_length` 严丝合缝。

**崩溃安全的 index 文件（`Binlog_index`，[binlog_index.h:102-341](sql/binlog_index.h#L102-L341)）**

`binlog.index` 是一行一个文件名的纯文本清单。直接原地改它有可能改到一半断电，因此 `Binlog_index` 采用“**tmp 文件 + 原子替换**”：

- 追加（`add_log_to_index()`）：把现有 index 复制到 `crash_safe_index_file`，在副本末尾追加新文件名并写 `\n`、对副本 `fsync`（[binlog_index.cc:511-544](sql/binlog_index.cc#L511-L544)）；
- 替换（`move_crash_safe_index_file_to_index_file()`）：关闭 index、删除旧 index 文件、把 crash-safe 文件 `rename` 成 index，重开并定位到末尾（[binlog_index.cc:546-682](sql/binlog_index.cc#L546-L682)）；上层 `Binlog_index_monitor::add_log_to_index()` 负责持锁并串联这两步（[binlog_index.cc:1067-1082](sql/binlog_index.cc#L1067-L1082)）；
- 删除（purge 时）：反过来先在“待删清单”`purge_index_file` 里登记，再对 index 做同样的 crash-safe 重写，见 §6.2。

**读写抽象：`Binlog_ofile` 与流式管道**

trunk 里 `MYSQL_BIN_LOG` 不再直接操作裸文件，而是通过 `MYSQL_BIN_LOG::Binlog_ofile`（[binlog_ofile.h:35-164](sql/binlog/binlog_ofile.h#L35-L164)）访问“逻辑 binlog 文件”：

- `write / update / truncate / flush / sync / position / get_real_file_size` 等方法把“事件流位置”与“真实文件偏移”解耦（加密时文件头有额外长度，[binlog_ofile.h:119-136](sql/binlog/binlog_ofile.h#L119-L136)）；
- `update()` 专门用于回写少数固定位置——清 `LOG_EVENT_BINLOG_IN_USE_F` 与崩溃截断后的标志清除都靠它（[binlog.cc:5757-5764](sql/binlog.cc#L5757-L5764)、[binlog.cc:6494-6499](sql/binlog.cc#L6494-L6499)）；
- 底层是一条可插拔的流管道：`Binlog_encryption_ostream` 可以在写盘前加密（[binlog_ostream.h:241-303](sql/binlog_ostream.h#L241-L303)），读侧对称地有 `Binlog_encryption_istream`、`Binlog_ifile`（[binlog_istream.h:120-260](sql/binlog_istream.h#L120-L260)）。正因如此，加密/解密对上层组提交、恢复逻辑是透明的。

---

## 5. 如何高效地写 Binlog

> **一句话理解**：Binlog 的写入链路可以概括成一条“**先私有缓存、再批量交付**”的流水线：
>
> 1. **产线工人（业务线程）**：改完一行/执行完一条语句，把 `Table_map / Rows / Query` 事件序列化进自己的 binlog cache；
> 2. **封口（提交线程）**：给 cache 补事务尾（XID/COMMIT），可选整事务压缩，写成“完整事务”；
> 3. **FLUSH（组提交 leader）**：给这一组事务分配 GTID 并写 GTID 事件，把各 cache 的字节拷进 binlog 文件（Page Cache），同时补 `end_log_pos` 与 CRC32；
> 4. **SYNC（组提交 leader）**：按 `sync_binlog` 的计数决定是否 `fsync`；
> 5. **COMMIT（组提交 leader）**：让引擎提交（InnoDB 写 commit 记录），把 GTID 记入 `gtid_executed`，执行 after_commit 钩子并唤醒整组。

| 阶段 | 谁负责 | 核心动作 | 关键函数 |
| --- | --- | --- | --- |
| 产生 | 业务线程 | Table_map / Rows / Query 事件序列化写入线程 cache | `THD::binlog_write_table_map()`、`THD::binlog_write_row/update_row/delete_row()`、`THD::binlog_query()`、`MYSQL_BIN_LOG::write_event()` |
| 封口 | 业务线程（提交时） | 补事务尾、pending 行事件刷 `STMT_END_F`、`XA END`、可选压缩 | `binlog_cache_data::finalize()`、`MYSQL_BIN_LOG::commit()` |
| FLUSH | 组提交 leader | 分配 GTID、写 GTID 事件、拷 cache 字节、补 checksum/end_log_pos、写 Page Cache | `Binlog_tc_log::process_flush_stage_queue()`、`binlog_cache_data::flush()`、`write_transaction()`、`write_cache()`、`Binlog_event_writer`、`flush_cache_to_file()` |
| SYNC | 组提交 leader | 按 `sync_binlog` 计数 `fsync`（或强制同步） | `sync_binlog_file()`、`m_binlog_file->sync()` |
| COMMIT | 组提交 leader | 引擎提交、GTID 进入 `gtid_executed`、after_commit、唤醒整组 | `process_commit_stage_queue()`、`process_after_commit_stage_queue()`、`signal_done()` |

### 5.1 产生：把事件写进 binlog cache

> **一句话理解**：行格式下，引擎每改一行就调一次行日志函数：第一次先补 `Table_map`，然后把行打包进一个**可累积的 pending 行事件**，攒到阈值或语句结束再整体落 cache；语句格式/DDL 则把整条 SQL 包成 `Query_event` 写入 cache。此时事件已经序列化好，但 `end_log_pos=0`、没有校验和。

**行格式入口**

- InnoDB 等引擎在行操作后调用 `binlog_log_row(table, before_record, after_record, log_func)`（[handler.cc:8072-8141](sql/handler.cc#L8072-L8141)）：若当前语句是行格式，先为涉及的表写 `Table_map`（首次行操作时 `write_locked_table_maps()`，[handler.cc:8120-8125](sql/handler.cc#L8120-L8125)），再调用 `log_func`（即 `THD::binlog_write_row / update_row / delete_row`）；
- `THD::binlog_write_table_map()` 构造 `Table_map_log_event` 写入 cache；若开启 `binlog_rows_query_log_events`，在表映射前先写一条 `Rows_query_log_event`（[binlog.cc:8242-8274](sql/binlog.cc#L8242-L8274)）；
- `THD::binlog_write_row()` / `binlog_update_row()` / `binlog_delete_row()`（[binlog.cc:9888-10032](sql/binlog.cc#L9888-L10032)）：按 `binlog_row_image` 裁剪列（[binlog.cc:10034-10090](sql/binlog.cc#L10034-L10090)）→ `Row_data_memory` 分配打包缓冲区（[binlog.cc:9653-9686](sql/binlog.cc#L9653-L9686)）→ `pack_row()` 打包 → `binlog_prepare_pending_rows_event()` 取/建 pending 行事件 → `add_row_data()` 追加（[log_event.h:2870-2872](sql/log_event.h#L2870-L2872)）；
- **pending 行事件的分批规则**（[binlog.cc:9592-9648](sql/binlog.cc#L9592-L9648)）：同一 server_id、同一 table_id、同一事件类型、列位图一致、额外行信息一致，且追加后不超过 `binlog_row_event_max_size`（默认 8KB）时继续往当前事件里加；否则先 `flush_and_set_pending_rows_event()` 把旧事件写进 cache 再新建；
- 语句结束时 `binlog_flush_pending_rows_event()` 再把它刷进 cache，并给最后一个行事件置 `STMT_END_F`（[binlog.cc:605-612](sql/binlog.cc#L605-L612)、[binlog.cc:10092-10100](sql/binlog.cc#L10092-L10100)）。

**语句格式 / DDL 入口**

- `THD::binlog_query()` 把 SQL 包成 `Query_log_event`，调用 `mysql_bin_log.write_event(&qinfo)`（[binlog.cc:10379-10396](sql/binlog.cc#L10379-L10396)）；DDL 一律走这条（注释见 [binlog.cc:10370-10373](sql/binlog.cc#L10370-L10373)）；
- `MYSQL_BIN_LOG::write_event()`（[binlog.cc:5910-6054](sql/binlog.cc#L5910-L6054)）是写入 cache 的总闸门：先 `binlog_flush_pending_rows_event()`，再 `binlog_start_trans_and_stmt()`（必要时补 `BEGIN`/`XA START`，[binlog.cc:8162-8239](sql/binlog.cc#L8162-L8239)），语句格式时自动补齐 `Intvar / Rand / User_var` 事件（[binlog.cc:5984-6028](sql/binlog.cc#L5984-L6028)），最后 `cache_data->write_event(event_info)`。

**序列化成字节流**

- `binlog_cache_data::write_event()` 调用 `binary_event_serialize(ev, &m_cache)`（[binlog.cc:1216-1267](sql/binlog.cc#L1216-L1267)、[log_event.h:4637-4646](sql/log_event.h#L4637-L4646)）→ `Log_event::write()` → `write_header()`：计算 `data_written`，写入 19 字节公共头；**写入 cache 时 `log_pos` 为 0**（注释 [log_event.cc:1270-1284](sql/log_event.cc#L1270-L1284)，实现 [log_event.cc:1257-1307](sql/log_event.cc#L1257-L1307)）；
- **cache 里的事件不计算校验和**：`need_checksum()` 规定只有“已标记校验算法”或“直接写文件（`EVENT_NO_CACHE`）”的事件才在 `write_header/write_footer` 里算 CRC；进 cache 的事件（`EVENT_TRANSACTIONAL_CACHE/EVENT_STMT_CACHE`）留到落文件时由 `Binlog_event_writer` 统一补（文档 [log_event.cc:1099-1116](sql/log_event.cc#L1099-L1116)、实现 [log_event.cc:1117-1153](sql/log_event.cc#L1117-L1153)、`write_footer()` [log_event.cc:1205-1216](sql/log_event.cc#L1205-L1216)）；
- **cache 容量**：`Binlog_cache_storage` 先给一块 `binlog_cache_size` 的内存缓冲，不够就在 `max_binlog_cache_size` 以内增长，再不够就写临时文件（`IO_CACHE_binlog_cache_storage::open()` 的注释 [binlog_ostream.h:78-91](sql/binlog_ostream.h#L78-L91)）；`binlog_cache_use / binlog_cache_disk_use` 统计“用了 cache 的事务数 / 其中落盘的事务数”（[binlog.cc:713-718](sql/binlog.cc#L713-L718)）。

### 5.2 提交：把 cache 刷进 binlog 文件

> **一句话理解**：提交分成两步——先在 `MYSQL_BIN_LOG::commit()` 里把事务“封口”（finalize），再进入 `ordered_commit()` 的 FLUSH 阶段，由 leader 把整组事务的 cache 逐个交给 `Binlog_event_writer`：先写 GTID 事件，再原样拷贝 cache 字节，同时把每个事件的 `log_pos` 改成 `end_log_pos`、把长度加 4、补上 CRC32，最后 `flush` 进操作系统的 Page Cache。

**第一步：`MYSQL_BIN_LOG::commit()` 封口**（[binlog.cc:6807-7086](sql/binlog.cc#L6807-L7086)，职责注释 [binlog.cc:6781-6806](sql/binlog.cc#L6781-L6806)）

- 先 finalize `stmt_cache`（[binlog.cc:6889-6898](sql/binlog.cc#L6889-L6898)）；再按 §4.2 的四种情况 finalize `trx_cache`（[binlog.cc:6908-6990](sql/binlog.cc#L6908-L6990)）；
- 若有内容要写（`data_captured`），执行 `before_commit` 钩子、检查插件是否要求回滚，然后调用 `ordered_commit(thd, all, skip_commit)`（[binlog.cc:7009-7056](sql/binlog.cc#L7009-L7056)）；
- 返回值三态：`RESULT_SUCCESS`、`RESULT_ABORTED`（既没写日志也没提交）、`RESULT_INCONSISTENT`（日志写了但引擎提交失败）（[binlog.cc:6803-6805](sql/binlog.cc#L6803-L6805)）。

**第二步：FLUSH 阶段逐事务刷 cache**

1. `Binlog_tc_log::process_flush_stage_queue()` 是 FLUSH 阶段的主体（[binlog_tc_log.cc:114-160](sql/binlog/binlog_tc_log.cc#L114-L160)）：先取空 FLUSH 队列（并顺带 `ha_flush_logs()` 刷引擎 prepare redo，见 §5.4）；再 `assign_automatic_gtids_to_flush_group(first_seen)` 给本组自动 GTID 事务批量分配 GNO（[binlog_tc_log.cc:130-134](sql/binlog/binlog_tc_log.cc#L130-L134)、[binlog.cc:1277-1326](sql/binlog.cc#L1277-L1326)）；最后按队列顺序对每个 THD 调 `binlog->flush_thread_caches(head)`（[binlog_tc_log.cc:136-146](sql/binlog/binlog_tc_log.cc#L136-L146)）；
2. `flush_thread_caches()` 调用 `cache_mngr->flush()`；对每个已 finalize 的 cache，`binlog_cache_data::flush()` 先推进多线程复制依赖时钟（`m_dependency_tracker.step()` / `last_committed`），构造一个 `Binlog_event_writer` 并调用 `MYSQL_BIN_LOG::write_transaction()`（[binlog.cc:7105-7120](sql/binlog.cc#L7105-L7120)、[binlog.cc:2090-2171](sql/binlog.cc#L2090-L2171)）；
3. `write_transaction()`（[binlog.cc:1342-1498](sql/binlog.cc#L1342-L1498)）：
   - `m_dependency_tracker.get_dependency()` 取 `last_committed / sequence_number`（[binlog.cc:1354-1357](sql/binlog.cc#L1354-L1357)）；
   - 计算 `immediate_commit_timestamp / original_commit_timestamp`（[binlog.cc:1372-1412](sql/binlog.cc#L1372-L1412)）与 `immediate/original_server_version`（[binlog.cc:1414-1453](sql/binlog.cc#L1414-L1453)）；
   - 构造 `Gtid_log_event`，用 `set_trx_length_by_cache_size(cache 长度, 是否校验, 事件个数)` 填好 `transaction_length`（[binlog.cc:1454-1463](sql/binlog.cc#L1454-L1463)），先 `gtid_event.write(writer)`（[binlog.cc:1476](sql/binlog.cc#L1476)）；
   - 再 `write_cache(thd, cache_data, writer)` 把 cache 里的全部事件字节拷贝到 writer（[binlog.cc:1483](sql/binlog.cc#L1483)、[binlog.cc:6379-6419](sql/binlog.cc#L6379-L6419)）→ `do_write_cache()` → `cache->copy_to(writer)`（[binlog.cc:6271-6295](sql/binlog.cc#L6271-L6295)）；
4. **`Binlog_event_writer`：落文件时的“定稿器”**（[binlog.cc:1055-1170](sql/binlog.cc#L1055-L1170)）。类注释列出它在拷贝时固定三件事：`end_log_pos` 回填、校验和计算、长度加上校验和字节数（[binlog.cc:1066-1070](sql/binlog.cc#L1066-L1070)）：
   - `update_header()`：读出 header 中的 `data_written`，`end_log_pos += event_len`；若开校验，把 header 里的长度改成 `event_len + 4`、`end_log_pos += 4`；把 `end_log_pos` 写到 `LOG_POS_OFFSET`；把 header 计入 CRC（[binlog.cc:1100-1116](sql/binlog.cc#L1100-L1116)）；
   - `write()`：先攒够 19 字节头再写头，随后按 `event_len` 逐块写正文并滚动更新 CRC；写完正文后追加 4 字节 CRC 并重置校验状态（[binlog.cc:1118-1165](sql/binlog.cc#L1118-L1165)）。

**第三步：leader 把整组字节刷出**

- FLUSH 队列全部事务写完后，leader 调 `flush_cache_to_file(&flush_end_pos)`：`m_binlog_file->flush()` 把缓冲交给操作系统，并记录 `flush_end_pos`（[binlog.cc:7314-7322](sql/binlog.cc#L7314-L7322)）；
- 接着触发 `after_flush` 钩子；当 `sync_binlog != 1` 时，此时就可以提前 `update_binlog_end_pos()` 让 dump 线程开始发送（`sync_binlog=1` 时则等 SYNC 完成后再更新，见 §5.3）（[binlog.cc:7613-7634](sql/binlog.cc#L7613-L7634)）；
- 刷盘失败走 `handle_binlog_flush_or_sync_error()`（[binlog.cc:7482-7528](sql/binlog.cc#L7482-L7528)）：按 `binlog_error_action` 处理——默认 `ABORT_SERVER` 直接终止进程，否则 `IGNORE_ERROR` 关闭 binlog 并继续运行（变量默认值 [sys_vars.cc:2417-2423](sql/sys_vars.cc#L2417-L2423)）。

### 5.3 组提交三阶段

> **一句话理解**：`ordered_commit()` 把“同时到达的提交”排成一条传菜带：第一个进队的线程成为 **leader**，其余是 **follower**；leader 依次担任 FLUSH / SYNC / COMMIT 三个阶段的队长，每完成一段就换一把锁（`LOCK_log → LOCK_sync → LOCK_commit → LOCK_after_commit`）把下一批线程放进来，最后叫醒所有 follower 一起返回。

**核心函数：`MYSQL_BIN_LOG::ordered_commit()`（[binlog.cc:7530-7846](sql/binlog.cc#L7530-L7846)）**

先看它用到的“舞台”：`MYSQL_BIN_LOG` 里的几把锁（`LOCK_log` 保护写文件、`LOCK_sync` 保护 fsync、`LOCK_commit` 保护引擎提交顺序、`LOCK_after_commit` 保护 after_commit 钩子，[binlog.h:115-172](sql/binlog.h#L115-L172)）；`Commit_stage_manager` 的四个队列 `BINLOG_FLUSH_STAGE / SYNC_STAGE / COMMIT_STAGE / AFTER_COMMIT_STAGE`（外加复制专用 `COMMIT_ORDER_FLUSH_STAGE`，[rpl_commit_stage_manager.h:166-172](sql/rpl_commit_stage_manager.h#L166-L172)）；每个线程通过 `next_to_commit` 串成队列（[binlog.cc:7184](sql/binlog.cc#L7184)）。

| 阶段 | 锁的接力 | leader 做什么 | 源码 |
| --- | --- | --- | --- |
| ① 领票据 + FLUSH | 入队前先领票；进入 `LOCK_log` | `assign_ticket()` 领 BGC 票据；`process_flush_stage_queue()` 刷整组 cache（含 `ha_flush_logs`、分配 GTID）；`flush_cache_to_file()`；`after_flush` 钩子；`sync_binlog!=1` 时更新 `binlog_end_pos` | [binlog.cc:7536](sql/binlog.cc#L7536)、[binlog.cc:7582-7634](sql/binlog.cc#L7582-L7634) |
| ② SYNC | 释放 `LOCK_log`，拿 `LOCK_sync` | 可选地等待组变大（`binlog_group_commit_sync_delay / sync_no_delay_count`）；`sync_binlog_file(false)`；`sync_binlog==1` 时用本组最后的位点更新 `binlog_end_pos` | [binlog.cc:7652-7698](sql/binlog.cc#L7652-L7698) |
| ③ COMMIT | 释放 `LOCK_sync`，拿 `LOCK_commit` | `call_after_sync_hook()`（半同步等钩子）；`process_commit_stage_queue()` 让引擎逐个提交并把 GTID 记入 `gtid_executed` | [binlog.cc:7720-7754](sql/binlog.cc#L7720-L7754)、[binlog.cc:7178-7241](sql/binlog.cc#L7178-L7241) |
| ④ AFTER_COMMIT | 释放 `LOCK_commit`，拿 `LOCK_after_commit` | `process_after_commit_stage_queue()` 依次执行 `after_commit` 钩子 | [binlog.cc:7759-7774](sql/binlog.cc#L7759-L7774)、[binlog.cc:7250-7270](sql/binlog.cc#L7250-L7270) |
| 收尾 | 全部释放 | `signal_done()` 叫醒 follower；`finish_commit()`；按需 `rotate() → auto_purge()` | [binlog.cc:7785-7840](sql/binlog.cc#L7785-L7840) |

**leader / follower 的交接**：线程进入某阶段时调 `change_stage()` → `Commit_stage_manager::enroll_for()`（[binlog.cc:7278-7304](sql/binlog.cc#L7278-L7304)、[rpl_commit_stage_manager.cc:238-424](sql/rpl_commit_stage_manager.cc#L238-L424)）。`enroll_for()` 把线程追加到该阶段队列并返回 `leader` 布尔值：队列原本为空则是 leader；否则是 follower，会在队列条件变量上等整组完成后由 `signal_done()`（[rpl_commit_stage_manager.cc:500-515](sql/rpl_commit_stage_manager.cc#L500-L515)）唤醒，然后走 `finish_commit()` 返回。源码里还能看到各阶段的名字表 `g_stage_name[] = {"FLUSH", "SYNC", "COMMIT", "AFTER_COMMIT", "COMMIT_ORDER_FLUSH"}`（[binlog.cc:7274-7275](sql/binlog.cc#L7274-L7275)）。

**几个关键细节**

- **`binlog_group_commit_sync_delay` / `..._no_delay_count`**：只在“本次 SYNC 确实要 fsync”且队列非空时生效，leader 调 `Commit_stage_manager::wait_count_or_timeout()` 睡一会儿等队列长到 `no_delay_count` 个或超时 `sync_delay` 微秒（[binlog.cc:7667-7671](sql/binlog.cc#L7667-L7671)、[rpl_commit_stage_manager.cc:456-477](sql/rpl_commit_stage_manager.cc#L456-L477)）；两个变量默认都是 0（上限 1 秒 / 10 万，[sys_vars.cc:1328-1345](sql/sys_vars.cc#L1328-L1345)）。这是用**微小延迟换更大组、摊薄 fsync** 的吞吐优化；
- **`sync_binlog` 语义**：`sync_binlog_file(bool force)` 里 `force || (sync_period && ++sync_counter >= sync_period)` 成立才 `m_binlog_file->sync()`（[binlog.cc:7327-7348](sql/binlog.cc#L7327-L7348)）；默认 `sync_binlog=1` 即每个提交组都 fsync（[sys_vars.cc:6294-6300](sql/sys_vars.cc#L6294-L6300)）；`sync_binlog=0` 时永远不做 fsync（依赖 OS 刷盘）。注意即使 `sync_binlog=0`，`sync_delay` 也按“每组都等”处理（注释 [binlog.cc:7659-7666](sql/binlog.cc#L7659-L7666)）。举例：`sync_binlog=3` 时 `sync_counter` 依次为 1、2、3——前两个提交组只写 Page Cache，第 3 个提交组才 `fsync` 并归零；`sync_binlog=1` 时每组的 `binlog_end_pos` 都在 fsync 之后才推进（[binlog.cc:7613](sql/binlog.cc#L7613)、[binlog.cc:7682-7698](sql/binlog.cc#L7682-L7698)）；
- **`binlog_order_commits`（默认 ON）**：为真时由 COMMIT 阶段的 leader 统一按 binlog 顺序调引擎提交、批量更新 `gtid_executed`（避免 GTID 出现空洞）；为假（且 Clone 不需要提交顺序）时，每个线程自己在 `finish_commit()` 里提交并各自更新 GTID（[binlog.cc:7722-7780](sql/binlog.cc#L7722-L7780)、[binlog.cc:7395-7403](sql/binlog.cc#L7395-L7403)、[sys_vars.cc:1748-1752](sql/sys_vars.cc#L1748-L1752)）；
- **`finish_commit()`**：无论 leader 还是 follower 离开 `ordered_commit()` 都走这里——完成引擎提交、`update_on_commit/update_on_rollback` 管理 GTID 所有权、按需 `dec_prep_xids()`、执行 `after_commit`，并只在 `CE_COMMIT_ERROR` 时返回错误（flush/sync 错误已由 leader 统一按 `binlog_error_action` 处理）（[binlog.cc:7370-7435](sql/binlog.cc#L7370-L7435)）；
- **`skip_commit`**：XA PREPARE 时 `commit_low=false`，COMMIT 阶段只更新 GTID、不在引擎里提交（[binlog.cc:7127-7160](sql/binlog.cc#L7127-L7160)、[binlog.cc:6807-6815](sql/binlog.cc#L6807-L6815)），详见 §5.4。

**完整时序图**

```mermaid
%%{init: {"theme":"base","themeVariables":{"actorBkg":"#e3f2fd","actorBorder":"#1565c0","actorTextColor":"#0d47a1","signalColor":"#455a64","signalTextColor":"#37474f","labelBoxBkgColor":"#fff8e1","labelBoxBorderColor":"#ef6c00","labelTextColor":"#5d4037","noteBkgColor":"#fff3e0","noteBorderColor":"#fb8c00","noteTextColor":"#5d4037","activationBkgColor":"#bbdefb","activationBorderColor":"#1565c0"},"sequence":{"mirrorActors":false,"actorMargin":34,"messageMargin":30,"boxMargin":10,"noteMargin":10,"wrap":true}}}%%
sequenceDiagram
    autonumber
    participant T as 事务线程 T1…Tn
    participant M as Commit_stage_manager
    participant FL as FLUSH leader
    participant F as binlog 文件
    participant SY as SYNC leader
    participant EN as InnoDB / 引擎
    participant GT as gtid_state

    rect rgb(240, 248, 255)
    Note over T,M: ① 领票入队（Bgc_ticket_manager 分配 ticket）
    T->>M: ordered_commit：assign_ticket() + enroll_for(BINLOG_FLUSH_STAGE)
    M-->>FL: 第一个入队者成为 leader，其余线程成为 follower 并休眠
    Note over FL,EN: ② FLUSH 阶段（leader 持有 LOCK_log）
    FL->>EN: 取空队列 + ha_flush_logs(true)：整组刷 prepare redo
    FL->>FL: assign_automatic_gtids_to_flush_group()：本组批量分配 GTID
    FL->>F: flush_thread_caches()：写 GTID 事件 + 拷 cache 字节
    F->>F: Binlog_event_writer：补 end_log_pos、长度 +4、CRC32
    FL->>F: flush_cache_to_file()：写入 Page Cache
    Note over FL,F: after_flush 钩子；sync_binlog≠1 时此刻就更新 binlog_end_pos
    end

    rect rgb(244, 250, 245)
    Note over SY,F: ③ SYNC 阶段（leader 换持 LOCK_sync）
    SY->>SY: 可选 wait_count_or_timeout(sync_delay / no_delay_count)
    SY->>F: sync_binlog_file()：sync_counter 到点才 fsync
    Note over SY,F: sync_binlog=1：用本组最后位点 update_binlog_end_pos()
    end

    rect rgb(255, 250, 242)
    Note over SY,GT: ④ COMMIT 阶段（leader 换持 LOCK_commit）
    SY->>EN: call_after_sync_hook() → process_commit_stage_queue()
    EN->>EN: 逐事务 finish_transaction_in_engines()：InnoDB 提交
    EN->>GT: update_commit_group()：本组 GTID 一次性进入 gtid_executed
    EN->>EN: 换持 LOCK_after_commit → process_after_commit_stage_queue()
    end

    rect rgb(243, 229, 245)
    Note over T,FL: ⑤ 收尾
    EN-->>T: signal_done() 唤醒 follower → finish_commit() 返回
    FL->>F: 若超 max_binlog_size / 强制：rotate() → auto_purge()
    end
```

#### 示例：三个并发事务的一次组提交

假设 T1、T2、T3 几乎同时执行 `COMMIT`，`sync_binlog=1`、GTID 开启、三者都只修改 InnoDB 表且互不冲突：

| 步骤 | 发生了什么 | 结果 |
| --- | --- | --- |
| 领票 / 入队 | T1 先 `enroll_for(BINLOG_FLUSH_STAGE)` 成为 FLUSH leader；T2、T3 随后入队成为 follower 并休眠 | 本组队列 = `[T1, T2, T3]` |
| FLUSH | T1 取空队列，`ha_flush_logs(true)` 一次刷 3 个事务的 prepare redo；批量分配 GTID 如 `:101`、`:102`、`:103`；按队列顺序写 GTID 事件 + cache 字节；`flush` 进 Page Cache，`flush_end_pos` 指向 3 笔事务之后 | 文件里顺序：`[GTID :101…XID][GTID :102…XID][GTID :103…XID]` |
| SYNC | T1 换持 `LOCK_sync`，一次 `fsync` 把 3 笔事务一起落盘，并用最后一笔的位点 `update_binlog_end_pos()` 通知 dump 线程 | 1 次 fsync 服务 3 个事务 |
| COMMIT | T1 换持 `LOCK_commit`：逐个 `finish_transaction_in_engines()` 让 3 个事务在 InnoDB 提交；`gtid_executed` 一次加入 `:101–:103`（不产生中间空洞）；跑 after_commit | 引擎提交顺序与 binlog 顺序一致 |
| 唤醒 | `signal_done()` 广播，T2、T3 醒来各自走 `finish_commit()` 返回 | 3 个客户端几乎同时收到成功 |

如果 `binlog_group_commit_sync_delay=1000`（1ms），T1 在 SYNC 前可能再等最多 1ms，把稍后到达的 T4、T5 也并进这一组一起 `fsync`（除非队列先达到 `binlog_group_commit_sync_no_delay_count` 个，[rpl_commit_stage_manager.cc:456-477](sql/rpl_commit_stage_manager.cc#L456-L477)）。

**trunk 的新增：BGC 票据（`Bgc_ticket_manager`）**

从 26.10.0 源码看，组提交在原有“队列 + leader”模型之外，多了一套**票据（ticket）**机制（`sql/binlog/group_commit/`）：

- `Bgc_ticket_manager` 是单例（[bgc_ticket_manager.h:45-103](sql/binlog/group_commit/bgc_ticket_manager.h#L45-L103) 的类文档），维护 `front ticket`（当前处理窗口）、`back ticket`（接受分配的票据）、待处理票据的会话数队列 `m_sessions_per_ticket`（[bgc_ticket_manager.h:367-385](sql/binlog/group_commit/bgc_ticket_manager.h#L367-L385)），并发票据上限 `max_concurrent_tickets = 1024`（[bgc_ticket_manager.h:223-227](sql/binlog/group_commit/bgc_ticket_manager.h#L223-L227)）；
- 每个事务进入 `ordered_commit()` 第一件事就是 `binlog_group_commit_ctx().assign_ticket()`（[binlog.cc:7536](sql/binlog.cc#L7536)）：向票据管理器申请一个 `BgcTicket`（`assign_session_to_ticket()`，[rpl_context.cc:255-262](sql/rpl_context.cc#L255-L262)）；
- 排队入阶段时，`Commit_stage_manager::append_to()` 会先 `wait_for_ticket_turn()` 等自己的票据轮到 `front`（[rpl_commit_stage_manager.cc:186-236](sql/rpl_commit_stage_manager.cc#L186-L236)）；处理完成后 `update_ticket_manager()` / `signal_end_of_ticket()` 推进票据窗口（[rpl_commit_stage_manager.cc:517-555](sql/rpl_commit_stage_manager.cc#L517-L555)）；
- 票据编号还可以写进 GTID 事件尾部（`commit_group_ticket` 8 字节，[log_event.cc:13718-13721](sql/log_event.cc#L13718-L13721)）；`Commit_stage_manager` 里也有专门面向复制 applier 的票据轮次判断 `is_ticket_on_its_turn_and_back_ticket_incremented()`（[rpl_commit_stage_manager.cc:167-184](sql/rpl_commit_stage_manager.cc#L167-L184)），用于辅助多线程复制按组对齐提交；
- 复制线程还有一条复制的“第 0 阶段”：`Commit_order_manager::wait_for_its_turn_before_flush_stage()` 让 applier 线程按 relay log 顺序进入 FLUSH 阶段（[binlog.cc:7557-7572](sql/binlog.cc#L7557-L7572)）；它与 binlog 普通事务在 FLUSH 队列里相遇时由 `enroll_for()` 里复杂的“leader 交接”逻辑处理（[rpl_commit_stage_manager.cc:238-300](sql/rpl_commit_stage_manager.cc#L238-L300)）。

> 票据体系的核心目标是**在组提交队列之外，给会话一个可等待、可对齐的“组号”**：既用于把大量并发提交合并成更稳定的组，也让“哪些会话属于同一批”在 GTID 事件里可观测。原有三阶段（FLUSH → SYNC → COMMIT）与 leader/follower 模型本身没有改变。

### 5.4 与 InnoDB 2PC 的配合

> **一句话理解**：只要 `log_bin` 和 InnoDB 同时开启，`MYSQL_BIN_LOG` 就是事务协调者（TC）：两阶段提交的第一阶段（引擎 prepare）在写入 binlog **之前**完成，但 InnoDB 的 prepare redo 被刻意“先不刷盘”，等组提交 FLUSH 阶段**先整组刷 redo、再写 binlog、再 fsync binlog**；第二阶段（引擎 commit）在 binlog fsync 之后才发生。这样无论在哪里崩溃，都可以用 binlog 里“XID 是否完整出现”来二选一地裁决。

**准备阶段：引擎写 prepare 记录但不刷盘**

- `MYSQL_BIN_LOG::prepare()` 委托给 `Binlog_tc_log::prepare()`（[binlog.cc:6776-6779](sql/binlog.cc#L6776-L6779)、[binlog_tc_log.cc:44-70](sql/binlog/binlog_tc_log.cc#L44-L70)）：它先把 `thd->durability_property` 设为 `HA_IGNORE_DURABILITY`，再调用 `ha_prepare_low(thd, all)`；
- 注释说明了原因（[binlog_tc_log.cc:49-58](sql/binlog/binlog_tc_log.cc#L49-L58)）：prepare 记录**不在 prepare 时单独刷 redo**，而是等到组提交 FLUSH 阶段，在写 binlog 之前统一 `ha_flush_logs(true)` 刷一批 prepare redo——这样 redo fsync 也享受组提交的批量收益，同时保证“binlog 落盘时，对应的 redo prepare 已经落盘”；
- `binlog_prepare` 本身只记录一次 commit parent（`store_commit_parent(m_dependency_tracker.get_max_committed_timestamp())`，[binlog.cc:2255-2262](sql/binlog.cc#L2255-L2262)）。

**FLUSH 阶段：先 redo，后 binlog**

`Binlog_tc_log::fetch_and_process_flush_stage_queue()` 在取空 FLUSH 队列后、写 binlog 前调用 `ha_flush_logs(true)`（[binlog_tc_log.cc:72-112](sql/binlog/binlog_tc_log.cc#L72-L112)，关键注释 [binlog_tc_log.cc:97-103](sql/binlog/binlog_tc_log.cc#L97-L103)）；随后 leader 才在 `process_flush_stage_queue()` 里把整组 cache 写入 binlog 文件（§5.3）。

**COMMIT 阶段：binlog 落盘后引擎才提交**

- SYNC 阶段 `sync_binlog=1` 时 binlog 已 fsync；COMMIT 阶段 leader 在 `process_commit_stage_queue()` 中对每个事务调用 `finish_transaction_in_engines(head, all, false)`（[binlog.cc:7213-7217](sql/binlog.cc#L7213-L7217)）；
- `Binlog_tc_log::finish_transaction_in_engines()` 仅在 `m_flags.commit_low` 为真时调 `trx_coordinator::commit_in_engines(thd, all, run_after_commit)`（InnoDB 写 commit 并刷 redo 提交记录，[binlog_tc_log.cc:166-175](sql/binlog/binlog_tc_log.cc#L166-L175)）；
- 注意 `init_thd_variables()` 把 `commit_low` 设为 `!skip_commit`（[binlog.cc:7141-7148](sql/binlog.cc#L7141-L7148)）：普通事务 `skip_commit=false`，XA PREPARE 时 `skip_commit=true`——这就是“XA prepare 只写 binlog、不在引擎提交”的开关。

**XA 事务的额外两步**

- **XA PREPARE**：`Binlog_tc_log::prepare()` 在 `ha_prepare_low()` 成功后，若 `all && is_xa_prepare(thd)`，直接调用 `binlog->commit(thd, true)`，让 `XA_PREPARE_LOG_EVENT` 走一次组提交写进 binlog（[binlog_tc_log.cc:65-67](sql/binlog/binlog_tc_log.cc#L65-L67)）；`MYSQL_BIN_LOG::commit()` 中 `skip_commit = is_loggable_xa_prepare(thd)`（[binlog.cc:6815](sql/binlog.cc#L6815)），并给 trx cache finalize 补 `XA END` + `XA_PREPARE_LOG_EVENT`（[binlog.cc:6928-6954](sql/binlog.cc#L6928-L6954)）；完成后 `xid_state->set_binlogged()` 并跑 `after_commit` 钩子（[binlog.cc:7072-7079](sql/binlog.cc#L7072-L7079)）；
- **XA COMMIT / XA ROLLBACK**：`write_xa_to_cache()` 先写一条 `Query_log_event`（SQL 文本为 `XA COMMIT <xid>` 或 `XA ROLLBACK <xid>`）进 cache（[binlog.cc:2266-2292](sql/binlog.cc#L2266-L2292)），再走正常提交让引擎完成最终提交/回滚；
- **轮转前要等 prepare 结束**：`new_file_impl()` 开头 `wait_for_prep_xids()`（[binlog.cc:5425-5433](sql/binlog.cc#L5425-L5433)、[binlog.cc:5353-5373](sql/binlog.cc#L5353-L5373)），保证一个 XA 事务的 prepare 与后续不会横跨两个 binlog 文件。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":23,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":26,"rankSpacing":46,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    subgraph TM["正常提交时间线（同一事务，binlog 为协调者）"]
        direction LR
        P["① prepare<br/><small>InnoDB 写 prepare redo 到 log buffer<br/>HA_IGNORE_DURABILITY：暂不刷盘</small>"]:::action
        FL["② FLUSH<br/><small>ha_flush_logs(true)：整组刷 prepare redo<br/>写 GTID 事件 + cache 字节到 binlog</small>"]:::key
        SY["③ SYNC<br/><small>sync_binlog=1 → fsync binlog<br/>binlog 至此完整持久</small>"]:::key
        CM["④ COMMIT<br/><small>InnoDB 写 commit redo 并返回<br/>GTID 记入 gtid_executed</small>"]:::action
        OK(["COMMIT 返回成功"]):::startEnd
        P --> FL --> SY --> CM --> OK
    end
    subgraph RC["崩溃点与恢复裁决（只看 binlog 里本事务 XID 是否完整）"]
        direction LR
        CA["崩溃点 A：prepare 之前<br/><small>redo 无 prepare 记录</small>"]:::danger --> RA["无事务可裁决"]:::muted
        CB["崩溃点 B：prepare 之后、binlog 完整落盘之前<br/><small>XID 不在扫描列表</small>"]:::danger --> RB["回滚 prepared 事务<br/>截断 binlog 残尾"]:::muted
        CC["崩溃点 C：binlog 落盘后、引擎提交之前<br/><small>XID 在扫描列表</small>"]:::danger --> RCC["提交 prepared 事务"]:::muted
    end
    P -.-> CA
    FL -.-> CB
    SY -.-> CC
    CM -.-> CC
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
    classDef muted fill:#eceff1,stroke:#78909c,color:#37474f,stroke-width:1.2px;
    style TM fill:#f4faf5,stroke:#81c784,stroke-width:1.2px;
    style RC fill:#fff5f5,stroke:#e57373,stroke-width:1.2px;
```

> 图中三个崩溃点的裁决规则就是 2PC 恢复的全部：**binlog 里 XID 完整 = 提交，否则回滚**。具体实现见 §6.3 与 §8.3。

#### 示例：XID 4218903 的两次崩溃

- **崩溃在 binlog 写入之前**：`COMMIT` 已进入 prepare，但 FLUSH 阶段的 `ha_flush_logs(true)` 还没执行（或还没刷盘）。重启后要么完全看不到这笔事务，要么 InnoDB 里有一笔 prepared 的 XID 4218903；`Binlog_recovery` 扫描最后一个 binlog 时找不到它的 XID → `ha_recover()` 让 InnoDB **回滚**它。
- **崩溃在 binlog fsync 之后、COMMIT 阶段之前**：InnoDB 里 4218903 仍是 prepared 状态；最后一个 binlog 里已经有完整事务（`GTID → Table_map → Update_rows → XID 4218903`）。`Binlog_recovery` 把 4218903 收进 `m_internal_xids`，并让 `m_valid_pos` 越过这笔完整事务；`ha_recover()` 看到它在列表里 → 让 InnoDB **提交**它。此时客户端虽然没收到 `COMMIT` 成功（连接已断），但这笔事务按 binlog 的裁决已经提交——这就是“以 binlog 为真相来源”的含义。

### 5.5 唤醒与复制发送

> **一句话理解**：写端每推进一次“可读位置”就 `signal_update()` 广播给等待者；dump 线程平时在 `update_cond` 上等 `binlog_end_pos` 前进，被唤醒后按位点读事件发给副本，读到活动文件末尾就继续等（空闲时发心跳），读到文件末尾的 `Rotate` 就切到 index 里的下一个文件。

**写端如何通知“有新日志了”**

- `MYSQL_BIN_LOG` 用 `atomic_binlog_end_pos` 记录当前可读的末尾（[binlog.h:174](sql/binlog.h#L174)），`update_binlog_end_pos()` 更新它并 `signal_update()` 广播 `update_cond`（[binlog.cc:7971-7995](sql/binlog.cc#L7971-L7995)）；带 `file/pos` 的重载只在“该文件仍是活动文件且 pos 更大”时推进（[binlog.cc:7989-7995](sql/binlog.cc#L7989-L7995)）；
- 触发点在 §5.3：`sync_binlog=1` 时在 SYNC 成功后更新，否则在 FLUSH 后更新（[binlog.cc:7613](sql/binlog.cc#L7613)、[binlog.cc:7631](sql/binlog.cc#L7631)、[binlog.cc:7682-7698](sql/binlog.cc#L7682-L7698)）；
- 等待者用 `MYSQL_BIN_LOG::wait_for_update()` / 带超时版本在 `update_cond` 上睡眠（[binlog.cc:6429-6443](sql/binlog.cc#L6429-L6443)）。

**dump 线程：`Binlog_sender`（[rpl_binlog_sender.cc](sql/rpl_binlog_sender.cc)）**

- `Binlog_sender::run()`（[rpl_binlog_sender.cc:386-495](sql/rpl_binlog_sender.cc#L386-L495)）：用 `File_reader`（`Basic_binlog_file_reader<Binlog_ifile, Binlog_event_data_istream, Binlog_event_object_istream, Event_allocator>` 的特化，带校验开关与按 `max_allowed_packet` 计算的最大事件长度，[rpl_binlog_sender.h:48-52](sql/rpl_binlog_sender.h#L48-L52)、[rpl_binlog_sender.cc:391-394](sql/rpl_binlog_sender.cc#L391-L394)）打开 index 里给定的起始文件；先发一个 `fake_rotate_event()`（把当前文件名/位点告知副本，[rpl_binlog_sender.cc:1028](sql/rpl_binlog_sender.cc#L1028)），再 `send_binlog()`；一个文件发完后从 index 找下一个文件（`find_next_log()`，[rpl_binlog_sender.cc:433-460](sql/rpl_binlog_sender.cc#L433-L460)），`start_pos` 重置为 `BIN_LOG_HEADER_SIZE(4)`；
- `send_binlog()`（[rpl_binlog_sender.cc:497-535](sql/rpl_binlog_sender.cc#L497-L535)）：先发 FDE（`send_format_description_event()` 读文件里的 FDE 并缓存给后续解码用，[rpl_binlog_sender.cc:1106](sql/rpl_binlog_sender.cc#L1106)），按需检查 `Previous_gtids`，然后 `seek` 到副本请求的位置，循环“取当前可读末尾 → `send_events()`”；
- `get_binlog_end_pos()`（[rpl_binlog_sender.cc:537-564](sql/rpl_binlog_sender.cc#L537-L564)）：活动文件用 `mysql_bin_log.get_binlog_end_pos()` 做上界；读到末尾就 `wait_new_events()` 等待更新或按心跳周期发 `HEARTBEAT_LOG_EVENT(_V2)`（[rpl_binlog_sender.cc:770-848](sql/rpl_binlog_sender.cc#L770-L848)、[rpl_binlog_sender.cc:566-571](sql/rpl_binlog_sender.cc#L566-L571)）；非活动文件读到文件尾即结束；
- `read_event()`（[rpl_binlog_sender.cc:1232-1285](sql/rpl_binlog_sender.cc#L1232-L1285)）从 reader 读一条原始事件数据发走；FDE 之外的控制事件（心跳等）不会写进 binlog 文件，而是由 sender 直接构造发送。

**副本侧（点到为止）**

副本收到事件流后先写 relay log，再由 applier 重放。GTID 开启时，applier 在 `Gtid_log_event::do_apply_event()`（[log_event.cc:13735](sql/log_event.cc#L13735)）里检查该 GTID 是否已在本机 `gtid_executed` 中：已执行则整笔事务直接跳过（“GTID skipping”），未执行才真正应用。binlog 侧的“幂等”主要就落在这道事务级闸门上。

---

## 6. 如何安全地清除 Binlog

> **一句话理解**：Redo 的回收靠 checkpoint（“我自己的页都刷完了”），而 Binlog 能不能删，取决于**外面的消费者**——文件要**过期**、**不是当前活动文件**、**没有 dump 线程/复制线程还在读它**，才能删；删除顺序还得保证**索引文件和磁盘文件不会互相打架**。另外，“清除”还有一层含义：崩溃后把最后一个文件里**没写完的事务残尸截掉**。

### 6.1 什么时候可以删：过期策略与消费者约束

> **一句话理解**：Binlog 只按**时间**过期（默认 30 天），不按容量强删；自动清理发生在**启动时**和**每次轮转后**；碰到活动文件或正在被读的文件就立刻停手，绝不越过它们删后面的文件。

**过期判定**：

- `binlog_expire_logs_seconds`：Binlog 保留秒数，默认 `2592000`（30 天），设为 0 表示不按时间过期（[sys_vars.cc:2198-2205](sql/sys_vars.cc#L2198-L2205)）；
- `binlog_expire_logs_auto_purge`：是否允许自动清理，默认 `true`（[sys_vars.cc:2208-2215](sql/sys_vars.cc#L2208-L2215)）；
- `calculate_auto_purge_lower_time_bound()` 把“当前时间 − 保留秒数”换算成过期阈值 `purge_time`（[binlog.cc:271-289](sql/binlog.cc#L271-L289)）；`check_auto_purge_conditions()` 在“自动清理关闭”或“保留秒数为 0”时直接跳过（返回 true 表示无需清理，[binlog.cc:297-306](sql/binlog.cc#L297-L306)）。

**自动清理的两个时机**：

1. **服务器启动**：`auto_purge_at_server_startup()`（[binlog.cc:6091-6098](sql/binlog.cc#L6091-L6098)）；
2. **每次轮转成功后**：`ordered_commit()` 末尾的 `rotate()` 只在真正切了文件时才把 `*check_purge` 置真（[binlog.cc:6073-6089](sql/binlog.cc#L6073-L6089)），随后调用 `auto_purge()`（调用点 [binlog.cc:7833-7839](sql/binlog.cc#L7833-L7839)）；`FLUSH LOGS` 走 `rotate_and_purge()`，同样在轮转成功后触发清理（[binlog.cc:6163-6193](sql/binlog.cc#L6163-L6193)）。

`auto_purge()`（[binlog.cc:6103-6149](sql/binlog.cc#L6103-L6149)）在清理前做了两件保护性动作：获取共享 backup 锁（备份/克隆进行中时跳过清理，避免删掉它们正需要的文件，[binlog.cc:6124-6137](sql/binlog.cc#L6124-L6137)），以及 `ha_flush_logs()` 把引擎里最后一个事务刷完（[binlog.cc:6143-6148](sql/binlog.cc#L6143-L6148)），然后才 `purge_logs_before_date(purge_time, true)`。

**手动清理**：`PURGE BINARY LOGS TO 'xxx' / BEFORE '时间'` 走 `purge_logs()` / `purge_logs_before_date()`；`RESET BINARY LOGS AND GTIDS` 走 `reset_logs()`（[binlog.cc:4860](sql/binlog.cc#L4860)）清空重来。手动清理失败时会给客户端更详细的 warning（如“文件正在被复制线程使用”，见 [binlog.cc:5091-5107](sql/binlog.cc#L5091-L5107)、[binlog.cc:5249-5255](sql/binlog.cc#L5249-L5255)）。

**两条硬约束（碰到就停）**：

- **活动文件不能删**：正在写的那个 binlog（`is_active()`，[binlog.cc:5326-5328](sql/binlog.cc#L5326-L5328)）永远不能被删；
- **正在被读的文件不能删**：dump 线程等在 `Log_info` 上登记了自己正在读的文件（`register_log_info / unregister_log_info`，[binlog.cc:6226-6236](sql/binlog.cc#L6226-L6236)），`log_in_use()` 统计还有多少线程正持有它（[binlog.cc:6238-6246](sql/binlog.cc#L6238-L6246)、[binlog_index.cc:736-752](sql/binlog_index.cc#L736-L752)）。清理是从最老的文件往后扫的，**一旦撞上 active 或 in-use 的文件就 break**（[binlog.cc:5089-5107](sql/binlog.cc#L5089-L5107)、[binlog.cc:5216-5255](sql/binlog.cc#L5216-L5255)）——绝不会跳过它去删更新的文件（否则时间轴就断了）。

| 约束 | 检查函数 | 来源 |
| --- | --- | --- |
| 时间过期 | `st_mtime < purge_time` | [binlog.cc:5244-5260](sql/binlog.cc#L5244-L5260) |
| 非活动文件 | `is_active(log_info.log_file_name)` | [binlog.cc:5326-5328](sql/binlog.cc#L5326-L5328) |
| 无读者 | `log_in_use(...)` | [binlog.cc:6238-6246](sql/binlog.cc#L6238-L6246) |
| 自动清理开关/窗口 | `check_auto_purge_conditions()` | [binlog.cc:297-306](sql/binlog.cc#L297-L306) |
| 备份保护 | 共享 backup 锁 | [binlog.cc:6124-6137](sql/binlog.cc#L6124-L6137) |

> 与 Redo 的容量回收不同：`max_binlog_size` 只触发**轮转**，不会为了让磁盘占用回到某个值而删除还没过期的文件。需要更短的保留期就调小 `binlog_expire_logs_seconds` 或手动 `PURGE`；需要保底备份窗口时，删除前务必确认全量备份/副本已经不再需要这些 binlog（否则 PITR 链会断）。

### 6.2 Purging：先从索引文件删，再从磁盘删

> **一句话理解**：purge 的顺序是“**先登记待删清单 → 崩溃安全地重写索引（把待删文件从清单里去掉）→ 最后才逐个删磁盘文件**”。这样无论在哪一步断电，都不会出现“索引里已经没有、但文件还被别人用”或者“索引还指向一个已删文件”的撕裂状态。

`MYSQL_BIN_LOG::purge_logs()`（[binlog.cc:5051-5172](sql/binlog.cc#L5051-L5172)）的四步：

1. **定位与登记**：锁 index；`find_log_pos(to_log)` 确认目标文件在索引里，并记下它之前的文件数量 `no_of_log_files_to_purge`（[binlog.cc:5062-5075](sql/binlog.cc#L5062-L5075)）；打开专门记录“本次待删文件”的 `purge_index_file`（[binlog.cc:5077-5080](sql/binlog.cc#L5077-L5080)）；
2. **扫描并避开消费者**：从索引头开始逐项检查，遇到活动文件或 in-use 文件立即停止；其余文件把文件名登记进 `purge_index_file`（`register_purge_index_entry()`，[binlog.cc:5110-5115](sql/binlog.cc#L5110-L5115)），随后 `sync_purge_index_file()` 把这个待删清单刷盘（[binlog.cc:5123-5126](sql/binlog.cc#L5123-L5126)）；
3. **先改索引**：`remove_logs_outside_range_from_index()` 把要保留的文件段复制到 crash-safe 文件、然后原子替换 index（[binlog.cc:5129-5133](sql/binlog.cc#L5129-L5133)、[binlog_index.cc:684-724](sql/binlog_index.cc#L684-L724)、[binlog_index.cc:546-682](sql/binlog_index.cc#L546-L682)）；随后重新计算 `gtid_state->lost_gtids`（`init_gtid_sets()`，[binlog.cc:5135-5144](sql/binlog.cc#L5135-L5144)），让 GTID 自动定位知道“这些 GTID 已经被清掉了”；
4. **再删文件**：`purge_index_entry()` 读回 `purge_index_file` 里的待删清单，对每个文件**再次确认它已经不在索引里**（`find_log_pos()` 返回 `LOG_INFO_EOF`），然后才 `mysql_file_delete()` 真正删盘（[binlog.cc:5150-5157](sql/binlog.cc#L5150-L5157)、[binlog_index.cc:881-990](sql/binlog_index.cc#L881-L990)）。

#### 示例：索引里有 5 个文件，为什么只删掉 1 个

`binlog.index` 依次列出 `binlog.000001 … binlog.000005`，假设：

- 当前活动文件是 `binlog.000005`；
- `binlog.000001` 与 `binlog.000002` 的 mtime 都早于 `purge_time`；
- 副本的 dump 线程正读到 `binlog.000002`，`log_in_use("binlog.000002")` 返回 1。

`purge_logs_before_date()` 从最老文件向后扫描（[binlog.cc:5216-5262](sql/binlog.cc#L5216-L5262)）：

| 文件 | mtime < purge_time？ | 有人在读？ | 处理 |
| --- | --- | --- | --- |
| binlog.000001 | 是 | 否 | 记为候选 `to_log=binlog.000001` |
| binlog.000002 | 是 | **是（dump 线程）** | `break`：不再往后看 |
| binlog.000003–000005 | — | — | 不参与本次清理 |

最终只对 `binlog.000001` 调用 `purge_logs(to_log, included=true, ...)`：先登记并重写 index，再删盘。清理前后：

```text
binlog.index（前）: binlog.000001 / binlog.000002 / binlog.000003 / binlog.000004 / binlog.000005
binlog.index（后）: binlog.000002 / binlog.000003 / binlog.000004 / binlog.000005
磁盘              : 删除 binlog.000001  ← 顺序是“先更新 index，后删文件”
```

等 dump 线程切到 `binlog.000003` 之后，`binlog.000002` 才会在后续清理里被删掉。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":31,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":26,"rankSpacing":42,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    subgraph T0["① 触发"]
        direction LR
        T1["启动<br/><small>auto_purge_at_server_startup()</small>"]:::action
        T2["轮转后 / FLUSH LOGS<br/><small>auto_purge()</small>"]:::action
        T3["手动<br/><small>PURGE BINARY LOGS …</small>"]:::action
    end
    subgraph T1G["② 筛选：只删过期且没人用的最老连续段"]
        direction TB
        C1{"auto 模式：开关开且保留秒数 &gt; 0？"}:::decision
        C2["purge_time = now − binlog_expire_logs_seconds<br/><small>auto：取共享 backup 锁 + ha_flush_logs()</small>"]:::key
        C3["沿 binlog.index 从老到新扫描<br/><small>st_mtime &lt; purge_time 才作为候选</small>"]:::action
        C4{"活动文件 / log_in_use？"}:::decision
        C1 -->|"是"| C2 --> C3 --> C4
    end
    subgraph T2G["③ 删除：先元数据、后文件"]
        direction TB
        D1["登记待删清单 purge_index_file<br/><small>register_purge_index_entry + fsync</small>"]:::action
        D2["crash-safe 重写 binlog.index<br/><small>remove_logs_outside_range_from_index（tmp + rename）</small>"]:::key
        D3["重算 gtid_state->lost_gtids"]:::key
        D4["purge_index_entry<br/><small>再次确认不在索引 → mysql_file_delete</small>"]:::danger
        D1 --> D2 --> D3 --> D4
    end
    DONE(["清理结束"]):::startEnd
    T1 --> C1
    T2 --> C1
    T3 --> C3
    C1 -->|"否：跳过 auto 清理"| DONE
    C4 -->|"是：立即停，绝不越过它"| DONE
    C4 -->|"否：记下候选 to_log"| C3
    C3 -->|"扫到候选末尾 / 下一个不满足"| D1
    D4 --> DONE
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef decision fill:#fff8e1,stroke:#ef6c00,color:#e65100,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
    style T0 fill:#f4faf5,stroke:#81c784,stroke-width:1.2px;
    style T1G fill:#f4f8fd,stroke:#64b5f6,stroke-width:1.2px;
    style T2G fill:#fffaf2,stroke:#ffb74d,stroke-width:1.2px;
```

**按日期清理的包装**：`purge_logs_before_date(purge_time, auto_purge)`（[binlog.cc:5199-5302](sql/binlog.cc#L5199-L5302)）先锁 index 顺着索引统计“mtime 早于 `purge_time` 且没人用”的连续区间，记下最后一个候选 `to_log`，再一次性调用 `purge_logs(to_log, included=true, ...)`；中途遇到活动/在用文件就停，并在手动模式下给出 `ER_WARN_PURGE_LOG_IN_USE` 等告警（[binlog.cc:5264-5292](sql/binlog.cc#L5264-L5292)）。

**为何安全**：每一步都是“**先写新状态、后做不可逆动作**”——待删清单先落盘，索引先原子替换，最后才删文件。即使第 3 步之后、第 4 步之前崩溃，结果也只是磁盘上多出几个已经不在 `binlog.index` 里的文件（索引才是权威清单）；绝不会反过来“索引还在、文件没了”。

### 6.3 崩溃恢复：把没写完的事务截掉

> **一句话理解**：服务器启动时会看**最后一个 binlog 文件** FDE 里的 `LOG_EVENT_BINLOG_IN_USE_F`：如果还在，说明上次是崩溃退出。于是 `Binlog_recovery` 从文件头扫一遍，只把 `m_valid_pos` 推进到“事务边界”之后；扫完后用收集到的 XID 列表调 `ha_recover()` 裁决引擎里的 prepare 事务，最后把文件**截到 `m_valid_pos`** 并清掉 in-use 标志。

**启动入口：`MYSQL_BIN_LOG::open_binlog(const char *opt_name)`（[binlog.cc:6603-6716](sql/binlog.cc#L6603-L6716)）**

1. 从 index 里找到**最后一个** binlog 文件名（[binlog.cc:6632-6653](sql/binlog.cc#L6632-L6653)），用 `Binlog_file_reader` 打开（[binlog.cc:6655-6660](sql/binlog.cc#L6655-L6660)）；
2. `read_binlog_in_use_flag()`：读第一个事件，必须是 `FORMAT_DESCRIPTION_EVENT`；检查其 `flags & LOG_EVENT_BINLOG_IN_USE_F`（[binlog.cc:6573-6601](sql/binlog.cc#L6573-L6601)）；
3. 标志**没置位** → 上次正常关闭：只调一次 `ha_recover()` 处理可能的引擎残留，直接返回（[binlog.cc:6675-6680](sql/binlog.cc#L6675-L6680)）；
4. 标志**置位** → 崩溃恢复：构造 `binlog::Binlog_recovery` 并 `recover()`（[binlog.cc:6682-6688](sql/binlog.cc#L6682-L6688)）。

**`Binlog_recovery`：以 binlog 为“真相来源”裁决 prepare 事务**

`binlog/recovery.h` 的类注释把职责写得很清楚（[recovery.h:35-64](sql/binlog/recovery.h#L35-L64)）：从最后一个 binlog 里收集两类信息——
- **完整写入 binlog 的内部事务（普通事务）XID 列表**；
- **出现在 binlog 里的外部事务（XA）及其状态**；

然后把它们交给引擎的 `ha_recover()`：普通事务**在列表里的提交、不在列表里的回滚**；XA 事务按记录的状态与引擎内部状态决定保留 prepare / 提交 / 回滚。

实现分两段（[recovery.cc:53-63](sql/binlog/recovery.cc#L53-L63)）：

```cpp
// [recovery.cc:53-63] 节选（逐字）
binlog::Binlog_recovery &binlog::Binlog_recovery::recover() {
  process_logs(m_reader);
  if (!this->is_log_malformed() && total_ha_2pc > 1) {
    Xa_state_list xa_list{this->m_external_xids};
    this->m_no_engine_recovery = ha_recover(&this->m_internal_xids, &xa_list);
    if (this->m_no_engine_recovery) {
      this->m_failure_message.assign("Recovery failed in storage engines");
    }
  }
  return (*this);
}
```

**扫描规则（`Log_sanitizer::process_one_log()`，[log_sanitizer_impl.hpp:97-213](sql/binlog/log_sanitizer_impl.hpp#L97-L213)）**

- 用 `Decompressing_event_object_istream` 迭代事件——它能在读取时透明解开 `Transaction_payload` 压缩包（[log_sanitizer_impl.hpp:115-125](sql/binlog/log_sanitizer_impl.hpp#L115-L125)）；
- 只看事务边界相关的事件（[log_sanitizer_impl.hpp:125-151](sql/binlog/log_sanitizer_impl.hpp#L125-L151)）：
  - `QUERY_EVENT` → `process_query_event()`：识别 `BEGIN` / `COMMIT` / `ROLLBACK` / DDL / `XA START` / `XA COMMIT` / `XA ROLLBACK`（规则文档 [log_sanitizer.h:232-343](sql/binlog/log_sanitizer.h#L232-L343)）；
  - `XID_EVENT` → `process_xid_event()`：把 XID 加入 `m_internal_xids`，结束当前事务；在事务外遇到 XID 或 XID 重复都判为 malformed；
  - `XA_PREPARE_LOG_EVENT` → `process_xa_prepare_event()`：把 XID 与状态（PREPARED / COMMITTED）加入 `m_external_xids`；
  - 源库的 `ROTATE_EVENT` 表示校验可以开始（中继日志场景）；
- **只有当前不在事务内、且不属于 GTID/会话控制事件时，才推进 `m_valid_pos = reader.position()`**（[log_sanitizer_impl.hpp:153-179](sql/binlog/log_sanitizer_impl.hpp#L153-L179)）。因此 `m_valid_pos` 永远停在“一笔完整事务的最后一个事件之后”，半截事务的事件不会被算进去；
- 扫描结束若有残留读取位置 != `m_valid_pos` 或流报错，且至少见过一笔完整事务，就标记需要截断（[log_sanitizer_impl.hpp:204-211](sql/binlog/log_sanitizer_impl.hpp#L204-L211)）。

**回到 `open_binlog()` 收尾**（[binlog.cc:6690-6715](sql/binlog.cc#L6690-L6715)）：

- `is_binlog_malformed()`：日志结构错乱（如事务边界不匹配、XID 重复），报错并返回（[binlog.cc:6690-6695](sql/binlog.cc#L6690-L6695)）；
- `has_engine_recovery_failed()`：引擎恢复失败 → 截断文件但**保留** in-use 标志，避免误以为已经恢复干净（[binlog.cc:6696-6703](sql/binlog.cc#L6696-L6703)）；
- 正常：`truncate_update_log_file(log_name, valid_pos, binlog_size, true)`（[binlog.cc:6705-6713](sql/binlog.cc#L6705-L6713)）：
  - `Binlog_ofile::truncate(valid_pos)` 把文件缩到最后一条完整事务末尾（[binlog.cc:5747-5755](sql/binlog.cc#L5747-L5755)）；
  - `ofile->update(&flags=0, 1, BIN_LOG_HEADER_SIZE + FLAGS_OFFSET)` 清掉 `LOG_EVENT_BINLOG_IN_USE_F`（[binlog.cc:5757-5764](sql/binlog.cc#L5757-L5764)）。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":37,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":26,"rankSpacing":42,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    S(["启动：open_binlog(opt_name)<br/><small>取 binlog.index 中最后一个文件</small>"]):::startEnd
    subgraph P1["① 读文件头：判断上次是否正常关闭"]
        direction TB
        R1["Binlog_file_reader 读第一个事件（必须是 FDE）<br/><small>检查 flags &amp; LOG_EVENT_BINLOG_IN_USE_F</small>"]:::action
        Q1{"in-use 标志置位？"}:::decision
        R1 --> Q1
    end
    subgraph P2["② 正常关闭路径"]
        direction TB
        CLEAN["只调 ha_recover() 处理引擎残留"]:::muted
        OK1(["继续启动"]):::startEnd
        CLEAN --> OK1
    end
    subgraph P3["③ 崩溃路径：扫描 → 裁决 → 截断"]
        direction TB
        SCAN["Decompressing_event_object_istream 逐事件扫描<br/><small>QUERY / XID / XA_PREPARE / ROTATE 跟踪事务边界<br/>仅事务边界推进 m_valid_pos，收集 internal XIDs 与 XA states</small>"]:::key
        Q2{"is_binlog_malformed？"}:::decision
        FAIL["报错并中止恢复<br/><small>ER_BINLOG_CRASH_RECOVERY_MALFORMED_LOG</small>"]:::danger
        HR["ha_recover(internal_xids, xa_list)<br/><small>列表内普通事务提交、列表外回滚；XA 按状态处理</small>"]:::key
        Q3{"引擎恢复失败？"}:::decision
        TR0["truncate 到 valid_pos<br/><small>保留 in-use 标志（下次仍需恢复）</small>"]:::danger
        TR1["truncate 到 valid_pos + 清 in-use 标志<br/><small>truncate_update_log_file(..., true)</small>"]:::action
        OK2(["继续启动"]):::startEnd
        SCAN --> Q2
        Q2 -->|"是"| FAIL
        Q2 -->|"否"| HR --> Q3
        Q3 -->|"是"| TR0
        Q3 -->|"否"| TR1 --> OK2
    end
    S --> R1
    Q1 -->|"否：上次正常关闭"| CLEAN
    Q1 -->|"是：上次崩溃"| SCAN
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef decision fill:#fff8e1,stroke:#ef6c00,color:#e65100,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
    classDef muted fill:#eceff1,stroke:#78909c,color:#37474f,stroke-width:1.5px;
    style P1 fill:#f4f8fd,stroke:#64b5f6,stroke-width:1.2px;
    style P2 fill:#f4faf5,stroke:#81c784,stroke-width:1.2px;
    style P3 fill:#fff5f5,stroke:#e57373,stroke-width:1.2px;
```

**为什么只扫最后一个文件就够了？**

- 轮转只发生在组提交完成之后，且 `new_file_impl()` 先 `wait_for_prep_xids()`（[binlog.cc:5425-5433](sql/binlog.cc#L5425-L5433)）——**一笔事务不会横跨两个 binlog 文件**；
- 更早的文件在轮转时都会经过 `flush_and_sync()`，正常关闭时 in-use 标志也早已清掉；
- 因此“可能残缺的事务”只可能出现在最后这个（崩溃时还在写的）文件里。

#### 示例：崩溃后的 binlog.000007 如何被扫描、裁决与截断

假设崩溃后最后一个文件 `binlog.000007` 的 FDE 仍带 `LOG_EVENT_BINLOG_IN_USE_F`，文件尾部内容为：

```text
#[1] GTID :101 + Table_map + Update_rows + XID 4218901    ← 完整事务
#[2] GTID :102 + Table_map + Update_rows + XID 4218902    ← 完整事务
#[3] GTID :103 + Table_map + Update_rows（没有 XID）       ← 写了一半
```

扫描过程与状态变化（`m_in_transaction`、`m_valid_pos` 都是 `Log_sanitizer` 的成员）：

| 读到的事件 | `m_in_transaction` | `m_internal_xids` | `m_valid_pos` | 说明 |
| --- | --- | --- | --- | --- |
| `#[1]` 的 GTID | true | — | 停在 `#[1]` 之前 | 进入事务，不推进 |
| `#[1]` 的 XID 4218901 | false | `{4218901}` | 推进到 `#[1]` 末尾 | 完整事务，可推进 |
| `#[2]` 的 GTID | true | `{4218901}` | 仍停在 `#[2]` 之前 | 进入事务 |
| `#[2]` 的 XID 4218902 | false | `{4218901, 4218902}` | 推进到 `#[2]` 末尾 | 完整事务 |
| `#[3]` 的 GTID → Table_map → Update_rows | true | 不变 | 不再推进 | 到文件尾仍无 XID → 标记需要截断 |

接着：

1. `ha_recover({4218901, 4218902}, xa_list)`：InnoDB 里若 4218901、4218902、4218903 都处于 prepared，则前两个**提交**、4218903 **回滚**（它不在列表里）；
2. `truncate_update_log_file(log_name, m_valid_pos, binlog_size, true)` 把 `binlog.000007` 截到 `#[2]` 的 XID 末尾，并清掉 `LOG_EVENT_BINLOG_IN_USE_F`；
3. 反过来，如果 `#[3]` 的 XID 4218903 也已经完整写出并 fsync（只是引擎还没来得及提交），扫描会把 4218903 也收进列表并推进 `m_valid_pos`，重启后它会被**提交**。

**`ha_recover()` 的裁决规则**（完整文档 [handler.h:7816-7864](sql/handler.h#L7816-L7864)，声明 [handler.h:7863-7864](sql/handler.h#L7863-L7864)）：

1. 对每个引擎，收集它内部处于 prepared 状态的普通事务：**在 `commit_list` 里的提交**（找不到但开启了 `tc_heuristic_recover=COMMIT` 也提交），其余回滚；
2. 对 prepared 的 XA 事务：不在 `xa_state_list` 里的回滚；状态是 `COMMITTED` 的提交；`ROLLEDBACK` 的回滚；`PREPARED` 的确保引擎状态为 `PREPARED_IN_TC`。

> 换句话说：**InnoDB 先用自己的 redo 把数据页恢复到崩溃前的物理一致状态（prepare 事务留在 prepared）；随后 Server 层用 binlog 这份“交付清单”决定每个 prepared 事务该提交还是回滚。**

---

## 7. 总结

> **一句话带走**：把逻辑变更写成自描述事件（行格式 `Table_map + Rows`、语句/DDL 用 `Query`）→ 先攒进线程私有 binlog cache → 提交时补 GTID 头与 XID/COMMIT 尾（可选整事务压缩）→ 组提交三阶段由 leader 批量写文件（补 `end_log_pos`/CRC32）、按 `sync_binlog` fsync、按序提交引擎并记账 GTID → 写满就 Rotate、过期且没人读才 Purge → 崩溃后把最后一个文件截到事务边界，并用 XID 列表替 InnoDB 裁决 prepare 事务。

如果用五句话复习整篇文档：

1. **为什么**：Redo 只管 InnoDB 内部的页级恢复；复制、PITR、审计/CDC 需要一本跨引擎、可异地重放的**逻辑交付清单**，开启 binlog 时它还是多引擎事务的协调者（TC）。
2. **记什么**：v4 事件 = 19B 公共头 + post-header + body + 可选 4B CRC32；`FDE/Prev_gtids/Rotate` 管格式与分册，`GTID/Query/XID/XA_PREPARE` 管事务边界，`Table_map + Rows` 或 `Query` 管变更，`Transaction_payload` 是整事务压缩包。
3. **怎么组织**：Event 层（自描述事件流）→ 事务层（`binlog_cache_mngr` 双缓存，finalize 成 GTID…XID 的事务组）→ 文件层（`binlog.000001…`、`Rotate`、`binlog.index`）。
4. **怎么写**：引擎行日志 → pending 行事件 → cache；提交走 `ordered_commit`：FLUSH（`ha_flush_logs` → 分配 GTID → `Binlog_event_writer` 写文件）→ SYNC（`sync_binlog`）→ COMMIT（引擎提交 + `gtid_executed` + after_commit），leader/follower 靠 `Commit_stage_manager` 与 BGC 票据接力。
5. **怎么清**：按 `binlog_expire_logs_seconds` 过期 + 跳过活动/在用文件；先登记待删清单、再 crash-safe 重写 index、最后删文件；崩溃时按事务边界 `truncate` 最后文件并清 in-use 标志。

### 7.1 三层数据组织

| 层级 | 索引/单位 | 数据结构 | 关键常量/函数 |
| --- | --- | --- | --- |
| Event 层 | `data_written` / `log_pos` | 19B 公共头 + post-header + body + (4B CRC32)；类型号 1..42 | `LOG_EVENT_HEADER_LEN=19`（[binlog_event.h:436](libs/mysql/binlog/event/binlog_event.h#L436)）、`BINLOG_MAGIC`（[log_event.h:212-214](sql/log_event.h#L212-L214)）、`BINLOG_CHECKSUM_LEN=4`（[binlog_event.h:472-478](libs/mysql/binlog/event/binlog_event.h#L472-L478)） |
| 事务层 | 一条 GTID 到一条 XID/COMMIT | `binlog_cache_mngr`（`stmt_cache` + `trx_cache`）；事务尾四选一；可选 `TRANSACTION_PAYLOAD_EVENT` | `binlog_cache_data::write_event/finalize/flush`（[binlog.cc:1216-1267](sql/binlog.cc#L1216-L1267)、[binlog.cc:1990-2001](sql/binlog.cc#L1990-L2001)、[binlog.cc:2090-2171](sql/binlog.cc#L2090-L2171)）、`MYSQL_BIN_LOG::commit()`（[binlog.cc:6807-7086](sql/binlog.cc#L6807-L7086)） |
| 文件层 | 文件偏移（end_log_pos） | `binlog.000001…`；文件头 4B 魔数 + FDE + Prev_gtids；`binlog.index`；旧文件末尾 Rotate | `BIN_LOG_HEADER_SIZE=4`、`Binlog_ofile`（[binlog_ofile.h:35-164](sql/binlog/binlog_ofile.h#L35-L164)）、`Binlog_index`（[binlog_index.cc:511-682](sql/binlog_index.cc#L511-L682)） |

### 7.2 写入流水线与关键位置

| 名称 | 通俗理解 / 含义 | 更新者 | 源码 |
| --- | --- | --- | --- |
| `binlog_cache_data::m_cache.length()` | 线程 cache 里已攒的事务字节（未含 GTID 事件与校验尾） | 业务线程 `write_event`；截断回滚 | [binlog.cc:423](sql/binlog.cc#L423)、[binlog.cc:702](sql/binlog.cc#L702) |
| `binlog_cache_data::flags.finalized` | 事务已封口，不再加事件，等待 FLUSH | `finalize()` | [binlog.cc:634-638](sql/binlog.cc#L634-L638)、[binlog.cc:1990-2001](sql/binlog.cc#L1990-L2001) |
| `m_binlog_file->position()` | 当前 binlog 文件的逻辑写入位置（下一个事件的起点） | FLUSH leader 写入推进 | [binlog_ofile.h:115](sql/binlog/binlog_ofile.h#L115)、[binlog.cc:7314-7322](sql/binlog.cc#L7314-L7322) |
| 每事件 `log_pos`（`end_log_pos`） | 该事件结束后的文件位置；读副本/断点续传用的位点 | `Binlog_event_writer::update_header()` 落文件时回填 | [binlog.cc:1100-1116](sql/binlog.cc#L1100-L1116) |
| `flush_end_pos` | 本组 FLUSH 完成后文件末尾位置，传给 after_flush 钩子 | FLUSH leader | [binlog.cc:7609-7634](sql/binlog.cc#L7609-L7634) |
| `sync_counter` / `sync_binlog` | SYNC 阶段“攒了几次写才 fsync”的计数器与阈值 | SYNC leader `sync_binlog_file()` | [binlog.cc:7327-7348](sql/binlog.cc#L7327-L7348)、[binlog.h:195-200](sql/binlog.h#L195-L200) |
| `atomic_binlog_end_pos` | 对 dump 线程可见的“可安全读到哪”；更新后 `signal_update()` | FLUSH 后（`sync_binlog!=1`）或 SYNC 后 | [binlog.cc:7971-7995](sql/binlog.cc#L7971-L7995)、[binlog.h:174](sql/binlog.h#L174) |
| `gtid_executed` / `lost_gtids` | 已提交的 GTID 集合；purge 后推进“已丢失的 GTID 下界” | `gtid_state->update_commit_group()` / `init_gtid_sets()` | [binlog.cc:7227](sql/binlog.cc#L7227)、[binlog.cc:5135-5144](sql/binlog.cc#L5135-L5144) |

### 7.3 与 REDO 篇对照

| 主题 | REDO 篇（InnoDB 层） | 本文（Binlog，Server 层） |
| --- | --- | --- |
| 为什么记 | 内存页比磁盘新，崩溃后靠 WAL 重放补页 | 跨引擎/跨实例的逻辑变更交付：复制、PITR、审计/CDC；2PC 裁决 |
| 记什么 | Physiological：Space/Page + 页内变化；`mlog_id_t` 有效类型 45 种 | Logical：`Table_map+Rows` / `Query` + 事务边界 + 控制事件；FDE 登记 1..42 类型 |
| 怎么组织 | 逻辑层（`sn`）→ 物理层（`lsn`、512B Log Block）→ 文件层（`#ib_redoN`） | Event 层（`data_written/log_pos`）→ 事务层（binlog cache）→ 文件层（`binlog.NNNNNN` + `binlog.index`） |
| 怎么写 | `mtr` 收集 → Log Buffer 无锁预留 → writer → flusher；按 LSN 事件槽唤醒 | pending 行事件 → 线程 cache → 组提交 FLUSH（`Binlog_event_writer`）→ SYNC（`sync_binlog`）→ COMMIT（引擎提交 + GTID） |
| 怎么清除 | Checkpoint 推进 + `log_files_governor` 按容量回收 | `binlog_expire_logs_seconds` 过期 + `purge_logs`（先索引后文件）；崩溃时截断最后文件 |
| 权限/开关 | 不可关闭 | `log_bin` 可关；`binlog_format`、`binlog_row_image`、`binlog_checksum`、`sync_binlog` 可调 |
| 幂等手段 | 页头 `FIL_PAGE_LSN` + LSN 去重 | GTID 去重 + 事务长度跳过；逻辑重放本身不幂等 |

**关键系统变量速查（默认值取自 [sys_vars.cc](sql/sys_vars.cc)）**

| 变量 | 默认 | 作用 | 源码 |
| --- | --- | --- | --- |
| `binlog_format` | `ROW`（已标记 deprecated） | 行格式 / 语句格式 / 混合 | [sys_vars.cc:1565-1578](sql/sys_vars.cc#L1565-L1578) |
| `binlog_row_image` | `FULL` | 行事件前后镜像保留哪些列（MINIMAL/NOBLOB/FULL） | [sys_vars.cc:1612-1625](sql/sys_vars.cc#L1612-L1625) |
| `binlog_row_metadata` | `MINIMAL` | Table_map 是否附带完整列名/字符集等元数据 | [sys_vars.cc:1628-1635](sql/sys_vars.cc#L1628-L1635) |
| `binlog_checksum` | `CRC32` | 事件校验算法（NONE/CRC32） | [sys_vars.cc:4655-4662](sql/sys_vars.cc#L4655-L4662) |
| `binlog_cache_size` / `binlog_stmt_cache_size` | 32768 | 事务/语句 cache 初始内存大小 | [sys_vars.cc:1296-1314](sql/sys_vars.cc#L1296-L1314) |
| `max_binlog_cache_size` / `max_binlog_stmt_cache_size` | 约 4G 对齐值 | 单个事务/语句 cache 上限（超出报错）；内存超过初始尺寸即落临时文件 | [sys_vars.cc:2823-2836](sql/sys_vars.cc#L2823-L2836) |
| `max_binlog_size` | 1GB | 写满触发轮转 | [sys_vars.cc:2856-2862](sql/sys_vars.cc#L2856-L2862) |
| `sync_binlog` | 1 | 每 N 组提交 fsync；0 不主动 fsync | [sys_vars.cc:6294-6300](sql/sys_vars.cc#L6294-L6300) |
| `binlog_group_commit_sync_delay` / `..._no_delay_count` | 0 / 0 | SYNC 前等组变大的微秒数 / 达到多少事务就不等 | [sys_vars.cc:1328-1345](sql/sys_vars.cc#L1328-L1345) |
| `binlog_order_commits` | ON | 引擎提交按 binlog 顺序 | [sys_vars.cc:1748-1752](sql/sys_vars.cc#L1748-L1752) |
| `binlog_row_event_max_size` | 8192 | 单个行事件软上限（多行按此分批） | [sys_vars.cc:7213-7220](sql/sys_vars.cc#L7213-L7220) |
| `binlog_transaction_compression` | OFF | 整事务压成 `Transaction_payload`（ZSTD） | [sys_vars.cc:1648-1655](sql/sys_vars.cc#L1648-L1655) |
| `binlog_expire_logs_seconds` | 2592000（30 天） | 过期时间 | [sys_vars.cc:2198-2205](sql/sys_vars.cc#L2198-L2205) |
| `binlog_expire_logs_auto_purge` | ON | 是否自动清理 | [sys_vars.cc:2208-2215](sql/sys_vars.cc#L2208-L2215) |
| `binlog_error_action` | `ABORT_SERVER` | flush/sync 致命错误时终止还是关闭 binlog | [sys_vars.cc:2417-2423](sql/sys_vars.cc#L2417-L2423) |

---

## 8. 延伸问答：Binlog 与 Redo 的职责边界

> **一句话理解**：Redo 是 InnoDB 的“**页级修复手册**”，Binlog 是 Server 层的“**事务交付清单**”。Binlog 不能替代 Redo 做崩溃恢复；但在引擎 redo 恢复之后，Binlog 是 2PC 的**裁判**——它决定那些停在 prepare 的事务到底算不算提交。

### 8.1 Binlog 不只是“给从库用的日志”

- **复制**：主库 dump 线程把 binlog 发给副本、副本 relay log 重放；GTID 自动定位/断点续传都建立在 binlog 内容上（[rpl_binlog_sender.cc:386-495](sql/rpl_binlog_sender.cc#L386-L495)）；
- **时间点恢复（PITR）**：全量备份恢复后，用 `mysqlbinlog` 等工具把备份之后生成的 binlog 逐事务重放到最新位点，靠事务边界与 GTID 保证不多不少；
- **审计 / CDC / 闪回**：binlog 是完整的行级/语句级变更记录，可被外部工具解析为数据变更流；
- **2PC 裁决记录**：开启 binlog 后，它是所有引擎提交与否的“最终决定书”（§8.3）；
- **运维观测**：`SHOW BINLOG EVENTS`、`SHOW BINARY LOGS`、`binlog.index` 支撑问题诊断与日志管理。

### 8.2 为什么 Binlog 不能替代 Redo 做崩溃恢复？

关键在于：**崩溃可能把 InnoDB 页留在“物理上半新半旧”的状态，只有 redo 知道怎么把页修回一致；binlog 只知道逻辑上发生了什么。**

| 维度 | Redo | Binlog |
| --- | --- | --- |
| 所在层 | InnoDB 引擎内部 | MySQL Server 层 |
| 记录内容 | 页级物理-逻辑修改：“哪个表空间的哪一页、页内哪里、改成什么” | 逻辑变更：行事件（表映射 + 前后镜像）或 SQL 语句事件 |
| 覆盖面 | 所有 InnoDB 持久页修改，包括页分裂合并、undo 页维护、change buffer、系统页维护 | 事务级数据变更、DDL、GTID/边界事件；**不记录引擎内部页维护** |
| 是否必须开启 | InnoDB 必须持续维护 | 可以被关闭（`log_bin=OFF`），还可以选格式/校验/压缩 |
| 幂等手段 | 页头 `FIL_PAGE_LSN` + LSN，能跳过已应用的 redo | 没有页级 LSN；靠 GTID 在事务级去重，逻辑重放本身不幂等 |
| 能否修复不完整页 | 能，记录的是页内操作 + Doublewrite 兜底 | 不能，逻辑事件不知道怎么修一个写坏了一半的页 |

具体来说：

1. **Binlog 不记录物理页维护操作**  
   一次插入可能引起页分裂、目录槽调整、页头指针变化；purge、change buffer merge、undo 页维护也有大量内部修改。这些不会作为业务行事件写进 binlog，但崩溃恢复必须把它们修正确。
2. **逻辑日志无法安全地“半途重做”**  
   崩溃时一个 `UPDATE` 可能已经把聚簇索引页改了、二级索引页还没改；或者页写到一半变成撕裂页（torn page）。binlog 的行事件只能告诉你去“改哪一行”，无法判断这个页当前物理结构缺了哪一块；重复执行还可能把已做过的修改再做一遍。
3. **Redo 是 WAL 和延迟刷页的基础**  
   因为 redo 足够小、顺序写、带 LSN，InnoDB 才能先改内存页、晚点再刷盘，并保证“刷页前 redo 已落盘”。binlog 记录的是逻辑事件，不能取代这一层页保护。
4. **Binlog 可能根本不存在**  
   `log_bin` 是 Server 层可关闭的功能（源码里 `binlog_hton->state = opt_bin_log ? SHOW_OPTION_YES : SHOW_OPTION_NO`，[binlog.cc:1180](sql/binlog.cc#L1180)）；InnoDB 必须用自己的 redo 独立完成引擎恢复，不能假设 binlog 一定开着且完整。
5. **Binlog 缺少“页面已应用到哪”的位置信息**  
   redo 重放可以看页头记录的 LSN 决定哪些记录跳过；binlog 没有页级进度，做不到物理重放的幂等。

### 8.3 崩溃恢复时 Binlog 的真实角色：2PC 的裁判

崩溃恢复时，两者的关系是**接力 + 配合**：

1. **InnoDB 先用 redo 做引擎恢复**：把数据页恢复到崩溃前的物理一致状态；此时 2PC 中已 prepare 的事务仍停留在 prepared 状态（redo 里有 prepare 记录、没有 commit 记录）；
2. **Server 层加载 binlog 时做 `Binlog_recovery`**（§6.3）：必要时截掉最后一个文件里的半截事务，收集“完整写入 binlog 的普通事务 XID”和“XA 事务状态”；
3. **用 `ha_recover()` 裁决**（[handler.h:7816-7864](sql/handler.h#L7816-L7864)）：普通 prepare 事务**在 binlog 的 XID 列表里就提交，否则回滚**；XA 事务按 binlog 里记录的 `PREPARED / COMMITTED / ROLLEDBACK` 状态与引擎状态处理。

把 2PC 的四个崩溃点摆在一起看（假设 `sync_binlog=1`，InnoDB 的 redo prepare 在 FLUSH 阶段 `ha_flush_logs()` 时落盘）：

| 崩溃时刻 | 引擎 redo 状态 | binlog 状态 | 恢复结果 |
| --- | --- | --- | --- |
| prepare 之前 | 无 prepare 记录 | 无本事务事件 | 不涉及（未提交） |
| prepare 之后、binlog 写入/落盘之前 | 尚无记录，或仅有 prepare 记录（prepare redo 在 FLUSH 阶段才随 `ha_flush_logs()` 批量刷盘） | 没有完整 XID | **回滚**（引擎里若存在 prepare 记录，其 XID 不在列表中） |
| binlog 写完并 fsync、COMMIT 阶段尚未让引擎提交 | prepare 记录 | 完整事务 + XID | **提交**（XID 在列表中） |
| 引擎提交之后 | prepare + commit 记录 | 完整事务 + XID | 已是提交状态，正常恢复 |
| binlog 只写了一半 | prepare 记录 | 无完整 XID（残尾） | **截断文件 + 回滚** |

分工可以记成：

> **Redo 负责“把页修好”，Binlog 负责“把事务交付出去”，崩溃时 Binlog 负责“裁决 prepare 事务算不算数”。**

### 8.4 一句话总结

Redo 在崩溃恢复上不可替代：它是**引擎内部的页级修复手册**，能修复半成品的物理页并覆盖所有内部维护；Binlog 是**事务提交后的逻辑变更清单**，适合复制、PITR 与审计，但无法修复页，也不能假设它一定存在。两者在崩溃时配合：InnoDB 先用 redo 把页恢复一致，Server 层再用 binlog 的完整事务/XID 记录，替所有停在 prepare 的事务做出**提交或回滚**的最终裁决。

---

## 附录 A 版本差异速查

> 下表只列出能在当前源码中**直接验证**的、与“8.0 时期通用认知”不同的点，或 trunk 新增的结构；未列出的核心原则（v4 事件格式、19B 公共头、CRC32 校验、GTID 与 2PC 流程、组提交三阶段 FLUSH/SYNC/COMMIT、Rotate + index 文件、按过期清理）trunk 与 8.0 一致。

| 主题 | 8.0 时期通用认知 | 本仓库 trunk（26.10.0） | 源码依据 |
| --- | --- | --- | --- |
| 事件编解码库位置 | 在 `libbinlogevents/`（include + src） | 实体迁移到 `libs/mysql/binlog/event/`；`libbinlogevents/include/*.h` 只剩 `DEPRECATE_HEADER` 转发头 | [libbinlogevents/include/binlog_event.h:24-30](libbinlogevents/include/binlog_event.h#L24-L30)、[libs/mysql/binlog/event/binlog_event.h](libs/mysql/binlog/event/binlog_event.h)、[libs/mysql/binlog/readme.md](libs/mysql/binlog/readme.md) |
| 事件类型枚举 | 到 8.0 后期最大约为 `HEARTBEAT_LOG_EVENT_V2`（编号 41） | 扩展到 `GTID_TAGGED_LOG_EVENT = 42`（`ENUM_END_EVENT` 为 43）；`START_EVENT_V3` 仅占位；V1 行事件 `23/24/25` 标注为自 8.2.0 不再生成、8.4.0 起 applier 拒绝 | [binlog_event.h:279-373](libs/mysql/binlog/event/binlog_event.h#L279-L373)、[binlog_event.h:312-318](libs/mysql/binlog/event/binlog_event.h#L312-L318) |
| 带 tag 的 GTID | 无 | 新增 `GTID_TAGGED_LOG_EVENT(42)`：`Gtid_event` 改用 `mysql::serialization` 定义字段（`define_fields()`），含 TSID tag、可选 `commit_group_ticket`；非 tagged 的 GTID 事件仍保持原二进制布局 | [control_events.h:1016-1139](libs/mysql/binlog/event/control_events.h#L1016-L1139)、[log_event.h:3978-4036](sql/log_event.h#L3978-L4036)、[log_event.cc:13624-13732](sql/log_event.cc#L13624-L13732) |
| 组提交 | `Commit_stage_manager` 队列 + leader/follower 走 FLUSH → SYNC → COMMIT（当前仍是主体） | 新增 BGC 票据体系：`binlog::Bgc_ticket_manager`（`sql/binlog/group_commit/`）为每个会话分配 ticket，`Commit_stage_manager::append_to()` 先等票据轮到 `front`；GTID 事件尾部可选写 8 字节 `commit_group_ticket` | [bgc_ticket_manager.h:45-103](sql/binlog/group_commit/bgc_ticket_manager.h#L45-L103)、[rpl_commit_stage_manager.cc:186-236](sql/rpl_commit_stage_manager.cc#L186-L236)、[binlog.cc:7536](sql/binlog.cc#L7536)、[log_event.cc:13718-13721](sql/log_event.cc#L13718-L13721) |
| 提交/flush 阶段实现位置 | `MYSQL_BIN_LOG::ordered_commit()` 里直接写 `process_flush_stage_queue`、`ha_flush_logs`、`finish_transaction_in_engines` 等逻辑 | 抽出接口 `Binlog_tc_log_processing` 与实现 `Binlog_tc_log`：`MYSQL_BIN_LOG::prepare()` 委托 `prepare()`（设 `HA_IGNORE_DURABILITY` → `ha_prepare_low`，XA PREPARE 再 `commit(thd, true)` 走组提交）；FLUSH 阶段的取队列、`ha_flush_logs(true)`、`finish_transaction_in_engines` 都在 `Binlog_tc_log` 中 | [binlog_tc_log_processing.h:37-136](sql/binlog/binlog_tc_log_processing.h#L37-L136)、[binlog_tc_log.h:31-46](sql/binlog/binlog_tc_log.h#L31-L46)、[binlog_tc_log.cc:44-180](sql/binlog/binlog_tc_log.cc#L44-L180) |
| binlog 文件 IO | `MYSQL_BIN_LOG` 直接通过 `IO_CACHE` 读写日志文件（index 也仍是 `IO_CACHE`） | 日志文件读写统一走 `MYSQL_BIN_LOG::Binlog_ofile`（`m_binlog_file`）：`write/update/truncate/flush/sync/position`，并接入可插拔流管道（`Binlog_encryption_ostream` 加密写、`Binlog_ifile/Binlog_encryption_istream` 解密读）；index 仍用 `IO_CACHE` | [binlog_ofile.h:35-164](sql/binlog/binlog_ofile.h#L35-L164)、[binlog_ofile.cc:36-180](sql/binlog/binlog_ofile.cc#L36-L180)、[binlog_ostream.h:241-303](sql/binlog_ostream.h#L241-L303)、[binlog.h:121](sql/binlog.h#L121)、[binlog.h:901](sql/binlog.h#L901) |
| 崩溃恢复实现形态 | 恢复扫描逻辑内嵌在 `sql/binlog.cc` 的 `open_binlog()` 等流程里 | 拆为独立组件：`binlog::Binlog_recovery`（`sql/binlog/recovery.*`）基于 `Log_sanitizer`（`log_sanitizer*`），用 `Decompressing_event_object_istream` 扫描，可在恢复扫描时透明解开 `Transaction_payload`；区分 internal XID 集合与 XA 状态表传给 `ha_recover()` | [recovery.h:35-155](sql/binlog/recovery.h#L35-L155)、[recovery.cc:53-63](sql/binlog/recovery.cc#L53-L63)、[log_sanitizer_impl.hpp:97-213](sql/binlog/log_sanitizer_impl.hpp#L97-L213)、[binlog.cc:6684-6713](sql/binlog.cc#L6684-L6713) |
| `binlog_format` | 8.0.3 起默认 `ROW`，作为普通变量可读可写 | 仍默认 `ROW`，但源码标记 `DEPRECATED_VAR("")`（准备移除）；语句格式相关辅助事件代码仍在 | [sys_vars.cc:1565-1578](sql/sys_vars.cc#L1565-L1578) |
| `binlog_max_flush_queue_time` | 早期组提交调优变量，后来废弃 | 仍保留变量但标记 `DEPRECATED_VAR("")`；当前组提交等待组变大由 `binlog_group_commit_sync_delay / sync_no_delay_count` 控制 | [sys_vars.cc:1318-1326](sql/sys_vars.cc#L1318-L1326)、[sys_vars.cc:1328-1345](sql/sys_vars.cc#L1328-L1345) |
| 整事务压缩 | 8.0.20 引入 `binlog_transaction_compression` 与 `TRANSACTION_PAYLOAD_EVENT` | 保留同一模型（`Binlog_cache_compressor` 在 finalize 阶段压缩，失败可回退），并可设置 `binlog_transaction_compression_level_zstd`（1–22） | [binlog.cc:1743-1968](sql/binlog.cc#L1743-L1968)、[sys_vars.cc:1648-1662](sql/sys_vars.cc#L1648-L1662)、[control_events.h:736-830](libs/mysql/binlog/event/control_events.h#L736-L830) |
| 行值选项 | 8.0.3 引入 `binlog_row_value_options=PARTIAL_JSON` 与 `PARTIAL_UPDATE_ROWS_EVENT(39)` | 保留；事件编号与 post-header 表中仍在 | [sys_vars.cc:7037-7049](sql/sys_vars.cc#L7037-L7049)、[binlog_event.h:357-361](libs/mysql/binlog/event/binlog_event.h#L357-L361) |

---

## 附录 B 源码索引

| 文件 | 主要内容 | 关键符号 / 行号 |
| --- | --- | --- |
| [binlog_event.h（libs/mysql/binlog/event）](libs/mysql/binlog/event/binlog_event.h) | 公共头/尾、事件类型枚举、post-header 长度表、Packed Integer、基础事件类 | 魔法数 `BIN_LOG_HEADER_SIZE` / `BINLOG_VERSION` [L83-99](libs/mysql/binlog/event/binlog_event.h#L83-L99)；`LOG_EVENT_BINLOG_IN_USE_F` [L253-274](libs/mysql/binlog/event/binlog_event.h#L253-L274)；`enum Log_event_type` [L279-373](libs/mysql/binlog/event/binlog_event.h#L279-L373)；偏移常量与 `LOG_EVENT_HEADER_LEN` [L420-450](libs/mysql/binlog/event/binlog_event.h#L420-L450)；校验枚举/长度 [L452-478](libs/mysql/binlog/event/binlog_event.h#L452-L478)；`Log_event_footer` [L502-609](libs/mysql/binlog/event/binlog_event.h#L502-L609)；`Log_event_header` [L611-781](libs/mysql/binlog/event/binlog_event.h#L611-L781)；四段式文档与 Packed Integer [L783-850](libs/mysql/binlog/event/binlog_event.h#L783-L850)；`Binary_log_event` 与 post-header 长度枚举 [L852-978](libs/mysql/binlog/event/binlog_event.h#L852-L978) |
| [binlog_event.cpp](libs/mysql/binlog/event/binlog_event.cpp) | 公共头/尾解码、校验算法解析与 CRC 校验 | footer 构造 [L90-107](libs/mysql/binlog/event/binlog_event.cpp#L90-L107)；`get_checksum_alg` [L131-160](libs/mysql/binlog/event/binlog_event.cpp#L131-L160)；`event_checksum_test` [L174-232](libs/mysql/binlog/event/binlog_event.cpp#L174-L232)；`Log_event_header` 解码 [L234-290](libs/mysql/binlog/event/binlog_event.cpp#L234-L290)；`Binary_log_event` 构造 [L301-311](libs/mysql/binlog/event/binlog_event.cpp#L301-L311) |
| [control_events.h](libs/mysql/binlog/event/control_events.h) | Rotate / Format_description / Transaction_payload / Gtid / Previous_gtids 等控制事件定义 | `Rotate_event` [L62-175](libs/mysql/binlog/event/control_events.h#L62-L175)；`Format_description_event` [L177-364](libs/mysql/binlog/event/control_events.h#L177-L364)；`Transaction_payload_event` [L736-930](libs/mysql/binlog/event/control_events.h#L736-L930)；`Gtid_event` 文档与类 [L927-1347](libs/mysql/binlog/event/control_events.h#L927-L1347)；长度常量与 `POST_HEADER_LENGTH` [L1196-1260](libs/mysql/binlog/event/control_events.h#L1196-L1260) |
| [control_events.cpp](libs/mysql/binlog/event/control_events.cpp) | FDE 构造与解析 | `Format_description_event` 构造（`server_event_header_length[]` 表）[L79-151](libs/mysql/binlog/event/control_events.cpp#L79-L151)；FDE 冻结头说明 [L183-200](libs/mysql/binlog/event/control_events.cpp#L183-L200) |
| [rows_event.h](libs/mysql/binlog/event/rows_event.h) | Table_map / Rows 事件格式与类定义 | `Table_map_event` 文档/类 [L525-706](libs/mysql/binlog/event/rows_event.h#L525-L706)；`Rows_event` 二进制格式文档 [L725-880](libs/mysql/binlog/event/rows_event.h#L725-L880)；`Rows_event` 类与 flags [L882-970](libs/mysql/binlog/event/rows_event.h#L882-L970)；Write/Update/Delete/Rows_query 子类 [L1107-1195](libs/mysql/binlog/event/rows_event.h#L1107-L1195) |
| [statement_events.h](libs/mysql/binlog/event/statement_events.h) | `Query_event` 格式文档 | Post-Header / Body 说明 [L64-164](libs/mysql/binlog/event/statement_events.h#L64-L164) |
| [table_id.h](libs/mysql/binlog/event/table_id.h) | 6 字节 `table_id` | `Table_id` [L42-53](libs/mysql/binlog/event/table_id.h#L42-L53) |
| [log_event.h](sql/log_event.h) | Server 侧事件类、标志位、序列化与类型判断工具 | `BINLOG_MAGIC` [L212-214](sql/log_event.h#L212-L214)；flags 0x4–0x80 [L245-285](sql/log_event.h#L245-L285)；`Log_event` 基类 [L541](sql/log_event.h#L541)、`write()` [L793-804](sql/log_event.h#L793-L804)；`Query_log_event` [L1315](sql/log_event.h#L1315)；`Format_description_log_event` [L1534](sql/log_event.h#L1534)；`Intvar/Rand/Xid/XA_prepare/User_var/Stop/Rotate` [L1635-2125](sql/log_event.h#L1635-L2125)；`Table_map_log_event` [L2463](sql/log_event.h#L2463)；`Rows_log_event` 及子类 [L2808-3607](sql/log_event.h#L2808-L3607)；`Incident/Rows_query` [L3636-3810](sql/log_event.h#L3636-L3810)；`Transaction_payload_log_event` [L3901-3952](sql/log_event.h#L3901-L3952)；`Gtid_log_event` [L3955-4047](sql/log_event.h#L3955-L4047)；原子 DDL 判定与 `binary_event_serialize` [L4600-4646](sql/log_event.h#L4600-L4646) |
| [log_event.cc](sql/log_event.cc) | 各事件 Server 侧序列化/解析与应用 | `need_checksum` 文档与实现 [L1099-1165](sql/log_event.cc#L1099-L1165)；`write_footer` [L1205-1216](sql/log_event.cc#L1205-L1216)；`write_header` [L1257-1307](sql/log_event.cc#L1257-L1307)；`Format_description_log_event::write` [L5379-5460](sql/log_event.cc#L5379-L5460)；`Rows_log_event::write_data_header/body` [L10591-10697](sql/log_event.cc#L10591-L10697)；`Table_map_log_event::write_data_header/body` [L11264-11314](sql/log_event.cc#L11264-L11314)；`Gtid_log_event::write_data_header/body` 与 `write_body_to_memory` [L13624-13732](sql/log_event.cc#L13624-L13732)；`Gtid_log_event::do_apply_event` [L13735](sql/log_event.cc#L13735) |
| [binlog.h](sql/binlog.h) | `MYSQL_BIN_LOG` 类定义、锁、系统状态与方法声明 | 类声明 [L108](sql/binlog.h#L108)；锁与成员 [L115-203](sql/binlog.h#L115-L203)；`ordered_commit` [L637](sql/binlog.h#L637)；`commit` [L645](sql/binlog.h#L645)；`write_transaction/write_cache/write_event` [L730-766](sql/binlog.h#L730-L766)；`rotate/auto_purge/purge_logs` [L830-871](sql/binlog.h#L830-L871)；`get_index_file` [L901](sql/binlog.h#L901) |
| [binlog.cc](sql/binlog.cc) | Binlog 全部 Server 侧实现：缓存、写入、组提交、轮转、清理、恢复 | `binlog_cache_data` [L351-736](sql/binlog.cc#L351-L736)；`binlog_stmt/trx_cache_data` [L738-840](sql/binlog.cc#L738-L840)；`binlog_cache_mngr` [L842-969](sql/binlog.cc#L842-L969)；`Binlog_event_writer` [L1055-1170](sql/binlog.cc#L1055-L1170)；`binlog_cache_data::write_event` [L1216-1267](sql/binlog.cc#L1216-L1267)；`assign_automatic_gtids_to_flush_group` [L1277-1326](sql/binlog.cc#L1277-L1326)；`write_transaction` [L1342-1498](sql/binlog.cc#L1342-L1498)；`Binlog_cache_compressor` [L1743-1968](sql/binlog.cc#L1743-L1968)；`finalize/compress` [L1970-2020](sql/binlog.cc#L1970-L2020)；`flush` [L2090-2171](sql/binlog.cc#L2090-L2171)；`write_xa_to_cache` [L2266-2292](sql/binlog.cc#L2266-L2292)；`open_binlog(open)` [L4504-4766](sql/binlog.cc#L4504-L4766)；`reset_logs` [L4860](sql/binlog.cc#L4860)；`purge_logs` [L5051-5172](sql/binlog.cc#L5051-L5172)；`purge_logs_before_date` [L5199-5302](sql/binlog.cc#L5199-L5302)；`new_file_impl` [L5403-5624](sql/binlog.cc#L5403-L5624)；`truncate_update_log_file` [L5735-5767](sql/binlog.cc#L5735-L5767)；`THD::binlog_write_table_map` [L8242-8274](sql/binlog.cc#L8242-L8274)；`THD::binlog_prepare_pending_rows_event` [L9592-9648](sql/binlog.cc#L9592-L9648)；`THD::binlog_write_row/update_row/delete_row` [L9888-10032](sql/binlog.cc#L9888-L10032)；`binlog_prepare_row_images` [L10034-10090](sql/binlog.cc#L10034-L10090)；`THD::binlog_query` [L10300-10404](sql/binlog.cc#L10300-L10404)；`rotate/auto_purge/rotate_and_purge` [L6073-6193](sql/binlog.cc#L6073-L6193)；`do_write_cache/write_cache` [L6271-6419](sql/binlog.cc#L6271-L6419)；`close` [L6465-6536](sql/binlog.cc#L6465-L6536)；`read_binlog_in_use_flag` [L6573-6601](sql/binlog.cc#L6573-L6601)；`open_binlog(recover)` [L6603-6716](sql/binlog.cc#L6603-L6716)；`prepare/commit` [L6776-7086](sql/binlog.cc#L6776-L7086)；`flush_thread_caches` [L7105-7120](sql/binlog.cc#L7105-L7120)；`init_thd_variables` [L7127-7160](sql/binlog.cc#L7127-L7160)；`process_commit_stage_queue` [L7178-7241](sql/binlog.cc#L7178-L7241)；`process_after_commit_stage_queue` [L7250-7270](sql/binlog.cc#L7250-L7270)；`change_stage` [L7278-7304](sql/binlog.cc#L7278-L7304)；`flush_cache_to_file/sync_binlog_file` [L7314-7348](sql/binlog.cc#L7314-L7348)；`finish_commit` [L7370-7435](sql/binlog.cc#L7370-L7435)；`call_after_sync_hook` [L7446-7463](sql/binlog.cc#L7446-L7463)；`handle_binlog_flush_or_sync_error` [L7482-7528](sql/binlog.cc#L7482-L7528)；`ordered_commit` [L7530-7846](sql/binlog.cc#L7530-L7846)；`update_binlog_end_pos/signal_update` [L7971-7995](sql/binlog.cc#L7971-L7995) |
| [binlog_ostream.h](sql/binlog_ostream.h) | binlog cache 存储与加密输出流 | `IO_CACHE_binlog_cache_storage` [L70-167](sql/binlog_ostream.h#L70-L167)；`Binlog_cache_storage` [L169-239](sql/binlog_ostream.h#L169-L239)；`Binlog_encryption_ostream` [L241-303](sql/binlog_ostream.h#L241-L303) |
| [binlog_istream.h](sql/binlog_istream.h) | 加密/普通输入流 | `Binlog_encryption_istream` [L120-158](sql/binlog_istream.h#L120-L158)；`Basic_binlog_ifile` / `Binlog_ifile` / `Relaylog_ifile` [L159-260](sql/binlog_istream.h#L159-L260) |
| [binlog_reader.h](sql/binlog_reader.h) | 事件读取器与校验 | `Binlog_event_data_istream` [L118](sql/binlog_reader.h#L118)；`Binlog_event_object_istream` [L269](sql/binlog_reader.h#L269)；`read_event_object`（含校验开关）[L582-590](sql/binlog_reader.h#L582-L590)；`Basic_binlog_file_reader` 与 `Binlog_file_reader` 别名 [L469-693](sql/binlog_reader.h#L469-L693) |
| [binlog_ofile.h](sql/binlog/binlog_ofile.h) / [binlog_ofile.cc](sql/binlog/binlog_ofile.cc) | 逻辑 binlog 文件封装 | 类与接口 [binlog_ofile.h L35-164](sql/binlog/binlog_ofile.h#L35-L164)；`open/open_existing/write/update/truncate/flush/sync/position` [binlog_ofile.cc L36-180](sql/binlog/binlog_ofile.cc#L36-L180) |
| [binlog_tc_log_processing.h](sql/binlog/binlog_tc_log_processing.h) / [binlog_tc_log.h](sql/binlog/binlog_tc_log.h) / [binlog_tc_log.cc](sql/binlog/binlog_tc_log.cc) | 事务协调与 FLUSH 阶段逻辑的委托实现 | 接口 [binlog_tc_log_processing.h L37-136](sql/binlog/binlog_tc_log_processing.h#L37-L136)；`Binlog_tc_log` 类 [binlog_tc_log.h L31-46](sql/binlog/binlog_tc_log.h#L31-L46)；`prepare` [binlog_tc_log.cc L44-70](sql/binlog/binlog_tc_log.cc#L44-L70)；`fetch_and_process_flush_stage_queue` [L72-112](sql/binlog/binlog_tc_log.cc#L72-L112)；`process_flush_stage_queue` [L114-160](sql/binlog/binlog_tc_log.cc#L114-L160)；`finish_transaction_in_engines` [L166-175](sql/binlog/binlog_tc_log.cc#L166-L175) |
| [bgc_ticket_manager.h](sql/binlog/group_commit/bgc_ticket_manager.h) / [atomic_bgc_ticket.h](sql/binlog/group_commit/atomic_bgc_ticket.h) | BGC 票据管理器与原子票据 | `Bgc_ticket_manager` 类文档 [L45-103](sql/binlog/group_commit/bgc_ticket_manager.h#L45-L103)、类实现 [L218-391](sql/binlog/group_commit/bgc_ticket_manager.h#L218-L391)；`AtomicBgcTicket` [atomic_bgc_ticket.h L40-113](sql/binlog/group_commit/atomic_bgc_ticket.h#L40-L113) |
| [recovery.h](sql/binlog/recovery.h) / [recovery.cc](sql/binlog/recovery.cc) | 崩溃恢复入口 | `Binlog_recovery` 职责文档 [recovery.h L35-64](sql/binlog/recovery.h#L35-L64)、类 [L65-155](sql/binlog/recovery.h#L65-L155)；`recover()` [recovery.cc L53-63](sql/binlog/recovery.cc#L53-L63) |
| [log_sanitizer.h](sql/binlog/log_sanitizer.h) / [log_sanitizer_impl.hpp](sql/binlog/log_sanitizer_impl.hpp) | 最后一个 binlog 的事务边界扫描与 XID 收集 | 各事件处理规则文档 [log_sanitizer.h L62-351](sql/binlog/log_sanitizer.h#L62-L351)；`process_one_log()` 主循环与 `m_valid_pos` 推进 [log_sanitizer_impl.hpp L97-213](sql/binlog/log_sanitizer_impl.hpp#L97-L213) |
| [binlog_index.h](sql/binlog_index.h) / [binlog_index.cc](sql/binlog_index.cc) | 索引文件读写、crash-safe 更新与注册清理 | `Binlog_index` [binlog_index.h L102-341](sql/binlog_index.h#L102-L341)；`add_log_to_index` [binlog_index.cc L511-544](sql/binlog_index.cc#L511-L544)；`move_crash_safe_index_file_to_index_file` [L546-682](sql/binlog_index.cc#L546-L682)；`remove_logs_outside_range_from_index` [L684-724](sql/binlog_index.cc#L684-L724)；`log_in_use` [L736-752](sql/binlog_index.cc#L736-L752)；`purge_index_entry` [L881-990](sql/binlog_index.cc#L881-L990)；`Binlog_index_monitor::add_log_to_index` [L1067-1082](sql/binlog_index.cc#L1067-L1082) |
| [rpl_commit_stage_manager.h](sql/rpl_commit_stage_manager.h) / [rpl_commit_stage_manager.cc](sql/rpl_commit_stage_manager.cc) | 组提交阶段队列与票据等待 | `Commit_stage_manager` 与 `StageID` [h L41-172](sql/rpl_commit_stage_manager.h#L41-L172)；`wait_for_ticket_turn` [cc L186-227](sql/rpl_commit_stage_manager.cc#L186-L227)；`append_to` [L229-236](sql/rpl_commit_stage_manager.cc#L229-L236)；`enroll_for` [L238-424](sql/rpl_commit_stage_manager.cc#L238-L424)；`wait_count_or_timeout` [L456-477](sql/rpl_commit_stage_manager.cc#L456-L477)；`signal_done` [L500-515](sql/rpl_commit_stage_manager.cc#L500-L515)；票据窗口推进 [L517-563](sql/rpl_commit_stage_manager.cc#L517-L563) |
| [rpl_context.cc](sql/rpl_context.cc) | BGC 上下文与轮转设置聚合 | `Binlog_group_commit_ctx::assign_ticket` [L255-262](sql/rpl_context.cc#L255-L262)；`aggregate_rotate_settings` [L297-306](sql/rpl_context.cc#L297-L306) |
| [rpl_binlog_sender.cc](sql/rpl_binlog_sender.cc) | dump 线程发送 binlog | `run` [L386-495](sql/rpl_binlog_sender.cc#L386-L495)；`send_binlog` [L497-535](sql/rpl_binlog_sender.cc#L497-L535)；`get_binlog_end_pos` [L537-564](sql/rpl_binlog_sender.cc#L537-L564)；心跳 [L566-571](sql/rpl_binlog_sender.cc#L566-L571)；`send_format_description_event` [L1106](sql/rpl_binlog_sender.cc#L1106)；`read_event` [L1232-1285](sql/rpl_binlog_sender.cc#L1232-L1285) |
| [handler.h](sql/handler.h) / [handler.cc](sql/handler.cc) | 行日志调用入口与 `ha_recover` 契约 | `Xid_commit_list` / `Xa_state_list` [handler.h L1270-1314](sql/handler.h#L1270-L1314)；`ha_recover` 裁决规则文档与声明 [L7816-7864](sql/handler.h#L7816-L7864)；`binlog_log_row` [handler.cc L8072-8141](sql/handler.cc#L8072-L8141) |
| [sys_vars.cc](sql/sys_vars.cc) | Binlog 相关系统变量与默认值 | `binlog_cache_size` [L1296-1304](sql/sys_vars.cc#L1296-L1304)；`binlog_group_commit_sync_delay` / `..._no_delay_count` [L1328-1345](sql/sys_vars.cc#L1328-L1345)；`binlog_format` [L1565-1578](sql/sys_vars.cc#L1565-L1578)；`binlog_row_image` [L1612-1625](sql/sys_vars.cc#L1612-L1625)；`binlog_row_metadata` [L1628-1635](sql/sys_vars.cc#L1628-L1635)；`binlog_transaction_compression` / `..._level_zstd` [L1648-1662](sql/sys_vars.cc#L1648-L1662)；`binlog_order_commits` [L1748-1752](sql/sys_vars.cc#L1748-L1752)；`binlog_expire_logs_seconds` / `..._auto_purge` [L2198-2215](sql/sys_vars.cc#L2198-L2215)；`binlog_error_action` [L2417-2423](sql/sys_vars.cc#L2417-L2423)；`max_binlog_cache_size` / `max_binlog_stmt_cache_size` [L2823-2836](sql/sys_vars.cc#L2823-L2836)；`max_binlog_size` [L2856-2862](sql/sys_vars.cc#L2856-L2862)；`binlog_checksum` [L4655-4662](sql/sys_vars.cc#L4655-L4662)；`sync_binlog` [L6294-6300](sql/sys_vars.cc#L6294-L6300)；`binlog_row_value_options` [L7037-7049](sql/sys_vars.cc#L7037-L7049)；`binlog_row_event_max_size` [L7213-7220](sql/sys_vars.cc#L7213-L7220) |
| [libbinlogevents/include/binlog_event.h](libbinlogevents/include/binlog_event.h) | 旧头文件转发（已弃用） | `DEPRECATE_HEADER(libbinlogevents_include_binlog_event)` [L24-30](libbinlogevents/include/binlog_event.h#L24-L30) |

---

## 参考

源码文档与说明：

1. 本仓库内嵌文档：[libs/mysql/binlog/readme.md](libs/mysql/binlog/readme.md)（Binlog 事件库）、[libs/mysql/binlog/event/readme.md](libs/mysql/binlog/event/readme.md)、[libs/mysql/binlog/event/binlog_event.h](libs/mysql/binlog/event/binlog_event.h) 中的 Common-Header / Common-Footer / Binary Format 注释
2. `sql/binlog/recovery.h`、`sql/binlog/log_sanitizer.h`、`sql/binlog/group_commit/bgc_ticket_manager.h` 中的类级文档注释
3. MySQL 8.4 Reference Manual: The Binary Log — <https://dev.mysql.com/doc/refman/8.4/en/binary-log.html>

本文使用的本地源码基线：

- 仓库：`D:\MySQL\mysql-server-trunk\mysql-server-trunk`（`MYSQL_VERSION` = 26.10.0 Innovation，见 [MYSQL_VERSION](MYSQL_VERSION)）
- 主要目录：`libs/mysql/binlog/event`、`sql`（`binlog.cc`、`log_event.cc`、`rpl_binlog_sender.cc`、`rpl_commit_stage_manager.cc` 等）、`sql/binlog`（`binlog_ofile`、`binlog_tc_log`、`group_commit`、`recovery`、`log_sanitizer`）
- 配套文档：[庖丁解 InnoDB 之 REDO Log（源码整理版）](/posts/mysql/innodb-redo-log/)、[庖丁解 InnoDB 之 Undo Log（源码整理版）](/posts/mysql/innodb-undo-log/)、[MySQL 面试问答（源码整理版）](/posts/mysql/mysql-interview-qa/)
