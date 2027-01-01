---
title: "庖丁解 InnoDB 之 Undo Log（源码整理版）"
date: 2026-12-23T22:26:19+08:00
lastmod: 2026-12-23T22:26:19+08:00
draft: false
categories: ["MySQL"]
tags: ["InnoDB", "Undo Log", "MySQL", "源码"]
series: ["庖丁解 MySQL 源码整理"]
order: 5
ShowToc: false
---
> **文档编号：v1**
>
> 源码基线：MySQL **26.10.0 Innovation** trunk（本仓库 [MYSQL_VERSION:1-6](MYSQL_VERSION#L1-L6)，上一 LTS 为 9.7.0）
>
> 整理骨架：CatKang《庖丁解InnoDB之Undo LOG》（2021-10-30，基于 MySQL 8.0）。本文沿用原文的章节顺序与核心论点，逐节回到本仓库源码重新核对，并补充当前 trunk 的结构体、常量、页内布局、函数调用链与行号证据。
>
> 阅读约定：
> - 文内形如 `[trx0rec.cc:2116](storage/innobase/trx/trx0rec.cc#L2116-L2373)` 的链接指向本仓库源码；行号以当前工作区为准，升级后可能漂移，请以函数名为准。
> - 代码块均为源码**节选**，有省略时会显式标注；中文注释为本文添加。
> - 原文有意省略的 XA、GTID、虚拟列、外部存储字段（BLOB）、临时表等内容，本文只在必要处点到为止，并在相关位置注明“本文从略”。
> - 原文基于 MySQL 8.0，本仓库为 26.10.0 trunk；能由当前源码直接验证的差异集中汇总在[附录 A](#附录-a-版本差异速查)。

| 版本 | 日期 | 变更摘要 |
| --- | --- | --- |
| v1 | 2026-12-23 | 按 CatKang 原文目录重建 Undo Log 专题文档；基于 MySQL 26.10.0 trunk 源码补充各层结构、函数、调用链、源码摘录与 8.0→trunk 差异速查 |

---

## 目录

- [1. Undo Log 的作用](#1-undo-log-的作用)
  - [1.1 事务回滚](#11-事务回滚)
  - [1.2 MVCC 多版本并发控制](#12-mvcc-多版本并发控制)
- [2. 什么样的 Undo Log](#2-什么样的-undo-log)
  - [2.1 逻辑日志：记录的是“行级历史语义”，不是页内物理偏移](#21-逻辑日志记录的是行级历史语义不是页内物理偏移)
  - [2.2 Undo Data：Undo 本身也要靠 Redo 保证持久性](#22-undo-dataundo-本身也要靠-redo-保证持久性)
- [3. Undo Record 中的内容](#3-undo-record-中的内容)
  - [3.1 Insert 类型的 Undo Record](#31-insert-类型的-undo-record)
  - [3.2 Update 类型的 Undo Record](#32-update-类型的-undo-record)
- [4. Undo Record 的组织方式](#4-undo-record-的组织方式)
  - [4.1 逻辑组织方式：Undo Log](#41-逻辑组织方式undo-log)
  - [4.2 物理组织格式：Undo Segment](#42-物理组织格式undo-segment)
  - [4.3 文件组织方式：Undo Tablespace](#43-文件组织方式undo-tablespace)
  - [4.4 内存组织结构](#44-内存组织结构)
- [5. Undo 的写入](#5-undo-的写入)
  - [5.0 第一步：事务启动时分配 Rollback Segment](#50-第一步事务启动时分配-rollback-segment)
  - [5.1 首次修改：分配 Undo Segment](#51-首次修改分配-undo-segment)
  - [5.2 写 Undo Record：追加到当前 Undo Page](#52-写-undo-record追加到当前-undo-page)
  - [5.3 事务结束：改状态、进缓存、挂 History List、推 Purge Queue](#53-事务结束改状态进缓存挂-history-list推-purge-queue)
- [6. Undo for Rollback](#6-undo-for-rollback)
  - [6.1 回滚执行框架](#61-回滚执行框架)
  - [6.2 Insert Undo Record 的回滚：`row_undo_ins`](#62-insert-undo-record-的回滚row_undo_ins)
  - [6.3 Update Undo Record 的回滚：`row_undo_mod`](#63-update-undo-record-的回滚row_undo_mod)
  - [6.4 回滚过程中的 Undo 空间回收](#64-回滚过程中的-undo-空间回收)
- [7. Undo for MVCC](#7-undo-for-mvcc)
  - [7.1 ReadView 与可见性规则](#71-readview-与可见性规则)
  - [7.2 一致性读入口：聚簇记录可见就先返回，不可见就找历史版本](#72-一致性读入口聚簇记录可见就先返回不可见就找历史版本)
  - [7.3 单步回溯：`trx_undo_prev_version_build()`](#73-单步回溯trx_undo_prev_version_build)
  - [7.4 完整示例（对应原文 undo_mvcc 图）](#74-完整示例对应原文-undo_mvcc-图)
- [8. Undo for Crash Recovery](#8-undo-for-crash-recovery)
  - [8.1 Redo 如何保护 Undo](#81-redo-如何保护-undo)
  - [8.2 启动流程：重建 Undo 内存结构并识别未结束事务](#82-启动流程重建-undo-内存结构并识别未结束事务)
  - [8.3 与原文描述的两点对齐/修正](#83-与原文描述的两点对齐修正)
- [9. Undo 的清理](#9-undo-的清理)
  - [9.0 清理水位：purge view 与 `m_lowest_needed_trx_no`](#90-清理水位purge-view-与-m_lowest_needed_trx_no)
  - [9.1 扫描一批要清理的 Undo Records](#91-扫描一批要清理的-undo-records)
  - [9.2 Undo Purge](#92-undo-purge)
  - [9.3 Undo Truncate](#93-undo-truncate)
  - [9.4 Undo Tablespace Truncate](#94-undo-tablespace-truncate)
- [10. 总结](#10-总结)
  - [10.1 五个层级对照表](#101-五个层级对照表)
  - [10.2 六大功能对照表](#102-六大功能对照表)
- [附录 A 版本差异速查](#附录-a-版本差异速查)
- [附录 B 源码索引](#附录-b-源码索引)
- [参考](#参考)

---

## 1. Undo Log 的作用

Undo Log 横贯 InnoDB 的两大核心机制：**并发控制（MVCC）** 与 **故障恢复（Crash Recovery / 回滚）**。和只服务于恢复的普通回滚日志不同，InnoDB 的 Undo 在正常运行时就是多版本数据的载体，所以它**既是日志又是数据**。

### 1.1 事务回滚

先看原子性（Atomicity）在存储层怎么落地：

- 如果只在事务提交时才允许把修改写盘（No-Steal），内存压力大、提交时随机 I/O 集中，性能不可接受。
- InnoDB 允许未提交的脏页提前刷盘（Steal），代价是崩溃后必须能把未提交事务已经落盘的部分**抹掉**。
- 做法：每次修改聚簇索引记录前，先把“修改前是什么样”写进 Undo Log。崩溃恢复或运行时回滚时，按 Undo Log 逆序做逆向操作，恢复原值。

写 Undo 的统一入口是 `trx_undo_report_row_operation()`（[trx0rec.h:151-177](storage/innobase/include/trx0rec.h#L151-L177)、实现见 [trx0rec.cc:2116-2373](storage/innobase/trx/trx0rec.cc#L2116-L2373)）：插入聚簇索引记录时写一条 Insert Undo Record，更新/删除标记时写一条 Update Undo Record，返回的 `roll_ptr` 会被写进聚簇索引记录的 `DB_ROLL_PTR` 列。

正常运行时也会复用同一套 Undo 做回滚：用户显式 `ROLLBACK`、语句失败回滚、`SAVEPOINT` 回滚、死锁被选为牺牲者、以及崩溃恢复后的异步回滚，最终都走到 `row_undo()`（[row0undo.cc:309-375](storage/innobase/row/row0undo.cc#L309-L375)）。这部分详见[第 6 章](#6-undo-for-rollback)。

### 1.2 MVCC 多版本并发控制

MVCC 的目标是让只读事务的普通 `SELECT`（一致性非锁定读）不等待写事务、也不加锁，就能读到“自己那个快照”下的记录版本。

InnoDB 的实现方式：

1. 读事务首次读取时打开一份 **ReadView**，记录此刻活跃读写事务的 ID 集合与上下界（[read0types.h:243-274](storage/innobase/include/read0types.h#L243-L274)）。
2. 聚簇索引记录头上有 `DB_TRX_ID`（最后修改它的事务 ID）和 `DB_ROLL_PTR`（指向该事务写入的 Undo Record）。
3. 若记录的 `DB_TRX_ID` 对 ReadView 不可见，就沿着 `DB_ROLL_PTR` 找到 Undo Record，解析出“上一个版本”的旧值和更早的 `DB_TRX_ID / DB_ROLL_PTR`，构造出历史版本再判断可见性，直到找到可见版本或到达插入起点。

构造历史版本的核心函数是 `trx_undo_prev_version_build()`（[trx0rec.cc:2450-2660](storage/innobase/trx/trx0rec.cc#L2450-L2660)）。这部分详见[第 7 章](#7-undo-for-mvcc)。

```mermaid
flowchart LR
    MOD["写事务修改聚簇索引记录"] --> UREC["写入 Undo Record"]
    UREC --> CHAIN["DB_ROLL_PTR 版本链"]
    CHAIN --> RB["运行时/崩溃恢复回滚<br/>row_undo"]
    CHAIN --> MVCC["一致性读构建历史版本<br/>trx_undo_prev_version_build"]
```

---

## 2. 什么样的 Undo Log

原文的核心结论是：InnoDB 的 Undo Log 是**基于事务的逻辑日志（Logical Logging）**，并且被当作**数据（Undo Data）**来维护。源码可以从三个角度印证。

### 2.1 逻辑日志：记录的是“行级历史语义”，不是页内物理偏移

Redo Log 是物理/页级日志（记录“某页某偏移改成什么”），因此重放不依赖事务边界，也方便并发重放。Undo 的消费方式完全不同：

- 回滚要按**事务内 undo_no 的顺序逆序**撤销一条条行操作；
- MVCC 要能针对任意一条聚簇索引记录独立地**重建单个版本**，而数据库运行期间数据页可能已经分裂、合并、重组，Undo 记录不能依赖写入时的页内位置。

所以一条 Undo Record 记录的是逻辑信息：`undo_no`、`table_id`、用于定位聚簇记录的完整唯一键（Row Ref）、被更新列的旧值（update vector），以及旧版本的 `DB_TRX_ID` 和 `DB_ROLL_PTR`。解析逻辑见 `trx_undo_rec_get_pars()`（[trx0rec.cc:554-589](storage/innobase/trx/trx0rec.cc#L554-L589)）、`trx_undo_rec_get_row_ref()`（[trx0rec.cc:682-723](storage/innobase/trx/trx0rec.cc#L682-L723)）、`trx_undo_update_rec_get_update()`（[trx0rec.cc:1725-1915](storage/innobase/trx/trx0rec.cc#L1725-L1915)）。因此 Undo 的“重放”（回滚）逻辑只依赖表和索引语义，不随物理页布局变化。

### 2.2 Undo Data：Undo 本身也要靠 Redo 保证持久性

Undo 页面不是“影子文件”，它有自己的页类型 `FIL_PAGE_UNDO_LOG = 2`（[fil0fil.h:1574](storage/innobase/include/fil0fil.h#L1574)）、自己的段管理（FSP File Segment）、自己的页头和链表，所以 Undo 数据本身也像普通数据页一样被 Redo 保护。

与 Undo 相关的 Redo 日志类型定义在 [mtr0types.h:112-124](storage/innobase/include/mtr0types.h#L112-L124)，在重放分派中由 [log0redo.cc:635-663](storage/innobase/log/log0redo.cc#L635-L663) 处理：

| Redo 类型 | 值 | 写入位置 | 作用 |
| --- | --- | --- | --- |
| `MLOG_UNDO_INIT` | 22 | `trx_undo_page_init_log()`（[trx0undo.cc:339-347](storage/innobase/trx/trx0undo.cc#L339-L347)） | 初始化一个 Undo Page 的页头（page type / start / free） |
| `MLOG_UNDO_HDR_CREATE` | 25 | `trx_undo_header_create_log()`（[trx0undo.cc:488-496](storage/innobase/trx/trx0undo.cc#L488-L496)） | 在页上创建新的 Undo Log Header（带 trx_id） |
| `MLOG_UNDO_HDR_REUSE` | 24 | `trx_undo_insert_header_reuse_log()`（[trx0undo.cc:830-838](storage/innobase/trx/trx0undo.cc#L830-L838)） | 复用 cached insert undo log 的 header |
| `MLOG_UNDO_INSERT` | 20 | `trx_undof_page_add_undo_rec_log()`（[trx0rec.cc:70-102](storage/innobase/trx/trx0rec.cc#L70-L102)） | 写入一条 Undo Record（携带记录主体字节） |
| `MLOG_UNDO_ERASE_END` | 21 | `trx_undo_erase_page_end()`（[trx0rec.cc:2083-2096](storage/innobase/trx/trx0rec.cc#L2083-L2096)） | 当记录放不下时，抹掉页尾半截写入区域 |

```cpp
// [trx0rec.cc:74-101] 节选（有省略）：写入一条 Undo Record 时同时写 MLOG_UNDO_INSERT
if (!mlog_open(mtr, 11 + 13 + MLOG_BUF_MARGIN, log_ptr)) {
  return;
}
log_ptr = mlog_write_initial_log_record_fast(undo_page, MLOG_UNDO_INSERT,
                                             log_ptr, mtr);
len = new_free - old_free - 4;   // 去掉头尾各 2 字节的 prev/next 指针
mach_write_to_2(log_ptr, len);
// ... 把 undo_page + old_free + 2 起始的 len 字节 Undo Record 内容写进 redo
mlog_close(mtr, log_ptr + len);
```

Undo 页上的其他修改（更新页头空闲偏移、history list 指针、slot 置 `FIL_NULL` 等）则通过通用 `MLOG_2BYTES/4BYTES/8BYTES/STRING` 等 Redo 记录保护。因此 **Undo 的原子性与持久性统一交给 redo**：崩溃恢复先重放 redo 把 Undo 的磁盘组织结构恢复出来，再用 Undo 回滚未提交事务。

---

## 3. Undo Record 中的内容

一条 Undo Record 对应聚簇索引上的一次行级修改。无论 Insert 还是 Update，所有记录都有统一的“信封”：

- **记录开头 2 字节**：指向**下一条** Undo Record 在本页内的偏移（记录写入时由 `trx_undo_page_set_next_prev_and_add()` 回填，[trx0rec.cc:184-231](storage/innobase/trx/trx0rec.cc#L184-L231)）；
- **记录结尾 2 字节**：指向**上一条** Undo Record 在本页内的偏移；
- 中间依次是类型字节、`undo_no`、`table_id` 等公共参数与类型相关载荷。

因为开头 2 字节是 next 偏移，所以 `trx_undo_rec_copy()` 可以直接用 `next_undo_offset - undo_offset` 算出整条记录长度（[trx0rec.ic:83-98](storage/innobase/include/trx0rec.ic#L83-L98)）；反向找上一条则读 `rec - 2`（[trx0undo.ic:195-212](storage/innobase/include/trx0undo.ic#L195-L212)）。一条 Undo Record **不跨页**（见 [4.2](#42-物理组织格式undo-segment)）。

Undo Record 类型常量（[trx0rec.h:294-315](storage/innobase/include/trx0rec.h#L294-L315)）：

| 常量 | 值 | 含义 |
| --- | --- | --- |
| `TRX_UNDO_INSERT_REC` | 11 | 聚簇索引的新鲜插入 |
| `TRX_UNDO_UPD_EXIST_REC` | 12 | 更新一条未打删除标记的记录 |
| `TRX_UNDO_UPD_DEL_REC` | 13 | 更新一条已打删除标记的记录（重新插入/字段变化） |
| `TRX_UNDO_DEL_MARK_REC` | 14 | 只打删除标记，字段不变 |

### 3.1 Insert 类型的 Undo Record

写入函数是 `trx_undo_page_report_insert()`（[trx0rec.cc:483-550](storage/innobase/trx/trx0rec.cc#L483-L550)）。Insert Undo Record **只用于回滚**：回滚时按记录的主键把这条新插入聚簇记录（及其二级索引项）删掉即可，因此它不需要记录旧值和旧版本指针。MVCC 沿版本链走到 Insert 类型的 `roll_ptr` 就知道“到头了”（[trx0undo.ic:78-83](storage/innobase/include/trx0undo.ic#L78-L83)、[trx0rec.cc:2483-2486](storage/innobase/trx/trx0rec.cc#L2483-L2486)）。

```cpp
// [trx0rec.cc:511-540] 节选（有省略）：Insert Undo Record 主体
/* Reserve 2 bytes for the pointer to the next undo log record */
ptr += 2;
/* Store first some general parameters to the undo log */
*ptr++ = TRX_UNDO_INSERT_REC;                                // 1 字节类型
ptr += mach_u64_write_much_compressed(ptr, trx->undo_no);    // 事务内 undo 序号
ptr += mach_u64_write_much_compressed(ptr, index->table->id);// 表 ID
/* 再写入完整唯一键：聚簇索引的前 n_unique 个字段（主键，或隐藏 DB_ROW_ID） */
for (i = 0; i < dict_index_get_n_unique(index); i++) {
  const dfield_t *field = dtuple_get_nth_field(clust_entry, i);
  ulint flen = dfield_get_len(field);
  ptr += mach_write_compressed(ptr, flen);                   // 压缩后的长度
  if (flen != UNIV_SQL_NULL && flen != 0) {
    ut_memcpy(ptr, dfield_get_data(field), flen);            // 字段数据
    ptr += flen;
  }
}
// 若表上有虚拟列，trx_undo_report_insert_virtual() 追加索引虚拟列信息（本文从略）
return (trx_undo_page_set_next_prev_and_add(undo_page, ptr, mtr)); // 写头尾指针并记 redo
```

页内布局（`offset` 相对记录起始地址）：

| 偏移 | 大小 | 字段 | 说明 |
| --- | --- | --- | --- |
| 0 | 2 | next 指针 | 本记录结束偏移，即下一条记录起点 |
| 2 | 1 | type = 11 | `TRX_UNDO_INSERT_REC` |
| 3 | 1..11 | `undo_no` | u64 变长压缩 |
| 变长 | 1..11 | `table_id` | u64 变长压缩 |
| 变长 | 变长 × `n_unique` | Key Fields | 每个唯一键字段：压缩长度 + 数据（NULL 只有长度） |
| 可选 | 变长 | 虚拟列信息 | `index->table->n_v_cols > 0` 时写入，本文从略 |
| 末尾 | 2 | prev 指针 | 上一条 Undo Record 的页内偏移 |

要点：

- 原文说“Insert Undo Record 只需要记录对应 Record 的 Key”，对应源码里的 `dict_index_get_n_unique(index)` 个字段；对无主键表，聚簇索引的隐藏 `DB_ROW_ID` 也会在这里被记录，回滚同样能定位。
- 没有 `trx_id` / `roll_ptr` / update vector：新插入记录的 `DB_TRX_ID` 就是当前事务，`DB_ROLL_PTR` 指向本条 Insert Undo Record（最高位 `is_insert=1`）。
- 回滚解析入口是 `row_undo_ins_parse_undo_rec()`（[row0uins.cc:312-363](storage/innobase/row/row0uins.cc#L312-L363)）：`trx_undo_rec_get_pars()` 取出类型/表，再用 `trx_undo_rec_get_row_ref()` 把 Key Fields 还原成 `dtuple_t` 行引用。

### 3.2 Update 类型的 Undo Record

更新一条已有记录、删除（打删除标记）、或更新一条已删除标记的记录，都会走 `trx_undo_page_report_modify()`（[trx0rec.cc:1153-1700](storage/innobase/trx/trx0rec.cc#L1153-L1700)）。三种类型由“有没有 update vector”和“记录当前是否 delete-marked”决定（[trx0rec.cc:1218-1230](storage/innobase/trx/trx0rec.cc#L1218-L1230)）：

| 场景 | 记录的 `rec_type` | 逆向回滚动作 |
| --- | --- | --- |
| `update != nullptr`，记录当前未删除标记 | `TRX_UNDO_UPD_EXIST_REC`（12） | 用旧值恢复被改字段 |
| `update == nullptr`（DELETE / 更新索引列导致的删除标记） | `TRX_UNDO_DEL_MARK_REC`（14） | 去掉删除标记、恢复字段（若索引列变过） |
| `update != nullptr`，记录当前已删除标记（重新插入） | `TRX_UNDO_UPD_DEL_REC`（13） | 恢复删除标记与旧值 |

类型不是单独一个字节，而是和“编译信息 + 标志位”复用同一个 `type_cmpl` 字节（[trx0rec.h:299-359](storage/innobase/include/trx0rec.h#L299-L359)）：

| 位 | 掩码 | 含义 |
| --- | --- | --- |
| bit 0..3 | `0x0F` | 记录类型（11/12/13/14） |
| bit 4..5 | `0x30` | `cmpl_info`（如 `UPD_NODE_NO_ORD_CHANGE`，乘以 16 后 OR 进类型） |
| bit 6 | `0x40` = `TRX_UNDO_MODIFY_BLOB` | Undo Record 含 LOB 部分更新信息；modify 记录**总是**置此位，因此类型字节后会多一个 1 字节 flag |
| bit 7 | `0x80` = `TRX_UNDO_UPD_EXTERN` | 本次更新动了外部存储字段，purge 需要处理 LOB |

```cpp
// [trx0rec.cc:1213-1272] 节选（有省略）：Update Undo Record 的“公共参数 + 旧版本系统列”部分
ptr += 2;                                  // 预留 next 指针
if (!update) {
  type_cmpl = TRX_UNDO_DEL_MARK_REC;       // 删除标记
} else if (rec_get_deleted_flag(rec, dict_table_is_comp(table))) {
  type_cmpl = TRX_UNDO_UPD_DEL_REC;        // 更新已删除标记记录（重新插入）
} else {
  type_cmpl = TRX_UNDO_UPD_EXIST_REC;      // 普通更新
}
type_cmpl |= cmpl_info * TRX_UNDO_CMPL_INFO_MULT;
type_cmpl_ptr = ptr;
*ptr++ = (byte)type_cmpl;
*type_cmpl_ptr |= TRX_UNDO_MODIFY_BLOB;    // 总是置 bit6
*ptr++ = 0x00;                             // 新增的 1 字节 flag（当前恒为 0）
ptr += mach_u64_write_much_compressed(ptr, trx->undo_no);
ptr += mach_u64_write_much_compressed(ptr, table->id);
*ptr++ = (byte)rec_get_info_bits(rec, dict_table_is_comp(table)); // info bits
/* 旧版本的系统列：DB_TRX_ID 与 DB_ROLL_PTR */
trx_id = trx_read_trx_id(field);
ptr += mach_u64_write_compressed(ptr, trx_id);
ptr += mach_u64_write_compressed(ptr, trx_read_roll_ptr(field));
// 随后写入完整唯一键（Row Ref）、被更新列的旧值、以及 purge 需要的 ordering 字段旧值
```

完整布局如下（`offset` 相对记录起始地址）：

| 偏移 | 大小 | 字段 | 说明 |
| --- | --- | --- | --- |
| 0 | 2 | next 指针 | 页内下一条记录偏移 |
| 2 | 1 | `type_cmpl` | 类型（低 4 位）+ `cmpl_info`（bit4-5）+ LOB 标志（bit6/7） |
| 3 | 1 | flag | 因 `TRX_UNDO_MODIFY_BLOB` 置位而写入，当前为 `0x00` |
| 4 | 1..11 | `undo_no` | u64 变长压缩 |
| 变长 | 1..11 | `table_id` | u64 变长压缩 |
| 变长 | 1 | `info_bits` | 原记录 info bits（含 delete-mark 位） |
| 变长 | 1..10 | 旧 `trx_id` | 旧版本 `DB_TRX_ID`，压缩 |
| 变长 | 1..10 | 旧 `roll_ptr` | 旧版本 `DB_ROLL_PTR`，压缩；指向更老版本 |
| 变长 | 变长 × `n_unique` | Key Fields | 完整唯一键（Row Ref） |
| 变长 | 1 | `n_updated` | 仅 `UPD_EXIST_REC` / `UPD_DEL_REC` 写；`DEL_MARK_REC` 为 0 |
| 变长 | 变长 × `n_updated` | Update Fields | 每个被改字段：字段号（压缩）+ 旧值长度（压缩）+ 旧值字节；虚拟列/外部存储字段有扩展格式，本文从略 |
| 变长 | 2 + 变长 | Ordering Fields（partial row） | 当 `!update`（删除标记）或 `!(cmpl_info & UPD_NODE_NO_ORD_CHANGE)` 时写入：所有 `ord_part` 列的旧值，供 purge 构造二级索引项；开头 2 字节是本段总长度 |
| 末尾 | 2 | prev 指针 | 上一条 Undo Record 的页内偏移 |

几个源码层面的关键点：

1. **旧值的语义**：Update Fields 里存的是**修改前的历史值**，不是新值。重建历史版本时，InnoDB 先复制“当前版本”的聚簇记录，再用 update vector 中的旧值覆盖对应字段（见第 7 章 `row_upd_rec_in_place()`）。
2. **旧 `trx_id` 和旧 `roll_ptr` 是链式回溯的关键**：`trx_undo_update_rec_get_update()` 解析时会把这两个系统列额外注入 update vector 的两个尾部字段（`n_fields + 2`，[trx0rec.cc:1742-1778](storage/innobase/trx/trx0rec.cc#L1742-L1778)），这样构建出的旧版本天然带有自己的 `DB_TRX_ID` 与 `DB_ROLL_PTR`，可以继续向更老版本回溯。
3. **Ordering Fields 是 purge 的原料**：删除标记的物理记录要等 purge 才能真正删除；purge 要从**二级索引**里删掉对应项，需要能重建当时索引键值。所以删除标记或任何索引排序字段变化时，Undo Record 会把所有 `ord_part` 列的旧值再存一份（[trx0rec.cc:1499-1681](storage/innobase/trx/trx0rec.cc#L1499-L1681)），purge 侧用 `trx_undo_rec_get_partial_row()`（[trx0rec.cc:1921](storage/innobase/trx/trx0rec.cc#L1921)）读回。`cmpl_info & UPD_NODE_NO_ORD_CHANGE` 表示本次修改不涉及任何索引排序字段，此时不写这段，purge 可以直接跳过（[row0purge.cc:1051-1055](storage/innobase/row/row0purge.cc#L1051-L1055)）。
4. **记录尾部的写回**：所有字段写完后，写 `prev` 指针到记录末尾、把记录结束偏移回填到记录开头 2 字节、更新页头 `TRX_UNDO_PAGE_FREE`，并对整条新记录写 `MLOG_UNDO_INSERT`（[trx0rec.cc:1683-1699](storage/innobase/trx/trx0rec.cc#L1683-L1699)）。

---

## 4. Undo Record 的组织方式

原文从四个层面展开：**逻辑组织（Undo Log）→ 物理组织（Undo Segment）→ 文件组织（Undo Tablespace）→ 内存组织**。对应的层级关系可以概括为：

```text
Undo Tablespace（最多 127 个 undo 表空间）
  └─ Rollback Segment（每个表空间最多 128 个，innodb_rollback_segments 可调）
       └─ Undo Segment（Rollback Segment Header 中 1024 个 slot，每个 slot 指向一个 undo segment 首页）
            └─ Undo Log（一个事务一类操作的一条逻辑日志，可占多个 Undo Page）
                 └─ Undo Record（一条行操作的历史版本）
```

### 4.1 逻辑组织方式：Undo Log

一个事务在一次 DML 中可能产生多条 Undo Record。属于**同一事务、同一类（insert / update）、同一次 undo segment 生命周期**的 Undo Record 首尾相连，构成一条 **Undo Log**；开头有一个 **Undo Log Header**。当 cached update undo segment 复用时，同一个 Undo Segment 的首页上可以有**多个 Undo Log Header**（`TRX_UNDO_LOG_NEXT/PREV` 串起来），页内记录也按这些 header 的边界划分（源码注释见 [trx0undo.h:504-511](storage/innobase/include/trx0undo.h#L504-L511)、页内边界读取见 [trx0undo.ic:146-190](storage/innobase/include/trx0undo.ic#L146-L190)）。

```text
Undo Log = [ Undo Log Header ][ Undo Record 1 ][ Undo Record 2 ] ... [ Undo Record N ]
```

#### Undo Log Header 字段

偏移量相对 Header 起始位置；定义见 [trx0undo.h:541-576](storage/innobase/include/trx0undo.h#L541-L576) 与 [trx0undo.h:590-627](storage/innobase/include/trx0undo.h#L590-L627)：

| 偏移 | 大小 | 常量 | 含义 |
| --- | --- | --- | --- |
| 0 | 8 | `TRX_UNDO_TRX_ID` | 创建该 Undo Log 的事务 ID |
| 8 | 8 | `TRX_UNDO_TRX_NO` | 事务提交序号 `trx->no`；提交写 history list 时填写，purge 按它排序 |
| 16 | 2 | `TRX_UNDO_DEL_MARKS` | 该 log 内是否有删除标记（或外部字段更新）；建 header 时先保守写 true，提交时若 `undo->del_marks == false` 再写 false |
| 18 | 2 | `TRX_UNDO_LOG_START` | 本 Undo Log 第一条 Undo Record 的偏移；初始指向 Header 末尾，purge 从 log 头部截断时会推进 |
| 20 | 1 | `TRX_UNDO_FLAGS` | XID / GTID 标志位 |
| 21 | 1 | `TRX_UNDO_DICT_TRANS` | 是否为数据字典操作事务 |
| 22 | 8 | `TRX_UNDO_TABLE_ID` | 已废弃（deprecated） |
| 30 | 2 | `TRX_UNDO_NEXT_LOG` | 同一页上下一个 Undo Log Header 的偏移，0 表示没有 |
| 32 | 2 | `TRX_UNDO_PREV_LOG` | 同一页上前一个 Undo Log Header 的偏移，0 表示没有 |
| 34 | 12 | `TRX_UNDO_HISTORY_NODE` | FLST 节点（6+6 字节），把本 Undo Log 挂到 Rollback Segment 的 History List 上 |
| — | — | `TRX_UNDO_LOG_OLD_HDR_SIZE` | 旧式 Header 到偏移 46 结束（`34 + FLST_NODE_SIZE`） |
| 46 | 140 | XA XID | `TRX_UNDO_XA_FORMAT`(4) + `TRID_LEN`(4) + `BQUAL_LEN`(4) + `XIDDATASIZE`(128)，到偏移 186 |
| 186 | 65 | GTID（可选） | version(1) + GTID(64)；仅 update undo 且需要持久化 GTID 时使用，到偏移 251 |
| 251 | 64 | XA Prepare GTID（可选） | 外部 XA 事务同时存 prepare 与 commit GTID 时使用，到偏移 315 |

补充说明：

- `trx_undo_header_create()`（[trx0undo.cc:505-569](storage/innobase/trx/trx0undo.cc#L505-L569)）先把 Header 写到 `TRX_UNDO_ACTIVE` 状态、设置页头 `PAGE_START/PAGE_FREE = free + TRX_UNDO_LOG_OLD_HDR_SIZE`，写 `TRX_UNDO_TRX_ID`、`TRX_UNDO_DEL_MARKS = true`、`TRX_UNDO_LOG_START`、`NEXT/PREV_LOG`，并写入 `MLOG_UNDO_HDR_CREATE`。
- 随后 `trx_undo_header_add_space_for_xid()`（[trx0undo.cc:788-827](storage/innobase/trx/trx0undo.cc#L788-L827)）在旧式 Header 后**总是预留 XA Header 空间**（无 GTID 时也扩到 186 字节），需要持久化 GTID 时再额外扩到 251 或 315 字节，并同步更新 `PAGE_START / PAGE_FREE / TRX_UNDO_LOG_START`。所以源码注释说 XID 在每个 undo log 里“浪费约 150 字节”（[trx0undo.h:578-584](storage/innobase/include/trx0undo.h#L578-L584)）。在 16KB 页、无 GTID 的普通 Undo Log 中，Undo Log Header 从页内偏移 86 开始，第一条 Undo Record 从 `86 + 186 = 272` 开始。
- 原文说 “Log Start Offset 中记录 Undo Log Header 的结束位置，方便之后 Header 中增加内容时的兼容”：源码中它初始化为 Header（含预留 XA/GTID 区）结束位置，同时 purge 头部截断后会向下推进（见 9.3），与源码注释“this is not necessarily the same as this log header end offset”一致（[trx0undo.h:548-551](storage/innobase/include/trx0undo.h#L548-L551)）。

#### Rollptr 版本链

每条聚簇索引记录的 `DB_ROLL_PTR` 是 7 字节（56 bit，`DATA_ROLL_PTR_LEN = 7`，[data0type.h:191](storage/innobase/include/data0type.h#L191)），由 `trx_undo_build_roll_ptr()` 构造、`trx_undo_decode_roll_ptr()` 解码（[trx0undo.ic:39-74](storage/innobase/include/trx0undo.ic#L39-L74)）：

```cpp
// [trx0undo.ic:45-55] 节选：构造 roll_ptr
inline roll_ptr_t trx_undo_build_roll_ptr(bool is_insert, space_id_t space_id,
                                          page_no_t page_no, ulint offset) {
  ut_ad(offset < 65536);
  // undo 表空间用 undo space number（1..127）；临时表空间不是 undo tablespace，记 0
  ulint id =
      (fsp_is_undo_tablespace(space_id) ? undo_truncate::id2num(space_id) : 0);
  roll_ptr_t roll_ptr = (roll_ptr_t)is_insert << 55 | (roll_ptr_t)id << 48 |
                        (roll_ptr_t)page_no << 16 | offset;
  return (roll_ptr);
}
```

| 位段 | 宽度 | 含义 |
| --- | --- | --- |
| bit 55 | 1 | `is_insert`：1 表示 Insert Undo Record（版本链终点） |
| bit 48..54 | 7 | `undo_num`：Undo 表空间编号 1..127；0 用于临时表空间等非 undo 表空间 |
| bit 16..47 | 32 | Undo Page 页号 |
| bit 0..15 | 16 | 页内偏移（偏移量上限 64KB，覆盖最大 64KB 页） |

解码时 `trx_undo_num_to_space_id(num, is_temp)` 把 7 位编号还原为 `space_id`（[trx0rseg.ic:138-166](storage/innobase/include/trx0rseg.ic#L138-L166)）。源码注释明确说明“After 8.0 this is an undo space number”，这是 trunk 与 8.0 的一个明确差异，详见[附录 A](#附录-a-版本差异速查)。

**示例（对应原文 undo_logicial 图）**：表 `t`，主键 `id`，记录 `id=1` 的值 `a` 先后被三个事务修改：

| 步骤 | 事务 | 操作 | 写入的 Undo Record | 新记录的 DB_TRX_ID / DB_ROLL_PTR |
| --- | --- | --- | --- | --- |
| 1 | I | `INSERT (1, 'A')` | Insert Undo Record：`key id=1` | `I` / 指向 I 的 Insert Undo Record（`is_insert=1`） |
| 2 | J | `UPDATE a='A' → 'B'` | Update Undo Record：旧 `trx_id=I`、旧 `roll_ptr=` I 的 insert rollptr、`key id=1`、`a` 旧值 `A` | `J` / 指向 J 的 Update Undo Record |
| 3 | K | `UPDATE a='B' → 'C'` | Update Undo Record：旧 `trx_id=J`、旧 `roll_ptr=` J 的 rollptr、`key id=1`、`a` 旧值 `B` | `K` / 指向 K 的 Update Undo Record |

```mermaid
flowchart LR
    IDX["聚簇索引记录 id=1, a=C<br/>DB_TRX_ID=K<br/>DB_ROLL_PTR"] -->|"roll_ptr"| UK["K 的 Update Undo Record<br/>old trx_id=J<br/>old roll_ptr<br/>key id=1<br/>field a 旧值=B"]
    UK -->|"解析得到的 old roll_ptr"| UJ["J 的 Update Undo Record<br/>old trx_id=I<br/>old roll_ptr<br/>key id=1<br/>field a 旧值=A"]
    UJ -->|"解析得到的 old roll_ptr"| UI["I 的 Insert Undo Record<br/>key id=1"]
    UI -->|"is_insert=1"| TAIL["版本链终点"]
```

注意每个事务（I/J/K）各有自己的 Undo Log（各有自己的 Undo Log Header），三条 Undo Record 分别落在三条 Undo Log 里；是 `roll_ptr` 把它们按“记录版本”的顺序串成链，而不是按页内 prev/next 串成链。页内 prev/next 只在**同一条 Undo Log 内部**按写入顺序串联。

### 4.2 物理组织格式：Undo Segment

一个事务写 Undo 时，必须先通过 Rollback Segment 拿到一个 **Undo Segment**（在 Rollback Segment Header 的 slot 数组里占一个 slot）。Undo Segment 需要的 16KB 页由 **FSP File Segment**（`TRX_UNDO_FSEG_HEADER`）管理，和索引的叶子/非叶子 segment 是同一套机制：

- 创建首页：`fseg_create_general(space, 0, TRX_UNDO_SEG_HDR + TRX_UNDO_FSEG_HEADER, true, mtr)`（[trx0undo.cc:448-450](storage/innobase/trx/trx0undo.cc#L448-L450)）；
- 追加页：`fseg_alloc_free_page_general(...)`（[trx0undo.cc:962-964](storage/innobase/trx/trx0undo.cc#L962-L964)）；
- 释放页/段：`fseg_free_page()`（[trx0undo.cc:1032-1033](storage/innobase/trx/trx0undo.cc#L1032-L1033)）、`fseg_free_step()`（[trx0undo.cc:1278](storage/innobase/trx/trx0undo.cc#L1278)）。

#### 页内布局（16KB 页为例）

基础常量：`FIL_PAGE_DATA = 38`（页头 38 字节）、`FIL_PAGE_DATA_END = 8`（页尾）、`FSEG_PAGE_DATA = FIL_PAGE_DATA`（[fil0types.h:111-128](storage/innobase/include/fil0types.h#L111-L128)、[fsp0types.h:79](storage/innobase/include/fsp0types.h#L79)）；`FLST_NODE_SIZE = 12`、`FLST_BASE_NODE_SIZE = 16`（[fut0lst.h:50-53](storage/innobase/include/fut0lst.h#L50-L53)）；`FSEG_HEADER_SIZE = 10`（[fsp0types.h:94](storage/innobase/include/fsp0types.h#L94)）。

| 页内偏移 | 大小 | 结构 | 说明 |
| --- | --- | --- | --- |
| 0 | 38 | FIL Page Header | 页号、页类型（Undo Page 为 `FIL_PAGE_UNDO_LOG = 2`）、PREV/NEXT、LSN 等 |
| 38 | 18 | **Undo Page Header**（`TRX_UNDO_PAGE_HDR_SIZE`） | 见下表 |
| 56 | 30 | **Undo Segment Header**（仅 Undo Segment 首页） | 见下表 |
| 86 | 变长 | Undo Log Header + Undo Records | 第一个 Undo Log Header 从 86 开始；后续页从 `TRX_UNDO_PAGE_HDR + TRX_UNDO_PAGE_HDR_SIZE = 56` 开始放记录 |
| 页尾 - 8 | 8 | FIL Page Trailer | 校验/旧式页尾信息 |

Undo Page Header 各字段（定义见 [trx0undo.h:477-494](storage/innobase/include/trx0undo.h#L477-L494)，初始化见 [trx0undo.cc:375-394](storage/innobase/trx/trx0undo.cc#L375-L394)）：

| 相对页头偏移 | 页内偏移 | 大小 | 常量 | 含义 |
| --- | --- | --- | --- | --- |
| 0 | 38 | 2 | `TRX_UNDO_PAGE_TYPE` | `TRX_UNDO_INSERT(1)` 或 `TRX_UNDO_UPDATE(2)` |
| 2 | 40 | 2 | `TRX_UNDO_PAGE_START` | 最近一个 Undo Log 在本页第一条记录的起始偏移 |
| 4 | 42 | 2 | `TRX_UNDO_PAGE_FREE` | 本页第一个空闲字节偏移（已写入区域的末尾） |
| 6 | 44 | 12 | `TRX_UNDO_PAGE_NODE` | FLST 节点，把 Undo Segment 的所有页串成双向链表 |

Undo Segment Header 各字段（定义见 [trx0undo.h:513-534](storage/innobase/include/trx0undo.h#L513-L534)，初始化见 `trx_undo_seg_create()` [trx0undo.cc:464-477](storage/innobase/trx/trx0undo.cc#L464-L477)）：

| 相对段头偏移 | 页内偏移 | 大小 | 常量 | 含义 |
| --- | --- | --- | --- | --- |
| 0 | 56 | 2 | `TRX_UNDO_STATE` | `TRX_UNDO_ACTIVE/CACHED/TO_FREE/TO_PURGE/PREPARED...` |
| 2 | 58 | 2 | `TRX_UNDO_LAST_LOG` | 本 segment 首页上最后一个 Undo Log Header 的偏移，0 表示无 |
| 4 | 60 | 10 | `TRX_UNDO_FSEG_HEADER` | 管理本 Undo Segment 页空间的 FSEG Header（inode space/page/offset） |
| 14 | 70 | 16 | `TRX_UNDO_PAGE_LIST` | FLST Base Node：本 Undo Segment 所有 Undo Page 的链表（len + first + last） |

```mermaid
flowchart TB
    subgraph SEGPAGE["Undo Segment 首页 page_no=P0"]
        PH["Undo Page Header 38..55<br/>type / start / free / page node"]
        SH["Undo Segment Header 56..85<br/>state / last_log / fseg / page_list"]
        LH["Undo Log Header @86<br/>trx_id / trx_no / log_start / history node"]
        R1["Undo Record 1<br/>next 2B ... prev 2B"]
        R2["Undo Record 2<br/>next 2B ... prev 2B"]
    end
    subgraph P2["Undo Page 2 page_no=P1"]
        PH2["Undo Page Header 38..55"]
        R3["Undo Record 3<br/>next 2B ... prev 2B"]
    end
    subgraph P3["Undo Page 3 page_no=P2"]
        PH3["Undo Page Header 38..55"]
        R4["Undo Record 4<br/>next 2B ... prev 2B"]
    end
    SH -->|"TRX_UNDO_PAGE_LIST 双向链表"| PH2
    PH2 -->|"FLST page node"| PH3
    R1 -->|"next 2B 偏移"| R2
    R2 -->|"下一页首记录"| R3
    R3 -->|"next 2B 偏移"| R4
```

几个关键机制：

- **单条 Undo Record 不跨页**：`trx_undo_page_report_insert/modify()` 发现当前页剩余空间不足时直接返回 0；`trx_undo_report_row_operation()` 先用 `trx_undo_erase_page_end()` 抹掉页尾（写 `MLOG_UNDO_ERASE_END`），提交 mtr 后拿 rseg 锁调用 `trx_undo_add_page()` 分配新页再重试；若一个空页仍放不下，则丢弃刚分配的页并返回 `DB_UNDO_RECORD_TOO_BIG`（[trx0rec.cc:2269-2354](storage/innobase/trx/trx0rec.cc#L2269-L2354)）。
- **页的追加与回退**：`trx_undo_add_page()`（[trx0undo.cc:930-998](storage/innobase/trx/trx0undo.cc#L930-L998)）分配新页、`trx_undo_page_init()`、`flst_add_last()` 挂到 `TRX_UNDO_PAGE_LIST`，并 `undo->size++`、`rseg->incr_curr_size()`；回滚时 `trx_undo_truncate_end()` → `trx_undo_free_last_page()`（[trx0undo.cc:1053-1064](storage/innobase/trx/trx0undo.cc#L1053-L1064)）→ `trx_undo_free_page()`（[trx0undo.cc:1002-1051](storage/innobase/trx/trx0undo.cc#L1002-L1051)）把末尾页从链表摘除并归还 FSP。
- **短日志复用首页、长日志按需扩页**：`TRX_UNDO_PAGE_REUSE_LIMIT = 3 * UNIV_PAGE_SIZE / 4`（[trx0undo.h:498-502](storage/innobase/include/trx0undo.h#L498-L502)）。事务结束时若 `undo->size == 1` 且页头 `TRX_UNDO_PAGE_FREE < 3/4 页大小`，这个 Undo Segment 会被缓存复用；因此复用只发生在首页上（后续页仅在长日志扩展时分配）。同一事务内记录是顺序写、顺序回滚的栈式结构，靠记录头尾的 next/prev 指针在同页内双向移动，跨页时靠 `TRX_UNDO_PAGE_NODE` 链表找上一页/下一页（[trx0undo.cc:206-294](storage/innobase/trx/trx0undo.cc#L206-L294)）。
- **trunk 补充**：`trx_undo_add_page()` 还会把新页的 `FIL_PAGE_PREV` 指向“本事务最近一次引入新 tablespace id 的页”，用于加速扫描事务修改过的表空间（[trx0undo.cc:986-995](storage/innobase/trx/trx0undo.cc#L986-L995)），不影响 Undo 本身的语义。

### 4.3 文件组织方式：Undo Tablespace

#### 文件与表空间

- Undo 表空间最多 `FSP_MAX_UNDO_TABLESPACES = 127` 个，启动时默认有 `FSP_IMPLICIT_UNDO_TABLESPACES = 2` 个隐式 undo 表空间（`undo_001`、`undo_002`），其余可通过 `CREATE UNDO TABLESPACE` 显式创建（[fsp0types.h:425-444](storage/innobase/include/fsp0types.h#L425-L444)、[trx0undo_trunc.h:35-59](storage/innobase/include/trx0undo_trunc.h#L35-L59)）。
- Undo 表空间使用保留范围内的 `space_id`，并按“undo space number 1..127”编号（`undo_truncate::id2num` / `num2id`，[trx0undo_trunc.h:116-134](storage/innobase/include/trx0undo_trunc.h#L116-L134)）。`rollptr` 的 7 位字段存的就是这个 undo space number。
- 每个 undo 文件初始 16MB（`UNDO_INITIAL_SIZE_IN_PAGES`，[fil0fil.h:111-113](storage/innobase/include/fil0fil.h#L111-L113)），按需扩展；`innodb_max_undo_log_size` 控制触发 truncate 的阈值。
- 每个 Undo 表空间内的页布局：页 0 为 FSP Header，页 2 为 FSEG Inode 页（`FSP_FIRST_INODE_PAGE_NO = 2`），**页 3 固定为 Rollback Segment Array 页**（`FSP_RSEG_ARRAY_PAGE_NO = 3`，[fsp0types.h:150-181](storage/innobase/include/fsp0types.h#L150-L181)）。原文说的“第三个 Page 固定作为 128 个 Rollback Segment 的目录”对应这里的页 3。

#### Rollback Segment Array 页

```cpp
// [trx0rseg.cc:985-1021] 节选（有省略）：创建 undo 表空间的 RSEG_ARRAY 页
void trx_rseg_array_create(space_id_t space_id, mtr_t *mtr) {
  // 为该页分配独立 file segment，页号必须等于 FSP_RSEG_ARRAY_PAGE_NO(3)
  block = fseg_create(space_id, 0,
                      RSEG_ARRAY_HEADER + RSEG_ARRAY_FSEG_HEADER_OFFSET, mtr);
  ut_a(block->page.id.page_no() == FSP_RSEG_ARRAY_PAGE_NO);
  page = buf_block_get_frame(block);
  mlog_write_ulint(page + FIL_PAGE_TYPE, FIL_PAGE_TYPE_RSEG_ARRAY, MLOG_2BYTES, mtr);
  rsegs_header = page + RSEG_ARRAY_HEADER;
  mach_write_to_4(rsegs_header + RSEG_ARRAY_VERSION_OFFSET, RSEG_ARRAY_VERSION);
  mach_write_to_4(rsegs_header + RSEG_ARRAY_SIZE_OFFSET, 0);  // 当前 rseg 数量
  // 数组槽位用 0xff 填满（FIL_NULL），末尾保留 RSEG_ARRAY_RESERVED_BYTES 字节
  memset(ptr, 0xff, len);
  mlog_log_string(...);
}
```

RSEG_ARRAY 页内偏移（定义见 [trx0rseg.h:227-260](storage/innobase/include/trx0rseg.h#L227-L260)，访问函数见 [trx0rseg.ic:168-220](storage/innobase/include/trx0rseg.ic#L168-L220)）：

| 偏移 | 大小 | 常量 | 含义 |
| --- | --- | --- | --- |
| 38 | 4 | `RSEG_ARRAY_VERSION_OFFSET` | 版本号（`0x52534547 + 1`，即 "RSEG"+1） |
| 42 | 4 | `RSEG_ARRAY_SIZE_OFFSET` | 本表空间实际跟踪的 rseg 数量 |
| 46 | 10 | `RSEG_ARRAY_FSEG_HEADER_OFFSET` | 管理 RSEG_ARRAY 页的 FSEG Header |
| 56 | 4 × N | `RSEG_ARRAY_PAGES_OFFSET` | 每个槽 4 字节，存对应 Rollback Segment Header 的页号；`FIL_NULL` 表示空槽 |
| 页尾 - 200 | 200 | `RSEG_ARRAY_RESERVED_BYTES` | 预留 |

每个表空间的 rseg 数量由 `innodb_rollback_segments` 控制（`srv_rollback_segments`，默认 `FSP_MAX_ROLLBACK_SEGMENTS = 128`，范围 1..128，[ha_innodb.cc:23217-23225](storage/innobase/handler/ha_innodb.cc#L23217-L23225)、[srv0srv.cc:158-159](storage/innobase/srv/srv0srv.cc#L158-L159)）。启动扫描 RSEG_ARRAY 时从 slot 0 开始遇到 `FIL_NULL` 即停止（槽位连续存放、不挖洞，[trx0rseg.cc:576-638](storage/innobase/trx/trx0rseg.cc#L576-L638)）。

#### Rollback Segment Header 页

一个 Rollback Segment 是一页（由 FSEG 管理），页内从 `TRX_RSEG = FSEG_PAGE_DATA = 38` 开始布局（常量见 [trx0rseg.h:185-223](storage/innobase/include/trx0rseg.h#L185-L223)，创建见 [trx0rseg.cc:61-128](storage/innobase/trx/trx0rseg.cc#L61-L128)）：

| 页内偏移 | 大小 | 常量 | 含义 |
| --- | --- | --- | --- |
| 38 | 4 | `TRX_RSEG_MAX_SIZE` | rseg 允许的最大页数 |
| 42 | 4 | `TRX_RSEG_HISTORY_SIZE` | 挂在 history list 上的 undo log 总页数 |
| 46 | 16 | `TRX_RSEG_HISTORY` | FLST Base Node：已提交事务的 update undo log 链表（**队头最新，队尾最老**） |
| 62 | 10 | `TRX_RSEG_FSEG_HEADER` | 本 Rollback Segment 自身的 FSEG Header |
| 72 | 4 × `TRX_RSEG_N_SLOTS` | `TRX_RSEG_UNDO_SLOTS` | **undo segment slot 数组**：每个 4 字节存一个 Undo Segment 首页页号，`FIL_NULL` 为空闲 |
| 72 + 4×N | 8 | `TRX_RSEG_MAX_TRX_NO` | 曾加入本 rseg history list 的最大 `trx_no` |

其中 `TRX_RSEG_N_SLOTS = UNIV_PAGE_SIZE / 16`（[trx0rseg.h:186](storage/innobase/include/trx0rseg.h#L186)）：16KB 页时是 **1024** 个 slot（4KB 页为 256，64KB 页为 4096）。`TRX_RSEG_MAX_N_TRXS = TRX_RSEG_N_SLOTS / 2` 只有定义、当前 grep 不到使用点，实际并发上限由“空 slot 用尽”触发 `DB_TOO_MANY_CONCURRENT_TRXS`（[trx0undo.cc:430-439](storage/innobase/trx/trx0undo.cc#L430-L439)）。

#### 层级关系

```mermaid
flowchart TB
    TS["Undo Tablespace undo_001<br/>space_id 属于保留范围"] --> FSP["Page 0 FSP Header / Page 2 Inode"]
    TS --> RA["Page 3 RSEG_ARRAY<br/>version + size + fseg + page_no[0..N]"]
    RA -->|"slot 0"| RH0["Rollback Segment Header page 0"]
    RA -->|"slot 1"| RH1["Rollback Segment Header page 1"]
    RA -->|"..."| RHN["..."]
    RH0 --> H0["TRX_RSEG_HISTORY<br/>update undo logs by trx_no"]
    RH0 --> S0["TRX_RSEG_UNDO_SLOTS[0..1023]<br/>每项为 FIL_NULL 或 undo segment 首页页号"]
    S0 -->|"slot i"| US0["Undo Segment i<br/>First Page: seg hdr + log hdr + records"]
    S0 --> US1["Undo Segment j"]
    US0 --> PG["后续 Undo Page<br/>FLST page list"]
```

并发写事务上限直观估算：每个活跃 undo 表空间可提供 `innodb_rollback_segments`（默认 128）个 rseg，每个 rseg 有 1024 个 undo segment slot，默认 2 个隐式 undo 表空间；显式创建 undo 表空间（最多 127 个）可以成倍提升可同时持有 undo segment 的写事务数。原文说“MySQL 8.0 最多 127 个独立 Undo Tablespace……大大增加了最大 Rollback Segment 个数”，源码常量正是这个上限的出处。

### 4.4 内存组织结构

原文的内存图（`undo::Tablespace → trx_rseg_t → 四个 trx_undo_t 链表`）在当前 trunk 中的对应结构如下。

#### 全局入口：`undo_truncate::Tablespaces *spaces`

- `undo_truncate::Tablespace`（[trx0undo_trunc.h:188-506](storage/innobase/include/trx0undo_trunc.h#L188-L506)）对应一个磁盘 Undo Tablespace：保存 `m_id`（space id）、`m_space_name/m_file_name/m_log_file_name`、`m_rsegs`（`Rsegs *`，一组 `trx_rseg_t*`）、`truncate_in_progress` 等。
- `undo_truncate::Tablespaces`（[trx0undo_trunc.h:510-646](storage/innobase/include/trx0undo_trunc.h#L510-L646)）维护全部 undo 表空间的 `m_spaces` 向量，全局实例为 `undo_truncate::spaces`（[trx0undo_trunc.h:644-646](storage/innobase/include/trx0undo_trunc.h#L644-L646)）。
- `Rsegs`（[trx0types.h:331-547](storage/innobase/include/trx0types.h#L331-L547)）包装 `std::vector<trx_rseg_t*>` 和一组状态：`ACTIVE`、`INACTIVE_IMPLICIT`（被 purge 标记截断）、`INACTIVE_EXPLICIT`（`ALTER UNDO TABLESPACE ... SET INACTIVE`）、`EMPTY`（可 DROP）、`INIT`，状态转换规则在源码注释中有完整表格。

#### `trx_rseg_t`：Rollback Segment 的内存对象

定义见 [trx0types.h:214-321](storage/innobase/include/trx0types.h#L214-L321)，关键字段：

| 字段 | 说明 |
| --- | --- |
| `id` / `space_id` / `page_no` / `page_size` | 在 RSEG_ARRAY（或 TRX_SYS 页）中的 slot 号、所在表空间、Rollback Segment Header 页号 |
| `mutex` | 保护该 rseg 的 und segments 分配、history list 操作等 |
| `max_size` / `curr_size` | 允许/当前占用的页数；`curr_size == max_size` 时 `trx_undo_create/add_page` 拒绝扩容 |
| `update_undo_list` | 正在被活跃事务使用的 update undo segment |
| `update_undo_cached` | 空闲可复用的 update undo segment |
| `insert_undo_list` | 正在被活跃事务使用的 insert undo segment |
| `insert_undo_cached` | 空闲可复用的 insert undo segment |
| `last_page_no` / `last_offset` / `last_trx_no` / `last_del_marks` | history list 中**最老的、尚未 purge 的** Undo Log Header 的位置、trx_no、是否有删除标记（purge 的起点） |
| `trx_ref_count` | 当前有多少事务持有该 rseg 的引用；undo 表空间截断前要求归零 |

#### `trx_undo_t`：Undo Log 的内存对象

定义见 [trx0undo.h:353-444](storage/innobase/include/trx0undo.h#L353-L444)，关键字段：

| 字段 | 说明 |
| --- | --- |
| `id` | 在 rseg slot 数组中的 slot 号 |
| `type` / `state` | `TRX_UNDO_INSERT` / `TRX_UNDO_UPDATE`；`ACTIVE/CACHED/TO_FREE/TO_PURGE/PREPARED...` |
| `del_marks` | 事务是否可能产生过删除标记或外部字段更新（决定 purge 是否必须扫描） |
| `trx_id` / `xid` / `flag` / `dict_operation` | 事务 ID、XA XID、XID/GTID 标志、是否字典操作 |
| `rseg` | 所属 `trx_rseg_t` |
| `space` / `page_size` / `hdr_page_no` / `hdr_offset` | Undo Log Header 的位置 |
| `last_page_no` / `size` | Undo Segment 最后一页页号、总页数 |
| `empty` / `top_page_no` / `top_offset` / `top_undo_no` | 栈顶状态：最新一条 Undo Record 的位置与 undo_no；写入和回滚都从栈顶开始 |
| `guess_block` | 栈顶页的 buffer block 缓存，加速下一次写入取页 |
| `undo_list` | 挂入 rseg 四个链表之一的 UT_LIST 节点 |

#### 事务侧的挂接：`trx_t.rsegs`

`trx_t` 持有 `trx_rsegs_t rsegs`（[trx0trx.h:1019](storage/innobase/include/trx0trx.h#L1019)），分为两套（[trx0trx.h:630-664](storage/innobase/include/trx0trx.h#L630-L664)）：

- `m_redo`：普通表/undo 表空间（redo 持久化）使用的 `trx_undo_ptr_t { rseg, insert_undo, update_undo }`；
- `m_noredo`：临时表使用的临时表空间 rseg 与 undo（临时表 undo 不写 redo，重启即丢弃）。

#### Purge 侧内存控制块

`trx_purge_t`（[trx0purge.h:141-247](storage/innobase/include/trx0purge.h#L141-L247)）保存 `purge_queue`（全局最小堆）、`rseg_iter`、`view`（克隆自最老 ReadView 的 purge view）、`m_lowest_needed_trx_no`、`iter/limit`（purge 游标）、`undo_trunc`（当前被标记截断的表空间）等。

#### 启动时的内存重建

`trx_rseg_mem_create()` 初始化四个 UT_LIST 并读取 rseg header 的 `max_size`、`HISTORY_SIZE`、history list 尾节点等（[trx0rseg.cc:358-455](storage/innobase/trx/trx0rseg.cc#L358-L455)）；`trx_undo_lists_init()` 扫描 1024 个 slot（[trx0undo.cc:1425-1471](storage/innobase/trx/trx0undo.cc#L1425-L1471)），对每个非 `FIL_NULL` 的 slot 调 `trx_undo_mem_init()`（[trx0undo.cc:1300-1419](storage/innobase/trx/trx0undo.cc#L1300-L1419)）：读取页类型、segment state、最后一个 log header 的 `trx_id/flags/xid`，构造 `trx_undo_t`，然后按 `type` 与 `state != TRX_UNDO_CACHED` 放入四个链表之一。这正是崩溃恢复后重建内存结构的路径，详见第 8 章。

```mermaid
flowchart LR
    TRX["trx_t"] --> RSEGS_T["trx_rsegs_t<br/>m_redo / m_noredo"]
    RSEGS_T --> UP["trx_undo_ptr_t<br/>rseg / insert_undo / update_undo"]
    UP --> RSEG["trx_rseg_t"]
    TS["undo_truncate::Tablespace"] --> RSEGS["Rsegs<br/>vector + ACTIVE/INACTIVE/EMPTY"]
    RSEGS --> RSEG
    RSEG --> L1["insert_undo_list"]
    RSEG --> L2["insert_undo_cached"]
    RSEG --> L3["update_undo_list"]
    RSEG --> L4["update_undo_cached"]
    L1 --> U["trx_undo_t"]
    L2 --> U
    L3 --> U
    L4 --> U
    PS["trx_purge_t"] --> PQ["purge_queue 最小堆"]
    PS --> VIEW["purge view<br/>最老 ReadView 的克隆"]
    PS --> UT["undo_trunc<br/>标记待截断表空间"]
```

## 5. Undo 的写入

本节把前面各层的结构串成一次完整的写入流程。原文概括为“先分配 Rollback Segment → 首次修改时分配 Undo Segment → 顺序写 Undo Record → 事务结束时改状态”。对应源码的详细路径如下。

```mermaid
sequenceDiagram
    participant App as 用户线程
    participant Trx as trx_t
    participant Rseg as trx_rseg_t
    participant Undo as trx_undo_t
    participant Page as Undo Page
    App->>Trx: trx_start_low 读写事务启动
    Trx->>Rseg: trx_assign_rseg_durable 取一个 rseg
    App->>Trx: 第一次 INSERT 或 UPDATE
    Trx->>Trx: trx_undo_report_row_operation
    Trx->>Rseg: trx_undo_assign_undo
    Rseg->>Undo: trx_undo_reuse_cached 或 trx_undo_create
    Trx->>Page: trx_undo_page_report_insert 或 report_modify
    alt 当前页空间不足
        Page-->>Trx: 返回 offset 0
        Trx->>Page: trx_undo_erase_page_end 抹掉页尾
        Trx->>Rseg: trx_undo_add_page 分配新页
        Trx->>Page: 在新页重试写入
    end
    Trx-->>App: 返回 roll_ptr 写入聚簇记录的 DB_ROLL_PTR
    App->>Trx: COMMIT 或 ROLLBACK
    Trx->>Page: trx_undo_set_state_at_finish 改 segment state
    Trx->>Trx: update undo 加入 history list 与 purge_queue
    Trx->>Trx: insert undo 进 cached 或立即释放
```

### 5.0 第一步：事务启动时分配 Rollback Segment

读写事务在 `trx_start_low()` 里通过 `trx_assign_rseg_durable()` 拿到一个 durable rseg（调用点 [trx0trx.cc:1412-1414](storage/innobase/trx/trx0trx.cc#L1412-L1414)，函数见 [trx0trx.cc:1284-1291](storage/innobase/trx/trx0trx.cc#L1284-L1291)），存到 `trx->rsegs.m_redo.rseg`。真正的选择函数是 `get_next_redo_rseg()`（[trx0trx.cc:1200-1262](storage/innobase/trx/trx0trx.cc#L1200-L1262)）：

- 用全局原子计数器轮询，按 `(undo_space, rseg_id)` 的顺序遍历：`(0,0), (1,0) ... (n,0), (0,1), (1,1) ...`，即先在所有 undo 表空间之间轮转，再换下一个 rseg 槽位；
- 跳过 `is_active_no_latch() == false` 的表空间（被显式/隐式标记为 inactive，正在等待或正在截断）；
- `undo_space->get_active(rseg_slot)` 在共享锁下返回 `trx_rseg_t*` 并递增 `rseg->trx_ref_count`，**防止该 rseg 所属 undo 表空间在事务持有它期间被截断**。

临时表的 undo 走另一套：写临时表时才调用 `trx_assign_rseg_temp()`（[trx0trx.cc:1294-1311](storage/innobase/trx/trx0trx.cc#L1294-L1311)），从系统临时表空间的 `tmp_rsegs` 里轮询取 rseg；临时表 undo 不写 redo。

另外，`trx_assign_rseg_durable` 只是“领了 rseg”，**还没有分配 Undo Segment / Undo Page**，也不产生 undo 记录；只读事务不会分配 durable rseg。

### 5.1 首次修改：分配 Undo Segment

第一次真正需要写 Undo Record 时（`BTR_NO_UNDO_LOG_FLAG` 除外），`trx_undo_report_row_operation()`（[trx0rec.cc:2116-2373](storage/innobase/trx/trx0rec.cc#L2116-L2373)）先看 `undo_ptr->insert_undo` / `undo_ptr->update_undo` 是否已有：

- Insert 操作（`TRX_UNDO_INSERT_OP`）没有则调 `trx_undo_assign_undo(trx, undo_ptr, TRX_UNDO_INSERT)`（[trx0rec.cc:2206-2222](storage/innobase/trx/trx0rec.cc#L2206-L2222)）；
- Update/Delete 操作（`TRX_UNDO_MODIFY_OP`）没有则调 `trx_undo_assign_undo(trx, undo_ptr, TRX_UNDO_UPDATE)`（[trx0rec.cc:2223-2241](storage/innobase/trx/trx0rec.cc#L2223-L2241)）。

`trx_undo_assign_undo()`（[trx0undo.cc:1707-1814](storage/innobase/trx/trx0undo.cc#L1707-L1814)）在持有 `trx->undo_mutex` 的前提下，再 `rseg->latch()`，按“**先复用缓存，再新建**”分配：

1. **复用缓存**：`trx_undo_reuse_cached()`（[trx0undo.cc:1627-1683](storage/innobase/trx/trx0undo.cc#L1627-L1683)）从 `rseg->insert_undo_cached` 或 `rseg->update_undo_cached` 取第一个 `trx_undo_t`：
   - insert 类型调用 `trx_undo_insert_header_reuse()`（[trx0undo.cc:876-925](storage/innobase/trx/trx0undo.cc#L876-L925)）：把 `TRX_UNDO_PAGE_START/PAGE_FREE` 重置到 segment header 之后（86 偏移），重写 `TRX_UNDO_TRX_ID / LOG_START / FLAGS / DICT_TRANS`，写 `MLOG_UNDO_HDR_REUSE`；
   - update 类型调用 `trx_undo_header_create()`（[trx0undo.cc:505-569](storage/innobase/trx/trx0undo.cc#L505-L569)）：在同一个 Undo Segment 首页上**再放一个 Undo Log Header**，并用 `TRX_UNDO_PREV_LOG / TRX_UNDO_NEXT_LOG` 与旧 log header 串联、更新 `TRX_UNDO_LAST_LOG`，写 `MLOG_UNDO_HDR_CREATE`；
   - 之后都调 `trx_undo_header_add_space_for_xid()` 预留 XA/GTID 区，`trx_undo_mem_init_for_reuse()` 重置内存字段并清 `empty = true`。
2. **新建 Undo Segment**：没有缓存时调用 `trx_undo_create()`（[trx0undo.cc:1568-1615](storage/innobase/trx/trx0undo.cc#L1568-L1615)）：
   - 校验 `rseg->curr_size < rseg->max_size`，否则 `DB_OUT_OF_FILE_SPACE`；
   - `trx_undo_seg_create()`（[trx0undo.cc:400-485](storage/innobase/trx/trx0undo.cc#L400-L485)）：在 `rseg_header` 的 slot 数组里用 `trx_rsegf_undo_find_free()` 找第一个 `FIL_NULL` 槽位（找不到返回 `DB_TOO_MANY_CONCURRENT_TRXS`）→ `fsp_reserve_free_extents()` 预留 2 个 extent → `fseg_create_general()` 创建 Undo Segment 首页 → `trx_undo_page_init()` 初始化页头（`PAGE_FREE = 86`）→ `TRX_UNDO_LAST_LOG = 0`、初始化 `TRX_UNDO_PAGE_LIST` 并把首页加入 → `trx_rsegf_set_nth_undo(rseg_hdr, slot_no, page_no)` 把首页页号写进 slot；
   - `trx_undo_header_create()` 写 Undo Log Header（初始 state = `TRX_UNDO_ACTIVE`）；
   - `trx_undo_header_add_space_for_xid()`；
   - `trx_undo_mem_create()` 构造 `trx_undo_t`（`state=ACTIVE`、`hdr_page_no/hdr_offset`、`last_page_no=hdr_page_no`、`size=1`、`top_page_no=..`、`empty=true` 等）。
3. 最后把新 `trx_undo_t` 头插到 `rseg->insert_undo_list` 或 `rseg->update_undo_list`，并赋给 `undo_ptr->insert_undo` / `update_undo`（[trx0undo.cc:1783-1791](storage/innobase/trx/trx0undo.cc#L1783-L1791)）。如果是 DDL/字典事务，还会在 header 上写 `TRX_UNDO_DICT_TRANS`。

### 5.2 写 Undo Record：追加到当前 Undo Page

拿到 `trx_undo_t` 后，`trx_undo_report_row_operation()`（[trx0rec.cc:2243-2354](storage/innobase/trx/trx0rec.cc#L2243-L2354)）开始写记录：

1. 取 `page_no = undo->last_page_no`，以 `RW_X_LATCH` 取 Undo Page 的 buffer block（`undo->guess_block` 作为上次的 block 猜测），进入循环；
2. 按 `op_type` 调用 `trx_undo_page_report_insert()`（[trx0rec.cc:483-550](storage/innobase/trx/trx0rec.cc#L483-L550)）或 `trx_undo_page_report_modify()`（[trx0rec.cc:1153-1700](storage/innobase/trx/trx0rec.cc#L1153-L1700)），把完整记录写入页的空闲起点 `TRX_UNDO_PAGE_FREE`，并在末尾写 `prev` 指针、回填开头 `next` 指针、更新 `TRX_UNDO_PAGE_FREE`，同时对记录写 `MLOG_UNDO_INSERT`；
3. **写成功**（返回非 0 `offset`）：
   - `mtr_commit(&mtr)`；
   - 更新栈顶信息：`undo->guess_block = undo_block; undo->empty = false; undo->top_page_no = page_no; undo->top_offset = offset; undo->top_undo_no = trx->undo_no;`；
   - `trx->undo_no++`；
   - 构造 `roll_ptr = trx_undo_build_roll_ptr(is_insert, rseg->space_id, page_no, offset)`（[trx0rec.cc:2311-2323](storage/innobase/trx/trx0rec.cc#L2311-L2323)）返回给调用方（随后写进聚簇索引记录的 `DB_ROLL_PTR`）；
4. **写失败**（返回 0，当前页空间不够，见 [trx0rec.cc:2269-2354](storage/innobase/trx/trx0rec.cc#L2269-L2354)）：
   - `trx_undo_erase_page_end()` 把从 `TRX_UNDO_PAGE_FREE` 到页尾的区域用 `0xff` 抹掉，并写 `MLOG_UNDO_ERASE_END`；若擦除后发现该页本来就是空的（`first_free == 86`），说明连空页都放不下，直接丢掉这一页并返回 `DB_UNDO_RECORD_TOO_BIG`（[trx0rec.cc:2276-2303](storage/innobase/trx/trx0rec.cc#L2276-L2303)）；
   - 提交当前 mtr，重新开一个 mtr，加 `rseg` 锁后调用 `trx_undo_add_page()` 分配新页（[trx0undo.cc:930-998](storage/innobase/trx/trx0undo.cc#L930-L998)）；
   - 在新页重试同一记录。若始终无法分配新页（磁盘满/达 rseg 上限），报 `ER_INNODB_UNDO_LOG_FULL` / `DB_OUT_OF_FILE_SPACE`。

```cpp
// [trx0rec.cc:2306-2328] 节选：记录写成功后的内存状态更新与 roll_ptr 返回
} else {
  /* Success */
  undo->guess_block = undo_block;
  mtr_commit(&mtr);

  undo->empty = false;
  undo->top_page_no = page_no;        // 栈顶：最新一条 Undo Record 所在页
  undo->top_offset = offset;          // 栈顶：最新一条 Undo Record 的页内偏移
  undo->top_undo_no = trx->undo_no;   // 栈顶：最新一条记录的 undo_no

  trx->undo_no++;                     // 事务内 undo 序号递增
  trx->undo_rseg_space = undo_ptr->rseg->space_id;

  mutex_exit(&trx->undo_mutex);

  *roll_ptr =
      trx_undo_build_roll_ptr(op_type == TRX_UNDO_INSERT_OP,
                              undo_ptr->rseg->space_id, page_no, offset);
  // ...
  return (DB_SUCCESS);
}
```

一个事务的 **insert undo log 与 update undo log 是两条独立的栈**：`trx_undo_t` 各自维护 `top_page_no/top_offset/top_undo_no`，但 `trx->undo_no` 是两条日志共享的递增序号，回滚时靠比较两条日志的 `top_undo_no` 决定先回滚哪一条（见第 6 章）。

### 5.3 事务结束：改状态、进缓存、挂 History List、推 Purge Queue

事务结束时（`COMMIT` 或回滚结束；`trx_rollback_finish()` 同样调用 `trx_commit(trx)`，[trx0roll.cc:1108-1115](storage/innobase/trx/trx0roll.cc#L1108-L1115)）走同一条收尾路径：`trx_commit()` → `trx_commit_low()`（[trx0trx.cc:2191-2291](storage/innobase/trx/trx0trx.cc#L2191-L2291)）→ `trx_write_serialisation_history()`（[trx0trx.cc:1582-1704](storage/innobase/trx/trx0trx.cc#L1582-L1704)）。

**① 决定 segment 终态并写回磁盘**：`trx_undo_set_state_at_finish()`（[trx0undo.cc:1830-1853](storage/innobase/trx/trx0undo.cc#L1830-L1853)）：

```cpp
// [trx0undo.cc:1820-1852] 节选：可复用条件与终态决定
static bool trx_undo_reusable(const trx_undo_t *undo,
                              const trx_upagef_t *page_hdr) {
  // 只占 1 页，且已写到的空闲偏移 < 3/4 页大小，才值得缓存复用
  return undo->size == 1 && mach_read_from_2(page_hdr + TRX_UNDO_PAGE_FREE) <
                                TRX_UNDO_PAGE_REUSE_LIMIT;
}

page_t *trx_undo_set_state_at_finish(trx_undo_t *undo, mtr_t *mtr) {
  page_t *undo_page = trx_undo_page_get(
      page_id_t(undo->space, undo->hdr_page_no), undo->page_size, mtr);
  trx_usegf_t *seg_hdr = undo_page + TRX_UNDO_SEG_HDR;
  trx_upagef_t *page_hdr = undo_page + TRX_UNDO_PAGE_HDR;

  ulint state;
  if (trx_undo_reusable(undo, page_hdr)) {
    state = TRX_UNDO_CACHED;       // 缓存，等待后续事务复用
  } else if (undo->type == TRX_UNDO_INSERT) {
    state = TRX_UNDO_TO_FREE;      // insert undo 提交后不再需要，直接释放
  } else {
    state = TRX_UNDO_TO_PURGE;     // update undo 留给 purge 回收
  }
  undo->state = state;
  mlog_write_ulint(seg_hdr + TRX_UNDO_STATE, state, MLOG_2BYTES, mtr); // 带 redo
  return (undo_page);
}
```

源码注释把这一步定义为“文件层面的事务提交点”：`TRX_UNDO_STATE` 从 `ACTIVE` 改成 `CACHED / TO_FREE / TO_PURGE` 的修改随所在 mtr 提交，`trx_commit_low()` 注释说明 mtr commit 后事务在“file-based world”已经提交，redo 刷盘后持久（[trx0trx.cc:2233-2256](storage/innobase/trx/trx0trx.cc#L2233-L2256)）。崩溃恢复时看到 state 不是 `ACTIVE`/`PREPARED`，就知道这个事务已经结束了。

**② update undo：分配 trx_no，挂 History List 与 Purge Queue**

- 若事务有 update undo，`trx_write_serialisation_history()` 先调用 `trx_serialisation_number_get()`（[trx0trx.cc:1523-1577](storage/innobase/trx/trx0trx.cc#L1523-L1577)）：分配递增的 `trx->no`；若事务涉及的 redo/temp rseg 中至少一个的 history list 为空（`rseg->last_page_no == FIL_NULL`），就把这些为空的 rseg 放进 `TrxUndoRsegs(trx->no)` 并按 `trx_no` 推入 `purge_sys->purge_queue` 最小堆（[trx0trx.cc:1550-1570](storage/innobase/trx/trx0trx.cc#L1550-L1570)）；
- 然后 `trx_undo_set_state_at_finish()` → `trx_undo_update_cleanup()`（[trx0undo.cc:1944-1972](storage/innobase/trx/trx0undo.cc#L1944-L1972)）→ `trx_purge_add_update_undo_to_history()`（[trx0purge.cc:378-460](storage/innobase/trx/trx0purge.cc#L378-L460)）：
  - 若 state != `CACHED`：把 rseg slot 里本 undo segment 的页号置 `FIL_NULL`，`TRX_RSEG_HISTORY_SIZE += undo->size`（段不再复用，后续由 purge 整段释放）；
  - `flst_add_first(rseg_header + TRX_RSEG_HISTORY, undo_header + TRX_UNDO_HISTORY_NODE)`：把 Undo Log Header 头插进 rseg 的 history list（链表头最新、尾最老）；
  - 更新 `TRX_RSEG_MAX_TRX_NO` 与 Undo Log Header 里的 `TRX_UNDO_TRX_NO`；若 `undo->del_marks == false` 把 header 的 `TRX_UNDO_DEL_MARKS` 置 false（避免 purge 无效扫描）；写 GTID 信息；
  - 如果 rseg 之前没有待 purge 的日志（`last_page_no == FIL_NULL`），把 `last_page_no/last_offset/last_trx_no/last_del_marks` 指向这条新日志；
  - 回到 `trx_undo_update_cleanup()`：从 `update_undo_list` 摘除；若 `TRX_UNDO_CACHED` 则头插 `update_undo_cached`，否则释放 `trx_undo_t` 内存对象（磁盘段留给 purge）。

**③ insert undo：缓存或立即释放**

`trx_commit_in_memory()` 中调用 `trx_undo_insert_cleanup()`（[trx0trx.cc:2063-2069](storage/innobase/trx/trx0trx.cc#L2063-L2069)、实现见 [trx0undo.cc:1979-2015](storage/innobase/trx/trx0undo.cc#L1979-L2015)）：

- 从 `insert_undo_list` 摘除；
- 若 `TRX_UNDO_CACHED`：头插 `insert_undo_cached`；
- 若 `TRX_UNDO_TO_FREE`：调用 `trx_undo_seg_free()`（[trx0undo.cc:1256-1293](storage/innobase/trx/trx0undo.cc#L1256-L1293)）循环执行 `fseg_free_step()` 释放整个 Undo Segment 的所有页，把 rseg slot 置 `FIL_NULL`，扣减 `curr_size`，最后释放 `trx_undo_t`。

```mermaid
stateDiagram-v2
    [*] --> ACTIVE: 事务首次修改\n分配或复用 Undo Segment
    ACTIVE --> CACHED: 事务结束\nsize=1 且 free<3/4 页
    ACTIVE --> TO_FREE: 事务结束\ninsert 类型且不可缓存
    ACTIVE --> TO_PURGE: 事务结束\nupdate 类型且不可缓存
    ACTIVE --> PREPARED: XA PREPARE
    PREPARED --> ACTIVE: XA ROLLBACK
    CACHED --> ACTIVE: 新事务复用
    TO_FREE --> [*]: trx_undo_seg_free
    TO_PURGE --> [*]: purge 清完并释放
```

---

## 6. Undo for Rollback

InnoDB 的事务回滚来源很多：用户显式 `ROLLBACK`、语句/`SAVEPOINT` 局部回滚、死锁牺牲者回滚、以及崩溃恢复后的异步回滚。Undo 层面它们走的是**同一套逻辑**：

- 从事务的 Undo Log **栈顶**（`top_undo_no` 最大处）开始，逆序读取 Undo Record；
- 按记录类型做逆向操作（Insert 记录 → 删除记录；Update 记录 → 用 update vector 恢复旧值/删除标记）；
- 回滚过程中把已经撤销的记录释放掉（`trx_undo_truncate_end`）。

### 6.1 回滚执行框架

运行时回滚以查询图（query graph）驱动，而不是直接循环：

- `trx_rollback_step()`（[trx0roll.cc:1135-1175](storage/innobase/trx/trx0roll.cc#L1135-L1175)）→ `trx_rollback_start()`（[trx0roll.cc:1080-1105](storage/innobase/trx/trx0roll.cc#L1080-L1105)）→ `trx_roll_graph_build()`（[trx0roll.cc:1054-1070](storage/innobase/trx/trx0roll.cc#L1054-L1070)）创建 `QUE_FORK_ROLLBACK` 查询图，子节点是 `row_undo_node_create()`（[row0undo.cc:151-164](storage/innobase/row/row0undo.cc#L151-L164)）创建的 `undo_node_t`；
- 执行由 `row_undo_step()`（[row0undo.cc:408-442](storage/innobase/row/row0undo.cc#L408-L442)）驱动 `row_undo()`；
- 回滚完成后 `trx_rollback_finish()`（[trx0roll.cc:1108-1115](storage/innobase/trx/trx0roll.cc#L1108-L1115)）调用 `trx_commit(trx)` 走第 5 章的收尾路径。

**取栈顶记录**：`row_undo()`（[row0undo.cc:309-375](storage/innobase/row/row0undo.cc#L309-L375)）每次进入 `UNDO_NODE_FETCH_NEXT` 时调用 `trx_roll_pop_top_rec_of_trx(&trx, trx.roll_limit, &roll_ptr, node->heap)`（[trx0roll.cc:1026-1045](storage/innobase/trx/trx0roll.cc#L1026-L1045)），内部对 `m_redo` / `m_noredo` 分别调用 `trx_roll_pop_top_rec_of_trx_low()`（[trx0roll.cc:919-1021](storage/innobase/trx/trx0roll.cc#L919-L1021)）：

```cpp
// [trx0roll.cc:949-968] 节选（有省略）：把 insert/update 两条 undo log 当作一个按 undo_no 排序的栈
ins_undo = undo_ptr->insert_undo;
upd_undo = undo_ptr->update_undo;

if (!ins_undo || ins_undo->empty) {
  undo = upd_undo;
} else if (!upd_undo || upd_undo->empty) {
  undo = ins_undo;
} else if (upd_undo->top_undo_no > ins_undo->top_undo_no) {
  undo = upd_undo;      // 两条日志共享 trx->undo_no，取 undo_no 更大的那条栈顶
} else {
  undo = ins_undo;
}

// 栈空，或到达局部回滚点 roll_limit：结束
if (!undo || undo->empty || limit > undo->top_undo_no) {
  ...
  return (nullptr);
}
```

随后 `trx_roll_pop_top_rec()`（[trx0roll.cc:885-913](storage/innobase/trx/trx0roll.cc#L885-L913)）完成“弹栈”：

1. 以 `S` 锁取 `undo->top_page_no` 页，`undo_offset = undo->top_offset` 即当前栈顶记录；
2. 调 `trx_undo_get_prev_rec()`（[trx0undo.cc:206-221](storage/innobase/trx/trx0undo.cc#L206-L221)）找上一条记录：先读记录尾部 `prev` 指针（`trx_undo_page_get_prev_rec`，[trx0undo.ic:195-212](storage/innobase/include/trx0undo.ic#L195-L212)）；如果已经是本页第一条，则沿 `TRX_UNDO_PAGE_NODE` 文件链表找上一页，并取上一页的**最后一条**记录（`trx_undo_page_get_last_rec`，[trx0undo.ic:242-258](storage/innobase/include/trx0undo.ic#L242-L258)）；
3. 把 `undo->top_page_no/top_offset/top_undo_no` 移动到 `prev_rec`（若 `prev_rec == nullptr` 则 `empty = true`；若跨页则 `trx->pages_undone++`）；
4. `trx_undo_rec_copy()` 把当前这条记录整条拷贝到 heap，解锁后返回。

如果 `pages_undone >= TRX_ROLL_TRUNC_THRESHOLD`（值为 1，[trx0roll.cc:62](storage/innobase/trx/trx0roll.cc#L62)），在下次取记录前会调 `trx_roll_try_truncate()`（[trx0roll.cc:859-876](storage/innobase/trx/trx0roll.cc#L859-L876)）→ `trx_undo_truncate_end()`（[trx0undo.cc:1146-1190](storage/innobase/trx/trx0undo.cc#L1146-L1190)）回收末尾页；栈彻底清空时也会调用一次做最终回收。

拿到记录后，`row_undo()` 根据 `roll_ptr` 的最高位（`trx_undo_roll_ptr_is_insert()`）设置节点状态：`UNDO_NODE_INSERT` → `row_undo_ins()`；否则 `UNDO_NODE_MODIFY` → `row_undo_mod()`。

### 6.2 Insert Undo Record 的回滚：`row_undo_ins`

`row_undo_ins()`（[row0uins.cc:464-507](storage/innobase/row/row0uins.cc#L464-L507)）：

1. **解析**：`row_undo_ins_parse_undo_rec()`（[row0uins.cc:312-363](storage/innobase/row/row0uins.cc#L312-L363)）调用 `trx_undo_rec_get_pars()` 取 `type/table_id/undo_no`，校验类型是 `TRX_UNDO_INSERT_REC`；按 `table_id` 打开表，用 `trx_undo_rec_get_row_ref()` 从 Key Fields 还原聚簇索引键 `node->ref`；
2. **定位并校验**：`row_undo_search_clust_to_pcur()`（[row0undo.cc:172-255](storage/innobase/row/row0undo.cc#L172-L255)）按 `ref` 在聚簇索引里定位记录，并检查 `row_get_rec_roll_ptr(rec, ...) == node->roll_ptr`（[row0undo.cc:204](storage/innobase/row/row0undo.cc#L204)）——只有 roll_ptr 对得上，才说明这条记录还是本事务插入、尚未被后续修改或已回滚，才能执行删除；
3. **删二级索引**：`row_undo_ins_remove_sec_rec()`（[row0uins.cc:395-456](storage/innobase/row/row0uins.cc#L395-L456)）遍历所有二级索引，用 `row_build_index_entry()` 从聚簇行构造索引项，调用 `row_undo_ins_remove_sec()` → `row_undo_ins_remove_sec_low()`（[row0uins.cc:272-306](storage/innobase/row/row0uins.cc#L272-L306)）删除：先乐观 `BTR_MODIFY_LEAF`，失败再悲观 `BTR_MODIFY_TREE | BTR_LATCH_FOR_DELETE` 并重试；
4. **删聚簇记录**：`row_undo_ins_remove_clust_rec()`（[row0uins.cc:68-158](storage/innobase/row/row0uins.cc#L68-L158)）用 `restore_position` 恢复游标位置，同样先乐观删除，必要时 `btr_cur_pessimistic_delete()`。

### 6.3 Update Undo Record 的回滚：`row_undo_mod`

`row_undo_mod()`（[row0umod.cc:1272-1331](storage/innobase/row/row0umod.cc#L1272-L1331)）：

1. **解析**：`row_undo_mod_parse_undo_rec()`（[row0umod.cc:1202-1268](storage/innobase/row/row0umod.cc#L1202-L1268)）依次调用：
   - `trx_undo_rec_get_pars()` 取 `type/cmpl_info/table_id`；
   - `trx_undo_update_rec_get_sys_cols()` 取旧版本的 `trx_id / roll_ptr / info_bits`；
   - `trx_undo_rec_get_row_ref()` 还原聚簇键；
   - `trx_undo_update_rec_get_update()` 构造 `upd_t *update`（包含被改字段的旧值，以及额外注入的旧 `DB_TRX_ID` / `DB_ROLL_PTR` 两个虚拟字段）；
   - `row_undo_search_clust_to_pcur()` 定位并校验聚簇记录；
   - 若有虚拟列，从 Undo Record 尾部 `trx_undo_read_v_cols()` 解析（本文从略）。
2. **按类型先回滚二级索引，再回滚聚簇索引**：

| `rec_type` | 二级索引回滚入口 | 聚簇索引回滚 | 语义 |
| --- | --- | --- | --- |
| `TRX_UNDO_UPD_EXIST_REC`（12） | `row_undo_mod_upd_exist_sec()`（[row0umod.cc:1068](storage/innobase/row/row0umod.cc#L1068)） | `row_undo_mod_clust()`（[row0umod.cc:259](storage/innobase/row/row0umod.cc#L259)） | 对排序字段发生变化的二级索引，用 `row_undo_mod_del_unmark_sec_and_undo_update()` 去掉二级记录的删除标记并用 update vector 恢复旧值；聚簇记录用 update vector 覆盖回旧值 |
| `TRX_UNDO_DEL_MARK_REC`（14） | `row_undo_mod_del_mark_sec()`（[row0umod.cc:939](storage/innobase/row/row0umod.cc#L939)） | 同上 | DELETE / 改索引列导致删标记：把二级索引项去删标记/重建旧项（`row_undo_mod_del_mark_or_remove_sec`，[row0umod.cc:549](storage/innobase/row/row0umod.cc#L549)），聚簇记录去掉 delete-mark 并恢复字段 |
| `TRX_UNDO_UPD_DEL_REC`（13） | `row_undo_mod_upd_del_sec()`（[row0umod.cc:826](storage/innobase/row/row0umod.cc#L826)） | 同上（必要时 `row_undo_mod_remove_clust_low()` 直接删除记录） | 重新插入已删记录：恢复为 delete-marked 状态并还原旧值 |

二级索引的核心操作都在 `row_undo_mod_del_unmark_sec_and_undo_update()`（[row0umod.cc:578-772](storage/innobase/row/row0umod.cc#L578-L772)）：

- 用 `row_search_index_entry()` 在二级索引里查找目标索引项；
- **没找到**（`ROW_NOT_FOUND`）：说明二级索引项在后续操作中被删除了（例如 delete-mark 记录在 purge 前被再次更新导致索引项被删），此时要按“旧索引项”重新插入；若会造成唯一键冲突则返回 `DB_DUPLICATE_KEY`（[row0umod.cc:682-723](storage/innobase/row/row0umod.cc#L682-L723)）；
- **找到了**（`ROW_FOUND`）：`btr_cur_del_mark_set_sec_rec(BTR_NO_LOCKING_FLAG, btr_cur, false, ...)` 去掉二级索引项的删除标记（[row0umod.cc:724-728](storage/innobase/row/row0umod.cc#L724-L728)），再用 `row_upd_build_sec_rec_difference_binary()` 比较当前索引项与旧 entry 的差异，构造 update vector 并 `btr_cur_optimistic_update` / `btr_cur_pessimistic_update` 原地改回旧值（[row0umod.cc:736-761](storage/innobase/row/row0umod.cc#L736-L761)）。

聚簇索引的回滚在 `row_undo_mod_clust()`（[row0umod.cc:259-382](storage/innobase/row/row0umod.cc#L259-L382)）→ `row_undo_mod_clust_low()`（[row0umod.cc:84-168](storage/innobase/row/row0umod.cc#L84-L168)）：恢复 pcur 位置后，把 `node->update` 交给 `btr_cur_optimistic_update()` 或 `btr_cur_pessimistic_update()`，标志位带 `BTR_NO_UNDO_LOG_FLAG | BTR_KEEP_SYS_FLAG` 等——**回滚本身不再写 Undo**，并保留/恢复系统列的旧值（`schema` 中注入的旧 `DB_TRX_ID / DB_ROLL_PTR`）。外层 `row_undo_mod()` 先乐观尝试，失败再 `BTR_MODIFY_TREE` 悲观重试。

### 6.4 回滚过程中的 Undo 空间回收

`trx_undo_truncate_end()` 的目的：回滚把末尾记录弹掉之后，把不再包含任何记录（其 undo_no 均已被回滚）的**末尾 Undo Page** 归还给 Undo Segment：

- `trx_undo_page_truncate_offset()`（[trx0undo.cc:1101-1138](storage/innobase/trx/trx0undo.cc#L1101-L1138)）从页尾记录沿 prev 指针向前找，返回“最后一个小于 limit 的记录”之后的偏移；有三种结果：保留整页（-1）、页内截断（返回页内偏移）、整页可释放（0）；
- 整页可释放时调 `trx_undo_free_last_page()` → `trx_undo_free_page()`（[trx0undo.cc:1002-1051](storage/innobase/trx/trx0undo.cc#L1002-L1051)）：`flst_remove()` 摘链、`fseg_free_page()` 还页、`rseg->decr_curr_size()`，如果该 undo log 已在 history list 上还会扣减 `TRX_RSEG_HISTORY_SIZE`；
- 页内截断时只需把 `TRX_UNDO_PAGE_FREE` 改小（`mlog_write_ulint`，带 redo）。

---

## 7. Undo for MVCC

MVCC 消费 Undo 的方式是“**沿 roll_ptr 从新到老回溯版本 + ReadView 可见性判断**”。本节按“ReadView → 一致性读入口 → 单步版本重建 → 循环判定”展开。

### 7.1 ReadView 与可见性规则

ReadView 的关键字段（[read0types.h:243-274](storage/innobase/include/read0types.h#L243-L274)）：

| 字段 | 含义 |
| --- | --- |
| `m_low_limit_id` | 创建 view 时的 `next_trx_id_or_no`（高水位）。`trx_id >= m_low_limit_id` 的事务在 view 之后才开始，一定不可见 |
| `m_up_limit_id` | 创建 view 时 `m_ids` 中的最小 trx_id（低水位）；若当时没有活跃读写事务则等于 `m_low_limit_id`。`trx_id < m_up_limit_id` 一定已提交，可见 |
| `m_ids` | 创建 view 时所有活跃读写事务 ID 的有序集合 |
| `m_creator_trx_id` | 创建 view 的事务自己的 ID（自己的修改对自己可见） |
| `m_low_limit_no` | 创建 view 时的 `serialisation_min_trx_no`；`trx_no < m_low_limit_no` 的事务，其 update undo 不再被任何更老的 view 需要，purge 可以清理（GC 水位） |

```cpp
// [read0types.h:159-176] 逐字：可见性判断
[[nodiscard]] bool changes_visible(trx_id_t id) const override {
  ut_ad(id > 0);

  if (id < m_up_limit_id || id == m_creator_trx_id) {
    return true;                 // 早于低水位，或是自己：可见
  }
  if (id >= m_low_limit_id) {
    return false;                // 高水位之后开始的事务：不可见
  }
  if (m_ids.empty()) {
    return true;
  }

  const ids_t::value_type *p = m_ids.data();
  return !std::binary_search(p, p + m_ids.size(), id); // 活跃集合中找不到则已提交，可见
}
```

`ReadView::prepare()`（[read0read.cc:441-464](storage/innobase/read/read0read.cc#L441-L464)）在一次快照时初始化：

```cpp
// [read0read.cc:441-464] 节选（有省略）
void ReadView::prepare(trx_id_t id) {
  ut_ad(trx_sys_mutex_own());
  m_creator_trx_id = id;
  m_low_limit_no = trx_get_serialisation_min_trx_no();   // GC 水位
  m_low_limit_id = trx_sys_get_next_trx_id_or_no();      // 高水位
  if (!trx_sys->rw_trx_ids.empty()) {
    copy_trx_ids(trx_sys->rw_trx_ids);                   // 活跃读写事务 ID 集合
  } else {
    m_ids.clear();
  }
  m_up_limit_id = !m_ids.empty() ? m_ids.front() : m_low_limit_id; // 低水位
  m_closed.store(false);
}
```

普通 `SELECT` 的一致性非锁定读在 `MVCC::view_open()`（[read0read.cc:489](storage/innobase/read/read0read.cc#L489)）打开/复用 ReadView：RC 下每条语句重新打开（看到最新已提交快照），RR 下事务内复用同一份 ReadView（事务级快照）。

### 7.2 一致性读入口：聚簇记录可见就先返回，不可见就找历史版本

聚簇索引的无锁一致性读位于 `row_search_mvcc()`（[row0sel.cc:4437](storage/innobase/row/row0sel.cc#L4437)）的“非锁定一致读”分支（[row0sel.cc:5327-5371](storage/innobase/row/row0sel.cc#L5327-L5371)）：

1. `lock_clust_rec_cons_read_sees(rec, index, offsets, trx_get_read_view(trx))`（[lock0lock.cc:234-263](storage/innobase/lock/lock0lock.cc#L234-L263)）读取记录上的 `DB_TRX_ID` 并调用 `view->changes_visible(trx_id)`；返回 `true` 则当前记录版本可见，直接使用；
2. 返回 `false` 时调用 `row_sel_build_prev_vers_for_mysql()`（[row0sel.cc:3085-3105](storage/innobase/row/row0sel.cc#L3085-L3105)）→ `row_vers_build_for_consistent_read()`（[row0vers.cc:1228-1321](storage/innobase/row/row0vers.cc#L1228-L1321)）：
   - 循环调用 `trx_undo_prev_version_build()` 从当前记录构建更老的 `prev_version`；
   - 若 `prev_version == nullptr`：说明已经回溯到“首次插入前的空版本”，即该行在 ReadView 看来**不存在**（`row_search_mvcc` 里 `old_vers == nullptr` 会 `goto next_rec`）；
   - 否则取 `prev_version` 上的 `DB_TRX_ID`，若 `view->changes_visible(trx_id)` 为真，把 `prev_version` 拷到 `in_heap` 返回；否则继续把 `prev_version` 当作“当前版本”往更老回溯（[row0vers.cc:1260-1316](storage/innobase/row/row0vers.cc#L1260-L1316)）。

二级索引的一致性读：先 `lock_sec_rec_cons_read_sees()`（[lock0lock.cc:263](storage/innobase/lock/lock0lock.cc#L263)）根据索引页的 `max_trx_id` 和 view 决定“二级索引项是否足够新、需不需要回表”；需要回表时由 `row_sel_get_clust_rec_for_mysql()`（调用见 [row0sel.cc:5374-5400](storage/innobase/row/row0sel.cc#L5374-L5400)）取聚簇记录，之后走同样的聚簇记录可见性判断 + undo 回溯。因为二级索引页没有 `DB_TRX_ID`，历史版本的完整信息只能到聚簇索引的 Undo 链上找。

```mermaid
sequenceDiagram
    participant RS as row_search_mvcc
    participant LK as lock_clust_rec_cons_read_sees
    participant VB as row_vers_build_for_consistent_read
    participant PU as trx_undo_prev_version_build
    participant UP as row_upd_rec_in_place
    RS->>LK: 用 rec 的 DB_TRX_ID 问 ReadView
    alt changes_visible 为 true
        LK-->>RS: 当前版本可见，直接返回
    else 不可见
        LK-->>RS: false
        RS->>VB: 构建历史版本
        loop 直到可见或到链头
            VB->>PU: 从当前 version 沿 roll_ptr 解析一条 Undo Record
            PU->>UP: 复制当前版本并用旧值覆盖字段
            UP-->>VB: 得到 prev_version
            alt prev_version 为空
                VB-->>RS: old_vers = nullptr，行对 view 不存在
            else view.changes_visible 为 true
                VB-->>RS: 返回 old_vers
            else 仍不可见
                VB->>VB: version = prev_version，继续
            end
        end
    end
```

### 7.3 单步回溯：`trx_undo_prev_version_build()`

`trx_undo_prev_version_build()`（[trx0rec.cc:2450-2660](storage/innobase/trx/trx0rec.cc#L2450-L2660)）一次把 `rec` 回退一个版本：

1. 取 `roll_ptr = row_get_rec_roll_ptr(rec, index, offsets)`。若 `trx_undo_roll_ptr_is_insert(roll_ptr)` 为真，说明 `rec` 是该行的首个插入版本，**没有更老版本**，直接 `return true` 且 `*old_vers = nullptr`（[trx0rec.cc:2479-2486](storage/innobase/trx/trx0rec.cc#L2479-L2486)）：
   ```cpp
   // [trx0rec.cc:2479-2486] 节选
   roll_ptr = row_get_rec_roll_ptr(rec, index, offsets);
   *old_vers = nullptr;
   if (trx_undo_roll_ptr_is_insert(roll_ptr)) {
     /* The record rec is the first inserted version */
     return true;
   }
   ```
2. 复制 Undo Record：`trx_undo_get_undo_rec()`（[trx0rec.cc:2426-2442](storage/innobase/trx/trx0rec.cc#L2426-L2442)）在 `purge_sys->latch` 的 `S` 锁下检查 `purge_sys->view->changes_visible(rec_trx_id)`——如果 purge view 认为该事务早已结束（purge 可能已经把对应的 undo 记录删了），正常一致性读直接返回 false（`DB_MISSING_HISTORY`）；带 `TRX_UNDO_PREV_IN_PURGE` 标记的 purge 线程则强制读取。真正读取时 `trx_undo_get_undo_rec_low()`（[trx0rec.cc:2380-2411](storage/innobase/trx/trx0rec.cc#L2380-L2411)）做：
   - `trx_undo_decode_roll_ptr(roll_ptr, &is_insert, &undo_num, &page_no, &offset)` 解出 7 位 `undo_num`、32 位页号、16 位偏移；
   - `trx_undo_num_to_space_id(undo_num, is_temp)` 算出 undo 表空间的 `space_id`（临时表走 `m_noredo` 的临时表空间）；
   - `trx_undo_page_get_s_latched()` 取页，`trx_undo_rec_copy()` 把整条记录复制到 heap。
3. 解析记录：`trx_undo_rec_get_pars()` 取 `type/cmpl_info/undo_no/table_id`；如果 `table_id != index->table->id` 说明表被重建过且旧表的 undo 还没被 purge 完，当作“无可回溯版本”返回（[trx0rec.cc:2508-2517](storage/innobase/trx/trx0rec.cc#L2508-L2517)）；`trx_undo_update_rec_get_sys_cols()` 取出旧 `trx_id / roll_ptr / info_bits`；`trx_undo_rec_skip_row_ref()` 跳过 Key Fields；`trx_undo_update_rec_get_update()` 把 Update Fields 解析为 `upd_t`（旧值），并把旧 `trx_id / roll_ptr` 作为两个附加字段放进 update vector。
4. 构造 `old_vers`：
   - 如果这次更新导致字段变长/变短或涉及外部存储（`row_upd_changes_field_size_or_external()`，[trx0rec.cc:2550](storage/innobase/trx/trx0rec.cc#L2550)）：把当前 `rec` 转成 index entry，用 `row_upd_index_replace_new_col_vals()` 把旧值换进去，再用 `rec_convert_dtuple_to_rec()` 重新拼出记录（[trx0rec.cc:2593-2602](storage/innobase/trx/trx0rec.cc#L2593-L2602)）；
   - 否则：直接 `rec_copy()` 复制当前记录，再调用 `row_upd_rec_in_place(*old_vers, index, offsets, update, nullptr)`（[trx0rec.cc:2603-2609](storage/innobase/trx/trx0rec.cc#L2603-L2609)，实现见 [row0upd.cc:469](storage/innobase/row/row0upd.cc#L469)）用旧值原地覆盖字段。

```cpp
// [trx0rec.cc:2603-2609] 节选：常见的“原地覆盖旧值”分支
} else {
  buf = static_cast<byte *>(mem_heap_alloc(heap, rec_offs_size(offsets)));
  *old_vers = rec_copy(buf, rec, offsets);        // 复制当前版本
  rec_offs_make_valid(*old_vers, index, offsets);
  row_upd_rec_in_place(*old_vers, index, offsets, update, nullptr); // 用旧值覆盖
}
```

注意 update vector 里包含两个附加字段（旧 `DB_TRX_ID` 和旧 `DB_ROLL_PTR`，[trx0rec.cc:1754-1778](storage/innobase/trx/trx0rec.cc#L1754-L1778)），所以 `row_upd_rec_in_place()` 之后，`*old_vers` 记录头上的 `DB_TRX_ID / DB_ROLL_PTR` 也已经变成上一版本的值，外层循环才能继续拿它做可见性判断并继续往更老回溯。

### 7.4 完整示例（对应原文 undo_mvcc 图）

沿用 4.1 的表 `t(id PK, a)` 与事务 I/J/K，另加读事务 R。设 R 打开 ReadView 时：

- 事务 I 已提交；
- 事务 J 仍活跃（J 的 trx_id 在 `m_ids` 中）；
- 事务 K 尚未开始（K 的 trx_id >= `m_low_limit_id`）。

则 R 的 ReadView 大致为：`m_ids = {J}`，`m_up_limit_id = J.id`，`m_low_limit_id = K.id`（ID 递增分配）。R 查询 `SELECT a FROM t WHERE id = 1`：

| 步骤 | 当前版本（`a`, `DB_TRX_ID`） | `changes_visible(trx_id)` 判定 | 动作 |
| --- | --- | --- | --- |
| 1 | `('C', K)` | `K >= m_low_limit_id` → `false` | 沿 `DB_ROLL_PTR` 找到 K 的 Update Undo Record，解析出旧值 `a='B'`、旧 `trx_id=J`、旧 `roll_ptr` |
| 2 | `('B', J)` | `J` 在 `m_ids` 中 → `false` | 继续用上一步解析出的旧 `roll_ptr` 找到 J 的 Update Undo Record，解析出旧值 `a='A'`、旧 `trx_id=I`、旧 `roll_ptr` |
| 3 | `('A', I)` | `I < m_up_limit_id` → `true` | 返回 `a='A'`；若继续追溯，I 的 `roll_ptr` 是 Insert 类型，版本链到此结束 |

这就是原文 `undo_mvcc` 图的内容。要点：

- 写事务一旦提交，它的 Undo Log 即使被 purge 回收，也只会回收“**所有当前及未来 ReadView 都不再需要**”的部分（`trx_no < m_lowest_needed_trx_no`），所以 R 能安全地沿链回溯到 `a='A'`；
- ReadView 的 `m_low_limit_no` 与 purge 的 `m_lowest_needed_trx_no` 是同一套水位线，把 MVCC 和 Purge 耦合在一起（第 9 章）。

---

## 8. Undo for Crash Recovery

崩溃恢复要保证“未提交事务的所有影响被抹掉”。由于 InnoDB 允许脏页提前落盘（Steal），恢复必须同时依赖 Redo 与 Undo：**Redo 负责把包括 Undo 页在内的所有页恢复到崩溃前的一致状态；Undo 负责回滚未提交事务**。原文强调“Undo 的组织结构比 Redo Log 复杂得多，按事务分配而不是顺序写入，所以 Undo 自身的持久性要靠 Redo 保证”，源码完全印证这一点。

### 8.1 Redo 如何保护 Undo

第 2 章表格已经列出 `MLOG_UNDO_INIT / MLOG_UNDO_HDR_CREATE / MLOG_UNDO_HDR_REUSE / MLOG_UNDO_INSERT / MLOG_UNDO_ERASE_END` 五类 Redo（定义 [mtr0types.h:112-124](storage/innobase/include/mtr0types.h#L112-L124)，重放分派 [log0redo.cc:635-663](storage/innobase/log/log0redo.cc#L635-L663)）：

- **建段/建头**：`trx_undo_page_init()` 初始化 Undo Page 写 `MLOG_UNDO_INIT`；首次写 Header 写 `MLOG_UNDO_HDR_CREATE`（携带 trx_id）；复用 cached insert segment 写 `MLOG_UNDO_HDR_REUSE`；
- **写记录**：`trx_undof_page_add_undo_rec_log()` 把整条记录主体（除开头 2 字节 next 指针外）写入 `MLOG_UNDO_INSERT`；
- **放弃半截记录**：页满时 `trx_undo_erase_page_end()` 用 `0xff` 填充页尾并写 `MLOG_UNDO_ERASE_END`，保证重放出的页与原页逐字节一致；
- **其他元数据**：slot 赋值（`trx_rsegf_set_nth_undo`）、`TRX_UNDO_PAGE_FREE` 更新、history list 指针（`flst_add_first/flst_remove`）、segment state 变更等，走 `mlog_write_ulint` / `flst_*` 的通用 Redo 记录。

恢复时 Redo 重放是**页级、物理**的：按 LSN 把 Undo 页的页头、日志头、记录、链表指针等全部重放出来，恢复出崩溃瞬间的 Undo 磁盘结构。

### 8.2 启动流程：重建 Undo 内存结构并识别未结束事务

```mermaid
flowchart TB
    R["Redo 重放完成<br/>所有数据页/Undo 页恢复到一致状态"] --> S1["trx_sys_init_at_db_start<br/>trx0sys.cc:485"]
    S1 --> S2["trx_rsegs_init / trx_rsegs_parallel_init<br/>遍历每个 undo 表空间的 RSEG_ARRAY"]
    S2 --> S3["trx_rseg_mem_create<br/>初始化 trx_rseg_t"]
    S3 --> S4["trx_undo_lists_init<br/>扫描 1024 个 slot"]
    S4 --> S5["trx_undo_mem_init<br/>读 segment state / log header 构造 trx_undo_t"]
    S5 --> S6["trx_lists_init_at_db_start<br/>trx_resurrect 根据 undo list 复活 trx_t"]
    S6 --> S7["srv_dict_recover_on_restart<br/>同步回滚 DD 事务"]
    S7 --> S8["srv_start_threads_after_ddl_recovery<br/>启动 trx_recovery_rollback_thread"]
    S8 --> S9["trx_recovery_rollback -> trx_rollback_or_clean_recovered<br/>ACTIVE 事务后台回滚 / COMMITTED 清理 insert undo"]
```

**① 扫描 rseg 与 undo slot**：`trx_sys_init_at_db_start()`（[trx0sys.cc:485-615](storage/innobase/trx/trx0sys.cc#L485-L615)）在 `srv_force_recovery < SRV_FORCE_NO_UNDO_LOG_SCAN` 时调用 `trx_rsegs_init()`（[trx0rseg.cc:576-638](storage/innobase/trx/trx0rseg.cc#L576-L638)）或 `trx_rsegs_parallel_init()`（[trx0rseg.cc:525-574](storage/innobase/trx/trx0rseg.cc#L525-L574)）：

- 遍历所有 undo 表空间的 RSEG_ARRAY 页：`trx_rseg_get_page_no(space_id, slot)` 读出 slot 对应的 Rollback Segment Header 页号，遇到 `FIL_NULL` 停止；
- 对每个 rseg 调 `trx_rseg_mem_create()`（[trx0rseg.cc:358-455](storage/innobase/trx/trx0rseg.cc#L358-L455)）：
  - 初始化 `trx_rseg_t` 的四个 UT_LIST；
  - 从 rseg header 读 `max_size`、`TRX_RSEG_HISTORY_SIZE`；
  - 调 `trx_undo_lists_init()`（[trx0undo.cc:1425-1471](storage/innobase/trx/trx0undo.cc#L1425-L1471)）扫描 slot 数组：对每个非 `FIL_NULL` slot 调 `trx_undo_mem_init()`（[trx0undo.cc:1300-1419](storage/innobase/trx/trx0undo.cc#L1300-L1419)）；
  - 若 history list 非空（`flst_get_len > 0`），累计 `trx_sys->rseg_history_len`，读尾部第一个待 purge 的 Undo Log Header 的 `TRX_UNDO_TRX_NO`，填 `rseg->last_page_no/last_offset/last_trx_no/last_del_marks`，并把 `TrxUndoRsegs(rseg->last_trx_no)` 推入 `purge_queue`（[trx0rseg.cc:403-445](storage/innobase/trx/trx0rseg.cc#L403-L445)）。

`trx_undo_mem_init()` 的逻辑（[trx0undo.cc:1300-1419](storage/innobase/trx/trx0undo.cc#L1300-L1419)）：

1. 读 Undo Page Header 的 `TRX_UNDO_PAGE_TYPE`；读 Undo Segment Header 的 `TRX_UNDO_STATE`、`TRX_UNDO_LAST_LOG`；读最后一个 Undo Log Header 的 `TRX_UNDO_TRX_ID`、`TRX_UNDO_FLAGS`、XID；
2. `trx_undo_mem_create()` 构造 `trx_undo_t`，填 `state`、`size`（page list 长度）、`last_page_no`、栈顶记录位置（最后一页最后一条记录，`top_offset` 与 `top_undo_no`）；
3. 按类型与 state 放入 rseg 的某个链表（`state == TRX_UNDO_CACHED` 进 cached 链表，否则进 active 链表），并递增 `MONITOR_NUM_UNDO_SLOT_USED` / `CACHED` 计数（[trx0undo.cc:1393-1416](storage/innobase/trx/trx0undo.cc#L1393-L1416)）。

**② 复活事务**：`trx_sys_init_at_db_start()` 随后调用 `trx_lists_init_at_db_start()`（[trx0trx.cc:1147-1195](storage/innobase/trx/trx0trx.cc#L1147-L1195)）→ 对每个 rseg 调 `trx_resurrect()`（[trx0trx.cc:1081-1118](storage/innobase/trx/trx0trx.cc#L1081-L1118)）：

- 遍历 `rseg->insert_undo_list` → `trx_resurrect_insert()`（[trx0trx.cc:884-966](storage/innobase/trx/trx0trx.cc#L884-L966)）：新建 `trx_t`，`trx->id = undo->trx_id`、`trx->rsegs.m_redo.insert_undo = undo`、`is_recovered = true`；`undo->state != TRX_UNDO_ACTIVE` 时根据是否 prepared 设为 `TRX_STATE_PREPARED` 或 `TRX_STATE_COMMITTED_IN_MEMORY`，否则 `TRX_STATE_ACTIVE`；`trx->undo_no = undo->top_undo_no + 1`；
- 遍历 `rseg->update_undo_list` → `trx_resurrect_update()`（[trx0trx.cc:1007-1074](storage/innobase/trx/trx0trx.cc#L1007-L1074)）：同一个 `trx_id` 若已有 insert 事务则复用；否则新建 `trx_t`；同样按 `undo->state` 置 ACTIVE/PREPARED/COMMITTED_IN_MEMORY，绑定 `update_undo`。

**③ 处理未结束事务**：

- 数据字典事务：`srv_dict_recover_on_restart()`（[srv0start.cc:2128-2180](storage/innobase/srv/srv0start.cc#L2128-L2180)）中先 `trx_rollback_or_clean_recovered(false)`（[srv0start.cc:2137](storage/innobase/srv/srv0start.cc#L2137)），只同步回滚 DD 事务（`ddl_operation`），保证表定义一致后再复活普通表事务的锁；
- 普通事务：`srv_start_threads_after_ddl_recovery()`（[srv0start.cc:2276-2300](storage/innobase/srv/srv0start.cc#L2276-L2300)）在 `trx_sys_need_rollback()` 时创建后台线程 `trx_recovery_rollback_thread`（[srv0start.cc:2278-2285](storage/innobase/srv/srv0start.cc#L2278-L2285)，线程入口 [trx0roll.cc:850-856](storage/innobase/trx/trx0roll.cc#L850-L856)）：
  - `trx_recovery_rollback()`（[trx0roll.cc:783-843](storage/innobase/trx/trx0roll.cc#L783-L843)）先为待回滚表的复活事务拿共享 MDL，通知启动线程继续（`recovery_lock_taken`），再调用 `trx_rollback_or_clean_recovered(true)`；
  - `trx_rollback_or_clean_recovered()`（[trx0roll.cc:711-776](storage/innobase/trx/trx0roll.cc#L711-L776)）遍历 `trx_sys->rw_trx_list`，对每个复活事务调用 `trx_rollback_or_clean_resurrected()`（[trx0roll.cc:646-705](storage/innobase/trx/trx0roll.cc#L646-L705)）：
    - `TRX_STATE_ACTIVE`：调用 `trx_rollback_active()`（[trx0roll.cc:574-639](storage/innobase/trx/trx0roll.cc#L574-L639)）回滚。它构建 `QUE_FORK_RECOVERY` 查询图 + `roll_node_t`，经 `trx_rollback_start()` 启动与第 6 章完全相同的 `row_undo` 流程；日志形如 `Rolling back trx with id ...`、`Rollback of trx with id ... completed`；
    - `TRX_STATE_COMMITTED_IN_MEMORY`：事务其实已在崩溃前完成状态切换，只可能有残留 insert undo log，调用 `trx_cleanup_at_db_startup()`（[trx0trx.cc:2318-2345](storage/innobase/trx/trx0trx.cc#L2318-L2345)）清理；
    - `TRX_STATE_PREPARED`：XA 事务保持 prepared，留给 MySQL 层 `XA COMMIT/ROLLBACK` 决定。

```mermaid
stateDiagram-v2
    state "ACTIVE 未提交" as ACTIVE
    state "PREPARED XA 未决" as PREPARED
    state "COMMITTED_IN_MEMORY" as COMMITTED
    state "后台异步回滚" as RB
    state "启动清理残留 insert undo" as CLEAN
    state "完成" as DONE
    [*] --> ACTIVE: 崩溃前已写 Undo 且 state=ACTIVE
    [*] --> PREPARED: XA PREPARE 后崩溃
    [*] --> COMMITTED: 已改 state 但未完全收尾
    ACTIVE --> RB: trx_rollback_active
    RB --> DONE: row_undo 逆序撤销完成
    PREPARED --> PREPARED: 启动后保留 等待 XA 决议
    COMMITTED --> CLEAN: trx_cleanup_at_db_startup
    CLEAN --> DONE
    DONE --> [*]
```

### 8.3 与原文描述的两点对齐/修正

1. **“TRX_UNDO_ACTIVE 说明需要回滚，否则事务已结束”**：总体正确，但源码中还要区分 `TRX_UNDO_PREPARED / PREPARED_IN_TC`（XA 未决，不回滚也不清理）、`TRX_UNDO_CACHED`（不进 active list、不复活）、`TRX_UNDO_TO_FREE`（insert segment 待释放，事务已提交，复活为 COMMITTED_IN_MEMORY 后清理）、`TRX_UNDO_TO_PURGE`（update 已提交，交给 history list/purge）。
2. **“在 `srv_dict_recover_on_restart` 中启动 `trx_recovery_rollback_thread`”**：在本仓库 trunk 中，`srv_dict_recover_on_restart()` 只负责**同步回滚 DD 事务**（`trx_rollback_or_clean_recovered(false)`）；后台回滚线程是在 `srv_start_threads_after_ddl_recovery()` 中创建的（[srv0start.cc:2276-2285](storage/innobase/srv/srv0start.cc#L2276-L2285)）。这是 trunk 与原文（8.0）在启动流程叙述上的差异，详见[附录 A](#附录-a-版本差异速查)。

---

## 9. Undo 的清理

MVCC 需要历史版本，但历史版本不能永久保留。Undo 的清理（Purge）要回答两个问题：

1. **哪些 Undo Log 可以清？** 判断标准是“没有任何现有或未来的 ReadView 会再需要它”。
2. **怎么清？** 分为三层：清理记录（Undo Purge / history truncate）→ 清理 Undo Log / Undo Segment（Undo Truncate）→ 重建整个 Undo Tablespace（Undo Tablespace Truncate）。

### 9.0 清理水位：purge view 与 `m_lowest_needed_trx_no`

- 每个读事务在 ReadView 中记录 `m_low_limit_no`（创建时 `serialisation_min_trx_no`）。任何 `trx_no < m_low_limit_no` 的事务在 view 打开前已提交，其修改对 view 可见，view 不会需要这些事务的 Undo。
- Purge 协调线程周期调用 `trx_purge_update_oldest_needed()`（[trx0purge.cc:261-294](storage/innobase/trx/trx0purge.cc#L261-L294)）：
  - `trx_sys->mvcc->clone_oldest_view(purge_sys->view)`（[read0read.cc:710-760](storage/innobase/read/read0read.cc#L710-L760)）克隆当前**最老的活跃 ReadView** 作为 purge view（若无活跃 view，则用当前时刻 prepare 一个新 view）；
  - `purge_sys->m_lowest_needed_trx_no = min(purge_sys->view->get_lowest_needed_trx_no(), clone_sys->get_gtid_persistor().get_oldest_trx_no())`：既不能超过最老 view 需要的 `m_low_limit_no`，也不能超过 GTID 持久化还没落盘的最老 trx_no（GTID 存在 undo header 里，undo 被删则 GTID 丢失）。

原文的 `undo_purge` 图：ReadView 链表中“最老的 ReadView”在获取时事务 J 已经提交（`J.trx_no < m_low_limit_no`），所以所有当前/未来 view 都不需要 J 之前的 Undo；J 及其更老事务的 Undo Log 可以清理。源码中真正参与比较的是 `trx->no`（提交序号 `TRX_UNDO_TRX_NO`）与上述 `m_lowest_needed_trx_no`，下文的 purge 游标、history truncate、undo 表空间 truncate 都以此为上限。

### 9.1 扫描一批要清理的 Undo Records

#### 后台线程模型

- **purge coordinator**：`srv_purge_coordinator_thread()`（[srv0srv.cc:3069](storage/innobase/srv/srv0srv.cc#L3069)）主循环调 `srv_do_purge()`（[srv0srv.cc:2881-2968](storage/innobase/srv/srv0srv.cc#L2881-L2968)），自适应决定本轮使用的线程数 `n_use_threads`（1..`innodb_purge_threads`，根据 history list 长度和活动情况增减），调用 `trx_purge(n_use_threads, srv_purge_batch_size, do_truncate)`；
- **purge workers**：`srv_worker_thread()`（[srv0srv.cc:2825-2869](storage/innobase/srv/srv0srv.cc#L2825-L2869)）挂起等待任务队列 `srv_task_execute()` 执行；`trx_purge()` 中把前 `n_threads - 1` 个任务 `srv_que_task_enqueue_low(thr)` 入队，自己跑最后一个，然后 `trx_purge_wait_for_workers_to_complete()`（[trx0purge.cc:1864-1888](storage/innobase/trx/trx0purge.cc#L1864-L1888)）；
- **参数**：`innodb_purge_threads`（默认 1 若 CPU<=16，否则 4，见 [ha_innodb.cc:22321-22330](storage/innobase/handler/ha_innodb.cc#L22321-L22330) 与 [ha_innodb.cc:22945-22947](storage/innobase/handler/ha_innodb.cc#L22945-L22947)）；`innodb_purge_batch_size`（默认 300，**单位是 Undo Page 数**而不是记录数，[ha_innodb.cc:22312-22318](storage/innobase/handler/ha_innodb.cc#L22312-L22318)、[trx0purge.cc:1762](storage/innobase/trx/trx0purge.cc#L1762)）。

`trx_purge()`（[trx0purge.cc:1905-1989](storage/innobase/trx/trx0purge.cc#L1905-L1989)）的主要步骤：

1. `trx_purge_update_oldest_needed()` 更新水位；`trx_purge_dml_delay()` 根据 `innodb_max_purge_lag` / `innodb_max_purge_lag_delay` 计算 DML 延迟；
2. `trx_purge_attach_undo_recs(n_purge_threads, batch_size)`（[trx0purge.cc:1718-1792](storage/innobase/trx/trx0purge.cc#L1718-L1792)）从 history list 中收集至多 `batch_size` 个 Undo Page 的记录到 heap，按 `table_id` 分组后分给各 worker 的 `purge_node_t::recs`；
3. 提交任务到 work queue，等 worker 完成；
4. 释放本批累积的 LOB 首页；若 `truncate == true` 调 `trx_purge_truncate()`（[trx0purge.cc:1891-1901](storage/innobase/trx/trx0purge.cc#L1891-L1901)）。

#### 多个 History List 的全局有序：`purge_queue` 最小堆

每个 rseg 的 history list 内部按 `trx_no` 有序（头最新、尾最老），但多个 rseg 之间需要合并成一个全局 `trx_no` 递增的顺序。源码实现（对应原文 `undo_purge_1` 图）：

- `purge_pq_t` 是 `std::priority_queue<TrxUndoRsegs, ..., TrxUndoRsegs>`（[trx0types.h:606-631](storage/innobase/include/trx0types.h#L606-L631)），比较器 `lhs.m_trx_no > rhs.m_trx_no` 使其成为**最小堆**；
- `TrxUndoRsegs`（[trx0types.h:552-626](storage/innobase/include/trx0types.h#L552-L626)）保存一个 `trx_no` 和至多 2 个 rseg（同一事务的 redo rseg 与 temp rseg 可一起入队，`set_next()` 中合并相同 `trx_no` 的元素）；
- 什么时候入队：① 提交时 `trx_serialisation_number_get()` 在 redo/temp rseg 中至少一个的 history list 原本为空（`rseg->last_page_no == FIL_NULL`）时，把为空的 rseg 装入 `TrxUndoRsegs(trx->no)` 推入 `purge_queue`（[trx0trx.cc:1550-1570](storage/innobase/trx/trx0trx.cc#L1550-L1570)）；② 启动时 `trx_rseg_mem_create()` 对非空 history list 把最老日志的 `trx_no` 入队（[trx0rseg.cc:403-445](storage/innobase/trx/trx0rseg.cc#L403-L445)）；
- `TrxUndoRsegsIterator::set_next()`（[trx0purge.cc:118-198](storage/innobase/trx/trx0purge.cc#L118-L198)）从堆顶弹出全局 `trx_no` 最小的元素，设置 `purge_sys->rseg / hdr_page_no / hdr_offset` 指向该 rseg 最老的待 purge 日志；
- `trx_purge_rseg_get_next_history_log()`（[trx0purge.cc:1183-1286](storage/innobase/trx/trx0purge.cc#L1183-L1286)）在一条 Undo Log 被处理完后，用 `flst_get_prev_addr()` 取该 rseg history list 里的**下一条更老/后续**日志（更新 `rseg->last_*`），若还有则 `purge_queue->push()` 把 rseg 以新 `last_trx_no` 重新入队（[trx0purge.cc:1266-1283](storage/innobase/trx/trx0purge.cc#L1266-L1283)）；
- `trx_purge_choose_next_log()`（[trx0purge.cc:1344-1355](storage/innobase/trx/trx0purge.cc#L1344-L1355)）在 `next_stored == false` 时调用 `set_next()`，并通过 `trx_purge_read_undo_rec()`（[trx0purge.cc:1291-1338](storage/innobase/trx/trx0purge.cc#L1291-L1338)）把游标定位到该 Undo Log 的第一条记录（`trx_undo_get_first_rec()`，若 `last_del_marks == false` 则该日志可直接跳过，用 dummy record 占位）。

用原文的示例节奏还原（设 rseg1 的 history list 从新到老是 `T6 → T5 → T1`，rseg2 是 `T7 → T4`，初始 `purge_queue = {rseg1@T1, rseg2@T4}`，比较器按最小 trx_no 出堆）：

```text
[trx_purge_choose_next_log]        pop min = T1(rseg1)；游标指向 T1 的第一条记录
[trx_purge_get_next_rec]           依次遍历 T1 的 Undo Record 并拷贝给 worker
[trx_purge_rseg_get_next_history_log] T1 遍历完；rseg1 的下一条是 T5；push rseg1@T5
[trx_purge_choose_next_log]        pop min = T4(rseg2)；遍历 T4
[trx_purge_rseg_get_next_history_log] T4 遍历完；rseg2 的下一条是 T7；push rseg2@T7
[trx_purge_choose_next_log]        pop min = T5(rseg1)；遍历 T5
[trx_purge_rseg_get_next_history_log] T5 遍历完；rseg1 的下一条是 T6；push rseg1@T6
[trx_purge_choose_next_log]        pop min = T6 ...  然后 T7 ...
```

这样无论 rseg 之间如何交错，实际处理顺序始终是全局 `trx_no` 递增：`T1 → T4 → T5 → T6 → T7`。

#### 单条 Undo Log 内的正向遍历

`trx_purge_get_next_rec()`（[trx0purge.cc:1359-1475](storage/innobase/trx/trx0purge.cc#L1359-L1475)）与回滚方向相反，是**从旧到新**遍历：

- 起点是 `TRX_UNDO_LOG_START` 指向的第一条记录（由 `trx_purge_read_undo_rec()` 定位并写入 `purge_sys->page_no/offset`）；
- 同页内用记录开头 2 字节 next 指针 `trx_undo_page_get_next_rec()` 向后走（[trx0undo.ic:217-237](storage/innobase/include/trx0undo.ic#L217-L237)）；走到页尾时 `trx_undo_get_next_rec()` 通过 `TRX_UNDO_PAGE_NODE` 的 FLST next 找下一页的首条记录（[trx0undo.cc:232-294](storage/innobase/trx/trx0undo.cc#L232-L294)）；
- 并不是每条记录都要交给 worker：遍历过程中会跳过不需要改索引的记录（[trx0purge.cc:1405-1440](storage/innobase/trx/trx0purge.cc#L1405-L1440)）：

  ```cpp
  // [trx0purge.cc:1413-1439] 节选（有省略）：寻找下一条真正需要 purge 的 Undo Record
  next_rec = trx_undo_page_get_next_rec(rec2, purge_sys->hdr_page_no, purge_sys->hdr_offset);
  if (next_rec == nullptr) {
    rec2 = trx_undo_get_next_rec(rec2, purge_sys->hdr_page_no,
                                 purge_sys->hdr_offset, &mtr);
    break;
  }
  rec2 = next_rec;
  type = trx_undo_rec_get_type(rec2);
  if (type == TRX_UNDO_DEL_MARK_REC) break;          // 删除标记：需要真正删记录
  cmpl_info = trx_undo_rec_get_cmpl_info(rec2);
  if (trx_undo_rec_get_extern_storage(rec2)) break;  // 更新过外部存储字段
  if ((type == TRX_UNDO_UPD_EXIST_REC) &&
      !(cmpl_info & UPD_NODE_NO_ORD_CHANGE)) break;  // 改了索引排序字段
  // 其余记录（如 UPD_NODE_NO_ORD_CHANGE 的普通更新）不会影响索引，跳过
  ```

#### 批量记录的分组与分发（trunk 补充）

`Purge_groups_t`（[trx0purge.cc:1477-1570](storage/innobase/trx/trx0purge.cc#L1477-L1570)）把本批拷贝出的记录按 `trx_undo_rec_get_table_id()` 哈希分到 `n_purge_threads` 个组（`m_grpid_umap` 维护 `table_id → group`，新表放进当前记录最少的组），`distribute_if_needed()`（[trx0purge.cc:1664-1674](storage/innobase/trx/trx0purge.cc#L1664-L1674)）在 history list 长度超过 `innodb_max_purge_lag` 时再做一轮均衡；然后 `assign(run_thrs)` 把各组挂到各 worker 的 `purge_node_t::recs`。按表分组可以降低多个 purge 线程同时修改同一张表的索引带来的锁/页争用。原文（8.0）描述的是 coordinator 扫描后直接分发给 worker，这一分组机制是 trunk 中值得注意的实现细节。

### 9.2 Undo Purge

Worker 侧的执行入口是 `row_purge_step()`（[row0purge.cc:1211-1258](storage/innobase/row/row0purge.cc#L1211-L1258)）：从 `node->recs` 取出一条记录，调用 `row_purge()`（[row0purge.cc:1150-1177](storage/innobase/row/row0purge.cc#L1150-L1177)）→ `row_purge_parse_undo_rec()`（[row0purge.cc:844-1069](storage/innobase/row/row0purge.cc#L844-L1069)）+ `row_purge_record()`（[row0purge.cc:1140](storage/innobase/row/row0purge.cc#L1140)，委托 `row_purge_record_func()`，[row0purge.cc:1075-1139](storage/innobase/row/row0purge.cc#L1075-L1139)）。

**解析**（`row_purge_parse_undo_rec`）：

- `trx_undo_rec_get_pars()` 取类型、`cmpl_info`、`updated_extern`、`undo_no`、`table_id`；
- 按 `table_id` 打开表；临时表、`.ibd` 已丢失、表已 drop、`type == TRX_UNDO_UPD_DEL_REC && !updated_extern`（[row0purge.cc:866-868](storage/innobase/row/row0purge.cc#L866-L868)）、或 `type == TRX_UNDO_UPD_EXIST_REC && UPD_NODE_NO_ORD_CHANGE && !updated_extern`（[row0purge.cc:1047-1055](storage/innobase/row/row0purge.cc#L1047-L1055)）的情况直接返回 false 跳过；
- `trx_undo_update_rec_get_sys_cols()` 取旧 `trx_id / roll_ptr / info_bits`；
- `trx_undo_rec_get_row_ref()` 生成聚簇键 Row Ref；
- `trx_undo_update_rec_get_update()` 解析 update vector（含旧值、外部字段信息）；
- 如果 `!(cmpl_info & UPD_NODE_NO_ORD_CHANGE)`，`trx_undo_rec_get_partial_row()` 从 Undo Record 尾部的 Ordering Fields 解析出“包含所有索引排序字段的 partial row”，purge 后续用它重建二级索引项（[row0purge.cc:1060-1064](storage/innobase/row/row0purge.cc#L1060-L1064)）。

**执行**（`row_purge_record_func`，[row0purge.cc:1075-1139](storage/innobase/row/row0purge.cc#L1075-L1139)）：

| `rec_type` | 函数 | 动作 |
| --- | --- | --- |
| `TRX_UNDO_DEL_MARK_REC` | `row_purge_del_mark()`（[row0purge.cc:657-692](storage/innobase/row/row0purge.cc#L657-L692)） | 对每个二级索引：从 partial row 构造索引项（`row_build_index_entry_low(..., ROW_BUILD_FOR_PURGE, ...)`），`row_purge_remove_sec_if_poss()` 能删就删；全部二级索引处理完后 `row_purge_remove_clust_if_poss()` 删除聚簇索引上的 delete-marked 记录 |
| `TRX_UNDO_UPD_EXIST_REC`（以及更新了外部字段的 `UPD_DEL_REC`） | `row_purge_upd_exist_or_extern_func()`（[row0purge.cc:699-828](storage/innobase/row/row0purge.cc#L699-L828)） | 对 `row_upd_changes_ord_field_binary()` 判定排序字段发生变化的二级索引，用旧 partial row 构造旧索引项并 `row_purge_remove_sec_if_poss()`；对 `dfield_is_ext()` 的更新字段调用 `lob::purge()` 释放旧的外部存储字段（LOB） |
| 其他（如无排序字段变化的 UPD_EXIST、无外部字段的 UPD_DEL） | — | 没有索引层面的清理工作，直接结束 |

**“能删才删”的判断**（所谓 `if_poss`）：

- 聚簇记录：`row_purge_remove_clust_if_poss_low()`（[row0purge.cc:136-234](storage/innobase/row/row0purge.cc#L136-L234)）恢复 pcur 定位，检查 `node->roll_ptr == row_get_rec_roll_ptr(rec, index, offsets)`（[row0purge.cc:184](storage/innobase/row/row0purge.cc#L184)）——若记录后来又被别的事务改过（`roll_ptr` 变了），说明它已经不是当年那个 delete-marked 版本，跳过；否则先 `btr_cur_optimistic_delete()`，失败走 `btr_cur_pessimistic_delete()`。外层 `row_purge_remove_clust_if_poss()`（[row0purge.cc:241-259](storage/innobase/row/row0purge.cc#L241-L259)）还带多次重试。
- 二级索引：`row_purge_remove_sec_if_poss()`（[row0purge.cc:580-615](storage/innobase/row/row0purge.cc#L580-L615)）先尝试乐观删（leaf），再悲观删（tree）并重试；悲观删前要调 `row_purge_poss_sec()`（[row0purge.cc:275-300](storage/innobase/row/row0purge.cc#L275-L300)）→ `row_vers_old_has_index_entry()`（[row0vers.cc:975](storage/innobase/row/row0vers.cc#L975)）确认“不存在比 purge view 更新的未删除/历史版本还需要这个二级索引项”，存在则**保留**该二级索引项——因为其他读事务可能正从更新的聚簇版本回溯到旧版本，而旧版本的二级索引项必须还在。
- `row_purge()` 中若本记录没删成功（返回 false，例如表空间不足），worker 会 `sleep 1s` 后重试解析/清理（[row0purge.cc:1163-1177](storage/innobase/row/row0purge.cc#L1163-L1177)）。

### 9.3 Undo Truncate

即使索引记录清了，Undo Log / Undo Segment 占用的磁盘页也要回收。`trx_purge_truncate()`（[trx0purge.cc:1891-1901](storage/innobase/trx/trx0purge.cc#L1891-L1901)）在每轮 purge 的 `truncate == true` 时调用 `trx_purge_truncate_history(limit)`（[trx0purge.cc:1092-1144](storage/innobase/trx/trx0purge.cc#L1092-L1144)）：

- `limit` 取 `purge_sys->limit` 或 `purge_sys->iter`（本批已经解析到的 `{trx_no, undo_no, undo_rseg_space}`），并被截断到不超过 `purge_sys->m_lowest_needed_trx_no`（[trx0purge.cc:1096-1106](storage/innobase/trx/trx0purge.cc#L1096-L1106)）；
- 遍历所有 undo 表空间的 `Rsegs` 以及临时表空间 `tmp_rsegs`，对每个 `trx_rseg_t` 调 `trx_purge_truncate_rseg_history(rseg, limit)`（[trx0purge.cc:564-661](storage/innobase/trx/trx0purge.cc#L564-L661)）。

`trx_purge_truncate_rseg_history()` 从 history list 尾部（最老日志）开始（`flst_get_last(rseg_hdr + TRX_RSEG_HISTORY)` + `trx_purge_get_log_from_hist()`）：

1. 读该 Undo Log Header 的 `TRX_UNDO_TRX_NO`：
   - 若 `undo_trx_no >= limit->trx_no`：停止；若恰好等于 `limit->trx_no` 且 rseg 的 space 与 `limit->undo_rseg_space` 相同，则调用 `trx_undo_truncate_start(rseg, page, offset, limit->undo_no)`（[trx0undo.cc:1200-1251](storage/innobase/trx/trx0undo.cc#L1200-L1251)）做**日志头部截断**：把 `undo_no < limit->undo_no` 的记录从前向后丢弃——只有整页都丢弃时才 `trx_undo_free_page()`，如果落在首页则调用 `trx_undo_empty_header_page()` 把 `TRX_UNDO_LOG_START` 推到 `trx_undo_page_get_end()`（[trx0undo.cc:1074-1090](storage/innobase/trx/trx0undo.cc#L1074-L1090)），保留页内其他日志/记录；
2. 若 `undo_trx_no < limit->trx_no`：整条日志已不再需要，分两种情况：
   - Undo Segment 状态是 `TRX_UNDO_TO_PURGE` 且 `TRX_UNDO_NEXT_LOG == 0`（本 segment 只有这条日志）→ `trx_purge_free_segment(rseg, hdr_addr, is_temp)`（[trx0purge.cc:479-561](storage/innobase/trx/trx0purge.cc#L479-L561)）：先把日志 header 的 `TRX_UNDO_DEL_MARKS` 置 false（标记该 log 已清完，防崩溃重复访问），循环 `fseg_free_step_not_header()` 释放日志占用的非首页页，再从 history list 摘除 header（`trx_purge_remove_log_hdr()`，[trx0purge.cc:466-472](storage/innobase/trx/trx0purge.cc#L466-L472)），最后 `fseg_free_step()` 释放 segment 首页，并更新 `TRX_RSEG_HISTORY_SIZE` 与 `rseg->decr_curr_size()`；
   - 否则（segment state 是 `TRX_UNDO_CACHED`，segment 还要复用；或 segment 首页还挂着其他日志）→ 只调用 `trx_purge_remove_log_hdr()` 把该 Undo Log Header 从 history list 摘除，**不释放页**（[trx0purge.cc:627-645](storage/innobase/trx/trx0purge.cc#L627-L645)）；
3. 继续处理 `prev_hdr_addr` 指向的下一个（更老的）日志，直到 `undo_trx_no >= limit->trx_no` 或链表为空。

**为什么 `SHOW ENGINE INNODB STATUS` 里 History list length 是跳变缩短的？** 因为默认并不是每批都做 history truncate：`srv_do_purge()` 中用 `(++count % srv_purge_rseg_truncate_frequency) == 0` 决定 `do_truncate`（[srv0srv.cc:2935-2941](storage/innobase/srv/srv0srv.cc#L2935-L2941)），`srv_purge_rseg_truncate_frequency` 默认 `TRUNCATE_FREQUENCY = 128`（[trx0undo_trunc.h:651](storage/innobase/include/trx0undo_trunc.h#L651)、[srv0srv.cc:171-172](storage/innobase/srv/srv0srv.cc#L171-L172)），由系统变量 `innodb_purge_rseg_truncate_frequency` 控制（默认 128，范围 1..128，[ha_innodb.cc:23202-23208](storage/innobase/handler/ha_innodb.cc#L23202-L23208)）。注意变量名与原文写的 `innodb_rseg_truncate_frequency` 不同，见[附录 A](#附录-a-版本差异速查)。

### 9.4 Undo Tablespace Truncate

history truncate 只能释放 Undo Segment 占用的页，不能缩小 Undo Tablespace 文件本身。当 undo 表空间文件持续增长时，InnoDB 通过“标记 inactive → 等空 → 删文件重建 → 重新 active”来截断整个 Undo Tablespace（对应原文 Undo Tablespace Truncate）：

```mermaid
flowchart TB
    A["ACTIVE<br/>新事务可以分配其中的 rseg"] -->|"trx_purge_mark_undo_for_truncate<br/>needs_truncation 或显式 SET INACTIVE"| B["INACTIVE_IMPLICIT / INACTIVE_EXPLICIT<br/>不再分配给新事务；已有事务靠 trx_ref_count 持有"]
    B -->|"trx_purge_check_if_marked_undo_is_empty<br/>所有 rseg 的 trx_ref_count=0 且 last_page_no=FIL_NULL"| C["空：trx_purge_truncate_marked_undo<br/>-> trx_purge_truncate_marked_undo_low"]
    C -->|"mark UNDO_UNUSABLE 标志"| D["trx_undo_truncate_tablespace<br/>删旧文件 -> 新 space_id 建新文件<br/>重建 FSP 头 / RSEG_ARRAY / rseg header<br/>重置 trx_rseg_t"]
    D -->|"implicit：set_active；explicit：set_empty"| E["ACTIVE 或 EMPTY"]
    E -->|"标记 usable，更新 DD 的 space_id 与 state"| F["完成一次 Undo Tablespace Truncate"]
```

源码细节：

- **触发开关与大小阈值**：`innodb_undo_log_truncate`（`srv_undo_log_truncate`，默认 **true**）开启隐式截断；`innodb_max_undo_log_size`（`srv_max_undo_tablespace_size`，默认 1GiB）是阈值（[ha_innodb.cc:23196-23213](storage/innobase/handler/ha_innodb.cc#L23196-L23213)）。`Tablespace::needs_truncation()`（[trx0undo_trunc.cc:215-255](storage/innobase/trx/trx0undo_trunc.cc#L215-L255)）判断是否“已经 inactive（显式/隐式）”或“开关打开、非 empty/init、且文件页数 `fil_space_get_size() > max(innodb_max_undo_log_size / page_size, undo_initial_size)`”；同时用 `CONCURRENT_UNDO_TRUNCATE_LIMIT` 防止同一 undo 编号频繁截断。
- **每次 purge 轮次中的选择与推进**：`trx_purge_truncate()` 末尾调 `trx_purge_truncate_undo_spaces()`（[trx0purge.cc:1148-1179](storage/innobase/trx/trx0purge.cc#L1148-L1179)），循环：
  1. `trx_purge_mark_undo_for_truncate(truncate_count)`（[trx0purge.cc:684-786](storage/innobase/trx/trx0purge.cc#L684-L786)）：如果已有一个被标记的表空间则继续处理它；否则优先选 `find_first_inactive_explicit()`（`ALTER UNDO TABLESPACE ... SET INACTIVE` 显式置为 inactive 的空间）；再否则在 `srv_undo_log_truncate` 打开、至少 2 个 active 表空间、且距离上次扫描超过 `PURGE_CHECK_UNDO_TRUNCATE_DELAY_IN_MS`（debug 10ms / release 1000ms，[trx0purge.cc:88-94](storage/innobase/trx/trx0purge.cc#L88-L94)）时，轮询找一个 `needs_truncation()` 的空间，调用 `undo_trunc->mark(undo_space)`（[trx0purge.cc:788-801](storage/innobase/trx/trx0purge.cc#L788-L801)）→ `set_inactive_implicit(&m_space_id_marked)`。**任何时刻最多只有一个表空间被 purge 标记**（`purge_sys->undo_trunc` 单实例）。
  2. `trx_purge_check_if_marked_undo_is_empty()`（[trx0purge.cc:807-860](storage/innobase/trx/trx0purge.cc#L807-L860)）：遍历该表空间里所有 rseg，要求 `rseg->trx_ref_count == 0`（没有事务还持有它）且 `rseg->last_page_no == FIL_NULL`（history list 已经没有待 purge 的 Undo Log）。不满足则本轮放弃，等下一轮。
  3. `trx_purge_truncate_marked_undo()`（[trx0purge.cc:1013-1090](storage/innobase/trx/trx0purge.cc#L1013-L1090)）：先拿表空间名对应 MDL（防并发 DDL）、检查 clone provisioning、加 `undo_truncate::ddl_mutex`；然后 `trx_purge_truncate_marked_undo_low()`（[trx0purge.cc:865-1008](storage/innobase/trx/trx0purge.cc#L865-L1008)）：
     - 在表空间头标记 `UNDO_UNUSABLE`（`mark_undo_tablespace_unusable()`），写 redo；随后调用 `trx_undo_truncate_tablespace(marked_space)` 真正重建；
     - 根据原状态决定目标状态：`INACTIVE_IMPLICIT` → 截断后 `set_active()` 重新投入轮转；`INACTIVE_EXPLICIT` → `set_empty()`，等待 `DROP UNDO TABLESPACE` 或重新 `SET ACTIVE`；
     - 清除 unusable 标志，更新 DD 中该表空间的 `space_id` 与 state（`dd_tablespace_set_id_and_state()`），`undo_trunc->reset()`。
- **重建细节** `trx_undo_truncate_tablespace()`（[trx0undo.cc:2060-2253](storage/innobase/trx/trx0undo.cc#L2060-L2253)）：
  1. `old_space_id = marked_space->id()`；`unuse_space_id(old_space_id)`；`new_space_id = use_next_space_id(space_num)`——**同一个 undo number 换一个新的 `space_id`**（保留范围内循环分配），旧的 `space_id` 之后会被释放回池子；
  2. 文件大小取 `UNDO_INITIAL_SIZE_IN_PAGES`（16MB 对应页数）；若该空间最近 1 秒内有过激进扩展（`m_undo_extend > 初始大小`），保留原大小的 1/4，避免频繁抖动；
  3. `fil_delete_tablespace(old_space_id)` 删除旧文件；`dd_tablespace_set_space_id()` 把新 space_id 写进 DD；`fil_undo_create(new_space_id, ...)` 以新 space_id 新建同名的 undo 文件；
  4. 重新初始化 FSP Header（`fsp_header_init`）、可选设置加密、`trx_rseg_array_create(new_space_id)` 创建第 3 页 RSEG_ARRAY；
  5. 对 `marked_rsegs` 里的每个 `trx_rseg_t`：`rseg->space_id = new_space_id`，`trx_rseg_header_create(new_space_id, ..., rseg->id)` 重新创建 rseg header 页并更新 RSEG_ARRAY 槽位；断言 `update_undo_list / insert_undo_list` 为空，清空并释放 cached undo 内存对象，重置 `max_size / curr_size / last_page_no / last_trx_no` 等；
  6. `marked_space->set_space_id(new_space_id)`，`fil_space_set_undo_size(new_space_id, true)`。

- **原文参数名对照**：原文写“如果 `innodb_trx_purge_truncate` 配置打开……扫描 `innodb_max_undo_log_size` 标记 inactive……通过 `trx_purge_initiate_truncate` 重建”。在当前源码中对应 `innodb_undo_log_truncate`、`innodb_max_undo_log_size`，重建函数为 `trx_undo_truncate_tablespace()`（由 `trx_purge_truncate_marked_undo()` 驱动），没有 `trx_purge_initiate_truncate` 这个名字。差异见[附录 A](#附录-a-版本差异速查)。

---

## 10. 总结

回到原文的总结脉络：Undo Record 中放什么、Undo Record 如何按逻辑/物理/文件/内存四层组织、以及 Undo 在写入、回滚、MVCC、崩溃恢复、Purge 中的角色。下面用两张表收束全部源码内容。

### 10.1 五个层级对照表

| 层级 | 对应磁盘结构 | 对应内存对象 | 关键函数 / 常量 |
| --- | --- | --- | --- |
| Undo Record | Undo Page 内的变长记录：`[2B next][type...payload...][2B prev]` | 读入 heap 的 `trx_undo_rec_t` 临时副本 | `trx_undo_page_report_insert/modify()`（[trx0rec.cc:483](storage/innobase/trx/trx0rec.cc#L483)、[trx0rec.cc:1153](storage/innobase/trx/trx0rec.cc#L1153)）、`trx_undo_rec_get_pars()`、`trx_undo_update_rec_get_update()` |
| Undo Log | Undo Log Header（旧式头 46 字节 + 预留 XA 140 字节 = 186 字节起；GTID 另加 65 或 129 字节）+ 一串 Undo Record | `trx_undo_t`；`trx_t.rsegs.m_redo / m_noredo` 的 `insert_undo / update_undo` | `trx_undo_header_create()`、`trx_undo_assign_undo()`、`TRX_UNDO_LOG_START` |
| Undo Segment | 首页 `UNDO_SEG_HDR` + Undo Page 双向链表（`TRX_UNDO_PAGE_LIST`）+ FSEG Header | `trx_undo_t`（持有 rseg slot `id`、`size`、`hdr_page_no`、栈顶指针） | `trx_undo_seg_create()`、`trx_undo_add_page()`、`trx_undo_seg_free()` |
| Rollback Segment | 1 个 header 页：History List + 1024 个 undo slot（16KB 页）+ FSEG Header | `trx_rseg_t` 及 `insert/update` 的 active/cached 四个链表 | `trx_rseg_header_create()`、`trx_rsegf_undo_find_free()`、`trx_purge_add_update_undo_to_history()` |
| Undo Tablespace | `undo_001` 等文件；页 3 为 RSEG_ARRAY；最多 127 个 undo 表空间 | `undo_truncate::Tablespace`、`Rsegs`、全局 `undo_truncate::spaces` | `trx_rseg_array_create()`、`trx_rseg_add_rollback_segments()`、`trx_undo_truncate_tablespace()` |

### 10.2 六大功能对照表

| 功能 | 关键函数链 | 一句话回顾 |
| --- | --- | --- |
| Undo 写入 | `trx_assign_rseg_durable()` → `trx_undo_report_row_operation()` → `trx_undo_assign_undo()` → `trx_undo_page_report_insert/modify()` → `trx_undo_set_state_at_finish()` → `trx_undo_update_cleanup()` / `trx_undo_insert_cleanup()` | 先向 rseg 领 slot（先用 cache 再新建），顺序写栈式记录，提交时把 segment state 改为 CACHED/TO_FREE/TO_PURGE；update 日志入 history list 且 rseg 入 `purge_queue` |
| Undo for Rollback | `trx_roll_pop_top_rec_of_trx()` → `row_undo()` → `row_undo_ins()` / `row_undo_mod()` → `row_undo_mod_clust()` → `trx_undo_truncate_end()` | 在 insert/update 两条日志间按 `top_undo_no` 合并弹栈，按记录类型逆操作，弹完即回收末尾页；`trx_roll_try_truncate` 受 `TRX_ROLL_TRUNC_THRESHOLD=1` 触发 |
| Undo for MVCC | `ReadView::changes_visible()` → `lock_clust_rec_cons_read_sees()` → `row_vers_build_for_consistent_read()` → `trx_undo_prev_version_build()` → `row_upd_rec_in_place()` | 不可见就沿 `roll_ptr` 回退一版，用旧值原地覆盖当前记录副本，检查旧 `DB_TRX_ID` 可见性，直到可见或到 Insert 终点 |
| Undo for Crash Recovery | Redo 重放 `MLOG_UNDO_*` → `trx_sys_init_at_db_start()` → `trx_rsegs_init()` → `trx_undo_lists_init()` → `trx_lists_init_at_db_start()` → `trx_resurrect()` → `srv_dict_recover_on_restart()` / `srv_start_threads_after_ddl_recovery()` → `trx_recovery_rollback_thread` → `trx_rollback_or_clean_recovered()` | Redo 先把 Undo 页恢复出来；启动扫描 slot 重建 rseg/undo 内存并复活事务；DD 事务同步回滚，普通事务由后台线程用同一套 `row_undo` 异步回滚 |
| Undo 清理（Purge） | `srv_purge_coordinator_thread()` → `trx_purge()` → `trx_purge_attach_undo_recs()` → `purge_queue` + `TrxUndoRsegsIterator::set_next()` → `trx_purge_get_next_rec()` → `row_purge()` → `row_purge_del_mark()` / `row_purge_upd_exist_or_extern_func()` | 按最老 ReadView 与 GTID persistor 算 `m_lowest_needed_trx_no`，按全局 `trx_no` 最小堆消费各 rseg history list；worker 真正删 delete-marked 记录和旧二级索引项，只删“确定没版本再需要”的项 |
| Undo Truncate | `trx_purge_truncate_history()` → `trx_purge_truncate_rseg_history()` → `trx_purge_free_segment()` / `trx_purge_remove_log_hdr()` / `trx_undo_truncate_start()`；`trx_purge_truncate_undo_spaces()` → `trx_purge_mark_undo_for_truncate()` → `trx_purge_truncate_marked_undo()` → `trx_undo_truncate_tablespace()` | 每 `innodb_purge_rseg_truncate_frequency` 轮做一次 history 截断释放无用的 Undo Log/Segment；超过 `innodb_max_undo_log_size` 时把整个 undo 表空间标记 inactive、等空后用新 `space_id` 重建文件 |

原文的标题是“**庖丁解 InnoDB 之 Undo Log**”，最终想表达的就是：**Undo 是“亦日志亦数据”的**——从行级修改的旧值出发，经记录头尾指针、页链表、FSEG、rseg slot、RSEG_ARRAY 层层组织成可持久化的数据；再通过 `roll_ptr` 与 ReadView 把“回滚”和“历史版本读取”统一到同一份数据上。理解了这五层结构与两条指针链（页内 `next/prev` 记录链、跨事务的 `DB_ROLL_PTR` 版本链），第 5–9 章的所有函数都只是在维护、遍历、回收它们。

---

## 附录 A 版本差异速查

> 说明：原文《庖丁解InnoDB之Undo LOG》写于 2021-10-30，基于 MySQL 8.0。下表只列出能在本仓库（MySQL 26.10.0 Innovation trunk）源码中**直接验证**的差异或补充；未列出的内容表示 trunk 与原文叙述一致（如 `TRX_RSEG_N_SLOTS = UNIV_PAGE_SIZE/16`、`MLOG_UNDO_*` 五类 redo、`row_undo_*` 回滚链路等）。

| 主题 | 原文（8.0）描述 | 本仓库 trunk（26.10.0） | 源码依据 |
| --- | --- | --- | --- |
| `roll_ptr` 7 位字段 | 笼统称为 “space number” | 明确为 **undo space number**（1..127；非 undo 表空间记 0）。源码注释：“After 8.0 this is an undo space number”。解码后用 `trx_undo_num_to_space_id(num, is_temp)` 还原 `space_id`（临时表返回 `srv_tmp_space.space_id()`） | [trx0undo.ic:39-74](storage/innobase/include/trx0undo.ic#L39-L74)、[trx0rseg.ic:138-166](storage/innobase/include/trx0rseg.ic#L138-L166) |
| 内存命名空间 | `undo::Tablespace` | 改为 `undo_truncate::Tablespace` / `undo_truncate::Tablespaces` / 全局 `undo_truncate::spaces`；状态机含 `ACTIVE / INACTIVE_IMPLICIT / INACTIVE_EXPLICIT / EMPTY / INIT` | [trx0undo_trunc.h:188-506](storage/innobase/include/trx0undo_trunc.h#L188-L506)、[trx0undo_trunc.h:510-646](storage/innobase/include/trx0undo_trunc.h#L510-L646)、[trx0types.h:468-536](storage/innobase/include/trx0types.h#L468-L536) |
| RSEG_ARRAY 页 | “第三个 Page 固定作为 128 个 Rollback Segment 的指针目录” | 固定页号 `FSP_RSEG_ARRAY_PAGE_NO = 3`；有 `RSEG_ARRAY_VERSION / RSEG_ARRAY_SIZE` 头、FSEG Header、尾部 200 字节预留；槽数组实际最大长度为 `FSP_MAX_ROLLBACK_SEGMENTS = 128`，每个表空间启用的 rseg 数由 `innodb_rollback_segments`（默认 128，范围 1..128）控制；启动扫描遇到第一个 `FIL_NULL` 即停 | [fsp0types.h:178-181](storage/innobase/include/fsp0types.h#L178-L181)、[trx0rseg.h:227-260](storage/innobase/include/trx0rseg.h#L227-L260)、[trx0rseg.cc:985-1021](storage/innobase/trx/trx0rseg.cc#L985-L1021)、[trx0rseg.cc:576-638](storage/innobase/trx/trx0rseg.cc#L576-L638)、[ha_innodb.cc:23217-23225](storage/innobase/handler/ha_innodb.cc#L23217-L23225) |
| Undo Segment 状态 | `ACTIVE / CACHED / TO_FREE / TO_PURGE`（正文提到 PREPARED） | 额外明确 `TRX_UNDO_PREPARED_80028`、`TRX_UNDO_PREPARED`、`TRX_UNDO_PREPARED_IN_TC` 三种 XA prepared 态；`trx_undo_t::is_prepared()` 判断三种态；Crash Recovery 对 PREPARED 不自动回滚 | [trx0undo.h:323-347](storage/innobase/include/trx0undo.h#L323-L347)、[trx0undo.ic:289-297](storage/innobase/include/trx0undo.ic#L289-L297) |
| Undo Log Header `TRX_UNDO_LOG_START` | “记录 Header 的结束位置，兼容后续 Header 增长” | 语义是**本日志第一条 Undo Record 的偏移**：初始为 Header（含预留 XID/GTID 区）末尾，purge 从日志头部截断时会被推进（源码注释明确“不一定等于 Header 结束偏移”） | [trx0undo.h:548-551](storage/innobase/include/trx0undo.h#L548-L551)、[trx0undo.cc:1074-1090](storage/innobase/trx/trx0undo.cc#L1074-L1090) |
| Update Undo Record 编码 | 图示为 type + undo_no + table_id + trx_id + rollptr + … | 统一用 1 字节 `type_cmpl`（低 4 位类型、bit4-5 `cmpl_info`、bit6 `TRX_UNDO_MODIFY_BLOB`、bit7 `TRX_UNDO_UPD_EXTERN`）；modify 记录**总是**置 bit6，因此类型字节后多 1 字节 flag（当前 `0x00`）；`trx_undo_rec_get_undo_no()` 会据此在 `undo_rec+4` 而非 `+3` 处读取 `undo_no` | [trx0rec.h:299-359](storage/innobase/include/trx0rec.h#L299-L359)、[trx0rec.cc:1232-1243](storage/innobase/trx/trx0rec.cc#L1232-L1243)、[trx0rec.ic:37-80](storage/innobase/include/trx0rec.ic#L37-L80) |
| 回滚/解析函数签名 | `trx_undo_rec_get_pars(...)` 输出 type/cmpl_info 等 | 额外输出 `type_cmpl_t &type_cmpl`（用于判定 LOB 扩展字段）；`row_undo_mod()` 明确分派到 `row_undo_mod_upd_exist_sec()` / `row_undo_mod_del_mark_sec()` / `row_undo_mod_upd_del_sec()`，再统一调用 `row_undo_mod_clust()` | [trx0rec.h:361-373](storage/innobase/include/trx0rec.h#L361-L373)、[row0umod.cc:1300-1324](storage/innobase/row/row0umod.cc#L1300-L1324) |
| Crash Recovery 回滚线程启动位置 | “在 `srv_dict_recover_on_restart` 中启动异步回滚线程 `trx_recovery_rollback_thread`” | `srv_dict_recover_on_restart()` 只同步调用 `trx_rollback_or_clean_recovered(false)` 回滚 DD 事务；`trx_recovery_rollback_thread` 在 `srv_start_threads_after_ddl_recovery()` 中按 `trx_sys_need_rollback()` 创建；重启扫描 undo slot 由 `trx_rsegs_init()` / `trx_rsegs_parallel_init()` 完成 | [srv0start.cc:2128-2140](storage/innobase/srv/srv0start.cc#L2128-L2140)、[srv0start.cc:2276-2290](storage/innobase/srv/srv0start.cc#L2276-L2290)、[trx0sys.cc:485-615](storage/innobase/trx/trx0sys.cc#L485-L615) |
| `innodb_purge_batch_size` 的量纲 | “扫描 `innodb_purge_batch_size` 个 Undo Records” | 变量说明是 “Number of UNDO log pages to purge in one batch”，`trx_purge_attach_undo_recs()` 的循环条件是 `n_pages_handled < batch_size`（默认 300，**按页计**）；且 trunk 用 `Purge_groups_t` 按 `table_id` 把记录分组分给多个 worker | [ha_innodb.cc:22312-22318](storage/innobase/handler/ha_innodb.cc#L22312-L22318)、[trx0purge.cc:1762-1784](storage/innobase/trx/trx0purge.cc#L1762-L1784)、[trx0purge.cc:1477-1570](storage/innobase/trx/trx0purge.cc#L1477-L1570) |
| Undo Truncate 频次参数 | `innodb_rseg_truncate_frequency` | 变量名为 `innodb_purge_rseg_truncate_frequency`（默认 128，范围 1..128）；`TRUNCATE_FREQUENCY = 128`；`srv_do_purge()` 中 `(++count % srv_purge_rseg_truncate_frequency) == 0` 时才给 `trx_purge()` 传 `truncate=true` | [ha_innodb.cc:23202-23208](storage/innobase/handler/ha_innodb.cc#L23202-L23208)、[trx0undo_trunc.h:651](storage/innobase/include/trx0undo_trunc.h#L651)、[srv0srv.cc:2935-2941](storage/innobase/srv/srv0srv.cc#L2935-L2941) |
| Undo Tablespace Truncate 参数与函数 | `innodb_trx_purge_truncate` 开关；`trx_purge_initiate_truncate()` 重建 | 开关是 `innodb_undo_log_truncate`（默认 true），阈值 `innodb_max_undo_log_size`（默认 1GiB）；流程为 `trx_purge_mark_undo_for_truncate()` → `trx_purge_check_if_marked_undo_is_empty()` → `trx_purge_truncate_marked_undo()` → `trx_undo_truncate_tablespace()`；每次截断给同一 undo number 分配**新 `space_id`**并重建 FSP 头、RSEG_ARRAY、rseg header；`INACTIVE_EXPLICIT` 截断后进入 `EMPTY` 等待 DROP | [ha_innodb.cc:23196-23213](storage/innobase/handler/ha_innodb.cc#L23196-L23213)、[trx0purge.cc:684-786](storage/innobase/trx/trx0purge.cc#L684-L786)、[trx0purge.cc:865-1008](storage/innobase/trx/trx0purge.cc#L865-L1008)、[trx0undo.cc:2060-2253](storage/innobase/trx/trx0undo.cc#L2060-L2253) |

---

## 附录 B 源码索引

| 文件 | 主要内容 | 关键符号 / 行号 |
| --- | --- | --- |
| [trx0undo.h](storage/innobase/include/trx0undo.h) | Undo 页/段/日志头偏移与常量、`trx_undo_t`、segment 状态 | 状态 [L323-347](storage/innobase/include/trx0undo.h#L323-L347)；`trx_undo_t` [L353-444](storage/innobase/include/trx0undo.h#L353-L444)；页头 [L477-494](storage/innobase/include/trx0undo.h#L477-L494)；段头 [L513-534](storage/innobase/include/trx0undo.h#L513-L534)；日志头 [L541-627](storage/innobase/include/trx0undo.h#L541-L627) |
| [trx0undo.ic](storage/innobase/include/trx0undo.ic) | `roll_ptr` 编解码、Undo Page 内记录定位 | `trx_undo_build_roll_ptr` [L45-55](storage/innobase/include/trx0undo.ic#L45-L55)；`trx_undo_decode_roll_ptr` [L63-74](storage/innobase/include/trx0undo.ic#L63-L74)；`trx_undo_page_get_prev_rec/next_rec` [L195-237](storage/innobase/include/trx0undo.ic#L195-L237) |
| [trx0rec.h](storage/innobase/include/trx0rec.h) / [trx0rec.ic](storage/innobase/include/trx0rec.ic) | Undo Record 类型、`type_cmpl_t`、解析函数声明、内联读取 | 类型常量 [L294-315](storage/innobase/include/trx0rec.h#L294-L315)；`type_cmpl_t` [L321-359](storage/innobase/include/trx0rec.h#L321-L359)；`trx_undo_rec_get_type/get_undo_no/copy` [trx0rec.ic L37-98](storage/innobase/include/trx0rec.ic#L37-L98) |
| [trx0rseg.h](storage/innobase/include/trx0rseg.h) / [trx0rseg.ic](storage/innobase/include/trx0rseg.ic) | Rollback Segment Header / RSEG_ARRAY 偏移、slot 访问、`num_to_space_id` | slot 数 [L185-197](storage/innobase/include/trx0rseg.h#L185-L197)；rseg 头 [L199-223](storage/innobase/include/trx0rseg.h#L199-L223)；RSEG_ARRAY [L227-259](storage/innobase/include/trx0rseg.h#L227-L259)；`trx_undo_num_to_space_id` [L138-166](storage/innobase/include/trx0rseg.ic#L138-L166) |
| [trx0types.h](storage/innobase/include/trx0types.h) | 回滚段内存对象、`Rsegs`、`TrxUndoRsegs`、`purge_pq_t` | `trx_rseg_t` [L214-321](storage/innobase/include/trx0types.h#L214-L321)；`Rsegs` [L331-547](storage/innobase/include/trx0types.h#L331-L547)；`TrxUndoRsegs` [L552-626](storage/innobase/include/trx0types.h#L552-L626)；`purge_pq_t` [L628-631](storage/innobase/include/trx0types.h#L628-L631) |
| [trx0trx.h](storage/innobase/include/trx0trx.h) | 事务侧 undo 指针 | `trx_undo_ptr_t` [L630-650](storage/innobase/include/trx0trx.h#L630-L650)；`trx_rsegs_t` [L652-664](storage/innobase/include/trx0trx.h#L652-L664)；`trx_t::rsegs` [L1019](storage/innobase/include/trx0trx.h#L1019) |
| [trx0purge.h](storage/innobase/include/trx0purge.h) | Purge 控制结构 | `purge_iter_t` [L119-138](storage/innobase/include/trx0purge.h#L119-L138)；`trx_purge_t` [L141-247](storage/innobase/include/trx0purge.h#L141-L247)；`TrxUndoRsegsIterator` [L250-277](storage/innobase/include/trx0purge.h#L250-L277) |
| [trx0undo_trunc.h](storage/innobase/include/trx0undo_trunc.h) | Undo 表空间编号/space_id 映射、截断状态机 | 文件头说明 [L31-60](storage/innobase/include/trx0undo_trunc.h#L31-L60)；`Tablespace` [L188-506](storage/innobase/include/trx0undo_trunc.h#L188-L506)；`Tablespaces` [L510-646](storage/innobase/include/trx0undo_trunc.h#L510-L646)；`Truncate` [L654-748](storage/innobase/include/trx0undo_trunc.h#L654-L748) |
| [trx0undo.cc](storage/innobase/trx/trx0undo.cc) | 建段/建头/加页/复用/分配/收尾/释放 | `trx_undo_seg_create` [L400-485](storage/innobase/trx/trx0undo.cc#L400-L485)；`trx_undo_header_create` [L505-569](storage/innobase/trx/trx0undo.cc#L505-L569)；`trx_undo_add_page` [L930-998](storage/innobase/trx/trx0undo.cc#L930-L998)；`trx_undo_assign_undo` [L1707-1814](storage/innobase/trx/trx0undo.cc#L1707-L1814)；`trx_undo_set_state_at_finish` [L1830-1853](storage/innobase/trx/trx0undo.cc#L1830-L1853)；`trx_undo_truncate_tablespace` [L2060-2253](storage/innobase/trx/trx0undo.cc#L2060-L2253) |
| [trx0rec.cc](storage/innobase/trx/trx0rec.cc) | Undo Record 写入与解析、MVCC 单步回溯 | `trx_undof_page_add_undo_rec_log` [L70-102](storage/innobase/trx/trx0rec.cc#L70-L102)；`trx_undo_page_report_insert` [L483-550](storage/innobase/trx/trx0rec.cc#L483-L550)；`trx_undo_rec_get_pars` [L554-589](storage/innobase/trx/trx0rec.cc#L554-L589)；`trx_undo_page_report_modify` [L1153-1700](storage/innobase/trx/trx0rec.cc#L1153-L1700)；`trx_undo_report_row_operation` [L2116-2373](storage/innobase/trx/trx0rec.cc#L2116-L2373)；`trx_undo_prev_version_build` [L2450-2660](storage/innobase/trx/trx0rec.cc#L2450-L2660) |
| [trx0roll.cc](storage/innobase/trx/trx0roll.cc) | 回滚执行、弹栈、截断、恢复期回滚 | `trx_rollback_active` [L574-639](storage/innobase/trx/trx0roll.cc#L574-L639)；`trx_rollback_or_clean_recovered` [L711-776](storage/innobase/trx/trx0roll.cc#L711-L776)；`trx_recovery_rollback_thread` [L850-856](storage/innobase/trx/trx0roll.cc#L850-L856)；`trx_roll_pop_top_rec_of_trx_low` [L919-1021](storage/innobase/trx/trx0roll.cc#L919-L1021)；`trx_rollback_start` [L1080-1105](storage/innobase/trx/trx0roll.cc#L1080-L1105) |
| [trx0purge.cc](storage/innobase/trx/trx0purge.cc) | History list、purge 游标、truncate、表空间截断 | `trx_purge_add_update_undo_to_history` [L378-460](storage/innobase/trx/trx0purge.cc#L378-L460)；`trx_purge_truncate_rseg_history` [L564-661](storage/innobase/trx/trx0purge.cc#L564-L661)；`trx_purge_mark_undo_for_truncate` [L684-786](storage/innobase/trx/trx0purge.cc#L684-L786)；`trx_purge_get_next_rec` [L1359-1475](storage/innobase/trx/trx0purge.cc#L1359-L1475)；`trx_purge_attach_undo_recs` [L1718-1792](storage/innobase/trx/trx0purge.cc#L1718-L1792)；`trx_purge` [L1905-1989](storage/innobase/trx/trx0purge.cc#L1905-L1989) |
| [trx0rseg.cc](storage/innobase/trx/trx0rseg.cc) | rseg header/RSEG_ARRAY 创建、内存初始化、rseg 分配 | `trx_rseg_header_create` [L61-128](storage/innobase/trx/trx0rseg.cc#L61-L128)；`trx_rseg_mem_create` [L358-455](storage/innobase/trx/trx0rseg.cc#L358-L455)；`trx_rsegs_init` [L576-638](storage/innobase/trx/trx0rseg.cc#L576-L638)；`trx_rseg_array_create` [L985-1021](storage/innobase/trx/trx0rseg.cc#L985-L1021) |
| [trx0trx.cc](storage/innobase/trx/trx0trx.cc) | rseg 轮询分配、事务复活、提交收尾 | `trx_resurrect_insert/update` [L884-1118](storage/innobase/trx/trx0trx.cc#L884-L1118)；`trx_lists_init_at_db_start` [L1147-1195](storage/innobase/trx/trx0trx.cc#L1147-L1195)；`get_next_redo_rseg` [L1200-1262](storage/innobase/trx/trx0trx.cc#L1200-L1262)；`trx_write_serialisation_history` [L1582-1704](storage/innobase/trx/trx0trx.cc#L1582-L1704)；`trx_commit_low` [L2191-2291](storage/innobase/trx/trx0trx.cc#L2191-L2291)；`trx_cleanup_at_db_startup` [L2318-2345](storage/innobase/trx/trx0trx.cc#L2318-L2345) |
| [trx0sys.cc](storage/innobase/trx/trx0sys.cc) | 启动扫描 undo | `trx_sys_init_at_db_start` [L485-615](storage/innobase/trx/trx0sys.cc#L485-L615) |
| [trx0undo_trunc.cc](storage/innobase/trx/trx0undo_trunc.cc) | undo 表空间编号/size 计算 | `Tablespace::needs_truncation` [L215-255](storage/innobase/trx/trx0undo_trunc.cc#L215-L255)；`num2id` [L437-455](storage/innobase/trx/trx0undo_trunc.cc#L437-L455) |
| [row0undo.cc](storage/innobase/row/row0undo.cc) | 行回滚入口与记录定位 | `row_undo_search_clust_to_pcur` [L172-255](storage/innobase/row/row0undo.cc#L172-L255)；`row_undo` [L309-375](storage/innobase/row/row0undo.cc#L309-L375) |
| [row0uins.cc](storage/innobase/row/row0uins.cc) | Insert Undo 回滚 | `row_undo_ins_parse_undo_rec` [L312-363](storage/innobase/row/row0uins.cc#L312-L363)；`row_undo_ins_remove_clust_rec` [L68-158](storage/innobase/row/row0uins.cc#L68-L158)；`row_undo_ins` [L464-507](storage/innobase/row/row0uins.cc#L464-L507) |
| [row0umod.cc](storage/innobase/row/row0umod.cc) | Update Undo 回滚 | `row_undo_mod_clust` [L259](storage/innobase/row/row0umod.cc#L259)；`row_undo_mod_del_unmark_sec_and_undo_update` [L578-772](storage/innobase/row/row0umod.cc#L578-L772)；`row_undo_mod_upd_del_sec` [L826](storage/innobase/row/row0umod.cc#L826)；`row_undo_mod_del_mark_sec` [L939](storage/innobase/row/row0umod.cc#L939)；`row_undo_mod_upd_exist_sec` [L1068](storage/innobase/row/row0umod.cc#L1068)；`row_undo_mod` [L1272-1331](storage/innobase/row/row0umod.cc#L1272-L1331) |
| [row0purge.cc](storage/innobase/row/row0purge.cc) | Purge worker | `row_purge_remove_clust_if_poss` [L241-259](storage/innobase/row/row0purge.cc#L241-L259)；`row_purge_del_mark` [L657-692](storage/innobase/row/row0purge.cc#L657-L692)；`row_purge_upd_exist_or_extern_func` [L699-828](storage/innobase/row/row0purge.cc#L699-L828)；`row_purge_parse_undo_rec` [L844-1069](storage/innobase/row/row0purge.cc#L844-L1069)；`row_purge_step` [L1211-1258](storage/innobase/row/row0purge.cc#L1211-L1258) |
| [row0vers.cc](storage/innobase/row/row0vers.cc) | 一致性读版本构建、二级索引旧项判断 | `row_vers_old_has_index_entry` [L975](storage/innobase/row/row0vers.cc#L975)；`row_vers_build_for_consistent_read` [L1228-1321](storage/innobase/row/row0vers.cc#L1228-L1321) |
| [row0sel.cc](storage/innobase/row/row0sel.cc) | `row_search_mvcc` 与一致性读分支 | `row_search_mvcc` [L4437](storage/innobase/row/row0sel.cc#L4437)；一致读分支 [L5327-5400](storage/innobase/row/row0sel.cc#L5327-L5400)；`row_sel_build_prev_vers_for_mysql` [L3085-3105](storage/innobase/row/row0sel.cc#L3085-L3105) |
| [lock0lock.cc](storage/innobase/lock/lock0lock.cc) | 记录可见性判定 | `lock_clust_rec_cons_read_sees` [L234-263](storage/innobase/lock/lock0lock.cc#L234-L263)；`lock_sec_rec_cons_read_sees` [L263](storage/innobase/lock/lock0lock.cc#L263) |
| [read0types.h](storage/innobase/include/read0types.h) / [read0read.cc](storage/innobase/read/read0read.cc) | ReadView 与视图生命周期 | `changes_visible` [L159-176](storage/innobase/include/read0types.h#L159-L176)；字段 [L243-274](storage/innobase/include/read0types.h#L243-L274)；`ReadView::prepare` [L441-464](storage/innobase/read/read0read.cc#L441-L464)；`MVCC::clone_oldest_view` [L710-760](storage/innobase/read/read0read.cc#L710-L760) |
| [srv0srv.cc](storage/innobase/srv/srv0srv.cc) / [srv0start.cc](storage/innobase/srv/srv0start.cc) | purge 线程、启动恢复线程 | `srv_worker_thread` [L2825](storage/innobase/srv/srv0srv.cc#L2825)；`srv_do_purge` [L2881-2968](storage/innobase/srv/srv0srv.cc#L2881-L2968)；`srv_purge_coordinator_thread` [L3069](storage/innobase/srv/srv0srv.cc#L3069)；`srv_dict_recover_on_restart` [L2128-2180](storage/innobase/srv/srv0start.cc#L2128-L2180)；`srv_start_threads_after_ddl_recovery` [L2276-2300](storage/innobase/srv/srv0start.cc#L2276-L2300) |
| [log0redo.cc](storage/innobase/log/log0redo.cc) / [mtr0types.h](storage/innobase/include/mtr0types.h) | Undo 相关 Redo 类型与重放分派 | `MLOG_UNDO_*` [mtr0types.h L112-124](storage/innobase/include/mtr0types.h#L112-L124)；重放分派 [log0redo.cc L635-663](storage/innobase/log/log0redo.cc#L635-L663) |
| [ha_innodb.cc](storage/innobase/handler/ha_innodb.cc) | 相关系统变量默认值 | `max_undo_log_size` [L23196-23202](storage/innobase/handler/ha_innodb.cc#L23196-L23202)；`purge_rseg_truncate_frequency` [L23202-23208](storage/innobase/handler/ha_innodb.cc#L23202-L23208)；`undo_log_truncate` [L23208-23212](storage/innobase/handler/ha_innodb.cc#L23208-L23212)；`rollback_segments` [L23217-23225](storage/innobase/handler/ha_innodb.cc#L23217-L23225)；`purge_batch_size` [L22312-22318](storage/innobase/handler/ha_innodb.cc#L22312-L22318)；`purge_threads` [L22321-22330](storage/innobase/handler/ha_innodb.cc#L22321-L22330) |

---

## 参考

原文（CatKang《庖丁解InnoDB之Undo LOG》）所列参考：

1. [MySQL 8.0.11 Source Code Documentation: Format of redo log](https://dev.mysql.com/doc/dev/mysql-server/8.0.11/PAGE_INNODB_REDO_LOG_FORMAT.html)
2. [MySQL Source Code](https://github.com/mysql/mysql-server)
3. [The basics of the InnoDB undo logging and history system](https://blog.jcole.us/2014/04/16/the-basics-of-the-innodb-undo-logging-and-history-system/)
4. [MySQL · 引擎特性 · InnoDB undo log 漫游](http://mysql.taobao.org/monthly/2015/04/01/)
5. [数据库故障恢复机制的前世今生](http://catkang.github.io/2019/01/16/crash-recovery.html)
6. [浅析数据库并发控制机制](http://catkang.github.io/2018/09/19/concurrency-control.html)
7. [庖丁解InnoDB之REDO LOG](http://catkang.github.io/2020/02/27/mysql-redo.html)

本文使用的本地源码基线：

- 仓库：`D:\MySQL\mysql-server-trunk\mysql-server-trunk`（`MYSQL_VERSION` = 26.10.0 Innovation，见 [MYSQL_VERSION](MYSQL_VERSION)）
- 主要目录：`storage/innobase/trx`、`storage/innobase/row`、`storage/innobase/include`、`storage/innobase/srv`、`storage/innobase/handler`
