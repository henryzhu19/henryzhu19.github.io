---
title: "庖丁解 InnoDB 之 Buffer Pool（源码整理版）"
date: 2026-12-29T00:20:23+08:00
lastmod: 2026-12-29T00:20:23+08:00
draft: false
categories: ["MySQL"]
tags: ["InnoDB", "Buffer Pool", "MySQL", "源码"]
series: ["庖丁解 MySQL 源码整理"]
order: 2
ShowToc: false
---
> **文档编号：v3**
>
> 源码基线：MySQL **26.10.0 Innovation** trunk（本仓库 [MYSQL_VERSION:1-7](MYSQL_VERSION#L1-L7)，上一 LTS 为 9.7.0）。
>
> 整理骨架：CatKang《庖丁解InnoDB之Buffer Pool》（2023-08-08，基于 MySQL 8.0，原文：<https://catkang.github.io/2023/08/08/mysql-buffer-pool.html>）。本文沿用原文的章节顺序与核心论点，逐节回到本仓库源码重新核对，补充当前 trunk 的结构体字段、函数调用链、关键逻辑推导、数值示例与行号证据；凡与原文（8.0）代码形态不一致之处，均在对应小节与[附录 A](#附录-a-版本差异速查)中标注。
>
> 阅读约定：
> - 文内形如 `[buf0buf.cc:4323-4471](storage/innobase/buf/buf0buf.cc#L4323-L4471)` 的链接指向本仓库源码；行号以当前工作区为准，升级后可能漂移，请以函数名为准。
> - 代码块均为源码**节选**，有省略时会显式标注；中文注释为本文添加。
> - 原文有意省略 Change Buffer、压缩页（compressed page）细节、Double Write Buffer（dblwr）等，本文同样只在必要处点到，压缩页仅说明对主流程的分支影响。
> - 本文讨论的是 Buffer Pool 自身的机制；B+Tree 搜索、MTR/Redo、Undo 等配套内容见 [REDO 文档](/posts/mysql/innodb-redo-log/)、[Undo 文档](/posts/mysql/innodb-undo-log/)、[Lock 文档](/posts/mysql/innodb-lock/)。
> - 文中“示意值”表示为了演示公式而构造的数字，不对应某个真实实例的输出。
> - **v3 阅读提示**：每章开头有 `这一章用大白话讲`，每节开头有 `一句话看懂`，主章节末尾有 `本章人话小结`。赶时间可以先只读这些框，再回头看源码细节与链接。

| 版本 | 日期 | 变更摘要 |
| --- | --- | --- |
| v1 | 2026-12-23 | 按 CatKang 原文目录建立 Buffer Pool 专题文档；基于 MySQL 26.10.0 trunk 补充核心结构体、Buf_fetch、LRU midpoint、page cleaner 与锁层次速查 |
| v2 | 2026-12-24 | 按原文目录深度重写：行号逐项复核；补齐状态字段/锁关系、Buf_fetch 全分支、MTR commit 与脏页登记、初始化与在线 Resize、读 IO 完成、预读算法、LRU 维护与数值示例、Adaptive_flush 全公式与算例、page cleaner 主循环与任务分发、Flush/Sync/Single 路径、死锁 Latch Order **方向修正**、示例场景拆解（换页、Flush List 刷脏、LRU List 刷脏），扩展附录差异表与源码索引 |
| v3 | 2026-12-24 | 通俗化重排 + Mermaid 美化：新增“人话导读：一个图书馆的比喻”与一张总览图；每章补“大白话”导读、每节补“一句话看懂”、主章节末补“人话小结”；全部 13 张 Mermaid 图重绘为统一配色的语义化样式（入口/流程/决策/命中/淘汰/脏页/锁/失败），时序图增加阶段底色与序号，状态图改为中文四态；源码引用与结论与 v2 一致 |

---

## 目录

- [背景](#背景)
  - [人话导读：一个图书馆的比喻](#人话导读一个图书馆的比喻)
  - [设计目标与 FIX-UNFIX 接口](#设计目标与-fix-unfix-接口)
  - [替换算法与 InnoDB 的选择](#替换算法与-innodb-的选择)
  - [本文范围、源码地图与阅读约定](#本文范围源码地图与阅读约定)
- [使用方式](#使用方式)
  - [1. 上层调用 buf_page_get_gen 获取 Page](#1-上层调用-buf_page_get_gen-获取-page)
  - [2. buf_page_get_gen 内部获取 Page 并标记 FIX 及加锁](#2-buf_page_get_gen-内部获取-page-并标记-fix-及加锁)
  - [3. MTR Commit 的时候释放 Lock](#3-mtr-commit-的时候释放-lock)
- [组织结构](#组织结构)
  - [多个 Buffer Pool Instance](#多个-buffer-pool-instance)
  - [Block、Page 和 Chunk](#blockpage-和-chunk)
  - [Hash Map、LRU List、Free List、Flush List](#hash-maplru-listfree-listflush-list)
  - [初始化流程与在线 Resize](#初始化流程与在线-resize)
- [获取 Page](#获取-page)
  - [命中路径](#命中路径)
  - [获取 Free Block](#获取-free-block)
  - [填充新的 Page 内容](#填充新的-page-内容)
  - [读 IO 完成：buf_page_io_complete](#读-io-完成buf_page_io_complete)
  - [预读](#预读)
- [LRU 实现](#lru-实现)
  - [为什么需要 Midpoint Insertion](#为什么需要-midpoint-insertion)
  - [参数与常量](#参数与常量)
  - [插入与 LRU_old 的维护](#插入与-lru_old-的维护)
  - [何时把 Page 移到 Header（make young）](#何时把-page-移到-headermake-young)
  - [数值示例](#数值示例)
  - [淘汰一个 Page：buf_LRU_free_page](#淘汰一个-pagebuf_lru_free_page)
- [Flush](#flush)
  - [脏页的产生](#脏页的产生)
  - [刷脏时机](#刷脏时机)
  - [Batch Flush](#batch-flush)
  - [Flush List 顺序与 Checkpoint](#flush-list-顺序与-checkpoint)
- [并发控制](#并发控制)
  - [Hash Map Lock](#hash-map-lock)
  - [List Mutex](#list-mutex)
  - [Block Mutex](#block-mutex)
  - [Page Frame Lock](#page-frame-lock)
  - [死锁避免：Latch Order](#死锁避免latch-order)
  - [示例场景](#示例场景)
- [总结](#总结)
  - [原文要点回顾](#原文要点回顾)
  - [源码视角的补充](#源码视角的补充)
  - [关键参数速查（本仓库 trunk）](#关键参数速查本仓库-trunk)
  - [源码阅读路线](#源码阅读路线)
- [附录 A 版本差异速查](#附录-a-版本差异速查)
- [附录 B 源码索引](#附录-b-源码索引)
- [参考](#参考)

---

## 背景

> **这一章用大白话讲**：磁盘慢、内存快，Buffer Pool 就是数据库在内存里开的一间“阅览室”：常用的 Page 摆在手边随用随取，少见或改完的 Page 再回写磁盘，核心目标就是**尽量少跑腿（少 IO）**。
>
> **打个比方**：磁盘是书库，Page 是一页书，Buffer Pool 是阅览室书架；后面的 FIX/UNFIX 就是“借书登记”。带着这个画面往下读，很多名字就不吓人了。

传统数据库的数据完整保存在磁盘上，而计算只能发生在内存中，因此需要有良好的机制来**协调内存与磁盘的数据交互，这就是 Buffer Pool 存在的意义**。Buffer Pool 按固定长度的 Page 管理内存，从而方便地以 Page 为单位与磁盘换入换出。内存与磁盘的访问性能差距巨大，**如何最小化磁盘 IO 就成了 Buffer Pool 的设计核心目标**。

### 人话导读：一个图书馆的比喻

先别急着记函数名，想象你在图书馆看书：

- **磁盘 = 书库**：书都放在遥远的书库里，去一趟很慢（磁盘 IO）。
- **Page = 一页书**：数据库读写的最小单位，大小固定（默认 16KB）。
- **Buffer Pool = 阅览室**：从书库取来的书页都摊在阅览室书架上，读写都在这里完成，尽量少跑书库。
- **buf_block_t = 一个书架卡槽**：卡槽正面的卡片（`buf_page_t`）写着“这页是谁、最近用过没、正在修/被借、脏没脏”；卡槽里放着真正的书页（`frame`）。
- **page_hash = 书目检索卡**：报出 `(space_id, page_no)` 就能立刻查到在哪一格。
- **LRU List = 热门书架**：越靠前越热门；靠边（Old 区）先“试读”，没人再翻就淘汰。
- **Free List = 空卡槽**：还没摆书的格子。
- **Flush List = 待修补清单**：被涂改过的页（脏页）登记在这里，按“最早被改的时间”排队等着送回书库。
- **FIX / UNFIX = 借书登记 / 还书**：借出期间挂上“借出中”的牌子，别人不能把这页撤走；还书时摘牌。
- **MTR = 一次借一摞书的读者**：借几页、改完、还要保证这一摞密不可分；离开时拿小票（`m_memo`）一次性还书。
- **Latch / Lock = 门口的锁与红绿灯**：同一时刻只让一个（或一组）人改书页；规定好拿锁顺序（Latch Order）就不会互相堵死。
- **Page Cleaner = 图书管理员**：定时巡视，按“书架有多挤”和“待修补清单有多急”决定这一轮修多少页。

#### 把整篇压缩成 5 句话

1. **取页**：`buf_page_get_gen()` 先查 Hash，命中就挂借阅牌、加页锁；未命中就找空槽把页读进来。
2. **还页**：一切借阅和页锁都登记在 MTR 的 `m_memo` 里；`mtr_commit()` 先把脏页登记进 Flush List，再统一放锁、unfix。
3. **组织结构**：多个实例 → 多个 Chunk → 成排 `buf_block_t`；Hash 找页、LRU 定淘汰、Free 管空位、Flush 管脏页。
4. **淘汰**：两段式 LRU，新页先进 Old 区（约 3/8，默认 1000ms 考核期），淘汰从尾部开始；脏页不能直接扔，得先刷盘。
5. **刷脏**：Single / Sync / Batch 三种模式；Batch 由 coordinator 算量、worker 按实例刷；写页前先保证 Redo 落盘（WAL），IO 完成后清脏并按需回收。

#### 全书一张图（简化版）

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "14px"}, "flowchart": {"curve": "basis", "nodeSpacing": 34, "rankSpacing": 48}}}%%
flowchart LR
    MTR(["MTR（读者）<br/>buf_page_get_gen = 借书<br/>mtr_commit = 还书"])
    subgraph ROOM["Buffer Pool（阅览室）"]
        direction TB
        H["page_hash<br/>书目检索卡"]
        BLK["buf_block_t<br/>状态卡 buf_page_t + 锁 + frame 书页"]
        LRU["LRU List<br/>热门书架：New 区 / LRU_old / Old 区"]
        FREE["Free List<br/>空卡槽"]
        FL["Flush List<br/>待写回的脏页"]
    end
    DISK[("磁盘 / 数据文件<br/>书库")]
    MTR -->|"FIX：按 page_id 借页"| H
    H -->|"命中"| BLK
    FREE -->|"空闲块"| BLK
    LRU --- BLK
    FL --- BLK
    BLK -->|"未命中：读入整页"| DISK
    BLK -->|"脏页写回（先写 Redo）"| DISK
    BLK -.->|"用完 UNFIX，按热度排队"| LRU
    classDef cEntry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cStore fill:#ECEFF1,stroke:#455A64,stroke-width:1.5px,color:#263238;
    classDef cHot fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20;
    classDef cCold fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100;
    classDef cDirty fill:#FCE4EC,stroke:#AD1457,stroke-width:1.5px,color:#880E4F;
    class MTR,H cEntry;
    class DISK cStore;
    class BLK cEntry;
    class LRU cHot;
    class FREE cCold;
    class FL cDirty;
    style ROOM fill:#FAFAFF,stroke:#7986CB,stroke-width:1.5px,stroke-dasharray: 5 3,color:#283593
```

#### 七章一句话速览

| 章节 | 用大白话说 | 先记住的关键词 |
| --- | --- | --- |
| [使用方式](#使用方式) | 想用内存里的页就调 `buf_page_get_gen()` 借，MTR 提交时统一还 | FIX / UNFIX、`mtr_memo`、`memo_slot_release` |
| [组织结构](#组织结构) | 大池子拆成实例，实例由 Chunk 组成，Chunk 里是卡槽 + 书页，再配 Hash 和三条链表 | `buf_pool_t`、Chunk、`page_hash`、LRU / Free / Flush |
| [获取 Page](#获取-page) | 先查 Hash：命中直接借；未命中就找空位、读盘、等读完再借 | 命中路径、`buf_LRU_get_free_block`、`buf_page_init_for_read`、预读 |
| [LRU 实现](#lru-实现) | 新页先放冷宫考察；够老/够冷才处理；淘汰只从最冷的队尾下手 | Old 区约 3/8、`old_blocks_time`、`buf_page_peek_if_young`、`buf_LRU_free_page` |
| [Flush](#flush) | MTR 提交时把脏页记到待修补清单；管理员按“有多脏、Redo 多急”定时刷 | 三种 Flush、`Adaptive_flush`、WAL、`buf_page_io_complete` |
| [并发控制](#并发控制) | 四层锁由外到内，所有线程按同一顺序拿锁，就不会死锁 | Hash 分区锁、List / Block / Frame 锁、Latch Order |
| [总结](#总结) | 速查表 + 源码阅读路线 | 关键参数默认值、一条主链 + 三条支链 |

### 设计目标与 FIX-UNFIX 接口

> **一句话看懂**：Buffer Pool 对外只提供两个动作：**FIX（借出，保证使用期间不被换走）**和 **UNFIX（归还）**；中间怎么换页、怎么刷盘，调用者不用操心。

原文先交代了两个背景要点：

1. **Redo + Undo 让 Buffer Pool 可以专注做 Cache。** 主流数据库通过 REDO LOG + UNDO LOG（而不是限制刷脏顺序）保证 ACID，因此刷脏时机与事务提交解耦，Buffer Pool 可以更自由地实现替换算法、预读与批量刷脏策略。Redo 细节见 [REDO 文档](/posts/mysql/innodb-redo-log/)，Undo 细节见 [Undo 文档](/posts/mysql/innodb-undo-log/)。
2. **对外提供 FIX-UNFIX 接口**[^1]。因为对 Buffer Pool 来说，上层对一个 Page 的使用时长是未知的，在使用期间必须保证该 Page 被正确维护在 Buffer Pool 中：
   - 上层调用者先通过索引获得要访问的 Page Number（InnoDB 中即 `page_id_t(space_id, page_no)`，[buf0types.h:191-281](storage/innobase/include/buf0types.h#L191-L281)）；
   - 用 Page Number 调 **FIX** 接口（InnoDB 中即 `buf_page_get_gen()`，[buf0buf.h:440-444](storage/innobase/include/buf0buf.h#L440-L444)），获得 Page 并访问或修改它；被 FIX 的 Page 不会被换出；
   - 调用者通过 **UNFIX** 释放 Page 的固定状态与 Latch。
   - 不同事务、不同线程并发调用 FIX-UNFIX 的序列称为 **Page Reference String（Page 访问序列）**，它本身与 Buffer Pool 实现无关，只取决于上层负载类型、并发度、索引实现与数据模型。

在 InnoDB 中，Buffer Pool 的主要使用者是 **MTR（Mini-Transaction，System Transaction）**：一个逻辑事务可以在不同时刻发起并提交多个 System Transaction，每个 MTR 只涉及少数几个 Page（例如发生分裂/合并的父子节点、数据页与 Undo 页），通过 Redo + No Steal 保证多个 Page 修改的 Crash Safe，不同 MTR 之间用比 Lock 更轻量的 Latch 保护并发访问。`buf_page_get_gen()` 的最后一个 `mtr` 参数就是当前 Mini-Transaction：FIX 与 Latch 信息会记录在 `mtr` 的 memo 栈中，`mtr_commit()` 时统一释放（详见[使用方式](#使用方式)）。

### 替换算法与 InnoDB 的选择

> **一句话看懂**：内存装不下所有页时必须“踢人”，难点是踢谁。完美的 OPT 要预知未来，做不到；InnoDB 用**两段式 LRU**——新页先进“冷宫（Old 区）”考察，合格才进“热区（New 区）”，防止一次大扫表把热数据全冲掉。

内存容量通常远小于磁盘容量，当 Buffer Pool 满时必须选择把现有 Page 踢出。理想算法是每次替换未来访问序列中最远的那个 Page（**OPT**），但这需要预知未来，不可实现，只作为最优边界；**Random** 完全不利用历史信息，作为最劣边界。大多数负载中 Page 访问有热度差别，可用的历史指标有两个：

| 指标 | 含义 | 只考虑该指标的经典算法 | 缺陷 |
| --- | --- | --- | --- |
| **访问距离（Age）** | Page 访问序列上，某个 Page 上一次访问到现在的距离 | **FIFO**（只看进入顺序，不看之后是否被反复访问） | 热点 Page 会因进入早而被淘汰 |
| **引用次数（References）** | Page 历史上（或一段时间内）被访问的次数 | **LFU**（只看次数，不看最近是否还热） | 曾经很热但已不再访问的 Page 长期赖着不走 |
| 两者结合 | — | **LRU**（按最近一次访问时间排序）、**Clock**（用访问位近似 LRU） | — |

InnoDB 实现的是**带 Midpoint 插入的两段式 LRU**：新读入的 Page 先进入 Old 区，经过访问时间考核后才允许进入 New 区，从而避免一次大 Scan 把整个热区洗掉，详见 [LRU 实现](#lru-实现)。

### 本文范围、源码地图与阅读约定

> **一句话看懂**：这篇只讲 Buffer Pool 自己的核心机制（取页、换页、刷脏、加锁），不展开 Change Buffer、压缩页、Doublewrite 的细节；先扫一眼下面的源码地图，知道每个问题该去哪个文件找答案。

原文覆盖的四件事，对应本文的章节：

| 环节 | 关键问题 | 本文位置 |
| --- | --- | --- |
| 使用方式 | 上层怎么拿 Page？FIX/UNFIX 与 Latch 怎么登记与释放？ | [使用方式](#使用方式) |
| 组织结构 | 内存如何切分成 Block/Page/Chunk？Hash 与三条 List 各管什么？ | [组织结构](#组织结构) |
| 获取 Page | 命中/未命中分别走什么路径？Free Block 从哪来？怎么发起并完成读 IO？预读怎么做？ | [获取 Page](#获取-page) |
| 替换与刷脏 | Midpoint LRU 如何维护与淘汰？脏页如何产生、何时刷、page cleaner 如何计算与分发？ | [LRU 实现](#lru-实现)、[Flush](#flush) |
| 并发控制 | 四层锁各保护什么？Latch Order 方向与示例场景中的持锁矩阵？ | [并发控制](#并发控制) |

本仓库与本文主题相关的核心源码文件：

| 文件 | 主要内容 |
| --- | --- |
| [buf0types.h](storage/innobase/include/buf0types.h) | `buf_flush_t`、`buf_io_fix`、`page_id_t`、锁类型别名（`BPageMutex`/`BPageLock` 等） |
| [buf0buf.h](storage/innobase/include/buf0buf.h) / [buf0buf.ic](storage/innobase/include/buf0buf.ic) / [buf0buf.cc](storage/innobase/buf/buf0buf.cc) | 核心结构体（`buf_page_t`/`buf_block_t`/`buf_pool_t`）、FIX 接口、`Buf_fetch`、页初始化、IO 完成、实例/Chunk 初始化与 Resize、LRU 判龄内联函数 |
| [buf0lru.h](storage/innobase/include/buf0lru.h) / [buf0lru.cc](storage/innobase/buf/buf0lru.cc) | Free Block 获取、LRU 扫描淘汰、Midpoint 维护、单页释放 `buf_LRU_free_page` |
| [buf0rea.h](storage/innobase/include/buf0rea.h) / [buf0rea.cc](storage/innobase/buf/buf0rea.cc) | 同步/异步读 Page、随机预读、线性预读 |
| [buf0flu.h](storage/innobase/include/buf0flu.h) / [buf0flu.ic](storage/innobase/include/buf0flu.ic) / [buf0flu.cc](storage/innobase/buf/buf0flu.cc) | Flush List 维护、`buf_flush_note_modification`、批量/单页/同步刷脏、`Adaptive_flush`、page cleaner 线程、`Buf_flush_list_added_lsns` |
| [buf0dblwr.h](storage/innobase/include/buf0dblwr.h) | Doublewrite 接口（`dblwr::write`/`write_complete`/`force_flush`），刷脏路径上的调用点 |
| [mtr0mtr.h](storage/innobase/include/mtr0mtr.h) / [mtr0mtr.ic](storage/innobase/include/mtr0mtr.ic) / [mtr0mtr.cc](storage/innobase/mtr/mtr0mtr.cc) / [mtr0types.h](storage/innobase/include/mtr0types.h) | MTR memo 栈、`mtr_t::commit()`/`Command::execute()`、`memo_slot_release()` |
| [fil0innodb_pages_persistence.cc](storage/innobase/fil/fil0innodb_pages_persistence.cc) | MTR commit 到 Flush List 的桥接：`Pages_persistence::mtr_has_dirtied_pages()`、`page_became_dirty()` |
| [log0chkp.cc](storage/innobase/log/log0chkp.cc) | checkpointer 的 Sync Flush 请求：`get_sync_flush_lsn()`、`consider_sync_flush()`、`log_request_sync_flush()` |
| [sync0types.h](storage/innobase/include/sync0types.h) / [sync0debug.cc](storage/innobase/sync/sync0debug.cc) | `latch_level_t` 与 debug 版锁序校验 |
| [ha_innodb.cc](storage/innobase/handler/ha_innodb.cc) / [srv0srv.cc](storage/innobase/srv/srv0srv.cc) | Buffer Pool 相关系统变量、默认值与初始化推导 |

> **本章人话小结**
> - Buffer Pool 存在的意义：让慢磁盘和快内存之间的数据搬运尽量少、尽量高效。
> - 对外接口只有 FIX / UNFIX；主要使用者是 MTR（一次借几页，提交时统一归还）。
> - 替换算法要在“访问距离”和“访问次数”之间权衡，InnoDB 选了带 Midpoint 的两段式 LRU。

---

## 使用方式

> **这一章用大白话讲**：不管 B+Tree、Undo 还是行操作，想用内存里的一页，都得走同一条路：`buf_page_get_gen()` 把它借出来 → 读写 `block->frame` → `mtr_commit()` 统一归还。

原文先站在上层使用者的角度观察：在 InnoDB 中 **MTR 就是 Buffer Pool 的主要使用方式**。本节先看一次典型的获取调用，再看返回前对 Page 做的 FIX 与加 Latch，最后看 MTR 提交时如何统一释放。

### 1. 上层调用 buf_page_get_gen 获取 Page

> **一句话看懂**：这是上层唯一需要掌握的接口：给它 `(space_id, page_no)`、要加的 Latch 模式和当前 `mtr`，它就返回一个已经挂上“借阅牌（`buf_fix_count`）”和“页锁（`block->lock`）”的 `buf_block_t`。
>
> **参数怎么记**：`page_id` 找哪页；`rw_latch` 加什么锁；`mode` 决定找不到时怎么办（读盘 / 只查缓存 / 等别人读）；`mtr` 决定什么时候放锁。

上层获取一个 Page 的通用接口（[buf0buf.h:440-444](storage/innobase/include/buf0buf.h#L440-L444)）：

```cpp
// [buf0buf.h:440-444] 逐字：通用取页接口（即 FIX 接口）
buf_block_t *buf_page_get_gen(const page_id_t &page_id,
                              const page_size_t &page_size, ulint rw_latch,
                              buf_block_t *guess, Page_fetch mode,
                              ut::Location location, mtr_t *mtr,
                              bool dirty_with_no_latch = false);
```

常用封装 `buf_page_get()` 只是把 `guess=nullptr, mode=Page_fetch::NORMAL` 传给 `buf_page_get_gen()`（[buf0buf.h:449-454](storage/innobase/include/buf0buf.h#L449-L454)）；不加 Latch 只需 buffer fix 的封装是 `buf_page_get_with_no_latch()`（`rw_latch=RW_NO_LATCH, mode=NO_LATCH`）。

参数与返回值逐项说明：

| 参数/返回值 | 含义 |
| --- | --- |
| **`buf_block_t *`（返回）** | Page 在内存中的管理结构（Buffer Control Block）。**第一个成员就是 `buf_page_t page`**，因此 `page_hash` 中保存的 `buf_page_t*` 与 `buf_block_t*` 可直接互转；`block->frame` 指向真正存放页内容的、按 Page Size 对齐的内存（[buf0buf.h:1759-1785](storage/innobase/include/buf0buf.h#L1759-L1785)）。失败时（如 `IF_IN_POOL` 未命中）返回 `nullptr`。 |
| `page_id` | `(space_id, page_no)`，通常由上层 B+Tree 搜索得到（[buf0types.h:191-281](storage/innobase/include/buf0types.h#L191-L281)）。 |
| `page_size` | 页大小对象 `page_size_t`（含逻辑大小、物理大小与是否压缩）。 |
| `rw_latch` | 要加的 Page Frame Latch 模式：`RW_S_LATCH` / `RW_SX_LATCH` / `RW_X_LATCH` / `RW_NO_LATCH`，对应 `block->lock`（[buf0types.h:187](storage/innobase/include/buf0types.h#L187)）。 |
| `guess` | 乐观猜测的 Block 指针（例如 B+Tree 猜测路径上相邻的块），`lookup()` 会先验证它仍属于本实例且仍是同一 `page_id`，否则丢弃猜测重新查 Hash（[buf0buf.cc:3861-3877](storage/innobase/buf/buf0buf.cc#L3861-L3877)）。 |
| `mode` | 取页模式 `Page_fetch`，见下表。 |
| `location` | 调用点 `{file, line}`，用于 `mtr`/Latch 的调试与错误诊断。 |
| `mtr` | 当前 Mini-Transaction。FIX 与 Latch 会登记在 `mtr` 的 `m_memo` 栈中，提交时统一释放。 |
| `dirty_with_no_latch` | 无 Latch 固定时也把页标记为脏（临时表等场景使用）。 |

`Page_fetch` 枚举（[buf0buf.h:57-87](storage/innobase/include/buf0buf.h#L57-L87)）决定了在缓冲池找不到 Page 时的行为、以及是否参与 LRU 热端调整：

| 枚举值 | 含义 | 不在池中时 |
| --- | --- | --- |
| `NORMAL` | 常规取页 | 读盘 |
| `SCAN` | 大范围扫描取页，尽力避免污染缓冲池 | 读盘，但不做随机预读、不把页移到 LRU 热端 |
| `IF_IN_POOL` | 只在池中找（乐观） | 返回 `nullptr` |
| `PEEK_IF_IN_POOL` | 只在池中找，且不移动 LRU | 返回 `nullptr` |
| `NO_LATCH` | 只 buffer fix、不加 Page Latch（须谨慎） | 读盘 |
| `IF_IN_POOL_OR_WATCH` | 不在池中则设置 watch，等待别人读入 | 设置 watch，返回 watch block 或 `nullptr` |
| `POSSIBLY_FREED` | 允许页已因表空间被 drop/truncate 而失效（stale） | 读盘 |
| `POSSIBLY_FREED_NO_READ_AHEAD` | 同上，且不触发预读 | 读盘 |

真实调用点示例：`btr_cur_search_to_nth_level()` 沿 B+Tree 每下降一层就取一个 Page（[btr0cur.cc:1061-1064](storage/innobase/btr/btr0cur.cc#L1061-L1064)）：

```cpp
// [btr0cur.cc:1063-1064] 节选：B+Tree 搜索中的取页调用
block = buf_page_get_gen(page_id, page_size, rw_latch, nullptr, fetch,
                         {file, line}, mtr);
```

其中 `fetch` 来自游标的 `m_fetch_mode`（大扫描时可为 `Page_fetch::SCAN`），`rw_latch` 由当前 B+Tree 操作类型（只读/修改/结构修改）决定；每个下降时取得的 block 都挂在同一个 `mtr` 上，路径搜索结束提交 mtr 时一并放锁。

### 2. buf_page_get_gen 内部获取 Page 并标记 FIX 及加锁

> **一句话看懂**：内部先查 Hash：**在内存里就直接 FIX 返回；不在就找空位把页读进来再返回**。返回前固定做三件事：`buf_fix_count++`（挂借阅牌）、按请求加 `block->lock`（加页锁）、把这次借阅记到 MTR 的小票 `m_memo` 上。
>
> **三个名字的角色**：`page_hash` 是书目检索卡，`buf_fix_count` 是“借出中”的牌子，`block->lock` 是“正在读/写”的牌子。

trunk 中 `buf_page_get_gen()` 本体是一个**分派器**（[buf0buf.cc:4473-4538](storage/innobase/buf/buf0buf.cc#L4473-L4538)）：普通页的 `Page_fetch::NORMAL` 且非系统临时表空间走 `Buf_fetch_normal`，其余模式（只在池中找、watch、临时表、特殊模式）走 `Buf_fetch_other`；两者都继承模板 `Buf_fetch<T>` 并调用 `single_page()`（[buf0buf.cc:3639-3722](storage/innobase/buf/buf0buf.cc#L3639-L3722)、[buf0buf.cc:3737-3773](storage/innobase/buf/buf0buf.cc#L3737-L3773)、[buf0buf.cc:3788-3847](storage/innobase/buf/buf0buf.cc#L3788-L3847)）：

```cpp
// [buf0buf.cc:4512-4537] 节选（有省略）：按 mode 与临时表空间分派
  if (mode == Page_fetch::NORMAL && !fsp_is_system_temporary(page_id.space())) {
    Buf_fetch_normal fetch(page_id, page_size);
    // 填充 m_rw_latch / m_guess / m_mode / m_file / m_line / m_mtr /
    //      m_dirty_with_no_latch
    return (fetch.single_page());
  } else {
    Buf_fetch_other fetch(page_id, page_size);
    // 同上填充字段
    return (fetch.single_page());
  }
```

`Buf_fetch<T>::single_page()` 是整个取页流程的骨架（[buf0buf.cc:4323-4471](storage/innobase/buf/buf0buf.cc#L4323-L4471)），按执行顺序拆成如下步骤：

**（1）查找或读入（循环直到拿到 `BUF_BLOCK_FILE_PAGE` 或确定失败）**

- 先 `get(block)`：
  - `Buf_fetch_normal::get()`（[buf0buf.cc:3737-3773](storage/innobase/buf/buf0buf.cc#L3737-L3773)）：`lookup()` 在 `page_hash` 中查找；命中时检查 `block->page.was_stale()`，若是 stale 页则 `buf_page_free_stale()` 释放后重试；否则 **`buf_block_fix()`** 增加 `buf_fix_count`，放掉 Hash 分区 S 锁；未命中则 `read_page()` 发起读入并重试循环；
  - `Buf_fetch_other::get()`（[buf0buf.cc:3788-3847](storage/innobase/buf/buf0buf.cc#L3788-L3847)）：命中时对系统临时表空间走 `temp_space_page_handler()`（用 block mutex 保护 `buf_block_fix`，临时表不使用 `block->lock` 做 flush 同步，见 [buf0buf.cc:4223-4234](storage/innobase/buf/buf0buf.cc#L4223-L4234)），其他表空间直接 `buf_block_fix()`；未命中时若模式为 `IF_IN_POOL_OR_WATCH` 则尝试 `is_on_watch()` 设置/复用 watch；乐观模式返回 `DB_NOT_FOUND`（对外 `nullptr`）；否则同样 `read_page()`。
- `lookup()`（[buf0buf.cc:3850-3899](storage/innobase/buf/buf0buf.cc#L3850-L3899)）：
  - `m_hash_lock = buf_page_hash_lock_get(m_buf_pool, m_page_id)`，先加 **S 锁**；
  - `buf_page_hash_lock_s_confirm()` 确认 Hash 表未因并发 Resize 换锁；
  - 若 `m_guess` 非空，先用 `buf_is_block_in_instance()`、`page_id` 相等、状态为 `BUF_BLOCK_FILE_PAGE` 验证，否则置空猜测；
  - `buf_page_hash_get_low()` 做链表搜索（`HASH_SEARCH`，[buf0buf.ic:849-874](storage/innobase/include/buf0buf.ic#L849-L874)）；
  - 未找到（或仅是 watch 哨兵）则释放 S 锁并返回 `nullptr`；找到则返回 block，**Hash S 锁由调用者继续持有**，直到 fix 后才释放。
- `Buf_fetch_normal::get()` 的核心循环如下（[buf0buf.cc:3737-3773](storage/innobase/buf/buf0buf.cc#L3737-L3773)）：

```cpp
// [buf0buf.cc:3737-3773] 节选（有省略）：NORMAL 模式的“查 Hash 或读盘”循环
dberr_t Buf_fetch_normal::get(buf_block_t *&block) noexcept {
  for (;;) {
    block = lookup();
    if (block != nullptr) {
      if (block->page.was_stale()) {
        if (!buf_page_free_stale(m_buf_pool, &block->page, m_hash_lock)) {
          std::this_thread::sleep_for(std::chrono::microseconds(100));
        }
        continue;
      }
      buf_block_fix(block);            // 增加 buf_fix_count，防止换出
      rw_lock_s_unlock(m_hash_lock);   // 现在可以释放 page_hash S 锁
      break;
    }
    read_page();                       // 不在内存：发起读 IO，下一轮循环再查
  }
  return DB_SUCCESS;
}
```

**（2）检查状态（`check_state()`，[buf0buf.cc:4093-4138](storage/innobase/buf/buf0buf.cc#L4093-L4138)）**

- `BUF_BLOCK_FILE_PAGE`：普通文件页，成功返回；若是系统临时表且 `was_io_fixed()`（正在被刷盘），则 unfix、`WAIT_FOR_WRITE` 后返回 `DB_FAIL` 重试（临时页没有 `block->lock` 参与 flush 同步）；
- `BUF_BLOCK_ZIP_PAGE` / `BUF_BLOCK_ZIP_DIRTY`：只有压缩页描述符，走 `zip_page_handler()`（[buf0buf.cc:3934-4090](storage/innobase/buf/buf0buf.cc#L3934-L4090)）按需分配 Block、搬移描述符并解压（压缩页细节本文从略）；
- 其他状态理论上不会出现在 Hash 中，`ut_error`。

**（3）乐观模式与重试**

- 若 `is_optimistic()`（`IF_IN_POOL` / `PEEK_IF_IN_POOL`）且看到 `io_fix == BUF_IO_READ`，说明页正在读入，乐观取页**不等待**：`buf_block_unfix()` 后直接返回 `nullptr`（[buf0buf.cc:4334-4352](storage/innobase/buf/buf0buf.cc#L4334-L4352)）；
- `check_state()` 返回 `DB_FAIL` 则回到外层 `for(;;)` 重试。

**（4）记录首次访问时间**

```cpp
// [buf0buf.cc:4412-4422] 节选：首次访问时间只在为空时写入
  const auto access_time = buf_page_is_accessed(&block->page);
  if (access_time == std::chrono::steady_clock::time_point{}) {
    buf_page_mutex_enter(block);
    buf_page_set_accessed(&block->page);
    buf_page_mutex_exit(block);
  }
```

`access_time` 类型是 `std::chrono::steady_clock::time_point`，受 block mutex 保护（[buf0buf.ic:562-581](storage/innobase/include/buf0buf.ic#L562-L581)）；后续“Old 区页需要停留 `innodb_old_blocks_time` 才准升 young”就是拿它与当前时间比较（见 [LRU 实现](#lru-实现)）。

**（5）可能移到 LRU 热端**

若 `mode` 不是 `PEEK_IF_IN_POOL` 也不是 `SCAN`，调用 `buf_page_make_young_if_needed(&block->page)`（[buf0buf.cc:4424-4428](storage/innobase/buf/buf0buf.cc#L4424-L4428)，函数体见 [buf0buf.cc:3208-3216](storage/innobase/buf/buf0buf.cc#L3208-L3216)）：

```cpp
// [buf0buf.cc:3208-3216] 逐字
static void buf_page_make_young_if_needed(buf_page_t *bpage) {
  ut_ad(!mutex_own(&buf_pool_from_bpage(bpage)->LRU_list_mutex));
  ut_ad(bpage->buf_fix_count > 0);
  ut_a(buf_page_in_file(bpage));

  if (buf_page_peek_if_too_old(bpage)) {
    buf_page_make_young(bpage);
  }
}
```

这里只做“是否值得移动”的启发式判断，判定公式与阈值见 [LRU 实现](#lru-实现)。

**（6）等待进行中的读 IO 完成（`buf_wait_for_read()`，[buf0buf.cc:3618-3633](storage/innobase/buf/buf0buf.cc#L3618-L3633)）**

```cpp
// [buf0buf.cc:3618-3633] 节选（省略注释）：等待读 IO 完成
static void buf_wait_for_read(buf_block_t *block) {
  while (block->page.was_io_fix_read()) {
    /* 读 IO 期间 block->lock 上带着 pass-type X 锁；
       拿到并释放一次 S 锁即等待读完成。 */
    rw_lock_s_lock(&block->lock, UT_LOCATION_HERE);
    rw_lock_s_unlock(&block->lock);
  }
}
```

因为本线程已经 buffer-fix 了该页，`io_fix` 只可能从 `BUF_IO_READ` 迁走、不会再次变成 `BUF_IO_READ`，因此无锁读 `was_io_fix_read()` 是安全的；具体等待靠读 IO 发起时设置在 `block->lock` 上的 pass-type X 锁（见[填充新的 Page 内容](#填充新的-page-内容)）。

**（7）标记无 Latch 脏页（仅 `dirty_with_no_latch` 为真时）**

`block->made_dirty_with_no_latch = m_dirty_with_no_latch;`（[buf0buf.cc:4447-4449](storage/innobase/buf/buf0buf.cc#L4447-L4449)），供 MTR 提交时把它当成被修改过的页登记进 Flush List（见 [MTR Commit](#3-mtr-commit-的时候释放-lock) 与[脏页的产生](#脏页的产生)）。

**（8）加 Page Latch 并推入 mtr memo：`mtr_add_page()`（[buf0buf.cc:4177-4208](storage/innobase/buf/buf0buf.cc#L4177-L4208)）**

```cpp
// [buf0buf.cc:4182-4207] 节选（有省略）：按 rw_latch 加 block->lock 并登记 memo
  switch (m_rw_latch) {
    case RW_NO_LATCH:
      fix_type = MTR_MEMO_BUF_FIX;
      break;
    case RW_S_LATCH:
      rw_lock_s_lock_gen(&block->lock, 0, loc);
      fix_type = MTR_MEMO_PAGE_S_FIX;
      break;
    case RW_SX_LATCH:
      rw_lock_sx_lock_gen(&block->lock, 0, loc);
      fix_type = MTR_MEMO_PAGE_SX_FIX;
      break;
    default:
      ut_ad(m_rw_latch == RW_X_LATCH);
      rw_lock_x_lock_gen(&block->lock, 0, loc);
      fix_type = MTR_MEMO_PAGE_X_FIX;
      break;
  }
  mtr_memo_push(m_mtr, block, fix_type);
```

`mtr_memo_push(m, o, t)` 是宏（[mtr0mtr.h:120](storage/innobase/include/mtr0mtr.h#L120)），调用 `mtr_t::memo_push()` 把一个 `mtr_memo_slot_t{object, type}` 压入 `m_impl.m_memo`（[mtr0mtr.ic:38-52](storage/innobase/include/mtr0mtr.ic#L38-L52)、[mtr0mtr.h:152-167](storage/innobase/include/mtr0mtr.h#L152-L167)）。`fix_type` 取值见 `mtr_memo_type_t`（[mtr0types.h:287-306](storage/innobase/include/mtr0types.h#L287-L306)）：`MTR_MEMO_PAGE_S_FIX` / `SX_FIX` / `X_FIX` / `BUF_FIX`，前三者的枚举值恰等于 `RW_S_LATCH` / `RW_X_LATCH` / `RW_SX_LATCH`（以及 `BUF_FIX = RW_NO_LATCH`），因此 `memo_slot_release()` 可以直接把 slot 类型透传给 `buf_page_release_latch()`。

**（9）FIX 计数与 memo 之外的补充动作**

- **`buf_block_fix()` 只是对 `buf_fix_count` 的原子自增**（[buf0buf.ic:758-762](storage/innobase/include/buf0buf.ic#L758-L762)）：

```cpp
// [buf0buf.ic:758-762] 逐字
static inline ulint buf_block_fix(buf_page_t *bpage) {
  auto count = bpage->buf_fix_count.fetch_add(1) + 1;
  ut_ad(count > 0);
  return (count);   // 返回自增后的值
}
```

- 对应的 UNFIX 是原子自减（[buf0buf.ic:789-795](storage/innobase/include/buf0buf.ic#L789-L795)）：

```cpp
// [buf0buf.ic:789-795] 逐字
static inline ulint buf_block_unfix(buf_page_t *bpage) {
  ut_ad(!mutex_own(buf_page_get_mutex(bpage)));
  const auto count = bpage->buf_fix_count.fetch_sub(1) - 1;
  static_assert(std::is_unsigned<decltype(count)>::value, "Must be unsigned");
  ut_ad(count != std::numeric_limits<decltype(count)>::max());
  return (count);
}
```

- 若最初 `access_time` 为空且模式不是 `PEEK_IF_IN_POOL` / `POSSIBLY_FREED_NO_READ_AHEAD`，最后再尝试**线性预读** `buf_read_ahead_linear()`（[buf0buf.cc:4453-4459](storage/innobase/buf/buf0buf.cc#L4453-L4459)，详见[预读](#预读)）。

此时调用者拿到的 `block` 同时满足：**`buf_fix_count > 0`**（在它 UNFIX 前不会被 LRU 淘汰）且**持有 `rw_latch` 指定模式的 `block->lock`**（并已登记到 mtr）。

### 3. MTR Commit 的时候释放 Lock

> **一句话看懂**：MTR 提交时**先用小票把脏页和 Redo 记好，再统一放锁、减 `buf_fix_count`**；对每个页是“先放 Page Latch，再 unfix”。
>
> **容易忽略的点**：不是“用完马上还”，而是“攒到 MTR 提交一起还”——这正是 MTR 能把多页修改做成一个原子单位的关键。

MTR 结构中的 `m_memo` 保存了本次事务固定/加锁的全部对象：每个槽位是 `{void *object, ulint type}`（[mtr0mtr.h:152-167](storage/innobase/include/mtr0mtr.h#L152-L167)）。MTR 提交时统一释放，具体调用链：

**（1）`mtr_t::commit()`（[mtr0mtr.cc:577-601](storage/innobase/mtr/mtr0mtr.cc#L577-L601)）**

```cpp
// [mtr0mtr.cc:577-601] 节选：commit 的两条分支
void mtr_t::commit() {
  ...
  Command cmd(this);
  if (has_any_log_record() ||
      (has_modifications() && m_impl.m_log_mode == MTR_LOG_NO_REDO)) {
    // 有 redo（或 no-redo 但改过页）：先写日志/登记脏页，再释放
    cmd.execute();
  } else {
    // 没有日志也没有修改：直接释放 latch / 资源
    cmd.release_all();
    cmd.release_resources();
  }
  ...
}
```

**（2）`mtr_t::Command::execute()`（[mtr0mtr.cc:781-800](storage/innobase/mtr/mtr0mtr.cc#L781-L800)）**

```cpp
// [mtr0mtr.cc:781-800] 逐字
void mtr_t::Command::execute() {
  ut_ad(m_impl->m_log_mode != MTR_LOG_NONE);

  const auto handle = prepare_write() ? write() : Log_handle{};
  auto iterate_over_dirty_pages =
      [&](ut::Function_reference<void(buf_block_t *)> dirty_page_visitor) {
        Process_dirty_blocks process_dirty_only(dirty_page_visitor);
        m_impl->m_memo.for_each_block_in_reverse(
            Iterate<Process_dirty_blocks>{process_dirty_only});
      };
  pages_persistence->mtr_has_dirtied_pages(handle.start_lsn, handle.end_lsn,
                                           m_impl->m_flush_observer,
                                           &iterate_over_dirty_pages);
  m_impl->m_mtr->m_commit_lsn = handle.end_lsn;

  release_all();
  release_resources();
}
```

执行顺序很关键：**先把本 MTR 的 Redo 写入日志系统（`write()` → `ib::redo::handler->write_mtr()`，[mtr0mtr.cc:715-764](storage/innobase/mtr/mtr0mtr.cc#L715-L764)），遍历 memo 中的脏页登记进 Flush List（`mtr_has_dirtied_pages()`，[fil0innodb_pages_persistence.cc:91-116](storage/innobase/fil/fil0innodb_pages_persistence.cc#L91-L116)），最后才 `release_all()` 释放所有 Page Latch 与 fix**。遍历时用的是 `Process_dirty_blocks`：memo 中类型为 `MTR_MEMO_PAGE_X_FIX` / `MTR_MEMO_PAGE_SX_FIX` 的页视为被修改；类型为 `MTR_MEMO_BUF_FIX` 但带 `made_dirty_with_no_latch` 的页也视为被修改并清掉该标记（[mtr0mtr.cc:331-357](storage/innobase/mtr/mtr0mtr.cc#L331-L357)）。

**（3）`release_all()`（[mtr0mtr.cc:769-777](storage/innobase/mtr/mtr0mtr.cc#L769-L777)）→ `memo_slot_release()`（[mtr0mtr.cc:245-284](storage/innobase/mtr/mtr0mtr.cc#L245-L284)）**

```cpp
// [mtr0mtr.cc:245-263] 节选（省略 #ifndef 与其余分支）：Page 槽位的释放
static void memo_slot_release(mtr_memo_slot_t *slot) {
  switch (slot->type) {
    case MTR_MEMO_BUF_FIX:
    case MTR_MEMO_PAGE_S_FIX:
    case MTR_MEMO_PAGE_SX_FIX:
    case MTR_MEMO_PAGE_X_FIX:
      block = reinterpret_cast<buf_block_t *>(slot->object);

      buf_page_release_latch(block, slot->type);
      /* buf_page_release_latch(block,..) 是最后一次解引用 block，
         所以之后才能 unfix，不能更早。 */
      buf_block_unfix(block);
      break;
    ...
```

- `buf_page_release_latch()`（[buf0buf.ic:1055-1076](storage/innobase/include/buf0buf.ic#L1055-L1076)）根据 `rw_latch` 调 `rw_lock_s_unlock(&block->lock)` / `rw_lock_sx_unlock(&block->lock)` / `rw_lock_x_unlock(&block->lock)`；
- `buf_block_unfix()` 对 `buf_fix_count` 原子自减（见上）；
- 其余类型（`MTR_MEMO_S_LOCK` / `X_LOCK` / `SX_LOCK`）直接解锁对应的 `rw_lock_t`（[mtr0mtr.cc:265-275](storage/innobase/mtr/mtr0mtr.cc#L265-L275)）。

> **与原文的差异**：原文节选中的顺序是“先 `buf_block_unfix()` 再释放 Page Latch”；本仓库 trunk 的 `memo_slot_release()` 是**先 `buf_page_release_latch()` 后 `buf_block_unfix()`**（注释说明前者是对 block 的最后一次解引用，之后才能 unfix）。语义一致，顺序见[附录 A](#附录-a-版本差异速查)。

到这里，上层使用 Buffer Pool 的完整生命周期就清楚了：`buf_page_get_gen()` 取得 block（`buf_fix_count++`、加 `block->lock`、入 mtr memo）→ 使用/修改 `block->frame` → `mtr_commit()` 释放 Latch 与 fix。接下来从内部看这些 Page 是如何组织、查找、淘汰和刷盘的。

> **本章人话小结**
> - `buf_page_get_gen()` = 借书：给页挂上 `buf_fix_count` 借阅牌和 `block->lock` 页锁。
> - 内部由 `Buf_fetch_normal` / `Buf_fetch_other` 分派，共享 `single_page()` 骨架：查 Hash → 未命中读盘 → 检查状态 → 记录访问时间/调 LRU → 等 IO → 加业务 Latch 并把借阅记入 `m_memo`。
> - `mtr_commit()` = 还书：先写 Redo / 登记脏页，最后 `memo_slot_release()` 对每个页先放 Latch、再 unfix。

---

## 组织结构

> **这一章用大白话讲**：一个大 Buffer Pool 被拆成若干实例（各管各的锁），每个实例由多个 Chunk 组成；Chunk 里成排摆放 `buf_block_t`（书页卡槽）和 `frame`（真正的书页），再用 `page_hash` 和 LRU / Free / Flush 三条链表来管理。
>
> **一句话分工**：Hash 负责“找得到”，LRU 负责“谁该走”，Free 负责“哪里有空格”，Flush 负责“哪些要写回”。

为了减少并发访问冲突，InnoDB 把 Buffer Pool 划分为 `innodb_buffer_pool_instances` 个 **Buffer Pool Instance**；实例之间没有共享锁，每个 Page 固定属于其中一个实例，从结构上看每个实例都是对等的。本章先看实例划分，再以一个实例为例拆解 Chunk、Block、Page 以及 Hash/List 组织。

### 多个 Buffer Pool Instance

> **一句话看懂**：把大缓冲池切成多份，每份有自己的 Hash、链表和锁，互不打扰；一页按 `(space_id, page_no >> 6)` 固定落在某个实例里，所以同一页永远只在同一个实例排队。
>
> **为什么 `>> 6`**：忽略低 6 位，让同一段 64 页的预读区域尽量落在同一实例，避免顺序读在两个实例之间来回跳。

- 实例数量由只读系统变量 `innodb_buffer_pool_instances`（`srv_buf_pool_instances`）控制（[ha_innodb.cc:22611-22616](storage/innobase/handler/ha_innodb.cc#L22611-L22616)），上限 `MAX_BUFFER_POOLS = 64`（[buf0buf.h:105-108](storage/innobase/include/buf0buf.h#L105-L108)）。
- 未显式配置时在 `innodb_init_params()` 中自动计算（[ha_innodb.cc:4650-4669](storage/innobase/handler/ha_innodb.cc#L4650-L4669)）：

```cpp
// [ha_innodb.cc:4650-4669] 节选：Buffer Pool 实例数推导
  if (srv_buf_pool_size < BUF_POOL_SIZE_THRESHOLD) {  // 1 GiB
    ...
    srv_buf_pool_instances = 1;
  } else if (!innodb_buffer_pool_instances_is_set()) {
    const auto bp_hint_ull = srv_buf_pool_size / (srv_buf_pool_chunk_unit * 2);
    ulong bp_hint = ...;
    ulong cpu_hint = ulong{my_num_vcpus() / 4};
    srv_buf_pool_instances = std::clamp(std::min(bp_hint, cpu_hint), 1UL, 64UL);
  }
```

`BUF_POOL_SIZE_THRESHOLD = 1024 * 1024 * 1024`（1 GiB，[srv0start.h:68](storage/innobase/include/srv0start.h#L68)）：小于 1 GiB 的缓冲池固定为 1 个实例；否则按“每 2 个 Chunk 一个实例”和“每 4 个 vCPU 一个实例”取较小值，再夹到 `[1, 64]`。

- **Page 到实例的映射**由 `buf_pool_get()` 完成（[buf0buf.ic:823-832](storage/innobase/include/buf0buf.ic#L823-L832)）：

```cpp
// [buf0buf.ic:823-832] 逐字：按 (space, page_no >> 6) 的哈希选实例
static inline buf_pool_t *buf_pool_get(const page_id_t &page_id) {
  /* 2log of BUF_READ_AHEAD_AREA (64) */
  page_no_t ignored_page_no = page_id.page_no() >> 6;

  page_id_t id(page_id.space(), ignored_page_no);

  ulint i = id.hash() % srv_buf_pool_instances;

  return (&buf_pool_ptr[i]);
}
```

注意 `page_no` 先右移 6 位，即**忽略低 6 位（64 个 Page 的读预读区域）**，这样相邻的预读 Page 会落在同一个实例中，避免一个预读区域横跨多个实例的 Hash/LRU。`page_id_t::hash()`（[buf0types.h:231-234](storage/innobase/include/buf0types.h#L231-L234)）为：

```cpp
// [buf0types.h:231-234] 逐字
  uint64_t hash() const {
    constexpr uint64_t HASH_MASK = 1653893711;
    return (((uint64_t)m_space << 20) + m_space + m_page_no) ^ HASH_MASK;
  }
```

- 每个实例都是一个 `buf_pool_t`（[buf0buf.h:2288-2572](storage/innobase/include/buf0buf.h#L2288-L2572)），拥有独立的 `page_hash`、`LRU`、`free`、`flush_list`、Chunk 数组与全部互斥锁/条件变量。下文若未特别说明，都以**一个 Instance** 为例。

### Block、Page 和 Chunk

> **一句话看懂**：**Chunk 是大块内存，Block 是其中的“书架卡槽”（编号 + 状态 + 锁 + 指向页内容），Page 是槽里真正存的那 16KB 内容**；Chunk 里先放 `buf_block_t` 描述符数组，后面紧挨着按页对齐的 `frame` 数组。
>
> **三个名字别混**：`buf_block_t`（完整卡槽）→ 首成员 `buf_page_t`（页状态卡）→ `block->frame`（数据页本体）。

#### buf_block_t：Page 在内存中的载体

> **一句话看懂**：`buf_block_t` 是完整的书架卡槽：里面有 `buf_page_t` 状态卡、`block->lock` 页锁、`block->mutex` 小锁，以及指向 16KB 页内容的 `frame`。

`buf_block_t` 是 Block 的管理结构（[buf0buf.h:1759-2007](storage/innobase/include/buf0buf.h#L1759-L2007)），开头与核心字段如下（节选声明）：

```cpp
// [buf0buf.h:1759-1786] 节选（有省略）：buf_block_t 的头部与 frame
struct buf_block_t {
  /** page information; this must be the first field, so
  that buf_pool->page_hash can point to buf_page_t or buf_block_t */
  buf_page_t page;

  BPageLock lock;          // Page Frame 读写锁（rw_lock_t）

  byte *frame;             // 指向按 UNIV_PAGE_SIZE 对齐的页框内存
  UT_LIST_NODE_T(buf_block_t) unzip_LRU;  // 解压页 LRU 节点
  ...
};
```

主要字段与用途：

| 字段 | 类型/位置 | 说明 |
| --- | --- | --- |
| `page` | `buf_page_t`，首成员（[L1763-1765](storage/innobase/include/buf0buf.h#L1763-L1765)） | 必须放在第一位，使得 `page_hash` 中保存的指针既能当 `buf_page_t*` 也能强转为 `buf_block_t*`；只有 `state == BUF_BLOCK_FILE_PAGE` 时才有完整的 `buf_block_t`（见 `buf_page_get_block`，[buf0buf.ic:591-608](storage/innobase/include/buf0buf.ic#L591-L608)） |
| `lock` | `BPageLock`（即 `rw_lock_t`，[L1769](storage/innobase/include/buf0buf.h#L1769)） | **Page Frame Lock**，保护 `frame` 里的页内容；在 `buf_block_init()` 中 `rw_lock_create(..., LATCH_ID_BUF_BLOCK_LOCK)` 且 `is_block_lock = true`（[buf0buf.cc:852-866](storage/innobase/buf/buf0buf.cc#L852-L866)） |
| `frame` | `byte *`（[L1781](storage/innobase/include/buf0buf.h#L1781)） | 页内容地址，大小 `UNIV_PAGE_SIZE`（逻辑页大小）；通过 `block->frame` 访问完整 Page |
| `unzip_LRU` / `in_unzip_LRU_list` | 链表节点（[L1786-1792](storage/innobase/include/buf0buf.h#L1786-L1792)） | 同时有压缩数据和解压页框的块，挂在 `buf_pool->unzip_LRU` 上（压缩页相关，本文从略） |
| `ahi` | 结构体（[L1797-1874](storage/innobase/include/buf0buf.h#L1797-L1874)） | Adaptive Hash Index 相关：`recommended_prefix_info`、`prefix_info`、`index` |
| `n_hash_helps` | `std::atomic<uint32_t>`（[L1886](storage/innobase/include/buf0buf.h#L1886)） | AHI 帮助计数 |
| `made_dirty_with_no_latch` | `bool`（[L1890](storage/innobase/include/buf0buf.h#L1890)） | 无 Latch 固定时被标脏（临时表）；在 MTR commit 的 `Process_dirty_blocks` 里被消费（[mtr0mtr.cc:346-350](storage/innobase/mtr/mtr0mtr.cc#L346-L350)） |
| `debug_latch` | `rw_lock_t`（仅 `UNIV_DEBUG`，[L1898](storage/innobase/include/buf0buf.h#L1898)） | 调试用：每个 buffer-fix 该块的线程获取一次 S latch，用于 sync 调试 |
| `modify_clock` | `uint64_t`（[L1912](storage/innobase/include/buf0buf.h#L1912)） | 乐观游标定位：只要页上记录指针可能失效就自增；在 `buf_LRU_block_remove_hashed()` 中 `buf_block_modify_clock_inc()`（[buf0lru.cc:1322](storage/innobase/buf/buf0lru.cc#L1322)） |
| `mutex` | `BPageMutex`（[L1919](storage/innobase/include/buf0buf.h#L1919)） | **Block Mutex**：保护 `page` 中的状态位（`state`、`io_fix`、`buf_fix_count` 相关、`access_time` 等），注释明确“相对 buffer pool mutex 降低竞争” |

#### buf_page_t：Page 的元信息与状态

> **一句话看懂**：`buf_page_t` 是卡槽正面的状态卡：记着“我是谁（`id`）”“被借出几次（`buf_fix_count`）”“正在读还是写（`io_fix`）”“最近访问是什么时候（`access_time`）”“脏没脏（`oldest/newest_modification`）”“在不在 Old 区（`old`）”。

`buf_page_t`（[buf0buf.h:1159-1729](storage/innobase/include/buf0buf.h#L1159-L1729)）保存与页相关的全部控制信息（部分字段是 trunk 新增或形态变化的）：

| 字段 | 声明位置 | 含义与保护规则 |
| --- | --- | --- |
| `id` / `size` | [L1382-1385](storage/innobase/include/buf0buf.h#L1382-L1385) | `page_id_t` 与 `page_size_t` |
| `buf_fix_count` | `buf_fix_count_atomic_t`，[L1158](storage/innobase/include/buf0buf.h#L1158)、[L1388](storage/innobase/include/buf0buf.h#L1388) | 当前被 FIX（buffer-fix）的次数，原子计数；`> 0` 时不可换出/搬迁 |
| `io_fix` | `copyable_atomic_t<buf_io_fix>`，[L1394](storage/innobase/include/buf0buf.h#L1394) | 挂起 IO 类型：`BUF_IO_NONE/READ/WRITE/PIN`；状态迁移须持 `buf_page_get_mutex()`；另提供 `was_io_fix_read()` 等无锁启发式读（[L1569-1591](storage/innobase/include/buf0buf.h#L1569-L1591)） |
| `state` | `buf_page_state`，[L1594](storage/innobase/include/buf0buf.h#L1594) | Block 状态，见下表 |
| `flush_type` | `buf_flush_t`，[L1598](storage/innobase/include/buf0buf.h#L1598) | 正在刷盘时的刷脏类型 |
| `buf_pool_index` | `uint8_t`，[L1601](storage/innobase/include/buf0buf.h#L1601) | 所属实例下标（`buf_pool_from_bpage()` 用，[buf0buf.ic:115-122](storage/innobase/include/buf0buf.ic#L115-L122)） |
| `hash` | [L1609](storage/innobase/include/buf0buf.h#L1609) | 挂到 `page_hash`（或 `zip_hash`）的拉链指针 |
| `list` | `UT_LIST_NODE_T(buf_page_t)`，[L1632](storage/innobase/include/buf0buf.h#L1632) | 按状态复用为 `free`/`withdraw`/`flush_list`/`zip_clean` 之一的链表节点（映射见 [L1616-1630](storage/innobase/include/buf0buf.h#L1616-L1630)） |
| `newest_modification` / `oldest_modification` | [L1637-1641](storage/innobase/include/buf0buf.h#L1637-L1641) | 最近一次修改的 LSN（`end_lsn`）/ 自上次干净以来第一次修改的 LSN（`start_lsn`），通过 `get_newest_lsn()` / `get_oldest_lsn()` 等访问（[L1353-1378](storage/innobase/include/buf0buf.h#L1353-L1378)）；`oldest` 的写需同时持 block mutex 与 `flush_list_mutex` |
| `LRU` | [L1657](storage/innobase/include/buf0buf.h#L1657) | 挂到 `buf_pool->LRU`（或 `unzip_LRU`）的节点 |
| `zip` | `page_zip_des_t`，[L1662](storage/innobase/include/buf0buf.h#L1662) | 压缩页描述（本文从略） |
| `m_flush_observer` | [L1666](storage/innobase/include/buf0buf.h#L1666) | Flush Observer（批量建索引等场景跟踪刷盘） |
| `m_space` / `m_version` | [L1669-1679](storage/innobase/include/buf0buf.h#L1669-L1679) | 所属 `fil_space_t*` 引用与版本号（截断次数），用于 **stale page** 判定：`is_stale()` / `was_stale()`（[L1238-1269](storage/innobase/include/buf0buf.h#L1238-L1269)） |
| `freed_page_clock` | `uint32_t`，[L1674](storage/innobase/include/buf0buf.h#L1674) | 该块最近一次被放到 LRU 头部时的 `buf_pool->freed_page_clock`，用于 `buf_page_peek_if_young()` 启发式（可无锁读） |
| `access_time` | `steady_clock::time_point`，[L1683](storage/innobase/include/buf0buf.h#L1683) | 首次访问时间（受 block mutex 保护），见 `buf_page_set_accessed()`（[buf0buf.ic:570-581](storage/innobase/include/buf0buf.ic#L570-L581)） |
| `m_dblwr_id` | `uint16_t`，[L1688](storage/innobase/include/buf0buf.h#L1688) | 写 IO 时选择的 doublewrite 实例编号，供 IO 完成时使用 |
| `old` | `bool`，[L1692](storage/innobase/include/buf0buf.h#L1692) | 是否位于 LRU 的 Old 子链表（过了 midpoint） |
| debug 标志 | [L1694-1720](storage/innobase/include/buf0buf.h#L1694-L1720) | 仅 `UNIV_DEBUG`：`in_flush_list`、`in_free_list`、`in_LRU_list`、`in_page_hash`、`in_zip_hash`、`file_page_was_freed`，用于校验链表/哈希归属 |

`is_dirty()` 与 `set_clean()` 的判定完全依赖 `oldest_modification`（[L1353-1372](storage/innobase/include/buf0buf.h#L1353-L1372)）：

```cpp
// [buf0buf.h:1354-1372] 节选
lsn_t get_newest_lsn() const noexcept { return newest_modification; }
lsn_t get_oldest_lsn() const noexcept { return oldest_modification; }
bool is_dirty() const noexcept { return get_oldest_lsn() > 0; }
void set_newest_lsn(lsn_t lsn) noexcept { newest_modification = lsn; }
void set_oldest_lsn(lsn_t lsn) noexcept;
void set_clean() noexcept { set_oldest_lsn(0); }
```

`buf_page_state` 枚举（[buf0buf.h:130-153](storage/innobase/include/buf0buf.h#L130-L153)）与 Buffer Pool 中实际会长期存在的状态：

| 状态 | 含义 | `buf_page_in_file()` |
| --- | --- | --- |
| `BUF_BLOCK_POOL_WATCH` | watch 哨兵（`buf_pool->watch[]`），表示“有人正在等这页被读入” | 否（`ut_error`） |
| `BUF_BLOCK_ZIP_PAGE` | 干净压缩页（只有 `buf_page_t` 描述符，无解压 frame） | 是 |
| `BUF_BLOCK_ZIP_DIRTY` | 脏压缩页（在 `flush_list` 上） | 是 |
| `BUF_BLOCK_NOT_USED` | 空闲，在 `free`（或缩容时的 `withdraw`）链表上 | 否 |
| `BUF_BLOCK_READY_FOR_USE` | `buf_LRU_get_free_block()` 刚取出的空闲块 | 否 |
| `BUF_BLOCK_FILE_PAGE` | 普通文件页，对应完整 `buf_block_t` | 是 |
| `BUF_BLOCK_MEMORY` | 主存对象（非文件页），如内部临时结构 | 否 |
| `BUF_BLOCK_REMOVE_HASH` | 正在从 Hash 摘除的过渡状态 | 否 |

`buf_page_in_file()` 仅对 `ZIP_PAGE` / `ZIP_DIRTY` / `FILE_PAGE` 返回 true（[buf0buf.ic:346-365](storage/innobase/include/buf0buf.ic#L346-L365)）。`state` 与 `io_fix` 的修改需持 block mutex（`buf_page_get_mutex()` 对压缩页返回 `buf_pool->zip_mutex`，其他返回 `&block->mutex`，[buf0buf.ic:380-394](storage/innobase/include/buf0buf.ic#L380-L394)）。

#### Chunk：Buffer Pool 的内存分配单元

> **一句话看懂**：Chunk 是一次申请的大块内存（默认 128MB），里面先放 `buf_block_t` 数组，紧跟着按页对齐的 `frame` 数组；启动时先占虚拟地址，真正访问到才用物理内存。

Buffer Pool 的内存按 **Chunk** 分配，Chunk 大小由 `innodb_buffer_pool_chunk_size`（`srv_buf_pool_chunk_unit`）控制，默认 **128MB**（[ha_innodb.cc:22550-22558](storage/innobase/handler/ha_innodb.cc#L22550-L22558)），它也是在线扩缩容的粒度。每个 Chunk 的控制结构 `buf_chunk_t` 很简单（[buf0buf.ic:52-93](storage/innobase/include/buf0buf.ic#L52-L93)）：

```cpp
// [buf0buf.ic:53-60] 节选
struct buf_chunk_t {
  ulint size;          /*!< size of frames[] and blocks[] */
  unsigned char *mem;  /*!< pointer to the memory area which was allocated for the frames */
  buf_block_t *blocks; /*!< array of buffer control blocks */

  size_t mem_size() const { return ut::large_page_allocation_size(mem); }
  ...
};
```

`buf_chunk_init()`（[buf0buf.cc:1050-1138](storage/innobase/buf/buf0buf.cc#L1050-L1138)）的分配算法（节选）：

```cpp
// [buf0buf.cc:1062-1090] 节选（有省略）：请求空间 = 页框 + 按页对齐的控制块描述符
  /* Round down to a multiple of page size */
  mem_size = ut_2pow_round(mem_size, UNIV_PAGE_SIZE);
  /* Reserve space for the block descriptors. */
  mem_size += ut_2pow_round(
      (mem_size / UNIV_PAGE_SIZE) * (sizeof *block) + (UNIV_PAGE_SIZE - 1),
      UNIV_PAGE_SIZE);

  if (!buf_pool->allocate_chunk(mem_size, chunk)) {
    return (nullptr);
  }

  /* Allocate the block descriptors from the start of the memory block. */
  chunk->blocks = (buf_block_t *)chunk->mem;

  /* Align a pointer to the first frame. */
  frame = (byte *)ut_align(chunk->mem, UNIV_PAGE_SIZE);
  chunk->size = ut::large_page_allocation_size(
                    chunk->mem, ut::fallback_to_normal_page_t{}) /
                    UNIV_PAGE_SIZE -
                (frame != chunk->mem);
  /* 再从尾部让出与 blocks 数组重叠的页数，直到 frame >= blocks + size */
```

要点：

1. 向 `allocate_chunk()`（`ut::malloc_large_page_withkey`，[buf0buf.cc:940-972](storage/innobase/buf/buf0buf.cc#L940-L972)）申请的内存 = 页框所需空间（按页向上取整）+ 所有 `buf_block_t` 描述符空间（按页向上取整），可选按 `innodb_buffer_pool_in_core_file` 做 `MADV_DONTDUMP` 提示（`madvise_dont_dump()`）；
2. **描述符数组放在最前**：`chunk->blocks = (buf_block_t *)chunk->mem`；
3. 找到第一个按 `UNIV_PAGE_SIZE` 对齐的地址作为第一个 `frame`；开头可能有一小段不用的碎片；
4. 用分配总页数减去对齐碎片和与描述符数组重叠的页数，得到 `chunk->size`；
5. 对每个 block 调用 `buf_block_init(buf_pool, block, frame)`（[buf0buf.cc:804-869](storage/innobase/buf/buf0buf.cc#L804-L869)）：设置 `frame`、`buf_pool_index`、`state = BUF_BLOCK_NOT_USED`、`buf_fix_count=0`、`init_io_fix()`、清空 `m_space/m_version`、初始化 zip 描述符，创建 `block->mutex` 与 `block->lock`，并 `UT_LIST_ADD_LAST(buf_pool->free, &block->page)` 加入 **Free List**（[buf0buf.cc:1109-1122](storage/innobase/buf/buf0buf.cc#L1109-L1122)）。

因此：

- 每个 Block 的控制结构（几百字节，见 `buf_block_t` 全量定义）与 Page frame 一同存放在 Chunk 中，_show engine innodb status_ 看到的 Buffer Pool 实际占用会略大于 `innodb_buffer_pool_size`（多出控制块、对齐碎片等）；
- 启动时分配的是虚拟地址空间（大页/常规页分配），物理内存随 Page 被实际访问逐步上涨；
- 在 16KB 页、128MB Chunk 下，一个 Chunk 约 8192 个 Page（`128MB / 16KB`，再扣掉描述符与对齐碎片后略少）。

### Hash Map、LRU List、Free List、Flush List

> **一句话看懂**：`page_hash` 按 `(space, page_no)` 快速找页；LRU 管“冷热和淘汰顺序”；Free 管“还没用的空槽”；Flush 管“改脏了、等着写回磁盘的页”。
>
> **一条铁律**：每个 Block 在任一时刻要么在 **LRU** 上，要么在 **Free**（缩容时是 withdraw）上；脏页一定同时挂在 **Flush List** 和 LRU 上。

一个 `buf_pool_t` 中与 Page 查找、淘汰、刷脏直接相关的成员（[buf0buf.h:2288-2572](storage/innobase/include/buf0buf.h#L2288-L2572)）：

| 结构 | 字段（声明位置） | 作用 |
| --- | --- | --- |
| **Page Hash** | `hash_table_t *page_hash`（[L2357](storage/innobase/include/buf0buf.h#L2357)） | 从 `page_id` 哈希到 `buf_page_t* / buf_block_t*`，链式冲突；**所有在 Buffer Pool 中的文件页都能在这里找到** |
| 辅助 Hash | `zip_hash`（[L2361](storage/innobase/include/buf0buf.h#L2361)） | 压缩页 buddy 分配相关（本文从略） |
| **LRU List** | `UT_LIST_BASE_NODE_T(buf_page_t, LRU) LRU`、`buf_page_t *LRU_old`、`ulint LRU_old_len`、`unzip_LRU`（[L2467-2482](storage/innobase/include/buf0buf.h#L2467-L2482)） | 替换算法核心：热 Page 靠近 Header，冷 Page 向 Tail 移动直至淘汰；`LRU_old` 指向 New/Old 分界点 |
| LRU 辅助 | `LRUHp lru_hp`、`LRUItr lru_scan_itr`、`LRUItr single_scan_itr`（[L2454-2464](storage/innobase/include/buf0buf.h#L2454-L2464)） | 遍历 LRU 时的 hazard pointer / 迭代器（防止并发移除导致的遍历失效） |
| LRU 时钟 | `ulint freed_page_clock`（[L2420](storage/innobase/include/buf0buf.h#L2420)） | 每次从 LRU 移除一个块就自增（在 `buf_LRU_block_remove_hashed()` 中 `+= 1`，[buf0lru.cc:1315](storage/innobase/buf/buf0lru.cc#L1315)），用于判断一个块离 LRU 头部有多“远” |
| **Free List** | `UT_LIST_BASE_NODE_T(buf_page_t, list) free`（[L2444](storage/innobase/include/buf0buf.h#L2444)） | 尚未被使用的空闲 Block；正常状态下每个 Block **要么在 LRU List，要么在 Free List（或缩容中的 withdraw）** |
| 缩容暂存 | `withdraw`、`withdraw_target`（[L2449-2452](storage/innobase/include/buf0buf.h#L2449-L2452)） | 在线缩小 Buffer Pool 时暂存要回收的 Block |
| **Flush List** | `UT_LIST_BASE_NODE_T(buf_page_t, list) flush_list`（[L2401](storage/innobase/include/buf0buf.h#L2401)） | 所有脏页的列表，**大致**按 `oldest_modification` 升序（头新尾老）；脏页同时也一定在 LRU List 上 |
| Flush 辅助 | `flush_hp`、`oldest_hp`（[L2395-2398](storage/innobase/include/buf0buf.h#L2395-L2398)）、`flush_list_mutex`（[L2391](storage/innobase/include/buf0buf.h#L2391)） | 扫描 Flush List 时的 hazard pointer 与保护锁 |
| Flush 状态 | `flush_state_mutex`、`init_flush[]`、`n_flush[]`、`no_flush[]`（[L2312](storage/innobase/include/buf0buf.h#L2312)、[L2405-2413](storage/innobase/include/buf0buf.h#L2405-L2413)） | 每种刷脏类型是否正在初始化/进行中、等待事件 |
| 其它 | `n_pend_reads`、`n_pend_unzip`、`stat`/`old_stat`、`try_LRU_scan`、`track_page_lsn`、`max_lsn_io`、`watch`（[L2364-2436](storage/innobase/include/buf0buf.h#L2364-L2436)、[L2501](storage/innobase/include/buf0buf.h#L2501)） | 统计、读 IO 计数、LRU 扫描开关、Dirty Page Tracking、watch 哨兵等 |

Block 在链表上的归属由 `state` 决定（`buf_page_t::list` 的注释，[buf0buf.h:1616-1630](storage/innobase/include/buf0buf.h#L1616-L1630)）：

| `state` | `list` 节点所在链表 |
| --- | --- |
| `BUF_BLOCK_NOT_USED` | `buf_pool->free`，或缩容时的 `withdraw` |
| `BUF_BLOCK_FILE_PAGE` | 若为脏页则在 `flush_list` |
| `BUF_BLOCK_ZIP_DIRTY` | `flush_list` |
| `BUF_BLOCK_ZIP_PAGE` | `zip_clean`（压缩页调试/管理用） |

`page_hash` 在实例创建时绑定分区锁数组：`ib_create(2 * curr_size, LATCH_ID_HASH_TABLE_RW_LOCK, srv_n_page_hash_locks, MEM_HEAP_FOR_PAGE_HASH)`（[buf0buf.cc:1366-1368](storage/innobase/buf/buf0buf.cc#L1366-L1368)），其中 `srv_n_page_hash_locks` 会向上取 2 的幂且 `<= MAX_PAGE_HASH_LOCKS = 1024`（[buf0buf.cc:1359-1364](storage/innobase/buf/buf0buf.cc#L1359-L1364)、[buf0buf.h:114](storage/innobase/include/buf0buf.h#L114)）；默认 16（[srv0srv.cc:436](storage/innobase/srv/srv0srv.cc#L436)）。Hash 查找使用 `HASH_SEARCH`，`buf_page_hash_get_low()` 要求调用者已持有分区 S 或 X 锁（[buf0buf.ic:849-874](storage/innobase/include/buf0buf.ic#L849-L874)）。

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 30, "rankSpacing": 44}}}%%
flowchart LR
    subgraph INST["一个 Buffer Pool Instance（buf_pool_t）"]
        direction TB
        H["page_hash<br/>(space, page_no) → buf_page_t* / buf_block_t*"]
        subgraph LISTS["管理链表"]
            direction TB
            LRU["LRU List<br/>New Sublist / LRU_old / Old Sublist"]
            FREE["Free List<br/>空闲块"]
            FL["Flush List<br/>头新尾老，大致按 oldest_modification 升序"]
        end
    end
    subgraph CHUNK["Chunk（默认 128MB）"]
        direction TB
        B0["buf_block_t<br/>page: buf_page_t<br/>lock（Page Frame Lock）<br/>frame（页内容）"]
        B1["buf_block_t ..."]
    end
    H -->|"按 page_id 查找 / 增删"| B0
    LRU -->|"在池中的页都在 LRU 上"| B0
    FREE -.->|"借出空块"| B1
    FL -.->|"脏页同时也在 LRU 上"| B0
    B0 -.->|"淘汰后归还"| FREE
    FREE -.->|"初始化后进入"| LRU
    classDef cIdx fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cHot fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20;
    classDef cCold fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100;
    classDef cDirty fill:#FCE4EC,stroke:#AD1457,stroke-width:1.5px,color:#880E4F;
    classDef cBlock fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C;
    class H cIdx;
    class LRU cHot;
    class FREE cCold;
    class FL cDirty;
    class B0,B1 cBlock;
    style INST fill:#FAFAFF,stroke:#7986CB,stroke-width:1.5px,color:#283593
    style LISTS fill:#FFFFFF,stroke:#B0BEC5,stroke-width:1px,stroke-dasharray: 4 3,color:#455A64
    style CHUNK fill:#F5F7FA,stroke:#607D8B,stroke-width:1.5px,color:#263238
```

### 初始化流程与在线 Resize

> **一句话看懂**：启动时 `buf_pool_init → buf_pool_create → buf_chunk_init` 把内存切好、空块放进 Free List、Hash 和锁建好；运行中扩缩容由 `buf_pool_resize()` 分阶段完成——缩容时先把要裁的块挪进 `withdraw`，等没人用了再真正还内存。
>
> **打个比方**：扩容是“直接加一排新书架”；缩容是“先贴撤架通知（withdraw），等书都还回来、没人借了再搬走书架”。

#### 实例创建：buf_pool_init → buf_pool_create

> **一句话看懂**：启动时先把总大小平摊给每个实例，再逐个实例建锁、建 Chunk、建 `page_hash`，把空块挂到 Free List 上。

1. `buf_pool_init(total_size, n_instances)`（[buf0buf.cc:1504-1600](storage/innobase/buf/buf0buf.cc#L1504-L1600)）把 `total_size` 均分给 `n_instances` 个实例，分配 `buf_pool_ptr` 数组，然后以最多 8 个并发线程调用 `buf_pool_create()` 创建各实例；全部成功后 `buf_pool_set_sizes()` 记录总大小，并调用 `buf_LRU_old_ratio_update(100 * 3 / 8, false)` 初始化 Old 区比例（[buf0buf.cc:1592](storage/innobase/buf/buf0buf.cc#L1592)）。
2. `buf_pool_create(buf_pool, buf_pool_size, instance_no, ...)`（[buf0buf.cc:1249-1417](storage/innobase/buf/buf0buf.cc#L1249-L1417)）：
   - 创建 7 个互斥锁：`chunks_mutex`、`LRU_list_mutex`、`free_list_mutex`、`zip_free_mutex`、`zip_hash_mutex`、`zip_mutex`、`flush_state_mutex`（[buf0buf.cc:1280-1286](storage/innobase/buf/buf0buf.cc#L1280-L1286)）；
   - `n_chunks = buf_pool_size / srv_buf_pool_chunk_unit`，为 `chunks` 数组分配空间并初始化 `LRU`、`free`、`withdraw`、`flush_list`、`unzip_LRU` 等链表（[buf0buf.cc:1288-1320](storage/innobase/buf/buf0buf.cc#L1288-L1320)）；
   - 逐 Chunk 调用 `buf_chunk_init(chunk, chunk_size, ...)` 并累加 `curr_size`（[buf0buf.cc:1325-1347](storage/innobase/buf/buf0buf.cc#L1325-L1347)）；
   - 计算 `read_ahead_area = min(BUF_READ_AHEAD_PAGES, ut_2_power_up(curr_size / BUF_READ_AHEAD_PORTION))`，其中 `BUF_READ_AHEAD_PAGES = 64`、`BUF_READ_AHEAD_PORTION = 32`（[buf0buf.cc:1351-1353](storage/innobase/buf/buf0buf.cc#L1351-L1353)、[buf0buf.cc:301-304](storage/innobase/buf/buf0buf.cc#L301-L304)）；
   - 创建 `page_hash`（绑定 `srv_n_page_hash_locks` 个读写锁）与 `zip_hash`（[buf0buf.cc:1359-1370](storage/innobase/buf/buf0buf.cc#L1359-L1370)）；
   - 创建 `flush_list_mutex`、每种 flush 类型的 `no_flush` 事件，分配 `watch` 哨兵数组，初始化 `try_LRU_scan = true`、`track_page_lsn = LSN_MAX`、`max_lsn_io = 0`，并构造 5 个 hazard pointer / 迭代器（`flush_hp`、`oldest_hp`、`lru_hp`、`lru_scan_itr`、`single_scan_itr`）（[buf0buf.cc:1374-1414](storage/innobase/buf/buf0buf.cc#L1374-L1414)）。

#### 在线扩缩容：buf_pool_resize

> **一句话看懂**：扩缩容按状态码分阶段走：关 AHI → 缩容时 withdraw 待回收块 → 拿全局锁 → 增删 Chunk、重建 Hash → 完成；扩容就是加 Chunk，缩容多一道“等没人用了再回收”。

`innodb_buffer_pool_size` 可以在线修改，`buf_pool_resize()`（[buf0buf.cc:2190-2687](storage/innobase/buf/buf0buf.cc#L2190-L2687)）按 `buf_pool_resize_status_code_t`（[buf0types.h:123-147](storage/innobase/include/buf0types.h#L123-L147)）的阶段推进：

| 阶段（状态码） | 主要动作 |
| --- | --- |
| `BUF_POOL_RESIZE_START` | 计算每个实例的新 `curr_size` 与 `n_chunks_new = new_size / chunk_unit` |
| `BUF_POOL_RESIZE_DISABLE_AHI` | `btr_search_disable()` 关闭 AHI |
| `BUF_POOL_RESIZE_WITHDRAW_BLOCKS` | 缩容时：`withdraw_target` = 将被裁掉 Chunk 的页数；通过 `buf_pool_withdraw_blocks()` 把要回收的 Block 逐步移入 `withdraw` 链表并等待其不再被使用/刷净 |
| `BUF_POOL_RESIZE_GLOBAL_LOCK` | 获取全局锁以安全切换 `page_hash` 与 Chunk 数组 |
| `BUF_POOL_RESIZE_IN_PROGRESS` | 扩容：对新 Chunk 调 `buf_chunk_init()`（[buf0buf.cc:2529](storage/innobase/buf/buf0buf.cc#L2529)）；缩容：把旧 Chunk 放到 `chunks_old` 待释放 |
| `BUF_POOL_RESIZE_HASH` | `buf_pool_resize_hash()`（[buf0buf.cc:2061](storage/innobase/buf/buf0buf.cc#L2061)）重建 `page_hash` 与分片锁数组 |
| `BUF_POOL_RESIZE_COMPLETE` | 释放旧 Chunk、恢复 AHI |

与 LRU/Free 相关的细节：`buf_get_withdraw_depth()`（[buf0buf.ic:1125-1132](storage/innobase/include/buf0buf.ic#L1125-L1132)）返回还差多少页需要被 withdraw；`buf_LRU_get_free_only()`、`buf_flush_LRU_list_batch()` 等会根据它决定把候选块放入 `withdraw` 还是 `free`。并发访问期间 Hash 分区锁可能因 Resize 改变，所以取锁后都要用 `buf_page_hash_lock_s_confirm()` / `buf_page_hash_lock_x_confirm()`（[buf0buf.h:2616-2627](storage/innobase/include/buf0buf.h#L2616-L2627)）确认锁仍对应正确的分区。

> **本章人话小结**
> - 多实例隔离锁；`(space, page_no >> 6)` 固定一个页的归属。
> - 内存按 Chunk 分配；Chunk 内先放 `buf_block_t` 描述符，再放按页对齐的 `frame`。
> - 一个实例的四大件：`page_hash`（找）、`LRU`（淘汰顺序）、`free`（空位）、`flush_list`（待刷脏页）；在线扩缩容靠 `withdraw` + 分阶段的 `buf_pool_resize()`。

---

## 获取 Page

> **这一章用大白话讲**：一次取页只有两种结局：**命中**——Hash 里找到，给借阅牌、加锁就返回；**未命中**——从 LRU 淘汰或从 Free List 拿个空槽，把磁盘上的页读进来，再走同样的 FIX + 加锁流程。
>
> **先记流程**：`查 Hash → 命中直接 FIX；未命中 → 拿空块 → 初始化 → 发读 IO → 等 IO 完成 → 加业务 Latch`。

`buf_page_get_gen()` 是 Buffer Pool 的统一对外接口：第一步总是用 Page ID 查 Hash Map。若 Page 已在内存（**良好配置下绝大多数请求**），命中路径只需短暂持有 Hash 分区 S 锁、FIX、加 Page Latch 即可返回；若不在内存，则需要找一个空闲 Block、初始化元信息、把磁盘上的 Page 读进来（或等待其他线程正在进行的读 IO）。整体流程：

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 30, "rankSpacing": 44}}}%%
flowchart TD
    A(["调用 buf_page_get_gen()"]) --> B{"mode == NORMAL 且<br/>非系统临时表空间?"}
    B -->|是| C["Buf_fetch_normal::get()"]
    B -->|否| D["Buf_fetch_other::get()"]
    C --> E["lookup()：page_hash 分区 S 锁查找"]
    D --> E
    E --> F{"在内存中命中?"}
    F -->|是| G["was_stale() 检查<br/>buf_block_fix() 挂借阅牌<br/>释放 page_hash S 锁"]
    F -->|否| H["read_page()：buf_read_page() 读盘"]
    H -->|"下一轮重试"| E
    G --> I["single_page()：check_state()"]
    I --> J["首次访问写 access_time<br/>buf_page_make_young_if_needed()"]
    J --> K["buf_wait_for_read()<br/>等正在进行的读 IO"]
    K --> L["mtr_add_page()<br/>加 block->lock 并 mtr_memo_push()"]
    L --> M["首次访问触发 buf_read_ahead_linear()"]
    M --> N(["返回 buf_block_t*<br/>已 FIX、已加业务 Latch"])
    classDef cEntry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cProc fill:#F5F7FA,stroke:#607D8B,stroke-width:1px,color:#263238;
    classDef cDecision fill:#FFFDE7,stroke:#F9A825,stroke-width:1.5px,color:#795548;
    classDef cHit fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20;
    classDef cMiss fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100;
    classDef cResult fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px,color:#1B5E20;
    class A cEntry;
    class B,F cDecision;
    class C,D,E,I,J,K,L,M cProc;
    class G cHit;
    class H cMiss;
    class N cResult;
```

### 命中路径

> **一句话看懂**：命中是最常见也最快的路径：短暂拿 Hash 分区 S 锁 → 给页 `buf_fix_count++` → 放 Hash 锁 → 看首次访问时间 → 必要时调整 LRU 热度 → 加业务 Latch。整个过程中只极短地碰一下全局结构。

命中路径在 `Buf_fetch_normal::get()` 与 `single_page()` 中的顺序（[buf0buf.cc:3746-3773](storage/innobase/buf/buf0buf.cc#L3746-L3773)、[buf0buf.cc:4323-4471](storage/innobase/buf/buf0buf.cc#L4323-L4471)）：

1. `lookup()`：对 `page_hash` 目标分区加 **S 锁** → `buf_page_hash_lock_s_confirm()` → 若 `m_guess` 有效先验证并尝试直接用猜测块 → 否则 `buf_page_hash_get_low()` 链式查找；
2. 命中后 `was_stale()` 检查；若 stale（表空间被 truncate/drop）则 `buf_page_free_stale()` 释放旧页并重试；
3. **`buf_block_fix(block)`**：`buf_fix_count.fetch_add(1)`；
4. 释放 Hash 分区 **S 锁**；
5. `check_state()` 确认 `BUF_BLOCK_FILE_PAGE`（遇到压缩页会先解压）；
6. `single_page()` 记录首次 `access_time`、`buf_page_make_young_if_needed()`、`buf_wait_for_read()`、`mtr_add_page()`（按 `rw_latch` 加 `block->lock` 并压入 mtr memo）；
7. 返回 `block`；调用者通过 `block->frame` 访问 Page 内容。

每次 `single_page()` 入口都会累加 `m_buf_pool->stat.m_n_page_gets`（[buf0buf.cc:4326](storage/innobase/buf/buf0buf.cc#L4326)）；`show engine innodb status` 的 Buffer Pool 段中 hit rate 正是基于取页与读盘计数统计的。读盘计数 `n_pages_read` 在 IO 完成时累加（[buf0buf.cc:5989](storage/innobase/buf/buf0buf.cc#L5989)）。

### 获取 Free Block

> **一句话看懂**：没有空槽时按“**先捡现成的 → 再扫 LRU 找干净页 → 实在不行自己刷一页**”三级兜底：第 0 轮只扫 LRU 尾部 100 个；失败就设 `try_LRU_scan=false` 告诉别人别白扫；后续扫全表或同步刷单页（Single Flush）。
>
> **打个比方**：Free List 是“空车位”；没空位时先看队尾有没有人能走（干净且没人借），都走不了就亲自把一个脏页“送回磁盘”腾位置。

未命中时，`Buf_fetch<T>::read_page()` 调用 `buf_read_page()` → `buf_read_page_low()` → `buf_page_init_for_read()`；后者先通过 **`buf_LRU_get_free_block(buf_pool)`**（[buf0lru.cc:517-640](storage/innobase/buf/buf0lru.cc#L517-L640)）拿一个空闲 Block。它的逻辑按迭代轮次（`n_iterations`）递增：

- **第 0 轮**：
  1. `buf_LRU_get_free_only(buf_pool)` 从 **Free List** 摘一个块（[buf0lru.cc:411-454](storage/innobase/buf/buf0lru.cc#L411-L454)）；成功则（如果是缩容目标块则先转入 `withdraw`）把状态置为 `BUF_BLOCK_READY_FOR_USE` 并返回；
  2. Free List 为空且 `buf_pool->try_LRU_scan` 为真：调用 `buf_LRU_scan_and_free_block(buf_pool, scan_all=false)`（[buf0lru.cc:362-383](storage/innobase/buf/buf0lru.cc#L362-L383)）从 LRU 尾部扫描最多 `BUF_LRU_SEARCH_SCAN_THRESHOLD = 100`（[buf0lru.cc:79](storage/innobase/buf/buf0lru.cc#L79)）个 Page 尝试淘汰；若失败则置 `try_LRU_scan = false`，告诉其他线程“暂时不用白扫了”（任何批量刷脏结束后会重新置 true，见 `buf_flush_end()`，[buf0flu.cc:1782-1797](storage/innobase/buf/buf0flu.cc#L1782-L1797)）；成功则回到 `loop` 重取 Free Block；
  3. 仍失败：`buf_flush_single_page_from_LRU(buf_pool)` **同步刷一个页**（见下）；失败则计入 `flush_failures`，`n_iterations++` 进入下一轮；
- **第 1 轮**：与第 0 轮相比，`scan_all=true`——**扫描整个 LRU List**，且即使 `try_LRU_scan == false` 也会扫描；
- **第 >1 轮**：与第 1 轮相同，但每轮先 `sleep 10ms`（`std::this_thread::sleep_for(10ms)`，[buf0lru.cc:614-617](storage/innobase/buf/buf0lru.cc#L614-L617)）；
- 每一轮还会：
  - 调用 `os_aio_simulated_wake_handler_threads()` 唤醒模拟 AIO 线程（避免等待中的 IO 无法完成而拿不到可淘汰页，[buf0lru.cc:546-553](storage/innobase/buf/buf0lru.cc#L546-L553)）；
  - `os_event_set(buf_flush_event)` 唤醒 page cleaner 去做 LRU batch（[buf0lru.cc:606-612](storage/innobase/buf/buf0lru.cc#L606-L612)）；
  - 当 `n_iterations > 20` 且不在 Resize 时（`srv_buf_pool_old_size == srv_buf_pool_size`）打印 **“Difficult to find free blocks in the buffer pool (... search iterations)! ... failed attempts to flush a page! Consider increasing the buffer pool size...”** 并开启 InnoDB Monitor（[buf0lru.cc:581-604](storage/innobase/buf/buf0lru.cc#L581-L604)）；
  - 记录等待统计 `srv_stats.buf_pool_wait_free.add(n_iterations, 1)`。

`buf_LRU_scan_and_free_block()` 的扫描细节：

1. `buf_pool->unzip_LRU` 非空且 `buf_LRU_evict_from_unzip_LRU()`（[buf0lru.cc:178-213](storage/innobase/buf/buf0lru.cc#L178-L213)）为真时，先尝试 `buf_LRU_free_from_unzip_LRU_list()`（[buf0lru.cc:252-293](storage/innobase/buf/buf0lru.cc#L252-L293)）释放解压页框（保留压缩页），其启发式：`unzip_LRU` 长度 > LRU 的 1/10，且 `freed_page_clock != 0` 时满足 `unzip_avg <= io_avg * 50`（`BUF_LRU_IO_TO_UNZIP_FACTOR`）才优先从 `unzip_LRU` 淘汰；
2. 否则在 `LRU_list_mutex` 下调用 `buf_LRU_free_from_common_LRU_list(buf_pool, scan_all)`（[buf0lru.cc:300-360](storage/innobase/buf/buf0lru.cc#L300-L360)）：
   - 从 LRU 尾部使用 `lru_scan_itr`（hazard pointer 保护的迭代器）向前遍历，第一次最多扫描 `BUF_LRU_SEARCH_SCAN_THRESHOLD(100)` 个，`scan_all` 时扫描整个链表；
   - 对每个候选页：
     - 若 `bpage->was_stale()`：调用 `buf_page_free_stale(buf_pool, bpage)`（[buf0buf.cc:5429-5460](storage/innobase/buf/buf0buf.cc#L5429-L5460)）直接回收（stale 页无需保留）；
     - 否则 `mutex_enter(block_mutex)`，用 **`buf_flush_ready_for_replace(bpage)`** 判断能否立即回收（[buf0flu.cc:476-497](storage/innobase/buf/buf0flu.cc#L476-L497)）：`buf_page_can_relocate(bpage)`（`io_fix == BUF_IO_NONE && buf_fix_count == 0`，[buf0buf.ic:503-512](storage/innobase/include/buf0buf.ic#L503-L512)）且 `was_stale() || !is_dirty()`；
     - 满足则 `buf_LRU_free_page(bpage, true)`（[buf0lru.cc:956-1203](storage/innobase/buf/buf0lru.cc#L956-L1203)），从 LRU 与 `page_hash` 摘除并放入 Free List；
   - 一旦成功释放一个块就停止扫描；若该页从未被访问过（`access_time == {}`）还会计入 `stat.n_ra_pages_evicted`（衡量预读有效性，[buf0lru.cc:336-341](storage/innobase/buf/buf0lru.cc#L336-L341)）。

**Single Flush：`buf_flush_single_page_from_LRU()`（[buf0flu.cc:1896-1971](storage/innobase/buf/buf0flu.cc#L1896-L1971)）**

当整条 LRU 都找不到可立即淘汰的干净页时（大量脏页/被 FIX/正在 IO），用户线程只能自己刷掉一个脏页：

1. 持有 `LRU_list_mutex`，用 `single_scan_itr` 从尾向前遍历（没有深度上限，直到链表头）；
2. `was_stale()` → `buf_page_free_stale()`；
3. `buf_flush_ready_for_replace()` → `buf_LRU_free_page(bpage, true)`，成功则返回；
4. 否则在 block mutex 下若 `buf_flush_ready_for_flush(bpage, BUF_FLUSH_SINGLE_PAGE)` 为真：调用 `buf_flush_page(buf_pool, bpage, BUF_FLUSH_SINGLE_PAGE, /*sync=*/true)` **同步刷一个 Page**（注意该调用会释放 LRU 与 block mutex；IO 完成回调负责把页放入 Free List）；返回是否成功；
5. 找不到任何可刷页则释放 LRU mutex 并返回 false。

`buf_LRU_get_free_block()` 在每次失败后都会重试 `buf_flush_single_page_from_LRU()`；这也是原文所说的 **Single Flush 应对的是“脏页总量过高导致完全找不到可换出干净页”的极端情况**（见[刷脏时机](#刷脏时机)）。

### 填充新的 Page 内容

> **一句话看懂**：拿到空块后，先给它**上户口**（写 `page_id`、`state=FILE_PAGE`、插入 `page_hash`），再**挂牌**（`io_fix=BUF_IO_READ`、插入 LRU 的 Old 区、在 `block->lock` 上加一把由 IO 线程释放的 pass-type X 锁），最后**发读 IO**。
>
> **关键点**：初始化时持锁顺序是 `LRU → page_hash X → block mutex`；真正发起 IO 时身上只留 pass-type X 锁和 `io_fix=BUF_IO_READ`。

拿到 `BUF_BLOCK_READY_FOR_USE` 的空 Block 后，读入流程由 `buf_read_page_low()`（[buf0rea.cc:66-140](storage/innobase/buf/buf0rea.cc#L66-L140)）→ `buf_page_init_for_read()`（[buf0buf.cc:4904-5108](storage/innobase/buf/buf0buf.cc#L4904-L5108)）完成：

#### 1. 初始化 Block 元信息并入表

> **一句话看懂**：给空块写 `page_id`、置 `state=FILE_PAGE`、清空旧状态（`buf_page_init_low`），再把 `buf_page_t` 插进 `page_hash`，顺便把 watch 哨兵上的借阅计数接过来。

`buf_page_init_for_read(mode, page_id, page_size, unzip)` 的普通（非压缩）路径：

1. （压缩页分支略）`block = buf_LRU_get_free_block(buf_pool)`；
2. 先加 `LRU_list_mutex`，再加 `page_hash` 对应分区的 **X 锁**（[buf0buf.cc:4949-4953](storage/innobase/buf/buf0buf.cc#L4949-L4953)），再次确认该 `page_id` 不在池中；若已在池中则释放备用块并返回 `nullptr`（让调用者重新 lookup）；
3. `buf_page_mutex_enter(block)` 后调用 `buf_page_init()`（[buf0buf.cc:4833-4902](storage/innobase/buf/buf0buf.cc#L4833-L4902)）：
   - `buf_block_set_file_page(block, page_id)`：`state = BUF_BLOCK_FILE_PAGE` 并设置 `page.id`；
   - `buf_block_init_low(block)`（[buf0buf.cc:3466-3478](storage/innobase/buf/buf0buf.cc#L3466-L3478)）：重置 AHI 字段、`n_hash_helps=0`；
   - **`buf_page_init_low(&block->page)`**（[buf0buf.cc:4809-4825](storage/innobase/buf/buf0buf.cc#L4809-L4825)）：

```cpp
// [buf0buf.cc:4809-4825] 逐字
static void buf_page_init_low(buf_page_t *bpage) noexcept {
  ut_ad(bpage->id.space() != UINT32_UNDEFINED);
  ut_ad(bpage->id.page_no() != UINT32_UNDEFINED);
  ut_ad(mutex_own(buf_page_get_mutex(bpage)));

  bpage->flush_type = BUF_FLUSH_LRU;
  bpage->reinit_io_fix();
  bpage->buf_fix_count.store(0);
  bpage->freed_page_clock = 0;
  bpage->access_time = {};
  bpage->set_newest_lsn(0);
  bpage->set_clean();

  HASH_INVALIDATE(bpage, hash);

  ut_d(bpage->file_page_was_freed = false);
}
```

   - 若 Hash 中原本有同页的 watch 哨兵：把哨兵的 `buf_fix_count` 转给新页并 `buf_pool_watch_remove()`（[buf0buf.cc:4864-4877](storage/innobase/buf/buf0buf.cc#L4864-L4877)）；
   - **`HASH_INSERT(buf_page_t, hash, buf_pool->page_hash, page_id.hash(), &block->page)`** 插入 `page_hash`；若为压缩页还设置 zip 大小（[buf0buf.cc:4893-4901](storage/innobase/buf/buf0buf.cc#L4893-L4901)）。

#### 2. 置 `io_fix = BUF_IO_READ`、放入 LRU Old 区、加 pass-type X 锁

> **一句话看懂**：挂上“正在读”的牌子、插到 LRU 的 Old 区、在 `block->lock` 上加一把由 IO 线程负责释放的 pass-type X 锁，然后放掉其他锁等 IO。

```cpp
// [buf0buf.cc:4999-5032] 节选（有省略）
    block->mark_for_read_io();                 // 把 frame 写成“可检测的垃圾值”
    buf_page_set_io_fix(bpage, BUF_IO_READ);   // 标记正在读 IO
    /* The block must be put to the LRU list, to the old blocks */
    buf_LRU_add_block(bpage, true /* to old blocks */);
    ...
    mutex_exit(&buf_pool->LRU_list_mutex);

    /* 在 block->lock 上加 pass-type X 锁；由 io-handler 线程在读完成后释放 */
    rw_lock_x_lock_gen(&block->lock, BUF_IO_READ, UT_LOCATION_HERE);
    rw_lock_x_unlock(hash_lock);
    buf_page_mutex_exit(block);
```

- **`mark_for_read_io()`**（[buf0buf.h:1962-1969](storage/innobase/include/buf0buf.h#L1962-L1969)）：先把整个 frame 清零，然后把 `page_no` 写到 `FIL_PAGE_SPACE_ID`、把 `space` 写到 `FIL_PAGE_OFFSET`（字段值故意互换），这样 IO 完成时若 Page 头中的 `(space_id, page_no)` 对不上就能发现“读了错误的页/没读完整”；
- **`io_fix = BUF_IO_READ`** 让其他线程在 lookup 时看到该页正在读，从而在 `single_page()` 中经过 `buf_wait_for_read()` 等待；
- **新页插入 LRU 的 Old 区**（`buf_LRU_add_block(bpage, true)`，若 LRU 长度不足 512 仍会插到表头，见 [LRU 实现](#lru-实现)）；
- **pass-type X 锁**（注释 [buf0buf.cc:5019-5026](storage/innobase/buf/buf0buf.cc#L5019-L5026)）：对 `block->lock` 用 `rw_lock_x_lock_gen(&block->lock, BUF_IO_READ, ...)` 加一次带 `BUF_IO_READ` pass 值的 X 锁。目的：发起读的线程或其他等待者可以通过等待这把 X 锁（`buf_wait_for_read()` 对 `block->lock` 做一次 S 锁/解锁）来等待读完成；如果用的是递归 X 锁，同一线程可能在前一次读完成前又“递归拿到”它。**这把 X 锁由 IO handler 线程在 `buf_page_io_complete()` 中释放**；
- 加锁顺序：`LRU_list_mutex`（先释放）→ `page_hash` X 锁 → `block mutex` → `block->lock` X（Frame Latch，level varying）；最终发起 IO 时除 `block->lock` 的 pass-type X 锁外不持任何其它锁；
- `n_pend_reads` 在函数末尾自增（[buf0buf.cc:5096](storage/innobase/buf/buf0buf.cc#L5096)）。

#### 3. 发起磁盘 IO：`buf_read_page_low()`

> **一句话看懂**：`buf_page_init_for_read()` 准备好目标内存后，`fil_io(READ, ...)` 把读请求交给 IO 系统；读完由回调 `buf_page_io_complete()` 收尾。

```cpp
// [buf0rea.cc:95-139] 节选（有省略）
  bpage = buf_page_init_for_read(mode, page_id, page_size, unzip);
  if (bpage == nullptr) {
    return (0);
  }
  ...
  if (page_size.is_compressed()) {
    dst = bpage->zip.data;
  } else {
    ut_a(buf_page_get_state(bpage) == BUF_BLOCK_FILE_PAGE);
    dst = ((buf_block_t *)bpage)->frame;
  }

  *err = fil_io(type | IORequest::Type::READ, sync, page_id, page_size,
                page_size.physical(), dst, bpage, false);
```

- 若是 ibuf bitmap 页或 trx sys header 页会强制 `sync = true`（避免死锁/顺序问题，[buf0rea.cc:81-89](storage/innobase/buf/buf0rea.cc#L81-L89)）；
- `fil_io()` 的最后一个参数传入了 `bpage`，当 IO 完成后由 IO 线程回调 `buf_page_io_complete(bpage, evict=false)`；
- `buf_read_page()`（[buf0rea.cc:275-293](storage/innobase/buf/buf0rea.cc#L275-L293)）以 `sync=true` 调用 `buf_read_page_low()`；`Buf_fetch<T>::read_page()`（[buf0buf.cc:4141-4174](storage/innobase/buf/buf0buf.cc#L4141-L4174)）在失败时重试，超过 `BUF_PAGE_READ_MAX_RETRIES = 100`（[buf0buf.cc:299](storage/innobase/buf/buf0buf.cc#L299)）则 `ib::fatal(... "Unable to read page ..." )` 终止实例；成功且 `mode != SCAN` 时触发**随机预读** `buf_read_ahead_random()`（[buf0rea.cc:142-273](storage/innobase/buf/buf0rea.cc#L142-L273)）。

> 读 IO 由哪个线程执行取决于 AIO 模式与 `sync` 参数；无论同步还是异步，**Page Latch 的释放与 `io_fix` 清零都统一在 `buf_page_io_complete()` 中完成**，这也是为什么 `single_page()` 在返回前必须先 `buf_wait_for_read()`。

### 读 IO 完成：buf_page_io_complete

> **一句话看懂**：IO 线程读完后回访 `buf_page_io_complete()`：先验证页号与校验和（有没有读错页或损坏），再清 `io_fix`、释放 pass-type X 锁（等待的线程立刻被唤醒）、把 `n_pend_reads` 减一。对写 IO，这里是“清脏 + 解锁 + 决定是否淘汰”的收尾处。
>
> **打个比方**：读 IO 时 `block->lock` 上的 X 锁像“正在补货”的牌子，补完由 IO 线程摘牌，等的人就能进来读。

`buf_page_io_complete(buf_page_t *bpage, bool evict)`（[buf0buf.cc:5759-6026](storage/innobase/buf/buf0buf.cc#L5759-L6026)）由 IO 线程在读写完成后回调，是 READ 与 WRITE 共用的收尾入口（写 IO 部分见[刷写一个 Page](#刷写一个-page从-buf_flush_page-到-io-完成)）。关键步骤：

1. **判断 IO 类型**：`io_type = bpage->is_io_fix_read_as_opposed_to_write() ? BUF_IO_READ : BUF_IO_WRITE;` 并记下 `flush_type`（[buf0buf.cc:5774-5777](storage/innobase/buf/buf0buf.cc#L5774-L5777)）。注释指出本函数是唯一把 `io_fix` 从 READ/WRITE 改回其它值的路径（[buf0buf.cc:5767-5772](storage/innobase/buf/buf0buf.cc#L5767-L5772)）；
2. **READ 分支（[buf0buf.cc:5779-5915](storage/innobase/buf/buf0buf.cc#L5779-L5915)）**：
   - 若页是被压缩存储的（`bpage->size.is_compressed()`）：取 `zip.data` 为 `frame`，需要解压的块调 `buf_zip_decompress()`（压缩页细节从略）；
   - 否则 `frame = ((buf_block_t *)bpage)->frame`；
   - **校验页号/空间号**：读 `frame` 中的 `FIL_PAGE_OFFSET` 与 `FIL_PAGE_SPACE_ID`；若与 `bpage->id` 不符（未初始化页 `(0,0)` 与 `space_id==0` 例外）则 `ib::fatal("Space id and page number stored in the page read in are ..., should be ...")`（[buf0buf.cc:5800-5821](storage/innobase/buf/buf0buf.cc#L5800-L5821)）；
   - **校验和与损坏检测**：`BlockReporter reporter(...); is_corrupted = reporter.is_corrupted();`（[buf0buf.cc:5841-5846](storage/innobase/buf/buf0buf.cc#L5841-L5846)）；若损坏且 `srv_force_recovery < SRV_FORCE_IGNORE_CORRUPT`，打印 corruption 诊断、`buf_read_page_handle_error(bpage)` 并返回 `DB_INDEX_CORRUPT`（[buf0buf.cc:5860-5899](storage/innobase/buf/buf0buf.cc#L5860-L5899)）；
   - **恢复**：若 `recv_recovery_is_on()` → `recv_recover_page(true, (buf_block_t *)bpage)` 应用 redo（恢复细节见 [REDO 文档](/posts/mysql/innodb-redo-log/)）；否则，若为未压缩的索引叶子页且非临时表/非 undo 表空间且非 stale → `ibuf_merge_or_delete_for_page(...)` 合并 Change Buffer（[buf0buf.cc:5904-5914](storage/innobase/buf/buf0buf.cc#L5904-L5914)，Change Buffer 本文从略）；
3. **WRITE 分支的预处理**：根据 `flush_type` 决定是否 `evict`（`BUF_FLUSH_LIST` 不淘汰；`BUF_FLUSH_LRU` 强制 `evict = true`；`BUF_FLUSH_SINGLE_PAGE` 由调用者传入），需要淘汰时先加 `LRU_list_mutex`（[buf0buf.cc:5921-5951](storage/innobase/buf/buf0buf.cc#L5921-L5951)）；随后 `mutex_enter(block_mutex)`；
4. **统一收尾（[buf0buf.cc:5970-6015](storage/innobase/buf/buf0buf.cc#L5970-L6015)）**：

```cpp
// [buf0buf.cc:5970-6015] 节选：IO 完成后的状态回收
  switch (io_type) {
    case BUF_IO_READ:
      ut_ad(!has_LRU_mutex);
      buf_page_set_io_fix(bpage, BUF_IO_NONE);
      if (uncompressed) {
        // 释放发起读时设置的 pass-type X 锁
        rw_lock_x_unlock_gen(&((buf_block_t *)bpage)->lock, BUF_IO_READ);
      }
      mutex_exit(block_mutex);
      ut_ad(buf_pool->n_pend_reads > 0);
      buf_pool->n_pend_reads.fetch_sub(1);
      buf_pool->stat.n_pages_read.fetch_add(1);
      break;

    case BUF_IO_WRITE:
      buf_flush_write_complete(bpage);           // 从 flush_list 摘除、io_fix=NONE
      if (uncompressed) {
        rw_lock_sx_unlock_gen(&((buf_block_t *)bpage)->lock, BUF_IO_WRITE);
      }
      buf_pool->stat.n_pages_written.fetch_add(1);
      ut_ad(!(evict && !has_LRU_mutex));
      if (evict && buf_LRU_free_page(bpage, true)) {
        has_LRU_mutex = false;                   // 成功回收到 free list（内部已放锁）
      } else {
        mutex_exit(block_mutex);
      }
      if (has_LRU_mutex) {
        mutex_exit(&buf_pool->LRU_list_mutex);
      }
      break;
  }
```

读完成的关键不变量：

- `io_fix` 回到 `BUF_IO_NONE`；
- `block->lock` 的 **pass-type X 锁被释放**，所有在 `buf_wait_for_read()` 中等待 S 锁的线程被唤醒；
- `n_pend_reads--`、`n_pages_read++`；
- 页已经从“读 IO”状态变为可正常加业务 Page Latch 的文件页（LRU 位置仍是 Old 区，等待第一次访问的 make-young 判定）。

### 预读

> **一句话看懂**：预读就是“顺手多拿几本”：读一页成功后，如果发现同一区域最近很热闹（随机预读），或者明显在按顺序读（线性预读），就把周围整片页提前读进内存，把随机小 IO 变成顺序大 IO。
>
> **两个开关**：随机预读 `innodb_random_read_ahead` 默认关；顺序预读 `innodb_read_ahead_threshold` 默认 56/64 页。

为了利用磁盘顺序读性能，InnoDB 在读入一个 Page 成功后还会判断是否把周围 Page 一起加载进 Buffer Pool。相关配置（[ha_innodb.cc:23346-23355](storage/innobase/handler/ha_innodb.cc#L23346-L23355)）：

| 参数 | 默认值 | 作用 |
| --- | --- | --- |
| `innodb_random_read_ahead`（`srv_random_read_ahead`） | **false** | 同一区域内近期访问众多时随机预读整个区域 |
| `innodb_read_ahead_threshold`（`srv_read_ahead_threshold`） | **56** | 顺序访问检测阈值（0 关闭；范围 0..64） |

两种预读都以实例的 `read_ahead_area` 为单位（构造时 `min(64, next_pow2(curr_size / 32))`，默认 16KB 页、合理大小时通常是 64 个页，[buf0buf.cc:1351-1353](storage/innobase/buf/buf0buf.cc#L1351-L1353)）。

#### 随机预读：buf_read_ahead_random

> **一句话看懂**：看当前页所在区域里有多少“近期热门”页，达到 `5 + area/8` 就把整片区域异步读进来。

入口在 `Buf_fetch<T>::read_page()`：一次 `buf_read_page()` 成功后若模式不是 `SCAN` 则调用 `buf_read_ahead_random(page_id, page_size, inside_ibuf)`（[buf0rea.cc:142-273](storage/innobase/buf/buf0rea.cc#L142-L273)）：

1. 若 `srv_random_read_ahead` 关闭、处于启动回滚前阶段、或目标是 ibuf bitmap/trx sys header 页则直接返回 0；
2. 计算当前页所在区域 `[low, high)`（按 `read_ahead_area` 对齐），并把 `high` 裁到表空间大小以内；
3. 若 `n_pend_reads > curr_size / BUF_READ_AHEAD_PEND_LIMIT`（`BUF_READ_AHEAD_PEND_LIMIT = 2`，[buf0rea.cc:64](storage/innobase/buf/buf0rea.cc#L64)）则不预读，避免把缓冲池塞满等待读 IO 的块；
4. 统计区域内“近期被访问过”的 Page 数：条件为 `buf_page_is_accessed(bpage) != {}` 且 `buf_page_peek_if_young(bpage)`（仍在 MRU 端附近）；达到阈值就触发：

```cpp
// [buf0rea.cc:55-59] 逐字：随机预读阈值
inline page_no_t BUF_READ_AHEAD_RANDOM_THRESHOLD(const buf_pool_t *b) {
  return 5 + b->read_ahead_area / 8;
}
```

5. 达到阈值后，对区域内所有非 ibuf bitmap 页调用 `buf_read_page_low(&err, /*sync=*/false, IORequest::Type::DO_NOT_WAKE, ...)` 发起异步读，最后统一唤醒 IO 线程（`os_aio_simulated_wake_handler_threads()`）；`n_ra_pages_read_rnd` 累加读入数量。

默认 `read_ahead_area = 64` 时阈值是 `5 + 8 = 13` 个活跃页。

#### 线性（顺序）预读：buf_read_ahead_linear

> **一句话看懂**：只在区域边界页检查：区域内按顺序访问够 `srv_read_ahead_threshold`（默认 56/64）页，就顺着 B+Tree 的 `prev/next` 指针把相邻区域整段读入。

在 `Buf_fetch<T>::single_page()` 中，**首次访问某页**（原来的 `access_time` 为空且模式不是 `PEEK_IF_IN_POOL` / `POSSIBLY_FREED_NO_READ_AHEAD`）会调用 `buf_read_ahead_linear()`（[buf0buf.cc:4453-4459](storage/innobase/buf/buf0buf.cc#L4453-L4459)、[buf0rea.cc:317-574](storage/innobase/buf/buf0rea.cc#L317-L574)）：

1. `srv_read_ahead_threshold == 0` 关闭；若当前页不是其区域的边界页（`page_no != low && page_no != high - 1`）直接返回 —— 只有走到区域首/尾才判断相邻区域是否该预读；
2. 区域必须完整落在表空间内，且 `n_pend_reads` 不超限；
3. 方向判定：当前页是 `low` 时 `asc_or_desc = -1`（检查向低地址延续），否则 `+1`；
4. **允许的乱序/未访问次数**：

```cpp
// [buf0rea.cc:401-404] 逐字
  threshold = std::min(static_cast<page_no_t>(64 - srv_read_ahead_threshold),
                       buf_pool->read_ahead_area);
```

即要求区域 64 页里至少 `srv_read_ahead_threshold`（默认 56）页按顺序被访问过（允许最多 8 个缺失或乱序）；实现上逐个检查 `access_time` 是否非空、比较相邻页 `access_time` 的单调性；`fail_count > threshold` 就放弃；
5. 通过后读取当前页帧头里的 B+Tree 页前后指针 `FIL_PAGE_PREV` / `FIL_PAGE_NEXT`（`fil_page_get_prev(frame)` / `fil_page_get_next(frame)`）：
   - 当前页在区域低端且 `succ_offset == page_no + 1`：说明顺序访问正在向低地址扩展，`new_offset = pred_offset`；
   - 当前页在区域高端且 `pred_offset == page_no - 1`：顺序向高地址扩展，`new_offset = succ_offset`；
   - 否则访问模式不连续，返回 0；
6. 以 `new_offset` 定位相邻区域并确认其完整落在表空间内，然后对该区域的各页发起异步读（同样用 `DO_NOT_WAKE` 批量提交，最后唤醒 AIO 线程），`n_ra_pages_read` 累加。

因此线性预读的实质是：**当发现访问以 64 页（`read_ahead_area`）为区域、按 B+Tree 叶子链表方向连续命中绝大多数页时，把下一个相邻区域整段读入**；它和随机预读共同把“单页按需读”升级为“区域顺序读”。

> **本章人话小结**
> - 命中：Hash S 锁 → `buf_block_fix()` 加借阅牌 → 放 Hash 锁 → 加业务 Latch。
> - 未命中：`buf_LRU_get_free_block()`（Free → LRU 扫描 → Single Flush 兜底）→ `buf_page_init_for_read()`（入 Hash、进 Old 区、`io_fix=BUF_IO_READ`、pass-type X）→ `fil_io` → `buf_page_io_complete()` 收尾。
> - 预读是把单页读变成区域顺序读：随机预读看“区域最近热不热闹”，线性预读看“64 页里是否至少 56 页按顺序被访问”。

---

## LRU 实现

> **这一章用大白话讲**：LRU 要解决两个矛盾：既要让真正热的页留在内存，又不能让一次大扫描把整个缓存洗一遍。InnoDB 的办法是**分两段**：新读入的页先放 Old 区，访问够“老”才准升到 New 区，淘汰永远从最冷的 Tail 端开始。
>
> **先记两个数字**：Old 区约占 3/8（`LRU_old_ratio = 378/1024`）；Old 区的页从首次访问起要待满 `innodb_old_blocks_time`（默认 1000ms）才准升级。

严格的 LRU 会在每次 Page 被访问时把它移动到链表头，以“最近一次访问时间”决定淘汰顺序。但数据库的一个大 Scan（全表扫描、大范围区间扫描）可能一次访问大量甚至超过内存容量的 Page，这些 Page 在 Scan 结束后可能不会再被使用；如果按严格 LRU，它们会把原有热数据全部推到链表尾并淘汰，导致 Scan 结束后一段时间内 Buffer Pool 命中率极低。InnoDB 的应对是把 LRU List 分成两段（**Midpoint Insertion**，思路源于 MySQL 8.0 手册 “Making the Buffer Pool Scan Resistant”）。以下先讲设计动机与常量，再逐函数看插入、make young 与淘汰。

### 为什么需要 Midpoint Insertion

> **一句话看懂**：如果每次访问都直接移到链表头，大扫描会把扫描页全推到头部、把真热点挤到尾部淘汰。分出一段 Old 区当“考察区”，扫描页最多只能在约 3/8 的区域里自娱自乐，热点在 New 区稳如泰山。

原文给出的结构示意图含义是：通过一个 **midpoint**（源码里的 `LRU_old` 指针）把链表分为：

- **New Sublist（热端，靠近 Header / MRU）**：反复被访问、值得保留的 Page；midpoint 到 head 的部分；
- **Old Sublist（冷端，靠近 Tail / LRU）**：新读入的 Page 先进入这里；淘汰也从 Tail 端（Old 区尾部）开始；
- midpoint 不是固定位置，而是随插入/删除动态“挪动”，大致保持 Old 占 `LRU_old_ratio / 1024`（默认约 3/8），允许 `BUF_LRU_OLD_TOLERANCE = 20` 个 Page 的误差带；
- 新读入的页若被立即再次访问，必须满足“离**首次访问**已超过 `innodb_old_blocks_time`（默认 1000ms）”，才允许被提升到 New 区。于是无论 Scan 多大，Scan 中读入的页最多只能在 Old 区（约 3/8 Buffer Pool）里滚动，不会把 New 区的热数据洗掉。

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 30, "rankSpacing": 44}}}%%
flowchart LR
    subgraph LRU["buf_pool->LRU（Header 在左，Tail 在右）"]
        direction LR
        HEAD["Header / MRU<br/>最热区域"] --> NEW["New Sublist<br/>热数据"]
        NEW --> MID["LRU_old<br/>midpoint（约 3/8 处）"]
        MID --> OLD["Old Sublist<br/>新读入页的考察区"]
        OLD --> TAIL["Tail / LRU<br/>优先被淘汰"]
    end
    NEWIN(["新读入的页<br/>buf_LRU_add_block(bpage, true)"]) -->|"LRU_old 已存在：插到它后面"| MID
    TAIL -->|"buf_LRU_free_page 或单页刷盘"| FREE["Free List / 磁盘"]
    OLD -->|"首次访问起已超过 innodb_old_blocks_time"| HEAD
    NEW -->|"距头部已超过约 1/6 池大小，才再次移到头部"| HEAD
    classDef cEntry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cHot fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20;
    classDef cMid fill:#FFFDE7,stroke:#F9A825,stroke-width:1.5px,color:#795548;
    classDef cCold fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100;
    classDef cTail fill:#FFEBEE,stroke:#C62828,stroke-width:1.5px,color:#B71C1C;
    classDef cStore fill:#ECEFF1,stroke:#455A64,stroke-width:1.5px,color:#263238;
    class NEWIN cEntry;
    class HEAD,NEW cHot;
    class MID cMid;
    class OLD cCold;
    class TAIL cTail;
    class FREE cStore;
    style LRU fill:#FAFAFF,stroke:#7986CB,stroke-width:1.5px,color:#283593
```

### 参数与常量

> **一句话看懂**：真正要记住的只有三组：**512**（LRU 长度达到 512 才开始设分界点）、**3/8 + 20**（Old 区目标比例与 ±20 容差）、**37% / 1000ms**（用户可调的两个参数：`innodb_old_blocks_pct` 与 `innodb_old_blocks_time`）。其余常量用于边界保护与扫描预算，查表即可。

| 常量 / 参数 | 值（本仓库） | 说明 | 源码 |
| --- | --- | --- | --- |
| `BUF_LRU_OLD_MIN_LEN` | `8 * 1024 / 16 = 512` | LRU 长度达到该值后才建立 `LRU_old` midpoint；注释“8 megabytes of 16k pages” | [buf0lru.h:57-59](storage/innobase/include/buf0lru.h#L57-L59) |
| `BUF_LRU_OLD_TOLERANCE` | `20` | `LRU_old` 长度允许偏离目标值的容忍带（Page 数），避免频繁移动分界点 | [buf0lru.cc:68](storage/innobase/buf/buf0lru.cc#L68) |
| `BUF_LRU_NON_OLD_MIN_LEN` | `5` | 当 midpoint 存在时，New 区最少保留的 Page 数 | [buf0lru.cc:73](storage/innobase/buf/buf0lru.cc#L73) |
| `BUF_LRU_SEARCH_SCAN_THRESHOLD` | `100` | 取 Free Block 失败时，第一轮 LRU 扫描只扫尾部 100 个 Page | [buf0lru.cc:79](storage/innobase/buf/buf0lru.cc#L79) |
| `BUF_LRU_OLD_RATIO_DIV` | `1024` | `LRU_old_ratio` 的分母：有效比例 = `ratio / 1024` | [buf0lru.h:204-206](storage/innobase/include/buf0lru.h#L204-L206) |
| `BUF_LRU_OLD_RATIO_MAX` / `MIN` | `1024` / `51` | 比例上下界 | [buf0lru.h:207-216](storage/innobase/include/buf0lru.h#L207-L216) |
| `innodb_old_blocks_pct`（`innobase_old_blocks_pct`） | 默认 `100 * 3 / 8 = 37`（范围 5..95） | 用户看到的 Old 区百分比；更新时换算成 `LRU_old_ratio = old_pct * 1024 / 100`，默认即 `37 * 1024 / 100 = 378` | [ha_innodb.cc:23108-23111](storage/innobase/handler/ha_innodb.cc#L23108-L23111)、[ha_innodb.cc:21027-21040](storage/innobase/handler/ha_innodb.cc#L21027-L21040)、[buf0lru.cc:1562-1591](storage/innobase/buf/buf0lru.cc#L1562-L1591) |
| `innodb_old_blocks_time`（`buf_LRU_old_threshold`） | 默认 `1000`（毫秒），范围 0..UINT32_MAX | Old 区 Page 从**首次访问**起至少停留这么久才允许 make young；0 表示不设时间门槛 | [ha_innodb.cc:23113-23118](storage/innobase/handler/ha_innodb.cc#L23113-L23118)、[buf0lru.cc:125-128](storage/innobase/buf/buf0lru.cc#L125-L128) |
| `BUF_LRU_MIN_LEN` | `256` | LRU 批量刷脏时 LRU 长度不得低于此值（刷脏、淘汰不应把 LRU 抽干，见 Flush 章） | [buf0flu.cc:221](storage/innobase/buf/buf0flu.cc#L221) |

初始化时 `buf_pool_init()` 会对所有实例调用 `buf_LRU_old_ratio_update(100 * 3 / 8, false)`（[buf0buf.cc:1592](storage/innobase/buf/buf0buf.cc#L1592)）；运行中 `SET GLOBAL innodb_old_blocks_pct` 会走 `buf_LRU_old_ratio_update(old_pct, true)`：更新 `LRU_old_ratio` 后若 LRU 长度已 `>= BUF_LRU_OLD_MIN_LEN`，立即调用 `buf_LRU_old_adjust_len()` 调整分界点（[buf0lru.cc:1562-1591](storage/innobase/buf/buf0lru.cc#L1562-L1591)）。

### 插入与 LRU_old 的维护

> **一句话看懂**：新读入的页默认插到 `LRU_old` 分界点之后（Old 区的开头）；每插/删一页，`buf_LRU_old_adjust_len()` 就把 `LRU_old` 轻轻挪一挪，让 Old 区长度保持在“目标值 ± 20”以内，绝不每次都大动干戈。
>
> **打个比方**：`LRU_old` 像自动扶梯的“冷热分界线”：队伍长了就往外挪一格，短了就往里收一格。

#### 1. 新块插入：buf_LRU_add_block_low

> **一句话看懂**：`old=true` 且 LRU 已够长时，插到 `LRU_old` 之后（Old 区头）；否则（或 LRU 还不到 512 页时）插到表头，并刷新 `freed_page_clock`。

```cpp
// [buf0lru.cc:870-908] 节选（有省略）：新块插入到头部还是 midpoint 之后
  if (!old || (UT_LIST_GET_LEN(buf_pool->LRU) < BUF_LRU_OLD_MIN_LEN)) {
    // New 区插入，或 LRU 还不够长（midpoint 尚未建立）：插到表头
    UT_LIST_ADD_FIRST(buf_pool->LRU, bpage);
    bpage->freed_page_clock = buf_pool->freed_page_clock;
  } else {
    // Old 区插入：插到 LRU_old 指向的块之后，并增加 Old 长度
    UT_LIST_INSERT_AFTER(buf_pool->LRU, buf_pool->LRU_old, bpage);
    buf_pool->LRU_old_len++;
  }
  ...
  ut_d(bpage->in_LRU_list = true);

  incr_LRU_size_in_bytes(bpage, buf_pool);

  if (UT_LIST_GET_LEN(buf_pool->LRU) > BUF_LRU_OLD_MIN_LEN) {
    ut_ad(buf_pool->LRU_old);

    buf_page_set_old(bpage, old);       // 标记 old 位
    buf_LRU_old_adjust_len(buf_pool);   // 尝试调整分界点
  } else if (UT_LIST_GET_LEN(buf_pool->LRU) == BUF_LRU_OLD_MIN_LEN) {
    // 恰好达到 512：初始化 midpoint
    buf_LRU_old_init(buf_pool);
  } else {
    buf_page_set_old(bpage, buf_pool->LRU_old != nullptr);
  }
  ...
```

关键语义：

- `old == true` 是“逻辑上应当进入 Old 区”的请求（**新读入的页**在 `buf_page_init_for_read()` 中传 `true`，[buf0buf.cc:5002-5003](storage/innobase/buf/buf0buf.cc#L5002-L5003)）；`old == false` 用于 `buf_LRU_make_block_young()`；
- 只要 `LRU` 长度 **小于** `BUF_LRU_OLD_MIN_LEN(512)`，`old == true` 的页也会被 `UT_LIST_ADD_FIRST` 插到表头——此时还没有 midpoint 的概念，所有页都视为 New；
- 当 LRU 长度恰好达到 512 时调用 `buf_LRU_old_init()`（[buf0lru.cc:712-734](storage/innobase/buf/buf0lru.cc#L712-L734)）：先把整条链表的 `old` 全置 true，`LRU_old = 链表头`、`LRU_old_len = 512`，再调 `buf_LRU_old_adjust_len()` 把分界点移到目标位置；
- 长度超过 512 后，每插入一个页都要 `buf_LRU_old_adjust_len()` 校准边界，`LRU_old` 始终指向 Old 区的第一个 Page（`UNIV_LRU_DEBUG` 断言：`LRU_old->old == true`，其前驱 `old == false`，后继 `old == true`，[buf0lru.cc:667-675](storage/innobase/buf/buf0lru.cc#L667-L675)）。

#### 2. 目标 Old 区长度：calculate_desired_LRU_old_size

> **一句话看懂**：目标 Old 区长度 = `min(LRU 长度 × 378/1024, LRU 长度 - 25)`，同时保证 New 区至少留 25 个位置。

```cpp
// [buf0lru.cc:644-650] 逐字
static size_t calculate_desired_LRU_old_size(const buf_pool_t *buf_pool) {
  return std::min(UT_LIST_GET_LEN(buf_pool->LRU) *
                      static_cast<size_t>(buf_pool->LRU_old_ratio) /
                      BUF_LRU_OLD_RATIO_DIV,
                  UT_LIST_GET_LEN(buf_pool->LRU) -
                      (BUF_LRU_OLD_TOLERANCE + BUF_LRU_NON_OLD_MIN_LEN));
}
```

目标长度 = `min(LRU 总长 * LRU_old_ratio / 1024, LRU 总长 - (20 + 5))`：

- 默认 `LRU_old_ratio = 378`，目标 Old 区 ≈ 36.9%（约 3/8）；
- 第二项保证 New 区至少保留 `BUF_LRU_OLD_TOLERANCE + BUF_LRU_NON_OLD_MIN_LEN = 25` 个 Page，且 `LRU_old` 不会跑到链表头/尾两端。

#### 3. 分界点调整：buf_LRU_old_adjust_len

> **一句话看懂**：只有 Old 区长度偏出“目标 ± 20”时才挪 `LRU_old`：短了往头部扩一格，长了往后收一格，直到回到容忍带。

```cpp
// [buf0lru.cc:677-706] 节选：按容忍带移动 LRU_old
  old_len = buf_pool->LRU_old_len;
  new_len = calculate_desired_LRU_old_size(buf_pool);

  for (;;) {
    buf_page_t *LRU_old = buf_pool->LRU_old;
    ...
    if (old_len + BUF_LRU_OLD_TOLERANCE < new_len) {
      // Old 区太短：把边界向头部方向移动一格，新纳入的页标记为 old
      buf_pool->LRU_old = LRU_old = UT_LIST_GET_PREV(LRU, LRU_old);
      old_len = ++buf_pool->LRU_old_len;
      buf_page_set_old(LRU_old, true);
    } else if (old_len > new_len + BUF_LRU_OLD_TOLERANCE) {
      // Old 区太长：原 LRU_old 页变为 non-old，边界指针后移一格
      buf_pool->LRU_old = UT_LIST_GET_NEXT(LRU, LRU_old);
      old_len = --buf_pool->LRU_old_len;
      buf_page_set_old(LRU_old, false);
    } else {
      return;   // 落入容忍带 [new_len - 20, new_len + 20]
    }
  }
```

- 调整是**循环多格移动**直到 `old_len` 进入 `[new_len - Tolerance, new_len + Tolerance]`；
- 只有 `old_len + Tolerance < new_len` 或 `old_len > new_len + Tolerance` 时才移动，因此日常增删一两个 Page 不会频繁改边界；
- `LRU_old` 指向的 Page 的 `old` 位一定为 true；移动后由 `buf_page_set_old()` 维护该位。

#### 4. 从 LRU 移除：buf_LRU_remove_block

> **一句话看懂**：移除前先调整 hazard pointer；若删的正好是 `LRU_old` 指向的页，先把边界后退一格；长度跌破 512 就清掉全部 `old` 标记、撤销分界点。

`buf_LRU_remove_block()`（[buf0lru.cc:765-831](storage/innobase/buf/buf0lru.cc#L765-L831)）在 `buf_LRU_free_page()`、`buf_LRU_make_block_young()` 等路径被调用（调用者必须持 `LRU_list_mutex`）：

1. **先调整 hazard pointer**：`buf_LRU_adjust_hp(buf_pool, bpage)` 把 `lru_hp`、`lru_scan_itr`、`single_scan_itr` 从即将被移除的 bpage 上挪开（[buf0lru.cc:757-761](storage/innobase/buf/buf0lru.cc#L757-L761)）；
2. 若 `bpage == buf_pool->LRU_old`：**先把 `LRU_old` 后退到前驱页**（`prev_bpage`），把它标记为 old 且 `LRU_old_len++`（保证 midpoint 不悬空；稍后如果 bpage 本身是 old 还会 `--`，[buf0lru.cc:781-797](storage/innobase/buf/buf0lru.cc#L781-L797)）；
3. `UT_LIST_REMOVE(buf_pool->LRU, bpage)`，`stat.LRU_bytes -= size.physical()`，如果是压缩页还要从 `unzip_LRU` 摘除；
4. 若移除后 `LRU 长度 < BUF_LRU_OLD_MIN_LEN`：把所有页的 `old` 清为 false，`LRU_old = nullptr`、`LRU_old_len = 0`，直接返回（midpoint 被撤销）；
5. 否则若被移除的 bpage 原本是 old，`LRU_old_len--`；
6. 调用 `buf_LRU_old_adjust_len()` 重新校准边界。

`buf_LRU_make_block_young()`（[buf0lru.cc:932-943](storage/innobase/buf/buf0lru.cc#L932-L943)）就是“`buf_LRU_remove_block(bpage)` + `buf_LRU_add_block_low(bpage, false)`”，如果是 old 页升 young 会累加 `stat.n_pages_made_young`；`buf_LRU_make_block_old()` 则是 remove + add(true)（[buf0lru.cc:947-954](storage/innobase/buf/buf0lru.cc#L947-L954)）。

### 何时把 Page 移到 Header（make young）

> **一句话看懂**：一个页被访问时，不一定马上移到链表头——**Old 区页**要等“距首次访问满 `old_blocks_time`”，**非 Old 区页**要等它离上次在头部已过去约 1/6 池大小的淘汰量。两个门槛都是为了“别折腾”：既防 Scan 污染，又省着抢 LRU 锁。
>
> **分工**：`buf_page_peek_if_too_old()` 回答“该不该升级”，`buf_page_peek_if_young()` 回答“是不是还在头部附近、不用动”。

前文已看到 `Buf_fetch<T>::single_page()` 在返回前会调用 `buf_page_make_young_if_needed(&block->page)`（除非模式为 `PEEK_IF_IN_POOL`/`SCAN`）。判断函数就两个：`buf_page_peek_if_too_old()` 与 `buf_page_peek_if_young()`。

#### 1. buf_page_peek_if_too_old：是否“太老应该变 young”

> **一句话看懂**：这是 make young 的总开关：Old 区页看 `old_blocks_time` 是否已满；其余页看 `peek_if_young` 是否已漂远；还没开始淘汰（`freed_page_clock == 0`）时一律不动。

```cpp
// [buf0buf.ic:180-203] 逐字（注释从略）
static inline bool buf_page_peek_if_too_old(const buf_page_t *bpage) {
  buf_pool_t *buf_pool = buf_pool_from_bpage(bpage);

  if (buf_pool->freed_page_clock == 0) {
    /* 还没发生过淘汰（预热阶段或纯内存负载）：不更新统计，不移动 LRU */
    return false;
  } else if (get_buf_LRU_old_threshold() != std::chrono::seconds::zero() &&
             bpage->old) {
    const auto access_time = buf_page_is_accessed(bpage);

    if (access_time != std::chrono::steady_clock::time_point{} &&
        (std::chrono::steady_clock::now() - access_time) >=
            get_buf_LRU_old_threshold()) {
      return true;
    }

    buf_pool->stat.n_pages_not_made_young++;
    return false;
  } else {
    return (!buf_page_peek_if_young(bpage));
  }
}
```

注意函数名是历史遗留：`buf_page_peek_if_too_old()` 返回 true 表示“**应该把这个 Page 移到 LRU 头部（make young）**”。它分三种情况：

1. **`freed_page_clock == 0`**：Buffer Pool 还没淘汰过任何页（淘汰计数从 0 开始，第一次从 LRU 移除时才自增到 1），此时既不做统计也不移动 LRU，直接返回 false；这对应预热期或纯内存工作负载；
2. **配置了 `innodb_old_blocks_time` 且 `bpage->old == true`（在 Old 区）**：
   - 读取 `access_time`（首次访问时间）；若非空且 `now - access_time >= innodb_old_blocks_time` → 返回 true（允许升 young）；
   - 否则返回 false，并累加 `stat.n_pages_not_made_young`（表明“被拦下了”）；
   - 这就是“大 Scan 中读入 Old 区、紧接着再次访问也不准立刻变 young”的机制：必须从首次访问起满 `old_blocks_time` 才能升级，所以 Scan 页只能有限地污染大约 3/8 的 Old 区；
   - 若 `innodb_old_blocks_time == 0`（`get_buf_LRU_old_threshold()` 为 0）：落到第 3 条分支（等价于取消时间门槛）；
3. **其它情况**（`old_blocks_time == 0` 或 Page 不在 Old 区）：返回 `!buf_page_peek_if_young(bpage)` —— 只要 Page 已经不再“年轻”，就建议移到头部。

#### 2. buf_page_peek_if_young：Page 是否仍在 MRU 端附近

> **一句话看懂**：靠 `freed_page_clock` 差值判断：该页上次放到头部后，池里累计移除的页数如果还不到 `curr_size × (1024-ratio) / 4096`（约 1/6 池），就认为它还“年轻”、不用挪。

```cpp
// [buf0buf.ic:168-172] 逐字
  return ((buf_pool->freed_page_clock & ((1UL << 31) - 1)) <
          ((ulint)bpage->freed_page_clock +
           (buf_pool->curr_size *
            (BUF_LRU_OLD_RATIO_DIV - buf_pool->LRU_old_ratio) /
            (BUF_LRU_OLD_RATIO_DIV * 4))));
```

判定量为 **距该页上次被放到 LRU 头部之后，池中累计移除的 Page 数**：

- `buf_pool->freed_page_clock` 每次从 LRU 移除一个 Page 加 1（[buf0lru.cc:1315](storage/innobase/buf/buf0lru.cc#L1315)）；
- 当一个页被放到 LRU 头部时，它的 `bpage->freed_page_clock` 被记为当时池的 `freed_page_clock`（`buf_LRU_add_block_low` 的 head 分支，[buf0lru.cc:873](storage/innobase/buf/buf0lru.cc#L873)）；
- 阈值 = `curr_size * (1024 - LRU_old_ratio) / (1024 * 4)`，默认 `ratio = 378` 时约等于 `0.1577 * curr_size ≈ curr_size / 6.3`（原文所说“距离 Header 超过约 1/6 池大小”）；以 Page 数为单位，而不是链表节点位置。

因此：

- 如果 `(freed_page_clock & 2^31-1) < bpage->freed_page_clock + 阈值`：认为该页还“年轻”（近期刚在头部出现过，离头部不远），`peek_if_young` 返回 true，`peek_if_too_old` 返回 false —— **不移动**，避免一个极热的 Page 每次访问都去抢 `LRU_list_mutex` 并把自己重新插到表头；
- 否则认为已漂到约 1/6 池大小之外，应该重新移到头部；
- 这里对 `freed_page_clock` 做了 `& ((1UL << 31) - 1)` 的掩码处理（注释提示 `freed_page_clock` 可能 4 亿回绕，且 `bpage->freed_page_clock` 是 31 位），属于启发式容忍。

#### 3. 决策汇总

> **一句话看懂**：把上面的判断串成一棵决策树：SCAN 类跳过 → 没淘汰过不动 → Old 页看时间 → 其余看是否年轻；只有确实“该升”才去拿 `LRU_list_mutex` 移到头部。

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 30, "rankSpacing": 44}}}%%
flowchart TD
    A(["single_page() 访问 block"]) --> B["首次访问? 是则写 access_time"]
    B --> C{"mode 是 PEEK_IF_IN_POOL / SCAN?"}
    C -->|是| Z["不移动"]
    C -->|否| D{"freed_page_clock == 0?<br/>（还没淘汰过任何页）"}
    D -->|是| Z
    D -->|否| E{"old_blocks_time != 0<br/>且 bpage->old?"}
    E -->|是| F{"now - access_time >=<br/>old_blocks_time?"}
    F -->|是| Y["buf_page_make_young()"]
    F -->|否| N["n_pages_not_made_young++<br/>留在 Old 区，不移动"]
    E -->|否| G{"buf_page_peek_if_young()?"}
    G -->|"是（仍年轻）"| Z
    G -->|"否（已漂远）"| Y
    Y --> H["LRU_list_mutex → buf_LRU_make_block_young()<br/>移到头部并刷新 freed_page_clock"]
    classDef cEntry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cProc fill:#F5F7FA,stroke:#607D8B,stroke-width:1px,color:#263238;
    classDef cDecision fill:#FFFDE7,stroke:#F9A825,stroke-width:1.5px,color:#795548;
    classDef cOk fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20;
    classDef cSkip fill:#ECEFF1,stroke:#607D8B,stroke-width:1px,color:#455A64;
    classDef cWait fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100;
    class A cEntry;
    class B,H cProc;
    class C,D,E,F,G cDecision;
    class Y cOk;
    class Z cSkip;
    class N cWait;
```

- `PEEK_IF_IN_POOL` / `SCAN` 直接跳过 make young（[buf0buf.cc:4424-4428](storage/innobase/buf/buf0buf.cc#L4424-L4428)）；
- `buf_page_make_young()` 会 `mutex_enter(&buf_pool->LRU_list_mutex)` → `buf_LRU_make_block_young()` → 放锁（[buf0buf.cc:3180-3190](storage/innobase/buf/buf0buf.cc#L3180-L3190)）；
- 若该页原本在 Old 区，`n_pages_made_young` 在 `buf_LRU_make_block_young()` 中累加（[buf0lru.cc:937-939](storage/innobase/buf/buf0lru.cc#L937-L939)）。

### 数值示例

> **一句话看懂**：用三组示意数字把公式落地：10,000 页的 LRU 怎样算 Old 区目标（3691 ± 20）、1024 页的池子怎样算出“年轻”阈值（161 次移除）、以及 `old_blocks_time=1000ms` 如何拦住大 Scan 中的二次访问。看懂例子，公式就不用死背了。

以下数值均为**示意值**，用来说明公式如何算。

**例 1：`LRU_old` 目标长度与容忍带**

假设某实例 LRU 当前长度 10,000 页、`innodb_old_blocks_pct = 37`（`LRU_old_ratio = 378`）：

- 目标 Old 长度 `new_len = min(10000 * 378 / 1024, 10000 - 25) = min(3691, 9975) = 3691`；
- 容忍带 `[3691 - 20, 3691 + 20] = [3671, 3711]`；
- 若某次插入后 `old_len = 3660`：`3660 + 20 = 3680 < 3691` → 把 `LRU_old` 向头部移一格（`UT_LIST_GET_PREV`），`old_len = 3661` 并置该页 `old = true`；循环直到不满足条件（最终落在 3671）；
- 若某次删除后 `old_len = 3715`：`3715 > 3691 + 20 = 3711` → `LRU_old = UT_LIST_GET_NEXT(...)`，`old_len = 3714`，原 `old` 边界页置 `old = false`；直到 `old_len == 3711` 停下。

**例 2：`buf_page_peek_if_young` 与 make young**

假设某实例 `curr_size = 1024` 页、`LRU_old_ratio = 378`（默认）：

- 阈值 = `1024 * (1024 - 378) / (1024 * 4) = 1024 * 646 / 4096 = 161`（整除）；
- 当前 `buf_pool->freed_page_clock = 5000`：
  - 页 P 的 `freed_page_clock = 4900`：`5000 < 4900 + 161 = 5061` → `peek_if_young(P) == true` → 仍视为年轻，**不移动**；
  - 页 Q 的 `freed_page_clock = 4500`：`5000 < 4500 + 161 = 4661` 为假 → 不再年轻；若 Q 不是 Old 页（或 `old_blocks_time == 0`）则 `peek_if_too_old(Q) == true` → 移到 LRU 头部，头部插入后 Q 的 `freed_page_clock` 刷新为 5000。

**例 3：`innodb_old_blocks_time` 拦截**

`innodb_old_blocks_time = 1000ms`。大 Scan 开始，页 P 在 t=0 从磁盘读入，插入 Old 区、`access_time` 为空；随后 `single_page()` 首次访问 P，把 `access_time` 记为 `t=5ms`：

- Scan 过程中再次访问 P（比如 t=300ms）：`now - access_time = 295ms < 1000ms` → `peek_if_too_old(P) == false`，且 `n_pages_not_made_young++`，P 留在 Old 区；
- 之后 t=1100ms 又访问 P：`now - access_time = 1095ms >= 1000ms` → 返回 true → `buf_page_make_young(P)`，进入 New 区头部；
- 注意 `access_time` 只在为空时写入（[buf0buf.cc:4412-4422](storage/innobase/buf/buf0buf.cc#L4412-L4422)），它记的是**首次访问时间**，不是最近访问时间——这正是“Scan 期间反复命中同一 Old 页也不能立刻变年轻”的原因。

### 淘汰一个 Page：buf_LRU_free_page

> **一句话看懂**：淘汰一个页分两步：**先判断能不能走**（没被借、没在 IO、而且不是要完整丢弃的脏页），**再从 LRU 和 Hash 里摘掉**，最后把空槽还给 Free List。脏页不能直接扔，只有 stale 页例外。

`buf_LRU_free_page(bpage, zip)`（[buf0lru.cc:956-1203](storage/innobase/buf/buf0lru.cc#L956-L1203)）负责把一个页从 LRU、`page_hash` 中摘除并归还 Free List。入参 `zip`：`true` 表示“连压缩页数据一起释放”（普通 LRU 淘汰、`buf_LRU_free_from_common_LRU_list()` 用），`false` 表示只释放解压 frame、保留压缩描述符（`unzip_LRU` 淘汰路径用）。

前置条件（源码断言）：调用者持有 **`LRU_list_mutex` 与 `block_mutex`**，bpage 在 LRU 上且 `buf_page_in_file()`。

#### 1. 可回收性与脏页判定

> **一句话看懂**：先问三个问题：有没有被借/正在 IO？是不是要完整释放的脏页？是不是压缩脏页描述符？都通过才进入加锁摘除阶段。

```cpp
// [buf0lru.cc:961-1019] 节选（有省略）：核心检查
  ut_ad(bpage->in_LRU_list);
  ut_ad(mutex_own(&buf_pool->LRU_list_mutex));
  ut_ad(mutex_own(block_mutex));
  ut_ad(buf_page_in_file(bpage));

  if (!buf_page_can_relocate(bpage)) {
    /* buf_fix_count != 0 或 io_fix != BUF_IO_NONE：不可回收 */
    return (false);
  }

  buf_page_t *b{};
  auto is_dirty = bpage->is_dirty();

  if (zip || bpage->zip.data == nullptr) {
    /* 完整释放：脏页不能丢弃 */
    if (is_dirty) {
      return (false);
    }
  } else if (is_dirty && buf_page_get_state(bpage) != BUF_BLOCK_FILE_PAGE) {
    ut_ad(buf_page_get_state(bpage) == BUF_BLOCK_ZIP_DIRTY);
    return (false);
  } else if (buf_page_get_state(bpage) == BUF_BLOCK_FILE_PAGE) {
    b = buf_page_alloc_descriptor();   // 为“只释放 frame、保留压缩数据”准备副本
    ut_a(b);
  }

  mutex_exit(block_mutex);                              // 先放 block mutex
  rw_lock_x_lock(hash_lock, UT_LOCATION_HERE);          // 保持 LRU mutex，拿 hash X 锁
  mutex_enter(block_mutex);                             // 再重拿 block mutex
  is_dirty = bpage->is_dirty();
  if (!buf_page_can_relocate(bpage) ||
      ((zip || bpage->zip.data == nullptr) && is_dirty)) {
    ...
    return (false);                                     // 重检失败：回滚释放
  }
  ...
```

规则非常关键：

- **被 FIX（`buf_fix_count > 0`）或正在 IO（`io_fix != BUF_IO_NONE`）的页不可回收**；
- **脏页不可直接丢弃**（`zip || zip.data == nullptr` 且 `is_dirty()` 直接返回 false）；只有 stale 页允许在脏状态下被丢弃（`buf_page_free_stale()` 会先 `buf_flush_remove(bpage)` 摘掉 flush list，[buf0buf.cc:5429-5460](storage/innobase/buf/buf0buf.cc#L5429-L5460)）；
- **为什么先放 `block_mutex` 再拿 `hash_lock`**：调用者原本同时持 `LRU_list_mutex` 与 `block_mutex`；按 Latch Order，获取顺序必须是高 level 先：`LRU_list_mutex` → `page_hash` → `block_mutex`；不能持低 level 的 `block_mutex` 去拿高 level 的 `page_hash` X 锁，所以先放 `block_mutex`，在仍持 `LRU_list_mutex` 的情况下获取 `hash_lock` X 锁，再重新进入 `block_mutex`（详见[死锁避免](#死锁避免latch-order)）。

#### 2. 摘除并回收：buf_LRU_block_remove_hashed

> **一句话看懂**：从 LRU 摘除并 `freed_page_clock++`，从 `page_hash` 删除，通知持久化层，把状态置 `REMOVE_HASH`；`FILE_PAGE` 返回 true 继续回收，压缩页描述符直接释放并返回 false。

若 `b != nullptr`（仅释放解压 frame 的场景），先把原 `buf_page_t` 内容复制一份到 `b`（[buf0lru.cc:1033-1035](storage/innobase/buf/buf0lru.cc#L1033-L1035)），随后调用 `buf_LRU_block_remove_hashed(bpage, zip, /*ignore_content=*/false)`（[buf0lru.cc:1297-1524](storage/innobase/buf/buf0lru.cc#L1297-L1524)）：

1. **从 LRU 移除**：`buf_LRU_remove_block(bpage)`，并执行 `buf_pool->freed_page_clock += 1`（[buf0lru.cc:1313-1315](storage/innobase/buf/buf0lru.cc#L1313-L1315)）；
2. 按状态做清理：`FILE_PAGE` 时 `buf_block_modify_clock_inc()`（让乐观游标失效）并检查压缩页类型；`ZIP_PAGE` 断言干净；
3. 校验 `bpage` 确实是 `page_hash` 中该 key 的节点，然后 **`HASH_DELETE` 从 `page_hash` 删除**（[buf0lru.cc:1412-1438](storage/innobase/buf/buf0lru.cc#L1412-L1438)），并通知持久化层：`pages_persistence->page_is_to_be_evicted(space, page_no, newest_lsn)`（[buf0lru.cc:1440-1443](storage/innobase/buf/buf0lru.cc#L1440-L1443)）；
4. 分支：
   - `BUF_BLOCK_ZIP_PAGE`：释放 buddy 压缩数据、释放描述符、解锁并返回 **false**（表示不需要调用方再做 free-list 回收；调用方会释放 `LRU_list_mutex` 并返回 true）；
   - `BUF_BLOCK_FILE_PAGE`：把 frame 中 `FIL_PAGE_OFFSET` 与 `FIL_PAGE_ARCH_LOG_NO_OR_SPACE_ID` 写成 `0xff` 使旧页内容不可被误认；状态置 `BUF_BLOCK_REMOVE_HASH`；解锁 `hash_lock` 与 `block_mutex`（`LRU_list_mutex` 仍由调用方持有）；如果 `zip && zip.data != nullptr` 则释放压缩数据；返回 **true**（调用方继续走 free-list 回收）。

> 此时 `LRU_list_mutex` 交回调用方，而 `block_mutex` 与 `hash_lock` 已在函数内释放（[buf0lru.cc:1048-1052](storage/innobase/buf/buf0lru.cc#L1048-L1052)）。

#### 3. 仅释放解压 frame 时重新挂回压缩描述符

> **一句话看懂**：如果只是想腾出解压后的 16KB frame（`zip=false`、`b != nullptr`），就把压缩描述符 `b` 放回哈希和 LRU 的原位置，脏页还要迁移 flush_list 节点。

若 `b != nullptr`（原页是带解压 frame 的压缩页，本次 `zip == false`）：调用方在仍持 `LRU_list_mutex` 时把 `b` 重新插入 `page_hash` 与 LRU 原位置（`UT_LIST_INSERT_AFTER(LRU, prev_b, b)`），状态 `BUF_BLOCK_ZIP_PAGE` 或 `BUF_BLOCK_ZIP_DIRTY`，并校正 `LRU_old_len`；若是脏页调用 `buf_flush_relocate_on_flush_list(bpage, b)` 迁移 flush list 节点；随后把 `b` 标记 sticky（`BUF_IO_PIN`），原 `bpage->zip.data = nullptr` 并恢复 size 为未压缩（[buf0lru.cc:1061-1161](storage/innobase/buf/buf0lru.cc#L1061-L1161)）。这部分是压缩页专属路径，细节从略。

#### 4. 释放 frame、清 AHI、回 Free List

> **一句话看懂**：释放 LRU 锁后清掉 AHI 索引项，最终把块状态改成 `NOT_USED`，挂到 `free`（缩容时是 `withdraw`）链表，完成回收。

1. 释放 `LRU_list_mutex` 后，先在无 list 锁的情况下调用 `btr_search_drop_page_hash_index((buf_block_t *)bpage, true)` 移除 AHI 中指向该页 frame 的索引项（[buf0lru.cc:1163-1172](storage/innobase/buf/buf0lru.cc#L1163-L1172)）；
2. 若有 `b`，在不持锁时计算压缩页校验和并写回；随后在 `zip_mutex` 下 `buf_page_unset_sticky(b)`；
3. `buf_LRU_block_free_hashed_page((buf_block_t *)bpage)` → 状态置 `BUF_BLOCK_MEMORY` 后调用 `buf_LRU_block_free_non_file_page()`（[buf0lru.cc:1526-1530](storage/innobase/buf/buf0lru.cc#L1526-L1530)、[buf0lru.cc:1207-1274](storage/innobase/buf/buf0lru.cc#L1207-L1274)）：
   - 调试版 memset frame 为 0，并在 frame 起始写 `FIL_PAGE_OFFSET = FIL_NULL`、`FIL_PAGE_SPACE_ID = SPACE_UNKNOWN`（避免复用旧页内存时被误认为同一文件页）；
   - 如还有 `zip.data` 则归还 buddy 分配器；
   - `buf_page_prepare_for_free(&block->page)` → `bpage->reset_page_id()`（释放对 `fil_space_t` 的引用并清空 `id/version`，[buf0buf.h:2758-2761](storage/innobase/include/buf0buf.h#L2758-L2761)）；
   - `buf_block_set_state(block, BUF_BLOCK_NOT_USED)`，在 `free_list_mutex` 下加到 `free` 链表头（若处于缩容阶段、且该块属于要裁掉的 Chunk，则加到 `withdraw` 链表，[buf0lru.cc:1258-1273](storage/innobase/buf/buf0lru.cc#L1258-L1273)）；
4. `buf_LRU_free_page()` 返回 true。

整体决策流：

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 30, "rankSpacing": 44}}}%%
flowchart TD
    A(["buf_LRU_free_page(bpage, zip)<br/>已持 LRU_list_mutex + block_mutex"]) --> B{"buf_page_can_relocate()?<br/>io_fix 为空 且 buf_fix_count == 0"}
    B -->|否| FAIL["return false<br/>（调用方放 block mutex）"]
    B -->|是| C{"需要完整释放<br/>且页是脏页?"}
    C -->|是| FAIL
    C -->|否| D{"脏页但 state != FILE_PAGE?"}
    D -->|"是（ZIP_DIRTY）"| FAIL
    D -->|否| E["若是 FILE_PAGE 且仅释放 frame<br/>先分配副本 b"]
    E --> F["放 block mutex → 拿 page_hash X 锁<br/>→ 重拿 block mutex 并复核"]
    F --> G{"复核通过?"}
    G -->|否| FAIL2["释放 hash/mutex，回收 b<br/>return false"]
    G -->|是| H["buf_LRU_block_remove_hashed()<br/>LRU 移除、freed_page_clock++<br/>HASH_DELETE、state = REMOVE_HASH"]
    H --> I{"b != nullptr?<br/>（保留压缩描述符）"}
    I -->|是| J["b 重新插入 page_hash / LRU 原位<br/>迁移 flush_list 节点、设置 sticky"]
    I -->|否| K["btr_search_drop_page_hash_index()<br/>移除 AHI 索引项"]
    J --> K
    K --> L["buf_LRU_block_free_hashed_page()<br/>state: MEMORY → NOT_USED<br/>加入 free / withdraw 链表"]
    L --> M(["return true"])
    classDef cEntry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cProc fill:#F5F7FA,stroke:#607D8B,stroke-width:1px,color:#263238;
    classDef cDecision fill:#FFFDE7,stroke:#F9A825,stroke-width:1.5px,color:#795548;
    classDef cFail fill:#FFEBEE,stroke:#C62828,stroke-width:1.5px,color:#B71C1C;
    classDef cLock fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C;
    classDef cStore fill:#ECEFF1,stroke:#455A64,stroke-width:1.5px,color:#263238;
    classDef cOk fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px,color:#1B5E20;
    class A cEntry;
    class B,C,D,G,I cDecision;
    class E,F,H,K cProc;
    class J cLock;
    class L cStore;
    class FAIL,FAIL2 cFail;
    class M cOk;
```

> **本章人话小结**
> - 两段式 LRU：新页进 Old 区，`LRU_old` 分界点维持在约 3/8（±20 容差），LRU 长度 ≥ 512 才启用。
> - 升级（make young）有两道门槛：Old 区页要过 `old_blocks_time`；非 Old 页要远离头部约 1/6 池大小。
> - 淘汰从尾部开始；`buf_LRU_free_page()` 只回收“未借出、无 IO、非脏（或 stale）”的页，脏页必须刷盘后才行。

---

## Flush

> **这一章用大白话讲**：页改脏后不急着写盘（WAL 保证崩溃可恢复），但迟早要写回：**mtr 提交时把脏页登记到 Flush List；Page Cleaner 周期性算“这轮刷多少页”；刷的时候先把 Redo 落盘（WAL），再写页并清脏。**
>
> **一句话区分三张清单**：Flush List 按“最早变脏的日志号（oldest_lsn）”排队；LRU 按“最近使用”排队；Free List 是空位。

Buffer Pool 中被修改过的 Page 称为**脏页**，最终必须写回磁盘，这就是 Buffer Pool 的 Flush 过程。脏页除了在 LRU List 上，还被插入到 Flush List；Flush List 上的 Page **大体**按 `oldest_modification` 升序排列，但因为并发插入的原因，允许在 `buf_flush_list_added->order_lag()` 的窗口内存在乱序（checkpoint 计算会扣掉这个窗口，见 [Flush List 顺序与 Checkpoint](#flush-list-顺序与-checkpoint)）。本章依次回答：脏页怎么产生、什么时候刷、Batch Flush 的调度与计算、单个页怎么写盘、以及刷盘后怎么收尾。

### 脏页的产生

> **一句话看懂**：一次修改让页“变脏”的瞬间，就发生在 MTR 提交时：`buf_flush_note_modification()` 把 `newest_lsn` 推到本次提交；页第一次变脏时把 `oldest_lsn` 定为本次 `start_lsn`，并把这页插到 Flush List 头部。
>
> **记住**：`oldest_lsn` 决定 checkpoint 能推进到哪；`newest_lsn` 决定写这页前 Redo 至少要持久化到哪（WAL）。

先概括原文描述的链路，再逐段对照 trunk 源码：

1. 修改者通过 `buf_page_get_gen(..., RW_X_LATCH 或 RW_SX_LATCH, ...)` 取得 Page 并加排他/共享排他 Latch；
2. 修改 `block->frame` 内容的同时，把对应的 Redo Record 写入 mtr 私有的 log buffer（`mtr_t::m_log`）；
3. `mtr_commit()` 把私有 Redo 拷贝到全局日志系统，并得到本 MTR 的 `[start_lsn, end_lsn)`；
4. 遍历 mtr memo 中被修改过的每个 Page，调用 `buf_flush_note_modification(block, start_lsn, end_lsn, observer)`：更新 `newest_modification`，若是首次变脏则设置 `oldest_modification = start_lsn` 并把页插入 Flush List。

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px", "actorBkg": "#E3F2FD", "actorBorder": "#1565C0", "actorTextColor": "#0D47A1", "signalColor": "#455A64", "signalTextColor": "#263238", "labelBoxBkgColor": "#FFF8E1", "labelBoxBorderColor": "#F9A825", "noteBkgColor": "#FFFDE7", "noteBorderColor": "#F9A825", "noteTextColor": "#5D4037"}, "sequence": {"mirrorActors": false, "actorMargin": 30, "messageMargin": 30}}}%%
sequenceDiagram
    autonumber
    participant U as 用户线程（修改者）
    participant M as mtr_t（m_memo + m_log）
    participant R as 日志系统 ib::redo::handler
    participant P as Pages_persistence
    participant FL as flush_list
    participant ADD as buf_flush_list_added
    rect rgb(232, 245, 233)
    Note over U,FL: ① 取页并修改：持 X latch，把 Redo 写进 mtr 私有日志
    U->>M: buf_page_get_gen(..., RW_X_LATCH)
    M-->>U: block 记入 m_memo；buf_fix_count++、block->lock X
    U->>M: 修改 frame + mlog_write_*
    end
    rect rgb(255, 243, 224)
    Note over U,ADD: ② mtr_commit：先写 Redo，再登记脏页
    U->>M: mtr_commit()
    M->>R: prepare_write() / write()<br/>write_mtr() → [start_lsn, end_lsn)
    M->>P: mtr_has_dirtied_pages(start, end, observer, iterator)
    P->>ADD: wait_to_add(start_lsn)
    loop 逆序遍历 m_memo 中的脏页
        P->>P: buf_flush_note_modification()
        Note over P: 首次变脏：oldest_lsn = start_lsn
        P->>FL: UT_LIST_ADD_FIRST(flush_list, &block->page)
    end
    P->>ADD: report_added(start_lsn, end_lsn)
    end
    rect rgb(243, 229, 245)
    Note over M: ③ 最后才释放 Latch 与 fix
    M->>M: release_all() → buf_page_release_latch() → buf_block_unfix()
    end
```

#### 1. MTR 提交时的脏页登记：mtr_has_dirtied_pages

> **一句话看懂**：MTR 写完 Redo 后，遍历 memo 里的脏页：先 `wait_to_add(start_lsn)`，逐页调 `buf_flush_note_modification()`，全部插完后才 `report_added()`。

`mtr_t::Command::execute()` 在写完 Redo 后，通过 `Pages_persistence::mtr_has_dirtied_pages()`（[fil0innodb_pages_persistence.cc:91-116](storage/innobase/fil/fil0innodb_pages_persistence.cc#L91-L116)）登记脏页：

```cpp
// [fil0innodb_pages_persistence.cc:95-115] 节选
  const auto note_modification = [=](buf_block_t *block) {
    if (buf_page_get_state(&block->page) != BUF_BLOCK_MEMORY) {
      buf_flush_note_modification(block, start_lsn, end_lsn, observer);
    }
  };
  if (start_lsn != 0) {
    ut_a(observer == nullptr);
    ut_a(start_lsn < end_lsn);
    buf_flush_list_added->wait_to_add(start_lsn);

    DEBUG_SYNC_C("mtr_redo_before_add_dirty_blocks");

    iterate_over_dirty_pages(&note_modification);

    buf_flush_list_added->report_added(start_lsn, end_lsn);
  } else {
    ut_a(end_lsn == start_lsn);
    DEBUG_SYNC_C("mtr_noredo_before_add_dirty_blocks");

    iterate_over_dirty_pages(&note_modification);
  }
```

- `iterate_over_dirty_pages` 由 `execute()` 传入，内部用 `Process_dirty_blocks` 逆序遍历 `m_memo`（[mtr0mtr.cc:331-357](storage/innobase/mtr/mtr0mtr.cc#L331-L357)）：`MTR_MEMO_PAGE_X_FIX` / `MTR_MEMO_PAGE_SX_FIX` 的槽位一定被视为脏页；`MTR_MEMO_BUF_FIX` 且 `made_dirty_with_no_latch == true` 的也算脏页（消费后清零该标志）。这意味着对页的“修改”语义由 mtr 的持锁类型决定：拿 X/SX latch 即视为可能修改过；
- 有 Redo 的普通 mtr：`start_lsn != 0`，先 `wait_to_add(start_lsn)` 等待 Ring Buffer 窗口可用，遍历所有脏页插入 Flush List，**所有页都插入之后**才 `report_added(start_lsn, end_lsn)`；
- no-redo 的 mtr（如临时表页、MTR_LOG_NO_REDO，`start_lsn == 0`）：只遍历插入 Flush List，不向 `buf_flush_list_added` 报告；
- `BUF_BLOCK_MEMORY` 状态的主存对象不是文件页，不登记。

#### 2. buf_flush_note_modification：更新 LSN、必要时插入 Flush List

> **一句话看懂**：每次提交把 `newest_lsn` 推到 `end_lsn`；只有从干净变脏的那一刻才设置 `oldest_lsn` 并插入 Flush List 头部。

`buf_flush_note_modification()` 是内联函数（[buf0flu.ic:57-116](storage/innobase/include/buf0flu.ic#L57-L116)）：

```cpp
// [buf0flu.ic:80-109] 节选（有省略）：mtr commit 时为每个被修改块登记 LSN
  buf_page_mutex_enter(block);

  if (end_lsn != 0) {
    ut_ad(block->page.get_newest_lsn() <= end_lsn);
    block->page.set_newest_lsn(end_lsn);   // newest 总是推进到本次 mtr 的 end_lsn
  } else {
    /* no-redo mtr：不在这里改 newest，由 note_oldest_modification 处理 */
  }

  if (observer != nullptr) {
    block->page.set_flush_observer(observer);
  } else {
    block->page.reset_flush_observer();
  }

  if (!block->page.is_dirty()) {
    // 干净 -> 脏：首次修改，设置 oldest 并插入 flush_list
    buf_flush_note_oldest_modification(buf_pool, block, start_lsn);
  } else if (start_lsn != 0) {
    // 已经脏：oldest 保持第一次修改的 start_lsn，只断言不倒退
    ut_ad(block->page.get_oldest_lsn() <= start_lsn);
  }

  buf_page_mutex_exit(block);

  srv_stats.buf_pool_write_requests.inc();
```

要点：

- **`newest_modification` 每次有 Redo 的修改都更新为本次 mtr 的 `end_lsn`**；
- **`oldest_modification` 只在页从干净变脏（`is_dirty()` 为 false，即 `oldest_lsn == 0`）时设置一次为 `start_lsn`**，之后同一脏周期内的修改不再改变它；
- 函数末尾的注释（[buf0flu.ic:110-115](storage/innobase/include/buf0flu.ic#L110-L115)）解释了为什么这里不能直接向 `buf_flush_list_added` 报告：同一 mtr 的多个页共享同一个 `[start_lsn, end_lsn)` 区间，只有等所有页都插入 Flush List 之后，mtr commit 才能调用 `report_added()`；
- 保护情况：整个更新过程持有 **block mutex**；`oldest_modification` 的写入还会在 `buf_flush_note_oldest_modification()` 中持有 `flush_list_mutex`（注释见 [buf0buf.h:1639-1648](storage/innobase/include/buf0buf.h#L1639-L1648)）。

#### 3. buf_flush_note_oldest_modification：首次变脏与无 Redo 页借 LSN

> **一句话看懂**：首次变脏：加 `flush_list_mutex`、必要时给 no-redo 页借一个 LSN、设 `oldest_lsn`，再插入 Flush List。

`buf_flush_note_oldest_modification()`（[buf0flu.cc:410-474](storage/innobase/buf/buf0flu.cc#L410-L474)）在持有 block mutex 的情况下被调用（入口 `ut_ad(mutex_own(buf_page_get_mutex(&block->page)))`）：

```cpp
// [buf0flu.cc:415-473] 节选（有省略）
  buf_flush_list_mutex_enter(buf_pool);
  ...
  if (start_lsn == 0) {
    /* no-redo dirtied page：借一个 LSN */
    start_lsn = buf_flush_borrow_lsn(buf_pool);
    ...
    block->page.set_newest_lsn(
        srv_force_recovery < SRV_FORCE_NO_LOG_REDO
            ? std::max(start_lsn,
                       ib::redo::handler->peek_first_nonpersisted_lsn())
            : start_lsn);
  }
  ...
  block->page.set_oldest_lsn(start_lsn);
  pages_persistence->page_became_dirty(block);
  buf_flush_list_mutex_exit(buf_pool);
```

- **无 Redo 的脏页（`start_lsn == 0`）**：调用 `buf_flush_borrow_lsn()`（[buf0flu.cc:361-383](storage/innobase/buf/buf0flu.cc#L361-L383)）借一个 LSN 作为 `oldest_modification`：
  - Flush List 非空时借**头部页的 `oldest_lsn`**；
  - Flush List 为空时借 `buf_flush_list_added->smallest_not_added_lsn()`（若小于 `LOG_START_LSN` 且处于只读模式则退回 `LOG_START_LSN + LOG_BLOCK_HDR_SIZE`）；
  - 这样该页的 LSN 不会破坏 Flush List 的宽松有序性约束，也不会导致 checkpoint 计算出错；
  - 同时把 `newest_lsn` 抬到至少 `peek_first_nonpersisted_lsn()`（非 `SRV_FORCE_NO_LOG_REDO` 时），防止一个页上次刷盘时用了更大的 LSN、这次反而用更小 LSN 刷回（相关注释在 [buf0flu.cc:434-462](storage/innobase/buf/buf0flu.cc#L434-L462)）；
- `block->page.set_oldest_lsn(start_lsn)`：写在 block mutex + `flush_list_mutex` 双重保护下（`set_oldest_lsn()` 断言持锁，[buf0buf.ic:746-753](storage/innobase/include/buf0buf.ic#L746-L753)）；
- **`pages_persistence->page_became_dirty(block)`** 的实现就是 `buf_flush_insert_into_flush_list(buf_pool_from_block(block), block)`（[fil0innodb_pages_persistence.cc:47-49](storage/innobase/fil/fil0innodb_pages_persistence.cc#L47-L49)、[buf0flu.cc:385-408](storage/innobase/buf/buf0flu.cc#L385-L408)）：

```cpp
// [buf0flu.cc:385-397] 节选（有省略）
void buf_flush_insert_into_flush_list(buf_pool_t *buf_pool,
                                      buf_block_t *block) {
  ut_ad(mutex_own(buf_page_get_mutex(&block->page)));
  ut_ad(buf_flush_list_mutex_own(buf_pool));
  ut_ad(UT_LIST_GET_FIRST(buf_pool->flush_list) == nullptr ||
        buf_flush_list_order_validate(
            UT_LIST_GET_FIRST(buf_pool->flush_list)->get_oldest_lsn(),
            block->page.get_oldest_lsn()));
  ut_ad(!block->page.in_flush_list);
  UT_LIST_ADD_FIRST(buf_pool->flush_list, &block->page);
  ut_d(block->page.in_flush_list = true);

  incr_flush_list_size_in_bytes(block, buf_pool);
  ...
```

`buf_flush_insert_into_flush_list()` 把脏页插到 `flush_list` **头部**。Flush List 的**头部是“刚变脏/最新修改”的页，尾部才是 `oldest_modification` 最小、最老的脏页**。由于多个线程并发调用，链表并不严格有序，debug 断言 `buf_flush_list_order_validate()`（[buf0flu.cc:328-336](storage/innobase/buf/buf0flu.cc#L328-L336)）只要求：若 A 比 B 更早插入链表，则 `A.oldest_lsn <= B.oldest_lsn + order_lag()`。

至此，该 Page 同时满足：`is_dirty() == true`（`oldest_modification > 0`）、挂在 `flush_list` 上、同时在 LRU 上。

#### 4. 宽松有序的窗口：Buf_flush_list_added_lsns

> **一句话看懂**：多个线程同时插脏页会小范围乱序；`buf_flush_list_added` 用环形缓冲记录已完成的 `[start, end)` 区间，把乱序限制在 `order_lag()`（默认 2MB）以内，供 checkpoint 扣减。

原文 Flush 章节提到乱序窗口是 `log_sys->recent_closed` 的容量；**trunk 中已经没有 `log.recent_closed` 缓冲区**，取而代之的是全局对象 `buf_flush_list_added`（类型 `Buf_flush_list_added_lsns`，[buf0flu.h:375-447](storage/innobase/include/buf0flu.h#L375-L447)），其注释明确写有 “Note : Earlier it was known as recent_closed buffer.”（[buf0flu.h:378](storage/innobase/include/buf0flu.h#L378)）。

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 30, "rankSpacing": 44}}}%%
flowchart LR
    subgraph T1["线程 T1：start_lsn = 100，end_lsn = 140"]
        direction LR
        A1(["mtr commit"]) --> W1["wait_to_add(100)"]
        W1 --> P1["把 T1 的脏页插入 flush_list"]
        P1 --> R1["report_added(100, 140)"]
    end
    subgraph T2["线程 T2：start_lsn = 141，end_lsn = 180"]
        direction LR
        A2(["mtr commit"]) --> W2["wait_to_add(141)"]
        W2 --> P2["把 T2 的脏页插入 flush_list"]
        P2 --> R2["report_added(141, 180)"]
    end
    R1 --> T["smallest_not_added_lsn() 推进"]
    R2 --> T
    T --> C["checkpoint 安全下界 lwm<br/>= max(checkpoint_lsn, approx - order_lag)"]
    classDef cEntry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cProc fill:#F5F7FA,stroke:#607D8B,stroke-width:1px,color:#263238;
    classDef cOk fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20;
    classDef cDirty fill:#FCE4EC,stroke:#AD1457,stroke-width:1.5px,color:#880E4F;
    classDef cFinal fill:#FFF3E0,stroke:#EF6C00,stroke-width:2px,color:#E65100;
    class A1,A2 cEntry;
    class W1,W2,P1,P2 cProc;
    class R1,R2 cOk;
    class T cDirty;
    class C cFinal;
    style T1 fill:#F5F7FA,stroke:#607D8B,stroke-width:1px,stroke-dasharray: 4 3
    style T2 fill:#F5F7FA,stroke:#607D8B,stroke-width:1px,stroke-dasharray: 4 3
```

- `Buf_flush_list_added_lsns` 内部是一个环形缓冲 `Link_buf<lsn_t> m_buf_added_lsns`（[buf0flu.h:435-437](storage/innobase/include/buf0flu.h#L435-L437)），容量 `srv_buf_flush_list_added_size`，构造时指定（[buf0flu.cc:4135-4136](storage/innobase/buf/buf0flu.cc#L4135-L4136)）；
- 系统变量 `innodb_buf_flush_list_added_size`（只读）默认值 `INNODB_BUF_FLUSH_LIST_ADDED_SIZE_DEFAULT = 2 * 1024 * 1024`（2MB，[log0constants.h:502-503](storage/innobase/include/log0constants.h#L502-L503)、[ha_innodb.cc:23007-23014](storage/innobase/handler/ha_innodb.cc#L23007-L23014)），min 为 `OS_FILE_LOG_BLOCK_SIZE`、max 1GB；
- 关键方法（[buf0flu.cc:4130-4178](storage/innobase/buf/buf0flu.cc#L4130-L4178)）：

```cpp
// [buf0flu.cc:4147-4178] 逐字
void Buf_flush_list_added_lsns::report_added(lsn_t oldest_modification,
                                             lsn_t newest_modification) {
  m_buf_added_lsns.add_link_advance_tail(oldest_modification,
                                         newest_modification);
}

uint64_t Buf_flush_list_added_lsns::order_lag() {
  ut_ad(srv_buf_flush_list_added_size == m_buf_added_lsns.capacity());
  return m_buf_added_lsns.capacity();
}

lsn_t Buf_flush_list_added_lsns::smallest_not_added_lsn() {
  m_buf_added_lsns.advance_tail();
  return m_buf_added_lsns.tail();
}

void Buf_flush_list_added_lsns::wait_to_add(lsn_t oldest_modification) {
  ut_a(log_is_data_lsn(oldest_modification));
  ut_ad(m_buf_added_lsns.tail() <= oldest_modification);

  uint64_t wait_loops = 0;

  while (!m_buf_added_lsns.has_space(oldest_modification)) {
    ++wait_loops;
    std::this_thread::sleep_for(std::chrono::microseconds(20));
  }
  ...
}
```

- **乱序是怎么来的**：T2 的 mtr 虽然 LSN 更大（141 > 100），但可能比 T1 先完成“把脏页插入 flush_list”；Flush List 头部插入，于是链表中可能出现“后 LSN 的页排在先 LSN 的页前面”。若不做限制，最老脏页的位置会被无限推迟，checkpoint 无法推进；`wait_to_add(start_lsn)` 保证一个 mtr 只能在 `start_lsn` 不大于“所有更早 LSN 的 mtr 都已完成插页”的位置时可插入，从而把乱序控制在 `order_lag()`（即 Ring Buffer 容量，默认 2MB 对应的 LSN 窗口）以内；
- **对 checkpoint 的影响**：`buf_pool_get_oldest_modification_approx()` 只看每条 Flush List 尾部附近的最小 `oldest_lsn`，在乱序时可能不是真正的最小值；安全下界是 `buf_pool_get_oldest_modification_lwm()`，它从近似值里再减去 `order_lag()`（见 [Flush List 顺序与 Checkpoint](#flush-list-顺序与-checkpoint)）。这与 [REDO 文档](/posts/mysql/innodb-redo-log/) 中 checkpoint 可用 LSN 的处理相呼应。

### 刷脏时机

> **一句话看懂**：刷脏由两种“缺东西”逼出来：**缺空位**（脏页太多、LRU 淘汰不动 → 刷 LRU 尾部）和**缺 Redo 空间**（最老脏页太老、checkpoint 推不动 → 刷 Flush List 尾部）。前者对应 Single Flush，后者升级时是 Sync Flush，平时靠后台 Batch Flush。
>
> **一句话区分**：Single = 用户线程亲自刷 1 页救急；Sync = checkpointer 喊 page cleaner 按目标 LSN 加急刷；Batch = 后台按秒刷。

脏页最终要写回磁盘，而写回时机由数据库的故障恢复策略决定。InnoDB 采用 Redo + Undo，把 Page 刷脏与事务提交时间完全剥离开来，使 Buffer Pool 的刷脏策略可以更灵活。但 Buffer Pool 容量有限、Redo 空间也有限，**两个资源压力决定了两类刷脏方向**：

1. **脏页总量**：Buffer Pool 容量通常小于磁盘数据总量；内存不足时要靠 LRU 换出老 Page，而**脏页不能被直接换出**（`buf_LRU_free_page()` 对“完整释放脏页”直接返回 false）。因此脏页压力倾向于优先刷 **LRU Tail 附近**的 Page，尽快补充 Free List；
2. **Active Redo 总量**：即 Checkpoint LSN 之后的 Redo 量。Redo 文件是循环使用的，落后 checkpoint 会导致可用 Redo 空间不足，而**最老脏页的 `oldest_modification` 是限制 checkpoint 推进的最直接原因**。因此 Redo 压力倾向于优先刷 **Flush List Tail（`oldest_modification` 最小）** 的 Page。

据此，Buffer Pool 提供三种刷脏模式：

| 模式 | 触发场景 | 入口 / 执行方式 |
| --- | --- | --- |
| **Single Flush**（`BUF_FLUSH_SINGLE_PAGE`） | 用户线程在 Free List 为空且整个 LRU 都找不到可直接淘汰的干净页时（脏页太多） | `buf_LRU_get_free_block()` → `buf_flush_single_page_from_LRU()`（[buf0flu.cc:1896-1971](storage/innobase/buf/buf0flu.cc#L1896-L1971)）→ `buf_flush_page(..., BUF_FLUSH_SINGLE_PAGE, /*sync=*/true)` **同步刷 1 个 Page**（[buf0flu.cc:1051-1167](storage/innobase/buf/buf0flu.cc#L1051-L1167)） |
| **Sync Flush** | Active Redo 压力过大：log checkpointer 判定最老脏页太老 / 需要强制推进 checkpoint；可用的 Redo 空间严重不足 | ① 请求路径：`Log_checkpointing::consider_sync_flush()` 写入 `requested_sync_flush_lsn`（[log0chkp.cc:755-772](storage/innobase/log/log0chkp.cc#L755-L772)），page cleaner coordinator 检测后进入 `is_sync_flush` 模式，用 `lsn_limit` 驱动批量刷脏；<br>② 立即路径：`log_request_sync_flush()` 在 page cleaner 不可用或启动阶段直接调 `buf_flush_sync_all_buf_pools()`（[buf0flu.cc:3377-3399](storage/innobase/buf/buf0flu.cc#L3377-L3399)） |
| **Batch Flush**（`BUF_FLUSH_LRU` / `BUF_FLUSH_LIST`） | 后台常态刷脏 | Page Cleaner（1 个 Coordinator + 若干 Worker，共享 `page_cleaner_t`）周期性计算并执行，见 [Batch Flush](#batch-flush) |

Single Flush 与 Sync Flush 都是“极端情况”的兜底，理想情况下应该尽量避免；日常应依靠后台 Batch Flush。

#### 1. Single Flush

> **一句话看懂**：用户线程拿不到空块时的最后手段：自己从 LRU 尾部同步刷掉 1 个脏页。

Single Flush 的完整路径已在[获取 Free Block](#获取-free-block)与[淘汰一个 Page](#淘汰一个-pagebuf_lru_free_page)中介绍：它由**拿不到空闲 Block 的用户线程自己触发**，从 LRU 尾部找一个可刷的脏页（`buf_flush_ready_for_flush(bpage, BUF_FLUSH_SINGLE_PAGE)`），调用 `buf_flush_page(..., sync=true)` **同步落盘**；写 IO 完成后 `buf_page_io_complete` 根据 `flush_type == BUF_FLUSH_SINGLE_PAGE` 与传入的 `evict=true` 把页回收进 Free List。

#### 2. Sync Flush：checkpointer → page cleaner 的加急请求

> **一句话看懂**：checkpointer 发现最老脏页太老：算出目标 `flush_up_to` 存到 `requested_sync_flush_lsn`，叫醒 coordinator 按 `lsn_limit` 加急刷；page cleaner 不可用时直接同步刷全部。

log checkpointer 线程关注“最老脏页是否太老导致 redo 空间不够用”。在 trunk 中的请求逻辑（[log0chkp.cc:602-772](storage/innobase/log/log0chkp.cc#L602-L772)）：

1. **`Log_checkpointing::get_sync_flush_lsn()`（[log0chkp.cc:689-753](storage/innobase/log/log0chkp.cc#L689-L753)）**：计算一个“希望脏页刷到哪个 LSN”的目标 `flush_up_to`：
   - 起点 `oldest_lsn = get_available_for_checkpoint_lsn()`（当前可用于 checkpoint 的最老 LSN，受最老脏页限制）；
   - 若 `current_lsn + margin - oldest_lsn > max_age`（其中 `current_lsn = ib::redo::handler->peek_first_unassigned_lsn()`，`margin` 是 redo 容量估计中的预留，`max_age = adaptive_flush_max_age(soft_logical_capacity)`），则 `flush_up_to = current_lsn + margin - max_age`；
   - 若 `requested_checkpoint_lsn > flush_up_to` 则取 `requested_checkpoint_lsn`；
   - `flush_up_to` 不超过 `current_lsn`；只有 `flush_up_to > oldest_lsn` 时才返回 `flush_up_to + buf_flush_list_added->order_lag()`，否则返回 0（无需 sync flush）。
2. **`Log_checkpointing::consider_sync_flush()`（[log0chkp.cc:755-772](storage/innobase/log/log0chkp.cc#L755-L772)）**：在 checkpointer 循环中被调用（[log0chkp.cc:885](storage/innobase/log/log0chkp.cc#L885)），把结果存入全局原子变量 `requested_sync_flush_lsn`（[buf0flu.cc:90-93](storage/innobase/buf/buf0flu.cc#L90-L93)）；若结果非 0，则**临时放开 checkpointer mutex** 调用 `log_request_sync_flush()`，然后更新 available checkpoint LSN。
3. **`log_request_sync_flush()`（[log0chkp.cc:602-652](storage/innobase/log/log0chkp.cc#L602-L652)）**：
   - 注释：“A flush is urgent: we have to do a synchronous flush, because the oldest dirty page is too old. Note, that this could fire even if we did not run out of space in log files.”；
   - 如果 page cleaner 不活跃（`!buf_flush_page_cleaner_is_active()`）或服务器正在启动，直接在当前线程 `buf_flush_sync_all_buf_pools()` 同步刷完；
   - 否则如果 `srv_flush_sync`（默认 **true**，[ha_innodb.cc:22411-22414](storage/innobase/handler/ha_innodb.cc#L22411-L22414)）为真：重置 `buf_flush_tick_event`、`os_event_set(buf_flush_event)` 唤醒 page cleaner coordinator，然后 `os_event_wait_time_low(buf_flush_tick_event, time_to_wait_ms, sig_count)` 等待本轮刷脏完成。等待时长：当 `checkpoint_lsn + soft_logical_capacity < current_lsn`（已经到了非常危险的边缘）时为 **1ms**，否则 **1000ms**（避免 checkpointer 过于频繁地写 checkpoint，[log0chkp.cc:641-650](storage/innobase/log/log0chkp.cc#L641-L650)）。
4. **page cleaner coordinator 侧**（[buf0flu.cc:3058-3111](storage/innobase/buf/buf0flu.cc#L3058-L3111)）：
   - `lsn_limit = requested_sync_flush_lsn.load()`；若非 0，则 `is_sync_flush = true`；若 `mtr_t::s_logging.is_enabled()`（开启 redo），还会把 `lsn_limit += Adaptive_flush::lsn_avg_rate * buf_flush_lsn_scan_factor(3)`；
   - 进入 sync flush 模式后，每轮被唤醒都调用 `Adaptive_flush::page_recommendation(last_pages, /*is_sync_flush=*/true, lsn_limit)`，`last_pages` 每轮清零；`pc_request(n_to_flush, lsn_limit)` 把 `lsn_limit` 作为 `BUF_FLUSH_LIST` 批量刷脏的截止 LSN（`buf_do_flush_list_batch()` 中条件 `bpage->get_oldest_lsn() < lsn_limit`）；
   - 当 `requested_sync_flush_lsn` 被 checkpointer 更新为 0，coordinator 下轮把 `is_sync_flush` 置回 false。
5. **`buf_flush_sync_all_buf_pools()`（[buf0flu.cc:3377-3399](storage/innobase/buf/buf0flu.cc#L3377-L3399)）**：不使用 page cleaner 的同步兜底：

```cpp
// [buf0flu.cc:3377-3399] 节选
void buf_flush_sync_all_buf_pools() {
  bool success;
  ulint n_pages;
  do {
    n_pages = 0;
    success = buf_flush_lists(ULINT_MAX, LSN_MAX, &n_pages);
    buf_flush_await_no_flushing(nullptr, BUF_FLUSH_LIST);
    ...
  } while (!success);
  ...
  buf_flush_fsync();   // 对已写入的数据文件做 fsync
}
```

其中 `buf_flush_lists(ULINT_MAX, LSN_MAX, ...)`（[buf0flu.cc:1834-1886](storage/innobase/buf/buf0flu.cc#L1834-L1886)）遍历所有实例执行 `BUF_FLUSH_LIST` 批量刷脏（`min_n = ULINT_MAX` 表示不限页数；`lsn_limit = LSN_MAX` 表示全部脏页）；`buf_flush_fsync()` 在 Linux 上按 `innodb_flush_method` 调 `fil_flush_file_spaces()`（O_DSYNC 时也需对 data file 显式 flush，注释见 [buf0flu.cc:3349-3372](storage/innobase/buf/buf0flu.cc#L3349-L3372)）。

#### 3. Batch Flush 的定位

> **一句话看懂**：日常刷脏主力：coordinator 定时算配额，worker 按实例先刷 LRU 再刷 Flush List。

Batch Flush 是后台常态刷脏：由 page cleaner coordinator 周期性计算“这一轮该刷多少页”，通过 `pc_request()` 下发给所有 slot（每个 Buffer Pool 实例一个），各 worker 线程（coordinator 也参与）执行 `pc_flush_slot()`：**先对实例做 LRU 批量刷脏（为 Free List 服务），再做 Flush List 批量刷脏（为 Redo/Checkpoint 服务）**。下一节详细展开。

---

### Batch Flush

> **这一节用大白话讲**：Batch Flush 就是“一个管家（Coordinator）+ 若干工人（Worker）”按 Buffer Pool 实例分工刷脏：**每轮先算该刷多少页，再把任务分给每个实例的 slot，先刷 LRU 补空位、再刷 Flush List 推 checkpoint。**
>
> **打个比方**：Coordinator 像值班经理，根据“脏页比例”和“Redo 水位”决定今天整理多少页，再按区域分给保洁员（Page Cleaner）；`slot` 就是每个区域的工单。

Batch Flush 由 **1 个 Page Coordinator 线程 + 一组 Page Cleaner Worker 线程**负责，所有线程共用一个全局 `page_cleaner_t` 结构；`page_cleaner->n_slots = srv_buf_pool_instances`，每个 Buffer Pool 实例对应一个 `page_cleaner_slot_t`。coordinator 周期性被唤醒，通过 `Adaptive_flush::page_recommendation()` 计算本轮应刷的页数，经 `pc_request()` 下发给各 slot 并唤醒 worker；worker（以及 coordinator 自己）领取 slot 执行 `pc_flush_slot()`：先 LRU List 批量刷脏、再 Flush List 批量刷脏；最后 `pc_wait_finished()` 汇总并进入下一轮。

#### Page Cleaner 的线程与数据结构

> **一句话看懂**：把 page cleaner 想成“值班经理 + 保洁员”：全局一个 `page_cleaner_t`，每个 Buffer Pool 实例一张工单 `slot`，工单在 `NONE → REQUESTED → FLUSHING → FINISHED` 四个状态间流转。

状态与结构定义（[buf0flu.cc:118-209](storage/innobase/buf/buf0flu.cc#L118-L209)）：

```cpp
// [buf0flu.cc:118-132] 逐字：slot 状态机
enum page_cleaner_state_t {
  PAGE_CLEANER_STATE_NONE = 0,   // 尚未被请求
  PAGE_CLEANER_STATE_REQUESTED,  // coordinator 已请求、未被 worker 领取
  PAGE_CLEANER_STATE_FLUSHING,   // worker 正在刷
  PAGE_CLEANER_STATE_FINISHED    // worker 已完成，等待 pc_wait_finished 汇总
};
```

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px", "primaryColor": "#E3F2FD", "primaryBorderColor": "#1565C0", "primaryTextColor": "#0D47A1", "lineColor": "#607D8B", "noteBkgColor": "#FFFDE7", "noteBorderColor": "#F9A825", "noteTextColor": "#5D4037"}}}%%
stateDiagram-v2
    state "NONE：尚未请求" as NONE
    state "REQUESTED：已下发，等 worker 领取" as REQUESTED
    state "FLUSHING：正在刷脏" as FLUSHING
    state "FINISHED：本轮刷完，等待汇总" as FINISHED
    [*] --> NONE
    NONE --> REQUESTED: pc_request() 置位并唤醒 is_requested
    REQUESTED --> FLUSHING: worker / coordinator 用 pc_flush_slot() 领取
    FLUSHING --> FINISHED: LRU 与 FLUSH_LIST 批量刷完
    FINISHED --> NONE: pc_wait_finished() 汇总并清零
    note right of FLUSHING
        先做 LRU 批量刷脏（补 Free List）
        再做 Flush List 批量刷脏（推 Redo / checkpoint）
    end note
```

`page_cleaner_slot_t`（每个实例一个，[buf0flu.cc:135-168](storage/innobase/buf/buf0flu.cc#L135-L168)）的字段：

| 字段 | 含义 |
| --- | --- |
| `state` | 上述状态机，受 `page_cleaner->mutex` 保护 |
| `n_pages_requested` | 本 slot 本轮被要求刷的 Flush List 页数；在 `NONE` 状态下由 coordinator 写入（Adaptive_flush 或 `pc_request`） |
| `n_flushed_lru` / `n_flushed_list` | 本 slot 实际从 LRU / Flush List 刷出的页数（`FLUSHING` 期间由 worker 写，随 `state=FINISHED` 一起提交） |
| `succeeded_list` | Flush List batch 是否成功执行（`buf_flush_do_batch` 返回值） |
| `flush_lru_time` / `flush_list_time` / `flush_lru_pass` / `flush_list_pass` | 耗时与轮次统计，供 `set_average()` 汇总 |

`page_cleaner_t`（全局唯一，[buf0flu.cc:171-209](storage/innobase/buf/buf0flu.cc#L171-L209)）的字段：

| 字段 | 含义 |
| --- | --- |
| `mutex` | 保护整个结构与 `slots[]` |
| `is_requested` / `is_finished` | 唤醒 worker / 通知 coordinator 全部 slot 完成的事件 |
| `requested` | 是否有 Flush List 刷脏需求（`pc_request(min_n > 0)` 为真）；为 false 时 worker 只执行 LRU 批量刷脏 |
| `lsn_limit` | Flush List 批量刷脏的 LSN 上限；普通模式为 `LSN_MAX`，sync flush 模式为 `requested_sync_flush_lsn`（+ 预测量） |
| `n_slots` | = `srv_buf_pool_instances` |
| `n_slots_requested` / `n_slots_flushing` / `n_slots_finished` | 状态机计数，用于决定何时 `reset(is_requested)` 与 `set(is_finished)` |
| `flush_time` / `flush_pass` | 整轮所有 slot 的耗时与轮次数（由 coordinator 累加） |
| `slots` | `page_cleaner_slot_t[]`，长度 `n_slots` |
| `is_running` | 关闭时置 false，worker 退出 |

线程创建（[buf0flu.cc:2551-2580](storage/innobase/buf/buf0flu.cc#L2551-L2580)、[buf0flu.cc:2922-2929](storage/innobase/buf/buf0flu.cc#L2922-L2929)、[buf0flu.cc:3326-3347](storage/innobase/buf/buf0flu.cc#L3326-L3347)）：

- `buf_flush_page_cleaner_init()`：创建 `page_cleaner->mutex`、`is_requested`/`is_finished` 事件，`n_slots = srv_buf_pool_instances`，分配 `slots[]`，启动 **Coordinator** 线程（`buf_flush_page_coordinator_thread`）；`srv_threads.m_page_cleaner_workers[0]` **就是这个 coordinator**（它自己也参与刷脏）；
- Coordinator 进入主循环前，为 `i = 1 .. srv_n_page_cleaners - 1` 创建 `buf_flush_page_cleaner_thread` 作为额外 worker；
- 每个 worker 的死循环：`os_event_wait(page_cleaner->is_requested)` → 若 `!is_running` 退出 → 否则 `pc_flush_slot()`；
- `innodb_page_cleaners`（`srv_n_page_cleaners`）系统变量声明默认 1（注释说实际默认值为 Buffer Pool 实例数，[ha_innodb.cc:22383-22388](storage/innobase/handler/ha_innodb.cc#L22383-L22388)）；`innodb_init_params()` 中若未显式指定或设置值大于实例数，则改为 `srv_buf_pool_instances`（[ha_innodb.cc:5051-5057](storage/innobase/handler/ha_innodb.cc#L5051-L5057)）。因此通常 **cleaner 线程总数（含 coordinator）= Buffer Pool 实例数**；若用户显式设得更小，则多余 slot 由已运行的 worker 顺序领取。

#### 协调线程主循环

> **一句话看懂**：coordinator 大约每秒醒一次（或被事件提前叫醒）：先判断“服务器忙不忙、是否在 sync flush”，再决定“这轮要不要刷、刷多少、刷到哪个 LSN”，然后把工单发下去并等所有 worker 完工。

`buf_flush_page_coordinator_thread()`（[buf0flu.cc:2901-3323](storage/innobase/buf/buf0flu.cc#L2901-L3323)）的主循环要点：

1. **恢复阶段的特殊循环（[buf0flu.cc:2931-2969](storage/innobase/buf/buf0flu.cc#L2931-L2969)）**：在 `recv_sys->spaces != nullptr` 期间，等待 `recv_sys->flush_start` 事件，按 `recv_sys->flush_type` 处理恢复线程的 LRU / Flush List 刷脏请求（LRU：`pc_request(0, LSN_MAX)` 后 drain 所有 slot；LIST：循环 `pc_request(ULINT_MAX, LSN_MAX)` 直到 `pc_wait_finished()` 返回成功），完成后置 `recv_sys->flush_end`；
2. **主循环（[buf0flu.cc:2982-3181](storage/innobase/buf/buf0flu.cc#L2982-L3181)）**，每轮：
   - **活跃度判断**：遍历实例计算是否正在 `withdraw`；`is_server_active = is_withdrawing || was_server_active || srv_check_activity(last_activity)`（[L2991-3001](storage/innobase/buf/buf0flu.cc#L2991-L3001)）；
   - **睡眠控制（[L3006-3019](storage/innobase/buf/buf0flu.cc#L3006-L3019)）**：
     - 若 `(is_server_active || buf_get_n_pending_read_ios() || n_flushed == 0) && !is_sync_flush`：调用 `pc_sleep_if_needed(loop_start_time + 1s, sig_count)`（[buf0flu.cc:2525-2544](storage/innobase/buf/buf0flu.cc#L2525-L2544)）在 `buf_flush_event` 上最多睡 1 秒，被事件提前唤醒则返回 0（`ret_sleep == 0`），超时返回 `OS_SYNC_TIME_EXCEEDED`；
     - 否则若距离 `loop_start_time` 已超过 1 秒：`ret_sleep = OS_SYNC_TIME_EXCEEDED`；否则 `ret_sleep = 0`（说明有事件或不需要等待）；
   - **超时统计（[L3023-3056](storage/innobase/buf/buf0flu.cc#L3023-L3056)）**：`ret_sleep == OS_SYNC_TIME_EXCEEDED` 时：若本轮超过 4 秒，打印 “Page cleaner took ...ms to flush ... and evict ... pages” 并按指数退避控制告警频率；刷新 `loop_start_time`，重置 `n_flushed_last`/`n_evicted`，更新 `was_server_active`、`last_activity`；
   - **Sync Flush 判定与 WAL 推进（[L3058-3085](storage/innobase/buf/buf0flu.cc#L3058-L3085)）**：见下代码节选；另外若开启 redo 且 `ret_sleep == OS_SYNC_TIME_EXCEEDED`，会 `ib::redo::handler->persist_available(Origin::PAGE_FLUSHING)` 把可用日志尽量落盘（保持 WAL 推进）；
   - **计算并下发任务（[L3087-3161](storage/innobase/buf/buf0flu.cc#L3087-L3161)）**：满足 `is_sync_flush || is_server_active` 时：
     - `is_sync_flush`：`n_to_flush = Adaptive_flush::page_recommendation(last_pages, true, lsn_limit)`，`last_pages = 0`；
     - 否则若 `ret_sleep == OS_SYNC_TIME_EXCEEDED`（正常周期性唤醒）：`n_to_flush = Adaptive_flush::page_recommendation(last_pages, false, LSN_MAX)`，`lsn_limit = LSN_MAX`，`last_pages = 0`；
     - 否则（被事件唤醒）：`n_to_flush = 0`、`lsn_limit = 0`（本轮只做 LRU 批量刷脏，因为 `pc_request(0, ...)` 会把 `requested=false`）；
     - `pc_request(n_to_flush, lsn_limit)` → coordinator 自己执行 `while (pc_flush_slot() > 0) {}` 协助消费 slot → `pc_wait_finished(&n_flushed_lru, &n_flushed_list)` 等待所有 worker 完成本轮；
     - 更新 `last_pages = n_flushed_list`（若 `n_to_flush != 0`），累加 `n_flushed`、`n_evicted`、`n_flushed_last` 并按 sync / LRU_BATCH / FLUSH_ADAPTIVE 汇报 monitor；
   - **空闲刷脏（[L3163-3173](storage/innobase/buf/buf0flu.cc#L3163-L3173)）**：服务器空闲且睡了足够久（`ret_sleep == OS_SYNC_TIME_EXCEEDED`）且 `srv_idle_flush_pct` 非 0 时，调用 `buf_flush_lists(PCT_IO(srv_idle_flush_pct), LSN_MAX, &n_flushed)` 做后台空闲刷脏（`innodb_idle_flush_pct` 默认 100，[ha_innodb.cc:22663-22668](storage/innobase/handler/ha_innodb.cc#L22663-L22668)、[srv0srv.cc:456-457](storage/innobase/srv/srv0srv.cc#L456-L457)）；
   - 无活跃度且非超时（纯事件唤醒）：`n_flushed = 0`；
   - 循环直到 `srv_shutdown_state >= SRV_SHUTDOWN_CLEANUP`；随后按 `srv_fast_shutdown` 决定是否做收尾刷脏/快速关闭，最后置 `is_running = false`、唤醒 worker 退出（[buf0flu.cc:3313-3322](storage/innobase/buf/buf0flu.cc#L3313-L3322)）。

```cpp
// [buf0flu.cc:3058-3111] 节选（有省略）：sync flush 判定与每轮刷脏量计算
    lsn_t lsn_limit;
    if (srv_flush_sync && !srv_read_only_mode) {
      lsn_limit = requested_sync_flush_lsn.load();
      if (lsn_limit != 0) {
        if (mtr_t::s_logging.is_enabled()) {
          lsn_limit += Adaptive_flush::lsn_avg_rate * buf_flush_lsn_scan_factor;
        }
        is_sync_flush = true;
      } else {
        is_sync_flush = false;
      }
    } else {
      is_sync_flush = false;
      lsn_limit = LSN_MAX;
    }
    ...
    if (is_sync_flush || is_server_active) {
      ulint n_to_flush;

      if (is_sync_flush) {
        ut_a(lsn_limit > 0);
        ut_a(lsn_limit < LSN_MAX);
        n_to_flush =
            Adaptive_flush::page_recommendation(last_pages, true, lsn_limit);
        last_pages = 0;
      } else if (ret_sleep == OS_SYNC_TIME_EXCEEDED) {
        n_to_flush =
            Adaptive_flush::page_recommendation(last_pages, false, LSN_MAX);
        lsn_limit = LSN_MAX;
        last_pages = 0;
      } else {
        n_to_flush = 0;
        lsn_limit = 0;
      }

      pc_request(n_to_flush, lsn_limit);

      const auto flush_start = std::chrono::steady_clock::now();
      while (pc_flush_slot() > 0) {
        /* No op：coordinator 自己也领取 slot 干活 */
      }
      ...
      pc_wait_finished(&n_flushed_lru, &n_flushed_list);
```

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 30, "rankSpacing": 44}}}%%
flowchart TB
    LOOP(["coordinator 主循环<br/>等 buf_flush_event 或 1 秒超时"]) --> ACT{"sync flush 或<br/>服务器活跃?"}
    ACT -->|否| IDLE{"超时了 且<br/>srv_idle_flush_pct 大于 0?"}
    IDLE -->|是| IF["buf_flush_lists(PCT_IO(idle_flush_pct), LSN_MAX)<br/>后台空闲刷脏"]
    IDLE -->|否| LOOP
    IF --> LOOP
    ACT -->|是| REC["Adaptive_flush::page_recommendation()<br/>算本轮刷多少页，写入各 slot.n_pages_requested"]
    REC --> REQ["pc_request(n_to_flush, lsn_limit)<br/>slot: NONE → REQUESTED，唤醒 is_requested"]
    REQ --> WORK["coordinator 与 workers 一起<br/>pc_flush_slot() 领工单刷脏"]
    WORK --> WAIT["pc_wait_finished()<br/>汇总 n_flushed_lru / n_flushed_list<br/>slot → NONE，唤醒 buf_flush_tick_event"]
    WAIT --> LOOP
    classDef cEntry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cDecision fill:#FFFDE7,stroke:#F9A825,stroke-width:1.5px,color:#795548;
    classDef cProc fill:#F5F7FA,stroke:#607D8B,stroke-width:1px,color:#263238;
    classDef cIdle fill:#ECEFF1,stroke:#607D8B,stroke-width:1px,color:#455A64;
    classDef cOk fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20;
    class LOOP cEntry;
    class ACT,IDLE cDecision;
    class REC,REQ,WORK cProc;
    class IF cIdle;
    class WAIT cOk;
```

#### 每轮刷多少：Adaptive_flush

> **一句话看懂**：每轮刷脏量是三股力量折中：① 当前脏页比例（`pct_for_dirty`）；② 当前 Redo 有多“陈旧”（`pct_for_lsn`，超线性增长）；③ 最近实际刷页与产生日志的速度。三者各算一部分、加起来除以 3，再被 `io_capacity_max` 封顶。

`namespace Adaptive_flush`（[buf0flu.cc:2007-2516](storage/innobase/buf/buf0flu.cc#L2007-L2516)）保存跨轮次的状态变量（[L2009-2046](storage/innobase/buf/buf0flu.cc#L2009-L2046)）：

| 变量 | 含义 |
| --- | --- |
| `cur_iter_lsn` / `cur_iter_time` | 本轮采样时的 `buf_flush_list_added->smallest_not_added_lsn()` 与时间 |
| `cur_iter_pages_dirty` / `cur_iter_dirty_pct` | 本轮 Flush List 总页数 / 脏页比例 |
| `prev_iter_time` / `prev_iter_pages_dirty` | 上一轮的采样 |
| `prev_iter_pages_flushed` | 上一轮实际从 Flush List 刷出的页数（`last_pages` 传入） |
| `lsn_avg_rate` / `page_avg_rate` | 平滑后的 Redo 生成速率（LSN/秒）/ 刷页速率（页/秒） |
| `prev_lsn` / `prev_time` | 上一次更新平均速率时的 LSN 与时间 |
| `n_iterations` / `sum_pages` | 距下次更新平均值的迭代次数 / 累计刷页数 |

`page_recommendation(last_pages_in, is_sync_flush, sync_flush_limit_lsn)` 是入口（[buf0flu.cc:2486-2515](storage/innobase/buf/buf0flu.cc#L2486-L2515)）：

```cpp
// [buf0flu.cc:2486-2515] 逐字
ulint page_recommendation(ulint last_pages_in, bool is_sync_flush,
                          lsn_t sync_flush_limit_lsn) {
  if (initialize(last_pages_in)) {
    /* First time around. */
    return (0);
  }

  /* No LSN based estimate if system LSN has not moved and not sync flush. */
  bool skip_lsn = (prev_lsn == cur_iter_lsn && !is_sync_flush);

  /* Compute and set average rates across multiple iterations,
  if limit is reached. */
  set_average();

  /* Set page flush target based on LSN. */
  auto n_pages =
      skip_lsn ? 0
               : set_flush_target_by_lsn(is_sync_flush, sync_flush_limit_lsn);

  /* Estimate based on only dirty pages. */
  n_pages = set_flush_target_by_page(n_pages);

  prev_iter_time = cur_iter_time;
  prev_iter_pages_dirty = cur_iter_pages_dirty;

  MONITOR_SET(MONITOR_FLUSH_N_TO_FLUSH_REQUESTED, n_pages);
  return (n_pages);
}
```

##### 1. 采样与平均：initialize / set_average

- **`initialize(last_pages_in)`（[buf0flu.cc:2051-2078](storage/innobase/buf/buf0flu.cc#L2051-L2078)）**：
  - 若 `buf_flush_list_added` 为空（某些不使用 flush_list 的实现）则返回 false；
  - 取 `curr_lsn = buf_flush_list_added->smallest_not_added_lsn()`；
  - 第一次调用（`prev_lsn == 0`）：记录 `prev_lsn/prev_time/prev_iter_time` 并返回 **true**（首轮跳过，不刷）；
  - 之后记录 `prev_iter_pages_flushed = n_pages_last`、`cur_iter_lsn = curr_lsn`、`cur_iter_time = now`、`cur_iter_pages_dirty = 0`，返回 false。
- **`set_average()`（[buf0flu.cc:2081-2200](storage/innobase/buf/buf0flu.cc#L2081-L2200)）**：
  - `++n_iterations; sum_pages += prev_iter_pages_flushed;` 计算 `time_elapsed = max(cur_iter_time - prev_time, 1s)`；
  - `avg_loops = srv_flushing_avg_loops`（`innodb_flushing_avg_loops` 默认 30，范围 1..1000，[ha_innodb.cc:22416-22419](storage/innobase/handler/ha_innodb.cc#L22416-L22419)）；若 redo logging 关闭，会取 `mtr_t::s_logging.get_nolog_flush_loop()` 与 `avg_loops` 的较小值；
  - 当 `n_iterations < avg_loops && time_elapsed < avg_loops 秒` 时直接返回（平滑窗口未到）；
  - 否则计算：
    - `page_avg_rate = ((sum_pages / time_elapsed_sec) + page_avg_rate) / 2`
    - `lsn_avg_rate = (lsn_avg_rate + (cur_iter_lsn - prev_lsn) / time_elapsed_sec) / 2`
    - 即**指数滑动平均（新旧各占一半）**；
  - 汇总 slot 的耗时/轮次到 monitors（`MONITOR_FLUSH_ADAPTIVE_AVG_TIME_*` 等），重置 `prev_lsn`、`prev_time`、`n_iterations=0`、`sum_pages=0`。

##### 2. 静态脏页比例：get_pct_for_dirty

```cpp
// [buf0flu.cc:2205-2231] 节选（有省略）：按脏页比例算“要用的 IO 百分比”
ulint get_pct_for_dirty() {
  double dirty_pct = buf_get_modified_ratio_pct();

  if (dirty_pct == 0.0) {
    return (0);
  }
  ...
  if (srv_max_dirty_pages_pct_lwm == 0) {
    if (dirty_pct >= srv_max_buf_pool_modified_pct) {
      return (100);
    }
  } else if (dirty_pct >= srv_max_dirty_pages_pct_lwm) {
    return (static_cast<ulint>((dirty_pct * 100) /
                               (srv_max_buf_pool_modified_pct + 1)));
  }
  return (0);
}
```

- `dirty_pct = buf_get_modified_ratio_pct()` = `100 * flush_list_len / (1 + lru_len + free_len)`（对所有实例求和，[buf0buf.cc:6519-6532](storage/innobase/buf/buf0buf.cc#L6519-L6532)）；
- 默认 `innodb_max_dirty_pages_pct = 90`、`innodb_max_dirty_pages_pct_lwm = 10`（[ha_innodb.cc:22390-22399](storage/innobase/handler/ha_innodb.cc#L22390-L22399)）；
- 注意默认 `innodb_max_dirty_pages_pct_lwm = 10` 非 0，所以走第二个分支：脏页率 < 10% 返回 0；≥ 10% 时返回 `dirty_pct * 100 / 91`（50% → 54；90% → 98；100% → 109，源码未再截断到 100）。只有把 lwm 设为 0 时才走第一分支：`dirty_pct >= 90` 直接返回 100，否则 0。

##### 3. 静态 Active Redo：get_pct_for_lsn

```cpp
// [buf0flu.cc:2235-2268] 节选（有省略）：按 LSN age 算“要用的 IO 百分比”
ulint get_pct_for_lsn(lsn_t age) {
  lsn_t limit_for_free_check;
  lsn_t limit_for_dirty_page_age;

  log_checkpointing->get_limits(limit_for_free_check, limit_for_dirty_page_age);

  double lsn_age_factor;
  lsn_t af_lwm = (srv_adaptive_flushing_lwm * limit_for_free_check) / 100;

  if (age < af_lwm) {
    return (0);
  }
  if (age < limit_for_dirty_page_age && !srv_adaptive_flushing) {
    return (0);
  }
  lsn_age_factor = (age * 100.0) / limit_for_dirty_page_age;

  ut_ad(srv_max_io_capacity >= srv_io_capacity);

  return (static_cast<ulint>(((srv_max_io_capacity / srv_io_capacity) *
                              (lsn_age_factor * sqrt(lsn_age_factor))) /
                             7.5));
}
```

- `age = cur_iter_lsn - oldest_lsn`（`oldest_lsn` 为 `buf_pool_get_oldest_modification_approx()`）；
- `limit_for_free_check` / `limit_for_dirty_page_age` 由 `log_checkpointing->get_limits()` 按当前 Redo 容量给出（对应 Redo 空间的低/高水位，细节见 [REDO 文档](/posts/mysql/innodb-redo-log/)）；
- `innodb_adaptive_flushing_lwm` 默认 10%（[ha_innodb.cc:22401-22404](storage/innobase/handler/ha_innodb.cc#L22401-L22404)）：`age` 低于 `limit_for_free_check` 的 10% 时完全不做 adaptive flushing；
- `innodb_adaptive_flushing` 默认 true（[ha_innodb.cc:22406-22409](storage/innobase/handler/ha_innodb.cc#L22406-L22409)）；关掉它后只有 `age` 达到 `limit_for_dirty_page_age`（接近 Redo 满的异步水位）才会返回非 0；
- 返回值为 `((max_io / io) * (lsn_age_factor * sqrt(lsn_age_factor))) / 7.5`，是一个关于 `age` 的**超线性**函数（`x^1.5`）：Redo age 越大，刷脏速率增长越快；当 `lsn_age_factor = 100` 且 `max_io = 2*io` 时约为 `2*100*10/7.5 ≈ 266`，可以超过 100%，再被 `srv_max_io_capacity` 封顶。

##### 4. 合并静态/动态因素：set_flush_target_by_lsn

`set_flush_target_by_lsn(is_sync_flush, sync_flush_limit_lsn)`（[buf0flu.cc:2275-2385](storage/innobase/buf/buf0flu.cc#L2275-L2385)）：

1. `oldest_lsn = buf_pool_get_oldest_modification_approx()`；`age = max(0, cur_iter_lsn - oldest_lsn)`；
2. `pct_for_dirty = get_pct_for_dirty()`，`pct_for_lsn = get_pct_for_lsn(age)`，`pct_total = max(pct_for_dirty, pct_for_lsn)`；
3. 计算 `pages_for_lsn`（**动态 Redo 变化**）：
   - 普通模式：`target_lsn = oldest_lsn + lsn_avg_rate * buf_flush_lsn_scan_factor`（`buf_flush_lsn_scan_factor = 3`，[buf0flu.cc:83-85](storage/innobase/buf/buf0flu.cc#L83-L85)），`scan_factor = 3`；
   - sync flush 模式：`target_lsn = sync_flush_limit_lsn`，`scan_factor = 1`；
   - 上限：`sum_pages_max = srv_max_io_capacity * 2`；`pages_for_lsn_max = (sum_pages_max / instances) * scan_factor * 2`；
   - 对每个实例，在 `flush_list_mutex` 下从 Flush List 尾部向前统计 `oldest_lsn <= target_lsn` 的页数（封顶 `pages_for_lsn_max`），并**预先写入 slot**：`page_cleaner->slots[i].n_pages_requested = pages_for_lsn / scan_factor + 1`；
   - 所有实例求和后再 `/ scan_factor`，至少为 1，再与 `sum_pages_max` 取 min，得到 `pages_for_lsn`；
4. 计算本轮总页数 `n_pages`：

```cpp
// [buf0flu.cc:2344-2361] 节选（有省略）
  ulint n_pages;
  if (sync_flush) {
    n_pages = pages_for_lsn;
    /* For sync flush, make sure we flush at least at io capacity rate. */
    if (n_pages < srv_io_capacity) {
      n_pages = srv_io_capacity;
    }
  } else {
    n_pages = (PCT_IO(pct_total) + page_avg_rate + pages_for_lsn) / 3;
    if (n_pages > srv_max_io_capacity) {
      n_pages = srv_max_io_capacity;
    }
  }
```

其中 `PCT_IO(pct) = srv_io_capacity * pct / 100.0`（[srv0srv.h:622-628](storage/innobase/include/srv0srv.h#L622-L628)）。这与原文整理出的公式一致：

$$n\_pages = \frac{innodb\_io\_capacity \times \max(pct\_for\_dirty,\ pct\_for\_lsn) / 100 + avg\_page\_rate + pages\_for\_lsn}{3}$$

并被 `innodb_io_capacity_max`（`srv_max_io_capacity`）封顶。四项含义：

- **静态脏页比例 `pct_for_dirty`**：当前脏页总量对应的刷脏百分比；
- **静态 Active Redo `pct_for_lsn`**：当前 Active Redo 水位对应的刷脏百分比；
- **动态脏页速率 `page_avg_rate`**（`set_average()` 平滑得到的每轮平均刷页量，近似“每秒应刷的页数”）；
- **动态 Active Redo 变化 `pages_for_lsn`**：把“单位时间的 Redo 生成速率 `lsn_avg_rate`”投影到 Flush List 的 `oldest_modification` 上，统计需要追上的 Page 数（乘 3 倍余量再除回来）。

5. **把 `n_pages` 分摊到各实例 slot**（[buf0flu.cc:2363-2378](storage/innobase/buf/buf0flu.cc#L2363-L2378)）：

```cpp
// [buf0flu.cc:2369-2377] 节选
  for (ulint i = 0; i < srv_buf_pool_instances; i++) {
    /* if REDO has enough of free space,
    don't care about age distribution of pages */
    page_cleaner->slots[i].n_pages_requested =
        pct_for_lsn > 30 ? page_cleaner->slots[i].n_pages_requested * n_pages /
                                   sum_pages_for_lsn +
                               1
                         : n_pages / srv_buf_pool_instances + 1;
  }
```

即：Redo 压力小（`pct_for_lsn <= 30`）时均匀分配（`n_pages / instances + 1`）；Redo 压力大时按各实例“老页数（`pages_for_lsn`）”加权分配，让最老脏页集中的实例多刷。sync flush 模式下 `n_pages` 取 `pages_for_lsn`（不低于 `srv_io_capacity`，防止估算为 0 导致 sync flush 卡死）。

##### 5. 仅当 Redo 关闭时生效：set_flush_target_by_page

`set_flush_target_by_page(n_pages_lsn)`（[buf0flu.cc:2391-2474](storage/innobase/buf/buf0flu.cc#L2391-L2474)）是 trunk 新增的“按脏页数估算”逻辑：

- 先 `buf_get_total_list_len(&lru_len, &free_len, &flush_list_len)`；`cur_iter_pages_dirty = flush_list_len`；`cur_iter_dirty_pct = get_pct_for_dirty()`；
- **仅当 redo logging 关闭时允许覆盖**：`if (mtr_t::s_logging.is_enabled()) return n_pages_lsn;`（否则直接用 LSN 估算值）；
- 若 `cur_iter_dirty_pct == 0` 也直接返回原值；
- 否则估算速率：
  - `delta_time_s = cur_iter_time - prev_iter_time`（秒）；
  - `prev_page_rate_sec = prev_iter_pages_flushed / delta_time_s`（上一轮每秒刷页数）；
  - `dirty_page_change_sec = (cur_iter_pages_dirty - prev_iter_pages_dirty) / delta_time_s`（每秒脏页变化，可为负）；
  - `estimate = prev_page_rate_sec + dirty_page_change_sec`，`n_pages = max(0, estimate)`；
  - `boost_factor = sqrt(cur_iter_dirty_pct / 90.0)`（脏页率越高加快越多，dirty_pct=90 时约 1，1% 时约 0.105，100% 时约 1.054）；
  - `n_pages = boost_factor * n_pages`；再平滑 `n_pages = (page_avg_rate + n_pages) / 2`；封顶 `srv_max_io_capacity`；
- 只有当 `n_pages > n_pages_lsn` 时才覆盖各 slot 的 `n_pages_requested = n_pages / srv_buf_pool_instances`，否则保留 LSN 估算值。

##### 6. 公式与参数速查

| 参数 | 默认值（本仓库） | 源码 |
| --- | --- | --- |
| `innodb_io_capacity`（`srv_io_capacity`） | **10000**（范围 100..`SRV_MAX_IO_CAPACITY_LIMIT`） | [ha_innodb.cc:22249-22252](storage/innobase/handler/ha_innodb.cc#L22249-L22252) |
| `innodb_io_capacity_max`（`srv_max_io_capacity`） | 变量声明为 `SRV_MAX_IO_CAPACITY_DUMMY_DEFAULT`；初始化时默认设为 `clamp(2 * srv_io_capacity, 100, limit)`（默认 20000） | [ha_innodb.cc:22254-22259](storage/innobase/handler/ha_innodb.cc#L22254-L22259)、[ha_innodb.cc:22956-22961](storage/innobase/handler/ha_innodb.cc#L22956-L22961) |
| `innodb_max_dirty_pages_pct` / `_lwm` | 90 / 10 | [ha_innodb.cc:22390-22399](storage/innobase/handler/ha_innodb.cc#L22390-L22399) |
| `innodb_adaptive_flushing` / `_lwm` | true / 10 | [ha_innodb.cc:22401-22409](storage/innobase/handler/ha_innodb.cc#L22401-L22409) |
| `innodb_flushing_avg_loops` | 30 | [ha_innodb.cc:22416-22419](storage/innobase/handler/ha_innodb.cc#L22416-L22419) |
| `innodb_flush_sync` | true | [ha_innodb.cc:22411-22414](storage/innobase/handler/ha_innodb.cc#L22411-L22414) |
| `innodb_idle_flush_pct` | 100 | [ha_innodb.cc:22663-22668](storage/innobase/handler/ha_innodb.cc#L22663-L22668)、[srv0srv.cc:456-457](storage/innobase/srv/srv0srv.cc#L456-L457) |
| `buf_flush_lsn_scan_factor` | 3 | [buf0flu.cc:83-85](storage/innobase/buf/buf0flu.cc#L83-L85) |

**算例（示意值）**：单实例，`innodb_io_capacity = 10000`，`innodb_io_capacity_max = 20000`，`innodb_max_dirty_pages_pct = 90`，`_lwm = 10`；某一轮采样：

- 脏页比例 `dirty_pct = 50%`：`pct_for_dirty = 50 * 100 / (90 + 1) ≈ 54`；
- `lsn_avg_rate = 100,000` LSN/秒，`page_avg_rate = 800` 页/秒；
- `oldest_lsn = 1,000,000`，`cur_iter_lsn = 2,000,000` → `age = 1,000,000`；
- 设 `log_checkpointing->get_limits()` 给出 `limit_for_free_check = 3,000,000`、`limit_for_dirty_page_age = 2,000,000`，`adaptive_flushing_lwm = 10`：`af_lwm = 300,000`；`age >= af_lwm` 且 adaptive_flushing 开启；`lsn_age_factor = 1,000,000 * 100.0 / 2,000,000 = 50`；`pct_for_lsn = ((20000 / 10000) * (50 * sqrt(50))) / 7.5 = (2 * 353.55) / 7.5 ≈ 94`；
- `pct_total = max(54, 94) = 94` → `PCT_IO(94) = 94 * 10000 / 100 = 9400`；
- `target_lsn = 1,000,000 + 100,000 * 3 = 1,300,000`；设 Flush List 尾部 `oldest_lsn <= 1,300,000` 的页有 120 个 → 单实例占满时 `pages_for_lsn_max = (40000 / 1) * 3 * 2 = 240000` 远大于 120；slot 预置 `n_pages_requested = 120 / 3 + 1 = 41`；`sum_pages_for_lsn = 120 / 3 = 40`（≥1）；`pages_for_lsn = min(40, 40000) = 40`；
- 最终 `n_pages = (9400 + 800 + 40) / 3 = 3413`（≤ 20000，不触发封顶）；
- 因为 `pct_for_lsn = 94 > 30`，slot 的最终请求数按加权公式 `41 * 3413 / 40 + 1 ≈ 3499`（单实例、slot 数 = 1；多实例时按各实例 `pages_for_lsn` 占比分配）。

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 30, "rankSpacing": 44}}}%%
flowchart TB
    subgraph IN["① 本轮采样输入"]
        I1["脏页比例 dirty_pct<br/>（Flush List 页数 / 池中页数）"]
        I2["age = cur_iter_lsn - oldest_lsn"]
        I3["lsn_avg_rate / page_avg_rate<br/>（多轮滑动平均）"]
        I4["各实例 flush_list 尾部扫描"]
    end
    subgraph CALC["② 两路百分比"]
        PD["get_pct_for_dirty()<br/>→ pct_for_dirty"]
        PL["get_pct_for_lsn(age)<br/>→ pct_for_lsn（x^1.5 增长）"]
        TOT["pct_total = max(pct_for_dirty, pct_for_lsn)"]
        PFL["统计 oldest_lsn ≤ target_lsn 的页数<br/>→ pages_for_lsn"]
    end
    subgraph OUT["③ 合成每轮刷脏量"]
        N1["普通模式<br/>n_pages = (PCT_IO(pct_total) + page_avg_rate + pages_for_lsn) / 3<br/>封顶 srv_max_io_capacity"]
        N2["sync_flush 模式<br/>n_pages = max(pages_for_lsn, srv_io_capacity)"]
        PG{"redo logging 开启?"}
        PBS["set_flush_target_by_page()<br/>按脏页变化速率估算，取较大值"]
        DIST(["写回各 slot.n_pages_requested<br/>pct_for_lsn 超过 30 时按老页数加权，否则均匀分配"])
    end
    I1 --> PD
    I2 --> PL
    I4 --> PFL
    PD --> TOT
    PL --> TOT
    TOT --> N1
    PFL --> N1
    PFL --> N2
    N1 --> PG
    PG -->|是| DIST
    PG -->|否| PBS
    PBS --> DIST
    I3 --> N1
    classDef cInput fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cCalc fill:#F5F7FA,stroke:#607D8B,stroke-width:1px,color:#263238;
    classDef cDecision fill:#FFFDE7,stroke:#F9A825,stroke-width:1.5px,color:#795548;
    classDef cFormula fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100;
    classDef cSync fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C;
    classDef cResult fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px,color:#1B5E20;
    class I1,I2,I3,I4 cInput;
    class PD,PL,TOT,PFL cCalc;
    class PG cDecision;
    class N1,PBS cFormula;
    class N2 cSync;
    class DIST cResult;
    style IN fill:#FAFAFF,stroke:#7986CB,stroke-width:1.5px,color:#283593
    style CALC fill:#FFFFFF,stroke:#B0BEC5,stroke-width:1px,stroke-dasharray: 4 3,color:#455A64
    style OUT fill:#F1F8E9,stroke:#689F38,stroke-width:1.5px,color:#33691E
```

#### 任务分发与执行

> **一句话看懂**：`pc_request()` 负责“发工单”，`pc_flush_slot()` 负责“领工单干活”（先 LRU 后 Flush List），`pc_wait_finished()` 负责“收工汇总”。

1. **`pc_request(min_n, lsn_limit)`（[buf0flu.cc:2608-2650](storage/innobase/buf/buf0flu.cc#L2608-L2650)）**：
   - 若 `min_n != ULINT_MAX`，先本地 `min_n = div_ceil(min_n, srv_buf_pool_instances)`；`page_cleaner->requested = (min_n > 0)`；记录 `lsn_limit`；
   - 遍历每个 slot：`slot->n_pages_requested` 通常**已经由 `page_recommendation()` 预填好**，`pc_request()` 只在 `min_n == ULINT_MAX`（如恢复/同步兜底）时置 `ULINT_MAX`，在 `min_n == 0` 时置 0；其余情况保留预填值；
   - 所有 slot 置 `PAGE_CLEANER_STATE_REQUESTED`；`n_slots_requested = n_slots`、`n_slots_flushing = 0`、`n_slots_finished = 0`；`os_event_set(page_cleaner->is_requested)` 唤醒 worker。
2. **`pc_flush_slot()`（[buf0flu.cc:2655-2745](storage/innobase/buf/buf0flu.cc#L2655-L2745)）**：worker 与 coordinator 都调用它来“领取一个 slot”：

```cpp
// [buf0flu.cc:2695-2737] 节选（有省略）：一个 slot 的刷脏主体
      const auto lru_start = std::chrono::steady_clock::now();

      /* Flush pages from end of LRU if required */
      slot->n_flushed_lru = buf_flush_LRU_list(buf_pool);
      ...
      if (!page_cleaner->is_running) {
        slot->n_flushed_list = 0;
      } else {
        /* Flush pages from flush_list if required */
        if (page_cleaner->requested) {
          const auto flush_list_start = std::chrono::steady_clock::now();

          slot->succeeded_list = buf_flush_do_batch(
              buf_pool, BUF_FLUSH_LIST, slot->n_pages_requested,
              page_cleaner->lsn_limit, &slot->n_flushed_list);
          ...
        } else {
          slot->n_flushed_list = 0;
          slot->succeeded_list = true;
        }
      }
      ...
    page_cleaner->n_slots_flushing--;
    page_cleaner->n_slots_finished++;
    slot->state = PAGE_CLEANER_STATE_FINISHED;
    ...
    if (page_cleaner->n_slots_requested == 0 &&
        page_cleaner->n_slots_flushing == 0) {
      os_event_set(page_cleaner->is_finished);
    }
```

   - 在 `page_cleaner->mutex` 下找第一个 `REQUESTED` 的 slot，取对应 `buf_pool_from_array(i)`；`n_slots_requested--`、`n_slots_flushing++`、状态置 `FLUSHING`；若 `n_slots_requested` 变为 0 就 `os_event_reset(is_requested)`；
   - 释放 `page_cleaner->mutex` 后先执行 **LRU 批量刷脏**：`slot->n_flushed_lru = buf_flush_LRU_list(buf_pool)`；
   - 若 `page_cleaner->requested` 为真，再执行 **Flush List 批量刷脏**：`buf_flush_do_batch(buf_pool, BUF_FLUSH_LIST, slot->n_pages_requested, page_cleaner->lsn_limit, &slot->n_flushed_list)`；
   - 重新拿 `page_cleaner->mutex`，更新计数、状态 `FINISHED`、时间/轮次；当没有 requested/flushing 的 slot 时 `os_event_set(is_finished)`；返回尚未处理的 slot 数。
3. **`pc_wait_finished(&n_flushed_lru, &n_flushed_list)`（[buf0flu.cc:2753-2790](storage/innobase/buf/buf0flu.cc#L2753-L2790)）**：
   - `os_event_wait(page_cleaner->is_finished)`；
   - 加 `page_cleaner->mutex`，断言所有 slot 为 `FINISHED`；累加各 slot 的 `n_flushed_lru/n_flushed_list`、合并 `succeeded_list`；把每个 slot 重置为 `STATE_NONE`、`n_pages_requested = 0`；`n_slots_finished = 0`；`os_event_reset(is_finished)`；`os_event_set(buf_flush_tick_event)`（唤醒在等待本轮结束的 checkpointer / `log_request_sync_flush()`）。
4. **LRU 批量刷脏入口 `buf_flush_LRU_list(buf_pool)`（[buf0flu.cc:1981-2005](storage/innobase/buf/buf0flu.cc#L1981-L2005)）**：
   - `scan_depth = min(withdraw_depth > srv_LRU_scan_depth ? min(withdraw_depth, LRU_len) : min(srv_LRU_scan_depth, LRU_len), ...)`（即取 `srv_LRU_scan_depth` 与当前 LRU 长度的较小值；缩容时至少覆盖 `withdraw_depth`）；
   - 调 `buf_flush_do_batch(buf_pool, BUF_FLUSH_LRU, scan_depth, /*lsn_limit=*/0, &n_flushed)`。
5. **批量框架 `buf_flush_do_batch()`（[buf0flu.cc:1811-1832](storage/innobase/buf/buf0flu.cc#L1811-L1832)）**：`buf_flush_start()`（`init_flush[type]=true`，经 `change_flush_state()` 维护 `no_flush[type]` 事件与 `init_flush`/`n_flush` 的一致性）→ `buf_flush_batch()`（[buf0flu.cc:1714-1747](storage/innobase/buf/buf0flu.cc#L1714-L1747)：LRU 走 `buf_do_LRU_batch()`；LIST 走 `buf_do_flush_list_batch()`）→ `buf_flush_end()`（`init_flush=false`、`try_LRU_scan=true`，并 `dblwr::force_flush()` 或 `buf_flush_sync_datafiles()` 把已经写到 doublewrite buffer 的页落盘，[buf0flu.cc:1782-1797](storage/innobase/buf/buf0flu.cc#L1782-L1797)）。等待某类刷脏全部完成可用 `buf_flush_await_no_flushing(buf_pool, type)`（等 `no_flush[type]` 事件，[buf0flu.cc:1799-1809](storage/innobase/buf/buf0flu.cc#L1799-L1809)）。

#### 两种批量刷脏：LRU List 与 Flush List

> **一句话看懂**：LRU 批量从“队尾最冷的页”里挑：干净的直接回收、脏的丢去异步写盘；Flush List 批量从“最老的脏页”开始按 `oldest_lsn` 刷，直到达到本轮数量或 `lsn_limit`。一个保空位，一个保 Redo / checkpoint。

##### 1. LRU 批量刷脏：buf_flush_LRU_list_batch

`buf_do_LRU_batch()`（[buf0flu.cc:1618-1632](storage/innobase/buf/buf0flu.cc#L1618-L1632)）先判断 `buf_LRU_evict_from_unzip_LRU()`，为真时先 `buf_free_from_unzip_LRU_list_batch()` 释放解压 frame，剩余配额交给 `buf_flush_LRU_list_batch()`（[buf0flu.cc:1530-1609](storage/innobase/buf/buf0flu.cc#L1530-L1609)）：

```cpp
// [buf0flu.cc:1541-1582] 节选（有省略）：从 LRU 尾部清理可淘汰页 / 刷脏页
  for (bpage = UT_LIST_GET_LAST(buf_pool->LRU);
       bpage != nullptr && count + evict_count < max &&
       free_len < srv_LRU_scan_depth + withdraw_depth &&
       lru_len > BUF_LRU_MIN_LEN;
       ++scanned, bpage = buf_pool->lru_hp.get()) {
    ...
    auto prev = UT_LIST_GET_PREV(LRU, bpage);
    buf_pool->lru_hp.set(prev);
    auto block_mutex = buf_page_get_mutex(bpage);

    if (bpage->was_stale()) {
      if (buf_page_free_stale(buf_pool, bpage)) {
        ++evict_count;
        mutex_enter(&buf_pool->LRU_list_mutex);
      }
    } else {
      auto acquired = mutex_enter_nowait(block_mutex) == 0;

      if (acquired && buf_flush_ready_for_replace(bpage)) {
        if (buf_LRU_free_page(bpage, true)) {
          ++evict_count;
          mutex_enter(&buf_pool->LRU_list_mutex);
        } else {
          mutex_exit(block_mutex);
        }
      } else if (acquired && buf_flush_ready_for_flush(bpage, BUF_FLUSH_LRU)) {
        mutex_exit(block_mutex);
        buf_flush_page_and_try_neighbors(bpage, BUF_FLUSH_LRU, max, &count);
      } else if (!acquired) {
        ut_ad(buf_pool->lru_hp.is_hp(prev));
      } else {
        mutex_exit(block_mutex);
      }
    }
    ...
    free_len = UT_LIST_GET_LEN(buf_pool->free);
    lru_len = UT_LIST_GET_LEN(buf_pool->LRU);
    withdraw_depth = buf_get_withdraw_depth(buf_pool);
  }
  buf_pool->lru_hp.set(nullptr);
```

要点：

- 调用者持 `LRU_list_mutex`；从 LRU 尾部开始，借助 hazard pointer `lru_hp` 遍历（保存前驱，防止释放当前页后链表变化）；
- 循环条件：本次已处理数 `< max`（`max` 即 `scan_depth`）且 `free_len < srv_LRU_scan_depth + withdraw_depth` 且 `lru_len > BUF_LRU_MIN_LEN(256)` —— **LRU 长度低于 256 时不再抽页，避免抖动**；
- 对候选页：
  - `was_stale()` → `buf_page_free_stale()`（直接从 LRU/page_hash 回收，`evict_count++`）；
  - 否则 **`mutex_enter_nowait(block_mutex)`**：LRU 批量刷脏不能用阻塞方式拿 block mutex，否则可能与“持 Page Latch 的线程需要推进 LRU”形成死锁；
  - 拿到 block mutex 且 `buf_flush_ready_for_replace()` → `buf_LRU_free_page(bpage, true)` 直接回收为 Free Block（`evict_count++`），成功后重新拿 `LRU_list_mutex`（`buf_LRU_free_page` 会释放它）；
  - 拿到且 `buf_flush_ready_for_flush(bpage, BUF_FLUSH_LRU)` → 释放 block mutex 后调 `buf_flush_page_and_try_neighbors(bpage, BUF_FLUSH_LRU, max, &count)` 发起异步写 IO（`count` 是“已提交写的页数”，`evict_count` 是“已直接回收的页数”，两者合计不能超过 `max`）；
  - 拿不到 block mutex → 跳过，继续向表头方向扫描。

##### 2. Flush List 批量刷脏：buf_do_flush_list_batch

`buf_do_flush_list_batch(buf_pool, min_n, lsn_limit)`（[buf0flu.cc:1644-1697](storage/innobase/buf/buf0flu.cc#L1644-L1697)）：

```cpp
// [buf0flu.cc:1659-1679] 节选
  for (buf_page_t *bpage = UT_LIST_GET_LAST(buf_pool->flush_list);
       count < min_n && bpage != nullptr && len > 0 &&
       bpage->get_oldest_lsn() < lsn_limit;
       bpage = buf_pool->flush_hp.get(), ++scanned) {
    buf_page_t *prev;
    ut_a(bpage->is_dirty());
    ut_ad(bpage->in_flush_list);

    prev = UT_LIST_GET_PREV(list, bpage);
    buf_pool->flush_hp.set(prev);

    buf_flush_page_and_try_neighbors(bpage, BUF_FLUSH_LIST, min_n, &count);

    ut_ad(flushed || buf_pool->flush_hp.is_hp(prev));
    --len;
  }
  buf_pool->flush_hp.set(nullptr);
```

- 持 `flush_list_mutex`；从 Flush List 尾部（`oldest_modification` 最小的一端）开始，用 hazard pointer `flush_hp` 保存前驱；
- 停止条件：`count >= min_n`、链表结束、或 `bpage->get_oldest_lsn() >= lsn_limit`（Sync Flush 用 `lsn_limit` 精确控制“只刷到目标 LSN”）；
- 每页调 `buf_flush_page_and_try_neighbors(bpage, BUF_FLUSH_LIST, min_n, &count)`；**Flush List 批量期间不能持有 block mutex**（Latch Order 不允许在持 `flush_list_mutex` 时再去获取 block mutex），所以在 `buf_flush_page_and_try_neighbors()` 内做“启发式检查 + 放锁 + 重查 + 刷页”。

##### 3. 公共的“尝试刷页+邻居”：buf_flush_page_and_try_neighbors

`buf_flush_page_and_try_neighbors()`（[buf0flu.cc:1394-1465](storage/innobase/buf/buf0flu.cc#L1394-L1465)）是 LRU 与 Flush List 批量共用的桥：

- 对 `BUF_FLUSH_LRU`：调用者持 `LRU_list_mutex`，这里先 `mutex_enter(block_mutex)` 拿 block mutex；
- 对 `BUF_FLUSH_LIST`：调用者持 `flush_list_mutex`，这里**不拿** block mutex，而是用不带 block mutex 的启发式检查 `buf_flush_was_ready_for_flush(bpage, flush_type)`（内部 `atomic=false`，只做 `is_dirty()` 与 `was_io_fixed()` 判断，[buf0flu.cc:508-567](storage/innobase/buf/buf0flu.cc#L508-L567)）；
- 若判断“看起来可刷”：

```cpp
// [buf0flu.cc:1424-1451] 节选（有省略）
  if (buf_flush_was_ready_for_flush(bpage, flush_type)) {
    buf_pool_t *buf_pool = buf_pool_from_bpage(bpage);
    if (flush_type == BUF_FLUSH_LRU) {
      mutex_exit(&buf_pool->LRU_list_mutex);
    }
    const page_id_t page_id = bpage->id;
    if (flush_type == BUF_FLUSH_LRU) {
      mutex_exit(block_mutex);
    } else {
      buf_flush_list_mutex_exit(buf_pool);
    }

    /* Try to flush also all the neighbors */
    *count += buf_flush_try_neighbors(page_id, flush_type, *count, n_to_flush);

    if (flush_type == BUF_FLUSH_LRU) {
      mutex_enter(&buf_pool->LRU_list_mutex);
    } else {
      buf_flush_list_mutex_enter(buf_pool);
    }
    flushed = true;
  } else if (flush_type == BUF_FLUSH_LRU) {
    mutex_exit(block_mutex);
    flushed = false;
  } else {
    flushed = false;
  }
```

即：**先释放 List mutex 与 block mutex（`buf_flush_page` 要求除 SINGLE 外不持 List mutex、只需 block mutex），再交给 `buf_flush_try_neighbors()` 在持 block mutex 的情况下重新精确检查并刷页；刷完返回后重新拿回 List mutex 继续遍历**。这解释了原文提到的“Flush List Mutex 级别比较低，放掉 Flush List Mutex 再去获取 Block Mutex”的场景。

另外两个“是否可刷”的判定函数（供上述路径调用）：

- `buf_flush_ready_for_replace(bpage)`（[buf0flu.cc:476-497](storage/innobase/buf/buf0flu.cc#L476-L497)）：可重定位（`io_fix == BUF_IO_NONE && buf_fix_count == 0`）且（`was_stale() || !is_dirty()`）；
- `buf_flush_ready_for_flush_gen(bpage, flush_type, atomic)`（[buf0flu.cc:508-557](storage/innobase/buf/buf0flu.cc#L508-L557)）：

```cpp
// [buf0flu.cc:538-554] 节选
  if (!bpage->is_dirty() ||
      (atomic ? bpage->get_io_fix() != BUF_IO_NONE : bpage->was_io_fixed())) {
    return false;
  }

  ut_ad(bpage->in_flush_list);

  switch (flush_type) {
    case BUF_FLUSH_LIST:
      return (buf_page_get_state(bpage) != BUF_BLOCK_REMOVE_HASH);
    case BUF_FLUSH_LRU:
    case BUF_FLUSH_SINGLE_PAGE:
      return true;
    ...
  }
```

即脏页、无挂起 IO、在 flush_list 上；`BUF_FLUSH_LIST` 还要求不是正在摘除的 `REMOVE_HASH` 过渡状态。

#### 刷写一个 Page：从 buf_flush_page 到 IO 完成

> **一句话看懂**：写一页的固定三步：① 给页挂“正在写”的牌子（`io_fix=BUF_IO_WRITE`）并拿 SX 锁；② 先确保 Redo 已落盘，再写页头 LSN、校验和，交给 doublewrite 写盘；③ IO 完成后摘牌、解锁、清脏，按需回收进 Free List。

单个 Page 异步写盘的主链路：`buf_flush_page()`（[buf0flu.cc:1051-1167](storage/innobase/buf/buf0flu.cc#L1051-L1167)）→ `buf_flush_write_block_low()`（[buf0flu.cc:943-1038](storage/innobase/buf/buf0flu.cc#L943-L1038)）→ `dblwr::write()` → IO 完成回调 `buf_page_io_complete()`（[buf0buf.cc:5759-6026](storage/innobase/buf/buf0buf.cc#L5759-L6026)）→ `buf_flush_write_complete()`（[buf0flu.cc:687-706](storage/innobase/buf/buf0flu.cc#L687-L706)）→ `buf_flush_remove()`（[buf0flu.cc:575-632](storage/innobase/buf/buf0flu.cc#L575-L632)）。

##### 1. buf_flush_page：加 Page Frame SX 锁、置 io_fix

调用前提：**已持有 `block_mutex`**；`BUF_FLUSH_SINGLE_PAGE` 时还持有 `LRU_list_mutex`，其他类型不能持有 LRU mutex（[buf0flu.cc:1055-1071](storage/innobase/buf/buf0flu.cc#L1055-L1071)）。核心步骤：

```cpp
// [buf0flu.cc:1096-1163] 节选（有省略）
  } else {
    rw_lock = &reinterpret_cast<buf_block_t *>(bpage)->lock;
    if (flush_type != BUF_FLUSH_LIST) {
      // LRU / SINGLE：尝试 nowait 拿 SX 锁（拿不到就跳过本页）
      flush = rw_lock_sx_lock_nowait(rw_lock, BUF_IO_WRITE, UT_LOCATION_HERE);
    } else {
      /* Will SX lock later */
      flush = true;
    }
  }

  if (flush) {
    buf_pool->change_flush_state(flush_type, [&] {
      buf_page_set_io_fix(bpage, BUF_IO_WRITE);
      buf_page_set_flush_type(bpage, flush_type);
      ++buf_pool->n_flush[flush_type];
      if (bpage->get_oldest_lsn() > buf_pool->max_lsn_io) {
        buf_pool->max_lsn_io = bpage->get_oldest_lsn();
      }
      // 可选：Dirty Page Tracking（track_page_lsn != LSN_MAX）-> arch_page_sys->track_page(...)
      ...
    });

    mutex_exit(block_mutex);
    if (flush_type == BUF_FLUSH_SINGLE_PAGE) {
      mutex_exit(&buf_pool->LRU_list_mutex);
    }

    if (flush_type == BUF_FLUSH_LIST && is_uncompressed &&
        !rw_lock_sx_lock_nowait(rw_lock, BUF_IO_WRITE, UT_LOCATION_HERE)) {
      if (!fsp_is_system_temporary(bpage->id.space()) && dblwr::is_enabled()) {
        dblwr::force_flush(flush_type, buf_pool_index(buf_pool));
      } else {
        buf_flush_sync_datafiles();
      }
      rw_lock_sx_lock_gen(rw_lock, BUF_IO_WRITE, UT_LOCATION_HERE);
    }

    if (bpage->get_flush_observer() != nullptr) {
      bpage->get_flush_observer()->notify_flush(buf_pool, bpage);
    }

    buf_flush_write_block_low(bpage, flush_type, sync);
  }
```

细节解释：

- **写 IO 用 `block->lock` 的 SX 锁**（`rw_lock_sx_lock_nowait/gen`，带 `BUF_IO_WRITE` pass 值）：
  - SX 与 S 不互斥：写 IO 读 frame 期间，读 Page 的线程仍可持有/获取 S 锁；
  - SX 与 SX/X 互斥：防止同时有另一个写 IO 或 X 锁修改人员写 frame；
  - 解压后的普通页（`is_uncompressed == true`）才需要 Frame 锁；压缩页（`BUF_BLOCK_ZIP_DIRTY`，无解压 frame）写的是 `zip.data`，不需要 `block->lock`；
- **`BUF_FLUSH_LRU` / `BUF_FLUSH_SINGLE_PAGE`**：用 `rw_lock_sx_lock_nowait`，如果此刻有人持有 X/SX 锁（正在改页），就放弃刷这个页（`flush=false`），避免在持 List mutex 时阻塞；
- **`BUF_FLUSH_LIST`**：先置 `flush=true`、更新 `io_fix/flush_type/n_flush`，释放 block mutex 后再尝试 SX 锁；若 `nowait` 失败，先 `dblwr::force_flush(flush_type, pool_index)`（若启用 dblwr）或 `buf_flush_sync_datafiles()`（唤醒模拟 AIO、等待 pending writes 被提交、`fil_flush_file_spaces()`），然后**阻塞式** `rw_lock_sx_lock_gen(...)`（[buf0flu.cc:1138-1147](storage/innobase/buf/buf0flu.cc#L1138-L1147)）；
- `buf_pool->change_flush_state(flush_type, lambda)`（[buf0buf.h:2546-2566](storage/innobase/include/buf0buf.h#L2546-L2566)）在 `flush_state_mutex` 下执行 lambda，并根据 `init_flush[type]` / `n_flush[type]` 是否仍处于 flushing 状态来 set/reset `no_flush[type]` 事件；
- `max_lsn_io` 记录已经开始写 IO 的页中最大的 `oldest_modification`；`track_page_lsn != LSN_MAX` 时还会调用 `arch_page_sys->track_page(...)` 做页跟踪（非本文重点）。

##### 2. buf_flush_write_block_low：强制 Redo 落盘、写 Page LSN/校验和、提交 dblwr

`buf_flush_write_block_low(bpage, flush_type, sync)`（[buf0flu.cc:943-1038](storage/innobase/buf/buf0flu.cc#L943-L1038)）在**不持任何 buf_pool/block 锁**（只持 SX 锁）的情况下执行：

```cpp
// [buf0flu.cc:973-994] 节选：WAL 约束——写数据页前先持久化 Redo
  /* Force the log to the disk before writing the modified block */
  if (!srv_read_only_mode) {
    const lsn_t flush_to_lsn = bpage->get_newest_lsn();

    if (!recv_recovery_is_on() &&
        ib::redo::handler->peek_first_nonpersisted_lsn() < flush_to_lsn) {
      ib::redo::must_succeed(
          ib::redo::handler->persist_smaller_than(
              flush_to_lsn,
              ib::redo::Handler_interface::Durability::FULLY_PERSISTED,
              ib::redo::Handler_interface::Origin::PAGE_FLUSHING),
          UT_LOCATION_HERE);
    }
  }
```

这就是 **WAL（Write-Ahead Logging）** 在刷脏路径上的强制点：本页 `newest_modification` 对应的 Redo 必须已经“fully persisted”到磁盘，才能把数据页写出去；否则崩溃恢复时若数据页比日志新，会无法前滚/校验不一致。

随后按页状态写入/校验页内容（[buf0flu.cc:996-1029](storage/innobase/buf/buf0flu.cc#L996-L1029)）：

- `BUF_BLOCK_ZIP_DIRTY`（压缩脏页）：`frame = bpage->zip.data`；把 `newest_lsn` 写到页头 `FIL_PAGE_LSN`（`mach_write_to_8(frame + FIL_PAGE_LSN, ...)`）；校验 zip checksum；
- `BUF_BLOCK_FILE_PAGE`（普通页）：`frame = zip.data ?: block->frame`；调用 `buf_flush_init_for_writing(block, frame, zip?, newest_lsn, checksum_disabled, false)`（[buf0flu.cc:758-936](storage/innobase/buf/buf0flu.cc#L758-L936)），其中：
  - 把 `newest_lsn` 写入页头 `FIL_PAGE_LSN` 与页尾 `UNIV_PAGE_SIZE - FIL_PAGE_END_LSN_OLD_CHKSUM`（[buf0flu.cc:830-836](storage/innobase/buf/buf0flu.cc#L830-L836)）；
  - 重新计算并写入页校验和（按 `innodb_checksum_algorithm`）；
  - debug 下断言新旧页 LSN 非递减（[buf0flu.cc:820-829](storage/innobase/buf/buf0flu.cc#L820-L829)）；
- 最后 `dblwr::write(flush_type, bpage, sync)`（[buf0flu.cc:1031](storage/innobase/buf/buf0flu.cc#L1031)；接口声明见 [buf0dblwr.h:191](storage/innobase/include/buf0dblwr.h#L191)）提交写 IO；`buf_LRU_stat_inc_io()` 累加 IO 统计；
- **Doublewrite 细节本文从略**：只关注调用点——`dblwr::write` 负责把页写到 doublewrite 区域并做异步写盘，完成时会回调 `buf_page_io_complete()`。

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 30, "rankSpacing": 44}}}%%
flowchart TD
    A(["buf_flush_page(flush_type, sync)<br/>入口：已持 block_mutex（SINGLE 还持 LRU mutex）"]) --> B{"普通页且非 LIST?<br/>尝试 rw_lock_sx_lock_nowait"}
    B -->|拿不到| SKIP["flush = false<br/>跳过本页"]
    B -->|"拿到，或 LIST 模式"| C["change_flush_state()：<br/>io_fix = BUF_IO_WRITE，flush_type，n_flush++<br/>max_lsn_io 更新"]
    C --> D["释放 block_mutex（SINGLE 也释放 LRU mutex）<br/>LIST 若未拿到 SX：force_flush / sync datafiles<br/>再阻塞拿 SX"]
    D --> E["notify_flush（Flush Observer）"]
    E --> F["buf_flush_write_block_low()：<br/>① Redo persist_smaller_than(newest_lsn)<br/>② 写 FIL_PAGE_LSN、重算校验和<br/>③ dblwr::write(flush_type, bpage, sync)"]
    F --> G["写 IO 完成 → buf_page_io_complete()<br/>io_type = BUF_IO_WRITE"]
    G --> H["buf_flush_write_complete()：<br/>buf_flush_remove() 摘 flush_list、set_clean<br/>io_fix = NONE，n_flush--，dblwr::write_complete()"]
    H --> I["rw_lock_sx_unlock_gen(block->lock, BUF_IO_WRITE)"]
    I --> J{"evict?<br/>LIST: 否；LRU: 是；SINGLE: 由调用方"}
    J -->|是| K(["buf_LRU_free_page(bpage, true)<br/>回收进 Free List"])
    J -->|否| L["释放 block_mutex"]
    classDef cEntry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cDecision fill:#FFFDE7,stroke:#F9A825,stroke-width:1.5px,color:#795548;
    classDef cProc fill:#F5F7FA,stroke:#607D8B,stroke-width:1px,color:#263238;
    classDef cDirty fill:#FCE4EC,stroke:#AD1457,stroke-width:1.5px,color:#880E4F;
    classDef cSkip fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100;
    classDef cOk fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px,color:#1B5E20;
    class A cEntry;
    class B,J cDecision;
    class C,D,E,F,G,H,I,L cProc;
    class SKIP cSkip;
    class K cOk;
```

##### 3. IO 完成后的清脏：buf_flush_write_complete

写 IO 完成后，`buf_page_io_complete()` 的 WRITE 分支（前文已引用 [buf0buf.cc:5993-6015](storage/innobase/buf/buf0buf.cc#L5993-L6015)）会：

1. 根据 `flush_type` 和传入的 `evict` 决定是否淘汰（`BUF_FLUSH_LIST` 永不淘汰；`BUF_FLUSH_LRU` 必然淘汰；`BUF_FLUSH_SINGLE_PAGE` 由调用方传给 `evict`；需要淘汰时先拿 `LRU_list_mutex` 再拿 `block_mutex`，[buf0buf.cc:5921-5952](storage/innobase/buf/buf0buf.cc#L5921-L5952)）；
2. 调用 `buf_flush_write_complete(bpage)`（[buf0flu.cc:687-706](storage/innobase/buf/buf0flu.cc#L687-L706)）：

```cpp
// [buf0flu.cc:687-706] 节选
void buf_flush_write_complete(buf_page_t *bpage) {
  auto buf_pool = buf_pool_from_bpage(bpage);

  ut_ad(mutex_own(buf_page_get_mutex(bpage)));
  ...
  const buf_flush_t flush_type = buf_page_get_flush_type(bpage);

  buf_pool->change_flush_state(flush_type, [&]() {
    buf_flush_remove(bpage);                       // 从 flush_list 摘除并 set_clean
    buf_page_set_io_fix(bpage, BUF_IO_NONE);
    --buf_pool->n_flush[flush_type];
  });

  if (!fsp_is_system_temporary(bpage->id.space()) && dblwr::is_enabled()) {
    dblwr::write_complete(bpage, flush_type);
  }
}
```

其中 **`buf_flush_remove(bpage)`（[buf0flu.cc:575-632](storage/innobase/buf/buf0flu.cc#L575-L632)）** 在持有 `block_mutex` 时调用：

- 拿 `flush_list_mutex`；
- **先** `flush_hp.adjust(bpage)`、`oldest_hp.adjust(bpage)`（hazard pointer 不能指向即将移除的节点）；
- 按状态移除：`BUF_BLOCK_ZIP_DIRTY` 改为 `BUF_BLOCK_ZIP_PAGE` 并 `UT_LIST_REMOVE(flush_list, bpage)`；`FILE_PAGE` 直接 `UT_LIST_REMOVE(flush_list, bpage)`；
- `bpage->set_clean()`：把 `oldest_modification` 清零；
- 若页上挂着 Flush Observer，调用 `observer->notify_remove(buf_pool, bpage)` 并清空 observer；
- 释放 `flush_list_mutex`；`stat.flush_list_bytes -= size`。

3. 回到 `buf_page_io_complete()`：普通页释放 `block->lock` 的 SX 锁（`rw_lock_sx_unlock_gen(&block->lock, BUF_IO_WRITE)`），`n_pages_written++`；若需要 `evict`，尝试 `buf_LRU_free_page(bpage, true)`（成功则已持锁状态已被该函数处理：LRU mutex 也一并释放），否则释放 `block_mutex`；若先前拿了 `LRU_list_mutex` 且未走 `buf_LRU_free_page()` 成功分支，则最后释放 `LRU_list_mutex`。

#### 邻近页刷脏

> **一句话看懂**：刷一页时看一眼“附近邻居脏没脏”：如果 `innodb_flush_neighbors` 打开，就把连续的脏页（或整个区域）一起刷，把小随机写凑成顺序大写入。默认 0 = 不刷邻居。

`buf_flush_try_neighbors(page_id, flush_type, n_flushed, n_to_flush)`（[buf0flu.cc:1241-1382](storage/innobase/buf/buf0flu.cc#L1241-L1382)）会在刷一个 victim Page 时尝试把物理相邻的脏页一起刷掉，以利用磁盘顺序写性能：

1. **决定刷脏区域 `[low, high)`**：
   - 若 `UT_LIST_GET_LEN(buf_pool->LRU) < BUF_LRU_OLD_MIN_LEN` 或 `srv_flush_neighbors == 0`：`low = page_no`，`high = page_no + 1`（只刷自己）；
   - 否则 `buf_flush_area = min(buf_pool->read_ahead_area, curr_size / 16)`，`low/high` 按 `buf_flush_area` 对齐到所在区域；
   - `srv_flush_neighbors == 1`：把 `[low, high)` 收缩到**连续的脏页区间**——向低地址逐个用 `buf_flush_check_neighbor()` 检查，遇到不可刷就停；向高地址同理；
   - `srv_flush_neighbors == 2`：整个 `[low, high)` 区域内的可刷页都尝试。
2. **遍历区域内页**（[buf0flu.cc:1308-1373](storage/innobase/buf/buf0flu.cc#L1308-L1373)）：
   - 用 `n_to_flush` 预算控制：若 `count + n_flushed >= n_to_flush`，除了原始 victim 页（`i <= page_no` 时把 `i` 跳到 `page_no`）外不再往后刷；
   - 对每个 `cur_page_id`：`buf_page_hash_get_s_locked()` 拿 Hash S 锁 → 若找到：`mutex_enter(block_mutex)` → 释放 Hash S 锁；
   - 特例：`flush_type == BUF_FLUSH_LIST` 且 `buf_flush_ready_for_flush()`、`buf_fix_count == 0`、`was_stale()` → `buf_page_free_stale()` 回收后继续；
   - 仅当（非 LRU 批量 或 `i == victim` 或 `buf_page_is_old(bpage)`）且 `buf_flush_ready_for_flush(bpage, flush_type)` 且（victim 或 `buf_fix_count == 0`）时，调用 `buf_flush_page(buf_pool, bpage, flush_type, false)`；成功则 `++count`，否则 `mutex_exit(block_mutex)`；不满足条件则 `mutex_exit(block_mutex)`；
   - 成功后 `buf_flush_page()` 已经释放了 block mutex（并可能释放了 LRU mutex）；失败时这里负责释放 block mutex。
3. `buf_flush_check_neighbor(page_id, flush_type)`（[buf0flu.cc:1195-1233](storage/innobase/buf/buf0flu.cc#L1195-L1233)）：Hash S 锁找到页并拿 block mutex 后判断：对 `BUF_FLUSH_LRU` 只接受 **Old 区**（`buf_page_is_old(bpage)`）的页（因为刚刷的页马上会被释放，不该把 New 区热页刷出去）；然后要求 `buf_flush_ready_for_flush(bpage, flush_type)`。

开关 `innodb_flush_neighbors`（[ha_innodb.cc:22699-22705](storage/innobase/handler/ha_innodb.cc#L22699-L22705)）在本仓库默认 **0（不刷邻居）**；需要顺序写收益的场景可设为 1 或 2。

### Flush List 顺序与 Checkpoint

> **一句话看懂**：Flush List 是“大致有序”的：头部新、尾部老，但多个线程同时插页会造成小范围乱序；`buf_flush_list_added` 把乱序限制在一个窗口（默认 2MB）内，checkpoint 用 `approx - order_lag` 的安全下界（`lwm`）推进，既快又不会把还没进链表的脏页漏掉。

前文多次提到 Flush List 是“大致按 `oldest_modification` 升序”，乱序窗口由 `buf_flush_list_added` 限制。这里把与 checkpoint 相关的两个工厂函数放在一起：

**`buf_pool_get_oldest_modification_approx()`（[buf0buf.cc:436-487](storage/innobase/buf/buf0buf.cc#L436-L487)）**：

- 遍历所有实例，对每个实例在 `flush_list_mutex` 下取一个“起点”：
  - 若 `oldest_hp` 指向的页非空则从它开始（`oldest_hp` 是上次扫描留下、被 hazard pointer 保护的指针，可减少重复从尾部扫描；[buf0buf.cc:455-460](storage/innobase/buf/buf0buf.cc#L455-L460)）；
  - 否则从 `UT_LIST_GET_LAST(buf_pool->flush_list)`（尾部）开始；
- 跳过系统临时表空间的页（它们没有 redo，不应阻塞 checkpoint 推进）；取第一个非临时页的 `get_oldest_lsn()`；把 `oldest_hp` 指向当前页（或若扫到空则置为 `UT_LIST_GET_FIRST`，便于下次从头部附近继续？源码 `buf_pool->oldest_hp.set(UT_LIST_GET_FIRST(buf_pool->flush_list))`，[buf0buf.cc:472-474](storage/innobase/buf/buf0buf.cc#L472-L474)）；
- 取所有实例中的最小值返回（0 表示没有脏页）。

注意：由于 Flush List 存在 `order_lag` 范围内的乱序，这个“尾部值”不保证是所有脏页中最小的 `oldest_lsn`（可能漏掉刚插入到头部/中间但 LSN 更小的页）；所以它是 **approx**。

**`buf_pool_get_oldest_modification_lwm()`（[buf0buf.cc:489-512](storage/innobase/buf/buf0buf.cc#L489-L512)）** 给出安全低水位：

```cpp
// [buf0buf.cc:489-512] 逐字
lsn_t buf_pool_get_oldest_modification_lwm(void) {
  const lsn_t lsn = buf_pool_get_oldest_modification_approx();

  if (lsn == 0) {
    return (0);
  }

  ut_a(log_is_data_lsn(lsn));

  const lsn_t lag = buf_flush_list_added->order_lag();

  ut_a(lag % OS_FILE_LOG_BLOCK_SIZE == 0);

  const lsn_t checkpoint_lsn = pages_persistence->get_checkpoint_lsn();

  ut_a(checkpoint_lsn != 0);

  if (lsn > lag) {
    return (std::max(checkpoint_lsn, lsn - lag));
  } else {
    return (checkpoint_lsn);
  }
}
```

即：**最老脏页的 `oldest_modification` 安全下界 = `max(当前 checkpoint_lsn, approx - order_lag)`**。checkpoint 在计算“可安全推进到的 LSN”时应使用这个 lwm，而不是 approx；`Adaptive_flush::set_flush_target_by_lsn()` 计算 `age` 时用的是 `approx`（它不需要这么强的安全性，只是启发式估算，且 `approx` 与 lwm 的差异已被 `order_lag` 窗口覆盖）。更完整的 checkpoint 计算与 Redo 空间管理见 [REDO 文档](/posts/mysql/innodb-redo-log/)。

> **本章人话小结**
> - 脏页在 MTR 提交时登记：`oldest_lsn` 只在首次变脏时确定，`newest_lsn` 每次推进；乱序窗口由 `buf_flush_list_added` 约束。
> - 刷脏三模式：Single（用户线程救急刷 1 页）、Sync（Redo 压力大，checkpointer 请求按 LSN 加急刷）、Batch（Page Cleaner 常态后台刷）。
> - Batch 的量 = 脏页比例 + Redo age + 动态速率三者融合 `/3`，封顶 `io_capacity_max`；写页必须先保证 Redo 持久化（WAL），IO 完成后清脏并按 flush 类型决定是否回收。

---

## 并发控制

> **这一章用大白话讲**：Buffer Pool 的锁从外到内分四层——**Hash 锁管“找页”、List 锁管“排队结构”、Block 锁管“页状态”、Page Frame 锁管“页内容”**。层与层之间按严格的 Latch Order 从高到低拿，避免死锁；`io_fix` / `buf_fix_count` 这些轻量状态牌让多数判断不用去抢最重的页锁。
>
> **打个比方**：目录柜（Hash）→ 排队表（List）→ 借阅卡（Block mutex）→ 书页本身（Frame lock），越往里越重，能在外层解决就别开里层的门。

InnoDB 中同时有大量线程竞争访问 Buffer Pool：所有通过 `buf_page_get_gen()` 取页的用户线程和后台线程、上一章的 page cleaner（coordinator + workers）、写 IO 完成时的 IO 线程、以及做 mtr 提交/刷脏收尾的线程。作为数据库的数据中枢，Buffer Pool 的并发能力直接决定数据库性能；源码中可以看到大量锁相关逻辑，经过多年细节优化。锁优化的思路无外乎：**降低锁粒度、缩短锁持有时间、消除锁请求**。按保护对象从外到内，Buffer Pool 的锁分为四层：

| 层次 | 锁 | 保护对象 | 粒度 |
| --- | --- | --- | --- |
| 1. Hash Map Lock | `page_hash` 的分区 `rw_lock_t` 数组 | `page_hash` 拉链查找与增删 | 按 `page_id.hash()` 分片，默认 16 把读写锁 |
| 2. List Mutex | `LRU_list_mutex`、`free_list_mutex`、`flush_list_mutex`、`flush_state_mutex`、`chunks_mutex` 等 | Hash 之外的链表与状态容器 | 每条链表/每类状态一把互斥锁 |
| 3. Block Mutex | `buf_block_t::mutex`（或 `buf_pool->zip_mutex`） | 单个 Page 的控制状态（`state`/`io_fix`/`access_time` 等） | 每 Block 一把互斥锁 |
| 4. Page Frame Lock | `buf_block_t::lock`（`rw_lock_t`） | 真正的页内容 `block->frame` | 每 Block 一把读写锁，支持 S/SX/X |

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px"}, "flowchart": {"curve": "basis", "nodeSpacing": 30, "rankSpacing": 44}}}%%
flowchart TB
    subgraph L1["① Hash Map Lock｜page_hash 分区读写锁（默认 16 把）"]
        HL["lookup：S 锁｜HASH_INSERT / HASH_DELETE：X 锁"]
    end
    subgraph L2["② List Mutex｜保护链表与状态容器"]
        LM["LRU_list_mutex｜free_list_mutex｜flush_list_mutex<br/>flush_state_mutex｜chunks_mutex …"]
    end
    subgraph L3["③ Block Mutex｜buf_block_t::mutex"]
        BM["保护 state / io_fix / flush_type / access_time …<br/>buf_page_can_relocate() 判断"]
    end
    subgraph L4["④ Page Frame Lock｜buf_block_t::lock"]
        FL["保护 block->frame（页内容）<br/>MTR：S / SX / X｜读 IO：pass-type X｜写 IO：SX"]
    end
    L1 -->|"越往外越粗"| L2
    L2 --> L3
    L3 --> L4
    classDef cL1 fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1;
    classDef cL2 fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20;
    classDef cL3 fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100;
    classDef cL4 fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C;
    class HL cL1;
    class LM cL2;
    class BM cL3;
    class FL cL4;
    style L1 fill:#F5FAFF,stroke:#64B5F6,stroke-width:1.5px,color:#0D47A1
    style L2 fill:#F6FFF6,stroke:#81C784,stroke-width:1.5px,color:#1B5E20
    style L3 fill:#FFFBF2,stroke:#FFB74D,stroke-width:1.5px,color:#E65100
    style L4 fill:#FDF5FF,stroke:#BA68C8,stroke-width:1.5px,color:#4A148C
```

### Hash Map Lock

> **一句话看懂**：`page_hash` 的读写锁不是一大把，而是按 `page_id.hash()` 拆成多把（默认 16 把）；查页只拿目标分区的 **S 锁**，插/删页才拿 **X 锁**，只有落到同一分区的请求才会互怼。

- `page_hash` 是链式哈希表，所有在 Buffer Pool 中的文件页都在其中；哈希 key 为 `page_id.hash()`（[buf0types.h:231-234](storage/innobase/include/buf0types.h#L231-L234)）；
- 为降低高并发取页在 Hash 上的竞争，InnoDB 用**分区锁**：建实例时把读写锁数组绑定到哈希表：`ib_create(2 * curr_size, LATCH_ID_HASH_TABLE_RW_LOCK, srv_n_page_hash_locks, MEM_HEAP_FOR_PAGE_HASH)`（[buf0buf.cc:1366-1368](storage/innobase/buf/buf0buf.cc#L1366-L1368)）；
- 锁数量必须是 2 的幂：`srv_n_page_hash_locks = ut_2_power_up(srv_n_page_hash_locks)`，要求 `<= MAX_PAGE_HASH_LOCKS = 1024`（[buf0buf.cc:1359-1364](storage/innobase/buf/buf0buf.cc#L1359-L1364)、[buf0buf.h:114](storage/innobase/include/buf0buf.h#L114)）；默认值 16（[srv0srv.cc:436](storage/innobase/srv/srv0srv.cc#L436)）；
- 系统变量 `innodb_page_hash_locks`（[ha_innodb.cc:22560-22566](storage/innobase/handler/ha_innodb.cc#L22560-L22566)）在本仓库位于 `#if defined UNIV_DEBUG || defined UNIV_PERF_DEBUG` 内，**非 debug/perf 构建不可配置**，保持 `srv_n_page_hash_locks = 16`；
- 取锁：`buf_page_hash_lock_get(buf_pool, page_id)` 返回 `hash_get_lock(buf_pool->page_hash, page_id.hash())`（[buf0buf.h:2611-2614](storage/innobase/include/buf0buf.h#L2610-L2614)）；
- 使用方式：
  - **查找**（`lookup()`，[buf0buf.cc:3850-3899](storage/innobase/buf/buf0buf.cc#L3850-L3899)）只对目标分区加 **S 锁**；命中后持 S 锁期间完成 `buf_block_fix()` 再释放（防止页在 fix 前被切走）；
  - **插入 / 删除**（`buf_page_init_for_read()` 建页、`buf_LRU_block_remove_hashed()` 摘页）加 **X 锁**；
  - `buf_page_hash_get_locked()`（[buf0buf.ic:892-955](storage/innobase/include/buf0buf.ic#L892-L955)）是“查到则返回 block 并把锁交给调用者、查不到则自动释放锁”的封装；`buf_page_hash_get_s_locked()` 等是常用封装；
- **Resize 下确认锁**：在线扩缩容会重建 `page_hash` 与锁数组（`buf_pool_resize_hash()`，[buf0buf.cc:2061](storage/innobase/buf/buf0buf.cc#L2061)），所以拿锁后都要用 `buf_page_hash_lock_s_confirm()` / `buf_page_hash_lock_x_confirm()`（[buf0buf.h:2616-2627](storage/innobase/include/buf0buf.h#L2616-L2627)）重新确认当前锁仍是目标分区对应的锁；
- 分区锁使得只有 `page_id.hash()` 落进同一分区的请求才相互竞争。

### List Mutex

> **一句话看懂**：每条链表/每种状态容器都有自己的一把 mutex，临界区只包住“真正动链表”的那几行；扫描链表时用 hazard pointer 记住前驱，放锁去刷页再回来时还能接着走，不让别人把指针抽掉。

Buffer Pool 的几类链表与状态容器各有独立互斥锁（成员声明 [buf0buf.h:2291-2316](storage/innobase/include/buf0buf.h#L2291-L2316)、[buf0buf.h:2388-2413](storage/innobase/include/buf0buf.h#L2388-L2413)）：

| 互斥锁 | 字段（类型） | 保护对象 |
| --- | --- | --- |
| `LRU_list_mutex` | `BufListMutex`（[L2300](storage/innobase/include/buf0buf.h#L2300)） | `LRU`、`LRU_old`、`LRU_old_len`、`unzip_LRU`、`lru_hp`/`lru_scan_itr`/`single_scan_itr`、`stat.LRU_bytes`、页面在 LRU 上的位置/`old` 标志 |
| `free_list_mutex` | `BufListMutex`（[L2303](storage/innobase/include/buf0buf.h#L2303)） | `free`、`withdraw`、`withdraw_target`、`in_free_list` |
| `flush_list_mutex` | `BufListMutex`（[L2391](storage/innobase/include/buf0buf.h#L2391)） | `flush_list`、页的 `list` 节点与 `oldest_modification` 写入、`flush_hp`/`oldest_hp`、`stat.flush_list_bytes` |
| `flush_state_mutex` | `ib_mutex_t`（[L2312](storage/innobase/include/buf0buf.h#L2312)） | `init_flush[]`、`n_flush[]`、`no_flush[]` 的一致性（见 `change_flush_state()`） |
| `chunks_mutex` | `BufListMutex`（[L2297](storage/innobase/include/buf0buf.h#L2297)） | `chunks`、`n_chunks`、`n_chunks_new`、`curr_size` 等 Chunk 分配/Resize 相关字段，以及 `buf_pool_should_madvise` |
| `zip_free_mutex` / `zip_hash_mutex` / `zip_mutex` | `BufListMutex` / `BufPoolZipMutex`（[L2306-2316](storage/innobase/include/buf0buf.h#L2306-L2316)） | 压缩页 buddy allocator / `zip_hash` / 仅压缩页描述符（`buf_page_get_mutex()` 对压缩页返回 `zip_mutex`） |

要点：

- **只保护容器本身，临界区尽量短**：例如 `buf_LRU_get_free_only()` 只在 `free_list_mutex` 下从 `free` 头摘一个块，随即释放（[buf0lru.cc:411-454](storage/innobase/buf/buf0lru.cc#L411-L454)）；`buf_flush_page_and_try_neighbors()` 在确认可刷后立即释放 `LRU_list_mutex` 或 `flush_list_mutex`，真正写盘时不持 List 锁（[buf0flu.cc:1431-1450](storage/innobase/buf/buf0flu.cc#L1431-L1450)）；
- **flush 状态锁的联动**：`buf_pool_t::is_flushing(type)` 定义为 `init_flush[type] || n_flush[type] > 0`（[buf0buf.h:2540-2543](storage/innobase/include/buf0buf.h#L2540-L2543)）；`change_flush_state()` 在 `flush_state_mutex` 下执行修改，并在 `is_flushing` 状态变化时 `os_event_reset/os_event_set(no_flush[type])`（[buf0buf.h:2546-2566](storage/innobase/include/buf0buf.h#L2546-L2566)）；`buf_flush_await_no_flushing()` 等待 `no_flush[type]`（[buf0flu.cc:1799-1809](storage/innobase/buf/buf0flu.cc#L1799-L1809)）；
- **遍历保护：hazard pointer + 迭代器**：`LRUHp lru_hp`、`LRUItr lru_scan_itr`、`LRUItr single_scan_itr`、`FlushHp flush_hp`、`FlushHp oldest_hp` 都受对应 List mutex 保护。做法是：扫描者通过 mutex 持有一个“保护节点指针”（hazard pointer），移除节点的一方在 `UT_LIST_REMOVE` **之前**必须调用 `buf_LRU_adjust_hp()` / `flush_hp.adjust()` / `oldest_hp.adjust()` 把扫描者的指针挪到前驱（例如 [buf0lru.cc:757-761](storage/innobase/buf/buf0lru.cc#L757-L761)、[buf0lru.cc:774-776](storage/innobase/buf/buf0lru.cc#L774-L776)、[buf0flu.cc:587-590](storage/innobase/buf/buf0flu.cc#L587-L590)）。否则扫描者释放 mutex 去刷当前页后，再回来时 `prev` 可能已被并发释放；有了 hazard pointer，移除方负责“接力”把前驱指针交到扫描者手里，从而避免每次放锁后都从 Table 尾重新扫描造成的 O(n²) 退化。

### Block Mutex

> **一句话看懂**：每页一把小锁，专门保护 `state / io_fix / access_time` 这些“状态卡”字段；判断“能不能淘汰、能不能刷、有没有在 IO”只要看状态卡，不必抢页内容锁。

每个 `buf_page_t` 都有一把“块互斥”，由 `buf_page_get_mutex(bpage)` 选择（[buf0buf.ic:380-394](storage/innobase/include/buf0buf.ic#L380-L394)）：

```cpp
// [buf0buf.ic:380-394] 逐字
static inline BPageMutex *buf_page_get_mutex(
    const buf_page_t *bpage) /*!< in: pointer to control block */
{
  buf_pool_t *buf_pool = buf_pool_from_bpage(bpage);

  switch (buf_page_get_state(bpage)) {
    case BUF_BLOCK_POOL_WATCH:
      ut_error;
    case BUF_BLOCK_ZIP_PAGE:
    case BUF_BLOCK_ZIP_DIRTY:
      return (&buf_pool->zip_mutex);
    default:
      return (&((buf_block_t *)bpage)->mutex);
  }
}
```

宏 `buf_page_mutex_enter/exit` 封装了加解锁（[buf0buf.h:2599-2608](storage/innobase/include/buf0buf.h#L2599-L2608)）。Block Mutex 保护的是 `buf_page_t` 中的**控制状态**：

- `state`、`io_fix`、`flush_type`、`access_time`、`freed_page_clock` 等（[buf0buf.h:1374-1379](storage/innobase/include/buf0buf.h#L1374-L1379) 的注释明确这些 bit-field 不能在未持 `buf_page_get_mutex()` 时修改；`io_fix` 的读写规则注释见 [L1390-1394](storage/innobase/include/buf0buf.h#L1390-L1394)）；
- `oldest_modification` 的写需同时持 block mutex 与 `flush_list_mutex`（[L1639-1648](storage/innobase/include/buf0buf.h#L1639-L1648)）；
- `buf_fix_count` 自身是原子变量，但“能否搬移/回收”的复合判断需要 block mutex 保证一致（`buf_page_can_relocate()` 要求 `mutex_own(buf_page_get_mutex(bpage))`，[buf0buf.ic:503-512](storage/innobase/include/buf0buf.ic#L503-L512)）。

Block Mutex 的意义：很多高频判断**不关心 Page 内容，只关心控制状态**，这些路径只需短暂持 block mutex，而不去抢重量级的 Page Frame Lock。例如：

- `buf_flush_ready_for_replace()`（[buf0flu.cc:476-497](storage/innobase/buf/buf0flu.cc#L476-L497)）：在 `LRU_list_mutex` + block mutex 下检查 `buf_page_can_relocate()` 与 `was_stale() || !is_dirty()`，据此判断能否换出；
- `buf_LRU_free_page()`（[buf0lru.cc:966-969](storage/innobase/buf/buf0lru.cc#L966-L969)）：持 block mutex 先做可回收性判断，然后再去拿 `page_hash` X 锁；
- `buf_page_io_complete()`（[buf0buf.cc:5952-6015](storage/innobase/buf/buf0buf.cc#L5952-L6015)）：在 block mutex 下完成 `io_fix` 状态回退与写完成/读完成收尾；
- `buf_LRU_scan_and_free_block()`、`buf_flush_LRU_list_batch()` 对候选页都是先 `mutex_enter_nowait(block_mutex)`（拿不到就跳过），避免阻塞。

**`BUF_IO_PIN` sticky**：当线程不得不释放 block mutex，但又要求该页暂时不能被 relocate / 从 flush_list 移除 / 从 LRU 移除（例如压缩页只释放 frame、需要把压缩描述符 `b` 保持 sticky）时，会把 `io_fix` 设为 `BUF_IO_PIN`（`buf_page_set_sticky()`，[buf0buf.ic:480-499](storage/innobase/include/buf0buf.ic#L480-L499)），之后 `buf_page_can_relocate()` 返回 false，直到 `buf_page_unset_sticky()` 清除。

### Page Frame Lock

> **一句话看懂**：`block->lock` 保护真正的 16KB 页内容：业务读写加 S / SX / X；**读 IO 用 pass-type X 锁**（等待者通过等 S 锁来等读完成）；**写 IO 用 SX 锁**（不挡读者、挡住其他写者）。

`buf_block_t::lock`（`BPageLock`，即 `rw_lock_t`，[buf0types.h:187](storage/innobase/include/buf0types.h#L187)）保护真正的 Page 内容 `block->frame`，也就是 B+Tree 文章中保护 Page 的 Latch。三种主要使用场景：

1. **MTR 访问 Page（业务 Latch）**：`buf_page_get_gen()` 的 `rw_latch` 参数决定加 `S` / `SX` / `X` / 不加；`mtr_add_page()` 调 `rw_lock_s_lock_gen` / `rw_lock_sx_lock_gen` / `rw_lock_x_lock_gen`（[buf0buf.cc:4182-4207](storage/innobase/buf/buf0buf.cc#L4182-L4207)）；debug 版通过 `buf_block_dbg_add_level(block, level)`（[buf0buf.ic:1082-1089](storage/innobase/include/buf0buf.ic#L1082-L1089)）登记 Latch level 并校验顺序；
2. **读 IO：pass-type X 锁**：`buf_page_init_for_read()` 在发起读 IO 前执行 `rw_lock_x_lock_gen(&block->lock, BUF_IO_READ, UT_LOCATION_HERE)`（[buf0buf.cc:5028](storage/innobase/buf/buf0buf.cc#L5028)），IO 完成时由 IO 线程在 `buf_page_io_complete()` 中 `rw_lock_x_unlock_gen(&block->lock, BUF_IO_READ)` 释放（[buf0buf.cc:5982](storage/innobase/buf/buf0buf.cc#L5982)）。**"pass-type"** 的含义：这把 X 锁不是给发起者自己“持有后释放”，而是让发起者/等待者通过“尝试获取 S 锁”来等待 X 锁释放，也就是等待读 IO 完成（参见 `buf_wait_for_read()`，[buf0buf.cc:3618-3633](storage/innobase/buf/buf0buf.cc#L3618-L3633) 的注释）；
3. **写 IO：SX 锁**：`buf_flush_page()` 对 `block->lock` 加 SX 锁（LRU/SINGLE 用 `rw_lock_sx_lock_nowait`，LIST 在释放 block mutex 后先用 nowait，失败后 `dblwr::force_flush` / `buf_flush_sync_datafiles` 再阻塞获取，[buf0flu.cc:1096-1102](storage/innobase/buf/buf0flu.cc#L1096-L1102)、[buf0flu.cc:1138-1147](storage/innobase/buf/buf0flu.cc#L1138-L1147)），IO 完成时由 `buf_page_io_complete()` 用 `rw_lock_sx_unlock_gen(&block->lock, BUF_IO_WRITE)` 释放（[buf0buf.cc:6000](storage/innobase/buf/buf0buf.cc#L6000)）：
   - SX 与 S **不互斥**：写 IO 期间其他读者仍可并发读 Page（读到的页内容在写盘期间是稳定的，因为写者持有 SX，X 锁改页需要 SX/X 互斥不能进）；
   - SX 与 SX/X **互斥**：不会同时有两个写 IO，也不会与正在改页的 X-latch 写者并发；
   - IO 完成后才解锁，保证 frame 内容在写盘期间不变。

补充要点：

- `block->lock.is_block_lock = true`（[buf0buf.cc:866](storage/innobase/buf/buf0buf.cc#L866)），debug 版对 block lock 使用 `SYNC_LEVEL_VARYING`，在每次加锁后由调用方用 `buf_block_dbg_add_level()` 赋予具体 level（如 B+Tree 索引页 level 按树高设定，见 [sync0types.h:326-330](storage/innobase/include/sync0types.h#L326-L330) 的说明）；
- **系统临时表空间**（`fsp_is_system_temporary`）的页不使用 `block->lock` 做 flush 与用户线程间的同步，而是用 block mutex + `io_fix`（`temp_space_page_handler()` 的注释：[buf0buf.cc:4223-4234](storage/innobase/buf/buf0buf.cc#L4223-L4234)；`check_state()` 里的 `m_is_temp_space && was_io_fixed()` 分支：[buf0buf.cc:4099-4118](storage/innobase/buf/buf0buf.cc#L4099-L4118)）；
- `buf_block_t::modify_clock`（[buf0buf.h:1906-1912](storage/innobase/include/buf0buf.h#L1906-L1912)）用于 B+Tree 乐观搜索：只要页上记录指针可能失效就自增（例如页被移出 LRU 时 [buf0lru.cc:1322](storage/innobase/buf/buf0lru.cc#L1322)），读路径可以在不加 Page Frame Latch 的情况下比较 `modify_clock` 判断之前缓存的记录指针是否仍有效，这属于“消除锁请求”的优化。

### 死锁避免：Latch Order

> **一句话看懂**：所有线程拿 Buffer Pool 相关锁都必须遵守同一个顺序：**高 level 先拿、低 level 后拿**（`CHUNKS → LRU_LIST → PAGE_HASH → BLOCK → … → FLUSH_LIST`）。顺序一致就不会你等我、我等你；debug 版 `lock_validate()` 会在违规时直接报错。
>
> **一句话防误解**：是“枚举值大的先拿”，也就是代码里 `LRU_list_mutex` 比 `block mutex` 先拿，不是反过来。

当多个锁需要同时持有，为避免死锁，InnoDB 规定了严格的 **Latch Order（`latch_level_t`，[sync0types.h:196-337](storage/innobase/include/sync0types.h#L196-L337)）**。Buffer Pool 相关的层级（[sync0types.h:219-227](storage/innobase/include/sync0types.h#L219-L227)）：

```cpp
// [sync0types.h:219-227] 逐字
  SYNC_BUF_FLUSH_LIST,
  SYNC_BUF_FLUSH_STATE,
  SYNC_BUF_ZIP_HASH,
  SYNC_BUF_FREE_LIST,
  SYNC_BUF_ZIP_FREE,
  SYNC_BUF_BLOCK,
  SYNC_BUF_PAGE_HASH,
  SYNC_BUF_LRU_LIST,
  SYNC_BUF_CHUNKS,
```

**方向（关键）**：`latch_level_t` 枚举中**数值越大，越先获取**；线程新申请的锁 level 必须 **不大于** 当前已持有的最近一个 latch 的 level。Debug 版校验在 `LatchDebug::lock_validate()`（[sync0debug.cc:227-252](storage/innobase/sync/sync0debug.cc#L227-L252)）中判断：只有 `latches->back().get_level() >= level` 才合法，否则报 “latch order violation” 并 `ut_error`。因此上述枚举**从下往上**（先高 level、后低 level）的获取顺序是：

```text
（先）SYNC_BUF_CHUNKS
   -> SYNC_BUF_LRU_LIST
   -> SYNC_BUF_PAGE_HASH
   -> SYNC_BUF_BLOCK
   -> SYNC_BUF_ZIP_FREE
   -> SYNC_BUF_FREE_LIST
   -> SYNC_BUF_ZIP_HASH
   -> SYNC_BUF_FLUSH_STATE
   -> SYNC_BUF_FLUSH_LIST（后）
```

简记为：**Chunk → LRU List → Page Hash → Block → Free List → Flush State → Flush List**（前者先拿，后者后拿）。这与原文“按图中顺序从下往上获取”一致（原文示意图里 `SYNC_BUF_LRU_LIST` 在下方、`SYNC_BUF_FLUSH_LIST` 在上方）。另外 `SYNC_BUF_FLUSH_LIST` 之前还有更外层的 `SYNC_FIL_SHARD`、`SYNC_PAGE_ARCH_OPER` 等（[sync0types.h:213-218](storage/innobase/include/sync0types.h#L213-L218)），`SYNC_DBLWR` 在 `SYNC_BUF_CHUNKS` 之后且数值更大（[sync0types.h:229](storage/innobase/include/sync0types.h#L229)），需要更早获取。

代码中的体现（可逐一验证）：

| 路径 | 加锁顺序 | 说明 |
| --- | --- | --- |
| `buf_page_init_for_read()`（[buf0buf.cc:4949-5032](storage/innobase/buf/buf0buf.cc#L4949-L5032)） | `LRU_list_mutex` → `page_hash` X 锁 → `block mutex` | LRU → PageHash → Block，严格递减；之后先放 LRU mutex，再对 `block->lock` 加 X（Frame latch level varying）并释放 hash/block |
| `buf_LRU_free_page()`（[buf0lru.cc:1002-1017](storage/innobase/buf/buf0lru.cc#L1002-L1017)） | 已持 `LRU_list_mutex` + `block mutex`；**先放 block mutex**，再拿 `page_hash` X 锁，再重拿 `block mutex` | 因为 `page_hash` 比 `block` 高，不能持 block mutex 去拿 hash 锁；LRU mutex 一直没有释放，最终同时持有 LRU → PageHash → Block |
| `buf_flush_note_oldest_modification()`（[buf0flu.cc:410-474](storage/innobase/buf/buf0flu.cc#L410-L474)） | 已持 `block mutex`（由 `buf_flush_note_modification()` 获取）→ 拿 `flush_list_mutex` | Block → FlushList，递减；`buf_flush_remove()`（[buf0flu.cc:575-585](storage/innobase/buf/buf0flu.cc#L575-L585)）同理 |
| `buf_flush_page()`（[buf0flu.cc:1051-1132](storage/innobase/buf/buf0flu.cc#L1051-L1132)） | 已持 `block mutex`（SINGLE 还持 `LRU_list_mutex`）→ `change_flush_state()` 拿 `flush_state_mutex` | Block → FlushState，递减（LRU 更高，也没问题） |
| `buf_flush_page_and_try_neighbors()`（[buf0flu.cc:1394-1465](storage/innobase/buf/buf0flu.cc#L1394-L1465)） | 已持 `flush_list_mutex`（或 `LRU_list_mutex`）→ 释放 list mutex 后才去拿 `block mutex` 刷页 | 持低 level 的 `flush_list_mutex` 时不能去拿高 level 的 `block mutex`，所以必须先放 Flush List Mutex（见 [buf0flu.cc:521-534](storage/innobase/buf/buf0flu.cc#L521-L534) 的专门注释） |
| `buf_page_free_stale()` 的 hash-locked 包装（[buf0buf.cc:5520-5568](storage/innobase/buf/buf0buf.cc#L5520-L5568)） | 已持 `page_hash` S 锁 → 不能直接拿 `LRU_list_mutex`（更高）→ 先 `buf_block_fix` 再释放 hash 锁 → 拿 `LRU_list_mutex` | 注释明确 “Hash lock is lower in order than the LRU list mutex, we have to release it in order to acquire the LRU mutex”（[buf0buf.cc:5538-5541](storage/innobase/buf/buf0buf.cc#L5538-L5541)） |
| `buf_page_io_complete()` 写完成（[buf0buf.cc:5921-6015](storage/innobase/buf/buf0buf.cc#L5921-L6015)） | `LRU_list_mutex`（若 evict）→ `block mutex` → `flush_state_mutex`（`change_flush_state`）→ `flush_list_mutex`（`buf_flush_remove`） | 递减：LRU(高) → Block → FlushState → FlushList(低) |

补充：

- **Latch Order 的检查**：`buf_block_dbg_add_level(block, SYNC_NO_ORDER_CHECK)` 等 debug 辅助在 [buf0buf.ic:1082-1089](storage/innobase/include/buf0buf.ic#L1082-L1089)；`SYNC_NO_ORDER_CHECK` 可关闭某次检查（[sync0types.h:333](storage/innobase/include/sync0types.h#L333)）；
- 只要能保证“后请求的锁 level 不大于当前已持锁 level”，同方向加锁就不会形成环；这是 InnoDB 避免 Buffer Pool 内部死锁的根本规则。

### 示例场景

> **一句话看懂**：把前面所有规则放进两个真实场景走一遍：**场景一**跟一个“页不在内存”的请求走完 7 步，看每步拿了什么锁；**场景二**对 Flush List / LRU List 两种批量刷脏列出加锁顺序表。配合上面的 Latch Order 看，锁的顺序就串起来了。

#### 场景一：换入一个 Page 的加锁过程

> **一句话看懂**：跟着一个“未命中”的请求走 7 步：查 Hash（S 锁）→ 找空块并淘汰旧页（LRU → Hash X → Block）→ 初始化新页并入 Old 区（同样顺序，最后加 pass-type X）→ 第二次查 Hash 命中并 FIX → 等读 IO 完成 → 加业务 Latch → MTR 提交放锁。

设想一个用户线程调用 `buf_page_get_gen(page_id, page_size, RW_S_LATCH 或 RW_X_LATCH, nullptr, Page_fetch::NORMAL, ..., &mtr)` 请求的 Page 不在内存，且 Free List 为空、需要从 LRU 尾部淘汰一个旧页来存放它。按源码执行顺序梳理每一步的锁（与原文 `page_get_lock.png` 的表对应并展开）：

| 阶段 | 执行的函数 | 关键动作与状态变化 | 当前持有的锁 |
| --- | --- | --- | --- |
| 0. 分派 | `buf_page_get_gen()`（[buf0buf.cc:4512-4537](storage/innobase/buf/buf0buf.cc#L4512-L4537)）→ `Buf_fetch_normal` 构造（[buf0buf.cc:3644-3648](storage/innobase/buf/buf0buf.cc#L3644-L3648)） | `buf_pool_get(page_id)` 选实例；无锁 | 无 |
| 1. 第一次查 Hash（未命中） | `Buf_fetch<T>::lookup()`（[buf0buf.cc:3850-3899](storage/innobase/buf/buf0buf.cc#L3850-L3899)） | `rw_lock_s_lock(m_hash_lock)` → `buf_page_hash_lock_s_confirm()` → `buf_page_hash_get_low()` 返回空 → `rw_lock_s_unlock(m_hash_lock)` | 期间：`page_hash` 分区 **S 锁**；返回后无 |
| 2a. 取 Free Block（需要淘汰） | `read_page()` → `buf_read_page()` → `buf_read_page_low()` → `buf_page_init_for_read()` → `buf_LRU_get_free_block()`（[buf0lru.cc:517-640](storage/innobase/buf/buf0lru.cc#L517-L640)）→ `buf_LRU_scan_and_free_block()`（[buf0lru.cc:362-383](storage/innobase/buf/buf0lru.cc#L362-L383)） | 进入 `buf_LRU_free_from_common_LRU_list()`：`mutex_enter(LRU_list_mutex)`；对 LRU 尾部候选：`mutex_enter(block_mutex)`（注意不是 nowait：用户线程拿空闲块可以等）→ `buf_flush_ready_for_replace()` 满足 → `buf_LRU_free_page(bpage, true)` | 期间：`LRU_list_mutex` → `block mutex` |
| 2b. 淘汰干净页 | `buf_LRU_free_page()`（[buf0lru.cc:956-1203](storage/innobase/buf/buf0lru.cc#L956-L1203)）→ `buf_LRU_block_remove_hashed()`（[buf0lru.cc:1297-1524](storage/innobase/buf/buf0lru.cc#L1297-L1524)） | 持 LRU + block mutex；校验可回收/非脏；**先释放 block mutex** → 拿 `page_hash` X 锁 → 重拿 block mutex → 重检；`buf_LRU_block_remove_hashed()`：从 LRU 摘除（`freed_page_clock++`）、`HASH_DELETE` 摘除 page_hash、状态置 `BUF_BLOCK_REMOVE_HASH`、释放 hash X 与 block mutex；随后 `buf_LRU_free_page()` 释放 `LRU_list_mutex`、清理 AHI；最终 `buf_LRU_block_free_non_file_page()` 在 `free_list_mutex` 下把块加入 `free`（批处理循环随后重新获取 `LRU_list_mutex`） | 期间：`LRU_list_mutex` → `page_hash` X 锁 → `block mutex`；块入 free 时仅 `free_list_mutex`；返回时均释放 |
| 2c. 初始化新 Page（入 Hash、入 LRU Old 区） | `buf_page_init_for_read()`（[buf0buf.cc:4949-5032](storage/innobase/buf/buf0buf.cc#L4949-L5032)） | `mutex_enter(LRU_list_mutex)` → `rw_lock_x_lock(hash_lock)` → 再次确认不在池 → `buf_page_mutex_enter(block)` → `buf_page_init()`（`HASH_INSERT`）→ `mark_for_read_io()` → `buf_page_set_io_fix(bpage, BUF_IO_READ)` → `buf_LRU_add_block(bpage, true)` → `mutex_exit(LRU_list_mutex)` → `rw_lock_x_lock_gen(&block->lock, BUF_IO_READ, ...)`（pass-type X）→ `rw_lock_x_unlock(hash_lock)` → `buf_page_mutex_exit(block)`；`n_pend_reads++` | 期间：`LRU_list_mutex` → `page_hash` X 锁 → `block mutex` → `block->lock` X；**最终只持有 `block->lock` 的 pass-type X 锁** |
| 2d. 发起读 IO | `buf_read_page_low()` → `fil_io(IORequest::Type::READ, sync=true, ..., bpage, ...)`（[buf0rea.cc:121-122](storage/innobase/buf/buf0rea.cc#L121-L122)） | 提交 IO（同步或异步由 AIO 决定）；IO 完成由 `buf_page_io_complete()` 收尾 | 仅 `block->lock` 的 pass-type X 锁 |
| 3. 第二次查 Hash（命中） | `Buf_fetch_normal::get()` 循环（[buf0buf.cc:3737-3773](storage/innobase/buf/buf0buf.cc#L3737-L3773)）→ `lookup()` | `page_hash` 分区 S 锁 → 找到 block → `was_stale()` 为 false → `buf_block_fix(block)`（`buf_fix_count: 0→1`）→ 释放 S 锁 | 期间：`page_hash` S；之后：无（仅有 `buf_fix_count>0`） |
| 4. 检查与等待 | `Buf_fetch<T>::single_page()`（[buf0buf.cc:4323-4471](storage/innobase/buf/buf0buf.cc#L4323-L4471)） | `check_state()` 返回 `DB_SUCCESS`（FILE_PAGE）；首次访问在 `block mutex` 下写 `access_time`；`buf_page_make_young_if_needed()`（可能短暂拿 `LRU_list_mutex`）；`buf_wait_for_read()`（对 `block->lock` 做 S 锁/解锁，等待 pass-type X 释放） | 期间：短暂 `block mutex`、可能短暂 `LRU_list_mutex`；等待时无锁（`buf_fix_count` 保护页不被回收） |
| 5. IO 完成（IO 线程） | `buf_page_io_complete()` READ 分支（[buf0buf.cc:5970-5991](storage/innobase/buf/buf0buf.cc#L5970-L5991)） | `mutex_enter(block_mutex)` → `io_fix = BUF_IO_NONE` → `rw_lock_x_unlock_gen(&block->lock, BUF_IO_READ)`（释放 pass-type X，唤醒等待 S 锁的线程）→ `mutex_exit` → `n_pend_reads--`、`n_pages_read++` | 期间：`block mutex` |
| 6. 调用者加业务 Latch | `single_page()` 继续 → `mtr_add_page(block)`（[buf0buf.cc:4177-4208](storage/innobase/buf/buf0buf.cc#L4177-L4208)） | `buf_wait_for_read()` 返回；按 `rw_latch` 加 `block->lock` 的 S / SX / X 锁；`mtr_memo_push(m_mtr, block, fix_type)` 入 memo；首次访问触发 `buf_read_ahead_linear()` | 返回时：`buf_fix_count=1` 且持有 `block->lock` 的业务 Latch（mtr 持有） |
| 7. MTR 提交 | `mtr_t::commit()` → `memo_slot_release()`（[mtr0mtr.cc:245-263](storage/innobase/mtr/mtr0mtr.cc#L245-L263)） | `buf_page_release_latch(block, slot->type)` 释放 `block->lock`；`buf_block_unfix(block)` 使 `buf_fix_count: 1→0` | 全部释放；页留在 LRU（Old 区，若期间未被 make young） |

从表中可以看出原文总结的三点：

1. **每种锁都限制在真正操作其保护数据结构的较小范围内**（Hash S 锁在 fix 后立刻放、block mutex 在加 Frame latch 前放、写盘前不持 List 锁）；
2. **需要同时持有多把锁时严格遵守 Latch Order**：`LRU_list_mutex` → `page_hash` X 锁 → `block mutex`（以及后续 `block->lock` 的 varying level），通过“先释放低级别 `block mutex`、再获取高级别 `page_hash` X 锁、再重拿 `block mutex`”实现；
3. **IO 过程中除 Page Frame Lock（读为 X、写为 SX）外不持有任何锁**，并通过 `io_fix` 让 LRU 扫描、换出等控制路径无需等待 Page Frame Lock 就能判断“正在 IO，不可回收”。

```mermaid
%%{init: {"theme": "base", "themeVariables": {"fontFamily": "PingFang SC, Microsoft YaHei, sans-serif", "fontSize": "13px", "actorBkg": "#E3F2FD", "actorBorder": "#1565C0", "actorTextColor": "#0D47A1", "signalColor": "#455A64", "signalTextColor": "#263238", "labelBoxBkgColor": "#FFF8E1", "labelBoxBorderColor": "#F9A825", "noteBkgColor": "#FFFDE7", "noteBorderColor": "#F9A825", "noteTextColor": "#5D4037"}, "sequence": {"mirrorActors": false, "actorMargin": 30, "messageMargin": 30}}}%%
sequenceDiagram
    autonumber
    participant U as 用户线程
    participant S as Hash / LRU / Free 链表
    participant B as buf_block_t
    participant IO as IO 线程 / 磁盘
    rect rgb(232, 245, 233)
    Note over U,S: ① 查 Hash：未命中
    U->>S: lookup()：page_hash S 锁 → 没找到 → 放锁
    end
    rect rgb(255, 243, 224)
    Note over U,B: ② 准备空块并初始化新页
    U->>S: buf_page_init_for_read()：LRU → page_hash X → block mutex
    Note over S: buf_page_init() HASH_INSERT<br/>io_fix = BUF_IO_READ，插入 LRU Old 区
    U->>B: rw_lock_x_lock_gen(block->lock, BUF_IO_READ)（pass-type X）
    U->>S: 释放 LRU_list_mutex、page_hash X、block mutex
    U->>IO: fil_io(READ, ...) 提交读 IO
    end
    rect rgb(227, 242, 253)
    Note over U,IO: ③ 等读完成并拿到业务 Latch
    U->>S: 再次 lookup()：page_hash S → buf_block_fix() → 放锁
    U->>B: buf_wait_for_read()：等待 block->lock 的 S 锁
    IO->>B: buf_page_io_complete()：io_fix = NONE；释放 pass-type X
    U->>B: mtr_add_page()：加 S / SX / X 业务 Latch，记入 m_memo
    end
    Note over U,B: ④ 用完 mtr_commit()：先放 Latch，再 buf_block_unfix()
```

#### 场景二：批量刷脏的加锁过程

> **一句话看懂**：两张表分别走“Flush List 批量”和“LRU 批量”：共同点是“持 List 锁时绝不去拿 Block 锁”，刷页前先放 List 锁；IO 完成时再按 `LRU → Block → FlushState → FlushList` 的降序收回。

原文在“示例场景”之外还附了 Flush List 刷脏与 LRU List 刷脏的加锁图；这里用两张表对照 trunk 源码重建。

**A. Flush List 批量刷脏（`buf_flush_do_batch(BUF_FLUSH_LIST)`）**

| 步骤 | 函数 | 操作与持锁 |
| --- | --- | --- |
| 1 | `pc_flush_slot()` → `buf_flush_do_batch(BUF_FLUSH_LIST, ...)` → `buf_flush_start()`（[buf0flu.cc:1765-1777](storage/innobase/buf/buf0flu.cc#L1765-L1777)） | `change_flush_state()` 拿 `flush_state_mutex`，置 `init_flush[LIST]=true`，释放 |
| 2 | `buf_do_flush_list_batch()`（[buf0flu.cc:1644-1697](storage/innobase/buf/buf0flu.cc#L1644-L1697)） | 拿 **`flush_list_mutex`**，从尾部用 `flush_hp` 遍历 |
| 3 | `buf_flush_page_and_try_neighbors(bpage, BUF_FLUSH_LIST, ...)`（[buf0flu.cc:1394-1465](storage/innobase/buf/buf0flu.cc#L1394-L1465)） | 持 `flush_list_mutex` 做**启发式** `buf_flush_was_ready_for_flush(bpage, LIST)`（不带 block mutex，只读 `is_dirty()`/`was_io_fixed()`，[buf0flu.cc:521-539](storage/innobase/buf/buf0flu.cc#L521-L539)）；若“看起来可刷”：记录 `page_id`，**释放 `flush_list_mutex`** |
| 4 | `buf_flush_try_neighbors(page_id, LIST, ...)`（[buf0flu.cc:1241-1382](storage/innobase/buf/buf0flu.cc#L1241-L1382)） | 对每个候选页：`buf_page_hash_get_s_locked()` 拿 **`page_hash` S 锁** → `mutex_enter(block_mutex)` 拿 **`block mutex`** → 释放 `page_hash` S 锁；在 block mutex 下精确检查 `buf_flush_ready_for_flush(bpage, LIST)` 且（邻居页）`buf_fix_count==0` → `buf_flush_page(buf_pool, bpage, BUF_FLUSH_LIST, false)` |
| 5 | `buf_flush_page()`（[buf0flu.cc:1051-1167](storage/innobase/buf/buf0flu.cc#L1051-L1167)） | 已持 `block mutex`：`change_flush_state()` 内拿 **`flush_state_mutex`**，置 `io_fix=BUF_IO_WRITE`、`flush_type=LIST`、`n_flush++`；**释放 `block mutex`**；`rw_lock_sx_lock_nowait(&block->lock, BUF_IO_WRITE)`；失败则 `dblwr::force_flush()` / `buf_flush_sync_datafiles()` 后阻塞 `rw_lock_sx_lock_gen()`；`notify_flush`；`buf_flush_write_block_low()`（Redo 持久化 + 写 FIL_PAGE_LSN/checksum + `dblwr::write()`，**只持 `block->lock` SX 锁**） |
| 6 | 回到 `buf_flush_page_and_try_neighbors()` | 刷新完邻居后**重新拿 `flush_list_mutex`**（[buf0flu.cc:1446-1450](storage/innobase/buf/buf0flu.cc#L1446-L1450)），继续 `buf_do_flush_list_batch()` 的循环 |
| 7 | `buf_do_flush_list_batch()` 结束 → `buf_flush_end()`（[buf0flu.cc:1782-1797](storage/innobase/buf/buf0flu.cc#L1782-L1797)） | 释放 `flush_list_mutex`；`change_flush_state()`（`flush_state_mutex`）把 `init_flush[LIST]=false`、`try_LRU_scan=true`；`dblwr::force_flush()` 或 `buf_flush_sync_datafiles()` |
| 8 | IO 完成后 IO 线程：`buf_page_io_complete()` WRITE 分支（[buf0buf.cc:5921-6015](storage/innobase/buf/buf0buf.cc#L5921-L6015)） | `flush_type == BUF_FLUSH_LIST` → `evict` 不成立，不拿 LRU mutex；`mutex_enter(block_mutex)` → `buf_flush_write_complete()`：`change_flush_state()`（`flush_state_mutex`）→ `buf_flush_remove()` 拿 `flush_list_mutex` 摘除并 `set_clean()` → `io_fix=BUF_IO_NONE`、`n_flush--`；`rw_lock_sx_unlock_gen(&block->lock, BUF_IO_WRITE)`；`n_pages_written++`；释放 block mutex |

该路径的加锁序列体现：持 `flush_list_mutex` 时**绝不获取 `block mutex`**（先放 List 锁），而 IO 完成时从 `block mutex` → `flush_state_mutex` → `flush_list_mutex` 逐级下降；`page_hash` S 锁（高）与 `block mutex`（低）短暂嵌套后立即释放 hash。

**B. LRU List 批量刷脏（`buf_flush_do_batch(BUF_FLUSH_LRU)`）**

| 步骤 | 函数 | 操作与持锁 |
| --- | --- | --- |
| 1 | `pc_flush_slot()` → `buf_flush_LRU_list()`（[buf0flu.cc:1981-2005](storage/innobase/buf/buf0flu.cc#L1981-L2005)）→ `buf_flush_do_batch(BUF_FLUSH_LRU, scan_depth, 0, ...)` | `buf_flush_start()`（`flush_state_mutex`）；`buf_flush_batch()` 持有 **`LRU_list_mutex`** 调 `buf_do_LRU_batch()`（[buf0flu.cc:1618-1632](storage/innobase/buf/buf0flu.cc#L1618-L1632)） |
| 2 | `buf_flush_LRU_list_batch()`（[buf0flu.cc:1530-1609](storage/innobase/buf/buf0flu.cc#L1530-L1609)） | 持 `LRU_list_mutex`，用 `lru_hp` 从尾部遍历；对候选页 **`mutex_enter_nowait(block_mutex)`**（拿不到直接跳过，避免死锁）；拿到后：<br>① `buf_flush_ready_for_replace()` → `buf_LRU_free_page()`：内部按 LRU → PageHash X → Block 的顺序完成摘除并放锁，成功后在批次里重新 `mutex_enter(LRU_list_mutex)`；<br>② `buf_flush_ready_for_flush(bpage, BUF_FLUSH_LRU)` → 释放 block mutex，调 `buf_flush_page_and_try_neighbors(bpage, BUF_FLUSH_LRU, max, &count)` |
| 3 | `buf_flush_page_and_try_neighbors(bpage, BUF_FLUSH_LRU, ...)` | 持 `LRU_list_mutex`：先 `mutex_enter(block_mutex)`（LRU → Block 合法）；持 block mutex 做 `buf_flush_was_ready_for_flush(bpage, LRU)`；若可刷：**先释放 `LRU_list_mutex`，再释放 `block mutex`**，调用 `buf_flush_try_neighbors()`；返回后重新拿 `LRU_list_mutex` 继续扫描（[buf0flu.cc:1431-1450](storage/innobase/buf/buf0flu.cc#L1431-L1450)） |
| 4 | `buf_flush_try_neighbors(page_id, LRU, ...)` | 对区域内页（LRU flush 只考虑 `buf_page_is_old(bpage)` 的邻居，[buf0flu.cc:1355-1358](storage/innobase/buf/buf0flu.cc#L1355-L1358)）：`page_hash` S 锁 → `block mutex` → 放 hash S 锁 → `buf_flush_page(..., BUF_FLUSH_LRU, false)`：`flush_type != LIST` → `rw_lock_sx_lock_nowait(&block->lock, BUF_IO_WRITE)`（持 block mutex 尝试；失败则 `flush=false` 跳过），成功则 `change_flush_state()`（`flush_state_mutex`，此时持 block mutex、不持 LRU mutex：Block → FlushState 合法），释放 block mutex 后 `buf_flush_write_block_low()`（只持 SX 锁） |
| 5 | 批次结束 | `buf_do_LRU_batch()` 返回后 `mutex_exit(&LRU_list_mutex)`（[buf0flu.cc:1731-1734](storage/innobase/buf/buf0flu.cc#L1731-L1734)）；`buf_flush_end()`（`flush_state_mutex`、`dblwr::force_flush`/sync datafiles） |
| 6 | IO 完成后 IO 线程 | `buf_page_io_complete()` WRITE 分支：`flush_type == BUF_FLUSH_LRU` → 强制 `evict = true`；**先拿 `LRU_list_mutex`，再拿 `block_mutex`**（[buf0buf.cc:5929-5952](storage/innobase/buf/buf0buf.cc#L5929-L5952)）→ `buf_flush_write_complete()`：`change_flush_state()`（`flush_state_mutex`）→ `buf_flush_remove()`（`flush_list_mutex`，`set_clean`）→ `io_fix=NONE` → `n_flush--`；`rw_lock_sx_unlock_gen(&block->lock, BUF_IO_WRITE)`；`n_pages_written++`；因为 `evict` 且此时页已干净（`set_clean`）+ 没被 fix，`buf_LRU_free_page(bpage, true)` 把它从 LRU/hash 摘除并回收进 Free List（内部处理 LRU mutex/block mutex 的释放）；若不能回收则释放 block mutex 后释放 LRU mutex |

**C. Single Flush 的加锁差异（简述）**：用户线程在 `buf_LRU_get_free_block()` → `buf_flush_single_page_from_LRU()` 中**同时持有 `LRU_list_mutex` 与 `block_mutex`** 调用 `buf_flush_page(..., BUF_FLUSH_SINGLE_PAGE, /*sync=*/true)`；`buf_flush_page` 对无解压 frame 的页不做 SX 尝试、对普通页先 `rw_lock_sx_lock_nowait`（持 block mutex），成功后 `change_flush_state()`（FlushState），然后释放 block mutex 与 LRU mutex，通过 `buf_flush_write_block_low()` 发起**同步**写 IO（`sync=true` 最终以 `evict_after_write=true` 调用 `fil_io()`，[buf0dblwr.cc:1702-1703](storage/innobase/buf/buf0dblwr.cc#L1702-L1703)、[fil0fil.cc:7338](storage/innobase/fil/fil0fil.cc#L7338)）；IO 完成在调用线程/回调中按 SINGLE 的 `evict=true` 回收该页。它的持锁顺序与 LRU 批量一致：LRU → Block → FlushState，之后只持 Frame SX 做 IO。

> **本章人话小结**
> - 四层锁：Hash Map Lock → List Mutex → Block Mutex → Page Frame Lock，越往外越粗、越往里越重。
> - Latch Order 方向：枚举值大的先拿（Chunk → LRU → PageHash → Block → Free → FlushState → FlushList）；持低级别锁时绝不能去拿高级别锁。
> - 状态牌（`buf_fix_count` / `io_fix`）让大量控制判断只碰 Block Mutex，不必抢 Page Frame Lock；两个示例场景把取页与两种批量刷脏的持锁矩阵逐一走了一遍。

---

## 总结

> **这一章用大白话讲**：把全文压成一张“速查卡”：先回顾原文要点，再给源码视角的补充、关键参数默认值，以及一条从 `buf_page_get_gen` 出发的源码阅读路线。读完只记三句话也够：**FIX 防淘汰、MTR 统一释放；LRU 两段防扫描；Flush 两线（LRU + Flush List）保空位和 Redo。**

### 原文要点回顾

> **一句话看懂**：按原文顺序把 6 个主题各用一两句话复述，适合复习时快速过一遍；细节都在前面对应章节里。

- **背景**：Buffer Pool 协调内存与磁盘的 Page 交换，对外是 FIX-UNFIX 接口；核心目标是最小化磁盘 IO；Redo/Undo 让它能独立选择替换与刷脏策略；替换算法要在 Age 与 References 间权衡，InnoDB 用 Midpoint LRU 抵抗大 Scan 污染。
- **使用方式**：`buf_page_get_gen()` 是 FIX 入口；`buf_block_fix()` 增加 `buf_fix_count` 防换出；`block->lock` 加读写 Latch（S/SX/X）；`mtr_memo_push()` 登记到 mtr memo；`mtr_commit()` 时 `memo_slot_release()` 统一放锁与 UNFIX。
- **组织结构**：多个 `buf_pool_t` 实例（按 `(space, page_no >> 6)` 哈希映射，降低锁冲突）→ Chunk（默认 128MB，支持在线扩缩容）→ `buf_block_t` + `buf_page_t` + `frame`；`page_hash` 负责查找，LRU/Free/Flush 三条链表分别承担替换、空闲管理与脏页刷盘。
- **获取 Page**：命中则 FIX + 加 Latch 返回；未命中则 `buf_LRU_get_free_block()`（Free List → LRU 扫描淘汰 → Single Flush）拿块 → `buf_page_init_for_read()` 初始化元信息、入 Hash、插入 LRU Old 区、置 `io_fix=BUF_IO_READ` 并加 pass-type X 锁 → 发起 `fil_io` → `buf_page_io_complete()` 完成读 IO 并释放 pass-type X 锁；支持随机预读与线性预读。
- **LRU 实现**：Midpoint Insertion；`LRU_old` 维护在约 3/8（`LRU_old_ratio` 默认 378/1024，Tolerance 20，LRU 长度需 ≥512 才建立 midpoint）；新读入页进 Old 区；`buf_page_make_young_if_needed()` 用“Old 区需从首次访问起满 `old_blocks_time`”“非 Old 区需离上次 head 插入后累计移除数超过约 1/6 池大小（`buf_page_peek_if_young`）”来避免频繁移动与 Scan 污染；淘汰用 `buf_LRU_free_page()`，脏页不可直接丢弃。
- **Flush**：脏页在 mtr commit 时通过 `buf_flush_note_modification` 更新 `newest_lsn`，首次变脏设置 `oldest_lsn` 并插入 Flush List；三种 Flush 模式（Single / Sync / Batch）；Page Cleaner 由 Coordinator + Workers 组成，`Adaptive_flush::page_recommendation()` 综合脏页比例（`get_pct_for_dirty`）、Redo age（`get_pct_for_lsn`，超线性）与动态速率（`page_avg_rate`、`pages_for_lsn`）算出每轮刷脏量，经 `pc_request/pc_flush_slot` 分发；`buf_flush_page()` 拿 SX 锁、置 `io_fix=BUF_IO_WRITE`、`buf_flush_write_block_low()` 先强制 Redo 持久化（WAL）再写 Page LSN/校验和并经 `dblwr::write()` 落盘；IO 完成后 `buf_page_io_complete()` 清脏、解锁、按需淘汰。
- **并发控制**：按保护对象从外到内分四层——Hash Map Lock（分区读写锁）、List Mutex（各链表独立 mutex）、Block Mutex（页控制状态）、Page Frame Lock（页内容）；通过 `latch_level_t` 的严格 Latch Order（**枚举值大的先获取：Chunk → LRU → PageHash → Block → Free → FlushState → FlushList**）避免死锁；`io_fix` / `buf_fix_count` 让控制路径无需争抢 Page Frame Lock。

### 源码视角的补充

> **一句话看懂**：补充原文没展开或 trunk 变化大的地方：状态机字段、stale page、buffer fix 与 Latch 分离、`Pages_persistence` 桥接、Latch Order 方向。

- **状态机**：`buf_page_t::state`、`io_fix`、`flush_type`、`old` 及 `m_space/m_version`（stale 判定）共同描述页生命周期；很多“看起来不属于锁”的字段（`freed_page_clock`、`access_time`）其实也受 block mutex 或 LRU mutex 约束。
- **stale page 处理**：trunk 在 lookup、LRU 扫描、批量刷脏、IO 完成等多处显式检查 `was_stale()` 并用 `buf_page_free_stale()` 回收；旧页的 `m_space` 引用计数与 version 使得表空间被 truncate/drop 后不会误用旧缓存。
- **buffer fix 与 Page Latch 分离**：`buf_fix_count` 是原子计数，决定页是否可被淘汰/搬迁；`block->lock` 是读写 Latch，决定内容能否被读写。二者通过 mtr memo 一起登记、在 `memo_slot_release()` 中先放 Latch（最后一次解引用）再 unfix。
- **Trunk 的持久化桥接**：mtr commit 不再直接操作 Flush List，而是经 `Pages_persistence::mtr_has_dirtied_pages()` 统一处理 `buf_flush_list_added` 的 `wait_to_add/report_added` 与每个脏页的 `buf_flush_note_modification()`；`oldest_modification` 的宽松乱序窗口由 `Buf_flush_list_added_lsns`（原 `recent_closed`）约束。
- **Latch Order 方向**：通过 `sync0debug.cc` 的 `lock_validate()` 可以确认“高 level 先拿”；常见的误解是按枚举文件中从上到下的顺序获取，实际代码中 `buf_page_init_for_read`、`buf_LRU_free_page`、`buf_flush_page_and_try_neighbors` 等路径都是“高 level 先、低 level 后”。

### 关键参数速查（本仓库 trunk）

> **一句话看懂**：把最常考的默认值汇总成一张表：实例数 / Chunk / 锁数、LRU 的 37% 与 1000ms、刷脏的 `io_capacity`、dirty 水位、page cleaner 数量、预读开关等，可直接当速记卡。

| 参数 | 默认值 | 作用 | 源码 |
| --- | --- | --- | --- |
| `innodb_buffer_pool_size` | 由 `srv_buf_pool_def_size` 决定（本仓库为 128MB 常量，可被 `innodb_dedicated_server` 等推导） | Buffer Pool 总大小 | [ha_innodb.cc:22540-22548](storage/innobase/handler/ha_innodb.cc#L22540-L22548)、[srv0srv.cc:414-418](storage/innobase/srv/srv0srv.cc#L414-L418) |
| `innodb_buffer_pool_instances` | 自动计算（1..64） | Buffer Pool 实例数 | [ha_innodb.cc:22611-22616](storage/innobase/handler/ha_innodb.cc#L22611-L22616)、[ha_innodb.cc:4650-4669](storage/innobase/handler/ha_innodb.cc#L4650-L4669) |
| `innodb_buffer_pool_chunk_size` | 128MB | Chunk 大小，在线扩缩容粒度 | [ha_innodb.cc:22550-22558](storage/innobase/handler/ha_innodb.cc#L22550-L22558) |
| `innodb_page_hash_locks` | 16（仅 `UNIV_DEBUG` 或 `UNIV_PERF_DEBUG` 可配，最大 1024） | `page_hash` 分区锁数 | [ha_innodb.cc:22560-22566](storage/innobase/handler/ha_innodb.cc#L22560-L22566)、[srv0srv.cc:436](storage/innobase/srv/srv0srv.cc#L436) |
| `innodb_old_blocks_pct` | 37（`100 * 3 / 8`，范围 5..95） | LRU Old 区比例（换算 `LRU_old_ratio = 378/1024`） | [ha_innodb.cc:23108-23111](storage/innobase/handler/ha_innodb.cc#L23108-L23111) |
| `innodb_old_blocks_time` | 1000ms | Old 区 Page 从首次访问起的最短停留时间 | [ha_innodb.cc:23113-23118](storage/innobase/handler/ha_innodb.cc#L23113-L23118) |
| `innodb_lru_scan_depth` | 1024 | LRU 批量扫描深度（`srv_LRU_scan_depth`） | [ha_innodb.cc:22694-22697](storage/innobase/handler/ha_innodb.cc#L22694-L22697)、[srv0srv.cc:442](storage/innobase/srv/srv0srv.cc#L442) |
| `innodb_io_capacity` / `_max` | 10000 / 自动为 `clamp(2×io_capacity, 100, limit)`（默认 20000） | Page Cleaner 刷脏 IO 预算 | [ha_innodb.cc:22249-22259](storage/innobase/handler/ha_innodb.cc#L22249-L22259)、[ha_innodb.cc:22956-22961](storage/innobase/handler/ha_innodb.cc#L22956-L22961) |
| `innodb_max_dirty_pages_pct` / `_lwm` | 90 / 10 | 脏页比例高水位/低水位 | [ha_innodb.cc:22390-22399](storage/innobase/handler/ha_innodb.cc#L22390-L22399) |
| `innodb_adaptive_flushing` / `_lwm` | true / 10 | 自适应刷脏开关 / Redo age 低水位 | [ha_innodb.cc:22401-22409](storage/innobase/handler/ha_innodb.cc#L22401-L22409) |
| `innodb_flush_sync` | true | 允许 sync flush 忽略 io_capacity 做突发 IO | [ha_innodb.cc:22411-22414](storage/innobase/handler/ha_innodb.cc#L22411-L22414) |
| `innodb_page_cleaners` | 声明 1；初始化时若未设置或 > 实例数则置为实例数 | Page Cleaner 线程数（含 coordinator） | [ha_innodb.cc:22383-22388](storage/innobase/handler/ha_innodb.cc#L22383-L22388)、[ha_innodb.cc:5051-5057](storage/innobase/handler/ha_innodb.cc#L5051-L5057) |
| `innodb_flush_neighbors` | 0（不刷邻居） | 刷脏时是否连带刷相邻脏页（0/1/2） | [ha_innodb.cc:22699-22705](storage/innobase/handler/ha_innodb.cc#L22699-L22705) |
| `innodb_flushing_avg_loops` | 30 | 自适应刷脏平均值平滑窗口 | [ha_innodb.cc:22416-22419](storage/innobase/handler/ha_innodb.cc#L22416-L22419) |
| `innodb_idle_flush_pct` | 100 | 空闲时最多按多少百分比 io_capacity 刷脏 | [ha_innodb.cc:22663-22668](storage/innobase/handler/ha_innodb.cc#L22663-L22668)、[srv0srv.cc:456-457](storage/innobase/srv/srv0srv.cc#L456-L457) |
| `innodb_random_read_ahead` | false | 随机预读开关 | [ha_innodb.cc:23346-23349](storage/innobase/handler/ha_innodb.cc#L23346-L23349) |
| `innodb_read_ahead_threshold` | 56 | 线性预读顺序访问阈值（0..64） | [ha_innodb.cc:23351-23355](storage/innobase/handler/ha_innodb.cc#L23351-L23355) |
| `innodb_buf_flush_list_added_size` | 2MB（只读） | `buf_flush_list_added` 窗口大小（即 `order_lag()`） | [ha_innodb.cc:23007-23014](storage/innobase/handler/ha_innodb.cc#L23007-L23014)、[log0constants.h:502-503](storage/innobase/include/log0constants.h#L502-L503) |

### 源码阅读路线

> **一句话看懂**：推荐“一条主链 + 三条支链”的读码顺序：先跟 `buf_page_get_gen → read → io_complete` 主链，再看 LRU 淘汰、脏页→刷脏、锁顺序三条支链，不容易迷路。

可按“一条主链 + 三条支链”读源码：

1. **取页主链**：`buf_page_get_gen()`（[buf0buf.cc:4473](storage/innobase/buf/buf0buf.cc#L4473)）→ `Buf_fetch<T>::single_page()`（[buf0buf.cc:4323](storage/innobase/buf/buf0buf.cc#L4323)）→ `Buf_fetch_normal::get()`（[buf0buf.cc:3737](storage/innobase/buf/buf0buf.cc#L3737)）→ `lookup()`（[buf0buf.cc:3850](storage/innobase/buf/buf0buf.cc#L3850)）→ `read_page()`/`buf_read_page_low()`（[buf0rea.cc:66](storage/innobase/buf/buf0rea.cc#L66)）→ `buf_page_init_for_read()`（[buf0buf.cc:4904](storage/innobase/buf/buf0buf.cc#L4904)）→ `buf_page_io_complete()`（[buf0buf.cc:5759](storage/innobase/buf/buf0buf.cc#L5759)）→ `mtr_add_page()`（[buf0buf.cc:4177](storage/innobase/buf/buf0buf.cc#L4177)）→ `mtr_commit()`/`memo_slot_release()`（[mtr0mtr.cc:577](storage/innobase/mtr/mtr0mtr.cc#L577)、[mtr0mtr.cc:245](storage/innobase/mtr/mtr0mtr.cc#L245)）。
2. **换页/淘汰支链**：`buf_LRU_get_free_block()`（[buf0lru.cc:517](storage/innobase/buf/buf0lru.cc#L517)）→ `buf_LRU_scan_and_free_block()`（[buf0lru.cc:362](storage/innobase/buf/buf0lru.cc#L362)）→ `buf_LRU_free_from_common_LRU_list()`（[buf0lru.cc:300](storage/innobase/buf/buf0lru.cc#L300)）→ `buf_LRU_free_page()`（[buf0lru.cc:956](storage/innobase/buf/buf0lru.cc#L956)）→ `buf_LRU_block_remove_hashed()`（[buf0lru.cc:1297](storage/innobase/buf/buf0lru.cc#L1297)）→ `buf_LRU_block_free_non_file_page()`（[buf0lru.cc:1207](storage/innobase/buf/buf0lru.cc#L1207)）；配合 `buf_LRU_add_block_low()`/`buf_LRU_old_adjust_len()`/`buf_page_peek_if_too_old()` 理解 midpoint。
3. **脏页→刷脏支链**：`mtr_t::Command::execute()`（[mtr0mtr.cc:781](storage/innobase/mtr/mtr0mtr.cc#L781)）→ `mtr_has_dirtied_pages()`（[fil0innodb_pages_persistence.cc:91](storage/innobase/fil/fil0innodb_pages_persistence.cc#L91)）→ `buf_flush_note_modification()`（[buf0flu.ic:57](storage/innobase/include/buf0flu.ic#L57)）→ `buf_flush_note_oldest_modification()`（[buf0flu.cc:410](storage/innobase/buf/buf0flu.cc#L410)）→ `buf_flush_insert_into_flush_list()`（[buf0flu.cc:385](storage/innobase/buf/buf0flu.cc#L385)）；再看 `buf_flush_page_coordinator_thread()`（[buf0flu.cc:2901](storage/innobase/buf/buf0flu.cc#L2901)）→ `Adaptive_flush::page_recommendation()`（[buf0flu.cc:2486](storage/innobase/buf/buf0flu.cc#L2486)）→ `pc_request()`/`pc_flush_slot()` → `buf_flush_page()`（[buf0flu.cc:1051](storage/innobase/buf/buf0flu.cc#L1051)）→ `buf_flush_write_block_low()`（[buf0flu.cc:943](storage/innobase/buf/buf0flu.cc#L943)）→ `buf_flush_write_complete()`（[buf0flu.cc:687](storage/innobase/buf/buf0flu.cc#L687)）。
4. **并发支链**：`buf0types.h` 的锁别名与枚举 → `buf0buf.h` 的 `buf_pool_t`/`buf_block_t`/`buf_page_t` → `sync0types.h` 的 `latch_level_t` 与 `sync0debug.cc` 的 `lock_validate()`，再回到各路径核对“高 level 先、低 level 后”。

> **本章人话小结**
> - 把 Buffer Pool 记成一条主线：**按 page_id 找页 → FIX + 加 Latch → 用完由 MTR 统一释放**；在此之上叠了三套策略：LRU 决定谁留下、Flush 决定谁写回、四层锁保证大家不打架。

---

## 附录 A 版本差异速查

> **一句话看懂**：原文基于 MySQL 8.0，本仓库是 26.10.0 Innovation trunk；这张表只列能在当前源码里直接验证的差异或新增（如 `Buf_fetch` 模板、`mtr_has_dirtied_pages`、`buf_flush_list_added`、Sync Flush 请求链路、Latch Order 扩展），看源码对不上原文时先查这里。

> 原文《庖丁解InnoDB之Buffer Pool》写于 2023-08-08，基于 MySQL 8.0；本仓库为 MySQL 26.10.0 Innovation trunk。下表只列出能在当前源码中**直接验证**的差异或补充；其余与原文一致的机制不重复列出。

| 主题 | 原文（8.0）描述 | 本仓库 trunk（26.10.0） | 源码依据 |
| --- | --- | --- | --- |
| 取 Page 的实现结构 | `buf_page_get_gen` 内部依次 lookup / 处理未命中 / 加锁 | 拆分为 `Buf_fetch_normal` / `Buf_fetch_other` 模板，统一走 `Buf_fetch<T>::single_page()`，内部再分 `get()`、`lookup()`、`check_state()`、`read_page()`、`mtr_add_page()`；`Buf_fetch_other` 还覆盖临时表、watch、乐观取页 | [buf0buf.cc:3639-3722](storage/innobase/buf/buf0buf.cc#L3639-L3722)、[buf0buf.cc:3737-3773](storage/innobase/buf/buf0buf.cc#L3737-L3773)、[buf0buf.cc:3788-3847](storage/innobase/buf/buf0buf.cc#L3788-L3847)、[buf0buf.cc:4323-4471](storage/innobase/buf/buf0buf.cc#L4323-L4471)、[buf0buf.cc:4473-4538](storage/innobase/buf/buf0buf.cc#L4473-L4538) |
| `memo_slot_release` 释放顺序 | 先 `buf_block_unfix()` 再释放 Page Latch | trunk 中**先** `buf_page_release_latch(block, slot->type)`，**再** `buf_block_unfix(block)`（注释说明该调用是最后一次解引用 block，之后才能 unfix） | [mtr0mtr.cc:245-263](storage/innobase/mtr/mtr0mtr.cc#L245-L263) |
| `buf_page_t` 字段与访问方式 | 代码片段中直接读写 `buf_fix_count`、`oldest_modification` 等字段 | `buf_fix_count` 为 `buf_fix_count_atomic_t`（原子）；`io_fix` 为 `copyable_atomic_t<buf_io_fix>`；`oldest/newest` 通过 `get_oldest_lsn()/get_newest_lsn()/set_oldest_lsn()/set_newest_lsn()` 访问；`access_time` 为 `std::chrono::steady_clock::time_point`；新增 `m_space`/`m_version`（stale 判定，`is_stale()`/`was_stale()`）、`m_dblwr_id`、`freed_page_clock` 等；debug 下有 `in_*_list` 归属标志 | [buf0buf.h:1158-1159](storage/innobase/include/buf0buf.h#L1158-L1159)、[buf0buf.h:1238-1269](storage/innobase/include/buf0buf.h#L1238-L1269)、[buf0buf.h:1353-1372](storage/innobase/include/buf0buf.h#L1353-L1372)、[buf0buf.h:1388-1394](storage/innobase/include/buf0buf.h#L1388-L1394)、[buf0buf.h:1656-1692](storage/innobase/include/buf0buf.h#L1656-L1692) |
| stale page 处理 | 原文未单独展开 | trunk 在 lookup（`Buf_fetch_normal/other::get`）、LRU 扫描、批量刷脏、IO 完成等多处显式检查 `was_stale()` 并调 `buf_page_free_stale()` 回收；`m_space` 引用计数 + `m_version` 识别表空间被 truncate/drop 后的旧页 | [buf0buf.cc:3737-3773](storage/innobase/buf/buf0buf.cc#L3737-L3773)、[buf0buf.cc:5429-5460](storage/innobase/buf/buf0buf.cc#L5429-L5460)、[buf0buf.cc:5520-5568](storage/innobase/buf/buf0buf.cc#L5520-L5568)、[buf0lru.cc:322-334](storage/innobase/buf/buf0lru.cc#L322-L334) |
| Hash Map Lock | 用 `innodb_page_hash_locks`（默认 16）个分区 rw lock 保护 `page_hash` | 一致：`ib_create(2 * curr_size, LATCH_ID_HASH_TABLE_RW_LOCK, srv_n_page_hash_locks, MEM_HEAP_FOR_PAGE_HASH)` 绑定分区锁；默认 `srv_n_page_hash_locks = 16`，取 2 的幂且 `<= MAX_PAGE_HASH_LOCKS = 1024`；并发 Resize 用 `buf_page_hash_lock_s_confirm()/x_confirm()` 重新确认锁。注：`innodb_page_hash_locks` 系统变量在本树仅在 `UNIV_DEBUG` 或 `UNIV_PERF_DEBUG` 编译下注册 | [buf0buf.cc:1359-1368](storage/innobase/buf/buf0buf.cc#L1359-L1368)、[buf0buf.h:2610-2627](storage/innobase/include/buf0buf.h#L2610-L2627)、[srv0srv.cc:436](storage/innobase/srv/srv0srv.cc#L436)、[ha_innodb.cc:22560-22566](storage/innobase/handler/ha_innodb.cc#L22560-L22566) |
| 实例数与 Chunk 自动推导 | 原文只提到 `innodb_buffer_pool_instances` 与 `innodb_buffer_pool_chunk_size`（默认 128MB） | 一致基础：Chunk 默认 128MB，支持在线扩缩容；trunk 增加 `withdraw`、`withdraw_target`、`n_chunks_new`、`chunks_old` 用于缩小 Buffer Pool，`buf_chunk_t` 提供 `madvise_dump()/madvise_dont_dump()` 控制 core dump，Chunk 通过 `ut::malloc_large_page_withkey` 分配；实例数未配置时 `<1GiB` 固定 1，否则 `clamp(min(size/(2*chunk), vcpus/4), 1, 64)` | [buf0buf.h:2330-2490](storage/innobase/include/buf0buf.h#L2330-L2490)、[buf0buf.ic:52-93](storage/innobase/include/buf0buf.ic#L52-L93)、[buf0buf.cc:1050-1138](storage/innobase/buf/buf0buf.cc#L1050-L1138)、[buf0buf.cc:940-972](storage/innobase/buf/buf0buf.cc#L940-L972)、[ha_innodb.cc:4650-4669](storage/innobase/handler/ha_innodb.cc#L4650-L4669) |
| 在线 Resize | 原文只说 Chunk 方便在线调整大小 | `buf_pool_resize()` 按 `buf_pool_resize_status_code_t` 阶段执行：Start → Disable AHI → Withdraw blocks（`withdraw_target`/`withdraw`）→ Global lock → Resize chunks（`n_chunks_new`/`chunks_old`）→ Resize hash → Complete；`buf_get_withdraw_depth()` 供 LRU/Free 路径配合回收 | [buf0types.h:123-147](storage/innobase/include/buf0types.h#L123-L147)、[buf0buf.cc:2190-2687](storage/innobase/buf/buf0buf.cc#L2190-L2687)、[buf0buf.ic:1125-1132](storage/innobase/include/buf0buf.ic#L1125-L1132)、[buf0buf.cc:2061](storage/innobase/buf/buf0buf.cc#L2061) |
| LRU 扫描与淘汰 | 从 LRU 尾部向前遍历 `innodb_lru_scan_depth` 个 Page，检查非脏/未 FIX/无 IO | 常量 `BUF_LRU_SEARCH_SCAN_THRESHOLD = 100`：第 0 轮只扫 100 个，失败置 `try_LRU_scan = false`；后续 `scan_all = true` 覆盖全 LRU；遍历用 hazard pointer 迭代器 `lru_scan_itr` / `single_scan_itr` / `lru_hp` / `flush_hp`；LRU 批量刷脏用 `mutex_enter_nowait(block_mutex)` 避免阻塞；`buf_flush_end()` 重新置 `try_LRU_scan = true` | [buf0lru.cc:68-79](storage/innobase/buf/buf0lru.cc#L68-L79)、[buf0lru.cc:300-383](storage/innobase/buf/buf0lru.cc#L300-L383)、[buf0lru.cc:517-640](storage/innobase/buf/buf0lru.cc#L517-L640)、[buf0flu.cc:1530-1609](storage/innobase/buf/buf0flu.cc#L1530-L1609)、[buf0flu.cc:1782-1797](storage/innobase/buf/buf0flu.cc#L1782-L1797) |
| LRU midpoint 判定 | Old 区需距离首次访问超过 `innodb_old_blocks_time` 才变 young；New 区需距离 Header 超过约 1/6 才移动 | 与原文一致：`buf_page_peek_if_too_old()` 中 `old` 页读 `access_time`（首次访问时间）与 `get_buf_LRU_old_threshold()`（毫秒）比较；否则看 `buf_page_peek_if_young()` 的 `freed_page_clock` 阈值 `curr_size * (1024 - ratio) / (1024 * 4)`；`freed_page_clock == 0` 时不移动不做统计；被拦截时 `n_pages_not_made_young++` | [buf0buf.ic:161-203](storage/innobase/include/buf0buf.ic#L161-L203)、[buf0buf.cc:3208-3216](storage/innobase/buf/buf0buf.cc#L3208-L3216)、[buf0lru.cc:932-943](storage/innobase/buf/buf0lru.cc#L932-L943)、[ha_innodb.cc:23108-23118](storage/innobase/handler/ha_innodb.cc#L23108-L23118) |
| 脏页进入 Flush List 的调用链 | mtr commit 通过 `buf_flush_note_modification()` 更新 LSN 并插入 Flush List | mtr commit → `Command::execute()` → `Pages_persistence::mtr_has_dirtied_pages()`（先 `buf_flush_list_added->wait_to_add(start_lsn)`，遍历脏页调 `buf_flush_note_modification()`，所有页插入后 `report_added(start_lsn, end_lsn)`）→ `buf_flush_note_modification()`（buf0flu.ic 内联）→ 首次变脏时 `buf_flush_note_oldest_modification()` → `pages_persistence->page_became_dirty()` → `buf_flush_insert_into_flush_list()` | [mtr0mtr.cc:781-800](storage/innobase/mtr/mtr0mtr.cc#L781-L800)、[fil0innodb_pages_persistence.cc:47-49](storage/innobase/fil/fil0innodb_pages_persistence.cc#L47-L49)、[fil0innodb_pages_persistence.cc:91-116](storage/innobase/fil/fil0innodb_pages_persistence.cc#L91-L116)、[buf0flu.ic:57-116](storage/innobase/include/buf0flu.ic#L57-L116)、[buf0flu.cc:385-474](storage/innobase/buf/buf0flu.cc#L385-L474) |
| `recent_closed` / checkpoint 乱序 | 原文 Flush 章节引用 `log_sys->recent_closed` 的容量作为乱序窗口 | trunk 中 `log.recent_closed` 已不存在，改为全局 `buf_flush_list_added`（`Buf_flush_list_added_lsns`，类注释明确 “Earlier it was known as recent_closed buffer”），`order_lag()` 返回其 Ring Buffer 容量，由 `buf_pool_get_oldest_modification_lwm()` 从 approx 中扣除该 lag；系统变量 `innodb_buf_flush_list_added_size` 默认 2MB | [buf0flu.h:375-447](storage/innobase/include/buf0flu.h#L375-L447)、[buf0flu.cc:4130-4178](storage/innobase/buf/buf0flu.cc#L4130-L4178)、[buf0buf.cc:489-512](storage/innobase/buf/buf0buf.cc#L489-L512)、[ha_innodb.cc:23007-23014](storage/innobase/handler/ha_innodb.cc#L23007-L23014) |
| Page Cleaner 线程 | Page Coordinator + 若干 Page Cleaner 线程，共用一个 `page_cleaner_t` | 线程名为 `buf_flush_page_coordinator_thread` / `buf_flush_page_cleaner_thread`；`page_cleaner->n_slots = srv_buf_pool_instances`，通过 `pc_request/pc_flush_slot/pc_wait_finished` 分发；coordinator 也是 worker 0；`innodb_page_cleaners` 在初始化时若未设置或大于实例数则调整为实例数；`pc_sleep_if_needed()` 以 1s 为周期在 `buf_flush_event` 上等待 | [buf0flu.cc:118-209](storage/innobase/buf/buf0flu.cc#L118-L209)、[buf0flu.cc:2551-2580](storage/innobase/buf/buf0flu.cc#L2551-L2580)、[buf0flu.cc:2608-2790](storage/innobase/buf/buf0flu.cc#L2608-L2790)、[buf0flu.cc:2901-3323](storage/innobase/buf/buf0flu.cc#L2901-L3323)、[ha_innodb.cc:5051-5057](storage/innobase/handler/ha_innodb.cc#L5051-L5057) |
| Sync Flush 的触发 | 原文描述由 checkpointer 在 Active Redo 压力下触发 Sync Flush | trunk 中 checkpointer：`get_sync_flush_lsn()` 计算目标 → `consider_sync_flush()` 写入 `requested_sync_flush_lsn` → `log_request_sync_flush()` 唤醒 coordinator 并等待 `buf_flush_tick_event`（1ms/1000ms）；coordinator 在 `srv_flush_sync` 开启且 `lsn_limit != 0` 时置 `is_sync_flush`，`lsn_limit += lsn_avg_rate * 3`，`page_recommendation(last_pages, true, lsn_limit)` 按 `lsn_limit` 精确驱动；page cleaner 不可用或启动阶段则直接 `buf_flush_sync_all_buf_pools()` | [log0chkp.cc:602-652](storage/innobase/log/log0chkp.cc#L602-L652)、[log0chkp.cc:689-772](storage/innobase/log/log0chkp.cc#L689-L772)、[buf0flu.cc:3058-3111](storage/innobase/buf/buf0flu.cc#L3058-L3111)、[buf0flu.cc:3377-3399](storage/innobase/buf/buf0flu.cc#L3377-L3399) |
| 刷脏量计算公式 | `n_pages = (innodb_io_capacity * max(pct_for_dirty, pct_for_lsn) / 100 + avg_page_rate + pages_for_lsn) / 3`，上限 `innodb_io_capacity_max` | 公式一致，位于 `Adaptive_flush::set_flush_target_by_lsn()`：`PCT_IO(pct_total) + page_avg_rate + pages_for_lsn` 的 `/3` 与 `srv_max_io_capacity` 封顶；`get_pct_for_lsn` 为 `((max_io/io) * (x * sqrt(x))) / 7.5`，由 `af_lwm = srv_adaptive_flushing_lwm * limit_for_free_check / 100` 控制下限；sync 模式 `n_pages = pages_for_lsn` 且不低于 `srv_io_capacity`；`pct_for_lsn > 30` 时按各实例 `pages_for_lsn` 加权分配 slot；trunk 新增 `set_flush_target_by_page()`（仅 redo logging 关闭时生效）与 `srv_flush_sync` 开关 | [buf0flu.cc:2205-2268](storage/innobase/buf/buf0flu.cc#L2205-L2268)、[buf0flu.cc:2275-2385](storage/innobase/buf/buf0flu.cc#L2275-L2385)、[buf0flu.cc:2391-2474](storage/innobase/buf/buf0flu.cc#L2391-L2474)、[buf0flu.cc:2486-2515](storage/innobase/buf/buf0flu.cc#L2486-L2515) |
| 刷脏 IO 的 Latch 模式 | 读 IO 持有 X lock，写 IO 持有 SX lock | 一致：读 IO 用 pass-type X 锁（`rw_lock_x_lock_gen(&block->lock, BUF_IO_READ, ...)`，IO handler 在 `buf_page_io_complete()` 中 `rw_lock_x_unlock_gen(..., BUF_IO_READ)` 释放）；写 IO 用 SX 锁（`buf_flush_page()` 中获取，`buf_page_io_complete()` 中 `rw_lock_sx_unlock_gen(..., BUF_IO_WRITE)` 释放）；trunk 在 `BUF_FLUSH_LIST` 的 SX nowait 失败时先 `dblwr::force_flush()` / `buf_flush_sync_datafiles()` 再阻塞获取 SX；系统临时表的同步改用 block mutex + `io_fix` | [buf0buf.cc:5019-5032](storage/innobase/buf/buf0buf.cc#L5019-L5032)、[buf0flu.cc:1096-1102](storage/innobase/buf/buf0flu.cc#L1096-L1102)、[buf0flu.cc:1138-1147](storage/innobase/buf/buf0flu.cc#L1138-L1147)、[buf0buf.cc:5970-6015](storage/innobase/buf/buf0buf.cc#L5970-L6015)、[buf0buf.cc:4223-4234](storage/innobase/buf/buf0buf.cc#L4223-L4234) |
| Latch Order 枚举与方向 | 原文示意片段：`SYNC_BUF_FLUSH_LIST / FREE_LIST / BLOCK / PAGE_HASH / LRU_LIST`，并要求按图中顺序从下往上获取 | trunk 的 BP 相关层级扩展为 `FLUSH_LIST / FLUSH_STATE / ZIP_HASH / FREE_LIST / ZIP_FREE / BLOCK / PAGE_HASH / LRU_LIST / CHUNKS`；**枚举值越大越先获取**，`LatchDebug::lock_validate()` 校验 `latches->back().get_level() >= level`；`SYNC_DBLWR` 在 BP 层级之后（数值更大，需更早获取） | [sync0types.h:219-229](storage/innobase/include/sync0types.h#L219-L229)、[sync0debug.cc:227-252](storage/innobase/sync/sync0debug.cc#L227-L252) |
| 预读开关与默认值 | 随机预读 `innodb_random_read_ahead`；顺序预读 `innodb_read_ahead_threshold` | 一致：`innodb_random_read_ahead` 本仓库默认 **false**；`innodb_read_ahead_threshold` 默认 **56**；`read_ahead_area = min(64, next_pow2(curr_size / 32))`；随机预读阈值 `BUF_READ_AHEAD_RANDOM_THRESHOLD = 5 + area/8`，用 `buf_page_is_accessed != {}` 且 `buf_page_peek_if_young()` 统计；线性预读阈值 `min(64 - srv_read_ahead_threshold, area)`，只从区域边界页触发，通过 B+Tree 页的 `FIL_PAGE_PREV/NEXT` 扩展相邻区域 | [ha_innodb.cc:23346-23355](storage/innobase/handler/ha_innodb.cc#L23346-L23355)、[buf0rea.cc:55-64](storage/innobase/buf/buf0rea.cc#L55-L64)、[buf0rea.cc:142-273](storage/innobase/buf/buf0rea.cc#L142-L273)、[buf0rea.cc:317-574](storage/innobase/buf/buf0rea.cc#L317-L574)、[buf0buf.cc:1351-1353](storage/innobase/buf/buf0buf.cc#L1351-L1353) |
| 刷脏邻居 | 原文提到 `innodb_flush_neighbors` 开关 | 一致：本仓库 `innodb_flush_neighbors` 默认 **0**；实现中区域 `buf_flush_area = min(read_ahead_area, curr_size / 16)`，`0` 只刷 victim、`1` 收缩到连续脏邻居、`2` 尝试区域全部可刷页；LRU flush 只接受 `buf_page_is_old()` 的邻居；`n_to_flush` 预算不足时仍保证 victim 被尝试 | [ha_innodb.cc:22699-22705](storage/innobase/handler/ha_innodb.cc#L22699-L22705)、[buf0flu.cc:1241-1382](storage/innobase/buf/buf0flu.cc#L1241-L1382)、[buf0flu.cc:1195-1233](storage/innobase/buf/buf0flu.cc#L1195-L1233) |

---

## 附录 B 源码索引

> **一句话看懂**：按文件汇总本文引用到的符号与行号，方便按图索骥；行号可能随版本漂移，以函数名为准。

> 说明：行号以当前工作区为准，升级后可能漂移；排障/学习时请以函数名为准。

| 文件 | 主要内容 | 关键符号与行号 |
| --- | --- | --- |
| [MYSQL_VERSION](MYSQL_VERSION) | 本仓库版本标识 | L1-L7（26.10.0 Innovation，上一 LTS 9.7.0） |
| [buf0types.h](storage/innobase/include/buf0types.h) | BP 基础类型、刷脏/IO 枚举、`page_id_t`、锁别名 | `buf_flush_t` [L68-80](storage/innobase/include/buf0types.h#L68-L80)；`buf_io_fix` [L83-95](storage/innobase/include/buf0types.h#L83-L95)；Resize 状态枚举 [L123-147](storage/innobase/include/buf0types.h#L123-L147)；锁类型别名 [L182-188](storage/innobase/include/buf0types.h#L182-L188)；`page_id_t` 与 `hash()` [L191-281](storage/innobase/include/buf0types.h#L191-L281) |
| [buf0buf.h](storage/innobase/include/buf0buf.h) | `Page_fetch`、状态枚举、`buf_page_t`、`buf_block_t`、`buf_pool_t`、FIX 接口、`page_hash` 锁辅助、`change_flush_state` | `Page_fetch` [L57-87](storage/innobase/include/buf0buf.h#L57-L87)；`buf_page_state` [L130-153](storage/innobase/include/buf0buf.h#L130-L153)；`buf_page_get_gen` [L440-444](storage/innobase/include/buf0buf.h#L440-L444)；`buf_page_get` [L449-454](storage/innobase/include/buf0buf.h#L449-L454)；`buf_page_t` [L1159-1729](storage/innobase/include/buf0buf.h#L1159-L1729)；`buf_block_t` [L1759-2007](storage/innobase/include/buf0buf.h#L1759-L2007)；`buf_pool_t` [L2288-2572](storage/innobase/include/buf0buf.h#L2288-L2572)；`is_flushing/change_flush_state` [L2540-2566](storage/innobase/include/buf0buf.h#L2540-L2566)；`buf_page_mutex_enter/exit` [L2599-2608](storage/innobase/include/buf0buf.h#L2599-L2608)；`buf_page_hash_lock_get/s_confirm/x_confirm` [L2610-2627](storage/innobase/include/buf0buf.h#L2610-L2627)；`buf_page_prepare_for_free` [L2758-2761](storage/innobase/include/buf0buf.h#L2758-L2761) |
| [buf0buf.ic](storage/innobase/include/buf0buf.ic) | 内联访问器：chunk、young/old 判定、state/io_fix、mutex 选择、fix/unfix、实例映射、page_hash 查找、latch 释放、withdraw 深度 | `buf_chunk_t` [L53-93](storage/innobase/include/buf0buf.ic#L53-L93)；`buf_page_peek_if_young` [L161-173](storage/innobase/include/buf0buf.ic#L161-L173)；`buf_page_peek_if_too_old` [L180-203](storage/innobase/include/buf0buf.ic#L180-L203)；`buf_page_get_state` [L208-230](storage/innobase/include/buf0buf.ic#L208-L230)；`buf_page_in_file` [L346-365](storage/innobase/include/buf0buf.ic#L346-L365)；`buf_page_get_mutex` [L380-394](storage/innobase/include/buf0buf.ic#L380-L394)；`buf_page_set_io_fix` [L454-461](storage/innobase/include/buf0buf.ic#L454-L461)；sticky [L480-499](storage/innobase/include/buf0buf.ic#L480-L499)；`buf_page_can_relocate` [L503-512](storage/innobase/include/buf0buf.ic#L503-L512)；`buf_page_set_accessed` [L570-581](storage/innobase/include/buf0buf.ic#L570-L581)；`set_oldest_lsn` [L746-753](storage/innobase/include/buf0buf.ic#L746-L753)；`buf_block_fix` [L758-769](storage/innobase/include/buf0buf.ic#L758-L769)；`buf_block_unfix` [L789-802](storage/innobase/include/buf0buf.ic#L789-L802)；`buf_pool_get` [L823-832](storage/innobase/include/buf0buf.ic#L823-L832)；`buf_page_hash_get_low` [L849-874](storage/innobase/include/buf0buf.ic#L849-L874)；`buf_page_hash_get_locked` [L892-955](storage/innobase/include/buf0buf.ic#L892-L955)；`buf_page_release_latch` [L1055-1076](storage/innobase/include/buf0buf.ic#L1055-L1076)；`buf_block_dbg_add_level` [L1082-1089](storage/innobase/include/buf0buf.ic#L1082-L1089)；`buf_get_withdraw_depth` [L1125-1132](storage/innobase/include/buf0buf.ic#L1125-L1132) |
| [buf0buf.cc](storage/innobase/buf/buf0buf.cc) | 常数、oldest LSN 助手、初始化/Chunk/Resize、make young、Buf_fetch 全套、页初始化/读入、IO 完成、脏页比例 | 常量 [L299-304](storage/innobase/buf/buf0buf.cc#L299-L304)；`buf_pool_get_oldest_modification_approx` [L436-487](storage/innobase/buf/buf0buf.cc#L436-L487)；`buf_pool_get_oldest_modification_lwm` [L489-512](storage/innobase/buf/buf0buf.cc#L489-L512)；`buf_get_total_list_len` [L514-527](storage/innobase/buf/buf0buf.cc#L514-L527)；`buf_block_init` [L804-869](storage/innobase/buf/buf0buf.cc#L804-L869)；`buf_pool_t::allocate_chunk` [L940-972](storage/innobase/buf/buf0buf.cc#L940-L972)；`buf_chunk_init` [L1050-1138](storage/innobase/buf/buf0buf.cc#L1050-L1138)；`buf_pool_create` [L1249-1417](storage/innobase/buf/buf0buf.cc#L1249-L1417)；`buf_pool_init` [L1504-1600](storage/innobase/buf/buf0buf.cc#L1504-L1600)；`buf_pool_resize` [L2190-2687](storage/innobase/buf/buf0buf.cc#L2190-L2687)；`buf_page_make_young` [L3180-3190](storage/innobase/buf/buf0buf.cc#L3180-L3190)；`buf_page_make_young_if_needed` [L3208-3216](storage/innobase/buf/buf0buf.cc#L3208-L3216)；`buf_block_init_low` [L3466-3478](storage/innobase/buf/buf0buf.cc#L3466-L3478)；`buf_wait_for_read` [L3618-3633](storage/innobase/buf/buf0buf.cc#L3618-L3633)；`Buf_fetch` [L3639-3722](storage/innobase/buf/buf0buf.cc#L3639-L3722)；`Buf_fetch_normal::get` [L3737-3773](storage/innobase/buf/buf0buf.cc#L3737-L3773)；`Buf_fetch_other::get` [L3788-3847](storage/innobase/buf/buf0buf.cc#L3788-L3847)；`lookup` [L3850-3899](storage/innobase/buf/buf0buf.cc#L3850-L3899)；`zip_page_handler` [L3934-4090](storage/innobase/buf/buf0buf.cc#L3934-L4090)；`check_state` [L4093-4138](storage/innobase/buf/buf0buf.cc#L4093-L4138)；`read_page` [L4141-4174](storage/innobase/buf/buf0buf.cc#L4141-L4174)；`mtr_add_page` [L4177-4208](storage/innobase/buf/buf0buf.cc#L4177-L4208)；`temp_space_page_handler` [L4223-4234](storage/innobase/buf/buf0buf.cc#L4223-L4234)；`single_page` [L4323-4471](storage/innobase/buf/buf0buf.cc#L4323-L4471)；`buf_page_get_gen` [L4473-4538](storage/innobase/buf/buf0buf.cc#L4473-L4538)；`buf_page_init_low` [L4809-4825](storage/innobase/buf/buf0buf.cc#L4809-L4825)；`buf_page_init` [L4833-4902](storage/innobase/buf/buf0buf.cc#L4833-L4902)；`buf_page_init_for_read` [L4904-5108](storage/innobase/buf/buf0buf.cc#L4904-L5108)；`buf_page_free_stale` [L5429-5460](storage/innobase/buf/buf0buf.cc#L5429-L5460)、[L5520-5568](storage/innobase/buf/buf0buf.cc#L5520-L5568)；`buf_page_io_complete` [L5759-6026](storage/innobase/buf/buf0buf.cc#L5759-L6026)；`buf_get_modified_ratio_pct` [L6519-6532](storage/innobase/buf/buf0buf.cc#L6519-L6532) |
| [buf0lru.h](storage/innobase/include/buf0lru.h) | LRU 对外接口与常量 | `BUF_LRU_OLD_MIN_LEN` [L57-59](storage/innobase/include/buf0lru.h#L57-L59)；`BUF_LRU_OLD_RATIO_DIV/MAX/MIN` [L204-216](storage/innobase/include/buf0lru.h#L204-L216)；`buf_LRU_get_free_block` 文档注释 [L96-120](storage/innobase/include/buf0lru.h#L96-L120)；`buf_LRU_free_page` 声明 [L69-80](storage/innobase/include/buf0lru.h#L69-L80) |
| [buf0lru.cc](storage/innobase/buf/buf0lru.cc) | 常量、旧阈值、unzip 淘汰、LRU 扫描/取 Free Block、midpoint 维护、`buf_LRU_free_page` 及摘链/回收 | `BUF_LRU_OLD_TOLERANCE/NON_OLD_MIN_LEN/SEARCH_SCAN_THRESHOLD` [L68-79](storage/innobase/buf/buf0lru.cc#L68-L79)；`buf_LRU_old_threshold` [L125-128](storage/innobase/buf/buf0lru.cc#L125-L128)；`buf_LRU_evict_from_unzip_LRU` [L178-213](storage/innobase/buf/buf0lru.cc#L178-L213)；`buf_LRU_free_from_unzip_LRU_list` [L252-293](storage/innobase/buf/buf0lru.cc#L252-L293)；`buf_LRU_free_from_common_LRU_list` [L300-360](storage/innobase/buf/buf0lru.cc#L300-L360)；`buf_LRU_scan_and_free_block` [L362-383](storage/innobase/buf/buf0lru.cc#L362-L383)；`buf_LRU_get_free_only` [L411-454](storage/innobase/buf/buf0lru.cc#L411-L454)；`buf_LRU_get_free_block` [L517-640](storage/innobase/buf/buf0lru.cc#L517-L640)；`calculate_desired_LRU_old_size` [L644-650](storage/innobase/buf/buf0lru.cc#L644-L650)；`buf_LRU_old_adjust_len` [L655-707](storage/innobase/buf/buf0lru.cc#L655-L707)；`buf_LRU_old_init` [L712-734](storage/innobase/buf/buf0lru.cc#L712-L734)；`buf_LRU_adjust_hp` [L757-761](storage/innobase/buf/buf0lru.cc#L757-L761)；`buf_LRU_remove_block` [L765-831](storage/innobase/buf/buf0lru.cc#L765-L831)；`buf_LRU_add_block_low` [L862-915](storage/innobase/buf/buf0lru.cc#L862-L915)；`buf_LRU_make_block_young/old` [L932-954](storage/innobase/buf/buf0lru.cc#L932-L954)；`buf_LRU_free_page` [L956-1203](storage/innobase/buf/buf0lru.cc#L956-L1203)；`buf_LRU_block_free_non_file_page` [L1207-1274](storage/innobase/buf/buf0lru.cc#L1207-L1274)；`buf_LRU_block_remove_hashed` [L1297-1524](storage/innobase/buf/buf0lru.cc#L1297-L1524)；`buf_LRU_block_free_hashed_page` [L1526-1530](storage/innobase/buf/buf0lru.cc#L1526-L1530)；`buf_LRU_free_one_page` [L1532-1552](storage/innobase/buf/buf0lru.cc#L1532-L1552)；`buf_LRU_old_ratio_update_instance` [L1562-1591](storage/innobase/buf/buf0lru.cc#L1562-L1591) |
| [buf0rea.cc](storage/innobase/buf/buf0rea.cc) | 同步/异步读 Page、随机预读、线性预读 | 随机预读阈值 [L55-64](storage/innobase/buf/buf0rea.cc#L55-L64)；`buf_read_page_low` [L66-140](storage/innobase/buf/buf0rea.cc#L66-L140)；`buf_read_ahead_random` [L142-273](storage/innobase/buf/buf0rea.cc#L142-L273)；`buf_read_page` [L275-293](storage/innobase/buf/buf0rea.cc#L275-L293)；`buf_read_page_background` [L295-315](storage/innobase/buf/buf0rea.cc#L295-L315)；`buf_read_ahead_linear` [L317-574](storage/innobase/buf/buf0rea.cc#L317-L574) |
| [buf0flu.h](storage/innobase/include/buf0flu.h) / [buf0flu.ic](storage/innobase/include/buf0flu.ic) | Flush 接口、`Flush_observer`、`Buf_flush_list_added_lsns`、`buf_flush_note_modification` 内联实现 | `Buf_flush_list_added_lsns` [buf0flu.h L375-447](storage/innobase/include/buf0flu.h#L375-L447)；`Flush_observer` [L283-363](storage/innobase/include/buf0flu.h#L283-L363)；`buf_flush_note_modification` 内联实现 [buf0flu.ic L57-116](storage/innobase/include/buf0flu.ic#L57-L116) |
| [buf0flu.cc](storage/innobase/buf/buf0flu.cc) | Flush List 维护、单页/批量/同步刷脏、Adaptive_flush、page cleaner、`Buf_flush_list_added_lsns` 方法 | 常量与全局 [L83-116](storage/innobase/buf/buf0flu.cc#L83-L116)；`page_cleaner_state_t`/`slot`/`page_cleaner_t` [L118-211](storage/innobase/buf/buf0flu.cc#L118-L211)；`BUF_LRU_MIN_LEN` [L221](storage/innobase/buf/buf0flu.cc#L221)；`buf_flush_sync_datafiles` [L225-236](storage/innobase/buf/buf0flu.cc#L225-L236)；`buf_flush_list_order_validate` [L328-336](storage/innobase/buf/buf0flu.cc#L328-L336)；`buf_flush_borrow_lsn` [L361-383](storage/innobase/buf/buf0flu.cc#L361-L383)；`buf_flush_insert_into_flush_list` [L385-408](storage/innobase/buf/buf0flu.cc#L385-L408)；`buf_flush_note_oldest_modification` [L410-474](storage/innobase/buf/buf0flu.cc#L410-L474)；`buf_flush_ready_for_replace` [L476-497](storage/innobase/buf/buf0flu.cc#L476-L497)；`buf_flush_ready_for_flush_gen` [L508-557](storage/innobase/buf/buf0flu.cc#L508-L557)；`buf_flush_remove` [L575-632](storage/innobase/buf/buf0flu.cc#L575-L632)；`buf_flush_write_complete` [L687-706](storage/innobase/buf/buf0flu.cc#L687-L706)；`buf_flush_init_for_writing` [L758-936](storage/innobase/buf/buf0flu.cc#L758-L936)；`buf_flush_write_block_low` [L943-1038](storage/innobase/buf/buf0flu.cc#L943-L1038)；`buf_flush_page` [L1051-1167](storage/innobase/buf/buf0flu.cc#L1051-L1167)；`buf_flush_check_neighbor` [L1195-1233](storage/innobase/buf/buf0flu.cc#L1195-L1233)；`buf_flush_try_neighbors` [L1241-1382](storage/innobase/buf/buf0flu.cc#L1241-L1382)；`buf_flush_page_and_try_neighbors` [L1394-1465](storage/innobase/buf/buf0flu.cc#L1394-L1465)；`buf_flush_LRU_list_batch` [L1530-1609](storage/innobase/buf/buf0flu.cc#L1530-L1609)；`buf_do_LRU_batch` [L1618-1632](storage/innobase/buf/buf0flu.cc#L1618-L1632)；`buf_do_flush_list_batch` [L1644-1697](storage/innobase/buf/buf0flu.cc#L1644-L1697)；`buf_flush_batch` [L1714-1747](storage/innobase/buf/buf0flu.cc#L1714-L1747)；`buf_flush_start` [L1765-1777](storage/innobase/buf/buf0flu.cc#L1765-L1777)；`buf_flush_end` [L1782-1797](storage/innobase/buf/buf0flu.cc#L1782-L1797)；`buf_flush_await_no_flushing` [L1799-1809](storage/innobase/buf/buf0flu.cc#L1799-L1809)；`buf_flush_do_batch` [L1811-1832](storage/innobase/buf/buf0flu.cc#L1811-L1832)；`buf_flush_lists` [L1834-1886](storage/innobase/buf/buf0flu.cc#L1834-L1886)；`buf_flush_single_page_from_LRU` [L1896-1971](storage/innobase/buf/buf0flu.cc#L1896-L1971)；`buf_flush_LRU_list` [L1981-2005](storage/innobase/buf/buf0flu.cc#L1981-L2005)；`Adaptive_flush` 命名空间 [L2007-2516](storage/innobase/buf/buf0flu.cc#L2007-L2516)（`initialize` [L2051-2078](storage/innobase/buf/buf0flu.cc#L2051-L2078)、`set_average` [L2081-2200](storage/innobase/buf/buf0flu.cc#L2081-L2200)、`get_pct_for_dirty` [L2205-2231](storage/innobase/buf/buf0flu.cc#L2205-L2231)、`get_pct_for_lsn` [L2235-2268](storage/innobase/buf/buf0flu.cc#L2235-L2268)、`set_flush_target_by_lsn` [L2275-2385](storage/innobase/buf/buf0flu.cc#L2275-L2385)、`set_flush_target_by_page` [L2391-2474](storage/innobase/buf/buf0flu.cc#L2391-L2474)、`page_recommendation` [L2486-2515](storage/innobase/buf/buf0flu.cc#L2486-L2515)）；`pc_sleep_if_needed` [L2525-2544](storage/innobase/buf/buf0flu.cc#L2525-L2544)；`buf_flush_page_cleaner_init` [L2551-2580](storage/innobase/buf/buf0flu.cc#L2551-L2580)；`pc_request` [L2608-2650](storage/innobase/buf/buf0flu.cc#L2608-L2650)；`pc_flush_slot` [L2655-2745](storage/innobase/buf/buf0flu.cc#L2655-L2745)；`pc_wait_finished` [L2753-2790](storage/innobase/buf/buf0flu.cc#L2753-L2790)；`buf_flush_page_coordinator_thread` [L2901-3323](storage/innobase/buf/buf0flu.cc#L2901-L3323)；`buf_flush_page_cleaner_thread` [L3326-3347](storage/innobase/buf/buf0flu.cc#L3326-L3347)；`buf_flush_fsync` [L3349-3372](storage/innobase/buf/buf0flu.cc#L3349-L3372)；`buf_flush_sync_all_buf_pools` [L3377-3399](storage/innobase/buf/buf0flu.cc#L3377-L3399)；`Buf_flush_list_added_lsns` 方法 [L4130-4178](storage/innobase/buf/buf0flu.cc#L4130-L4178) |
| [buf0dblwr.h](storage/innobase/include/buf0dblwr.h) / [buf0dblwr.cc](storage/innobase/buf/buf0dblwr.cc) | 刷脏路径上的 doublewrite 调用点（细节从略） | `dblwr::write` 声明 [buf0dblwr.h L191-192](storage/innobase/include/buf0dblwr.h#L191-L192)；`Double_write::write_to_datafile` 中的 `fil_io(..., sync, ...)` 调用 [buf0dblwr.cc L1702-1703](storage/innobase/buf/buf0dblwr.cc#L1702-L1703) |
| [mtr0mtr.h](storage/innobase/include/mtr0mtr.h) / [mtr0mtr.ic](storage/innobase/include/mtr0mtr.ic) / [mtr0mtr.cc](storage/innobase/mtr/mtr0mtr.cc) / [mtr0types.h](storage/innobase/include/mtr0types.h) | MTR memo 类型、入栈、提交、释放 | `mtr_memo_push` 宏 [mtr0mtr.h L120](storage/innobase/include/mtr0mtr.h#L120)；`mtr_memo_slot_t` [L152-167](storage/innobase/include/mtr0mtr.h#L152-L167)；`memo_push` [mtr0mtr.ic L38-52](storage/innobase/include/mtr0mtr.ic#L38-L52)；`mtr_memo_type_t` [mtr0types.h L287-306](storage/innobase/include/mtr0types.h#L287-L306)；`memo_slot_release` [mtr0mtr.cc L245-284](storage/innobase/mtr/mtr0mtr.cc#L245-L284)；`Process_dirty_blocks` [L331-357](storage/innobase/mtr/mtr0mtr.cc#L331-L357)；`mtr_t::commit` [L577-601](storage/innobase/mtr/mtr0mtr.cc#L577-L601)；`prepare_write` [L673-713](storage/innobase/mtr/mtr0mtr.cc#L673-L713)；`write` [L715-764](storage/innobase/mtr/mtr0mtr.cc#L715-L764)；`release_all` [L769-777](storage/innobase/mtr/mtr0mtr.cc#L769-L777)；`Command::execute` [L781-800](storage/innobase/mtr/mtr0mtr.cc#L781-L800) |
| [fil0innodb_pages_persistence.cc](storage/innobase/fil/fil0innodb_pages_persistence.cc) | mtr 脏页登记与 `page_became_dirty` 回调 | `page_became_dirty` [L47-49](storage/innobase/fil/fil0innodb_pages_persistence.cc#L47-L49)；`mtr_has_dirtied_pages` [L91-116](storage/innobase/fil/fil0innodb_pages_persistence.cc#L91-L116) |
| [log0chkp.cc](storage/innobase/log/log0chkp.cc) | checkpointer 的 Sync Flush 请求 | `log_request_sync_flush` [L602-652](storage/innobase/log/log0chkp.cc#L602-L652)；`Log_checkpointing::get_sync_flush_lsn` [L689-753](storage/innobase/log/log0chkp.cc#L689-L753)；`consider_sync_flush` [L755-772](storage/innobase/log/log0chkp.cc#L755-L772)；checkpointer 循环调用点 [L885](storage/innobase/log/log0chkp.cc#L885) |
| [sync0types.h](storage/innobase/include/sync0types.h) / [sync0debug.cc](storage/innobase/sync/sync0debug.cc) | Latch Order 枚举与 debug 校验 | BP 相关层级 [sync0types.h L219-227](storage/innobase/include/sync0types.h#L219-L227)；`latch_level_t` 全量 [L196-337](storage/innobase/include/sync0types.h#L196-L337)；`SYNC_NO_ORDER_CHECK` [L333](storage/innobase/include/sync0types.h#L333)；`LatchDebug::lock_validate` [sync0debug.cc L227-252](storage/innobase/sync/sync0debug.cc#L227-L252) |
| [ha_innodb.cc](storage/innobase/handler/ha_innodb.cc) | Buffer Pool 相关系统变量与默认值、实例/线程数推导 | `io_capacity`/`io_capacity_max` [L22249-22259](storage/innobase/handler/ha_innodb.cc#L22249-L22259)；`page_cleaners`/`max_dirty_pages_pct`/`_lwm`/`adaptive_flushing`/`flush_sync`/`flushing_avg_loops` [L22383-22419](storage/innobase/handler/ha_innodb.cc#L22383-L22419)；`buffer_pool_size`/`chunk_size`/`page_hash_locks` [L22540-22566](storage/innobase/handler/ha_innodb.cc#L22540-L22566)；`buffer_pool_instances` [L22611-22616](storage/innobase/handler/ha_innodb.cc#L22611-L22616)；`idle_flush_pct` [L22663-22668](storage/innobase/handler/ha_innodb.cc#L22663-L22668)；`lru_scan_depth`/`flush_neighbors` [L22694-22705](storage/innobase/handler/ha_innodb.cc#L22694-L22705)；`io_capacity_max` 初值推导 [L22956-22961](storage/innobase/handler/ha_innodb.cc#L22956-L22961)；`buf_flush_list_added_size` [L23007-23014](storage/innobase/handler/ha_innodb.cc#L23007-L23014)；`old_blocks_pct`/`time` [L23108-23118](storage/innobase/handler/ha_innodb.cc#L23108-L23118)；`random_read_ahead`/`read_ahead_threshold` [L23346-23355](storage/innobase/handler/ha_innodb.cc#L23346-L23355)；实例数自动推导 [L4650-4669](storage/innobase/handler/ha_innodb.cc#L4650-L4669)；page cleaner 数调整 [L5051-5057](storage/innobase/handler/ha_innodb.cc#L5051-L5057)；`innodb_old_blocks_pct_update` [L21027-21040](storage/innobase/handler/ha_innodb.cc#L21027-L21040) |
| [srv0srv.cc](storage/innobase/srv/srv0srv.cc) / [srv0srv.h](storage/innobase/include/srv0srv.h) / [srv0start.h](storage/innobase/include/srv0start.h) / [log0constants.h](storage/innobase/include/log0constants.h) | srv 变量初值与常量 | `srv_buf_pool_def_size` [srv0srv.cc L414-418](storage/innobase/srv/srv0srv.cc#L414-L418)；`srv_n_page_hash_locks` [L436](storage/innobase/srv/srv0srv.cc#L436)；`srv_LRU_scan_depth` [L442](storage/innobase/srv/srv0srv.cc#L442)；`srv_idle_flush_pct` [L456-457](storage/innobase/srv/srv0srv.cc#L456-L457)；`PCT_IO` [srv0srv.h L622-628](storage/innobase/include/srv0srv.h#L622-L628)；`BUF_POOL_SIZE_THRESHOLD` [srv0start.h L68](storage/innobase/include/srv0start.h#L68)；`INNODB_BUF_FLUSH_LIST_ADDED_SIZE_DEFAULT` [log0constants.h L502-503](storage/innobase/include/log0constants.h#L502-L503) |
| [btr0cur.cc](storage/innobase/btr/btr0cur.cc) / [fil0fil.cc](storage/innobase/fil/fil0fil.cc) | 上层取页调用示例 / `evict_after_write` 传递 | `btr_cur_search_to_nth_level` 中 `buf_page_get_gen` 调用 [btr0cur.cc L1063-1064](storage/innobase/btr/btr0cur.cc#L1063-L1064)；`buf_page_io_complete(bpage, evict_after_write)` 调用 [fil0fil.cc L7338](storage/innobase/fil/fil0fil.cc#L7338) |

---

## 参考

> **一句话看懂**：原文参考文献 + 本地源码基线 + 配套文档（REDO / Undo / Lock）链接。

原文（CatKang《庖丁解InnoDB之Buffer Pool》）所列参考：

1. [MySQL Source Code（8.0 分支）](https://github.com/mysql/mysql-server/tree/8.0)
2. [数据库故障恢复的前世今生](https://catkang.github.io/2019/01/16/crash-recovery.html)
3. Effelsberg, Wolfgang, and Theo Haerder. “Principles of database buffer management.” ACM Transactions on Database Systems (TODS) 9.4 (1984): 560-595. <https://www.researchgate.net/publication/220225054_Principles_of_Database_Buffer_Management>
4. [B+树数据库加锁历史](https://catkang.github.io/2022/01/27/btree-lock.html)
5. [B+树数据库故障恢复概述](https://catkang.github.io/2022/10/05/btree-crash-recovery.html)
6. [MySQL 8.0 Reference Manual 15.8.3.3 Making the Buffer Pool Scan Resistant](https://dev.mysql.com/doc/refman/8.0/en/innodb-performance-midpoint_insertion.html)
7. [MySQL 8.0 Reference Manual 15.5.1 Buffer Pool](https://dev.mysql.com/doc/refman/8.0/en/innodb-buffer-pool.html)
8. [庖丁解InnoDB之REDO LOG](https://catkang.github.io/2020/02/27/mysql-redo.html)
9. [数据库故障恢复机制的前世今生](https://catkang.github.io/2019/01/16/crash-recovery.html)
10. [Buffer pool 并发控制](https://zhuanlan.zhihu.com/p/129567245)
11. [Buffer Pool Performance Improvements in the InnoDB Storage Engine of MariaDB Server](https://archive.fosdem.org/2021/schedule/event/mariadb_buffer_pool_improvements/attachments/slides/4310/export/events/attachments/mariadb_buffer_pool_improvements/slides/4310/MariaDB_buffer_pool.pdf)
12. [PolarDB 数据库内核月报](http://mysql.taobao.org/monthly/2017/05/01/)

本文使用的本地源码基线：

- 仓库：`D:\MySQL\mysql-server-trunk\mysql-server-trunk`（`MYSQL_VERSION` = 26.10.0 Innovation，见 [MYSQL_VERSION:1-7](MYSQL_VERSION#L1-L7)）
- 主要目录：`storage/innobase/buf`、`storage/innobase/include`、`storage/innobase/mtr`、`storage/innobase/fil`、`storage/innobase/log`、`storage/innobase/handler`、`storage/innobase/sync`
- 配套文档：[庖丁解 InnoDB 之 REDO Log（源码整理版）](/posts/mysql/innodb-redo-log/)、[庖丁解 InnoDB 之 Undo Log（源码整理版）](/posts/mysql/innodb-undo-log/)、[庖丁解 InnoDB 之 Lock（源码整理版）](/posts/mysql/innodb-lock/)

[^1]: Effelsberg, Wolfgang, and Theo Haerder. “Principles of database buffer management.” ACM Transactions on Database Systems (TODS) 9.4 (1984): 560-595. 原文将其作为 FIX-UNFIX 接口的经典出处。
