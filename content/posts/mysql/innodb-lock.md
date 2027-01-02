---
title: "庖丁解 InnoDB 之 Lock（源码整理版）"
date: 2027-01-02T20:59:27+08:00
lastmod: 2027-01-02T20:59:27+08:00
draft: false
categories: ["MySQL"]
tags: ["InnoDB", "锁", "MySQL", "源码"]
series: ["庖丁解 MySQL 源码整理"]
ShowToc: false
---
> **文档编号：v5**
>
> 源码基线：MySQL **26.10.0 Innovation** trunk（本仓库 [MYSQL_VERSION:1-7](MYSQL_VERSION#L1-L7)，上一 LTS 为 9.7.0）
>
> 整理骨架：CatKang《庖丁解InnoDB之Lock》（2025-09-30，基于 MySQL 8.0，原文：<https://catkang.github.io/2025/09/30/mysql-lock.html>）。本文沿用原文的章节顺序与核心论点，逐节回到本仓库源码重新核对，并补充当前 trunk 的结构体、字段、函数调用链与行号证据；凡与原文（8.0）不一致之处，均在对应小节与[附录 A](#附录-a-版本差异速查)中显式标注。
>
> v2 说明：每章/节改为「**先白话、后源码**」——先用「一句话理解 / 先打个比方」讲清问题，再落到源码节选；15 张 Mermaid 图统一配色与视觉层次。
>
> v3 说明：新增[全景速览](#全景速览一张图看懂-innodb-加锁)与[第 0 章：一条 UPDATE 的加锁之旅（通俗例子）](#0-一条-update-的加锁之旅通俗例子)（不涉及源码，先建立直觉）；第 1–10 章补充大量**可直接上机演练**的例子（Session A/B 时序、完整建表脚本、预期锁与报错），并在每章末尾加「白话小结」。
>
> v4 说明：为全部 **71 段 C++ 源码节选 + 3 段 text 节选**逐块补充「**白话翻译**」——紧跟代码块，用一两句话说明这段代码到底在做什么、关键参数/返回值是什么意思；源码节选本身一字未改。
>
> v5 说明：新增[第 12 章：延伸——美团《Innodb中的事务隔离级别和锁的关系》逐节整理](#12-延伸美团innodb中的事务隔离级别和锁的关系逐节整理)——把这篇 2014 年经典入门文章的目录、例子（`class_teacher` 实验）用白话重讲一遍，并补充「对照本仓库源码的 10 条勘误速查表」（例如它描述的『每行两个隐藏版本号』并非 InnoDB 实现，真实是 `DB_TRX_ID` + `DB_ROLL_PTR` + Undo + ReadView；`unlock_row` 提前放锁只在 RC 及以下生效）。
>
> 阅读约定：
> - 行文采用「**先白话、后源码**」：每节先用大白话和类比把问题讲清楚（「一句话理解 / 打个比方」），再给出源码位置与节选作为依据；**每段源码节选后面都有一句「白话翻译」**；两者表述冲突时以源码节选为准。
> - 文内形如 `[lock0lock.cc:1734-1829](storage/innobase/lock/lock0lock.cc#L1734-L1829)` 的链接指向本仓库源码；行号以当前工作区为准，升级后可能漂移，请以函数名为准。
> - 代码块均为源码**节选**，有省略时会显式标注；中文注释为本文添加。
> - 原文有意省略的谓词锁（spatial/R-Tree）、谓词页锁、XA、压缩页等，本文只在必要处点到为止。
> - 本文讨论的是**事务锁（Lock）**，即在事务生命周期内持有、由 `lock_sys` 管理的锁；不讨论 Buffer Pool / B+Tree 的物理 **Latch**（`rw_lock_t`、`buf_block_t::lock` 等）。配套专题见 [Buffer Pool 文档](/posts/mysql/innodb-buffer-pool/)、[Undo 文档](/posts/mysql/innodb-undo-log/)、[Redo 文档](/posts/mysql/innodb-redo-log/)。

| 版本 | 日期 | 变更摘要 |
| --- | --- | --- |
| v1 | 2026-12-24 | 按 CatKang 原文目录重建 Lock 专题文档；基于 MySQL 26.10.0 trunk 源码补充 lock_t / lock_sys_t / Locks_hashtable、row_search_mvcc 加锁主干、Insert 唯一性检查、冲突判定与等待图、lock0wait.cc 后台死锁检测、try_unlock/隐式锁/物理层锁迁移与 8.0→trunk 差异速查 |
| v2 | 2026-12-29 | 通俗化改版：每章/节增加「一句话理解 / 先打个比方 / 用大白话说」导读，把生涩段落改写为白话 + 类比（全部源码节选与行号证据保持不变）；15 张 Mermaid 图统一配色与视觉层次（classDef、圆角/泳道节点、高亮链路）；新增 11.0「如果只记五句话」 |
| v3 | 2026-12-29 | 更通俗 + 丰富例子：新增「全景速览」图与「0. 一条 UPDATE 的加锁之旅」通俗走查；1–10 章补充 Session A/B 对照实验（三类异象、快照读 vs 加锁读、RC vs RR、NOWAIT/SKIP LOCKED、等待/唤醒/死锁/超时、隐式锁、Delete Mark 重复键、间隙阻塞插入等）；每章末尾新增「白话小结」 |
| v4 | 2026-12-29 | 代码讲解通俗化：为全部 71 段 C++ 源码节选 + 3 段 text 节选逐块新增「白话翻译」引用块，逐段说明代码在做什么、关键字段/返回值含义（源码节选未改动） |
| v5 | 2026-12-29 | 并入美团技术团队《Innodb中的事务隔离级别和锁的关系》（2014）：新增第 12 章，按原文小节整理两段锁、四种隔离级别、`class_teacher` 表上的 RC/RR 实验、MVCC/快照读/当前读、Next-Key 锁（含区间示意图）；并附 10 条源码对齐与勘误速查（MVCC 实现、unlock_row 作用范围、Serializable 锁粒度等） |

---

## 目录

- [全景速览：一张图看懂 InnoDB 加锁](#全景速览一张图看懂-innodb-加锁)
- [0. 一条 UPDATE 的加锁之旅（通俗例子）](#0-一条-update-的加锁之旅通俗例子)
  - [0.1 准备：两张小表](#01-准备两张小表)
  - [0.2 一条 UPDATE 语句](#02-一条-update-语句)
  - [0.3 第一步：给表挂个意向牌](#03-第一步给表挂个意向牌)
  - [0.4 第二步：沿索引找行，遇到一条锁一条](#04-第二步沿索引找行遇到一条锁一条)
  - [0.5 第三步：被人挡住怎么办](#05-第三步被人挡住怎么办)
  - [0.6 第四步：真正改数据](#06-第四步真正改数据)
  - [0.7 第五步：提交、放锁、叫号](#07-第五步提交放锁叫号)
  - [0.8 换个隔离级别：RC 下同一件事](#08-换个隔离级别rc-下同一件事)
  - [0.9 一句话总结](#09-一句话总结)
- [1. 隔离级别及并发控制](#1-隔离级别及并发控制)
  - [1.1 ANSI 隔离级别与三类异象](#11-ansi-隔离级别与三类异象)
  - [1.2 写操作、加锁读与快照读](#12-写操作加锁读与快照读)
  - [1.3 MySQL InnoDB 与 ANSI 对照表](#13-mysql-innodb-与-ansi-对照表)
  - [1.4 源码落点：隔离级别与读写分支](#14-源码落点隔离级别与读写分支)
- [2. InnoDB 加锁概述](#2-innodb-加锁概述)
  - [2.1 2PL 与 S/X 锁](#21-2pl-与-sx-锁)
  - [2.2 Lock Table 与锁等待](#22-lock-table-与锁等待)
  - [2.3 Record Lock、Gap Lock 与 Next Key Lock](#23-record-lockgap-lock-与-next-key-lock)
  - [2.4 位标记：type_mode 的编码](#24-位标记type_mode-的编码)
- [3. Select、Update、Delete 加锁过程](#3-selectupdatedelete-加锁过程)
  - [3.1 交互模式：index_read、general_fetch 与 row_search_mvcc](#31-交互模式index_readgeneral_fetch-与-row_search_mvcc)
  - [3.2 row_search_mvcc 的加锁主干](#32-row_search_mvcc-的加锁主干)
  - [3.3 加锁规则总括](#33-加锁规则总括)
  - [3.4 缩小加锁范围的三种优化](#34-缩小加锁范围的三种优化)
  - [3.5 示例：RR 等值加锁读](#35-示例rr-等值加锁读)
  - [3.6 Update 与 Delete：row_upd 的额外加锁](#36-update-与-deleterow_upd-的额外加锁)
  - [3.7 与原文对齐：trunk 的新变化](#37-与原文对齐trunk-的新变化)
- [4. Insert 加锁过程](#4-insert-加锁过程)
  - [4.1 调用链与三种重复键语义](#41-调用链与三种重复键语义)
  - [4.2 主键唯一性检查](#42-主键唯一性检查)
  - [4.3 唯一二级索引唯一性检查](#43-唯一二级索引唯一性检查)
  - [4.4 实际插入与 Insert Intention](#44-实际插入与-insert-intention)
  - [4.5 隐式锁与 Supremum 的 Fence Key 优化](#45-隐式锁与-supremum-的-fence-key-优化)
  - [4.6 为什么 RC 下二级索引唯一检查仍要 Next Key Lock](#46-为什么-rc-下二级索引唯一检查仍要-next-key-lock)
- [5. Lock 信息维护](#5-lock-信息维护)
  - [5.1 加锁入口汇总](#51-加锁入口汇总)
  - [5.2 lock_t 结构](#52-lock_t-结构)
  - [5.3 全局 lock_sys 与 rec_hash](#53-全局-lock_sys-与-rec_hash)
  - [5.4 trx_locks 与 lock 对象生命周期](#54-trx_locks-与-lock-对象生命周期)
  - [5.5 表锁与意向锁（简）](#55-表锁与意向锁简)
  - [5.6 trunk 的并发保护：分片 Latch](#56-trunk-的并发保护分片-latch)
- [6. Lock 的申请与等待](#6-lock-的申请与等待)
  - [6.1 lock_rec_lock：Fast 与 Slow 路径](#61-lock_rec_lockfast-与-slow-路径)
  - [6.2 冲突判断：lock_rec_other_has_conflicting](#62-冲突判断lock_rec_other_has_conflicting)
  - [6.3 冲突判定规则与矩阵](#63-冲突判定规则与矩阵)
  - [6.4 入队：lock_rec_add_to_queue](#64-入队lock_rec_add_to_queue)
  - [6.5 挂起与唤醒：add_to_waitq 到 lock_wait_suspend_thread](#65-挂起与唤醒add_to_waitq-到-lock_wait_suspend_thread)
  - [6.6 等待图边：blocking_trx 的创建与更新](#66-等待图边blocking_trx-的创建与更新)
- [7. 死锁检测](#7-死锁检测)
  - [7.1 死锁与 victim 选择](#71-死锁与-victim-选择)
  - [7.2 检测线程与快照](#72-检测线程与快照)
  - [7.3 建图与找环](#73-建图与找环)
  - [7.4 选 victim 与回滚](#74-选-victim-与回滚)
  - [7.5 8.0.18 改造与 trunk 的进一步演进](#75-8018-改造与-trunk-的进一步演进)
  - [7.6 CATS 权重与高优先级事务](#76-cats-权重与高优先级事务)
- [8. Lock 的释放和唤醒](#8-lock-的释放和唤醒)
  - [8.1 事务结束释放：lock_trx_release_locks](#81-事务结束释放lock_trx_release_locks)
  - [8.2 异常终止与取消等待](#82-异常终止与取消等待)
  - [8.3 RC 下提前放锁：try_unlock 与 lock_rec_unlock](#83-rc-下提前放锁try_unlock-与-lock_rec_unlock)
  - [8.4 XA PREPARE 时释放读锁](#84-xa-prepare-时释放读锁)
  - [8.5 授予与唤醒：lock_grant 与 lock_rec_grant_by_heap_no](#85-授予与唤醒lock_grant-与-lock_rec_grant_by_heap_no)
  - [8.6 FCFS 到 CATS](#86-fcfs-到-cats)
- [9. 隐式锁和故障恢复](#9-隐式锁和故障恢复)
  - [9.1 隐式锁的核心思路](#91-隐式锁的核心思路)
  - [9.2 主键上的隐式锁判断](#92-主键上的隐式锁判断)
  - [9.3 二级索引上的隐式锁判断](#93-二级索引上的隐式锁判断)
  - [9.4 隐式锁转显式锁](#94-隐式锁转显式锁)
  - [9.5 故障恢复中的隐式锁](#95-故障恢复中的隐式锁)
- [10. 物理层修改](#10-物理层修改)
  - [10.1 新 Record 插入：lock_update_insert](#101-新-record-插入lock_update_insert)
  - [10.2 Record 真正删除：lock_update_delete](#102-record-真正删除lock_update_delete)
  - [10.3 Record 修改与 Infimum 暂存](#103-record-修改与-infimum-暂存)
  - [10.4 Page Reorganize](#104-page-reorganize)
  - [10.5 Page 分裂与合并](#105-page-分裂与合并)
  - [10.6 函数对照表](#106-函数对照表)
- [11. 总结](#11-总结)
  - [11.0 如果只记五句话](#110-如果只记五句话)
  - [11.1 原文总结](#111-原文总结)
  - [11.2 源码视角的补充](#112-源码视角的补充)
- [12. 延伸：美团《Innodb中的事务隔离级别和锁的关系》逐节整理](#12-延伸美团innodb中的事务隔离级别和锁的关系逐节整理)
  - [12.1 一次封锁 or 两段锁？](#121-一次封锁-or-两段锁)
  - [12.2 四种隔离级别：先用一张表对齐 ANSI](#122-四种隔离级别先用一张表对齐-ansi)
  - [12.3 MySQL 中锁的种类：表锁、行锁、MDL](#123-mysql-中锁的种类表锁行锁mdl)
  - [12.4 Read Committed：写要加锁，读却不加锁？](#124-read-committed写要加锁读却不加锁)
  - [12.5 Repeatable Read 的「读」：三个事务的快照实验](#125-repeatable-read-的读三个事务的快照实验)
  - [12.6 不可重复读 vs 幻读；悲观锁 vs 乐观锁](#126-不可重复读-vs-幻读悲观锁-vs-乐观锁)
  - [12.7 原文的 InnoDB MVCC 描述与源码对齐](#127-原文的-innodb-mvcc-描述与源码对齐)
  - [12.8 「读」与「读」的区别：快照读 vs 当前读](#128-读与读的区别快照读-vs-当前读)
  - [12.9 「写」（当前读）与 Next-Key 锁：原文的核心实验](#129-写当前读与-next-key-锁原文的核心实验)
  - [12.10 Serializable：读加共享锁，写加排他锁](#1210-serializable读加共享锁写加排他锁)
  - [12.11 原文观点对照与勘误速查](#1211-原文观点对照与勘误速查)
- [附录 A 版本差异速查](#附录-a-版本差异速查)
- [附录 B 源码索引](#附录-b-源码索引)
- [参考](#参考)

---

## 全景速览：一张图看懂 InnoDB 加锁

在进正文之前，先用一张图把整篇文章要讲的东西串起来——**谁在加锁、锁放在哪、冲突了怎么办、什么时候放、谁来叫号、怎么防死锁**：

```mermaid
flowchart TB
    subgraph APP["SQL 层"]
        S1(["普通 SELECT<br/>快照读：不加锁"])
        S2(["加锁读 SELECT ... FOR UPDATE / FOR SHARE<br/>UPDATE / DELETE / INSERT"])
    end

    subgraph ENTRY["加锁入口（第 3、4 章）"]
        E1["row_search_mvcc → sel_set_rec_lock"]
        E2["row_upd / btr_cur → *_modify_check_and_lock"]
        E3["row_ins_* → 唯一性检查 / 插入意向锁"]
    end

    subgraph CORE["锁系统核心（第 5、6 章）"]
        C1["lock_rec_lock<br/>快路径 / 慢路径"]
        C2["rec_lock_check_conflict<br/>冲突吗？"]
        C3[("rec_hash：按页号分格的锁队列<br/>granted 在前 · waiting 在后")]
    end

    subgraph WAIT["等待与唤醒（第 6、7、8 章）"]
        W1["add_to_waitq → lock_wait_suspend_thread<br/>拿号（slot）睡觉"]
        W2["后台 lock_wait_timeout_thread<br/>查超时 · 找死锁 · 算权重"]
        W3["lock_grant / move_to_front<br/>叫号并唤醒"]
    end

    S1 -->|"第 1 章"| RV["ReadView + Undo 版本链"]
    S2 --> E1
    S2 --> E2
    S2 --> E3
    E1 --> C1
    E2 --> C1
    E3 --> C1
    C1 --> C2
    C2 -->|"无冲突"| C3
    C2 -->|"有冲突"| W1
    W1 --> C3
    W2 -.->|"选 victim / 超时取消"| W1
    W1 -.->|"被唤醒后重试"| C1
    C3 -->|"事务结束 / 提前放锁"| W3
    W3 -.->|"授予并唤醒"| W1

    classDef read fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    classDef sql fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    classDef core fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    classDef wait fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100
    classDef store fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    class S1,RV read
    class S2 sql
    class E1,E2,E3,C1,C2 core
    class W1,W2,W3 wait
    class C3 store
    style APP fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
    style ENTRY fill:#F9F5FF,stroke:#CE93D8,stroke-dasharray:4 3
    style CORE fill:#F9F5FF,stroke:#CE93D8,stroke-dasharray:4 3
    style WAIT fill:#FFFAF0,stroke:#FFCC80,stroke-dasharray:4 3
```

三条主线，对应三个阅读问题：

| 主线 | 章节 | 回答的问题 |
| --- | --- | --- |
| ① 什么时候加锁 | 第 1–4 章 | 同一个隔离级别下，为什么写、加锁读、快照读看到的和锁住的都不一样？一条 SELECT / UPDATE / DELETE / INSERT 分别会锁哪些记录和区间？ |
| ② 锁长什么样、怎么申请 | 第 5–6 章 | 一把锁在内存里是什么结构、记在哪？申请时怎么判冲突、怎么排队、怎么睡觉？ |
| ③ 怎么放、怎么醒、怎么防死锁 | 第 7–10 章 | 锁什么时候释放、放完叫醒谁、死锁怎么发现和挑 victim？以及「隐式锁」和「记录搬家时锁怎么跟着搬」 |

> 如果时间有限，建议先读下面的 **第 0 章**（不涉及源码，10 分钟建立直觉），再按需跳读后面的源码章节。

---

## 0. 一条 UPDATE 的加锁之旅（通俗例子）

这一章**不讲源码**，只用一张小表演练一条普通到不能再普通的 `UPDATE`：看看 InnoDB 在背后都干了什么。读完这一章，后面每一节你都知道它在解释这里的哪一步。

### 0.1 准备：两张小表

```sql
-- 表 t1：k1 上是普通（非唯一）二级索引
CREATE TABLE t1 (
  id      INT PRIMARY KEY,
  k1      INT,
  content VARCHAR(16),
  KEY idx_k1 (k1)
) ENGINE=InnoDB;

INSERT INTO t1 VALUES
  (2, 10, 'a'),   -- idx_k1 里的记录是 (k1=10, id=2)
  (5, 10, 'b'),   -- (k1=10, id=5)
  (4, 18, 'c'),   -- (k1=18, id=4)
  (8, 30, 'd');   -- (k1=30, id=8)

-- 表 t2：k1 上是唯一二级索引（后面讲唯一性检查、隐式锁时用）
CREATE TABLE t2 (
  id      INT PRIMARY KEY,
  k1      INT,
  content VARCHAR(16),
  UNIQUE KEY un_k1 (k1)
) ENGINE=InnoDB;

INSERT INTO t2 VALUES (2,10,'a'), (4,18,'c'), (8,30,'d');
```

记住两个「排队顺序」：

- **主键（聚簇索引）** 按 `id` 排：`id = 2 → 4 → 5 → 8`；
- **`idx_k1`** 按 `(k1, id)` 排：`(10,2) → (10,5) → (18,4) → (30,8)`。

后面的所有例子都围绕这两张表和这 4 行数据展开。

### 0.2 一条 UPDATE 语句

假设隔离级别是默认的 **Repeatable Read**，事务 T1 执行：

```sql
BEGIN;
UPDATE t1 SET content = 'A' WHERE k1 = 10;
```

请带着四个问题往下看：**锁什么？怎么找？找不着/被挡住怎么办？提交后谁被叫醒？**

### 0.3 第一步：给表挂个意向牌

动表之前，InnoDB 先给 `t1` 挂一把**表级意向排他锁（IX）**，意思是「我要改这张表里的某些行，别拿整表锁来烦我」。它不挡别的普通 DML，只用来和「整表加锁」的 DDL / `LOCK TABLES` 划清界限。

### 0.4 第二步：沿索引找行，遇到一条锁一条

优化器发现 `k1 = 10` 能走 `idx_k1`，于是从 `idx_k1` 上一条条取记录（`index_read` / `general_fetch`）。InnoDB 的规矩是**先锁住、再返回**，于是 T1 边走边加锁：

| 扫到的记录 | 在 `idx_k1` 上加的锁（RR） | 为什么 | 回表主键加的锁 |
| --- | --- | --- | --- |
| `(10, 2)` | **Next Key Lock（X）**：锁住它左边的空当 + 它自己 | 命中等值条件 | `id=2` 记录上的 **Record Lock（X）** |
| `(10, 5)` | **Next Key Lock（X）** | 命中 | `id=5` 记录上的 **Record Lock（X）** |
| `(18, 4)` | **Gap Lock（X）**：只锁它左边的空当 | 第一条不相等的记录 → 收尾封口 | 不需要回表 |

用一张图看这三个锁盖住的「地盘」：

```mermaid
flowchart LR
    PREV["(更早的记录)"] -->|"Next Key 覆盖：(..., (10,2)]"| R1["(10,2)"]
    R1 -->|"Next Key 覆盖：((10,2), (10,5)]"| R2["(10,5)"]
    R2 -->|"Gap 覆盖：((10,5), (18,4))"| R3["(18,4)"]
    R3 --> R4["(30,8)"]

    classDef locked fill:#FFF3E0,stroke:#EF6C00,stroke-width:2px,color:#E65100
    classDef gap fill:#FFF8E1,stroke:#F9A825,stroke-width:2px,color:#795548
    classDef plain fill:#ECEFF1,stroke:#90A4AE,color:#546E7A
    class R1,R2 locked
    class R3 gap
    class PREV,R4 plain
```

**效果**：现在别人想插一条 `k1 = 12` 的行（`(12, x)` 正好落在 `(10,5)` 和 `(18,4)` 之间），会撞上 `(18,4)` 上的 Gap Lock，只能等；而 `k1 = 30` 之后、或 `k1 < 10` 的区间没被锁，插进去不受影响。

### 0.5 第三步：被人挡住怎么办

假设在 T1 之前，事务 T2 已经执行了 `UPDATE t1 SET content='B' WHERE id = 5;` 但还没提交——它拿着 `id=5` 上的 X 锁。

- T1 扫到 `(10, 5)`、想加 X 锁时发现**和 T2 冲突**；
- T1 在锁队列里**登记一把「等待中」的 X 锁**，然后线程**睡觉**（占一个等待号 slot），不再占 CPU；
- 后台线程记下等待关系：「**T1 在等 T2**」；
- T2 提交 → 释放它的锁 → InnoDB **叫号**：T1 被唤醒，重试加锁，成功；
- 如果 T2 一直不提交，超过 `innodb_lock_wait_timeout` 秒 → T1 报错 `ERROR 1205 (Lock wait timeout exceeded)`；
- 如果 T1 和 T2 互相等（成环）→ 后台线程找到这个环，挑一个事务回滚（victim），被选中的报 `ERROR 1213 (Deadlock found...)`。

### 0.6 第四步：真正改数据

拿到锁后，T1 修改 `id=2` 和 `id=5` 两条主键记录：

- 每一行都写成一个**新版本**，旧版本留在 Undo Log 里，供快照读的事务看（MVCC）；
- 因为 `k1` 没变、只有 `content` 变（`content` 不在索引里），**二级索引不需要动**；
- 主键记录上的 `DB_TRX_ID` 会被改成 T1 的事务号——这就是后面要讲的「**隐式锁**」：T1 对这两行的写锁，靠这个事务号「记账」。

### 0.7 第五步：提交、放锁、叫号

```sql
COMMIT;
```

T1 提交时，按 2PL 一次性**释放自己持有的全部锁**。放锁的同时还要**叫号**：刚才被 `(18,4)` 上的 Gap Lock 挡住、一直想插 `k1=12` 的事务此时被唤醒，INSERT 成功。

### 0.8 换个隔离级别：RC 下同一件事

如果隔离级别换成 **Read Committed**，同一条 `UPDATE ... WHERE k1 = 10` 的锁会「瘦一圈」：

| 对比项 | RR（默认） | RC |
| --- | --- | --- |
| `(10,2)`、`(10,5)` 上 | Next Key Lock | **Record Lock（只锁记录本身）** |
| `(18,4)`（第一条不相等） | Gap Lock | **不加锁** |
| 别人插 `k1 = 12` | 被挡住 | 可以插 |
| 扫到不匹配 / 带删除线的记录 | 照锁不误 | 先锁后**当场放掉** |

一句话：**RR 用「记录 + 空当」把区间封死（防幻读、保唯一性）；RC 只锁记录本身，锁得更窄、并发更高。**

### 0.9 一句话总结

`UPDATE` 的一生：**挂意向牌 → 沿索引边走边锁 → 被挡就排队睡觉 → 被叫醒再改 → 提交时全部放掉并叫下一位**。后面每一章，都是把这句白话拆成源码。

---

## 1. 隔离级别及并发控制

**先打个比方**：数据库像一间多人共用的账房，大家同时查账、改账。**隔离级别**就是账房老板定下的「允许你偷看到别人多少动作」的规矩——管得松，干活快，但容易看花眼；管得紧，不容易出错，但大家得排队。隔离性的本质，就是在**单事务的正确性**与**数据库并发性能**之间做权衡，所以数据库把隔离级别做成可选项；而**并发控制**，就是保证「你选的这档规矩真的被遵守」的底层机制。

原文先梳理了两个分类维度：

| 维度 | 分类 | 含义 |
| --- | --- | --- |
| 冲突检测时机 | Lock-based | 在操作（甚至事务）开始前就检测冲突，冲突则等待或丢弃 |
|  | Timestamp-based | 真正写数据时才检测冲突 |
|  | Validation-based | 事务 Commit 时才检测冲突 |
| 是否多版本 | 单版本 | 读写互相阻塞 |
|  | 多版本（MVCC） | 读操作读历史版本，避免读写互相阻塞 |

InnoDB 的做法可以概括为 **「写的人加锁，读的人看快照」**（Lock + MVCC）：

- **写事务（改数据）**：动手之前先把要改的那行「上锁」，一直锁到事务提交或回滚；别人想碰同一行，只能排队等。这就是 **Lock**。
- **只读事务（普通 SELECT）**：干脆不加锁，走 **MVCC（快照读，Snapshot Read）**——事务第一次读（RR）或每条语句开始（RC）时，给当时「谁还活着、谁已提交」拍一张合影，叫作 `ReadView`；之后每读到一行，就按这一行的事务 ID 对照合影判断「这个版本我该不该看到」，不该看到就顺着 `DB_ROLL_PTR` 去 Undo Log 里翻出自己的历史版本（Undo 细节见 [Undo 文档](/posts/mysql/innodb-undo-log/)）。
- **加锁读（当前读，Lock Read）**：`SELECT ... FOR UPDATE` / `FOR SHARE` 这类语句主动放弃 MVCC，跟写操作一样「先锁再读」——读到的必然是最新版本，也会和写请求互相阻塞。

### 1.1 ANSI 隔离级别与三类异象

1992 年 ANSI SQL-92 定义了三种「异象（phenomena）」，用大白话讲就是三种「看花眼」：

- **脏读（Dirty Read，P1）**：别人的账还没记完（事务未提交，随时可能反悔回滚），你就把数抄走了；对方一撤销，你抄到的就是「假数」。
- **不可重复读（Non-Repeatable / Fuzzy Read，P2）**：同一个事务里前后读同一行，两次结果不一样——因为中间被别人改了或删了。
- **幻读（Phantom Read，P3）**：同一个 `WHERE` 条件前后数两遍，第二次凭空多出（或少掉）几行——像刚点完钱，有人又往抽屉里塞了几张。

并按「能排除多少异象」定义了四个隔离级别：

| 隔离级别 | Dirty Read（P1） | Non-Repeatable（P2） | Phantom（P3） |
| --- | --- | --- | --- |
| Read Uncommitted | 可能 | 可能 | 可能 |
| Read Committed | 排除 | 可能 | 可能 |
| Repeatable Read | 排除 | 排除 | 可能 |
| Serializable | 排除 | 排除 | 排除 |

> 注：原文指出 ANSI 标准本身存在一些问题和歧义（如对 P3 的定义只提到「修改/增加/删除」而各数据库实现各异），细节可参考原文引用的《数据库事务隔离发展历史》。本文只关心 InnoDB 的实现与标准的差异。

**上手例子：用一张 `account` 表演示三种异象**

```sql
CREATE TABLE account (id INT PRIMARY KEY, balance INT) ENGINE=InnoDB;
INSERT INTO account VALUES (1, 100);
```

| 异象 | 时间线（A = 读事务，B = 写事务） | 结果 |
| --- | --- | --- |
| **脏读**（RU） | A：`BEGIN; SELECT balance FROM account WHERE id=1;` → 100<br/>B：`UPDATE account SET balance=200 WHERE id=1;`（**未提交**）<br/>A：再 `SELECT` 一次 | A 读到 **200**；B 随后 `ROLLBACK`，这个 200 其实「从未存在过」 |
| **不可重复读**（RC） | A：`BEGIN; SELECT balance FROM account WHERE id=1;` → 100<br/>B：`UPDATE ... SET balance=200 ...; COMMIT;`<br/>A：再 `SELECT` 一次 | 第二次读到 **200**，同一个事务两次读不一样 |
| **幻读**（RC） | A：`BEGIN; SELECT COUNT(*) FROM account WHERE balance >= 100;` → 1<br/>B：`INSERT INTO account VALUES (2, 300); COMMIT;`<br/>A：再数一遍 | 第二次数到 **2**，凭空多出一行「幽灵」 |

> 同一张表在 **RR 的快照读**下：A 的第二次 `SELECT` 仍读到 100，第二次 `COUNT(*)` 仍得到 1——因为 A 始终在看自己事务第一次读时拍下的那张「合影」。这也是 §1.3 要讲的核心差异。

### 1.2 写操作、加锁读与快照读

InnoDB 的三种数据访问模式可以这样示意：

```mermaid
flowchart LR
    W(["写操作<br/>Update / Delete / Insert"])
    LR(["加锁读<br/>SELECT ... FOR UPDATE / FOR SHARE"])
    SR(["快照读<br/>普通 SELECT"])

    subgraph NOW["记录的最新版本（当前 Page）"]
        R[("rec<br/>DB_TRX_ID = T2")]
    end

    subgraph HIST["Undo 历史版本链"]
        H1["旧版本<br/>trx_id = T1"] -.-> H2["更旧版本 ..."]
    end

    R -.-> H1
    W -->|"先加 X 锁再修改"| R
    LR -->|"先加 S/X 锁再读取"| R
    SR -->|"按 ReadView 判断可见性"| R
    SR -.->|"不可见：沿 DB_ROLL_PTR 回溯"| H1

    classDef entry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    classDef now fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    classDef hist fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    class W,LR,SR entry
    class R now
    class H1,H2 hist
    style NOW fill:#F1F8E9,stroke:#AED581,stroke-dasharray:4 3
    style HIST fill:#F9F5FF,stroke:#CE93D8,stroke-dasharray:4 3
```

一句话记住：**写操作和加锁读看的是「现在」，快照读看的是「过去」**。同一个事务里把两种模式混着用，就可能出现反直觉的现象——原文引用了 MySQL 官方文档的例子：

```sql
SELECT COUNT(c1) FROM t1 WHERE c1 = 'xyz';
-- 返回 0：没有符合条件的行（快照读，读的是 ReadView 时刻的快照，且没有加锁）
DELETE FROM t1 WHERE c1 = 'xyz';
-- 却删除了若干行：这些行是其他事务在 SELECT 之后、DELETE 之前刚提交的（当前读，读到最新版本并加锁）
```

原因是前一条 `SELECT` 默认走 MVCC，**没有对访问的记录加锁**；`DELETE` 是当前读，能看到并删除别人刚提交且满足条件的记录。要让两条语句看到一致的数据，需要把 `SELECT` 改成**加锁读**：

```sql
SELECT COUNT(c1) FROM t1 WHERE c1 = 'xyz' FOR UPDATE;  -- 或 FOR SHARE
```

**上手例子：同一时刻，快照读和加锁读看到的值不一样**

```sql
-- 准备：account 里只有 (1, 100)；T1 用默认的 RR 隔离级别
-- T1:
BEGIN;
SELECT balance FROM account WHERE id = 1;             -- 第 1 次读：100（快照读，拍下合影）
-- T2（另一个连接）:
BEGIN; UPDATE account SET balance = 200 WHERE id = 1; COMMIT;
-- T1:
SELECT balance FROM account WHERE id = 1;             -- 还是 100（看「过去」）
SELECT balance FROM account WHERE id = 1 FOR UPDATE;  -- 变成 200（看「现在」，并锁住 id=1）
```

同一行数据、同一个事务，普通 `SELECT` 和 `FOR UPDATE` 却给出两个答案——因为前者走 MVCC 看「合影」，后者走加锁读看「现在」。

因此，讨论 InnoDB 的隔离级别必须区分**加锁访问**与**快照访问**。原文的对照表如下（P1 = Dirty Read，P2 = Non-Repeatable，P3 = Phantom；空格表示不会出现）：

| ANSI | MySQL InnoDB 加锁访问 | MySQL InnoDB 快照访问 |
| --- | --- | --- |
| Read Uncommitted | P3 | P1, P2, P3 |
| Read Committed | P3 | P2, P3 |
| Read Repeatable | （无） | （无） |
| Serializable | （无） | （无） |

### 1.3 MySQL InnoDB 与 ANSI 对照表

ANSI 的口诀是「升一级就多挡一个异象」，但 InnoDB 的情况不同：**同一档隔离级别，加锁读和快照读的表现并不一样**。原文对这张表解释如下：

- **加锁访问**（写操作、`SELECT ... FOR UPDATE/SHARE`）——看「当前版本」：
  - RU / RC：只锁住访问到的 Key，而且锁到事务结束才放。别人改不了也删不了这些行，所以**不会**有脏读和不可重复读；
  - RR / Serializable：额外把访问到的 Range（区间）也一并锁定（Gap / Next Key Lock），同样锁到事务结束。区间被封锁，别人插不进来，所以**没有**幻读。
- **快照读**（普通 `SELECT`）——只看「自己那张合影（ReadView）」：
  - RU：根本不判可见性，直接读最新版本，所以 P1、P2、P3 全都有；
  - RC：每条查询重新拍一张合影，看不到别人的未提交数据（排除脏读），但两条语句之间别人提交的修改会「露出来」（P2、P3 还在）；
  - RR：整个事务只在第一次读时拍一次合影，之后始终看同一张照片——单行不会变、范围里新增的行也看不见，**连幻读一起挡了**。这是 InnoDB 与 ANSI 标准不一样的地方，也是常见误解的来源；
  - Serializable：干脆不用 MVCC，普通 `SELECT` 也被隐式升级成加锁读，三种异象全部杜绝。

**上手例子：RC 与 RR 的快照读对照**

用上面同一段时序（T1 先读，T2 修改并提交，T1 再读），只切换 T1 的隔离级别：

| T1 的隔离级别 | T1 第一次 `SELECT balance` | T2 提交后，T1 再 `SELECT balance` | 说明 |
| --- | --- | --- | --- |
| Read Committed | 100 | **200** | 每条语句重新拍合影 → 能看见别人刚提交的修改（P2 存在） |
| Repeatable Read | 100 | **100** | 整个事务只拍一次合影 → 始终看同一版（P2 被排除） |

> 把上面的普通 `SELECT` 换成 `SELECT ... FOR UPDATE`：两种级别下 T1 第二次都会读到 **200**（当前读），并锁住 `id=1`——这就是「加锁访问和快照访问必须分开讨论」的根本原因。

实际生产基本只在 Read Committed 与 Read Repeatable 之间选择：RU 太松（脏读），Serializable 又丢掉了 MVCC 的并发优势。本文只关心 **InnoDB 加锁访问（Lock）的实现**。

### 1.4 源码落点：隔离级别与读写分支

上面说的是「怎么理解」，下面开始「怎么落到代码」。这一节只要盯住三处即可：隔离级别枚举、`skip_gap_locks()`、「快照读还是加锁读」的分叉点 `row_search_mvcc()`。

**（1）隔离级别枚举**定义在 `trx_t` 内部（[trx0trx.h:671-694](storage/innobase/include/trx0trx.h#L671-L694)），`trx->isolation_level` 保存当前事务级别（[trx0trx.h:853](storage/innobase/include/trx0trx.h#L853)）：

```cpp
// [trx0trx.h:671-694] 节选
struct trx_t {
  enum isolation_level_t {
    READ_UNCOMMITTED, /* 非锁定 SELECT 不看旧版本，读最新 */
    READ_COMMITTED,   /* 每条一致性读读自己的快照；锁定读只锁记录不锁 gap */
    REPEATABLE_READ,  /* 默认；同一事务一致性读看同一快照；锁定读用 next-key */
    SERIALIZABLE      /* 普通 SELECT 转成加锁读 */
  };
```

> **白话翻译**：就是四个隔离级别的枚举：RU、RC、RR（默认）、Serializable。源码注释写得很直白——RU 连旧版本都不看；RC 每条一致性读重新取快照、锁定读不锁 gap；RR 整个事务共用一个快照、锁定读用 next-key；Serializable 把普通 SELECT 也升级成加锁读。

**（2）「低隔离级别不锁 Gap」的代码依据**是 `trx_t::skip_gap_locks()`（[trx0trx.h:1120-1131](storage/innobase/include/trx0trx.h#L1120-L1131)）：

```cpp
// [trx0trx.h:1120-1131] 节选
bool skip_gap_locks() const {
  switch (isolation_level) {
    case READ_UNCOMMITTED:
    case READ_COMMITTED:
      return (true);
    case REPEATABLE_READ:
    case SERIALIZABLE:
      return (false);
  }
  ...
}
bool releases_non_matching_rows() const { return skip_gap_locks(); } // [trx0trx.h:1138]
bool releases_gap_locks_at_prepare() const { return isolation_level <= READ_COMMITTED; } // [trx0trx.h:1116-1118]
```

> **白话翻译**：核心就三行判断：**隔离级别 <= RC 就「跳过 gap」**。`releases_non_matching_rows()` 复用它（RC 下扫到不匹配/删除线记录当场解锁）；`releases_gap_locks_at_prepare()` 表示 RC 及以下在 XA PREPARE 时可以先放 gap 读锁。

后文会看到：这个函数同时出现在 `row_search_mvcc()` 的加锁判断、`row_ins_scan_sec_index_for_duplicate()`、`lock_rec_inherit_to_gap()` 等关键位置。

**（3）快照读 vs 加锁读的分叉点在 `row_search_mvcc()`**（[row0sel.cc:4839-4860](storage/innobase/row/row0sel.cc#L4839-L4860)）。`prebuilt->select_lock_type` 在 SQL 层（handler 层）就决定了：普通 SELECT 为 `LOCK_NONE`，加锁读为 `LOCK_S`/`LOCK_X`，写操作为 `LOCK_X`：

```cpp
// [row0sel.cc:4839-4859] 节选
} else if (prebuilt->select_lock_type == LOCK_NONE) {
  /* 一致性读（快照读）：分配 ReadView */
  if (!srv_read_only_mode) {
    trx_assign_read_view(trx);        // RR 只分配一次；RC 每条语句重新分配
  }
  prebuilt->sql_stat_start = false;
} else {
wait_table_again:
  /* 加锁读/写操作：先给表加意向锁 IS（S 锁）或 IX（X 锁） */
  err = lock_table(0, index->table,
                   prebuilt->select_lock_type == LOCK_S ? LOCK_IS : LOCK_IX,
                   thr);
  ...
}
```

> **白话翻译**：`row_search_mvcc` 里的分叉：`select_lock_type == LOCK_NONE` 就是普通 SELECT，走快照读、调 `trx_assign_read_view` 拍合影；否则是加锁读/写，先给整张表加意向锁（读配 IS、写配 IX），再进去逐条加锁。

补充几个相关分支：

- **Read Uncommitted 的快照读**不判断可见性，直接用最新版本：[row0sel.cc:5332-5335](storage/innobase/row/row0sel.cc#L5332-L5335) `/* Do nothing: we let a non-locking SELECT read the latest version */`；
- **Serializable** 下普通 SELECT 被提升为 `LOCK_S`：在 `ha_innobase::external_lock()` 里处理（[ha_innodb.cc:19145-19149](storage/innobase/handler/ha_innodb.cc#L19145-L19149)）：

```cpp
// [ha_innodb.cc:19145-19149] 节选
} else if (trx->isolation_level == TRX_ISO_SERIALIZABLE &&
           m_prebuilt->select_lock_type == LOCK_NONE &&
           thd_test_options(thd, OPTION_NOT_AUTOCOMMIT | OPTION_BEGIN)) {
  m_prebuilt->select_lock_type = LOCK_S;
  m_stored_select_lock_type = LOCK_S;
}
```

> **白话翻译**：Serializable 下普通 SELECT 被悄悄升级：如果事务是 SERIALIZABLE、本语句原本不想加锁、又在显式事务块内，就把 `select_lock_type` 从 `LOCK_NONE` 改成 `LOCK_S`——普通读也变成了加锁读。

- `trx_assign_read_view()`（[trx0trx.cc:2360-2375](storage/innobase/trx/trx0trx.cc#L2360-L2375)）只在 `trx->read_view` 尚未打开时调用 `view_open()`；RR 下 `prebuilt->sql_stat_start` 在语句间不会重置（事务级只取一次），RC 下每条语句都会重新进入上面 `LOCK_NONE` 分支重新取一次。

> **白话小结**：隔离级别就是「允许你看别人多少动作」；在 InnoDB 里同一个级别还要分两种看法——**加锁读看「现在」（并上锁），快照读看「过去」（自己那张合影）**。RR 的快照读始终看同一张合影，所以连幻读也挡了；而加锁读靠「记录锁 + 区间锁」把「现在」锁稳。下一章开始看这些锁长什么样。

---

## 2. InnoDB 加锁概述

**用大白话说**：加锁就是「谁先到谁占座」。InnoDB 的规矩是：**事务前半场只加锁、不放锁；到了提交或回滚（后半场）一口气全放掉**。下面先讲这个规矩（2PL）和两种最基本的锁（2.1），再讲所有锁记在哪、有哪几种（2.2–2.4）。

### 2.1 2PL 与 S/X 锁

InnoDB 遵循 **2PL（Two-Phase Locking）**：把一个事务的一生分成上下半场——

- **增长阶段（Growing Phase）**：可以不断对数据库对象加锁，但不能放锁；
- **缩减阶段（Shrinking Phase）**：只能放锁、不能再加锁。

InnoDB 中**缩减阶段的起点就是事务 Commit 或 Rollback**。换句话说，锁一旦加上，默认要一直攥到事务结束——这样别人才不会在事务中途把你「看到/改过」的东西改掉（行级锁有少量例外，见 [3.4](#34-缩小加锁范围的三种优化) 中 RC 下的提前放锁，以及 [8.4](#84-xa-prepare-时释放读锁) 的 XA PREPARE）。

两种最基本的记录锁（[lock0types.h:54-64](storage/innobase/include/lock0types.h#L54-L64)）：

- **S 锁（共享锁 / 读锁）= 阅览室的书**：谁都能同时拿来读（S 与 S 兼容）；
- **X 锁（排他锁 / 写锁）= 独占修改权**：我拿着的时候，别人读也不行、写更不行（X 与 S/X 都互斥）。

```cpp
// [lock0types.h:53-64] 节选
enum lock_mode {
  LOCK_IS = 0,   /* 表级意向共享，本文从略 */
  LOCK_IX,       /* 表级意向排他，本文从略 */
  LOCK_S,        /* 共享锁：行读锁，S 与 S 兼容 */
  LOCK_X,        /* 排他锁：行写锁，X 与 S/X 都互斥 */
  LOCK_AUTO_INC, /* 自增计数器锁 */
  LOCK_NONE
};
```

> **白话翻译**：`lock_mode` 枚举：真正的行级模式只有 `LOCK_S`（读锁）和 `LOCK_X`（写锁）；`IS/IX` 是表级意向锁；`AUTO_INC` 是自增锁；`LOCK_NONE` 表示不加锁（快照读）。

### 2.2 Lock Table 与锁等待

所有锁的「谁拿着、谁在等」都记在一个全局总账本里，叫 **Lock Table**（代码里就是 `lock_sys` 的 `rec_hash`，见 [5.3](#53-全局-lock_sys-与-rec_hash)）。用法就像一张**候位登记表**：

1. 事务 T3 想改记录 A，于是申请 A 上的 X 锁；
2. 查总账本：A 身上已经有 T1、T2 两把 S 锁（而 S 与 X 互斥）；
3. T3 现场登记一把「**等待中（Waiting）**」的 X 锁，挂在 A 的锁队列里，然后自己去睡觉；
4. T1、T2 提交或回滚时把各自的 S 锁还回去；挡路的人都走了，就叫醒 T3，把 X 锁授予它。

```mermaid
flowchart TB
    subgraph Q["记录 A 的锁队列（rec_hash 某个 cell 的链表：granted 在前，waiting 在后）"]
        direction TB
        L1["T1：S 锁（GRANTED）"] --> L2["T2：S 锁（GRANTED）"] --> L3["T3：X 锁（WAITING）"]
    end
    T3(["线程 T3<br/>lock_rec_lock_slow → add_to_waitq"]) -->|"冲突：登记排队并挂起"| L3
    R(["T1 / T2 提交<br/>lock_trx_release_locks → lock_rec_grant"]) -->|"挡路者离场：叫号授予"| L3

    classDef granted fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    classDef waiting fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100
    classDef thread fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    class L1,L2 granted
    class L3 waiting
    class T3,R thread
    style Q fill:#FAFAFA,stroke:#90A4AE,stroke-dasharray:4 3
```

**上手例子：用 `t1` 的一行演示排队**（`id=2` 这一行，见第 0 章的建表脚本）

| 步骤 | T1（读） | T2（读） | T3（写） | `id=2` 锁队列上的变化 |
| --- | --- | --- | --- | --- |
| 1 | `BEGIN; SELECT content FROM t1 WHERE id=2 FOR SHARE;` → **立即返回** | | | T1：S（granted） |
| 2 | | `BEGIN; SELECT content FROM t1 WHERE id=2 FOR SHARE;` → **立即返回** | | T1：S、T2：S（S 与 S 兼容） |
| 3 | | | `BEGIN; UPDATE t1 SET content='z' WHERE id=2;` → **卡住** | 队尾追加 T3：X（waiting） |
| 4 | `COMMIT;` | | | T1 的 S 释放；T3 还要等 T2 |
| 5 | | `COMMIT;` | → **被叫醒，UPDATE 成功** | T2 的 S 释放 → 叫号：T3 的 X 授予 |

一句话：S 锁像阅览室的书，几个人能同时看；X 锁像「我要涂改」，得等所有看书的人把书还回来。这也是第 8 章「叫号」要处理的标准场景。

「加锁对象」的选择决定了并发性能。B+Tree 数据库几十年经历了从「锁整棵树」→「锁一个/多个 Page」→「Record 维度加锁」的演进，InnoDB 采用的是**对 B+Tree 上的 Record 加锁**（总结见原文引用的《B+树数据库加锁历史》）。

对 Record 全程加锁可以很自然地排除 Dirty Read 与 Non-Repeatable Read，但 RR 下的 Phantom 比较麻烦——需要保护「可能还不存在的记录」，即对**查询范围**加锁。传统做法是**谓词锁（Predicate Lock）**：直接对查询条件加锁，但查询条件千变万化、还要判定条件之间的互斥，代价很高。B+Tree 上记录之间天然有序，ARIES/KVL 提出 **Key Range Locking**（对 Key 加锁以保护其旁边的区间），之后的 KRL 又把「Key」与「Gap」拆成可分别加锁的对象。InnoDB 采用的就是后者，把「锁」拆成三种粒度——可以理解为：**锁这一行**、**锁这行左边的空位**、**两样一起锁**：

| 锁类型 | 常量 | 加锁范围 | 一句话 |
| --- | --- | --- | --- |
| **Record Lock** | `LOCK_REC_NOT_GAP` | 只锁记录本身 | 只占住这一行 |
| **Gap Lock** | `LOCK_GAP` | 当前记录之前、到前一条记录之间的**开区间** | 只拦住这行左边的空当，不让新人插队 |
| **Next Key Lock** | `LOCK_ORDINARY` | Record + Gap（左开右闭区间） | 人和他前面的空当一起占 |

```mermaid
flowchart LR
    INF["infimum"] ---|"gap"| R1["rec 1<br/>id=5"] ---|"gap"| R2["rec 2<br/>id=10"] ---|"gap"| R3["rec 3<br/>id=18"]

    subgraph LEG["三种锁类型分别锁住什么（以 id=10 为目标记录）"]
        direction TB
        A["Record Lock（LOCK_REC_NOT_GAP）<br/>只保护 rec 2 这一行本身"]
        B["Gap Lock（LOCK_GAP）<br/>只保护它左边的空当 (5, 10)"]
        C["Next Key Lock（LOCK_ORDINARY）<br/>记录 + 左侧空当一起锁 (5, 10]"]
    end

    classDef rec fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    classDef rl fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    classDef gl fill:#FFF8E1,stroke:#F9A825,stroke-width:1.5px,color:#795548
    classDef nl fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    class INF,R1,R2,R3 rec
    class A rl
    class B gl
    class C nl
    style LEG fill:#FAFAFA,stroke:#90A4AE,stroke-dasharray:4 3
```

生活化类比：把索引记录想成食堂窗口前排队的人。**Record Lock** = 只占住你前面这个人本身；**Gap Lock** = 只拦住这个人和前一个人之间的「空当」（不让新人插队）；**Next Key Lock** = 人和他前面的空当一起占。范围越大越安全，但也越容易和别人挤在一起。

**上手例子：同一张表上，三种锁分别挡住谁**

用第 0 章 `t1` 的 `idx_k1`：`(10,2) → (10,5) → (18,4) → (30,8)`，看 `(10,2)` 这条记录上的三种锁：

| 某事务持有的锁 | 怎么造出来（RR） | 会挡住哪些 INSERT |
| --- | --- | --- |
| `(10,2)` 上的 **Gap Lock** | `SELECT * FROM t1 WHERE k1 = 7 FOR UPDATE;`（等值查无命中 → 对第一条 `>=7` 的 `(10,2)` 加 Gap） | 只挡 `(10,2)` **左边空当**里的新行，如 `k1=8` 要等；插 `k1=15` 不受影响 |
| `(10,2)` 上的 **Next Key Lock** | `SELECT * FROM t1 WHERE k1 = 10 FOR UPDATE;`（等值命中时对 `(10,2)` 的加锁） | 挡「`(10,2)` 本身 + 左边空当」：插 `k1=8` 或 `(k1=10, id=1)` 都要等；插 `(k1=10, id=3)` 落在 `(10,2)` 右边，不在**这把锁**的地盘里（但可能被同一语句加在 `(10,5)` 上的锁挡住） |
| `(10,2)` 上的 **Record Lock** | `SELECT * FROM t2 WHERE k1 = 10 FOR SHARE;`（唯一索引等值命中**非删除**记录 → 只锁记录本身） | **不挡任何插入**（插 `k1=15` 照常成功）；只挡别人改/删 `(10,2)` 这条记录 |

相对于单 Record 锁，Next Key Lock 范围更大、可能带来更多锁冲突。学术界提出过多种优化思想，InnoDB 中都有类似实现：

- **Instant Locking**：插入时短暂加锁后很快释放（InnoDB 的 Insert Intention + Page Latch 实现，见 [4.4](#44-实际插入与-insert-intention)）；
- **Ghost Locking**：把删除转化为修改（Delete Mark，见 [3.6](#36-update-与-deleterow_upd-的额外加锁) 与 [10.2](#102-record-真正删除lock_update_delete)）；
- **Fence Key**：避免跨节点判断锁（InnoDB 在每页 Supremum 上维护 Gap Lock，见 [4.5](#45-隐式锁与-supremum-的-fence-key-优化)）。

### 2.3 Record Lock、Gap Lock 与 Next Key Lock

原文用 `lock_mode` 图示说明三种类型，对应到源码是 `lock_t::type_mode` 的低位编码（[lock0lock.h:959-1008](storage/innobase/include/lock0lock.h#L959-L1008)）：

```cpp
// [lock0lock.h:961-1000] 节选
constexpr uint32_t LOCK_MODE_MASK = 0xF;   // 低 4 位：锁模式（IS/IX/S/X/AI）
constexpr uint32_t LOCK_TABLE = 16;        // 表锁
constexpr uint32_t LOCK_REC = 32;          // 记录锁
constexpr uint32_t LOCK_TYPE_MASK = 0xF0UL;
constexpr uint32_t LOCK_WAIT = 256;        // 等待中（尚未授予）
constexpr uint32_t LOCK_ORDINARY = 0;      // Next Key Lock（无额外 flag）
constexpr uint32_t LOCK_GAP = 512;         // 仅锁记录之前的 gap
constexpr uint32_t LOCK_REC_NOT_GAP = 1024;// 仅锁记录本身，不锁 gap
constexpr uint32_t LOCK_INSERT_INTENTION = 2048; // 插入意向锁
constexpr uint32_t LOCK_PREDICATE = 8192;  // 谓词锁（spatial）
constexpr uint32_t LOCK_PRDT_PAGE = 16384; // 谓词页锁
```

> **白话翻译**：一堆位常量，就是前面说的「开关面板」：低 4 位存模式（`LOCK_MODE_MASK`）；`LOCK_REC`/`LOCK_TABLE` 区分行锁与表锁；`LOCK_WAIT` 是等待中标记；`LOCK_ORDINARY = 0` 表示默认是 Next Key 锁，额外置 `LOCK_GAP`（只锁空当）或 `LOCK_REC_NOT_GAP`（只锁记录）才会改变范围。

注意 `LOCK_ORDINARY == 0`：**Next Key Lock 是「什么都不加」的默认记录锁类型**，只在 `type_mode` 里额外置位 `LOCK_GAP` 或 `LOCK_REC_NOT_GAP` 才会改变范围（[lock0priv.h:119-128](storage/innobase/include/lock0priv.h#L119-L128) 的 `lock_mode_is_next_key_lock()` 即基于此）。

### 2.4 位标记：type_mode 的编码

把 `lock_t::type_mode` 想成一个 **32 位的开关面板**：低几位写「什么模式」，中间几位写「什么类型/范围」，还有一个「等待中」的指示灯。这个字段紧凑地编码了：

- **锁模式**（低 4 位，`mode()`，[lock0priv.h:225-227](storage/innobase/include/lock0priv.h#L225-L227)）；
- **锁类型**（`LOCK_TABLE` / `LOCK_REC`，`type()`，[lock0priv.h:222](storage/innobase/include/lock0priv.h#L222)）；
- **等待标志** `LOCK_WAIT`；
- **精确模式** `LOCK_GAP` / `LOCK_REC_NOT_GAP` / `LOCK_INSERT_INTENTION`；
- 谓词相关 bit。

`lock_t` 上有一组语义化方法：`is_waiting()`、`is_gap()`、`is_record_not_gap()`、`is_next_key_lock()`、`is_insert_intention()`、`includes_supremum()` 等（[lock0priv.h:187-219](storage/innobase/include/lock0priv.h#L187-L219)），后文的冲突判断与释放逻辑都围绕这些谓词展开。

> **注意**：在 supremum 伪记录上的锁**总是被视为 Gap 类型**，即使 `LOCK_GAP` bit 没置位（注释见 [lock0priv.h:371-376](storage/innobase/include/lock0priv.h#L371-L376)，代码在 `RecLock::init()` 里清掉 supremum 上的 `LOCK_GAP|LOCK_REC_NOT_GAP`，[lock0priv.h:820-828](storage/innobase/include/lock0priv.h#L820-L828)）。

> **白话小结**：事务前半场只加锁、不放锁，提交或回滚时一口气全放（2PL）。记录锁按「地盘大小」分三档——**只锁一行（Record）、只锁行前空当（Gap）、两者一起锁（Next Key）**；所有锁的「谁拿着、谁在等」都记在一张全局总账本（Lock Table，即 `lock_sys->rec_hash`）里。

---

## 3. Select、Update、Delete 加锁过程

**一句话理解**：Select（加锁读）、Update、Delete 走的是同一条路——**SQL 层顺着选定的索引一条条取记录，InnoDB 层一边取一边给扫到的记录加锁**；原则是「**该锁的锁到，能少锁就少锁**」。在展开之前先记住一个设计：InnoDB 的 **Delete 其实是 Update**（只打 Delete Mark，不急着真删），所以三者可以放在一起讲。

### 3.1 交互模式：index_read、general_fetch 与 row_search_mvcc

先看 **Delete 为什么可以当 Update**。InnoDB 删除记录时并不立刻把记录从页上抹掉，而是给它画一道「删除线」（**Delete Mark**，即修改记录上的一个标志位），真正的物理清理交给后台的 **Undo Purge** 慢慢做。这么做有两个好处：删除不用去锁右侧区间；回滚时也不怕原位置被别人占走。既然删除 = 改一个标志位的 Update，两者的加锁过程自然一致。

那 SQL 层是怎么一条条拿到记录的？解析、优化、选好索引后，InnoDB 以**游标迭代**的方式把符合条件的记录喂给 SQL 层：

1. **`ha_innobase::index_read()`**（[ha_innodb.cc:10469](storage/innobase/handler/ha_innodb.cc#L10469)）先定位满足 `WHERE` 条件的第一条记录——内部调用 `row_search_mvcc(buf, mode, m_prebuilt, match_mode, 0)`（[ha_innodb.cc:10595](storage/innobase/handler/ha_innodb.cc#L10595)）；
2. **`ha_innobase::general_fetch()`**（[ha_innodb.cc:10819](storage/innobase/handler/ha_innodb.cc#L10819)）接着一条条往下取——调用 `row_search_mvcc(buf, PAGE_CUR_UNSUPP, m_prebuilt, match_mode, direction)`（[ha_innodb.cc:10847](storage/innobase/handler/ha_innodb.cc#L10847)），直到遇到不满足条件的记录或索引结尾。

两个函数的 SQL 层与 InnoDB 层交互模式：

```mermaid
sequenceDiagram
    autonumber
    participant SQL as SQL 层（ha_innobase）
    participant RS as row_search_mvcc
    participant SEL as sel_set_rec_lock
    participant LK as lock_clust/sec_rec_read_check_and_lock

    SQL->>RS: index_read：定位第一条（direction=0）
    RS->>SEL: 对扫描到的记录加锁
    SEL->>LK: 主索引 / 二级索引分别调用
    LK-->>RS: DB_SUCCESS / DB_LOCK_WAIT
    RS-->>SQL: 返回第一行

    loop 后续每一行（general_fetch）
        SQL->>RS: general_fetch（ROW_SEL_NEXT / PREV）
        RS->>SEL: 沿 cursor 取下一条并加锁
        SEL->>LK: ...
        LK-->>RS: ...
        RS-->>SQL: 返回行 或 DB_RECORD_NOT_FOUND
    end

    Note over SQL,LK: 加锁读 / 写操作共用这条路径；普通 SELECT（快照读）不会走到 SEL / LK
```

`row_search_mvcc()`（[row0sel.cc:4437](storage/innobase/row/row0sel.cc#L4437)）是 InnoDB 最核心也最长的函数：MVCC、Adaptive Hash Index、Record Buffer 预读、semi-consistent read、ICP 全揉在里面。读它不必逐行啃——原文只关心其中**为修改或加锁读服务的加锁逻辑**，其余优化先当黑盒。

核心加锁入口是 **`sel_set_rec_lock()`**（[row0sel.cc:1144-1186](storage/innobase/row/row0sel.cc#L1144-L1186)），可以把它看作「分诊台」：根据索引是主索引还是二级索引，分别转给 `lock_clust_rec_read_check_and_lock()`（[lock0lock.cc:5405-5455](storage/innobase/lock/lock0lock.cc#L5405-L5455)）或 `lock_sec_rec_read_check_and_lock()`（[lock0lock.cc:5356-5403](storage/innobase/lock/lock0lock.cc#L5356-L5403)）：

```cpp
// [row0sel.cc:1164-1183] 节选
if (index->is_clustered()) {
  err = lock_clust_rec_read_check_and_lock(
      lock_duration_t::REGULAR, block, rec, index, offsets, sel_mode,
      static_cast<lock_mode>(mode), type, thr);
} else {
  ...
  err = lock_sec_rec_read_check_and_lock(
      lock_duration_t::REGULAR, block, rec, index, offsets, sel_mode,
      static_cast<lock_mode>(mode), type, thr);
}
```

> **白话翻译**：分诊台：主索引记录调 `lock_clust_rec_read_check_and_lock()`，二级索引调 `lock_sec_rec_read_check_and_lock()`；两者参数一模一样——`mode`（S/X）、`type`（ORDINARY/GAP/REC_NOT_GAP）以及 `lock_duration_t::REGULAR`。

这两个函数在真正调用 `lock_rec_lock()` 之前，都会先尝试把记录上可能存在的**隐式锁**转成显式锁——`lock_rec_convert_impl_to_expl()`（[lock0lock.cc:5425-5427](storage/innobase/lock/lock0lock.cc#L5425-L5427)、[lock0lock.cc:5376-5378](storage/innobase/lock/lock0lock.cc#L5376-L5378)，原理见第 9 章）。

### 3.2 row_search_mvcc 的加锁主干

把 `row_search_mvcc()` 当作一本「流水账」来读：下面按执行顺序把与锁相关的步骤串起来（省略 AHI / 预读 / 事务锁表上限检查等细节）。

**（0）入口准备（[row0sel.cc:4469-4801](storage/innobase/row/row0sel.cc#L4469-L4801)）——先定两个开关**

- `bool set_also_gap_locks = true;`（[row0sel.cc:4469](storage/innobase/row/row0sel.cc#L4469)）——要不要顺手把 gap（空当）也锁上；
- 命中「唯一键等值查」时置 `unique_search = true`（[row0sel.cc:4625-4645](storage/innobase/row/row0sel.cc#L4625-L4645)）：条件是 `match_mode == ROW_SEL_EXACT`、索引是 unique、搜索元组字段数等于 `n_unique`、且（主键或二级索引无 NULL）；
- 若事务在低隔离级别（`trx->skip_gap_locks()`）且是普通加锁 SELECT，就把 gap 开关关掉（`set_also_gap_locks = false`，[row0sel.cc:4791-4801](storage/innobase/row/row0sel.cc#L4791-L4801)）：

```cpp
// [row0sel.cc:4791-4801] 节选
if (prebuilt->table->skip_gap_locks() ||
    (trx->skip_gap_locks() && prebuilt->select_lock_type != LOCK_NONE &&
     trx->mysql_thd != nullptr && thd_is_query_block(trx->mysql_thd))) {
  /* 普通加锁 SELECT 且隔离级别较低：不锁 gap；DD 表靠 MDL 串行化 */
  set_also_gap_locks = false;
}
```

> **白话翻译**：加锁前先决定「要不要锁 gap」：DD 表不锁（靠 MDL），或者事务隔离级别低（`trx->skip_gap_locks()`）且是普通加锁 SELECT，就把 `set_also_gap_locks` 关掉。

**（1）语句开始（[row0sel.cc:4839-4860](storage/innobase/row/row0sel.cc#L4839-L4860)）——看要读还是要锁**：普通 SELECT 拍一张 ReadView；加锁读/写先给整张表挂个意向牌（`IS`/`IX`）。

**（2）打开或恢复 cursor，必要时先补一把 Gap（[row0sel.cc:4895-4947](storage/innobase/row/row0sel.cc#L4895-L4947)）**：例如逆序扫描 `ORDER BY ... DESC`（`!moves_up`）时，先给当前记录的下一条记录加 `LOCK_GAP`，堵住「后面可能插进来的行」：

```cpp
// [row0sel.cc:4922-4933] 节选
if (!moves_up && !page_rec_is_supremum(rec) && set_also_gap_locks &&
    !trx->skip_gap_locks() && prebuilt->select_lock_type != LOCK_NONE &&
    !dict_index_is_spatial(index)) {
  /* Try to place a gap lock on the next index record to prevent phantoms */
  const rec_t *next_rec = page_rec_get_next_const(rec);
  ...
  err = sel_set_rec_lock(pcur, next_rec, index, offsets,
                         prebuilt->select_mode, prebuilt->select_lock_type,
                         LOCK_GAP, thr, &mtr);
}
```

> **白话翻译**：倒序扫描（`ORDER BY ... DESC`）时的小保险：给当前记录的下一条记录先加一把 `LOCK_GAP`，堵住「后面可能插进来的行」，防幻读。

**（3）记录循环（PHASE 4，[row0sel.cc:4967 起](storage/innobase/row/row0sel.cc#L4967)）**

- 扫描到** supremum **时：如果设置了 `set_also_gap_locks`，会先对 supremum 加锁（`LOCK_ORDINARY`，在 supremum 上等价于 Gap Lock），然后跳过 supremum 本身（[row0sel.cc:5039-5067](storage/innobase/row/row0sel.cc#L5039-L5067)）：

```cpp
// [row0sel.cc:5039-5048] 节选
if (set_also_gap_locks && !trx->skip_gap_locks() &&
    prebuilt->select_lock_type != LOCK_NONE &&
    !dict_index_is_spatial(index)) {
  /* Try to place a lock on the index record */
  ...
  err = sel_set_rec_lock(pcur, rec, index, offsets, prebuilt->select_mode,
                         prebuilt->select_lock_type, LOCK_ORDINARY, thr, &mtr);
}
```

> **白话翻译**：扫到页尾的 supremum（哨兵记录）时：只要还要锁 gap，就顺手给 supremum 加锁（在 supremum 上 Next Key 等价于 Gap）。

- 比较记录与搜索元组：**不满足等值条件/范围终点**时，如果是 `ROW_SEL_EXACT`（或 `ROW_SEL_EXACT_PREFIX`）且仍需要 `set_also_gap_locks`，会对**第一条不满足条件的记录**加 `LOCK_GAP`（而不是 Next Key Lock），然后返回 `DB_RECORD_NOT_FOUND`（[row0sel.cc:5155-5226](storage/innobase/row/row0sel.cc#L5155-L5226)）：

```cpp
// [row0sel.cc:5161-5166] 节选：ROW_SEL_EXACT 命中但不相等
if (0 != cmp_dtuple_rec(search_tuple, rec, index, offsets)) {
  if (set_also_gap_locks && !trx->skip_gap_locks() &&
      prebuilt->select_lock_type != LOCK_NONE &&
      !dict_index_is_spatial(index)) {
    err = sel_set_rec_lock(pcur, rec, index, offsets, prebuilt->select_mode,
                           prebuilt->select_lock_type, LOCK_GAP, thr, &mtr);
  }
  ...
  err = DB_RECORD_NOT_FOUND;
```

> **白话翻译**：等值查询（`ROW_SEL_EXACT`）扫到第一条**不相等**的记录时：不再加 Next Key，只加一把 `LOCK_GAP` 封住边界，然后返回 `DB_RECORD_NOT_FOUND`——这就是「优化②」。

- 对扫描到的用户记录，若 `select_lock_type != LOCK_NONE`，先调用 `row_compare_row_to_range()` 计算记录与扫描范围的关系，再决定锁类型（[row0sel.cc:5232-5260](storage/innobase/row/row0sel.cc#L5232-L5260)）：

```cpp
// [row0sel.cc:5232-5251] 节选
if (prebuilt->select_lock_type != LOCK_NONE) {
  auto row_to_range_relation = row_compare_row_to_range(
      set_also_gap_locks, trx, unique_search, index, clust_index, rec, comp,
      mode, direction, search_tuple, offsets, moves_up, prebuilt);

  ulint lock_type;
  if (row_to_range_relation.row_can_be_in_range) {
    if (row_to_range_relation.gap_can_intersect_range) {
      lock_type = LOCK_ORDINARY;
    } else {
      lock_type = LOCK_REC_NOT_GAP;
    }
  } else {
    if (row_to_range_relation.gap_can_intersect_range) {
      lock_type = LOCK_GAP;
    } else {
      err = DB_RECORD_NOT_FOUND;
      goto normal_return;
    }
  }
  ...
  err = sel_set_rec_lock(pcur, rec, index, offsets,
                         use_semi_consistent ? SELECT_SKIP_LOCKED : prebuilt->select_mode,
                         prebuilt->select_lock_type, lock_type, thr, &mtr);
```

> **白话翻译**：给扫描到的用户记录选锁类型的「四象限」：`row_can_be_in_range`（行可能在范围内）× `gap_can_intersect_range`（gap 可能与范围相交）→ 行和 gap 都要：Next Key；只锁行：Record；只锁 gap：Gap；都没有：干脆不锁、直接返回没找到。

其中 `row_compare_row_to_range()`（[row0sel.cc:4290-4394](storage/innobase/row/row0sel.cc#L4290-L4394)）是 trunk 从 `row_search_mvcc()` 抽出的一段**范围判断**：默认认为「记录可能在范围内、gap 可能与范围相交」；仅当 `unique_search` 且记录**未打 Delete Mark** 时，直接判定 `gap_can_intersect_range = false`（于是只会加 `LOCK_REC_NOT_GAP`）——这正是原文「第 3 种优化」的源码落点：

```cpp
// [row0sel.cc:4326-4335] 节选
if (!set_also_gap_locks || trx->skip_gap_locks() ||
    (unique_search && !rec_get_deleted_flag(rec, comp)) ||
    dict_index_is_spatial(index) ||
    (index == clust_index && mode == PAGE_CUR_GE && direction == 0 &&
     dtuple_get_n_fields_cmp(search_tuple) == dict_index_get_n_unique(index) &&
     0 == cmp_dtuple_rec(search_tuple, rec, index, offsets))) {
  row_to_range_relation.gap_can_intersect_range = false;
  return (row_to_range_relation);
}
```

> **白话翻译**：`row_compare_row_to_range()` 的快捷分支：不锁 gap、或者「唯一等值查 + 记录没打删除线」、或者主键等值首行，直接判定「gap 不用锁」（`gap_can_intersect_range = false`）——于是后面只会加 `REC_NOT_GAP`，这就是「优化③」。

**（4）回表（二级索引 → 主索引）**：对于修改操作或者非覆盖索引的查询，二级索引拿不到完整行，InnoDB 要回主索引再取一次。`row_search_mvcc()` 调用 `Row_sel_get_clust_rec_for_mysql::operator()`（[row0sel.cc:3147](storage/innobase/row/row0sel.cc#L3147)，调用点 [row0sel.cc:5480](storage/innobase/row/row0sel.cc#L5480)）；回表是按主键精确定位的，所以只加一把 `LOCK_REC_NOT_GAP`（[row0sel.cc:3286-3294](storage/innobase/row/row0sel.cc#L3286-L3294)）：

```cpp
// [row0sel.cc:3286-3294] 节选
if (prebuilt->select_lock_type != LOCK_NONE) {
  /* 用唯一条件回表主索引，故只加 LOCK_REC_NOT_GAP */
  err = lock_clust_rec_read_check_and_lock(
      lock_duration_t::REGULAR, prebuilt->clust_pcur->get_block(), clust_rec,
      clust_index, *offsets, prebuilt->select_mode,
      static_cast<lock_mode>(prebuilt->select_lock_type), LOCK_REC_NOT_GAP, thr);
}
```

> **白话翻译**：回表时给主索引记录加锁：因为已经是用唯一条件精确定位，所以直接传 `LOCK_REC_NOT_GAP`，只锁这一行、不锁它左边的空当。

**（5）给「白扫到」的记录当场放锁**：低隔离级别下，扫到 Delete Mark 的记录（[row0sel.cc:5412-5421](storage/innobase/row/row0sel.cc#L5412-L5421)）或 ICP 判断不匹配的记录（[row0sel.cc:5446-5453](storage/innobase/row/row0sel.cc#L5446-L5453)）时，既然它不会返回给用户，就立刻调用 `prebuilt->try_unlock(true)` 把刚加的锁还掉，再取下一条。

### 3.3 加锁规则总括

上面一长串分支，原文浓缩成一句话：

> **对所有扫描到的记录(2)加合适的锁(1)，并尽量缩小加锁范围(3)**

拆开看就是三个问题：**加什么锁？加给谁？能不能少加？** 下面逐条解释。

**（1）合适的锁**

- **Lock Mode**：写操作加写锁 `LOCK_X`，加锁读加读锁 `LOCK_S`（由 `prebuilt->select_lock_type` 传入）；
- **Lock Type**：
  - Read Committed 及以下（`set_also_gap_locks == false`）：只对记录加 `LOCK_REC_NOT_GAP`（Record Lock）——只要从 `trx->skip_gap_locks()` 分支走，`row_compare_row_to_range()` 第一行就返回 `gap_can_intersect_range = false`；
  - Repeatable Read 及以上：对当前记录及其之前的区间加 `LOCK_ORDINARY`（Next Key Lock）；等值查询的边界、唯一索引的非 Delete Mark 记录会按下面第（3）点缩小。

**（2）所有扫描到的记录**

一次 SQL 扫描到的记录取决于表上的索引与执行计划：命中索引会从二级索引 B+Tree 入手；没有合适二级索引或优化器没选到最优索引时，可能走主索引全表扫描——此时会**对全表记录加锁**。

需要加锁的记录**不止用户可见的记录，还包括 Delete Mark 的记录**：它们对用户不可见，但仍存在于 B+Tree 上，可以作为加锁对象。Delete Mark 记录的主要来源有两个：

1. 前述 **Ghost Record** 设计：被删除记录在事务提交并被后台 Purge 清除前一直以 Delete Mark 状态存在；
2. **二级索引的实现方式**：对二级索引的修改（除 Delete Mark 本身）都会转化为「一次删除 + 一次新记录插入」，删除同样会遗留 Delete Mark 记录（所以同一索引 Key 可能存在多条 Delete Mark 记录，主键值不同）。

**（3）尽量缩小加锁范围**

按上述方式加锁并持有到事务结束，足以排除对应隔离级别下的 Non-Repeatable / Phantom。在一些**确定性场景**下，存在缩小加锁范围来降低冲突、提升并发的空间。InnoDB 的优化分两类：**减少加锁对象**（`LOCK_ORDINARY` → `LOCK_REC_NOT_GAP` 或 `LOCK_GAP`），以及**缩短持有时间**（提前放锁）。原文列了三种：

1. **RC 及以下对不满足条件记录提前放锁**：包括 Delete Mark 记录（InnoDB 层）以及 MySQL 返回后由 Server 判断不符合 `WHERE` 条件的记录（SQL 层 `unlock_row`）。这类记录对本次访问不可见，可以看作底层实现带来的多余加锁，因此虽然看似违反 2PL 但不会造成错误后果。但由于**先加锁再释放**，窗口虽小仍可能存在锁等待甚至死锁——这也是极端情况下 RC 下访问不同 Key 的事务也可能死锁的原因（MySQL 文档有说明）。
2. **RR 及以上对等值查询，遍历到第一条不满足条件的记录时加 `LOCK_GAP`** 而不是 `LOCK_ORDINARY`（源码落点 [row0sel.cc:5162-5166](storage/innobase/row/row0sel.cc#L5162-L5166)、[row0sel.cc:5196-5200](storage/innobase/row/row0sel.cc#L5196-L5200)）。
3. **RR 及以上对等值查询，唯一索引上的非 Delete Mark 记录加 `LOCK_REC_NOT_GAP`** 而不是 `LOCK_ORDINARY`。原因：唯一索引上满足等值查询的记录最多一条，只要锁住这条记录本身，就不存在后续「同样满足条件」的记录被插入的问题（等价于记录存在性已锁定）。但 **Delete Mark 记录不适用**：唯一二级索引上可以存在多条同 Key、不同主键、标记删除的记录（源码落点 [row0sel.cc:4326-4335](storage/innobase/row/row0sel.cc#L4326-L4335) 的 `unique_search && !rec_get_deleted_flag(rec, comp)`）。

### 3.4 缩小加锁范围的三种优化

三个优化说白了就两招：**少锁一点**（把 Next Key 缩成 Record 或 Gap）和**早点放手**（不匹配就当场解锁）。下面把三个优化的**源码条件**汇总成一张速查表：

| 优化 | 生效隔离级别 | 源码位置 | 判定条件 | 结果 |
| --- | --- | --- | --- | --- |
| ① 不匹配/Delete Mark 记录提前放锁 | RC / RU | [row0sel.cc:5412-5421](storage/innobase/row/row0sel.cc#L5412-L5421)、[row0sel.cc:5446-5453](storage/innobase/row/row0sel.cc#L5446-L5453)；`row_prebuilt_t::try_unlock()` [row0mysql.cc:2484-2560](storage/innobase/row/row0mysql.cc#L2484-L2560) → `lock_rec_unlock()` [lock0lock.cc:3814-3872](storage/innobase/lock/lock0lock.cc#L3814-L3872) | `rec_get_deleted_flag()` 或 ICP 不匹配，且 `trx->releases_non_matching_rows()`（即 `skip_gap_locks()`） | 清 bitmap 对应位，**不析构** lock_t |
| ② 等值查询第一条不满足条件的记录只加 Gap | RR / Serializable | [row0sel.cc:5162-5166](storage/innobase/row/row0sel.cc#L5162-L5166)、[row0sel.cc:5196-5200](storage/innobase/row/row0sel.cc#L5196-L5200) | `match_mode == ROW_SEL_EXACT(_PREFIX)` 且比较不等，且 `set_also_gap_locks` | `LOCK_GAP` |
| ③ 唯一索引等值查询非 Delete Mark 记录只加 Record Lock | RR / Serializable | [row0sel.cc:4326-4335](storage/innobase/row/row0sel.cc#L4326-L4335) → `lock_type = LOCK_REC_NOT_GAP` [row0sel.cc:5242](storage/innobase/row/row0sel.cc#L5242) | `unique_search && !rec_get_deleted_flag(rec, comp)` | `LOCK_REC_NOT_GAP` |

关于优化 ①，trunk 的实现细节值得注意（原文基于 8.0 提到的是 InnoDB 层的 `row_unlock_for_mysql`，**本仓库已无该符号**，被 `row_prebuilt_t::try_unlock()` 取代）：

```cpp
// [row0mysql.cc:2484-2560] 节选：try_unlock 核心
void row_prebuilt_t::try_unlock(bool has_latches_on_recs) {
  ...
  if (0 < new_rec_locks_count()) {
    ...
    /* 确认本事务没有修改该记录（主键上记录的 trx_id 不是自己） */
    ...
    if (new_rec_lock[row_prebuilt_t::LOCK_PCUR]) {
      lock_rec_unlock(trx, pcur->get_block(), pcur->get_rec(),
                      static_cast<enum lock_mode>(select_lock_type));
    }
    if (new_rec_lock[row_prebuilt_t::LOCK_CLUST_PCUR]) {
      lock_rec_unlock(trx, clust_pcur->get_block(), clust_pcur->get_rec(),
                      static_cast<enum lock_mode>(select_lock_type));
    }
  }
}
```

> **白话翻译**：`try_unlock` 的骨架：只对本语句**新建**的锁动手；先确认本事务没改过该记录（主键记录的事务号不是自己），然后对二级索引游标 `pcur` 和主索引游标 `clust_pcur` 各调一次 `lock_rec_unlock()`——把刚加的锁位清掉。

`lock_rec_unlock()`（[lock0lock.cc:3814-3872](storage/innobase/lock/lock0lock.cc#L3814-L3872)）只做「清除 bitmap 中 heap_no 对应位 + 尝试授予后续等待者」（`lock_rec_release()` → `lock_rec_grant_by_heap_no()`，见 [8.3](#83-rc-下提前放锁try_unlock-与-lock_rec_unlock)），**保留 `lock_t` 对象**在事务的 `trx_locks` 与 `rec_hash` 中不析构——当前事务生命周期尚未结束，后续 Fast 路径仍可复用该对象重新置位。

另外，trunk 增加了 `lock_duration_t` 概念（[lock0lock.h:511-520](storage/innobase/include/lock0lock.h#L511-L520)），区分「REGULAR」与「AT_LEAST_STATEMENT」；后者配合 `trx->lock.inherit_all`，保证唯一性检查时加的锁（哪怕在 RC 下）在记录被 Purge 时仍继承为 Gap Lock 直到语句结束（详见 [4.6](#46-为什么-rc-下二级索引唯一检查仍要-next-key-lock) 与 [10.2](#102-record-真正删除lock_update_delete)）。

### 3.5 示例：RR 等值加锁读

用两张小表来演练一下上面的规则（对应原文的 `lock_select_example` 图）。t1 和 t2 结构相同（主键 `id`、整型 `k1`、`content`），区别只在 k1 上的二级索引：

- **t1**：非唯一二级索引 `idx_k1`；
- **t2**：唯一二级索引 `un_k1`。

在 **Repeatable Read** 隔离级别下，对两张表通过 `k1` 做等值加锁读（`SELECT ... WHERE k1 = 10 FOR UPDATE`）。按前面规则，预期加锁如下（`(k1, pk)` 为索引记录；`DATA_LOCKS` 风格）：

**t1（非唯一二级索引 `idx_k1`，假设匹配 (10,2)、下一条为 (18,4)）**

| 记录 | 索引 | 锁类型 | 锁范围 |
| --- | --- | --- | --- |
| `(10, 2)` | `idx_k1` | `LOCK_X \| LOCK_ORDINARY`（Next Key Lock） | `(-∞, 10]` 中该记录对应的 `(prev, (10,2)]` |
| 主索引 `id=2` | `PRIMARY` | `LOCK_X \| LOCK_REC_NOT_GAP`（Record Lock） | 仅记录 |
| `(10, 5)`（若存在） | `idx_k1` | Next Key Lock | 到 `(10, 5]` 的区间 |
| 主索引对应行 | `PRIMARY` | Record Lock | 仅记录 |
| `(18, 4)`（第一条不满足等值条件的记录） | `idx_k1` | `LOCK_X \| LOCK_GAP`（Gap Lock，优化②） | `(10, 5)` 到 `(18, 4)` 之间的 gap |

**t2（唯一二级索引 `un_k1`）**

| 记录 | 索引 | 锁类型 | 锁范围 |
| --- | --- | --- | --- |
| 匹配的 `(10, x)`（非 Delete Mark） | `un_k1` | `LOCK_X \| LOCK_REC_NOT_GAP`（Record Lock，优化③） | 仅记录 |
| 主索引对应行 | `PRIMARY` | `LOCK_X \| LOCK_REC_NOT_GAP` | 仅记录 |

```mermaid
flowchart LR
    subgraph T1["t1：PRIMARY + idx_k1（非唯一二级索引）"]
        A1["idx (10,2)"] -->|"Next-Key X（ORDINARY）"| A2["主索引 id=2<br/>Record X"]
        A3["idx (10,5)"] -->|"Next-Key X"| A4["主索引 id=5<br/>Record X"]
        A5["idx (18,4)<br/>第一条不相等"] -->|"Gap X（优化②）"| A6["不加主索引"]
    end
    subgraph T2["t2：PRIMARY + un_k1（唯一二级索引）"]
        B1["un_k1 (10,x) 非删除线"] -->|"Record X（REC_NOT_GAP，优化③）"| B2["主索引对应行<br/>Record X"]
    end

    classDef idx fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    classDef pk fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    classDef none fill:#ECEFF1,stroke:#90A4AE,stroke-dasharray:4 3,color:#546E7A
    class A1,A3,A5,B1 idx
    class A2,A4,B2 pk
    class A6 none
    style T1 fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
    style T2 fill:#F6FBF6,stroke:#A5D6A7,stroke-dasharray:4 3
```

这个加锁结果也可以从 `performance_schema.data_locks` 中观察到（原文的截图对应两张表的 `INDEX_NAME` / `LOCK_TYPE` / `LOCK_MODE` 列）。注意：在 trunk 中，两张表若加 `LOCK IN SHARE MODE`（`LOCK_S`），锁模式相应变为 `S`，类型不变。

**动手实验：亲眼看锁（RR）**

```sql
-- 连接 1（默认 RR）：
BEGIN;
SELECT * FROM t1 WHERE k1 = 10 FOR UPDATE;   -- 先别提交
-- 连接 2：查当前锁情况（MySQL 8.0+）
SELECT ENGINE_TRANSACTION_ID, OBJECT_NAME, INDEX_NAME, LOCK_TYPE, LOCK_MODE, LOCK_DATA
  FROM performance_schema.data_locks
 WHERE OBJECT_NAME IN ('t1','t2') ORDER BY INDEX_NAME, LOCK_DATA;
```

预期的行级锁（`LOCK_TYPE=RECORD`，节选；另有一行 `LOCK_TYPE=TABLE, LOCK_MODE=IX` 的表级意向锁）：

| INDEX_NAME | LOCK_MODE | LOCK_DATA | 对应本文的哪种锁 |
| --- | --- | --- | --- |
| `idx_k1` | `X` | `10, 2` | Next Key Lock（`LOCK_ORDINARY`，不带后缀） |
| `idx_k1` | `X` | `10, 5` | Next Key Lock |
| `idx_k1` | `X, GAP` | `18, 4` | Gap Lock（第一条不相等的记录，优化②） |
| `PRIMARY` | `X, REC_NOT_GAP` | `2` | 回表给主键加 Record Lock |
| `PRIMARY` | `X, REC_NOT_GAP` | `5` | 回表给主键加 Record Lock |

**对照实验：同一条语句，换成 RC 跑**

```sql
SET SESSION transaction_isolation = 'READ-COMMITTED';
BEGIN;
SELECT * FROM t1 WHERE k1 = 10 FOR UPDATE;
```

| 对比项 | RR（默认） | RC |
| --- | --- | --- |
| `idx_k1` 上 `(10,2)`、`(10,5)` | Next Key Lock | **只有 `X, REC_NOT_GAP`（Record Lock）** |
| `idx_k1` 上 `(18,4)` | `X, GAP` | **不加锁** |
| 主键 `id=2`、`id=5` | Record Lock | Record Lock（相同） |
| 别的事务插入 `k1=12` | 被 `(18,4)` 上的 Gap 挡住 | 可以插 |
| 原因 | `set_also_gap_locks == true` | `trx->skip_gap_locks()` 为真，不收 gap |

> 再试一条：`SELECT * FROM t1 WHERE k1 = 7 FOR UPDATE;`（等值查无命中）。**RR** 下会对第一条 `>=7` 的记录 `(10,2)` 加一把 `X, GAP`；**RC** 下什么行锁都不会留下。

### 3.6 Update 与 Delete：row_upd 的额外加锁

对 `UPDATE`、`DELETE` 来说，加锁更像「两步走」：

1. **按 WHERE 找行时**（`row_search_mvcc()`，`select_lock_type = LOCK_X`）：已经在主索引/二级索引上把候选行和区间锁好了；
2. **真正动手改时**（`row_upd_*` / `btr_cur_*`）：如果还要动别的索引记录（比如更新了二级索引列），就再补几把锁。

典型的例子：经过主索引查找后，需要 Update 一个二级索引列，那么最终会对要修改的二级索引记录也补锁。调用链为：

```
row_upd_step()                       [row0upd.cc:3242]
  └─ row_upd()                       [row0upd.cc:3150]
       ├─ row_upd_clust_step()       [row0upd.cc:2988]
       │    └─ lock_clust_rec_modify_check_and_lock()   [row0upd.cc:3062]
       │         └─ lock_rec_convert_impl_to_expl() → lock_rec_lock(X|REC_NOT_GAP)
       └─ row_upd_sec_step()         [row0upd.cc:2443]
            └─ row_upd_sec_index_entry() → btr_cur_del_mark_set_sec_rec / btr_cur_optimistic_update ...
                 └─ lock_sec_rec_modify_check_and_lock()  [btr0cur.cc:3103 / 4433]
                      └─ lock_rec_lock(impl=true, X|REC_NOT_GAP)  [lock0lock.cc:5298-5354]
```

其中 `row_upd_clust_step()` 只在 `!node->has_clust_rec_x_lock` 时才补锁（[row0upd.cc:3061-3068](storage/innobase/row/row0upd.cc#L3061-L3068)），因为通常 `row_search_mvcc()` 已经对聚簇记录加了 X 锁；而二级索引上的旧记录删除标记 / 新记录插入，会走 `lock_sec_rec_modify_check_and_lock()`（[btr0cur.cc:4433](storage/innobase/btr/btr0cur.cc#L4433) 在 `btr_cur_del_mark_set_sec_rec()` 中调用）。

`lock_sec_rec_modify_check_and_lock()` 的关键点（[lock0lock.cc:5298-5354](storage/innobase/lock/lock0lock.cc#L5298-L5354)）：

```cpp
// [lock0lock.cc:5326-5339] 节选
/* 因为这里发生前已经修改了主索引记录，不可能有其他活跃事务在
   该二级索引记录上持有隐式锁，无需 lock_rec_convert_impl_to_expl */
{
  locksys::Shard_latch_guard guard{UT_LOCATION_HERE, block->get_page_id()};
  ut_ad(lock_table_has(thr_get_trx(thr), index->table, LOCK_IX));
  err = lock_rec_lock(true, SELECT_ORDINARY, LOCK_X | LOCK_REC_NOT_GAP, block,
                      heap_no, index, thr);
  ...
}
```

> **白话翻译**：二级索引修改的加锁：这里 `impl = true`，意思是「无冲突就不建显式锁（靠隐式锁）」；`LOCK_X | LOCK_REC_NOT_GAP` 说明只锁这条二级索引记录本身。注释解释了为什么不用先做隐式锁转换——主键已经改过，不可能还有别人的隐式锁。

注意这里有 `impl = true`：如果记录上**没有冲突**，**不会真正创建显式锁**（「隐式锁」思想：修改/插入方靠记录上的 `DB_TRX_ID` 隐式持锁），只有需要等待时才创建显式锁；若没有显式锁对象且无冲突，调用返回 `DB_SUCCESS`，后续 `page_update_max_trx_id()` 更新二级索引页的 `PAGE_MAX_TRX_ID`（[lock0lock.cc:5343-5351](storage/innobase/lock/lock0lock.cc#L5343-L5351)），供隐式锁判断使用。

至于 `DELETE`：`row_upd_clust_step()` 走 `row_upd_del_mark_clust_rec()`，即只修改 Delete Mark；二级索引上则通过 `row_upd_sec_step()` / `btr_cur_del_mark_set_sec_rec()` 调用 `lock_sec_rec_modify_check_and_lock()`。因此 **Delete 与 Update 的加锁路径一致**。

**例子：`DELETE FROM t1 WHERE k1 = 10;`（RR）到底做了什么**

1. **找行 + 加锁**：和上面 `SELECT ... WHERE k1 = 10 FOR UPDATE` 完全一样——`idx_k1` 上 `(10,2)`、`(10,5)` 加 Next Key（X）锁，`(18,4)` 加 Gap（X）锁，主键 `id=2`、`id=5` 加 Record（X）锁；
2. **画删除线**：`row_upd` 把主键记录 `id=2`、`id=5` 以及 `idx_k1` 上 `(10,2)`、`(10,5)` 打上 **Delete Mark**，**并不会立刻把记录从页上抹掉**；
3. **真正的清理**：留给后台 Undo Purge。之后 Purge 物理删除这些带删除线的记录时，锁要「过继」给后继记录（第 [10.2](#102-record-真正删除lock_update_delete) 节）。

这也是为什么 `DELETE` 看起来比 `INSERT`「重」：它沿用 Update 的一整套锁，只是改的是删除线标志位。

### 3.7 与原文对齐：trunk 的新变化

| 原文（8.0）说法 | trunk 源码现状 | 位置 |
| --- | --- | --- |
| RC 下不满足条件记录由 `row_unlock_for_mysql` 提前放锁 | 该符号已不存在；由 `row_prebuilt_t::try_unlock()` 承担，内部调用 `lock_rec_unlock()` | [row0mysql.cc:2484-2560](storage/innobase/row/row0mysql.cc#L2484-L2560)、[lock0lock.cc:3814](storage/innobase/lock/lock0lock.cc#L3814) |
| 锁类型由 `row_search_mvcc` 内的若干 `if` 决定 | 抽出 `row_compare_row_to_range()` 统一计算记录与范围的关系；新增「记录在范围外且 gap 不相交 → 直接 `DB_RECORD_NOT_FOUND` 不加锁」路径 | [row0sel.cc:4290-4394](storage/innobase/row/row0sel.cc#L4290-L4394) |
| 锁参数只有 mode/type | 新增 `lock_duration_t`（REGULAR / AT_LEAST_STATEMENT）与 `trx->lock.inherit_all`，用于让约束检查锁在语句内不被 Purge 丢掉 | [lock0lock.h:511-520](storage/innobase/include/lock0lock.h#L511-L520)、[lock0lock.cc:2421-2423](storage/innobase/lock/lock0lock.cc#L2421-L2423) |
| 单全局 mutex 保护锁系统 | 分片 Latch（512 shards + global rw latch），详见 [5.6](#56-trunk-的并发保护分片-latch) | [lock0latches.h:50-104](storage/innobase/include/lock0latches.h#L50-L104) |

> **白话小结**：SELECT（加锁读）、UPDATE、DELETE 走的是同一条路——**顺着索引扫，扫到哪条锁哪条**。RR 锁得宽（Next Key + Gap，连空当一起封），RC 锁得窄（只锁记录）；等值查询的边界、唯一键的非删除记录、不匹配/带删除线的行，InnoDB 又会尽量「少锁一点、早点放掉」。记住第 3.5 节的锁清单，第 6 章的冲突判断就是围着它转。

---

## 4. Insert 加锁过程

**一句话理解**：Insert 不用 `WHERE` 找行，它的麻烦在两件事上——**别撞上重复键**（唯一性检查），**别插进别人锁住的空当**（间隙判断）。它直接定位目标记录在 B+Tree 上的插入位置，插入前先用 Lock 判断避免 Non-Repeatable / Phantom；再叠加**索引唯一性**的要求，过程就比前三者复杂一点。

涉及唯一性要求的索引包括：

- 主索引（Primary Index，聚簇索引）；
- 唯一二级索引（Unique Index）。

遇到唯一性冲突（Duplicate Key）时有三种语义，可以类比为「撞衫」后的三种反应——**直接拒绝 / 照着对方改 / 把对方换掉**：

| SQL 写法 | 冲突时的行为 | trunk 中如何判定 |
| --- | --- | --- |
| 普通 `INSERT` | 直接报错返回 | `row_allow_duplicates(thr)` 为 false |
| `INSERT ... ON DUPLICATE KEY UPDATE` | 转为一次 Update | `row_prebuilt_t::on_duplicate_key_update`（[row0mysql.h:850](storage/innobase/include/row0mysql.h#L850)） |
| `REPLACE` | 转为一次 Delete + Insert | `row_prebuilt_t::replace`（同上） |

```cpp
// [row0mysql.h:850] 节选
bool allow_duplicates() { return (replace || on_duplicate_key_update); }
```

> **白话翻译**：`allow_duplicates()` 一行：REPLACE 或 ON DUPLICATE KEY UPDATE 时返回 true——唯一性检查据此决定用 X 锁（后面要写）还是 S 锁（只是查重）。

> 与原文差异：原文基于 8.0 描述的是 MySQL 把操作类型记录在 `trx->duplicates` 中（`TRX_DUP_IGNORE` / `TRX_DUP_REPLACE`）。本仓库的 `trx_t` 已没有该字段，等价信息改由 `row_prebuilt_t` 的两个布尔标志表达（`row_ins.cc` 中通过 `row_allow_duplicates(thr)` 读取，[row0ins.cc:1913-1915](storage/innobase/row/row0ins.cc#L1913-L1915)）。

### 4.1 调用链与三种重复键语义

Insert 的代码主干在 `row0ins.cc`，先看一张地图再钻细节：

```mermaid
flowchart TD
    A(["row_insert_for_mysql_using_ins_graph()<br/>row0mysql.cc:1502"]) --> B["row_ins_step()<br/>row0ins.cc:3646"]
    B --> C["row_ins()<br/>row0ins.cc:3578：按 entry_list 逐个索引插入"]
    C --> D["row_ins_index_entry_step()<br/>row0ins.cc:3472"]
    D -->|"主索引 clustered"| E["row_ins_clust_index_entry_low()<br/>row0ins.cc:2398"]
    D -->|"二级索引（含唯一/非唯一）"| F["row_ins_sec_index_entry_low()<br/>row0ins.cc:2826"]
    E --> G["唯一性检查<br/>row_ins_duplicate_error_in_clust()<br/>row0ins.cc:2178"]
    F --> H["唯一性检查<br/>row_ins_scan_sec_index_for_duplicate()<br/>row0ins.cc:1921"]
    G --> I["实际插入<br/>btr_cur_optimistic_insert() / btr_cur_pessimistic_insert()"]
    H --> I
    I --> J["btr_cur_ins_lock_and_undo()<br/>→ lock_rec_insert_check_and_lock()<br/>lock0lock.cc:5035"]

    classDef entry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    classDef core fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    classDef check fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100
    classDef insert fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    class A,B entry
    class C,D core
    class E,F,G,H check
    class I,J insert
```

`row_ins()`（[row0ins.cc:3578-3640](storage/innobase/row/row0ins.cc#L3578-L3640)）会按 `node->entry_list` 顺序**依次对主索引和所有二级索引**插入（每个索引一条 entry）。主索引调用 `row_ins_clust_index_entry_low()`，二级索引调用 `row_ins_sec_index_entry_low()`；这两个函数的操作都可分成两部分：**唯一性检查** 与 **插入**。

对于普通 INSERT，如果唯一性检查发现重复，InnoDB 返回 `DB_DUPLICATE_KEY` 错误；`ON DUPLICATE KEY UPDATE` 由 SQL 层转为 Update；`REPLACE` 由 SQL 层转为 Delete + Insert（不在 `row_ins` 内部完成，但两者的加锁过程会在 `row_ins_scan_sec_index_for_duplicate` / `row_ins_duplicate_error_in_clust` 中因 `allow_duplicates` 使用 `LOCK_X`，见下文）。

另外需要注意 **Delete Mark 记录**的处理：对于 Delete Mark 记录，加锁流程照常进行，但不会被当作重复 Key 返回 `DB_DUPLICATE_KEY`——而是转成一次对 Delete Mark 标记的 Update（`row_ins_must_modify_rec()`，[row0ins.cc:2307-2319](storage/innobase/row/row0ins.cc#L2307-L2319)，在 `row_ins_clust_index_entry_low` [row0ins.cc:2544-2568](storage/innobase/row/row0ins.cc#L2544-L2568) 与 `row_ins_sec_index_entry_low` [row0ins.cc:3036-3053](storage/innobase/row/row0ins.cc#L3036-L3053) 中判断）。对于**二级索引上只有 Key 相同**的 Delete Mark 记录，会当作没有重复，继续 Insert。

### 4.2 主键唯一性检查

> **一句话**：主键查重是「便宜活」——同一个主键最多只有一条重复候选，锁住这一条记录本身（`LOCK_REC_NOT_GAP`）就够了。

主键（聚簇索引）上的唯一性检查由 **`row_ins_duplicate_error_in_clust()`**（[row0ins.cc:2178-2295](storage/innobase/row/row0ins.cc#L2178-L2295)）完成。当 `btr_pcur` 定位到插入位点后，如果 `cursor->low_match >= n_unique` 或 `cursor->up_match >= n_unique`，说明存在相同主键值的候选记录，进入该函数：

```cpp
// [row0ins.cc:2220-2253] 节选：low_match 候选记录
/* 对可能的重复记录加锁 */
if (flags & BTR_NO_LOCKING_FLAG) {
  err = DB_SUCCESS;
} else {
  /* REPLACE / ON DUPLICATE KEY UPDATE 用 X 锁，普通 INSERT 用 S 锁 */
  err = row_ins_set_rec_lock(row_allow_duplicates(thr) ? LOCK_X : LOCK_S,
                             LOCK_REC_NOT_GAP, btr_cur_get_block(cursor),
                             rec, cursor->index, offsets, thr);
}
...
if (row_ins_dupl_error_with_rec(rec, entry, cursor->index, offsets)) {
duplicate:
  trx->error_index = cursor->index;
  err = DB_DUPLICATE_KEY;
  goto func_exit;
}
```

> **白话翻译**：主键查重的 `low_match` 分支：先在可能的重复记录上加一把锁（普通 INSERT 用 S，REPLACE/ODKU 用 X，都是 `LOCK_REC_NOT_GAP`），再用 `row_ins_dupl_error_with_rec()` 判断是不是真重复；是就记下 `error_index`、返回 `DB_DUPLICATE_KEY`。

`row_ins_set_rec_lock()`（[row0ins.cc:1381-1400](storage/innobase/row/row0ins.cc#L1381-L1400)）会调用 `lock_clust_rec_read_check_and_lock()`（主键）或 `lock_sec_rec_read_check_and_lock()`（二级索引），**注意它传的是 `lock_duration_t::AT_LEAST_STATEMENT`**：

```cpp
// [row0ins.cc:1381-1400] 节选
static dberr_t row_ins_set_rec_lock(lock_mode mode, ulint type,
                                    const buf_block_t *block, const rec_t *rec,
                                    dict_index_t *index, const ulint *offsets,
                                    que_thr_t *thr) {
  if (index->is_clustered()) {
    err = lock_clust_rec_read_check_and_lock(
        lock_duration_t::AT_LEAST_STATEMENT, block, rec, index, offsets,
        SELECT_ORDINARY, mode, type, thr);
  } else {
    err = lock_sec_rec_read_check_and_lock(lock_duration_t::AT_LEAST_STATEMENT,
                                           block, rec, index, offsets,
                                           SELECT_ORDINARY, mode, type, thr);
  }
  return (err);
}
```

> **白话翻译**：唯一性检查的统一加锁入口：主键走 `lock_clust_rec_read_check_and_lock`，二级索引走 `lock_sec_rec_read_check_and_lock`；注意传的是 `lock_duration_t::AT_LEAST_STATEMENT`——这把锁至少要保到语句结束。

这条路线的加锁规则：

- **锁模式**：普通 INSERT 后续直接报错返回，重复 Key 可视为只读，加 `LOCK_S`；`ON DUPLICATE KEY UPDATE` / `REPLACE` 后续会对重复 Key 做写操作，加 `LOCK_X`；
- **锁类型**：**始终是 `LOCK_REC_NOT_GAP`（Record Lock）**。原因：主键上相同 Key 的记录最多只有一条，锁住记录本身即可阻止并发事务修改/删除它；
- **锁时长**：`AT_LEAST_STATEMENT`——保证唯一性检查阶段对候选记录加的锁（哪怕 RC 下）直到**语句结束**都有效；在它被 Purge 时若被继承为 Gap 锁，也依靠 `trx->lock.inherit_all` 生效（见 [4.6](#46-为什么-rc-下二级索引唯一检查仍要-next-key-lock)）；
- **候选记录判定**：`row_ins_dupl_error_with_rec()`（[row0ins.cc:1870-1906](storage/innobase/row/row0ins.cc#L1870-L1906)）比较 `n_unique` 个字段是否全等、唯一二级索引 NULL 的特殊处理，且要求记录**不是 Delete Mark** 才算 Duplicate Key（Delete Mark 走 `row_ins_must_modify_rec()` 改为 Update）。

> **与原文对齐/修正**：原文写「主索引上的加锁规则……在 Read Committed 及以下加 Record Lock，在 Read Repeatable 及以上加 Next Key Lock」。但从本仓库源码看，`row_ins_duplicate_error_in_clust()` **无论隔离级别都传入 `LOCK_REC_NOT_GAP`**，并不存在 RR 下降级为 `LOCK_ORDINARY` 的分支；原文这里的表述把它与下文唯一二级索引扫描的规则混在了一起，应视为概括误差。真正「无论什么隔离级别都要 Next Key Lock」的是**唯一二级索引**的扫描（见下节）。

### 4.3 唯一二级索引唯一性检查

> **一句话**：二级索引查重是「扫街活」——同一把唯一键，在二级索引里可能躺着好几条「墓碑」（Delete Mark 记录，主键各不同），必须沿着索引从头扫一遍、一条条确认。这就是函数名里多一个 `scan` 的原因。

唯一二级索引的唯一性检查失败处理函数是 **`row_ins_scan_sec_index_for_duplicate()`**（[row0ins.cc:1921-2092](storage/innobase/row/row0ins.cc#L1921-L2092)），从名字上比主索引多了个 `scan`——这正说明唯一二级索引与主索引的最大区别：**Duplicate Key 可能有多条**。

原因在前文说过：InnoDB 的二级索引记录 = 二级索引字段 + 主键字段；二级索引上的修改都会转换为「一次 Delete + 一次 Insert」（加 Delete Mark）；因此即使是唯一二级索引，同样的二级索引 Key 也可能存在**多条主键不同、标记为 Delete Mark 的记录**，这些记录同样要加正确的锁来保证隔离性。

流程（[row0ins.cc:1962-2091](storage/innobase/row/row0ins.cc#L1962-L2091)）：

1. 以 `PAGE_CUR_GE` 在 B+Tree 上重新搜索，找到第一条「二级索引 Key >= 待插入 entry」的记录（`pcur.open(index, 0, entry, PAGE_CUR_GE, ...)`）；
2. 沿 `pcur.move_to_next()` 向后遍历，直到遇到**不同 Key**（`is_next`：`cmp_dtuple_rec(entry, rec, ...) < 0`）或 **supremum**；
3. 对遇到的**每一条**记录调用 `row_ins_set_rec_lock()` 加合适的锁（通过 `lock_sec_rec_read_check_and_lock()`）；
4. 如果记录相同 Key 且**非 Delete Mark** 且 `!index->allow_duplicates`，用 `row_ins_dupl_error_with_rec()` 判定是否真的重复；是则返回 `DB_DUPLICATE_KEY`。

```cpp
// [row0ins.cc:1965-2047] 节选（有省略）：锁类型选择
const bool skip_gap_locks = index->table->skip_gap_locks();
do {
  ...
  ulint lock_type = skip_gap_locks ? LOCK_REC_NOT_GAP : LOCK_ORDINARY;
  ...
  if (flags & BTR_NO_LOCKING_FLAG) {
    /* 在线重建施加日志时不加锁 */
  } else if (allow_duplicates) {
    if (skip_gap_locks) {
      if (is_supremum) continue;
    }
    /* REPLACE / ON DUPLICATE KEY UPDATE 对重复键加 X 锁 */
    err = row_ins_set_rec_lock(LOCK_X, lock_type, block, rec, index, offsets, thr);
  } else {
    if (skip_gap_locks) {
      if (is_supremum) continue;
      if (is_next) goto end_scan;      /* 下一条不同 Key 直接结束扫描 */
      lock_type = LOCK_REC_NOT_GAP;    /* DD/SDI 表：不加 gap */
    } else if (is_supremum) {
      lock_type = LOCK_ORDINARY;       /* supremum 上等价于 LOCK_GAP */
    } else if (is_next) {
      lock_type = LOCK_GAP;            /* 第一条不相等的记录只锁 gap */
    } else {
      lock_type = LOCK_ORDINARY;       /* 相同的记录加 Next Key Lock */
    }
    /* 普通 INSERT 对可能的重复键加 S 锁 */
    err = row_ins_set_rec_lock(LOCK_S, lock_type, block, rec, index, offsets, thr);
  }
  ...
  if (!is_next && !index->allow_duplicates) {
    if (row_ins_dupl_error_with_rec(rec, entry, index, offsets)) {
      err = DB_DUPLICATE_KEY;
      ...
      goto end_scan;
    }
  } else {
    ut_a(is_next || index->allow_duplicates);
    goto end_scan;
  }
} while (pcur.move_to_next(mtr));
```

> **白话翻译**：唯一二级索引查重的「扫街」循环：`skip_gap_locks`（DD/SDI 表为真）决定是否跳过 gap；REPLACE/ODKU 用 X 锁、普通 INSERT 用 S 锁；普通表下——相同 Key 的记录（含删除线）加 `LOCK_ORDINARY`，supremum 上加 `LOCK_ORDINARY`（等同 gap），第一条不相等的记录只加 `LOCK_GAP` 然后收工；扫到非删除的相同 Key 且真重复就返回 `DB_DUPLICATE_KEY`。

几个关键结论：

- **锁模式**：普通 INSERT 加 `LOCK_S`；`REPLACE` / `ON DUPLICATE KEY UPDATE` 加 `LOCK_X`（由 `allow_duplicates` 决定）；
- **锁类型**：只要表不是 DD/SDI 表（`table->skip_gap_locks() == false`）：
  - 相同 Key 的每条记录（包括 Delete Mark 记录）加 **`LOCK_ORDINARY`（Next Key Lock）**；
  - supremum 上加 `LOCK_ORDINARY`（等价于 Gap）
  - 第一条不相等的记录（`is_next`）上加 **`LOCK_GAP`**（原文提到的「8.0.26 之后优化」，当前 trunk 仍在；在 `allow_duplicates` 分支中则会锁到 supremum 并 lock gap）。
  - **即使是 Read Committed / Read Uncommitted，也照样加 Next Key Lock**——注意这里判断的是 `index->table->skip_gap_locks()`（DD/SDI 表），**不是** `trx->skip_gap_locks()`。所以 RC 事务在用户表的唯一二级索引上仍可能持有大范围的 Next Key Lock。
- **DD/SDI 表例外**：`dict_table_t::skip_gap_locks()` 对数据字典表与 SDI 表返回 true（[dict0dict.ic:1241-1245](storage/innobase/include/dict0dict.ic#L1241-L1245)），因为它们由 MDL 保证并发正确性，此时只用 `LOCK_REC_NOT_GAP`，且跳过 supremum 与后续记录。

原文的示例（构造唯一二级索引 `uk_k1` 上两条 k1=10 的 Delete Mark 记录后，在 RC 下插入 `(10, 'G')`）：

```sql
-- 原文示例：构造两条 Delete Mark 的重复记录
-- 阻止后台 Purge 后：删 2、插 5、再删 5  → uk_k1 上留下 (10,2,DEL) 和 (10,5,DEL)
-- 然后插入 (10,'G')
```

按 trunk 源码，插入时在 `uk_k1` 上的加锁为：

| 记录 | 锁类型 |
| --- | --- |
| `(10, 2, DEL)` | `LOCK_S \| LOCK_ORDINARY`（Next Key Lock） |
| `(10, 5, DEL)` | `LOCK_S \| LOCK_ORDINARY`（Next Key Lock） |
| `(18, 4)`（第一条不相等的记录） | `LOCK_S \| LOCK_GAP`（Gap Lock） |

若语句是 `REPLACE` 或 `ON DUPLICATE KEY UPDATE`，把上表的 `S` 换成 `X`（并且不在 `is_next` 提前 `goto end_scan`，而是锁到 supremum 后再结束）。

**动手实验：亲手造出「两条删除线」再插入**

```sql
-- 前提：t2 的 un_k1 初始为 (10,2)、(18,4)、(30,8)
-- S0（长事务，只为挡住后台 Purge）：先开一个一致性快照，然后别提交、别关连接
START TRANSACTION WITH CONSISTENT SNAPSHOT;

-- S1：删掉 k1=18 的行 → un_k1 上 (18,4) 变成 (18,4,DEL)
DELETE FROM t2 WHERE k1 = 18;

-- S2：再插一条 k1=18、主键不同的新行 → 唯一性检查看到的是删除线，放行
INSERT INTO t2 VALUES (5, 18, 'e');        -- un_k1 新增 (18,5)

-- S3：再删掉它 → (18,5) 也变成 (18,5,DEL)
DELETE FROM t2 WHERE id = 5;

-- 现在 un_k1 上有两条 k1=18 的删除线记录：(18,4,DEL)、(18,5,DEL)
-- T4（RC 也行）插入一条 k1=18 的行：
INSERT INTO t2 VALUES (6, 18, 'f');
```

按前面的规则，T4 在 `row_ins_scan_sec_index_for_duplicate()` 里会扫到下面这些记录并加锁：

| 记录 | 加的锁（RR 或 RC 都一样，因为这里判断的是**表**而不是事务） |
| --- | --- |
| `(18, 4, DEL)` | `LOCK_S \| LOCK_ORDINARY`（Next Key Lock） |
| `(18, 5, DEL)` | `LOCK_S \| LOCK_ORDINARY`（Next Key Lock） |
| `(30, 8)`（第一条不相等的记录） | `LOCK_S \| LOCK_GAP`（Gap Lock） |

> 这就是原文「两条删除线」例子的完整复现（原文用 `k1=10`，这里为了避开初始数据换成了 `k1=18`，道理完全一样）。注意：如果 S0 没挡住 Purge，删除线记录可能已经被清掉，看到的锁就不一样了。

### 4.4 实际插入与 Insert Intention

> **一句话**：插入前先问一句——**我要占的这个空当，有人锁了吗？** 有（后继记录上挂着 Gap / Next Key 锁）就排队；没有就直接插，检查本身不留锁对象（`LOCK_INSERT_INTENTION` 只有在要等的时候才真正入队）。

经过唯一性检查后，如果没有冲突，继续在对应索引上执行插入。以主索引为例（`row_ins_clust_index_entry_low`，[row0ins.cc:2569-2596](storage/innobase/row/row0ins.cc#L2569-L2596)）：

- 若 `mode != BTR_MODIFY_TREE`：调用 `btr_cur_optimistic_insert()`（[btr0cur.cc:2661](storage/innobase/btr/btr0cur.cc#L2661)）；
- 否则先尝试 `btr_cur_optimistic_insert()`，失败（`DB_FAIL`）再 `btr_cur_pessimistic_insert()`（[btr0cur.cc:2929](storage/innobase/btr/btr0cur.cc#L2929)）。

这两个插入函数都会通过 `btr_cur_ins_lock_and_undo()`（[btr0cur.cc:2551 起](storage/innobase/btr/btr0cur.cc#L2551)）调用 `lock_rec_insert_check_and_lock()`（[lock0lock.cc:5035-5135](storage/innobase/lock/lock0lock.cc#L5035-L5135)），对**要插入位点的下一条记录（successor）**尝试加 **`LOCK_GAP + LOCK_INSERT_INTENTION`** 锁：

```cpp
// [lock0lock.cc:5076-5110] 节选
if (!lock_rec_has_any(lock_sys->rec_hash, block->get_page_id(), heap_no)) {
  *inherit = false;            /* 后继记录上没有任何锁：不需要检查/加锁 */
} else {
  *inherit = true;
  /* 如果其他事务在后继记录上有锁 gap 的请求（granted 或 waiting），插入要等 */
  const ulint type_mode = LOCK_X | LOCK_GAP | LOCK_INSERT_INTENTION;
  const auto conflicting =
      lock_rec_other_has_conflicting(type_mode, block, heap_no, trx);
  ut_a(!conflicting.bypassed);
  if (conflicting.wait_for != nullptr) {
    RecLock rec_lock(thr, index, block, heap_no, type_mode);
    trx_mutex_enter(trx);
    err = rec_lock.add_to_waitq(conflicting.wait_for);   /* 只有冲突才真正入队 */
    trx_mutex_exit(trx);
  }
}
```

> **白话翻译**：插入意向锁的逻辑：后继记录上**没有锁**就什么都不做（`*inherit = false` 直接返回）；有锁才构造 `X | GAP | INSERT_INTENTION` 去判冲突——没冲突也不建锁，**只有要等待时才 `add_to_waitq`**。

注意两点：

1. **`LOCK_INSERT_INTENTION` 只有发生冲突需要等待时，才会真正放到锁等待队列中**（`add_to_waitq()` → `create()`）；无冲突时并不创建显式锁对象。这就是原文所说的 **Instant Locking 优化**在 InnoDB 中的实现：利用「插入之后新记录马上存在」的特点，把原本需要覆盖「事务生命周期的 Gap Lock」替换为 B+Tree 的 **Page Latch（mtr 持有）**——插入新记录与 `LOCK_INSERT_INTENTION` 检查都在 Page 的 Latch 保护下完成，中间不会有其他事务进来；Latch 释放时新记录已插入，原来的区间 `(X, Y)` 被拆成 `(X, M)` 与 `(M, Y)`，新事务只需对自己关心的区间加锁。
2. 如果后继记录上已经有 Gap Lock / Next Key Lock（granted 或 waiting，但**不是** `LOCK_INSERT_INTENTION`），插入意向锁就会冲突并等待（`rec_lock_check_conflict()`，[lock0lock.cc:575-601](storage/innobase/lock/lock0lock.cc#L575-L601)）。

**上手例子：一条 INSERT 被谁挡住、又被谁放行**

```sql
-- 前提：T1（RR）执行过：
--   BEGIN; SELECT * FROM t1 WHERE k1 = 10 FOR UPDATE;   -- 锁住 (10,2)、(10,5) 的 Next Key；(18,4) 的 Gap
-- T2：
INSERT INTO t1 VALUES (9, 12, 'x');   -- (12,9) 落在 ((10,5),(18,4)) 空当里，后继 (18,4) 上有 T1 的 Gap 锁 → 等待
-- T3：
INSERT INTO t1 VALUES (10, 30, 'y');  -- (30,10) 排在最后，后继（supremum）上没有锁 → 插入成功
```

- **T2 为什么等**：插入意向锁（`LOCK_X | LOCK_GAP | LOCK_INSERT_INTENTION`）与 `(18,4)` 上的 Gap 锁冲突，T2 入队等待；T1 提交后，T2 被叫醒、插入成功；
- **T3 为什么不等**：后继记录上没有任何锁 → `lock_rec_insert_check_and_lock()` 直接 `*inherit = false` 返回，**连插入意向锁对象都不创建**；
- **同一空当里的两个插入互相不挡**：T1 放锁后，若 T2、T4 同时往 `((10,5),(18,4))` 插两行（`k1=12`，主键不同），插入意向锁互不干扰，两把都能授予，两条都能插进去。

原文的伪代码对应到 trunk 源码：

```text
Search(M, Y) and Hold Latch(q);       // btr_cur_search_to_nth_level + 持有 Page Latch (mtr)
/* XLock(Gap Y) no need any more */
XCheck(Gap Y);                         // lock_rec_other_has_conflicting(X|GAP|INSERT_INTENTION)
Insert M into q                        // page_cur_tuple_insert / btr_cur_optimistic_insert
XLock(M);                              // Implicit Lock——记录上写 trx_id，无显式 lock_t
Unlatch(q);                            // mtr_commit
...
T Commit and Unlock(M);                // 隐式锁随事务提交/释放显式锁而失效
```

> **白话翻译**：这段伪代码就是插入的「瞬时锁」：全程握着 Page Latch（期间没人能进来）→ 检查后继是否有冲突的 gap 锁 → 把新记录插进页里（只写事务号，相当于隐式 X 锁）→ 放 Latch；提交时隐式锁自然失效。所以不需要真去给 (M, Y) 这个 gap 建一把事务锁。

其中 `XLock(M)` 在 InnoDB 里**没有真实动作**：新插入的记录在聚簇索引上携带当前事务的 `DB_TRX_ID`，形成**隐式锁**（见第 9 章）。另外，插入完成后，`btr_cur_optimistic_insert()` / `btr_cur_pessimistic_insert()` 若 `inherit == true`，会调用 `lock_update_insert(block, *rec)`（[btr0cur.cc:2891](storage/innobase/btr/btr0cur.cc#L2891)、[btr0cur.cc:3059](storage/innobase/btr/btr0cur.cc#L3059)），让**新记录继承后继记录上的 Gap 保护锁**，见 [10.1](#101-新-record-插入lock_update_insert)。

### 4.5 隐式锁与 Supremum 的 Fence Key 优化

> **一句话**：**隐式锁** = 不办正式锁票，只在记录上写下「这笔是我改的」（`DB_TRX_ID`），谁来动它再核查；**Fence Key** = 给每页最后立个「哨兵」Supremum 并提前挂好 Gap 锁，插入检查最多看一眼本页哨兵，不必跑去下一个 Page。

**隐式锁**：插入/修改记录时如果无冲突，不创建显式 `lock_t`，而是依赖记录上的事务 ID（聚簇索引的 `DB_TRX_ID`，以及二级索引页头 `PAGE_MAX_TRX_ID`）来「隐含」表示 X 锁；后续其他事务访问并尝试加锁时，在 `lock_rec_lock()` 之前通过 `lock_rec_convert_impl_to_expl()` 把隐式锁转换为显式锁（[9.4](#94-隐式锁转显式锁)）。这样 Insert 过程进一步省去了锁对象创建开销。

**Fence Key 优化**：Next Key Lock（`LOCK_ORDINARY`）是加在区间**右侧**记录上的。插入一条记录时，需要判断其下一条记录上是否有保护其左侧 gap 的锁。如果恰好是当前 Page 的最后一条记录（后继是 supremum），常规做法需要访问该 Page 的「后继节点」——而该 Page 可能不在 Buffer Pool 中，还需要从磁盘加载，开销不必要。InnoDB 的解决办法是：**在 Page 的哨兵记录 Supremum 上维护 Gap Lock**（[lock0priv.h:371-376](storage/innobase/include/lock0priv.h#L371-L376)）：

- `row_search_mvcc()` 遍历记录加锁时，遇到 supremum 也会加锁（前文第（3）步，[row0sel.cc:5039-5067](storage/innobase/row/row0sel.cc#L5039-L5067)）；`rec_lock_add_to_queue()` 中 supremum 上的锁会自动按 gap 类型处理（[lock0lock.cc:1520-1532](storage/innobase/lock/lock0lock.cc#L1520-L1532)）；
- 发生 Page 分裂/合并时，Supremum 上的锁需要特殊处理（`lock_update_split_right()` / `lock_update_merge_*()` 等，见 [10.5](#105-page-分裂与合并)）；
- 插入记录时，只需检查同一 Page 内**后继记录**（含 supremum）上的锁，无需访问下一个 Page。

### 4.6 为什么 RC 下二级索引唯一检查仍要 Next Key Lock

> **这一节回答一个经典吐槽**：RC 本来说好「锁得松一点」，为什么往唯一二级索引插数据还是会碰到 Next Key Lock？一句话答案：**这把锁不只是为了隔离，更是为了「占住唯一性」**。

原文专门讨论了「在 Read Committed 隔离级别加 Next Key Lock 导致锁冲突上升甚至死锁」这一社区热点（Bug#68021 等），并给出结论：**这里的 Next Key Lock 不仅承担隔离性保证，还承担唯一性保证的责任**。

回顾一下：

- 如果**只是为了隔离性**：RC 下只需要 `LOCK_REC_NOT_GAP` 即可，甚至 Delete Mark 记录上的锁都可以提前释放（因为 RC 不保证不出现 Phantom，而唯一性检查要锁的往往是已删除记录）；
- 但为了**保证唯一性**：唯一性检查成功后到真正插入之间，必须保证不会有其他 Insert 插入相同的 Key。主键上比较简单：相同 Key 的记录最多一条，持有该记录的 `LOCK_REC_NOT_GAP` 就足够（其他事务若要插入相同主键，必须等这把锁释放后才能做唯一性检查，届时会看到本事务已插入的记录）。
- 但**二级索引**由于 InnoDB 的实现，同样的 Key 可以存在**多条主键不同的 Delete Mark 记录**。这些记录分布在索引的不同位置（按 `(k, pk)` 排序），并不相邻；如果只锁每条记录本身（`LOCK_REC_NOT_GAP`），两条 Delete Mark 记录之间的「空档」仍可能被其他事务插入同 Key 的新记录（例如主键值落在两条 Delete Mark 记录的主键之间），造成**唯一性被破坏**。因此必须让「唯一性检查到 Insert 之间」的这些重复 Key 之间的所有区间都是安全的——这只能靠 `LOCK_ORDINARY`（Next Key Lock，覆盖记录及其左侧 gap）来保护，并且需要一直锁到第一条不相等的记录（`is_next` 上的 `LOCK_GAP` 封住最右边界）。

这种「责任复用」导致锁类型扩大化，而锁的生命周期又到事务提交，从而造成冲突扩大。原文提到两种可行的优化思路：

1. 用生命周期更小的 **Latch** 代替事务锁做唯一性检查；
2. 把用于唯一性检查的锁的生命周期缩短到**语句级**而不是事务级（Bug#68021 的修复尝试曾把 RC 下改成 `LOCK_REC_NOT_GAP`，但很快被回退，因为破坏了唯一性）。

在 trunk 中可以看到这一思路的**部分工程落地**：`lock_duration_t::AT_LEAST_STATEMENT` + `trx->lock.inherit_all`（[lock0lock.h:511-520](storage/innobase/include/lock0lock.h#L511-L520)、[lock0lock.cc:2415-2423](storage/innobase/lock/lock0lock.cc#L2415-L2423)、[lock0lock.cc:2452-2479](storage/innobase/lock/lock0lock.cc#L2452-L2479)）。它并不缩短「持有到事务结束」的显式锁，而是保证**约束检查阶段加的锁在记录被 Purge 时仍能继承为 Gap Lock 直到语句结束**，从而修补「语句内先查唯一性、后插入」之间因 Purge 导致的锁丢失窗口：

```cpp
// [lock0lock.cc:2466-2479] 节选
/* ... we use a heuristic: whenever a trx requests a lock with
lock_duration_t::AT_LEAST_STATEMENT we set trx->lock.inherit_all, meaning that
locks of this trx need to be inherited.
And we clear trx->lock.inherit_all on statement end. */
lock_sys->rec_hash.find_on_record(RecID{block, heap_no}, [&](lock_t *lock) {
  if (!lock->trx->skip_lock_inheritance &&
      !lock_rec_get_insert_intention(lock) &&
      !lock->index->table->skip_gap_locks() &&
      (!lock->trx->skip_gap_locks() || lock->trx->lock.inherit_all.load())) {
    lock_rec_add_to_queue(LOCK_REC | LOCK_GAP | lock_get_mode(lock),
                          heir_block, heir_heap_no, lock->index, lock->trx);
  }
  return false;
});
```

> **白话翻译**：被删除线记录「过继」锁时的过滤条件：非插入意向、非 DD 表，且（需要 gap 的隔离级别 或 本事务 `inherit_all` 为真）→ 就给继承者补一把同模式的 `LOCK_GAP`。RC 默认不继承（不想凭空多出 gap 锁），但语句级唯一性检查锁例外。

> **白话小结**：INSERT 不用 `WHERE` 找行，但要做两件事——**先查重**（主键只查一条、锁记录本身；唯一二级索引要「扫街」，把同 Key 的删除线和空当都锁住，**哪怕在 RC 下也是 Next Key Lock**，因为它要保的是唯一性），**再看空当**（插入位点的后继上有 Gap 锁就排队，没有就直接插、只留下记录上的「隐式锁」）。顺带记住两个巧思：**Insert Intention**（冲突才建锁）和 **Supremum Fence Key**（每页最后立个哨兵，插入检查不用跨页）。

---

## 5. Lock 信息维护

前两章讲的是**什么时候加锁**；这一章把镜头拉到锁系统内部：**锁存在哪、长什么样、谁在保护它**。可以先把几个角色对上号：`lock_t`（一张锁票）、`lock_sys` / `rec_hash`（全局总账本，按页号分格）、`Locks_hashtable`（每格里的单链表）、`locksys::Latches`（分片守卫）。

原文把锁管理系统的职责归为四件事：

1. **维护**当前全局事务的加锁与锁等待信息；
2. 有新加锁需求时**判断与现有锁是否冲突**，冲突则挂起；
3. 锁被释放时**唤醒并重新授予**挂起的请求；
4. 为避免过长等待，提供**锁超时**与**死锁检测**机制。

### 5.1 加锁入口汇总

先把「谁在加锁、加锁的路通向哪」画成一张地图（括号内是定义位置）：

```mermaid
flowchart TD
    subgraph READ["读 / 加锁读路径<br/>row_search_mvcc → sel_set_rec_lock"]
      R1["lock_clust_rec_read_check_and_lock()<br/>lock0lock.cc:5405"]
      R2["lock_sec_rec_read_check_and_lock()<br/>lock0lock.cc:5356"]
    end
    subgraph MOD["修改 / 删除路径<br/>row_upd / btr_cur"]
      M1["lock_clust_rec_modify_check_and_lock()<br/>lock0lock.cc:5246"]
      M2["lock_sec_rec_modify_check_and_lock()<br/>lock0lock.cc:5298"]
    end
    subgraph INS["插入路径"]
      I1["row_ins_set_rec_lock()<br/>row0ins.cc:1381（唯一性检查）"]
      I2["lock_rec_insert_check_and_lock()<br/>lock0lock.cc:5035（插入意向）"]
    end
    IMPL["lock_rec_convert_impl_to_expl()<br/>lock0lock.cc:5197（先处理可能的隐式锁）"]
    LR["lock_rec_lock()<br/>lock0lock.cc:1849"]
    FAST["lock_rec_lock_fast()<br/>lock0lock.cc:1602"]
    SLOW["lock_rec_lock_slow()<br/>lock0lock.cc:1734"]
    ATQ["lock_rec_add_to_queue()<br/>lock0lock.cc:1492"]
    WQ["RecLock::add_to_waitq()<br/>lock0lock.cc:1430"]
    HASH[("lock_sys->rec_hash<br/>Lock Table")]

    READ --> IMPL
    MOD --> IMPL
    IMPL --> LR
    INS --> LR
    INS --> WQ
    LR --> FAST
    LR -->|"LOCK_REC_FAIL"| SLOW
    FAST -->|"页上仅一把自己的同型锁：直接置 bitmap 位"| ATQ
    SLOW -->|"无冲突 / bypass"| ATQ
    SLOW -->|"有冲突且 SELECT_ORDINARY"| WQ
    ATQ -->|"granted：prepend 到 cell 头"| HASH
    WQ -->|"WAITING：append 到 cell 尾"| HASH
    TBL["lock_table()<br/>lock0lock.cc:3519：表级 IS/IX/S/X"] --> HASH

    classDef entry fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    classDef core fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    classDef wait fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100
    classDef store fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    class R1,R2,M1,M2,I1,I2,TBL entry
    class IMPL,LR,FAST,SLOW,ATQ core
    class WQ wait
    class HASH store
    style READ fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
    style MOD fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
    style INS fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
```

`lock_rec_lock()` 的三类封装区别（都在获得 page shard latch 后调用）：

| 函数 | 用途 | impl | 传给 `lock_rec_lock()` 的模式 |
| --- | --- | --- | --- |
| `lock_clust_rec_read_check_and_lock()` [5405-5455](storage/innobase/lock/lock0lock.cc#L5405-L5455) | 主索引加锁读 | false | `mode \| gap_mode`（`LOCK_ORDINARY`/`LOCK_GAP`/`LOCK_REC_NOT_GAP`） |
| `lock_sec_rec_read_check_and_lock()` [5356-5403](storage/innobase/lock/lock0lock.cc#L5356-L5403) | 二级索引加锁读 | false | 同上；supremum 上跳过隐式锁转换 |
| `lock_clust_rec_modify_check_and_lock()` [5246-5293](storage/innobase/lock/lock0lock.cc#L5246-L5293) | 修改/删除主索引记录 | true | `LOCK_X \| LOCK_REC_NOT_GAP` |
| `lock_sec_rec_modify_check_and_lock()` [5298-5354](storage/innobase/lock/lock0lock.cc#L5298-L5354) | 修改/删除二级索引记录 | true | `LOCK_X \| LOCK_REC_NOT_GAP` |
| `lock_rec_insert_check_and_lock()` [5035-5135](storage/innobase/lock/lock0lock.cc#L5035-L5135) | 插入意向锁 | — | `LOCK_X \| LOCK_GAP \| LOCK_INSERT_INTENTION` |

### 5.2 lock_t 结构

> **打个比方**：`lock_t` 是一张「锁票」，票面写着：哪个事务、加在哪个索引的哪一页、什么类型、什么模式；票的背面（紧跟结构体的一串二进制位）是一份**点名册**——同一页上同一个事务、同一种锁模式扫到好几行，不用开好几张票，在一张票上多勾几个名字就行。

InnoDB 的加锁对象是**索引叶子节点上的 Record 或 Record 之间的区间**，而对区间的加锁最终也落在「区间右边界 Record」上。实现上采用 **Page No + Heap No** 唯一定位一个索引上的 Record：Heap No 是记录在 Page 上的唯一编号，在记录加入 Page 时递增分配，相当于 Page 内部的物理偏移。

内存中维护锁信息的结构是 **`lock_t`**（[lock0priv.h:137-281](storage/innobase/include/lock0priv.h#L137-L281)）：

```cpp
// [lock0priv.h:136-171] 节选
/* Lock struct; protected by lock_sys latches */
struct alignas(8 /* For efficient Bitmap::find_set */) lock_t {
  /** transaction owning the lock */
  trx_t *trx;

  /** list of the locks of the transaction */
  UT_LIST_NODE_T(lock_t) trx_locks;

  /** Index for a record lock */
  dict_index_t *index;

  /** Hash chain node for a record lock. */
  lock_t *hash;

  union {
    /** Table lock */
    lock_table_t tab_lock;

    /** Record lock */
    lock_rec_t rec_lock;
  };
  ...
  /** The lock type and mode bit flags. */
  uint32_t type_mode;
  ...
};
```

> **白话翻译**：`lock_t` 的字段速览：`trx` 谁持有、`trx_locks` 挂在事务链表上、`index` 哪个索引、`hash` 挂在全局哈希链上、`union` 里是记录锁或表锁的具体信息、`type_mode` 是前面那套位标记。

**记录锁**与**表锁**通过 `union` 复用同一结构（[lock0priv.h:54-97](storage/innobase/include/lock0priv.h#L54-L97)）：

```cpp
// [lock0priv.h:83-97] 节选
/** Record lock for a page */
struct lock_rec_t {
  /** The id of the page on which records referenced by this lock's bitmap
  are located. */
  page_id_t page_id;   // trunk: space_id + page_no 合成 page_id_t（8.0 为单独的 space/page_no）
  /** number of bits in the lock bitmap;
  Must be divisible by 8.
  NOTE: the lock bitmap is placed immediately after the lock struct */
  uint32_t n_bits;
};

// [lock0priv.h:53-64] 节选
struct lock_table_t {
  dict_table_t *table;           /* 表 */
  UT_LIST_NODE_T(lock_t) locks;  /* 同一张表上的锁链表 */
};
```

> **白话翻译**：两个小结构：`lock_rec_t` 只放两样东西——这条锁在哪一页（`page_id` = 空间号 + 页号）和位图有多少位（`n_bits`，位图紧跟在 `lock_t` 后面）；`lock_table_t` 放表指针和一个「同表锁链表」节点。

**Bitmap 紧跟结构体之后**：一条记录锁可以表示同一 Page 上**多个 heap_no、相同 type_mode** 的锁信息（在遍历加锁场景中非常友好）。位图位于 `lock_t` 之后的内存中（`&this[1]`），`n_bits/8` 就是位图字节数（[lock0priv.h:257-280](storage/innobase/include/lock0priv.h#L257-L280)）：

```cpp
// [lock0priv.h:257-270] 节选
Bitset<const byte> bitset() const {
  ut_ad(is_record_lock());
  const byte *bitmap = (const byte *)&this[1];
  ut_ad(rec_lock.n_bits % 8 == 0);
  return {bitmap, rec_lock.n_bits / 8};
}
```

> **白话翻译**：`bitset()`：位图不是指针字段，而是直接取 `lock_t` 结构体后面的内存（`&this[1]`），长度 = `n_bits / 8` 字节——每个 `lock_t` 是一块「变长」内存。

位图大小按「当前页上的记录数 + 安全余量」计算，余量 `LOCK_PAGE_BITMAP_MARGIN = 64`（[lock0priv.h:342](storage/innobase/include/lock0priv.h#L342)），避免页内少量插入就要重建锁对象（[lock0priv.h:870-876](storage/innobase/include/lock0priv.h#L870-L876)）：

```cpp
// [lock0priv.h:870-876] 节选
static size_t lock_size(const page_t *page) {
  ulint n_recs = page_dir_get_n_heap(page);
  /* Make lock bitmap bigger by a safety margin */
  return (1 + ((n_recs + LOCK_PAGE_BITMAP_MARGIN) / 8));
}
```

> **白话翻译**：位图开多大：按「页上现有记录数 + 64 条安全余量」除以 8 取字节数——留余量是为了页里再插几十条记录也不用给锁扩容。

**内存分配**：`lock_t` 及其 bitmap 从**所属事务的堆**上分配（[lock0lock.cc:1078-1085](storage/innobase/lock/lock0lock.cc#L1078-L1085)）：

```cpp
// [lock0lock.cc:1078-1085] 节选
lock_t *lock_alloc_from_heap(mem_heap_t *heap, size_t bitmap_bytes) {
  const size_t n_bytes = sizeof(lock_t) + bitmap_bytes;
  ...
  auto ptr = mem_heap_alloc(heap, n_bytes);
  ...
  return reinterpret_cast<lock_t *>(ptr);
}
```

> **白话翻译**：`lock_alloc_from_heap`：从事务的 `lock_heap` 上申请 `sizeof(lock_t) + bitmap 字节数` 的连续内存——票面和位图一次性分配好。

`n_bits` 的计算与 bit 操作见 `lock0priv.ic`：`lock_rec_get_n_bits()`（[lock0priv.ic:61-64](storage/innobase/include/lock0priv.ic#L61-L64)）、`lock_rec_set_nth_bit()`（[lock0priv.ic:66-74](storage/innobase/include/lock0priv.ic#L66-L74)，同时把 `trx->lock.n_rec_locks` 原子加一）、`lock_rec_get_nth_bit()`（[lock0priv.ic:80-92](storage/innobase/include/lock0priv.ic#L80-L92)）。

> **为什么一个 lock_t 能锁多个 heap_no？** 这是由 `RecLock::lock_alloc()` 实现的：`rec_lock.n_bits = 8 * size`，并把 `rec_id.m_heap_no` 对应的位先置 1（[lock0lock.cc:1127-1173](storage/innobase/lock/lock0lock.cc#L1127-L1173)）。后续同一事务、同一 Page、相同 `type_mode` 的记录加锁请求，只要命中已有 `lock_t`（Fast 路径或 `lock_rec_add_to_queue()` 复用），**只需再置一个位**。

**例子：一张锁票勾多个名字**

假设 `t1` 的 `idx_k1` 某一页上有 4 条记录，heap_no 依次是 2、3、4、5（对应 `(10,2)`、`(10,5)`、`(18,4)`、`(30,8)`）。事务 T 的一次范围锁把前三条都锁住，它只需要**一个** `lock_t`：

```text
lock_t:  trx = T,  index = idx_k1,  rec_lock.page_id = (space, page_no)
         type_mode = LOCK_REC | LOCK_X | LOCK_ORDINARY
bitmap:  bit0=0  bit1=0  bit2=1  bit3=1  bit4=1  bit5=0  ...（尾部还有 64 位安全余量）
                          ▲       ▲       ▲
                     (10,2)  (10,5)  (18,4)
```

> **白话翻译**：接着 5.2 节的例子：一个 `lock_t` 的位图里第 2、3、4 位是 1（分别代表 `(10,2)`、`(10,5)`、`(18,4)` 三条记录被同一把锁覆盖）——所以「锁住 3 行」不等于「建了 3 个锁对象」。

之后 T 若再锁上第 4 条 `(30,8)`，只要把 bit5 也置 1——**锁对象数量不变，改的只是位图**。所以 `performance_schema.data_locks` 里看到的每一行锁记录，背后很可能只是同一个 `lock_t` 的不同 bitmap 位。

### 5.3 全局 lock_sys 与 rec_hash

`lock_t` 有两个「归属」：一头拴在**事务**身上（通过 `trx_locks` 串到 `trx->lock.trx_locks` 链表，方便提交时一次性释放），另一头挂在**全局锁仓库**里（方便别人按页查找冲突）。

这间「仓库」就是全局结构 `lock_sys_t`（单例 `lock_sys`，[lock0lock.h:1190](storage/innobase/include/lock0lock.h#L1190)）：

```cpp
// [lock0lock.h:1081-1113] 节选
struct lock_sys_t {
  /** The latches protecting queues of record and table locks */
  locksys::Latches latches;

  /** The hash table of the record (LOCK_REC) locks, except for predicate
  (LOCK_PREDICATE) and predicate page (LOCK_PRD_PAGE) locks */
  Locks_hashtable rec_hash;

  /** The hash table of predicate (LOCK_PREDICATE) locks */
  Locks_hashtable prdt_hash;
  /** The hash table of the predicate page (LOCK_PRD_PAGE) locks */
  Locks_hashtable prdt_page_hash;
  ...
  /** The mutex protecting the next two fields */
  Lock_mutex wait_mutex;

  /** Array of user threads suspended while waiting for locks within InnoDB. */
  srv_slot_t *waiting_threads;
  /** The highest slot ever used in the waiting_threads array. */
  srv_slot_t *last_slot;
  ...
  os_event_t timeout_event;
  ...
};
```

> **白话翻译**：全局锁仓库 `lock_sys_t` 的字段：`latches`（分片 latch）、`rec_hash`（记录锁哈希表，即 Lock Table）、谓词锁的两张哈希表、`wait_mutex` + `waiting_threads`（等待线程的槽位数组）、`timeout_event`（唤醒后台线程的事件）。

（字段 `latches` 与 `rec_hash` 类型在 trunk 已经不是 8.0 的「大 mutex + 裸 hash table」，详见 [5.6](#56-trunk-的并发保护分片-latch)。）

**`rec_hash` 就是原文所说的 Lock Table**，类型为 `Locks_hashtable`（[lock0lock.h:1031-1079](storage/innobase/include/lock0lock.h#L1031-L1079)）：

- 哈希键是 `lock_rec_hash_value(page_id) = page_id.hash()`（[lock0lock.ic:47-49](storage/innobase/include/lock0lock.ic#L47-L49)），即**只按（Space ID, Page No）做哈希，不含 heap_no**。同一个 Page 上所有记录的锁都串在同一个 cell 的链表上——这与原文一致：控制哈希表元素数量，代价是冲突判断时可能要遍历较长链表；
- 冲突用**单链表**解决（链表指针就是 `lock_t::hash`）；`Locks_hashtable` 还维护 `cells_in_use` 位图，便于快速跳过空 cell（[lock0lock.h:1032-1036](storage/innobase/include/lock0lock.h#L1032-L1036)）；
- 链表遍历的封装：`find_on_record(RecID, f)`（[lock0priv.h:1156-1162](storage/innobase/include/lock0priv.h#L1156-L1162)）在 cell 内逐锁检查 `rec_id.matches(lock)`（先比较 page_id 与 heap_no 位图）再调用谓词 `f`；`f` 返回 true 即停止并返回该锁。`find_on_page()`、`find_on_block()` 同理；
- `Locks_hashtable` 的四个基本操作（[lock0lock.cc:369-430](storage/innobase/lock/lock0lock.cc#L369-L430)）：`append`（挂 cell 尾）、`prepend`（挂 cell 头）、`erase`、`move_to_front`。

```mermaid
flowchart LR
    subgraph TRX["trx_t（事务 T3）"]
      TL["lock.trx_locks 链表"]
    end
    subgraph LS["lock_sys_t（全局锁仓库）"]
      RH["rec_hash：Locks_hashtable"]
      CELL["cell[hash(space, page)] 单链表"]
      RH --> CELL
    end
    L1["lock_t：page P1，X | ORDINARY，bitmap ..."]

    L1 -- "trx_locks 指针" --> TL
    L1 -- "hash 指针" --> CELL
    L1 -- "index" --> IDX["dict_index_t"]
    L1 -- "type_mode" --> TM["32-bit 标志"]
    subgraph BM["lock_t 尾部紧邻的 bitmap"]
      BITS["heap_no 位：0 0 0 1 0 0 0 1 ..."]
    end
    L1 --> BM

    classDef trx fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    classDef sys fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    classDef lock fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    classDef meta fill:#FFF8E1,stroke:#F9A825,stroke-width:1px,color:#795548
    classDef bits fill:#FFF3E0,stroke:#EF6C00,stroke-width:1px,color:#E65100
    class TL trx
    class RH,CELL sys
    class L1 lock
    class IDX,TM meta
    class BITS bits
    style TRX fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
    style LS fill:#F6FBF6,stroke:#A5D6A7,stroke-dasharray:4 3
    style BM fill:#FFFAF0,stroke:#FFCC80,stroke-dasharray:4 3
```

**与原文的差异**：原文（8.0）描述「新锁通过 `lock_add` 加入到事务 `trx_locks` 链表末尾以及 rec_hash 对应 cell 链表的末尾」。在 trunk 中：

- `RecLock::lock_add()`（[lock0lock.cc:1232-1265](storage/innobase/lock/lock0lock.cc#L1232-L1265)）根据是否 `LOCK_WAIT` 决定：
  - **GRANTED** 锁 → `lock_rec_insert_to_granted()` → `lock_hash.prepend()`（**插到 cell 头部**）；
  - **WAITING** 锁 → `lock_rec_insert_to_waiting()` → `lock_hash.append()`（**插到 cell 尾部**）；
- 这样保证同一个队列里**已授予的锁一定排在等待锁之前**（`lock_rec_has_expl()` 注释 [lock0lock.cc:786-797](storage/innobase/lock/lock0lock.cc#L786-L797)），扫队列时遇到第一个 WAITING 锁即可停止；
- 等待锁被授予后，`lock_rec_grant_by_heap_no()` 会调用 `lock_rec_move_granted_to_front()`（`move_to_front`）把它移到 cell 头部，维持「granted 在前、waiting 在后」的不变式（[lock0lock.cc:2206-2211](storage/innobase/lock/lock0lock.cc#L2206-L2211)）。

`lock_sys_create()`（[lock0lock.cc:290-313](storage/innobase/lock/lock0lock.cc#L290-L313)）在数据库启动时调用（[srv0start.cc:1623](storage/innobase/srv/srv0start.cc#L1623)，参数为 `srv_lock_table_size`），一次性分配 `waiting_threads` 数组（大小 `srv_max_n_threads`）并初始化 `wait_mutex` 与 `timeout_event`。

### 5.4 trx_locks 与 lock 对象生命周期

> **生命周期一句话**：事务出生时先发 8 个空的「锁票名额」（缓存池）；用的时候优先从池里拿，不够再向事务的 `lock_heap` 借；事务结束时把票一张张从账本上撕掉（撕的时候顺手叫号），最后把整本记事本一次清空。

事务侧的相关结构在 `trx_lock_t`（[trx0trx.h:396-573](storage/innobase/include/trx0trx.h#L396-L573)）：

```cpp
// [trx0trx.h:506-553] 节选
  /** Pre-allocated record locks. Protected by trx->mutex. */
  lock_pool_t rec_pool;
  /** Pre-allocated table locks. Protected by trx->mutex. */
  lock_pool_t table_pool;
  /** Next free record lock in pool. */
  ulint rec_cached;
  ulint table_cached;
  /** Memory heap for trx_locks. Protected by trx->mutex */
  mem_heap_t *lock_heap;
  /** Locks requested by the transaction.
  It is sorted so that LOCK_TABLE locks are before LOCK_REC locks. */
  trx_lock_list_t trx_locks;
  ...
  /** Number of rec locks in this trx. */
  std::atomic<ulint> n_rec_locks;
  ...
  /** Weight of the waiting transaction used for scheduling. */
  std::atomic<trx_schedule_weight_t> schedule_weight;
```

> **白话翻译**：事务侧的锁工具箱：`rec_pool` / `table_pool` 各 8 个预分配锁（缓存池）、`lock_heap` 备用堆、`trx_locks` 本事务锁链表（表锁在前、记录锁在后）、`n_rec_locks` 计数、`schedule_weight` 用于 CATS 调度。

生命周期要点：

1. **初始化缓存池**：事务对象创建时 `lock_trx_alloc_locks()`（[lock0lock.cc:6153-6178](storage/innobase/lock/lock0lock.cc#L6153-L6178)）一次性 malloc 一块内存，切成 `REC_LOCK_CACHE = 8` 个记录锁（每个 `REC_LOCK_SIZE = sizeof(ib_lock_t) + 256` 字节）和 `TABLE_LOCK_CACHE = 8` 个表锁放进 `rec_pool` / `table_pool`（常量见 [lock0lock.cc:75-84](storage/innobase/lock/lock0lock.cc#L75-L84)）；
2. **分配**：`RecLock::lock_alloc()`（[lock0lock.cc:1127-1173](storage/innobase/lock/lock0lock.cc#L1127-L1173)）：

```cpp
// [lock0lock.cc:1134-1142] 节选
  if (trx->lock.rec_cached >= trx->lock.rec_pool.size() ||
      sizeof(*lock) + size > REC_LOCK_SIZE) {
    lock = lock_alloc_from_heap(trx->lock.lock_heap, size);
  } else {
    lock = trx->lock.rec_pool[trx->lock.rec_cached];
    ++trx->lock.rec_cached;
  }
```

> **白话翻译**：分配锁时的二选一：缓存池里还有名额（且这把锁不大）就复用 `rec_pool` 里的；否则向 `lock_heap` 借新内存。

3. **挂链**：`locksys::add_to_trx_locks()`（[lock0lock.cc:1207-1216](storage/innobase/lock/lock0lock.cc#L1207-L1216)）——记录锁 `UT_LIST_ADD_LAST`、表锁 `UT_LIST_ADD_FIRST`，保证 `trx_locks` 中**表锁在前、记录锁在后**；`lock_add()` 同时递增 `trx->lock.trx_locks_version`（供并发遍历做一致性校验），并把锁插入 `rec_hash`；若是 WAITING 则 `lock_set_lock_and_trx_wait()` 置 `LOCK_WAIT` 并回填 `trx->lock.wait_lock`（[lock0lock.cc:470-479](storage/innobase/lock/lock0lock.cc#L470-L479)）。
4. **表锁**：`lock_table_create()`（[lock0lock.cc:3231-3290](storage/innobase/lock/lock0lock.cc#L3231-L3290)）同样优先复用 `trx->lock.table_pool`，并挂到 `dict_table_t::locks` 链表（[dict0mem.h:2444-2447](storage/innobase/include/dict0mem.h#L2444-L2447)），同时维护 `table->count_by_mode[]` 计数（用于快速判断 IS/IX 是否可能等待，见 `lock_table_has_to_wait_in_queue()` [lock0lock.cc:3640-3683](storage/innobase/lock/lock0lock.cc#L3640-L3683)）。
5. **一次性释放**：事务结束在 `lock_trx_release_locks()` 中逐个把锁从 `trx_locks` 与 `rec_hash` 摘除，**最后直接 `mem_heap_empty(trx->lock.lock_heap)`** 一次性回收全部 `lock_t` 内存，并把 `n_rec_locks` 清零（[lock0lock.cc:5843-5850](storage/innobase/lock/lock0lock.cc#L5843-L5850)）：
   - 来自 `rec_pool` 的 8 个缓存锁不需要释放（事务销毁时统一 free）；
   - 不用逐个 free，效率高。

### 5.5 表锁与意向锁（简）

> **一句话**：普通 DML 对表只挂「意向牌」（`IS`/`IX`），意思是「我要动这张表里的某些行」，互相之间不阻塞；真正互斥的表级 `S`/`X` 锁只会出现在 `LOCK TABLES`、DDL 这类显式锁表场景。

原文只简单提到「表锁在 InnoDB 中也是相同的一套维护方式」，这里补充对应源码：

- **表锁模式**：`LOCK_IS`、`LOCK_IX`（正常 DML：加锁读/写先由 `lock_table()` 加 `IS`/`IX`，见 [row0sel.cc:4851-4853](storage/innobase/row/row0sel.cc#L4851-L4853)），`LOCK_S`/`LOCK_X`（`LOCK TABLES` 等场景），`LOCK_AUTO_INC`（自增计数器锁）。兼容矩阵见 [lock0priv.h:578-598](storage/innobase/include/lock0priv.h#L578-L598)；
- **入口**：`lock_table()`（[lock0lock.cc:3519](storage/innobase/lock/lock0lock.cc#L3519)），内部复用 `lock_table_has()` 检查是否已持有同等或更强锁；冲突则 `lock_table_enqueue_waiting()`（[lock0lock.cc:3423](storage/innobase/lock/lock0lock.cc#L3423)）；
- **存储**：表锁对象同样挂在事务 `trx_locks` 里（位于记录锁之前），并挂在 `dict_table_t::locks` 上；
- **等待判断**：`lock_table_has_to_wait_in_queue()`（[lock0lock.cc:3640-3683](storage/innobase/lock/lock0lock.cc#L3640-L3683)）与记录锁共享 `lock_has_to_wait()` 的 `LOCK_TABLE` 分支：`trx 不同 且 模式不兼容`（[lock0lock.cc:649-663](storage/innobase/lock/lock0lock.cc#L649-L663)）；
- 普通 DML 的意向锁几乎不会互相阻塞，只有和 `LOCK_S`/`LOCK_X` 表锁（DDL/`LOCK TABLES`）冲突。

### 5.6 trunk 的并发保护：分片 Latch

> **打个比方**：原文说「动锁表要拿 Lock Sys 大 Mutex」。trunk 把这一把大锁拆成了**分片锁**——像银行把 1 个窗口拆成 512 个窗口：日常加锁/查锁只排自己那一个小窗口的队；只有极少数「查全账」的操作才需要「全场暂停」（X 锁全局 latch）。

原文（8.0）写「调整一定要持有 Lock Sys 的大 Mutex」。**本仓库已经不再使用单个 `lock_sys->mutex`**，而是 `locksys::Latches`（[lock0latches.h:50-104](storage/innobase/include/lock0latches.h#L50-L104)）：

```mermaid
flowchart TB
    G(["global_latch（Sharded_rw_lock）<br/>日常：S 锁；停全场：X 锁"])

    subgraph TS["table shards：512 个 Padded_mutex"]
      direction LR
      T1["table shard 0"] ~~~ T2["..."] ~~~ T3["table shard 511"]
    end
    subgraph PS["page shards：512 个 Padded_mutex"]
      direction LR
      P1["page shard 0"] ~~~ P2["..."] ~~~ P3["page shard 511"]
    end

    G --> TS
    G --> PS

    S1(["Shard_latch_guard{page_id}"]) -->|"① S-latch global_latch<br/>② 按 cell_id % 512 取对应 shard mutex"| PS
    S2(["Global_exclusive_latch_guard"]) -->|"X-latch 整个 global_latch<br/>（验证、死锁确认、resize 等「停全场」操作）"| G

    classDef global fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    classDef shard fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    classDef guard fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    class G global
    class T1,T2,T3,P1,P2,P3 shard
    class S1,S2 guard
    style TS fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
    style PS fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
```

- `SHARDS_COUNT = 512`（[lock0latches.h:165](storage/innobase/include/lock0latches.h#L165)）；分片选择按**哈希 cell_id % 512**，保证「落在同一哈希 cell 的队列由同一把 shard mutex 保护」（[lock0latches.cc:44-50](storage/innobase/lock/lock0latches.cc#L44-L50)）；
- 常规操作（如给一条记录加锁）只用 `locksys::Shard_latch_guard guard{UT_LOCATION_HERE, page_id}`（[lock0guards.h:118-131](storage/innobase/include/lock0guards.h#L118-L131)）锁一个/两个 shard；
- 需要「全局视角」的少数操作（validate、死锁确认、resize、释放事务全部锁的回退路径等）使用 `Global_exclusive_latch_guard`（[lock0guards.h:40-44](storage/innobase/include/lock0guards.h#L40-L44)）；
- 锁与 `trx->mutex` 的加锁顺序：**先拿 lock_sys 的 latch（shard/global），再拿 `trx->mutex`**（大量 `ut_ad(trx_mutex_own(...))` 与 `lock_sys` 注释可证，如 [lock0lock.cc:4103-4131](storage/innobase/lock/lock0lock.cc#L4103-L4131)）。

> **白话小结**：一把锁 = 一张**锁票**（`lock_t`），背面拖着一串 bitmap 当**点名册**（同页同事务同类型的行勾在一张票上）；票一头拴在事务的 `trx_locks` 上，一头挂在全局 `lock_sys->rec_hash` 的「按页号分格」队列里。trunk 把原来的一把大锁换成了 **512 个分片小锁**，日常加锁只排自己那一个小窗口的队。

---

## 6. Lock 的申请与等待

**一句话理解**：加锁的流程像去网红店占座——

1. **先走快通道**（`lock_rec_lock_fast`）：页上没人、或只有自己那一把同类型的锁 → 直接坐下（置位）；
2. 快通道不行 → **慢通道**（`lock_rec_lock_slow`）：先看自己是不是已经有座了，再问「现在有冲突吗」；
3. 有冲突 → **登记排队**（`add_to_waitq`）→ **拿号睡觉**（`lock_wait_suspend_thread`）→ 前面的人走了被叫醒（`lock_grant`）。

### 6.1 lock_rec_lock：Fast 与 Slow 路径

大多数记录锁请求最终都会进入 **`lock_rec_lock()`**（[lock0lock.cc:1849-1879](storage/innobase/lock/lock0lock.cc#L1849-L1879)）。它像「快速通道 + 人工窗口」：先试快路径，不行再转慢路径：

```cpp
// [lock0lock.cc:1866-1878] 节选
/* We try a simplified and faster subroutine for the most common cases */
switch (lock_rec_lock_fast(impl, mode, block, heap_no, index, thr)) {
  case LOCK_REC_SUCCESS:
    return (DB_SUCCESS);
  case LOCK_REC_SUCCESS_CREATED:
    return (DB_SUCCESS_LOCKED_REC);
  case LOCK_REC_FAIL:
    return (
        lock_rec_lock_slow(impl, sel_mode, mode, block, heap_no, index, thr));
  default:
    ut_error;
}
```

> **白话翻译**：`lock_rec_lock` 的分发器：先调 `lock_rec_lock_fast`；成功就返回 `DB_SUCCESS`（已有锁/隐式锁）或 `DB_SUCCESS_LOCKED_REC`（新建或新置位）；返回 `LOCK_REC_FAIL` 才转 `lock_rec_lock_slow`。

#### Fast 路径：`lock_rec_lock_fast()`（[lock0lock.cc:1602-1678](storage/innobase/lock/lock0lock.cc#L1602-L1678)）

快路径处理「最简单、不需要查冲突、但最常见」的情况——像扫码进站，不查冲突：

1. 找到该 Page 上的**第一把锁**（`lock_sys->rec_hash.find_on_block(block, ...)`，[lock0lock.cc:1631-1639](storage/innobase/lock/lock0lock.cc#L1631-L1639)）；
2. **Page 上没有任何锁**：若 `!impl`，直接 `RecLock::create()` 新建一把锁并返回 `LOCK_REC_SUCCESS_CREATED`；若 `impl == true` 则返回 `LOCK_REC_SUCCESS`（连显式锁都不建）；
3. **Page 上只有一把锁，且属于当前事务、`type_mode` 相同、bitmap 足够长**：
   - 若 `impl == false`：如果该 `heap_no` 对应的位还没置位，就置位并返回 `LOCK_REC_SUCCESS_CREATED`（复用同一个 `lock_t`，仅多置一个 bit）；
   - 否则返回 `LOCK_REC_SUCCESS`；
4. 其它情况（Page 上有多把锁 / 属于其他事务 / 类型不同 / bitmap 不够长）返回 `LOCK_REC_FAIL`，进入 Slow 路径。

> 注意 Fast 路径**完全不检查隐式锁**，只看显式锁；隐式锁的转换发生在调用 `lock_rec_lock()` 之前（或者在 `lock_rec_lock_slow()` 之前由 `lock_rec_convert_impl_to_expl()` 完成，见第 9 章）。

#### Slow 路径：`lock_rec_lock_slow()`（[lock0lock.cc:1734-1829](storage/innobase/lock/lock0lock.cc#L1734-L1829)）

**慢路径**是 InnoDB 加锁的核心，可以记住三个动作：**查自己 → 查别人 → 要么加、要么等**。下面分四步看：

**Step 1：先看自己是否已经持有足够的锁**（[lock0lock.cc:1756-1791](storage/innobase/lock/lock0lock.cc#L1756-L1791)）

```cpp
// [lock0lock.cc:1772-1791] 节选
auto checked_mode =
    (heap_no != PAGE_HEAP_NO_SUPREMUM && lock_mode_is_next_key_lock(mode))
        ? mode | LOCK_REC_NOT_GAP
        : mode;

const auto *held_lock = lock_rec_has_expl(checked_mode, block, heap_no, trx);

if (held_lock != nullptr) {
  if (checked_mode == mode) {
    /* 已经持有强于或等于所需模式的锁：什么都不用做 */
    return (DB_SUCCESS);
  }
  /* 需要的是 Next Key Lock，但已有一把 Record Lock：
     只需补一个 GAP 锁即可（"锁拆分"启发式，见 lock_reuse_for_next_key_lock） */
  ut_ad(!impl);
  lock_reuse_for_next_key_lock(held_lock, mode, block, heap_no, index, trx);
  return (DB_SUCCESS);
}
```

> **白话翻译**：慢路径第一步「查自己」：对非 supremum 的 Next Key 请求，先降级查「自己是不是已经有 Record Lock 了」（`checked_mode = mode | LOCK_REC_NOT_GAP`）；有的话——要么够用直接返回，要么只差一个 gap，补一把 `LOCK_GAP` 即可（`lock_reuse_for_next_key_lock`）。

- `lock_rec_has_expl()`（[lock0lock.cc:768-798](storage/innobase/lock/lock0lock.cc#L768-L798)）在 `rec_hash` 中找「本事务持有的、模式强于或等于 `precise_mode` 的显式锁」，遇到第一个 WAITING 锁就停止（因为 granted 都在 waiting 前）；
- 经典的 **Next Key Lock 拆分**：Next Key Lock ≈ Record Lock + Gap Lock。若事务已持有该记录的 `REC_NOT_GAP` 锁，则只需再补一个 `LOCK_GAP` 锁即可满足 Next Key Lock（`lock_reuse_for_next_key_lock()`，[lock0lock.cc:1693-1716](storage/innobase/lock/lock0lock.cc#L1693-L1716)）；反过来（已有 GAP 再补 Record Lock）没有收益，因为若 Next Key Lock 要等待，一定是和某个记录锁冲突，GAP 锁之间互相兼容，缩小请求不会让冲突消失。

**Step 2：冲突判断**（[lock0lock.cc:1792-1818](storage/innobase/lock/lock0lock.cc#L1792-L1818)）

```cpp
// [lock0lock.cc:1792-1816] 节选
const auto conflicting =
    lock_rec_other_has_conflicting(mode, block, heap_no, trx);

if (conflicting.wait_for != nullptr) {
  switch (sel_mode) {
    case SELECT_SKIP_LOCKED:
      return (DB_SKIP_LOCKED);       /* SKIP LOCKED / semi-consistent read */
    case SELECT_NOWAIT:
      return (DB_LOCK_NOWAIT);       /* NOWAIT */
    case SELECT_ORDINARY:
      RecLock rec_lock(thr, index, block, heap_no, mode);
      trx_mutex_enter(trx);
      dberr_t err = rec_lock.add_to_waitq(conflicting.wait_for);
      trx_mutex_exit(trx);
      return (err);                  /* DB_LOCK_WAIT / DB_DEADLOCK / DB_SUCCESS_LOCKED_REC */
  }
}
```

> **白话翻译**：慢路径第二步「查别人」：`lock_rec_other_has_conflicting` 找到第一个冲突锁后，按 `sel_mode` 处理——`SKIP LOCKED` 返回 `DB_SKIP_LOCKED`、`NOWAIT` 返回 `DB_LOCK_NOWAIT`、普通模式则 `RecLock::add_to_waitq(wait_for)` 入队等待。

**Step 3 / 4：无冲突时**（[lock0lock.cc:1819-1828](storage/innobase/lock/lock0lock.cc#L1819-L1828)）：

```cpp
// [lock0lock.cc:1819-1828] 节选
/* 如果之前使用启发式 bypass 了某个等待锁，为便于跟踪等待关系，优先建显式锁 */
if (!impl || conflicting.bypassed) {
  lock_rec_add_to_queue(LOCK_REC | mode, block, heap_no, index, trx);
  return (DB_SUCCESS_LOCKED_REC);
}
return (DB_SUCCESS);  /* impl == true 且无冲突：不建显式锁，靠隐式锁 */
```

> **白话翻译**：慢路径收尾：无冲突时——`impl == false`（读/加锁读）就建显式锁返回 `DB_SUCCESS_LOCKED_REC`；`impl == true`（修改/插入）且没有 bypass 任何等待锁，就什么都不建、返回 `DB_SUCCESS`（靠记录上的事务号当隐式锁）。

`sel_mode`（[lock0types.h:47-51](storage/innobase/include/lock0types.h#L47-L51)）对应 `SELECT ... SKIP LOCKED` / `NOWAIT`；semi-consistent read 也用 `SELECT_SKIP_LOCKED` 走这里（[row0sel.cc:5252-5260](storage/innobase/row/row0sel.cc#L5252-L5260)）。

**上手例子：NOWAIT 与 SKIP LOCKED**

```sql
-- T1 先占住 id=2：
BEGIN; UPDATE t1 SET content='x' WHERE id=2;      -- 持 X 锁，不提交

-- T2：不想等，撞上锁立刻报错
SELECT * FROM t1 WHERE id=2 FOR UPDATE NOWAIT;
-- ERROR 3572 (HY000): Statement aborted because lock(s) could not be acquired
-- immediately and NOWAIT is set.

-- T3：不想等，直接跳过被锁住的行
SELECT * FROM t1 WHERE id=2 FOR UPDATE SKIP LOCKED;
-- 返回空集（这一行被跳过）

-- T1 COMMIT 之后，NOWAIT / SKIP LOCKED 就能正常拿到锁了
```

两者在 `lock_rec_lock_slow()` 里分别对应：`sel_mode == SELECT_NOWAIT` → 返回 `DB_LOCK_NOWAIT`；`SELECT_SKIP_LOCKED` → 返回 `DB_SKIP_LOCKED`（[lock0lock.cc:1796-1801](storage/innobase/lock/lock0lock.cc#L1796-L1801)）。注意它们**不会入队等待**——「不想等」的请求直接带错误返回。

### 6.2 冲突判断：lock_rec_other_has_conflicting

**这一步在问：「我要的锁，和队列里已有的锁打不打架？」** 调用链是 `lock_rec_other_has_conflicting()` → 对队列里每把锁调用 `rec_lock_check_conflict()`。后者返回三态：`NO_CONFLICT`（放行）、`HAS_TO_WAIT`（排队）、`CAN_BYPASS`（可以绕过某个等待锁）。

原文（8.0）直接调用 `lock_rec_has_to_wait(trx, mode, lock2)` 判断「是否冲突」。trunk 把这一逻辑重构为：

```cpp
// [lock0lock.cc:888-910] 节选
static locksys::Conflicting lock_rec_other_has_conflicting(
    ulint mode, const buf_block_t *block, ulint heap_no, const trx_t *trx) {
  ...
  bool bypassed{false};
  RecID rec_id{block, heap_no};
  const bool is_supremum = rec_id.is_supremum();
  locksys::Trx_locks_cache trx_locks_cache{};
  const lock_t *wait_for =
      lock_sys->rec_hash.find_on_record(rec_id, [&](const lock_t *lock) {
        const auto conflict = locksys::rec_lock_check_conflict(
            trx, mode, lock, is_supremum, trx_locks_cache);
        if (conflict == locksys::Conflict::CAN_BYPASS) {
          bypassed = true;
        }
        return conflict == locksys::Conflict::HAS_TO_WAIT;
      });
  return {wait_for, bypassed};
}
```

> **白话翻译**：冲突扫描器：在 `rec_hash` 里遍历该记录上的所有锁，对每把调 `rec_lock_check_conflict()`；碰到第一个 `HAS_TO_WAIT` 就把它作为 `wait_for` 返回；途中遇到 `CAN_BYPASS` 就记下 `bypassed = true`。

- `find_on_record()` 从 cell 头沿链表遍历所有「在该记录上置位」的 `lock_t`，对每个调用 `rec_lock_check_conflict()`；一旦返回 `HAS_TO_WAIT` 就把该锁作为 `wait_for` 返回（**第一个**冲突锁决定等待对象/等待图边）；
- 返回值是 `locksys::Conflicting{wait_for, bypassed}`（[lock0lock.cc:869-876](storage/innobase/lock/lock0lock.cc#L869-L876)）；
- `rec_lock_check_conflict()`（[lock0lock.cc:539-630](storage/innobase/lock/lock0lock.cc#L539-L630)）返回三态 `Conflict::{HAS_TO_WAIT, NO_CONFLICT, CAN_BYPASS}`（[lock0lock.cc:511-515](storage/innobase/lock/lock0lock.cc#L511-L515)）：

```cpp
// [lock0lock.cc:539-630] 节选（有省略）：rec_lock_check_conflict 的判定顺序
if (trx == lock2->trx ||
    lock_mode_compatible(static_cast<lock_mode>(LOCK_MODE_MASK & type_mode),
                         lock_get_mode(lock2))) {
  return Conflict::NO_CONFLICT;                 // 同事务 或 模式兼容
}

const bool is_hp = trx_is_high_priority(trx);
/* 高优先级事务可以无视 非高优先级事务的 WAITING 锁 */
if (is_hp && lock2->is_waiting() && !trx_is_high_priority(lock2->trx)) {
  return Conflict::NO_CONFLICT;
}

/* Gap 类型锁（不含 INSERT_INTENTION）不与任何锁冲突：不同事务可在同一 gap 上
   同时持有冲突模式的 gap 锁 */
if ((lock_is_on_supremum || (type_mode & LOCK_GAP)) &&
    !(type_mode & LOCK_INSERT_INTENTION)) {
  return Conflict::NO_CONFLICT;
}

/* 非插入意向的锁请求（ORDINARY / REC_NOT_GAP）不必等待已有的 gap 锁 */
if (!(type_mode & LOCK_INSERT_INTENTION) && lock_rec_get_gap(lock2)) {
  return Conflict::NO_CONFLICT;
}

/* 请求 gap 锁不必等待已有的 LOCK_REC_NOT_GAP 锁 */
if ((type_mode & LOCK_GAP) && lock_rec_get_rec_not_gap(lock2)) {
  return Conflict::NO_CONFLICT;
}

/* 任何请求都不必等待 INSERT_INTENTION 锁（插入意向锁互不干扰） */
if (lock_rec_get_insert_intention(lock2)) {
  return Conflict::NO_CONFLICT;
}

/* 新增：X 等待锁不能越过已授予的阻塞者 */
if (!(type_mode & LOCK_INSERT_INTENTION) && lock2->is_waiting() &&
    lock2->mode() == LOCK_X && (type_mode & LOCK_MODE_MASK) == LOCK_X) {
  if (trx_locks_cache.has_granted_blocker(trx, lock2)) {
    return Conflict::CAN_BYPASS;
  }
}
return Conflict::HAS_TO_WAIT;
```

> **白话翻译**：`rec_lock_check_conflict` 的判定顺序（像一道闯关题）：同事务或模式兼容 → 放行；HP 遇非 HP 的等待锁 → 放行；Gap 锁不冲突；非插入意向不等 gap 锁；gap 请求不等 `REC_NOT_GAP`；谁都不等插入意向锁；X 等 X 时若自己已有 granted 阻塞者可 `CAN_BYPASS`；以上都不是 → `HAS_TO_WAIT`。

`CAN_BYPASS` 的含义（与原文/8.0 的差异点之一）：当队列里有另一个事务的 **X 等待锁**时，本事务若已有一把**已授予的、足以阻塞该等待锁**的锁（由 `Trx_locks_cache::has_granted_blocker()` 用 `lock_rec_has_expl(LOCK_S|LOCK_REC_NOT_GAP, ...)` 缓存判定，[lock0lock.cc:804-832](storage/innobase/lock/lock0lock.cc#L804-L832)），可以**直接绕过**该等待锁继续加锁（`lock_rec_lock_slow()` 随后为此场景强制创建显式锁以便跟踪等待关系，[lock0lock.cc:1819-1827](storage/innobase/lock/lock0lock.cc#L1819-L1827)）。

### 6.3 冲突判定规则与矩阵

先给一句口诀：**S 和 S 是朋友，X 和谁都是敌人；Gap 之间互不冲突，Insert Intention 只跟 Gap 过不去。** 把原文给出的两张冲突表与源码逐条对应：

**（1）锁模式兼容性**：对记录锁只有 `LOCK_S` 与 `LOCK_X`（[lock0priv.h:578-598](storage/innobase/include/lock0priv.h#L578-L598) 的 `lock_compatibility_matrix`；`lock_mode_compatible()` 见 [lock0priv.ic:103-110](storage/innobase/include/lock0priv.ic#L103-L110)）：

| 新请求 \ 已有 | `LOCK_S` | `LOCK_X` |
| --- | --- | --- |
| `LOCK_S` | O（兼容） | X（互斥） |
| `LOCK_X` | X（互斥） | X（互斥） |

只有 S 与 S 相互兼容；兼容则直接 `NO_CONFLICT`，否则继续比较**锁类型**。

**（2）锁类型兼容性**（第一列是新来的请求，第一行是队列中已有的锁；由 `rec_lock_check_conflict()` 第 3–7 条规则实现）：

| 新请求 \ 已有 | Next Key（`ORDINARY`） | Gap（`LOCK_GAP`） | Gap + `INSERT_INTENTION` | Record（`REC_NOT_GAP`） |
| --- | --- | --- | --- | --- |
| Next Key（`ORDINARY`） | X | O | O | X |
| Gap（`LOCK_GAP`） | O | O | O | O |
| Gap + `INSERT_INTENTION` | X | X | O | O |
| Record（`REC_NOT_GAP`） | X | O | O | X |

原文对表格的解读（与源码规则一致）：

- **Next Key 与 Record 都对该 heap_no 上的记录有加锁需求**，因此它们互斥，四个角都是 X；
- **Gap 与 Next Key 里的「gap 保护部分」唯一作用是阻止后续插入**，而 gap 锁之间相互兼容（同一 gap 可同时存在多个 gap 锁），所以表中只有 `Gap + INSERT_INTENTION` 这一行的前两格是 X（插入意向锁要等已授予/等待中的 gap 保护，但普通 gap 锁本身不会冲突）；
- **`Gap + INSERT_INTENTION` 列全是 O**：它的唯一作用就是检查区间上是否有 gap 锁保护，一旦需要等待并入队后，对后续任何锁请求都没有影响。

补充 trunk 的两条额外规则：

- 高优先级事务（`trx_is_high_priority()`）面对**非高优先级**事务的 **WAITING** 锁时直接 `NO_CONFLICT`（可插队/绕过）；注意对**已授予**的锁不适用；
- `LOCK_INSERT_INTENTION` **不能越过同 heap_no 上的 WAITING Gap/Next-Key X 锁**：源码注释说明，如果允许越过，后续插入会把 gap 切分并复制该等待锁，违反「一个事务最多只有一个等待锁」的不变式（[lock0lock.cc:604-607](storage/innobase/lock/lock0lock.cc#L604-L607)）。

**小例子：拿源码规则判一判「谁等谁」**（都发生在同一条记录 `(10,2)` 上）

| 已授予的锁 | 新来的请求 | 结果 | 依据（`rec_lock_check_conflict` 里的哪条） |
| --- | --- | --- | --- |
| Next Key X | Gap X | 不冲突 | 「Gap 类型锁（不含插入意向）不与任何锁冲突」 |
| Gap X | Next Key X | 不冲突 | 「非插入意向请求不必等待已有 Gap 锁」 |
| Record X（`REC_NOT_GAP`） | Gap X | 不冲突 | 「请求 Gap 不必等待 `REC_NOT_GAP`」 |
| Gap X | Insert Intention X | **等待** | 「插入意向锁要等保护 gap 的锁」 |
| Record X | Record S | **等待** | 模式不兼容（X 与 S 互斥） |
| Record S | Record S | 不冲突 | S 与 S 兼容 |

### 6.4 入队：lock_rec_add_to_queue

> **一句话**：入队不是每次都新建 `lock_t`——如果同页上已经有自己同事务、同 `type_mode` 的票，就直接在它的 bitmap 上多勾一位（复用）；找不到同款票才新建一张，并按 granted（头插）/ waiting（尾插）挂进队列。

通过冲突判断后，`lock_rec_add_to_queue()`（[lock0lock.cc:1492-1592](storage/innobase/lock/lock0lock.cc#L1492-L1592)）负责把锁加进队列（不做冲突检查、不检测死锁）：

```cpp
// [lock0lock.cc:1518-1534] 节选
  type_mode |= LOCK_REC;

  /* If rec is the supremum record, then we can reset the gap bit, as
  all locks on the supremum are automatically of the gap type */
  if (heap_no == PAGE_HEAP_NO_SUPREMUM) {
    ut_ad(!(type_mode & LOCK_REC_NOT_GAP));
    type_mode &= ~(LOCK_GAP | LOCK_REC_NOT_GAP);
  }

  if (!(type_mode & LOCK_WAIT)) {
    /* Look for a similar record lock on the same page:
    if one is found we can just set the bit */
    ...
  }
```

> **白话翻译**：入队前的准备：补上 `LOCK_REC` 标志；如果目标是 supremum，把 `LOCK_GAP/REC_NOT_GAP` 位清掉（supremum 上的锁天生按 gap 处理，省一种类型）。

```cpp
// [lock0lock.cc:1534-1588] 节选（有省略）：尝试复用已有 lock_t
  if (!(type_mode & LOCK_WAIT)) {
    {
      bool found_waiter_before_lock = false;
      lock_t *lock =
          lock_hash_get(type_mode).find_on_block(block, [&](lock_t *lock) {
            if (lock->trx == trx && lock->type_mode == type_mode &&
                heap_no < lock_rec_get_n_bits(lock)) {
              return true;
            }
            if (lock->is_waiting()) {
              found_waiter_before_lock = true;
            }
            return false;
          });

      if (lock != nullptr) {
        if (!lock_rec_get_nth_bit(lock, heap_no)) {
          lock_rec_set_nth_bit(lock, heap_no);
          if (found_waiter_before_lock) {
            lock_rec_move_granted_to_front(lock, RecID{lock, heap_no});
          }
        }
        return;
      }
    }
  }

  RecLock rec_lock(index, block, heap_no, type_mode);
  ...
  rec_lock.create(trx);
```

> **白话翻译**：非等待请求先尝试「复用旧票」：在同一个 cell 里找同事务、`type_mode` 完全相同、位图装得下的 `lock_t`，找到就置位返回；如果发现它前面有等待锁（说明这把票是以前残留的），把它 `move_to_front` 挪回 granted 区。找不到才 `RecLock` 新建。

要点：

- 若请求是**非 WAITING** 且同 Page 上已有「同事务、`type_mode` 完全相同、bitmap 够长」的 `lock_t`，则直接置位复用；若该锁前面存在 WAITING 锁（说明它曾被部分释放、留在队列尾部），则把它 `move_to_front` 挪回 granted 区域（[lock0lock.cc:1553-1577](storage/innobase/lock/lock0lock.cc#L1553-L1577)）；
- 否则 `RecLock rec_lock(...)` + `create()`：`lock_alloc()` 分配/初始化 + `lock_add()` 挂入 `rec_hash`（granted 头插 / waiting 尾插）与 `trx_locks`；WAITING 时还会设置 `LOCK_WAIT`、`trx->lock.wait_lock`；
- `RecLock::lock_add()`（[lock0lock.cc:1232-1265](storage/innobase/lock/lock0lock.cc#L1232-L1265)）：

```cpp
// [lock0lock.cc:1239-1264] 节选
  bool wait = m_mode & LOCK_WAIT;
  auto &lock_hash = lock_hash_get(m_mode);
  lock->index->table->n_rec_locks.fetch_add(1, std::memory_order_relaxed);

  if (!wait) {
    lock_rec_insert_to_granted(lock_hash, lock, m_rec_id);   // prepend 到 cell 头
  } else {
    lock_rec_insert_to_waiting(lock_hash, lock, m_rec_id);   // append 到 cell 尾
  }
  ...
  locksys::add_to_trx_locks(lock);

  if (wait) {
    lock_set_lock_and_trx_wait(lock);
  }
```

> **白话翻译**：`lock_add()`：根据是否带 `LOCK_WAIT` 决定新票插哪里——**granted 头插（prepend）、waiting 尾插（append）**；然后挂到事务的 `trx_locks` 链表；如果是等待锁，再打上 `LOCK_WAIT` 并回填 `trx->lock.wait_lock`。

### 6.5 挂起与唤醒：add_to_waitq 到 lock_wait_suspend_thread

> **一句话**：这一小节就是「排队等号」的全过程——**入队 → 拿号 → 睡觉 → 被叫醒 / 超时 / 被请走**。

**（1）入等待队列：`RecLock::add_to_waitq()`**（[lock0lock.cc:1430-1463](storage/innobase/lock/lock0lock.cc#L1430-L1463)）

```cpp
// [lock0lock.cc:1441-1462] 节选
  if (m_trx->in_innodb & TRX_FORCE_ROLLBACK) {
    return (DB_DEADLOCK);
  }

  m_mode |= LOCK_WAIT;

  /* Do the preliminary checks, and set query thread state */
  prepare();

  /* Don't queue the lock to hash table, if high priority transaction. */
  lock_t *lock = create(m_trx, prdt);

  lock_create_wait_for_edge(lock, wait_for);

  ut_ad(lock_get_wait(lock));

  set_wait_state(lock);

  MONITOR_INC(MONITOR_LOCKREC_WAIT);

  return (DB_LOCK_WAIT);
```

> **白话翻译**：`add_to_waitq()` 的六步：事务被标记强制回滚就直接返回死锁；给模式加上 `LOCK_WAIT`；`prepare()` 自检；`create()` 建票入队；`lock_create_wait_for_edge()` 贴「我在等谁」便签；`set_wait_state()` 把线程挂起；返回 `DB_LOCK_WAIT`。

- `prepare()`（[lock0lock.cc:1091-1116](storage/innobase/lock/lock0lock.cc#L1091-L1116)）做前置检查（线程是否已被要求停止等）；
- `create()` → `lock_add()` 创建并以 **WAITING** 状态入队（`lock_rec_insert_to_waiting()` append 到 cell 尾）；源码注释仍保留着历史描述，但当前代码对所有事务（包括高优先级）都会入队；
- **`lock_create_wait_for_edge()`**（[lock0lock.cc:1391-1408](storage/innobase/lock/lock0lock.cc#L1391-L1408)）设置等待图边：`waiter->lock.blocking_trx.store(blocker)`（[6.6](#66-等待图边blocking_trx-的创建与更新)）；
- **`set_wait_state()`**（[lock0lock.cc:1413-1428](storage/innobase/lock/lock0lock.cc#L1413-L1428)）记录 `wait_started`，把 `trx->lock.que_state` 置为 `TRX_QUE_LOCK_WAIT`，并 `que_thr_stop(m_thr)` 让查询线程停下；
- 返回 `DB_LOCK_WAIT`，错误沿调用链（`*_check_and_lock()` → `sel_set_rec_lock()` / `row_ins_set_rec_lock()`）一路上抛，直到 SQL 层 `row_mysql_handle_errors()`。

**（2）挂起线程：`lock_wait_suspend_thread()`**（[lock0wait.cc:206-355](storage/innobase/lock/lock0wait.cc#L206-L355)）

`row_mysql_handle_errors()`（[row0mysql.cc:654-772](storage/innobase/row/row0mysql.cc#L654-L772)）在 `case DB_LOCK_WAIT` 分支（[row0mysql.cc:708-723](storage/innobase/row/row0mysql.cc#L708-L723)）：

```cpp
// [row0mysql.cc:708-723] 节选
    case DB_LOCK_WAIT:
      trx_kill_blocking(trx);                 /* 仅高优先级事务：先杀掉阻塞者 */
      DEBUG_SYNC_C("before_lock_wait_suspend");
      lock_wait_suspend_thread(thr);
      if (trx->error_state != DB_SUCCESS) {
        que_thr_stop_for_mysql(thr);
        goto handle_new_error;
      }
      *new_err = err;
      return (true);                          /* 正常唤醒：调用方重试 */
```

> **白话翻译**：SQL 层收到 `DB_LOCK_WAIT` 后：HP 事务先试着杀阻塞者；然后 `lock_wait_suspend_thread(thr)` 睡觉；醒来如果 `error_state` 不是成功（被选中 victim / 超时 / 被 kill），就跳到错误处理（回滚或报错）；否则返回 true 让上层**重试**这条语句。

`lock_wait_suspend_thread()` 的流程：

1. 若 `thr->state == QUE_THR_RUNNING`，说明锁已被释放或被选为死锁 victim，**无需挂起**，直接返回（[lock0wait.cc:228-244](storage/innobase/lock/lock0wait.cc#L228-L244)）；
2. 在 `lock_sys->waiting_threads` 数组中**预留一个 slot**（`lock_wait_table_reserve_slot()`，[lock0wait.cc:138-202](storage/innobase/lock/lock0wait.cc#L138-L202)）：记录 `thr`、`wait_timeout`（来自 `innodb_lock_wait_timeout`，[ha_innodb.cc:1117](storage/innobase/handler/ha_innodb.cc#L1117)、`thd_lock_wait_timeout()` [ha_innodb.cc:1990-1995](storage/innobase/handler/ha_innodb.cc#L1990-L1995)）、`reservation_no`，并调用 **`lock_wait_request_check_for_cycles()`**（[lock0wait.cc:204](storage/innobase/lock/lock0wait.cc#L204) → `lock_set_timeout_event()`）唤醒后台检测线程——此时等待图的节点才首次可见；
3. 必要时退出 InnoDB 并发控制（`srv_conc_force_exit_innodb`），然后 `os_event_wait(slot->event)` 睡眠（[lock0wait.cc:299](storage/innobase/lock/lock0wait.cc#L299)）；
4. 被唤醒后：统计等待时长、释放 slot；若 `trx->error_state == DB_DEADLOCK`（被选为 victim）直接返回；若是 `DB_LOCK_WAIT_TIMEOUT` 计数；若被 kill 则转为 `DB_INTERRUPTED`（[lock0wait.cc:321-354](storage/innobase/lock/lock0wait.cc#L321-L354)）。

```mermaid
flowchart LR
    START(["事务请求加锁"])
    WAITING["WAITING（等待中）<br/>add_to_waitq()<br/>LOCK_WAIT 入队<br/>blocking_trx = 冲突锁持有者"]
    GRANTED["GRANTED（已授予）<br/>lock_grant()<br/>lock_reset_wait_and_release_thread_if_suspended()"]
    VICTIM["VICTIM（死锁牺牲品）<br/>死锁检测选为 victim<br/>was_chosen_as_deadlock_victim = true<br/>lock_cancel_waiting_and_release()"]
    TIMEOUT["TIMEOUT（锁等待超时）<br/>lock_wait_try_cancel(timeout=true)<br/>error_state = DB_LOCK_WAIT_TIMEOUT"]
    KILLED["KILLED（被中断 / 被抢占）<br/>KILL 连接 / HP 抢占<br/>lock_cancel_if_waiting_and_release()"]
    END1(["线程重试加锁 / 继续执行"])
    END2(["row_mysql_handle_errors<br/>→ 回滚整个事务"])
    END3(["回滚语句<br/>（row_rollback_on_timeout 时回滚事务）"])
    END4(["回滚事务（或中断返回）"])

    START --> WAITING
    WAITING --> GRANTED --> END1
    WAITING --> VICTIM --> END2
    WAITING --> TIMEOUT --> END3
    WAITING --> KILLED --> END4

    classDef wait fill:#FFF3E0,stroke:#EF6C00,stroke-width:2px,color:#E65100
    classDef good fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px,color:#1B5E20
    classDef bad fill:#FFEBEE,stroke:#C62828,stroke-width:2px,color:#B71C1C
    classDef endn fill:#E3F2FD,stroke:#1565C0,stroke-width:1px,color:#0D47A1
    class WAITING wait
    class GRANTED good
    class VICTIM,TIMEOUT,KILLED bad
    class START,END1,END2,END3,END4 endn
```

**（3）唤醒：`lock_grant()` 与 `lock_wait_release_thread_if_suspended()`**

锁释放后（见第 8 章），`lock_rec_grant_by_heap_no()` 会对满足条件的等待锁调用 `lock_grant()`（[lock0lock.cc:1915-1942](storage/innobase/lock/lock0lock.cc#L1915-L1942)）：

```cpp
// [lock0lock.cc:1915-1942] 节选
static void lock_grant(lock_t *lock) {
  ...
  trx_mutex_enter(lock->trx);
  if (lock_get_mode(lock) == LOCK_AUTO_INC) {
    ... /* 把 AUTO_INC 锁记到 table->autoinc_trx / trx->autoinc_locks */
  }
  lock_reset_wait_and_release_thread_if_suspended(lock);
  ut_ad(trx_mutex_own(lock->trx));
  trx_mutex_exit(lock->trx);
}
```

> **白话翻译**：`lock_grant()`：先处理 AUTO_INC 锁的特殊记账；然后 `lock_reset_wait_and_release_thread_if_suspended(lock)`——把 `blocking_trx` 清空、清 `LOCK_WAIT`/`wait_lock`、唤醒等待线程。

`lock_reset_wait_and_release_thread_if_suspended()`（[lock0wait.cc:422-464](storage/innobase/lock/lock0wait.cc#L422-L464)）做三件事：

1. `lock->trx->lock.blocking_trx.store(nullptr)`（清等待图边）；
2. `que_thr_end_lock_wait()` + `lock_reset_lock_and_trx_wait(lock)`（清 `LOCK_WAIT` 与 `trx->lock.wait_lock`）；
3. 若线程已挂起，`lock_wait_release_thread_if_suspended()`（[lock0wait.cc:361-420](storage/innobase/lock/lock0wait.cc#L361-L420)）设置 `thr->state = QUE_THR_RUNNING`、`os_event_set(slot->event)` 唤醒；若线程当时被选为死锁 victim，还会把 `error_state` 设为 `DB_DEADLOCK`（[lock0wait.cc:411-416](storage/innobase/lock/lock0wait.cc#L411-L416)）。

函数注释详细解释了「为什么一次唤醒不会出现两个线程同时唤醒同一事务」的约定：只有 `lock_wait_release_thread_if_suspended()` 会调用 `os_event_set`，且它总在 `lock_reset_lock_and_trx_wait()` 把 `wait_lock` 置空之后、在同一 shard latch 临界区内调用。

### 6.6 等待图边：blocking_trx 的创建与更新

> **一句话**：把 `blocking_trx` 想成贴在每个等待者头上的**便签：「我在等谁」**。入队时贴上、阻塞者变化时改写、被授予时撕掉——后面死锁检测只需要抄一遍便签就能画出等待图，不用再去翻每个锁队列。

这是 trunk 相比 8.0 一个很值得注意的结构变化：**每个等待事务用原子指针 `trx->lock.blocking_trx` 记录「阻塞它的那个事务」**（[trx0trx.h:412-434](storage/innobase/include/trx0trx.h#L412-L434)）：

```cpp
// [trx0trx.h:412-434] 节选
/** If this transaction is waiting for a lock, then blocking_trx points to a
transaction which holds a conflicting lock. ... */
std::atomic<trx_t *> blocking_trx;
```

> **白话翻译**：`blocking_trx` 的字段说明：一个原子指针，指向「正在阻塞我的事务」；注释详细规定了它在什么锁保护下从空→非空、换成别人、或清空——这是 trunk 增量维护等待图的基石。

它的生命周期：

| 时机 | 函数 | 行为 |
| --- | --- | --- |
| 入等待队列 | `lock_create_wait_for_edge()` [lock0lock.cc:1391-1408](storage/innobase/lock/lock0lock.cc#L1391-L1408) | `waiter->lock.blocking_trx.store(blocker)`，并通过 `lock_wait_request_check_for_cycles()` 唤醒死锁检测线程 |
| 等待原因变化（原阻塞者释放但仍需等待） | `lock_update_wait_for_edge()` [lock0lock.cc:2027-2042](storage/innobase/lock/lock0lock.cc#L2027-L2042) | 更新 `blocking_trx` 到新的冲突锁持有者，并重新唤醒检测线程 |
| 被授予 / 取消 | `lock_reset_wait_and_release_thread_if_suspended()` [lock0wait.cc:444](storage/innobase/lock/lock0wait.cc#L444) | 清为 `nullptr` |

围绕它的两个辅助函数：

- `lock_grant_or_update_wait_for_edge(lock)`（[lock0lock.cc:2226-2236](storage/innobase/lock/lock0lock.cc#L2226-L2236)）：一把等待锁在队列中「可能不再需要等待」时调用——`lock_rec_has_to_wait_in_queue(lock)` 返回空则授予（`lock_grant`），否则把 `blocking_trx` 更新到当前阻塞者；`lock_rec_has_to_wait_for_granted()`（[lock0lock.cc:2051-2085](storage/innobase/lock/lock0lock.cc#L2051-L2085)）在已授予锁列表中，先**反向**遍历之前的 granted 锁（概念上对应时间顺序），再遍历本轮新授予的锁，挑出第一个判定冲突的锁作为阻塞者，使等待环逐步收敛到真实的死锁原因；
- `lock_grant_or_update_wait_for_edge_if_waiting(lock, releasing_trx)`（[lock0lock.cc:2242-2248](storage/innobase/lock/lock0lock.cc#L2242-L2248)）：仅当 `lock` 正在等 `releasing_trx` 时处理。

**这条边的意义**：后文 7.2 节会看到，trunk 的死锁检测线程**不再需要沿队列扫描构造等待图**，而是直接对所有等待事务的 `blocking_trx` 指针做一次快照（`lock_wait_snapshot_waiting_threads()`），把「事务 → 事务」的图建出来。

> **白话小结**：加锁就三步——**先快后慢**（`lock_rec_lock_fast` 直接置位；不行转 `lock_rec_lock_slow`：先查自己有没有、再查别人冲不冲突）、**没冲突就入队**（能复用票就多勾一位，否则按 granted 头插 / waiting 尾插）、**有冲突就排队睡觉**（`add_to_waitq` 拿号、`lock_wait_suspend_thread` 睡、`lock_grant` 叫醒）。等谁？就写在每个等待者头上的 `blocking_trx` 便签里。

---

## 7. 死锁检测

**一句话理解**：死锁就是「环形等待」——甲等乙手里的锁，乙等丙，丙又等甲，谁都松不了手。事务按什么顺序加锁是业务 SQL 决定的，数据库没法提前排好——所以只能**事后发现、牺牲一个**：找到等待环 → 挑一个事务回滚（victim）→ 环被打破，其余人继续。

MySQL 提供的 `innodb_lock_wait_timeout` 等锁超时只能兜底（超时前大家都在白等），所以**尽快发现并解决死锁**是必要的。

一个死锁示意：事务 T1、T2、T3 的等待关系形成环：

```mermaid
flowchart LR
    T1(["T1（红）"]) -->|"等待 T2 持有的锁"| T2(["T2（黄）"])
    T2 -->|"等待 T3 持有的锁"| T3(["T3（蓝）"])
    T3 -->|"等待 T1 持有的锁"| T1
    T1 -.->|"持有"| L[("记录 / 区间上的锁")]
    T2 -.->|"持有"| L
    T3 -.->|"持有"| L

    classDef red fill:#FFEBEE,stroke:#C62828,stroke-width:2px,color:#B71C1C
    classDef yellow fill:#FFF8E1,stroke:#F9A825,stroke-width:2px,color:#795548
    classDef blue fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef lock fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    class T1 red
    class T2 yellow
    class T3 blue
    class L lock
```

所谓死锁检测，就是**发现等锁事务之间可能存在的等待环**；一旦存在，选择某个事务回滚（victim），打破等待环。

**上手例子：亲手制造一次死锁**（用 `t1` 的 `id=2`、`id=4` 两行，隔离级别 RR）

| 顺序 | T1 | T2 | 发生了什么 |
| --- | --- | --- | --- |
| 1 | `BEGIN; UPDATE t1 SET content='t1' WHERE id=2;` | | T1 拿到 `id=2` 的 X 锁 |
| 2 | | `BEGIN; UPDATE t1 SET content='t2' WHERE id=4;` | T2 拿到 `id=4` 的 X 锁 |
| 3 | `UPDATE t1 SET content='t1' WHERE id=4;` | | T1 等 T2 |
| 4 | | `UPDATE t1 SET content='t2' WHERE id=2;` | T2 等 T1 → **成环！** |
| 5 | 后台 `lock_wait_timeout_thread` 的某一轮检查发现这个环 → 挑一个事务当 victim 回滚；被选中的一方收到 `ERROR 1213 (40001): Deadlock found when trying to get lock; try restarting transaction`，另一方继续执行 | | |

谁会当 victim？两边重量差不多（各改了 1 行、锁数接近）时，通常选**更晚加入等待**的那一个；如果某一方是高优先级事务（`trx_arbitrate()`），则优先牺牲另一方（见 7.4、7.6）。

**超时（而不是死锁）的例子**

```sql
-- 连接 2 先调小等待上限：SET SESSION innodb_lock_wait_timeout = 5;
-- T1：BEGIN; UPDATE t1 SET content='x' WHERE id=2;   -- 一直不提交
-- T2：BEGIN; SELECT * FROM t1 WHERE id=2 FOR UPDATE; -- 干等 5 秒后：
-- ERROR 1205 (HY000): Lock wait timeout exceeded; try restarting transaction
```

### 7.1 死锁与 victim 选择

> **一句话**：旧版（8.0.18 之前）是「谁排队谁负责查环」，新版是「后台保安定期查环」。查环只是找到环上的几个候选；真正决定谁死的，是两条规则：**高优先级事务豁免，否则选「最轻」的那个**。

原文回顾了 8.0.18 之前的做法（也是 8.0 早期社区里最熟悉的 `deadlock_check`）：

- 在每次需要加锁等待的 `add_to_waitq()` 中调用 `deadlock_check()`；
- 从**新加入等待的事务**出发，沿「事务所等待的 Lock → 该 Lock 之前有冲突的事务」做 DFS，发现等待环；
- 发现环后，从「当前新增 Lock 的事务」和「等待这个新增 Lock 的事务」两个候选中，根据**优先级、修改记录行数、持有 Lock 数**选择影响较小的作为 victim 回滚。

这个做法「最及时、最准确」，但 DFS 过程中为了保持等待图稳定需要**持有 Lock 系统的大 Mutex**，在大压力且有大量锁等待时，死锁检测本身会成为瓶颈——当死锁检测的开销超过死锁本身时，这种做法就得不偿失。

trunk 中死锁检测已经完全迁移到后台线程（`lock0wait.cc`），并且 victim 选择逻辑在 `lock_wait_choose_victim()` 中可见：

- 先看**高优先级事务仲裁**：`trx_is_high_priority()` / `trx_arbitrate()`（[trx0trx.ic:240-290](storage/innobase/include/trx0trx.ic#L240-L290)）；
- 否则比较 `trx_weight_ge(chosen_victim, trx)`（[trx0trx.cc:2943-2967](storage/innobase/trx/trx0trx.cc#L2943-L2967)）：

```cpp
// [trx0trx.cc:2943-2967] 节选
bool trx_weight_ge(const trx_t *a, const trx_t *b) {
  ...
  /* 都修改过/都未修改过非事务表时，比较 TRX_WEIGHT */
  return (TRX_WEIGHT(a) >= TRX_WEIGHT(b));
}

// [trx0trx.h:1239-1241] 节选
static inline uint64_t TRX_WEIGHT(const trx_t *t) {
  return t->undo_no + UT_LIST_GET_LEN(t->lock.trx_locks);
}
```

> **白话翻译**：`trx_weight_ge` 的判定：先看双方是否改过非事务表（这种情况优先牺牲改过的）；否则比较 `TRX_WEIGHT(a) >= TRX_WEIGHT(b)`。而 `TRX_WEIGHT = undo_no + trx_locks 长度`——**改得越多、锁得越多，越「重」，越舍不得回滚**。

即 `TRX_WEIGHT` = **已产生的 undo 记录数 + 持有的事务锁数量**。`trx_weight_ge(a, b)` 为真表示 a 的「重量」更大——回滚代价更大，于是**选择重量更小的事务作为 victim**。

### 7.2 检测线程与快照

> **一句话**：后台线程 `lock_wait_timeout_thread()` 就像值班保安，每一轮巡逻做三件事：**查超时 → 抄名单（快照）→ 画图找环（顺带更新权重）**。

死锁检测由后台线程 **`lock_wait_timeout_thread()`**（[lock0wait.cc:1434-1461](storage/innobase/lock/lock0wait.cc#L1434-L1461)）负责，线程创建见 [srv0start.cc:2015](storage/innobase/srv/srv0start.cc#L2015)。它同时承担三件事：**锁等待超时检查**、**死锁检测**、**CATS 调度权重更新**：

```cpp
// [lock0wait.cc:1434-1461] 节选
void lock_wait_timeout_thread() {
  int64_t sig_count = 0;
  os_event_t event = lock_sys->timeout_event;
  ...
  auto last_checked_for_timeouts_at = std::chrono::steady_clock::now();
  do {
    auto current_time = std::chrono::steady_clock::now();
    if (std::chrono::seconds(1) <=
        current_time - last_checked_for_timeouts_at) {
      last_checked_for_timeouts_at = current_time;
      lock_wait_check_slots_for_timeouts();          /* 扫描 slot，处理超时/KILL */
    }

    lock_wait_update_schedule_and_check_for_deadlocks(); /* 更新权重 + 找环 */

    /* 有等待者时最多 1 秒醒一次；有等待图变化时会被提前唤醒 */
    os_event_wait_time_low(event, std::chrono::seconds{1}, sig_count);
    sig_count = os_event_reset(event);
  } while (srv_shutdown_state.load() < SRV_SHUTDOWN_CLEANUP);
}
```

> **白话翻译**：后台线程的主循环：每秒（或事件触发时）做两件事——`lock_wait_check_slots_for_timeouts()` 扫等待槽位处理超时/KILL；`lock_wait_update_schedule_and_check_for_deadlocks()` 更新权重并检查死锁；然后 `os_event_wait_time_low` 最多睡 1 秒（有事件会提前醒）。

每次主循环调用 `lock_wait_update_schedule_and_check_for_deadlocks()`（[lock0wait.cc:1379-1429](storage/innobase/lock/lock0wait.cc#L1379-L1429)）：

```cpp
// [lock0wait.cc:1414-1428] 节选
  ut::vector<waiting_trx_info_t> infos;
  ut::vector<int> outgoing;
  ut::vector<trx_schedule_weight_t> new_weights;

  auto table_reservations = lock_wait_snapshot_waiting_threads(infos);
  lock_wait_build_wait_for_graph(infos, outgoing);

  /* 不更新处于环上的事务的 schedule_weight */
  lock_wait_compute_and_publish_weights_except_cycles(infos, table_reservations,
                                                      outgoing, new_weights);

  if (innobase_deadlock_detect) {
    /* 会顺带更新环上事务的 schedule_weight */
    lock_wait_find_and_handle_deadlocks(infos, outgoing, new_weights);
  }
```

> **白话翻译**：每轮检测的四步流水线：① `snapshot_waiting_threads` 抄一份等待名单；② `build_wait_for_graph` 按 `blocking_trx` 建图；③ 算权重并发布（跳过环上事务）；④ 如果开了 `innobase_deadlock_detect`，找环并处理。

**快照**：`lock_wait_snapshot_waiting_threads()`（[lock0wait.cc:564-599](storage/innobase/lock/lock0wait.cc#L564-L599)）只持 `wait_mutex` 很短时间，遍历 `lock_sys->waiting_threads` 槽位，把每个正在等待的线程记为：

```cpp
// [lock0wait.cc:523-532] 节选
struct waiting_trx_info_t {
  trx_t *trx;           /* 等待者 */
  trx_t *waits_for;     /* = trx->lock.blocking_trx.load() */
  srv_slot_t *slot;     /* 所在槽位 */
  uint64_t reservation_no; /* 快照时的槽位预约号（防止 ABA） */
};
```

> **白话翻译**：快照里每个等待者记四样东西：`trx`（谁在等）、`waits_for`（它在等谁 = `blocking_trx`）、`slot`（占用的等待槽位）、`reservation_no`（槽位预约号，用来事后校验/防 ABA）。

```cpp
// [lock0wait.cc:586-598] 节选
  const auto table_reservations = lock_wait_table_reservations;
  for (auto slot = lock_sys->waiting_threads; slot < lock_sys->last_slot;
       ++slot) {
    if (slot->in_use) {
      auto from = thr_get_trx(slot->thr);
      auto to = from->lock.blocking_trx.load();
      if (to != nullptr) {
        infos.push_back({from, to, slot, slot->reservation_no});
      }
    }
  }
  lock_wait_mutex_exit();
  return table_reservations;
```

> **白话翻译**：快照本体：持 `wait_mutex` 遍历 `waiting_threads` 槽位，把「正在等、且 `blocking_trx != nullptr`」的事务记录进 `infos`，同时记下当前的全局预约号 `table_reservations`。

`lock_wait_table_reservations` 是一个全局递增计数器，每次预留 slot 都会自增并把值写进 `slot->reservation_no`（[lock0wait.cc:153-154](storage/innobase/lock/lock0wait.cc#L153-L154)）；后续用来检测「槽位是否被别人复用（ABA）」以及「事务等了多久」。

**建图**：`lock_wait_build_wait_for_graph()`（[lock0wait.cc:652-692](storage/innobase/lock/lock0wait.cc#L652-L692)）把 `infos` 按 `trx` 指针排序后用 `lower_bound` 定位每个 `waits_for` 对应的下标，`outgoing[from] = to`（找不到则 -1，表示等待对象不在等待槽位里，例如它在等一个未等待的事务持有的锁——这种边不构成环，可以忽略）。

### 7.3 建图与找环

> **一句话**：找环用的是「涂色 DFS」——每个人只有一条出边（我在等谁），顺着箭头一路走下去；如果走回了**本轮自己踩过**的点，就说明绕成一个圈了。

`lock_wait_find_and_handle_deadlocks()`（[lock0wait.cc:1267-1318](storage/innobase/lock/lock0wait.cc#L1267-L1318)）在**「每个节点最多一条出边」的有向图**上找环，采用带颜色标记的 DFS（环形检测）：

```cpp
// [lock0wait.cc:1283-1315] 节选
  for (uint start = 0; start < n; ++start) {
    if (colors[start] != 0) {
      continue;                     /* 已完全处理 */
    }
    ++current_color;
    for (int id = start; 0 <= id; id = outgoing[id]) {
      ut_ad(id != outgoing[id]);    /* 不处理自环 */
      if (colors[id] == 0) {
        colors[id] = current_color;
        continue;
      }
      if (colors[id] == current_color) {
        /* 本轮 DFS 里回到了本次访问过的节点：发现候选环 */
        lock_wait_extract_cycle_ids(cycle_ids, id, outgoing);
        if (lock_wait_check_candidate_cycle(cycle_ids, infos, new_weights)) {
          MONITOR_INC(MONITOR_DEADLOCK);
        } else {
          MONITOR_INC(MONITOR_DEADLOCK_FALSE_POSITIVES);
        }
      }
      break;
    }
  }
```

> **白话翻译**：找环算法（涂色 DFS）：每个节点顺 `outgoing` 一直走——碰到本轮没访问过的就染成当前颜色继续；走回**当前颜色**的点就说明成环（提取环、`check_candidate_cycle` 校验、计数）；走到别的颜色就说明汇入已处理区域，停下。

- `colors[id] == current_color` 表示本轮 DFS 路径上已经访问过 → 存在候选环；`lock_wait_extract_cycle_ids()`（[lock0wait.cc:1240-1249](storage/innobase/lock/lock0wait.cc#L1240-L1249)）沿 `outgoing` 把环上的 id 收集出来；
- `colors[id] != 0 且 != current_color` 表示路径汇入已处理过的部分，不可能有环，停止；
- 每次循环递增 `MONITOR_DEADLOCK_ROUNDS`、设置 `MONITOR_LOCK_THREADS_WAITING`。

**候选环的确认**：`lock_wait_check_candidate_cycle()`（[lock0wait.cc:1166-1233](storage/innobase/lock/lock0wait.cc#L1166-L1233)）必须在**不持大锁**的前提下处理「快照之后状态可能已变」的竞态：

1. `lock_wait_trxs_are_still_in_slots()`（[lock0wait.cc:973-985](storage/innobase/lock/lock0wait.cc#L973-L985)）：持 `wait_mutex` 检查每个环上事务的 slot 仍被同一个 `reservation_no` 占用——否则可能已经被唤醒/释放甚至 `trx_t` 被复用，直接判为误报；
2. 拿 `Global_exclusive_latch_guard`（全局 X latch）后 `lock_wait_trxs_are_still_waiting()`（[lock0wait.cc:997-1017](storage/innobase/lock/lock0wait.cc#L997-L1017)）：检查环上事务的 `trx->lock.wait_lock != nullptr`（快照后可能已经被授予但还没来得及离开 slot）——否则也是误报；
3. 释放 `wait_mutex`（仍持全局 X latch），调用 `lock_wait_choose_victim()` 与 `lock_wait_handle_deadlock()`。

### 7.4 选 victim 与回滚

> **一句话**：挑 victim 的规则从优到劣：高优先级事务豁免（`trx_arbitrate` 仲裁）；否则比「重量」——`TRX_WEIGHT = 已产生的 undo 数 + 持有的锁数`，**越轻的越先被牺牲**。

`lock_wait_choose_victim()`（[lock0wait.cc:919-960](storage/innobase/lock/lock0wait.cc#L919-L960)）：

```cpp
// [lock0wait.cc:922-959] 节选（有省略）
  ut_ad(locksys::owns_exclusive_global_latch());
  trx_t *chosen_victim = nullptr;
  auto sorted_trxs = lock_wait_order_for_choosing_victim(cycle_ids, infos);

  for (auto *trx : sorted_trxs) {
    if (chosen_victim == nullptr) {
      chosen_victim = trx;
      continue;
    }

    if (trx_is_high_priority(chosen_victim) || trx_is_high_priority(trx)) {
      auto victim = trx_arbitrate(trx, chosen_victim);
      if (victim != nullptr) {
        if (victim == trx) chosen_victim = trx;
        continue;
      }
    }

    if (trx_weight_ge(chosen_victim, trx)) {
      /* The joining transaction is 'smaller', choose it as the victim */
      chosen_victim = trx;
    }
  }
  return chosen_victim;
```

> **白话翻译**：选 victim 的主循环：先按兼容顺序（最近入队的排最后）遍历环上事务；若任一方是高优先级就交给 `trx_arbitrate` 仲裁；否则 `trx_weight_ge(chosen_victim, trx)` 为真就换更轻的当 victim。

- 环上事务的遍历顺序由 `lock_wait_order_for_choosing_victim()`（[lock0wait.cc:778-785](storage/innobase/lock/lock0wait.cc#L778-L785)）决定：它把环**旋转**到「最近加入等待的 trx 排在最后、它前面的那个排在倒数第二」，以**向后兼容 8.0 之前只在这两个候选里选 victim 的行为**（大量死锁测试依赖该确定性，注释见 [lock0wait.cc:758-777](storage/innobase/lock/lock0wait.cc#L758-L777)）；在重量相等时，后比较到的（也就是更晚 join 的）会成为 victim；
- **高优先级仲裁**：`trx_arbitrate(requestor, holder)`（[trx0trx.ic:252-290](storage/innobase/include/trx0trx.ic#L252-L290)）基于 THD 的优先级比较，返回应被回滚的一方（优先牺牲非高优先级事务）；
- 否则比较 `TRX_WEIGHT`，选重量更小的。

`lock_wait_handle_deadlock()`（[lock0wait.cc:1134-1149](storage/innobase/lock/lock0wait.cc#L1134-L1149)）：

```cpp
// [lock0wait.cc:1134-1149] 节选
static void lock_wait_handle_deadlock(
    trx_t *chosen_victim, const ut::vector<uint> &cycle_ids,
    const ut::vector<waiting_trx_info_t> &infos,
    ut::vector<trx_schedule_weight_t> &new_weights) {
  /* 更新环上事务的 schedule_weight（等 victim 消失后环展开成路径） */
  lock_wait_update_weights_on_cycle(chosen_victim, cycle_ids, infos, new_weights);
  lock_notify_about_deadlock(
      lock_wait_trxs_rotated_for_notification(cycle_ids, infos), chosen_victim);
  lock_wait_rollback_deadlock_victim(chosen_victim);
}
```

> **白话翻译**：确认死锁后的三件事：`lock_wait_update_weights_on_cycle()` 按「victim 将消失」重算环上事务的权重；`lock_notify_about_deadlock()` 打印 `LATEST DETECTED DEADLOCK`；`lock_wait_rollback_deadlock_victim()` 取消 victim 的等待并叫醒它去回滚。

- `lock_notify_about_deadlock()`（[lock0lock.cc:6182-6185](storage/innobase/lock/lock0lock.cc#L6182-L6185)）→ `Deadlock_notifier::notify()`，输出 `LATEST DETECTED DEADLOCK` 日志段（`SHOW ENGINE INNODB STATUS` 可见）；
- `lock_wait_rollback_deadlock_victim()`（[lock0wait.cc:694-710](storage/innobase/lock/lock0wait.cc#L694-L710)）：

```cpp
// [lock0wait.cc:694-710] 节选
static void lock_wait_rollback_deadlock_victim(trx_t *chosen_victim) {
  ut_ad(locksys::owns_exclusive_global_latch());
  trx_mutex_enter(chosen_victim);
  chosen_victim->lock.was_chosen_as_deadlock_victim = true;
  ut_a(chosen_victim->lock.wait_lock != nullptr);
  ut_a(chosen_victim->lock.que_state == TRX_QUE_LOCK_WAIT);
  lock_cancel_waiting_and_release(chosen_victim);
  trx_mutex_exit(chosen_victim);
}
```

> **白话翻译**：给 victim「定罪」：持全局 X latch + victim 的 `trx_mutex`，置 `was_chosen_as_deadlock_victim = true`，确认它确实在等锁，然后 `lock_cancel_waiting_and_release(victim)` 把等待锁摘掉并唤醒线程。

`lock_cancel_waiting_and_release()`（[lock0lock.cc:5727-5741](storage/innobase/lock/lock0lock.cc#L5727-L5741)）把 victim 的等待锁从队列摘除、唤醒其等待线程。该线程从 `lock_wait_suspend_thread()` 返回时看到 `error_state == DB_DEADLOCK`（[lock0wait.cc:342-346](storage/innobase/lock/lock0wait.cc#L342-L346)），回到 `row_mysql_handle_errors()` 的 `case DB_DEADLOCK` 分支**回滚整个事务**（[row0mysql.cc:725-731](storage/innobase/row/row0mysql.cc#L725-L731)），随后在回滚收尾时通过 `lock_trx_release_locks()` 释放剩余全部锁。

> 死锁检测开关：`innobase_deadlock_detect`（[lock0lock.cc:72](storage/innobase/lock/lock0lock.cc#L72) 初值 true，系统变量注册见 [ha_innodb.cc:22720](storage/innobase/handler/ha_innodb.cc#L22720)）。关闭后，后台线程仍会计算 CATS 权重，但不再找环，等待事务只能靠 `innodb_lock_wait_timeout` 超时退出（超时路径：`lock_wait_check_slots_for_timeouts()` → `lock_wait_check_and_cancel()` → `lock_wait_try_cancel()`，[lock0wait.cc:465-519](storage/innobase/lock/lock0wait.cc#L465-L519)）。

### 7.5 8.0.18 改造与 trunk 的进一步演进

原文总结 8.0.18 及之后 MySQL 对死锁检测的三点改造：

1. **触发位置**：从每次产生等待的用户线程 `add_to_waitq()`，移到**后台线程定时触发**；
2. **持锁粒度**：从全程持有 Lock 系统的大锁，改为**短暂持有**——只用来获取当前等待关系快照，之后基于快照做死锁检测；发现死锁后再重新获取大锁并对候选事务做再次检查；
3. **检测视角**：从「事务 → 锁 → 事务」简化为「事务 → 事务」的等待关系，其中的信息丢失会导致一些场景下的死锁**不能第一时间发现**。

原文的评价是：这种优化牺牲了一定程度的检测及时性与准确性，换取系统开销的降低；从数据库整体角度看这个权衡是划算的。

在 trunk 中，这一设计延续并有进一步演进：

| 8.0.18 之后 | trunk（本仓库） |
| --- | --- |
| 后台线程周期性（默认每秒）扫描等待队列 | 仍是后台 `lock_wait_timeout_thread`，但增加了「**等待图变化即唤醒**」：新入队（`lock_wait_table_reserve_slot`）、阻塞者变化（`lock_update_wait_for_edge`）都会 `lock_wait_request_check_for_cycles()` → `lock_set_timeout_event()`（[lock0wait.cc:179-188](storage/innobase/lock/lock0wait.cc#L179-L188)、[lock0lock.cc:2036-2040](storage/innobase/lock/lock0lock.cc#L2036-L2040)） |
| 建图需要遍历每个等待锁及其队列找出阻塞者（视角丢失） | 等待边**增量维护**在 `trx->lock.blocking_trx`，快照时直接读取（[lock0wait.cc:586-598](storage/innobase/lock/lock0wait.cc#L586-L598)），不再扫描锁队列 |
| 每次检查全部等待事务 | 快照 + 颜色 DFS；候选环需在 `reservation_no` / `wait_lock != nullptr` 两道校验后才处理，把误报降到可接受范围（[lock0wait.cc:1166-1233](storage/innobase/lock/lock0wait.cc#L1166-L1233)） |

需要清醒认识的是：**基于快照的死锁检测仍然是「尽力而为（best-effort）」**——环上的事务如果在快照与确认之间被唤醒或状态变化，会被判为误报而顺延；它保证的是最终会通过周期检查或超时兜底解决死锁，而不是像旧版那样「入队即刻精确检测」。

### 7.6 CATS 权重与高优先级事务

> **一句话**：CATS 就是「**按影响力叫号**」——一个事务后面直接/间接堵着的人越多，它的 `schedule_weight` 越大，放锁时越优先被唤醒；等太久的还会被保送（`WEIGHT_BOOST`）。

原文引用了 VLDB 2018 的论文《Contention-Aware Lock Scheduling for Transactional Databases》：由于事务未来执行不可知、依赖关系复杂、再叠加各种锁类型模式，求最优调度几乎不可能；但可以借助**启发式指标**——哪个事务持有的锁多、它阻塞的事务多、它间接阻塞的事务更庞杂——来优先唤醒「影响面大」的事务，这就是 **CATS（Contention-Aware Transaction Scheduling）**。原文指出 InnoDB 在 **8.0.3 开始在高锁争抢环境下引入 CATS**，并在 **8.0.20 彻底抛弃 FCFS**；每个 Lock 被赋予一个权重（Age / Weight），指示有多少个事务直接或间接等待在这把锁上，释放时优先唤醒权重更高的等待者；8.0.20 之前权重在每次新锁加入时持大锁实时更新，之后把更新任务交给后台 `lock_wait_timeout_thread` 并增加了时间维度。

trunk 中的具体实现（`lock0wait.cc` 与 `lock0lock.cc`）：

1. **权重的计算**（`lock_wait_update_schedule_and_check_for_deadlocks()` 中每个周期都做）：
   - 初始权重 `lock_wait_compute_initial_weights()`（[lock0wait.cc:609-642](storage/innobase/lock/lock0wait.cc#L609-L642)）：所有等待事务初始权重为 1；若自预留 slot 以来「已有至少 2n 个新挂起」（`reservation_no + 2*n < table_reservations`，n 为当前等待者数量），认为被插队太多次，提升到 `WEIGHT_BOOST = min(n, 1e9/n)`——这是**时间维度**的权重考虑；
   - 累加权重 `lock_wait_accumulate_weights()`（[lock0wait.cc:836-860](storage/innobase/lock/lock0wait.cc#L836-L860)）：在有向图（等待边 `from → waits_for`）上做「反向」拓扑累积——`new_weights[parent] += new_weights[child]`，即**一个事务的权重 = 它自身初始权重 + 所有直接/间接等待它的事务的初始权重**；环上的节点暂不处理；
   - 发布 `lock_wait_publish_new_weights()`（[lock0wait.cc:888-911](storage/innobase/lock/lock0wait.cc#L888-L911)）：持 `wait_mutex`，把新权重写入 `trx->lock.schedule_weight`（原子变量，[trx0trx.h:555-561](storage/innobase/include/trx0trx.h#L555-L561)）；
   - 若找到死锁并选出 victim，`lock_wait_update_weights_on_cycle()`（[lock0wait.cc:1080-1105](storage/innobase/lock/lock0wait.cc#L1080-L1105)）假设 victim 消失、环展开成路径，补齐环上事务的最终权重。
2. **权重的使用**（授予时）：见 [8.5](#85-授予与唤醒lock_grant-与-lock_rec_grant_by_heap_no) 的 `lock_rec_grant_by_heap_no()`。
3. **高优先级事务（HP）**：`trx_is_high_priority()` 判断 `thd_trx_priority(thd) > 0`（[trx0trx.ic:240-246](storage/innobase/include/trx0trx.ic#L240-L246)）。HP 事务在三处获得优待：
   - **冲突旁路**：`rec_lock_check_conflict()` 中 HP 事务可无视非 HP 的 **WAITING** 锁（[lock0lock.cc:555-560](storage/innobase/lock/lock0lock.cc#L555-L560)）；
   - **主动杀阻塞者**：`row_mysql_handle_errors()` 的 `DB_LOCK_WAIT` 分支先调 `trx_kill_blocking(trx)`（[row0mysql.cc:710](storage/innobase/row/row0mysql.cc#L710)、`trx_kill_blocking()` [trx0trx.cc:3477-3535](storage/innobase/trx/trx0trx.cc#L3477-L3535)）：通过 `lock_make_trx_hit_list()`（[lock0lock.cc:1944 起](storage/innobase/lock/lock0lock.cc#L1944)）找到阻塞者，`lock_cancel_if_waiting_and_release()` 强制其回滚等待；
   - **仲裁**：死锁选 victim 时 `trx_arbitrate()` 优先牺牲非 HP 事务（见 7.4）。

> **白话小结**：死锁检测已交给后台值班线程 (`lock_wait_timeout_thread`)：每轮**抄名单**（等待快照）→ **涂色找环**（顺着 `blocking_trx` 一直走，走回自己就是环）→ **挑 victim**（高优先级豁免；否则 `undo 数 + 锁数` 更小者先回滚）。它是「尽力而为」的：找不到就等下一轮或超时兜底，但不会漏掉真正的死锁。

---

## 8. Lock 的释放和唤醒

**一句话理解**：锁有四种「下班」方式，放完锁还要**叫号**把锁交给下一位：

| 时机 | 触发 | 一句话 |
| --- | --- | --- |
| ① 事务结束 | Commit / Rollback | 2PL 的正统放锁：一次性全放，边放边叫号 |
| ② 异常终止 | 被 KILL / 超时 / HP 抢占 / 死锁 victim | 先从等待队列里「取消」，再走回滚释放余锁 |
| ③ RC 提前放锁 | 扫描到不匹配 / Delete Mark 的记录 | 当场只清 bitmap 位、**不拆**锁对象 |
| ④ XA PREPARE | 低隔离级别事务 prepare | 释放 gap 类读锁（原文未展开，trunk 补充） |

放锁之后的「叫号」由 `lock_grant()` / `lock_rec_grant_by_heap_no()` 完成。下面按 trunk 源码逐条展开。

### 8.1 事务结束释放：lock_trx_release_locks

> **一句话**：提交和回滚殊途同归——`trx_rollback_finish()` 也是调用 `trx_commit()`，所以两条路最后都落在 `lock_trx_release_locks()`。逻辑像退房：**等所有「我还在用」的引用归零 → 把票一张张从账本上撕掉（撕的同时叫号）→ 最后把整本记事本一次清空**。

InnoDB 采用 2PL，在**事务生命周期的结尾（提交或回滚）**才释放全部持有的 Lock。提交路径：

```
trx_commit() [trx0trx.cc:2293]
 └─ trx_commit_low() [trx0trx.cc:2191]
     └─ trx_commit_in_memory() [trx0trx.cc:1988]
         └─ trx_release_impl_and_expl_locks() [trx0trx.cc:1876, 调用点 2038]
             ├─ trx_erase_lists() [trx0trx.cc:1853-1874]  // 从 rw_trx_list 移除 → 隐式锁在此刻失效
             └─ lock_trx_release_locks() [trx0trx.cc:1984]
```

回滚路径 `trx_rollback_finish()`（[trx0roll.cc:1108-1113](storage/innobase/trx/trx0roll.cc#L1108-L1113)）也直接调用 `trx_commit(trx)`，因此**提交与回滚最终走同一个 `lock_trx_release_locks()`**。

`lock_trx_release_locks()`（[lock0lock.cc:5800-5851](storage/innobase/lock/lock0lock.cc#L5800-L5851)）：

```cpp
// [lock0lock.cc:5800-5851] 节选（有省略）
void lock_trx_release_locks(trx_t *trx) {
  ...
  ut_ad(trx_state_eq(trx, TRX_STATE_COMMITTED_IN_MEMORY));
  ut_ad(!trx->in_rw_trx_list);

  /* 等待所有隐式锁转显式锁的引用计数归零 */
  if (trx_is_referenced(trx)) {
    while (trx_is_referenced(trx)) {
      trx_mutex_exit(trx);
      ut_delay(...);
      trx_mutex_enter(trx);
    }
  }
  trx_mutex_exit(trx);

  while (!locksys::try_release_all_locks(trx)) {
    std::this_thread::yield();
  }

  /* 不逐个释放：直接清空 heap，重置 n_rec_locks */
  trx_mutex_enter(trx);
  trx->lock.n_rec_locks.store(0);
  ut_a(UT_LIST_GET_LEN(trx->lock.trx_locks) == 0);
  ut_a(ib_vector_is_empty(trx->lock.autoinc_locks));
  mem_heap_empty(trx->lock.lock_heap);
  trx_mutex_exit(trx);
}
```

> **白话翻译**：`lock_trx_release_locks`：先自旋等引用计数归零（防止别人正在替它做隐式→显式转换）；然后循环 `try_release_all_locks` 把锁一个个摘除并叫号；最后 `n_rec_locks = 0`、把 `lock_heap` 整块清空。

其中 `locksys::try_release_all_locks()`（[lock0lock.cc:4093-4149](storage/innobase/lock/lock0lock.cc#L4093-L4149)）在**共享全局 latch + 各 shard latch + `trx->mutex`** 下，循环取 `trx_locks` 的最后一个锁：

```cpp
// [lock0lock.cc:4132-4145] 节选
  trx_mutex_enter(trx);
  ut_ad(trx->lock.wait_lock == nullptr);
  while ((lock = UT_LIST_GET_LAST(trx->lock.trx_locks)) != nullptr) {
    /* try_relatch_trx_and_shard_and_do：暂时放 trx->mutex → 锁住对应 shard
       → 重新拿 trx->mutex → 校验 trx_locks_version 未被改动 → 执行 lambda */
    try_relatch_trx_and_shard_and_do(lock, [=]() {
      if (lock_get_type_low(lock) == LOCK_REC) {
        lock_rec_dequeue_from_page(lock);   /* 摘除 + lock_rec_grant */
      } else {
        lock_table_dequeue(lock);           /* 表锁：摘除 + lock_table_grant */
      }
    });
    if (shared_latch_guard.is_x_blocked_by_us()) {
      trx_mutex_exit(trx);
      return false;                         /* 有 X-latcher 在等：让出后重试 */
    }
  }
```

> **白话翻译**：`try_release_all_locks` 的主体：从 `trx_locks` 尾部取最后一把锁，用 `try_relatch_trx_and_shard_and_do` 按「放 trx_mutex → 拿 shard → 重拿 trx_mutex → 校验版本」的顺序处理：记录锁走 `lock_rec_dequeue_from_page`，表锁走 `lock_table_dequeue`。

注意这里有一个与分片 Latch 相关的「重试协议」：因为加锁顺序要求「先 lock_sys latch 后 trx->mutex」，而 `try_release_all_locks()` 已经在持 `trx->mutex` 遍历链表，所以 `try_relatch_trx_and_shard_and_do()`（[lock0lock.cc:3951-3973](storage/innobase/lock/lock0lock.cc#L3951-L3973)）需要**先放 `trx->mutex`、拿 shard latch、再重拿 `trx->mutex`**，并用 `trx->lock.trx_locks_version` 校验这段时间链表没被改过——这是 trunk 为了避免「释放锁时独占整个 lock_sys」而设计的精细并发协议（注释见 [lock0lock.cc:4098-4128](storage/innobase/lock/lock0lock.cc#L4098-L4128)）。

`lock_rec_dequeue_from_page()`（[lock0lock.cc:2296-2299](storage/innobase/lock/lock0lock.cc#L2296-L2299)）= `lock_rec_discard(in_lock)` + `lock_rec_grant(in_lock)`：

- **`lock_rec_discard()`**（[lock0lock.cc:2305-2324](storage/innobase/lock/lock0lock.cc#L2305-L2324)）：递减 `index->table->n_rec_locks`；持 `trx->mutex` 从 `trx_locks` 移除（`remove_from_trx_locks()` 同时递增 `trx_locks_version`）；从 `rec_hash` 的 cell 链表 `erase`（使用 `lock_rec_lock_hash_value(in_lock)` 重新计算哈希）；
- **`lock_rec_grant()`**（[lock0lock.cc:2259-2286](storage/innobase/lock/lock0lock.cc#L2259-L2286)）：先快速检查该 Page 上是否有任何 WAITING 锁（避免无等待时的无谓遍历）；若有，则对 `in_lock` bitmap 中原先置位的**每个 heap_no** 调用 `lock_rec_grant_by_heap_no(in_lock, heap_no)`（注意 bitmap 位此时**尚未清零**，要等 grant 判断完成后才由 `UT_LIST` 外的逻辑处理——实际上 lock 对象已经从 hash 中摘除，`lock_rec_grant_by_heap_no()` 只是用它来定位「哪些 heap_no 曾被这把锁阻塞」）。

### 8.2 异常终止与取消等待

> **一句话**：事务在排队时被「强制退场」（被 KILL、等超时、被 HP 抢、被选为 victim）怎么办？先把它的等待锁从队伍里拉出来（不然别人会被它白白堵住），再叫醒它自己去走回滚流程——这个「拉出来 + 叫醒」就是 `lock_cancel_waiting_and_release()`。

除了正常的 Commit/Rollback，**异常情况导致的事务终止**也会触发回滚与锁释放：线程被 KILL、锁等待超时、被更高优先级事务抢占、被死锁检测选为 victim。此时事务**可能还处于锁等待状态**，因此在进入事务回滚、释放全部锁之前，需要先把该事务从等待状态唤醒。这个动作由 **`lock_cancel_waiting_and_release()`**（[lock0lock.cc:5727-5741](storage/innobase/lock/lock0lock.cc#L5727-L5741)）完成：

```cpp
// [lock0lock.cc:5727-5741] 节选
void lock_cancel_waiting_and_release(trx_t *trx) {
  ut_ad(trx_mutex_own(trx));
  const auto lock = trx->lock.wait_lock.load();
  ut_ad(locksys::owns_lock_shard(lock));

  if (lock_get_type_low(lock) == LOCK_REC) {
    lock_rec_dequeue_from_page(lock);   /* 摘掉 WAITING 锁，并尝试授予后面的等待者 */
  } else {
    ut_ad(lock_get_type_low(lock) & LOCK_TABLE);
    lock_table_dequeue(lock);
  }

  lock_reset_wait_and_release_thread_if_suspended(lock); /* 唤醒线程 */
}
```

> **白话翻译**：`lock_cancel_waiting_and_release`：按类型摘掉 `wait_lock`（记录锁 `lock_rec_dequeue_from_page` / 表锁 `lock_table_dequeue`——摘除时也会尝试叫醒后面的等待者），然后 `lock_reset_wait_and_release_thread_if_suspended(lock)` 唤醒线程。

调用场景：

| 场景 | 调用点 | 说明 |
| --- | --- | --- |
| 锁等待超时 / KILL | `lock_wait_try_cancel()`（[lock0wait.cc:465-500](storage/innobase/lock/lock0wait.cc#L465-L500)，由 `lock_wait_check_and_cancel()` [lock0wait.cc:503-519](storage/innobase/lock/lock0wait.cc#L503-L519) 触发） | 设置 `trx->error_state = DB_LOCK_WAIT_TIMEOUT` 后取消等待；`timeout=false` 时是被 KILL 中断 |
| 死锁 victim | `lock_wait_rollback_deadlock_victim()`（[lock0wait.cc:694-710](storage/innobase/lock/lock0wait.cc#L694-L710)） | 先置 `was_chosen_as_deadlock_victim = true` |
| 高优先级事务强杀阻塞者 / KILL 连接 | `lock_cancel_if_waiting_and_release(TrxVersion)`（[lock0lock.cc:5853-5878](storage/innobase/lock/lock0lock.cc#L5853-L5878)；调用点 [trx0trx.cc:3523](storage/innobase/trx/trx0trx.cc#L3523)、[ha_innodb.cc:6525](storage/innobase/handler/ha_innodb.cc#L6525)） | 通过 `locksys::run_if_waiting()` 校验 trx 版本并仍在等待，再调用 `lock_cancel_waiting_and_release()` |

被唤醒的中断事务重新获得线程执行，在 `row_mysql_handle_errors()` 中完成回滚，并在回滚结束时由 `lock_trx_release_locks()` 释放剩余全部 Lock。

### 8.3 RC 下提前放锁：try_unlock 与 lock_rec_unlock

> **一句话**：为什么 RC 可以「中途放锁」？因为 RC 只要求「同一事务里已经**读到**的行别再变」；扫描时那些**没通过 WHERE** 的行、**Delete Mark** 的行本来就不可见，锁着它们纯属底层实现的多余动作，当场放掉不影响正确性。

前两种释放时机都符合直观的 2PL（在事务最后的放锁阶段进行）。但在 **Read Committed 及以下**隔离级别时，**事务运行中间**也可能发生放锁。

回顾 [3.2](#32-row_search_mvcc-的加锁主干)：SQL 层循环通过 `index_read` / `general_fetch` 调 `row_search_mvcc()`，无论是否有条件下推（ICP），InnoDB 都必须**先加锁，才能安全访问记录，之后才能判断记录是否满足条件**。遇到**不满足条件**（Server 层判断不符合 `WHERE`）或**被标为 Delete Mark**（InnoDB 层判断）的记录，为优化会在获取到记录之后再对该记录放锁。这个动作看似违背 2PL，但这些记录本身就是本次访问不可见的，不会破坏 RC 级别对「可重复读（已 READ 的行）」「不幻读？」的保证（RC 本就不排斥 Phantom；而可见行的锁仍持有到事务结束）。

注：原文写作 InnoDB 层的 `row_unlock_for_mysql`，本仓库已改名为 **`row_prebuilt_t::try_unlock()`**（[row0mysql.cc:2484-2560](storage/innobase/row/row0mysql.cc#L2484-L2560)，见 [3.4](#34-缩小加锁范围的三种优化)），它调用 `lock_rec_unlock()`：

```cpp
// [lock0lock.cc:3814-3872] 节选（有省略）
void lock_rec_unlock(trx_t *trx, const buf_block_t *block,
                     const rec_t *rec, lock_mode lock_mode) {
  ...
  locksys::Shard_latch_guard guard{UT_LOCATION_HERE, block->get_page_id()};
  trx_mutex_enter_first_of_two(trx);
  ...
  /* 找到本事务在该记录上的 LOCK_REC_NOT_GAP 锁 */
  lock_t *lock = lock_sys->rec_hash.find_on_record(rec_id, [&](lock_t *lock) {
    return lock->trx == trx && lock_get_mode(lock) == lock_mode &&
           lock_rec_get_rec_not_gap(lock);
  });
  if (lock != nullptr) {
    lock_rec_release(lock, heap_no);
    trx_mutex_exit(trx);
    return;
  }
  ...
}
```

> **白话翻译**：`lock_rec_unlock`：在 shard latch 下按「同事务、同模式、带 `LOCK_REC_NOT_GAP`」找到那把锁；找到就 `lock_rec_release(lock, heap_no)`（清位 + 叫号）；找不到就打印一条 `Unlock row could not find ...` 的日志。注意它只清位、不销毁锁对象。

`lock_rec_release()`（[lock0lock.cc:3797-3806](storage/innobase/lock/lock0lock.cc#L3797-L3806)）：

```cpp
static void lock_rec_release(lock_t *lock, ulint heap_no) {
  ut_ad(locksys::owns_page_shard(lock->rec_lock.page_id));
  ut_ad(!lock_get_wait(lock));
  ut_ad(lock_get_type_low(lock) == LOCK_REC);
  ut_ad(lock_rec_get_nth_bit(lock, heap_no));
  lock_rec_reset_nth_bit(lock, heap_no);

  lock_rec_grant_by_heap_no(lock, heap_no);
  MONITOR_INC(MONITOR_RECLOCK_GRANT_ATTEMPTS);
}
```

> **白话翻译**：`lock_rec_release`：先 `lock_rec_reset_nth_bit` 把该行的位清零，再 `lock_rec_grant_by_heap_no(lock, heap_no)` 看看有没有等待者能拿到这把刚放掉的锁。

**关键区别**：`lock_rec_unlock()` **只清除 `lock_t` 上 bitmap 的对应位，并不析构 `lock_t`**——被释放的 Lock 对象仍然留在 `rec_hash` 哈希表及事务的 `trx_locks` 链表中。原因：当前事务生命周期尚未结束，后续很可能还有更多锁申请；保留的 Lock 对象后续可以在 Fast 路径中重新置位后直接使用（[lock0lock.cc:1553-1577](storage/innobase/lock/lock0lock.cc#L1553-L1577) 的复用逻辑正依赖此特性），避免了频繁申请/析构锁对象。又因为 `lock_rec_unlock()` 要求该锁带 `LOCK_REC_NOT_GAP`，这也反向说明：只在 RC/RU（无 gap 锁）路径下才可能提前放锁。

**上手例子：RC 下的「先锁后放」**

```sql
-- 隔离级别：READ COMMITTED
-- T1：
SELECT * FROM t1 WHERE k1 = 10 AND content = 'zzz' FOR UPDATE;
```

`idx_k1` 上 `k1=10` 的两条记录 `(10,2)`、`(10,5)` 会被 InnoDB **先加锁**再返回给 Server；Server 用 `content='zzz'` 判断两行都不符合 `WHERE`，于是调用 `unlock_row()` → `row_prebuilt_t::try_unlock()` 把刚加的锁**当场放掉**。语句结束后再看 `performance_schema.data_locks`，这两行的行锁已经没了（只剩表级意向锁）。

反过来，如果 `content` 条件能命中，锁就会一直留到事务提交。这也解释了为什么 RC 在极端并发下仍可能死锁：**锁毕竟先加上过**，只是窗口很小。

前面提到的 `lock_duration_t::AT_LEAST_STATEMENT` 是一个**反例保护**：如果某把锁是唯一性检查在语句内需要的（`row_ins_set_rec_lock()` 传 `AT_LEAST_STATEMENT`），`lock_protect_locks_till_statement_end()` 会置 `trx->lock.inherit_all = true`（[lock0lock.cc:2415-2423](storage/innobase/lock/lock0lock.cc#L2415-L2423)），使 RC 下这些锁不会因 Purge 丢掉继承；语句结束时 `lock_on_statement_end()`（[trx0trx.cc:2564](storage/innobase/trx/trx0trx.cc#L2564)）清除标志。

### 8.4 XA PREPARE 时释放读锁

> **一句话**：这是原文没细说的第四种放锁时机——低隔离级别（RC 及以下）事务在 prepare 时，把「只锁 gap」的读锁先行释放，减少它挂着不放对别的会话造成的阻塞；实现上先尝试只拿分片锁的乐观路径，失败才退回全局独占。

trunk 中还有一个 8.0 原文未展开的放锁时机：**低隔离级别事务在 XA PREPARE 时释放部分读锁**。

`trx_prepare` 的尾部（[trx0trx.cc:3064-3075](storage/innobase/trx/trx0trx.cc#L3064-L3075)）：

```cpp
// [trx0trx.cc:3064-3075] 节选
  /* Release read locks after PREPARE for READ COMMITTED and lower. */
  if (trx->releases_gap_locks_at_prepare()) {   // isolation_level <= READ_COMMITTED
    /* Stop inheriting GAP locks. */
    trx->skip_lock_inheritance = true;

    /* Release only GAP locks for now. */
    lock_trx_release_read_locks(trx, true);
  }
```

> **白话翻译**：XA PREPARE 的收尾：RC 及以下的事务先设 `skip_lock_inheritance = true`（以后别再继承 gap 锁），再调 `lock_trx_release_read_locks(trx, true)`——只释放 gap 相关的读锁。

`lock_trx_release_read_locks(trx, only_gap)`（[lock0lock.cc:4071-4086](storage/innobase/lock/lock0lock.cc#L4071-L4086)）先尝试在**共享全局 latch 下逐 shard 重定位**（`try_release_read_locks_in_s_mode()`，[lock0lock.cc:3988-4040](storage/innobase/lock/lock0lock.cc#L3988-L4040)，最多重试 5 次），失败则退回到**独占全局 latch**（`try_release_read_locks_in_x_mode()`，[lock0lock.cc:4048-4068](storage/innobase/lock/lock0lock.cc#L4048-L4068)）。核心判断在 `lock_release_read_lock()`（[lock0lock.cc:3904-3926](storage/innobase/lock/lock0lock.cc#L3904-L3926)）：

```cpp
// [lock0lock.cc:3904-3925] 节选
static bool lock_release_read_lock(lock_t *lock, bool only_gap) {
  if (!lock->is_record_lock() || lock->is_insert_intention() ||
      lock->is_predicate()) {
    return false;                       /* AUTO_INC / 谓词 / 意向锁不放 */
  } else if (lock->is_gap()) {
    lock_rec_dequeue_from_page(lock);   /* Gap-only：整把释放 */
    return true;
  } else if (lock->is_record_not_gap() && only_gap) {
    return false;                       /* Record Lock 在 only_gap 模式不释放 */
  } else if (lock->mode() == LOCK_S && !only_gap) {
    lock_rec_dequeue_from_page(lock);   /* S Next Key Lock：整把释放 */
    return true;
  } else {
    lock_release_gap_lock(lock);        /* 把 Next Key Lock 降级为 Record Lock */
    return true;
  }
}
```

> **白话翻译**：PREPARE 时放锁的类型判定：不是记录锁 / 是插入意向 / 谓词锁 → 不放；纯 Gap 锁 → 整把释放；`REC_NOT_GAP` 且 `only_gap` → 保留；S 的 Next Key 且 `!only_gap` → 整把释放；其他（X 的 Next Key）→ `lock_release_gap_lock()` 把 gap 部分剥掉、降级为 Record Lock。

`lock_release_gap_lock()`（[lock0lock.cc:3876-3895](storage/innobase/lock/lock0lock.cc#L3876-L3895)）通过 `lock->unlock_gap_lock()` 把 `type_mode` 置为 `LOCK_REC_NOT_GAP`（[lock0priv.h:178-185](storage/innobase/include/lock0priv.h#L178-L185)），然后 `lock_rec_grant(lock)` 让等待者有机会获得释放出来的 gap 部分，并显式释放 supremum 上的位（supremum 锁总被视为 GAP）。

**效果一句话**：RC 事务在 `XA PREPARE` 之后——纯 Gap 锁直接释放；Next Key 锁去掉 gap 部分、**降级为 Record Lock**；Record Lock 原样保留。目的就是让「已经做完、只等协调者拍板」的事务尽量少挡别人的路。

### 8.5 授予与唤醒：lock_grant 与 lock_rec_grant_by_heap_no

> **一句话**：Grant 就是「叫号规则」——`lock_rec_grant_by_heap_no()` 给等待者排个先后（高优 → 权重大 → 队列位置），然后逐个试探：真没冲突就叫号（`lock_grant`），还冲突就更新它的等待便签（`blocking_trx`）。

当一把锁被释放后（含部分释放/清除 bitmap 位），等待在该锁上的其他事务有机会获得锁继续运行——这个过程就是 **Lock Grant**。上述几种放锁路径最终都会经 `lock_rec_grant()` → `lock_rec_grant_by_heap_no()`，或直接由 `lock_rec_release()` 调用，完成唤醒与授予。

**`lock_rec_grant_by_heap_no(in_lock, heap_no)`**（[lock0lock.cc:2100-2216](storage/innobase/lock/lock0lock.cc#L2100-L2216)）是 trunk 的调度核心：

```cpp
// [lock0lock.cc:2119-2187] 节选（有省略）
  in_lock->hash_table().find_on_record(rec_id, [&](lock_t *lock) {
    /* 把队列中的锁分成四类：
       - granted：已授予锁（一定在 waiting 之前）
       - waiting：高优先级事务的 waiting 锁
       - low_priority_heavier：低优先级但 schedule_weight > 1 的 waiting 锁
       - low_priority_light：低优先级且 schedule_weight <= 1 的 waiting 锁 */
    if (!lock->is_waiting()) {
      granted.push_back(lock);
      return false;
    }
    ...
    const auto blocking_trx = trx->lock.blocking_trx.load(std::memory_order_relaxed);
    /* 只考虑「本事务 in_trx 是其阻塞者」的等待者 */
    if (blocking_trx != in_trx) {
      return false;
    }
    if (trx_is_high_priority(trx)) {
      waiting.push_back(lock);
      return false;
    }
    const auto schedule_weight = trx->lock.schedule_weight.load(...);
    if (schedule_weight <= 1) {
      low_priority_light.push_back(lock);
      return false;
    }
    low_priority_heavier.push_back(LockDescriptorEx{schedule_weight, lock});
    return false;
  });

  /* 高权重在前，同权重按队列位置（stable_sort） */
  std::stable_sort(low_priority_heavier.begin(), low_priority_heavier.end(),
                   [](const LockDescriptorEx &a, const LockDescriptorEx &b) {
                     return (a.first > b.first);
                   });
  for (const auto &descriptor : low_priority_heavier) {
    waiting.push_back(descriptor.second);
  }
  waiting.insert(waiting.end(), low_priority_light.begin(),
                 low_priority_light.end());

  for (lock_t *wait_lock : waiting) {
    const lock_t *blocking_lock =
        lock_rec_has_to_wait_for_granted(wait_lock, granted, new_granted_index);
    if (blocking_lock == nullptr) {
      lock_grant(wait_lock);
      lock_rec_move_granted_to_front(wait_lock, rec_id);
      granted.push_back(wait_lock);       /* 新授予的锁也会阻塞后面的等待者 */
    } else {
      lock_update_wait_for_edge(wait_lock, blocking_lock);
    }
  }
```

> **白话翻译**：叫号的核心排序：先把队列里的锁分成 granted / HP waiters / 低优重权 / 低优轻权 四类；低优重权按 `schedule_weight` 降序 stable_sort，然后拼成「HP → 重权 → 轻权」的候选顺序；逐个用 `lock_rec_has_to_wait_for_granted` 试探，不冲突就 `lock_grant` + `move_to_front` + 加入 `granted` 列表，冲突就更新其 `blocking_trx` 边。

要点：

- **候选排序**：高优先级等待者（保持队列顺序） → 低优先级中 `schedule_weight > 1` 的按权重**降序稳定排序** → 低优先级 `weight <= 1` 的（保持队列顺序）。这就是 CATS 在授予时的体现：**权重越高（直接/间接阻塞事务越多）越先被唤醒**；
- **逐个检查**：对每个候选，用 `lock_rec_has_to_wait_for_granted()` 检查它是否与 `granted` 列表（含本轮新授予的）冲突；不冲突则 `lock_grant()` 并加入 `granted` 列表（因为新授予的锁可能阻塞后面的等待者）；冲突则 `lock_update_wait_for_edge()` 更新它的 `blocking_trx` 边；
- **`lock_grant()` 的语义**见 [6.5](#65-挂起与唤醒add_to_waitq-到-lock_wait_suspend_thread)：唤醒等待线程，线程从 `lock_wait_suspend_thread()` 返回后由执行层重试加锁（`row_search_mvcc` 中的 `lock_wait_or_error` / `row_mysql_handle_errors` 返回 true 让上层重试）。

**小例子：叫号顺序**

同一把锁释放后，队列里还等着三个事务：

| 等待者 | 特点 | `schedule_weight` | 叫号顺序 |
| --- | --- | --- | --- |
| W3 | 高优先级事务（HP） | 任意 | **第 1** |
| W2 | 普通事务，后面堵着 5 个事务 | 6 | **第 2** |
| W1 | 普通事务，后面没人等 | 1 | **第 3** |

如果没有 HP 事务，W2 会排在 W1 前面——这就是 CATS：「**堵的人多者先走**」。如果大家权重都 ≤1，就退化为按队列位置先来先得。

另外两个只针对单个等待锁的变体（队列中其他锁被授予后，需要重检查某个等待者的场景）：

- `lock_grant_or_update_wait_for_edge(lock)`（[lock0lock.cc:2226-2236](storage/innobase/lock/lock0lock.cc#L2226-L2236)）：`lock_has_to_wait_in_queue(lock)` 返回空则 `lock_grant(lock)`，否则更新 `blocking_trx` 边；
- `lock_grant_or_update_wait_for_edge_if_waiting(lock, releasing_trx)`（[lock0lock.cc:2242-2248](storage/innobase/lock/lock0lock.cc#L2242-L2248)）：仅当等待者当前正等 `releasing_trx` 时调用上一个函数。

唤醒本身的最终路径是 `lock_reset_wait_and_release_thread_if_suspended()` → `lock_wait_release_thread_if_suspended()` → `os_event_set(slot->event)`（[lock0wait.cc:361-420](storage/innobase/lock/lock0wait.cc#L361-L420)），与 [6.5](#65-挂起与唤醒add_to_waitq-到-lock_wait_suspend_thread) 的等待状态图对应。

### 8.6 FCFS 到 CATS

> **一句话**：从 FCFS 到 CATS，就是「叫号规则」从排队制改成影响力制——**谁后面堵的人多谁先走**，避免一个「关键大事务」被一串轻量小事务无限插队。

原文的背景回顾（8.0.3 起引入 CATS、8.0.20 彻底放弃 FCFS）在 trunk 中体现为上述 `lock_rec_grant_by_heap_no()` 的排序逻辑。合并原文与源码，可以概括为：

| 维度 | FCFS（旧） | CATS（trunk） |
| --- | --- | --- |
| 唤醒顺序 | 按加入 `rec_hash` 队列的先后（先来先得） | 高优先级优先 → `schedule_weight` 大者优先 → 权重相同按队列位置 |
| 权重含义 | 无 | 每把等待锁所属事务的 `trx->lock.schedule_weight` ≈ 直接/间接等待它的事务数（含时间维度的 long-wait boost） |
| 权重更新 | — | 后台 `lock_wait_timeout_thread` 每轮 `lock_wait_compute_and_publish_weights_except_cycles()`（[lock0wait.cc:1364-1375](storage/innobase/lock/lock0wait.cc#L1364-L1375)）；权重只影响授予顺序，不参与正确性判定 |
| 优点 | 简单、公平（按到达顺序） | 打破长事务链条：优先让阻塞了更多事务的「huge」事务推进，提升整体吞吐 |
| 代价 | 一个被阻塞的「关键事务」会被排在它后面的轻量事务无限插队 | 权重读取为 `memory_order_relaxed`，允许过期；`schedule_weight` 只影响调度顺序，不影响正确性 |

原文的引用论文（VLDB 2018）正是 CATS 算法的出处；trunk 的注释里也反复说明权重更新的及时性是为了性能而牺牲的（例如 [lock0wait.cc:1364-1375](storage/innobase/lock/lock0wait.cc#L1364-L1375) 以及 `lock_rec_grant_by_heap_no()` 中对 `schedule_weight` 的 `relaxed` 读取，[lock0lock.cc:2155-2168](storage/innobase/lock/lock0lock.cc#L2155-L2168)）。

> **白话小结**：锁有四种「下班」方式——事务结束**全放**（提交/回滚都走 `lock_trx_release_locks`）、异常终止先**取消等待**、RC 对不可见行**当场放**（只清 bitmap 位、不拆票）、XA PREPARE 时**放 gap 读锁**。放完锁要**叫号**：`lock_rec_grant_by_heap_no` 按「高优 → 权重 → 队列位置」排好队，逐个 `lock_grant` 叫醒。

---

## 9. 隐式锁和故障恢复

**一句话理解**：隐式锁就是「**口头约定**」——不办正式锁票，只在记录上留下「这笔是我改的」的记号（`DB_TRX_ID` / 页级 `PAGE_MAX_TRX_ID`）；谁来碰这条记录，就先查「这个事务还活着吗」，活着就替它补一张正式锁票。

加锁的时候需要申请内存空间、初始化 Lock 对象、持有全局/分片 latch 把 Lock 对象加入 `rec_hash` 以及事务的 `trx_locks` 链表——这些开销不可忽略。因此，InnoDB 在实现上做了一个优化：**隐式锁（Implicit Lock）**。在有明确 Record 写入的场景（如新记录的 Insert、或者 Record 修改之前的加锁），**如果不存在锁冲突，加锁过程是跳过的**；当后续有请求访问这条记录并尝试加锁时，再判断记录上有没有「隐式加锁」的存在，若有则先把它转换成显式的 `lock_t`。

### 9.1 隐式锁的核心思路

`lock0priv.h` 开头的大段注释给出了隐式锁的完整定义（[lock0priv.h:344-376](storage/innobase/include/lock0priv.h#L344-L376)），节选：

```text
// [lock0priv.h:344-363] 注释节选
An explicit record lock affects both the record and the gap before it.
An implicit x-lock does not affect the gap, it only locks the index
record from read or update.

If a transaction has modified or inserted an index record, then
it owns an implicit x-lock on the record. On a secondary index record,
a transaction has an implicit x-lock also if it has modified the
clustered index record, the max trx id of the page where the secondary
index record resides is >= trx id of the transaction (or database recovery
is running), and there are no explicit non-gap lock requests on the
secondary index record.
```

> **白话翻译**：源码里的「隐式锁定义」：显式锁同时影响记录和它左边的 gap；隐式 X 锁只锁记录本身、不锁 gap；事务只要修改/插入过某条记录，就自动拥有它的隐式 X 锁（二级索引还要看页上的 `PAGE_MAX_TRX_ID`）。

核心思路一句话：**利用记录上的事务 ID（聚簇索引的 `DB_TRX_ID`、二级索引页头的 `PAGE_MAX_TRX_ID`）结合事务系统的活跃事务列表，来「隐含」代表持有锁**。

打个比方：这就像共享文档的「最后编辑人」——不用在门口挂锁，只要看到这一行是**尚未提交的人**改的，后来者就得等他提交或回滚。

- **主键上的判断比较简单**：记录上直接有 `DB_TRX_ID`。读这个 ID，若对应事务仍活跃，则记录仍被该事务隐式持有 X 锁；
- **二级索引上复杂得多**：二级索引记录上没有 `DB_TRX_ID`。需要回表主索引，判断「是否有一个**最新的、尚未提交的事务**可能造成了我们看到的这条二级索引记录」——如果存在，就认为存在隐式锁需要升级为显式锁。

隐式锁在源码中通过三组函数完成：

| 环节 | 函数 | 位置 |
| --- | --- | --- |
| 主键隐式锁判定 | `lock_clust_rec_some_has_impl()` | [lock0priv.ic:52-59](storage/innobase/include/lock0priv.ic#L52-L59) |
| 二级索引隐式锁判定 | `lock_sec_rec_some_has_impl()` → `row_vers_impl_x_locked()` | [lock0lock.cc:972-1007](storage/innobase/lock/lock0lock.cc#L972-L1007)、[row0vers.cc:529-575](storage/innobase/row/row0vers.cc#L529-L575) |
| 隐式 → 显式转换 | `lock_rec_convert_impl_to_expl()` → `lock_rec_convert_impl_to_expl_for_trx()` | [lock0lock.cc:5197-5237](storage/innobase/lock/lock0lock.cc#L5197-L5237)、[lock0lock.cc:5141-5195](storage/innobase/lock/lock0lock.cc#L5141-L5195) |

调用时机：在所有可能给记录加显式锁的入口——`lock_clust_rec_read_check_and_lock()`（[lock0lock.cc:5425-5427](storage/innobase/lock/lock0lock.cc#L5425-L5427)）、`lock_sec_rec_read_check_and_lock()`（[lock0lock.cc:5376-5378](storage/innobase/lock/lock0lock.cc#L5376-L5378)）、`lock_clust_rec_modify_check_and_lock()`（[lock0lock.cc:5274](storage/innobase/lock/lock0lock.cc#L5274)）——都在持锁并调用 `lock_rec_lock()` **之前**先调用 `lock_rec_convert_impl_to_expl()`。

### 9.2 主键上的隐式锁判断

> **一句话**：主键最简单——记录上自带「身份证」。直接读记录里的 `DB_TRX_ID`，再去活跃事务名单里查「他还在不在干活」。

主键索引上的判断非常简单（[lock0priv.ic:52-59](storage/innobase/include/lock0priv.ic#L52-L59)）：

```cpp
// [lock0priv.ic:52-59] 节选
static inline trx_id_t lock_clust_rec_some_has_impl(
    const rec_t *rec, const dict_index_t *index, const ulint *offsets) {
  ut_ad(index->is_clustered());
  ut_ad(page_rec_is_user_rec(rec));
  return (row_get_rec_trx_id(rec, index, offsets));  /* 读记录上的 DB_TRX_ID */
}
```

> **白话翻译**：主键隐式锁判定就这么朴素：直接 `row_get_rec_trx_id(rec, index, offsets)` 把记录上的 `DB_TRX_ID` 读出来返给调用方。

`lock_rec_convert_impl_to_expl()` 拿到这个 `trx_id` 后调用 **`trx_rw_is_active(trx_id, true)`**（[trx0sys.ic:140-181](storage/innobase/include/trx0sys.ic#L140-L181)）确认写这条记录的事务是否仍活跃：

```cpp
// [trx0sys.ic:140-176] 节选
static inline trx_t *trx_rw_is_active(trx_id_t trx_id, bool do_ref_count) {
  ut_ad(trx_id < trx_sys_get_next_trx_id_or_no());
  auto &shard = trx_sys->get_shard_by_trx_id(trx_id);
  /* 快速排除：trx_id 比该 shard 的最小活跃 id 还小 → 必然已不活跃 */
  if (trx_id < shard.active_rw_trxs.peek().min_id()) {
    return nullptr;
  }
  return trx_sys->latch_and_execute_with_active_trx(
      trx_id,
      [&](trx_t *trx) {
        if (trx != nullptr && do_ref_count) {
          trx_reference(trx);      /* 引用计数：防止 trx 在使用中被释放 */
        }
        return trx;
      },
      UT_LOCATION_HERE);
}
```

> **白话翻译**：`trx_rw_is_active`：先用 `min_id` 快速排除「id 太小、不可能还活着」；不排除就进该 shard 的 `active_rw_trxs` 表查，查到且 `do_ref_count` 就 `trx_reference()` 增加引用计数后返回。

- 活跃事务 shard 按 `trx_id` 分区（`trx_sys->shards`），`min_id` 是快速下界；找不到则返回 `nullptr`，说明写入事务已提交或已被回收，**记录上没有隐式锁**，可以安全地继续加锁；
- 找到则 `trx_reference(trx)` 增加引用计数，后续在 `lock_rec_convert_impl_to_expl_for_trx()` 中把隐式锁转换成一个**显式 `lock_t`**（挂到这个仍活跃的事务名下）——这样后来者就会正常地与它做冲突判断并等待。

### 9.3 二级索引上的隐式锁判断

**二级索引没有身份证，只能查「族谱」**：翻主索引记录的 Undo 版本链，找出「是谁把它改成现在这样」。

**为什么复杂**：二级索引记录上没有 `DB_TRX_ID`，也没有「这条记录是谁改的」的直接信息。要判断二级索引记录 `S` 是否被某个活跃事务隐式持有 X 锁，必须回表对应的聚簇索引记录 `C`，结合 `C` 的 `DB_TRX_ID` 和 Undo 版本链判断：**是否存在一个活跃事务 t，使得 `S` 的当前状态是由 `C` 的版本链上从 t 之前到 t 的变化所产生的**。

入口是 `lock_sec_rec_some_has_impl()`（[lock0lock.cc:972-1007](storage/innobase/lock/lock0lock.cc#L972-L1007)）：

```cpp
// [lock0lock.cc:972-1007] 节选（有省略）
static trx_t *lock_sec_rec_some_has_impl(const rec_t *rec, dict_index_t *index,
                                         const ulint *offsets) {
  ...
  const page_t *page = page_align(rec);
  max_trx_id = page_get_max_trx_id(page);

  /* 只有当页面的 PAGE_MAX_TRX_ID 足够新（或正在恢复）时，
     才可能有事务在该记录上持有隐式 x 锁。*/
  if (!recv_recovery_is_on() && !can_older_trx_be_still_active(max_trx_id)) {
    trx = nullptr;
  } else if (!lock_check_trx_id_sanity(max_trx_id, rec, index, offsets)) {
    trx = nullptr;      /* 页面可能损坏：保守返回 0 */
  } else {
    trx = row_vers_impl_x_locked(rec, index, offsets);
  }
  return (trx);
}
```

> **白话翻译**：二级索引隐式锁判定：先看 `PAGE_MAX_TRX_ID`——不在恢复且「这个页最大事务号早于最小活跃 id」就直接判无隐式锁；否则做 `lock_check_trx_id_sanity` 校验，通过后 `row_vers_impl_x_locked()` 回表翻版本链。

- **快速路径**：`PAGE_MAX_TRX_ID` 代表「最后一笔修改该二级索引 page 的事务 ID」。只有 `max_trx_id` 大于等于「当前最小可能活跃事务 ID 下界」时才可能还有活跃事务（`can_older_trx_be_still_active()` 基于 `Trx_by_id_with_min` 的更精确下界，[lock0lock.cc:947-961](storage/innobase/lock/lock0lock.cc#L947-L961)）；否则直接返回空；
- **恢复期间**：`recv_recovery_is_on()` 时不能信任 `PAGE_MAX_TRX_ID`（它不写 log，恢复时可能不准），必须走回表判断；
- **回表判断**：`row_vers_impl_x_locked()`（[row0vers.cc:529-575](storage/innobase/row/row0vers.cc#L529-L575)）→ `row_vers_impl_x_locked_low()`（[row0vers.cc:299-527](storage/innobase/row/row0vers.cc#L299-L527)）。该函数在 [row0vers.cc:308-486](storage/innobase/row/row0vers.cc#L308-L486) 有非常长的注释，用 `S matches C[t]`、`S corresponds-to C[t]`、`S was-authored-by C[t]` 等定义严格描述了算法，这里给出结论性概括：

```mermaid
flowchart TD
    S(["二级索引记录 S<br/>（二级索引列 + 主键列，可能带 Delete Mark）"]) --> C["回表找到聚簇记录 C（当前版本）"]
    C --> T["读 C 的 DB_TRX_ID"]
    T --> ACT{"该 trx_id 仍活跃？"}
    ACT -- "否" --> NONE["返回 nullptr<br/>S 上没有隐式锁"]
    ACT -- "是" --> LOOP["沿 C 的 undo 版本链回溯<br/>从当前版本 t 开始，只要 C[t].trx_id == trx_id，<br/>就检查 S 与 C[t-1] 是否一致（corresponds-to 断裂）"]
    LOOP -->|"找到断裂：S 正是这次修改产生的"| FOUND["返回 trx<br/>S 上有隐式 X 锁"]
    LOOP -->|"无法确认（历史不全 / 虚列缺失）"| NONE

    classDef rec fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    classDef proc fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    classDef cond fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100
    classDef good fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    classDef none fill:#ECEFF1,stroke:#90A4AE,color:#546E7A
    class S,C rec
    class T,LOOP proc
    class ACT cond
    class FOUND good
    class NONE none
```

`row_vers_impl_x_locked_low()` 的关键策略（源码注释声称**可以返回 false positive 但绝不返回 false negative**，调用方会再确认事务是否真正活跃）：

- 只读取当前 `C` 的 `trx_id`（以及必要的 Undo 历史），**尽量避免看 `C` 当前版本的字段值**（虚拟列可能昂贵且不存储在聚簇索引里）；
- 若当前 `C` 的 `trx_id` 已不活跃 → 不可能有其他更老版本的 `trx_id` 仍活跃，直接返回空；
- 从最新版本往回回溯，比较二级索引记录 `S` 与聚簇记录的相邻版本，找出 `S` 的 Delete Mark 状态与字段值在哪个版本发生变化（即 `S was-authored-by C[t]`）；若该版本对应的事务仍活跃，则返回该事务（持引用计数）；
- 注释里还详细处理了「Undo 历史被截断」「虚拟列缺失」等边界（[row0vers.cc:480-486](storage/innobase/row/row0vers.cc#L480-L486)）。

原文提到的流程图（`lock_impl.png`）描述的正是这条链路的细化版；原文还推荐了外部文章《Deep Dive into MySQL - Implicit Locks》作为补充材料。

### 9.4 隐式锁转显式锁

> **一句话**：转换就是「口头约定 → 白纸黑字」——确认原写入事务还活着，就替它补一张正式锁票（`LOCK_REC | LOCK_X | LOCK_REC_NOT_GAP`），从此后来者按正常流程排队即可。

`lock_rec_convert_impl_to_expl()`（[lock0lock.cc:5197-5237](storage/innobase/lock/lock0lock.cc#L5197-L5237)）是统一入口：

```cpp
// [lock0lock.cc:5208-5236] 节选
  if (index->is_clustered()) {
    trx_id_t trx_id = lock_clust_rec_some_has_impl(rec, index, offsets);
    trx = trx_rw_is_active(trx_id, true);          /* 主键：读 DB_TRX_ID */
  } else {
    ut_ad(!dict_index_is_online_ddl(index));
    trx = lock_sec_rec_some_has_impl(rec, index, offsets);  /* 二级索引：回表回溯 */
    ...
  }

  if (trx != nullptr) {
    ulint heap_no = page_rec_get_heap_no(rec);
    ut_ad(trx_is_referenced(trx));
    /* 若该事务仍活跃且记录上没有它的显式 X 锁，则替它建一把 */
    lock_rec_convert_impl_to_expl_for_trx(block, rec, index, offsets, trx,
                                          heap_no);
  }
```

> **白话翻译**：转换入口的分流：主键读 `DB_TRX_ID` → `trx_rw_is_active(trx_id, true)`；二级索引调 `lock_sec_rec_some_has_impl()`。只要拿到了活跃事务 `trx`，就调 `lock_rec_convert_impl_to_expl_for_trx()` 替它补一把显式锁。

`lock_rec_convert_impl_to_expl_for_trx()`（[lock0lock.cc:5141-5195](storage/innobase/lock/lock0lock.cc#L5141-L5195)）：

```cpp
// [lock0lock.cc:5170-5192] 节选（有省略）
    trx_mutex_enter(trx);

    ut_ad(!index->is_clustered() ||
          trx->id ==
              lock_clust_rec_some_has_impl(
                  rec, index,
                  offsets ? offsets : Rec_offsets().compute(rec, index)));

    if (!trx_state_eq(trx, TRX_STATE_COMMITTED_IN_MEMORY) &&
        !lock_rec_has_expl(LOCK_X | LOCK_REC_NOT_GAP, block, heap_no, trx)) {
      /* 替隐式锁持有者建一把显式 X 锁（只锁记录，不锁 gap） */
      ulint type_mode = (LOCK_REC | LOCK_X | LOCK_REC_NOT_GAP);
      lock_rec_add_to_queue(type_mode, block, heap_no, index, trx, true);
    }

    trx_mutex_exit(trx);
  }
  trx_release_reference(trx);
```

> **白话翻译**：替隐式锁持有者补票：在 `trx_mutex` 下复核——事务还没进入 `COMMITTED_IN_MEMORY`、且记录上还没有它的 `LOCK_X | LOCK_REC_NOT_GAP` 显式锁，就 `lock_rec_add_to_queue(LOCK_REC | LOCK_X | LOCK_REC_NOT_GAP, ...)` 建一把；最后 `trx_release_reference(trx)`。

几个细节：

1. **锁模式固定为 `LOCK_REC | LOCK_X | LOCK_REC_NOT_GAP`**：隐式锁等价于记录上的 X 锁且**不包含 gap**（[lock0priv.h:344-346](storage/innobase/include/lock0priv.h#L344-L346)）；
2. **引用计数保护**：`trx_rw_is_active(trx_id, true)` 增加引用计数，防止事务在转换过程中提交并被释放；转换结束后 `trx_release_reference(trx)`；
3. **状态复核**：在 `trx_mutex` 保护下检查 `trx_state_eq(trx, TRX_STATE_COMMITTED_IN_MEMORY)`——因为隐式锁的释放时机正是事务状态变为 `TRX_STATE_COMMITTED_IN_MEMORY` 的那一刻（见 `trx_release_impl_and_expl_locks()` 的注释，[trx0trx.cc:1920-1934](storage/innobase/trx/trx0trx.cc#L1920-L1934)）；
4. **幂等**：若隐式锁持有者已经有 `LOCK_X | LOCK_REC_NOT_GAP` 显式锁（例如之前已被别人转换过），不重复创建；
5. 转换完成后，后到的请求者在 `lock_rec_lock()` 里就能看到这把**显式锁**，按普通规则等待/冲突判断。

**对隐式锁持有者自身**：因为它已「隐式持有 X 锁」，任何冲突判断时应视为已持有 X 记录锁、不会等待（这正是 `lock_rec_has_expl()` 的判定对象——转换之后）。隐式锁对象随事务提交/回滚、`trx_erase_lists()` 移出活跃事务列表而自然失效。

**上手例子 1：一次没提交的 INSERT 如何挡住别人**

| 顺序 | T1 | T2 | 幕后发生了什么 |
| --- | --- | --- | --- |
| 1 | `BEGIN; INSERT INTO t1 VALUES (6, 15, 'new');` | | 没遇到任何冲突 → **不创建行级 `lock_t`**，只在主键记录上写 `DB_TRX_ID = T1`（隐式锁）；`performance_schema.data_locks` 里看不到行级锁 |
| 2 | | `SELECT * FROM t1 WHERE id = 6 FOR UPDATE;` | 主键定位到 `id=6`；加锁前先 `lock_rec_convert_impl_to_expl()`：读到 `DB_TRX_ID = T1` 且 T1 活跃 → **替 T1 补一把显式 X 锁** → T2 的 X 请求冲突 → T2 等待 |
| 3 | `COMMIT;` | | T1 提交放锁 → T2 被叫醒，拿到锁并读到 `id=6` |

**上手例子 2：二级索引上的隐式锁（要回表「查族谱」）**

```sql
-- T1（未提交）：
BEGIN; UPDATE t1 SET k1 = 12 WHERE id = 2;   -- 把 id=2 的 k1 从 10 改成 12
-- T2：
SELECT * FROM t1 WHERE k1 = 12 FOR SHARE;
```

- `idx_k1` 上新出现的记录 `(12,2)` 是 T1 改出来的，但二级索引记录上**没有事务号**；
- T2 加锁前要先判断它有没有隐式锁：`PAGE_MAX_TRX_ID` 很新 → 回表主索引 `id=2` → 看到 `DB_TRX_ID = T1` 且 T1 活跃、Undo 版本链对得上 → 认定 `(12,2)` 有 T1 的隐式 X 锁 → **替 T1 补一把显式锁** → T2 等待。

### 9.5 故障恢复中的隐式锁

> **一句话**：崩溃重启后内存锁全没了，但**记录上的事务号还在、未提交事务的 Undo 还在**——「锁丢了」这件事被隐式锁机制天然接住。

除了对加锁开销的优化，隐式锁在**故障恢复阶段**也起着关键作用。

从前文可知，**所有加锁状态都只维护在内存中，并没有持久化**。一旦发生故障重启，这些加锁信息全部丢失，但**事务及其修改还在**。InnoDB 的恢复流程：

1. **Redo 回放**：把 Page 级别的修改还原到最新（见 [Redo 文档](/posts/mysql/innodb-redo-log/)）；
2. **重建活跃事务**：扫描已经被 Redo 还原到最新的 Undo Log Page 中的活跃事务信息（Undo 细节见 [Undo 文档](/posts/mysql/innodb-undo-log/)），拿到尚未提交的事务列表；`trx_lists_init_at_db_start()`（[trx0trx.cc:1149-1187](storage/innobase/trx/trx0trx.cc#L1149-L1187)）通过 `trx_resurrect()`（[trx0trx.cc:1081 起](storage/innobase/trx/trx0trx.cc#L1081)）为每个未提交事务**重新创建 `trx_t` 内存结构**，加回 `rw_trx_list` / `rw_trx_ids`（[trx0trx.cc:1180-1186](storage/innobase/trx/trx0trx.cc#L1180-L1186)），并在后台**异步回滚**；
3. **恢复期间的并发服务**：在后台回滚这些事务的过程中，InnoDB **已经在接受并处理新的用户请求**了，需要保证新用户事务与后台回滚事务之间的正确性。此时这些「缺乏内存 Lock 信息、但其实已经被修改」的记录，**天然构成了一种隐式锁场景**：

```cpp
// [lock0lock.cc:986-992] 节选：lock_sec_rec_some_has_impl
/* Some transaction may have an implicit x-lock on the record only
if the max trx id for the page >= min trx id for the trx list, or
database recovery is running. We do not write the changes of a page
max trx id to the log, and therefore during recovery, this value
for a page may be incorrect. */
if (!recv_recovery_is_on() && !can_older_trx_be_still_active(max_trx_id)) {
```

> **白话翻译**：这一段就是「恢复期间不看 `PAGE_MAX_TRX_ID`」的原因注释：页面的 max trx id 不写 redo，恢复时可能不准；所以 `recv_recovery_is_on()` 为真时必须老老实实回表判断。

- 恢复期间 `recv_recovery_is_on()` 为真，**不会**用可能失真的 `PAGE_MAX_TRX_ID` 来排除隐式锁；
- 新事务通过隐式锁的发现（`lock_rec_convert_impl_to_expl()` 读到回滚事务 ID）与转换机制——`trx_rw_is_active()` 能在活跃事务列表中找到这些被 resurrect 的事务——**自然而然地解决**了「锁表是空的，但记录确实被未提交事务改过」的问题：新事务被迫等待（或在 CR 下读取 Undo 版本），直到后台回滚/提交完成；
- 如果回滚事务后来被回滚完成、从活跃列表移除，隐式锁也随之失效（其修改已被 Undo 撤销）。

**恢复过程的小例子**：T1 执行了 `INSERT ...`（或 `UPDATE ...`）没提交 → 突然断电 → 重启：

1. **Redo 回放**：把 T1 改过的页恢复出来——包括那条记录上的 `DB_TRX_ID = T1`；
2. **重建活跃事务**：扫 Undo 发现 T1 还活着 → `trx_resurrect()` 把 T1 的 `trx_t` 重建出来，安排后台回滚；
3. **新请求进来**：T2 执行 `UPDATE t1 SET content='z' WHERE id=6;`——内存里没有任何显式锁，但记录上 `DB_TRX_ID = T1`、T1 在活跃名单里 → 触发隐式锁转换 → T2 等待，直到后台把 T1 回滚完成。

可以说，隐式锁把「**事务状态（活跃列表 + 记录上的 trx_id）**」当作锁系统的持久化替代品，让 InnoDB 无需持久化任何 Lock 记录就能在崩溃恢复后继续正确工作。

> **白话小结**：隐式锁是「**口头约定**」——改完记录不办正式锁票，只靠记录上的事务号记账；谁来碰这条记录，就先查「这个事务还活着吗」，活着就替它补票（主键读 `DB_TRX_ID` 一步到位；二级索引要回表翻 Undo 版本链「查族谱」）。这一招同时省了两笔钱：**建锁的开销**，以及**崩溃后锁丢失的问题**。

---

## 10. 物理层修改

**一句话理解**：锁是按「第几页、第几个位置（heap_no）」记的。记录一旦挪窝（插入、删除、搬家、整页重排、页分裂/合并），锁就得跟着换门牌号——但**排队规则（谁等谁）不能因此乱掉**，所以每种物理变动都配了一个专门的锁迁移函数。可以记一个总原则：**「谁的锁保护了哪段区间，区间怎么变，锁就照旧保护那批行」**。

Lock 是一个**逻辑层**的概念，负责事务之间访问数据库的正确性；但维护 Lock 本身的结构（`rec_hash` 哈希表、bitmap、heap_no）又是**物理层**的。因此，当记录的物理位置发生变化时，不可避免地要对 Lock 做出调整，并且这个过程中**完全不应该影响 Lock 的逻辑语义**（事务之间的等待与被等待关系）。

原文小结了所有物理变化导致锁变化的操作，并强调「这些调整一定要持有 Lock Sys 的大 Mutex」。在 trunk 中，这个「大 Mutex」已经换成 `lock_sys` 的**分片 latch**：涉及单个/两个 Page 的操作使用 `locksys::Shard_latch_guard` / `Shard_latches_guard`（如 [lock0lock.cc:2681-2682](storage/innobase/lock/lock0lock.cc#L2681-L2682)、[lock0lock.cc:2907-2908](storage/innobase/lock/lock0lock.cc#L2907-L2908)），阻止同时刻其他锁判断/申请/释放流程对这些队列的访问。

### 10.1 新 Record 插入：lock_update_insert

> **一句话**：插入 = 把一段区间**劈成两半**。原来某事务在右边记录上挂了一把 Next Key Lock 守着整段；新记录插进来后，它得在新记录上「继承」一把对应的 Gap 锁，才能继续守住被劈出去的左半边。

前面说过，InnoDB 通过对区间的右边界加 `LOCK_ORDINARY`（Next Key Lock）或 `LOCK_GAP` 来保护区间。当新 Record 插入完成后，原来的区间被**切分**成前后两段；如果之前已有在这个大区间上等待的锁，这种切分会导致其保护的区间**范围不足**。因此，InnoDB 会通过 **`lock_update_insert()`**（[lock0lock.cc:3134-3155](storage/innobase/lock/lock0lock.cc#L3134-L3155)）让**所有后继节点上的区间保护锁继承一份到新 Record 上，作为 `LOCK_GAP`**，仍由原事务持有：

```cpp
// [lock0lock.cc:3134-3155] 节选
void lock_update_insert(const buf_block_t *block, const rec_t *rec) {
  uint16_t receiver_heap_no;
  uint16_t donator_heap_no;

  ut_ad(block->frame == page_align(rec));

  /* Inherit the gap-locking locks for rec, in gap mode, from the next
  record */
  if (page_rec_is_comp(rec)) {
    receiver_heap_no = rec_get_heap_no_new(rec);
    donator_heap_no = rec_get_heap_no_new(page_rec_get_next_low(rec, true));
  } else {
    receiver_heap_no = rec_get_heap_no_old(rec);
    donator_heap_no = rec_get_heap_no_old(page_rec_get_next_low(rec, false));
  }

  lock_rec_inherit_to_gap_if_gap_lock(block, receiver_heap_no, donator_heap_no);
}
```

> **白话翻译**：`lock_update_insert`：找到新记录和它的后继（`page_rec_get_next_low`），把两者的 heap_no 交给 `lock_rec_inherit_to_gap_if_gap_lock()`——后继上的 gap 类锁复制一份到新记录上。

`lock_rec_inherit_to_gap_if_gap_lock()`（[lock0lock.cc:2485-2504](storage/innobase/lock/lock0lock.cc#L2485-L2504)）只继承「**gap 类型**」的锁——即 `LOCK_GAP` / `LOCK_ORDINARY`（`!rec_not_gap`）或 supremum 上的锁；`LOCK_REC_NOT_GAP`、`LOCK_INSERT_INTENTION` 不继承：

```cpp
// [lock0lock.cc:2495-2503] 节选
  lock_sys->rec_hash.find_on_record(RecID{block, heap_no}, [&](lock_t *lock) {
    if (!lock->trx->skip_lock_inheritance &&
        !lock_rec_get_insert_intention(lock) &&
        (heap_no == PAGE_HEAP_NO_SUPREMUM || !lock_rec_get_rec_not_gap(lock))) {
      lock_rec_add_to_queue(LOCK_REC | LOCK_GAP | lock_get_mode(lock), block,
                            heir_heap_no, lock->index, lock->trx);
    }
    return false;
  });
```

> **白话翻译**：继承过滤：跳过 `skip_lock_inheritance` 的事务、跳过插入意向锁，只对 gap 类（`!rec_not_gap`）或 supremum 上的锁，调用 `lock_rec_add_to_queue(LOCK_REC | LOCK_GAP | 原模式, ...)` 给继承者加一把 gap 锁。

原文的示例：插入 `10005` 之前 `10010` 上存在一个 Next Key Lock（`LOCK_ORDINARY`，保护 `(..., 10010]`）；插入 `10005` 后区间被拆分为 `(..., 10005]` 与 `(10005, 10010]`，所以 `10005` 从 `10010` 继承一个 `LOCK_GAP`，仍由原来事务持有：

```mermaid
flowchart LR
    subgraph BEFORE["插入 10005 之前"]
      direction LR
      B1["..."] -->|"gap"| B2["10010<br/>LOCK_X | LOCK_ORDINARY<br/>（原事务持有，保护 (..., 10010]）"]
    end
    subgraph AFTER["插入 10005 之后：区间被一分为二"]
      direction LR
      A1["..."] -->|"gap"| A2["10005<br/>LOCK_X | LOCK_GAP<br/>（从 10010 继承）"]
      A2 -->|"gap"| A3["10010<br/>LOCK_X | LOCK_ORDINARY<br/>（原事务继续持有）"]
    end
    BEFORE ==> AFTER

    classDef plain fill:#ECEFF1,stroke:#90A4AE,color:#546E7A
    classDef nk fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    classDef gap fill:#FFF8E1,stroke:#F9A825,stroke-width:1.5px,color:#795548
    class B1,A1 plain
    class B2,A3 nk
    class A2 gap
    style BEFORE fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
    style AFTER fill:#F6FBF6,stroke:#A5D6A7,stroke-dasharray:4 3
```

调用点：`btr_cur_optimistic_insert()` 末尾与 `btr_cur_pessimistic_insert()` 末尾，仅当 `inherit == true`（即 `lock_rec_insert_check_and_lock()` 发现后继记录上有锁）时调用（[btr0cur.cc:2890-2892](storage/innobase/btr/btr0cur.cc#L2890-L2892)、[btr0cur.cc:3056-3061](storage/innobase/btr/btr0cur.cc#L3056-L3061)）。

**什么时候会真的发生「插入继承」？** 典型场景是**同一个事务先锁住一段区间、又往区间里插了一条记录**（自己不会挡自己）：例如事务 T 在 RR 下先把 `(10, 15]` 锁住，接着 T 自己插入 `id=12`。原来挂在 `15` 上的 Next Key Lock 现在只覆盖 `(12, 15]` 了，新记录 `12` 必须从 `15` 那里继承一把 `Lock_X | LOCK_GAP`（覆盖 `(10, 12)`），原来的区间保护才不缩水——这正是 `lock_update_insert()` 干的事。

### 10.2 Record 真正删除：lock_update_delete

> **一句话**：物理删除 = 两条区间**合并成一条**。Purge 真删掉一条带删除线的记录时，它身上所有保护空当的锁要「过继」给后继记录（RR 下连 Record Lock 也会被放大成 Gap Lock），再把它自己的位清掉。

由于采用了 Ghost Record 方式，用户请求的「删除」被变成一次 Delete Mark 修改，从而避免 Delete 过程对区间锁的依赖。但最终在 **Undo Purge** 流程中，被 Delete Mark 的记录还是会被**物理删除**（`btr_cur_optimistic_delete_func()` [btr0cur.cc:4559](storage/innobase/btr/btr0cur.cc#L4559)、`btr_cur_pessimistic_delete()` [btr0cur.cc:4715](storage/innobase/btr/btr0cur.cc#L4715) 中调用 `lock_update_delete()`）。删除之后，原来的前后两个区间**合并**成一个大的区间，因此 InnoDB 会通过 **`lock_update_delete()`**（[lock0lock.cc:3160-3184](storage/innobase/lock/lock0lock.cc#L3160-L3184)）把要删除 Record 上所有「Gap 保护锁」**继承一份到其后继节点**上，仍由原事务持有：

```cpp
// [lock0lock.cc:3160-3184] 节选
void lock_update_delete(const buf_block_t *block, const rec_t *rec) {
  ...
  locksys::Shard_latch_guard guard{UT_LOCATION_HERE, block->get_page_id()};

  /* Let the next record inherit the locks from rec, in gap mode */
  lock_rec_inherit_to_gap(block, block, next_heap_no, heap_no);

  /* Reset the lock bits on rec and release waiting transactions */
  lock_rec_reset_and_release_wait(block, heap_no);
}
```

> **白话翻译**：`lock_update_delete`：算好要删记录的 heap_no 和后继的 heap_no → 让后继通过 `lock_rec_inherit_to_gap` 继承该记录上的锁（变成 gap）→ `lock_rec_reset_and_release_wait` 清掉被删记录的位并唤醒等在上面的线程。

原文特别提醒：**在 Read Repeatable 隔离级别下，要删除 Record 上的 `LOCK_REC_NOT_GAP`（Record Lock）也会被后继节点继承为一个 `LOCK_GAP`**，存在**锁类型放大**：

- `lock_rec_inherit_to_gap()`（[lock0lock.cc:2429-2480](storage/innobase/lock/lock0lock.cc#L2429-L2480)）在 RR 下对所有非 `INSERT_INTENTION` 的锁（含 `REC_NOT_GAP`）都继承为 gap 锁；
- 在 RC 及以下（`lock->trx->skip_gap_locks()` 为真）**默认不继承**（否则 RC 会凭空多出 gap 锁），但 `trx->lock.inherit_all`（唯一性检查 `AT_LEAST_STATEMENT` 锁）是例外（[lock0lock.cc:2470-2479](storage/innobase/lock/lock0lock.cc#L2470-L2479)）；表级别 `index->table->skip_gap_locks()`（DD/SDI 表）也不继承。

```mermaid
flowchart LR
    subgraph BEFORE["物理删除之前"]
      direction LR
      B1["前驱"] -->|"gap"| B2["要删除的 R<br/>持有 Lock_X | LOCK_REC_NOT_GAP<br/>（RR 事务）"]
      B2 -->|"gap"| B3["后继 S"]
    end
    subgraph AFTER["物理删除之后：两段区间合并"]
      direction LR
      A1["前驱"] -->|"合并后的 gap"| A2["后继 S<br/>继承了一把 LOCK_X | LOCK_GAP"]
    end
    BEFORE ==> AFTER

    classDef plain fill:#ECEFF1,stroke:#90A4AE,color:#546E7A
    classDef victim fill:#FFEBEE,stroke:#C62828,stroke-width:1.5px,color:#B71C1C
    classDef heir fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    class B1,B3,A1 plain
    class B2 victim
    class A2 heir
    style BEFORE fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
    style AFTER fill:#F6FBF6,stroke:#A5D6A7,stroke-dasharray:4 3
```

**什么时候会真的发生「过继」？** 设想事务 A（短事务）执行 `DELETE FROM t1 WHERE k1 = 10;` 并提交，`(10,2)`、`(10,5)` 变成了删除线记录；随后事务 B 在 RR 下做范围加锁 `SELECT * FROM t1 WHERE k1 >= 10 FOR UPDATE`——扫描时这些删除线记录虽然不会返回给用户，但**照样会被锁上**（见 [3.3](#33-加锁规则总括)「所有扫描到的记录」）。之后后台 Purge 真正删掉这些记录时，B 的锁就被「过继」给后继记录（变成 Gap Lock），B 保护的区间不会缩水。

### 10.3 Record 修改与 Infimum 暂存

> **一句话**：记录变胖要挪窝，锁怎么办？先寄存在本页的 `infimum` 上（它正常情况下从不带锁，是个空抽屉），搬完再从抽屉里取出来挂到新位置——整个过程锁着分片 latch，外人看不到中间态。

**Record 修改**：主键索引上 Key 不变的修改，在逻辑上前后仍被认为是同一条记录。但如果修改前后造成了 **Record 长度变大**，原地旧空间不够放，物理上这条记录会被**换一个地方存放**（可能在同一页的新 heap_no，也可能移动到其他页）。对应的锁也要从旧的 heap_no 迁移到新的位置上。

InnoDB 的实现**借助 Page 上的 Infimum Record（infimum 正常情况下从不携带锁）来暂存 Lock 信息**：

- **`lock_rec_store_on_page_infimum(block, rec)`**（[lock0lock.cc:3192-3207](storage/innobase/lock/lock0lock.cc#L3192-L3207)）：把 `rec` 上的显式锁挪到同一页的 `PAGE_HEAP_NO_INFIMUM` 上（`lock_rec_move(block, block, PAGE_HEAP_NO_INFIMUM, heap_no)`）；
- **`lock_rec_restore_from_page_infimum(block, rec, donator)`**（[lock0lock.cc:3215-3224](storage/innobase/lock/lock0lock.cc#L3215-L3224)）：把暂存在 `donator` 页 infimum 上的锁挪到记录的新位置（`lock_rec_move(block, donator, heap_no, PAGE_HEAP_NO_INFIMUM)`）。

调用点见 [btr0cur.cc:3671](storage/innobase/btr/btr0cur.cc#L3671)、[btr0cur.cc:3693](storage/innobase/btr/btr0cur.cc#L3693)（`btr_cur_optimistic_update()`）与 [btr0cur.cc:3988](storage/innobase/btr/btr0cur.cc#L3988)、[btr0cur.cc:4009](storage/innobase/btr/btr0cur.cc#L4009)、[btr0cur.cc:4134](storage/innobase/btr/btr0cur.cc#L4134)（`btr_cur_pessimistic_update()`）。由于整个过程中 lock_sys 的 shard latch 一直被持有，这个「锁暂时在 infimum 上」的中间状态**对其他事务完全透明**。

`lock_rec_move()`（[lock0lock.cc:2507-2539](storage/innobase/lock/lock0lock.cc#L2507-L2539)）是通用搬运函数：对 `donator_heap_no` 上的每把锁，先 `lock_rec_clear_request_no_wakeup()` 清掉旧位（不清除 `WAITING` 标志/不唤醒），再把同样的 `type_mode`、`trx` 加到 `receiver` 的 `receiver_heap_no` 上（可能复用或新建 `lock_t`）。

### 10.4 Page Reorganize

> **一句话**：整页重排 = 全班换座位。记录顺序变了、heap_no 批量变化，锁按「新旧记录顺序一一对应」重新映射到位图上（先拷贝、清空、再按新座位号重建）。

当 Page 发生记录重排列（`btr_page_reorganize_low()`，[btr0btr.cc:1172 起](storage/innobase/btr/btr0btr.cc#L1172)，在 [btr0btr.cc:1287](storage/innobase/btr/btr0btr.cc#L1287) 调用），Page 上的记录批量发生位置变化，对应的锁在 **`lock_move_reorganize_page()`**（[lock0lock.cc:2568-2667](storage/innobase/lock/lock0lock.cc#L2568-L2667)）中移动到新位置：

```cpp
// [lock0lock.cc:2568-2667] 节选（有省略）
void lock_move_reorganize_page(const buf_block_t *block,
                               const buf_block_t *oblock) {
  trx_lock_list_t old_locks;
  ...
    locksys::Shard_latch_guard guard{UT_LOCATION_HERE, block->get_page_id()};

    /* 1. 拷贝 page 上所有 lock 到 heap，并重置原 lock 的 bitmap */
    lock_sys->rec_hash.find_on_block(block, [&](lock_t *lock) {
      ...
      lock_t *old_lock = lock_rec_copy(lock, heap);
      UT_LIST_ADD_LAST(old_locks, old_lock);
      lock_rec_bitmap_reset(lock);
      if (lock_get_wait(lock)) {
        lock_reset_lock_and_trx_wait(lock);
      }
      return false;
    });
    ...
    lock_move_granted_locks_to_front(old_locks);

    /* 2. 新旧页的记录按顺序一一对应，把旧位清零、按新 heap_no 重新加锁 */
    for (auto lock : old_locks) {
      ...
        if (old_heap_no < lock->rec_lock.n_bits &&
            lock_rec_reset_nth_bit(lock, old_heap_no)) {
          /* NOTE that the old lock bitmap could be too small for the new heap number! */
          lock_rec_add_to_queue(lock->type_mode, block, new_heap_no,
                                lock->index, lock->trx);
        }
        ...
    }
  ...
}
```

> **白话翻译**：整页重排的搬锁流程：① 把页上所有锁拷贝到临时 heap，并清空原锁的 bitmap / 等待状态；② 把拷贝里的 granted 锁排到前面；③ 新旧两页的记录按顺序一一对应，旧 bitmap 里置位的每个 `old_heap_no`，在新页对应的 `new_heap_no` 上重新 `lock_rec_add_to_queue`。

流程：先持 shard latch 把块上所有锁**拷贝到 heap** 并清空原 bitmap（WAITING 锁同时清掉 wait 状态），把拷贝中的 granted 锁调到前面（保持队列顺序语义），然后按**新旧页的记录顺序一一对应**，对旧 bitmap 中置位的每个 `old_heap_no`，在新页对应的 `new_heap_no` 上用 `lock_rec_add_to_queue()` 重建锁。注意注释提醒：**旧的 bitmap 可能对新 heap_no 来说太小**，`lock_rec_add_to_queue()` 的复用逻辑会检查 `heap_no < n_bits`，必要时新建。

### 10.5 Page 分裂与合并

> **一句话**：分裂/合并 = 一个班拆成两个班（或并回一个班）。跨页搬走的记录，锁要跟着 `page_no + heap_no` 搬；每页的「班牌」supremum 上的锁要搬或继承——别忘了 supremum 就是前面说的 Fence Key，负责挡住「本页最后一条之后」这个空当。

类似的，当发生 Page 的**分裂或合并**时，会有**批量记录跨节点移动**，对应的锁信息也要跟着移动，同时还要处理 supremum（Fence Key 的实现所在）上的锁。

核心辅助函数：

| 函数 | 位置 | 作用 |
| --- | --- | --- |
| `lock_move_rec_list_end()` | [lock0lock.cc:2674-2750](storage/innobase/lock/lock0lock.cc#L2674-L2750) | 把 `block` 上**尾部**一段记录开始的锁搬到 `new_block` 的对应 heap_no（按新顺序一一对应） |
| `lock_move_rec_list_start()` | [lock0lock.cc:2759-2831](storage/innobase/lock/lock0lock.cc#L2759-L2831) | 把 `block` 上**头部**一段记录的锁搬到 `new_block`（对应 `old_end` 结尾的记录之后） |
| `lock_rtr_move_rec_list()` | [lock0lock.cc:2839-2898](storage/innobase/lock/lock0lock.cc#L2839-L2898) | R-Tree 记录移动（本文从略） |
| `lock_update_split_right()` | [lock0lock.cc:2903-2921](storage/innobase/lock/lock0lock.cc#L2903-L2921) | 右分裂后调整两侧 supremum 锁 |
| `lock_update_split_left()` | [lock0lock.cc:3004-3016](storage/innobase/lock/lock0lock.cc#L3004-L3016) | 左分裂后继承 gap 锁到左页 supremum |
| `lock_update_split_point()` | [lock0lock.cc:2988-2999](storage/innobase/lock/lock0lock.cc#L2988-L2999) | 分裂时的另一种 gap 继承 |
| `lock_update_merge_right()` | [lock0lock.cc:2928-2953](storage/innobase/lock/lock0lock.cc#L2928-L2953) | 右合并：左页 supremum 的锁继承到右页第一个记录，释放左页全部锁 |
| `lock_update_merge_left()` | [lock0lock.cc:3023-3062](storage/innobase/lock/lock0lock.cc#L3023-L3062) | 左合并：左页 supremum 继承到合并后第一个来自右页的记录，右页 supremum 锁搬到左页 supremum |
| `lock_update_root_raise()` | [lock0lock.cc:2961-2971](storage/innobase/lock/lock0lock.cc#L2961-L2971) | 根页替换时搬运 supremum 锁 |
| `lock_update_copy_and_discard()` | [lock0lock.cc:2977-2986](storage/innobase/lock/lock0lock.cc#L2977-L2986) | 复制页并丢弃原页时搬运 supremum 锁并清理旧页锁 |
| `lock_update_discard()` | [lock0lock.cc:3085-3131](storage/innobase/lock/lock0lock.cc#L3085-L3131) | 丢弃页时把该页所有锁继承为 gap 到继承记录上并全部释放 |
| `lock_rec_reset_and_inherit_gap_locks()` | [lock0lock.cc:3071-3079](storage/innobase/lock/lock0lock.cc#L3071-L3079) | 重置继承者的旧锁并继承 gap 锁 |

**右分裂**示例（原文 `lock_physical_split` 图，源码见 `lock_update_split_right()`，[lock0lock.cc:2903-2921](storage/innobase/lock/lock0lock.cc#L2903-L2921)）：

```cpp
// [lock0lock.cc:2903-2921] 节选
void lock_update_split_right(const buf_block_t *right_block,
                             const buf_block_t *left_block) {
  const auto heap_no = lock_get_min_heap_no(right_block);

  locksys::Shard_latches_guard guard{UT_LOCATION_HERE, *left_block,
                                     *right_block};

  /* Move the locks on the supremum of the left page to the supremum
  of the right page */
  lock_rec_move(right_block, left_block, PAGE_HEAP_NO_SUPREMUM,
                PAGE_HEAP_NO_SUPREMUM);

  /* Inherit the locks to the supremum of left page from the successor
  of the infimum on right page */
  lock_rec_inherit_to_gap(left_block, right_block, PAGE_HEAP_NO_SUPREMUM,
                          heap_no);
}
```

> **白话翻译**：右分裂的两步：先把左页 supremum 上的锁 `lock_rec_move` 到右页 supremum；再从右页第一条记录（`lock_get_min_heap_no(right)`）继承一把 gap 锁到左页 supremum——左页的新「哨兵」就位了。

用原文的例子（Page A 右分裂成 Page A 与 Page B，`btr_page_split_and_insert()` 中调用，见 [btr0btr.cc:2543-2600](storage/innobase/btr/btr0btr.cc#L2543-L2600)）：

- 分裂点之后的记录从 A 移到 B，它们的锁随 `lock_move_rec_list_end()` 搬到新的 `page_no + heap_no`（[btr0btr.cc:2583](storage/innobase/btr/btr0btr.cc#L2583)）；
- **把原页（A）supremum 上的锁搬到 B 的 supremum 上**（`lock_rec_move`，因为 A 的 supremum 不再是「整个索引的右边界」了）；
- **把 B 上第一个记录（如 id=4）上的保护 gap 的锁继承一份到 A 的 supremum 上**（`lock_rec_inherit_to_gap`，A 的 supremum 成为 A 的新 fence key，保护 A 最后一条记录之后、B 第一条记录之前的 gap）；
- 并且 B 的第一个记录上的 `Next Key Lock` 会被继承成 A 的 supremum 上的 `Gap Lock`。

```mermaid
flowchart TB
    subgraph S1["分裂前：Page A"]
      direction LR
      A0["infimum"] --> R1["..."] --> R2["记录 X<br/>（分裂点前）"] --> R3["记录 4<br/>（分裂点后）"] --> SUP_A["supremum<br/>持有锁 L_sup"]
    end

    subgraph S2["分裂后"]
      subgraph PA["Page A（左页）"]
        direction LR
        PA0["infimum"] --> PA1["..."] --> PA2["记录 X"] --> PSUP["supremum<br/>继承 L_gap（来自 B 的第一条记录）"]
      end
      subgraph PB["Page B（右页，新页）"]
        direction LR
        PB0["infimum"] --> PB1["记录 4<br/>Next Key Lock L1"] --> PB2["..."] --> PSUPB["supremum<br/>继承 L_sup（来自原 A 的 supremum）"]
      end
    end
    S1 ==> S2

    classDef node fill:#E3F2FD,stroke:#1565C0,stroke-width:1.5px,color:#0D47A1
    classDef sup fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    classDef moved fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100
    class A0,R1,R2,R3,PA0,PA1,PA2,PB0,PB2 node
    class SUP_A,PSUP,PSUPB sup
    class PB1 moved
    style S1 fill:#F5FAFF,stroke:#90CAF9,stroke-dasharray:4 3
    style S2 fill:#F6FBF6,stroke:#A5D6A7,stroke-dasharray:4 3
    style PA fill:#FFFFFF,stroke:#90CAF9
    style PB fill:#FFFFFF,stroke:#90CAF9
```

**合并（`btr_compress()`，[btr0btr.cc:3254](storage/innobase/btr/btr0btr.cc#L3254)、[btr0btr.cc:3396](storage/innobase/btr/btr0btr.cc#L3396)）** 则相反：`lock_update_merge_right()` 把左页 supremum 上的锁继承到右页 `orig_succ`（原来 infimum 的后继）记录上，再 `lock_rec_reset_and_release_wait_low()` 清掉左页 supremum 上的锁（唤醒等待者），最后 `lock_rec_free_all_from_discard_page()` 释放被丢弃页上的所有锁对象（[lock0lock.cc:2928-2953](storage/innobase/lock/lock0lock.cc#L2928-L2953)）；`lock_update_merge_left()` 对称处理（[lock0lock.cc:3023-3062](storage/innobase/lock/lock0lock.cc#L3023-L3062)）。

其它页操作：

- **根页提升**：`btr_root_raise_and_insert()` 调用 `lock_update_root_raise()`（[btr0btr.cc:1600](storage/innobase/btr/btr0btr.cc#L1600)）；把原 root 的 supremum 锁搬到新 root 的 supremum（注释说明故意把锁结构留在 root 页上，因为悲观更新时 infimum 会充当锁的暂存载体，[lock0lock.cc:2955-2960](storage/innobase/lock/lock0lock.cc#L2955-L2960)）；
- **丢弃页**：`btr_discard_page()` / `btr_discard_only_page_on_level()` 调用 `lock_update_discard()`（[btr0btr.cc:3529](storage/innobase/btr/btr0btr.cc#L3529)、[btr0btr.cc:3685-3687](storage/innobase/btr/btr0btr.cc#L3685-L3687)）；`lock_update_split_point()` 在 `btr_page_split_and_insert()` 中被调用（[btr0btr.cc:2245](storage/innobase/btr/btr0btr.cc#L2245)）。

### 10.6 函数对照表

| 物理变化 | 触发调用方 | 锁调整函数 | 关键动作 |
| --- | --- | --- | --- |
| 新记录插入 | `btr_cur_optimistic_insert` / `btr_cur_pessimistic_insert` | `lock_update_insert` → `lock_rec_inherit_to_gap_if_gap_lock` | 后继记录的 gap/next-key 锁继承为**新记录上的 GAP 锁** |
| 记录物理删除（Purge / Undo） | `btr_cur_optimistic_delete_func` / `btr_cur_pessimistic_delete` | `lock_update_delete` → `lock_rec_inherit_to_gap` + `lock_rec_reset_and_release_wait` | 删除记录上的锁**继承为后继记录的 GAP 锁**（RR 下 `REC_NOT_GAP` 也被放大）；清掉被删记录的位并释放等待 |
| 记录变大搬家 | `btr_cur_optimistic_update` / `btr_cur_pessimistic_update` | `lock_rec_store_on_page_infimum` / `lock_rec_restore_from_page_infimum` | 借助 **infimum** 暂存/恢复锁（持 latch，对外透明） |
| Page 重排 | `btr_page_reorganize_low` | `lock_move_reorganize_page` | 按新旧记录顺序**一一映射** bitmap 位，重建 `lock_t` |
| Page 右分裂 | `btr_page_split_and_insert` | `lock_move_rec_list_end` + `lock_update_split_right` | 后半页记录上的锁搬到新页；左页 supremum 锁搬到右页 supremum；B 上第一条记录的锁继承为 A supremum 的 GAP 锁 |
| Page 左分裂 | `btr_page_split_and_insert` | `lock_move_rec_list_start` + `lock_update_split_left` | 前半页记录上的锁搬到新页；右页 infimum 后继的锁继承为左页 supremum 的 GAP 锁 |
| Page 合并（右） | `btr_compress` | `lock_update_merge_right` | 左页 supremum 锁继承到右页 `orig_succ`；释放左页全部锁 |
| Page 合并（左） | `btr_compress` | `lock_update_merge_left` | 左页 supremum 锁继承到左页第一个来自右页的记录；右页 supremum 锁搬到左页 supremum；释放右页全部锁 |
| 根页替换 | `btr_root_raise_and_insert` | `lock_update_root_raise` | 搬 supremum 锁 |
| 复制并丢弃页 | `btr_lift_page_up` 等 | `lock_update_copy_and_discard` | 搬 supremum 锁并清旧页锁 |
| 丢弃页 | `btr_discard_page` 等 | `lock_update_discard` | 把丢弃页所有锁继承为继承记录的 GAP 锁并释放 |

> 所有这些函数都要求持有一个/两个相关 shard 的 latch（`Shard_latch_guard` / `Shard_latches_guard`），语义就是原文说的「持有 Lock Sys 的大 Mutex」，只不过在 trunk 中粒度化了。

> **白话小结**：物理变动只换「门牌号」，不改「队形」：**插入**把区间劈两半 → 新记录继承 Gap 锁；**真删除**把区间合一 → 锁过继给后继（RR 下 Record Lock 还会放大成 Gap）；**记录搬家**先寄存在 infimum 抽屉；**整页重排**按新旧顺序一一映射；**分裂/合并**搬记录锁 + 处理 supremum 哨兵锁。全程锁着分片 latch，对外人完全透明。

---

## 11. 总结

### 11.0 如果只记五句话

1. **写加锁、读快照**：写和加锁读看「现在」并上锁；普通 SELECT 看「自己那张合影（ReadView）」，互不阻塞。
2. **三类锁**：Record 锁一行、Gap 锁行前的空当、Next Key 两者一起锁；RR 靠 Gap / Next Key 挡幻读，RC 不加 Gap。
3. **加锁一条路**：所有入口 → `lock_rec_lock()`（快 / 慢路径）→ `rec_lock_check_conflict()` 判冲突 → 无冲突入队（granted 头插、waiting 尾插），有冲突走 `add_to_waitq` 拿号睡觉。
4. **放锁即叫号**：事务结束一次性放锁并按「高优 → 权重 → 队列位置」叫号（`lock_rec_grant_by_heap_no`）；异常先「取消等待」；RC 对不匹配的行当场只清 bitmap 位。
5. **两把「看不见的锁」**：隐式锁让你不必为每次插入/修改都建 `lock_t`（靠 `DB_TRX_ID` 记账，崩溃恢复也靠它）；物理变动（插入 / 删除 / 重排 / 分裂 / 合并）时锁按 heap_no 跟着搬（继承 / 过继）。

### 11.1 原文总结

原文的总结如下（转述）：

1. 首先介绍了 MySQL 隔离级别的实现，指出需要**区分加锁访问和快照访问**来讨论，并对比了 MySQL InnoDB 与 ANSI 标准的区别；
2. 概要介绍了 InnoDB 的 **Lock 系统设计及其作用**（2PL、Lock Table、Record/Gap/Next Key 三种锁类型、Fence Key 等优化思想）；
3. 分别讨论了两种不同的 SQL 访问模式下的加锁过程：**Select、Update、Delete**（`row_search_mvcc` 的「对扫描到的所有记录加合适的锁，并尽量缩小加锁范围」）与 **Insert**（唯一性检查 + 插入意向锁 + Instant Locking）；
4. 引出 InnoDB 的**锁管理系统**，并从 Lock 信息维护、加锁及等待、放锁及唤醒、死锁检测、隐式锁与故障恢复、物理层修改的对应动作六个方面做了详细讨论。

### 11.2 源码视角的补充

结合本仓库（MySQL 26.10.0 Innovation trunk）的核对，补充几条贯穿全篇的要点：

1. **入口分层清晰**：`row_search_mvcc`（读/加锁读）/ `row_ins_*`（唯一性检查与插入）/ `row_upd_*` 与 `btr_cur_*`（修改、Delete Mark、真实删除）→ `lock_*_check_and_lock` 系列 → `lock_rec_lock()`（Fast/Slow）→ `lock_rec_add_to_queue()` / `RecLock::add_to_waitq()` → `RecLock::create()` → `RecLock::lock_add()`。抓住 `lock_rec_lock_slow()` 就抓住了加锁的主干。
2. **锁系统是「按页哈希 + 页内位图」**：`rec_hash` 以 `page_id` 为 key，一把 `lock_t` 用 bitmap 表示同一页上多个 `heap_no`；granted 锁插 cell 头、waiting 锁插 cell 尾，靠 `move_to_front` 维持队列不变式——这是 trunk 与 8.0 原文在数据结构上的主要差异之一。
3. **并发保护是分片的**：`locksys::Latches`（512 page shards + 512 table shards + global rw latch）取代了单一 `lock_sys` 大锁；读代码时要留意大量 `Shard_latch_guard` / `Global_exclusive_latch_guard` 以及 `try_relatch_trx_and_shard_and_do()` 这类「先拿 shard 再拿 trx->mutex」顺序下的重试协议。
4. **冲突规则集中在一个函数**：`rec_lock_check_conflict()` 用 8 条规则覆盖了原文两张兼容性表的全部信息，外加 trunk 的**高优先级旁路**与 `CAN_BYPASS`（`Trx_locks_cache`）；`lock_rec_other_has_conflicting()` 返回「第一个阻塞者 + 是否 bypass」。
5. **死锁检测在后台线程，等待图边是增量维护的**：`trx->lock.blocking_trx` 原子指针在入队/授予/释放时更新，后台 `lock_wait_timeout_thread` 对等待槽位做快照、颜色 DFS 找环、`reservation_no` + `wait_lock != nullptr` 双重校验，再 `trx_arbitrate()` / `trx_weight_ge()` 选 victim。它是 best-effort 的，而不是旧版入队即精确检测。
6. **授予顺序是 CATS 式的**：`lock_rec_grant_by_heap_no()` 按「高优先级 → `schedule_weight` 降序 → 队列位置」排序等待者，权重由后台线程按等待图累计并带时间兜底（`WEIGHT_BOOST`）；FCFS 仅在权重相同或权重未更新时退化为“按队列位置”。
7. **隐式锁连接了锁系统与 MVCC/恢复**：主键读 `DB_TRX_ID` + `trx_rw_is_active()`；二级索引靠 `PAGE_MAX_TRX_ID` 快速过滤 + `row_vers_impl_x_locked()` 回溯 Undo 版本链；转换为 `LOCK_REC | LOCK_X | LOCK_REC_NOT_GAP`。正因如此，InnoDB 不需要持久化任何 Lock，崩溃恢复后靠「活跃事务 resurrect + 记录 trx_id」自然重建隐式锁。
8. **锁的物理迁移与 B+Tree 操作一一对应**：插入继承、删除合并、重排映射、分裂/合并搬 supremum，全部借助 lock_sys shard latch 保证对逻辑等待关系透明。

---

## 12. 延伸：美团《Innodb中的事务隔离级别和锁的关系》逐节整理

> 来源：美团技术团队《Innodb中的事务隔离级别和锁的关系》（2014-08-20，作者 ameng，<https://tech.meituan.com/2014/08/20/innodb-lock.html>，见[参考](#参考)第 18 条）。这是一篇流传很广的入门文章：它用一张 `class_teacher` 表，把「隔离级别 → 锁 → 快照读/当前读 → MVCC → Next-Key」串成了一条线。
>
> 下面按原文的小节顺序整理它的观点与实验（**白话重讲 + 原文例子照录**），并补上原文没有的视角：**对照本仓库源码，哪些说法今天需要修正**——集中汇总在 [12.11 速查表](#1211-原文观点对照与勘误速查)。

### 12.1 一次封锁 or 两段锁？

**原文观点**：为了防死锁，应用开发中常推荐「一次封锁法」——方法一开始就知道会用到哪些数据，全部锁住，运行完再全部解锁；但数据库里不适用，因为**事务开始时数据库并不知道会用到哪些数据**。所以数据库遵循**两段锁协议**：把事务分成加锁阶段和解锁阶段。

- **加锁阶段**：读之前要拿到 S 锁（共享锁：别人还能加共享锁，但不能加排他锁）；写之前要拿到 X 锁（排他锁：别人什么锁都不能加）。加锁不成功就进入等待状态，直到加锁成功才继续执行。
- **解锁阶段**：事务一旦释放了一个封锁，就进入解锁阶段；该阶段只能解锁，不能再加锁。

原文用一张表说明事务里的锁是什么时候加的：

| 事务里的 SQL | 加锁 / 解锁处理 |
| --- | --- |
| `begin;` | — |
| `insert into test ...` | 加 insert 对应的锁 |
| `update test set ...` | 加 update 对应的锁 |
| `delete from test ...` | 加 delete 对应的锁 |
| `commit;` | 提交时**同时释放** insert、update、delete 对应的锁 |

**白话**：这就是 [2.1 节](#21-2pl-与-sx-锁) 的 2PL。原文强调两段锁能保证并发调度**可串行化**，但它**不能避免死锁**——死锁要靠后台检测和超时来解决（见 [第 7 章](#7-死锁检测)）。

**对齐源码**：InnoDB 的「全部放锁」发生在提交/回滚（[8.1 节](#81-事务结束释放lock_trx_release_locks)）；RC 下对不满足条件记录「先加后放」是工程上的放宽（[3.4 节](#34-缩小加锁范围的三种优化)、[8.3 节](#83-rc-下提前放锁try_unlock-与-lock_rec_unlock)），只在低隔离级别生效，详见 12.11。

### 12.2 四种隔离级别：先用一张表对齐 ANSI

原文给出的标准定义表（与 [1.1 节](#11-ansi-隔离级别与三类异象) 同一张）：

| 隔离级别 | 脏读（Dirty Read） | 不可重复读（NonRepeatable Read） | 幻读（Phantom Read） |
| --- | --- | --- | --- |
| 未提交读（Read uncommitted） | 可能 | 可能 | 可能 |
| 已提交读（Read committed） | 不可能 | 可能 | 可能 |
| 可重复读（Repeatable read） | 不可能 | 不可能 | 可能 |
| 可串行化（Serializable） | 不可能 | 不可能 | 不可能 |

原文的四条注释：

- **未提交读（RU）**：允许脏读，即可能读到其他会话未提交事务修改的数据；
- **提交读（RC）**：只能读到已提交的数据；Oracle 等多数数据库默认是该级别；
- **可重复读（RR）**：同一事务内的查询都与事务开始时刻一致；**InnoDB 默认级别**；SQL 标准里它消除了不可重复读，但仍存在幻读；
- **串行读（Serializable）**：完全串行化的读，每次读都需要获得锁，读写互相阻塞。

**白话 + 对齐**：这张表是 **ANSI 标准**的定义；MySQL 的真实表现要分「加锁读」和「快照读」看（[1.3 节](#13-mysql-innodb-与-ansi-对照表)）——比如快照读下，InnoDB 的 RR 连幻读都挡了（12.5 节的实验也验证了这一点）。另外原文说 RU「任何操作都不会加锁」并不准确：RU 的写操作、加锁读照样加锁，只是普通 SELECT 不拿 ReadView 判可见性、直接读最新版本（[1.4 节](#14-源码落点隔离级别与读写分支)、12.11 第 1 条）。

### 12.3 MySQL 中锁的种类：表锁、行锁、MDL

**原文观点**：MySQL 中的锁种类很多——有常见的**表锁**和**行锁**，也有新加入的 **Metadata Lock** 等。

- **表锁**：对一整张表加锁，分读锁和写锁；锁住整张表会导致并发能力下降，一般在做 **DDL** 时使用；
- **行锁**：锁住数据行，加锁方法复杂，但只锁有限的数据、并发能力强——MySQL 主要用行锁处理并发事务，原文主要讨论行锁。

**白话 + 对齐**：原文的「行锁」对应本文的 InnoDB **记录锁**（Record / Gap / Next Key，见 [第 2、3 章](#2-innodb-加锁概述)），外加表级意向锁 IS/IX（[5.5 节](#55-表锁与意向锁简)）。**MDL（元数据锁）是 MySQL Server 层的锁**，保护表结构、防止「一边改表结构一边 DML」，它不属于 InnoDB 的 `lock_sys`，别和 InnoDB 的表锁搞混。

### 12.4 Read Committed：写要加锁，读却不加锁？

先复现原文的两张小表（建表 + 数据）：

```sql
CREATE TABLE `class_teacher` (
  `id` int(11) NOT NULL AUTO_INCREMENT,
  `class_name` varchar(100) NOT NULL,
  `teacher_id` int(11) NOT NULL,
  PRIMARY KEY (`id`),
  KEY `idx_teacher_id` (`teacher_id`)
) ENGINE=InnoDB AUTO_INCREMENT=5 DEFAULT CHARSET=utf8mb4;

-- 原文初始数据：
-- +----+--------------+------------+
-- | id | class_name   | teacher_id |
-- +----+--------------+------------+
-- |  1 | 初三一班     |          1 |
-- |  3 | 初二一班     |          2 |
-- |  4 | 初二二班     |          2 |
-- +----+--------------+------------+
```

原文把会话切到 RC，并设置 binlog 格式：

```sql
SET session transaction isolation level read committed;
SET SESSION binlog_format = 'ROW';   -- 或者是 MIXED
```

**实验 1：两事务改同一行——谁先拿锁谁赢**

| 时间 | 事务 A | 事务 B |
| --- | --- | --- |
| 1 | `begin;` | `begin;` |
| 2 | `update class_teacher set class_name='初三二班' where teacher_id=1;`（拿到 teacher_id=1 这行的写锁，**一直不 commit**） | |
| 3 | | `update class_teacher set class_name='初三三班' where teacher_id=1;` → **拿不到锁，一直等待**，直到超时 |

**白话**：这是「写-写冲突」——同一行都要 X 锁，A 不松手，B 只能排队（等待超时、死锁的规则见 [第 7 章](#7-死锁检测)）。

**实验 2：WHERE 条件列上没有索引会怎样？**

```sql
update class_teacher set teacher_id = 3 where class_name = '初三一班';
```

原文的观察：`class_name` 没有索引，MySQL 不知道哪些行满足 `class_name = '初三一班'`——**存储引擎层会先把所有记录都加锁后返回**，再由 MySQL Server 层逐个过滤。MySQL 在这里做了改进：Server 判完发现不满足条件后，会调用 `unlock_row` 把不满足条件的记录**释放锁**（这其实**违背了两段锁协议的约束**，但为了效率还是做了）。好处是最后只留满足条件记录上的锁；代价是每条记录的「加锁动作」仍然省不掉。所以对数据量很大的表做无索引批量修改会特别慢，还会出现「没改到的行也被锁过」的现象。

**对齐源码（重要）**：

- 「RC 下读取都不加锁」只对**快照读**成立；`SELECT ... FOR UPDATE/SHARE` 与写操作照样加锁（[1.2 节](#12-写操作加锁读与快照读)）。
- 原文说「unlock_row 提前放锁……这种情况同样适用于默认的 RR」——按源码，`ha_innobase::unlock_row()`（[ha_innodb.cc:10279-10323](storage/innobase/handler/ha_innodb.cc#L10279-L10323)）的注释明确写着：**在更高隔离级别里 `try_unlock()` 是 no-op**，只有当 `trx->releases_non_matching_rows()`（即 RC/RU）时才会设置 `new_rec_lock`；`row_prebuilt_t::try_unlock()`（[row0mysql.cc:2484-2560](storage/innobase/row/row0mysql.cc#L2484-L2560)）里的 `ut_ad(trx->releases_non_matching_rows())` 也印证了这一点。也就是说：
  - **RC / RU**：不匹配的记录先加锁、Server 判完**当场放掉**（窗口很小，但确实先加过）；
  - **RR**：不匹配记录的锁**不会**当场放掉，要留到事务结束——这正是「RR 下用无索引列 UPDATE 会把扫过的行全锁住」的原因。
- 详见 [3.4 节](#34-缩小加锁范围的三种优化) 与 [8.3 节](#83-rc-下提前放锁try_unlock-与-lock_rec_unlock)。

### 12.5 Repeatable Read 的「读」：三个事务的快照实验

InnoDB 默认就是 RR。原文先展示 **RC 下「不可重读」**（同一张 `class_teacher` 表）：

| 时间 | 事务 A（RC） | 事务 B |
| --- | --- | --- |
| 1 | `begin; select id,class_name,teacher_id from class_teacher where teacher_id=1;` → 读到 `(1,初三二班,1)`、`(2,初三一班,1)` | `begin;` |
| 2 | | `update class_teacher set class_name='初三三班' where id=1; commit;` |
| 3 | 再查 `teacher_id=1` → 读到 `(1,初三三班,1)`、`(2,初三一班,1)` | |

后一次和前一次结果不一样——**不可重复读**。

原文接着做 **RR 下的三事务实验**：

| 时间 | 事务 A（RR） | 事务 B | 事务 C |
| --- | --- | --- | --- |
| 1 | `begin; select ... where teacher_id=1;` → 两行原值 | `begin;` | `begin;` |
| 2 | | `update ... set class_name='初三三班' where id=1; commit;` | |
| 3 | | | `insert into class_teacher values (null,'初三三班',1); commit;` |
| 4 | 再查 `teacher_id=1` → **还是两行原值**（既看不到 B 改的，也看不到 C 新插的） | | |
| 5 | `commit;` | | |

原文的结论：**MySQL 的 RR 级别「解决了幻读的读问题」**——B 改了、C 插了，A 两次查询看到的一模一样。

**白话 + 源码对照**：这就是 [1.2 节](#12-写操作加锁读与快照读) 的**快照读**。A 在第一次 SELECT 时拍下一张合影（`ReadView`），之后一直按这张合影去 Undo 版本链上找旧版本——B 的修改、C 的新插入都发生在合影之后，A 当然看不到；并不是「A 把读到的行都加了锁」（[1.3 节](#13-mysql-innodb-与-ansi-对照表) 已说明 RR 快照读靠 MVCC）。注意原文说的是「**读**问题解决了」——当前读（UPDATE、加锁读）的幻读要靠 12.9 的 Next-Key 锁。

### 12.6 不可重复读 vs 幻读；悲观锁 vs 乐观锁

**原文要点 1——两者的区别**：

- **不可重复读**重点在 **update / delete**：同一条记录被改了/删了，两次读到的值不同；
- **幻读**重点在 **insert**：同样的 WHERE 条件，结果集里凭空多出（或少掉）了行。

原文用「纯锁」的思路解释：在 RR 里，第一次读到数据后就把这些数据加锁，别人改不了 → 实现可重复读；但**行锁锁不住 insert**——别人照样能插新行，这就是幻读，光靠行锁避免不了，需要 Serializable（读加读锁、写加写锁、读写互斥）。所以成熟的数据库（MySQL、Oracle、PostgreSQL 等）出于性能考虑，改用 **MVCC（多版本并发控制）**来避免这两种问题。

**原文要点 2——悲观锁 vs 乐观锁**：

- **悲观锁**：对被外界（本事务、其他事务、外部系统）修改持保守态度，整个处理过程把数据锁住；依赖数据库的锁机制；读写互斥。
- **乐观锁**：更宽松，大多基于「数据版本号」实现：表里加一个 `version` 字段；读数据时把版本号一起读出；更新时把版本号加一，并与数据库当前版本比对——提交的版本号大于当前版本才更新，否则视为过期数据。

一个「应用层乐观锁」的小例子：

```sql
-- 先读：SELECT class_name, version FROM class_teacher WHERE id = 1;  -- 假设读到 version = 7
UPDATE class_teacher
   SET class_name = '初三二班', version = version + 1
 WHERE id = 1 AND version = 7;
-- 影响行数 = 1 → 抢到了；= 0 → 期间被别人改过 → 重新读、重试
```

**对齐/勘误**：

- 原文说 MySQL / Oracle / PostgreSQL「使用以乐观锁为理论基础的 MVCC」——措辞不太严谨。**悲观锁 / 乐观锁**说的是「要不要提前加锁」的并发控制策略；**MVCC** 是「多版本 + 快照读」机制，让读操作不必加锁。InnoDB 是**写用悲观锁（加锁），读用 MVCC（快照读）**。
- 应用层的 `version` 字段和 InnoDB 内部给记录加的 `DB_TRX_ID` 不是一回事：前者是用户表的业务列，后者是引擎私有系统列（见 12.7）。

### 12.7 原文的 InnoDB MVCC 描述与源码对齐

原文对「InnoDB 的 MVCC 实现」是这样讲的（要点转述）：

- InnoDB 会在**每行数据后添加两个额外的隐藏值**：一个记录这行数据何时被创建，一个记录何时过期（被删除）；实际存的不是时间，而是**事务的版本号**（每开一个新事务，版本号递增）；
- 在 RR 下：
  - **SELECT**：只读取「创建版本号 <= 当前事务版本号」且「删除版本号为空 或 > 当前事务版本号」的行；
  - **INSERT**：把当前事务版本号保存为行的创建版本号；
  - **DELETE**：把当前事务版本号保存为行的删除版本号；
  - **UPDATE**：插入一条新记录（把当前事务版本号保存为行创建版本号），同时把当前事务版本号保存到原来被删除的行上。
- 原文评价：每行记录都要额外存储空间、更多行检查与维护；但减少了锁的使用，大多数读操作不用加锁，性能很好。

**⚠️ 对齐源码（这是原文最需要修正的一段）**：上面这套「创建版本号 + 删除版本号、UPDATE = 删旧 + 插新」是教科书里的一种通用 MVCC 描述，**不是 InnoDB 的实现**。InnoDB 的真实机制是——

1. **记录上是两个系统列，而不是两个版本号**：
   - `DB_TRX_ID`（**6 字节**）：最近一次插入或删除标记这条记录的事务 ID；
   - `DB_ROLL_PTR`（**7 字节**）：回滚指针，指向 Undo Log 里的旧版本；
   - 另外，表没有主键时才有 `DB_ROW_ID`（6 字节隐藏主键）。
   - 长度常量见 [data0type.h:178-193](storage/innobase/include/data0type.h#L178-L193)（`DATA_TRX_ID_LEN = 6`、`DATA_ROLL_PTR_LEN = 7`）；系统列说明见 [rem0types.h:62-65](storage/innobase/include/rem0types.h#L62-L65)。
2. **没有「删除版本号」这一列**：删除 = 记录头打上 Delete Mark（一个标志位）+ 写入删除事务的 `DB_TRX_ID`。UPDATE 也不是总「删旧 + 插新」：能原地改就原地写新版本（旧版本写进 Undo）；主键/变长放不下时才 delete-mark 旧记录 + 插入新记录。
3. **可见性判定靠 `ReadView::changes_visible()`**（不是直接比较两个版本号字段，[read0types.h:159-175](storage/innobase/include/read0types.h#L159-L175)）：

```cpp
// [read0types.h:159-175] 节选
[[nodiscard]] bool changes_visible(trx_id_t id) const override {
  ut_ad(id > 0);

  if (id < m_up_limit_id || id == m_creator_trx_id) {
    return true;                       // 低水位以下 或 我自己改的：可见
  }
  if (id >= m_low_limit_id) {
    return false;                      // 高水位及以上：不可见
  }
  if (m_ids.empty()) {
    return true;
  }
  const ids_t::value_type *p = m_ids.data();
  return !std::binary_search(p, p + m_ids.size(), id);  // 在活跃集合里 → 不可见
}
```

> **白话翻译**：拿记录上的 `DB_TRX_ID` 来比大小——比「低水位」小说明是拍合影前早就提交的，可见；是自己改的也可见；达到「高水位」说明是拍合影之后才开的事务，不可见；夹在中间就看它是否还在拍合影时的活跃事务名单 `m_ids` 里——在名单里（当时没提交）就不可见，不在就可见。四个字段见 [read0types.h:244-266](storage/innobase/include/read0types.h#L244-L266)：`m_up_limit_id` 低水位、`m_low_limit_id` 高水位、`m_creator_trx_id` 创建者自己、`m_ids` 拍快照时活跃的读写事务集合。

4. **RC 与 RR 的差别就在 ReadView 什么时候拍**：RC 每条语句重新拍（所以能看到别人刚提交的修改），RR 第一次一致性读拍完后整个事务复用（所以两次 SELECT 结果一样，即 12.5 节的现象）。入口见 [1.4 节](#14-源码落点隔离级别与读写分支) 的 `trx_assign_read_view()`；Undo 版本链细节见配套的 [Undo 文档](/posts/mysql/innodb-undo-log/)。

**打个比方**：`DB_TRX_ID` 像记录上的「最后修改人」门牌，`DB_ROLL_PTR` 像「上一版存在哪」的链接；`ReadView` 是你手里的「合影」——拿门牌去和合影比，就知道这个版本该不该看见。

### 12.8 「读」与「读」的区别：快照读 vs 当前读

**原文的划分**：

- **快照读**：普通 `select * from table ...;`
- **当前读**：特殊的读操作，以及插入/更新/删除，都属于当前读——处理的都是当前的数据，需要加锁：
  - `select * from table where ? lock in share mode;`
  - `select * from table where ? for update;`
  - `insert;` / `update;` / `delete;`

原文的解释：隔离级别虽然只定义了读数据的要求，但 MySQL 为了减少锁处理（含等待）时间、提升并发，引入了快照读——让普通 SELECT 不加锁；而 `update`、`insert` 这些「当前读」需要另一套模块来处理（就是原文后半段的 Next-Key 锁）。

**白话**：同 [1.2 节](#12-写操作加锁读与快照读) 和 [第 0 章](#0-一条-update-的加锁之旅通俗例子)——普通 SELECT 看「过去」（自己那张合影，不加锁），其余操作看「现在」并加锁。

**对齐**：原文说「事务的隔离级别实际上都是定义了当前读的级别」，这话便于记忆，但不够完整：InnoDB 的隔离级别**同时**决定两件事——快照读怎么拍 ReadView（RC 每条语句 / RR 事务级），加锁读怎么加锁（RC 只锁记录 / RR 用 Next-Key）。所以本文一直强调要把「加锁访问」和「快照访问」分开讨论（[1.3 节](#13-mysql-innodb-与-ansi-对照表)）。

### 12.9 「写」（当前读）与 Next-Key 锁：原文的核心实验

原文的思路分三步：**行锁**防改/删冲突；但防不住别人**插入** → 加 **GAP（间隙）锁**；**Next-Key 锁 = 行锁 + GAP 锁**。

**实验 3：RC vs RR 下「插进同一区间」的对比**

仍用 `class_teacher`（`teacher_id` 有索引），假设 `teacher_id=30` 的行 `id=2`：

**RC 级别**：

| 时间 | 事务 A（RC） | 事务 B |
| --- | --- | --- |
| 1 | `begin; select id,class_name,teacher_id from class_teacher where teacher_id=30;` → 读到 `(2,初三二班,30)` | `begin;` |
| 2 | | `update class_teacher set class_name='初三四班' where teacher_id=30;`<br/>`insert into class_teacher values (null,'初三二班',30); commit;` |
| 3 | 再查 `teacher_id=30` → `(2,初三四班,30)` **和** `(10,初三二班,30)` 两行（多出一行） | |
| 4 | `commit;` | |

**RR 级别**：

| 时间 | 事务 A（RR） | 事务 B |
| --- | --- | --- |
| 1 | `begin; select ... where teacher_id=30;` → 读到 `(2,初三二班,30)` | `begin;` |
| 2 | | `update ... where teacher_id=30;`（执行成功，拿到锁） |
| 3 | | `insert into class_teacher values (null,'初三二班',30);` → **waiting…**（被挡住） |
| 4 | 再查 `teacher_id=30` → 结果集不会多出新行（B 的 insert 还卡着） | |
| 5 | `commit;` | → 事务 A 提交后，B 的 insert 才执行成功 |

> 说明：原文这张 RR 表里 A 的第二次 `select` 显示的是 `(2,初三四班,30)`，按 RR 快照读普通 SELECT 应仍看到旧值 `(2,初三二班,30)`（只有加锁读/当前读才会读到 `初三四班`）——原表各列的对齐在网页抓取时可能有错位。核心结论看原文文字：**RR 下 B 的 insert 被 Gap 锁挡住，等 A 提交后才执行**。

原文点评：RC 下 A 的 UPDATE「改遍了 `teacher_id=30` 的数据」，可 B 插进来的新行「没被之前的 UPDATE 改到」、还会出现在查询里——这就是**当前读的幻读**；RR 下 A 执行 UPDATE 时加了锁，B 插不进来，前后数据保持一致——这个挡插入的锁就是 **Gap 锁**。

**原文如何解释这个锁**：`class_teacher` 的 `teacher_id` 是二级索引，InnoDB 维护的是 `(索引字段, 主键 id)` 的有序结构（原文画成链表帮助理解）。它把 `teacher_id` 的值切成几段区间：

- `(-∞, 5]`
- `(5, 30]`
- `(30, +∞)`

`update ... where teacher_id = 30` 不仅用**行锁**锁住对应的数据行，还在两边的区间 `(5, 30]` 和 `(30, +∞)` 都加了 **gap 锁**，于是事务 B 无法在这两个区间里 insert 新数据。

```mermaid
flowchart LR
    NEG(["(-∞)"]) -->|"区间 (-∞, 5]"| R5["teacher_id = 5"]
    R5 -->|"区间 (5, 30]"| R30["teacher_id = 30<br/>命中的记录"]
    R30 -->|"区间 (30, +∞)"| POS(["(+∞)"])

    subgraph LOCK["UPDATE ... WHERE teacher_id = 30（RR）"]
        direction TB
        A["行锁：锁住 teacher_id=30 的记录本身"]
        B["Gap 锁：挡住 (5,30] 与 (30,+∞) 这两段空当里的插入"]
    end

    classDef rec fill:#FFF3E0,stroke:#EF6C00,stroke-width:2px,color:#E65100
    classDef plain fill:#ECEFF1,stroke:#90A4AE,color:#546E7A
    classDef lock fill:#F3E5F5,stroke:#6A1B9A,stroke-width:1.5px,color:#4A148C
    class R30 rec
    class R5,NEG,POS plain
    class A,B lock
    style LOCK fill:#FAFAFA,stroke:#90A4AE,stroke-dasharray:4 3
```

**实验 4：锁住「不需要锁的区间」**（原文特别提醒的副作用）

| 时间 | 事务 A（执行 update） | 事务 C（执行 insert） |
| --- | --- | --- |
| 1 | `begin;` | `begin;` |
| 2 | `update class_teacher set class_name='初一一班' where teacher_id=20;`（**没有匹配到任何行**） | |
| 3 | | `insert into class_teacher values (null,'初三五班',10);` → **waiting…**（10 落在 `(5,30]` 区间里） |
| 4 | | `insert into class_teacher values (null,'初三五班',40);` → 成功（40 落在 `(30,+∞)`，没被锁） |
| 5 | `commit;` | → 事务 A 提交后，`teacher_id=10` 这条 insert 才成功 |

原文的解释：`teacher_id=20` 落在 `(5, 30]` 区间，**即使没改到任何一行**，InnoDB 也会给这段区间加 gap 锁；其它区间不受影响，所以 40 能正常插入。

**没有索引的列更狠**：

```sql
update class_teacher set teacher_id = 7 where class_name = '初三八班';
```

即使 `class_name = '初三八班'` **一行都匹配不到**，也会给**全表加 gap 锁**——没有索引就没有排序、没有区间，Server 过滤后也没法像行锁那样自动解除；除非事务提交，否则其他事务**插入任何数据**都会被挡住。

**原文的结论**：行锁防止别的事务修改/删除，GAP 锁防止别的事务新增；行锁 + GAP 锁结合形成的 **Next-Key 锁**，共同解决了 RR 级别在写数据时的幻读问题。

**对齐/精确化（对照本仓库源码）**：

- 原文「两侧区间 `(5,30]` 和 `(30,+∞)` 加 gap 锁」是直观示意。更精确的形态见 [3.3–3.5 节](#33-加锁规则总括)：索引记录按 `(teacher_id, id)` 排序；RR 下 `WHERE teacher_id = 30` 等值扫描，对**命中的每个索引记录**加 Next Key Lock（= 记录 + 左侧间隙），对**第一条不满足条件的记录**加 Gap Lock（trunk 行为）。效果等价于把「30 左边那段」和「30 右边到下一个不相等键之间」都封住，所以 B 插 `teacher_id=30` 被挡。
- 实验 4 的 `teacher_id=20` 查无命中 → 对第一条大于 20 的记录（30 那条）加 **Gap Lock** 封住 `(5,30]`（[3.3 节](#33-加锁规则总括) 优化②）；原文用「区间」描述是等价的。
- 「无索引全表加 gap 锁」：准确说是全表扫描，扫到的所有记录都加 Next-Key（记录 + 左侧 gap），一直锁到 supremum——结果就是所有空隙都被封死（[3.3 节](#33-加锁规则总括)「所有扫描到的记录」）。
- **别把 RC 和 RR 搞混**：原文实验 3 里 RC 不挡 insert，是因为低隔离级别下 `trx->skip_gap_locks()` 为真、不加 gap（[1.4 节](#14-源码落点隔离级别与读写分支)、[3.3 节](#33-加锁规则总括)）；RR 才有 Next-Key / Gap 挡插入。

### 12.10 Serializable：读加共享锁，写加排他锁

**原文观点**：这个级别很简单——**读加共享锁，写加排他锁，读写互斥**；用的是悲观锁的理论，实现简单、数据更安全，但**并发能力非常差**。如果业务并发特别少（甚至没有并发），同时又要求数据及时可靠，可以用这种模式。原文还吐槽了一句：不要看到 SELECT 就以为一定不会加锁——在 Serializable 级别，照样会加锁！

**对齐源码**：在 InnoDB 里，Serializable 的普通 SELECT 会被隐式转成加锁读——`ha_innobase::external_lock()` 把 `select_lock_type` 从 `LOCK_NONE` 改成 `LOCK_S`（[ha_innodb.cc:19145-19149](storage/innobase/handler/ha_innodb.cc#L19145-L19149)，见 [1.4 节](#14-源码落点隔离级别与读写分支)），之后走和 `SELECT ... FOR SHARE` 一样的加锁读路径。所以原文说的「每次读都需要获得**表级**共享锁」不准确：**加的是行/区间级别的共享锁**，表上只是 IS 意向锁（见 12.11 第 9 条）。

### 12.11 原文观点对照与勘误速查

> 美团这篇写于 2014 年、面向入门，大方向正确；以下 10 处是**对照本仓库源码后建议修正/补充**的细节（前文与本章均已展开）：

| # | 原文（2014）的说法 | 更准确的理解（源码视角） | 详见 |
| --- | --- | --- | --- |
| 1 | 未提交读「任何操作都不会加锁」 | 写操作、加锁读照样加锁；RU 只是普通 SELECT 不用 ReadView 判可见性、直接读最新版本 | [1.3](#13-mysql-innodb-与-ansi-对照表)、[1.4](#14-源码落点隔离级别与读写分支)（`row0sel.cc:5332-5335`） |
| 2 | RC「数据的读取都是不加锁的」 | 只对**快照读**成立；加锁读 `FOR UPDATE/SHARE` 与写操作照常加锁 | [1.2](#12-写操作加锁读与快照读) |
| 3 | RC 无索引 UPDATE 会 `unlock_row` 放掉不匹配记录的锁，「这种情况同样适用于默认的 RR」 | `unlock_row()` → `try_unlock()` 的提前放锁**只在 RC 及以下**生效（`trx->releases_non_matching_rows()`）；RR 下不匹配记录的锁留到事务结束，所以无索引 UPDATE 会把扫过的行全锁住 | [3.4](#34-缩小加锁范围的三种优化)、[8.3](#83-rc-下提前放锁try_unlock-与-lock_rec_unlock)、`ha_innodb.cc:10279-10323` |
| 4 | RR 的「读」靠「读到就加锁」实现可重复读、行锁锁不住 insert | 快照读的可重复读靠 **MVCC（ReadView + Undo 版本链）**，根本不用锁；当前读（UPDATE / 加锁读）才靠 Next-Key 锁挡 insert | [12.5](#125-repeatable-read-的读三个事务的快照实验)、[12.7](#127-原文的-innodb-mvcc-描述与源码对齐) |
| 5 | InnoDB MVCC = 每行两个隐藏值「创建版本号 / 删除版本号」；UPDATE = 删旧 + 插新 | 实际是 `DB_TRX_ID`（6B）+ `DB_ROLL_PTR`（7B）指向 Undo 版本链；删除 = Delete Mark；可见性由 `ReadView::changes_visible()` 判定 | [12.7](#127-原文的-innodb-mvcc-描述与源码对齐)、[Undo 文档](/posts/mysql/innodb-undo-log/) |
| 6 | MySQL 等「使用以乐观锁为理论基础的 MVCC」 | 措辞不严谨：MVCC 是「多版本 + 快照读」机制；InnoDB 是**写悲观加锁、读走 MVCC**；应用层 `version` 乐观锁是另一回事 | [12.6](#126-不可重复读-vs-幻读悲观锁-vs-乐观锁) |
| 7 | `UPDATE ... WHERE teacher_id=30` 在 `(5,30]` 和 `(30,+∞)` 两侧加 gap 锁 | 直观示意；精确形态是命中记录加 Next Key Lock + 第一条不满足条件的记录加 Gap Lock（都在 `(teacher_id,id)` 索引顺序上） | [12.9](#129-写当前读与-next-key-锁原文的核心实验)、[3.3](#33-加锁规则总括) |
| 8 | 无索引字段 UPDATE「给全表加 gap 锁」 | 等价效果：全表扫描，所有扫到的记录加 Next-Key（含 gap）+ supremum，所以所有插入都被挡 | [3.3](#33-加锁规则总括)、[2.3](#23-record-lockgap-lock-与-next-key-lock) |
| 9 | Serializable「每次读都需要获得表级共享锁」 | 加的是**行/区间级共享锁**（普通 SELECT 被转成 `LOCK_S` 的加锁读，表上仅 IS 意向锁） | [1.4](#14-源码落点隔离级别与读写分支)（`ha_innodb.cc:19145-19149`） |
| 10 | 「未提交读……这里就不讨论了」 | 可补一句：RU 下快照读不建 ReadView、直接读最新版本，所以脏读/不可重复读/幻读都可能出现 | [1.3](#13-mysql-innodb-与-ansi-对照表)、[1.4](#14-源码落点隔离级别与读写分支) |

> **白话小结**：美团这篇 2014 年的文章，价值在于用 `class_teacher` 一张表把「隔离级别 → 快照读/当前读 → MVCC → Next-Key 锁」的直觉建立起来，尤其是 RC 与 RR 的两个对比实验（同一行被人插进来 vs 被挡住）非常直观。读它时只需记牢三处「年代久远的简化」：**InnoDB 的 MVCC 不是两个版本号字段，而是 `DB_TRX_ID` + Undo 链 + ReadView**；**RR 的读靠 MVCC、写靠 Next-Key**；**`unlock_row` 提前放锁只在 RC 及以下生效**。

---

## 附录 A 版本差异速查

> 下表汇总「原文（基于 MySQL 8.0）」与「本仓库（26.10.0 Innovation trunk）」中能直接由当前源码验证的差异；8.0 一侧的描述以原文为准。

| # | 主题 | 原文 / 8.0 | trunk（本仓库） | 源码位置 |
| --- | --- | --- | --- | --- |
| 1 | 版本基线 | MySQL 8.0 | 26.10.0 Innovation，上一 LTS 9.7.0 | [MYSQL_VERSION:1-7](MYSQL_VERSION#L1-L7) |
| 2 | `lock_sys` 并发保护 | 单个 Lock Sys 大 Mutex | `locksys::Latches`：512 page shards + 512 table shards + global rw latch（`SHARDS_COUNT = 512`） | [lock0latches.h:50-104](storage/innobase/include/lock0latches.h#L50-L104)、[lock0latches.h:165](storage/innobase/include/lock0latches.h#L165)、[lock0lock.h:1082-1084](storage/innobase/include/lock0lock.h#L1082-L1084) |
| 3 | `rec_hash` 类型 | hash table 指针 | `Locks_hashtable`（cell 链表 + `cells_in_use` 位图，支持 append/prepend/move_to_front） | [lock0lock.h:1017-1079](storage/innobase/include/lock0lock.h#L1017-L1079) |
| 4 | 队列插入顺序 | 新锁加入 cell 链表末尾 | granted → **prepend 到 cell 头**；waiting → append 到 cell 尾；授予后 `move_to_front` | [lock0lock.cc:1192-1199](storage/innobase/lock/lock0lock.cc#L1192-L1199)、[lock0lock.cc:1239-1249](storage/innobase/lock/lock0lock.cc#L1239-L1249)、[lock0lock.cc:2206-2211](storage/innobase/lock/lock0lock.cc#L2206-L2211) |
| 5 | `lock_t.rec_lock` 字段 | 分开的 `space` / `page_no` | 合成 `page_id_t page_id`；bitmap 用 `Bitset` 封装 | [lock0priv.h:84-97](storage/innobase/include/lock0priv.h#L84-L97)、[lock0priv.h:257-280](storage/innobase/include/lock0priv.h#L257-L280) |
| 6 | 冲突判断接口 | `lock_rec_has_to_wait(trx, mode, lock2)` | `rec_lock_check_conflict()` 三态（`HAS_TO_WAIT`/`NO_CONFLICT`/`CAN_BYPASS`）+ `Trx_locks_cache` + HP 旁路 | [lock0lock.cc:539-630](storage/innobase/lock/lock0lock.cc#L539-L630)、[lock0lock.cc:888-910](storage/innobase/lock/lock0lock.cc#L888-L910) |
| 7 | Next Key 锁拆分 | 原文未提 | `lock_rec_lock_slow()` 先查 `mode|REC_NOT_GAP`，已有 Record Lock 时只补 Gap Lock（`lock_reuse_for_next_key_lock`） | [lock0lock.cc:1756-1791](storage/innobase/lock/lock0lock.cc#L1756-L1791)、[lock0lock.cc:1693-1716](storage/innobase/lock/lock0lock.cc#L1693-L1716) |
| 8 | 死锁检测 | 8.0.18 前：`add_to_waitq` 内 `deadlock_check`；之后移入后台线程、快照、事务→事务 | 后台 `lock_wait_timeout_thread`；`trx->lock.blocking_trx` 增量维护等待边；`lock_wait_request_check_for_cycles()` 变化即唤醒；候选环需 `reservation_no`/`wait_lock` 双校验 | [lock0wait.cc:1379-1429](storage/innobase/lock/lock0wait.cc#L1379-L1429)、[lock0lock.cc:1391-1408](storage/innobase/lock/lock0lock.cc#L1391-L1408)、[lock0wait.cc:1166-1233](storage/innobase/lock/lock0wait.cc#L1166-L1233) |
| 9 | 等待图构建 | 由等待队列推导阻塞者 | 快照直接读 `blocking_trx` | [lock0wait.cc:564-599](storage/innobase/lock/lock0wait.cc#L564-L599)、[trx0trx.h:412-434](storage/innobase/include/trx0trx.h#L412-L434) |
| 10 | 授予调度 | FCFS → CATS（8.0.3 引入，8.0.20 放弃 FCFS） | 高优先级优先 → `schedule_weight` 降序（stable_sort）→ 权重 ≤1 按队列位置；权重由后台线程累计 | [lock0lock.cc:2100-2216](storage/innobase/lock/lock0lock.cc#L2100-L2216)、[lock0wait.cc:609-642](storage/innobase/lock/lock0wait.cc#L609-L642)、[lock0wait.cc:836-860](storage/innobase/lock/lock0wait.cc#L836-L860) |
| 11 | 高优先级事务（HP） | 原文未展开 | 冲突可绕过非 HP 的 WAITING 锁；`trx_kill_blocking()` 强杀阻塞者；victim 仲裁 `trx_arbitrate()` | [lock0lock.cc:555-560](storage/innobase/lock/lock0lock.cc#L555-L560)、[trx0trx.cc:3477-3535](storage/innobase/trx/trx0trx.cc#L3477-L3535)、[trx0trx.ic:252-290](storage/innobase/include/trx0trx.ic#L252-L290) |
| 12 | RC 提前放锁入口 | `row_unlock_for_mysql()` | `row_prebuilt_t::try_unlock()` → `lock_rec_unlock()`（本仓库已无 `row_unlock_for_mysql` 符号） | [row0mysql.cc:2484-2560](storage/innobase/row/row0mysql.cc#L2484-L2560)、[lock0lock.cc:3814-3872](storage/innobase/lock/lock0lock.cc#L3814-L3872) |
| 13 | 锁时长语义 | 无 | `lock_duration_t`（`REGULAR` / `AT_LEAST_STATEMENT`）+ `trx->lock.inherit_all`，唯一性检查锁在 Purge 时仍继承为 gap 直到语句结束 | [lock0lock.h:511-520](storage/innobase/include/lock0lock.h#L511-L520)、[lock0lock.cc:2415-2423](storage/innobase/lock/lock0lock.cc#L2415-L2423)、[lock0lock.cc:2452-2479](storage/innobase/lock/lock0lock.cc#L2452-L2479) |
| 14 | 重复键语义标记 | `trx->duplicates`（`TRX_DUP_IGNORE`/`TRX_DUP_REPLACE`） | `row_prebuilt_t::replace` / `on_duplicate_key_update`，`allow_duplicates()` | [row0mysql.h:850](storage/innobase/include/row0mysql.h#L850)、[row0ins.cc:1913-1915](storage/innobase/row/row0ins.cc#L1913-L1915) |
| 15 | 唯一二级索引重复扫描 | 原文：恒为 Next Key Lock（8.0.26 后首条不等记录改 Gap） | 普通表同原文（`is_next` → `LOCK_GAP`）；DD/SDI 表由 `table->skip_gap_locks()` 跳过 gap 与 supremum；**判断对象是表而不是 trx** | [row0ins.cc:1965-2047](storage/innobase/row/row0ins.cc#L1965-L2047)、[dict0dict.ic:1241-1245](storage/innobase/include/dict0dict.ic#L1241-L1245) |
| 16 | 主键重复检查锁类型 | 原文：RC 用 Record Lock、RR 用 Next Key Lock | 源码**始终** `LOCK_REC_NOT_GAP`（`row_ins_duplicate_error_in_clust`） | [row0ins.cc:2234-2236](storage/innobase/row/row0ins.cc#L2234-L2236)、[row0ins.cc:2268-2270](storage/innobase/row/row0ins.cc#L2268-L2270) |
| 17 | `row_search_mvcc` 锁类型决策 | 内联 if 分支 | 抽出 `row_compare_row_to_range()`；新增「行在范围外且 gap 不相交 → 直接返回 `DB_RECORD_NOT_FOUND` 不加锁」 | [row0sel.cc:4290-4394](storage/innobase/row/row0sel.cc#L4290-L4394)、[row0sel.cc:5232-5251](storage/innobase/row/row0sel.cc#L5232-L5251) |
| 18 | 隐式锁判定快速路径 | — | `trx_rw_is_active()` 按 shard `min_id` 快速排除；`lock_sec_rec_some_has_impl()` 用 `can_older_trx_be_still_active()` / `PAGE_MAX_TRX_ID` 排除 | [trx0sys.ic:140-176](storage/innobase/include/trx0sys.ic#L140-L176)、[lock0lock.cc:947-1007](storage/innobase/lock/lock0lock.cc#L947-L1007) |
| 19 | XA PREPARE 释放读锁 | 原文未提 | `trx_prepare` 对 RC 及以下调用 `lock_trx_release_read_locks(trx, true)`：先 S 模式逐 shard 乐观重试，失败退回全局 X latch | [trx0trx.cc:3064-3075](storage/innobase/trx/trx0trx.cc#L3064-L3075)、[lock0lock.cc:3988-4086](storage/innobase/lock/lock0lock.cc#L3988-L4086) |
| 20 | 表锁存储 | `lock_sys` 表锁队列 | `dict_table_t::locks` 链表 + `count_by_mode[]` 计数（IS/IX 等待判断的快速路径） | [dict0mem.h:2444-2455](storage/innobase/include/dict0mem.h#L2444-L2455)、[lock0lock.cc:3640-3683](storage/innobase/lock/lock0lock.cc#L3640-L3683) |

---

## 附录 B 源码索引

| 文件 | 关键内容 |
| --- | --- |
| [storage/innobase/include/lock0types.h](storage/innobase/include/lock0types.h) | `enum select_mode`（47-51）、`enum lock_mode`（54-64）、`trx_schedule_weight_t`（91）、`lock_guid_t`（106-146） |
| [storage/innobase/include/lock0lock.h](storage/innobase/include/lock0lock.h) | lock flag 常量（961-1008）、`lock_duration_t`（511-520）、`Locks_hashtable`（1031-1079）、`lock_sys_t`（1081-1130）、`innobase_deadlock_detect`（251）、公共 API 声明 |
| [storage/innobase/include/lock0priv.h](storage/innobase/include/lock0priv.h) | 注释与规则（344-500+）、`lock_table_t`/`lock_rec_t`/`lock_t`（54-281）、`LOCK_PAGE_BITMAP_MARGIN`（342）、兼容/强度矩阵（578-616）、`RecID`（634-686）、`RecLock`（690-...）、`Locks_hashtable::find_*`（1126-1175） |
| [storage/innobase/include/lock0lock.ic](storage/innobase/include/lock0lock.ic) | `lock_rec_hash_value()`（47-49）、`lock_get_min_heap_no()`（54-66）、`lock_hash_get()` |
| [storage/innobase/include/lock0priv.ic](storage/innobase/include/lock0priv.ic) | `lock_clust_rec_some_has_impl()`（52-59）、`lock_rec_get_n_bits()`（61-64）、`lock_rec_set_nth_bit()`（66-74）、`lock_rec_get_nth_bit()`（80-92）、`lock_mode_compatible()`（103-110）、`lock_mode_stronger_or_eq()`（113-120） |
| [storage/innobase/include/lock0latches.h](storage/innobase/include/lock0latches.h) / [lock0latches.cc](storage/innobase/lock/lock0latches.cc) | `locksys::Latches` 分片 latch 设计（50-104、165、179、226）、`get_shard()`（lock0latches.cc:44-50） |
| [storage/innobase/include/lock0guards.h](storage/innobase/include/lock0guards.h) | `Global_exclusive_latch_guard`（40-44）、`Shard_latch_guard`（118-131） |
| [storage/innobase/lock/lock0lock.cc](storage/innobase/lock/lock0lock.cc) | `lock_sys_create`（290）、`lock_set_lock_and_trx_wait`（470）、`rec_lock_check_conflict`（539）、`lock_rec_has_expl`（768）、`lock_rec_other_has_conflicting`（888）、`lock_sec_rec_some_has_impl`（972）、`lock_alloc_from_heap`（1078）、`RecLock::lock_alloc`（1125）、`RecLock::lock_add`（1232）、`RecLock::create`（1272）、`lock_create_wait_for_edge`（1391）、`RecLock::add_to_waitq`（1430）、`lock_rec_add_to_queue`（1492）、`lock_rec_lock_fast`（1602）、`lock_reuse_for_next_key_lock`（1693）、`lock_rec_lock_slow`（1734）、`lock_rec_lock`（1849）、`lock_grant`（1915）、`lock_update_wait_for_edge`（2027）、`lock_rec_has_to_wait_for_granted`（2051）、`lock_rec_grant_by_heap_no`（2100）、`lock_grant_or_update_wait_for_edge`（2226）、`lock_rec_grant`（2259）、`lock_rec_dequeue_from_page`（2296）、`lock_rec_discard`（2305）、`lock_rec_inherit_to_gap`（2429）、`lock_rec_inherit_to_gap_if_gap_lock`（2485）、`lock_rec_move`（2507）、`lock_move_reorganize_page`（2568）、`lock_move_rec_list_end`（2674）、`lock_move_rec_list_start`（2759）、`lock_update_*`（2903-3184）、`lock_rec_unlock`（3814）、`lock_release_read_lock`（3904）、`lock_trx_release_read_locks`（4071）、`try_release_all_locks`（4093）、`lock_rec_insert_check_and_lock`（5035）、`lock_rec_convert_impl_to_expl_for_trx`（5141）、`lock_rec_convert_impl_to_expl`（5197）、`lock_clust_rec_modify_check_and_lock`（5246）、`lock_sec_rec_modify_check_and_lock`（5298）、`lock_sec_rec_read_check_and_lock`（5356）、`lock_clust_rec_read_check_and_lock`（5405）、`lock_cancel_waiting_and_release`（5727）、`lock_trx_release_locks`（5800）、`lock_cancel_if_waiting_and_release`（5853）、`lock_trx_alloc_locks`（6153） |
| [storage/innobase/lock/lock0wait.cc](storage/innobase/lock/lock0wait.cc) | `lock_wait_table_reserve_slot`（138）、`lock_wait_request_check_for_cycles`（204）、`lock_wait_suspend_thread`（206）、`lock_wait_release_thread_if_suspended`（361）、`lock_reset_wait_and_release_thread_if_suspended`（422）、`lock_wait_try_cancel`（465）、`lock_wait_check_and_cancel`（503）、`lock_wait_check_slots_for_timeouts`（543）、`lock_wait_snapshot_waiting_threads`（564）、`lock_wait_compute_initial_weights`（609）、`lock_wait_build_wait_for_graph`（652）、`lock_wait_rollback_deadlock_victim`（694）、`lock_wait_order_for_choosing_victim`（778）、`lock_wait_accumulate_weights`（836）、`lock_wait_publish_new_weights`（888）、`lock_wait_choose_victim`（919）、`lock_wait_check_candidate_cycle`（1166）、`lock_wait_handle_deadlock`（1134）、`lock_wait_find_and_handle_deadlocks`（1267）、`lock_wait_update_schedule_and_check_for_deadlocks`（1379）、`lock_wait_timeout_thread`（1434） |
| [storage/innobase/row/row0sel.cc](storage/innobase/row/row0sel.cc) | `sel_set_rec_lock`（1144）、`Row_sel_get_clust_rec_for_mysql::operator()`（3147，回表加锁 3286-3294）、`row_compare_row_to_range`（4290）、`row_search_mvcc`（4437） |
| [storage/innobase/row/row0ins.cc](storage/innobase/row/row0ins.cc) | `row_ins`（3578）、`row_ins_step`（3646）、`row_ins_set_rec_lock`（1381）、`row_ins_dupl_error_with_rec`（1870）、`row_allow_duplicates`（1913）、`row_ins_scan_sec_index_for_duplicate`（1921）、`row_ins_duplicate_error_in_clust`（2178）、`row_ins_must_modify_rec`（2307）、`row_ins_clust_index_entry_low`（2398）、`row_ins_sec_index_entry_low`（2826）、`row_ins_clust_index_entry`（3110）、`row_ins_sec_index_entry`（3195）、`row_ins_index_entry_step`（3472） |
| [storage/innobase/row/row0upd.cc](storage/innobase/row/row0upd.cc) | `row_upd_sec_step`（2443）、`row_upd_clust_step`（2988，锁检查 3062）、`row_upd`（3150）、`row_upd_step`（3242） |
| [storage/innobase/row/row0mysql.cc](storage/innobase/row/row0mysql.cc) | `row_mysql_handle_errors`（654）、`row_prebuilt_t::try_unlock`（2484） |
| [storage/innobase/row/row0vers.cc](storage/innobase/row/row0vers.cc) | `row_vers_impl_x_locked_low`（299）、`row_vers_impl_x_locked`（529） |
| [storage/innobase/btr/btr0cur.cc](storage/innobase/btr/btr0cur.cc) | `btr_cur_ins_lock_and_undo`（2551，插锁 2596）、`btr_cur_optimistic_insert`（2661）、`btr_cur_pessimistic_insert`（2929，modify 锁 3103/3111）、`btr_cur_optimistic_update`（3478）、`btr_cur_pessimistic_update`（3759）、`btr_cur_del_mark_set_clust_rec`（4274）、`btr_cur_del_mark_set_sec_rec`（4419）、`btr_cur_optimistic_delete_func`（4525）、`btr_cur_pessimistic_delete`（4606） |
| [storage/innobase/btr/btr0btr.cc](storage/innobase/btr/btr0btr.cc) / [page0page.cc](storage/innobase/page/page0page.cc) | `btr_page_reorganize_low`（1172）、`btr_page_split_and_insert`（2315）、`btr_compress`（3033）、`btr_discard_*`（3495/3568）；`page_copy_rec_list_end`（532）、`page_copy_rec_list_start`（669） |
| [storage/innobase/include/trx0trx.h](storage/innobase/include/trx0trx.h) / [trx0trx.cc](storage/innobase/trx/trx0trx.cc) / [trx0sys.ic](storage/innobase/include/trx0sys.ic) | `isolation_level_t`（671-694）、`skip_gap_locks()`（1120-1131）、`trx_lock_t`（396-573）、`TRX_WEIGHT`（1239-1241）、`trx_assign_read_view`（2360）、`trx_weight_ge`（2943）、`trx_kill_blocking`（3477）、`trx_prepare` 释放 gap 读锁（3064-3075）、`trx_release_impl_and_expl_locks`（1876）、`trx_lists_init_at_db_start`（1149）、`trx_rw_is_active`（trx0sys.ic:140-176） |
| [storage/innobase/handler/ha_innodb.cc](storage/innobase/handler/ha_innodb.cc) | `lock_wait_timeout` 系统变量（1117）、`thd_lock_wait_timeout`（1990）、`ha_innobase::index_read`（10469）、`ha_innobase::general_fetch`（10819）、`ha_innobase::external_lock`（18969，SERIALIZABLE 转 LOCK_S 在 19145）、`innobase_deadlock_detect` 系统变量注册（22720） |
| [storage/innobase/include/dict0mem.h](storage/innobase/include/dict0mem.h) / [dict0dict.ic](storage/innobase/include/dict0dict.ic) | `dict_table_t::locks` / `count_by_mode`（2444-2455）、`dict_table_t::skip_gap_locks()`（dict0dict.ic:1241-1245） |
| [storage/innobase/include/row0mysql.h](storage/innobase/include/row0mysql.h) | `row_prebuilt_t::allow_duplicates()`（850） |

---

## 参考

1. [MySQL 8.0 Code. https://github.com/mysql/mysql-server/tree/8.0](https://github.com/mysql/mysql-server/tree/8.0)
2. [数据库事务隔离发展历史. https://catkang.github.io/2018/08/31/isolation-level.html](https://catkang.github.io/2018/08/31/isolation-level.html)
3. [浅析数据库并发控制机制. https://catkang.github.io/2018/09/19/concurrency-control.html](https://catkang.github.io/2018/09/19/concurrency-control.html)
4. [MySQL 8.0 Reference Manual. 17.7.2.3 Consistent Nonlocking Reads. https://dev.mysql.com/doc/refman/8.0/en/innodb-consistent-read.html](https://dev.mysql.com/doc/refman/8.0/en/innodb-consistent-read.html)
5. [B+树数据库加锁历史. https://catkang.github.io/2022/01/27/btree-lock.html](https://catkang.github.io/2022/01/27/btree-lock.html)
6. [MySQL 8.0 Reference Manual. 17.7.2.1 Transaction Isolation Levels. https://dev.mysql.com/doc/refman/8.0/en/innodb-transaction-isolation-levels.html](https://dev.mysql.com/doc/refman/8.0/en/innodb-transaction-isolation-levels.html)
7. [InnoDB unique check 的问题. https://baotiao.github.io/2022/04/22/unique-key-check.html](https://baotiao.github.io/2022/04/22/unique-key-check.html)
8. [MySQL 常见死锁场景 – 并发 Replace into 导致死锁. https://baotiao.github.io/2023/06/11/innodb-replace-into.html](https://baotiao.github.io/2023/06/11/innodb-replace-into.html)
9. [MySQL 常见死锁场景 – 并发插入相同主键场景. https://baotiao.github.io/2024/03/19/primary-key-deadlock.html](https://baotiao.github.io/2024/03/19/primary-key-deadlock.html)
10. [Unexplainable InnoDB unique index locks on DELETE + INSERT with same values. https://bugs.mysql.com/bug.php?id=68021](https://bugs.mysql.com/bug.php?id=68021)
11. [Deep Dive into MySQL - Transaction lock - PART 1. https://kernelmaker.github.io/MySQL-Lock-1](https://kernelmaker.github.io/MySQL-Lock-1)
12. [Deep Dive into MySQL - Transaction lock - PART 2. https://kernelmaker.github.io/MySQL-Lock-2](https://kernelmaker.github.io/MySQL-Lock-2)
13. [庖丁解InnoDB之B+Tree. https://catkang.github.io/2025/03/03/mysql-btree.html](https://catkang.github.io/2025/03/03/mysql-btree.html)
14. [Tian, Boyu, et al. "Contention-aware lock scheduling for transactional databases." Proceedings of the VLDB Endowment 11.5 (2018): 648-662.](https://www.vldb.org/pvldb/vol11/p648-tian.pdf)
15. [Deep Dive into MySQL - Implicit Locks. https://kernelmaker.github.io/MySQL-implicit-locks](https://kernelmaker.github.io/MySQL-implicit-locks)
16. [庖丁解InnoDB之Undo LOG. https://catkang.github.io/2021/10/30/mysql-undo.html](https://catkang.github.io/2021/10/30/mysql-undo.html)
17. 整理骨架原文：[庖丁解InnoDB之Lock. https://catkang.github.io/2025/09/30/mysql-lock.html](https://catkang.github.io/2025/09/30/mysql-lock.html)
18. 美团技术团队：《Innodb中的事务隔离级别和锁的关系》（ameng，2014-08-20）. https://tech.meituan.com/2014/08/20/innodb-lock.html
