---
title: "庖丁解 MySQL 之 MVCC（源码整理版）"
date: 2027-01-02T21:15:02+08:00
lastmod: 2027-01-02T21:15:02+08:00
draft: false
categories: ["MySQL"]
tags: ["MySQL", "MVCC", "InnoDB", "源码"]
series: ["庖丁解 MySQL 源码整理"]
ShowToc: false
---
> **文档编号：v2**
>
> 源码基线：MySQL **26.10.0 Innovation** trunk（本仓库 [MYSQL_VERSION:1-6](MYSQL_VERSION#L1-L6)，上一 LTS 为 9.7.0）
>
> 整理骨架：仿照《庖丁解 InnoDB 之 REDO Log（源码整理版）》的章节组织——**全景速览 → 一条 SQL 的通俗之旅 → 为什么需要 → 需要什么样 → 记什么 → 怎么组织 → 怎么读 → 怎么安全回收 → 总结 → 延伸问答 → 附录**。每节保持“**先一句话通俗理解 → 再拆机制 → 最后落到源码**”的叙述顺序；MVCC 的机制核对以本仓库 InnoDB 源码为准，并与[《庖丁解 InnoDB 之 Undo Log（源码整理版）》](/posts/mysql/innodb-undo-log/)第 7 章、[《MySQL 面试问答（源码版）》](/posts/mysql/mysql-interview-qa/) Q2 交叉校验。
>
> v2 说明：读取并整理公众号「架构精进之路」文章《值得收藏，揭秘 MySQL 多版本并发控制实现原理》（2021-07-17），新增[第 9 章：公众号文章对照与补充](#9-公众号文章对照与补充)：补充其隔离级别背景、转账/总金额应用案例、MVCC 五步流程、ReadView/隐藏列术语对照与球员身高幻读案例，并按本仓库源码对文中隐藏列描述错位、`low_limit_id` 定义等表述做勘误。
>
> 阅读约定：
> - 文内形如 `[read0types.h:159-175](storage/innobase/include/read0types.h#L159-L175)` 的链接指向本仓库源码；行号以当前工作区为准，升级后可能漂移，请以函数名为准。
> - 代码块均为源码**节选**，有省略时会显式标注；中文注释为本文添加。
> - 本文把“快照读”称为**一致性非锁定读**（普通 `SELECT`），把 `SELECT ... FOR UPDATE/FOR SHARE`、`UPDATE`、`DELETE`、`INSERT` 等称为**当前读 / 锁定读**；二者走的不是同一条路径。
> - 本仓库为 26.10.0 trunk；与常见 MySQL 8.0 资料/实现相比可在当前源码中直接验证的差异，集中汇总在[附录 A](#附录-a-版本差异速查)。

| 版本 | 日期 | 变更摘要 |
| --- | --- | --- |
| v1 | 2027-01-02 | 首版：仿照 REDO 篇结构整理 MySQL InnoDB MVCC 专题文档；基于 26.10.0 trunk 源码覆盖隐藏列、Undo 版本链、ReadView 可见性、RR/RC 生命周期、二级索引一致性读、当前读/半一致读、Purge 水位与长事务，并给出源码索引与版本差异速查 |
| v2 | 2027-01-02 | 新增第 9 章“公众号文章对照与补充”：整理《值得收藏，揭秘 MySQL 多版本并发控制实现原理》的隔离级别背景、乐观锁/悲观锁、转账查总金额案例、MVCC 五步流程、ReadView 字段、球员身高幻读案例，并对隐藏列描述错位、`low_limit_id` 定义、Undo“整行快照”等表述做源码勘误与对齐 |

---

## 目录

- [全景速览：把 MVCC 当成“一张合影与一本历史账本”](#全景速览把-mvcc-当成一张合影与一本历史账本)
- [0. 一条 UPDATE 的 MVCC 之旅（通俗例子）](#0-一条-update-的-mvcc-之旅通俗例子)
  - [0.1 先插一行：版本链的起点](#01-先插一行版本链的起点)
  - [0.2 写事务改行：先写 Undo，再改隐藏列](#02-写事务改行先写-undo再改隐藏列)
  - [0.3 读事务拍合影：ReadView 里有什么](#03-读事务拍合影readview-里有什么)
  - [0.4 第一次查询：沿版本链回溯到可见版本](#04-第一次查询沿版本链回溯到可见版本)
  - [0.5 后来者与旧快照：同一时刻，两种答案](#05-后来者与旧快照同一时刻两种答案)
  - [0.6 当前读为什么能看到最新值？](#06-当前读为什么能看到最新值)
  - [0.7 旧版本什么时候能删？](#07-旧版本什么时候能删)
  - [0.8 一句话总结](#08-一句话总结)
- [1. 为什么需要 MVCC](#1-为什么需要-mvcc)
- [2. 需要什么样的 MVCC](#2-需要什么样的-mvcc)
- [3. MVCC 中记录了什么内容](#3-mvcc-中记录了什么内容)
  - [3.1 聚簇索引记录上的隐藏系统列](#31-聚簇索引记录上的隐藏系统列)
  - [3.2 Undo Record 里保存的历史版本](#32-undo-record-里保存的历史版本)
  - [3.3 ReadView 里保存的“快照证据”](#33-readview-里保存的快照证据)
  - [3.4 事务系统里的配套状态](#34-事务系统里的配套状态)
- [4. 版本链是如何组织的](#4-版本链是如何组织的)
  - [4.1 roll_ptr 的 7 字节布局](#41-roll_ptr-的-7-字节布局)
  - [4.2 版本链的形状](#42-版本链的形状)
  - [4.3 版本链与 Undo Log](#43-版本链与-undo-log)
  - [4.4 二级索引怎么参与 MVCC](#44-二级索引怎么参与-mvcc)
  - [4.5 trx_id 与 trx_no 的分工](#45-trx_id-与-trx_no-的分工)
- [5. 如何高效地读 MVCC](#5-如何高效地读-mvcc)
  - [5.1 ReadView 的创建与生命周期（RR 与 RC）](#51-readview-的创建与生命周期rr-与-rc)
  - [5.2 可见性判断：changes_visible](#52-可见性判断changes_visible)
  - [5.3 聚簇索引一致性读](#53-聚簇索引一致性读)
  - [5.4 单步回溯：trx_undo_prev_version_build](#54-单步回溯trx_undo_prev_version_build)
  - [5.5 二级索引一致性读](#55-二级索引一致性读)
  - [5.6 当前读、半一致读与幻读边界](#56-当前读半一致读与幻读边界)
  - [5.7 完整时序图](#57-完整时序图)
- [6. 如何安全地回收旧版本](#6-如何安全地回收旧版本)
  - [6.1 为什么不能随便删](#61-为什么不能随便删)
  - [6.2 Purge 视图：clone_oldest_view](#62-purge-视图clone_oldest_view)
  - [6.3 Purge 水位：m_lowest_needed_trx_no](#63-purge-水位m_lowest_needed_trx_no)
  - [6.4 Purge 具体删什么](#64-purge-具体删什么)
  - [6.5 长事务、History List Length 与 purge lag](#65-长事务history-list-length-与-purge-lag)
  - [6.6 一句话总结](#66-一句话总结)
- [7. 总结](#7-总结)
  - [7.1 四层数据组织](#71-四层数据组织)
  - [7.2 关键状态与水位](#72-关键状态与水位)
  - [7.3 常见误区与面试对照](#73-常见误区与面试对照)
- [8. 延伸问答：MVCC、锁与隔离级别的边界](#8-延伸问答mvcc锁与隔离级别的边界)
  - [8.1 MVCC 不等于“没有锁”](#81-mvcc-不等于没有锁)
  - [8.2 RR 能完全防幻读吗](#82-rr-能完全防幻读吗)
  - [8.3 RR 与 RC 怎么选](#83-rr-与-rc-怎么选)
  - [8.4 长事务为什么是 MVCC 的“天敌”](#84-长事务为什么是-mvcc-的天敌)
  - [8.5 一句话总结](#85-一句话总结)
- [9. 公众号文章对照与补充](#9-公众号文章对照与补充)
  - [9.1 文章信息与脉络](#91-文章信息与脉络)
  - [9.2 背景：隔离级别、三类异常与乐观锁](#92-背景隔离级别三类异常与乐观锁)
  - [9.3 MVCC 的作用与快照读/当前读](#93-mvcc-的作用与快照读当前读)
  - [9.4 应用案例：转账与管理员查总金额](#94-应用案例转账与管理员查总金额)
  - [9.5 文章版 MVCC 流程与源码对照](#95-文章版-mvcc-流程与源码对照)
  - [9.6 隐藏列与 ReadView 字段勘误](#96-隐藏列与-readview-字段勘误)
  - [9.7 幻读专题：从 RC 范围查询到球员身高案例](#97-幻读专题从-rc-范围查询到球员身高案例)
  - [9.8 总结对照与一句话补充](#98-总结对照与一句话补充)
- [附录 A 版本差异速查](#附录-a-版本差异速查)
- [附录 B 源码索引](#附录-b-源码索引)
- [参考](#参考)

---

## 全景速览：把 MVCC 当成“一张合影与一本历史账本”

先不用急着背结构体。把 InnoDB 的一行数据想象成一张**会不断改写的档案卡**：

- 卡片正面永远是**最新值**；背面印着两行小字：**最后是谁改的**（`DB_TRX_ID`）和**上一版存在哪里**（`DB_ROLL_PTR`）；
- 每次修改并不直接把旧值抹掉，而是先把“改之前的样子”抄进 **Undo Log（历史账本）**，再改写卡片正面，并把 `DB_ROLL_PTR` 指向刚写的那页历史；
- 读事务要读数据时，先给自己拍一张**合影（ReadView）**：记下“拍照这一刻，哪些写事务还在跑、下一个事务号发到几号、我自己是谁”；
- 拿到一行数据先看背面的 `DB_TRX_ID`：按合影判断这个版本可不可见；不可见就顺着 `DB_ROLL_PTR` 翻历史账本，一页页往前找，直到找到一个可见版本，或者翻到这条记录的“出生证明”（Insert Undo）为止；
- **普通 `SELECT` 只翻版本，不加行锁**，所以读不会等写、写也不会等读；
- `SELECT ... FOR UPDATE`、`UPDATE`、`DELETE` 是**当前读**：不看合影，直接读最新已提交版本并加锁；
- 历史账本不能无限膨胀。后台 **Purge** 会参考“最老的那张合影”，只回收**所有当前及未来读事务都不再需要**的旧版本。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":31,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":26,"rankSpacing":38,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    START(["普通 SELECT / 当前读 / DML"]):::startEnd
    subgraph W["① 写事务：改当前记录，把旧版本挂到 Undo（§3、§4）"]
        direction LR
        W1["UPDATE / DELETE<br/>修改聚簇索引记录"]:::action
        W2["trx_undo_report_row_operation<br/>写 Undo Record：旧 trx_id / 旧 roll_ptr / 旧字段值"]:::action
        W3["更新当前记录<br/>DB_TRX_ID = 自己<br/>DB_ROLL_PTR = 新 Undo Record"]:::key
        W4["提交：update undo 进 History List<br/>分配 trx_no，等待 Purge"]:::muted
        W1 --> W2 --> W3 --> W4
    end
    subgraph R["② 读事务：拍一张 ReadView 合影，再沿版本链回溯（§3.3、§5）"]
        direction LR
        R1["ReadView::prepare<br/>m_ids / up_limit / low_limit / creator"]:::key
        R2{"当前记录 DB_TRX_ID 可见？"}:::decision
        R3["返回当前版本"]:::action
        R4["沿 DB_ROLL_PTR 读 Undo<br/>trx_undo_prev_version_build()"]:::action
        R5{"prev_version 为空？"}:::decision
        R6["行对这张快照不存在<br/>跳到下一条记录"]:::muted
        R7["得到上一版本，继续判断"]:::action
        R1 --> R2
        R2 -->|"可见"| R3
        R2 -->|"不可见"| R4 --> R5
        R5 -->|"是（到 insert 链头）"| R6
        R5 -->|"否"| R7 --> R2
    end
    subgraph P["③ 回收：最老 ReadView 决定水位，Purge 清理旧版本（§6）"]
        direction LR
        P1["所有打开的 ReadView<br/>按 m_low_limit_no 从新到旧排列"]:::key
        P2["clone_oldest_view<br/>purge_sys->view（副本，closed）"]:::action
        P3["m_lowest_needed_trx_no<br/>min(最老视图, GTID persistor)"]:::key
        P4["Purge<br/>清理旧版本 / delete-mark 记录"]:::danger
        P5["截断 Undo History / 回收 Undo 空间"]:::action
        P1 --> P2 --> P3 --> P4 --> P5
    end
    subgraph C["④ 当前读：绕过快照，读最新版本并加锁（§5.6）"]
        direction LR
        C1["SELECT ... FOR UPDATE / FOR SHARE<br/>UPDATE / DELETE / INSERT"]:::danger
        C2["不分配新 ReadView<br/>不走 changes_visible()"]:::muted
        C3["读最新已提交版本<br/>加记录锁 / next-key lock"]:::action
        C1 --> C2 --> C3
    end
    START --> W1
    START --> R1
    START --> C1
    W3 -.->|"当前记录"| R2
    P1 -.->|"最老的视图钉住水位"| P3
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef decision fill:#fff8e1,stroke:#ef6c00,color:#e65100,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
    classDef muted fill:#eceff1,stroke:#78909c,color:#37474f,stroke-width:1.5px;
    style W fill:#f4f8fd,stroke:#64b5f6,stroke-width:1.2px;
    style R fill:#f4faf5,stroke:#81c784,stroke-width:1.2px;
    style P fill:#fffaf2,stroke:#ffb74d,stroke-width:1.2px;
    style C fill:#fdf4f7,stroke:#f06292,stroke-width:1.2px;
```

> 接下来的第 0 章先用一条 `UPDATE` 把整体流程串一遍，不涉及源码；第 1–2 章回答“**为什么需要 MVCC、需要满足什么约束**”，第 3–4 章回答“**记什么、版本链怎么串起来**”，第 5 章回答“**怎么判断可见、怎么回溯**”，第 6 章回答“**旧版本怎么安全回收**”。每节开头都有一句“一句话理解”，赶时间可以只读这些句子和表格。

---

## 0. 一条 UPDATE 的 MVCC 之旅（通俗例子）

先不急着看结构体和函数，用一张最简单的余额表，把 MVCC 从写版本、拍快照、读旧版本到回收的完整流程走一遍：

```sql
CREATE TABLE account (
  id INT PRIMARY KEY,
  balance INT NOT NULL
) ENGINE=InnoDB;

-- T1：插入初始记录并提交
INSERT INTO account VALUES (1, 1000);  -- T1
COMMIT;
```

下面用事务 ID `100 / 101 / 103` 分别代表 T1、T2、T3，只是为了把过程讲清楚。**注意：`trx->id`（可见性用的“事务 ID”）和 `trx->no`（提交排序、Purge 用的“事务编号”）在源码里共用同一个递增发号器，但在不同阶段分配**，第 4.5 节会专门拆开讲。

### 0.1 先插一行：版本链的起点

T1 拿到事务 ID `100`，插入 `(1, 1000)`。聚簇索引里这条记录大致是：

```text
当前记录：id=1, balance=1000
          DB_TRX_ID   = 100          ← 最后修改它的事务
          DB_ROLL_PTR = is_insert=1 → T1 的 Insert Undo Record（只记主键 id=1）
```

Insert Undo Record 不需要保存旧值——它只用于回滚时把这条新记录删掉。T1 提交后，这条 Insert Undo 本身就可以被清理；但记录上的 `DB_ROLL_PTR` 仍保留最高位 **`is_insert=1`**，作为版本链的“终点标记”。

### 0.2 写事务改行：先写 Undo，再改隐藏列

T2 拿到事务 ID `101`，执行更新但**先不提交**：

```sql
-- T2
BEGIN;
UPDATE account SET balance = 900 WHERE id = 1;
```

InnoDB 在聚簇索引记录上做两件事：

1. 先写一条 **Update Undo Record**（记作 `U2`）：记下旧 `DB_TRX_ID=100`、旧 `DB_ROLL_PTR`（指向 T1 的 Insert Undo），以及被改字段的旧值 `balance=1000`；
2. 再改写当前记录：`balance` 变成 `900`，`DB_TRX_ID` 改成 `101`，`DB_ROLL_PTR` 指向 `U2`。

```text
当前记录：id=1, balance=900
          DB_TRX_ID   = 101
          DB_ROLL_PTR ──→ U2：旧 trx_id=100，旧 roll_ptr（is_insert=1），旧 balance=1000
```

此时磁盘上只有“新版本 + 能还原旧版本的 Undo”，旧值并没有被覆盖丢失。

### 0.3 读事务拍合影：ReadView 里有什么

这时读事务 R1 在 **REPEATABLE READ** 下执行普通查询：

```sql
-- R1（RR）
BEGIN;
SELECT balance FROM account WHERE id = 1;
```

普通 `SELECT` 是一致性非锁定读，R1 会先创建一份 **ReadView（记作 V1）**。创建时 T2 还活跃，下一个待分配的事务 ID 是 `102`，所以 V1 的关键字段可以粗略写成：

| 字段 | 值（示例） | 含义 |
| --- | --- | --- |
| `m_ids` | `{101}` | 拍合影时仍活跃的读写事务 ID 集合（不含创建者自己） |
| `m_up_limit_id` | `101` | 低水位：`< 101` 的事务 ID 在合影前就已提交，可见 |
| `m_low_limit_id` | `102` | 高水位：`>= 102` 的事务在合影后才开始，不可见 |
| `m_creator_trx_id` | `0` | R1 是纯只读事务，还没分配事务 ID；若之后转写，会更新成自己的 ID |
| `m_low_limit_no` | 由提交序号水位决定 | 给 Purge 用的回收下限，**不参与可见性判断** |

T2 仍未提交，它的事务 ID `101` 落在 `m_ids` 里，所以对 V1 而言 T2 的修改“当作没发生”。

### 0.4 第一次查询：沿版本链回溯到可见版本

R1 读到 `id=1` 的当前记录：`DB_TRX_ID=101`。

1. `101` 不小于低水位 `101`，不是创建者自己，小于高水位 `102`，但在 `m_ids` 中 → **不可见**；
2. 顺着 `DB_ROLL_PTR` 找到 `U2`，用它还原出上一版本：`balance=1000`，旧 `DB_TRX_ID=100`；
3. `100 < m_up_limit_id(101)` → **可见**；
4. R1 返回 `1000`。

注意：T2 此时并未提交，R1 读到的是它修改前的旧版本，既没有读到脏数据，也没有等待 T2 的锁。

### 0.5 后来者与旧快照：同一时刻，两种答案

接着 T2 提交（提交时从发号器拿到事务编号 `trx_no=102`，Update Undo `U2` 进入 History List）。随后 T3 拿到事务 ID `103`，更新余额但**不提交**：

```sql
-- T2 已提交；T3 拿到 trx_id = 103
BEGIN;
UPDATE account SET balance = 800 WHERE id = 1;
```

此时版本链变成：

```text
当前记录：id=1, balance=800
          DB_TRX_ID   = 103
          DB_ROLL_PTR ──→ U3：旧 trx_id=101，旧 roll_ptr → U2，旧 balance=900
                            U2：旧 trx_id=100，旧 roll_ptr（is_insert=1），旧 balance=1000
```

现在同一时刻有三个读者：

- **R1 再查一次**（RR，继续用 V1）：当前版本 `103 >= m_low_limit_id(102)` → 不可见；翻 `U3` 得到 `balance=900, trx_id=101`，`101` 在 V1 的 `m_ids` 中 → **仍不可见**（V1 的合影里 T2 还是“活跃”的，哪怕 T2 后来提交了）；再翻 `U2` 得到 `balance=1000, trx_id=100`，`100 < 101` → **可见**。所以 R1 仍看到 `1000`。
- **新事务 R2** 在 T3 活跃时开启并查询（RR）：它的 ReadView V2 是 `m_ids={103}`、`m_up_limit_id=103`、`m_low_limit_id=104`。当前 `103` 不可见；翻 `U3` 得到 `trx_id=101`，`101 < 103` → **可见**，所以 R2 看到 `900`。
- **T3 自己**查询：当前记录的 `DB_TRX_ID=103` 正好等于 `m_creator_trx_id` → **自己的修改对自己可见**，看到 `800`。

| 读者 | 使用的 ReadView | 回溯路径 | 结果 |
| --- | --- | --- | --- |
| R1 | V1：`m_ids={101}`，up=101，low=102 | 103 不可见 → U3：101 在 m_ids → U2：100 可见 | `1000` |
| R2 | V2：`m_ids={103}`，up=103，low=104 | 103 不可见 → U3：101 可见 | `900` |
| T3 | creator=103 | 当前记录 103 == creator | `800` |

这就是 MVCC 的核心效果：**同一行数据在不同 ReadView 眼里可以是不同版本，读事务之间互不阻塞，也不需要等待写事务提交。**

### 0.6 当前读为什么能看到最新值？

如果 R1 此时执行：

```sql
SELECT * FROM account WHERE id = 1 FOR UPDATE;
```

它变成了**当前读**：不走 V1 的可见性判断，而是读最新已提交版本并加锁执行。T3 还没提交且持有该行的行锁，所以这条语句会**等待 T3 的锁**（或在超时/死锁时被回滚）。等 T3 提交后，当前读看到最新值 `800`。

这里有个容易混淆的点：

- R1 的普通 `SELECT` 仍然只看 V1，所以之后继续返回 `1000`；
- R1 如果把 `SELECT ... FOR UPDATE` 读到的 `800` **改成自己的值**，这条记录的 `DB_TRX_ID` 会变成 R1 自己的 ID，后续快照读会通过 `m_creator_trx_id` 看到**自己改的版本**；
- “快照读看到旧值、当前读看到新值”不是 bug，而是两套语义的分工。第 8 章会用它解释 RR 下“幻读”的边界。

### 0.7 旧版本什么时候能删？

R1 的 V1 还需要 `U2` 才能回答 `1000`，所以只要 R1 的 ReadView 还开着，Purge 就不能清理 T2 的 Update Undo，也不能清理被 `U3` 链着的更早版本。R2 还在读 `900`，同样会钉住更早的版本。

当 R1、R2 都提交或回滚、ReadView 关闭，且 T3 也提交后，不再有任何打开的 ReadView 需要这些旧版本，Purge 才会按水位回收 `U2`/`U3` 对应的旧版本与 Undo 空间。T1 的 Insert Undo 是另一回事：它在 T1 提交时就可以被清理（进入缓存或释放），因为它是事务回滚专用，版本链终点只靠 `roll_ptr` 的 `is_insert=1` 标记就能识别。

### 0.8 一句话总结

写事务在改写聚簇记录前，先把旧值写进 Undo，再用 `DB_TRX_ID / DB_ROLL_PTR` 把当前记录挂到版本链上；读事务用 ReadView 拍下“此刻谁还活跃”的合影，沿链挑选自己可见的版本；当前读绕过合影直接读最新版本并加锁；Purge 则等到最老的合影不再需要旧版本后，才安全地把历史账本擦掉。

有了这个整体印象，下面第 1 章开始回答“为什么非要这么设计”，并逐节回到当前源码验证细节。

---

## 1. 为什么需要 MVCC

> **一句话理解**：让**普通读**读一份不变的快照、**写**生成新版本，从而做到“读不阻塞写、写不阻塞读”；而需要看最新值的语句交给锁和当前读。

先看没有 MVCC 会怎样。最直接的并发控制是**读写互斥**：

- 读数据时加共享锁，写数据时加排他锁；
- 读事务还没结束，写事务就得等；写事务没提交，读事务也得等；
- 如果为了“不等”而直接读最新数据（类似读未提交），又会读到别人**尚未提交、随时可能回滚**的脏数据。

MVCC（Multi-Version Concurrency Control，多版本并发控制）换了一个思路：**不去抢同一份数据，而是让不同时间点的事务看到不同的版本**。

- 写事务修改记录时，不破坏旧版本，而是生成一个新版本，把旧版本保存在 Undo Log 中；
- 读事务在开始读时拍下一张 **ReadView**，定义“哪些事务的修改对我可见”；
- 读事务访问记录时，如果当前版本不可见，就沿着 `DB_ROLL_PTR` 找到历史版本，直到找到对自己可见的那一个；
- 读事务**不需要对用户记录加 S 锁 / X 锁**，所以不会和写事务的排他锁互相阻塞。

源码文件 `read0read.cc` 开头用三段“FACT + PROOF”直接写明了这套机制要保证的性质（[read0read.cc:40-181](storage/innobase/read/read0read.cc#L40-L181)）：

| 源码性质 | 通俗解释 |
| --- | --- |
| **FACT A**：Cursor read view on a secondary index sees only committed versions... | 从二级索引扫描时，看到的也只能是已提交版本；必要时必须回聚簇索引找历史版本 |
| **FACT B**：Cursor read view on a clustered index sees only committed versions... | 从聚簇索引扫描时，按 `DB_TRX_ID` 判断，必要时沿 `roll_ptr` 回溯 Undo |
| **FACT C**：Purge does not remove any delete-marked row that is visible in any cursor read view. | Purge 不能删掉任何仍可能被某个活跃 ReadView 看见的 delete-mark 记录 |

MVCC 不是单一数据结构，而是**四类角色 + 一套回收协议**的配合（[read0types.h:46-47](storage/innobase/include/read0types.h#L46-L47)、[read0read.cc:40-181](storage/innobase/read/read0read.cc#L40-L181)）：

| 角色 | 负责什么 | 源码落脚点 |
| --- | --- | --- |
| 记录上的隐藏列 `DB_TRX_ID` / `DB_ROLL_PTR` | 标明当前版本“谁改的、上一版在哪” | [row0row.ic:59-91](storage/innobase/include/row0row.ic#L59-L91) |
| Undo Log | 保存旧版本的字段值、旧 `DB_TRX_ID` 和旧 `DB_ROLL_PTR` | [trx0rec.cc:2450-2660](storage/innobase/trx/trx0rec.cc#L2450-L2660)、[trx0undo.ic:45-74](storage/innobase/include/trx0undo.ic#L45-L74) |
| ReadView | 记录快照时刻的活跃事务集合、上下水位、创建者；提供 `changes_visible()` | [read0types.h:159-175](storage/innobase/include/read0types.h#L159-L175)、[read0types.h:245-280](storage/innobase/include/read0types.h#L245-L280) |
| 读路径 + Purge | 读路径负责回溯版本；Purge 根据最老视图安全回收 | [row0vers.cc:1228-1321](storage/innobase/row/row0vers.cc#L1228-L1321)、[trx0purge.cc:247-293](storage/innobase/trx/trx0purge.cc#L247-L293) |

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":37,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":26,"rankSpacing":38,"padding":10,"htmlLabels":true}}}%%
flowchart LR
    W["写事务"]:::danger -->|"写 Undo + 改当前记录，不覆盖历史"| CHAIN["版本链<br/><small>当前记录 + Undo Record</small>"]:::action
    RD["普通 SELECT<br/><small>一致性非锁定读</small>"]:::action --> RV["ReadView<br/><small>快照可见性规则</small>"]:::key
    RV -->|"挑一个可见版本"| CHAIN
    CHAIN --> RES(["返回快照结果<br/><small>读不加行锁、不阻塞写</small>"]):::startEnd
    CUR["当前读<br/><small>FOR UPDATE / FOR SHARE / UPDATE / DELETE</small>"]:::danger -->|"读最新已提交版本 + 加锁"| LATEST["最新记录 / 最新已提交版本"]:::key
    OLD["旧版本"]:::muted -->|"所有 ReadView 都不再需要时"| PURGE["Purge 回收"]:::action
    RV -.->|"最老视图限制回收水位"| PURGE
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
    classDef muted fill:#eceff1,stroke:#78909c,color:#37474f,stroke-width:1.5px;
```

源码里 `row_search_mvcc()` 对两类读的分流很直接：

- `prebuilt->select_lock_type == LOCK_NONE`：走一致性读分支，语句开始时分配 ReadView，需要时读旧版本（[row0sel.cc:4839-4848](storage/innobase/row/row0sel.cc#L4839-L4848)）；
- 否则：走锁定读分支，先拿表级意向锁，后续对记录加锁，不分配新的 ReadView（[row0sel.cc:4849-4860](storage/innobase/row/row0sel.cc#L4849-L4860)）。

所以，**MVCC 的职责边界是“普通 SELECT 的快照读”**；写写冲突、当前读、唯一性检查、间隙保护仍然由锁和锁协议负责。

---

## 2. 需要什么样的 MVCC

> **一句话理解**：好的 MVCC 要同时满足四件事——**版本能认主**（知道每个版本是谁改的）、**快照能判定**（知道哪些事务不可见）、**旧版本能重建**（不看锁也能还原上一版）、**旧版本能回收**（不能无限堆积，也不能删错）。

把这四个约束翻译成源码设计：

| 约束 | 通俗理解 | 源码里的做法 |
| --- | --- | --- |
| **版本能认主** | 每条记录得自报“最后谁改的、上一版在哪” | 聚簇索引记录存 6B `DB_TRX_ID` + 7B `DB_ROLL_PTR`；更新时写入 `trx->id` 与新 `roll_ptr`（[btr0cur.cc:3360-3373](storage/innobase/btr/btr0cur.cc#L3360-L3373)、[row0upd.ic:136-164](storage/innobase/include/row0upd.ic#L136-L164)） |
| **快照能判定** | 读事务得知道“拍照时谁还活跃、谁在拍照后才开始、谁是自己” | `ReadView::prepare()` 复制 `rw_trx_ids`、记录低/高水位、创建者 ID 和提交序号水位（[read0read.cc:441-464](storage/innobase/read/read0read.cc#L441-L464)） |
| **旧版本能重建** | 即使新版本已经覆盖当前记录，也要能还原上一版全部字段和隐藏列 | Update Undo Record 保存旧字段值、旧 `DB_TRX_ID`、旧 `DB_ROLL_PTR`；回溯时用 `row_upd_rec_in_place()` 覆盖回记录（[trx0rec.cc:1250-1272](storage/innobase/trx/trx0rec.cc#L1250-L1272)、[trx0rec.cc:2603-2609](storage/innobase/trx/trx0rec.cc#L2603-L2609)） |
| **旧版本能回收** | 旧版本不能永远留着；但只要有读事务还可能需要，就不能删 | update undo 进入 History List，Purge 以最老 ReadView 的 `m_low_limit_no` 为水位回收（[trx0purge.cc:247-293](storage/innobase/trx/trx0purge.cc#L247-L293)） |
| **不影响当前读/写** | 需要最新值的语句不能被旧快照糊弄 | 当前读走 `select_lock_type != LOCK_NONE` 分支，读最新已提交版本并加记录锁（[row0sel.cc:4849-4860](storage/innobase/row/row0sel.cc#L4849-L4860)、[row0sel.cc:5235-5260](storage/innobase/row/row0sel.cc#L5235-L5260)） |

不同隔离级别本质上是在选择“**什么时候拍这张合影、合影用多久、当前读怎么加锁**”。`trx_t::isolation_level_t` 的枚举注释几乎就是一份现成的对照表（[trx0trx.h:671-694](storage/innobase/include/trx0trx.h#L671-L694)）：

| 隔离级别 | 普通 `SELECT` 的快照 | 当前读 / 加锁特点 | 源码依据 |
| --- | --- | --- | --- |
| `READ UNCOMMITTED` | 不回溯 Undo，直接读最新记录，可能脏读 | 低隔离级别，不加间隙锁 | [trx0trx.h:671-677](storage/innobase/include/trx0trx.h#L671-L677)、[row0sel.cc:5332-5334](storage/innobase/row/row0sel.cc#L5332-L5334) |
| `READ COMMITTED` | **每条语句**一个快照（语句级） | 当前读通常不加间隙锁；允许半一致读（semi-consistent read） | [trx0trx.h:679-684](storage/innobase/include/trx0trx.h#L679-L684)、[trx0trx.h:1120-1138](storage/innobase/include/trx0trx.h#L1120-L1138) |
| `REPEATABLE READ`（默认） | 事务内第一次一致性读建视图，之后**整个事务复用** | 锁定读使用 next-key locking 阻止区间插入 | [trx0trx.h:686-689](storage/innobase/include/trx0trx.h#L686-L689) |
| `SERIALIZABLE` | 显式事务里的普通 `SELECT` 被转成 `LOCK_S` 锁定读 | 加共享 next-key 锁，不再是快照读 | [trx0trx.h:691-693](storage/innobase/include/trx0trx.h#L691-L693)、[ha_innodb.cc:19145-19149](storage/innobase/handler/ha_innodb.cc#L19145-L19149) |

需要特别强调：**“MVCC 在 RC/RR 下工作”不等于“RC/RR 只靠 MVCC 就实现了隔离级别”**。InnoDB 的隔离级别是 **MVCC（快照读） + 锁（当前读/写）** 的组合；RR 的“快照读不幻读”与当前读的 next-key lock 是两套机制，不能混成一套。

---

## 3. MVCC 中记录了什么内容

> **一句话理解**：MVCC 要读得对，靠的是三份信息——**行上的当前版本**（隐藏列）、**Undo 里的历史版本**、**ReadView 里的快照名单**；它们分别回答“现在是谁改的”“上一版是什么”“我当时能看到谁”。

### 3.1 聚簇索引记录上的隐藏系统列

InnoDB 在表定义里按固定顺序加入三个系统列（[dict0dict.cc:1222-1249](storage/innobase/dict/dict0dict.cc#L1222-L1249)），长度常量定义在 [data0type.h:173-194](storage/innobase/include/data0type.h#L173-L194)：

| 系统列 | 长度 | 物理位置 | 作用 |
| --- | --- | --- | --- |
| `DB_ROW_ID` | 6 字节（`DATA_ROW_ID_LEN`） | 仅当表没有合适的唯一非空聚簇键时，作为隐藏聚簇键出现在聚簇索引记录里 | 给无主键表一个行标识；不是 MVCC 可见性判断用的 |
| `DB_TRX_ID` | 6 字节（`DATA_TRX_ID_LEN`） | 聚簇索引记录的隐藏系统列 | 最后插入或修改该记录的事务 ID（`trx->id`） |
| `DB_ROLL_PTR` | 7 字节（`DATA_ROLL_PTR_LEN`） | 紧跟在 `DB_TRX_ID` 后面 | 回滚指针：指向能重建上一版本的 Undo Record |

源码注释明确提醒：聚簇索引**不一定物理包含所有系统列**（例如 `DB_ROW_ID` 只有聚簇索引不是唯一索引时才需要）（[dict0dict.cc:1222-1228](storage/innobase/dict/dict0dict.cc#L1222-L1228)、[row0ins.cc:3499-3517](storage/innobase/row/row0ins.cc#L3499-L3517)）。真正参与 MVCC 的 `DB_TRX_ID` / `DB_ROLL_PTR` 只存在于聚簇索引记录上；二级索引记录没有这两列，只有页头 `PAGE_MAX_TRX_ID`（见 [4.4](#44-二级索引怎么参与-mvcc)）。

```cpp
// [dict0dict.cc:1234-1245] 逐字：系统列按固定顺序加入表定义
dict_mem_table_add_col(table, heap, "DB_ROW_ID", DATA_SYS,
                       DATA_ROW_ID | DATA_NOT_NULL, DATA_ROW_ID_LEN, false,
                       phy_pos, v_added, v_dropped);

dict_mem_table_add_col(table, heap, "DB_TRX_ID", DATA_SYS,
                       DATA_TRX_ID | DATA_NOT_NULL, DATA_TRX_ID_LEN, false,
                       phy_pos, v_added, v_dropped);

if (!table->is_intrinsic()) {
  dict_mem_table_add_col(table, heap, "DB_ROLL_PTR", DATA_SYS,
                         DATA_ROLL_PTR | DATA_NOT_NULL, DATA_ROLL_PTR_LEN,
                         false, phy_pos, v_added, v_dropped);
```

读记录上的隐藏列时，InnoDB 用 `row_get_rec_trx_id()` / `row_get_rec_roll_ptr()`（[row0row.ic:59-91](storage/innobase/include/row0row.ic#L59-L91)）：它们先确保索引是聚簇索引，再通过 `index->trx_id_offset` 定位到隐藏列；6 字节 `DB_TRX_ID` 的读写由 `trx_read_trx_id()` / `trx_write_trx_id()` 封装（[trx0sys.ic:121-138](storage/innobase/include/trx0sys.ic#L121-L138)），7 字节 `roll_ptr` 由 `trx_read_roll_ptr()` / `trx_write_roll_ptr()` 读写（[trx0undo.ic:97-112](storage/innobase/include/trx0undo.ic#L97-L112)）。虽然内存中的 `trx_id_t` 是 64 位，但落到页上的 `DB_TRX_ID` 只占 6 字节（48 位）。

**写操作怎么更新这两列？** 以原地更新为例（[btr0cur.cc:3360-3400](storage/innobase/btr/btr0cur.cc#L3360-L3400)）：

1. `btr_cur_upd_lock_and_undo()` 先发 Undo Record，返回 `roll_ptr`；
2. `row_upd_rec_sys_fields(rec, ..., trx, roll_ptr)` 把记录的 `DB_TRX_ID` 写成 `trx->id`，把 `DB_ROLL_PTR` 写成刚拿到的 `roll_ptr`（[row0upd.ic:136-164](storage/innobase/include/row0upd.ic#L136-L164)）；
3. `row_upd_rec_in_place()` 再把更新后的字段值写进记录（[row0upd.cc:469-535](storage/innobase/row/row0upd.cc#L469-L535)）。

删除标记（delete mark）的路径同理：先写 Undo，再打删除标记，最后 `row_upd_rec_sys_fields()` 更新隐藏列（[btr0cur.cc:4309-4347](storage/innobase/btr/btr0cur.cc#L4309-L4347)）。插入路径则由 `btr_cur_ins_lock_and_undo()` 写 Insert Undo，把新记录的 `DB_ROLL_PTR` 设为指向 Insert Undo 的 `roll_ptr`（[btr0cur.cc:2601-2626](storage/innobase/btr/btr0cur.cc#L2601-L2626)）。

```cpp
// [row0upd.ic:148-163] 节选：非压缩页上更新 DB_TRX_ID 与 DB_ROLL_PTR
ulint offset = index->trx_id_offset;
if (!offset) {
  offset = row_get_trx_id_offset(index, offsets);
}
// ...
trx_write_trx_id(rec + offset, trx->id);                       // 6 字节：新的事务 ID
trx_write_roll_ptr(rec + offset + DATA_TRX_ID_LEN, roll_ptr);  // 7 字节：新的回滚指针
```

### 3.2 Undo Record 里保存的历史版本

完整 Undo Record 编码见[《庖丁解 InnoDB 之 Undo Log（源码整理版）》第 3 章](/posts/mysql/innodb-undo-log/)，这里只挑 MVCC 最需要的部分。

**Insert Undo Record（`TRX_UNDO_INSERT_REC = 11`）**

- 只记录：`undo_no`、`table_id`、聚簇索引唯一键（主键，或隐藏 `DB_ROW_ID`）；
- 不记录旧值、旧 `DB_TRX_ID`、旧 `DB_ROLL_PTR`；
- 作用只有一个：事务回滚时按主键把新插入的记录删掉。对 MVCC 来说，它只代表“这条记录是某事务首次插入的”，没有更老版本。

**Update Undo Record（`TRX_UNDO_UPD_EXIST_REC = 12` / `TRX_UNDO_UPD_DEL_REC = 13` / `TRX_UNDO_DEL_MARK_REC = 14`）**

- 记录类型、`undo_no`、`table_id`；
- **旧 `info_bits`**（包含删除标记等信息）；
- **旧 `DB_TRX_ID`、旧 `DB_ROLL_PTR`**；
- 用于定位记录的键字段；
- 被更新字段的旧值（update vector 中的旧值）。

类型字节和编译信息、LOB 标志复用一个 `type_cmpl` 字节（[trx0rec.h:294-315](storage/innobase/include/trx0rec.h#L294-L315)、[trx0rec.h:321-359](storage/innobase/include/trx0rec.h#L321-L359)）。写入 Update Undo 时，`trx_undo_page_report_modify()` 先写入旧 `info_bits` 和旧系统列（[trx0rec.cc:1250-1272](storage/innobase/trx/trx0rec.cc#L1250-L1272)），再写入旧字段值（[trx0rec.cc:1303-1393](storage/innobase/trx/trx0rec.cc#L1303-L1393)）：

```cpp
// [trx0rec.cc:1250-1272] 节选：Update Undo 先保存旧 info_bits、旧 DB_TRX_ID、旧 DB_ROLL_PTR
*ptr++ = (byte)rec_get_info_bits(rec, dict_table_is_comp(table));

field = rec_get_nth_field(nullptr, rec, offsets,
                          index->get_sys_col_pos(DATA_TRX_ID), &flen);
ut_ad(flen == DATA_TRX_ID_LEN);
trx_id = trx_read_trx_id(field);
// ...
ptr += mach_u64_write_compressed(ptr, trx_id);   // 旧 DB_TRX_ID

field = rec_get_nth_field(nullptr, rec, offsets,
                          index->get_sys_col_pos(DATA_ROLL_PTR), &flen);
ut_ad(flen == DATA_ROLL_PTR_LEN);
ptr += mach_u64_write_compressed(ptr, trx_read_roll_ptr(field)); // 旧 DB_ROLL_PTR
```

解析侧 `trx_undo_update_rec_get_update()` 会把旧 `DB_TRX_ID` 和旧 `DB_ROLL_PTR` 当作**两个附加的更新字段**放进 `upd_t`（[trx0rec.cc:1754-1778](storage/innobase/trx/trx0rec.cc#L1754-L1778)）。这样回溯时只要用这个 update vector 覆盖当前记录，旧版本的**业务字段和隐藏列**就会一起恢复，外层循环才能继续拿旧版本的 `DB_TRX_ID` 做可见性判断，并用旧版本的 `DB_ROLL_PTR` 继续往更老翻。

`trx_undo_report_row_operation()` 的注释也直接点明了 Undo 的这两个消费者：**事务回滚**和**需要读取历史版本的一致性读**（[trx0rec.cc:2111-2116](storage/innobase/trx/trx0rec.cc#L2111-L2116)）。

### 3.3 ReadView 里保存的“快照证据”

`ReadView` 的核心定义在 [read0types.h:245-280](storage/innobase/include/read0types.h#L245-L280)，字段含义如下：

| 字段 | 源码含义 | 通俗解释 |
| --- | --- | --- |
| `m_low_limit_id` | High water mark：`trx_id >=` 它的事务一律不可见 | 拍合影时“下一个还没发出去的事务 ID”；之后才开始的事务 ID 都比它大 |
| `m_up_limit_id` | Low water mark：`trx_id <` 它的事务一律可见 | 合影时要么没有活跃事务（等于高水位），要么是最小的活跃事务 ID |
| `m_creator_trx_id` | 创建该视图的事务的 `trx->id`；纯只读事务可能为 0；若后来转写会由 `set_view_creator_trx_id()` 更新 | “我自己”；自己的修改永远对自己可见 |
| `m_ids` | 创建快照时活跃的读写事务 ID 的**升序集合**（不含创建者自己） | 合影里“当时还在跑、结果未定”的事务名单 |
| `m_low_limit_no` | 视图不需要 `trx_no` 小于它的事务的 Undo；Purge 可回收（若没有其他视图需要） | 给 Purge 用的“事务编号下限”，**不参与 `changes_visible()`** |
| `m_closed` | `std::atomic_bool`，视图是否已关闭 | 生命周期状态；关闭的视图可被复用 |

`ReadView::prepare()` 在 `trx_sys_mutex` 保护下一次性完成“拍照”（[read0read.cc:441-464](storage/innobase/read/read0read.cc#L441-L464)）：

```cpp
// [read0read.cc:441-464] 逐字：在 trx_sys_mutex 下初始化 ReadView
void ReadView::prepare(trx_id_t id) {
  ut_ad(trx_sys_mutex_own());

  m_creator_trx_id = id;

  m_low_limit_no = trx_get_serialisation_min_trx_no();

  m_low_limit_id = trx_sys_get_next_trx_id_or_no();

  ut_a(m_low_limit_no <= m_low_limit_id);

  if (!trx_sys->rw_trx_ids.empty()) {
    copy_trx_ids(trx_sys->rw_trx_ids);
  } else {
    m_ids.clear();
  }

  /* The first active transaction has the smallest id. */
  m_up_limit_id = !m_ids.empty() ? m_ids.front() : m_low_limit_id;

  ut_a(m_up_limit_id <= m_low_limit_id);

  m_closed.store(false);
}
```

几个容易忽略的细节：

- **为什么要加 `trx_sys_mutex`？** 因为 `copy_trx_ids()` 必须和“事务从 `rw_trx_ids` 中移除”互斥，否则快照可能既看到该事务不在活跃集合里、又看到它尚未提交的 Undo（或者反过来）。`rw_trx_ids` 的注释明确要求：事务必须在内存提交、释放锁**之前**从这里移除（[trx0sys.h:774-778](storage/innobase/include/trx0sys.h#L774-L778)）。
- **`m_ids` 为什么不包含创建者自己？** `copy_trx_ids()` 在复制时会把 `m_creator_trx_id` 过滤掉（[read0read.cc:348-402](storage/innobase/read/read0read.cc#L348-L402)）；`changes_visible()` 单独用 `id == m_creator_trx_id` 判断自己。这样 `m_ids.front()` 就是“除自己以外最小的活跃事务 ID”。
- **为什么 `m_low_limit_no <= m_low_limit_id` 成立？** `trx->id` 和 `trx->no` 共用同一个原子发号器 `trx_sys->next_trx_id_or_no`（[trx0sys.ic:201-240](storage/innobase/include/trx0sys.ic#L201-L240)）。`m_low_limit_no` 取的是仍在提交序列化中的最小 `trx_no`（或没有时取下一个待发值），`m_low_limit_id` 取的是 `prepare()` 时的下一个待发值，因此前者不可能超过后者。
- **`m_ids` 是有序数组**：`ids_t` 内部按升序维护，所以 `changes_visible()` 可以直接 `std::binary_search()`（[read0types.h:50-150](storage/innobase/include/read0types.h#L50-L150)、[read0types.h:159-175](storage/innobase/include/read0types.h#L159-L175)）。

### 3.4 事务系统里的配套状态

ReadView 不是凭空拍出来的，它依赖 `trx_sys_t` 里的几组全局状态（[trx0sys.h:685-778](storage/innobase/include/trx0sys.h#L685-L778)）：

| 全局字段 | 作用 | 源码 |
| --- | --- | --- |
| `mvcc` | MVCC 管理器接口指针，负责打开/关闭/克隆视图 | [trx0sys.h:691-693](storage/innobase/include/trx0sys.h#L691-L693) |
| `next_trx_id_or_no` | `trx->id` 与 `trx->no` 共用的原子发号器 | [trx0sys.h:712-721](storage/innobase/include/trx0sys.h#L712-L721) |
| `rw_trx_ids` | 当前活跃读写事务 ID 的升序数组，ReadView 拍“活跃名单”就是复制它 | [trx0sys.h:774-778](storage/innobase/include/trx0sys.h#L774-L778) |
| `serialisation_list` / `serialisation_min_trx_no` | 已拿到 `trx->no` 但提交 mtr 尚未结束的事务链表，以及其中最小 `trx->no` | [trx0sys.h:730-747](storage/innobase/include/trx0sys.h#L730-L747) |
| `rseg_history_len` | 已提交事务的 update undo 链表长度（History List Length），Purge 压力的核心指标 | [trx0sys.h:701-703](storage/innobase/include/trx0sys.h#L701-L703) |

**读写事务启动时分配 `trx->id` 并进入 `rw_trx_ids`**（[trx0trx.cc:1420-1437](storage/innobase/trx/trx0trx.cc#L1420-L1437)）：

```cpp
// [trx0trx.cc:1420-1430] 节选：启动读写事务时登记到 MVCC 的活跃集合
trx_sys_mutex_enter();

trx->id = trx_sys_allocate_trx_id();

trx_sys->rw_trx_ids.push_back(trx->id);

// ...
trx_add_to_rw_trx_list(trx);
```

**提交/回滚清理时从 `rw_trx_ids` 移除**（[trx0trx.cc:1853-1874](storage/innobase/trx/trx0trx.cc#L1853-L1874)）：

```cpp
// [trx0trx.cc:1857-1861] 节选：按顺序从 rw_trx_ids 中删除
trx_ids_t::iterator it = std::lower_bound(trx_sys->rw_trx_ids.begin(),
                                          trx_sys->rw_trx_ids.end(), trx->id);
ut_ad(*it == trx->id);
trx_sys->rw_trx_ids.erase(it);
```

调用点 `trx_release_impl_and_expl_locks()` 的注释说明了顺序要求：**为了快照一致性，必须在真正提交、释放锁之前把当前事务从 MVCC 活跃 ID 集合中移除**（[trx0trx.cc:1899-1903](storage/innobase/trx/trx0trx.cc#L1899-L1903)）。第 4.5 节还会解释它与 `serialisation_list` 的先后顺序。

---

## 4. 版本链是如何组织的

> **一句话理解**：聚簇记录上的 7 字节 `DB_ROLL_PTR` 是“历史版本的门牌号”，它指向一条 Update Undo Record；这条 Undo Record 里又存着“更上一版的 `DB_ROLL_PTR`”。一串 Update Undo 把版本从新到旧串起来，最后以带 `is_insert=1` 的 Insert Undo 门牌号收尾。

### 4.1 roll_ptr 的 7 字节布局

`DB_ROLL_PTR` 是 56 位（7 字节）的 `roll_ptr_t`，由 `trx_undo_build_roll_ptr()` 构造、`trx_undo_decode_roll_ptr()` 解码（[trx0undo.ic:45-74](storage/innobase/include/trx0undo.ic#L45-L74)）：

| 位段 | 宽度 | 字段 | 含义 |
| --- | --- | --- | --- |
| bit 55 | 1 | `is_insert` | 1 表示指向 Insert Undo Record，版本链到此结束 |
| bit 48..54 | 7 | `undo_num` | Undo 表空间编号（1..127；临时表/非 undo 表空间记 0）；8.0 之后明确改为 **undo space number**，再用 `trx_undo_num_to_space_id()` 映射成 `space_id`（[trx0rseg.ic:138-166](storage/innobase/include/trx0rseg.ic#L138-L166)） |
| bit 16..47 | 32 | `page_no` | Undo Page 的页号 |
| bit 0..15 | 16 | `offset` | Undo Record 在页内的偏移（上限 64KB） |

```cpp
// [trx0undo.ic:45-55] 逐字：构造 roll_ptr
inline roll_ptr_t trx_undo_build_roll_ptr(bool is_insert, space_id_t space_id,
                                          page_no_t page_no, ulint offset) {
  ut_ad(offset < 65536);

  ulint id =
      (fsp_is_undo_tablespace(space_id) ? undo_truncate::id2num(space_id) : 0);

  roll_ptr_t roll_ptr = (roll_ptr_t)is_insert << 55 | (roll_ptr_t)id << 48 |
                        (roll_ptr_t)page_no << 16 | offset;
  return (roll_ptr);
}

// [trx0undo.ic:63-74] 逐字：解码 roll_ptr
inline void trx_undo_decode_roll_ptr(roll_ptr_t roll_ptr, bool *is_insert,
                                     ulint *undo_num, page_no_t *page_no,
                                     ulint *offset) {
  ut_ad(roll_ptr < (1ULL << 56));
  *offset = (ulint)roll_ptr & 0xFFFF;
  roll_ptr >>= 16;
  *page_no = (ulint)roll_ptr & 0xFFFFFFFF;
  roll_ptr >>= 32;
  *undo_num = (ulint)roll_ptr & 0x7F;
  roll_ptr >>= 7;
  *is_insert = roll_ptr; /* true==1 */
}
```

拿到 `roll_ptr` 后，`trx_undo_get_undo_rec_low()` 的解码与读取步骤是（[trx0rec.cc:2380-2411](storage/innobase/trx/trx0rec.cc#L2380-L2411)）：

1. `trx_undo_decode_roll_ptr(roll_ptr, &is_insert, &undo_num, &page_no, &offset)` 拆出四段；
2. `trx_undo_num_to_space_id(undo_num, is_temp)` 得到 `space_id`；
3. 对 Undo Page 加 S latch，调用 `trx_undo_rec_copy()` 把整条 Undo Record 复制到堆内存；
4. 返回给 `trx_undo_prev_version_build()` 解析。

### 4.2 版本链的形状

用一张表 `t(id PK, a)` 举例：事务 I 插入 `(1, 'A')`，事务 J 改成 `'B'`，事务 K 改成 `'C'`。三条 Undo Record 的链路是：

```text
聚簇记录 (id=1, a='C')  DB_TRX_ID=K  DB_ROLL_PTR
   │
   ▼ roll_ptr
K 的 Update Undo Record：old trx_id=J，old roll_ptr，key id=1，旧值 a='B'
   │
   ▼ undo 中记录的 old roll_ptr
J 的 Update Undo Record：old trx_id=I，old roll_ptr，key id=1，旧值 a='A'
   │
   ▼ undo 中记录的 old roll_ptr（is_insert=1）
I 的 Insert Undo Record：key id=1（没有旧值）→ 版本链终点
```

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":41,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":28,"rankSpacing":40,"padding":10,"htmlLabels":true}}}%%
flowchart LR
    REC["聚簇索引记录<br/>id=1, a='C'<br/>DB_TRX_ID=K<br/>DB_ROLL_PTR"]:::key
    UK["K 的 Update Undo Record<br/>old trx_id=J<br/>old roll_ptr<br/>key id=1<br/>旧值 a='B'"]:::action
    UJ["J 的 Update Undo Record<br/>old trx_id=I<br/>old roll_ptr<br/>key id=1<br/>旧值 a='A'"]:::action
    UI["I 的 Insert Undo Record<br/>key id=1（无旧值）<br/>is_insert=1 → 链尾"]:::startEnd
    REC -->|"当前记录的 roll_ptr"| UK
    UK -->|"K 的 undo 中记录的 old roll_ptr"| UJ
    UJ -->|"J 的 undo 中记录的 old roll_ptr（is_insert=1）"| UI
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
```

单步回溯到链尾时，`trx_undo_prev_version_build()` 一上来就检查 `roll_ptr` 的 `is_insert` 位（[trx0rec.cc:2479-2486](storage/innobase/trx/trx0rec.cc#L2479-L2486)）：

```cpp
// [trx0rec.cc:2479-2486] 逐字：roll_ptr 是 insert 类型就没有更老版本
roll_ptr = row_get_rec_roll_ptr(rec, index, offsets);

*old_vers = nullptr;

if (trx_undo_roll_ptr_is_insert(roll_ptr)) {
  /* The record rec is the first inserted version */
  return true;
}
```

这带来一个重要推论：**Insert Undo Record 提交后可以被清理**，因为链尾判断只需要 `DB_ROLL_PTR` 最高位的 `is_insert` 标志，不需要真的去读那条 Insert Undo。Update Undo 则不同：它保存着旧值和旧指针，只要可能被 MVCC 读或被回滚使用，就必须保留。

还要区分两种“链”：

- **记录级版本链**：由聚簇记录的 `DB_ROLL_PTR` → Undo 中的 `old roll_ptr` 串起来，按“同一行的版本先后”排列；
- **Undo 页内记录链**：由 Undo Record 开头/结尾的 `next/prev` 偏移串起来，按“同一事务写入 Undo Log 的顺序”排列。

二者不是一回事；`roll_ptr` 链是 MVCC 的版本链，页内 `next/prev` 链见 Undo 篇。

### 4.3 版本链与 Undo Log

每个事务的 Undo Record 不是散落的单条记录，而是组织在自己的 **Undo Log** 里（Undo Log Header + 多条 Undo Record，完整结构见 [Undo 篇第 4 章](/posts/mysql/innodb-undo-log/)）：

- **Insert Undo Log**：事务只做插入时使用；提交时 `trx_undo_insert_cleanup()` 就可以清理（[trx0trx.cc:2064-2070](storage/innobase/trx/trx0trx.cc#L2064-L2070)）；
- **Update Undo Log**：事务做过更新/删除标记时使用；提交时写 Undo Log Header 的 `TRX_UNDO_TRX_NO`（事务编号 `trx->no`），挂到 Rollback Segment 的 History List 上，并把该 rseg 压入 Purge 优先队列（[trx0purge.cc:400-449](storage/innobase/trx/trx0purge.cc#L400-L449)、[trx0trx.cc:1550-1570](storage/innobase/trx/trx0trx.cc#L1550-L1570)、[trx0undo.h:540-551](storage/innobase/include/trx0undo.h#L540-L551)）。

```cpp
// [trx0purge.cc:427-443] 节选（有省略）：提交时把 update undo log 挂入 History List 并写入 trx_no
/* Add the log as the first in the history list */
flst_add_first(rseg_header + TRX_RSEG_HISTORY,
               undo_header + TRX_UNDO_HISTORY_NODE, mtr);

if (update_rseg_history_len) {
  trx_sys->rseg_history_len.fetch_add(n_added_logs);
  if (trx_sys->rseg_history_len.load() >
      srv_n_purge_threads * srv_purge_batch_size) {
    srv_wake_purge_thread_if_not_active();
  }
}

/* Update maximum transaction number for this rollback segment. */
mlog_write_ull(rseg_header + TRX_RSEG_MAX_TRX_NO, trx->no, mtr);

/* Write the trx number to the undo log header */
mlog_write_ull(undo_header + TRX_UNDO_TRX_NO, trx->no, mtr);
```

因此一条行的版本链**跨越多个事务、多个 Undo Log**：

- 当前记录（K 改的）→ K 的 Update Undo Log 里的一条 Undo Record；
- K 的 Undo Record 里记着的旧 `roll_ptr` → J 的 Update Undo Log 里的一条 Undo Record；
- 如此继续，直到某个 `roll_ptr` 的 `is_insert=1` 指向 I 的 Insert Undo Log。

History List 和 Purge 队列按 `TRX_UNDO_TRX_NO`（提交时分配的 `trx->no`）组织，而不是按行或按 `trx->id` 组织；这也是为什么需要第 4.5 节区分 `trx_id` 和 `trx_no`。

### 4.4 二级索引怎么参与 MVCC

二级索引记录**没有** `DB_TRX_ID` 和 `DB_ROLL_PTR`。只在二级索引页的页头 `PAGE_MAX_TRX_ID`（偏移 18，8 字节）记录“**可能修改过本页中记录的最大事务 ID**”（[page0types.h:75-77](storage/innobase/include/page0types.h#L75-L77)、[page0page.ic:59-91](storage/innobase/include/page0page.ic#L59-L91)）：

```cpp
// [page0page.ic:59-64] 逐字：读取页头 PAGE_MAX_TRX_ID
static inline trx_id_t page_get_max_trx_id(const page_t *page) /*!< in: page */
{
  ut_ad(page);

  return (mach_read_from_8(page + PAGE_HEADER + PAGE_MAX_TRX_ID));
}
```

判断一个二级索引页是否“整页都对当前视图可见”，用 `lock_sec_rec_cons_read_sees()`（[lock0lock.cc:263-287](storage/innobase/lock/lock0lock.cc#L263-L287)）：

```cpp
// [lock0lock.cc:282-286] 逐字：页级 max_trx_id 小于 up_limit 则整页可见
trx_id_t max_trx_id = page_get_max_trx_id(page_align(rec));

ut_ad(max_trx_id > 0);

return view->sees_all_trxs_with_id_smaller_or_equal_to(max_trx_id);
```

`sees_all_trxs_with_id_smaller_or_equal_to(id)` 的语义是“对所有 `x <= id`，`changes_visible(x)` 都为真”，当前实现就是 `id < m_up_limit_id`（[read0read_view_interface.h:42-48](storage/innobase/include/read0read_view_interface.h#L42-L48)、[read0types.h:177-180](storage/innobase/include/read0types.h#L177-L180)）。因为 `PAGE_MAX_TRX_ID` 是页上所有修改者的最大值，只要它 `< m_up_limit_id`，说明修改过这一页的所有事务都早于低水位，整页对当前快照可见。

如果这个条件不成立，二级索引页就不能单独证明可见性，必须**回表到聚簇索引**：

1. 用二级索引项里的主键构造聚簇索引查找键；
2. 打开聚簇索引游标找到对应聚簇记录；
3. 对聚簇记录做 `lock_clust_rec_cons_read_sees()`，不可见则沿 `DB_ROLL_PTR` 构建历史版本；
4. 如果拿到了历史版本（或二级索引项本身是 delete-mark），还要比较“这个历史版本是否真的对应我扫描到的这条二级索引项”（`row_sel_sec_rec_is_for_clust_rec()`，[row0sel.cc:3373-3385](storage/innobase/row/row0sel.cc#L3373-L3385)）；不对应就丢弃该二级索引项。

源码文件开头对二级索引的 FACT A 证明正是这个逻辑（[read0read.cc:40-86](storage/innobase/read/read0read.cc#L40-L86)）：

> When we access a secondary key record maximum transaction id is fetched from this record and this trx_id is compared to up_limit_id in the view. If trx_id in the record is greater or equal than up_limit_id in the view cluster record is accessed. ... If the secondary key record is delete-marked, its corresponding clustered record can be already be purged only if records trx_id < low_limit_no. Purge can't remove any record deleted by a transaction which was active when cursor was created.

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":43,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":24,"rankSpacing":36,"padding":10,"htmlLabels":true}}}%%
flowchart LR
    SEC["扫描到二级索引记录"]:::action --> VIS{"PAGE_MAX_TRX_ID<br/>&lt; m_up_limit_id ?"}:::decision
    VIS -->|"是：整页对快照可见"| OK["非 delete-mark 即可返回<br/><small>覆盖索引可直接取值，无需回表</small>"]:::startEnd
    VIS -->|"否：页内有新事务改过"| CL["按主键回表<br/>row_sel_get_clust_rec_for_mysql()"]:::action
    CL --> CHK{"聚簇记录 DB_TRX_ID 可见？"}:::decision
    CHK -->|"是"| CMP
    CHK -->|"否"| BUILD["沿 DB_ROLL_PTR 构建历史版本<br/>trx_undo_prev_version_build()"]:::key
    BUILD --> CMP{"历史版本/可见聚簇版本<br/>还对应这条二级索引项？<br/>row_sel_sec_rec_is_for_clust_rec()"}:::decision
    CMP -->|"是"| RET["返回聚簇版本（或覆盖列）"]:::startEnd
    CMP -->|"否"| SKIP["跳过这条过期的二级索引项"]:::danger
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef decision fill:#fff8e1,stroke:#ef6c00,color:#e65100,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
```

两个实际结论：

- **普通覆盖索引扫描**：如果二级索引页的 `PAGE_MAX_TRX_ID` 足够老，整页可见，InnoDB 可以直接从二级索引返回覆盖列，不必回表；一旦页上有“可疑的新事务”，即使查询列都在二级索引里，也会走回表分支去聚簇索引找历史版本（[row0sel.cc:5369-5396](storage/innobase/row/row0sel.cc#L5369-L5396) 中的 `goto requires_clust_rec`）。
- **更新/删除后的过期二级索引项**：例如 T1 把 `b=2` 改成 `b=5`，二级索引里可能同时存在旧项 `b=2`（delete-mark）和新项 `b=5`。旧快照扫描到 `b=2` 时，页级 `PAGE_MAX_TRX_ID` 已经不满足可见条件，于是回表找到旧版本 `b=2`；`row_sel_sec_rec_is_for_clust_rec()` 发现二者匹配，就返回旧版本。反过来，如果某个旧二级索引项对应的聚簇版本已经不再匹配，就跳过它。

### 4.5 trx_id 与 trx_no 的分工

这是源码里最容易混的一对概念。它们共用同一个发号器，但**分配时机、存放位置、用途都不同**：

| 维度 | `trx->id`（事务 ID） | `trx->no`（事务编号 / serialisation number） |
| --- | --- | --- |
| 分配时机 | 事务启动为读写事务 / 首次需要写时（`trx_start_low()`） | 提交写 update undo 历史时（`trx_serialisation_number_get()` → `trx_add_to_serialisation_list()`） |
| 发号器 | `trx_sys->next_trx_id_or_no.fetch_add(1)`（在 `trx_sys_mutex` 下） | 同一个 `next_trx_id_or_no`（在 `trx_sys_serialisation_mutex` 下） |
| 存到哪里 | 聚簇记录 `DB_TRX_ID`、Undo Record 的旧 `trx_id`、ReadView 的 `m_ids` / 上下水位 / `m_creator_trx_id` | Undo Log Header `TRX_UNDO_TRX_NO`、Rollback Segment `TRX_RSEG_MAX_TRX_NO`、`serialisation_list`、`serialisation_min_trx_no` |
| 用来做什么 | **可见性判断**：`changes_visible(trx_id)` | **提交顺序 / 回收水位**：History List 排序、Purge 判断哪些 Undo 可以回收 |
| 初始值 / 特殊值 | 只读事务可为 0；只读转写后补分配 | 初始为 `TRX_ID_MAX`；只读事务通常不需要 update undo，也不进入 History List |

对应源码：

- `trx_t` 的字段定义（[trx0trx.h:722-730](storage/innobase/include/trx0trx.h#L722-L730)）和 `ReadView` 的 `m_low_limit_no` 注释（[read0types.h:268-271](storage/innobase/include/read0types.h#L268-L271)）；
- 分配器与工具函数（[trx0sys.ic:201-240](storage/innobase/include/trx0sys.ic#L201-L240)）；
- `trx_add_to_serialisation_list()` 分配 `trx->no` 并维护 `serialisation_min_trx_no`（[trx0trx.cc:1481-1502](storage/innobase/trx/trx0trx.cc#L1481-L1502)）；
- 只有存在 update undo 的事务才在写 History List 时分配 `trx->no`（[trx0trx.cc:1582-1643](storage/innobase/trx/trx0trx.cc#L1582-L1643)）。

```cpp
// [trx0trx.cc:1481-1501] 节选：提交序列化时分配 trx->no，并把它登记到 serialisation_list
static inline bool trx_add_to_serialisation_list(trx_t *trx) {
  trx_sys_serialisation_mutex_enter();

  trx->no = trx_sys_allocate_trx_no();

  /* Update the latest transaction number. */
  ut_d(trx_sys->rw_max_trx_no = trx->no);

  if (trx->read_only) {
    trx_sys_serialisation_mutex_exit();
    return false;
  }

  UT_LIST_ADD_LAST(trx_sys->serialisation_list, trx);

  if (UT_LIST_GET_LEN(trx_sys->serialisation_list) == 1) {
    trx_sys->serialisation_min_trx_no.store(trx->no);
  }

  trx_sys_serialisation_mutex_exit();
  return true;
}
```

**清理顺序为什么重要？** 事务结束时先把自己从 `rw_trx_ids` 移除（提交序列化之前、释放锁之前），然后才从 `serialisation_list` 移除；源码对此有明确注释（[trx0trx.cc:1957-1961](storage/innobase/trx/trx0trx.cc#L1957-L1961)）：

> It is important to remove the transaction from the serialisation list after it is erased from the rw_trx_ids / rw_trx_list (not before!). Otherwise a read-view could be created, which could still pretend that changes of this transaction are invisible, but related undo records could become purged (because trx->no would no longer protect them).

反过来，如果先移除 `serialisation_list`，`serialisation_min_trx_no` 就会前移，Purge 可能把 Undo 清掉；而此时新开的 ReadView 还可能把这个事务当作不可见、需要读它的旧版本——就会出现“视图认为该找历史版本，但历史版本已经被删”的矛盾。**先退出活跃 ID 集合，再退出提交序列化保护**，保证了：任何需要看到该事务旧版本的新 ReadView，要么在它仍被 `trx_no` 保护时创建，要么已经把它视为可见而不再需要旧版本。

## 5. 如何高效地读 MVCC

> **一句话理解**：一条普通 `SELECT` 的 MVCC 读路径只有三步——**按隔离级别拿到 ReadView → 问当前记录的 `DB_TRX_ID` 可不可见 → 不可见就沿 `DB_ROLL_PTR` 回溯，直到可见或到链头**；每一步只读内存/页，不需要等待写事务的行锁。

### 5.1 ReadView 的创建与生命周期（RR 与 RC）

> **一句话理解**：RR 在事务**第一次普通 SELECT**时拍一张合影，整个事务一直用；RC 在**每条语句**开始时重新拍一张，语句结束就把旧合影盖个“已关闭”的章。普通 `BEGIN` 本身不会立刻拍合影，`START TRANSACTION WITH CONSISTENT SNAPSHOT` 才是“开局就拍”。

**第一步：语句开始，判断读类型**。`row_search_mvcc()` 在每个语句第一次扫描时检查：如果 `select_lock_type == LOCK_NONE`，说明这是一致性非锁定读，就调用 `trx_assign_read_view(trx)`（[row0sel.cc:4839-4848](storage/innobase/row/row0sel.cc#L4839-L4848)）：

```cpp
// [row0sel.cc:4839-4848] 逐字：非锁定读在语句开始分配 ReadView
} else if (prebuilt->select_lock_type == LOCK_NONE) {
  /* This is a consistent read */
  /* Assign a read view for the query */

  if (!srv_read_only_mode) {
    trx_assign_read_view(trx);
    DEBUG_SYNC_C("after_mvcc_assign_read_view");
  }

  prebuilt->sql_stat_start = false;
}
```

**第二步：已开就复用，没开才准备**。`trx_assign_read_view()` 本身很薄（[trx0trx.cc:2360-2372](storage/innobase/trx/trx0trx.cc#L2360-L2372)）：

```cpp
// [trx0trx.cc:2360-2372] 逐字
void trx_assign_read_view(trx_t *trx) {
  ut_ad(trx_can_be_handled_by_current_thread_or_is_hp_victim(trx));
  ut_ad(trx->state.load(std::memory_order_relaxed) == TRX_STATE_ACTIVE);

  if (srv_read_only_mode) {
    ut_ad(trx->read_view == nullptr);
    return;
  }

  if (!trx_sys->mvcc->is_view_open(trx->read_view)) {
    trx_sys->mvcc->view_open(trx->read_view, trx);
  }
}
```

在 RR 下，事务内第一条普通 `SELECT` 看到 `trx->read_view` 尚未打开，于是进入 `MVCC::view_open()`；后续普通 `SELECT` 再进来时 `is_view_open()` 已经为真，直接返回，**整个事务复用同一份 ReadView**。

`MVCC::view_open()` 的慢路径会在 `trx_sys_mutex` 下从空闲池取一个 `ReadView`（或新建），调用 `prepare(trx->id)`，再挂入 `m_views`（[read0read.cc:603-623](storage/innobase/read/read0read.cc#L603-L623)）：

```cpp
// [read0read.cc:603-622] 逐字
trx_sys_mutex_enter();

if (view != nullptr) {
  UT_LIST_REMOVE(m_views, view);

} else {
  view = get_view();
}

if (view != nullptr) {
  view->prepare(trx->id);

  UT_LIST_ADD_FIRST(m_views, view);

  ut_ad(!view->is_closed());

  ut_d(validate());
}

trx_sys_mutex_exit();
```

**第三步：RC 在语句结束时关闭视图**。`ha_innobase::end_stmt()` 里，如果当前不在显式多语句事务中会直接提交（AC-NL-RO 事务在 `trx_commit_in_memory()` 里关闭视图，[trx0trx.cc:2025-2027](storage/innobase/trx/trx0trx.cc#L2025-L2027)）；否则当隔离级别 `<= READ COMMITTED` 时，把视图关闭（[ha_innodb.cc:19229-19232](storage/innobase/handler/ha_innodb.cc#L19229-L19232)）：

```cpp
// [ha_innodb.cc:19229-19232] 逐字：RC 语句结束关闭视图
} else if (trx->isolation_level <= TRX_ISO_READ_COMMITTED &&
           trx_sys->mvcc->is_view_open(trx->read_view)) {
  trx_sys->mvcc->view_close(trx->read_view, false);
}
```

下一次访问表、上表锁时，低隔离级别还会再检查并关闭残留视图，注释写得很直白：“At low transaction isolation levels we let each consistent read set its own snapshot”（[ha_innodb.cc:19817-19824](storage/innobase/handler/ha_innodb.cc#L19817-L19824)）。因此 RC 下每条语句重新调用 `row_search_mvcc()` 时，`trx->read_view` 处于关闭状态，`trx_assign_read_view()` 会走 `view_open()` 重新拍一张新的合影。

**`view_close(view, false)` 并不销毁对象**。它只是把 `m_closed` 原子地置为 `true`；真正把视图从 `m_views` 移到 `m_free` 是在 `own_mutex == true` 的路径上（[read0read.cc:777-793](storage/innobase/read/read0read.cc#L777-L793)）：

```cpp
// [read0read.cc:777-793] 逐字
void MVCC::view_close(ReadView *&view, bool own_mutex) {
  /* Note: this can be called for a read view that was already closed. */
  if (!view->m_closed.load()) {
    view->m_closed.store(true);
  }

  /* Note: The assumption here is that AC-NL-RO transactions will
  call this function with own_mutex == false. */
  if (own_mutex) {
    UT_LIST_REMOVE(m_views, view);
    UT_LIST_ADD_LAST(m_free, view);

    ut_d(validate());

    view = nullptr;
  }
}
```

这样 RC 事务下一次 `view_open()` 可以直接复用挂在 `trx->read_view` 上的这个对象，而不必重新分配。视图的 open / closed 状态约定在 [read0mvcc_interface.h:32-55](storage/innobase/include/read0mvcc_interface.h#L32-L55) 有完整说明：closed 的视图对象可以低成本重新打开；`clone_oldest_view()` 克隆出来的 purge 视图则始终是 closed。

**autocommit 非锁定只读的复用快路径**：在 `MVCC::view_open()` 开头，如果当前事务是 `trx_is_autocommit_non_locking(trx)` 且旧视图 `view->empty()`（上次快照没有活跃读写事务 ID），并且 `view->m_low_limit_id == trx_sys_get_next_trx_id_or_no()`（上次拍照后没有新事务启动），那么这份旧视图与新建视图等价，可以直接把 `m_closed` 翻回 `false` 返回，完全不用抢 `trx_sys_mutex`（[read0read.cc:592-600](storage/innobase/read/read0read.cc#L592-L600)）。否则再把 `m_closed` 置回 `true`，走上面的慢路径（[read0read.cc:603-623](storage/innobase/read/read0read.cc#L603-L623)）。

**`START TRANSACTION WITH CONSISTENT SNAPSHOT` 的差别**：这个语法会让 RR 事务在**事务开始**就调用 `trx_assign_read_view()`，不必等到第一条普通 `SELECT`；在 RC 下会被忽略并给出 warning（[ha_innodb.cc:5965-5990](storage/innobase/handler/ha_innodb.cc#L5965-L5990)）：

```cpp
// [ha_innodb.cc:5976-5984] 节选：只有 RR 会立即分配 ReadView
if (trx->isolation_level == TRX_ISO_REPEATABLE_READ) {
  trx_assign_read_view(trx);
} else {
  push_warning_printf(thd, Sql_condition::SL_WARNING, HA_ERR_UNSUPPORTED,
                      "InnoDB: WITH CONSISTENT SNAPSHOT"
                      " was ignored because this phrase"
                      " can only be used with"
                      " REPEATABLE READ isolation level.");
}
```

**只读事务后来变成读写事务**：纯只读事务可能没有 `trx->id`（ReadView 的 `m_creator_trx_id=0`）；如果它在同一个事务里后来执行了写操作，InnoDB 会分配 `trx->id`，并调用 `set_view_creator_trx_id()` 更新已经打开的 ReadView，保证自己的修改对自己可见（[trx0trx.cc:3459-3470](storage/innobase/trx/trx0trx.cc#L3459-L3470)、[read0read.h:120-130](storage/innobase/include/read0read.h#L120-L130)、[read0types.h:230-235](storage/innobase/include/read0types.h#L230-L235)）。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":47,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":26,"rankSpacing":36,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    A(["事务 / 语句开始"]):::startEnd --> B{"读类型与隔离级别？"}:::decision
    B -->|"RR 普通 SELECT（首次）"| C["row_search_mvcc<br/>trx_assign_read_view()"]:::action
    C --> D["MVCC::view_open()<br/>ReadView::prepare()"]:::key
    D --> E["同一事务后续普通 SELECT<br/>is_view_open() 为真，直接复用"]:::action
    E --> F["事务提交 / 回滚 / 断开连接<br/>view_close()"]:::muted
    B -->|"RC 普通 SELECT（每条语句）"| G["语句开始：view_open() 新建/复用"]:::action
    G --> H["语句结束：view_close(view, false)<br/>仅标记 m_closed = true"]:::muted
    H -->|"下一条语句"| G
    B -->|"START TRANSACTION WITH<br/>CONSISTENT SNAPSHOT（仅 RR）"| I["事务开始即 trx_assign_read_view()"]:::action
    I --> E
    B -->|"当前读：FOR UPDATE / FOR SHARE<br/>UPDATE / DELETE / INSERT"| J["不分配新 ReadView<br/>读最新已提交版本并加锁"]:::danger
    K["autocommit 非锁定只读<br/>无新事务 ID 时免 trx_sys_mutex 复用"]:::key -.-> G
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef decision fill:#fff8e1,stroke:#ef6c00,color:#e65100,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
    classDef muted fill:#eceff1,stroke:#78909c,color:#37474f,stroke-width:1.5px;
```

把常见场景对齐成一张表：

| 场景 | 什么时候拍/建 ReadView | 用多久 | 关闭时机 |
| --- | --- | --- | --- |
| RR 普通 `SELECT` | 事务内第一条一致性读 | 整个事务复用 | 事务提交/回滚，或连接断开（[trx0trx.cc:697-699](storage/innobase/trx/trx0trx.cc#L697-L699)、[trx0trx.cc:2046-2050](storage/innobase/trx/trx0trx.cc#L2046-L2050)） |
| `START TRANSACTION WITH CONSISTENT SNAPSHOT` | 事务开始 | 整个事务复用（仅 RR） | 同上 |
| RC 普通 `SELECT` | 每条语句第一次一致读 | 单条语句 | 语句结束（[ha_innodb.cc:19229-19232](storage/innobase/handler/ha_innodb.cc#L19229-L19232)）或下一语句开始前（[ha_innodb.cc:19817-19824](storage/innobase/handler/ha_innodb.cc#L19817-L19824)） |
| `SELECT ... FOR UPDATE/FOR SHARE`、`UPDATE/DELETE/INSERT` | 不分配新 ReadView | —— | —— |
| autocommit 非锁定只读 | `view_open()` 快路径，能复用直接复用 | 单次查询 | 查询结束关闭，对象留在 `trx->read_view` 供下次快路径复用 |

### 5.2 可见性判断：changes_visible

> **一句话理解**：给定记录上的 `DB_TRX_ID`，ReadView 按四步投票——**早于低水位或自己的 → 可见；不早于高水位 → 不可见；在活跃名单 `m_ids` 里 → 不可见；否则 → 可见**。

真正的判断函数只有十几行（[read0types.h:159-175](storage/innobase/include/read0types.h#L159-L175)）：

```cpp
// [read0types.h:159-175] 逐字：ReadView 的可见性核心算法
[[nodiscard]] bool changes_visible(trx_id_t id) const override {
  ut_ad(id > 0);

  if (id < m_up_limit_id || id == m_creator_trx_id) {
    return true;
  }
  if (id >= m_low_limit_id) {
    return false;
  }
  if (m_ids.empty()) {
    return true;
  }

  const ids_t::value_type *p = m_ids.data();

  return !std::binary_search(p, p + m_ids.size(), id);
}
```

按代码顺序解释：

1. **`id < m_up_limit_id`**：这个事务 ID 比“快照时最小的活跃读写事务 ID”还小，说明在拍合影前它就已经结束/提交了（准确说，它不可能是快照时仍活跃的事务），可见；
2. **`id == m_creator_trx_id`**：创建者自己改的，永远可见（只读事务的 `m_creator_trx_id` 可能为 0，但记录的 `DB_TRX_ID` 不会为 0）；
3. **`id >= m_low_limit_id`**：不小于拍合影时的“下一个待发 ID”，说明它是拍完合影之后才开始写的事务，一定不可见；
4. 此时 `m_up_limit_id <= id < m_low_limit_id`，说明它落在“快照时可能活跃、也可能刚提交”的区间里：
   - 在有序的 `m_ids` 中用 `binary_search` 找得到 → 拍合影时仍活跃 → **不可见**（即使它现在已经提交，快照仍按当时的状态算）；
   - 找不到 → 它已经提交、且不属于当时活跃集合 → **可见**；
   - 若 `m_ids` 为空 → 直接可见。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":53,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":22,"rankSpacing":34,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    A["取记录 DB_TRX_ID = id"]:::action --> B{"id &lt; m_up_limit_id ?"}:::decision
    B -->|"是：早于低水位"| V["可见"]:::startEnd
    B -->|"否"| C{"id == m_creator_trx_id ?"}:::decision
    C -->|"是：自己改的"| V
    C -->|"否"| D{"id &gt;= m_low_limit_id ?"}:::decision
    D -->|"是：快照后开始的事务"| N["不可见"]:::danger
    D -->|"否：落在 [up, low) 区间"| E{"m_ids 为空？"}:::decision
    E -->|"是"| V
    E -->|"否"| F{"binary_search 能在 m_ids 中找到 id？"}:::decision
    F -->|"能：快照时仍活跃"| N
    F -->|"不能：已提交"| V
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef decision fill:#fff8e1,stroke:#ef6c00,color:#e65100,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
```

举一组例子（沿用第 0 章的 `m_ids={101}`、`m_up_limit_id=101`、`m_low_limit_id=102`、`m_creator_trx_id=0`）：

| 记录的 `DB_TRX_ID` | 落入哪个分支 | 判定 |
| --- | --- | --- |
| `100` | `100 < 101` | 可见（快照前已提交） |
| `101` | 不小于低水位；不等于 creator；小于高水位；在 `m_ids` 中 | 不可见（快照时 T2 仍活跃，哪怕后来提交） |
| `102` | `102 >= 102` | 不可见（快照后开始的事务） |
| `103` | `103 >= 102` | 不可见（快照后开始的事务） |
| 若创建者自己 `trx->id=105` 且已记录到 `m_creator_trx_id` | 命中 creator 分支 | 可见（自己的修改） |

还要区分 `changes_visible()` 与 `sees_all_trxs_with_id_smaller_or_equal_to()`：

- `changes_visible(id)` 是**逐条记录**的精确判断，含 creator 特判和 `m_ids` 查找；
- `sees_all_trxs_with_id_smaller_or_equal_to(max_trx_id)` 是给**二级索引页**用的保守判断，当前实现直接返回 `max_trx_id < m_up_limit_id`（[read0types.h:177-180](storage/innobase/include/read0types.h#L177-L180)、[read0read_view_interface.h:42-48](storage/innobase/include/read0read_view_interface.h#L42-L48)）。它只会把本来可见的页判成“需要回表”，不会把不可见的页误判成可见。

注意 `m_low_limit_no` **不在这里**出现：它不参与行版本可见性，只用于 Purge 回收（见第 6 章）。

### 5.3 聚簇索引一致性读

> **一句话理解**：聚簇索引的普通 `SELECT` 先用 `DB_TRX_ID` 问 ReadView；可见就用当前记录，不可见就调用 `row_vers_build_for_consistent_read()` 循环回溯，直到找到一个可见的旧版本，或者翻到 `prev_version == nullptr`（这行是快照之后才插入的，跳过）。

**入口在 `row_search_mvcc()` 的一致性读分支**（[row0sel.cc:5328-5398](storage/innobase/row/row0sel.cc#L5328-L5398)）：

```cpp
// [row0sel.cc:5332-5363] 节选（有省略）：聚簇索引一致读的入口
if (trx->isolation_level == TRX_ISO_READ_UNCOMMITTED) {
  /* Do nothing: let a non-locking SELECT read the latest version */
} else if (index == clust_index) {
  if (srv_force_recovery < 5 &&
      !lock_clust_rec_cons_read_sees(rec, index, offsets,
                                     trx_get_read_view(trx))) {
    rec_t *old_vers;
    err = row_sel_build_prev_vers_for_mysql(
        trx->read_view, clust_index, prebuilt, rec, &offsets, &heap,
        &old_vers, need_vrow ? &vrow : nullptr, &mtr,
        prebuilt->get_lob_undo());
    if (err != DB_SUCCESS) {
      goto lock_wait_or_error;
    }
    if (old_vers == nullptr) {
      /* The row did not exist yet in the read view */
      goto next_rec;
    }
    rec = old_vers;
    prev_rec = rec;
  }
}
```

这里做了三件事：

1. **RU 直接读最新记录**：`READ UNCOMMITTED` 不查可见性，也不回溯 Undo（[row0sel.cc:5332-5334](storage/innobase/row/row0sel.cc#L5332-L5334)）；
2. **`lock_clust_rec_cons_read_sees()` 用 `DB_TRX_ID` 问 ReadView**（[lock0lock.cc:234-261](storage/innobase/lock/lock0lock.cc#L234-L261)）：

```cpp
// [lock0lock.cc:241-260] 节选（有省略）：聚簇记录的可见性快速检查
if (srv_read_only_mode || index->table->is_temporary()) {
  ut_ad(view == nullptr || index->table->is_temporary());
  return (true);
}

// ...
const trx_id_t trx_id = row_get_rec_trx_id(rec, index, offsets);
if (view->changes_visible(trx_id)) {
  return true;
}

// ...
trx_sys_check_id_sanity(trx_id, index->table->name);
return false;
```

临时表不跨连接共享，因此直接视为可见（返回 `true`）；普通表则读出记录上的 `DB_TRX_ID` 调 `changes_visible()`。

3. **不可见时构建历史版本**：`row_sel_build_prev_vers_for_mysql()` 只是 `row_vers_build_for_consistent_read()` 的薄包装，负责准备/清空 `prebuilt->old_vers_heap`（[row0sel.cc:3085-3105](storage/innobase/row/row0sel.cc#L3085-L3105)）。核心循环在 [row0vers.cc:1228-1321](storage/innobase/row/row0vers.cc#L1228-L1321)：

```cpp
// [row0vers.cc:1272-1315] 节选（有省略）：版本链回溯主循环
bool purge_sees =
    trx_undo_prev_version_build(rec, mtr, version, index, *offsets, heap,
                                &prev_version, nullptr, vrow, 0, lob_undo);

err = (purge_sees) ? DB_SUCCESS : DB_MISSING_HISTORY;

if (prev_heap != nullptr) {
  mem_heap_free(prev_heap);
}

if (prev_version == nullptr) {
  /* It was a freshly inserted version */
  *old_vers = nullptr;
  ut_ad(!vrow || !(*vrow));
  break;
}

*offsets = rec_get_offsets(prev_version, index, *offsets, ULINT_UNDEFINED,
                           UT_LOCATION_HERE, offset_heap);

trx_id = row_get_rec_trx_id(prev_version, index, *offsets);
trx_sys_check_id_sanity(trx_id, index->table->name);
if (view->changes_visible(trx_id)) {
  /* The view already sees this version: we can copy
  it to in_heap and return */
  buf = static_cast<byte *>(mem_heap_alloc(in_heap, rec_offs_size(*offsets)));
  *old_vers = rec_copy(buf, prev_version, *offsets);
  rec_offs_make_valid(*old_vers, index, *offsets);
  if (vrow && *vrow) {
    *vrow = dtuple_copy(*vrow, in_heap);
    dtuple_dup_v_fld(*vrow, in_heap);
  }
  break;
}

version = prev_version;
```

循环里的关键点：

| 步骤 | 代码行为 | 含义 |
| --- | --- | --- |
| 调用单步回溯 | `trx_undo_prev_version_build(rec, mtr, version, ...)` | 用 `version` 记录（起始是当前不可见记录，之后是不可见的旧版本）的 `DB_ROLL_PTR` 生成 `prev_version` |
| `prev_version == nullptr` | `*old_vers = nullptr; break;` | 说明当前 `version` 是最早的插入版本，没有更老版本；对这张 ReadView 来说该行不存在，`row_search_mvcc()` 会 `goto next_rec` 跳过 |
| 旧版本仍不可见 | `changes_visible(prev_trx_id)` 为假 → `version = prev_version` | 继续下一轮回溯 |
| 旧版本可见 | 拷贝到 `in_heap`，`*old_vers` 返回 | 上层用这份记录构造 MySQL 行格式返回 |
| `purge_sees == false` | `err = DB_MISSING_HISTORY` | Purge 视图认为该 `trx_id` 早已提交，对应的 Undo 可能已被清理；正常一致性读不应出现，出现则作为历史缺失错误处理 |

`row_vers_build_for_consistent_read()` 结束后，`row_search_mvcc()` 拿到（可能是旧版本的）`rec` 后还会处理**删除标记**：如果最终版本的 `rec_get_deleted_flag(rec)` 为真，就跳过该记录（[row0sel.cc:5410-5443](storage/innobase/row/row0sel.cc#L5410-L5443)）。所以：
- 当前记录被某事务删除标记，但该事务对快照不可见 → 回溯出的旧版本会通过 `info_bits` 恢复成**未删除**状态，最终被返回；
- 最终可见版本本身是 delete-mark → 这行在快照看来已删除，跳过。

### 5.4 单步回溯：trx_undo_prev_version_build

> **一句话理解**：单步回溯就是“拿当前版本的 `roll_ptr` 找到一条 Update Undo Record，把里面的旧系统列和旧字段值盖回当前记录，得到上一版”。如果当前版本的 `roll_ptr` 是 insert 类型，说明已经到链头，上一版不存在。

`trx_undo_prev_version_build()` 的完整实现见 [trx0rec.cc:2450-2660](storage/innobase/trx/trx0rec.cc#L2450-L2660)，关键步骤如下：

| 步骤 | 做法 | 源码 |
| --- | --- | --- |
| ① 取 `roll_ptr`，判链尾 | `row_get_rec_roll_ptr(rec, ...)`；`trx_undo_roll_ptr_is_insert()` 为真则 `*old_vers = nullptr` 并返回 | [trx0rec.cc:2479-2486](storage/innobase/trx/trx0rec.cc#L2479-L2486) |
| ② 取 Undo Record | `trx_undo_get_undo_rec(roll_ptr, rec_trx_id, ...)`：持 `purge_sys->latch` 检查 `purge_sys->view->changes_visible(rec_trx_id)`，若 purge 已越过则视为 history missing；否则调用 `trx_undo_get_undo_rec_low()` 解码并拷贝 Undo Record | [trx0rec.cc:2426-2442](storage/innobase/trx/trx0rec.cc#L2426-L2442)、[trx0rec.cc:2380-2411](storage/innobase/trx/trx0rec.cc#L2380-L2411)、[trx0rec.cc:2496-2506](storage/innobase/trx/trx0rec.cc#L2496-L2506) |
| ③ 解析公共头 | `trx_undo_rec_get_pars()` 取 `type/cmpl_info/undo_no/table_id`；若 `table_id != index->table->id`（旧表已重建、旧 Undo 尚未被 purge），直接返回无旧版本；`trx_undo_update_rec_get_sys_cols()` 取旧 `trx_id`、旧 `roll_ptr`、旧 `info_bits` | [trx0rec.cc:2508-2519](storage/innobase/trx/trx0rec.cc#L2508-L2519) |
| ④ 解析 update vector | `trx_undo_rec_skip_row_ref()` 跳过键字段；`trx_undo_update_rec_get_update()` 把旧字段值解析成 `upd_t`，并把旧 `trx_id` / 旧 `roll_ptr` 作为额外字段塞进去 | [trx0rec.cc:2543-2548](storage/innobase/trx/trx0rec.cc#L2543-L2548)、[trx0rec.cc:1754-1778](storage/innobase/trx/trx0rec.cc#L1754-L1778) |
| ⑤ 构造 `old_vers` | 若字段长度/外部存储发生变化，转成 index entry、替换旧值后重建记录；否则 `rec_copy()` 复制当前版本，再 `row_upd_rec_in_place()` 原地覆盖旧值 | [trx0rec.cc:2550-2609](storage/innobase/trx/trx0rec.cc#L2550-L2609) |

第 ⑤ 步的“原地覆盖”分支最常见，也就几行（[trx0rec.cc:2603-2609](storage/innobase/trx/trx0rec.cc#L2603-L2609)）：

```cpp
// [trx0rec.cc:2603-2609] 逐字：复制当前记录并用旧值覆盖
} else {
  buf = static_cast<byte *>(mem_heap_alloc(heap, rec_offs_size(offsets)));

  *old_vers = rec_copy(buf, rec, offsets);
  rec_offs_make_valid(*old_vers, index, offsets);
  row_upd_rec_in_place(*old_vers, index, offsets, update, nullptr);
}
```

`row_upd_rec_in_place()` 从 `update->info_bits` 恢复 `info_bits`，并依次把 `upd_field` 的 `new_val`（在 Undo 语境里其实是“旧值”）写回记录（[row0upd.cc:469-535](storage/innobase/row/row0upd.cc#L469-L535)）。因为旧 `DB_TRX_ID` 和旧 `DB_ROLL_PTR` 也在 `update` 里（见 [3.2](#32-undo-record-里保存的历史版本)），覆盖完成后：

- `*old_vers` 的 `DB_TRX_ID` 变成了“上一版写入者”的 ID，可以继续做 `changes_visible()`；
- `*old_vers` 的 `DB_ROLL_PTR` 变成了“上一版自己的 roll_ptr”，可以继续往更老回溯。

这就是外层 `for (;;)` 能一直往前翻的原因。

> 注：BLOB 外部存储字段可能还会携带 LOB Undo 信息（`lob_undo` 参数），这里不展开，原理仍是把旧值/旧引用恢复到历史版本记录中。

### 5.5 二级索引一致性读

> **一句话理解**：二级索引没有行级事务 ID，只能先看**页头 `PAGE_MAX_TRX_ID`** 是否整页可见；不够就按主键**回表**，用聚簇记录的版本链拼出旧版本，再检查这个旧版本是否还对应原来那条二级索引项。

入口在 `row_search_mvcc()` 的非聚簇索引分支（[row0sel.cc:5369-5397](storage/innobase/row/row0sel.cc#L5369-L5397)）：

```cpp
// [row0sel.cc:5369-5397] 节选（有省略）：二级索引一致读
} else {
  /* We are looking into a non-clustered index, ... */
  ut_ad(!index->is_clustered());

  if (!srv_read_only_mode &&
      !lock_sec_rec_cons_read_sees(rec, index, trx->read_view)) {
    /* 先做索引条件下推（ICP）判断；不匹配直接跳过，避免无谓回表 */
    switch (row_search_idx_cond_check(buf, prebuilt, rec, offsets)) {
      case ICP_NO_MATCH:
        goto next_rec;
      case ICP_OUT_OF_RANGE:
        err = DB_RECORD_NOT_FOUND;
        goto idx_cond_failed;
      case ICP_MATCH:
        goto requires_clust_rec;
    }
    ut_error;
  }
}
```

如果 `lock_sec_rec_cons_read_sees()` 返回 `true`，说明整页都对当前 ReadView 可见：只要当前二级索引项不是 delete-mark，就可以直接用二级索引项（覆盖索引扫描无需回表）。否则，`goto requires_clust_rec` 进入回表分支（[row0sel.cc:5461-5482](storage/innobase/row/row0sel.cc#L5461-L5482)）：

```cpp
// [row0sel.cc:5461-5482] 节选：需要回表取聚簇版本
if (index != clust_index && prebuilt->need_to_access_clustered) {
requires_clust_rec:
  // ...
  err = row_sel_get_clust_rec_for_mysql(
      prebuilt, index, rec, thr, &clust_rec, &offsets, &heap,
      need_vrow ? &vrow : nullptr, &mtr, prebuilt->get_lob_undo());
  // ...
}
```

> 源码里的标签 `requires_clust_rec` 位于这个 `if` 内部，因此即使 `need_to_access_clustered == false`（覆盖索引），从上面的 `goto requires_clust_rec` 跳进来也一样会走回表逻辑；拿到聚簇旧版本后，结果记录切换为 `clust_rec`（[row0sel.cc:5528](storage/innobase/row/row0sel.cc#L5528)）。可以理解为：**覆盖索引只有在“整页已确认可见”时才能省掉回表**。

`Row_sel_get_clust_rec_for_mysql::operator()` 的核心逻辑（[row0sel.cc:3147-3405](storage/innobase/row/row0sel.cc#L3147-L3405)）：

1. `row_build_row_ref_in_tuple()` 用二级索引项里的主键（或 `DB_ROW_ID`）构造聚簇索引查找键，打开聚簇游标找到 `clust_rec`（[row0sel.cc:3163-3171](storage/innobase/row/row0sel.cc#L3163-L3171)）；
2. 如果是锁定读（`select_lock_type != LOCK_NONE`），直接在聚簇记录上加锁（[row0sel.cc:3286-3303](storage/innobase/row/row0sel.cc#L3286-L3303)）；
3. 否则是**非锁定一致读**：[row0sel.cc:3304-3356](storage/innobase/row/row0sel.cc#L3304-L3356)：

```cpp
// [row0sel.cc:3310-3355] 节选（有省略）：回表后的聚簇记录也要做可见性回溯
/* If the isolation level allows reading of uncommitted data,
then we never look for an earlier version */
if (trx->isolation_level > TRX_ISO_READ_UNCOMMITTED &&
    !lock_clust_rec_cons_read_sees(clust_rec, clust_index, *offsets,
                                   trx_get_read_view(trx))) {
  if (clust_rec != cached_clust_rec) {
    err = row_sel_build_prev_vers_for_mysql(
        trx->read_view, clust_index, prebuilt, clust_rec, offsets,
        offset_heap, &old_vers, vrow, mtr, lob_undo);
    // ...
    cached_clust_rec = clust_rec;
    cached_old_vers = old_vers;
  } else {
    old_vers = cached_old_vers;
    // ...
  }

  if (old_vers == nullptr) {
    goto err_exit;
  }

  clust_rec = old_vers;
}
```

4. 拿到聚簇版本（可能是当前记录，也可能是回溯出来的 `old_vers`）后，如果发生过回溯、或者二级索引项带 delete-mark、或者隔离级别很低等，还要核对“这条二级索引项是否确实对应这个聚簇版本”（[row0sel.cc:3358-3386](storage/innobase/row/row0sel.cc#L3358-L3386)）：

```cpp
// [row0sel.cc:3373-3386] 节选：校验二级索引项与聚簇版本是否匹配
if (clust_rec &&
    (old_vers || trx->isolation_level <= TRX_ISO_READ_UNCOMMITTED ||
     dict_index_is_spatial(sec_index) ||
     rec_get_deleted_flag(rec, dict_table_is_comp(sec_index->table)))) {
  bool rec_equal;

  err = row_sel_sec_rec_is_for_clust_rec(rec, sec_index, clust_rec,
                                         clust_index, thr, rec_equal);
  if (err != DB_SUCCESS) {
    goto err_exit;
  } else if (!rec_equal) {
    clust_rec = nullptr;
  }
}
```

`row_sel_sec_rec_is_for_clust_rec()` 会用**字符集排序规则**比较二级索引项和聚簇版本上的索引列（不是简单二进制比较）；如果聚簇版本本身是 delete-mark，直接判不相等（[row0sel.cc:162-208](storage/innobase/row/row0sel.cc#L162-L208)）。如果二级索引项是过期的（例如旧版本的索引列值已经变了，或这一版在快照中不存在），`clust_rec` 被置空，上层 `goto next_rec` 跳过它。

用一个具体例子理解“为什么必须核对”：

- 表 `t(a INT PRIMARY KEY, b INT)`，二级索引 `idx_b(b)`，初始 `(1, 2)`；
- 事务 T1 把 `b` 从 2 改成 5：聚簇记录变成 `(1, 5)`，二级索引留下旧项 `b=2`（delete-mark）并新增 `b=5`；
- 读事务 R 的快照在 T1 之前：
  - 扫描 `idx_b` 遇到 `b=2`：页头 `PAGE_MAX_TRX_ID` 不小于 `m_up_limit_id`，需要回表；
  - 回表拿到聚簇记录（T1 的新版本 `(1,5)`），不可见，回溯 Undo 得到旧版本 `(1,2)`；
  - 比较二级索引项 `b=2` 与聚簇旧版本 `b=2`，相等 → 返回 `(1,2)`；
  - 继续扫描遇到新项 `b=5`：回表得到聚簇旧版本 `(1,2)`，与二级索引项 `b=5` 不匹配 → 跳过。
- 读事务 R2 的快照在 T1 之后：
  - 扫描 `b=2`：该项是 delete-mark，且聚簇记录显示已删除/不匹配，跳过（`row_search_mvcc()` 中 delete-mark 的二级项会被跳过，[row0sel.cc:5415-5442](storage/innobase/row/row0sel.cc#L5415-L5442)）；
  - 扫描 `b=5`：页可能仍不满足整页可见，但回表后聚簇记录 `(1,5)` 可见且与 `b=5` 匹配 → 返回 `(1,5)`。

这也解释了为什么**不能给每个二级索引项都直接存一份事务 ID 就完事**：更新索引列时，旧二级索引项要留给旧快照读，新二级索引项要留给新快照读；二级索引页的 `PAGE_MAX_TRX_ID` 只是“整页是否干净”的粗粒度标记，精确的版本信息统一放在聚簇记录的 Undo 链上。

### 5.6 当前读、半一致读与幻读边界

> **一句话理解**：当前读（`FOR UPDATE/FOR SHARE`、`UPDATE`、`DELETE`、`INSERT`）不查 ReadView，直接读最新已提交版本并加锁；RC 下的半一致读只是“UPDATE 碰到锁时先读最新已提交版本判断 WHERE，不匹配就跳过不等锁”，并不是给普通 SELECT 用的快照读。

**读类型对照**：

| 语句 | `select_lock_type` | 使用 ReadView？ | 读哪个版本 | 用户记录锁 |
| --- | --- | --- | --- | --- |
| 普通 `SELECT` | `LOCK_NONE` | 是 | 快照可见版本（可能回溯 Undo） | 不加行锁（只短暂持页 latch） |
| `SELECT ... FOR UPDATE` | 锁定读（排他） | 否 | 最新已提交版本 | X 记录锁 / next-key lock |
| `SELECT ... FOR SHARE` / `LOCK IN SHARE MODE` | 锁定读（共享） | 否 | 最新已提交版本 | S 记录锁 / next-key lock |
| `UPDATE` / `DELETE` | 锁定读 / 当前读 | 否 | 最新已提交版本（RC 下可能走半一致读） | X 锁；RR 下范围条件用 next-key lock |
| `INSERT` | 当前写 | 否 | 唯一性检查与插入目标 | 唯一性冲突检查锁 / 插入意向锁等 |

源码依据：`row_search_mvcc()` 只在 `select_lock_type == LOCK_NONE` 时分配 ReadView 并走一致性读分支（[row0sel.cc:4839-4848](storage/innobase/row/row0sel.cc#L4839-L4848)、[row0sel.cc:5328-5398](storage/innobase/row/row0sel.cc#L5328-L5398)）；非 `LOCK_NONE` 时先拿表级意向锁（[row0sel.cc:4849-4860](storage/innobase/row/row0sel.cc#L4849-L4860)），随后在定位记录时调用 `sel_set_rec_lock()`（[row0sel.cc:5235-5260](storage/innobase/row/row0sel.cc#L5235-L5260)）。锁定读的 next-key/gap/record 锁细节见[《庖丁解 InnoDB 之 Lock（源码整理版）》](/posts/mysql/innodb-lock/)。

**RC/RU 下的半一致读（semi-consistent read）**：

`trx_t` 上的三个小工具把隔离级别相关判断封装了起来（[trx0trx.h:1112-1138](storage/innobase/include/trx0trx.h#L1112-L1138)）：

```cpp
// [trx0trx.h:1120-1138] 节选（有省略）：低隔离级别跳过 gap lock，并允许半一致读
bool skip_gap_locks() const {
  switch (isolation_level) {
    case READ_UNCOMMITTED:
    case READ_COMMITTED:
      return (true);
    case REPEATABLE_READ:
    case SERIALIZABLE:
      return (false);
  }
  // ...
}

bool allow_semi_consistent() const { return (skip_gap_locks()); }

bool releases_non_matching_rows() const { return skip_gap_locks(); }
```

`row_search_mvcc()` 在尝试加记录锁时，如果满足“正在尝试半一致读 + 非唯一查询 + 聚簇索引 + 非高优先级事务”，就用 `SELECT_SKIP_LOCKED` 模式去试锁（[row0sel.cc:5252-5260](storage/innobase/row/row0sel.cc#L5252-L5260)）：

```cpp
// [row0sel.cc:5254-5260] 逐字
const bool use_semi_consistent =
    prebuilt->row_read_type == ROW_READ_TRY_SEMI_CONSISTENT &&
    !unique_search && index == clust_index && !trx_is_high_priority(trx);
err = sel_set_rec_lock(
    pcur, rec, index, offsets,
    use_semi_consistent ? SELECT_SKIP_LOCKED : prebuilt->select_mode,
    prebuilt->select_lock_type, lock_type, thr, &mtr);
```

如果试锁结果是 `DB_SKIP_LOCKED`（说明记录被别的未提交事务锁住了），并且不是用户显式要求 `SKIP LOCKED`，就走半一致读分支（[row0sel.cc:5278-5304](storage/innobase/row/row0sel.cc#L5278-L5304)）：

```cpp
// [row0sel.cc:5278-5304] 节选（有省略）：先读最新已提交版本，交给 Server 判断 WHERE
case DB_SKIP_LOCKED:
  if (prebuilt->select_mode == SELECT_SKIP_LOCKED) {
    goto next_rec;
  }
  // ...
  ut_a(use_semi_consistent);
  ut_a(trx->allow_semi_consistent());
  row_sel_build_committed_vers_for_mysql(
      clust_index, prebuilt, rec, &offsets, &heap, &old_vers,
      need_vrow ? &vrow : nullptr, &mtr);
  err = DB_SUCCESS;
  if (old_vers == nullptr) {
    /* The row was not yet committed */
    goto next_rec;
  }
  did_semi_consistent_read = true;
  rec = old_vers;
  prev_rec = rec;
  break;
```

`row_sel_build_committed_vers_for_mysql()` 最终调用 `row_vers_build_for_semi_consistent_read()`（[row0vers.cc:1338-1447](storage/innobase/row/row0vers.cc#L1338-L1447)）：它沿着版本链回溯，直到找到第一个“**对应事务已经不活跃**（已提交或已回滚清理完）”的版本，也就是“最新已提交版本”。随后：

- Server 层用这个已提交版本判断 `WHERE` 条件是否匹配；
- **不匹配**：当前 `UPDATE` 不需要更新这行，直接跳过，不用等待那把锁，也不锁住它（`releases_non_matching_rows()` 为真，低隔离级别）；
- **匹配**：下一轮仍要回来对最新版本加锁并更新（如果锁还没释放，就继续等）。

半一致读只影响 **UPDATE/DELETE 这类当前读**，不会影响普通 `SELECT` 的快照读；它也不是“读未提交”：读到的仍然是“最新已提交版本”。

**`SERIALIZABLE`**：在显式事务中，普通 `SELECT` 会被转成 `LOCK_S`（[ha_innodb.cc:19145-19149](storage/innobase/handler/ha_innodb.cc#L19145-L19149)），从而不再走 MVCC 快照读，而是像 `LOCK IN SHARE MODE` 一样读最新版本并加共享 next-key 锁。换句话说，隔离级别越高，越少依赖快照、越多依赖锁。

**RR 下的幻读边界**：普通 `SELECT` 只读快照、不加 next-key lock；当前读读最新版本并加锁。两者混在一个 RR 事务里时，就可能出现“快照读没看到某行，当前读却看到了”的现象。详细示例见 [8.2](#82-rr-能完全防幻读吗)。

### 5.7 完整时序图

下面用一张时序图把聚簇索引一致性读的完整调用链串起来（普通 `SELECT`、当前版本不可见的情况）：

```mermaid
%%{init: {"theme":"base","themeVariables":{"actorBkg":"#e3f2fd","actorBorder":"#1565c0","actorTextColor":"#0d47a1","signalColor":"#455a64","signalTextColor":"#37474f","labelBoxBkgColor":"#fff8e1","labelBoxBorderColor":"#ef6c00","labelTextColor":"#5d4037","noteBkgColor":"#fff3e0","noteBorderColor":"#fb8c00","noteTextColor":"#5d4037","activationBkgColor":"#bbdefb","activationBorderColor":"#1565c0"},"sequence":{"mirrorActors":false,"actorMargin":28,"messageMargin":26,"boxMargin":8,"noteMargin":8,"wrap":true}}}%%
sequenceDiagram
    autonumber
    participant RS as row_search_mvcc
    participant LK as lock_clust_rec_cons_read_sees
    participant VB as row_vers_build_for_consistent_read
    participant PU as trx_undo_prev_version_build
    participant UD as Undo 版本链

    Note over RS: 语句开始且 select_lock_type = LOCK_NONE
    RS->>RS: trx_assign_read_view() / view_open()
    Note over RS,UD: 定位到聚簇索引当前记录 rec
    RS->>LK: 用 rec 的 DB_TRX_ID 问 ReadView
    alt changes_visible(trx_id) == true
        LK-->>RS: 当前版本可见，直接返回
    else 当前版本不可见
        LK-->>RS: false
        RS->>VB: row_sel_build_prev_vers_for_mysql()
        loop 直到找到可见版本或 prev_version == nullptr
            VB->>PU: 对 version 调 trx_undo_prev_version_build()
            alt roll_ptr 的 is_insert == 1
                PU-->>VB: prev_version = nullptr
                VB-->>RS: old_vers = nullptr，行对快照不存在
            else 读取 Update Undo Record
                PU->>UD: 解码 roll_ptr，复制 Undo Record
                UD-->>PU: 旧 trx_id / 旧 roll_ptr / 旧 info_bits / 旧字段值
                PU->>PU: row_upd_rec_in_place() 构造 prev_version
                PU-->>VB: prev_version（带旧 DB_TRX_ID）
                VB->>VB: changes_visible(prev_trx_id) ?
                alt 旧版本可见
                    VB-->>RS: 拷贝到 old_vers 并返回
                else 旧版本仍不可见
                    VB->>VB: version = prev_version，继续回溯
                end
            end
        end
    end
    Note over RS: 最终 rec 若带 delete-mark 则跳过；否则转换后返回
```

当前读（`select_lock_type != LOCK_NONE`）不会进入上面这条时序：它在语句开始时不分配新的 ReadView，直接定位最新记录并走 `sel_set_rec_lock()` 加锁（RC 下可能按 5.6 节走半一致读）。

---

## 6. 如何安全地回收旧版本

> **一句话理解**：旧版本能不能删，不取决于“它有多老”，而取决于“**还有没有哪个打开的 ReadView 可能要看它**”。Purge 克隆最老的 ReadView 得到自己的 purge 视图，再把水位压到 `m_lowest_needed_trx_no`；在这个水位之前的旧版本才能清理，水位之后的只能继续等。

### 6.1 为什么不能随便删

第 0 章已经看到：R1 的 V1 在 T2、T3 先后提交后，仍然可能一路回溯到 T1 插入的 `1000`。如果 Purge 觉得“T2 已经提交了，把 `U2` 删了吧”，R1 再查就会找不到旧版本（`DB_MISSING_HISTORY`），快照一致性被破坏。

源码在 `read0read.cc` 的 **FACT C** 里给出了正确性论证（[read0read.cc:137-170](storage/innobase/read/read0read.cc#L137-L170)）：

> 1: Currently active read views in trx_sys_t::view_list are ordered by ReadView::low_limit_no in descending order, that is, newest read view first.
>
> 2: Purge clones the oldest read view and uses that to determine whether there are any active transactions that can see the to be purged records.
>
> Therefore any joining or active transaction will not have a view older than the purge view...
>
> When purge needs to remove a delete-marked row from a secondary index, it will first check that the DB_TRX_ID value of the corresponding record in the clustered index is older than the purge view. It will also check if there is a newer version of the row (clustered index record) that is not delete-marked in the secondary index...

在代码层面，读路径获取 Undo Record 前也会做一次“防删校验”（[trx0rec.cc:2426-2442](storage/innobase/trx/trx0rec.cc#L2426-L2442)）：

```cpp
// [trx0rec.cc:2431-2441] 逐字：拿 Undo 前先看 purge 视图是否已越过该事务
trx_sys_check_id_sanity(trx_id, name);
rw_lock_s_lock(&purge_sys->latch, UT_LOCATION_HERE);

const bool missing_history = purge_sys->view->changes_visible(trx_id);
if (!missing_history) {
  *undo_rec = trx_undo_get_undo_rec_low(roll_ptr, heap, is_temp);
}

rw_lock_s_unlock(&purge_sys->latch);

return (missing_history);
```

这个检查的直觉是：**如果连 purge 视图都已经能看见 `rec_trx_id` 这个事务了，说明 Purge 早就越过了它，它的 Undo 可能已经被清理；如果 purge 视图还看不见它，Purge 一定还没清到它，Undo 一定还在**。`rw_lock_s_lock(&purge_sys->latch)` 与 Purge 更新 `purge_sys->view` 时的 X 锁互斥，保证这个判断与视图切换之间没有竞态。

另外，视图链表的排序由 `MVCC::validate()` 在调试模式下检查（[read0read.cc:186-206](storage/innobase/read/read0read.cc#L186-L206)），保证 `m_views` 从头到尾按 `m_low_limit_no` 从新到旧排列：

```cpp
// [read0read.cc:189-196] 节选：调试期校验 active view 按 low_limit_no 递减
void operator()(const ReadView *view) {
  ut_a(m_prev_view == nullptr || view->is_closed() || view->le(m_prev_view));

  m_prev_view = view;
}
```

### 6.2 Purge 视图：clone_oldest_view

> **一句话理解**：Purge 不直接拿某个活跃事务的 ReadView 来用，而是按 `m_views` 顺序找到**最老的打开视图**，复制出一个**关闭状态的副本**放进 `purge_sys->view`。如果连一个打开的视图都没有，就造一个人工视图；同时它只允许自己的视图水位单调前进。

Purge 每个批次开始前会调用 `trx_purge_update_oldest_needed()`（[trx0purge.cc:261-293](storage/innobase/trx/trx0purge.cc#L261-L293)，调用点见 [trx0purge.cc:1921](storage/innobase/trx/trx0purge.cc#L1921) 和初始化时的 [trx0purge.cc:323](storage/innobase/trx/trx0purge.cc#L323)）：

```cpp
// [trx0purge.cc:261-290] 节选（有省略）：克隆最老视图，并算出最低需要保留的 trx_no
static void trx_purge_update_oldest_needed() {
  rw_lock_x_lock(&purge_sys->latch, UT_LOCATION_HERE);

  trx_sys->mvcc->clone_oldest_view(purge_sys->view);
  ut_a(purge_sys->view != nullptr);
  // ...
  const auto needed_by_purge_view = purge_sys->view->get_lowest_needed_trx_no();
  // ...
  const auto needed_by_persistor =
      clone_sys->get_gtid_persistor().get_oldest_trx_no();
  purge_sys->m_lowest_needed_trx_no =
      std::min(needed_by_purge_view, needed_by_persistor);

  rw_lock_x_unlock(&purge_sys->latch);
}
```

`MVCC::clone_oldest_view()` 的实现在 [read0read.cc:710-752](storage/innobase/read/read0read.cc#L710-L752)：

```cpp
// [read0read.cc:718-751] 节选（有省略）：从 m_views 尾部找最老的 open 视图并克隆
ReadView *oldest_view;
for (oldest_view = UT_LIST_GET_LAST(m_views); oldest_view != nullptr;
     oldest_view = UT_LIST_GET_PREV(m_view_list, oldest_view)) {
  if (!oldest_view->is_closed()) {
    if (oldest_view->get_lowest_needed_trx_no() <=
        view->get_lowest_needed_trx_no()) {
      // 候选视图不比当前 purge 视图更新，保持当前视图，避免水位倒退
      trx_sys_mutex_exit();
      return;
    }
    break;
  }
}

if (oldest_view == nullptr) {
  view->prepare(0);
  trx_sys_mutex_exit();
} else {
  view->copy_prepare(*oldest_view);
  trx_sys_mutex_exit();
  view->copy_complete();
}
view->m_closed.store(true);
```

要点拆解：

1. **列表顺序**：`m_views` 最前面是最新（`m_low_limit_no` 最大）的视图，最后面是最老的视图；所以从 `UT_LIST_GET_LAST(m_views)` 往前找，遇到第一个未关闭的就是最老 open 视图（[read0read.h:100-117](storage/innobase/include/read0read.h#L100-L117) 注释也说明：Purge 主要使用 `low_limit_no()`，另有回滚等处使用 `changes_visible()`）。
2. **跳过 closed 视图**：RC 语句结束、RR 事务结束但对象还挂在链表里的视图都已 `m_closed=true`，它们不再代表活跃快照，不能限制 Purge。
3. **单调守护**：如果候选最老视图的 `m_low_limit_no` 不大于当前 `purge_sys->view->m_low_limit_no`，直接返回、保持旧 purge 视图。原因在 `MVCC::view_open()` 的长注释（[read0read.cc:497-555](storage/innobase/read/read0read.cc#L497-L555)）中给出：autocommit 快路径可能会短暂重新打开一个已关闭视图，若 purge 视图切到一个“不比旧视图新”的视图，可能破坏 `purge_sys->view` 与活跃视图之间的“子集”关系，导致回溯 Undo 时误删。保持单调即可规避。
4. **没有 open 视图**：调用 `view->prepare(0)` 构造人工视图（`m_creator_trx_id=0`、复制当前活跃集合/水位），随后把 `m_closed` 置为 `true`。这个副本只给 Purge 用，不参与“最老 open 视图”的竞争——`trx_purge_update_oldest_needed()` 的注释也特意说明 `purge_sys->view` 应该是一个 closed 的克隆（[trx0purge.cc:266-273](storage/innobase/trx/trx0purge.cc#L266-L273)）。
5. **有 open 视图**：`copy_prepare()` 拷贝 `m_ids`、上下水位、`m_low_limit_no`、`m_creator_trx_id`；`copy_complete()` 把 creator 放回 `m_ids` 并调整 `m_up_limit_id`、把 `m_creator_trx_id` 置 0（[read0read.cc:629-669](storage/innobase/read/read0read.cc#L629-L669)），这样克隆视图只用于 `changes_visible()` 和 `get_lowest_needed_trx_no()`，不再代表某个具体事务。

`ReadView` 的接口把这些职责抽象得很清楚（[read0read_view_interface.h:37-54](storage/innobase/include/read0read_view_interface.h#L37-L54)）：

```cpp
// [read0read_view_interface.h:37-54] 逐字
[[nodiscard]] virtual bool changes_visible(trx_id_t id) const = 0;
[[nodiscard]] virtual bool sees_all_trxs_with_id_smaller_or_equal_to(
    trx_id_t id) const = 0;
[[nodiscard]] virtual trx_id_t get_lowest_needed_trx_no() const = 0;
virtual void print(FILE *file) const = 0;
```

### 6.3 Purge 水位：m_lowest_needed_trx_no

> **一句话理解**：`purge_sys->view` 的 `m_low_limit_no` 告诉我们“任何 `trx_no` 小于它的事务，这份最老视图都不需要其 Undo 了”；再和 GTID 持久化器的需求取较小值，得到真正的安全水位 `m_lowest_needed_trx_no`。Purge 只清理 `trx_no < m_lowest_needed_trx_no` 的 Undo Log。

`purge_sys` 中与水位相关的字段（[trx0purge.h:172-180](storage/innobase/include/trx0purge.h#L172-L180)）：

```cpp
/** The purge will not remove undo logs which are >= this view (purge view) */
Read_view_interface *view;

/** This is computed as a lower-bound of minimum of:
- the smallest trx->no still needed by the oldest open read view
- the smallest trx->no still needed by GTID persistor
The purge can remove only the Undo Logs which have TRX_UNDO_TRX_NO strictly
smaller than this value. */
trx_id_t m_lowest_needed_trx_no;
```

实际停止条件与截断上限分别在两个地方：

```cpp
// [trx0purge.cc:1696-1698] 逐字：取不到比水位更老的 Undo 就停止本轮清理
if (purge_sys->iter.trx_no >= purge_sys->m_lowest_needed_trx_no) {
  return nullptr;
}
```

```cpp
// [trx0purge.cc:1096-1106] 节选：截断 History List 时也不得越过水位
const trx_id_t lowest_needed_trx_no = purge_sys->m_lowest_needed_trx_no;
/* We play safe and set the truncate limit at most to the purge view
low_limit number, though this is not necessary */

if (limit->trx_no >= lowest_needed_trx_no) {
  limit->trx_no = lowest_needed_trx_no;
  limit->undo_no = 0;
  limit->undo_rseg_space = SPACE_UNKNOWN;
}

ut_ad(limit->trx_no <= lowest_needed_trx_no);
```

于是可以画出一条水位链：

```text
最老 open ReadView 的 m_low_limit_no
        │  （clone_oldest_view）
        ▼
purge_sys->view->m_low_limit_no ─┐
                                 ├─ min(...) ──→ purge_sys->m_lowest_needed_trx_no
GTID persistor 最老未持久化 trx_no ┘
        │
        ▼
只清理 TRX_UNDO_TRX_NO < m_lowest_needed_trx_no 的 Undo Log；
History List 截断上限也封顶在 m_lowest_needed_trx_no
```

注意严格不等号：**`trx_no` 严格小于水位才能清理**，等于或大于水位的 Undo 必须保留。`ReadView::m_low_limit_no` 的注释（[read0types.h:268-271](storage/innobase/include/read0types.h#L268-L271)）和 `m_lowest_needed_trx_no` 的注释（[trx0purge.h:175-180](storage/innobase/include/trx0purge.h#L175-L180)）都明确写着 `strictly smaller (<)`。

**GTID persistor 为什么也限制水位？** 如果事务的 Undo Log Header 里还存着尚未持久化到磁盘的 GTID，即使没有 ReadView 需要它的旧版本，也不能在 GTID 落盘前把整个 Undo Log 删掉；所以 `m_lowest_needed_trx_no` 还要和 `clone_sys->get_gtid_persistor().get_oldest_trx_no()` 取 `min`（[trx0purge.cc:274-290](storage/innobase/trx/trx0purge.cc#L274-L290)）。并且 `get_oldest_trx_no()` 必须在克隆最老视图之后调用，源码注释解释了顺序反了可能误删带新 GTID 的 Undo Header 的竞态（[trx0purge.cc:275-286](storage/innobase/trx/trx0purge.cc#L275-L286)）。

`trx_purge()` 每轮的总体步骤（[trx0purge.cc:1905-1931](storage/innobase/trx/trx0purge.cc#L1905-L1931)）：

1. `srv_dml_needed_delay = trx_purge_dml_delay()`：根据 History List Length 决定是否要对 DML 限速；
2. `trx_purge_update_oldest_needed()`：克隆最老视图，重算 `m_lowest_needed_trx_no`；
3. `trx_purge_attach_undo_recs()`：按页数批量取出待清理的 Undo Record，分组后交给 purge worker 并行处理。

```mermaid
%%{init: {"theme":"base","look":"handDrawn","handDrawnSeed":59,"themeVariables":{"primaryColor":"#e3f2fd","primaryTextColor":"#0d47a1","primaryBorderColor":"#1565c0","lineColor":"#455a64","secondaryColor":"#fff8e1","tertiaryColor":"#f3e5f5","clusterBkg":"#f7f9fc","clusterBorder":"#90a4ae","edgeLabelBackground":"#ffffff"},"flowchart":{"curve":"basis","nodeSpacing":24,"rankSpacing":36,"padding":10,"htmlLabels":true}}}%%
flowchart TB
    V["所有 open ReadView<br/>m_views 按 m_low_limit_no 从新到旧"]:::key --> C["clone_oldest_view()<br/>从尾部找最老 open 视图"]:::action
    C --> G{"候选视图的 low_limit_no<br/>比当前 purge 视图更新？"}:::decision
    G -->|"否"| KEEP["保持当前 purge_sys->view"]:::muted
    G -->|"是"| COPY["copy_prepare / copy_complete<br/>生成 closed 的 purge view"]:::action
    C -->|"没有 open 视图"| ART["prepare(0)<br/>人工 purge 视图（closed）"]:::muted
    COPY --> LOW["m_lowest_needed_trx_no =<br/>min(purge view low_limit_no,<br/>GTID persistor 最老 trx_no)"]:::key
    ART --> LOW
    KEEP --> LOW
    LOW --> IT{"purge_sys->iter.trx_no<br/>&lt; m_lowest_needed_trx_no ?"}:::decision
    IT -->|"是"| FETCH["取出一条待清理 Undo Record<br/>trx_purge_fetch_next_rec()"]:::action
    FETCH --> CLEAN["清理旧版本 / delete-mark 记录<br/>row_purge_*"]:::danger
    CLEAN --> IT
    IT -->|"否：到达水位"| TRUNC["trx_purge_truncate_history()<br/>截断 History List / 回收 Undo 空间"]:::action
    TRUNC --> NEXT(["下一轮 Purge：重算最老视图与水位"]):::startEnd
    classDef startEnd fill:#e8f5e9,stroke:#2e7d32,color:#1b5e20,stroke-width:1.5px;
    classDef action fill:#e3f2fd,stroke:#1565c0,color:#0d47a1,stroke-width:1.5px;
    classDef decision fill:#fff8e1,stroke:#ef6c00,color:#e65100,stroke-width:1.5px;
    classDef key fill:#f3e5f5,stroke:#6a1b9a,color:#4a148c,stroke-width:1.5px;
    classDef danger fill:#ffebee,stroke:#c62828,color:#b71c1c,stroke-width:1.5px;
    classDef muted fill:#eceff1,stroke:#78909c,color:#37474f,stroke-width:1.5px;
```

### 6.4 Purge 具体删什么

> **一句话理解**：Purge 做两类清理——**物理记录清理**（把不再需要的 delete-mark 聚簇记录和二级索引项真正删掉）和 **Undo 清理**（从 History List 上摘掉不再需要的 update undo log、截断并回收 Undo 空间）；Insert Undo 则在事务提交时就已经清理，不归 Purge 管。

**(1) Delete-mark 记录与二级索引项**

删除操作在 InnoDB 里通常是“打删除标记 + 写 Update Undo”，真正物理删除要等 Purge。Purge worker 处理删除类 Undo Record 时：

- 对每个二级索引，先检查该二级索引项能否删除（[row0purge.cc:261-300](storage/innobase/row/row0purge.cc#L261-L300)）：

```cpp
// [row0purge.cc:261-300] 节选（有省略）：row_purge_poss_sec()
/** Determines if it is possible to remove a secondary index entry.
 Removal is possible if the secondary index entry does not refer to any
 not delete marked version of a clustered index record where DB_TRX_ID
 is newer than the purge view. */
bool row_purge_poss_sec(purge_node_t *node, dict_index_t *index,
                        const dtuple_t *entry) {
  // ...
  can_delete =
      !row_purge_reposition_pcur(BTR_SEARCH_LEAF, node, &mtr) ||
      !row_vers_old_has_index_entry(true, node->pcur.get_rec(), &mtr, index,
                                    entry, node->roll_ptr, node->trx_id);
  // ...
  return (can_delete);
}
```

  这里的 `row_vers_old_has_index_entry()`（[row0vers.cc:975](storage/innobase/row/row0vers.cc#L975)）会沿着聚簇记录的版本链往回看：**如果还存在某个 `DB_TRX_ID` 不比 purge 视图老的、未 delete-mark 的版本，它也需要这条二级索引项，那么现在就不能删**。

- 所有二级索引项处理完，最后尝试物理删除聚簇记录（`row_purge_del_mark()` → `row_purge_remove_clust_if_poss()`，[row0purge.cc:241-259](storage/innobase/row/row0purge.cc#L241-L259)）。低层函数 `row_purge_remove_clust_if_poss_low()` 会先检查：
  - 记录上的 `DB_ROLL_PTR` 是否仍等于 Undo 里保存的 `node->roll_ptr`（期间有没有别的事务又改过这行）；
  - 记录是否仍处于 delete-mark 状态（[row0purge.cc:184-190](storage/innobase/row/row0purge.cc#L184-L190)）；
  - 条件都满足才调用 `btr_cur_optimistic_delete()` / `btr_cur_pessimistic_delete()` 物理删除。

**(2) Undo Log 与 History List**

- 事务提交时，Insert Undo Log 已经被 `trx_undo_insert_cleanup()` 清理（[trx0trx.cc:2064-2070](storage/innobase/trx/trx0trx.cc#L2064-L2070)），不需要等 Purge；
- Update Undo Log 挂在 History List 上，Purge 按 `TRX_UNDO_TRX_NO` 顺序处理完其中可清理的 Undo Record 后，调用 `trx_purge_truncate_history()` 截断 History List、释放 Undo 页与 Undo Segment（[trx0purge.cc:1092-1106](storage/innobase/trx/trx0purge.cc#L1092-L1106)）；
- 之后按 `innodb_purge_rseg_truncate_frequency`、`innodb_max_undo_log_size` 等参数对 Undo 表空间做截断，具体机制见 [Undo 篇第 9 章](/posts/mysql/innodb-undo-log/)。这里只需记住：**MVCC 的旧版本存在于 Undo 页里，Undo 页又由 Redo 保护；Purge 清理的是“逻辑上没人再需要的版本”，不是绕过 Redo/WAL 直接改物理文件**。

### 6.5 长事务、History List Length 与 purge lag

> **一句话理解**：一个长事务只要还拿着老 ReadView，就会把 Purge 的水位钉在过去；它不写数据也可能让 Undo 越积越多、History List Length 飙升，最终拖慢甚至限制写入。

**为什么长事务是 MVCC 的“天敌”：**

- 一个 RR 只读事务在第一次普通 `SELECT` 时建 ReadView，之后即使它不再查询，只要事务不结束，`m_closed` 就还是 `false`，它的 `m_low_limit_no` 还钉在旧位置；
- `clone_oldest_view()` 找到的最老 open 视图就是它，`purge_sys->view->m_low_limit_no` 无法前进；
- `m_lowest_needed_trx_no` 被压住，Purge 只能停在水位之前，后续所有事务的 update undo 都不能被完全清理；
- `trx_sys->rseg_history_len` 持续增长（[trx0sys.h:701-703](storage/innobase/include/trx0sys.h#L701-L703)），Undo 表空间膨胀，二级索引里 delete-mark 的旧项无法物理删除；
- 如果 purge lag 过大，还会触发 DML 延迟。

**History List Length**：

- 字段本身是 `std::atomic<uint64_t> rseg_history_len`，注释为“Length of the TRX_RSEG_HISTORY list (update undo logs for committed transactions)”（[trx0sys.h:701-703](storage/innobase/include/trx0sys.h#L701-L703)）；
- 每次 update undo log 加入 History List 时 `fetch_add(n_added_logs)`，并在超过 `innodb_purge_threads * innodb_purge_batch_size` 时唤醒 purge 线程（[trx0purge.cc:431-437](storage/innobase/trx/trx0purge.cc#L431-L437)）；
- 截断 History List 时递减（[trx0purge.cc:471](storage/innobase/trx/trx0purge.cc#L471)）；
- 它是 `SHOW ENGINE INNODB STATUS` 中 `History list length` 的来源，也是诊断“是不是有长事务卡住 Purge”的第一指标。

**Purge lag 与 DML 限速**：

InnoDB 提供两个参数（定义见 [ha_innodb.cc:22421-22431](storage/innobase/handler/ha_innodb.cc#L22421-L22431)）：

| 参数 | 默认值 | 含义 |
| --- | --- | --- |
| `innodb_max_purge_lag` | `0`（不限制） | 期望的 purge 队列最大长度；History List Length 超过它时，会对 DML 施加延迟，迫使写入慢下来给 Purge 追赶时间 |
| `innodb_max_purge_lag_delay` | `0`（微秒） | DML 延迟的上限（单位微秒，最大 10,000,000） |

`trx_purge_dml_delay()` 根据当前 `rseg_history_len` 计算延迟（[trx0purge.cc:1794-1861](storage/innobase/trx/trx0purge.cc#L1794-L1861)）：

- `max_purge_lag == 0` 时不延迟；
- 当 `rseg_history_len > max_purge_lag` 时，记录一次告警（`srv_max_purge_lag_exceeded`，避免刷屏），并按 `delay = (history_len / max_purge_lag - 0.9995) * 10000` 计算微秒级延迟，再受 `max_purge_lag_delay` 封顶（[trx0purge.cc:1814-1844](storage/innobase/trx/trx0purge.cc#L1814-L1844)）；
- 计算结果写到 `srv_dml_needed_delay`，由 `trx_purge()` 每轮更新（[trx0purge.cc:1916](storage/innobase/trx/trx0purge.cc#L1916)），DML 执行路径据此休眠。

实践建议：

- 把事务尽量做短，只读 RR 事务查完尽快 `COMMIT`/`ROLLBACK`，不要在事务里等网络/人工操作；
- 排查 History List Length 持续上涨时，优先查 `information_schema.innodb_trx` 里运行时间很长的只读/读写事务，而不是先怀疑 Purge 线程太少；
- 谨慎把 `innodb_max_purge_lag` 当作“解决办法”：它只是延迟写入来缓解，根因仍是长事务或最老 ReadView 无法释放。

### 6.6 一句话总结

最老 ReadView 的 `m_low_limit_no` 加上 GTID persistor 的约束，共同决定 `m_lowest_needed_trx_no`；Purge 只回收 `trx_no` 严格小于该水位的 Undo 与记录，History List 截断也不得越过它。只要还有一个长事务拿着老 ReadView，水位就无法前进，旧版本和历史账本只能继续堆积。

## 7. 总结

> **一句话带走**：写事务**先写 Undo、再改记录隐藏列**，把旧版本挂成版本链；读事务用 **ReadView 拍下活跃事务合影**，按 `changes_visible()` 判断当前版本，不可见就沿 `DB_ROLL_PTR` 回溯；当前读绕过快照直接加锁读最新版本；Purge 以**最老 ReadView 的 `m_low_limit_no`** 为水位安全回收旧版本。

如果用五句话复习整篇文档：

1. **为什么**：读不加行锁、写不覆盖历史，让普通 `SELECT` 走快照读，从而做到“读不阻塞写、写不阻塞读”；写写冲突和当前读交给锁。
2. **记什么**：聚簇记录上有 6B `DB_TRX_ID` + 7B `DB_ROLL_PTR`；Update Undo 保存旧 `info_bits`、旧 `DB_TRX_ID`、旧 `DB_ROLL_PTR` 和旧字段值；ReadView 保存 `m_ids`、上下水位、`m_creator_trx_id`、Purge 用的 `m_low_limit_no`。
3. **怎么组织**：`roll_ptr` 的 `is_insert` 位标记链尾，其余 Update Undo 通过 `old roll_ptr` 串成版本链；二级索引没有行级事务 ID，用页头 `PAGE_MAX_TRX_ID` 做页级可见性判断，不确定就回表查聚簇版本链。
4. **怎么读**：RR 首次普通 `SELECT` 建 ReadView 并复用整个事务，RC 每条语句重新建；聚簇记录用 `changes_visible()` 判断，不可见就循环 `trx_undo_prev_version_build()`；二级索引页不够老时回表并核对历史版本是否仍对应原索引项。
5. **怎么回收**：Purge 克隆最老 open ReadView 得到 `purge_sys->view`，与 GTID persistor 取 `min` 得到 `m_lowest_needed_trx_no`；只清理 `trx_no` 严格小于水位的 update undo 与 delete-mark 记录。

REDO 篇用“**三层数据组织 + 一条写入流水线 + 一个安全水位**”收束，MVCC 可以用下面三张表收束。

### 7.1 四层数据组织

| 层级 | 载体 | 关键内容 | 关键结构 / 函数 |
| --- | --- | --- | --- |
| **记录层** | 聚簇索引记录 | `DB_TRX_ID`、`DB_ROLL_PTR`、`info_bits`（delete-mark）、业务字段；`DB_ROW_ID` 仅在无合适聚簇键时出现 | `row_get_rec_trx_id()` / `row_get_rec_roll_ptr()`（[row0row.ic:59-91](storage/innobase/include/row0row.ic#L59-L91)）、`row_upd_rec_sys_fields()`（[row0upd.ic:136-164](storage/innobase/include/row0upd.ic#L136-L164)）、[data0type.h:173-194](storage/innobase/include/data0type.h#L173-L194) |
| **Undo 层** | Undo Tablespace 的 Undo Page / Undo Log | Insert Undo（无旧值，链尾）；Update Undo（旧系统列 + 旧字段值 + 键）；Undo Log Header 的 `TRX_UNDO_TRX_NO` | `trx_undo_report_row_operation()`（[trx0rec.cc:2111-2116](storage/innobase/trx/trx0rec.cc#L2111-L2116)）、`trx_undo_prev_version_build()`（[trx0rec.cc:2450-2660](storage/innobase/trx/trx0rec.cc#L2450-L2660)）、`roll_ptr` 编解码（[trx0undo.ic:45-74](storage/innobase/include/trx0undo.ic#L45-L74)） |
| **快照层** | `ReadView` | `m_ids`、`m_up_limit_id`、`m_low_limit_id`、`m_creator_trx_id`、`m_low_limit_no`、`m_closed` | `ReadView::prepare()`（[read0read.cc:441-464](storage/innobase/read/read0read.cc#L441-L464)）、`ReadView::changes_visible()`（[read0types.h:159-175](storage/innobase/include/read0types.h#L159-L175)）、`Read_view_interface`（[read0read_view_interface.h:33-59](storage/innobase/include/read0read_view_interface.h#L33-L59)） |
| **回收层** | History List + Purge 视图 | `rseg_history_len`、`purge_sys->view`、`m_lowest_needed_trx_no`、delete-mark 记录清理 | `clone_oldest_view()`（[read0read.cc:710-752](storage/innobase/read/read0read.cc#L710-L752)）、`trx_purge_update_oldest_needed()`（[trx0purge.cc:261-293](storage/innobase/trx/trx0purge.cc#L261-L293)）、`trx_purge()`（[trx0purge.cc:1905-1931](storage/innobase/trx/trx0purge.cc#L1905-L1931)）、`row_purge_poss_sec()`（[row0purge.cc:261-300](storage/innobase/row/row0purge.cc#L261-L300)） |

### 7.2 关键状态与水位

| 名称 | 通俗理解 | 谁维护 / 谁更新 | 源码 |
| --- | --- | --- | --- |
| `trx_sys->next_trx_id_or_no` | 事务 ID 与事务编号共用的“取号机” | 启动读写事务时在 `trx_sys_mutex` 下取 `id`；提交 update undo 时在 `trx_sys_serialisation_mutex` 下取 `no` | [trx0sys.h:712-721](storage/innobase/include/trx0sys.h#L712-L721)、[trx0sys.ic:201-240](storage/innobase/include/trx0sys.ic#L201-L240) |
| `trx_sys->rw_trx_ids` | 当前活跃读写事务 ID 的有序名单，ReadView 的 `m_ids` 从这里复制 | 事务启动入队；提交/回滚在释放锁前、提交序列化前移除 | [trx0sys.h:774-778](storage/innobase/include/trx0sys.h#L774-L778)、[trx0trx.cc:1420-1437](storage/innobase/trx/trx0trx.cc#L1420-L1437)、[trx0trx.cc:1853-1874](storage/innobase/trx/trx0trx.cc#L1853-L1874) |
| `trx_sys->serialisation_min_trx_no` | 仍在提交序列化中的最小 `trx_no`；没有时等于下一个待发号 | `serialisation_list` 增删时更新 | [trx0sys.h:730-747](storage/innobase/include/trx0sys.h#L730-L747)、[trx0trx.cc:1481-1518](storage/innobase/trx/trx0trx.cc#L1481-L1518) |
| `ReadView::m_low_limit_id` / `m_up_limit_id` | 可见性的高水位 / 低水位 | `ReadView::prepare()` 在 `trx_sys_mutex` 下设置 | [read0types.h:245-252](storage/innobase/include/read0types.h#L245-L252)、[read0read.cc:441-464](storage/innobase/read/read0read.cc#L441-L464) |
| `ReadView::m_creator_trx_id` | 创建者自己（自己的修改可见） | `prepare(trx->id)`；只读转写时 `set_view_creator_trx_id()` 更新 | [read0types.h:254-262](storage/innobase/include/read0types.h#L254-L262)、[trx0trx.cc:3459-3470](storage/innobase/trx/trx0trx.cc#L3459-L3470) |
| `ReadView::m_low_limit_no` | 本视图不再需要的 Undo 事务编号下限（给 Purge 用） | `prepare()` 从 `trx_get_serialisation_min_trx_no()` 取值 | [read0types.h:268-271](storage/innobase/include/read0types.h#L268-L271) |
| `purge_sys->view` | 最老 open ReadView 的 closed 副本（或人工视图） | Purge 每轮 `clone_oldest_view()` 更新，切换时持 `purge_sys->latch` 写锁 | [trx0purge.h:172-180](storage/innobase/include/trx0purge.h#L172-L180)、[read0read.cc:710-752](storage/innobase/read/read0read.cc#L710-L752) |
| `purge_sys->m_lowest_needed_trx_no` | Purge 真正的水位：`min(purge view 的 low_limit_no, GTID persistor 的最老 trx_no)` | `trx_purge_update_oldest_needed()` | [trx0purge.cc:261-293](storage/innobase/trx/trx0purge.cc#L261-L293) |
| `trx_sys->rseg_history_len` | History List Length：已提交 update undo log 的个数，衡量 Purge 压力 | 加入/截断 History List 时原子增减 | [trx0sys.h:701-703](storage/innobase/include/trx0sys.h#L701-L703)、[trx0purge.cc:431-437](storage/innobase/trx/trx0purge.cc#L431-L437) |

### 7.3 常见误区与面试对照

| 常见说法 | 更准确的说法 | 源码依据 |
| --- | --- | --- |
| “MVCC 让读写完全不加锁” | 只有普通 `SELECT` 的一致性非锁定读不加用户记录锁；写写冲突、`FOR UPDATE/FOR SHARE`、`UPDATE/DELETE/INSERT` 仍然加锁（还有页 latch、MDL 等） | [row0sel.cc:4839-4860](storage/innobase/row/row0sel.cc#L4839-L4860)、[row0sel.cc:5235-5260](storage/innobase/row/row0sel.cc#L5235-L5260) |
| “RR 在 `BEGIN` 时就生成快照” | 普通 `BEGIN` 不会；是事务里**第一条普通 SELECT** 才 `trx_assign_read_view()`。只有 `START TRANSACTION WITH CONSISTENT SNAPSHOT` 在事务开始就建视图（仅 RR） | [row0sel.cc:4839-4848](storage/innobase/row/row0sel.cc#L4839-L4848)、[ha_innodb.cc:5976-5984](storage/innobase/handler/ha_innodb.cc#L5976-L5984) |
| “ReadView 只有 4 个字段” | 参与可见性的是 `m_ids / m_up_limit_id / m_low_limit_id / m_creator_trx_id`；另有 Purge 用的 `m_low_limit_no`、生命周期状态 `m_closed` 和链表节点 | [read0types.h:245-280](storage/innobase/include/read0types.h#L245-L280) |
| “版本链存在二级索引里” | 版本链在聚簇记录 + Undo 上；二级索引没有行级 `DB_TRX_ID/DB_ROLL_PTR`，只有页头 `PAGE_MAX_TRX_ID`，不够老就回表校验 | [page0types.h:75-77](storage/innobase/include/page0types.h#L75-L77)、[lock0lock.cc:263-287](storage/innobase/lock/lock0lock.cc#L263-L287)、[row0sel.cc:3304-3356](storage/innobase/row/row0sel.cc#L3304-L3356) |
| “RR 完全解决了幻读” | RR 的普通快照读不会看到快照后新增/修改的行；但当前读可能看到快照之后提交的新行并修改它，后续快照读会因“自己的修改”看到该行。RR 不是 Serializable，写偏斜仍可能 | [row0sel.cc:4839-4848](storage/innobase/row/row0sel.cc#L4839-L4848)、[row0sel.cc:5235-5260](storage/innobase/row/row0sel.cc#L5235-L5260)、[trx0trx.h:671-694](storage/innobase/include/trx0trx.h#L671-L694) |
| “旧版本想删就能删” | 最老 open ReadView 的 `m_low_limit_no` 与 GTID persistor 共同决定 `m_lowest_needed_trx_no`；`trx_no` 严格小于水位的 update undo 才能清理 | [trx0purge.cc:261-293](storage/innobase/trx/trx0purge.cc#L261-L293)、[trx0purge.cc:1696-1698](storage/innobase/trx/trx0purge.cc#L1696-L1698) |
| “`trx_id` 和 `trx_no` 是一回事” | 共用发号器，但 `trx_id` 用于可见性，`trx_no` 用于提交排序与 Purge 水位；清理顺序必须先退出 `rw_trx_ids`，再退出 `serialisation_list` | [trx0trx.h:722-730](storage/innobase/include/trx0trx.h#L722-L730)、[trx0trx.cc:1957-1961](storage/innobase/trx/trx0trx.cc#L1957-L1961) |
| “长事务只是占点内存” | 长事务（哪怕只是 RR 只读事务）会钉住最老 ReadView，阻止 Purge 前进，导致 Undo/History List 膨胀、delete-mark 记录清不掉，严重时触发 DML 限速 | [read0read.cc:137-170](storage/innobase/read/read0read.cc#L137-L170)、[trx0purge.cc:1794-1861](storage/innobase/trx/trx0purge.cc#L1794-L1861) |

最后用一段话把 MVCC 和系列里其他机制的分工对齐：

- **Redo Log** 负责“页有没有持久化”：Undo 页本身也是数据页，修改 Undo 页同样要写 Redo；崩溃恢复先靠 Redo 还原数据页/Undo 页，再靠 Undo 回滚未提交事务（见 [REDO 篇](/posts/mysql/innodb-redo-log/)、[Undo 篇](/posts/mysql/innodb-undo-log/)）。
- **Undo Log** 负责“历史版本从哪来、回滚怎么做”：它既服务于事务回滚，也服务于 MVCC 的历史版本构建；*Insert Undo* 主要服务回滚，*Update Undo* 还要在 History List 上等待所有 ReadView 放行。
- **MVCC（ReadView + 一致性读）** 负责“读事务能看见哪个版本”：它不持有用户记录锁，靠快照判断与版本链回溯实现非阻塞读。
- **Lock** 负责“当前读和写冲突怎么排队”：next-key lock、record lock、gap lock、插入意向锁等决定当前读/写的阻塞与死锁，见 [Lock 篇](/posts/mysql/innodb-lock/)。

---

## 8. 延伸问答：MVCC、锁与隔离级别的边界

> **一句话理解**：MVCC 解决的是“**快照读**不阻塞写、写不阻塞快照读”；它不负责写写冲突，也不负责当前读看到最新版本——那些是锁的职责；RR 下的“幻读”争议，本质上就是两种读混用时的语义边界。

### 8.1 MVCC 不等于“没有锁”

- 普通 `SELECT` 不加用户记录锁，但仍然需要短暂持有 B+ 树页 latch 来定位记录；AUTOCOMMIT 非锁定只读甚至不分配 `trx->id`；
- 写事务之间如果修改同一行，仍然会互相等待 X 锁 / 唯一性检查锁，MVCC 不会让写写并发“无锁化”；
- `SELECT ... FOR UPDATE`、`SELECT ... FOR SHARE`、`UPDATE`、`DELETE` 是当前读，读最新已提交版本并加锁，它们也不走 ReadView 的回溯逻辑（[row0sel.cc:4839-4860](storage/innobase/row/row0sel.cc#L4839-L4860)、[row0sel.cc:5235-5260](storage/innobase/row/row0sel.cc#L5235-L5260)）；
- DDL、表锁、元数据锁（MDL）等更是在 MVCC 之外的保护层。

所以更准确的说法是：**MVCC 让“快照读”与“写”互不阻塞；写与写、当前读与写之间的冲突仍由锁和锁等待/死锁检测处理。**

### 8.2 RR 能完全防幻读吗

**结论：不能说“RR 完全防幻读”。**

- **普通 `SELECT`（快照读）**：同一 RR 事务复用同一个 ReadView，快照之后其他事务插入的新行，其 `DB_TRX_ID >= m_low_limit_id`，对这张快照不可见；因此**同一个快照读不会因为别人新提交的插入而多出“幻影行”**。
- **当前读（`FOR UPDATE/FOR SHARE`、`UPDATE`、`DELETE`）**：不查快照，读最新已提交版本；如果它在事务中途执行，完全可能看到快照之后才提交的新行。
- **最容易踩的坑**：当前读锁住/修改了一条“快照里本来没有”的行后，这条记录的 `DB_TRX_ID` 变成了当前事务自己；之后的快照读通过 `m_creator_trx_id` 让**自己的修改可见**，于是同一事务前后两次普通 `SELECT` 看到了不同的行数。

看经典的两事务例子：

```sql
-- T1（RR）
BEGIN;
SELECT * FROM t WHERE id = 1;  -- 结果为空，建立 ReadView V1

-- T2（另一个连接）
INSERT INTO t(id, c) VALUES (1, 'x');
COMMIT;

-- T1
UPDATE t SET c = 'y' WHERE id = 1;  -- 当前读，看到 T2 插入的行并更新
SELECT * FROM t WHERE id = 1;       -- 快照读，看到自己更新的行 'y'
COMMIT;
```

逐步拆解：

| 步骤 | T1 的操作 | 使用的机制 | 结果 |
| --- | --- | --- | --- |
| 1 | `SELECT * FROM t WHERE id=1` | 一致性非锁定读，建立 V1（此时 T2 尚未开始，行还不存在） | 空 |
| 2 | 另一连接 T2：`INSERT` + `COMMIT` | T2 拿到自己的事务 ID，插入记录并提交 | 表中出现 `(1,'x')` |
| 3 | T1：`UPDATE ... WHERE id=1` | **当前读**：不看 V1，读最新已提交版本 `(1,'x')`，加锁并更新成 `(1,'y')`；新版本 `DB_TRX_ID = T1`，旧版本 `x` 写入 Undo | 更新影响 1 行 |
| 4 | T1：`SELECT * FROM t WHERE id=1` | 仍复用 V1；但当前记录 `DB_TRX_ID` 等于 `m_creator_trx_id`，属于“自己的修改”，可见 | 返回 `(1,'y')` |

从“第一次普通 SELECT 为空”到“最后看到 1 行”，T1 的两次**快照读**结果不同；变化的根源是第 3 步的**当前读 + 自己的修改**。如果 T1 在第 1 步用的是 `SELECT * FROM t WHERE id=1 FOR UPDATE`（当前读 + next-key lock），在 RR 下它会锁住相关记录与间隙，T2 的插入会被阻塞——这就是 next-key lock 在当前读场景下防幻读的作用；但普通快照读不加这个锁，所以不能把这套保护张冠李戴到普通 `SELECT` 上。公众号文章里的球员身高案例见 [9.7](#97-幻读专题从-rc-范围查询到球员身高案例)。

**写偏斜（Write Skew）** 是另一个 RR 不能防的例子：

```sql
-- T1、T2 都先普通 SELECT（快照读）看到 type='x' 的账户余额合计为 100
-- T1：UPDATE account SET balance = 0 WHERE id = 1; COMMIT;
-- T2：UPDATE account SET balance = 0 WHERE id = 2; COMMIT;
-- 两个事务更新的是不同行，行锁不冲突；若应用假设“合计不会为负/不会同时清零”，
-- 则两个事务都可能提交，破坏业务不变量
```

`SELECT ... FOR UPDATE`（把读变成当前读并锁住相关行）、`SERIALIZABLE`（把普通 `SELECT` 转成共享锁定读，[ha_innodb.cc:19145-19149](storage/innobase/handler/ha_innodb.cc#L19145-L19149)）或应用层分布式锁/版本号，才能防这类写偏斜。**RR ≠ Serializable**。

### 8.3 RR 与 RC 怎么选

| 维度 | RR（`REPEATABLE READ`） | RC（`READ COMMITTED`） |
| --- | --- | --- |
| 快照粒度 | 事务级：首次普通 `SELECT` 建 ReadView，之后复用 | 语句级：每条语句重新开 ReadView |
| 同一事务两次普通 `SELECT` | 看到同一个快照 | 可能看到不同已提交版本（不可重复读是允许的） |
| 当前读加锁 | RR 下普通当前读使用 next-key locking 阻止区间插入 | 低隔离级别 `skip_gap_locks()` 为真，普通当前读通常不加 gap lock（[trx0trx.h:1112-1138](storage/innobase/include/trx0trx.h#L1112-L1138)、[row0sel.cc:4791-4795](storage/innobase/row/row0sel.cc#L4791-L4795)） |
| 半一致读 | 不允许（`allow_semi_consistent()` 为假） | 允许：UPDATE 遇到锁时可先读最新已提交版本判断 WHERE，不匹配就跳过（[row0sel.cc:5254-5304](storage/innobase/row/row0sel.cc#L5254-L5304)） |
| 锁冲突 / 死锁概率 | gap lock 较多，范围更新/插入并发冲突概率相对高 | 通常锁冲突更少，适合高并发写入 |
| 典型使用场景 | 需要事务级一致快照、报表/对账类事务；MySQL 默认隔离级别 | 高并发 OLTP、很多互联网业务；行格式复制场景也常用 RC 减少 gap lock 冲突 |

选择建议：

- **需要“同一个事务里多次查询看到同一份快照”** → 用 RR；或者显式 `START TRANSACTION WITH CONSISTENT SNAPSHOT` 在事务开始就定住快照。
- **写入并发高、事务较短、可以接受同一事务不同语句看到不同已提交版本** → 可考虑 RC，减少 gap lock 与死锁；但应用逻辑不能依赖“跨语句可重复读”。
- **需要严格串行化语义**（防写偏斜等） → 不能只依赖 RR 快照，需要 `FOR UPDATE`、`SERIALIZABLE` 或应用层并发控制。

### 8.4 长事务为什么是 MVCC 的“天敌”

再回顾一次第 6 章的水位链：

1. 一个事务只要还开着 ReadView（包括纯只读 RR 事务），它的 `m_low_limit_no` 就固定不变；
2. Purge 的 `clone_oldest_view()` 会挑中这个最老视图，`purge_sys->view` 无法前进；
3. `m_lowest_needed_trx_no` 被压住，Purge 不能清理水位之后的 Update Undo，也不能物理删除仍被旧版本需要的 delete-mark 记录；
4. `rseg_history_len` 持续增长，Undo 表空间膨胀；达到 `innodb_max_purge_lag` 等阈值时，DML 还会被延迟；
5. 如果有事务长时间不提交，还可能同时持有行锁、阻塞其他 DML，问题叠加。

排查时优先看：

```sql
-- 1) InnoDB 状态里的 History list length（越长说明 Purge 越落后）
SHOW ENGINE INNODB STATUS\G

-- 2) 运行时间很长的活跃事务；只读 RR 事务同样会钉住最老 ReadView
SELECT trx_id, trx_state, trx_started, trx_mysql_thread_id, trx_query
FROM information_schema.innodb_trx
ORDER BY trx_started;
```

处理原则：尽快提交/回滚长事务；避免在事务里等待用户输入或网络调用；对只读 RR 事务查完即提交；不要只靠增大 `innodb_max_purge_lag` 掩盖问题。

### 8.5 一句话总结

MVCC 负责“**快照读**”，锁负责“**当前读与写冲突**”；RR 的快照读不幻读，但当前读 + 自己修改仍能让事务前后看到行数变化，RR 也不是 Serializable；而所有旧版本能否回收，最终取决于最老 ReadView 什么时候被关闭。

---

## 9. 公众号文章对照与补充

> **一句话理解**：公众号文章用“**Undo Log + Read View**”抓住了 MVCC 的主干，配合隔离级别、转账查总金额案例和球员身高幻读案例，很适合建立直觉；但原文有两处明显错位或近似（`DB_ROW_ID` 与 `DB_TRX_ID` 的描述写反、`low_limit_id` 说成“活跃事务中最大 ID”），以及“用乐观锁替代行级锁”的说法需要按 InnoDB 的“快照读 + 当前读锁”分工来修正。下面逐块对照，并补回源码依据。

### 9.1 文章信息与脉络

| 项目 | 内容 |
| --- | --- |
| 标题 | 《值得收藏，揭秘 MySQL 多版本并发控制实现原理》 |
| 来源 | 微信公众号「架构精进之路」（文中标注为第 73 篇原创） |
| 发布时间 | 2021-07-17 09:03 |
| 链接 | <https://mp.weixin.qq.com/s/OYDfxgzNAOUGFILGk__CBQ> |

> 注：原文配有若干图示（图片），下面按可读正文整理其脉络，并用可执行 SQL 重绘例子；源码结论仍以本仓库 26.10.0 trunk 为准。

原文的六段式结构：

1. **MVCC 出现背景**：事务的 4 个隔离级别与 3 种异常（脏读、不可重复读、幻读）；MySQL 默认 RR；用乐观锁/悲观锁解决更新丢失；
2. **什么是 MVCC、解决什么问题**：读不加锁地保证隔离；解决读写阻塞、降低死锁概率、解决一致性读；给出“快照读 / 当前读”定义；
3. **应用举例**：`user_balance(username, balance, bankcard)` 表中 A、B 转账，同时管理员查询总金额；不加 MVCC 而行锁读时，出现锁等待（Case1）甚至死锁（Case2）；
4. **InnoDB 如何实现 MVCC**：查询一条记录的 5 步流程；事务版本号、ReadView、隐藏列、聚集索引、Undo Log 与回滚段版本链；
5. **InnoDB 如何解决幻读**：RC 下范围当前读 + 并发生成新行导致幻读；RR 下用 Next-Key 锁 + MVCC，配“球员艾利克斯·伦身高 2.16 米无法插入”的例子；
6. **总结**：MVCC 核心 = `Undo Log + Read View`；MV 负责保存历史版本，CC 负责用 ReadView 管理可见性，不同隔离级别的 ReadView 生成策略不同。

这篇文章的叙述顺序很适合入门：**先讲并发异常，再讲“读写不互相阻塞”的动机，然后用转账案例把“快照读为什么有价值”讲清楚，最后落到 Undo 与 ReadView**。下面逐块补充源码视角，并标出需要修正的地方。

### 9.2 背景：隔离级别、三类异常与乐观锁

> **一句话理解**：隔离级别是在“并发性能”和“数据一致性”之间做取舍；MVCC 是 InnoDB 减少读锁、提升读并发的核心手段，但它不是把整个数据库变成“乐观锁”，写冲突和当前读仍然靠锁。

原文先列了 4 个隔离级别与 3 类异常：

| 异常 | 原文定义 | 通俗例子 |
| --- | --- | --- |
| **脏读** | 一个事务读取到了另一个事务没有提交的数据 | T1 把余额改成 800 但未提交，T2 读到了 800；随后 T1 回滚，T2 读的是从未正式存在过的值 |
| **不可重复读** | 同一事务中，两次读取同一数据得到内容不同 | T1 第一次读 A 的余额为 1000；T2 改成 800 并提交；T1 再读同一行变成 800 |
| **幻读** | 同一事务中，用同样的操作读取两次，得到的记录数不相同 | T1 第一次按范围查只有 2 行；T2 插入一行并提交；T1 再查同一范围变成 3 行 |

原文按标准 SQL 的口径写道：**默认 RR 可以解决脏读和不可重复读，但不能解决幻读；要彻底解决需要串行化**。这句话在“标准 SQL 隔离级别”语境下成立，但 InnoDB 的实际实现更细，建议按下面这张表理解：

| 隔离级别 | 脏读 | 不可重复读 | 幻读（按读类型区分） | InnoDB 源码里的关键做法 |
| --- | --- | --- | --- | --- |
| `READ UNCOMMITTED` | 可能 | 可能 | 可能 | 普通 `SELECT` 不回溯 Undo，直接读最新记录（[row0sel.cc:5332-5334](storage/innobase/row/row0sel.cc#L5332-L5334)） |
| `READ COMMITTED` | 不会 | 可能 | 可能：每条语句新 ReadView，且普通当前读不取 gap lock | 每条一致性读重建 ReadView（[ha_innodb.cc:19229-19232](storage/innobase/handler/ha_innodb.cc#L19229-L19232)）；`skip_gap_locks()` 为真（[trx0trx.h:1120-1131](storage/innobase/include/trx0trx.h#L1120-L1131)） |
| `REPEATABLE READ`（默认） | 不会 | 快照读不会（同一 ReadView 内）；当前读可能 | **快照读**不会；**当前读**有边界（见 [8.2](#82-rr-能完全防幻读吗) 与 [9.7](#97-幻读专题从-rc-范围查询到球员身高案例)） | 事务级 ReadView + RR 当前读 next-key lock（[trx0trx.h:686-689](storage/innobase/include/trx0trx.h#L686-L689)） |
| `SERIALIZABLE` | 不会 | 不会 | 不会（加锁读） | 显式事务中普通 `SELECT` 被转成 `LOCK_S` 锁定读（[ha_innodb.cc:19145-19149](storage/innobase/handler/ha_innodb.cc#L19145-L19149)） |

原文对乐观锁和悲观锁的定义是准确的：

| 维度 | 悲观锁 | 乐观锁 |
| --- | --- | --- |
| 核心假设 | 冲突经常发生，先加锁再操作 | 冲突较少，先操作，提交时再检查 |
| 读数据时 | 加锁，别人想读/写可能阻塞 | 通常不加锁 |
| 写数据时 | 依赖手里已经持有的锁 | 用版本号 / CAS 检查“期间有没有被别人改过”，冲突则重试或失败 |
| 数据库里的典型形态 | `SELECT ... FOR UPDATE`、DML 持有行锁直到事务结束 | 应用层 `version` 字段：`UPDATE ... SET version = version + 1 WHERE id = ? AND version = ?` |

**需要修正的地方**：原文说“MVCC 通过乐观锁的方式来解决不可重复读和幻读问题，可以在大多数情况下替代行级锁”，这是从“读不加锁”角度做的类比，容易让人误以为 InnoDB 完全不用锁。更准确的分工是：

- **快照读侧**确实有“乐观”的意味：普通 `SELECT` 不加用户记录锁，而是读 ReadView 认可的旧版本；这是 MVCC 真正发挥作用的地方（[row0sel.cc:4839-4848](storage/innobase/row/row0sel.cc#L4839-L4848)）；
- **写侧与当前读侧仍然是悲观锁**：`UPDATE/DELETE/INSERT`、`SELECT ... FOR UPDATE/FOR SHARE` 要读最新已提交版本并加记录锁 / next-key lock（[row0sel.cc:4849-4860](storage/innobase/row/row0sel.cc#L4849-L4860)、[row0sel.cc:5235-5260](storage/innobase/row/row0sel.cc#L5235-L5260)）；
- 更新丢失不是靠“所有写都做 CAS”避免的，而是靠当前读 + 行锁让同一条记录的写操作串行化；MVCC 只是让“读”不必参与这把锁的竞争。

所以可以记成：**读侧多版本（近似乐观），写侧与当前读用锁（悲观）；二者配合实现隔离级别，而不是 MVCC 替代所有行锁。**

### 9.3 MVCC 的作用与快照读/当前读

> **一句话理解**：原文总结的三点——读写不阻塞、降低死锁概率、一致性读——都成立，但都要加上限定词“**快照读**”；当前读和写仍然会阻塞、仍然可能死锁。

原文说 MVCC 解决以下问题，逐条对照：

| 原文观点 | 更精确的表述 | 源码/本文对应 |
| --- | --- | --- |
| **读写互相不阻塞**：读不阻塞写，写不阻塞读，提升事务并发 | 准确说是“**普通 `SELECT` 的快照读**与写互不阻塞”：快照读不加用户行锁；写不会因为读而等待，读也不会因为写持有 X 锁而等待（它读旧版本）。当前读 / `FOR UPDATE` 仍可能阻塞 | [row0sel.cc:4839-4860](storage/innobase/row/row0sel.cc#L4839-L4860)、[第 0 章](#0-一条-update-的-mvcc-之旅通俗例子) |
| **降低死锁概率**：采用乐观锁，读不加锁，写只锁定必要的行 | 快照读不需要 S 锁，确实减少了“读锁 ↔ 写锁”的冲突和死锁；但**不会消除死锁**：当前读、写写冲突、next-key lock、唯一性检查等仍可能形成等待环，仍需要死锁检测 | [row0sel.cc:5235-5260](storage/innobase/row/row0sel.cc#L5235-L5260)、[Lock 篇](/posts/mysql/innodb-lock/) |
| **解决一致性读**：查询某个时间点的快照时，只看到该时间点之前已提交的结果，不看到之后提交的更新 | ReadView 决定可见版本；但“某个时间点”在 RR 下默认是**第一次普通 SELECT**（不是 `BEGIN`），在 RC 下是**每条语句**；`START TRANSACTION WITH CONSISTENT SNAPSHOT` 才能让 RR 在事务开始就定住快照 | [row0sel.cc:4839-4848](storage/innobase/row/row0sel.cc#L4839-L4848)、[ha_innodb.cc:5976-5984](storage/innobase/handler/ha_innodb.cc#L5976-L5984)、[5.1](#51-readview-的创建与生命周期rr-与-rc) |

原文对两个核心术语的定义与源码路径完全对得上：

| 术语 | 原文定义 | 源码中的路径 |
| --- | --- | --- |
| **快照读** | 读取的是快照数据，不加锁的简单 `SELECT` 都属于快照读 | `prebuilt->select_lock_type == LOCK_NONE` → 语句开始 `trx_assign_read_view()` → 聚簇/二级索引走一致性读分支（[row0sel.cc:4839-4848](storage/innobase/row/row0sel.cc#L4839-L4848)、[row0sel.cc:5328-5398](storage/innobase/row/row0sel.cc#L5328-L5398)） |
| **当前读** | 读取最新数据而不是历史版本；加锁的 `SELECT` 或增删改都进行当前读 | `select_lock_type != LOCK_NONE` → 分配表意向锁 → `sel_set_rec_lock()` 加记录锁 / next-key lock；不分配新 ReadView、不做 `changes_visible()` 回溯（[row0sel.cc:4849-4860](storage/innobase/row/row0sel.cc#L4849-L4860)、[row0sel.cc:5235-5260](storage/innobase/row/row0sel.cc#L5235-L5260)） |

一个小细节：原文说“加锁的 SELECT，或者对数据进行增删改都会进行当前读”，这里的“增删改”包括 `INSERT`；不过 `INSERT` 没有“读旧版本”的步骤，它主要是唯一性检查、加插入意向锁/冲突检查锁并插入新记录（新记录的 `DB_TRX_ID` 写成自己）。真正的“读最新 + 加锁”以 `UPDATE/DELETE` 与锁定 `SELECT` 最典型。

### 9.4 应用案例：转账与管理员查总金额

> **一句话理解**：用行锁去读，查询会阻塞转账、转账也会阻塞查询，锁顺序交错还可能死锁；用普通 `SELECT` 走 MVCC 快照读，管理员不加行锁就能读到“转账前或转账后”的一致总金额，不会看到“只扣了 A、还没加给 B”的中间态。

原文用 `user_balance` 表讲了一个很直观的场景：A、B 之间转账，同时数据库管理员查询总金额。把它写成可执行 SQL：

```sql
CREATE TABLE user_balance (
  username VARCHAR(32) PRIMARY KEY,
  balance  INT NOT NULL,
  bankcard CHAR(19) NOT NULL
) ENGINE=InnoDB;

INSERT INTO user_balance VALUES
  ('A', 1000, '6222 0000 0000 0001'),
  ('B',  500, '6222 0000 0000 0002');

-- 转账事务 T：A 给 B 转 200（两条 UPDATE 在同一事务内）
BEGIN;
UPDATE user_balance SET balance = balance - 200 WHERE username = 'A';
UPDATE user_balance SET balance = balance + 200 WHERE username = 'B';
COMMIT;

-- 管理员查询（另一个连接）
SELECT SUM(balance) AS total FROM user_balance;
```

转账前后：

| 状态 | A | B | 合计 | 说明 |
| --- | --- | --- | --- | --- |
| 转账前 | 1000 | 500 | 1500 | 一致状态 |
| 只执行了第一条 UPDATE、尚未提交 | 800（未提交） | 500 | —— | 对别的正常事务不可见；对 T 自己可见，但 T 还没提交 |
| 两条 UPDATE 都完成、尚未提交 | 800（未提交） | 700（未提交） | —— | 其他快照读不应看到这个中间状态 |
| 提交后 | 800 | 700 | 1500 | 一致状态 |

**如果没有 MVCC，而让管理员的普通查询也加行锁（悲观读）：**

- **Case1 —— 锁等待**：管理员读 A、B 需要 S 锁，转账更新 A、B 需要 X 锁。转账持 X 锁未提交时，管理员读等待；如果管理员先持有了 S 锁，转账的 `UPDATE` 又等待管理员释放锁。查询和转账互相拖慢，原文用图示表达的“用户 A 给 B 转账等待很久”就是这个现象。
- **Case2 —— 死锁**：如果两个事务以不同顺序申请同一组行锁，就可能形成循环等待。例如管理员先锁 A 再想锁 B，而另一事务（例如反向转账 B→A）先锁 B 再想锁 A；两边都在等对方释放，InnoDB 死锁检测只能回滚其中一个。原文提到“读到 A 有 1000 元时，B 开始给 A 转账”，正是这种交错加锁可能引发等待/死锁的示意。

**有了 MVCC，管理员用普通 `SELECT SUM(balance)`：**

| 时刻 | 管理员用普通 `SELECT`（MVCC 快照读） | 管理员用 `FOR SHARE / FOR UPDATE` 或 `SERIALIZABLE`（当前读） |
| --- | --- | --- |
| 转账 T 尚未提交 | 不等待 T 的 X 锁；按自己的 ReadView 读旧版本：`A=1000, B=500`，合计 1500 | 需要等待 T 的 X 锁释放 |
| T 已提交，管理员的 ReadView 建于提交之后 | 读新版本：`A=800, B=700`，合计 1500 | 读最新值并加锁 |
| T 只改了 A、还没改 B（未提交） | 看不到中间态：A、B 都按旧版本读，仍为 1000/500 | 被 T 的 X 锁阻塞，同样不会读到中间态 |

为什么能保证“不看到中间态”？因为管理员的 `SELECT SUM(balance)` 是一条一致性读语句：它用**同一份 ReadView** 判断扫描到的每一行；T 的两条 `UPDATE` 提交前对新 ReadView 不可见，提交后同一个 ReadView 也不会“前一行看新、后一行看旧”。这正是第 5 章 `changes_visible()` + 版本链回溯在起作用。

注意：如果管理员显式要求“当前读”（`FOR SHARE/FOR UPDATE`）或隔离级别是 `SERIALIZABLE`（普通 `SELECT` 被转成 `LOCK_S`，[ha_innodb.cc:19145-19149](storage/innobase/handler/ha_innodb.cc#L19145-L19149)），锁等待就会回来——这是当前读的代价，不是 MVCC 失效。

### 9.5 文章版 MVCC 流程与源码对照

> **一句话理解**：原文的 5 步流程——“拿事务 ID → 拿 ReadView → 比较版本 → 不符合就读 Undo → 返回符合规则的数据”——是正确的主干；源码里还要补上“ReadView 何时建/复用”“二级索引先看页级 `PAGE_MAX_TRX_ID`”“当前读根本不走这套流程”“`trx_id` 不等于提交编号 `trx_no`”。

原文给出的查询执行流程：

1. 首先获取事务自己的版本号，也就是事务 ID；
2. 获取 ReadView；
3. 查询得到的数据，然后与 ReadView 中的事务版本号进行比较；
4. 如果不符合 ReadView 规则，就需要从 Undo Log 中获取历史快照；
5. 最后返回符合规则的数据。

逐条落到源码：

| 步骤 | 原文说法 | 源码落点与补充 |
| --- | --- | --- |
| ① | 获取事务自己的版本号，也就是事务 ID | 读写事务启动时 `trx_start_low()` 在 `trx_sys_mutex` 下分配 `trx->id` 并加入 `rw_trx_ids`（[trx0trx.cc:1420-1437](storage/innobase/trx/trx0trx.cc#L1420-L1437)）；纯只读事务可能 `trx->id = 0`，后续转写时由 `set_view_creator_trx_id()` 更新 ReadView（[trx0trx.cc:3459-3470](storage/innobase/trx/trx0trx.cc#L3459-L3470)）。另外，`trx->id` 用于可见性，**提交排序 / Purge 用的是另一个 `trx->no`**（见 [4.5](#45-trx_id-与-trx_no-的分工)） |
| ② | 获取 ReadView | 普通 `SELECT` 在语句开始 `row_search_mvcc()` 调 `trx_assign_read_view()` → `MVCC::view_open()` → `ReadView::prepare()`（[row0sel.cc:4839-4848](storage/innobase/row/row0sel.cc#L4839-L4848)、[trx0trx.cc:2360-2372](storage/innobase/trx/trx0trx.cc#L2360-L2372)、[read0read.cc:441-464](storage/innobase/read/read0read.cc#L441-L464)）。**RR 首次**普通 SELECT 建好后整个事务复用，**RC 每条语句**重新建；`START TRANSACTION WITH CONSISTENT SNAPSHOT` 仅 RR 在事务开始就建；**当前读不建**（见 [5.1](#51-readview-的创建与生命周期rr-与-rc)） |
| ③ | 查询得到的数据与 ReadView 中的事务版本号比较 | 聚簇索引：`lock_clust_rec_cons_read_sees()` 读记录 `DB_TRX_ID` 调 `changes_visible()`（[lock0lock.cc:234-261](storage/innobase/lock/lock0lock.cc#L234-L261)）；二级索引：先看页头 `PAGE_MAX_TRX_ID` 是否整页可见，不够再回表（[lock0lock.cc:263-287](storage/innobase/lock/lock0lock.cc#L263-L287)、[5.5](#55-二级索引一致性读)） |
| ④ | 不符合规则就从 Undo Log 获取历史快照 | `row_vers_build_for_consistent_read()` 循环调用 `trx_undo_prev_version_build()` 沿 `DB_ROLL_PTR` 回溯，`row_upd_rec_in_place()` 重建上一版本；到 insert 链头（`prev_version == nullptr`）或找到可见版本为止（[row0vers.cc:1228-1321](storage/innobase/row/row0vers.cc#L1228-L1321)、[trx0rec.cc:2450-2660](storage/innobase/trx/trx0rec.cc#L2450-L2660)、[5.3](#53-聚簇索引一致性读)–[5.4](#54-单步回溯trx_undo_prev_version_build)） |
| ⑤ | 返回符合规则的数据 | 如果最终可见版本带 delete-mark，则跳过该行（[row0sel.cc:5410-5443](storage/innobase/row/row0sel.cc#L5410-L5443)）；如果回溯到链头仍没有可见版本（`old_vers == nullptr`），跳过；否则转换成 MySQL 行格式返回上层 |

原文在这一节列出的几个概念，对应的源码关键词是：

| 原文概念 | 原文要点 | 本文对应章节 |
| --- | --- | --- |
| 事务版本号 | 自增长的事务 ID，标记事务执行先后顺序 | [3.3](#33-readview-里保存的快照证据)、[3.4](#34-事务系统里的配套状态)、[4.5](#45-trx_id-与-trx_no-的分工) |
| ReadView | 保存活跃事务列表，决定行版本是否可见 | [3.3](#33-readview-里保存的快照证据)、[5.1](#51-readview-的创建与生命周期rr-与-rc)、[5.2](#52-可见性判断changes_visible) |
| 行记录的隐藏列 | `DB_ROW_ID`、`DB_TRX_ID`、`DB_ROLL_PTR` | [3.1](#31-聚簇索引记录上的隐藏系统列)（**原文此处描述有错位，见 9.6 勘误**） |
| 聚集索引 | 表数据的物理顺序与键值逻辑顺序相同，一个表只能有一个 | [4.4](#44-二级索引怎么参与-mvcc) 与 B+Tree 篇；MVCC 的版本链只挂在聚簇记录上 |
| Undo Log / 回滚段 | 保存历史版本；通过回滚指针在回滚段中关联 | [3.2](#32-undo-record-里保存的历史版本)、[4.1](#41-roll_ptr-的-7-字节布局)–[4.3](#43-版本链与-undo-log)、[Undo 篇](/posts/mysql/innodb-undo-log/) |

### 9.6 隐藏列与 ReadView 字段勘误

> **一句话理解**：原文在隐藏列部分把 `DB_ROW_ID` 与 `DB_TRX_ID` 的说明写反了；ReadView 部分把 `low_limit_id` 说成“活跃事务中最大 ID”也不准确（源码是下一个待分配的事务 ID / 高水位）。读原文时请以本节和 [3.1](#31-聚簇索引记录上的隐藏系统列)、[3.3](#33-readview-里保存的快照证据) 为准。

**（1）隐藏列勘误**

| 隐藏列 | 长度 | 原文描述（摘要） | 源码实际与正确理解 |
| --- | --- | --- | --- |
| `DB_ROW_ID` | 6 字节 | “记录操作该数据事务的事务 ID” ❌ | **不是事务 ID**，而是行标识 / 隐藏聚簇键；只有表没有合适的唯一非空聚簇键时，InnoDB 才生成并物理存储它（[data0type.h:173-179](storage/innobase/include/data0type.h#L173-L179)、[row0ins.cc:3499-3517](storage/innobase/row/row0ins.cc#L3499-L3517)） |
| `DB_TRX_ID` | 6 字节 | “当创建表没有合适的索引作为聚集索引时，用该隐藏 ID 创建聚集索引” ❌ | **不是聚簇键**，而是最后插入 / 修改该记录的事务 ID（`trx->id`），是 MVCC 可见性判断的主角（[data0type.h:181-185](storage/innobase/include/data0type.h#L181-L185)、[row0row.ic:59-74](storage/innobase/include/row0row.ic#L59-L74)） |
| `DB_ROLL_PTR` | 7 字节 | 回滚指针，指向上一个版本在 Undo Log 中的位置 ✅ | 指向能重建上一版本的 Undo Record；7 字节内含 `is_insert`、undo space number、`page_no`、`offset`（[data0type.h:187-191](storage/innobase/include/data0type.h#L187-L191)、[row0row.ic:76-91](storage/innobase/include/row0row.ic#L76-L91)、[4.1](#41-roll_ptr-的-7-字节布局)） |

原文这两行正好互相写反了，可以记成一句大白话：**`DB_ROW_ID` 是“这行叫什么”，`DB_TRX_ID` 是“最后谁改的”，`DB_ROLL_PTR` 是“上一版在哪”**。

**（2）ReadView 字段勘误与对齐**

| 原文写法 | 源码字段 | 对齐与勘误 |
| --- | --- | --- |
| `up_limit_id`：活跃的事务中最小的事务 ID | `m_up_limit_id` | 基本正确，但要注意 `m_ids` 在复制时**已经过滤掉创建者自己**（[read0read.cc:348-402](storage/innobase/read/read0read.cc#L348-L402)），所以严格说是“其余活跃读写事务中的最小 ID”；当 `m_ids` 为空时它等于 `m_low_limit_id`（高水位）（[read0read.cc:452-459](storage/innobase/read/read0read.cc#L452-L459)） |
| `trx_ids`：系统当前正在活跃的事务 ID 集合 | `m_ids` | 源码中是升序数组 `ids_t`，不含创建者，`changes_visible()` 用 `std::binary_search()` 查找（[read0types.h:159-175](storage/innobase/include/read0types.h#L159-L175)、[read0read.cc:348-402](storage/innobase/read/read0read.cc#L348-L402)） |
| `low_limit_id`：活跃的事务中最大的事务 ID | `m_low_limit_id` | ❌ 不准确。源码取的是 `trx_sys_get_next_trx_id_or_no()`，即**创建视图时的下一个待分配事务 ID（高水位）**，`trx_id >= m_low_limit_id` 一律不可见（[read0read.cc:448-450](storage/innobase/read/read0read.cc#L448-L450)、[read0types.h:245-247](storage/innobase/include/read0types.h#L245-L247)）。它严格大于所有已分配的事务 ID（包括活跃集合中的最大 ID）；没有活跃事务时等于下一个待分配 ID |
| `creator_trx_id`：创建这个 ReadView 的事务 ID | `m_creator_trx_id` | 正确；纯只读事务可能为 0，之后转写时会由 `set_view_creator_trx_id()` 更新（[read0types.h:254-262](storage/innobase/include/read0types.h#L254-L262)、[trx0trx.cc:3459-3470](storage/innobase/trx/trx0trx.cc#L3459-L3470)） |
| （原文未提） | `m_low_limit_no` | **给 Purge 用的“事务编号下限”**，来自 `trx_get_serialisation_min_trx_no()`；不参与 `changes_visible()`，也不是 `m_low_limit_id` 的别名（[read0types.h:268-271](storage/innobase/include/read0types.h#L268-L271)、[read0read.cc:446-448](storage/innobase/read/read0read.cc#L446-L448)） |
| （原文未提） | `m_closed` / `m_view_list` | 视图生命周期状态（原子 bool）与 `m_views` 链表节点；closed 视图可被复用，Purge 克隆时跳过 closed 视图（[read0types.h:273-280](storage/innobase/include/read0types.h#L273-L280)、[read0read.cc:718-737](storage/innobase/read/read0read.cc#L718-L737)） |

此外，原文说“ReadView 保存了当前事务开启时所有活跃事务列表”，在 RR 下更准确的时点是“**事务中第一次普通 SELECT**”，而不是 `BEGIN`；`START TRANSACTION WITH CONSISTENT SNAPSHOT` 才是事务开始就建视图（仅 RR）。RC 下则是每条语句都重新建。详见 [5.1](#51-readview-的创建与生命周期rr-与-rc)。

**（3）Undo Log 也不是“整行快照拷贝”**

原文说“InnoDB 将行记录快照保存在 Undo Log……在对表信息做修改之前先会把数据拷贝到 Undo Log 里”。作为直观理解可以接受，但从源码看更准确：

- **Insert Undo Record**（`TRX_UNDO_INSERT_REC = 11`）只记录 `undo_no`、`table_id`、聚簇索引唯一键，**不保存旧值和旧事务列**；它主要服务回滚，是版本链的终点；
- **Update Undo Record**（`TRX_UNDO_UPD_EXIST_REC / UPD_DEL_REC / DEL_MARK_REC`）记录旧 `info_bits`、旧 `DB_TRX_ID`、旧 `DB_ROLL_PTR`、定位键，以及**被修改列的旧值**（[trx0rec.cc:1250-1272](storage/innobase/trx/trx0rec.cc#L1250-L1272)、[trx0rec.cc:1303-1393](storage/innobase/trx/trx0rec.cc#L1303-L1393)、[trx0rec.h:294-315](storage/innobase/include/trx0rec.h#L294-L315)）；
- 回溯“上一版”时，不是从 Undo 里直接读出一整行，而是把旧值组成的 update vector 用 `row_upd_rec_in_place()` 覆盖到当前记录的副本上，从而**重建**出上一版本（[trx0rec.cc:2603-2609](storage/innobase/trx/trx0rec.cc#L2603-L2609)、[5.4](#54-单步回溯trx_undo_prev_version_build)）。

### 9.7 幻读专题：从 RC 范围查询到球员身高案例

> **一句话理解**：原文的幻读部分讲了两个场景——RC 下范围当前读 + 并发插入会出现幻读，因为普通当前读只加记录锁、不锁间隙；RR 下 `SELECT ... WHERE height > 2.08 FOR UPDATE` 用 Next-Key 锁把 `(2.08, +∞]` 的范围锁住，别的连接想插入身高 2.16 的“艾利克斯·伦”就会被阻塞。要补一句：RR 的普通快照读防幻读靠的是 MVCC 复用 ReadView，当前读防幻读靠的是 Next-Key 锁，两者不是同一回事。

**（1）原文的 RC 幻读场景**

原文描述：同时开启事务 A、B；A 先按某个范围查询并加排它锁；B 插入一条符合该范围的数据并提交；A 再次查询同一范围，发现结果多了一行。原文归因于“**读已提交下只采用记录锁（Record Locking）**”。

用可执行 SQL 重写（需要 `id` 是主键或范围列上有索引）：

```sql
CREATE TABLE t (id INT PRIMARY KEY, c VARCHAR(16)) ENGINE=InnoDB;
INSERT INTO t VALUES (1, 'a'), (3, 'c');

-- 事务 A（RC）
BEGIN;
SELECT * FROM t WHERE id >= 1 AND id <= 3 FOR UPDATE;
-- 当前读：RC 下普通当前读只锁已有记录（id=1、id=3），不锁 (1,3) 的间隙

-- 事务 B（另一个连接，RC）
INSERT INTO t VALUES (2, 'b');
COMMIT;

-- 事务 A 再查同一范围
SELECT * FROM t WHERE id >= 1 AND id <= 3 FOR UPDATE;  -- 多出 id=2 → 幻读
COMMIT;
```

更准确的机制解释：

1. RC 下 `trx->skip_gap_locks()` 为真，`row_search_mvcc()` 会把 `set_also_gap_locks` 置为 `false`（[trx0trx.h:1120-1131](storage/innobase/include/trx0trx.h#L1120-L1131)、[row0sel.cc:4791-4800](storage/innobase/row/row0sel.cc#L4791-L4800)）；
2. `row_compare_row_to_range()` 在 `!set_also_gap_locks || trx->skip_gap_locks()` 时直接把 `gap_can_intersect_range` 置为 `false`（[row0sel.cc:4326-4334](storage/innobase/row/row0sel.cc#L4326-L4334)），因此普通范围当前读对扫到的记录只加 `LOCK_REC_NOT_GAP`（记录锁），不会锁住记录之间的间隙（[row0sel.cc:5235-5260](storage/innobase/row/row0sel.cc#L5235-L5260)）；
3. 插入意向锁只与间隙锁冲突，不与纯记录锁 `LOCK_REC_NOT_GAP` 冲突，所以 B 插入 `id=2` 不需要等待 A，提交后 A 的第二次当前读就能看到它；
4. 这不只是“当前读”的问题：RC 下普通 `SELECT` 每条语句重建 ReadView，所以即使完全不加锁，前后两次普通 `SELECT` 也可能看到 B 新提交的行（[ha_innodb.cc:19229-19232](storage/innobase/handler/ha_innodb.cc#L19229-L19232)）。RC 本来就不承诺可重复读或防幻读。

**（2）原文的 RR 球员身高案例**

原文例子：想插入一名身高 2.16 米的球员“艾利克斯·伦”，事务 B 会超时无法插入；原因是事务 A 的范围查询 `height > 2.08` 用了 Next-Key 锁，把 `height > 2.08` 的范围锁住，符合范围的新数据插不进去；A 重新查询时也就不会出现幻读。

把它写成可执行 SQL（`height` 上需要有索引，范围扫描才走索引上的 next-key lock）：

```sql
CREATE TABLE player (
  id INT PRIMARY KEY,
  name VARCHAR(32) NOT NULL,
  height DECIMAL(4,2) NOT NULL,
  KEY idx_height (height)
) ENGINE=InnoDB;

INSERT INTO player VALUES (1, '球员甲', 2.03), (2, '球员乙', 2.08);

-- 事务 A（RR）
BEGIN;
SELECT * FROM player WHERE height > 2.08 FOR UPDATE;
-- 当前读 + next-key lock：锁住 (2.08, +∞] 范围（记录 + 间隙 + supremum）

-- 事务 B（另一个连接）
INSERT INTO player VALUES (3, '艾利克斯·伦', 2.16);
-- 2.16 落在被锁定的 (2.08, +∞) 间隙里 → 等待，超过 innodb_lock_wait_timeout 后报锁等待超时

-- 事务 A
SELECT * FROM player WHERE height > 2.08 FOR UPDATE;  -- 仍是原来的结果，没有新增行
COMMIT;
-- A 提交后，B 的 INSERT 才能继续执行
```

用一张范围示意图看 Next-Key 锁住了什么：

```text
idx_height 索引叶子项（升序）：
   ... | 2.03 | 2.08 | supremum（无穷大）
                     └──────── 锁住 (2.08, +∞] ────────┘
B 想插入 height = 2.16：落在 (2.08, +∞) 间隙内 → 被 A 的 next-key lock 挡住
```

为什么 RR 下 B 插不进去？

- RR 下 `trx->skip_gap_locks()` 返回 `false`，`set_also_gap_locks` 保持 `true`（[trx0trx.h:1120-1131](storage/innobase/include/trx0trx.h#L1120-L1131)、[row0sel.cc:4791-4800](storage/innobase/row/row0sel.cc#L4791-L4800)）；
- `row_compare_row_to_range()` 不会把 `gap_can_intersect_range` 清成 `false`，范围扫描对记录加 next-key lock（`LOCK_ORDINARY`，即“记录锁 + 间隙锁”）（[row0sel.cc:5237-5260](storage/innobase/row/row0sel.cc#L5237-L5260)）；
- 2.16 落在 `(2.08, +∞)` 这个被锁的间隙内，B 申请插入意向锁时会与间隙锁冲突而等待；A 不提交/回滚，B 就会一直等到 `innodb_lock_wait_timeout` 超时。锁的具体兼容矩阵见 [Lock 篇](/posts/mysql/innodb-lock/)。

**（3）把两种读、两种隔离级别放一起**

| 场景 | 普通 `SELECT`（快照读 / MVCC） | `SELECT ... FOR UPDATE`（当前读 / 锁） |
| --- | --- | --- |
| `READ COMMITTED` | 每条语句新 ReadView：前后两次范围查询可能看到 B 新提交的行 | 普通当前读不取 gap lock：B 可以插入范围内新行，A 再次当前读会看到（原文 Case） |
| `REPEATABLE READ` | 事务内复用同一 ReadView：B 在快照后提交的新行 `DB_TRX_ID >= m_low_limit_id`，不可见；A 的普通 `SELECT` 不会幻读 | Next-Key 锁锁住范围与间隙：B 的 `INSERT` 被阻塞/超时；A 再次当前读看不到新增行 |

还要补两个边界：

1. **不是说 RR 下所有“幻读”都消失了**：如果 A 先用普通 `SELECT` 拍下快照，然后执行当前读 `UPDATE` 改了 B 之后插入的新行，A 后续快照读会因为 `m_creator_trx_id` 看到自己改的行（详见 [8.2](#82-rr-能完全防幻读吗)）；RR 也不是 Serializable，写偏斜等异常仍可能。
2. **Next-Key 锁的范围取决于索引与查询条件**：上面身高案例利用了 `idx_height` 索引；如果条件列没有可用索引，范围扫描会扫聚簇索引、锁住更多记录/间隙（甚至接近全表），所以“走索引”既是性能问题，也是锁范围问题。

### 9.8 总结对照与一句话补充

原文结尾的总结是：“**MVCC 的核心就是 Undo Log + Read View**；MV 通过 Undo Log 保存数据历史版本，实现多版本管理；CC 通过 Read View 决定数据是否显示；不同隔离级别的 ReadView 生成策略不同。”

这句话作为入门总结是对的，结合本文源码可再做四点补充：

| 原文要点 | 本文补充 / 对齐 |
| --- | --- |
| MVCC 核心 = Undo Log + Read View | 完整闭环是“**聚簇记录隐藏列 + Undo 版本链 + ReadView + 快照读/当前读分流 + Purge 水位**”，四层数据组织见 [7.1](#71-四层数据组织) |
| MV：Undo Log 保存历史版本 | Undo Record 是**逻辑旧值日志**，不是整行快照；Update Undo 保存旧 `info_bits`、旧系统列、定位键和旧字段值，Insert Undo 只存键、是链尾（[9.6](#96-隐藏列与-readview-字段勘误)、[3.2](#32-undo-record-里保存的历史版本)） |
| CC：Read View 决定数据是否可见 | 行级判断是 `changes_visible()` 四步；二级索引先用页头 `PAGE_MAX_TRX_ID` 做页级判断、不确定就回表；当前读完全不看 ReadView（[5.2](#52-可见性判断changes_visible)–[5.6](#56-当前读半一致读与幻读边界)） |
| 不同隔离级别 ReadView 生成策略不同 | RR 首次普通 `SELECT` 建 View 并事务内复用；RC 每条语句重建；`WITH CONSISTENT SNAPSHOT` 仅 RR 在事务开始建；`SERIALIZABLE` 把普通 `SELECT` 转成锁定读（[5.1](#51-readview-的创建与生命周期rr-与-rc)、[2](#2-需要什么样的-mvcc)） |
| 用乐观锁解决不可重复读和幻读、替代行级锁 | 更准确：MVCC 负责快照读，写写冲突和当前读仍靠记录锁 / next-key lock；RR 下“快照读靠 MVCC 不看新行，当前读靠 Next-Key 锁不让插新行”（[9.2](#92-背景隔离级别三类异常与乐观锁)、[9.7](#97-幻读专题从-rc-范围查询到球员身高案例)） |

**一句话补充**：公众号文章用 `Undo Log + Read View` 抓住了 MVCC 的主干，也给出了很好的转账与身高幻读案例；但源码里的 MVCC 是“**隐藏列 + 版本链 + ReadView + 锁 + Purge 水位**”的合力——读的时候先分清**快照读还是当前读**、**RR 还是 RC**，再谈可不可见、会不会幻读；同时注意原文把 `DB_ROW_ID` 与 `DB_TRX_ID` 写反、把 `low_limit_id` 近似成“活跃事务最大 ID”，要用源码口径纠正。

---

## 附录 A 版本差异速查

> 说明：本文骨架仿自《庖丁解 InnoDB 之 REDO Log（源码整理版）》，不是对某篇 CatKang MVCC 原文的逐段对照。下表只列出与常见 MySQL 8.0 资料或 8.0 代码写法相比，能在本仓库（MySQL 26.10.0 Innovation trunk）源码中**直接验证**的差异或补充；未列出的核心机制（`changes_visible()` 四步判断、RR 首次一致性读建视图 / RC 每条语句重建、`DB_TRX_ID + DB_ROLL_PTR` 版本链、Purge 按最老视图回收）在 trunk 中保持一致。

| 主题 | 常见 8.0 资料 / 8.0 代码写法 | 本仓库 trunk（26.10.0） | 源码依据 |
| --- | --- | --- | --- |
| `ReadView` 抽象与函数签名 | 常直接以 `ReadView` 具体类讲解；旧资料/8.0 代码中 `changes_visible(trx_id, table_name)` 带表名参数；二级索引页检查常写成直接比较 `max_trx_id < view->up_limit_id()` | `ReadView : public Read_view_interface`；`changes_visible(trx_id_t id) const` 不再带表名；新增 `sees_all_trxs_with_id_smaller_or_equal_to()`、`get_lowest_needed_trx_no()`、`print()` 虚接口；`trx_sys->mvcc` 是 `MVCC_interface*`，`MVCC : public MVCC_interface`；二级索引页检查改调接口方法 | [read0types.h:49](storage/innobase/include/read0types.h#L49)、[read0types.h:159-195](storage/innobase/include/read0types.h#L159-L195)、[read0read_view_interface.h:33-59](storage/innobase/include/read0read_view_interface.h#L33-L59)、[read0read.h:46](storage/innobase/include/read0read.h#L46)、[trx0sys.h:691-693](storage/innobase/include/trx0sys.h#L691-L693)、[lock0lock.cc:282-286](storage/innobase/lock/lock0lock.cc#L282-L286) |
| 视图状态与 autocommit 复用 | 常只描述“RC 每条语句 `view_open` / `view_close`，RR 事务内复用”；较少提及 closed 视图对象的复用细节 | `m_closed` 为 `std::atomic_bool`；`m_views` 为活跃+已关闭视图链表，`m_free` 为空闲池；`view_close(view, false)` 只标记关闭；`view_open()` 对 autocommit 非锁定只读提供免 `trx_sys_mutex` 快路径（旧视图为空且 `m_low_limit_id == next_trx_id_or_no` 时直接重新打开）；`m_views` 按 `m_low_limit_no` 降序排列 | [read0types.h:273-280](storage/innobase/include/read0types.h#L273-L280)、[read0read.h:78-83](storage/innobase/include/read0read.h#L78-L83)、[read0read.h:143-150](storage/innobase/include/read0read.h#L143-L150)、[read0read.cc:592-600](storage/innobase/read/read0read.cc#L592-L600)、[read0read.cc:777-793](storage/innobase/read/read0read.cc#L777-L793)、[read0read.cc:186-206](storage/innobase/read/read0read.cc#L186-L206) |
| `roll_ptr` 的 7 位字段含义 | 资料常笼统称为 space number / undo segment id | 明确为 **undo space number**（1..127；临时表/非 undo 表空间记 0），用 `trx_undo_num_to_space_id()` 映射到 `space_id`；源码注释写明 “After 8.0 this is an undo space number” | [trx0undo.ic:45-55](storage/innobase/include/trx0undo.ic#L45-L55)、[trx0rseg.ic:138-166](storage/innobase/include/trx0rseg.ic#L138-L166) |
| 隔离级别判断封装 | 常见 8.0 代码写法是在 `row_search_mvcc` 等路径直接比较 `trx->isolation_level <= TRX_ISO_READ_COMMITTED` | `trx_t` 提供 `skip_gap_locks()`、`allow_semi_consistent()`、`releases_non_matching_rows()` 三个封装；`row_search_mvcc()` 通过 `trx->skip_gap_locks()` 判断是否跳过 gap lock；`allow_semi_consistent()` 直接复用 `skip_gap_locks()` | [trx0trx.h:1112-1138](storage/innobase/include/trx0trx.h#L1112-L1138)、[row0sel.cc:4791-4795](storage/innobase/row/row0sel.cc#L4791-L4795) |
| 共享发号器与写预留 | 资料常分别讲 `trx_id` 与 `trx_no`；较少展开 `next_trx_id_or_no` 的持久化边界 | `trx->id` 与 `trx->no` 共用 `std::atomic<trx_id_t> next_trx_id_or_no`；分别受 `trx_sys_mutex` 和 `trx_sys_serialisation_mutex` 保护；`TRX_SYS_TRX_ID_WRITE_MARGIN = 256`，每 256 个号写回一次系统页，启动时在已持久化最大号上加 `2 * margin` 防止重复；`serialisation_min_trx_no` 随 `serialisation_list` 增删更新 | [trx0sys.h:712-747](storage/innobase/include/trx0sys.h#L712-L747)、[trx0sys.h:816](storage/innobase/include/trx0sys.h#L816)、[trx0sys.ic:201-240](storage/innobase/include/trx0sys.ic#L201-L240)、[trx0sys.cc:523-543](storage/innobase/trx/trx0sys.cc#L523-L543)、[trx0trx.cc:1481-1518](storage/innobase/trx/trx0trx.cc#L1481-L1518) |
| Purge 水位约束 | 资料通常只讲“克隆最老 ReadView，按其 `low_limit_no` 回收” | `trx_purge_update_oldest_needed()` 把最老视图的 `get_lowest_needed_trx_no()` 与 `Clone_persist_gtid::get_oldest_trx_no()` 取 `min` 得到 `m_lowest_needed_trx_no`；`clone_oldest_view()` 拒绝 `m_low_limit_no` 不严格增大的候选视图，保持 purge 视图单调前进；`purge_sys->view` 是 closed 副本，不参与 open 视图竞争；没有 open 视图时用 `prepare(0)` 构造人工视图 | [trx0purge.cc:247-293](storage/innobase/trx/trx0purge.cc#L247-L293)、[read0read.cc:718-751](storage/innobase/read/read0read.cc#L718-L751)、[trx0purge.h:172-180](storage/innobase/include/trx0purge.h#L172-L180) |
| `innodb_max_purge_lag` 的具体行为 | 资料通常只说“History List Length 超过 `innodb_max_purge_lag` 就延迟 DML” | `trx_purge_dml_delay()` 额外包含：激活阈值 `max(max_purge_lag, purge_threads * purge_batch_size)`；超过 `max_purge_lag` 时仅告警一次（`srv_max_purge_lag_exceeded`，回落到 90% 阈值后重新允许告警）；延迟按 `(ratio - 0.9995) * 10000` 微秒计算，并受 `innodb_max_purge_lag_delay` 封顶 | [trx0purge.cc:1794-1861](storage/innobase/trx/trx0purge.cc#L1794-L1861)、[ha_innodb.cc:22421-22431](storage/innobase/handler/ha_innodb.cc#L22421-L22431) |
| `MVCC` 管理器的伪共享防护 | 一般资料不会提到 | `MVCC` 在 vtable 指针所在缓存行前加了 `_padding[ut::INNODB_CACHE_LINE_SIZE]`；注释说明在 64 用户 RC 的 sysbench 测试中，伪共享曾造成 16% TPS 下降 | [read0read.h:46-53](storage/innobase/include/read0read.h#L46-L53) |

---

## 附录 B 源码索引

| 文件 | 主要内容 | 关键符号 / 行号 |
| --- | --- | --- |
| [read0types.h](storage/innobase/include/read0types.h) | `ReadView` 类、`ids_t`、`changes_visible()`、各水位字段 | 类注释 [L46-47](storage/innobase/include/read0types.h#L46-L47)；`ReadView : public Read_view_interface` [L49](storage/innobase/include/read0types.h#L49)；`changes_visible` [L159-175](storage/innobase/include/read0types.h#L159-L175)；页级可见性接口 [L177-180](storage/innobase/include/read0types.h#L177-L180)；`get_lowest_needed_trx_no` [L193-195](storage/innobase/include/read0types.h#L193-L195)；字段与 `m_closed` [L245-280](storage/innobase/include/read0types.h#L245-L280) |
| [read0read_view_interface.h](storage/innobase/include/read0read_view_interface.h) | ReadView 抽象接口 | `Read_view_interface` [L33-59](storage/innobase/include/read0read_view_interface.h#L33-L59)；`sees_all_trxs_with_id_smaller_or_equal_to` [L42-48](storage/innobase/include/read0read_view_interface.h#L42-L48) |
| [read0mvcc_interface.h](storage/innobase/include/read0mvcc_interface.h) | MVCC 管理器接口与 open/closed 视图约定 | 视图状态说明 [L32-55](storage/innobase/include/read0mvcc_interface.h#L32-L55)；典型使用流程 [L57-88](storage/innobase/include/read0mvcc_interface.h#L57-L88)；`MVCC_interface` [L89](storage/innobase/include/read0mvcc_interface.h#L89) |
| [read0read.h](storage/innobase/include/read0read.h) | `MVCC` 类声明、空闲/活跃视图链表 | 伪共享 padding [L46-53](storage/innobase/include/read0read.h#L46-L53)；`view_open` 快路径说明 [L78-83](storage/innobase/include/read0read.h#L78-L83)；`clone_oldest_view` 说明 [L100-117](storage/innobase/include/read0read.h#L100-L117)；`is_view_open`/`set_view_creator_trx_id` [L120-130](storage/innobase/include/read0read.h#L120-L130)；`m_free`/`m_views` [L143-150](storage/innobase/include/read0read.h#L143-L150) |
| [read0read.cc](storage/innobase/read/read0read.cc) | MVCC 视图打开/关闭/克隆、可读性证明 | FACT A/B/C [L40-181](storage/innobase/read/read0read.cc#L40-L181)；`copy_trx_ids` [L348-402](storage/innobase/read/read0read.cc#L348-L402)；`ReadView::prepare` [L441-464](storage/innobase/read/read0read.cc#L441-L464)；`view_open` [L489-623](storage/innobase/read/read0read.cc#L489-L623)；autocommit 快路径 [L592-600](storage/innobase/read/read0read.cc#L592-L600)；`copy_prepare/copy_complete` [L629-669](storage/innobase/read/read0read.cc#L629-L669)；`clone_oldest_view` [L710-752](storage/innobase/read/read0read.cc#L710-L752)；`view_close` [L777-793](storage/innobase/read/read0read.cc#L777-L793) |
| [trx0trx.h](storage/innobase/include/trx0trx.h) | `trx_t` 字段、隔离级别枚举、锁行为辅助函数 | `isolation_level_t` [L671-694](storage/innobase/include/trx0trx.h#L671-L694)；`id` / `no` [L722-730](storage/innobase/include/trx0trx.h#L722-L730)；`read_view` [L804-807](storage/innobase/include/trx0trx.h#L804-L807)；`skip_gap_locks`/`allow_semi_consistent` [L1112-1138](storage/innobase/include/trx0trx.h#L1112-L1138) |
| [trx0trx.cc](storage/innobase/trx/trx0trx.cc) | 事务 ID 分配、提交序列化、活跃集合清理、ReadView 分配 | 启动并登记 `rw_trx_ids` [L1420-1437](storage/innobase/trx/trx0trx.cc#L1420-L1437)；`trx_add_to_serialisation_list` [L1481-1502](storage/innobase/trx/trx0trx.cc#L1481-L1502)；`trx_erase_from_serialisation_list_low` [L1507-1519](storage/innobase/trx/trx0trx.cc#L1507-L1519)；`trx_write_serialisation_history` [L1582-1643](storage/innobase/trx/trx0trx.cc#L1582-L1643)；`trx_erase_lists` [L1853-1874](storage/innobase/trx/trx0trx.cc#L1853-L1874)；清理顺序注释 [L1957-1961](storage/innobase/trx/trx0trx.cc#L1957-L1961)；提交关闭视图 [L2025-2050](storage/innobase/trx/trx0trx.cc#L2025-L2050)；insert undo 清理 [L2064-2070](storage/innobase/trx/trx0trx.cc#L2064-L2070)；`trx_assign_read_view` [L2360-2372](storage/innobase/trx/trx0trx.cc#L2360-L2372)；只读转写更新 creator [L3459-3470](storage/innobase/trx/trx0trx.cc#L3459-L3470) |
| [trx0sys.h](storage/innobase/include/trx0sys.h) | 事务系统全局状态 | `mvcc` / `rseg_history_len` [L691-703](storage/innobase/include/trx0sys.h#L691-L703)；`next_trx_id_or_no` [L712-721](storage/innobase/include/trx0sys.h#L712-L721)；`serialisation_list` / `serialisation_min_trx_no` [L730-747](storage/innobase/include/trx0sys.h#L730-L747)；`rw_trx_ids` [L774-778](storage/innobase/include/trx0sys.h#L774-L778)；写预留常量 [L816](storage/innobase/include/trx0sys.h#L816) |
| [trx0sys.ic](storage/innobase/include/trx0sys.ic) | 事务 ID/编号分配、6 字节事务 ID 读写 | `trx_write_trx_id`/`trx_read_trx_id` [L121-138](storage/innobase/include/trx0sys.ic#L121-L138)；`trx_sys_allocate_trx_id_or_no` [L201-221](storage/innobase/include/trx0sys.ic#L201-L221)；`trx_sys_allocate_trx_id/no` 与水位读取 [L223-240](storage/innobase/include/trx0sys.ic#L223-L240) |
| [trx0sys.cc](storage/innobase/trx/trx0sys.cc) | 启动时初始化发号器与 MVCC | 从系统页恢复并加 margin [L523-543](storage/innobase/trx/trx0sys.cc#L523-L543)；`mvcc->initialize` [L604-605](storage/innobase/trx/trx0sys.cc#L604-L605) |
| [trx0rec.h](storage/innobase/include/trx0rec.h) | Undo Record 类型与 `type_cmpl_t` | 类型常量 [L294-315](storage/innobase/include/trx0rec.h#L294-L315)；`type_cmpl_t` [L321-359](storage/innobase/include/trx0rec.h#L321-L359)；`trx_undo_prev_version_build` 声明 [L179-230](storage/innobase/include/trx0rec.h#L179-L230) |
| [trx0rec.cc](storage/innobase/trx/trx0rec.cc) | Undo 写入与单步版本回溯 | Update Undo 类型选择 [L1218-1230](storage/innobase/trx/trx0rec.cc#L1218-L1230)；写旧 info_bits 与旧系统列 [L1250-1272](storage/innobase/trx/trx0rec.cc#L1250-L1272)；写旧字段值 [L1303-1393](storage/innobase/trx/trx0rec.cc#L1303-L1393)；旧系统列塞入 update vector [L1754-1778](storage/innobase/trx/trx0rec.cc#L1754-L1778)；`trx_undo_report_row_operation` 注释与实现 [L2111-2116](storage/innobase/trx/trx0rec.cc#L2111-L2116)、[L2116-2373](storage/innobase/trx/trx0rec.cc#L2116-L2373)；`trx_undo_get_undo_rec_low` [L2380-2411](storage/innobase/trx/trx0rec.cc#L2380-L2411)；`trx_undo_get_undo_rec` [L2426-2442](storage/innobase/trx/trx0rec.cc#L2426-L2442)；`trx_undo_prev_version_build` [L2450-2660](storage/innobase/trx/trx0rec.cc#L2450-L2660) |
| [trx0undo.ic](storage/innobase/include/trx0undo.ic) | `roll_ptr` 编解码与读写 | `trx_undo_build_roll_ptr` [L45-55](storage/innobase/include/trx0undo.ic#L45-L55)；`trx_undo_decode_roll_ptr` [L63-74](storage/innobase/include/trx0undo.ic#L63-L74)；`trx_undo_roll_ptr_is_insert` [L78-83](storage/innobase/include/trx0undo.ic#L78-L83)；`trx_write_roll_ptr`/`trx_read_roll_ptr` [L97-112](storage/innobase/include/trx0undo.ic#L97-L112) |
| [trx0rseg.ic](storage/innobase/include/trx0rseg.ic) | roll_ptr 中 undo space number 到 space_id 的映射 | `trx_undo_num_to_space_id` [L138-166](storage/innobase/include/trx0rseg.ic#L138-L166) |
| [trx0undo.h](storage/innobase/include/trx0undo.h) | Undo Log Header 字段 | `TRX_UNDO_TRX_ID` / `TRX_UNDO_TRX_NO` / `TRX_UNDO_LOG_START` [L540-551](storage/innobase/include/trx0undo.h#L540-L551)；`TRX_UNDO_HISTORY_NODE` [L572-576](storage/innobase/include/trx0undo.h#L572-L576) |
| [trx0purge.h](storage/innobase/include/trx0purge.h) | Purge 控制结构与水位字段 | `trx_purge_t` [L141-247](storage/innobase/include/trx0purge.h#L141-L247)；`view` 与 `m_lowest_needed_trx_no` [L172-180](storage/innobase/include/trx0purge.h#L172-L180) |
| [trx0purge.cc](storage/innobase/trx/trx0purge.cc) | Purge 水位、History List、延迟与执行循环 | `trx_purge_update_oldest_needed` [L247-293](storage/innobase/trx/trx0purge.cc#L247-L293)；初始化调用 [L320-323](storage/innobase/trx/trx0purge.cc#L320-L323)；加入 History List [L400-449](storage/innobase/trx/trx0purge.cc#L400-L449)；History 截断上限 [L1092-1106](storage/innobase/trx/trx0purge.cc#L1092-L1106)；停止条件 [L1696-1698](storage/innobase/trx/trx0purge.cc#L1696-L1698)；`trx_purge_dml_delay` [L1794-1861](storage/innobase/trx/trx0purge.cc#L1794-L1861)；`trx_purge` [L1905-1931](storage/innobase/trx/trx0purge.cc#L1905-L1931) |
| [row0vers.h](storage/innobase/include/row0vers.h) / [row0vers.cc](storage/innobase/row/row0vers.cc) | 一致性读版本构建、半一致读版本构建 | 声明与说明 [row0vers.h L93-138](storage/innobase/include/row0vers.h#L93-L138)；`row_vers_build_for_consistent_read` [row0vers.cc L1228-1321](storage/innobase/row/row0vers.cc#L1228-L1321)；`row_vers_build_for_semi_consistent_read` [row0vers.cc L1338-1447](storage/innobase/row/row0vers.cc#L1338-L1447)；`row_vers_old_has_index_entry` [row0vers.cc L975](storage/innobase/row/row0vers.cc#L975) |
| [row0sel.cc](storage/innobase/row/row0sel.cc) | `row_search_mvcc` 一致读/锁定读/半一致读分支、二级索引回表 | `row_search_mvcc` 入口 [L4437](storage/innobase/row/row0sel.cc#L4437)；跳过 gap lock [L4791-4800](storage/innobase/row/row0sel.cc#L4791-L4800)；一致读分配 ReadView / 锁定读表锁 [L4839-4860](storage/innobase/row/row0sel.cc#L4839-L4860)；加记录锁与半一致读 [L5235-5304](storage/innobase/row/row0sel.cc#L5235-L5304)；一致读主分支 [L5328-5398](storage/innobase/row/row0sel.cc#L5328-L5398)；delete-mark 跳过 [L5410-5443](storage/innobase/row/row0sel.cc#L5410-L5443)；回表入口 [L5461-5482](storage/innobase/row/row0sel.cc#L5461-L5482)；`row_sel_build_prev_vers_for_mysql` [L3085-3105](storage/innobase/row/row0sel.cc#L3085-L3105)；`Row_sel_get_clust_rec_for_mysql` [L3147-3405](storage/innobase/row/row0sel.cc#L3147-L3405)；半一致读版本构建包装 [L728-754](storage/innobase/row/row0sel.cc#L728-L754)；二级索引项与聚簇版本比较 [L162-208](storage/innobase/row/row0sel.cc#L162-L208) |
| [row0upd.ic](storage/innobase/include/row0upd.ic) / [row0upd.cc](storage/innobase/row/row0upd.cc) | 写隐藏列、按 update vector 覆盖记录 | `row_upd_rec_sys_fields` [row0upd.ic L136-164](storage/innobase/include/row0upd.ic#L136-L164)；`row_upd_rec_in_place` [row0upd.cc L469-535](storage/innobase/row/row0upd.cc#L469-L535) |
| [row0row.ic](storage/innobase/include/row0row.ic) | 读取记录上的 `DB_TRX_ID` / `DB_ROLL_PTR` | `row_get_rec_trx_id` / `row_get_rec_roll_ptr` [L59-91](storage/innobase/include/row0row.ic#L59-L91) |
| [data0type.h](storage/innobase/include/data0type.h) / [dict0dict.cc](storage/innobase/dict/dict0dict.cc) / [row0ins.cc](storage/innobase/row/row0ins.cc) | 系统列常量、表定义中的系统列、`DB_ROW_ID` 分配 | 长度常量 [data0type.h L173-194](storage/innobase/include/data0type.h#L173-L194)；系统列添加 [dict0dict.cc L1222-1249](storage/innobase/dict/dict0dict.cc#L1222-L1249)；`row_ins_alloc_row_id_step` [row0ins.cc L3499-3517](storage/innobase/row/row0ins.cc#L3499-L3517) |
| [btr0cur.cc](storage/innobase/btr/btr0cur.cc) | 插入/更新/删除标记时写 Undo 并更新隐藏列 | 插入写 insert undo 与 `DB_ROLL_PTR` [L2601-2626](storage/innobase/btr/btr0cur.cc#L2601-L2626)；原地更新 [L3360-3400](storage/innobase/btr/btr0cur.cc#L3360-L3400)；删除标记 [L4309-4347](storage/innobase/btr/btr0cur.cc#L4309-L4347) |
| [lock0lock.cc](storage/innobase/lock/lock0lock.cc) / [page0types.h](storage/innobase/include/page0types.h) / [page0page.ic](storage/innobase/include/page0page.ic) | 聚簇/二级索引记录可见性、页头 `PAGE_MAX_TRX_ID` | `lock_clust_rec_cons_read_sees` [lock0lock.cc L234-261](storage/innobase/lock/lock0lock.cc#L234-L261)；`lock_sec_rec_cons_read_sees` [lock0lock.cc L263-287](storage/innobase/lock/lock0lock.cc#L263-L287)；`PAGE_MAX_TRX_ID` [page0types.h L75-77](storage/innobase/include/page0types.h#L75-L77)；`page_get_max_trx_id`/`page_update_max_trx_id` [page0page.ic L59-91](storage/innobase/include/page0page.ic#L59-L91) |
| [row0purge.cc](storage/innobase/row/row0purge.cc) | Purge 清理 delete-mark 记录与二级索引项 | `row_purge_remove_clust_if_poss_low` [L136-234](storage/innobase/row/row0purge.cc#L136-L234)；`row_purge_remove_clust_if_poss` [L241-259](storage/innobase/row/row0purge.cc#L241-L259)；`row_purge_poss_sec` [L261-300](storage/innobase/row/row0purge.cc#L261-L300)；`row_purge_del_mark` [L657-692](storage/innobase/row/row0purge.cc#L657-L692) |
| [ha_innodb.cc](storage/innobase/handler/ha_innodb.cc) | RC 关视图、`WITH CONSISTENT SNAPSHOT`、SERIALIZABLE、purge lag 参数 | RC 语句结束关视图 [L19229-19232](storage/innobase/handler/ha_innodb.cc#L19229-L19232)；低隔离级别新语句前关视图 [L19817-19824](storage/innobase/handler/ha_innodb.cc#L19817-L19824)；SERIALIZABLE 转 `LOCK_S` [L19145-19149](storage/innobase/handler/ha_innodb.cc#L19145-L19149)；`innobase_start_trx_and_assign_read_view` [L5949-5990](storage/innobase/handler/ha_innodb.cc#L5949-L5990)；`max_purge_lag` / `max_purge_lag_delay` [L22421-22431](storage/innobase/handler/ha_innodb.cc#L22421-L22431) |

---

## 参考

同系列源码整理文档：

1. [庖丁解 InnoDB 之 REDO Log（源码整理版）](/posts/mysql/innodb-redo-log/)（本文的章节结构仿照对象）
2. [庖丁解 InnoDB 之 Undo Log（源码整理版）](/posts/mysql/innodb-undo-log/)（Undo Record 完整布局、History List、Purge 与 Undo Truncate）
3. [庖丁解 InnoDB 之 Lock（源码整理版）](/posts/mysql/innodb-lock/)（next-key lock、record/gap lock、当前读加锁规则）
4. [MySQL 面试问答（源码版）](/posts/mysql/mysql-interview-qa/)（Q2 MVCC / ReadView 的问答版浓缩）

MySQL 官方文档：

5. [MySQL 8.0 Reference Manual: InnoDB Multi-Versioning](https://dev.mysql.com/doc/refman/8.0/en/innodb-multi-versioning.html)
6. [MySQL 8.0 Reference Manual: Consistent Nonlocking Reads](https://dev.mysql.com/doc/refman/8.0/en/innodb-consistent-read.html)
7. [MySQL 8.0 Reference Manual: Transaction Isolation Levels](https://dev.mysql.com/doc/refman/8.0/en/innodb-transaction-isolation-levels.html)
8. [MySQL 8.0 Reference Manual: InnoDB Locking](https://dev.mysql.com/doc/refman/8.0/en/innodb-locking.html)
9. [MySQL Source Code](https://github.com/mysql/mysql-server)

延伸阅读：

10. [浅析数据库并发控制机制](http://catkang.github.io/2018/09/19/concurrency-control.html)
11. [庖丁解InnoDB之REDO LOG](http://catkang.github.io/2020/02/27/mysql-redo.html)
12. [值得收藏，揭秘 MySQL 多版本并发控制实现原理](https://mp.weixin.qq.com/s/OYDfxgzNAOUGFILGk__CBQ)（微信公众号「架构精进之路」，2021-07-17；本文 v2 新增[第 9 章](#9-公众号文章对照与补充)的对照来源）

本文使用的本地源码基线：

- 仓库：`D:\MySQL\mysql-server-trunk\mysql-server-trunk`（`MYSQL_VERSION` = 26.10.0 Innovation，见 [MYSQL_VERSION](MYSQL_VERSION)）
- 主要目录：`storage/innobase/read`、`storage/innobase/trx`、`storage/innobase/row`、`storage/innobase/btr`、`storage/innobase/lock`、`storage/innobase/dict`、`storage/innobase/include`、`storage/innobase/handler`
- 配套文档：[庖丁解 InnoDB 之 Undo Log（源码整理版）](/posts/mysql/innodb-undo-log/)、[庖丁解 InnoDB 之 REDO Log（源码整理版）](/posts/mysql/innodb-redo-log/)、[庖丁解 InnoDB 之 Lock（源码整理版）](/posts/mysql/innodb-lock/)
