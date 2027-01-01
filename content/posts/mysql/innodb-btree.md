---
title: "庖丁解 InnoDB 之 B+Tree（源码整理版）"
date: 2026-12-29T00:19:14+08:00
lastmod: 2026-12-29T00:19:14+08:00
draft: false
categories: ["MySQL"]
tags: ["InnoDB", "B+Tree", "MySQL", "源码"]
series: ["庖丁解 MySQL 源码整理"]
order: 1
ShowToc: false
---
> **文档编号：v3**
>
> 源码基线：MySQL **26.10.0 Innovation** trunk（本仓库 [MYSQL_VERSION:1-7](MYSQL_VERSION#L1-L7)，上一 LTS 为 9.7.0）
>
> 整理骨架：CatKang《庖丁解InnoDB之B+Tree》（2025-03-03，基于 MySQL 8.0，原文：<https://catkang.github.io/2025/03/03/mysql-btree.html>）。本文沿用原文的章节顺序与核心论点，逐节回到本仓库源码重新核对，并补充当前 trunk 的结构体、字段、函数调用链与行号证据；凡与原文（8.0）不一致之处，均在对应小节与[附录 A](#附录-a-版本差异速查)中显式标注。
>
> 阅读约定：
> - 每节开头先给一段**通俗导读**（「一句话理解」「打个比方」），建立直觉后再进入源码细节；赶时间可以先看导读、表格和图。
> - 文内形如 `[btr0cur.cc:618-1698](storage/innobase/btr/btr0cur.cc#L618-L1698)` 的链接指向本仓库源码；行号以当前工作区为准，升级后可能漂移，请以函数名为准。
> - 原文中的配图已缓存到本仓库 `images/mysql-btree/` 目录，并在对应章节以相对路径插入（图片下方标注「原文配图」；图片版权归原作者 CatKang 所有，仅供学习）。
> - 代码块均为源码**节选**，有省略时会显式标注；中文注释为本文添加。
> - Mermaid 图使用统一配色：**蓝** = 入口 / 索引 / 读路径，**橙** = 内部页 / 写路径 / 谨慎路径，**绿** = 叶子页 / 成功 / 快路径，**紫** = 日志 / 辅助结构，**红** = 锁 / 结构变更 / 失败 / 风险，**黄** = 判断分支。
> - 原文有意省略的 AHI（Adaptive Hash Index）、Change Buffer（旧称 Insert Buffer）、R-Tree 索引、BLOB 外部存储、代价估计等，本文同样只在必要处点到为止。
> - 原文的「并发控制」指 **Latch 层**（`index->lock`、`block->lock`，保护 B+Tree 物理结构）；事务隔离层面的 **Lock** 见配套 [Lock 文档](/posts/mysql/innodb-lock/)。MVCC / Redo / Undo / Buffer Pool 分别见 [MySQL 面试问答](/posts/mysql/mysql-interview-qa/)、[REDO 文档](/posts/mysql/innodb-redo-log/)、[Undo 文档](/posts/mysql/innodb-undo-log/)、[Buffer Pool 文档](/posts/mysql/innodb-buffer-pool/)。

| 版本 | 日期 | 变更摘要 |
| --- | --- | --- |
| v1 | 2026-12-24 | 按 CatKang 原文目录重建 B+Tree 专题文档；基于 MySQL 26.10.0 trunk 源码补充 Compact Record/Page 物理格式与字节偏移、`btr_cur_search_to_nth_level` 搜索与 Latch 策略、乐观/悲观增删改、分裂/合并/升降层、MTR 与 `MLOG_MULTI_REC_END`、Extent/XDES/Segment/Inode/FSP 文件组织及 8.0→trunk 差异速查 |
| v2 | 2026-12-27 | 下载原文 19 张配图到 `images/mysql-btree/` 并插入对应章节（图 1-1 ~ 图 6-5），补充图片说明 |
| v3 | 2026-12-27 | 全文章节重写为「通俗导读 + 源码细节」两层结构：每节新增一句话理解 / 类比与章节导读；全部 19 个 Mermaid 图统一配色、分层与图例说明 |

---

## 目录

- [1. B+Tree 理论基础](#1-btree-理论基础)
  - [1.1 为什么磁盘数据库需要 B+Tree](#11-为什么磁盘数据库需要-btree)
  - [1.2 B+Tree 的查找、分裂与合并](#12-btree-的查找分裂与合并)
- [2. InnoDB 中的 B+Tree](#2-innodb-中的-btree)
  - [2.1 基于 B+Tree 的数据维护与访问](#21-基于-btree-的数据维护与访问)
  - [2.2 基于 B+Tree 的并发控制](#22-基于-btree-的并发控制)
  - [2.3 基于 B+Tree 的故障恢复：MTR](#23-基于-btree-的故障恢复mtr)
- [3. B+Tree 的数据组织](#3-btree-的数据组织)
  - [3.1 B+Tree 中的数据项：Record](#31-btree-中的数据项record)
  - [3.2 B+Tree 中的节点：Page](#32-btree-中的节点page)
  - [3.3 从 Page 到 B+Tree：横向链表与纵向指针](#33-从-page-到-btree横向链表与纵向指针)
- [4. B+Tree 的访问](#4-btree-的访问)
  - [4.1 行操作到 B+Tree 操作的转换](#41-行操作到-btree-操作的转换)
  - [4.2 B+Tree 的定位](#42-btree-的定位)
  - [4.3 B+Tree 的修改、插入、删除](#43-btree-的修改插入删除)
  - [4.4 B+Tree 的节点分裂及树高度上升](#44-btree-的节点分裂及树高度上升)
  - [4.5 B+Tree 的节点合并及树高度降低](#45-btree-的节点合并及树高度降低)
- [5. 并发控制](#5-并发控制)
  - [5.1 先乐观再悲观](#51-先乐观再悲观)
  - [5.2 从锁 Tree 到锁 Subtree](#52-从锁-tree-到锁-subtree)
  - [5.3 乐观操作与悲观操作的 Latch 全流程](#53-乐观操作与悲观操作的-latch-全流程)
  - [5.4 这套方案的瓶颈与 PolarDB 的改进](#54-这套方案的瓶颈与-polardb-的改进)
- [6. 文件组织](#6-文件组织)
  - [6.1 Extent 与 XDES](#61-extent-与-xdes)
  - [6.2 Segment 与 Inode Entry](#62-segment-与-inode-entry)
  - [6.3 FSP Header 与全局空间管理](#63-fsp-header-与全局空间管理)
  - [6.4 分配与释放：从 B+Tree 到文件](#64-分配与释放从-btree-到文件)
  - [6.5 一张 IBD 文件的全景图](#65-一张-ibd-文件的全景图)
- [7. 总结](#7-总结)
- [附录 A 版本差异速查](#附录-a-版本差异速查)
- [附录 B 源码索引](#附录-b-源码索引)
- [参考](#参考)

---

## 1. B+Tree 理论基础

> **本章导读**：用大白话搞清楚 B+Tree 是什么、为什么磁盘数据库偏爱它。读完你应该能回答三个问题：为什么 B+Tree 比二叉树"矮"？为什么范围查询顺着叶子链表走就行？为什么只有根节点分裂才会让树长高？

### 1.1 为什么磁盘数据库需要 B+Tree

先记住一个生活场景：**数据放在"远处的仓库"（磁盘）里，CPU 必须先把它搬到"手边的书架"（内存）才能用**，而跑一趟仓库比在书架翻书慢成千上万倍。数据库索引要解决的核心问题，就是**让一次查找少跑几趟仓库**。

**打个比方**：如果索引是一棵每个节点只分两叉的二叉树，就像每层只告诉你"往左还是往右"的门牌，找一条记录要问几十次路；B+Tree 则像一个"超级目录柜"——每个抽屉（节点）里排着几百个标签（Key），看一次抽屉就能排除一大片，问路次数（树高）自然就少了。

对 MySQL 这类磁盘数据库而言，数据以 Page 为单位存放在磁盘表空间中。当要访问的数据不在内存中时，就必须先从磁盘读入 Buffer Pool（见 [Buffer Pool 文档](/posts/mysql/innodb-buffer-pool/)）。内存与磁盘的访问速度相差数个数量级，因此作为磁盘数据库的索引，**能不能有效降低从磁盘加载数据的次数**就变得至关重要。

1970 年代初，Rudolf Bayer 与 E. M. McCreight 提出 BTree（《Organization and Maintenance of Large Ordered Indices》，正式发表于 1972 年，见[参考](#参考) [1]），随后演化出了 B+Tree。与二叉搜索树、平衡二叉树相比，B/B+Tree 采用了**多叉树**结构：一个节点内可容纳大量有序 Key，从而显著降低数据的访问深度；B+Tree 更进一步，规定**所有数据只存在于叶子节点，非叶子节点只记录 Key 与子节点指针**，最大程度地压缩了索引的高度。索引结构越扁平，一次查找需要读取的 Page 就越少，性能也就越好。因此包括 MySQL 在内的主流磁盘数据库都采用 B+Tree 作为索引数据结构。

InnoDB 源码对树高也设有硬上限：`BTR_MAX_LEVELS = 100`（[btr0btr.h:52-59](storage/innobase/include/btr0btr.h#L52-L59)）。`btr_cur_search_to_nth_level()` 在栈上用定长数组 `tree_blocks[BTR_MAX_LEVELS]` 保存搜索路径（[btr0cur.cc:668-671](storage/innobase/btr/btr0cur.cc#L668-L671)），超过该深度的树会触发断言失败而不是静默越界。

```mermaid
flowchart TD
    classDef root fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef internal fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100
    classDef leaf fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20

    R["根页 · level=2<br/>Key: 20 | 40"]:::root
    A["内部页 · level=1<br/>Key: 5 | 12"]:::internal
    B["内部页 · level=1<br/>Key: 25 | 33"]:::internal
    C["内部页 · level=1<br/>Key: 45 | 55"]:::internal
    L1["叶子页 · level=0<br/>5 · 8 · 12"]:::leaf
    L2["叶子页<br/>15 · 18"]:::leaf
    L3["叶子页<br/>25 · 30 · 33"]:::leaf
    L4["叶子页<br/>45 · 50 · 55"]:::leaf

    R --> A
    R --> B
    R --> C
    A --> L1
    A --> L2
    B --> L3
    C --> L4
    L1 <-->|"FIL_PAGE_NEXT / PREV"| L2
    L2 <--> L3
    L3 <--> L4
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

![一个简单的 B+Tree 示例](/images/mysql-btree/btree.jpg)

*图 1-1 一个简单的 B+Tree 示例（原文配图，来源：CatKang《庖丁解InnoDB之B+Tree》）*

### 1.2 B+Tree 的查找、分裂与合并

**一句话理解**：B+Tree 是一棵"矮胖"的树——一个节点塞很多 Key（胖），所以树很矮；所有数据都放在最底层的叶子节点，叶子之间手拉手（双向链表），范围扫描顺着走就行。

可以把 B+Tree 的规则拆成三件事来记：**节点内有序、按 Key 区间分叉、叶子横向串联**。

- **节点内的 Key 与指针**：B+Tree 的每个节点包含一组有序 Key；介于两个连续 Key `[key, key+1)` 之间的是指向一棵子树的指针，该子树包含所有取值落在 `[key, key+1)` 的记录。
- **定位过程**：对 B+Tree 内容的填、删、改、查都要先定位元素——从根节点出发，在每一层节点内通过 Key 比较找到下一层节点号，直到叶子节点。若树高为 `h`、扇出为 `f`，查找代价约为 `O(log_f N)`；`f` 通常可达数百，因此 InnoDB 的 B+Tree 在实际数据量下高度通常只有 2~4 层。
- **叶子链表**：为方便范围扫描（range scan），同一层的叶子节点通过**右向指针**串联在一起（InnoDB 中是双向的 `FIL_PAGE_NEXT` / `FIL_PAGE_PREV`，见 [3.3](#33-从-page-到-btree横向链表与纵向指针)）。

当叶子节点中的记录已满时，新的插入会触发**节点分裂**：创建新页面，把被分裂页上半部分的记录迁到新节点，并把「指向新节点的指针 + 对应的边界 Key」插入到父亲节点中；这次对父节点的插入同样可能导致父节点分裂，进而继续向上传导。与之对应，从 B+Tree 删除数据后，当叶子节点容量低于某个阈值（如一半）时，会触发相邻节点的**合并**，同时需要从父节点中删除对应的 Key 与指针，因此合并也可能向更上层传导。

由于所有分裂和合并都是从叶子节点发起并向上传导的，**只有根节点的分裂和合并会造成树高变化**。这保证了从 Root 到任意叶子的路径长度完全相同，从而保证查找、插入、删除的复杂度都是 `O(log N)`。InnoDB 中分裂/合并的阈值与具体实现分别见 [4.4](#44-btree-的节点分裂及树高度上升) 与 [4.5](#45-btree-的节点合并及树高度降低)。

![B+Tree 节点分裂：插入 Key 153 导致叶子 L 分裂为 L 与 L'](/images/mysql-btree/btree_split.jpg)

*图 1-2 B+Tree 节点分裂示意：插入 153 使已满叶子 L 分裂为 L 与 L'（原文配图）*

```mermaid
flowchart LR
    classDef parent fill:#FFF3E0,stroke:#EF6C00,stroke-width:1.5px,color:#E65100
    classDef leaf fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    classDef newleaf fill:#E8F5E9,stroke:#2E7D32,stroke-width:2px,stroke-dasharray:4 2,color:#1B5E20
    classDef key fill:#FFFDE7,stroke:#F9A825,color:#795548

    subgraph BEFORE["分裂前：叶子 L 已满"]
        P0["父节点 P<br/>..., 156, ..."]:::parent
        L0["叶子 L（已满）<br/>..., 140, 148, 156, 160, ..."]:::leaf
        K["待插入 Key = 153"]:::key
        P0 --> L0
        K -.->|"触发分裂"| L0
    end

    subgraph AFTER["分裂后：L 拆成 L 与 L'"]
        P1["父节点 P<br/>..., 153, 156, ..."]:::parent
        L1["叶子 L<br/>..., 140, 148, 153"]:::leaf
        L2["叶子 L'（新页）<br/>156, 160, ..."]:::newleaf
        P1 --> L1
        P1 --> L2
        L1 <-->|"NEXT / PREV"| L2
    end

    BEFORE ==> AFTER
    style BEFORE fill:#FFF8E1,stroke:#FFB300,color:#5D4037
    style AFTER fill:#F1F8E9,stroke:#9CCC65,color:#33691E
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

---

## 2. InnoDB 中的 B+Tree

> **本章导读**：如果说 B+Tree 是 InnoDB 的"数据骨架"，那么索引访问、并发控制、故障恢复三件大事都挂在这副骨架上。本章按原文顺序讲清三件事：**数据怎么靠它组织和查找**、**并发读写怎么不打架**、**崩溃后结构怎么恢复到自洽状态**。

InnoDB 中每一张表（以及每一个二级索引）的数据都由一棵 B+Tree 维护。B+Tree 处于 InnoDB 最核心的位置：对行数据的索引访问、事务并发的 **Lock**、保护物理结构的 **Latch**、结构变更的原子恢复（**MTR**）以及页面空间的 **Extent/Segment** 管理，最终都围绕这棵树展开。本章先按原文的顺序介绍 B+Tree 在 InnoDB 的三个角色：数据维护与访问、并发控制、故障恢复。

### 2.1 基于 B+Tree 的数据维护与访问

**一句话理解**：**聚簇索引**就是"按主键排好序的整张表"——行数据本身就长在它的叶子里；**二级索引**像书后的"关键词索引"，只告诉你主键是什么，想知道其他列还得翻回正文——这就是**回表**。

InnoDB 中每张表都会维护一棵包含所有数据的 B+Tree，称为**聚簇索引（Clustered Index）**。通常它的 Key 就是这张表的主键字段（需要保证唯一且非空），而 Value 就是完整的行数据。也就是说，表中所有完整的行记录都按主键 Key 有序地维护在聚簇索引这棵 B+Tree 中——这也是为什么**选择一个有意义、不会频繁更新的主键字段**是有好处的。如果没有显式主键，InnoDB 会生成一个 6 字节的隐藏行号 `DATA_ROW_ID` 作为 Key（[data0type.h:173-194](storage/innobase/include/data0type.h#L173-L194)）。

除此之外，为了加速访问，通常会在表上创建一个或多个**二级索引（Secondary Index）**，每个二级索引也对应一棵 B+Tree：Key 是索引字段（并自动追加主键列以保证唯一），Value 是对应的聚簇索引 Key（即主键值）。通过二级索引找到记录后，如果需要更多字段信息，就要用获取到的主键 Key 再回到聚簇索引的 B+Tree 上做一次查找——这就是常说的**回表**。`row_build_index_entry_low()`（[row0row.cc:58-62](storage/innobase/row/row0row.cc#L58-L62)）负责按 `dict_index_t` 的字段定义，把一行数据构造成对应索引的索引项。

![一张 MySQL 表对应的数据结构：聚簇索引与多个二级索引 B+Tree](/images/mysql-btree/index.png)

*图 2-1 一张 MySQL 表对应的数据结构：一个聚簇索引 B+Tree + 多个二级索引 B+Tree（原文配图）*

```mermaid
flowchart TB
    classDef cluster fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef secondary fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    classDef query fill:#FFF3E0,stroke:#EF6C00,color:#E65100

    subgraph TABLE["一张 InnoDB 表"]
        CI["聚簇索引 B+Tree<br/>Key = 主键 · Value = 整行数据<br/>（含 trx_id / roll_ptr）"]:::cluster
        S1["二级索引 idx_a B+Tree<br/>Key = (a, PK) · Value = PK"]:::secondary
        S2["二级索引 idx_b B+Tree<br/>Key = (b, PK) · Value = PK"]:::secondary
    end
    Q1["按 idx_a 查找"]:::query
    Q2["按主键查找"]:::query
    Q1 --> S1
    S1 -->|"拿到 PK，回表"| CI
    Q2 --> CI
    style TABLE fill:#FAFAFA,stroke:#90A4AE,color:#263238
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

InnoDB 用数据字典结构 **`dict_index_t`** 向 B+Tree 层传递全部索引元信息（[dict0mem.h:1064-1093](storage/innobase/include/dict0mem.h#L1064-L1093)、[dict0mem.h:1245-1246](storage/innobase/include/dict0mem.h#L1245-L1246)）：

```cpp
// [dict0mem.h:1069-1093] 节选（有省略）：B+Tree 的「身份证」
struct dict_index_t {
  space_index_t id;              // 索引 id：写入每个页面的 PAGE_INDEX_ID
  ...
  dict_table_t *table;           // 所属表
  unsigned space : 32;           // 所在表空间 id（表空间的 IBD 文件）
  unsigned page : 32;            // B+Tree 根页号（dict_index_get_page）
  /** 页数据量低于该百分比（默认 50）时，删除后尝试与兄弟合并 */
  unsigned merge_threshold : 6;
  ...
  /** read-write lock protecting the upper levels of the index tree */
  rw_lock_t lock;                // [dict0mem.h:1245-1246] 保护索引树的 Latch
};
```

访问器 `dict_index_get_space()` / `dict_index_get_page()` / `dict_index_get_lock()` 只是返回上述字段（[dict0dict.ic:646-688](storage/innobase/include/dict0dict.ic#L646-L688)）。因此 **`(space, page)` 唯一定位一棵 B+Tree 的根页**；根页所在表空间由 `space` 指定（通常是开启 `innodb_file_per_table` 后的独立 `.ibd` 文件，见第 6 章），而 `index->id` 会写进每个索引页的 `PAGE_INDEX_ID` 供页归属校验。

对 MySQL 数据库的增删改查请求，会在 Server 层经过优化器的代价估算，选择看起来最优的索引生成执行计划，最终转化为对相应 B+Tree 的访问。以 SELECT 为例，InnoDB 行层入口是 `row_search_mvcc()`（[row0sel.cc:4437](storage/innobase/row/row0sel.cc#L4437)）；它通过持久游标 `btr_pcur_t`（`open_no_init()`，[btr0pcur.h:157-159](storage/innobase/include/btr0pcur.h#L157-L159)）打开索引，后者调用 `btr_cur_search_to_nth_level()` 从根页一路沿着 B+Tree 下降（[btr0pcur.h:518-545](storage/innobase/include/btr0pcur.h#L518-L545)）。这个过程中访问到的 Page 如果不在 Buffer Pool，需要通过 `buf_page_get_gen()` 先从磁盘加载到 Buffer Pool（[btr0cur.cc:954-960](storage/innobase/btr/btr0cur.cc#L954-L960)），直到找到需要访问的 Record 所在的叶子 Page 并对其操作。以 INSERT 为例，入口是 `row_ins_clust_index_entry_low()` / `row_ins_sec_index_entry_low()`（[row0ins.cc:2398](storage/innobase/row/row0ins.cc#L2398)、[row0ins.cc:2826](storage/innobase/row/row0ins.cc#L2826)），内部同样先定位叶子页，再调用 `btr_cur_optimistic_insert()` / `btr_cur_pessimistic_insert()` 等写接口。

```mermaid
flowchart TD
    classDef app fill:#E3F2FD,stroke:#1565C0,color:#0D47A1
    classDef row fill:#FFF3E0,stroke:#EF6C00,color:#E65100
    classDef tree fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20
    classDef decision fill:#FFFDE7,stroke:#F9A825,color:#795548
    classDef io fill:#F3E5F5,stroke:#6A1B9A,color:#4A148C

    SQL["SQL 请求<br/>SELECT / INSERT / UPDATE / DELETE"]:::app
    SRV["Server 层<br/>优化器选索引、生成执行计划"]:::app
    ROW["InnoDB 行层<br/>row_search_mvcc / row_ins_* / row_upd_*"]:::row
    CUR["游标<br/>btr_pcur_t / btr_cur_t"]:::row
    SEARCH["btr_cur_search_to_nth_level()<br/>从 dict_index_t::page（根页）向下"]:::tree
    GET["对每层 Page 调用 buf_page_get_gen()"]:::tree
    BP{"Page 在 Buffer Pool？"}:::decision
    IO["从 IBD 文件读入 Page<br/>放进 Buffer Pool"]:::io
    DESC["page_cur_search_with_match()<br/>页内二分 + 线性查找，选下一层子页"]:::tree
    LEAF{"到达叶子页（level=0）？"}:::decision
    OP["定位到 Record<br/>读取 / 加锁 / 乐观或悲观写入"]:::app

    SQL --> SRV --> ROW --> CUR --> SEARCH --> GET --> BP
    BP -- "不在：读盘" --> IO --> DESC
    BP -- "在内存" --> DESC
    DESC --> LEAF
    LEAF -- "还没到，继续下降" --> SEARCH
    LEAF -- "到了" --> OP
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

### 2.2 基于 B+Tree 的并发控制

**一句话理解**：InnoDB 管并发靠两套工具——**MVCC** 让读操作看"历史快照"，不和写互相堵；**Lock** 让写操作排队，保证隔离性。删除也不是立刻擦掉，而是先贴一个"已删除"的小标签（Ghost Record），真正清理交给后台。

**打个比方**：每行记录都带着一张"最近是谁改的、上一版在哪"的小纸条（`DATA_TRX_ID` / `DATA_ROLL_PTR`）。读的时候拿它和手里的"快照名单"（ReadView）一比对，就知道该看当前版本还是顺着纸条去 Undo Log 翻旧版本。

数据库的并发控制是为了保证事务之间的隔离性而设置的访问机制。InnoDB 采用 **Lock + MVCC** 的方式：用 MVCC 来避免读写冲突，但在写写之间采用悲观的 **Lock** 方式并发控制（隔离级别、Record/Gap/Next-Key Lock、隐式锁等完整内容见 [Lock 文档](/posts/mysql/innodb-lock/)，MVCC 与 ReadView 见 [MySQL 面试问答](/posts/mysql/mysql-interview-qa/)）。

**MVCC 依赖 Undo Log 实现**（[Undo 文档](/posts/mysql/innodb-undo-log/)）：在聚簇索引记录上，除了用户数据外，还会记录隐藏的系统字段——最近修改它的事务 ID（`DATA_TRX_ID`，6 字节）以及指向历史版本的 `DATA_ROLL_PTR`（7 字节，Undo Log 中的行版本地址）。快照读根据隔离级别持有 `ReadView`，用聚簇索引上的事务 ID 与 `ReadView` 中记录的活跃事务状态对比，判断当前版本是否可见；不可见就沿着 `DATA_ROLL_PTR` 去 Undo Log 中寻找可见的历史版本。

```cpp
// [data0type.h:173-194] 节选：系统列的定义
/** row id: a 48-bit integer */
constexpr uint32_t DATA_ROW_ID = 0;
constexpr uint32_t DATA_ROW_ID_LEN = 6;
/** Transaction id: 6 bytes */
constexpr size_t DATA_TRX_ID = 1;
constexpr size_t DATA_TRX_ID_LEN = 6;
/** Rollback data pointer: 7 bytes */
constexpr size_t DATA_ROLL_PTR = 2;
constexpr size_t DATA_ROLL_PTR_LEN = 7;
/** number of system columns defined above */
constexpr uint32_t DATA_N_SYS_COLS = 3;
```

需要特别注意的是，**在 InnoDB 的实现中，只有聚簇索引 B+Tree 的记录中包含事务 ID 和 Roll Ptr**；这也导致二级索引上的可见性判断都必须回表到聚簇索引来满足（比如通过二级索引的查询、二级索引上的隐式锁判断、二级索引的 Purge 等场景都有额外开销）。作为补偿，二级索引的**页头**维护了一个 `PAGE_MAX_TRX_ID` 字段（[page0types.h:75-77](storage/innobase/include/page0types.h#L75-L77)），记录「可能修改过该页记录的最大事务 ID」，供优化判断使用。

![B+Tree 上的 MVCC：聚簇索引记录携带 trx id 与 roll ptr，二级索引回表](/images/mysql-btree/index_mvcc.png)

*图 2-2 B+Tree 上的 MVCC：聚簇索引记录携带 trx_id / roll_ptr，二级索引通过回表判断可见性（原文配图）*

```mermaid
flowchart LR
    classDef cluster fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef secondary fill:#E8F5E9,stroke:#2E7D32,stroke-width:1.5px,color:#1B5E20
    classDef undo fill:#F3E5F5,stroke:#6A1B9A,color:#4A148C

    subgraph CL["聚簇索引叶子页（带 MVCC 信息）"]
        R1["Record：主键 + 行数据<br/>DATA_TRX_ID + DATA_ROLL_PTR"]:::cluster
    end
    subgraph SEC["二级索引叶子页（无 trx_id / roll_ptr）"]
        S1["Record：二级索引列 + 主键<br/>页头：PAGE_MAX_TRX_ID"]:::secondary
    end
    subgraph UNDO["Undo Log 历史版本链"]
        U1["旧版本（trx_id = T1）"]:::undo
        U2["更旧版本 ..."]:::undo
        U1 --> U2
    end
    S1 -->|"拿到主键，回表"| R1
    R1 -.->|"DATA_ROLL_PTR 找历史版本"| U1
    style CL fill:#E3F2FD,stroke:#90CAF9,color:#0D47A1
    style SEC fill:#E8F5E9,stroke:#A5D6A7,color:#1B5E20
    style UNDO fill:#F3E5F5,stroke:#CE93D8,color:#4A148C
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

对于 **Lock 的实现**：从《B+树数据库加锁历史》的脉络来看，基于 B+Tree 的并发控制一直遵循着**降低锁粒度**的方向，直到 ARIES/KVL 把逻辑内容与物理内容分离，由 **Lock** 和 **Latch** 分别保护，并给出了较完善的 Record Lock 算法，基本形成了现代 B+Tree 数据库的通用解法，InnoDB 就是其中之一。InnoDB 维护了专门的 Lock Manager 处理事务之间的加锁、阻塞、死锁检测等；**Lock 的加锁对象可以简单理解为聚簇索引或二级索引 B+Tree 叶子节点上某个 Key 的物理位置**——在 InnoDB 中就是「页内 Heap 编号」`heap_no`（`REC_NEW_HEAP_NO`，见 [rec.h:85-89](storage/innobase/rem/rec.h#L85-L89)），因此加锁前必须先 B+Tree 定位。另外，InnoDB 采用 Ghost Record（Delete Mark）实现：所有删除操作只对记录设置 `REC_INFO_DELETED_FLAG` 标记（[rec.h:147-149](storage/innobase/rem/rec.h#L147-L149)），真正的物理删除推迟到后台 Undo Purge 中进行。这样 Delete 操作就转换成了记录的**原地 Update**，减少了对区间 Lock 的需要。设置/清除删除位的入口是 `btr_cur_del_mark_set_clust_rec()`（[btr0cur.cc:4274-4350](storage/innobase/btr/btr0cur.cc#L4274-L4350)）和 `btr_cur_del_mark_set_sec_rec()`（[btr0cur.cc:4419-4455](storage/innobase/btr/btr0cur.cc#L4419-L4455)），底层使用 `btr_rec_set_deleted_flag()`（[btr0cur.ic:164-173](storage/innobase/include/btr0cur.ic#L164-L173)）。

另外，依照 ARIES/KVL 的设计，InnoDB 采用 **Latch 来保护 B+Tree 本身物理结构**在多线程访问下的正确性：比如正在修改的 Page 不应该被其他线程看到，又比如一次分裂操作的中间状态不应该被其他线程看到。InnoDB 中的 Latch 主要是两把 `rw_lock_t`：保护整棵树结构的 **`index->lock`**（`dict_index_t::lock`，[dict0mem.h:1245-1246](storage/innobase/include/dict0mem.h#L1245-L1246)）与保护每个节点的 **`block->lock`**（`buf_block_t::lock`，`BPageLock`，[buf0buf.h:1759-1769](storage/innobase/include/buf0buf.h#L1759-L1769)）。这两把「名字叫 lock」的锁与事务隔离层面的 Lock 无关，具体机制见本文[第 5 章](#5-并发控制)。

### 2.3 基于 B+Tree 的故障恢复：MTR

**一句话理解**：一次页分裂往往要同时改好几个页（比如 S 拆成 S 和 S'，还要改父页 P 和兄弟页 N）。如果崩溃时只写了一半，树就烂了。InnoDB 用 **MTR（Mini-Transaction）** 把"这一小撮页修改"打成一个**原子包裹**：包裹里的 Redo 末尾盖上 `MLOG_MULTI_REC_END` 的章；恢复时**只认完整包裹**，半截的直接丢。

**打个比方**：就像寄快递时把几件小物品装进一个箱子、贴一张封箱单；快递员（恢复流程）看到封箱单才整箱签收，箱子破了或没封口就不收。

与并发控制类似，InnoDB 在故障恢复上也区分了逻辑与物理两层。**逻辑层**的故障恢复需要保证：发生故障重启后，已提交的事务依然存在，未提交事务的任何修改都不存在，即 ACID 中的 Durability 与 Failure Atomicity——这一点靠 Redo 和 Undo Log 实现（见 [REDO 文档](/posts/mysql/innodb-redo-log/)、[Undo 文档](/posts/mysql/innodb-undo-log/)）。这里关注的是与 B+Tree 更相关的**物理层**故障恢复：如何保证重启后 B+Tree 恢复到正确、自洽的位置，而不是停留在某个树结构变更的**中间状态**。

InnoDB 中有一个关键的数据结构 **Mini-Transaction（MTR，简称 mtr）**，即原文所引《B+树数据库故障恢复概述》中 System Transaction 的实现。针对 B+Tree 结构变更（节点分裂、合并、根页升高/降低）的操作，往往涉及多个兄弟节点及其祖先节点的修改。一个 mtr 会：

1. 在私有的 memo 栈中记录所需的 Page FIX 与 Latch（以及 `index->lock`）；
2. 把对各个页面的修改产生的 Redo Record 依次追加到**私有的 Redo Buffer**（`m_log`）；
3. 等所有修改都完成后才进入 Commit 阶段：在 `mtr_t::Command::prepare_write()` 中，如果这组 Redo 只有 1 条，就给首条打上 `MLOG_SINGLE_REC_FLAG`；如果有多条，就在末尾追加一个 `MLOG_MULTI_REC_END` 特殊类型的日志（[mtr0mtr.cc:673-713](storage/innobase/mtr/mtr0mtr.cc#L673-L713)）；
4. `Command::write()` 把这组连续的 Redo 交给全局日志写入路径（`ib::redo::handler->write_mtr()`，[mtr0mtr.cc:715-764](storage/innobase/mtr/mtr0mtr.cc#L715-L764)），随后登记脏页并释放 Latch（[mtr0mtr.cc:779-800](storage/innobase/mtr/mtr0mtr.cc#L779-L800)）。

```cpp
// [mtr0mtr.cc:673-713] 节选（有省略）：mtr 提交前给私有 redo 打「边界标记」
bool mtr_t::Command::prepare_write() {
  ...
  const auto n_recs = m_impl->m_n_log_recs;
  ...
  if (n_recs <= 1) {
    /* Flag the single log record as the only record in this mini-transaction. */
    *m_impl->m_log.front()->begin() |= MLOG_SINGLE_REC_FLAG;   // 单条 redo：首字节打标记
  } else {
    /* Because this mini-transaction comprises multiple log records,
       append MLOG_MULTI_REC_END at the end. */
    mlog_catenate_ulint(&m_impl->m_log, MLOG_MULTI_REC_END, MLOG_1BYTE); // 多条 redo：追加结束标记
  }
  return true;
}
```

原文的示意图给出了一个典型例子：Page `S` 分裂成 `S` 和 `S'` 的过程同时造成了父节点 `P`、兄弟节点 `N` 的修改，这些修改对应的操作被记录在**同一段连续的 Redo 日志**中，并以 `MLOG_MULTI_REC_END` 收尾。在崩溃重启时，Redo 解析过程只有在看到 `MLOG_SINGLE_REC_FLAG`（单条记录的 mtr）或 `MLOG_MULTI_REC_END` 时，才认为这段 Redo 是一个**完整的 mtr**；否则该 mtr 的所有 redo 都不能被重放。这保证了 B+Tree 结构变更引起的多页修改「要么都存在、要么都不存在」。

![B+Tree 结构变更对应的连续 Redo：S 分裂为 S 与 S'，父节点 P 与兄弟节点 N 同时被修改](/images/mysql-btree/index_recovery.png)

*图 2-3 B+Tree 结构变更的故障恢复：S 分裂为 S 与 S'，父节点 P、兄弟节点 N 的修改记录在一段连续 Redo 中（原文配图）*

trunk 中这套解析逻辑由 `ib::redo::Redo_applier::Impl::parse_mtr()` 实现（[log0redo.cc:81-119](storage/innobase/log/log0redo.cc#L81-L119)），解析成功得到 `ib::redo::Mtr_view`：

```cpp
// [log0redo.cc:81-119] 节选（有省略）
[[nodiscard]] Parse_result<Mtr_view> parse_mtr(std::span<const uint8_t> buffer) {
  Mtr_view mtr;
  size_t pos = 0;
  while (!buffer.empty()) {
    bool single_rec = buffer[0] & MLOG_SINGLE_REC_FLAG;
    if (single_rec && !mtr.empty()) {
      return ut::Unexpected(Parse_error{Parse_error::Corrupted}.with_pos(pos));
    }
    auto record = parse_record(buffer);
    if (!record) {
      return ut::Unexpected(record.error().with_pos(pos));
    }
    const int rec_type = record->type();
    const size_t rec_size = record->size();
    mtr.add_record(std::move(*record));
    if (single_rec || rec_type == MLOG_MULTI_REC_END) {
      return mtr;        // 单条标记或 MLOG_MULTI_REC_END：一个完整的 mtr
    }
    buffer = buffer.subspan(rec_size);
    pos += rec_size;
  }
  return ut::Unexpected(Parse_error{Parse_error::Incomplete}.with_pos(pos)); // 缓冲区内不完整
}
```

恢复主循环 `recv_parse_and_apply_log_recs()`（[log0recv.cc:2081-2117](storage/innobase/log/log0recv.cc#L2081-L2117)）只有当 `parse_buffer()` 返回完整的 `Mtr_view` 时，才会调用 `process_mtr_and_possibly_apply_records()`（[log0recv.cc:2043-2072](storage/innobase/log/log0recv.cc#L2043-L2072)）推进 `recovered_lsn` / `recovered_offset`；若返回 `Incomplete`（例如崩溃导致最后一个 mtr 只写了一半），循环直接 `return DB_SUCCESS` 停在上一组完整 mtr 的边界（[log0recv.cc:2086-2093](storage/innobase/log/log0recv.cc#L2086-L2093)），半截 mtr 里的页记录不会被加入恢复哈希表。`process_mtr()`（[log0recv.cc:1936-1990](storage/innobase/log/log0recv.cc#L1936-L1990)）在遍历 `Mtr_view` 时遇到 `Kind::Aux` 的 `MLOG_MULTI_REC_END` 即确认多记录 mtr 结束；页级记录则通过 `recv_process_page_record()` 加入恢复哈希表，稍后按页应用。

```mermaid
%%{init: {"theme":"base","themeVariables":{"actorBkg":"#E3F2FD","actorBorder":"#1565C0","actorTextColor":"#0D47A1","signalColor":"#37474F","signalTextColor":"#263238","noteBkgColor":"#FFF8E1","noteBorderColor":"#F9A825","noteTextColor":"#5D4037","activationBkgColor":"#E8F5E9","activationBorderColor":"#2E7D32"}}}%%
sequenceDiagram
    autonumber
    participant T as 执行线程
    participant P as Buffer Pool 页
    participant L as 私有 Redo Buffer m_log
    participant G as 全局 Redo Log

    rect rgb(227, 242, 253)
    Note over T,P: 阶段一：加 Latch、改多个页（S / S' / P / N）
    T->>P: 逐页加 Latch（记在 m_memo），修改记录
    end

    rect rgb(255, 243, 224)
    Note over T,L: 阶段二：每次修改先写进私有 Redo Buffer
    T->>L: 每条 Redo Record 追加到 m_log
    T->>L: commit：单条 → 首字节置 MLOG_SINGLE_REC_FLAG<br/>多条 → 末尾追加 MLOG_MULTI_REC_END
    end

    rect rgb(232, 245, 233)
    Note over T,G: 阶段三：打包写入全局日志，再放开锁
    T->>G: write_mtr()：这一组 Redo 连续写入 Redo Log
    T->>P: 登记脏页到 Flush List，释放 Latch 与 FIX
    end
```

```mermaid
flowchart TD
    classDef step fill:#E3F2FD,stroke:#1565C0,color:#0D47A1
    classDef decision fill:#FFFDE7,stroke:#F9A825,color:#795548
    classDef ok fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20
    classDef bad fill:#FFEBEE,stroke:#C62828,color:#B71C1C

    A["扫描 Redo 日志缓冲区"]:::step --> B["parse_mtr()<br/>逐条解析 Record_view，攒成 Mtr_view"]:::step
    B --> C{"首条带 MLOG_SINGLE_REC_FLAG<br/>或遇到 MLOG_MULTI_REC_END？"}:::decision
    C -- "否，且缓冲区已解析完" --> D["Parse_error::Incomplete<br/>丢弃半截 mtr：recovered_lsn 停在上一组边界"]:::bad
    C -- "是" --> E["得到完整 Mtr_view"]:::ok
    E --> F["process_mtr()<br/>页级 Redo 加入恢复哈希表"]:::step
    F --> G["推进 recovered_lsn / recovered_offset<br/>稍后按页应用这组完整重做"]:::ok
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

> 与原文的对照：原文描述的是 8.0 的 Redo Parse 流程（在解析阶段直接识别 `MLOG_MULTI_REC_END`）；trunk 将 Redo 解析重构为 `ib::redo::Mtr_view` / `parse_mtr()`，但「单条标记 / 多条结束标记 → 才构成完整 mtr」的语义完全一致，详见[附录 A](#附录-a-版本差异速查)。

## 3. B+Tree 的数据组织

> **本章导读**：这一章回答"B+Tree 里的数据到底长什么样"。镜头从近到远推三次：先看**一行数据**怎么变成一条 **Record**（3.1），再看很多 Record 怎么挤进一个 16KB 的 **Page**（3.2），最后看 Page 怎么连成一棵树（3.3）。

B+Tree 本身是很基础的数据结构，学术讨论时为了简化，树上维护的数据项通常限定为定长的 Key/Value，这使得访问以及判断是否需要分裂/合并都非常容易。但对面向现实需求的存储引擎 InnoDB 来说，这显然不够；再加上前面讲到的并发控制、故障恢复的需要，InnoDB 中 B+Tree 的数据组织会复杂不少。本章按「Record → Page → 整棵树」从小到大的顺序展开。

### 3.1 B+Tree 中的数据项：Record

**一句话理解**：一条 Record 就是"一串带小票头的字节"。小票头（5 字节记录头 + 变长列长度数组 + NULL 位图）写明了这条记录有多长、哪些列是 NULL、下一条记录在哪；照着这张"小票"就能把行数据解析出来。

**打个比方**：记录头就像快递单——贴在数据包裹前面，告诉你包裹里几件东西、有没有空件（NULL）、下一站去哪（next 指针）。

当用户创建一张表时，会在 SQL 语句中指定每一行包含哪些列、每列的类型与长度、是否可以为 NULL，这些信息记录在 MySQL 的数据字典（Data Dictionary）中。写入或读取 InnoDB 的 B+Tree 时，这些列与列长信息会通过 `dict_index_t` 传递下来，并以此格式对每一行 Record 做序列化与反序列化。

物理记录 `rec_t` 只是字节数组（[rem0types.h:40-41](storage/innobase/include/rem0types.h#L40-L41)）：

```cpp
/* We define the physical record simply as an array of bytes */
typedef byte rec_t;
```

InnoDB 默认使用 **COMPACT 行格式**（DYNAMIC/COMPRESSED 的记录头与之相同）。`rec` 指向**数据字段的起点**，而记录的额外元信息（extra bytes）存放在 `rec` 之前的低地址处。COMPACT 记录的固定记录头共 **5 字节**（`REC_N_NEW_EXTRA_BYTES = 5`，[rec.h:156-165](storage/innobase/rem/rec.h#L156-L165)），各常量定义见 [rec.h:85-125](storage/innobase/rem/rec.h#L85-L125)：

| 相对 `rec` 的偏移 | 位宽 / 大小 | 字段 | 常量与说明 |
| --- | --- | --- | --- |
| `rec-2 .. rec-1` | 16 bit | next 指针 | `REC_NEXT = 2`；同页下一条记录相对本记录位置的偏移（模 64KB），0 表示链尾（[rem0rec.ic:258-280](storage/innobase/include/rem0rec.ic#L258-L280)） |
| `rec-3` | 低 3 bit | status（记录类型） | `REC_NEW_STATUS = 3`；`REC_STATUS_ORDINARY=0`（叶子用户记录）、`REC_STATUS_NODE_PTR=1`（非叶子节点指针）、`REC_STATUS_INFIMUM=2`、`REC_STATUS_SUPREMUM=3`（[rec.h:180-184](storage/innobase/rem/rec.h#L180-L184)） |
| `rec-4 .. rec-3` | 高 13 bit | heap_no | `REC_NEW_HEAP_NO = 4`，`REC_HEAP_NO_SHIFT = 3`；记录在页内 Heap 中的编号，也是 Lock 加锁对象 |
| `rec-5` | 低 4 bit | n_owned | `REC_NEW_N_OWNED = 5`；本记录作为 Directory Slot 的 owner 时所拥有的记录数（[rec.h:117-120](storage/innobase/rem/rec.h#L117-L120)） |
| `rec-5` | 高 4 bit | info_bits | `REC_NEW_INFO_BITS = 5`；删除标记、最小记录标记、INSTANT/VERSION 标记等（见下表） |
| `rec-6` 起向低地址 | `ceil(n_nullable/8)` 字节 | NULL 位图 | NULL 位图起点 `rec - (REC_N_NEW_EXTRA_BYTES + 1)`；每个可空列 1 bit，置位表示该列为 NULL（[rec.h:1079-1092](storage/innobase/rem/rec.h#L1079-L1092)） |
| 再向低地址 | 每个变长列 1~2 字节 | 变长列长度数组 | `lens = nulls - UT_BITS_IN_BYTES(n_null)`（[rec.h:1150-1151](storage/innobase/rem/rec.h#L1150-L1151)）；长度按逆序存放、读取时 `*lens--`；最大长度 ≤255 的列恒占 1 字节，否则 0~127 占 1 字节、≥128 或外部存储占 2 字节（[rec.h:1307-1334](storage/innobase/rem/rec.h#L1307-L1334)） |
| `rec` 起向高地址 | 各列数据 | 字段数据 | 依次是 Key 字段、Non-Key 字段（聚簇索引还包含系统列） |

> 注：对带 INSTANT ADD/DROP 列或 Row Version 的表，NULL 位图之前还可能有 1 字节的 row version 或 1~2 字节的 instant 字段个数（`rec_init_null_and_len_comp()`，[rec.h:1079-1155](storage/innobase/rem/rec.h#L1079-L1155)），此时 NULL 位图的起点会相应前移。这是 8.0.29+ / trunk 对 INSTANT 语义的扩展，本文不展开，只在[附录 A](#附录-a-版本差异速查)中记录。

4 个 info bits 的取值（[rec.h:142-154](storage/innobase/rem/rec.h#L142-L154)）：

```cpp
// [rec.h:142-154] 节选
/** 非叶子页中「本层最左页」的第一条用户记录：predefined minimum record */
constexpr uint32_t REC_INFO_MIN_REC_FLAG = 0x10UL;
/** Delete Mark：置 1 表示记录已被删除（Ghost Record） */
constexpr uint32_t REC_INFO_DELETED_FLAG = 0x20UL;
/** trunk：该记录带 row version（INSTANT ADD/DROP V2） */
constexpr uint32_t REC_INFO_VERSION_FLAG = 0x40UL;
/** INSTANT ADD COLUMN 之后插入/更新的记录 */
constexpr uint32_t REC_INFO_INSTANT_FLAG = 0x80UL;
```

**记录类型（status）**决定这条 Record 在 B+Tree 中的角色：

- `REC_STATUS_ORDINARY`：叶子页的用户记录；
- `REC_STATUS_NODE_PTR`：非叶子页的节点指针记录（Key 是子页最小记录，最后一个字段是 4 字节子页号 `REC_NODE_PTR_SIZE = 4`，[rec.h:189-190](storage/innobase/rem/rec.h#L189-L190)）；
- `REC_STATUS_INFIMUM` / `REC_STATUS_SUPREMUM`：页内的哨兵记录（见 [3.2](#32-btree-中的节点page)）。

**聚簇索引记录 vs 二级索引记录**是两种不同的字段组成：

```mermaid
flowchart TB
    classDef meta fill:#FFF3E0,stroke:#EF6C00,color:#E65100
    classDef key fill:#E3F2FD,stroke:#1565C0,color:#0D47A1
    classDef val fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20
    classDef sys fill:#F3E5F5,stroke:#6A1B9A,color:#4A148C
    classDef none fill:#ECEFF1,stroke:#90A4AE,color:#455A64

    subgraph CLUST["聚簇索引叶子记录（COMPACT）"]
        direction LR
        L1["变长列长度数组<br/>（逆序）"]:::meta --> N1["NULL 位图"]:::meta --> H1["5B 记录头"]:::meta --> K1["Key：主键列<br/>（无主键时 DATA_ROW_ID）"]:::key --> V1["Non-Key：其余用户列"]:::val --> S1["DATA_TRX_ID 6B<br/>DATA_ROLL_PTR 7B"]:::sys
    end
    subgraph SEC["二级索引叶子记录（COMPACT）"]
        direction LR
        L2["变长列长度数组<br/>（逆序）"]:::meta --> N2["NULL 位图"]:::meta --> H2["5B 记录头"]:::meta --> K2["Key：二级索引列 + 主键列"]:::key --> S2["无 trx_id / roll_ptr"]:::none
    end
    style CLUST fill:#F5FAFF,stroke:#90CAF9,color:#0D47A1
    style SEC fill:#F4FBF5,stroke:#A5D6A7,color:#1B5E20
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

![聚簇索引记录格式](/images/mysql-btree/cluster_record.png)

*图 3-1 聚簇索引记录格式：记录头 + Key + Non-Key + 事务 ID + Roll Ptr（原文配图）*

- **聚簇索引记录**：Key 字段是主键（若是组合主键则有多个 Key 字段）；Non-Key 字段是其余行数据；此外还有 MVCC 所需的隐藏系统列——6 字节的 `DATA_TRX_ID` 与 7 字节的 `DATA_ROLL_PTR`（[data0type.h:173-194](storage/innobase/include/data0type.h#L173-L194)）。无主键表则用 6 字节的 `DATA_ROW_ID` 作为 Key 字段。
- **二级索引记录**：Key 是建表时定义的二级索引列，Value 是对应的主键列（InnoDB 把主键追加到二级索引列之后，保证索引项唯一）。由于二级索引不维护 MVCC 信息，这里**没有**事务 ID 和 Roll Ptr；关于它的事务可见性统一放在页头的 `PAGE_MAX_TRX_ID` 中（见 [2.2](#22-基于-btree-的并发控制)）。

![二级索引记录格式](/images/mysql-btree/secondary_record.png)

*图 3-2 二级索引记录格式：Key 为二级索引列，Value 为主键列，无事务 ID 与 Roll Ptr（原文配图）*

> 原文提到的 REDUNDANT（旧格式）记录头为 6 字节（`REC_N_OLD_EXTRA_BYTES = 6`），其位布局在 [rec.h:38-62](storage/innobase/rem/rec.h#L38-L62) 有完整注释；本文只讨论现在默认的 Compact 格式。

### 3.2 B+Tree 中的节点：Page

**一句话理解**：一个 16KB 的 Page 就像一张格式固定的纸：**正文（用户记录）从开头往下写，页尾从右往左长出一排"小标签"（Page Directory Slots），中间剩下的空白就是空闲空间**。每个小标签负责 4~8 条记录，找记录时先翻标签、再看那几行，就不用从头读到尾。

InnoDB 中 B+Tree 的每一个节点，对应表空间中一个固定大小的 Page，默认 **16KB**（`UNIV_PAGE_SIZE_DEF = 1 << 14`，[univ.i:305-324](storage/innobase/include/univ.i#L305-L324)；支持 4KB~64KB）。一个 Page 中通常维护很多 Record，这些 Record 通过前面介绍的 `next` 指针在页内串成一个**单向链表**。为了逻辑简单，类似于处理链表时常用的「哨兵」技巧，InnoDB 在每个 B+Tree Page 的链表头尾预留了两条固定位置的 System Records：链表头的 **Infimum** 记录与链表尾的 **Supremum** 记录（`PAGE_HEAP_NO_INFIMUM = 0`、`PAGE_HEAP_NO_SUPREMUM = 1`、用户记录 Heap No 从 2 开始，[page0types.h:127-137](storage/innobase/include/page0types.h#L127-L137)）。

一个 B+Tree 页面的完整布局如下（偏移以 16KB 页为例）：

```text
+----------------------------------------------------------------------+ 0
| FIL Header（38B）                                                    |
|   checksum(0) | page_no(4) | PREV(8) | NEXT(12) | LSN(16) | ...       |
+----------------------------------------------------------------------+ 38  = PAGE_HEADER (FIL_PAGE_DATA)
| Index Header（36B）                                                  |
|   N_DIR_SLOTS(0) HEAP_TOP(2) N_HEAP(4) FREE(6) GARBAGE(8)            |
|   LAST_INSERT(10) DIRECTION(12) N_DIRECTION(14) N_RECS(16)           |
|   MAX_TRX_ID(18, 8B) | LEVEL(26) | INDEX_ID(28, 8B)                  |
+----------------------------------------------------------------------+ 74  = PAGE_HEADER + 36
| FSEG Header：PAGE_BTR_SEG_LEAF（10B） | PAGE_BTR_SEG_TOP（10B）       | 仅根页有意义
+----------------------------------------------------------------------+ 94  = PAGE_DATA
| Infimum(99, new-style) | user records ... -->                        |
|                        |    <-- Heap Top（已分配区与空闲区分界）        |
|                        |    <-- 从页尾向上增长的 Page Directory ...    |
+----------------------------------------------------------------------+
|  ... Page Directory Slots（每槽 2B，从页尾向低地址增长）              |
+----------------------------------------------------------------------+ 16384
| 页尾 8B：FIL_PAGE_DATA_END（checksum + LSN）                          |
+----------------------------------------------------------------------+ 16384
```

![B+Tree Page 结构](/images/mysql-btree/page.png)

*图 3-3 B+Tree Page 结构：Record 自上而下增长，Page Directory 自页尾向上增长（原文配图）*

#### 3.2.1 FIL Header（页头 38 字节）

**一句话理解**：这是每个页最外层都有的"通用页眉"，任何类型的 InnoDB 页（索引页、Undo 页、XDES 页……）开头都长这样；对 B+Tree 来说最关键的是 `PREV` / `NEXT` 两个兄弟指针和 `PAGE_TYPE`。

这部分由 FIL 模块定义（[fil0types.h:39-119](storage/innobase/include/fil0types.h#L39-L119)），与 B+Tree 相关的是：

| 偏移 | 大小 | 字段 | 含义 |
| --- | --- | --- | --- |
| 0 | 4B | `FIL_PAGE_SPACE_OR_CHKSUM` | 页校验和 |
| 4 | 4B | `FIL_PAGE_OFFSET` | 页在表空间内的页号 |
| 8 | 4B | `FIL_PAGE_PREV` | 同层「自然前驱」页号；无则为 `FIL_NULL` |
| 12 | 4B | `FIL_PAGE_NEXT` | 同层「自然后继」页号；同一 level 的 B+Tree 索引页按最小用户记录的排序组成双向链表（[fil0types.h:48-61](storage/innobase/include/fil0types.h#L48-L61)） |
| 16 | 8B | `FIL_PAGE_LSN` | 该页最近一次修改日志的结束 LSN |
| 24 | 2B | `FIL_PAGE_TYPE` | 页类型；B+Tree 索引页为 `FIL_PAGE_INDEX = 17855`，另有 `FIL_PAGE_SDI=17853`、`FIL_PAGE_RTREE=17854`、`FSP_HDR=8`、`XDES=9`、`INODE=3` 等（[fil0fil.h:1558-1606](storage/innobase/include/fil0fil.h#L1558-L1606)） |
| 26 | 8B | `FIL_PAGE_FILE_FLUSH_LSN` | 只对系统表空间 Page 0 有意义（文件至少已刷盘到的 LSN 等）；RTREE 页复用为 split sequence number（[fil0types.h:78-102](storage/innobase/include/fil0types.h#L78-L102)） |
| 34 | 4B | `FIL_PAGE_SPACE_ID` | 页所在表空间 id |
| 38 | — | `FIL_PAGE_DATA` | 页内容（后续结构）的起点 |

页尾还有 8 字节 trailer（`FIL_PAGE_DATA_END = 8`）：低 4 字节存 checksum，高 4 字节与 `FIL_PAGE_LSN` 的低 4 字节相同（[fil0types.h:113-119](storage/innobase/include/fil0types.h#L113-L119)）。

#### 3.2.2 Index Header 与 FSEG Header

**一句话理解**：Index Header 是"这张索引页自己的登记表"——记录页里有多少记录、空闲空间从哪开始、页在第几层、属于哪个索引。紧跟在后面的 20 字节 FSEG Header 只有根页才用：它像两根"地址条"，分别告诉你去哪里找"叶子页小金库"和"非叶子页小金库"的账本（详见第 6 章）。

从 `PAGE_HEADER = FIL_PAGE_DATA = 38` 开始，前 **36 字节**是 Index Header（[page0types.h:55-87](storage/innobase/include/page0types.h#L55-L87)）；紧接其后的 **20 字节**是仅在根页有效的两个 FSEG Header（`PAGE_BTR_SEG_LEAF`、`PAGE_BTR_SEG_TOP`，各 10 字节，[page0types.h:88-105](storage/innobase/include/page0types.h#L88-L105)）；因此 `PAGE_DATA = 38 + 36 + 2 × 10 = 94`。下表偏移均相对 `PAGE_HEADER`：

| 相对 `PAGE_HEADER` 偏移 | 大小 | 字段 | 含义 |
| --- | --- | --- | --- |
| — Index Header（0..35） — | | | |
| 0 | 2B | `PAGE_N_DIR_SLOTS` | Page Directory 中的 Slot 个数 |
| 2 | 2B | `PAGE_HEAP_TOP` | 已分配记录堆的顶端（空闲空间的起点）；新 Record 从这里按序分配 |
| 4 | 2B | `PAGE_N_HEAP` | Heap 中的记录总数；**最高位 `0x8000` 为 Compact 页格式标志**（`page_is_comp()`，[page0page.ic:215](storage/innobase/include/page0page.ic#L215)） |
| 6 | 2B | `PAGE_FREE` | 页内空闲记录链表头的页内偏移（已删除但空间尚未回收的 Record） |
| 8 | 2B | `PAGE_GARBAGE` | 空闲链表中被删除记录的字节数总和 |
| 10 | 2B | `PAGE_LAST_INSERT` | 上一次插入的记录位置；用于分裂启发式与顺序插入的快速查找 |
| 12 | 2B | `PAGE_DIRECTION` | 上一次插入的方向：`PAGE_LEFT` / `PAGE_RIGHT` / `PAGE_SAME_REC` / `PAGE_SAME_PAGE` / `PAGE_NO_DIRECTION`（[page0types.h:139-147](storage/innobase/include/page0types.h#L139-L147)） |
| 14 | 2B | `PAGE_N_DIRECTION` | 在该方向上连续插入的条数 |
| 16 | 2B | `PAGE_N_RECS` | 页内用户记录数（不含 Infimum / Supremum） |
| 18 | 8B | `PAGE_MAX_TRX_ID` | 可能修改过该页记录的最大事务 ID；**只在二级索引和 Insert Buffer 树中有定义** |
| 26 | 2B | `PAGE_LEVEL` | 节点在 B+Tree 中的层级，**叶子节点为 0**（`btr_page_get_level()`，[btr0btr.ic:85-98](storage/innobase/include/btr0btr.ic#L85-L98)） |
| 28 | 8B | `PAGE_INDEX_ID` | 页面所属的索引 ID（`btr_page_get_index_id()`，[btr0btr.ic:77-83](storage/innobase/include/btr0btr.ic#L77-L83)） |
| — FSEG Header（36..55，仅根页有效） — | | | |
| 36 | 10B | `PAGE_BTR_SEG_LEAF` | **叶子节点 Segment Header**（仅 B+Tree 根页有效） |
| 46 | 10B | `PAGE_BTR_SEG_TOP` | **非叶子节点 Segment Header**（仅 B+Tree 根页有效） |

其中：

- `PAGE_LEVEL = 0` 表示叶子；`btr_cur_search_to_nth_level()` 在根页读出高度并置 `cursor->tree_height = root_height + 1`（[btr0cur.cc:1100-1105](storage/innobase/btr/btr0cur.cc#L1100-L1105)）。
- `PAGE_LAST_INSERT` / `PAGE_DIRECTION` / `PAGE_N_DIRECTION` 在每次插入成功时更新（`page_cur_insert_rec_low()`，[page0cur.cc:1367-1396](storage/innobase/page/page0cur.cc#L1367-L1396)），既是分裂时的启发式输入（[4.4](#44-btree-的节点分裂及树高度上升)），也服务于 `PAGE_CUR_LE` 的顺序插入快捷查找（[page0cur.cc:375-385](storage/innobase/page/page0cur.cc#L375-L385)）。
- FSEG Header 只有根页有意义，非根页上的这 20 字节是空闲的；这一点在 [6.2](#62-segment-与-inode-entry) 展开。

#### 3.2.3 页内的哨兵记录：Infimum 与 Supremum

**一句话理解**：页内记录是一条单向链表，头尾各放一个"假记录"当哨兵：**Infimum** 永远在最前（比所有 Key 都小），**Supremum** 永远在最后（比所有 Key 都大）。有了它们，插入/查找/删除的代码就不用到处判断"是不是到头了"。

新页由 `page_create_low()` 初始化（[page0page.cc:309-355](storage/innobase/page/page0page.cc#L309-L355)），它把 Compact 页的 `PAGE_N_HEAP` 最高位置 1、`PAGE_HEAP_TOP` 置为 `PAGE_NEW_SUPREMUM_END`，并拷贝两条固定的哨兵记录、在页尾写入两个初始 Directory Slot：

```cpp
// [page0page.cc:309-355] 节选（有省略）：初始化一个空的索引页
page_t *page_create_low(buf_block_t *block, ulint comp, page_type_t page_type) {
  page_t *page = buf_block_get_frame(block);
  ...
  fil_page_set_type(page, page_type);
  memset(page + PAGE_HEADER, 0, PAGE_HEADER_PRIV_END);
  page[PAGE_HEADER + PAGE_N_DIR_SLOTS + 1] = 2;            // 初始 2 个 slot
  page[PAGE_HEADER + PAGE_DIRECTION + 1] = PAGE_NO_DIRECTION;

  if (comp) {
    page[PAGE_HEADER + PAGE_N_HEAP] = 0x80;                // 最高位=1：Compact 页格式
    page[PAGE_HEADER + PAGE_N_HEAP + 1] = PAGE_HEAP_NO_USER_LOW; // 2
    page[PAGE_HEADER + PAGE_HEAP_TOP + 1] = PAGE_NEW_SUPREMUM_END;
    memcpy(page + PAGE_DATA, infimum_supremum_compact,
           sizeof infimum_supremum_compact);
    ...
    // 页尾写入两个 Directory Slot：slot0 -> supremum, slot1 -> infimum
    page[UNIV_PAGE_SIZE - PAGE_DIR - PAGE_DIR_SLOT_SIZE * 2 + 1] = PAGE_NEW_SUPREMUM;
    page[UNIV_PAGE_SIZE - PAGE_DIR - PAGE_DIR_SLOT_SIZE + 1] = PAGE_NEW_INFIMUM;
  } else {
    ... // ROW_FORMAT=REDUNDANT 的旧格式
  }
  return page;
}
```

Compact 页中两条哨兵记录的固定偏移（[page0types.h:107-125](storage/innobase/include/page0types.h#L107-L125)）：

| 记录 | 偏移公式 | 16KB 页偏移 | 说明 |
| --- | --- | --- | --- |
| Infimum | `PAGE_DATA + REC_N_NEW_EXTRA_BYTES` | 94 + 5 = 99 | 链表头哨兵，`heap_no=0`、`status=INFIMUM`、`n_owned=1` |
| Supremum | `PAGE_DATA + 2 * REC_N_NEW_EXTRA_BYTES + 8` | 94 + 10 + 8 = 112 | 链表尾哨兵，`heap_no=1`、`status=SUPREMUM` |
| Supremum End | `PAGE_NEW_SUPREMUM + 8` | 120 | 用户记录堆的起始位置（`PAGE_HEAP_TOP` 初值） |

> 注：`infimum`/`supremum` 只是固定位置的哨兵，数据区分别写入 `"infimum\0"`、`"supremum"`（[page0page.h:79-104](storage/innobase/include/page0page.h#L79-L104)）；它们不是真正的索引键，只用于串起链表并作为 Page Directory 首尾 Slot 的指向目标。

#### 3.2.4 Page Directory：页内二分查找的基础

**打个比方**：Page Directory 就像字典侧边的"字母缺口"——不用逐页翻，先按缺口找到大概位置，再在附近几行里细看。InnoDB 的"缺口"就是 Slot：每个 Slot 指向它负责的 4~8 条记录中的**最后一条**（owner），并把条数记在这条记录的 `n_owned` 里。

由于 B+Tree Page 上的 Records 不是定长的，无法直接按 Key 做偏移计算，每次都线性遍历整个链表代价又太大。InnoDB 在页内维护了一个 **Record Directory（Page Directory）** 来加速检索：它由多个连续存放的**定长 Slot** 组成，每个 Slot 占 2 字节，记录其所指向 Record 的页内偏移。

```cpp
// [page0page.h:58-74] 常量定义
constexpr uint32_t PAGE_DIR = FIL_PAGE_DATA_END;       // Directory 从页尾倒数 8 字节开始
constexpr uint32_t PAGE_DIR_SLOT_SIZE = 2;             // 每个 slot 占 2 字节
constexpr uint32_t PAGE_EMPTY_DIR_START = PAGE_DIR + 2 * PAGE_DIR_SLOT_SIZE;
constexpr uint32_t PAGE_DIR_SLOT_MAX_N_OWNED = 8;      // 除边缘 slot 外，一个 slot 最多拥有 8 条
constexpr uint32_t PAGE_DIR_SLOT_MIN_N_OWNED = 4;      // 除边缘 slot 外，一个 slot 最少拥有 4 条
```

Directory 与记录堆的**生长方向相反**：记录从 `PAGE_DATA`（94）向上增长（由 `PAGE_HEAP_TOP` 标记边界），Directory 从页尾向下增长（Slot `n` 位于 `page + UNIV_PAGE_SIZE - PAGE_DIR - (n + 1) * PAGE_DIR_SLOT_SIZE`，[page0page.ic:513-523](storage/innobase/include/page0page.ic#L513-L523)）；二者之间就是页上的空闲区域。Slot 0 固定指向 Infimum，最后一个 Slot 固定指向 Supremum；首、尾两个 Slot 的 `n_owned` 可以小于 4，其余 Slot Owned 的记录数保持在 4~8 之间（`PAGE_DIR_SLOT_MIN_N_OWNED = 4`、`PAGE_DIR_SLOT_MAX_N_OWNED = 8`，[page0page.h:70-74](storage/innobase/include/page0page.h#L70-L74)）。

一个 Slot 的 2 字节内容是该 owner Record 的页内偏移（`page_dir_slot_get_rec()`，[page0page.ic:540-546](storage/innobase/include/page0page.ic#L540-L546)）；而「这个 Slot 拥有多少条记录」则记录在它指向的 owner Record 的记录头 `n_owned` 位域中（`page_dir_slot_get_n_owned()`，[page0page.ic:558-569](storage/innobase/include/page0page.ic#L558-L569)）。一个 Slot 所「Owned」的 Records 是：从该 Slot 指向的 Record 开始，沿 `next` 链向后数 `n_owned` 条（不含再下一个 Slot 指向的 Record）。例如：

```text
Page Directory（从页尾向低地址）:
  slot k   -> rec A   (A.n_owned = 5)   => A、B、C、D、E 归 slot k 拥有
  slot k+1 -> rec F   (F.n_owned = 4)   => F、G、H、I 归 slot k+1 拥有
  ...
  slot 0   -> infimum (infimum.n_owned = 1)
  last     -> supremum (supremum.n_owned = 1..8)
```

![Page Directory 结构](/images/mysql-btree/page_directory.png)

*图 3-4 Page Directory 结构：Slot 指向 owner Record，Record Header 中的 n_owned 记录该 Slot 拥有的记录数（原文配图）*

Directory 的动态维护（与原文一致，对应到具体函数）：

- **插入时**：新记录插到链表后，找到其 owner Slot，把 owner 的 `n_owned` 加 1；如果增加后达到 9（`PAGE_DIR_SLOT_MAX_N_OWNED + 1`），调用 `page_dir_split_slot()`（[page0cur.cc:1398-1417](storage/innobase/page/page0cur.cc#L1398-L1417)、[page0page.cc:1296-1346](storage/innobase/page/page0page.cc#L1296-L1346)）在 owner 中间再分裂出一个 Slot（大致各 4~5 条）。
- **删除时**：`page_cur_delete_rec()` 把 owner Slot 的 `n_owned` 减 1（[page0cur.cc:2435-2441](storage/innobase/page/page0cur.cc#L2435-L2441)）；若减后 ≤ 4（`PAGE_DIR_SLOT_MIN_N_OWNED`），调用 `page_dir_balance_slot()`（[page0page.cc:1354-1411](storage/innobase/page/page0page.cc#L1354-L1411)）：上邻 Slot 有多余记录就借一条，否则合并两个 Slot。

正因为 Directory Slot 本身定长且连续，页内按 Key 查找就可以**先在连续 Slot 数组上二分**（`page_cur_search_with_match()`，[page0cur.cc:490-527](storage/innobase/page/page0cur.cc#L490-L527)），定位到某个 Slot 后，再对它 Owned 的 4~8 条 Records 做**顺序遍历**（[page0cur.cc:537-587](storage/innobase/page/page0cur.cc#L537-L587)）。这比全页线性扫描快得多，具体过程见 [4.2](#42-btree-的定位)。

#### 3.2.5 Heap、Free List 与页内空间复用

**一句话理解**：新记录从 `PAGE_HEAP_TOP` 往高处切空间（像从一摞纸的顶部裁纸）；删除的记录先不还空间，而是挂到 `PAGE_FREE` 链表上"留着备用"；下次插入时先看链头那张废纸够不够大，够就原地复用，不够就继续用新空间。碎片攒多了，再通过 Page Reorganize 统一整理。

页内的记录内存管理分两块：

1. **从 Heap Top 分配**：新记录通过 `page_mem_alloc_heap()` 从 `PAGE_HEAP_TOP` 处向上切一段空间，`heap_no = PAGE_N_HEAP`，同时 `PAGE_HEAP_TOP += need`、`PAGE_N_HEAP++`（[page0page.cc:221-252](storage/innobase/page/page0page.cc#L221-L252)）。
2. **删除进入 Free List**：`page_cur_delete_rec()`（[page0cur.cc:2320-2457](storage/innobase/page/page0cur.cc#L2320-L2457)）把记录从 `next` 链表中摘除、维护 Directory 之后，调用 `page_mem_free()`（[page0page.ic:931-961](storage/innobase/include/page0page.ic#L931-L961)）把该记录挂到 `PAGE_FREE` 链表头，并把其大小累加到 `PAGE_GARBAGE`：

```cpp
// [page0page.ic:931-961] 节选：删除的 Record 进入 PAGE_FREE 链表
static inline void page_mem_free(page_t *page, page_zip_des_t *page_zip,
                                 rec_t *rec, const dict_index_t *index,
                                 const ulint *offsets) {
  rec_t *free_rec = page_header_get_ptr(page, PAGE_FREE);
  page_rec_set_next(rec, free_rec);                    // 头插 Free List
  page_header_set_ptr(page, page_zip, PAGE_FREE, rec);
  ulint garbage = page_header_get_field(page, PAGE_GARBAGE);
  page_header_set_field(page, page_zip, PAGE_GARBAGE,
                        garbage + rec_offs_size(offsets));  // 累计垃圾字节数
  ...
}
```

3. **插入时优先复用 Free List 头部**：`page_cur_insert_rec_low()` 先看 `PAGE_FREE` 链表头那条空闲记录的空间是否 `>= rec_size`，够则复用（`page_mem_alloc_free()` 弹出链表头并减少 `PAGE_GARBAGE`，[page0cur.cc:1287-1321](storage/innobase/page/page0cur.cc#L1287-L1321)、[page0page.ic:827-853](storage/innobase/include/page0page.ic#L827-L853)）；不够就跳过它，从 Heap Top 新分配。也就是说，InnoDB **只尝试第一个空闲位置**、不做跨记录拼接，实现简单高效，代价是可能留下无法复用的碎片（`PAGE_GARBAGE`），积累到一定程度后通过 **Page Reorganize** 重新整理页面空间（`page_get_max_insert_size_after_reorganize()` 预测整理后的可用空间，[page0page.ic:908-928](storage/innobase/include/page0page.ic#L908-L928)）。

页面「有效数据量」用 `page_get_data_size()` 衡量：

```cpp
// [page0page.ic:808-824] 节选
static inline ulint page_get_data_size(const page_t *page) {
  ulint ret = (ulint)(page_header_get_field(page, PAGE_HEAP_TOP) -
                      (page_is_comp(page) ? PAGE_NEW_SUPREMUM_END
                                          : PAGE_OLD_SUPREMUM_END) -
                      page_header_get_field(page, PAGE_GARBAGE));
  return ret;
}
```

它等于「Heap 已分配区大小 − 垃圾字节数」，是 [4.4](#44-btree-的节点分裂及树高度上升) 的分裂阈值与 [4.5](#45-btree-的节点合并及树高度降低) 的合并阈值（`merge_threshold`）判断的直接依据。

### 3.3 从 Page 到 B+Tree：横向链表与纵向指针

**一句话理解**：把 Page 串成树靠两条线——**竖线**是父页里的 node_ptr（记着"子页最小 Key 是多少 + 子页页号"），**横线**是 FIL Header 里的 `PREV/NEXT`（把同层页按顺序连成双向链表）。竖着从根往下找得快，横着沿叶子顺序扫得快。

把上面的 Record/Page 拼成整棵 B+Tree，还需要两种「胶水」：

**1）纵向：非叶子页的 Node Pointer 记录**

B+Tree 非叶子节点中只维护 Key 而不维护 Value；对非叶子节点来说，它的 Value 就是**以该 Key 为最小值的子节点页号**。在 InnoDB 中，非叶子页上的记录 `status = REC_STATUS_NODE_PTR`，其 Key 字段就是子页的最小用户记录前缀，最后一个字段是 4 字节的子页号：

```cpp
// [btr0btr.ic:175-193] 节选：从 node_ptr 记录取子页号
static inline page_no_t btr_node_ptr_get_child_page_no(const rec_t *rec,
                                                       const ulint *offsets) {
  const byte *field;
  ulint len;
  page_no_t page_no;
  ut_ad(!rec_offs_comp(offsets) || rec_get_node_ptr_flag(rec));
  /* The child address is in the last field */
  field = rec_get_nth_field(nullptr, rec, offsets,
                            rec_offs_n_fields(offsets) - 1, &len);
  ut_ad(len == 4);
  page_no = mach_read_from_4(field);
  ut_ad(page_no > 1);
  return (page_no);
}
```

用 `dict_index_build_node_ptr()` 来构造 node pointer（例如分裂时 `btr_attach_half_pages()` 中的调用，[btr0btr.cc:2112-2113](storage/innobase/btr/btr0btr.cc#L2112-L2113)）。搜索时就是靠 `btr_node_ptr_get_child_page_no()` 拿到下一层页号继续下降（[btr0cur.cc:1540](storage/innobase/btr/btr0cur.cc#L1540)）。

**2）横向：同一层的双向链表**

FIL Header 中的 `FIL_PAGE_PREV` / `FIL_PAGE_NEXT` 把**同一 level** 的页按最小用户记录的排序串成双向链表（[fil0types.h:48-61](storage/innobase/include/fil0types.h#L48-L61)）；`btr_page_get_prev()` / `btr_page_get_next()` 读取这两个字段（[btr0btr.ic:120-155](storage/innobase/include/btr0btr.ic#L120-L155)）。范围扫描可以沿着叶子层的 `NEXT` 指针顺序前进，无需回到父节点；[4.4](#44-btree-的节点分裂及树高度上升) 的分裂和 [4.5](#45-btree-的节点合并及树高度降低) 的合并都会维护这一层链表。比较特殊的是**非叶子页且该页是本层最左页（`FIL_PAGE_PREV == FIL_NULL`）时的第一条用户记录**带 `REC_INFO_MIN_REC_FLAG`（[rec.h:142-146](storage/innobase/rem/rec.h#L142-L146)），根页升高时插入的第一条 node_ptr 也会被打上该标记；非叶子页删除最左 node_ptr 时也要专门维护这个标记（见 [4.3.3](#433-delete)）。

**3）根页：`dict_index_t::page` 指向的入口**

`dict_index_t::page` 保存根页号（`dict_index_get_page()`，[dict0dict.ic:668-677](storage/innobase/include/dict0dict.ic#L668-L677)）。根页是唯一同时有意义地保存 `PAGE_BTR_SEG_LEAF` 与 `PAGE_BTR_SEG_TOP` 两个 Segment Header 的页面（[page0types.h:88-103](storage/innobase/include/page0types.h#L88-L103)）；创建索引时 `btr_create()` 正是通过 `fseg_create()` 在根页上建立 `PAGE_BTR_SEG_TOP` 与 `PAGE_BTR_SEG_LEAF`（[btr0btr.cc:898](storage/innobase/btr/btr0btr.cc#L898)、[btr0btr.cc:920](storage/innobase/btr/btr0btr.cc#L920)），详见 [6.2](#62-segment-与-inode-entry)。整棵树的高度由根页的 `PAGE_LEVEL` 表示；当根页发生分裂时 InnoDB 会保留原根页号不变（详见 [4.4](#44-btree-的节点分裂及树高度上升)）。

```mermaid
flowchart TB
    classDef root fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef internal fill:#FFF3E0,stroke:#EF6C00,color:#E65100
    classDef leaf fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20

    subgraph ROOT["根页（Page No = dict_index_t::page）"]
        R0["PAGE_LEVEL = 2 · PREV/NEXT = FIL_NULL<br/>PAGE_BTR_SEG_LEAF / PAGE_BTR_SEG_TOP"]:::root
        R1["node_ptr 记录：Key | 子页号"]:::root
    end
    subgraph L1["level = 1 非叶子页"]
        M1["Page A<br/>Key: 12 | 33"]:::internal
        M2["Page B<br/>Key: 45 | 60"]:::internal
    end
    subgraph L0["level = 0 叶子页（FIL_PAGE_PREV / NEXT 双向链表）"]
        P1["leaf 1<br/>inf ... sup"]:::leaf
        P2["leaf 2"]:::leaf
        P3["leaf 3"]:::leaf
        P4["leaf 4"]:::leaf
        P1 <--> P2 <--> P3 <--> P4
    end
    R0 --> M1
    R0 --> M2
    M1 --> P1
    M1 --> P2
    M2 --> P3
    M2 --> P4
    style ROOT fill:#E3F2FD,stroke:#90CAF9,color:#0D47A1
    style L1 fill:#FFF8E1,stroke:#FFCC80,color:#E65100
    style L0 fill:#F1F8E9,stroke:#A5D6A7,color:#1B5E20
    linkStyle default stroke:#607D8B,stroke-width:1.8px
```

![B+Tree 整体结构：纵向子节点指针 + 横向兄弟链表](/images/mysql-btree/btree_structure.png)

*图 3-5 一棵完整的 B+Tree：非叶子节点保存 Key 与子页指针，通过 FIL_PAGE_PREV/NEXT 串联同层页面（原文配图）*

---

## 4. B+Tree 的访问

> **本章导读**：前面看的是"静态结构"，本章讲"动起来"：SQL 怎么落到树上（4.1）、怎么找到一行（4.2）、怎么改/增/删（4.3）、页满了怎么分裂升高（4.4）、页空了怎么合并降高（4.5）。贯穿全章的一条主线：**先乐观（假设不动结构，只锁叶子），不行再悲观（锁树，允许改结构）**。

我们已经知道，MySQL 的所有增删改查操作，经过 Server 层到 InnoDB 层，都会转换为一次次对表的聚簇索引或二级索引 B+Tree 的查询、修改、插入及删除。这种从「对行数据的操作」到「对 B+Tree 的操作」的转换，并不总是一一对应的，原文指出了三方面因素：

1. **行到 Key/Value 的转换因素**：对行数据的修改操作可能造成某些或全部 Field 变化，而这些 Field 对 B+Tree 来说有些属于 Key、有些属于 Value。当修改涉及 Key 字段时，修改前后的行对 B+Tree 而言是两条不同记录，因此这次 Update 最终会变成 B+Tree 上**老 Record 的删除 + 新 Record 的插入**。
2. **二级索引的实现因素**：二级索引 B+Tree 的 Value 是其对应聚簇索引上的主键字段。从实现复杂度（尤其 Lock 维护难度）考虑，InnoDB 不会对二级索引上的 Value 做修改；因此二级索引上的所有修改都会转换成对原记录的删除和一次新记录的插入。
3. **Ghost Record（Delete Mark）因素**：InnoDB 的删除操作只会对记录设置 `REC_INFO_DELETED_FLAG`（Delete Mark），把真正的 B+Tree 记录删除推迟到后台 Undo Purge。Delete Mark 的引入，使得 Delete 操作（以及部分本应是 Delete+Insert 的操作）变成对标记位的**原地修改**（`btr_cur_del_mark_set_clust_rec()` / `btr_cur_del_mark_set_sec_rec()`，[btr0cur.cc:4274-4350](storage/innobase/btr/btr0cur.cc#L4274-L4350)、[btr0cur.cc:4419-4455](storage/innobase/btr/btr0cur.cc#L4419-L4455)）。

无论如何，这些操作最终还是会落到 B+Tree 上的查询、修改、插入或删除。由于 B+Tree 的 Value 只存在于叶子节点，因此所有操作的第一步都是**在 B+Tree 上完成对 Key 的定位**。本章先讲定位，再讲修改/插入/删除，最后讲随之引发的节点分裂、合并与树高变化。

### 4.1 行操作到 B+Tree 操作的转换

**一句话理解**：不管 SQL 写得多花哨，到了 InnoDB 最后都落到四个动作上：**找 Record、改 Record、插 Record、删 Record**。难点在于"改一行数据"不一定等于"改一条 Record"——比如改了主键，就变成"删旧记录 + 插新记录"。

原文视角下，SQL 语句与 B+Tree 原语的大致映射如下（行号均可在本仓库核对）：

| SQL 操作 | InnoDB 行层入口（当前 trunk） | 对应的 B+Tree 操作 |
| --- | --- | --- |
| SELECT（快照读） | `row_search_mvcc()`（[row0sel.cc:4437](storage/innobase/row/row0sel.cc#L4437)）→ 持久游标 `btr_pcur_t::open_no_init()`（[btr0pcur.h:157-159](storage/innobase/include/btr0pcur.h#L157-L159)） | `btr_cur_search_to_nth_level()` 只读下降（叶子加 S Latch） |
| SELECT … FOR UPDATE / FOR SHARE | 同上；定位后走 Lock 模块（见 [Lock 文档](/posts/mysql/innodb-lock/)） | 只在叶子页上对记录加事务锁，不改树 |
| INSERT | `row_ins_clust_index_entry()`（[row0ins.cc:3110](storage/innobase/row/row0ins.cc#L3110)）/ `row_ins_sec_index_entry()`（[row0ins.cc:3195](storage/innobase/row/row0ins.cc#L3195)）先以 `BTR_MODIFY_LEAF` 调 `*_low()`（[row0ins.cc:3158](storage/innobase/row/row0ins.cc#L3158)），失败再以 `BTR_MODIFY_TREE` 重试（[row0ins.cc:3183](storage/innobase/row/row0ins.cc#L3183)） | `btr_cur_optimistic_insert()` / `btr_cur_pessimistic_insert()`（可能触发分裂） |
| UPDATE | `row_upd_clust_rec()`（[row0upd.cc:2783](storage/innobase/row/row0upd.cc#L2783)）/ `row_upd_sec_index_entry()`（[row0upd.cc:2390](storage/innobase/row/row0upd.cc#L2390)） | 原地改 / 删旧插新（`btr_cur_update_in_place()`、`btr_cur_optimistic_update()`、`btr_cur_pessimistic_update()`）；二级索引与主键变更转为删旧 + 插新 |
| DELETE | `row_upd_del_mark_clust_rec()`（[row0upd.cc:2937](storage/innobase/row/row0upd.cc#L2937)）+ 二级索引 delete mark | 先只做 Delete Mark（原地改 info bit）；Undo Purge 时再 `btr_cur_optimistic_delete()` / `btr_cur_pessimistic_delete()`（[row0purge.cc:192](storage/innobase/row/row0purge.cc#L192)、[row0purge.cc:206](storage/innobase/row/row0purge.cc#L206)） |

下面所有 B+Tree 操作都建立在定位结果之上。由于 B+Tree 的所有 Value 都只存在于叶子节点，第一步都需要先完成这个 Key 的定位。

### 4.2 B+Tree 的定位

**一句话理解**：在 B+Tree 里找记录，就像在层层索引柜里找一张卡片——从根页出发，每一层先在页目录（Slot 数组）上**二分**定位到一小撮记录，再在这 **4~8 条**里顺序扫一眼，拿到通往下一层的页号，直到叶子页。

定位过程的逻辑主要在 **`btr_cur_search_to_nth_level()`** 中（[btr0cur.cc:618-1698](storage/innobase/btr/btr0cur.cc#L618-L1698)）。这个函数很长且晦涩，但若先忽略 R-Tree、AHI、Change Buffer 以及第 5 章要讲的并发控制细节，它的主干其实很直白：**从根页开始，反复「取页 → 页内查找 → 取下一层页号」，直到目标层。**

函数签名（[btr0cur.cc:618-646](storage/innobase/btr/btr0cur.cc#L618-L646) 节选）：

```cpp
// [btr0cur.cc:618-646] 节选
void btr_cur_search_to_nth_level(
    dict_index_t *index,   // 要搜索的索引
    ulint level,           // 目标层级：0 = 叶子页
    const dtuple_t *tuple, // 搜索键；n_fields_cmp 必须设置，避免与 node_ptr 的页号字段比较
    page_cur_mode_t mode,  // PAGE_CUR_G / GE / L / LE（插入固定用 PAGE_CUR_LE）
    ulint latch_mode,      // BTR_SEARCH_LEAF / BTR_MODIFY_LEAF / BTR_MODIFY_TREE ...
    btr_cur_t *cursor,     // 输出：定位到的树游标
    ulint has_search_latch,
    const char *file, ulint line,
    mtr_t *mtr)            // 当前 mini-transaction
```

几个关键入参：

- **`mode`（搜索模式）**：`PAGE_CUR_G`、`PAGE_CUR_GE`、`PAGE_CUR_L`、`PAGE_CUR_LE` 定义在 [page0types.h:175-182](storage/innobase/include/page0types.h#L175-L182)；`> / >= / < / <=` 语义。Insert 总是用 `PAGE_CUR_LE` 定位到「最后一个 ≤ key 的记录」之后插入。
- **非叶子层的模式转换**：由于父页 node_ptr 的 Key 是子页的最小记录，向下走时 `btr_cur_search_to_nth_level()` 会把 `PAGE_CUR_GE` 转成 `PAGE_CUR_L`、把 `PAGE_CUR_G` 转成 `PAGE_CUR_LE`（[btr0cur.cc:899-916](storage/innobase/btr/btr0cur.cc#L899-L916)），到达叶子后再恢复成调用者原始的 `mode`（[btr0cur.cc:1175](storage/innobase/btr/btr0cur.cc#L1175)）。

```cpp
// [btr0cur.cc:899-916] 节选：非叶子层的搜索模式转换
switch (mode) {
  case PAGE_CUR_GE: page_mode = PAGE_CUR_L;  break;
  case PAGE_CUR_G:  page_mode = PAGE_CUR_LE; break;
  default:          page_mode = mode;        break;
}
```

主流程（忽略 AHI/R-Tree/Change Buffer）：

1. **取根页**：从 `dict_index_get_space(index)` 与 `dict_index_get_page(index)` 构造根页的 `page_id`（[btr0cur.cc:878-882](storage/innobase/btr/btr0cur.cc#L878-L882)）；第一次取根页时还可以传入上次成功搜索用过的 `root_guess` 作为 Buffer Pool 提示（[btr0cur.cc:957-960](storage/innobase/btr/btr0cur.cc#L957-L960)）。
2. **取 Page**：`buf_page_get_gen(page_id, page_size, rw_latch, ..., mtr)` 返回 `buf_block_t *`；如果页不在 Buffer Pool，会先从磁盘加载（Buffer Pool 细节见 [Buffer Pool 文档](/posts/mysql/innodb-buffer-pool/)）。取到的 block 会记入 `tree_blocks[]`（[btr0cur.cc:954-962](storage/innobase/btr/btr0cur.cc#L954-L962)），供后续释放或加锁。
3. **页内查找**：调用 `page_cur_search_with_match()`（或启用 AHI 的叶子页走 `page_cur_search_with_match_bytes()`，[btr0cur.cc:1244-1259](storage/innobase/btr/btr0cur.cc#L1244-L1259)），得到页游标 `page_cur_t` 以及 `up_match` / `low_match` 等匹配信息。
4. **下降到下一层**：若 `level != height`，取当前定位到的 `node_ptr`，用 `btr_node_ptr_get_child_page_no(node_ptr, offsets)` 得到子页页号（[btr0cur.cc:1539-1540](storage/innobase/btr/btr0cur.cc#L1539-L1540)），`height--` 后回到 `search_loop`。
5. **到达目标层**：把 `up_match` / `low_match`（以及字节级匹配信息）写入 `cursor`（[btr0cur.cc:1647-1663](storage/innobase/btr/btr0cur.cc#L1647-L1663)），返回；`cursor->tree_height` 在根页处被置为 `root_height + 1`（[btr0cur.cc:1100-1105](storage/innobase/btr/btr0cur.cc#L1100-L1105)）。

```mermaid
%%{init: {"theme":"base","themeVariables":{"actorBkg":"#E3F2FD","actorBorder":"#1565C0","actorTextColor":"#0D47A1","signalColor":"#37474F","signalTextColor":"#263238","noteBkgColor":"#FFF8E1","noteBorderColor":"#F9A825","noteTextColor":"#5D4037","activationBkgColor":"#E8F5E9","activationBorderColor":"#2E7D32"}}}%%
sequenceDiagram
    autonumber
    participant S as 搜索入口 btr_cur_search_to_nth_level
    participant L as Buffer Pool buf_page_get_gen
    participant P as 页内查找 page_cur_search_with_match
    participant C as 输出游标 btr_cur_t

    rect rgb(227, 242, 253)
    Note over S: 先上树锁（乐观 S / 悲观 SX），并算出根页
    S->>S: page_id = (index->space, index->page)
    end

    loop 逐层下降，直到 height == level
        S->>L: 取当前层的 Page（不在内存就从磁盘读入）
        L-->>S: buf_block_t*
        S->>P: 在页内找位置：先二分 Slot，再线性扫 4~8 条
        P-->>S: page_cursor + up_match / low_match
        alt 还没到目标层
            S->>S: 取 node_ptr → 得到子页号；height--
        end
    end

    S->>C: 写入 tree_height / up_match / low_match / flag
```

#### 4.2.1 页内查找：`page_cur_search_with_match()`

**一句话理解**：页内找位置是"两步走"——先按 Directory Slot **二分**（比较次数很少），再在定位到的 Slot 负责的 **4~8 条**记录里**线性**扫一遍。

`page_cur_search_with_match()` 位于 [page0cur.cc:328-600](storage/innobase/page/page0cur.cc#L328-L600)，核心是**「先按 Directory 二分，再在 Slot 内线性」**：

1. **顺序插入快捷路径**（`PAGE_CUR_ADAPT`）：当 `mode == PAGE_CUR_LE`、页处于 `PAGE_RIGHT` 方向且 `PAGE_N_DIRECTION > 3` 时，先尝试 `page_cur_try_search_shortcut()`（[page0cur.cc:375-385](storage/innobase/page/page0cur.cc#L375-L385)）直接从 `PAGE_LAST_INSERT` 附近比较，避免完整二分；这服务于自增主键顺序插入的场景。
2. **Slot 上二分**（[page0cur.cc:426-527](storage/innobase/page/page0cur.cc#L426-L527)）：`low = 0`、`up = page_dir_get_n_slots(page) - 1`，每次取 `mid = (low + up) / 2`，把 `tuple` 与 `page_dir_get_nth_slot(page, mid)` 指向的 `mid_rec` 比较，按比较结果收缩 `low`/`up` 直到 `up - low == 1`：

```cpp
// [page0cur.cc:490-527] 节选（有省略）：在 Directory Slot 上二分
while (up - low > 1) {
  mid = (low + up) / 2;
  slot = page_dir_get_nth_slot(page, mid);
  mid_rec = page_dir_slot_get_rec(slot);

  cur_matched_fields = std::min(low_matched_fields, up_matched_fields);
  auto offsets = get_mid_rec_offsets();
  cmp = tuple->compare(mid_rec, index, offsets, &cur_matched_fields);

  if (cmp > 0) {
  low_slot_match:
    low = mid;  low_matched_fields = cur_matched_fields;
  } else if (cmp) {
  up_slot_match:
    up = mid;   up_matched_fields = cur_matched_fields;
  } else if (mode == PAGE_CUR_G || mode == PAGE_CUR_LE) {
    goto low_slot_match;   // 相等时：G / LE 继续向右找
  } else {
    goto up_slot_match;    // 相等时：L / GE 向左收敛
  }
}
```

3. **Slot 内线性查找**（[page0cur.cc:529-587](storage/innobase/page/page0cur.cc#L529-L587)）：此时 `low_rec` 是 slot `low` 指向的记录，`up_rec` 是 slot `up` 指向的记录；从 `low_rec` 沿 `next` 链往后逐条比较，直到 `page_rec_get_next_const(low_rec) == up_rec`。因为相邻两个 Slot 之间只有 4~8 条记录，这段线性开销很小。同样地，遇到相等记录时，`G`/`LE` 会把 `low_rec` 右移（`low_rec_match`），`L`/`GE` 会把 `up_rec` 左移（`up_rec_match`），从而保证 `PAGE_CUR_LE` 最终停在**最后一个 ≤ key 的记录**、`PAGE_CUR_GE` 停在**第一个 ≥ key 的记录**。
4. **定位游标**（[page0cur.cc:589-593](storage/innobase/page/page0cur.cc#L589-L593)）：`mode <= PAGE_CUR_GE`（即 `G`/`GE`）把页游标定位在 `up_rec`，否则（`L`/`LE`）定位在 `low_rec`。

#### 4.2.2 游标：`btr_cur_t` 与 `btr_pcur_t`

**一句话理解**：游标就是"书签"。`btr_cur_t` 记"此刻站在哪一页哪条记录"；`btr_pcur_t` 是"持久书签"，额外记下原记录内容、所在 Block 和页的修改计数（`m_modify_clock`，相当于版本号）——页没被改过就能直接恢复书签，不用再从根页重新找一遍。

查找结果放在树游标 `btr_cur_t` 中（[btr0cur.h:668-740](storage/innobase/include/btr0cur.h#L668-L740)）：

```cpp
// [btr0cur.h:668-740] 节选（有省略）：树游标
struct btr_cur_t {
  dict_index_t *index{nullptr};   // 游标所在的索引
  page_cur_t page_cur;            // 页内游标：block / rec / rec_before / index
  purge_node_t *purge_node{nullptr};
  buf_block_t *left_block{nullptr}; // BTR_SEARCH_PREV / BTR_MODIFY_PREV 的左邻页
  que_thr_t *thr{nullptr};
  btr_cur_method flag{BTR_CUR_UNSET};  // 搜索方式：AHI / BINARY / IBUF ...
  ulint tree_height{0};           // 树高（根页 level + 1）
  ulint up_match{0};              // PAGE_CUR_LE：>= 游标记录右侧第一条记录匹配的前缀字段数
  ulint up_bytes{0};
  ulint low_match{0};             // PAGE_CUR_LE：游标左侧/游标记录匹配的前缀字段数
  ulint low_bytes{0};
  struct { btr_search_prefix_info_t prefix_info{}; uint64_t ahi_hash_value{0}; } ahi;
  btr_path_t *path_arr{nullptr};  // 估算扫描行数时记录路径
  rtr_info_t *rtr_info{nullptr};
  Page_fetch m_fetch_mode{Page_fetch::NORMAL};
};
```

而面向 SQL 层的 SELECT/UPDATE/DELETE，InnoDB 使用**持久游标 `btr_pcur_t`**（[btr0pcur.h:96-504](storage/innobase/include/btr0pcur.h#L96-L504)）：它在 `btr_cur_t` 之外保存了「游标当前位置」的缓存，以便跨 mtr/跨页移动时快速恢复：

- `m_old_rec` / `m_old_n_fields` / `m_old_rec_buf`：游标所在记录（或它 before/after 的那条记录）的前缀副本；
- `m_rel_pos`：`BTR_PCUR_ON` / `BTR_PCUR_BEFORE` / `BTR_PCUR_AFTER`；
- `m_block_when_stored`：保存位置时所在 Buffer Block 的 hint；
- `m_modify_clock`：保存位置时该 block 的 **modify clock**（即原文所说的「版本号」）；
- `m_pos_state` / `m_latch_mode` / `m_search_mode` 等状态字段。

`store_position()`（[btr0pcur.cc:42-114](storage/innobase/btr/btr0pcur.cc#L42-L114)）在释放页 Latch 之前调用，记录位置、记录前缀、block hint 和 modify clock：

```cpp
// [btr0pcur.cc:106-113] 节选：保存游标位置
m_old_stored = true;
m_old_rec = dict_index_copy_rec_order_prefix(index, rec, &m_old_n_fields,
                                             &m_old_rec_buf, &m_buf_size);
m_block_when_stored.store(block);
m_modify_clock = block->get_modify_clock(
    IF_DEBUG(fsp_is_system_temporary(block->page.id.space())));
```

`restore_position()`（[btr0pcur.cc:147-294](storage/innobase/btr/btr0pcur.cc#L147-L294)）的恢复策略是「先乐观、再重搜」：

1. 若 `latch_mode` 是 `BTR_SEARCH_LEAF` / `BTR_MODIFY_LEAF` / `BTR_SEARCH_PREV` / `BTR_MODIFY_PREV` 且非 intrinsic 表，先尝试乐观恢复：用 `m_block_when_stored` 提示找到 block，调用 `btr_cur_optimistic_latch_leaves()`（[btr0cur.cc:341-405](storage/innobase/btr/btr0cur.cc#L341-L405)）——它最终走 `buf_page_optimistic_get(..., modify_clock, ...)`，**只有 block 的 modify clock 没变才成功**（[btr0pcur.cc:181-190](storage/innobase/btr/btr0pcur.cc#L181-L190)）。成功后直接复用原来的记录位置，无需重新走 B+Tree。
2. 若乐观恢复失败（页被修改、被换出、或 latch 升级），用 `m_old_rec` 重建 dtuple，再 `open_no_init()` 从根重新搜索（[btr0pcur.cc:233-293](storage/innobase/btr/btr0pcur.cc#L233-L293)）。

这就是原文所说的「`btr_pcur_t` 中包含一个获得 cursor 时的版本号，后续访问只要发现 Page 没有改动就可以直接使用这个位置信息，避免重复的 B+Tree 定位过程」在 trunk 源码中的精确对应：版本号 = `m_modify_clock`，相关的页内失效判断在 `buf_page_optimistic_get()` 中完成（Buffer Pool 细节见 [Buffer Pool 文档](/posts/mysql/innodb-buffer-pool/)）。

### 4.3 B+Tree 的修改、插入、删除

**一句话理解**：所有写操作都准备了"轻装"和"重装"两套方案。**轻装（乐观）**：只锁叶子页，赌这一步不会让树变形；如果赌输了（页放不下、删完太空），就换成**重装（悲观）**：把树级 Latch 拿上，允许分裂/合并。

InnoDB 对 B+Tree 的修改（Update）、插入（Insert）以及删除（Delete）操作都存在**乐观（optimistic）与悲观（pessimistic）两个版本**：乐观版本假设本次操作不会导致树结构变化，因此持有较轻量的锁（只 X-latch 叶子页）；如果失败，就退出乐观过程，获取更重的锁（树级 `index->lock` SX/X + 路径上的页），通过悲观版本完成变更。

行层的重试模式以插入为例（[row0ins.cc:3158-3184](storage/innobase/row/row0ins.cc#L3158-L3184)）：

```cpp
// [row0ins.cc:3158-3184] 节选（有省略）：先乐观下降，DB_FAIL 后悲观下降
err = row_ins_clust_index_entry_low(flags, BTR_MODIFY_LEAF, index, n_uniq,
                                    entry, thr, dup_chk_only);   // 乐观：只锁叶子
...
if (err != DB_FAIL) {
  return err;
}
...
err = row_ins_clust_index_entry_low(flags, BTR_MODIFY_TREE, index, n_uniq,
                                    entry, thr, dup_chk_only);   // 悲观：锁树，允许 SMO
```

注意即使在 `BTR_MODIFY_TREE` 模式下，`row_ins_clust_index_entry_low()` 里也是**先调用 `btr_cur_optimistic_insert()`，仅在返回 `DB_FAIL` 时才调用 `btr_cur_pessimistic_insert()`**（[row0ins.cc:2572-2596](storage/innobase/row/row0ins.cc#L2572-L2596)）。也就是说「悲观下降」拿到的是更重的 Latch，但函数内部的第一次写尝试仍然走乐观路径，以避免不必要的分裂/合并。

下面按 Update、Insert、Delete 三类分别展开（Delete 的物理路径会在 `btr_cur_optimistic_delete` / `btr_cur_pessimistic_delete` 中触发第 4.5 节的合并）。

#### 4.3.1 Update

**一句话理解**：Update 的判断可以记成一句口诀：**字段大小没变就原地改；变了就删旧插新；删旧插新会让页太空或碰到大字段，就交给悲观路径。**

一次「修改非 Key 字段」的 Update 由 `btr_cur_optimistic_update()` 开始（[btr0cur.cc:3478-3718](storage/innobase/btr/btr0cur.cc#L3478-L3718)）。它的逻辑并不是简单地按「新值更大/更小」二分，而是按**字段大小是否变化、是否涉及外部存储字段**分派：

```cpp
// [btr0cur.cc:3531-3539] 节选：字段大小不变、不涉及外部存储 → 原地更新
if (!row_upd_changes_field_size_or_external(index, *offsets, update)) {
  /* The simplest and the most common case: the update does not
  change the size of any field and none of the updated fields is
  externally stored in rec or update ... */
  return (btr_cur_update_in_place(flags, cursor, *offsets, update, cmpl_info,
                                  thr, mtr));
}
```

**路径 A：原地更新 `btr_cur_update_in_place()`**（[btr0cur.cc:3313-3421](storage/innobase/btr/btr0cur.cc#L3313-L3421)）

- 适用于：新旧记录字段大小完全不变、且没有外部存储列（如 BLOB 指针变化）。
- 关键步骤：压缩页空间检查（3347-3358）→ `btr_cur_upd_lock_and_undo()`（3361）加记录锁并写 Undo（`btr_cur_upd_lock_and_undo()` 内部对聚簇索引调用 `trx_undo_report_row_operation(TRX_UNDO_MODIFY_OP)`，[btr0cur.cc:3075-3123](storage/innobase/btr/btr0cur.cc#L3075-L3123)）→ `row_upd_rec_sys_fields()` 改写系统列 `DATA_TRX_ID` / `DATA_ROLL_PTR`（3373；实现见 [row0upd.ic:136-164](storage/innobase/include/row0upd.ic#L136-L164)）→ `row_upd_rec_in_place()` 原地覆盖字段（3397）→ `btr_cur_update_in_place_log()` 写 Redo（3399）。
- 这是最简单、最廉价的路径，不改变任何记录的物理位置，因此不需要移动 Lock。

**路径 B：删旧 + 插新**（仍在 `btr_cur_optimistic_update()` 内）

- 若新旧字段大小不同（无论变大还是变小）、或涉及外部存储变化，则不能原地覆盖；此时：
  - 记录本身或更新值含有外部存储字段 → 直接返回 `DB_OVERFLOW`，交给悲观路径（3541-3557）；
  - 否则构造 `new_entry`、计算 `new_rec_size = rec_get_converted_size(index, new_entry)`（3571-3586）；
  - 若 `new_rec_size >= REC_MAX_DATA_SIZE` 或过大 → `DB_OVERFLOW`（3604-3618）；
  - 若删除旧记录、插入新记录后页面数据量低于合并阈值 `(page_get_data_size(page) - old_rec_size + new_rec_size < BTR_CUR_PAGE_COMPRESS_LIMIT(index))` → `DB_UNDERFLOW`（3620-3629）——注意即使新记录比旧记录小，也可能因为页太「空」而走悲观路径；
  - 估算整理后能否放下新记录（3631-3655），放不下 → `DB_OVERFLOW`。
- 通过检查后：加锁 + 写 Undo（3658-3665）→ **把该记录上的显式锁暂存到页 Infimum 记录上**（`lock_rec_store_on_page_infimum()`，3670-3672）→ `page_cur_delete_rec()` 删除旧记录（3676）→ 在新 `new_entry` 中写入 `DATA_ROLL_PTR` 与 `DATA_TRX_ID`（3680-3685）→ `btr_cur_insert_if_possible()` 插入新记录（3688，实现见 [btr0cur.cc:2516-2549](storage/innobase/btr/btr0cur.cc#L2516-L2549)）→ `lock_rec_restore_from_page_infimum()` 把锁恢复到新记录（3692-3694）。

> 需要指出：这里被删除与被插入的 Record 的 Key 完全一致，对 B+Tree 来说它们仍是同一条逻辑记录，只是因空间变化换了位置。新记录会继承老记录的 MVCC Undo 版本链（`DATA_ROLL_PTR` / `DATA_TRX_ID` 被重写并指向新的 Undo 版本）以及可能存在的记录锁（通过 Infimum 暂存再恢复）。另外 `btr_cur_prefetch_siblings()` 会在失败返回前异步预读左右兄弟页（3710-3714），为接下来的悲观操作做准备。

**路径 C：悲观更新 `btr_cur_pessimistic_update()`**（[btr0cur.cc:3759-4159](storage/innobase/btr/btr0cur.cc#L3759-L4159)）

- 函数开头**仍先调用一次 `btr_cur_optimistic_update()`**（3808-3810），只有返回 `DB_OVERFLOW` / `DB_UNDERFLOW` / `DB_ZIP_OVERFLOW` 时才走悲观路径（3812-3834）。
- 悲观路径处理的是：外部存储字段（Big Record：`dtuple_convert_big_rec()`，3863-3886）、需要分裂的大记录等。它已持有树级 Latch，因此可以预留足够 Extent 后重新安排记录：
  1. `fsp_reserve_free_extents()` 预留空间（`n_extents = cursor->tree_height / 16 + 3`，3952-3966）；
  2. 重写新 entry 的系统列（3968-3973）；
  3. `lock_rec_store_on_page_infimum()`（3987-3989）→ `page_cur_delete_rec()`（3998）→ `btr_cur_insert_if_possible()`（4002-4003）；
  4. 若仍放不下，调用 `btr_cur_pessimistic_insert()`（4092-4094，见下节），其中可能触发页分裂；
  5. 恢复锁（`lock_rec_restore_from_page_infimum()`，4133-4135），必要时修正 Supremum 上的锁状态（`btr_cur_pess_upd_restore_supremum()`，4142-4144）。

![Update 删旧插新：老 Record 进入 Free List（Garbage）](/images/mysql-btree/btree_update.png)

*图 4-1 一次 Update 将 Record 改大：删除老 Record（进入 Free List）后插入新 Record（原文配图）*

```mermaid
flowchart TD
    classDef start fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef decision fill:#FFFDE7,stroke:#F9A825,color:#795548
    classDef fast fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20
    classDef slow fill:#FFF3E0,stroke:#EF6C00,color:#E65100
    classDef fail fill:#FFEBEE,stroke:#C62828,color:#B71C1C

    U["UPDATE 一行"]:::start --> OU["乐观更新<br/>btr_cur_optimistic_update()"]:::slow
    OU --> SZ{"字段大小变了吗？<br/>有外部存储列吗？"}:::decision
    SZ -- "都没变" --> IP["原地更新<br/>btr_cur_update_in_place()<br/>加锁 + Undo + 原地改 + Redo"]:::fast
    SZ -- "变了" --> EXT{"涉及外部存储列？"}:::decision
    EXT -- "是" --> OVER["返回 DB_OVERFLOW"]:::fail
    EXT -- "否" --> CHK{"删旧后页还够满吗？<br/>新记录放得下吗？"}:::decision
    CHK -- "否" --> FAIL["返回 DB_UNDERFLOW / DB_OVERFLOW"]:::fail
    CHK -- "是" --> DI["删旧插新<br/>锁先暂存到 infimum<br/>page_cur_delete_rec()<br/>btr_cur_insert_if_possible()"]:::fast
    OVER --> PU["悲观更新<br/>btr_cur_pessimistic_update()<br/>（已持有树级 Latch）"]:::slow
    FAIL --> PU
    PU --> PI["删旧 → 悲观插入<br/>btr_cur_pessimistic_insert()<br/>可能分裂 / 树升高"]:::slow
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

#### 4.3.2 Insert

**一句话理解**：Insert 的思路是"**先塞塞看**"——乐观地在叶子页里做空间检查、加锁、写 Undo、页内插入；塞不下就返回 `DB_FAIL`，交给悲观路径去分裂。

**乐观插入 `btr_cur_optimistic_insert()`**（[btr0cur.cc:2661-2922](storage/innobase/btr/btr0cur.cc#L2661-L2922)）：调用者已持有叶子页的 X Latch（`BTR_MODIFY_LEAF` 或 `BTR_MODIFY_TREE` 下降后），假设页内空间足够、不会发生分裂。主要步骤：

1. **计算记录大小**：`rec_size = rec_get_converted_size(index, entry)`（2719）。如果记录太大需要外部存储，`dtuple_convert_big_rec()` 生成 `big_rec_vec` 并重新计算大小（2721-2732），返回 `big_rec` 交给上层写入外部页；压缩页还检查 `page_zip_is_too_big()`（2734-2740）。
2. **空间检查**：`max_size = page_get_max_insert_size_after_reorganize(page, 1)`；当页内有 `PAGE_GARBAGE` 时，若整理后的可用空间仍不足或小于 `BTR_CUR_PAGE_REORGANIZE_LIMIT` 且未整理空间也不足 → `goto fail` 返回 `DB_FAIL`（2768-2778）。另外还有一处针对**聚簇索引顺序插入**的预留空间检查：如果聚簇索引叶子页连续插入较多、剩余空间不足以容纳 `dict_index_get_space_reserve() + rec_size`，会主动触发分裂以为后续更新预留空间（2780-2791）。
3. **加锁与写 Undo**：`btr_cur_ins_lock_and_undo()`（2814）——先 `lock_rec_insert_check_and_lock()` 检查 GAP/插入意向锁冲突并处理隐式锁（[btr0cur.cc:2553-2629](storage/innobase/btr/btr0cur.cc#L2553-L2629)），再对聚簇索引 `trx_undo_report_row_operation(TRX_UNDO_INSERT_OP)` 写 Undo，并把生成的 `roll_ptr` 填入 entry 的 `DATA_ROLL_PTR`（2606-2626）。
4. **页内插入**：`page_cur_tuple_insert()` → `page_cur_insert_rec_low()` 完成 Free List 复用/Heap 分配、链表插入、Directory 维护（2836-2837）；若失败且页未压缩，会先 `btr_page_reorganize()` 再试一次（2863-2879）；仍失败则 `goto fail` 返回 `DB_FAIL` 并预读兄弟页（2754-2765）。
5. **收尾**：更新 AHI（忽略）、`lock_update_insert()` 让新记录继承后继记录上的 GAP 锁等（2890-2892，见 [Lock 文档](/posts/mysql/innodb-lock/)）、更新二级索引的 Insert Buffer 空闲位图（2894-2917，本文不展开）。

**悲观插入 `btr_cur_pessimistic_insert()`**（[btr0cur.cc:2929-3069](storage/innobase/btr/btr0cur.cc#L2929-L3069)）：调用者已持有 `index->lock`（X 或 SX）与路径上需要的页 Latch（`BTR_MODIFY_TREE`），允许改变树结构。主要步骤：

1. 同样做 `btr_cur_ins_lock_and_undo()`（2973-2977）。
2. **预留 Extent**：`n_extents = cursor->tree_height / 16 + 3`，`fsp_reserve_free_extents(&n_reserved, index->space, n_extents, FSP_NORMAL, mtr)`（2984-2990）——保证后面的分裂/根升高不会因为表空间没空间而失败（Extent 细节见第 6 章）。
3. 处理大记录 `big_rec_vec`（2993-3015）。
4. **判断是否分裂根页**：`dict_index_get_page(index) == btr_cur_get_block(cursor)->page.id.page_no()` 时调用 `btr_root_raise_and_insert()`，否则调用 `btr_page_split_and_insert()`（3017-3023）。
5. 收尾：对非聚簇索引更新页头 `PAGE_MAX_TRX_ID`（3040-3044）、`lock_update_insert()`（3058-3060）、释放预留的 Extent（3062-3064）。

```mermaid
flowchart TD
    classDef start fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef decision fill:#FFFDE7,stroke:#F9A825,color:#795548
    classDef ok fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20
    classDef slow fill:#FFF3E0,stroke:#EF6C00,color:#E65100

    I["INSERT 一条索引项"]:::start --> SEARCH["先定位<br/>btr_cur_search_to_nth_level()<br/>找到叶子页的插入位置"]:::start
    SEARCH --> OPT["乐观插入<br/>btr_cur_optimistic_insert()<br/>查空间 / 加锁 / 写 Undo / 页内插入"]:::ok
    OPT --> OK{"成功？"}:::decision
    OK -- "DB_SUCCESS" --> DONE["返回新插入的记录"]:::ok
    OK -- "DB_FAIL / 需要拆分" --> PES["悲观插入<br/>btr_cur_pessimistic_insert()<br/>树级 Latch + 预留 Extent"]:::slow
    PES --> ROOT{"当前页是根页？"}:::decision
    ROOT -- "是" --> RAISE["根页升高<br/>btr_root_raise_and_insert()<br/>树高 +1"]:::slow
    ROOT -- "否" --> SPLIT["页分裂<br/>btr_page_split_and_insert()<br/>可能二次分裂 / 向上级联"]:::slow
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

#### 4.3.3 Delete

**一句话理解**：Delete 分两层——先贴"已删除"标签（**Delete Mark**，逻辑删除，一句话就完事）；真正把记录摘掉、腾出空间，是后台 **Purge** 后来走的物理删除（本节讲的就是它）。

Delete 分为两步：**逻辑删除**（Delete Mark）与**物理删除**（Purge）。逻辑删除已在 [2.2](#22-基于-btree-的并发控制) 与 [4.1](#41-行操作到-btree-操作的转换) 讲过：`btr_cur_del_mark_set_clust_rec()` 在检查锁、写 Undo 后用 `btr_rec_set_deleted_flag(rec, page_zip, true)` 置位 `REC_INFO_DELETED_FLAG`，并重写 `DATA_TRX_ID` / `DATA_ROLL_PTR`（[btr0cur.cc:4296-4349](storage/innobase/btr/btr0cur.cc#L4296-L4349)）；二级索引用 `btr_cur_del_mark_set_sec_rec()`（[btr0cur.cc:4419-4455](storage/innobase/btr/btr0cur.cc#L4419-L4455)）。

真正的物理删除由后台 Purge 调用，走乐观/悲观两个版本：

**乐观删除 `btr_cur_optimistic_delete()` → `btr_cur_optimistic_delete_func()`**（[btr0cur.h:459-463](storage/innobase/include/btr0cur.h#L459-L463)、[btr0cur.cc:4525-4604](storage/innobase/btr/btr0cur.cc#L4525-L4604)）：调用者只持有叶子页 X Latch。它先通过 `btr_cur_can_delete_without_compress()` 判断删除后是否会导致页「太空」而需要合并：

```cpp
// [btr0cur.ic:137-162] 节选：删除后无需触发合并的判断
static inline bool btr_cur_can_delete_without_compress(
    btr_cur_t *cursor, ulint rec_size, mtr_t *mtr) {
  page_t *page = btr_cur_get_page(cursor);
  if ((page_get_data_size(page) - rec_size <
       BTR_CUR_PAGE_COMPRESS_LIMIT(cursor->index)) ||       // 将低于 merge_threshold
      ((btr_page_get_next(page, mtr) == FIL_NULL) &&
       (btr_page_get_prev(page, mtr) == FIL_NULL)) ||       // 本层只有这一页
      (page_get_n_recs(page) < 2)) {                        // 页将变空
    /* 只有当前页是根页时才允许「不合并」 */
    return (dict_index_get_page(cursor->index) == page_get_page_no(page));
  }
  return true;
}
```

- 若无需合并：`lock_update_delete()` 处理记录上的锁继承（4559）→ `page_cur_delete_rec()` 物理摘除记录（4567/4581）→ 更新 Change Buffer 空闲位图（忽略）。
- 若需要合并（或在压缩页上不满足条件）：返回 `false`，预读兄弟页（4593-4597），由调用方改用 `BTR_MODIFY_TREE` 重试悲观删除（Purge 中的分支切换见 [row0purge.cc:191-219](storage/innobase/row/row0purge.cc#L191-L219)）。

阈值常量（[btr0cur.h:608-611](storage/innobase/include/btr0cur.h#L608-L611)）：

```cpp
/** In the pessimistic delete, if the page data size drops below this
limit, merging it to a neighbor is tried */
#define BTR_CUR_PAGE_COMPRESS_LIMIT(index) \
  ((UNIV_PAGE_SIZE * (ulint)((index)->merge_threshold)) / 100)
```

`merge_threshold` 默认值是 50（[dict0mem.h:1064](storage/innobase/include/dict0mem.h#L1064)：`DICT_INDEX_MERGE_THRESHOLD_DEFAULT = 50`），可以按表或索引通过 `COMMENT='MERGE_THRESHOLD=40'` 修改为 1~50 中的任一值（解析逻辑见 [dict0dd.cc:3083-3105](storage/innobase/dict/dict0dd.cc#L3083-L3105) 与 [ha_innodb.cc:13710-13737](storage/innobase/handler/ha_innodb.cc#L13710-L13737)）。注意它比较的是「页面有效数据字节数 `page_get_data_size()`」与「`UNIV_PAGE_SIZE * merge_threshold / 100`」，而非简单的记录条数。

**悲观删除 `btr_cur_pessimistic_delete()`**（[btr0cur.cc:4606-4816](storage/innobase/btr/btr0cur.cc#L4606-L4816)）：调用者持有树级 Latch 与必要页 Latch（含兄弟页），允许合并。主要步骤：

1. 若记录含外部存储字段，先释放其 LOB 空间（4650-4684，本文从略）。
2. 没预留 Extent 时先 `fsp_reserve_free_extents()`（`n_extents = cursor->tree_height / 32 + 1`，4686-4700）——因为合并时可能要先往父页插入更新的 node_ptr。
3. 若页上只剩 1 条记录且不是根页 → `btr_discard_page()` 直接丢弃整页（4702-4712）。
4. `lock_update_delete()` 把锁继承给后继（4714-4716）。
5. 若删除的是**非叶子页最左的 node_ptr**（`level > 0 && rec == 第一条用户记录`，4720-4780）：
   - 该页没有左兄弟 → 把新的最左 node_ptr 标记为 `REC_INFO_MIN_REC_FLAG`（`btr_set_min_rec_mark()`，4734）；
   - 否则先在父页删除旧的 node_ptr（`btr_node_ptr_delete()`，4770），再用新首条记录构造 node_ptr 并插回父页（`dict_index_build_node_ptr()` + `btr_insert_on_non_leaf_level()`，4772-4776）——这一步可能导致父页分裂。
6. `page_cur_delete_rec()` 删除记录（4784）。
7. 调用 `btr_cur_compress_if_useful()`（4797）→ 视情况进入 [4.5](#45-btree-的节点合并及树高度降低) 的 `btr_compress()` 触发合并/降层。
8. 若是叶子页且不是 online DDL，可以提前释放 `index->lock`（4800-4807），减少树锁持有时间。

> 原文提到「新值需要的空间更大会先删老 Record 再插新 Record」「Delete 先乐观，判断是否需要触发 Page 合并，若需要则悲剧删除」；源码总体一致，但要注意两点精确化：① `btr_cur_optimistic_update()` 是按「字段大小是否变化 + 是否外部存储」分派，而不是单纯按新旧值大小；② 合并阈值比较的是**页面数据字节数**（`page_get_data_size`）而非记录数。

### 4.4 B+Tree 的节点分裂及树高度上升

**一句话理解**：页满了就"分家"（分裂成两页，有时要拆两次变成三页），并把新页的"门牌"（node_ptr）登记到父页；父页也满了就继续往上，直到根页。根页分裂很巧妙：**原根页号不动，把内容搬去新页，让新页当根的唯一孩子，再对新页做分裂**，最后树高 +1。

当当前 Page 的空间无法放下要插入的 Record 时，就需要触发 Page 分裂。由于 B+Tree 的所有 Value 都只存在于叶子节点，通常情况下节点分裂都是从**叶子节点的分裂**发起的：叶子节点分裂后，新页面的 node_ptr 插入父节点，导致级联的上层 Page 分裂。除此之外还有一种情况：删除下层节点的第一项会使其在父节点中的边界 Key 发生变化，父节点中需要删除旧 Key、插入新 Key，而这个**插入动作**同样可能触发父节点的分裂。

整个分裂算法由 `btr_page_split_and_insert()` 完成（[btr0btr.cc:2315-2692](storage/innobase/btr/btr0btr.cc#L2315-L2692)），下面先看一个「分裂前置动作」，再按源码的 8 个步骤展开。

#### 4.4.1 先尝试右侧兄弟：`btr_insert_into_right_sibling()`

**一句话理解**：动手分裂前，先试个便宜的办法——如果插入位置刚好在**页尾**，而且右边还有**兄弟页**，那就直接把新记录塞给右兄弟，省掉一次分裂。

`btr_page_split_and_insert()` 的第一步并不是直接分裂，而是先调用 `btr_insert_into_right_sibling()`（[btr0btr.cc:2383-2389](storage/innobase/btr/btr0btr.cc#L2383-L2389)，定义在 [btr0btr.cc:2202-2306](storage/innobase/btr/btr0btr.cc#L2202-L2306)）：

- 只有当游标位于**本页最后**（`next` 指向 Supremum）且存在右兄弟页时才尝试（[btr0btr.cc:2216-2219](storage/innobase/btr/btr0btr.cc#L2216-L2219)）。这正是「插入位置在页尾」的顺序追加场景。
- X-latch 右兄弟页并搜索插入点（[btr0btr.cc:2230-2249](storage/innobase/btr/btr0btr.cc#L2230-L2249)），`page_cur_tuple_insert()` 成功后，新记录成为右兄弟页的**第一条记录**。
- 由于右兄弟页的首条记录变了，它在父页中的 node_ptr Key 也必须跟着变：先对父页中右兄弟的旧 node_ptr 做 `btr_cur_pessimistic_delete()`（`BTR_CREATE_FLAG` 不做锁/undo），再用新的首条记录构造 node_ptr 并通过 `btr_insert_on_non_leaf_level()` 插回父页（[btr0btr.cc:2272-2288](storage/innobase/btr/btr0btr.cc#L2272-L2288)）。这一步的「父页删旧 node_ptr + 插新 node_ptr」就可能引发父页的**合并或分裂**；删完旧 node_ptr 后如果没触发压缩，还会调用 `btr_cur_compress_if_useful(&next_father_cursor, false, mtr)`（[btr0btr.cc:2280-2282](storage/innobase/btr/btr0btr.cc#L2280-L2282)）——这就是原文在「合并」章节提到的那种「插入操作也可能触发合并」的例外来源。

#### 4.4.2 分裂主流程：`btr_page_split_and_insert()`

**一句话理解**：分裂可以记成 8 步：**试右兄弟 → 选切分点 → 领新页 → 改树结构挂上新页 → 搬记录 → 插入 tuple**；一次放不下就重来一次（一分为三）。

该函数要求 mtr 已持有树级 X/SX Latch，并且调用者已保证有足够的空闲页（至少 2 页，分裂「必须成功、不可回滚」）。8 个步骤（对应函数内有编号的注释）：

**（1）确定 `split_rec`、分裂方向与目标页 hint**（[btr0btr.cc:2393-2431](storage/innobase/btr/btr0btr.cc#L2393-L2431)）

`split_rec` 是「分裂后迁移到上半页（新页）的第一条记录」。首次尝试（`n_iterations == 0`）的选择逻辑：

```cpp
// [btr0btr.cc:2396-2431] 节选（有省略）：选择 split_rec
insert_left = false;
if (n_iterations > 0) {
  // 第二次分裂：参考待插入 tuple 大小，算一个必然放得下的切分点
  direction = FSP_UP;
  hint_page_no = page_no + 1;
  split_rec = btr_page_get_split_rec(cursor, tuple);
  if (split_rec == nullptr) {
    insert_left = btr_page_tuple_smaller(cursor, tuple, offsets, n_uniq, heap);
  }
} else if (btr_page_get_split_rec_to_right(cursor, &split_rec)) {
  direction = FSP_UP;
  hint_page_no = page_no + 1;
} else if (btr_page_get_split_rec_to_left(cursor, &split_rec)) {
  direction = FSP_DOWN;
  hint_page_no = page_no - 1;
} else {
  direction = FSP_UP;
  hint_page_no = page_no + 1;
  if (page_get_n_recs(page) > 1) {
    split_rec = page_get_middle_rec(page);      // 常规：从中间一刀切
  } else if (btr_page_tuple_smaller(cursor, tuple, offsets, n_uniq, heap)) {
    split_rec = page_rec_get_next(page_get_infimum_rec(page));
  } else {
    split_rec = nullptr;                        // tuple 将作为新页第一条
  }
}
```

原文强调的**顺序插入启发式**就在这里（基于 Index Header 上的 `PAGE_LAST_INSERT`）：

- **`btr_page_get_split_rec_to_right()`**（[btr0btr.cc:1713-1759](storage/innobase/btr/btr0btr.cc#L1713-L1759)）：若 `PAGE_LAST_INSERT == insert_point`（本次插入紧跟在上一 次插入记录之后），源码注释称之为 eager heuristics，认为「这里存在顺序插入模式」。此时方向为 `FSP_UP`，并且：如果插入点后面只剩 Supremum 或再下一条就是 Supremum，就直接以新记录为界（`*split_rec = nullptr`，新记录成为新页第一条）；否则 `*split_rec = next_next_rec`，把插入点之后的记录几乎全部搬到新页，**只保留 1 条在旧页**——注释解释这是为了让顺序插入还能继续利用 AHI 的检查。
- **`btr_page_get_split_rec_to_left()`**（[btr0btr.cc:1675-1708](storage/innobase/btr/btr0btr.cc#L1675-L1708)）：若 `PAGE_LAST_INSERT == page_rec_get_next(insert_point)`（上一次插入是本次插入的后一条），认为插入在向左侧汇聚，方向为 `FSP_DOWN`：`*split_rec = insert_point`（除非 insert_point 已是 Infimum 或第一条用户记录，此时取 `page_rec_get_next(insert_point)`）。
- **常规路径**：`page_get_middle_rec(page)`（[page0page.ic:436-445](storage/innobase/include/page0page.ic#L436-L445)）返回 `page_rec_get_nth(page, (n_recs + PAGE_HEAP_NO_USER_LOW) / 2)`，即从中间位置一分为二，方向 `FSP_UP`。

> 若在主键自增等顺序插入场景中永远从中间分裂，前面的 Page 就永远只有一半数据，整个 B+Tree 的空间利用率会掉到约 50%。InnoDB 用上述基于 `PAGE_LAST_INSERT` 的启发式避免了这一点——原文「直接从这个插入的位置来做分裂」。

**（2）分配并初始化新页**（[btr0btr.cc:2433-2445](storage/innobase/btr/btr0btr.cc#L2433-L2445)）

```cpp
new_block = btr_page_alloc(cursor->index, hint_page_no, direction,
                           btr_page_get_level(page), mtr, mtr);
if (!new_block) return nullptr;
new_page = buf_block_get_frame(new_block);
btr_page_create(new_block, new_page_zip, cursor->index,
                btr_page_get_level(page), mtr);
```

`btr_page_alloc()`（宏 → `btr_page_alloc_priv()`，[btr0btr.cc:468-486](storage/innobase/btr/btr0btr.cc#L468-L486)）会根据 `level` 选择根页上的 `PAGE_BTR_SEG_LEAF`（叶子页 segment）或 `PAGE_BTR_SEG_TOP`（非叶子页 segment）来分配新页（[btr0btr.cc:407-452](storage/innobase/btr/btr0btr.cc#L407-L452)），`hint_page_no` 与 `direction` 提示分配器尽量分配相邻的页（文件组织见第 6 章）。

**（3）计算 `first_rec` / `move_limit` 与新记录落点**（[btr0btr.cc:2447-2480](storage/innobase/btr/btr0btr.cc#L2447-L2480)）

- `split_rec != nullptr`：`first_rec = move_limit = split_rec`，并用 `cmp_dtuple_rec(tuple, split_rec, ...)` 判断 `insert_left`（元组应插下半页还是上半页，[btr0btr.cc:2451-2457](storage/innobase/btr/btr0btr.cc#L2451-L2457)）。
- 第二次分裂且 `split_rec == nullptr` 且 `insert_left`：`first_rec` 为原首条用户记录，`move_limit` 为游标记录的后继。
- 其余（`insert_empty`）：直接把 tuple 转换到临时缓冲，`first_rec` 是这条 tuple 的物理记录，`move_limit` 为游标记录的后继（[btr0btr.cc:2471-2480](storage/innobase/btr/btr0btr.cc#L2471-L2480)）。

**（4）先做树结构修改：`btr_attach_half_pages()`**（[btr0btr.cc:2482-2485](storage/innobase/btr/btr0btr.cc#L2482-L2485)，实现 [btr0btr.cc:2024-2162](storage/innobase/btr/btr0btr.cc#L2024-L2162)）

- 根据 `direction` 确定 lower/upper 页：`FSP_DOWN` 时 `new_block` 是下半页，需要先找到父亲并**把父页中指向原页的 child page no 改为 `new_block`**（[btr0btr.cc:2057-2078](storage/innobase/btr/btr0btr.cc#L2057-L2078)）；`FSP_UP` 时原页是下半页、`new_block` 是上半页。
- 为上半页构造 node_ptr：`dict_index_build_node_ptr(index, split_rec, upper_page_no, heap, level)`（[btr0btr.cc:2112-2113](storage/innobase/btr/btr0btr.cc#L2112-L2113)），并通过 **`btr_insert_on_non_leaf_level()`** 插到父页（[btr0btr.cc:2118-2119](storage/innobase/btr/btr0btr.cc#L2118-L2119)）——这一步会**递归**地触发上层页的分裂。
- 修改同层兄弟链表：X-latch 需要改 `prev/next` 指针的相邻页（[btr0btr.cc:2088-2103](storage/innobase/btr/btr0btr.cc#L2088-L2103)），把 lower 的 next 指向 upper、upper 的 prev 指向 lower，并修正前驱/后继页的链接（[btr0btr.cc:2124-2161](storage/innobase/btr/btr0btr.cc#L2124-L2161)）。
- 分裂完成后，如果估算新 tuple 一定能放进对应半页（`btr_page_insert_fits()`，[btr0btr.cc:1876-1952](storage/innobase/btr/btr0btr.cc#L1876-L1952)、[btr0btr.cc:2492-2505](storage/innobase/btr/btr0btr.cc#L2492-L2505)），且是叶子页且非 online DDL，则可以**提前释放 `index->lock`**（[btr0btr.cc:2507-2515](storage/innobase/btr/btr0btr.cc#L2507-L2515)），减少树锁竞争——此时后续只是页内搬记录与插入，不再改树结构。

**（5）迁移记录**（[btr0btr.cc:2517-2602](storage/innobase/btr/btr0btr.cc#L2517-L2602)）

- `FSP_DOWN`：`page_move_rec_list_start(new_block, block, move_limit, ...)` 把 `move_limit` 之前的记录搬到新下半页；压缩页失败时退化为 `page_zip_copy_recs` + 批量删除；同时用 `lock_move_rec_list_start` 迁移锁表、`lock_update_split_left` 更新记录锁（[btr0btr.cc:2518-2559](storage/innobase/btr/btr0btr.cc#L2518-L2559)）。
- `FSP_UP`：`page_move_rec_list_end(new_block, block, move_limit, ...)` 把 `move_limit` 及之后的记录搬到新上半页；`lock_update_split_right`（[btr0btr.cc:2560-2602](storage/innobase/btr/btr0btr.cc#L2560-L2602)）。
- 两者在压缩页上的兜底逻辑都会调用 `btr_search_update_hash_on_move()` 维护 AHI（本文略）。

**（6）~（8）定位并插入、整理后重试、失败则二次分裂**（[btr0btr.cc:2614-2674](storage/innobase/btr/btr0btr.cc#L2614-L2674)）

- 根据 `insert_left` 选择 `insert_block`（左半页或右半页），`page_cur_search()` + `page_cur_tuple_insert()` 尝试插入（[btr0btr.cc:2617-2629](storage/innobase/btr/btr0btr.cc#L2617-L2629)）。
- 若放不下：非压缩页先 `btr_page_reorganize()` 再试一次（[btr0btr.cc:2650-2656](storage/innobase/btr/btr0btr.cc#L2650-L2656)）。
- 仍放不下：`n_iterations++` 并 `goto func_start`（[btr0btr.cc:2658-2674](storage/innobase/btr/btr0btr.cc#L2658-L2674)）。第二次走到 `n_iterations > 0` 分支时，`btr_page_get_split_rec(cursor, tuple)`（[btr0btr.cc:1761-1871](storage/innobase/btr/btr0btr.cc#L1761-L1871)）会同时把待插入 tuple 的大小算进去，沿记录链累计左半空间，选出一个**分裂后必然放得下**的 `split_rec`。因此「一个节点的分裂有可能分裂成三个节点」；非压缩页的断言 `ut_ad(n_iterations < 2 || buf_block_get_page_zip(insert_block))` 表明普通页最多两轮分裂（一分为三）（[btr0btr.cc:2669-2671](storage/innobase/btr/btr0btr.cc#L2669-L2671)）。

```mermaid
%%{init: {"theme":"base","themeVariables":{"actorBkg":"#E3F2FD","actorBorder":"#1565C0","actorTextColor":"#0D47A1","signalColor":"#37474F","signalTextColor":"#263238","noteBkgColor":"#FFF8E1","noteBorderColor":"#F9A825","noteTextColor":"#5D4037","activationBkgColor":"#E8F5E9","activationBorderColor":"#2E7D32"}}}%%
sequenceDiagram
    autonumber
    participant S as 分裂流程 btr_page_split_and_insert
    participant R as 右兄弟页
    participant N as 新页
    participant P as 父页

    rect rgb(227, 242, 253)
    Note over S,R: 先试便宜的：页尾插入且有右兄弟
    S->>R: btr_insert_into_right_sibling()
    alt 右兄弟放得下
        S->>P: 删右兄弟旧 node_ptr<br/>按新首记录插新 node_ptr（父页可能跟着 SMO）
    else 右兄弟也放不下 → 正式分裂
        S->>S: 选切分点 split_rec / 方向 / 目标页 hint
        S->>N: 分配新页 btr_page_alloc() + btr_page_create()
        S->>P: btr_attach_half_pages()<br/>挂上 upper 的 node_ptr（父页递归处理）
        S->>N: 迁移记录 page_move_rec_list_start/end()
        S->>S: 定位并插入 page_cur_tuple_insert()
        alt 还是放不下
            S->>S: btr_page_reorganize() 再试一次
            S->>S: 仍失败 → n_iterations++，重来（一分为三）
        end
    end
    end
```

![B+Tree 页分裂过程](/images/mysql-btree/split.png)

*图 4-2 B+Tree 页分裂：分配新页、挂入父节点、迁移记录、再插入 tuple（原文配图）*

#### 4.4.3 级联分裂：`btr_insert_on_non_leaf_level()` 到根页

**一句话理解**：新页的 node_ptr 要插进父页；父页满了就再分裂、再往上报——像多米诺骨牌一样沿父链向上传导，直到某层放得下，或者一路传到根页。

把新 node_ptr 插入父页的统一入口是 `btr_insert_on_non_leaf_level()`（[btr0btr.cc:1962-2020](storage/innobase/btr/btr0btr.cc#L1962-L2020)）：

1. 以 `BTR_CONT_MODIFY_TREE` 在 **`level + 1` 层**调用 `btr_cur_search_to_nth_level()` 定位父页中的插入位置（[btr0btr.cc:1982-1985](storage/innobase/btr/btr0btr.cc#L1982-L1985)）——注意 `BTR_CONT_MODIFY_TREE` 表示「已经持有树锁，搜索时无需重新获取」。
2. 先调用 `btr_cur_optimistic_insert()`（非叶子页也复用同一套乐观插入代码，[btr0btr.cc:2000-2002](storage/innobase/btr/btr0btr.cc#L2000-L2002)）；若返回 `DB_FAIL`，再调用 `btr_cur_pessimistic_insert()`（[btr0btr.cc:2004-2008](storage/innobase/btr/btr0btr.cc#L2004-L2008)）——后者在其内部看到页号是根页时会调用 `btr_root_raise_and_insert()`，否则调用 `btr_page_split_and_insert()`，于是分裂沿着父链**逐层向上级联**。

```mermaid
flowchart TD
    classDef leafstep fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20
    classDef parentstep fill:#FFF3E0,stroke:#EF6C00,color:#E65100
    classDef decision fill:#FFFDE7,stroke:#F9A825,color:#795548
    classDef ok fill:#E3F2FD,stroke:#1565C0,color:#0D47A1
    classDef grow fill:#FFEBEE,stroke:#C62828,color:#B71C1C

    A["子页放不下<br/>btr_page_split_and_insert()"]:::leafstep --> B["btr_attach_half_pages()<br/>为新页构造 upper node_ptr"]:::leafstep
    B --> C["btr_insert_on_non_leaf_level(level+1)<br/>把 node_ptr 插进父页"]:::parentstep
    C --> D["BTR_CONT_MODIFY_TREE 定位父页插入点"]:::parentstep
    D --> E["先试乐观插入<br/>btr_cur_optimistic_insert()"]:::parentstep
    E --> F{"成功？"}:::decision
    F -- "是" --> DONE["本层分裂完成"]:::ok
    F -- "DB_FAIL" --> G["悲观插入<br/>btr_cur_pessimistic_insert()"]:::parentstep
    G --> H{"父页是根页？"}:::decision
    H -- "否" --> I["在该层再分裂<br/>继续向更上层级联"]:::parentstep
    H -- "是" --> J["btr_root_raise_and_insert()<br/>根页升高，树高 +1"]:::grow
    I --> C
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

#### 4.4.4 根页分裂与树高上升：`btr_root_raise_and_insert()`

**一句话理解**：根分裂的唯一目标是"树高 +1"，但数据字典里记着的根页号 `dict_index_t::page` 不能变——所以做法是**把根的内容挪到新页，根页原地升一层、只挂一个指向新页的孩子，再让新页按老办法分裂**。

只有根页的分裂会改变整棵树的高度。`btr_root_raise_and_insert()`（[btr0btr.cc:1492-1670](storage/innobase/btr/btr0btr.cc#L1492-L1670)）采用了一个很巧妙的策略：**保留原 Root 的页号不变**——因为 Root 页号记录在数据字典 `dict_index_t::page` 中，且 Root 页里还有两个 Segment Header，InnoDB 不希望根分裂导致这些信息变化。具体步骤：

1. **分配新页**（与原 Root 同层）：`new_block = btr_page_alloc(index, 0, FSP_NO_DIR, level, mtr, mtr)`（[btr0btr.cc:1546-1548](storage/innobase/btr/btr0btr.cc#L1546-L1548)），并 `btr_page_create()`、把 `next/prev` 置为 `FIL_NULL`。

```cpp
// [btr0btr.cc:1542-1565] 节选（有省略）：根分裂先复制 Root 内容到新页
/* Allocate a new page to the tree. Root splitting is done by first
moving the root records to the new page, emptying the root, putting
a node pointer to the new page, and then splitting the new page. */
level = btr_page_get_level(root);
new_block = btr_page_alloc(index, 0, FSP_NO_DIR, level, mtr, mtr);
...
btr_page_create(new_block, new_page_zip, index, level, mtr);
btr_page_set_next(new_page, new_page_zip, FIL_NULL, mtr);
btr_page_set_prev(new_page, new_page_zip, FIL_NULL, mtr);
```

2. **拷贝 Root 原有记录到新页**：`page_copy_rec_list_end(new_block, root_block, page_get_infimum_rec(root), ...)`（或压缩页 `page_zip_copy_recs`），并 `lock_move_rec_list_end()` 迁移锁、`lock_update_root_raise()` 处理根页锁继承（[btr0btr.cc:1567-1601](storage/innobase/btr/btr0btr.cc#L1567-L1601)）。
3. **构造指向新页的 node_ptr**：用新页的第一条记录构造，并打上 `REC_INFO_MIN_REC_FLAG`（因为它将成为新一层的最左记录，[btr0btr.cc:1603-1626](storage/innobase/btr/btr0btr.cc#L1603-L1626)）。
4. **清空 Root 并升高一层**：`btr_page_empty(root_block, root_page_zip, index, level + 1, mtr)`（[btr0btr.cc:1628-1629](storage/innobase/btr/btr0btr.cc#L1628-L1629)）——Root 页号、Segment Header 全部保留，仅把 `PAGE_LEVEL` 设为 `level + 1`，再把 `next/prev` 设为 `FIL_NULL`。
5. **把 node_ptr 插入 Root**（[btr0btr.cc:1641-1646](storage/innobase/btr/btr0btr.cc#L1641-L1646)）：此时 Root 页只有这一条 node_ptr 记录，页面必然放得下。
6. **在新子页上执行常规分裂并插入**：`page_cur_search(new_block, index, tuple, page_cursor)`（[btr0btr.cc:1658-1659](storage/innobase/btr/btr0btr.cc#L1658-L1659)）→ `btr_page_split_and_insert(flags, cursor, offsets, heap, tuple, mtr)`（[btr0btr.cc:1661-1669](storage/innobase/btr/btr0btr.cc#L1661-L1669)）。分裂完成后 Root 拥有两个子页，树高 +1，Root 页号保持不变。

```mermaid
flowchart LR
    classDef old fill:#FFF3E0,stroke:#EF6C00,color:#E65100
    classDef mid fill:#E3F2FD,stroke:#1565C0,color:#0D47A1
    classDef new fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20

    subgraph BEFORE["① 根分裂前"]
        R0["Root 页（page_no = N, level = L）<br/>完整记录 R1..Rk"]:::old
    end
    subgraph MID["②~⑤ 拷贝 + 清空 + 挂上唯一子节点"]
        R1["Root 页（page_no = N, level = L+1）<br/>仅 1 条 node_ptr（带 MIN_REC 标记）"]:::mid --> N1["新页（page_no = M, level = L）<br/>拷贝了 R1..Rk"]:::new
    end
    subgraph AFTER["⑥ 对新页做 btr_page_split_and_insert"]
        R2["Root 页（page_no = N, level = L+1）<br/>2 条 node_ptr"]:::mid --> A1["页 M<br/>R1..Ri"]:::new
        R2 --> A2["新页 M'（level = L）<br/>Ri+1..Rk + 待插记录"]:::new
        A1 <-->|"NEXT / PREV"| A2
    end
    BEFORE ==> MID ==> AFTER
    style BEFORE fill:#FFF8E1,stroke:#FFB300,color:#5D4037
    style MID fill:#E3F2FD,stroke:#90CAF9,color:#0D47A1
    style AFTER fill:#E8F5E9,stroke:#A5D6A7,color:#1B5E20
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

> 非叶子页的分裂与叶子页共用同一个 `btr_page_split_and_insert()`：它按 `btr_page_get_level(page)` 创建新页、按 node_ptr 记录进行分裂；区别只是分裂出的 node_ptr 会被插入再上一层，从而把「叶子分裂 → 父分裂 → … → 根分裂」串成一条级联链。

---

### 4.5 B+Tree 的节点合并及树高度降低

**一句话理解**：删除后如果页面数据量跌破阈值（默认页大小的 50%），就试着和左/右兄弟"合租"；如果这一层只剩它一页，就干脆把记录搬进父页，让树矮一层。合并和分裂一样，也可能沿着父页一路向上传导。

从 Page 上物理删除 Record 时，如果造成 Page 的有效数据量低于 `merge_threshold`（默认 50%，可配置 1~50），就会触发节点合并。与分裂对称：大多数节点合并由叶子页删除触发，如需删除父节点中的元素，则可能级联触发上层合并。但同样存在例外：插入时如果当前页放不下、且插入位置在页尾，会先尝试 `btr_insert_into_right_sibling()`；成功后会先删除父页中右兄弟的旧 node_ptr，这个**删除**操作就可能让父页低于阈值而触发合并（[btr0btr.cc:2272-2282](storage/innobase/btr/btr0btr.cc#L2272-L2282)）。

#### 4.5.1 入口：`btr_cur_compress_if_useful()` 与合并推荐

**一句话理解**：删完记录先问一句"**这页还够满吗？**"——不够满（低于 `merge_threshold`）或本层只剩一页，就去 `btr_compress()` 找兄弟合并；够满就到此为止。

物理删除路径（`btr_cur_pessimistic_delete()` 在 [btr0cur.cc:4797](storage/innobase/btr/btr0cur.cc#L4797) 删完记录后）调用 `btr_cur_compress_if_useful()`（[btr0cur.cc:4487-4523](storage/innobase/btr/btr0cur.cc#L4487-L4523)），后者先用 `btr_cur_compress_recommendation()` 判断是否值得合并（[btr0cur.ic:107-132](storage/innobase/include/btr0cur.ic#L107-L132)）：

```cpp
// [btr0cur.ic:107-132] 节选
static inline bool btr_cur_compress_recommendation(btr_cur_t *cursor,
                                                   mtr_t *mtr) {
  const page_t *page = btr_cur_get_page(cursor);
  ...
  if ((page_get_data_size(page) < BTR_CUR_PAGE_COMPRESS_LIMIT(cursor->index)) ||
      ((btr_page_get_next(page, mtr) == FIL_NULL) &&
       (btr_page_get_prev(page, mtr) == FIL_NULL))) {
    /* 页填充率低于 merge_threshold，或本层只剩这一页；根页除外 */
    return (dict_index_get_page(cursor->index) != page_get_page_no(page));
  }
  return false;
}
```

满足条件且不是根页时，进入 **`btr_compress()`**（[btr0btr.cc:3033-3489](storage/innobase/btr/btr0btr.cc#L3033-L3489)）：

1. 通过 `btr_page_get_father_block()` 定位父页中的 node_ptr（[btr0btr.cc:3107-3109](storage/innobase/btr/btr0btr.cc#L3107-L3109)）。
2. 如果 `left_page_no == FIL_NULL && right_page_no == FIL_NULL`，说明本页是当前 level 上**唯一的 Page**，转 `btr_lift_page_up()` 直接降低树高（[btr0btr.cc:3116-3122](storage/innobase/btr/btr0btr.cc#L3116-L3122)）。
3. 否则用 `btr_can_merge_with_page()` 依次检查左右兄弟能否容纳本页的全部记录（[btr0btr.cc:3132-3142](storage/innobase/btr/btr0btr.cc#L3132-L3142)）：

```cpp
// [btr0btr.cc:4672-4749] 节选（有省略）：判断兄弟页能否容纳本页
static bool btr_can_merge_with_page(btr_cur_t *cursor, page_no_t page_no,
                                    buf_block_t **merge_block, mtr_t *mtr) {
  if (page_no == FIL_NULL) { *merge_block = nullptr; return false; }
  ...
  mblock = btr_block_get(page_id, page_size, RW_X_LATCH, UT_LOCATION_HERE,
                         index, mtr);                 // X-latch 目标兄弟页
  mpage = buf_block_get_frame(mblock);
  n_recs = page_get_n_recs(page);
  data_size = page_get_data_size(page);
  max_ins_size_reorg = page_get_max_insert_size_after_reorganize(mpage, n_recs);
  if (data_size > max_ins_size_reorg) goto error;     // 整理后也放不下
  ...
  max_ins_size = page_get_max_insert_size(mpage, n_recs);
  if (data_size > max_ins_size) {                     // 先尝试整理兄弟页
    if (!btr_page_reorganize_block(false, page_zip_level, mblock, index, mtr))
      goto error;
    ...
  }
  *merge_block = mblock;
  return true;
}
```

4. **合并到左兄弟**（`is_left == true`，[btr0btr.cc:3179-3260](storage/innobase/btr/btr0btr.cc#L3179-L3260)）：
   - `page_copy_rec_list_start(merge_block, block, page_get_supremum_rec(page), index, mtr)` 把本页所有记录拷贝到左兄弟（[btr0btr.cc:3208-3209](storage/innobase/btr/btr0btr.cc#L3208-L3209)）；
   - `btr_level_list_remove(space, page_size, page, index, mtr)` 把本页从同层双向链表中摘除，修正前后兄弟的 `prev/next`（[btr0btr.cc:3218](storage/innobase/btr/btr0btr.cc#L3218)，函数 [btr0btr.cc:2700-2743](storage/innobase/btr/btr0btr.cc#L2700-L2743)）；
   - `btr_node_ptr_delete(index, block, mtr)` 在父页删除本页的 node_ptr（[btr0btr.cc:3252](storage/innobase/btr/btr0btr.cc#L3252)）——它内部调用 `btr_cur_pessimistic_delete()` + `btr_cur_compress_if_useful()`（[btr0btr.cc:2844-2861](storage/innobase/btr/btr0btr.cc#L2844-L2861)），因此**父页可能递归地继续合并**；
   - `lock_update_merge_left()` 处理锁表继承（[btr0btr.cc:3254](storage/innobase/btr/btr0btr.cc#L3254)）。
5. **合并到右兄弟**（`is_left == false`，[btr0btr.cc:3261-3399](storage/innobase/btr/btr0btr.cc#L3261-L3399)）：
   - `page_copy_rec_list_end(merge_block, block, page_get_infimum_rec(page), cursor->index, mtr)` 把本页记录拷贝到右兄弟（[btr0btr.cc:3305-3306](storage/innobase/btr/btr0btr.cc#L3305-L3306)）；
   - `btr_level_list_remove()` 从同层链表摘除本页（[btr0btr.cc:3335](storage/innobase/btr/btr0btr.cc#L3335)）；
   - 把父页中指向本页的 child page no 改为 `right_page_no`（`btr_node_ptr_set_child_page_no()`，[btr0btr.cc:3342-3344](storage/innobase/btr/btr0btr.cc#L3342-L3344)）；
   - 再删除右兄弟在父页中的 node_ptr：`btr_cur_pessimistic_delete(&err, true, &cursor2, BTR_CREATE_FLAG, ...)`（[btr0btr.cc:3386-3389](storage/innobase/btr/btr0btr.cc#L3386-L3389)）；`lock_update_merge_right()`（[btr0btr.cc:3396](storage/innobase/btr/btr0btr.cc#L3396)）。
6. 最后 `btr_page_free(index, block, mtr)` 把本页归还给对应 segment（[btr0btr.cc:3459](storage/innobase/btr/btr0btr.cc#L3459)，详见 [6.4](#64-分配与释放从-btree-到文件)）。

#### 4.5.2 本层只剩一页：`btr_lift_page_up()` 与树高降低

**一句话理解**：这一层只剩一个页（没有兄弟姐妹可合并）时，就把它整页"搬进父页"，父页接管这一层，树高就减少一层——相当于把楼梯抽掉一级。

当要合并的节点已经没有左右兄弟（`prev == FIL_NULL && next == FIL_NULL`，即它是该 level 上唯一的 Page，例如作为根的唯一子页）时，不能与兄弟合并，只能**把它与父页合并**：将本页的记录上移到父页，使父页接管该层、整棵树高度 -1。实现见 `btr_lift_page_up()`（[btr0btr.cc:2866-3031](storage/innobase/btr/btr0btr.cc#L2866-L3031)）：

1. 找到父页（`btr_page_get_father_block()`，[btr0btr.cc:2893-2910](storage/innobase/btr/btr0btr.cc#L2893-L2910)）；若本页是叶子且父页同样已是其层级的唯一页（`lift_father_up`），需要先把父页上移，以保证后面释放页时 `page_level` 与 segment 记录一致（[btr0btr.cc:2912-2954](storage/innobase/btr/btr0btr.cc#L2912-L2954)）。
2. `btr_page_empty(father_block, father_page_zip, index, page_level, mtr)`：清空父页，并把父页的 level 设为原页的 level（[btr0btr.cc:2961-2963](storage/innobase/btr/btr0btr.cc#L2961-L2963)）。
3. 把本页所有记录拷入父页：`page_copy_rec_list_end(father_block, block, page_get_infimum_rec(page), ...)`（压缩页用 `page_zip_copy_recs`），同步迁移锁表与 AHI（`lock_move_rec_list_end()` + `lock_update_copy_and_discard()`，[btr0btr.cc:2965-3001](storage/innobase/btr/btr0btr.cc#L2965-L3001)）。
4. 沿祖先链把每一层的 `PAGE_LEVEL` 减 1：`btr_page_set_level(page, page_zip, page_level, mtr)`（[btr0btr.cc:3003-3014](storage/innobase/btr/btr0btr.cc#L3003-L3014)）。
5. `btr_page_free(index, block, mtr)` 释放原页（[btr0btr.cc:3020-3021](storage/innobase/btr/btr0btr.cc#L3020-L3021)）。

```mermaid
flowchart TD
    classDef start fill:#E3F2FD,stroke:#1565C0,color:#0D47A1
    classDef decision fill:#FFFDE7,stroke:#F9A825,color:#795548
    classDef merge fill:#FFF3E0,stroke:#EF6C00,color:#E65100
    classDef lift fill:#FFEBEE,stroke:#C62828,color:#B71C1C
    classDef done fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20

    A["悲观删除删完记录<br/>btr_cur_compress_if_useful()"]:::start --> C{"页面还够满吗？<br/>data_size < merge_threshold%<br/>或本层只剩一页"}:::decision
    C -- "够满" --> Z["不合并，删除结束"]:::done
    C -- "太空了" --> D["btr_compress()"]:::merge
    D --> E{"本层只有这一页？<br/>prev 和 next 都是 FIL_NULL"}:::decision
    E -- "是" --> LIFT["btr_lift_page_up()<br/>记录搬进父页，祖先 level-1<br/>释放本页 → 树高降低"]:::lift
    E -- "否" --> F{"左兄弟能装下？<br/>btr_can_merge_with_page(左)"}:::decision
    F -- "能" --> ML["合并到左兄弟<br/>page_copy_rec_list_start()<br/>btr_level_list_remove() 摘链<br/>btr_node_ptr_delete() 删父页 node_ptr"]:::merge
    F -- "不能" --> G{"右兄弟能装下？<br/>btr_can_merge_with_page(右)"}:::decision
    G -- "能" --> MR["合并到右兄弟<br/>page_copy_rec_list_end()<br/>btr_level_list_remove() 摘链<br/>父页 child 改指右兄弟<br/>删右兄弟 node_ptr"]:::merge
    G -- "都不能" --> Z
    ML --> FREE["btr_page_free() 归还 segment"]:::done
    MR --> FREE
    ML -.->|"父页也太空：递归合并"| D
    MR -.->|"父页也太空：递归合并"| D
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

> 至此，B+Tree 的结构变化（SMO）全部就位：插入满 → 分裂（可能一分为三）；父页满 → 级联分裂；根满 → `btr_root_raise_and_insert()` 树高 +1；删除后太空 → 合并到兄弟；本层仅剩一页 → `btr_lift_page_up()` 树高 -1。所有 SMO 都发生在 `BTR_MODIFY_TREE` 的悲观路径里，由树级 Latch 保护——这就是下一章的主题。

---

## 5. 并发控制

> **本章导读**：这一章讲 B+Tree 的"物理锁"——**Latch**。先理解一个矛盾：**读的人希望随便读，改结构的人希望独占**。InnoDB 的解法是「先乐观再悲观」+「锁子树」：多数操作只锁叶子；真要改结构时，只锁住"可能被波及的那棵子树"的根，而不是整棵树。

回顾原文的脉络：B+Tree 数据库的并发控制一直沿着**更小的加锁粒度**方向发展——从对整个树加锁的 2PL，到只对两层节点加锁的 Lock Coupling，再到只对当前节点加锁的 Blink，最后 ARIES 区分了逻辑层与物理层，把保护 B+Tree 结构完整性的 **Latch** 和保证事务隔离性的 **Lock** 解耦开来。

本章关注 InnoDB 中 B+Tree 上 **Latch** 这一层的实现。在 Latch 维度上，「从整个树加 Latch，到对两层节点加 Latch 的 Latch Coupling，再到只对当前节点加 Latch 的 Blink」的优化方向同样适用。InnoDB 的 B+Tree Latch 并发控制大致也沿着这个方向演进：5.6 及之前采用类似「锁整棵树」的方案，5.7/8.0 对锁粒度做了进一步优化（trunk 延续 8.0 的方案，本文以当前 trunk 源码为准）。事务隔离层面的 Lock 不在本章范围内，请见 [Lock 文档](/posts/mysql/innodb-lock/)。

对 B+Tree 多线程并发访问影响最大的是**树结构的变化**：节点的分裂、合并、树高升高或降低，统称为 **SMO（Structure Modification Operation）**。试想如果没有 SMO、树结构保持稳定，那么多线程并发访问的实现会非常简单高效：所有读写都可以不加 Latch 地在 B+Tree 上搜索定位，直到找到需要读写的记录所在的叶子节点，然后只对这个节点加读写锁操作即可。理想情况在现实中不存在，但考虑到 **SMO 相对于记录读写是极少的**，InnoDB 在实现上采用了**先乐观再悲观**的写入方式：

1. 先假设本次修改不会导致树结构变化，持有较轻量的 Latch（`index->lock` S + 叶子页 X）；
2. 如果发现需要造成树结构的变化——插入发现 Page 放不下需要分裂，或者删除发现低于 `merge_threshold` 需要合并——退出乐观过程，再加较重的**树结构锁**（`index->lock` SX/X + 路径上的页），以悲观方式重新完成写入。

这也是代码中 B+Tree 的 insert/update/delete 都有 optimistic 与 pessimistic 两个版本的原因，比如 `btr_cur_optimistic_insert()` / `btr_cur_pessimistic_insert()`。

InnoDB 的 B+Tree 访问包括读、插入、修改、删除四种，其中**读取与乐观写**（乐观插入/修改/删除）的加锁逻辑类似，区别只在搜索到最后的叶子节点后，对叶子节点加读锁还是写锁。因此本章对 B+Tree 加锁的讨论分为**乐观操作**与**悲观操作**。原文指出，Latch 的加锁策略需要保证：

1. **任何乐观操作不应该看到悲观操作导致的树结构变化的中间状态**；
2. **任何悲观操作不应该基于其他悲观操作导致的树结构变化的中间状态**。

InnoDB 的 Latch 实现主要包括两把锁（名字叫 lock，但都是 `rw_lock_t` 类型的 Latch）：

| 锁 | 位置 | 保护范围 |
| --- | --- | --- |
| `index->lock` | `dict_index_t::lock`（[dict0mem.h:1245-1246](storage/innobase/include/dict0mem.h#L1245-L1246)） | 整棵 B+Tree 的结构（上层结构、Segment Header 等） |
| `block->lock` | `buf_block_t::lock`（`BPageLock`，[buf0buf.h:1759-1769](storage/innobase/include/buf0buf.h#L1759-L1769)） | 单个 Page 的内容与物理结构 |

两者的加锁类型都是 `rw_lock_t`，支持 **S（共享）、X（排他）、SX（与 S 不互斥、只与 SX/X 互斥）** 三种模式（`enum rw_lock_type_t`：`RW_S_LATCH=1`、`RW_X_LATCH=2`、`RW_SX_LATCH=4`、`RW_NO_LATCH=8`，[sync0rw.h:96-100](storage/innobase/include/sync0rw.h#L96-L100)）。对 B+Tree 的所有访问都需要先通过 `btr_cur_search_to_nth_level()` 完成搜索定位，对 `index->lock` 与 `block->lock` 的加锁也都在这个函数内完成。

### 5.1 先乐观再悲观

**一句话理解**：先用轻量方式试试（乐观），失败了再升级成重量级方式（悲观）。两种方式分别对应不同的 `latch_mode`；而悲观操作在搜索时会用 `btr_cur_will_modify_tree()` 提前判断"这页会不会被连累"，决定要不要保留它的锁。

#### 5.1.1 Latch 模式（`btr_latch_mode`）与意图标志

**一句话理解**：`latch_mode` 就是调用者给"这次搜索"贴的标签——是只读、只改叶子，还是允许动整棵树；附带的目标标记（`BTR_LATCH_FOR_INSERT` / `BTR_LATCH_FOR_DELETE`）则告诉悲观路径"我大概想干嘛"，方便尽量少锁。

`btr_cur_search_to_nth_level()` 的 `latch_mode` 参数决定了对树与页的加锁方式（[btr0btr.h:64-84](storage/innobase/include/btr0btr.h#L64-L84)）：

| 模式 | 数值 | 含义 |
| --- | --- | --- |
| `BTR_SEARCH_LEAF` | `RW_S_LATCH`（1） | 只读搜索，到达叶子后持有 S Latch |
| `BTR_MODIFY_LEAF` | `RW_X_LATCH`（2） | 乐观写：假设不改树结构，只 X-latch 叶子页 |
| `BTR_NO_LATCHES` | `RW_NO_LATCH`（8） | 不加 Latch（用于特定内部路径） |
| `BTR_MODIFY_TREE` | 33 | 开始悲观修改整棵树（树级 Latch + 需要的页 X Latch） |
| `BTR_CONT_MODIFY_TREE` | 34 | 继续悲观修改（已持有树锁，不再重新获取） |
| `BTR_SEARCH_PREV` | 35 | 搜索并 S-latch 左邻页 |
| `BTR_MODIFY_PREV` | 36 | 修改并 X-latch 左邻页 |
| `BTR_SEARCH_TREE` | 37 | 树级搜索（配合 `BTR_ALREADY_S_LATCHED`） |
| `BTR_CONT_SEARCH_TREE` | 38 | 继续树级搜索（如校验路径） |

可以与 `latch_mode` OR 在一起的标志位（[btr0btr.h:86-132](storage/innobase/include/btr0btr.h#L86-L132)）：

| 标志 | 数值 | 作用 |
| --- | --- | --- |
| `BTR_INSERT` / `BTR_IGNORE_SEC_UNIQUE` | 512 / 2048 | 告知本次搜索是为插入，叶子不在 Buffer Pool 时尝试走 Change Buffer |
| `BTR_DELETE_MARK` / `BTR_DELETE` | 4096 / 8192 | 为 Delete Mark / Purge 删除做搜索，可走 Change Buffer |
| `BTR_ESTIMATE` | 1024 | 优化器估算扫描行数，需要记录路径 |
| `BTR_ALREADY_S_LATCHED` | 16384 | 调用者已持有 `index->lock` 的 S/SX 锁 |
| `BTR_LATCH_FOR_INSERT` | 32768 | **意图**：`BTR_MODIFY_TREE` 下只打算做插入 |
| `BTR_LATCH_FOR_DELETE` | 65536 | **意图**：`BTR_MODIFY_TREE` 下只打算做删除 |
| `BTR_MODIFY_EXTERNAL` | 262144 | 准备分配/释放外部存储页（BLOB），需要根页 SX Latch |

其中「意图」由 `btr_cur_get_and_clear_intention()` 从 `latch_mode` 中取出并从 `latch_mode` 里清掉（[btr0cur.cc:407-429](storage/innobase/btr/btr0cur.cc#L407-L429)），对应枚举 `btr_intention_t`（[btr0cur.cc:108-112](storage/innobase/btr/btr0cur.cc#L108-L112)）：

```cpp
// [btr0cur.cc:108-112] 节选
enum btr_intention_t {
  BTR_INTENTION_DELETE,   // 只可能删除（需要的祖先 X 锁最少）
  BTR_INTENTION_BOTH,     // 既可能删也可能插（最保守，默认）
  BTR_INTENTION_INSERT    // 只可能插入
};
```

#### 5.1.2 判断「本次操作是否可能改树」：`btr_cur_will_modify_tree()`

**一句话理解**：悲观操作在动手前必须先猜"这页会不会被连累"。猜的方法很保守：**只要有一点可能需要分裂/合并，就按"会"处理**——宁可多锁一个祖先页，也不能在改树时才发现没锁住。

悲观操作必须在开始 SMO 之前就确定哪些祖先页会被改动并 X-latch 它们；但「会级联到哪一层」只有在动手 SMO 之后才知道。InnoDB 的解法是对经过的每个祖先页调用 `btr_cur_will_modify_tree()` 做**保守预估**（[btr0cur.cc:467-580](storage/innobase/btr/btr0cur.cc#L467-L580)）：只要本次操作有一丁点发生 SMO 的可能，就返回 `true`。

```cpp
// [btr0cur.cc:538-564] 节选（有省略）：判断插入/删除是否可能导致 SMO
/* delete 意图（BTR_INTENTION_DELETE / BOTH） */
if (page_get_data_size(page) <
        margin + BTR_CUR_PAGE_COMPRESS_LIMIT(index) ||   // 删除后将低于合并阈值
    (fil_page_get_next(page) == FIL_NULL &&
     fil_page_get_prev(page) == FIL_NULL)) {             // 本层唯一页 → btr_lift_page_up
  return true;
}
/* insert 意图（BTR_INTENTION_INSERT / BOTH） */
ulint max_size = page_get_max_insert_size_after_reorganize(page, 2);
if (max_size < BTR_CUR_PAGE_REORGANIZE_LIMIT + rec_size ||
    max_size < rec_size * 2) {                            // 需要 2 条记录空间：可能一分为三
  return true;
}
```

几个细节（都可在源码注释核对）：

- **为什么插入判断要预留 2 条记录的空间**：[btr0cur.cc:555-559](storage/innobase/btr/btr0cur.cc#L555-L559) 注释明确说，单次分裂 + 插入可能放不下（即 [4.4](#44-btree-的节点分裂及树高度上升) 里「一分为三」的第二次分裂），因此要按 `page_get_max_insert_size_after_reorganize(page, 2)` 判断。
- **`BTR_INTENTION_BOTH` 的删除判断更保守**：对非叶子页，删除可能导致上层页 `node_ptr` 的删除+插入再级联，所以不仅检查「第一条记录」，还会按页的层级估算最多可能被删除的 `node_ptr` 数量 `max_nodes_deleted`（`(level > 7) ? 64 : (1 << (level - 1))`），当游标记录距页首/页尾在 `max_nodes_deleted` 条以内，或页记录数太少时都返回 `true`（[btr0cur.cc:488-536](storage/innobase/btr/btr0cur.cc#L488-L536)）。
- **压缩页额外保守**：对压缩页还按最坏压缩率检查 `page_zip_empty_size(...) < rec_size * 2 + page_get_data_size(page) + page_dir_calc_reserved_space(n_recs + 2) + 1`（[btr0cur.cc:565-576](storage/innobase/btr/btr0cur.cc#L565-L576)）。
- **反方向意图的补充**：`btr_cur_need_opposite_intention()`（[btr0cur.cc:582-605](storage/innobase/btr/btr0cur.cc#L582-L605)）处理这类情况——意图为删除但游标在页的首/末记录（可能删掉首 node_ptr 或末记录导致父页变化）、意图为插入但游标在末记录且存在右兄弟（会走 `btr_insert_into_right_sibling()` 去删改父页 node_ptr）。一旦命中，搜索会**把意图升级为 `BTR_INTENTION_BOTH` 并从根重新搜索**（[btr0cur.cc:1310-1337](storage/innobase/btr/btr0cur.cc#L1310-L1337)）。
- 非唯一索引还有 `detected_same_key_root` 逻辑：如果上层 node_ptr 的 Key 与前缀相同、可能被另一页的操作选中，则保留父页 Latch 以避免死锁（[btr0cur.cc:1393-1438](storage/innobase/btr/btr0cur.cc#L1393-L1438)）。

### 5.2 从锁 Tree 到锁 Subtree

**一句话理解**：5.6 之前，悲观操作给整棵树上 X 锁，等于"我要修一段路，整条街都封了"；5.7 以后改成——树级只上 **SX 锁**（和读写里的 S 不冲突，只和别的 SX 互斥），再只在**真正可能被改动的那条路径的子树根**上加 X 锁，其他子树的读取照常进行。这就是「锁子树」。

原文给出了一条清晰的演进线索：

- **5.6 及之前**：乐观操作对 `index->lock` 加 S Lock，悲观操作对 `index->lock` 加 X Lock，然后搜索到叶子节点，再按读写类型对叶子加 X/S Latch。显然这种实现的瓶颈很明显：**一次悲观操作带来的树结构变化，会阻塞整棵 B+Tree 的读写**。
- **5.7 及以后（含 trunk）**：把悲观操作对 `index->lock` 的 X Lock 改为 **SX Lock**——保留悲观操作之间的互斥，同时允许 SMO 过程中持有 S Lock 的乐观操作并发访问。随之而来的问题是：如何保证乐观操作不看到悲观操作导致的树结构变化的中间状态？InnoDB 的答案是**通过子树根节点的互斥访问实现「锁子树」**。

![5.6 及之前的加锁方式：锁整棵树](/images/mysql-btree/lock_tree.png)

*图 5-1 5.6 及之前的加锁方式：乐观操作持 S、悲观操作持 X 锁住整棵 B+Tree（原文配图）*

trunk 中 `BTR_MODIFY_TREE` 对 `index->lock` 的加锁逻辑（[btr0cur.cc:814-834](storage/innobase/btr/btr0cur.cc#L814-L834)）：

```cpp
// [btr0cur.cc:814-834] 节选：BTR_MODIFY_TREE 的树级 Latch
case BTR_MODIFY_TREE:
  if (lock_intention == BTR_INTENTION_DELETE &&
      trx_sys->rseg_history_len.load() > BTR_CUR_FINE_HISTORY_LENGTH &&
      buf_get_n_pending_read_ios()) {
    mtr_x_lock(dict_index_get_lock(index), mtr, UT_LOCATION_HERE); // purge 急需释放空间时用 X
  } else if (dict_index_is_spatial(index) &&
             lock_intention <= BTR_INTENTION_BOTH) {
    mtr_x_lock(dict_index_get_lock(index), mtr, UT_LOCATION_HERE); // 空间索引可能向上加锁
  } else {
    mtr_sx_lock(dict_index_get_lock(index), mtr, UT_LOCATION_HERE); // 默认：SX
  }
  upper_rw_latch = RW_X_LATCH;
  break;
```

也就是说当前 trunk 中悲观写**默认对 `index->lock` 加 SX Lock**；只有在历史链表过长、Buffer Pool 读 IO 积压时为了优先保证 Purge 释放空间，或空间索引可能向上加锁时，才退回到 X Lock。

下面按「乐观操作」与「悲观操作」分别看实际的加锁流程。

#### 5.2.1 乐观操作（读与乐观写）

**一句话理解**：乐观读/写的路线是"**先拿通票（index S），沿途每层盖个 S 章，到叶子换成 S 或 X Latch，然后把通票和前面的章都退掉**"。意思是：路上只防止"树被改"，到手就只保护目标叶子。

乐观操作（`BTR_SEARCH_LEAF` / `BTR_MODIFY_LEAF`）的 Latch 过程：

1. 搜索开始时对 `index->lock` 加 **S Lock**（`mtr_s_lock()`，[btr0cur.cc:850-873](storage/innobase/btr/btr0cur.cc#L850-L873)；`BTR_MODIFY_EXTERNAL` 例外用 SX，[btr0cur.cc:866-867](storage/innobase/btr/btr0cur.cc#L866-L867)）。注意在 trunk 里 `BTR_MODIFY_LEAF` 也是先拿 `index->lock` 的 S Lock：它要防止树结构在本次乐观修改期间发生变化。
2. 向下搜索过程中，对经过的**每一个非叶子节点**获取 `block->lock` 的 **S Latch**（`rw_latch = upper_rw_latch = RW_S_LATCH`，[btr0cur.cc:926-940](storage/innobase/btr/btr0cur.cc#L926-L940)）；
3. 到达叶子节点时，按读写类型对叶子节点加 S Latch（`BTR_SEARCH_LEAF`）或 X Latch（`BTR_MODIFY_LEAF`），由 `buf_page_get_gen()` 在取页时直接加好（[btr0cur.cc:941-952](storage/innobase/btr/btr0cur.cc#L941-L952)）；
4. 随后释放 `index->lock` 的 S Lock 以及沿途所有上层节点的 S Latch：`mtr_release_s_latch_at_savepoint(mtr, savepoint, dict_index_get_lock(index))`（[btr0cur.cc:1144-1150](storage/innobase/btr/btr0cur.cc#L1144-L1150)），循环 `mtr_release_block_at_savepoint()` 释放 `tree_blocks` 中的上层块（[btr0cur.cc:1161-1172](storage/innobase/btr/btr0cur.cc#L1161-L1172)）。

对 `BTR_SEARCH_LEAF` / `BTR_MODIFY_LEAF`，`btr_cur_latch_leaves()` 只锁叶子本身（[btr0cur.cc:199-219](storage/innobase/btr/btr0cur.cc#L199-L219)）；`BTR_SEARCH_PREV` / `BTR_MODIFY_PREV` 会先锁左邻页再锁叶子（[btr0cur.cc:294-323](storage/innobase/btr/btr0cur.cc#L294-L323)）。

#### 5.2.2 悲观操作（`BTR_MODIFY_TREE`）：锁子树

**一句话理解**：悲观操作的思路是"**只锁可能被牵连的那几层，不锁整棵树**"。下降时先不锁祖先、只把页固定住；每过一层问一下 `btr_cur_will_modify_tree()`，判断"这页不会被连累"就赶紧把更上层放掉；等走到目标层的父页，再把留下的祖先块补上 X 锁，到叶子再把左兄弟、自己、右兄弟一起锁上。

悲观操作的 Latch 过程（[btr0cur.cc:618-1698](storage/innobase/btr/btr0cur.cc#L618-L1698)）配合 `tree_blocks[]` / `tree_savepoints[]`（[btr0cur.cc:668-671](storage/innobase/btr/btr0cur.cc#L668-L671)）实现「锁子树」：

1. **树级互斥**：先获取 `index->lock` 的 SX（或前述特殊情况的 X）Lock（见上）。
2. **下降时不锁祖先，只 FIX**：在 `BTR_MODIFY_TREE` 下，当 `height != level`（还没到目标层）时，取页的 `rw_latch` **保持 `RW_NO_LATCH`**——页只是被 `buf_page_get_gen()` FIX 并记录进 `tree_blocks[]`，不加 `block->lock`（[btr0cur.cc:926-940](storage/innobase/btr/btr0cur.cc#L926-L940)）。此时靠 `index->lock` 的 SX/X 阻止其他悲观修改者，靠页 FIX 防止页被换出。
3. **逐层判断是否需要保留祖先**：每取到一个非叶子页，在 `btr_cur_will_modify_tree(page, node_ptr, ...)` 返回 `false`（即「继续修改 `node_ptr` 指向的子页不会导致当前页分裂/合并」）且不是空间索引父页改动时，**立即释放比当前页更高的上层 block（根页除外）**，推进 `n_releases`（[btr0cur.cc:1442-1461](storage/innobase/btr/btr0cur.cc#L1442-L1461)）；返回 `true` 的页（以及当前判断为安全的这一页）则继续留在 `tree_blocks` 中（仍只 FIX，未加 Latch），待后面统一加锁。

```cpp
// [btr0cur.cc:1442-1476] 节选（有省略；注意此处 height 已经 --）
if (!detected_same_key_root && latch_mode == BTR_MODIFY_TREE &&
    !btr_cur_will_modify_tree(index, page, lock_intention, node_ptr,
                              node_ptr_max_size, page_size, mtr) &&
    !rtree_parent_modified) {
  /* 当前页不会引发 SMO：释放上层 block（根页除外） */
  for (; n_releases < n_blocks; n_releases++) {
    if (n_releases == 0) continue;                  // 不释放根页
    mtr_release_block_at_savepoint(mtr, tree_savepoints[n_releases],
                                   tree_blocks[n_releases]);
  }
}
if (height == level && latch_mode == BTR_MODIFY_TREE) {
  /* 已经走到目标层的父页：给仍然保留的祖先块补 X 锁 */
  if (n_releases > 0) {                             // 根页曾被释放 → 补 SX（含 seg header）
    mtr_block_sx_latch_at_savepoint(mtr, tree_savepoints[0], tree_blocks[0]);
  }
  for (ulint i = n_releases; i <= n_blocks; i++) {  // 保留的祖先块逐一 X-latch
    mtr_block_x_latch_at_savepoint(mtr, tree_savepoints[i], tree_blocks[i]);
  }
}
```

4. **到达目标层：补齐页 Latch**。对于 `level = 0`（叶子操作），在叶子页上调用 `btr_cur_latch_leaves()`（[btr0cur.cc:1132-1136](storage/innobase/btr/btr0cur.cc#L1132-L1136)）：由于 `BTR_MODIFY_TREE` 下取叶子的 `rw_latch` 仍是 `RW_NO_LATCH`，它会**依次 X-latch 左兄弟、叶子、右兄弟**（[btr0cur.cc:220-292](storage/innobase/btr/btr0cur.cc#L220-L292)）——因为分裂/合并可能改动相邻页的 `prev/next` 和记录分布。对于非叶子目标层，则在 `level != 0` 处直接用 `btr_block_get(..., RW_X_LATCH, ...)` 锁住目标页（`BTR_CONT_MODIFY_TREE`，[btr0cur.cc:1609-1623](storage/innobase/btr/btr0cur.cc#L1609-L1623)）。

这样一来，悲观操作实际持有的 X Latch 范围是：**从「最上层仍可能被 SMO 触及的祖先页」一直到目标叶子及其左右兄弟**——也就是原文所说的「子树根节点上的读写锁实现整个子树的互斥访问」：

```mermaid
flowchart TB
    classDef xlock fill:#FFEBEE,stroke:#C62828,stroke-width:2px,color:#B71C1C
    classDef nolock fill:#ECEFF1,stroke:#90A4AE,color:#455A64
    classDef read fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20

    subgraph SUB["悲观操作：只锁「可能动到的子树」"]
        R["根页<br/>index->lock = SX<br/>（根页曾释放 → 补 SX Latch）"]:::xlock
        A1["路径祖先 A1<br/>will_modify_tree() = true<br/>→ X Latch"]:::xlock
        A2["路径祖先 A2<br/>will_modify_tree() = false<br/>→ 已释放，不锁"]:::nolock
        A3["目标层的父页<br/>→ X Latch"]:::xlock
        L["目标叶子页<br/>→ X Latch"]:::xlock
        LS["左兄弟页<br/>→ X Latch"]:::xlock
        RS["右兄弟页<br/>→ X Latch"]:::xlock
        R --> A1
        R --> A2
        A1 --> A3
        A3 --> L
        L <--> LS
        L <--> RS
    end
    O["乐观操作<br/>index->lock = S（可与 SX 共存）<br/>路径逐层 S Latch，到叶后释放上层"]:::read
    O -.->|"经过 A1/A3/L：S 与 X 冲突，要等"| A1
    O -.->|"只经过 A2：互不阻塞"| A2
    style SUB fill:#FAFAFA,stroke:#90A4AE,color:#263238
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

![锁子树：通过子树根节点的读写锁实现子树互斥](/images/mysql-btree/lock_sub_tree.png)

*图 5-2 锁子树：悲观操作在子树根节点上持有 X 锁，乐观操作只需与路径上的这些子树根互斥（原文配图）*

原文对这套机制的总结是：悲观操作和乐观操作其实是通过**子树根节点上的读写锁**实现整个子树的互斥访问。值得一提的是，trunk 在悲观操作成功完成树修改后还会**提前释放 `index->lock`**，以缩短树级互斥的时间：例如 `btr_page_split_and_insert()` 在确认插入能放进叶子半页后释放（[btr0btr.cc:2507-2515](storage/innobase/btr/btr0btr.cc#L2507-L2515)），`btr_cur_pessimistic_update()` 在成功插入后释放（[btr0cur.cc:4037-4044](storage/innobase/btr/btr0cur.cc#L4037-L4044)），`btr_cur_pessimistic_delete()` 在叶子页删除完成后释放（[btr0cur.cc:4800-4807](storage/innobase/btr/btr0cur.cc#L4800-L4807)）。

### 5.3 乐观操作与悲观操作的 Latch 全流程

**一句话理解**：把乐观读、乐观写、悲观写三条路并排看，区别只在三件事——**树锁是什么、路径页锁不锁、叶子锁几个页**。

把 5.2 的两种路径放进同一张对照表（行号均指向 `btr0cur.cc`）：

| 阶段 | 乐观读 `BTR_SEARCH_LEAF` | 乐观写 `BTR_MODIFY_LEAF` | 悲观写 `BTR_MODIFY_TREE` |
| --- | --- | --- | --- |
| `index->lock` | S（[L864](storage/innobase/btr/btr0cur.cc#L864)） | S（[L864](storage/innobase/btr/btr0cur.cc#L864)） | SX（[L831](storage/innobase/btr/btr0cur.cc#L831)）；特殊时 X（[L822](storage/innobase/btr/btr0cur.cc#L822)/[L829](storage/innobase/btr/btr0cur.cc#L829)） |
| 下降中的非叶子页 | 每页取页时 S Latch（[L928-939](storage/innobase/btr/btr0cur.cc#L928-L939)） | 同左 | 不 Lock，只 FIX 并记入 `tree_blocks`（[L926-940](storage/innobase/btr/btr0cur.cc#L926-L940)）；`will_modify_tree()==false` 时释放上层（[L1442-1461](storage/innobase/btr/btr0cur.cc#L1442-L1461)） |
| 目标层的祖先 | — | — | `height == level` 时 X-latch 保留的祖先（[L1463-1476](storage/innobase/btr/btr0cur.cc#L1463-L1476)） |
| 叶子及兄弟 | 叶子 S（[L941-942](storage/innobase/btr/btr0cur.cc#L941-L942)） | 叶子 X（[L941-942](storage/innobase/btr/btr0cur.cc#L941-L942)） | 左兄弟 + 叶子 + 右兄弟全 X（`btr_cur_latch_leaves`，[L220-292](storage/innobase/btr/btr0cur.cc#L220-L292)） |
| 上层释放时机 | 到达叶子后释放 index S（[L1144-1150](storage/innobase/btr/btr0cur.cc#L1144-L1150)）与沿途块（[L1161-1172](storage/innobase/btr/btr0cur.cc#L1161-L1172)） | 同左 | SMO 完成后可提前释放 index->lock（见上） |

几个补充点：

- **根页即叶子的边界情况**：`btr_cur_latch_for_root_leaf()` 为 root-is-leaf 场景决定期望的 Latch 类型（[btr0cur.cc:431-456](storage/innobase/btr/btr0cur.cc#L431-L456)）；若实际取到的 `rw_latch` 与期望不一致，会 `mtr_release_block_at_savepoint()` 后重试（[btr0cur.cc:1070-1083](storage/innobase/btr/btr0cur.cc#L1070-L1083)）。
- **页 Latch 顺序**：页块在 `buf_block_dbg_add_level()` 中被标记为 `SYNC_TREE_NODE`（[btr0cur.cc:1086-1095](storage/innobase/btr/btr0cur.cc#L1086-L1095)），配合已持有的 `index->lock`，加锁顺序固定为「树锁 → 上层祖先 → 叶子及其兄弟」，从而避免多线程互相等待。
- **`btr_cur_optimistic_latch_leaves()`**：除了 `btr_cur_latch_leaves()` 外，还有一个基于 `modify_clock` 的乐观加锁版本（[btr0cur.cc:341-405](storage/innobase/btr/btr0cur.cc#L341-L405)），供 `btr_pcur_t::restore_position()` 在保留位置时跳过重新搜索（见 [4.2.2](#422-游标btr_cur_t-与-btr_pcur_t)）。

```mermaid
flowchart TD
    classDef step fill:#E3F2FD,stroke:#1565C0,color:#0D47A1
    classDef decision fill:#FFFDE7,stroke:#F9A825,color:#795548
    classDef keep fill:#FFF3E0,stroke:#EF6C00,color:#E65100
    classDef release fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20
    classDef lock fill:#FFEBEE,stroke:#C62828,stroke-width:2px,color:#B71C1C

    A["btr_cur_search_to_nth_level(..., BTR_MODIFY_TREE)"]:::step --> B["树级锁：默认 mtr_sx_lock(index->lock)<br/>（Purge 紧迫 / 空间索引 → mtr_x_lock）"]:::lock
    B --> C["取当前页：RW_NO_LATCH，只 FIX<br/>记进 tree_blocks[]"]:::step
    C --> D["page_cur_search_with_match()<br/>在页内定位记录"]:::step
    D --> E{"level != height？<br/>还没到目标层？"}:::decision
    E -- "否：到目标叶子层" --> J["btr_cur_latch_leaves()<br/>左兄弟 + 叶子 + 右兄弟全部 X Latch"]:::lock
    E -- "是" --> F["height--，取 node_ptr"]:::step
    F --> G{"btr_cur_will_modify_tree()？<br/>当前页会不会被连累？"}:::decision
    G -- "false：不会" --> H["释放上层已 FIX 的 block<br/>（根页除外），推进 n_releases"]:::release
    G -- "true：可能" --> I["把祖先 block 留在 tree_blocks<br/>（只 FIX，先不加锁）"]:::keep
    H --> K{"height == level？<br/>当前页是目标层的父页？"}:::decision
    I --> K
    K -- "否" --> M["page_id = 子页号，继续下降"]:::step
    K -- "是" --> L["给根页补 SX Latch（如曾释放）<br/>对保留的祖先块补 X Latch"]:::lock
    L --> M
    M --> C
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

### 5.4 这套方案的瓶颈与 PolarDB 的改进

**一句话理解**：现有方案仍有三个"放大"：所有结构变更仍然互斥（树级 SX）、`will_modify_tree` 判断偏保守（可能多锁一圈）、乐观读要一路拿着 S 锁到叶子。PolarDB 的思路是用 Latch Coupling / Blink 把锁范围继续缩小到"当前节点"。

原文指出，即使把全树 X 锁换成了「SX + 锁子树」，这套实现依然存在严重瓶颈：

1. **悲观操作互相互斥**：所有 `BTR_MODIFY_TREE` 操作都要先拿 `index->lock` 的 SX（或 X）Lock，导致同一时刻无论 B+Tree 多大，都只能有一个 SMO 发生；
2. **乐观与悲观之间过度阻塞**：`btr_cur_will_modify_tree()` 必须做严格（保守）的判断，只要有一点 SMO 可能就要在路径上保留并最终 X-latch 祖先，导致大多数情况下会阻塞一个比实际需要更大的子树范围；
3. **乐观操作持有整条路径的 S Latch**：乐观操作在到达叶子之前对路径上的每个节点都持有 S Latch，这又反过来限制了需要 X Latch 这些节点的 SMO 悲观操作。

原文认为，这些瓶颈其实是 **Tree Protocol（Latch Coupling）** 可以迎刃而解的：B+Tree 是从上到下搜索的，可以持有上层节点的 Latch 来获取下层节点，然后释放上层节点，像两脚交替下梯子一样不断重复，而不是同时持有整条路径。InnoDB 从 5.7 开始做了优化，但**并没有完全实现到 Latch Coupling 这一步**（原文归因于工程实现复杂度）。不过，原文提到阿里云的 PolarDB 中做了相应的实现，并进一步把锁优化推进到接近「只需要锁当前节点」的 Blink 实现，详见原文参考 [7]《路在脚下, 从 BTree 到 Polar Index》与 [9]《POLARDB · B+ 树并发控制机制的前世今生》。本仓库只包含 InnoDB 源码，不包含 PolarDB 的实现，此处不展开。

## 6. 文件组织

> **本章导读**：这一章回答"B+Tree 的页在磁盘文件里怎么摆"。核心目标只有一个：**让逻辑上常一起访问的页，在物理上也挨在一起**，这样磁盘就能顺序读。为此 InnoDB 设计了 **Extent**（连续 64 页 / 1MB 一沓）、**Segment**（按叶子/非叶子分开管理的"小金库"）和 **Inode / FSP 账本**。

InnoDB 的数据最终存储在磁盘文件中。通常设置 `innodb_file_per_table` 让每个用户表独占一个 `.ibd` 数据文件；一张表中的**聚簇索引 B+Tree 与所有可能存在的二级索引 B+Tree 都会共享这一个文件**。前面讲到，B+Tree 在创建/删除、节点分裂/合并过程中会不断从文件中分配或归还 Page，IBD 文件也会随着 B+Tree 中数据的增加而向后扩展。

一个 IBD 文件内，不同的 B+Tree、或同一 B+Tree 中的叶子与非叶子节点，其内部在访问上是有相关性的：一些 Page 在被访问时，很大概率意味着其兄弟节点也很快会被访问；而磁盘的特性是**顺序访问远好于随机读写**。因此一种良好的设计思路是：**让逻辑上相关的 Page 在物理上也尽量连续**，这样访问相关 Page 时就有更大概率以顺序 IO 进行。为了实现这一点，需要两部分工作（原文的总结）：

1. 需要一种**连续 Page 的元信息维护方式**——InnoDB 的答案是 **Extent + XDES Entry**；
2. 需要一种**按照逻辑相关性尽量分配连续 Page 的方法**——InnoDB 的答案是 **Segment + Inode Entry**。

### 6.1 Extent 与 XDES

**一句话理解**：把 64 个 16KB 的页装订成"一沓"（**Extent**，1MB），每沓配一张 40 字节的"登记卡"（**XDES Entry**），记着这一沓归谁、每页用没用。每 256MB 放一页 **XDES Page**，整整齐齐存 256 张登记卡，正好管住后面 256 沓。

以默认 16KB 的 Page 大小为例，InnoDB 把连续的 `FSP_EXTENT_SIZE` 个 Page（16KB 时是 **64 个 Page，即连续 1MB**）划分为一个 **Extent**（区/簇）。Extent 的大小随页大小变化（[fsp0types.h:55-69](storage/innobase/include/fsp0types.h#L55-L69)）：

```cpp
// [fsp0types.h:55-69] 节选
/* File space extent size in pages
page size | file space extent size
----------+-----------------------
   4 KiB  | 256 pages = 1 MiB
   8 KiB  | 128 pages = 1 MiB
  16 KiB  |  64 pages = 1 MiB
  32 KiB  |  64 pages = 2 MiB
  64 KiB  |  64 pages = 4 MiB */
#define FSP_EXTENT_SIZE                                                 \
  static_cast<page_no_t>(                                               \
      ((UNIV_PAGE_SIZE <= (16384)                                       \
            ? (1048576 / UNIV_PAGE_SIZE)                                \
            : ((UNIV_PAGE_SIZE <= (32768)) ? (2097152 / UNIV_PAGE_SIZE) \
                                           : (4194304 / UNIV_PAGE_SIZE)))))
```

每个 Extent 都需要一个 **XDES Entry** 来维护元信息，包括这个 Extent 的状态、所属的 Segment id，以及其中每一个 Page 是否被使用的 Bitmap。XDES Entry 的布局（[fsp0fsp.h:266-325](storage/innobase/include/fsp0fsp.h#L266-L325)）：

| 相对 XDES 起始偏移 | 大小 | 字段 | 含义 |
| --- | --- | --- | --- |
| 0 | 8B | `XDES_ID` | 该 Extent 所属的 Segment id |
| 8 | 12B | `XDES_FLST_NODE` | FLST 链表节点（前驱/后继文件地址） |
| 20 | 4B | `XDES_STATE` | Extent 状态（`enum xdes_state_t`） |
| 24 | 16B | `XDES_BITMAP` | 页使用位图：每页 2 bit（`XDES_BITS_PER_PAGE = 2`），16KB 页时 64 页 × 2 bit = 128 bit = 16B；`XDES_FREE_BIT = 0` 表示页是否空闲，`XDES_CLEAN_BIT = 1` 当前未使用 |
| 合计 | **40B** | `XDES_SIZE` | `XDES_BITMAP + UT_BITS_IN_BYTES(FSP_EXTENT_SIZE * XDES_BITS_PER_PAGE)`（[fsp0fsp.h:308-310](storage/innobase/include/fsp0fsp.h#L308-L310)） |

Extent 的状态在 trunk 中由 `enum xdes_state_t` 表示（[fsp0fsp.h:286-306](storage/innobase/include/fsp0fsp.h#L286-L306)）：

```cpp
// [fsp0fsp.h:286-306] 节选
enum xdes_state_t {
  XDES_NOT_INITED = 0,   // 描述符尚未初始化
  XDES_FREE = 1,         // 挂在表空间 FSP_FREE 链表上（完全空闲）
  XDES_FREE_FRAG = 2,    // 挂在表空间 FSP_FREE_FRAG 链表上（部分空闲的碎片 Extent）
  XDES_FULL_FRAG = 3,    // 挂在表空间 FSP_FULL_FRAG 链表上（已无空闲页的碎片 Extent）
  XDES_FSEG = 4,         // 属于某个 Segment
  XDES_FSEG_FRAG = 5     // 租给某个 Segment 的碎片 Extent
};
```

**XDES Entry 存在哪里？** 需要能方便地找到，并且随着文件向后扩张、Page 不断增多，有足够位置存储。InnoDB 的实现是：**每隔 256MB 就在固定位置放一个特殊的 XDES Page**，其中维护其向后 256 个 Extent 的元信息。源码推导如下：

- 一个描述符页能放多少个 XDES Entry：`xdes_arr_size(page_size) = page_size.physical() / FSP_EXTENT_SIZE`（[fsp0fsp.ic:274-279](storage/innobase/include/fsp0fsp.ic#L274-L279)），16KB 页为 `16384 / 64 = 256` 个；
- 页面 `offset` 的 XDES 位于哪个描述符页：`xdes_calc_descriptor_page(page_size, offset) = ut_2pow_round(offset, page_size.physical())`（[fsp0fsp.ic:242-272](storage/innobase/include/fsp0fsp.ic#L242-L272)），即以 16384 页（256MB）为粒度对齐；某个 Extent 在描述符页内的下标为 `xdes_calc_descriptor_index(page_size, offset)`（[fsp0fsp.ic:212-219](storage/innobase/include/fsp0fsp.ic#L212-L219)）；
- XDES 数组在描述符页内的偏移：`XDES_ARR_OFFSET = FSP_HEADER_OFFSET + FSP_HEADER_SIZE = 38 + 112 = 150`（[fsp0fsp.h:320-321](storage/innobase/include/fsp0fsp.h#L320-L321)）；
- 256 个 XDES Entry × 40B = 10240B，覆盖 256 个 Extent = 16384 个 Page = 256MB；恰好与描述符页的间隔对应。

```text
Page 0（FIL_PAGE_TYPE_FSP_HDR = 8）：既是表空间首页，也是第一个描述符页
+-------------------------------------------------------------------------+ 0
| FIL Header（38B）                                                       |
| FSP Header（112B）：SPACE_ID | SIZE | FREE_LIMIT | FLAGS | ...           | 38
|   FSP_FREE / FSP_FREE_FRAG / FSP_FULL_FRAG                              |
|   FSP_SEG_INODES_FULL / FSP_SEG_INODES_FREE / FSP_SEG_ID                |
+-------------------------------------------------------------------------+ 150
| XDES[0] .. XDES[255]（每个 40B）→ 描述第 0..255 个 Extent（共 256MB）    |
+-------------------------------------------------------------------------+ 10390
| 其余空间（空闲）                                                         |
+-------------------------------------------------------------------------+ 16384

Page 16384、32768、...（FIL_PAGE_TYPE_XDES = 9，每 256MB 一个）
+-------------------------------------------------------------------------+
| FIL Header（38B）| 保留的 FSP Header 区域 | XDES[0..255]                 |
+-------------------------------------------------------------------------+
```

![Space Page（FSP_HDR / XDES Page）格式](/images/mysql-btree/space_page.png)

*图 6-1 Space Page 格式：FSP_HDR 页 / XDES 页中的 XDES Entry 数组（原文配图）*

> 注：一个 Extent 的 64 个页里如果包含描述符页本身（例如 Extent 0 包含 Page 0），则 Page 0/1 已被表空间占用，该 Extent 会作为 `XDES_FREE_FRAG`（碎片 Extent）出现而不是完全空闲——这也是 `fsp_alloc_page_no()` 中「没有 free_frag 时分配一个 free extent 并把它加入 FSP_FREE_FRAG」这段逻辑存在的原因（[fsp0fsp.cc:1854-1873](storage/innobase/fsp/fsp0fsp.cc#L1854-L1873)）。

### 6.2 Segment 与 Inode Entry

**一句话理解**：Segment 是 B+Tree 的"空间小金库"——每棵树有叶子、非叶子两个小金库。小的时候按"张"零领页（最多 32 张碎片页），长大了按"沓"（Extent）整领。小金库的账本就是 Inode Page 上的 **Inode Entry**（192 字节）。

#### 6.2.1 Segment：逻辑相关的 Page 集合

**一句话理解**：Segment 管的是"**逻辑相关的一组页**"——让同一棵树（或同一层）的页尽量来自连续的 Extent，这样访问时磁盘能少跑冤枉路。

对于第二个「逻辑相关」的问题，InnoDB 维护了 **Segment（段）** 的概念：这是一个逻辑概念，对应的是一组逻辑上相关的 Page 集合。每个 Segment 会尽量获取一些**连续的 Page（Extent）** 并持有；当这个 Segment 中的节点想要分配 Page 时，就优先从这些连续的 Page 中获得。

目前 InnoDB 的实现里，**每一个 B+Tree 维护两个 Segment：一个负责叶子节点，一个负责非叶子节点**。这部分信息维护在 B+Tree 的 Root Page 中——即 [3.2.1](#321-fil-header页头-38-字节) 中 `PAGE_BTR_SEG_LEAF` 与 `PAGE_BTR_SEG_TOP` 两个 FSEG Header（[page0types.h:88-103](storage/innobase/include/page0types.h#L88-L103)）。FSEG Header 只有 10 字节（[fsp0types.h:81-95](storage/innobase/include/fsp0types.h#L81-L95)）：

```cpp
// [fsp0types.h:81-95] 节选：FSEG Header
/** space id of the inode */
constexpr uint32_t FSEG_HDR_SPACE = 0;
/** page number of the inode */
constexpr uint32_t FSEG_HDR_PAGE_NO = 4;
/** byte offset of the inode */
constexpr uint32_t FSEG_HDR_OFFSET = 8;
/** Length of the file system header, in bytes */
constexpr uint32_t FSEG_HEADER_SIZE = 10;
```

![Root Page 上的 FSEG Header](/images/mysql-btree/fseg_header.png)

*图 6-2 Root Page 中的 FSEG Header：分别指向 Leaf Segment 与 Top Segment 的 Inode Entry（原文配图）*

可见，每个 Segment Header 用 `SpaceID + PageNO + Offset` 唯一定位一个叫做 **Inode Entry** 的文件偏移。分配/释放页时，`btr_page_alloc_low()` 按 `level` 选择 Segment Header：`level == 0` 用 `PAGE_BTR_SEG_LEAF`，否则用 `PAGE_BTR_SEG_TOP`（[btr0btr.cc:423-432](storage/innobase/btr/btr0btr.cc#L423-L432)）；`btr_page_free_low()` 的选择逻辑相同（[btr0btr.cc:569-575](storage/innobase/btr/btr0btr.cc#L569-L575)）。`btr_create()` 创建 B+Tree 时先 `fseg_create(space, 0, PAGE_HEADER + PAGE_BTR_SEG_TOP, mtr)` 分配并创建 Top（非叶子）Segment（[btr0btr.cc:898](storage/innobase/btr/btr0btr.cc#L898)），再在返回的 Root 页上 `fseg_create(space, page_no, PAGE_HEADER + PAGE_BTR_SEG_LEAF, mtr)` 创建 Leaf（叶子）Segment（[btr0btr.cc:920](storage/innobase/btr/btr0btr.cc#L920)）。

#### 6.2.2 Inode Page 与 Inode Entry

**一句话理解**：Inode Page 是"**账本页**"，里面排着一排 192 字节的 Inode Entry；每个 Inode Entry 对应一个 Segment，记着它手里的三条 Extent 链表（空闲 / 未满 / 已满）和 32 个碎片页号。通常 Page 2 就是第一个账本页。

Inode Entry 通常放在一个专门的 **Inode Page** 中。**一个 IBD 文件的 Page 2 就是第一个 Inode Page**（`FSP_FIRST_INODE_PAGE_NO = 2`，[fsp0types.h:149-160](storage/innobase/include/fsp0types.h#L149-L160)）；一个 Inode Page 上会尽量放满多个 Inode Entry，放不下时再动态分配新的 Inode Page（`fsp_alloc_seg_inode_page()`，[fsp0fsp.cc:2135-2175](storage/innobase/fsp/fsp0fsp.cc#L2135-L2175)）。每个 Inode Entry 的结构（[fsp0fsp.h:183-255](storage/innobase/include/fsp0fsp.h#L183-L255)）：

| 相对 Inode Entry 偏移 | 大小 | 字段 | 含义 |
| --- | --- | --- | --- |
| 0 | 8B | `FSEG_ID` | Segment id；为 0 表示该 Inode Entry 未使用 |
| 8 | 4B | `FSEG_NOT_FULL_N_USED` | `FSEG_NOT_FULL` 链表中已使用的页数 |
| 12 | 16B | `FSEG_FREE` | 本 Segment 持有的**空闲 Extent** 链表基节点 |
| 28 | 16B | `FSEG_NOT_FULL` | 本 Segment 持有的**部分使用 Extent** 链表基节点 |
| 44 | 16B | `FSEG_FULL` | 本 Segment 持有的**已满 Extent** 链表基节点 |
| 60 | 4B | `FSEG_MAGIC_N` | 魔数 `FSEG_MAGIC_N_VALUE = 97937874` |
| 64 | 32 × 4B | `FSEG_FRAG_ARR` | **碎片页号数组**：记录直接分配给本 Segment 的单个 Page 页号（`FSEG_FRAG_ARR_N_SLOTS = FSP_EXTENT_SIZE / 2`，16KB 页为 32 个槽，`FSEG_FRAG_SLOT_SIZE = 4`；`FSEG_FRAG_ARR = 16 + 3 * FLST_BASE_NODE_SIZE = 64`） |
| 合计 | **192B** | `FSEG_INODE_SIZE` | `16 + 3 * FLST_BASE_NODE_SIZE + FSEG_FRAG_ARR_N_SLOTS * FSEG_FRAG_SLOT_SIZE = 16 + 48 + 128 = 192`（[fsp0fsp.h:223-225](storage/innobase/include/fsp0fsp.h#L223-L225)） |

```cpp
// [fsp0fsp.h:202-229] 节选
constexpr uint32_t FSEG_ID = 0;                       // 8B segment id
constexpr uint32_t FSEG_NOT_FULL_N_USED = 8;
constexpr uint32_t FSEG_FREE = 12;                    // 空闲 extent 链表
constexpr uint32_t FSEG_NOT_FULL = 12 + FLST_BASE_NODE_SIZE;
constexpr uint32_t FSEG_FULL = 12 + 2 * FLST_BASE_NODE_SIZE;
constexpr uint32_t FSEG_MAGIC_N = 12 + 3 * FLST_BASE_NODE_SIZE;
constexpr uint32_t FSEG_FRAG_ARR = 16 + 3 * FLST_BASE_NODE_SIZE;
#define FSEG_FRAG_ARR_N_SLOTS (FSP_EXTENT_SIZE / 2)   // 16KB 页：32
constexpr uint32_t FSEG_FRAG_SLOT_SIZE = 4;
#define FSEG_INODE_SIZE \
  (16 + 3 * FLST_BASE_NODE_SIZE + FSEG_FRAG_ARR_N_SLOTS * FSEG_FRAG_SLOT_SIZE)

static inline uint32_t FSP_SEG_INODES_PER_PAGE(page_size_t page_size) {
  return (page_size.physical() - FSEG_ARR_OFFSET - 10) / FSEG_INODE_SIZE;
}
```

![Inode Entry 布局](/images/mysql-btree/inode_entry.png)

*图 6-3 Inode Entry 结构：三条 Extent 链表 + 32 个碎片页槽位（原文配图）*

一个 Inode Page 能放多少个 Inode Entry？按 `FSP_SEG_INODES_PER_PAGE()` 公式（[fsp0fsp.h:227-229](storage/innobase/include/fsp0fsp.h#L227-L229)）：`FSEG_ARR_OFFSET = FSEG_PAGE_DATA + FLST_NODE_SIZE = 38 + 12 = 50`（[fsp0fsp.h:196-200](storage/innobase/include/fsp0fsp.h#L196-L200)），16KB 页得到 `(16384 - 50 - 10) / 192 = 85` 个。原文称「最多 84 个 Inode Entry」，与当前公式计算结果（85）相差 1，见[附录 A](#附录-a-版本差异速查)。绝大多数情况下 2 个 Inode 对应一个索引（Leaf + Top），一个 Inode Page 足以服务数十个索引；不足时由 `fsp_alloc_seg_inode()` 从 `FSP_SEG_INODES_FREE` 链表取一个还有空槽的 Inode Page，满了就把该页移到 `FSP_SEG_INODES_FULL`（[fsp0fsp.cc:2190-2223](storage/innobase/fsp/fsp0fsp.cc#L2190-L2223)）。

#### 6.2.3 碎片页策略：为什么 Segment 有 32 个槽

**一句话理解**：32 个碎片槽是为了**不浪费**——小表只需要几页，一上来就让它独占 1MB 的整沓太奢侈；先按单页零领，攒到 32 张还不够用，再升级成整沓领。

这其实是分配策略上的权衡：一个连续 Extent 有 64 个 Page，如果每个 Segment 最少都分配一个 Extent，对于只有几个页的小表/小索引显然会造成极大空间浪费。因此 InnoDB 对**小的 Segment** 会优先按照**单个 Page** 的方式分配，并把页号存进 `FSEG_FRAG_ARR` 的 32 个碎片页槽位中；直到这 32 个槽位用满（达到 `FSEG_FRAG_LIMIT = FSEG_FRAG_ARR_N_SLOTS`），才改为按 Extent 分配（`fseg_alloc_page_no()` 的分支 6 与分支 7，[fsp0fsp.cc:3001-3037](storage/innobase/fsp/fsp0fsp.cc#L3001-L3037)）。这正对应原文「对于小的 Segment 会优先按照单个 Page 的方式进行分配，直到这个 Segment 的 Inode Entry 里的 32 个碎片 Page 的槽位已经用满」。

### 6.3 FSP Header 与全局空间管理

**一句话理解**：Page 0 的 FSP Header 是表空间的"**总务处**"：手里攥着全文件空闲的整沓（`FSP_FREE`）、零碎的（`FSP_FREE_FRAG` / `FSP_FULL_FRAG`）、所有账本页（Inode Page）的清单，以及下一个 Segment id。谁家小金库不够了，就来这里领；用不完的也还回这里。

文件的第一个 Page（Page 0，`FIL_PAGE_TYPE_FSP_HDR`）是一个特殊的描述符页：除了 XDES Entry 之外，还维护文件级的 **FSP Header**（`fsp_header_t`，[fsp0fsp.h:126-172](storage/innobase/include/fsp0fsp.h#L126-L172)）。其字段如下：

| 相对 `FSP_HEADER_OFFSET`（38）偏移 | 大小 | 字段 | 含义 |
| --- | --- | --- | --- |
| 0 | 4B | `FSP_SPACE_ID` | 表空间 id |
| 4 | 4B | `FSP_NOT_USED` | 已不再使用（旧版本刷盘上限） |
| 8 | 4B | `FSP_SIZE` | 当前表空间大小（页数） |
| 12 | 4B | `FSP_FREE_LIMIT` | 「未初始化空闲链表」的最小页号：`>=` 它的页按定义是空闲的，尚未在磁盘上物理初始化 |
| 16 | 4B | `FSP_SPACE_FLAGS` | 表空间标志（页大小、压缩、加密、是否共享等） |
| 20 | 4B | `FSP_FRAG_N_USED` | `FSP_FREE_FRAG` 链表中已使用的页数 |
| 24 | 16B | `FSP_FREE` | 文件内**完全空闲**的 Extent 链表 |
| 40 | 16B | `FSP_FREE_FRAG` | 不属于任何 Segment 的**部分空闲** Extent 链表 |
| 56 | 16B | `FSP_FULL_FRAG` | 不属于任何 Segment 的**已满**碎片 Extent 链表 |
| 72 | 8B | `FSP_SEG_ID` | 下一个未使用的 Segment id |
| 80 | 16B | `FSP_SEG_INODES_FULL` | 所有 Inode 槽位都被占用的 Inode Page 链表 |
| 96 | 16B | `FSP_SEG_INODES_FREE` | 还有空闲 Inode 槽位的 Inode Page 链表 |
| 合计 | **112B** | `FSP_HEADER_SIZE` | `32 + 5 * FLST_BASE_NODE_SIZE = 32 + 5 × 16 = 112`（[fsp0fsp.h:166-172](storage/innobase/include/fsp0fsp.h#L166-L172)） |

![FSP Header 布局](/images/mysql-btree/fsp_header.png)

*图 6-4 FSP Header 结构：文件级 Extent 链表、Inode Page 链表与下一个 Segment id（原文配图）*

这些全局链表的意义（与原文一致）：

- `FSP_FREE`、`FSP_FREE_FRAG`、`FSP_FULL_FRAG` 是文件内**全局**的 Extent 资源链表；需要的时候按需分配给不同的 Segment 并允许其持有；
- Segment 归还的 Extent（完全空闲的）也会回到 FSP Header 的全局链表中，供后续需求使用；
- `FSP_SEG_INODES_FULL` / `FSP_SEG_INODES_FREE` 管理所有 Inode Page 的分配；
- 全局空间资源不足时，通过文件的向后扩张（`fsp_fill_free_list()`、`fsp_try_extend_data_file...` 等）以及在内存中缓存 `FSP_SIZE`/`FSP_FREE_LIMIT`/free list 长度（`fil_space_t` 上的 cached 字段）来获得新的 Extent 资源。

`fsp_reserve_free_extents()`（[fsp0fsp.cc:3213-3253](storage/innobase/fsp/fsp0fsp.cc#L3213-L3253)）的注释精辟地说明了「预留」的语义：所有可能从表空间使用多个页的 mtr（例如 B+Tree 页分裂）都应事先调用它预留足够的空闲 Extent，保证后续操作**一定成功**；预留用完后再用 `fil_space_release_free_extents()` 释放。它区分三种预留类型（`fsp_reserve_t`，[fsp0types.h:135-141](storage/innobase/include/fsp0types.h#L135-L141)）：

- `FSP_NORMAL`：普通增长型操作（B+Tree 插入）；
- `FSP_UNDO`：Undo 日志分配；
- `FSP_CLEANING`：Purge 等清理型操作（长期看会释放空间）。空间紧张时优先满足 `FSP_UNDO` / `FSP_CLEANING`，避免「库满了但无法释放空间」的死局；
- 对于小于 `FSP_EXTENT_SIZE` 页的小表空间还有特殊规则：不按整 Extent 预留，只保证有足够的空闲页。

### 6.4 分配与释放：从 B+Tree 到文件

**一句话理解**：从 B+Tree 的一句"我要一页"，到文件回答"给你第几页"，中间就是 `fseg_alloc_page_no()` 的 7 步策略：能用 hint 就用 hint → 能用自己小金库的页就用 → 碎片额度没用完就零领 → 不然就整沓领。

把 [4.3](#43-btree-的修改插入删除) 的写路径与本节串起来：

1. **悲观插入前**：`btr_cur_pessimistic_insert()` 预留 `n_extents = cursor->tree_height / 16 + 3` 个 Extent（[btr0cur.cc:2984-2990](storage/innobase/btr/btr0cur.cc#L2984-L2990)）；**悲观删除前**：`btr_cur_pessimistic_delete()` 预留 `n_extents = cursor->tree_height / 32 + 1` 个 Extent（[btr0cur.cc:4691-4699](storage/innobase/btr/btr0cur.cc#L4691-L4699)）。
2. **分裂/根升高时分配页**：`btr_page_split_and_insert()` / `btr_root_raise_and_insert()` 调用 `btr_page_alloc()` → `btr_page_alloc_priv()` → `btr_page_alloc_low()`（[btr0btr.cc:407-452](storage/innobase/btr/btr0btr.cc#L407-L452)）。它先从根页 `btr_root_get()` 拿到 Root 页，按 `level` 定位 `PAGE_BTR_SEG_LEAF` 或 `PAGE_BTR_SEG_TOP` 的 Segment Header，再调用 `fseg_alloc_free_page_general(seg_header, hint_page_no, file_direction, reserved_ext > 0, mtr, init_mtr)`。
3. **`fseg_alloc_free_page_general()`**（[fsp0fsp.cc:3126-3174](storage/innobase/fsp/fsp0fsp.cc#L3126-L3174)）：X-lock 表空间 Latch（`mtr_x_lock_space`）→ `fseg_inode_get()` 通过 FSEG Header 找到 Inode Entry → 若调用者没预留则 `fsp_reserve_free_extents(&n_reserved, space_id, 2, FSP_NORMAL, mtr)` → `fseg_alloc_free_page_low()` → `fseg_alloc_page_no()` 选页 → `fsp_page_create()` 把页从磁盘/内存中初始化并返回 block。
4. **`fseg_alloc_page_no()` 的 7 级分配策略**（[fsp0fsp.cc:2867-3089](storage/innobase/fsp/fsp0fsp.cc#L2867-L3089)）——它集中体现了 Segment 如何尽量拿连续页：

| 分支 | 触发条件（源码注释概括） | 行为 |
| --- | --- | --- |
| 1 | `hint` 所在页属于本 Segment 且是空闲的 | 直接取 hint 页（[L2911-2924](storage/innobase/fsp/fsp0fsp.cc#L2911-L2924)） |
| 2 | hint 所在 Extent 是全局 `XDES_FREE`，且 Segment 空闲页比例过低、已用页数 `>= FSEG_FRAG_LIMIT` | 把这个 Extent 从全局 `FSP_FREE` 分给本 Segment，取 hint 页（[L2925-2944](storage/innobase/fsp/fsp0fsp.cc#L2925-L2944)） |
| 3 | 指定了方向且需要扩张、已用页数 `>= FSEG_FRAG_LIMIT` | `fseg_alloc_free_extent()` 取一个 Extent，按 `FSP_DOWN` 取末页 / `FSP_UP` 取首页（[L2945-2967](storage/innobase/fsp/fsp0fsp.cc#L2945-L2967)） |
| 4 | hint 所在 Extent 已属于本 Segment 且未满 | 在该 Extent 内找一个空闲页（[L2968-2981](storage/innobase/fsp/fsp0fsp.cc#L2968-L2981)） |
| 5 | Segment 仍有预留未用的页（`used < reserved`） | 从 `FSEG_NOT_FULL` / `FSEG_FREE` 取一页（[L2982-3000](storage/innobase/fsp/fsp0fsp.cc#L2982-L3000)） |
| 6 | 碎片页数组未满（`used < FSEG_FRAG_LIMIT`） | `fsp_alloc_page_no()` 从表空间碎片 Extent 拿单个页，页号记入 `FSEG_FRAG_ARR`（[L3001-3018](storage/innobase/fsp/fsp0fsp.cc#L3001-L3018)） |
| 7 | 其余 | `fseg_alloc_free_extent()` 分配新 Extent 并取其中一页（[L3019-3037](storage/innobase/fsp/fsp0fsp.cc#L3019-L3037)） |

5. **释放页**：`btr_page_free()`（[btr0btr.cc:596-608](storage/innobase/btr/btr0btr.cc#L596-L608)）→ `btr_page_free_low()`（[btr0btr.cc:552-594](storage/innobase/btr/btr0btr.cc#L552-L594)）按 level 选 Segment Header 后调用 `fseg_free_page(seg_header, space, page_no, level != ULINT_UNDEFINED, mtr)`（[btr0btr.cc:583-584](storage/innobase/btr/btr0btr.cc#L583-L584)），把页归还给 Segment（若整个 Extent 空闲则回到 Segment 的 `FSEG_FREE`，必要时再归还给 `FSP_FREE`）。

补充两个 trunk 中的实现细节：

- `fsp_alloc_free_extent()`（[fsp0fsp.cc:1715-1766](storage/innobase/fsp/fsp0fsp.cc#L1715-L1766)）：若 `hint` 所在的 Extent 状态为 `XDES_FREE` 就直接用它，否则从 `FSP_FREE` 表头取一个；free list 为空则 `fsp_fill_free_list()` 把 `FSP_FREE_LIMIT` 以上的空间初始化成新的空闲 Extent。取出的 Extent 通过 `flst_remove(header + FSP_FREE, ...)` 摘除。
- `fsp_alloc_page_no()`（[fsp0fsp.cc:1830-1917](storage/innobase/fsp/fsp0fsp.cc#L1830-L1917)）与 `fsp_alloc_from_free_frag()`（[fsp0fsp.cc:1768-1794](storage/innobase/fsp/fsp0fsp.cc#L1768-L1794)）：从 `XDES_FREE_FRAG` 链表找一个有空页的 Extent，用 `xdes_find_bit()` 找空闲页并清 `XDES_FREE_BIT`；当该 Extent 全部用完时，把它从 `FSP_FREE_FRAG` 移到 `FSP_FULL_FRAG` 并更新 `FSP_FRAG_N_USED`。
- trunk 还提供 `btr_extent_alloc()`（[btr0btr.cc:454-466](storage/innobase/btr/btr0btr.cc#L454-L466)）与 `fseg_alloc_pages_of_extent()`（[fsp0fsp.cc:5112](storage/innobase/fsp/fsp0fsp.cc#L5112)），用于一次为 Segment 申请整个 Extent（批量导入等路径使用），这是 8.0 之后新增的批量分配接口。

### 6.5 一张 IBD 文件的全景图

**一句话理解**：一张 IBD 文件 = Page 0 总务处（FSP_HDR + 前 256 张登记卡）+ Page 2 账本页（Inode Page）+ 若干 B+Tree 数据页 + 每 256MB 一个的 XDES 页。

综合 6.1~6.4，原文用一张示意图总结了「B+Tree 文件空间组织」；下面是按本仓库源码常量还原的文字版：

- **Page 0（FSP_HDR）**：FSP Header 记录全局 Extent 链表、Inode Page 链表、`FSP_SEG_ID` 等；其内的 XDES[0..255] 管理前 256 个 Extent。
- **Page 2（Inode Page）**：通常是一个表空间中的第一个 Inode Page（`FSP_FIRST_INODE_PAGE_NO = 2`），存放多个 192B 的 Inode Entry；若 B+Tree 的 Root Page 是 Page 3（举例），它的 `PAGE_BTR_SEG_LEAF` / `PAGE_BTR_SEG_TOP` 两个 FSEG Header 分别指向 Page 2 上的两个 Inode Entry。
- **每个 Segment 的 Inode Entry**：维护 `FSEG_FREE` / `FSEG_NOT_FULL` / `FSEG_FULL` 三条 Extent 链表，以及最多 32 个碎片页号；这三条链表中的节点就是各 Extent 的 `XDES_FLST_NODE`，它们跨 Inode Page 与 XDES Page 串联。
- **XDES Page**：Page 0 本身以及 Page 16384、32768……（每隔 256MB）是描述符页，各含 256 个 40B 的 XDES Entry，通过 `XDES_STATE` / `XDES_BITMAP` / `XDES_ID` 记录每个 64 页 Extent 的归属与页使用情况。

```mermaid
flowchart TB
    classDef special fill:#F3E5F5,stroke:#6A1B9A,color:#4A148C
    classDef inode fill:#FFF3E0,stroke:#EF6C00,color:#E65100
    classDef root fill:#E3F2FD,stroke:#1565C0,stroke-width:2px,color:#0D47A1
    classDef data fill:#E8F5E9,stroke:#2E7D32,color:#1B5E20
    classDef xdes fill:#FFFDE7,stroke:#F9A825,color:#795548

    subgraph IBD["表空间文件 table.ibd"]
        P0["Page 0：FSP_HDR<br/>总务处：全局 Extent 链表 + 下一个 seg id<br/>XDES[0..255]"]:::special
        P2["Page 2：Inode Page<br/>Inode Entry × N（每个 192B）<br/>三条 Extent 链表 + 32 个碎片页槽"]:::inode
        P3["Page 3：Root Page（level=2）<br/>PAGE_BTR_SEG_LEAF（10B）<br/>PAGE_BTR_SEG_TOP（10B）"]:::root
        IDX["叶子 / 非叶子 B+Tree Page<br/>（属于各自 Segment 的 Extent 或碎片页）"]:::data
        P16384["Page 16384：XDES Page（每 256MB 一个）<br/>XDES[0..255] 描述后续 256 个 Extent"]:::xdes
    end
    P3 -->|"PAGE_BTR_SEG_LEAF<br/>(space, page 2, offset)"| P2
    P3 -->|"PAGE_BTR_SEG_TOP<br/>(space, page 2, offset)"| P2
    P2 -->|"FSEG_FREE / NOT_FULL / FULL<br/>链表节点 XDES_FLST_NODE"| P16384
    P2 -->|"分配 / 持有"| IDX
    IDX -->|"XDES_STATE / XDES_BITMAP / XDES_ID"| P0
    style IBD fill:#FAFAFA,stroke:#90A4AE,color:#263238
    linkStyle default stroke:#607D8B,stroke-width:1.5px
```

![IBD 文件空间组织全景](/images/mysql-btree/file.png)

*图 6-5 IBD 文件空间组织：Root Page 的 Segment Header → Inode Page → Extent/XDES → 数据页（原文配图）*

> 原文的总结可以直接对应到源码：为了高效地满足 IBD 文件内多个 B+Tree 所需空间的分配及释放需求，InnoDB 首先将连续 64 个 16KB 的 Page 组织成一个 **Extent**；从 Page 0 开始每隔 256MB 放一个特殊的 **XDES Page**，每个 XDES Page 有 256 个 40B 的 **XDES Entry** 维护对应 Extent 中的 Page 分配情况。同时为逻辑上相关的 Page 设计了 **Segment** 的概念，每个 B+Tree 的叶子和非叶子节点分别对应一个 Segment，IBD 可以按 Extent 或 Page 为单位为 Segment 分配需要的节点空间，每个 Segment 指向一个 Inode Page 上的 192 字节 **Inode Entry**，作为其当前持有的 Page 或 Extent 空间的元信息。

---

## 7. 总结

> **三句话记住全文**：
> 1. **结构**：B+Tree 是"矮胖的多层目录"——内部页只存 Key 和子页号，叶子页存记录并用双向链表串起来；Record 带小票头、Page 带小目录。
> 2. **访问**：先定位（根→叶，页内 Slot 二分 + 小范围线性），再走"先乐观（只锁叶子）再悲观（锁树、允许分裂/合并）"的写路径。
> 3. **保障**：并发用 `index->lock` + `block->lock` 的「锁子树」；崩溃恢复靠 MTR 把多页修改打包并以 `MLOG_MULTI_REC_END` 定界；空间分配靠 Extent/XDES + Segment/Inode。

按原文的总结脉络，本文的工作可以归纳为：

1. **理论背景**：介绍了 B+Tree 这一多叉平衡索引结构的来源与核心性质——所有数据在叶子、非叶子只存 Key 与子指针、叶子横向串联、分裂/合并从叶子向上传导、仅根的变化改变树高，因此查找/插入/删除均为 `O(log N)`。
2. **B+Tree 在 InnoDB 中的三个角色**：
   - **数据维护与访问**：每表一棵聚簇索引 B+Tree（Key = 主键、Value = 整行），二级索引 B+Tree 的 Value 是主键（需要回表）；所有 SQL 操作经 Server 层优化器后都归结为对 B+Tree 的访问。
   - **并发控制**：Lock + MVCC 负责事务隔离；只有聚簇索引记录带 `DATA_TRX_ID` / `DATA_ROLL_PTR`；删除通过 Ghost Record（Delete Mark）转为原地更新；Latch 保护 B+Tree 物理结构。
   - **故障恢复**：结构变更由 **MTR** 打包，多页修改的 Redo 末尾以 `MLOG_MULTI_REC_END`（或单条记录首字节 `MLOG_SINGLE_REC_FLAG`）定界，崩溃恢复时只有完整 mtr 才会被重放。
3. **数据组织**：从记录头 5 字节（next、status/heap_no、info_bits/n_owned）、变长列长度、NULL 位图，到 16KB Page 的 FIL Header、Index Header（其中 compact 标志、`PAGE_LAST_INSERT`、`PAGE_MAX_TRX_ID`、`PAGE_LEVEL`、两个 FSEG Header）、Infimum/Supremum 哨兵、从页尾向下增长的 Page Directory 与 4~8 条 owned 约束、`PAGE_FREE` / `PAGE_GARBAGE` 空间复用，再到横向 `FIL_PAGE_PREV/NEXT` 链表与纵向 node_ptr，构成完整的「Record → Page → Tree」。
4. **B+Tree 的访问**：`btr_cur_search_to_nth_level()` 从根页逐层调用 `page_cur_search_with_match()`（Directory Slot 二分 + Slot 内线性）定位到叶子；`btr_cur_optimistic_update/insert/delete` 与 `btr_cur_pessimistic_update/insert/delete` 构成先乐观再悲观的写路径；`btr_page_split_and_insert()` / `btr_root_raise_and_insert()` 负责分裂与升层（含 `PAGE_LAST_INSERT` 顺序插入启发式与可能的一分为三），`btr_compress()` / `btr_lift_page_up()` / `btr_can_merge_with_page()` 负责合并与降层。
5. **并发控制**：`index->lock` 与 `block->lock` 两把 `rw_lock_t` 支撑「先乐观再悲观」；5.7+ 将悲观操作的树锁从 X 降为 SX，并通过 `btr_cur_will_modify_tree()` 预估 SMO 影响范围，`tree_blocks[]` 记录并保留可能被修改的祖先，在目标层父页处补 X-latch 保留的祖先、在叶子处由 `btr_cur_latch_leaves()` X-latch 左右兄弟与叶子，实现「锁子树」；原文进一步指出其局限与 PolarDB 的改进方向。
6. **文件组织**：64 个 16KB Page 组成一个 Extent，由每 256MB 一个的 XDES Page 上的 256 个 40B XDES Entry 管理；每个 B+Tree 拥有 Leaf / Top 两个 Segment，各自指向 Inode Page 上 192B 的 Inode Entry（三条 Extent 链表 + 32 个碎片页槽位），并通过 FSP Header 的全局链表与 `fsp_reserve_free_extents()` 完成页的分配、预留与归还。

源码视角下的几个额外要点（超出原文的精确化）：

- `btr_cur_search_to_nth_level()` 的悲观 Latch 细节：**下降期间不锁祖先、只 FIX**，`btr_cur_will_modify_tree()` 为 `false` 的页立刻释放上层，到达目标层的父页时才对保留的祖先补 X 锁；此外还有 `btr_cur_need_opposite_intention()` 的意图升级、`detected_same_key_root` 的死锁规避、根页的 SX 补锁等保护。
- `btr_cur_optimistic_update()` 是按「字段大小是否变化 / 是否外部存储」分派原地更新与删旧插新；删旧插新时用 `lock_rec_store_on_page_infimum()` / `lock_rec_restore_from_page_infimum()` 在页 Infimum 上暂存并恢复记录锁。
- `merge_threshold` 比较的是页面数据字节数 `page_get_data_size()` 与 `UNIV_PAGE_SIZE * merge_threshold / 100`，默认 50，可由 `COMMENT='MERGE_THRESHOLD=...'` 按表或索引修改（1~50）。
- `btr_pcur_t` 保存的「版本号」在 trunk 中是 `m_modify_clock`（配合 `m_block_when_stored` hint），恢复位置时通过 `btr_cur_optimistic_latch_leaves()` → `buf_page_optimistic_get()` 做乐观校验。

---

## 附录 A 版本差异速查

> 原文《庖丁解InnoDB之B+Tree》写于 2025-03-03，基于 MySQL 8.0；本仓库为 MySQL 26.10.0 Innovation trunk。下表只列出能在当前源码中**直接验证**的差异、演进或对原文简化的精确化；其余与原文一致的机制不重复列出。

| 主题 | 原文（基于 8.0）描述 | 本仓库 trunk（26.10.0） | 源码依据 |
| --- | --- | --- | --- |
| MTR 的 Redo 完整性解析 | Redo Parse 过程先找 `MLOG_MULTI_REC_END`，看到标记才重放该段连续 Redo | trunk 将 Redo 解析重构为 `ib::redo::Mtr_view`：`Redo_applier::Impl::parse_mtr()` 逐条解析 `Record_view`，遇到首条 `MLOG_SINGLE_REC_FLAG` 或 `MLOG_MULTI_REC_END` 才返回完整 mtr，否则返回 `Parse_error::Incomplete` 并停止解析；`MLOG_SINGLE_REC_FLAG = 128`、`MLOG_MULTI_REC_END = 31` | [log0redo.cc:81-119](storage/innobase/log/log0redo.cc#L81-L119)、[log0recv.cc:2001-2026](storage/innobase/log/log0recv.cc#L2001-L2026)、[log0recv.cc:2081-2117](storage/innobase/log/log0recv.cc#L2081-L2117)、[mtr0mtr.cc:673-713](storage/innobase/mtr/mtr0mtr.cc#L673-L713)、[mtr0types.h:67](storage/innobase/include/mtr0types.h#L67)、[mtr0types.h:148](storage/innobase/include/mtr0types.h#L148) |
| XDES 状态模型 | 「空闲 / 分配了部分 / 全部分配」的状态 + 每页 Bitmap | trunk 的 `enum xdes_state_t` 细化为 6 个状态：`XDES_NOT_INITED`、`XDES_FREE`、`XDES_FREE_FRAG`、`XDES_FULL_FRAG`、`XDES_FSEG`、`XDES_FSEG_FRAG`；新增把整个 `FREE_FRAG` Extent 租给 Segment 的 `fsp_alloc_xdes_free_frag()`；`XDES_FRAG_N_USED = 2` 表示碎片 Extent 中至少保留的已用页 | [fsp0fsp.h:286-306](storage/innobase/include/fsp0fsp.h#L286-L306)、[fsp0fsp.h:323-324](storage/innobase/include/fsp0fsp.h#L323-L324)、[fsp0fsp.cc:2757-2805](storage/innobase/fsp/fsp0fsp.cc#L2757-L2805)、[fsp0fsp.cc:2819-2865](storage/innobase/fsp/fsp0fsp.cc#L2807-L2865) |
| 每个 Inode Page 的 Inode 数量 | 「最多 84 个 Inode Entry」 | 按当前公式 `FSP_SEG_INODES_PER_PAGE = (page_size.physical() - FSEG_ARR_OFFSET - 10) / FSEG_INODE_SIZE`：`FSEG_ARR_OFFSET = 38 + 12 = 50`、`FSEG_INODE_SIZE = 192`，16KB 页为 `(16384 - 50 - 10) / 192 = 85` 个 | [fsp0fsp.h:196-200](storage/innobase/include/fsp0fsp.h#L196-L200)、[fsp0fsp.h:223-229](storage/innobase/include/fsp0fsp.h#L223-L229)、[fut0lst.h:50-53](storage/innobase/include/fut0lst.h#L50-L53)、[fil0types.h:111](storage/innobase/include/fil0types.h#L111)、[fil0types.h:128](storage/innobase/include/fil0types.h#L128) |
| 记录头 info bits | 列出 Delete Mark、Min Rec Flag、Instant Flag | trunk 的 4 个 info bits 还包括 `REC_INFO_VERSION_FLAG = 0x40`（Row Version）；带 row version / instant 的记录在 NULL 位图前可能多出 1B version 或 1~2B instant 字段数，`rec_init_null_and_len_comp()` 会相应前移 `nulls` | [rec.h:142-154](storage/innobase/rem/rec.h#L142-L154)、[rec.h:1079-1155](storage/innobase/rem/rec.h#L1079-L1155) |
| 悲观搜索的 Latch 细节 | 概念性描述：`tree_blocks` 记录 `btr_cur_will_modify_tree()` 为 true 的节点，到 level=1 时统一加 xlock，再对叶子及前后兄弟加 xlock | 当前实现：默认 `mtr_sx_lock(index->lock)`（purge 急需释放空间或空间索引时退回 `mtr_x_lock`）；下降时祖先页**只 FIX 不 Latch**（`RW_NO_LATCH`），`will_modify_tree()==false` 时立刻释放上层（保留根页）；在目标层父页（`height == level`，此时 `height` 已 `--`）对保留的祖先 X-latch（根页曾释放则补 SX）；叶子的左兄弟/叶子/右兄弟由 `btr_cur_latch_leaves()` 全部 X-latch | [btr0cur.cc:814-834](storage/innobase/btr/btr0cur.cc#L814-L834)、[btr0cur.cc:926-960](storage/innobase/btr/btr0cur.cc#L926-L960)、[btr0cur.cc:1440-1476](storage/innobase/btr/btr0cur.cc#L1440-L1476)、[btr0cur.cc:182-330](storage/innobase/btr/btr0cur.cc#L182-L330) |
| 悲观下降中的特殊处理 | 原文未展开 | trunk 还有：`btr_cur_need_opposite_intention()` 命中时把意图升级为 `BTR_INTENTION_BOTH` 并从根重搜；非唯一索引的 `detected_same_key_root` 逻辑保留父页避免死锁；`btr_insert_into_right_sibling()` 情形转入 opposite-intention 重试 | [btr0cur.cc:582-605](storage/innobase/btr/btr0cur.cc#L582-L605)、[btr0cur.cc:1306-1337](storage/innobase/btr/btr0cur.cc#L1306-L1337)、[btr0cur.cc:1393-1438](storage/innobase/btr/btr0cur.cc#L1393-L1438)、[btr0cur.cc:1588-1607](storage/innobase/btr/btr0cur.cc#L1588-L1607) |
| Update 的乐观判定 | 简化为「新值更小 → in-place；新值更大 → 删旧插新」 | 源码按 `row_upd_changes_field_size_or_external()` 分派：字段大小不变且无外部存储 → `btr_cur_update_in_place()`；只要字段大小变化（**无论变大变小**）或外部存储变化 → 构造 new_entry 删旧插新；若删除后页数据量低于 `BTR_CUR_PAGE_COMPRESS_LIMIT` 则返回 `DB_UNDERFLOW` 交给悲观路径 | [btr0cur.cc:3531-3557](storage/innobase/btr/btr0cur.cc#L3531-L3557)、[btr0cur.cc:3620-3629](storage/innobase/btr/btr0cur.cc#L3620-L3629)、[row0upd.cc:354](storage/innobase/row/row0upd.cc#L354) |
| 分裂重试与「一分为三」 | 提到第二次分裂会用 `btr_page_get_split_rec` 选择能放下的 split_rec | trunk 以 `n_iterations` 循环实现：第二次进入时 `split_rec = btr_page_get_split_rec(cursor, tuple)`，`direction = FSP_UP`；非压缩页断言 `n_iterations < 2`（最多两轮分裂） | [btr0btr.cc:2398-2406](storage/innobase/btr/btr0btr.cc#L2398-L2406)、[btr0btr.cc:1766-1871](storage/innobase/btr/btr0btr.cc#L1766-L1871)、[btr0btr.cc:2658-2674](storage/innobase/btr/btr0btr.cc#L2658-L2674) |
| 合并阈值口径 | 「Page 中的剩余 Record 值是否小于阈值」 | 精确口径：`page_get_data_size(page)`（数据字节数）与 `BTR_CUR_PAGE_COMPRESS_LIMIT(index) = UNIV_PAGE_SIZE * merge_threshold / 100` 比较，默认 50；`MERGE_THRESHOLD` 从表/索引 COMMENT 解析（1~50） | [btr0cur.h:608-611](storage/innobase/include/btr0cur.h#L608-L611)、[btr0cur.ic:107-162](storage/innobase/include/btr0cur.ic#L107-L162)、[dict0mem.h:1064](storage/innobase/include/dict0mem.h#L1064)、[dict0dd.cc:3083-3105](storage/innobase/dict/dict0dd.cc#L3083-L3105)、[ha_innodb.cc:13710-13737](storage/innobase/handler/ha_innodb.cc#L13710-L13737) |
| `btr_pcur_t` 的「版本号」 | 原文字面描述为「btr_pcur_t 中保存获取 cursor 时的版本号」 | 对应 trunk 中的 `m_modify_clock` + `m_block_when_stored`（Buffer Block hint）；`restore_position()` 经 `btr_cur_optimistic_latch_leaves()` → `buf_page_optimistic_get()` 校验 clock 未变后复用位置，否则从 `m_old_rec` 重建 dtuple 重新搜索 | [btr0pcur.h:472-480](storage/innobase/include/btr0pcur.h#L472-L480)、[btr0pcur.cc:106-113](storage/innobase/btr/btr0pcur.cc#L106-L113)、[btr0pcur.cc:147-294](storage/innobase/btr/btr0pcur.cc#L147-L294)、[btr0cur.cc:341-405](storage/innobase/btr/btr0cur.cc#L341-L405) |
| 整 Extent 批量分配接口 | 原文未提及 | trunk 提供 `btr_extent_alloc()` → `fseg_alloc_pages_of_extent()`，供批量加载等路径一次为 Segment 分配整个 Extent | [btr0btr.h:512-522](storage/innobase/include/btr0btr.h#L512-L522)、[btr0btr.cc:454-466](storage/innobase/btr/btr0btr.cc#L454-L466)、[fsp0fsp.cc:5112](storage/innobase/fsp/fsp0fsp.cc#L5112) |
| 根页是叶子时的 Latch | 原文未展开 | `btr_cur_latch_for_root_leaf()` 计算 root-is-leaf 场景期望的 Latch 类型（SEARCH → S，MODIFY_LEAF/TREE → X，CONT_*/NO_LATCHES → 无）；实际 `rw_latch` 不一致时释放并按正确模式重取页 | [btr0cur.cc:431-456](storage/innobase/btr/btr0cur.cc#L431-L456)、[btr0cur.cc:1070-1083](storage/innobase/btr/btr0cur.cc#L1070-L1083) |

---

## 附录 B 源码索引

| 文件 | 主要内容 | 关键符号 / 行号 |
| --- | --- | --- |
| [btr0cur.h](storage/innobase/include/btr0cur.h) | 树游标与 B+Tree 访问接口声明 | `btr_cur_t` [L668-740](storage/innobase/include/btr0cur.h#L668-L740)；`BTR_CUR_PAGE_COMPRESS_LIMIT` [L608-611](storage/innobase/include/btr0cur.h#L608-L611)；`btr_cur_optimistic_delete` 内联封装 [L449-463](storage/innobase/include/btr0cur.h#L449-L463)；`btr_cur_pessimistic_delete` 声明 [L465-495](storage/innobase/include/btr0cur.h#L465-L495) |
| [btr0cur.ic](storage/innobase/include/btr0cur.ic) | 合并推荐、删除阈值、删除标记设置 | `btr_cur_compress_recommendation` [L107-132](storage/innobase/include/btr0cur.ic#L107-L132)；`btr_cur_can_delete_without_compress` [L137-162](storage/innobase/include/btr0cur.ic#L137-L162)；`btr_rec_set_deleted_flag` [L164-173](storage/innobase/include/btr0cur.ic#L164-L173) |
| [btr0cur.cc](storage/innobase/btr/btr0cur.cc) | B+Tree 搜索、Latch 策略、乐观/悲观增删改、Delete Mark | `btr_intention_t` [L108-112](storage/innobase/btr/btr0cur.cc#L108-L112)；`btr_cur_latch_leaves` [L182-330](storage/innobase/btr/btr0cur.cc#L182-L330)；`btr_cur_optimistic_latch_leaves` [L341-405](storage/innobase/btr/btr0cur.cc#L341-L405)；`btr_cur_get_and_clear_intention` [L407-429](storage/innobase/btr/btr0cur.cc#L407-L429)；`btr_cur_will_modify_tree` [L458-580](storage/innobase/btr/btr0cur.cc#L458-L580)；`btr_cur_need_opposite_intention` [L582-605](storage/innobase/btr/btr0cur.cc#L582-L605)；`btr_cur_search_to_nth_level` [L618-1698](storage/innobase/btr/btr0cur.cc#L618-L1698)；`btr_cur_insert_if_possible` [L2516-2549](storage/innobase/btr/btr0cur.cc#L2516-L2549)；`btr_cur_ins_lock_and_undo` [L2553-2629](storage/innobase/btr/btr0cur.cc#L2553-L2629)；`btr_cur_optimistic_insert` [L2661-2922](storage/innobase/btr/btr0cur.cc#L2661-L2922)；`btr_cur_pessimistic_insert` [L2929-3069](storage/innobase/btr/btr0cur.cc#L2929-L3069)；`btr_cur_upd_lock_and_undo` [L3075-3123](storage/innobase/btr/btr0cur.cc#L3075-L3123)；`btr_cur_update_in_place` [L3313-3421](storage/innobase/btr/btr0cur.cc#L3313-L3421)；`btr_cur_optimistic_update` [L3478-3718](storage/innobase/btr/btr0cur.cc#L3478-L3718)；`btr_cur_pessimistic_update` [L3759-4159](storage/innobase/btr/btr0cur.cc#L3759-L4159)；`btr_cur_del_mark_set_clust_rec` [L4274-4350](storage/innobase/btr/btr0cur.cc#L4274-L4350)；`btr_cur_del_mark_set_sec_rec` [L4419-4455](storage/innobase/btr/btr0cur.cc#L4419-L4455)；`btr_cur_compress_if_useful` [L4487-4523](storage/innobase/btr/btr0cur.cc#L4487-L4523)；`btr_cur_optimistic_delete_func` [L4525-4604](storage/innobase/btr/btr0cur.cc#L4525-L4604)；`btr_cur_pessimistic_delete` [L4606-4816](storage/innobase/btr/btr0cur.cc#L4606-L4816) |
| [btr0btr.h](storage/innobase/include/btr0btr.h) | Latch 模式枚举与标志、页分配接口 | `BTR_MAX_LEVELS` [L52-59](storage/innobase/include/btr0btr.h#L52-L59)；`enum btr_latch_mode` [L64-84](storage/innobase/include/btr0btr.h#L64-L84)；意图/功能标志 [L86-132](storage/innobase/include/btr0btr.h#L86-L132)；`btr_page_alloc` 宏 [L481-510](storage/innobase/include/btr0btr.h#L481-L510)；`btr_extent_alloc` [L512-522](storage/innobase/include/btr0btr.h#L512-L522)；`btr_page_free` / `btr_page_create` [L524-536](storage/innobase/include/btr0btr.h#L524-L536) |
| [btr0btr.ic](storage/innobase/include/btr0btr.ic) | 页字段访问器与子页号解析 | `btr_block_get_func` [L42-57](storage/innobase/include/btr0btr.ic#L42-L57)；`btr_page_get_index_id` [L77-83](storage/innobase/include/btr0btr.ic#L77-L83)；`btr_page_get_level` [L85-98](storage/innobase/include/btr0btr.ic#L85-L98)；`btr_page_get_next` / `prev` [L120-155](storage/innobase/include/btr0btr.ic#L120-L155)；`btr_node_ptr_get_child_page_no` [L175-193](storage/innobase/include/btr0btr.ic#L175-L193)；`btr_is_first_page_on_level` [L195-200](storage/innobase/include/btr0btr.ic#L195-L200) |
| [btr0btr.cc](storage/innobase/btr/btr0btr.cc) | 分区、分裂、合并、升降层、根页操作、创建索引 | `btr_page_create` [L330-368](storage/innobase/btr/btr0btr.cc#L330-L368)；`btr_page_alloc_low` [L401-452](storage/innobase/btr/btr0btr.cc#L401-L452)；`btr_extent_alloc` [L454-466](storage/innobase/btr/btr0btr.cc#L454-L466)；`btr_page_alloc_priv` [L468-486](storage/innobase/btr/btr0btr.cc#L468-L486)；`btr_page_free_low` [L552-594](storage/innobase/btr/btr0btr.cc#L552-L594)；`btr_page_free` [L596-608](storage/innobase/btr/btr0btr.cc#L596-L608)；`btr_create` [L860-983](storage/innobase/btr/btr0btr.cc#L860-L983)；`btr_root_raise_and_insert` [L1492-1670](storage/innobase/btr/btr0btr.cc#L1492-L1670)；`btr_page_get_split_rec_to_left` [L1675-1708](storage/innobase/btr/btr0btr.cc#L1675-L1708)；`btr_page_get_split_rec_to_right` [L1713-1759](storage/innobase/btr/btr0btr.cc#L1713-L1759)；`btr_page_get_split_rec` [L1766-1871](storage/innobase/btr/btr0btr.cc#L1766-L1871)；`btr_page_insert_fits` [L1876-1952](storage/innobase/btr/btr0btr.cc#L1876-L1952)；`btr_insert_on_non_leaf_level` [L1962-2020](storage/innobase/btr/btr0btr.cc#L1962-L2020)；`btr_attach_half_pages` [L2024-2162](storage/innobase/btr/btr0btr.cc#L2024-L2162)；`btr_insert_into_right_sibling` [L2202-2306](storage/innobase/btr/btr0btr.cc#L2202-L2306)；`btr_page_split_and_insert` [L2315-2692](storage/innobase/btr/btr0btr.cc#L2315-L2692)；`btr_level_list_remove` [L2700-2743](storage/innobase/btr/btr0btr.cc#L2700-L2743)；`btr_node_ptr_delete` [L2844-2861](storage/innobase/btr/btr0btr.cc#L2844-L2861)；`btr_lift_page_up` [L2866-3031](storage/innobase/btr/btr0btr.cc#L2866-L3031)；`btr_compress` [L3033-3489](storage/innobase/btr/btr0btr.cc#L3033-L3489)；`btr_can_merge_with_page` [L4672-4749](storage/innobase/btr/btr0btr.cc#L4672-L4749) |
| [btr0pcur.h](storage/innobase/include/btr0pcur.h) / [btr0pcur.cc](storage/innobase/btr/btr0pcur.cc) | 持久游标：保存/恢复位置与 modify clock | `btr_pcur_t` [btr0pcur.h L96-504](storage/innobase/include/btr0pcur.h#L96-L504)；`open()` 调搜索 [btr0pcur.h L518-545](storage/innobase/include/btr0pcur.h#L518-L545)；`store_position` [btr0pcur.cc L42-114](storage/innobase/btr/btr0pcur.cc#L42-L114)；`restore_position` [btr0pcur.cc L147-294](storage/innobase/btr/btr0pcur.cc#L147-L294) |
| [page0cur.cc](storage/innobase/page/page0cur.cc) | 页内二分/线性查找、页内插入与删除 | `page_cur_search_with_match` [L328-600](storage/innobase/page/page0cur.cc#L328-L600)；`page_cur_search_with_match_bytes` [L616](storage/innobase/page/page0cur.cc#L616)；`page_cur_insert_rec_low` [L1239](storage/innobase/page/page0cur.cc#L1239)（关键段 [L1285-1330](storage/innobase/page/page0cur.cc#L1285-L1330)、[L1367-1417](storage/innobase/page/page0cur.cc#L1367-L1417)）；`page_cur_delete_rec` [L2320-2457](storage/innobase/page/page0cur.cc#L2320-L2457) |
| [page0page.cc](storage/innobase/page/page0page.cc) / [page0page.ic](storage/innobase/include/page0page.ic) / [page0page.h](storage/innobase/include/page0page.h) | 页创建、空间分配/释放、Directory 维护 | Directory 常量 [page0page.h L51-74](storage/innobase/include/page0page.h#L51-L74)；`page_mem_alloc_heap` [page0page.cc L221-252](storage/innobase/page/page0page.cc#L221-L252)；`page_create_low` [page0page.cc L304-355](storage/innobase/page/page0page.cc#L304-L355)；`page_dir_split_slot` [page0page.cc L1291-1346](storage/innobase/page/page0page.cc#L1291-L1346)；`page_dir_balance_slot` [page0page.cc L1348-1411](storage/innobase/page/page0page.cc#L1348-L1411)；`page_get_middle_rec` [page0page.ic L436-445](storage/innobase/include/page0page.ic#L436-L445)；`page_dir_get_nth_slot` [page0page.ic L513-523](storage/innobase/include/page0page.ic#L513-L523)；`page_dir_slot_get_rec` [page0page.ic L540-546](storage/innobase/include/page0page.ic#L540-L546)；`page_dir_slot_get_n_owned` [page0page.ic L558-569](storage/innobase/include/page0page.ic#L558-L569)；`page_get_data_size` [page0page.ic L808-824](storage/innobase/include/page0page.ic#L808-L824)；`page_mem_alloc_free` [page0page.ic L827-853](storage/innobase/include/page0page.ic#L827-L853)；`page_get_max_insert_size_after_reorganize` [page0page.ic L908-928](storage/innobase/include/page0page.ic#L908-L928)；`page_mem_free` [page0page.ic L931-961](storage/innobase/include/page0page.ic#L931-L961) |
| [page0types.h](storage/innobase/include/page0types.h) | Index Header 偏移、哨兵偏移、Heap No、搜索模式 | Index Header 偏移 [L45-105](storage/innobase/include/page0types.h#L45-L105)；Infimum/Supremum 偏移 [L107-125](storage/innobase/include/page0types.h#L107-L125)；Heap No [L127-137](storage/innobase/include/page0types.h#L127-L137)；方向 [L139-147](storage/innobase/include/page0types.h#L139-L147)；`page_cur_mode_t` [L175-182](storage/innobase/include/page0types.h#L175-L182) |
| [rec.h](storage/innobase/rem/rec.h) / [rec.cc](storage/innobase/rem/rec.cc) / [rem0types.h](storage/innobase/include/rem0types.h) | Compact/REDUNDANT 记录头、info bits、记录偏移解析 | `typedef byte rec_t` [rem0types.h L40-41](storage/innobase/include/rem0types.h#L40-L41)；记录头位域/info bits [rec.h L85-165](storage/innobase/rem/rec.h#L85-L165)；状态值 [rec.h L180-184](storage/innobase/rem/rec.h#L180-L184)；`rec_get_bit_field_1` [rec.h L276-286](storage/innobase/rem/rec.h#L276-L286)；`rec_init_null_and_len_comp` [rec.h L1079-1155](storage/innobase/rem/rec.h#L1079-L1155)；`rec_init_offsets_comp_ordinary` [rec.h L1157](storage/innobase/rem/rec.h#L1157)；`rec_init_offsets_new` [rec.cc L50-155](storage/innobase/rem/rec.cc#L50-L155) |
| [rem0rec.ic](storage/innobase/include/rem0rec.ic) | 记录 next 偏移读写 | `rec_set_next_offs_new` [L258-280](storage/innobase/include/rem0rec.ic#L258-L280)；`rec_get_n_owned_new` [L315-323](storage/innobase/include/rem0rec.ic#L315-L323) |
| [data0type.h](storage/innobase/include/data0type.h) | 系统列定义 | `DATA_ROW_ID` / `DATA_TRX_ID` / `DATA_ROLL_PTR` / `DATA_N_SYS_COLS` [L173-194](storage/innobase/include/data0type.h#L173-L194) |
| [fil0types.h](storage/innobase/include/fil0types.h) / [fil0fil.h](storage/innobase/include/fil0fil.h) | FIL Header 偏移与页类型 | FIL Header 偏移 [fil0types.h L39-119](storage/innobase/include/fil0types.h#L39-L119)；页类型常量 [fil0fil.h L1558-1606](storage/innobase/include/fil0fil.h#L1558-L1606) |
| [univ.i](storage/innobase/include/univ.i) | 页大小常量 | `UNIV_PAGE_SIZE_SHIFT_*` / `UNIV_PAGE_SIZE_DEF` [L305-324](storage/innobase/include/univ.i#L305-L324) |
| [fsp0fsp.h](storage/innobase/include/fsp0fsp.h) / [fsp0fsp.ic](storage/innobase/include/fsp0fsp.ic) / [fsp0types.h](storage/innobase/include/fsp0types.h) | FSP Header、FSEG/Inode、XDES 常量与偏移计算 | FSP Header 常量 [fsp0fsp.h L126-172](storage/innobase/include/fsp0fsp.h#L126-L172)；FSEG/Inode 常量 [fsp0fsp.h L183-255](storage/innobase/include/fsp0fsp.h#L183-L255)；XDES 常量 + `xdes_state_t` [fsp0fsp.h L257-325](storage/innobase/include/fsp0fsp.h#L257-L325)；Extent 大小表 [fsp0types.h L55-75](storage/innobase/include/fsp0types.h#L55-L75)；FSEG Header [fsp0types.h L81-95](storage/innobase/include/fsp0types.h#L81-L95)；页地图 [fsp0types.h L149-183](storage/innobase/include/fsp0types.h#L149-L183)；`xdes_calc_descriptor_index/page` / `xdes_get_bit` / `xdes_arr_size` [fsp0fsp.ic L212-279](storage/innobase/include/fsp0fsp.ic#L212-L279) |
| [fsp0fsp.cc](storage/innobase/fsp/fsp0fsp.cc) | Extent/Segment/Inode 分配与释放 | `fsp_alloc_free_extent` [L1715-1766](storage/innobase/fsp/fsp0fsp.cc#L1715-L1766)；`fsp_alloc_from_free_frag` [L1768-1794](storage/innobase/fsp/fsp0fsp.cc#L1768-L1794)；`fsp_alloc_page_no` [L1830-1917](storage/innobase/fsp/fsp0fsp.cc#L1830-L1917)；`fsp_alloc_seg_inode_page` [L2135-2175](storage/innobase/fsp/fsp0fsp.cc#L2135-L2175)；`fsp_alloc_seg_inode` [L2177-2228](storage/innobase/fsp/fsp0fsp.cc#L2177-L2228)；`fseg_inode_try_get` / `fseg_inode_get` [L2278-2307](storage/innobase/fsp/fsp0fsp.cc#L2278-L2307)；`fseg_create_general` [L2411-2546](storage/innobase/fsp/fsp0fsp.cc#L2411-L2546)；`fsp_alloc_xdes_free_frag` [L2757-2805](storage/innobase/fsp/fsp0fsp.cc#L2757-L2805)；`fseg_alloc_free_extent` [L2807-2865](storage/innobase/fsp/fsp0fsp.cc#L2807-L2865)；`fseg_alloc_page_no` [L2867-3089](storage/innobase/fsp/fsp0fsp.cc#L2867-L3089)；`fseg_alloc_free_page_low` [L3091-3105](storage/innobase/fsp/fsp0fsp.cc#L3091-L3105)；`fseg_alloc_free_page_general` [L3126-3174](storage/innobase/fsp/fsp0fsp.cc#L3126-L3174)；`fsp_reserve_free_extents` [L3213-3253](storage/innobase/fsp/fsp0fsp.cc#L3213-L3253)；`fseg_alloc_pages_of_extent` [L5112](storage/innobase/fsp/fsp0fsp.cc#L5112) |
| [mtr0mtr.h](storage/innobase/include/mtr0mtr.h) / [mtr0mtr.cc](storage/innobase/mtr/mtr0mtr.cc) / [mtr0types.h](storage/innobase/include/mtr0types.h) | MTR 结构、memo 栈、redo 私有缓冲、提交与边界标记 | `struct mtr_t` / `Impl` [mtr0mtr.h L173-220](storage/innobase/include/mtr0mtr.h#L173-L220)；savepoint/latch 宏 [mtr0mtr.h L56-64](storage/innobase/include/mtr0mtr.h#L56-L64)、[L139-146](storage/innobase/include/mtr0mtr.h#L139-L146)；`mtr_t::commit` [mtr0mtr.cc L576-601](storage/innobase/mtr/mtr0mtr.cc#L576-L601)；`Command::prepare_write` [mtr0mtr.cc L673-713](storage/innobase/mtr/mtr0mtr.cc#L673-L713)；`Command::write` [mtr0mtr.cc L715-764](storage/innobase/mtr/mtr0mtr.cc#L715-L764)；`Command::execute` [mtr0mtr.cc L779-800](storage/innobase/mtr/mtr0mtr.cc#L779-L800)；`MLOG_SINGLE_REC_FLAG` [mtr0types.h L67](storage/innobase/include/mtr0types.h#L67)；`MLOG_MULTI_REC_END` [mtr0types.h L148](storage/innobase/include/mtr0types.h#L148) |
| [log0redo.cc](storage/innobase/log/log0redo.cc) / [log0recv.cc](storage/innobase/log/log0recv.cc) / [log0redo.h](storage/innobase/include/log0redo.h) | Redo 解析为 `Mtr_view`、恢复主循环 | `Redo_applier::Impl::parse_mtr` [log0redo.cc L81-119](storage/innobase/log/log0redo.cc#L81-L119)；`Mtr_view` [log0redo.h L172-200](storage/innobase/include/log0redo.h#L172-L200)；`process_mtr` [log0recv.cc L1930-1990](storage/innobase/log/log0recv.cc#L1930-L1990)；`parse_buffer` [log0recv.cc L1992-2026](storage/innobase/log/log0recv.cc#L1992-L2026)；`process_mtr_and_possibly_apply_records` [log0recv.cc L2043-2072](storage/innobase/log/log0recv.cc#L2043-L2072)；`recv_parse_and_apply_log_recs` [log0recv.cc L2081-2117](storage/innobase/log/log0recv.cc#L2081-L2117) |
| [dict0mem.h](storage/innobase/include/dict0mem.h) / [dict0dict.h](storage/innobase/include/dict0dict.h) / [dict0dict.ic](storage/innobase/include/dict0dict.ic) | 索引描述符 `dict_index_t` 与访问器 | `DICT_INDEX_MERGE_THRESHOLD_DEFAULT` [dict0mem.h L1064](storage/innobase/include/dict0mem.h#L1064)；`dict_index_t` [dict0mem.h L1069-1093](storage/innobase/include/dict0mem.h#L1069-L1093)、[L1245-1246](storage/innobase/include/dict0mem.h#L1245-L1246)；`is_clustered` [dict0mem.h L1316-1320](storage/innobase/include/dict0mem.h#L1316-L1320)；`dict_index_get_space/page/lock` [dict0dict.ic L646-688](storage/innobase/include/dict0dict.ic#L646-L688) |
| [dict0dd.cc](storage/innobase/dict/dict0dd.cc) / [ha_innodb.cc](storage/innobase/handler/ha_innodb.cc) | `MERGE_THRESHOLD` 解析 | `dd_parse_merge_threshold` [dict0dd.cc L3083-3105](storage/innobase/dict/dict0dd.cc#L3083-L3105)；`innobase_parse_merge_threshold` [ha_innodb.cc L13710-13737](storage/innobase/handler/ha_innodb.cc#L13710-L13737) |
| [row0ins.cc](storage/innobase/row/row0ins.cc) / [row0upd.cc](storage/innobase/row/row0upd.cc) / [row0upd.ic](storage/innobase/include/row0upd.ic) / [row0sel.cc](storage/innobase/row/row0sel.cc) / [row0row.cc](storage/innobase/row/row0row.cc) / [row0purge.cc](storage/innobase/row/row0purge.cc) | 行层调用链：插入、更新、删除标记、Purge、游标打开 | `row_ins_clust_index_entry` / `row_ins_sec_index_entry` [row0ins.cc L3110](storage/innobase/row/row0ins.cc#L3110)、[L3195](storage/innobase/row/row0ins.cc#L3195)；`row_ins_clust_index_entry_low` [L2398](storage/innobase/row/row0ins.cc#L2398)；`row_ins_sec_index_entry_low` [L2826](storage/innobase/row/row0ins.cc#L2826)；`row_upd_sec_index_entry` [row0upd.cc L2390](storage/innobase/row/row0upd.cc#L2390)；`row_upd_clust_rec` [row0upd.cc L2783](storage/innobase/row/row0upd.cc#L2783)；`row_upd_del_mark_clust_rec` [row0upd.cc L2937](storage/innobase/row/row0upd.cc#L2937)；`row_upd_changes_field_size_or_external` [row0upd.cc L354](storage/innobase/row/row0upd.cc#L354)；`row_upd_rec_in_place` [row0upd.cc L469](storage/innobase/row/row0upd.cc#L469)；`row_upd_rec_sys_fields` [row0upd.ic L136-164](storage/innobase/include/row0upd.ic#L136-L164)；`row_search_mvcc` [row0sel.cc L4437](storage/innobase/row/row0sel.cc#L4437)；`row_build_index_entry_low` [row0row.cc L58](storage/innobase/row/row0row.cc#L58)；`row0purge.cc` 物理删除 [L192](storage/innobase/row/row0purge.cc#L192)、[L206](storage/innobase/row/row0purge.cc#L206) |
| [sync0rw.h](storage/innobase/include/sync0rw.h) / [buf0buf.h](storage/innobase/include/buf0buf.h) | Latch 类型与页锁字段 | `enum rw_lock_type_t` [sync0rw.h L96-100](storage/innobase/include/sync0rw.h#L96-L100)；`buf_block_t::lock` [buf0buf.h L1759-1769](storage/innobase/include/buf0buf.h#L1759-L1769) |

---

## 参考

原文（CatKang《庖丁解InnoDB之B+Tree》）所列参考：

1. [Bayer R, McCreight E M. Organization and Maintenance of Large Ordered Indices[J]. Acta Informatica, 1972, 1: 173-189.](http://www.cs.cmu.edu/~christos/courses/826.S10/FOILS-pdf/020_b-trees.pdf)
2. [浅析数据库并发控制机制](https://catkang.github.io/2018/09/19/concurrency-control.html)
3. [庖丁解InnoDB之Undo LOG](https://catkang.github.io/2021/10/30/mysql-undo.html)
4. [B+树数据库加锁历史](https://catkang.github.io/2022/01/27/btree-lock.html)
5. [Mohan C. ARIES/KVL: A key-value locking method for concurrency control of multiaction transactions operating on B-tree indexes[M]. IBM Thomas J. Watson Research Division, 1989.](https://www.vldb.org/conf/1990/P392.PDF)
6. [B+树数据库故障恢复概述](https://catkang.github.io/2022/10/05/btree-crash-recovery.html)
7. [路在脚下, 从BTree 到Polar Index](https://zhuanlan.zhihu.com/p/374000358)
8. [MySQL Source Code](https://github.com/mysql/mysql-server/tree/8.0)
9. [POLARDB · B+树并发控制机制的前世今生](https://zhuanlan.zhihu.com/p/50112182)
10. [InnoDB btree latch 优化历程](https://zhuanlan.zhihu.com/p/151397269)
11. [Innodb 中的 Btree 实现 (一) · 引言 & insert 篇](https://zhuanlan.zhihu.com/p/594678689)
12. [Innodb 中的 Btree 实现 (二) · select 篇](https://zhuanlan.zhihu.com/p/611668432)
13. [innodb_diagrams](https://github.com/jeremycole/innodb_diagrams)
14. [Jeremy Cole Blog](https://blog.jcole.us/innodb/)

本文使用的本地源码基线：

- 仓库：`D:\MySQL\mysql-server-trunk\mysql-server-trunk`（`MYSQL_VERSION` = 26.10.0 Innovation，见 [MYSQL_VERSION](MYSQL_VERSION)）
- 主要目录：`storage/innobase/btr`、`storage/innobase/page`、`storage/innobase/rem`、`storage/innobase/fsp`、`storage/innobase/mtr`、`storage/innobase/log`、`storage/innobase/include`、`storage/innobase/row`、`storage/innobase/dict`
- 配套文档：[庖丁解 InnoDB 之 Buffer Pool（源码整理版）](/posts/mysql/innodb-buffer-pool/)、[庖丁解 InnoDB 之 REDO Log（源码整理版）](/posts/mysql/innodb-redo-log/)、[庖丁解 InnoDB 之 Undo Log（源码整理版）](/posts/mysql/innodb-undo-log/)、[庖丁解 InnoDB 之 Lock（源码整理版）](/posts/mysql/innodb-lock/)、[MySQL/InnoDB 面试问答（源码版）](/posts/mysql/mysql-interview-qa/)
