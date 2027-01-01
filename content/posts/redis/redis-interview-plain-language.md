---
title: "Redis 面试题通俗图解版"
date: 2026-12-31T21:40:49+08:00
lastmod: 2026-12-31T21:40:49+08:00
draft: false
categories: ["Redis"]
tags: ["Redis", "面试", "图解"]
order: 2
ShowToc: false
---
> 配套文档：[Redis 高频面试题与源码解析（完整版）](/posts/redis/redis-interview-complete/)
>
> 用法：先用这份文档建立直觉，记住每题的“人话版”和“图”；面试时再往源码版里补数据结构、函数名和边界条件。
>
> 图示说明：流程图使用 Mermaid 渲染（支持 Mermaid 的 Markdown 阅读器可直接显示）。配色含义：蓝=客户端/输入，橙=Redis 主流程，绿=结果/存储，红=风险/失败，黄=提示，紫=判定/中性。若阅读器不支持 Mermaid，可把代码块粘贴到 mermaid.live 查看。

---

## 先看一张总图

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  classDef root fill:#263238,stroke:#263238,stroke-width:2px,color:#FFFFFF;
  classDef topic fill:#ECEFF1,stroke:#607D8B,stroke-width:2px,color:#263238;
  R["Redis 面试地图"]:::root
  A["为什么快"]:::topic
  B["怎么存"]:::topic
  C["怎么扩展"]:::topic
  D["内存满了怎么办"]:::topic
  R --> A
  R --> B
  R --> C
  R --> D

  A --> A1["单线程事件循环"]:::r
  A --> A2["纯内存 + 好结构"]:::r
  A --> A3["无锁 + pipeline"]:::r

  B --> B1["RDB：拍快照"]:::s
  B --> B2["AOF：记流水"]:::s
  B --> B3["fork + COW"]:::r

  C --> C1["主从复制 PSYNC + backlog"]:::p
  C --> C2["Cluster 16384 槽"]:::p

  D --> D1["过期删除：懒 + 定期"]:::s
  D --> D2["内存淘汰：采样 + 淘汰池"]:::s
```

---

## 目录

- [第一部分：核心机制（第 1～10 题）](#第一部分核心机制第-110-题)
- [第二部分：持久化深入（第 11～14 题）](#第二部分持久化深入第-1114-题)
- [第三部分：内存淘汰深入（第 15～18 题）](#第三部分内存淘汰深入第-1518-题)
- [第四部分：快问快答（第 19 题）](#第四部分快问快答第-19-题)
- [第五部分：一页速记](#第五部分一页速记)

---

# 第一部分：核心机制（第 1～10 题）

## 1. 单线程为什么快？哪些操作会阻塞？

**人话版**

Redis 干活的主线程只有一个，像一家只有一个收银员的店。它快不是因为“人少”，而是因为：

- 货都在手边（纯内存）；
- 货架分类很清楚（高效数据结构）；
- 不需要抢仓库钥匙（无锁）；
- 客人可以一次把一桌菜全报完（pipeline）。

**打个比方**

普通点餐：每点一道菜，服务员跑一趟后厨。  
Pipeline：一桌客人把十道菜一次性报完，服务员只跑一趟。

但如果有客人点了一百道菜（大 key、长 Lua 脚本），后面的人就全得等。

**图示**

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  C1["客户端 1"]:::c
  C2["客户端 2"]:::c
  C3["客户端 3"]:::c
  E["epoll 等事件"]:::r
  S["单线程依次执行命令"]:::r
  R["写回复"]:::s
  T["时间事件 serverCron<br/>过期检查 / 统计 / 持久化检查"]:::n
  C1 --> E
  C2 --> E
  C3 --> E
  E --> S
  S --> R
  S -.-> T
```

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  B["一次 read 收到<br/>SET a 1 / GET a / INCR b"]:::c
  P["一次读事件里全部执行完"]:::r
  R["一次返回所有结果"]:::s
  B --> P --> R
```

**记住这几点**

- 快 = 内存 + 好结构 + 无锁 + 事件驱动 + pipeline。
- Redis 不是只有一个线程：RDB/AOF 会 `fork` 子进程，`fsync` 有 bio 线程，6.0 网络 I/O 有多线程。
- 会阻塞的操作：大 key 的 O(N) 命令、长 Lua 脚本、AOF `always` 的 fsync、`fork` 卡顿。

**容易踩的坑**

Lua 超时后 Redis 只是开始回 `BUSY`，不会抢占脚本；脚本没写数据时才能 `SCRIPT KILL`。

---

## 2. SDS 与 C 字符串有什么区别？int/embstr/raw 编码

**人话版**

C 字符串像一条没有页码的纸带，想知道多长，只能从头数到 `\0`。  
SDS 像给纸带加了一个标签，标签上写着“多长、还剩多少空位”。

**打个比方**

- C 字符串：一本书没有目录，每次找结尾都要一页页翻。
- SDS：文件夹上贴了页码和剩余页数，翻到哪都知道长度；还能存图片这种中间带 `\0` 的数据（二进制安全）。
- 空间不够时，SDS 会一次多给一些空位，避免每加一个字就重新装订一次。

**三种编码**

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  A["短数字 12345"]:::c --> B["INT<br/>标签上直接写数字"]:::r
  C["短字符串 hello"]:::c --> D["EMBSTR<br/>对象 + SDS 同一个盒子"]:::r
  E["长字符串"]:::c --> F["RAW<br/>对象和 SDS 分两个盒子"]:::s
```

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  subgraph SDS["sdshdr 结构"]
    direction LR
    L["len<br/>已用长度"]:::r
    F["free<br/>剩余空间"]:::s
    B["buf[] ... 结束符<br/>真正存的内容"]:::c
    L --- F --- B
  end
```

**记住这几点**

- SDS 解决：长度 O(1)、二进制安全、预分配、惰性释放、兼容 C 的 `\0` 结尾。
- int：短数字；embstr：短字符串（本仓库阈值 39 字节）；raw：长字符串。
- embstr 是只读的，执行 `APPEND` 会先转成 raw。

**容易踩的坑**

开了 `maxmemory` 后，Redis 不再复用 `0~9999` 的共享整数对象，因为每个 key 需要自己的 LRU 时间戳。

---

## 3. dict 渐进式 rehash 怎么保证正确？SCAN 为什么不会漏？

**人话版**

字典扩容时，不能把旧表里所有 key 一口气搬到新表，否则数据量大时会卡住。  
Redis 的做法是：**边营业边搬家**。

**打个比方**

旧仓库要搬到新仓库，但是不能停业：

- 每次有人来查货，顺手搬一格旧仓库的货到新仓库；
- 新到的货直接放进新仓库；
- 查货时两个仓库都看；
- 等旧仓库搬空，再把招牌换到新仓库。

**图示**

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  A["rehash 中：ht[0] 旧表（逐渐空）"]:::s
  B["ht[1] 新表（逐渐满）"]:::r
  A -->|一次搬一个桶| B
  N1["查找：两张表都看"]:::n -.-> A
  N1 -.-> B
  N2["新 key：只写 ht[1]"]:::n --> B
  A -->|旧表搬空| E["rehash 完：新表接管"]:::r
```

**SCAN 的游标**

普通遍历是从小到大数数。SCAN 是“高位先变”的怪顺序：

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  A["普通游标<br/>00 → 01 → 10 → 11"]:::p
  B["SCAN 游标<br/>00 → 10 → 01 → 11"]:::r
  N["高位先变：扩容/缩容时不迷路"]:::n
  B --> N
```

这样扩容/缩容时，元素只会在“同一个旧桶展开出来的新桶”里移动，已经看过的范围不会重复扫，一直存在的 key 不会漏。代价是同一个 key 可能被返回多次。

**记住这几点**

- 扩容：负载因子 ≥ 1 且允许扩容，扩到 2 倍；有子进程做持久化时通常不扩容，超过 5 倍才强制扩。
- 缩容：使用率低于 10% 时缩容。
- rehash 期间：查找查两张表，新 key 只写 `ht[1]`，`ht[0]` 只减不增。
- SCAN 保证“一直存在的 key 不漏”，但允许重复；`COUNT` 只是提示。

**容易踩的坑**

SCAN 不是快照，迭代期间新增/删除的 key 可能看不到，也可能重复看到。

---

## 4. zset 为什么用跳表？ZRANK 为什么是 O(logN)？

**人话版**

zset 有两本账：

- 字典：按“成员”查“分数”，O(1)；
- 跳表：按“分数”排顺序，方便范围查询和排名。

跳表像地铁的“快线 + 慢线”：快线跳过很多站，找得快；每段轨道还标了“跨了几站”，所以能直接算出排名。

**图示**

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  subgraph L3["L3"]
    direction LR
    H3["head"]:::n --> N3["30"]:::r
  end
  subgraph L2["L2"]
    direction LR
    H2["head"]:::n --> N2a["10"]:::s --> N2b["30"]:::r
  end
  subgraph L1["L1"]
    direction LR
    H1["head"]:::n --> N1a["5"]:::s --> N1b["10"]:::s --> N1c["20"]:::s --> N1d["30"]:::s
  end
  subgraph L0["L0"]
    direction LR
    H0["head"]:::n --> N0a["5"]:::s --> N0b["10"]:::s --> N0c["20"]:::s --> N0d["30"]:::s --> N0e["40"]:::s
  end
  N0e -.-> TIP["每段箭头都带 span（跨了几站）"]:::n
```

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  A["L2 跳过 5、10<br/>rank += 2"]:::r
  B["L1 走到 20<br/>rank += 0"]:::r
  C["结果：排名 2"]:::s
  A --> B --> C
```

**为什么不用红黑树**

- 跳表在底层就是一条有序链表，范围查询顺着走就行；红黑树要中序遍历或额外维护后继指针。
- 跳表每段有 `span`，算排名很自然；红黑树要每个节点维护子树大小，旋转时更麻烦。
- 跳表没有旋转、没有颜色平衡，实现简单，bug 少。
- 小 zset 直接用 ziplist 整块存，更省内存；超过 128 个元素或成员长度超过 64 才转跳表。

**记住这几点**

- zset = dict（查分数）+ skiplist（排序/范围/排名）。
- 层高随机：`p = 0.25`，最大 32 层；平均每个节点约 1.33 个前进指针。
- 同分按 member 字典序，保证 AOF/复制顺序确定。
- 最坏 O(N)，期望 O(logN)。

**容易踩的坑**

跳表不是“绝对 O(logN)”，最坏会退化到 O(N)；Redis 用随机层高让它在期望上是 O(logN)。

---

## 5. 过期键怎么删？LRU 为什么是近似？

**人话版**

过期键像食品保质期：

- **惰性删除**：吃之前看一眼日期，过期就扔；
- **定期删除**：保洁定期随机抽查，看到过期的就清掉；
- **从库**：不自己扔，等主库发 “扔掉” 的通知；
- **内存淘汰**：不是精确记录谁最久没用，而是随机抽几个看看，谁最久没用就扔谁。

**图示**

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  K["访问 key"]:::c --> Q{"过期了吗？"}:::n
  Q -->|是| D["主库：删除 + 给 AOF/从库发 DEL"]:::x
  Q -->|否| R["返回"]:::s
  T["定时任务"]:::r --> S["随机抽 20 个带 TTL 的 key"]:::r
  S --> P{"过期比例 > 25%？"}:::n
  P -->|是| S
  P -->|否| E["本轮结束"]:::s
```

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  A["内存 > maxmemory"]:::x
  B["随机抽 5 个 key"]:::r
  C["放进 16 格候选池"]:::r
  D["淘汰最久没用的"]:::x
  A --> B --> C --> D
```

**记住这几点**

- 惰性：`expireIfNeeded()` 在访问时检查。
- 定期：`activeExpireCycle()` 每轮抽 20 个，最多占 25% CPU。
- 从库：不主动删过期键，等主库 `DEL`。
- LRU：采样 `maxmemory-samples` 个（默认 5 个），用淘汰池（16 格）保留候选。
- 3.0 的 LRU 时钟 24 位、精度 1 秒，约 194 天回绕一次。

**容易踩的坑**

本仓库 3.0 的从库读路径可能把逻辑已过期的 key 返回给客户端；后续版本才隐藏。

---

## 6. RDB 与 AOF 的原理与取舍

**人话版**

- **RDB**：给整个仓库拍一张全景照片。恢复快、文件小，但只拍到拍照那一刻。
- **AOF**：记流水账，每笔写操作都记下来。记得全，但文件大、恢复慢。
- 后台拍照/抄账都用 `fork` 子进程，父进程继续营业；谁改了共享的纸页，谁就复制一份（写时复制，COW）。

**图示**

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  subgraph RDB["RDB 拍快照"]
    direction LR
    M["内存"]:::s -->|fork| C["子进程拍照"]:::r --> F["dump.rdb"]:::s
  end
  subgraph AOF["AOF 记流水"]
    direction LR
    W["每条写命令"]:::c --> B["aof_buf"]:::r --> D["write + fsync"]:::r --> A["appendonly.aof"]:::s
  end
  subgraph RESTART["重启加载"]
    direction LR
    Q{"AOF 开着？"}:::n -->|是| LA["先加载 AOF"]:::r
    Q -->|否| LR["加载 RDB"]:::s
  end
```

| 策略 | 行为 | 数据安全 | 性能 |
|---|---|---|---|
| `always` | 每笔写命令都 `fsync` | 最高 | 最慢 |
| `everysec` | 每秒后台 `fsync` | 通常最多丢约 1 秒 | 默认，均衡 |
| `no` | 交给操作系统 | 可能丢更多 | 最快 |

**记住这几点**

- RDB：`fork` 子进程写临时文件，`fsync` 后 `rename` 原子替换。
- AOF：`beforeSleep` 时把 `aof_buf` 写入文件；`everysec` 的 fsync 由 bio 线程做。
- AOF rewrite：子进程把当前内存重写成命令；父进程把期间的新命令放进差异缓冲，最后合并、替换。
- 恢复优先级：AOF > RDB。

**容易踩的坑**

`fork` 后父进程写数据会触发 COW，最坏内存接近 2 倍；`everysec` 在磁盘特别卡时丢数据窗口可能超过 1 秒。

---

## 7. PSYNC 部分重同步怎么判定？全量同步期间写命令去哪了？

**人话版**

主从断线重连像视频续播：

- 从库先报“我是谁（runid）+ 我看到第几秒（offset）”；
- 主库看“最近操作录像带（backlog）”还在不在；
- 在，就发 `+CONTINUE` 续播；
- 不在，就 `+FULLRESYNC` 从头传完整 RDB。

全量同步期间主库的新写命令不会丢：先攒在从库的输出缓冲区，RDB 传完再补发。

**图示**

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  S["从库：PSYNC runid offset"]:::c --> Q{"runid 对？<br/>offset 在 backlog 范围内？"}:::n
  Q -->|是| C["+CONTINUE<br/>补发 offset 之后的增量"]:::s
  Q -->|否| F["+FULLRESYNC<br/>发 RDB"]:::x
```

```mermaid
sequenceDiagram
  autonumber
  participant M as 主库
  participant C as 子进程
  participant S as 从库
  M->>C: fork 生成 RDB
  M->>M: 新写命令进入从库输出缓冲区
  C->>S: 发送 RDB
  M->>S: 补发缓冲区中的增量
  S-->>M: REPLCONF ACK offset
  Note over M,S: RDB 发完后再补增量，从库追上
```

**记住这几点**

- backlog 是环形缓冲区，默认 1MB；写满会覆盖旧数据。
- 主库每发一段复制流，`master_repl_offset` 就增加。
- `REPLCONF ACK <offset>`：从库告诉主库“我看到哪了”。
- `WAIT` 和 `INFO replication` 的延迟都依赖 ACK。

**容易踩的坑**

backlog 太小，从库断线稍久就只能全量同步，形成“复制风暴”。

---

## 8. Cluster 为什么是 16384 个槽？MOVED 和 ASK 的区别

**人话版**

集群把数据分成 16384 个柜子：

- key 用 `crc16` 算柜号；
- 每个节点用一张 2KB 的“柜位图”表示自己管哪些柜子；
- 这张图要放进每次心跳包，16384 个柜子刚好 2KB，不会太胖；如果 65536 个柜子就是 8KB，太胖了。

**MOVED vs ASK**

- **MOVED**：柜子永久搬到新节点了，以后都去新地址。
- **ASK**：柜子正在搬，这个 key 临时去新地址拿；客户端要先说 `ASKING`。

**图示**

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  K["key"]:::c -->|crc16 取低 14 位| SL["slot 0..16383"]:::r --> N["某个节点"]:::s
  A["{user1000}.following"]:::n --> H["只对 {} 里的内容算 hash"]:::n
  B["{user1000}.followers"]:::n --> H
  H --> SAME["同一个槽"]:::s
```

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  M["MOVED 127.0.0.1:7001 6381<br/>槽 6381 永久归 7001<br/>客户端更新路由表"]:::x
  A["ASK 127.0.0.1:7001 6381<br/>槽 6381 正在迁移<br/>这次先去 7001 问一下"]:::r
  A --> K["客户端先发 ASKING，再发命令"]:::n
```

**记住这几点**

- 16384 = 2^14，位图 `16384 / 8 = 2048` 字节。
- hash tag `{}` 可以把多个 key 固定到同一个槽。
- 一个命令多个 key 不在同一个槽，会报 `CROSSSLOT`。
- 集群是异步复制 + 多数派投票 failover，不是强一致。

**容易踩的坑**

MOVED 是永久重定向，客户端应更新本地槽缓存；ASK 是临时重定向，只对本次请求有效。

---

## 9. 事务为什么不支持回滚？WATCH 和 Lua 怎么实现？

**人话版**

Redis 事务像把几张操作单夹在一起，按顺序做：

- 排队时发现“没这张单/格式不对” → 整个事务不开始（`EXECABORT`）；
- 执行到一半发现“这单内容不对”（比如对字符串做 `LPUSH`） → 只跳过这一单，前面的不撤销，后面的继续。

**WATCH** 像提交前检查“这页有没有被人改过”，改过就全部不做。  
**Lua** 像把一整段操作交给柜台一次做完，但出错也不回滚。

**图示**

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  M["MULTI"]:::c --> Q["命令排队"]:::r --> E["EXEC"]:::r --> R["依次执行"]:::s
  Q -.->|入队错误| X["整个 EXECABORT"]:::x
  R -.->|执行错误| Y["当前命令报错<br/>后面继续，不回滚"]:::n
```

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  W["WATCH key"]:::c --> T["记录：我在看着它"]:::r
  O["其他客户端改了 key"]:::x --> D["给监视者打 DIRTY_CAS 标记"]:::r
  D --> E["EXEC 发现有标记"]:::n --> F["整个事务放弃，返回空"]:::x
```

**记住这几点**

- 没有回滚是因为：回滚要 undo log，代价高；而且很多错误是编程错误，回滚也修不好逻辑。
- 原子性来自单线程：`EXEC` 执行期间不会被别的客户端命令打断。
- `MULTI` 和 `EXEC` 之间不隔离：其他客户端可以改数据，所以需要 `WATCH`。
- Lua 原子，但不回滚；长脚本会阻塞整个 Redis。

**容易踩的坑**

本仓库 3.0 中，key“自然过期”这条路径没有调用 `signalModifiedKey()`，所以 `WATCH` 一个 key 后它自己过期，旧版本不一定让事务失败。

---

## 10. 用 Redis 做分布式锁：SETNX + EXPIRE 有什么问题？

**人话版**

分布式锁像厕所门上的“有人”牌：

- `SETNX` = 挂牌；
- `EXPIRE` = 给牌子设自动摘下时间。

问题是：这是两步。挂完牌还没设自动摘牌，机器断电了，牌子就永远挂着。

正确做法：`SET lock myid NX PX 30000` 一步完成“没人就占 + 自动过期”。

**解锁**

不能直接 `DEL`，否则可能把别人刚抢到的锁摘了。要先用 Lua 比较“牌子上是不是我的名字”，是才删。

**图示**

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  subgraph BAD["错误做法"]
    direction LR
    A["SETNX lock myid"]:::c --> B["成功"]:::s --> C["宕机"]:::x --> D["EXPIRE 没执行"]:::x --> E["锁永远不释放"]:::x
  end
  subgraph GOOD["正确做法"]
    direction LR
    F["SET lock myid NX PX 30000"]:::c --> G["一条命令完成<br/>判断没人 + 写入 + 设置过期"]:::s
  end
```

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  A["GET lock == myid？"]:::n -->|是| B["DEL lock"]:::s
  A -->|否| C["什么都不做<br/>不是我的锁"]:::x
  L["Lua 原子执行"]:::c -.-> A
```

**记住这几点**

- `SET NX PX` 是原子的，`SETNX + EXPIRE` 不是。
- 锁的 value 要唯一（如 UUID），防止误删别人的锁。
- TTL 解决死锁，但业务执行超过 TTL 会导致两个客户端同时进临界区。
- 更严格要用 watchdog 续期或 fencing token；Redlock 也有时钟/GC 停顿争议。

**容易踩的坑**

TTL 设得太短，业务还没执行完锁就自动放了；设得太长，宕机后别人要等很久。

---

# 第二部分：持久化深入（第 11～14 题）

## 11. RDB 文件为什么小、加载快？

**人话版**

RDB 不是把内存原样倒进文件，而是“压缩打包”：

- 长度用短编码，大多数长度 1 个字节就够；
- 整数用特殊编码，不存字符串本身；
- 长字符串能压缩就压缩（LZF）；
- 小集合整个 ziplist/intset 当一块二进制存，加载时整块恢复。

**图示**

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  subgraph RDB["RDB 文件"]
    direction LR
    H["REDIS0006"]:::r --> S["SELECTDB 0"]:::n --> E["[过期时间]"]:::n --> T["类型 + key + value"]:::s --> O["..."]:::n --> F["EOF"]:::r --> C["CRC64"]:::n
  end
```

| 内容 | 打包方式 |
|---|---|
| 长度 | 6 bit / 14 bit / 32 bit 变长 |
| 整数 | INT8 / INT16 / INT32 特殊编码 |
| 字符串 | 长度 > 20 且开启压缩 → 尝试 LZF |
| 集合 | ziplist / intset 整块当字符串存 |

**记住这几点**

- 保存时跳过已经过期的 key。
- 主库加载时跳过过期 key；从库加载时**不跳过**，等主库发 `DEL`。
- RDB 版本 ≥ 5 有 CRC64 校验；校验和为 0 表示保存时关了校验。
- 先写临时文件、`fsync`、再 `rename`，保证文件原子替换。

**容易踩的坑**

从库从主库收到 RDB 时，不能自己丢过期键，否则主库还没发 `DEL`，从库就和主库不一致了。

---

## 12. BGSAVE 失败或被 kill 后怎么处理？

**人话版**

BGSAVE 像后台拍照：

- 拍成功：把“已经保存的改动数”清零；
- 拍失败：不清零，`lastbgsave_status` 标记失败，下次继续拍；
- 被 kill：删掉临时文件；但如果是 `SHUTDOWN` 发的 `SIGUSR1`，不算失败。

主库如果拍照一直失败还继续接写，出事时磁盘上的照片太旧，会丢很多数据，所以干脆先拒绝写。

**图示**

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  B["BGSAVE 子进程结束"]:::r --> Q{"结果？"}:::n
  Q -->|成功| S["dirty -= 开始时的 dirty<br/>lastbgsave = OK"]:::s
  Q -->|失败| F["lastbgsave = ERR<br/>dirty 不清零"]:::x
  Q -->|被信号杀| K["删临时文件<br/>SIGUSR1 不算失败"]:::n
```

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  A["主库"]:::r --> Q{"开了 stop-writes-on-bgsave-error<br/>配置了 save 规则<br/>最近 BGSAVE 失败？"}:::n
  Q -->|三个都满足| R["拒绝写命令（MISCONF）"]:::x
  B["从库"]:::s --> N["不拒绝<br/>数据可以从主库重来"]:::n
```

**记住这几点**

- 失败后至少等 5 秒再重试，避免磁盘故障时疯狂 `fork`。
- `dirty` 表示“自上次成功保存以来的修改数”，失败当然不能扣。
- `SHUTDOWN` 会杀掉正在执行的 BGSAVE 子进程，再按配置做同步保存。
- `INFO persistence` 看 `rdb_last_bgsave_status`。

**容易踩的坑**

`stop-writes-on-bgsave-error no` 可以让主库继续写，但只有同时有 AOF 或可靠从库时才建议这么干。

---

## 13. AOF 加载怎么重放？截断或损坏怎么办？

**人话版**

加载 AOF 像找一个“假顾客”，把流水账上的命令逐条重新做一遍：

- 读到 `*3` 知道这条命令有 3 个参数；
- 读到 `$3` 知道参数长 3 个字节；
- 查命令表，执行命令；
- 假装这个顾客不需要回复，也不会被阻塞。

**文件坏了怎么办**

- 空文件：当空数据库启动；
- 文件最后一条没写完，但前面的命令都完整：丢掉最后半条，正常启动；
- 断在命令中间：报错退出；
- 格式乱掉：报错退出，提示用 `redis-check-aof --fix` 修。

**图示**

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  S["启动"]:::c --> O["打开 AOF"]:::r --> F["假客户端"]:::r --> P["逐条解析 *argc / $len / 参数"]:::n
  P --> C["查命令表"]:::r
  P --> E["执行命令"]:::r
  E --> T["每 1000 条处理一下其他事件"]:::n
```

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  E["文件尾"]:::n --> Q{"遇到什么？"}:::n
  Q -->|命令边界结束| A["正常加载"]:::s
  Q -->|命令中间断了| B["readerr → exit(1)"]:::x
  Q -->|格式不对| C["fmterr → exit(1)<br/>用 redis-check-aof --fix"]:::x
  Q -->|MULTI 没结束| D["readerr → exit(1)"]:::x
```

**记住这几点**

- 本版本没有 `aof-load-truncated`，损坏不会自动容错。
- 加载期间会暂时关闭 AOF，防止 `EXEC` 往正在读的文件里写 `MULTI`。
- 加载时设置 `server.loading=1`，禁止过期删除。
- 加载完更新 `aof_current_size` 和 `aof_rewrite_base_size`。

**容易踩的坑**

`CONFIG SET appendonly yes` 不是“立刻开始记流水”，而是先触发一次后台 rewrite，完成后才切到 `AOF_ON`。

---

## 14. AOF rewrite 差异缓冲为什么用 10MB block 链表？

**人话版**

rewrite 像重新抄一本干净的账本：

- 子进程：按当前库存抄一本新账本；
- 父进程：旧账本继续记，同时把新流水记到“便签”上；
- 抄完：把便签贴到新账本最后，再换掉旧账本。

便签不能是一张无限大的纸（大 `realloc` 可能整张重新复印），所以做成 **10MB 一张的便签，串成链表**。

**图示**

```mermaid
sequenceDiagram
  autonumber
  participant P as 父进程
  participant C as 子进程
  participant T as 新账本 temp
  C->>T: 按当前内存抄新账本
  P->>P: 旧 AOF 继续追加
  P->>P: 新命令写入差异便签 [10MB] → [10MB] → ...
  C-->>P: 抄完
  P->>T: 把差异便签追加到新账本
  P->>P: rename 替换旧 AOF
  Note over P,T: 旧 AOF fd 交给 bio 线程 close
```

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  T["新账本 temp"]:::s --> M["追加差异便签"]:::r --> R["rename 成 appendonly.aof"]:::s
  O["旧 AOF fd"]:::n --> B["bio 线程 close<br/>避免删大文件阻塞主线程"]:::n
```

**记住这几点**

- 差异缓冲是 `aofrwblock` 链表，每块 10MB。
- 旧 AOF 在 rewrite 期间继续写，宕机也不丢。
- 子进程完成后，父进程在主线程把差异写入临时文件，然后 `rename`。
- 失败则清理临时文件和差异缓冲；如果是 `WAIT_REWRITE`，安排重试。

**容易踩的坑**

rewrite buffer 不计入 `freeMemoryIfNeeded()` 的 `mem_used`，所以它涨到几 GB 也不会触发淘汰，但可能把进程 RSS 打爆。

---

# 第三部分：内存淘汰深入（第 15～18 题）

## 15. freeMemoryIfNeeded 的完整淘汰循环

**人话版**

内存超标了，Redis 先算“真正占地方的货”有多少：

- 扣掉从库输出缓冲区；
- 扣掉 AOF 缓冲和 rewrite 缓冲；
- 因为这些是复制/持久化的临时空间，不是数据集。

然后每个数据库挑一件最该扔的，删掉，继续挑，直到释放够为止。

**这个检查在读命令前也会做**，所以 `GET` 也可能触发淘汰；只是内存还不够时，只有写命令会返回 OOM，读命令继续执行。

**图示**

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  A["mem_used = 分配器统计<br/>- 从库输出缓冲区<br/>- aof_buf<br/>- aof_rewrite_buf_blocks"]:::n --> B{"mem_used > maxmemory？"}:::n
  B -->|否| OK["返回 OK"]:::s
  B -->|是| C{"策略是 noeviction？"}:::n
  C -->|是| ERR["返回失败<br/>写命令 OOM"]:::x
  C -->|否| D["每个 DB 挑一个最该淘汰的 key"]:::r
  D --> E["DEL 掉，统计释放量<br/>发 DEL 给 AOF/从库"]:::r
  E --> F{"释放够了？"}:::n
  F -->|否，继续| D
  F -->|是| OK2["返回 OK"]:::s
  F -->|一轮一个都没删掉| ERR2["返回失败"]:::x
```

**记住这几点**

- 没开 `maxmemory`（值为 0）就不检查。
- `noeviction` 直接返回失败，不淘汰。
- 淘汰也会向 AOF/从库传播 `DEL`。
- 一轮没删掉任何 key 就返回失败，防止死循环。
- 带 `DENYOOM` 的写命令失败时返回 OOM；`DEL` 这类释放内存的命令不在其中。

**容易踩的坑**

`freeMemoryIfNeeded()` 不会主动调用 `activeExpireCycle()`；过期删除和内存淘汰是两套机制。明明有很多过期 key 还可能先 OOM。

---

## 16. 近似 LRU、淘汰池与 LRU 时钟回绕

**人话版**

Redis 不给所有 key 排一条“谁最久没用”的大长队，因为每次访问都要移动队伍里的 key，太费劲。

它改成：

- 每个 key 记一个“上次访问时间”；
- 淘汰时随机抽 5 个，算“多久没来了”；
- 把候选人放进 16 个格子的“待淘汰名单”；
- 淘汰时从名单里挑最久没来的。

**图示**

```mermaid
flowchart LR
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  A["随机抽 5 个 key"]:::c
  B["算空闲时间"]:::r
  C["按空闲时间放进 16 格候选池"]:::r
  D["从最久没用的那格拿"]:::x
  A --> B --> C --> D
```

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  A["LRU 时钟：24 位、每秒 +1<br/>约 194 天转一圈"]:::n --> B{"lruclock >= o->lru？"}:::n
  B -->|是| C["(lruclock - o->lru) × 1000ms"]:::s
  B -->|否，发生回绕| D["(lruclock + MAX - o->lru) × 1000ms"]:::r
```

**记住这几点**

- `maxmemory-samples` 默认 5；调大更准，但更费 CPU。
- 淘汰池 16 格，跨多次采样保留候选，比只看 5 个准。
- 有 RDB/AOF 子进程时，`lookupKey()` 不更新 LRU，避免 COW。
- 字典里的 key 少于 5 个时，相当于全部采样，退化成精确 LRU。

**容易踩的坑**

淘汰池里的 key 可能已经被删了；取出来时 `dictFind()` 找不到就跳过（ghost）。

---

## 17. volatile-lru / volatile-ttl / volatile-random 的区别

**人话版**

- `allkeys-*`：在所有货里挑。
- `volatile-*`：只在“有保质期（TTL）”的货里挑。

三种 volatile 的区别：

- `volatile-lru`：有保质期的货里，挑最久没用的；
- `volatile-random`：有保质期的货里，闭眼抓一个；
- `volatile-ttl`：有保质期的货里，挑最快过期的。

如果没有带 TTL 的货，就一件也挑不出来，写命令会 OOM。

**图示**

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  P["maxmemory-policy"]:::p --> A["allkeys-*"]:::r
  P --> V["volatile-*"]:::s
  A --> A1["在所有 key 里挑"]:::r
  V --> V1["只在带 TTL 的 key 里挑"]:::s
  V1 --> L["volatile-lru<br/>采样 + 淘汰池，挑最久没用"]:::n
  V1 --> R["volatile-random<br/>随机挑一个"]:::n
  V1 --> T["volatile-ttl<br/>采样几个，挑最快过期"]:::n
```

**记住这几点**

- `volatile-*` 用的是 `db->expires` 字典。
- `volatile-lru` 采样后，还要回主字典取 `robj` 才能算空闲时间。
- `volatile-ttl` 直接比较过期时间戳，不用淘汰池。
- 没有可淘汰 key 时返回失败，写命令 OOM。

**容易踩的坑**

纯缓存场景更推荐 `allkeys-lru`；用 `volatile-lru` 又没给足够的 key 设 TTL，内存满时会突然写不进去。

---

## 18. 从库 maxmemory、过期键与内存口径

**人话版**

- 本仓库 3.0 的淘汰函数没有区分主从，**从库也会自己淘汰**；主库不知道，可能导致主从不一致。
- 过期键由主库主动删，再发 `DEL` 给从库；从库不主动删。
- `maxmemory` 比的是“记账本上的 used_memory”，不是房东看到的 RSS。碎片、COW、分配器预留都会让 RSS 比 used_memory 大。

**图示**

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  subgraph OLD["3.0 源码"]
    direction LR
    A["从库也跑 freeMemoryIfNeeded"]:::r --> B["从库自己删 key"]:::x --> C["主库不知道"]:::n --> D["主从可能不一致"]:::x
  end
  subgraph NEW["现代 Redis"]
    direction LR
    E["replica-ignore-maxmemory yes"]:::r --> F["从库不自己淘汰"]:::s --> G["等主库发 DEL"]:::s
  end
```

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  U["used_memory<br/>分配器统计的字节数<br/>maxmemory 比这个"]:::r
  R["used_memory_rss<br/>操作系统看到的实际占地"]:::s
  R --> F1["内存碎片"]:::n
  R --> F2["COW 共享页"]:::n
  R --> F3["分配器 arena / 线程缓存"]:::n
  R --> F4["共享库、栈等"]:::n
```

**记住这几点**

- 3.0 `freeMemoryIfNeeded()` 没有 `server.masterhost` 判断。
- 主动过期只在主库执行（`databasesCron` 里有 `masterhost == NULL` 判断）。
- 从库过期 key 要等主库的 `DEL`。
- `INFO memory` 里看 `used_memory_rss` 和 `mem_fragmentation_ratio`。

**容易踩的坑**

`used_memory < maxmemory` 不代表机器不会 OOM；RSS 可能因为碎片/COW 超过限制。

---

# 第四部分：快问快答（第 19 题）

## 19. `CONFIG SET appendonly yes` 和 `SHUTDOWN` 做了什么？

**人话版**

- `CONFIG SET appendonly yes`：不是立刻开始记流水，而是先拍一张全量快照（rewrite），拍完才开始记。
- `SHUTDOWN`：先杀掉正在后台拍照/抄账的子进程，把 AOF `fsync` 一下，再按配置同步拍一张 RDB，最后退出。

**图示**

```mermaid
stateDiagram-v2
  state "AOF_OFF 关闭" as OFF
  state "WAIT_REWRITE 等待重写" as WAIT
  state "AOF_ON 开启" as ON
  [*] --> OFF
  OFF --> WAIT: appendonly yes，打开 AOF 并触发 rewrite
  WAIT --> ON: rewrite 成功
  WAIT --> WAIT: rewrite 失败，安排重试
  ON --> [*]
  note right of WAIT: 期间新命令进入 rewrite 差异缓冲
```

```mermaid
flowchart TB
  classDef c fill:#E3F2FD,stroke:#1E88E5,stroke-width:2px,color:#0D47A1;
  classDef r fill:#FFF3E0,stroke:#FB8C00,stroke-width:2px,color:#E65100;
  classDef s fill:#E8F5E9,stroke:#43A047,stroke-width:2px,color:#1B5E20;
  classDef x fill:#FFEBEE,stroke:#E53935,stroke-width:2px,color:#B71C1C;
  classDef n fill:#FFFDE7,stroke:#FDD835,stroke-width:2px,color:#5D4037;
  classDef p fill:#F3E5F5,stroke:#8E24AA,stroke-width:2px,color:#4A148C;
  S["SHUTDOWN"]:::p --> A["杀掉 BGSAVE 子进程"]:::x --> B["杀掉 BGREWRITEAOF 子进程"]:::x --> C{"AOF 开启？"}:::n
  C -->|是| D["fsync AOF"]:::r
  C -->|否| E{"有 save 配置或 SHUTDOWN SAVE？"}:::n
  D --> E
  E -->|是| F["同步 rdbSave()"]:::s
  E -->|否| G["删除 pid 文件"]:::n
  F --> G
  G --> H["关闭监听端口 → 退出"]:::s
```

**记住这几点**

- `WAIT_REWRITE` 期间的新命令会进 rewrite 差异缓冲。
- `SHUTDOWN NOSAVE` 跳过 RDB 保存。
- 如果同步保存失败，Redis 会拒绝退出并继续运行。

---

# 第五部分：一页速记

## 速记表

| 题目 | 一句话记住 |
|---|---|
| 单线程为什么快 | 内存 + 好结构 + 无锁 + 事件循环 + pipeline |
| SDS | 带长度和剩余空间的字符串，二进制安全，预分配 |
| 字符串编码 | 短数字 int、短字符串 embstr、长字符串 raw |
| dict rehash | 边用边搬，两表都查，新 key 只进新表 |
| SCAN | 高位先变的游标，可能重复但不漏一直存在的 key |
| skiplist | 多层快线 + span 算排名；同分按 member 排序 |
| 过期删除 | 惰性 + 定期；从库等主库 `DEL` |
| RDB | 拍快照，恢复快，丢最近数据 |
| AOF | 记流水，更实时，恢复慢 |
| PSYNC | runid + offset + backlog；不够就全量 |
| Cluster | 16384 槽；MOVED 永久，ASK 临时 |
| 事务 | 入队错全不做，执行错不回滚 |
| WATCH | 乐观锁，改过就放弃 |
| Lua | 原子，不回滚，长脚本阻塞 |
| 分布式锁 | `SET NX PX` 一步；解锁 Lua 比较后删 |
| RDB 文件小 | 变长长度 + 整数编码 + LZF + 小集合整块存 |
| BGSAVE 失败 | dirty 不清零，主库可能拒写 |
| AOF 加载 | 假客户端重放；损坏用 redis-check-aof |
| AOF rewrite 缓冲 | 10MB block 链表，旧 AOF 继续写，最后合并 rename |
| freeMemoryIfNeeded | 扣掉复制/AOF 缓冲，逐库挑 key 删，读命令也会触发 |
| 近似 LRU | 采样 5 个 + 16 格淘汰池；24 位秒表约 194 天回绕 |
| volatile-* | 只在带 TTL 的 key 里挑；没 TTL 可挑就 OOM |
| 从库 maxmemory | 3.0 从库也会淘汰；现代版忽略 |
| used_memory vs RSS | 记账本 vs 实际占地；碎片/COW 会让 RSS 更大 |

## 十个最容易踩的坑

1. 单线程 ≠ 只有一个线程：还有 fork、bio、6.0 的 I/O 线程。
2. SCAN 不是快照，可能重复，`COUNT` 只是提示。
3. 从库不主动删过期 key；3.0 读路径还可能返回逻辑过期值。
4. `fork` 期间内存可能接近 2 倍；持久化时 rehash 和 LRU 更新会被限制。
5. AOF `everysec` 不是绝对只丢 1 秒，磁盘卡顿时可能更多。
6. AOF rewrite 的差异缓冲不计入 `maxmemory`，可能把 RSS 打爆。
7. 读命令也会触发淘汰；只有 `DENYOOM` 写命令会收到 OOM。
8. `volatile-*` 没有可淘汰 key 时不会 fallback 到 allkeys。
9. 3.0 从库也会执行 maxmemory 淘汰，可能主从不一致。
10. `used_memory < maxmemory` 不代表进程不会被 OOM kill。

## 版本变化速记

| 主题 | 3.0 RC 源码 | 现代 Redis |
|---|---|---|
| 字符串编码 | embstr 39 | embstr 44 |
| SDS header | `int len` / `free` | flags + 可变 header |
| list | ziplist | 3.2 quicklist；7.x listpack |
| hash / zset | ziplist | 7.0 listpack |
| 复制 | PSYNC | 4.0 PSYNC2 |
| AOF | 单文件 | 4.0 RDB preamble；7.0 多部分 |
| 淘汰 | 6 种，无 LFU | 4.0 LFU/lazyfree；5.0 replica-ignore-maxmemory |
| 从库过期读 | 可能返回过期值 | 后续版本对只读客户端隐藏 |
| Lua 复制 | 复制 EVAL 本身 | 后续 effects replication |

---

> 把这份“人话版”看懂后，再回到 [完整源码版](/posts/redis/redis-interview-complete/) 对照函数名和行号，面试时就能做到“先讲人话，再落到源码”。
