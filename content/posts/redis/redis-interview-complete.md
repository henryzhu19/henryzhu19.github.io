---
title: "Redis 高频面试题与源码解析（完整版）"
date: 2026-12-31T21:34:07+08:00
lastmod: 2026-12-31T21:34:07+08:00
draft: false
categories: ["Redis"]
tags: ["Redis", "面试", "源码"]
order: 1
ShowToc: false
---
> 源码仓库：`D:\Redis\redis-3.0-annotated`
>
> 版本说明：仓库名是 `redis-3.0-annotated`，但 [src/version.h](../src/version.h#L1) 标注为 `2.9.11`，属于 Redis 3.0 的 unstable/RC 源码线。本文所有行号以当前仓库为准；现代 Redis 的差异在第六部分统一列出。
>
> 合并说明：本文合并两轮题目。第一部分是核心机制（第 1～10 题），第二部分是持久化深入（第 11～14 题），第三部分是内存淘汰深入（第 15～18 题），第四部分是快问快答与源码附录（第 19～20 题），第五部分是易错点（第 21 题），第六部分是版本差异总表（第 22 题）。
>
> 源码摘录说明：为控制篇幅，长函数只保留主流程，省略处用 `/* ... */` 标记；完整代码请按行号查看对应文件。
>
> 通俗图解版：[Redis 面试题通俗图解版](/posts/redis/redis-interview-plain-language/)

---

## 目录

| 编号 | 题目 | 主题 |
|---|---|---|
| 1 | Redis 单线程为什么快？哪些操作会阻塞？ | 事件循环、命令执行、pipeline |
| 2 | SDS 与 C 字符串有什么区别？int/embstr/raw 编码 | 字符串、对象编码 |
| 3 | dict 渐进式 rehash 怎么保证正确？SCAN 为什么不会漏？ | 哈希表、扩容、SCAN |
| 4 | zset 为什么用跳表？ZRANK 为什么是 O(logN)？ | skiplist、rank、zset |
| 5 | 过期键怎么删？LRU 为什么是近似？ | 过期删除、淘汰概览 |
| 6 | RDB 与 AOF 的原理与取舍 | 持久化概览 |
| 7 | PSYNC 部分重同步怎么判定？全量同步期间写命令去哪了？ | 主从复制 |
| 8 | Cluster 为什么是 16384 个槽？MOVED 和 ASK 的区别 | 集群、重定向 |
| 9 | 事务为什么不支持回滚？WATCH 和 Lua 怎么实现？ | 事务、乐观锁、Lua |
| 10 | 用 Redis 做分布式锁：SETNX + EXPIRE 有什么问题？ | 分布式锁 |
| 11 | RDB 文件为什么小、加载快？ | RDB 文件格式 |
| 12 | BGSAVE 失败或被 kill 后怎么处理？ | BGSAVE、持久化错误 |
| 13 | AOF 加载怎么重放？截断或损坏怎么办？ | AOF 加载、损坏恢复 |
| 14 | AOF rewrite 差异缓冲为什么用 10MB block 链表？ | AOF rewrite |
| 15 | freeMemoryIfNeeded 的完整淘汰循环 | 内存淘汰主流程 |
| 16 | 近似 LRU、淘汰池与 LRU 时钟回绕 | 采样、淘汰池 |
| 17 | volatile-lru / volatile-ttl / volatile-random 的区别 | 淘汰策略 |
| 18 | 从库 maxmemory、过期键与内存口径 | 主从、过期、内存统计 |
| 19 | 快问快答：`CONFIG SET appendonly yes`、`SHUTDOWN` | 运行时持久化 |
| 20 | 源码附录 | RDB/AOF/淘汰核心函数 |
| 21 | 易错点清单 | 复习速查 |
| 22 | 版本差异总表 | 3.0 RC vs 现代 Redis |

---

# 第一部分：核心机制（10 题）

## 1. Redis 单线程为什么快？哪些操作会阻塞？

### 面试官提问

> Redis 是单线程的，为什么还能这么快？单线程下哪些操作会把 Redis 卡死？

### 一句话结论

快不等于“单线程”，单线程只是省掉了锁竞争和线程切换；真正的原因是**事件驱动 + 纯内存 + 高效数据结构 + 无锁 + pipeline 摊薄网络开销**。

### 源码分析

1. **事件循环是单线程 Reactor**

   [src/ae.c:66](../src/ae.c#L66) 创建事件循环，[src/ae.c:498](../src/ae.c#L498) 的 `aeProcessEvents()` 是主循环：先 `aeApiPoll()` 等文件事件，再处理时间事件。Linux 下最终调用 `epoll_wait()`（[src/ae_epoll.c:158](../src/ae_epoll.c#L158)）。

2. **命令执行路径非常短**

   ```text
   readQueryFromClient()          src/networking.c:1548
     → processInputBuffer()       src/networking.c:1485
       → processCommand()         src/redis.c:2535
         → call()                 src/redis.c:2417
           → c->cmd->proc(c)      src/redis.c:2441
   ```

   [src/networking.c:1492](../src/networking.c#L1492) 的 `while(sdslen(c->querybuf))` 会在一次读事件里把缓冲区中的多条命令全部执行完，这就是 **pipeline** 能大幅提升吞吐的原因：N 条命令只付一次网络往返和一次 `epoll_wait`。

3. **单线程的收益**

   - dict、skiplist、ziplist 都不是线程安全结构，单线程下完全不需要加锁。
   - 没有线程切换、没有锁竞争、没有 CPU cache 伪共享。
   - 命令天然原子：`call()` 执行期间不会被其他客户端命令打断，这也是 `SETNX`、事务、Lua 原子性的基础。

4. **但 Redis 并不是“只有一个线程”**

   - `BGSAVE` / `BGREWRITEAOF` 会 `fork()` 子进程（[src/rdb.c:1083](../src/rdb.c#L1083)、[src/aof.c:1520](../src/aof.c#L1520)）。
   - AOF 的 `fsync`、旧文件 `close` 由 bio 后台线程完成（[src/bio.c:248](../src/bio.c#L248)）。
   - Redis 6.0 之后网络读写/协议解析可以多线程，但**命令执行仍然是单线程**。

5. **哪些操作会阻塞**

   - O(N) 大 key 命令：`KEYS`、`HGETALL` 超大 hash、`LRANGE` 超长 list、`DEL` 超大 key。3.0 的 `DEL` 是同步释放内存，4.0 才有 `UNLINK`/lazyfree。
   - Lua 长脚本：`lua-time-limit` 默认 5 秒（[src/redis.h:339](../src/redis.h#L339)），超时后 Redis 只是开始回复 `BUSY`（[src/redis.c:1646](../src/redis.c#L1646)），**不会抢占脚本**；只有脚本没写过数据时才能 `SCRIPT KILL`。
   - AOF `appendfsync always`：每次写命令都在主线程 `fsync`（[src/aof.c:553](../src/aof.c#L553)）。
   - `fork()` 本身、COW 页复制、swap、THP 都可能造成毛刺。
   - 单核 CPU 是硬上限，所以要多核只能上 Cluster 分片。

### 关键源码

```c
/* src/ae.c:560-591（节选） */
numevents = aeApiPoll(eventLoop, tvp);
for (j = 0; j < numevents; j++) {
    aeFileEvent *fe = &eventLoop->events[eventLoop->fired[j].fd];

    int mask = eventLoop->fired[j].mask;
    int fd = eventLoop->fired[j].fd;
    int rfired = 0;

    if (fe->mask & mask & AE_READABLE) {
        rfired = 1;
        fe->rfileProc(eventLoop,fd,fe->clientData,mask);
    }
    if (fe->mask & mask & AE_WRITABLE) {
        if (!rfired || fe->wfileProc != fe->rfileProc)
            fe->wfileProc(eventLoop,fd,fe->clientData,mask);
    }

    processed++;
}

if (flags & AE_TIME_EVENTS)
    processed += processTimeEvents(eventLoop);
```

```c
/* src/networking.c:1485-1543（节选） */
void processInputBuffer(redisClient *c) {
    while(sdslen(c->querybuf)) {
        /* ... 解析协议 ... */
        if (c->argc == 0) {
            resetClient(c);
        } else {
            if (processCommand(c) == REDIS_OK)
                resetClient(c);
        }
    }
}
```

### 继续追问

- **“单线程怎么保证 SETNX 原子？”** 因为 `SETNX` 的判断和写在同一个命令函数里完成，事件循环不会在中间插入其他客户端命令；不是“单线程所以快”，而是“单线程所以不需要锁也能原子”。
- **“6.0 多线程改了哪里？”** 只把网络 read/write、协议解析并行化，命令执行、数据结构操作仍然单线程，避免把锁和并发复杂度引入核心路径。
- **“怎么定位慢命令？”** `call()` 里会记录耗时并写 slowlog（[src/redis.c:2468](../src/redis.c#L2468)），同时累加 `commandstats`；线上优先看 `SLOWLOG GET` 和 `INFO commandstats`。

---

## 2. SDS 与 C 字符串有什么区别？int/embstr/raw 编码

### 面试官提问

> SDS 和 C 字符串有什么区别？为什么 Redis 字符串还要分 int、embstr、raw 三种编码？

### 一句话结论

SDS 解决的是 C 字符串的四个问题：**长度 O(N)、二进制不安全、频繁扩容、无法惰性释放**；三种编码解决的是**不同长度字符串的内存和缓存局部性**问题。

### 源码分析

1. **SDS 结构**

   ```c
   /* src/sds.h:50-60 */
   struct sdshdr {
       int len;    // 已使用长度
       int free;   // 剩余空间
       char buf[]; // 柔性数组
   };
   ```

   `sds` 本质是 `char *`，指向 `buf`，header 在指针前面（[src/sds.c:95](../src/sds.c#L95)）。

2. **相比 C 字符串的优势**

   - `strlen` 从 O(N) 变 O(1)：`sdslen()` 直接读 `sh->len`（[src/sds.h:67](../src/sds.h#L67)）。
   - 二进制安全：不依赖 `\0` 判断结尾，可以存图片、protobuf、压缩数据。
   - 兼容 C：`buf` 末尾始终补 `\0`（[src/sds.c:92](../src/sds.c#L92)），可以传给 `printf` 等 C 函数。
   - 空间预分配：`sdsMakeRoomFor()` 在长度小于 1MB 时直接翻倍，否则每次多给 1MB（[src/sds.c:245](../src/sds.c#L245)、[src/sds.h:37](../src/sds.h#L37)），把连续 `APPEND` 的均摊复杂度降到 O(1)。
   - 惰性释放：`free` 记录空闲空间，缩短字符串时不立即 `realloc`，避免频繁系统调用。

3. **三种字符串编码**

   `tryObjectEncoding()`（[src/object.c:524](../src/object.c#L524)）按顺序尝试：

   - **int**：长度 ≤ 21 且能转成 `long`，直接把指针位置存整数（[src/object.c:554](../src/object.c#L554)）。如果 `maxmemory == 0` 且值在 `0~9999`，还会复用共享整数对象，省掉一次分配。
   - **embstr**：长度 ≤ 39（本仓库常量，[src/object.c:93](../src/object.c#L93)），把 `robj` 和 SDS 分配在同一块内存里（[src/object.c:579](../src/object.c#L579)），减少一次内存分配和 cache miss。
   - **raw**：超过阈值，正常 `robj + SDS` 两块内存。

   `embstr` 是只读的：一旦执行 `APPEND`、`SETRANGE`，会先转成 `raw` 再修改。

### 关键源码

```c
/* src/sds.c:225-263（节选） */
sds sdsMakeRoomFor(sds s, size_t addlen) {
    struct sdshdr *sh, *newsh;
    size_t free = sdsavail(s);
    size_t len, newlen;

    if (free >= addlen) return s;

    len = sdslen(s);
    sh = (void*) (s-(sizeof(struct sdshdr)));

    newlen = (len+addlen);
    if (newlen < SDS_MAX_PREALLOC)
        newlen *= 2;
    else
        newlen += SDS_MAX_PREALLOC;

    newsh = zrealloc(sh, sizeof(struct sdshdr)+newlen+1);
    if (newsh == NULL) return NULL;

    newsh->free = newlen - len;
    return newsh->buf;
}
```

```c
/* src/object.c:554-585（节选） */
if (len <= 21 && string2l(s,len,&value)) {
    if (server.maxmemory == 0 &&
        value >= 0 &&
        value < REDIS_SHARED_INTEGERS)
    {
        decrRefCount(o);
        incrRefCount(shared.integers[value]);
        return shared.integers[value];
    } else {
        if (o->encoding == REDIS_ENCODING_RAW) sdsfree(o->ptr);
        o->encoding = REDIS_ENCODING_INT;
        o->ptr = (void*) value;
        return o;
    }
}

if (len <= REDIS_ENCODING_EMBSTR_SIZE_LIMIT) {
    robj *emb;
    if (o->encoding == REDIS_ENCODING_EMBSTR) return o;
    emb = createEmbeddedStringObject(s,sdslen(s));
    decrRefCount(o);
    return emb;
}
```

### 继续追问

- **“为什么 embstr 阈值是 39？”** 本仓库是 39 字节，正好让 `robj`（16 字节）+ `sdshdr`（8 字节）+ 字符串 + `\0` 落在 64 字节 jemalloc size class 内；后续 Redis 调整成 44。
- **“为什么开了 maxmemory 就不共享整数？”** 共享对象无法给每个 key 单独维护 LRU 时间戳（[src/object.c:559](../src/object.c#L559)），会影响淘汰精度。
- **“SDS 一定比 C 字符串省内存吗？”** 不一定。短字符串多 8 字节 header；但结合 embstr/int 编码后整体仍然更省。Redis 5.0 之后又改成 flags + 可变 header 进一步压缩。

---

## 3. dict 渐进式 rehash 怎么保证正确？SCAN 为什么不会漏？

### 面试官提问

> dict 的渐进式 rehash 怎么保证正确？为什么扩容、缩容？SCAN 为什么不会漏 key？

### 一句话结论

渐进式 rehash 把一次 O(N) 的迁移拆成很多次 O(1)，**用两张表 + `rehashidx` 换取低延迟**；查找同时查两张表、新写入只进新表，保证迁移单调推进；SCAN 用**二进制位反转游标**保证扩容/缩容期间不丢 key，但允许重复。

### 源码分析

1. **结构**

   ```c
   /* src/dict.h:135-151（节选） */
   typedef struct dict {
       dictht ht[2];      // 两张表：0 旧表，1 新表
       int rehashidx;     // -1 表示没有 rehash
       int iterators;     // 安全迭代器数量
   } dict;
   ```

2. **扩容与缩容**

   扩容条件（[src/dict.c:1416](../src/dict.c#L1416)）：

   ```c
   if (d->ht[0].used >= d->ht[0].size &&
       (dict_can_resize ||
        d->ht[0].used/d->ht[0].size > dict_force_resize_ratio))
       dictExpand(d, d->ht[0].used*2);
   ```

   - 负载因子 ≥ 1 且允许 resize → 扩到 `used * 2`。
   - 有子进程做 RDB/AOF 时 `dict_can_resize = 0`，避免 rehash 触发大量 COW；但如果负载因子超过 5，仍然强制扩容（[src/dict.c:69](../src/dict.c#L69)）。
   - 缩容：使用率低于 10% 时缩到刚好容纳元素的大小（[src/redis.c:700](../src/redis.c#L700)、[src/dict.c:249](../src/dict.c#L249)）。

3. **渐进式迁移**

   `dictExpand()` 分配 2 的幂大小的 `ht[1]`，设置 `rehashidx = 0`（[src/dict.c:317](../src/dict.c#L317)）。`dictRehash()` 每次迁移一个桶（[src/dict.c:354](../src/dict.c#L354)）。

   触发时机有两类：

   - **访问时顺带迁移**：`dictFind`、`dictAddRaw`、`dictDelete` 等都会调用 `_dictRehashStep()`，每次迁一个桶（[src/dict.c:474](../src/dict.c#L474)）。
   - **空闲时主动迁移**：`serverCron → databasesCron` 每轮最多用 1ms 做 rehash（[src/redis.c:734](../src/redis.c#L734)、[src/redis.c:1257](../src/redis.c#L1257)），避免长期空闲导致两张表一直存在。

4. **正确性怎么保证**

   - **查找**：`dictFind()` 先查 `ht[0]`，如果还在 rehash 再查 `ht[1]`（[src/dict.c:832](../src/dict.c#L832)）。
   - **新增**：rehash 期间新 key 只写入 `ht[1]`（[src/dict.c:552](../src/dict.c#L552)），这样 `ht[0]` 只减不增，迁移一定能结束。
   - **删除**：两张表都查，删掉即可。
   - **结束**：`ht[0].used == 0` 时释放旧表，`ht[1]` 变成新 `ht[0]`（[src/dict.c:367](../src/dict.c#L367)）。

5. **SCAN 的游标**

   `dictScan()` 使用 **reverse binary iteration**（[src/dict.c:1162](../src/dict.c#L1162) 的注释非常详细）：

   ```c
   /* src/dict.c:1379-1384 */
   v |= ~m0;
   v = rev(v);
   v++;
   v = rev(v);
   ```

   它的保证是：**从迭代开始到结束一直存在的元素一定会被返回**；因为扩容/缩容时元素只会在“同一个旧桶展开出来的新桶”之间移动。代价是：

   - 可能返回重复元素；
   - `COUNT` 只是提示，不是精确条数；
   - ziplist/intset 编码的小集合会一次性全部返回（[src/db.c:726](../src/db.c#L726)），游标直接为 0。

### 关键源码

```c
/* src/dict.c:530-567（节选） */
dictEntry *dictAddRaw(dict *d, void *key) {
    int index;
    dictEntry *entry;
    dictht *ht;

    if (dictIsRehashing(d)) _dictRehashStep(d);

    if ((index = _dictKeyIndex(d, key)) == -1)
        return NULL;

    /* 如果字典正在 rehash，那么将新键添加到 1 号哈希表 */
    ht = dictIsRehashing(d) ? &d->ht[1] : &d->ht[0];
    entry = zmalloc(sizeof(*entry));
    entry->next = ht->table[index];
    ht->table[index] = entry;
    ht->used++;
    dictSetKey(d, entry, key);
    return entry;
}
```

```c
/* src/dict.c:817-856（节选） */
dictEntry *dictFind(dict *d, const void *key) {
    dictEntry *he;
    unsigned int h, idx, table;

    if (d->ht[0].size == 0) return NULL;
    if (dictIsRehashing(d)) _dictRehashStep(d);

    h = dictHashKey(d, key);
    for (table = 0; table <= 1; table++) {
        idx = h & d->ht[table].sizemask;
        he = d->ht[table].table[idx];
        while(he) {
            if (dictCompareKeys(d, key, he->key))
                return he;
            he = he->next;
        }
        if (!dictIsRehashing(d)) return NULL;
    }
    return NULL;
}
```

### 继续追问

- **“为什么扩容是 2 的幂？”** 用 `hash & (size-1)` 代替取模，并且 SCAN 的位反转算法依赖 2 的幂。
- **“rehash 期间内存一定是 2 倍吗？”** 不是严格 2 倍。桶数组会多一份，但 entry 是“搬家”不是复制；不过两张表同时存在，峰值会明显上升。
- **“为什么有子进程时不让 rehash？”** fork 后父进程每改一个页就触发一次 COW；rehash 会大面积改写 `ht[0]`，导致内存和延迟双爆，所以 `updateDictResizePolicy()` 会在有子进程时关闭 resize（[src/redis.c:757](../src/redis.c#L757)）。

---

## 4. zset 为什么用跳表？ZRANK 为什么是 O(logN)？

### 面试官提问

> zset 为什么用跳表？ZRANK 为什么是 O(logN)？为什么不用红黑树？

### 一句话结论

zset 是 **dict + skiplist** 的组合：dict 负责 O(1) 按成员取分值，skiplist 负责按分值有序、范围查询和排名；跳表相比红黑树**范围查询更自然、实现更简单、排名靠 span 就能算**。

### 源码分析

1. **zset 的双结构**

   ```c
   /* src/redis.h:759-770 */
   typedef struct zset {
       dict *dict;       // member -> score，O(1) 查分值
       zskiplist *zsl;   // 按 (score, member) 排序
   } zset;
   ```

   `ZSCORE` 走 dict；`ZRANGE`、`ZRANGEBYSCORE`、`ZRANK` 走 skiplist。

2. **插入：`zslInsert()`**

   [src/t_zset.c:198](../src/t_zset.c#L198) 从最高层往下找插入位置，记录每层的 `update[]` 和累计排名 `rank[]`。比较规则是：**先比 score，score 相同再按 member 字典序**，保证同分元素顺序确定，AOF 重放和主从复制不会出现顺序歧义。

   新节点层数由 `zslRandomLevel()` 随机决定（[src/t_zset.c:181](../src/t_zset.c#L181)），`ZSKIPLIST_P = 0.25`，最大 32 层（[src/redis.h:303](../src/redis.h#L303)）。平均每个节点约 1.33 个前进指针。

   插入后维护 `span`（[src/t_zset.c:282](../src/t_zset.c#L282)）：`span` 表示这一层指针跨过了多少个底层节点，正是 O(logN) 排名的基础。

3. **ZRANK：靠 span 累加**

   [src/t_zset.c:691](../src/t_zset.c#L691) 从高层往低层走，沿途把跨过的节点数累加，最后得到排名。**不需要遍历整个 zset**，平均 O(logN)。

4. **为什么不用红黑树**

   - 范围查询：跳表在 level 0 是一条有序链表，找到起点后顺着 `forward` 走即可；红黑树需要中序遍历或额外的后继指针。
   - 排名：跳表用 `span` 就能算；红黑树要实现 `ZRANK` 需要每个节点维护子树大小，旋转时更新更复杂。
   - 实现复杂度：跳表没有旋转、没有颜色平衡，插入/删除逻辑短得多，bug 面小。
   - 内存：跳表平均 1.33 个前进指针 + `span`；红黑树通常还有 `parent`、`color`，范围查询还要额外维护。
   - 并发：跳表的无锁变体更容易实现。Redis 是单线程，这不是主因，但也是工程上的加分项。

5. **小 zset 为什么用 ziplist**

   元素数 ≤ 128 且 member 长度 ≤ 64 时用 ziplist（[src/redis.h:318](../src/redis.h#L318)、[src/t_zset.c:1812](../src/t_zset.c#L1812)）。小集合用连续内存，cache 友好、省掉 dict 和 skiplist 的指针开销；虽然 `ZSCORE` 退化成 O(N)，但 N 很小。超过阈值才转 skiplist。

### 关键源码

```c
/* src/t_zset.c:282-286 */
x->level[i].span = update[i]->level[i].span - (rank[0] - rank[i]);
update[i]->level[i].span = (rank[0] - rank[i]) + 1;
```

```c
/* src/t_zset.c:691-725（节选） */
unsigned long zslGetRank(zskiplist *zsl, double score, robj *o) {
    zskiplistNode *x;
    unsigned long rank = 0;
    int i;

    x = zsl->header;
    for (i = zsl->level-1; i >= 0; i--) {
        while (x->level[i].forward &&
               (x->level[i].forward->score < score ||
                (x->level[i].forward->score == score &&
                 compareStringObjects(x->level[i].forward->obj,o) <= 0))) {
            rank += x->level[i].span;
            x = x->level[i].forward;
        }

        if (x->obj && equalStringObjects(x->obj,o)) {
            return rank;
        }
    }
    return 0;
}
```

### 继续追问

- **“跳表最坏复杂度？”** 最坏 O(N)，但层高随机且独立，期望 O(logN)；Redis 用 `ZSKIPLIST_MAXLEVEL=32` 保证极端情况下层数也够用。
- **“为什么同分要按 member 排序？”** 让顺序确定，保证 AOF 重放、主从复制、分页结果稳定。
- **“zset 为什么同时保留 dict 和 skiplist，不浪费内存吗？”** 是时间换空间：dict 让 `ZSCORE` O(1)，skiplist 让范围和排名 O(logN)。小集合用 ziplist 规避这个开销。

---

## 5. 过期键怎么删？LRU 为什么是近似？

### 面试官提问

> 过期键是怎么删的？为什么从库可能读到过期数据？Redis 的 LRU 为什么是“近似”的？

### 一句话结论

过期键用 **惰性删除 + 定期删除**；从库不主动删过期键，等主库发 `DEL`；内存淘汰用 **采样 + 淘汰池** 近似 LRU，而不是维护全局链表。

> 本题是概览，`freeMemoryIfNeeded`、淘汰池、volatile 策略、从库 maxmemory 的完整源码在第三部分第 15～18 题展开。

### 源码分析

1. **惰性删除：访问时检查**

   [src/db.c:1176](../src/db.c#L1176) 的 `expireIfNeeded()`：

   - 没有过期时间 → 返回 0。
   - 正在加载 RDB/AOF → 不处理（[src/db.c:1187](../src/db.c#L1187)）。
   - Lua 脚本中 → 使用脚本开始时间，保证脚本执行期间时间“冻结”（[src/db.c:1194](../src/db.c#L1194)）。
   - **主库**：删除 key，向 AOF 和从库传播一条 `DEL`（[src/db.c:1220](../src/db.c#L1220)、[src/db.c:1149](../src/db.c#L1149)）。
   - **从库**：只返回 `now > when`，**不删除**（[src/db.c:1208](../src/db.c#L1208)）。

   本仓库的 `lookupKeyRead()` 调用 `expireIfNeeded()` 但忽略返回值，然后继续 `lookupKey()`（[src/db.c:85](../src/db.c#L85)）。所以从库上逻辑已过期的 key 仍在 dict 里，读请求可能把它返回给客户端；要等主库的 `DEL` 到达才真正消失。后续 Redis 版本对只读客户端隐藏了逻辑过期键。

2. **定期删除：主动采样**

   [src/redis.c:857](../src/redis.c#L857) 的 `activeExpireCycle()`：

   - 慢周期：`serverCron → databasesCron` 调用（[src/redis.c:1229](../src/redis.c#L1229)）。
   - 快周期：`beforeSleep` 调用（[src/redis.c:1575](../src/redis.c#L1575)），只有上一轮因超时退出才执行。
   - 每轮随机取 20 个带过期时间的 key（[src/redis.h:129](../src/redis.h#L129)）。
   - 如果这一轮过期比例超过 25%，继续采样（[src/redis.c:1030](../src/redis.c#L1030)）。
   - 每轮最多占 25% CPU 时间（[src/redis.c:907](../src/redis.c#L907)、[src/redis.h:131](../src/redis.h#L131)），快周期最多 1ms。

3. **内存淘汰：近似 LRU**

   `processCommand()` 每次执行命令前检查 `maxmemory`（[src/redis.c:2644](../src/redis.c#L2644)），不够就调用 `freeMemoryIfNeeded()`（[src/redis.c:3561](../src/redis.c#L3561)）。

   3.0 支持 6 种策略（[src/redis.h:330](../src/redis.h#L330)）：

   | 策略 | 淘汰范围 | 选择方式 |
   |---|---|---|
   | `noeviction` | 不淘汰 | 写命令返回 OOM |
   | `allkeys-lru` | 所有 key | 近似 LRU |
   | `allkeys-random` | 所有 key | 随机 |
   | `volatile-lru` | 有 TTL 的 key | 近似 LRU |
   | `volatile-random` | 有 TTL 的 key | 随机 |
   | `volatile-ttl` | 有 TTL 的 key | TTL 最小 |

   - 每个对象用 24 bit 记录 LRU 时钟，精度 1 秒（[src/redis.h:398](../src/redis.h#L398)）。
   - 每次访问 `lookupKey()` 更新 `val->lru`，但有子进程时不更新，避免 COW（[src/db.c:65](../src/db.c#L65)）。
   - 淘汰时随机采样 `maxmemory_samples` 个 key（默认 5，[src/redis.h:117](../src/redis.h#L117)），放进大小为 16 的淘汰池（[src/redis.h:444](../src/redis.h#L444)），从池里挑最久未使用的淘汰。
   - 计算已用内存时会排除从库输出缓冲和 AOF 缓冲（[src/redis.c:3565](../src/redis.c#L3565)）。

### 关键源码

```c
/* src/db.c:1196-1208 */
/* If we are running in the context of a slave, return ASAP:
 * the slave key expiration is controlled by the master that will
 * send us synthesized DEL operations for expired keys. */
if (server.masterhost != NULL) return now > when;
```

```c
/* src/redis.c:1026-1030 */
/* We don't repeat the cycle if there are less than 25% of keys
 * found expired in the current DB. */
} while (expired > ACTIVE_EXPIRE_CYCLE_LOOKUPS_PER_LOOP/4);
```

### 继续追问

- **“过期键会写进 AOF 吗？”** 主库删除过期键时会传播一条显式 `DEL`；AOF 里看到的是 `DEL`，不是“过期事件”。这也是主从/AOF 一致性的关键。
- **“volatile-lru 没有可淘汰的 key 怎么办？”** `freeMemoryIfNeeded()` 返回错误，带 `DENYOOM` 标志的写命令返回 OOM（[src/redis.c:2650](../src/redis.c#L2650)）。
- **“从库过期数据一定读得到吗？”** 不保证“一定”，但本版本从库不主动删、读路径又忽略过期判断，所以存在读到逻辑过期值的窗口；对强一致读要用主库或业务层兜底。

---

## 6. RDB 与 AOF 的原理与取舍

### 面试官提问

> RDB 和 AOF 的原理与取舍是什么？fork 为什么会内存翻倍？AOF rewrite 期间的新写入为什么不会丢？

### 一句话结论

RDB 是**某一时刻的二进制快照**，恢复快、文件小，但会丢最近数据；AOF 是**命令日志**，更实时，但文件大、恢复慢。两者都靠 `fork()` 做后台持久化，代价是 COW 内存和 fork 延迟。

> 本题是概览，RDB 文件格式、BGSAVE 失败处理、AOF 加载、rewrite 差异缓冲的完整源码在第二部分第 11～14 题展开。

### 源码分析

1. **RDB**

   `rdbSaveBackground()`（[src/rdb.c:1067](../src/rdb.c#L1067)）`fork()` 子进程，子进程写临时文件，写完 `rename()` 成正式文件（[src/rdb.c:938](../src/rdb.c#L938)、[src/rdb.c:1034](../src/rdb.c#L1034)），保证原子替换。

   `serverCron` 根据 `save <seconds> <changes>` 条件触发 `rdbSaveBackground()`（[src/redis.c:1467](../src/redis.c#L1467)）。

   **fork 与 COW**：fork 后父子进程共享物理页，父进程继续处理写命令；一旦修改某个页，内核复制该页。最坏情况下父进程把所有页都改了，内存接近 2 倍。

2. **AOF**

   `feedAppendOnlyFile()`（[src/aof.c:681](../src/aof.c#L681)）把写命令追加到 `server.aof_buf`。它会把命令改写成**确定性形式**：

   - `EXPIRE/PEXPIRE/EXPIREAT` → `PEXPIREAT`（[src/aof.c:701](../src/aof.c#L701)）；
   - `SETEX/PSETEX` → `SET` + `PEXPIREAT`（[src/aof.c:709](../src/aof.c#L709)）。

   AOF 写入发生在 `beforeSleep()`（[src/redis.c:1604](../src/redis.c#L1604)），`fsync` 策略（[src/redis.h:307](../src/redis.h#L307)）：

   | 策略 | 行为 | 数据安全 | 性能 |
   |---|---|---|---|
   | `always` | 每次 write 后在主线程 fsync（[src/aof.c:553](../src/aof.c#L553)） | 最高 | 最差 |
   | `everysec` | write 在主线程，fsync 交给 bio 后台线程（[src/aof.c:562](../src/aof.c#L562)、[src/bio.c:251](../src/bio.c#L251)） | 通常最多丢约 1 秒 | 好 |
   | `no` | 交给操作系统 | 可能丢更多 | 最好 |

3. **AOF rewrite**

   rewrite 不是读旧 AOF，而是**fork 子进程，把当前内存数据集重新写成命令**（[src/aof.c:1510](../src/aof.c#L1510)）。重写期间父进程继续写旧 AOF，同时把新命令追加到 rewrite 差异缓冲区（[src/aof.c:742](../src/aof.c#L742)）；子进程写完后，父进程把差异缓冲区追加到临时文件（[src/aof.c:1667](../src/aof.c#L1667)），最后 `rename()` 替换旧 AOF（[src/aof.c:1744](../src/aof.c#L1744)）。

4. **恢复优先级**

   `loadDataFromDisk()` 里：AOF 开启就优先加载 AOF，否则加载 RDB（[src/redis.c:3887](../src/redis.c#L3887)）。因为 AOF 通常比 RDB 更新。

### 关键源码

```c
/* src/rdb.c:1083-1095（节选） */
if ((childpid = fork()) == 0) {
    int retval;

    /* Child */
    closeListeningSockets(0);
    redisSetProcTitle("redis-rdb-bgsave");
    retval = rdbSave(filename);
    exitFromChild((retval == REDIS_OK) ? 0 : 1);
}
```

```c
/* src/aof.c:553-568（节选） */
if (server.aof_fsync == AOF_FSYNC_ALWAYS) {
    aof_fsync(server.aof_fd);
    server.aof_last_fsync = server.unixtime;
} else if ((server.aof_fsync == AOF_FSYNC_EVERYSEC &&
            server.unixtime > server.aof_last_fsync)) {
    if (!sync_in_progress) aof_background_fsync(server.aof_fd);
    server.aof_last_fsync = server.unixtime;
}
```

### 继续追问

- **“RDB 和 AOF 能同时开吗？”** 能。RDB 用于快照备份/快速恢复，AOF 用于更小丢失窗口；生产上常见“RDB + AOF everysec”。
- **“fork 卡顿怎么排查？”** 看 `latest_fork_usec`、`rdb_last_bgsave_status`、`aof_last_bgrewrite_status`、`aof_delayed_fsync`；大内存实例要控制单实例内存、避开 THP、必要时做分片。
- **“AOF rewrite 期间如果宕机，会丢吗？”** 旧 AOF 一直在写，临时文件还没 rename，重启仍然加载旧 AOF，所以已确认的写入不会因为 rewrite 本身丢失；但 `everysec` 仍然有 fsync 窗口。

---

## 7. PSYNC 部分重同步怎么判定？全量同步期间写命令去哪了？

### 面试官提问

> PSYNC 部分重同步怎么判定？全量同步期间主库的写命令去哪了？

### 一句话结论

部分重同步靠 **runid + replication offset + backlog 环形缓冲区**；全量同步期间主库把新写命令缓存到从库输出缓冲区，RDB 传完后再补发增量。

### 源码分析

1. **backlog 环形缓冲区**

   第一个从库接入时创建（[src/replication.c:49](../src/replication.c#L49)），大小默认 1MB。`feedReplicationBacklog()` 每写一段数据就推进全局 offset（[src/replication.c:127](../src/replication.c#L127)）：

   ```c
   server.master_repl_offset += len;
   ...
   server.repl_backlog_off = server.master_repl_offset -
                             server.repl_backlog_histlen + 1;
   ```

   `backlog_off` 是缓冲区里**最老字节**的偏移。如果从库要的 offset 小于它，说明数据已经被覆盖，只能全量同步。

2. **PSYNC 判定**

   `masterTryPartialResynchronization()`（[src/replication.c:410](../src/replication.c#L410)）要求 runid 匹配，且 `psync_offset` 落在 `[backlog_off, backlog_off + histlen]` 范围内：

   ```c
   if (strcasecmp(master_runid, server.runid)) goto need_full_resync;

   if (!server.repl_backlog ||
       psync_offset < server.repl_backlog_off ||
       psync_offset > (server.repl_backlog_off + server.repl_backlog_histlen))
       goto need_full_resync;
   ```

   两个条件都满足才回 `+CONTINUE`，然后把 backlog 中从 `psync_offset` 开始的数据发给从库（[src/replication.c:478](../src/replication.c#L478)）。否则回 `+FULLRESYNC <runid> <offset>`（[src/replication.c:505](../src/replication.c#L505)）。

3. **全量同步期间的写命令**

   `syncCommand()`（[src/replication.c:515](../src/replication.c#L515)）：

   - 如果已经有 BGSAVE 在跑，并且有从库在等这个 RDB，直接复用（[src/replication.c:604](../src/replication.c#L604)）。
   - 否则启动新的 BGSAVE，从库进入 `REDIS_REPL_WAIT_BGSAVE_END` 状态（[src/replication.c:625](../src/replication.c#L625)）。
   - 这期间主库的写命令通过 `replicationFeedSlaves()` 发给所有从库；还在等 RDB 的从库，命令会先堆在它的输出缓冲区里（[src/replication.c:287](../src/replication.c#L287)）。
   - RDB 发送完成后，再把缓冲区里的增量命令补发，从库先加载 RDB，再重放增量，追上主库。

4. **ACK 与延迟**

   从库周期性发送 `REPLCONF ACK <offset>`，主库更新 `c->repl_ack_off` 和 `c->repl_ack_time`（[src/replication.c:700](../src/replication.c#L700)）。`INFO replication` 里的从库 offset、`WAIT` 命令都依赖它。

### 关键源码

```c
/* src/replication.c:127-175（节选） */
void feedReplicationBacklog(void *ptr, size_t len) {
    unsigned char *p = ptr;

    server.master_repl_offset += len;

    while(len) {
        size_t thislen = server.repl_backlog_size - server.repl_backlog_idx;
        if (thislen > len) thislen = len;
        memcpy(server.repl_backlog+server.repl_backlog_idx,p,thislen);
        server.repl_backlog_idx += thislen;
        if (server.repl_backlog_idx == server.repl_backlog_size)
            server.repl_backlog_idx = 0;
        len -= thislen;
        p += thislen;
        server.repl_backlog_histlen += thislen;
    }

    if (server.repl_backlog_histlen > server.repl_backlog_size)
        server.repl_backlog_histlen = server.repl_backlog_size;

    server.repl_backlog_off = server.master_repl_offset -
                              server.repl_backlog_histlen + 1;
}
```

### 继续追问

- **“backlog 太小会怎样？”** 从库断线稍久，offset 就落到 `backlog_off` 之前，只能全量同步，形成复制风暴。
- **“主从延迟怎么监控？”** 对比主库 `master_repl_offset` 和从库 `slave_repl_offset`；`INFO replication` 的 `lag` 字段本质来自 ACK 时间差；3.0 有 `WAIT` 可以做同步复制兜底。
- **“为什么从库不主动删过期键？”** 保证以主库为唯一事实来源；从库自己删会和主库的 `DEL` 传播产生分歧。本版本从库甚至可能把逻辑过期值读给客户端，见第 5 题。

---

## 8. Cluster 为什么是 16384 个槽？MOVED 和 ASK 的区别

### 面试官提问

> Cluster 为什么是 16384 个槽？MOVED 和 ASK 有什么区别？

### 一句话结论

16384 是 **2KB 槽位图** 和 **集群规模/心跳开销** 的折中；MOVED 表示槽的归属已经永久改变，ASK 表示槽正在迁移、只对本次请求做临时重定向。

### 源码分析

1. **槽计算**

   [src/cluster.c:678](../src/cluster.c#L678)：

   ```c
   return crc16(key,keylen) & 0x3FFF;   /* 16384 = 2^14 */
   ```

   如果 key 里有 `{...}`，只对 `{}` 之间的内容做 hash（hash tag），这样 `{user1000}.following` 和 `{user1000}.followers` 会落在同一个槽。

2. **为什么是 16384**

   [src/cluster.h:9](../src/cluster.h#L9) 定义 `REDIS_CLUSTER_SLOTS 16384`。每个节点用位图表示自己负责的槽（[src/cluster.h:459](../src/cluster.h#L459)），`16384 / 8 = 2048` 字节。这个位图会被放进每个 PING/PONG 消息头（[src/cluster.c:2691](../src/cluster.c#L2691)）。16384 个槽的位图是 2KB，能塞进一个较小的心跳包；如果是 65536 个槽，位图就是 8KB，心跳和 gossip 开销会明显变大。同时 16384 个槽足够支撑约 1000 个主节点，且 2 的幂方便位运算。

3. **Gossip 与故障转移**

   `clusterSendPing()`（[src/cluster.c:2746](../src/cluster.c#L2746)）每次随机带几个节点的 gossip 信息；节点通过 PING/PONG 传播槽位、epoch、PFAIL/FAIL 状态。主节点故障时，从节点基于 epoch 和主节点投票发起 failover（`clusterCron()`，[src/cluster.c:3594](../src/cluster.c#L3594)）。这是**异步复制 + 多数派投票**，不是 Raft，故障切换时可能丢少量写入。

4. **MOVED vs ASK**

   `processCommand()` 在集群模式下调用 `getNodeByQuery()`（[src/redis.c:2604](../src/redis.c#L2604)），不归本节点就回重定向：

   - **MOVED**：槽的归属已经确定转移到另一个节点，客户端应该更新本地槽缓存（[src/cluster.c:5755](../src/cluster.c#L5755)）。
   - **ASK**：槽正在迁移，源节点还有一部分 key、目标节点已经有一部分 key；源节点找不到某个 key 时，让客户端临时去目标节点问一次（[src/cluster.c:5722](../src/cluster.c#L5722)）。客户端要先发 `ASKING`，目标节点才允许处理（[src/cluster.c:5729](../src/cluster.c#L5729)）。
   - **CROSSSLOT**：一个命令的多个 key 不在同一个槽（[src/redis.c:2608](../src/redis.c#L2608)），用 hash tag 解决。

### 关键源码

```c
/* src/cluster.c:678-696（节选） */
unsigned int keyHashSlot(char *key, int keylen) {
    int s, e;

    for (s = 0; s < keylen; s++)
        if (key[s] == '{') break;

    if (s == keylen) return crc16(key,keylen) & 0x3FFF;

    for (e = s+1; e < keylen; e++)
        if (key[e] == '}') break;

    if (e == keylen || e == s+1) return crc16(key,keylen) & 0x3FFF;

    return crc16(key+s+1,e-s-1) & 0x3FFF;
}
```

```c
/* src/redis.c:2621-2628 */
} else if (n != server.cluster->myself) {
    flagTransaction(c);
    addReplySds(c,sdscatprintf(sdsempty(),
        "-%s %d %s:%d\r\n",
        (error_code == REDIS_CLUSTER_REDIR_ASK) ? "ASK" : "MOVED",
        hashslot,n->ip,n->port));

    return REDIS_OK;
}
```

### 继续追问

- **“为什么不用一致性哈希？”** 固定槽位 + 显式归属 + epoch 让迁移、故障转移、客户端缓存都更简单、更可控；一致性哈希在节点增减时虽然迁移少，但范围查询、多 key 事务、槽归属变更都更难处理。
- **“集群最少几个节点？”** 至少 3 主，且建议每主一从；故障转移需要多数主节点投票。
- **“集群强一致吗？”** 不。主从异步复制，failover 可能丢最后一段写入；需要强一致要用外部共识系统或业务补偿。

---

## 9. 事务为什么不支持回滚？WATCH 和 Lua 怎么实现？

### 面试官提问

> Redis 事务为什么不支持回滚？WATCH 怎么实现？和 Lua 有什么区别？

### 一句话结论

Redis 事务是**命令队列 + 顺序执行**，不是关系型数据库的 ACID 事务；运行时错误不回滚，因为 Redis 认为那是编程错误，回滚需要 undo log，代价高且无法修复逻辑错误。WATCH 是**乐观锁 CAS**；Lua 是**原子脚本**，但同样不回滚。

### 源码分析

1. **MULTI/EXEC 的真实语义**

   - `MULTI` 后命令不执行，进入队列（[src/multi.c:124](../src/multi.c#L124)、[src/multi.c:75](../src/multi.c#L75)）。
   - `EXEC` 依次执行队列里的命令（[src/multi.c:220](../src/multi.c#L220)）。
   - **入队阶段**的错误（命令不存在、参数个数不对）会设置 `REDIS_DIRTY_EXEC`，`EXEC` 直接返回 `EXECABORT`，整个事务不执行（[src/multi.c:196](../src/multi.c#L196)）。
   - **执行阶段**的错误（比如对 string 执行 `LPUSH`、`INCR` 非数字）只会让当前命令报错，**后面的命令继续执行**，没有回滚（[src/multi.c:248](../src/multi.c#L248)）。

   为什么这样设计？Redis 的命令错误通常是**确定性、可预见的编程错误**，应该在开发/测试阶段暴露；如果支持回滚，需要为每个命令记录反向操作、额外内存和复杂度，而且逻辑错误回滚了也没有意义。

2. **原子性和隔离性**

   - 原子性来自单线程：`EXEC` 执行期间不会插入其他客户端命令。
   - 但 `MULTI` 和 `EXEC` 之间不是隔离的：其他客户端可以修改数据；这也是需要 `WATCH` 的原因。
   - `EXEC` 时只有遇到第一个写命令才传播 `MULTI`，保证 AOF/从库看到完整事务块（[src/multi.c:238](../src/multi.c#L238)）。

3. **WATCH 的实现**

   - 每个 DB 有一个 `watched_keys` 字典：key → 监视它的客户端链表；每个客户端也维护自己监视的 key 列表（[src/multi.c:283](../src/multi.c#L283)）。
   - 任何修改 key 的命令最终会调用 `signalModifiedKey()`（[src/db.c:407](../src/db.c#L407)），它调用 `touchWatchedKey()`，把所有监视该 key 的客户端标记为 `REDIS_DIRTY_CAS`（[src/multi.c:449](../src/multi.c#L449)）。
   - `EXEC` 检查 `DIRTY_CAS`，有就放弃执行（[src/multi.c:196](../src/multi.c#L196)）。

   一个容易被忽略的源码细节：本版本中**过期删除路径没有调用 `signalModifiedKey()`**。`expireIfNeeded()` 删除过期 key 时只做 `propagateExpire + dbDelete`（[src/db.c:1216](../src/db.c#L1216)），主动过期 `activeExpireCycleTryExpire()` 也一样（[src/redis.c:784](../src/redis.c#L784)）。所以 WATCH 一个 key 后它“自然过期”，旧版本不一定会让事务失败；后续 Redis 版本补上了这个信号。

4. **Lua 的区别**

   - Lua 脚本整体在事件循环里执行，天然原子；脚本里的多条命令不会被其他客户端打断（[src/scripting.c:1111](../src/scripting.c#L1111)）。
   - 脚本运行时错误**不会回滚已经执行的写命令**，和 MULTI/EXEC 一样。
   - 长脚本会阻塞整个 Redis；`lua-time-limit` 默认 5 秒，超时后只是开始回 `BUSY`，并不会抢占脚本（[src/redis.c:1646](../src/redis.c#L1646)）。
   - 本仓库 3.0 的复制方式是**把 EVALSHA 改写成 EVAL 传播脚本本身**（[src/scripting.c:1316](../src/scripting.c#L1316)），所以脚本必须确定性：随机命令之后再写会报错（[src/scripting.c:372](../src/scripting.c#L372)）。后续版本才引入按效果复制。

### 关键源码

```c
/* src/multi.c:196-205 */
if (c->flags & (REDIS_DIRTY_CAS|REDIS_DIRTY_EXEC)) {
    addReply(c, c->flags & REDIS_DIRTY_EXEC ? shared.execaborterr :
                                              shared.nullmultibulk);
    discardTransaction(c);
    goto handle_monitor;
}
```

```c
/* src/multi.c:449-470（节选） */
void touchWatchedKey(redisDb *db, robj *key) {
    list *clients;
    listIter li;
    listNode *ln;

    if (dictSize(db->watched_keys) == 0) return;
    clients = dictFetchValue(db->watched_keys, key);
    if (!clients) return;

    listRewind(clients,&li);
    while((ln = listNext(&li))) {
        redisClient *c = listNodeValue(ln);
        c->flags |= REDIS_DIRTY_CAS;
    }
}
```

### 继续追问

- **“事务能保证一致性吗？”** 能保证执行不被打断，但不能保证业务逻辑正确；运行时错误不回滚，需要业务自己校验。
- **“Lua 能替代事务吗？”** 读写一体的原子逻辑可以用 Lua；但长脚本会阻塞，集群模式下所有 key 必须同槽，脚本还要满足确定性要求（3.0）。
- **“WATCH 是悲观锁还是乐观锁？”** 乐观锁：先读、再 WATCH、EXEC 时检查版本；冲突就重试整个业务逻辑。

---

## 10. 用 Redis 做分布式锁：SETNX + EXPIRE 有什么问题？

### 面试官提问

> 用 Redis 做分布式锁，`SETNX + EXPIRE` 有什么问题？解锁时直接 `DEL` 可以吗？

### 一句话结论

`SETNX` 和 `EXPIRE` 是两条命令，中间宕机会留下永不过期的锁；应该用一条 `SET key value NX PX ttl`。解锁要“比较持有者 + 删除”，必须用 Lua 保证原子。

### 源码分析

- 本仓库 3.0 的 `SET` 已经支持 `NX/XX/EX/PX`（[src/t_string.c:143](../src/t_string.c#L143)）。`setGenericCommand()` 中，`NX` 判断、`setKey()`、`setExpire()` 都在同一个命令函数里完成（[src/t_string.c:115](../src/t_string.c#L115)）。单线程事件循环保证这三步之间不会插入其他客户端命令，所以是原子的。
- 解锁不能直接 `DEL`，否则可能删掉别人后来抢到的锁。正确做法是用 Lua 比较 value 后再删。
- TTL 解决死锁，但带来新问题：业务执行超过 TTL，锁自动释放，另一个客户端进入临界区。工程上要么加 watchdog 续期，要么用 **fencing token**（递增版本号，下游拒绝旧 token）。Redlock 在多主场景下还面临时钟漂移、GC 停顿等质疑；对正确性要求极高的场景，更适合 ZooKeeper/etcd 这类共识系统。

### 关键源码

```c
/* src/t_string.c:115-129 */
if ((flags & REDIS_SET_NX && lookupKeyWrite(c->db,key) != NULL) ||
    (flags & REDIS_SET_XX && lookupKeyWrite(c->db,key) == NULL))
{
    addReply(c, abort_reply ? abort_reply : shared.nullbulk);
    return;
}

setKey(c->db,key,val);
server.dirty++;

if (expire) setExpire(c->db,key,mstime()+milliseconds);
```

```lua
-- 解锁：比较持有者 + 删除，整体原子
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
```

### 继续追问

- **“为什么不用 `SETNX` 成功后再 `EXPIRE`？”** 两条命令之间宕机/网络中断，锁就没有过期时间，形成死锁。
- **“锁的 value 为什么要唯一？”** 防止 A 超时释放后，B 拿到锁，A 的解锁逻辑误删 B 的锁。
- **“Redlock 一定安全吗？”** 不是“一定”。它依赖多个独立主节点和时钟假设；对强一致场景要加 fencing token 或换共识系统。

---

# 第二部分：持久化深入（4 题）

## 11. RDB 文件为什么小、加载快？

### 面试官提问

> RDB 是内存快照，为什么文件通常比想象中小？Redis 加载 RDB 时又为什么比 AOF 快？RDB 里到底存了什么？

### 一句话结论

RDB 不是把内存原样 dump，而是**按对象类型做紧凑编码**：长度用变长编码、整数用特殊编码、长字符串按需 LZF 压缩、小集合直接把 ziplist/intset 当成一块二进制 blob 存。因此文件小，加载时也少做对象重建。

### 源码分析

#### 1.1 文件骨架

[src/rdb.h:44](../src/rdb.h#L44) 定义 `REDIS_RDB_VERSION 6`。写入顺序在 [src/rdb.c:926](../src/rdb.c#L926) 的 `rdbSave()` 中：

```text
"REDIS0006"
SELECTDB <dbid>
[EXPIRETIME_MS <ms>] <type> <key> <value>
...
SELECTDB <dbid>
...
EOF
CRC64
```

其中 `SELECTDB`、`EXPIRETIME_MS`、`EOF` 是特殊 opcode（[src/rdb.h:123](../src/rdb.h#L123)），不是普通 key。

#### 1.2 长度编码

[src/rdb.c:113](../src/rdb.c#L113) 的 `rdbSaveLen()` 用首字节高 2 位区分长度格式：

| 高 2 位 | 含义 | 占用 |
|---|---|---|
| `00` | 6 bit 长度 | 1 字节 |
| `01` | 14 bit 长度 | 2 字节 |
| `10` | 32 bit 长度 | 5 字节 |
| `11` | 特殊编码 | 后跟编码类型 |

大多数 key、长度小于 64 的字符串只花 1 字节存长度。

#### 1.3 字符串编码

[src/rdb.c:401](../src/rdb.c#L401) 的 `rdbSaveRawString()`：

- 长度 ≤ 11 且能转整数：用 `INT8/INT16/INT32` 特殊编码，不存字符串本身。
- 长度 > 20 且 `rdbcompression yes`：尝试 LZF 压缩；压不动就原样存。
- 否则写 `[len][data]`。

#### 1.4 集合类型

[src/rdb.c:722](../src/rdb.c#L722) 的 `rdbSaveObject()`：

- list：ziplist 编码时整个 ziplist 当字符串存；linkedlist 编码时先存长度，再逐个存元素。
- set：HT 编码存长度 + 成员；intset 编码把整个 intset 当 blob 存。
- zset/hash：小对象同理直接把 ziplist 当 blob 存。
- 这样加载时小集合可以整块恢复，不需要逐元素创建 `robj`，既快又省内存。

#### 1.5 过期键怎么处理

保存时：

```c
/* src/rdb.c:898-906 */
if (expiretime != -1) {
    /* If this key is already expired skip it */
    if (expiretime < now) return 0;

    if (rdbSaveType(rdb,REDIS_RDB_OPCODE_EXPIRETIME_MS) == -1) return -1;
    if (rdbSaveMillisecondTime(rdb,expiretime) == -1) return -1;
}
```

加载时：

```c
/* src/rdb.c:1739-1753 */
/* Check if the key already expired. This function is used when loading
 * an RDB file from disk, either at startup, or when an RDB was
 * received from the master. In the latter case, the master is
 * responsible for key expiry. If we would expire keys here, the
 * snapshot taken by the master may not be reflected on the slave. */
if (server.masterhost == NULL && expiretime != -1 && expiretime < now) {
    decrRefCount(key);
    decrRefCount(val);
    continue;
}
```

这是主从一致性的细节：从库加载主库发来的 RDB 时，不能自己丢过期键，否则主库还没发 `DEL`，从库数据就和主库不一致。

#### 1.6 校验和与原子替换

- RDB 版本 ≥ 5 且 `rdb_checksum yes` 时，尾部写 CRC64（[src/rdb.c:1019](../src/rdb.c#L1019)）。
- 加载时校验，不匹配直接 `exit(1)`（[src/rdb.c:1774](../src/rdb.c#L1774)）。
- 校验和写 0 表示保存时关闭了校验，加载时跳过检查。
- 保存先写 `temp-<pid>.rdb`，`fsync` 后再 `rename()` 覆盖正式文件（[src/rdb.c:938](../src/rdb.c#L938)、[src/rdb.c:1025](../src/rdb.c#L1025)、[src/rdb.c:1034](../src/rdb.c#L1034)），保证不会读到半个 RDB。

#### 1.7 加载时不会完全卡死

[src/rdb.c:1597](../src/rdb.c#L1597) 的 `rdbLoadProgressCallback()` 每处理 `loading-process-events-interval-bytes` 字节就调用 `processEventsWhileBlocked()`，让 PUBSUB 等少量事件还能被处理；同时 `server.loading=1` 会禁止过期删除，避免加载中途改数据。

### 关键源码

```c
/* src/rdb.c:401-450（节选） */
int rdbSaveRawString(rio *rdb, unsigned char *s, size_t len) {
    int enclen;
    int n, nwritten = 0;

    /* Try integer encoding */
    if (len <= 11) {
        unsigned char buf[5];
        if ((enclen = rdbTryIntegerEncoding((char*)s,len,buf)) > 0) {
            if (rdbWriteRaw(rdb,buf,enclen) == -1) return -1;
            return enclen;
        }
    }

    /* Try LZF compression - under 20 bytes it's unable to compress */
    if (server.rdb_compression && len > 20) {
        n = rdbSaveLzfStringObject(rdb,s,len);
        if (n == -1) return -1;
        if (n > 0) return n;
        /* Return value of 0 means data can't be compressed, save the old way */
    }

    /* Store verbatim */
    if ((n = rdbSaveLen(rdb,len)) == -1) return -1;
    nwritten += n;

    if (len > 0) {
        if (rdbWriteRaw(rdb,s,len) == -1) return -1;
        nwritten += len;
    }
    return nwritten;
}
```

```c
/* src/rdb.c:1748-1753 */
if (server.masterhost == NULL && expiretime != -1 && expiretime < now) {
    decrRefCount(key);
    decrRefCount(val);
    continue;
}
```

### 继续追问

- **“ziplist 直接当 blob 存，加载后还需要转换吗？”** 不需要。RDB 里存的是 ziplist 的原始内存布局，加载时直接 `createObject` 包一层，编码仍然是 ziplist；只有超过阈值或版本不兼容时才在后续操作中转成 skiplist/HT。
- **“LZF 一定压缩吗？”** 不一定。`rdbSaveLzfStringObject()` 压完如果没变小，返回 0，调用方回退到原样保存。
- **“RDB 能跨版本加载吗？”** 只能加载不高于当前 `REDIS_RDB_VERSION` 的文件；更高版本直接报错（[src/rdb.c:1644](../src/rdb.c#L1644)）。

---

## 12. BGSAVE 失败或被 kill 后怎么处理？

### 面试官提问

> 如果 BGSAVE 执行失败，或者子进程被 kill，Redis 会怎么处理？为什么主库在 BGSAVE 失败后会拒绝写命令？

### 一句话结论

BGSAVE 完成后统一走 `backgroundSaveDoneHandler()`：成功才扣减 `dirty`、更新时间戳；失败只把 `lastbgsave_status` 置为 ERR，**`dirty` 不扣**，所以下次还会触发保存。如果开了 `stop-writes-on-bgsave-error`，主库会拒绝写命令，防止“持久化已经坏了还在继续写”。

### 源码分析

#### 2.1 完成回调

[src/rdb.c:1808](../src/rdb.c#L1808)：

- **成功**：`dirty` 减去 `dirty_before_bgsave`，表示 fork 那一刻之前的修改已经被快照覆盖；fork 之后的新修改仍然保留在 `dirty` 里。
- **失败**：`dirty` 不扣，下一次 `serverCron` 检查保存条件时还会再次触发。
- **被信号杀**：删除临时文件；`SIGUSR1` 是白名单信号（`SHUTDOWN` 会用它杀子进程），不标记为错误。
- 最后通知那些正在等 BGSAVE 的从库（全量同步的第一阶段就是等 RDB）。

#### 2.2 失败重试

`serverCron` 判断是否要保存时，除了 `dirty` 和时间条件，还要求上一次 BGSAVE 尝试已经过去至少 5 秒，或者上次是成功的（[src/redis.c:1470](../src/redis.c#L1470)、[src/redis.h:100](../src/redis.h#L100)）：

```c
/* src/redis.c:1475-1479 */
if (server.dirty >= sp->changes &&
    server.unixtime-server.lastsave > sp->seconds &&
    (server.unixtime-server.lastbgsave_try > REDIS_BGSAVE_RETRY_DELAY ||
     server.lastbgsave_status == REDIS_OK))
```

避免磁盘故障时每个 cron 周期都疯狂 fork。

#### 2.3 为什么主库会拒绝写

[src/redis.c:2661](../src/redis.c#L2661)：

逻辑是：如果 RDB 是主要的持久化保障，而最近一次 BGSAVE 失败，继续接受写命令会让“内存里的数据”和“磁盘上的快照”差距越来越大；一旦进程崩溃，恢复出来的数据会严重落后。所以主库选择“先不写，先修磁盘”。

- 从库不拒绝（`server.masterhost == NULL` 条件），因为从库的数据可以从主库重新同步。
- 只拒绝写命令和 `PING`；读命令仍然可用。
- `stop-writes-on-bgsave-error no` 可以关掉，但只建议在同时有 AOF 或可靠从库时使用。

#### 2.4 SHUTDOWN 的特殊处理

[src/redis.c:2798](../src/redis.c#L2798) 的 `prepareForShutdown()`：

- 如果有 BGSAVE 子进程，先 `SIGUSR1` 杀掉并删除临时文件，避免它和同步保存竞争。
- 如果 AOF 开启，杀掉 rewrite 子进程，并对 AOF 执行 `fsync`。
- 如果配置了 save 条件或显式 `SHUTDOWN SAVE`，执行一次同步 `rdbSave()`；`SHUTDOWN NOSAVE` 跳过。

### 关键源码

```c
/* src/rdb.c:1808-1844（节选） */
void backgroundSaveDoneHandler(int exitcode, int bysignal) {
    if (!bysignal && exitcode == 0) {
        redisLog(REDIS_NOTICE, "Background saving terminated with success");
        server.dirty = server.dirty - server.dirty_before_bgsave;
        server.lastsave = time(NULL);
        server.lastbgsave_status = REDIS_OK;
    } else if (!bysignal && exitcode != 0) {
        redisLog(REDIS_WARNING, "Background saving error");
        server.lastbgsave_status = REDIS_ERR;
    } else {
        redisLog(REDIS_WARNING,
            "Background saving terminated by signal %d", bysignal);
        rdbRemoveTempFile(server.rdb_child_pid);
        /* SIGUSR1 is whitelisted, so we have a way to kill a child without
         * triggering an error condition. */
        if (bysignal != SIGUSR1)
            server.lastbgsave_status = REDIS_ERR;
    }

    server.rdb_child_pid = -1;
    server.rdb_save_time_last = time(NULL)-server.rdb_save_time_start;
    server.rdb_save_time_start = -1;

    updateSlavesWaitingBgsave(exitcode == 0 ? REDIS_OK : REDIS_ERR);
}
```

```c
/* src/redis.c:2661-2678 */
if (((server.stop_writes_on_bgsave_err &&
      server.saveparamslen > 0 &&
      server.lastbgsave_status == REDIS_ERR) ||
      server.aof_last_write_status == REDIS_ERR) &&
    server.masterhost == NULL &&
    (c->cmd->flags & REDIS_CMD_WRITE ||
     c->cmd->proc == pingCommand))
{
    flagTransaction(c);
    if (server.aof_last_write_status == REDIS_OK)
        addReply(c, shared.bgsaveerr);
    else
        addReplySds(c,
            sdscatprintf(sdsempty(),
            "-MISCONF Errors writing to the AOF file: %s\r\n",
            strerror(server.aof_last_write_errno)));
    return REDIS_OK;
}
```

### 继续追问

- **“BGSAVE 失败后 `dirty` 为什么不回滚？”** 因为 `dirty` 表示“自上次成功保存以来的修改数”，失败的那次没有形成有效快照，当然不能扣。
- **“fork 失败算哪种失败？”** `rdbSaveBackground()` 里 fork 返回 -1 会直接置 `lastbgsave_status = REDIS_ERR`（[src/rdb.c:1119](../src/rdb.c#L1119)），不会产生子进程，也不会走完成回调。
- **“线上看什么指标？”** `INFO persistence` 里的 `rdb_last_bgsave_status`、`rdb_last_bgsave_time_sec`、`rdb_current_bgsave_time_sec`（[src/redis.c:3090](../src/redis.c#L3090)）。

---

## 13. AOF 加载怎么重放？截断或损坏怎么办？

### 面试官提问

> Redis 启动加载 AOF 时，是把文件解析成内部数据结构，还是执行命令？如果 AOF 被截断或损坏，Redis 会怎么处理？

### 一句话结论

AOF 加载不是“解析成内部数据结构”，而是**创建一个假客户端，把文件里的每条命令原样执行一遍**。所以加载路径和正常命令路径完全一致，行为也一致；代价是慢。文件截断/损坏时，本版本没有自动容错，命令中间截断或格式错误会直接 `exit(1)`，需要用 `redis-check-aof --fix` 修复。

### 源码分析

#### 3.1 假客户端重放

[src/aof.c:835](../src/aof.c#L835) 的 `loadAppendOnlyFile()`：

- 为什么用假客户端？因为 Redis 的命令实现都依赖 `client` 上下文：当前 DB、`argv/argc`、回复缓冲区、事务状态等。用假客户端可以复用全部命令实现，不需要为 AOF 单独写一套解析/应用逻辑。
- 为什么加载期间关闭 AOF？如果文件里有 `MULTI/EXEC`，`EXEC` 会把 `MULTI` 重新传播到 AOF，造成“边读边写”的混乱（[src/aof.c:860](../src/aof.c#L860)）。
- 每 1000 条命令调用一次 `processEventsWhileBlocked()`（[src/aof.c:887](../src/aof.c#L887)），让 PUBSUB 等少量事件还能处理，避免加载几分钟期间完全无响应。

#### 3.2 文件为空 / 打不开

- 空文件：设置 `aof_current_size = 0`，返回 `REDIS_ERR`，服务器以空数据集启动（[src/aof.c:848](../src/aof.c#L848)）。
- 文件打不开：本版本直接 `exit(1)`（[src/aof.c:855](../src/aof.c#L855)）。

#### 3.3 截断与损坏

- **在命令边界截断**：读完最后一条完整命令后，下一次 `fgets()` 返回 NULL 且 `feof(fp)` 为真，循环正常 `break`，加载成功。也就是说，最后一条没写完整的命令会丢，但之前的命令都能恢复。
- **在命令中间截断**：比如只写了 `*3\r\n$3\r\nSET\r\n` 就断了，后续 `fgets()` 或 `fread()` 失败，走 `readerr`，直接 `exit(1)`（[src/aof.c:988](../src/aof.c#L988)）。
- **格式错误**：比如首字符不是 `*`，走 `fmterr`，提示用 `redis-check-aof --fix`，然后 `exit(1)`（[src/aof.c:1000](../src/aof.c#L1000)）。
- **未闭合的 MULTI**：读完整个文件后假客户端仍处于 `REDIS_MULTI`，也走 `readerr`（[src/aof.c:970](../src/aof.c#L970)）。

本版本没有 `aof-load-truncated` 配置；现代 Redis 增加了“允许忽略尾部截断”的选项。线上遇到损坏，标准流程是：先备份 AOF，再 `redis-check-aof --fix`，最后启动。

#### 3.4 运行时开启/关闭 AOF

- `CONFIG SET appendonly yes` → `startAppendOnly()`（[src/aof.c:285](../src/aof.c#L285)）：打开 AOF 文件，触发一次后台 rewrite，状态设为 `REDIS_AOF_WAIT_REWRITE`；rewrite 成功后切到 `REDIS_AOF_ON`（[src/aof.c:1800](../src/aof.c#L1800)）。失败则保持等待并安排重试（[src/aof.c:1840](../src/aof.c#L1840)）。
- `CONFIG SET appendonly no` → `stopAppendOnly()`（[src/aof.c:234](../src/aof.c#L234)）：强制 flush、`fsync`、关闭 fd；如果 rewrite 子进程还在，杀掉并清理临时文件。

### 关键源码

```c
/* src/aof.c:835-1002（节选：保留主流程） */
int loadAppendOnlyFile(char *filename) {
    struct redisClient *fakeClient;
    FILE *fp = fopen(filename,"r");
    struct redis_stat sb;
    int old_aof_state = server.aof_state;
    long loops = 0;

    if (fp && redis_fstat(fileno(fp),&sb) != -1 && sb.st_size == 0) {
        server.aof_current_size = 0;
        fclose(fp);
        return REDIS_ERR;
    }
    if (fp == NULL) {
        redisLog(REDIS_WARNING,
            "Fatal error: can't open the append log file for reading: %s",
            strerror(errno));
        exit(1);
    }

    /* Temporarily disable AOF, to prevent EXEC from feeding a MULTI
     * to the same file we're about to read. */
    server.aof_state = REDIS_AOF_OFF;

    fakeClient = createFakeClient();
    startLoading(fp);

    while(1) {
        int argc, j;
        unsigned long len;
        robj **argv;
        char buf[128];
        sds argsds;
        struct redisCommand *cmd;

        /* Serve the clients from time to time */
        if (!(loops++ % 1000)) {
            loadingProgress(ftello(fp));
            processEventsWhileBlocked();
        }

        if (fgets(buf,sizeof(buf),fp) == NULL) {
            if (feof(fp))
                break;
            else
                goto readerr;
        }
        if (buf[0] != '*') goto fmterr;
        argc = atoi(buf+1);
        if (argc < 1) goto fmterr;

        argv = zmalloc(sizeof(robj*)*argc);
        for (j = 0; j < argc; j++) {
            if (fgets(buf,sizeof(buf),fp) == NULL) goto readerr;
            if (buf[0] != '$') goto fmterr;
            len = strtol(buf+1,NULL,10);
            argsds = sdsnewlen(NULL,len);
            if (len && fread(argsds,len,1,fp) == 0) goto fmterr;
            argv[j] = createObject(REDIS_STRING,argsds);
            if (fread(buf,2,1,fp) == 0) goto fmterr; /* discard CRLF */
        }

        cmd = lookupCommand(argv[0]->ptr);
        if (!cmd) {
            redisLog(REDIS_WARNING,
                "Unknown command '%s' reading the append only file",
                (char*)argv[0]->ptr);
            exit(1);
        }

        fakeClient->argc = argc;
        fakeClient->argv = argv;
        cmd->proc(fakeClient);

        redisAssert(fakeClient->bufpos == 0 && listLength(fakeClient->reply) == 0);
        redisAssert((fakeClient->flags & REDIS_BLOCKED) == 0);

        for (j = 0; j < fakeClient->argc; j++)
            decrRefCount(fakeClient->argv[j]);
        zfree(fakeClient->argv);
    }

    if (fakeClient->flags & REDIS_MULTI) goto readerr;

    fclose(fp);
    freeFakeClient(fakeClient);
    server.aof_state = old_aof_state;
    stopLoading();
    aofUpdateCurrentSize();
    server.aof_rewrite_base_size = server.aof_current_size;
    return REDIS_OK;

readerr:
    if (feof(fp)) {
        redisLog(REDIS_WARNING,
            "Unexpected end of file reading the append only file");
    } else {
        redisLog(REDIS_WARNING,
            "Unrecoverable error reading the append only file: %s",
            strerror(errno));
    }
    exit(1);

fmterr:
    redisLog(REDIS_WARNING,
        "Bad file format reading the append only file: make a backup of "
        "your AOF file, then use ./redis-check-aof --fix <filename>");
    exit(1);
}
```

### 继续追问

- **“为什么 AOF 加载比 RDB 慢？”** RDB 是紧凑二进制，直接重建对象；AOF 要逐条解析 RESP、查命令表、执行命令函数，还要做类型检查、编码转换、过期设置等。
- **“AOF 里为什么会出现 `SELECT`？”** `feedAppendOnlyFile()` 发现当前 DB 和 `aof_selected_db` 不一致时会先写一条 `SELECT`（[src/aof.c:690](../src/aof.c#L690)），保证重放到正确的 DB。
- **“AOF 和 RDB 同时开启，启动加载谁？”** AOF 优先（[src/redis.c:3887](../src/redis.c#L3887)），因为 AOF 通常更新；如果 AOF 损坏且无法修复，才考虑用 RDB 兜底，但本版本不会自动 fallback。

---

## 14. AOF rewrite 差异缓冲为什么用 10MB block 链表？

### 面试官提问

> AOF rewrite 期间主进程还在接收写命令，这些增量数据怎么保证不丢？为什么差异缓冲区要用 10MB block 链表，而不是一个大的 `sds`？

### 一句话结论

rewrite 期间父进程还在接收写命令，这些增量不能丢，也不能直接塞进子进程的临时文件。Redis 用**“旧 AOF 继续写 + 差异缓冲按 10MB block 追加”**，子进程写完后父进程再把差异块顺序追加到临时文件，最后 `rename` 原子替换。

### 源码分析

#### 4.1 为什么是 block 链表

[src/aof.c:70](../src/aof.c#L70)：

```c
#define AOF_RW_BUF_BLOCK_SIZE (1024*1024*10)  /* 10 MB per block */
typedef struct aofrwblock {
    unsigned long used, free;
    char buf[AOF_RW_BUF_BLOCK_SIZE];
} aofrwblock;
```

源码注释说得很直接（[src/aof.c:55](../src/aof.c#L55)）：如果用一个巨大的 `realloc`，操作系统不一定能原地扩展，可能触发整块拷贝；用固定大小 block 链表，追加永远只写最后一块或新分配一块，行为可预测。

- `aofRewriteBufferAppend()` 填满当前块再分配新块（[src/aof.c:127](../src/aof.c#L127)）。
- 每跨过 10/100 个块会打日志，提示 rewrite buffer 已经多大（[src/aof.c:168](../src/aof.c#L168)）。
- `aofRewriteBufferSize()` 用 `(块数-1)*10MB + 最后一块 used` 计算总大小（[src/aof.c:105](../src/aof.c#L105)）。

#### 4.2 增量同时写两份

`feedAppendOnlyFile()` 在 rewrite 期间（[src/aof.c:742](../src/aof.c#L742)）：

- 旧 AOF 继续写，保证 rewrite 期间宕机也能用旧 AOF 恢复；
- 差异缓冲则保证 rewrite 完成后的新 AOF 不丢这期间的新命令。

#### 4.3 父进程合并

[src/aof.c:1644](../src/aof.c#L1644) 的 `backgroundRewriteDoneHandler()`：

- 子进程成功：打开子进程写好的临时文件，调用 `aofRewriteBufferWrite(newfd)` 把所有差异块顺序追加进去（[src/aof.c:1667](../src/aof.c#L1667)）。这个 write 在主线程执行，会短暂阻塞。
- `rename(tmpfile, server.aof_filename)` 原子替换旧 AOF（[src/aof.c:1744](../src/aof.c#L1744)）。
- 如果 AOF 是开启状态，把 `server.aof_fd` 切换到新文件，按 `appendfsync` 策略立即 `fsync` 或后台 `fsync`（[src/aof.c:1769](../src/aof.c#L1769)）。
- 清空 `server.aof_buf`，更新 `aof_current_size`、`aof_rewrite_base_size`。
- 旧 fd 的 `close` 交给 bio 线程（[src/aof.c:1807](../src/aof.c#L1807)），避免删除大文件时阻塞主线程。
- 子进程失败/被信号杀：只把 `aof_lastbgrewrite_status` 置 ERR，清理临时文件和差异缓冲；如果当前处于 `WAIT_REWRITE`，安排下一次重试（[src/aof.c:1813](../src/aof.c#L1813)、[src/aof.c:1840](../src/aof.c#L1840)）。

#### 4.4 一个容易忽略的点

[src/redis.c:3565](../src/redis.c#L3565) 的 `freeMemoryIfNeeded()` 在计算 `mem_used` 时**排除了 rewrite buffer**。也就是说 rewrite buffer 再大，也不会触发 maxmemory 淘汰；它只会让进程 RSS 上涨，极端情况下可能 OOM。线上如果看到日志 “Background AOF buffer size: XXX MB” 持续增长，说明磁盘写入速度跟不上写入量，需要排查磁盘或降低写入压力。

### 关键源码

```c
/* src/aof.c:742-755 */
if (server.aof_state == REDIS_AOF_ON)
    server.aof_buf = sdscatlen(server.aof_buf,buf,sdslen(buf));

/* If a background append only file rewriting is in progress we want to
 * accumulate the differences between the child DB and the current one
 * in a buffer, so that when the child process will do its work we
 * can append the differences to the new append only file. */
if (server.aof_child_pid != -1)
    aofRewriteBufferAppend((unsigned char*)buf,sdslen(buf));
```

```c
/* src/aof.c:1667-1675 */
if (aofRewriteBufferWrite(newfd) == -1) {
    redisLog(REDIS_WARNING,
        "Error trying to flush the parent diff to the rewritten AOF: %s",
        strerror(errno));
    close(newfd);
    goto cleanup;
}
redisLog(REDIS_NOTICE,
    "Parent diff successfully flushed to the rewritten AOF (%lu bytes)",
    aofRewriteBufferSize());
```

```c
/* src/aof.c:1744-1750 */
if (rename(tmpfile,server.aof_filename) == -1) {
    redisLog(REDIS_WARNING,
        "Error trying to rename the temporary AOF file: %s", strerror(errno));
    close(newfd);
    if (oldfd != -1) close(oldfd);
    goto cleanup;
}
```

### 继续追问

- **“rewrite 期间旧 AOF 会变小吗？”** 不会，旧 AOF 继续追加；新 AOF 是“当前数据集快照 + 差异”，通常更小。
- **“为什么 rewrite 不直接读旧 AOF 再压缩？”** 读旧 AOF 需要解析所有历史命令，还可能包含大量已删除/覆盖的数据；直接遍历内存数据集重写命令更简单、结果更紧凑。
- **“BGSAVE 正在跑时能 BGREWRITEAOF 吗？”** 不能同时跑。`BGREWRITEAOF` 会设置 `aof_rewrite_scheduled=1`，等 BGSAVE 结束后由 `serverCron` 再启动（[src/redis.c:1426](../src/redis.c#L1426)、[src/redis.c:1489](../src/redis.c#L1489)）。

---

# 第三部分：内存淘汰深入（4 题）

## 15. freeMemoryIfNeeded 的完整淘汰循环

### 面试官提问

> `freeMemoryIfNeeded()` 到底是怎么选出要淘汰的 key 的？为什么 Redis 明明超过 `maxmemory` 了，读命令还能执行？读命令会触发淘汰吗？

### 一句话结论

会。只要设置了 `maxmemory`，`processCommand()` 在执行**任何命令之前**都会调用 `freeMemoryIfNeeded()`，所以一条 `GET` 也可能触发淘汰；只是内存仍不够时，只有带 `DENYOOM` 标志的写命令会返回 OOM，读命令会继续执行。

### 源码分析

#### 5.1 计算口径

[src/redis.c:3561](../src/redis.c#L3561)：

- `mem_used = zmalloc_used_memory()`
- 减去所有从库输出缓冲区
- 减去 `aof_buf` 和 `aof_rewrite_buf_blocks`
- 如果 `mem_used <= maxmemory`，直接返回 OK
- `noeviction` 策略直接返回 ERR
- `mem_tofree = mem_used - maxmemory`

为什么要排除从库输出缓冲和 AOF 缓冲？因为它们不是数据集，而是“复制/持久化的中间状态”。如果慢从库导致输出缓冲暴涨，Redis 却因此去删业务 key，那是本末倒置。源码注释也明确说这两块内存最终会被释放，不应该算进淘汰目标（[src/redis.c:3565](../src/redis.c#L3565)）。

#### 5.2 淘汰循环

```text
while (mem_freed < mem_tofree) {
    对每个 DB:
        1. 按策略选 dict：allkeys 用 db->dict，volatile 用 db->expires
        2. 选一个 bestkey
        3. dbDelete(bestkey)
        4. mem_freed += 删除前后的 zmalloc_used_memory 差值
        5. stat_evictedkeys++，发 evicted 事件
    if (本轮一个 key 都没删掉) return REDIS_ERR;
}
```

关键细节：

- 每次只从每个 DB 选一个 key，然后继续下一个 DB；一轮不够就再来一轮，天然做成跨 DB 轮转。
- `mem_freed` 用 `zmalloc_used_memory()` 删除前后的差值计算（[src/redis.c:3716](../src/redis.c#L3716)），而不是估算 key 大小。
- 淘汰也会调用 `propagateExpire()`，向 AOF 和从库传播一条 `DEL`（[src/redis.c:3706](../src/redis.c#L3706)）。所以从库会跟着删除，不会出现“主库淘汰了、从库还有”的长期分歧。
- 淘汰后如果还有从库，会 `flushSlavesOutputBuffers()`（[src/redis.c:3733](../src/redis.c#L3733)），避免主线程花太久删除、导致从库同步延迟。
- 如果一轮下来一个 key 都没删掉，直接返回 `REDIS_ERR`（[src/redis.c:3737](../src/redis.c#L3737)），防止死循环。

#### 5.3 调用点

[src/redis.c:2644](../src/redis.c#L2644)：

```c
if (server.maxmemory) {
    int retval = freeMemoryIfNeeded();
    if ((c->cmd->flags & REDIS_CMD_DENYOOM) && retval == REDIS_ERR) {
        addReply(c, shared.oomerr);
        return REDIS_OK;
    }
}
```

这段在命令执行之前，且不判断命令是读还是写。所以：

- 开启了 LRU/random 等淘汰策略时，**读命令也会触发淘汰**。
- 如果策略是 `noeviction`，`freeMemoryIfNeeded()` 立即返回 ERR；读命令忽略返回值继续执行，写命令（带 `DENYOOM`）返回 OOM。
- 不是所有写命令都是 `DENYOOM`，比如 `DEL`、`LPOP` 这种“释放内存”的命令不标记 `DENYOOM`，所以内存满时仍可执行。

### 关键源码

```c
/* src/redis.c:3570-3600（节选） */
mem_used = zmalloc_used_memory();
if (slaves) {
    listIter li;
    listNode *ln;

    listRewind(server.slaves,&li);
    while((ln = listNext(&li))) {
        redisClient *slave = listNodeValue(ln);
        unsigned long obuf_bytes = getClientOutputBufferMemoryUsage(slave);
        if (obuf_bytes > mem_used)
            mem_used = 0;
        else
            mem_used -= obuf_bytes;
    }
}
if (server.aof_state != REDIS_AOF_OFF) {
    mem_used -= sdslen(server.aof_buf);
    mem_used -= aofRewriteBufferSize();
}

if (mem_used <= server.maxmemory) return REDIS_OK;

if (server.maxmemory_policy == REDIS_MAXMEMORY_NO_EVICTION)
    return REDIS_ERR;

mem_tofree = mem_used - server.maxmemory;
mem_freed = 0;
```

```c
/* src/redis.c:3702-3737（节选） */
if (bestkey) {
    long long delta;

    robj *keyobj = createStringObject(bestkey,sdslen(bestkey));
    propagateExpire(db,keyobj);
    /* We compute the amount of memory freed by dbDelete() alone.
     * It is possible that actually the memory needed to propagate
     * the DEL in AOF and replication link is greater than the one
     * we are freeing removing the key, but we can't account for
     * that otherwise we would never exit the loop. */
    delta = (long long) zmalloc_used_memory();
    dbDelete(db,keyobj);
    delta -= (long long) zmalloc_used_memory();
    mem_freed += delta;

    server.stat_evictedkeys++;
    notifyKeyspaceEvent(REDIS_NOTIFY_EVICTED, "evicted",
        keyobj, db->id);
    decrRefCount(keyobj);
    keys_freed++;

    if (slaves) flushSlavesOutputBuffers();
}

if (!keys_freed) return REDIS_ERR; /* nothing to free... */
```

### 继续追问

- **“为什么淘汰不先尝试删除过期键？”** `freeMemoryIfNeeded()` 本身不调用 `activeExpireCycle()`；过期键由 `serverCron` 的主动过期和 `beforeSleep` 的快速过期处理。极端情况下，内存已满但还有一批过期键没被清掉，`noeviction` 策略可能先返回 OOM，等下一轮主动过期才缓解。
- **“`mem_freed` 为什么不用 `MEMORY USAGE` 精确计算？”** 3.0 没有 `MEMORY USAGE`；用分配器统计差值最直接，也把删除 key 附带释放的 SDS、dict entry、过期字典项都算进去了。
- **“淘汰传播 DEL 会不会反而增加内存？”** 会短暂增加 AOF/replication 缓冲，但源码故意把这部分排除在 `mem_freed` 计算之外，否则可能永远达不到 `mem_tofree`（注释在 [src/redis.c:3707](../src/redis.c#L3707)）。

---

## 16. 近似 LRU、淘汰池与 LRU 时钟回绕

### 面试官提问

> Redis 的 LRU 是精确的吗？`maxmemory-samples` 和淘汰池分别起什么作用？24 位的 LRU 时钟不会溢出吗？

### 一句话结论

Redis 不维护全局 LRU 链表，而是给每个对象存一个 24 bit、精度 1 秒的 LRU 时钟；淘汰时随机采样 `maxmemory-samples` 个 key，估算空闲时间，放进一个 16 槽的淘汰池，从池里挑空闲最久的淘汰。

### 源码分析

#### 6.1 LRU 时钟

[src/redis.h:398](../src/redis.h#L398)：

```c
#define REDIS_LRU_BITS 24
#define REDIS_LRU_CLOCK_MAX ((1<<REDIS_LRU_BITS)-1)
#define REDIS_LRU_CLOCK_RESOLUTION 1000  /* 1 秒 */
```

每个 `robj` 的 `lru` 字段只有 24 bit，存的是“秒级时钟”，约 194 天回绕一次。`LRU_CLOCK()` 在 `server.hz` 足够高时直接用 `serverCron` 缓存的 `server.lruclock`（[src/redis.h:424](../src/redis.h#L424)），避免每次访问都调 `mstime()`。

`lookupKey()` 会更新 `val->lru`，但**有 RDB/AOF 子进程时不更新**（[src/db.c:65](../src/db.c#L65)）：

```c
if (server.rdb_child_pid == -1 && server.aof_child_pid == -1)
    val->lru = LRU_CLOCK();
```

因为更新 `lru` 会写对象所在的内存页，触发 COW，和持久化抢内存。

#### 6.2 采样

[src/redis.c:3490](../src/redis.c#L3490) 的 `evictionPoolPopulate()`：

```c
if (server.maxmemory_samples <= EVICTION_SAMPLES_ARRAY_SIZE)
    samples = _samples;
count = dictGetRandomKeys(sampledict, samples, server.maxmemory_samples);
```

`dictGetRandomKeys()`（[src/dict.c:1117](../src/dict.c#L1117)）并不是逐个独立随机取 key，而是随机选一个桶，然后顺着桶链和桶索引扫描，凑够 `count` 个。这样比调用 `count` 次 `dictGetRandomKey()` 快，但分布不是严格均匀。

`maxmemory_samples` 默认 5（[src/redis.h:117](../src/redis.h#L117)）。如果 dict 里的 key 少于 5 个，`dictGetRandomKeys()` 会返回全部 key，此时淘汰就是精确 LRU。

#### 6.3 淘汰池

每个 DB 有一个淘汰池，大小 16（[src/redis.h:444](../src/redis.h#L444)）。`evictionPoolPopulate()` 把本次采样到的 key 按 `idle` 升序插入池中（[src/redis.c:3525](../src/redis.c#L3525)），池满时丢弃 `idle` 最小的那个。

`freeMemoryIfNeeded()` 从池尾（`idle` 最大）往前找（[src/redis.c:3653](../src/redis.c#L3653)）：

```c
for (k = REDIS_EVICTION_POOL_SIZE-1; k >= 0; k--) {
    if (pool[k].key == NULL) continue;
    de = dictFind(dict, pool[k].key);
    /* ... */
    if (de) { bestkey = dictGetKey(de); break; }
}
```

池的作用是“跨多次采样保留候选”。只看 5 个样本可能选不到最久未使用的 key；池保留 16 个历史候选，随着时间推移，最久未使用的 key 更容易被选中，精度比纯 5 样本高很多。

#### 6.4 空闲时间与回绕

[src/object.c:1009](../src/object.c#L1009)：

```c
unsigned long long estimateObjectIdleTime(robj *o) {
    unsigned long long lruclock = LRU_CLOCK();
    if (lruclock >= o->lru) {
        return (lruclock - o->lru) * REDIS_LRU_CLOCK_RESOLUTION;
    } else {
        return (lruclock + (REDIS_LRU_CLOCK_MAX - o->lru)) *
                    REDIS_LRU_CLOCK_RESOLUTION;
    }
}
```

当 `lruclock` 回绕到比 `o->lru` 小时，用加 `REDIS_LRU_CLOCK_MAX` 的方式处理，得到正确的空闲时间。

### 关键源码

```c
/* src/redis.c:3525-3557（节选） */
k = 0;
while (k < REDIS_EVICTION_POOL_SIZE &&
       pool[k].key &&
       pool[k].idle < idle) k++;
if (k == 0 && pool[REDIS_EVICTION_POOL_SIZE-1].key != NULL) {
    /* Can't insert if the element is < the worst element we have
     * and there are no empty buckets. */
    continue;
} else if (k < REDIS_EVICTION_POOL_SIZE && pool[k].key == NULL) {
    /* Inserting into empty position. No setup needed before insert. */
} else {
    /* Inserting in the middle. */
    if (pool[REDIS_EVICTION_POOL_SIZE-1].key == NULL) {
        memmove(pool+k+1,pool+k,
            sizeof(pool[0])*(REDIS_EVICTION_POOL_SIZE-k-1));
    } else {
        k--;
        sdsfree(pool[0].key);
        memmove(pool,pool+1,sizeof(pool[0])*k);
    }
}
pool[k].key = sdsdup(key);
pool[k].idle = idle;
```

```c
/* src/dict.c:1117-1148（节选） */
int dictGetRandomKeys(dict *d, dictEntry **des, int count) {
    int j;
    int stored = 0;

    if (dictSize(d) < count) count = dictSize(d);
    while(stored < count) {
        for (j = 0; j < 2; j++) {
            unsigned int i = random() & d->ht[j].sizemask;
            int size = d->ht[j].size;

            while(size--) {
                dictEntry *he = d->ht[j].table[i];
                while (he) {
                    *des = he;
                    des++;
                    he = he->next;
                    stored++;
                    if (stored == count) return stored;
                }
                i = (i+1) & d->ht[j].sizemask;
            }
            assert(dictIsRehashing(d) != 0);
        }
    }
    return stored;
}
```

### 继续追问

- **“为什么默认只采样 5 个？”** 5 个在“精度”和“CPU 开销”之间比较平衡；调到 10 会更接近真实 LRU，但每次淘汰都要多采样、多算 idle，QPS 高时成本明显。
- **“淘汰池里的 key 已经被删了怎么办？”** 取出来时 `dictFind()` 找不到就是 ghost，跳过继续找下一个，源码里专门处理了这种情况。
- **“为什么不用全局 LRU 链表？”** 每个 key 多两个指针，每次访问都要把节点从链表中间移到头部，内存和 CPU 都不划算；Redis 选择“采样近似”换吞吐。

---

## 17. volatile-lru / volatile-ttl / volatile-random 的区别

### 面试官提问

> `volatile-lru`、`volatile-ttl`、`volatile-random` 有什么区别？如果所有 key 都没有设置 TTL，会发生什么？

### 一句话结论

`allkeys-*` 从主字典 `db->dict` 淘汰，`volatile-*` 从过期字典 `db->expires` 淘汰；`volatile-ttl` 选“过期时间最近”的 key，`volatile-random` 纯随机，`volatile-lru` 在带 TTL 的 key 里做近似 LRU。如果所有 DB 都没有带 TTL 的 key，`volatile-*` 一个也删不掉，直接返回错误，写命令 OOM。

### 源码分析

#### 7.1 选哪个字典

[src/redis.c:3618](../src/redis.c#L3618)：

```c
if (server.maxmemory_policy == REDIS_MAXMEMORY_ALLKEYS_LRU ||
    server.maxmemory_policy == REDIS_MAXMEMORY_ALLKEYS_RANDOM)
{
    dict = server.db[j].dict;        /* 所有 key */
} else {
    dict = server.db[j].expires;     /* 只有带 TTL 的 key */
}
```

注意：`volatile-*` 淘汰的是“有 TTL 的 key”，不管它是否已经过期；过期键本身也在 `expires` 里，直到被删除。

#### 7.2 三种 volatile 策略

- **volatile-random**：`dictGetRandomKey(dict)` 直接随机一个（[src/redis.c:3635](../src/redis.c#L3635)）。
- **volatile-lru**：`evictionPoolPopulate(dict, db->dict, pool)`（[src/redis.c:3651](../src/redis.c#L3651)）。第一个参数是采样字典 `expires`，第二个参数是主字典；采样到 key 后要回主字典取 `robj` 才能算 `idle`（[src/redis.c:3518](../src/redis.c#L3518)）。
- **volatile-ttl**：从 `expires` 里随机采样 `maxmemory_samples` 个，直接比较过期时间戳，选最小的（[src/redis.c:3682](../src/redis.c#L3682)）。

`volatile-ttl` 不用淘汰池，因为它比较的是 TTL 绝对值，不需要跨轮保留候选。

#### 7.3 没有 TTL key 时

- 每个 DB 的 `expires` 为空就 `continue`（[src/redis.c:3631](../src/redis.c#L3631)）。
- 所有 DB 都没有可淘汰 key，`keys_freed == 0`，`freeMemoryIfNeeded()` 返回 `REDIS_ERR`（[src/redis.c:3737](../src/redis.c#L3737)）。
- 带 `DENYOOM` 的写命令返回 OOM；读命令继续可用。

这是 `volatile-lru` 的典型风险：如果业务把大部分 key 都设了 TTL，看起来没问题；一旦某个时刻所有带 TTL 的 key 都被删了，而内存又满了，就会突然写不进去。纯缓存场景更推荐 `allkeys-lru`。

### 关键源码

```c
/* src/redis.c:3633-3697（节选） */
/* volatile-random and allkeys-random policy */
if (server.maxmemory_policy == REDIS_MAXMEMORY_ALLKEYS_RANDOM ||
    server.maxmemory_policy == REDIS_MAXMEMORY_VOLATILE_RANDOM)
{
    de = dictGetRandomKey(dict);
    bestkey = dictGetKey(de);
}

/* volatile-lru and allkeys-lru policy */
else if (server.maxmemory_policy == REDIS_MAXMEMORY_ALLKEYS_LRU ||
    server.maxmemory_policy == REDIS_MAXMEMORY_VOLATILE_LRU)
{
    struct evictionPoolEntry *pool = db->eviction_pool;

    while(bestkey == NULL) {
        evictionPoolPopulate(dict, db->dict, db->eviction_pool);
        for (k = REDIS_EVICTION_POOL_SIZE-1; k >= 0; k--) {
            if (pool[k].key == NULL) continue;
            de = dictFind(dict,pool[k].key);
            /* ... */
            if (de) {
                bestkey = dictGetKey(de);
                break;
            } else {
                /* Ghost... */
                continue;
            }
        }
    }
}

/* volatile-ttl */
else if (server.maxmemory_policy == REDIS_MAXMEMORY_VOLATILE_TTL) {
    for (k = 0; k < server.maxmemory_samples; k++) {
        sds thiskey;
        long thisval;

        de = dictGetRandomKey(dict);
        thiskey = dictGetKey(de);
        thisval = (long) dictGetVal(de);

        /* Expire sooner (minor expire unix timestamp) is better
         * candidate for deletion */
        if (bestkey == NULL || thisval < bestval) {
            bestkey = thiskey;
            bestval = thisval;
        }
    }
}
```

### 继续追问

- **“volatile-lru 和 allkeys-lru 怎么选？”** 如果所有数据都可以丢，`allkeys-lru` 最简单；如果一部分是持久数据、一部分是缓存，用 `volatile-lru` 保护没有 TTL 的 key，但要确保始终有足够的 TTL key 可淘汰。
- **“volatile-ttl 是全局最早过期吗？”** 不是，只是在采样的 `maxmemory_samples` 个里选最早过期，仍然是近似。
- **“过期键会不会被优先淘汰？”** 不保证。`volatile-lru` 按空闲时间选，不看 TTL；已过期但还没被主动删除的 key 可能因为 `lru` 较旧被选中，也可能不会。

---

## 18. 从库 maxmemory、过期键与内存口径

### 面试官提问

> 从库会执行 maxmemory 淘汰吗？过期键和淘汰是什么关系？为什么 `INFO memory` 里 `used_memory` 和 RSS 经常对不上？

### 一句话结论

本版本源码里 `freeMemoryIfNeeded()` 不区分主从，**从库也会执行淘汰**，这可能造成从库和主库数据不一致；现代 Redis 用 `replica-ignore-maxmemory` 改变了这个行为。过期键由主库驱动删除，从库等待 `DEL`。`maxmemory` 比较的是分配器统计的 `used_memory`，不是 RSS，所以 RSS 可能因为碎片、COW、分配器 arena 等原因超过 `maxmemory`。

### 源码分析

#### 8.1 从库也会淘汰

[src/redis.c:3561](../src/redis.c#L3561) 的 `freeMemoryIfNeeded()` 全程没有判断 `server.masterhost`。而 `processCommand()` 在 [src/redis.c:2644](../src/redis.c#L2644) 对任何客户端都会调用它。所以在 3.0：

- 从库收到读命令时，也可能因为 `maxmemory` 触发淘汰。
- 从库收到主库的写命令时，同样可能触发淘汰。
- 从库淘汰 key 后只在本机删除，并可能向自己的子从库传播 `DEL`；主库并不知道，主库之后也不会自动补发这个 key。结果就是主从数据出现分歧，直到主库重新写入或全量同步。

现代 Redis 提供 `replica-ignore-maxmemory`（默认 yes），让从库忽略自己的 `maxmemory`，由主库负责淘汰并通过 `DEL` 传播。这是本版本需要特别注意的差异。

#### 8.2 过期键为什么和淘汰纠缠

- 主动过期只在主库执行：`databasesCron()` 里判断 `server.masterhost == NULL` 才调用 `activeExpireCycle()`（[src/redis.c:1227](../src/redis.c#L1227)），`beforeSleep` 的快速过期也一样（[src/redis.c:1575](../src/redis.c#L1575)）。
- 从库不主动删过期键，只等主库的 `DEL`（[src/db.c:1208](../src/db.c#L1208)）。
- `freeMemoryIfNeeded()` 本身不调用 `activeExpireCycle()`，它只按策略淘汰。于是可能出现：

```text
内存已到 maxmemory
但 expires 里还有一批已过期、尚未被主动清理的 key

noeviction：直接 OOM，等下一轮主动过期
volatile-lru：可能淘汰“未过期但空闲久”的 key，也可能选中过期键
allkeys-lru：可能淘汰活 key，过期键要等主动过期
```

所以线上如果看到“明明有很多过期 key，为什么还 OOM/淘汰活 key”，要检查主动过期的 CPU 限额、过期键分布和 `hz` 配置。

#### 8.3 used_memory vs RSS

[src/redis.c:3068](../src/redis.c#L3068) 的 `INFO memory`：

```text
used_memory:          zmalloc_used_memory()      // 分配器统计的字节数
used_memory_rss:      server.resident_set_size   // 操作系统看到的 RSS
mem_fragmentation_ratio: rss / used_memory
```

`maxmemory` 比较的是 `zmalloc_used_memory()`，不是 RSS。差异来源：

- **内存碎片**：分配器保留的空闲页没还给 OS，RSS 大于 used。
- **COW**：fork 期间父子共享页，RSS 统计会包含共享页；父进程写入触发复制后 RSS 可能上涨。
- **分配器 arena / 线程缓存**：jemalloc 的 per-thread cache、arena 元数据。
- **共享库、栈、Lua 等**：不全部计入 `zmalloc_used_memory()`。
- **RSS 可能小于 used**：如果部分内存被 swap 出去，`fragmentation_ratio < 1`。

所以会出现“`used_memory < maxmemory` 但机器 OOM”的情况；监控不能只看 `used_memory`，还要看 `used_memory_rss`、`mem_fragmentation_ratio`、系统内存和 swap。

### 关键源码

```c
/* src/redis.c:1224-1229 */
/* Expire keys by random sampling. Not required for slaves
 * as master will synthesize DELs for us. */
if (server.active_expire_enabled && server.masterhost == NULL)
    activeExpireCycle(ACTIVE_EXPIRE_CYCLE_SLOW);
```

```c
/* src/db.c:1196-1208 */
/* If we are running in the context of a slave, return ASAP:
 * the slave key expiration is controlled by the master that will
 * send us synthesized DEL operations for expired keys.
 *
 * Still we try to return the right information to the caller,
 * that is, 0 if we think the key should be still valid, 1 if
 * we think the key is expired at this time. */
if (server.masterhost != NULL) return now > when;
```

```c
/* src/redis.c:3066-3083 */
info = sdscatprintf(info,
    "# Memory\r\n"
    "used_memory:%zu\r\n"
    "used_memory_human:%s\r\n"
    "used_memory_rss:%zu\r\n"
    "used_memory_peak:%zu\r\n"
    "used_memory_peak_human:%s\r\n"
    "used_memory_lua:%lld\r\n"
    "mem_fragmentation_ratio:%.2f\r\n"
    "mem_allocator:%s\r\n",
    zmalloc_used,
    hmem,
    server.resident_set_size,
    server.stat_peak_memory,
    peak_hmem,
    ((long long)lua_gc(server.lua,LUA_GCCOUNT,0))*1024LL,
    zmalloc_get_fragmentation_ratio(server.resident_set_size),
    ZMALLOC_LIB
    );
```

### 继续追问

- **“从库应该设 maxmemory 吗？”** 本版本如果设了，从库会自己淘汰，可能和主库不一致；更稳妥的是从库不设或设置得比主库大，并监控主从数据一致性。现代版本用 `replica-ignore-maxmemory` 规避。
- **“为什么淘汰不直接删过期键？”** 过期删除和淘汰是两个独立机制：前者按时间、后者按内存压力；`freeMemoryIfNeeded()` 不负责扫描过期字典，避免在命令路径里做不可控的 O(N) 扫描。
- **“`used_memory` 包含 AOF/复制缓冲吗？”** `INFO memory` 里的 `used_memory` 包含；但 `freeMemoryIfNeeded()` 在比较 `maxmemory` 时会手动减掉从库输出缓冲、`aof_buf` 和 rewrite buffer（[src/redis.c:3565](../src/redis.c#L3565)）。这是两套口径，面试时要说清楚。

---

# 第四部分：快问快答与源码附录

## 19. 快问快答

### Q：`CONFIG SET appendonly yes` 时 Redis 做了什么？

`startAppendOnly()` 打开 AOF 文件，触发一次后台 rewrite，状态设为 `REDIS_AOF_WAIT_REWRITE`（[src/aof.c:285](../src/aof.c#L285)）。在 rewrite 完成前，新命令会进 rewrite 差异缓冲；完成后状态切到 `REDIS_AOF_ON`（[src/aof.c:1800](../src/aof.c#L1800)）。如果 rewrite 失败，状态保持等待并安排重试（[src/aof.c:1840](../src/aof.c#L1840)）。所以运行时开 AOF 不是“立刻开始追加”，而是“先做一次全量 rewrite，再开始追加”。

```c
/* src/aof.c:285-315 */
int startAppendOnly(void) {
    server.aof_last_fsync = server.unixtime;
    server.aof_fd = open(server.aof_filename,
        O_WRONLY|O_APPEND|O_CREAT,0644);

    redisAssert(server.aof_state == REDIS_AOF_OFF);

    if (server.aof_fd == -1) {
        redisLog(REDIS_WARNING,
            "Redis needs to enable the AOF but can't open the append only file: %s",
            strerror(errno));
        return REDIS_ERR;
    }

    if (rewriteAppendOnlyFileBackground() == REDIS_ERR) {
        close(server.aof_fd);
        redisLog(REDIS_WARNING,
            "Redis needs to enable the AOF but can't trigger a background AOF rewrite operation. Check the above logs for more info.");
        return REDIS_ERR;
    }

    server.aof_state = REDIS_AOF_WAIT_REWRITE;
    return REDIS_OK;
}
```

### Q：`SHUTDOWN` 时 Redis 怎么保证数据落盘？

`prepareForShutdown()` 会杀掉正在执行的 BGSAVE/BGREWRITEAOF 子进程，避免竞争；AOF 开启时先 `fsync` AOF；如果配置了 save 条件或显式 `SHUTDOWN SAVE`，再同步执行一次 `rdbSave()`（[src/redis.c:2798](../src/redis.c#L2798)）。`SHUTDOWN NOSAVE` 则跳过 RDB 保存。

```c
/* src/redis.c:2798-2842（节选） */
int prepareForShutdown(int flags) {
    int save = flags & REDIS_SHUTDOWN_SAVE;
    int nosave = flags & REDIS_SHUTDOWN_NOSAVE;

    if (server.rdb_child_pid != -1) {
        kill(server.rdb_child_pid,SIGUSR1);
        rdbRemoveTempFile(server.rdb_child_pid);
    }

    if (server.aof_state != REDIS_AOF_OFF) {
        if (server.aof_child_pid != -1) {
            kill(server.aof_child_pid,SIGUSR1);
        }
        aof_fsync(server.aof_fd);
    }

    if ((server.saveparamslen > 0 && !nosave) || save) {
        if (rdbSave(server.rdb_filename) != REDIS_OK) {
            redisLog(REDIS_WARNING,
                "Error trying to save the DB, can't exit.");
            return REDIS_ERR;
        }
    }

    if (server.daemonize) unlink(server.pidfile);

    closeListeningSockets(1);
    return REDIS_OK;
}
```

---

## 20. 源码附录

### A. RDB 保存关键函数

```c
/* src/rdb.c:891-918 */
int rdbSaveKeyValuePair(rio *rdb, robj *key, robj *val,
                        long long expiretime, long long now)
{
    if (expiretime != -1) {
        /* If this key is already expired skip it */
        if (expiretime < now) return 0;

        if (rdbSaveType(rdb,REDIS_RDB_OPCODE_EXPIRETIME_MS) == -1) return -1;
        if (rdbSaveMillisecondTime(rdb,expiretime) == -1) return -1;
    }

    if (rdbSaveObjectType(rdb,val) == -1) return -1;
    if (rdbSaveStringObject(rdb,key) == -1) return -1;
    if (rdbSaveObject(rdb,val) == -1) return -1;

    return 1;
}
```

```c
/* src/rdb.c:113-140 */
int rdbSaveLen(rio *rdb, uint32_t len) {
    unsigned char buf[2];
    size_t nwritten;

    if (len < (1<<6)) {
        /* Save a 6 bit len */
        buf[0] = (len&0xFF)|(REDIS_RDB_6BITLEN<<6);
        if (rdbWriteRaw(rdb,buf,1) == -1) return -1;
        nwritten = 1;
    } else if (len < (1<<14)) {
        /* Save a 14 bit len */
        buf[0] = ((len>>8)&0xFF)|(REDIS_RDB_14BITLEN<<6);
        buf[1] = len&0xFF;
        if (rdbWriteRaw(rdb,buf,2) == -1) return -1;
        nwritten = 2;
    } else {
        /* Save a 32 bit len */
        buf[0] = (REDIS_RDB_32BITLEN<<6);
        if (rdbWriteRaw(rdb,buf,1) == -1) return -1;
        len = htonl(len);
        if (rdbWriteRaw(rdb,&len,4) == -1) return -1;
        nwritten = 1+4;
    }

    return nwritten;
}
```

### B. RDB 加载进度回调

```c
/* src/rdb.c:1597-1612 */
void rdbLoadProgressCallback(rio *r, const void *buf, size_t len) {
    if (server.rdb_checksum)
        rioGenericUpdateChecksum(r, buf, len);
    if (server.loading_process_events_interval_bytes &&
        (r->processed_bytes + len)/server.loading_process_events_interval_bytes >
        r->processed_bytes/server.loading_process_events_interval_bytes)
    {
        updateCachedTime();
        if (server.masterhost && server.repl_state == REDIS_REPL_TRANSFER)
            replicationSendNewlineToMaster();
        loadingProgress(r->processed_bytes);
        processEventsWhileBlocked();
    }
}
```

### C. freeMemoryIfNeeded 核心分段

```c
/* src/redis.c:3561-3603（节选） */
int freeMemoryIfNeeded(void) {
    size_t mem_used, mem_tofree, mem_freed;
    int slaves = listLength(server.slaves);

    mem_used = zmalloc_used_memory();
    if (slaves) {
        /* 减去从库输出缓冲区 */
        /* ... */
    }
    if (server.aof_state != REDIS_AOF_OFF) {
        mem_used -= sdslen(server.aof_buf);
        mem_used -= aofRewriteBufferSize();
    }

    if (mem_used <= server.maxmemory) return REDIS_OK;

    if (server.maxmemory_policy == REDIS_MAXMEMORY_NO_EVICTION)
        return REDIS_ERR;

    mem_tofree = mem_used - server.maxmemory;
    mem_freed = 0;

    while (mem_freed < mem_tofree) {
        int j, k, keys_freed = 0;

        for (j = 0; j < server.dbnum; j++) {
            /* 按策略选 dict、选 bestkey、删除、统计 mem_freed */
            /* ... */
        }

        if (!keys_freed) return REDIS_ERR;
    }

    return REDIS_OK;
}
```

### D. evictionPoolPopulate 采样与入池

```c
/* src/redis.c:3490-3558（节选） */
void evictionPoolPopulate(dict *sampledict, dict *keydict,
                          struct evictionPoolEntry *pool) {
    int j, k, count;
    dictEntry *_samples[EVICTION_SAMPLES_ARRAY_SIZE];
    dictEntry **samples;

    if (server.maxmemory_samples <= EVICTION_SAMPLES_ARRAY_SIZE) {
        samples = _samples;
    } else {
        samples = zmalloc(sizeof(samples[0])*server.maxmemory_samples);
    }

    count = dictGetRandomKeys(sampledict,samples,server.maxmemory_samples);

    for (j = 0; j < count; j++) {
        unsigned long long idle;
        sds key;
        robj *o;
        dictEntry *de;

        de = samples[j];
        key = dictGetKey(de);

        if (sampledict != keydict) de = dictFind(keydict, key);
        o = dictGetVal(de);
        idle = estimateObjectIdleTime(o);

        k = 0;
        while (k < REDIS_EVICTION_POOL_SIZE &&
               pool[k].key &&
               pool[k].idle < idle) k++;

        if (k == 0 && pool[REDIS_EVICTION_POOL_SIZE-1].key != NULL) {
            continue;
        } else if (k < REDIS_EVICTION_POOL_SIZE && pool[k].key == NULL) {
            /* Inserting into empty position. */
        } else {
            if (pool[REDIS_EVICTION_POOL_SIZE-1].key == NULL) {
                memmove(pool+k+1,pool+k,
                    sizeof(pool[0])*(REDIS_EVICTION_POOL_SIZE-k-1));
            } else {
                k--;
                sdsfree(pool[0].key);
                memmove(pool,pool+1,sizeof(pool[0])*k);
            }
        }

        pool[k].key = sdsdup(key);
        pool[k].idle = idle;
    }

    if (samples != _samples) zfree(samples);
}
```

### E. LRU 空闲时间估计

```c
/* src/object.c:1009-1017 */
unsigned long long estimateObjectIdleTime(robj *o) {
    unsigned long long lruclock = LRU_CLOCK();
    if (lruclock >= o->lru) {
        return (lruclock - o->lru) * REDIS_LRU_CLOCK_RESOLUTION;
    } else {
        return (lruclock + (REDIS_LRU_CLOCK_MAX - o->lru)) *
                    REDIS_LRU_CLOCK_RESOLUTION;
    }
}
```

---

# 第五部分：易错点清单

## 21. 易错点清单

1. **RDB 保存时跳过已过期键；从库加载 RDB 时不跳过**，因为主库会负责发 `DEL`。
2. **BGSAVE 成功才扣 `dirty`，失败不扣**；失败后 `stop-writes-on-bgsave-error` 会让主库拒绝写。
3. **AOF 空文件启动为空数据集；命令中间截断直接 `exit(1)`；命令边界截断可正常加载**。本版本没有 `aof-load-truncated`。
4. **AOF rewrite 差异缓冲是 10MB block 链表**，不是一个大 buffer；父进程在子进程完成后把差异追加到临时文件，再 `rename`。
5. **rewrite buffer 不计入 `freeMemoryIfNeeded()` 的 `mem_used`**，所以它涨到几 GB 也不会触发淘汰，但可能把 RSS 打爆。
6. **读命令也会触发淘汰**，因为 `freeMemoryIfNeeded()` 在命令执行前无条件调用；只有 `DENYOOM` 写命令会返回 OOM。
7. **淘汰也会传播 `DEL`**，不是“只在本地删”。
8. **近似 LRU 默认采样 5 个，淘汰池 16 个**；小字典可能退化成精确 LRU。
9. **3.0 从库也会执行 maxmemory 淘汰**，现代版本用 `replica-ignore-maxmemory` 规避。
10. **`maxmemory` 比较的是 `used_memory`，不是 RSS**；`mem_fragmentation_ratio` 高说明碎片或 COW，机器仍可能 OOM。
11. **`volatile-*` 没有任何带 TTL 的 key 时不会 fallback 到 allkeys**，直接返回错误，写命令 OOM。
12. **`freeMemoryIfNeeded()` 不主动调用 `activeExpireCycle()`**，过期删除和内存淘汰是两套机制。

---



### 核心机制补充易错点

- **单线程 ≠ 只有一个线程**：RDB/AOF fork、bio fsync、6.0 I/O 线程都不在主命令路径上。
- **dict rehash 新 key 写入 ht[1]**：保证 ht[0] 只减不增；查找要查两张表。
- **zset 同分按 member 字典序**：保证 AOF/复制顺序确定。
- **从库过期键不主动删**：读路径在 3.0 可能返回逻辑过期值。
- **事务运行时错误不回滚**：只有入队错误会让 EXEC 整体放弃。
- **WATCH 依赖 signalModifiedKey**：本版本自然过期路径没有调用它，旧版本存在盲区。
- **Cluster MOVED 是永久重定向，ASK 是迁移期临时重定向**，ASK 后要发 ASKING。
- **分布式锁解锁要用 Lua 比较 value 后删除**，不能直接 DEL。


---

# 第六部分：版本差异总表

## 22. 版本差异总表

| 主题 | 本仓库 3.0 RC | 现代 Redis |
|---|---|---|
| 命令执行 | 单线程 | 6.0 I/O 多线程，命令执行仍单线程 |
| 字符串编码 | embstr 39；SDS `int len/free` | 3.2 embstr 44；5.0 SDS flags/varint header |
| list 编码 | ziplist / linkedlist | 3.2 quicklist；7.x listpack |
| hash/zset 小对象 | ziplist | 7.0 listpack |
| 过期键从库读 | 可能返回逻辑过期值 | 后续版本对只读客户端隐藏 |
| 淘汰策略 | 6 种，无 LFU | 4.0 LFU/lazyfree；5.0 replica-ignore-maxmemory |
| RDB | 单文件 v6 | 兼容旧版本，新增类型/编码 |
| AOF | 单文件；无 aof-load-truncated | 4.0 RDB preamble；7.0 多部分；支持截断容忍 |
| 复制 | PSYNC | 4.0 PSYNC2 |
| Cluster | 16384 槽；redis-trib.rb | 槽数不变；redis-cli --cluster |
| 事务 | 无回滚 | 仍然无回滚 |
| Lua | 复制 EVAL 本身，要求确定性 | 后续版本引入 effects replication |

> 注：版本差异只列与本篇主题相关的部分，不追求穷举。
