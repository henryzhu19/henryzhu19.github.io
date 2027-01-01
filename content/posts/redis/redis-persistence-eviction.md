---
title: "Redis 持久化与内存淘汰：源码级面试题整理"
date: 2026-12-02T21:53:13+08:00
lastmod: 2026-12-02T21:53:13+08:00
draft: false
categories: ["Redis"]
tags: ["Redis", "持久化", "内存淘汰", "面试"]
order: 3
ShowToc: false
---
> 源码仓库：`D:\Redis\redis-3.0-annotated`
>
> 版本说明：仓库名是 `redis-3.0-annotated`，但 [src/version.h](../src/version.h#L1) 标注为 `2.9.11`，属于 Redis 3.0 的 unstable/RC 源码线。本文所有行号以当前仓库为准；涉及现代 Redis 的行为差异，在文末统一列出。
>
> 源码摘录说明：为控制篇幅，长函数只保留主流程，省略处用 `/* ... */` 标记；完整代码请按行号查看对应文件。

---

## 目录

- [0. 阅读说明](#0-阅读说明)
- [1. RDB 文件为什么小、加载快？](#1-rdb-文件为什么小加载快)
- [2. BGSAVE 失败或被 kill 后怎么处理？](#2-bgsave-失败或被-kill-后怎么处理)
- [3. AOF 加载怎么重放？截断或损坏怎么办？](#3-aof-加载怎么重放截断或损坏怎么办)
- [4. AOF rewrite 差异缓冲为什么用 10MB block 链表？](#4-aof-rewrite-差异缓冲为什么用-10mb-block-链表)
- [5. freeMemoryIfNeeded 的完整淘汰循环](#5-freememoryifneeded-的完整淘汰循环)
- [6. 近似 LRU、淘汰池与 LRU 时钟回绕](#6-近似-lru淘汰池与-lru-时钟回绕)
- [7. volatile-lru / volatile-ttl / volatile-random 的区别](#7-volatile-lru--volatile-ttl--volatile-random-的区别)
- [8. 从库 maxmemory、过期键与内存口径](#8-从库-maxmemory过期键与内存口径)
- [9. 快问快答](#9-快问快答)
- [10. 源码附录](#10-源码附录)
- [11. 易错点清单](#11-易错点清单)
- [12. 版本差异表](#12-版本差异表)

---

## 0. 阅读说明

### 0.1 答题模板

面试回答源码题，建议按四步走：

1. **先给结论**：一句话说清机制和取舍。
2. **再讲关键路径**：数据结构 → 触发条件 → 执行流程 → 正确性保证。
3. **补边界**：主从、fork/COW、过期、磁盘故障、内存统计口径。
4. **落到线上**：看什么指标、怎么排查、参数怎么配。

### 0.2 源码索引

| 主题 | 关键文件 | 关键函数 / 行号 |
|---|---|---|
| RDB 保存 | [src/rdb.c](../src/rdb.c#L926) | `rdbSave()` 926、`rdbSaveKeyValuePair()` 891、`rdbSaveRawString()` 401 |
| RDB 加载 | [src/rdb.c](../src/rdb.c#L1617) | `rdbLoad()` 1617、`rdbLoadProgressCallback()` 1597 |
| BGSAVE 完成 | [src/rdb.c](../src/rdb.c#L1808) | `backgroundSaveDoneHandler()` 1808 |
| BGSAVE 触发 | [src/redis.c](../src/redis.c#L1467) | `serverCron()` 保存条件 1467 |
| AOF 加载 | [src/aof.c](../src/aof.c#L835) | `loadAppendOnlyFile()` 835 |
| AOF 运行时开关 | [src/aof.c](../src/aof.c#L285) | `startAppendOnly()` 285、`stopAppendOnly()` 234 |
| AOF rewrite | [src/aof.c](../src/aof.c#L1510) | `rewriteAppendOnlyFileBackground()` 1510、`backgroundRewriteDoneHandler()` 1644 |
| AOF 差异缓冲 | [src/aof.c](../src/aof.c#L70) | `AOF_RW_BUF_BLOCK_SIZE` 70、`aofRewriteBufferAppend()` 127 |
| 内存淘汰 | [src/redis.c](../src/redis.c#L3561) | `freeMemoryIfNeeded()` 3561 |
| 淘汰池 | [src/redis.c](../src/redis.c#L3490) | `evictionPoolPopulate()` 3490 |
| LRU 空闲时间 | [src/object.c](../src/object.c#L1009) | `estimateObjectIdleTime()` 1009 |
| 随机采样 | [src/dict.c](../src/dict.c#L1117) | `dictGetRandomKeys()` 1117 |
| maxmemory 检查 | [src/redis.c](../src/redis.c#L2644) | `processCommand()` 2644 |
| 过期键 | [src/db.c](../src/db.c#L1176) | `expireIfNeeded()` 1176 |
| 主动过期 | [src/redis.c](../src/redis.c#L857) | `activeExpireCycle()` 857 |

---

## 1. RDB 文件为什么小、加载快？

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

## 2. BGSAVE 失败或被 kill 后怎么处理？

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

## 3. AOF 加载怎么重放？截断或损坏怎么办？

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

## 4. AOF rewrite 差异缓冲为什么用 10MB block 链表？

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

## 5. freeMemoryIfNeeded 的完整淘汰循环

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

## 6. 近似 LRU、淘汰池与 LRU 时钟回绕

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

## 7. volatile-lru / volatile-ttl / volatile-random 的区别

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

## 8. 从库 maxmemory、过期键与内存口径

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

## 9. 快问快答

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

## 10. 源码附录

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

## 11. 易错点清单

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

## 12. 版本差异表

| 主题 | 本仓库 3.0 RC | 现代 Redis |
|---|---|---|
| RDB 版本 | `REDIS_RDB_VERSION 6` | 7.x 仍兼容旧版本，新增类型/编码 |
| 列表编码 | ziplist / linkedlist | 3.2 起 quicklist；7.x 用 listpack 替代 ziplist |
| hash/zset 小对象 | ziplist | 7.0 起 listpack |
| AOF 文件 | 单文件 | 4.0 支持 RDB preamble；7.0 多部分 AOF |
| AOF 截断 | 无 `aof-load-truncated`，损坏直接退出 | 可配置忽略尾部截断 |
| AOF rewrite 缓冲区 | 10MB block 链表 | 机制类似，细节有调整 |
| 从库 maxmemory | 从库也执行淘汰 | `replica-ignore-maxmemory` 默认 yes |
| 淘汰策略 | 6 种，无 LFU | 4.0 增加 LFU、lazyfree |
| LRU 精度 | 采样 + 16 槽淘汰池 | 机制类似，LFU 有计数器衰减 |
| 持久化子进程 | fork + COW | 机制不变，增加 diskless sync 等优化 |
| `SHUTDOWN` | 杀子进程 + fsync AOF + 可选 RDB | 机制类似，增加更多安全检查 |

> 注：版本差异只列与本篇主题相关的部分，不追求穷举。
