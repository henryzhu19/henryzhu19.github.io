---
title: "Kafka 3.7.0 高吞吐 I/O 源码剖析"
date: 2026-11-22T00:03:58+08:00
lastmod: 2026-11-22T00:03:58+08:00
draft: false
categories: ["Kafka"]
tags: ["Kafka", "高吞吐", "源码"]
series: ["Kafka 3.7.0 源码剖析"]
order: 3
---
> 顺序 IO · Page Cache · 零拷贝 · 批量压缩
>
> 源码基线：Apache Kafka 3.7.0。文中路径均相对于仓库根目录，行号以当前源码为准。

---

## 0. 结论先行

Kafka 的高吞吐不是靠某一种“黑科技”，而是四个机制叠加的结果：

| 机制 | 核心代码落点 | 解决的问题 |
|---|---|---|
| 顺序 IO | `UnifiedLog.append` → `LogSegment.append` → `FileRecords.append` | 把随机写变成追加写，规避磁盘寻道 |
| Page Cache | `FileChannel` 位置读写 + 索引 `mmap` | 不维护 JVM 堆缓存，避免 GC 与双份内存 |
| 零拷贝 | `FetchResponse` → `SendBuilder` → `FileRecords.writeTo` → `sendfile` | 读取日志后直接发往 socket，减少用户态拷贝 |
| 批量压缩 | `RecordAccumulator` / `ProducerBatch` / `MemoryRecordsBuilder` | 减少请求次数、提高压缩率、摊薄协议开销 |

一条消息的完整路径可以概括为：

```text
Producer
  RecordAccumulator（按分区攒批，batch.size / linger.ms）
    └─ MemoryRecordsBuilder（按压缩算法写 RecordBatch）
         └─ Sender ── ProduceRequest ──► Broker

Broker 写入
  SocketServer → KafkaApis → ReplicaManager → UnifiedLog.append（分区锁串行）
    └─ LogSegment.append → FileRecords.append → FileChannel.write
         └─ 数据进入 OS Page Cache；按策略 fsync

Broker 读取
  LogSegment.read → offsetIndex.lookup → FileRecords.slice（零拷贝视图）
    └─ FetchResponse → SendBuilder → FileRecords.toSend
         └─ FileRecords.writeTo → TransferableChannel.transferFrom
              └─ Plaintext 走 FileChannel.transferTo（Linux sendfile）

Consumer
  收到压缩的 RecordBatch → 客户端解压 → 业务处理
```

---

## 1. 顺序 IO：写入和读取都沿文件尾部推进

### 1.1 写入调用链

入口在 [UnifiedLog.scala:762](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L762)：

```scala
private def append(records: MemoryRecords, ...): LogAppendInfo = {
  maybeFlushMetadataFile()
  val appendInfo = analyzeAndValidateRecords(records, ...)
  ...
  lock synchronized {                              // 同一分区串行追加
    val segment = maybeRoll(validRecords.sizeInBytes, appendInfo)
    ...
    localLog.append(appendInfo.lastOffset, appendInfo.maxTimestamp,
                    appendInfo.offsetOfMaxTimestamp, validRecords)
    ...
    if (localLog.unflushedMessages >= config.flushInterval) flush(false)
  }
}
```

关键点：

- `lock synchronized` 保证**一个分区同时只有一个写入者**，天然避免并发写同一文件。
- `maybeRoll` 判断是否需要滚动新 segment，之后的写入总是落在 active segment 的末尾。
- 写入完成后更新 LEO（log end offset），并按 `flush` 策略决定是否 `fsync`。

继续往下：

[LocalLog.scala:409](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/LocalLog.scala#L409)

```scala
private[log] def append(lastOffset: Long, largestTimestamp: Long,
                        shallowOffsetOfMaxTimestamp: Long,
                        records: MemoryRecords): Unit = {
  segments.activeSegment.append(lastOffset, largestTimestamp,
                                 shallowOffsetOfMaxTimestamp, records)
  updateLogEndOffset(lastOffset + 1)
}
```

[LogSegment.java:245](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java#L245)

```java
public void append(long largestOffset, long largestTimestampMs,
                   long shallowOffsetOfMaxTimestamp, MemoryRecords records)
        throws IOException {
    if (records.sizeInBytes() > 0) {
        int physicalPosition = log.sizeInBytes();
        ...
        long appendedBytes = log.append(records);          // 追加到 .log 文件末尾
        ...
        if (bytesSinceLastIndexEntry > indexIntervalBytes) {
            offsetIndex().append(largestOffset, physicalPosition);  // 稀疏索引
            timeIndex().maybeAppend(maxTimestampSoFar(), offsetOfMaxTimestampSoFar());
            bytesSinceLastIndexEntry = 0;
        }
        bytesSinceLastIndexEntry += records.sizeInBytes();
    }
}
```

[FileRecords.java:183](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L183)

```java
public int append(MemoryRecords records) throws IOException {
    if (records.sizeInBytes() > Integer.MAX_VALUE - size.get())
        throw new IllegalArgumentException(...);

    int written = records.writeFullyTo(channel);
    size.getAndAdd(written);
    return written;
}
```

`FileRecords` 在构造时就把文件指针放到末尾：

[FileRecords.java:82](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L82)

```java
// set the file position to the last byte in the file
channel.position(limit);
```

真正写文件的是 [MemoryRecords.java:86](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/MemoryRecords.java#L86)：

```java
public int writeFullyTo(GatheringByteChannel channel) throws IOException {
    buffer.mark();
    int written = 0;
    while (written < sizeInBytes())
        written += channel.write(buffer);
    buffer.reset();
    return written;
}
```

### 1.2 为什么是“顺序”的

1. **只追加、不原地更新**：消息写入后不可变，删除通过 segment 文件整体删除或 compaction 完成。
2. **单分区单写者**：`UnifiedLog.append` 的分区锁把并发写串行化，文件指针单调向前。
3. **segment 滚动**：active segment 写满（`segment.bytes`）或超时（`segment.ms`）后新建文件，旧文件只读。
4. **索引也是追加**：offset index / time index 只追加稀疏条目，不修改历史条目。
5. **批量写**：一次 `channel.write` 写入整个 RecordBatch，减少系统调用。

> 注意：多个分区会同时写各自的文件，磁盘层面仍可能交错；但**每个日志文件内部是纯顺序追加**，这是 Kafka 相对随机写的核心优势。

### 1.3 读取同样沿日志顺序推进

消费者 fetch 时，先从 segment 的稀疏索引定位物理位置，再返回一段连续文件区间：

[LogSegment.java:430](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java#L430)

```java
public FetchDataInfo read(long startOffset, int maxSize, long maxPosition,
                          boolean minOneMessage) throws IOException {
    LogOffsetPosition startOffsetAndSize = translateOffset(startOffset);

    int startPosition = startOffsetAndSize.position;
    ...
    int fetchSize = Math.min((int) (maxPosition - startPosition), adjustedMaxSize);
    return new FetchDataInfo(offsetMetadata, log.slice(startPosition, fetchSize), ...);
}
```

`translateOffset` 内部通过 [LogSegment.java:394](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java#L394) 的 `offsetIndex().lookup(offset)` 找到最近的索引项，再向前扫描少量 batch。

`FileRecords.slice` 返回的是**文件视图**，不复制数据：

[FileRecords.java:136](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L136)

```java
public FileRecords slice(int position, int size) throws IOException {
    int availableBytes = availableBytes(position, size);
    int startPosition = this.start + position;
    return new FileRecords(file, channel, startPosition,
                           startPosition + availableBytes, true);
}
```

消费端每次 fetch 得到的是从 `fetchOffset` 开始的一段连续日志，因此读盘模式也是顺序扫描。OS 的 read-ahead 会进一步预取后续数据。

### 1.4 相关参数

| 参数 | 默认值 | 作用 |
|---|---|---|
| `log.segment.bytes` | 1 GiB | 单个日志段大小 |
| `log.segment.ms` | 7 天 | 日志段最长存活时间，触发滚动 |
| `log.index.interval.bytes` | 4096 | 每写入多少字节增加一个索引项 |
| `log.index.size.max.bytes` | 10 MiB | 单个索引文件最大大小 |
| `log.flush.interval.messages` | `Long.MAX_VALUE` | 每多少条消息触发一次 fsync |
| `log.flush.interval.ms` | `Long.MAX_VALUE` | 最长多久触发一次 fsync |

默认值见 [LogConfig.java:158](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L158) 与 [LogConfig.java:167](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L167)。

---

## 2. Page Cache：日志数据不放在 JVM 堆里

### 2.1 官方设计说明

Kafka 设计文档对 page cache 有明确解释：

- [docs/design.html:49](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/design.html#L49)：进程内缓存会和 OS page cache 重复，等于把数据存两份。
- [docs/design.html:57](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/design.html#L57)：依赖 page cache 可以自动利用所有空闲内存，且不受 GC 影响。
- [docs/design.html:65](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/design.html#L65)：写入文件时并不一定立刻落盘，本质上只是写进内核 page cache。

### 2.2 代码层面的体现

**（1）日志读写直接走 FileChannel，不在堆内缓存消息体**

`FileRecords` 只持有文件与 channel 的引用，读取时按位置读：

[FileRecords.java:119](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L119)

```java
public void readInto(ByteBuffer buffer, int position) throws IOException {
    Utils.readFully(channel, buffer, position + this.start);
}
```

数据是否命中缓存由 OS 决定，Kafka 不维护自己的 LRU。

**（2）flush 语义是 fsync，而不是“写文件”**

[FileRecords.java:196](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L196)

```java
public void flush() throws IOException {
    channel.force(true);
}
```

`channel.force(true)` 对应 `fsync`。默认 `log.flush.interval.messages/ms` 都是 `Long.MAX_VALUE`，意味着 Kafka 默认**不主动 fsync**，交给 OS 的脏页回写策略。相关说明见 [docs/ops.html:1362](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/ops.html#L1362)。

**（3）索引文件使用 mmap，同样走 page cache**

[AbstractIndex.java:60](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/AbstractIndex.java#L60) 持有 `MappedByteBuffer`，源码注释直接说明了设计意图：

[AbstractIndex.java:328](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/AbstractIndex.java#L328)

```java
/*
 * Kafka mmaps index files into memory, and all the read / write operations of the index is through OS page cache. This
 * avoids blocked disk I/O in most cases.
 *
 * ... Kafka always appends to the end of the index file, and almost all the index lookups ... are very close
 * to the end of the index. So, the LRU cache replacement policy should work very well with Kafka's index access pattern.
 */
```

索引项追加在文件尾部，因此 LRU 淘汰策略与访问模式高度匹配。

### 2.3  Durability 的正确理解

这是最容易误解的点：

- **`acks=all` 的保证来自副本复制，不是本地 fsync**。Leader 等到 ISR 中副本都追加成功（进入各自的 page cache/日志尾部）就返回。
- 默认没有 `fsync`，因此整机断电、且所有副本同时掉电时，仍可能丢最后一段数据。
- 如果业务要求“单机掉电不丢”，需要显式配置 `log.flush.interval.messages` / `log.flush.interval.ms`，但会牺牲吞吐。
- 更常见的做法是：**依赖多副本 + 机架感知**，而不是依赖每一条消息 fsync。

### 2.4 调优建议

- 不要把机器内存几乎全部分配给 JVM 堆；应给 OS page cache 留足空间。
- 索引 mmap 也占用 page cache，分区/segment 很多时更明显。
- 避免把 `log.flush.interval.*` 设置得过小，否则会把顺序写退化成频繁 fsync。
- 关注 Linux 脏页参数（`vm.dirty_ratio`、`vm.dirty_background_ratio`）；脏页回写跟不上时，写入会被内核阻塞。

---

## 3. 零拷贝：从 page cache 直接送到 socket

### 3.1 传统路径 vs sendfile

Kafka 设计文档 [docs/design.html:110](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/design.html#L110) 给出了对比。

传统“文件 → socket”路径：

```text
1. 磁盘 → page cache（内核态）
2. page cache → 用户态 buffer
3. 用户态 buffer → socket buffer（内核态）
4. socket buffer → NIC buffer
```

共 4 次拷贝、2 次系统调用（`read` + `write`）。

使用 `sendfile` 后，数据不再经过用户态：

```text
page cache ──► socket buffer ──► NIC
```

只剩最后一次到网卡的拷贝。对应到 Java 就是 `FileChannel.transferTo()`。

Kafka 的额外优势是：**生产、存储、消费使用同一套二进制格式**，日志文件里的字节可以原样发给消费者，不需要 broker 反序列化再序列化。

### 3.2 源码调用链

**Step 1：Fetch 响应里放入日志记录（可能是 FileRecords）**

[KafkaApis.scala:896](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L896)

```scala
val partitionData = new FetchResponseData.PartitionData()
  ...
  .setRecords(data.records)      // data.records 可能直接是 FileRecords
```

**Step 2：响应序列化时识别零拷贝字段**

[AbstractResponse.java:42](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/requests/AbstractResponse.java#L42)

```java
public final Send toSend(ResponseHeader header, short version) {
    return SendBuilder.buildResponseSend(header, data(), version);
}
```

[SendBuilder.java:137](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/protocol/SendBuilder.java#L137)

```java
public void writeRecords(BaseRecords records) {
    if (records instanceof MemoryRecords) {
        flushPendingBuffer();
        addBuffer(((MemoryRecords) records).buffer());
    } else if (records instanceof UnalignedMemoryRecords) {
        flushPendingBuffer();
        addBuffer(((UnalignedMemoryRecords) records).buffer());
    } else {
        flushPendingSend();
        addSend(records.toSend());          // FileRecords 走这里
    }
}
```

`SendBuilder` 的设计目标写在类注释里：不为零拷贝字段分配新空间，只保留底层引用。

**Step 3：FileRecords 变成可传输的 Send**

[AbstractRecords.java:69](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/AbstractRecords.java#L69)

```java
@Override
public DefaultRecordsSend<Records> toSend() {
    return new DefaultRecordsSend<>(this);
}
```

[DefaultRecordsSend.java:33](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/DefaultRecordsSend.java#L33)

```java
protected int writeTo(TransferableChannel channel, int previouslyWritten, int remaining)
        throws IOException {
    return records().writeTo(channel, previouslyWritten, remaining);
}
```

**Step 4：真正执行零拷贝**

[FileRecords.java:294](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L294)

```java
public int writeTo(TransferableChannel destChannel, int offset, int length)
        throws IOException {
    ...
    long position = start + offset;
    int count = Math.min(length, oldSize - offset);
    return (int) destChannel.transferFrom(channel, position, count);
}
```

`TransferableChannel` 的接口说明明确了目的：

[TransferableChannel.java:29](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/TransferableChannel.java#L29)

```java
/**
 * ...
 * efficient zero copy transfers are the main reasons for the additional methods.
 */
public interface TransferableChannel extends GatheringByteChannel {
    boolean hasPendingWrites();
    long transferFrom(FileChannel fileChannel, long position, long count) throws IOException;
}
```

**Step 5：Plaintext 走 sendfile**

[PlaintextTransportLayer.java:214](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/PlaintextTransportLayer.java#L214)

```java
@Override
public long transferFrom(FileChannel fileChannel, long position, long count)
        throws IOException {
    return fileChannel.transferTo(position, count, socketChannel);
}
```

在 Linux 上，JDK 的 `FileChannel.transferTo` 会对 socket channel 走 `sendfile` 快路径。

**Step 6：网络层触发写**

[KafkaChannel.java:425](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/KafkaChannel.java#L425)

```java
public long write() throws IOException {
    ...
    return send.writeTo(transportLayer);
}
```

完整链路：

```text
KafkaApis.handleFetchRequest
  → FetchResponse (records = FileRecords)
  → AbstractResponse.toSend
  → SendBuilder.writeRecords
  → AbstractRecords.toSend
  → DefaultRecordsSend.writeTo
  → FileRecords.writeTo
  → TransferableChannel.transferFrom
  → PlaintextTransportLayer.transferFrom
  → FileChannel.transferTo
  → Linux sendfile
```

### 3.3 零拷贝生效的条件

| 条件 | 说明 |
|---|---|
| 使用未加密传输（PLAINTEXT / SASL_PLAINTEXT） | SSL / SASL_SSL 需要用户态加密，无法直接 `sendfile` |
| 数据来自本地日志的 `FileRecords` | 若发生 down-conversion，会变成 `MemoryRecords`，退化为普通写 |
| 响应直接发送，未被 envelope 包裹 | 请求转发/Envelope 会先把 payload 序列化成字节 |
| 消费者 fetch 的区间在日志中连续 | 返回的是 `FileRecords.slice` 视图 |

### 3.4 SSL 场景：无法零拷贝，但仍有优化

[SslTransportLayer.java:993](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/SslTransportLayer.java#L993)

```java
@Override
public long transferFrom(FileChannel fileChannel, long position, long count)
        throws IOException {
    ...
    int transferSize = 32768;
    // Allocate a direct buffer to avoid one heap to heap buffer copy.
    // SSLEngine copies the source buffer (fileChannelBuffer) to the destination buffer (netWriteBuffer)
    // and then encrypts in-place.
    fileChannelBuffer = ByteBuffer.allocateDirect(transferSize);
    ...
    while (totalBytesWritten < totalBytesToWrite) {
        ...
        int bytesRead = fileChannel.read(fileChannelBuffer, pos);
        ...
        int networkBytesWritten = write(fileChannelBuffer);
        ...
    }
}
```

SSL 必须把数据读入用户态交给 `SSLEngine` 加密，因此零拷贝失效。Kafka 用 32 KiB 的 direct buffer 减少堆内外拷贝，并保证一次读取的数据量适中。

### 3.5 如何验证

- 在 Linux 上对 broker 进程执行 `strace -e sendfile -p <pid>`，可以观察 fetch 响应是否走 `sendfile`。
- 消费端追平时，`iostat` / `iostat -x` 可能几乎看不到读盘，因为数据直接来自 page cache。
- 如果换成 SSL listener，`sendfile` 调用会消失，CPU 消耗上升。

---

## 4. 批量压缩：一次发送一个 RecordBatch

### 4.1 Producer 端攒批

生产者不是“一条消息一次请求”，而是按分区维护待发送批次：

[RecordAccumulator.java:68](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L68)

```java
public class RecordAccumulator {
    private final int batchSize;
    private final int lingerMs;
    ...
}
```

`append` 的核心逻辑见 [RecordAccumulator.java:284](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L284)：

1. 找到该分区的 `Deque<ProducerBatch>`。
2. 尝试追加到最后一个 batch；满了就分配新 buffer。
3. buffer 大小取 `max(batch.size, 单条消息估算大小)`，保证超大消息也能发送。
4. 用 `MemoryRecordsBuilder` 创建新批次。

[RecordAccumulator.java:410](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L410)

```java
MemoryRecordsBuilder recordsBuilder = recordsBuilder(buffer, apiVersions.maxUsableProduceMagic());
ProducerBatch batch = new ProducerBatch(new TopicPartition(topic, partition), recordsBuilder, nowMs);
```

[RecordAccumulator.java:425](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L425)

```java
private MemoryRecordsBuilder recordsBuilder(ByteBuffer buffer, byte maxUsableMagic) {
    ...
    return MemoryRecords.builder(buffer, maxUsableMagic, compression, TimestampType.CREATE_TIME, 0L);
}
```

批次何时可发送？满足任一条件即可（见 [RecordAccumulator.java:780](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L780) 的注释）：

- batch 已满（`batch.isFull()`）；
- 已等待 `linger.ms`；
- 内存耗尽或 producer 关闭。

`batch.size` 是**单个批次的写入上限**：buffer 初始按 `batch.size` 分配，但满批判断使用的是按压缩率估算的字节数，而不是原始未压缩字节。估算逻辑在 [MemoryRecordsBuilder.java:784](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/MemoryRecordsBuilder.java#L784)，满批判断在 [MemoryRecordsBuilder.java:841](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/MemoryRecordsBuilder.java#L841)：

```java
public boolean isFull() {
    // note that the write limit is respected only after the first record is added ...
    return appendStream == CLOSED_STREAM ||
           (this.numRecords > 0 && this.writeLimit <= estimatedBytesWritten());
}
```

### 4.2 压缩在 Builder 内部完成

[MemoryRecordsBuilder.java:140](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/MemoryRecordsBuilder.java#L140)

```java
this.appendStream = new DataOutputStream(
    compressionType.wrapForOutput(this.bufferStream, magic));
```

也就是说，record 追加时直接写入压缩流；批次关闭时再回填 batch header：

[MemoryRecordsBuilder.java:340](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/MemoryRecordsBuilder.java#L340)

```java
public void close() {
    ...
    this.actualCompressionRatio = (float) writeDefaultBatchHeader() / this.uncompressedRecordsSizeInBytes;
}
```

压缩算法的枚举定义在 [CompressionType.java:39](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/CompressionType.java#L39)：

| 类型 | ID | 实现 | 特点 |
|---|---|---|---|
| `none` | 0 | 不压缩 | 最低 CPU |
| `gzip` | 1 | JDK GZIP | 兼容性最好，较慢 |
| `snappy` | 2 | Snappy | 速度快，压缩率中等 |
| `lz4` | 3 | Kafka LZ4 | 低延迟、解压快 |
| `zstd` | 4 | Zstd | 压缩率高，CPU 开销较高 |

### 4.3 Broker 端：默认不重新压缩

Topic 的 `compression.type` 默认是 `producer`：

[LogConfig.java:175](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L175)

```java
public static final String DEFAULT_COMPRESSION_TYPE = BrokerCompressionType.PRODUCER.name;
```

含义见 [KafkaConfig.scala:1087](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L1087)：

> `producer` 表示保留 producer 设置的原始压缩算法。

Broker 在追加时决定目标压缩类型：

[UnifiedLog.scala:792](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L792)

```scala
val targetCompression = BrokerCompressionType
  .forName(config.compressionType)
  .targetCompressionType(appendInfo.sourceCompression)
```

随后交给 `LogValidator`：

[LogValidator.java:154](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogValidator.java#L154)

```java
public ValidationResult validateMessagesAndAssignOffsets(...) {
    if (sourceCompression == CompressionType.NONE && targetCompression == CompressionType.NONE) {
        ...
    } else
        return validateMessagesAndAssignOffsetsCompressed(...);
}
```

压缩分支的关键优化在 [LogValidator.java:327](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogValidator.java#L327)：

```java
// No in place assignment situation 1
boolean inPlaceAssignment = sourceCompression == targetCompression;
```

代码注释列出了必须“重建批次”的三种情况（见 [LogValidator.java:314](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogValidator.java#L314)）：

1. 源压缩算法与目标压缩算法不同；
2. 目标 magic 与批次 magic 不同（需要格式转换）；
3. 目标 magic 为 v0，需要重新分配绝对 offset。

否则可以**原地修改 batch header 中的 offset/时间戳，压缩 payload 完全不动**，避免昂贵的解压/再压缩。

### 4.4 Consumer 端解压

broker 通常不反序列化消息体：

- 日志文件中的 RecordBatch 直接通过 fetch 返回（零拷贝）；
- 压缩数据由 **consumer 客户端解压**；
- 只有需要 down-conversion（旧版本客户端要求更低 magic）时，broker 才在 [KafkaApis.scala:816](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L816) 附近走转换逻辑，此时会解压/重压缩，零拷贝也随之失效。

### 4.5 参数与选型

| 参数 | 默认值 | 说明 |
|---|---|---|
| `batch.size` | 16384 | 单分区批次大小上限（按估算压缩后字节判断，buffer 初始容量为该值）；0 表示关闭攒批 |
| `linger.ms` | 0 | 为等待更多消息而引入的延迟 |
| `buffer.memory` | 32 MiB | Producer 端攒批总内存 |
| `compression.type` | `none`（Producer）/ `producer`（Topic） | 压缩算法 |

默认值见 [ProducerConfig.java:356](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L356) 到 [ProducerConfig.java:369](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L369)。

选型建议：

- **低延迟优先**：`lz4`，`linger.ms=0`，较小 `batch.size`。
- **高吞吐优先**：`zstd` 或 `lz4`，`linger.ms=5~20`，`batch.size` 64 KiB~256 KiB。
- **CPU 敏感**：`snappy` 或 `lz4`。
- **避免 broker 重压缩**：Topic 保持 `compression.type=producer`，让生产端决定算法。

---

## 5. 四种机制的协同：一条消息的完整旅程

1. **Producer 攒批**：消息进入 `RecordAccumulator` 中对应分区的 `ProducerBatch`。
2. **Producer 压缩**：`MemoryRecordsBuilder` 把 record 写入压缩流，形成压缩的 RecordBatch。
3. **批量发送**：`Sender` 把多个分区的 batch 合并进一个 `ProduceRequest`。
4. **Broker 接收**：`SocketServer` → `RequestChannel` → `KafkaApis`。
5. **校验与 offset 分配**：`LogValidator` 校验批次；若压缩算法一致则原地分配 offset。
6. **顺序追加**：`UnifiedLog.append` 持分区锁，`LogSegment.append` 追加到 active segment。
7. **写入 page cache**：`FileRecords.append` → `FileChannel.write`，数据进入内核 page cache。
8. **副本复制**：Follower 通过 Fetch 拉取，重复步骤 4~7；ISR 确认后 Leader 返回 `acks`。
9. **消费者 Fetch**：Broker 在 `LogSegment.read` 中用稀疏索引定位，返回 `FileRecords.slice`。
10. **零拷贝发送**：`FetchResponse` → `SendBuilder` → `sendfile`，压缩字节原样发往 socket。
11. **消费端解压**：Consumer 收到 RecordBatch 后按压缩算法解压。
12. **位移提交**：消费进度写入 `__consumer_offsets`，同样走上述顺序写路径。

---

## 6. 常见误区

| 误区 | 事实 |
|---|---|
| “Kafka 写磁盘很慢” | Kafka 只做顺序追加，写入 page cache 即返回；落盘由 OS 异步完成 |
| “`acks=all` 就保证落盘” | 只保证 ISR 副本都追加；默认没有 fsync |
| “Kafka 在 JVM 堆里缓存消息” | 不缓存消息体，依赖 OS page cache；索引使用 mmap |
| “零拷贝在所有场景生效” | SSL、down-conversion、Envelope 转发等场景会退化 |
| “压缩只在 Producer 做” | Broker 可能按 Topic 配置重压缩；默认 `producer` 表示不重压缩 |
| “`batch.size` 是压缩后大小” | buffer 初始按 `batch.size` 分配，满批判断使用估算的压缩后字节；单条超大消息可突破该值 |
| “batch 越大越好” | 过大会增加延迟和内存占用，需要结合 `linger.ms` 与业务 SLA |

---

## 7. 源码地图

| 主题 | 文件 | 关键位置 |
|---|---|---|
| 写入入口 | [UnifiedLog.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala) | [762](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L762) append，[782](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L782) 分区锁 |
| 活动段追加 | [LocalLog.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/LocalLog.scala) | [409](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/LocalLog.scala#L409) |
| 日志段 | [LogSegment.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java) | [245](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java#L245) append，[430](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java#L430) read |
| 文件记录 | [FileRecords.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java) | [183](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L183) append，[294](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L294) writeTo |
| 内存记录 | [MemoryRecords.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/MemoryRecords.java) | [86](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/MemoryRecords.java#L86) writeFullyTo |
| 稀疏索引 | [AbstractIndex.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/AbstractIndex.java) | [328](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/AbstractIndex.java#L328) page cache 注释 |
| Fetch 响应 | [KafkaApis.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala) | [896](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L896) |
| 响应构造 | [SendBuilder.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/protocol/SendBuilder.java) | [137](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/protocol/SendBuilder.java#L137) |
| 发送抽象 | [Send.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/Send.java) / [RecordsSend.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/RecordsSend.java) | writeTo |
| 零拷贝接口 | [TransferableChannel.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/TransferableChannel.java) | [50](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/TransferableChannel.java#L50) |
| Plaintext 实现 | [PlaintextTransportLayer.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/PlaintextTransportLayer.java) | [214](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/PlaintextTransportLayer.java#L214) |
| SSL 实现 | [SslTransportLayer.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/SslTransportLayer.java) | [993](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/SslTransportLayer.java#L993) |
| 网络写 | [KafkaChannel.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/KafkaChannel.java) | [425](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/KafkaChannel.java#L425) |
| Producer 攒批 | [RecordAccumulator.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java) | [284](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L284) append |
| Producer 批次 | [ProducerBatch.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerBatch.java) | [144](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerBatch.java#L144) tryAppend |
| 批次构造 | [MemoryRecordsBuilder.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/MemoryRecordsBuilder.java) | [140](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/MemoryRecordsBuilder.java#L140) 压缩流 |
| 压缩算法 | [CompressionType.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/CompressionType.java) | [39](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/CompressionType.java#L39) |
| Broker 压缩策略 | [LogValidator.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogValidator.java) | [319](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogValidator.java#L319) |
| 日志配置 | [LogConfig.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java) | [158](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L158) 默认值 |
| 设计文档 | [docs/design.html](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/design.html) | [49](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/design.html#L49) page cache，[110](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/design.html#L110) sendfile |

---

## 8. 建议的源码阅读顺序

1. `docs/design.html` 的 “Efficiency” 一节，建立整体认知。
2. `UnifiedLog.append` → `LocalLog.append` → `LogSegment.append` → `FileRecords.append`，理解写路径。
3. `LogSegment.read` → `AbstractIndex.lookup` → `FileRecords.slice`，理解读路径。
4. `KafkaApis.handleFetchRequest` → `SendBuilder.writeRecords` → `FileRecords.writeTo`，理解零拷贝。
5. `RecordAccumulator.append` → `ProducerBatch` → `MemoryRecordsBuilder`，理解攒批与压缩。
6. `LogValidator.validateMessagesAndAssignOffsets`，理解 broker 端压缩策略与原地 offset 分配。
