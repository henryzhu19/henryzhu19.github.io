---
title: "Kafka 3.7.0 高频面试题：源码级深度解答"
date: 2026-11-26T23:48:47+08:00
lastmod: 2026-11-26T23:48:47+08:00
draft: false
categories: ["Kafka"]
tags: ["Kafka", "面试", "源码"]
order: 10
ShowToc: false
---
> 源码基线：Apache Kafka 3.7.0。文中路径相对于仓库根目录，行号以当前源码为准。
>
> 本文档持续更新：每提出一道 Kafka 面试题，会把问题、回答和源码补充到对应章节。
>
> 阅读方式：每题按「面试官提问 → 一句话结论 → 机制讲解 → 源码讲解 → 源码片段 → 边界/追问」展开。代码片段来自实际源码，链接可跳转到对应行；为避免篇幅过长，部分片段省略了日志、异常分支和无关参数，完整实现请点开源码链接查看。代码块中的中文注释是为阅读添加的说明，不是上游源码原有注释。

---

## 目录

1. [Kafka 为什么这么快？](#q1-kafka-为什么这么快)
2. [Kafka 如何保证消息不丢失？](#q2-kafka-如何保证消息不丢失)
3. [Kafka 如何实现 Exactly Once？](#q3-kafka-如何实现-exactly-once)
4. [Kafka 如何保证消息顺序？](#q4-kafka-如何保证消息顺序)
5. [ISR、HW、LEO、LSO 是什么关系？](#q5-isrhwleolso-是什么关系)
6. [Leader 选举完整流程？](#q6-leader-选举完整流程)
7. [Consumer Rebalance 流程与优化？](#q7-consumer-rebalance-流程与优化)
8. [position 和 committed offset 的区别？](#q8-position-和-committed-offset-的区别)
9. [KRaft 和 ZooKeeper 模式的区别？](#q9-kraft-和-zookeeper-模式的区别)
10. [Kafka 为什么不支持读写分离？](#q10-kafka-为什么不支持读写分离)
11. [零拷贝是什么？Kafka 哪里用了？](#q11-零拷贝是什么kafka-哪里用了)
12. [加分追问速查](#12-加分追问速查)
13. [源码地图](#13-源码地图)
14. [一句话总结](#14-一句话总结)

---

## Q1. Kafka 为什么这么快？

**面试官：** 很多消息队列也做持久化，为什么 Kafka 吞吐能高一个数量级？

### 一句话结论

Kafka 把“随机写”变成了“单分区顺序追加”，并叠加了 **Page Cache、零拷贝、批量压缩**，同时不在 JVM 堆里缓存消息体。

### 机制讲解

1. **单分区顺序追加**
   - 每个分区只有一个写入者，`UnifiedLog.append` 用分区锁串行化；
   - `LogSegment.append` 只往 active segment 末尾追加；
   - 索引也是追加写，不修改历史条目。
2. **Page Cache**
   - 日志数据走 `FileChannel`，直接进入 OS page cache；
   - 索引使用 mmap，读写也走 page cache；
   - 默认不主动 fsync，落盘由 OS 脏页回写策略决定。
3. **零拷贝**
   - Fetch 时 `FileRecords` 直接通过 `TransferableChannel.transferFrom` 发往 socket；
   - Plaintext 下走 `FileChannel.transferTo`，Linux 上对应 `sendfile`；
   - SSL 下需要用户态加密，零拷贝失效。
4. **批量与压缩**
   - Producer 端 `RecordAccumulator` 按分区攒批，`MemoryRecordsBuilder` 以 RecordBatch 为单位压缩；
   - Broker 端 `LogValidator` 在源/目标压缩算法一致时原地分配 offset，不重新压缩。

### 源码讲解

**（1）写入在分区锁内串行，offset 单调递增**

[UnifiedLog.scala:782](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L782)

```scala
// 说明：Broker 在分区锁内追加日志，保证同一分区的写入串行、offset 单调递增
      // they are valid, insert them in the log
      // 分区锁：同一分区的追加串行执行
      lock synchronized {
        maybeHandleIOException(s"Error while appending records to $topicPartition in dir ${dir.getParent}") {
          localLog.checkIfMemoryMappedBufferClosed()
          if (validateAndAssignOffsets) {
            // assign offsets to the message set
            val offset = PrimitiveRef.ofLong(localLog.logEndOffset)
            appendInfo.setFirstOffset(offset.value)
```

同一个分区同一时间只有一个线程进入 `lock synchronized`，因此日志文件指针不会被并发写乱。

**（2）日志段只追加，不随机更新**

[LogSegment.java:245](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java#L245)

```java
// 说明：日志段只向文件末尾追加，并按间隔稀疏写入 offset/time 索引
public void append(long largestOffset,
                   long largestTimestampMs,
                   long shallowOffsetOfMaxTimestamp,
                   MemoryRecords records) throws IOException {
    if (records.sizeInBytes() > 0) {
        int physicalPosition = log.sizeInBytes();
        if (physicalPosition == 0)
            rollingBasedTimestamp = OptionalLong.of(largestTimestampMs);

        ensureOffsetInRange(largestOffset);

        // append the messages
        long appendedBytes = log.append(records);

        // append an entry to the index (if needed)
        if (bytesSinceLastIndexEntry > indexIntervalBytes) {
            offsetIndex().append(largestOffset, physicalPosition);
            timeIndex().maybeAppend(maxTimestampSoFar(), offsetOfMaxTimestampSoFar());
            bytesSinceLastIndexEntry = 0;
        }
        bytesSinceLastIndexEntry += records.sizeInBytes();
    }
}
```

**（3）零拷贝：从文件直接传到 socket**

[FileRecords.java:294](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L294)

```java
// 说明：零拷贝：FileRecords 把文件区间交给 TransferableChannel 直接发往 socket
public int writeTo(TransferableChannel destChannel, int offset, int length) throws IOException {
    long newSize = Math.min(channel.size(), end) - start;
    int oldSize = sizeInBytes();
    if (newSize < oldSize)
        throw new KafkaException(String.format(
                "Size of FileRecords %s has been truncated during write: old size %d, new size %d",
                file.getAbsolutePath(), oldSize, newSize));

    long position = start + offset;
    int count = Math.min(length, oldSize - offset);
    // safe to cast to int since `count` is an int
    return (int) destChannel.transferFrom(channel, position, count);
}
```

Plaintext 下最终调用：

[PlaintextTransportLayer.java:214](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/PlaintextTransportLayer.java#L214)

```java
// 说明：Plaintext 下 FileChannel.transferTo 在 Linux 上可走 sendfile 快路径
@Override
public long transferFrom(FileChannel fileChannel, long position, long count) throws IOException {
    // sendfile 快路径
    return fileChannel.transferTo(position, count, socketChannel);
}
```

**（4）索引走 page cache**

[AbstractIndex.java:328](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/AbstractIndex.java#L328)

```java
// 说明：Kafka 索引文件使用 mmap，索引读写都经过 OS page cache
/*
 * Kafka mmaps index files into memory, and all the read / write operations of the index is through OS page cache. This
 * avoids blocked disk I/O in most cases.
 *
 * To the extent of our knowledge, all the modern operating systems use LRU policy or its variants to manage page
 * cache. Kafka always appends to the end of the index file, and almost all the index lookups (typically from in-sync
 * followers or consumers) are very close to the end of the index. So, the LRU cache replacement policy should work very
 * well with Kafka's index access pattern.
 */
```

### 边界与追问

- **顺序写不是全局顺序**：多个分区会交错写不同文件；顺序性只在单个日志文件内部。
- **零拷贝在 SSL 下失效**：`SslTransportLayer.transferFrom` 需要把文件读入 direct buffer，再交给 `SSLEngine` 加密。
- **Kafka 为什么不用 mmap 读日志数据？** 日志数据使用 FileChannel + page cache + sendfile，避免 mmap 的文件截断、unmap、跨平台行为等复杂度；mmap 只用于索引。

---

## Q2. Kafka 如何保证消息不丢失？

**面试官：** 请从 Producer、Broker、Consumer 三个环节说明。

### 一句话结论

Kafka 依靠 **acks=all + ISR 复制 + min.insync.replicas** 保证“已提交消息在至少一个 ISR 副本存活时不丢”；默认不靠 fsync，而靠副本冗余。

### 机制讲解

1. **Producer**
   - `acks=all` 等待当前 ISR 全部收到；
   - `retries`、`delivery.timeout.ms` 足够；
   - 3.x 默认开启幂等，避免重试重复。
2. **Broker**
   - RF >= 3；
   - `min.insync.replicas >= 2`；
   - `unclean.leader.election.enable=false`；
   - Leader 追加后，Follower 通过 Fetch 复制，HW 推进后才对消费者可见。
3. **Consumer**
   - 处理完再提交 offset；
   - 不要把“自动提交”当作“处理完成”。

### 源码讲解

**（1）acks=-1 时检查 minISR**

[Partition.scala:1351](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L1351)

```scala
// 说明：acks=-1 时先检查 ISR 是否满足 min.insync.replicas，再追加日志
val (info, leaderHWIncremented) = inReadLock(leaderIsrUpdateLock) {
  leaderLogIfLocal match {
    case Some(leaderLog) =>
      val minIsr = effectiveMinIsr(leaderLog)
      val inSyncSize = partitionState.isr.size

      // Avoid writing to leader if there are not enough insync replicas to make it safe
      // ISR 不足 minISR，拒绝 acks=-1 写入
      if (inSyncSize < minIsr && requiredAcks == -1) {
        throw new NotEnoughReplicasException(s"The size of the current ISR ${partitionState.isr} " +
          s"is insufficient to satisfy the min.isr requirement of $minIsr for partition $topicPartition")
      }

      val info = leaderLog.appendAsLeader(records, leaderEpoch = this.leaderEpoch, origin,
        interBrokerProtocolVersion, requestLocal, verificationGuard)

      // HW = ISR 中最小的 LEO
      (info, maybeIncrementLeaderHW(leaderLog))
```

这段说明：`acks=-1` 时，如果 ISR 小于 `min.insync.replicas`，Broker 直接拒绝写入，避免消息只落在少数副本上。

**（2）acks=all 等的是 HW 推进，不是 fsync**

[DelayedProduce.scala:91](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/DelayedProduce.scala#L91)

```scala
// 说明：acks=all 请求放入 purgatory，等 HW 追上 requiredOffset 后完成
override def tryComplete(): Boolean = {
  produceMetadata.produceStatus.forKeyValue { (topicPartition, status) =>
    if (status.acksPending) {
      val (hasEnough, error) = replicaManager.getPartitionOrError(topicPartition) match {
        case Left(err) =>
          (false, err)

        case Right(partition) =>
          partition.checkEnoughReplicasReachOffset(status.requiredOffset)
      }

      if (error != Errors.NONE || hasEnough) {
        status.acksPending = false
        status.responseStatus.error = error
      }
    }
  }

  if (!produceMetadata.produceStatus.values.exists(_.acksPending))
    forceComplete()
```

[Partition.scala:1087](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L1087)

```scala
// 说明：只有 HW >= requiredOffset 且 ISR 数量满足 minISR，才完成延迟请求
val minIsr = effectiveMinIsr(leaderLog)
// HW 追上 requiredOffset，acks=all 才满足
if (leaderLog.highWatermark >= requiredOffset) {
  if (minIsr <= curMaximalIsr.size)
    (true, Errors.NONE)
  else
    (true, Errors.NOT_ENOUGH_REPLICAS_AFTER_APPEND)
} else
  (false, Errors.NONE)
```

只有 `HW >= requiredOffset` 且 ISR 数量满足 minISR，才认为写入满足 `acks=all`。

**（3）flush 才是 fsync，默认不主动 flush**

[FileRecords.java:196](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L196)

```java
// 说明：force(true) 才对应 fsync；Kafka 默认不主动对每条消息 fsync
public void flush() throws IOException {
    // force(true) 对应 fsync
    channel.force(true);
}
```

[LogConfig.java:167](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogConfig.java#L167)

```java
// 说明：默认 flush 间隔是 Long.MAX_VALUE，落盘时机交给 OS
public static final long DEFAULT_FLUSH_MESSAGES_INTERVAL = Long.MAX_VALUE;
public static final long DEFAULT_FLUSH_MS = Long.MAX_VALUE;
```

因此：**`acks=all` 表示“ISR 副本都写入了日志/page cache”，不表示“每条消息都已 fsync 落盘”。**

### 边界与追问

- **acks=all 一定不丢吗？** 不一定。如果 `min.insync.replicas=1`，ISR 退化到只有 Leader，Leader 故障且允许 Unclean 选举时，已确认消息可能丢失。
- **acks=1 呢？** Leader 本地追加就返回；Leader 在 Follower 复制前故障，这条已 ack 的消息可能丢失。
- **正确的可靠性组合：**

```properties
acks=all
enable.idempotence=true
min.insync.replicas=2
replication.factor=3
unclean.leader.election.enable=false
```

---

## Q3. Kafka 如何实现 Exactly Once？

**面试官：** “精确一次”到底怎么做到？能端到端保证吗？

### 一句话结论

Kafka 的 Exactly Once = **幂等生产者去重 + 事务写入 + read_committed 读 LSO/过滤中止事务**；它主要覆盖 Kafka Topic 之间的消费-处理-生产。

### 机制讲解

1. **幂等生产者**
   - Producer 获取 `producerId`、`producerEpoch`；
   - 批次带 `baseSequence`；
   - Broker 按 `(producerId, epoch, sequence range)` 去重。
2. **事务**
   - 事务生产者把多个分区的写入和消费 offset 放进同一事务；
   - TransactionCoordinator 管理 `__transaction_state`；
   - 提交/中止通过 control batch（事务标记）写入分区。
3. **read_committed**
   - 消费者最多读到 LSO；
   - FetchResponse 返回 `abortedTransactions`；
   - 客户端跳过已中止事务的批次和 control batch。

### 源码讲解

**（1）Broker 按 sequence range 识别重复批次**

[ProducerStateEntry.java:134](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateEntry.java#L134)

```java
// 说明：用 (producerId, epoch, sequence range) 识别重复批次
public Optional<BatchMetadata> findDuplicateBatch(RecordBatch batch) {
    if (batch.producerEpoch() != producerEpoch) return Optional.empty();
    else return batchWithSequenceRange(batch.baseSequence(), batch.lastSequence());
}

// Return the batch metadata of the cached batch having the exact sequence range, if any.
Optional<BatchMetadata> batchWithSequenceRange(int firstSeq, int lastSeq) {
    Stream<BatchMetadata> duplicate = batchMetadata.stream()
        .filter(metadata -> firstSeq == metadata.firstSeq() && lastSeq == metadata.lastSeq);
    return duplicate.findFirst();
}
```

**（2）幂等生产者的 PID 获取**

[TransactionManager.java:553](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java#L553)

```java
// 说明：幂等生产者按需申请 producerId，或在必要时重置 epoch
synchronized void bumpIdempotentEpochAndResetIdIfNeeded() {
    if (!isTransactional()) {
        if (epochBumpRequired) {
            bumpIdempotentProducerEpoch();
        }
        if (currentState != State.INITIALIZING && !hasProducerId()) {
            transitionTo(State.INITIALIZING);
            InitProducerIdRequestData requestData = new InitProducerIdRequestData()
                    .setTransactionalId(null)
                    .setTransactionTimeoutMs(Integer.MAX_VALUE);
            InitProducerIdHandler handler = new InitProducerIdHandler(
                    new InitProducerIdRequest.Builder(requestData), false);
            enqueueRequest(handler);
        }
    }
}
```

**（3）LSO 控制 read_committed 的可见边界**

[UnifiedLog.scala:425](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L425)

```scala
// 说明：LSO：所有更小 offset 的事务结果都已确定，且 LSO 不超过 HW
/**
 * The last stable offset (LSO) is defined as the first offset such that all lower offsets have been "decided."
 * Non-transactional messages are considered decided immediately, but transactional messages are only decided when
 * the corresponding COMMIT or ABORT marker is written. This implies that the last stable offset will be equal
 * to the high watermark if there are no transactional messages in the log. Note also that the LSO cannot advance
 * beyond the high watermark.
 */
def lastStableOffset: Long = {
  firstUnstableOffsetMetadata match {
    case Some(offsetMetadata) if offsetMetadata.messageOffset < highWatermark => offsetMetadata.messageOffset
    case _ => highWatermark
  }
}
```

**（4）Consumer 跳过已中止事务的批次**

[CompletedFetch.java:205](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java#L205)

```java
// 说明：read_committed 下跳过已中止事务的批次和 control batch
if (fetchConfig.isolationLevel == IsolationLevel.READ_COMMITTED && currentBatch.hasProducerId()) {
    // remove from the aborted transaction queue all aborted transactions which have begun
    // before the current batch's last offset and add the associated producerIds to the
    // aborted producer set
    consumeAbortedTransactionsUpTo(currentBatch.lastOffset());

    long producerId = currentBatch.producerId();
    if (containsAbortMarker(currentBatch)) {
        abortedProducerIds.remove(producerId);
    // 跳过已中止事务的批次
    } else if (isBatchAborted(currentBatch)) {
        nextFetchOffset = currentBatch.nextOffset();
        continue;
    }
}
```

### 边界与追问

- **范围**：Kafka 原生 Exactly Once 主要覆盖 Kafka Topic 之间的消费-处理-生产（Kafka Streams、事务生产者 + `sendOffsetsToTransaction`）。
- **外部系统**：写 MySQL/HBase 等，需要外部系统支持幂等/事务，或业务自己实现去重。
- **应用层重发**：自己 catch 异常后重新 `send()`，仍可能产生重复；幂等只对 Producer 内部重试有效。
- **control batch**：事务标记不会返回给业务消费者。

---

## Q4. Kafka 如何保证消息顺序？

**面试官：** Kafka 能保证全局有序吗？多线程生产、重试、多分区会怎样？

### 一句话结论

Kafka 只保证 **单分区内有序**；Producer、Broker、Consumer 三段都要配合，尤其是 `max.in.flight`、幂等和消费端处理方式。

### 机制讲解

1. **Producer**
   - 同一分区使用一个 `Deque<ProducerBatch>`；
   - 同一个 Producer 只有一个 Sender 线程发送；
   - 开启幂等时，批次带 sequence，重试不会打乱顺序；
   - `max.in.flight=1` 时严格串行等待。
2. **Broker**
   - `UnifiedLog.append` 对分区加锁；
   - 同一分区只有一个 Leader 接受写入；
   - Follower 复制保持 offset 顺序。
3. **Consumer**
   - 单分区按 offset 顺序返回；
   - 如果丢给线程池并发处理，应用层顺序会被打破。

### 源码讲解

**（1）Broker 端分区锁保证追加串行**

[UnifiedLog.scala:782](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L782)

```scala
// 说明：分区锁内分配 offset，保证追加日志的顺序性
      // they are valid, insert them in the log
      // 分区锁：同一分区的追加串行执行
      lock synchronized {
        maybeHandleIOException(s"Error while appending records to $topicPartition in dir ${dir.getParent}") {
          localLog.checkIfMemoryMappedBufferClosed()
          if (validateAndAssignOffsets) {
            val offset = PrimitiveRef.ofLong(localLog.logEndOffset)
            appendInfo.setFirstOffset(offset.value)
```

**（2）Producer 在 drain 时给批次分配 PID/epoch/sequence**

[RecordAccumulator.java:915](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L915)

```java
// 说明：drain 时给批次绑定 PID/epoch/baseSequence，重试沿用同一 sequence
batch = deque.pollFirst();

boolean isTransactional = transactionManager != null && transactionManager.isTransactional();
ProducerIdAndEpoch producerIdAndEpoch =
    transactionManager != null ? transactionManager.producerIdAndEpoch() : null;
if (producerIdAndEpoch != null && !batch.hasSequence()) {
    transactionManager.maybeUpdateProducerIdAndEpoch(batch.topicPartition);

    // If the batch already has an assigned sequence, then we should not change the producer id and
    // sequence number, since this may introduce duplicates.
    batch.setProducerState(producerIdAndEpoch,
            transactionManager.sequenceNumber(batch.topicPartition), isTransactional);
    transactionManager.incrementSequenceNumber(batch.topicPartition, batch.recordCount);

    transactionManager.addInFlightBatch(batch);
}
```

这段说明：批次在发送前分配 sequence，重试时沿用同一个 sequence，Broker 才能去重并检测乱序。

**（3）批次设置 sequence**

[ProducerBatch.java:472](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/ProducerBatch.java#L472)

```java
// 说明：把 producerId/epoch/sequence 写入 RecordBatch
public void setProducerState(ProducerIdAndEpoch producerIdAndEpoch, int baseSequence, boolean isTransactional) {
    recordsBuilder.setProducerState(producerIdAndEpoch.producerId,
            producerIdAndEpoch.epoch, baseSequence, isTransactional);
}
```

### Q4 追问：`max.in.flight=5` 为什么还能保序？

**结论：`max.in.flight=5` 本身不保证顺序；它保序的前提是 `enable.idempotence=true`。** 3.x 默认开启幂等，所以默认配置下可以；一旦显式关闭幂等，`max.in.flight>1 + retries` 就可能乱序。

#### 没有幂等时：为什么之前会乱序？

`max.in.flight=5` 允许同一连接上同时存在多个未确认请求。假设同一分区：

```text
批次 A（offset 0）先发送
批次 B（offset 5）后发送
```

如果 A 超时/失败、B 成功，A 再重试成功，日志顺序可能变成：

```text
B（offset 5）先写入
A（offset 0）后写入
```

Kafka 自己的配置文档写得很明确：

[ProducerConfig.java:251](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/ProducerConfig.java#L251)

```java
// 说明：官方配置说明：无幂等时 max.in.flight>1 可能因重试乱序
private static final String MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION_DOC =
    "The maximum number of unacknowledged requests the client will send on a single connection before blocking."
    + " Note that if this configuration is set to be greater than 1 and <code>enable.idempotence</code> is set to false, there is a risk of"
    + " message reordering after a failed send due to retries (i.e., if retries are enabled); "
    + " if retries are disabled or if <code>enable.idempotence</code> is set to true, ordering will be preserved."
    + " Additionally, enabling idempotence requires the value of this configuration to be less than or equal to "
    + MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION_FOR_IDEMPOTENCE + ".";
```

这就是“之前为什么不能保序”的答案：**旧版本没有幂等/sequence 机制，重试会改变批次写入顺序。**

#### 开启幂等后：为什么 5 个 in-flight 还能保序？

不是靠“TCP 顺序”，而是靠 **Broker 端的 sequence 门禁**：

1. Producer 给每个批次分配 `producerId + producerEpoch + baseSequence`；
2. Broker 只接受“上一条 sequence + 1”的批次；
3. 如果后一个批次先到，Broker 直接返回 `OUT_OF_ORDER_SEQUENCE_NUMBER`，**不会先写入**；
4. Producer 收到错误后重试，直到前一个批次成功；
5. 如果前一个批次其实已经写入但响应丢失，Broker 通过 `findDuplicateBatch` 识别重复，Producer 把重复响应当成功。

Broker 的顺序校验：

[ProducerAppendInfo.java:111](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerAppendInfo.java#L111)

```java
// 说明：Broker 只接受 lastSeq+1 的批次；后到的批次不会越过前一批写入
private void checkSequence(short producerEpoch, int appendFirstSeq, long offset) {
    if (verificationStateEntry != null && appendFirstSeq > verificationStateEntry.lowestSequence()) {
        throw new OutOfOrderSequenceException("Out of order sequence number for producer " + producerId + " at " +
                "offset " + offset + " in partition " + topicPartition + ": " + appendFirstSeq +
                " (incoming seq. number), " + verificationStateEntry.lowestSequence() + " (earliest seen sequence)");
    }
    if (producerEpoch != updatedEntry.producerEpoch()) {
        if (appendFirstSeq != 0) {
            if (updatedEntry.producerEpoch() != RecordBatch.NO_PRODUCER_EPOCH) {
                throw new OutOfOrderSequenceException("Invalid sequence number for new epoch of producer " + producerId +
                        "at offset " + offset + " in partition " + topicPartition + ": " + producerEpoch + " (request epoch), "
                        + appendFirstSeq + " (seq. number), " + updatedEntry.producerEpoch() + " (current producer epoch)");
            }
        }
    } else {
        int currentLastSeq;
        if (!updatedEntry.isEmpty())
            currentLastSeq = updatedEntry.lastSeq();
        else if (producerEpoch == currentEntry.producerEpoch())
            currentLastSeq = currentEntry.lastSeq();
        else
            currentLastSeq = RecordBatch.NO_SEQUENCE;

        // If there is no current producer epoch (possibly because all producer records have been deleted due to
        // retention or the DeleteRecords API) accept writes with any sequence number
        if (!(currentEntry.producerEpoch() == RecordBatch.NO_PRODUCER_EPOCH || inSequence(currentLastSeq, appendFirstSeq))) {
            throw new OutOfOrderSequenceException("Out of order sequence number for producer " + producerId + " at " +
                    "offset " + offset + " in partition " + topicPartition + ": " + appendFirstSeq +
                    " (incoming seq. number), " + currentLastSeq + " (current end sequence number)");
        }
    }
}

// 只接受 lastSeq + 1 的批次
private boolean inSequence(int lastSeq, int nextSeq) {
    return nextSeq == lastSeq + 1L || (nextSeq == 0 && lastSeq == Integer.MAX_VALUE);
}
```

注意 `inSequence`：它只接受 `lastSeq + 1`，所以 **后一个批次不可能越过前一个批次先写进日志**。

Producer 侧还会阻止“重试批次插队”：

[RecordAccumulator.java:852](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/RecordAccumulator.java#L852)

```java
// 说明：重试批次不能越过最早的在途批次，必要时将该分区在途请求收敛到 1
int firstInFlightSequence = transactionManager.firstInFlightSequence(first.topicPartition);
// 重试批次不能越过最早的在途批次
if (firstInFlightSequence != RecordBatch.NO_SEQUENCE && first.hasSequence()
    // 重试批次不能越过最早的在途批次
    && first.baseSequence() != firstInFlightSequence)
    // If the queued batch already has an assigned sequence, then it is being retried.
    // In this case, we wait until the next immediate batch is ready and drain that.
    // We only move on when the next in line batch is complete (either successfully or due to
    // a fatal broker error). This effectively reduces our in flight request count to 1.
    return true;
```

这段说明：**重试批次不能越过最早的在途批次**，必要时 Producer 会把该分区的在途请求暂时收敛到 1。

Producer 收到乱序错误后会重试：

[TransactionManager.java:941](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/producer/internals/TransactionManager.java#L941)

```java
// 说明：乱序错误转为重试/epoch bump，而不是直接把批次判失败
} else if (error == Errors.OUT_OF_ORDER_SEQUENCE_NUMBER) {
    if (!hasUnresolvedSequence(batch.topicPartition) &&
            (batch.sequenceHasBeenReset() || !isNextSequence(batch.topicPartition, batch.baseSequence()))) {
        return true;
    } else if (!isTransactional()) {
        if (!hasUnresolvedSequence(batch.topicPartition) ||
                isNextSequenceForUnresolvedPartition(batch.topicPartition, batch.baseSequence())) {
            requestEpochBumpForPartition(batch.topicPartition);
        }
        return true;
    }
}
```

#### 为什么偏偏是 5？

源码里有两个相互配合的“5”：

- Producer 端：`MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION_FOR_IDEMPOTENCE = 5`；
- Broker 端：每个 producer 只保留最近 `NUM_BATCHES_TO_RETAIN = 5` 个 batch 的元数据用于重复检测。

[ProducerStateEntry.java:36](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateEntry.java#L36)

```java
// 说明：Broker 每个 producer 保留最近 5 个 batch 元数据用于重复检测
public static final int NUM_BATCHES_TO_RETAIN = 5;
```

Broker 的去重窗口是 5 个批次，因此 Producer 的 in-flight 上限也设为 5；超过这个上限，较早批次的元数据可能被挤出窗口，重复检测就不完整了。

#### 边界

- **`enable.idempotence=false`**：`max.in.flight=5 + retries` 仍可能乱序；要保序就设 `max.in.flight=1`，或关闭重试。
- **`enable.idempotence=true`**：要求 `acks=all`、`retries>0`、`max.in.flight<=5`；冲突配置会抛异常或关闭幂等。
- **保序范围**：只保证单分区日志顺序；消费端多线程处理仍可能打乱业务顺序。

### 边界与追问

- **`max.in.flight=5` 为什么还能保序？** 开启幂等后，Broker 按 sequence 去重并拒绝乱序批次；没有幂等且 `max.in.flight>1` 时，第一批重试、第二批成功就可能乱序。
- **多分区不一定有序**：不同分区之间没有全局顺序。
- **消费端并发处理**：即使 Kafka 有序，业务线程池也可能打乱处理顺序。

---

## Q5. ISR、HW、LEO、LSO 是什么关系？

**面试官：** 消费者到底能读到哪？HW 和 LSO 有什么区别？

### 一句话结论

- **LEO**：每个副本日志末尾的下一条 offset；
- **HW = min(ISR 中所有副本的 LEO)**；
- **LSO**：第一条未决事务的 offset，没有进行中事务时等于 HW；
- 消费者在 `read_uncommitted` 下最多读到 HW，在 `read_committed` 下最多读到 LSO。

### 源码讲解

**（1）Follower Fetch 后更新 LEO，并尝试推进 HW**

[Partition.scala:896](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L896)

```scala
// 说明：Follower Fetch 后更新 LEO，并尝试推进 HW
def updateFollowerFetchState(
  replica: Replica,
  followerFetchOffsetMetadata: LogOffsetMetadata,
  followerStartOffset: Long,
  followerFetchTimeMs: Long,
  leaderEndOffset: Long,
  brokerEpoch: Long
): Unit = {
  // No need to calculate low watermark if there is no delayed DeleteRecordsRequest
  val oldLeaderLW = if (delayedOperations.numDelayedDelete > 0) lowWatermarkIfLeader else -1L
  val prevFollowerEndOffset = replica.stateSnapshot.logEndOffset

  // Apply read lock here to avoid the race between ISR updates and the fetch requests from rebooted follower. It
  // could break the broker epoch checks in the ISR expansion.
  inReadLock(leaderIsrUpdateLock) {
    replica.updateFetchStateOrThrow(
      followerFetchOffsetMetadata,
      followerStartOffset,
      followerFetchTimeMs,
      leaderEndOffset,
      brokerEpoch
    )
  }

  val newLeaderLW = if (delayedOperations.numDelayedDelete > 0) lowWatermarkIfLeader else -1L
  // check if the LW of the partition has incremented
  // since the replica's logStartOffset may have incremented
  val leaderLWIncremented = newLeaderLW > oldLeaderLW

  // Check if this in-sync replica needs to be added to the ISR.
  maybeExpandIsr(replica)

  // check if the HW of the partition can now be incremented
  // since the replica may already be in the ISR and its LEO has just incremented
  val leaderHWIncremented = if (prevFollowerEndOffset != replica.stateSnapshot.logEndOffset) {
    // the leader log may be updated by ReplicaAlterLogDirsThread so the following method must be in lock of
    // leaderIsrUpdateLock to prevent adding new hw to invalid log.
    inReadLock(leaderIsrUpdateLock) {
      // HW = ISR 中最小的 LEO
      leaderLogIfLocal.exists(leaderLog => maybeIncrementLeaderHW(leaderLog, followerFetchTimeMs))
    }
  } else {
    false
  }

  // some delayed operations may be unblocked after HW or LW changed
  if (leaderLWIncremented || leaderHWIncremented)
    tryCompleteDelayedRequests()

  debug(s"Recorded replica ${replica.brokerId} log end offset (LEO) position " +
    s"${followerFetchOffsetMetadata.messageOffset} and log start offset $followerStartOffset.")
}
```

**（2）HW 取 ISR 中最小 LEO**

[Partition.scala:1150](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L1150)

```scala
// 说明：HW 取 ISR 中最小的 LEO，且受 min.insync.replicas 约束
private def maybeIncrementLeaderHW(leaderLog: UnifiedLog, currentTimeMs: Long = time.milliseconds): Boolean = {
  if (isUnderMinIsr) {
    trace(s"Not increasing HWM because partition is under min ISR(ISR=${partitionState.isr}")
    return false
  }
  // maybeIncrementLeaderHW is in the hot path, the following code is written to
  // avoid unnecessary collection generation
  val leaderLogEndOffset = leaderLog.logEndOffsetMetadata
  var newHighWatermark = leaderLogEndOffset
  remoteReplicasMap.values.foreach { replica =>
    val replicaState = replica.stateSnapshot

    def shouldWaitForReplicaToJoinIsr: Boolean = {
      replicaState.isCaughtUp(leaderLogEndOffset.messageOffset, currentTimeMs, replicaLagTimeMaxMs) &&
      isReplicaIsrEligible(replica.brokerId)
    }

    // Note here we are using the "maximal", see explanation above
    if (replicaState.logEndOffsetMetadata.messageOffset < newHighWatermark.messageOffset &&
        (partitionState.maximalIsr.contains(replica.brokerId) || shouldWaitForReplicaToJoinIsr)
    ) {
      newHighWatermark = replicaState.logEndOffsetMetadata
    }
  }

  leaderLog.maybeIncrementHighWatermark(newHighWatermark) match {
    case Some(oldHighWatermark) =>
      debug(s"High watermark updated from $oldHighWatermark to $newHighWatermark")
      true

    case None =>
      def logEndOffsetString: ((Int, LogOffsetMetadata)) => String = {
        case (brokerId, logEndOffsetMetadata) => s"replica $brokerId: $logEndOffsetMetadata"
      }

      if (isTraceEnabled) {
        val replicaInfo = remoteReplicas.map(replica => (replica.brokerId, replica.stateSnapshot.logEndOffsetMetadata)).toSet
        val localLogInfo = (localBrokerId, localLogOrException.logEndOffsetMetadata)
        trace(s"Skipping update high watermark since new hw $newHighWatermark is not larger than old value. " +
          s"All current LEOs are ${(replicaInfo + localLogInfo).map(logEndOffsetString)}")
      }
      false
  }
}
```

**（3）LSO 是 read_committed 的可见边界**

[UnifiedLog.scala:425](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L425)

```scala
// 说明：LSO 是 read_committed 的读取上界
def lastStableOffset: Long = {
  firstUnstableOffsetMetadata match {
    case Some(offsetMetadata) if offsetMetadata.messageOffset < highWatermark =>
      offsetMetadata.messageOffset
    case _ => highWatermark
  }
}
```

### 边界与追问

- **ISR 收缩会触发 Leader 选举吗？** 通常不会，只是候选集合变小；当前 Leader 仍有效。
- **HW 之前一定落盘了吗？** 不一定；HW 表示 ISR 副本都写入了日志/page cache，不代表 fsync。
- **LSO 和 HW 的区别**：LSO 受事务影响，HW 不受事务影响；LSO 不会超过 HW。

### Q5 追问：`read_uncommitted` / `read_committed` 和 LSO 是什么时候引入的？

**结论：** `isolation.level` 和 LSO 是 **Kafka 0.11.0.0 引入事务（KIP-98）时一起出现的**。0.11 之前没有事务，也没有“读未提交/读已提交”的概念；0.11 为了支持事务原子性，新增了 `isolation.level`，默认 `read_uncommitted` 以保持旧行为，同时引入 LSO 作为 `read_committed` 的安全读边界。

#### 1. 为什么需要这两个隔离级别？

在没有事务之前，消费者看到的就是“日志里有什么就读什么”。

有了事务之后，一个事务可能跨多个分区写入多条消息。如果消费者在事务提交前就读到了其中一部分：

- 事务后来中止了，消费者却已经看到了“不该存在”的数据；
- 或者事务还在进行中，消费者读到了事务后面的消息，等事务提交后再看到事务内的消息，顺序就乱了。

于是 Kafka 提供两种隔离级别：

| 隔离级别 | 行为 |
|---|---|
| `read_uncommitted`（默认） | 读到 HW 之前的消息，**包括未提交/已中止事务的数据** |
| `read_committed` | 只读到 LSO 之前的数据；只返回已提交事务的消息和非事务消息 |

非事务消息在两种模式下都会返回。

Kafka 的配置文档写得很清楚：

[ConsumerConfig.java:357](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L357)

```java
// 说明：isolation.level 控制是否读取未提交/已中止事务的数据
public static final String ISOLATION_LEVEL_CONFIG = "isolation.level";
public static final String ISOLATION_LEVEL_DOC =
    "Controls how to read messages written transactionally. If set to <code>read_committed</code>, consumer.poll() will only return"
    + " transactional messages which have been committed. If set to <code>read_uncommitted</code> (the default), consumer.poll() will return all messages, even transactional messages"
    + " which have been aborted. Non-transactional messages will be returned unconditionally in either mode. <p>Messages will always be returned in offset order. Hence, in "
    + " <code>read_committed</code> mode, consumer.poll() will only return messages up to the last stable offset (LSO), which is the one less than the offset of the first open transaction."
    + " In particular any messages appearing after messages belonging to ongoing transactions will be withheld until the relevant transaction has been completed. As a result, <code>read_committed</code>"
    + " consumers will not be able to read up to the high watermark when there are in flight transactions.</p><p> Further, when in <code>read_committed</code> the seekToEnd method will"
    + " return the LSO</p>";
```

#### 2. LSO 到底解决什么问题？

LSO（Last Stable Offset）的定义是：

> 所有 offset 小于 LSO 的消息，其事务结果都已经确定（已提交或已中止）；LSO 不会超过 HW。

[UnifiedLog.scala:425](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L425)

```scala
// 说明：LSO：第一个未决事务的 offset，且不超过 HW
def lastStableOffset: Long = {
  firstUnstableOffsetMetadata match {
    case Some(offsetMetadata) if offsetMetadata.messageOffset < highWatermark =>
      offsetMetadata.messageOffset
    case _ => highWatermark
  }
}
```

`firstUnstableOffset` 就是“第一个仍在进行中的事务的起始 offset”。如果没有进行中的事务，LSO = HW。

##### 时间线例子

```text
offset 0-9   ：已提交数据
offset 10-19 ：事务 T1 正在写入，尚未提交/中止
offset 20    ：一条非事务消息
HW = 21
LSO = 10
```

此时：

- `read_uncommitted`：最多读到 HW=21，可能读到 T1 的 10-19，也可能读到 20；
- `read_committed`：最多读到 LSO=10，**先停在 10 之前**，不会读到 T1 的中间状态，也不会越过 T1 去读 20；
- T1 提交后：LSO 推进，`read_committed` 可以继续读到 20；
- T1 中止后：LSO 推进，`read_committed` 跳过 10-19，返回 20。

如果没有 LSO，`read_committed` 要么会读到未提交数据，要么会越过进行中的事务读到后面的消息，破坏事务原子性和 offset 顺序。

#### 3. Broker 如何按隔离级别读日志？

[UnifiedLog.scala:1236](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L1236)

```scala
// 说明：read_committed 选择 TXN_COMMITTED（LSO）作为读取上界
val maxOffsetMetadata = isolation match {
  case FetchIsolation.LOG_END => localLog.logEndOffsetMetadata
  case FetchIsolation.HIGH_WATERMARK => fetchHighWatermarkMetadata
  // read_committed 使用 LSO 作为上界
  case FetchIsolation.TXN_COMMITTED => fetchLastStableOffsetMetadata
}

localLog.read(startOffset, maxLength, minOneMessage, maxOffsetMetadata,
  isolation == FetchIsolation.TXN_COMMITTED)
```

- `read_uncommitted` → `HIGH_WATERMARK`；
- `read_committed` → `TXN_COMMITTED`，也就是 LSO；
- `LOG_END` 主要给内部/特殊场景使用。

Broker 还会在 FetchResponse 中返回 `lastStableOffset` 和 `abortedTransactions`：

[KafkaApis.scala:896](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L896)

```scala
// 说明：FetchResponse 携带 HW、LSO 和 abortedTransactions
val partitionData = new FetchResponseData.PartitionData()
  .setPartitionIndex(tp.partition)
  .setErrorCode(maybeDownConvertStorageError(data.error).code)
  .setHighWatermark(data.highWatermark)
  .setLastStableOffset(lastStableOffset)
  .setLogStartOffset(data.logStartOffset)
  .setAbortedTransactions(abortedTransactions)
  .setRecords(data.records)
  .setPreferredReadReplica(data.preferredReadReplica.orElse(FetchResponse.INVALID_PREFERRED_REPLICA_ID))
```

#### 4. Consumer 端如何过滤？

`read_committed` 下，Consumer 会跳过已中止事务的批次和 control batch：

[CompletedFetch.java:205](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java#L205)

```java
if (fetchConfig.isolationLevel == IsolationLevel.READ_COMMITTED && currentBatch.hasProducerId()) {
    // 把当前批次之前已经开始的中止事务加入 aborted producer 集合
    consumeAbortedTransactionsUpTo(currentBatch.lastOffset());

    long producerId = currentBatch.producerId();
    if (containsAbortMarker(currentBatch)) {
        // 遇到 ABORT marker，清理该 producer 的中止状态
        abortedProducerIds.remove(producerId);
    } else if (isBatchAborted(currentBatch)) {
        // 该批次属于已中止事务，直接跳过
        nextFetchOffset = currentBatch.nextOffset();
        continue;
    }
}
```

#### 5. 常见项目的使用示例

| 项目 | 配置 / 用法 | 目的 |
|---|---|---|
| **Kafka Streams** | `processing.guarantee=exactly_once_v2`；内部会把 consumer `isolation.level` 设为 `read_committed` | EOS 下只读已提交事务 |
| **Kafka Connect** | `consumer.isolation.level=read_committed` | exactly-once sink 不读中止事务 |
| **MirrorMaker 2** | `us-west.consumer.isolation.level=read_committed` | 不把中止事务的数据复制到目标集群 |
| **Spring Kafka** | `ConsumerConfig.ISOLATION_LEVEL_CONFIG=read_committed` + `KafkaTransactionManager` | 读-处理-写事务链路 |
| **Flink Kafka Connector** | `"isolation.level" = "read_committed"` | 配合两阶段提交实现端到端 EOS |
| **Spark Structured Streaming** | Kafka source 配置 `isolation.level=read_committed` | 配合 exactly-once sink |

Kafka 自身源码中，Kafka Streams 在 EOS 模式下会显式设置：

[StreamsConfig.java:1210](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/streams/src/main/java/org/apache/kafka/streams/StreamsConfig.java#L1210)

```java
// 说明：Kafka Streams EOS 模式内部把 consumer 设为 read_committed
tempConsumerDefaultOverrides.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG,
    READ_COMMITTED.name().toLowerCase(Locale.ROOT));
```

Kafka Connect 和 MirrorMaker 的文档也明确建议：

- Connect exactly-once：`consumer.isolation.level=read_committed`（[docs/connect.html:445](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/connect.html#L445)）
- MirrorMaker 2：`us-west.consumer.isolation.level=read_committed`（[docs/ops.html:690](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/ops.html#L690)）

#### 6. `read_uncommitted` 适合什么场景？

- 没有使用事务的普通消息队列场景：默认即可；
- 审计、排障、死信分析：需要看到包括已中止事务在内的所有数据；
- 对事务原子性不敏感、希望尽量读到 HW 的数据。

不适合：

- 消费事务生产者的业务数据；
- 需要“要么看到整个事务，要么一条都看不到”的场景；
- 需要严格 offset 顺序且存在长事务的场景。

#### 7. 边界与坑

- **`read_committed` 会被长事务阻塞**：LSO 停在进行中的事务起点，后面的数据都读不到；用 `transaction.timeout.ms` / `transaction.max.timeout.ms` 限制事务时长。
- **`seekToEnd()` 在 `read_committed` 下返回 LSO**，不是 HW。
- **LSO 不会超过 HW**；没有进行中事务时 LSO = HW。
- **非事务消息两种模式都会返回**，不要误以为 `read_committed` 会过滤所有“未提交”的东西。
- **`read_committed` 不是消费位移提交语义**：它管的是事务可见性，不管 offset 什么时候提交。

---

## Q6. Leader 选举完整流程？

**面试官：** Broker 挂了之后，谁来决定新 Leader？ZooKeeper 和 KRaft 有什么区别？

### 一句话结论

分区 Leader 选举是 **Controller 从 ISR 中挑一个副本**，不是每个分区跑 Raft；Controller 选举才是控制面选主。

### 机制讲解

1. Controller 检测 Broker 离线（ZK 临时节点消失，或 KRaft 心跳超时/fenced）；
2. 收缩 ISR，读取 AR/ISR/Leader Epoch；
3. 选择新 Leader：
   - 默认从 ISR 中按 AR 顺序选第一个存活副本；
   - Preferred 选举选 `AR[0]`；
   - ISR 全挂时，只有允许 Unclean 才从 AR 中选，可能丢数据；
4. 递增 Leader Epoch；
5. 写入元数据；
6. 通知 Broker/客户端；
7. 旧 Leader 恢复后被 fence，截断日志并重新加入 ISR。

### 源码讲解

**（1）ZK 模式：按 AR 顺序选存活 ISR**

[PartitionStateMachine.scala:531](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L531)

```scala
// 说明：ZK 模式按 AR 顺序选第一个“存活且在 ISR”的副本
def offlinePartitionLeaderElection(assignment: Seq[Int], isr: Seq[Int],
                                   liveReplicas: Set[Int], uncleanLeaderElectionEnabled: Boolean,
                                   controllerContext: ControllerContext): Option[Int] = {
  // 按 AR 顺序优先选择存活且处于 ISR 的副本
  assignment.find(id => liveReplicas.contains(id) && isr.contains(id)).orElse {
    if (uncleanLeaderElectionEnabled) {
      val leaderOpt = assignment.find(liveReplicas.contains)
      if (leaderOpt.isDefined)
        controllerContext.stats.uncleanLeaderElectionRate.mark()
      leaderOpt
    } else {
      None
    }
  }
}
```

**（2）KRaft 模式：ISR/ELR 优先，最后才 Unclean**

[PartitionChangeBuilder.java:263](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L263)

```java
// 说明：KRaft：当前 Leader 合法则保留，否则按 targetReplicas 顺序选
private ElectionResult electAnyLeader() {
    if (isValidNewLeader(partition.leader)) {
        return new ElectionResult(partition.leader, false);
    }

    Optional<Integer> onlineLeader = targetReplicas.stream()
            .filter(this::isValidNewLeader)
            .findFirst();
    if (onlineLeader.isPresent()) {
        return new ElectionResult(onlineLeader.get(), false);
    }

    if (canElectLastKnownLeader()) {
        return new ElectionResult(partition.lastKnownElr[0], true);
    }

    if (election == Election.UNCLEAN) {
        Optional<Integer> uncleanLeader = targetReplicas.stream()
                .filter(replica -> isAcceptableLeader.test(replica))
                .findFirst();
        if (uncleanLeader.isPresent()) {
            return new ElectionResult(uncleanLeader.get(), true);
        }
    }

    return new ElectionResult(NO_LEADER, false);
}
```

**（3）ZK Controller 选举：抢 `/controller` 临时节点**

[KafkaController.scala:1547](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/KafkaController.scala#L1547)

```scala
// 说明：ZK 模式抢 /controller 临时节点，成功者成为 Controller 并递增 epoch
private def elect(): Unit = {
  activeControllerId = zkClient.getControllerId.getOrElse(-1)
  /*
   * We can get here during the initial startup and the handleDeleted ZK callback. Because of the potential race condition,
   * it's possible that the controller has already been elected when we get here. This check will prevent the following
   * createEphemeralPath method from getting into an infinite loop if this broker is already the controller.
   */
  if (activeControllerId != -1) {
    debug(s"Broker $activeControllerId has been elected as the controller, so stopping the election process.")
    return
  }

  try {
    val (epoch, epochZkVersion) = zkClient.registerControllerAndIncrementControllerEpoch(config.brokerId)
    controllerContext.epoch = epoch
    controllerContext.epochZkVersion = epochZkVersion
    activeControllerId = config.brokerId

    info(s"${config.brokerId} successfully elected as the controller. Epoch incremented to ${controllerContext.epoch} " +
      s"and epoch zk version is now ${controllerContext.epochZkVersion}")

    onControllerFailover()
  } catch {
    case e: ControllerMovedException =>
      maybeResign()

      if (activeControllerId != -1)
        debug(s"Broker $activeControllerId was elected as controller instead of broker ${config.brokerId}", e)
      else
        warn("A controller has been elected but just resigned, this will result in another round of election", e)
    case t: Throwable =>
      error(s"Error while electing or becoming controller on broker ${config.brokerId}. " +
        s"Trigger controller movement immediately", t)
      triggerControllerMove()
  }
}
```

### 边界与追问

- **Controller 选举和分区 Leader 选举是一回事吗？** 不是。Controller 选举是控制面选主；分区 Leader 选举是 Controller 在 ISR 中挑副本。
- **Unclean 选举为什么可能丢数据？** 选中的副本不在 ISR，可能缺少已提交消息。
- **多集群有跨集群 Leader 选举吗？** 没有；每个集群独立选主，MM2 只做异步复制。

### Q6 追问：选择新 Leader 的源码位置，以及 5 台 Broker 的示例

**结论：** 分区 Leader 选举的“候选选择”分成两条路径：

- **ZK 模式**：`PartitionStateMachine` 调 `Election` / `PartitionLeaderElectionAlgorithms`，按 AR 顺序从 ISR 中选；
- **KRaft 模式**：`ReplicationControlManager` 生成 `PartitionChangeRecord`，由 `PartitionChangeBuilder` 选 Leader。

#### 1. 源码位置总表

| 阶段 | ZooKeeper 模式 | KRaft 模式 |
|---|---|---|
| 触发选举 | `KafkaController.onReplicaElection` | `ReplicationControlManager.handleBrokerFenced` / `handleBrokerUnregistered` |
| 读取分区状态 | `PartitionStateMachine.doElectLeaderForPartitions` | `ReplicationControlManager.generateLeaderAndIsrUpdates` |
| 普通/Unclean 选主 | `PartitionLeaderElectionAlgorithms.offlinePartitionLeaderElection` | `PartitionChangeBuilder.electAnyLeader` |
| Preferred 选主 | `Election.leaderForPreferredReplica` | `PartitionChangeBuilder.electPreferredLeader` |
| 候选合法性 | `isReplicaOnline` + `isr.contains` | `PartitionChangeBuilder.isValidNewLeader` |
| 写入元数据并通知 | `doElectLeaderForPartitions` 调 `updateLeaderAndIsr`，再发 `LeaderAndIsr` | 追加 `PartitionChangeRecord`，Broker 拉取元数据 |
| Controller 自身选主 | `KafkaController.elect` | `ControllerServer` + Raft Quorum |

关键源码：

- [Election.scala:26](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/Election.scala#L26)
- [Election.scala:109](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/Election.scala#L109)（Preferred）
- [PartitionStateMachine.scala:366](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L366)（真正执行选举）
- [PartitionStateMachine.scala:531](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L531)（候选算法）
- [KafkaController.scala:909](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/KafkaController.scala#L909)（选举入口）
- [PartitionChangeBuilder.java:263](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L263)（KRaft 选主）
- [PartitionChangeBuilder.java:330](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L330)（候选合法性）
- [ReplicationControlManager.java:1289](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java#L1289)（Broker fenced）
- [ReplicationControlManager.java:1821](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java#L1821)（生成 Leader/ISR 变更）

ZK 候选算法：

[PartitionStateMachine.scala:531](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/PartitionStateMachine.scala#L531)

```scala
object PartitionLeaderElectionAlgorithms {
  def offlinePartitionLeaderElection(assignment: Seq[Int], isr: Seq[Int],
                                     liveReplicas: Set[Int],
                                     uncleanLeaderElectionEnabled: Boolean,
                                     controllerContext: ControllerContext): Option[Int] = {
    // 按 AR 顺序，找第一个“存活且在 ISR 中”的副本
    assignment.find(id => liveReplicas.contains(id) && isr.contains(id)).orElse {
      // ISR 中没有可用副本时，才考虑 Unclean 选举
      if (uncleanLeaderElectionEnabled) {
        val leaderOpt = assignment.find(liveReplicas.contains)
        if (leaderOpt.isDefined)
          controllerContext.stats.uncleanLeaderElectionRate.mark()
        leaderOpt
      } else {
        None
      }
    }
  }
}
```

KRaft 候选算法：

[PartitionChangeBuilder.java:263](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L263)

```java
private ElectionResult electAnyLeader() {
    // 当前 Leader 仍然合法，就不换
    if (isValidNewLeader(partition.leader)) {
        return new ElectionResult(partition.leader, false);
    }

    // 按 targetReplicas 顺序，找第一个合法副本
    Optional<Integer> onlineLeader = targetReplicas.stream()
            .filter(this::isValidNewLeader)
            .findFirst();
    if (onlineLeader.isPresent()) {
        return new ElectionResult(onlineLeader.get(), false);
    }

    // ISR/ELR 都没有可用副本时，才考虑 lastKnownELR / Unclean
    if (canElectLastKnownLeader()) {
        return new ElectionResult(partition.lastKnownElr[0], true);
    }

    if (election == Election.UNCLEAN) {
        Optional<Integer> uncleanLeader = targetReplicas.stream()
                .filter(replica -> isAcceptableLeader.test(replica))
                .findFirst();
        if (uncleanLeader.isPresent()) {
            return new ElectionResult(uncleanLeader.get(), true);
        }
    }

    return new ElectionResult(NO_LEADER, false);
}
```

合法性判断：

[PartitionChangeBuilder.java:330](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L330)

```java
private boolean isValidNewLeader(int replica) {
    // 必须在 ISR 中；只有 ISR 为空时才允许从 ELR 中选
    return (targetIsr.contains(replica) ||
            (targetIsr.isEmpty() && targetElr.contains(replica))) &&
            isAcceptableLeader.test(replica);
}
```

#### 2. 5 台 Broker 的基线布局

假设集群有 5 台 Broker：

```text
Broker 1, 2, 3, 4, 5
RF = 3
min.insync.replicas = 2
unclean.leader.election.enable = false
```

Topic `orders` 有 3 个分区：

| 分区 | AR（副本顺序） | 初始 ISR | 初始 Leader |
|---|---|---|---|
| orders-0 | [1, 2, 3] | [1, 2, 3] | 1 |
| orders-1 | [2, 3, 4] | [2, 3, 4] | 2 |
| orders-2 | [3, 4, 5] | [3, 4, 5] | 3 |

AR 顺序很重要：`AR[0]` 是 Preferred Replica；默认选举按 AR 顺序找第一个“存活且在 ISR 中”的副本。

#### 3. 例 1：Broker 1 故障

```text
orders-0：AR [1,2,3]，ISR [1,2,3]，Leader 1
存活副本：{2,3,4,5}
```

选举过程：

1. Broker 1 被判定离线；
2. ISR 收缩为 `[2,3]`；
3. 按 AR 顺序检查：
   - 1：不存活，跳过；
   - 2：存活且在 ISR → 选 2；
4. Leader 从 1 切到 2，Leader Epoch +1；
5. orders-1、orders-2 的 Leader（2、3）不受影响。

ZK 代码对应：

```text
assignment = [1,2,3]
isr        = [1,2,3]
live       = {2,3,4,5}

assignment.find(live && isr)
  → 1? 不在 live
  → 2? 在 live 且在 isr → 选 2
```

KRaft 代码对应：

```text
targetReplicas = [1,2,3]
targetIsr（移除 Broker 1 后）= [2,3]
electAnyLeader：
  → currentLeader=1 不合法
  → stream [1,2,3] 找 isValidNewLeader
  → 2 在 targetIsr 且 active → 选 2
```

#### 4. 例 2：Broker 2 也故障

```text
orders-0：ISR [2,3] → 移除 2 → [3]，Leader 3
orders-1：AR [2,3,4]，ISR [3,4]，Leader 2 故障
```

选举结果：

- orders-0：ISR 只剩 `[3]`，Leader 切到 3；但 `ISR=1 < min.insync.replicas=2`，**写入会失败**，返回 `NOT_ENOUGH_REPLICAS`；
- orders-1：AR `[2,3,4]`，2 不存活，3 存活且在 ISR → Leader 切到 3；
- 此时 Broker 3 同时是 orders-0、orders-1 的 Leader；
- orders-2 仍由 Broker 3 领导（未受影响）。

#### 5. 例 3：Broker 3 也故障，4/5 能不能救？

```text
orders-0：AR [1,2,3]
Broker 1、2、3 都挂了
Broker 4、5 存活
```

注意：**Broker 4、5 不在 orders-0 的 AR 中，不能当 Leader。**

结果：

- ISR 为空；
- `unclean=false`：没有 Leader，分区离线；
- `unclean=true`：仍然没有用，因为 AR `[1,2,3]` 中没有存活副本；
- 只有 Broker 1/2/3 中任意一个恢复，才可能重新选主。

这就是“5 台 Broker”不代表“任意 Broker 都能当某个分区的 Leader”：**只有该分区 AR 中的副本才有资格**。

#### 6. 例 4：Unclean 选举需要“AR 中有存活副本”

把 orders-2 改成：

```text
orders-2：AR [3,4,5]，ISR [3,4]，Leader 3
Broker 3、4 故障
Broker 5 存活，但不在 ISR
```

- `unclean=false`：ISR 为空，分区离线；
- `unclean=true`：AR 中 5 存活，选 5 为 Leader，**可能丢失已提交消息**；
- 新 ISR 通常只包含 5，并标记为 recovering（取决于版本/leader recovery 状态）。

#### 7. 例 5：Preferred Leader 选举

```text
orders-0：AR [1,2,3]
Broker 1 故障后，Leader 变成 2
Broker 1 恢复并追上 ISR
```

此时：

- `AR[0] = 1`；
- 手动或自动 Preferred 选举会选 1；
- 如果 1 不在 ISR，则返回 `PREFERRED_LEADER_NOT_AVAILABLE`，Leader 保持 2。

#### 8. 例 6：Controlled Shutdown

Broker 1 正常重启：

- Broker 1 发送 Controlled Shutdown；
- Controller 在选 Leader 时排除正在关闭的 Broker；
- orders-0 Leader 从 1 切到 2；
- orders-1、orders-2 不受影响；
- 如果 Controlled Shutdown 超时，Broker 1 直接停止，则走普通故障选举。

#### 9. 一句话总结

> **选新 Leader 的源码入口：ZK 看 `PartitionStateMachine` + `PartitionLeaderElectionAlgorithms`，KRaft 看 `PartitionChangeBuilder`；两者默认都按 AR 顺序从 ISR 中选第一个可用副本，只有 ISR 不可用时才考虑 Unclean/ELR。5 台 Broker 的例子说明：副本不在 AR 中就不能当选，ISR 为空且没有可用的 AR 副本时，分区只能离线。**

---

## Q7. Consumer Rebalance 流程与优化？

**面试官：** 消费者组什么时候会 Rebalance？为什么 Rebalance 期间容易重复消费？

### 一句话结论

classic 协议的 Rebalance 是 **JoinGroup + SyncGroup**：Coordinator 选 Leader，Leader 执行 assignor，SyncGroup 下发分配；`max.poll.interval.ms` 超时、心跳失败、成员变化都会触发。

### 源码讲解

**（1）joinGroupIfNeeded：先 onJoinPrepare，再 JoinGroup/SyncGroup，最后 onJoinComplete**

[AbstractCoordinator.java:456](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L456)

```java
// 说明：Rebalance 主流程：onJoinPrepare → JoinGroup → onJoinComplete
boolean joinGroupIfNeeded(final Timer timer) {
    while (rejoinNeededOrPending()) {
        if (!ensureCoordinatorReady(timer)) {
            return false;
        }

        // call onJoinPrepare if needed. We set a flag to make sure that we do not call it a second
        // time if the client is woken up before a pending rebalance completes. This must be called
        // on each iteration of the loop because an event requiring a rebalance (such as a metadata
        // refresh which changes the matched subscription set) can occur while another rebalance is
        // still in progress.
        if (needsJoinPrepare) {
            // need to set the flag before calling onJoinPrepare since the user callback may throw
            // exception, in which case upon retry we should not retry onJoinPrepare either.
            needsJoinPrepare = false;
            // return false when onJoinPrepare is waiting for committing offset
            if (!onJoinPrepare(timer, generation.generationId, generation.memberId)) {
                needsJoinPrepare = true;
                //should not initiateJoinGroup if needsJoinPrepare still is true
                return false;
            }
        }

        final RequestFuture<ByteBuffer> future = initiateJoinGroup();
        client.poll(future, timer);
        if (!future.isDone()) {
            // we ran out of time
            return false;
        }
```

**（2）onJoinComplete 更新分配并触发回调**

[ConsumerCoordinator.java:400](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L400)

```java
// 说明：把 Coordinator 下发的 assignment 写入 SubscriptionState，并触发回调
// The leader may have assigned partitions which match our subscription pattern, but which
// were not explicitly requested, so we update the joined subscription here.
maybeUpdateJoinedSubscription(assignedPartitions);

// Catch any exception here to make sure we could complete the user callback.
firstException.compareAndSet(null, invokeOnAssignment(assignor, assignment));

// Reschedule the auto commit starting from now
if (autoCommitEnabled)
    this.nextAutoCommitTimer.updateAndReset(autoCommitIntervalMs);

// 更新内存中的分区分配
subscriptions.assignFromSubscribed(assignedPartitions);

// Add partitions that were not previously owned but are now assigned
firstException.compareAndSet(null, rebalanceListenerInvoker.invokePartitionsAssigned(addedPartitions));
```

**（3）Heartbeat 线程检测 max.poll.interval 超时**

[AbstractCoordinator.java:1498](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L1498)

```java
// 说明：max.poll.interval.ms 超时，Heartbeat 线程主动离组
} else if (heartbeat.pollTimeoutExpired(now)) {
    log.warn("consumer poll timeout has expired. This means the time between subsequent calls to poll() " +
            "was longer than the configured max.poll.interval.ms, which typically implies that " +
            "the poll loop is spending too much time processing messages. You can address this " +
            "either by increasing max.poll.interval.ms or by reducing the maximum size of batches " +
            "returned in poll() with max.poll.records.");

    maybeLeaveGroup("consumer poll timeout has expired.");
}
```

### 触发条件

- 新消费者加入/离开；
- 订阅 Topic 或分区数变化；
- 心跳失败、会话超时；
- `max.poll.interval.ms` 超时；
- 静态成员重启或被 fenced。

### 优化手段

- `CooperativeStickyAssignor`：增量撤销，减少 stop-the-world；
- `group.instance.id` 静态成员：重启不触发 Rebalance；
- 控制 `max.poll.records`，避免单次处理过久；
- 处理逻辑异步化，但注意 offset 提交时机；
- 3.7 可选 KIP-848：服务端分配，减少客户端 Rebalance 停顿。

### 边界与追问

- **`session.timeout.ms` 与 `max.poll.interval.ms` 的区别**：前者是 Broker 判定成员死亡的超时；后者是客户端 Heartbeat 线程判定“应用处理太慢”的超时。
- **为什么容易重复消费？** Rebalance 前自动提交的是 position，不是“处理完成”；新成员从 committed offset 继续，可能重放未处理完的消息。

### Q7 追问：消费者组 Rebalance 的目的是什么？

**结论：Rebalance 的目的不是“搬数据”，而是“重新分配分区所有权”。**

它要解决的是：

1. **保证组内每个分区同一时刻只被一个消费者消费**；
2. **在成员变化时做负载均衡**（扩容、缩容、滚动发布）；
3. **在成员故障时做故障转移**，让分区继续有人消费；
4. **适应订阅和元数据变化**（新增 Topic、分区扩容、正则订阅匹配到新 Topic）。

Kafka 设计文档的原话：

[docs/design.html:208](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/docs/design.html#L208)

```html
<p>
Kafka handles this differently. Our topic is divided into a set of totally ordered partitions,
each of which is consumed by exactly one consumer within each subscribing consumer group at any given time.
This means that the position of a consumer in each partition is just a single integer,
the offset of the next message to consume.
</p>
```

这句话就是 Rebalance 的核心目标：**同一消费者组内，一个分区在任意时刻只属于一个消费者**。这样每个分区的消费位置只需要一个 offset，提交和恢复都很简单。

#### 为什么需要“重新分配”？

因为组成员和订阅会变化：

[ConsumerCoordinator.java:869](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L869)

```java
public boolean rejoinNeededOrPending() {
    if (!subscriptions.hasAutoAssignedPartitions())
        return false;

    // 元数据变化：例如 Topic 分区数变化、正则订阅匹配到新 Topic
    if (assignmentSnapshot != null && !assignmentSnapshot.matches(metadataSnapshot)) {
        final String fullReason = String.format("cached metadata has changed from %s at the beginning of the rebalance to %s",
                assignmentSnapshot, metadataSnapshot);
        requestRejoinIfNecessary("cached metadata has changed", fullReason);
        return true;
    }

    // 订阅变化：例如 subscribe() 了新的 Topic
    if (joinedSubscription != null && !joinedSubscription.equals(subscriptions.subscription())) {
        final String fullReason = String.format("subscription has changed from %s at the beginning of the rebalance to %s",
                joinedSubscription, subscriptions.subscription());
        requestRejoinIfNecessary("subscription has changed", fullReason);
        return true;
    }

    return super.rejoinNeededOrPending();
}
```

#### Rebalance 具体“分配”的是什么？

不是分配消息，而是分配 **TopicPartition 集合**。Rebalance 完成后：

[ConsumerCoordinator.java:400](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L400)

```java
// 先更新订阅状态
maybeUpdateJoinedSubscription(assignedPartitions);

// 触发 ConsumerRebalanceListener.onPartitionsAssigned
firstException.compareAndSet(null, invokeOnAssignment(assignor, assignment));

// 重置自动提交计时器
if (autoCommitEnabled)
    this.nextAutoCommitTimer.updateAndReset(autoCommitIntervalMs);

// 把 Coordinator 下发的 assignment 写入 SubscriptionState
subscriptions.assignFromSubscribed(assignedPartitions);

// 回调“新增分区”
firstException.compareAndSet(null, rebalanceListenerInvoker.invokePartitionsAssigned(addedPartitions));
```

`assignFromSubscribed` 只是更新内存中的分区集合：

[SubscriptionState.java:272](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/SubscriptionState.java#L272)

```java
// 说明：把新的分区分配写入 SubscriptionState
public synchronized void assignFromSubscribed(Collection<TopicPartition> assignments) {
    if (!this.hasAutoAssignedPartitions())
        throw new IllegalArgumentException("Attempt to dynamically assign partitions while manual assignment in use");

    Map<TopicPartition, TopicPartitionState> assignedPartitionStates = new HashMap<>(assignments.size());
    for (TopicPartition tp : assignments) {
        TopicPartitionState state = this.assignment.stateValue(tp);
        if (state == null)
            state = new TopicPartitionState();
        assignedPartitionStates.put(tp, state);
    }

    assignmentId++;
    this.assignment.set(assignedPartitionStates);
}
```

所以 Rebalance 的产物是“**新的分区归属关系**”，不是“把消息从一台 Broker 搬到另一台”。

#### 为什么 Rebalance 有代价？

- Rebalance 前通常要先提交 offset、撤销旧分区（`onJoinPrepare`），再重新加入；
- Eager 协议会 stop-the-world，所有成员先放弃全部分区；
- 重平衡期间消费可能停顿，未提交的 offset 可能被重放；
- 所以才有 `CooperativeStickyAssignor`、静态成员、KIP-848 等优化。

#### 一句话记法

> **Rebalance 是为了在“成员/订阅/分区变化”时，重新决定“哪个消费者负责哪些分区”，从而保证组内分区唯一消费、负载均衡和故障转移；它分配的是分区所有权，不是消息数据。**

---

## Q8. position 和 committed offset 的区别？

**面试官：** 自动提交会不会导致消息丢失？at-least-once 到底怎么来的？

### 一句话结论

**position 是内存中的下一条读取位置；committed offset 是提交到 `__consumer_offsets` 的恢复位置。** 自动提交提交的是 position，不是“处理完成”。

### 源码讲解

**（1）FetchCollector 在返回记录前推进 position**

[FetchCollector.java:176](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java#L176)

```java
// 说明：记录返回给用户前先推进 position
if (nextInLineFetch.nextFetchOffset() > position.offset) {
    SubscriptionState.FetchPosition nextPosition = new SubscriptionState.FetchPosition(
            nextInLineFetch.nextFetchOffset(),
            nextInLineFetch.lastEpoch(),
            position.currentLeader);
    log.trace("Updating fetch position from {} to {} for partition {} and returning {} records from `poll()`",
            position, nextPosition, tp, partRecords.size());
    subscriptions.position(tp, nextPosition);
    positionAdvanced = true;
}
```

所以消息返回给用户时，position 已经前进了；如果用户处理失败，内存 position 不会自动回退。

**（2）自动提交按 interval 提交 position**

[ConsumerCoordinator.java:1152](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1152)

```java
// 说明：按 auto.commit.interval.ms 自动提交 position
public void maybeAutoCommitOffsetsAsync(long now) {
    if (autoCommitEnabled) {
        nextAutoCommitTimer.update(now);
        if (nextAutoCommitTimer.isExpired()) {
            nextAutoCommitTimer.reset(autoCommitIntervalMs);
            autoCommitOffsetsAsync();
        }
    }
}
```

**（3）Broker 端写入 `__consumer_offsets`**

[GroupMetadataManager.scala:485](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupMetadataManager.scala#L485)

```scala
// 说明：把 committed offset 写成 __consumer_offsets 记录
val records = generateOffsetRecords(magicOpt.get, isTxnOffsetCommit, group.groupId,
  offsetTopicPartition, filteredOffsetMetadata, producerId, producerEpoch)
val putCacheCallback = createPutCacheCallback(isTxnOffsetCommit, group, consumerId, offsetMetadata,
  filteredOffsetMetadata, responseCallback, producerId, records)

val verificationGuards = verificationGuard.map(guard => offsetTopicPartition -> guard).toMap

if (isTxnOffsetCommit) {
  addProducerGroup(producerId, group.groupId)
  group.prepareTxnOffsetCommit(producerId, offsetMetadata)
} else {
  group.prepareOffsetCommit(offsetMetadata)
}

appendForGroup(group, records, requestLocal, putCacheCallback, verificationGuards)
```

### 语义推导

| 处理方式 | 失败场景 | 语义 |
|---|---|---|
| 先提交 offset，再处理 | 提交后、处理前崩溃 | 至多一次 |
| 先处理，再提交 offset | 处理后、提交前崩溃 | 至少一次 |
| 事务 + `sendOffsetsToTransaction` | 事务提交/中止 | Kafka 内精确一次 |

### 边界与追问

- **自动提交能实现 at-least-once 吗？** 可以，但前提是每次 poll 返回的数据在下一次 poll 或 close 前处理完；否则提交的 offset 可能超过实际处理进度，导致消息被跳过。
- **需要精确控制时**：关闭 `enable.auto.commit`，处理完再手动 `commitSync/commitAsync`。

### Q8 追问：重启后如何知道消费到哪？服务端怎么知道新消费者消费了哪些？

**一句话结论：** 服务端**不记录“每条消息是否被消费”**，只记录消费者主动提交的 **committed offset**。新消费者重启后，先拿到分区分配，再向 GroupCoordinator 发 `OffsetFetch`，从 `__consumer_offsets` 恢复每个分区的 committed offset。

#### 1. committed offset 存在哪里？

存在内部 Topic `__consumer_offsets`：

- Key：`(group.id, topic, partition)`
- Value：committed offset、metadata、leader epoch、commit timestamp 等

[Topic.java:29](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/internals/Topic.java#L29)

```java
// 说明：消费者位移存储在内部 Topic __consumer_offsets
public static final String GROUP_METADATA_TOPIC_NAME = "__consumer_offsets";
```

这个 Topic 是 compact 的：每个 `(group, partition)` 只保留最新一次提交。

#### 2. 消费者重启后的恢复流程

```text
Consumer 启动
  → subscribe / assign
  → 加入组，拿到分区分配
  → updateFetchPositions()
      → 发现分区没有 position
      → 向 GroupCoordinator 发 OffsetFetch
      → Coordinator 从 __consumer_offsets 缓存返回 committed offset
      → 把 position 设置为 committed offset
  → 从 position 开始 Fetch
```

客户端入口：

[LegacyKafkaConsumer.java:1176](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L1176)

```java
private boolean updateFetchPositions(final Timer timer) {
    // 1. 如果 Leader 变化导致日志截断，先校验 position
    offsetFetcher.validatePositionsIfNeeded();

    cachedSubscriptionHasAllFetchPositions = subscriptions.hasAllFetchPositions();
    if (cachedSubscriptionHasAllFetchPositions) return true;

    // 2. 没有 position 的分区，去 Coordinator 拉 committed offset
    if (coordinator != null && !coordinator.initWithCommittedOffsetsIfNeeded(timer)) return false;

    // 3. 没有 committed offset 的分区，按 auto.offset.reset 标记重置
    subscriptions.resetInitializingPositions();

    // 4. 发送 ListOffsets，把重置位置写回 position
    offsetFetcher.resetPositionsIfNeeded();

    return true;
}
```

拉取 committed offset：

[ConsumerCoordinator.java:917](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L917)

```java
public Map<TopicPartition, OffsetAndMetadata> fetchCommittedOffsets(final Set<TopicPartition> partitions,
                                                                    final Timer timer) {
    if (partitions.isEmpty()) return Collections.emptyMap();

    long attempts = 0L;
    do {
        if (!ensureCoordinatorReady(timer)) return null;

        // 向 GroupCoordinator 发送 OffsetFetch
        final RequestFuture<Map<TopicPartition, OffsetAndMetadata>> future;
        if (pendingCommittedOffsetRequest != null) {
            future = pendingCommittedOffsetRequest.response;
        } else {
            future = sendOffsetFetchRequest(partitions);
            pendingCommittedOffsetRequest = new PendingCommittedOffsetRequest(partitions, generationForOffsetRequest, future);
        }
        client.poll(future, timer);

        if (future.isDone()) {
            pendingCommittedOffsetRequest = null;
            if (future.succeeded()) {
                return future.value();
            } else if (!future.isRetriable()) {
                throw future.exception();
            } else {
                timer.sleep(retryBackoff.backoff(attempts++));
            }
        } else {
            return null;
        }
    } while (timer.notExpired());
    return null;
}
```

拿到 offset 后，设置 position：

[ConsumerUtils.java:179](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerUtils.java#L179)

```java
// 说明：把 committed offset 设为新的 position
public static void refreshCommittedOffsets(final Map<TopicPartition, OffsetAndMetadata> offsetsAndMetadata,
                                           final ConsumerMetadata metadata,
                                           final SubscriptionState subscriptions) {
    for (final Map.Entry<TopicPartition, OffsetAndMetadata> entry : offsetsAndMetadata.entrySet()) {
        final TopicPartition tp = entry.getKey();
        final OffsetAndMetadata offsetAndMetadata = entry.getValue();
        if (offsetAndMetadata != null) {
            entry.getValue().leaderEpoch().ifPresent(epoch -> metadata.updateLastSeenEpochIfNewer(tp, epoch));

            if (subscriptions.isAssigned(tp)) {
                final ConsumerMetadata.LeaderAndEpoch leaderAndEpoch = metadata.currentLeader(tp);
                final SubscriptionState.FetchPosition position = new SubscriptionState.FetchPosition(
                        offsetAndMetadata.offset(), offsetAndMetadata.leaderEpoch(), leaderAndEpoch);
                subscriptions.seekUnvalidated(tp, position);
                log.info("Setting offset for partition {} to the committed offset {}", tp, position);
            }
        }
    }
}
```

#### 3. 服务端怎么知道“新消费者消费了哪些”？

服务端**不知道每条记录是否被消费**，它只知道：

```text
group=g1, partition=orders-0, committed offset=100
```

含义是：

- 0-99 被视为“已消费/已提交”；
- 下一次从 100 开始。

Coordinator 从内存缓存返回：

[GroupCoordinator.scala:1093](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupCoordinator.scala#L1093)

```scala
def handleFetchOffsets(
  groupId: String,
  requireStable: Boolean,
  partitions: Option[Seq[TopicPartition]] = None
): (Errors, Map[TopicPartition, OffsetFetchResponse.PartitionData]) = {
  validateGroupStatus(groupId, ApiKeys.OFFSET_FETCH) match {
    case Some(error) => error -> Map.empty
    case None =>
      // 直接返回；即使组当前没有活跃成员，也允许读取已提交 offset
      (Errors.NONE, groupManager.getOffsets(groupId, requireStable, partitions))
  }
}
```

`GroupMetadataManager.getOffsets` 从 `groupMetadataCache` 读取：

[GroupMetadataManager.scala:506](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupMetadataManager.scala#L506)

```scala
def getOffsets(groupId: String, requireStable: Boolean,
               topicPartitionsOpt: Option[Seq[TopicPartition]]): Map[TopicPartition, PartitionData] = {
  val group = groupMetadataCache.get(groupId)
  if (group == null) {
    // 组不存在：返回 INVALID_OFFSET，客户端会按 auto.offset.reset 处理
    topicPartitionsOpt.getOrElse(Seq.empty[TopicPartition]).map { topicPartition =>
      val partitionData = new PartitionData(OffsetFetchResponse.INVALID_OFFSET,
        Optional.empty(), "", Errors.NONE)
      topicPartition -> partitionData
    }.toMap
  } else {
    group.inLock {
      topicPartitionsOpt.getOrElse(group.allOffsets.keySet).map { topicPartition =>
        group.offset(topicPartition) match {
          case None =>
            new PartitionData(OffsetFetchResponse.INVALID_OFFSET,
              Optional.empty(), "", Errors.NONE)
          case Some(offsetAndMetadata) =>
            new PartitionData(offsetAndMetadata.offset,
              offsetAndMetadata.leaderEpoch, offsetAndMetadata.metadata, Errors.NONE)
        }
      }.toMap
    }
  }
}
```

Coordinator 启动时会从 `__consumer_offsets` 加载 group 和 offset 到缓存：

[GroupMetadataManager.scala:760](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/coordinator/group/GroupMetadataManager.scala#L760)

```scala
private def loadGroup(group: GroupMetadata,
                      offsets: Map[TopicPartition, CommitRecordMetadataAndOffset],
                      pendingTransactionalOffsets: Map[Long, mutable.Map[TopicPartition, CommitRecordMetadataAndOffset]]): Unit = {
    // offsets 先于 group 放入缓存，保证客户端看到一致的视图
    group.initializeOffsets(offsets, pendingTransactionalOffsets.toMap)

    val currentGroup = addGroup(group)
    if (group != currentGroup)
      debug(s"Attempt to load group ${group.groupId} from log with generation ${group.generationId} failed " +
        s"because there is already a cached group with generation ${currentGroup.generationId}")
}
```

所以：

- **服务端只保存 group 级别的 committed offset，不保存“每条消息的消费状态”**；
- 新消费者只是“继承”这个 group 在该分区上的 committed offset；
- 如果消费者没提交就崩溃，下次会从旧 committed offset 重放；
- 如果消费者提交了超过实际处理进度的 offset，重启后就会跳过未处理消息。

#### 4. 示例：消费到 99，committed offset 是多少？

```text
Topic: orders
Partition: 0
Group: g1
Consumer 处理到 offset 99
```

正确提交：

```text
committed offset = 100
```

含义：0-99 已处理，下一条读 100。

重启后：

```text
OffsetFetch(g1, orders-0) → 100
position = 100
Fetch(from=100)
```

不会重复读 0-99。

如果只处理到 79，却提交了 100：

```text
重启后从 100 开始 → 80-99 永远不会被消费 → 数据丢失
```

如果处理到 99，但只提交了 80：

```text
重启后从 80 开始 → 80-99 被重复消费 → 至少一次语义
```

#### 5. 如何从头重新消费？

##### 方式 1：`seek()` 指定 offset

[LegacyKafkaConsumer.java:752](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L752)

```java
public void seek(TopicPartition partition, long offset) {
    if (offset < 0)
        throw new IllegalArgumentException("seek offset must not be a negative number");

    acquireAndEnsureOpen();
    try {
        // 构造一个新的 position，next fetch 从该 offset 开始
        SubscriptionState.FetchPosition newPosition = new SubscriptionState.FetchPosition(
                offset,
                Optional.empty(), // 不校验 leader epoch
                this.metadata.currentLeader(partition));
        this.subscriptions.seekUnvalidated(partition, newPosition);
    } finally {
        release();
    }
}
```

示例：

```java
consumer.subscribe(List.of("orders"));
consumer.poll(Duration.ofMillis(100));

for (TopicPartition tp : consumer.assignment()) {
    consumer.seek(tp, 0);   // 从 0 重新消费
}

while (true) {
    ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
    // 业务处理
}
```

注意：

- `seek()` 只改内存 position，**不会改 committed offset**；
- 如果之后自动提交，新的 position 会被提交；
- 如果 Rebalance 后分区被重新分配，`seek` 可能失效，建议在 `onPartitionsAssigned` 里 seek。

##### 方式 2：`seekToBeginning` / `seekToEnd`

[LegacyKafkaConsumer.java:797](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/LegacyKafkaConsumer.java#L797)

```java
// 说明：seekToBeginning 标记 EARLIEST，后续通过 ListOffsets 定位
public void seekToBeginning(Collection<TopicPartition> partitions) {
    if (partitions == null)
        throw new IllegalArgumentException("Partitions collection cannot be null");

    acquireAndEnsureOpen();
    try {
        Collection<TopicPartition> parts = partitions.size() == 0 ? subscriptions.assignedPartitions() : partitions;
        subscriptions.requestOffsetReset(parts, OffsetResetStrategy.EARLIEST);
    } finally {
        release();
    }
}
```

`seekToBeginning` 只是标记 `EARLIEST`，后续通过 `ListOffsets` 真正定位到日志起点。

##### 方式 3：重置消费组 committed offset

当消费组没有活跃成员时，可以用命令行把 committed offset 重置：

```bash
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group g1 --topic orders \
  --reset-offsets --to-earliest --execute
```

也可以：

```bash
# 重置到指定 offset
--reset-offsets --to-offset 0

# 重置到某个时间点
--reset-offsets --to-datetime 2026-01-01T00:00:00.000

# 删除 offset，让 auto.offset.reset 重新生效
--delete-offsets --group g1 --topic orders
```

##### 方式 4：换一个新的 group.id

新 group 没有任何 committed offset，第一次消费会按 `auto.offset.reset` 决定起点：

```properties
group.id=g1-replay
auto.offset.reset=earliest
```

---

#### 6. 一个常见误区

> `auto.offset.reset=earliest` 不会让已有 committed offset 的 group 从头消费。

`auto.offset.reset` 只在以下情况生效：

- 该 group 在该分区**没有 committed offset**；
- committed offset 越界（`OFFSET_OUT_OF_RANGE`），且策略允许重置。

已有 committed offset 时，Consumer 会优先使用 committed offset。想从头消费，必须：

- `seek` / `seekToBeginning`；
- 或重置/删除 group offset；
- 或换新的 group.id。

#### 7. 源码链路总结

```text
Consumer 启动
  → LegacyKafkaConsumer.updateFetchPositions
  → ConsumerCoordinator.initWithCommittedOffsetsIfNeeded
  → ConsumerCoordinator.fetchCommittedOffsets
  → OffsetFetch → GroupCoordinator.handleFetchOffsets
  → GroupMetadataManager.getOffsets（从 __consumer_offsets 加载的缓存）
  → ConsumerUtils.refreshCommittedOffsets
  → SubscriptionState.seekUnvalidated(position=commit)
  → Fetcher 从 position 开始 Fetch
```

---

## Q9. KRaft 和 ZooKeeper 模式的区别？

**面试官：** KRaft 只是把 ZK 换成一个 Raft 吗？分区 Leader 选举也变成 Raft 了吗？

### 一句话结论

KRaft 把元数据管理统一成一条复制日志；Controller 用 Raft 选主，但**分区 Leader 选举仍由 Controller 决策**，不是每个分区跑 Raft。

### 源码讲解

**（1）KRaft 的角色启动**

[KafkaRaftServer.scala:50](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaRaftServer.scala#L50)

```scala
// 说明：KRaft 按 process.roles 决定启动 Broker/Controller
class KafkaRaftServer(
  config: KafkaConfig,
  time: Time,
) extends Server with Logging {

  private val (metaPropsEnsemble, bootstrapMetadata) =
    KafkaRaftServer.initializeLogDirs(config, this.logger.underlying, this.logIdent)

  private val controllerQuorumVotersFuture = CompletableFuture.completedFuture(
    RaftConfig.parseVoterConnections(config.quorumVoters))

  private val sharedServer = new SharedServer(
    config,
    metaPropsEnsemble,
    time,
    metrics,
    controllerQuorumVotersFuture,
    new StandardFaultHandlerFactory(),
  )

  private val broker: Option[BrokerServer] = if (config.processRoles.contains(BrokerRole)) {
    Some(new BrokerServer(sharedServer))
  } else {
    None
  }
```

**（2）Controller 用 Raft Client 构建 QuorumController**

[ControllerServer.scala:241](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ControllerServer.scala#L241)

```scala
// 说明：Controller 通过 RaftClient 把元数据写入 Raft 日志
new QuorumController.Builder(config.nodeId, sharedServer.clusterId).
  setTime(time).
  setThreadNamePrefix(s"quorum-controller-${config.nodeId}-").
  setConfigSchema(configSchema).
  setRaftClient(raftManager.client).
  setQuorumFeatures(quorumFeatures).
  setDefaultReplicationFactor(config.defaultReplicationFactor.toShort).
  setDefaultNumPartitions(config.numPartitions.intValue()).
  setDefaultMinIsr(config.minInSyncReplicas.intValue()).
  setSessionTimeoutNs(TimeUnit.NANOSECONDS.convert(config.brokerSessionTimeoutMs.longValue(),
    TimeUnit.MILLISECONDS)).
  setLeaderImbalanceCheckIntervalNs(leaderImbalanceCheckIntervalNs).
```

**（3）Broker 通过心跳驱动 Controller 处理上下线**

[ReplicationControlManager.java:1520](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/ReplicationControlManager.java#L1520)

```java
// 说明：Broker 心跳驱动 Controller 处理 fenced/controlled shutdown
ControllerResult<BrokerHeartbeatReply> processBrokerHeartbeat(
        BrokerHeartbeatRequestData request,
        long registerBrokerRecordOffset
) {
    int brokerId = request.brokerId();
    long brokerEpoch = request.brokerEpoch();
    clusterControl.checkBrokerEpoch(brokerId, brokerEpoch);
    BrokerHeartbeatManager heartbeatManager = clusterControl.heartbeatManager();
    BrokerControlStates states = heartbeatManager.calculateNextBrokerState(
            brokerId, request, registerBrokerRecordOffset,
            () -> brokersToIsrs.hasLeaderships(brokerId));

    List<ApiMessageAndVersion> records = new ArrayList<>();
    if (states.current() != states.next()) {
        switch (states.next()) {
            case FENCED:
                handleBrokerFenced(brokerId, records);
                break;
            case UNFENCED:
                handleBrokerUnfenced(brokerId, brokerEpoch, records);
                break;
            case CONTROLLED_SHUTDOWN:
                handleBrokerInControlledShutdown(brokerId, brokerEpoch, records);
                break;
            case SHUTDOWN_NOW:
                handleBrokerFenced(brokerId, records);
                break;
        }
    }
```

### 对比表

| 维度 | ZooKeeper 模式 | KRaft 模式 |
|---|---|---|
| Controller 角色 | 普通 Broker 兼任 | 独立 Controller 进程/角色 |
| 选主方式 | 抢 `/controller` 临时节点 | Raft Quorum 选 Leader |
| 元数据存储 | ZooKeeper | `__cluster_metadata` 日志 |
| Broker 存活 | ZK 临时节点 | Controller 心跳 |
| 元数据传播 | `UpdateMetadataRequest` | 元数据日志 + Broker 拉取 |
| 分区 Leader 选举 | Controller 决策 | Controller 决策 |

### 边界与追问

- **KRaft 的 Raft 用于什么？** 只用于 Controller 元数据一致性，不是每个分区各跑一轮 Raft。
- **3.7 还用 ZK 吗？** 3.7 仍支持 ZK 模式，4.0 计划移除。
- **为什么故障切换更快？** 元数据是一条有序日志，Controller 切换后从日志/快照恢复状态机，Broker 增量拉取，避免 ZK watcher 风暴和全量同步。

### Q9 追问：为什么要引入 KRaft？解决了什么问题？KRaft 有什么缺点？

**一句话结论：** KRaft 的核心目标是**去掉 ZooKeeper 这个外部依赖，把元数据管理统一成“一条 Raft 复制的元数据日志 + 一个事件驱动的 Controller 状态机”**。它主要解决 ZK 模式下的运维复杂度、元数据扩展性和 Controller 故障恢复问题；但它不是数据面性能优化，也带来了 Quorum 运维、Controller 单线程、迁移成本等新问题。

#### 1. ZooKeeper 模式到底有哪些痛点？

ZK 模式不是“不能用”，而是随着集群规模变大，问题越来越明显：

| 痛点 | 具体表现 |
|---|---|
| **两个系统** | Kafka 之外还要部署、监控、升级、备份 ZooKeeper |
| **两套安全体系** | Broker↔ZK、Broker↔Broker、Client↔Broker 的认证/ACL 要分别维护 |
| **Controller 依赖 watcher** | Controller 监听大量 ZK 节点，元数据变化可能产生 watcher 风暴 |
| **Controller 故障恢复慢** | 新 Controller 要从 ZK 重新读取全量元数据，分区越多越慢 |
| **元数据扩展性有限** | ZK 的 znode 大小、watch 机制、全量状态加载都不适合超大集群 |
| **两个故障域** | ZK 挂了，Controller 不能工作；Kafka 挂了，ZK 还在但没意义 |
| **元数据不是一条可重放日志** | 状态分散在 ZK 节点里，排查、快照、迁移都更复杂 |

大集群里最典型的问题是：

- 几十万分区时，Controller 的 ZK watcher 和全量状态加载成为瓶颈；
- Controller 切换时，所有 Broker 都等新 Controller 重建元数据；
- 元数据变更不是“有序日志”，很难做增量同步和一致性验证。

#### 2. KRaft 怎么解决这些问题？

KRaft 的核心设计：

```text
Controller Quorum（Raft）
  → 元数据写入 __cluster_metadata 日志
  → Controller 状态机按日志顺序应用
  → Broker 通过 MetadataLoader 增量拉取元数据
  → Broker MetadataCache 更新
```

##### （1）去掉 ZooKeeper

[KafkaRaftServer.scala:50](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaRaftServer.scala#L50)

```scala
// 说明：KRaft 节点按角色启动 Broker/Controller
class KafkaRaftServer(
  config: KafkaConfig,
  time: Time,
) extends Server with Logging {

  private val (metaPropsEnsemble, bootstrapMetadata) =
    KafkaRaftServer.initializeLogDirs(config, this.logger.underlying, this.logIdent)

  private val controllerQuorumVotersFuture = CompletableFuture.completedFuture(
    RaftConfig.parseVoterConnections(config.quorumVoters))

  private val sharedServer = new SharedServer(
    config,
    metaPropsEnsemble,
    time,
    metrics,
    controllerQuorumVotersFuture,
    new StandardFaultHandlerFactory(),
  )

  private val broker: Option[BrokerServer] = if (config.processRoles.contains(BrokerRole)) {
    Some(new BrokerServer(sharedServer))
  } else {
    None
  }

  private val controller: Option[ControllerServer] = if (config.processRoles.contains(ControllerRole)) {
    Some(new ControllerServer(
      sharedServer,
      KafkaRaftServer.configSchema,
      bootstrapMetadata,
    ))
  } else {
    None
  }
```

`process.roles` 明确区分 `broker` 和 `controller`，不再需要 ZK 来协调角色。

##### （2）元数据变成一条可复制、可重放的日志

[MetadataLoader.java:56](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/image/loader/MetadataLoader.java#L56)

```java
// 说明：Broker 通过 RaftClient 增量跟踪 Controller 的元数据日志
/**
 * The MetadataLoader follows changes provided by a RaftClient, and packages them into metadata
 * deltas and images that can be consumed by publishers.
 *
 * The Loader maintains its own thread, which is used to make all callbacks into publishers. If a
 * publisher A is installed before B, A will receive all callbacks before B. This is also true if
 * A and B are installed as part of a list [A, B].
 *
 * Publishers should not modify any data structures passed to them.
 *
 * It is possible to change the list of publishers dynamically over time. Whenever a new publisher is
 * added, it receives a catch-up delta which contains the full state. Any publisher installed when the
 * loader is closed will itself be closed.
 */
public class MetadataLoader implements RaftClient.Listener<ApiMessageAndVersion>, AutoCloseable {
```

Broker 不再依赖 ZK watch，而是像 Raft Follower 一样从 Controller Quorum 拉取元数据日志，应用到本地 `MetadataCache`。

##### （3）Controller 状态机与快照

[QuorumController.java:179](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/QuorumController.java#L179)

```java
// 说明：Controller 是事件驱动的单线程状态机，元数据操作串行执行
public final class QuorumController implements Controller {
    /**
     * The maximum records that the controller will write in a single batch.
     */
    private final static int MAX_RECORDS_PER_BATCH = 10000;

    /**
     * The maximum records any user-initiated operation is allowed to generate.
     *
     * For now, this is set to the maximum records in a single batch.
     */
    final static int MAX_RECORDS_PER_USER_OP = MAX_RECORDS_PER_BATCH;
```

- Controller 是一个**单线程事件队列 + 状态机**；
- 所有元数据变更按顺序写入 Raft 日志；
- 状态机按日志顺序应用；
- 定期生成元数据快照，避免无限重放。

快照相关配置：

[KafkaConfig.scala:391](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaConfig.scala#L391)

```scala
// 说明：KRaft 元数据日志目录与快照阈值
val MetadataLogDirProp = "metadata.log.dir"
val MetadataSnapshotMaxNewRecordBytesProp = "metadata.log.max.record.bytes.between.snapshots"
val MetadataSnapshotMaxIntervalMsProp = "metadata.log.max.snapshot.interval.ms"
```

##### （4）Controller Quorum 选主

- 3 个 Controller 容忍 1 个故障；5 个容忍 2 个；
- Controller Leader 由 Raft 选出；
- 新 Leader 从元数据日志/快照恢复；
- 不需要 ZK 的 `/controller` 临时节点和 watcher 选举。

#### 3. KRaft 解决了什么？

| 问题 | KRaft 的改进 |
|---|---|
| 外部依赖 | 不再需要 ZooKeeper |
| 元数据扩展性 | 元数据日志 + 快照 + 增量拉取，适合大集群 |
| Controller 故障恢复 | 从日志/快照恢复，避免全量 ZK 读取 |
| 元数据一致性 | 单条 Raft 日志，顺序明确、可重放 |
| 安全/运维 | 一套 Kafka 安全体系，少一个系统 |
| 元数据传播 | Broker 增量拉取，减少全量更新和 watcher 风暴 |
| 未来演进 | 支持动态 Quorum、Topic ID、元数据版本等 |

#### 4. KRaft 有什么缺点？

KRaft 不是“免费午餐”，它把 ZK 的问题换成了 Quorum 的问题。

##### 缺点 1：Controller Quorum 是新的高可用边界

- 3 个 Controller 只能容忍 1 个故障；5 个容忍 2 个；
- 失去多数派后：
  - 不能选新 Controller；
  - 不能写元数据；
  - 不能处理 Broker 上下线、ISR 变更、分区 Leader 选举；
- 跨 DC 部署时，Quorum 多数派放在哪个 DC 很关键。

例如：

```text
Controller Quorum = [c1(A), c2(A), c3(B)]
```

DC-A 故障后只剩 c3，失去多数派，控制面不可用。

##### 缺点 2：Controller 仍然是单线程状态机

`QuorumController` 通过单个 `KafkaEventQueue` 串行处理事件：

- 元数据操作不会并行执行；
- 大量 Topic 创建、分区变更、ACL 变更可能排队；
- Controller 不是“加机器就能水平扩展”，Quorum 只是高可用，不是分片。

所以元数据密集型场景仍要关注 Controller 处理能力。

##### 缺点 3：元数据日志和快照需要额外运维

- `metadata.log.dir` 需要可靠的本地磁盘；
- 元数据日志会增长，需要快照；
- 快照过大时，Controller 恢复/加载会变慢；
- 需要监控 Quorum、日志、快照、Controller 事件队列等指标。

##### 缺点 4：不提升数据面性能

KRaft 只替换元数据控制面：

- Produce/Fetch 的吞吐、延迟主要取决于日志、Page Cache、零拷贝、副本复制；
- KRaft 不会让消息读写更快；
- 分区 Leader 选举仍然由 Controller 决策，不是每个分区跑 Raft。

##### 缺点 5：迁移和生态成本

- ZK → KRaft 需要迁移工具和双写/切换流程；
- 旧监控、自动化脚本、运维习惯需要调整；
- 3.7 仍处于 ZK 与 KRaft 并存阶段，4.0 才计划移除 ZK；
- 一些第三方工具/旧版本客户端对 KRaft 的支持需要确认。

##### 缺点 6：Controller-only 节点增加资源成本

生产环境通常推荐：

```text
3 个 Controller + N 个 Broker
```

Controller 节点需要独立部署、独立磁盘、独立监控；小集群可以合并角色，但大集群通常分开。

#### 5. 示例配置

```properties
# Controller 节点
process.roles=controller
node.id=1
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093
metadata.log.dir=/data/kafka-metadata

# Broker 节点
process.roles=broker
node.id=4
controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093
```

格式化并启动：

```bash
kafka-storage.sh random-uuid
kafka-storage.sh format -t <cluster-id> -c controller.properties
kafka-server-start.sh controller.properties
```

查看 Quorum：

```bash
kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

#### 6. 一句话总结

> **KRaft 是为了让 Kafka 不再依赖 ZooKeeper，把元数据变成一条可复制、可重放、可快照的 Raft 日志；它解决了 ZK 模式的运维复杂度和元数据扩展性问题，但代价是 Controller Quorum 的高可用边界、单线程 Controller、日志/快照运维和迁移成本。它优化的是控制面，不是数据面。**

---

## Q10. Kafka 为什么不支持读写分离？

**面试官：** 很多数据库读写分离，Kafka 为什么不让 Consumer 直接读 Follower？

### 一句话结论

Kafka 默认是 **Leader 读写模型**；Follower 读只是可选的“机架就近读”优化，不是通用读写分离，因为 Follower 可能滞后，无法提供强一致读。

### 源码讲解

**（1）Consumer 默认选 Leader，除非有 preferred read replica**

[AbstractFetch.java:355](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java#L355)

```java
// 说明：优先使用 preferred read replica，否则回到 Leader
Node selectReadReplica(final TopicPartition partition, final Node leaderReplica,
                       final long currentTimeMs) {
    Optional<Integer> nodeId = subscriptions.preferredReadReplica(partition, currentTimeMs);

    if (nodeId.isPresent()) {
        Optional<Node> node = nodeId.flatMap(id -> metadata.fetch().nodeIfOnline(partition, id));
        if (node.isPresent()) {
            return node.get();
        } else {
            requestMetadataUpdate(metadata, subscriptions, partition);
            return leaderReplica;
        }
    } else {
        return leaderReplica;
    }
}
```

**（2）Broker 在 FetchResponse 中返回 preferredReadReplica**

[KafkaApis.scala:896](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L896)

```scala
// 说明：FetchResponse 携带 Broker 选出的 preferredReadReplica
val partitionData = new FetchResponseData.PartitionData()
  .setPartitionIndex(tp.partition)
  .setErrorCode(maybeDownConvertStorageError(data.error).code)
  .setHighWatermark(data.highWatermark)
  .setLastStableOffset(lastStableOffset)
  .setLogStartOffset(data.logStartOffset)
  .setAbortedTransactions(abortedTransactions)
  .setRecords(data.records)
  .setPreferredReadReplica(data.preferredReadReplica.orElse(FetchResponse.INVALID_PREFERRED_REPLICA_ID))
```

**（3）Broker 端按 `replica.selector.class` 选择 preferred replica**

[ReplicaManager.scala:2674](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ReplicaManager.scala#L2674)

```scala
// 说明：通过 replica.selector.class 创建读副本选择器
protected def createReplicaSelector(): Option[ReplicaSelector] = {
  config.replicaSelectorClassName.map { className =>
    val tmpReplicaSelector: ReplicaSelector = CoreUtils.createObject[ReplicaSelector](className)
    tmpReplicaSelector.configure(config.originals())
    tmpReplicaSelector
  }
}
```

### 为什么不做通用读写分离？

1. **一致性**：Follower 可能落后，读 Follower 会读到更旧的数据。
2. **可见性边界**：HW/LSO 是 Leader 维护的；Follower 读需要额外处理滞后和事务可见性。
3. **故障处理**：Leader 负责 ISR、HW 推进、延迟操作；Follower 读不是默认路径。

### 边界与追问

- **Kafka 完全不支持 Follower 读吗？** 不是。KIP-392 支持 Preferred Read Replica：Broker 配置 `replica.selector.class`，Consumer 配置 `client.rack`，Broker 返回 `preferredReadReplica`。
- **适合场景**：跨 DC 消费、机架就近读、读流量大且能容忍轻微延迟。
- **不适合场景**：强一致读、事务读、刚写入就要读到。

### Q10 追问：KIP-392 解决了什么问题？怎么用？什么场景用？

**一句话结论：** KIP-392（Allow Consumers to Fetch from Closest Replica）让消费者可以从**同机架/同 DC 的 Follower** 读取数据，而不是所有读都跨 DC 打到 Leader，从而降低跨 DC 流量和延迟、减轻 Leader 读压力。

#### 1. 它解决什么问题？

默认情况下：

```text
Producer → Leader
Consumer → Leader
Follower → 只负责复制
```

如果 Leader 在 DC1，消费者在 DC2：

```text
DC2 Consumer ─────跨 DC─────→ DC1 Leader
```

问题：

- 跨 DC 带宽成本高；
- 读延迟高；
- Leader 同时承担生产写和跨 DC 读，压力大；
- 多 DC 读流量大时，Leader 成为瓶颈。

KIP-392 的目标：

```text
DC2 Consumer → DC2 Follower（同机架/同 DC）
Producer    → Leader
```

消费者“就近读”，Leader 只负责生产和必要的读。

#### 2. 它怎么工作？

##### 第一步：Consumer 告诉 Broker 自己在哪

Consumer 配置：

```properties
client.rack=dc2-rack1
```

[ConsumerConfig.java:233](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/ConsumerConfig.java#L233)

```java
// 说明：Consumer 上报自己所在 rack，供 Broker 选择就近副本
public static final String CLIENT_RACK_CONFIG = CommonClientConfigs.CLIENT_RACK_CONFIG;
```

##### 第二步：Broker 根据 rack 选 preferred replica

Broker 配置：

```properties
broker.rack=dc2-rack1
replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector
```

`RackAwareReplicaSelector` 的选择逻辑：

[ RackAwareReplicaSelector.java:32](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/replica/RackAwareReplicaSelector.java#L32)

```java
public Optional<ReplicaView> select(TopicPartition topicPartition,
                                    ClientMetadata clientMetadata,
                                    PartitionView partitionView) {
    if (clientMetadata.rackId() != null && !clientMetadata.rackId().isEmpty()) {
        Set<ReplicaView> sameRackReplicas = partitionView.replicas().stream()
                .filter(replicaInfo -> clientMetadata.rackId().equals(replicaInfo.endpoint().rack()))
                .collect(Collectors.toSet());
        if (sameRackReplicas.isEmpty()) {
            // 没有同 rack 副本：退回 Leader
            return Optional.of(partitionView.leader());
        } else {
            if (sameRackReplicas.contains(partitionView.leader())) {
                // Leader 本身就在同 rack：直接读 Leader
                return Optional.of(partitionView.leader());
            } else {
                // 否则选同 rack 中追得最紧的副本
                return sameRackReplicas.stream().max(ReplicaView.comparator());
            }
        }
    } else {
        // 客户端没有提供 rack：退回 Leader
        return Optional.of(partitionView.leader());
    }
}
```

Broker 还会过滤掉不适合作为读副本的 Follower：

[ReplicaManager.scala:1914](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/ReplicaManager.scala#L1914)

```scala
partition.remoteReplicas.foreach { replica =>
  val replicaState = replica.stateSnapshot
  if (partition.inSyncReplicaIds.contains(replica.brokerId) &&
      replicaState.logEndOffset >= fetchOffset &&
      replicaState.logStartOffset <= fetchOffset) {
    // 只有在 ISR、且 LEO 已经覆盖 fetchOffset、logStartOffset 不大于 fetchOffset 的副本
    // 才允许作为 preferred read replica
    replicaInfoSet.add(new DefaultReplicaView(
      replicaEndpoints.getOrElse(replica.brokerId, Node.noNode()),
      replicaState.logEndOffset,
      currentTimeMs - replicaState.lastCaughtUpTimeMs
    ))
  }
}
```

条件很关键：

- 必须在 ISR；
- Follower 的 LEO 必须 >= 消费者要读的 offset；
- Follower 的 logStartOffset 必须 <= 消费者要读的 offset。

否则说明 Follower 可能还没有消费者要的数据，不能选它。

##### 第三步：Broker 在 FetchResponse 中返回 preferredReadReplica

[KafkaApis.scala:896](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaApis.scala#L896)

```scala
// 说明：FetchResponse 携带 preferredReadReplica
val partitionData = new FetchResponseData.PartitionData()
  .setPartitionIndex(tp.partition)
  .setErrorCode(maybeDownConvertStorageError(data.error).code)
  .setHighWatermark(data.highWatermark)
  .setLastStableOffset(lastStableOffset)
  .setLogStartOffset(data.logStartOffset)
  .setAbortedTransactions(abortedTransactions)
  .setRecords(data.records)
  .setPreferredReadReplica(data.preferredReadReplica.orElse(FetchResponse.INVALID_PREFERRED_REPLICA_ID))
```

##### 第四步：Consumer 下次优先读这个副本

[AbstractFetch.java:355](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java#L355)

```java
// 说明：优先读 preferred read replica，否则回 Leader
Node selectReadReplica(final TopicPartition partition, final Node leaderReplica,
                       final long currentTimeMs) {
    Optional<Integer> nodeId = subscriptions.preferredReadReplica(partition, currentTimeMs);

    if (nodeId.isPresent()) {
        Optional<Node> node = nodeId.flatMap(id -> metadata.fetch().nodeIfOnline(partition, id));
        if (node.isPresent()) {
            return node.get();
        } else {
            requestMetadataUpdate(metadata, subscriptions, partition);
            return leaderReplica;
        }
    } else {
        return leaderReplica;
    }
}
```

preferred replica 有一个**租约**，过期或副本不可用就回到 Leader：

[FetchCollector.java:296](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/FetchCollector.java#L296)

```java
// 说明：preferred replica 有租约，过期/不可用就回 Leader
if (FetchResponse.isPreferredReplica(partition)) {
    subscriptions.updatePreferredReadReplica(completedFetch.partition, partition.preferredReadReplica(), () -> {
        long expireTimeMs = time.milliseconds() + metadata.metadataExpireMs();
        log.debug("Updating preferred read replica for partition {} to {}, set to expire at {}",
                tp, partition.preferredReadReplica(), expireTimeMs);
        return expireTimeMs;
    });
}
```

#### 3. 示例：跨 DC 消费

拓扑：

```text
DC1:
  broker1（orders-0 Leader）
  broker2（Follower）

DC2:
  broker3（Follower）
  broker4（Follower）

Consumer 在 DC2
```

配置：

```properties
# DC1 的 Broker
broker.rack=dc1-rack1

# DC2 的 Broker
broker.rack=dc2-rack1

# 所有 Broker 都启用 RackAware 选择器
replica.selector.class=org.apache.kafka.common.replica.RackAwareReplicaSelector

# DC2 的 Consumer
client.rack=dc2-rack1
```

流程：

1. Consumer 向 Leader broker1 发 Fetch；
2. Broker1 发现 Consumer 的 `client.rack=dc2`；
3. Broker1 在副本中找到同 rack 的 broker3；
4. Broker1 检查 broker3 在 ISR、LEO 覆盖 fetchOffset；
5. FetchResponse 带上 `preferredReadReplica=3`；
6. Consumer 下次从 broker3 拉取，不再跨 DC。

如果 broker3：

- 不在 ISR；
- LEO 落后于 fetchOffset；
- 或已经离线；

则 Broker 不返回它，Consumer 回到 Leader。

#### 4. 什么场景适合用？

| 场景 | 是否适合 | 原因 |
|---|---|---|
| **跨 DC 消费** | 适合 | 减少跨 DC 带宽和延迟 |
| **同 DC 多机架** | 适合 | 读同机架副本，降低机架间流量 |
| **读流量大、Leader 压力大** | 适合 | 把读压力分散到 Follower |
| **日志/分析/离线消费** | 适合 | 能容忍 Follower 轻微滞后 |
| **强一致读、read-your-writes** | 不适合 | Follower 可能落后，读到旧数据 |
| **事务读且要求最新 LSO** | 谨慎 | Follower 的 LSO/HW 可能滞后 |
| **小集群、无 rack 信息** | 不适合 | 没有就近副本，仍会回 Leader |

#### 5. 它不是什么？

- **不是通用读写分离**：Producer 仍然只写 Leader；只有 Consumer 可以选择读 Follower。
- **不是强一致读**：Follower 可能滞后，即使它在 ISR 中，也可能比 Leader 旧。
- **不是默认行为**：Broker 默认 selector 返回 Leader；需要显式配置 `replica.selector.class` 和 `client.rack`。

#### 6. 一句话总结

> **KIP-392 让消费者“就近读”：Broker 根据 `client.rack` 从 ISR 中选一个同 rack、且已经追到消费者所需 offset 的 Follower，返回 `preferredReadReplica`，Consumer 优先从它读，从而降低跨 DC 流量和延迟、减轻 Leader 压力；代价是可能读到稍微旧的数据，不适合强一致场景。**

---

## Q11. 零拷贝是什么？Kafka 哪里用了？

**面试官：** 零拷贝到底是什么？是不是一次拷贝都没有？Kafka 哪些路径用了，哪些没用？

### 一句话结论

**零拷贝不是“零次拷贝”，而是“零次不必要的用户态拷贝”**：让数据从内核 Page Cache 直接送到网卡，不再先复制到用户空间、再复制回内核。

### 通俗类比

把日志文件发给 Consumer，就像把仓库里的货装上卡车：

```text
传统 read + write：
仓库（Page Cache）→ 你家客厅（用户 Buffer）→ 卡车（Socket Buffer）→ 网卡

零拷贝 sendfile：
仓库（Page Cache）→ 卡车（Socket/NIC）
```

用户程序就是那个“多余的客厅”。零拷贝让程序只下指令，不搬货。

### 传统路径 vs 零拷贝路径

传统文件到网络：

```text
1. 磁盘 → Page Cache          （DMA 拷贝）
2. Page Cache → 用户 Buffer    （CPU 拷贝）
3. 用户 Buffer → Socket Buffer （CPU 拷贝）
4. Socket Buffer → 网卡        （DMA 拷贝）
```

共 4 次拷贝、2 次系统调用（`read` + `write`）。

`sendfile` 之后：

```text
1. 磁盘 → Page Cache          （DMA 拷贝）
2. Page Cache → 网卡          （DMA 拷贝；配合 SG-DMA 时不需要 CPU 参与）
```

理想情况下没有 CPU 拷贝，数据不经过用户空间。注意：DMA/网卡传输仍然存在，所以不是“零次物理拷贝”。

### Kafka 源码：Fetch 路径怎么做到零拷贝

Broker 返回 Consumer/Follower 的日志时，FetchResponse 中放的可能是 `FileRecords`，而不是序列化后的 `ByteBuffer`。

[FileRecords.java:294](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L294)

```java
// 说明：零拷贝：FileRecords 直接 transfer 到 socket
public int writeTo(TransferableChannel destChannel, int offset, int length) throws IOException {
    long newSize = Math.min(channel.size(), end) - start;
    int oldSize = sizeInBytes();
    if (newSize < oldSize)
        throw new KafkaException(String.format(
                "Size of FileRecords %s has been truncated during write: old size %d, new size %d",
                file.getAbsolutePath(), oldSize, newSize));

    long position = start + offset;
    int count = Math.min(length, oldSize - offset);
    // safe to cast to int since `count` is an int
    return (int) destChannel.transferFrom(channel, position, count);
}
```

`TransferableChannel` 的设计目标就是零拷贝：

[TransferableChannel.java:25](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/TransferableChannel.java#L25)

```java
// 说明：接口专门支持 TLS 和高效零拷贝传输
/**
 * Extends GatheringByteChannel with the minimal set of methods required by the Send interface. Supporting TLS and
 * efficient zero copy transfers are the main reasons for the additional methods.
 *
 * @see SslTransportLayer
 */
public interface TransferableChannel extends GatheringByteChannel {
    boolean hasPendingWrites();

    long transferFrom(FileChannel fileChannel, long position, long count) throws IOException;
}
```

Plaintext 下最终调用 `FileChannel.transferTo`：

[PlaintextTransportLayer.java:214](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/PlaintextTransportLayer.java#L214)

```java
// 说明：FileChannel.transferTo 在 Linux 上走 sendfile 快路径
@Override
public long transferFrom(FileChannel fileChannel, long position, long count) throws IOException {
    // sendfile 快路径
    return fileChannel.transferTo(position, count, socketChannel);
}
```

在 Linux 上，JDK 对 SocketChannel 的 `transferTo` 会走 `sendfile` 快路径。

### Kafka 哪些路径**不是**零拷贝？

| 路径 | 是否零拷贝 | 原因 |
|---|---|---|
| PLAINTEXT 下 Broker 返回本地日志 | 是 | `FileRecords` → `transferFrom` → sendfile |
| SSL/SASL_SSL 下返回日志 | 否 | 需要用户态加密，`SslTransportLayer` 要把文件读入 direct buffer 再加密 |
| 需要 down-conversion | 通常否 | 记录变成 `MemoryRecords`/转换后的记录，需要重新编码 |
| Producer 发送消息 | 否 | 数据从用户内存写入 socket，再写进 Page Cache |
| Consumer 接收消息 | 否 | 数据要进入用户态才能反序列化 |
| 索引文件 | mmap，不是 sendfile | 走 Page Cache，但概念不同 |

所以：

> **Kafka 的零拷贝主要发生在“Broker 读本地日志 → 发网络”这一段，不是生产端，也不是消费端。**

### 同样使用零拷贝的例子

| 系统 | 机制 | 说明 |
|---|---|---|
| **Nginx** | `sendfile on` | 静态文件从 Page Cache 直接发 socket |
| **Apache HTTP Server** | `EnableSendfile On` | 静态文件零拷贝发送 |
| **Netty** | `FileRegion` / `DefaultFileRegion` | 内部使用 `FileChannel.transferTo` |
| **HAProxy** | Linux `splice` | 代理转发时在 fd 之间直接搬运 |
| **Java NIO** | `FileChannel.transferTo` | Linux 上可能走 sendfile，其他平台可能退化 |
| **Linux `copy_file_range`** | 内核文件复制 | 文件到文件复制时避免经过用户态 |

注意两个“同名不同层”的例子：

- **Netty `CompositeByteBuf`**：应用层零拷贝，把多个 ByteBuf 逻辑组合成一个视图，不复制字节；它不是 `sendfile`。
- **mmap**：把文件映射到用户地址空间，减少一次 `read` 拷贝，但数据仍可能复制到 socket；也不等于 sendfile 零拷贝。

### 边界与追问

- **零拷贝是零次拷贝吗？** 不是。DMA 和网卡传输仍然存在；它消除的是用户态/内核态之间的重复 CPU 拷贝。
- **为什么 SSL 下零拷贝失效？** 数据必须进入用户态交给 `SSLEngine` 加密，无法让内核直接把 Page Cache 送到网卡。
- **Kafka 生产端为什么不用零拷贝？** 生产端数据本来就在用户内存，路径是“用户内存 → socket → Broker Page Cache”，不存在“文件 → socket”的零拷贝场景。
- **mmap 是零拷贝吗？** 严格说不是 sendfile 那种零拷贝；它减少一次拷贝，但仍可能有后续复制。

---

## 12. 加分追问速查

| 追问 | 一句话答案 |
|---|---|
| `acks=all` 就一定落盘了吗？ | 不是；它只保证 ISR 副本收到，默认不 fsync，落盘由 OS 决定 |
| `min.insync.replicas=1` 有什么风险？ | ISR 退化到只有 Leader，Leader 故障且 Unclean 选举时可能丢已确认消息 |
| `max.in.flight=5` 为什么还能保序？ | 开启幂等后 Broker 按 sequence 去重并拒绝乱序；无幂等时可能乱序 |
| ISR 收缩会触发 Leader 选举吗？ | 通常不会；当前 Leader 仍有效时不换，只是候选集合变小 |
| `session.timeout.ms` 和 `max.poll.interval.ms` 区别？ | 前者是 Broker 判定成员死亡；后者是客户端判定处理太慢 |
| 自动提交能实现 at-least-once 吗？ | 可以，但必须保证下次 poll/close 前处理完上次返回的数据 |
| KRaft 的分区 Leader 选举是 Raft 吗？ | 不是；Raft 只用于 Controller 元数据，分区 Leader 仍由 Controller 从 ISR 选 |
| 多集群有跨集群 Leader 选举吗？ | 没有；每个集群独立选主，MM2 只做异步复制，不自动晋升 |
| 分区数越多越好吗？ | 不是；分区过多会增加元数据、Rebalance、文件句柄和延迟 |
| 零拷贝是零次拷贝吗？ | 不是；它消除用户态/内核态重复 CPU 拷贝，DMA/网卡传输仍存在 |
| Log Compaction 和按时间删除的区别？ | Compaction 保留每个 key 的最后值；时间/大小删除是整段丢弃 |

---

## 13. 源码地图

| 主题 | 文件 | 关键位置 |
|---|---|---|
| 日志追加 | [UnifiedLog.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala) | [append:762](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L762) |
| 日志段 | [LogSegment.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java) | [append:245](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/LogSegment.java#L245) |
| 文件记录 | [FileRecords.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java) | [append:183](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L183)，[writeTo:294](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/record/FileRecords.java#L294) |
| 零拷贝接口 | [TransferableChannel.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/TransferableChannel.java) | [transferFrom:50](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/TransferableChannel.java#L50) |
| Plaintext 零拷贝 | [PlaintextTransportLayer.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/PlaintextTransportLayer.java) | [transferFrom:214](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/PlaintextTransportLayer.java#L214) |
| SSL 降级路径 | [SslTransportLayer.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/SslTransportLayer.java) | [transferFrom:993](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/common/network/SslTransportLayer.java#L993) |
| 索引 mmap | [AbstractIndex.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/AbstractIndex.java) | [328](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/AbstractIndex.java#L328) |
| ISR/HW | [Partition.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala) | [updateFollowerFetchState:896](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L896)，[maybeIncrementLeaderHW:1150](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/cluster/Partition.scala#L1150) |
| 幂等去重 | [ProducerStateEntry.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateEntry.java) | [findDuplicateBatch:134](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/storage/src/main/java/org/apache/kafka/storage/internals/log/ProducerStateEntry.java#L134) |
| LSO | [UnifiedLog.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala) | [lastStableOffset:425](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/log/UnifiedLog.scala#L425) |
| 事务过滤 | [CompletedFetch.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java) | [205](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/CompletedFetch.java#L205) |
| ZK 选举 | [Election.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/Election.scala) | [26](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/controller/Election.scala#L26) |
| KRaft 选举 | [PartitionChangeBuilder.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java) | [electAnyLeader:263](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/metadata/src/main/java/org/apache/kafka/controller/PartitionChangeBuilder.java#L263) |
| Rebalance | [AbstractCoordinator.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java) | [joinGroupIfNeeded:456](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractCoordinator.java#L456) |
| Offset 提交 | [ConsumerCoordinator.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java) | [maybeAutoCommitOffsetsAsync:1152](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/ConsumerCoordinator.java#L1152) |
| KRaft 启动 | [KafkaRaftServer.scala](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaRaftServer.scala) | [50](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/core/src/main/scala/kafka/server/KafkaRaftServer.scala#L50) |
| Follower 读 | [AbstractFetch.java](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java) | [selectReadReplica:355](file:///D:/Kafka/kafka-3.7.0-src/kafka-3.7.0-src/clients/src/main/java/org/apache/kafka/clients/consumer/internals/AbstractFetch.java#L355) |

---

## 14. 一句话总结

面试回答 Kafka 问题时，尽量按 **“结论 → 机制 → 源码 → 边界”** 展开：

- 结论要短；
- 机制要能画数据流/控制流；
- 源码要能指出关键类和关键方法；
- 边界要说清楚什么情况下不成立。

例如“Kafka 为什么快”，不要只背“顺序写 + 零拷贝”，而要能说清楚：顺序写是单分区日志文件内；快是因为 page cache 不在 JVM 堆；零拷贝在 SSL 下会失效；批量压缩在 Broker 端可能原地分配 offset，不重新压缩。
