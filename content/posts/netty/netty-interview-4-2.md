---
title: "Netty 高频面试题与源码级解答（4.2 分支）"
date: 2026-12-26T21:36:22+08:00
lastmod: 2026-12-26T21:36:22+08:00
draft: false
categories: ["Netty"]
tags: ["Netty", "面试", "源码"]
order: 1
ShowToc: false
---
> 文档编号：v3  
> 代码基线：Netty `4.2` 分支，`4.2.23.Final-SNAPSHOT`，commit `da7e3dd`  
> 生成日期：2026-12-26  
> 引用约定：正文中的源码链接均相对于本文件所在目录（`docs/`），格式为 `[文件:行号](../路径#L行号)`，所有行号已在当前工作区源码中逐条核对；源码摘录为节选，省略的分支以注释说明。

## 版本记录

| 文档编号 | 日期 | 变更摘要 |
| --- | --- | --- |
| v1 | 2026-12-26 | 初版：基于 Netty 4.2 源码整理 10 道高频面试题、4.1/4.2 差异速查与源码索引 |
| v2 | 2026-12-26 | 新增 Q11 生态章节：12 个典型项目的 Netty 用法、生态地图、官方来源与易混点 |
| v3 | 2026-12-26 | 8 张图表升级为 Excalidraw 手绘风 SVG（Excalifont + Xiaolai 手写字体、手绘线条与柔和配色）；Mermaid 源码移至 `diagrams/src/` |

## 目录

- [文档说明](#文档说明)
- [题目总览](#题目总览)
- [Q1 线程模型与 Reactor 落地](#q1-线程模型与-reactor-落地)
- [Q2 EventLoop 运行循环与 Selector 空轮询](#q2-eventloop-运行循环与-selector-空轮询)
- [Q3 ByteBuf 设计与引用计数](#q3-bytebuf-设计与引用计数)
- [Q4 内存池设计：PooledByteBufAllocator 与 Adaptive](#q4-内存池设计pooledbytebufallocator-与-adaptive)
- [Q5 零拷贝的实现层次](#q5-零拷贝的实现层次)
- [Q6 ChannelPipeline 事件传播与线程模型](#q6-channelpipeline-事件传播与线程模型)
- [Q7 粘包拆包与 LengthFieldBasedFrameDecoder](#q7-粘包拆包与-lengthfieldbasedframedecoder)
- [Q8 写操作、ChannelOutboundBuffer 与背压](#q8-写操作channeloutboundbuffer-与背压)
- [Q9 FastThreadLocal 与 Recycler](#q9-fastthreadlocal-与-recycler)
- [Q10 Future Promise 与 DefaultPromise](#q10-future-promise-与-defaultpromise)
- [Q11 生态：哪些项目用到了 Netty，分别怎么用](#q11-生态哪些项目用到了-netty分别怎么用)
  - [RPC 与微服务框架](#rpc-与微服务框架)
  - [数据库与搜索](#数据库与搜索)
  - [消息队列与日志存储](#消息队列与日志存储)
  - [大数据计算](#大数据计算)
  - [Web 框架与客户端](#web-框架与客户端)
  - [其他生态与易混点](#其他生态与易混点)
- [4.2 与 4.1 常见答案差异速查](#42-与-41-常见答案差异速查)
- [附录 源码索引](#附录-源码索引)

## 文档说明

- 本文以本仓库 **Netty 4.2** 源码为准，覆盖面试中最常被问到的 10 个核心机制主题（线程模型、EventLoop 循环、ByteBuf、内存池、零拷贝、Pipeline、编解码（粘包拆包）、写缓冲与背压、FastThreadLocal/Recycler、Promise/Future），并在 Q11 补充 Netty 生态中各典型项目的用法。
- 4.2 对 NIO 事件循环、默认内存分配器、`Recycler` 都有重构，文中用 **「4.2 差异」** 标注与常见 4.1 面试答案不同的地方，最后一章有速查表。
- 每个问题按「答题主线 → 源码解析 → 高频追问」组织，尽量给出可直接在面试中复述的结论和源码依据。
- 默认用「面试官视角」提问，回答中提到的类名、方法名均可在附录源码索引中定位。
- 图表风格：正文 8 张图为 Excalidraw 手绘风 SVG（内嵌 Excalifont / Xiaolai 字体），由 `diagrams/src/` 下的 Mermaid 源码经 `mermaid-to-excalidraw` + Excalidraw `exportToSvg` 生成，输出位于 `diagrams/`。

## 题目总览

| 序号 | 题目 | 难度 | 一句话考点 | 源码主入口 |
| --- | --- | --- | --- | --- |
| Q1 | Netty 的线程模型？Reactor 模式如何落地？ | ★★☆ | 主从 Reactor + EventLoop 单线程 + Channel 终身绑定 | `ServerBootstrap`、`MultithreadEventExecutorGroup` |
| Q2 | EventLoop 的 run 循环？ioRatio？Selector 空轮询？ | ★★★ | select/任务调度、4.2 时间片、重建 Selector | `SingleThreadIoEventLoop`、`NioIoHandler` |
| Q3 | ByteBuf 相比 ByteBuffer 的优势？引用计数与泄漏？ | ★★☆ | 双指针、动态扩容、引用计数、泄漏检测 | `AbstractByteBuf`、`AbstractReferenceCountedByteBuf` |
| Q4 | Netty 内存池怎么设计？4.2 的 Adaptive 是什么？ | ★★★ | Arena/Chunk/Page/Subpage/PoolThreadCache；Magazine | `PoolArena`、`PoolChunk`、`AdaptivePoolingAllocator` |
| Q5 | Netty 的零拷贝体现在哪些方面？ | ★★☆ | ByteBuf 视图、Composite、sendfile、writev | `DefaultFileRegion`、`ChannelOutboundBuffer` |
| Q6 | ChannelPipeline 机制？入站/出站传播？@Sharable？ | ★★★ | 双向链表、事件掩码、线程切换、head/tail | `DefaultChannelPipeline`、`AbstractChannelHandlerContext` |
| Q7 | 粘包拆包如何解决？LengthFieldBasedFrameDecoder？ | ★★★ | cumulation、增量解析、超长帧防御 | `ByteToMessageDecoder`、`LengthFieldBasedFrameDecoder` |
| Q8 | 写操作与背压？ChannelOutboundBuffer 高低水位？ | ★★★ | pendingSize、水位、writeSpinCount、OP_WRITE | `ChannelOutboundBuffer`、`NioSocketChannel` |
| Q9 | FastThreadLocal 为什么快？Recycler 怎么做对象池？ | ★★☆ | 常量 index 数组寻址；LocalPool + MPSC | `FastThreadLocal`、`InternalThreadLocalMap`、`Recycler` |
| Q10 | Promise/Future 机制？DefaultPromise 如何保证安全？ | ★★★ | CAS 完成态、监听器线程归属、栈深度保护、死锁检测 | `DefaultPromise` |
| Q11 | 哪些项目用了 Netty？分别怎么用？ | ★★☆ | 按场景分类，从源码角度看中间件如何用 Netty | Dubbo、gRPC、ES、Cassandra、RocketMQ、Pulsar、Spark、Flink、WebFlux 等 |

## Q1 线程模型与 Reactor 落地

**面试官：讲一下 Netty 的线程模型，Reactor 模式在源码里是怎么落地的？**

**答题主线**：主从 Reactor + 单线程事件循环 + Channel 与 EventLoop 终身绑定（线程封闭）。

![Q1 线程模型与 Reactor 落地](/images/netty/diagrams/q1-thread-model.svg)

### 源码解析

- **主从 Reactor 分工**：`ServerBootstrap.init()` 往服务端 Channel 的 pipeline 中加入 `ServerBootstrapAcceptor`（[ServerBootstrap.java:157](../transport/src/main/java/io/netty/bootstrap/ServerBootstrap.java#L157)）。Boss 线程 accept 到连接后，由 `ServerBootstrapAcceptor.channelRead()`（[ServerBootstrap.java:223](../transport/src/main/java/io/netty/bootstrap/ServerBootstrap.java#L223)）设置 child 的 options/attrs、挂上 `childHandler`，再调用 `childGroup.register(child)`（[ServerBootstrap.java:247](../transport/src/main/java/io/netty/bootstrap/ServerBootstrap.java#L247)）把连接交给 Worker 线程。
- **EventLoopGroup 结构**：`MultithreadEventExecutorGroup` 创建 `children[i] = newChild(...)` 数组（[MultithreadEventExecutorGroup.java:83-88](../common/src/main/java/io/netty/util/concurrent/MultithreadEventExecutorGroup.java#L83)），生成 `chooser`（[115](../common/src/main/java/io/netty/util/concurrent/MultithreadEventExecutorGroup.java#L115)），`next()` 就是 `chooser.next()`（[137-138](../common/src/main/java/io/netty/util/concurrent/MultithreadEventExecutorGroup.java#L137)）。
  - 默认线程数：`max(1, io.netty.eventLoopThreads 或 2 * availableProcessors)`（[MultithreadEventLoopGroup.java:40-41](../transport/src/main/java/io/netty/channel/MultithreadEventLoopGroup.java#L40)）。
  - chooser：长度是 2 的幂时用位运算 `idx.getAndIncrement() & (executors.length - 1)`（[DefaultEventExecutorChooserFactory.java:52-53](../common/src/main/java/io/netty/util/concurrent/DefaultEventExecutorChooserFactory.java#L52)），否则取模（[69-70](../common/src/main/java/io/netty/util/concurrent/DefaultEventExecutorChooserFactory.java#L69)）。
- **4.2 差异：NIO EventLoop 的职责拆分**：`NioEventLoop` 已标记 `@Deprecated`（[NioEventLoop.java:42-45](../transport/src/main/java/io/netty/channel/nio/NioEventLoop.java#L42)）。真正的循环在 `SingleThreadIoEventLoop.run()`（[SingleThreadIoEventLoop.java:218](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java#L218)），Selector 多路复用被抽到 `NioIoHandler.run()`（[NioIoHandler.java:419](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L419)）。I/O 实现（NIO / epoll / kqueue / io_uring）统一抽象为 `IoHandler`，事件循环调度与 I/O 多路分解解耦。
- **Channel 注册即绑定**：
  1. `SingleThreadEventLoop.register()` → `channel.unsafe().register(eventLoop, promise)`（[SingleThreadEventLoop.java:112-128](../transport/src/main/java/io/netty/channel/SingleThreadEventLoop.java#L112)）。
  2. `AbstractChannel.AbstractUnsafe.register()` 设置 `channel.eventLoop = eventLoop`；若当前不在 EventLoop 线程，用 `eventLoop.execute(register0)` 切换（[AbstractChannel.java:325-365](../transport/src/main/java/io/netty/channel/AbstractChannel.java#L325)）。
  3. `register0()` 中 `doRegister(registerPromise)` 成功后，依次执行 `invokeHandlerAddedIfNeeded()`、`fireChannelRegistered()`；若 Channel 已经 active 且是首次注册，再触发 `fireChannelActive()`（[AbstractChannel.java:367-406](../transport/src/main/java/io/netty/channel/AbstractChannel.java#L367)）。
- **结论**：一个 Channel 从注册到销毁只属于一个 EventLoop，所有 I/O 事件和 handler 回调都在同一个线程上执行，是**线程封闭（thread confinement）**而不是加锁。这也是「不要把耗时业务逻辑写在 handler 里」的原因——会卡住该 EventLoop 上的所有连接。

### 高频追问

- **为什么 Worker 线程数默认是 2 * CPU？** NIO 场景下读/写、编解码、TLS 都是 CPU 工作，Netty 默认让线程数稍多于核数；同时经典内存池的 `PoolArena` 默认数量也是 2 * CPU（见 Q4），便于每个线程尽量使用独立 arena 减少锁竞争。
- **Boss 线程需要几个？** 通常 1 个即可（`new NioEventLoopGroup(1)`），accept 只是轻量操作；如果服务端需要绑定多个端口、或者 accept 逻辑较重，再考虑多个。
- **handler 里可以开线程做业务吗？** 可以但不要把结果直接改 Channel 状态；要么通过 `channel.eventLoop().execute(...)` 回投，要么给 handler 指定独立的 `EventExecutorGroup`（见 Q6）。

## Q2 EventLoop 运行循环与 Selector 空轮询

**面试官：EventLoop 的 run 循环怎么写？I/O 与任务如何取舍？Selector 空轮询 bug 怎么解决？**

**答题主线**：`select → 处理 I/O → 按预算跑任务`，靠 `ioRatio`/时间片防止 I/O 与任务互相饿死；空轮询靠重建 Selector 兜底。

![Q2 EventLoop 运行循环与 Selector 空轮询](/images/netty/diagrams/q2-event-loop.svg)

### 源码解析

- **主循环**（[SingleThreadIoEventLoop.java:218-253](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java#L218)）：

```java
// SingleThreadIoEventLoop.java:218-253（节选，省略关闭分支与异常处理）
do {
    final int ioRatio = this.ioRatio;
    activeIoTimeNanos = -1;              // runIo() 内会通过 context.reportActiveIoTime 回写
    runIo();                             // -> ioHandler.run(context)
    if (ioRatio == 100 || activeIoTimeNanos == -1) {
        taskQuantumNs = maxTaskProcessingQuantumNs;   // 默认 1000ms
    } else {
        // 按刚花在 I/O 上的时间等比分配给任务，同时受最大时间片约束
        long quantum = Math.min(maxTaskProcessingQuantumNs,
                activeIoTimeNanos * (100 - ioRatio) / ioRatio);
        taskQuantumNs = quantum == 0 ? maxTaskProcessingQuantumNs : quantum;
    }
    if (!preparedToDestroy && isShuttingDown()) {
        ioHandler.prepareToDestroy();    // 4.2：关闭前让 IoHandler 关闭所有注册
        preparedToDestroy = true;
    }
    runAllTasks(taskQuantumNs);          // 先搬到期的定时任务，再跑普通任务直到预算耗尽
} while (!confirmShutdown() && !canSuspend());
```

- **select 策略**：`NioIoHandler.run()` 先 `selectStrategy.calculateStrategy(selectNowSupplier, !context.canBlock())`（[NioIoHandler.java:423](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L423)）。`DefaultSelectStrategy` 的规则是：**还有普通任务时只 `selectNow()` 非阻塞**，没任务才阻塞 `SELECT`（[DefaultSelectStrategy.java:29-31](../transport/src/main/java/io/netty/channel/DefaultSelectStrategy.java#L29)）；`canBlock()` 的定义见 `SingleThreadIoEventLoop` 内部类 `IoHandlerContext`（[SingleThreadIoEventLoop.java:53-59](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java#L53)）。
- **select 超时**：由下一个定时任务的 deadline 和 `canBlockUntilNextDeadline()` 决定（[NioIoHandler.java:599-697](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L599)）。
- **ioRatio（4.2 与 4.1 不同）**：4.2 默认 `ioRatio = 100`，含义是不做 I/O 与任务的比例平衡，任务预算只由 `maxTaskProcessingQuantumNs`（默认 1000ms，可通过 `io.netty.eventLoop.maxTaskProcessingQuantumMs` 配置）封顶；当 `ioRatio < 100` 时，任务预算 = `min(上限, activeIoTimeNanos * (100 - ioRatio) / ioRatio)`（[SingleThreadIoEventLoop.java:40-48](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java#L40)、[229-241](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java#L229)、[275-295](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java#L275)）。4.1 中默认 50 并按比例分配任务时间，面试时主动说出 4.2 的变化是加分项。
- **Selector 空轮询**：`select()` 中统计连续提前返回次数 `selectCnt`；若 `timeoutMillis` 已到则重置，否则累计达到阈值 `SELECTOR_AUTO_REBUILD_THRESHOLD`（默认 512，`io.netty.selectorAutoRebuildThreshold`，小于 3 视为禁用（[NioIoHandler.java:67-93](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L67)）就调用 `selectRebuildSelector()` 重建 Selector、把注册的 key 迁移过去（[NioIoHandler.java:670-676](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L670)、[724](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L724)）。线程被 interrupt 时也会重置计数避免忙循环（[651-664](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L651)）。

```java
// NioIoHandler.java:666-676（节选：空轮询检测的核心分支）
long time = System.nanoTime();
if (time - TimeUnit.MILLISECONDS.toNanos(timeoutMillis) >= currentTimeNanos) {
    // 正常超时返回，重置计数
    selectCnt = 1;
} else if (SELECTOR_AUTO_REBUILD_THRESHOLD > 0
        && selectCnt >= SELECTOR_AUTO_REBUILD_THRESHOLD) {
    // 连续提前返回：疑似 JDK epoll 空轮询 bug，重建 Selector
    selector = selectRebuildSelector(selectCnt);
    selectCnt = 1;
    break;
}
```

- **性能细节**：
  - `SelectedSelectionKeySet` 用数组代替 JDK 默认的 `HashSet` 保存就绪 key，避免迭代器分配（[NioIoHandler.java:143-233](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L143)、[531-552](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L531)）。
  - 4.2 的 `wakeupState` 状态机：只有 EventLoop 正处在 `SELECTING` 时才调用 `selector.wakeup()`，避免「醒着时」无谓的系统调用（[NioIoHandler.java:583-605](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L583)）。
  - 任务：`execute()` 入队，`runAllTasks(timeoutNanos)` 先把到期定时任务从 `scheduledTaskQueue` 搬到 `taskQueue` 再执行（[SingleThreadEventExecutor.java:442](../common/src/main/java/io/netty/util/concurrent/SingleThreadEventExecutor.java#L442)、[1003](../common/src/main/java/io/netty/util/concurrent/SingleThreadEventExecutor.java#L1003)、[1227](../common/src/main/java/io/netty/util/concurrent/SingleThreadEventExecutor.java#L1227)）。
- **优雅关闭**：`shutdownGracefully(quietPeriod, timeout)` 后 `confirmShutdown()` 在 quiet period 内继续处理任务，超时或静默期内无新任务才退出（[SingleThreadEventExecutor.java:935](../common/src/main/java/io/netty/util/concurrent/SingleThreadEventExecutor.java#L935)）；4.2 退出前会调用 `ioHandler.prepareToDestroy()` 关闭所有注册（[SingleThreadIoEventLoop.java:242-268](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java#L242)）。

### 高频追问

- **为什么不能在 EventLoop 中执行耗时业务或阻塞调用？** 一个 EventLoop 单线程服务多个 Channel，阻塞会拖住该线程上所有连接的 I/O 与定时任务；业务应丢到独立业务线程池，再通过 `channel.eventLoop().execute(...)` 或 `writeAndFlush` 回投。
- **`execute` 与 `submit` 的区别？** `submit` 返回 `Future` 可用于取结果/等待，`execute` 只入队不返回结果；在 EventLoop 线程里调用 `submit(...).sync()` 会触发死锁检测（见 Q10）。
- **`ioRatio` 调低有什么效果？** 任务多时让每次循环留给任务的时间与 I/O 时间成比例，避免任务队列堆积导致 I/O 迟迟得不到处理（源码 javadoc [SingleThreadIoEventLoop.java:285-291](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java#L285) 说明了「恢复 4.2 之前行为」的语义）。

## Q3 ByteBuf 设计与引用计数

**面试官：ByteBuf 相比 ByteBuffer 的优势？引用计数与内存泄漏怎么理解？**

**答题主线**：读写双指针 + 动态扩容 + 池化/引用计数 + 复合与切片零拷贝 + 泄漏检测。

| 能力 | `ByteBuffer` | `ByteBuf` |
| --- | --- | --- |
| 读写位置 | 单一 `position/limit`，读前需 `flip()` | `readerIndex` / `writerIndex` 分离，无需 flip/compact |
| 容量 | 固定，不能自动扩容 | `ensureWritable()` 自动扩容，受 `maxCapacity` 限制 |
| 内存管理 | 手动分配 + GC / Cleaner | 池化 + 引用计数 + 泄漏检测 |
| 复合/切片 | `duplicate/slice` 能力有限 | `CompositeByteBuf`、`slice/retainedSlice` 等 |
| 堆外 | `allocateDirect` 单独 API | direct/heap 统一 API，Unsafe 访问优化 |

### 源码解析

- **双指针**：`readerIndex` / `writerIndex` 分离，get/read 和 write 各自推进 index（[AbstractByteBuf.java:97-133](../buffer/src/main/java/io/netty/buffer/AbstractByteBuf.java#L97)）。
- **自动扩容**：`write*` 系列方法内部调用 `ensureWritable0()`，按 `maxCapacity` 计算新容量并可能重新分配（[AbstractByteBuf.java:279-307](../buffer/src/main/java/io/netty/buffer/AbstractByteBuf.java#L279)）；`readBytes` / `writeBytes(ByteBuf)` 还会自动移动源/目的 index（[664-665](../buffer/src/main/java/io/netty/buffer/AbstractByteBuf.java#L664)）。
- **实现家族**：heap / direct、unpooled / pooled / adaptive、unsafe 变体；派生视图 `duplicate()` / `slice()` / `retainedSlice()`（[AbstractByteBuf.java:1207-1236](../buffer/src/main/java/io/netty/buffer/AbstractByteBuf.java#L1207)）；组合缓冲 `CompositeByteBuf`。
- **引用计数**：`AbstractReferenceCountedByteBuf` 用原子更新维护 `refCnt`，`retain()` / `release()`，归零时回调 `deallocate()`（[AbstractReferenceCountedByteBuf.java:41-101](../buffer/src/main/java/io/netty/buffer/AbstractReferenceCountedByteBuf.java#L41)）。
  - 派生 buffer（`SlicedByteBuf`、`DuplicatedByteBuf` 等 `AbstractDerivedByteBuf` 子类）的 `refCnt/retain/release` 都委托给 `unwrap()`（[AbstractDerivedByteBuf.java:44-107](../buffer/src/main/java/io/netty/buffer/AbstractDerivedByteBuf.java#L44)）。
  - **所有权规则**：`slice()` / `duplicate()` 本身不 `retain`，`retainedSlice()` = `slice().retain()`（[AbstractByteBuf.java:1212-1236](../buffer/src/main/java/io/netty/buffer/AbstractByteBuf.java#L1212)）——共享出去必须明确所有权，否则容易出现 use-after-release 或泄漏。
- **泄漏检测**：`AbstractByteBufAllocator.toLeakAwareBuffer` 按 `ResourceLeakDetector` 等级把 buffer 包装成 `SimpleLeakAwareByteBuf` / `AdvancedLeakAwareByteBuf`（[AbstractByteBufAllocator.java:40-50](../buffer/src/main/java/io/netty/buffer/AbstractByteBufAllocator.java#L40)），泄漏时打印分配栈；pipeline 最后一环 `TailContext` 会兜底 release 未被处理的入站 msg（[DefaultChannelPipeline.java:1243-1249](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L1243)）。
- **4.2 差异**：`ByteBufAllocator.DEFAULT` 读取 `io.netty.allocator.type`，默认值已是 `adaptive`（[ByteBufUtil.java:79-98](../buffer/src/main/java/io/netty/buffer/ByteBufUtil.java#L79)），而非 4.1 常见的 `pooled`。

### 高频追问

- **`refCnt` 为 0 后再访问会怎样？** 抛 `IllegalReferenceCountException`（`ensureAccessible()` 检查）；`Unpooled.EMPTY_BUFFER` 是特例，不会被释放掉。
- **为什么推荐 direct buffer？** 降低写入 Socket 前的堆内到堆外拷贝；代价是分配/回收成本更高，因此通常配合池化（Pooled/Adaptive）使用。
- **泄漏检测怎么开？** `-Dio.netty.leakDetection.level=paranoid`（或 `simple`/`advanced`）；线上一般用较低等级，排查问题时临时调高。

## Q4 内存池设计：PooledByteBufAllocator 与 Adaptive

**面试官：Netty 内存池是怎么设计的？讲清 PoolArena / PoolChunk / PoolThreadCache，以及 4.2 的变化。**

**答题主线**：`ThreadLocal(PoolThreadCache) → PoolArena → PoolChunk → Page/Subpage`，内存块按 size class 复用，线程缓存命中免锁；4.2 默认分配器换成了自适应的 `AdaptiveByteBufAllocator`。

![Q4 内存池分配流程](/images/netty/diagrams/q4-memory-pool.svg)

### 源码解析

**经典池化分配器 `PooledByteBufAllocator`**：

- **核心参数**：默认 `pageSize = 8 KiB`、`maxOrder = 9`，因此 `chunkSize = 8192 << 9 = 4 MiB`（[PooledByteBufAllocator.java:44-45](../buffer/src/main/java/io/netty/buffer/PooledByteBufAllocator.java#L44)、[71](../buffer/src/main/java/io/netty/buffer/PooledByteBufAllocator.java#L71)、[83](../buffer/src/main/java/io/netty/buffer/PooledByteBufAllocator.java#L83)）；堆/直接 arena 数默认 `min(2 * CPU, maxMemory / chunkSize / 2 / 3)`（[95-117](../buffer/src/main/java/io/netty/buffer/PooledByteBufAllocator.java#L95)）；线程缓存参数 `smallCacheSize = 256`、`normalCacheSize = 64`、单 buffer 最大缓存 32 KiB（[120-126](../buffer/src/main/java/io/netty/buffer/PooledByteBufAllocator.java#L120)）。
- **线程缓存**：`PoolThreadLocalCache extends FastThreadLocal<PoolThreadCache>`，首次使用时挑选「使用最少」的 arena，线程退出时 `onRemoval` 把缓存全部归还（[PooledByteBufAllocator.java:519-563](../buffer/src/main/java/io/netty/buffer/PooledByteBufAllocator.java#L519)）。`PoolThreadCache` 按 size class 缓存可复用的内存块（smallSubPage / normal，堆和直接各一套，[PoolThreadCache.java:53-56](../buffer/src/main/java/io/netty/buffer/PoolThreadCache.java#L53)），命中即免锁返回。
- **分配流程**（[PoolArena.java:129-235](../buffer/src/main/java/io/netty/buffer/PoolArena.java#L129)）：
  1. `sizeClass.size2SizeIdx(reqCapacity)` 定位规格类。
  2. `sizeIdx <= smallMaxSizeIdx`（小于 page 的子页规格，最小 16B 起、每个翻倍区间 4 个档位，见 [SizeClasses.java:83-86](../buffer/src/main/java/io/netty/buffer/SizeClasses.java#L83)、[128-152](../buffer/src/main/java/io/netty/buffer/SizeClasses.java#L128)）→ `tcacheAllocateSmall()`：先查线程缓存；再拿 arena 中该规格的 `PoolSubpage` 头节点加锁，从子页位图 `s.allocate()` 分配；还没有则走 `allocateNormal()` 申请新 page（[150-189](../buffer/src/main/java/io/netty/buffer/PoolArena.java#L150)）。
  3. 多 page 的 normal 规格 → `tcacheAllocateNormal()`：缓存未命中则加锁，按 `q050 → q025 → q000 → qInit → q075` 的利用率链表找到 chunk 分配，全部失败则 `newChunk`（[191-223](../buffer/src/main/java/io/netty/buffer/PoolArena.java#L191)）。
  4. 超过最大规格 → `allocateHuge()` 不池化，直接创建 unpooled chunk（[229-235](../buffer/src/main/java/io/netty/buffer/PoolArena.java#L229)）。
- **Chunk 内部**：`PoolChunk` 用完全二叉树（buddy）管理 run：`allocateRun()` 按 2 的幂找连续 page 并记录到 `runsAvailMap`（[PoolChunk.java:370](../buffer/src/main/java/io/netty/buffer/PoolChunk.java#L370)）；子页由 `allocateSubpage()` 建 `PoolSubpage` 并用 `bitmapIdx` 定位（[473](../buffer/src/main/java/io/netty/buffer/PoolChunk.java#L473)）；释放时 `free()` 归还并合并相邻空闲 run（[500](../buffer/src/main/java/io/netty/buffer/PoolChunk.java#L500)）。
- **释放回流**：`PoolArena.free()` 优先把内存块放回 `PoolThreadCache`（`cache.add(...)`），放不下才真正加锁归还 chunk（[PoolArena.java:237-253](../buffer/src/main/java/io/netty/buffer/PoolArena.java#L237)）。

**4.2 的默认分配器 `AdaptiveByteBufAllocator`**：

- javadoc 标注为 auto-tuning、`experimental`（[AdaptiveByteBufAllocator.java:23-30](../buffer/src/main/java/io/netty/buffer/AdaptiveByteBufAllocator.java#L23)）。
- 内部 `AdaptivePoolingAllocator` 按「Magazine」组织：每个 magazine 偏向线程本地，多线程按线程 id 分散以减少锁竞争；用分配尺寸直方图动态计算 chunk 大小（覆盖 99 分位 × 10）；最小 chunk 128 KiB，最大 8 MiB（低内存模式 2 MiB），chunk 可在 magazine 间共享复用（[AdaptivePoolingAllocator.java:59-83](../buffer/src/main/java/io/netty/buffer/AdaptivePoolingAllocator.java#L59)、[105-120](../buffer/src/main/java/io/netty/buffer/AdaptivePoolingAllocator.java#L105)、[127-128](../buffer/src/main/java/io/netty/buffer/AdaptivePoolingAllocator.java#L127)）。
- 外层 `AdaptiveByteBuf` 实例通过 `AdaptiveRecycler extends Recycler` 复用（[AdaptivePoolingAllocator.java:1316](../buffer/src/main/java/io/netty/buffer/AdaptivePoolingAllocator.java#L1316)、[2171](../buffer/src/main/java/io/netty/buffer/AdaptivePoolingAllocator.java#L2171)），另有 magazine 本地 buffer 队列复用外层实例以减少 GC（[164-165](../buffer/src/main/java/io/netty/buffer/AdaptivePoolingAllocator.java#L164)）。
- 生产上如需回退经典池：`-Dio.netty.allocator.type=pooled`。

| 维度 | `PooledByteBufAllocator`（经典） | `AdaptiveByteBufAllocator`（4.2 默认，实验性） |
| --- | --- | --- |
| 核心结构 | Arena → Chunk(4 MiB) → Page(8 KiB)/Subpage + PoolThreadCache | Magazine + 自适应 chunk（128 KiB 起，最大 8 MiB，低内存 2 MiB） |
| 规格划分 | SizeClasses 查表（16B 粒度、4 档/倍） | 自有 size class 表 + 分配直方图统计 |
| 线程缓存 | small/normal cache（默认 256 / 64 项，≤32 KiB） | 每线程 magazine + chunk 共享缓存队列 + `AdaptiveByteBuf` Recycler |
| 锁竞争 | 缓存命中无锁，未命中锁 Arena | 多 magazine 分摊，检测到高竞争自动增加 magazine 数 |
| 启用方式 | `-Dio.netty.allocator.type=pooled` | 默认 `io.netty.allocator.type=adaptive` |

### 高频追问

- **为什么 arena 默认也是 2 * CPU？** 与 EventLoop 数量一致，尽量让线程独占 arena，减少 `PoolArena` 的同步竞争（源码注释 [PooledByteBufAllocator.java:97-104](../buffer/src/main/java/io/netty/buffer/PooledByteBufAllocator.java#L97)）。
- **内存池解决什么问题？** 减少频繁 `malloc/free` 与 GC 压力、减少内存碎片和锁竞争、提升分配缓存局部性。
- **自适应分配器的 chunk 太大/太小怎么办？** 直方图会按分配尺寸分布自适应调整大小；`io.netty.allocator.lowMemory` / 小堆（≤512 MiB）会自动把最大 chunk 降到 2 MiB（[AdaptivePoolingAllocator.java:86-96](../buffer/src/main/java/io/netty/buffer/AdaptivePoolingAllocator.java#L86)、[117-120](../buffer/src/main/java/io/netty/buffer/AdaptivePoolingAllocator.java#L117)）。

## Q5 零拷贝的实现层次

**面试官：Netty 的零拷贝体现在哪些方面？**

**答题主线**：分「用户态内存层」和「内核态系统调用层」回答，并指出所有权由引用计数保证。

| 层次 | 机制 | 源码位置 | 效果 |
| --- | --- | --- | --- |
| 内存层 | `CompositeByteBuf` 逻辑拼接多个 buffer | `buffer` 模块 | 避免为加头/合并而拷贝载荷 |
| 内存层 | `slice()` / `duplicate()` / `retainedSlice()` 共享底层内存 | [AbstractByteBuf.java:1207-1236](../buffer/src/main/java/io/netty/buffer/AbstractByteBuf.java#L1207)、[LengthFieldBasedFrameDecoder.java:505-507](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L505) | 取帧/切分不复制字节 |
| 内存层 | `Unpooled.wrappedBuffer(...)` 包装已有数组/ByteBuf | `Unpooled` | 包装而非复制 |
| 内核层 | `DefaultFileRegion.transferTo()` 调 `FileChannel.transferTo()` | [DefaultFileRegion.java:118-136](../transport/src/main/java/io/netty/channel/DefaultFileRegion.java#L118)、[NioSocketChannel.java:360-362](../transport/src/main/java/io/netty/channel/socket/nio/NioSocketChannel.java#L360) | sendfile 路径，数据不经过用户态 |
| 内核层 | 直接内存（direct buffer） | `Pooled/AdaptiveByteBufAllocator` | 写 Socket 前无需 heap→direct 拷贝 |
| 内核层 | Gathering Write（writev）：`nioBuffers()` + `ch.write(ByteBuffer[])` | [ChannelOutboundBuffer.java:450-513](../transport/src/main/java/io/netty/channel/ChannelOutboundBuffer.java#L450)、[NioSocketChannel.java:379-444](../transport/src/main/java/io/netty/channel/socket/nio/NioSocketChannel.java#L379) | 一次系统调用发送多个 buffer |

### 源码解析

- **文件传输**：`DefaultFileRegion.transferTo()` 调用 `FileChannel.transferTo()` 并累加 `transferred`（[DefaultFileRegion.java:118-136](../transport/src/main/java/io/netty/channel/DefaultFileRegion.java#L118)）；`NioSocketChannel.doWriteFileRegion()` 直接委托给它（[NioSocketChannel.java:360-362](../transport/src/main/java/io/netty/channel/socket/nio/NioSocketChannel.java#L360)）。
- **取帧零拷贝**：`LengthFieldBasedFrameDecoder.extractFrame()` 默认返回 `buffer.retainedSlice(index, length)`（[505-507](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L505)），下游拿到的是共享内存视图，因此必须 `release`。
- **Gathering Write**：`NioSocketChannel.doWrite()` 用 `in.nioBuffers(1024, maxBytesPerGatheringWrite)` 收集最多 1024 个、总大小受限的 NIO buffer 视图（[NioSocketChannel.java:392](../transport/src/main/java/io/netty/channel/socket/nio/NioSocketChannel.java#L392)）；单 buffer 时走 `ch.write(buffer)`，多 buffer 时走 `ch.write(nioBuffers, 0, nioBufferCnt)`（gather write，[402-433](../transport/src/main/java/io/netty/channel/socket/nio/NioSocketChannel.java#L402)）；`ChannelOutboundBuffer.nioBuffers()` 内部会把 `CompositeByteBuf` 等拆成底层视图（[450-513](../transport/src/main/java/io/netty/channel/ChannelOutboundBuffer.java#L450)）。
- **原生传输**：epoll/kqueue 走 native 的 `writev`/`sendmsg`；4.2 的 io_uring 传输模块（`transport-native-io_uring`）进一步减少系统调用开销。

### 高频追问

- **slice 之后的引用计数怎么管？** `slice()` 与源 buffer 共享同一个 `refCnt`（派生 buffer 委托给 `unwrap()`，[AbstractDerivedByteBuf.java:44-107](../buffer/src/main/java/io/netty/buffer/AbstractDerivedByteBuf.java#L44)），`retainedSlice()` 会额外 `retain()` 一次；跨 handler 传递共享视图时使用 `retainedSlice`，或者显式 `retain/release`，否则可能提前释放。
- **netty 「零拷贝」和操作系统「零拷贝」是一回事吗？** 不是；前者包括用户态内存共享/组合（不是系统调用级零拷贝），后者指 sendfile/`transferTo`、mmap 等内核路径。

## Q6 ChannelPipeline 事件传播与线程模型

**面试官：ChannelPipeline 的机制？入站/出站事件如何传播？为什么默认 handler 不能共享（@Sharable 的作用）？**

**答题主线**：双向链表 + 两个哨兵 context；入站 head→tail、出站 tail→head；事件按 context 的 executor 决定同步还是切线程；非共享 handler 禁止添加到多个 Channel。

![Q6 ChannelPipeline 入站与出站传播](/images/netty/diagrams/q6-channel-pipeline.svg)

### 源码解析

- **结构**：`DefaultChannelPipeline` 构造时创建 `head` 与 `tail` 两个哨兵 context 并连成双向链表（[DefaultChannelPipeline.java:91-100](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L91)）。
- **添加 handler**：`addLast()` → `internalAdd()`：`synchronized` 保证链表修改互斥，先 `checkMultiplicity(handler)` 检查可共享性，再 `newContext(...)` 创建 `AbstractChannelHandlerContext` 并插入链表（[DefaultChannelPipeline.java:161-205](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L161)、[230-236](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L230)）。
  - Channel 还未注册时，`handlerAdded()` 会登记为 pending 任务，在 `register0` 成功时由 `invokeHandlerAddedIfNeeded()` 统一触发（[DefaultChannelPipeline.java:188-195](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L188)、[AbstractChannel.java:382](../transport/src/main/java/io/netty/channel/AbstractChannel.java#L382)）。
  - 若当前不在该 handler 的 `EventExecutor` 线程，就 `executor.execute(...)` 切线程执行 `callHandlerAdded0`（[DefaultChannelPipeline.java:197-203](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L197)）。
- **传播方向**：入站从 `head` 开始向后（`fireChannelRead` 调 `head.fireChannelRead`，[DefaultChannelPipeline.java:957-965](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L957)）；出站从 `tail` 开始向前（`write` 调 `tail.write`，[1072-1078](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L1072)）。
  - `ctx.write()` 从当前 context 的**前一个** outbound context 开始查找；`channel.write()` 永远从 tail 开始，因此会经过所有 outbound handler，两者路径不同。
- **传播实现**：`AbstractChannelHandlerContext.invokeChannelRead()` 用 `findContextInbound(MASK_CHANNEL_READ)` 找到下一个关心此事件的 context；若 `next.executor().inEventLoop()` 就直接调用 handler，否则 `next.executor().execute(() -> fireChannelRead(msg))` 切换线程（[AbstractChannelHandlerContext.java:342-366](../transport/src/main/java/io/netty/channel/AbstractChannelHandlerContext.java#L342)）。`findContextInbound/Outbound` 用 `executionMask` 位图跳过不关心该事件的 context（[927-953](../transport/src/main/java/io/netty/channel/AbstractChannelHandlerContext.java#L927)）。
- **head 与 tail**：
  - `HeadContext` 同时实现入站/出站，桥接底层 `Unsafe`：`write → unsafe.write`、`read → unsafe.beginRead`（[DefaultChannelPipeline.java:1426-1434](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L1426)）；在 `channelActive` / `channelReadComplete` 后调用 `readIfIsAutoRead()` 触发自动读（[1457-1485](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L1457)）。
  - `TailContext` 是兜底：未处理的 `channelRead` 消息交给 `onUnhandledInboundMessage()` 释放（防泄漏），未处理的异常只记录日志（[1243-1249](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L1243)、[1306-1364](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L1306)）。
- **@Sharable**：`checkMultiplicity()` 判断 `ChannelHandlerAdapter.isSharable()`，非共享 handler 若 `added == true` 再加就抛异常（[DefaultChannelPipeline.java:581-584](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L581)）。原因是每个 Channel 有独立的 pipeline/handler 实例，同一 EventLoop 内单线程访问所以不用加锁；若 handler 要注册到多个 Channel（可能在不同 EventLoop），必须标 `@Sharable` 且自身无状态/线程安全。
- **额外线程池**：给 handler 绑定独立 `EventExecutorGroup` 时，`childExecutor()` 为每个 pipeline 固定一个 child executor（受 `SINGLE_EVENTEXECUTOR_PER_GROUP` 控制），保证同一 handler 的事件仍落在同一线程，避免并发问题（[DefaultChannelPipeline.java:122-142](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java#L122)）。

### 高频追问

- **handler 如何「拦截」事件？** 不调用 `ctx.fireXxx(...)`（入站）或 `ctx.write(...)`（出站）即可终止传播；但要注意未向下传递的 `ByteBuf` 消息需要自己 `release`（或交给 `TailContext` 兜底）。
- **`ctx.channel().eventLoop().execute` 与给 handler 指定 `EventExecutorGroup` 有什么区别？** 前者是业务代码主动回投 EventLoop；后者让整条 handler 的事件都在指定线程池的某个 executor 上执行（例如耗时编解码），仍保持单线程串行。
- **如何在 handler 中安全地移除自己？** `ctx.executor().execute(() -> pipeline.remove(this))` 或 `ctx.close()` 后清理；直接在其他线程修改 pipeline 会有并发问题（`internalAdd` 本身只保证链表操作原子，事件顺序由 EventLoop 保证）。

## Q7 粘包拆包与 LengthFieldBasedFrameDecoder

**面试官：TCP 粘包/拆包如何解决？`LengthFieldBasedFrameDecoder` 源码怎么处理半包和超长帧？**

**答题主线**：ByteToMessageDecoder 累积字节并循环解码；`LengthFieldBasedFrameDecoder` 用成员变量缓存帧长实现增量解析，严格校验长度防 OOM，最后用 `retainedSlice` 零拷贝切帧。

![Q7 LengthFieldBasedFrameDecoder 解码流程](/images/netty/diagrams/q7-frame-decoder.svg)

### 源码解析

- **为什么会有粘包/拆包**：TCP 是字节流，没有消息边界。Netty 解码器统一继承 `ByteToMessageDecoder`：
  - `channelRead()` 把新读到的 `ByteBuf` 通过 `Cumulator` 合并进 `cumulation`（默认拷贝合并，也可改用 `CompositeByteBuf`），然后 `callDecode(ctx, cumulation, out)`（[ByteToMessageDecoder.java:286-300](../codec-base/src/main/java/io/netty/handler/codec/ByteToMessageDecoder.java#L286)）。
  - `callDecode()` 循环调用 `decode`：一轮可能解出多个消息并 `fireChannelRead` 下发；读完后用 `discardSomeReadBytes()` 压缩已消费空间（[464-517](../codec-base/src/main/java/io/netty/handler/codec/ByteToMessageDecoder.java#L464)、[386](../codec-base/src/main/java/io/netty/handler/codec/ByteToMessageDecoder.java#L386)）。
  - 如果 `decode` 既没产出消息又没消费输入就会 `break` 等待更多数据；若产出了消息却没消费输入则抛 `DecoderException`（[494-506](../codec-base/src/main/java/io/netty/handler/codec/ByteToMessageDecoder.java#L494)）。
- **`LengthFieldBasedFrameDecoder` 关键参数**：`maxFrameLength`、`lengthFieldOffset/Length`、`lengthAdjustment`、`initialBytesToStrip`、`failFast`（[LengthFieldBasedFrameDecoder.java:190-200](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L190)）。
- **增量解析（半包核心）**：成员变量 `frameLengthInt` 缓存已解出的帧长（初始 -1）。半包时再次进入 `decode`，`frameLengthInt != -1`，直接跳到「可读字节是否达到 `frameLengthInt`」检查，不会重新读取长度字段（[397-431](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L397)）。
- **安全校验**：
  - 长度字段支持 1/2/3/4/8 字节（[458-481](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L458)）。
  - 解析后依次校验：负数 → `failOnNegativeLengthField`；加上 `lengthAdjustment + lengthFieldEndOffset` 后仍小于头长 → `failOnFrameLengthLessThanLengthFieldEndOffset`；超过 `maxFrameLength` → `exceededFrameLength()`（[412-425](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L412)、[364-380](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L364)）。
  - 超长时若当前 buffer 不够整个帧，设置 `discardingTooLongFrame` / `bytesToDiscard`，后续进入的数据直接丢弃（[339-347](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L339)），避免恶意长度字段导致无限累积 OOM；`failFast` 决定立即抛 `TooLongFrameException` 还是丢弃完再抛（[484-500](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L484)）。
- **零拷贝取帧**：`extractFrame()` 默认返回 `buffer.retainedSlice(index, length)`（[505-507](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L505)），随后推进原 buffer 的 `readerIndex`，并将 `frameLengthInt` 重置为 -1 以解析下一帧（[439-447](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java#L439)）。

```java
// LengthFieldBasedFrameDecoder.java:397-448（节选，省略具体 fail 方法实现）
protected Object decode(ChannelHandlerContext ctx, ByteBuf in) throws Exception {
    long frameLength = 0;
    if (frameLengthInt == -1) {            // 新帧：读取并校验长度字段
        if (discardingTooLongFrame) {
            discardingTooLongFrame(in);    // 超长帧丢弃期：先消费待丢弃字节
        }
        if (in.readableBytes() < lengthFieldEndOffset) {
            return null;                   // 半包：等更多数据
        }
        int actualLengthFieldOffset = in.readerIndex() + lengthFieldOffset;
        frameLength = getUnadjustedFrameLength(in, actualLengthFieldOffset, lengthFieldLength, byteOrder);
        if (frameLength < 0) {
            failOnNegativeLengthField(in, frameLength, lengthFieldEndOffset);
        }
        frameLength += lengthAdjustment + lengthFieldEndOffset;
        if (frameLength < lengthFieldEndOffset) {
            failOnFrameLengthLessThanLengthFieldEndOffset(in, frameLength, lengthFieldEndOffset);
        }
        if (frameLength > maxFrameLength) {
            exceededFrameLength(in, frameLength);   // 超长：丢弃/抛异常
            return null;
        }
        frameLengthInt = (int) frameLength; // 缓存帧长，后续半包无需重算
    }
    if (in.readableBytes() < frameLengthInt) {
        return null;                       // 帧体未到齐：继续等
    }
    // ... 校验 initialBytesToStrip 并跳过 ...
    in.skipBytes(initialBytesToStrip);
    int readerIndex = in.readerIndex();
    int actualFrameLength = frameLengthInt - initialBytesToStrip;
    ByteBuf frame = extractFrame(ctx, in, readerIndex, actualFrameLength); // retainedSlice
    in.readerIndex(readerIndex + actualFrameLength);
    frameLengthInt = -1;                   // 准备解析下一帧
    return frame;
}
```

### 高频追问

- **其他拆包方案？** 定长 `FixedLengthFrameDecoder`、分隔符 `DelimiterBasedFrameDecoder` / `LineBasedFrameDecoder`、Protobuf 的 `ProtobufVarint32FrameDecoder`；编码侧对应 `LengthFieldPrepender` 等。
- **为什么必须设置 `maxFrameLength`？** 若不设上限，恶意客户端可以宣称一个超大长度，服务端要么等不到完整帧无限累积 `cumulation` 直到 OOM，要么分配超大缓冲。源码的 `discardingTooLongFrame` 与 `TooLongFrameException` 正是为此兜底。
- **`ByteToMessageDecoder` 为什么不是 `@Sharable`？** 它持有 `cumulation` 等每连接状态，必须每个 Channel 一个实例；编解码器通常使用 `new` 出来的实例而不是单例。

## Q8 写操作、ChannelOutboundBuffer 与背压

**面试官：Netty 的写操作和背压机制？ChannelOutboundBuffer、高低水位、writeSpinCount 是怎么配合的？**

**答题主线**：`write` 只是入队；`flush` 驱动真正的写循环；`totalPendingSize` 与高低水位驱动 `isWritable`/`channelWritabilityChanged` 实现背压；写不完时靠 `OP_WRITE` 或延后 `flushTask` 重试。

![Q8 写操作与背压](/images/netty/diagrams/q8-write-backpressure.svg)

### 源码解析

- **write 路径**：`channel.write()` → pipeline outbound → `HeadContext.write` → `unsafe.write()`：`assertEventLoop()`、`filterOutboundMessage`（如 NioSocketChannel 把消息转成 ByteBuf）、用 `MessageSizeEstimator` 估算大小，然后 `outboundBuffer.addMessage(msg, size, promise)`（[AbstractChannel.java:711-747](../transport/src/main/java/io/netty/channel/AbstractChannel.java#L711)）。**此时数据还没有真正发送，只是进入待写链表**。
- **flush 路径**：`flush()` → `outboundBuffer.addFlush()`（把未刷新的 entry 移到 flushed 区，[ChannelOutboundBuffer.java:148](../transport/src/main/java/io/netty/channel/ChannelOutboundBuffer.java#L148)）→ `flush0()` → `doWrite(outboundBuffer)`（[AbstractChannel.java:749-760](../transport/src/main/java/io/netty/channel/AbstractChannel.java#L749)、[763](../transport/src/main/java/io/netty/channel/AbstractChannel.java#L763)）。
- **高低水位（背压核心）**：
  - `addMessage` 时累加 `totalPendingSize`；`incrementPendingOutboundBytes()` 发现超过 `writeBufferHighWaterMark`（默认 64 KiB）就 `setUnwritable()`（[ChannelOutboundBuffer.java:194-207](../transport/src/main/java/io/netty/channel/ChannelOutboundBuffer.java#L194)），并通过 EventLoop 异步触发 `channelWritabilityChanged`（[649-677](../transport/src/main/java/io/netty/channel/ChannelOutboundBuffer.java#L649)）。
  - 写成功/失败移除 entry 时递减，低于 `writeBufferLowWaterMark`（默认 32 KiB）再 `setWritable()`（[217-226](../transport/src/main/java/io/netty/channel/ChannelOutboundBuffer.java#L217)、[WriteBufferWaterMark.java:38-42](../transport/src/main/java/io/netty/channel/WriteBufferWaterMark.java#L38)）。
  - 业务侧：写前判断 `channel.isWritable()`，或在 `channelWritabilityChanged()` 里关闭/恢复 `autoRead`，让上游减速；高低水位的迟滞避免在阈值附近抖动；`totalPendingSize` 的大小计算规则见 `total(Object msg)`（[228-239](../transport/src/main/java/io/netty/channel/ChannelOutboundBuffer.java#L228)）。
  - 另有用户自定义 writability（`setUserDefinedWritability`）通过 `unwritable` 位掩码管理。
- **写循环**：`NioSocketChannel.doWrite()`：`writeSpinCount = config().getWriteSpinCount()`（默认 16，[DefaultChannelConfig.java:65](../transport/src/main/java/io/netty/channel/DefaultChannelConfig.java#L65)），每轮用 `in.nioBuffers(1024, maxBytesPerGatheringWrite)` 取待写视图，单 buffer 调 `ch.write(buffer)`，多 buffer 调 `ch.write(nioBuffers, 0, nioBufferCnt)` 做 gather write（[NioSocketChannel.java:379-444](../transport/src/main/java/io/netty/channel/socket/nio/NioSocketChannel.java#L379)）；每次写入后动态调整 `maxBytesPerGatheringWrite`（[413](../transport/src/main/java/io/netty/channel/socket/nio/NioSocketChannel.java#L413)、[429](../transport/src/main/java/io/netty/channel/socket/nio/NioSocketChannel.java#L429)），并 `in.removeBytes(localWrittenBytes)` 推进 promise。
  - 内核发送缓冲满、一次写入 0 字节：`incompleteWrite(true)` → `setOpWrite()` 向 Selector 注册 `OP_WRITE`，等可写事件再继续（[AbstractNioByteChannel.java:299-345](../transport/src/main/java/io/netty/channel/nio/AbstractNioByteChannel.java#L299)）。
  - 16 次 spin 用完仍有数据：`incompleteWrite(false)` → 清 `OP_WRITE`，通过 `eventLoop().execute(flushTask)` 让出时间片后继续 flush（[304-312](../transport/src/main/java/io/netty/channel/nio/AbstractNioByteChannel.java#L304)）。
- **优化点**：`voidPromise()` 复用无意义的 promise 减少对象分配；写失败/取消时 `remove(cause)` 会递减 pending 并触发可写性通知。

```java
// ChannelOutboundBuffer.java:198-207（节选：写入时检查高水位）
private void incrementPendingOutboundBytes(long size, boolean invokeLater) {
    if (size == 0) {
        return;
    }
    long newWriteBufferSize = TOTAL_PENDING_SIZE_UPDATER.addAndGet(this, size);
    if (newWriteBufferSize > channel.config().getWriteBufferHighWaterMark()) {
        // 超过高水位（默认 64 KiB）→ 标记不可写并通知 pipeline
        setUnwritable(invokeLater);
    }
}
```

```java
// ChannelOutboundBuffer.java:217-226（节选：写完/移除后检查低水位）
private void decrementPendingOutboundBytes(long size, boolean invokeLater, boolean notifyWritability) {
    if (size == 0) {
        return;
    }
    long newWriteBufferSize = TOTAL_PENDING_SIZE_UPDATER.addAndGet(this, -size);
    if (notifyWritability && newWriteBufferSize < channel.config().getWriteBufferLowWaterMark()) {
        // 低于低水位（默认 32 KiB）→ 重新标记可写
        setWritable(invokeLater);
    }
}
```

### 高频追问

- **`write` 后不 `flush` 会怎样？** 数据只停留在 `ChannelOutboundBuffer` 的未刷新链表中，只有 `flush`/`writeAndFlush` 才真正调用 `doWrite`；所以循环里大量 `write` 再 `flush` 能批量合并系统调用。
- **如何优雅处理下游消费慢（端到端背压）？** 监听 `channelWritabilityChanged`：不可写时 `autoRead=false` 暂停读取对端数据（或拒绝上游业务数据），恢复后再开启读取；避免只靠 `write` 时丢弃数据。
- **`channelWritabilityChanged` 在哪个线程回调？** 通过 `eventLoop().execute(task)` 异步触发（[ChannelOutboundBuffer.java:662-677](../transport/src/main/java/io/netty/channel/ChannelOutboundBuffer.java#L662)），与 handler 一样在 EventLoop 线程上执行。

## Q9 FastThreadLocal 与 Recycler

**面试官：FastThreadLocal 为什么比 ThreadLocal 快？Recycler 是怎么做对象池的？**

**答题主线**：FastThreadLocal 用「全局分配常量 index + 线程对象直接持有数组」实现 O(1) 无哈希寻址；Recycler 是轻量线程本地对象池，4.2 用 `LocalPool`（owner 线程 batch 数组 + JCTools 队列）。

### FastThreadLocal

- JDK `ThreadLocal` 的值存在 `Thread.threadLocalMap`（开放寻址哈希表 + `WeakReference<ThreadLocal>`），`get/set` 需要算 hash、处理冲突并清理弱引用。
- Netty 的 `FastThreadLocal` 在构造时通过 `InternalThreadLocalMap.nextVariableIndex()` 分配一个全局递增的常量 `index`（[FastThreadLocal.java:126-129](../common/src/main/java/io/netty/util/concurrent/FastThreadLocal.java#L126)）；每个 `FastThreadLocalThread` 线程对象上直接持有 `InternalThreadLocalMap` 字段，`get()` 用 `index` 直接数组寻址（`Object[] indexedVariables`），O(1) 无哈希无冲突（[FastThreadLocal.java:32-35](../common/src/main/java/io/netty/util/concurrent/FastThreadLocal.java#L32)、[136-145](../common/src/main/java/io/netty/util/concurrent/FastThreadLocal.java#L136)；[InternalThreadLocalMap.java:46](../common/src/main/java/io/netty/util/internal/InternalThreadLocalMap.java#L46)、[64](../common/src/main/java/io/netty/util/internal/InternalThreadLocalMap.java#L64)、[104-124](../common/src/main/java/io/netty/util/internal/InternalThreadLocalMap.java#L104)）。
- 非 `FastThreadLocalThread` 线程走 `slowGet()` 降级使用普通 `ThreadLocal`；`VARIABLES_TO_REMOVE_INDEX` 记录所有注册过的 `FastThreadLocal`，线程结束时 `removeAll()` 调用其清理并销毁 map（[FastThreadLocal.java:55-72](../common/src/main/java/io/netty/util/concurrent/FastThreadLocal.java#L55)、[99-123](../common/src/main/java/io/netty/util/concurrent/FastThreadLocal.java#L99)）。Netty 的 EventLoop 线程由 `DefaultThreadFactory` 创建为 `FastThreadLocalThread`（[DefaultThreadFactory.java:120-121](../common/src/main/java/io/netty/util/concurrent/DefaultThreadFactory.java#L120)）。

| 维度 | `ThreadLocal` | `FastThreadLocal` |
| --- | --- | --- |
| 存储 | `ThreadLocalMap` 哈希表 | `InternalThreadLocalMap.indexedVariables[]` 数组 |
| 寻址 | hash + 探测 + 弱引用清理 | 常量 `index` 直接下标访问 |
| 清理 | 依赖弱引用 + 下一次操作时清理 | `removeAll()` 遍历 `variablesToRemove` 主动清理 |
| 非 Netty 线程 | — | 自动降级为普通 `ThreadLocal` |

### Recycler（轻量对象池）

- 目标：复用**对象实例本身**（减少对象分配与 GC），与内存池（复用字节内存）是两回事。
- 本分支（4.2）实现：`Recycler` 用 `FastThreadLocal<LocalPool>` 为每个线程提供本地池（[Recycler.java:122-123](../common/src/main/java/io/netty/util/Recycler.java#L122)、[272](../common/src/main/java/io/netty/util/Recycler.java#L272)）；`LocalPool` 持有 owner 线程和一个 `batch` 数组（默认 `chunkSize = 32`）作为同线程无锁快路径：`release` 同线程直接压数组，`acquire` 弹出（[Recycler.java:502-588](../common/src/main/java/io/netty/util/Recycler.java#L502)）；跨线程回收通过 JCTools `MessagePassingQueue`（同线程场景用 MPSC，共享模式用 MPMC，[532-550](../common/src/main/java/io/netty/util/Recycler.java#L532)）传递。
- 限流与上限：每线程默认上限 4096（[Recycler.java:77-95](../common/src/main/java/io/netty/util/Recycler.java#L77)）；`ratio` 默认 8，对新 handle 每 8 次尝试才允许入池一次，避免分配高峰把池撑大（[97-100](../common/src/main/java/io/netty/util/Recycler.java#L97)、[596-608](../common/src/main/java/io/netty/util/Recycler.java#L596)）；禁用时返回 `NOOP_HANDLE`。
- 典型使用者：4.2 的 `AdaptiveByteBuf` 外层对象用 `AdaptiveRecycler extends Recycler<AdaptiveByteBuf>` 复用（[AdaptivePoolingAllocator.java:1316](../buffer/src/main/java/io/netty/buffer/AdaptivePoolingAllocator.java#L1316)）。
- **4.2 差异**：4.1 常见资料中的 `WeakOrderQueue` / 栈窃取实现，在本分支源码中已改为 `LocalPool`（owner 线程 batch 数组）+ JCTools `MessagePassingQueue`。

### 高频追问

- **FastThreadLocal 为什么快？** 省掉哈希计算、开放寻址探测和弱引用查找，就是一次对象字段读取 + 数组下标访问；但前提是线程是 `FastThreadLocalThread`（Netty EventLoop 满足）。
- **内存池和对象池有什么区别？** 内存池（PoolArena/Chunk/Page）管的是「字节数组/直接内存」的分配与复用；Recycler 管的是「Java 对象实例」的复用（如 `AdaptiveByteBuf`、`ChannelOutboundBuffer.Entry` 等外层包装）。

## Q10 Future Promise 与 DefaultPromise

**面试官：Netty 的 Future / Promise 机制？`DefaultPromise` 怎么保证线程安全？怎么处理监听器和死锁？**

**答题主线**：`Future` 只读、`Promise` 可写；完成态用 CAS 保证只完成一次；监听器注册/通知在锁保护下完成，并保证在 EventLoop 线程执行、防止递归爆栈；`await/sync` 在 EventLoop 线程会触发死锁检测。

![Q10 DefaultPromise 监听器通知时序](/images/netty/diagrams/q10-default-promise.svg)

### 源码解析

- **Future vs Promise**：`Future` 是只读结果视图；`Promise` 是写入端（`setSuccess/setFailure`）；`ChannelPromise` 绑定 Channel。Channel 写操作常用 `ctx.newPromise()` 创建（[AbstractChannelHandlerContext.java:870](../transport/src/main/java/io/netty/channel/AbstractChannelHandlerContext.java#L870)）。
- **完成状态 CAS**：`setValue0()` 用 `RESULT_UPDATER.compareAndSet(null, result)` 保证只完成一次（[DefaultPromise.java:646-655](../common/src/main/java/io/netty/util/concurrent/DefaultPromise.java#L646)）；设置成功后调用 `notifyListeners()`。
- **监听器注册**：`addListener()` 在 `synchronized (this)` 中判断是否已完成：未完成就追加到 `listener` / `DefaultFutureListeners`；已完成则立即通知（[DefaultPromise.java:191-219](../common/src/main/java/io/netty/util/concurrent/DefaultPromise.java#L191)）。监听器链表本身由 `this` 锁保护（[67-70](../common/src/main/java/io/netty/util/concurrent/DefaultPromise.java#L67)）。
- **在哪个线程通知**：`notifyListeners()` 若当前线程就是 `executor.inEventLoop()` 且递归深度 `futureListenerStackDepth < MAX_LISTENER_STACK_DEPTH`（默认 8，可由 `io.netty.defaultPromise.maxListenerStackDepth` 配置，[DefaultPromise.java:47-53](../common/src/main/java/io/netty/util/concurrent/DefaultPromise.java#L47)），直接同步回调；否则包装成任务交给 `executor` 执行（[498-520](../common/src/main/java/io/netty/util/concurrent/DefaultPromise.java#L498)）。这样既保证监听器默认在 EventLoop 线程执行（业务侧不用加锁），又防止 `write → listener → write → listener` 递归导致 `StackOverflowError`。
- **不丢通知**：`notifyListenersNow()` 在锁内把当前 listener 列表取走并置空，然后逐个调用；调用完再检查是否有新添加的 listener，有就继续循环，因此「通知过程中新注册的监听器」也不会漏（[552-591](../common/src/main/java/io/netty/util/concurrent/DefaultPromise.java#L552)）。

```java
// DefaultPromise.java:498-520（节选：监听器通知的线程与栈深控制）
private void notifyListeners() {
    EventExecutor executor = executor();
    if (executor.inEventLoop()) {
        final InternalThreadLocalMap threadLocals = InternalThreadLocalMap.get();
        final int stackDepth = threadLocals.futureListenerStackDepth();
        if (stackDepth < MAX_LISTENER_STACK_DEPTH) {   // 默认 8
            threadLocals.setFutureListenerStackDepth(stackDepth + 1);
            try {
                notifyListenersNow();                  // 在当前 EventLoop 线程内直接回调
            } finally {
                threadLocals.setFutureListenerStackDepth(stackDepth);
            }
            return;
        }
    }
    // 不在 EventLoop 线程或递归过深：交给 executor 调度，避免死锁/爆栈
    safeExecute(executor, new Runnable() {
        @Override
        public void run() {
            notifyListenersNow();
        }
    });
}
```

- **阻塞与死锁检测**：`await()/sync()` 前调用 `checkDeadLock()`，若 `executor != null && executor.inEventLoop()` 直接抛 `BlockingOperationException`（[DefaultPromise.java:474-478](../common/src/main/java/io/netty/util/concurrent/DefaultPromise.java#L474)）——在 EventLoop 线程上等待自己线程要执行的任务必然死锁。

### 高频追问

- **EventLoop 里能 `sync()` 吗？** 不能。`sync()` 在 EventLoop 线程会触发 `BlockingOperationException`；正确做法是 `addListener`/`ChannelFutureListener` 回调，或把等待逻辑放到业务线程（例如 `main` 里的 `serverChannel.closeFuture().sync()`）。
- **Promise 的 `setSuccess` 只能在 EventLoop 线程调用吗？** `ChannelPromise` 通常绑定 EventLoop 并通过 executor 回调监听器，`DefaultPromise` 本身对完成操作是线程安全的（CAS + synchronized），但业务上推荐在 Channel 的 EventLoop 上完成。
- **`sync()` 和 `await()` 区别？** `sync()` 不可中断地等待（`awaitUninterruptibly` 类似语义）并在失败时重新抛出 cause；`await()` 可被中断且只返回 boolean。二者都会做死锁检测。

## Q11 生态：哪些项目用到了 Netty，分别怎么用

**面试官：你了解哪些项目用到了 Netty？它们分别在什么位置、是怎么用的？**

**答题主线**：Netty 是 Java 网络中间件的「底座」，主要集中在 5 类场景：RPC/微服务、数据库/搜索、消息队列/日志存储、大数据计算、Web 框架/客户端。回答时按「项目 → 用在哪一层 → 用了 Netty 哪些能力 → 关键类/配置」讲，并挑 2 个结合前面 Q1–Q10 展开。

![Q11 Netty 生态全景](/images/netty/diagrams/q11-ecosystem.svg)

**12 个典型项目总览**

| 项目 | 类别 | Netty 在其中的位置 | 用到的 Netty 能力 |
| --- | --- | --- | --- |
| Apache Dubbo | RPC | `dubbo-remoting-netty4` 通信层 | `ServerBootstrap`/`Bootstrap`、`EventLoopGroup`、`ByteToMessageDecoder`/`MessageToByteEncoder` 适配 `Codec2`、`IdleStateHandler`、TLS |
| gRPC-Java | RPC | Netty HTTP/2 Transport（`grpc-netty`/`grpc-netty-shaded`） | HTTP/2 编解码与多路复用、`ByteBuf`、TLS、可插拔 `EventLoopGroup` |
| Elasticsearch | 搜索/存储 | HTTP REST 层 + 节点间 Transport 层 | HTTP 编解码/压缩、`ServerBootstrap`、共享 `EventLoopGroup`、TLS |
| Apache Cassandra | 数据库 | CQL native protocol + 节点间消息 | `EpollEventLoopGroup`/`NioEventLoopGroup`、帧编解码、TLS、基于许可的读暂停（背压） |
| Apache RocketMQ | 消息队列 | `rocketmq-remoting` | `ServerBootstrap`/`Bootstrap`、`LengthFieldBasedFrameDecoder`、`MessageToByteEncoder`、`IdleStateHandler` |
| Apache Pulsar | 消息队列 | Broker/Client 二进制协议 | `ChannelInitializer`、`FlushConsolidationHandler`、帧解码、流控 handler、TLS/HAProxy |
| Apache Spark | 大数据 | RPC（`NettyRpcEnv`）+ Block/Shuffle 传输 | `TransportContext`、`IdleStateHandler`、`SslHandler`、`ByteBuf`、native transport |
| Apache Flink | 大数据 | TaskManager 网络栈（Shuffle） | `NettyConnectionManager`（`NettyServer`/`NettyClient`）、`taskmanager.network.netty.*` 调优 |
| Reactor Netty / Spring WebFlux | Web 框架 | Spring WebFlux 默认响应式服务器 | `HttpServer`/`HttpClient`、背压、连接池、TCP/UDP/QUIC |
| Vert.x | 响应式工具包 | 全部网络能力 | Event Loop 封装、`netty-codec-haproxy`、`netty-codec-native-quic` |
| Lettuce | Redis 客户端 | 连接与协议层 | `EventLoopGroup`、`Bootstrap`、RESP 编解码、TLS |
| Redisson | Redis 客户端 | 连接层 | `Bootstrap`、NIO/epoll/kqueue/io_uring、Unix Domain Socket |

### RPC 与微服务框架

**Apache Dubbo**

- **位置**：Dubbo 的传输层通过 SPI 抽象 `Transporter`/`Server`/`Client`，默认 Netty 实现位于 `dubbo-remoting-netty4`；`NettyServer`/`NettyClient` 分别启动服务端与客户端。
- **怎么用**：
  - 服务端 `NettyServer.doOpen()` 创建 `ServerBootstrap` 和 boss/worker `EventLoopGroup`；`initServerBootstrap()` 的 pipeline 依次挂：TLS 协商 `SslServerTlsHandler` → `NettyCodecAdapter` 的 decoder/encoder → `IdleStateHandler`（`closeTimeout`）→ `NettyServerHandler`（[NettyServer.java](https://github.com/apache/dubbo/blob/3.3/dubbo-remoting/dubbo-remoting-netty4/src/main/java/org/apache/dubbo/remoting/transport/netty4/NettyServer.java)）。
  - 客户端 `NettyClient` 用 `Bootstrap` 组装 pipeline：decoder/encoder → `IdleStateHandler(heartbeatInterval, ...)` 做心跳 → `NettyClientHandler`；每个连接包装成 `NettyChannel`（[NettyClient.java](https://github.com/apache/dubbo/blob/3.3/dubbo-remoting/dubbo-remoting-netty4/src/main/java/org/apache/dubbo/remoting/transport/netty4/NettyClient.java)）。
  - `NettyCodecAdapter` 是桥接层：`InternalEncoder extends MessageToByteEncoder`、`InternalDecoder extends ByteToMessageDecoder`，把 Dubbo 的 `Codec2` 协议编解码接入 Netty pipeline；`InternalDecoder` 遇到 `Codec2.DecodeResult.NEED_MORE_INPUT` 时等待更多数据——对应 Q7 的粘包/半包处理（[NettyCodecAdapter.java](https://github.com/apache/dubbo/blob/3.3/dubbo-remoting/dubbo-remoting-netty4/src/main/java/org/apache/dubbo/remoting/transport/netty4/NettyCodecAdapter.java)）。
  - `NettyServerHandler extends ChannelDuplexHandler` 在 `userEventTriggered` 中处理 `IdleStateEvent`，空闲超时关闭连接（[NettyServerHandler.java](https://github.com/apache/dubbo/blob/3.3/dubbo-remoting/dubbo-remoting-netty4/src/main/java/org/apache/dubbo/remoting/transport/netty4/NettyServerHandler.java)）。
- **对应考点**：Q1 线程模型、Q6 Pipeline、Q7 解码与半包、Q8 写缓冲与 `IdleStateHandler`。
- 补充：Dubbo 3 的 Triple 协议基于 HTTP/2，并与 gRPC 互通（[Triple 文档](https://dubbo.apache.org/en/overview/mannual/java-sdk/reference-manual/protocol/triple/)）。

**gRPC-Java**

- **位置**：gRPC 由 Stub / Channel / Transport 三层组成；Transport 可插拔，**Netty-based HTTP/2 transport 是主力实现**，即 `grpc-netty` / `grpc-netty-shaded`（推荐 shaded 版以减少依赖冲突）；Android 用 OkHttp transport，进程内测试用 in-process transport（[grpc-java README](https://github.com/grpc/grpc-java#readme)）。
- **怎么用**：`NettyServerBuilder` / `NettyChannelBuilder` 组装 boss/worker `EventLoopGroup`、`SslContext` 与 Netty HTTP/2 编解码器；一条 HTTP/2 连接通过 stream 多路复用多个 RPC；消息体使用 `ByteBuf`，TLS 由 Netty `SslHandler`/`SslContext` 完成。
- **对应考点**：Q1 主从线程池、Q3 `ByteBuf`、Q6 Pipeline；面试中能提到 Netty 的 HTTP/2 handler（如 `Http2FrameCodec`、`Http2MultiplexHandler`）会更有说服力。

### 数据库与搜索

**Elasticsearch**

- **位置**：`modules/transport-netty4` 模块；两类服务都基于 Netty：
  - `Netty4HttpServerTransport`：对外 REST/HTTP 层（默认 9200），用 Netty `ServerBootstrap` 启动，pipeline 中加入 HTTP 编解码、`HttpContentDecompressor`/`HttpContentCompressor` 等（[Netty4HttpServerTransport.java](https://github.com/elastic/elasticsearch/blob/main/modules/transport-netty4/src/main/java/org/elasticsearch/http/netty4/Netty4HttpServerTransport.java)）。
  - `Netty4Transport`：节点间 transport 层（默认 9300），创建 `ServerBootstrap`/`Bootstrap`、`AdaptiveRecvByteBufAllocator`，承载集群状态、分片请求等节点通信（[Netty4Transport.java](https://github.com/elastic/elasticsearch/blob/main/modules/transport-netty4/src/main/java/org/elasticsearch/transport/netty4/Netty4Transport.java)）。
- **怎么用**：HTTP 与 transport 共享 `SharedGroupFactory` 管理的 `EventLoopGroup`；Netty 负责传输、HTTP 编解码/压缩、TLS，ES 在其上实现 REST 路由和自定义二进制 transport 协议。
- **对应考点**：Q1 EventLoop 共享、Q5 零拷贝、Q7 协议帧。

**Apache Cassandra**

- **位置与用法**：
  - CQL 原生协议（native protocol）：`org.apache.cassandra.transport.Server` 创建 `EpollEventLoopGroup` 或 `NioEventLoopGroup`（[Server.java](https://github.com/apache/cassandra/blob/trunk/src/java/org/apache/cassandra/transport/Server.java)）；`PipelineConfigurator` 使用 `ServerBootstrap`、`EpollServerSocketChannel`/`NioServerSocketChannel`、`ChannelPipeline`，挂 `SslHandler`、`FrameDecoderCrc`/`FrameDecoderLZ4`、`FrameEncoderCrc`/`FrameEncoderLZ4` 等（[PipelineConfigurator.java](https://github.com/apache/cassandra/blob/trunk/src/java/org/apache/cassandra/transport/PipelineConfigurator.java)）。
  - 节点间通信：Cassandra 4.0 起节点间消息迁移到 Netty；`MessagingService` 的 javadoc 写明 outbound pipeline 大致是 `[(optional) SslHandler] <- [FrameEncoder] ...`，inbound 是 `[(optional) SslHandler] -> [FrameDecoder] -> [InboundMessageHandler]`；其中 `InboundMessageHandler` 通过消息大小「许可（permits）」做背压，许可不足时让 `FrameDecoder` 停止从网络读（[MessagingService.java](https://github.com/apache/cassandra/blob/trunk/src/java/org/apache/cassandra/net/MessagingService.java)）。
- **对应考点**：Q2 非阻塞 EventLoop 取代每连接线程、Q8 背压思想、Q7 帧解码与压缩。

### 消息队列与日志存储

**Apache RocketMQ**

- **位置**：`rocketmq-remoting` 模块，Broker、NameServer、Client 共用；服务端 `NettyRemotingServer`，客户端 `NettyRemotingClient`。
- **怎么用**：
  - `NettyRemotingServer` 创建 `ServerBootstrap`、boss/selector 两个 `EventLoopGroup`；pipeline 挂 `HandshakeHandler`（`ByteToMessageDecoder` 处理握手）、`NettyDecoder`、`NettyEncoder`、`IdleStateHandler`、`NettyServerHandler`（[NettyRemotingServer.java](https://github.com/apache/rocketmq/blob/develop/remoting/src/main/java/org/apache/rocketmq/remoting/netty/NettyRemotingServer.java)）。
  - `NettyDecoder extends LengthFieldBasedFrameDecoder`，解码后交给 `RemotingCommand.decode(frame)`；`NettyEncoder extends MessageToByteEncoder<RemotingCommand>` 编码响应（[NettyDecoder.java](https://github.com/apache/rocketmq/blob/develop/remoting/src/main/java/org/apache/rocketmq/remoting/netty/NettyDecoder.java)、[NettyEncoder.java](https://github.com/apache/rocketmq/blob/develop/remoting/src/main/java/org/apache/rocketmq/remoting/netty/NettyEncoder.java)）。
  - 长连接上通过 `RemotingCommand` 的请求 ID 做请求-响应关联；`IdleStateHandler` 负责空闲检测。
- **对应考点**：Q7 `LengthFieldBasedFrameDecoder` 的工业级用法、Q8 `writeSpinCount`/水位、Q1 主从 EventLoopGroup。

**Apache Pulsar**

- **位置**：Broker 与客户端之间自定义二进制协议运行在 Netty 上；Broker 侧 `PulsarChannelInitializer extends ChannelInitializer<SocketChannel>` 组装 pipeline（[PulsarChannelInitializer.java](https://github.com/apache/pulsar/blob/master/pulsar-broker/src/main/java/org/apache/pulsar/broker/service/PulsarChannelInitializer.java)）。
- **怎么用**（按源码中的 `addLast` 顺序）：
  - `FlushConsolidationHandler(1024, true)`：合并多次 flush，减少系统调用（对应 Q8 写路径）；
  - TLS handler（`SslContext` 创建）；
  - `ByteBufPairEncoder`、可选 HAProxy `OptionalProxyProtocolDecoder`、`FrameDecoderUtil.addFrameDecoder` 编解码帧；
  - `PulsarFlowControlHandler`（或基于内存的 `configureRequestMemory`）做流控，最后交给 `ServerConnection` 业务 handler。
- **对应考点**：Q6 Pipeline 组装、Q8 flush 合并与流控、Q7 帧解码。

### 大数据计算

**Apache Spark**

- **位置**：Spark RPC 与 Block/Shuffle 数据传输都基于 Netty：
  - `NettyRpcEnv`（`core` 的 `rpc/netty`）实现 Spark RPC 环境，内部用 `SparkTransportConf` 构建 `TransportContext`，并通过 `NettyRpcHandler` 把消息分发到 `Dispatcher`（[NettyRpcEnv.scala](https://github.com/apache/spark/blob/master/core/src/main/scala/org/apache/spark/rpc/netty/NettyRpcEnv.scala)）。
  - `NettyBlockTransferService` 用 `TransportContext` + `NettyBlockRpcServer` 提供 block 数据传输服务（Shuffle fetch）（[NettyBlockTransferService.scala](https://github.com/apache/spark/blob/master/core/src/main/scala/org/apache/spark/network/netty/NettyBlockTransferService.scala)）。
  - 底层 `TransportContext` 使用 Netty 的 `ChannelPipeline`、`IdleStateHandler`、`SslHandler`、`ChunkedWriteHandler` 等（[TransportContext.java](https://github.com/apache/spark/blob/master/common/network-common/src/main/java/org/apache/spark/network/TransportContext.java)）。
- **配置**：Spark 配置文档中多处 `(Netty only)` 选项，并支持指定 Netty transport 的 IO 模式（`AUTO` 时可用 native 库）（[Spark 配置文档](https://spark.apache.org/docs/latest/configuration.html)）。
- **对应考点**：Q1 EventLoop、Q3 `ByteBuf`、Q6 Pipeline、Q7 自定义消息编解码、Q8 零拷贝/水位。

**Apache Flink**

- **位置**：Flink Runtime 网络栈（TaskManager 之间交换中间结果分区/Shuffle 数据）使用 Netty；`NettyConnectionManager` 创建 `NettyServer` 与 `NettyClient`（[NettyConnectionManager.java](https://github.com/apache/flink/blob/master/flink-runtime/src/main/java/org/apache/flink/runtime/io/network/netty/NettyConnectionManager.java)）。
- **怎么用**：TaskManager 通过 `NettyServer` 接收 partition 请求、`NettyClient` 拉取 buffer 数据；Flink 在 Netty 之上抽象自己的 `NetworkBuffer` 和基于 credit 的流控/反压机制。
- **配置**：调优参数集中在 `taskmanager.network.netty.*`，例如 `client.connectTimeoutSec`、TCP keepalive 等（[Flink 配置文档](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/config/)）。
- **对应考点**：Q1 EventLoop、Q3 Buffer、Q8 背压。

### Web 框架与客户端

**Reactor Netty → Spring WebFlux / Spring Cloud Gateway**

- **Reactor Netty**：README 定义其为「基于 Netty 的非阻塞、可背压的 TCP/HTTP/UDP/QUIC 客户端与服务端」，提供 `HttpServer`、`HttpClient`、`TcpServer`、`TcpClient` 与 `ByteBufFlux` 等 API（[reactor-netty README](https://github.com/reactor/reactor-netty#readme)）。
- **Spring WebFlux**：Spring Boot 的 `spring-boot-starter-webflux` 依赖 `spring-boot-starter-reactor-netty`（[4.2.1 POM](https://repo1.maven.org/maven2/org/springframework/boot/spring-boot-starter-webflux/4.2.1/spring-boot-starter-webflux-4.2.1.pom)），因此默认使用 Reactor Netty 作为响应式 Web 服务器；也可切换 Tomcat/Jetty（Spring Boot 文档列出 Reactor Netty、Tomcat、Jetty 三种内嵌 reactive server，[Spring Boot docs](https://docs.spring.io/spring-boot/reference/web/reactive.html)）。
- **怎么用**：WebFlux 把请求映射到 `Mono`/`Flux`，Reactor Netty 基于 Netty 的 EventLoop、`ByteBuf`、pipeline 处理网络 I/O 与背压；Spring Cloud Gateway 也构建在 Spring WebFlux + Project Reactor 之上（[Spring Cloud Gateway docs](https://docs.spring.io/spring-cloud-gateway/reference/index.html)）。

**Vert.x**

- **位置**：Vert.x 基于 Netty 的 JVM 响应式工具包，提供 HTTP/WebSocket/TCP/UDP/QUIC、Event Bus 等能力。
- **怎么用**：Vert.x 在其上封装 Event Loop/Verticle 编程模型；文档中网络日志直接指向 Netty `io.netty.handler.logging.LoggingHandler`，QUIC 依赖 `netty-codec-native-quic`，HAProxy 支持依赖 `netty-codec-haproxy`（[Vert.x core docs](https://vertx.io/docs/vertx-core/java/)）。

**Lettuce**

- **位置**：Redis 客户端；README 明确「built with netty」，提供线程安全的同步/异步/Reactive API（[Lettuce README](https://github.com/redis/lettuce#readme)）。
- **怎么用**：`RedisClient` 持有 Netty 的 `EventLoopGroup` 集合（源码 javadoc 说明），通过 Netty `Bootstrap`/`ChannelPipeline` 管理连接、RESP 协议编解码、TLS 以及 Redis Cluster/Sentinel 拓扑刷新（[RedisClient.java](https://github.com/redis/lettuce/blob/main/src/main/java/io/lettuce/core/RedisClient.java)）。

**Redisson**

- **位置**：Redis/Valkey 客户端与分布式数据结构库；连接层基于 Netty。
- **怎么用**：`RedisClient` 使用 Netty `Bootstrap` + `NioEventLoopGroup`，根据平台选择 `EpollSocketChannel`/`KQueueSocketChannel`/`IoUringChannelOption`、`NioSocketChannel`、`DomainSocketChannel`，支持 epoll/kqueue/io_uring 与 Unix Domain Socket（[RedisClient.java](https://github.com/redisson/redisson/blob/master/redisson/src/main/java/org/redisson/client/RedisClient.java)）。

**Async HTTP Client（补充）**

- README 写明「built on top of Netty」，并通过 `netty-transport-native-epoll`、`netty-transport-native-io_uring` 支持 native transport（[README](https://github.com/AsyncHttpClient/async-http-client#readme)）。

### 其他生态与易混点

- **Netty 官方 Related Projects 清单**（[netty.io/wiki/related-projects.html](https://netty.io/wiki/related-projects.html)）还收录了：Akka、Apache BookKeeper、Apache HBase、Apache James、Apache Tajo、Finagle、Gatling、Infinispan、jasync-sql、Micronaut、Moquette MQTT、Play Framework、Spigot、SwiftNIO 等。其中 SwiftNIO 是 Apple 用 Swift 实现的「Netty 双胞胎」，Moquette 用 Netty 做 MQTT 协议编解码。
- **易混点**：Kafka 与 ZooKeeper 的核心网络层不是 Netty——Kafka 客户端网络层的 `Selector` 基于 `java.nio.channels`（[Kafka Selector.java](https://github.com/apache/kafka/blob/trunk/clients/src/main/java/org/apache/kafka/common/network/Selector.java)），ZooKeeper 的 `NIOServerCnxnFactory` 也直接使用 Java NIO（[NIOServerCnxnFactory.java](https://github.com/apache/zookeeper/blob/master/zookeeper-server/src/main/java/org/apache/zookeeper/server/NIOServerCnxnFactory.java)）。这说明不用 Netty 也能做高性能网络，Netty 解决的是 Reactor/线程模型、Buffer/池化、编解码、Pipeline 等工程化问题。

**面试作答模板**

1. **先分类**：Netty 是「网络底座」，常见于 RPC（Dubbo、gRPC）、数据库/搜索（Elasticsearch、Cassandra）、消息队列（RocketMQ、Pulsar）、大数据（Spark、Flink）、Web/客户端（Reactor Netty/WebFlux、Vert.x、Lettuce、Redisson）。
2. **挑两个讲细节**：
   - Dubbo：`NettyServer`/`NettyClient` + `NettyCodecAdapter`（`Codec2` 接入 `ByteToMessageDecoder`/`MessageToByteEncoder`）+ `IdleStateHandler` 心跳 + `NettyServerHandler` 关闭空闲连接。
   - RocketMQ 或 gRPC：RocketMQ 的 `NettyDecoder extends LengthFieldBasedFrameDecoder` 正好对应 Q7；gRPC 的 Netty HTTP/2 transport 对应 Pipeline/HTTP2/ByteBuf。
3. **落到考点**：每个项目都映射回 Q1–Q10（EventLoop、ByteBuf、Pipeline、编解码、水位/背压、Promise），避免只背项目名。

## 4.2 与 4.1 常见答案差异速查

| 知识点 | 4.1 常见回答 | 本仓库 4.2 实际源码 |
| --- | --- | --- |
| NIO 事件循环 | `NioEventLoop.run()` 自带 select/process | `NioEventLoop` 已 `@Deprecated`，`SingleThreadIoEventLoop.run()` + `NioIoHandler.run()`（[NioEventLoop.java:42-45](../transport/src/main/java/io/netty/channel/nio/NioEventLoop.java#L42)、[SingleThreadIoEventLoop.java:218](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java#L218)） |
| `ioRatio` | 默认 50，按 I/O 耗时比例跑任务 | 默认 100，任务预算由 `maxTaskProcessingQuantumNs`（默认 1s）控制，`< 100` 才启用比例预算（[SingleThreadIoEventLoop.java:40-48](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java#L40)） |
| 默认分配器 | `PooledByteBufAllocator` | `ByteBufAllocator.DEFAULT` 默认 `adaptive` → `AdaptiveByteBufAllocator`（实验性）（[ByteBufUtil.java:79-98](../buffer/src/main/java/io/netty/buffer/ByteBufUtil.java#L79)） |
| 无锁唤醒 | 每次 `execute` 调 `selector.wakeup()` | `wakeupState` 状态机，只在 `SELECTING` 时 wakeup（[NioIoHandler.java:583-605](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java#L583)） |
| `Recycler` | `WeakOrderQueue` + 栈 | `LocalPool`（owner + batch 数组）+ JCTools MPSC/MPMC 队列（[Recycler.java:502-617](../common/src/main/java/io/netty/util/Recycler.java#L502)） |
| 原生传输 | epoll / kqueue | 新增 `transport-native-io_uring`（Linux io_uring，需 Java 9+） |

## 附录 源码索引

| 题目 | 文件 | 关键位置 |
| --- | --- | --- |
| Q1 | [MultithreadEventExecutorGroup.java](../common/src/main/java/io/netty/util/concurrent/MultithreadEventExecutorGroup.java) | 83-115、137-138 |
| Q1 | [MultithreadEventLoopGroup.java](../transport/src/main/java/io/netty/channel/MultithreadEventLoopGroup.java) | 40-41 |
| Q1 | [DefaultEventExecutorChooserFactory.java](../common/src/main/java/io/netty/util/concurrent/DefaultEventExecutorChooserFactory.java) | 32-70 |
| Q1 | [ServerBootstrap.java](../transport/src/main/java/io/netty/bootstrap/ServerBootstrap.java) | 157、189-247 |
| Q1 | [SingleThreadEventLoop.java](../transport/src/main/java/io/netty/channel/SingleThreadEventLoop.java) | 112-128 |
| Q1 | [AbstractChannel.java](../transport/src/main/java/io/netty/channel/AbstractChannel.java) | 325-406、711-763 |
| Q1/Q2 | [NioEventLoop.java](../transport/src/main/java/io/netty/channel/nio/NioEventLoop.java) | 42-45（`@Deprecated`） |
| Q2 | [SingleThreadIoEventLoop.java](../transport/src/main/java/io/netty/channel/SingleThreadIoEventLoop.java) | 40-59、218-268、275-295 |
| Q2 | [NioIoHandler.java](../transport/src/main/java/io/netty/channel/nio/NioIoHandler.java) | 67-93、143-233、419-697、724 |
| Q2 | [DefaultSelectStrategy.java](../transport/src/main/java/io/netty/channel/DefaultSelectStrategy.java) | 29-31 |
| Q2 | [SingleThreadEventExecutor.java](../common/src/main/java/io/netty/util/concurrent/SingleThreadEventExecutor.java) | 442、935、1003、1227 |
| Q3 | [AbstractByteBuf.java](../buffer/src/main/java/io/netty/buffer/AbstractByteBuf.java) | 97-133、279-307、664-665、1207-1236 |
| Q3 | [AbstractReferenceCountedByteBuf.java](../buffer/src/main/java/io/netty/buffer/AbstractReferenceCountedByteBuf.java) | 41-101 |
| Q3 | [AbstractDerivedByteBuf.java](../buffer/src/main/java/io/netty/buffer/AbstractDerivedByteBuf.java) | 44-107 |
| Q3 | [AbstractByteBufAllocator.java](../buffer/src/main/java/io/netty/buffer/AbstractByteBufAllocator.java) | 40-50 |
| Q3/Q4 | [ByteBufUtil.java](../buffer/src/main/java/io/netty/buffer/ByteBufUtil.java) | 79-98（默认 `adaptive`） |
| Q4 | [PooledByteBufAllocator.java](../buffer/src/main/java/io/netty/buffer/PooledByteBufAllocator.java) | 44-45、71-126、519-563 |
| Q4 | [PoolArena.java](../buffer/src/main/java/io/netty/buffer/PoolArena.java) | 129-253 |
| Q4 | [PoolChunk.java](../buffer/src/main/java/io/netty/buffer/PoolChunk.java) | 370、473、500 |
| Q4 | [PoolThreadCache.java](../buffer/src/main/java/io/netty/buffer/PoolThreadCache.java) | 53-56、146-156、203-214 |
| Q4 | [SizeClasses.java](../buffer/src/main/java/io/netty/buffer/SizeClasses.java) | 83-86、128-152 |
| Q4 | [AdaptiveByteBufAllocator.java](../buffer/src/main/java/io/netty/buffer/AdaptiveByteBufAllocator.java) | 23-30、43-58 |
| Q4/Q9 | [AdaptivePoolingAllocator.java](../buffer/src/main/java/io/netty/buffer/AdaptivePoolingAllocator.java) | 59-165、1316、2171 |
| Q5 | [DefaultFileRegion.java](../transport/src/main/java/io/netty/channel/DefaultFileRegion.java) | 118-136 |
| Q5/Q8 | [NioSocketChannel.java](../transport/src/main/java/io/netty/channel/socket/nio/NioSocketChannel.java) | 360-362、379-444 |
| Q5/Q8 | [ChannelOutboundBuffer.java](../transport/src/main/java/io/netty/channel/ChannelOutboundBuffer.java) | 148、194-239、450-513、649-677 |
| Q5/Q7 | [LengthFieldBasedFrameDecoder.java](../codec-base/src/main/java/io/netty/handler/codec/LengthFieldBasedFrameDecoder.java) | 190-200、339-448、458-507 |
| Q6 | [DefaultChannelPipeline.java](../transport/src/main/java/io/netty/channel/DefaultChannelPipeline.java) | 91-100、122-236、581-584、957-965、1072-1078、1243-1496 |
| Q6 | [AbstractChannelHandlerContext.java](../transport/src/main/java/io/netty/channel/AbstractChannelHandlerContext.java) | 342-366、870、927-953 |
| Q7 | [ByteToMessageDecoder.java](../codec-base/src/main/java/io/netty/handler/codec/ByteToMessageDecoder.java) | 286-300、386、464-517 |
| Q8 | [AbstractNioByteChannel.java](../transport/src/main/java/io/netty/channel/nio/AbstractNioByteChannel.java) | 264-313、335-356 |
| Q8 | [DefaultChannelConfig.java](../transport/src/main/java/io/netty/channel/DefaultChannelConfig.java) | 65（writeSpinCount = 16） |
| Q8 | [WriteBufferWaterMark.java](../transport/src/main/java/io/netty/channel/WriteBufferWaterMark.java) | 38-42（默认 32K/64K） |
| Q9 | [FastThreadLocal.java](../common/src/main/java/io/netty/util/concurrent/FastThreadLocal.java) | 32-35、55-72、99-145 |
| Q9 | [InternalThreadLocalMap.java](../common/src/main/java/io/netty/util/internal/InternalThreadLocalMap.java) | 46、64、104-124 |
| Q9 | [DefaultThreadFactory.java](../common/src/main/java/io/netty/util/concurrent/DefaultThreadFactory.java) | 120-121 |
| Q9 | [Recycler.java](../common/src/main/java/io/netty/util/Recycler.java) | 77-100、122-123、272、502-617 |
| Q10 | [DefaultPromise.java](../common/src/main/java/io/netty/util/concurrent/DefaultPromise.java) | 47-53、67-70、191-219、474-520、552-655 |
