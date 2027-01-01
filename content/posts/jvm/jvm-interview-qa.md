---
title: "JVM 源码面试稿（JDK 26）"
date: 2026-12-31T22:09:01+08:00
lastmod: 2026-12-31T22:09:01+08:00
draft: false
categories: ["JVM"]
tags: ["JVM", "HotSpot", "面试", "源码"]
order: 1
ShowToc: false
---
> 文档编号：v3  
> 源码基线：本仓库 OpenJDK 26 源码（feature 26，class file 70）  
> 创建日期：2026-12-15  
> 最近更新：2026-12-17（v3 按 pdai JVM 知识体系补全第 9–17 章：覆盖矩阵、字节码/增强、内存结构、JMM/引用、GC/CMS、G1/ZGC、排错工具、Agent/JDWP）  
> 适用场景：Java 中高级、JVM 专项、GC / 性能优化岗位面试  
> 使用方式：Q1–Q8 是源码深挖主线；第 9–17 章按 pdai JVM 六大模块补齐知识面；附录 A–E 提供 100 问快答、源码索引、模拟面试、x86/AArch64 对比与变更记录。

## 目录

<!-- TOC -->

- [0. 使用说明](#0-使用说明)
  - [0.1 源码基线与适用范围](#01-源码基线与适用范围)
  - [0.2 四步答题模板](#02-四步答题模板)
  - [0.3 本稿纠偏的四个“老八股”](#03-本稿纠偏的四个老八股)
  - [0.4 JVM 面试知识地图](#04-jvm-面试知识地图)
- [Q1. new 一个对象发生了什么？TLAB 为什么快？](#q1-new-一个对象发生了什么tlab-为什么快)
  - [Q1.1 面试官提问](#q11-面试官提问)
  - [Q1.2 60 秒口述稿](#q12-60-秒口述稿)
  - [Q1.3 源码主线](#q13-源码主线)
  - [Q1.4 Mermaid 流程图](#q14-mermaid-流程图)
  - [Q1.5 深挖与追问](#q15-深挖与追问)
  - [Q1.6 本章易错点](#q16-本章易错点)
- [Q2. Class.forName 与 loadClass 有什么区别？类初始化如何线程安全？](#q2-classforname-与-loadclass-有什么区别类初始化如何线程安全)
  - [Q2.1 面试官提问](#q21-面试官提问)
  - [Q2.2 60 秒口述稿](#q22-60-秒口述稿)
  - [Q2.3 源码主线](#q23-源码主线)
  - [Q2.4 状态图：类初始化状态机](#q24-状态图类初始化状态机)
  - [Q2.5 深挖与追问](#q25-深挖与追问)
  - [Q2.6 本章易错点](#q26-本章易错点)
- [Q3. G1 并发标记为什么不丢对象？SATB、写屏障、Card Table、RSet 的关系](#q3-g1-并发标记为什么不丢对象satb写屏障card-tablerset-的关系)
  - [Q3.1 面试官提问](#q31-面试官提问)
  - [Q3.2 60 秒口述稿](#q32-60-秒口述稿)
  - [Q3.3 源码主线](#q33-源码主线)
  - [Q3.4 Mermaid 流程图](#q34-mermaid-流程图)
  - [Q3.5 深挖与追问](#q35-深挖与追问)
  - [Q3.6 本章易错点](#q36-本章易错点)
- [Q4. ZGC 为什么能低停顿？有色指针和读屏障如何自愈](#q4-zgc-为什么能低停顿有色指针和读屏障如何自愈)
  - [Q4.1 面试官提问](#q41-面试官提问)
  - [Q4.2 60 秒口述稿](#q42-60-秒口述稿)
  - [Q4.3 源码主线](#q43-源码主线)
  - [Q4.4 Mermaid 图：并发转移与读屏障自愈](#q44-mermaid-图并发转移与读屏障自愈)
  - [Q4.5 深挖与追问](#q45-深挖与追问)
  - [Q4.6 本章易错点](#q46-本章易错点)
- [Q5. JIT 如何让 Java 越跑越快？对象真的在栈上分配吗](#q5-jit-如何让-java-越跑越快对象真的在栈上分配吗)
  - [Q5.1 面试官提问](#q51-面试官提问)
  - [Q5.2 60 秒口述稿](#q52-60-秒口述稿)
  - [Q5.3 源码主线](#q53-源码主线)
  - [Q5.4 Mermaid 流程图：从解释器到 C2 再到反优化](#q54-mermaid-流程图从解释器到-c2-再到反优化)
  - [Q5.5 深挖与追问](#q55-深挖与追问)
  - [Q5.6 本章易错点](#q56-本章易错点)
- [Q6. synchronized 锁升级是怎么回事？JDK 26 源码还认这个说法吗](#q6-synchronized-锁升级是怎么回事jdk-26-源码还认这个说法吗)
  - [Q6.1 面试官提问](#q61-面试官提问)
  - [Q6.2 60 秒口述稿](#q62-60-秒口述稿)
  - [Q6.3 源码主线](#q63-源码主线)
  - [Q6.4 Mermaid 图：锁状态与快路径](#q64-mermaid-图锁状态与快路径)
  - [Q6.5 深挖与追问](#q65-深挖与追问)
  - [Q6.6 本章易错点](#q66-本章易错点)
- [Q7. volatile 如何保证可见性与有序性？DCL 和 final 的安全发布](#q7-volatile-如何保证可见性与有序性dcl-和-final-的安全发布)
  - [Q7.1 面试官提问](#q71-面试官提问)
  - [Q7.2 60 秒口述稿](#q72-60-秒口述稿)
  - [Q7.3 源码主线](#q73-源码主线)
  - [Q7.4 Mermaid 时序图：DCL 的安全发布](#q74-mermaid-时序图dcl-的安全发布)
  - [Q7.5 深挖与追问](#q75-深挖与追问)
  - [Q7.6 本章易错点](#q76-本章易错点)
- [Q8. Safepoint 是什么？GC 停顿短为什么业务仍可能卡顿](#q8-safepoint-是什么gc-停顿短为什么业务仍可能卡顿)
  - [Q8.1 面试官提问](#q81-面试官提问)
  - [Q8.2 60 秒口述稿](#q82-60-秒口述稿)
  - [Q8.3 源码主线](#q83-源码主线)
  - [Q8.4 Mermaid 时序图：一次 safepoint 的完整过程](#q84-mermaid-时序图一次-safepoint-的完整过程)
  - [Q8.5 深挖与追问](#q85-深挖与追问)
  - [Q8.6 本章易错点](#q86-本章易错点)
- [第 9 章 pdai JVM 知识体系覆盖矩阵与旧文纠偏](#第-9-章-pdai-jvm-知识体系覆盖矩阵与旧文纠偏)
  - [9.1 pdai 六大模块 × 本稿章节映射](#91-pdai-六大模块--本稿章节映射)
  - [9.2 pdai 页面里的显式设问与源码落点](#92-pdai-页面里的显式设问与源码落点)
  - [9.3 pdai 旧文中必须按 JDK 26 更正的 10 个点](#93-pdai-旧文中必须按-jdk-26-更正的-10-个点)
- [第 10 章 类文件、字节码、类加载与字节码增强（pdai B）](#第-10-章-类文件字节码类加载与字节码增强pdai-b)
  - [10.1 Class 文件如何被 HotSpot 解析](#101-class-文件如何被-hotspot-解析)
  - [10.2 字节码指令、栈帧与执行引擎](#102-字节码指令栈帧与执行引擎)
  - [10.3 加载、验证、准备、解析、初始化的源码落点](#103-加载验证准备解析初始化的源码落点)
  - [10.4 字节码增强：运行时重载、Instrumentation、Agent 与重定义边界](#104-字节码增强运行时重载instrumentationagent-与重定义边界)
  - [10.5 Mermaid 图：动态 Attach + Instrumentation 重转换流程](#105-mermaid-图动态-attach--instrumentation-重转换流程)
  - [10.6 本章快问快答](#106-本章快问快答)
- [第 11 章 JVM 内存结构与对象模型补全（pdai C）](#第-11-章-jvm-内存结构与对象模型补全pdai-c)
  - [11.1 运行时数据区的源码映射](#111-运行时数据区的源码映射)
  - [11.2 堆、方法区与元空间的现代版图](#112-堆方法区与元空间的现代版图)
  - [11.3 对象布局、压缩 oops 与直接内存](#113-对象布局压缩-oops-与直接内存)
  - [11.4 本章快问快答](#114-本章快问快答)
- [第 12 章 JMM、引用类型与终结机制补全（pdai D）](#第-12-章-jmm引用类型与终结机制补全pdai-d)
  - [12.1 JMM：重排序、happens-before 与内存屏障](#121-jmm重排序happens-before-与内存屏障)
  - [12.2 四种引用与 ReferenceProcessor / Cleaner / Finalizer](#122-四种引用与-referenceprocessor--cleaner--finalizer)
  - [12.3 Mermaid 图：Reference 从 GC 发现到清理线程](#123-mermaid-图reference-从-gc-发现到清理线程)
  - [12.4 本章快问快答](#124-本章快问快答)
- [第 13 章 GC 基础、收集器版图与 CMS（pdai E）](#第-13-章-gc-基础收集器版图与-cmspdai-e)
  - [13.1 可达性分析、GC Roots 与引用处理](#131-可达性分析gc-roots-与引用处理)
  - [13.2 对象分配与晋升策略：哪些 pdai 结论仍成立](#132-对象分配与晋升策略哪些-pdai-结论仍成立)
  - [13.3 JDK 26 的收集器版图与算法](#133-jdk-26-的收集器版图与算法)
  - [13.4 Minor / Major / Mixed / Full 的现代含义](#134-minor--major--mixed--full-的现代含义)
  - [13.5 CMS 为什么被删，以及 pdai CMS 九类场景的现代解法](#135-cms-为什么被删以及-pdai-cms-九类场景的现代解法)
  - [13.6 本章快问快答](#136-本章快问快答)
- [第 14 章 G1 / ZGC 进阶与调优参数（pdai E）](#第-14-章-g1--zgc-进阶与调优参数pdai-e)
  - [14.1 G1 深入：Region、CSet、并发周期与退化](#141-g1-深入regioncset并发周期与退化)
  - [14.2 ZGC 深入：分代、触发与停顿来源](#142-zgc-深入分代触发与停顿来源)
  - [14.3 调优参数现代速查表](#143-调优参数现代速查表)
  - [14.4 本章快问快答](#144-本章快问快答)
- [第 15 章 线上排错：OOM、堆外内存、线程 Dump 与工具（pdai F）](#第-15-章-线上排错oom堆外内存线程-dump-与工具pdai-f)
  - [15.1 堆 OOM、Metaspace OOM 与 Heap Dump](#151-堆-oommetaspace-oom-与-heap-dump)
  - [15.2 堆外内存：DirectBuffer、NMT、glibc Arena 与 Native 泄漏](#152-堆外内存directbuffernmtglibc-arena-与-native-泄漏)
  - [15.3 线程 Dump、死锁与 CPU 高排查](#153-线程-dump死锁与-cpu-高排查)
  - [15.4 pdai Linux 命令与 JVM 指标映射](#154-pdai-linux-命令与-jvm-指标映射)
  - [15.5 工具单、可视化工具与 JDK 26 现状](#155-工具单可视化工具与-jdk-26-现状)
  - [15.6 Mermaid 图：线上问题排查决策树](#156-mermaid-图线上问题排查决策树)
  - [15.7 本章快问快答](#157-本章快问快答)
- [第 16 章 字节码增强、Agent、Attach 与 JDWP（pdai B/F）](#第-16-章-字节码增强agentattach-与-jdwppdai-bf)
  - [16.1 Java Agent 的两种入口与字节码转换链路](#161-java-agent-的两种入口与字节码转换链路)
  - [16.2 Attach API：如何“注入”正在运行的 JVM](#162-attach-api如何注入正在运行的-jvm)
  - [16.3 JDWP、IDEA 远程调试与 JDI](#163-jdwpidea-远程调试与-jdi)
  - [16.4 Arthas、Greys、BTrace 与 IDEA 调试能力的底层对应](#164-arthasgreysbtrace-与-idea-调试能力的底层对应)
  - [16.5 本章快问快答](#165-本章快问快答)
- [第 17 章 pdai 补全 60 问（总第 101–160 问）](#第-17-章-pdai-补全-60-问总第-101160-问)
  - [17.1 B · 字节码、增强与类加载（10 题）](#171-b--字节码增强与类加载10-题)
  - [17.2 C · 内存结构与对象模型（10 题）](#172-c--内存结构与对象模型10-题)
  - [17.3 D · JMM、volatile/lock/final 与引用（10 题）](#173-d--jmmvolatilelockfinal-与引用10-题)
  - [17.4 E · GC 基础、G1、ZGC、CMS（10 题）](#174-e--gc-基础g1zgccms10-题)
  - [17.5 F · 排错、OOM、线程 Dump 与工具（10 题）](#175-f--排错oom线程-dump-与工具10-题)
  - [17.6 F · Agent、Attach、JDWP 与 Arthas（10 题）](#176-f--agentattachjdwp-与-arthas10-题)
- [附录 A：综合追问快问快答 40 题](#附录-a综合追问快问快答-40-题)
  - [A.1 对象分配与内存布局（Q1）](#a1-对象分配与内存布局q1)
  - [A.2 类加载与初始化（Q2）](#a2-类加载与初始化q2)
  - [A.3 G1 与 GC 基础（Q3）](#a3-g1-与-gc-基础q3)
  - [A.4 ZGC（Q4）](#a4-zgcq4)
  - [A.5 JIT（Q5）](#a5-jitq5)
  - [A.6 synchronized（Q6）](#a6-synchronizedq6)
  - [A.7 JMM 与 volatile（Q7）](#a7-jmm-与-volatileq7)
  - [A.8 Safepoint（Q8）](#a8-safepointq8)
- [附录 B：源码索引](#附录-b源码索引)
  - [B.1 核心源码清单](#b1-核心源码清单)
  - [B.2 推荐阅读顺序](#b2-推荐阅读顺序)
- [附录 C：15 分钟模拟面试脚本](#附录-c15-分钟模拟面试脚本)
  - [C.1 时间分配](#c1-时间分配)
  - [C.2 提问脚本与评分点](#c2-提问脚本与评分点)
- [附录 D：x86_64 与 AArch64（ARM64）对比补充](#附录-dx86_64-与-aarch64arm64对比补充)
  - [D.1 先划清边界：CPU 架构与操作系统的不同维度](#d1-先划清边界cpu-架构与操作系统的不同维度)
  - [D.2 核心差异总表](#d2-核心差异总表)
  - [D.3 内存模型：TSO 与弱序的差别](#d3-内存模型tso-与弱序的差别)
  - [D.4 锁与 CAS：同一套 LockStack，两种机器指令](#d4-锁与-cas同一套-lockstack两种机器指令)
  - [D.5 GC 屏障：G1 标脏与 ZGC 有色指针编码](#d5-gc-屏障g1-标脏与-zgc-有色指针编码)
  - [D.6 JIT、SIMD 与代码修改 fence](#d6-jitsimd-与代码修改-fence)
  - [D.7 面试追问快问快答](#d7-面试追问快问快答)
  - [D.8 Mermaid 图：同一份 JMM，两套 CPU 端口](#d8-mermaid-图同一份-jmm两套-cpu-端口)
- [附录 E：版本与变更记录](#附录-e版本与变更记录)

<!-- /TOC -->

## 0. 使用说明

### 0.1 源码基线与适用范围

本稿所有结论均以当前源码树为准：

- feature 为 26，class file major version 为 70，见 [make/conf/version-numbers.conf:29-37](../make/conf/version-numbers.conf#L29-L37)。
- 正文 Q1–Q8 以 HotSpot x86_64 实现为主；x86_64 与 Linux 是 CPU 架构与操作系统两个维度。AArch64（ARM64）在内存序、CAS、GC 屏障、JIT 后端上的差异见文末附录 D；不同 CPU 架构的指令不同，但 JMM 语义一致。
- 第 9–17 章按 [pdai JVM 知识体系](https://pdai.tech/md/java/jvm/java-jvm-x-overview.html) 的 6 大模块、20 个子页面补齐：先看第 9 章覆盖矩阵与旧文纠偏，再按模块跳读。
- 源码位置均使用相对链接（从 `doc/` 出发），行号与当前仓库代码逐条校验。

> 注意：面试时先确认对方问的是哪一代 JDK。很多网上的“标准答案”停留在 JDK 8，例如偏向锁、G1 的某些细节、ZGC 非分代模式；本稿在相应章节专门标明差异。

### 0.2 四步答题模板

每一题都建议按下面的结构口述，避免一上来陷入细节：

| 步骤 | 时长 | 要说什么 | 示例（Q1） |
|---|---|---|---|
| 1. 结论 | 5 秒 | 一句话给结论 | “命中 TLAB 时分配就是线程私有指针加法，失败才进慢路径。” |
| 2. 主线 | 30 秒 | 按调用链或状态机讲清楚 | `new` → clinit 检查 → `tlab_allocate` → 慢路径 |
| 3. 源码证据 | 20 秒 | 说出类名、方法名、关键分支 | `ThreadLocalAllocBuffer::allocate`、`MemAllocator::mem_allocate` |
| 4. 边界与代价 | 20 秒 | 主动补边界条件和权衡 | 大对象、TLAB 浪费阈值、GC 触发、逃逸分析消除分配 |

### 0.3 本稿纠偏的四个“老八股”

1. **没有偏向锁**：JDK 15 起 JEP 374 移除偏向锁。当前 x86_64 无竞争快路径是 `markWord` 锁位 `01 -> 00` 加线程本地 `LockStack`，不是 BasicLock 地址写入对象头。
2. **不是“栈上分配”**：HotSpot C2 的常规做法是逃逸分析后的标量替换，把字段拆成标量并删除 `AllocateNode`，而不是把完整对象搬到栈帧。
3. **G1 的两套屏障目标不同**：写前屏障维护 SATB 快照，写后屏障维护跨 region 的 card/RSet，不是同一件事的两种实现。
4. **ZGC 的读屏障是主路径**：对象并发搬迁后，旧引用靠读屏障解析 forwarding 并自愈；代价是读屏障 CPU 开销且不支持压缩 oops。

### 0.4 JVM 面试知识地图

```mermaid
flowchart LR
    CL["类加载与初始化"] --> AL["对象分配 / TLAB"]
    AL --> JIT["JIT 分层编译"]
    JIT --> INLINE["内联 + profile"]
    INLINE --> EA["逃逸分析"]
    EA -- "标量替换" --> JIT
    EA -- "未能消除的分配" --> HEAP["堆与 GC"]
    HEAP --> G1["G1：SATB + Card / RSet"]
    HEAP --> ZGC["ZGC：有色指针 + 读屏障"]
    AL --> HDR["对象头 markWord"]
    HDR --> LOCK["synchronized 锁状态"]
    LOCK --> JMM["JMM：happens-before"]
    JMM --> VOL["volatile / final / DCL"]
    G1 --> SP["Safepoint"]
    ZGC --> SP
    JIT --> SP
    LOCK --> SP
```

---

## Q1. new 一个对象发生了什么？TLAB 为什么快？

### Q1.1 面试官提问

“`new Object()` 在 JVM 里经历了哪些步骤？为什么说 TLAB 分配没有锁？什么时候会走慢路径？”

考察点：

- 是否理解字节码执行快速路径与运行时慢路径的分工；
- 是否知道 TLAB 是线程私有的分配缓冲区；
- 是否能把慢路径、refill、浪费阈值和 GC 串起来。

### Q1.2 60 秒口述稿

> `new` 字节码的快速路径不是直接去堆上申请内存。解释器模板先确认常量池中的类已经解析并且完成初始化，然后从 `InstanceKlass::layout_helper` 拿到对象大小，最后由 `tlab_allocate` 在当前线程的 TLAB 里移动 `top` 指针完成分配，再清零字段和初始化对象头。因为 TLAB 是线程私有的，快路径不需要 CAS，也没有锁。
>
> 如果类还没初始化、对象大小非法或者 TLAB 装不下，就进入慢路径：`InterpreterRuntime::_new` 先 `initialize`，再 `allocate_instance`，最终走到 `MemAllocator::mem_allocate`。慢路径会先尝试 TLAB 慢分配；如果 TLAB 剩余空间大于浪费阈值，就保留 TLAB，把当前对象直接分配到共享堆；否则退休旧 TLAB、申请新 TLAB；再不行就直接共享堆分配，可能触发 GC。

### Q1.3 源码主线

#### 1）快速路径：类检查 + TLAB bump-pointer

```cpp
// src/hotspot/cpu/x86/templateTable_x86.cpp:3551-3572（节选）
__ clinit_barrier(rcx, nullptr /*L_fast_path*/, &slow_case); // 类必须已初始化

__ movl(rdx, Address(rcx, Klass::layout_helper_offset()));
__ testl(rdx, Klass::_lh_instance_slow_path_bit);
__ jcc(Assembler::notZero, slow_case);                       // 异常大小走慢路径

__ tlab_allocate(rax, rdx, 0, rcx, rbx, slow_case);          // 尝试 TLAB 分配
```

完整方法入口为 [src/hotspot/cpu/x86/templateTable_x86.cpp:3530-3652](../src/hotspot/cpu/x86/templateTable_x86.cpp#L3530-L3652)。TLAB 分配的核心只有“空间够就加 `top`”：

```cpp
// src/hotspot/share/gc/shared/threadLocalAllocBuffer.inline.hpp:38-51（节选）
HeapWord* obj = top();
if (pointer_delta(end(), obj) >= size) {
  set_top(obj + size);   // 仅移动线程私有 top
  return obj;
}
return nullptr;
```

对应源码：[src/hotspot/share/gc/shared/threadLocalAllocBuffer.inline.hpp:38-52](../src/hotspot/share/gc/shared/threadLocalAllocBuffer.inline.hpp#L38-L52)。

#### 2）慢路径调用链

```text
new 字节码 slow_case
  -> InterpreterRuntime::_new
     -> klass->initialize(CHECK)          // 确保类初始化
     -> klass->allocate_instance(CHECK)
        -> Universe::heap()->obj_allocate(...)
           -> MemAllocator::mem_allocate
              1. mem_allocate_inside_tlab_fast
              2. mem_allocate_inside_tlab_slow
              3. mem_allocate_outside_tlab
```

| 步骤 | 源码位置 | 关键动作 |
|---|---|---|
| 解释器运行时入口 | [interpreterRuntime.cpp:214-226](../src/hotspot/share/interpreter/interpreterRuntime.cpp#L214-L226) | 取 Klass、校验可实例化、`initialize`、`allocate_instance` |
| Klass 分配入口 | [instanceKlass.cpp:1574-1578](../src/hotspot/share/oops/instanceKlass.cpp#L1574-L1578) | 读取 `size_helper`，委托给堆的 `obj_allocate` |
| 分配器主流程 | [memAllocator.cpp:326-347](../src/hotspot/share/gc/shared/memAllocator.cpp#L326-L347) | TLAB 快速、TLAB 慢速、TLAB 外三级路径 |
| TLAB 慢分配 | [memAllocator.cpp:252-324](../src/hotspot/share/gc/shared/memAllocator.cpp#L252-L324) | 浪费阈值判断、退休旧 TLAB、计算新 TLAB 大小、申请新 TLAB |
| C2 分配建模 | [graphKit.cpp:3700-3770](../src/hotspot/share/opto/graphKit.cpp#L3700-L3770) | `GraphKit::new_instance` 创建 `AllocateNode`，后续可供逃逸分析消除 |

#### 3）TLAB 慢路径的两个关键分支

```cpp
// src/hotspot/share/gc/shared/memAllocator.cpp:273-286（节选）
// Retain tlab and allocate object in shared space if
// the amount free in the tlab is too large to discard.
if (tlab.free() > tlab.refill_waste_limit()) {
  tlab.record_slow_allocation(_word_size);
  return nullptr;                       // 不退休 TLAB，当前对象去共享堆分配
}

// Discard tlab and allocate a new one.
tlab.record_refill_waste();
_thread->retire_tlab();
```

对应源码：[src/hotspot/share/gc/shared/memAllocator.cpp:252-324](../src/hotspot/share/gc/shared/memAllocator.cpp#L252-L324)。

- `free > refill_waste_limit`：剩余空间还比较多，为一个对象丢掉整个 TLAB 太浪费，因此保留 TLAB，把当前对象直接分配到共享堆；
- 否则：退休当前 TLAB，计算并申请新 TLAB；如果申请失败（例如堆紧张），退回共享堆分配，可能触发 GC。

#### 4）TLAB 默认开启且自适应

- `UseTLAB = true`、`ResizeTLAB = true`、`ZeroTLAB = false`（默认不在申请 TLAB 时整块清零，而是在对象分配时清零字段），见 [src/hotspot/share/gc/shared/tlab_globals.hpp:39-46](../src/hotspot/share/gc/shared/tlab_globals.hpp#L39-L46)。
- `resize()` 根据线程分配速率、堆容量和 `_target_refills` 调整目标大小，见 [src/hotspot/share/gc/shared/threadLocalAllocBuffer.cpp:147-165](../src/hotspot/share/gc/shared/threadLocalAllocBuffer.cpp#L147-L165)。
- 初始化 `_target_refills` 时假设 GC 时 TLAB 平均半满，见 [src/hotspot/share/gc/shared/threadLocalAllocBuffer.cpp:219-227](../src/hotspot/share/gc/shared/threadLocalAllocBuffer.cpp#L219-L227)。

### Q1.4 Mermaid 流程图

```mermaid
flowchart TD
    A["new 字节码"] --> B{"常量池类已解析？"}
    B -- "否" --> S["慢路径：InterpreterRuntime::_new"]
    B -- "是" --> C{"clinit_barrier 通过？"}
    C -- "否" --> S
    C -- "是" --> D["读取 layout_helper 对象大小"]
    D --> E{"大小合法？"}
    E -- "否" --> S
    E -- "是" --> F["tlab_allocate：top += size"]
    F -- "成功" --> G["实例字段清零 + 初始化对象头"]
    G --> H["返回 oop"]
    F -- "TLAB 空间不足" --> S
    S --> S1["klass 执行 initialize"]
    S1 --> S2["klass 执行 allocate_instance"]
    S2 --> S3["MemAllocator::mem_allocate"]
    S3 --> T1["TLAB 快速分配"]
    T1 -- "失败" --> T2{"TLAB 剩余空间大于 refill_waste_limit？"}
    T2 -- "是：保留 TLAB" --> T4["mem_allocate_outside_tlab：共享堆分配"]
    T2 -- "否" --> T3["retire 旧 TLAB，申请新 TLAB"]
    T3 -- "成功" --> G
    T3 -- "失败或对象过大" --> T4
    T4 -- "成功" --> G
    T4 -- "失败" --> GC["触发 GC 后重试，最终 OOM"]
```

### Q1.5 深挖与追问

**1. 对象头里有什么？**

普通的 64 位对象头包含 mark word 和类型指针；字段按 JVM 布局规则排布并做对齐填充。mark word 里同时承载 GC 年龄、identity hash、锁状态等信息，布局见 [src/hotspot/share/oops/markWord.hpp:43-64](../src/hotspot/share/oops/markWord.hpp#L43-L64)。开启 Compact Object Headers 时，类型指针编码进 mark word 区域，普通对象头可压缩到一个 64 位字，见 [src/hotspot/share/oops/markWord.hpp:47-49](../src/hotspot/share/oops/markWord.hpp#L47-L49)。

**2. TLAB 剩余空间不够，为什么有时不换新 TLAB？**

因为 refill 会把剩余空间全部浪费掉。JVM 用 `refill_waste_limit` 控制浪费上限：剩余空间太大时，宁可让当前对象走共享堆分配，也不退休 TLAB。对象过大或 TLAB 申请失败时，最终都会落到 `mem_allocate_outside_tlab`。

**3. TLAB 里的浪费空间最后怎么办？**

退休 TLAB 时会调用 `insert_filler()` 在尾部插入 filler 对象，使堆遍历仍可解析，见 [src/hotspot/share/gc/shared/threadLocalAllocBuffer.cpp:117-141](../src/hotspot/share/gc/shared/threadLocalAllocBuffer.cpp#L117-L141)。

**4. `new` 和 JIT 优化是什么关系？**

C2 把 `new` 建成 `AllocateNode` 后，逃逸分析可能把不逃逸且可标量替换的对象完全删除，因此“源码里有 `new`”不等于“运行时一定有内存分配”。详见 Q5。

**5. 为什么 TLAB 能提升性能？**

- 快路径只做地址计算，无原子操作、无全局锁；
- 同一线程连续分配的对象在内存上相邻，利于 CPU cache；
- 把“从共享堆取内存”的慢操作批量化为一次 refill，一次 refill 服务多个对象。

### Q1.6 本章易错点

- 错误：“`new` 直接调用 `malloc` 或者直接在 Eden 用 CAS 分配。”——命中 TLAB 时是线程私有指针加法。
- 错误：“TLAB 满了就退休。”——剩余空间大于浪费阈值时会保留 TLAB，当前对象走共享堆分配。
- 错误：“JIT 会把逃逸对象放到栈上。”——C2 主要是标量替换；逃逸对象仍在堆上分配。
- 错误：“TLAB 是对象实际存在的内存区域。”——TLAB 只是分配缓冲区，对象生命周期和 GC 仍由堆管理。

---

## Q2. Class.forName 与 loadClass 有什么区别？类初始化如何线程安全？

### Q2.1 面试官提问

“`Class.forName` 和 `ClassLoader.loadClass` 有什么区别？双亲委派是 JVM 规范强制的吗？多个线程同时使用一个类，`<clinit>` 为什么只执行一次？失败了会重试吗？”

考察点：

- 能否区分“加载、链接、初始化”；
- 是否知道双亲委派只是 `ClassLoader` 默认实现；
- 是否理解初始化锁、可重入初始化、错误状态缓存与初始化死锁。

### Q2.2 60 秒口述稿

> `ClassLoader.loadClass(name)` 默认调用 `loadClass(name, false)`，顺序是已加载缓存、父加载器、`findClass`，它只负责加载，不会执行类初始化；`Class.forName(String)` 默认用调用者的类加载器，并传 `initialize=true`，所以会触发初始化。
>
> 双亲委派不是 JVM 规范强制，而是 `ClassLoader.loadClass` 的默认实现；真正由 JVM 保证的是“类名加定义类加载器唯一确定一个类”。
>
> 类初始化在 `InstanceKlass::initialize_impl` 里做：先链接，再获取该 Class 的初始化锁。如果别的线程正在初始化，就 `wait_uninterruptibly`；如果当前线程就是初始化线程，说明是递归初始化，直接返回。初始化成功转 `fully_initialized` 并唤醒等待线程；失败则记录异常、转 `initialization_error`，当前线程抛 `ExceptionInInitializerError` 或原 Error，后续线程会抛 `NoClassDefFoundError`，不会重跑 `<clinit>`。

### Q2.3 源码主线

#### 1）`loadClass`：默认双亲委派，加载不等于初始化

```java
// src/java.base/share/classes/java/lang/ClassLoader.java:546-581（节选）
protected Class<?> loadClass(String name, boolean resolve)
    throws ClassNotFoundException
{
    synchronized (getClassLoadingLock(name)) {
        Class<?> c = findLoadedClass(name);
        if (c == null) {
            if (parent != null) {
                c = parent.loadClass(name, false);
            } else {
                c = findBootstrapClassOrNull(name);
            }
            if (c == null) {
                c = findClass(name);
            }
        }
        if (resolve) {
            resolveClass(c);
        }
        return c;
    }
}
```

对应源码：[src/java.base/share/classes/java/lang/ClassLoader.java:501-582](../src/java.base/share/classes/java/lang/ClassLoader.java#L501-L582)。

| 方法 | 默认加载器 | 是否初始化 | 说明 |
|---|---|---|---|
| `ClassLoader.loadClass(name)` | 当前 ClassLoader | 否 | 等价于 `loadClass(name, false)` |
| `Class.forName(String)` | 调用者的 ClassLoader | 是 | 内部调用 `forName0(className, true, loader)` |
| `Class.forName(name, false, loader)` | 指定 loader，`null` 为 bootstrap | 否 | 只定位并加载类，不执行 `<clinit>` |

`getClassLoadingLock` 在并行能力加载器下按类名分配锁，避免所有类加载串行化：

```java
// src/java.base/share/classes/java/lang/ClassLoader.java:653-663（节选）
protected Object getClassLoadingLock(String className) {
    Object lock = this;
    if (parallelLockMap != null) {
        Object newLock = new Object();
        lock = parallelLockMap.putIfAbsent(className, newLock);
        if (lock == null) {
            lock = newLock;
        }
    }
    return lock;
}
```

对应源码：[src/java.base/share/classes/java/lang/ClassLoader.java:653-663](../src/java.base/share/classes/java/lang/ClassLoader.java#L653-L663)。

`Class.forName` 默认触发初始化：

```java
// src/java.base/share/classes/java/lang/Class.java:468-473（节选）
ClassLoader loader = (caller == null) ? ClassLoader.getSystemClassLoader()
                                      : ClassLoader.getClassLoader(caller);
return forName0(className, true, loader);   // initialize = true
```

对应源码：[src/java.base/share/classes/java/lang/Class.java:459-474](../src/java.base/share/classes/java/lang/Class.java#L459-L474)、[src/java.base/share/classes/java/lang/Class.java:550-560](../src/java.base/share/classes/java/lang/Class.java#L550-L560)。

#### 2）类初始化状态机

`InstanceKlass` 定义了六个初始化状态：

```cpp
// src/hotspot/share/oops/instanceKlass.hpp:151-158
enum ClassState : u1 {
    allocated,                 // allocated (but not yet linked)
    loaded,                    // loaded and inserted in class hierarchy (but not linked yet)
    linked,                    // successfully linked/verified (but not initialized yet)
    being_initialized,         // currently running class initializer
    fully_initialized,         // initialized (successful final state)
    initialization_error       // error happened during initialization
};
```

对应源码：[src/hotspot/share/oops/instanceKlass.hpp:149-158](../src/hotspot/share/oops/instanceKlass.hpp#L149-L158)。

#### 3）初始化锁与等待逻辑

```cpp
// src/hotspot/share/oops/instanceKlass.cpp:1202-1212（节选）
while (is_being_initialized() && !is_reentrant_initialization(jt)) {
    ...
    jt->set_class_to_be_initialized(this);
    ol.wait_uninterruptibly(jt);
    jt->set_class_to_be_initialized(nullptr);
}
```

对应完整实现：[src/hotspot/share/oops/instanceKlass.cpp:1177-1357](../src/hotspot/share/oops/instanceKlass.cpp#L1177-L1357)。

| 阶段 | 行为 | 源码位置 |
|---|---|---|
| 链接 | `link_class(CHECK)`，初始化前确保已完成验证/准备 | [instanceKlass.cpp:1180-1182](../src/hotspot/share/oops/instanceKlass.cpp#L1180-L1182) |
| 等待 | 其他线程正在初始化且当前不是初始化线程，`wait_uninterruptibly` | [instanceKlass.cpp:1202-1212](../src/hotspot/share/oops/instanceKlass.cpp#L1202-L1212) |
| 递归 | 当前线程就是初始化线程，直接返回 | [instanceKlass.cpp:1215-1223](../src/hotspot/share/oops/instanceKlass.cpp#L1215-L1223) |
| 已完成 | `is_initialized()` 为真，直接返回 | [instanceKlass.cpp:1226-1234](../src/hotspot/share/oops/instanceKlass.cpp#L1226-L1234) |
| 错误状态 | 抛带 cause 的 `NoClassDefFoundError` | [instanceKlass.cpp:1237-1255](../src/hotspot/share/oops/instanceKlass.cpp#L1237-L1255) |
| 开始初始化 | 置 `being_initialized`、记录 `init_thread` | [instanceKlass.cpp:1258-1260](../src/hotspot/share/oops/instanceKlass.cpp#L1258-L1260) |
| 父类/父接口 | 类先初始化父类，以及声明了非静态具体方法的父接口 | [instanceKlass.cpp:1270-1299](../src/hotspot/share/oops/instanceKlass.cpp#L1270-L1299) |
| 执行 `<clinit>` | 调用 `call_class_initializer` | [instanceKlass.cpp:1303-1322](../src/hotspot/share/oops/instanceKlass.cpp#L1303-L1322) |
| 成功 | 置 `fully_initialized` 并 notify | [instanceKlass.cpp:1324-1329](../src/hotspot/share/oops/instanceKlass.cpp#L1324-L1329) |
| 失败 | 记录异常、置 `initialization_error` 并 notify | [instanceKlass.cpp:1330-1355](../src/hotspot/share/oops/instanceKlass.cpp#L1330-L1355) |

### Q2.4 状态图：类初始化状态机

```mermaid
stateDiagram-v2
    [*] --> allocated
    allocated --> loaded: 装入类层次
    loaded --> linked: link_class 验证与准备
    linked --> being_initialized: 获取 init_lock 并记录 init_thread
    being_initialized --> being_initialized: 其他线程 wait_uninterruptibly
    being_initialized --> fully_initialized: clinit 成功 / notify_all
    being_initialized --> initialization_error: clinit 抛异常 / notify_all
    fully_initialized --> [*]
    initialization_error --> [*]: 后续主动使用抛 NoClassDefFoundError
```

### Q2.5 深挖与追问

**1. “一个类只会被加载一次”对吗？**

不准确。准确说法是：**同一个定义类加载器 + 同一个二进制类名只定义一个 `Class`**。不同 ClassLoader 可以各自加载同名字节码，形成两个不同的类，静态字段互不共享，互相赋值还会抛 `ClassCastException`。

**2. 初始化失败会重试吗？**

不会。失败后类进入 `initialization_error`，后续主动使用直接抛 `NoClassDefFoundError: Could not initialize class ...`，原始异常作为 cause，见 [src/hotspot/share/oops/instanceKlass.cpp:1237-1255](../src/hotspot/share/oops/instanceKlass.cpp#L1237-L1255)。

**3. `<clinit>` 会死锁吗？**

会。初始化锁是按 Class 对象区分的。线程 A 初始化 X 时触发 Y，线程 B 初始化 Y 时触发 X，就可能互相等待。JVM 只保证同一个类的初始化不被重复执行，不消除不同类之间的循环等待。

**4. 什么操作会触发初始化？**

主动使用包括 `new`、读取或写入静态字段、调用静态方法、反射调用、初始化子类等；访问编译期常量通常不触发。规范依据是 JLS 12.4.1。面试时最好补一句“`Class.forName(name, false, loader)` 可以只加载不初始化”。

**5. 双亲委派怎么破？**

重写 `loadClass`、重写 `findClass`、线程上下文类加载器（SPI）、OSGi 网状委派、模块层/自定义类加载器。要说明“破坏的是默认委派实现，不是违反 JVM 规范”。

### Q2.6 本章易错点

- 错误：“双亲委派是 JVM 规范强制的。”——JVM 规范规定类身份和定义加载器，默认委派是 `ClassLoader` 实现。
- 错误：“`Class.forName` 和 `loadClass` 一样。”——前者默认 `initialize=true`，后者不初始化。
- 错误：“类加载器不同，全限定名相同就是同一个类。”——运行时身份由“类名 + 定义加载器”决定。
- 错误：“初始化失败后下次还能重试。”——失败结果会被缓存，后续抛 `NoClassDefFoundError`。

---

## Q3. G1 并发标记为什么不丢对象？SATB、写屏障、Card Table、RSet 的关系

### Q3.1 面试官提问

“G1 的并发标记期间业务线程还在改引用，为什么不会漏标？SATB 是什么？为什么 G1 既有写前屏障，又有写后屏障？RSet 又是干什么的？”

考察点：

- 是否理解并发标记的三色抽象与 SATB；
- 是否能区分“保标记快照”和“找跨 region 引用”两个问题；
- 是否知道 G1 的 region 化回收为何需要 card/RSet。

### Q3.2 60 秒口述稿

> G1 把堆划成 region，回收时选一部分 region 组成 Collection Set，所以它同时要解决两个问题：并发标记别漏标，以及回收某些 region 时不用扫描全堆。
>
> 第一个问题用 SATB 写前屏障：引用被覆盖之前，如果并发标记正在进行，就把旧值放进线程本地 SATB buffer。标记开始后新分配的对象在 TAMS 之上，直接视为存活，队列处理时会用 TAMS 把这类条目过滤掉。
>
> 第二个问题用写后屏障：引用写入之后，如果字段地址和新值跨 region 且新值非空，就把对应 card 标脏。并发 refinement 扫描脏 card，更新 RSet；回收 CSet 时合并相关 card 来扫描，避免全堆扫描。
>
> 所以写前屏障保“并发标记快照”，写后屏障保“分区回收找得到跨区入边”，两者服务不同目标。

### Q3.3 源码主线

#### 1）G1 region 大小

region 最小 1 MB，自动推导时上限 32 MB，硬上限 512 MB，目标 region 数约 2048：

```cpp
// src/hotspot/share/gc/g1/g1HeapRegionBounds.hpp:36-49（节选）
static const size_t MIN_REGION_SIZE = 1024 * 1024;
static const size_t MAX_ERGONOMICS_SIZE = 32 * 1024 * 1024;
static const size_t MAX_REGION_SIZE = 512 * 1024 * 1024;
static const size_t TARGET_REGION_NUMBER = 2048;
```

对应源码：[src/hotspot/share/gc/g1/g1HeapRegionBounds.hpp:31-56](../src/hotspot/share/gc/g1/g1HeapRegionBounds.hpp#L31-L56)。自动计算逻辑见 [src/hotspot/share/gc/g1/g1HeapRegion.cpp:69-83](../src/hotspot/share/gc/g1/g1HeapRegion.cpp#L69-L83)：`max_heap_size / 2048`，取 2 的幂，再 clamp 到上下限。

#### 2）SATB 队列在并发标记开始时激活

```cpp
// src/hotspot/share/gc/g1/g1ConcurrentMark.cpp:910-914（节选）
SATBMarkQueueSet& satb_mq_set = G1BarrierSet::satb_mark_queue_set();
satb_mq_set.set_active_all_threads(true, /* new active value */
                                   false /* expected_active */);
```

对应源码：[src/hotspot/share/gc/g1/g1ConcurrentMark.cpp:905-922](../src/hotspot/share/gc/g1/g1ConcurrentMark.cpp#L905-L922)。

#### 3）写前屏障：store 之前把旧值放入线程本地 SATB buffer

store 路径的顺序是 `pre barrier -> store -> post barrier`，见 [src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp:384-429](../src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp#L384-L429)。

```asm
; src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp:166-173（节选）
movptr temp, [thread + queue_index]     ; 剩余空间
testptr temp, temp
jz runtime                              ; buffer 满，走 runtime
subptr temp, wordSize
movptr [thread + queue_index], temp
addptr temp, [thread + queue_buffer]
movptr [temp], value                    ; 记录旧引用
```

对应源码：[src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp:160-208](../src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp#L160-L208)。队列满时调用 `G1BarrierSetRuntime::write_ref_field_pre_entry` 入队，见 [src/hotspot/share/gc/g1/g1BarrierSetRuntime.cpp:46-54](../src/hotspot/share/gc/g1/g1BarrierSetRuntime.cpp#L46-L54)。数组批量写入会逐个旧元素入队，见 [src/hotspot/share/gc/g1/g1BarrierSet.cpp:87-100](../src/hotspot/share/gc/g1/g1BarrierSet.cpp#L87-L100)。

#### 4）TAMS 过滤：标记开始后分配的对象隐式存活

```cpp
// src/hotspot/share/gc/g1/g1SATBMarkQueueSet.cpp:87-95（节选）
G1ConcurrentMark* cm = g1h->concurrent_mark();
if (cm->obj_allocated_since_mark_start(cast_to_oop(entry))) {
    return false;       // 标记开始后分配，隐式存活，不需要再标记
}
return true;
```

对应源码与完整解释：[src/hotspot/share/gc/g1/g1SATBMarkQueueSet.cpp:48-96](../src/hotspot/share/gc/g1/g1SATBMarkQueueSet.cpp#L48-L96)。注释还说明了年轻代对象、已被移到其他地方（GC 时）的 stale 引用都可用 TAMS 判定过滤。

#### 5）写后屏障：跨 region 且非空才标脏 card

```cpp
// src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp:282-305（节选）
__ movptr(tmp1, store_addr);
__ xorptr(tmp1, new_val);
__ shrptr(tmp1, G1HeapRegion::LogOfHRGrainBytes);
__ jcc(Assembler::equal, done);        // 地址与新值在同一 region，直接结束

if (new_val_may_be_null) {
  __ cmpptr(new_val, NULL_WORD);
  __ jcc(Assembler::equal, done);
}

__ movptr(tmp1, store_addr);
__ shrptr(tmp1, CardTable::card_shift());
__ addptr(tmp1, card_table_base);
if (UseCondCardMark) {                 // 已经是 dirty 就不再写，减少 cache line 争用
  __ cmpb(Address(tmp1, 0), G1CardTable::clean_card_val());
  __ jcc(Assembler::notEqual, done);
}
__ movb(Address(tmp1, 0), G1CardTable::dirty_card_val());
```

对应源码：[src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp:271-306](../src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp#L271-L306)。card 大小默认 512 字节（`GCCardSizeInBytes`），见 [src/hotspot/share/gc/shared/gc_globals.hpp:543-546](../src/hotspot/share/gc/shared/gc_globals.hpp#L543-L546)。

#### 6）并发 refinement 与 RSet

```cpp
// src/hotspot/share/gc/g1/g1RemSet.cpp:1287-1315（节选）
// Only call concurrently
...
HeapWord* start = ct->addr_for(card_ptr);
G1HeapRegion* r = g1h->heap_region_containing(start);
HeapWord* scan_limit = r->top();
HeapWord* end = start + G1CardTable::card_size_in_words();
MemRegion dirty_region(start, MIN2(scan_limit, end));
G1ConcurrentRefineOopClosure conc_refine_cl(g1h, worker_id);
r->oops_on_memregion_seq_iterate_careful<false>(dirty_region, &conc_refine_cl);
```

对应源码：[src/hotspot/share/gc/g1/g1RemSet.cpp:1287-1326](../src/hotspot/share/gc/g1/g1RemSet.cpp#L1287-L1326)。GC 时会先把 refinement table 和 RSet 中的 card 合并到 card table 再统一扫描，见 [src/hotspot/share/gc/g1/g1RemSet.cpp:62-77](../src/hotspot/share/gc/g1/g1RemSet.cpp#L62-L77)。

### Q3.4 Mermaid 流程图

```mermaid
flowchart TD
    A["业务线程写入 obj.field = newValue"] --> B["oop_store_at 进入 pre barrier"]
    B --> C{"SATB queue active？"}
    C -- "否" --> STORE["执行真正的 store"]
    C -- "是" --> D{"旧值非空？"}
    D -- "否" --> STORE
    D -- "是" --> E["旧值写入线程本地 SATB buffer"]
    E --> STORE

    STORE --> F["post barrier：比较 store_addr 与 newValue"]
    F --> G{"跨 region 且新值非空？"}
    G -- "否" --> DONE["完成 store，不记录 card"]
    G -- "是" --> H["card table 对应 card 标 dirty"]
    H --> I["并发 refinement 扫描脏 card"]
    I --> J["更新 RSet：记录指向目标 region 的 card"]
    J --> K["Young / Mixed GC：合并 CSet 相关 RSet 到 card table"]
    K --> L["只扫描相关 card，不扫全堆"]

    E --> M["并发标记消费 SATB buffer"]
    M --> N{"TAMS 过滤：标记开始后分配或已标记？"}
    N -- "是" --> O["丢弃该条目"]
    N -- "否" --> P["标记旧值对象并继续扫描"]
```

### Q3.5 深挖与追问

**1. SATB 会不会多留垃圾？**

会，这是保守快照策略。标记开始后死亡的对象可能仍被 SATB 记录并标活，多活一轮是允许的成本；它们在下一次标记或 cleanup 后会回收。

**2. SATB 和增量更新的区别？**

增量更新用写后屏障记录“新写入的引用”并重新 mark，偏向维护“当前时刻”的可达性；SATB 用写前屏障保留“被删除的旧引用”，维护“标记开始时的快照”。G1 选 SATB 与它的并发标记模型和 TAMS 配合自然。

**3. 为什么 post barrier 只处理跨 region？**

G1 回收单位是 region。同 region 内的引用不构成“从外部指向待回收 region”的入边，整个 region 回收时一起处理；只有跨 region 引用才需要进入 RSet 供后续 CSet 回收扫描。

**4. 为什么需要 `UseCondCardMark`？**

多线程并发写同一个 card 时，即使 card 已经是 dirty，也反复写会制造 cache line 争用；先读一次，已是 dirty 就跳过。它是“额外一次读换更少写冲突”的权衡。

**5. RSet 太大有什么影响？**

RSet 本身占内存，refinement 与 merge/scan 增加 CPU 和暂停时间。G1 用紧凑的 card set 结构、按区域分组等设计控制开销，但写密集、跨区引用多的应用仍可能出现 RSet 膨胀。

### Q3.6 本章易错点

- 错误：“G1 的写前和写后屏障做同一件事。”——写前保 SATB，写后建 card/RSet。
- 错误：“SATB 是一种不会多留垃圾的精确算法。”——它保守保快照，可能多留一轮。
- 错误：“用了 SATB 就不需要 RSet。”——SATB 解决并发标记漏标，RSet 解决分区回收的跨区入边定位。
- 错误：“TAMS 只是 region 的 top。”——TAMS 是并发标记开始时的分配顶端，用来区分新分配对象和待标记对象。

---

## Q4. ZGC 为什么能低停顿？有色指针和读屏障如何自愈

### Q4.1 面试官提问

“ZGC 在后台把对象搬走了，业务线程还拿着旧地址，为什么不会访问错？读屏障和写屏障分别干什么？ZGC 的代价是什么？和 G1 怎么选？”

考察点：

- 是否理解有色指针和并发重定位解耦；
- 能否讲清 load barrier 的快路径、慢路径、自愈；
- 是否知道当前 ZGC 是分代实现，以及低延迟的代价。

### Q4.2 60 秒口述稿

> ZGC 低延迟的核心是把“复制对象”和“修复引用”解耦。引用是有颜色的，低位携带 remap、mark、remember 等元数据。GC 并发地把对象从旧地址复制到新地址，并记录 forwarding。
>
> 业务线程读引用时先走 load barrier 快路径：如果指针已经是 load-good，就直接去掉颜色位返回；如果不是，慢路径根据 forwarding 和 remap 信息算出新地址，必要时 mark 或保活，然后通过 CAS 把修好的带色指针写回字段，这叫自愈。之后访问同一字段就走快路径了。
>
> 写屏障在覆盖字段前处理旧值：慢路径把字段和旧值放入线程本地 buffer，刷出时 mark 旧对象，并在字段位于老年代时记入年轻代 remembered set，服务分代回收。
>
> 代价是每次堆引用读取都要过 load barrier，而且有色指针占位导致 ZGC 不支持压缩 oops；换来的是停顿不再随存活对象规模线性增长。

### Q4.3 源码主线

#### 1）有色指针布局

```text
// src/hotspot/share/gc/z/zAddress.hpp:48-73（节选）
// A zpointer is a combination of the address bits (heap base bit + offset)
// and two low-order metadata bytes, with the following layout:
// RRRRMMmmFFrr0000
// RRRR : Remapped bits
// MM   : Marked old bits
// mm   : Marked young bits
// FF   : Finalizable bits
// rr   : Remembered bits
```

对应源码：[src/hotspot/share/gc/z/zAddress.hpp:48-73](../src/hotspot/share/gc/z/zAddress.hpp#L48-L73)。当前源码是分代 ZGC：年轻代、老年代各有标记位，remap 位同时编码两代重映射状态，见 [src/hotspot/share/gc/z/zAddress.hpp:95-128](../src/hotspot/share/gc/z/zAddress.hpp#L95-L128)。

#### 2）通用 barrier 框架：快路径、慢路径、自愈

```cpp
// src/hotspot/share/gc/z/zBarrier.inline.hpp:323-345（节选）
// Fast path
if (fast_path(o)) {
    return ZPointer::uncolor(o);
}

// Make load good：解析 forwarding / 做 remap
const zaddress load_good_addr = make_load_good(o);

// Slow path：mark / keep alive 等
const zaddress good_addr = slow_path(load_good_addr);

// Self heal：把修复后的带色指针 CAS 回引用字段
if (p != nullptr) {
    const zpointer good_ptr = color(good_addr, o);
    self_heal(fast_path, p, o, good_ptr, allow_null);
}
return good_addr;
```

对应源码：[src/hotspot/share/gc/z/zBarrier.inline.hpp:322-348](../src/hotspot/share/gc/z/zBarrier.inline.hpp#L322-L348)。`self_heal` 的 CAS 循环见 [src/hotspot/share/gc/z/zBarrier.inline.hpp:72-112](../src/hotspot/share/gc/z/zBarrier.inline.hpp#L72-L112)；`make_load_good` 与 `relocate_or_remap` 入口见 [src/hotspot/share/gc/z/zBarrier.inline.hpp:298-320](../src/hotspot/share/gc/z/zBarrier.inline.hpp#L298-L320)。

#### 3）并发转移与 forwarding

```cpp
// src/hotspot/share/gc/z/zRelocate.cpp:382-400（节选）
zaddress ZRelocate::relocate_object(ZForwarding* forwarding, zaddress_unsafe from_addr) {
    ZForwardingCursor cursor;
    zaddress to_addr = forwarding->find(from_addr, &cursor);
    if (!is_null(to_addr)) {
        return to_addr;            // 已被搬过，直接返回转发地址
    }
    if (forwarding->retain_page(&_queue)) {
        to_addr = relocate_object_inner(forwarding, safe(from_addr), &cursor);
        forwarding->release_page();
        if (!is_null(to_addr)) {
            return to_addr;
        }
    }
    ...
}
```

对应源码：[src/hotspot/share/gc/z/zRelocate.cpp:354-400](../src/hotspot/share/gc/z/zRelocate.cpp#L354-L400)：`relocate_object_inner` 分配新地址、复制对象，再 `forwarding->insert(from_addr, to_addr)` 建立旧地址到新地址的映射。

#### 4）写屏障：覆盖前处理旧值，mark + remember

```cpp
// src/hotspot/share/gc/z/zBarrierSet.inline.hpp:227-237（节选）
template <DecoratorSet decorators, typename BarrierSetT>
inline void ZBarrierSet::AccessBarrier<decorators, BarrierSetT>::oop_store_in_heap(zpointer* p, oop value) {
    if (is_store_barrier_no_keep_alive<decorators>()) {
        no_keep_alive_store_barrier_heap(p);
    } else {
        store_barrier_heap_without_healing(p);
    }

    Raw::store_in_heap(p, store_good(value));
}
```

对应源码：[src/hotspot/share/gc/z/zBarrierSet.inline.hpp:226-250](../src/hotspot/share/gc/z/zBarrierSet.inline.hpp#L226-L250)。慢路径把 `(字段地址, 旧值)` 写入线程本地 buffer，见 [src/hotspot/share/gc/z/zBarrier.cpp:253-264](../src/hotspot/share/gc/z/zBarrier.cpp#L253-L264)；刷出时执行 `mark_and_remember`，见 [src/hotspot/share/gc/z/zStoreBarrierBuffer.cpp:270-282](../src/hotspot/share/gc/z/zStoreBarrierBuffer.cpp#L270-L282)：

```cpp
// src/hotspot/share/gc/z/zBarrier.inline.hpp:733-744（节选）
inline void ZBarrier::remember(volatile zpointer* p) {
    if (ZHeap::heap()->is_old(p)) {
        ZGeneration::young()->remember(p);   // 老年代字段记入年轻代 RSet
    }
}

inline void ZBarrier::mark_and_remember(volatile zpointer* p, zaddress addr) {
    if (!is_null(addr)) {
        mark<...>(addr);                     // 标记旧值指向的对象
    }
    remember(p);
}
```

对应源码：[src/hotspot/share/gc/z/zBarrier.inline.hpp:695-744](../src/hotspot/share/gc/z/zBarrier.inline.hpp#L695-L744)。

### Q4.4 Mermaid 图：并发转移与读屏障自愈

```mermaid
sequenceDiagram
    participant GC as ZGC 并发线程
    participant H as 堆对象
    participant M as 业务线程
    participant F as 引用字段 p
    participant B as 读屏障

    GC->>H: 复制对象 oldAddr 到 newAddr
    GC->>GC: 在 ZForwarding 中记录 oldAddr 到 newAddr
    M->>F: 读取带色指针 o（remap-bad）
    M->>B: load_barrier_on_oop_field_preloaded(p, o)
    B->>B: fast_path(o) 返回 false
    B->>B: make_load_good(o)：查 forwarding 或 remap
    B->>B: slow_path：mark 或 keep alive
    B->>F: self_heal：CAS 回写 load-good 带色指针
    B-->>M: 返回新地址 uncolored oop
    M->>F: 再次读取同一字段
    F-->>M: 已是 load-good，快路径直接解色
```

写屏障与 memory set 的关系：

```mermaid
flowchart TD
    A["oop_store_in_heap(p, value)"] --> B["先对字段旧值执行 store barrier"]
    B --> C{"旧指针 store-good？"}
    C -- "是" --> STORE["Raw::store_in_heap(p, store_good(value))"]
    C -- "否" --> D["写入线程本地 ZStoreBarrierBuffer"]
    D --> E["buffer flush"]
    E --> F["make_load_good(prev)"]
    F --> G["mark_and_remember(p, addr)"]
    G --> H["标记旧目标对象"]
    G --> I{"字段 p 位于老年代？"}
    I -- "是" --> J["记入年轻代 remembered set"]
    I -- "否" --> K["只标记，不 remember"]
    H --> STORE
    J --> STORE
    K --> STORE
```

### Q4.5 深挖与追问

#### ZGC 与 G1 对比

| 维度 | G1 | ZGC（分代） |
|---|---|---|
| 主要屏障 | 写前 + 写后屏障 | **读屏障**（堆引用读）+ 写屏障 |
| 对象转移 | 通常在 STW evacuation pause 中复制 | 并发 relocate，靠 forwarding + load barrier 修复 |
| 回收粒度 | region，大小 1 MB 到 32 MB 自动推导 | 小/中/大 page，基础 granule 2 MB，见 [zGlobals.hpp:34-61](../src/hotspot/share/gc/z/zGlobals.hpp#L34-L61) |
| 指针 | 支持压缩 oops | **不支持压缩 oops**，见 [zArguments.cpp:203-204](../src/hotspot/share/gc/z/zArguments.cpp#L203-L204) |
| 停顿主要来源 | CSet、存活对象复制、RSet 处理 | 根扫描、阶段切换、同步点；不随存活集线性增长 |
| 主要代价 | 写屏障、RSet 内存、疏散停顿 | 读屏障 CPU、引用占用更大、虚拟内存映射复杂 |

**1. ZGC 是完全没有 STW 吗？**

不是。仍有初始标记、根处理、阶段切换等同步点。低延迟指对象复制和引用修复的主力工作在并发阶段完成，停顿不随存活对象规模线性增长，但不等于“零停顿”，根集合很大时根扫描也会影响停顿。

**2. 为什么需要自愈？**

若每次读同一字段都查 forwarding、mark，开销不可接受。CAS 回写修复后的带色指针后，同一字段后续读取直接命中快路径。

**3. 读屏障慢路径会不会拖住业务线程？**

会。慢路径可能需要解析 forwarding，甚至帮助完成对象复制。这会消耗业务线程 CPU 并影响吞吐，但不会让业务线程停下来等整堆 GC 完成。

**4. ZGC 为什么必须放弃压缩 oops？**

有色指针需要在 64 位地址中编码元数据并配合多映射/颜色位检查；32 位压缩 oop 放不下这些状态。代价是堆内引用从 4 字节变 8 字节，相同对象图占用更多内存。

### Q4.6 本章易错点

- 错误：“ZGC 靠写屏障移动对象。”——并发转移靠 forwarding，旧引用主要靠读屏障解析并自愈。
- 错误：“ZGC 没有 STW。”——仍有根处理和阶段切换停顿，只是停顿通常很短且不随存活集线性增长。
- 错误：“ZGC 一定比 G1 快。”——ZGC 用读屏障和更大引用换低延迟；追求吞吐/小堆时 G1 可能更合适。
- 错误：“ZGC 还是 JDK 16 那种单代模式。”——当前源码是 young/old 分代实现。

---

## Q5. JIT 如何让 Java 越跑越快？对象真的在栈上分配吗

### Q5.1 面试官提问

“JVM 为什么预热之后更快？分层编译每一层做什么？解释器和 C1 的 profile 有什么用？逃逸分析是不是把对象分配到栈上？反优化是什么？”

考察点：

- 是否理解分层编译与 profile 驱动优化；
- 是否知道内联是 C2 许多优化的前置；
- 能否准确描述逃逸分析和标量替换，而不是背“栈上分配”。

### Q5.2 60 秒口述稿

> HotSpot 默认分层编译：解释器执行并计数，达到 Tier3 阈值后用 C1 编译并采集完整 profile，包括调用点接收者类型、分支概率等；达到 Tier4 阈值后交给 C2。
>
> C2 拿到 profile 后可以先内联热点调用点，再做推测优化：虚方法去虚拟化、裁剪分支、消除空检查和边界检查、循环优化。内联之后很多对象的使用范围就暴露出来了，C2 做逃逸分析：建立 ConnectionGraph，如果不逃逸且可以标量替换，就把对象字段拆成标量，删除 AllocateNode。所以严格说不是把完整对象放到栈上，而是标量替换。
>
> 如果某个推测失效，比如 profile 预测类型不对，就会 uncommon trap 触发反优化，`Deoptimization::unpack_frames` 按 debug info 恢复解释器帧和被消除对象，回到解释器或 C1 继续跑，必要时再重编译。

### Q5.3 源码主线

#### 1）分层编译的阈值策略

[src/hotspot/share/compiler/compilationPolicy.hpp:162-187](../src/hotspot/share/compiler/compilationPolicy.hpp#L162-L187) 的注释给出主逻辑：

- 解释器（0 层）→ C1 完整 profile（3 层）；
- C1 完整 profile（3 层）→ C2（4 层）；
- 判定条件为 `i >= TierXInvocationThreshold * s` 或 `i >= TierXMinInvocationThreshold * s && i + b >= TierXCompileThreshold * s`，其中 `i` 是调用计数，`b` 是回边计数，`s` 是编译队列反馈缩放系数。

默认阈值见 [src/hotspot/share/compiler/compiler_globals.hpp:178-212](../src/hotspot/share/compiler/compiler_globals.hpp#L178-L212)：

| 阈值 | 默认值 |
|---|---|
| `Tier3InvocationThreshold` | 200 |
| `Tier3MinInvocationThreshold` | 100 |
| `Tier3CompileThreshold` | 2000 |
| `Tier4InvocationThreshold` | 5000 |
| `Tier4MinInvocationThreshold` | 600 |
| `Tier4CompileThreshold` | 15000 |

实际 `CallPredicate::apply_scaled` 的实现见 [src/hotspot/share/compiler/compilationPolicy.cpp:349-383](../src/hotspot/share/compiler/compilationPolicy.cpp#L349-L383)。

#### 2）C1 profile 用于 C2 的虚调用内联

```cpp
// src/hotspot/share/opto/doCall.cpp:113-122（节选）
ciCallProfile profile = caller->call_profile_at_bci(bci);
int site_count = profile.count();
int receiver_count = -1;
if (call_does_dispatch && UseTypeProfile && profile.has_receiver(0)) {
    receiver_count = profile.receiver_count(0);
}
```

对应源码：[src/hotspot/share/opto/doCall.cpp:110-142](../src/hotspot/share/opto/doCall.cpp#L110-L142)。如果某调用点绝大多数是同一接收者类型，C2 可以按该类型内联并加守卫；类型不符时 uncommon trap。

#### 3）内联阈值

```cpp
// src/hotspot/share/opto/bytecodeInfo.cpp:156-190（节选）
int default_max_inline_size = C->max_inline_size(); // MaxInlineSize
int max_inline_size = default_max_inline_size;

double freq = (double)call_site_count / (double)invoke_count;

if ((freq >= InlineFrequencyRatio) || ...) {
    max_inline_size = C->freq_inline_size();        // FreqInlineSize
}
if (size > max_inline_size) {
    return false;                                   // too big / hot method too big
}
```

对应源码：[src/hotspot/share/opto/bytecodeInfo.cpp:143-193](../src/hotspot/share/opto/bytecodeInfo.cpp#L143-L193)。

x86 上的默认参数：

| 参数 | 默认值 | 源码 |
|---|---|---|
| `MaxInlineSize` | 35 字节码 | [src/hotspot/share/opto/c2_globals.hpp:747-754](../src/hotspot/share/opto/c2_globals.hpp#L747-L754) |
| `FreqInlineSize` | 325 字节码 | [src/hotspot/cpu/x86/c2_globals_x86.hpp:45](../src/hotspot/cpu/x86/c2_globals_x86.hpp#L45) |
| `InlineFrequencyRatio` | 0.25 | [src/hotspot/share/runtime/globals.hpp:1373-1374](../src/hotspot/share/runtime/globals.hpp#L1373-L1374) |

#### 4）逃逸分析与标量替换

`Compile::Optimize` 的后期流程：

```cpp
// src/hotspot/share/opto/compile.cpp:2405-2431（节选）
if (do_escape_analysis() && ConnectionGraph::has_candidates(this)) {
    ...
    do {
        ConnectionGraph::do_analysis(this, &igvn);
        ...
        igvn.optimize();                      // 优化标量可替换对象的字段读取
        ...
        PhaseMacroExpand mexp(igvn);
        mexp.eliminate_macro_nodes();         // 消除分配、锁等宏节点
        ...
    } while (progress);
}
```

对应源码：[src/hotspot/share/opto/compile.cpp:2405-2451](../src/hotspot/share/opto/compile.cpp#L2405-L2451)。`DoEscapeAnalysis` 与 `EliminateAllocations` 默认均为 true，见 [src/hotspot/share/opto/c2_globals.hpp:550-564](../src/hotspot/share/opto/c2_globals.hpp#L550-L564)。

真正删除分配节点的条件：

```cpp
// src/hotspot/share/opto/macro.cpp:1047-1087（节选）
bool PhaseMacroExpand::eliminate_allocate_node(AllocateNode *alloc) {
    if (!EliminateAllocations || !alloc->_is_non_escaping) {
        return false;
    }
    ...
    if (!alloc->_is_scalar_replaceable && (!boxing_alloc || (res != nullptr))) {
        return false;
    }
    ...
    if (!scalar_replacement(alloc, safepoints)) {
        return false;
    }
    ...
}
```

对应源码：[src/hotspot/share/opto/macro.cpp:1047-1113](../src/hotspot/share/opto/macro.cpp#L1047-L1113)。标量可替换对象的字段唯一类型构造见 [src/hotspot/share/opto/escape.cpp:390-401](../src/hotspot/share/opto/escape.cpp#L390-L401)。

**“栈上分配”这个说法需要修正：**

- HotSpot C2 不是把完整对象放到栈帧，而是删除分配并把字段拆成标量值（寄存器/局部值）；
- 对象需要身份、传给未知方法、被同步、进入 phi 合并后无法安全拆分时，可能无法标量替换；
- 反优化时由 debug info 中的 `SafePointScalarObject` 重新物化对象，`Deoptimization::unpack_frames` 入口见 [src/hotspot/share/runtime/deoptimization.cpp:870-892](../src/hotspot/share/runtime/deoptimization.cpp#L870-L892)。

例子：

```java
record Point(int x, int y) {}

static int norm(int x, int y) {
    Point p = new Point(x, y);
    return p.x() * p.x() + p.y() * p.y();
}
```

内联构造器后，`p` 不逃逸且可标量替换，最终等价于 `return x * x + y * y;`。若改成 `return p;`，对象逃逸，分配保留。

### Q5.4 Mermaid 流程图：从解释器到 C2 再到反优化

```mermaid
flowchart TD
    A["方法调用 / 循环回边"] --> B["解释器：计数器与 profile"]
    B --> C{"达到 Tier3 阈值？"}
    C -- "否" --> B
    C -- "是" --> D["C1 编译：带完整 profile 的机器码"]
    D --> E["MDO 收集：调用次数、接收者类型、分支概率"]
    E --> F{"达到 Tier4 阈值？"}
    F -- "否" --> D
    F -- "是" --> G["提交 C2 编译任务（编译线程异步执行）"]
    G --> H["解析字节码 + 基于调用点热度内联"]
    H --> I["profile 驱动推测优化：去虚拟化、分支裁剪、循环优化"]
    I --> J["逃逸分析 ConnectionGraph"]
    J --> K{"不逃逸且可标量替换？"}
    K -- "是" --> L["字段拆为标量，删除 AllocateNode 与可消除锁"]
    K -- "否" --> M["保留对象分配"]
    L --> N["生成机器码并安装"]
    M --> N
    N --> O["运行机器码"]
    O --> P{"推测假设失效？"}
    P -- "否" --> O
    P -- "是" --> Q["uncommon trap：反优化并恢复解释器帧"]
    Q --> R["回到解释器或 C1 继续执行，必要时重编译"]
    R --> B
```

### Q5.5 深挖与追问

**1. 为什么不能一开始全部用 C2？**

C2 编译耗 CPU、需要 profile 才能做高质量的虚调用内联和推测优化，且编译是异步的；启动阶段用 C1/解释器先跑起来，等热点稳定后再投入 C2 编译，整体更划算。

**2. 什么情况会反优化？**

- 虚调用接收者类型与 profile 不一致；
- 分支概率预测错误；
- 类层次假设失效（CHA 假设被新加载的类打破）；
- 未预期的异常路径、循环边界预测失败等。

**3. 锁消除和标量替换什么关系？**

逃逸分析先给对象标记 `NoEscape` / `ArgEscape` / `GlobalEscape`。不逃逸对象上的同步可能被消除或粗化；标量替换则是只针对可拆分的不逃逸分配。两者都依赖内联暴露对象用途。

**4. 为什么说预热很重要？**

C1 需要跑够阈值积累 MDO，C2 编译和安装也需要时间；未预热的代码还在解释器/C1 阶段，冷代码内联少、去虚拟化不充分，性能不代表稳态。

**5. JIT 一定比 AOT 快吗？**

不是。JIT 优势是运行时 profile 与自适应优化，代价是预热、代码缓存、编译线程和反优化。AOT / Native Image 启动快、内存小，但缺少运行时自适应；应按业务场景选择。

### Q5.6 本章易错点

- 错误：“逃逸分析把对象分配到栈上。”——HotSpot C2 常规做法是标量替换，不是整对象栈分配。
- 错误：“方法小就一定会内联。”——还要看调用点热度、字节码大小、是否 native/abstract、是否未初始化等限制。
- 错误：“C2 编译是同步发生在业务线程上的。”——C2 编译由编译线程异步执行，达到阈值后提交任务。
- 错误：“反优化就是代码失效重新解释。”——反优化会把当前编译帧和可能被标量替换的对象恢复成解释器可识别的状态，再继续执行。

---

## Q6. synchronized 锁升级是怎么回事？JDK 26 源码还认这个说法吗

### Q6.1 面试官提问

“说说 `synchronized` 的锁升级过程。偏向锁、轻量级锁、重量级锁怎么升级？`ObjectMonitor` 里有什么？为什么 `wait` 必须配合 `synchronized`？”

考察点：

- 是否还停留在“偏向锁 → 轻量级锁 → 重量级锁”的旧八股；
- 是否了解当前 HotSpot 的 fast lock + `LockStack` 实现；
- 是否知道 `ObjectMonitor` 的入口队列、等待集合、重入、自旋、退出和 deflation。

### Q6.2 60 秒口述稿

> 先纠正：JDK 15 已经通过 JEP 374 移除了偏向锁，在 JDK 26 源码里没有偏向锁状态。x86_64 上的快路径是：`markWord` 低两位从 `01` CAS 成 `00` 表示 fast-locked，同时把对象压入线程本地的 `LockStack`。递归重入不是改 markWord，而是把同一个对象再压一次，容量是 8。
>
> 如果栈满了、已经膨胀成 `ObjectMonitor`、或者发生竞争、调用 `wait/notify`，就走慢路径。运行时先尝试 `fast_lock_try_enter`，失败后自旋/重试，再膨胀为 `ObjectMonitor`。`ObjectMonitor` 有 owner、recursions、entry list、wait set，退出时 release 释放 owner 并唤醒后继。
>
> 另外，Monitor 不是只升级不降级：空闲 Monitor 会异步 deflate；当前版本里虚拟线程在 monitor 竞争时还可以解挂 carrier，不再被 pin 住。

### Q6.3 源码主线

#### 1）markWord 状态

```text
// src/hotspot/share/oops/markWord.hpp:56-64（节选）
// [header | 00]  locked     locked regular object header (fast-locking in use)
// [header | 01]  unlocked   regular object header
// [header | 10]  monitor    inflated lock
// [ptr    | 11]  marked     used to mark an object
```

对应源码：[src/hotspot/share/oops/markWord.hpp:43-64](../src/hotspot/share/oops/markWord.hpp#L43-L64)、[src/hotspot/share/oops/markWord.hpp:145-148](../src/hotspot/share/oops/markWord.hpp#L145-L148)。`is_fast_locked()` 判断低两位是否为 `00`，`set_fast_locked()` 清零锁位，见 [src/hotspot/share/oops/markWord.hpp:202-208](../src/hotspot/share/oops/markWord.hpp#L202-L208)。

#### 2）x86_64 解释器快速加锁

```asm
; src/hotspot/cpu/x86/macroAssembler_x86.cpp:9686-9715（节选）
movl(top, [thread + JavaThread::lock_stack_top_offset()])
cmpl(top, LockStack::end_offset())
jcc(greaterEqual, slow)                 ; LockStack 满 -> 慢路径

cmpptr(obj, [thread + top - oopSize])
jcc(equal, push)                        ; 栈顶就是 obj：可重入，直接再压一次

testptr(reg_rax, markWord::monitor_value)
jcc(notZero, slow)                      ; 已膨胀为 ObjectMonitor -> 慢路径

; mark word 低两位 01 -> 00
lock(); cmpxchgptr(tmp, [obj + oopDesc::mark_offset_in_bytes()])
jcc(notEqual, slow)

bind(push)
movptr([thread + top], obj)             ; 对象入 LockStack
incrementl(top, oopSize)
movl([thread + JavaThread::lock_stack_top_offset()], top)
```

对应源码：[src/hotspot/cpu/x86/macroAssembler_x86.cpp:9656-9716](../src/hotspot/cpu/x86/macroAssembler_x86.cpp#L9656-L9716)。解释器 `monitorenter` 模板先尝试这段快路径，失败后调用 `InterpreterRuntime::monitorenter`，见 [src/hotspot/cpu/x86/templateTable_x86.cpp:3841-3940](../src/hotspot/cpu/x86/templateTable_x86.cpp#L3841-L3940) 和 [src/hotspot/share/interpreter/interpreterRuntime.cpp:729-742](../src/hotspot/share/interpreter/interpreterRuntime.cpp#L729-L742)。

`LockStack` 是每线程固定容量 8 的数组：

```cpp
// src/hotspot/share/runtime/lockStack.hpp:42-64（节选）
class LockStack {
    ...
public:
    static const int CAPACITY = 8;
private:
    uint32_t _top;
    ...
    oop _base[CAPACITY];
};
```

对应源码：[src/hotspot/share/runtime/lockStack.hpp:42-64](../src/hotspot/share/runtime/lockStack.hpp#L42-L64)。重入时在 `LockStack` 连续压入同一对象，`try_recursive_enter` 逻辑见 [src/hotspot/share/runtime/lockStack.inline.hpp:121-145](../src/hotspot/share/runtime/lockStack.inline.hpp#L121-L145)。

#### 3）运行时快锁与慢路径

```cpp
// src/hotspot/share/runtime/lightweightSynchronizer.cpp:567-584（节选）
markWord mark = obj->mark();
while (mark.is_unlocked()) {
    ensure_lock_stack_space(current);
    ...
    markWord locked_mark = mark.set_fast_locked();
    markWord old_mark = mark;
    mark = obj->cas_set_mark(locked_mark, old_mark);
    if (old_mark == mark) {
        lock_stack.push(obj);
        return true;
    }
}
return false;
```

对应源码：[src/hotspot/share/runtime/lightweightSynchronizer.cpp:567-584](../src/hotspot/share/runtime/lightweightSynchronizer.cpp#L567-L584)。

`LightweightSynchronizer::enter` 的路径：

```text
LockStack 未满且栈顶是 obj -> try_recursive_enter
否则 LockStack 已包含 obj 但无法直接处理 -> 膨胀
否则 fast_lock_try_enter
失败 -> 自旋 / 重试
仍失败 -> inflate_and_enter -> ObjectMonitor
```

见 [src/hotspot/share/runtime/lightweightSynchronizer.cpp:656-714](../src/hotspot/share/runtime/lightweightSynchronizer.cpp#L656-L714)；退出逻辑见 [src/hotspot/share/runtime/lightweightSynchronizer.cpp:716-766](../src/hotspot/share/runtime/lightweightSynchronizer.cpp#L716-L766)。

#### 4）`ObjectMonitor` 的结构

```cpp
// src/hotspot/share/runtime/objectMonitor.hpp:179-204（节选）
int64_t volatile _owner;              // 当前持有者
volatile int64_t _previous_owner_tid; // 上一个持有者线程 ID
volatile intx _recursions;            // 重入次数
ObjectWaiter* volatile _entry_list;   // 竞争入口队列
int64_t volatile _succ;               // 假定继承人，减少无效唤醒
ObjectWaiter* volatile _wait_set;     // wait() 的等待集合
```

对应源码：[src/hotspot/share/runtime/objectMonitor.hpp:149-204](../src/hotspot/share/runtime/objectMonitor.hpp#L149-L204)。`ObjectMonitor::enter` 先 `spin_enter`，失败后进入竞争流程，见 [src/hotspot/share/runtime/objectMonitor.cpp:487-510](../src/hotspot/share/runtime/objectMonitor.cpp#L487-L510)；退出路径用 release 语义清除 owner 并唤醒后继：

```cpp
// src/hotspot/share/runtime/objectMonitor.cpp:1578-1585（节选）
// Drop the lock.
// release semantics: prior loads and stores from within the critical section
// must not float (reorder) past the following store that drops the lock.
release_clear_owner(current);
OrderAccess::storeload();
```

对应源码：[src/hotspot/share/runtime/objectMonitor.cpp:1513-1585](../src/hotspot/share/runtime/objectMonitor.cpp#L1513-L1585)。

#### 5）`wait/notify` 强制膨胀

```cpp
// src/hotspot/share/runtime/synchronizer.cpp:497-506（节选）
// NOTE: must use heavy weight monitor to handle wait()
int ObjectSynchronizer::wait(Handle obj, jlong millis, TRAPS) {
    ...
    monitor = LightweightSynchronizer::inflate_locked_or_imse(obj(), inflate_cause_wait, CHECK_0);
    monitor->wait(millis, true, THREAD);
```

对应源码：[src/hotspot/share/runtime/synchronizer.cpp:495-517](../src/hotspot/share/runtime/synchronizer.cpp#L495-L517)。`notify` 同样需要 Monitor，否则若从未膨胀就没有 WaitSet 中的等待者可通知。

#### 6）Monitor 膨胀与异步 deflation

`inflate_into_object_header` 展示了 `inflated / fast-locked / unlocked` 三种状态如何转换，见 [src/hotspot/share/runtime/lightweightSynchronizer.cpp:818-884](../src/hotspot/share/runtime/lightweightSynchronizer.cpp#L818-L884)：若 mark 是 fast-locked，则分配 `ObjectMonitor`，把原 mark 存为 header，再 CAS 将对象头改为 monitor 状态；若当前线程持锁，还要把 LockStack 中的记录转化为 monitor 的 `recursions`。空闲 Monitor 之后会被异步回收（deflation），相关说明见 [src/hotspot/share/runtime/synchronizer.cpp:292-309](../src/hotspot/share/runtime/synchronizer.cpp#L292-L309)。

### Q6.4 Mermaid 图：锁状态与快路径

```mermaid
stateDiagram-v2
    [*] --> Unlocked
    Unlocked --> FastLocked: CAS markWord 01→00 并 LockStack.push
    FastLocked --> FastLocked: 重入：LockStack 再压一次，容量最多 8
    FastLocked --> Inflated: 竞争、LockStack 满、wait、notify、JNI
    Inflated --> Deflating: 空闲 Monitor 异步 deflation
    Deflating --> FastLocked: 仍有 fast-lock 语义
    Deflating --> Unlocked: 无锁
    FastLocked --> Unlocked: 退出：CAS 00→01 并 LockStack.pop
    Inflated --> Unlocked: ObjectMonitor.exit 释放 owner
```

```mermaid
flowchart TD
    A["monitorenter"] --> B["lightweight_lock：读取 markWord"]
    B --> C{"LockStack 已满？"}
    C -- "是" --> S["慢路径：InterpreterRuntime::monitorenter"]
    C -- "否" --> D{"LockStack 栈顶是 obj？"}
    D -- "是：重入" --> P["obj 再压入 LockStack，返回"]
    D -- "否" --> E{"markWord 是 monitor 状态 10？"}
    E -- "是" --> S
    E -- "否" --> F["CAS：markWord 01→00"]
    F -- "成功" --> G["obj 压入 LockStack，返回"]
    F -- "失败" --> S
    S --> H["ObjectSynchronizer::enter"]
    H --> I["LightweightSynchronizer::enter"]
    I --> J{"fast_lock_try_enter 成功？"}
    J -- "是" --> K["持有 fast lock"]
    J -- "否" --> L["自旋 / 重试后 inflate 为 ObjectMonitor"]
    L --> M["ObjectMonitor::enter：owner、EntryList、WaitSet"]
```

### Q6.5 深挖与追问

**1. 偏向锁为什么被删？**

JEP 374 在 JDK 15 移除。核心原因是偏向锁撤销成本高、实现复杂，且与现代无竞争 CAS 快路径、虚拟线程等演进方向不匹配。不是“偏向锁没有价值”，而是工程权衡后的删除。

**2. 重入次数存在哪？**

`LockStack` 通过连续压入同一个对象表示重入，最多 8 层；更多重入或 LockStack 满时走慢路径并膨胀为 `ObjectMonitor`，重入次数转存到 `_recursions`。

**3. `wait()` 和 `sleep()` 的区别？**

`wait()` 必须在持有该对象 monitor 时调用：释放 monitor、进入 WaitSet；被 notify 后移到 EntryList 重新竞争 monitor。`Thread.sleep()` 不释放任何锁。

**4. 自旋一定好吗？**

不一定。自旋适合临界区很短、即将释放锁的场景；无休止自旋会浪费 CPU，所以自旋次数有限，失败后阻塞。

**5. 虚拟线程在 `synchronized` 上会被 pin 吗？**

当前源码里不会简单 pin 住 carrier：`ObjectMonitor::enter_with_contention_mark` 检测到虚拟线程后调用 `Continuation::try_preempt` 解挂，再走 `vthread_monitor_enter` 路径，见 [src/hotspot/share/runtime/objectMonitor.cpp:542-568](../src/hotspot/share/runtime/objectMonitor.cpp#L542-L568)。

### Q6.6 本章易错点

- 错误：“锁一定按无锁→偏向锁→轻量级锁→重量级锁单向升级。”——没有偏向锁，且 Monitor 可以 deflate。
- 错误：“轻量级锁会把对象头复制到栈帧 Lock Record，再把对象头指向 Lock Record。”——当前 x86_64 快路径不是这个实现，而是 markWord 锁位 + 线程 `LockStack`。
- 错误：“调用 wait 只是让线程睡眠。”——wait 会释放 monitor 并进入 WaitSet，之后需要重新竞争 monitor。
- 错误：“`synchronized` 性能都很差。”——无竞争时是 CAS + LockStack 快路径；只有竞争或 wait/notify 才走重量级路径。

---

## Q7. volatile 如何保证可见性与有序性？DCL 和 final 的安全发布

### Q7.1 面试官提问

“volatile 是怎么保证可见性的？靠 MESI 吗？DCL 单例为什么必须加 volatile？`final` 为什么能保证安全发布？什么时候 final 又不安全了？”

考察点：

- 是否能区分 JMM happens-before 与硬件缓存一致性；
- 是否知道 volatile 在 HotSpot 中对应 `MO_SEQ_CST`；
- 能否解释 x86 上 StoreLoad 屏障、DCL 重排和 final freeze。

### Q7.2 60 秒口述稿

> 先纠正一个常见说法：volatile 的可见性不是简单靠 MESI。MESI 是硬件 cache coherence，JMM 是语言层的 happens-before 规范。volatile 写与后续对同一字段的 volatile 读建立同步关系，写线程在写之前的所有写，对读线程都可见，这是 JMM 保证的。
>
> 在 HotSpot 里 volatile 对应 `MO_SEQ_CST` 访问模式，普通字段是 `MO_UNORDERED`。在 x86 TSO 上 LoadLoad、LoadStore、StoreStore 天然有序，真正要补的是 StoreLoad，所以 volatile 写后会有 `lock add` 屏障；volatile 读通常不需要额外硬件 fence。
>
> DCL 不加 volatile 时，构造器写字段和发布引用之间在 JMM 中可能重排，别的线程可能看到非空引用但字段还是默认值。加 volatile 后，volatile 写和读建立 happens-before，保证构造器写入先于发布可见。
>
> final 字段则是另一种发布保证：如果构造期间 `this` 没有逸出，JVM 在构造器退出处加 release/storestore 屏障，配合 JLS 17.5，任何看到对象引用的线程都能看到构造器里对 final 字段的写入。构造期间把 `this` 发布出去会破坏这个保证。

### Q7.3 源码主线

#### 1）volatile 在 C2 中映射为 `MO_SEQ_CST`

```cpp
// src/hotspot/share/opto/parse3.cpp:141-142（读取字段，节选）
DecoratorSet decorators = IN_HEAP;
decorators |= is_vol ? MO_SEQ_CST : MO_UNORDERED;

// src/hotspot/share/opto/parse3.cpp:214-215（写入字段，节选）
DecoratorSet decorators = IN_HEAP;
decorators |= is_vol ? MO_SEQ_CST : MO_UNORDERED;
```

对应源码：[src/hotspot/share/opto/parse3.cpp:126-168](../src/hotspot/share/opto/parse3.cpp#L126-L168)、[src/hotspot/share/opto/parse3.cpp:201-230](../src/hotspot/share/opto/parse3.cpp#L201-L230)。`Unsafe` 的 volatile 读写同样使用 `MO_SEQ_CST`：

```cpp
// src/hotspot/share/prims/unsafe.cpp:283-295（节选）
UNSAFE_ENTRY(jobject, Unsafe_GetReferenceVolatile(...)) {
    oop v = HeapAccess<MO_SEQ_CST | ON_UNKNOWN_OOP_REF>::oop_load_at(p, offset);
    ...
} UNSAFE_END

UNSAFE_ENTRY(void, Unsafe_PutReferenceVolatile(...)) {
    HeapAccess<MO_SEQ_CST | ON_UNKNOWN_OOP_REF>::oop_store_at(p, offset, x);
} UNSAFE_END
```

对应源码：[src/hotspot/share/prims/unsafe.cpp:283-295](../src/hotspot/share/prims/unsafe.cpp#L283-L295)。

访问模式与 JMM 的对应关系在 HotSpot 注释里写得很直接：

```cpp
// src/hotspot/share/oops/accessDecorators.hpp:76-78（节选）
// MO_ACQUIRE is equivalent to JMM acquire.
// MO_RELEASE is equivalent to JMM release.
// MO_SEQ_CST is equivalent to JMM volatile.
```

对应源码：[src/hotspot/share/oops/accessDecorators.hpp:76-130](../src/hotspot/share/oops/accessDecorators.hpp#L76-L130)。因此 `VarHandle` 的 acquire/release/volatile 模式，对应 JMM 中三档不同强度的内存序；volatile 最强，带有顺序一致级别的约束。

#### 2）x86 上 volatile 写的 StoreLoad 屏障

```cpp
// src/hotspot/cpu/x86/x86_64.ad:5940-5952（节选）
instruct membar_volatile(rFlagsReg cr) %{
    match(MemBarVolatile);
    ...
    ins_encode %{
        __ membar(Assembler::StoreLoad);
    %}
%}
```

```cpp
// src/hotspot/cpu/x86/assembler_x86.cpp:239-240（节选）
lock();
addl(Address(rsp, offset), 0);  // lock 前缀空操作，充当 StoreLoad 屏障
```

对应源码：[src/hotspot/cpu/x86/x86_64.ad:5940-5953](../src/hotspot/cpu/x86/x86_64.ad#L5940-L5953)、[src/hotspot/cpu/x86/assembler_x86.cpp:208-242](../src/hotspot/cpu/x86/assembler_x86.cpp#L208-L242)。`OrderAccess` 的注释也给出了各平台 acquire/release/fence 的对应关系，见 [src/hotspot/share/runtime/orderAccess.hpp:100-160](../src/hotspot/share/runtime/orderAccess.hpp#L100-L160)。

**为什么 x86 只补 StoreLoad？** x86 是 TSO 模型，硬件已保证 LoadLoad、LoadStore、StoreStore 不乱序，唯一允许重排的是 Store 后接 Load（StoreLoad）；volatile 的顺序一致语义必须禁止这种重排，所以要 `lock` 前缀指令。也正因如此，x86 上 volatile 读通常不需要额外硬件 fence。

#### 3）DCL 单例：加 volatile 的本质

错误写法：

```java
class Singleton {
    private static Singleton instance;

    static Singleton get() {
        if (instance == null) {
            synchronized (Singleton.class) {
                if (instance == null) {
                    instance = new Singleton();  // 可能提前发布
                }
            }
        }
        return instance;
    }
}
```

`new Singleton()` 在 JMM 中可分解为：

```text
1. 分配对象内存
2. 执行构造器，写入实例字段
3. 把对象引用写入 instance
```

没有 `volatile` 时，其他线程可能观察到第 3 步完成、但第 2 步字段写入尚不可见，拿到“非空但字段是默认值”的对象。正确写法：

```java
class Singleton {
    private static volatile Singleton instance;

    static Singleton get() {
        Singleton r = instance;              // volatile 读（第一次检查）
        if (r == null) {
            synchronized (Singleton.class) {
                r = instance;                // volatile 读（第二次检查）
                if (r == null) {
                    instance = r = new Singleton();  // volatile 写
                }
            }
        }
        return r;
    }
}
```

volatile 写与后续 volatile 读同一变量建立同步关系，构造器的字段写入 happens-before 发布，读线程看到非空引用后必然看到完整初始化的字段；局部变量 `r` 也避免重复读取 volatile 字段。

**关于 x86 的加分提醒：** x86 TSO 的 StoreStore 顺序让 DCL 不加 volatile 的坏结果在这类硬件上不容易复现；但 JMM 是语言级契约，不允许依赖硬件巧合，编译器/JIT 和其他架构仍可能暴露问题。

#### 4）`final` 字段的安全发布与构造器屏障

```cpp
// src/hotspot/share/opto/parse1.cpp:1015-1021（节选）
if (method()->is_object_initializer() &&
     (wrote_final() || wrote_stable() ||
       (AlwaysSafeConstructors && wrote_fields()) ||
       (support_IRIW_for_not_multiple_copy_atomic_cpu && wrote_volatile()))) {
    Node* recorded_alloc = alloc_with_final_or_stable();
    _exits.insert_mem_bar(UseStoreStoreForCtor ? Op_MemBarStoreStore : Op_MemBarRelease,
                          recorded_alloc);
}
```

对应源码：[src/hotspot/share/opto/parse1.cpp:987-1029](../src/hotspot/share/opto/parse1.cpp#L987-L1029)。HotSpot 在构造器正常退出处加 release/storestore 屏障，配合 JLS 17.5 的 final 字段语义：**若构造期间 `this` 没有逸出且构造正常完成**，看到对象引用的线程能看到构造器里对 final 字段的写入，且能继续传递到通过 final 字段可达的对象状态。

反例：

```java
class Broken {
    static Broken global;
    final int x;

    Broken() {
        global = this;  // this 在构造期间逸出
        x = 42;         // 其他线程可能通过 global 看到 x 还未初始化
    }
}
```

构造期间发布 `this`（注册监听器、放入静态容器、启动线程等）会破坏 final 安全发布保证；通过反射修改 final 字段也不在普通 final 语义保护范围内。

### Q7.4 Mermaid 时序图：DCL 的安全发布

```mermaid
sequenceDiagram
    participant TA as 线程 A（构造）
    participant OBJ as Singleton 对象
    participant V as volatile instance
    participant TB as 线程 B（读取）

    TA->>OBJ: 分配对象内存
    TA->>OBJ: 执行构造器，写入字段 x = 42
    TA->>V: volatile 写 instance = obj
    Note over TA,V: 之前的普通写 happens-before 此 volatile 写
    TB->>V: volatile 读 instance
    V-->>TB: 非空引用 r
    Note over V,TB: volatile 写 synchronizes-with 此 volatile 读
    TB->>OBJ: 通过 r 读取字段 x
    OBJ-->>TB: 必然看到 42
    TB->>TB: 跳过 synchronized，直接返回 r
```

### Q7.5 深挖与追问

**1. `volatile` 能保证原子性吗？**

单个 volatile 读/写具备原子性（包括 volatile `long`/`double`），但 `count++` 是“读-改-写”复合操作，仍然不安全；需要 `AtomicInteger`、`LongAdder` 或 `VarHandle` 的原子操作。

**2. 为什么 DCL 需要两次 null 检查？**

第一次无锁检查在实例已发布时走快路径；只有为 null 才进同步块。第二次在锁内检查，防止多个线程同时通过第一次检查后重复创建。

**3. 为什么 DCL 的实例引用要声明为 volatile，而不是把构造器里的字段都声明为 volatile？**

需要保证的是“对象引用发布”与“构造器写入”之间的 happens-before。把引用设为 volatile 就能在发布点建立这个顺序；把字段设为 volatile 只能保证单个字段读写，不能保证其他普通字段以及“引用先于字段可见”的问题。

**4. `final` 字段为什么比普通字段安全？**

JLS 17.5 对 final 字段有专门的 freeze 语义，HotSpot 在构造器退出处插 release/storestore 屏障。前提是 `this` 不逸出且构造正常完成。

**5. acquire/release 和 volatile 怎么选？**

`VarHandle` 的 acquire/release 不要求 StoreLoad 级别的全序，通常更轻，适合发布对象、引用计数、无锁队列的入口/出口；只有需要顺序一致语义时才用 volatile。

### Q7.6 本章易错点

- 错误：“volatile 靠 MESI 保证可见性。”——MESI 是缓存一致性协议，可见性来自 JMM 的 happens-before 及 JVM/CPU 的屏障实现。
- 错误：“volatile 读写在所有平台都有 fence。”——x86 TSO 上读通常无硬件 fence，写需要 StoreLoad。
- 错误：“加了 volatile 就线程安全。”——复合操作仍不是原子的，多字段不变式也不受保护。
- 错误：“final 字段无论怎么发布都安全。”——构造期间 `this` 逸出会破坏保证。

---

## Q8. Safepoint 是什么？GC 停顿短为什么业务仍可能卡顿

### Q8.1 面试官提问

“什么是 Safepoint？为什么需要 STW？线程是怎么停到安全点的？线上 GC 日志显示 `At safepoint` 只有几毫秒，但接口还是卡了，怎么排查？”

考察点：

- 是否理解 safepoint 是协作式停等，而非任意时刻强行中断；
- 是否知道 TTSP 与 VM operation 时间的区别；
- 是否了解计数循环 safepoint 消除对 TTSP 的影响。

### Q8.2 60 秒口述稿

> Safepoint 是 Java 线程处于可安全描述状态的位置：栈帧、oop map、寄存器状态都满足 GC、去优化、栈遍历等要求。VM 线程要执行 GC 这类操作时调用 `SafepointSynchronize::begin`，arm 一个等待屏障，更新全局状态，并给每个 Java 线程 arm local poll；然后等所有线程到达安全点。
>
> 线程停下来的方式不一样：解释器在分支、返回等字节码处检查 poll；编译代码访问线程本地 polling page，armed 时访问受保护页触发信号转入阻塞；native 线程通常不被要求停在 native 代码里，返回 Java 边界时检查；已经阻塞的线程在 safepoint 结束前不允许返回。
>
> 日志要拆开看：`Reaching safepoint` 是 TTSP，`At safepoint` 才是 VM 操作比如 GC 本身的耗时。业务卡很久，很可能是 TTSP 长，不是 GC 慢。常见原因是某个线程在很长的计数循环里没有安全点轮询。C2 的 `UseCountedLoopSafepoints` 默认 false，ZGC 会显式打开并启用 loop strip mining。

### Q8.3 源码主线

#### 1）VM 线程发起 safepoint

```cpp
// src/hotspot/share/runtime/safepoint.cpp:333-375（节选）
void SafepointSynchronize::begin() {
    assert(Thread::current()->is_VM_thread(), "Only VM thread may execute a safepoint");
    ...
    Threads_lock->lock();
    ...
    _waiting_to_block = nof_threads;
    ...
    arm_safepoint();
    int iterations = synchronize_threads(safepoint_limit_time, nof_threads, &initial_running);
    ...
    _state = _synchronized;
}
```

对应源码：[src/hotspot/share/runtime/safepoint.cpp:333-422](../src/hotspot/share/runtime/safepoint.cpp#L333-L422)。`arm_safepoint()` 见 [src/hotspot/share/runtime/safepoint.cpp:276-324](../src/hotspot/share/runtime/safepoint.cpp#L276-L324)：先 arm `WaitBarrier`，release 更新 `_safepoint_counter`，再设置 `_state = _synchronizing`，最后逐个 `arm_local_poll(cur)`。

#### 2）线程如何识别并停住

`arm_safepoint` 的注释总结了五类线程状态：

| 线程状态 | 停止方式 |
|---|---|
| 解释器执行 | 在分支/返回等字节码处检查 poll 是否 armed，armed 则阻塞 |
| native 执行 | VM 线程不等待其停在 native 代码中，返回 Java 边界时检查 safepoint |
| 编译代码执行 | 读取线程本地 polling page；armed 时访问受保护页，触发异常进入阻塞流程 |
| 已阻塞 | 阻塞返回路径检查 safepoint，safepoint 完成前不放行 |
| VM 中或状态切换中 | 在状态切换、加锁等边界自阻塞 |

见 [src/hotspot/share/runtime/safepoint.cpp:276-303](../src/hotspot/share/runtime/safepoint.cpp#L276-L303)。Polling page 的构造见 [src/hotspot/share/runtime/safepointMechanism.cpp:60-77](../src/hotspot/share/runtime/safepointMechanism.cpp#L60-L77)：两页虚拟内存，bad page 设为 `PROT_NONE`，good page 可读；armed 时线程本地 polling page 指向 bad page。

阻塞线程进入等待屏障：

```cpp
// src/hotspot/share/runtime/safepoint.cpp:582-590（节选）
// Load dependent store, it must not pass loading of safepoint_id.
thread->safepoint_state()->set_safepoint_id(safepoint_id); // Release store

OrderAccess::storestore();
thread->set_thread_state_fence(_thread_blocked);

_wait_barrier->wait(static_cast<int>(safepoint_id));
```

对应源码：[src/hotspot/share/runtime/safepoint.cpp:555-596](../src/hotspot/share/runtime/safepoint.cpp#L555-L596)。

普通 poll 的快路径检查：

```cpp
// src/hotspot/share/runtime/safepointMechanism.inline.hpp:66-75（节选）
bool SafepointMechanism::should_process(JavaThread* thread, bool allow_suspend) {
    if (!local_poll_armed(thread)) {
        return false;
    }

    if (global_poll() || // Safepoint
        thread->handshake_state()->has_operation(allow_suspend, false) || // Handshake
        !StackWatermarkSet::processing_started(thread)) {
        return true;
    }
    ...
}
```

对应源码：[src/hotspot/share/runtime/safepointMechanism.inline.hpp:66-83](../src/hotspot/share/runtime/safepointMechanism.inline.hpp#L66-L83)。local poll 未 armed 时开销极小；armed 后再区分全局 safepoint、线程 handshake 或 stack watermark 处理。

#### 3）日志拆解：TTSP 与 VM Operation

```cpp
// src/hotspot/share/runtime/safepoint.cpp:1001-1017（节选）
log_info(safepoint)(
   "Safepoint \"%s\", "
   "Time since last: " JLONG_FORMAT " ns, "
   "Reaching safepoint: " JLONG_FORMAT " ns, "
   "At safepoint: " JLONG_FORMAT " ns, "
   "Leaving safepoint: " JLONG_FORMAT " ns, "
   "Total: " JLONG_FORMAT " ns, "
   "Threads: %d runnable, %d total",
   ...
   _last_safepoint_sync_time_ns - _last_safepoint_begin_time_ns,
   _last_safepoint_leave_time_ns - _last_safepoint_sync_time_ns,
   ...
);
```

对应源码：[src/hotspot/share/runtime/safepoint.cpp:988-1021](../src/hotspot/share/runtime/safepoint.cpp#L988-L1021)。

| 日志项 | 含义 | 偏大时重点排查 |
|---|---|---|
| `Reaching safepoint` | TTSP，等待所有 Java 线程到达安全点 | 长计数循环、native 返回、VM 内阻塞、线程过多、调度饥饿 |
| `At safepoint` | VM operation 执行时间 | GC 疏散/标记、反优化、heap dump 等 |
| `Leaving safepoint` | 唤醒与恢复线程 | 线程数量多、OS 调度延迟 |

#### 4）经典 TTSP 坑：计数循环消除 safepoint

```cpp
// src/hotspot/share/opto/c2_globals.hpp:240-241
product(bool, UseCountedLoopSafepoints, false,
        "Force counted loops to keep a safepoint")
```

对应源码：[src/hotspot/share/opto/c2_globals.hpp:240-241](../src/hotspot/share/opto/c2_globals.hpp#L240-L241)。C2 默认不强制计数循环保留 safepoint 轮询，长计数循环可能让 VM 线程一直等。ZGC 显式开启，并启用 loop strip mining：

```cpp
// src/hotspot/share/gc/z/zArguments.cpp:193-200（节选）
#ifdef COMPILER2
  // Enable loop strip mining by default
  if (FLAG_IS_DEFAULT(UseCountedLoopSafepoints)) {
      FLAG_SET_DEFAULT(UseCountedLoopSafepoints, true);
      if (FLAG_IS_DEFAULT(LoopStripMiningIter)) {
          FLAG_SET_DEFAULT(LoopStripMiningIter, 1000);
      }
  }
#endif
```

对应源码：[src/hotspot/share/gc/z/zArguments.cpp:193-200](../src/hotspot/share/gc/z/zArguments.cpp#L193-L200)。

### Q8.4 Mermaid 时序图：一次 safepoint 的完整过程

```mermaid
sequenceDiagram
    participant VM as VM Thread
    participant SP as SafepointSynchronize
    participant T1 as JavaThread 1（解释器/编译代码）
    participant T2 as JavaThread 2（阻塞/native 返回）

    VM->>SP: SafepointSynchronize::begin()
    SP->>SP: arm WaitBarrier，release 更新 safepoint counter 与 state
    loop 每个 JavaThread
        SP->>T1: arm_local_poll（polling page 指向 PROT_NONE 页）
        SP->>T2: arm_local_poll
    end
    T1->>T1: 执行到 poll 或访问坏页触发信号，调用 SafepointSynchronize::block()
    T2->>T2: 从 native 返回 Java 或阻塞返回时检查 poll，调用 block()
    T1-->>SP: wait_barrier.wait(safepoint_id)
    T2-->>SP: wait_barrier.wait(safepoint_id)
    SP->>VM: 所有 Java 线程到达安全点
    VM->>VM: 执行 VM Operation（GC、反优化等）
    VM->>SP: SafepointSynchronize::end()
    SP->>T1: disarm 并唤醒 wait barrier
    SP->>T2: disarm 并唤醒 wait barrier
    T1->>T1: 恢复原线程状态继续执行
    T2->>T2: 恢复原线程状态继续执行
```

### Q8.5 深挖与追问

**1. 为什么不能直接暂停线程，而要让线程“走到安全点”？**

线程可能停在修改引用的中间状态、执行对象拷贝的半完成状态、或尚未生成可遍历栈帧的位置。只有 safepoint 处 JVM 才能用 oop map 和栈描述可靠地找到对象引用并恢复线程状态。

**2. `At safepoint` 很长怎么查？**

看 `-Xlog:safepoint=info` 中对应 VM operation 的类型（如 `G1CollectForAllocation`）；配合 GC 日志、JFR 事件看是疏散慢、RSet 扫描慢、还是非 GC 的 VM 操作（如类重定义、heap dump）。

**3. `Reaching safepoint` 很长怎么查？**

- 看是否有 JNI/native 调用返回慢，或线程长时间卡在 VM 状态；
- 看是否有超长计数循环；验证 `-XX:+UseCountedLoopSafepoints` 是否改善；
- 看线程数是否过多、CPU 是否饥饿导致轮询线程拿不到 CPU；
- 用 `SafepointTimeout` 定位未到安全点的线程栈（超时日志会打印线程列表，见 [safepoint.cpp:646-656](../src/hotspot/share/runtime/safepoint.cpp#L646-L656)）。

**4. ZGC 的并发阶段也需要 safepoint 吗？**

ZGC 的并发标记、并发转移、并发 remap 在 safepoint 之外执行；初始标记、根处理快照、阶段切换等同步点仍需要 safepoint。所以 ZGC 是低停顿，不是无停顿。

**5. 所有 VM 操作都一定走 safepoint 吗？**

不是。例如线程级 handshake（栈 watermark、局部暂停）可以针对单个线程；并发 GC 的大量工作也在并发线程中完成。Safepoint 是最典型的全局停等机制，但不是唯一协调机制。

### Q8.6 本章易错点

- 错误：“Safepoint 就是 GC 停顿。”——Safepoint 是 VM operation 的停等机制，GC 只是其中最常见的触发原因。
- 错误：“线程随时都能被 VM 线程安全停住。”——线程是协作式地到达 poll/安全点后停下。
- 错误：“`At safepoint` 长就一定是 GC 算法慢。”——先确认 VM operation 类型；`Reaching safepoint` 长则问题在 TTSP。
- 错误：“现代 JVM 里长计数循环一定会轮询 safepoint。”——`UseCountedLoopSafepoints` 默认 false，需要结合收集器（如 ZGC 开启）和参数判断。

---

---

## 第 9 章 pdai JVM 知识体系覆盖矩阵与旧文纠偏

> 对齐来源：[pdai - JVM相关知识体系详解](https://pdai.tech/md/java/jvm/java-jvm-x-overview.html)。该总览本身不是题库，而是 6 大模块、20 个子页面的学习路线；本章先给出逐页映射与显式设问索引，后续第 10–17 章补齐 Q1–Q8 未覆盖的主题。
>
> 说明：pdai 系列多数文章以 JDK 8 为主，部分结论在 JDK 26 已变化。本稿保留其问题意识，但源码结论一律按当前 JDK 26 源码树重写。

### 9.1 pdai 六大模块 × 本稿章节映射

| # | pdai 模块 / 页面 | pdai 关注点与显式设问 | 本稿对应位置 | 源码补全主线 |
|---|---|---|---|---|
| 1 | B · 类字节码详解 | Class 文件结构、常量池、方法表、Code、try-catch-finally、Kotlin 扩展 | 第 10 章 10.1、10.2 | `ClassFileParser::parse_stream`、`parse_method`、`exception_table`、`StackMapTable` |
| 2 | B · 字节码增强 | 先加载类再增强重载会怎样？如何运行时重定义？Transformer 如何注入运行中 JVM？ | 10.4、16.1、16.2 | `Instrumentation`、`ClassFileTransformer`、Attach API、`VM_RedefineClasses` |
| 3 | B · 类加载机制 | 生命周期、加载/验证/准备/解析/初始化、双亲委派、`forName` vs `loadClass` | Q2、10.3 | `ClassLoader.loadClass`、`InstanceKlass::link_class_impl`、`initialize_impl` |
| 4 | C · JVM 内存结构 | PC、虚拟机栈、本地方法栈、堆、方法区、运行时常量池、TLAB、逃逸分析 | 第 11 章、Q1、Q5 | `frame`、`ConstMethod`、`Metaspace`、`StringTable`、`Bits`、`CompressedOops` |
| 5 | D · JMM 引入 | 堆栈与共享堆、CPU 缓存、可见性、竞态条件 | Q7、12.1 | `MO_SEQ_CST`、`OrderAccess`、`MO_ACQUIRE/MO_RELEASE` |
| 6 | D · JMM 详解 | 重排序、as-if-serial、顺序一致性、happens-before、volatile/lock/final、JSR-133 | Q7、12.1、附录 D | `VarHandle` 访问模式、`Unsafe` fences、`ObjectMonitor`、`final` 构造屏障 |
| 7 | E · GC 基础知识 | 对象存活判断、四种引用、GC 算法、7 种收集器、分配策略、Full GC 条件 | 第 13 章、12.2、Q3、Q4 | `gcConfig.cpp`、`ReferenceProcessor`、`AgeTable`、`gc_globals.hpp` |
| 8 | E · G1 详解 | Region/Card/RSet/CSet、SATB、并发标记周期、Mixed GC、Humongous、evacuation failure | Q3、14.1 | `g1CollectedHeap`、`g1YoungCollector`、`g1CollectionSet`、`g1Policy` |
| 9 | E · ZGC 详解 | 着色指针、读屏障、并发转移、停顿瓶颈、触发时机与调优 | Q4、14.2 | `zAddress`、`zBarrier`、`zRelocate`、`zDirector`、`z_globals.hpp` |
| 10 | E · CMS GC 问题分析与解决 | 如何判断 GC 有问题？九类场景、根因分析 SOP、CMS 退化 | 13.5 | CMS/ParNew 已移除；现代收集器排查映射 |
| 11 | F · JVM 调优参数 | `-Xms/-Xmx/-Xmn/-Xss`、晋升参数、GC 参数、日志参数 | 14.3、15.1、15.2 | `gc_globals.hpp`、`globals.hpp`、`-Xlog` 统一日志 |
| 12 | F · 堆内存和 Metaspace OOM | Java heap space、GC overhead limit exceeded、Metaspace OOM、Heap dump、MAT | 15.1 | `MemAllocator`、`Metaspace::allocate`、`Universe`、`HeapDumper` |
| 13 | F · 堆外内存 | jcmd/NMT 与 pmap 不一致、glibc arena、DirectByteBuffer、Inflater | 15.2 | `VM.maxDirectMemory`、`Bits.reserveMemory`、NMT、`BufferCleaner` |
| 14 | F · 线程 Dump 分析 | 抓取、线程状态、Monitor 入口/等待集、死锁、CPU 高、热锁、JVM 关键线程 | 15.3 | `ThreadMXBean`、`ThreadService::find_deadlocks_at_safepoint`、`Thread.print` |
| 15 | F · 问题排查之 Linux 命令 | grep/awk/sed、tail、find、top/netstat、free/df/du、tsar | 15.4 | 命令输出与 JVM 线程/内存/GC 指标映射 |
| 16 | F · 问题排查之工具单 | jps/jstack/jinfo/jmap/jstat/jdb/CHLSDB/btrace/Greys/Arthas/JProfiler/dmesg | 15.5、16.4 | `jdk.jcmd`、Attach API、JFR、SA 命令变化 |
| 17 | F · JVM 可视化工具 | JConsole、VisualVM、Visual GC、JProfiler、MAT | 15.5 | JMX/JVMTI 数据源、HPROF、Shallow/Retained heap |
| 18 | F · 应用在线调试 Arthas | thread/sc/jad/watch/stack/trace/monitor/tt/classloader/redefine | 16.4 | Instrumentation + ASM + Attach 的底层原理与边界 |
| 19 | F · IDEA 本地/远程调试 | 断点、条件断点、多线程、Drop Frame、Force Return、Remote Debug | 16.3 | JDWP agent、`dt_socket`、JDWP/JDI、`-Xdebug` 废弃 |
| 20 | F · 动态调试技术原理 | premain/agentmain、AttachListener、`redefineClasses` 实现、动态字节码修改限制 | 16.1、16.2 | `libinstrument`、`JvmtiEnv`、`VM_RedefineClasses` |

### 9.2 pdai 页面里的显式设问与源码落点

| pdai 设问（原文或近义） | 一句话回答 | 本稿位置 |
|---|---|---|
| `Class.forName()` 和 `ClassLoader.loadClass()` 区别？ | `forName` 默认 `initialize=true`；`loadClass` 加载但不初始化，默认 `resolve=false` | Q2、10.3 |
| 双亲委派的过程和优势？ | `loadClass` 按“已加载→父加载器→`findClass`”查找；避免核心类被重复加载和污染 | Q2 |
| 先加载类再增强重载会怎样？如何解决？ | 直接重新 `defineClass` 会签名冲突；应走 `Instrumentation.retransformClasses` 或 `redefineClasses`，由 JVMTI 在 VM 线程重定义 | 10.4、16.1 |
| Transformer 怎么注入正在运行的 JVM？ | Attach API 按 PID 附加，`loadAgent(jar)` 加载 `libinstrument`，在目标 VM 调 `agentmain(String, Instrumentation)` | 16.2 |
| 线程 B 执行操作 4 时，能否看到线程 A 对共享变量 `a` 的写入？ | 没有 happens-before 就不保证看到；x86 上常看到只是 TSO 掩盖 | 12.1 |
| 为什么 G1 用 SATB 而不用 incremental update？ | SATB 记录“被删除的旧引用”，适合并发标记与 TAMS；incremental update 需记录新增引用并重扫 | Q3、14.1 |
| 为什么 G1 转移阶段不能像标记阶段一样并发？JVM 如何知道对象被移动过？ | G1 在 STW 疏散阶段复制对象并更新引用；ZGC 用 forwarding + 有色指针 + 读屏障解决并发转移的定位 | Q4、14.2 |
| `redefineClasses` 如何实现？对 JVM 有什么影响？ | 经 `InstrumentationImpl` native → JVMTI → `VM_RedefineClasses`（VM_Operation）在 safepoint 执行，替换方法、flush 依赖代码、调整 vtable/itable | 16.1 |
| 如何判断 GC 有没有问题、是不是 GC 引发的问题？ | 先定 SLA，再对照 `GCCause`、暂停/吞吐/分配速率与时间线，区分根因和表象 | 13.5、15.6 |
| 为什么堆外内存没有释放？ | 可能是对象仍被引用、Native 代码未 free、glibc arena 缓存或 DirectBuffer 未触发 Cleaner | 15.2 |
| CPU 高 / 阻塞 / 死锁 / 热锁怎么从 Thread Dump 判断？ | `top -Hp` 找高 CPU 线程并转十六进制对齐 `nid`；多次 dump 对比；`ThreadMXBean` 查 monitor/ownable synchronizer 死锁 | 15.3 |
| 线上远程调试怎么配置？为什么连不上？ | 现代写法 `-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005`；监听地址、防火墙、代码一致性、JDK 版本都会导致连不上 | 16.3 |
| Arthas 线上临时改代码怎么做？有什么风险？ | `jad` → `mc` → `redefine`，底层仍受“不能增删改字段/方法签名/继承”限制，改错可能污染运行中类 | 16.4 |

### 9.3 pdai 旧文中必须按 JDK 26 更正的 10 个点

| # | pdai 常见说法（JDK 8 语境） | JDK 26 源码事实 |
|---|---|---|
| 1 | 方法区用永久代，参数 `PermSize/MaxPermSize` | 当前是 Metaspace + Compressed Class Space；`MetaspaceSize` 默认约 21 MB，`MaxMetaspaceSize` 默认无上限，`CompressedClassSpaceSize` 默认 1 GB，见 [globals.hpp:1388-1400](../src/hotspot/share/runtime/globals.hpp#L1388-L1400) |
| 2 | 收集器有 ParNew、CMS、Serial Old、Parallel Old 等 | CMS 与 ParNew 已移除；当前 `gcConfig.cpp` 可选集合为 Epsilon、G1、Parallel、Serial、Shenandoah、ZGC，见 [gcConfig.cpp:69-74](../src/hotspot/share/gc/shared/gcConfig.cpp#L69-L74) |
| 3 | 大对象用 `-XX:PretenureSizeThreshold` 直接进老年代 | 该参数在 JDK 26 已列为 obsolete，见 [arguments.cpp:573-574](../src/hotspot/share/runtime/arguments.cpp#L573-L574)；G1 用 humongous 规则：大于 region 一半的对象按 humongous 分配，见 [g1CollectedHeap.hpp:1197-1210](../src/hotspot/share/gc/g1/g1CollectedHeap.hpp#L1197-L1210) |
| 4 | 用 `-XX:+PrintGCDetails`、`-Xloggc` 看 GC 日志 | 仍兼容但已 deprecated，提示改用 `-Xlog:gc*`、`-Xlog:gc:<file>`，见 [arguments.cpp:2630-2632](../src/hotspot/share/runtime/arguments.cpp#L2630-L2632)、[arguments.cpp:3483-3499](../src/hotspot/share/runtime/arguments.cpp#L3483-L3499) |
| 5 | 远程调试写 `-Xdebug -Xrunjdwp:...` | `-Xdebug` 自 JDK 22 起 deprecated，见 [arguments.cpp:2627-2629](../src/hotspot/share/runtime/arguments.cpp#L2627-L2629)；当前统一使用 `-agentlib:jdwp=...` |
| 6 | `jstack -F` / `-m` 强制线程栈/native 栈 | 当前 `jstack` 已不支持 `-F`、`-m`（SA 路径已移除），传入会报错，见 [JStack.java:133-158](../src/jdk.jcmd/share/classes/sun/tools/jstack/JStack.java#L136-L159) |
| 7 | 锁升级：无锁→偏向锁→轻量级锁→重量级锁 | 偏向锁已移除；fast lock = markWord `01→00` + `LockStack`，竞争后膨胀为 `ObjectMonitor`，且可 deflate，见 Q6 |
| 8 | 逃逸分析把临时对象整体分配到栈上 | C2 常规路径是标量替换后删除 `AllocateNode`，并非整对象栈分配；`PrintEliminateAllocations` 是 develop 标志，见 [c2_globals.hpp:550-567](../src/hotspot/share/opto/c2_globals.hpp#L550-L567)、Q5 |
| 9 | ZGC 是单代、需要 `-XX:+UnlockExperimentalVMOptions -XX:+UseZGC` | 当前 `UseZGC` 是 product 标志，见 [gc_globals.hpp:118-119](../src/hotspot/share/gc/shared/gc_globals.hpp#L118-L119)；当前源码是 young/old 分代 ZGC；`ZCollectionInterval` 已是 `ZCollectionIntervalMajor` 的兼容别名，见 [z_globals.hpp:37-68](../src/hotspot/share/gc/z/z_globals.hpp#L37-L68) |
| 10 | Thread Dump 只有平台线程；`jstack` 默认覆盖所有线程 | 当前 `Thread.print` 输出“所有平台线程 + 已挂载虚拟线程”，见 [diagnosticCommand.hpp:349-361](../src/hotspot/share/services/diagnosticCommand.hpp#L349-L361)；JDWP 还有 `includevirtualthreads=y|n` 选项，见 [debugInit.c:836-843](../src/jdk.jdwp.agent/share/native/libjdwp/debugInit.c#L836-L843) |

---

## 第 10 章 类文件、字节码、类加载与字节码增强（pdai B）

### 10.1 Class 文件如何被 HotSpot 解析

#### 1）入口：魔数、版本、常量池

```cpp
// src/hotspot/share/classfile/classFileParser.cpp:5496-5518（节选）
void ClassFileParser::parse_stream(const ClassFileStream* const stream, TRAPS) {
  ...
  stream->guarantee_more(8, CHECK);  // magic, major, minor
  const u4 magic = stream->get_u4_fast();
  guarantee_property(magic == JAVA_CLASSFILE_MAGIC,
                     "Incompatible magic value %u in class file %s",
                     magic, CHECK);

  _minor_version = stream->get_u2_fast();
  _major_version = stream->get_u2_fast();
  verify_class_version(_major_version, _minor_version, _class_name, CHECK);

  stream->guarantee_more(3, CHECK); // length, first cp tag
  u2 cp_size = stream->get_u2_fast();
}
```

对应源码：[classFileParser.cpp:5496-5518](../src/hotspot/share/classfile/classFileParser.cpp#L5496-L5518)。几个源码级要点：

- `JAVA_CLASSFILE_MAGIC = 0xCAFEBABE`，定义见 [classFileParser.cpp:102](../src/hotspot/share/classfile/classFileParser.cpp#L102)。
- 版本校验在 `verify_class_version`：`major` 过小报 `ClassFormatError`，大于当前 `JVM_CLASSFILE_MAJOR_VERSION` 报 `UnsupportedClassVersionError`；JDK 26 当前 class file major 为 70，版本规则见 [classFileParser.cpp:4346-4367](../src/hotspot/share/classfile/classFileParser.cpp#L4346-L4367) 和 [version-numbers.conf:29-37](../make/conf/version-numbers.conf#L29-L37)。
- 常量池由 `parse_constant_pool_entries` 按 tag 逐个解析：`JVM_CONSTANT_Class`、`Methodref`、`Utf8` 等分支见 [classFileParser.cpp:166-230](../src/hotspot/share/classfile/classFileParser.cpp#L166-L230)。
- 方法表由 `parse_methods` 循环调用 `parse_method`，见 [classFileParser.cpp:2717-2742](../src/hotspot/share/classfile/classFileParser.cpp#L2717-L2742)、[classFileParser.cpp:2134-2145](../src/hotspot/share/classfile/classFileParser.cpp#L2134-L2145)。

#### 2）Code 属性、异常表、StackMapTable

`parse_method` 读取 Code 属性时，`max_stack`、`max_locals`、`exception_table`、`LineNumberTable`、`LocalVariableTable` 都是普通 u2/u4 字段：

```cpp
// src/hotspot/share/classfile/classFileParser.cpp:2198-2204（节选）
u2 max_stack = 0;
u2 max_locals = 0;
u4 code_length = 0;
const u1* code_start = nullptr;
u2 exception_table_length = 0;
const unsafe_u2* exception_table_start = nullptr;
```

对应源码：[classFileParser.cpp:2134-2295](../src/hotspot/share/classfile/classFileParser.cpp#L2134-L2295)。其中：

- 异常表解析在 [classFileParser.cpp:1541-1576](../src/hotspot/share/classfile/classFileParser.cpp#L1541-L1576)，每条记录是 `start_pc/end_pc/handler_pc/catch_type`。
- StackMapTable 在 [classFileParser.cpp:2394-2401](../src/hotspot/share/classfile/classFileParser.cpp#L2394-L2401) 解析，用于新版本 class（major ≥ 50）的类型检查验证，避免旧版基于类型推断的验证开销。
- 解析结果写入 `ConstMethod` 的 `_max_stack`、`_max_locals`，见 [constMethod.hpp:200-210](../src/hotspot/share/oops/constMethod.hpp#L200-L210) 与访问器 [constMethod.hpp:454-459](../src/hotspot/share/oops/constMethod.hpp#L454-L459)。

#### 3）JDK 26 读/写 Class 文件的两种方式

- HotSpot 解析原始字节流：`ClassFileParser` → 生成 `InstanceKlass`、`ConstantPool`、`Method` 等元数据。
- JDK 24+ 的 Class-File API：`java.lang.classfile` 包提供 `ClassFile`、`ClassModel`、`ClassTransform`、`CodeTransform`、`ClassBuilder` 等，可用于结构化解析/转换 class 文件；源码在 [src/java.base/share/classes/java/lang/classfile](../src/java.base/share/classes/java/lang/classfile/ClassFile.java)。ASM/Javassist 属于外部库，不在 JDK 源码树中，但原理同样是基于 Class 文件的固定结构做访问者/转换。

#### 4）`try-catch-finally` 字节码为什么返回 1 或 2

javac 编译 `try { x = 1; return x; } catch (...) { x = 2; return x; } finally { x = 3; }` 时，会：

- 把 `x = 1` 的返回值先保存到一个临时局部变量槽（如 `istore_2`）；
- 在每个出口（正常返回、catch 返回、异常抛出）复制 finally 块指令；
- finally 中 `x = 3` 修改变量槽，但不会修改已保存的返回值；
- 异常表把 finally 当作 `any` 处理器；`athrow` 负责把原异常重新抛出。

HotSpot 对此无特殊语法处理，只是按异常表执行：`parse_exception_table` 解析出的异常表成为 `ConstMethod` 的异常处理器表。因此“`finally` 里 `return` 会吞异常”“`finally` 改局部变量不改变已保存返回值”等结论都可以从字节码与异常表推导。

### 10.2 字节码指令、栈帧与执行引擎

`Bytecodes::Code` 枚举定义了全部字节码编号：

```cpp
// src/hotspot/share/interpreter/bytecodes.hpp:64-235（节选）
_iload_1 = 27, _aload_0 = 42, _istore_1 = 60, _iadd = 96,
_ireturn = 172, _invokevirtual = 182, _athrow = 191
```

对应源码：[bytecodes.hpp:39-235](../src/hotspot/share/interpreter/bytecodes.hpp#L39-L235)。`bytecodes.cpp` 还定义了指令长度、栈深度变化、格式等元信息，见 [bytecodes.cpp:100-175](../src/hotspot/share/interpreter/bytecodes.cpp#L100-L175)。

运行时对应关系：

| 概念 | 源码落点 | 说明 |
|---|---|---|
| 当前方法的局部变量区 | `frame::interpreter_frame_locals()`，见 [frame.hpp:300-330](../src/hotspot/share/runtime/frame.hpp#L300-L330) | 局部变量表、参数、`this` 在解释器帧内按槽存储；JIT 帧则分配在寄存器/栈槽 |
| 方法最大栈/局部变量数 | `ConstMethod::_max_stack`、`_max_locals`，见 [constMethod.hpp:206-207](../src/hotspot/share/oops/constMethod.hpp#L206-L207) | 编译期确定，解释器据此分配帧；JIT 不直接按此分配，但用于验证/OMR |
| 当前字节码位置 | `frame::interpreter_frame_bcp()`，见 [frame.hpp:311-327](../src/hotspot/share/runtime/frame.hpp#L311-L327) | 解释器帧保存 bcp；`JavaFrameAnchor::_last_Java_pc` 保存进入 native 前的 PC，见 [javaFrameAnchor.hpp:72-95](../src/hotspot/share/runtime/javaFrameAnchor.hpp#L72-L95) |
| 操作数栈 | 解释器帧内的一块槽区，指令通过 `push/pop` 修改 | 解释执行以操作数栈为中心；C2 编译后映射为 SSA 值和虚拟寄存器 |

### 10.3 加载、验证、准备、解析、初始化的源码落点

| 阶段 | 源码主线 | 说明 |
|---|---|---|
| 加载 | `ClassFileParser` 生成 `InstanceKlass`；`InstanceKlass::allocate_instance_klass` 见 [instanceKlass.cpp:458-470](../src/hotspot/share/oops/instanceKlass.cpp#L458-L470) | 字节流 → 元数据 + 堆中 `Class` 镜像对象；元数据主要在 Metaspace |
| 验证 | `InstanceKlass::link_class_impl` 中 `verify_code`，见 [instanceKlass.cpp:989-999](../src/hotspot/share/oops/instanceKlass.cpp#L989-L999) | 文件格式、元数据、字节码、符号引用校验；verify 出问题抛 `VerifyError`/`ClassFormatError` |
| 重写与链接 | `rewrite_class`、`link_methods`、`initialize_vtable/itable`，见 [instanceKlass.cpp:1008-1035](../src/hotspot/share/oops/instanceKlass.cpp#L1008-L1035) | 把字节码改写成内部形式、解析常量池缓存、建立 vtable/itable |
| 准备 | 静态字段大小记录在 `InstanceKlass::_static_field_size`，见 [instanceKlass.hpp:214-223](../src/hotspot/share/oops/instanceKlass.hpp#L214-L223)；`ConstantValue` 属性解析见 [classFileParser.cpp:1254-1268](../src/hotspot/share/classfile/classFileParser.cpp#L1254-L1268) | 普通 static 初始为 0/null/false；`static final` 带 `ConstantValue` 的在准备阶段就写入常量值 |
| 静态字段位置 | `InstanceKlass::static_field_base_raw()` 返回 `java_mirror()`，见 [instanceKlass.inline.hpp:41](../src/hotspot/share/oops/instanceKlass.inline.hpp#L41) | **静态字段的存储基址是堆里的 `Class` 镜像对象**，不是 Metaspace 里的 `InstanceKlass` 本体 |
| 解析 | 常量池符号引用按需解析为直接引用 | 解析是懒的，可能在初始化后才发生；`ClassLoader.loadClass(name)` 默认 `resolve=false` |
| 初始化 | `InstanceKlass::initialize_impl`，见 Q2 与 [instanceKlass.cpp:1177-1357](../src/hotspot/share/oops/instanceKlass.cpp#L1177-L1357) | `<clinit>` 加锁执行；成功后 `fully_initialized`，失败缓存错误 |

**字符串常量池**：`String.intern()` 是 native 方法，见 [String.java:4834-4844](../src/java.base/share/classes/java/lang/String.java#L4834-L4844)；HotSpot 入口 `JVM_InternString` 见 [jvm.cpp:3232-3236](../src/hotspot/share/prims/jvm.cpp#L3232-L3236)，最终调用 `StringTable::intern`，见 [stringTable.cpp:487-535](../src/hotspot/share/classfile/stringTable.cpp#L487-L535)。JDK 8+ 中被 intern 的 `String` 对象在 Java 堆，StringTable 只是索引元数据。

### 10.4 字节码增强：运行时重载、Instrumentation、Agent 与重定义边界

#### 1）为什么“增强后重新 load”会失败

同一个类加载器对同一类名再次调用 `defineClass` 会触发 `LinkageError: duplicate class definition`。JVM 不允许用普通 `loadClass` 重新定义已加载类；但允许通过 JVMTI 在受控条件下重定义（redefine/retransform）：

```java
// java.lang.instrument.Instrumentation（方法声明）
addTransformer(ClassFileTransformer transformer, boolean canRetransform); // 第 102 行
retransformClasses(Class<?>... classes);                                  // 第 258 行
redefineClasses(ClassDefinition... definitions);                          // 第 344 行
```

对应源码：[Instrumentation.java:78-132](../src/java.instrument/share/classes/java/lang/instrument/Instrumentation.java#L78-L132)、[Instrumentation.java:240-260](../src/java.instrument/share/classes/java/lang/instrument/Instrumentation.java#L240-L260)、[Instrumentation.java:300-345](../src/java.instrument/share/classes/java/lang/instrument/Instrumentation.java#L300-L345)。`ClassFileTransformer.transform` 的回调签名见 [ClassFileTransformer.java:240-262](../src/java.instrument/share/classes/java/lang/instrument/ClassFileTransformer.java#L240-L262)。

#### 2）运行中类重定义的限制（源码规范）

`jvmti.xml` 对 `RedefineClasses` 的限制写得非常明确：

```xml
<!-- src/hotspot/share/prims/jvmti.xml:8070-8076（节选） -->
The redefinition may change method bodies, the constant pool and attributes
(unless explicitly prohibited).
The redefinition must not add, remove or rename fields or methods, change the
signatures of methods, change modifiers, or change inheritance.
The redefinition must not change the NestHost,
NestMembers, Record, or PermittedSubclasses attributes.
```

对应源码：[jvmti.xml:8028-8088](../src/hotspot/share/prims/jvmti.xml#L8028-L8088)。此外：

- 已有活动栈帧继续执行旧版本方法字节码，新调用才使用新版本，见 [jvmti.xml:8039-8047](../src/hotspot/share/prims/jvmti.xml#L8039-L8047)。
- 重定义不会重新执行 `<clinit>`，静态字段值保持不变，见 [jvmti.xml:8049-8053](../src/hotspot/share/prims/jvmti.xml#L8049-L8053)。
- 新字节码要等所有 `ClassFileLoadHook` 转换完成后才验证和安装；任何一个失败则整批不生效，见 [jvmti.xml:8080-8088](../src/hotspot/share/prims/jvmti.xml#L8080-L8088)。

#### 3）`retransformClasses` 与 `redefineClasses` 的区别

| 维度 | `redefineClasses` | `retransformClasses` |
|---|---|---|
| 字节码来源 | 调用方直接传入新的 `ClassDefinition[]` | 从原始 class bytes（或上次 retransform 保存的字节）出发，重新走 `canRetransform=true` 的 Transformer |
| 典型场景 | 修复 bug 式热替换、Arthas `redefine` | Java Agent 插桩、APM、动态追踪 |
| 底层 JVMTI | `JvmtiEnv::RedefineClasses` → `VM_RedefineClasses(..., jvmti_class_load_kind_redefine)` | `JvmtiEnv::RetransformClasses` → `VM_RedefineClasses(..., jvmti_class_load_kind_retransform)` |
| 限制 | 方法体/常量池/属性可改；不能增删改字段/方法/签名/继承/模块属性 | 同一套重定义限制 |

对应源码：[jvmtiEnv.cpp:430-512](../src/hotspot/share/prims/jvmtiEnv.cpp#L430-L512)。`InstrumentationImpl.retransformClasses` 到 native 的入口见 [InstrumentationImpl.java:212-222](../src/java.instrument/share/classes/sun/instrument/InstrumentationImpl.java#L212-L222)，`redefineClasses` 见 [InstrumentationImpl.java:231-248](../src/java.instrument/share/classes/sun/instrument/InstrumentationImpl.java#L231-L248)。真正执行重定义在 VM 线程：

```cpp
// src/hotspot/share/prims/jvmtiRedefineClasses.cpp:266-284（节选）
MetadataOnStackMark md_on_stack(true, true);
for (int i = 0; i < _class_count; i++) {
    redefine_single_class(current, _class_defs[i].klass, _scratch_classes[i]);
}
flush_dependent_code();
AdjustAndCleanMetadata adjust_and_clean_metadata(current);
ClassLoaderDataGraph::classes_do(&adjust_and_clean_metadata);
```

对应源码：[jvmtiRedefineClasses.cpp:244-312](../src/hotspot/share/prims/jvmtiRedefineClasses.cpp#L244-L312)。可以看到重定义不是“改一块内存”那么简单：需要标记旧方法、替换类元数据、flush 依赖的 JIT 代码、修复所有引用该类的常量池缓存和 vtable/itable，最后清理不再使用的元数据。

### 10.5 Mermaid 图：动态 Attach + Instrumentation 重转换流程

```mermaid
sequenceDiagram
    participant CLI as Attach 客户端 / Agent 启动器
    participant TARGET as 目标 JVM
    participant AL as Attach Listener
    participant INST as libinstrument / InstrumentationImpl
    participant AGENT as Java Agent
    participant VT as VMThread
    participant REDEF as VM_RedefineClasses

    CLI->>TARGET: VirtualMachine.attach(pid)
    CLI->>TARGET: loadAgent(agentJar, options)
    TARGET->>AL: 懒启动 Attach Listener，经本地 socket 处理 load 命令
    AL->>INST: 加载 libinstrument
    INST->>AGENT: 调用 agentmain(String, Instrumentation)
    AGENT->>INST: addTransformer(transformer, true)
    AGENT->>INST: retransformClasses(Target.class)
    INST->>REDEF: JvmtiEnv::RetransformClasses
    REDEF->>VT: VMThread::execute(VM_RedefineClasses)
    VT->>REDEF: redefine_single_class
    REDEF->>REDEF: flush_dependent_code
    REDEF->>REDEF: 修复常量池缓存、vtable/itable、元数据
    REDEF-->>TARGET: 新版本方法对新调用生效，活动帧继续跑旧版本
```

### 10.6 本章快问快答

1. **Class 文件魔数是多少？** `0xCAFEBABE`，见 [classFileParser.cpp:102](../src/hotspot/share/classfile/classFileParser.cpp#L102)。
2. **`UnsupportedClassVersionError` 在什么时候抛出？** `verify_class_version` 发现 `major` 大于当前 JVM 支持的最大版本时抛出，见 [classFileParser.cpp:4346-4367](../src/hotspot/share/classfile/classFileParser.cpp#L4346-L4367)。
3. **`max_stack`/`max_locals` 存哪？** 解析后存入 `ConstMethod::_max_stack/_max_locals`，见 [constMethod.hpp:206-207](../src/hotspot/share/oops/constMethod.hpp#L206-L207)。
4. **StackMapTable 有什么用？** 为字节码验证提供类型状态，供验证器做类型检查，不必完全依赖类型推断。
5. **静态字段在 Metaspace 还是 Java 堆？** 基址是 `java_mirror()`，即堆中的 `Class` 镜像对象，见 [instanceKlass.inline.hpp:41](../src/hotspot/share/oops/instanceKlass.inline.hpp#L41)。
6. **`Class` 对象和 `InstanceKlass` 是同一个东西吗？** 不是。`InstanceKlass` 是 Metaspace 中的 VM 元数据，`java.lang.Class` 是堆中的镜像对象，二者通过 `_java_mirror` 关联。
7. **被 intern 的字符串在 JDK 26 哪里？** 在 Java 堆中；StringTable 是 VM 的索引表，`String.intern()` 最终走 `StringTable::intern`。
8. **`retransformClasses` 能不能增加一个方法？** 不能；`jvmti.xml` 明确禁止增删改字段/方法、方法签名、修饰符、继承关系。
9. **重定义后老调用栈里的方法会执行新字节码吗？** 不会，活动帧继续执行旧版本；新调用才使用新版本，见 [jvmti.xml:8039-8047](../src/hotspot/share/prims/jvmti.xml#L8039-L8047)。
10. **源码里还有 ASM/Javassist 吗？** 没有；它们是外部库。JDK 26 自带的是 `java.lang.classfile` Class-File API。

---

## 第 11 章 JVM 内存结构与对象模型补全（pdai C）

### 11.1 运行时数据区的源码映射

| 区域 | 线程私有/共享 | 源码落点 | 关键结论 |
|---|---|---|---|
| 程序计数器 PC | 私有 | `frame::pc()`、`frame::interpreter_frame_bcp()`，[frame.hpp:115-127](../src/hotspot/share/runtime/frame.hpp#L115-L127)、[frame.hpp:311-327](../src/hotspot/share/runtime/frame.hpp#L311-L327) | JVM 规范中的抽象 PC；解释执行时看 bcp，编译代码看机器 PC；不会抛 OOM |
| Java 虚拟机栈 | 私有 | `frame` 表示栈帧，见 [frame.hpp:278-368](../src/hotspot/share/runtime/frame.hpp#L278-L368) | 每线程一条栈；每个 Java 方法一个帧；栈深度由 `-Xss` 映射为 `ThreadStackSize`，见 [arguments.cpp:2093-2104](../src/hotspot/share/runtime/arguments.cpp#L2093-L2104)；栈溢出 `StackOverflowError` |
| 本地方法栈 | 私有 | HotSpot 使用同一 native 栈 + `JavaFrameAnchor`，见 [javaFrameAnchor.hpp:72-95](../src/hotspot/share/runtime/javaFrameAnchor.hpp#L72-L95) | HotSpot 未把本地方法栈与 Java 栈分开；JNI 进入 native 前保存 `last_Java_sp/pc` 等锚点 |
| Java 堆 | 共享 | `CollectedHeap`、`MemAllocator`、G1/ZGC 实现 | 对象实例、数组、`Class` 镜像、静态字段实际存储都在堆；TLAB 只是线程私有分配缓冲 |
| 方法区 / Metaspace | 共享 | `Metaspace::allocate`，见 [metaspace.cpp:871-940](../src/hotspot/share/memory/metaspace.cpp#L871-L940) | 存放 `Klass` 元数据、`Method`、`ConstantPool`、符号等；JDK 8+ 用本地内存 Metaspace 实现，不属于 Java 堆 |
| 运行时常量池 | 共享 | `ConstantPool`，见 [constantPool.hpp:117-130](../src/hotspot/share/oops/constantPool.hpp#L117-L130) | 每个类一份，保存解析后的符号/直接引用、方法句柄、动态常量等；元数据在 Metaspace |
| 字符串常量池 | 共享 | `StringTable::intern`，见 [stringTable.cpp:487-535](../src/hotspot/share/classfile/stringTable.cpp#L487-L535) | 表是原生内存中的哈希表；`String` 对象本身在 Java 堆 |
| CodeCache | 共享 | `CodeCache::allocate`，见 [codeCache.cpp:503-520](../src/hotspot/share/code/codeCache.cpp#L503-L520) | JIT 生成的 nmethod、stub 等放 CodeCache，不占 Metaspace |
| 直接内存 | 共享 | `Bits.reserveMemory`、`Direct-X-Buffer` | NIO DirectBuffer、Netty 直接缓冲、Unsafe.allocateMemory；受 `MaxDirectMemorySize` 等约束 |

### 11.2 堆、方法区与元空间的现代版图

```mermaid
flowchart LR
    subgraph PRIVATE["线程私有"]
        PC["PC / bcp"]
        STACK["Java 虚拟机栈 + native 栈"]
    end
    subgraph SHARED["进程共享"]
        HEAP["Java 堆：对象 / 数组 / Class 镜像 / 静态字段"]
        META["Metaspace：Klass / Method / ConstantPool 元数据"]
        STR["StringTable 索引"]
        CODE["CodeCache：nmethod / stub"]
        DIRECT["DirectBuffer / Netty / Unsafe 堆外内存"]
    end
    PC --> STACK
    STACK -->|"引用"| HEAP
    HEAP -->|"klass 指针"| META
    STR -->|"指向"| HEAP
    DIRECT -.->|"不受 -Xmx 限制"| HEAP
```

对应要点：

- **Metaspace 与 Compressed Class Space**：`MetaspaceSize` 默认约 21 MB（不是硬上限，是触发 GC 的初始阈值），`MaxMetaspaceSize` 默认 `max_uintx`（无上限），`CompressedClassSpaceSize` 默认 1 GB，见 [globals.hpp:1388-1400](../src/hotspot/share/runtime/globals.hpp#L1388-L1400)。
- **永久代已不存在**：`PermSize`/`MaxPermSize` 已移除；类元数据迁到 native Metaspace；字符串常量池自 JDK 7 起在 Java 堆；静态字段基址是 `Class` 镜像，见 10.3。
- **方法区是规范概念**：HotSpot 当前用 Metaspace + Compressed Class Space 落地；面试时不要把“方法区 = 永久代”当成现代事实。

### 11.3 对象布局、压缩 oops 与直接内存

#### 1）对象头与压缩 oops

普通对象由 mark word、类型指针（开启压缩时 `narrowKlass`）、实例字段和对齐填充组成。压缩 oops 把堆内对象引用压成 32 位，编解码逻辑在 `CompressedOops::encode/decode`，见 [compressedOops.inline.hpp:62-100](../src/hotspot/share/oops/compressedOops.inline.hpp#L62-L100)。使用 `-XX:+UseCompressedOops`（默认开启，但 ZGC 强制关闭，见 [zArguments.cpp:203-204](../src/hotspot/share/gc/z/zArguments.cpp#L203-L204)）。

静态字段位置：`_static_field_size` 记录在 `InstanceKlass`，但 `InstanceKlass::static_field_base_raw()` 返回 `java_mirror()`，因此静态字段实际位于堆里的 `Class` 对象中，见 [instanceKlass.hpp:214-223](../src/hotspot/share/oops/instanceKlass.hpp#L214-L223)、[instanceKlass.inline.hpp:41](../src/hotspot/share/oops/instanceKlass.inline.hpp#L41)。

#### 2）DirectByteBuffer 的分配与释放链路

```java
// java.nio.Direct-X-Buffer.java.template:108-132（节选）
long size = Math.max(1L, (long)cap + (pa ? ps : 0));
Bits.reserveMemory(size, cap);

long base = 0;
try {
    base = UNSAFE.allocateMemory(size);
} catch (OutOfMemoryError x) {
    Bits.unreserveMemory(size, cap);
    throw x;
}
...
cleaner = BufferCleaner.register(this, new Deallocator(base, size, cap));
```

对应源码：[Direct-X-Buffer.java.template:108-135](../src/java.base/share/classes/java/nio/Direct-X-Buffer.java.template#L108-L135)。要点：

- `Bits.reserveMemory` 先通过 CAS 检查和预占 `DIRECT_MEMORY` 配额，见 [Bits.java:94-132](../src/java.base/share/classes/java/nio/Bits.java#L94-L132)；失败时会建议/等待 GC 清理失效的 DirectBuffer，最多重试约 0.5 秒再抛 OOM。
- `VM.maxDirectMemory()` 返回 DirectBuffer 上限，见 [VM.java:138-150](../src/java.base/share/classes/jdk/internal/misc/VM.java#L138-L150)；`-XX:MaxDirectMemorySize` 见 [globals.hpp:1687-1691](../src/hotspot/share/runtime/globals.hpp#L1687-L1691)。未显式设置时，HotSpot 会在 VM 初始化时按 `Runtime.maxMemory()` 或默认策略确定该值（不要把源码里的静态初值 `64M` 当成最终默认值）。
- 真正的内存释放依赖 `BufferCleaner`/Cleaner（基于 PhantomReference + Cleaner 线程）或显式 `cleaner.clean()`/`Unsafe.invokeCleaner`；这也解释了“为什么堆内存不高但 RSS 很高”和 `System.gc()` 与 DirectBuffer 回收的历史纠葛。

### 11.4 本章快问快答

1. **PC 寄存器存的是什么？** 抽象意义上的当前指令位置：解释器用 bcp 指向当前字节码，编译代码用机器 PC；native 时未定义。
2. **`-Xss` 对应哪个 HotSpot 参数？** `ThreadStackSize`，解析入口见 [arguments.cpp:2093-2104](../src/hotspot/share/runtime/arguments.cpp#L2093-L2104)。
3. **JVM 栈和本地方法栈在 HotSpot 里分开吗？** 不分开，共用线程 native 栈，通过 `JavaFrameAnchor` 记录进入 native 前的 SP/PC。
4. **方法区就是 Metaspace 吗？** 方法区是 JVM 规范概念；Metaspace 是 HotSpot JDK 8+ 的实现方式，且配合 Compressed Class Space。
5. **`MaxMetaspaceSize` 默认是多少？** 默认 `max_uintx`（不限制），见 [globals.hpp:1393-1395](../src/hotspot/share/runtime/globals.hpp#L1393-L1395)。
6. **静态字段放哪里？** `Class` 镜像对象（Java 堆）里，基址由 `static_field_base_raw()` 返回 `java_mirror()`。
7. **`String.intern()` 返回的是同一个对象吗？** 若池中已有相等字符串，返回池中对象；否则把当前字符串放入池并返回它。表是 `StringTable`，对象在堆。
8. **为什么 `DirectByteBuffer` 可能“泄漏”？** 对象仍被引用时 Cleaner 不会运行；或 Native 侧忘记释放；或 glibc arena 缓存导致 `free` 后 RSS 不下降。
9. **JIT 代码在 Metaspace 吗？** 不在，nmethod/stub 放 CodeCache，见 [codeCache.cpp:503-520](../src/hotspot/share/code/codeCache.cpp#L503-L520)。
10. **压缩 oops 一定开启吗？** 默认开启但可关闭；ZGC 强制关闭，见 [zArguments.cpp:203-204](../src/hotspot/share/gc/z/zArguments.cpp#L203-L204)。

---

## 第 12 章 JMM、引用类型与终结机制补全（pdai D）

### 12.1 JMM：重排序、happens-before 与内存屏障

#### 1）pdai 设问：“线程 B 能否看到线程 A 写入的 a？”

答案：**没有建立 happens-before 就不保证看到**。例如：

```java
int a = 0;
boolean flag = false;

// 线程 A
a = 1;          // 操作 1
flag = true;    // 操作 2

// 线程 B
if (flag) {     // 操作 3
    int i = a * a; // 操作 4
}
```

- `a = 1` 与 `flag = true` 在单线程内有数据依赖吗？没有，编译器/处理器/内存系统都可能在遵守 as-if-serial 的前提下重排。
- `flag` 与 `a` 都是普通变量，没有 volatile/lock/final 等同步关系，线程 B 读 `flag=true` 后读 `a` 不保证看到 1。
- 在 x86 TSO 上 StoreStore 有序，`a=1` 与 `flag=true` 的写到这类 CPU 上通常按序可见；但读侧 `if(flag)` 与 `int i=a*a` 可能因分支预测/重排序缓冲出现可见性问题，且这是 JMM 允许的行为。正确做法是加 volatile/lock 或使用 `VarHandle` 的 release/acquire。

#### 2）happens-before 的核心规则（JLS 17.4.5）

| 规则 | 含义 |
|---|---|
| 程序次序规则 | 同一线程内，按程序顺序前面的操作 happens-before 后面的操作 |
| 监视器锁规则 | 对同一锁的 unlock happens-before 后续 lock |
| volatile 规则 | 对 volatile 字段的写 happens-before 后续对该字段的读 |
| 线程启动规则 | `Thread.start()` happens-before 新线程中的任何动作 |
| 线程终止规则 | 线程中所有动作 happens-before 其他线程检测到该线程已终止（`join()` 返回等） |
| 中断规则 | `interrupt()` 调用 happens-before 被中断线程检测到中断 |
| 对象终结规则 | 构造器结束 happens-before 该对象 `finalize()` 开始 |
| 传递性 | A hb B，B hb C，则 A hb C |

JMM 是 JLS 规范；HotSpot 源码实现的是它的落地：`MO_SEQ_CST`、`MO_ACQUIRE`、`MO_RELEASE` 访问模式，见 Q7 与 [accessDecorators.hpp:76-130](../src/hotspot/share/oops/accessDecorators.hpp#L76-L130)。

#### 3）`VarHandle` 与 `Unsafe` 的访问模式/屏障源码

- `VarHandle.getVolatile/setVolatile` 声明见 [VarHandle.java:642-672](../src/java.base/share/classes/java/lang/invoke/VarHandle.java#L642-L672)，`getAcquire/setRelease` 见 [VarHandle.java:766-797](../src/java.base/share/classes/java/lang/invoke/VarHandle.java#L766-L797)。
- `VarHandle.fullFence/acquireFence/releaseFence` 分别映射到 `UNSAFE.fullFence/loadFence/storeFence`，见 [VarHandle.java:2258-2298](../src/java.base/share/classes/java/lang/invoke/VarHandle.java#L2258-L2298)。
- `Unsafe.loadFence/storeFence/fullFence` 的语义见 [Unsafe.java:3435-3472](../src/java.base/share/classes/jdk/internal/misc/Unsafe.java#L3435-L3472)：`fullFence` 是顺序一致级别；`loadFence` = LoadLoad + LoadStore；`storeFence` = StoreStore + LoadStore。
- x86 上这些 fence 最终落到 `lock` 前缀空操作或编译器屏障（见 Q7、附录 D）；AArch64 上由 `OrderAccess` 和 `dmb` 指令生成。

#### 4）`wait/notify` 的 JMM 语义

`Object.wait()` 的入口强制使用 Monitor，见 [synchronizer.cpp:495-517](../src/hotspot/share/runtime/synchronizer.cpp#L495-L517)；Monitor 的 release/acquire 通过 owner 的原子更新与退出时 `release_clear_owner + storeload` 实现，见 Q6 与 [objectMonitor.cpp:1513-1585](../src/hotspot/share/runtime/objectMonitor.cpp#L1513-L1585)。这些是 happens-before 中 monitor 规则的基础。

### 12.2 四种引用与 ReferenceProcessor / Cleaner / Finalizer

#### 1）Reference 的状态流转

`java.lang.ref.Reference` 的注释给出四个逻辑状态（Active、Pending、Enqueued、Inactive）和 GC 处理路径：

```text
// src/java.base/share/classes/java/lang/ref/Reference.java:55-100（节选）
Active:    referent != null; discovered = null, or in GC discovered list
Pending:   referent = null; discovered = next element in pending-Reference list
Enqueued:  referent = null; queue = ReferenceQueue.ENQUEUE; next = next queue entry
Inactive:  referent = null; queue = ReferenceQueue.NULL; next = this
```

对应源码：[Reference.java:50-100](../src/java.base/share/classes/java/lang/ref/Reference.java#L50-L100)。`ReferenceQueue.enqueue/poll/remove` 的队列操作见 [ReferenceQueue.java:141-160](../src/java.base/share/classes/java/lang/ref/ReferenceQueue.java#L141-L160)、[ReferenceQueue.java:192-215](../src/java.base/share/classes/java/lang/ref/ReferenceQueue.java#L192-L215)。

GC 侧参考处理的主流程在 `ReferenceProcessor::process_discovered_references`：

```cpp
// src/hotspot/share/gc/shared/referenceProcessor.cpp:180-211（节选）
process_soft_weak_final_refs(proxy_task, workers, phase_times);
process_final_keep_alive(proxy_task, workers, phase_times);
process_phantom_refs(proxy_task, workers, phase_times);
```

对应源码：[referenceProcessor.cpp:180-223](../src/hotspot/share/gc/shared/referenceProcessor.cpp#L180-L223)。处理完成后，发现的引用会被放入 pending list，由 `ReferenceHandler` 线程（或 Cleaner 线程）做入队/清理。

#### 2）四种引用语义（结合源码）

| 引用类型 | 类 | 回收语义 | 源码/实现要点 |
|---|---|---|---|
| 强引用 | 普通引用 | 只要可达就不回收 | GC Roots 可达性分析保留 |
| 软引用 | `SoftReference` | 内存不足时由 GC 决定清除；可用 `ReferencePolicy` 的 LRU 策略 | `LRUCurrentHeapPolicy`/`LRUMaxHeapPolicy`，见 [referencePolicy.hpp:59-80](../src/hotspot/share/gc/shared/referencePolicy.hpp#L59-L80) |
| 弱引用 | `WeakReference` | 下一次 GC 时发现只有弱引用可达就清除并（可选）入队 | 对应 `process_soft_weak_final_refs` 中的 weak 阶段 |
| 虚引用 | `PhantomReference` | 不能通过它读取对象；对象成为虚可达时入队，用于清理通知 | `process_phantom_refs` 阶段；`Cleaner` 用 `PhantomCleanableRef` 实现清理 |

`Cleaner` 的注册方式：`Cleaner.register(obj, action)` 返回 `Cleanable`，内部是 `PhantomCleanableRef`，见 [Cleaner.java:37-48](../src/java.base/share/classes/java/lang/ref/Cleaner.java#L37-L48)、[Cleaner.java:218-226](../src/java.base/share/classes/java/lang/ref/Cleaner.java#L218-L226)。

#### 3）Finalizer 的现状

- `Finalizer extends FinalReference<Object>`，见 [Finalizer.java:30-46](../src/java.base/share/classes/java/lang/ref/Finalizer.java#L30-L46)，内部有 `FinalizerThread`，见 [Finalizer.java:145-160](../src/java.base/share/classes/java/lang/ref/Finalizer.java#L145-L160)。
- `Object.finalize()` 自 JDK 9 起 `@Deprecated(since="9", forRemoval=true)`，见 [Object.java:606-612](../src/java.base/share/classes/java/lang/Object.java#L606-L612)。
- 面试结论：不要依赖 `finalize` 做资源释放——执行时机不确定、可能拖慢 Finalizer 线程、甚至复活对象；优先 try-with-resources、`AutoCloseable`、`Cleaner` 或显式 `close`。

### 12.3 Mermaid 图：Reference 从 GC 发现到清理线程

```mermaid
flowchart TD
    A["对象只剩 Weak / Soft / Phantom / Final 引用可达"] --> B["GC 标记结束：ReferenceProcessor 发现引用"]
    B --> C{"引用类型"}
    C -- "Soft" --> S["按 ReferencePolicy 决定是否清除"]
    C -- "Weak" --> W["清除 referent，放入 pending list"]
    C -- "Final / Phantom" --> F["保留对象并加入 pending list"]
    S --> S1["清除并可选入队"]
    W --> Q["ReferenceHandler 线程入队 ReferenceQueue"]
    F --> F1["FinalizerThread 执行 finalize / Cleaner 执行 clean"]
    F1 --> Q2["清理动作完成，对象可被回收"]
    Q --> APP["应用线程 poll/remove 处理"]
```

### 12.4 本章快问快答

1. **JMM 定义在哪？** JLS 第 17 章（17.4 内存模型、17.5 final 字段语义）；HotSpot 源码实现屏障和访问模式。
2. **happens-before 等价于“先执行”吗？** 不等价；它约束可见性和允许的重排序，不要求实际时间先后。
3. **普通 `long`/`double` 读写一定原子吗？** JLS 17.7 对非 volatile 的 64 位读写不保证原子；volatile 读写保证原子。
4. **`VarHandle` 的 acquire/release 与 volatile 区别？** acquire/release 更弱，不带 StoreLoad 全序；volatile 是顺序一致级别。
5. **`Unsafe.fullFence` 对应什么？** 顺序一致屏障，x86 上是 StoreLoad 级别；`loadFence/storeFence` 分别对应 LoadLoad+LoadStore、StoreStore+LoadStore。
6. **软引用什么时候清除？** 由 GC 根据内存压力和 SoftReference 时间戳策略决定，`LRUCurrentHeapPolicy`/`LRUMaxHeapPolicy` 实现。
7. **WeakReference 什么时候入队？** GC 发现只有弱引用可达时清除 referent，并放到 pending list，最终由 ReferenceHandler 入队。
8. **PhantomReference 能 `get()` 到对象吗？** 永远返回 null；用途是回收通知与 Cleaner。
9. **为什么 `finalize` 被弃用？** 执行时机不确定、依赖 GC 线程、可复活对象、拖慢回收；JDK 9 起标记 forRemoval。
10. **Cleaner 一定比 finalize 安全吗？** 它是更可控的替代，但仍依赖 GC/Cleaner 线程；最关键资源仍应显式 close。

---

## 第 13 章 GC 基础、收集器版图与 CMS（pdai E）

### 13.1 可达性分析、GC Roots 与引用处理

HotSpot 不采用引用计数，而是从 GC Roots 出发做可达性分析。以 G1 为例，根扫描分 Java 根和 VM 根：

```cpp
// src/hotspot/share/gc/g1/g1RootProcessor.cpp:56-64（节选）
void G1RootProcessor::evacuate_roots(G1ParScanThreadState* pss, uint worker_id) {
    ...
    G1EvacuationRootClosures* closures = pss->closures();
    process_java_roots(closures, phase_times, worker_id);
    process_vm_roots(closures, phase_times, worker_id);
    ...
}
```

对应源码：[g1RootProcessor.cpp:56-75](../src/hotspot/share/gc/g1/g1RootProcessor.cpp#L56-L75)、[g1RootProcessor.cpp:146-167](../src/hotspot/share/gc/g1/g1RootProcessor.cpp#L146-L167)。`process_java_roots` 的注释特别说明：线程栈帧中的 nmethod 是强根，code root remembered set 中的 nmethod 是弱根，后者不参与 marking，因此其引用类可被卸载。

| pdai 的 GC Roots 分类 | 现代 HotSpot 对应 |
|---|---|
| 虚拟机栈中引用的对象 | 各线程栈帧 oop map、`JavaFrameAnchor`；扫描线程根 |
| 本地方法栈/JNI 引用的对象 | JNI handle、handles、JNI global/weak refs |
| 方法区类静态属性引用的对象 | `Class` 镜像静态字段、`Klass` 元数据中的 oop 引用 |
| 方法区常量引用的对象 | 运行时常量池中的已解析引用（Universe/StringTable 等） |
| 补充 | 同步锁对象（Monitor）、JVM 内部引用、类加载器、CodeCache/nmethod 内嵌 oop、JVMTI/JFR 根等 |

引用类型和 `ReferenceProcessor` 的源码处理已在 12.2 展开：强引用保活；软引用按 `ReferencePolicy` 清除；弱引用下次 GC 清除；虚引用入队做清理通知。`ReferenceProcessor::process_discovered_references` 的阶段顺序见 [referenceProcessor.cpp:180-223](../src/hotspot/share/gc/shared/referenceProcessor.cpp#L180-L223)。

### 13.2 对象分配与晋升策略：哪些 pdai 结论仍成立

| pdai 结论 | JDK 26 源码核验 |
|---|---|
| 对象优先在 Eden 分配；TLAB 在 Eden 中 | 成立。`UseTLAB=true`，TLAB 分配见 Q1 |
| 长期存活对象达到 `MaxTenuringThreshold` 晋升 | 成立但有动态调整；`MaxTenuringThreshold` 默认 15，见 [gc_globals.hpp:506-509](../src/hotspot/share/gc/shared/gc_globals.hpp#L506-L509) |
| Survivor 中同龄对象总和超过 Survivor 空间一半时，≥ 该年龄对象直接晋升 | 源码依据：`AgeTable::compute_tenuring_threshold(desired_survivor_size)` 累加各年龄对象大小，超过目标 survivor 大小则取该年龄为阈值，见 [ageTable.cpp:88-112](../src/hotspot/share/gc/shared/ageTable.cpp#L88-L112) |
| 大对象通过 `-XX:PretenureSizeThreshold` 直接进老年代 | **JDK 26 已 obsolete**，见 [arguments.cpp:573-574](../src/hotspot/share/runtime/arguments.cpp#L573-L574)。G1 下超大对象按 humongous 处理：`is_humongous` 判定为 `word_size > region_size/2`，见 [g1CollectedHeap.hpp:1197-1210](../src/hotspot/share/gc/g1/g1CollectedHeap.hpp#L1197-L1210)；humongous 对象直接占老年代 region（StartsHumongous/ContinuesHumongous），见 [g1HeapRegion.hpp:62-67](../src/hotspot/share/gc/g1/g1HeapRegion.hpp#L62-L67) |
| 空间分配担保失败触发 Full GC | 这是 Serial/Parallel 时代的说法；当前 G1 用 region 分配 + evacuation failure 后转入 Full GC，`G1CollectedHeap::do_full_collection` 走 `G1FullCollector`，见 [g1CollectedHeap.cpp:891-903](../src/hotspot/share/gc/g1/g1CollectedHeap.cpp#L891-L903) |
| `System.gc()` 只是建议 | 成立。`System.gc()` 调 `Runtime.getRuntime().gc()`，见 [System.java:1569-1571](../src/java.base/share/classes/java/lang/System.java#L1569-L1571)；HotSpot `JVM_GC` 在 `DisableExplicitGC` 时直接忽略，否则 `Universe::heap()->collect(GCCause::_java_lang_system_gc)`，见 [jvm.cpp:436-443](../src/hotspot/share/prims/jvm.cpp#L436-L443) |
| 自适应策略 | `UseAdaptiveSizePolicy` 默认 true，见 [gc_globals.hpp:304-305](../src/hotspot/share/gc/shared/gc_globals.hpp#L304-L305)；但主要适用于 Parallel/Serial 等分代收集器，G1/ZGC 有各自策略 |

### 13.3 JDK 26 的收集器版图与算法

```cpp
// src/hotspot/share/gc/shared/gcConfig.cpp:69-74（节选）
EPSILONGC_ONLY_ARG(IncludedGC(UseEpsilonGC,       CollectedHeap::Epsilon,   epsilonArguments,   "epsilon gc"))
     G1GC_ONLY_ARG(IncludedGC(UseG1GC,            CollectedHeap::G1,        g1Arguments,        "g1 gc"))
PARALLELGC_ONLY_ARG(IncludedGC(UseParallelGC,     CollectedHeap::Parallel,  parallelArguments,  "parallel gc"))
  SERIALGC_ONLY_ARG(IncludedGC(UseSerialGC,       CollectedHeap::Serial,    serialArguments,    "serial gc"))
SHENANDOAHGC_ONLY_ARG(IncludedGC(UseShenandoahGC, CollectedHeap::Shenandoah, shenandoahArguments, "shenandoah gc"))
         ZGC_ONLY_ARG(IncludedGC(UseZGC,          CollectedHeap::Z,         zArguments,         "z gc"))
```

对应源码：[gcConfig.cpp:69-74](../src/hotspot/share/gc/shared/gcConfig.cpp#L69-L74)。默认选择：server 级机器优先 G1，否则 Serial，见 [gcConfig.cpp:98-109](../src/hotspot/share/gc/shared/gcConfig.cpp#L98-L109)。

```mermaid
flowchart TD
    A["选择收集器"] --> B{"是否指定 -XX:+Use...GC"}
    B -- "Server 机器且未指定" --> G1["G1（默认，分代 + region）"]
    B -- "Client/资源受限且未指定" --> SERIAL["Serial（新生代复制 + 老年代标记整理）"]
    B -- "显式 Parallel" --> PAR["Parallel（吞吐优先，ParallelScavenge + ParallelCompact）"]
    B -- "显式 ZGC" --> ZGC["ZGC（分代，并发标记/转移，低停顿）"]
    B -- "显式 Shenandoah" --> SH["Shenandoah（并发压缩）"]
    B -- "显式 Epsilon" --> EPS["Epsilon（不做回收，仅分配测试）"]
    B -- "显式 Serial" --> SERIAL
    G1 --> G1C["Young / Mixed 疏散 + Full 标记整理"]
    ZGC --> ZC["Young / Major，有色指针 + load barrier"]
```

| 收集器 | 堆实现类（源码） | 定位 | JDK 26 状态 |
|---|---|---|---|
| Serial | [serialHeap.hpp](../src/hotspot/share/gc/serial/serialHeap.hpp) | 单线程、小堆/客户端 | 保留 |
| Parallel | [parallelScavengeHeap.hpp](../src/hotspot/share/gc/parallel/parallelScavengeHeap.hpp) | 多线程吞吐优先 | 保留；`ParallelOld` 已并入 Parallel 实现，不再作为独立组合选择 |
| G1 | [g1CollectedHeap.hpp:148](../src/hotspot/share/gc/g1/g1CollectedHeap.hpp#L148) | 平衡吞吐与可控暂停，默认收集器 | 保留 |
| ZGC | [zCollectedHeap.hpp](../src/hotspot/share/gc/z/zCollectedHeap.hpp) | 大堆、超低停顿 | 保留，当前为分代 ZGC |
| Shenandoah | [shenandoahHeap.hpp:128](../src/hotspot/share/gc/shenandoah/shenandoahHeap.hpp#L128) | 并发压缩、低停顿 | 保留 |
| Epsilon | [epsilonHeap.hpp:36](../src/hotspot/share/gc/epsilon/epsilonHeap.hpp#L36) | no-op GC，短生命周期/性能测试 | 保留（experimental） |
| CMS / ParNew / Serial Old / ParNew | 无当前实现 | 老年代并发标记清除 / 新生代并行复制 | **已移除**：CMS 在 JDK 9 弃用、JDK 14 删除（JEP 363），ParNew 随之退出 |

GC 算法抽象与收集器的对应：

- 标记-清除：CMS 历史实现；G1 的并发标记阶段是标记，但回收采用 evacuation/压缩而非简单 sweep。
- 标记-整理：G1 Full GC（`G1FullCollector`）、Parallel Old（`ParallelCompact`）、Serial Old 等。
- 复制：Serial/Parallel/G1/ZGC/Shenandoah 的 young evacuation 都基于复制/转移；G1 按 region 复制到空闲 region；ZGC 并发 relocate 到新 page。
- 分代：Serial/Parallel/G1/ZGC 当前都具备分代语义（G1 逻辑分代、region 复用；ZGC young/old 两代）。

### 13.4 Minor / Major / Mixed / Full 的现代含义

| 术语 | 现代含义（按收集器） |
|---|---|
| Young GC / Minor GC | Serial/Parallel/G1/ZGC 的新生代回收；G1 为 STW evacuation；ZGC 大部分并发 |
| Major GC | ZGC 的老年代回收（或与 young 一并的 major collection）；CMS 时代指老年代收集，已不适用 |
| Mixed GC | G1 特有：young regions + 部分收益高的 old regions（CSet） |
| Full GC | 整堆回收：G1 为 `G1FullCollector`（标记-整理式压缩）；Serial/Parallel 也有 full collection；ZGC 的 full 语义由 major collection 承担 |
| System.gc() | 触发 `GCCause::_java_lang_system_gc`；G1 下 `ExplicitGCInvokesConcurrent` 控制是否并发处理，见 [g1CollectedHeap.cpp:1705-1707](../src/hotspot/share/gc/g1/g1CollectedHeap.cpp#L1705-L1707) |

### 13.5 CMS 为什么被删，以及 pdai CMS 九类场景的现代解法

pdai 的 CMS 文章基于 JDK 8 的 `ParNew + CMS`，很多参数与结论已不适用于 JDK 26：

- CMS 四阶段（初始标记、并发标记、重新标记、并发清除）+ 浮动垃圾 + Concurrent Mode Failure + 碎片导致的 Full GC，这些是理解并发标记代价的好教材。
- 但 **JDK 9 弃用 CMS，JDK 14 正式移除（JEP 363）**；当前 `gcConfig.cpp` 的收集器集合里已无 CMS/ParNew，见 [gcConfig.cpp:69-74](../src/hotspot/share/gc/shared/gcConfig.cpp#L69-L74)。`CMS*` 参数、`UseConcMarkSweepGC`、`UseParNewGC` 不再可用，面试时不要再给出“生产配 CMS”的现代建议。
- 现代默认 G1 / 低延迟 ZGC 吸收了 CMS 的并发标记思想，同时用 region + evacuation 解决碎片问题，用 SATB/TAMS/RSet 解决并发标记与跨区引用。

| pdai CMS 场景 | 当时根因 | JDK 26 下的对应问题与处理 |
|---|---|---|
| 1. `Xms != Xmx` 空间震荡 | 堆反复扩缩容、GC 频率波动 | 仍成立：生产常设 `-Xms == -Xmx`；`InitialHeapSize`/`MaxHeapSize` 见 [gc_globals.hpp:458-462](../src/hotspot/share/gc/shared/gc_globals.hpp#L458-L462) |
| 2. 显式 GC 去与留 | `System.gc()` 触发 Full GC；禁用它又影响 DirectByteBuffer 清理 | 用 `-XX:+DisableExplicitGC` 阻断显式 GC；需要并发处理时看 `ExplicitGCInvokesConcurrent`（G1 支持，见 [g1CollectedHeap.cpp:1705-1707](../src/hotspot/share/gc/g1/g1CollectedHeap.cpp#L1705-L1707)）；根本方案是管理好 DirectBuffer/Cleaner |
| 3. Metaspace OOM | ClassLoader 持有多份动态生成的类；Orika/CGLIB/Groovy/反射 | 仍成立：用 `jcmd <pid> VM.metaspace`、`VM.classloader_stats`、`GC.class_histogram`、heap dump 检查 ClassLoader 引用链；参数见 11.2 |
| 4. 过早晋升 | Eden 太小、分配速率高、动态年龄阈值过低 | 仍成立：观察 Young GC 后存活对象和晋升大小；`AgeTable::compute_tenuring_threshold` 按目标 survivor 空间动态调整阈值（[ageTable.cpp:88-112](../src/hotspot/share/gc/shared/ageTable.cpp#L88-L112)） |
| 5. Old GC 频繁 | 老年代阈值过低、内存泄漏、高分配率 | G1 看 IHOP/Mixed GC 次数/老年代占用；`G1UseAdaptiveIHOP` 默认 true（[g1_globals.hpp:101-105](../src/hotspot/share/gc/g1/g1_globals.hpp#L101-L105)），`InitiatingHeapOccupancyPercent` 默认 45（[gc_globals.hpp:214-216](../src/hotspot/share/gc/shared/gc_globals.hpp#L214-L216)） |
| 6. 单次 Old GC 耗时长 | Reference 处理、symbol/class unloading、remark 扫描 | G1 看 Remark/Cleanup/Reference 处理日志（`-Xlog:gc+ref=debug`）；`ParallelRefProcEnabled` 在多核时对 G1/Parallel 默认为 true，见 [g1Arguments.cpp:231-232](../src/hotspot/share/gc/g1/g1Arguments.cpp#L231-L232) |
| 7. 内存碎片 / 收集器退化 | CMS 标记-清除不压缩 → Promotion Failed / Concurrent Mode Failure → 退化 Serial Old Full GC | 现代 G1 用 evacuation 避免碎片；若 evacuation 失败转 `G1FullCollector`（[g1CollectedHeap.cpp:891-903](../src/hotspot/share/gc/g1/g1CollectedHeap.cpp#L891-L903)）；ZGC 并发 relocate 直接避免碎片 |
| 8. 堆外内存 OOM | Unsafe/DirectByteBuffer/JNI native 未释放 | 仍成立，见 15.2：NMT、pmap、gperftools、strace、JFR |
| 9. JNI 临界区引发 GC 问题 | `GetPrimitiveArrayCritical` 等阻止 GC 进入 | `GCLocker` 仍存在，见 [gcLocker.hpp:32-44](../src/hotspot/share/gc/shared/gcLocker.hpp#L32-L44)；缩短 JNI 临界区，避免在临界区阻塞/分配 |

### 13.6 本章快问快答

1. **JVM 为什么不用引用计数？** 循环引用无法回收，且每次赋值都要维护计数；HotSpot 采用可达性分析 + GC Roots。
2. **GC Roots 只有栈和静态变量吗？** 还有 JNI handle、同步 Monitor、ClassLoader、CodeCache/nmethod、JFR/JVMTI 引用等。
3. **G1 的 GC Roots 扫描入口？** `G1RootProcessor::evacuate_roots` → `process_java_roots` + `process_vm_roots`，见 [g1RootProcessor.cpp:56-64](../src/hotspot/share/gc/g1/g1RootProcessor.cpp#L56-L64)。
4. **老对象晋升一定等到年龄 15 吗？** 不一定；`AgeTable::compute_tenuring_threshold` 按 Survivor 空间动态调整；`MaxTenuringThreshold` 默认 15。
5. **`PretenureSizeThreshold` 还能用吗？** JDK 26 已 obsolete；G1 用 region 一半的 humongous 规则。
6. **CMS 现在能开启吗？** 不能；JDK 14 已移除，当前可用集合见 [gcConfig.cpp:69-74](../src/hotspot/share/gc/shared/gcConfig.cpp#L69-L74)。
7. **G1 的 Full GC 用什么算法？** `G1FullCollector`，标记-整理式全堆压缩，见 [g1CollectedHeap.cpp:891-903](../src/hotspot/share/gc/g1/g1CollectedHeap.cpp#L891-L903)。
8. **G1 Mixed GC 收集什么？** Young regions + 部分高收益 old regions；CSet 由 `G1CollectionSet` 管理，见 [g1CollectionSet.hpp:189-213](../src/hotspot/share/gc/g1/g1CollectionSet.hpp#L189-L213)。
9. **Parallel 与 G1 的默认关系？** server 机器未指定时默认 G1；Parallel 需显式 `-XX:+UseParallelGC` 或未编入 G1 时兜底，见 [gcConfig.cpp:98-109](../src/hotspot/share/gc/shared/gcConfig.cpp#L98-L109)。
10. **Epsilon 适用生产吗？** 只在明确不需要回收、且能接受 OOM 的短生命周期/性能测试场景使用。

---

## 第 14 章 G1 / ZGC 进阶与调优参数（pdai E）

### 14.1 G1 深入：Region、CSet、并发周期与退化

#### 1）G1 关键对象与源码分工

| 组件 | 源码 | 职责 |
|---|---|---|
| 堆与 region | [g1CollectedHeap.hpp:148](../src/hotspot/share/gc/g1/g1CollectedHeap.hpp#L148)、[g1HeapRegion.hpp](../src/hotspot/share/gc/g1/g1HeapRegion.hpp) | 管理 region、humongous、TLAB 外分配、full GC 调度 |
| Collection Set | [g1CollectionSet.hpp:133-213](../src/hotspot/share/gc/g1/g1CollectionSet.hpp#L133-L213) | `add_eden_region`、`add_survivor_regions`、`add_old_region`；按暂停目标 finalize young/old 部分 |
| 策略与预测 | [g1Policy.hpp:58](../src/hotspot/share/gc/g1/g1Policy.hpp#L58) | 年轻代 sizing、暂停预测、IHOP 选择、tenuring threshold 计算（见 [g1Policy.cpp:1221](../src/hotspot/share/gc/g1/g1Policy.cpp#L1221)） |
| Young/Mixed 收集 | [g1YoungCollector.hpp:56](../src/hotspot/share/gc/g1/g1YoungCollector.hpp#L56) | 根扫描、RSet merge、evacuation、可选 old region 疏散 |
| Full GC | [g1FullCollector.hpp:74](../src/hotspot/share/gc/g1/g1FullCollector.hpp#L74) | 整堆标记-整理压缩，作为 evacuation failure 等兜底 |
| 并发标记 | [g1ConcurrentMark.cpp](../src/hotspot/share/gc/g1/g1ConcurrentMark.cpp) | SATB 消费、并发标记、remark、cleanup、TAMS/bitmap |

#### 2）G1 一轮 Mixed/Young 收集的源码阶段

1. **选 CSet**：`G1CollectionSet::finalize_young_part` 按 `MaxGCPauseMillis` 选 young regions；`finalize_old_part` 在剩余时间预算内加入 old regions，见 [g1CollectionSet.hpp:205-216](../src/hotspot/share/gc/g1/g1CollectionSet.hpp#L205-L216)。
2. **根扫描与 RSet merge**：`G1YoungCollector::evacuate_initial_collection_set` 先 `rem_set()->merge_heap_roots(true)`，见 [g1YoungCollector.cpp:790-795](../src/hotspot/share/gc/g1/g1YoungCollector.cpp#L790-L795)。
3. **疏散存活对象**：`evacuate_live_objects` 把存活对象复制到新 region（`ObjCopy`），见 [g1YoungCollector.cpp:669-766](../src/hotspot/share/gc/g1/g1YoungCollector.cpp#L669-L766)。
4. **可选 old regions**：若还有暂停预算且存在 optional regions，继续 `evacuate_optional_collection_set`，见 [g1YoungCollector.cpp:860-882](../src/hotspot/share/gc/g1/g1YoungCollector.cpp#L860-L882)。
5. **失败退化**：若 evacuation 失败，`evacuation_failed()` / `evacuation_alloc_failed()` 标记，见 [g1YoungCollector.cpp:1108-1120](../src/hotspot/share/gc/g1/g1YoungCollector.cpp#L1108-L1120)；随后走 Full GC 的 `G1FullCollector` 兜底。

#### 3）humongous 与 `PretenureSizeThreshold` 的替代

```cpp
// src/hotspot/share/gc/g1/g1CollectedHeap.hpp:1197-1210（节选）
static bool is_humongous(size_t word_size) {
    return word_size > _humongous_object_threshold_in_words;
}
static size_t humongous_threshold_for(size_t region_size) {
    return (region_size / 2);
}
```

对应源码：[g1CollectedHeap.hpp:1197-1210](../src/hotspot/share/gc/g1/g1CollectedHeap.hpp#L1197-L1210)。humongous 对象占一个或多个连续 region，首 region 为 `StartsHumongous`，后续为 `ContinuesHumongous`，见 [g1HeapRegion.hpp:62-67](../src/hotspot/share/gc/g1/g1HeapRegion.hpp#L62-L67)。因此 G1 调优不再使用 `PretenureSizeThreshold`（已 obsolete），而应控制对象尺寸与 `G1HeapRegionSize`。

### 14.2 ZGC 深入：分代、触发与停顿来源

#### 1）当前 ZGC 是分代实现

`zGeneration.hpp` 定义了基类 `ZGeneration` 以及 `ZGenerationYoung`、`ZGenerationOld`，见 [zGeneration.hpp:43-50](../src/hotspot/share/gc/z/zGeneration.hpp#L43-L50)、[zGeneration.hpp:188-267](../src/hotspot/share/gc/z/zGeneration.hpp#L188-L267)。有色指针同时编码 young/old 的 mark/remap/remember 位，见 [zAddress.hpp:48-128](../src/hotspot/share/gc/z/zAddress.hpp#L48-L128) 与 Q4。

#### 2）ZGC 什么时候触发 GC

`ZDirector` 用一组规则决定何时启动 minor/major 回收，源码中可直接看到：

- Minor timer / major timer：按 `ZCollectionIntervalMinor` / `ZCollectionIntervalMajor` 定时触发；
- Allocation rate：按分配速率预测（动态/静态 worker 版本，带 `ZAllocationSpikeTolerance` 容忍度）；
- High usage：空闲空间过低时触发；
- Warmup：预热期按比例逐步提高触发阈值；
- 大对象/主动/外部触发等。

见 [zDirector.cpp:84-94](../src/hotspot/share/gc/z/zDirector.cpp#L84-L94)、[zDirector.cpp:147-215](../src/hotspot/share/gc/z/zDirector.cpp#L147-L215)、[zDirector.cpp:385-417](../src/hotspot/share/gc/z/zDirector.cpp#L385-L417)。调优目标不是“定时 GC”，而是**避免 allocation stall**：当分配速度超过 GC 回收速度，线程会被迫阻塞等待空闲 page，这种停顿可能远大于正常 GC 暂停。

#### 3）ZGC 常见停顿点

| 停顿点 | 说明 |
|---|---|
| Pause Mark Start / Pause Mark End | 初始标记、最终标记的同步点 |
| Pause Relocate Start | 转移开始前的阶段切换 |
| Root 处理（如 `Pause Roots ClassLoaderDataGraph`、`Pause Roots CodeCache`） | 根集合大小直接影响停顿；pdai 的两个案例分别来自大量 ClassLoader 和大量 JIT 方法 |
| Allocation Stall | 分配速度压过回收速度，线程等待空闲 page，往往是最大毛刺来源 |
| Safepoint / 诊断操作 | `jstack`、`jmap`、heap dump 等也会进入 safepoint |

#### 4）ZGC 关键参数（JDK 26 源码默认值）

| 参数 | 默认值 | 说明 |
|---|---|---|
| `ZAllocationSpikeTolerance` | 2.0 | 分配速率预测容忍度，越大越早触发，见 [z_globals.hpp:37-40](../src/hotspot/share/gc/z/z_globals.hpp#L37-L40) |
| `ZFragmentationLimit` | 5.0 | page 碎片率上限，影响回收收益，见 [z_globals.hpp:40-42](../src/hotspot/share/gc/z/z_globals.hpp#L40-L42) |
| `ZCollectionInterval` | 0 | 0 表示关闭；当前是 `ZCollectionIntervalMajor` 的兼容别名，见 [z_globals.hpp:44-46](../src/hotspot/share/gc/z/z_globals.hpp#L44-L46) |
| `ZCollectionIntervalMinor` / `ZCollectionIntervalMajor` | -1 | -1 表示禁用，按秒触发 minor/major，见 [z_globals.hpp:62-67](../src/hotspot/share/gc/z/z_globals.hpp#L62-L67) |
| `ZProactive` | true | 主动回收，防分配突增，见 [z_globals.hpp:48-51](../src/hotspot/share/gc/z/z_globals.hpp#L48-L51) |
| `ZUncommitDelay` | 300 秒 | 内存归还延迟，见 [z_globals.hpp:54-58](../src/hotspot/share/gc/z/z_globals.hpp#L54-L58) |
| `ZYoungGCThreads` / `ZOldGCThreads` | 0（ergonomic） | 分代线程数，见 [z_globals.hpp:93-98](../src/hotspot/share/gc/z/z_globals.hpp#L93-L98)；最终受 `ConcGCThreads` 约束，见 [zArguments.cpp:86-117](../src/hotspot/share/gc/z/zArguments.cpp#L86-L117) |
| `UseZGC` | product 标志，直接 `-XX:+UseZGC` | 不再需要 `UnlockExperimentalVMOptions`，见 [gc_globals.hpp:118-119](../src/hotspot/share/gc/shared/gc_globals.hpp#L118-L119) |

### 14.3 调优参数现代速查表

| 目的 | 参数 | JDK 26 说明 / 源码 |
|---|---|---|
| 初始/最大堆 | `-Xms` / `-Xmx` | 映射 `InitialHeapSize` / `MaxHeapSize`，见 [gc_globals.hpp:458-463](../src/hotspot/share/gc/shared/gc_globals.hpp#L458-L463)；生产常设相等 |
| 线程栈 | `-Xss` | 解析后赋给 `ThreadStackSize`，见 [arguments.cpp:2093-2104](../src/hotspot/share/runtime/arguments.cpp#L2093-L2104)；越小可建线程越多，但调用深度受限 |
| Metaspace | `-XX:MetaspaceSize` / `-XX:MaxMetaspaceSize` | 默认约 21 MB / 无上限，见 [globals.hpp:1388-1396](../src/hotspot/share/runtime/globals.hpp#L1388-L1396) |
| 压缩类空间 | `-XX:CompressedClassSpaceSize` | 默认 1 GB，见 [globals.hpp:1400-1402](../src/hotspot/share/runtime/globals.hpp#L1400-L1402) |
| DirectBuffer 上限 | `-XX:MaxDirectMemorySize` | 默认 0 表示由 VM 按策略决定，见 [globals.hpp:1687-1691](../src/hotspot/share/runtime/globals.hpp#L1687-L1691)、[VM.java:138-150](../src/java.base/share/classes/jdk/internal/misc/VM.java#L138-L150) |
| 最大晋升年龄 | `-XX:MaxTenuringThreshold` | 默认 15，见 [gc_globals.hpp:506-509](../src/hotspot/share/gc/shared/gc_globals.hpp#L506-L509) |
| G1 暂停目标 | `-XX:MaxGCPauseMillis` | G1 默认 200 ms，见 [g1Arguments.cpp:219-221](../src/hotspot/share/gc/g1/g1Arguments.cpp#L219-L221) |
| G1 region 大小 | `-XX:G1HeapRegionSize` | 默认 0（ergonomic），见 [g1_globals.hpp:251-254](../src/hotspot/share/gc/g1/g1_globals.hpp#L251-L254) |
| G1 年轻代比例 | `-XX:G1NewSizePercent` / `-XX:G1MaxNewSizePercent` | 默认 5% / 60%（experimental），见 [g1_globals.hpp:261-271](../src/hotspot/share/gc/g1/g1_globals.hpp#L261-L271) |
| G1 Mixed 阈值 | `G1MixedGCLiveThresholdPercent` / `G1OldCSetRegionThresholdPercent` / `G1HeapWastePercent` / `G1MixedGCCountTarget` | 默认 85 / 10 / 5 / 8，见 [g1_globals.hpp:273-305](../src/hotspot/share/gc/g1/g1_globals.hpp#L273-L305) |
| G1 预留空间 | `G1ReservePercent` | 默认 10，见 [g1_globals.hpp:246-249](../src/hotspot/share/gc/g1/g1_globals.hpp#L246-L249) |
| G1 IHOP | `InitiatingHeapOccupancyPercent` / `G1UseAdaptiveIHOP` | 默认 45 / true，见 [gc_globals.hpp:214-216](../src/hotspot/share/gc/shared/gc_globals.hpp#L214-L216)、[g1_globals.hpp:101-105](../src/hotspot/share/gc/g1/g1_globals.hpp#L101-L105) |
| GC 日志 | `-Xlog:gc*` | `PrintGCDetails`、`-Xloggc` 已 deprecated，见 9.3 |
| 显式 GC | `-XX:+DisableExplicitGC` | `JVM_GC` 中直接忽略 `System.gc()`，见 [jvm.cpp:436-443](../src/hotspot/share/prims/jvm.cpp#L436-L443) |

**参数使用顺序建议**：先定延迟/吞吐目标与堆上限（`Xms=Xmx`、容器感知），再选收集器（默认 G1，超大堆低停顿选 ZGC），再调暂停目标/JIT/线程栈，最后才考虑 experimental 参数；一次只改一个变量并保留 `-Xlog:gc*:file=...:time,uptime,level,tags:filecount=5,filesize=50m` 证据。

### 14.4 本章快问快答

1. **G1 默认 `MaxGCPauseMillis` 是多少？** 200 ms，见 [g1Arguments.cpp:219-221](../src/hotspot/share/gc/g1/g1Arguments.cpp#L219-L221)。
2. **G1 的 region 大小怎么定？** 默认 ergonomic：约 `maxHeap / 2048` 取 2 的幂并 clamp 到 1–32 MB，上限 512 MB，见 Q3。
3. **G1 什么对象算 humongous？** 大于 region/2，见 [g1CollectedHeap.hpp:1197-1210](../src/hotspot/share/gc/g1/g1CollectedHeap.hpp#L1197-L1210)。
4. **G1 的 CSet 由谁构建？** `G1CollectionSet`，按 `MaxGCPauseMillis` 决策 young/old 部分，见 [g1CollectionSet.hpp:189-213](../src/hotspot/share/gc/g1/g1CollectionSet.hpp#L189-L213)。
5. **G1 evacuation failure 后怎么办？** 转 Full GC；`do_full_collection` 调 `G1FullCollector`，见 [g1CollectedHeap.cpp:891-903](../src/hotspot/share/gc/g1/g1CollectedHeap.cpp#L891-L903)。
6. **ZGC 现在还要 `UnlockExperimentalVMOptions` 吗？** 不需要，`UseZGC` 已是 product 标志。
7. **ZGC 的 `ZCollectionInterval` 现在是什么？** `ZCollectionIntervalMajor` 的兼容别名，默认 0（关闭），见 [z_globals.hpp:44-46](../src/hotspot/share/gc/z/z_globals.hpp#L44-L46)。
8. **ZGC 什么时候最容易出现长毛刺？** Allocation Stall：分配速度超过回收速度，线程等待空闲 page；调优核心是避免它。
9. **ZGC 为什么吞吐可能低于 G1？** 读屏障增加每次引用读取的开销，且不支持压缩 oops（引用占 8 字节）。
10. **`-XX:+PrintGCDetails` 还能用吗？** 能用但 deprecated，应换 `-Xlog:gc*`，见 9.3。

---

## 第 15 章 线上排错：OOM、堆外内存、线程 Dump 与工具（pdai F）

### 15.1 堆 OOM、Metaspace OOM 与 Heap Dump

#### 1）OOM 消息从哪里来

HotSpot 在启动时预分配一组常用 OOM 对象和消息，避免 OOM 时再分配失败：

```cpp
// src/hotspot/share/memory/universe.cpp:796-817（节选）
msg = create_from_str("Java heap space", ...);
msg = create_from_str("C heap space", ...);
msg = create_from_str("Metaspace", ...);
msg = create_from_str("Compressed class space", ...);
msg = create_from_str("Requested array size exceeds VM limit", ...);
msg = create_from_str("GC overhead limit exceeded", ...);
msg = create_from_str("Java heap space: failed reallocation of scalar replaced objects", ...);
```

对应源码：[universe.cpp:790-817](../src/hotspot/share/memory/universe.cpp#L790-L817)。不同 OOM 的触发路径：

| OOM 消息 | 触发路径 / 源码 | 现代说明 |
|---|---|---|
| `Java heap space` | `MemAllocator::Allocation::check_out_of_memory`，见 [memAllocator.cpp:112-138](../src/hotspot/share/gc/shared/memAllocator.cpp#L112-L138) | 堆无法分配对象（含 TLAB/共享堆分配失败）；先看对象是否真的需要存活，再查引用链/泄漏 |
| `Metaspace` | `Metaspace::allocate` 失败后 `report_java_out_of_memory("Metaspace")`，见 [metaspace.cpp:950-986](../src/hotspot/share/memory/metaspace.cpp#L950-L986) | 通常是类加载器泄漏、动态代理/字节码生成；用 `jcmd VM.metaspace`、`VM.classloader_stats`、heap dump 查 ClassLoader |
| `Compressed class space` | 同上，但分配类型是 `ClassType`，且与 `CompressedClassSpaceSize` 比较，见 [metaspace.cpp:968-981](../src/hotspot/share/memory/metaspace.cpp#L968-L981) | 调大 `CompressedClassSpaceSize` 或排查动态类；不能只调 `MaxMetaspaceSize` |
| `GC overhead limit exceeded` | 标志 `GCTimeLimit=98`、`GCHeapFreeLimit=2`、`GCOverheadLimitThreshold=5`，见 [gc_globals.hpp:360-376](../src/hotspot/share/gc/shared/gc_globals.hpp#L360-L376)；判定在 `ParallelScavengeHeap::check_gc_overhead_limit`，见 [parallelScavengeHeap.cpp:368-386](../src/hotspot/share/gc/parallel/parallelScavengeHeap.cpp#L368-L386) | 当前源码中该检查主要在 Parallel GC；G1 等收集器通常表现为 `Java heap space`；`-XX:-UseGCOverheadLimit` 只是关闭检查，不解决内存不足 |
| `Requested array size exceeds VM limit` | `Universe` 预分配消息，见 [universe.cpp:810-811](../src/hotspot/share/memory/universe.cpp#L810-L811)；`klass.cpp` 中数组分配上报，见 [klass.cpp:936-944](../src/hotspot/share/oops/klass.cpp#L936-L944) | 数组长度接近 int 上限/对象大小超 VM 限制，不是普通堆满 |
| `unable to create native thread` | OS 线程创建失败（`pthread_create`/栈映射），与 `-Xss`、线程数、cgroup pids.max、`ulimit` 相关 | 不是堆问题；查 `ps -eLf`、`/proc/<pid>/limits`、容器 pids limit |

#### 2）`HeapDumpOnOutOfMemoryError` 的实现

```cpp
// src/hotspot/share/utilities/debug.cpp:262-278（节选）
void report_java_out_of_memory(const char* message) {
  static int out_of_memory_reported = 0;
  if (AtomicAccess::cmpxchg(&out_of_memory_reported, 0, 1) == 0) {
    if (HeapDumpOnOutOfMemoryError) {
      tty->print_cr("java.lang.OutOfMemoryError: %s", message);
      HeapDumper::dump_heap_from_oome();
    }
    if (OnOutOfMemoryError && OnOutOfMemoryError[0]) {
      VMError::report_java_out_of_memory(message);
    }
    ...
  }
}
```

对应源码：[debug.cpp:262-284](../src/hotspot/share/utilities/debug.cpp#L262-L284)。关键点：

- 用 `cmpxchg` 保证多线程同时 OOM 时只 dump 一次；
- dump 在 `OnOutOfMemoryError` 命令之前执行，避免外部脚本先杀掉进程；
- 默认文件名 `java_pid<pid>.hprof`（或 `HeapDumpGzipLevel>0` 时 `.hprof.gz`），`HeapDumpPath` 可指定文件或目录，见 [heapDumper.cpp:2748-2765](../src/hotspot/share/services/heapDumper.cpp#L2748-L2765)。
- 手动 dump：`jcmd <pid> GC.heap_dump [-all] [-gz=<1-9>] [-parallel=<n>] [-overwrite] <file>`，`HeapDumpDCmd` 的参数见 [diagnosticCommand.cpp:470-498](../src/hotspot/share/services/diagnosticCommand.cpp#L474-L523)。默认 `-all=false` 时会在 dump 前请求一次 Full GC，以减少不可达对象、方便分析；`-all=true` 跳过这次 Full GC 并同时 dump 不可达对象，见 [diagnosticCommand.cpp:519-523](../src/hotspot/share/services/diagnosticCommand.cpp#L519-L523)。线上需权衡 Full GC 停顿与 dump 体积。

#### 3）MAT 分析路径

1. Histogram：按类看对象数和 shallow size，先定位异常多的类；
2. Dominator Tree：找到“删掉它就能释放大片内存”的对象；
3. Leak Suspects / Top consumers：自动报告大对象/泄漏嫌疑；
4. Path to GC Roots：查看对象为什么存活（静态容器、ThreadLocal、ClassLoader、监听器、缓存等）；
5. 对比多次 dump：看增长最快的类与支配树变化，而不是只看一次快照。

### 15.2 堆外内存：DirectBuffer、NMT、glibc Arena 与 Native 泄漏

#### 1）DirectByteBuffer 的配额与释放

- 配额上限：`-XX:MaxDirectMemorySize`，见 [globals.hpp:1687-1691](../src/hotspot/share/runtime/globals.hpp#L1687-L1691)、[VM.java:138-150](../src/java.base/share/classes/jdk/internal/misc/VM.java#L138-L150)。
- 分配前 `Bits.reserveMemory(size, cap)` 预占配额；失败时会触发 `System.gc()` 尝试清理失效 DirectBuffer，随后指数退避重试（最多 9 次，约 0.5 秒），仍失败才抛 OOM：

```java
// src/java.base/share/classes/java/nio/Bits.java:149-188（节选）
if (RESERVE_GC_EPOCH == cleanedEpoch) {
    RESERVE_GC_EPOCH = Integer.max(0, RESERVE_GC_EPOCH + 1);
    System.gc();
    break;
}
...
for (int sleeps = 0; true; ) {
    if (tryReserveOrClean(size, cap)) {
        return;
    } else if (sleeps < MAX_SLEEPS) { ... } else {
        throw new OutOfMemoryError("Cannot reserve ...");
    }
}
```

对应源码：[Bits.java:94-193](../src/java.base/share/classes/java/nio/Bits.java#L94-L193)。这也解释了：**`-XX:+DisableExplicitGC` 会阻止 `Bits.reserveMemory` 里的 `System.gc()`，可能让 DirectBuffer 在配额临界时更早 OOM。**

- 真正分配：`Direct-X-Buffer` 调 `UNSAFE.allocateMemory(size)`，见 [Direct-X-Buffer.java.template:108-135](../src/java.base/share/classes/java/nio/Direct-X-Buffer.java.template#L108-L135)；释放登记 `BufferCleaner.register(..., new Deallocator(...))`，依赖 Cleaner（PhantomReference）在对象不可达后调用 `freeMemory` 并 `unreserveMemory`。

#### 2）NMT 与 pmap 不一致怎么解释

- 开启 NMT：`-XX:NativeMemoryTracking=summary|detail`，product 默认 `off`，debug 默认 `summary`，见 [globals.hpp:587-588](../src/hotspot/share/runtime/globals.hpp#L587-L588)；查询 `jcmd <pid> VM.native_memory`，命令名见 [nmtDCmd.hpp:36-55](../src/hotspot/share/nmt/nmtDCmd.hpp#L36-L55)，注册见 [diagnosticCommand.cpp:165-171](../src/hotspot/share/services/diagnosticCommand.cpp#L166-L170)。
- NMT 只追踪走 HotSpot 内存分配器的内存：堆、Metaspace、CodeCache、DirectByteBuffer、Unsafe.allocateMemory 等。**第三方 Native 库直接 malloc/mmap 的内存不在 NMT 中**，会出现“RSS 比 NMT committed 大很多”。
- pdai 堆外内存案例的根因链很有代表性：
  1. 堆 4G、RSS 7G；NMT 显示 committed 小于物理内存 → 怀疑 Native；
  2. `pmap` 看到大量 64M 映射 → glibc malloc arena（64 位默认每线程 64M arena）缓存；
  3. `strace` 追 `mmap/brk/munmap` + `gdb dump` + `strings` 发现解压 JAR；
  4. `jstack` 对齐线程 + Btrace 追到 `Inflater`：Spring Boot 旧版 `ZipInflaterInputStream` 未及时释放解压页，依赖 GC/finalize 回收；
  5. 即使 `free` 了，glibc arena 也不一定立即归还 OS，所以 RSS 不降；升级框架/改用 InflaterInputStream 并显式释放后解决。
- 排查工具：`pmap -x <pid>` / `/proc/<pid>/smaps` 看 RSS/PSS 与匿名映射；`strace -f -e trace=mmap,munmap,brk`；`gperftools`/`jemalloc` profiling；`jcmd VM.native_memory detail.diff` 做增量对比。

### 15.3 线程 Dump、死锁与 CPU 高排查

#### 1）工具调用链：jstack/jcmd 都走 Attach

```java
// src/jdk.jcmd/share/classes/sun/tools/jstack/JStack.java:114-130（节选）
vm = VirtualMachine.attach(pid);
InputStream in = ((HotSpotVirtualMachine)vm).remoteDataDump((Object[])args);
PrintStreamPrinter.drainUTF8(in, System.out);
vm.detach();
```

对应源码：[JStack.java:114-130](../src/jdk.jcmd/share/classes/sun/tools/jstack/JStack.java#L114-L130)。`remoteDataDump` 发的是 attach 命令 `threaddump`，见 [HotSpotVirtualMachine.java:286-315](../src/jdk.attach/share/classes/sun/tools/attach/HotSpotVirtualMachine.java#L286-L315)。`jcmd <pid> Thread.print` 则由 HotSpot 的 `ThreadDumpDCmd` 实现，见 [diagnosticCommand.hpp:349-362](../src/hotspot/share/services/diagnosticCommand.hpp#L349-L362)，并在 [diagnosticCommand.cpp:130](../src/hotspot/share/services/diagnosticCommand.cpp#L130) 注册。

**JDK 26 的注意点**：

- `Thread.print` 输出“所有平台线程 + 已挂载虚拟线程”，见 [diagnosticCommand.hpp:357-360](../src/hotspot/share/services/diagnosticCommand.hpp#L357-L360)；
- `jstack -F`、`-m` 在当前版本不再支持（SA 路径已移除），会进入 `checkForUnsupportedOptions` 报错，见 [JStack.java:133-158](../src/jdk.jcmd/share/classes/sun/tools/jstack/JStack.java#L136-L159)；
- `jstack -l` 打印 ownable synchronizers，是排查 `ReentrantLock` 等 JUC 锁的重要依据；
- 多次 dump（间隔 10–20 秒，连续 3 次）对比同一 RUNNABLE/BLOCKED 线程是否卡在同一方法，避免单次快照误判。

#### 2）线程状态与 JVM 线程

`Thread.State` 枚举见 [Thread.java:2305-2363](../src/java.base/share/classes/java/lang/Thread.java#L2305-L2363)：

| 状态 | 含义 | Thread Dump 常见表现 |
|---|---|---|
| RUNNABLE | 可运行/正在运行/等待 I/O（OS 层面阻塞也可能仍显示 RUNNABLE） | 栈顶在业务方法；多次 dump 同一栈顶说明可能热点/死循环/长调用 |
| BLOCKED | 等 `synchronized` Monitor | `waiting to lock <0x...>` / `waiting for monitor entry` |
| WAITING | `Object.wait()`、`Thread.join()`、`LockSupport.park()` | `in Object.wait()` / `parking to wait for ...` |
| TIMED_WAITING | `sleep`、带超时的 wait/join/park | `sleeping`/`parking to wait for ...` |
| NEW / TERMINATED | 未启动 / 已结束 | 生产 dump 中较少见 |

JVM 中几个关键线程：`Attach Listener`、`Signal Dispatcher`、`VM Thread`、`CompilerThread0`、`Reference Handler`、`Finalizer`、`Common-Cleaner`、GC 线程。`ReferenceHandler` 的定义见 [Reference.java:196-200](../src/java.base/share/classes/java/lang/ref/Reference.java#L196-L200)，`FinalizerThread` 见 [Finalizer.java:145-160](../src/java.base/share/classes/java/lang/ref/Finalizer.java#L145-L160)。

#### 3）死锁检测源码

`ThreadMXBean.findDeadlockedThreads()` / `findMonitorDeadlockedThreads()` 声明见 [ThreadMXBean.java:589-631](../src/java.management/share/classes/java/lang/management/ThreadMXBean.java#L589-L631)；管理端 `ThreadImpl` 调 native，见 [ThreadImpl.java:421-435](../src/java.management/share/classes/sun/management/ThreadImpl.java#L421-L435)；native 转 `jmm_interface->FindDeadlocks` / `FindCircularBlockedThreads`，见 [ThreadImpl.c:119-130](../src/java.management/share/native/libmanagement/ThreadImpl.c#L119-L130)。

HotSpot 侧用深度优先搜索找环：

```cpp
// src/hotspot/share/services/threadService.cpp:401-424（节选）
DeadlockCycle* ThreadService::find_deadlocks_at_safepoint(ThreadsList* t_list, bool concurrent_locks) {
    assert(SafepointSynchronize::is_at_safepoint(), "must be at safepoint");
    ...
    // skip virtual and carrier threads
}
```

对应源码：[threadService.cpp:401-430](../src/hotspot/share/services/threadService.cpp#L401-L430)。注意源码注释明确：**死锁检测不覆盖虚拟线程**，会跳过 `is_virtual_or_carrier_thread(jt)` 的线程。`findDeadlockedThreads` 同时检查对象 Monitor 和 `OwnableSynchronizer`（JUC 锁）；`findMonitorDeadlockedThreads` 仅检查对象 Monitor。

#### 4）CPU 高 / 热锁排查步骤

1. `top -Hp <pid>` 找 CPU 最高的线程（十进制 TID）；
2. `printf '%x\n' <tid>` 转十六进制，与 Thread Dump 里的 `nid=0x...` 对齐；
3. `jstack <pid>`（或 `jcmd <pid> Thread.print -l`）多次抓取，看该 `nid` 的栈顶是否始终在同一方法；
4. 栈顶是 GC 线程/Compiler 线程 → 查 GC、JIT 编译；是业务线程 → 查死循环、正则回溯、序列化、锁竞争；
5. 热锁：大量线程在同一 Monitor/ownable synchronizer 上竞争，CPU 上下文切换升高；结合 `top -H`、`vmstat`、`pidstat -w`、`perf top`/JFR。
6. GC 线程持续高 CPU：先看 `-Xlog:gc*` 是否 Full GC 频繁/堆过小/内存泄漏；JIT 编译线程高 CPU 看 `-XX:+PrintCompilation`（诊断标志，注意开销）。

### 15.4 pdai Linux 命令与 JVM 指标映射

pdai 的 Linux 命令页是通用运维命令合集；在 JVM 排错里按“现象 → 命令 → JVM 含义”使用：

| 现象 | 命令 | JVM 解读 |
|---|---|---|
| 哪个 Java 进程 | `jps -lv` / `ps -ef \| grep java` | `jps` 依赖 hsperfdata 与 attach，容器内注意 PID namespace |
| CPU 高 | `top -Hp <pid>` + `printf '%x\n' <tid>` + `jstack`/`jcmd Thread.print` | 线程 TID 与 dump 的 `nid` 对齐；区分 GC/JIT/业务线程 |
| GC 频率/耗时 | `jstat -gcutil <pid> 1000`（或 `jstat -gc`） | E/O/M/YGC/FGC/GCT 趋势；更准确看 `-Xlog:gc*` |
| 堆对象直方图 | `jcmd <pid> GC.class_histogram` / `jmap -histo[:live]` | 哪个类对象数/字节数异常；`:live` 触发一次 Full GC，线上慎用 |
| 堆转储 | `jcmd <pid> GC.heap_dump -gz=1 /tmp/heap.hprof.gz` | 离线 MAT 分析；注意停顿与磁盘空间 |
| 线程栈 | `jcmd <pid> Thread.print -l` | 平台线程 + 挂载虚拟线程；JUC 锁信息看 `-l` |
| 原生内存 | `-XX:NativeMemoryTracking=detail` + `jcmd <pid> VM.native_memory summary/detail.diff` | 对比 class/metaspace/code/GC/Thread 等类别增长 |
| RSS 与堆不符 | `pmap -x <pid>`、`/proc/<pid>/smaps`、`free -m`、`dmesg` | 堆外内存、glibc arena、DirectBuffer、线程栈、CodeCache；`dmesg` 查 OOM Killer |
| 文件/日志 | `tail -F`、`grep -n/-C`、`awk`、`sed` | 跟踪 GC 日志、应用日志、容器日志；`tail -F` 比 `-f` 更抗日志轮转 |
| 网络/连接 | `ss -lntp` / `netstat -antp` | 端口监听、连接状态；配合线程栈判断阻塞 I/O |
| 容器的 CPU/内存限制 | `/sys/fs/cgroup/...`、`jcmd VM.info` | 容器 cgroup 限制会影响 JVM 的人机工程学，见 Linux 层说明 |

### 15.5 工具单、可视化工具与 JDK 26 现状

| 工具 | 本质 | JDK 26 相关源码 / 现状 |
|---|---|---|
| `jps` | 列出 HotSpot Java 进程（读 hsperfdata / attach） | `src/jdk.jcmd/share/classes/sun/tools/jps/Jps.java` |
| `jstat` | 读取 PerfData 统计 GC/类/编译/线程 | `src/jdk.jcmd/share/classes/sun/tools/jstat/JStat.java` |
| `jinfo` | 查/改 VM flag 与系统属性 | 内部走 `vm.executeJCmd("VM.flags")` 等，见 [JInfo.java:168-185](../src/jdk.jcmd/share/classes/sun/tools/jinfo/JInfo.java#L168-L185) |
| `jmap` | 堆直方图、heap dump、classloader stats | `src/jdk.jcmd/share/classes/sun/tools/jmap/JMap.java`；部分走诊断命令实现 |
| `jstack` | 线程栈 | Attach `threaddump`，见 15.3；`-F/-m` 不再支持 |
| `jcmd` | 诊断命令统一入口 | `JCmd.java`；HotSpot 注册大量 DCmd，见 [diagnosticCommand.cpp:93-136](../src/hotspot/share/services/diagnosticCommand.cpp#L93-L136) |
| JFR | 低开销事件式录制（GC、Safepoint、线程、锁、DirectBuffer 等） | `jdk.jfr` 模块，源码 `src/jdk.jfr/share/classes/jdk/jfr/`；生产优先于 BTrace 类字节码插桩 |
| JConsole | JMX 可视化 | `src/jdk.jconsole` 模块；MBean 数据源 |
| VisualVM / JProfiler / MAT | 外部工具 | 不在 OpenJDK 源码树内；MAT 读 heap dump 的 HPROF，JProfiler 基于 JVMTI/agent |
| btrace / Greys / Arthas | 动态字节码增强诊断 | 外部工具，底层用 Instrumentation/ASM/Attach，见 16.4 |
| SA / CLHSDB / `jstack -F/-m` | HotSpot Serviceability Agent | 仍可用于 core 文件分析，但 `jstack` 不再把 SA 选项暴露为 `-F/-m` |

### 15.6 Mermaid 图：线上问题排查决策树

```mermaid
flowchart TD
    A["线上现象"] --> B{"进程还在？"}
    B -- "否" --> DM["dmesg / journalctl 查 OOM Killer、hs_err_pid、core"]
    B -- "是" --> C{"主要症状"}
    C -- "CPU 高" --> CPU["top -Hp + nid 对齐 + 多次 Thread.print；区分 GC/JIT/业务"]
    C -- "RT 高 / 抖动" --> RT["-Xlog:gc* 看 Pause / Reaching safepoint；查 STW、Allocation Stall、锁竞争"]
    C -- "RSS 高但堆不高" --> OFF["NMT summary/detail.diff + pmap/smaps；区分 DirectBuffer、Arena、Native、CodeCache、线程栈"]
    C -- "OOM / 内存泄漏" --> OOM["HeapDumpOnOutOfMemoryError 或 GC.heap_dump → MAT Histogram / Dominator / GC Roots"]
    C -- "线程卡死 / 无响应" --> TD["3 次 Thread.print -l；看 BLOCKED / WAITING / 死锁；ThreadMXBean 验证"]
    CPU --> JFR["JFR / perf / async-profiler 火焰图验证热点"]
    RT --> JFR
    OFF --> JFR
```

### 15.7 本章快问快答

1. **`-XX:+HeapDumpOnOutOfMemoryError` 为什么只 dump 一次？** `report_java_out_of_memory` 用 `cmpxchg` 抢占标志，只有第一个 OOM 线程会 dump，见 [debug.cpp:262-274](../src/hotspot/share/utilities/debug.cpp#L262-L274)。
2. **`GC overhead limit exceeded` 一定是所有收集器都会报吗？** 不是；当前源码主要由 `ParallelScavengeHeap::check_gc_overhead_limit` 实现。
3. **Metaspace OOM 和 Compressed class space OOM 如何区分？** `Metaspace::allocate` 根据 `mdtype` 和 `CompressedClassSpaceSize` 判断 `space_string`，见 [metaspace.cpp:968-981](../src/hotspot/share/memory/metaspace.cpp#L968-L981)。
4. **为什么设置 `-XX:+DisableExplicitGC` 后 DirectBuffer 更容易 OOM？** `Bits.reserveMemory` 会调用 `System.gc()` 触发 Cleaner 清理，禁用后失去这条回收路径，见 [Bits.java:149-155](../src/java.base/share/classes/java/nio/Bits.java#L149-L155)。
5. **NMT 和 RSS 不一致的原因？** NMT 不含第三方 Native 库直接 malloc/mmap、glibc arena 缓存、部分 VM 外内存；`pmap`/`smaps` 看真实映射。
6. **`jstack -F` 还能用吗？** 当前 `jstack` 已不支持 `-F`、`-m`，见 [JStack.java:133-158](../src/jdk.jcmd/share/classes/sun/tools/jstack/JStack.java#L136-L159)。
7. **Thread Dump 里 RUNNABLE 就代表占 CPU 吗？** 不一定；等待 socket/文件 I/O 的线程在 OS 阻塞时也可能显示 RUNNABLE，要结合 `top -H` 和栈。
8. **死锁检测能查到 ReentrantLock 死锁吗？** `findDeadlockedThreads()` 会检查 object monitor + ownable synchronizers；`findMonitorDeadlockedThreads()` 只看 synchronized monitor。
9. **当前死锁检测覆盖虚拟线程吗？** 不覆盖；`ThreadService::find_deadlocks_at_safepoint` 跳过 virtual/carrier 线程，见 [threadService.cpp:401-430](../src/hotspot/share/services/threadService.cpp#L401-L430)。
10. **jmap `-histo:live` 线上能用吗？** 会触发一次 Full GC 和较长停顿，生产要评估影响。注意 `jcmd GC.class_histogram` 默认 `-all=false` 同样会在统计前请求 Full GC（见 [diagnosticCommand.cpp:542-554](../src/hotspot/share/services/diagnosticCommand.cpp#L542-L554)）；`jmap -histo`（不带 `:live`）是另一条实现，不强制 Full GC，适合低峰粗看。
11. **堆 dump 文件为什么很大？** HPROF 保存类、实例、字段、GC Roots 与引用关系；默认文件名 `java_pid<pid>.hprof`，可用 `-gz=1` 压缩，见 [heapDumper.cpp:2748-2765](../src/hotspot/share/services/heapDumper.cpp#L2748-L2765)。注意默认不加 `-all` 会先请求一次 Full GC；加 `-all` 不触发该 Full GC、但 dump 含不可达对象且更大，见 [diagnosticCommand.cpp:519-523](../src/hotspot/share/services/diagnosticCommand.cpp#L519-L523)。
12. **MAT 的 Shallow Heap 与 Retained Heap？** Shallow = 对象自身大小；Retained = 该对象被回收后能连带释放的对象总大小；Dominator Tree 按 Retained 支配关系组织。

---

## 第 16 章 字节码增强、Agent、Attach 与 JDWP（pdai B/F）

### 16.1 Java Agent 的两种入口与字节码转换链路

#### 1）`premain` vs `agentmain`

`java.lang.instrument` 的包文档给出了两种启动方式：

- 启动时：JAR Manifest 指定 `Premain-Class`，类实现 `public static void premain(String agentArgs, Instrumentation inst)`（或单参版本），通过 `-javaagent:agent.jar` 加载，在应用 `main` 之前执行，见 [package-info.java:100-140](../src/java.instrument/share/classes/java/lang/instrument/package-info.java#L100-L140)。
- 运行时：JAR Manifest 指定 `Agent-Class`，类实现 `public static void agentmain(String agentArgs, Instrumentation inst)`，通过 Attach API 动态加载，见 [package-info.java:58-90](../src/java.instrument/share/classes/java/lang/instrument/package-info.java#L58-L90)、[package-info.java:140-182](../src/java.instrument/share/classes/java/lang/instrument/package-info.java#L140-L182)。

#### 2）Transformer 与 retransform 流程

1. Agent 拿到 `Instrumentation` 实例；
2. `addTransformer(transformer, true)` 注册可重转换的 `ClassFileTransformer`；
3. 对需要增强的类调用 `retransformClasses(Class<?>...)`；
4. JVM 将类文件（原始字节或上次 retransform 保存的字节）传给每个 `canRetransform=true` 的 transformer，`transform` 返回新字节数组；
5. JVM 验证转换后的字节码并安装。

`ClassFileTransformer.transform` 新旧两个重载见 [ClassFileTransformer.java:210-260](../src/java.instrument/share/classes/java/lang/instrument/ClassFileTransformer.java#L210-L260)，旧版方法默认委托给新版。`InstrumentationImpl` 对 `retransformClasses`/`redefineClasses` 只做参数检查后转 native，见 [InstrumentationImpl.java:212-248](../src/java.instrument/share/classes/sun/instrument/InstrumentationImpl.java#L212-L248)、[InstrumentationImpl.java:448-452](../src/java.instrument/share/classes/sun/instrument/InstrumentationImpl.java#L448-L452)。

### 16.2 Attach API：如何“注入”正在运行的 JVM

#### 1）客户端

```java
VirtualMachine vm = VirtualMachine.attach(pid);
vm.loadAgent(agentJarPath, options);
vm.detach();
```

`loadAgent` 最终走本地库 `instrument`：

```java
// src/jdk.attach/share/classes/sun/tools/attach/HotSpotVirtualMachine.java:152-168（节选）
public void loadAgent(String agent, String options) ... {
    String args = agent;
    if (options != null) {
        args = args + "=" + options;
    }
    try {
        loadAgentLibrary("instrument", args);
    } ...
}
```

对应源码：[HotSpotVirtualMachine.java:152-168](../src/jdk.attach/share/classes/sun/tools/attach/HotSpotVirtualMachine.java#L152-L168)。`remoteDataDump`/`dumpHeap`/`heapHisto`/`executeJCmd` 等 attach 命令见 [HotSpotVirtualMachine.java:282-315](../src/jdk.attach/share/classes/sun/tools/attach/HotSpotVirtualMachine.java#L282-L315)。

#### 2）Linux Attach 的触发机制

目标 JVM 的 Attach Listener 是懒启动的：客户端在目标进程工作目录或 `/tmp` 创建 `.attach_pid<pid>` 文件，并向目标进程发送 SIGQUIT（或平台对应信号）触发 Attach Listener 初始化；Linux 实现见 [VirtualMachineImpl.java:235-253](../src/jdk.attach/linux/classes/sun/tools/attach/VirtualMachineImpl.java#L235-L253)。Attach Listener 启动后通过本地 socket 接收命令（`load`、`threaddump`、`dumpheap`、`jcmd` 等），见 [attachListener.cpp:586-618](../src/hotspot/share/services/attachListener.cpp#L586-L618)。

### 16.3 JDWP、IDEA 远程调试与 JDI

#### 1）现代启动参数

```bash
# 推荐写法（JDK 26）：监听所有网卡 5005，启动即等待调试器
java -agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005 -jar app.jar
```

JDWP agent 自带的选项说明见 [debugInit.c:818-865](../src/jdk.jdwp.agent/share/native/libjdwp/debugInit.c#L818-L865)：

| 选项 | 含义 |
|---|---|
| `suspend=y|n` | 启动时是否暂停等待 debugger 连接 |
| `transport=dt_socket` | 以 socket 作为传输；实现位于 `src/jdk.jdwp.agent/share/native/libdt_socket/socketTransport.c` |
| `server=y|n` | 目标 JVM 监听（y）还是主动连 debugger（n） |
| `address=<host:port>` | 监听/连接地址；`*:5005` 监听所有接口，`localhost:5005` 仅本机 |
| `allow=<ip-list>` | server 模式下允许的 IP/子网列表 |
| `includevirtualthreads=y|n` | 调试器线程列表是否包含虚拟线程 |
| `timeout=<ms>` | 监听/连接超时 |

pdai 页面里的 `-Xdebug -Xrunjdwp:...` 是旧写法；JDK 26 中 `-Xdebug` 仅打印 deprecated 警告，见 [arguments.cpp:2627-2629](../src/hotspot/share/runtime/arguments.cpp#L2627-L2629)，应使用 `-agentlib:jdwp=...`。

#### 2）JDWP / JDI / JPDA 的关系

- **JVMTI**：JVM 内部的 native 调试/分析接口（HotSpot 提供），是底层能力来源。
- **JDWP**（Java Debug Wire Protocol）：调试器与被调试 JVM 之间的协议，agent 实现在 `src/jdk.jdwp.agent/`，包含命令分发、事件请求、引用/对象/栈帧操作等。
- **JDI**（Java Debug Interface）：Java 层调试 API，IDEA 的 Debugger 等使用 JDI（`jdk.jdi` 模块）通过 JDWP 与目标 JVM 通信。
- **JPDA** = JVMTI + JDWP + JDI，是整套调试体系。

#### 3）远程调试常见坑

1. **监听地址不对**：`address=127.0.0.1:5005` 只监听本机，远程连不上；容器/k8s 需监听 `*:5005` 并做端口映射/NetworkPolicy。
2. **防火墙/安全组**：端口未放通；调试端口等于远程代码执行入口，切勿裸露公网；用跳板机/SSH 隧道/内网隔离，调试完立即关闭。
3. **`suspend=y` 导致服务启动挂起**：远程调试用 `suspend=n`，否则 JVM 启动就停住等连接。
4. **代码不一致**：远程运行的 class 与本地源码/编译产物不一致，断点不生效或行号错位；构建版本、依赖、JDK 版本必须一致。
5. **JDWP 版本/协议**：JDK 9+ 支持 `jdwp` 版本协商，旧 debugger 可能不兼容；`jdb`/IDEA 保持较新版本。
6. **断点停顿影响**：断点会挂起线程甚至所有线程，线上只应读、不应长时间挂起；避免对高频路径/锁内代码下断点。

### 16.4 Arthas、Greys、BTrace 与 IDEA 调试能力的底层对应

| 能力 | 典型命令/工具 | 底层原理（JDK 26 源码对应） |
|---|---|---|
| 查最忙/阻塞线程 | Arthas `thread`、`thread -b`、`thread -n 3` | `ThreadMXBean`、HotSpot `Thread.print`/`jstack`、Attach |
| 看类是否加载/谁加载的 | `sc`、`classloader` | `ClassLoaderDataGraph`、`jcmd VM.classloader_stats`、Instrumentation `getAllLoadedClasses` |
| 反编译线上类 | `jad` | JVMTI `GetBytecodes` / `JvmtiClassFileReconstituter`（retransform 时用来重建原始类文件，见 [jvmtiEnv.cpp:465-480](../src/hotspot/share/prims/jvmtiEnv.cpp#L465-L480)） |
| 看入参/返回值/异常 | `watch` | 字节码插桩（ASM），在方法入口/出口/异常表插入回调；Arthas 用 Spy 类传递数据 |
| 看调用栈/子调用耗时 | `stack`、`trace`、`monitor` | 方法入口/出口插桩 + ThreadLocal 栈帧计时；每 5 秒聚合 |
| 记录调用现场 | `tt -t` | 插桩记录入参、返回、异常到环形缓冲 |
| 线上临时改代码 | `jad` → `mc` → `redefine` | `Instrumentation.redefineClasses` → `VM_RedefineClasses`（见 10.4），不能增删方法/字段 |
| IDEA `Drop Frame` | 回退调用帧 | JDI `ThreadReference.popFrames`（底层对应 JVMTI `PopFrame`），不能回滚已发生的数据库/外部副作用 |
| IDEA `Force Return` | 强制返回 | JDI `StackFrame.forceEarlyReturn*`（JVMTI `ForceEarlyReturn*`），跳过剩余逻辑 |
| IDEA HotSwap | 热替换类 | JDI `VirtualMachine.redefineClasses`，对应 `Instrumentation.redefineClasses` 的同一套 JVMTI 能力 |

**Arthas 风险提示**：

- 所有 `watch/trace/monitor/tt` 都会修改运行中字节码，存在性能开销与栈帧变大的风险，高 QPS 接口应限定类/方法/条件、控制采样并尽快 `reset`/`shutdown`。
- `redefine` 不能改变类结构；修改出错可能让类处于半新半旧状态，生产环境必须先在测试环境验证，保留回滚 class。
- 基于 JDK 内部 API / JVMTI 的工具在不同 JDK 版本上可能失效（例如本稿中 `jstack -F/-m` 已被移除），选型时关注对目标 JDK 的支持。

### 16.5 本章快问快答

1. **`premain` 和 `agentmain` 的区别？** `premain` 随 `-javaagent` 在 `main` 前启动；`agentmain` 通过 Attach API 在运行中的 JVM 动态加载。
2. **Agent JAR 的 Manifest 要写什么？** 启动用 `Premain-Class`，动态用 `Agent-Class`；JDK 9+ 模块化 Agent 还可用 `Launcher-Agent-Class`，见 [package-info.java:55-66](../src/java.instrument/share/classes/java/lang/instrument/package-info.java#L55-L66)。
3. **`loadAgent` 底层加载的是哪个本地库？** `instrument` 库（`loadAgentLibrary("instrument", args)`），见 [HotSpotVirtualMachine.java:156-168](../src/jdk.attach/share/classes/sun/tools/attach/HotSpotVirtualMachine.java#L156-L168)。
4. **Linux 上 Attach 如何唤醒目标 JVM？** 在目标 cwd/tmp 创建 `.attach_pid<pid>`，发送 SIGQUIT，`Attach Listener` 检查到文件后初始化并监听本地 socket，见 [VirtualMachineImpl.java:235-253](../src/jdk.attach/linux/classes/sun/tools/attach/VirtualMachineImpl.java#L235-L253)。
5. **`retransformClasses` 和 `redefineClasses` 怎么选？** 插桩/Agent 用 `retransformClasses`（可重复重放 transformer）；直接替换字节码用 `redefineClasses`。两者都受 JVMTI 结构限制。
6. **JDK 26 远程调试推荐参数？** `-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005`（仅测试/内网，配合防火墙/隧道）。
7. **为什么 IDEA 远程调试断点不中？** 代码版本不一致、监听地址不对、端口/防火墙、类被其他类加载器加载、字节码未带调试信息、断点设置在不可达代码等。
8. **`Drop Frame` 能把数据库操作回滚吗？** 不能；它只回退 JVM 调用帧，已产生的文件/DB/网络副作用无法回滚。
9. **Arthas `trace` 和 JFR 怎么选？** 临时定位具体方法/入参用 Arthas（有字节码增强开销，用完 reset）；长期低开销监控用 JFR/async-profiler。
10. **为什么 `redefine` 后新增的方法没生效？** 规范禁止增删字段/方法；最多改方法体、常量池、属性，见 [jvmti.xml:8070-8077](../src/hotspot/share/prims/jvmti.xml#L8070-L8077)。

---

## 第 17 章 pdai 补全 60 问（总第 101–160 问）

> 本章把 pdai 20 个子页中分散的问答点压缩成 60 条，与附录 A 的 40 条合计 100 条快问快答；需要展开的题均指向对应章节。

### 17.1 B · 字节码、增强与类加载（10 题）

1. **Class 文件魔数是什么？** `0xCAFEBABE`，不是则 `ClassFormatError`，见 10.1。
2. **类文件版本号不兼容抛什么？** `UnsupportedClassVersionError`，由 `verify_class_version` 检查 major 版本，见 10.1。
3. **常量池里有什么？** 字面量 + 符号引用（类/接口、字段、方法、MethodType、MethodHandle、InvokeDynamic 等）；运行时常量池是其在 Metaspace 中的运行时结构，见 11.1。
4. **Code 属性包含什么？** `max_stack`、`max_locals`、`code_length`、字节码、异常表及 LineNumberTable、LocalVariableTable、StackMapTable 等子属性，见 10.1。
5. **StackMapTable 的作用？** major ≥ 50 的 class 用类型检查验证，StackMapTable 提供基本块入口的类型状态，见 10.1。
6. **`try-finally` 是 JVM 指令吗？** 不是；javac 把 finally 复制到正常和异常出口，并用异常表捕获 `any` 保证执行，见 10.1。
7. **为什么 finally 里的 return 会吞异常？** 编译器生成的 finally 路径直接 return，原异常没有继续 `athrow`；工程上禁止在 finally 中 return/throw。
8. **自定义类加载器建议重写哪个方法？** `findClass`，保留 `loadClass` 的缓存、父委派和锁逻辑，见 Q2、10.3。
9. **字节码增强的常见库？** ASM（Core/Tree Visitor API）、Javassist（Java 代码字符串）、CGLIB（基于 ASM）；JDK 26 自带 `java.lang.classfile` API；它们都不在 HotSpot 源码中。
10. **`redefineClasses` 的结构限制？** 只能改方法体、常量池、属性；不能增删改字段/方法、签名、修饰符、继承及部分特殊属性，见 [jvmti.xml:8070-8077](../src/hotspot/share/prims/jvmti.xml#L8070-L8077)。

### 17.2 C · 内存结构与对象模型（10 题）

11. **JVM 运行时数据区有哪些？** PC、Java 栈、本地方法栈（HotSpot 共用 native 栈）、堆、方法区（Metaspace）、运行时常量池、直接内存、CodeCache，见 11.1。
12. **方法区和元空间、永久代的关系？** 方法区是 JVM 规范概念；永久代是 JDK 7 及以前 HotSpot 实现；JDK 8+ HotSpot 用本地内存 Metaspace 实现，并配合 Compressed Class Space。
13. **运行时常量池在堆还是元空间？** `ConstantPool` 是元数据，位于 Metaspace；里面的 `String` 对象可在堆，Interned String 也存放于堆，由 StringTable 索引。
14. **静态字段在堆还是元空间？** 静态字段基址是 `java_mirror()`（堆中的 `Class` 对象），见 [instanceKlass.inline.hpp:41](../src/hotspot/share/oops/instanceKlass.inline.hpp#L41)。
15. **对象头包含什么？** mark word + 类型指针（压缩时 `narrowKlass`）；mark word 保存锁状态、identity hash、GC 分代年龄（分代收集器），见 Q6、11.3。
16. **为什么用压缩 oops？** 32 位引用降低堆占用、改善缓存；HotSpot 用 base + shift 编解码，见 [compressedOops.inline.hpp:62-100](../src/hotspot/share/oops/compressedOops.inline.hpp#L62-L100)；ZGC 强制关闭。
17. **一个栈帧包含什么？** 局部变量表、操作数栈、动态链接（方法引用/运行时常量池）、返回地址、附加信息；HotSpot 的解释器帧实现见 [frame.hpp:278-368](../src/hotspot/share/runtime/frame.hpp#L278-L368)。
18. **`max_stack` 和 `max_locals` 存哪？** 解析后存入 `ConstMethod`，见 [constMethod.hpp:206-207](../src/hotspot/share/oops/constMethod.hpp#L206-L207)。
19. **`StackOverflowError` 和 `OutOfMemoryError` 怎么区分？** 栈深度超限通常 `StackOverflowError`（`-Xss` 太小或递归过深）；无法创建线程/栈映射失败报 `OutOfMemoryError: unable to create native thread`，与 OS/cgroup 限制有关。
20. **DirectBuffer 受 `-Xmx` 限制吗？** 不受；单独受 `-XX:MaxDirectMemorySize`/`VM.maxDirectMemory()` 限制，计入 native 内存，释放依赖 Cleaner 或显式清理，见 15.2。

### 17.3 D · JMM、volatile/lock/final 与引用（10 题）

21. **JMM 和 JVM 内存结构有什么区别？** JVM 内存结构是运行时区域划分；JMM 是并发场景下的可见性/有序性规范（JLS 17.4），与硬件内存无关。
22. **重排序有哪三类？** 编译器优化重排序、指令级并行重排序、内存系统重排序（缓存/写缓冲导致）。
23. **as-if-serial 是什么？** 单线程程序执行结果不能被改变，编译器/处理器可以在不影响单线程语义的前提下重排。
24. **happens-before 的四条基本规则？** 程序次序、监视器锁、volatile、传递性；另有 start/join、interrupt、finalizer 等规则，见 12.1。
25. **顺序一致性的两大特性？** 线程内按程序顺序；所有线程看到单一全局操作顺序且读立即可见。
26. **volatile 保证原子性吗？** 单个 volatile 读写原子（含 64 位 long/double）；但 `count++` 等复合操作不是原子，用原子类/VarHandle。
27. **volatile 在 x86 和 AArch64 上如何实现？** x86 只有 StoreLoad 需要补，写后 `lock addl`；AArch64 通过 `MO_SEQ_CST` + acquire/release/full fence 实现，见 Q7、附录 D。
28. **DCL 不加 volatile 为什么错？** 构造器字段写与引用发布可能重排，其他线程可能看到非空引用但字段未可见；JMM 不保证，不能依赖 x86 巧合。
29. **final 安全发布的条件？** 构造期间 `this` 不逸出且构造正常完成；JVM 在构造器退出处插 release/storestore 屏障，见 Q7。
30. **软/弱/虚引用分别适合什么？** 软引用做内存敏感缓存；弱引用做规范化映射/监听器（GC 即回收）；虚引用配合 `Cleaner` 做资源回收通知。

### 17.4 E · GC 基础、G1、ZGC、CMS（10 题）

31. **HotSpot 的 GC Roots 有哪些？** 线程栈/JNI 栈、Class 镜像静态字段、运行时常量池、JNI handles、Monitor、ClassLoader、CodeCache/nmethod、JFR/JVMTI 引用等，见 13.1。
32. **为什么不用引用计数？** 循环引用无法回收，且引用赋值维护计数有开销；HotSpot 用可达性分析。
33. **标记-清除、标记-整理、复制各适合什么？** 清除快但有碎片；整理无碎片但移动成本高；复制适合存活率低的新生代；G1 用 region 局部复制。
34. **Minor / Major / Mixed / Full GC？** Minor 回收新生代；Mixed 是 G1 回收 young + 部分 old；Major 在现代主要指 ZGC old 回收；Full 为整堆回收，见 13.4。
35. **JDK 26 默认收集器是什么？** server 级机器默认 G1；可选集合为 Serial/Parallel/G1/ZGC/Shenandoah/Epsilon，CMS/ParNew 已删，见 [gcConfig.cpp:69-74](../src/hotspot/share/gc/shared/gcConfig.cpp#L69-L74)。
36. **CMS 为什么被废弃？** 浮动垃圾与 Concurrent Mode Failure、标记-清除碎片、remark 停顿、并发实现复杂；JDK 14 删除（JEP 363）。
37. **G1 为什么能“可预测停顿”？** 以 region 为回收单位，按 `MaxGCPauseMillis` 选 CSet 并在预算内做 Young/Mixed evacuation；不是严格保证，见 14.1。
38. **G1 为什么用 SATB？** 并发标记记录被覆盖的旧引用，配合 TAMS 把新分配对象视为隐式存活；比 incremental update 重扫新增引用更适合 G1。
39. **G1 的 humongous 对象？** 大于 region 一半，占连续 region 并直接进入老年代；大数组应避免跨 region。相关阈值见 [g1CollectedHeap.hpp:1197-1210](../src/hotspot/share/gc/g1/g1CollectedHeap.hpp#L1197-L1210)。
40. **ZGC 为什么低停顿但有吞吐代价？** 并发 relocate + forwarding + load barrier 自愈；读屏障有 CPU 开销且不支持压缩 oops，适合大堆低延迟而非极致吞吐，见 Q4。

### 17.5 F · 排错、OOM、线程 Dump 与工具（10 题）

41. **`Java heap space` OOM 怎么查？** 开 `HeapDumpOnOutOfMemoryError` → MAT Histogram/Dominator/Path to GC Roots；区分泄漏、缓存无界、大对象、堆配置过小。
42. **`Metaspace` OOM 常见原因？** ClassLoader 泄漏、动态代理/字节码生成过多（Groovy/CGLIB/OSGi/JSP/脚本引擎）；用 `jcmd VM.metaspace`、`VM.classloader_stats`、heap dump 查 ClassLoader。
43. **`GC overhead limit exceeded` 怎么理解？** 98% 时间 GC 但回收不到 2% 堆且连续 5 次（Parallel GC 常量）；当前源码主要判定在 `ParallelScavengeHeap`，见 15.1。
44. **OOM 时如何自动 dump？** `-XX:+HeapDumpOnOutOfMemoryError -XX:HeapDumpPath=/path`；`report_java_out_of_memory` 用 CAS 保证只 dump 一次，见 [debug.cpp:262-274](../src/hotspot/share/utilities/debug.cpp#L262-L274)。
45. **`jcmd GC.heap_dump` 默认会触发 Full GC 吗？** 会：`-all=false` 时在 dump 前请求一次 Full GC 以便只保留可达对象；`-all=true` 才包含不可达对象且不触发该 GC，见 [diagnosticCommand.cpp:519-523](../src/hotspot/share/services/diagnosticCommand.cpp#L519-L523)。
46. **RSS 高但 NMT 不高，为什么？** 第三方 Native 库直接 malloc/mmap、glibc arena 缓存未归还、线程栈/其他映射；NMT 只跟踪走 HotSpot 分配器的内存，用 `pmap`/`smaps` 补充。
47. **DirectByteBuffer 什么时候释放？** 没有强引用后由 Cleaner（PhantomReference）异步释放；`Bits.reserveMemory` 还会主动尝试 `System.gc()` 触发清理；`DisableExplicitGC` 会切断该路径，见 15.2。
48. **CPU 100% 如何定位到代码？** `top -Hp` → TID 转十六进制 → 多次 `Thread.print`/`jstack` 找同一 `nid` 的 RUNNABLE 栈；再结合 JFR/火焰图区分 GC、JIT、业务。
49. **Thread Dump 中 BLOCKED 和 WAITING 区别？** BLOCKED 在等 `synchronized` Monitor；WAITING 在 `wait/join/park`；JUC 锁的等待信息需要 `jstack -l` / `Thread.print -l` 的 ownable synchronizers。
50. **`jstack -F`、`-m` 为什么报错？** 当前 JDK 的 `jstack` 不再支持 SA 选项，源码 `checkForUnsupportedOptions` 会明确报错，见 [JStack.java:133-158](../src/jdk.jcmd/share/classes/sun/tools/jstack/JStack.java#L136-L159)。

### 17.6 F · Agent、Attach、JDWP 与 Arthas（10 题）

51. **`premain` 与 `agentmain` 区别？** `premain` 启动时 `-javaagent` 调用；`agentmain` 运行时通过 Attach API `loadAgent` 调用。
52. **Agent JAR 的 Manifest 属性？** `Premain-Class` 用于 `-javaagent`，`Agent-Class` 用于运行时 `loadAgent`，见 [package-info.java:55-125](../src/java.instrument/share/classes/java/lang/instrument/package-info.java#L55-L125)。
53. **Linux 上 Attach 怎么触发目标 JVM？** 客户端在目标 cwd/tmp 建 `.attach_pid<pid>` 并发送触发信号，目标懒启动 Attach Listener 监听本地 socket，见 [VirtualMachineImpl.java:235-253](../src/jdk.attach/linux/classes/sun/tools/attach/VirtualMachineImpl.java#L235-L253)。
54. **`retransformClasses` 与 `redefineClasses` 区别？** retransform 从原始字节/上次 retransform 字节出发重新跑可重转换 Transformer；redefine 直接用调用方提供的字节码；都受 JVMTI 结构限制。
55. **重定义类能新增方法吗？** 不能；只能改方法体、常量池、属性，不能增删改字段/方法/签名/修饰符/继承，见 [jvmti.xml:8070-8077](../src/hotspot/share/prims/jvmti.xml#L8070-L8077)。
56. **现代远程调试参数怎么写？** `-agentlib:jdwp=transport=dt_socket,server=y,suspend=n,address=*:5005`；`-Xdebug -Xrunjdwp` 是旧写法，`-Xdebug` 自 JDK 22 deprecated。
57. **JDWP、JDI、JVMTI 的关系？** JVMTI 是 JVM 内部的调试/分析接口；JDWP 是调试协议；JDI 是 Java 调试 API；JPDA = JVMTI + JDWP + JDI。
58. **Arthas `watch`/`trace` 的原理和风险？** 通过 Java Agent + ASM 在目标方法入口/出口插桩，Spy 转发数据；会引入字节码增强开销，需限定条件、控制采样并 `reset`/`shutdown`。
59. **IDEA 的 Drop Frame 和 Force Return 底层是什么？** Drop Frame 对应 JDI `popFrames`（JVMTI `PopFrame`）；Force Return 对应 JDI `forceEarlyReturn*`（JVMTI `ForceEarlyReturn*`）；都不能回滚已发生的外部副作用。
60. **Arthas 的 `redefine` 和 Instrumentation 的关系？** `redefine` 最终调用 `Instrumentation.redefineClasses` → JVMTI `RedefineClasses` → `VM_RedefineClasses`；受同一套结构限制，并非任意热更新。

---

## 附录 A：综合追问快问快答 40 题

### A.1 对象分配与内存布局（Q1）

1. **为什么对象分配默认用 TLAB？** 线程私有 bump-pointer 分配避免全局竞争和原子操作，批量 refill 降低共享堆分配频率，连续分配对 cache 友好。
2. **TLAB 剩余空间很大但装不下当前对象怎么办？** 剩余空间大于 `refill_waste_limit` 时保留 TLAB，当前对象走共享堆分配。
3. **TLAB 会浪费内存吗？** 有余量浪费控制；retire 时插入 filler，`ResizeTLAB` 自适应调整目标大小。
4. **`new` 时类未初始化在哪处理？** 快速路径 `clinit_barrier` 不通过就进 `InterpreterRuntime::_new`，其中调用 `klass->initialize`。
5. **对象一定分配在 Eden 吗？** 不一定。TLAB 只是分配缓冲，最终位置由收集器策略和大对象规则决定；G1 中超过 region 一半的对象按 humongous 处理。

### A.2 类加载与初始化（Q2）

6. **`loadClass` 默认 resolve 吗？** 否，`loadClass(name)` 转调 `loadClass(name, false)`；主动链接需调用 `resolveClass` 或由 JVM 在使用时解析。
7. **自定义类加载器为什么建议重写 `findClass`？** 保留 `loadClass` 的缓存检查、父委派、锁逻辑，只改变字节码查找来源。
8. **`getClassLoadingLock` 为什么按类名加锁？** 对声明为 parallel capable 的加载器避免所有类加载串行化；未声明时仍锁 loader 实例。
9. **不同类加载器加载同名字节码，类型相等吗？** 不相等；类身份由“二进制名 + 定义类加载器”决定。
10. **`<clinit>` 与 `<init>` 的区别？** `<clinit>` 是类初始化方法，由静态字段初始化和 static 块生成，无参，每个类初始化一次；`<init>` 是实例构造器，每次 `new` 调用。

### A.3 G1 与 GC 基础（Q3）

11. **G1 有了 SATB 为什么还要 post barrier？** SATB 管并发标记不丢对象；post barrier 管跨 region 引用的 card/RSet 记录，服务 CSet 回收。
12. **SATB 记录的对象已经死了怎么办？** 保守多活一轮，后续标记/清理仍能回收，换来并发标记正确性。
13. **为什么 post barrier 只处理跨 region？** 回收单位是 region，同 region 引用不是外部入边，整个 region 回收时一起处理。
14. **card 大小是多少？** `GCCardSizeInBytes` 默认 512 字节，见 [gc_globals.hpp:543-546](../src/hotspot/share/gc/shared/gc_globals.hpp#L543-L546)。
15. **RSet 过大会有什么后果？** 占内存，并增加 refinement、merge 和扫描成本，可能拉长停顿。

### A.4 ZGC（Q4）

16. **ZGC 的对象搬迁为什么不需要立即修所有引用？** GC 记录 forwarding，业务线程访问旧引用时由 load barrier 解析并自愈。
17. **业务代码能看到有色指针吗？** Java 语义层面看到的是普通引用；JIT 在引用读写处插屏障，GC 内部和存储层使用带色指针。
18. **load barrier 快路径有什么成本？** 检查是否 load-good/null 并解色，都是少量位运算；慢路径才查 forwarding、mark、CAS。
19. **ZGC 为什么不支持压缩 oops？** 64 位指针要携带颜色元数据并配合多映射检查，32 位压缩引用容纳不了这些位。
20. **ZGC 停顿一定小于 1ms 吗？** 不是；停顿受根集、线程数、阶段切换和平台影响，只是不随存活集线性增长。

### A.5 JIT（Q5）

21. **为什么需要 C1 而不是直接上 C2？** C1 编译快、启动快，适合先跑起来并采集 profile；C2 编译贵但优化激进。
22. **C2 是业务线程同步编译的吗？** 不是，通常由编译线程异步完成，达到阈值后提交编译任务。
23. **逃逸分析的结果有哪些？** `NoEscape`、`ArgEscape`、`GlobalEscape`；只有不逃逸且可标量替换的分配才可能被消除。
24. **锁消除和标量替换是什么关系？** 都依赖逃逸分析；不逃逸对象上的锁可被消除/粗化，字段也可被标量替换。
25. **反优化时被标量替换的对象去哪了？** debug info 中记录了 `SafePointScalarObject`，`unpack_frames` 会重建对象和解释器帧。

### A.6 synchronized（Q6）

26. **偏向锁去哪了？** JDK 15 通过 JEP 374 移除，当前源码无偏向锁状态。
27. **fast lock 的重入次数存在哪？** `LockStack` 中连续重复压入同一对象，容量 8；超限走慢路径膨胀。
28. **为什么 `wait` 必须膨胀为 `ObjectMonitor`？** wait 要释放 monitor、进入 WaitSet 并在 notify 后重新竞争，轻量 fast lock 没有这些队列。
29. **锁是单向升级吗？** 不是，空闲 Monitor 可异步 deflate，对象能回到 fast lock。
30. **虚拟线程在 `synchronized` 上会被 pin 吗？** 当前源码会尝试 `Continuation::try_preempt` 解挂并走 `vthread_monitor_enter`，不长期占住 carrier 等待。

### A.7 JMM 与 volatile（Q7）

31. **volatile 能代替锁吗？** 不能；不保证复合操作原子性，也不能维护多字段不变式。
32. **x86 上 volatile 写为什么需要屏障？** volatile 要禁止 Store 后接 Load 的重排，x86 TSO 只缺 StoreLoad，因此写后加 `lock` 前缀屏障。
33. **`final` 字段一定安全发布吗？** 前提是 `this` 构造期间不逸出且构造正常完成；逸出、反射修改等会破坏保证。
34. **acquire/release 与 volatile 的区别？** acquire/release 不带 StoreLoad 级别全序，通常更轻；volatile 是顺序一致级别。
35. **DCL 第一次读为什么可以不加锁？** volatile 读本身安全，非空即已安全发布；为空才进同步块做二次检查。

### A.8 Safepoint（Q8）

36. **Safepoint 与“安全点位置”是一回事吗？** 不是。Safepoint 是全局停等机制/状态；安全点是线程可被安全挂起的执行位置。
37. **TTSP 过长如何排查？** 看 `-Xlog:safepoint=info` 的 `Reaching safepoint`，结合线程栈、native 调用、长计数循环、线程数与 CPU 调度。
38. **native 方法执行很久会卡 GC 吗？** 纯 native 执行不要求停在 native 代码中，返回 Java 边界时检查；但 VM 状态内阻塞/JNI 临界区等要具体看线程状态。
39. **ZGC 为什么要开启 `UseCountedLoopSafepoints`？** 避免长计数循环消除轮询导致极长 TTSP，并配合 loop strip mining 限制单段循环长度。
40. **所有 VM 操作都要 safepoint 吗？** 不是；线程级 handshake、并发 GC 阶段等可以在 safepoint 外执行。

---

## 附录 B：源码索引

### B.1 核心源码清单

| 主题 | 源码文件 | 关键方法 / 内容 |
|---|---|---|
| 版本基线 | [version-numbers.conf:29-37](../make/conf/version-numbers.conf#L29-L37) | feature 26，class file 70 |
| Q1 对象分配 | [templateTable_x86.cpp:3530-3652](../src/hotspot/cpu/x86/templateTable_x86.cpp#L3530-L3652) | `TemplateTable::_new`：clinit barrier + `tlab_allocate` |
| Q1 对象分配 | [threadLocalAllocBuffer.inline.hpp:38-52](../src/hotspot/share/gc/shared/threadLocalAllocBuffer.inline.hpp#L38-L52) | `allocate`：纯指针加法 |
| Q1 对象分配 | [memAllocator.cpp:252-347](../src/hotspot/share/gc/shared/memAllocator.cpp#L252-L347) | `mem_allocate_inside_tlab_slow`、`mem_allocate` |
| Q1 对象分配 | [interpreterRuntime.cpp:214-226](../src/hotspot/share/interpreter/interpreterRuntime.cpp#L214-L226) | `InterpreterRuntime::_new` |
| Q2 类加载 | [ClassLoader.java:501-582](../src/java.base/share/classes/java/lang/ClassLoader.java#L501-L582) | `loadClass` 双亲委派默认实现 |
| Q2 类初始化 | [Class.java:459-474](../src/java.base/share/classes/java/lang/Class.java#L459-L474) | `Class.forName` 默认 `initialize=true` |
| Q2 类初始化 | [instanceKlass.cpp:1177-1357](../src/hotspot/share/oops/instanceKlass.cpp#L1177-L1357) | `initialize_impl` 初始化状态机 |
| Q2 类初始化 | [instanceKlass.hpp:149-158](../src/hotspot/share/oops/instanceKlass.hpp#L149-L158) | `ClassState` 枚举 |
| Q3 G1 屏障 | [g1BarrierSetAssembler_x86.cpp:160-208](../src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp#L160-L208) | SATB 写前屏障入队 |
| Q3 G1 屏障 | [g1BarrierSetAssembler_x86.cpp:271-306](../src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp#L271-L306) | 写后屏障标脏 card |
| Q3 G1 RSet | [g1RemSet.cpp:62-77](../src/hotspot/share/gc/g1/g1RemSet.cpp#L62-L77) | RSet / refinement 合并扫描 |
| Q3 G1 TAMS | [g1SATBMarkQueueSet.cpp:48-96](../src/hotspot/share/gc/g1/g1SATBMarkQueueSet.cpp#L48-L96) | TAMS 过滤与 SATB queue filter |
| Q4 ZGC 指针 | [zAddress.hpp:48-73](../src/hotspot/share/gc/z/zAddress.hpp#L48-L73) | 有色指针元数据布局 |
| Q4 ZGC 读屏障 | [zBarrier.inline.hpp:298-348](../src/hotspot/share/gc/z/zBarrier.inline.hpp#L298-L348) | `make_load_good`、通用 barrier、`self_heal` |
| Q4 ZGC 转移 | [zRelocate.cpp:354-400](../src/hotspot/share/gc/z/zRelocate.cpp#L354-L400) | forwarding + 对象复制 |
| Q4 ZGC 写屏障 | [zBarrier.inline.hpp:695-744](../src/hotspot/share/gc/z/zBarrier.inline.hpp#L695-L744) | store barrier、`mark_and_remember` |
| Q5 JIT 策略 | [compilationPolicy.hpp:162-187](../src/hotspot/share/compiler/compilationPolicy.hpp#L162-L187) | 分层编译阈值与 profile 说明 |
| Q5 JIT 内联 | [bytecodeInfo.cpp:143-193](../src/hotspot/share/opto/bytecodeInfo.cpp#L143-L193) | 内联大小与热点判断 |
| Q5 JIT EA | [compile.cpp:2405-2451](../src/hotspot/share/opto/compile.cpp#L2405-L2451) | `ConnectionGraph::do_analysis`、宏节点消除 |
| Q5 JIT 标量替换 | [macro.cpp:1047-1113](../src/hotspot/share/opto/macro.cpp#L1047-L1113) | `eliminate_allocate_node` |
| Q6 锁快路径 | [macroAssembler_x86.cpp:9656-9716](../src/hotspot/cpu/x86/macroAssembler_x86.cpp#L9656-L9716) | `lightweight_lock`：CAS + LockStack |
| Q6 Monitor | [lightweightSynchronizer.cpp:656-714](../src/hotspot/share/runtime/lightweightSynchronizer.cpp#L656-L714) | `LightweightSynchronizer::enter` |
| Q6 Monitor | [objectMonitor.hpp:149-204](../src/hotspot/share/runtime/objectMonitor.hpp#L149-L204) | `ObjectMonitor` 字段布局 |
| Q6 Monitor | [objectMonitor.cpp:1513-1585](../src/hotspot/share/runtime/objectMonitor.cpp#L1513-L1585) | `ObjectMonitor::exit` 释放 owner |
| Q7 JMM | [parse3.cpp:126-168](../src/hotspot/share/opto/parse3.cpp#L126-L168) | volatile 字段 -> `MO_SEQ_CST` |
| Q7 JMM | [accessDecorators.hpp:76-130](../src/hotspot/share/oops/accessDecorators.hpp#L76-L130) | `MO_ACQUIRE/MO_RELEASE/MO_SEQ_CST` |
| Q7 屏障 | [assembler_x86.cpp:208-242](../src/hotspot/cpu/x86/assembler_x86.cpp#L208-L242) | x86 `membar(StoreLoad)` |
| Q7 final | [parse1.cpp:987-1029](../src/hotspot/share/opto/parse1.cpp#L987-L1029) | 构造器退出 release 屏障 |
| Q8 Safepoint | [safepoint.cpp:276-422](../src/hotspot/share/runtime/safepoint.cpp#L276-L422) | `arm_safepoint`、`begin` |
| Q8 Safepoint | [safepoint.cpp:555-596](../src/hotspot/share/runtime/safepoint.cpp#L555-L596) | `SafepointSynchronize::block` |
| Q8 Safepoint | [safepoint.cpp:988-1021](../src/hotspot/share/runtime/safepoint.cpp#L988-L1021) | safepoint 日志字段 |
| Q8 Safepoint | [safepointMechanism.inline.hpp:66-83](../src/hotspot/share/runtime/safepointMechanism.inline.hpp#L66-L83) | `should_process` 快路径判断 |

### B.2 推荐阅读顺序

1. 先读 [templateTable_x86.cpp:3530-3652](../src/hotspot/cpu/x86/templateTable_x86.cpp#L3530-L3652) 和 [memAllocator.cpp:252-347](../src/hotspot/share/gc/shared/memAllocator.cpp#L252-L347)，把对象分配主线打通。
2. 再读 [instanceKlass.cpp:1177-1357](../src/hotspot/share/oops/instanceKlass.cpp#L1177-L1357)，理解类初始化状态机。
3. GC 部分先读 G1 的 [g1BarrierSetAssembler_x86.cpp:160-306](../src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp#L160-L306)，再读 ZGC 的 [zBarrier.inline.hpp:298-348](../src/hotspot/share/gc/z/zBarrier.inline.hpp#L298-L348)。
4. JIT 部分从 [compilationPolicy.hpp:162-187](../src/hotspot/share/compiler/compilationPolicy.hpp#L162-L187) 读到 [compile.cpp:2405-2451](../src/hotspot/share/opto/compile.cpp#L2405-L2451)，最后看 [macro.cpp:1047-1113](../src/hotspot/share/opto/macro.cpp#L1047-L1113)。
5. 并发部分先读 [macroAssembler_x86.cpp:9656-9716](../src/hotspot/cpu/x86/macroAssembler_x86.cpp#L9656-L9716)，再读 [objectMonitor.cpp:1513-1585](../src/hotspot/share/runtime/objectMonitor.cpp#L1513-L1585)。
6. 最后读 [parse3.cpp:126-230](../src/hotspot/share/opto/parse3.cpp#L126-L230)、[parse1.cpp:987-1029](../src/hotspot/share/opto/parse1.cpp#L987-L1029) 和 [safepoint.cpp:276-422](../src/hotspot/share/runtime/safepoint.cpp#L276-L422)，把 JMM 与 Safepoint 串起来。

---

## 附录 C：15 分钟模拟面试脚本

### C.1 时间分配

| 时间 | 环节 | 目的 |
|---|---|---|
| 0:00 - 2:00 | 候选人自我介绍 + 一个 GC/性能项目案例 | 找真实经验切口 |
| 2:00 - 5:00 | 对象分配 + JIT（Q1、Q5） | 看基础主线与优化思维 |
| 5:00 - 8:00 | G1 与 ZGC 对比（Q3、Q4） | 看并发正确性与权衡理解 |
| 8:00 - 10:30 | synchronized 与 JMM（Q6、Q7） | 看并发底层与是否更新知识 |
| 10:30 - 13:00 | Safepoint + 故障排查（Q8） | 看线上定位能力 |
| 13:00 - 15:00 | 反问与收尾 | 看候选人关注点与沟通 |

### C.2 提问脚本与评分点

| 轮次 | 面试官动作 | 候选人应覆盖 | 高分信号 | 常见扣分 |
|---|---|---|---|---|
| 1 | 问 `new` 的流程，再追问“TLAB 怎么回收” | `clinit` 检查、`layout_helper`、`tlab_allocate`、慢路径、`refill_waste_limit` | 能说清快慢路径分界和浪费阈值 | 只会说“堆上分配” |
| 2 | 问“为什么要预热”，再追问“对象是不是在栈上” | 分层编译、C1 profile、C2 内联、EA、标量替换、反优化 | 主动纠正“栈上分配”说法 | 把 C2 说成同步编译或全知全能 |
| 3 | 问 G1 为什么不会漏标，再追问“有 SATB 为什么还要 RSet” | 写前屏障、TAMS、card、RSet、CSet | 能分清两类屏障的不同职责 | 把 SATB 和 RSet 混为一谈 |
| 4 | 问 ZGC 为什么低延迟，再追问“代价” | 有色指针、load barrier、forwarding、自愈、写屏障、无压缩 oop | 能主动讲权衡 | 说成“没有 STW” |
| 5 | 问 `synchronized` 锁升级，再追问“偏向锁呢” | 无偏向锁、fast lock、LockStack、ObjectMonitor、wait/notify | 知道当前源码实现，不背旧八股 | 坚持“偏向锁→轻量级锁”旧流程 |
| 6 | 问 DCL 与 final，再追问“x86 上为什么难复现” | happens-before、`MO_SEQ_CST`、StoreLoad、final freeze、`this` 逸出 | 能区分 JMM 与硬件实现 | 说“volatile 靠 MESI” |
| 7 | 给一个“GC 5ms 但接口卡 500ms”场景 | TTSP 与 VM operation 区分、`Reaching safepoint`、计数循环 | 先让看日志字段再下结论 | 直接归因 GC 算法慢 |
| 8 | 让候选人反问 | 团队 GC、JDK 版本、监控体系、调优流程 | 问题具体且贴近工作 | 只问薪资或说“没问题” |

---

## 附录 D：x86_64 与 AArch64（ARM64）对比补充

> 定位：正文以 x86_64 断点为例；本附录回答“同样一份 HotSpot 跑到 Linux ARM64 上，哪些源码不变、哪些实现必须换、面试时哪些话要改口”。与上一轮结论一致：x86_64 与 Linux 是 CPU、OS 两个维度，这里固定对比 CPU 端口 `cpu/x86` 与 `cpu/aarch64`，操作系统层面的差异另算。

### D.1 先划清边界：CPU 架构与操作系统的不同维度

| 名称 | 含义 | 在 HotSpot 源码中的位置 |
|---|---|---|
| x86_64 / amd64 | 64 位 x86 指令集，CISC，变长指令 | `src/hotspot/cpu/x86/`、`src/hotspot/os_cpu/*_x86/` |
| ARM | CPU 指令集家族，含 32 位与 64 位 | 32 位另有 `src/hotspot/cpu/arm/`，不要和 64 位混淆 |
| AArch64 / ARM64 | 64 位 ARMv8-A 及后续架构，RISC，固定 4 字节指令 | `src/hotspot/cpu/aarch64/`、`src/hotspot/os_cpu/*_aarch64/` |
| Linux | 操作系统，管内存映射、线程、信号、cgroup、大页 | `src/hotspot/os/linux/`、`src/hotspot/os_cpu/linux_*/` |

在 Linux ARM64 上，HotSpot 实际使用的是：

- `share`：所有平台共享的算法；
- `cpu/aarch64`：AArch64 后端；
- `os/linux`：Linux 系统接口；
- `os_cpu/linux_aarch64`：Linux + AArch64 胶水；
- `os_cpu/linux_x86`：不会参与。

Apple Silicon 的 `arm64` 同样是 AArch64 CPU 端口，但 OS 层走 macOS/BSD 端口，不能把“Linux 特性”一起搬过去。

### D.2 核心差异总表

| 维度 | x86_64 | AArch64 | 关键源码 / 说明 |
|---|---|---|---|
| 内存模型 | TSO：LoadLoad、LoadStore、StoreStore 天然有序，主要禁 StoreLoad 重排 | 弱内存序：需要 acquire / release / full barrier | 两者都定义了 `CPU_MULTI_COPY_ATOMIC` |
| OrderAccess 本地屏障 | 非 StoreLoad 只用编译器屏障；StoreLoad 用 `lock addl` | 分别走 acquire / release / full fence，改代码后用 `isb` | [orderAccess_linux_x86.hpp:40-56](../src/hotspot/os_cpu/linux_x86/orderAccess_linux_x86.hpp#L40-L56)、[orderAccess_linux_aarch64.hpp:33-58](../src/hotspot/os_cpu/linux_aarch64/orderAccess_linux_aarch64.hpp#L33-L58) |
| CAS 实现 | `lock cmpxchg` | 优先 LSE `casal`，否则 `ldaxr/stlxr` 重试循环 | [macroAssembler_aarch64.cpp:3326-3373](../src/hotspot/cpu/aarch64/macroAssembler_aarch64.cpp#L3326-L3373) |
| 轻量锁算法 | markWord `01→00` + `LockStack` push | 同一算法，指令序列不同；递归轻量锁同样支持 | [macroAssembler_x86.cpp:9656-9716](../src/hotspot/cpu/x86/macroAssembler_x86.cpp#L9656-L9716)、[macroAssembler_aarch64.cpp:7041-7093](../src/hotspot/cpu/aarch64/macroAssembler_aarch64.cpp#L7041-L7093) |
| G1 写后屏障 | 跨 region + 非空才标脏 card | 算法相同；用 `eor/lsr/cbz` 判断、`strb zr` 写 dirty 值 0 | [g1BarrierSetAssembler_aarch64.cpp:235-267](../src/hotspot/cpu/aarch64/gc/g1/g1BarrierSetAssembler_aarch64.cpp#L235-L267) |
| ZGC 有色指针 | 重叠地址/元数据零位，便于一条 speculative shift 合并检查与解色 | remap 位取反，3 个 good bit + 1 个 bad bit，更贴合 AArch64 指令 | [zAddress.hpp:90-106](../src/hotspot/share/gc/z/zAddress.hpp#L90-L106) |
| JIT 后端 | `x86_64.ad`，AVX/AVX2/AVX-512 | `aarch64.ad`，NEON / 可选 SVE / SVE2 | 共享分层编译、内联、EA 策略 |
| 代码修改 fence | `serialize` 或 `cpuid` | `isb` | 指令缓存一致性与跳转刷新 |
| Safepoint polling 页 | 共享机制 + Linux SIGSEGV handler | 同一机制，信号 handler 为 AArch64 版本 | [os_linux_x86.cpp:264-270](../src/hotspot/os_cpu/linux_x86/os_linux_x86.cpp#L264-L270)、[os_linux_aarch64.cpp:228-237](../src/hotspot/os_cpu/linux_aarch64/os_linux_aarch64.cpp#L230-L237) |

### D.3 内存模型：TSO 与弱序的差别

#### 1）x86_64：只补 StoreLoad

Linux x86 的 `OrderAccess`：

- `loadload`、`storestore`、`loadstore`、`acquire`、`release` 都只插 C++ 编译器屏障 `compiler_barrier()`；
- 只有 `storeload()` 调 `fence()`，在 x86_64 上发 `lock; addl $0,0(%rsp)`。

见 [orderAccess_linux_x86.hpp:35-56](../src/hotspot/os_cpu/linux_x86/orderAccess_linux_x86.hpp#L35-L56)。

#### 2）AArch64：四类顺序都显式约束

```cpp
// src/hotspot/os_cpu/linux_aarch64/orderAccess_linux_aarch64.hpp:35-58（节选）
inline void OrderAccess::loadload()   { acquire(); }
inline void OrderAccess::storestore() { release(); }
inline void OrderAccess::loadstore()  { acquire(); }
inline void OrderAccess::storeload()  { fence(); }

#define FULL_MEM_BARRIER  __sync_synchronize()
#define READ_MEM_BARRIER  __atomic_thread_fence(__ATOMIC_ACQUIRE);
#define WRITE_MEM_BARRIER __atomic_thread_fence(__ATOMIC_RELEASE);

inline void OrderAccess::acquire() { READ_MEM_BARRIER; }
inline void OrderAccess::release() { WRITE_MEM_BARRIER; }
inline void OrderAccess::fence()   { FULL_MEM_BARRIER; }

inline void OrderAccess::cross_modify_fence_impl() {
  asm volatile("isb" : : : "memory");
}
```

对应源码：[orderAccess_linux_aarch64.hpp:33-58](../src/hotspot/os_cpu/linux_aarch64/orderAccess_linux_aarch64.hpp#L33-L58)。与 x86 最大的不同是：**AArch64 的 load-load、store-store、load-store 不再“免费”**，需要 acquire/release 语义或 `dmb` 类屏障；具体指令由编译器和后端决定。

#### 3）两者都是多副本原子，但弱序仍会暴露数据竞争

AArch64 与 x86 都在 CPU 端口定义了 `CPU_MULTI_COPY_ATOMIC`：

- [globalDefinitions_aarch64.hpp:36-47](../src/hotspot/cpu/aarch64/globalDefinitions_aarch64.hpp#L36-L47)
- [globalDefinitions_x86.hpp:35-47](../src/hotspot/cpu/x86/globalDefinitions_x86.hpp#L35-L47)

共享代码据此决定是否需要 IRIW 特殊处理：

```cpp
// src/hotspot/share/utilities/globalDefinitions.hpp:588-600（节选）
// To assure the IRIW property on processors that are not multiple copy
// atomic, sync instructions must be issued between volatile reads ...
#ifdef CPU_MULTI_COPY_ATOMIC
// Not needed.
const bool support_IRIW_for_not_multiple_copy_atomic_cpu = false;
#else
const bool support_IRIW_for_not_multiple_copy_atomic_cpu = PPC64_ONLY(true) NOT_PPC64(false);
#endif
```

对应源码：[globalDefinitions.hpp:588-600](../src/hotspot/share/utilities/globalDefinitions.hpp#L588-L600)。非多副本原子平台（当前主要是 PPC64）才需要在 volatile 读之间加同步；x86 和 AArch64 都不需要这条路。

但要注意：**多副本原子不等于强顺序**。AArch64 仍是弱内存序，而且相比 x86 TSO 更容易暴露 StoreStore、LoadLoad 等重排导致的数据竞争。面试时可以说：

- x86 上 DCL 不加 `volatile`、未安全发布、用普通变量做跨线程标志，可能“跑很久不出事”；
- 同一份代码迁到 AArch64 更容易出问题，因为硬件允许更多重排；
- 正确的结论不是“ARM 上要手动加 dmb”，而是**按 JMM 写对 happens-before（volatile、锁、VarHandle、final 安全发布）**，由 HotSpot 各 CPU 端口生成所需屏障。

### D.4 锁与 CAS：同一套 LockStack，两种机器指令

#### 1）AArch64 没有 `lock` 前缀，用 LL/SC 或 LSE

AArch64 的 `cmpxchgptr` 注释直接点了 x86 的差异：

```cpp
// src/hotspot/cpu/aarch64/macroAssembler_aarch64.cpp:3326-3370（节选）
// this simulates the behaviour of the x86 cmpxchg instruction using a
// load linked/store conditional pair. we use the acquire/release
// versions of these instructions so that we flush pending writes as
// per Java semantics.
if (UseLSE) {
    mov(tmp, oldv);
    casal(Assembler::xword, oldv, newv, addr);
    cmp(tmp, oldv);
    br(Assembler::EQ, succeed);
    membar(AnyAny);
} else {
    ...
    ldaxr(tmp, addr);       // load-acquire exclusive
    cmp(tmp, oldv);
    br(Assembler::NE, nope);
    stlxr(tmp, newv, addr); // store-release exclusive
    cbzw(tmp, succeed);
    b(retry_load);
    ...
    membar(AnyAny);
}
```

对应源码：[macroAssembler_aarch64.cpp:3326-3373](../src/hotspot/cpu/aarch64/macroAssembler_aarch64.cpp#L3326-L3373)。要点：

- `UseLSE` 时：用 LSE 的 `casal`（acquire-release 语义）单条原子指令；
- 否则：`ldaxr` + `stlxr` 的 Load-Linked / Store-Conditional 重试循环，失败路径还有 `membar(AnyAny)`；
- `UseLSE` 标志默认 false，但在支持 LSE 的 CPU 上会在 VM 初始化时自动置 true，见 [vm_version_aarch64.cpp:292-300](../src/hotspot/cpu/aarch64/vm_version_aarch64.cpp#L292-L300)。

x86_64 的对应实现是单条带 `lock` 前缀的 `cmpxchg`（[macroAssembler_x86.cpp:9701-9715](../src/hotspot/cpu/x86/macroAssembler_x86.cpp#L9701-L9715)）。

#### 2）轻量锁算法相同，只是指令序列不同

AArch64 的 `lightweight_lock` 与 x86 执行同一套状态机：

```cpp
// src/hotspot/cpu/aarch64/macroAssembler_aarch64.cpp:7065-7093（节选）
ldrw(top, Address(rthread, JavaThread::lock_stack_top_offset()));
cmpw(top, (unsigned)LockStack::end_offset());
br(Assembler::GE, slow);                       // LockStack 满

...                                            // 栈顶 == obj 则直接 push
tst(mark, markWord::monitor_value);
br(Assembler::NE, slow);                       // 已膨胀

orr(mark, mark, markWord::unlocked_value);     // 构造新/旧 mark
eor(t, mark, markWord::unlocked_value);        // 01 -> 00
cmpxchg(obj, mark, t, Assembler::xword,
        /*acquire*/ true, /*release*/ false, /*weak*/ false, noreg);
br(Assembler::NE, slow);

bind(push);
str(obj, Address(rthread, top));               // 入 LockStack
addw(top, top, oopSize);
strw(top, Address(rthread, JavaThread::lock_stack_top_offset()));
```

对应源码：[macroAssembler_aarch64.cpp:7041-7093](../src/hotspot/cpu/aarch64/macroAssembler_aarch64.cpp#L7041-L7093)。释放路径则用 `acquire=false, release=true` 的 CAS 把 `00→01` 并弹出 LockStack，见 [macroAssembler_aarch64.cpp:7100-7165](../src/hotspot/cpu/aarch64/macroAssembler_aarch64.cpp#L7100-L7165)。

两边的共同点：

- `LockStack` 容量 8、重入靠连续压入、markWord `01/00/10/11` 状态位全部由共享代码和 `cpu/*` 一致遵循；
- 慢路径仍进共享的 `LightweightSynchronizer` / `ObjectMonitor`；
- `supports_recursive_lightweight_locking()` 在 x86_64 与 AArch64 上都返回 true，见 [vm_version_x86.hpp:994-1000](../src/hotspot/cpu/x86/vm_version_x86.hpp#L994-L1000)、[vm_version_aarch64.hpp:197-200](../src/hotspot/cpu/aarch64/vm_version_aarch64.hpp#L197-L200)。

所以面试里不能简单说“ARM 上 synchronized 慢”，准确说法是：**算法与状态机相同，CAS 由 `lock cmpxchg` 换成 LSE `casal` 或 `ldaxr/stlxr`，屏障与缓存一致性流量不同，性能要看争用程度和 CPU 是否支持 LSE。**

### D.5 GC 屏障：G1 标脏与 ZGC 有色指针编码

#### 1）G1 写后屏障：逻辑相同，指令不同

AArch64 版本：

```cpp
// src/hotspot/cpu/aarch64/gc/g1/g1BarrierSetAssembler_aarch64.cpp:246-266（节选）
__ eor(tmp1, store_addr, new_val);                     // 地址 ^ 新值
__ lsr(tmp1, tmp1, G1HeapRegion::LogOfHRGrainBytes);   // 跨 region 判断
__ cbz(tmp1, done);
if (new_val_may_be_null) {
  __ cbz(new_val, done);
}
__ lsr(tmp1, store_addr, CardTable::card_shift());      // 定位 card
...
__ ldr(tmp2, card_table_addr);                          // card table base
if (UseCondCardMark) {
  __ ldrb(rscratch1, Address(tmp1, tmp2));
  __ tbz(rscratch1, 0, done);                           // dirty_card_val() == 0
}
__ strb(zr, Address(tmp1, tmp2));                      // 写 dirty 值 0
```

对应源码：[g1BarrierSetAssembler_aarch64.cpp:235-267](../src/hotspot/cpu/aarch64/gc/g1/g1BarrierSetAssembler_aarch64.cpp#L235-L267)。与 x86 版本（[g1BarrierSetAssembler_x86.cpp:271-306](../src/hotspot/cpu/x86/gc/g1/g1BarrierSetAssembler_x86.cpp#L271-L306)）相比：

- 同样是“**跨 region + 新值非空才标脏**”；
- x86 用 `xor/shr/test`、`cmpb clean_card_val`、`movb dirty`；
- AArch64 用 `eor/lsr/cbz`，利用 `dirty_card_val() == 0` 直接 `strb zr`，条件标脏用 `tbz` 判断低位。

结论：Q3 的 SATB、Card、RSet 流程在 ARM 上不变，只是生成指令不同。

#### 2）ZGC 有色指针：编码因指令集而变，语义不变

`zAddress.hpp` 的注释专门对比了 x86 与 AArch64：

```text
// src/hotspot/share/gc/z/zAddress.hpp:90-106（节选）
// ... x86 JIT-compiled load barriers expect the address bits to start
// right after the load-good bit. It allows combining the good bit check
// and unmasking into a single speculative shift instruction. On AArch64 we
// don't do this, and hence there are no overlapping address and metadata zeros there.
// ...
// On AArch64, the remap bits of zpointers are the complement of this bit.
// So there are 3 good bits and one bad bit instead.
```

对应源码：[zAddress.hpp:90-106](../src/hotspot/share/gc/z/zAddress.hpp#L90-L106)。含义：

- x86_64：利用地址位与元数据零位重叠，让 load barrier 用一条推测移位同时完成 good-bit 检查和解除着色；
- AArch64：remap 位取反编码，变成“3 个 good bit、1 个 bad bit”，更符合 AArch64 的位测试/条件跳转指令习惯；
- 对 Java 语义和 Q4 的“load barrier 快路径→慢路径→self-heal”流程没有影响，差异只在机器码层面；
- AArch64 的 barrier 桩在 [src/hotspot/cpu/aarch64/gc/z/zBarrierSetAssembler_aarch64.cpp](../src/hotspot/cpu/aarch64/gc/z/zBarrierSetAssembler_aarch64.cpp)，与 x86 的 [src/hotspot/cpu/x86/gc/z/zBarrierSetAssembler_x86.cpp](../src/hotspot/cpu/x86/gc/z/zBarrierSetAssembler_x86.cpp) 属于同一套接口的平台实现。

#### 3）Safepoint 轮询页：Linux 信号处理是对称的

Linux x86 与 Linux AArch64 的信号处理器都用同一行判断：

```cpp
if (sig == SIGSEGV && SafepointMechanism::is_poll_address((address)info->si_addr)) {
    stub = SharedRuntime::get_poll_stub(pc);
}
```

x86 见 [os_linux_x86.cpp:264-270](../src/hotspot/os_cpu/linux_x86/os_linux_x86.cpp#L264-L270)，AArch64 见 [os_linux_aarch64.cpp:228-237](../src/hotspot/os_cpu/linux_aarch64/os_linux_aarch64.cpp#L230-L237)。所以 Q8 的 polling page 阻塞流程在 Linux ARM64 上同样成立；换到其他 OS 才需要重新看信号/异常机制。

### D.6 JIT、SIMD 与代码修改 fence

#### 1）共享策略，不同后端

- 分层编译阈值、C1 profile、C2 内联、逃逸分析、标量替换、反优化：都在 `share`，x86 与 ARM 逻辑一致；
- 平台默认值不是全都不一样，例如 `FreqInlineSize` 两者都是 325，见 [c2_globals_aarch64.hpp:47](../src/hotspot/cpu/aarch64/c2_globals_aarch64.hpp#L47) 与 [c2_globals_x86.hpp:45](../src/hotspot/cpu/x86/c2_globals_x86.hpp#L45)；
- 真正不同的是后端：x86 走 `x86_64.ad`，AArch64 走 `aarch64.ad`；寄存器数量（AArch64 有 31 个通用 64 位寄存器可用，x86_64 只有 16 个通用寄存器且需保留部分）、调用约定、寻址模式和指令代价表都不同，会影响寄存器分配、循环展开、向量化和最终机器码。

#### 2）SIMD / 扩展指令不同

- x86：AVX / AVX2 / AVX-512（`UseAVX` 等）和 BMI、AES 等扩展；向量代码生成面向 SSE/AVX。
- AArch64：NEON 是基线，另有 SVE / SVE2、LSE、CRC32、加密扩展等，相关开关见 [globals_aarch64.hpp:86-120](../src/hotspot/cpu/aarch64/globals_aarch64.hpp#L86-L120)。
- AArch64 会根据 CPU 能力自动调整 `UseLSE`、`UseSVE`（SVE2 支持则 `UseSVE=2`，仅 SVE 则 `UseSVE=1`），见 [vm_version_aarch64.cpp:292-300](../src/hotspot/cpu/aarch64/vm_version_aarch64.cpp#L292-L300)、[vm_version_aarch64.cpp:463-477](../src/hotspot/cpu/aarch64/vm_version_aarch64.cpp#L463-L477)。
- 因此 x86 上用于调优向量化的参数（如 `-XX:UseAVX=...`）不能照搬到 ARM；GC、锁、Safepoint 相关参数多数是共享的。

#### 3）改代码后的可见性：`serialize`/`cpuid` vs `isb`

HotSpot 会在运行时 patch JIT 代码和 nmethod entry。AArch64 使用独立的 I-cache，并依赖 `isb` 刷新指令流水线：

```cpp
// orderAccess_linux_aarch64.hpp:56-58
inline void OrderAccess::cross_modify_fence_impl() {
  asm volatile("isb" : : : "memory");
}
```

x86 则使用 `serialize`（若 CPU 支持）或 `cpuid` 作为跨修改 fence，见 [orderAccess_linux_x86.hpp:58-71](../src/hotspot/os_cpu/linux_x86/orderAccess_linux_x86.hpp#L58-L71)。共享的 Safepoint 机制在安装 nmethod / 修复代码后通过 `OrderAccess::cross_modify_fence()` 让其他线程看到新代码，见 [safepointMechanism.cpp:107-121](../src/hotspot/share/runtime/safepointMechanism.cpp#L107-L121)。

#### 4）AArch64 的 `dmb` 合并优化（加分点）

AArch64 的 `MacroAssembler::membar` 会尝试合并相邻的 `dmb`，例如把两个同类型或可合并的屏障合成一条，甚至省略某些重复的 `DMB ST; DMB LD; DMB ST`，但明确不把 `DMB ST|DMB LD` 提升成完整屏障，以免引入调用者不想要的 StoreLoad。见 [macroAssembler_aarch64.cpp:2526-2561](../src/hotspot/cpu/aarch64/macroAssembler_aarch64.cpp#L2526-L2561)。这体现了 AArch64 强/弱屏障粒度更细，而 x86 的 `OrderAccess` 只处理 StoreLoad。

### D.7 面试追问快问快答

| # | 问题 | 回答要点 |
|---|---|---|
| 1 | x86 和 ARM 上的 HotSpot 是两套实现吗？ | 不是。共享算法在 `share`，CPU 端口在 `cpu/x86` 与 `cpu/aarch64`，OS 端口在 `os/*`；JMM、GC、锁算法共享。 |
| 2 | 为什么 ARM 需要更多内存屏障？ | x86 是 TSO，只需重点处理 StoreLoad；AArch64 是弱内存序，load-load、store-store、load-store 都需要 acquire/release/full 语义（`dmb` 等）。 |
| 3 | 同样一段 `volatile` 代码，两边生成什么？ | x86：写后 `lock addl` 做 StoreLoad，读通常无硬件 fence；AArch64：通过 C2 的 `MO_SEQ_CST` 与 `OrderAccess` 生成 acquire/release/full fence 组合。 |
| 4 | ARM 没有 `lock` 前缀，CAS 怎么做？ | LSE 支持时用 `casal`；否则用 `ldaxr`（load-acquire exclusive）+ `stlxr`（store-release exclusive）循环重试，失败时有 `membar(AnyAny)`。 |
| 5 | ARM 上 `synchronized` 快路径不一样吗？ | 状态机相同：markWord `01→00` + `LockStack` push；只是 CAS 指令和 acquire/release 参数由 AArch64 后端生成。`ObjectMonitor` 慢路径共享。 |
| 6 | ZGC 有色指针在 x86 和 ARM 上编码一样吗？ | 不一样。x86 利用地址/元数据零位重叠，便于一条推测移位同时检查和解除着色；AArch64 用取反编码，形成 3 good bits + 1 bad bit。语义一致，机器码不同。 |
| 7 | G1 写屏障逻辑一样吗？ | 一样，都是跨 region 且非空才标脏 card；x86 用 `cmpb/movb`，AArch64 用 `eor/lsr/cbz` 并利用 dirty 值 0 写 `strb zr`。 |
| 8 | 为什么同一个并发 bug 在 x86 开发机不复现，上 ARM 服务器才出现？ | x86 TSO 掩盖了部分数据竞争。JMM 允许的重排在 AArch64 上更容易暴露；修复应补齐 happens-before，而不是依赖 x86 的强顺序。 |
| 9 | x86 的调优参数能直接搬到 ARM 吗？ | GC/锁/Safepoint 的大多数共享参数可以；SIMD/扩展指令参数不行：x86 是 `UseAVX` 等，AArch64 是 `UseSVE`/`UseLSE`/NEON 相关开关。 |
| 10 | Linux 上的 Safepoint polling 机制在 ARM 上一样吗？ | 一样。共享 `SafepointSynchronize` 逻辑；Linux x86 与 AArch64 信号处理器都判断 `SafepointMechanism::is_poll_address`，命中后转 poll stub。 |

### D.8 Mermaid 图：同一份 JMM，两套 CPU 端口

```mermaid
flowchart TD
    JMM["JMM 语义：happens-before / volatile / final"] --> SHARE["HotSpot share 层"]
    SHARE --> LOCK["LockStack + ObjectMonitor 算法"]
    SHARE --> GC["G1 写前/写后屏障、ZGC load barrier 接口"]
    SHARE --> SP["Safepoint 停等与 polling 机制"]
    LOCK --> X86["cpu/x86 端口"]
    LOCK --> ARM["cpu/aarch64 端口"]
    GC --> X86
    GC --> ARM
    SP --> X86
    SP --> ARM
    X86 --> X1["TSO：StoreLoad 用 lock addl"]
    X86 --> X2["CAS：lock cmpxchg"]
    X86 --> X3["代码修改 fence：serialize 或 cpuid"]
    ARM --> A1["弱序：使用 acquire/release fence 与 dmb"]
    ARM --> A2["CAS：UseLSE 用 casal，否则 ldaxr/stlxr 重试"]
    ARM --> A3["代码修改 fence：isb"]
    X1 --> SAME["JMM 语义一致，指令与开销不同"]
    A1 --> SAME
    X2 --> SAME
    A2 --> SAME
    X3 --> SAME
    A3 --> SAME
```

---

## 附录 E：版本与变更记录

| 文档编号 | 日期 | 变更类型 | 变更摘要 |
|---|---|---|---|
| v1 | 2026-12-15 | 初稿 | 建立 JDK 26 源码面试稿：8 个高频主题、11 张 Mermaid 图、40 条快问快答、源码索引与 15 分钟模拟面试脚本 |
| v2 | 2026-12-15 | 增补 | 新增附录 D：x86_64 与 AArch64（ARM64）对比，覆盖内存模型、锁与 CAS、G1/ZGC 屏障、ZGC 有色指针编码、JIT/SIMD、代码修改 fence、10 条快问快答与 1 张 Mermaid 图；原变更记录顺延为附录 E |
| v3 | 2026-12-17 | 大版本补全 | 按 pdai JVM 知识体系（6 大模块、20 个子页）新增第 9–17 章：覆盖矩阵与旧文纠偏、Class 文件/字节码/类加载/字节码增强、内存结构与对象模型、JMM/引用/终结机制、GC 基础与 CMS、G1/ZGC 进阶与调优参数、OOM/堆外内存/线程 Dump/工具、Agent/Attach/JDWP/Arthas、pdai 补全 60 问；新增 5 张 Mermaid 图，Q&A 合计 100 条 |

> 维护约定：新增章节、合并文档、大段重写或补充新主题时，递增文档编号（v1 → v2 → ...），并在上表追加一行；仅修正错别字、链接行号或目录锚点时不递增编号。
