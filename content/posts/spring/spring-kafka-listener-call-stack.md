---
title: "Spring Kafka @KafkaListener 源码调用栈"
date: 2026-11-29T14:34:21+08:00
lastmod: 2026-11-29T14:34:21+08:00
draft: false
categories: ["Spring"]
tags: ["Spring Kafka", "Kafka", "源码"]
order: 3
ShowToc: false
---
> 适用版本：当前仓库 `4.2.1-SNAPSHOT`
> 技术基线：Java 17+、Spring Framework 7.1、kafka-clients 4.4.0
> 源码链接均为仓库相对路径，行号基于当前 checkout；升级版本后可能发生偏移。
> 代码摘录为便于阅读做过删减，省略了日志、判空和防御性分支，关键控制流保持原样。

## 目录

- [1. 全局视角](#1-全局视角)
  - [1.1 组件关系](#11-组件关系)
  - [1.2 三个生命周期阶段](#12-三个生命周期阶段)
- [2. 装配期：从注解到容器](#2-装配期从注解到容器)
  - [2.1 @EnableKafka 的引导](#21-enablekafka-的引导)
  - [2.2 Bean 后置处理扫描](#22-bean-后置处理扫描)
  - [2.3 端点模型](#23-端点模型)
  - [2.4 Registrar 与 Registry](#24-registrar-与-registry)
  - [2.5 工厂创建容器](#25-工厂创建容器)
  - [2.6 适配器与 Handler 绑定](#26-适配器与-handler-绑定)
  - [2.7 装配期时序](#27-装配期时序)
- [3. 启动期：从容器到消费线程](#3-启动期从容器到消费线程)
  - [3.1 Registry 的 SmartLifecycle](#31-registry-的-smartlifecycle)
  - [3.2 两级容器与 concurrency](#32-两级容器与-concurrency)
  - [3.3 ListenerConsumer 的创建与订阅](#33-listenerconsumer-的创建与订阅)
  - [3.4 消费线程主循环](#34-消费线程主循环)
  - [3.5 启动期时序](#35-启动期时序)
- [4. 运行期：从 poll 到用户方法](#4-运行期从-poll-到用户方法)
  - [4.1 单条消息调用栈](#41-单条消息调用栈)
  - [4.2 pollAndInvoke](#42-pollandinvoke)
  - [4.3 记录分发](#43-记录分发)
  - [4.4 异常边界](#44-异常边界)
  - [4.5 适配器与参数解析](#45-适配器与参数解析)
  - [4.6 ack 与提交](#46-ack-与提交)
  - [4.7 运行期时序](#47-运行期时序)
- [5. 分支矩阵](#5-分支矩阵)
- [6. 设计要点与易错点](#6-设计要点与易错点)
- [7. DefaultErrorHandler 的 seek 与暂停重试机制](#7-defaulterrorhandler-的-seek-与暂停重试机制)
  - [7.1 为什么需要 seek](#71-为什么需要-seek)
  - [7.2 调用链与关键组件](#72-调用链与关键组件)
  - [7.3 失败计数与 BackOff](#73-失败计数与-backoff)
  - [7.4 两种 BackOffHandler](#74-两种-backoffhandler)
  - [7.5 容器侧的 seek 与 pause 协作](#75-容器侧的-seek-与-pause-协作)
  - [7.6 批量监听的重试与恢复](#76-批量监听的重试与恢复)
  - [7.7 事务回滚路径](#77-事务回滚路径)
  - [7.8 4.2 的关键修复](#78-42-的关键修复)
  - [7.9 参数速查](#79-参数速查)
- [8. 真实场景配置示例](#8-真实场景配置示例)
  - [8.1 场景一 订单事件消费](#81-场景一-订单事件消费)
  - [8.2 场景二 支付回调的不可重试异常](#82-场景二-支付回调的不可重试异常)
  - [8.3 场景三 批量库存同步](#83-场景三-批量库存同步)
  - [8.4 场景四 长延迟重试改用重试主题](#84-场景四-长延迟重试改用重试主题)
  - [8.5 场景五 事务消息与回滚重试](#85-场景五-事务消息与回滚重试)
  - [8.6 场景六 暂停式退避避免阻塞 poll](#86-场景六-暂停式退避避免阻塞-poll)
  - [8.7 选型对照](#87-选型对照)
  - [8.8 生产注意事项](#88-生产注意事项)
- [9. 设计模式与可借鉴实践](#9-设计模式与可借鉴实践)
  - [9.1 模式总览](#91-模式总览)
  - [9.2 模式索引表](#92-模式索引表)
  - [9.3 做得好的工程实践](#93-做得好的工程实践)
  - [9.4 借鉴时的边界](#94-借鉴时的边界)
  - [9.5 落地顺序](#95-落地顺序)
- [附录 A 关键类索引](#附录-a-关键类索引)
- [附录 B 行号速查](#附录-b-行号速查)

---

## 1. 全局视角

`@KafkaListener` 的完整生命周期可以拆成三个互不重叠的阶段：

| 阶段 | 触发点 | 核心动作 | 结束时状态 |
| --- | --- | --- | --- |
| 装配期 | `ApplicationContext` 刷新，`BeanPostProcessor` / `SmartInitializingSingleton` 回调 | 扫描注解、生成端点、创建容器与消息适配器 | `KafkaListenerEndpointRegistry` 持有全部容器 |
| 启动期 | `SmartLifecycle.start()`（上下文刷新末尾） | 创建 `KafkaConsumer`、订阅/分配分区、提交消费线程 | 每个子容器一个 poll 循环 |
| 运行期 | 消费线程 | poll、调用监听器、ack、错误处理、提交 offset | 持续消费，直到容器 stop |

### 1.1 组件关系

```mermaid
flowchart LR
    subgraph bootstrap[装配期]
        E["@EnableKafka"] --> S["KafkaListenerConfigurationSelector"]
        S --> BC["KafkaBootstrapConfiguration"]
        BC --> BPP["KafkaListenerAnnotationBeanPostProcessor"]
        BPP --> REG["KafkaListenerEndpointRegistrar"]
        REG --> RGY["KafkaListenerEndpointRegistry"]
        RGY --> F["ConcurrentKafkaListenerContainerFactory"]
        F --> CMC["ConcurrentMessageListenerContainer"]
    end

    subgraph runtime[运行期]
        CMC --> KMC["KafkaMessageListenerContainer"]
        KMC --> LC["ListenerConsumer"]
        LC --> AD["MessagingMessageListenerAdapter"]
        AD --> UM["用户 @KafkaListener 方法"]
    end

    LC --> KC["KafkaConsumer"]
    KC --> BROKER["Kafka Broker"]
```

几个容易混淆的职责边界：

- `KafkaListenerAnnotationBeanPostProcessor`（BPP）只负责“发现注解、生成端点”，不负责启动消费。
- `KafkaListenerEndpointRegistrar` 是 BPP 的内部字段，**不是 Spring Bean**，生命周期由 BPP 手动驱动。
- `KafkaListenerEndpointRegistry` 才是容器仓库，并由 Spring 当作 `SmartLifecycle` 统一启停。
- `ConcurrentMessageListenerContainer` 是并发编排壳，真正的 poll 循环在 `KafkaMessageListenerContainer$ListenerConsumer.run()`。

### 1.2 三个生命周期阶段

```mermaid
flowchart TB
    A["扫描 @KafkaListener<br/>生成 Endpoint"] --> B["registerListenerContainer<br/>创建容器 + 适配器"]
    B --> C["SmartLifecycle.start<br/>创建 Consumer 并订阅"]
    C --> D["ListenerConsumer.run<br/>poll → 调用 → ack"]
    D --> D
```

---

## 2. 装配期：从注解到容器

### 2.1 @EnableKafka 的引导

[`EnableKafka`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/EnableKafka.java#L236) 只做一件事：导入配置选择器。

```java
// EnableKafka.java:235
@Import(KafkaListenerConfigurationSelector.class)
public @interface EnableKafka {
}
```

[`KafkaListenerConfigurationSelector.selectImports`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerConfigurationSelector.java#L24) 是 `DeferredImportSelector`，把引导配置尽量晚地导入，允许用户自定义 Bean 覆盖默认实现：

```java
// KafkaListenerConfigurationSelector.java:24-26
public String[] selectImports(AnnotationMetadata importingClassMetadata) {
    return new String[] { KafkaBootstrapConfiguration.class.getName() };
}
```

[`KafkaBootstrapConfiguration`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaBootstrapConfiguration.java#L31) 只注册两个基础设施 Bean：

```java
// KafkaBootstrapConfiguration.java:36-46（整理）
registry.registerBeanDefinition(KAFKA_LISTENER_ANNOTATION_PROCESSOR_BEAN_NAME,
        new RootBeanDefinition(KafkaListenerAnnotationBeanPostProcessor.class));

registry.registerBeanDefinition(KAFKA_LISTENER_ENDPOINT_REGISTRY_BEAN_NAME,
        new RootBeanDefinition(KafkaListenerEndpointRegistry.class));
```

Bean 名常量定义在 [`KAFKA_LISTENER_ANNOTATION_PROCESSOR_BEAN_NAME`](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerConfigUtils.java#L23)。

### 2.2 Bean 后置处理扫描

入口是 [`KafkaListenerAnnotationBeanPostProcessor.postProcessAfterInitialization`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L376)。它会在每个 Bean 初始化完成后执行：

```java
// KafkaListenerAnnotationBeanPostProcessor.java:376-398（整理）
public Object postProcessAfterInitialization(final Object bean, final String beanName) {
    buildEnhancer();
    Class<?> targetClass = AopUtils.getTargetClass(bean);   // 取 AOP 代理背后的目标类
    Collection<KafkaListener> classLevelListeners = findListenerAnnotations(targetClass);

    Map<Method, Set<KafkaListener>> annotatedMethods = MethodIntrospector.selectMethods(
            targetClass, /* 查找带 @KafkaListener 的方法 */);

    if (!annotatedMethods.isEmpty()) {
        for (Map.Entry<Method, Set<KafkaListener>> entry : annotatedMethods.entrySet()) {
            for (KafkaListener listener : entry.getValue()) {
                processKafkaListener(listener, entry.getKey(), bean, beanName);
            }
        }
    }
    // 类级 @KafkaListener + @KafkaHandler 走另一条分支
}
```

两种声明方式生成不同的端点：

| 声明方式 | 端点类型 | Handler 适配方式 |
| --- | --- | --- |
| 方法上 `@KafkaListener` | [`MethodKafkaListenerEndpoint`](../spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java#L51) | 单个 `InvocableHandlerMethod` 包装成 `HandlerAdapter` |
| 类上 `@KafkaListener` + 方法上 `@KafkaHandler` | [`MultiMethodKafkaListenerEndpoint`](../spring-kafka/src/main/java/org/springframework/kafka/config/MultiMethodKafkaListenerEndpoint.java#L34) | `DelegatingInvocableHandler` 按 payload 类型路由 |

方法级分支的调用链：

```text
processKafkaListener (487)
└─ processMainAndRetryListeners (502)
   ├─ 命中重试配置
   │  └─ processMainAndRetryListeners (516) → RetryTopicConfigurer.processMainAndRetryListeners
   └─ 未命中重试配置
      └─ processListener (637)
         ├─ processKafkaListenerAnnotation (653)   // 注解属性写入 endpoint
         └─ registrar.registerEndpoint(endpoint, factory)  // 650
```

[`processKafkaListenerAnnotation`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L653) 负责把注解属性逐项解析到端点：

```java
// KafkaListenerAnnotationBeanPostProcessor.java:653-692（整理）
endpoint.setBean(bean);
endpoint.setMessageHandlerMethodFactory(this.messageHandlerMethodFactory);
endpoint.setGroupId(getEndpointGroupId(kafkaListener, endpoint.getId()));

endpoint.setTopicPartitions(tps);
endpoint.setTopics(topics);
endpoint.setTopicPattern(resolvePattern(kafkaListener));
endpoint.setClientIdPrefix(resolveExpressionAsString(kafkaListener.clientIdPrefix(), "clientIdPrefix"));
endpoint.setConcurrency(resolveExpressionAsInteger(concurrency, "concurrency"));
endpoint.setAutoStartup(resolveExpressionAsBoolean(autoStartup, "autoStartup"));
endpoint.setBatchListener(Boolean.parseBoolean(kafkaListener.batch()));

resolveErrorHandler(endpoint, kafkaListener);
resolveContentTypeConverter(endpoint, kafkaListener);
resolveFilter(endpoint, kafkaListener);
resolveAckMode(endpoint, kafkaListener);
resolveContainerPostProcessor(endpoint, kafkaListener);
```

常用注解属性与源码位置：

| 属性 | 默认值 | 定义位置 |
| --- | --- | --- |
| `id` | `""`（自动生成） | [`KafkaListener.java:91`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java#L91) |
| `containerFactory` | `""`（回退默认工厂） | [`KafkaListener.java:102`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java#L102) |
| `topics` | `{}` | [`KafkaListener.java:113`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java#L113) |
| `groupId` | `""` | [`KafkaListener.java:171`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java#L171) |
| `clientIdPrefix` | `""` | [`KafkaListener.java:190`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java#L190) |
| `concurrency` | `""` | [`KafkaListener.java:212`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java#L212) |
| `autoStartup` | `""`（视为 true） | [`KafkaListener.java:230`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java#L230) |
| `batch` | `""` | [`KafkaListener.java:294`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java#L294) |
| `ackMode` | `""`（容器默认 BATCH） | [`KafkaListener.java:346`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListener.java#L346) |

### 2.3 端点模型

端点继承体系的核心是 [`AbstractKafkaListenerEndpoint`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L60)，它保存与传输无关的配置（topics、groupId、ackMode、filter、errorHandler 等），子类负责“如何创建消息适配器”：

```java
// AbstractKafkaListenerEndpoint.java:530（抽象方法）
protected abstract MessagingMessageListenerAdapter<K, V> createMessageListener(
        MessageListenerContainer container, @Nullable MessageConverter messageConverter);
```

`MethodKafkaListenerEndpoint` 额外持有 `bean` 与 `method`，并在 [createMessageListener](../spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java#L163) 中绑定方法：

```java
// MethodKafkaListenerEndpoint.java:163-181（整理）
MessagingMessageListenerAdapter<K, V> messageListener =
        createMessageListenerInstance(messageConverter);
messageListener.setHandlerMethod(configureListenerAdapter(messageListener));
```

适配器实例的选择在 [createMessageListenerInstance](../spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java#L199)：

| 条件 | 适配器 |
| --- | --- |
| `isShareConsumer()` | `ShareRecordMessagingMessageListenerAdapter`（KIP-932 共享消费组） |
| `isBatchListener()` | `BatchMessagingMessageListenerAdapter` |
| 默认 | `RecordMessagingMessageListenerAdapter` |

### 2.4 Registrar 与 Registry

BPP 内部持有一个 registrar 字段：

```java
// KafkaListenerAnnotationBeanPostProcessor.java:182
private final KafkaListenerEndpointRegistrar registrar = new KafkaListenerEndpointRegistrar();
```

因此 [`KafkaListenerEndpointRegistrar`](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistrar.java#L39) 虽然是 `InitializingBean`，却不会由 Spring 容器调用，而是由 BPP 在 `afterSingletonsInstantiated()` 中手动触发：

```java
// KafkaListenerAnnotationBeanPostProcessor.java:310-342（整理）
public void afterSingletonsInstantiated() {
    this.registrar.setBeanFactory(this.beanFactory);

    // 1. 允许 KafkaListenerConfigurer 自定义 registrar
    for (KafkaListenerConfigurer configurer : ...) {
        configurer.configureKafkaListeners(this.registrar);
    }

    // 2. 注入 Registry，并设置默认容器工厂 Bean 名
    this.registrar.setEndpointRegistry(this.endpointRegistry);
    this.registrar.setContainerFactoryBeanName(this.defaultContainerFactoryBeanName); // kafkaListenerContainerFactory

    // 3. 此刻所有单例（含 AOP 代理）已就绪，真正创建容器
    this.registrar.afterPropertiesSet();
}
```

`afterPropertiesSet()` 批量注册所有暂存端点：

```java
// KafkaListenerEndpointRegistrar.java:178-196（整理）
public void afterPropertiesSet() {
    registerAllEndpoints();
}

protected void registerAllEndpoints() {
    for (KafkaListenerEndpointDescriptor descriptor : this.endpointDescriptors) {
        this.endpointRegistry.registerListenerContainer(
                descriptor.endpoint, resolveContainerFactory(descriptor));
    }
    this.startImmediately = true;   // 之后动态注册的端点会立即启动
}
```

容器工厂解析优先级（[resolveContainerFactory](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistrar.java#L202)）：

1. `@KafkaListener(containerFactory = "...")` 显式指定；
2. `KafkaListenerConfigurer` 在 registrar 上设置的默认工厂；
3. 默认 Bean 名 `kafkaListenerContainerFactory`；
4. 都没有则抛 `IllegalStateException`。

`registerEndpoint` 同时支持启动期暂存和运行期动态注册：

```java
// KafkaListenerEndpointRegistrar.java:230-247（整理）
public void registerEndpoint(KafkaListenerEndpoint endpoint,
        @Nullable KafkaListenerContainerFactory<?> factory) {
    KafkaListenerEndpointDescriptor descriptor =
            new KafkaListenerEndpointDescriptor(endpoint, factory);
    if (this.startImmediately) {
        // 上下文已启动：立即建容器并按需启动
        this.endpointRegistry.registerListenerContainer(descriptor.endpoint,
                resolveContainerFactory(descriptor), true);
    }
    else {
        this.endpointDescriptors.add(descriptor);
    }
}
```

Registry 侧以端点 id 为 key 存放容器：

```java
// KafkaListenerEndpointRegistry.java:254-291（整理）
public void registerListenerContainer(KafkaListenerEndpoint endpoint,
        KafkaListenerContainerFactory<?> factory, boolean startImmediately) {
    String id = endpoint.getId();
    ...
    MessageListenerContainer container = createListenerContainer(endpoint, factory);
    this.listenerContainers.put(id, container);
    ...
    if (startImmediately) {
        startIfNecessary(container);
    }
}
```

```java
// KafkaListenerEndpointRegistry.java:318-345（整理）
protected MessageListenerContainer createListenerContainer(KafkaListenerEndpoint endpoint,
        KafkaListenerContainerFactory<?> factory) {
    // 若端点持有 EndpointHandlerMethod 占位，先解析出真实 Bean 与方法
    ...
    MessageListenerContainer listenerContainer = factory.createListenerContainer(endpoint);
    if (listenerContainer instanceof InitializingBean initializingBean) {
        initializingBean.afterPropertiesSet();
    }
    ...
    return listenerContainer;
}
```

### 2.5 工厂创建容器

[`AbstractKafkaListenerContainerFactory.createListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java#L377) 是模板方法：

```java
// AbstractKafkaListenerContainerFactory.java:377-395（整理）
public C createListenerContainer(KafkaListenerEndpoint endpoint) {
    C instance = createContainerInstance(endpoint);       // 子类决定容器类型

    if (endpoint instanceof AbstractKafkaListenerEndpoint) {
        configureEndpoint((AbstractKafkaListenerEndpoint<K, V>) endpoint);  // 工厂级配置回填端点
    }

    if (Boolean.TRUE.equals(endpoint.getBatchListener())) {
        endpoint.setupListenerContainer(instance, this.batchMessageConverter);
    }
    else {
        endpoint.setupListenerContainer(instance, this.recordMessageConverter);
    }

    initializeContainer(instance, endpoint);              // 复制 ContainerProperties、错误处理器等
    customizeContainer(instance, endpoint);               // ContainerCustomizer
    return instance;
}
```

[`ConcurrentKafkaListenerContainerFactory`](../spring-kafka/src/main/java/org/springframework/kafka/config/ConcurrentKafkaListenerContainerFactory.java#L38) 额外处理并发度：

```java
// ConcurrentKafkaListenerContainerFactory.java:74-84（整理）
protected void initializeContainer(ConcurrentMessageListenerContainer<K, V> instance,
        KafkaListenerEndpoint endpoint) {
    super.initializeContainer(instance, endpoint);
    Integer conc = endpoint.getConcurrency();
    if (conc != null) {
        instance.setConcurrency(conc);
    }
    else if (this.concurrency != null) {
        instance.setConcurrency(this.concurrency);
    }
}
```

### 2.6 适配器与 Handler 绑定

端点最终通过 [`setupMessageListener`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L534) 把 `MessageListener` 放进容器的 `ContainerProperties`：

```java
// AbstractKafkaListenerEndpoint.java:517-527, 534-573（整理）
public void setupListenerContainer(MessageListenerContainer listenerContainer,
        @Nullable MessageConverter messageConverter) {
    setupMessageListener(listenerContainer, messageConverter);
}

private void setupMessageListener(MessageListenerContainer container,
        @Nullable MessageConverter messageConverter) {
    MessagingMessageListenerAdapter<K, V> adapter =
            createMessageListener(container, messageConverter);

    Object messageListener = adapter;
    if (this.recordFilterStrategy != null) {
        // 过滤策略在适配器外层再包一层
        messageListener = isBatchListener()
                ? new FilteringBatchMessageListenerAdapter<>(...)
                : new FilteringMessageListenerAdapter<>(...);
    }
    container.setupMessageListener(messageListener);
}
```

`MethodKafkaListenerEndpoint` 把用户方法包装成 [`HandlerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/HandlerAdapter.java#L26)：

```java
// MethodKafkaListenerEndpoint.java:183-191（整理）
protected HandlerAdapter configureListenerAdapter(MessagingMessageListenerAdapter<K, V> messageListener) {
    InvocableHandlerMethod invocableHandlerMethod =
            this.messageHandlerMethodFactory.createInvocableHandlerMethod(getBean(), getMethod());
    return new HandlerAdapter(invocableHandlerMethod);
}
```

多方法端点则在 [`MultiMethodKafkaListenerEndpoint.configureListenerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/config/MultiMethodKafkaListenerEndpoint.java#L102) 中构建 `DelegatingInvocableHandler`：

```java
// MultiMethodKafkaListenerEndpoint.java:100-119（整理）
for (Method method : this.methods) {
    InvocableHandlerMethod handler =
            messageHandlerMethodFactory.createInvocableHandlerMethod(getBean(), method);
    invocableHandlerMethods.add(handler);
    if (method.equals(this.defaultMethod)) {
        defaultHandler = handler;
    }
}
DelegatingInvocableHandler delegatingHandler =
        new DelegatingInvocableHandler(invocableHandlerMethods, defaultHandler, ...);
return new HandlerAdapter(delegatingHandler);
```

### 2.7 装配期时序

```mermaid
sequenceDiagram
    autonumber
    participant AC as ApplicationContext
    participant BPP as KafkaListenerAnnotationBeanPostProcessor
    participant REG as KafkaListenerEndpointRegistrar
    participant RGY as KafkaListenerEndpointRegistry
    participant F as ConcurrentKafkaListenerContainerFactory
    participant C as ConcurrentMessageListenerContainer
    participant A as RecordMessagingMessageListenerAdapter

    AC->>BPP: postProcessAfterInitialization(bean)
    BPP->>BPP: 扫描 @KafkaListener / @KafkaHandler
    BPP->>REG: registerEndpoint(endpoint, factory)
    Note over REG: 启动期先暂存到 endpointDescriptors
    Note over AC,BPP: 所有单例创建完成后
    AC->>BPP: afterSingletonsInstantiated()
    BPP->>REG: afterPropertiesSet()
    REG->>RGY: registerListenerContainer(endpoint, factory)
    RGY->>F: createListenerContainer(endpoint)
    F->>C: createContainerInstance(endpoint)
    F->>C: endpoint.setupListenerContainer(container, converter)
    C->>A: new RecordMessagingMessageListenerAdapter(...)
    A-->>C: HandlerAdapter 绑定完成
    F->>C: initializeContainer(container, endpoint)
    C-->>RGY: 返回容器
    RGY->>RGY: listenerContainers.put(id, container)
```

装配期调用栈：

```text
ApplicationContext.refresh()
└─ BPP.postProcessAfterInitialization                     :376
   └─ BPP.processKafkaListener                            :487
      └─ BPP.processMainAndRetryListeners                 :502
         └─ BPP.processListener                           :637
            ├─ BPP.processKafkaListenerAnnotation         :653
            └─ Registrar.registerEndpoint                 :230
...
BPP.afterSingletonsInstantiated                           :310
└─ Registrar.afterPropertiesSet                           :178
   └─ Registrar.registerAllEndpoints                      :182
      └─ Registry.registerListenerContainer               :254
         └─ Registry.createListenerContainer              :318
            └─ Factory.createListenerContainer            :377
               ├─ Endpoint.setupListenerContainer         :517
               │  └─ Endpoint.setupMessageListener        :534
               │     └─ MethodEndpoint.createMessageListener  :163
               └─ Factory.initializeContainer             :430
```

---

## 3. 启动期：从容器到消费线程

### 3.1 Registry 的 SmartLifecycle

[`KafkaListenerEndpointRegistry`](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L68) 实现 `SmartLifecycle`，由 Spring 在上下文刷新末尾统一启动：

```java
// KafkaListenerEndpointRegistry.java:378-389（整理）
public void start() {
    for (MessageListenerContainer listenerContainer : getListenerContainers()) {
        startIfNecessary(listenerContainer);
    }
    this.running = true;
}
```

```java
// KafkaListenerEndpointRegistry.java:436-440
private void startIfNecessary(MessageListenerContainer listenerContainer) {
    if ((this.contextRefreshed && this.alwaysStartAfterRefresh)
            || listenerContainer.isAutoStartup()) {
        listenerContainer.start();
    }
}
```

`@KafkaListener(autoStartup = "false")` 的容器会在这里跳过，需要手动 `start()`。

### 3.2 两级容器与 concurrency

容器启动遵循模板方法：

```java
// AbstractMessageListenerContainer.java:512-526（整理）
public final void start() {
    checkGroupId();                 // 使用组管理但没有 group.id 时直接失败
    ...
    if (!isRunning()) {
        doStart();                  // 子类实现
        recordContainerStarted();   // 4.2 起记录 Micrometer 启动计数
    }
}
```

[`ConcurrentMessageListenerContainer.doStart`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java#L240) 按 `concurrency` 创建子容器：

```java
// ConcurrentMessageListenerContainer.java:240-263（整理）
protected void doStart() {
    if (!isRunning()) {
        checkTopics();
        setRunning(true);
        for (int i = 0; i < this.concurrency; i++) {
            KafkaMessageListenerContainer<K, V> container =
                    constructContainer(containerProperties, topicPartitions, i);
            configureChildContainer(i, container);
            ...
            container.start();      // 每个子容器一个消费线程
            this.containers.add(container);
        }
    }
}
```

因此 `concurrency = N` 的语义是：**N 个独立的 `KafkaMessageListenerContainer`、N 个 `KafkaConsumer`、N 个常驻消费线程**，而不是共享一个 consumer 的线程池。

### 3.3 ListenerConsumer 的创建与订阅

单消费者容器的 [`doStart`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L413)：

```java
// KafkaMessageListenerContainer.java:413-452（整理）
protected void doStart() {
    if (isRunning()) {
        return;
    }
    ...
    this.listenerConsumer = new ListenerConsumer(listener, listenerType, observationRegistry);
    setRunning(true);
    this.startLatch = new CountDownLatch(1);
    this.listenerConsumerFuture = consumerExecutor.submitCompletable(this.listenerConsumer);

    // 等待消费线程完成 initialize()
    if (!this.startLatch.await(containerProperties.getConsumerStartTimeout().toMillis(),
            TimeUnit.MILLISECONDS)) {
        publishConsumerFailedToStart();
    }
}
```

关键点：**Consumer 的创建和订阅发生在调用 `start()` 的线程里，而不是消费线程里**。见 [`ListenerConsumer`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L938) 构造函数：

```java
// KafkaMessageListenerContainer.java:938-977（整理）
ListenerConsumer(GenericMessageListener<?> listener, ListenerType listenerType,
        ObservationRegistry observationRegistry) {
    this.ackMode = determineAckMode();
    this.isRecordAck = this.ackMode.equals(AckMode.RECORD);
    ...
    this.consumer = KafkaMessageListenerContainer.this.consumerFactory.createConsumer(
            this.consumerGroupId,
            this.containerProperties.getClientId(),
            KafkaMessageListenerContainer.this.clientIdSuffix,
            consumerProperties);
    ...
    subscribeOrAssignTopics(this.consumer);   // 订阅或分配分区
}
```

[`subscribeOrAssignTopics`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1350) 有两条路径：

```java
// KafkaMessageListenerContainer.java:1352-1372（整理）
if (KafkaMessageListenerContainer.this.topicPartitions == null) {
    ConsumerRebalanceListener rebalanceListener = new ListenerConsumerRebalanceListener();
    if (topicPattern != null) {
        subscribingConsumer.subscribe(topicPattern, rebalanceListener);
    }
    else {
        subscribingConsumer.subscribe(Arrays.asList(topics), rebalanceListener);
    }
}
else {
    // 显式指定分区：不走消费组管理，直接 assign
    subscribingConsumer.assign(new ArrayList<>(this.definedPartitions.keySet()));
}
```

### 3.4 消费线程主循环

[`ListenerConsumer.run`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1432)：

```java
// KafkaMessageListenerContainer.java:1432-1448（整理）
public void run() {
    initialize();               // 线程名、ConsumerStartingEvent、seek 回调注册
    ...
    while (isRunning()) {
        handleAsyncFailure();   // 异步失败记录/异步重试
        pollAndInvoke();        // 核心循环
        ...
    }
}
```

[`initialize()`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1516) 完成后会释放 `startLatch`，所以 `container.start()` 返回时订阅已经提交给 broker，但首轮 poll 仍可能等待 rebalance。

### 3.5 启动期时序

```mermaid
sequenceDiagram
    autonumber
    participant AC as ApplicationContext
    participant RGY as KafkaListenerEndpointRegistry
    participant CMC as ConcurrentMessageListenerContainer
    participant KMC as KafkaMessageListenerContainer
    participant LC as ListenerConsumer
    participant EX as AsyncTaskExecutor
    participant K as KafkaConsumer

    AC->>RGY: SmartLifecycle.start()
    RGY->>CMC: start() / doStart()
    loop i in 0..concurrency-1
        CMC->>KMC: constructContainer + start()
        KMC->>KMC: AbstractMessageListenerContainer.start()
        KMC->>KMC: doStart()
        KMC->>LC: new ListenerConsumer(...)
        LC->>K: consumerFactory.createConsumer(...)
        LC->>K: subscribe(...) 或 assign(...)
        KMC->>EX: submitCompletable(listenerConsumer)
        EX->>LC: run() → initialize()
        LC-->>KMC: startLatch.countDown()
    end
```

---

## 4. 运行期：从 poll 到用户方法

### 4.1 单条消息调用栈

```text
KafkaMessageListenerContainer$ListenerConsumer.run()                  :1432
└─ pollAndInvoke()                                                     :1550
   ├─ doProcessCommits()                                              :1667   // 提交上一轮 ack
   ├─ doPoll() → pollConsumer() → consumer.poll(...)                   :1862 / :1915
   └─ invokeIfHaveRecords(records)                                    :1687
      └─ invokeListener(records)                                      :2471
         └─ invokeRecordListener(records)                             :2896
            └─ doInvokeWithRecords(records)                           :2996   // 逐条遍历
               └─ doInvokeRecordListener(cRecord, iterator)           :3190   // observation + 异常边界
                  ├─ invokeOnMessage(cRecord)                         :3281
                  │  └─ doInvokeOnMessage(cRecord)                    :3304   // recordInterceptor
                  │     └─ listener.onMessage(...)                    // 消息适配器
                  │        └─ RecordMessagingMessageListenerAdapter.onMessage :64
                  │           ├─ toMessagingMessage(...)              :440
                  │           └─ invoke(...)                          :446
                  │              └─ invokeHandler(...)                :498
                  │                 └─ HandlerAdapter.invoke(...)     :67
                  │                    └─ InvocableHandlerMethod.invoke(...)  // Spring Messaging
                  │                       └─ 用户 @KafkaListener 方法
                  └─ ackCurrent(cRecord)                              :3517   // 方法返回后登记 ack
```

> 上面右侧数字对应 [`KafkaMessageListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java) 中的行号；适配器行号见下文链接。

### 4.2 pollAndInvoke

[`pollAndInvoke`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1550) 每轮做四件事：

```java
// KafkaMessageListenerContainer.java:1550-1594（整理）
protected void pollAndInvoke() {
    doProcessCommits();             // 1. 提交上一轮累积的 ack
    fixTxOffsetsIfNeeded();
    idleBetweenPollIfNecessary();
    if (!this.seeks.isEmpty()) {
        processSeeks();             // 2. 处理 seek / rebalance
    }
    enforceRebalanceIfNecessary();
    pauseConsumerIfNecessary();
    ...
    ConsumerRecords<K, V> records = doPoll();   // 3. consumer.poll
    ...
    invokeIfHaveRecords(records);   // 4. 调用监听器
}
```

[`doPoll`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1862) 还负责 `subBatchPerPartition` 的子批次拆分、错误后 `remainingRecords` 的重投等；最底层是：

```java
// KafkaMessageListenerContainer.java:1915-1922（整理）
private ConsumerRecords<K, V> pollConsumer() {
    beforePoll();
    try {
        return this.consumer.poll(this.consumerPaused
                ? this.pollTimeoutWhilePaused
                : this.pollTimeout);
    }
    catch (WakeupException ex) {
        return ConsumerRecords.empty();   // stop() 通过 wakeup 打断阻塞 poll
    }
}
```

### 4.3 记录分发

[`invokeIfHaveRecords`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1687)：

```java
// KafkaMessageListenerContainer.java:1687-1698（整理）
private void invokeIfHaveRecords(@Nullable ConsumerRecords<K, V> records) {
    if (records != null && records.count() > 0) {
        this.receivedSome = true;
        notIdle();
        notIdlePartitions(records.partitions());
        invokeListener(records);
    }
    else {
        checkIdle();   // 发布 ListenerContainerIdleEvent
    }
}
```

[`invokeListener`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L2471) 在 record 与 batch 之间分叉：

```java
// KafkaMessageListenerContainer.java:2471-2477
private void invokeListener(final ConsumerRecords<K, V> records) {
    if (this.isBatchListener) {
        invokeBatchListener(records);
    }
    else {
        invokeRecordListener(records);
    }
}
```

record 模式逐条调用，[`doInvokeWithRecords`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L2996)：

```java
// KafkaMessageListenerContainer.java:2996-3015（整理）
private void doInvokeWithRecords(final ConsumerRecords<K, V> records) {
    Iterator<ConsumerRecord<K, V>> iterator = records.iterator();
    while (iterator.hasNext()) {
        final ConsumerRecord<K, V> cRecord = checkEarlyIntercept(iterator.next());
        if (cRecord == null) {
            continue;   // recordInterceptor 返回 null 表示过滤掉该记录
        }
        doInvokeRecordListener(cRecord, iterator);
        ...
    }
}
```

batch 模式则由 [`invokeBatchListener`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L2480) 处理整批，最终进入 `BatchMessagingMessageListenerAdapter` 的 [`onMessage(ConsumerRecords)`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/BatchMessagingMessageListenerAdapter.java#L141) 或 [`onMessage(List)`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/BatchMessagingMessageListenerAdapter.java#L156)。

### 4.4 异常边界

[`doInvokeRecordListener`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3190) 是单条记录的 observation 与异常边界：

```java
// KafkaMessageListenerContainer.java:3190-3248（整理）
private RuntimeException doInvokeRecordListener(ConsumerRecord<K, V> cRecord,
        Iterator<ConsumerRecord<K, V>> iterator) {
    Observation observation = KafkaListenerObservation.LISTENER_OBSERVATION.observation(...);
    observation.start();
    try {
        invokeOnMessage(cRecord);                 // 进入适配器与用户方法
        successTimer(sample, cRecord);
        recordInterceptAfter(cRecord, null);
    }
    catch (RuntimeException e) {
        failureTimer(sample, cRecord, e);
        recordInterceptAfter(cRecord, e);
        if (this.commonErrorHandler == null) {
            throw e;                              // 无错误处理器：异常抛回 run()，容器可能停止
        }
        invokeErrorHandler(cRecord, iterator, e); // 有错误处理器：重试 / seek / 死信
        commitOffsetsIfNeededAfterHandlingError(cRecord);
    }
    return null;
}
```

[`invokeOnMessage`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3281) 处理反序列化异常与 ack 登记：

```java
// KafkaMessageListenerContainer.java:3281-3298（整理）
private void invokeOnMessage(final ConsumerRecord<K, V> cRecord) {
    if (cRecord.value() instanceof DeserializationException ex) {
        throw ex;
    }
    ...
    doInvokeOnMessage(cRecord);
    if (this.nackSleepDurationMillis < 0 && !this.isManualImmediateAck) {
        ackCurrent(cRecord);
    }
    ...
}
```

[`doInvokeOnMessage`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3304) 根据监听器类型决定是否传入 `Acknowledgment`：

```java
// KafkaMessageListenerContainer.java:3304-3325（整理）
private void doInvokeOnMessage(final ConsumerRecord<K, V> recordArg) {
    ConsumerRecord<K, V> cRecord = recordArg;
    if (this.recordInterceptor != null) {
        cRecord = this.recordInterceptor.intercept(cRecord, this.consumer);
    }
    ...
    switch (this.listenerType) {
        case ACKNOWLEDGING_CONSUMER_AWARE ->
                this.listener.onMessage(cRecord,
                        this.isAnyManualAck ? new ConsumerAcknowledgment(cRecord) : null,
                        this.consumer);
        case CONSUMER_AWARE   -> this.listener.onMessage(cRecord, this.consumer);
        case ACKNOWLEDGING    -> this.listener.onMessage(cRecord, /* ack 或 null */);
        case SIMPLE           -> this.listener.onMessage(cRecord);
    }
}
```

只有 `AckMode.MANUAL` / `MANUAL_IMMEDIATE` 才会把 `Acknowledgment` 传给用户方法。

### 4.5 适配器与参数解析

[`RecordMessagingMessageListenerAdapter.onMessage`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java#L64)：

```java
// RecordMessagingMessageListenerAdapter.java:64-84（整理）
public void onMessage(ConsumerRecord<K, V> record, @Nullable Acknowledgment acknowledgment,
        @Nullable Consumer<?, ?> consumer) {
    Message<?> message = isConversionNeeded()
            ? toMessagingMessage(record, acknowledgment, consumer)
            : NULL_MESSAGE;          // 用户只接收 ConsumerRecord 时跳过转换
    invoke(record, acknowledgment, consumer, message);
}
```

[`toMessagingMessage`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L440) 调用消息转换器；[`invoke`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L446) 负责调用与返回值处理：

```java
// MessagingMessageListenerAdapter.java:446-460（整理）
protected void invoke(Object records, @Nullable Object acknowledgment,
        @Nullable Object consumer, final Message<?> message) {
    Object result = invokeHandler(records, acknowledgment, message, consumer);
    if (result != null && !(consumer instanceof ShareConsumer)) {
        // 非 void 返回值：按 replyTopic 发送回复（请求-应答基础）
        handleResult(result, records, (Acknowledgment) acknowledgment,
                (Consumer<?, ?>) consumer, message);
    }
}
```

[`invokeHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L498) 按方法签名选择参数组合：

```java
// MessagingMessageListenerAdapter.java:498-518（整理）
protected final Object invokeHandler(Object data, @Nullable Object acknowledgment,
        Message<?> message, @Nullable Object consumer) {
    Object ack = acknowledgment;
    if (ack == null && this.noOpAck && !(consumer instanceof ShareConsumer)) {
        ack = NO_OP_ACK;
    }
    if (data instanceof List && !this.isConsumerRecordList) {
        return this.handlerMethod.invoke(message, ack, consumer);
    }
    else if (this.hasMetadataParameter) {
        return this.handlerMethod.invoke(message, data, ack, consumer,
                AdapterUtils.buildConsumerRecordMetadata(data));
    }
    else {
        return this.handlerMethod.invoke(message, data, ack, consumer);
    }
}
```

随后进入 [`HandlerAdapter.invoke`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/HandlerAdapter.java#L67)：

```java
// HandlerAdapter.java:67-80（整理）
public Object invoke(Message<?> message, @Nullable Object... providedArgs) throws Exception {
    if (this.invokerHandlerMethod != null) {
        return this.invokerHandlerMethod.invoke(message, providedArgs);   // 单方法
    }
    else if (Objects.requireNonNull(this.delegatingHandler).hasDefaultHandler()) {
        ...
        return this.delegatingHandler.invoke(message, args);             // 多方法 + 默认方法
    }
    else {
        return this.delegatingHandler.invoke(message, providedArgs);     // 多方法按类型路由
    }
}
```

最终由 Spring Messaging 的 `InvocableHandlerMethod` 反射调用用户方法。参数解析器由 [`KafkaMessageHandlerMethodFactory.initArgumentResolvers`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaMessageHandlerMethodFactory.java#L51) 注册：

| 参数 | 解析器 |
| --- | --- |
| `@Payload` / 普通 payload | `KafkaNullAwarePayloadArgumentResolver`（[:58](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaMessageHandlerMethodFactory.java#L58)）；认 `KafkaNull` |
| Kotlin `suspend` 的续体 | `ContinuationHandlerMethodArgumentResolver`（[:55](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaMessageHandlerMethodFactory.java#L55)） |
| `ConsumerRecord` / `ConsumerRecords`、`Acknowledgment`、`Consumer`、`@Header` | Spring Messaging 默认解析器与 Spring Kafka 提供的解析器 |

### 4.6 ack 与提交

监听器返回后，容器登记 ack：

```java
// KafkaMessageListenerContainer.java:3517-3535（整理）
public void ackCurrent(final ConsumerRecord<K, V> cRecord, boolean commitRecovered) {
    if (this.isRecordAck && this.producer == null) {
        commitOffsets(buildSingleCommits(cRecord));     // RECORD：立即提交
    }
    else if (this.producer != null) {
        this.acks.add(cRecord);
        sendOffsetsToTransaction();                    // 事务模式：offsets 进入事务
    }
    else if (!this.autoCommit && (!this.isAnyManualAck || commitRecovered)) {
        this.acks.add(cRecord);                        // BATCH/COUNT/TIME：先记账
    }
}
```

提交发生在下一轮 poll 开头：

```java
// KafkaMessageListenerContainer.java:3556-3570（整理）
private void processCommits() {
    this.count += this.acks.size();
    handleAcks();
    if (this.isCountAck) { countAcks(); }
    if (this.isTimeAck)  { timedAcks(); }
    if (!this.isCountAck && !this.isTimeAck && !this.isManualImmediateAck) {
        commitIfNecessary();                           // 默认 BATCH 在此提交
        this.count = 0;
    }
}
```

默认 `AckMode.BATCH` 定义在 [`ContainerProperties.ackMode`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerProperties.java#L249)：

```java
// ContainerProperties.java:249
private AckMode ackMode = AckMode.BATCH;
```

各 ack 模式的提交时机：

| 模式 | 登记/提交时机 | 关键方法 |
| --- | --- | --- |
| `BATCH`（默认） | 每条 `ackCurrent` 入队，下一轮 poll 前提交 | `processCommits` → `commitIfNecessary`（[:3794](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3794)） |
| `RECORD` | 每条处理完立即提交 | `ackCurrent` → `commitOffsets`（[:3827](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3827)） |
| `COUNT` / `COUNT_TIME` | 累计条数/时间超过阈值提交 | `countAcks` / `timedAcks` |
| `TIME` | 时间超过阈值提交 | `timedAcks` |
| `MANUAL` | 用户调用 `Acknowledgment.acknowledge()` 后入队，下轮提交 | `ConsumerAcknowledgment` |
| `MANUAL_IMMEDIATE` | 用户调用后立即提交 | `ConsumerAcknowledgment` |

### 4.7 运行期时序

```mermaid
sequenceDiagram
    autonumber
    participant T as ListenerConsumer 线程
    participant KC as KafkaMessageListenerContainer
    participant AD as MessagingMessageListenerAdapter
    participant HM as HandlerAdapter
    participant U as 用户方法
    participant K as KafkaConsumer

    loop while (isRunning())
        T->>KC: pollAndInvoke()
        KC->>KC: doProcessCommits()（提交上一轮 ack）
        KC->>K: doPoll() → consumer.poll(timeout)
        K-->>KC: ConsumerRecords
        KC->>KC: invokeIfHaveRecords(records)
        KC->>KC: invokeListener → invokeRecordListener
        loop 每条 record
            KC->>KC: doInvokeRecordListener(record)
            KC->>KC: invokeOnMessage → doInvokeOnMessage
            KC->>AD: listener.onMessage(record, ack, consumer)
            AD->>AD: toMessagingMessage(record)
            AD->>HM: invokeHandler(...)
            HM->>U: 反射调用监听方法
            U-->>HM: 返回值（可选）
            HM-->>AD: result
            AD->>AD: handleResult(result)（有返回值则回复）
            KC->>KC: ackCurrent(record)
        end
    end
```

---

## 5. 分支矩阵

| 分支 | 触发条件 | 关键入口 |
| --- | --- | --- |
| 批量监听 | `@KafkaListener(batch = "true")` 或参数为 `List<ConsumerRecord>` / `ConsumerRecords` | [`invokeBatchListener`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L2480) |
| 事务监听 | 容器配置 `KafkaAwareTransactionManager` | [`invokeRecordListenerInTx`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L2911) |
| 非阻塞重试 | `@RetryableTopic` 或自定义 `RetryTopicConfiguration` | [`BPP.processMainAndRetryListeners`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L516) |
| 类级多方法 | 类上 `@KafkaListener` + 方法上 `@KafkaHandler` | [`MultiMethodKafkaListenerEndpoint`](../spring-kafka/src/main/java/org/springframework/kafka/config/MultiMethodKafkaListenerEndpoint.java#L34) |
| 共享消费组 | `ShareKafkaListenerContainerFactory` / KIP-932 | [`MethodKafkaListenerEndpoint.createMessageListenerInstance`](../spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java#L199) |
| 动态注册 | 运行期调用 registrar 或 `registry.registerListenerContainer(..., true)` | [`Registrar.registerEndpoint`](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistrar.java#L230) |
| 记录过滤 | `RecordFilterStrategy` | [`AbstractKafkaListenerEndpoint.recordFilterStrategy`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L543) |
| 请求-应答 | 监听方法有非 void 返回值 | [`MessagingMessageListenerAdapter.handleResult`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L576) |
| 异步返回 | 返回 `CompletableFuture` / `Mono` / Kotlin `suspend` | `MessagingMessageListenerAdapter.handleResult` 内的异步分支 |
| 错误处理 | 用户方法抛异常且配置了 `CommonErrorHandler` | [`doInvokeRecordListener`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3190) 的 catch |

---

## 6. 设计要点与易错点

1. **扫描时机与注册时机分离**
   `postProcessAfterInitialization` 只负责“发现并暂存端点”，真正建容器推迟到 `afterSingletonsInstantiated()`。这样能保证监听器 Bean 的 AOP 代理、`KafkaListenerConfigurer`、自定义 `MessageHandlerMethodFactory` 全部就绪。

2. **Registrar 不是 Bean**
   [`KafkaListenerEndpointRegistrar`](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistrar.java#L39) 是 BPP 的字段；它实现的 `InitializingBean` 回调由 BPP 手动调用，不要指望 Spring 自动回调。

3. **容器 ID 必须唯一**
   容器以 `@KafkaListener.id` 为 key 放入 Registry；未显式指定时自动生成 `org.springframework.kafka.KafkaListenerEndpointContainer#N`。重复 id 会在注册时断言失败。

4. **并发模型是“每容器一线程”**
   `ConcurrentMessageListenerContainer` 只做编排；真正 poll 的线程是 `KafkaMessageListenerContainer$ListenerConsumer`。`KafkaConsumer` 非线程安全，因此用户方法也运行在该线程。

5. **Consumer 在启动线程创建、订阅，在消费线程 poll**
   `ListenerConsumer` 构造函数中完成 `createConsumer` 与 `subscribe/assign`，随后才提交给 executor。因此 `start()` 返回时订阅已经发出，但首轮 poll 仍可能等待 rebalance。

6. **默认 `AckMode.BATCH` 不等于“处理完立即提交”**
   offset 在下一轮 `pollAndInvoke()` 开头的 `doProcessCommits()` 才提交。需要逐条提交用 `RECORD`，需要手动控制用 `MANUAL/MANUAL_IMMEDIATE`。

7. **异常是否终止容器取决于 `CommonErrorHandler`**
   未配置错误处理器时，监听器异常会从 `doInvokeRecordListener` 抛出，最终打断 `run()` 循环；配置 `DefaultErrorHandler` 后才进入重试、seek、死信流程。

8. **非 void 返回值会自动回复**
   `MessagingMessageListenerAdapter.invoke` 检测到非 null 返回值就调用 `handleResult`；这是 `ReplyingKafkaTemplate` 请求-应答能工作的基础。返回 `void` 不会触发。

9. **过滤与拦截器是两层**
   `RecordFilterStrategy` 在适配器外层包装 `FilteringMessageListenerAdapter`；`RecordInterceptor` 在容器 `doInvokeOnMessage` 中执行，可修改或返回 null 跳过记录。

10. **动态容器可绕过 `@KafkaListener`**
    运行期调用 `registerListenerContainer(..., true)` 或 registrar 的 `registerEndpoint`，可以直接创建并启动容器，适合多租户/动态 topic 场景。

---

## 7. DefaultErrorHandler 的 seek 与暂停重试机制

[`DefaultErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java#L42) 是 `CommonErrorHandler` 的默认实现，用来替代旧的 `SeekToCurrentErrorHandler`。它的核心不是“原地重试一条记录”，而是：

```text
监听器抛异常 → 退避 → 把分区 seek 回失败 offset（或暂停并保留本轮记录） → 下一次 poll 重新投递
```

理解这一点，才能理解 `BackOff`、`seekAfterError`、`BackOffHandler`、`BatchListenerFailedException` 这些参数的真实作用。

### 7.1 为什么需要 seek

Kafka 的消费位点是分区级、单调递增的游标。record listener 顺序处理记录，如果 offset=100 失败，而消费者已经 poll 到 200，那么“继续处理下一条”会直接跳过 100。因此只有两种选择：

| 策略 | 行为 | 优点 | 代价 |
| --- | --- | --- | --- |
| seek（默认） | `consumer.seek(tp, 100)`，下一轮 poll 从 100 重新拉取 | 状态简单，重启后仍可重放 | 同分区 100 之后的记录会一起重放，业务必须幂等 |
| 不 seek | `seekAfterError=false`，保留本轮 `remainingRecords`，暂停拉取并重新调用监听器 | 不重复网络拉取，offset 不回退 | 依赖内存中的本轮记录，暂停逻辑更复杂 |

`DefaultErrorHandler` 默认走第一条：`seekAfterError = true`，容器通过 [`seeksAfterHandling()`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java#L126) 告知容器“我会自己处理 seek”。

### 7.2 调用链与关键组件

单条记录失败时的完整调用链：

```text
KafkaMessageListenerContainer$ListenerConsumer.doInvokeRecordListener   :3190
└─ catch (RuntimeException e)
   └─ invokeErrorHandler(cRecord, iterator, e)                           :3380
      ├─ processCommits()                                               :3391   // 先提交失败记录之前的 offset
      └─ commonErrorHandler.handleRemaining(...)                         :3400
         └─ DefaultErrorHandler.handleRemaining(...)                     :154
            └─ SeekUtils.seekOrRecover(...)                              :198
               └─ SeekUtils.doSeeks(..., recovery = failureTracker)       :87
                  ├─ FailedRecordTracker.recovered(record, ...)           :195
                  │  ├─ nextBackOff != STOP
                  │  │  └─ backOffHandler.onNextBackOff(...)              :219    // 退避
                  │  └─ nextBackOff == STOP
                  │     └─ attemptRecovery(...)                           :275
                  │        └─ recoverer.accept(record, consumer, ex)      // DLT / 跳过
                  ├─ seekPartitions(consumer, offsets, logger)            :151    // 回到失败 offset
                  └─ !skipped → throw RecordInRetryException
      └─ commitOffsetsIfNeededAfterHandlingError(cRecord)                :3248   // 恢复/跳过后的 ack
```

关键分支在 [`invokeErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3380)：

```java
// KafkaMessageListenerContainer.java:3380-3424（整理）
if (this.commonErrorHandler.seeksAfterHandling()
        || rte instanceof CommitFailedException) {
    processCommits();                          // 已成功记录的 ack 先提交
    while (iterator.hasNext()) {
        retryRecords.add(iterator.next());     // 失败记录 + 本轮剩余记录
    }
    this.commonErrorHandler.handleRemaining(rte, retryRecords, this.consumer, ...);
}
else {
    boolean handled = this.commonErrorHandler.handleOne(rte, cRecord, this.consumer, ...);
    if (!handled) {
        // 不 seek：保留 remainingRecords，下一轮 poll 复用
        this.remainingRecords = new ConsumerRecords<>(records, Map.of());
        this.pauseForPending = true;
    }
}
```

因此在默认 `seekAfterError=true` 时，`DefaultErrorHandler` 走的是 `handleRemaining` 分支，而不是 `handleOne`。如果记录仍处于退避中，`seekOrRecover` 会抛出 `RecordInRetryException`，`doInvokeRecordListener` 捕获后直接返回，本轮不会再提交失败记录：

| 组件 | 职责 | 关键位置 |
| --- | --- | --- |
| `CommonErrorHandler` | 错误处理器契约；`seeksAfterHandling`、`handleOne`、`handleRemaining`、`isAckAfterHandle` | [`CommonErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CommonErrorHandler.java#L28) |
| `DefaultErrorHandler` | 组合 `FailedBatchProcessor` 与 fallback，默认 seek 语义 | [`DefaultErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java#L42) |
| `FailedRecordProcessor` | 退避、异常分类、`commitRecovered`、`seekAfterError` 等公共配置 | [`FailedRecordProcessor`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordProcessor.java#L32) |
| `FailedRecordTracker` | 按线程 + 分区 + offset 记录重试状态与恢复状态 | [`FailedRecordTracker`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordTracker.java#L43) |
| `SeekUtils` | 构造每分区 seek offset、执行 `consumer.seek`、触发恢复 | [`SeekUtils`](../spring-kafka/src/main/java/org/springframework/kafka/listener/SeekUtils.java#L41) |
| `BackOffHandler` | 退避动作：阻塞睡眠或暂停容器/分区 | [`BackOffHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/BackOffHandler.java#L19) |
| `ConsumerRecordRecoverer` | 退避耗尽后的恢复动作（DLT、落库、跳过） | [`DeadLetterPublishingRecoverer`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DeadLetterPublishingRecoverer.java#L60) |

### 7.3 失败计数与 BackOff

重试状态由 [`FailedRecordTracker`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordTracker.java#L43) 维护，粒度是 **线程 → 分区 → 失败 offset**：

```mermaid
flowchart TD
    A[监听器抛异常] --> B{异常被分类为可重试}
    B -- 否 --> R[立即调用 recoverer<br/>DLT 或跳过]
    B -- 是 --> C{BackOff 还有下一次}
    C -- 是 --> D[backOffHandler 执行退避]
    D --> E[seek 到失败 offset]
    E --> F[下一轮 poll 重新投递]
    F --> A
    C -- 否 --> R
    R --> G[seek 剩余记录<br/>并按 ack 模式提交]
```

```java
// FailedRecordTracker.java:195-231（整理）
public boolean recovered(ConsumerRecord<?, ?> record, Exception exception,
        MessageListenerContainer container, Consumer<?, ?> consumer) {
    TopicPartition tp = new TopicPartition(record.topic(), record.partition());

    // 1. BackOff 本身就是 STOP（或异常被判定为不可重试）→ 直接恢复
    if (this.noRetries && !isRetrying(currentThread, tp, record)) {
        BackOff newBackOff = determineBackOff(record, rootCause);
        if (newBackOff == this.backOff
                || newBackOff.start().nextBackOff() == BackOffExecution.STOP) {
            attemptRecovery(record, exception, tp, consumer);
            return true;
        }
    }

    // 2. 同一 offset：复用 BackOffExecution 并累加投递次数
    FailedRecord failedRecord = getFailedRecordInstance(record, exception, map, tp, null);
    this.retryListeners.forEach(rl ->
            rl.failedDelivery(record, exception, failedRecord.getDeliveryAttempts().get()));

    // 3. 取下一次退避时间
    long nextBackOff = failedRecord.getBackOffExecution().nextBackOff();
    if (nextBackOff != BackOffExecution.STOP) {
        this.backOffHandler.onNextBackOff(container, exception, nextBackOff);  // 退避
        return false;                                                          // 未恢复 → 调用方 seek
    }

    // 4. 退避耗尽 → 恢复（DLT / 跳过）
    attemptRecovery(record, exception, tp, consumer);
    map.remove(tp);
    return true;
}
```

几个容易混淆的计数规则：

| 规则 | 说明 | 位置 |
| --- | --- | --- |
| 默认退避 | `FixedBackOff(0, 9)`：最多 10 次投递，9 次重试，无延迟 | [`DEFAULT_MAX_FAILURES` / `DEFAULT_BACK_OFF`](../spring-kafka/src/main/java/org/springframework/kafka/listener/SeekUtils.java#L46) |
| 同一 offset | 复用 `BackOffExecution`，`deliveryAttempts` 累加 | [`getFailedRecordInstance`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordTracker.java#L238) |
| offset 变化 | 新 offset 重新创建一次退避序列 | 同上 |
| 异常类型变化 | 默认重置退避（`resetStateOnExceptionChange=true`） | [`setResetStateOnExceptionChange`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordProcessor.java#L114) |
| 不可重试异常 | 分类器返回 `FixedBackOff(0,0)`，首次失败直接恢复 | [`noRetriesForClassified`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordProcessor.java#L36)、[`addNotRetryableExceptions`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ExceptionClassifier.java#L140) |
| 恢复成功 | 调用 `RetryListener.recovered`，清空该分区状态 | [`attemptRecovery`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordTracker.java#L275) |
| 恢复失败 | 调用 `recoveryFailed`；若未设上限则重置状态并重新抛，记录重新进入 seek | 同上 |
| 恢复失败上限 | 4.2 起 `maxRecoveryFailures` 达到后跳过记录并提交 | [`setMaxRecoveryFailures`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordProcessor.java#L139)、[`recoveryFailuresExhausted`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordTracker.java#L298) |

> 默认 `DefaultErrorHandler()` 的 recoverer 只打印日志，不发送 DLT。生产环境通常必须显式传入 `DeadLetterPublishingRecoverer`，否则消息会在重试耗尽后被“静默跳过”。

### 7.4 两种 BackOffHandler

`BackOffHandler` 决定“退避期间做什么”。框架提供两种实现：

| 维度 | `DefaultBackOffHandler` | `ContainerPausingBackOffHandler` |
| --- | --- | --- |
| 退避方式 | 阻塞当前消费线程 | 暂停容器/分区，并定时恢复 |
| 退避期间是否继续 poll | 否 | 是，poll 返回空记录，心跳继续 |
| 影响范围 | 当前消费线程 | 默认暂停整个容器（该 consumer 的所有分区） |
| 主要风险 | 退避总时长超过 `max.poll.interval.ms` 会触发 rebalance | 同 consumer 的其他分区也被暂停，吞吐下降 |
| 适用场景 | 秒级短退避 | 几十秒到分钟级、希望保持心跳 |
| 源码 | [`DefaultBackOffHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultBackOffHandler.java#L19) | [`ContainerPausingBackOffHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerPausingBackOffHandler.java#L20) |

`DefaultBackOffHandler` 直接睡在消费线程上（可被 `stop()` 打断）：

```java
// DefaultBackOffHandler.java:22-34（整理）
public void onNextBackOff(MessageListenerContainer container, Exception exception, long nextBackOff) {
    if (container == null) {
        Thread.sleep(nextBackOff);
    }
    else {
        ListenerUtils.stoppableSleep(container, nextBackOff);   // 容器 stop 时提前唤醒
    }
}
```

`ContainerPausingBackOffHandler` 把退避交给 [`ListenerContainerPauseService`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ListenerContainerPauseService.java#L29)，由 `TaskScheduler` 定时恢复：

```java
// ContainerPausingBackOffHandler.java:35-48（整理）
public void onNextBackOff(MessageListenerContainer container, Exception exception, long nextBackOff) {
    if (container == null) {
        this.defaultBackOffHandler.onNextBackOff(container, exception, nextBackOff);
    }
    else {
        this.pauser.pause(container, Duration.ofMillis(nextBackOff));         // 暂停整个容器
    }
}

public void onNextBackOff(MessageListenerContainer container, TopicPartition partition, long nextBackOff) {
    this.pauser.pausePartition(container, partition, Duration.ofMillis(nextBackOff)); // 只暂停一个分区
}
```

```java
// ListenerContainerPauseService.java:69-83（整理）
public void pause(MessageListenerContainer container, Duration pauseDuration) {
    if (container.isPauseRequested()) {
        return;                                  // 已经暂停，避免重复调度
    }
    Instant resumeAt = Instant.now().plusMillis(pauseDuration.toMillis());
    container.pause();                           // 只设置暂停标志
    this.scheduler.schedule(() -> resume(container), resumeAt);
}
```

注意：`FailedRecordTracker` 调用的是 **container 级** 的 `onNextBackOff(container, exception, nextBackOff)`（[`:219`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordTracker.java#L219)），所以 `DefaultErrorHandler + ContainerPausingBackOffHandler` 暂停的是整个容器，而不是单个分区。分区级暂停由重试主题的 `ContainerPartitionPausingBackOffManager` 使用（[`RetryTopicConfigurationSupport.configurePartitionPausingFactory`](../spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationSupport.java#L318)）。

### 7.5 容器侧的 seek 与 pause 协作

容器里同时存在多种“暂停”语义，容易混淆：

| 暂停类型 | 触发者 | 标志/集合 | 恢复方式 |
| --- | --- | --- | --- |
| 用户暂停 | `container.pause()` / `pausePartition()` | `paused` / `pauseRequestedPartitions` | 用户显式 `resume()` |
| 退避暂停 | `ContainerPausingBackOffHandler` | 同上，由 `TaskScheduler` 恢复 | 定时 `resume()` / `resumePartition()` |
| 待处理记录暂停 | `seekAfterError=false` 或 `handleOne` 未处理 | `remainingRecords` + `pauseForPending` | 下一轮复用记录后自动恢复 |
| 异步 ack 暂停 | 手动 ack + 未完成的异步返回 | `offsetsInThisBatch` / `pausedForAsyncAcks` | ack 完成后恢复 |
| nack 睡眠暂停 | `Acknowledgment.nack(sleep)` | `pausedForNack` + `nackWakeTimeMillis` | 睡眠时间到后恢复 |

消费循环在 poll 前调用 `pauseConsumerIfNecessary()`：

```java
// KafkaMessageListenerContainer.java:2028-2050（整理）
private void doPauseConsumerIfNecessary() {
    if (!this.pausedForNack.isEmpty()) {
        return;                                   // nack 睡眠期间不重复处理
    }
    if (this.offsetsInThisBatch != null && !this.offsetsInThisBatch.isEmpty()) {
        this.pausedForAsyncAcks = true;           // 异步 ack 未完成
    }
    if (!this.consumerPaused && (isPauseRequested() || this.pausedForAsyncAcks)
            || this.pauseForPending) {
        Collection<TopicPartition> assigned = getAssignedPartitions();
        this.consumer.pause(assigned);            // KafkaConsumer.pause，poll 仍会心跳
        this.consumerPaused = true;
        this.pauseForPending = false;
        publishConsumerPausedEvent(assigned, ...);
    }
}
```

`seekAfterError=false` 时，容器不会 seek，而是把本轮失败记录及其之后的记录放进 `remainingRecords`，并设置 `pauseForPending`。下一轮 `doPoll()` 在消费者恢复后直接复用这批记录（[`doPoll`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1862)）。如果暂停期间 poll 仍返回了新记录，容器会触发 emergency stop，避免静默丢消息（[`:1899`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1899)）。

另外，[`ContainerProperties.pauseImmediate`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerProperties.java#L1094) 为 `true` 时，暂停请求会在当前 record 循环中立即生效：剩余记录被放入 `remainingRecords`，循环提前结束（[`checkImmediatePause`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3053)）。

### 7.6 批量监听的重试与恢复

批量监听走 [`FailedBatchProcessor`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedBatchProcessor.java#L57)，核心约定是：

1. 监听器用 [`BatchListenerFailedException`](../spring-kafka/src/main/java/org/springframework/kafka/listener/BatchListenerFailedException.java#L59) 指出失败记录（`record` 或 `index`）；
2. 失败记录之前的 offset 先提交；
3. 从失败记录开始 seek，重新投递；
4. 退避耗尽后，只把失败记录交给 recoverer（DLT），其余记录继续重放；
5. 如果不是 `BatchListenerFailedException`，交给 fallback 处理器重放整批。

```java
// FailedBatchProcessor.java:227-270（整理）
private ConsumerRecords<K, V> seekOrRecover(Exception thrownException, ConsumerRecords<?, ?> data,
        Consumer consumer, MessageListenerContainer container, int index) {
    List<ConsumerRecord<?, ?>> remaining = new ArrayList<>();
    Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
    for (ConsumerRecord<?, ?> datum : data) {
        if (index-- > 0) {
            offsets.put(tp(datum), offset(datum.offset() + 1));   // 失败记录之前先提交
        }
        else {
            remaining.add(datum);                                  // 失败记录及之后重放
        }
    }
    commit(consumer, container, offsets);

    if (isSeekAfterError()) {
        SeekUtils.seekOrRecover(thrownException, remaining, consumer, container, false,
                getFailureTracker(), this.logger, getLogLevel());  // 内部会尝试恢复第一条
        commit(consumer, container, offsetOf(remaining.get(0)));   // 恢复成功后提交该条
        if (remaining.size() > 1) {
            throw new KafkaException("Seek to current after exception");
        }
    }
    ...
}
```

`BatchListenerFailedException` 的语义有一个重要前提（源码 javadoc 明确警告）：**失败记录之前的记录必须已经“完整且不可逆地处理完成”**。如果批量内并行处理、多阶段流水线或事务尚未提交，不应抛 `BatchListenerFailedException`，否则会错误地提交尚未完成副作用的前置记录；此时应抛普通 `RuntimeException`，让整批重放（[`FailedBatchProcessor` 类注释](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedBatchProcessor.java#L39)）。

4.2 起，批量监听成功后会只清理本批次涉及分区的重试状态：

```java
// KafkaMessageListenerContainer.java:2570-2577（整理）
if (this.batchFailed) {
    this.batchFailed = false;
    if (this.commonErrorHandler != null) {
        this.commonErrorHandler.clearThreadStateFor(records.partitions());  // 只清理本批分区
    }
    getAfterRollbackProcessor().clearThreadState();
}
```

修复的问题是：同一 consumer 上 A 分区持续失败、B 分区批次成功时，B 的成功不应重置 A 的重试计数，否则 A 的坏记录可能永远到不了 DLT。

### 7.7 事务回滚路径

只要容器配置了 `transactionTemplate`，record 监听就走事务分支，异常不再进入 `DefaultErrorHandler`，而是进入 `AfterRollbackProcessor`：

```text
invokeRecordListenerInTx                                        :2911
└─ invokeInTransaction                                          :2950
   └─ doInvokeRecordListener / 用户方法抛异常
      └─ recordAfterRollback(iterator, cRecord, ex)             :2965
         └─ afterRollbackProcessor.process(...)                 :2978/2984
```

[`DefaultAfterRollbackProcessor.process`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultAfterRollbackProcessor.java#L161) 的核心：

```java
// DefaultAfterRollbackProcessor.java:161-185（整理）
public void process(List<ConsumerRecord<K, V>> records, Consumer<K, V> consumer,
        MessageListenerContainer container, Exception exception, boolean recoverable, EOSMode eosMode) {
    if (SeekUtils.doSeeks(records, consumer, exception, recoverable,
            getFailureTracker(), container, this.logger)
            && isCommitRecovered()
            && this.kafkaTemplate.isTransactional()) {
        // 恢复成功且处于事务：把恢复记录的 offset 发给事务
        this.kafkaTemplate.sendOffsetsToTransaction(offsets, consumer.groupMetadata());
    }
    ...
}
```

关键点：

- `DefaultErrorHandler` 管的是“监听器异常”；事务场景的“回滚后处理”由 `AfterRollbackProcessor` 管，两者不要混用。
- `setCommitRecovered(true)` 时，`isProcessInTransaction()` 返回 `true`（[`:236`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultAfterRollbackProcessor.java#L236)），容器会把恢复动作放进新事务，并通过事务模板发送 offset。
- 如果 recoverer 持续失败，事务会回滚，记录会被重新投递；可配合 `maxRecoveryFailures` 或外部告警避免无限循环。

### 7.8 4.2 的关键修复

**1. `maxRecoveryFailures`：恢复器持续失败时不再无限重投**

在 4.2 之前，如果 DLT 不可用，`attemptRecovery` 抛出的异常会让记录重新进入 seek，形成“DLT 一直失败 → 一直重投”的循环。4.2 新增 [`setMaxRecoveryFailures`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordProcessor.java#L139)：

```java
// FailedRecordTracker.java:298-320（整理）
private boolean recoveryFailuresExhausted(ConsumerRecord<?, ?> record, TopicPartition tp,
        RuntimeException failure) {
    if (this.maxRecoveryFailures == Integer.MAX_VALUE || SeekUtils.isBackoffException(failure)) {
        return false;
    }
    int count = recoveryFailure.increment();                 // 按线程 + 分区 + offset 计数
    if (count < this.maxRecoveryFailures) {
        return false;
    }
    logger.error(failure, () -> "Recovery failed " + count + " times; skipping the record");
    return true;                                             // 视为已恢复，跳过并提交 offset
}
```

注意：达到上限时只是“跳过记录”，`RetryListener.recovered` 不会被调用，`recoveryFailed` 仍然每次都会调用，方便监控。

**2. `clearThreadStateFor(Collection<TopicPartition>)`：按分区清理重试状态**

4.2 新增 [`CommonErrorHandler.clearThreadStateFor`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CommonErrorHandler.java#L163)，容器在批量成功后只清理本批次涉及的分区（见 7.6），避免“健康分区重置失败分区计数”。

**3. 协作式 rebalance 下 nack 暂停不再卡死**

批量监听调用 `Acknowledgment.nack(index, Duration.ofSeconds(30))` 时，容器会暂停 `pausedForNack` 中的分区并等待睡眠结束。若睡眠期间发生协作式 rebalance，新分区可能被分配给本 consumer。修复前：

- 新分区没有被纳入 nack 暂停范围，继续消费；
- 新分区上的记录再次 nack 时，`pauseForNackSleep()` 会把“已经暂停的分区”从 `pausedForNack` 中移除，包括第一次 nack 暂停的分区；
- 睡眠结束后只恢复新分区，旧分区永久保持暂停。

修复对应提交 `34e2393db`，两处改动：

```java
// KafkaMessageListenerContainer.java:3148-3173（整理）
Set<TopicPartition> alreadyPaused = this.consumer.paused();
Set<TopicPartition> pausedForOtherReasons = new HashSet<>(alreadyPaused);
pausedForOtherReasons.removeAll(this.pausedForNack);   // 只排除“非 nack 原因”的暂停
this.pausedForNack.addAll(assigned);
this.pausedForNack.removeAll(pausedForOtherReasons);   // 保留此前的 nack 暂停
this.consumer.pause(this.pausedForNack);
```

```java
// KafkaMessageListenerContainer.java:4329-4335（整理）
if (this.nackWakeTimeMillis > 0) {
    Set<TopicPartition> newlyAssignedForNack = new HashSet<>(partitions);
    newlyAssignedForNack.removeAll(this.consumer.paused());
    this.pausedForNack.addAll(newlyAssignedForNack);   // 睡眠期间新分配的分区也纳入
}
```

> 这只影响 `Acknowledgment.nack(sleep)` 的暂停；`DefaultErrorHandler` 的退避暂停走的是 `isPauseRequested()` 路径，两者通过 `consumer.paused()` 集合协同。

### 7.9 参数速查

| 参数/方法 | 默认值 | 作用 | 位置 |
| --- | --- | --- | --- |
| `DefaultErrorHandler(recoverer, backOff)` | recoverer 仅打日志；`FixedBackOff(0, 9)` | 构造错误处理器 | [`DefaultErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java#L80) |
| `setBackOffFunction` | `null`（用默认 BackOff） | 按记录/异常动态选择退避 | [`setBackOffFunction`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordProcessor.java#L89) |
| `addNotRetryableExceptions` | 无 | 这些异常首次失败直接恢复 | [`addNotRetryableExceptions`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ExceptionClassifier.java#L140) |
| `setResetStateOnExceptionChange` | `true` | 异常类型变化时重置退避 | [`setResetStateOnExceptionChange`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordProcessor.java#L114) |
| `setSeekAfterError` | `true` | `false` 时暂停并复用本轮记录，不 seek | [`setSeekAfterError`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordProcessor.java#L177) |
| `setAckAfterHandle` | `true` | 错误处理完成后由容器提交 offset | [`setAckAfterHandle`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java#L121) |
| `setCommitRecovered` | `false` | 恢复后提交 offset；要求 `MANUAL_IMMEDIATE` | [`setCommitRecovered`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java#L111) |
| `setMaxRecoveryFailures` | `Integer.MAX_VALUE` | 恢复器连续失败上限，达到后跳过 | [`setMaxRecoveryFailures`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordProcessor.java#L139) |
| `setRetryListeners` | 无 | 监听 `failedDelivery` / `recovered` / `recoveryFailed` | [`setRetryListeners`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordProcessor.java#L149) |
| `DefaultErrorHandler(recoverer, backOff, backOffHandler)` | `DefaultBackOffHandler` | 通过三参构造器指定退避动作 | [`DefaultErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java#L92) |
| `deliveryAttemptHeader` | 容器属性默认 `false` | 是否注入 `KafkaHeaders.DELIVERY_ATTEMPT` | [`setDeliveryAttemptHeader`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerProperties.java#L903) |

---

## 8. 真实场景配置示例

以下示例使用 Spring Boot 自动装配：`spring.kafka.*` 负责 ConsumerFactory、ProducerFactory 与默认 `kafkaListenerContainerFactory`；**当容器中存在唯一的 `CommonErrorHandler` Bean 时，Boot 会把它设置到默认容器工厂**。如果自定义了 `ConcurrentKafkaListenerContainerFactory`，需要显式 `factory.setCommonErrorHandler(handler)`。

### 8.1 场景一 订单事件消费

**业务**：订单服务消费 `order-events`，写订单库。数据库连接超时、死锁属于瞬时异常；订单不存在、参数非法属于不可重试异常。重试耗尽后进入 `order-events-dlt`，由 DLT 消费者告警并落库，等待人工或定时重放。

```java
@Configuration
class OrderErrorHandlingConfig {

    private static final Logger log = LoggerFactory.getLogger(OrderErrorHandlingConfig.class);

    @Bean
    DefaultErrorHandler orderErrorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        // 默认目标：<原 topic>-dlt，且使用原分区号
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(kafkaTemplate);
        recoverer.setFailIfSendResultIsError(true);                 // DLT 发送失败要抛异常
        recoverer.setWaitForSendResultTimeout(Duration.ofSeconds(5));

        // 最多重试 4 次：1s、2s、4s、8s
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(4);
        backOff.setInitialInterval(1_000);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(8_000);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(
                OrderNotFoundException.class,
                IllegalArgumentException.class);                   // 业务错误不重试，直接 DLT
        handler.setRetryListeners((record, ex, deliveryAttempt) ->
                log.warn("order retry {} for {}-{}@{}", deliveryAttempt,
                        record.topic(), record.partition(), record.offset(), ex));
        return handler;
    }

    @Bean
    NewTopic orderEventsDlt() {
        // DLT 分区数建议不小于源 topic，避免分区映射时降级
        return TopicBuilder.name("order-events-dlt")
                .partitions(6)
                .replicas(3)
                .build();
    }
}
```

```java
@Component
class OrderEventListener {

    private final OrderService orderService;

    @KafkaListener(id = "order-listener", topics = "order-events",
            groupId = "order-service", concurrency = "3")
    void onOrder(OrderEvent event) {
        orderService.handle(event);   // 抛出的异常交给 DefaultErrorHandler
    }
}
```

```java
@Component
class OrderDltListener {

    @KafkaListener(id = "order-dlt-listener", topics = "order-events-dlt",
            groupId = "order-dlt-monitor")
    void onDlt(ConsumerRecord<String, OrderEvent> record,
            @Header(KafkaHeaders.DLT_ORIGINAL_TOPIC) String sourceTopic,
            @Header(KafkaHeaders.DLT_ORIGINAL_PARTITION) int sourcePartition,
            @Header(KafkaHeaders.DLT_ORIGINAL_OFFSET) long sourceOffset,
            @Header(KafkaHeaders.DLT_EXCEPTION_FQCN) String exceptionType) {
        log.error("order moved to DLT: {} concurrency={} {}-{}@{}, exception={}",
                sourceTopic, sourcePartition, record.key(), record.partition(),
                sourceOffset, exceptionType);
        dltRepository.save(record);   // 落库，供人工/定时重放；重放必须幂等
    }
}
```

`application.yml`：

```yaml
spring:
  kafka:
    bootstrap-servers: kafka-1:9092,kafka-2:9092,kafka-3:9092
    consumer:
      group-id: order-service
      key-deserializer: org.apache.kafka.common.serialization.StringDeserializer
      # 毒丸消息：反序列化失败也包装成记录，交给 ErrorHandler/DLT
      value-deserializer: org.springframework.kafka.support.serializer.ErrorHandlingDeserializer
      properties:
        spring.deserializer.value.delegate.class: org.springframework.kafka.support.serializer.JsonDeserializer
        spring.json.trusted.packages: com.example.order.event
        max.poll.interval.ms: 300000          # 阻塞式退避总时长必须小于该值
    listener:
      ack-mode: batch
      concurrency: 3
      missing-topics-fatal: true
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
```

对应机制：

- 第 1 次失败创建 `FailedRecord`，后续按 1s/2s/4s/8s 退避（7.3、7.4）；
- 第 5 次投递仍失败 → `attemptRecovery` 调用 DLT recoverer（7.3）；
- DLT 发布成功后 seek 剩余记录，容器在 `commitOffsetsIfNeededAfterHandlingError` 中提交失败记录（7.2、7.5）；
- `OrderNotFoundException` 等分类为不可重试，首次失败直接 DLT（7.3 的 `noRetriesForClassified`）。

### 8.2 场景二 支付回调的不可重试异常

**业务**：支付回调重复通知、订单已关闭、签名不合法等属于“重试也不会成功”的错误。若仍走默认 9 次重试，只会阻塞分区、放大日志。应显式分类：

```java
@Bean
DefaultErrorHandler paymentErrorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
    DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);
    DefaultErrorHandler handler = new DefaultErrorHandler(
            recoverer, new FixedBackOff(1_000, 3));

    // 业务不可重试：首次失败立即恢复（DLT）
    handler.addNotRetryableExceptions(
            InvalidSignatureException.class,
            OrderAlreadyClosedException.class,
            DuplicatePaymentException.class);

    // 限流异常使用更长的退避，其余异常沿用默认 BackOff
    handler.setBackOffFunction((record, ex) ->
            ex instanceof RateLimitException ? new FixedBackOff(5_000, 5) : null);

    return handler;
}
```

注意两点：

1. 不可重试异常仍然需要 recoverer。没有 DLT 时，`DefaultErrorHandler` 的默认 recoverer 只是打日志并跳过，业务上等于“丢消息”。
2. 重复消息的幂等应由业务唯一键保证；重试和 DLT 重放都可能是 at-least-once。

### 8.3 场景三 批量库存同步

**业务**：一次拉取 500 条库存变更，逐条校验。某条 SKU 非法时，希望“前面的记录不重复、后面的记录继续”，并把坏记录送 DLT。

```java
@Component
class InventoryBatchListener {

    @KafkaListener(id = "inventory-batch", topics = "inventory-events",
            groupId = "inventory-service", batch = "true", concurrency = "2")
    void onBatch(List<InventoryEvent> events) {
        for (int i = 0; i < events.size(); i++) {
            InventoryEvent event = events.get(i);
            try {
                inventoryService.apply(event);
            }
            catch (InvalidSkuException ex) {
                // 明确告诉容器：第 i 条失败，之前的记录可以提交
                throw new BatchListenerFailedException("invalid sku: " + event.sku(), event);
            }
            catch (Exception ex) {
                // 无法确定前置记录是否已完成副作用：整批重放更安全
                throw new IllegalStateException("inventory batch failed", ex);
            }
        }
    }
}
```

行为拆解：

- `BatchListenerFailedException` 携带 record 或 index（[构造器](../spring-kafka/src/main/java/org/springframework/kafka/listener/BatchListenerFailedException.java#L59)）；
- 失败记录之前的 offset 提交，失败记录开始 seek 重试（7.6）；
- 退避耗尽后，只把这条坏记录发送 DLT，其余记录继续；
- 若并行处理（如 `parallelStream`）或事务尚未提交，**不要**用 `BatchListenerFailedException`，否则会错误提交未完成副作用的前置记录（[源码警告](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedBatchProcessor.java#L39)）。

### 8.4 场景四 长延迟重试改用重试主题

**业务**：对接第三方物流 API，故障恢复可能需要 30 分钟。`DefaultErrorHandler` 的退避会占用或暂停主 topic 的分区，长延迟会严重阻塞订单事件。此时改用非阻塞重试主题：

```java
@Component
class ThirdPartySyncListener {

    @RetryableTopic(
            attempts = "5",                                        // 1 次主投递 + 4 次重试
            backOff = @BackOff(delay = 60_000, multiplier = 2.0, maxDelay = 1_800_000),
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            autoCreateTopics = "true")
    @KafkaListener(id = "third-party-sync", topics = "third-party-sync")
    void sync(ThirdPartyEvent event) {
        thirdPartyClient.push(event);   // 失败后由重试主题接管
    }

    @DltHandler
    void handleDlt(ThirdPartyEvent event) {
        dltRepository.save(event);
    }
}
```

机制与适用边界：

- 框架会创建 `third-party-sync-retry-60000`、`third-party-sync-retry-120000` ... 和 `third-party-sync-dlt`（默认后缀见 [`DEFAULT_RETRY_SUFFIX`](../spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConstants.java#L21)）；
- 主 topic 分区在失败后可以继续消费，不会等待 30 分钟；
- 重试主题内部使用分区暂停退避：`ContainerPartitionPausingBackOffManagerFactory` + `ContainerPausingBackOffHandler` + `ListenerContainerPauseService`（[`RetryTopicConfigurationSupport.configurePartitionPausingFactory`](../spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationSupport.java#L318)）；
- `dltStrategy=FAIL_ON_ERROR` 表示 `@DltHandler` 抛异常时直接失败；默认 `ALWAYS_RETRY_ON_ERROR` 会把消息重新送回 DLT 继续处理；
- `autoCreateTopics=true` 适合开发/测试；生产建议显式创建重试/DLT topic，避免分区数与保留策略不可控。

### 8.5 场景五 事务消息与回滚重试

**业务**：订单落库与发送 Kafka 事件需要原子性。监听器开启 Kafka 事务（或 Kafka + JDBC 链式事务），业务异常时事务回滚，记录重新投递；重试耗尽后进入 DLT。

```java
@Configuration
class OrderTransactionConfig {

    @Bean
    KafkaTransactionManager<String, OrderEvent> kafkaTransactionManager(
            ProducerFactory<String, OrderEvent> producerFactory) {
        return new KafkaTransactionManager<>(producerFactory);
    }

    @Bean
    DefaultAfterRollbackProcessor<String, OrderEvent> afterRollback(
            KafkaTemplate<String, OrderEvent> transactionalTemplate) {
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(transactionalTemplate);
        // commitRecovered=true：恢复记录的 offset 随事务提交
        return new DefaultAfterRollbackProcessor<>(
                recoverer, new FixedBackOff(1_000, 3), transactionalTemplate, true);
    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String, OrderEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> consumerFactory,
            KafkaTransactionManager<String, OrderEvent> transactionManager,
            DefaultAfterRollbackProcessor<String, OrderEvent> afterRollback) {
        var factory = new ConcurrentKafkaListenerContainerFactory<String, OrderEvent>();
        factory.setConsumerFactory(consumerFactory);
        factory.getContainerProperties().setTransactionManager(transactionManager);
        factory.setAfterRollbackProcessor(afterRollback);   // 走 AfterRollbackProcessor
        return factory;
    }
}
```

```java
@Component
class OrderTransactionalListener {

    @KafkaListener(id = "order-tx-listener", topics = "order-events",
            groupId = "order-service-tx")
    @Transactional
    void onOrder(OrderEvent event) {
        orderRepository.save(event.toOrder());
        orderEventPublisher.publish(event);   // 参与同一 Kafka 事务
    }
}
```

注意：

- 事务场景下监听器异常走 `recordAfterRollback` → `DefaultAfterRollbackProcessor`，**不是** `DefaultErrorHandler`（7.7）；
- `producerFactory` 需要配置 `transaction-id-prefix`（例如 `spring.kafka.producer.transaction-id-prefix=order-tx-`）；
- `commitRecovered=true` 需要传入 `KafkaOperations`，且恢复动作与 offset 发送都在事务内完成；
- Kafka 事务只覆盖 Kafka 消费 offset 与生产消息；若要数据库写入与 Kafka 同时原子，需要使用 `ChainedKafkaTransactionManager` 链式事务或本地消息表/outbox。上面的 `@Transactional` 只有在容器事务管理器包含 DB 事务管理器时才覆盖数据库；
- DLT 发布失败会导致事务回滚和重新投递，生产环境应配合 `maxRecoveryFailures`、告警与 DLT topic 容量监控。

### 8.6 场景六 暂停式退避避免阻塞 poll

**业务**：下游 HTTP API 超时严重，需要 10s/20s/40s/80s 的退避，且希望消费线程继续发送心跳，避免 `max.poll.interval.ms` 触发 rebalance。

```java
@Configuration
class PausingBackOffConfig {

    @Bean
    DefaultErrorHandler slowDownstreamErrorHandler(KafkaTemplate<String, Object> kafkaTemplate,
            KafkaListenerEndpointRegistry registry, TaskScheduler taskScheduler) {
        DeadLetterPublishingRecoverer recoverer =
                new DeadLetterPublishingRecoverer(kafkaTemplate);

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(6);
        backOff.setInitialInterval(10_000);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(120_000);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff,
                new ContainerPausingBackOffHandler(
                        new ListenerContainerPauseService(registry, taskScheduler)));
        handler.setMaxRecoveryFailures(3);   // DLT 持续不可用时避免无限循环
        return handler;
    }

    @Bean
    TaskScheduler kafkaPauseScheduler() {
        var scheduler = new ThreadPoolTaskScheduler();
        scheduler.setPoolSize(1);
        scheduler.setThreadNamePrefix("kafka-pause-");
        scheduler.initialize();
        return scheduler;
    }
}
```

权衡：

- 容器级暂停会暂停该 consumer 上的**所有分区**，而不只是失败分区；如果要求分区隔离，使用重试主题（7.4 末尾）或自定义 `BackOffHandler` 调用 `pausePartition`；
- 暂停期间 poll 仍会执行并返回空记录，心跳正常；恢复后从 seek 的 offset 重新投递；
- 可监听 `ConsumerPausedEvent` / `ConsumerPartitionPausedEvent` 做监控，避免“长期暂停”无人发现。

### 8.7 选型对照

| 需求 | 推荐方案 | 原因 |
| --- | --- | --- |
| 秒级瞬时故障，单分区 | `DefaultErrorHandler` + `FixedBackOff` | 简单，默认 seek 语义 |
| 需要指数退避 + DLT | `DefaultErrorHandler` + `ExponentialBackOffWithMaxRetries` + `DeadLetterPublishingRecoverer` | 标准生产组合 |
| 业务异常重试无意义 | `addNotRetryableExceptions` + DLT | 首次失败即恢复，避免阻塞分区 |
| 批量中定位单条坏记录 | `BatchListenerFailedException` | 提交前置记录，只重放坏记录及之后 |
| 延迟分钟级/不阻塞主分区 | `@RetryableTopic` + `@DltHandler` | 非阻塞，重试状态落在 topic |
| Kafka + DB 事务 | `DefaultAfterRollbackProcessor` | 事务回滚路径不经过 `DefaultErrorHandler` |
| 长退避但不想阻塞 poll | `ContainerPausingBackOffHandler` + `ListenerContainerPauseService` | 保持心跳，避免 rebalance |
| 毒丸消息（反序列化失败） | `ErrorHandlingDeserializer` + DLT | 否则错误处理器拿不到记录信息 |
| DLT 持续不可用 | `setMaxRecoveryFailures(n)` | 避免恢复失败导致无限重投 |

### 8.8 生产注意事项

1. **DLT 分区与序列化**：默认目标是 `<topic>-dlt` 且沿用原分区号（[`DEFAULT_DESTINATION_RESOLVER`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DeadLetterPublishingRecoverer.java#L65)）。4.2 会检查目标分区是否存在，不存在时交给 producer 选分区（[`checkPartition`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DeadLetterPublishingRecoverer.java#L543)）；仍建议 DLT 分区数不小于源 topic，并保证 key/value 序列化兼容。
2. **幂等是前提**：seek 会重放失败记录及其后续记录，DLT 重放也可能重复；用业务唯一键或去重表保证幂等。
3. **不要提前 ack**：手动 ack 模式下，如果在业务处理完成前调用 `acknowledge()` 再抛异常，offset 已提交，错误处理器无法让消息重投。
4. **`max.poll.interval.ms` 与退避**：`DefaultBackOffHandler` 会阻塞消费线程；所有重试间隔之和、以及处理耗时，必须小于 `max.poll.interval.ms`，否则会 rebalance 并重复消费。
5. **毒丸消息**：`DefaultErrorHandler.handleOtherException` 对没有记录信息的 `SerializationException` 会直接抛 `IllegalStateException`（[`:177`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java#L177)）；消费端必须配置 `ErrorHandlingDeserializer`。
6. **区分两种 errorHandler**：`@KafkaListener(errorHandler = "...")` 指向 `KafkaListenerErrorHandler`，工作在适配器层，只做一次通知/转换，不负责重试和 seek；`CommonErrorHandler` 才是容器级重试/DLT 机制。
7. **监控重试与恢复**：注册 `RetryListener` 记录 `failedDelivery`、`recovered`、`recoveryFailed`；对 DLT 消费速率、暂停分区数、`maxRecoveryFailures` 触发次数建立告警。
8. **重试风暴**：给退避加 `jitter`，设置最大重试次数/最大间隔；大批量同一原因失败时考虑熔断下游，而不是让所有分区同时重试。
9. **重试主题的运维成本**：每个重试阶段都是独立 topic 和容器；注意分区数、保留时间、消费 lag 和 topic 数量膨胀。
10. **协作式 rebalance 的 nack 暂停**：批量 nack 睡眠期间发生 rebalance 时，4.2 已修复“旧分区永久暂停”的问题（7.8）；升级后仍应监控 `ConsumerPartitionPausedEvent` 的持续时间。

---

## 9. 设计模式与可借鉴实践

这个项目的模式使用是“框架型”的：模式主要围绕**容器生命周期、可替换策略、扩展点**组织，而不是在业务类里堆砌设计模式。阅读时建议把模式当作“变化点地图”，而不是分类作业。

### 9.1 模式总览

```mermaid
flowchart TB
    subgraph create["创建与骨架"]
        TM["Template Method 生命周期模板"]
        FM["Factory Method 工厂创建"]
        BD["Builder 配置构建"]
    end
    subgraph run["运行期结构"]
        AD["Adapter 消息与方法适配"]
        DC["Decorator 横切包装"]
        CP["Composite 组合拦截器"]
    end
    subgraph behavior["行为与架构"]
        ST["Strategy 错误、退避与恢复"]
        OB["Observer 容器事件"]
        FA["Facade 模板与管理 API"]
        RG["Registry + Lifecycle 容器治理"]
    end
    TM --> FM --> AD --> DC --> ST
    CP --> ST
    RG --> TM
    OB --> RG
    FA --> FM
```

三类模式的分工：

| 类别 | 解决的问题 | 典型代表 |
| --- | --- | --- |
| 创建与骨架 | 对象怎么创建、生命周期怎么固定 | Template Method、Factory、Builder |
| 运行期结构 | 消息如何在容器、适配器、包装器之间流动 | Adapter、Decorator、Composite |
| 行为与架构 | 变化点如何替换、状态如何通知、容器如何治理 | Strategy、Observer、Facade、Registry |

### 9.2 模式索引表

下表按“模式 → 源码 → 使用场景”组织，可作为阅读源码时的导航。

**创建、结构与骨架模式**

| 类别 | 模式 | 源码 | 使用场景 / 借鉴点 |
| --- | --- | --- | --- |
| 骨架 | Template Method | [`AbstractMessageListenerContainer.start`](../spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java#L512) → [`doStart`](../spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java#L600)；[`AbstractKafkaListenerContainerFactory.createListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java#L377) → [`createContainerInstance`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java#L420)；[`AbstractKafkaListenerEndpoint.setupListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L517) → [`createMessageListener`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L530) | 自定义容器或工厂子类时，只实现变化点，公共校验和生命周期不可绕过 |
| 创建 | Factory Method / Abstract Factory | [`ProducerFactory`](../spring-kafka/src/main/java/org/springframework/kafka/core/ProducerFactory.java#L28)、[`ConsumerFactory`](../spring-kafka/src/main/java/org/springframework/kafka/core/ConsumerFactory.java#L26)；[`MethodKafkaListenerEndpoint.createMessageListenerInstance`](../spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java#L199) 选择 record/batch/share 适配器 | 替换客户端创建、测试 mock、定制 SSL/拦截器；业务代码不直接 new KafkaConsumer |
| 创建 | Builder | [`TopicBuilder`](../spring-kafka/src/main/java/org/springframework/kafka/config/TopicBuilder.java#L27)、[`RetryTopicConfigurationBuilder`](../spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicConfigurationBuilder.java#L42) | 动态创建 topic、组装重试主题配置；配置项多时比 setter 链更可读 |
| 结构 | Adapter | [`MessagingMessageListenerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L96) 把 `ConsumerRecord` 适配成 Spring `Message`；[`HandlerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/HandlerAdapter.java#L26) 适配用户方法调用 | 用户方法参数与 Kafka 记录模型解耦；替换消息转换器时不影响容器 |
| 结构 | Decorator | [`AbstractDelegatingMessageListenerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/AbstractDelegatingMessageListenerAdapter.java#L30)、[`FilteringMessageListenerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/FilteringMessageListenerAdapter.java#L30)、[`KafkaBackoffAwareMessageListenerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaBackoffAwareMessageListenerAdapter.java#L40)、[`ConvertingMessageListener`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/ConvertingMessageListener.java#L45) | 过滤、加解密、指标、退避感知等横切能力按需叠加，不改核心适配器 |
| 结构 | Composite | [`CompositeRecordInterceptor`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CompositeRecordInterceptor.java#L31)、[`CompositeBatchInterceptor`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CompositeBatchInterceptor.java#L30)、[`CompositeProducerListener`](../spring-kafka/src/main/java/org/springframework/kafka/support/CompositeProducerListener.java#L30)、[`CommonDelegatingErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CommonDelegatingErrorHandler.java#L44)、[`ContainerGroup`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerGroup.java#L26) | 多个拦截器、多个 listener、多个 error handler、多个容器对外表现成一个 |
| 结构 | Facade | [`KafkaTemplate`](../spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java#L99)、[`KafkaAdmin`](../spring-kafka/src/main/java/org/springframework/kafka/core/KafkaAdmin.java#L78)、[`ReplyingKafkaTemplate`](../spring-kafka/src/main/java/org/springframework/kafka/requestreply/ReplyingKafkaTemplate.java#L76)、[`StreamsBuilderFactoryBean`](../spring-kafka/src/main/java/org/springframework/kafka/config/StreamsBuilderFactoryBean.java#L61) | 业务只依赖 send/receive/admin 等简单 API，隐藏 producer 缓存、请求-应答、Streams 生命周期 |
| 结构 | Object Pool + Proxy | [`DefaultKafkaProducerFactory.cache`](../spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java#L122)、[`threadBoundProducers`](../spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java#L124)、[`CloseSafeProducer`](../spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java#L1044) | 高吞吐发送、事务/非事务 producer 复用；`close()` 归还缓存而非物理关闭 |
| 行为 | Callback | [`KafkaTemplate.execute`](../spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java#L657)、[`executeInTransaction`](../spring-kafka/src/main/java/org/springframework/kafka/core/KafkaTemplate.java#L669) | 在同一个 producer/事务内执行多条 send；资源打开、关闭和事务边界由模板管理 |

**行为与架构模式**

| 类别 | 模式 | 源码 | 使用场景 / 借鉴点 |
| --- | --- | --- | --- |
| 行为 | Strategy | [`CommonErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CommonErrorHandler.java#L28)、[`BackOffHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/BackOffHandler.java#L19)、[`ConsumerRecordRecoverer`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ConsumerRecordRecoverer.java#L20)、[`RecordFilterStrategy`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordFilterStrategy.java#L25)、[`DestinationTopicResolver`](../spring-kafka/src/main/java/org/springframework/kafka/retrytopic/DestinationTopicResolver.java#L18)、[`RetryTopicNamesProviderFactory`](../spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicNamesProviderFactory.java#L18) | 自定义重试/退避/DLT 路由/过滤/重试主题命名；把“何时重试、退避多久、失败去哪”拆开 |
| 行为 | Chain of Responsibility | [`ChainedKafkaTransactionManager`](../spring-kafka/src/main/java/org/springframework/kafka/transaction/ChainedKafkaTransactionManager.java#L26)；拦截器按注册顺序执行 | Kafka + DB 链式事务、多个拦截器的顺序编排；顺序和失败语义必须明确 |
| 行为 | Observer | [`KafkaEvent`](../spring-kafka/src/main/java/org/springframework/kafka/event/KafkaEvent.java#L19)、[`ConsumerStartedEvent`](../spring-kafka/src/main/java/org/springframework/kafka/event/ConsumerStartedEvent.java#L17)、[`ConsumerPausedEvent`](../spring-kafka/src/main/java/org/springframework/kafka/event/ConsumerPausedEvent.java#L21)、[`ListenerContainerIdleEvent`](../spring-kafka/src/main/java/org/springframework/kafka/event/ListenerContainerIdleEvent.java#L25) | 监控容器启停、暂停、空闲；不需要继承容器或修改容器代码 |
| 行为 | Null Object | [`KafkaNull`](../spring-kafka/src/main/java/org/springframework/kafka/support/KafkaNull.java#L15)、[`NO_OP_ACK`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L100) | 热路径减少判空；空对象承担无副作用实现 |
| 架构 | Registry | [`KafkaListenerEndpointRegistry`](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L68)、[`start`](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L378) | 动态注册/注销容器、按 id 查找容器、统一启停 |
| 架构 | Lifecycle Callback | `KafkaListenerEndpointRegistry` 实现 `SmartLifecycle`；[`AbstractMessageListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java#L68) 实现容器生命周期 | 与 Spring 上下文刷新/关闭融合；优雅启停、阶段排序 |
| 架构 | Two-phase Bootstrap | [`postProcessAfterInitialization`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L376) 扫描 → [`afterSingletonsInstantiated`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L310) 注册 | 注解驱动框架避免“容器先于监听器 Bean 初始化”的顺序问题 |
| 架构 | Dependency Injection / Interface-driven | 工厂、策略、恢复器均以接口注入 | 可替换、可测试；用户不依赖 Kafka 客户端实现 |
| 架构 | Extension Points | [`KafkaListenerConfigurer`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerConfigurer.java#L27)、[`ContainerCustomizer`](../spring-kafka/src/main/java/org/springframework/kafka/config/ContainerCustomizer.java#L22)、[`ContainerPostProcessor`](../spring-kafka/src/main/java/org/springframework/kafka/config/ContainerPostProcessor.java#L30)、[`RetryTopicComponentFactory`](../spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicComponentFactory.java#L34) | 通过实现接口扩展框架，而不是复制源码改一行 |

### 9.3 做得好的工程实践

#### 9.3.1 `final` 生命周期方法 + `protected` 钩子

```java
// AbstractMessageListenerContainer.java:512-526（整理）
public final void start() {
    checkGroupId();                       // 公共校验，子类绕不过去
    this.lifecycleLock.lock();
    try {
        if (!isRunning()) {
            doStart();                    // 唯一变化点
            recordContainerStarted();     // 4.2 指标钩子
        }
    }
    finally {
        this.lifecycleLock.unlock();
    }
}

protected abstract void doStart();       // :600
```

值得借鉴：**把“不变量”放在 final 方法里，把“差异”留给钩子**。同类写法还有工厂的 [`createListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java#L377) → [`createContainerInstance`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java#L420) / [`initializeContainer`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java#L430)，以及端点的 [`setupListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L517) → [`createMessageListener`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L530)。

#### 9.3.2 两阶段装配：扫描与注册分离

[`KafkaListenerAnnotationBeanPostProcessor`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L155) 在 [`postProcessAfterInitialization`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L376) 只负责发现注解、暂存端点；真正建容器推迟到 [`afterSingletonsInstantiated`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L310)。

这样做保证了：

- 所有单例（包括 AOP 代理）已创建完成；
- `KafkaListenerConfigurer`、自定义 `MessageHandlerMethodFactory` 已就绪；
- 避免“容器先于监听器 Bean 初始化”的顺序 bug。

#### 9.3.3 接口隔离的 Listener 模型

项目没有定义一个“万能 Listener”接口，而是拆成 `MessageListener`、`AcknowledgingMessageListener`、`ConsumerAwareMessageListener`、`BatchMessageListener` 等组合。容器通过 [`determineListenerType`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L461) 判断用户实现了哪些接口，再决定是否传入 `Acknowledgment`、`Consumer`。

例如 [`doInvokeOnMessage`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3304) 只在 `MANUAL/MANUAL_IMMEDIATE` 下才创建 `ConsumerAcknowledgment`。用户不必为自己不用的能力付出参数和认知成本。

#### 9.3.4 错误处理拆成三个可替换策略

`DefaultErrorHandler` 没有把“重试、退避、死信”写死，而是组合了三个角色：

| 角色 | 接口 | 决定什么 |
| --- | --- | --- |
| 何时重试/恢复 | [`CommonErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CommonErrorHandler.java#L28) | 重试状态机、批量语义 |
| 退避多久、怎么退 | [`BackOffHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/BackOffHandler.java#L19) | 阻塞睡眠或暂停容器 |
| 耗尽后做什么 | [`ConsumerRecordRecoverer`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ConsumerRecordRecoverer.java#L20) | DLT、落库、跳过 |

[`DefaultErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/DefaultErrorHandler.java#L42) 只是把它们组装起来。每个关注点可以独立测试、替换，比一个巨大的 `RetryTemplate` 子类更清晰；4.2 的 `maxRecoveryFailures`、分区级 `clearThreadStateFor` 也是在这个结构上做增量增强。

#### 9.3.5 装饰器链实现横切能力

`FilteringMessageListenerAdapter`、`KafkaBackoffAwareMessageListenerAdapter`、`ConvertingMessageListener` 都实现同一套委托接口，可以按需叠加：

```text
用户 Listener
  ↑ ConvertingMessageListener
  ↑ KafkaBackoffAwareMessageListenerAdapter
  ↑ FilteringMessageListenerAdapter
  ↑ MessagingMessageListenerAdapter（核心）
```

值得借鉴：**横切能力用包装，不用继承爆炸**。但包装顺序必须明确，例如过滤应该发生在转换之前还是之后。

#### 9.3.6 扩展点而不是 fork

| 想改什么 | 实现/配置什么 |
| --- | --- |
| 容器属性、后处理 | [`ContainerCustomizer`](../spring-kafka/src/main/java/org/springframework/kafka/config/ContainerCustomizer.java#L22) / [`ContainerPostProcessor`](../spring-kafka/src/main/java/org/springframework/kafka/config/ContainerPostProcessor.java#L30) |
| 错误处理 | `CommonErrorHandler` |
| 退避动作 | `BackOffHandler` |
| 恢复动作 | `ConsumerRecordRecoverer` |
| 记录/批量拦截 | `RecordInterceptor` / `BatchInterceptor` |
| 重试主题组件 | [`RetryTopicComponentFactory`](../spring-kafka/src/main/java/org/springframework/kafka/retrytopic/RetryTopicComponentFactory.java#L34) |
| 重试主题命名 | `RetryTopicNamesProviderFactory` |
| 监听器注册 | [`KafkaListenerConfigurer`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerConfigurer.java#L27) |
| 容器工厂 | `KafkaListenerContainerFactory` |

这体现的是 OCP：用户通过实现接口扩展，而不是复制框架源码改一行。

#### 9.3.7 资源池化与生命周期包装

[`DefaultKafkaProducerFactory`](../spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java#L112) 不是每次 `send` 都建 `KafkaProducer`：

- [`cache`](../spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java#L122)：按事务 ID 前缀缓存生产者；
- [`threadBoundProducers`](../spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java#L124)：非事务场景按线程绑定；
- [`CloseSafeProducer`](../spring-kafka/src/main/java/org/springframework/kafka/core/DefaultKafkaProducerFactory.java#L1044)：包装真实 producer，`close()` 时归还缓存而不是物理关闭。

这是 Object Pool + Proxy 的组合，适合“创建成本高、生命周期需要统一管理”的资源。

#### 9.3.8 优雅停止与线程协作

`doStart()` 用 `startLatch` 等待消费线程完成初始化，避免 `start()` 返回时 consumer 还没订阅好；`doStop()`（[`KafkaMessageListenerContainer.java:470`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L470)）通过 `wakeIfNecessaryForStop()` 打断阻塞 poll；`DefaultBackOffHandler` 使用 `ListenerUtils.stoppableSleep`，让退避中的线程也能被停止唤醒。

这些细节决定了生产环境里“停得掉、不丢唤醒、不卡死”。

#### 9.3.9 可观测性内建

- 每条记录在 [`doInvokeRecordListener`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3190) 中开启 Observation；
- 容器状态通过 `KafkaEvent` 子类发布；
- 生产者/消费者有 Micrometer 监听器与 `KafkaMetricsSupport`；
- 4.2 还增加了容器启停计数指标。

监控不是事后加日志，而是设计时就作为一等能力。

#### 9.3.10 兼容性、空安全与测试基建

- [`CommonErrorHandler`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CommonErrorHandler.java#L28) 的 [`seeksAfterHandling`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CommonErrorHandler.java#L35)、[`handleOne`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CommonErrorHandler.java#L73)、[`handleRemaining`](../spring-kafka/src/main/java/org/springframework/kafka/listener/CommonErrorHandler.java#L92) 都是 default 方法，新增能力不破坏已有实现；
- [`AbstractKafkaListenerEndpoint.afterPropertiesSet`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L500) 对 topics/topicPartitions/topicPattern 做 fail-fast 校验；重复 id 会在注册时被直接拒绝（[`注册校验`](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L265)）；
- 代码大量使用 `@since`、`@Deprecated`、`@Nullable`（JSpecify），并通过 `spring-kafka-test` 提供嵌入式 broker、JUnit 5 扩展、`MockConsumerFactory`/`MockProducerFactory` 和 AssertJ/Hamcrest 断言。

这三点共同保证框架能长期演进、出错时快速定位、升级时不被测试拖垮。

### 9.4 借鉴时的边界

1. **God Class 风险**
   [`KafkaMessageListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L186) 约 4580 行，[`KafkaListenerAnnotationBeanPostProcessor`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L155) 约 1445 行，[`MessagingMessageListenerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L96) 约 1094 行。Template Method + 内部类让扩展容易，但阅读和修改成本很高。自己写类似框架时，建议把 poll 循环、错误处理、ack 管理、rebalance 拆成协作对象。

2. **继承层次偏深**
   适配器层层继承 + 层层包装，理解一条消息的调用栈需要同时看多个类。新代码可以优先用组合和函数式接口，减少 `AbstractXxx` 的数量。

3. **默认值可能是“危险的正确”**
   `DefaultErrorHandler` 默认 recoverer 只打日志（[`FailedRecordTracker.java:81`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordTracker.java#L81)），重试耗尽后记录会被跳过。框架行为没错，但生产必须显式配置 DLT。设计自己的框架时，“默认安全”比“默认灵活”更重要。

4. **线程绑定状态**
   [`failures`](../spring-kafka/src/main/java/org/springframework/kafka/listener/FailedRecordTracker.java#L45) 用 `Map<Thread, Map<TopicPartition, FailedRecord>>` 避免锁，前提是“一个消费者一个线程”。如果未来改用虚拟线程/响应式模型，这类设计需要重做。

5. **配置面巨大**
   `ContainerProperties`、`DefaultErrorHandler` 有大量 setter 和重载构造器。阅读源码时容易被淹没。自己设计时可以用 Builder、不可变配置对象和分组配置来降低认知负担。

6. **事件 + 异步让调用栈变长**
   `KafkaEvent`、`CompletableFuture`、`Observation` 提升了扩展性和可观测性，但排障时必须依赖 traceId/observation，而不是单纯看堆栈。

### 9.5 落地顺序

| 顺序 | 设计目标 | 推荐模式 | 参考实现 |
| --- | --- | --- | --- |
| 1 | 统一生命周期 | Template Method | `AbstractMessageListenerContainer` |
| 2 | 屏蔽创建细节 | Factory / Builder | `ProducerFactory`、`TopicBuilder` |
| 3 | 支持行为替换 | Strategy | `CommonErrorHandler`、`BackOffHandler` |
| 4 | 叠加横切能力 | Decorator | `FilteringMessageListenerAdapter` |
| 5 | 组合多个同类型对象 | Composite | `CompositeRecordInterceptor` |
| 6 | 解耦状态通知 | Observer | `KafkaEvent` |
| 7 | 简化对外 API | Facade | `KafkaTemplate` |
| 8 | 复用昂贵资源 | Pool + Proxy | `DefaultKafkaProducerFactory` |
| 9 | 提供扩展而不 fork | 接口 + 回调 | `KafkaListenerConfigurer` 等 |
| 10 | 保证可运维 | fail-fast + 事件 + Observation + 测试基建 | `spring-kafka-test` |

一句话总结：**这个项目最值得学的不是“用了多少个模式”，而是它把生命周期、策略、扩展点、可观测性和兼容性组织成了一套稳定的框架骨架；同时它也展示了“抽象到位但类过大”的代价。**

---

## 附录 A 关键类索引

| 类 | 角色 |
| --- | --- |
| [`EnableKafka`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/EnableKafka.java#L236) | 注解入口，导入配置选择器 |
| [`KafkaBootstrapConfiguration`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaBootstrapConfiguration.java#L31) | 注册 BPP 与 Registry |
| [`KafkaListenerAnnotationBeanPostProcessor`](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L155) | 扫描注解、生成端点、触发批量注册 |
| [`KafkaListenerEndpointRegistrar`](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistrar.java#L39) | 暂存端点、解析容器工厂、批量注册 |
| [`KafkaListenerEndpointRegistry`](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L68) | 容器仓库与 SmartLifecycle 管理者 |
| [`AbstractKafkaListenerContainerFactory`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java#L59) | 容器创建模板 |
| [`ConcurrentKafkaListenerContainerFactory`](../spring-kafka/src/main/java/org/springframework/kafka/config/ConcurrentKafkaListenerContainerFactory.java#L38) | 并发容器工厂 |
| [`AbstractKafkaListenerEndpoint`](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L60) | 端点公共配置与适配器装配 |
| [`MethodKafkaListenerEndpoint`](../spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java#L51) | 单方法监听端点 |
| [`MultiMethodKafkaListenerEndpoint`](../spring-kafka/src/main/java/org/springframework/kafka/config/MultiMethodKafkaListenerEndpoint.java#L34) | 类级多方法监听端点 |
| [`AbstractMessageListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java#L68) | 容器生命周期模板 |
| [`ConcurrentMessageListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java#L59) | 并发编排壳 |
| [`KafkaMessageListenerContainer`](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L186) | 单 consumer 容器 |
| `KafkaMessageListenerContainer.ListenerConsumer` | poll 循环、分发、ack、错误处理 |
| [`RecordMessagingMessageListenerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java#L41) | 单记录消息适配器 |
| [`BatchMessagingMessageListenerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/BatchMessagingMessageListenerAdapter.java#L51) | 批量消息适配器 |
| [`HandlerAdapter`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/HandlerAdapter.java#L26) | 调用 Handler 的适配层 |
| [`KafkaMessageHandlerMethodFactory`](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaMessageHandlerMethodFactory.java#L28) | 参数解析器与 Handler 方法工厂 |

## 附录 B 行号速查

| 方法/字段 | 位置 |
| --- | --- |
| `EnableKafka` 导入选择器 | [EnableKafka.java:235](../spring-kafka/src/main/java/org/springframework/kafka/annotation/EnableKafka.java#L236) |
| `KafkaBootstrapConfiguration` 注册 Bean | [KafkaBootstrapConfiguration.java:36](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaBootstrapConfiguration.java#L34) |
| `postProcessAfterInitialization` | [KafkaListenerAnnotationBeanPostProcessor.java:376](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L376) |
| `processKafkaListener` | [KafkaListenerAnnotationBeanPostProcessor.java:487](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L487) |
| `processMainAndRetryListeners` | [KafkaListenerAnnotationBeanPostProcessor.java:502](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L502) |
| `processListener` | [KafkaListenerAnnotationBeanPostProcessor.java:637](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L637) |
| `processKafkaListenerAnnotation` | [KafkaListenerAnnotationBeanPostProcessor.java:653](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L653) |
| `afterSingletonsInstantiated` | [KafkaListenerAnnotationBeanPostProcessor.java:310](../spring-kafka/src/main/java/org/springframework/kafka/annotation/KafkaListenerAnnotationBeanPostProcessor.java#L310) |
| `Registrar.afterPropertiesSet` | [KafkaListenerEndpointRegistrar.java:178](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistrar.java#L178) |
| `Registrar.registerAllEndpoints` | [KafkaListenerEndpointRegistrar.java:182](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistrar.java#L182) |
| `Registrar.registerEndpoint` | [KafkaListenerEndpointRegistrar.java:230](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistrar.java#L230) |
| `Registrar.resolveContainerFactory` | [KafkaListenerEndpointRegistrar.java:202](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistrar.java#L202) |
| `Registry.registerListenerContainer` | [KafkaListenerEndpointRegistry.java:254](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L254) |
| `Registry.createListenerContainer` | [KafkaListenerEndpointRegistry.java:318](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L318) |
| `Registry.start` | [KafkaListenerEndpointRegistry.java:378](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L378) |
| `Registry.startIfNecessary` | [KafkaListenerEndpointRegistry.java:436](../spring-kafka/src/main/java/org/springframework/kafka/config/KafkaListenerEndpointRegistry.java#L436) |
| `Factory.createListenerContainer` | [AbstractKafkaListenerContainerFactory.java:377](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java#L377) |
| `Factory.initializeContainer` | [AbstractKafkaListenerContainerFactory.java:430](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerContainerFactory.java#L430) |
| `Endpoint.setupListenerContainer` | [AbstractKafkaListenerEndpoint.java:517](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L517) |
| `Endpoint.setupMessageListener` | [AbstractKafkaListenerEndpoint.java:534](../spring-kafka/src/main/java/org/springframework/kafka/config/AbstractKafkaListenerEndpoint.java#L534) |
| `MethodEndpoint.createMessageListener` | [MethodKafkaListenerEndpoint.java:163](../spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java#L163) |
| `MethodEndpoint.configureListenerAdapter` | [MethodKafkaListenerEndpoint.java:183](../spring-kafka/src/main/java/org/springframework/kafka/config/MethodKafkaListenerEndpoint.java#L186) |
| `MultiMethod.configureListenerAdapter` | [MultiMethodKafkaListenerEndpoint.java:100](../spring-kafka/src/main/java/org/springframework/kafka/config/MultiMethodKafkaListenerEndpoint.java#L102) |
| `AbstractContainer.start` | [AbstractMessageListenerContainer.java:512](../spring-kafka/src/main/java/org/springframework/kafka/listener/AbstractMessageListenerContainer.java#L512) |
| `ConcurrentContainer.doStart` | [ConcurrentMessageListenerContainer.java:240](../spring-kafka/src/main/java/org/springframework/kafka/listener/ConcurrentMessageListenerContainer.java#L240) |
| `KafkaContainer.doStart` | [KafkaMessageListenerContainer.java:413](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L413) |
| `ListenerConsumer` 构造 | [KafkaMessageListenerContainer.java:938](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L938) |
| `subscribeOrAssignTopics` | [KafkaMessageListenerContainer.java:1352](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1350) |
| `ListenerConsumer.run` | [KafkaMessageListenerContainer.java:1432](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1432) |
| `ListenerConsumer.initialize` | [KafkaMessageListenerContainer.java:1516](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1516) |
| `pollAndInvoke` | [KafkaMessageListenerContainer.java:1550](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1550) |
| `doProcessCommits` | [KafkaMessageListenerContainer.java:1667](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1667) |
| `invokeIfHaveRecords` | [KafkaMessageListenerContainer.java:1687](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1687) |
| `doPoll` | [KafkaMessageListenerContainer.java:1862](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1862) |
| `pollConsumer` | [KafkaMessageListenerContainer.java:1915](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L1915) |
| `invokeListener` | [KafkaMessageListenerContainer.java:2471](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L2471) |
| `invokeBatchListener` | [KafkaMessageListenerContainer.java:2480](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L2480) |
| `invokeRecordListener` | [KafkaMessageListenerContainer.java:2896](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L2896) |
| `doInvokeWithRecords` | [KafkaMessageListenerContainer.java:2996](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L2996) |
| `doInvokeRecordListener` | [KafkaMessageListenerContainer.java:3190](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3190) |
| `invokeOnMessage` | [KafkaMessageListenerContainer.java:3281](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3281) |
| `doInvokeOnMessage` | [KafkaMessageListenerContainer.java:3304](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3304) |
| `ackCurrent` | [KafkaMessageListenerContainer.java:3517](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3517) |
| `processCommits` | [KafkaMessageListenerContainer.java:3556](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3556) |
| `commitIfNecessary` | [KafkaMessageListenerContainer.java:3794](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3794) |
| `commitOffsets` | [KafkaMessageListenerContainer.java:3827](../spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java#L3827) |
| `RecordAdapter.onMessage` | [RecordMessagingMessageListenerAdapter.java:64](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/RecordMessagingMessageListenerAdapter.java#L64) |
| `Adapter.toMessagingMessage` | [MessagingMessageListenerAdapter.java:440](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L440) |
| `Adapter.invoke` | [MessagingMessageListenerAdapter.java:446](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L446) |
| `Adapter.invokeHandler` | [MessagingMessageListenerAdapter.java:498](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L498) |
| `Adapter.handleResult` | [MessagingMessageListenerAdapter.java:576](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/MessagingMessageListenerAdapter.java#L576) |
| `HandlerAdapter.invoke` | [HandlerAdapter.java:67](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/HandlerAdapter.java#L67) |
| `KafkaMessageHandlerMethodFactory` 参数解析 | [KafkaMessageHandlerMethodFactory.java:49](../spring-kafka/src/main/java/org/springframework/kafka/listener/adapter/KafkaMessageHandlerMethodFactory.java#L51) |
| 默认 AckMode | [ContainerProperties.java:249](../spring-kafka/src/main/java/org/springframework/kafka/listener/ContainerProperties.java#L249) |
