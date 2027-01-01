---
title: "Spring / Spring Boot 源码面试题精讲（面试官视角）"
date: 2026-12-15T21:44:52+08:00
lastmod: 2026-12-15T21:44:52+08:00
draft: false
categories: ["Spring"]
tags: ["Spring Boot", "Spring", "面试", "源码"]
order: 1
ShowToc: false
---
文档编号：v6
更新日期：2026-12-13
源码基线：
- **Spring Boot**：`spring-boot-main`，`4.2.1-SNAPSHOT`（Spring Framework 7.1，Gradle 多模块结构），链接指向本工作区文件。
- **Spring Framework**：`spring-projects/spring-framework` main 分支，commit `c4ba29fd168efee91a5640c32604ee53363c071f`（7.1.2-SNAPSHOT）。本工作区没有 Framework 源码，核心篇的代码链接固定到该快照，行号与快照一致。

适用场景：Java 后端面试中高级 / 框架原理轮；默认按 **Spring Boot 3.x + Spring Framework 6.x** 口径回答，涉及 4.x / 7.x 的行为差异会单独标注。

> 阅读方式：每题先给「30 秒版」结论，再给调用链和源码证据，最后是面试官常用的追问与坑。
> Q1–Q11 为 Spring Boot 应用篇，Q12–Q17 为 Spring Framework 核心篇。

## 目录

- [0. 先看：这组题在考什么](#q0)
- [Q1 自动配置：一行 @SpringBootApplication 为什么能拉起整个应用](#q1)
- [Q2 条件装配：@ConditionalOnMissingBean 为什么不会误判用户 Bean](#q2)
- [Q3 启动流程：SpringApplication.run 到底做了什么](#q3)
- [Q4 配置加载：application.yml、profile、import 的优先级从哪来](#q4)
- [Q5 配置绑定：@ConfigurationProperties 的原理与松散绑定](#q5)
- [Q6 内嵌 Tomcat：服务器何时创建、端口何时绑定](#q6)
- [Q7 优雅停机：server.shutdown=graceful 的真实链路](#q7)
- [Q8 java -jar：Fat Jar 与自定义类加载器](#q8)
- [Q9 Starter 与 SPI：为什么注册文件从 spring.factories 换成了 .imports](#q9)
- [Q10 诊断：自动配置不生效 / 启动失败怎么查](#q10)
- [Q11 加分题：AOT 与 Native Image 原理](#q11)
- [第二部分：Spring Framework 核心篇](#part2)
  - [Q12 IoC 容器启动与 Bean 生命周期](#q12)
  - [Q13 循环依赖：三级缓存为什么能解决，哪些场景解决不了](#q13)
  - [Q13+ 循环依赖追问链：AOP 早期代理、@Async、并发与重构](#q13-plus)
  - [Q14 AOP：代理创建、JDK vs CGLIB、失效场景](#q14)
  - [Q15 Bean 生命周期扩展点、作用域与线程安全](#q15)
  - [Q16 @Transactional：AOP 的典型应用与失效场景](#q16)
  - [Q16+ 事务传播场景题：11 个调用链与回滚矩阵](#q16-plus)
  - [Q17 高频速答：BeanFactory、@Autowired、Spring MVC、Spring 6/7](#q17)
  - [Q18 具体例子：IoC、AOP、循环依赖串起来](#q18)
  - [Q19 具体例子：Bean 生命周期与自动装配（自动配置）](#q19)
- [附录 A 源码索引](#appendix-a)
- [附录 B 30 秒速答卡片](#appendix-b)
- [版本记录](#changelog)

---

<a id="q0"></a>
## 0. 先看：这组题在考什么

面试官问 Spring / Spring Boot，通常不是考「会不会用」，而是看你能否把下面三条主线串起来：

1. **约定优于配置**：类路径上有什么，框架就替你装配什么（自动配置 + 条件装配）。
2. **生命周期**：Spring Boot 在 Spring 容器 `refresh()` 的前后插入了哪些阶段（Environment、BootstrapContext、内嵌 Web 容器、Runner、事件）；容器内部 Bean 又经历了怎样的创建、注入、代理、销毁流程。
3. **可运维性**：配置优先级、优雅停机、诊断报告、事务边界、AOT，都是「上生产才会痛」的部分。

本仓库是 **Boot 4.2**（`version=4.2.1-SNAPSHOT`，见 [gradle.properties:1](../gradle.properties#L1)），目录已重构为 `core/`、`module/`、`starter/`。和 3.x 相比，核心机制没有变，但有几处面试高频差异：

| 主题 | Spring Boot 3.x | 本仓库 4.x |
| --- | --- | --- |
| 自动配置注册 | `META-INF/spring/...AutoConfiguration.imports` | 同样是 `.imports`，但按模块拆分，并新增 `*.replacements` 处理类搬迁 |
| Web 应用类型判定 | `WebApplicationType.deduceFromClasspath()` | `WebApplicationType.deduce()` 走 `Deducer` SPI，各 Web 模块自行声明 |
| 优雅停机默认值 | `server.shutdown=immediate` | `server.shutdown=graceful`（[ServerProperties.java:101](../module/spring-boot-web-server/src/main/java/org/springframework/boot/web/server/autoconfigure/ServerProperties.java#L101)） |
| Runner | `ApplicationRunner` / `CommandLineRunner` 两个接口 | 内部统一为 `Runner` 标记接口再分派（[Runner.java:15](../core/spring-boot/src/main/java/org/springframework/boot/Runner.java#L15)） |
| AOT | 已支持 | 继续强化，`SpringApplicationAotProcessor` 通过 Hook 截获上下文 |

> 面试策略：面 3.x 岗位时，用 3.x 口径回答，把 4.x 差异当作「我关注过新版本」的加分项，不要反过来用 4.x 细节硬套 3.x。

---

<a id="q1"></a>
## Q1. 自动配置：一行 `@SpringBootApplication` 为什么能拉起整个应用？

**面试官问法**：
> 你说说 Spring Boot 自动配置的原理。为什么引入一个 starter，相关 Bean 就自动有了？那么多自动配置类，启动时难道全加载一遍？

**面试官在考什么**：注解组合 → 导入选择器 → SPI 注册文件 → 条件过滤 → 排序 → 条件评估，这条完整链路是否真的走过源码。

### 1.1 30 秒版回答

`@SpringBootApplication` 是组合注解，其中 `@EnableAutoConfiguration` 通过 `@Import` 导入 `AutoConfigurationImportSelector`。这个选择器是 `DeferredImportSelector`：**等用户配置解析完之后**，它才从所有 jar 的
`META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` 读取候选自动配置类，做去重、排除、类路径快速过滤和排序，再交给 Spring 的 `ConditionEvaluator` 逐个评估 `@ConditionalOnClass`、`@ConditionalOnMissingBean` 等条件，只有匹配的配置类才会注册 BeanDefinition。所以不是「全加载」，而是「延迟收集、过滤、条件装配」。

### 1.2 调用链

```mermaid
flowchart TD
    A["@SpringBootApplication"] --> B["@EnableAutoConfiguration"]
    B --> C["@Import(AutoConfigurationImportSelector.class)"]
    C --> H["DeferredImportSelector 的 AutoConfigurationGroup<br/>（用户配置解析完后才执行）"]
    H --> D["ImportCandidates.load(...AutoConfiguration.imports)"]
    D --> E["去重 + 排除（注解 exclude / spring.autoconfigure.exclude）"]
    E --> F["AutoConfigurationImportFilter 快速过滤<br/>OnClass / OnBean / OnWebApplication"]
    F --> G["AutoConfigurationSorter<br/>@AutoConfigureOrder / Before / After"]
    G --> I["ConfigurationClassParser 解析候选类"]
    I --> J["ConditionEvaluator 条件评估"]
    J --> K["注册 BeanDefinition，进入正常 Spring 生命周期"]
```

`@SpringBootApplication` 的定义本身就能说明「为什么组件扫描不会把自动配置类扫进来」：

```java
// core/spring-boot-autoconfigure/.../SpringBootApplication.java#L43-L46（节选）
@SpringBootConfiguration
@EnableAutoConfiguration
@ComponentScan(excludeFilters = { @Filter(type = FilterType.CUSTOM, classes = TypeExcludeFilter.class),
        @Filter(type = FilterType.CUSTOM, classes = AutoConfigurationExcludeFilter.class) })
public @interface SpringBootApplication { ... }
```

`AutoConfigurationExcludeFilter` 把「既是 `@Configuration` 又是自动配置类」的类排除掉，保证自动配置只能通过 `.imports` 注册，而不是被组件扫描误扫。

### 1.3 源码剖析

**(1) 入口：`@EnableAutoConfiguration` 只做一件事——导入选择器。**

```java
// core/spring-boot-autoconfigure/.../EnableAutoConfiguration.java#L61-L67
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Inherited
@AutoConfigurationPackage
@Import(AutoConfigurationImportSelector.class)
public @interface EnableAutoConfiguration { ... }
```

**(2) 选择器：收集、去重、排除、过滤、发事件。**

```java
// core/spring-boot-autoconfigure/.../AutoConfigurationImportSelector.java#L131-L144
protected AutoConfigurationEntry getAutoConfigurationEntry(AnnotationMetadata annotationMetadata) {
    if (!isEnabled(annotationMetadata)) {
        return EMPTY_ENTRY;
    }
    AnnotationAttributes attributes = getAttributes(annotationMetadata);
    List<String> configurations = getCandidateConfigurations(annotationMetadata, attributes);
    configurations = removeDuplicates(configurations);
    Set<String> exclusions = getExclusions(annotationMetadata, attributes);
    checkExcludedClasses(configurations, exclusions);
    configurations.removeAll(exclusions);
    configurations = getConfigurationClassFilter().filter(configurations);
    fireAutoConfigurationImportEvents(configurations, exclusions);
    return new AutoConfigurationEntry(configurations, exclusions);
}
```

候选类来自所有 classpath 上的 `.imports` 文件：

```java
// core/spring-boot-autoconfigure/.../AutoConfigurationImportSelector.java#L189-L199
protected List<String> getCandidateConfigurations(AnnotationMetadata metadata,
        @Nullable AnnotationAttributes attributes) {
    ImportCandidates importCandidates = ImportCandidates.load(this.autoConfigurationAnnotation,
            getBeanClassLoader());
    List<String> configurations = importCandidates.getCandidates();
    Assert.state(!CollectionUtils.isEmpty(configurations),
            () -> "No auto configuration classes found in ...");
    return configurations;
}
```

`ImportCandidates.load` 读取的正是 `META-INF/spring/<注解全限定名>.imports`，每行一个候选类：

```java
// core/spring-boot/src/main/java/org/springframework/boot/context/annotation/ImportCandidates.java#L70-L81
public static ImportCandidates load(Class<?> annotation, @Nullable ClassLoader classLoader) {
    Assert.notNull(annotation, "'annotation' must not be null");
    ClassLoader classLoaderToUse = decideClassloader(classLoader);
    String location = String.format(LOCATION, annotation.getName());
    Enumeration<URL> urls = findUrlsInClasspath(classLoaderToUse, location);
    List<String> importCandidates = new ArrayList<>();
    while (urls.hasMoreElements()) {
        URL url = urls.nextElement();
        importCandidates.addAll(readCandidateConfigurations(url));
    }
    return new ImportCandidates(importCandidates);
}
```

**(3) 第一道漏斗：类路径过滤，不加载类。**

`AutoConfigurationImportFilter` 在 `spring.factories` 中注册（[spring.factories:14-18](../core/spring-boot-autoconfigure/src/main/resources/META-INF/spring.factories#L14-L18)），其中 `OnClassCondition` 还会用构建期生成的 `AutoConfigurationMetadata` 直接判断候选类上的 `@ConditionalOnClass`，并利用多核并行处理：

```java
// core/spring-boot-autoconfigure/.../condition/OnClassCondition.java#L38-L50
protected final ConditionOutcome[] getOutcomes(@Nullable String[] autoConfigurationClasses,
        AutoConfigurationMetadata autoConfigurationMetadata) {
    if (autoConfigurationClasses.length > 1 && Runtime.getRuntime().availableProcessors() > 1) {
        return resolveOutcomesThreaded(autoConfigurationClasses, autoConfigurationMetadata);
    }
    else {
        OutcomesResolver outcomesResolver = new StandardOutcomesResolver(autoConfigurationClasses, 0,
                autoConfigurationClasses.length, autoConfigurationMetadata, getBeanClassLoader());
        return outcomesResolver.resolveOutcomes();
    }
}
```

这一步的意义：大量自动配置类依赖的类根本不在 classpath 上（比如 Redis、Kafka），先在「字节码元数据」层面筛掉，避免无谓的类加载和条件评估。

**(4) 第二道排序：`@AutoConfigureOrder` 与 Before/After 的拓扑排序。**

```java
// core/spring-boot-autoconfigure/.../AutoConfigurationSorter.java#L54-L71
List<String> getInPriorityOrder(Collection<String> classNames) {
    // Initially sort alphabetically
    List<String> alphabeticallyOrderedClassNames = new ArrayList<>(classNames);
    Collections.sort(alphabeticallyOrderedClassNames);
    // Then sort by order
    AutoConfigurationClasses classes = new AutoConfigurationClasses(...);
    List<String> orderedClassNames = new ArrayList<>(classNames);
    Collections.sort(orderedClassNames);
    orderedClassNames.sort((o1, o2) -> {
        int i1 = classes.get(o1).getOrder();
        int i2 = classes.get(o2).getOrder();
        return Integer.compare(i1, i2);
    });
    // Then respect @AutoConfigureBefore @AutoConfigureAfter
    orderedClassNames = sortByAnnotation(new LinkedHashSet<>(orderedClassNames), classes);
    return orderedClassNames;
}
```

排序算法还会检测循环依赖并直接报错（`AutoConfigure cycle detected`，[AutoConfigurationSorter.java:104-107](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/AutoConfigurationSorter.java#L104-L107)）。

**(5) 为什么用 `DeferredImportSelector`：用户配置必须先于自动配置。**

`AutoConfigurationImportSelector` 实现 `DeferredImportSelector`，其 group 在**所有普通配置类解析完之后**才执行 `selectImports()`，见 [AutoConfigurationImportSelector.java:456-494](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/AutoConfigurationImportSelector.java#L456-L494)。这保证了自动配置里的 `@ConditionalOnMissingBean` 能看到用户已经注册的 Bean 定义。选择器自身的 order 是 `LOWEST_PRECEDENCE - 1`（[L70](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/AutoConfigurationImportSelector.java#L70)）。

### 1.4 4.x 新增：`AutoConfigurationReplacements`

Boot 4 把自动配置拆到了各个 `module/spring-boot-*`，类名发生搬迁。为了让用户配置里旧的 `exclude`、`@AutoConfigureBefore/After` 仍然有效，新增了 `META-INF/spring/<注解全限定名>.replacements` 映射文件：

```java
// core/spring-boot-autoconfigure/.../AutoConfigurationReplacements.java#L34-L54（节选）
final class AutoConfigurationReplacements {
    private static final String LOCATION = "META-INF/spring/%s.replacements";
    ...
    String replace(String className) {
        return this.replacements.getOrDefault(className, className);
    }
}
```

这解释了「为什么升级 Boot 4 后旧的 exclude 类名没有静默失效」——框架在读取排除项和排序注解前会先做一次类名重定向（[AutoConfigurationImportSelector.java:236-244](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/AutoConfigurationImportSelector.java#L236-L244)、[AutoConfigurationSorter.java:509-515](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/AutoConfigurationSorter.java#L509-L515)）。

### 1.5 追问与坑

1. **「自动配置类为什么写 `@AutoConfiguration` 而不是 `@Configuration`？」**
   `@AutoConfiguration` 本质是 `@Configuration(proxyBeanMethods = false)`，强制不做 CGLIB 代理，启动更快；同时把 `@AutoConfigureBefore/After` 作为元注解组合进来，语义上明确「这是自动配置，不是普通配置」（[AutoConfiguration.java:44-50](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/AutoConfiguration.java#L44-L50)）。

2. **「`spring.autoconfigure.exclude` 写错会怎样？」**
   Boot 会校验：如果类存在但不在候选列表里，直接抛 `IllegalStateException`，避免「以为排除了其实没排」的静默错误（[AutoConfigurationImportSelector.java:201-227](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/AutoConfigurationImportSelector.java#L201-L227)）。

3. **「自动配置和组件扫描的边界？」**
   自动配置类通常位于框架包中，不应被业务 `@ComponentScan` 扫到；`AutoConfigurationExcludeFilter` 做了兜底。自定义自动配置类也不要依赖业务包扫描，否则打包成 starter 后扫描基准包会变化。

4. **「Boot 3 为什么废弃 `spring.factories` 注册自动配置？」**
   为了把「自动配置」与其他 SPI 分离：`.imports` 文件更轻、可去重、可按注解类型区分；`spring.factories` 仍保留给 `EnvironmentPostProcessor`、`SpringApplicationRunListener`、`FailureAnalyzer` 等扩展点（见 [core/spring-boot/src/main/resources/META-INF/spring.factories](../core/spring-boot/src/main/resources/META-INF/spring.factories)）。Boot 3.0 起不再从 `spring.factories` 读取自动配置。

---

<a id="q2"></a>
## Q2. 条件装配：`@ConditionalOnMissingBean` 为什么不会误判用户 Bean？

**面试官问法**：
> 自动配置里大量使用 `@ConditionalOnMissingBean`，它凭什么保证「用户自己定义了 Bean 就退让」？条件是在哪个阶段评估的？如果我排了半天，发现自动配置没生效，你怎么定位？

**面试官在考什么**：是否理解条件评估的**阶段**（parse vs register）、**顺序**（用户配置 vs 延迟导入）、**搜索策略**（层次、急加载）以及诊断报告。

### 2.1 30 秒版回答

`OnBeanCondition` 实现了 `ConfigurationCondition`，把评估阶段固定在 `REGISTER_BEAN`，而不是解析阶段；再加上自动配置通过 `DeferredImportSelector` 延迟到用户配置之后处理，因此评估 `@ConditionalOnMissingBean` 时，用户 BeanDefinition 已经在 BeanFactory 里了。判断时用 `getBeanNamesForType(type, true, false)`：允许非单例、但**禁止急加载**，避免为了判断条件而提前实例化 FactoryBean 或产生副作用；同时按 `SearchStrategy` 决定是否查父容器。最终每个条件的匹配结果都会记录进 `ConditionEvaluationReport`，供 debug 日志和 Actuator 使用。

### 2.2 条件评估时序

```mermaid
sequenceDiagram
    autonumber
    participant P as ConfigurationClassParser
    participant U as 用户配置类
    participant G as AutoConfigurationGroup
    participant C as ConditionEvaluator
    participant BF as BeanFactory
    P->>U: 先解析用户配置类
    P->>G: 处理 DeferredImportSelector（读取、过滤、排序）
    G-->>P: 自动配置类追加到待加载列表（排在用户配置之后）
    P->>BF: 按顺序 loadBeanDefinitions：先注册用户 @Bean
    P->>C: 读取自动配置类时评估条件（REGISTER_BEAN 阶段）
    C->>BF: getBeanNamesForType(type, true, false)
    BF-->>C: 返回已有 Bean 定义（含父容器，按策略）
    C-->>P: match / no match
    P->>BF: 仅注册匹配的自动配置 BeanDefinition
```

### 2.3 源码剖析

**(1) 阶段固定为 `REGISTER_BEAN`。**

```java
// core/spring-boot-autoconfigure/.../condition/OnBeanCondition.java#L78-L83
class OnBeanCondition extends FilteringSpringBootCondition implements ConfigurationCondition {

    @Override
    public ConfigurationPhase getConfigurationPhase() {
        return ConfigurationPhase.REGISTER_BEAN;
    }
```

Spring 的 `ConditionEvaluator` 在解析配置类时会调用 `shouldSkip`，并根据 `ConfigurationCondition` 的阶段决定「解析时跳过」还是「注册 Bean 时跳过」。`OnBeanCondition` 依赖 BeanFactory 中已有的 Bean 定义，所以必须选 `REGISTER_BEAN`。

**(2) `@ConditionalOnMissingBean` 的判定逻辑。**

```java
// core/spring-boot-autoconfigure/.../condition/OnBeanCondition.java#L191-L199
private ConditionOutcome evaluateConditionalOnMissingBean(Spec<ConditionalOnMissingBean> spec,
        ConditionMessage matchMessage) {
    MatchResult matchResult = getMatchingBeans(spec);
    if (matchResult.isAnyMatched()) {
        String reason = createOnMissingBeanNoMatchReason(matchResult);
        return ConditionOutcome.noMatch(spec.message().because(reason));
    }
    return ConditionOutcome.match(spec.message(matchMessage).didNotFind("any beans").atAll());
}
```

**(3) Bean 搜索：禁止急加载 + 可选父容器。**

```java
// core/spring-boot-autoconfigure/.../condition/OnBeanCondition.java#L317-L338（节选）
private Map<String, BeanDefinition> collectBeanDefinitionsForType(ListableBeanFactory beanFactory,
        boolean considerHierarchy, BeanType type, Set<BeanType> parameterizedContainers,
        Map<String, BeanDefinition> result) {
    if (ResolvableType.NONE.equals(type.resolvableType())) {
        return result;
    }
    // 第二个参数 true：包含非单例；第三个参数 false：不做 eager init
    result = putAll(result, beanFactory.getBeanNamesForType(type.resolvableType(), true, false), beanFactory);
    ...
    if (considerHierarchy && beanFactory instanceof HierarchicalBeanFactory hierarchicalBeanFactory) {
        BeanFactory parent = hierarchicalBeanFactory.getParentBeanFactory();
        if (parent instanceof ListableBeanFactory listableBeanFactory) {
            result = collectBeanDefinitionsForType(listableBeanFactory, considerHierarchy, type,
                    parameterizedContainers, result);
        }
    }
    return result;
}
```

`allowEagerInit=false` 是关键：如果某个 Bean 只有通过 `FactoryBean` 才能确定类型，条件判断不会为了它提前实例化，避免启动期副作用和循环依赖。代价是这类 Bean 可能「看不见」，这也是 `@ConditionalOnMissingBean` 的已知边界。

**(4) 结果进入报告。**

```java
// core/spring-boot-autoconfigure/.../condition/SpringBootCondition.java#L91-L96
private void recordEvaluation(ConditionContext context, String classOrMethodName, ConditionOutcome outcome) {
    if (context.getBeanFactory() != null) {
        ConditionEvaluationReport.get(context.getBeanFactory())
            .recordConditionEvaluation(classOrMethodName, this, outcome);
    }
}
```

`ConditionEvaluationReport` 内部用 `SortedMap<String, ConditionAndOutcomes>` 按来源记录每个条件的命中/未命中（[ConditionEvaluationReport.java:71-78](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/condition/ConditionEvaluationReport.java#L71-L78)）。

### 2.4 追问与坑

1. **「`@ConditionalOnClass` 为什么不会把类真的加载坏？」**
   类名匹配使用 `ClassNameFilter`，内部通过 `Class.forName(name, false, classLoader)` 解析，**不初始化类**（[FilteringSpringBootCondition.java:112-144](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/condition/FilteringSpringBootCondition.java#L112-L144)）；在自动配置候选过滤阶段，还会优先使用构建期元数据，直接避免类加载。注意：在 `@ConditionalOnClass` 里写 `SomeClass.class` 会触发编译期引用，类不存在时注解本身就会 `NoClassDefFoundError`；作为元注解使用时必须用 `name` 属性。

2. **「`@ConditionalOnMissingBean` 放在类上和放在 `@Bean` 方法上有什么区别？」**
   类上表示「整个配置类退让」；方法上表示「单个 Bean 退让」。方法级条件在加载该配置类的 Bean 方法时评估，此时同一配置类中**之前**的方法、以及更早处理的配置类已经注册；但**之后**的 Bean 定义看不到。因此不要指望它感知「后面才注册」的 Bean。

3. **「多个自动配置类之间的顺序怎么保证？」**
   用 `@AutoConfigureBefore/After` 或 `@AutoConfigureOrder`，由 `AutoConfigurationSorter` 做拓扑排序；循环依赖会直接启动失败。`@ConditionalOnMissingBean` 只能看到已经处理完的定义，顺序错了就会出现「本该退让却先注册」的问题。

4. **「条件评估有没有副作用？」**
   `OnBeanCondition` 明确使用 `allowEagerInit=false`；但 `@ConditionalOnBean` 在 `SearchStrategy.ALL` 下会查父容器。编写自定义 `Condition` 时，不要在 `matches()` 里做重活或实例化 Bean。

5. **「怎么证明某个条件没匹配？」**
   `--debug` 会打印 `ConditionEvaluationReport`（`ConditionEvaluationReportLoggingListener`，注册于 [spring.factories:1-4](../core/spring-boot-autoconfigure/src/main/resources/META-INF/spring.factories#L1-L4)）；或暴露 Actuator 后访问 `/actuator/conditions`（[ConditionsReportEndpoint.java:44-54](../module/spring-boot-actuator-autoconfigure/src/main/java/org/springframework/boot/actuate/autoconfigure/condition/ConditionsReportEndpoint.java#L44-L54)）。

---

<a id="q3"></a>
## Q3. 启动流程：`SpringApplication.run()` 到底做了什么？

**面试官问法**：
> 描述一下 Spring Boot 的启动流程。`SpringApplication.run()` 都做了哪些事？`ApplicationStartedEvent` 和 `ApplicationReadyEvent` 有什么区别？`BootstrapContext` 是干什么的？

**面试官在考什么**：能否把「Environment 准备 → 容器创建 → refresh → Runner → 就绪」这条主线和事件模型讲清楚，而不是背步骤名。

### 3.1 30 秒版回答

`run()` 先创建 `BootstrapContext` 和启动监听器，发 `ApplicationStartingEvent`；然后准备 `Environment`（这一步会触发 `ConfigData` 和所有 `EnvironmentPostProcessor`），发 `ApplicationEnvironmentPreparedEvent`；接着按 `WebApplicationType` 创建 `ApplicationContext`，执行 `ApplicationContextInitializer`、加载主配置类，发 `ApplicationContextInitializedEvent` / `ApplicationPreparedEvent`；随后 `refresh()` 完成 Bean 实例化和内嵌 Web 容器启动；刷新完成后发 `ApplicationStartedEvent`（Liveness= CORRECT），再执行 `ApplicationRunner` / `CommandLineRunner`，最后发 `ApplicationReadyEvent`（Readiness=ACCEPTING_TRAFFIC）。失败则走 `handleRunFailure`，发 `ApplicationFailedEvent` 并关闭上下文。

### 3.2 启动时序

```mermaid
sequenceDiagram
    autonumber
    participant M as main
    participant SA as SpringApplication
    participant L as RunListeners
    participant E as Environment
    participant C as ApplicationContext
    participant R as Runners
    M->>SA: run(args)
    SA->>SA: 创建 BootstrapContext
    SA->>L: starting(ctx, mainClass)
    Note right of L: ApplicationStartingEvent
    SA->>E: prepareEnvironment()
    SA->>L: environmentPrepared(ctx, env)
    Note right of L: ApplicationEnvironmentPreparedEvent（ConfigData / EnvironmentPostProcessor）
    SA->>C: createApplicationContext()
    SA->>C: prepareContext()（Initializer、加载主类）
    SA->>L: contextPrepared(ctx)
    SA->>L: contextLoaded(ctx)
    SA->>C: refresh()
    Note right of C: onRefresh 创建 WebServer；finishRefresh 启动生命周期、绑定端口
    SA->>L: started(ctx, time)
    Note right of L: ApplicationStartedEvent + Liveness CORRECT
    SA->>R: callRunners()
    SA->>L: ready(ctx, time)
    Note right of L: ApplicationReadyEvent + Readiness ACCEPTING_TRAFFIC
```

### 3.3 源码剖析

**(1) 主流程一屏看完。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L293-L329（节选）
public ConfigurableApplicationContext run(String... args) {
    Startup startup = Startup.create();
    if (this.properties.isRegisterShutdownHook()) {
        SpringApplication.shutdownHook.enableShutdownHookAddition();
    }
    DefaultBootstrapContext bootstrapContext = createBootstrapContext();
    ConfigurableApplicationContext context = null;
    configureHeadlessProperty();
    SpringApplicationRunListeners listeners = getRunListeners(args);
    listeners.starting(bootstrapContext, this.mainApplicationClass);
    try {
        ApplicationArguments applicationArguments = new DefaultApplicationArguments(args);
        ConfigurableEnvironment environment = prepareEnvironment(listeners, bootstrapContext, applicationArguments);
        Banner printedBanner = printBanner(environment);
        context = createApplicationContext();
        context.setApplicationStartup(this.applicationStartup);
        prepareContext(bootstrapContext, context, environment, listeners, applicationArguments, printedBanner);
        refreshContext(context);
        afterRefresh(context, applicationArguments);
        Duration timeTakenToStarted = startup.started();
        if (this.properties.isLogStartupInfo()) {
            new StartupInfoLogger(this.mainApplicationClass, environment).logStarted(getApplicationLog(), startup);
        }
        listeners.started(context, timeTakenToStarted);
        callRunners(context, applicationArguments);
    }
    catch (Throwable ex) {
        throw handleRunFailure(context, ex, listeners);
    }
    try {
        listeners.ready(context, startup.ready());
    }
    catch (Throwable ex) {
        throw handleRunFailure(context, ex, null);
    }
    return context;
}
```

**(2) 环境准备阶段就决定了配置加载。**

`prepareEnvironment` 在发事件前挂上 `ConfigurationPropertySources`，然后触发 `ApplicationEnvironmentPreparedEvent`；`ConfigData` 正是在这个事件里被 `EnvironmentPostProcessorApplicationListener` 调用（[SpringApplication.java:337-355](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L337-L355)）。详细链路见 [Q4](#q4)。

**(3) 容器创建与准备。**

`createApplicationContext()` 通过 `ApplicationContextFactory` SPI 创建上下文（[SpringApplication.java:566-571](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L566-L571)）；Web 应用会选到 `ServletWebServerApplicationContext` 或响应式上下文（注册在 [web-server 的 spring.factories:1-4](../module/spring-boot-web-server/src/main/resources/META-INF/spring.factories#L1-L4)）。

`prepareContext` 里做了几件容易被忽略的事：

```java
// core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L367-L406（节选）
private void prepareContext(...) {
    context.setEnvironment(environment);
    postProcessApplicationContext(context);
    addAotGeneratedInitializerIfNecessary(this.initializers);
    ...
    applyInitializers(context);
    listeners.contextPrepared(context);
    bootstrapContext.close(context);
    ...
    beanFactory.registerSingleton("springApplicationArguments", applicationArguments);
    if (printedBanner != null) {
        beanFactory.registerSingleton("springBootBanner", printedBanner);
    }
    if (this.properties.isLazyInitialization()) {
        context.addBeanFactoryPostProcessor(new LazyInitializationBeanFactoryPostProcessor());
    }
    ...
    if (!AotDetector.useGeneratedArtifacts()) {
        Set<Object> sources = getAllSources();
        Assert.state(!ObjectUtils.isEmpty(sources), "No sources defined");
        load(context, sources.toArray(new Object[0]));
    }
    listeners.contextLoaded(context);
}
```

- `bootstrapContext.close(context)` 发布 `BootstrapContextClosedEvent`，早期阶段共享的对象（例如 ConfigData 注册的 `Binder`）在这里完成交接（[DefaultBootstrapContext.java:123-130](../core/spring-boot/src/main/java/org/springframework/boot/bootstrap/DefaultBootstrapContext.java#L123-L130)）。
- `springApplicationArguments`、`springBootBanner` 是以单例对象形式直接注册进 BeanFactory 的，不是 BeanDefinition。
- `spring.main.lazy-initialization` 只是加了一个 `BeanFactoryPostProcessor`，不会延迟 Web 服务器创建。
- AOT 模式下不再加载主配置类源码，而是使用构建期生成的初始化器（见 [Q11](#q11)）。

**(4) 事件模型：早期事件用初始 multicaster，后期事件走容器。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/context/event/EventPublishingRunListener.java#L63-L105（节选）
public void starting(ConfigurableBootstrapContext bootstrapContext) {
    multicastInitialEvent(new ApplicationStartingEvent(bootstrapContext, this.application, this.args));
}
...
public void contextLoaded(ConfigurableApplicationContext context) {
    for (ApplicationListener<?> listener : this.application.getListeners()) {
        if (listener instanceof ApplicationContextAware contextAware) {
            contextAware.setApplicationContext(context);
        }
        context.addApplicationListener(listener);
    }
    multicastInitialEvent(new ApplicationPreparedEvent(this.application, this.args, context));
}
@Override
public void started(ConfigurableApplicationContext context, Duration timeTaken) {
    context.publishEvent(new ApplicationStartedEvent(this.application, this.args, context, timeTaken));
    AvailabilityChangeEvent.publish(context, LivenessState.CORRECT);
}
@Override
public void ready(ConfigurableApplicationContext context, Duration timeTaken) {
    context.publishEvent(new ApplicationReadyEvent(this.application, this.args, context, timeTaken));
    AvailabilityChangeEvent.publish(context, ReadinessState.ACCEPTING_TRAFFIC);
}
```

| 事件 | 时机 | 关键含义 |
| --- | --- | --- |
| `ApplicationStartingEvent` | 环境准备之前 | 容器还没有，只能通过初始 multicaster 通知 |
| `ApplicationEnvironmentPreparedEvent` | Environment 创建完成 | **ConfigData / EnvironmentPostProcessor 在这里执行** |
| `ApplicationContextInitializedEvent` | Initializer 执行之后 | 上下文已创建但主配置类尚未加载 |
| `ApplicationPreparedEvent` | 主配置类加载完、refresh 之前 | BeanFactory 已可用 |
| `WebServerInitializedEvent` | Web 服务器启动完成后 | 内嵌容器端口已绑定 |
| `ApplicationStartedEvent` | refresh 完成、Runner 之前 | Liveness 变为 `CORRECT` |
| `ApplicationReadyEvent` | Runner 执行完 | Readiness 变为 `ACCEPTING_TRAFFIC` |
| `ApplicationFailedEvent` | 启动失败 | 在关闭上下文前发布 |

**(5) Runner 执行与排序。**

`callRunners` 通过 `beanFactory.getBeanNamesForType(Runner.class)` 拿到所有 Runner，再用 `AnnotationAwareOrderComparator`（或容器配置的依赖比较器）排序（[SpringApplication.java:754-784](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L754-L784)）。`ApplicationRunner` 接收封装后的 `ApplicationArguments`，`CommandLineRunner` 接收原始参数。

### 3.4 追问与坑

1. **「`ApplicationStartedEvent` 和 `ApplicationReadyEvent` 的区别？」**
   Started 表示「容器刷新完成、可以接收流量」，但 Runner 还没跑；Ready 表示「Runner 也跑完了，应用完全就绪」。Liveness 在 Started 时变 CORRECT，Readiness 在 Ready 时变 ACCEPTING_TRAFFIC；Kubernetes 探针正是用这两个状态。

2. **「启动失败时 Boot 做了什么？」**
   `handleRunFailure`：设置 exit code → 发布 `ApplicationFailedEvent` → 调用 `SpringBootExceptionReporter`（内含 `FailureAnalyzer`）输出人类可读诊断 → 关闭上下文并从 shutdown hook 注销（[SpringApplication.java:793-818](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L793-L818)）。详细见 [Q10](#q10)。

3. **「`BootstrapContext` 和 `ApplicationContext` 的关系？」**
   BootstrapContext 存在于「容器创建之前」的窗口期，用来共享 Environment 准备阶段的对象，避免提前注册 BeanDefinition。它在 `prepareContext` 末尾关闭，不是运行期容器。

4. **「Spring Boot 4 的 `SpringApplicationHook` 是什么？」**
   框架内部的扩展点，用来在启动过程中截获 `SpringApplication`。AOT 处理器正是靠它拿到上下文并提前结束 `main`（见 [Q11](#q11)）；普通业务代码不需要使用。

5. **「JVM 关闭钩子什么时候注册？」**
   `refreshContext` 在 `refresh()` 之前把上下文注册到 `SpringApplicationShutdownHook`（[SpringApplication.java:428-433](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L428-L433)）。这样即使 refresh 过程中失败，也能通过钩子清理。

---

<a id="q4"></a>
## Q4. 配置加载：`application.yml`、profile、import 的优先级从哪来？

**面试官问法**：
> `application.yml` 是什么时候加载的？`spring.config.location`、`spring.config.additional-location`、`spring.config.import` 有什么区别？同目录下 `.properties` 和 `.yml` 谁生效？

**面试官在考什么**：Boot 2.4 之后的 **ConfigData API**，以及优先级不是「拍脑袋规定」，而是由加载顺序 + PropertySource 顺序共同决定的。

### 4.1 30 秒版回答

Spring Boot 在 `ApplicationEnvironmentPreparedEvent` 阶段，通过 `EnvironmentPostProcessorApplicationListener` 调用 `ConfigDataEnvironmentPostProcessor`，后者创建 `ConfigDataEnvironment`，把「已有 PropertySource、`spring.config.import`、`spring.config.additional-location`、`spring.config.location`（默认搜索位置）」构造成一棵 contributor 树，处理 import、激活 profile、加载文档，最后按优先级依次 `addLast` 到 Environment。默认位置是 classpath 根、classpath:/config、当前目录、./config、./config/*\/，越靠后优先级越高；同目录下 `.properties` 覆盖 `.yml`；`spring.config.location` 替换默认位置，`additional-location` 追加，`import` 的文档优先于触发它的文档。

### 4.2 加载链路

```mermaid
flowchart TD
    A["ApplicationEnvironmentPreparedEvent"] --> B["EnvironmentPostProcessorApplicationListener"]
    B --> C["ConfigDataEnvironmentPostProcessor（order = HIGHEST+10）"]
    C --> D["ConfigDataEnvironment 构造 contributor 树"]
    D --> E["已有 PropertySource（命令行、系统属性等）"]
    D --> F["spring.config.import"]
    D --> G["spring.config.additional-location"]
    D --> H["spring.config.location / 默认搜索位置"]
    H --> I["解析 import → 加载文档"]
    I --> J["激活 profile（spring.profiles.active/group）"]
    J --> K["再次处理 profile-specific import"]
    K --> L["按优先级 addLast 到 Environment"]
```

### 4.3 源码剖析

**(1) 从哪个事件开始。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironmentPostProcessor.java#L36-L41
public class ConfigDataEnvironmentPostProcessor implements EnvironmentPostProcessor, Ordered {
    public static final int ORDER = Ordered.HIGHEST_PRECEDENCE + 10;
```

`EnvironmentPostProcessor` 由 `EnvironmentPostProcessorApplicationListener` 在环境准备好时统一调用（注册于 [core spring.factories:38-53](../core/spring-boot/src/main/resources/META-INF/spring.factories#L38-L53)），`ConfigDataEnvironmentPostProcessor.ORDER` 保证它先于大多数其他环境后处理器执行。

**(2) 默认搜索位置就写在源码里。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironment.java#L80-L85
static final ConfigDataLocation[] DEFAULT_SEARCH_LOCATIONS;
static {
    List<ConfigDataLocation> locations = new ArrayList<>();
    locations.add(ConfigDataLocation.of("optional:classpath:/;optional:classpath:/config/"));
    locations.add(ConfigDataLocation.of("optional:file:./;optional:file:./config/;optional:file:./config/*/"));
    DEFAULT_SEARCH_LOCATIONS = locations.toArray(new ConfigDataLocation[0]);
}
```

注意两点：
- 每一组内部用 `;` 分隔，表示**同一优先级组**（location group）；
- 默认全部带 `optional:`，找不到不报错。

**(3) 三类 location 属性的地位不同。**

```java
// ConfigDataEnvironment.java#L190-L196
private List<ConfigDataEnvironmentContributor> getInitialImportContributors(Binder binder) {
    List<ConfigDataEnvironmentContributor> initialContributors = new ArrayList<>();
    addInitialImportContributors(initialContributors, binder, IMPORT_PROPERTY, EMPTY_LOCATIONS, false);
    addInitialImportContributors(initialContributors, binder, ADDITIONAL_LOCATION_PROPERTY, EMPTY_LOCATIONS, true);
    addInitialImportContributors(initialContributors, binder, LOCATION_PROPERTY, DEFAULT_SEARCH_LOCATIONS, true);
    return initialContributors;
}
```

- `spring.config.import`：在当前文档中声明额外导入，**导入文档优先于导入它的文档**。
- `spring.config.additional-location`：在默认位置之外追加，优先级高于默认位置。
- `spring.config.location`：一旦设置，**替换**默认位置（默认值不再生效）。

**(4) 优先级如何由代码保证。**

`ConfigDataEnvironmentContributor` 的迭代器明确按「优先级顺序」遍历：先 `AFTER_PROFILE_ACTIVATION` 子树，再 `BEFORE_PROFILE_ACTIVATION` 子树，最后节点自身（[ConfigDataEnvironmentContributor.java:219-228](../core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironmentContributor.java#L219-L228)、[L536-591](../core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironmentContributor.java#L536-L591)）：

```java
// ConfigDataEnvironmentContributor.java#L567-L590（节选）
private ConfigDataEnvironmentContributor fetchIfNecessary() {
    ...
    if (this.current.hasNext()) { ... }
    if (this.children.hasNext()) {
        this.current = this.children.next().iterator();
        return fetchIfNecessary();
    }
    if (this.phase == ImportPhase.AFTER_PROFILE_ACTIVATION) {
        this.phase = ImportPhase.BEFORE_PROFILE_ACTIVATION;
        this.children = getChildren(this.phase).iterator();
        return fetchIfNecessary();
    }
    if (this.phase == ImportPhase.BEFORE_PROFILE_ACTIVATION) {
        this.phase = null;
        this.next = ConfigDataEnvironmentContributor.this;
        return this.next;
    }
    return null;
}
```

「子节点先于父节点」= import 的文档覆盖导入它的文档；profile-specific 的子树先于普通子树 = profile 覆盖非 profile。遍历到谁，就把谁 `addLast` 进 Environment（[ConfigDataEnvironment.java:344-363](../core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironment.java#L344-L363)），先加入的 PropertySource 优先级更高。

**(5) 同目录 `.properties` vs `.yml`。**

`ConfigDataImporter.load` 是**倒序**遍历解析结果并放入 `LinkedHashMap`：

```java
// core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataImporter.java#L104-L135（节选）
private Map<ConfigDataResolutionResult, ConfigData> load(ConfigDataLoaderContext loaderContext,
        List<ConfigDataResolutionResult> candidates) throws IOException {
    Map<ConfigDataResolutionResult, ConfigData> result = new LinkedHashMap<>();
    for (int i = candidates.size() - 1; i >= 0; i--) {
        ...
        result.put(candidate, loaded);
    }
    return Collections.unmodifiableMap(result);
}
```

而 `StandardConfigDataLocationResolver` 生成引用时是 `addFirst`（[StandardConfigDataLocationResolver.java:189-201](../core/spring-boot/src/main/java/org/springframework/boot/context/config/StandardConfigDataLocationResolver.java#L189-L201)），两者叠加后的最终效果是：**同一目录下 `.properties` 先于 `.yml` 加入 Environment，因此 `.properties` 覆盖 `.yml`**，与官方文档一致（[external-config.adoc:42](../documentation/spring-boot-docs/src/docs/antora/modules/reference/pages/features/external-config.adoc#L42)）。

### 4.4 优先级速查表

从高到低（常用项，完整表见 [external-config.adoc:124](../documentation/spring-boot-docs/src/docs/antora/modules/reference/pages/features/external-config.adoc#L124)）：

| 优先级 | 来源 |
| --- | --- |
| 1 | 命令行参数 `--server.port=9090` |
| 2 | `SPRING_APPLICATION_JSON` |
| 3 | ServletConfig / ServletContext 参数 |
| 4 | JNDI `java:comp/env` |
| 5 | Java System properties |
| 6 | OS 环境变量 |
| 7 | `random.*`（RandomValuePropertySource） |
| 8 | 外部 profile-specific 文件：`./config/*/` → `./config/` → `./` |
| 9 | 包内 profile-specific：`classpath:/config/` → `classpath:/` |
| 10 | 外部 `application.*`（同上目录顺序） |
| 11 | 包内 `application.*` |
| 12 | `@PropertySource` |
| 13 | `SpringApplication.setDefaultProperties` |

### 4.5 追问与坑

1. **「为什么 `spring.config.location` 一配，默认的 `application.yml` 就不生效了？」**
   它直接替换 `DEFAULT_SEARCH_LOCATIONS`（[ConfigDataEnvironment.java:198-209](../core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironment.java#L198-L209)）。想保留默认位置请用 `spring.config.additional-location`。

2. **「`spring.config.import` 和 `@PropertySource` 的区别？」**
   ConfigData 的 import 参与 profile 激活、支持目录/通配/可选前缀、参与 AOT 处理，并且导入文档优先于导入者；`@PropertySource` 在配置类解析阶段才生效，不支持 profile-specific 文档和 import 语义。

3. **「profile 是怎么激活的？」**
   先合并 `spring.profiles.active`、`spring.profiles.default`、`spring.profiles.include` 以及 `SpringApplication.setAdditionalProfiles()`；`ConfigDataEnvironment` 在无 profile 阶段先加载普通文档，推导出 profile 后再处理 profile-specific 文档，并把 profile-specific 子树移到更高优先级（[ConfigDataEnvironmentContributor.java:273-286](../core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironmentContributor.java#L273-L286)）。

4. **「多文档 YAML 呢？」**
   `spring.config.activate.on-profile` 控制文档是否激活；同一文件内后出现的文档覆盖先出现的文档。未加条件限制的文档属于无条件文档。

5. **「为什么环境变量能覆盖 YAML？」**
   OS 环境变量在 `ConfigData` 之前就以最高优先级的 PropertySource 存在于 Environment（见 `createContributors` 先把已有 PropertySource 包装成 contributor，[ConfigDataEnvironment.java:155-178](../core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironment.java#L155-L178)），而 ConfigData 文档是后 `addLast` 的。

---

<a id="q5"></a>
## Q5. 配置绑定：`@ConfigurationProperties` 的原理与松散绑定

**面试官问法**：
> `@ConfigurationProperties` 是怎么把 `application.yml` 绑定到对象上的？为什么 `first-name`、`firstName`、`FIRST_NAME` 都能绑上？构造器绑定和 `@Value` 有什么区别？

**面试官在考什么**：BeanPostProcessor 绑定时机、`Binder`/`BindHandler` 链、`ConfigurationPropertyName` 的规范化规则，以及构造器绑定/校验的实现。

### 5.1 30 秒版回答

Boot 应用里的 `ConfigurationPropertiesAutoConfiguration`（本质是 `@EnableConfigurationProperties`）会注册 `ConfigurationPropertiesBindingPostProcessor`；`@EnableConfigurationProperties` 也可直接使用，而 `@ConfigurationPropertiesScan` 负责扫描并注册属性 Bean。该 BeanPostProcessor 在 Bean 初始化前，用 `ConfigurationPropertiesBinder` 创建一个带转换器、占位符解析器和校验器的 `Binder`，以注解的 `prefix` 为根执行 `bind`/`bindOrCreate`。绑定过程中，属性名会被规范化为 kebab-case 的 `ConfigurationPropertyName`，因此 camelCase、环境变量的大写下划线形式都能映射到同一逻辑属性；构造器绑定则通过 `Bindable` + `@ConstructorBinding` 走「值对象」创建路径，最后可用 `@Validated` 触发 JSR-303 校验。

### 5.2 绑定链路

```mermaid
flowchart TD
    A["@EnableConfigurationProperties<br/>（ConfigurationPropertiesAutoConfiguration）"] --> B["EnableConfigurationPropertiesRegistrar"]
    B --> C["注册 ConfigurationPropertiesBindingPostProcessor"]
    S["@ConfigurationPropertiesScan"] --> T["扫描并注册属性 Bean 定义"]
    C --> D["Bean 初始化前：postProcessBeforeInitialization"]
    T --> D
    D --> E["ConfigurationPropertiesBean.get(...)"]
    E --> F["ConfigurationPropertiesBinder.bind(...)"]
    F --> G["Binder.bind(prefix, target, bindHandler)"]
    G --> H["BindHandler 链：<br/>IgnoreErrors / NoUnboundElements / Validation"]
    H --> I["JavaBeanBinder / ValueObjectBinder"]
    I --> J["属性名规范化 + 类型转换"]
```

### 5.3 源码剖析

**(1) 绑定发生在 Bean 初始化之前。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/context/properties/ConfigurationPropertiesBindingPostProcessor.java#L71-L90（节选）
public Object postProcessBeforeInitialization(Object bean, String beanName) throws BeansException {
    if (!hasBoundValueObject(beanName)) {
        bind(ConfigurationPropertiesBean.get(this.applicationContext, bean, beanName));
    }
    return bean;
}

private void bind(@Nullable ConfigurationPropertiesBean bean) {
    if (bean == null) {
        return;
    }
    ...
    this.binder.bind(bean);
}
```

**(2) `Binder` 与 `BindHandler` 责任链。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/context/properties/ConfigurationPropertiesBinder.java#L81-L92
BindResult<?> bind(ConfigurationPropertiesBean propertiesBean) {
    Bindable<?> target = propertiesBean.asBindTarget();
    ConfigurationProperties annotation = propertiesBean.getAnnotation();
    BindHandler bindHandler = getBindHandler(target, annotation);
    return getBinder().bind(annotation.prefix(), target, bindHandler);
}
```

```java
// ConfigurationPropertiesBinder.java#L102-L120（节选）
private <T> BindHandler getBindHandler(Bindable<T> target, ConfigurationProperties annotation) {
    List<Validator> validators = getValidators(target);
    BindHandler handler = getHandler();
    handler = new ConfigurationPropertiesBindHandler(handler);
    if (annotation.ignoreInvalidFields()) {
        handler = new IgnoreErrorsBindHandler(handler);
    }
    if (!annotation.ignoreUnknownFields()) {
        UnboundElementsSourceFilter filter = new UnboundElementsSourceFilter();
        handler = new NoUnboundElementsBindHandler(handler, filter);
    }
    if (!validators.isEmpty()) {
        handler = new ValidationBindHandler(handler, validators.toArray(new Validator[0]));
    }
    ...
    return handler;
}
```

这解释了两个常见配置项的行为：
- `ignoreUnknownFields=false` 会挂上 `NoUnboundElementsBindHandler`，把「配置里存在但对象没有对应属性」视为错误（适合抓拼写错误，但有性能成本）。
- `ignoreInvalidFields=true` 会挂 `IgnoreErrorsBindHandler`，类型转换失败不报错。

**(3) 构造器绑定：Boot 3 之后单个有参构造器可省略注解。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/context/properties/bind/ConstructorBinding.java#L14-L22
/**
 * Annotation that can be used to indicate which constructor to use when binding
 * configuration properties using constructor arguments rather than by calling setters. A
 * single parameterized constructor implicitly indicates that constructor binding should
 * be used unless the constructor is annotated with {@code @Autowired}.
 */
```

`ConfigurationProperties` 注解的 Javadoc 也明确：绑定要么调用 setter，要么在 `@ConstructorBinding` 存在时绑定到构造参数（[ConfigurationProperties.java:18-28](../core/spring-boot/src/main/java/org/springframework/boot/context/properties/ConfigurationProperties.java#L18-L28)）。`Binder.bindOrCreate` 会用 `BindMethod.VALUE_OBJECT` 创建不可变对象（[ConfigurationPropertiesBinder.java:89-92](../core/spring-boot/src/main/java/org/springframework/boot/context/properties/ConfigurationPropertiesBinder.java#L89-L92)）。

**(4) 松散绑定不是「模糊匹配」，而是名称规范化。**

`ConfigurationPropertyName` 的规则（[ConfigurationPropertyName.java:23-39](../core/spring-boot/src/main/java/org/springframework/boot/context/properties/source/ConfigurationPropertyName.java#L23-L39)）：
- 用户属性名由点分隔，元素必须小写，`-` 只用于格式化：`foo-bar` 与 `foobar` 等价；
- `[` `]` 表示 Map key 或集合索引，索引内容区分大小写；
- 系统环境变量通过 `SystemEnvironmentPropertyMapper` 转换：用 `_` 分隔并 `adapt` 成属性名（[SystemEnvironmentPropertyMapper.java:52-66](../core/spring-boot/src/main/java/org/springframework/boot/context/properties/source/SystemEnvironmentPropertyMapper.java#L52-L66)）。

| 配置写法 | 能否绑定到 `my.main-project.person.first-name` |
| --- | --- |
| `my.main-project.person.first-name` | 是（规范形式） |
| `my.mainproject.person.firstName` | 是（去除 `-`、大小写归一） |
| `MY_MAINPROJECT_PERSON_FIRSTNAME` | 是（环境变量映射） |

**(5) 校验。**

`getValidators` 会收集三类校验器（[ConfigurationPropertiesBinder.java:141-156](../core/spring-boot/src/main/java/org/springframework/boot/context/properties/ConfigurationPropertiesBinder.java#L141-L156)）：
1. 容器中的 `ConfigurationPropertiesValidator`；
2. 标了 `@Validated` 且存在 JSR-303 时的 `ConfigurationPropertiesJsr303Validator`；
3. 类型自身实现了 `Validator` 的自校验器。

### 5.4 追问与坑

1. **「为什么 `@ConfigurationProperties` 不支持 SpEL，而 `@Value` 支持？」**
   注解 Javadoc 直接说明：配置值是外部化的，不执行 SpEL（[ConfigurationProperties.java:26-28](../core/spring-boot/src/main/java/org/springframework/boot/context/properties/ConfigurationProperties.java#L26-L28)）。这是有意的安全与一致性设计。

2. **「`@ConfigurationProperties` 和 `@Value` 怎么选？」**
   批量、层级化、需要校验/松散绑定/构造器绑定时用前者；单个值、需要 SpEL 时用后者。`@Value` 在 Bean 创建时由 `AutowiredAnnotationBeanPostProcessor` 处理，不走 ConfigData 的绑定链路。

3. **「构造器绑定和 AOT 有什么关系？」**
   构造器绑定不依赖 setter 反射，AOT 可以为它生成更确定的实例化代码；这也是 Boot 3 之后推荐不可变配置对象的原因之一。

4. **「`@ConfigurationProperties` 的 Bean 名是什么？」**
   通过 `@EnableConfigurationProperties` 注册时，Bean 名是 `<prefix>-<fqcn>` 规则；通过 `@ConfigurationPropertiesScan` 或 `@Component` 注册时遵循组件命名。排查冲突时可以先用 `--debug` 看 BeanDefinition。

5. **「绑定时属性找不到会怎样？」**
   默认 `ignoreUnknownFields=true`，未知字段忽略；若对象属性在配置中缺失且没有默认值，则保持 `null`/默认构造值（或构造器绑定时报缺参）。需要「必须存在」时配合 `@Validated` + `@NotNull`。

---

<a id="q6"></a>
## Q6. 内嵌 Tomcat：服务器何时创建、端口何时绑定？

**面试官问法**：
> Spring Boot 内嵌 Tomcat 是什么时候启动的？为什么端口占用异常总发生在 `refresh` 阶段？`DispatcherServlet` 是什么时候注册进去的？

**面试官在考什么**：`AbstractApplicationContext.refresh()` 的模板方法、`onRefresh` / `finishRefresh` 两个钩子，以及 `SmartLifecycle` 的 phase 排序。

### 6.1 30 秒版回答

`ServletWebServerApplicationContext` 在 `onRefresh()`（refresh 的第 5 步）里创建 `WebServer`：找到唯一的 `ServletWebServerFactory`，调用 `getWebServer(selfInitializer)` 创建 `TomcatWebServer`。此时 Tomcat 会启动内部容器并执行 `ServletContextInitializer`（注册 `DispatcherServlet` 等），但连接器被临时移除且 `bindOnInit=false`，**不绑定端口**。真正的端口绑定发生在 `finishRefresh()` 启动 `SmartLifecycle` 时：`WebServerStartStopLifecycle.start()` 调用 `webServer.start()`，把连接器加回来并绑定端口。因此端口占用异常出现在 refresh 的收尾阶段，并被 `PortInUseFailureAnalyzer` 转成友好提示。

### 6.2 时序

```mermaid
sequenceDiagram
    autonumber
    participant AC as ServletWebServerApplicationContext
    participant F as TomcatServletWebServerFactory
    participant T as TomcatWebServer
    participant L as LifecycleProcessor
    AC->>AC: refresh() → onRefresh()
    AC->>F: getWebServer(selfInitializer)
    F->>T: new TomcatWebServer(tomcat, autoStart, shutdown)
    T->>T: initialize(): 移除 Connector、bindOnInit=false、tomcat.start()
    Note right of T: 内部容器启动，ServletContextInitializer 执行；DispatcherServlet 注册完成
    AC->>AC: refresh() → finishRefresh()
    AC->>L: 启动 SmartLifecycle
    L->>T: WebServerStartStopLifecycle.start() → webServer.start()
    T->>T: addPreviouslyRemovedConnectors() 并绑定端口
    T-->>AC: 发布 ServletWebServerInitializedEvent
```

### 6.3 源码剖析

**(1) `onRefresh` 创建 WebServer。**

```java
// module/spring-boot-web-server/.../ServletWebServerApplicationContext.java#L149-L158
@Override
protected void onRefresh() {
    super.onRefresh();
    try {
        createWebServer();
    }
    catch (Throwable ex) {
        throw new ApplicationContextException("Unable to start web server", ex);
    }
}
```

```java
// ServletWebServerApplicationContext.java#L172-L195（节选）
private void createWebServer() {
    WebServer webServer = this.webServer;
    ServletContext servletContext = getServletContext();
    if (webServer == null && servletContext == null) {
        StartupStep createWebServer = getApplicationStartup().start("spring.boot.webserver.create");
        ServletWebServerFactory factory = getWebServerFactory();
        createWebServer.tag("factory", factory.getClass().toString());
        webServer = factory.getWebServer(getSelfInitializer());
        this.webServer = webServer;
        createWebServer.end();
        getBeanFactory().registerSingleton("webServerGracefulShutdown",
                new WebServerGracefulShutdownLifecycle(webServer));
        getBeanFactory().registerSingleton("webServerStartStop", new WebServerStartStopLifecycle(this, webServer));
    }
    ...
}
```

`getWebServerFactory()` 只从当前 BeanFactory 按类型找，不查父容器；找到多个会直接报错（[ServletWebServerApplicationContext.java:203-215](../module/spring-boot-web-server/src/main/java/org/springframework/boot/web/server/servlet/context/ServletWebServerApplicationContext.java#L203-L215)）。

**(2) Tomcat 构造阶段：启动容器但不绑端口。**

```java
// module/spring-boot-tomcat/.../TomcatWebServer.java#L94-L120（节选）
public TomcatWebServer(Tomcat tomcat, boolean autoStart, Shutdown shutdown) {
    Assert.notNull(tomcat, "'tomcat' must not be null");
    this.tomcat = tomcat;
    this.autoStart = autoStart;
    this.gracefulShutdown = (shutdown == Shutdown.GRACEFUL) ? new GracefulShutdown(tomcat) : null;
    initialize();
}

private void initialize() throws WebServerException {
    logger.info("Tomcat initialized with " + getPortsDescription(false));
    synchronized (this.monitor) {
        try {
            addInstanceIdToEngineName();
            Context context = findContext();
            context.addLifecycleListener((event) -> {
                if (context.equals(event.getSource()) && Lifecycle.START_EVENT.equals(event.getType())) {
                    // Remove service connectors so that protocol binding doesn't happen
                    removeServiceConnectors();
                }
            });
            disableBindOnInit();
            // Start the server to trigger initialization listeners
            this.tomcat.start();
            ...
```

`disableBindOnInit()` 把连接器的 `bindOnInit` 设为 `false`（[TomcatWebServer.java:170-179](../module/spring-boot-tomcat/src/main/java/org/springframework/boot/tomcat/TomcatWebServer.java#L170-L179)）；`tomcat.start()` 只启动容器、触发 `ServletContainerInitializer`，此时 `selfInitializer` 会通过 `WebApplicationContextInitializer` 注册所有 `ServletContextInitializer`（[WebApplicationContextInitializer.java:37-44](../core/spring-boot/src/main/java/org/springframework/boot/web/context/servlet/WebApplicationContextInitializer.java#L37-L44)），`DispatcherServlet` 的 `RegistrationBean` 就在其中。

**(3) 端口在 `start()` 中绑定。**

```java
// module/spring-boot-tomcat/.../TomcatWebServer.java#L214-L247（节选）
@Override
public void start() throws WebServerException {
    synchronized (this.monitor) {
        if (this.started) {
            return;
        }
        if (this.gracefulShutdown != null) {
            this.gracefulShutdown.reset();
        }
        try {
            addPreviouslyRemovedConnectors();
            Connector connector = this.tomcat.getConnector();
            if (connector != null && this.autoStart) {
                performDeferredLoadOnStartup();
            }
            checkThatConnectorsHaveStarted();
            this.started = true;
            logger.info(getStartedLogMessage());
        }
        ...
    }
}
```

**(4) 谁调用 `start()`：`SmartLifecycle`。**

```java
// module/spring-boot-web-server/.../WebServerStartStopLifecycle.java#L31-L53
@Override
public void start() {
    this.webServer.start();
    this.running = true;
    this.applicationContext
        .publishEvent(new ServletWebServerInitializedEvent(this.webServer, this.applicationContext));
}

@Override
public int getPhase() {
    return WebServerApplicationContext.START_STOP_LIFECYCLE_PHASE;
}
```

`AbstractApplicationContext.finishRefresh()` 调用 `LifecycleProcessor.onRefresh()`，按 phase 从小到大启动 `SmartLifecycle`。phase 常量定义在 [WebServerApplicationContext.java:29-35](../module/spring-boot-web-server/src/main/java/org/springframework/boot/web/server/context/WebServerApplicationContext.java#L29-L35)：优雅停机 phase 比「启停 phase」高 1024，因此**停止时先优雅停机、再真正 stop**（见 [Q7](#q7)）。

### 6.4 追问与坑

1. **「为什么 `Tomcat initialized` 日志之后还要等一会才看到 `Tomcat started on port`？」**
   前者发生在 `onRefresh` 的构造阶段（容器已启动、连接器未绑定），后者发生在 `finishRefresh` 的 `start()`。两者之间还执行了所有非 Web 的 Bean 初始化、`ContextRefreshedEvent` 之前的收尾等。

2. **「端口占用为什么不是 `onRefresh` 抛？」**
   `onRefresh` 只创建对象；连接器绑定在 `start()` 的 `addPreviouslyRemovedConnectors()` 里。绑定失败抛 `ConnectorStartFailedException`，`TomcatWebServer.start()` 会转成 `PortInUseException`（[TomcatWebServer.java:234-241](../module/spring-boot-tomcat/src/main/java/org/springframework/boot/tomcat/TomcatWebServer.java#L234-L241)），再由 `PortInUseFailureAnalyzer` 输出友好提示（[PortInUseFailureAnalyzer.java:20-25](../module/spring-boot-web-server/src/main/java/org/springframework/boot/web/server/PortInUseFailureAnalyzer.java#L20-L25)）。

3. **「怎么换 Jetty / Undertow？」**
   引入对应 starter，排除 Tomcat，并保证容器模块提供 `ServletWebServerFactory` 实现；上下文只认 `ServletWebServerFactory` 类型，不关心具体容器。多个工厂同时存在会直接报错。

4. **「随机端口怎么拿到？」**
   监听 `ServletWebServerInitializedEvent` 或注入 `WebServerApplicationContext` 后调用 `getWebServer().getPort()`；`server.port=0` 时实际端口在 `start()` 之后才确定。

5. **「`spring.main.lazy-initialization=true` 会延迟 Tomcat 启动吗？」**
   不会。它只给 BeanFactory 加 `LazyInitializationBeanFactoryPostProcessor`，让普通 Bean 延迟实例化；`ServletWebServerApplicationContext` 和生命周期 Bean 仍按 refresh 流程处理。

---

<a id="q7"></a>
## Q7. 优雅停机：`server.shutdown=graceful` 的真实链路

**面试官问法**：
> 优雅停机是怎么实现的？Tomcat 如何拒绝新请求、等待存量请求？为什么 Boot 4 默认变成 graceful 了？超时时间在哪里配？

**面试官在考什么**：JVM shutdown hook → 容器 close → `SmartLifecycle` phase 逆序 → WebServer 的优雅停机协议，以及「优雅」的边界。

### 7.1 30 秒版回答

JVM 收到 SIGTERM 后运行 `SpringApplicationShutdownHook`，关闭所有已注册的 ApplicationContext。`AbstractApplicationContext.doClose()` 触发 `LifecycleProcessor` 按 phase **从高到低**停止 `SmartLifecycle`：先停 `WebServerGracefulShutdownLifecycle`，调用 `WebServer.shutDownGracefully()`；Tomcat 实现会暂停所有 Connector、关闭监听 socket，然后轮询活动请求数，直到为 0 或超时/中止。随后 phase 更低的 `WebServerStartStopLifecycle` 调用 `webServer.stop()`，最后上下文销毁、`destroy()` Tomcat。等待上限由 `spring.lifecycle.timeout-per-shutdown-phase` 控制，默认 30 秒；本仓库 4.x 的 `server.shutdown` 默认值是 `graceful`。

### 7.2 停机时序

```mermaid
sequenceDiagram
    autonumber
    participant JVM as JVM ShutdownHook
    participant APP as SpringApplicationShutdownHook
    participant LC as LifecycleProcessor
    participant G as WebServerGracefulShutdownLifecycle
    participant T as Tomcat GracefulShutdown
    participant S as WebServerStartStopLifecycle
    JVM->>APP: run()
    APP->>APP: context.close()（并等待 inactive）
    APP->>LC: stop SmartLifecycle（phase 高 → 低）
    LC->>G: stop(callback)
    G->>T: shutDownGracefully()
    T->>T: connector.pause() + closeServerSocketGraceful()
    loop 每 50ms
        T->>T: isActive()（异步计数 + allocated 线程）
    end
    T-->>G: shutdownComplete(IDLE / REQUESTS_ACTIVE)
    LC->>S: stop() → webServer.stop()
    S->>T: 移除 Connector、abort 优雅停机
    APP->>T: webServer.destroy()（doClose）
```

### 7.3 源码剖析

**(1) 默认值：4.x 默认优雅停机。**

```java
// module/spring-boot-web-server/.../ServerProperties.java#L98-L101
/**
 * Type of shutdown that the server will support.
 */
private Shutdown shutdown = Shutdown.GRACEFUL;
```

3.x 的默认值是 `IMMEDIATE`；本仓库升级到 4.x 后默认优雅停机。面试时如果对方用 3.x，务必先确认版本，再谈默认值。

**(2) 生命周期 phase：优雅停机先于真正 stop。**

```java
// module/spring-boot-web-server/.../WebServerApplicationContext.java#L29-L35
int GRACEFUL_SHUTDOWN_PHASE = SmartLifecycle.DEFAULT_PHASE - 1024;
int START_STOP_LIFECYCLE_PHASE = GRACEFUL_SHUTDOWN_PHASE - 1024;
```

`DefaultLifecycleProcessor` 停止时按 phase 降序处理，所以先执行 `WebServerGracefulShutdownLifecycle`（phase 更高），再执行 `WebServerStartStopLifecycle`。优雅停机的生命周期实现本身不直接停服务器，只触发 drain：

```java
// module/spring-boot-web-server/.../WebServerGracefulShutdownLifecycle.java#L32-L56（节选）
@Override
public void start() {
    this.running = true;
}

@Override
public void stop(Runnable callback) {
    this.running = false;
    this.webServer.shutDownGracefully((result) -> callback.run());
}

@Override
public int getPhase() {
    return WebServerApplicationContext.GRACEFUL_SHUTDOWN_PHASE;
}
```

**(3) Tomcat 的「优雅」做了什么。**

```java
// module/spring-boot-tomcat/.../GracefulShutdown.java#L42-L101（节选）
void shutDownGracefully(GracefulShutdownCallback callback) {
    logger.info("Commencing graceful shutdown. Waiting for active requests to complete");
    CountDownLatch shutdownUnderway = new CountDownLatch(1);
    new Thread(() -> doShutdown(callback, shutdownUnderway), "tomcat-shutdown").start();
    try {
        shutdownUnderway.await();
    }
    ...
}

private void doShutdown(GracefulShutdownCallback callback, CountDownLatch shutdownUnderway) {
    try {
        List<Connector> connectors = getConnectors();
        connectors.forEach(this::close);
        GracefulShutdownResult result = awaitInactiveOrAborted(shutdownUnderway);
        ...
        callback.shutdownComplete(result);
    }
    finally {
        shutdownUnderway.countDown();
    }
}

private void close(Connector connector) {
    connector.pause();
    connector.getProtocolHandler().closeServerSocketGraceful();
}
```

- `pause()`：Connector 不再接受新请求；
- `closeServerSocketGraceful()`：关闭监听 socket，但已建立的连接继续处理；
- `isActive()` 检查 `StandardContext.getInProgressAsyncCount()` 和 `StandardWrapper.getCountAllocated()`（[GracefulShutdown.java:103-129](../module/spring-boot-tomcat/src/main/java/org/springframework/boot/tomcat/GracefulShutdown.java#L103-L129)），即「异步请求 + 正在分配线程处理的请求」。

**(4) 谁等待、谁超时。**

`WebServer.shutDownGracefully` 的默认实现是立即回调（[WebServer.java:39-51](../module/spring-boot-web-server/src/main/java/org/springframework/boot/web/server/WebServer.java#L39-L51)）；Tomcat 覆盖为真正的 drain。`DefaultLifecycleProcessor` 按每个 phase 的 timeout 等待回调，超时由 `spring.lifecycle.timeout-per-shutdown-phase` 决定，默认 30 秒（[LifecycleProperties.java:18-25](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/context/LifecycleProperties.java#L18-L25)）。超时后生命周期处理器继续停止后续 phase，`TomcatWebServer.stop()` 会 `gracefulShutdown.abort()` 并移除连接器（[TomcatWebServer.java:338-358](../module/spring-boot-tomcat/src/main/java/org/springframework/boot/tomcat/TomcatWebServer.java#L338-L358)）。

**(5) 关闭钩子负责「关完再退」。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/SpringApplicationShutdownHook.java#L93-L108
@Override
public void run() {
    Set<ConfigurableApplicationContext> contexts;
    Set<ConfigurableApplicationContext> closedContexts;
    List<Handler> handlers;
    synchronized (SpringApplicationShutdownHook.class) {
        this.inProgress = true;
        contexts = new LinkedHashSet<>(this.contexts);
        closedContexts = new LinkedHashSet<>(this.closedContexts);
        handlers = new ArrayList<>(this.handlers.getActions());
        Collections.reverse(handlers);
    }
    contexts.forEach(this::closeAndWait);
    closedContexts.forEach(this::closeAndWait);
    handlers.forEach(Handler::run);
}
```

`closeAndWait` 会等 context 真正 inactive（[SpringApplicationShutdownHook.java:132-144](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplicationShutdownHook.java#L132-L144)），避免 `close()` 返回后 JVM 立刻退出、后台线程还在处理。

### 7.4 追问与坑

1. **「graceful 和 immediate 的区别？」**
   `immediate` 直接停 Tomcat；`graceful` 先拒绝新请求、等待存量请求。注意 graceful **不会**无限等待：受 phase timeout 限制，且 `stop()` 会 abort。

2. **「长连接/WebSocket 会不会让优雅停机卡住？」**
   会。Tomcat 的活动请求判断包含异步请求和已分配线程的请求；长连接如果没有请求处理，可能不计入 active，但保持连接本身可能影响 socket 关闭行为。生产上通常配合 K8s `preStop` 延迟和 Readiness 摘流量。

3. **「K8s 场景怎么配合？」**
   `ServletWebServerApplicationContext.doClose()` 会先发布 `ReadinessState.REFUSING_TRAFFIC`（[ServletWebServerApplicationContext.java:160-165](../module/spring-boot-web-server/src/main/java/org/springframework/boot/web/server/servlet/context/ServletWebServerApplicationContext.java#L160-L165)），让 Readiness 探针先失败；但关闭钩子执行时进程已在退出流程，实际摘流量通常依赖 K8s 的 `preStop` + 探针周期。两者配合才稳。

4. **「Tomcat 的 `stop()` 和 `destroy()` 分别做什么？」**
   `stop()`：标记停止、abort 优雅停机、移除连接器；`destroy()`：停止并销毁 Tomcat。上下文 `doClose` 先执行生命周期 stop，最终调用 `webServer.destroy()`。

5. **「非 Web 应用有优雅停机吗？」**
   有 `SmartLifecycle` 的通用阶段机制，但没有 Web 请求 drain 的概念；`spring.lifecycle.timeout-per-shutdown-phase` 同样适用。

---

<a id="q8"></a>
## Q8. `java -jar`：Fat Jar 与自定义类加载器

**面试官问法**：
> `java -jar app.jar` 为什么能直接运行？Spring Boot 的可执行 Jar 和普通 Jar 有什么不同？为什么不能把依赖直接解压到 `BOOT-INF/lib` 后用普通 `-cp` 跑？

**面试官在考什么**：可执行 Jar 的布局、`JarLauncher`、嵌套 Jar 的 URL 协议、`LaunchedClassLoader` 的委派模型。

### 8.1 30 秒版回答

Spring Boot 的 `bootJar` 不是普通 Jar：依赖被放在 `BOOT-INF/lib/`，业务类在 `BOOT-INF/classes/`，再打入一个很小的 loader 模块。Manifest 的 `Main-Class` 是 `org.springframework.boot.loader.launch.JarLauncher`，`Start-Class` 才是业务主类。`JarLauncher` 用自定义的 `LaunchedClassLoader` 读取嵌套 Jar 中的类和资源（标准 `URLClassLoader` 不支持 Jar 内嵌 Jar），设置线程上下文类加载器后反射调用 `Start-Class` 的 `main`。所以它不是靠 `-cp` 把依赖摊平，而是靠 loader 在运行时解析嵌套归档。

### 8.2 可执行 Jar 结构与启动链

```mermaid
flowchart TD
    A["app.jar"] --> B["META-INF/MANIFEST.MF<br/>Main-Class: JarLauncher<br/>Start-Class: com.example.App"]
    A --> C["org/springframework/boot/loader/**<br/>JarLauncher / LaunchedClassLoader"]
    A --> D["BOOT-INF/classes/**<br/>业务类与 resources"]
    A --> E["BOOT-INF/lib/**<br/>依赖 jar（可嵌套）"]
    B --> F["java -jar → JarLauncher.main"]
    F --> G["Launcher.launch()"]
    G --> H["LaunchedClassLoader<br/>读取嵌套 Jar URL"]
    H --> I["反射调用 Start-Class.main"]
```

### 8.3 源码剖析

**(1) 布局约定写在 `JarLauncher` 的 Javadoc 里。**

```java
// loader/spring-boot-loader/.../launch/JarLauncher.java#L8-L30
/**
 * {@link Launcher} for JAR based archives. This launcher assumes that dependency jars are
 * included inside a {@code /BOOT-INF/lib} directory and that application classes are
 * included inside a {@code /BOOT-INF/classes} directory.
 * ...
 */
public class JarLauncher extends ExecutableArchiveLauncher {
    ...
    public static void main(String[] args) throws Exception {
        new JarLauncher().launch(args);
    }
}
```

**(2) `Launcher.launch`：自定义类加载器 + 反射调用主类。**

```java
// loader/spring-boot-loader/.../launch/Launcher.java#L86-L97（节选）
protected void launch(ClassLoader classLoader, String mainClassName, String[] args) throws Exception {
    Thread.currentThread().setContextClassLoader(classLoader);
    Class<?> mainClass = Class.forName(mainClassName, false, classLoader);
    Method mainMethod = getMainMethod(mainClass);
    mainMethod.setAccessible(true);
    if (mainMethod.getParameterCount() == 0) {
        mainMethod.invoke(null);
    }
    else {
        mainMethod.invoke(null, new Object[] { args });
    }
}
```

类加载器由 `LaunchedClassLoader` 承担（[Launcher.java:70-77](../loader/spring-boot-loader/src/main/java/org/springframework/boot/loader/launch/Launcher.java#L70-L77)）：

```java
// loader/spring-boot-loader/.../launch/Launcher.java#L70-L77
protected ClassLoader createClassLoader(Collection<URL> urls) throws Exception {
    return createClassLoader(urls.toArray(new URL[0]));
}

private ClassLoader createClassLoader(URL[] urls) {
    ClassLoader parent = getClass().getClassLoader();
    return new LaunchedClassLoader(isExploded(), getArchive(), urls, parent);
}
```

**(3) `Start-Class` 从 Manifest 读取。**

```java
// loader/spring-boot-loader/.../launch/ExecutableArchiveLauncher.java#L54-L62
protected String getMainClass() throws Exception {
    Manifest manifest = this.archive.getManifest();
    String mainClass = (manifest != null) ? manifest.getMainAttributes().getValue(START_CLASS_ATTRIBUTE) : null;
    if (mainClass == null) {
        throw new IllegalStateException("No 'Start-Class' manifest entry specified in " + this);
    }
    return mainClass;
}
```

打包插件负责写入 `Main-Class` / `Start-Class`（[BootArchiveSupport.java:81](../build-plugin/spring-boot-gradle-plugin/src/main/java/org/springframework/boot/gradle/tasks/bundling/BootArchiveSupport.java#L81)、[BootArchiveSupport.java:52](../build-plugin/spring-boot-gradle-plugin/src/main/java/org/springframework/boot/gradle/tasks/bundling/BootArchiveSupport.java#L52)）。

**(4) 嵌套 Jar 如何被读取。**
`LaunchedClassLoader` 通过 `JarUrlClassLoader` 间接继承 `URLClassLoader`（[JarUrlClassLoader.java:42](../loader/spring-boot-loader/src/main/java/org/springframework/boot/loader/net/protocol/jar/JarUrlClassLoader.java#L42)），`JarFileArchive` 负责把 `BOOT-INF/lib/*.jar` 映射成 URL；Boot 还注册了自己的 `jar:` 协议处理器（[Handler.java:22](../loader/spring-boot-loader/src/main/java/org/springframework/boot/loader/net/protocol/jar/Handler.java#L22)），它支持在 `jar:` URL 中带嵌套路径（内部使用 `nested:` 形式，[JarUrl.java:63](../loader/spring-boot-loader/src/main/java/org/springframework/boot/loader/net/protocol/jar/JarUrl.java#L63)）。标准 JDK 的 `JarURLConnection` 不支持「Jar 里的 Jar」，所以必须自定义。

### 8.4 追问与坑

1. **「这算破坏双亲委派吗？」**
   不算典型意义上的「子优先」。`LaunchedClassLoader` 的 parent 是应用类加载器，`org.springframework.boot.loader` 包由 parent 加载；业务类和依赖在 `BOOT-INF` 中，parent 看不到，自然由 `LaunchedClassLoader` 加载。它只是扩展了「如何读取嵌套归档」，不是把委派顺序反过来。

2. **「`PropertiesLauncher` 有什么用？」**
   支持 `loader.path`、`loader.main`、外部目录/通配符等更灵活的类路径配置，适合需要把依赖放在 Jar 外的场景；`JarLauncher` 是固定布局的默认启动器。

3. **「可执行 War 呢？」**
   `WarLauncher` 的依赖在 `WEB-INF/lib` / `WEB-INF/lib-provided`，同时支持部署到外部 Servlet 容器；核心仍然是 loader + 自定义类加载器。

4. **「分层的 `layers.idx` 有什么用？」**
   把依赖按变更频率分层（dependencies / spring-boot-loader / snapshot-dependencies / application），配合 Docker 镜像层缓存，代码改动只重建最后一层。它不影响运行期加载语义。

5. **「为什么 Fat Jar 不能再被其他项目当普通依赖引用？」**
   类在 `BOOT-INF/classes` 下，不在 Jar 根路径；标准类路径扫描看不到。要复用请发布普通 Jar（`-plain.jar`）或使用独立的 `autoconfigure` 模块。

---

<a id="q9"></a>
## Q9. Starter 与 SPI：为什么注册文件从 `spring.factories` 换成了 `.imports`

**面试官问法**：
> 让你写一个公司内部的 Spring Boot Starter，你会怎么设计？自动配置类怎么注册？为什么 Boot 3 不再支持用 `spring.factories` 注册自动配置？

**面试官在考什么**：Starter 的模块拆分、条件设计、注册机制演进，以及「不要过度自动配置」的工程判断。

### 9.1 30 秒版回答

一个规范的 Starter 通常拆成两个模块：`xxx-spring-boot-autoconfigure` 放自动配置和配置属性，`xxx-spring-boot-starter` 只做依赖聚合（依赖 autoconfigure + 第三方库）。自动配置类用 `@AutoConfiguration` 标注，配合 `@ConditionalOnClass`、`@ConditionalOnMissingBean`、`@ConditionalOnProperty` 等条件，在 `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports` 中每行写一个全限定类名注册。Boot 3 起不再从 `spring.factories` 读取自动配置，原因是 `.imports` 更轻、可去重、按注解类型隔离，且避免把所有扩展点混在一个文件里；`spring.factories` 继续用于其他 SPI。

### 9.2 Starter 结构

```mermaid
flowchart LR
    A["业务应用"] --> B["xxx-spring-boot-starter<br/>（只做依赖聚合）"]
    B --> C["xxx-spring-boot-autoconfigure"]
    C --> D["@AutoConfiguration 类"]
    C --> E["@ConfigurationProperties 属性类"]
    C --> F["META-INF/spring/...AutoConfiguration.imports"]
    D --> G["条件装配：OnClass / OnMissingBean / OnProperty"]
```

目录结构示意：

```text
xxx-spring-boot/
├── xxx-spring-boot-autoconfigure/
│   ├── src/main/java/com/acme/xxx/autoconfigure/
│   │   ├── XxxAutoConfiguration.java
│   │   └── XxxProperties.java
│   └── src/main/resources/META-INF/spring/
│       └── org.springframework.boot.autoconfigure.AutoConfiguration.imports
└── xxx-spring-boot-starter/
    └── pom.xml   <!-- 只依赖 autoconfigure + 第三方库 -->
```

### 9.3 源码剖析

**(1) 注册文件格式。**

```text
# core/spring-boot-autoconfigure/.../org.springframework.boot.autoconfigure.AutoConfiguration.imports（节选）
org.springframework.boot.autoconfigure.admin.SpringApplicationAdminJmxAutoConfiguration
org.springframework.boot.autoconfigure.aop.AopAutoConfiguration
org.springframework.boot.autoconfigure.availability.ApplicationAvailabilityAutoConfiguration
```

`ImportCandidates.load` 按注解全限定名拼出文件路径，逐行读取并支持 `#` 注释（[ImportCandidates.java:60-117](../core/spring-boot/src/main/java/org/springframework/boot/context/annotation/ImportCandidates.java#L60-L117)）。

**(2) `@AutoConfiguration` 的语义。**

```java
// core/spring-boot-autoconfigure/.../AutoConfiguration.java#L44-L50
@Target(ElementType.TYPE)
@Retention(RetentionPolicy.RUNTIME)
@Documented
@Configuration(proxyBeanMethods = false)
@AutoConfigureBefore
@AutoConfigureAfter
public @interface AutoConfiguration { ... }
```

它强制 `proxyBeanMethods=false`，并把排序注解组合进来。自动配置类应当是**顶层类**，不要用 `@ComponentScan` 扫描业务包。

**(3) 条件设计的最小集合。**

- `@ConditionalOnClass`：依赖存在才装配；
- `@ConditionalOnMissingBean`：用户没定义才兜底；
- `@ConditionalOnProperty`：显式开关；
- `@AutoConfigureBefore/After`：处理自动配置之间的依赖顺序；
- `@ConditionalOnWebApplication` / `@ConditionalOnBean`：按应用类型或已有 Bean 决策。

**(4) 为什么换成 `.imports`。**
Boot 3 起，`AutoConfigurationImportSelector` 只通过 `ImportCandidates` 读取 `.imports`（[AutoConfigurationImportSelector.java:189-199](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/AutoConfigurationImportSelector.java#L189-L199)）。`spring.factories` 是 `java.util.Properties` 格式，所有扩展点混在一起，无法按候选类型分别加载；`.imports` 是纯文本列表，更利于去重、按需读取和工具处理。注意：**其他 SPI 仍然使用 `spring.factories`**，例如 `EnvironmentPostProcessor`、`SpringApplicationRunListener`、`FailureAnalyzer`（见 [core spring.factories](../core/spring-boot/src/main/resources/META-INF/spring.factories)）。

**(5) 4.x 的模块化补充。**
Boot 4 把自动配置按技术域拆到 `module/spring-boot-*`，每个模块自带 `.imports`。类搬迁通过 `.replacements` 兼容旧类名（见 [Q1](#q1)）。写内部 starter 时，仍按「一个 autoconfigure 模块 + 一个 starter 聚合模块」组织即可，不必跟随官方拆得那么细。

### 9.4 追问与坑

1. **「自动配置类里能用 `@ComponentScan` 吗？」**
   不要。Starter 无法预知使用方的包结构，扫描会带来不可控的副作用；用 `@Import`、`@Bean` 和条件装配显式声明。

2. **「用户如何覆盖 Starter 的默认 Bean？」**
   用户在自己的 `@Configuration` 中定义同类型 Bean；由于自动配置是延迟导入，用户 Bean 先注册，`@ConditionalOnMissingBean` 会让默认配置退让。也可以在 `XxxAutoConfiguration` 上用 `@AutoConfigureAfter` 保证顺序。

3. **「怎么让自动配置在缺少某依赖时整体跳过，而不是启动报错？」**
   在类上放 `@ConditionalOnClass`，并注意注解里只引用类名/`name`，不要引用类字面量（元注解场景）。方法级 `@ConditionalOnClass` 可与类级组合。

4. **「配置元数据（IDE 提示）怎么生成？」**
   引入 `spring-boot-configuration-processor`，编译期生成 `META-INF/spring-configuration-metadata.json`；自动配置的过滤元数据由 `spring-boot-autoconfigure-processor` 生成。

5. **「Starter 版本管理？」**
   继承 `spring-boot-dependencies` BOM 或导入 BOM，避免各模块版本漂移；Starter 本身尽量不写版本号。

---

<a id="q10"></a>
## Q10. 诊断：自动配置不生效 / 启动失败怎么查？

**面试官问法**：
> 线上/本地遇到「某个 Bean 没注入」「自动配置好像没生效」「端口被占用」，你会怎么排查？Spring Boot 内部提供了哪些诊断机制？

**面试官在考什么**：是否知道 ConditionEvaluationReport、FailureAnalyzer、Actuator `/conditions` 的存在和工作原理，而不是只会「加日志试试」。

### 10.1 30 秒版回答

两条链路：
1. **条件不匹配**：每个 `SpringBootCondition` 的评估结果都会写入 `ConditionEvaluationReport`。开启 `--debug` 会由 `ConditionEvaluationReportLoggingListener` 打印完整报告；暴露 Actuator 后访问 `/actuator/conditions` 可以看到正/负匹配及原因。
2. **启动失败**：`SpringApplication.handleRunFailure` 会调用 `SpringBootExceptionReporter`，默认实现 `FailureAnalyzers` 从 `spring.factories` 加载所有 `FailureAnalyzer`，匹配异常后输出「描述 + 建议动作」，例如端口占用、Bean 定义覆盖、绑定失败、配置位置不存在等。

### 10.2 诊断链路

```mermaid
flowchart TD
    A["启动异常 / Bean 缺失"] --> B{类型}
    B -->|条件不匹配| C["ConditionEvaluationReport"]
    C --> D["--debug 日志"]
    C --> E["Actuator /actuator/conditions"]
    B -->|启动异常| F["handleRunFailure"]
    F --> G["SpringBootExceptionReporter"]
    G --> H["FailureAnalyzers"]
    H --> I["匹配具体 FailureAnalyzer"]
    I --> J["FailureAnalysisReporter<br/>输出描述 + 建议"]
```

### 10.3 源码剖析

**(1) 条件报告：每个条件都留痕。**

`SpringBootCondition.recordEvaluation` 把结果写入 BeanFactory 上的 `ConditionEvaluationReport`（[SpringBootCondition.java:91-96](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/condition/SpringBootCondition.java#L91-L96)）。报告按来源分组，并能为未匹配的类补充「Ancestor 未匹配」信息（[ConditionEvaluationReport.java:103-123](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/condition/ConditionEvaluationReport.java#L103-L123)）。

`ConditionEvaluationReportLoggingListener` 默认以 DEBUG 级别输出报告（[ConditionEvaluationReportLoggingListener.java:26-28](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/logging/ConditionEvaluationReportLoggingListener.java#L26-L28)），它作为 `ApplicationContextInitializer` 注册在 `spring.factories` 中。因此：

```bash
# 方式一：启动参数
java -jar app.jar --debug

# 方式二：只开自动配置相关日志
--logging.level.org.springframework.boot.autoconfigure=DEBUG
```

**(2) Actuator 端点：结构化的条件报告。**

```java
// module/spring-boot-actuator-autoconfigure/.../ConditionsReportEndpoint.java#L44-L54（节选）
@Endpoint(id = "conditions")
public class ConditionsReportEndpoint {
    ...
    @ReadOperation
    public ConditionsDescriptor conditions() {
        Map<String, ContextConditionsDescriptor> contextConditionEvaluations = new HashMap<>();
        ConfigurableApplicationContext target = this.context;
        while (target != null) {
            contextConditionEvaluations.put(target.getId(), new ContextConditionsDescriptor(target));
            target = getConfigurableParent(target);
        }
        return new ConditionsDescriptor(contextConditionEvaluations);
    }
}
```

注意：端点默认不暴露，需要 `management.endpoints.web.exposure.include=conditions`（或包含在通配配置中）；父上下文也会被遍历。

**(3) 失败分析：`FailureAnalyzers` 的匹配流程。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/diagnostics/FailureAnalyzers.java#L56-L100（节选）
private static List<FailureAnalyzer> loadFailureAnalyzers(...) {
    List<FailureAnalyzer> analyzers = new ArrayList<>(springFactoriesLoader.load(FailureAnalyzer.class, ...));
    analyzers.add(FailureAnalyzedException::analyze);
    return Collections.unmodifiableList(analyzers);
}

public boolean reportException(Throwable failure) {
    FailureAnalysis analysis = analyze(failure, this.analyzers);
    return report(analysis);
}

private FailureAnalysis analyze(Throwable failure, List<FailureAnalyzer> analyzers) {
    for (FailureAnalyzer analyzer : analyzers) {
        try {
            FailureAnalysis analysis = analyzer.analyze(failure);
            if (analysis != null) {
                return analysis;
            }
        }
        ...
    }
    return null;
}
```

具体分析器按异常类型匹配，例如端口占用：

```java
// module/spring-boot-web-server/.../PortInUseFailureAnalyzer.java#L17-L25
class PortInUseFailureAnalyzer extends AbstractFailureAnalyzer<PortInUseException> {
    @Override
    protected FailureAnalysis analyze(Throwable rootFailure, PortInUseException cause) {
        return new FailureAnalysis("Web server failed to start. Port " + cause.getPort() + " was already in use.",
                "Identify and stop the process that's listening on port " + cause.getPort() + " or configure this "
                        + "application to listen on another port.",
                cause);
    }
}
```

Boot 自带的分析器覆盖：Bean 定义覆盖、Bean 当前创建中（循环依赖）、绑定失败、校验失败、配置位置不存在、AOT 初始化器缺失等（完整清单见 [core spring.factories:55-74](../core/spring-boot/src/main/resources/META-INF/spring.factories#L55-L74)）。

### 10.4 常见场景排查表

| 现象 | 首选排查点 | 典型原因 |
| --- | --- | --- |
| 自动配置没生效 | `--debug` / `/actuator/conditions` | 条件类缺失、被 exclude、用户 Bean 已存在、属性开关关闭 |
| 注入失败 `NoSuchBeanDefinitionException` | 条件报告 + Bean 扫描范围 | 包不在扫描范围、自动配置未匹配、profile 未激活 |
| 配置绑定失败 | `BindFailureAnalyzer` / `BindValidationFailureAnalyzer` | 类型不匹配、未知字段、JSR-303 校验失败 |
| 启动端口占用 | `PortInUseFailureAnalyzer` | 端口被占、随机端口冲突、多个 WebServerFactory |
| Bean 定义覆盖报错 | `BeanDefinitionOverrideFailureAnalyzer` | 同名 Bean 重复注册、开启/关闭 `allow-bean-definition-overriding` |
| 配置文件没加载 | `ConfigDataNotFoundFailureAnalyzer` | 位置写错、缺少 `optional:`、profile 文件名不对 |
| 循环依赖 | `BeanCurrentlyInCreationFailureAnalyzer` | 构造器循环、`allow-circular-references=false`（默认） |

### 10.5 追问与坑

1. **「`--debug` 和 `--trace` 有什么区别？」**
   `--debug` 打开核心日志（含条件报告）的 DEBUG；`--trace` 更啰嗦，包含所有日志组的 TRACE。生产上优先用 Actuator 端点和精确 logger 级别。

2. **「条件报告在生产能开吗？」**
   `/actuator/conditions` 有信息暴露风险，应配合端点鉴权/内网访问；`--debug` 日志量大，按需临时开启。

3. **「为什么 `@ConditionalOnMissingBean` 没退让？」**
   检查自动配置之间的顺序：后面的自动配置看不到前面尚未注册的 Bean；也可能用户 Bean 是 `FactoryBean` 产物，`allowEagerInit=false` 导致条件看不到。用报告确认「matched / did not match」的具体原因。

4. **「`FailureAnalyzer` 没命中怎么办？」**
   看完整堆栈和 `FailureAnalysisReporter` 输出；自定义异常可实现 `FailureAnalyzer` 并通过 `spring.factories` 注册。注意：分析器只负责「解释」，不负责修复。

---

<a id="q11"></a>
## Q11. 加分题：AOT 与 Native Image 原理

**面试官问法**：
> Spring Boot 3 的 AOT 是什么？为什么 Native Image 启动快、内存低？AOT 模式下 Spring 的反射和条件装配怎么办？

**面试官在考什么**：是否理解「把运行期工作前移到构建期」的本质，以及 GraalVM 封闭世界（closed-world）假设带来的约束。

### 11.1 30 秒版回答

AOT（Ahead-Of-Time）在**构建期**启动一次应用上下文，把 Bean 定义、条件评估结果、代理、反射需求等转成 Java 源码和资源，运行期直接使用生成的 `ApplicationContextInitializer`，跳过类路径扫描和大部分反射。Native Image 再把这份 AOT 结果编译成机器码，做到启动即运行。代价是「封闭世界」：运行期动态加载的类、反射、资源、代理必须提前通过 `RuntimeHints` 注册；构建期与运行期环境不一致（profile、外部配置）时，需要特别验证。

### 11.2 AOT 流水线

```mermaid
flowchart TD
    A["构建期：SpringApplicationAotProcessor"] --> B["SpringApplicationHook 截获 main()"]
    B --> C["以 AOT 模式运行应用上下文"]
    C --> D["ContextAotProcessor 生成源码/资源"]
    D --> E["ApplicationContextInitializer<br/>BeanDefinition 注册代码"]
    D --> F["RuntimeHints<br/>反射 / 资源 / 代理 / 序列化"]
    E --> G["编译 + native-image"]
    F --> G
    G --> H["运行期：AotDetector 检测到生成物<br/>直接使用生成初始化器"]
```

### 11.3 源码剖析

**(1) AOT 处理器通过 Hook 运行 `main` 并截获上下文。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/SpringApplicationAotProcessor.java#L47-L60
@Override
protected GenericApplicationContext prepareApplicationContext(Class<?> application) {
    return new AotProcessorHook(application).run(() -> {
        Method mainMethod = getMainMethod(application);
        mainMethod.setAccessible(true);
        if (mainMethod.getParameterCount() == 0) {
            ReflectionUtils.invokeMethod(mainMethod, null);
        }
        else {
            ReflectionUtils.invokeMethod(mainMethod, null, new Object[] { this.applicationArgs });
        }
        return Void.class;
    });
}
```

`AotProcessorHook` 实现 `SpringApplicationHook`，在 `SpringApplication` 创建上下文时截获它，然后让 `main` 提前退出（[SpringApplicationAotProcessor.java:92-120](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplicationAotProcessor.java#L92-L120)）。后续源码生成由 Spring Framework 的 `ContextAotProcessor` 完成。

**(2) 运行期如何切换到生成物。**

```java
// core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L399-L425（节选）
if (!AotDetector.useGeneratedArtifacts()) {
    // Load the sources
    Set<Object> sources = getAllSources();
    ...
    load(context, sources.toArray(new Object[0]));
}
...
if (AotDetector.useGeneratedArtifacts()) {
    List<ApplicationContextInitializer<?>> aotInitializers = ...
    String initializerClassName = this.mainApplicationClass.getName() + "__ApplicationContextInitializer";
    ...
    aotInitializers.add(AotApplicationContextInitializer.forInitializerClasses(initializerClassName));
    ...
}
```

`AotDetector` 来自 Spring Framework，检测 `spring.aot.enabled` 系统属性或 Native Image 环境。普通 JVM 上也可以开启 AOT 模式，用来验证生成物的正确性。

**(3) 条件与 Bean 定义在构建期固化。**
AOT 模式下，`DefaultApplicationContextFactory` 会创建 `GenericApplicationContext` 而不是 `AnnotationConfigApplicationContext`（[DefaultApplicationContextFactory.java:55-60](../core/spring-boot/src/main/java/org/springframework/boot/DefaultApplicationContextFactory.java#L55-L60)），因为不需要注解扫描；`SpringApplication.prepareContext` 也不再加载主配置类。Bean 定义的注册改由生成的初始化器完成。

**(4) RuntimeHints：给 GraalVM 的「白名单」。**
封闭世界下，反射、资源、动态代理、序列化、JNI 都需要提前声明。Boot/Framework 通过 `RuntimeHintsRegistrar` 注册，例如 Web 应用类型判定所需的类：

```java
// core/spring-boot/src/main/java/org/springframework/boot/WebApplicationType.java#L71-L84
static class WebApplicationTypeRuntimeHints implements RuntimeHintsRegistrar {
    @Override
    public void registerHints(RuntimeHints hints, @Nullable ClassLoader classLoader) {
        for (String servletIndicatorClass : SERVLET_INDICATOR_CLASSES) {
            registerTypeIfPresent(servletIndicatorClass, classLoader, hints);
        }
    }
    ...
}
```

第三方库若依赖反射，需要自行提供 `RuntimeHintsRegistrar` 或用 `@ImportRuntimeHints` 引入。

### 11.4 追问与坑

1. **「AOT 等于 Native Image 吗？」**
   不是。AOT 是构建期代码生成，可以只在 JVM 上运行；Native Image 是把 AOT 结果进一步编译成本地可执行文件。AOT 是 Native 的前置条件。

2. **「条件装配在 AOT 下怎么处理？」**
   条件在构建期评估并固化。依赖运行期环境（动态 profile、外部配置、机器属性）的条件可能与构建期不一致；需要把这类差异显式建模（例如构建期激活对应 profile、提供运行时 hints），并通过 AOT 模式测试验证。

3. **「为什么 Native Image 启动快？」**
   没有类加载/字节码解释、没有运行期反射扫描和代理生成，Bean 定义是编译好的代码，堆初始占用更小。代价是构建慢、可执行文件大、动态能力受限。

4. **「动态代理和 CGLIB 怎么办？」**
   AOT 阶段会为需要的代理生成类或注册代理 hints；`@Configuration(proxyBeanMethods=false)`（自动配置已强制）能显著减少 CGLIB 需求。

5. **「如何验证 AOT 正确性？」**
   在 JVM 上以 `-Dspring.aot.enabled=true` 运行 AOT 模式测试，再跑 Native 集成测试；重点覆盖反射、序列化、资源加载和条件分支。

---

<a id="part2"></a>
## 第二部分：Spring Framework 核心篇

> 源码说明：本工作区只有 Spring Boot 源码，Framework 的核心实现引用 `spring-projects/spring-framework` 的固定快照
> `c4ba29fd168efee91a5640c32604ee53363c071f`（main，7.1.2-SNAPSHOT）。行号与该快照一致，链接均为 GitHub `blob#L`。
> 面试口径按 Spring Framework 6.x/7.x；5.x 的差异会在「版本提示」中标注。

<a id="q12"></a>
## Q12. IoC 容器启动与 Bean 生命周期

**面试官问法**：
> 说说 Spring 的 `refresh()` 流程。一个单例 Bean 从实例化到销毁经历了哪些步骤？`BeanFactoryPostProcessor` 和 `BeanPostProcessor` 有什么区别？

**面试官在考什么**：是否真正理解「容器启动」和「Bean 创建」是两条不同的生命周期，以及扩展点插入的位置。

### 12.1 30 秒版回答

`AbstractApplicationContext.refresh()` 是容器启动的模板方法：准备上下文 → 获取 BeanFactory → 准备 BeanFactory → 执行 `BeanFactoryPostProcessor`（解析 `@Configuration`、修改 BeanDefinition）→ 注册 `BeanPostProcessor` → 初始化消息源和事件广播器 → `onRefresh()`（Boot 在这里创建 WebServer）→ 注册监听器 → `finishBeanFactoryInitialization()` 实例化所有非懒加载单例 → `finishRefresh()` 启停生命周期并发布 `ContextRefreshedEvent`。单个 Bean 的创建由 `AbstractAutowireCapableBeanFactory.doCreateBean` 完成：实例化 → 提前暴露引用 → 属性填充（`@Autowired` 注入）→ 初始化（Aware、BeanPostProcessor、`afterPropertiesSet`、init-method）→ 注册销毁回调。

### 12.2 两条生命周期

```mermaid
flowchart TD
    A["refresh()"] --> B["prepareRefresh / obtainFreshBeanFactory"]
    B --> C["invokeBeanFactoryPostProcessors<br/>ConfigurationClassPostProcessor 解析配置类"]
    C --> D["registerBeanPostProcessors"]
    D --> E["initMessageSource / initApplicationEventMulticaster"]
    E --> F["onRefresh<br/>Boot: 创建内嵌 WebServer"]
    F --> G["finishBeanFactoryInitialization<br/>preInstantiateSingletons"]
    G --> H["createBean → doCreateBean"]
    H --> I["createBeanInstance 实例化"]
    I --> J["提前暴露 ObjectFactory（循环依赖）"]
    J --> K["populateBean 属性填充 / @Autowired"]
    K --> L["initializeBean：Aware → BPP before → init-method → BPP after（AOP）"]
    L --> M["finishRefresh：生命周期启动 / ContextRefreshedEvent"]
```

### 12.3 源码剖析

**(1) `refresh()` 的 12 个步骤。**

```java
// AbstractApplicationContext.refresh()（Framework main@c4ba29f，L571 起，节选）
prepareRefresh();
ConfigurableListableBeanFactory beanFactory = obtainFreshBeanFactory();
prepareBeanFactory(beanFactory);
try {
    postProcessBeanFactory(beanFactory);
    invokeBeanFactoryPostProcessors(beanFactory);      // @Configuration 解析、BeanDefinition 修改
    registerBeanPostProcessors(beanFactory);           // @Autowired、@PostConstruct、AOP 等后处理器
    initMessageSource();
    initApplicationEventMulticaster();
    onRefresh();                                       // Boot：ServletWebServerApplicationContext 创建 WebServer
    registerListeners();
    finishBeanFactoryInitialization(beanFactory);      // 实例化所有非懒加载单例
    finishRefresh();                                   // SmartLifecycle 启动、ContextRefreshedEvent
}
```

对应源码：[AbstractApplicationContext.java:571](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-context/src/main/java/org/springframework/context/support/AbstractApplicationContext.java#L571)、
[finishBeanFactoryInitialization:932](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-context/src/main/java/org/springframework/context/support/AbstractApplicationContext.java#L932)、
[invokeBeanFactoryPostProcessors:784](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-context/src/main/java/org/springframework/context/support/AbstractApplicationContext.java#L784)。

Boot 侧的衔接点：`SpringApplication.refreshContext()` 只是调用 `context.refresh()`；`onRefresh` / `finishRefresh` 正好对应 [Q6](#q6) 的 WebServer 创建与端口绑定。

**(2) 单例 Bean 的创建主流程。**

```java
// AbstractAutowireCapableBeanFactory.doCreateBean（L543 起，节选）
BeanWrapper instanceWrapper = createBeanInstance(beanName, mbd, args);
Object bean = instanceWrapper.getWrappedInstance();
...
boolean earlySingletonExposure = (mbd.isSingleton() && this.allowCircularReferences &&
        isSingletonCurrentlyInCreation(beanName));
if (earlySingletonExposure) {
    addSingletonFactory(beanName, () -> getEarlyBeanReference(beanName, mbd, bean));
}
Object exposedObject = bean;
try {
    populateBean(beanName, mbd, instanceWrapper);
    exposedObject = initializeBean(beanName, exposedObject, mbd);
}
...
```

链接：[doCreateBean:543](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L543)、
[createBeanInstance:1162](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L1162)、
[populateBean:1377](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L1377)。

**(3) 初始化阶段：扩展点顺序。**

```java
// AbstractAutowireCapableBeanFactory.initializeBean（L1799 起，节选）
invokeAwareMethods(beanName, bean);                     // BeanNameAware / BeanClassLoaderAware / BeanFactoryAware
wrappedBean = applyBeanPostProcessorsBeforeInitialization(wrappedBean, beanName);
invokeInitMethods(beanName, wrappedBean, mbd);          // InitializingBean.afterPropertiesSet + init-method
wrappedBean = applyBeanPostProcessorsAfterInitialization(wrappedBean, beanName); // AOP 代理在这里发生
```

链接：[initializeBean:1799](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L1799)、
[invokeInitMethods:1856](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L1856)。

注意：`@PostConstruct` 不是独立阶段，它由 `CommonAnnotationBeanPostProcessor.postProcessBeforeInitialization` 调用；`@Autowired` 由 `AutowiredAnnotationBeanPostProcessor.postProcessProperties` 在属性填充阶段完成。两者都是 BeanPostProcessor，具体先后受 BPP 排序影响。

### 12.4 追问与坑

1. **「BeanFactoryPostProcessor 和 BeanPostProcessor 的区别？」**
   前者处理 **BeanDefinition**（在单例实例化之前），典型是 `ConfigurationClassPostProcessor` 解析 `@Configuration`、`@ComponentScan`、`@Import`；后者处理 **Bean 实例**，典型是 `AutowiredAnnotationBeanPostProcessor`、`CommonAnnotationBeanPostProcessor`、`AbstractAutoProxyCreator`。前者只有一个阶段，后者分为 before/after 初始化，并有 instantiation/properties 等子接口。

2. **「为什么 BeanPostProcessor 不能依赖普通业务 Bean？」**
   BPP 必须在普通单例之前创建，此时业务 Bean 尚未实例化；如果 BPP 通过构造器/字段依赖业务 Bean，会触发提前创建，甚至导致「Bean 提前初始化后无法被后处理器处理」的警告。BPP 应只依赖基础设施 Bean，或用 `ObjectProvider` 延迟获取。

3. **「单例 Bean 是线程安全的吗？」**
   不是。Spring 只保证「单例只创建一次」，不保证 Bean 内部状态线程安全。无状态 Service 天然安全；有可变成员变量时需要同步或改为无状态/ThreadLocal/原型。

4. **「prototype Bean 的销毁谁负责？」**
   Spring 不管理 prototype 的销毁回调，调用方负责。单例才会注册 `DisposableBeanAdapter` 并在容器关闭时执行 `@PreDestroy` / `destroy-method`。

5. **「`@Lazy` 能解决什么？」**
   延迟初始化 Bean，或在注入点生成代理，让循环依赖/重 Bean 延迟到首次使用。它不是「重新设计依赖」的替代品。

---

<a id="q13"></a>
## Q13. 循环依赖：三级缓存为什么能解决，哪些场景解决不了

**面试官问法**：
> Spring 如何解决循环依赖？为什么需要三级缓存，两级不够吗？构造器注入的循环依赖为什么解决不了？Spring Boot 2.6 之后为什么默认禁止循环依赖？

**面试官在考什么**：这是区分「背过八股」和「真的理解 Bean 创建顺序」的题。重点是三级缓存的**时机**和**边界**。

### 13.1 30 秒版回答

Spring 只对 **单例 + setter/字段注入** 的循环依赖做「提前暴露」：Bean 实例化后、属性填充前，把「生成早期引用的 ObjectFactory」放进三级缓存；当另一个 Bean 注入它时，通过 `getSingleton(beanName, true)` 触发工厂，拿到早期引用（必要时是 AOP 代理），升级到二级缓存，从而打破环。一级缓存放完整 Bean，二级放提前暴露的 Bean，三级放 ObjectFactory，核心目的是**延迟决定是否需要提前创建代理**，并保证循环中注入的是最终代理而不是原始对象。构造器注入在实例化阶段就要求依赖，此时对象还不存在；prototype 作用域没有单例缓存，所以这两类循环解决不了。

### 13.2 三级缓存协作时序

```mermaid
sequenceDiagram
    autonumber
    participant F as BeanFactory
    participant A as Bean A
    participant B as Bean B
    F->>A: createBeanInstance(A)
    F->>F: addSingletonFactory(A, () -> getEarlyBeanReference(A))
    Note right of F: 此时 A 尚未 populate，只暴露 ObjectFactory
    F->>A: populateBean(A)，发现依赖 B
    F->>B: getBean(B)
    F->>B: createBeanInstance(B)
    F->>F: addSingletonFactory(B, ...)
    F->>B: populateBean(B)，发现依赖 A
    F->>F: getSingleton(A, allowEarlyReference=true)
    F->>F: 三级缓存取 ObjectFactory 并调用
    Note right of F: A 若需要 AOP，这里返回早期代理；否则返回原始对象；结果放入二级缓存
    F-->>B: 注入 A 的早期引用
    B-->>F: B 初始化完成，进入一级缓存
    F-->>A: 注入 B
    A-->>F: A 初始化完成
    Note over F: A 的 postProcessAfterInitialization 发现早期引用已存在，避免重复代理
```

### 13.3 源码剖析

**(1) 三级缓存的定义。**

```java
// DefaultSingletonBeanRegistry（L75-L84，节选）
/** Cache of singleton objects: bean name to bean instance. */
private final Map<String, Object> singletonObjects = new ConcurrentHashMap<>(256);          // 一级：完整单例

/** Creation-time registry of singleton factories: bean name to ObjectFactory. */
private final Map<String, ObjectFactory<?>> singletonFactories = new ConcurrentHashMap<>(16); // 三级：ObjectFactory

/** Cache of early singleton objects: bean name to bean instance. */
private final Map<String, Object> earlySingletonObjects = new ConcurrentHashMap<>(16);      // 二级：早期引用
```

链接：[DefaultSingletonBeanRegistry.java:75](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L75)。

**(2) 获取早期引用的关键逻辑。**

```java
// DefaultSingletonBeanRegistry.getSingleton(String, boolean)（L197 起，节选，省略锁分支）
Object singletonObject = this.singletonObjects.get(beanName);
if (singletonObject == null && isSingletonCurrentlyInCreation(beanName)) {
    singletonObject = this.earlySingletonObjects.get(beanName);
    if (singletonObject == null && allowEarlyReference) {
        ObjectFactory<?> singletonFactory = this.singletonFactories.get(beanName);
        if (singletonFactory != null) {
            singletonObject = singletonFactory.getObject();       // 触发 getEarlyBeanReference
            this.earlySingletonObjects.put(beanName, singletonObject); // 升级到二级
            this.singletonFactories.remove(beanName);                  // 移除三级
        }
    }
}
return singletonObject;
```

链接：[getSingleton:197](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L197)、
[addSingletonFactory:172](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L172)。

**(3) 什么时候放入三级缓存。**

```java
// AbstractAutowireCapableBeanFactory.doCreateBean（L576-L600，节选）
boolean earlySingletonExposure = (mbd.isSingleton() && this.allowCircularReferences &&
        isSingletonCurrentlyInCreation(beanName));
if (earlySingletonExposure) {
    addSingletonFactory(beanName, () -> getEarlyBeanReference(beanName, mbd, bean));
}
...
populateBean(beanName, mbd, instanceWrapper);
exposedObject = initializeBean(beanName, exposedObject, mbd);
...
if (earlySingletonExposure) {
    Object earlySingletonReference = getSingleton(beanName, false);
    if (earlySingletonReference != null) {
        if (exposedObject == bean) {
            exposedObject = earlySingletonReference;
        }
        ...
    }
}
```

链接：[doCreateBean:576](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L576)。
顺序很关键：**实例化之后、属性填充之前**。构造器注入发生在这个点之前，所以无法提前暴露。

**(4) AOP 与早期引用。**

```java
// AbstractAutoProxyCreator（L226-L234, L274-L282，节选）
public Object getEarlyBeanReference(Object bean, String beanName) {
    Object cacheKey = getCacheKey(bean.getClass(), beanName);
    this.earlyBeanReferences.put(cacheKey, bean);
    return wrapIfNecessary(bean, beanName, cacheKey);   // 需要时提前创建代理
}

public Object postProcessAfterInitialization(Object bean, String beanName) {
    if (bean != null) {
        Object cacheKey = getCacheKey(bean.getClass(), beanName);
        if (this.earlyBeanReferences.remove(cacheKey) != bean) {
            return wrapIfNecessary(bean, beanName, cacheKey);
        }
    }
    return bean;
}
```

链接：[getEarlyBeanReference:226](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/autoproxy/AbstractAutoProxyCreator.java#L226)、
[postProcessAfterInitialization:274](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/autoproxy/AbstractAutoProxyCreator.java#L274)。

如果早期阶段已经为 A 创建了代理，初始化完成后不会再代理一次；否则会出现「B 注入的是 A 的原始对象，而容器最终暴露的是代理」的不一致。doCreateBean 在发现「已注入原始版本、最终却被包装」时会抛 `BeanCurrentlyInCreationException`（提示 raw version vs wrapped），这也是 `allowRawInjectionDespiteWrapping` 存在的原因。

### 13.4 为什么必须三级，两级不够吗

| 方案 | 问题 |
| --- | --- |
| 只有一级（完整单例） | 循环依赖时对方还没初始化完，拿不到引用，直接失败 |
| 一级 + 二级（提前暴露原始对象） | 所有 Bean 一创建就暴露原始对象；如果该 Bean 最终要被 AOP 代理，循环中注入的是原始对象，与最终 Bean 不一致；若提前创建代理，又会让不需要循环的 Bean 也被迫提前代理 |
| 一级 + 二级 + 三级（ObjectFactory） | 把「是否创建早期代理」延迟到**真正有人请求早期引用**时；普通 Bean 直接返回原始对象，AOP Bean 通过 `getEarlyBeanReference` 返回代理，兼顾正确性与性能 |

因此三级缓存的核心不是「多存一层」，而是**延迟决策 + 保证代理一致性**。

### 13.5 解决不了的场景

| 场景 | 原因 |
| --- | --- |
| 构造器注入循环 | `createBeanInstance` 阶段就需要依赖实例，尚未执行 `addSingletonFactory`，只能报 `BeanCurrentlyInCreationException` |
| prototype 循环 | 没有单例缓存与提前暴露机制；每次 `getBean` 都是新实例，Spring 直接检测并报错 |
| `@Async` 等后处理器造成的代理不一致 | 早期引用与最终代理可能不是同一对象；需要重构依赖或用 `@Lazy` 注入代理 |
| 父容器/子容器互相依赖 | 单例缓存不跨容器共享；需要调整层次或通过 `ObjectProvider` 延迟查找 |

### 13.6 Spring Boot 的默认值与诊断

- `spring.main.allow-circular-references` 默认 **false**（[ApplicationProperties.java:38](../core/spring-boot/src/main/java/org/springframework/boot/ApplicationProperties.java#L38)），Boot 在 [SpringApplication.java:373-378](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L373-L378) 把它设置到 `AbstractAutowireCapableBeanFactory`。Spring Boot 2.6 起默认禁止循环依赖，目的是推动更清晰的设计、兼容构造器注入和 AOT。
- 失败时 `BeanCurrentlyInCreationFailureAnalyzer` 会打印依赖环和建议（[BeanCurrentlyInCreationFailureAnalyzer.java:53-62](../core/spring-boot/src/main/java/org/springframework/boot/diagnostics/analyzer/BeanCurrentlyInCreationFailureAnalyzer.java#L53-L62)）。
- 临时开关：`spring.main.allow-circular-references=true`；但更推荐 `@Lazy`、`ObjectProvider`、事件解耦或提取第三方的协调 Bean（与源码 Javadoc 的建议一致）。

### 13.7 追问与坑

1. **「二级缓存能不能去掉三级？」**
   能跑通普通循环，但会丢失「延迟创建早期代理」的能力；AOP 场景要么注入原始对象，要么被迫提前代理所有 Bean，所以 Spring 选择三级。

2. **「为什么构造器注入循环无法通过三级缓存解决？」**
   因为三级缓存的内容要在实例化之后才放进去；构造器注入在实例化时就需要依赖，形成「先有鸡还是先有蛋」。推荐改用 setter/字段注入、`@Lazy` 或重构。

3. **「`@Lazy` 为什么能解决？」**
   注入点生成一个延迟代理，真正调用方法时才去容器取目标 Bean，打破了启动期的强依赖环。注意它不是「解决循环依赖」，而是「延迟解析」。

4. **「Spring Boot 为什么默认禁止？」**
   循环依赖往往意味着职责边界不清；禁止后可以在启动期暴露问题，而不是在运行期出现「注入的是半成品」的隐蔽 bug。同时构造器注入、AOT 生成的代码也更可控。

---

<a id="q13-plus"></a>
## Q13+ 循环依赖追问链：AOP 早期代理、@Async、并发与重构

> 面试官视角：Q13 是标准答案；这一节是连续追问。按「机制 → 边界 → 代理/生命周期 → 工程落地」四层递进。
> 能答清 1–6 是及格，答清 10–14 说明真的读过源码，答清 15–16 说明有生产治理经验。

### 第一层：机制确认

**追问 1｜三级缓存到底是哪三级？为什么获取顺序是一级 → 二级 → 三级？**

一级 `singletonObjects` 存完整单例；二级 `earlySingletonObjects` 存提前暴露的引用；三级 `singletonFactories` 存生成早期引用的 `ObjectFactory`。获取时先查一级（最快、最完整），未命中且该 Bean 正在创建时查二级，仍没有再触发三级工厂生成早期引用（[DefaultSingletonBeanRegistry.java:75](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L75)、[getSingleton:197](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L197)）。所以「三级」不是重要性分级，而是**暴露程度从完整对象到生成工厂的递进**。

**追问 2｜为什么必须在「实例化之后、属性填充之前」暴露？早一点或晚一点行不行？**

- 早一点：对象还没有实例，没有东西可暴露；构造器注入就发生在这个阶段，所以构造器循环解决不了。
- 晚一点：属性填充阶段（`populateBean`）正是解析 `@Autowired`、向其他 Bean 要依赖的时候；如果这时才暴露，循环中的对方已经无法拿到引用。

源码顺序就是答案：`createBeanInstance` → `addSingletonFactory` → `populateBean`（[doCreateBean:543](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L543)、[L576-L583](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L576)）。

**追问 3｜二级缓存什么时候写？为什么写入后要删掉三级工厂？**

`getSingleton(beanName, true)` 命中三级工厂后执行 `factory.getObject()`，把结果放进二级缓存，并移除三级工厂（[DefaultSingletonBeanRegistry.java:197](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L197)）。这样：

- 后续再有人要早期引用，直接命中二级缓存；
- 不会重复执行 `ObjectFactory`，避免重复创建早期代理或产生不同引用；
- 二级缓存是「同一个早期引用」的唯一权威。

**追问 4｜一级缓存什么时候写？为什么写完要清空二、三级？**

完整单例在创建成功后由 `addSingleton` 写入一级缓存，同时移除三级工厂和二级早期引用（[DefaultSingletonBeanRegistry.java:148](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L148)）。如果不清空，会留下「半成品」的强引用，既可能被误用，也可能造成内存泄漏。清理后，所有后续获取都走完整单例。

### 第二层：边界与异常

**追问 5｜构造器循环为什么不行？`@Lazy` 为什么行？**

构造器参数在 `createBeanInstance` 时就要解析，此时 Bean 还没实例化，三级缓存里没有它的工厂，只能递归创建 → `BeanCurrentlyInCreationException`。`@Lazy` 在注入点放的是一个延迟解析的代理，构造时不需要真实实例，首次调用方法时才去容器取，因此打破了「实例化期」的强依赖环。

**追问 6｜prototype 循环为什么不行？`@Lazy` / `ObjectProvider` 能解决吗？**

prototype 没有单例缓存，也没有提前暴露机制；每轮 `getBean` 都会新建实例，Spring 只能检测到「当前原型正在创建」并报错。`@Lazy` 或 `ObjectProvider<T>` 都能把「取实例」延迟到调用时，从而绕过启动期环；但每次调用 `ObjectProvider.getObject()` 得到的可能是新 prototype，要确认业务语义。

**追问 7｜Bean 自己注入自己（self-reference）会发生什么？**

单例 + 字段/setter 自引用通常能通过早期引用完成；但如果该 Bean 会被代理：

- AOP（`AbstractAutoProxyCreator`）会在 `getEarlyBeanReference` 阶段创建早期代理，自引用拿到代理；
- `@Async` 等只实现 `postProcessAfterInitialization` 的后处理器，早期引用仍是原始对象，最终却变成代理，可能触发「raw version injected」异常（见追问 11）。

因此自引用「能跑」不等于「安全」，优先用 `@Lazy` 或重构。

**追问 8｜并发创建同一个 Bean，或者两个线程分别创建 A、B 会怎样？**

同一个 Bean 的创建由 `singletonLock` 和 `singletonsCurrentlyInCreation` 共同保护：`beforeSingletonCreation` 用集合去重，重复创建会抛 `BeanCurrentlyInCreationException`（[DefaultSingletonBeanRegistry.java:72](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L72)、[beforeSingletonCreation:528](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L528)）。Spring 6.2 对 bootstrap 线程引入了 lenient creation 分支，降低了单例锁死锁风险，但**循环依赖 + 跨线程并发创建仍然不是受支持的编程模型**，不要把它当成可依赖的并发方案。

**追问 9｜`@DependsOn` 能解决循环依赖吗？**

不能。`@DependsOn` 声明的是「创建顺序」上的硬依赖，不是注入关系；它会让 A 必须先于 B 创建，反而可能把环暴露得更早。解决循环依赖靠的是提前暴露/延迟解析/重构，而不是加 `@DependsOn`。

### 第三层：代理与生命周期

**追问 10｜AOP 场景下，B 注入的是原始 A 还是代理 A？**

取决于 B 何时要 A。若 B 在 A 初始化完成前注入 A，会走早期引用：`getEarlyBeanReference` 会依次调用 `SmartInstantiationAwareBeanPostProcessor.getEarlyBeanReference`（[AbstractAutowireCapableBeanFactory.java:953](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L953)）。`AbstractAutoProxyCreator` 覆写了它，会提前创建代理并记录在 `earlyBeanReferences`；A 初始化完成后，`postProcessAfterInitialization` 发现早期引用已存在，就不会重复代理（[AbstractAutoProxyCreator.java:226](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/autoproxy/AbstractAutoProxyCreator.java#L226)、[L274](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/autoproxy/AbstractAutoProxyCreator.java#L274)）。所以 AOP 场景下，早期引用通常就是代理，最终引用也是同一个代理。

**追问 11｜为什么 `@Async` 和普通 AOP 不一样？会报什么错？**

`AsyncAnnotationBeanPostProcessor` 的父类 `AbstractAdvisingBeanPostProcessor` 实现了 `SmartInstantiationAwareBeanPostProcessor`，但**没有覆写** `getEarlyBeanReference`（[AbstractAdvisingBeanPostProcessor.java:27](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/AbstractAdvisingBeanPostProcessor.java#L27)、[AsyncAnnotationBeanPostProcessor.java:54](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-context/src/main/java/org/springframework/scheduling/annotation/AsyncAnnotationBeanPostProcessor.java#L54)），默认实现直接返回原始 Bean（[SmartInstantiationAwareBeanPostProcessor.java:94](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/config/SmartInstantiationAwareBeanPostProcessor.java#L94)）。

```mermaid
sequenceDiagram
    autonumber
    participant F as BeanFactory
    participant A as A（@Async）
    participant B as B
    participant P as AsyncAnnotationBeanPostProcessor
    F->>A: 实例化并暴露 ObjectFactory
    B->>F: populate 需要 A
    F-->>B: getEarlyBeanReference → 原始 A（@Async 未覆写）
    Note right of B: B 拿到的是原始 A，不是异步代理
    F->>A: 初始化完成后
    P-->>F: postProcessAfterInitialization 返回异步代理
    Note over F: exposedObject(代理) != earlyReference(原始 A)；且 B 依赖 A → raw version 异常
```

这种情况即使 `allow-circular-references=true` 也可能失败：`doCreateBean` 在初始化完成后会检查早期引用，如果发现「B 注入的是原始 A，最终 A 却被包装」，且存在依赖 A 的 Bean，就抛出 `BeanCurrentlyInCreationException`，提示 `has been injected into other beans in its raw version ... but has eventually been wrapped`（[doCreateBean:599-620](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L599)）。把 `allowRawInjectionDespiteWrapping` 打开只是「让错误消失」，B 仍然持有原始对象，异步/事务语义可能丢失（[L126](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L126)、[L250](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L250)）。

> 如果同时存在 `@Transactional`（`AbstractAutoProxyCreator` 系）和 `@Async`，事务代理可能先创建早期代理；`AbstractAdvisingBeanPostProcessor` 发现 Bean 已经是 `Advised` 时会把 Async Advisor 加到现有代理上，此时早期/最终引用可能一致。结论：**能不能解析，取决于哪个后处理器先创建了早期代理**，不要依赖这种偶然性。

**追问 12｜循环依赖中，B 看到的 A 完成 `@PostConstruct` 了吗？**

没有。以 A ↔ B 为例：A 实例化并提前暴露 → B 创建并**完整初始化** → A 才执行 `populateBean` 注入 B → A 执行初始化。B 在初始化阶段拿到的 A 是早期引用，此时 A 的属性尚未填充、`@PostConstruct`/`afterPropertiesSet` 尚未执行。如果 B 在构造器或 `@PostConstruct` 中调用 A 的业务方法，可能读到半初始化状态（NPE、空配置、代理未就绪）。因此：

- 不要在构造器/`@PostConstruct` 中做跨 Bean 的业务调用；
- 需要「全部就绪后」执行，用 `ApplicationRunner`、`ApplicationReadyEvent` 或 `SmartInitializingSingleton`；
- 更根本的方案是消除循环依赖。

**追问 13｜如果 A 用的是 JDK 代理，B 注入具体类会怎样？**

A 实现接口、`spring.aop.proxy-target-class=false` 时，早期引用是 JDK 动态代理，它是接口的实现，不是 A 的子类。B 若声明注入 `A` 具体类，会出现类型不匹配（注入失败）；B 应注入接口。Boot 默认 `proxy-target-class=true`（CGLIB），所以普通业务代码较少踩到；一旦切到 JDK 代理，循环依赖中的代理类型问题会被放大。

**追问 14｜初始化完成后那个 `getSingleton(beanName, false)` 在检查什么？**

它在检查「是否有人拿过我的早期引用」。`doCreateBean` 在初始化后调用 `getSingleton(beanName, false)`：只查一级/二级缓存，不触发三级工厂（`allowEarlyReference=false`）。如果发现早期引用存在，且最终对象与当前对象不一致（比如原始对象被包装成代理），同时又有依赖 Bean 已经注入了旧引用，就抛异常，避免系统里同时存在两个语义不同的 A（[doCreateBean:599-620](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L599)）。这就是「raw vs wrapped」检查。

### 第四层：Boot 行为与生产落地

**追问 15｜Spring Framework 默认允许循环依赖，为什么 Spring Boot 默认禁止？**

Framework 的 `AbstractAutowireCapableBeanFactory.allowCircularReferences` 默认是 `true`（[AbstractAutowireCapableBeanFactory.java:120](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L120)），这是历史兼容行为。Spring Boot 2.6 起把 `spring.main.allow-circular-references` 默认设为 `false`（[additional-spring-configuration-metadata.json:552-556](../core/spring-boot/src/main/resources/META-INF/additional-spring-configuration-metadata.json#L552-L556)、[ApplicationProperties.java:38](../core/spring-boot/src/main/java/org/springframework/boot/ApplicationProperties.java#L38)），并在启动时设置到 BeanFactory（[SpringApplication.java:373-378](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L373-L378)）。原因：

- 尽早暴露「半初始化对象」的设计问题；
- 与构造器注入、AOT 生成代码更兼容；
- 避免运行期出现难以复现的代理/状态不一致。

失败时 `BeanCurrentlyInCreationFailureAnalyzer` 会把异常链还原成依赖环并给出建议（[BeanCurrentlyInCreationFailureAnalyzer.java:53-62](../core/spring-boot/src/main/java/org/springframework/boot/diagnostics/analyzer/BeanCurrentlyInCreationFailureAnalyzer.java#L53-L62)）。临时可以 `spring.main.allow-circular-references=true`，但不建议作为长期方案。

**追问 16｜生产环境如何重构？Spring 能彻底「消除」循环依赖吗？**

Spring 只能**解决单例 setter/字段注入的子集**，并提供检测/禁止/报告；它不会自动理解业务语义并重写依赖。生产重构优先级：

1. **提取第三 Bean**：把 A、B 的共同逻辑抽到 C，A、B 都依赖 C；
2. **事件解耦**：A 发布领域事件，B 监听（`ApplicationEventPublisher` / `@TransactionalEventListener`）；
3. **接口与依赖倒置**：把「回调」抽成接口，由容器注入实现，打破具体类互指；
4. **延迟解析**：`@Lazy` / `ObjectProvider` 作为过渡手段，明确标注技术债；
5. **模块边界**：循环依赖往往是模块划分错误的信号，按领域重新分层。

与 AOT/Native 的关系：Boot 默认禁止循环依赖，AOT 在构建期固化 BeanDefinition 与代理；依赖「运行期动态破解循环」的代码在 AOT 下更难保证，优先按上面的方式重构。最后，如果面试官问「Spring 能不能彻底消除循环依赖」——不能，框架能做的是**解析一个受控子集、拒绝其余情况并给出诊断**，真正的消除靠设计。

### 13+ 小结：面试官评分点

| 层级 | 你能答出什么 | 信号 |
| --- | --- | --- |
| L1 机制 | 三级缓存、提前暴露时机、二级/三级流转 | 读过源码 |
| L2 边界 | 构造器/prototype、自引用、并发、`@DependsOn` | 知道能力边界 |
| L3 代理 | AOP 早期代理、`@Async` raw/wrapped、初始化顺序 | 有复杂场景经验 |
| L4 落地 | Boot 默认值、诊断报告、重构方案、AOT | 能治理生产代码 |

---

<a id="q14"></a>
## Q14. AOP：代理创建、JDK vs CGLIB、失效场景

**面试官问法**：
> Spring AOP 的底层原理是什么？JDK 动态代理和 CGLIB 怎么选？为什么同类方法自调用时事务/异步会失效？

**面试官在考什么**：代理对象何时创建、谁创建、拦截链如何工作，以及「代理只能拦截外部调用」这个本质。

### 14.1 30 秒版回答

Spring AOP 是**运行期代理**：`@EnableAspectJAutoProxy`（Boot 的 `AopAutoConfiguration` 默认 `proxyTargetClass=true`）注册 `AnnotationAwareAspectJAutoProxyCreator`。它作为 `SmartInstantiationAwareBeanPostProcessor`，在 Bean 初始化后调用 `postProcessAfterInitialization` → `wrapIfNecessary`，找到匹配的 Advisor 后用 `ProxyFactory` 创建代理。`DefaultAopProxyFactory` 决定：有用户接口且 `proxyTargetClass=false` 用 JDK 动态代理，否则用 CGLIB 子类代理。调用代理方法时会走拦截器链（`ReflectiveMethodInvocation.proceed`），最终反射调用目标方法。自调用 `this.method()` 不经过代理，所以事务、`@Async`、自定义切面都会失效。

### 14.2 代理创建链路

```mermaid
flowchart TD
    A["@EnableAspectJAutoProxy<br/>或 Boot AopAutoConfiguration"] --> B["AspectJAutoProxyRegistrar"]
    B --> C["AnnotationAwareAspectJAutoProxyCreator<br/>SmartInstantiationAwareBeanPostProcessor"]
    C --> D["postProcessAfterInitialization"]
    D --> E["wrapIfNecessary"]
    E --> F{"有匹配的 Advisor?"}
    F -- 否 --> G["返回原始 Bean"]
    F -- 是 --> H["createProxy → ProxyFactory"]
    H --> I{"proxyTargetClass<br/>或有接口?"}
    I -- "有接口且 false" --> J["JdkDynamicAopProxy"]
    I -- "true 或无接口" --> K["ObjenesisCglibAopProxy"]
    J --> L["拦截器链 ReflectiveMethodInvocation.proceed"]
    K --> L
    L --> M["目标方法"]
```

### 14.3 源码剖析

**(1) 注册代理创建器。**

`AspectJAutoProxyRegistrar` 在解析 `@EnableAspectJAutoProxy` 时注册自动代理创建器：

```java
// AspectJAutoProxyRegistrar.registerBeanDefinitions（L31-L41，节选）
AopConfigUtils.registerAspectJAnnotationAutoProxyCreatorIfNecessary(registry);
AnnotationAttributes enableAspectJAutoProxy =
        AnnotationConfigUtils.attributesFor(importingClassMetadata, EnableAspectJAutoProxy.class);
if (enableAspectJAutoProxy != null) {
    if (enableAspectJAutoProxy.getBoolean("proxyTargetClass")) {
        AopConfigUtils.forceAutoProxyCreatorToUseClassProxying(registry);
    }
    if (enableAspectJAutoProxy.getBoolean("exposeProxy")) {
        AopConfigUtils.forceAutoProxyCreatorToExposeProxy(registry);
    }
}
```

链接：[AspectJAutoProxyRegistrar.java:31](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-context/src/main/java/org/springframework/context/annotation/AspectJAutoProxyRegistrar.java#L31)。

Boot 的自动配置等价于 `@EnableAspectJAutoProxy`，并且**默认 CGLIB**：

```java
// core/spring-boot-autoconfigure/.../AopAutoConfiguration.java#L43-L55
@Configuration(proxyBeanMethods = false)
@EnableAspectJAutoProxy(proxyTargetClass = false)
@ConditionalOnBooleanProperty(name = "spring.aop.proxy-target-class", havingValue = false)
static class JdkDynamicAutoProxyConfiguration { }

@Configuration(proxyBeanMethods = false)
@EnableAspectJAutoProxy(proxyTargetClass = true)
@ConditionalOnBooleanProperty(name = "spring.aop.proxy-target-class", matchIfMissing = true)
static class CglibAutoProxyConfiguration { }
```

也就是说，Spring Boot 默认 `spring.aop.proxy-target-class=true`；设成 `false` 且 Bean 有接口时才用 JDK 代理。

**(2) 初始化后织入代理。**

```java
// AbstractAutoProxyCreator（L274-L282, L310-L336，节选）
public Object postProcessAfterInitialization(Object bean, String beanName) {
    if (bean != null) {
        Object cacheKey = getCacheKey(bean.getClass(), beanName);
        if (this.earlyBeanReferences.remove(cacheKey) != bean) {
            return wrapIfNecessary(bean, beanName, cacheKey);
        }
    }
    return bean;
}

protected Object wrapIfNecessary(Object bean, String beanName, Object cacheKey) {
    ...
    Object[] specificInterceptors = getAdvicesAndAdvisorsForBean(bean.getClass(), beanName, null);
    if (specificInterceptors != DO_NOT_PROXY) {
        this.advisedBeans.put(cacheKey, Boolean.TRUE);
        Object proxy = createProxy(bean.getClass(), beanName, specificInterceptors, new SingletonTargetSource(bean));
        this.proxyTypes.put(cacheKey, proxy.getClass());
        return proxy;
    }
    return bean;
}
```

链接：[AbstractAutoProxyCreator.java:274](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/autoproxy/AbstractAutoProxyCreator.java#L274)、
[wrapIfNecessary:310](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/autoproxy/AbstractAutoProxyCreator.java#L310)。

**(3) JDK 与 CGLIB 的选择。**

```java
// DefaultAopProxyFactory.createAopProxy（L49 起，节选）
if (config.isOptimize() || config.isProxyTargetClass() || !config.hasUserSuppliedInterfaces()) {
    Class<?> targetClass = config.getTargetClass();
    ...
    if (targetClass == null || targetClass.isInterface() ||
            Proxy.isProxyClass(targetClass) || ClassUtils.isLambdaClass(targetClass)) {
        return new JdkDynamicAopProxy(config);
    }
    return new ObjenesisCglibAopProxy(config);
}
return new JdkDynamicAopProxy(config);
```

链接：[DefaultAopProxyFactory.java:49](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/DefaultAopProxyFactory.java#L49)。

| 对比项 | JDK 动态代理 | CGLIB |
| --- | --- | --- |
| 触发条件 | Bean 有用户接口且 `proxyTargetClass=false` | `proxyTargetClass=true`、无接口、`optimize=true`（目标类型本身是接口 / 代理类 / lambda 时仍走 JDK） |
| 实现方式 | `Proxy.newProxyInstance` 实现接口 | 生成目标类的子类（Objenesis 绕过构造器） |
| 方法限制 | 只能代理接口中声明的方法 | 不能代理 `final` 类 / `final`、`private`、`static` 方法 |
| 依赖 | JDK 自带 | Spring 内嵌 CGLIB |
| Boot 默认 | 否 | 是（`spring.aop.proxy-target-class=true`） |

### 14.4 自调用失效的本质

```java
@Service
public class OrderService {
    public void create() {
        this.send();          // 不经过代理，切面/事务/@Async 都不会生效
    }
    @Transactional
    public void send() { ... }
}
```

外部调用 `orderService.create()` 进入的是代理对象，代理拦截 `create()`；但 `this.send()` 是目标对象内部调用，不经过代理，拦截器链根本不会执行。事务、`@Async`、自定义 `@Around` 都是同一原因。

常见解法：
1. **拆 Bean**：把 `send()` 放到另一个 Service，由代理注入后调用；
2. **自注入**：`@Autowired private OrderService self;` 然后 `self.send()`（注意循环依赖与代理类型）；
3. **`AopContext.currentProxy()`**：需要 `@EnableAspectJAutoProxy(exposeProxy = true)`；
4. **编程式事务 / `TransactionTemplate`**：不依赖代理；
5. **AspectJ 编译期/加载期织入**：不是代理模式，能拦截自调用，但接入成本高。

### 14.5 追问与坑

1. **「Spring AOP 和 AspectJ 的区别？」**
   Spring AOP 是运行期代理，只支持方法级拦截，只能拦截容器管理的 Bean 的外部调用；AspectJ 是字节码织入，支持字段、构造器、静态方法、自调用，切点表达力更强。Spring 的 `@Aspect` 语法只是复用 AspectJ 注解模型。

2. **「final 方法为什么不能被事务/切面增强？」**
   CGLIB 通过子类重写方法，`final`/`private`/`static` 无法重写；JDK 代理只见接口方法。protected 方法在 CGLIB 下可以被重写，所以 Spring 6.0 起 `@Transactional` 允许 protected 方法（见 [Q16](#q16)）。

3. **「AOP 代理和循环依赖怎么配合？」**
   早期引用通过 `getEarlyBeanReference` 创建代理，并缓存在 `earlyBeanReferences`；初始化完成时如果发现已有早期引用，就避免二次代理。否则循环中注入的可能是原始对象，与最终代理不一致。

4. **「`exposeProxy` 有什么代价？」**
   把当前代理暴露到 `AopContext`（ThreadLocal），有额外开销，也可能在异步线程中丢失；能用拆 Bean 解决就不要依赖它。

5. **「多个切面的顺序怎么控制？」**
   实现 `Ordered` 或使用 `@Order`；`Advisor` 的顺序决定拦截器链顺序，事务切面的 order 也会影响与自定义切面的相对位置。

---

<a id="q15"></a>
## Q15. Bean 生命周期扩展点、作用域与线程安全

**面试官问法**：
> Spring 有哪些常见扩展点？执行顺序是什么？单例 Bean 一定线程安全吗？`singleton`、`prototype`、`request` 作用域有什么区别？

**面试官在考什么**：对「生命周期全景」和「作用域边界」的掌握，以及工程上如何避免单例状态污染。

### 15.1 扩展点执行顺序

| 顺序 | 扩展点 | 作用 |
| --- | --- | --- |
| 1 | `BeanDefinitionRegistryPostProcessor` | 注册新的 BeanDefinition（`ConfigurationClassPostProcessor` 属于此类） |
| 2 | `BeanFactoryPostProcessor` | 修改已有 BeanDefinition（占位符替换、属性源等） |
| 3 | `InstantiationAwareBeanPostProcessor.postProcessBeforeInstantiation` | 可以返回代理，直接短路正常创建流程 |
| 4 | 构造器 / 工厂方法 | 创建实例 |
| 5 | `MergedBeanDefinitionPostProcessor` | 合并 BeanDefinition 后处理（`@Autowired` 元数据扫描） |
| 6 | `InstantiationAwareBeanPostProcessor.postProcessProperties` | 属性注入（`@Autowired`、`@Value`） |
| 7 | `BeanPostProcessor.postProcessBeforeInitialization` | `@PostConstruct`（由 `CommonAnnotationBeanPostProcessor` 调用） |
| 8 | `InitializingBean.afterPropertiesSet` | 初始化回调 |
| 9 | `init-method` | 自定义初始化方法 |
| 10 | `BeanPostProcessor.postProcessAfterInitialization` | AOP 代理创建 |
| 11 | `SmartInitializingSingleton.afterSingletonsInstantiated` | 所有单例实例化完成后的回调 |
| 12 | `ApplicationRunner` / `CommandLineRunner` | 容器刷新完成、应用就绪前执行 |

> 说明：`@PostConstruct` 和 `@Autowired` 都发生在 BeanPostProcessor 阶段，具体相对顺序取决于后处理器的 `Ordered`/`PriorityOrdered`；上表是常见顺序。

### 15.2 作用域

| 作用域 | 实例数量 | 销毁管理 | 典型场景 |
| --- | --- | --- | --- |
| singleton | 容器内一个 | 容器负责 | 无状态 Service、配置类 |
| prototype | 每次获取新建 | 调用方负责 | 有状态对象、短生命周期任务 |
| request | 每个 HTTP 请求一个 | 请求结束销毁 | Web 请求上下文 |
| session | 每个会话一个 | 会话失效销毁 | 用户会话数据 |
| application | 每个 ServletContext 一个 | 应用关闭销毁 | 全局 Web 状态 |
| websocket | 每个 WebSocket 会话一个 | 会话结束 | WebSocket 场景 |

### 15.3 单例线程安全

Spring 的单例只保证 **实例唯一**，不保证 **状态安全**。判断标准：

- 无成员变量或成员变量不可变（`final` 且线程安全）→ 安全；
- 有可变成员变量（如 `SimpleDateFormat`、累加计数器）→ 需要同步、改为局部变量、`ThreadLocal` 或原型；
- 依赖的协作对象（如 `HashMap`）本身非线程安全时，单例组合也不安全。

### 15.4 追问与坑

1. **「`BeanFactory` 和 `FactoryBean` 有什么区别？」**
   `BeanFactory` 是 IoC 容器本身，负责 `getBean`；`FactoryBean` 是容器中的一个「工厂 Bean」，`getBean("&name")` 拿工厂本身，`getBean("name")` 拿它生产的对象。MyBatis 的 `MapperFactoryBean`、Spring 的 `ProxyFactoryBean` 都是典型。

2. **「`ApplicationContext` 比 `BeanFactory` 多了什么？」**
   事件发布、国际化、资源加载、环境抽象、自动注册 BeanPostProcessor/BeanFactoryPostProcessor、Web 上下文等企业级能力；`BeanFactory` 是底层容器接口。

3. **「`@Autowired` 和 `@Resource` 的区别？」**
   `@Autowired` 由 `AutowiredAnnotationBeanPostProcessor` 处理，默认按类型，多个候选时配合 `@Qualifier`/`@Primary`；`@Resource` 由 `CommonAnnotationBeanPostProcessor` 处理，默认按名称，找不到再按类型（Jakarta 注解）。

4. **「Bean 的销毁顺序？」**
   默认与依赖关系相反：依赖方先销毁，被依赖方后销毁；`@PreDestroy` 与 `DisposableBean.destroy` 的执行顺序也受 `DisposableBeanAdapter` 管理。

5. **「`@DependsOn` 有什么用？」**
   显式声明初始化/销毁顺序，但不建立注入关系；适合「必须先初始化缓存/注册中心」的场景。

---

<a id="q16"></a>
## Q16. `@Transactional`：AOP 的典型应用与失效场景

**面试官问法**：
> `@Transactional` 的原理是什么？七种传播行为怎么理解？为什么有的异常不回滚？为什么同类调用事务失效？

**面试官在考什么**：事务是「AOP + ThreadLocal + 连接管理」的组合，能否把代理、传播、回滚规则和工程坑串起来。

### 16.1 30 秒版回答

`@Transactional` 的本质是一个 AOP 切面：`@EnableTransactionManagement` 注册 `BeanFactoryTransactionAttributeSourceAdvisor` 和 `TransactionInterceptor`，由自动代理创建器给匹配的 Bean 生成代理。调用事务方法时，`TransactionInterceptor` → `TransactionAspectSupport.invokeWithinTransaction` 先解析事务属性，再让 `PlatformTransactionManager.getTransaction` 按传播行为开启/加入/挂起事务，然后执行业务方法；正常返回提交，抛异常则按 `rollbackOn` 规则回滚。默认只对 `RuntimeException`/`Error` 回滚，受检异常不回滚；`private`、`final`、`static` 方法和自调用无法被代理拦截。

### 16.2 事务拦截时序

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant P as AOP Proxy
    participant TI as TransactionInterceptor
    participant TM as PlatformTransactionManager
    participant T as Target Method
    C->>P: 调用事务方法
    P->>TI: invoke(invocation)
    TI->>TI: TransactionAspectSupport.invokeWithinTransaction
    TI->>TM: getTransaction(propagation)
    alt 无事务 / 新建 REQUIRED
        TM->>TM: 绑定 Connection 到 TransactionSynchronizationManager
    else 已存在事务
        TM->>TM: 按传播行为加入 / 挂起 / 抛异常
    end
    TI->>T: invocation.proceed()
    alt 正常返回
        TI->>TM: commit()
    else 抛出异常
        TI->>TI: rollbackOn(ex)?
        TI->>TM: rollback() 或 commit()
    end
```

### 16.3 源码剖析

**(1) Boot 自动开启事务管理，默认 CGLIB。**

```java
// module/spring-boot-transaction/.../TransactionAutoConfiguration.java#L57-L75（节选）
@Configuration(proxyBeanMethods = false)
@ConditionalOnBean(TransactionManager.class)
@ConditionalOnMissingBean(AbstractTransactionManagementConfiguration.class)
static class EnableTransactionManagementConfiguration {

    @Configuration(proxyBeanMethods = false)
    @EnableTransactionManagement(proxyTargetClass = true)
    @ConditionalOnBooleanProperty(name = "spring.aop.proxy-target-class", matchIfMissing = true)
    static class CglibAutoProxyConfiguration { }
}
```

与 AOP 一致，Boot 默认使用 CGLIB 代理。

**(2) 基础设施：Advisor + Interceptor。**

`ProxyTransactionManagementConfiguration` 注册 `BeanFactoryTransactionAttributeSourceAdvisor` 与 `TransactionInterceptor`（[ProxyTransactionManagementConfiguration.java:35](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/annotation/ProxyTransactionManagementConfiguration.java#L35)、[L49](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/annotation/ProxyTransactionManagementConfiguration.java#L49)）。事务方法被 Advisor 匹配后，代理的拦截器链中会加入 `TransactionInterceptor`。

**(3) 事务执行模板。**

```java
// TransactionAspectSupport.invokeWithinTransaction（L322 起，节选）
TransactionAttribute txAttr = (tas != null ? tas.getTransactionAttribute(method, targetClass) : null);
TransactionManager tm = determineTransactionManager(txAttr, targetClass);
...
TransactionInfo txInfo = createTransactionIfNecessary(ptm, txAttr, joinpointIdentification);
Object retVal;
try {
    retVal = invocation.proceedWithInvocation();
}
catch (Throwable ex) {
    completeTransactionAfterThrowing(txInfo, invocation, ex);
    throw ex;
}
finally {
    cleanupTransactionInfo(txInfo);
}
commitTransactionAfterReturning(txInfo);
```

链接：[invokeWithinTransaction:322](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/interceptor/TransactionAspectSupport.java#L322)、
[completeTransactionAfterThrowing:686](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/interceptor/TransactionAspectSupport.java#L686)、
[commitTransactionAfterReturning:671](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/interceptor/TransactionAspectSupport.java#L671)。

**(4) 传播行为在 `getTransaction` 中分派。**

```java
// AbstractPlatformTransactionManager.getTransaction（L362 起，节选）
Object transaction = doGetTransaction();
if (isExistingTransaction(transaction)) {
    return handleExistingTransaction(def, transaction, debugEnabled);
}
if (def.getPropagationBehavior() == PROPAGATION_MANDATORY) {
    throw new IllegalTransactionStateException("No existing transaction found ...");
}
else if (propagation == REQUIRED || propagation == REQUIRES_NEW || propagation == NESTED) {
    SuspendedResourcesHolder suspendedResources = suspend(null);
    return startTransaction(def, transaction, false, debugEnabled, suspendedResources);
}
else {
    // SUPPORTS / NOT_SUPPORTED / NEVER：空事务或挂起
    ...
}
```

链接：[getTransaction:362](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L362)、
[handleExistingTransaction:415](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L415)。

| 传播行为 | 语义 |
| --- | --- |
| `REQUIRED`（默认） | 有事务就加入，没有就新建 |
| `REQUIRES_NEW` | 挂起当前事务，新开一个独立事务 |
| `NESTED` | 在当前事务内建保存点（savepoint），子事务回滚不影响外层 |
| `SUPPORTS` | 有事务就加入，没有就以非事务方式执行 |
| `NOT_SUPPORTED` | 挂起当前事务，以非事务方式执行 |
| `MANDATORY` | 必须已有事务，否则抛异常 |
| `NEVER` | 必须没有事务，否则抛异常 |

**(5) 回滚规则。**

`completeTransactionAfterThrowing` 调用 `txInfo.transactionAttribute.rollbackOn(ex)`：默认规则是 `RuntimeException` / `Error` 回滚，受检异常不回滚；`rollbackFor` / `noRollbackFor` 可以覆盖。若判断为不回滚，代码会**提交**事务（[TransactionAspectSupport.java:686](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/interceptor/TransactionAspectSupport.java#L686)）。这解释了「抛了 checked exception 但数据仍提交」的常见现象。

### 16.4 失效场景清单

| 场景 | 原因 |
| --- | --- |
| 同类方法自调用 | 不经过代理，拦截器链不执行 |
| `private` / `final` / `static` 方法 | 代理无法重写；JDK 代理只认接口方法 |
| 异常被 `try/catch` 吞掉 | 拦截器看不到异常，正常提交 |
| 抛受检异常且未配置 `rollbackFor` | 默认只回滚运行时异常/Error |
| `@Async` / 新线程中调用 | 事务绑定在 ThreadLocal，新线程没有事务上下文 |
| 多数据源未指定事务管理器 | 默认按类型找一个，可能用错库 |
| 类未被 Spring 管理（`new` 出来的对象） | 没有代理 |
| `readOnly=true` 却执行写操作 | 只是给驱动/ORM 的提示，不一定强制报错 |

**版本提示**：Spring 6.0 起，`AbstractTransactionManagementConfiguration` 使用 `new AnnotationTransactionAttributeSource(false)`，允许 CGLIB 代理下的 **protected / 包可见** 事务方法（[AbstractTransactionManagementConfiguration.java:73-75](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/annotation/AbstractTransactionManagementConfiguration.java#L73-L75)）；`private`/`static`/`final` 仍然不行。5.x 默认只支持 public 方法（[AnnotationTransactionAttributeSource.java:64](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/annotation/AnnotationTransactionAttributeSource.java#L64)）。

### 16.5 `UnexpectedRollbackException` 的经典坑

外层 `REQUIRED` 调用内层 `REQUIRED`，内层抛异常但被外层 `try/catch` 捕获：

- 内层参与的是同一个物理事务；`globalRollbackOnParticipationFailure=true`（默认）会把全局事务标记为 rollback-only；
- 外层捕获异常后正常返回，拦截器尝试 `commit`；
- 提交时发现 rollback-only 标记，抛 `UnexpectedRollbackException`，数据最终回滚。

这不是 bug，而是「内层已经宣判事务死刑，外层不能偷偷提交」的保护。解决方式：内层用 `REQUIRES_NEW`（独立事务），或让异常传播到外层，或显式处理回滚语义。

### 16.6 追问与坑

1. **「`REQUIRES_NEW` 和 `NESTED` 的区别？」**
   `REQUIRES_NEW` 挂起外层、开启独立事务，内层提交/回滚与外层无关；`NESTED` 是同一物理事务内的保存点，外层回滚会连带内层，内层回滚可回到保存点（依赖数据库 savepoint 支持）。

2. **「事务和 AOP 的 order 冲突怎么办？」**
   事务 Advisor 也有 order；自定义切面如果包在事务外层，可能出现「事务已提交但切面异常」或反之。通过 `@Order` / `@EnableTransactionManagement(order=...)` 明确顺序。

3. **「`@Transactional` 加在接口上有效吗？」**
   可以，但推荐加在实现类/方法上；JDK 代理下接口注解可被读取，CGLIB 下更稳妥的是实现类。混用接口与实现类注解时要理解 fallback 顺序。

4. **「事务里发 MQ / 调远程接口为什么危险？」**
   事务未提交时消息已发出，后续回滚会造成不一致；应使用本地消息表、事务消息或 `@TransactionalEventListener(AFTER_COMMIT)`。

---

<a id="q16-plus"></a>
## Q16+ 事务传播场景题：11 个调用链与回滚矩阵

**面试官问法**：
> A 调用 B，B 的传播行为是 `REQUIRES_NEW` / `NESTED` / `NOT_SUPPORTED`……B 抛异常被 A `catch`，最后到底回不回滚？如果 A 之后再抛异常呢？

**面试官在考什么**：传播行为不是孤立语义，最终结果由「外层是否有事务 + 内层传播 + 异常是否经过拦截器 + 回滚规则 + 是否同一资源/线程」共同决定。

> 以下场景默认：调用经过代理、外层与内层使用同一个事务管理器/同一 DataSource、异常在方法返回前抛出。跨线程/跨数据源见场景 10。

### 答题四步法

1. **调用是否经过代理？** 同一个 Bean 的 `this.b()`、`private`/`final`/`static` 方法不经过代理，传播注解直接失效（见 [Q14](#q14)）。
2. **外层当前有没有事务？** 入口方法本身可能没有事务，这会改变 `SUPPORTS`、`MANDATORY`、`NEVER` 的语义。
3. **内层传播决定动作**：加入、挂起后新建、保存点、空事务、直接抛异常。
4. **异常路径决定结果**：异常是否经过内层拦截器、`rollbackOn` 是否命中、外层是否 `catch`、是否调用过 `setRollbackOnly()`。
5. **资源边界**：不同 DataSource、不同线程意味着不是同一个本地事务，传播行为无法跨资源保证原子性。

### 传播行为总矩阵

| 外层状态 | 内层传播 | 内层动作 |
| --- | --- | --- |
| 无事务 | `REQUIRED` / `REQUIRES_NEW` / `NESTED` | 新建事务（无外层可挂起，`NESTED` 退化为新建） |
| 无事务 | `SUPPORTS` / `NOT_SUPPORTED` / `NEVER` | 以非事务方式执行（空事务） |
| 无事务 | `MANDATORY` | 抛 `IllegalTransactionStateException` |
| 有事务 | `REQUIRED` / `SUPPORTS` / `MANDATORY` | 加入现有事务 |
| 有事务 | `REQUIRES_NEW` | 挂起外层，新建独立事务 |
| 有事务 | `NESTED` | 在当前事务内创建保存点 |
| 有事务 | `NOT_SUPPORTED` | 挂起外层，以非事务方式执行 |
| 有事务 | `NEVER` | 抛 `IllegalTransactionStateException` |

分派入口在 `AbstractPlatformTransactionManager.getTransaction`：先判断是否存在事务，有则 `handleExistingTransaction` 按传播行为处理；无则处理 `MANDATORY`、新建事务或空事务（[getTransaction:362](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L362)、[handleExistingTransaction:415](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L415)）。

### 场景 1｜REQUIRED 调 REQUIRED，内层 RuntimeException 被外层 catch

```java
@Service
class AService {
    @Autowired BService b;

    @Transactional // REQUIRED
    public void a() {
        try {
            b.b();                  // B: REQUIRED，参与 A 的事务
        } catch (RuntimeException ex) {
            // 想“吞掉异常”继续提交
        }
        // A 继续写
    }
}
```

**结论**：整体回滚，外层提交时抛 `UnexpectedRollbackException`。

**为什么**：B 的拦截器看到 RuntimeException，`rollbackOn` 命中；但 B 是参与事务（`newTransaction=false`），`processRollback` 不会物理回滚，只调用 `doSetRollbackOnly` 把全局事务标记为 rollback-only（[processRollback:863](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L863)、[doSetRollbackOnly:894](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L894)）。A 捕获后正常返回，A 的拦截器尝试 `commit`，发现全局 rollback-only，于是执行回滚并抛 `UnexpectedRollbackException`（[processCommit:755](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L755)、[L789-L792](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L789)）。

**变体**：若 B 不抛异常、只调用 `TransactionStatus.setRollbackOnly()`，结果相同；若 A 不 catch，异常继续传播，最终回滚并抛原异常。

### 场景 2｜REQUIRED 调 REQUIRED，内层受检异常被外层 catch

```java
@Transactional // B
public void b() throws Exception { ... } // 抛受检异常
```

**结论**：默认**全部提交**，不会回滚。

**为什么**：`DefaultTransactionAttribute.rollbackOn` 默认只对 `RuntimeException`/`Error` 返回 true（[DefaultTransactionAttribute.java:169](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/interceptor/DefaultTransactionAttribute.java#L169)）。B 的拦截器判定「不回滚」，对参与事务调用 `commit`（实际不物理提交）；A 捕获后正常提交，于是 B 已执行的 SQL 一起提交。

**关键变体**：

- B 加 `@Transactional(rollbackFor = Exception.class)` → B 标记 rollback-only → A 提交时抛 `UnexpectedRollbackException`，整体回滚。
- A 不 catch、异常继续向外传播，但 A 也没配 `rollbackFor` → 两个拦截器都判定不回滚，仍然提交。这是「受检异常导致数据没回滚」的经典原因。

### 场景 3｜REQUIRED 调 REQUIRES_NEW，内层异常被外层 catch

```java
@Transactional(propagation = Propagation.REQUIRES_NEW)
public void b() { ... } // 抛 RuntimeException
```

**结论**：B 回滚，A 可以继续提交；如果 A 之后抛异常，A 回滚，但 **B 已提交的数据保留**。

**为什么**：有现有事务时，`REQUIRES_NEW` 会 `suspend` 外层资源，再启动独立事务（[handleExistingTransaction:434](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L434)、[suspend:603](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L603)）。`DataSourceTransactionManager` 会为新事务获取**新 Connection** 并绑定到线程，挂起时解绑外层 Connection，恢复时再绑回（[DataSourceTransactionManager.java:252](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java#L252)、[doSuspend:313](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java#L313)、[doResume:320](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java#L320)）。

**坑**：

- 隔离级别为 REPEATABLE_READ 时，A 的后续查询不一定看得到 B 已提交的数据（取决于快照）。
- B 的提交不可撤销；A 的业务补偿必须自己考虑。

### 场景 4｜REQUIRED 调 NESTED，内层异常被外层 catch

```java
@Transactional(propagation = Propagation.NESTED)
public void b() { ... } // 抛 RuntimeException
```

**结论**：回滚到保存点，A 可以继续提交；如果 A 之后回滚，B 的修改也会一起消失。

**为什么**：`NESTED` 在当前事务内创建 savepoint，内层回滚只回退到保存点（[handleExistingTransaction:449](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L449)）。`DataSourceTransactionManager` 默认 `nestedTransactionAllowed=true`，通过 JDBC Savepoint 实现（[DataSourceTransactionManager.java:126-127](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java#L126)）。

**边界**：

- 数据库/驱动不支持 savepoint 时抛 `NestedTransactionNotSupportedException`；
- `NESTED` 和外层是**同一个物理事务、同一个 Connection**，锁和可见性与 `REQUIRES_NEW` 完全不同；
- 如果 B 自己 catch 了异常并正常返回，拦截器看不到异常，不会回滚到保存点，B 的修改会留在事务里。

### 场景 5｜REQUIRED 调 NOT_SUPPORTED，内层写操作会怎样？

```java
@Transactional(propagation = Propagation.NOT_SUPPORTED)
public void b() { ... } // 写库后抛 RuntimeException
```

**结论**：B 在**无事务**状态下执行，写操作通常已按 auto-commit 提交；A 捕获异常后可以提交，A 之后回滚也**无法撤销 B 的写操作**。

**为什么**：`NOT_SUPPORTED` 挂起当前事务，让 B 以非事务方式执行（[handleExistingTransaction:424](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L424)）。`DataSourceTransactionManager` 挂起时会解绑外层 Connection（[doSuspend:313](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java#L313)），数据访问会重新取连接，默认 auto-commit。

**适用**：审计日志、必须落库的告警等「即使业务回滚也要保留」的操作。**误用**：把核心业务写操作放在 `NOT_SUPPORTED`，外层回滚时无法撤销。

### 场景 6｜同一个 SUPPORTS，为什么有时回滚、有时不回滚？

`SUPPORTS` 的语义是「有事务就加入，没有就以非事务方式执行」，结果完全取决于调用方：

| 调用方状态 | B 的行为 | B 抛 RuntimeException |
| --- | --- | --- |
| A 有事务（REQUIRED） | 加入 A 的事务 | 标记全局 rollback-only；A 提交时抛 `UnexpectedRollbackException` |
| Controller 直接调用 B（无事务） | 非事务执行 | 无事务可回滚；已执行的写操作按 auto-commit 生效 |

源码依据：有事务时走 `handleExistingTransaction` 的参与分支（[L483-L488](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L483)）；无事务时 `getTransaction` 返回空事务/非事务执行（[L362](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L362)）。所以**面试时一定要先问「外层有没有事务」**。

### 场景 7｜MANDATORY / NEVER：传播行为做契约校验

- 无事务调用 `MANDATORY`：在方法执行前抛 `IllegalTransactionStateException`（[getTransaction:382](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L382)）。
- 有事务调用 `NEVER`：同样抛 `IllegalTransactionStateException`（[handleExistingTransaction:419](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L419)）。

这两类不是「性能优化」，而是**契约**：强制某个方法必须在/不在事务中运行。适合框架层或领域服务的入口校验。

### 场景 8｜自调用让 REQUIRES_NEW 变成「假传播」

```java
@Service
class AService {
    @Transactional // REQUIRED
    public void a() {
        try {
            this.b(); // 自调用，不经过代理！
        } catch (RuntimeException ex) {
        }
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void b() {
        // 写库后抛异常
    }
}
```

**结论**：`b()` 的 `REQUIRES_NEW` 完全失效，B 实际运行在 A 的事务里；异常被 A catch 后，B 的拦截器根本没执行，不会有 rollback-only 标记，A 可能把 B 异常前已执行的写操作一起提交。

**为什么**：事务拦截器在代理上；`this.b()` 是目标对象内部调用，不经过代理（见 [Q14 自调用](#q14)）。

**修复**：拆到另一个 Bean、注入自身代理（`@Lazy` 避免循环）、或用 `TransactionTemplate` 显式开独立事务。

### 场景 9｜REQUIRES_NEW 的锁与连接池风险

外层 A 更新了某行，内层 B 用 `REQUIRES_NEW` 更新**同一行**：

- A 持有该行的数据库锁；
- B 是独立事务、独立 Connection，但锁是数据库级别的，B 仍然要等 A 释放；
- A 又在等 B 返回 → 形成等待，直到锁超时/死锁检测，B 回滚，A 可能捕获异常继续或失败。

同时，每个 `REQUIRES_NEW` 都会占用一个新 Connection（[doBegin:252](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java#L252)），高并发下嵌套多个 `REQUIRES_NEW` 可能把连接池耗尽。

**建议**：不要在长事务内部对同一批热行开 `REQUIRES_NEW`；把独立操作移到事务提交后（事件/消息），或接受同一事务语义。

### 场景 10｜跨线程、跨数据源：传播行为还成立吗？

**10a. `@Async` / 新线程**：事务资源绑定在 `ThreadLocal`（`TransactionSynchronizationManager`），新线程没有外层事务。B 的 `REQUIRED` 会新建事务，A 回滚不会影响 B；`REQUIRES_NEW` 的「独立」在这里没有意义，因为它本来就没有可加入的事务。

**10b. 多数据源**：外层 `@Transactional("txA")`，内层 `@Transactional("txB")`。两个事务管理器操作不同的 DataSource，`REQUIRES_NEW`/`REQUIRED` 只在自己的资源维度内生效；外层 A 回滚不会回滚 B 的本地事务。这不是 Spring 传播能解决的问题，需要 JTA/XA、TCC/Saga 或本地消息表 + 补偿。

判断方法：看 `TransactionSynchronizationManager.getResource(dataSource)` 是否是同一个 ConnectionHolder；不同资源就不是同一个本地事务。

### 场景 11｜readOnly 与 `validateExistingTransaction`

- 外层 `REQUIRED, readOnly=true`，内层 `REQUIRED, readOnly=false`：默认 `validateExistingTransaction=false`，内层**加入**外层，readOnly 差异被忽略（[validateExistingTransaction:125](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L125)）。readOnly 对 JDBC 只是 `Connection.setReadOnly` 提示，不保证阻止写操作。
- 打开 `validateExistingTransaction=true` 后，内层非 readOnly 加入外层 readOnly 会抛 `IllegalTransactionStateException`（[L483-L488](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L483)）。
- `DataSourceTransactionManager.setEnforceReadOnly(true)` 且事务定义为 readOnly 时，会执行 `SET TRANSACTION READ ONLY`，由数据库强制只读（[setEnforceReadOnly:208](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java#L208)、[prepareTransactionalConnection:443](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java#L443)）。

**结论**：不要用 `readOnly=true` 做权限/正确性保证；它主要是优化提示，强制只读要靠数据库或独立只读数据源。

### 11 个场景速查表

| # | 外层 | 内层 | 内层异常 | 外层 catch | 结果 |
| --- | --- | --- | --- | --- | --- |
| 1 | REQUIRED | REQUIRED | RuntimeException | 是 | 全回滚 + `UnexpectedRollbackException` |
| 2 | REQUIRED | REQUIRED | 受检异常 | 是 | 默认全提交；`rollbackFor` 才回滚 |
| 3 | REQUIRED | REQUIRES_NEW | RuntimeException | 是 | 内层回滚，外层可提交；外层再失败也不影响内层已提交 |
| 4 | REQUIRED | NESTED | RuntimeException | 是 | 回滚到保存点，外层可提交；外层回滚会连带内层 |
| 5 | REQUIRED | NOT_SUPPORTED | RuntimeException | 是 | 内层无事务（可能已 auto-commit），外层回滚无法撤销 |
| 6 | 有事务 | SUPPORTS | RuntimeException | 是 | 加入外层 → rollback-only → `UnexpectedRollbackException` |
| 6b | 无事务 | SUPPORTS | RuntimeException | 是 | 无事务，已执行写操作不回滚 |
| 7 | 无事务 | MANDATORY | - | - | `IllegalTransactionStateException` |
| 7b | 有事务 | NEVER | - | - | `IllegalTransactionStateException` |
| 8 | REQUIRED | 自调用 REQUIRES_NEW | RuntimeException | 是 | 传播失效，同事务；可能提交异常前写入 |
| 9 | REQUIRED | REQUIRES_NEW 同行更新 | 锁等待 | 是/否 | 锁超时/死锁，连接池风险 |
| 10 | REQUIRED | @Async / 另一个 DataSource | RuntimeException | 是 | 跨线程/跨资源，外层回滚不影响内层 |
| 11 | REQUIRED(readOnly) | REQUIRED(非 readOnly) | - | - | 默认加入并忽略差异；validate=true 时抛异常 |

### 场景题答题模板（可直接背）

1. **先问入口**：外层有没有事务？调用是否经过代理？
2. **再看传播**：内层是加入、挂起新建、保存点、空事务还是直接拒绝？
3. **再看异常**：异常是否被 catch？是否经过内层拦截器？`rollbackOn` 是否命中？
4. **最后看资源**：同一 DataSource / 同一线程吗？不是则不存在「同一个本地事务」。
5. **给结论 + 补偿建议**：`UnexpectedRollbackException`、`REQUIRES_NEW` 数据不可撤销、`NOT_SUPPORTED` 无法回滚、跨库需要分布式事务。

---

<a id="q17"></a>
## Q17. 高频速答：BeanFactory、@Autowired、Spring MVC、Spring 6/7

**面试官问法**：
> 最后快速问几个基础点：BeanFactory 和 FactoryBean、@Autowired 和 @Resource、Spring MVC 的请求流程、Spring 6/7 有什么新东西？

### 17.1 速答表

| 问题 | 回答要点 |
| --- | --- |
| `BeanFactory` vs `FactoryBean` | 前者是 IoC 容器；后者是「生产 Bean 的 Bean」，`&name` 取工厂本身 |
| `BeanFactory` vs `ApplicationContext` | 后者增加事件、国际化、资源加载、环境、自动注册后处理器等企业能力 |
| `@Autowired` vs `@Resource` | 前者按类型（可配 `@Qualifier`），后者默认按名称；处理器不同 |
| 单例 Bean 线程安全 | 不保证；无状态安全，有状态需同步/ThreadLocal/原型 |
| `@PostConstruct` 执行时机 | BeanPostProcessor 的 before 初始化阶段，由 `CommonAnnotationBeanPostProcessor` 调用 |
| `@Async` 失效 | 自调用、private/final、未开启 `@EnableAsync`、线程池拒绝 |
| 循环依赖默认 | Spring Framework 允许；Spring Boot 2.6+ 默认禁止，`spring.main.allow-circular-references=true` 可开 |
| AOP 代理默认 | Spring Boot 默认 CGLIB（`spring.aop.proxy-target-class=true`） |
| 事务默认回滚 | `RuntimeException` / `Error`；受检异常需 `rollbackFor` |
| Spring AOP vs AspectJ | 代理 vs 字节码织入；方法级 vs 更细粒度 |

### 17.2 Spring MVC 请求流程（`DispatcherServlet`）

1. 请求进入 `DispatcherServlet.doDispatch`；
2. `HandlerMapping` 根据 URL 找到 Handler（Controller 方法）和拦截器链；
3. `HandlerAdapter` 适配并调用 Handler；
4. `HandlerInterceptor.preHandle` → 参数解析 → Controller 方法；
5. 返回值由 `HandlerMethodReturnValueHandler` 处理：`@ResponseBody` 走 `HttpMessageConverter` 直接写响应；否则走 `ViewResolver` 渲染视图；
6. `HandlerInterceptor.postHandle` → 视图渲染 → `afterCompletion`。

Boot 中的 `DispatcherServletAutoConfiguration` 注册 `DispatcherServlet` 和 `DispatcherServletRegistrationBean`，最终由 Web 容器在启动时回调注册（与 [Q6](#q6) 的 `ServletContextInitializer` 链路衔接）。

### 17.3 Spring 6/7 加分点

- **AOT / Native Image**：构建期生成 BeanDefinition、代理与 RuntimeHints，运行期跳过扫描与反射（见 [Q11](#q11)）。
- **声明式 HTTP 接口**：`@HttpExchange` + `HttpServiceProxyFactory`，用接口声明远程调用。
- **ProblemDetail**：RFC 7807 错误响应模型，MVC/WebFlux 原生支持。
- **JSpecify 空安全**：`@Nullable` / `@NonNull` 贯穿 Framework 7 API，Kotlin/IDE 体验更好。
- **Boot 4 模块化**：自动配置按技术域拆分到 `module/spring-boot-*`，并新增 `AutoConfiguration.replacements` 兼容类搬迁。
- **可观测性**：Micrometer Observation 统一 metrics/tracing，`@Observed` 与 Boot Actuator 集成。

### 17.4 高频设计模式映射

| 模式 | Spring 中的体现 |
| --- | --- |
| 工厂 | `BeanFactory`、`FactoryBean`、`ApplicationContextFactory` |
| 单例 | `DefaultSingletonBeanRegistry` 的单例缓存 |
| 代理 | AOP、`@Transactional`、`@Async` |
| 模板方法 | `AbstractApplicationContext.refresh`、`JdbcTemplate`、`TransactionTemplate` |
| 策略 | `InstantiationStrategy`、`AopProxyFactory`、`PlatformTransactionManager` |
| 观察者 | `ApplicationEvent` / `ApplicationListener` |
| 责任链 | AOP 拦截器链、`FilterChain` |
| 适配器 | `HandlerAdapter`、`AdvisorAdapter`、`MessageConverter` |

---

<a id="q18"></a>
## Q18. 具体例子：IoC、AOP、循环依赖串起来

> 这一节的代码都基于 `AnnotationConfigApplicationContext`（Spring Framework 6/7 可直接运行，不依赖 Boot）。
> AOP 示例需要在 classpath 中有 `aspectjweaver`（Boot 3 引入 `spring-boot-starter-aop`，Boot 4 对应 `spring-boot-starter-aspectj`）。
> 输出为示意，实际会多出 Spring 日志；代码省略了 import 与日志框架初始化。

### 18.1 IoC：对象不再由你 `new`，依赖由容器注入

**场景**：`Service` 依赖 `Repo`。不用 Spring 时你要自己 `new Repo()` 再 `new Service(repo)`；用了 Spring，你只声明依赖，创建时机、依赖组装、生命周期回调都由容器负责。这就是 **IoC（控制权反转）**，**DI（依赖注入）** 是实现手段。

```java
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.annotation.*;
import org.springframework.core.Ordered;
import org.springframework.core.PriorityOrdered;

public class IoCDemo {

    static class Repo {
        Repo() { System.out.println("1. Repo 构造"); }
    }

    static class Service {
        final Repo repo;

        Service(Repo repo) {          // 容器解析构造器参数，把 Repo 注入进来
            this.repo = repo;
            System.out.println("2. Service 构造，repo != null: " + (repo != null));
        }

        @PostConstruct
        void init() { System.out.println("4. Service @PostConstruct"); }
    }

    static class TracingBpp implements BeanPostProcessor, PriorityOrdered {
        @Override public int getOrder() { return Ordered.HIGHEST_PRECEDENCE; }

        @Override public Object postProcessBeforeInitialization(Object bean, String name) {
            if ("service".equals(name)) System.out.println("3. BPP before: " + name);
            return bean;
        }

        @Override public Object postProcessAfterInitialization(Object bean, String name) {
            if ("service".equals(name)) System.out.println("5. BPP after: " + name);
            return bean;
        }
    }

    @Configuration
    static class Config {
        @Bean Repo repo() { return new Repo(); }

        @Bean Service service(Repo repo) { return new Service(repo); }

        @Bean static BeanPostProcessor tracingBpp() { return new TracingBpp(); }
    }

    public static void main(String[] args) {
        try (var ctx = new AnnotationConfigApplicationContext(Config.class)) {
            Service s1 = ctx.getBean(Service.class);
            Service s2 = ctx.getBean(Service.class);
            System.out.println("same instance: " + (s1 == s2));
        }
    }
}
```

**预期输出**：

```text
1. Repo 构造
2. Service 构造，repo != null: true
3. BPP before: service
4. Service @PostConstruct
5. BPP after: service
same instance: true
```

**逐步解释**：

1. `AnnotationConfigApplicationContext(Config.class)` 构造时执行 `refresh()`：解析 `Config`，为 `repo`、`service` 注册 BeanDefinition。
2. `finishBeanFactoryInitialization()` 实例化非懒加载单例：先创建 `service`，发现构造器需要 `Repo` → 先创建 `repo`。
3. 构造器注入完成后进入初始化：`BeanPostProcessor` before → `@PostConstruct` → BeanPostProcessor after（顺序见图 [Q12](#q12)）。
4. `ctx.getBean(Service.class)` 两次返回同一个对象：单例缓存在起作用（[Q13](#q13) 的一级缓存）。
5. 业务代码中没有 `new Service(...)`：**对象创建的控制权从业务代码反转到容器**，这就是 IoC；容器通过构造器把 `Repo` 传进来，这就是 DI。

### 18.2 AOP：代理对象拦在调用链上

**场景**：给 `PayServiceImpl.pay()` 打印前后日志，但不修改业务方法。同时演示自调用为什么失效。

```java
package com.example.demo;   // PayAspect 的切点按这个包名写，按你的工程替换

import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.*;
import org.springframework.aop.support.AopUtils;
import org.springframework.context.annotation.*;

interface PayService { void outer(); void pay(); }

class PayServiceImpl implements PayService {
    public void outer() {
        System.out.println("outer body");
        this.pay();            // 自调用：不经过代理
    }

    public void pay() { System.out.println("pay body"); }
}

@Aspect
class PayAspect {
    @Around("execution(* com.example.demo.PayServiceImpl.pay(..))")
    public Object around(ProceedingJoinPoint pjp) throws Throwable {
        System.out.println("[aspect] before pay");
        Object result = pjp.proceed();
        System.out.println("[aspect] after pay");
        return result;
    }
}

@Configuration
@EnableAspectJAutoProxy(proxyTargetClass = false)   // false: 有接口时用 JDK 代理
class AopConfig {
    @Bean PayService payService() { return new PayServiceImpl(); }
    @Bean PayAspect payAspect() { return new PayAspect(); }
}

public class AopDemo {
    public static void main(String[] args) {
        try (var ctx = new AnnotationConfigApplicationContext(AopConfig.class)) {
            PayService p = ctx.getBean(PayService.class);
            System.out.println("JDK proxy? " + AopUtils.isJdkDynamicProxy(p));
            p.outer();   // 外部调用 outer，但 outer 不在切点内；内部 this.pay() 也不经过代理
            p.pay();     // 外部调用 pay，经过代理
        }
    }
}
```

**预期输出**：

```text
JDK proxy? true
outer body
pay body
[aspect] before pay
pay body
[aspect] after pay
```

**逐步解释**：

1. `@EnableAspectJAutoProxy` 注册 `AnnotationAwareAspectJAutoProxyCreator`；`PayService` 初始化完成后，`AbstractAutoProxyCreator.postProcessAfterInitialization` 发现匹配的切面，创建 JDK 动态代理（[Q14](#q14)）。
2. `ctx.getBean(PayService.class)` 拿到的是代理，不是 `PayServiceImpl` 本身，所以 `AopUtils.isJdkDynamicProxy(p)` 为 `true`。
3. `p.pay()` 是外部调用 → 进入代理 → 执行切面 `around` → `pjp.proceed()` 调用目标方法 → 输出前后日志。
4. `p.outer()` 虽然经过代理，但切点只匹配 `pay()`；目标对象内部 `this.pay()` 直接调用自身方法，**没有再次经过代理**，所以不输出切面日志。
5. 把 `proxyTargetClass` 改为 `true`，Spring Boot 环境不配置 `spring.aop.proxy-target-class=false` 时，会改为 CGLIB 子类代理（`AopUtils.isCglibProxy(p)` 为 `true`），但自调用问题依然存在——这是代理模型本身的限制，不是 JDK/CGLIB 的区别。

**一句话**：AOP 不是「把代码插进方法里」，而是容器返回了一个**替身对象**，外部调用先经过替身；`this` 调用绕过替身，所以失效。

### 18.3 循环依赖：A、B 互相注入时发生了什么

**场景**：`A` 注入 `B`，`B` 注入 `A`，都是单例 + 字段注入。用 Spring Framework 默认配置运行（Boot 2.6+ 需要额外打开 `spring.main.allow-circular-references=true`）。

```java
import jakarta.annotation.PostConstruct;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.*;

public class CircularDemo {

    static class A {
        @Autowired B b;
        boolean ready;

        A() { System.out.println("1. A 构造"); }

        @PostConstruct
        void init() {
            ready = true;
            System.out.println("4. A @PostConstruct，a.b != null: " + (b != null));
        }
    }

    static class B {
        @Autowired A a;

        B() { System.out.println("2. B 构造"); }

        @PostConstruct
        void init() {
            System.out.println("3. B @PostConstruct，a.ready=" + a.ready + "（A 尚未初始化）");
        }
    }

    @Configuration
    static class Config {
        @Bean A a() { return new A(); }
        @Bean B b() { return new B(); }
    }

    public static void main(String[] args) {
        try (var ctx = new AnnotationConfigApplicationContext(Config.class)) {
            A a = ctx.getBean(A.class);
            B b = ctx.getBean(B.class);
            System.out.println("a.b == b: " + (a.b == b));
            System.out.println("b.a == a: " + (b.a == a));
        }
    }
}
```

**预期输出**：

```text
1. A 构造
2. B 构造
3. B @PostConstruct，a.ready=false（A 尚未初始化）
4. A @PostConstruct，a.b != null: true
a.b == b: true
b.a == a: true
```

**逐步解释**（对照 [Q13](#q13) 的三级缓存）：

1. 创建 A：实例化后、属性填充前，把 `() -> getEarlyBeanReference(beanName, mbd, bean)` 放入三级缓存 `singletonFactories`。
2. 填充 A 的 `@Autowired B b` → 触发创建 B。
3. 创建 B：同样把早期工厂放入三级缓存；填充 B 的 `A a` 时，`getSingleton("a", true)` 命中三级缓存，得到 A 的早期引用（二级缓存），注入给 B。
4. B 执行 `@PostConstruct`：此时输出 `a.ready=false`，**B 拿到的是 A 的半成品**（属性没填完、初始化没执行）。
5. B 完成 → 回到 A 填充 `b` → A 执行 `@PostConstruct`（`ready=true`）。
6. 最终 `a.b == b`、`b.a == a` 都是 `true`：没有任何「两个 A 实例」的问题；但 B 在初始化阶段看到的是未完成初始化的 A，这正是循环依赖的隐患。

**构造器版本会失败**：

```java
static class A { A(B b) {} }
static class B { B(A a) {} }
```

启动抛 `BeanCurrentlyInCreationException`；Spring Boot 会由 `BeanCurrentlyInCreationFailureAnalyzer` 打印依赖环（见 [Q13.6](#q13)）。原因是构造器注入发生在 `createBeanInstance`，此时 A 还没有实例，无法放入三级缓存。

### 18.4 把三者串起来：循环依赖中的 A 是代理吗？

在 18.3 的基础上给 A 的 `pay()` 加一个切面，B 注入接口 `Pay`：

```java
interface Pay { void pay(); }

class A implements Pay {
    @Autowired B b;
    boolean ready;

    A() { System.out.println("1. A 构造"); }

    public void pay() { System.out.println("  A.pay，ready=" + ready); }

    @PostConstruct void init() { ready = true; System.out.println("4. A @PostConstruct"); }
}

class B {
    @Autowired Pay a;   // 注入接口；JDK 代理才能匹配

    B() { System.out.println("2. B 构造"); }

    @PostConstruct
    void init() {
        System.out.println("3. B @PostConstruct，a 是代理: " + AopUtils.isJdkDynamicProxy(a));
        a.pay();        // 走代理，切面生效；但 A 还没执行 @PostConstruct
    }
}

@Aspect
class PayAspect {
    @Around("execution(* com.example.demo.A.pay(..))")
    public Object around(ProceedingJoinPoint pjp) throws Throwable {
        System.out.println("[aspect] before pay");
        Object result = pjp.proceed();
        System.out.println("[aspect] after pay");
        return result;
    }
}

@Configuration
@EnableAspectJAutoProxy(proxyTargetClass = false)
class Config {
    @Bean A a() { return new A(); }
    @Bean B b() { return new B(); }
    @Bean PayAspect payAspect() { return new PayAspect(); }
}
```

**预期输出**：

```text
1. A 构造
2. B 构造
3. B @PostConstruct，a 是代理: true
[aspect] before pay
  A.pay，ready=false
[aspect] after pay
4. A @PostConstruct
```

**解释**：

- B 注入 A 时，A 还没初始化完成，走早期引用 → `getEarlyBeanReference` → `AbstractAutoProxyCreator` 提前创建 JDK 代理（[Q13+ 追问 10](#q13-plus)）。
- 所以 B 的 `@PostConstruct` 里拿到的 `a` 已经是代理，`a.pay()` 会触发切面；但代理的目标对象仍是那个 `ready=false` 的早期 A。
- 如果 B 注入的是具体类 `A` 而不是接口 `Pay`，JDK 代理会导致类型不匹配；改成 `proxyTargetClass=true`（CGLIB）或注入接口。同样，主程序里应通过 `ctx.getBean(Pay.class)` 获取代理，用 `ctx.getBean(A.class)` 会因 JDK 代理不是 `A` 的子类而失败。
- 这段输出把三个主题串成了一条线：**IoC 负责创建和注入 → AOP 在早期引用阶段创建代理 → 循环依赖让 B 提前看到尚未初始化完的 A**。

---

<a id="q19"></a>
## Q19. 具体例子：Bean 生命周期与自动装配（自动配置）

> 术语先对齐：面试里说「自动装配」通常指 **Spring Boot 自动配置**（starter + `@AutoConfiguration` + 条件装配）；如果对方说的是 `@Autowired`，那是 **依赖注入**，由 `AutowiredAnnotationBeanPostProcessor` 在 `populateBean` 阶段按类型解析（见 [Q12](#q12)、[Q15](#q15)）。
> 下面两个例子都可以直接运行；生命周期示例基于 Spring Framework，自动配置示例是一个最小 Spring Boot starter。

### 19.1 Bean 生命周期：把 15 个回调一次跑完

```java
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.*;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.config.BeanFactoryPostProcessor;
import org.springframework.beans.factory.config.BeanPostProcessor;
import org.springframework.context.annotation.*;
import org.springframework.core.Ordered;
import org.springframework.core.PriorityOrdered;

public class LifecycleDemo {

    static class Repo { }

    static class LifeBean implements BeanNameAware, BeanFactoryAware,
            InitializingBean, DisposableBean, SmartInitializingSingleton {

        private Repo repo;

        LifeBean() { System.out.println("2. 构造器"); }

        @Autowired
        void setRepo(Repo repo) {
            this.repo = repo;
            System.out.println("3. @Autowired setter 注入 Repo");
        }

        @Override public void setBeanName(String name) {
            System.out.println("4. BeanNameAware");
        }

        @Override public void setBeanFactory(BeanFactory bf) {
            System.out.println("5. BeanFactoryAware");
        }

        @PostConstruct
        void postConstruct() { System.out.println("7. @PostConstruct"); }

        @Override
        public void afterPropertiesSet() {
            System.out.println("8. InitializingBean.afterPropertiesSet");
        }

        void customInit() { System.out.println("9. init-method: customInit"); }

        @Override
        public void afterSingletonsInstantiated() {
            System.out.println("11. SmartInitializingSingleton");
        }

        @PreDestroy
        void preDestroy() { System.out.println("13. @PreDestroy"); }

        @Override public void destroy() {
            System.out.println("14. DisposableBean.destroy");
        }

        void customDestroy() { System.out.println("15. destroy-method: customDestroy"); }
    }

    static class LoggingBfpp implements BeanFactoryPostProcessor {
        @Override
        public void postProcessBeanFactory(ConfigurableListableBeanFactory bf) {
            System.out.println("1. BeanFactoryPostProcessor：lifeBean 定义存在 = "
                    + bf.containsBeanDefinition("lifeBean"));
        }
    }

    static class LoggingBpp implements BeanPostProcessor, PriorityOrdered {
        @Override public int getOrder() { return Ordered.HIGHEST_PRECEDENCE; }

        @Override
        public Object postProcessBeforeInitialization(Object bean, String name) {
            if ("lifeBean".equals(name)) System.out.println("6. BeanPostProcessor before");
            return bean;
        }

        @Override
        public Object postProcessAfterInitialization(Object bean, String name) {
            if ("lifeBean".equals(name)) System.out.println("10. BeanPostProcessor after");
            return bean;
        }
    }

    @Configuration
    static class Config {
        @Bean Repo repo() { return new Repo(); }

        @Bean static BeanFactoryPostProcessor loggingBfpp() { return new LoggingBfpp(); }

        @Bean static BeanPostProcessor loggingBpp() { return new LoggingBpp(); }

        @Bean(initMethod = "customInit", destroyMethod = "customDestroy")
        LifeBean lifeBean() { return new LifeBean(); }
    }

    public static void main(String[] args) {
        var ctx = new AnnotationConfigApplicationContext(Config.class);
        System.out.println("12. 容器 refresh 完成，getBean = "
                + ctx.getBean(LifeBean.class).getClass().getSimpleName());
        ctx.close();
    }
}
```

**预期输出**：

```text
1. BeanFactoryPostProcessor：lifeBean 定义存在 = true
2. 构造器
3. @Autowired setter 注入 Repo
4. BeanNameAware
5. BeanFactoryAware
6. BeanPostProcessor before
7. @PostConstruct
8. InitializingBean.afterPropertiesSet
9. init-method: customInit
10. BeanPostProcessor after
11. SmartInitializingSingleton
12. 容器 refresh 完成，getBean = LifeBean
13. @PreDestroy
14. DisposableBean.destroy
15. destroy-method: customDestroy
```

**对应源码阶段**（详见 [Q12](#q12)）：

| 输出 | 阶段 | 源码位置 |
| --- | --- | --- |
| 1 | `BeanFactoryPostProcessor` 修改/检查 BeanDefinition | `invokeBeanFactoryPostProcessors`，在单例实例化之前 |
| 2 | 实例化 | `createBeanInstance` |
| 3 | 属性填充 / 依赖注入 | `populateBean` → `AutowiredAnnotationBeanPostProcessor.postProcessProperties` |
| 4–5 | Aware 回调 | `initializeBean` → `invokeAwareMethods` |
| 6 | BeanPostProcessor before | `applyBeanPostProcessorsBeforeInitialization` |
| 7 | `@PostConstruct` | `CommonAnnotationBeanPostProcessor` 在 BPP before 阶段调用 |
| 8–9 | 初始化回调 | `invokeInitMethods`：`afterPropertiesSet` → init-method |
| 10 | BeanPostProcessor after | `applyBeanPostProcessorsAfterInitialization`，**AOP 代理在这里创建** |
| 11 | 所有单例初始化完成后的回调 | `preInstantiateSingletons` 末尾 |
| 12 | 容器刷新完成 | `refresh()` 返回后，业务代码 `getBean` |
| 13–15 | 销毁 | `DisposableBeanAdapter.destroy`：`@PreDestroy` → `DisposableBean.destroy` → destroy-method |

**几个容易搞反的点**：

- `BeanFactoryPostProcessor` 处理的是 **BeanDefinition**，此时 `LifeBean` 还没被 `new` 出来（所以第 1 步打印的是「定义存在」，不是实例存在）。
- `@PostConstruct` 不是 Spring 自己的接口，而是 `CommonAnnotationBeanPostProcessor` 这个 BPP 在 before 阶段顺带调用的；`InitializingBean.afterPropertiesSet` 和 init-method 在它之后。
- `LoggingBpp` 实现 `PriorityOrdered` 只是为了固定本例输出顺序；实际项目中自定义 BPP 的 `@Order` 会改变它与其他 BPP 的相对顺序。
- `SmartInitializingSingleton` 在所有非懒加载单例都创建完之后回调，适合做「所有 Bean 就绪后」的预热；`@PostConstruct` 只代表「当前 Bean 自己就绪」。
- prototype Bean 不会执行 `SmartInitializingSingleton` 和容器销毁回调；销毁要调用方自己负责。

### 19.2 自动配置：一个最小 Starter 的诞生

> 以下代码省略 import，均位于 `com.acme.demo` 包（测试类除外）。

目录结构（两个模块，真实项目里 starter 只做依赖聚合）：

```text
demo-spring-boot/
├── demo-spring-boot-autoconfigure/
│   ├── src/main/java/com/acme/demo/
│   │   ├── DemoProperties.java
│   │   ├── GreetingService.java
│   │   └── DemoAutoConfiguration.java
│   └── src/main/resources/META-INF/spring/
│       └── org.springframework.boot.autoconfigure.AutoConfiguration.imports
└── demo-spring-boot-starter/
    └── pom.xml   ├─ 依赖 demo-spring-boot-autoconfigure
                  └─ 依赖 GreetingService 所属的第三方库
```

**(1) 配置属性类。**

```java
@ConfigurationProperties(prefix = "demo")
public class DemoProperties {
    private String prefix = "Hello";

    public String getPrefix() { return prefix; }
    public void setPrefix(String prefix) { this.prefix = prefix; }
}
```

**(2) 业务类（可以来自第三方库）。**

```java
public class GreetingService {
    private final String prefix;

    public GreetingService(String prefix) { this.prefix = prefix; }

    public String greet(String name) { return prefix + ", " + name; }
}
```

**(3) 自动配置类：条件 + 缺省 Bean + 属性绑定。**

```java
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@AutoConfiguration
@ConditionalOnClass(GreetingService.class)
@EnableConfigurationProperties(DemoProperties.class)
public class DemoAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean                                     // 用户自定义了就退让
    @ConditionalOnProperty(prefix = "demo", name = "enabled",
            havingValue = "true", matchIfMissing = true)          // demo.enabled=false 时关闭
    public GreetingService greetingService(DemoProperties properties) {
        return new GreetingService(properties.getPrefix());
    }
}
```

**(4) 注册文件（Boot 3/4 用 `.imports`，不是 `spring.factories`）。**

```text
# META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports
com.acme.demo.DemoAutoConfiguration
```

**(5) 使用方：只引入 starter，什么都不用配置。**

```java
@SpringBootApplication
public class DemoApp {
    public static void main(String[] args) {
        var ctx = SpringApplication.run(DemoApp.class, args);
        System.out.println(ctx.getBean(GreetingService.class).greet("World"));
    }
}
```

```yaml
# application.yml
demo:
  prefix: Hi
```

输出：

```text
Hi, World
```

**背后发生了什么（串起 [Q1](#q1)）**：

1. 引入 starter 后，`demo-spring-boot-autoconfigure.jar` 出现在 classpath；Boot 启动时 `AutoConfigurationImportSelector` 通过 `ImportCandidates.load` 读取所有 `META-INF/spring/org.springframework.boot.autoconfigure.AutoConfiguration.imports`，得到候选类 `DemoAutoConfiguration`。
2. `@ConditionalOnClass(GreetingService.class)` 判断依赖类存在；类路径过滤阶段会先用元数据快速筛掉不满足的候选。
3. 自动配置是 `DeferredImportSelector`，在用户配置解析完之后才处理；所以此时用户自己的 BeanDefinition 已经注册。
4. `@EnableConfigurationProperties(DemoProperties.class)` 注册属性 Bean，`Binder` 把 `demo.prefix=Hi` 绑到 `DemoProperties`（见 [Q5](#q5)）。
5. `greetingService` 上的 `@ConditionalOnMissingBean` 检查 `GreetingService` 类型：用户没有定义 → 匹配，注册该 Bean；`@ConditionalOnProperty` 检查 `demo.enabled`：未配置 → `matchIfMissing=true`，匹配。
6. 容器实例化 `GreetingService`，构造器注入 `DemoProperties`，最终调用 `greet("World")` 输出 `Hi, World`。

**验证「退让」：用户在应用里自己定义一个 Bean。**

```java
@Configuration(proxyBeanMethods = false)
static class UserConfig {
    @Bean
    GreetingService greetingService() {
        return new GreetingService("Custom");
    }
}
```

此时输出变为：

```text
Custom, World
```

原因：用户配置先于自动配置被解析，`@ConditionalOnMissingBean` 在自动配置的 `@Bean` 方法上评估时，已经能看到用户注册的 `GreetingService`，于是自动配置的 `greetingService` 不注册。若把 `demo.enabled=false`，`@ConditionalOnProperty` 不匹配，容器里就没有 `GreetingService`（除非用户自定义），调用 `getBean` 会抛 `NoSuchBeanDefinitionException`。

**验证条件匹配：两种常用方式**

```bash
# 1) 启动参数打印条件报告（ConditionEvaluationReport）
java -jar demo-app.jar --debug

# 2) Actuator：需要暴露 conditions 端点
# management.endpoints.web.exposure.include=conditions
GET /actuator/conditions
```

在报告里可以看到类似（示意）：

```text
DemoAutoConfiguration matched:
   - @ConditionalOnClass found required class 'com.acme.demo.GreetingService'
   - @ConditionalOnProperty (demo.enabled) matched (missing)
DemoAutoConfiguration#greetingService:
   Did not match:
      - @ConditionalOnMissingBean (types: com.acme.demo.GreetingService)
        found beans of type ...
```

**用测试验证自动配置（Starter 作者常用）**：

```java
class DemoAutoConfigurationTest {

    private final ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withConfiguration(AutoConfigurations.of(DemoAutoConfiguration.class));

    @Test
    void backsOffWhenUserDefinesBean() {
        this.contextRunner.withUserConfiguration(UserConfig.class)
            .run(context -> {
                assertThat(context).hasSingleBean(GreetingService.class);
                assertThat(context.getBean(GreetingService.class).greet("World"))
                        .isEqualTo("Custom, World");
            });
    }

    @Test
    void disabledByProperty() {
        this.contextRunner.withPropertyValues("demo.enabled=false")
            .run(context -> assertThat(context).doesNotHaveBean(GreetingService.class));
    }

    @Configuration(proxyBeanMethods = false)
    static class UserConfig {
        @Bean GreetingService greetingService() { return new GreetingService("Custom"); }
    }
}
```

`ApplicationContextRunner` 来自 `spring-boot-test`；它只加载你指定的自动配置和用户配置，不启动完整应用，是验证条件、退让、属性绑定最轻量的方式。

### 19.3 两个主题怎么衔接

- **自动配置负责「有哪些 BeanDefinition」**：通过 `.imports` 注册候选类，条件通过后才注册 `@Bean` 定义（例如 `GreetingService`）。
- **Bean 生命周期负责「怎么把 BeanDefinition 变成对象」**：实例化 → 注入 → 初始化回调 → AOP 代理 → 就绪 → 销毁（19.1 的 15 步）。
- 所以调试时可以先看条件报告（为什么这个 Bean 没注册），再看生命周期/依赖（注册了为什么注入或初始化异常）。两套排查手段正好对应 [Q10](#q10) 和 [Q12](#q12)。

> 版本提示：Boot 4 把自动配置拆到各模块（`module/spring-boot-*`），每个模块自带 `.imports`；类名搬迁用 `META-INF/spring/<注解全限定名>.replacements` 兼容；`@AutoConfiguration` 仍然是 `@Configuration(proxyBeanMethods=false)` + 排序注解的组合（见 [Q1](#q1)）。

---

<a id="appendix-a"></a>
## 附录 A 源码索引

| 机制 | 关键源码 |
| --- | --- |
| 组合注解 | [SpringBootApplication.java:43](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/SpringBootApplication.java#L43) |
| 自动配置导入 | [EnableAutoConfiguration.java:61](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/EnableAutoConfiguration.java#L61) |
| 候选收集/过滤/排序 | [AutoConfigurationImportSelector.java:131](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/AutoConfigurationImportSelector.java#L131) |
| `.imports` 读取 | [ImportCandidates.java:70](../core/spring-boot/src/main/java/org/springframework/boot/context/annotation/ImportCandidates.java#L70) |
| 类路径过滤 | [OnClassCondition.java:38](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/condition/OnClassCondition.java#L38) |
| Bean 条件 | [OnBeanCondition.java:78](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/condition/OnBeanCondition.java#L78) |
| 条件报告 | [ConditionEvaluationReport.java:71](../core/spring-boot-autoconfigure/src/main/java/org/springframework/boot/autoconfigure/condition/ConditionEvaluationReport.java#L71) |
| 启动主流程 | [SpringApplication.java:293](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplication.java#L293) |
| 启动事件 | [EventPublishingRunListener.java:63](../core/spring-boot/src/main/java/org/springframework/boot/context/event/EventPublishingRunListener.java#L63) |
| Web 类型判定 | [WebApplicationType.java:52](../core/spring-boot/src/main/java/org/springframework/boot/WebApplicationType.java#L52) |
| ConfigData 入口 | [ConfigDataEnvironmentPostProcessor.java:36](../core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironmentPostProcessor.java#L36) |
| 默认搜索位置 | [ConfigDataEnvironment.java:80](../core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironment.java#L80) |
| 配置优先级遍历 | [ConfigDataEnvironmentContributor.java:536](../core/spring-boot/src/main/java/org/springframework/boot/context/config/ConfigDataEnvironmentContributor.java#L536) |
| 配置绑定 | [ConfigurationPropertiesBinder.java:81](../core/spring-boot/src/main/java/org/springframework/boot/context/properties/ConfigurationPropertiesBinder.java#L81) |
| 松散绑定名称 | [ConfigurationPropertyName.java:23](../core/spring-boot/src/main/java/org/springframework/boot/context/properties/source/ConfigurationPropertyName.java#L23) |
| 内嵌 Web 容器 | [ServletWebServerApplicationContext.java:149](../module/spring-boot-web-server/src/main/java/org/springframework/boot/web/server/servlet/context/ServletWebServerApplicationContext.java#L149) |
| Tomcat 启动/绑定端口 | [TomcatWebServer.java:94](../module/spring-boot-tomcat/src/main/java/org/springframework/boot/tomcat/TomcatWebServer.java#L94) |
| 优雅停机 | [GracefulShutdown.java:42](../module/spring-boot-tomcat/src/main/java/org/springframework/boot/tomcat/GracefulShutdown.java#L42) |
| 关闭钩子 | [SpringApplicationShutdownHook.java:93](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplicationShutdownHook.java#L93) |
| Fat Jar 启动器 | [JarLauncher.java:8](../loader/spring-boot-loader/src/main/java/org/springframework/boot/loader/launch/JarLauncher.java#L8) |
| AOT 处理器 | [SpringApplicationAotProcessor.java:47](../core/spring-boot/src/main/java/org/springframework/boot/SpringApplicationAotProcessor.java#L47) |
| 失败分析 | [FailureAnalyzers.java:56](../core/spring-boot/src/main/java/org/springframework/boot/diagnostics/FailureAnalyzers.java#L56) |

### A.2 Spring Framework（固定快照 `c4ba29f`）

| 机制 | 关键源码 |
| --- | --- |
| 容器 refresh | [AbstractApplicationContext.java:571](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-context/src/main/java/org/springframework/context/support/AbstractApplicationContext.java#L571) |
| Bean 创建主流程 | [AbstractAutowireCapableBeanFactory.java:543](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L543) |
| 初始化与 init 方法 | [AbstractAutowireCapableBeanFactory.java:1799](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/AbstractAutowireCapableBeanFactory.java#L1799) |
| 三级缓存字段 | [DefaultSingletonBeanRegistry.java:75](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L75) |
| 早期引用获取 | [DefaultSingletonBeanRegistry.java:197](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/support/DefaultSingletonBeanRegistry.java#L197) |
| AOP 自动代理创建 | [AbstractAutoProxyCreator.java:274](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/autoproxy/AbstractAutoProxyCreator.java#L274) |
| JDK/CGLIB 选择 | [DefaultAopProxyFactory.java:49](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/DefaultAopProxyFactory.java#L49) |
| AOP 注册器 | [AspectJAutoProxyRegistrar.java:31](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-context/src/main/java/org/springframework/context/annotation/AspectJAutoProxyRegistrar.java#L31) |
| 事务拦截模板 | [TransactionAspectSupport.java:322](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/interceptor/TransactionAspectSupport.java#L322) |
| 传播行为分派 | [AbstractPlatformTransactionManager.java:362](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/support/AbstractPlatformTransactionManager.java#L362) |
| 事务方法可见性 | [AbstractFallbackTransactionAttributeSource.java:150](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/interceptor/AbstractFallbackTransactionAttributeSource.java#L150) |
| Spring 6 protected 事务方法 | [AbstractTransactionManagementConfiguration.java:73](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/annotation/AbstractTransactionManagementConfiguration.java#L73) |
| 早期引用默认行为 | [SmartInstantiationAwareBeanPostProcessor.java:94](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-beans/src/main/java/org/springframework/beans/factory/config/SmartInstantiationAwareBeanPostProcessor.java#L94) |
| @Async 代理基类 | [AbstractAdvisingBeanPostProcessor.java:27](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-aop/src/main/java/org/springframework/aop/framework/AbstractAdvisingBeanPostProcessor.java#L27) |
| JDBC 事务挂起/恢复 | [DataSourceTransactionManager.java:313](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-jdbc/src/main/java/org/springframework/jdbc/datasource/DataSourceTransactionManager.java#L313) |
| 默认回滚规则 | [DefaultTransactionAttribute.java:169](https://github.com/spring-projects/spring-framework/blob/c4ba29fd168efee91a5640c32604ee53363c071f/spring-tx/src/main/java/org/springframework/transaction/interceptor/DefaultTransactionAttribute.java#L169) |

> 外部链接固定到 commit `c4ba29fd168efee91a5640c32604ee53363c071f`，避免 main 分支行号漂移；本地 Boot 链接仍指向工作区文件。

---

<a id="appendix-b"></a>
## 附录 B 30 秒速答卡片

| 问题 | 一句话答案 |
| --- | --- |
| 自动配置原理 | `@EnableAutoConfiguration` → `AutoConfigurationImportSelector` → `.imports` → 过滤/排序 → 延迟条件装配 |
| 为什么 `@ConditionalOnMissingBean` 准确 | `REGISTER_BEAN` 阶段 + DeferredImportSelector + `getBeanNamesForType(..., true, false)` |
| 启动流程 | Environment → Context 创建 → prepare → refresh（WebServer）→ started → Runner → ready |
| 配置优先级 | 命令行 > 环境变量 > profile-specific 外部 > profile-specific 包内 > 外部 > 包内 > `@PropertySource` > 默认 |
| 松散绑定 | 属性名规范化为 kebab-case；`-` 只用于格式化；环境变量 `_` 映射 |
| 内嵌 Tomcat | `onRefresh` 创建，`finishRefresh` 的 SmartLifecycle `start()` 绑定端口 |
| 优雅停机 | shutdown hook → 生命周期逆序 → pause connector + 等活跃请求 → stop/destroy |
| Fat Jar | `JarLauncher` + `LaunchedClassLoader` 解析 `BOOT-INF` 嵌套 Jar |
| Starter | autoconfigure 模块 + starter 聚合模块 + `.imports` + 条件装配 |
| 诊断 | `ConditionEvaluationReport`（debug / Actuator）+ `FailureAnalyzer` |
| AOT | 构建期固化 BeanDefinition/条件/代理，运行期用生成初始化器；Native 再加封闭世界 hints |
| IoC 启动 | `refresh()` 12 步；`finishBeanFactoryInitialization` 实例化单例 |
| Bean 生命周期 | 实例化 → 提前暴露 → 属性填充 → Aware → BPP before → init → BPP after（AOP）|
| 循环依赖 | 单例 + setter/字段注入可用三级缓存；构造器/原型不行 |
| 三级缓存 | 一级完整单例、二级早期引用、三级 ObjectFactory（延迟决定是否提前代理）|
| AOP 原理 | BeanPostProcessor 初始化后创建代理；JDK 接口代理 / CGLIB 子类代理 |
| 自调用失效 | `this.method()` 不经过代理，事务/异步/切面都不生效 |
| 事务原理 | AOP + `PlatformTransactionManager` + ThreadLocal 连接绑定 |
| 事务回滚 | 默认 RuntimeException/Error；受检异常需 `rollbackFor` |
| REQUIRED 嵌套异常 | 内层参与事务回滚 → rollback-only → 外层提交抛 `UnexpectedRollbackException` |
| REQUIRES_NEW | 挂起外层、新连接/新事务；内层已提交不受外层回滚影响 |
| NESTED | 同一事务内 savepoint；外层回滚会连带内层 |
| NOT_SUPPORTED | 外层事务挂起，内层写操作可能 auto-commit，外层无法回滚 |
| 传播场景答题 | 先看代理 → 外层是否有事务 → 内层传播 → 异常/rollbackOn → 资源/线程边界 |
| Bean 作用域 | singleton/prototype/request/session/application/websocket |
| 扩展点顺序 | BFPP → BPP before → `@PostConstruct` → afterPropertiesSet → init-method → BPP after |
| 循环依赖机制 | 单例 + setter/字段注入：三级缓存提前暴露；构造器/prototype 不行 |
| 为什么三级缓存 | 二级存早期引用，三级 ObjectFactory 延迟决定是否提前创建代理 |
| @Async + 循环依赖 | `AbstractAdvisingBeanPostProcessor` 不覆写 `getEarlyBeanReference`，早期引用是原始对象，最终是异步代理 → raw version 异常 |
| 循环依赖并发 | `singletonLock` + `singletonsCurrentlyInCreation`；不要依赖跨线程循环创建 |

---

<a id="changelog"></a>
## 版本记录

| 版本 | 日期 | 变更 |
| --- | --- | --- |
| v1 | 2026-12-13 | 首版：11 道 Spring Boot 高频面试题，基于本仓库 4.2.1-SNAPSHOT 源码，含 3.x 差异标注、Mermaid 图与源码索引 |
| v2 | 2026-12-13 | 新增 Spring Framework 核心篇（Q12–Q17）：IoC/refresh、Bean 生命周期、三级缓存与循环依赖、AOP 代理、作用域与线程安全、`@Transactional` 传播与失效、Spring MVC 与 Spring 6/7 速答；补充 Framework 固定快照源码索引 |
| v3 | 2026-12-13 | 新增 Q13+ 循环依赖追问链（16 连问）：三级缓存流转、构造器/prototype/自引用/并发边界、AOP 与 `@Async` 早期引用差异、raw vs wrapped、初始化顺序、JDK 代理类型、Boot 默认禁止与生产重构方案 |
| v4 | 2026-12-13 | 新增 Q16+ 事务传播场景题（11 个场景）：REQUIRED 嵌套异常、受检异常、REQUIRES_NEW、NESTED、NOT_SUPPORTED、SUPPORTS、MANDATORY/NEVER、自调用、锁与连接池、跨线程/跨数据源、readOnly；含总矩阵、速查表与答题模板 |
| v5 | 2026-12-13 | 新增 Q18 具体例子：IoC 示例（配置/构造器注入/BPP 生命周期）、AOP 示例（JDK 代理/切面/自调用失效）、循环依赖示例（三级缓存/半初始化对象）、三者结合的代理示例；含代码、预期输出与逐行解释 |
| v6 | 2026-12-13 | 新增 Q19 具体例子：Bean 生命周期 15 步完整示例（BFPP/BPP/Aware/@PostConstruct/init-method/SmartInitializingSingleton/销毁回调）、最小 Starter 自动配置示例（`.imports`、`@AutoConfiguration`、条件退让、属性绑定、ApplicationContextRunner 测试）；含预期输出与源码阶段映射 |
