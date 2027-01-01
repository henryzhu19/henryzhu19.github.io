---
title: "微服务与 Spring Cloud 实战指南"
date: 2026-12-15T21:51:21+08:00
lastmod: 2026-12-15T21:51:21+08:00
draft: false
categories: ["Spring"]
tags: ["Spring Cloud", "微服务"]
order: 2
ShowToc: false
---
文档编号：v1
更新日期：2026-12-13
基线版本：Spring Boot 4.0.x / 4.1.x + Spring Cloud 2025.1.x（Oakwood，示例使用 2025.1.4），Gateway 5.0.x
文档定位：微服务与 Spring Cloud 入门 + 组件选型 + 可运行代码骨架 + 常见坑与面试速答。

> 说明：本工作区只有 Spring Boot 源码，没有 Spring Cloud 源码。本文示例依据 Spring Cloud 官方文档与发布说明整理，
> 所有坐标、配置前缀以所用版本为准；版本兼容关系请查附录中的官方兼容矩阵。
> 默认示例语言为 Java 17+，使用 Maven；如果你使用 Boot 3.5.x，请把 Spring Cloud 换成 2025.0.x（Northfields），
> Gateway 5.0 的 starter 名称与配置前缀差异见 [2.2 节](#s2-2)。

## 目录

- [1. 微服务与 Spring Cloud 的定位](#s1)
- [2. 版本、组件选型与 2025.1 变化](#s2)
- [3. 示例系统架构](#s3)
- [4. 工程骨架与 Maven BOM](#s4)
- [5. 服务注册与发现：Eureka](#s5)
- [6. 配置中心：Config + RefreshScope + Bus](#s6)
- [7. 服务调用与负载均衡：LoadBalancer / RestClient / OpenFeign](#s7)
- [8. API 网关：Spring Cloud Gateway 5](#s8)
- [9. 熔断与限流：Spring Cloud CircuitBreaker + Resilience4j](#s9)
- [10. 分布式追踪与可观测性](#s10)
- [11. 消息驱动：Spring Cloud Stream 与事件一致性](#s11)
- [12. 安全：OAuth2 / OIDC 与网关鉴权](#s12)
- [13. 分布式事务的边界与方案](#s13)
- [14. 贯穿示例：一次下单请求](#s14)
- [15. 配置速查表](#s15)
- [16. 常见坑与最佳实践](#s16)
- [17. 面试速答](#s17)
- [18. 参考资料](#s18)
- [版本记录](#changelog)

---

<a id="s1"></a>
## 1. 微服务与 Spring Cloud 的定位

**先区分三个概念**：

- **Spring Boot**：单个应用的脚手架，解决「一个服务怎么快速开发、打包、运行、配置、监控」。
- **Spring Cloud**：一套分布式系统工具集 + 版本发布列车（BOM），解决「多个服务之间怎么发现、通信、治理、配置、追踪」。
- **微服务架构**：一种组织与部署方式（服务按业务能力拆分、独立部署、独立数据），不是某个框架。Spring Cloud 只是实现微服务的一种工具箱。

**微服务带来的新问题，以及 Spring Cloud 对应组件**：

| 问题 | 典型方案 | Spring Cloud 组件 |
| --- | --- | --- |
| 服务实例地址会变 | 注册中心 + 客户端发现 | Eureka / Consul / Zookeeper / Kubernetes Service |
| 多环境配置、动态调整 | 配置中心 | Spring Cloud Config + Bus |
| 一个服务调用另一个服务 | 声明式 HTTP 客户端 | OpenFeign、RestClient + `@LoadBalanced` |
| 多实例如何分摊流量 | 客户端负载均衡 | Spring Cloud LoadBalancer |
| 外部请求统一入口 | API 网关 | Spring Cloud Gateway Server WebFlux / MVC |
| 下游变慢拖垮上游 | 熔断、限流、超时、重试、隔离 | Spring Cloud CircuitBreaker + Resilience4j |
| 分布式请求排障 | 链路追踪 + 指标 | Micrometer Tracing + Zipkin / OTel |
| 服务间异步解耦 | 消息中间件 | Spring Cloud Stream + Bus |
| 分布式一致性 | 最终一致、补偿 | 不是 Spring Cloud 核心；Outbox/Saga/TCC/Seata |

**已经过时、面试时不要当作新方案说的东西**：

| 旧方案 | 当前状态 |
| --- | --- |
| Netflix Ribbon | 已移除，改用 Spring Cloud LoadBalancer |
| Netflix Hystrix | 已移除，改用 Spring Cloud CircuitBreaker + Resilience4j / Sentinel |
| Netflix Zuul 1 | 不再演进，改用 Spring Cloud Gateway |
| Spring Cloud Sleuth | 已停止，改用 Micrometer Tracing（Brave / OpenTelemetry） |
| `bootstrap.yml` 引导配置中心 | Boot 2.4+ 推荐 `spring.config.import=configserver:`；新项目不需要 bootstrap |
| `spring-cloud-starter-parent` | Cloud 2025.1 已移除，统一用 `spring-cloud-dependencies` BOM import |

---

<a id="s2"></a>
## 2. 版本、组件选型与 2025.1 变化

### 2.1 Spring Boot 与 Spring Cloud 版本对应

Spring Cloud 采用 **Release Train（发布列车）** 命名：一个 BOM 锁定多个子项目的版本，例如 `spring-cloud-dependencies:2025.1.4`。子项目版本不能随便单独升级。

| Spring Cloud 发布列车 | 代号 | 适配的 Spring Boot | 备注 |
| --- | --- | --- | --- |
| 2025.1.x | Oakwood | 4.0.x / 4.1.x（2025.1.2 起支持 4.1） | 当前主线；Spring Cloud Gateway 5.0 |
| 2025.0.x | Northfields | 3.5.x | Boot 3.5 项目使用 |
| 2024.0.x | Moorgate | 3.4.x | 维护老项目 |
| 2023.0.x | Leyton | 3.2.x / 3.3.x | 更早的 3.x |

> 截至 2026-12，2025.1.4 基于 Spring Boot 4.0.9 构建并支持 4.1.2。选择版本时请直接查官方
> [Supported Versions](https://github.com/spring-cloud/spring-cloud-release/wiki/Supported-Versions)，不要凭记忆搭配。
> Java 基线：Spring Boot 4 / Spring Framework 7 最低 Java 17+（生产建议 21/25）。

<a id="s2-2"></a>
### 2.2 Spring Cloud 2025.1 / Gateway 5.0 的关键变化

1. **Gateway 拆分为 WebFlux / WebMVC 双栈，starter 改名**：
   - 新 WebFlux：`org.springframework.cloud:spring-cloud-starter-gateway-server-webflux`
   - 新 WebMVC：`org.springframework.cloud:spring-cloud-starter-gateway-server-webmvc`
   - 旧 `spring-cloud-starter-gateway` 已过时，不要继续用。
2. **Gateway 配置前缀变化**：
   - 旧：`spring.cloud.gateway.routes`
   - 新 WebFlux：`spring.cloud.gateway.server.webflux.routes`
   - 新 WebMVC：`spring.cloud.gateway.server.webmvc.routes`
   - 升级后先用 `/actuator/gateway/routes` 确认路由真的加载了。
3. **BOM 导入方式**：`spring-cloud-starter-parent` 已移除，统一用 `spring-cloud-dependencies`（`pom` + `import`）。
4. **底层升级**：Spring Framework 7、Boot 4、Jakarta EE 11；老项目的 `javax.*`、Boot 3 之前的 starter 名称都需要检查。
5. **Discovery / 配置导入**：`spring.config.import` 是标准方式；`@RefreshScope`、Actuator、Bus 的用法保持同一思路，但端点/属性以当前版本为准。

### 2.3 组件选型建议（2026 基线）

| 能力 | 推荐（Spring 生态） | 替代 / 说明 |
| --- | --- | --- |
| 注册中心 | Eureka（AP、简单） | Consul（带 KV/健康检查）、Nacos（Alibaba）、Kubernetes（用 K8s Service/DNS，无需额外注册中心） |
| 配置中心 | Spring Cloud Config | Nacos Config、Consul KV、Kubernetes ConfigMap/Secret、Vault |
| 负载均衡 | Spring Cloud LoadBalancer | 客户端负载均衡，默认轮询；可自定义策略 |
| 服务调用 | OpenFeign 或 RestClient + `@LoadBalanced` | 已有 HTTP 接口契约用 Feign；新代码也可用 RestClient 更轻量 |
| 网关 | Gateway Server WebFlux（响应式） | Gateway Server WebMVC（阻塞栈）；K8s 场景可配合 Ingress |
| 熔断限流 | Spring Cloud CircuitBreaker + Resilience4j | Sentinel（Alibaba）、Resilience4j 原生模块 |
| 链路追踪 | Micrometer Tracing + Brave/OTel + Zipkin | 日志 correlation、Prometheus 指标 |
| 消息 | Spring Cloud Stream（Kafka/Rabbit） | 直接使用 Spring for Apache Kafka 也可以 |
| 配置广播 | Spring Cloud Bus（Kafka/Rabbit） | 也可自建配置刷新通知 |

---

<a id="s3"></a>
## 3. 示例系统架构

下面这套「下单系统」贯穿全文示例：

```mermaid
flowchart LR
    C["客户端 / 前端"] --> GW["api-gateway :8080<br/>Spring Cloud Gateway 5"]
    GW -->|"lb://order-service"| O["order-service :8081<br/>下单服务"]
    GW -->|"lb://inventory-service (可选)"| I["inventory-service :8082<br/>库存服务"]
    O -->|"OpenFeign / LoadBalancer"| I
    O --> DB1[("MySQL: order_db")]
    I --> DB2[("MySQL: inventory_db")]
    O -->|"StreamBridge"| MQ[("Kafka: order-created")]
    MQ --> I
    O -.-> EU["eureka-server :8761"]
    I -.-> EU
    GW -.-> EU
    O -.-> CFG["config-server :8888"]
    I -.-> CFG
    GW -.-> CFG
    O -.-> ZIP["Zipkin :9411"]
    I -.-> ZIP
    GW -.-> ZIP
```

| 模块 | 端口 | 职责 |
| --- | --- | --- |
| eureka-server | 8761 | 服务注册与发现 |
| config-server | 8888 | 从 Git / 本地文件提供集中配置 |
| api-gateway | 8080 | 统一入口、路由、鉴权、限流、熔断回退 |
| order-service | 8081 | 下单：校验库存、落订单、发领域事件 |
| inventory-service | 8082 | 库存查询、预占/扣减（幂等） |
| MySQL | 3306 | 每个服务独立数据库（database per service） |
| Kafka / RabbitMQ | 9092 / 5672 | 异步事件、Bus 广播 |
| Redis | 6379 | Gateway 限流（`RequestRateLimiter`） |
| Zipkin | 9411 | 链路追踪收集与查询 |

**请求主干**：

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant G as Gateway
    participant O as order-service
    participant D as order_db
    participant F as Feign + LoadBalancer
    participant I as inventory-service
    C->>G: POST /api/orders
    G->>G: 路由匹配 / 鉴权 / 限流
    G->>O: POST /orders（StripPrefix=1）
    O->>O: @Transactional 开启本地事务
    O->>F: inventoryClient.stock(sku)
    F->>I: GET /inventory/{sku}（轮询实例）
    I-->>F: StockInfo
    F-->>O: StockInfo（失败则 fallback）
    O->>D: insert order
    O->>O: 提交事务 + 发送 order-created 事件
    O-->>G: Order 响应
    G-->>C: 200 OK
```

> 注意：上面的「提交事务 + 发送事件」在真实系统里需要 Outbox 等一致性方案，见第 11、13 节；这里先展示调用主干。

---

<a id="s4"></a>
## 4. 工程骨架与 Maven BOM

### 4.1 父 POM（多模块）

```xml
<parent>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-parent</artifactId>
    <version>4.0.9</version> <!-- 或 4.1.x；需与 Cloud 2025.1.x 匹配 -->
    <relativePath/>
</parent>

<properties>
    <java.version>17</java.version>
    <spring-cloud.version>2025.1.4</spring-cloud.version>
</properties>

<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>org.springframework.cloud</groupId>
            <artifactId>spring-cloud-dependencies</artifactId>
            <version>${spring-cloud.version}</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>
```

> 如果你的项目是 Boot 3.5.x，把 `spring-cloud.version` 改为 `2025.0.x`；不要用 Boot 4 配 Cloud 2025.0，也不要用 Boot 3.5 配 Cloud 2025.1。

### 4.2 目录结构（示例）

```text
cloud-demo/
├── pom.xml                  # 父 POM：Boot parent + Cloud BOM
├── eureka-server/
├── config-server/
├── api-gateway/
├── order-service/
├── inventory-service/
└── config-repo/             # 给 config-server 用的本地配置仓库（示例）
    ├── application.yml
    ├── order-service.yml
    ├── order-service-dev.yml
    └── inventory-service.yml
```

---

<a id="s5"></a>
## 5. 服务注册与发现：Eureka

### 5.1 Eureka Server

依赖：

```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-netflix-eureka-server</artifactId>
</dependency>
```

启动类：

```java
@SpringBootApplication
@EnableEurekaServer
public class EurekaServerApplication {
    public static void main(String[] args) {
        SpringApplication.run(EurekaServerApplication.class, args);
    }
}
```

`application.yml`：

```yaml
server:
  port: 8761
spring:
  application:
    name: eureka-server
eureka:
  client:
    register-with-eureka: false     # 单机 Server 不向自己注册
    fetch-registry: false
  server:
    enable-self-preservation: true  # 生产默认开启；开发想快速剔除可关掉
```

启动后访问 `http://localhost:8761` 查看注册的应用实例。

### 5.2 Eureka Client（order-service / inventory-service）

依赖：

```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-netflix-eureka-client</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-loadbalancer</artifactId>
</dependency>
```

`application.yml`：

```yaml
spring:
  application:
    name: order-service
eureka:
  client:
    service-url:
      defaultZone: http://localhost:8761/eureka/
    register-with-eureka: true
    fetch-registry: true
  instance:
    prefer-ip-address: true
    lease-renewal-interval-in-seconds: 30     # 心跳间隔
    lease-expiration-duration-in-seconds: 90  # 过期时间
```

现代 Spring Cloud 中 Eureka Client 会由自动配置启用，通常不需要手写 `@EnableDiscoveryClient`；显式加上也无害。

### 5.3 工作原理与 CAP

```mermaid
sequenceDiagram
    autonumber
    participant S as order-service 实例
    participant E as Eureka Server
    participant C as 调用方（Gateway/Other）
    S->>E: Register（服务名、IP:Port、元数据）
    loop 每 30s
        S->>E: Renew（续约/心跳）
    end
    C->>E: Fetch Registry（拉取注册表，本地缓存）
    C->>C: 本地负载均衡选实例（LoadBalancer）
    Note over E: 超过 90s 未续约 → 剔除（默认配置下）
    Note over E: 网络分区时自保护：不再剔除实例，宁可保留旧列表
```

要点：

- **Eureka 是 AP 系统**：注册中心可用性优先，客户端本地缓存注册表；分区时可能拿到过期实例。Consul（Raft）/ ZooKeeper 更偏 CP；Kubernetes 直接用 Service/DNS + kube-proxy，不需要独立注册中心。
- **自保护（self-preservation）**：短时间内大量实例续约失败时，Eureka 倾向于认为网络问题而不是服务全挂，停止剔除；开发环境可关闭以减少「下线实例还显示」的困惑。
- **注册延迟**：新实例启动后不是立刻可见（注册 + 客户端拉取缓存），网关/调用方还有本地缓存；上线观察窗口要给够。
- **认证与 TLS**：生产环境给 Eureka 加认证（Spring Security + Basic/Token）、内网隔离和 HTTPS；不要裸露在公网。

---

<a id="s6"></a>
## 6. 配置中心：Config + RefreshScope + Bus

### 6.1 Config Server

依赖：

```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-config-server</artifactId>
</dependency>
```

启动类加 `@EnableConfigServer`：

```java
@SpringBootApplication
@EnableConfigServer
public class ConfigServerApplication {
    public static void main(String[] args) {
        SpringApplication.run(ConfigServerApplication.class, args);
    }
}
```

`application.yml`（Git 后端）：

```yaml
server:
  port: 8888
spring:
  application:
    name: config-server
  cloud:
    config:
      server:
        git:
          uri: https://github.com/acme/config-repo.git
          default-label: main
          search-paths: '{application}'
```

配置仓库文件示例（`config-repo/order-service.yml`）：

```yaml
order:
  timeout-ms: 3000
  greeting: "Hello from config-server"
```

**访问规则**（经典 URL 形式）：

```text
GET /order-service/default
GET /order-service/dev
GET /order-service/dev/main
```

文件名规则：`order-service.yml` 所有环境生效；`order-service-dev.yml` 仅 `dev` profile 生效。

> 生产建议：Git 分支/标签对应环境；敏感信息不要明文放 Git，使用 `{cipher}` 加密值或 Vault/K8s Secret。

### 6.2 Config Client：用 `spring.config.import` 接入

依赖：

```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-config</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
```

`order-service` 的 `application.yml`：

```yaml
spring:
  application:
    name: order-service
  profiles:
    active: dev
  config:
    import: optional:configserver:http://localhost:8888
# 可选：配置中心不可用时的策略
# spring.cloud.config.fail-fast: true
```

说明：

- Boot 2.4+/3.x/4.x 推荐 `spring.config.import=configserver:...`，不再需要 `bootstrap.yml` 和 `spring-cloud-starter-bootstrap`。
- `optional:` 前缀表示配置中心不可达时继续启动；生产要谨慎，可能带着不完整配置启动。
- 也可以用 `spring.cloud.config.uri` 指定地址，然后 `spring.config.import=configserver:`；显式 URL 更直观。
- 配置加载结果是 Environment 中的 PropertySource，排在本地 `application.yml` 之上（详见 Spring Boot 配置优先级）。

### 6.3 动态刷新：`@RefreshScope` + Actuator

```java
@RestController
@RefreshScope
public class ConfigDemoController {

    @Value("${order.timeout-ms:3000}")
    private long timeoutMs;

    @GetMapping("/config")
    public Map<String, Object> config() {
        return Map.of("timeoutMs", timeoutMs);
    }
}
```

暴露并调用刷新端点：

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,refresh
```

```bash
curl -X POST http://localhost:8081/actuator/refresh
```

注意：

- 只有被 `@RefreshScope` 标记的 Bean 才会在刷新时销毁并重新创建；普通单例里的 `@Value` 不会自动变化。
- 静态变量、已初始化的线程池、连接池、缓存等不会因为刷新自动重建，需要专门的刷新逻辑。
- `@ConfigurationProperties` 的不可变对象要动态更新也需要 `@RefreshScope` 包裹该属性 Bean。

### 6.4 多实例广播：Spring Cloud Bus

单机 `/actuator/refresh` 只能刷新一个实例；集群里要广播：

```xml
<!-- 示例：Kafka 作为 Bus 传输；也可用 spring-cloud-starter-bus-amqp -->
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-bus-kafka</artifactId>
</dependency>
```

Config Server 和所有 Config Client 都引入 Bus + Actuator，并暴露端点：

```yaml
management:
  endpoints:
    web:
      exposure:
        include: health,info,refresh,busrefresh
```

修改 Git 配置后，向任一节点发送：

```bash
curl -X POST http://localhost:8081/actuator/busrefresh
```

或者向 Config Server 发 `POST /actuator/busrefresh`（取决于 Bus 配置和版本），Bus 通过 Kafka/RabbitMQ 广播刷新事件，各节点重新拉取配置并刷新 `@RefreshScope` Bean。

```mermaid
sequenceDiagram
    autonumber
    participant Git as Git 仓库
    participant Ops as 运维 / Webhook
    participant Bus as Kafka / RabbitMQ
    participant S1 as order-service 实例 A
    participant S2 as order-service 实例 B
    Git->>Ops: 配置提交
    Ops->>S1: POST /actuator/busrefresh
    S1->>Bus: 发布 RefreshRemoteApplicationEvent
    Bus-->>S2: 广播事件
    S1->>S1: 重新拉取配置 + 刷新 @RefreshScope
    S2->>S2: 重新拉取配置 + 刷新 @RefreshScope
```

> 老版本资料里的 `/actuator/bus-refresh` 是旧端点命名；以当前版本的 `busrefresh` 为准。端点未暴露会返回 404。

---

<a id="s7"></a>
## 7. 服务调用与负载均衡：LoadBalancer / RestClient / OpenFeign

### 7.1 Spring Cloud LoadBalancer

- Ribbon 已移除；Spring Cloud LoadBalancer 是客户端负载均衡默认实现。
- 服务名调用（`http://inventory-service/...` 或 Feign `name = "inventory-service"`）通过 `DiscoveryClient` 拿到实例列表，由 LoadBalancer 选一个。
- 默认策略：轮询（RoundRobin）；也提供随机等；可以按区域/可用区偏好（zone preference）。
- 需要显式依赖 `spring-cloud-starter-loadbalancer`（很多 starter 会传递引入，但显式声明更清晰）。

### 7.2 `RestClient` + `@LoadBalanced`（Spring 6+ 推荐的新式写法）

注册一个带负载均衡能力的 `RestClient.Builder`：

```java
@Configuration
public class RestClientConfig {

    @Bean
    @LoadBalanced
    RestClient.Builder loadBalancedRestClientBuilder() {
        return RestClient.builder();
    }
}
```

使用：

```java
@Service
public class StockQueryService {

    private final RestClient restClient;

    public StockQueryService(@LoadBalanced RestClient.Builder builder) {
        this.restClient = builder.build();
    }

    public StockInfo query(String sku) {
        return restClient.get()
                .uri("http://inventory-service/inventory/{sku}", sku)
                .retrieve()
                .body(StockInfo.class);
    }
}
```

`http://inventory-service/...` 里的主机名不是 DNS 域名，而是 **服务名**，由 LoadBalancer 拦截并替换为实际实例地址。

### 7.3 OpenFeign

依赖：

```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-openfeign</artifactId>
</dependency>
```

启动类：

```java
@SpringBootApplication
@EnableFeignClients
public class OrderServiceApplication { ... }
```

客户端接口：

```java
@FeignClient(name = "inventory-service", fallback = InventoryClientFallback.class)
public interface InventoryClient {

    @GetMapping("/inventory/{sku}")
    StockInfo stock(@PathVariable("sku") String sku);
}
```

`StockInfo`、`InventoryClientFallback`（必须是 Spring Bean）：

```java
public record StockInfo(String sku, int available) { }

@Component
public class InventoryClientFallback implements InventoryClient {
    @Override
    public StockInfo stock(String sku) {
        return new StockInfo(sku, 0);   // 降级返回，生产要带标记/日志
    }
}
```

超时与熔断配置：

```yaml
spring:
  cloud:
    openfeign:
      circuitbreaker:
        enabled: true       # 让 Feign 走 Spring Cloud CircuitBreaker
      client:
        config:
          default:
            connectTimeout: 1000   # 连接超时（毫秒）
            readTimeout: 2000      # 读取超时（毫秒）
            loggerLevel: basic
          inventory-service:
            readTimeout: 1500
```

说明：

- `connectTimeout` / `readTimeout` 是 OpenFeign 的毫秒配置；不配置时使用 Feign 默认值（读超时较长），生产必须显式设置。
- Feign 的 fallback 只有在开启 CircuitBreaker 且 classpath 有实现（Resilience4j）时才生效。
- Feign 默认不重试（`Retryer.NEVER_RETRY`）；如果配置重试，务必只对**幂等**请求重试，并控制退避与最大次数，避免重试风暴。
- Feign + LoadBalancer：`@FeignClient(name="inventory-service")` 走服务发现与客户端负载均衡；也可用 `url` 直连（绕过注册中心）。
- 对比：OpenFeign 声明式、代码少；RestClient 更轻、更贴近 Spring 6 原生 API，适合新项目/简单接口。

---

<a id="s8"></a>
## 8. API 网关：Spring Cloud Gateway 5

### 8.1 选型：WebFlux 还是 WebMVC？

| 模式 | Starter | 配置前缀 | 适用 |
| --- | --- | --- | --- |
| Gateway Server WebFlux | `spring-cloud-starter-gateway-server-webflux` | `spring.cloud.gateway.server.webflux` | 响应式、高并发、新项目；底层 Reactor Netty |
| Gateway Server WebMVC | `spring-cloud-starter-gateway-server-webmvc` | `spring.cloud.gateway.server.webmvc` | 团队现有阻塞栈/不想引入 WebFlux；Servlet 容器 |

> 两者不要混用；旧 `spring-cloud-starter-gateway` 在 5.x 已过时。网关与普通 MVC 服务不同，WebFlux 模式下**不要引入阻塞式 Web 栈**。

### 8.2 依赖

```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-gateway-server-webflux</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-netflix-eureka-client</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-loadbalancer</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-circuitbreaker-reactor-resilience4j</artifactId>
</dependency>
<!-- RequestRateLimiter 需要 Redis 响应式 -->
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-data-redis-reactive</artifactId>
</dependency>
```

### 8.3 路由配置（5.x 前缀）

```yaml
server:
  port: 8080
spring:
  application:
    name: api-gateway
  data:
    redis:
      host: localhost
      port: 6379
  cloud:
    gateway:
      server:
        webflux:
          routes:
            - id: order-service
              uri: lb://order-service
              predicates:
                - Path=/api/orders/**
              filters:
                - StripPrefix=1
                - AddRequestHeader=X-Gateway, api-gateway
                - name: CircuitBreaker
                  args:
                    name: orderService
                    fallbackUri: forward:/fallback/order
            - id: inventory-service
              uri: lb://inventory-service
              predicates:
                - Path=/api/inventory/**
              filters:
                - StripPrefix=1
                - name: RequestRateLimiter
                  args:
                    key-resolver: "#{@userKeyResolver}"
                    redis-rate-limiter.replenishRate: 10
                    redis-rate-limiter.burstCapacity: 20
                    redis-rate-limiter.requestedTokens: 1
          default-filters:
            - AddResponseHeader=X-Gateway, api-gateway
```

配置解释：

- `uri: lb://order-service`：`lb` 表示走 LoadBalancer，按服务名从注册中心找实例；没有 LoadBalancer/Discovery 会报错。
- `Path=/api/orders/**` + `StripPrefix=1`：`/api/orders/1` → 去掉 `/api` → `/orders/1` 转给 order-service。
- `CircuitBreaker` 过滤器：把转发包进断路器；打开时 `forward:/fallback/order` 转到网关本地的降级接口。
- `RequestRateLimiter`：基于 Redis 令牌桶；需要 `KeyResolver` Bean（区分限流维度，例如用户/租户）。
- `default-filters`：对所有路由生效；全局过滤器还可以用 `GlobalFilter` 实现。

### 8.4 降级接口与限流 KeyResolver

```java
@RestController
public class FallbackController {

    @GetMapping("/fallback/order")
    public Map<String, Object> orderFallback() {
        return Map.of("code", 503, "message", "order-service unavailable, please retry later");
    }
}

@Configuration
public class RateLimitConfig {

    @Bean
    public KeyResolver userKeyResolver() {
        // 示例：按 userId 查询参数限流；生产可按登录用户/租户/API Key
        return exchange -> Mono.just(
                Optional.ofNullable(exchange.getRequest().getQueryParams().getFirst("userId"))
                        .orElse("anonymous"));
    }
}
```

### 8.5 自定义 GlobalFilter（统一鉴权 / 请求头处理）

```java
@Component
public class ApiKeyGlobalFilter implements GlobalFilter, Ordered {

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String path = exchange.getRequest().getPath().value();
        if (path.startsWith("/api/") && !exchange.getRequest().getHeaders().containsKey("X-API-KEY")) {
            exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
            return exchange.getResponse().setComplete();
        }
        return chain.filter(exchange);
    }

    @Override
    public int getOrder() {
        return -100;  // 越早执行
    }
}
```

生产鉴权应使用 Spring Security（OAuth2 Resource Server / JWT 校验，见第 12 节），上面的 API Key 只是演示过滤器写法。

### 8.6 网关实践要点

- **不要在网关过滤器里做阻塞操作**：WebFlux 模式下调用阻塞的 RestTemplate、JDBC、同步 Redis 会卡住事件循环；用 WebClient / 响应式 Redis / 异步客户端。
- **CORS 只在网关统一处理**，下游服务不要重复加 `Access-Control-Allow-Origin`，否则浏览器会拒绝重复头。
- **路由刷新**：配置中心 + `@RefreshScope` 可以让 Gateway 路由动态刷新；修改后先看 `/actuator/gateway/routes`。
- **超时分层**：网关 HTTP 客户端超时、CircuitBreaker TimeLimiter、下游 Feign 超时、数据库超时要成套设置，避免上游先超时、下游还在干活。
- **网关不是唯一安全边界**：内部服务仍要校验身份/权限，不能信任网关透传的请求头。

---

<a id="s9"></a>
## 9. 熔断与限流：Spring Cloud CircuitBreaker + Resilience4j

### 9.1 为什么需要

下游变慢/挂掉时，如果不隔离，调用方线程/连接会被耗尽，故障沿调用链扩散（级联故障）。常见手段：

- **超时**：不无限等；
- **熔断（Circuit Breaker）**：错误率/慢调用率超过阈值后快速失败，给下游恢复时间；
- **限流（Rate Limiter）**：控制请求速率；
- **舱壁（Bulkhead）**：隔离线程池/信号量；
- **重试（Retry）**：只对瞬时错误、幂等操作，带退避与上限；
- **降级（Fallback）**：返回可接受的兜底值或缓存。

### 9.2 断路器状态机

```mermaid
stateDiagram-v2
    [*] --> CLOSED
    CLOSED --> OPEN: 滑动窗口内失败率/慢调用率超过阈值
    OPEN --> HALF_OPEN: 等待 waitDurationInOpenState
    HALF_OPEN --> CLOSED: 允许的试探调用成功率达到阈值
    HALF_OPEN --> OPEN: 试探调用失败率达到阈值
```

- `CLOSED`：正常放行，统计失败/慢调用。
- `OPEN`：快速失败（直接走 fallback/抛异常），不调用下游。
- `HALF_OPEN`：放行少量请求试探；成功则恢复，失败则重新打开。

### 9.3 依赖与 Feign 降级

```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-circuitbreaker-resilience4j</artifactId>
</dependency>
```

配合 OpenFeign：`spring.cloud.openfeign.circuitbreaker.enabled=true` + `@FeignClient(..., fallback = ...)`（见 7.3）。

### 9.4 编程式 API：`CircuitBreakerFactory`

```java
@Service
public class InventoryFacade {

    private final InventoryClient inventoryClient;
    private final CircuitBreakerFactory<?, ?> circuitBreakerFactory;

    public InventoryFacade(InventoryClient inventoryClient,
                           CircuitBreakerFactory<?, ?> circuitBreakerFactory) {
        this.inventoryClient = inventoryClient;
        this.circuitBreakerFactory = circuitBreakerFactory;
    }

    public StockInfo stock(String sku) {
        return circuitBreakerFactory.create("inventory").run(
                () -> inventoryClient.stock(sku),
                throwable -> StockInfo.fallback(sku));   // 降级逻辑
    }
}
```

自定义熔断参数（Resilience4j）：

```java
@Configuration
public class ResilienceConfig {

    @Bean
    public Customizer<Resilience4JCircuitBreakerFactory> defaultCircuitBreakerCustomizer() {
        return factory -> factory.configureDefault(id -> new Resilience4JConfigBuilder(id)
                .circuitBreakerConfig(CircuitBreakerConfig.custom()
                        .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                        .slidingWindowSize(10)
                        .minimumNumberOfCalls(5)
                        .failureRateThreshold(50)                       // 失败率 >= 50% 打开
                        .slowCallDurationThreshold(Duration.ofSeconds(2))
                        .slowCallRateThreshold(80)
                        .waitDurationInOpenState(Duration.ofSeconds(10)) // 打开 10 秒后进入半开
                        .permittedNumberOfCallsInHalfOpenState(3)
                        .build())
                .timeLimiterConfig(TimeLimiterConfig.custom()
                        .timeoutDuration(Duration.ofSeconds(3))          // 调用超时
                        .build())
                .build());
    }
}
```

关键参数：

| 参数 | 含义 |
| --- | --- |
| `slidingWindowSize` / `slidingWindowType` | 统计窗口大小与类型（次数/时间） |
| `minimumNumberOfCalls` | 窗口内至少多少次调用才开始计算失败率 |
| `failureRateThreshold` | 失败率阈值（%） |
| `slowCallDurationThreshold` / `slowCallRateThreshold` | 慢调用判定与慢调用率阈值 |
| `waitDurationInOpenState` | OPEN 状态等待时间 |
| `permittedNumberOfCallsInHalfOpenState` | 半开状态允许的试探请求数 |
| `timeoutDuration`（TimeLimiter） | 外层超时时间 |

### 9.5 超时与重试的成套配置

一次调用经过：Gateway → LoadBalancer/Feign → CircuitBreaker → HTTP 客户端 → 下游。

- 下游 HTTP 客户端的 `connectTimeout/readTimeout` 要小于断路器的 `timeoutDuration`（或合理错开），否则断路器超时先触发，HTTP 请求还在后台占资源。
- 重试只针对幂等请求、瞬时错误（连接超时/5xx 特定码），必须有上限与退避（避免「重试风暴」）。
- fallback 要轻量，不能调用同一个故障依赖；返回结果要带降级标记，便于监控。
- 熔断/限流指标暴露到 Actuator/Micrometer，结合告警。

---

<a id="s10"></a>
## 10. 分布式追踪与可观测性

### 10.1 依赖（Micrometer Tracing + Brave + Zipkin）

Boot 4 已经提供 Zipkin starter（内部组合 `spring-boot-micrometer-tracing-brave` 与 `spring-boot-zipkin`）：

```xml
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-actuator</artifactId>
</dependency>
<dependency>
    <groupId>org.springframework.boot</groupId>
    <artifactId>spring-boot-starter-zipkin</artifactId>
</dependency>
```

> Boot 3.x 的写法是 `micrometer-tracing-bridge-brave` + `zipkin-reporter-brave`，且上报属性为 `management.zipkin.tracing.endpoint`；
> Boot 4 改为 starter + `management.tracing.export.zipkin.endpoint`（见本仓库
> [ZipkinProperties.java:18](../module/spring-boot-zipkin/src/main/java/org/springframework/boot/zipkin/autoconfigure/ZipkinProperties.java#L18)）。
> 也可以换用 `micrometer-tracing-bridge-otel` 对接 OpenTelemetry/OTLP 后端。

`application.yml`（Boot 4）：

```yaml
management:
  tracing:
    sampling:
      probability: 1.0            # 开发 100%；生产建议 0.05~0.2，高流量要采样
    export:
      zipkin:
        endpoint: http://localhost:9411/api/v2/spans
  endpoints:
    web:
      exposure:
        include: health,info,metrics,prometheus
```

启动 Zipkin（本地验证）：

```bash
docker run -d --name zipkin -p 9411:9411 openzipkin/zipkin
```

### 10.2 自动传播

- Gateway WebFlux、RestClient、OpenFeign、LoadBalancer、Reactor 都由 Micrometer Observation/Tracing 集成，自动创建 Span 并通过 `traceparent` / B3 头在服务间传播。
- 日志默认会带 `traceId`、`spanId`（Boot 3.2+ 的结构化日志/日志关联），排查时用 traceId 串联多个服务。
- 业务代码可以注入 `Tracer` 手动打业务 Span；异步/消息场景要确保上下文传递（Kafka headers / Reactor Context）。
- Spring Cloud Sleuth 已停止；新项目不要再用。

```text
2026-12-13T10:00:00.123Z  INFO [order-service,6f1c2d3e4a5b6c7d,9a8b7c6d5e4f3a2b,true] ...
                                                      traceId          spanId
```

---

<a id="s11"></a>
## 11. 消息驱动：Spring Cloud Stream 与事件一致性

### 11.1 Stream 生产者/消费者（Kafka）

依赖：

```xml
<dependency>
    <groupId>org.springframework.cloud</groupId>
    <artifactId>spring-cloud-starter-stream-kafka</artifactId>
</dependency>
```

`application.yml`：

```yaml
spring:
  cloud:
    stream:
      bindings:
        orderCreated-out-0:
          destination: order-created
          content-type: application/json
        inventoryReservation-in-0:
          destination: order-created
          group: inventory-service
          content-type: application/json
      kafka:
        binder:
          brokers: localhost:9092
```

生产者（用 `StreamBridge` 动态发送，避免只能通过 Supplier 周期发送）：

```java
@Service
public class OrderEventPublisher {

    private final StreamBridge streamBridge;

    public OrderEventPublisher(StreamBridge streamBridge) {
        this.streamBridge = streamBridge;
    }

    public void publishOrderCreated(OrderCreated event) {
        streamBridge.send("orderCreated-out-0", event);
    }
}
```

消费者（函数式模型）：

```java
@Configuration
public class InventoryStreamConfig {

    @Bean
    public Consumer<OrderCreated> inventoryReservation() {
        return event -> {
            // 幂等消费：以 eventId 去重；本地事务内扣减库存
        };
    }
}
```

要点：

- 绑定名 `<functionName>-in-0` / `<functionName>-out-0`；函数式模型下不需要 `@EnableBinding` / `@StreamListener`（旧写法）。
- **幂等**：消息中间件通常是 at-least-once，消费端必须用业务唯一键/事件 ID 去重。
- **死信队列/重试**：配置 `maxAttempts`、DLQ；毒消息要能隔离并告警。
- **顺序**：按 key 分区保序（例如以 orderId 作为 key）；跨分区不保证顺序。
- **数据库与消息一致性**：不要「先写库再发消息」裸奔；使用本地事务 + Outbox 表 + 异步投递，或事务消息/CDC（如 Debezium）。

### 11.2 Spring Cloud Bus 和 Stream 的区别

| | Spring Cloud Stream | Spring Cloud Bus |
| --- | --- | --- |
| 目的 | 业务消息流（producer/consumer 绑定） | 框架级广播（配置刷新、管理事件） |
| 传输 | Kafka / RabbitMQ 等 binder | Kafka / RabbitMQ |
| 使用 | 业务事件 | `busrefresh` 等控制消息 |

---

<a id="s12"></a>
## 12. 安全：OAuth2 / OIDC 与网关鉴权

微服务安全的核心不是「加个 JWT 就完了」，而是**身份认证 + 授权 + 零信任**：

- **认证**：用户登录用 OAuth2/OIDC（Spring Authorization Server、Keycloak、企业 IdP）；服务间调用可用 OAuth2 Client Credentials 或 mTLS。
- **网关**：校验外部请求的 JWT（issuer/audience/scope），拒绝非法请求；不要把内部管理接口暴露到公网。
- **资源服务器**：每个服务都要校验 token（不要只靠网关），并做方法级授权（`@PreAuthorize`）。
- **Token 中继**：网关使用 `TokenRelay` 过滤器把用户 token 传给下游（OAuth2 Client 场景）；或由网关做 token exchange。

网关作为 JWT Resource Server 的最小配置（依赖 `spring-boot-starter-oauth2-resource-server`）：

```yaml
spring:
  security:
    oauth2:
      resourceserver:
        jwt:
          issuer-uri: http://localhost:9000   # Spring Authorization Server / Keycloak
```

```java
@Configuration
@EnableWebFluxSecurity
public class GatewaySecurityConfig {

    @Bean
    SecurityWebFilterChain springSecurityFilterChain(ServerHttpSecurity http) {
        return http
                .csrf(ServerHttpSecurity.CsrfSpec::disable)
                .authorizeExchange(exchanges -> exchanges
                        .pathMatchers("/actuator/health").permitAll()
                        .anyExchange().authenticated())
                .oauth2ResourceServer(oauth2 -> oauth2.jwt(Customizer.withDefaults()))
                .build();
    }
}
```

要点：

- 网关与普通服务都要引入 Spring Security；路径白名单只放健康检查/登录回调。
- 不要把敏感信息放 JWT payload；token 短有效期 + refresh token；密钥轮换。
- 服务间调用不要依赖客户端传入的 `X-User-Id` 等可伪造头，必须从已验证 token 中取。
- 敏感配置走 Vault / K8s Secret / Config Server 加密，不要提交明文到 Git。

---

<a id="s13"></a>
## 13. 分布式事务的边界与方案

**Spring Cloud 不提供分布式事务管理器**。`@Transactional` 只保证单个数据源、单个本地事务。跨服务/跨库时只能做**最终一致**或引入分布式事务中间件。

| 方案 | 思路 | 适用 | 代价 |
| --- | --- | --- | --- |
| 2PC / XA | 事务协调器分阶段提交 | 强一致、少量跨库 | 同步阻塞、协调器单点、性能差；云原生较少用 |
| TCC | Try-Confirm-Cancel，业务实现补偿 | 核心交易、资金 | 开发成本高，需要处理空回滚/悬挂/幂等 |
| Saga（编排/协同） | 每步本地事务 + 失败时反向补偿 | 长流程、跨多个服务 | 无隔离性，必须设计补偿与幂等 |
| 本地消息表 / Outbox | 业务表 + 消息表同一本地事务，异步投递 | 绝大多数业务事件 | 需要投递重试、幂等消费、清理 |
| 事务消息 | MQ 提供半消息/回查（如 RocketMQ） | 已有该 MQ | 依赖 MQ 能力 |
| Seata（AT/TCC/Saga/XA） | 独立分布式事务框架（非 Spring Cloud 核心） | 需要统一框架 | 引入额外中间件与运维成本 |

**下单场景推荐：Outbox + 幂等消费**

```mermaid
sequenceDiagram
    autonumber
    participant O as order-service
    participant DB as order_db
    participant R as Outbox Relay / CDC
    participant MQ as Kafka: order-created
    participant I as inventory-service
    O->>DB: 本地事务：insert order + insert outbox(event)
    O-->>O: 提交本地事务
    R->>DB: 轮询未发送 outbox / 读取 binlog
    R->>MQ: 投递事件（重试直到成功）
    MQ-->>I: 消费事件
    I->>I: 本地事务：按 eventId 幂等去重 + 扣库存
    I-->>I: 失败则重试/进 DLQ，必要时反向补偿
```

边界与原则：

- **能不做分布式事务就不做**：合并服务边界、把强一致需求收敛到单库单事务。
- 必须跨服务时，优先**最终一致 + Outbox + 幂等 + 补偿**，而不是 2PC。
- 每个消费接口都要幂等；补偿接口也要幂等（TCC 空回滚/悬挂问题）。
- 用链路追踪 + 业务对账兜底，监控长时间未完成/不一致订单。

---

<a id="s14"></a>
## 14. 贯穿示例：一次下单请求

`order-service` 代码骨架：

```java
@SpringBootApplication
@EnableFeignClients
public class OrderServiceApplication { ... }

@RestController
@RequestMapping("/orders")
public class OrderController {

    private final InventoryClient inventoryClient;
    private final OrderRepository orderRepository;
    private final OrderEventPublisher eventPublisher;
    private final OrderProperties properties;   // @ConfigurationProperties("order")，可加 @RefreshScope

    public OrderController(InventoryClient inventoryClient,
                           OrderRepository orderRepository,
                           OrderEventPublisher eventPublisher,
                           OrderProperties properties) {
        this.inventoryClient = inventoryClient;
        this.orderRepository = orderRepository;
        this.eventPublisher = eventPublisher;
        this.properties = properties;
    }

    @PostMapping
    @Transactional
    public Order create(@RequestBody CreateOrderRequest request) {
        StockInfo stock = inventoryClient.stock(request.sku());
        if (stock.available() < request.quantity()) {
            throw new IllegalStateException("库存不足: " + request.sku());
        }
        Order order = orderRepository.save(new Order(request.sku(), request.quantity()));
        // 示例简化：真实系统通过 Outbox 在同一事务写入事件
        eventPublisher.publishOrderCreated(new OrderCreated(order.getId(), request.sku(), request.quantity()));
        return order;
    }
}
```

`order-service` 的 `application.yml`：

```yaml
server:
  port: 8081
spring:
  application:
    name: order-service
  profiles:
    active: dev
  config:
    import: optional:configserver:http://localhost:8888
  datasource:
    url: jdbc:mysql://localhost:3306/order_db
    username: order
    password: ${DB_PASSWORD}        # 从环境变量/Secret 注入，不要明文提交
  cloud:
    openfeign:
      circuitbreaker:
        enabled: true
      client:
        config:
          default:
            connectTimeout: 1000
            readTimeout: 2000
eureka:
  client:
    service-url:
      defaultZone: http://localhost:8761/eureka/
management:
  tracing:
    sampling:
      probability: 1.0
    export:
      zipkin:
        endpoint: http://localhost:9411/api/v2/spans
  endpoints:
    web:
      exposure:
        include: health,info,refresh,busrefresh,metrics
```

**一次请求经过的组件**：

1. 客户端 `POST :8080/api/orders` → Gateway 匹配 `Path=/api/orders/**`，鉴权/限流，`StripPrefix=1`，`lb://order-service` 选定实例。
2. order-service 开启 `@Transactional`（本地事务），通过 Feign 调用 `inventory-service`；Feign 经 LoadBalancer 找到实例，失败/熔断时进入 fallback。
3. 库存够 → 写订单；发布 `order-created` 事件（生产用 Outbox 保证与订单写入原子）。
4. inventory-service 消费事件，按 eventId 幂等扣减库存；必要时发库存结果事件/补偿。
5. 全链路 traceId 贯穿 Gateway → order → inventory，在 Zipkin 查看调用耗时；Actuator/Micrometer 提供指标。
6. 修改配置中心里的 `order.timeout-ms`，`POST /actuator/busrefresh` 广播到所有实例，`@RefreshScope` Bean 在下一次访问时重建并读取新值。

---

<a id="s15"></a>
## 15. 配置速查表

| 组件 | 配置/属性 | 说明 |
| --- | --- | --- |
| Eureka Server | `eureka.client.register-with-eureka=false`、`fetch-registry=false` | 单机 Server 不注册自己 |
| Eureka Client | `eureka.client.service-url.defaultZone`、`eureka.instance.prefer-ip-address` | 注册中心地址、注册 IP |
| Eureka 自保护 | `eureka.server.enable-self-preservation` | 生产默认 true |
| Config Client | `spring.config.import=optional:configserver:http://localhost:8888` | Boot 2.4+ 标准导入；替代 bootstrap |
| Config Client | `spring.cloud.config.fail-fast=true` | 配置中心不可用是否启动失败 |
| Refresh | `@RefreshScope`、`POST /actuator/refresh` | 单实例刷新 |
| Bus | `management.endpoints.web.exposure.include=...busrefresh`、`POST /actuator/busrefresh` | 集群广播刷新 |
| LoadBalancer | `@LoadBalanced RestClient.Builder`、`spring-cloud-starter-loadbalancer` | 客户端负载均衡 |
| OpenFeign | `spring.cloud.openfeign.client.config.default.connectTimeout/readTimeout` | 超时（毫秒） |
| OpenFeign CB | `spring.cloud.openfeign.circuitbreaker.enabled=true` | Feign 接入 CircuitBreaker；配 `fallback` |
| Gateway 5 | `spring.cloud.gateway.server.webflux.routes` | 5.x 新前缀；旧 `spring.cloud.gateway.routes` 废弃 |
| Gateway 路由 | `uri: lb://service-name` | 需要 LoadBalancer + Discovery |
| Gateway 熔断 | `CircuitBreaker` 过滤器 + `fallbackUri: forward:/fallback/xxx` | 网关级降级 |
| Gateway 限流 | `RequestRateLimiter` + `KeyResolver` + Redis reactive | 令牌桶限流 |
| Resilience4j | `Customizer<Resilience4JCircuitBreakerFactory>` 或 `resilience4j.*` | 参数配置 |
| Tracing | `management.tracing.sampling.probability`、`management.tracing.export.zipkin.endpoint`（Boot 4） | 采样与 Zipkin 上报；Boot 3 为 `management.zipkin.tracing.endpoint` |
| Stream | `spring.cloud.stream.bindings.<name>.destination/group` | 绑定目的地与消费组 |
| Stream Kafka | `spring.cloud.stream.kafka.binder.brokers` | Kafka broker 地址 |

---

<a id="s16"></a>
## 16. 常见坑与最佳实践

1. **版本不匹配**：Spring Cloud 与 Boot 必须按官方矩阵配套；Boot 4 用 Cloud 2025.1.x，Boot 3.5 用 2025.0.x。跨版本通常不是编译问题是运行时崩溃。
2. **Gateway 5.0 仍用旧 starter/旧前缀**：坐标 `spring-cloud-starter-gateway` 和前缀 `spring.cloud.gateway.routes` 已过时；迁移到 `spring-cloud-starter-gateway-server-webflux` + `spring.cloud.gateway.server.webflux.routes`，并用 `/actuator/gateway/routes` 验证。
3. **`lb://` 不生效**：缺少 `spring-cloud-starter-loadbalancer` 或注册中心没有实例；检查 Eureka 列表与 LoadBalancer 依赖。
4. **Config 仍写 bootstrap.yml**：新项目使用 `spring.config.import=configserver:`；`optional:` 会让失败变成静默降级，生产要配合健康检查/告警。
5. **配置刷新不生效**：只对 `@RefreshScope` Bean 生效；普通单例 `@Value`、静态字段、线程池/连接池不会自动更新；刷新端点未暴露会 404。
6. **Feign/熔断/重试顺序**：HTTP 超时、TimeLimiter、重试次数要成套设计；重试只对幂等接口；fallback 不能再次调用故障依赖。
7. **基于 Eureka 的延迟**：注册有延迟、客户端缓存有 TTL、自保护可能保留旧实例；上线/下线要有缓冲，必要时主动注销实例。
8. **Gateway 阻塞事件循环**：WebFlux 模式不要在过滤器中同步阻塞；统一 CORS 处理，避免下游重复设置。
9. **Tracing 采样与传播**：生产不要 100% 采样高流量；异步/消息/线程池场景要确认上下文传递；Sleuth 已淘汰。
10. **分布式事务滥用**：`@Transactional` 不能跨服务；优先 Outbox/Saga/幂等，不要一上来 2PC。
11. **配置安全**：Git 里不要明文放密码/密钥；使用加密、Vault、K8s Secret；Eureka/Config/Gateway 都要加认证和网络隔离。
12. **服务间信任**：网关鉴权不等于内部安全；每个服务都要校验 token/权限，内部接口不要裸露。

---

<a id="s17"></a>
## 17. 面试速答

| 问题 | 回答要点 |
| --- | --- |
| Spring Cloud 和 Spring Boot 什么关系？ | Boot 构建单个应用；Cloud 是分布式系统工具集 + 版本发布列车（BOM），Cloud 依赖 Boot |
| 注册中心怎么选？ | Eureka（AP、简单）、Consul、Nacos、K8s Service；看一致性、健康检查、生态和运维 |
| Eureka 自保护是什么？ | 短时间大量续约失败时认为网络问题，不剔除实例；AP 取舍 |
| Eureka 和 Zookeeper 区别？ | Eureka AP（可用性优先，本地缓存）；ZooKeeper CP（ZAB、Leader）；注册中心场景可用性通常更重要 |
| 配置中心怎么接入？ | Config Server 读 Git/本地；Client `spring.config.import=configserver:`；`@RefreshScope` + Actuator refresh；Bus 广播 |
| `/actuator/refresh` 和 `busrefresh` 区别？ | 前者刷新当前实例，后者通过 Bus 广播到所有订阅实例 |
| Ribbon 替代品？ | Spring Cloud LoadBalancer；默认轮询，可自定义 |
| OpenFeign 原理？ | 接口 + 动态代理生成 HTTP 调用；集成 LoadBalancer、CircuitBreaker、Tracing；`@FeignClient` |
| Feign 超时和重试怎么配？ | `connectTimeout/readTimeout`；重试只对幂等请求，退避/上限；与 CB TimeLimiter 协调 |
| Gateway 5 有什么变化？ | 拆 WebFlux/WebMVC 双栈，starter 改名 `...gateway-server-webflux`，配置前缀 `spring.cloud.gateway.server.webflux.routes` |
| Gateway 的核心概念？ | Route（id/uri/predicates/filters）、Predicate、Filter（GatewayFilter/GlobalFilter）、`lb://`、熔断/限流过滤器 |
| Hystrix 替代？ | Spring Cloud CircuitBreaker + Resilience4j（或 Sentinel）；状态 CLOSED/OPEN/HALF_OPEN |
| Sleuth 替代？ | Micrometer Tracing（Brave/OTel）；traceId/spanId 通过 header 传播，Zipkin/OTLP 后端 |
| 分布式事务怎么处理？ | Spring Cloud 不提供；Outbox/Saga/TCC/最终一致；Seata 是外部框架；2PC 少用 |
| Config 刷新为什么部分 Bean 不更新？ | 仅 `@RefreshScope` 重建；普通单例/线程池/连接池不会自动变 |
| 服务雪崩怎么防？ | 超时、熔断、限流、舱壁、重试退避、降级、缓存、异步解耦；监控告警 |

---

<a id="s18"></a>
## 18. 参考资料

- [Spring Cloud 项目页](https://spring.io/projects/spring-cloud)
- [Spring Cloud Supported Versions（官方兼容矩阵）](https://github.com/spring-cloud/spring-cloud-release/wiki/Supported-Versions)
- [Spring Cloud Gateway 项目页](https://spring.io/projects/spring-cloud-gateway)
- [Spring Cloud Gateway 参考文档](https://docs.spring.io/spring-cloud-gateway/reference/)
- [Spring Cloud Config 参考文档](https://docs.spring.io/spring-cloud-config/reference/)
- [Spring Cloud Netflix 参考文档（Eureka）](https://docs.spring.io/spring-cloud-netflix/reference/)
- [Spring Cloud Commons 参考文档（LoadBalancer 等）](https://docs.spring.io/spring-cloud-commons/reference/)
- [Spring Cloud OpenFeign 参考文档](https://docs.spring.io/spring-cloud-openfeign/reference/)
- [Spring Cloud CircuitBreaker 参考文档](https://docs.spring.io/spring-cloud-circuitbreaker/reference/)
- [Spring Cloud Stream 参考文档](https://docs.spring.io/spring-cloud-stream/reference/)
- [Spring Cloud Bus 参考文档](https://docs.spring.io/spring-cloud-bus/reference/)
- [Spring Cloud 2025.1.4 发布公告](https://spring.io/blog/2026/10/23/spring-cloud-2025-1-4-has-been-released)
- [Spring Boot 系统要求](https://docs.spring.io/spring-boot/system-requirements.html)
- [Spring Initializr（生成工程骨架）](https://start.spring.io)

---

<a id="changelog"></a>
## 版本记录

| 版本 | 日期 | 变更 |
| --- | --- | --- |
| v1 | 2026-12-13 | 首版：微服务与 Spring Cloud 定位、2025.1 版本选型、示例架构、Eureka/Config/Bus/Feign/Gateway/Resilience4j/Tracing/Stream/安全/分布式事务、贯穿示例、配置速查、常见坑与面试速答 |
