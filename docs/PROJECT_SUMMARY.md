# RedisDome 企业级 Redis 组件 — 完整设计与实现总结

> 一个面向 Spring Boot 4 / Java 17 的企业级通用 Redis 中间件,聚合**读写分离、一致性窗口、哨兵高可用、分片集群、防三毒、多级缓存、限流、熔断、自动修复**等能力,可作为 starter 直接复用。

---

## 目录

1. [设计目标与全景](#1-设计目标与全景)
2. [代码包结构(52 个源文件)](#2-代码包结构52-个源文件)
3. [Bean 装配链路](#3-bean-装配链路)
4. [三种拓扑模式](#4-三种拓扑模式)
5. [读写分离 + 一致性窗口](#5-读写分离--一致性窗口)
6. [熔断 + 降级 + 自动修复](#6-熔断--降级--自动修复)
7. [分布式缓存:防三毒](#7-分布式缓存防三毒缓存穿透击穿雪崩)
8. [多级缓存(L1 + 待修复)](#8-多级缓存l1--待修复)
9. [限流(Lua 原子)](#9-限流lua-原子)
10. [配置项一览](#10-配置项一览)
11. [Docker 三套拓扑](#11-docker-三套拓扑)
12. [测试体系](#12-测试体系)
13. [与企业生产级实现的差距](#13-与企业生产级实现的差距)

---

## 1. 设计目标与全景

业务侧只需要注入一个 `Cache`(顶层别名),不必关心底层是多级、单级、Sentinel 还是 Cluster。
RedisDome 把企业里"踩过坑后才补上"的所有保护层一次性内建好:

| 维度 | 解决的问题 | 模块 |
|---|---|---|
| 拓扑 | 三种部署形态统一抽象 | `client.topology` + `LettuceCommandAdapter` |
| 读写分离 | 主从延迟下"写后立即读"的脏读 | `client.consistency` + `client.routing` |
| 高可用 | 主节点宕机自动故障转移 | Sentinel 拓扑 + Lettuce MasterReplica |
| 横向扩展 | 单机内存上限 / 单机 QPS 上限 | Cluster 拓扑 + 槽位路由 |
| 缓存穿透 | 不存在的 key 反复打 DB | 布隆过滤器 + 空值缓存 + 自定义过滤器 |
| 缓存击穿 | 热点 key 失效瞬间击穿 | Redisson 分布式锁 + 双重检查 + 锁内强一致读 |
| 缓存雪崩 | 大量 key 同时过期 | TTL 随机化 ±ratio |
| 雪崩+熔断 | Redis 整体抖动放大故障 | Resilience4j CircuitBreaker(慢调用 + 失败率)|
| 自动修复 | Redis 抖动期间数据写入丢失 | `PendingRedisOperation` Caffeine 队列,恢复后回放 |
| 多级缓存 | 减少 Redis 流量 / 抗短时不可用 | Caffeine L1 + namespace 路由 |
| 限流 | 网关 / 接口反爬 / 防刷 | 三种 Lua 算法(固定窗 / 滑窗 / 令牌桶) |

所有能力都通过 `@ConditionalOnProperty` 选装,**默认安全配置 + 一行 yaml 切换**。

---

## 2. 代码包结构(52 个源文件)

```
com.redisdome
├── api/                          ← 对外接口,业务侧只依赖这个包
│   ├── Cache.java                顶层缓存(多级 / 单级共享接口)
│   ├── DistributedCache.java     分布式缓存(防三毒)
│   ├── MultistageCache.java      多级缓存(继承 DistributedCache)
│   ├── ReadWriteOperations.java  读写分离底层操作
│   ├── ReadConsistency.java      读一致性枚举(STRONG/READ_YOUR_WRITES/EVENTUAL)
│   ├── CacheLoader.java          回源函数式接口
│   ├── CacheGetFilter.java       自定义穿透过滤器
│   ├── CacheGetIfAbsent.java     源也找不到时的后置回调
│   ├── BloomFilter.java          布隆过滤器抽象
│   ├── DistributedLock.java      分布式锁抽象
│   ├── RateLimiter.java          限流接口
│   └── RateLimitStrategy.java    限流策略枚举
│
├── client/
│   ├── topology/                 ← 拓扑配置层
│   │   ├── TopologyMode.java     STANDALONE / SENTINEL / CLUSTER
│   │   ├── SentinelProperties.java
│   │   └── ClusterProperties.java
│   │
│   ├── routing/                  ← 路由策略
│   │   ├── NodeRole.java         MASTER / REPLICA
│   │   └── RoutePlanner.java     根据 ReadConsistency + 一致性窗口选节点
│   │
│   ├── consistency/              ← 一致性窗口登记表
│   │   ├── ConsistencyWindowMode.java        LOCAL / SHARED
│   │   ├── ConsistencyWindowRegistry.java    接口
│   │   ├── LocalConsistencyWindowRegistry.java   单实例 Caffeine
│   │   └── SharedConsistencyWindowRegistry.java  Redis L2 + 本地 L1
│   │
│   └── lettuce/                  ← Lettuce 实现层
│       ├── LettuceCommandAdapter.java        统一接口屏蔽 Cluster / Standalone API 差异
│       ├── StandaloneCommandAdapter.java     Standalone / Sentinel 实现
│       ├── ClusterCommandAdapter.java        Cluster 实现
│       └── LettuceReadWriteOperations.java   ReadWriteOperations 主实现
│
├── core/                         ← 核心实现
│   ├── DefaultDistributedCache.java          DistributedCache 默认实现(防三毒)
│   ├── DefaultMultistageCache.java           MultistageCache 默认实现(L1 + 待修复)
│   ├── PendingOperationType.java             UPSERT / INVALIDATE
│   └── PendingRedisOperation.java            待修复操作(Caffeine 自动过期)
│
├── protect/                      ← 防护组件
│   ├── lock/
│   │   ├── RedissonDistributedLock.java
│   │   └── DistributedLockFactory.java
│   ├── bloom/
│   │   ├── RedissonBloomFilter.java
│   │   └── BloomFilterFactory.java
│   └── ratelimit/
│       ├── AbstractLuaRateLimiter.java       Lua 加载 + ScriptOutputType 选择
│       ├── FixedWindowRateLimiter.java
│       ├── SlidingWindowRateLimiter.java
│       └── TokenBucketRateLimiter.java
│
├── local/                        ← 本地 L1
│   ├── LocalCacheNamespace.java              namespace 配置(prefix / maxSize / ttl)
│   └── LocalCacheManager.java                按 prefix 路由 Caffeine 实例,带 NULL_VALUE 哨兵
│
├── support/                      ← 工具
│   ├── CacheKeys.java
│   ├── CacheValues.java
│   └── TtlRandomizer.java                    防雪崩 ±ratio 抖动
│
└── config/                       ← Spring 自动装配
    ├── RedisEnterpriseProperties.java        @ConfigurationProperties("app.redis")
    ├── ClientProperties.java
    ├── StandaloneTopologyProperties.java
    ├── ReadWriteProperties.java
    ├── CircuitBreakerProperties.java
    ├── DistributedCacheProperties.java
    ├── LocalCacheProperties.java
    ├── RateLimitProperties.java
    └── RedisEnterpriseAutoConfiguration.java  全局装配中枢
```

**分层原则**

- `api` 与具体实现分离 — 只依赖标准 Java + 自身,业务可以单独引用而不带入 Lettuce/Redisson。
- `client` 处理客户端与路由,完全屏蔽底层连接差异。
- `core` 编排业务逻辑(防三毒、多级、修复)。
- `protect` 是横切防护,按需启用。
- `support` 是无状态工具。
- `config` 是装配胶水,集中所有 `@Bean`。

---

## 3. Bean 装配链路

`RedisEnterpriseAutoConfiguration` 是唯一入口,装配顺序由依赖关系决定:

```
ClientResources ─┐
                 ├─ ClientOptions / ClusterClientOptions
                 │           │
                 │           ▼
                 │    RedisClient (STANDALONE/SENTINEL)
                 │    RedisClusterClient (CLUSTER)
                 │           │
                 │           ▼
                 │    master Connection(ReadFrom.UPSTREAM)
                 │    replica Connection(ReadFrom.REPLICA_PREFERRED)
                 │           │
                 │           ▼
                 │    LettuceCommandAdapter × 2(屏蔽连接类型差异)
                 │           │
                 ▼           ▼
       Clock → ConsistencyWindowRegistry → RoutePlanner
                             │
                             ▼
       CircuitBreakerRegistry → 2 × CircuitBreaker
                  (replica-read)  (multistage)
                             │
                             ▼
                  LettuceReadWriteOperations
                             │
                             ├── ObjectMapper
                             ├── RedissonClient(独立 Netty)
                             │     ├── DistributedLockFactory
                             │     └── BloomFilterFactory
                             │
                             ▼
                 DefaultDistributedCache(防三毒)
                             │
                             ▼
              LocalCacheManager(L1, 多 namespace)
                             │
                             ▼
            DefaultMultistageCache(L1 + 待修复 + 熔断)
                             │
                             ▼
                          Cache(顶层别名)
                             ▼
                          RateLimiter
                  (Lua 三选一,按 strategy 切换)
```

### 关键装配技巧

- **`@ConditionalOnProperty(... topology=STANDALONE/SENTINEL/CLUSTER)`** 让同一 bean 名称按拓扑切换实现。
- **`ObjectProvider<...>`** 解决 Cluster 与 Standalone 连接类型不同 / 不会同时存在的问题。
- **Redisson 不引入 spring-boot-starter**,避免拉入 spring-data-redis 与 Lettuce 冲突。
- **共享 ClientResources** 防止 EventLoopGroup 资源爆炸。
- **`recordException(t -> t instanceof RedisException)`** 避免业务异常误触熔断。

---

## 4. 三种拓扑模式

### 4.1 STANDALONE — 静态主从

```yaml
app.redis.topology: STANDALONE
app.redis.standalone:
  master-uri: redis://localhost:6379
  replica-uris:
    - redis://localhost:6380
    - redis://localhost:6381
```

- Lettuce `MasterReplica.connect(...)` 自动发现拓扑。
- 主从角色固定;主挂掉无自动切换 — 仅适合学习 / 测试。

### 4.2 SENTINEL — 哨兵高可用

```yaml
app.redis.topology: SENTINEL
app.redis.sentinel:
  master-id: mymaster
  nodes:
    - localhost:26379
    - localhost:26380
    - localhost:26381
```

- 哨兵 quorum 选举 → Lettuce 自动重连到新主 → 应用无感切换。
- `cluster-announce-ip` 必须设为 host 可达地址。

### 4.3 CLUSTER — 分片集群

```yaml
app.redis.topology: CLUSTER
app.redis.cluster:
  nodes:
    - redis://localhost:7001
    - redis://localhost:7002
    - redis://localhost:7003
  max-redirects: 5
  topology-refresh-period: 30s
  adaptive-refresh: true
```

- 16384 槽位由多 master 均分,客户端 `CRC16(key)%16384` 路由。
- `RedisClusterClient + ClusterTopologyRefreshOptions` 订阅扩缩容、failover。
- 上层通过 `ClusterCommandAdapter` 调用 `connection.sync()` 屏蔽差异。

> **统一抽象的关键**:`LettuceCommandAdapter` 把 `RedisCommands` 与 `RedisClusterCommands` 收敛到同一个接口,`SharedConsistencyWindowRegistry` / `RateLimiter` 都只依赖适配器。

---

## 5. 读写分离 + 一致性窗口

### 5.1 路由策略

| ReadConsistency | 含义 | 实际路由 |
|---|---|---|
| `STRONG` | 强一致 | 必读主 |
| `READ_YOUR_WRITES` | 写后立即读自己 | 窗口内读主,窗口外读从 |
| `EVENTUAL` | 最终一致 | 始终读从 |

`RoutePlanner.selectForRead(key, consistency)` 与 `selectForWrite()` 都在内存判断,零网络开销。

### 5.2 一致性窗口的本质

> **问题**:Redis 主从异步复制,写完主立刻读从可能拿到旧数据。
> **思路**:每次写都"染色"该 key,在 N 毫秒内必读主。

```
写: SET k v
   ├── master.set(k, v)
   └── registry.markWritten(k)  ← 染色,记下 deadline = now + 800ms

读: GET k (READ_YOUR_WRITES)
   └── if registry.shouldReadFromMaster(k) → master.get(k)
       else → replica.get(k)
```

### 5.3 LOCAL vs SHARED

| 模式 | 实现 | 适用 |
|---|---|---|
| `LOCAL` | Caffeine `expireAfterWrite` | 单实例 |
| `SHARED` | 主库标记 key(短 TTL) + Caffeine L1 | 多实例集群 |

LOCAL 模式下两个应用实例各自有独立窗口,**实例 A 写 → 实例 B 读** 仍可能读到从节点旧数据。SHARED 模式把 flag key 写到 Redis,所有实例共享:

```java
// SharedConsistencyWindowRegistry.markWritten
master.set("_rw:flag:" + key, "1", SetArgs.ex(window.toMillis()));
```

读时先查 L1(Caffeine),L1 未命中再查主库 flag。

### 5.4 WAIT 增强(可选)

```yaml
wait-replicas: 1
wait-timeout: 100ms
```

写完主后调用 `WAIT 1 100`,强制等 1 个从节点 ACK 后才返回 — 不能等价强一致,但能把"读到旧数据"的概率降到极低。

---

## 6. 熔断 + 降级 + 自动修复

### 6.1 熔断器

```yaml
circuit-breaker:
  enabled: true
  failure-rate-threshold: 50          # 失败率 ≥ 50%
  slow-call-rate-threshold: 100       # 慢调用率 ≥ 100%
  slow-call-duration-threshold: 500ms # 单次 > 500ms 判慢
  minimum-number-of-calls: 20         # 至少 20 次后才统计
  sliding-window-size: 50
  wait-duration-in-open-state: 10s    # OPEN 多久后试探
  permitted-number-of-calls-in-half-open-state: 5
```

两个独立熔断器:

- `redis-replica-read` — 包裹从节点读,触发后降级到主或熔断异常。
- `redis-multistage` — 包裹多级缓存里的 Redis 调用,触发后只走 L1 + 待修复。

### 6.2 PendingRedisOperation — 自动修复

Redis 抖动期间,业务对 L1 的写入应当"延后回写到 Redis"。`DefaultMultistageCache` 在熔断打开时:

1. 不抛出异常,直接更新 L1。
2. 把操作封装为 `PendingRedisOperation(key, value, ttl, type=UPSERT|INVALIDATE)`。
3. 放入 Caffeine 队列(`expireAfterWrite` 防止无限堆积)。
4. 熔断恢复(HALF_OPEN → CLOSED)后由后台触发回放。

```java
// 抽象示意
if (!circuitBreaker.tryAcquirePermission()) {
    localCache.put(key, value);
    pendingRepairs.put(key, new PendingRedisOperation(key, value, ttl, UPSERT));
    return;
}
```

> 这是从 FlashChat 框架借鉴并标准化的设计 — 把"故障期间的数据"显式当作一等公民。

---

## 7. 分布式缓存:防三毒(缓存穿透/击穿/雪崩)

`DefaultDistributedCache` 是核心实现,核心方法 `safeGet` 提供 5 个重载,统一委托到完整版:

```java
public <T> T safeGet(
    String key,
    Class<T> type,
    Duration ttl,
    CacheLoader<T> loader,
    BloomFilter bloomFilter,    // 防穿透:bloom 命中才查源
    CacheGetFilter filter,      // 防穿透:自定义合法性过滤
    CacheGetIfAbsent ifAbsent,  // 源也找不到时回调(写空值标记)
    ReadConsistency consistency // 双重检查阶段强制 STRONG
);
```

### 7.1 缓存击穿 — 分布式锁 + 双重检查

```
1. get(key, replica)            ← 第一次读,可能读从
2. miss → tryLock(_dlock:key)   ← Redisson RLock,可重入,带 leaseTime 防死锁
3. 拿锁后再次 get(key, master)  ← 强一致读,避免锁内还读到从节点旧数据
4. 仍 miss → loader 回源
5. set(key, value, ttl±jitter)  ← 防雪崩
6. unlock
```

锁等待超时降级:

```java
for (int i = 0; i < DEGRADATION_RETRY_TIMES; i++) {
    sleep(100ms);
    T v = get(key);     // 别人可能已经回源完
    if (v != null) return v;
}
return loader.load();   // 最后一搏:所有人都失败,直接打源(避免无限阻塞)
```

### 7.2 缓存穿透 — 双层过滤器

```
请求 → BloomFilter.mightContain(key)?  → No → return null(永远不打源)
                                       → Yes
       → CacheGetFilter.allow(key)?    → No → return null
                                       → Yes
       → 正常缓存查询流程
       → 源也没有 → ifAbsent.onAbsent(key) ← 业务自由决定写 NULL_VALUE 标记
```

### 7.3 缓存雪崩 — TTL 随机化

```yaml
ttl-random-enabled: true
ttl-random-ratio: 0.1
```

实际 TTL = baseTtl × (1 ± random(0, 0.1)),把"同时过期"分散到 ±10% 时间窗。

---

## 8. 多级缓存(L1 + 待修复)

```java
public <T> T get(String key, Class<T> type, ...) {
    // 1. 查 L1
    T v = localCache.get(key);
    if (v != null) return v;

    // 2. 检查待修复队列(Redis 抖动期间写过的)
    PendingRedisOperation pending = pendingRepairs.get(key);
    if (pending != null && pending.type() == UPSERT) {
        return deserialize(pending.value());
    }

    // 3. 走熔断器查 Redis
    if (!circuitBreaker.tryAcquirePermission()) {
        return loader.load();   // 熔断打开,直接回源
    }
    long start = System.nanoTime();
    try {
        v = distributedCache.safeGet(...);
        circuitBreaker.onSuccess(0L, NANOSECONDS);
        localCache.put(key, v);
        return v;
    } catch (RedisException ex) {
        circuitBreaker.onError(0L, NANOSECONDS, ex);
        return loader.load();
    }
}
```

`LocalCacheManager` 按 prefix 路由不同 Caffeine 实例:

```yaml
namespaces:
  - prefix: 'user:'
    max-size: 10000
    ttl: 30s
  - prefix: 'order:'
    max-size: 50000
    ttl: 1m
```

每个 namespace 是独立的 Caffeine,容量与 TTL 隔离;命中时还要检测 `NULL_VALUE` 哨兵把"已知不存在"也缓存住,避免穿透。

---

## 9. 限流(Lua 原子)

三种算法都通过 `LettuceCommandAdapter.eval(script, ...)` 走 Redis 端原子执行:

| 策略 | 数据结构 | 原理 | 适用 |
|---|---|---|---|
| `FIXED_WINDOW` | INCR + EXPIRE | 单 key 计数 | 接口防刷,粗粒度 |
| `SLIDING_WINDOW` | ZSET(score=timestamp) | 区间内成员数 | 网关 / API 限速 |
| `TOKEN_BUCKET` | HASH(tokens, lastRefill) | 按速率补充令牌 | 突发友好 |

`fail-open: true` 时 Redis 异常默认放行,避免限流器自身挂掉变成全站不可用。

---

## 10. 配置项一览

```yaml
app:
  redis:
    enabled: true                           # 总开关
    topology: STANDALONE                    # STANDALONE | SENTINEL | CLUSTER

    standalone:
      master-uri: redis://localhost:6379
      replica-uris: [redis://localhost:6380, redis://localhost:6381]

    sentinel:
      master-id: mymaster
      nodes: [localhost:26379, localhost:26380, localhost:26381]

    cluster:
      nodes: [redis://localhost:7001, redis://localhost:7002, redis://localhost:7003]
      max-redirects: 5
      topology-refresh-period: 30s
      adaptive-refresh: true

    client:
      command-timeout: 2s
      auto-reconnect: true
      disconnected-reject-commands: true

    read-write:
      consistency-window: 800ms
      consistency-window-mode: LOCAL        # LOCAL | SHARED
      consistency-window-max-size: 200000
      wait-replicas: 0
      wait-timeout: 100ms
      fallback-to-master-when-replica-unavailable: true

    circuit-breaker:
      enabled: true
      failure-rate-threshold: 50
      slow-call-duration-threshold: 500ms
      sliding-window-size: 50
      wait-duration-in-open-state: 10s

    distributed-cache:
      enabled: true
      default-ttl: 30m
      ttl-random-enabled: true
      ttl-random-ratio: 0.1
      lock-wait-time: 3s
      lock-lease-time: 8s

    local-cache:
      enabled: false
      null-value-ttl: 15s
      namespaces:
        - {prefix: 'user:',  max-size: 10000, ttl: 30s}
        - {prefix: 'order:', max-size: 50000, ttl: 1m}

    rate-limit:
      enabled: false
      default-strategy: SLIDING_WINDOW
      key-prefix: '_rl:'
      fail-open: true
```

---

## 11. Docker 三套拓扑

| 目录 | 拓扑 | 节点 | 用途 |
|---|---|---|---|
| `docker/redis-replication` | 静态主从 | 1m + 2r | 学习 / 测试 STANDALONE |
| `docker/redis-sentinel` | 哨兵 HA | 1m + 2r + 3 sentinels | 验证主从切换 |
| `docker/redis-cluster` | 分片集群 | 3m + 3r,16384 槽 | 验证 CLUSTER 路由 / 槽位 / failover |

每个目录都带独立 README,覆盖启动、验证、failover 演练。**应用 yaml 只改一行 `topology` 就能切换底座**。

---

## 12. 测试体系

### 12.1 单元测试(快、不依赖外部)

| 测试类 | 覆盖 |
|---|---|
| `LocalConsistencyWindowRegistryTest` | 窗口边界 — 用 `MutableClock` 精确控制时间 |
| `RoutePlannerTest` | 6 种路由组合(STRONG / RYW 内 / RYW 外 / EVENTUAL / 写) |

### 12.2 集成测试(占位)

`Testcontainers` 已在 pom 中就绪,可在三个拓扑各起一个真实 Docker 节点验证 `LettuceReadWriteOperations` + `DefaultDistributedCache`。

### 12.3 测试时关闭组件

```yaml
# src/test/resources/application.yml
app.redis.enabled: false
```

避免 Spring 上下文加载时尝试连真实 Redis 导致单测不稳定。

---

## 13. 与企业生产级实现的差距

明确说哪些没有,避免误以为"出厂即生产可用":

| 维度 | 当前状态 | 真企业还需要 |
|---|---|---|
| 监控 | 无 | Micrometer + Prometheus,指标:命中率、慢调用、熔断状态、复制延迟 |
| 链路追踪 | 无 | OpenTelemetry,在 `DistributedCache` / `RateLimiter` 关键节点埋点 |
| 配置中心 | 静态 yaml | 动态推送(Nacos / Apollo)以便热更新限流阈值、TTL |
| 客户端容灾 | 单连接池 | 多 AZ 客户端 + 智能 ReadFrom + 异步预热 |
| 数据加密 | 无 | TLS / ACL / 字段级加密 |
| 大 key 检测 | 无 | 大 key 拦截 + 异步删除(`UNLINK`) |
| 写后修复 | 内存队列 | 持久化(MQ / 本地 WAL),避免应用重启丢数据 |
| 分布式锁可观测 | 仅 leaseTime | 锁竞争指标、长时持锁告警、看门狗续期 |
| 一致性窗口 | LOCAL/SHARED | 还可加 PSYNC2 + replica offset 校验做更强的"已复制"判断 |
| 限流 | 单机 Lua | 全局令牌桶 + 多维度叠加(用户/IP/接口) |
| 多机房 | 无 | CRDT / Active-Active(Redis Enterprise / KeyDB) |
| 启动检查 | 无 | 自检主从可达、ACL 权限、节点版本一致性 |

---

## 一行总结

> 这是一个**结构清晰、按需启用、单元测试覆盖核心**的企业级 Redis 组件原型。
> 把读写分离的一致性窗口、防三毒、熔断+自动修复、Lua 原子限流、三种拓扑全部内建,
> 并通过 `LettuceCommandAdapter` 把 Standalone / Sentinel / Cluster 收敛到同一接口,
> 业务侧只需注入 `Cache` 一个 bean。后续补上监控 / 链路 / 持久化修复队列即可逼近生产线水平。
