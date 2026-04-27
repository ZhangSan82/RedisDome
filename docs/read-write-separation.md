# Redis 读写分离实现指南

> 这份文档逐层讲清楚本项目是怎么做读写分离的、怎么解决主从复制延迟带来的时间窗口问题、
> 以及怎么对接哨兵集群实现高可用。所有解释都会指向真实代码的具体行号,可以一边看文档一边对照源码。

## 目录

1. [核心问题:为什么读写分离不是把读打到从库就完事](#1-核心问题为什么读写分离不是把读打到从库就完事)
2. [整体架构](#2-整体架构)
3. [读写分离是怎么实现的](#3-读写分离是怎么实现的)
4. [时间窗口问题是怎么解决的](#4-时间窗口问题是怎么解决的)
5. [哨兵机制是怎么对接的](#5-哨兵机制是怎么对接的)
6. [从节点熔断:防止单点故障雪崩](#6-从节点熔断防止单点故障雪崩)
7. [全链路代码走查](#7-全链路代码走查)
8. [配置参考](#8-配置参考)
9. [部署与验证](#9-部署与验证)
10. [已知限制与扩展方向](#10-已知限制与扩展方向)

---

## 1. 核心问题:为什么读写分离不是把读打到从库就完事

读写分离的目的看起来很简单:**写主库,读从库,把读流量从主库剥离出去**。但真正落地时会撞到三堵墙:

| 问题 | 描述 | 后果 |
|---|---|---|
| **主从异步复制延迟** | Redis 的复制是异步的,主库写完不会等从库 | 写完立刻读从库,可能读到旧值 |
| **从节点故障** | 网络抖动 / 复制阻塞 / 单从慢查询 | 一个慢从节点拖垮整个业务读链路 |
| **主节点切换** | 哨兵触发 failover 后主节点 IP 变了 | 客户端硬编码的主节点 URI 失效,所有写命令报错 |

业界把这三件事叫做读写分离的"**一致性、可用性、拓扑感知**"三大问题,任何一个不解决都不能上生产。本项目对应的解法分别是:

- 一致性 → **写后读一致性窗口**(`consistency` 包)
- 可用性 → **Resilience4j 熔断 + Lettuce ReadFrom 自动 fallback**
- 拓扑感知 → **Lettuce MasterReplica + Sentinel 拓扑订阅**

---

## 2. 整体架构

代码按职责分到 5 个子包,每个子包只做一件事:

```
com.redisdome.redis.rw/
├── api/              对外契约(业务方依赖)
│   ├── RedisReadWriteOperations    业务门面接口
│   └── ReadConsistency             一致性级别枚举
│
├── routing/          路由决策(纯逻辑,可单测)
│   ├── RedisRoutePlanner           "这次请求走主还是从"
│   └── RedisNodeRole               节点角色枚举
│
├── consistency/      一致性窗口(接口 + 双实现)
│   ├── RedisConsistencyWindowRegistry   接口
│   ├── LocalConsistencyWindowRegistry   Caffeine 单实例实现
│   └── SharedConsistencyWindowRegistry  Redis L2 + 本地 L1 多实例实现
│
├── config/           配置 + Spring 自动装配
│   ├── RedisReadWriteProperties    主属性
│   ├── SentinelProperties          哨兵嵌套配置
│   ├── CircuitBreakerProperties    熔断嵌套配置
│   ├── RedisTopologyMode           拓扑枚举(STANDALONE / SENTINEL)
│   ├── ConsistencyWindowMode       窗口模式枚举(LOCAL / SHARED)
│   └── RedisReadWriteConfiguration 自动装配类
│
└── lettuce/          基于 Lettuce 的具体客户端实现
    └── LettuceRedisReadWriteOperations
```

依赖方向:**lettuce → consistency / routing → api**,**config → 所有**。
业务代码只依赖 `api/`,实现层换底(比如改用 Jedis)只需要在 `lettuce/` 旁边加一个 `jedis/` 包,
其他层不动。

下面是运行时数据流的概览:

```
业务调用
   │
   ▼
RedisReadWriteOperations (api 接口)
   │
   ▼
LettuceRedisReadWriteOperations (lettuce 实现)
   │
   ├──── 写路径 ───▶ masterRouteConnection (ReadFrom.UPSTREAM)
   │                          │
   │                          ▼
   │                 ConsistencyWindowRegistry.markWritten(key)
   │
   └──── 读路径 ───▶ RedisRoutePlanner.selectForRead(key, level)
                              │
                              ├── MASTER ──▶ masterRouteConnection
                              │
                              └── REPLICA ─▶ CircuitBreaker
                                                │
                                                ├── CLOSED  ─▶ replicaRouteConnection
                                                ├── OPEN    ─▶ fallback to master
                                                └── HALF    ─▶ 探测放量
```

---

## 3. 读写分离是怎么实现的

### 3.1 业务方只看到一个接口

业务代码永远不需要知道"这次该连主还是连从",它只调用 [RedisReadWriteOperations](../src/main/java/com/redisdome/redis/rw/api/RedisReadWriteOperations.java) 接口:

```java
public interface RedisReadWriteOperations {
    void set(String key, String value);
    void set(String key, String value, Duration ttl);
    Optional<String> get(String key);
    Optional<String> get(String key, ReadConsistency consistency);
    boolean delete(String key);
}
```

业务方需要表达"我这次读容忍多旧的值"时,通过 [ReadConsistency](../src/main/java/com/redisdome/redis/rw/api/ReadConsistency.java) 枚举显式声明:

```java
operations.get("user:1001", ReadConsistency.STRONG);            // 必读主
operations.get("ranking:weekly", ReadConsistency.EVENTUAL);     // 读从,容忍旧值
operations.get("order:202604261001");                            // 默认 RYW(写后读一致)
```

把一致性等级做成业务侧 API 参数,而不是全局配置,是参考了 Cassandra / DynamoDB 的成熟做法 ——
**因为同一个应用里不同业务对一致性的诉求是不一样的**,登录态必须强一致,排行榜可以最终一致。

### 3.2 路由决策:纯逻辑,不发起 IO

[RedisRoutePlanner.selectForRead()](../src/main/java/com/redisdome/redis/rw/routing/RedisRoutePlanner.java#L40-L51) 是 30 行的纯函数:

```java
public RedisNodeRole selectForRead(String key, ReadConsistency consistency) {
    ReadConsistency target = consistency == null ? ReadConsistency.READ_YOUR_WRITES : consistency;

    if (target == ReadConsistency.STRONG) {
        return RedisNodeRole.MASTER;
    }
    if (target == ReadConsistency.READ_YOUR_WRITES
            && consistencyWindowRegistry.shouldReadFromMaster(key)) {
        return RedisNodeRole.MASTER;
    }
    return RedisNodeRole.REPLICA;
}
```

策略和执行解耦的好处是 **可以脱离 Redis 单测路由逻辑**,见
[RedisRoutePlannerTest](../src/test/java/com/redisdome/redis/rw/routing/RedisRoutePlannerTest.java) 6 个用例覆盖了所有分支。

### 3.3 双连接 + ReadFrom:用 Lettuce 原生能力,不手写轮询

老式实现常见的做法:维护一个 `List<RedisClient>`,自己用 `AtomicInteger` 轮询从节点,自己捕获异常 fallback 到主。
这套代码看似简单,实际上有四个坑:

1. 不感知节点健康,挂了的从节点轮询照样命中,每次等超时再 fallback;
2. 不支持哨兵主备切换,主节点 URI 是死的;
3. 不支持 Cluster 拓扑;
4. 资源不共享(每个 `RedisClient` 各有一套 EventLoopGroup)。

**Lettuce 自带 `MasterReplica` + `ReadFrom` 把这四个坑全填了。** 本项目用了它的"双连接"策略
([RedisReadWriteConfiguration:166-188](../src/main/java/com/redisdome/redis/rw/config/RedisReadWriteConfiguration.java#L166-L188)):

```java
@Bean(name = "redisMasterRouteConnection", destroyMethod = "close")
public StatefulRedisMasterReplicaConnection<String, String> redisMasterRouteConnection(...) {
    StatefulRedisMasterReplicaConnection<String, String> connection = openMasterReplica(...);
    connection.setReadFrom(ReadFrom.UPSTREAM);   // 写命令 + 强一致读 + 命中窗口的 RYW 读
    return connection;
}

@Bean(name = "redisReplicaRouteConnection", destroyMethod = "close")
public StatefulRedisMasterReplicaConnection<String, String> redisReplicaRouteConnection(...) {
    StatefulRedisMasterReplicaConnection<String, String> connection = openMasterReplica(...);
    connection.setReadFrom(ReadFrom.REPLICA_PREFERRED);  // 最终一致读 + 自动 fallback
    return connection;
}
```

**为什么是两条连接而不是一条?** 因为 `ReadFrom` 是连接级的状态,运行时切换会有并发问题。
两条连接各自固定策略,业务代码根据路由决策选用其中一条,无锁、无切换。

`ReadFrom.REPLICA_PREFERRED` 的语义是:**优先打从,所有从都不可达时自动 fallback 到主**。
这一行就替代了原来手写的从节点轮询 + 异常捕获 + fallback 几十行代码。

### 3.4 实际的命令分发([LettuceRedisReadWriteOperations](../src/main/java/com/redisdome/redis/rw/lettuce/LettuceRedisReadWriteOperations.java))

写命令固定走主连接([:107-124](../src/main/java/com/redisdome/redis/rw/lettuce/LettuceRedisReadWriteOperations.java#L107-L124)):

```java
@Override
public void set(String key, String value, Duration ttl) {
    requireKey(key);
    RedisCommands<String, String> master = masterRouteConnection.sync();

    if (ttl == null || ttl.isZero() || ttl.isNegative()) {
        master.set(key, value);
    } else {
        master.set(key, value, SetArgs.Builder.px(ttl.toMillis()));
    }
    waitForReplicaAckIfNecessary(master);
    consistencyWindowRegistry.markWritten(key);   // ← 关键:登记一致性窗口
}
```

读命令按路由结果分发([:131-141](../src/main/java/com/redisdome/redis/rw/lettuce/LettuceRedisReadWriteOperations.java#L131-L141)):

```java
@Override
public Optional<String> get(String key, ReadConsistency consistency) {
    requireKey(key);
    RedisNodeRole role = routePlanner.selectForRead(key, consistency);

    String value = role == RedisNodeRole.MASTER
            ? masterRouteConnection.sync().get(key)
            : readFromReplica(key);

    return Optional.ofNullable(value);
}
```

`readFromReplica(key)` 内部还有一层熔断和降级处理,详见 [§6](#6-从节点熔断防止单点故障雪崩)。

---

## 4. 时间窗口问题是怎么解决的

### 4.1 问题成因

Redis 的主从复制是 **异步** 的:

```
T0    应用 → 主库  SET user:1001 alice    (主库立刻返回 OK)
T0+1  主库 → 从库  传播这次 SET            (此时从库还没收到)
T0+2  应用 → 从库  GET user:1001          (返回旧值或不存在)  ❌
T0+5  主库 → 从库  从库写入完成            (此后才一致)
```

T0 到 T0+5 之间这段叫做 **写后读一致性窗口**(read-your-writes window)。窗口大小取决于网络、复制速度,
本地 Redis 通常几毫秒,跨可用区可能几十毫秒到几百毫秒。

**业务感受:** 用户改密码后立刻刷新页面,看到旧密码;下单后跳转订单详情,看到"订单不存在"。

### 4.2 三种方案对比

| 方案 | 思路 | 优点 | 缺点 |
|---|---|---|---|
| **WAIT 命令** | 写完调用 `WAIT N timeout`,等待 N 个从节点 ACK | Redis 原生,无客户端状态 | 增加写延迟;Sentinel 切换时计数不可靠;不能保证客户端读时数据可见 |
| **会话粘滞(Sticky)** | LB 把同一用户路由到同一 Pod | 简单 | 破坏负载均衡;Pod 重启后失效 |
| **窗口登记表** | 客户端记住"刚写过的 key",窗口期内强制读主 | 精准、可控 | 需要客户端状态;多实例时需要共享存储 |

本项目以 **窗口登记表** 为主,**WAIT** 作为可选辅助。

### 4.3 接口抽象

[RedisConsistencyWindowRegistry](../src/main/java/com/redisdome/redis/rw/consistency/RedisConsistencyWindowRegistry.java) 只有两个方法:

```java
public interface RedisConsistencyWindowRegistry {
    void markWritten(String key);                    // 写后调用,登记
    boolean shouldReadFromMaster(String key);        // 读前调用,判断是否还在窗口内
}
```

接口不变,实现可换。本项目提供两种实现:

### 4.4 单实例实现:`LocalConsistencyWindowRegistry`(Caffeine)

[源码](../src/main/java/com/redisdome/redis/rw/consistency/LocalConsistencyWindowRegistry.java)

核心实现就是一个有过期、有容量上限的 Caffeine 缓存:

```java
this.cache = Caffeine.newBuilder()
        .expireAfterWrite(consistencyWindow)   // 自动按窗口过期,不需要业务代码判断
        .maximumSize(maximumSize)              // 容量上限,超过按 W-TinyLFU 淘汰,杜绝内存泄漏
        .ticker(ticker)                        // 注入可控时钟,方便单测
        .build();

public void markWritten(String key) {
    cache.put(normalize(key), Boolean.TRUE);
}

public boolean shouldReadFromMaster(String key) {
    return cache.getIfPresent(normalize(key)) != null;
}
```

**为什么不直接用 `ConcurrentHashMap`?** 这是上一版的实现,有两个生产级硬伤:

1. **没有容量上限** —— 写多读少 / 大量临时 key 场景下,Map 会持续增长直到 OOM
2. **过期判断只在 get 时做** —— 写完没人读的 key,条目永远留着

Caffeine 一行 `expireAfterWrite` + `maximumSize` 就堵死了这两个洞。

### 4.5 多实例实现:`SharedConsistencyWindowRegistry`(Redis L2 + Caffeine L1)

[源码](../src/main/java/com/redisdome/redis/rw/consistency/SharedConsistencyWindowRegistry.java)

> **这是企业级生产环境的关键。** K8s 部署 N 个 Pod 时,A Pod 写入的 key,B Pod 完全不知道。
> 单纯本地登记表会让窗口能力跨实例失效。

解法:**Redis 主库自己当共享登记表**。

```java
// 写
public void markWritten(String key) {
    String normalized = normalize(key);
    l1Cache.put(normalized, Boolean.TRUE);    // L1 本地命中,本 Pod 后续读零网络开销

    String flagKey = keyPrefix + normalized;
    try {
        masterConnection.sync().set(flagKey, "1", SetArgs.Builder.px(consistencyWindow.toMillis()));
        // ↑ Redis 主库标记 key,跨 Pod 共享,TTL 自动到期
    } catch (RedisException ex) {
        log.warn("Mark consistency window flag failed in Redis. key={}", normalized, ex);
        // 标记失败不影响业务写;退化为本地窗口而已
    }
}

// 读
public boolean shouldReadFromMaster(String key) {
    String normalized = normalize(key);

    if (l1Cache.getIfPresent(normalized) != null) {
        return true;                          // L1 命中,直接返回
    }

    String flagKey = keyPrefix + normalized;
    try {
        Long exists = masterConnection.sync().exists(flagKey);
        boolean inWindow = exists != null && exists > 0;
        if (inWindow) {
            l1Cache.put(normalized, Boolean.TRUE);   // L2 命中回填 L1
        }
        return inWindow;
    } catch (RedisException ex) {
        log.warn("Check consistency window flag failed, fallback to MASTER. key={}", normalized, ex);
        return true;                          // ← 关键:Redis 不可用时保守走主
    }
}
```

**为什么本地还要 L1?** 在窗口期(几百毫秒)内,同一个 key 在同一个 Pod 通常会被反复读。
L1 命中后省掉一次 Redis EXISTS,把热路径开销压回到 LOCAL 模式水平。

**完整流程图:**

```
        ┌────────────────────────┐
        │ 业务: SET user:1001 alice  │
        └─────────────┬──────────┘
                      │
            ┌─────────▼──────────┐
            │  Lettuce → 主库:    │
            │  SET user:1001 ... │
            └─────────┬──────────┘
                      │
        ┌─────────────▼─────────────────┐
        │ markWritten("user:1001")      │
        │ ┌───────────────────────────┐ │
        │ │ L1 Caffeine: PUT          │ │
        │ │ L2 Redis:                 │ │
        │ │   SET _rw:flag:user:1001  │ │
        │ │       1 PX 800            │ │
        │ └───────────────────────────┘ │
        └───────────────────────────────┘

           ... 100ms 后,另一个 Pod ...

        ┌────────────────────────┐
        │ 业务: GET user:1001    │
        └─────────────┬──────────┘
                      │
        ┌─────────────▼─────────────────┐
        │ shouldReadFromMaster?          │
        │ ┌───────────────────────────┐ │
        │ │ L1 Caffeine: 未命中 (新Pod) │ │
        │ │ L2 Redis EXISTS _rw:flag:  │ │
        │ │   user:1001 → 1 (存在)    │ │
        │ │ 回填 L1                     │ │
        │ └───────────────────────────┘ │
        │ → 返回 true                    │
        └─────────────┬─────────────────┘
                      │
        ┌─────────────▼──────────┐
        │ RoutePlanner: MASTER  │
        │ Lettuce → 主库 GET    │
        │ → 返回最新值 alice     │
        └────────────────────────┘
```

### 4.6 配置切换

只要改一行配置就能在两种模式之间切换,代码层完全不感知:

```yaml
# 单实例
app.redis.rw.consistency-window-mode: LOCAL

# 多实例 / K8s
app.redis.rw.consistency-window-mode: SHARED
```

切换逻辑在 [RedisReadWriteConfiguration:215-232](../src/main/java/com/redisdome/redis/rw/config/RedisReadWriteConfiguration.java#L215-L232):

```java
@Bean
public RedisConsistencyWindowRegistry redisConsistencyWindowRegistry(
        RedisReadWriteProperties properties, Clock clock,
        @Qualifier("redisMasterRouteConnection")
                StatefulRedisConnection<String, String> masterConn) {
    return switch (properties.getConsistencyWindowMode()) {
        case LOCAL -> new LocalConsistencyWindowRegistry(
                properties.getConsistencyWindow(),
                properties.getConsistencyWindowMaxSize(),
                clock);
        case SHARED -> new SharedConsistencyWindowRegistry(
                properties.getConsistencyWindow(),
                properties.getConsistencyWindowMaxSize(),
                properties.getConsistencyWindowKeyPrefix(),
                masterConn);
    };
}
```

### 4.7 WAIT 辅助手段

[LettuceRedisReadWriteOperations:175-189](../src/main/java/com/redisdome/redis/rw/lettuce/LettuceRedisReadWriteOperations.java#L175-L189) 在写操作之后可选执行 Redis 的 `WAIT` 命令:

```java
private void waitForReplicaAckIfNecessary(RedisCommands<String, String> master) {
    int waitReplicas = properties.getWaitReplicas();
    if (waitReplicas <= 0) {
        return;
    }
    long timeoutMillis = ...;
    Long acks = master.waitForReplication(waitReplicas, timeoutMillis);
    if (acks == null || acks < waitReplicas) {
        log.warn("Redis WAIT did not reach expected replica count. ...");
    }
}
```

**重要提醒(写在 Javadoc 里):** WAIT **不能** 把 Redis 变成强一致系统,
Sentinel 故障切换中 WAIT 计数也不可靠。它只是降低读到旧数据的概率,真正的一致性保护还是靠登记表。
默认配置里 `wait-replicas: 0`(关闭),只在对一致性极敏感的写操作上选择性开启。

---

## 5. 哨兵机制是怎么对接的

### 5.1 哨兵集群的作用

```
                ┌──────────┐    ┌──────────┐    ┌──────────┐
                │Sentinel-1│───▶│Sentinel-2│───▶│Sentinel-3│
                └────┬─────┘    └────┬─────┘    └────┬─────┘
                     │ 监控           │ 监控          │ 监控
                     ▼                ▼               ▼
                ┌─────────────────────────────────────────┐
                │        Redis Master (6379)              │
                └────────────────┬────────────────────────┘
                                 │ 主从复制
                ┌────────────────┴────────────────┐
                ▼                                 ▼
            ┌────────┐                       ┌────────┐
            │Replica1│                       │Replica2│
            └────────┘                       └────────┘
```

哨兵集群(通常 3 个或 5 个)做三件事:

1. **监控** —— 定期 PING 主从节点
2. **通知** —— 通过 Pub/Sub 把拓扑变化广播给客户端
3. **故障转移** —— 主节点宕机时,过半哨兵投票选出新主

客户端只需要知道哨兵地址,**不需要知道主节点地址**。哨兵会动态告诉客户端"现在主在哪"。

### 5.2 客户端连接构建

切换到哨兵模式只需要一个配置项:

```yaml
app.redis.rw.topology: SENTINEL
app.redis.rw.sentinel.master-id: mymaster
app.redis.rw.sentinel.nodes:
  - localhost:26379
  - localhost:26380
  - localhost:26381
```

[RedisReadWriteConfiguration:131-160](../src/main/java/com/redisdome/redis/rw/config/RedisReadWriteConfiguration.java#L131-L160) 根据拓扑模式构造不同形态的 `RedisURI`:

```java
@Bean
public List<RedisURI> redisNodeUris(RedisReadWriteProperties properties) {
    return switch (properties.getTopology()) {
        case STANDALONE -> buildStandaloneUris(properties);          // 多 URI 列表
        case SENTINEL -> List.of(buildSentinelUri(properties.getSentinel()));  // 单 URI
    };
}

private static RedisURI buildSentinelUri(SentinelProperties sentinel) {
    RedisURI.Builder builder = RedisURI.builder()
            .withSentinelMasterId(sentinel.getMasterId());
    for (String node : sentinel.getNodes()) {
        String[] parts = node.split(":");
        String host = parts[0].trim();
        int port = Integer.parseInt(parts[1].trim());
        if (sentinel.getSentinelPassword() != null && !sentinel.getSentinelPassword().isBlank()) {
            builder.withSentinel(host, port, sentinel.getSentinelPassword());
        } else {
            builder.withSentinel(host, port);
        }
    }
    if (sentinel.getPassword() != null && !sentinel.getPassword().isBlank()) {
        builder.withPassword(sentinel.getPassword().toCharArray());
    }
    return builder.build();
}
```

注意几个关键点:

- **`master-id` 必须与哨兵端 `sentinel monitor <name> ...` 的 name 一致**,否则哨兵不知道你要找哪个主
- **数据节点密码和哨兵密码是分开的**(Redis 5.0.1+ 哨兵自身支持 ACL),所以有 `password` 和 `sentinelPassword` 两个字段
- **至少 3 个哨兵**才能形成 quorum=2 的可靠集群,2 个哨兵在网络分区时会脑裂

### 5.3 拓扑订阅与自动 failover

`MasterReplica.connect(client, codec, sentinelUri)` 这一行做了大量工作
([RedisReadWriteConfiguration:191-200](../src/main/java/com/redisdome/redis/rw/config/RedisReadWriteConfiguration.java#L191-L200)):

```java
private static StatefulRedisMasterReplicaConnection<String, String> openMasterReplica(
        RedisClient client, List<RedisURI> uris) {
    if (uris.size() == 1) {
        // SENTINEL 模式:Lettuce 会向哨兵询问主从地址,并订阅 +switch-master 频道
        return MasterReplica.connect(client, StringCodec.UTF8, uris.get(0));
    }
    // STANDALONE 模式:静态拓扑,Lettuce 探测每个 URI 的角色
    return MasterReplica.connect(client, StringCodec.UTF8, uris);
}
```

Lettuce 在 SENTINEL 模式下:

1. **首次连接** —— 向任一可达哨兵执行 `SENTINEL get-master-addr-by-name <master-id>`,拿到主节点地址
2. **拓扑订阅** —— 订阅哨兵的 Pub/Sub 频道(`+switch-master`、`+sdown`、`+odown`)
3. **故障感知** —— 主节点 failover 时,Lettuce 收到事件,断开旧主连接,连接新主
4. **业务无感** —— 业务侧仍然调用 `masterRouteConnection.sync().set(...)`,底层连接已经替换成新主

整个过程不需要重启应用,不需要修改配置,不需要业务代码处理。

### 5.4 Docker 一键启动哨兵集群

项目自带 1 主 + 2 从 + 3 哨兵的 docker-compose:[docker/redis-sentinel/docker-compose.yml](../docker/redis-sentinel/docker-compose.yml)

```bash
docker compose -f docker/redis-sentinel/docker-compose.yml up -d
```

验证 failover:

```bash
# 1. 看哨兵当前认为的主节点地址
docker exec rs-sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name mymaster
# 期望: redis-master 6379

# 2. 模拟主节点宕机
docker exec rs-redis-master redis-cli DEBUG sleep 30

# 3. 5 秒后哨兵触发 failover,看日志
docker logs rs-sentinel-1 -f
# 期望看到 +sdown / +odown / +switch-master 事件

# 4. 再次查询新主地址
docker exec rs-sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name mymaster
# 期望返回某个原从节点的地址
```

更详细的步骤见 [docker/redis-sentinel/README.md](../docker/redis-sentinel/README.md)。

---

## 6. 从节点熔断:防止单点故障雪崩

### 6.1 为什么需要熔断

读写分离最容易出问题的是从节点:

- 单从慢查询 → 该从节点的读响应变慢
- 网络抖动 → 连接超时
- 复制阻塞 → 数据不一致

如果让所有读请求一直打到挂掉的从节点,每次都要等到 `commandTimeout` 才 fallback,业务读链路被拖到 **几秒级别**,然后触发上游业务的级联超时,最终雪崩。

### 6.2 Resilience4j CircuitBreaker 集成

熔断器有三态:

```
   ┌───────────┐  失败率 ≥ 阈值     ┌──────┐
   │  CLOSED   │ ────────────────▶ │ OPEN │
   │  正常工作  │                   │ 全部fallback│
   └─────▲─────┘                   └───┬──┘
         │                              │ 等待 wait-duration
         │                              ▼
         │  探测成功率 ≥ 阈值       ┌────────────┐
         └─────────────────────── │ HALF_OPEN  │
                                  │ 放少量探测请求│
                                  └────────────┘
```

[LettuceRedisReadWriteOperations:147-167](../src/main/java/com/redisdome/redis/rw/lettuce/LettuceRedisReadWriteOperations.java#L147-L167) 把熔断器套在从节点读上:

```java
private String readFromReplica(String key) {
    Supplier<String> readSupplier = () -> replicaRouteConnection.sync().get(key);

    // 熔断未启用时直接调用,保持最低延迟
    if (!properties.getCircuitBreaker().isEnabled()) {
        try {
            return readSupplier.get();
        } catch (RedisException ex) {
            return fallbackOrRethrow(key, ex);
        }
    }

    // 熔断启用时由 Resilience4j 包装,自动统计耗时和失败率
    Supplier<String> decorated = CircuitBreaker.decorateSupplier(replicaCircuitBreaker, readSupplier);
    try {
        return decorated.get();
    } catch (CallNotPermittedException ex) {
        // 熔断器 OPEN: 直接 fallback 不打从节点
        log.warn("Replica circuit breaker is OPEN, fallback to MASTER. key={}", key);
        return fallbackOrRethrow(key, ex);
    } catch (RedisException ex) {
        return fallbackOrRethrow(key, ex);
    }
}

private String fallbackOrRethrow(String key, RuntimeException originalException) {
    if (properties.isFallbackToMasterWhenReplicaUnavailable()) {
        log.warn("Replica read failed, fallback to MASTER. key={}", key, originalException);
        return masterRouteConnection.sync().get(key);
    }
    throw originalException;
}
```

熔断阈值都是配置项,见 [CircuitBreakerProperties](../src/main/java/com/redisdome/redis/rw/config/CircuitBreakerProperties.java):

```yaml
app.redis.rw.circuit-breaker:
  failure-rate-threshold: 50         # 失败率超 50% 熔断
  slow-call-rate-threshold: 100      # 慢调用比例 100% 熔断
  slow-call-duration-threshold: 500ms # 超过 500ms 算慢调用
  minimum-number-of-calls: 20         # 滑动窗口至少 20 次调用才统计
  sliding-window-size: 50             # 滑动窗口大小
  wait-duration-in-open-state: 10s    # OPEN 状态停留 10s
  permitted-number-of-calls-in-half-open-state: 5  # 半开放 5 次探测
```

[RedisReadWriteConfiguration:241-260](../src/main/java/com/redisdome/redis/rw/config/RedisReadWriteConfiguration.java#L241-L260) 显式声明 **只把 Redis 链路异常计为失败**,业务异常(比如反序列化错误)不影响熔断状态:

```java
.recordException(throwable -> throwable instanceof io.lettuce.core.RedisException)
```

---

## 7. 全链路代码走查

### 7.1 一次 SET 调用的完整流程

```java
operations.set("order:202604261001", json, Duration.ofMinutes(5));
```

```
1. LettuceRedisReadWriteOperations.set(key, value, ttl)
   │
2. ├─ requireKey(key)                      参数校验
   │
3. ├─ masterRouteConnection.sync()         拿到主连接的同步命令对象
   │   (ReadFrom.UPSTREAM 保证写命令打到主)
   │
4. ├─ master.set(key, value, PX 300000)    Lettuce 发送 SET key value PX 300000
   │
5. ├─ waitForReplicaAckIfNecessary(master)  可选: 执行 WAIT
   │   (默认 wait-replicas=0 时直接返回,什么都不做)
   │
6. └─ consistencyWindowRegistry.markWritten(key)
        │
        ├─ LOCAL 模式: Caffeine.put(key, TRUE)         (零网络开销)
        │
        └─ SHARED 模式:
            ├─ L1 Caffeine.put(key, TRUE)
            └─ master.set("_rw:flag:" + key, "1", PX 800)  (跨实例共享)
```

### 7.2 一次 GET 调用的完整流程

```java
Optional<String> v = operations.get("order:202604261001");  // 默认 RYW
```

```
1. LettuceRedisReadWriteOperations.get(key, READ_YOUR_WRITES)
   │
2. ├─ routePlanner.selectForRead(key, READ_YOUR_WRITES)
   │   │
   │   └─ consistencyWindowRegistry.shouldReadFromMaster(key)
   │       │
   │       ├─ LOCAL: Caffeine.getIfPresent(key) != null
   │       │
   │       └─ SHARED: L1 命中? → 是,返回 true
   │                   否 → master.exists("_rw:flag:" + key) > 0?
   │                          是,回填 L1,返回 true
   │                          否,返回 false
   │
3. ├─ 路由结果是 MASTER (在窗口内):
   │   └─ masterRouteConnection.sync().get(key)
   │       (ReadFrom.UPSTREAM 强制读主,数据一定最新)
   │
   └─ 路由结果是 REPLICA (窗口外):
       │
       └─ readFromReplica(key)
           │
           ├─ 熔断启用?
           │   │
           │   ├─ 是,CircuitBreaker.decorateSupplier(...).get()
           │   │   │
           │   │   ├─ CB CLOSED → replicaRouteConnection.sync().get(key)
           │   │   │   (ReadFrom.REPLICA_PREFERRED 优先打从,所有从挂时自动 fallback 主)
           │   │   │
           │   │   ├─ CB OPEN → 抛 CallNotPermittedException
           │   │   │   → fallbackOrRethrow(key, ex)
           │   │   │     → 走 master.get(key)
           │   │   │
           │   │   └─ 抛 RedisException → CB 记录失败 → fallbackOrRethrow
           │   │
           │   └─ 否,直接 replicaRouteConnection.sync().get(key)
           │
           └─ 返回值 → Optional.ofNullable(value)
```

### 7.3 各层"边界"分析

| 层 | 决策依据 | 副作用 | 异常处理 |
|---|---|---|---|
| `api/` | 接口定义 | 无 | 不抛 |
| `routing/` | 输入参数 + Registry 查询 | 无网络 IO | 不抛 |
| `consistency/LOCAL` | Caffeine 状态 | 改本地 Map | 不抛 |
| `consistency/SHARED` | Caffeine + Redis EXISTS | 改 Redis、改 L1 | 失败时保守返回 true |
| `lettuce/` | 路由结果 + CB 状态 | Redis 命令 | CB 记失败,业务异常上抛 |

每层都有清晰的副作用边界和异常处理策略,这是企业级代码可维护性的核心。

---

## 8. 配置参考

完整配置文件见 [src/main/resources/application.yml](../src/main/resources/application.yml)。

### 单实例部署(开发 / 测试)

```yaml
app:
  redis:
    rw:
      topology: STANDALONE
      master-uri: redis://localhost:6379
      replica-uris:
        - redis://localhost:6380
        - redis://localhost:6381
      consistency-window-mode: LOCAL
```

### 多 Pod 部署(K8s 生产)

```yaml
app:
  redis:
    rw:
      topology: STANDALONE
      master-uri: redis://redis-primary.prod:6379
      replica-uris:
        - redis://redis-replica-1.prod:6379
        - redis://redis-replica-2.prod:6379
      consistency-window-mode: SHARED      # ← 关键: 跨 Pod 共享窗口
      consistency-window: 1s
```

### 哨兵高可用部署

```yaml
app:
  redis:
    rw:
      topology: SENTINEL                   # ← 切换到哨兵
      sentinel:
        master-id: mymaster
        nodes:
          - sentinel-1.prod:26379
          - sentinel-2.prod:26379
          - sentinel-3.prod:26379
        password: ${REDIS_DATA_PASSWORD}    # 数据节点密码
        sentinel-password: ${REDIS_SENTINEL_PASSWORD}  # 哨兵密码
      consistency-window-mode: SHARED
      circuit-breaker:
        enabled: true
```

---

## 9. 部署与验证

### 9.1 启动主从拓扑

```bash
docker compose -f docker/redis-replication/docker-compose.yml up -d
```

[详细文档](../docker/redis-replication/README.md) 包含端口映射、验证命令。

### 9.2 启动哨兵拓扑

```bash
docker compose -f docker/redis-sentinel/docker-compose.yml up -d
```

[详细文档](../docker/redis-sentinel/README.md) 包含 failover 演练步骤。

### 9.3 跑测试

```bash
# 单元测试(无需 Docker)
mvn test
# 期望: Tests run: 10, Failures: 0

# 集成测试(需要 Docker)
mvn -Dtest='*IT' test
```

集成测试 [LettuceRedisReadWriteOperationsIT](../src/test/java/com/redisdome/redis/rw/lettuce/LettuceRedisReadWriteOperationsIT.java) 用 Testcontainers 启动真实 Redis 主从,验证:

- SET → STRONG GET 端到端
- 一致性窗口在 RYW 下生效
- DEL 后立即 STRONG GET 读不到
- EVENTUAL 读从库

---

## 10. 已知限制与扩展方向

### 当前实现没有覆盖的场景

| 场景 | 当前限制 | 扩展方向 |
|---|---|---|
| Redis Cluster(分片) | 不支持,只支持单分片主从 | 加 `RedisTopologyMode.CLUSTER`,用 Lettuce 的 `RedisClusterClient` |
| 批量 / Pipeline | 接口只暴露 String GET/SET/DEL | 加 `mset`/`mget`/`pipeline` 方法 |
| 异步 / Reactive | 仅 sync 阻塞接口 | 暴露 `RedisAsyncCommands` / Reactor `Mono` |
| 注解式声明一致性 | 调用点显式传枚举 | `@RedisRead(STRONG)` + AOP |
| 监控指标 | 无 | 加 Micrometer:命令耗时、主从命中率、CB 状态、窗口命中率 |
| RYW Replication Offset Token | 用标记 key 模拟 | 改用 `INFO replication` 的 master_repl_offset / slave_repl_offset 精准比对 |

### 时间窗口的根本限制

无论 LOCAL 还是 SHARED 模式,**都是基于 TTL 的概率性方案**。窗口长度需要根据实际的主从复制延迟来设定:

- 同机房同可用区:几毫秒到几十毫秒,推荐 200ms - 500ms
- 跨可用区:几十到几百毫秒,推荐 800ms - 2s
- 跨地域:数百毫秒到秒级,推荐 2s+

窗口太短:可能从节点还没同步,窗口已经过期,读到旧值
窗口太长:大量读请求被强制打到主库,失去读写分离的意义

**根本解决方案是 Replication Offset Token**(GCP MemoryStore、AWS ElastiCache 推荐):

```
写: 主库返回 master_repl_offset = 12345
   → 客户端记录 (key, 12345)
读: 查从库 slave_repl_offset 是否 >= 12345
   → 是: 读从库,数据已同步
   → 否: 读主库
```

这是更精准的方案,代价是要在每次写后查 INFO,每次读前查 INFO。本项目暂未实现,作为下一阶段优化方向。

---

## 附:常见问题排查

| 现象 | 可能原因 | 排查方向 |
|---|---|---|
| 写完立刻读到旧值 | 多 Pod 部署仍用 LOCAL 模式 | 切到 SHARED 模式 |
| 从库挂了所有读卡死 | `command-timeout` 没配置 | 设 `command-timeout: 2s` |
| 哨兵切换后写失败 | 用了 STANDALONE 模式硬编码 master | 切到 SENTINEL 模式 |
| 一致性窗口表 OOM | 用了老版本的 ConcurrentHashMap | 升到 Caffeine 实现(本项目已修) |
| 熔断没触发 | `minimum-number-of-calls` 太大 | 调小阈值,或增大窗口流量 |
| 中文注释乱码 | IDE 用 GBK 解析 .properties | 已改为 application.yml,IDE 自动按 UTF-8 |

---

> 这套实现的设计哲学:**把每一层做薄,每一层只做一件事。** 当生产环境出问题时,
> 你能直接定位到出事那一层(路由?窗口?连接?熔断?),而不是在一个 800 行的"万能客户端"里捞针。
