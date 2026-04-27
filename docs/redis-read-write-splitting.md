# Redis 读写分离实现说明

## 目标

本实现模拟企业生产项目里常见的 Redis 主从读写分离模式：

1. 写请求固定写入主节点。
2. 普通读请求优先读取从节点，提升整体读吞吐。
3. 写后短时间内读取同一个 key 时，自动回主节点读取，解决主从异步复制带来的时间窗口问题。
4. 对强一致场景提供显式主库读能力。
5. 从节点异常时，可以自动降级读主库，保证可用性。

## 核心代码位置

| 文件 | 作用 |
| --- | --- |
| `src/main/java/com/redisdome/redis/rw/RedisReadWriteOperations.java` | 业务侧使用的统一 Redis 读写接口 |
| `src/main/java/com/redisdome/redis/rw/LettuceRedisReadWriteOperations.java` | 基于 Lettuce 的读写分离客户端实现 |
| `src/main/java/com/redisdome/redis/rw/RedisRoutePlanner.java` | Redis 读写路由决策器 |
| `src/main/java/com/redisdome/redis/rw/RedisConsistencyWindowRegistry.java` | 写后读一致性窗口登记表 |
| `src/main/java/com/redisdome/redis/rw/ReadConsistency.java` | 读一致性级别定义 |
| `src/main/java/com/redisdome/redis/rw/RedisReadWriteProperties.java` | 配置属性 |
| `src/main/java/com/redisdome/redis/rw/RedisReadWriteConfiguration.java` | Spring Boot Bean 装配 |

## 时间窗口问题是什么

Redis 主从复制默认是异步复制。业务写入主节点成功后，数据同步到从节点需要一个很短的传播时间。

如果这个时间窗口内立刻从从节点读取同一个 key，就可能发生：

```text
T1: 写主库 SET user:1001 newValue，主库写入成功
T2: 从库还没复制完成
T3: 应用读从库 GET user:1001
T4: 读到了 oldValue 或 null
```

这就是读写分离最常见的“写后读不一致”问题。

## 本实现怎么解决时间窗口问题

核心策略是“写后读主窗口”：

1. 写入或删除 Redis 时，先写主节点。
2. 写成功后，把这个 key 记录到 `RedisConsistencyWindowRegistry`。
3. 记录内容是：这个 key 在未来一小段时间内必须读主库。
4. 默认窗口配置是 `800ms`。
5. 窗口内读取同一个 key 时，`RedisRoutePlanner` 返回 `MASTER`。
6. 窗口过期后，读请求重新走从节点。

关键代码：

```java
// 写入成功后登记一致性窗口
consistencyWindowRegistry.markWritten(key);

// 读请求路由判断
if (targetConsistency == ReadConsistency.READ_YOUR_WRITES
        && consistencyWindowRegistry.shouldReadFromMaster(key)) {
    return RedisNodeRole.MASTER;
}
return RedisNodeRole.REPLICA;
```

删除操作也会登记窗口，因为删除后如果马上读从库，从库可能还没有同步删除命令，仍然读到旧值。

## 读写分离是怎么实现的

业务不直接操作某个 Redis 节点，而是注入统一接口：

```java
private final RedisReadWriteOperations redis;
```

写路径固定走主节点：

```java
redis.set("user:1001", "newValue");
redis.delete("user:1001");
```

内部实现：

```java
RedisCommands<String, String> commands = masterCommands();
commands.set(key, value);
consistencyWindowRegistry.markWritten(key);
```

读路径默认使用 `READ_YOUR_WRITES`：

```java
Optional<String> value = redis.get("user:1001");
```

内部流程：

```text
读请求进入
  |
  v
判断一致性级别
  |
  +-- STRONG：读主库
  |
  +-- READ_YOUR_WRITES：如果 key 在写后窗口内，读主库；否则读从库
  |
  +-- EVENTUAL：直接读从库
```

多个从节点之间使用轮询：

```java
int index = Math.floorMod(replicaCursor.getAndIncrement(), replicaClients.size());
return replicaCommands(index);
```

从节点不可用时，如果开启了降级配置，会自动 fallback 到主节点：

```java
log.warn("Redis replica is unavailable, fallback to master. replicaIndex={}", index, ex);
return masterCommands();
```

## 一致性级别

| 级别 | 路由行为 | 适用场景 |
| --- | --- | --- |
| `EVENTUAL` | 优先读从库 | 非关键展示数据、排行榜、统计缓存 |
| `READ_YOUR_WRITES` | 默认策略，写后窗口内读主库，过期后读从库 | 大部分业务缓存 |
| `STRONG` | 固定读主库 | 支付、库存、登录态、幂等、锁、风控 |

示例：

```java
// 默认：写后读一致
redis.get("user:1001");

// 允许最终一致：读吞吐优先
redis.get("rank:daily", ReadConsistency.EVENTUAL);

// 强一致：固定主库读
redis.get("inventory:sku:1001", ReadConsistency.STRONG);
```

## 配置说明

本地 Docker 主从配置：

```properties
app.redis.rw.enabled=true
app.redis.rw.master-uri=redis://localhost:6379
app.redis.rw.replica-uris[0]=redis://localhost:6380
app.redis.rw.replica-uris[1]=redis://localhost:6381
app.redis.rw.consistency-window=800ms
app.redis.rw.wait-replicas=0
app.redis.rw.wait-timeout=100ms
```

`consistency-window` 不是越大越好。窗口越大，读主库越多，主库压力越高；窗口越小，越可能在复制延迟较高时读到旧值。生产环境通常结合 Redis 复制延迟监控来设置，比如 `300ms` 到 `1500ms`。

## 可选增强：Redis WAIT

配置项 `app.redis.rw.wait-replicas` 用于开启 Redis `WAIT` 命令。

当设置为 `2` 时，写入后会等待两个从节点确认复制，降低后续读从库读到旧值的概率：

```properties
app.redis.rw.wait-replicas=2
app.redis.rw.wait-timeout=100ms
```

这会增加写请求延迟，适合一致性要求较高、但又希望保留从库读能力的场景。

## 生产落地注意事项

1. 单 JVM 内存窗口只能保证“当前应用实例写入后的读一致性”。如果有多个应用实例，需要配合网关一致性 token、请求粘滞、Redis WAIT 或强制主库读。
2. 涉及金额、库存、锁、幂等、防重提交等场景，不建议读从库，直接使用 `ReadConsistency.STRONG`。
3. 从库读适合可容忍短暂旧值的缓存读，不适合强事务语义。
4. 需要监控主从复制延迟、从节点不可用次数、fallback 次数、主库读比例。
5. 生产环境不要在配置文件中明文写密码，使用环境变量或密钥管理系统注入 Redis URI。


