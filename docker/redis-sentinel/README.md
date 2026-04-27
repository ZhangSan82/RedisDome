# Docker 部署 Redis 哨兵集群

这个目录提供一套企业级常见的 **1 主 + 2 从 + 3 哨兵** 拓扑，用于演示 `app.redis.rw.topology=SENTINEL` 模式下客户端如何对接哨兵集群。

## 拓扑结构

| 容器 | 角色 | 宿主机端口 |
| --- | --- | --- |
| `rs-redis-master` | 主节点 | `6379` |
| `rs-redis-replica-1` | 从节点 | `6380` |
| `rs-redis-replica-2` | 从节点 | `6381` |
| `rs-sentinel-1` | 哨兵 | `26379` |
| `rs-sentinel-2` | 哨兵 | `26380` |
| `rs-sentinel-3` | 哨兵 | `26381` |

哨兵 quorum 设置为 `2`，意味着至少要有 2 个哨兵都判定主节点宕机时才会触发自动故障转移。这是生产里典型的过半数原则。

## 启动

```powershell
docker compose -f .\docker\redis-sentinel\docker-compose.yml up -d
```

## 验证拓扑

```powershell
# 1. 查看哨兵看到的主节点地址
docker exec rs-sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name mymaster
# 期望输出：
# 1) "redis-master"
# 2) "6379"

# 2. 查看主节点状态
docker exec rs-redis-master redis-cli info replication
# 应该看到 role:master 和 connected_slaves:2
```

## 验证自动故障转移

```powershell
# 主动让主节点睡一段时间，模拟宕机
docker exec rs-redis-master redis-cli DEBUG sleep 30

# 5 秒后哨兵会判定主节点不可达，开始选举新主
docker logs rs-sentinel-1 -f
# 期望看到 +sdown / +odown / +switch-master 等事件

# 故障转移完成后，再次查询新主地址
docker exec rs-sentinel-1 redis-cli -p 26379 sentinel get-master-addr-by-name mymaster
```

## 应用如何对接

在 `application.properties` 里切到 `SENTINEL` 模式：

```properties
app.redis.rw.topology=SENTINEL
app.redis.rw.sentinel.master-id=mymaster
app.redis.rw.sentinel.nodes[0]=localhost:26379
app.redis.rw.sentinel.nodes[1]=localhost:26380
app.redis.rw.sentinel.nodes[2]=localhost:26381
```

应用启动后，Lettuce 会：

1. 向任一可达的哨兵询问 master 地址。
2. 订阅哨兵的 pub/sub 频道，监听拓扑变化。
3. 主备切换时自动断开旧连接、连接新主，业务代码无感。

## 停止

```powershell
docker compose -f .\docker\redis-sentinel\docker-compose.yml down
```
