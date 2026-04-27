# Docker 部署 Redis Cluster(分片集群)

这个目录提供企业生产标配的 **3 主 + 3 从** Redis Cluster 拓扑,16384 槽位由 3 个 master 均分,每个 master 配 1 个 replica。

适合演示 `app.redis.topology=CLUSTER` 模式下客户端如何对接 Cluster。

## 与 sentinel / replication 的区别

| 拓扑 | 数据分片 | 容量上限 | 主备切换 | 适用 |
|---|---|---|---|---|
| `redis-replication` | ❌ 单分片 | 单机内存 | 手动 | 学习、测试 |
| `redis-sentinel` | ❌ 单分片 | 单机内存 | 自动(哨兵) | 中小规模 HA |
| `redis-cluster` | ✅ 多分片 | 多机内存合计 | 自动(主从对内部切换) | 大规模生产 |

Cluster 是 Redis 唯一的官方水平扩展方案,数据按 `CRC16(key) % 16384` 分到不同 master。

## 拓扑结构

| 容器 | 角色 | 宿主机端口 | 集群总线端口 |
| --- | --- | --- | --- |
| `rs-cluster-1` | 初始 master 1 | `7001` | `17001` |
| `rs-cluster-2` | 初始 master 2 | `7002` | `17002` |
| `rs-cluster-3` | 初始 master 3 | `7003` | `17003` |
| `rs-cluster-4` | 初始 replica  | `7004` | `17004` |
| `rs-cluster-5` | 初始 replica  | `7005` | `17005` |
| `rs-cluster-6` | 初始 replica  | `7006` | `17006` |

> 注:Redis 自动在 1-6 之间配主从对,实际分配关系启动后用 `CLUSTER NODES` 查看。

## 启动

```powershell
docker compose -f .\docker\redis-cluster\docker-compose.yml up -d
```

启动包含一个 `cluster-init` 一次性容器,会自动执行:

```bash
redis-cli --cluster create 127.0.0.1:7001 127.0.0.1:7002 127.0.0.1:7003 \
                           127.0.0.1:7004 127.0.0.1:7005 127.0.0.1:7006 \
                           --cluster-replicas 1
```

## 验证集群已建好

```powershell
# 1. 查看集群状态
docker exec rs-cluster-1 redis-cli -p 7001 cluster info
# 期望: cluster_state:ok, cluster_slots_ok:16384

# 2. 查看节点拓扑
docker exec rs-cluster-1 redis-cli -p 7001 cluster nodes
# 期望: 3 个 master,3 个 slave,槽位区间清晰
```

## 验证读写分片

```powershell
# 写入(集群模式必须用 -c 参数,客户端会自动跟随 MOVED 重定向)
docker exec -it rs-cluster-1 redis-cli -c -p 7001 set foo bar
# 输出: OK,可能伴随 -> Redirected to slot [12182] located at 127.0.0.1:7003

# 读取
docker exec -it rs-cluster-1 redis-cli -c -p 7001 get foo
# 输出: bar
```

## 应用如何对接

`application.yml`:

```yaml
app:
  redis:
    topology: CLUSTER
    cluster:
      nodes:
        - redis://localhost:7001
        - redis://localhost:7002
        - redis://localhost:7003
      max-redirects: 5
      topology-refresh-period: 30s
      adaptive-refresh: true
```

应用启动后:
1. Lettuce 用其中任一 seed 节点拿 `CLUSTER NODES` 发现完整拓扑。
2. 订阅集群拓扑变化(扩缩容 / failover)。
3. 每次写命令按 `CRC16(key) % 16384` 路由到对应 master 分片。
4. 读命令按 `ReadFrom` 策略决定打 master 还是 replica。
5. 收到 `MOVED` / `ASK` 重定向时自动跟随,业务无感。

### 跨槽多 key 操作

Cluster 模式下,`MGET`/`MULTI`/Lua 脚本要求所有 key 必须在同一槽位,否则报 `CROSSSLOT`。
解法是用 **hash tag** 把希望共槽的 key 框起来:

```
SET {user:1001}:profile  ...
SET {user:1001}:cart     ...
MGET {user:1001}:profile {user:1001}:cart   # 同一个 slot,可以共操作
```

`{user:1001}` 之外的部分参与不参与 hash 计算,只有 `{}` 内的部分参与。

## 验证 failover

```powershell
# 1. 找出某个 master,例如 7001 对应的 slave 是谁
docker exec rs-cluster-1 redis-cli -p 7001 cluster nodes | grep slave

# 2. 杀掉这个 master
docker stop rs-cluster-1

# 3. 等 5-10 秒,该 slave 自动晋升为新 master
docker exec rs-cluster-2 redis-cli -p 7002 cluster nodes
# 期望看到原 slave 的角色变成了 master,接管了旧 master 的槽位
```

## 停止

```powershell
docker compose -f .\docker\redis-cluster\docker-compose.yml down -v
```

## 注意事项

- `cluster-announce-ip 127.0.0.1` 是为了让 Lettuce(从 host 上连)拿到的节点地址是 `127.0.0.1:70xx` 而不是容器内 IP,否则跨槽位重定向会失败。生产部署时改成节点的真实可路由地址。
- 学习/本地用,生产建议把 6 个节点分布在 6 台不同物理机上避免单点。
- Redis Cluster **不支持多 DB**,只能用 db 0。
- 多 key 操作要么用 hash tag 共槽,要么用客户端层的批量并发(Lettuce 的 RedisAdvancedClusterCommands 支持自动按 slot 拆分批量请求)。
