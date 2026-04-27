# Docker 部署 Redis 主从复制

这个目录用于在本地 Docker 中启动一个 Redis 主节点和两个 Redis 从节点，方便学习和验证 Redis 主从复制的实际过程。

## 拓扑结构

| 容器 | 角色 | 宿主机端口 | 容器端口 |
| --- | --- | --- | --- |
| `redis-master` | 主节点 | `6379` | `6379` |
| `redis-replica-1` | 从节点 | `6380` | `6379` |
| `redis-replica-2` | 从节点 | `6381` | `6379` |

两个从节点都会通过下面的 Redis 参数跟随主节点：

```bash
redis-server --replicaof redis-master 6379
```

在 Docker Compose 创建的内部网络中，`redis-master` 会解析到主节点容器。

## 启动

```powershell
docker compose -f .\docker\redis-replication\docker-compose.yml up -d
```

## 验证主从复制

查看主节点复制状态：

```powershell
docker exec redis-master redis-cli info replication
```

正常情况下可以看到类似内容：

```text
role:master
connected_slaves:2
```

向主节点写入测试数据：

```powershell
docker exec redis-master redis-cli SET docker:replication:test ok-from-master
```

分别从两个从节点读取测试数据：

```powershell
docker exec redis-replica-1 redis-cli GET docker:replication:test
docker exec redis-replica-2 redis-cli GET docker:replication:test
```

两个从节点都应该返回：

```text
ok-from-master
```

这说明主节点写入的数据已经同步到了两个从节点。

## 停止

停止容器，但保留 Redis 数据卷：

```powershell
docker compose -f .\docker\redis-replication\docker-compose.yml down
```

停止容器，并删除 Redis 持久化数据：

```powershell
docker compose -f .\docker\redis-replication\docker-compose.yml down -v
```

## 说明

这个配置为了方便本地学习，关闭了 Redis 的 protected mode。它只适合本地开发和实验，不要直接暴露到不可信网络。

如果用于生产环境，需要额外配置密码认证、网络访问限制、持久化策略、监控告警和高可用方案。
