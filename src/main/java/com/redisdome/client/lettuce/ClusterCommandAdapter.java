package com.redisdome.client.lettuce;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import java.util.Objects;

/**
 * Redis Cluster 拓扑下的 {@link LettuceCommandAdapter} 实现。
 *
 * <p>底层是 {@link StatefulRedisClusterConnection},Lettuce 内部根据 key 的 CRC16
 * 路由到对应的 master 分片;读请求按 ReadFrom 策略决定打 master 还是 replica。</p>
 *
 * <p>WAIT 命令在 cluster 模式语义不同:每个分片独立 ACK,简单实现下我们对当前 key
 * 所在分片做 WAIT,而不是全集群。生产里如果对全分片同步有强诉求,需要业务层显式
 * 控制 WAIT 的范围(可以通过 {@code RedisAdvancedClusterCommands.all()} 节点广播)。</p>
 */
public class ClusterCommandAdapter implements LettuceCommandAdapter {

    private final StatefulRedisClusterConnection<String, String> connection;

    public ClusterCommandAdapter(StatefulRedisClusterConnection<String, String> connection) {
        this.connection = Objects.requireNonNull(connection, "connection must not be null");
    }

    @Override
    public String get(String key) {
        return connection.sync().get(key);
    }

    @Override
    public void set(String key, String value) {
        connection.sync().set(key, value);
    }

    @Override
    public void set(String key, String value, SetArgs args) {
        connection.sync().set(key, value, args);
    }

    @Override
    public Long del(String key) {
        return connection.sync().del(key);
    }

    @Override
    public Long exists(String key) {
        return connection.sync().exists(key);
    }

    @Override
    public Long waitForReplication(int replicas, long timeoutMillis) {
        // cluster 下 WAIT 走 key 所在 master 分片
        return connection.sync().waitForReplication(replicas, timeoutMillis);
    }

    @Override
    public <T> T eval(String script, ScriptOutputType outputType, String[] keys, String... args) {
        // cluster 下要求 keys 全部落在同一 slot(用 hash tag {} 控制)
        return connection.sync().eval(script, outputType, keys, args);
    }
}
