package com.redisdome.client.lettuce;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.StatefulRedisConnection;
import java.util.Objects;

/**
 * standalone / sentinel / master-replica 拓扑下的 {@link LettuceCommandAdapter} 实现。
 *
 * <p>底层是一条普通 {@link StatefulRedisConnection}(可以是 MasterReplica 包装的)。
 * 所有命令直接走 {@code connection.sync()}。</p>
 */
public class StandaloneCommandAdapter implements LettuceCommandAdapter {

    private final StatefulRedisConnection<String, String> connection;

    public StandaloneCommandAdapter(StatefulRedisConnection<String, String> connection) {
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
        return connection.sync().waitForReplication(replicas, timeoutMillis);
    }

    @Override
    public <T> T eval(String script, ScriptOutputType outputType, String[] keys, String... args) {
        return connection.sync().eval(script, outputType, keys, args);
    }
}
