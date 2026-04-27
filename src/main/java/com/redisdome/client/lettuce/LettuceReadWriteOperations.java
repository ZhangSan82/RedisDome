package com.redisdome.client.lettuce;

import com.redisdome.api.ReadConsistency;
import com.redisdome.api.ReadWriteOperations;
import com.redisdome.client.consistency.ConsistencyWindowRegistry;
import com.redisdome.client.routing.NodeRole;
import com.redisdome.client.routing.RoutePlanner;
import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.lettuce.core.RedisException;
import io.lettuce.core.SetArgs;
import java.time.Duration;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 读写分离客户端的 Lettuce 实现。
 *
 * <p>不依赖具体连接类型,通过 {@link LettuceCommandAdapter} 统一适配
 * standalone / sentinel / cluster 三种拓扑。</p>
 *
 * <p>核心规则:</p>
 * <ol>
 *     <li>写命令固定走 master 适配器(连接的 ReadFrom 设为 UPSTREAM)</li>
 *     <li>读命令先经 {@link RoutePlanner} 决策,再分发到 master / replica 适配器</li>
 *     <li>replica 读经 Resilience4j 熔断器包装,失败可降级到 master</li>
 *     <li>写完登记一致性窗口,保证短时间内读同 key 强制读 master</li>
 *     <li>WAIT 增强可选,默认关闭</li>
 * </ol>
 */
public class LettuceReadWriteOperations implements ReadWriteOperations {

    private static final Logger log = LoggerFactory.getLogger(LettuceReadWriteOperations.class);

    private final LettuceCommandAdapter masterAdapter;
    private final LettuceCommandAdapter replicaAdapter;
    private final ConsistencyWindowRegistry consistencyWindowRegistry;
    private final RoutePlanner routePlanner;
    private final CircuitBreaker replicaCircuitBreaker;

    private final boolean circuitBreakerEnabled;
    private final boolean fallbackToMaster;
    private final int waitReplicas;
    private final long waitTimeoutMillis;

    public LettuceReadWriteOperations(
            LettuceCommandAdapter masterAdapter,
            LettuceCommandAdapter replicaAdapter,
            ConsistencyWindowRegistry consistencyWindowRegistry,
            RoutePlanner routePlanner,
            CircuitBreaker replicaCircuitBreaker,
            boolean circuitBreakerEnabled,
            boolean fallbackToMaster,
            int waitReplicas,
            Duration waitTimeout) {
        this.masterAdapter = Objects.requireNonNull(masterAdapter, "masterAdapter must not be null");
        this.replicaAdapter = Objects.requireNonNull(replicaAdapter, "replicaAdapter must not be null");
        this.consistencyWindowRegistry =
                Objects.requireNonNull(consistencyWindowRegistry, "consistencyWindowRegistry must not be null");
        this.routePlanner = Objects.requireNonNull(routePlanner, "routePlanner must not be null");
        this.replicaCircuitBreaker =
                Objects.requireNonNull(replicaCircuitBreaker, "replicaCircuitBreaker must not be null");
        this.circuitBreakerEnabled = circuitBreakerEnabled;
        this.fallbackToMaster = fallbackToMaster;
        this.waitReplicas = waitReplicas;
        this.waitTimeoutMillis = waitTimeout == null ? 0 : waitTimeout.toMillis();
    }

    @Override
    public void set(String key, String value) {
        set(key, value, null);
    }

    @Override
    public void set(String key, String value, Duration ttl) {
        requireKey(key);

        if (ttl == null || ttl.isZero() || ttl.isNegative()) {
            masterAdapter.set(key, value);
        } else {
            masterAdapter.set(key, value, SetArgs.Builder.px(ttl.toMillis()));
        }

        waitForReplicaAckIfNecessary();
        consistencyWindowRegistry.markWritten(key);
    }

    @Override
    public Optional<String> get(String key) {
        return get(key, ReadConsistency.READ_YOUR_WRITES);
    }

    @Override
    public Optional<String> get(String key, ReadConsistency consistency) {
        requireKey(key);
        NodeRole role = routePlanner.selectForRead(key, consistency);

        String value = role == NodeRole.MASTER
                ? masterAdapter.get(key)
                : readFromReplica(key);

        return Optional.ofNullable(value);
    }

    @Override
    public boolean delete(String key) {
        requireKey(key);
        Long deleted = masterAdapter.del(key);
        waitForReplicaAckIfNecessary();
        consistencyWindowRegistry.markWritten(key);
        return deleted != null && deleted > 0;
    }

    /**
     * 通过 replica 适配器读取,带熔断保护。
     */
    private String readFromReplica(String key) {
        Supplier<String> readSupplier = () -> replicaAdapter.get(key);

        if (!circuitBreakerEnabled) {
            try {
                return readSupplier.get();
            } catch (RedisException ex) {
                return fallbackOrRethrow(key, ex);
            }
        }

        Supplier<String> decorated = CircuitBreaker.decorateSupplier(replicaCircuitBreaker, readSupplier);
        try {
            return decorated.get();
        } catch (CallNotPermittedException ex) {
            log.warn("Replica circuit breaker is OPEN, fallback to MASTER. key={}", key);
            return fallbackOrRethrow(key, ex);
        } catch (RedisException ex) {
            return fallbackOrRethrow(key, ex);
        }
    }

    private String fallbackOrRethrow(String key, RuntimeException originalException) {
        if (fallbackToMaster) {
            log.warn("Replica read failed, fallback to MASTER. key={}", key, originalException);
            return masterAdapter.get(key);
        }
        throw originalException;
    }

    private void waitForReplicaAckIfNecessary() {
        if (waitReplicas <= 0) {
            return;
        }
        Long acks = masterAdapter.waitForReplication(waitReplicas, waitTimeoutMillis);
        if (acks == null || acks < waitReplicas) {
            log.warn("Redis WAIT did not reach expected replica count. expected={}, actual={}, timeoutMillis={}",
                    waitReplicas, acks, waitTimeoutMillis);
        }
    }

    private static void requireKey(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("redis key must not be blank");
        }
    }

    /**
     * 暴露内部 master 适配器,供上层(例如 SharedConsistencyWindowRegistry)直接使用。
     * 注意只对框架内部友元开放,业务侧不应直接依赖。
     */
    public LettuceCommandAdapter masterAdapter() {
        return masterAdapter;
    }
}
