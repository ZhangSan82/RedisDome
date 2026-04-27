package com.redisdome.api;

/**
 * 多级缓存:在 {@link DistributedCache} 之上叠加本地 L1 + 熔断 + 待修复机制。
 *
 * <p>读链路:</p>
 * <pre>
 *     get(key)
 *        ├─ 1. 查本地 L1 (Caffeine)        → 命中直接返回
 *        ├─ 2. 查待修复表                   → 命中则返回新值/null,跨过 Redis
 *        ├─ 3. 检查熔断器                   → OPEN 则跳过 Redis,直接回源
 *        ├─ 4. 走 DistributedCache (Redis) → 正常路径
 *        └─ 5. 回源(loader)                → 上面都失败时
 * </pre>
 *
 * <p>写链路:</p>
 * <pre>
 *     put(key, value)
 *        ├─ 1. 写 Redis(熔断/失败时记录待修复 UPSERT)
 *        └─ 2. 写本地 L1(总是成功)
 * </pre>
 *
 * <p>核心价值:Redis 半故障 / 网络抖动期间业务读路径不被拖垮,
 * Redis 恢复后未完成的写自动回放,避免数据双写不一致。</p>
 */
public interface MultistageCache extends DistributedCache {

    /**
     * 仅失效本地 L1。预留给未来多节点广播失效的场景。
     */
    void invalidateLocal(String key);

    /**
     * 本地缓存是否实际启用。
     *
     * <p>有可能配置为启用但所有命名空间都关闭,这种情况下 isLocalCacheEnabled() 返回 false。</p>
     */
    boolean isLocalCacheEnabled();

    /**
     * 当前 Redis 熔断器状态字符串,用于运维面板和告警。
     *
     * @return CLOSED / OPEN / HALF_OPEN
     */
    String getCircuitBreakerState();
}
