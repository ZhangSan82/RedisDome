package com.redisdome.core;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.redisdome.api.BloomFilter;
import com.redisdome.api.CacheGetFilter;
import com.redisdome.api.CacheGetIfAbsent;
import com.redisdome.api.CacheLoader;
import com.redisdome.api.DistributedCache;
import com.redisdome.api.MultistageCache;
import com.redisdome.local.LocalCacheManager;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import java.time.Duration;
import java.util.Collection;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 多级缓存默认实现。
 *
 * <p>组合 {@link DistributedCache}(Redis 防三毒)+ {@link LocalCacheManager}(本地 L1)
 * + {@link CircuitBreaker}(熔断)+ 待修复表,做四件事:</p>
 *
 * <ol>
 *     <li>读路径优先命中本地缓存,减少 Redis RTT</li>
 *     <li>Redis 半故障时快速熔断,避免每次都等超时</li>
 *     <li>Redis 写失败 / 删失败后,当前节点仍然保持正确语义</li>
 *     <li>Redis 恢复后,自动回放故障期遗留的操作</li>
 * </ol>
 *
 * <p>读链路:本地 L1 → 待修复表 → 熔断器 → Redis → CacheLoader 回源</p>
 * <p>写链路:Redis(可能失败/熔断)→ 记录待修复 → 本地 L1(总是成功)</p>
 */
public class DefaultMultistageCache implements MultistageCache {

    private static final Logger log = LoggerFactory.getLogger(DefaultMultistageCache.class);

    /** 本地未命中标记。区分"真正未命中"和"命中了 NULL_VALUE 标记"。 */
    private static final Object LOCAL_MISS = new Object();

    /** 待修复表的最大保留时间。目标不是永久补偿,是兜住故障恢复的窗口期。 */
    private static final Duration PENDING_REPAIR_TTL = Duration.ofMinutes(5);
    /** 待修复表最大条目数。 */
    private static final long PENDING_REPAIR_MAX_SIZE = 50_000L;

    private final DistributedCache distributedCache;
    private final LocalCacheManager localCacheManager;
    private final CircuitBreaker circuitBreaker;

    /**
     * Redis 故障期间未成功落盘的动作,Redis 恢复后会自动尝试回放。
     */
    private final Cache<String, PendingRedisOperation> pendingRedisRepairs = Caffeine.newBuilder()
            .maximumSize(PENDING_REPAIR_MAX_SIZE)
            .expireAfterWrite(PENDING_REPAIR_TTL.toMillis(), TimeUnit.MILLISECONDS)
            .build();

    public DefaultMultistageCache(DistributedCache distributedCache,
                                  LocalCacheManager localCacheManager,
                                  CircuitBreaker circuitBreaker) {
        this.distributedCache = Objects.requireNonNull(distributedCache, "distributedCache must not be null");
        this.localCacheManager = Objects.requireNonNull(localCacheManager, "localCacheManager must not be null");
        this.circuitBreaker = Objects.requireNonNull(circuitBreaker, "circuitBreaker must not be null");
    }

    // ============== Cache (基础读写) ==============

    @Override
    public <T> T get(String key, Class<T> clazz) {
        Object local = readLocal(key);
        if (local != LOCAL_MISS) {
            return resolveLocal(local);
        }

        // 待修复表优先级高于 Redis,可用性永远不能覆盖正确性语义
        PendingRedisOperation pending = pendingRedisRepairs.getIfPresent(key);
        if (pending != null) {
            return resolveAfterPending(pending, key);
        }

        if (!allowRedis()) {
            return null;
        }

        try {
            T result = distributedCache.get(key, clazz);
            circuitBreaker.onSuccess(0L, TimeUnit.NANOSECONDS);
            fillLocal(key, result);
            return result;
        } catch (Exception ex) {
            circuitBreaker.onError(0L, TimeUnit.NANOSECONDS, ex);
            log.warn("[MultistageCache] simple get failed, key={}", key, ex);
            return null;
        }
    }

    @Override
    public void put(String key, Object value) {
        safeWriteWithRepair(key,
                () -> distributedCache.put(key, value),
                PendingRedisOperation.upsert(value, () -> distributedCache.put(key, value)));
        localCacheManager.put(key, value);
    }

    @Override
    public Boolean delete(String key) {
        PendingRedisOperation pending = PendingRedisOperation.invalidate(() -> distributedCache.delete(key));
        try {
            if (!allowRedis()) {
                pendingRedisRepairs.put(key, pending);
                return false;
            }
            Boolean result = distributedCache.delete(key);
            circuitBreaker.onSuccess(0L, TimeUnit.NANOSECONDS);
            pendingRedisRepairs.invalidate(key);
            return result;
        } catch (Exception ex) {
            circuitBreaker.onError(0L, TimeUnit.NANOSECONDS, ex);
            pendingRedisRepairs.put(key, pending);
            log.error("[MultistageCache] delete failed, recorded for repair, key={}", key, ex);
            return false;
        } finally {
            // 无论 Redis 是否成功,本地必须失效:删除语义最重要的一点是"当前节点不能再返回旧值"
            localCacheManager.invalidate(key);
        }
    }

    @Override
    public Long delete(Collection<String> keys) {
        if (keys == null || keys.isEmpty()) return 0L;
        long count = 0;
        try {
            for (String k : keys) {
                if (Boolean.TRUE.equals(delete(k))) {
                    count++;
                }
            }
        } finally {
            keys.forEach(localCacheManager::invalidate);
        }
        return count;
    }

    @Override
    public Boolean hasKey(String key) {
        // 待修复优先:UPSERT 视为存在,INVALIDATE 视为不存在
        PendingRedisOperation pending = pendingRedisRepairs.getIfPresent(key);
        if (pending != null) {
            return pending.getType() == PendingOperationType.UPSERT;
        }
        // 本地命中视为存在(包括 NULL_VALUE 不存在)
        Object local = readLocal(key);
        if (local != LOCAL_MISS) {
            return !LocalCacheManager.isNullValue(local);
        }
        if (!allowRedis()) {
            return false;
        }
        try {
            Boolean result = distributedCache.hasKey(key);
            circuitBreaker.onSuccess(0L, TimeUnit.NANOSECONDS);
            return result;
        } catch (Exception ex) {
            circuitBreaker.onError(0L, TimeUnit.NANOSECONDS, ex);
            return false;
        }
    }

    @Override
    public Object getInstance() {
        return distributedCache.getInstance();
    }

    // ============== DistributedCache (防三毒) ==============

    @Override
    public <T> T get(String key, Class<T> clazz, CacheLoader<T> loader, Duration ttl) {
        return doGetWithDegradation(key, clazz, loader,
                () -> distributedCache.get(key, clazz, loader, ttl));
    }

    @Override
    public <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> loader, Duration ttl) {
        return doGetWithDegradation(key, clazz, loader,
                () -> distributedCache.safeGet(key, clazz, loader, ttl));
    }

    @Override
    public <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> loader, Duration ttl,
                         BloomFilter bloom) {
        return doGetWithDegradation(key, clazz, loader,
                () -> distributedCache.safeGet(key, clazz, loader, ttl, bloom));
    }

    @Override
    public <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> loader, Duration ttl,
                         BloomFilter bloom, CacheGetFilter<String> getFilter) {
        return doGetWithDegradation(key, clazz, loader,
                () -> distributedCache.safeGet(key, clazz, loader, ttl, bloom, getFilter));
    }

    @Override
    public <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> loader, Duration ttl,
                         BloomFilter bloom, CacheGetFilter<String> getFilter,
                         CacheGetIfAbsent<String> ifAbsent) {
        return doGetWithDegradation(key, clazz, loader,
                () -> distributedCache.safeGet(key, clazz, loader, ttl, bloom, getFilter, ifAbsent));
    }

    @Override
    public void put(String key, Object value, Duration ttl) {
        safeWriteWithRepair(key,
                () -> distributedCache.put(key, value, ttl),
                PendingRedisOperation.upsert(value, () -> distributedCache.put(key, value, ttl)));
        localCacheManager.put(key, value);
    }

    @Override
    public void safePut(String key, Object value, Duration ttl, BloomFilter bloom) {
        safeWriteWithRepair(key,
                () -> distributedCache.safePut(key, value, ttl, bloom),
                PendingRedisOperation.upsert(value, () -> distributedCache.safePut(key, value, ttl, bloom)));
        localCacheManager.put(key, value);
    }

    @Override
    public Long countExistingKeys(String... keys) {
        if (!allowRedis()) return 0L;
        try {
            Long result = distributedCache.countExistingKeys(keys);
            circuitBreaker.onSuccess(0L, TimeUnit.NANOSECONDS);
            return result;
        } catch (Exception ex) {
            circuitBreaker.onError(0L, TimeUnit.NANOSECONDS, ex);
            return 0L;
        }
    }

    // ============== MultistageCache 扩展 ==============

    @Override
    public void invalidateLocal(String key) {
        localCacheManager.invalidate(key);
    }

    @Override
    public boolean isLocalCacheEnabled() {
        return localCacheManager.isAvailable();
    }

    @Override
    public String getCircuitBreakerState() {
        return circuitBreaker.getState().name();
    }

    // ============== 内部工具 ==============

    /**
     * 带熔断保护的统一读入口。
     */
    private <T> T doGetWithDegradation(String key, Class<T> clazz, CacheLoader<T> loader,
                                       Supplier<T> distributedAction) {
        // 1. 本地 L1
        Object local = readLocal(key);
        if (local != LOCAL_MISS) {
            return resolveLocal(local);
        }

        // 2. 待修复表
        PendingRedisOperation pending = pendingRedisRepairs.getIfPresent(key);
        if (pending != null) {
            return resolvePendingForLoader(pending, key, loader);
        }

        // 3. 熔断 → 直接回源
        if (!allowRedis()) {
            log.debug("[MultistageCache] circuit breaker is OPEN, skip Redis, key={}", key);
            return loadFromSourceAndFillLocal(key, loader);
        }

        // 4. 走分布式缓存
        try {
            T result = distributedAction.get();
            circuitBreaker.onSuccess(0L, TimeUnit.NANOSECONDS);
            fillLocal(key, result);
            return result;
        } catch (Exception ex) {
            circuitBreaker.onError(0L, TimeUnit.NANOSECONDS, ex);
            log.error("[MultistageCache] Redis get failed, fallback to source, key={}", key, ex);
            return loadFromSourceAndFillLocal(key, loader);
        }
    }

    /**
     * 带熔断保护的统一写入口。
     */
    private void safeWriteWithRepair(String key, Runnable action, PendingRedisOperation pending) {
        if (!allowRedis()) {
            log.debug("[MultistageCache] circuit breaker is OPEN, recording pending, key={}", key);
            pendingRedisRepairs.put(key, pending);
            return;
        }
        try {
            action.run();
            circuitBreaker.onSuccess(0L, TimeUnit.NANOSECONDS);
            pendingRedisRepairs.invalidate(key);
        } catch (Exception ex) {
            circuitBreaker.onError(0L, TimeUnit.NANOSECONDS, ex);
            pendingRedisRepairs.put(key, pending);
            log.error("[MultistageCache] write failed, recorded for repair, key={}", key, ex);
        }
    }

    /**
     * 处理 simple get 时碰到的待修复操作。
     */
    @SuppressWarnings("unchecked")
    private <T> T resolveAfterPending(PendingRedisOperation pending, String key) {
        if (pending.getType() == PendingOperationType.UPSERT) {
            tryReplay(key, pending);
            T value = (T) pending.getValue();
            fillLocal(key, value);
            return value;
        }
        return null; // INVALIDATE → 视为不存在
    }

    /**
     * 处理带 loader 的 get/safeGet 碰到的待修复操作。
     */
    @SuppressWarnings("unchecked")
    private <T> T resolvePendingForLoader(PendingRedisOperation pending, String key, CacheLoader<T> loader) {
        if (pending.getType() == PendingOperationType.UPSERT) {
            tryReplay(key, pending);
            T value = (T) pending.getValue();
            fillLocal(key, value);
            return value;
        }
        // INVALIDATE → 直接回源,拿到新值后尝试重建 Redis
        T result = loadFromSourceAndFillLocal(key, loader);
        if (result != null) {
            PendingRedisOperation freshUpsert = PendingRedisOperation.upsert(
                    result,
                    () -> distributedCache.put(key, result));
            if (!tryReplay(key, freshUpsert)) {
                pendingRedisRepairs.put(key, freshUpsert);
            }
            return result;
        }
        // 数据源也没有 → 继续保留 INVALIDATE,等 Redis 恢复时回放删除
        if (!tryReplay(key, pending)) {
            pendingRedisRepairs.put(key, pending);
        }
        return null;
    }

    /**
     * 尝试回放待修复操作。仅在熔断器允许时真正执行。
     */
    private boolean tryReplay(String key, PendingRedisOperation pending) {
        if (!allowRedis()) return false;
        try {
            pending.getReplayAction().run();
            circuitBreaker.onSuccess(0L, TimeUnit.NANOSECONDS);
            pendingRedisRepairs.invalidate(key);
            return true;
        } catch (Exception ex) {
            circuitBreaker.onError(0L, TimeUnit.NANOSECONDS, ex);
            log.warn("[MultistageCache] replay failed, will retry later, key={}, type={}",
                    key, pending.getType(), ex);
            return false;
        }
    }

    private <T> T loadFromSourceAndFillLocal(String key, CacheLoader<T> loader) {
        if (loader == null) return null;
        try {
            T result = loader.load();
            fillLocal(key, result);
            return result;
        } catch (Exception ex) {
            log.error("[MultistageCache] source loader also failed, key={}", key, ex);
            return null;
        }
    }

    private Object readLocal(String key) {
        Object value = localCacheManager.get(key);
        return value != null ? value : LOCAL_MISS;
    }

    @SuppressWarnings("unchecked")
    private <T> T resolveLocal(Object local) {
        return LocalCacheManager.isNullValue(local) ? null : (T) local;
    }

    private <T> void fillLocal(String key, T value) {
        if (value != null) {
            localCacheManager.put(key, value);
        } else {
            localCacheManager.putNullValue(key);
        }
    }

    /**
     * 熔断允许放行(等价于 Resilience4j 的 tryAcquirePermission)。
     */
    private boolean allowRedis() {
        return circuitBreaker.tryAcquirePermission();
    }
}
