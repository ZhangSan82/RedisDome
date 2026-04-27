package com.redisdome.core;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.redisdome.api.BloomFilter;
import com.redisdome.api.CacheGetFilter;
import com.redisdome.api.CacheGetIfAbsent;
import com.redisdome.api.CacheLoader;
import com.redisdome.api.DistributedCache;
import com.redisdome.api.DistributedLock;
import com.redisdome.api.ReadConsistency;
import com.redisdome.api.ReadWriteOperations;
import com.redisdome.protect.lock.DistributedLockFactory;
import com.redisdome.support.CacheKeys;
import com.redisdome.support.CacheValues;
import com.redisdome.support.TtlRandomizer;
import java.time.Duration;
import java.util.Collection;
import java.util.Objects;
import java.util.Optional;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 分布式缓存的默认实现。在 {@link ReadWriteOperations} 之上叠加:
 * <ul>
 *     <li>JSON 序列化/反序列化</li>
 *     <li>防雪崩:TTL 随机化</li>
 *     <li>防击穿:分布式锁 + 双重检查 + 锁内强一致读</li>
 *     <li>防穿透:布隆过滤器 + 自定义过滤器 + 数据源也找不到的后置回调</li>
 *     <li>降级:获锁超时短暂等待 + 重试查缓存 + 降级查数据源</li>
 * </ul>
 *
 * <p>所有 safeGet 重载最终都委托到完整版,集中在一处实现降低维护成本。</p>
 */
public class DefaultDistributedCache implements DistributedCache {

    private static final Logger log = LoggerFactory.getLogger(DefaultDistributedCache.class);

    /** 锁等待超时后,降级查缓存重试次数 */
    private static final int DEGRADATION_RETRY_TIMES = 2;
    /** 降级重试间隔 */
    private static final long DEGRADATION_RETRY_INTERVAL_MS = 100L;

    private final ReadWriteOperations rwOperations;
    private final ObjectMapper objectMapper;
    private final DistributedLockFactory lockFactory;

    private final Duration defaultTtl;
    private final boolean ttlRandomEnabled;
    private final double ttlRandomRatio;
    private final Duration lockWait;
    private final Duration lockLease;

    public DefaultDistributedCache(ReadWriteOperations rwOperations,
                                   ObjectMapper objectMapper,
                                   DistributedLockFactory lockFactory,
                                   Duration defaultTtl,
                                   boolean ttlRandomEnabled,
                                   double ttlRandomRatio,
                                   Duration lockWait,
                                   Duration lockLease) {
        this.rwOperations = Objects.requireNonNull(rwOperations, "rwOperations must not be null");
        this.objectMapper = Objects.requireNonNull(objectMapper, "objectMapper must not be null");
        this.lockFactory = Objects.requireNonNull(lockFactory, "lockFactory must not be null");
        this.defaultTtl = Objects.requireNonNull(defaultTtl, "defaultTtl must not be null");
        this.ttlRandomEnabled = ttlRandomEnabled;
        this.ttlRandomRatio = ttlRandomRatio;
        this.lockWait = Objects.requireNonNull(lockWait, "lockWait must not be null");
        this.lockLease = Objects.requireNonNull(lockLease, "lockLease must not be null");
    }

    // ============== Cache (基础) ==============

    @Override
    public <T> T get(String key, Class<T> clazz) {
        CacheKeys.requireNonBlank(key);
        // 默认走 RYW,刚写过的 key 在窗口内自动读主
        Optional<String> raw = rwOperations.get(key);
        return raw.map(s -> CacheValues.fromCacheString(s, clazz, objectMapper)).orElse(null);
    }

    @Override
    public void put(String key, Object value) {
        put(key, value, defaultTtl);
    }

    @Override
    public Boolean delete(String key) {
        CacheKeys.requireNonBlank(key);
        return rwOperations.delete(key);
    }

    @Override
    public Long delete(Collection<String> keys) {
        if (keys == null || keys.isEmpty()) return 0L;
        long count = 0;
        for (String k : keys) {
            if (rwOperations.delete(k)) {
                count++;
            }
        }
        return count;
    }

    @Override
    public Boolean hasKey(String key) {
        CacheKeys.requireNonBlank(key);
        // 强一致读判断(不能用窗口外的从节点判断 key 是否存在)
        return rwOperations.get(key, ReadConsistency.STRONG).isPresent();
    }

    @Override
    public Object getInstance() {
        return rwOperations;
    }

    // ============== DistributedCache ==============

    @Override
    public <T> T get(String key, Class<T> clazz, CacheLoader<T> loader, Duration ttl) {
        CacheKeys.requireNonBlank(key);
        T cached = get(key, clazz);
        if (!CacheValues.isNullOrBlank(cached)) {
            return cached;
        }
        // 不加锁,直接回源 + 写回。适合 key 总量不大、击穿压力可控的场景。
        return loadAndPut(key, loader, ttl, null);
    }

    @Override
    public <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> loader, Duration ttl) {
        return safeGet(key, clazz, loader, ttl, null, null, null);
    }

    @Override
    public <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> loader, Duration ttl,
                         BloomFilter bloom) {
        return safeGet(key, clazz, loader, ttl, bloom, null, null);
    }

    @Override
    public <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> loader, Duration ttl,
                         BloomFilter bloom, CacheGetFilter<String> getFilter) {
        return safeGet(key, clazz, loader, ttl, bloom, getFilter, null);
    }

    /**
     * safeGet 完整版。所有重载最终都到这里。
     *
     * <p>三阶段:</p>
     * <ol>
     *     <li>查缓存 + 三重过滤(过滤器、布隆)</li>
     *     <li>分布式锁 + 双重检查 + 回源 + 写回</li>
     *     <li>锁等待超时降级</li>
     * </ol>
     */
    @Override
    public <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> loader, Duration ttl,
                         BloomFilter bloom,
                         CacheGetFilter<String> getFilter,
                         CacheGetIfAbsent<String> ifAbsent) {
        CacheKeys.requireNonBlank(key);
        Objects.requireNonNull(loader, "cacheLoader must not be null");

        // ========== 阶段 1:查缓存 + 三重过滤 ==========
        T cached = get(key, clazz);
        if (!CacheValues.isNullOrBlank(cached)) {
            return cached;
        }

        // 自定义过滤器拦截(弥补布隆不能删)
        if (getFilter != null && getFilter.filter(key)) {
            log.debug("[DistributedCache] CacheGetFilter intercepted, key={}", key);
            return null;
        }

        // 布隆判定不存在(防穿透)
        if (bloom != null && !bloom.contains(key)) {
            log.debug("[DistributedCache] BloomFilter rejected, key={}", key);
            return null;
        }

        // ========== 阶段 2:分布式锁 + 双重检查 + 回源 ==========
        DistributedLock lock = lockFactory.newLock(key);
        boolean acquired;
        try {
            acquired = lock.tryAcquire(lockWait, lockLease);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("[DistributedCache] Lock acquisition interrupted, key={}", key);
            return null;
        }

        if (!acquired) {
            return onLockTimeout(key, clazz, loader);
        }

        T result = null;
        try {
            // 双重检查必须强一致读(主)。否则其他线程刚写完主库,
            // 我们去读从库可能读到旧值,白白绕过窗口。
            Optional<String> raw = rwOperations.get(key, ReadConsistency.STRONG);
            if (raw.isPresent()) {
                result = CacheValues.fromCacheString(raw.get(), clazz, objectMapper);
            }
            if (CacheValues.isNullOrBlank(result)) {
                // 缓存仍未命中 → 真正回源
                result = loadAndPut(key, loader, ttl, bloom);
                if (CacheValues.isNullOrBlank(result) && ifAbsent != null) {
                    // 数据源也没有 → 后置回调(写空值缓存 / 补布隆 / 告警)
                    ifAbsent.execute(key);
                }
            }
        } finally {
            lock.release();
        }
        return result;
    }

    @Override
    public void put(String key, Object value, Duration ttl) {
        CacheKeys.requireNonBlank(key);
        Duration actualTtl = randomizeTtl(ttl);
        String raw = CacheValues.toCacheString(value, objectMapper);
        if (raw == null) {
            // 写 null 等价于删除
            rwOperations.delete(key);
            return;
        }
        rwOperations.set(key, raw, actualTtl);
    }

    @Override
    public void safePut(String key, Object value, Duration ttl, BloomFilter bloom) {
        // 顺序很关键:先加布隆,再写 Redis。
        // 中间失败时布隆"误判存在"会让 safeGet 走正常回源,不会丢数据;
        // 反过来先写 Redis 后加布隆,中间失败会让真实数据被布隆"判定不存在"而拦截。
        if (bloom != null) {
            bloom.add(key);
        }
        put(key, value, ttl);
    }

    @Override
    public Long countExistingKeys(String... keys) {
        if (keys == null || keys.length == 0) return 0L;
        long count = 0;
        for (String k : keys) {
            if (k != null && !k.isBlank() && Boolean.TRUE.equals(hasKey(k))) {
                count++;
            }
        }
        return count;
    }

    // ============== 内部 ==============

    private <T> T loadAndPut(String key, CacheLoader<T> loader, Duration ttl, BloomFilter bloom) {
        T result = loader.load();
        if (CacheValues.isNullOrBlank(result)) {
            return result;
        }
        if (bloom != null) {
            safePut(key, result, ttl, bloom);
        } else {
            put(key, result, ttl);
        }
        return result;
    }

    /**
     * 锁等待超时降级:短暂等待 + 重试查缓存(给持锁线程完成回填的机会),
     * 仍未命中再降级查数据源(不写缓存,避免和持锁线程的写操作冲突)。
     */
    private <T> T onLockTimeout(String key, Class<T> clazz, CacheLoader<T> loader) {
        log.warn("[DistributedCache] Lock acquisition timeout, key={}, fallback to retry+loader", key);

        for (int i = 0; i < DEGRADATION_RETRY_TIMES; i++) {
            try {
                Thread.sleep(DEGRADATION_RETRY_INTERVAL_MS);
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                return null;
            }
            T result = get(key, clazz);
            if (!CacheValues.isNullOrBlank(result)) {
                log.info("[DistributedCache] Degraded retry hit cache after {} attempts, key={}", i + 1, key);
                return result;
            }
        }

        try {
            return loader.load();
        } catch (Exception e) {
            log.error("[DistributedCache] Degraded loader call failed, key={}", key, e);
            return null;
        }
    }

    private Duration randomizeTtl(Duration ttl) {
        if (!ttlRandomEnabled || ttl == null || ttl.isZero() || ttl.isNegative()) {
            return ttl;
        }
        return TtlRandomizer.randomize(ttl, ttlRandomRatio);
    }
}
