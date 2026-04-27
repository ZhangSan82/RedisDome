package com.redisdome.local;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Expiry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 本地缓存管理器。
 *
 * <p>把多个业务域的 Caffeine 实例放在一个统一管理器里,按 key 前缀自动路由。
 * 对比"一个大 Caffeine 装所有 key"的做法,分桶有几个好处:</p>
 * <ul>
 *     <li>不同业务域可以配不同的 TTL 和容量(变更频繁的短 TTL,稳定的长 TTL)</li>
 *     <li>一个域的热 key 不会把另一个域的 key 挤出去</li>
 *     <li>排查问题时可以按域单独清理</li>
 * </ul>
 *
 * <p>命名空间通过 {@code app.redis.local-cache.namespaces} 配置驱动,业务侧零硬编码。
 * 没有匹配命名空间的 key 不走本地缓存(直接落到 Redis 层)。</p>
 *
 * <p>NULL_VALUE 标记:数据源也确认不存在的 key,用独立的更短 TTL 缓存,
 * 避免恶意构造不存在的 key 反复穿透到 DB。</p>
 */
public class LocalCacheManager {

    private static final Logger log = LoggerFactory.getLogger(LocalCacheManager.class);

    /**
     * 空值标记。设计成单例对象,使用 {@code ==} 比较,避免误把业务的"空字符串"判定为标记。
     */
    public static final Object NULL_VALUE = new Object() {
        @Override public String toString() { return "LocalCache.NULL_VALUE"; }
    };

    private final List<Bucket> buckets;
    private final boolean enabled;

    public LocalCacheManager(List<LocalCacheNamespace> namespaces, Duration nullValueTtl, boolean enabled) {
        Objects.requireNonNull(nullValueTtl, "nullValueTtl must not be null");
        this.enabled = enabled && namespaces != null && !namespaces.isEmpty();
        this.buckets = new ArrayList<>();

        if (this.enabled) {
            // 按前缀长度倒序排列,保证更长前缀(更具体)优先匹配。
            // 例如 "user:profile:" 必须在 "user:" 之前匹配,否则永远走不到细粒度桶。
            namespaces.stream()
                    .sorted((a, b) -> Integer.compare(b.getPrefix().length(), a.getPrefix().length()))
                    .forEach(ns -> buckets.add(new Bucket(ns, nullValueTtl)));
            log.info("[LocalCache] initialized {} namespaces", buckets.size());
        } else {
            log.info("[LocalCache] disabled or no namespace configured");
        }
    }

    /**
     * 是否真正可用(配置启用且至少有一个命名空间)。
     */
    public boolean isAvailable() {
        return enabled;
    }

    /**
     * 读本地缓存。
     *
     * @return 业务对象 / {@link #NULL_VALUE} 标记 / null(未命中)
     */
    public Object get(String key) {
        if (!enabled) return null;
        Bucket bucket = route(key);
        return bucket == null ? null : bucket.cache.getIfPresent(key);
    }

    /**
     * 写入有效值。命名空间不匹配时为 no-op。
     */
    public void put(String key, Object value) {
        if (!enabled || value == null) return;
        Bucket bucket = route(key);
        if (bucket != null) {
            bucket.cache.put(key, value);
        }
    }

    /**
     * 写入空值标记(独立短 TTL)。
     */
    public void putNullValue(String key) {
        if (!enabled) return;
        Bucket bucket = route(key);
        if (bucket != null) {
            bucket.cache.put(key, NULL_VALUE);
        }
    }

    /**
     * 失效本地缓存。命名空间不匹配时为 no-op。
     */
    public void invalidate(String key) {
        if (!enabled) return;
        Bucket bucket = route(key);
        if (bucket != null) {
            bucket.cache.invalidate(key);
        }
    }

    /**
     * 判断对象是否是空值标记。
     */
    public static boolean isNullValue(Object value) {
        return value == NULL_VALUE;
    }

    private Bucket route(String key) {
        if (key == null) return null;
        for (Bucket bucket : buckets) {
            if (key.startsWith(bucket.namespace.getPrefix())) {
                return bucket;
            }
        }
        return null;
    }

    /**
     * 单个命名空间桶。封装 Caffeine 实例 + 配置。
     */
    private static final class Bucket {
        final LocalCacheNamespace namespace;
        final Cache<String, Object> cache;

        Bucket(LocalCacheNamespace namespace, Duration nullValueTtl) {
            this.namespace = namespace;
            long valueTtlNanos = namespace.getTtl().toNanos();
            long nullTtlNanos = nullValueTtl.toNanos();

            // Caffeine Expiry per-entry TTL:有效值用业务 TTL,NULL_VALUE 用更短 TTL
            this.cache = Caffeine.newBuilder()
                    .maximumSize(namespace.getMaxSize())
                    .expireAfter(new Expiry<String, Object>() {
                        @Override public long expireAfterCreate(String k, Object v, long now) {
                            return isNullValue(v) ? nullTtlNanos : valueTtlNanos;
                        }
                        @Override public long expireAfterUpdate(String k, Object v, long now, long currentDuration) {
                            return isNullValue(v) ? nullTtlNanos : valueTtlNanos;
                        }
                        @Override public long expireAfterRead(String k, Object v, long now, long currentDuration) {
                            return currentDuration;  // 读不重置 TTL
                        }
                    })
                    .build();
        }
    }
}
