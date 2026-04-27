package com.redisdome.protect.bloom;

import com.redisdome.api.BloomFilter;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RedissonClient;

/**
 * 布隆过滤器工厂 + 注册中心。
 *
 * <p>大型项目通常会有多个独立的布隆过滤器(用户白名单、商品 SKU 防穿透、
 * 黑名单 IP 等),每个有自己的容量和误判率。统一通过工厂创建并按名字缓存,
 * 业务侧只需要 {@code factory.getOrCreate("user-bloom", 1_000_000, 0.001)}。</p>
 */
public class BloomFilterFactory {

    private final RedissonClient redissonClient;
    private final String keyPrefix;
    private final ConcurrentMap<String, BloomFilter> cache = new ConcurrentHashMap<>();

    public BloomFilterFactory(RedissonClient redissonClient, String keyPrefix) {
        this.redissonClient = Objects.requireNonNull(redissonClient, "redissonClient must not be null");
        this.keyPrefix = keyPrefix == null ? "" : keyPrefix;
    }

    /**
     * 获取或创建一个布隆过滤器。
     *
     * @param name                 逻辑名,例如 "user-bloom"
     * @param expectedInsertions   预计要塞入的元素总数
     * @param falseProbabilityRate 期望的误判率,例如 0.001 = 0.1%
     */
    public BloomFilter getOrCreate(String name, long expectedInsertions, double falseProbabilityRate) {
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("bloom filter name must not be blank");
        }
        return cache.computeIfAbsent(name, n -> {
            String redisKey = keyPrefix + n;
            RBloomFilter<String> delegate = redissonClient.getBloomFilter(redisKey);
            // tryInit 是幂等的:已初始化过会直接返回,不会覆盖已有数据
            delegate.tryInit(expectedInsertions, falseProbabilityRate);
            return new RedissonBloomFilter(delegate, n);
        });
    }
}
