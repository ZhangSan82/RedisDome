package com.redisdome.protect.bloom;

import com.redisdome.api.BloomFilter;
import java.util.Objects;
import org.redisson.api.RBloomFilter;

/**
 * 基于 Redisson 的布隆过滤器实现。
 *
 * <p>Redisson 的 {@code RBloomFilter} 在 Redis 上用 BITSET 实现,内存占用紧凑;
 * 数据存在 Redis 主库,跨实例自动共享(不需要应用层广播)。</p>
 *
 * <p>初始化时必须显式 {@code tryInit(expectedInsertions, falseProbability)}
 * 计算 BIT 数和哈希函数个数。本组件由 {@link BloomFilterFactory} 统一处理初始化。</p>
 */
public class RedissonBloomFilter implements BloomFilter {

    private final RBloomFilter<String> delegate;
    private final String name;

    public RedissonBloomFilter(RBloomFilter<String> delegate, String name) {
        this.delegate = Objects.requireNonNull(delegate, "delegate must not be null");
        this.name = Objects.requireNonNull(name, "name must not be null");
    }

    @Override
    public void add(String key) {
        delegate.add(key);
    }

    @Override
    public boolean contains(String key) {
        return delegate.contains(key);
    }

    @Override
    public String getName() {
        return name;
    }
}
