package com.redisdome.api;

/**
 * 布隆过滤器抽象。
 *
 * <p>不直接依赖 Redisson 的 {@code RBloomFilter},是为了让上层 API 不被具体实现锁死。
 * 后续如果要换 Guava 本地布隆 / Redis Cluster 模式下的分片布隆 / Cuckoo Filter 等,
 * 只需要换实现,业务代码不动。</p>
 *
 * <p>布隆过滤器的两个核心保证:</p>
 * <ul>
 *     <li>{@link #contains} 返回 false → key <b>一定</b>不存在</li>
 *     <li>{@link #contains} 返回 true → key <b>可能</b>存在(有误判率)</li>
 * </ul>
 *
 * <p>这意味着布隆只能用作"前置拦截器",不能作为"权威判断"。</p>
 */
public interface BloomFilter {

    /**
     * 把 key 加入布隆过滤器。已存在的 key 重复加无副作用。
     */
    void add(String key);

    /**
     * 判断 key 是否可能存在。
     */
    boolean contains(String key);

    /**
     * 返回这个布隆过滤器的逻辑名,便于多个布隆共存时区分(如 user-bloom / order-bloom)。
     */
    String getName();
}
