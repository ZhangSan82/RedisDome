package com.redisdome.api;

/**
 * 缓存回源加载器(函数式接口)。
 *
 * <p>当 {@link DistributedCache#safeGet} 在缓存里查不到值时,会调用这个加载器从权威数据源
 * (通常是数据库)取一次最新值并写回缓存。把"如何取数据"作为参数传进来,是缓存框架解耦
 * 业务和缓存策略的标准手段。</p>
 *
 * <pre>
 *     User user = cache.safeGet("user:1001", User.class,
 *                               () -&gt; userRepository.findById(1001),
 *                               Duration.ofMinutes(5));
 * </pre>
 *
 * @param <T> 业务值类型
 */
@FunctionalInterface
public interface CacheLoader<T> {

    /**
     * 从权威数据源加载值。
     *
     * <p>返回 null 是合法的——它代表"权威数据源也确认这个 key 不存在",
     * 上层会借此触发空值缓存 / 布隆补加 / {@link CacheGetIfAbsent} 等防穿透动作。</p>
     */
    T load();
}
