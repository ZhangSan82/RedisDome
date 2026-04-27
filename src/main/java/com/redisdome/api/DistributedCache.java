package com.redisdome.api;

import java.time.Duration;

/**
 * 分布式缓存:在 {@link Cache} 基础上叠加防三毒能力。
 *
 * <p><b>缓存三大问题与本接口的对策:</b></p>
 * <table border="1">
 *   <tr><th>问题</th><th>成因</th><th>对策</th></tr>
 *   <tr><td>缓存穿透</td><td>查询不存在的 key 反复打 DB</td><td>布隆过滤器 + 空值缓存</td></tr>
 *   <tr><td>缓存击穿</td><td>热 key 过期瞬间大量并发回源</td><td>分布式锁 + 双重检查</td></tr>
 *   <tr><td>缓存雪崩</td><td>大量 key 同时过期</td><td>TTL 随机化(在 {@link #put} 内部完成)</td></tr>
 * </table>
 *
 * <p>safeGet 给了多个重载,但所有重载最终都委托到最完整的那个版本,业务可以按需使用。</p>
 */
public interface DistributedCache extends Cache {

    /**
     * 缓存未命中时调用 loader 回源,不加分布式锁(适合数据源压力不敏感的场景)。
     */
    <T> T get(String key, Class<T> clazz, CacheLoader<T> cacheLoader, Duration ttl);

    /**
     * 防击穿:缓存未命中时进入分布式锁 + 双重检查 + 回源 + 写回。
     *
     * <p>没有传布隆过滤器,因此不防穿透。适合 key 总量很小、不容易被恶意构造不存在的 key 的场景。</p>
     */
    <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> cacheLoader, Duration ttl);

    /**
     * 防击穿 + 防穿透:在 safeGet 基础上加布隆过滤器拦截不存在的 key。
     */
    <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> cacheLoader, Duration ttl,
                  BloomFilter bloomFilter);

    /**
     * 防击穿 + 防穿透 + 弥补布隆不能删:加 {@link CacheGetFilter} 二次过滤。
     */
    <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> cacheLoader, Duration ttl,
                  BloomFilter bloomFilter, CacheGetFilter<String> cacheGetFilter);

    /**
     * 完整版 safeGet:加 {@link CacheGetIfAbsent} 后置回调(数据源也找不到时执行)。
     *
     * <p>所有 safeGet 重载最终都委托到这个版本,集中实现。</p>
     */
    <T> T safeGet(String key, Class<T> clazz, CacheLoader<T> cacheLoader, Duration ttl,
                  BloomFilter bloomFilter,
                  CacheGetFilter<String> cacheGetFilter,
                  CacheGetIfAbsent<String> cacheGetIfAbsent);

    /**
     * 写入并指定 TTL。框架内部会自动叠加 TTL 随机化(防雪崩)。
     */
    void put(String key, Object value, Duration ttl);

    /**
     * 写入并同步加入布隆过滤器。
     *
     * <p>顺序很关键:<b>先加布隆,后写 Redis</b>。原因是中间失败时,
     * 布隆"误判存在"会让 safeGet 走正常回源逻辑,不会丢数据;
     * 反过来如果先写 Redis,中间失败导致布隆未加,后续 safeGet 会被布隆判定"不存在"而拦截,
     * 真实数据反而读不到。</p>
     */
    void safePut(String key, Object value, Duration ttl, BloomFilter bloomFilter);

    /**
     * 统计指定 key 数组中存在的数量(批量 EXISTS)。
     */
    Long countExistingKeys(String... keys);
}
