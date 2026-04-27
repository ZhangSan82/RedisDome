package com.redisdome.api;

import java.util.Collection;

/**
 * 缓存接口的最顶层契约。
 *
 * <p>三级接口体系的根:</p>
 * <pre>
 *     Cache              CRUD 基础语义
 *       └─ DistributedCache   + safeGet / safePut / 防三毒
 *            └─ MultistageCache  + 本地 L1 + 熔断 + 待修复
 * </pre>
 *
 * <p>把这层做得足够小,业务上对 Redis 接入层有"简单上手版"和"企业完整版"两个选择,
 * 不会被一堆参数劝退。</p>
 */
public interface Cache {

    /**
     * 读取业务对象,自动 JSON 反序列化。null 代表缓存不存在。
     */
    <T> T get(String key, Class<T> clazz);

    /**
     * 写入业务对象,自动 JSON 序列化。使用默认 TTL。
     */
    void put(String key, Object value);

    /**
     * 删除单个 key。
     *
     * @return true 表示实际删除了 key;false 表示 key 原本不存在。
     */
    Boolean delete(String key);

    /**
     * 批量删除,返回实际删除的数量。
     */
    Long delete(Collection<String> keys);

    /**
     * 判断 key 是否存在。
     */
    Boolean hasKey(String key);

    /**
     * 返回底层实现对象,用于业务侧降级到原生命令(例如执行 ZSET / HASH 等扩展操作)。
     * 通常返回的是 {@link ReadWriteOperations} 实例。
     */
    Object getInstance();
}
