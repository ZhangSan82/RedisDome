package com.redisdome.api;

import java.time.Duration;
import java.util.Optional;

/**
 * Redis 读写分离的最底层 String 操作接口。
 *
 * <p>这是整个组件最薄的一层契约,只关心"主从分离 + 一致性窗口 + 熔断 fallback"。
 * 所有更高级的能力(防三毒、本地缓存、待修复)都建立在这层之上。</p>
 *
 * <p>业务方有两种使用方式:</p>
 * <ul>
 *     <li><b>极简路径:</b>不需要防护时,直接注入 {@code ReadWriteOperations} 用最薄的 API</li>
 *     <li><b>企业路径:</b>需要防护时,注入 {@link DistributedCache} 或 {@link MultistageCache}</li>
 * </ul>
 */
public interface ReadWriteOperations {

    /**
     * 写入一个不带过期时间的字符串缓存。写请求固定走主节点。
     */
    void set(String key, String value);

    /**
     * 写入一个带过期时间的字符串缓存。写成功后会登记一致性窗口,
     * 短时间内同一个 key 的读请求会被强制路由到主节点。
     *
     * @param ttl 缓存存活时间。null / 零 / 负值表示不设置过期时间。
     */
    void set(String key, String value, Duration ttl);

    /**
     * 使用默认一致性级别 {@link ReadConsistency#READ_YOUR_WRITES} 读取。
     */
    Optional<String> get(String key);

    /**
     * 使用指定一致性级别读取。传 null 时按 {@link ReadConsistency#READ_YOUR_WRITES} 处理。
     */
    Optional<String> get(String key, ReadConsistency consistency);

    /**
     * 删除一个 Redis key。删除属于写操作,必须走主节点;同时会登记一致性窗口。
     *
     * @return true 表示真的删除了 key;false 表示 key 原本不存在。
     */
    boolean delete(String key);
}
