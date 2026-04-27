package com.redisdome.local;

import java.time.Duration;

/**
 * 本地缓存命名空间配置(单个 Caffeine 桶)。
 *
 * <p>命名空间 = "前缀 + Caffeine 实例 + 独立 TTL/容量"。
 * 通过 key 前缀路由,把不同业务域的数据隔离到不同桶,避免互相挤压。</p>
 *
 * <p>例如:</p>
 * <ul>
 *     <li>{@code prefix="user:" maxSize=10000 ttl=30s}</li>
 *     <li>{@code prefix="order:" maxSize=50000 ttl=2m}</li>
 *     <li>{@code prefix="ranking:" maxSize=100 ttl=10s}</li>
 * </ul>
 */
public class LocalCacheNamespace {

    /**
     * 业务 key 必须以这个字符串开头才会落到这个命名空间。
     */
    private String prefix;

    /**
     * Caffeine 最大条目数。超过按 W-TinyLFU 淘汰。
     */
    private int maxSize = 10_000;

    /**
     * 命名空间的有效值 TTL。
     */
    private Duration ttl = Duration.ofSeconds(30);

    public String getPrefix() { return prefix; }
    public void setPrefix(String prefix) { this.prefix = prefix; }
    public int getMaxSize() { return maxSize; }
    public void setMaxSize(int maxSize) { this.maxSize = maxSize; }
    public Duration getTtl() { return ttl; }
    public void setTtl(Duration ttl) { this.ttl = ttl; }
}
