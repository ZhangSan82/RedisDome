package com.redisdome.config;

import java.time.Duration;

/**
 * 分布式缓存(防三毒)配置。
 */
public class DistributedCacheProperties {

    /** 是否启用分布式缓存层。关闭后只暴露最底层 ReadWriteOperations。 */
    private boolean enabled = true;

    /** 默认 TTL,业务方调用不带 ttl 参数的 put 时使用。 */
    private Duration defaultTtl = Duration.ofMinutes(30);

    /** TTL 是否随机化。防雪崩的最便宜手段。 */
    private boolean ttlRandomEnabled = true;

    /** TTL 浮动比例。例如 0.1 表示 ±10%。 */
    private double ttlRandomRatio = 0.1;

    /** safeGet 获取分布式锁的最大等待时间。 */
    private Duration lockWaitTime = Duration.ofSeconds(3);

    /** safeGet 持有分布式锁的最大时间(必须大于回源最坏耗时)。 */
    private Duration lockLeaseTime = Duration.ofSeconds(8);

    /** 分布式锁 key 前缀。 */
    private String lockKeyPrefix = "_dlock:";

    /** 布隆过滤器 Redis key 前缀。 */
    private String bloomKeyPrefix = "_bloom:";

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public Duration getDefaultTtl() { return defaultTtl; }
    public void setDefaultTtl(Duration defaultTtl) { this.defaultTtl = defaultTtl; }
    public boolean isTtlRandomEnabled() { return ttlRandomEnabled; }
    public void setTtlRandomEnabled(boolean ttlRandomEnabled) { this.ttlRandomEnabled = ttlRandomEnabled; }
    public double getTtlRandomRatio() { return ttlRandomRatio; }
    public void setTtlRandomRatio(double ttlRandomRatio) { this.ttlRandomRatio = ttlRandomRatio; }
    public Duration getLockWaitTime() { return lockWaitTime; }
    public void setLockWaitTime(Duration lockWaitTime) { this.lockWaitTime = lockWaitTime; }
    public Duration getLockLeaseTime() { return lockLeaseTime; }
    public void setLockLeaseTime(Duration lockLeaseTime) { this.lockLeaseTime = lockLeaseTime; }
    public String getLockKeyPrefix() { return lockKeyPrefix; }
    public void setLockKeyPrefix(String lockKeyPrefix) { this.lockKeyPrefix = lockKeyPrefix; }
    public String getBloomKeyPrefix() { return bloomKeyPrefix; }
    public void setBloomKeyPrefix(String bloomKeyPrefix) { this.bloomKeyPrefix = bloomKeyPrefix; }
}
