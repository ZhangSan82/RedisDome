package com.redisdome.config;

import com.redisdome.api.RateLimitStrategy;

/**
 * Redis 限流器配置。
 */
public class RateLimitProperties {

    /** 是否启用限流器装配。关闭时不创建 RateLimiter Bean。 */
    private boolean enabled = false;

    /** 默认限流策略。业务侧可以通过注入不同名字的 Bean 选择具体实现。 */
    private RateLimitStrategy defaultStrategy = RateLimitStrategy.SLIDING_WINDOW;

    /** Redis 限流 key 前缀。 */
    private String keyPrefix = "_rl:";

    /** Redis 异常时的失败策略。true=放行(fail-open),false=拒绝(fail-closed)。 */
    private boolean failOpen = true;

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public RateLimitStrategy getDefaultStrategy() { return defaultStrategy; }
    public void setDefaultStrategy(RateLimitStrategy defaultStrategy) { this.defaultStrategy = defaultStrategy; }
    public String getKeyPrefix() { return keyPrefix; }
    public void setKeyPrefix(String keyPrefix) { this.keyPrefix = keyPrefix; }
    public boolean isFailOpen() { return failOpen; }
    public void setFailOpen(boolean failOpen) { this.failOpen = failOpen; }
}
