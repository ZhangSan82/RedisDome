package com.redisdome.api;

import java.time.Duration;

/**
 * Redis 限流器抽象。
 *
 * <p>底层基于 Lua 脚本保证"判断 + 扣减"的原子性,避免在分布式高并发下
 * 出现"读了余额还够,但扣减时已被别人扣完"的竞态。</p>
 *
 * <p>使用示例:</p>
 * <pre>
 *     // 用户每秒最多 10 次请求
 *     if (!rateLimiter.tryAcquire("user:1001", 10, Duration.ofSeconds(1))) {
 *         throw new TooManyRequestsException();
 *     }
 * </pre>
 */
public interface RateLimiter {

    /**
     * 尝试获取一个许可。立即返回,不阻塞。
     *
     * @param key       限流维度 key,通常是用户 id / IP / 接口名等
     * @param permits   窗口内允许的最大请求数
     * @param window    时间窗口长度
     * @return true 表示放行,false 表示超限
     */
    boolean tryAcquire(String key, long permits, Duration window);

    /**
     * 当前使用的策略。便于运维侧确认实际生效的算法。
     */
    RateLimitStrategy getStrategy();
}
