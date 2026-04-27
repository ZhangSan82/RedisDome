package com.redisdome.protect.ratelimit;

import com.redisdome.api.RateLimiter;
import com.redisdome.client.lettuce.LettuceCommandAdapter;
import io.lettuce.core.RedisException;
import java.time.Duration;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Lua 脚本驱动的限流器抽象基类。
 *
 * <p>限流的关键正确性保证是"判断 + 扣减"必须原子,否则在分布式高并发下会出现
 * "读了余额还够,但扣减时已被别人扣完"的超发。Redis Lua 脚本天然在服务端单线程执行,
 * 是分布式限流的最经典实现路径。</p>
 *
 * <p>具体子类只需要提供 Lua 脚本和 keys/argv 即可,失败兜底 / 异常处理统一在这里完成。</p>
 *
 * <p><b>失败策略:</b>限流脚本异常时默认放行(fail-open),理由是:</p>
 * <ul>
 *     <li>限流是辅助手段,不是核心业务逻辑</li>
 *     <li>fail-closed 会让 Redis 抖动 = 全站限流,放大成事故</li>
 *     <li>真要全站收紧,业务侧应该主动配置 fallback 策略而不是依赖默认行为</li>
 * </ul>
 */
abstract class AbstractLuaRateLimiter implements RateLimiter {

    private static final Logger log = LoggerFactory.getLogger(AbstractLuaRateLimiter.class);

    private final LettuceCommandAdapter masterAdapter;
    private final String keyPrefix;
    private final boolean failOpen;

    AbstractLuaRateLimiter(LettuceCommandAdapter masterAdapter, String keyPrefix, boolean failOpen) {
        this.masterAdapter = Objects.requireNonNull(masterAdapter, "masterAdapter must not be null");
        this.keyPrefix = keyPrefix == null ? "" : keyPrefix;
        this.failOpen = failOpen;
    }

    @Override
    public final boolean tryAcquire(String key, long permits, Duration window) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("rate limit key must not be blank");
        }
        if (permits <= 0) {
            throw new IllegalArgumentException("permits must be positive");
        }
        if (window == null || window.isNegative() || window.isZero()) {
            throw new IllegalArgumentException("window must be positive");
        }

        String fullKey = keyPrefix + key;
        try {
            return doTryAcquire(fullKey, permits, window);
        } catch (RedisException ex) {
            log.warn("RateLimiter [{}] failed, fail-{} for key={}",
                    getStrategy(), failOpen ? "OPEN" : "CLOSED", key, ex);
            return failOpen;
        }
    }

    /**
     * 子类实现的具体限流逻辑。
     */
    protected abstract boolean doTryAcquire(String fullKey, long permits, Duration window);

    /**
     * 暴露 master 适配器给子类使用 Lua eval。
     */
    protected final LettuceCommandAdapter masterAdapter() {
        return masterAdapter;
    }
}
