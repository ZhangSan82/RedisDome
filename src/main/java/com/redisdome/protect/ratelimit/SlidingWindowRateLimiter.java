package com.redisdome.protect.ratelimit;

import com.redisdome.api.RateLimitStrategy;
import com.redisdome.client.lettuce.LettuceCommandAdapter;
import io.lettuce.core.ScriptOutputType;
import java.time.Duration;

/**
 * 滑动窗口限流器(基于 ZSET + Lua,原子操作)。
 *
 * <p>原理:每次请求作为 ZSET 元素,score = 时间戳。每次 tryAcquire 时:</p>
 * <ol>
 *     <li>用 ZREMRANGEBYSCORE 移除窗口左侧已过期的元素</li>
 *     <li>用 ZCARD 统计当前窗口内的请求数</li>
 *     <li>未超限则 ZADD 加入当前请求,设 EXPIRE 防止冷 key 残留</li>
 * </ol>
 *
 * <p>整个过程在 Lua 脚本里原子完成,杜绝竞态。</p>
 *
 * <p>对比固定窗口:无窗口切换突刺,平滑度更高。代价是每个请求要存一条 ZSET 元素,
 * 内存占用与窗口内请求数成正比。</p>
 */
public class SlidingWindowRateLimiter extends AbstractLuaRateLimiter {

    /**
     * Lua 脚本说明:
     * KEYS[1] = 限流 key(ZSET)
     * ARGV[1] = 当前时间戳(ms)
     * ARGV[2] = 窗口左边界(ms)
     * ARGV[3] = 窗口大小(ms,用于 EXPIRE)
     * ARGV[4] = 允许的最大请求数
     * ARGV[5] = 唯一成员标识(防止同一毫秒多次请求 ZADD 被去重)
     *
     * 返回 1 表示放行,0 表示超限。
     */
    private static final String LUA_SCRIPT =
            "redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, ARGV[2])\n" +
            "local current = redis.call('ZCARD', KEYS[1])\n" +
            "if tonumber(current) >= tonumber(ARGV[4]) then\n" +
            "  return 0\n" +
            "end\n" +
            "redis.call('ZADD', KEYS[1], ARGV[1], ARGV[5])\n" +
            "redis.call('PEXPIRE', KEYS[1], ARGV[3])\n" +
            "return 1\n";

    public SlidingWindowRateLimiter(LettuceCommandAdapter masterAdapter, String keyPrefix, boolean failOpen) {
        super(masterAdapter, keyPrefix, failOpen);
    }

    @Override
    public RateLimitStrategy getStrategy() {
        return RateLimitStrategy.SLIDING_WINDOW;
    }

    @Override
    protected boolean doTryAcquire(String fullKey, long permits, Duration window) {
        long now = System.currentTimeMillis();
        long windowMillis = window.toMillis();
        long windowStart = now - windowMillis;
        // 唯一成员:时间戳 + 纳秒,基本消除同毫秒并发去重的概率
        String member = now + ":" + System.nanoTime();

        Long allow = masterAdapter().eval(
                LUA_SCRIPT,
                ScriptOutputType.INTEGER,
                new String[]{fullKey},
                String.valueOf(now),
                String.valueOf(windowStart),
                String.valueOf(windowMillis),
                String.valueOf(permits),
                member
        );
        return allow != null && allow == 1L;
    }
}
