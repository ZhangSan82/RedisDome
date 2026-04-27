package com.redisdome.protect.ratelimit;

import com.redisdome.api.RateLimitStrategy;
import com.redisdome.client.lettuce.LettuceCommandAdapter;
import io.lettuce.core.ScriptOutputType;
import java.time.Duration;

/**
 * 令牌桶限流器(基于 HASH + Lua,原子操作)。
 *
 * <p>原理:Redis HASH 里存两个字段</p>
 * <ul>
 *     <li>{@code tokens}     当前桶里剩余的令牌数</li>
 *     <li>{@code lastRefill} 上次补充令牌的时间戳(ms)</li>
 * </ul>
 *
 * <p>每次 tryAcquire 时根据"上次补充时间到现在的时间差 × 速率"补足令牌(不超过桶容量),
 * 再尝试扣减一个。这是经典的"懒加载"令牌桶,不需要后台 timer 定时填充。</p>
 *
 * <p>令牌桶的特点:允许短时突发(桶满时可以连续放过 capacity 个请求),
 * 但平均速率受限。适合"允许突发但限平均"的场景,例如批量任务、第三方 API 调用。</p>
 */
public class TokenBucketRateLimiter extends AbstractLuaRateLimiter {

    /**
     * KEYS[1] = HASH key
     * ARGV[1] = 桶容量
     * ARGV[2] = 每毫秒补充速率
     * ARGV[3] = 当前时间戳(ms)
     * ARGV[4] = 本次申请的令牌数
     * ARGV[5] = HASH key 的过期时间(ms,防止冷 key 残留)
     *
     * 返回 1 表示放行,0 表示令牌不足。
     */
    private static final String LUA_SCRIPT =
            "local bucket = redis.call('HMGET', KEYS[1], 'tokens', 'lastRefill')\n" +
            "local capacity = tonumber(ARGV[1])\n" +
            "local rate = tonumber(ARGV[2])\n" +
            "local now = tonumber(ARGV[3])\n" +
            "local need = tonumber(ARGV[4])\n" +
            "local ttl = tonumber(ARGV[5])\n" +
            "local tokens = tonumber(bucket[1])\n" +
            "local lastRefill = tonumber(bucket[2])\n" +
            "if tokens == nil then\n" +
            "  tokens = capacity\n" +
            "  lastRefill = now\n" +
            "else\n" +
            "  local delta = math.max(0, now - lastRefill) * rate\n" +
            "  tokens = math.min(capacity, tokens + delta)\n" +
            "  lastRefill = now\n" +
            "end\n" +
            "if tokens < need then\n" +
            "  redis.call('HMSET', KEYS[1], 'tokens', tokens, 'lastRefill', lastRefill)\n" +
            "  redis.call('PEXPIRE', KEYS[1], ttl)\n" +
            "  return 0\n" +
            "end\n" +
            "tokens = tokens - need\n" +
            "redis.call('HMSET', KEYS[1], 'tokens', tokens, 'lastRefill', lastRefill)\n" +
            "redis.call('PEXPIRE', KEYS[1], ttl)\n" +
            "return 1\n";

    public TokenBucketRateLimiter(LettuceCommandAdapter masterAdapter, String keyPrefix, boolean failOpen) {
        super(masterAdapter, keyPrefix, failOpen);
    }

    @Override
    public RateLimitStrategy getStrategy() {
        return RateLimitStrategy.TOKEN_BUCKET;
    }

    /**
     * 在令牌桶语义里:
     * <ul>
     *     <li>permits = 桶容量</li>
     *     <li>window  = 装满整个桶需要的时间(rate = capacity / window)</li>
     * </ul>
     * 这样配置直观:"每 1s 内最多 100 次,可以一次性突发 100"。
     */
    @Override
    protected boolean doTryAcquire(String fullKey, long permits, Duration window) {
        long now = System.currentTimeMillis();
        long windowMillis = window.toMillis();
        // 速率 = capacity / windowMillis (令牌/ms),用 double 避免整数精度丢失
        double rate = (double) permits / (double) windowMillis;
        // HASH key 的 TTL 设为 2 倍窗口长度,防止冷 key 永久驻留
        long ttl = windowMillis * 2;

        Long allow = masterAdapter().eval(
                LUA_SCRIPT,
                ScriptOutputType.INTEGER,
                new String[]{fullKey},
                String.valueOf(permits),
                String.valueOf(rate),
                String.valueOf(now),
                "1",
                String.valueOf(ttl)
        );
        return allow != null && allow == 1L;
    }
}
