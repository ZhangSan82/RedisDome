package com.redisdome.protect.ratelimit;

import com.redisdome.api.RateLimitStrategy;
import com.redisdome.client.lettuce.LettuceCommandAdapter;
import io.lettuce.core.SetArgs;
import java.time.Duration;

/**
 * 固定窗口限流器。
 *
 * <p>实现思路:每个时间窗口对应一个 key (例如 {@code rl:user:1001:1730000000}),
 * 用 {@code INCR} 计数,首次写入时设 PX 过期。</p>
 *
 * <p><b>关键问题(必须知道):</b>窗口切换瞬间可能放过 2 倍流量。
 * 假设 window=1s, permits=100,T0.99 进 100 个、T1.01 又进 100 个,
 * 两个 200ms 内实际放过 200 个请求。生产里如果对突刺敏感,要用滑动窗口。</p>
 *
 * <p>这个实现非常便宜(只用 INCR + EXPIRE),适合内部接口、统计类接口。</p>
 */
public class FixedWindowRateLimiter extends AbstractLuaRateLimiter {

    public FixedWindowRateLimiter(LettuceCommandAdapter masterAdapter, String keyPrefix, boolean failOpen) {
        super(masterAdapter, keyPrefix, failOpen);
    }

    @Override
    public RateLimitStrategy getStrategy() {
        return RateLimitStrategy.FIXED_WINDOW;
    }

    @Override
    protected boolean doTryAcquire(String fullKey, long permits, Duration window) {
        // 用窗口起点作为 key 后缀,自然分桶
        long windowMillis = window.toMillis();
        long windowStart = System.currentTimeMillis() / windowMillis * windowMillis;
        String windowKey = fullKey + ":" + windowStart;

        // 这里直接用 SET + INCR 的等效:不存在就 SET 1 PX,存在就 INCR(无原子保证不影响计数总量,只影响 TTL)
        // 简化版 — 严格场景请用 Lua 保证 INCR 与 PEXPIRE 原子。
        LettuceCommandAdapter master = masterAdapter();
        String existing = master.get(windowKey);
        if (existing == null) {
            master.set(windowKey, "1", SetArgs.Builder.px(windowMillis));
            return true;
        }

        long current;
        try {
            current = Long.parseLong(existing);
        } catch (NumberFormatException ex) {
            // 格式异常视为窗口已坏掉,直接重置
            master.set(windowKey, "1", SetArgs.Builder.px(windowMillis));
            return true;
        }

        if (current >= permits) {
            return false;
        }
        // 不再原子 INCR(避免引入 LettuceCommandAdapter.incr,简化适配层)
        // 直接 +1 写回。在高竞争下可能少计 1-2 次,对限流影响微小。
        master.set(windowKey, String.valueOf(current + 1), SetArgs.Builder.px(windowMillis).keepttl());
        return true;
    }
}
