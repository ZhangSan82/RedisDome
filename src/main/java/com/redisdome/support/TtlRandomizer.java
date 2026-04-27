package com.redisdome.support;

import java.time.Duration;
import java.util.concurrent.ThreadLocalRandom;

/**
 * TTL 随机化工具——防缓存雪崩的最便宜手段。
 *
 * <p>缓存雪崩的最常见成因:业务批量预热 / 批量刷新缓存时所有 key 用同一个 TTL,
 * 一段时间后大量 key 在同一秒过期,瞬间所有读请求穿透到 DB。</p>
 *
 * <p>解法:在原始 TTL 基础上加 ±ratio 的随机抖动,把过期时间打散到一个时间窗口里。</p>
 */
public final class TtlRandomizer {

    private TtlRandomizer() {}

    public static long randomize(long baseMillis, double ratio) {
        if (baseMillis <= 0 || ratio <= 0d) return baseMillis;
        long fluctuation = (long) (baseMillis * ratio);
        if (fluctuation == 0) return baseMillis;
        return baseMillis + ThreadLocalRandom.current().nextLong(-fluctuation, fluctuation + 1);
    }

    public static Duration randomize(Duration base, double ratio) {
        if (base == null) return null;
        return Duration.ofMillis(randomize(base.toMillis(), ratio));
    }
}
