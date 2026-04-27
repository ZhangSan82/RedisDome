package com.redisdome.client.consistency;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.github.benmanes.caffeine.cache.Ticker;
import java.time.Clock;
import java.time.Duration;
import java.util.Objects;

/**
 * 基于 Caffeine 的本地一致性窗口登记表(单 JVM 内有效)。
 *
 * <p>对比裸 {@code ConcurrentHashMap},Caffeine 提供:</p>
 * <ul>
 *     <li>原生 {@code expireAfterWrite},不需要业务代码自己判断过期</li>
 *     <li>{@code maximumSize} 限制内存上限,W-TinyLFU 淘汰算法</li>
 *     <li>分段锁 + 异步清理,并发性能远好于 HashMap 全量遍历</li>
 * </ul>
 */
public class LocalConsistencyWindowRegistry implements ConsistencyWindowRegistry {

    private final Cache<String, Boolean> cache;

    public LocalConsistencyWindowRegistry(Duration consistencyWindow, long maximumSize, Clock clock) {
        if (consistencyWindow == null || consistencyWindow.isNegative()) {
            throw new IllegalArgumentException("consistencyWindow must be zero or positive");
        }
        if (maximumSize <= 0) {
            throw new IllegalArgumentException("maximumSize must be positive");
        }
        Objects.requireNonNull(clock, "clock must not be null");

        Ticker ticker = () -> clock.instant().toEpochMilli() * 1_000_000L;

        this.cache = Caffeine.newBuilder()
                .expireAfterWrite(consistencyWindow)
                .maximumSize(maximumSize)
                .ticker(ticker)
                .build();
    }

    @Override
    public void markWritten(String key) {
        cache.put(normalize(key), Boolean.TRUE);
    }

    @Override
    public boolean shouldReadFromMaster(String key) {
        return cache.getIfPresent(normalize(key)) != null;
    }

    private static String normalize(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("redis key must not be blank");
        }
        return key;
    }
}
