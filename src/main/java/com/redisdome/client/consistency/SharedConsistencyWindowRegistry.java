package com.redisdome.client.consistency;

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import com.redisdome.client.lettuce.LettuceCommandAdapter;
import io.lettuce.core.RedisException;
import io.lettuce.core.SetArgs;
import java.time.Duration;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 多实例共享的一致性窗口登记表(Redis L2 + Caffeine L1)。
 *
 * <pre>
 *     写: SET _rw:flag:&lt;key&gt; 1 PX &lt;windowMillis&gt;
 *     读: 1) L1 Caffeine 命中 → 返回 true
 *         2) L1 未命中 → EXISTS _rw:flag:&lt;key&gt;
 *            存在  → 写入 L1,返回 true
 *            不存在 → 返回 false
 * </pre>
 *
 * <p>这里依赖 {@link LettuceCommandAdapter} 而不是具体的 Lettuce 连接,
 * 这样 standalone / sentinel / cluster 三种拓扑都能工作。</p>
 */
public class SharedConsistencyWindowRegistry implements ConsistencyWindowRegistry {

    private static final Logger log = LoggerFactory.getLogger(SharedConsistencyWindowRegistry.class);

    private final Duration consistencyWindow;
    private final String keyPrefix;
    private final LettuceCommandAdapter masterAdapter;
    private final Cache<String, Boolean> l1Cache;

    public SharedConsistencyWindowRegistry(
            Duration consistencyWindow,
            long maximumSize,
            String keyPrefix,
            LettuceCommandAdapter masterAdapter) {
        if (consistencyWindow == null || consistencyWindow.isNegative() || consistencyWindow.isZero()) {
            throw new IllegalArgumentException("consistencyWindow must be positive for SHARED mode");
        }
        if (maximumSize <= 0) {
            throw new IllegalArgumentException("maximumSize must be positive");
        }
        if (keyPrefix == null || keyPrefix.isBlank()) {
            throw new IllegalArgumentException("keyPrefix must not be blank");
        }
        this.consistencyWindow = consistencyWindow;
        this.keyPrefix = keyPrefix;
        this.masterAdapter = Objects.requireNonNull(masterAdapter, "masterAdapter must not be null");
        this.l1Cache = Caffeine.newBuilder()
                .expireAfterWrite(consistencyWindow)
                .maximumSize(maximumSize)
                .build();
    }

    @Override
    public void markWritten(String key) {
        String normalized = normalize(key);
        l1Cache.put(normalized, Boolean.TRUE);

        String flagKey = keyPrefix + normalized;
        try {
            masterAdapter.set(flagKey, "1", SetArgs.Builder.px(consistencyWindow.toMillis()));
        } catch (RedisException ex) {
            // 写标记失败不能让业务写也跟着失败,记录告警即可。
            // 此时本 Pod 的 L1 仍生效,跨实例的窗口暂时退化为本地窗口。
            log.warn("Mark consistency window flag failed in Redis. key={}", normalized, ex);
        }
    }

    @Override
    public boolean shouldReadFromMaster(String key) {
        String normalized = normalize(key);

        if (l1Cache.getIfPresent(normalized) != null) {
            return true;
        }

        String flagKey = keyPrefix + normalized;
        try {
            Long exists = masterAdapter.exists(flagKey);
            boolean inWindow = exists != null && exists > 0;
            if (inWindow) {
                l1Cache.put(normalized, Boolean.TRUE);
            }
            return inWindow;
        } catch (RedisException ex) {
            // 主库查询失败时保守返回 true(走主),避免误读到从库旧值
            log.warn("Check consistency window flag failed in Redis, fallback to MASTER. key={}", normalized, ex);
            return true;
        }
    }

    private static String normalize(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("redis key must not be blank");
        }
        return key;
    }
}
