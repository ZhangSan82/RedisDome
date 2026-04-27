package com.redisdome.support;

import java.util.Objects;

/**
 * 缓存 key 拼接工具。统一在框架层做拼接,可以避免业务侧因为分隔符不一致 / 拼错顺序导致
 * "看起来一样实际不一样" 的诡异 cache miss。
 *
 * <pre>
 *     CacheKeys.of("user", "profile", String.valueOf(userId));
 *     // → "user:profile:1001"
 * </pre>
 */
public final class CacheKeys {

    /** Redis 社区惯例分隔符,与 RDM 等工具的目录树展示天然兼容。 */
    public static final String SEPARATOR = ":";

    private CacheKeys() {}

    public static String of(String... segments) {
        Objects.requireNonNull(segments, "segments must not be null");
        if (segments.length == 0) {
            throw new IllegalArgumentException("segments must not be empty");
        }
        StringBuilder sb = new StringBuilder();
        for (int i = 0; i < segments.length; i++) {
            String segment = segments[i];
            if (segment == null || segment.isBlank()) {
                throw new IllegalArgumentException("segment[" + i + "] must not be blank");
            }
            if (i > 0) {
                sb.append(SEPARATOR);
            }
            sb.append(segment);
        }
        return sb.toString();
    }

    public static String requireNonBlank(String key) {
        if (key == null || key.isBlank()) {
            throw new IllegalArgumentException("redis key must not be blank");
        }
        return key;
    }
}
