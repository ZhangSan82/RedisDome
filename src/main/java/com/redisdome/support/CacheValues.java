package com.redisdome.support;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * 缓存 value 序列化 / 反序列化工具。
 *
 * <p>缓存框架内部统一以 String 形式存到 Redis:String 类型直传,其他类型走 Jackson。</p>
 * <ul>
 *     <li>Redis 主从分离层只需要支持 String 接口,最简单</li>
 *     <li>排查问题时直接 GET 命令能看到可读 JSON</li>
 *     <li>跨语言消费 Redis 数据时不会撞二进制兼容问题</li>
 * </ul>
 */
public final class CacheValues {

    private CacheValues() {}

    public static String toCacheString(Object value, ObjectMapper objectMapper) {
        if (value == null) return null;
        if (value instanceof String s) return s;
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException(
                    "Serialize cache value failed. valueType=" + value.getClass().getName(), ex);
        }
    }

    @SuppressWarnings("unchecked")
    public static <T> T fromCacheString(String raw, Class<T> clazz, ObjectMapper objectMapper) {
        if (raw == null) return null;
        if (clazz == String.class) return (T) raw;
        try {
            return objectMapper.readValue(raw, clazz);
        } catch (JsonProcessingException ex) {
            throw new IllegalStateException(
                    "Deserialize cache value failed. raw=" + safeTrim(raw)
                            + ", target=" + clazz.getName(), ex);
        }
    }

    /**
     * 业务上"算空"的判定:null 或者空白字符串。
     */
    public static boolean isNullOrBlank(Object value) {
        if (value == null) return true;
        return value instanceof String s && s.isBlank();
    }

    private static String safeTrim(String raw) {
        if (raw.length() <= 256) return raw;
        return raw.substring(0, 256) + "...(truncated, totalLen=" + raw.length() + ")";
    }
}
