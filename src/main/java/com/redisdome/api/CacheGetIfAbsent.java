package com.redisdome.api;

/**
 * safeGet 的"全部找不到"后置回调(函数式接口)。
 *
 * <p>当缓存里没有、{@link CacheLoader#load()} 从数据源也加载不到时,
 * 业务通常需要做一些动作:</p>
 * <ul>
 *     <li>写一个短 TTL 的空值缓存,防止后续相同 key 反复穿透</li>
 *     <li>把 key 补加到布隆过滤器里,下次直接拦截</li>
 *     <li>记录埋点 / 触发风控规则 / 推送告警</li>
 * </ul>
 *
 * @param <T> 参数类型,通常是 String key
 */
@FunctionalInterface
public interface CacheGetIfAbsent<T> {
    void execute(T param);
}
