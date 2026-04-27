package com.redisdome.api;

/**
 * 缓存读取前的自定义拦截器(函数式接口)。
 *
 * <p>布隆过滤器有一个公认的硬伤:<b>只能加,不能删</b>。
 * 如果某个 key 已经被业务真正删除了,但还在布隆过滤器里,那么后续 safeGet
 * 会判定"可能存在"从而进入回源流程,而不是被拦在门外。</p>
 *
 * <p>{@code CacheGetFilter} 就是给业务方提供的"二次拦截"机会:业务可以维护一个
 * 黑名单(比如已删除用户 id 的小集合),在布隆判断之前先过滤一遍。
 * 返回 true 表示"我确认这个 key 已经无效",safeGet 直接返回 null,连布隆都不查。</p>
 *
 * @param <T> 过滤参数类型,通常是 String key
 */
@FunctionalInterface
public interface CacheGetFilter<T> {
    /**
     * @return true 表示拦截(视为缓存不存在),false 表示放行
     */
    boolean filter(T param);
}
