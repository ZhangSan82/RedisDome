package com.redisdome.client.consistency;

/**
 * 写后读一致性窗口登记表的抽象接口。
 *
 * <p>抽象成接口的目的:用同一组路由代码,无差别地支持单实例和多实例两种部署形态。</p>
 * <ul>
 *     <li>{@link LocalConsistencyWindowRegistry}:本地 Caffeine 缓存,单实例使用</li>
 *     <li>{@link SharedConsistencyWindowRegistry}:Redis 主库 + Caffeine L1,多实例使用</li>
 * </ul>
 */
public interface ConsistencyWindowRegistry {

    /**
     * 标记某个 key 刚刚发生过写操作。
     */
    void markWritten(String key);

    /**
     * 查询某个 key 此刻是否仍处于写后读一致性窗口内。
     *
     * @return true 表示仍在窗口内,应该读主库;false 表示窗口已过期或从未被标记
     */
    boolean shouldReadFromMaster(String key);
}
