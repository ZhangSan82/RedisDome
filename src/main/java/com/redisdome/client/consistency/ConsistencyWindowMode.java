package com.redisdome.client.consistency;

/**
 * 写后读一致性窗口的存储模式。
 */
public enum ConsistencyWindowMode {
    /**
     * 单实例模式:登记表存放在本地 JVM 内存(Caffeine)。
     *
     * <p>实现简单、零网络开销,但仅限单实例应用使用。多实例部署时,
     * A 节点写入登记的 key,B 节点完全不知道,仍然会路由到从库读旧值。</p>
     */
    LOCAL,

    /**
     * 多实例模式:登记表存放在 Redis 主库,多 Pod 共享。
     *
     * <p>每次写主库时额外写一个 {@code _rw:flag:&lt;key&gt;} 标记 + PX 过期。
     * 读取时本地 L1 未命中再向主库 EXISTS 查询。</p>
     */
    SHARED
}
