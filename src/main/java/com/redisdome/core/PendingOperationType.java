package com.redisdome.core;

/**
 * Redis 故障期未完成操作的类型。
 *
 * <p>这类操作记录在本地待修复表里,Redis 恢复后会被自动回放,以保证最终一致。</p>
 */
public enum PendingOperationType {

    /**
     * 写入失败 / 熔断中跳过 → Redis 中可能还是旧值。
     *
     * <p>本地已经持有"新值",所以读路径在窗口内必须直接返回新值,不能去 Redis 读旧的。</p>
     */
    UPSERT,

    /**
     * 删除失败 / 熔断中跳过 → Redis 中可能残留旧值。
     *
     * <p>读路径在窗口内必须绕开 Redis,直接回源数据源。</p>
     */
    INVALIDATE
}
