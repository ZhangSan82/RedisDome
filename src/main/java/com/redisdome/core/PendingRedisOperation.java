package com.redisdome.core;

/**
 * 待修复的 Redis 操作描述。
 *
 * <p>保存恢复 Redis 正确状态所需的最小信息:</p>
 * <ul>
 *     <li>{@link #type}        操作类型(UPSERT / INVALIDATE)</li>
 *     <li>{@link #value}       新值(仅 UPSERT 需要,读路径会直接返回)</li>
 *     <li>{@link #replayAction} 回放动作,Redis 恢复后由熔断器允许时执行</li>
 * </ul>
 *
 * <p>不可变值对象,创建后字段不变。Caffeine 缓存到期或 TTL 过后会被自动淘汰,
 * 也就是说"超过修复窗口的故障"会被放弃,转而依赖业务侧的容错语义。</p>
 */
public final class PendingRedisOperation {

    private final PendingOperationType type;
    private final Object value;
    private final Runnable replayAction;

    private PendingRedisOperation(PendingOperationType type, Object value, Runnable replayAction) {
        this.type = type;
        this.value = value;
        this.replayAction = replayAction;
    }

    /**
     * 构造一个待补写操作。Redis 恢复后会重放 replayAction,直到成功或被驱逐。
     */
    public static PendingRedisOperation upsert(Object value, Runnable replayAction) {
        return new PendingRedisOperation(PendingOperationType.UPSERT, value, replayAction);
    }

    /**
     * 构造一个待删除操作。
     */
    public static PendingRedisOperation invalidate(Runnable replayAction) {
        return new PendingRedisOperation(PendingOperationType.INVALIDATE, null, replayAction);
    }

    public PendingOperationType getType() {
        return type;
    }

    public Object getValue() {
        return value;
    }

    public Runnable getReplayAction() {
        return replayAction;
    }
}
