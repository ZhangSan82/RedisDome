package com.redisdome.api;

import java.time.Duration;

/**
 * 分布式锁抽象。
 *
 * <p>不直接暴露 Redisson 的 {@code RLock},是为了让业务代码不绑死 Redisson:
 * 未来要换成 ZooKeeper / etcd / Redis 原生 SET NX 时,实现层换底即可。</p>
 *
 * <p>核心约束:</p>
 * <ul>
 *     <li>{@code tryAcquire(...)} 返回 true 时,调用方<b>必须</b>在 finally 里调用 {@link #release()}</li>
 *     <li>{@code lease} 时间必须大于业务执行的最坏耗时,否则锁会自动过期被其他线程抢走,导致并发执行</li>
 *     <li>{@link #release} 内部应该自动检查"锁是否仍属于当前线程",避免误释放别人的锁</li>
 * </ul>
 */
public interface DistributedLock {

    /**
     * 尝试获取锁,在 wait 时间内未拿到则返回 false。
     *
     * @param wait  最多等待时间
     * @param lease 拿到锁后最长持有时间。超过该时间锁会被服务端自动释放,
     *              避免持锁线程崩溃后死锁。
     * @return true 表示成功拿到锁
     */
    boolean tryAcquire(Duration wait, Duration lease) throws InterruptedException;

    /**
     * 安全释放锁。即使锁已经被 lease 时间自动释放,本方法也不应抛出异常。
     */
    void release();

    /**
     * 当前线程是否仍然持有这把锁。用于业务侧自查,避免长事务里锁早已被自动释放。
     */
    boolean isHeldByCurrentThread();
}
