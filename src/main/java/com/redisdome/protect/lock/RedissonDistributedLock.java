package com.redisdome.protect.lock;

import com.redisdome.api.DistributedLock;
import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.redisson.api.RLock;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * 基于 Redisson 的分布式锁实现。
 *
 * <p>Redisson 的 {@code RLock} 是企业级 Redis 锁的标准实现,带几个核心特性:</p>
 * <ul>
 *     <li><b>原子性 lock + leaseTime</b>:用 Lua 脚本保证锁本体和过期时间一起设置,
 *         避免 SET NX EX 在 Redis 5 之前的两步操作竞态</li>
 *     <li><b>WatchDog 自动续期</b>:lease=-1 时 Redisson 会启动 WatchDog,
 *         每隔 lockTimeout/3 自动续期,业务时间不可控时也不会被自动释放</li>
 *     <li><b>可重入</b>:同一个线程可以多次拿同一把锁,内部计数</li>
 *     <li><b>线程持有校验</b>:释放时检查锁是否仍属于当前线程,避免误释放</li>
 * </ul>
 */
public class RedissonDistributedLock implements DistributedLock {

    private static final Logger log = LoggerFactory.getLogger(RedissonDistributedLock.class);

    private final RLock rLock;
    private final String name;

    public RedissonDistributedLock(RLock rLock, String name) {
        this.rLock = Objects.requireNonNull(rLock, "rLock must not be null");
        this.name = Objects.requireNonNull(name, "name must not be null");
    }

    @Override
    public boolean tryAcquire(Duration wait, Duration lease) throws InterruptedException {
        long waitMs = wait == null ? 0L : wait.toMillis();
        long leaseMs = lease == null ? -1L : lease.toMillis();
        return rLock.tryLock(waitMs, leaseMs, TimeUnit.MILLISECONDS);
    }

    @Override
    public void release() {
        if (!rLock.isHeldByCurrentThread()) {
            // leaseTime 过期被自动释放 / 已经被释放过。
            // 频繁出现这条日志说明 leaseTime 配置过短,需要调大或改成 WatchDog 模式。
            log.debug("Lock {} already released or held by another thread, skip unlock.", name);
            return;
        }
        try {
            rLock.unlock();
        } catch (Exception ex) {
            log.warn("Unlock {} failed.", name, ex);
        }
    }

    @Override
    public boolean isHeldByCurrentThread() {
        return rLock.isHeldByCurrentThread();
    }
}
