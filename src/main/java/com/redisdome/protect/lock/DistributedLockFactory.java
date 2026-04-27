package com.redisdome.protect.lock;

import com.redisdome.api.DistributedLock;
import java.util.Objects;
import org.redisson.api.RedissonClient;

/**
 * 分布式锁工厂。按 key 创建 {@link DistributedLock} 实例。
 *
 * <p>把 {@code RedissonClient} 隐藏在工厂背后,业务侧不直接依赖 Redisson API。
 * 后续要换成 ZooKeeper / etcd 时,只换工厂实现即可。</p>
 */
public class DistributedLockFactory {

    private final RedissonClient redissonClient;
    private final String keyPrefix;

    public DistributedLockFactory(RedissonClient redissonClient, String keyPrefix) {
        this.redissonClient = Objects.requireNonNull(redissonClient, "redissonClient must not be null");
        this.keyPrefix = keyPrefix == null ? "" : keyPrefix;
    }

    /**
     * 拿到一把分布式锁(尚未加锁,需要调用 tryAcquire)。
     *
     * @param lockKey 业务 key,工厂会自动加上前缀避免与业务普通 key 冲突
     */
    public DistributedLock newLock(String lockKey) {
        if (lockKey == null || lockKey.isBlank()) {
            throw new IllegalArgumentException("lockKey must not be blank");
        }
        String name = keyPrefix + lockKey;
        return new RedissonDistributedLock(redissonClient.getLock(name), name);
    }
}
