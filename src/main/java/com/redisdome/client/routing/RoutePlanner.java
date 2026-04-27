package com.redisdome.client.routing;

import com.redisdome.api.ReadConsistency;
import com.redisdome.client.consistency.ConsistencyWindowRegistry;
import java.util.Objects;

/**
 * Redis 读写路由决策器。
 *
 * <p>纯逻辑类:不持有连接、不发起网络调用。只根据"读 / 写"、"一致性级别"、
 * "是否在写后窗口内"决定下一跳是主节点还是从节点。</p>
 */
public class RoutePlanner {

    private final ConsistencyWindowRegistry consistencyWindowRegistry;

    public RoutePlanner(ConsistencyWindowRegistry consistencyWindowRegistry) {
        this.consistencyWindowRegistry =
                Objects.requireNonNull(consistencyWindowRegistry, "consistencyWindowRegistry must not be null");
    }

    /**
     * 写请求固定主节点。
     */
    public NodeRole selectForWrite() {
        return NodeRole.MASTER;
    }

    /**
     * 读请求按一致性级别决策。
     *
     * <ol>
     *     <li>{@link ReadConsistency#STRONG}:固定主节点</li>
     *     <li>{@link ReadConsistency#READ_YOUR_WRITES}(默认):窗口内主,窗口外从</li>
     *     <li>{@link ReadConsistency#EVENTUAL}:从节点</li>
     *     <li>null → 按 {@code READ_YOUR_WRITES} 处理</li>
     * </ol>
     */
    public NodeRole selectForRead(String key, ReadConsistency consistency) {
        ReadConsistency target = consistency == null ? ReadConsistency.READ_YOUR_WRITES : consistency;

        if (target == ReadConsistency.STRONG) {
            return NodeRole.MASTER;
        }
        if (target == ReadConsistency.READ_YOUR_WRITES
                && consistencyWindowRegistry.shouldReadFromMaster(key)) {
            return NodeRole.MASTER;
        }
        return NodeRole.REPLICA;
    }
}
