package com.redisdome.client.routing;

/**
 * Redis 节点角色。路由器返回的是逻辑角色,不是连接对象。
 *
 * <p>解耦的好处:策略层可以脱离 Redis 单测;实现层切换 Lettuce → Jedis 时,
 * 路由决策代码不用动。</p>
 */
public enum NodeRole {
    MASTER,
    REPLICA
}
