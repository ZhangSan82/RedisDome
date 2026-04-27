package com.redisdome.client.topology;

/**
 * Redis 拓扑模式。三种企业部署形态:
 *
 * <ul>
 *     <li>{@link #STANDALONE} 静态主从,master/replica URI 写死在配置里</li>
 *     <li>{@link #SENTINEL}   哨兵高可用,主备切换自动感知</li>
 *     <li>{@link #CLUSTER}    分片集群,16384 槽位由 CRC16 路由</li>
 * </ul>
 */
public enum TopologyMode {
    STANDALONE,
    SENTINEL,
    CLUSTER
}
