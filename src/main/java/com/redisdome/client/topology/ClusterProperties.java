package com.redisdome.client.topology;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * Redis Cluster 分片集群配置。
 *
 * <p>Redis Cluster 把数据按 CRC16(key) % 16384 映射到 16384 个槽位,
 * 每个 master 负责一段槽位区间,从节点跟随对应 master 复制。</p>
 *
 * <p>客户端只需要配置任意几个种子节点,Lettuce 会自动通过 {@code CLUSTER NODES} 命令
 * 拿到完整拓扑,并订阅拓扑变化(扩缩容时槽位迁移)。</p>
 */
public class ClusterProperties {

    /**
     * 种子节点列表,格式 {@code redis://host:port}。Lettuce 会从中任选一个建立初始连接,
     * 然后通过 CLUSTER NODES 发现完整集群。
     *
     * <p>生产建议提供 3-5 个种子,避免单个种子失败时无法初始化。</p>
     */
    private List<String> nodes = new ArrayList<>();

    /**
     * MOVED / ASK 重定向最大次数。
     *
     * <p>Cluster 槽位迁移时,客户端打到旧 master 会收到 MOVED 重定向到新 master。
     * 这个上限避免槽位频繁迁移时无限重定向。</p>
     */
    private int maxRedirects = 5;

    /**
     * 拓扑自动刷新间隔。0 表示关闭周期刷新,只在 MOVED 时被动刷新。
     */
    private Duration topologyRefreshPeriod = Duration.ofSeconds(30);

    /**
     * 是否启用基于事件的自适应刷新(MOVED / ASK / 节点掉线时立刻刷新)。
     */
    private boolean adaptiveRefresh = true;

    public List<String> getNodes() { return nodes; }
    public void setNodes(List<String> nodes) {
        this.nodes = nodes == null ? new ArrayList<>() : new ArrayList<>(nodes);
    }
    public int getMaxRedirects() { return maxRedirects; }
    public void setMaxRedirects(int maxRedirects) { this.maxRedirects = maxRedirects; }
    public Duration getTopologyRefreshPeriod() { return topologyRefreshPeriod; }
    public void setTopologyRefreshPeriod(Duration topologyRefreshPeriod) {
        this.topologyRefreshPeriod = topologyRefreshPeriod;
    }
    public boolean isAdaptiveRefresh() { return adaptiveRefresh; }
    public void setAdaptiveRefresh(boolean adaptiveRefresh) { this.adaptiveRefresh = adaptiveRefresh; }
}
