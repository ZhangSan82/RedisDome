package com.redisdome.config;

import com.redisdome.client.topology.ClusterProperties;
import com.redisdome.client.topology.SentinelProperties;
import com.redisdome.client.topology.TopologyMode;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.NestedConfigurationProperty;

/**
 * RedisDome 一站式企业 Redis 组件总配置。
 *
 * <p>所有以 {@code app.redis} 开头的配置都会绑定到这个对象。配置按职责分块:</p>
 * <ul>
 *     <li>顶层:{@link #enabled} / {@link #topology}</li>
 *     <li>拓扑:{@link #standalone} / {@link #sentinel} / {@link #cluster}(三选一)</li>
 *     <li>客户端:{@link #client}</li>
 *     <li>读写分离:{@link #readWrite}</li>
 *     <li>熔断:{@link #circuitBreaker}</li>
 *     <li>分布式缓存(防三毒):{@link #distributedCache}</li>
 *     <li>本地 L1:{@link #localCache}</li>
 *     <li>限流:{@link #rateLimit}</li>
 * </ul>
 */
@ConfigurationProperties(prefix = "app.redis")
public class RedisEnterpriseProperties {

    /** 总开关。设为 false 时整个组件不装配。 */
    private boolean enabled = true;

    /** 拓扑模式。 */
    private TopologyMode topology = TopologyMode.STANDALONE;

    @NestedConfigurationProperty
    private StandaloneTopologyProperties standalone = new StandaloneTopologyProperties();

    @NestedConfigurationProperty
    private SentinelProperties sentinel = new SentinelProperties();

    @NestedConfigurationProperty
    private ClusterProperties cluster = new ClusterProperties();

    @NestedConfigurationProperty
    private ClientProperties client = new ClientProperties();

    @NestedConfigurationProperty
    private ReadWriteProperties readWrite = new ReadWriteProperties();

    @NestedConfigurationProperty
    private CircuitBreakerProperties circuitBreaker = new CircuitBreakerProperties();

    @NestedConfigurationProperty
    private DistributedCacheProperties distributedCache = new DistributedCacheProperties();

    @NestedConfigurationProperty
    private LocalCacheProperties localCache = new LocalCacheProperties();

    @NestedConfigurationProperty
    private RateLimitProperties rateLimit = new RateLimitProperties();

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public TopologyMode getTopology() { return topology; }
    public void setTopology(TopologyMode topology) { this.topology = topology; }
    public StandaloneTopologyProperties getStandalone() { return standalone; }
    public void setStandalone(StandaloneTopologyProperties standalone) {
        this.standalone = standalone == null ? new StandaloneTopologyProperties() : standalone;
    }
    public SentinelProperties getSentinel() { return sentinel; }
    public void setSentinel(SentinelProperties sentinel) {
        this.sentinel = sentinel == null ? new SentinelProperties() : sentinel;
    }
    public ClusterProperties getCluster() { return cluster; }
    public void setCluster(ClusterProperties cluster) {
        this.cluster = cluster == null ? new ClusterProperties() : cluster;
    }
    public ClientProperties getClient() { return client; }
    public void setClient(ClientProperties client) { this.client = client == null ? new ClientProperties() : client; }
    public ReadWriteProperties getReadWrite() { return readWrite; }
    public void setReadWrite(ReadWriteProperties readWrite) {
        this.readWrite = readWrite == null ? new ReadWriteProperties() : readWrite;
    }
    public CircuitBreakerProperties getCircuitBreaker() { return circuitBreaker; }
    public void setCircuitBreaker(CircuitBreakerProperties circuitBreaker) {
        this.circuitBreaker = circuitBreaker == null ? new CircuitBreakerProperties() : circuitBreaker;
    }
    public DistributedCacheProperties getDistributedCache() { return distributedCache; }
    public void setDistributedCache(DistributedCacheProperties distributedCache) {
        this.distributedCache = distributedCache == null ? new DistributedCacheProperties() : distributedCache;
    }
    public LocalCacheProperties getLocalCache() { return localCache; }
    public void setLocalCache(LocalCacheProperties localCache) {
        this.localCache = localCache == null ? new LocalCacheProperties() : localCache;
    }
    public RateLimitProperties getRateLimit() { return rateLimit; }
    public void setRateLimit(RateLimitProperties rateLimit) {
        this.rateLimit = rateLimit == null ? new RateLimitProperties() : rateLimit;
    }
}
