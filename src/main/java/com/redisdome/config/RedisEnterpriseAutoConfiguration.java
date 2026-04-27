package com.redisdome.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.redisdome.api.Cache;
import com.redisdome.api.DistributedCache;
import com.redisdome.api.MultistageCache;
import com.redisdome.api.RateLimitStrategy;
import com.redisdome.api.RateLimiter;
import com.redisdome.api.ReadWriteOperations;
import com.redisdome.client.consistency.ConsistencyWindowMode;
import com.redisdome.client.consistency.ConsistencyWindowRegistry;
import com.redisdome.client.consistency.LocalConsistencyWindowRegistry;
import com.redisdome.client.consistency.SharedConsistencyWindowRegistry;
import com.redisdome.client.lettuce.ClusterCommandAdapter;
import com.redisdome.client.lettuce.LettuceCommandAdapter;
import com.redisdome.client.lettuce.LettuceReadWriteOperations;
import com.redisdome.client.lettuce.StandaloneCommandAdapter;
import com.redisdome.client.routing.RoutePlanner;
import com.redisdome.client.topology.ClusterProperties;
import com.redisdome.client.topology.SentinelProperties;
import com.redisdome.client.topology.TopologyMode;
import com.redisdome.core.DefaultDistributedCache;
import com.redisdome.core.DefaultMultistageCache;
import com.redisdome.local.LocalCacheManager;
import com.redisdome.protect.bloom.BloomFilterFactory;
import com.redisdome.protect.lock.DistributedLockFactory;
import com.redisdome.protect.ratelimit.FixedWindowRateLimiter;
import com.redisdome.protect.ratelimit.SlidingWindowRateLimiter;
import com.redisdome.protect.ratelimit.TokenBucketRateLimiter;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.lettuce.core.ClientOptions;
import io.lettuce.core.ReadFrom;
import io.lettuce.core.RedisClient;
import io.lettuce.core.RedisURI;
import io.lettuce.core.SocketOptions;
import io.lettuce.core.TimeoutOptions;
import io.lettuce.core.cluster.ClusterClientOptions;
import io.lettuce.core.cluster.ClusterTopologyRefreshOptions;
import io.lettuce.core.cluster.RedisClusterClient;
import io.lettuce.core.cluster.api.StatefulRedisClusterConnection;
import io.lettuce.core.codec.StringCodec;
import io.lettuce.core.masterreplica.MasterReplica;
import io.lettuce.core.masterreplica.StatefulRedisMasterReplicaConnection;
import io.lettuce.core.resource.ClientResources;
import io.lettuce.core.resource.DefaultClientResources;
import java.time.Clock;
import java.util.ArrayList;
import java.util.List;
import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.redisson.config.SingleServerConfig;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * RedisDome 企业组件统一自动配置。
 *
 * <p>Bean 装配顺序(依赖关系决定):</p>
 * <pre>
 *     ClientResources  →  ClientOptions  →  RedisClient / RedisClusterClient
 *                                                      ↓
 *                          master / replica 两条连接(不同 ReadFrom)
 *                                                      ↓
 *                          LettuceCommandAdapter ×2(适配 standalone/cluster)
 *                                                      ↓
 *     Clock → ConsistencyWindowRegistry → RoutePlanner
 *                                                      ↓
 *                          CircuitBreakerRegistry → CircuitBreaker ×2
 *                                                      ↓
 *                          LettuceReadWriteOperations(底层主从分离)
 *                                                      ↓
 *                          ObjectMapper + RedissonClient
 *                                                      ↓
 *           DistributedLockFactory · BloomFilterFactory · LocalCacheManager
 *                                                      ↓
 *                          DefaultDistributedCache(防三毒)
 *                                                      ↓
 *                          DefaultMultistageCache(L1+待修复)
 *                                                      ↓
 *                          RateLimiter(按策略选)
 * </pre>
 */
@Configuration
@EnableConfigurationProperties(RedisEnterpriseProperties.class)
@ConditionalOnProperty(prefix = "app.redis", name = "enabled", havingValue = "true", matchIfMissing = true)
public class RedisEnterpriseAutoConfiguration {

    // ============== 1. Lettuce 客户端基础 ==============

    @Bean(destroyMethod = "shutdown")
    @ConditionalOnMissingBean
    public ClientResources lettuceClientResources() {
        return DefaultClientResources.builder().build();
    }

    /**
     * Standalone / Sentinel 拓扑用的 ClientOptions。
     */
    @Bean(name = "lettuceClientOptions")
    @ConditionalOnMissingBean(name = "lettuceClientOptions")
    public ClientOptions lettuceClientOptions(RedisEnterpriseProperties props) {
        ClientProperties cli = props.getClient();
        return ClientOptions.builder()
                .autoReconnect(cli.isAutoReconnect())
                .disconnectedBehavior(disconnectedBehavior(cli))
                .timeoutOptions(TimeoutOptions.builder().fixedTimeout(cli.getCommandTimeout()).build())
                .socketOptions(SocketOptions.builder()
                        .connectTimeout(cli.getCommandTimeout())
                        .keepAlive(true).build())
                .build();
    }

    /**
     * Cluster 拓扑用的 ClusterClientOptions(带拓扑订阅与刷新)。
     */
    @Bean(name = "lettuceClusterClientOptions")
    @ConditionalOnMissingBean(name = "lettuceClusterClientOptions")
    public ClusterClientOptions lettuceClusterClientOptions(RedisEnterpriseProperties props) {
        ClientProperties cli = props.getClient();
        ClusterProperties cluster = props.getCluster();

        ClusterTopologyRefreshOptions.Builder refresh = ClusterTopologyRefreshOptions.builder()
                .enableAdaptiveRefreshTrigger(
                        ClusterTopologyRefreshOptions.RefreshTrigger.MOVED_REDIRECT,
                        ClusterTopologyRefreshOptions.RefreshTrigger.PERSISTENT_RECONNECTS);
        if (cluster.isAdaptiveRefresh()) {
            refresh.enableAllAdaptiveRefreshTriggers();
        }
        if (cluster.getTopologyRefreshPeriod() != null
                && !cluster.getTopologyRefreshPeriod().isZero()) {
            refresh.enablePeriodicRefresh(cluster.getTopologyRefreshPeriod());
        }

        return ClusterClientOptions.builder()
                .autoReconnect(cli.isAutoReconnect())
                .disconnectedBehavior(disconnectedBehavior(cli))
                .timeoutOptions(TimeoutOptions.builder().fixedTimeout(cli.getCommandTimeout()).build())
                .socketOptions(SocketOptions.builder()
                        .connectTimeout(cli.getCommandTimeout())
                        .keepAlive(true).build())
                .topologyRefreshOptions(refresh.build())
                .maxRedirects(cluster.getMaxRedirects())
                .build();
    }

    private static ClientOptions.DisconnectedBehavior disconnectedBehavior(ClientProperties cli) {
        return cli.isDisconnectedRejectCommands()
                ? ClientOptions.DisconnectedBehavior.REJECT_COMMANDS
                : ClientOptions.DisconnectedBehavior.DEFAULT;
    }

    // ============== 2. 拓扑特化:RedisClient + 连接 + 适配器 ==============

    /**
     * STANDALONE / SENTINEL 拓扑下创建 RedisClient(共用一个,只差连接构建方式)。
     */
    @Bean(name = "lettuceRedisClient", destroyMethod = "shutdown")
    @ConditionalOnMissingBean(name = "lettuceRedisClient")
    @ConditionalOnProperty(prefix = "app.redis", name = "topology",
            havingValue = "STANDALONE", matchIfMissing = true)
    public RedisClient lettuceRedisClientStandalone(ClientResources resources,
                                                    @Qualifier("lettuceClientOptions") ClientOptions options) {
        RedisClient client = RedisClient.create(resources);
        client.setOptions(options);
        return client;
    }

    @Bean(name = "lettuceRedisClient", destroyMethod = "shutdown")
    @ConditionalOnMissingBean(name = "lettuceRedisClient")
    @ConditionalOnProperty(prefix = "app.redis", name = "topology", havingValue = "SENTINEL")
    public RedisClient lettuceRedisClientSentinel(ClientResources resources,
                                                  @Qualifier("lettuceClientOptions") ClientOptions options) {
        RedisClient client = RedisClient.create(resources);
        client.setOptions(options);
        return client;
    }

    /**
     * CLUSTER 拓扑用 RedisClusterClient,连接接口完全不同。
     */
    @Bean(name = "lettuceClusterClient", destroyMethod = "shutdown")
    @ConditionalOnMissingBean(name = "lettuceClusterClient")
    @ConditionalOnProperty(prefix = "app.redis", name = "topology", havingValue = "CLUSTER")
    public RedisClusterClient lettuceClusterClient(RedisEnterpriseProperties props,
                                                   ClientResources resources,
                                                   @Qualifier("lettuceClusterClientOptions")
                                                       ClusterClientOptions options) {
        ClusterProperties cluster = props.getCluster();
        if (cluster.getNodes() == null || cluster.getNodes().isEmpty()) {
            throw new IllegalArgumentException("CLUSTER 模式下必须配置 app.redis.cluster.nodes");
        }
        List<RedisURI> seeds = cluster.getNodes().stream().map(RedisURI::create).toList();
        RedisClusterClient client = RedisClusterClient.create(resources, seeds);
        client.setOptions(options);
        return client;
    }

    // ============== 2.1 master / replica 连接(STANDALONE / SENTINEL) ==============

    @Bean(name = "redisMasterRouteConnection", destroyMethod = "close")
    @ConditionalOnMissingBean(name = "redisMasterRouteConnection")
    @ConditionalOnProperty(prefix = "app.redis", name = "topology", havingValue = "STANDALONE", matchIfMissing = true)
    public StatefulRedisMasterReplicaConnection<String, String> masterReplicaConnectionMasterStandalone(
            @Qualifier("lettuceRedisClient") RedisClient client,
            RedisEnterpriseProperties props) {
        StatefulRedisMasterReplicaConnection<String, String> conn = openStandalone(client, props);
        conn.setReadFrom(ReadFrom.UPSTREAM);
        return conn;
    }

    @Bean(name = "redisReplicaRouteConnection", destroyMethod = "close")
    @ConditionalOnMissingBean(name = "redisReplicaRouteConnection")
    @ConditionalOnProperty(prefix = "app.redis", name = "topology", havingValue = "STANDALONE", matchIfMissing = true)
    public StatefulRedisMasterReplicaConnection<String, String> masterReplicaConnectionReplicaStandalone(
            @Qualifier("lettuceRedisClient") RedisClient client,
            RedisEnterpriseProperties props) {
        StatefulRedisMasterReplicaConnection<String, String> conn = openStandalone(client, props);
        conn.setReadFrom(ReadFrom.REPLICA_PREFERRED);
        return conn;
    }

    @Bean(name = "redisMasterRouteConnection", destroyMethod = "close")
    @ConditionalOnMissingBean(name = "redisMasterRouteConnection")
    @ConditionalOnProperty(prefix = "app.redis", name = "topology", havingValue = "SENTINEL")
    public StatefulRedisMasterReplicaConnection<String, String> masterReplicaConnectionMasterSentinel(
            @Qualifier("lettuceRedisClient") RedisClient client,
            RedisEnterpriseProperties props) {
        StatefulRedisMasterReplicaConnection<String, String> conn = openSentinel(client, props.getSentinel());
        conn.setReadFrom(ReadFrom.UPSTREAM);
        return conn;
    }

    @Bean(name = "redisReplicaRouteConnection", destroyMethod = "close")
    @ConditionalOnMissingBean(name = "redisReplicaRouteConnection")
    @ConditionalOnProperty(prefix = "app.redis", name = "topology", havingValue = "SENTINEL")
    public StatefulRedisMasterReplicaConnection<String, String> masterReplicaConnectionReplicaSentinel(
            @Qualifier("lettuceRedisClient") RedisClient client,
            RedisEnterpriseProperties props) {
        StatefulRedisMasterReplicaConnection<String, String> conn = openSentinel(client, props.getSentinel());
        conn.setReadFrom(ReadFrom.REPLICA_PREFERRED);
        return conn;
    }

    private static StatefulRedisMasterReplicaConnection<String, String> openStandalone(
            RedisClient client, RedisEnterpriseProperties props) {
        StandaloneTopologyProperties s = props.getStandalone();
        if (s.getMasterUri() == null || s.getMasterUri().isBlank()) {
            throw new IllegalArgumentException("STANDALONE 模式必须配置 app.redis.standalone.master-uri");
        }
        List<RedisURI> uris = new ArrayList<>();
        uris.add(RedisURI.create(s.getMasterUri()));
        for (String r : s.getReplicaUris()) {
            if (r != null && !r.isBlank()) uris.add(RedisURI.create(r));
        }
        if (uris.size() == 1) {
            return MasterReplica.connect(client, StringCodec.UTF8, uris.get(0));
        }
        return MasterReplica.connect(client, StringCodec.UTF8, uris);
    }

    private static StatefulRedisMasterReplicaConnection<String, String> openSentinel(
            RedisClient client, SentinelProperties sentinel) {
        if (sentinel.getNodes() == null || sentinel.getNodes().isEmpty()) {
            throw new IllegalArgumentException("SENTINEL 模式必须配置 app.redis.sentinel.nodes");
        }
        if (sentinel.getMasterId() == null || sentinel.getMasterId().isBlank()) {
            throw new IllegalArgumentException("SENTINEL 模式必须配置 app.redis.sentinel.master-id");
        }
        RedisURI.Builder builder = RedisURI.builder().withSentinelMasterId(sentinel.getMasterId());
        for (String node : sentinel.getNodes()) {
            String[] hp = node.split(":");
            if (hp.length != 2) {
                throw new IllegalArgumentException("Sentinel 节点格式必须 host:port,实际:" + node);
            }
            int port = Integer.parseInt(hp[1].trim());
            if (sentinel.getSentinelPassword() != null && !sentinel.getSentinelPassword().isBlank()) {
                builder.withSentinel(hp[0].trim(), port, sentinel.getSentinelPassword());
            } else {
                builder.withSentinel(hp[0].trim(), port);
            }
        }
        if (sentinel.getPassword() != null && !sentinel.getPassword().isBlank()) {
            builder.withPassword(sentinel.getPassword().toCharArray());
        }
        return MasterReplica.connect(client, StringCodec.UTF8, builder.build());
    }

    // ============== 2.2 cluster 连接 ==============

    @Bean(name = "redisClusterMasterConnection", destroyMethod = "close")
    @ConditionalOnMissingBean(name = "redisClusterMasterConnection")
    @ConditionalOnProperty(prefix = "app.redis", name = "topology", havingValue = "CLUSTER")
    public StatefulRedisClusterConnection<String, String> clusterMasterConnection(
            @Qualifier("lettuceClusterClient") RedisClusterClient client) {
        StatefulRedisClusterConnection<String, String> conn = client.connect(StringCodec.UTF8);
        conn.setReadFrom(ReadFrom.UPSTREAM);
        return conn;
    }

    @Bean(name = "redisClusterReplicaConnection", destroyMethod = "close")
    @ConditionalOnMissingBean(name = "redisClusterReplicaConnection")
    @ConditionalOnProperty(prefix = "app.redis", name = "topology", havingValue = "CLUSTER")
    public StatefulRedisClusterConnection<String, String> clusterReplicaConnection(
            @Qualifier("lettuceClusterClient") RedisClusterClient client) {
        StatefulRedisClusterConnection<String, String> conn = client.connect(StringCodec.UTF8);
        conn.setReadFrom(ReadFrom.REPLICA_PREFERRED);
        return conn;
    }

    // ============== 2.3 适配器(统一上层接口) ==============

    @Bean(name = "masterCommandAdapter")
    @ConditionalOnMissingBean(name = "masterCommandAdapter")
    public LettuceCommandAdapter masterCommandAdapter(
            RedisEnterpriseProperties props,
            ObjectProvider<StatefulRedisMasterReplicaConnection<String, String>> mrConn,
            ObjectProvider<StatefulRedisClusterConnection<String, String>> clusterConn) {
        return resolveAdapter(props, "redisMasterRouteConnection", "redisClusterMasterConnection",
                mrConn, clusterConn);
    }

    @Bean(name = "replicaCommandAdapter")
    @ConditionalOnMissingBean(name = "replicaCommandAdapter")
    public LettuceCommandAdapter replicaCommandAdapter(
            RedisEnterpriseProperties props,
            ObjectProvider<StatefulRedisMasterReplicaConnection<String, String>> mrConn,
            ObjectProvider<StatefulRedisClusterConnection<String, String>> clusterConn) {
        return resolveAdapter(props, "redisReplicaRouteConnection", "redisClusterReplicaConnection",
                mrConn, clusterConn);
    }

    private static LettuceCommandAdapter resolveAdapter(
            RedisEnterpriseProperties props,
            String mrBeanName,
            String clusterBeanName,
            ObjectProvider<StatefulRedisMasterReplicaConnection<String, String>> mrConn,
            ObjectProvider<StatefulRedisClusterConnection<String, String>> clusterConn) {
        if (props.getTopology() == TopologyMode.CLUSTER) {
            StatefulRedisClusterConnection<String, String> conn = clusterConn.getObject();
            return new ClusterCommandAdapter(conn);
        }
        StatefulRedisMasterReplicaConnection<String, String> conn = mrConn.getObject();
        return new StandaloneCommandAdapter(conn);
    }

    // ============== 3. 一致性窗口 + 路由 + RW 操作 ==============

    @Bean
    @ConditionalOnMissingBean
    public Clock redisEnterpriseClock() {
        return Clock.systemUTC();
    }

    @Bean
    @ConditionalOnMissingBean
    public ConsistencyWindowRegistry consistencyWindowRegistry(
            RedisEnterpriseProperties props,
            Clock clock,
            @Qualifier("masterCommandAdapter") LettuceCommandAdapter masterAdapter) {
        ReadWriteProperties rw = props.getReadWrite();
        if (rw.getConsistencyWindowMode() == ConsistencyWindowMode.SHARED) {
            return new SharedConsistencyWindowRegistry(
                    rw.getConsistencyWindow(),
                    rw.getConsistencyWindowMaxSize(),
                    rw.getConsistencyWindowKeyPrefix(),
                    masterAdapter);
        }
        return new LocalConsistencyWindowRegistry(
                rw.getConsistencyWindow(), rw.getConsistencyWindowMaxSize(), clock);
    }

    @Bean
    @ConditionalOnMissingBean
    public RoutePlanner routePlanner(ConsistencyWindowRegistry registry) {
        return new RoutePlanner(registry);
    }

    @Bean(name = "redisCircuitBreakerRegistry")
    @ConditionalOnMissingBean(name = "redisCircuitBreakerRegistry")
    public CircuitBreakerRegistry redisCircuitBreakerRegistry(RedisEnterpriseProperties props) {
        CircuitBreakerProperties cb = props.getCircuitBreaker();
        CircuitBreakerConfig config = CircuitBreakerConfig.custom()
                .failureRateThreshold(cb.getFailureRateThreshold())
                .slowCallRateThreshold(cb.getSlowCallRateThreshold())
                .slowCallDurationThreshold(cb.getSlowCallDurationThreshold())
                .minimumNumberOfCalls(cb.getMinimumNumberOfCalls())
                .slidingWindowSize(cb.getSlidingWindowSize())
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED)
                .waitDurationInOpenState(cb.getWaitDurationInOpenState())
                .permittedNumberOfCallsInHalfOpenState(cb.getPermittedNumberOfCallsInHalfOpenState())
                .recordException(t -> t instanceof io.lettuce.core.RedisException)
                .build();
        return CircuitBreakerRegistry.of(config);
    }

    @Bean(name = "replicaReadCircuitBreaker")
    @ConditionalOnMissingBean(name = "replicaReadCircuitBreaker")
    public CircuitBreaker replicaReadCircuitBreaker(
            @Qualifier("redisCircuitBreakerRegistry") CircuitBreakerRegistry registry) {
        return registry.circuitBreaker("redis-replica-read");
    }

    @Bean(name = "multistageRedisCircuitBreaker")
    @ConditionalOnMissingBean(name = "multistageRedisCircuitBreaker")
    public CircuitBreaker multistageRedisCircuitBreaker(
            @Qualifier("redisCircuitBreakerRegistry") CircuitBreakerRegistry registry) {
        return registry.circuitBreaker("redis-multistage");
    }

    @Bean
    @ConditionalOnMissingBean
    public ReadWriteOperations readWriteOperations(
            RedisEnterpriseProperties props,
            @Qualifier("masterCommandAdapter") LettuceCommandAdapter masterAdapter,
            @Qualifier("replicaCommandAdapter") LettuceCommandAdapter replicaAdapter,
            ConsistencyWindowRegistry registry,
            RoutePlanner routePlanner,
            @Qualifier("replicaReadCircuitBreaker") CircuitBreaker replicaCb) {
        ReadWriteProperties rw = props.getReadWrite();
        return new LettuceReadWriteOperations(
                masterAdapter, replicaAdapter, registry, routePlanner, replicaCb,
                props.getCircuitBreaker().isEnabled(),
                rw.isFallbackToMasterWhenReplicaUnavailable(),
                rw.getWaitReplicas(),
                rw.getWaitTimeout());
    }

    // ============== 4. Redisson(分布式锁 + 布隆过滤器) ==============

    /**
     * Redisson 客户端独立创建,与 Lettuce 各自管理 Netty,不复用 ClientResources。
     * Redisson 仅用于分布式锁和布隆过滤器,所有操作天然走主节点,因此只需要主节点地址。
     */
    @Bean(destroyMethod = "shutdown")
    @ConditionalOnMissingBean
    public RedissonClient redissonClient(RedisEnterpriseProperties props) {
        Config config = new Config();
        switch (props.getTopology()) {
            case STANDALONE -> {
                SingleServerConfig single = config.useSingleServer()
                        .setAddress(props.getStandalone().getMasterUri());
                // 复用主从 commandTimeout 作为锁请求超时上限
                single.setTimeout((int) props.getClient().getCommandTimeout().toMillis());
            }
            case SENTINEL -> {
                SentinelProperties s = props.getSentinel();
                String[] addrs = s.getNodes().stream()
                        .map(n -> "redis://" + n).toArray(String[]::new);
                config.useSentinelServers()
                        .setMasterName(s.getMasterId())
                        .addSentinelAddress(addrs)
                        .setPassword(blankToNull(s.getPassword()))
                        .setSentinelPassword(blankToNull(s.getSentinelPassword()))
                        .setTimeout((int) props.getClient().getCommandTimeout().toMillis());
            }
            case CLUSTER -> {
                String[] addrs = props.getCluster().getNodes().toArray(String[]::new);
                config.useClusterServers()
                        .addNodeAddress(addrs)
                        .setTimeout((int) props.getClient().getCommandTimeout().toMillis());
            }
        }
        return Redisson.create(config);
    }

    private static String blankToNull(String s) {
        return (s == null || s.isBlank()) ? null : s;
    }

    @Bean
    @ConditionalOnMissingBean
    public DistributedLockFactory distributedLockFactory(RedissonClient redissonClient,
                                                         RedisEnterpriseProperties props) {
        return new DistributedLockFactory(redissonClient, props.getDistributedCache().getLockKeyPrefix());
    }

    @Bean
    @ConditionalOnMissingBean
    public BloomFilterFactory bloomFilterFactory(RedissonClient redissonClient,
                                                 RedisEnterpriseProperties props) {
        return new BloomFilterFactory(redissonClient, props.getDistributedCache().getBloomKeyPrefix());
    }

    // ============== 5. ObjectMapper(序列化) ==============

    @Bean
    @ConditionalOnMissingBean
    public ObjectMapper redisEnterpriseObjectMapper() {
        return new ObjectMapper();
    }

    // ============== 6. 分布式缓存(防三毒) ==============

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "app.redis.distributed-cache", name = "enabled",
            havingValue = "true", matchIfMissing = true)
    public DistributedCache distributedCache(
            ReadWriteOperations rwOperations,
            ObjectMapper objectMapper,
            DistributedLockFactory lockFactory,
            RedisEnterpriseProperties props) {
        DistributedCacheProperties dc = props.getDistributedCache();
        return new DefaultDistributedCache(
                rwOperations, objectMapper, lockFactory,
                dc.getDefaultTtl(),
                dc.isTtlRandomEnabled(),
                dc.getTtlRandomRatio(),
                dc.getLockWaitTime(),
                dc.getLockLeaseTime());
    }

    // ============== 7. 本地 L1 缓存 ==============

    @Bean
    @ConditionalOnMissingBean
    public LocalCacheManager localCacheManager(RedisEnterpriseProperties props) {
        LocalCacheProperties local = props.getLocalCache();
        return new LocalCacheManager(local.getNamespaces(), local.getNullValueTtl(), local.isEnabled());
    }

    // ============== 8. 多级缓存(L1 + 待修复 + 熔断) ==============

    @Bean
    @ConditionalOnMissingBean
    public MultistageCache multistageCache(
            DistributedCache distributedCache,
            LocalCacheManager localCacheManager,
            @Qualifier("multistageRedisCircuitBreaker") CircuitBreaker breaker) {
        return new DefaultMultistageCache(distributedCache, localCacheManager, breaker);
    }

    /**
     * 顶层 {@link Cache} 别名:多级缓存可用时优先暴露多级,否则退化为分布式缓存。
     * 业务侧只注入 Cache 即可,不关心当前是几层。
     */
    @Bean
    @ConditionalOnMissingBean
    public Cache cache(MultistageCache multistageCache) {
        return multistageCache;
    }

    // ============== 9. 限流器(按策略选实现) ==============

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnProperty(prefix = "app.redis.rate-limit", name = "enabled", havingValue = "true")
    public RateLimiter rateLimiter(RedisEnterpriseProperties props,
                                   @Qualifier("masterCommandAdapter") LettuceCommandAdapter master) {
        RateLimitProperties rl = props.getRateLimit();
        RateLimitStrategy strategy = rl.getDefaultStrategy() == null
                ? RateLimitStrategy.SLIDING_WINDOW : rl.getDefaultStrategy();
        return switch (strategy) {
            case FIXED_WINDOW -> new FixedWindowRateLimiter(master, rl.getKeyPrefix(), rl.isFailOpen());
            case SLIDING_WINDOW -> new SlidingWindowRateLimiter(master, rl.getKeyPrefix(), rl.isFailOpen());
            case TOKEN_BUCKET -> new TokenBucketRateLimiter(master, rl.getKeyPrefix(), rl.isFailOpen());
        };
    }
}
