package com.redisdome.client.routing;

import static org.assertj.core.api.Assertions.assertThat;

import com.redisdome.api.ReadConsistency;
import com.redisdome.client.consistency.LocalConsistencyWindowRegistry;
import java.time.Clock;
import java.time.Duration;
import org.junit.jupiter.api.Test;

/**
 * {@link RoutePlanner} 的单元测试。路由决策必须能脱离 Redis 验证。
 */
class RoutePlannerTest {

    private static final long DEFAULT_MAX_SIZE = 10_000L;

    private RoutePlanner newPlanner() {
        return new RoutePlanner(
                new LocalConsistencyWindowRegistry(Duration.ofMillis(500), DEFAULT_MAX_SIZE, Clock.systemUTC()));
    }

    @Test
    void shouldRouteWriteToMaster() {
        assertThat(newPlanner().selectForWrite()).isEqualTo(NodeRole.MASTER);
    }

    @Test
    void shouldRouteEventualReadToReplica() {
        assertThat(newPlanner().selectForRead("user:1001", ReadConsistency.EVENTUAL))
                .isEqualTo(NodeRole.REPLICA);
    }

    @Test
    void shouldRouteStrongReadToMaster() {
        assertThat(newPlanner().selectForRead("user:1001", ReadConsistency.STRONG))
                .isEqualTo(NodeRole.MASTER);
    }

    @Test
    void shouldRouteReadYourWritesToMasterWithinConsistencyWindow() {
        LocalConsistencyWindowRegistry registry =
                new LocalConsistencyWindowRegistry(Duration.ofMillis(500), DEFAULT_MAX_SIZE, Clock.systemUTC());
        RoutePlanner planner = new RoutePlanner(registry);

        registry.markWritten("user:1001");

        assertThat(planner.selectForRead("user:1001", ReadConsistency.READ_YOUR_WRITES))
                .isEqualTo(NodeRole.MASTER);
    }

    @Test
    void shouldRouteReadYourWritesToReplicaForKeyNeverWritten() {
        RoutePlanner planner = newPlanner();
        assertThat(planner.selectForRead("user:1001", ReadConsistency.READ_YOUR_WRITES))
                .isEqualTo(NodeRole.REPLICA);
    }

    @Test
    void shouldFallbackToReadYourWritesWhenConsistencyIsNull() {
        RoutePlanner planner = newPlanner();
        assertThat(planner.selectForRead("user:1001", null))
                .isEqualTo(NodeRole.REPLICA);
    }
}
