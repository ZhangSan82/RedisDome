package com.redisdome.client.consistency;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import org.junit.jupiter.api.Test;

/**
 * {@link LocalConsistencyWindowRegistry} 的单元测试。
 *
 * <p>窗口能力是读写分离正确性的基石,必须用可控时钟精确验证"在窗口内必读主"、
 * "窗口外可读从"这两个边界条件。</p>
 */
class LocalConsistencyWindowRegistryTest {

    private static final long DEFAULT_MAX_SIZE = 10_000L;

    @Test
    void shouldKeepKeyInConsistencyWindowBeforeWindowExpires() {
        MutableClock clock = new MutableClock(Instant.parse("2026-04-26T10:00:00Z"));
        LocalConsistencyWindowRegistry registry =
                new LocalConsistencyWindowRegistry(Duration.ofMillis(500), DEFAULT_MAX_SIZE, clock);

        registry.markWritten("user:1001");
        clock.plus(Duration.ofMillis(499));

        assertThat(registry.shouldReadFromMaster("user:1001")).isTrue();
    }

    @Test
    void shouldReleaseKeyAfterConsistencyWindowExpires() {
        MutableClock clock = new MutableClock(Instant.parse("2026-04-26T10:00:00Z"));
        LocalConsistencyWindowRegistry registry =
                new LocalConsistencyWindowRegistry(Duration.ofMillis(500), DEFAULT_MAX_SIZE, clock);

        registry.markWritten("user:1001");
        clock.plus(Duration.ofMillis(501));

        assertThat(registry.shouldReadFromMaster("user:1001")).isFalse();
    }

    @Test
    void shouldRejectBlankKey() {
        LocalConsistencyWindowRegistry registry =
                new LocalConsistencyWindowRegistry(Duration.ofMillis(500), DEFAULT_MAX_SIZE, Clock.systemUTC());

        assertThatThrownBy(() -> registry.markWritten(""))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> registry.shouldReadFromMaster(null))
                .isInstanceOf(IllegalArgumentException.class);
    }

    /**
     * 测试用可变时钟:让单元测试不依赖真实墙钟,避免 Thread.sleep 带来的不稳定。
     */
    private static final class MutableClock extends Clock {
        private Instant instant;

        private MutableClock(Instant instant) {
            this.instant = instant;
        }

        private void plus(Duration duration) {
            this.instant = this.instant.plus(duration);
        }

        @Override
        public ZoneId getZone() {
            return ZoneId.of("UTC");
        }

        @Override
        public Clock withZone(ZoneId zone) {
            return this;
        }

        @Override
        public Instant instant() {
            return instant;
        }
    }
}
