package com.redisdome.config;

import java.time.Duration;

/**
 * 从节点读熔断 + 多级缓存熔断的统一配置(基于 Resilience4j)。
 */
public class CircuitBreakerProperties {

    /** 是否启用熔断。 */
    private boolean enabled = true;

    /** 失败率阈值(%)。滑动窗口内失败比例超过该值触发熔断。 */
    private float failureRateThreshold = 50f;

    /** 慢调用比例阈值(%)。耗时超过 slowCallDurationThreshold 的比例超过该值触发熔断。 */
    private float slowCallRateThreshold = 100f;

    /** 慢调用的耗时阈值。 */
    private Duration slowCallDurationThreshold = Duration.ofMillis(500);

    /** 触发统计的最少调用数(避免低流量下偶发失败误判)。 */
    private int minimumNumberOfCalls = 20;

    /** 滑动窗口大小(按调用次数)。 */
    private int slidingWindowSize = 50;

    /** 进入 OPEN 后停留时间。 */
    private Duration waitDurationInOpenState = Duration.ofSeconds(10);

    /** 半开状态下允许的探测请求数量。 */
    private int permittedNumberOfCallsInHalfOpenState = 5;

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public float getFailureRateThreshold() { return failureRateThreshold; }
    public void setFailureRateThreshold(float failureRateThreshold) { this.failureRateThreshold = failureRateThreshold; }
    public float getSlowCallRateThreshold() { return slowCallRateThreshold; }
    public void setSlowCallRateThreshold(float slowCallRateThreshold) { this.slowCallRateThreshold = slowCallRateThreshold; }
    public Duration getSlowCallDurationThreshold() { return slowCallDurationThreshold; }
    public void setSlowCallDurationThreshold(Duration slowCallDurationThreshold) { this.slowCallDurationThreshold = slowCallDurationThreshold; }
    public int getMinimumNumberOfCalls() { return minimumNumberOfCalls; }
    public void setMinimumNumberOfCalls(int minimumNumberOfCalls) { this.minimumNumberOfCalls = minimumNumberOfCalls; }
    public int getSlidingWindowSize() { return slidingWindowSize; }
    public void setSlidingWindowSize(int slidingWindowSize) { this.slidingWindowSize = slidingWindowSize; }
    public Duration getWaitDurationInOpenState() { return waitDurationInOpenState; }
    public void setWaitDurationInOpenState(Duration waitDurationInOpenState) { this.waitDurationInOpenState = waitDurationInOpenState; }
    public int getPermittedNumberOfCallsInHalfOpenState() { return permittedNumberOfCallsInHalfOpenState; }
    public void setPermittedNumberOfCallsInHalfOpenState(int permittedNumberOfCallsInHalfOpenState) { this.permittedNumberOfCallsInHalfOpenState = permittedNumberOfCallsInHalfOpenState; }
}
