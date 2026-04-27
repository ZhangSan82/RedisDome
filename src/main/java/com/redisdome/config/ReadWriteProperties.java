package com.redisdome.config;

import com.redisdome.client.consistency.ConsistencyWindowMode;
import java.time.Duration;

/**
 * 读写分离 + 一致性窗口相关配置。
 */
public class ReadWriteProperties {

    /** 写后读窗口长度。窗口内同 key 的读会被强制路由到主节点。 */
    private Duration consistencyWindow = Duration.ofMillis(800);

    /** 窗口登记表的存储模式。LOCAL = 本地内存,SHARED = Redis 主库共享。 */
    private ConsistencyWindowMode consistencyWindowMode = ConsistencyWindowMode.LOCAL;

    /** 窗口登记表最大容量(防止内存泄漏)。 */
    private long consistencyWindowMaxSize = 200_000L;

    /** SHARED 模式下写到 Redis 的标记 key 前缀。 */
    private String consistencyWindowKeyPrefix = "_rw:flag:";

    /** WAIT 命令期望确认的从节点数。0 表示关闭。 */
    private int waitReplicas = 0;

    /** WAIT 命令的最大等待时间。 */
    private Duration waitTimeout = Duration.ofMillis(100);

    /** 从节点不可用时是否降级到主节点。 */
    private boolean fallbackToMasterWhenReplicaUnavailable = true;

    public Duration getConsistencyWindow() { return consistencyWindow; }
    public void setConsistencyWindow(Duration consistencyWindow) { this.consistencyWindow = consistencyWindow; }
    public ConsistencyWindowMode getConsistencyWindowMode() { return consistencyWindowMode; }
    public void setConsistencyWindowMode(ConsistencyWindowMode consistencyWindowMode) { this.consistencyWindowMode = consistencyWindowMode; }
    public long getConsistencyWindowMaxSize() { return consistencyWindowMaxSize; }
    public void setConsistencyWindowMaxSize(long consistencyWindowMaxSize) { this.consistencyWindowMaxSize = consistencyWindowMaxSize; }
    public String getConsistencyWindowKeyPrefix() { return consistencyWindowKeyPrefix; }
    public void setConsistencyWindowKeyPrefix(String consistencyWindowKeyPrefix) { this.consistencyWindowKeyPrefix = consistencyWindowKeyPrefix; }
    public int getWaitReplicas() { return waitReplicas; }
    public void setWaitReplicas(int waitReplicas) { this.waitReplicas = waitReplicas; }
    public Duration getWaitTimeout() { return waitTimeout; }
    public void setWaitTimeout(Duration waitTimeout) { this.waitTimeout = waitTimeout; }
    public boolean isFallbackToMasterWhenReplicaUnavailable() { return fallbackToMasterWhenReplicaUnavailable; }
    public void setFallbackToMasterWhenReplicaUnavailable(boolean fallbackToMasterWhenReplicaUnavailable) {
        this.fallbackToMasterWhenReplicaUnavailable = fallbackToMasterWhenReplicaUnavailable;
    }
}
