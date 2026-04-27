package com.redisdome.config;

import java.time.Duration;

/**
 * Lettuce 客户端层配置(超时 / 重连 / 断连行为)。
 */
public class ClientProperties {

    /** 同步命令超时上限。Redis 抖动时不至于拖死业务线程。 */
    private Duration commandTimeout = Duration.ofSeconds(2);

    /** 是否启用自动重连。 */
    private boolean autoReconnect = true;

    /** 断连期间是否直接拒绝命令(true=快速失败,false=排队等待恢复)。 */
    private boolean disconnectedRejectCommands = true;

    public Duration getCommandTimeout() { return commandTimeout; }
    public void setCommandTimeout(Duration commandTimeout) { this.commandTimeout = commandTimeout; }
    public boolean isAutoReconnect() { return autoReconnect; }
    public void setAutoReconnect(boolean autoReconnect) { this.autoReconnect = autoReconnect; }
    public boolean isDisconnectedRejectCommands() { return disconnectedRejectCommands; }
    public void setDisconnectedRejectCommands(boolean disconnectedRejectCommands) {
        this.disconnectedRejectCommands = disconnectedRejectCommands;
    }
}
