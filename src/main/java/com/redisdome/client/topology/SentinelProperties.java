package com.redisdome.client.topology;

import java.util.ArrayList;
import java.util.List;

/**
 * 哨兵拓扑配置。
 */
public class SentinelProperties {

    /**
     * 哨兵监控的 master 名称。必须与哨兵端 {@code sentinel monitor <name> ...} 一致。
     */
    private String masterId = "mymaster";

    /**
     * 哨兵节点地址列表,格式 {@code host:port}。建议至少 3 个,避免脑裂时无法达成 quorum。
     */
    private List<String> nodes = new ArrayList<>();

    /**
     * 数据节点(主从)密码。哨兵不会下发数据节点密码,客户端必须自己持有。
     */
    private String password;

    /**
     * 哨兵节点本身的密码(Redis 5.0.1+ ACL)。
     */
    private String sentinelPassword;

    public String getMasterId() { return masterId; }
    public void setMasterId(String masterId) { this.masterId = masterId; }
    public List<String> getNodes() { return nodes; }
    public void setNodes(List<String> nodes) {
        this.nodes = nodes == null ? new ArrayList<>() : new ArrayList<>(nodes);
    }
    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }
    public String getSentinelPassword() { return sentinelPassword; }
    public void setSentinelPassword(String sentinelPassword) { this.sentinelPassword = sentinelPassword; }
}
