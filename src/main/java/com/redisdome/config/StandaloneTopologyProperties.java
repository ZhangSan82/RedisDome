package com.redisdome.config;

import java.util.ArrayList;
import java.util.List;

/**
 * 静态主从拓扑配置(STANDALONE)。
 */
public class StandaloneTopologyProperties {

    /** Redis 主节点 URI。格式 {@code redis://[:password@]host:port[/database]}。 */
    private String masterUri = "redis://localhost:6379";

    /** Redis 从节点 URI 列表。空列表时所有读请求自动 fallback 到主。 */
    private List<String> replicaUris = new ArrayList<>();

    public String getMasterUri() { return masterUri; }
    public void setMasterUri(String masterUri) { this.masterUri = masterUri; }
    public List<String> getReplicaUris() { return replicaUris; }
    public void setReplicaUris(List<String> replicaUris) {
        this.replicaUris = replicaUris == null ? new ArrayList<>() : new ArrayList<>(replicaUris);
    }
}
