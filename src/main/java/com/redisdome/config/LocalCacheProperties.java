package com.redisdome.config;

import com.redisdome.local.LocalCacheNamespace;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * 本地 L1 缓存配置。
 */
public class LocalCacheProperties {

    /** 是否启用本地 L1 缓存。 */
    private boolean enabled = false;

    /** NULL_VALUE 标记的 TTL。通常应短于业务对象 TTL,避免不存在的 key 长时间占用本地缓存。 */
    private Duration nullValueTtl = Duration.ofSeconds(15);

    /** 命名空间列表。每个命名空间对应一个独立 Caffeine 桶,按 key 前缀路由。 */
    private List<LocalCacheNamespace> namespaces = new ArrayList<>();

    public boolean isEnabled() { return enabled; }
    public void setEnabled(boolean enabled) { this.enabled = enabled; }
    public Duration getNullValueTtl() { return nullValueTtl; }
    public void setNullValueTtl(Duration nullValueTtl) { this.nullValueTtl = nullValueTtl; }
    public List<LocalCacheNamespace> getNamespaces() { return namespaces; }
    public void setNamespaces(List<LocalCacheNamespace> namespaces) {
        this.namespaces = namespaces == null ? new ArrayList<>() : new ArrayList<>(namespaces);
    }
}
