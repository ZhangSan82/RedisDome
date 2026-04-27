package com.redisdome.client.lettuce;

import io.lettuce.core.ScriptOutputType;
import io.lettuce.core.SetArgs;
import io.lettuce.core.api.sync.RedisCommands;
import io.lettuce.core.cluster.api.sync.RedisAdvancedClusterCommands;

/**
 * Lettuce 命令的统一适配层。
 *
 * <p>Lettuce 在 standalone / cluster 两种拓扑下返回的同步命令对象类型不同:</p>
 * <ul>
 *     <li>standalone / master-replica:{@link RedisCommands}</li>
 *     <li>cluster:{@link RedisAdvancedClusterCommands}</li>
 * </ul>
 *
 * <p>两者的命令方法签名相似但不在同一继承链上,直接用任一类型都会让上层 Operations
 * 与拓扑形态耦合。这里抽一层适配器,Operations 只依赖这个接口,
 * 配置层根据拓扑模式选择对应的适配器实现。</p>
 *
 * <p>方法集只包含 RW 组件实际需要的命令,不暴露完整 Redis 命令集合 ——
 * 业务侧需要扩展命令时从 {@link com.redisdome.api.Cache#getInstance()} 拿底层连接直接操作。</p>
 */
public interface LettuceCommandAdapter {

    /**
     * GET 命令。key 不存在返回 null。
     */
    String get(String key);

    /**
     * SET 命令(无过期时间)。
     */
    void set(String key, String value);

    /**
     * SET 命令(带 PX 过期时间或其他参数)。
     */
    void set(String key, String value, SetArgs args);

    /**
     * DEL 命令。
     *
     * @return 实际删除的 key 数量
     */
    Long del(String key);

    /**
     * EXISTS 命令。
     *
     * @return 存在的 key 数量
     */
    Long exists(String key);

    /**
     * WAIT 命令。等待 N 个从节点确认复制。
     *
     * <p>cluster 拓扑下行为和单分片不同(每个分片独立计数),
     * cluster 适配器实现里可以选择跳过或对所有 master 分别 WAIT。</p>
     *
     * @return 实际确认的从节点数量
     */
    Long waitForReplication(int replicas, long timeoutMillis);

    /**
     * EVAL 命令。执行服务端 Lua 脚本,保证多步操作的原子性。
     *
     * <p>cluster 拓扑下所有 keys 必须落在同一 slot(用 hash tag {} 包裹固定部分)。</p>
     *
     * @param script     Lua 脚本字符串
     * @param outputType 返回类型(STATUS / INTEGER / VALUE / MULTI / BOOLEAN)
     * @param keys       脚本中通过 KEYS[i] 访问的 key 数组
     * @param args       脚本中通过 ARGV[i] 访问的参数数组
     */
    <T> T eval(String script, ScriptOutputType outputType, String[] keys, String... args);
}
