package com.macro.mall.tiny.config;

import org.redisson.Redisson;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

/**
 * Redisson 配置类 —— 支持三种部署模式切换：单机 / 哨兵 / 集群
 *
 * <p>⚠️ 本项目用的是 org.redisson:redisson（非 starter），
 * RedissonClient 完全由本类代码构建，yml 里的 redisson.config 段不会自动生效。</p>
 *
 * <p>模式通过 redis.mode 配置切换：</p>
 * <pre>
 *   redis.mode=single   单机（默认，学习/开发）
 *   redis.mode=sentinel 哨兵（主从 + 自动故障切换，需要高可用）
 *   redis.mode=cluster  集群（分片，大数据量 + 高并发）
 * </pre>
 *
 * @author feiwei
 * @create: 2026-05-24 (2026-08-22 增加模式切换)
 */
@Configuration
public class RedissonConfig {

    /** 部署模式：single / sentinel / cluster */
    @Value("${redis.mode:single}")
    private String mode;

    @Value("${spring.redis.host}")
    private String redisHost;

    @Value("${spring.redis.port}")
    private String redisPort;

    @Value("${spring.redis.password}")
    private String redisPassword;

    // 哨兵配置（对应 application.yml 中注释的 sentinelServersConfig）
    @Value("${redis.sentinel.master-name:mymaster}")
    private String sentinelMasterName;

    @Value("${redis.sentinel.nodes:}")
    private String sentinelNodes; // 逗号分隔，如 127.0.0.1:26379,127.0.0.1:26380

    // 集群配置（对应 application.yml 中注释的 clusterServersConfig）
    @Value("${redis.cluster.nodes:}")
    private String clusterNodes; // 逗号分隔，如 127.0.0.1:7001,127.0.0.1:7002

    @Bean(destroyMethod = "shutdown")
    public RedissonClient redissonClient() {
        Config config = new Config();

        // 根据模式构建对应配置
        if ("sentinel".equalsIgnoreCase(mode)) {
            buildSentinel(config);
        } else if ("cluster".equalsIgnoreCase(mode)) {
            buildCluster(config);
        } else {
            buildSingle(config);
        }

        return Redisson.create(config);
    }

    /** 单机模式（默认） */
    private void buildSingle(Config config) {
        config.useSingleServer()
                .setAddress("redis://" + redisHost + ":" + redisPort)
                .setConnectionMinimumIdleSize(5)
                .setConnectionPoolSize(10)
                .setTimeout(3000).setConnectTimeout(3000);
        // 仅当配置了密码时才设置，避免空密码触发 AUTH 报错
        if (redisPassword != null && !redisPassword.isEmpty()) {
            config.useSingleServer().setPassword(redisPassword);
        }
        System.out.println("[Redisson] 已连接单机模式 " + redisHost + ":" + redisPort);
    }

    /** 哨兵模式：主从复制 + 自动故障切换 */
    private void buildSentinel(Config config) {
        if (sentinelNodes == null || sentinelNodes.trim().isEmpty()) {
            throw new IllegalStateException("哨兵模式需要配置 redis.sentinel.nodes（哨兵地址，逗号分隔）");
        }
        String[] nodes = sentinelNodes.trim().split(",");
        // 哨兵模式的地址用 redis:// 前缀
        String[] sentinelAddresses = new String[nodes.length];
        for (int i = 0; i < nodes.length; i++) {
            sentinelAddresses[i] = "redis://" + nodes[i].trim();
        }
        config.useSentinelServers()
                .setMasterName(sentinelMasterName)
                .addSentinelAddress(sentinelAddresses)
                .setMasterConnectionMinimumIdleSize(5)
                .setSlaveConnectionMinimumIdleSize(5)
                .setTimeout(3000).setConnectTimeout(3000)
                .setDatabase(0);
        if (redisPassword != null && !redisPassword.isEmpty()) {
            config.useSentinelServers().setPassword(redisPassword);
        }
        System.out.println("[Redisson] 已连接哨兵模式 master=" + sentinelMasterName + " 哨兵=" + sentinelNodes);
    }

    /** 集群模式：分布式分片存储 */
    private void buildCluster(Config config) {
        if (clusterNodes == null || clusterNodes.trim().isEmpty()) {
            throw new IllegalStateException("集群模式需要配置 redis.cluster.nodes（节点地址，逗号分隔）");
        }
        String[] nodes = clusterNodes.trim().split(",");
        String[] clusterAddresses = new String[nodes.length];
        for (int i = 0; i < nodes.length; i++) {
            clusterAddresses[i] = "redis://" + nodes[i].trim();
        }
        config.useClusterServers()
                .addNodeAddress(clusterAddresses) // 只需填部分节点，会自动发现其他节点
                .setMasterConnectionMinimumIdleSize(5)
                .setSlaveConnectionMinimumIdleSize(5)
                .setTimeout(3000).setConnectTimeout(3000);
        if (redisPassword != null && !redisPassword.isEmpty()) {
            config.useClusterServers().setPassword(redisPassword);
        }
        System.out.println("[Redisson] 已连接集群模式 节点=" + clusterNodes);
    }
}
