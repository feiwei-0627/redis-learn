package com.macro.mall.tiny.service;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * @program: mall-learning
 * @description: Redis 运行状态/配置查询（持久化、过期策略、淘汰策略）
 * @author: feiwei
 * @create: 2026-08-21
 *
 * <p>通过 Redis 命令实时查看与调整配置，方便理解 RDB/AOF、过期删除、内存淘汰。</p>
 */
@Service
public class RedisConfigService {

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    /**
     * 查询一批 Redis 运行状态/配置
     */
    public Map<String, String> status() {
        Map<String, String> map = new LinkedHashMap<>();
        // 内存与淘汰
        map.put("maxmemory(内存上限,0=无限制)", configGet("maxmemory"));
        map.put("maxmemory-policy(淘汰策略)", configGet("maxmemory-policy"));
        // 持久化：RDB
        map.put("save(RDB触发条件,空=未开启)", configGet("save"));
        map.put("rdbcompression(RDB压缩)", configGet("rdbcompression"));
        map.put("dbfilename(RDB文件名)", configGet("dbfilename"));
        map.put("dir(持久化目录)", configGet("dir"));
        // 持久化：AOF
        map.put("appendonly(AOF是否开启)", configGet("appendonly"));
        map.put("appendfsync(AOF刷盘策略)", configGet("appendfsync"));
        map.put("aof-use-rdb-preamble(混合持久化)", configGet("aof-use-rdb-preamble"));
        // 运行时信息
        map.put("used_memory(当前内存)", info(String::valueOf, "used_memory_human"));
        map.put("dbsize(当前key数)", String.valueOf(stringRedisTemplate.getConnectionFactory().getConnection().serverCommands().dbSize()));
        map.put("过期key总数", info(String::valueOf, "expired_keys"));
        return map;
    }

    /** 动态设置淘汰策略（例如 noeviction / allkeys-lru / volatile-lru / allkeys-lfu / volatile-ttl） */
    public String setPolicy(String policy) {
        String[] allowed = {"noeviction", "allkeys-lru", "allkeys-lfu", "volatile-lru", "volatile-lfu", "allkeys-random", "volatile-random", "volatile-ttl"};
        boolean ok = false;
        for (String p : allowed) {
            if (p.equalsIgnoreCase(policy)) { ok = true; break; }
        }
        if (!ok) {
            return "非法策略，可选:" + String.join(",", allowed);
        }
        stringRedisTemplate.getConnectionFactory().getConnection().serverCommands().setConfig("maxmemory-policy", policy.toLowerCase());
        return "已设置淘汰策略为 " + policy.toLowerCase();
    }

    private String configGet(String key) {
        try {
            java.util.Properties props = stringRedisTemplate.getConnectionFactory().getConnection().serverCommands().getConfig(key);
            String v = props.getProperty(key);
            return v == null ? "(获取失败)" : v;
        } catch (Exception e) {
            return "(获取失败:" + e.getMessage() + ")";
        }
    }

    private String info(java.util.function.Function<Object, String> mapper, String key) {
        try {
            java.util.Properties props = stringRedisTemplate.getConnectionFactory().getConnection().serverCommands().info();
            Object v = props.get(key);
            return v == null ? "N/A" : mapper.apply(v);
        } catch (Exception ignore) {
            return "N/A";
        }
    }
}
