package com.macro.mall.tiny.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.connection.RedisServerCommands;
import org.springframework.data.redis.core.Cursor;
import org.springframework.data.redis.core.ScanOptions;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Redis 运维排查实战 —— 面试重点
 *
 * <p>线上 Redis 出问题（内存暴涨 / 阻塞 / 慢查询）怎么排查？
 * 这是 4 年 Java 后端面试几乎必考的一层，比"背数据结构"更能体现实战。</p>
 *
 * <p>本类提供几个最常用的排查手段：</p>
 * <ol>
 *   <li>INFO memory / INFO stats：看内存、命中率、碎片率</li>
 *   <li>SLOWLOG：查慢查询（哪些命令拖慢了单线程）</li>
 *   <li>SCAN 遍历：用游标分批扫 key，绝不用 KEYS *（会阻塞）</li>
 *   <li>MEMORY USAGE：查单个 key 占多大内存（找大 key）</li>
 *   <li>CLIENT LIST / 阻塞命令：定位卡住单线程的命令</li>
 * </ol>
 *
 * @author feiwei
 * @create: 2026-08-23
 */
@Service
public class RedisOpsService {

    private static final Logger log = LoggerFactory.getLogger(RedisOpsService.class);

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Resource
    private RedisConnectionFactory connectionFactory;

    /** 1. 获取 Redis INFO 关键指标（内存、命中率、碎片率） */
    public Map<String, String> infoStats() {
        Map<String, String> result = new LinkedHashMap<>();
        try (RedisConnection conn = connectionFactory.getConnection()) {
            String info = conn.execute("INFO").toString();
            // 只提取这几段关键配置，避免输出太长
            for (String section : new String[]{"# Server", "# Clients", "# Memory", "# Stats", "# Replication"}) {
                int start = info.indexOf(section);
                if (start < 0) continue;
                int end = info.indexOf("# ", start + 1);
                if (end < 0) end = info.length();
                result.put(section, info.substring(start + section.length(), end).trim());
            }
        } catch (Exception e) {
            log.warn("[RedisOps] INFO 获取失败: {}", e.getMessage());
            result.put("error", e.getMessage());
        }
        return result;
    }

    /** 2. 查询慢查询日志（默认最近 20 条）
     * <p>SLOWLOG GET 返回 array（含 long costUs），Lettuce 默认 ByteArrayOutput 处理
     * 多层 array/整数会有兼容问题，这里用 Lettuce 的 execute(CommandOutput) 指定 ArrayOutput。</p>
     */
    public List<Map<String, Object>> slowlog(long count) {
        List<Map<String, Object>> list = new ArrayList<>();
        try (RedisConnection conn = connectionFactory.getConnection()) {
            Object data;
            if (conn instanceof org.springframework.data.redis.connection.lettuce.LettuceConnection) {
                data = ((org.springframework.data.redis.connection.lettuce.LettuceConnection) conn)
                        .execute("SLOWLOG", new io.lettuce.core.output.ArrayOutput(
                                        io.lettuce.core.codec.ByteArrayCodec.INSTANCE),
                                "GET".getBytes(), String.valueOf(count).getBytes());
            } else {
                data = conn.execute("SLOWLOG", "GET".getBytes(), String.valueOf(count).getBytes());
            }
            if (data instanceof List) {
                for (Object entry : (List<?>) data) {
                    if (entry instanceof List && ((List<?>) entry).size() >= 4) {
                        List<?> logAry = (List<?>) entry;
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("id", logAry.get(0));
                        long ts = Long.parseLong(String.valueOf(logAry.get(1))) * 1000;
                        m.put("time", new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
                                .format(new java.util.Date(ts)));
                        m.put("costUs", logAry.get(2) + " μs");
                        m.put("command", logAry.get(3));
                        list.add(m);
                    }
                }
            }
        } catch (Exception e) {
            log.warn("[RedisOps] SLOWLOG 获取失败: {}", e.getMessage());
        }
        return list;
    }

    /** 3. 用 SCAN 游标遍历 key（代替 KEYS *，不阻塞） */
    public List<String> scanKeys(String pattern, long limit) {
        List<String> keys = new ArrayList<>();
        try (RedisConnection conn = connectionFactory.getConnection()) {
            ScanOptions options = ScanOptions.scanOptions()
                    .match(pattern == null || pattern.trim().isEmpty() ? "*" : pattern)
                    .count(200)   // 每次返回 200 个，分批
                    .build();
            Cursor<byte[]> cursor = conn.scan(options);
            while (cursor.hasNext() && keys.size() < limit) {
                keys.add(new String(cursor.next()));
            }
        } catch (Exception e) {
            log.warn("[RedisOps] SCAN 失败: {}", e.getMessage());
        }
        return keys;
    }

    /** 4. 查单个 key 的内存占用（找大 key）
     * <p>注意：MEMORY USAGE 返回整数，Lettuce 默认 ByteArrayOutput 对整数返回
     * 报 `ByteArrayOutput does not support set(long)`。这里用 Lettuce 的
     * execute(CommandOutput) 指定 IntegerOutput 正确解析。</p>
     */
    public Map<String, Object> memoryUsage(String key) {
        Map<String, Object> m = new LinkedHashMap<>();
        try (RedisConnection conn = connectionFactory.getConnection()) {
            Object usage;
            if (conn instanceof org.springframework.data.redis.connection.lettuce.LettuceConnection) {
                usage = ((org.springframework.data.redis.connection.lettuce.LettuceConnection) conn)
                        .execute("MEMORY", new io.lettuce.core.output.IntegerOutput(
                                        io.lettuce.core.codec.ByteArrayCodec.INSTANCE),
                                "USAGE".getBytes(), key.getBytes());
            } else {
                usage = conn.execute("MEMORY", "USAGE".getBytes(), key.getBytes());
            }
            m.put("key", key);
            m.put("exists", !(usage == null));
            if (usage != null) {
                long bytes = Long.parseLong(String.valueOf(usage));
                m.put("memoryBytes", bytes);
                m.put("memoryHuman", humanBytes(bytes));
            }
        } catch (Exception e) {
            log.warn("[RedisOps] MEMORY USAGE 失败: {}", e.getMessage());
            m.put("error", e.getMessage());
        }
        return m;
    }

    /** 5. 模拟一个"糟糕的"慢查询示例：往大 key 里 push 大量数据看耗时（教学演示） */
    public Map<String, Object> demoBigKey(String key, int count) {
        Map<String, Object> m = new LinkedHashMap<>();
        long start = System.currentTimeMillis();
        try {
            // 用 Redis 的 SADD 无序集合模拟大 key 膨胀
            List<String> batch = new ArrayList<>();
            for (int i = 0; i < count; i++) {
                batch.add("member-" + i);
            }
            stringRedisTemplate.opsForSet().add(key, batch.toArray(new String[0]));
            long cost = System.currentTimeMillis() - start;
            m.put("key", key);
            m.put("members", count);
            m.put("costMs", cost);
            m.put("警示", "单线程下这类写入会随数据量增长变慢，SLOWLOG 能抓到");
        } catch (Exception e) {
            m.put("error", e.getMessage());
        }
        return m;
    }

    private String humanBytes(long bytes) {
        if (bytes < 1024) return bytes + " B";
        if (bytes < 1024 * 1024) return String.format("%.2f KB", bytes / 1024.0);
        return String.format("%.2f MB", bytes / (1024.0 * 1024));
    }
}
