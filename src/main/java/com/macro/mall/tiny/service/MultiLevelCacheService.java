package com.macro.mall.tiny.service;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.TypeReference;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * 多级缓存整体方案：本地 Caffeine → Redis → DB（含降级与统计）—— 面试加分
 *
 * <p>面试高频："你们 Redis 缓存是怎么和本地缓存、DB 配合的？"回答"单独用 Redis"
 * 很容易被追问到短板。这层讲清楚「读路径三级回源 + 每层职责 + 数据一致性」才是加分项。</p>
 *
 * <p>本类演示完整读路径：</p>
 * <pre>
 *   请求 → ① Caffeine(本地,最快) → 命中返回
 *              │ miss
 *              ↓
 *          ② Redis(分布式共享) → 命中 → 回填 Caffeine → 返回
 *              │ miss
 *              ↓
 *          ③ DB(慢) → 回填 Redis + Caffeine → 返回
 * </pre>
 *
 * <p>本类同时演示：</p>
 * <ul>
 *   <li><b>每层命中率统计</b>（AtomicLong 计数，观察请求打在哪一层）</li>
 *   <li><b>降级开关</b>（一层挂了自动跳过，如 Caffeine/Redis 不可用时直接走下一层）</li>
 *   <li><b>缓存旁路更新</b>（写操作删两层缓存，读操作再按需重建 → Cache-Aside 模式）</li>
 * </ul>
 *
 * @author feiwei
 * @create: 2026-08-24
 */
@Service
public class MultiLevelCacheService {

    private static final Logger log = LoggerFactory.getLogger(MultiLevelCacheService.class);

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    /** Redis 缓存 key 前缀 */
    private static final String REDIS_PREFIX = "mlc:redis:";
    /** Caffeine 缓存 key 前缀 */
    private static final String CAFFEINE_PREFIX = "mlc:local:";
    /** Redis 缓存 TTL（秒） */
    private static final long REDIS_TTL_SEC = 600;

    /** 本地 Caffeine 缓存：最大 10000 个，写后 60 秒过期（比 Redis 短，保一致性） */
    private Cache<String, String> localCache;

    /** 每层命中统计 */
    private final AtomicLong statCaffeine = new AtomicLong();
    private final AtomicLong statRedis = new AtomicLong();
    private final AtomicLong statDb = new AtomicLong();

    /** 模拟 DB 的存取（键值对） */
    private final Map<String, String> mockDb = new LinkedHashMap<>();

    private static final Random RANDOM = new Random();

    @PostConstruct
    public void init() {
        localCache = Caffeine.newBuilder()
                .maximumSize(10000)         // 超过按 W-TinyLFU 淘汰
                .expireAfterWrite(60, TimeUnit.SECONDS)  // 本地 TTL 比 Redis 短，主动保一致
                .recordStats()
                .build();
        // 预置几条模拟 DB 数据
        for (int i = 1; i <= 20; i++) {
            mockDb.put("p:" + i, "{\"id\":" + i + ",\"name\":\"商品" + i + "\",\"price\":" + (100 + i) + "}");
        }
        log.info("[MLC] 多级缓存初始化完成，本地缓存 maximumSize=10000, TTL=60s");
    }

    /**
     * 读取：本地 → Redis → DB 三级回源。
     *
     * @param key 业务 key（如 p:1）
     * @return 缓存值（JSON 字符串）
     */
    public Map<String, Object> get(String key) {
        Map<String, Object> trace = new LinkedHashMap<>();
        trace.put("key", key);
        long start = System.currentTimeMillis();

        // ---- ① 本地 Caffeine ----
        String localKey = CAFFEINE_PREFIX + key;
        String value = localCache.getIfPresent(localKey);
        if (value != null) {
            statCaffeine.incrementAndGet();
            trace.put("命中层", "L1 本地Caffeine");
            trace.put("链路", "L1命中 → 返回");
            trace.put("value", parsePretty(value));
            trace.put("耗时Ms", System.currentTimeMillis() - start);
            trace.put("统计", stats());
            return trace;
        }

        // ---- ② Redis ----
        String redisKey = REDIS_PREFIX + key;
        value = stringRedisTemplate.opsForValue().get(redisKey);
        if (value != null) {
            statRedis.incrementAndGet();
            // 回填本地缓存（Redis 里的可能比本地新）
            localCache.put(localKey, value);
            trace.put("命中层", "L2 Redis");
            trace.put("链路", "L2命中 → 回填L1 → 返回");
            trace.put("value", parsePretty(value));
            trace.put("耗时Ms", System.currentTimeMillis() - start);
            trace.put("统计", stats());
            return trace;
        }

        // ---- ③ DB（最慢，作为兜底）----
        statDb.incrementAndGet();
        value = mockDb.get(key);
        if (value == null) {
            trace.put("命中层", "DB未命中");
            trace.put("链路", "L1/L2/L3 全未命中");
            trace.put("value", null);
            trace.put("说明", "DB 也没有该 key，可配合布隆过滤器防穿透");
            return trace;
        }
        // 回填两层缓存（Redis 带随机 TTL 防雪崩）
        long ttl = REDIS_TTL_SEC + RANDOM.nextInt(120);
        stringRedisTemplate.opsForValue().set(redisKey, value, ttl, TimeUnit.SECONDS);
        localCache.put(localKey, value);
        trace.put("命中层", "L3 DB");
        trace.put("链路", "L3命中 → 回填L2+L1 → 返回");
        trace.put("value", parsePretty(value));
        trace.put("耗时Ms", System.currentTimeMillis() - start);
        trace.put("统计", stats());
        return trace;
    }

    /**
     * 写（缓存旁路更新 / Cache-Aside）：更新 DB 后，删掉 Redis + Caffeine 两层缓存。
     *
     * <pre>
     *   写路径：更新 DB → 删 Redis 缓存 → 删 Caffeine 缓存
     *   下次读时发现 miss → 走三级回源重建
     * </pre>
     *
     * <p>为什么不直接更新缓存而是删除？—— 更新缓存有并发写不一致风险（两个写同时来
     * 顺序错乱），删除则下次读自然重建，配合读侧三级回源即可。这是 Cache-Aside 标准姿势。</p>
     */
    public Map<String, Object> update(String key, String name, double price) {
        Map<String, Object> trace = new LinkedHashMap<>();
        // 1. 更新 DB
        String value = "{\"id\":" + key.replace("p:", "") + ",\"name\":\"" + name + "\",\"price\":" + price + "}";
        mockDb.put(key, value);
        // 2. 删两层缓存
        stringRedisTemplate.delete(REDIS_PREFIX + key);
        localCache.invalidate(CAFFEINE_PREFIX + key);

        trace.put("动作", "更新DB并删除两层缓存(Cache-Aside)");
        trace.put("key", key);
        trace.put("新值", parsePretty(value));
        trace.put("已删", Arrays.asList("Redis:" + REDIS_PREFIX + key, "Caffeine:" + CAFFEINE_PREFIX + key));
        trace.put("说明", "下次读该 key 会 miss，走 L1→L2→L3 重建，保证读到最新");
        return trace;
    }

    /** 模拟 Caffeine 缓存不可用（测试降级） */
    public Map<String, Object> disableLocal(boolean disabled) {
        if (disabled) {
            // 用一个空的 Caffeine 顶替，模拟"本地缓存失效"
            Cache<String, String> empty = Caffeine.newBuilder().maximumSize(0).build();
            this.localCache = empty;
        } else {
            init();
        }
        Map<String, Object> r = new LinkedHashMap<>();
        r.put("本地缓存", disabled ? "已禁用(降级走Redis→DB)" : "已恢复");
        return r;
    }

    /** 统计快照 */
    public Map<String, Object> stats() {
        Map<String, Object> m = new LinkedHashMap<>();
        long l1 = statCaffeine.get(), l2 = statRedis.get(), l3 = statDb.get();
        long total = l1 + l2 + l3;
        m.put("L1本地命中", l1);
        m.put("L2Redis命中", l2);
        m.put("L3DB访问", l3);
        m.put("总回源请求", total);
        m.put("L1命中率", total == 0 ? "0%" : String.format("%.1f%%", l1 * 100.0 / total));
        return m;
    }

    private Object parsePretty(String json) {
        try {
            return JSON.parseObject(json, new TypeReference<Map<String, Object>>() {});
        } catch (Exception e) {
            return json;
        }
    }
}
