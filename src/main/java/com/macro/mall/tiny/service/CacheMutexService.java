package com.macro.mall.tiny.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * 热点 key 互斥重建（缓存击穿兜底）—— 面试加分
 *
 * <p>面试高频："缓存击穿"怎么解决？—— 热点 key 过期瞬间，大量请求同时打到 DB。
 * 最经典的方案就是「互斥重建（Mutex / 分布式锁）」。本类演示两种写法：</p>
 *
 * <ol>
 *   <li><b>互斥重建 + 双层过期保护</b>{@link #getWithMutex}：用 SET NX PX 抢"重建锁"，
 *       抢到的人查库回填+自旋等待锁释放，没抢到的人短暂自旋重试，不直接打 DB。</li>
 *   <li><b>缓存雪崩随机过期</b>{@link #randomExpire}：key 的 TTL 加随机抖动，
 *       避免大量 key 同一时刻集体失效，把"雪崩"摊平成"毛刺"。</li>
 * </ol>
 *
 * <p>「缓存穿透 vs 击穿 vs 雪崩」三种经典问题对照：</p>
 * <ul>
 *   <li>穿透：查一个<b>根本不存在</b>的 key → 布隆过滤器兜住（见笔记第 2 章）</li>
 *   <li>击穿：热点 key 过期，<b>大量并发同时打 DB</b> → 本类的互斥重建</li>
 *   <li>雪崩：<b>大量 key 同一时刻过期</b>，一起打 DB → 本类的随机过期</li>
 * </ul>
 *
 * @author feiwei
 * @create: 2026-08-24
 */
@Service
public class CacheMutexService {

    private static final Logger log = LoggerFactory.getLogger(CacheMutexService.class);

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    /** 重建锁 key 前缀 */
    private static final String LOCK_PREFIX = "mutex:lock:";
    /** 缓存 key 前缀 */
    private static final String CACHE_PREFIX = "mutex:cache:";

    /**
     * 互斥重建：读取"商品详情"这类热点数据。
     *
     * <p>流程（伪 SQL 视角）：</p>
     * <pre>
     *   1. GET cache —— 命中直接返回
     *   2. MISS → 尝试 SET NX PX 抢重建锁（只允许一个线程去查库回填）
     *   3. 抢到锁 → 查 DB → 回填缓存（带随机过期防雪崩）→ 释放锁
     *   4. 没抢到锁 → 自旋 sleep 一小段时间后重试（等抢到的人把缓存写好）
     * </pre>
     *
     * <p>锁值用 UUID：释放时先比对（Lua 原子删除），防止把自己的锁误删别人的。</p>
     *
     * @param key     业务 key
     * @param missVal 模拟"查库"得到的真实值（演示直接传入）
     * @param lockMs  重建锁持有时间（ms）
     * @param expires 缓存过期秒数（会被随机抖动稍作打散）
     */
    public Map<String, Object> getWithMutex(String key, String missVal, long lockMs, long expires) {
        Map<String, Object> result = new LinkedHashMap<>();
        String cacheKey = CACHE_PREFIX + key;
        String lockKey = LOCK_PREFIX + key;

        long start = System.currentTimeMillis();

        // 1. 先看缓存
        String cached = stringRedisTemplate.opsForValue().get(cacheKey);
        if (cached != null) {
            result.put("命中", "缓存");
            result.put("value", cached);
            result.put("查库次数", 0);
            result.put("耗时Ms", System.currentTimeMillis() - start);
            result.put("说明", "缓存命中，未触发重建锁");
            return result;
        }
        log.info("[Mutex] 缓存 MISS key={}，开始互斥重建", key);

        // 2. 抢重建锁：SET lockKey uuid NX PX lockMs
        //    只有抢到的人去查库回填；其余人走 4 的自旋重试
        String lockValue = UUID.randomUUID().toString();
        Boolean got = stringRedisTemplate.opsForValue()
                .setIfAbsent(lockKey, lockValue, lockMs, TimeUnit.MILLISECONDS);

        int dbQueryCount;
        String finalValue;
        if (Boolean.TRUE.equals(got)) {
            // 3a. 抢到锁：模拟查库 → 回填缓存（带随机过期）→ 释放锁
            try {
                log.info("[Mutex] 抢到重建锁，查库回填 value={}", missVal);
                result.put("角色", "抢到锁，负责查库+回填");
                // 查库回填（带随机过期，顺便防雪崩）
                long realTtl = expires + (long) (Math.random() * 1000);
                stringRedisTemplate.opsForValue().set(cacheKey, missVal, realTtl, TimeUnit.SECONDS);
                // 释放锁（Lua 原子：比对 value 一致才删，防误删他人锁）
                releaseLock(lockKey, lockValue);
                finalValue = missVal;
                dbQueryCount = 1;
            } catch (Exception e) {
                releaseLock(lockKey, lockValue);
                throw e;
            }
        } else {
            // 3b. 没抢到锁：自旋重试，等抢到的人把缓存写好（最多等 lockMs）
            log.info("[Mutex] 未抢到锁，自旋等待重建完成 key={}", key);
            result.put("角色", "未抢到锁，自旋等待");
            dbQueryCount = 0;
            long deadline = System.currentTimeMillis() + lockMs;
            finalValue = null;
            while (System.currentTimeMillis() < deadline) {
                try {
                    // 睡眠一小段再重查缓存，避免空转
                    Thread.sleep(50);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
                finalValue = stringRedisTemplate.opsForValue().get(cacheKey);
                if (finalValue != null) {
                    break; // 等到了
                }
            }
            if (finalValue == null) {
                // 极端：锁还没释放/回填还没完成，退化为直查 DB（兜底，保证可用性）
                log.warn("[Mutex] 自旋超时仍未等到，降级直查 DB key={}", key);
                finalValue = missVal;
                dbQueryCount = 1;
            }
        }

        result.put("命中", "互斥重建");
        result.put("key", key);
        result.put("value", finalValue);
        result.put("查库次数", dbQueryCount);
        result.put("总耗时Ms", System.currentTimeMillis() - start);
        result.put("说明", "同一时刻只允许 1 个请求查库回填，其余自旋等待 → 缓存击穿被兜住");
        return result;
    }

    /**
     * 缓存雪崩随机过期：演示给 key 加"基础 TTL + 随机抖动"。
     *
     * <p>为什么需要随机过期：如果 1000 个 key 都是固定 3600 秒过期，
     * 到第 3600 秒那一瞬间全失效 → 全部打 DB → 雪崩。
     * 加随机抖动后，过期时间被摊开，DB 只会收到零散的请求。</p>
     *
     * @param key         业务 key
     * @param value       缓存值
     * @param baseTtlSec  基础过期秒数
     * @param jitterSec   随机抖动秒数上限（实际在 [0, jitterSec) 内随机）
     */
    public Map<String, Object> randomExpire(String key, String value, long baseTtlSec, long jitterSec) {
        Map<String, Object> result = new LinkedHashMap<>();
        String cacheKey = CACHE_PREFIX + key;
        // 实际 TTL = 基础值 + 随机抖动，避免集体失效
        long actualTtl = baseTtlSec + (long) (Math.random() * jitterSec);
        stringRedisTemplate.opsForValue().set(cacheKey, value, actualTtl, TimeUnit.SECONDS);
        long remaining = stringRedisTemplate.getExpire(cacheKey, TimeUnit.SECONDS);

        result.put("key", key);
        result.put("value", value);
        result.put("baseTtlSec", baseTtlSec);
        result.put("jitterSec", jitterSec);
        result.put("实际TTL(秒)", actualTtl);
        result.put("当前剩余TTL(秒)", remaining);
        result.put("说明", "TTL 加了随机抖动，大量 key 的过期时间被摊开 → 防缓存雪崩");
        return result;
    }

    /**
     * 释放锁：Lua 原子比对 value，防止误删（当前线程的锁被别的线程续期覆盖等场景）。
     */
    private void releaseLock(String lockKey, String lockValue) {
        // EVAL "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end"
        DefaultRedisScript<Long> script = new DefaultRedisScript<>(
                "if redis.call('get', KEYS[1]) == ARGV[1] " +
                        "then return redis.call('del', KEYS[1]) " +
                        "else return 0 end",
                Long.class);
        stringRedisTemplate.execute(script, Collections.singletonList(lockKey), lockValue);
    }
}
