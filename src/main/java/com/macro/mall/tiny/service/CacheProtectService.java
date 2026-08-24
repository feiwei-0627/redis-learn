package com.macro.mall.tiny.service;

import com.alibaba.fastjson.JSON;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.Resource;
import java.util.HashMap;
import java.util.Map;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * @program: mall-learning
 * @description: 缓存三大问题（穿透/击穿/雪崩）防护演示
 * @author: feiwei
 * @create: 2026-08-21
 **/
@Service
public class CacheProtectService {

    @Resource
    private RedissonClient redissonClient;
    @Resource
    private StringRedisTemplate stringRedisTemplate;

    /** 布隆过滤器名称（防穿透） */
    private static final String BLOOM_KEY = "bloom:product";
    /** 商品缓存 key 前缀（防击穿） */
    private static final String PRODUCT_CACHE_PREFIX = "cache:product:";
    /** 商品缓存互斥锁 key 前缀 */
    private static final String PRODUCT_LOCK_PREFIX = "lock:product:";
    /** 防击穿用的空值标记 */
    private static final String EMPTY_MARK = "EMPTY";

    private static final Random RANDOM = new Random();

    /**
     * 初始化：装载示例商品数据 → 预热布隆过滤器
     */
    @PostConstruct
    public void init() {
        // 简化演示：预生成 1~100 号商品，并把 ID 装载进布隆过滤器
        RBloomFilter<Object> bloom = getBloomFilter();
        for (long id = 1; id <= 100; id++) {
            bloom.add(String.valueOf(id));
        }
        System.out.println("[CacheProtect] 布隆过滤器预热完成，已装载商品 1~100");
    }

    // ==================== 一、缓存穿透防护（布隆过滤器） ====================

    /**
     * 获取商品详情（含穿透防护）
     * 流程：布隆过滤器判断商品是否存在 → 不存在直接返回（不打DB）；存在才查缓存/DB
     */
    public Map<String, Object> getProductWithBloom(Long productId) {
        RBloomFilter<Object> bloom = getBloomFilter();
        // 1. 布隆过滤器拦截：不存在的一定不存在，直接返回，避免穿透到DB
        if (!bloom.contains(String.valueOf(productId))) {
            Map<String, Object> resp = new HashMap<>();
            resp.put("code", 404);
            resp.put("message", "商品不存在（布隆过滤器拦截，未查DB）");
            resp.put("productId", productId);
            return resp;
        }
        // 2. 存在 → 走防击穿的查缓存逻辑
        return getProductInternal(productId);
    }

    // ==================== 二、缓存击穿防护（互斥锁重建） ====================

    /**
     * 获取商品详情（含击穿防护）
     * 流程：查缓存 → 未命中 → 加互斥锁 → 只让一个线程查库重建 → 其他线程等待后读缓存
     */
    public Map<String, Object> getProduct(Long productId) {
        return getProductInternal(productId);
    }

    /**
     * 核心查询：缓存未命中时用互斥锁保护重建，防止热点 key 过期瞬间打到DB
     */
    private Map<String, Object> getProductInternal(Long productId) {
        String cacheKey = PRODUCT_CACHE_PREFIX + productId;

        // 1. 先查缓存
        String json = stringRedisTemplate.opsForValue().get(cacheKey);
        if (json != null) {
            if (EMPTY_MARK.equals(json)) {
                // 缓存的是空值标记（防穿透的补充），直接返回不存在
                return notFound(productId);
            }
            // 命中，解析返回
            return JSON.parseObject(json, Map.class);
        }

        // 2. 缓存未命中，尝试加互斥锁（防止击穿：多个请求同时去查DB）
        String lockKey = PRODUCT_LOCK_PREFIX + productId;
        RLock lock = redissonClient.getLock(lockKey);
        boolean locked = false;
        try {
            // 等待拿锁最多 3 秒（拿不到说明别的线程正在重建，稍后重试即可）
            locked = lock.tryLock(3, 10, TimeUnit.SECONDS);
            if (!locked) {
                // 没抢到锁：说明有别的线程在重建，这里可以简单返回或短暂自旋
                return notFound("系统繁忙，请稍后重试", productId);
            }

            // 3. 抢到锁的线程：double check 缓存（可能其他线程刚重建完）
            json = stringRedisTemplate.opsForValue().get(cacheKey);
            if (json != null) {
                if (EMPTY_MARK.equals(json)) {
                    return notFound(productId);
                }
                return JSON.parseObject(json, Map.class);
            }

            // 4. 真正去查数据库（模拟），并回填缓存
            Map<String, Object> product = queryDb(productId);
            if (product == null) {
                // 商品不存在：缓存空值标记（短TTL），防止穿透持续打DB
                stringRedisTemplate.opsForValue().set(cacheKey, EMPTY_MARK, 5, TimeUnit.MINUTES);
                return notFound(productId);
            }
            String productJson = JSON.toJSONString(product);
            // 回填缓存：TTL 加随机值(120~600秒)，顺便演示雪崩防护的随机TLL
            long ttl = 120 + RANDOM.nextInt(480);
            stringRedisTemplate.opsForValue().set(cacheKey, productJson, ttl, TimeUnit.SECONDS);
            return product;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return notFound("系统繁忙，请稍后重试", productId);
        } finally {
            if (locked) {
                lock.unlock();
            }
        }
    }

    // ==================== 三、缓存雪崩防护（TTL 随机化） ====================

    /**
     * 批量预热商品缓存：给每个 key 设置不同的随机 TTL，避免同一时刻集体过期（防雪崩）
     * @param count 商品数量
     * @param baseTtl 基础TTL（秒）
     * @param jitter 随机扰动范围（秒），最终 TTL = baseTtl + [0, jitter)
     */
    public String batchPreheat(int count, long baseTtl, long jitter) {
        int cached = 0;
        for (long id = 1; id <= count; id++) {
            String cacheKey = PRODUCT_CACHE_PREFIX + id;
            // 关键：每个 key 的过期时间加随机扰动，错开过期时刻
            long ttl = baseTtl + RANDOM.nextInt((int) Math.max(1, jitter));
            Map<String, Object> product = queryDb(id);
            stringRedisTemplate.opsForValue().set(cacheKey, JSON.toJSONString(product), ttl, TimeUnit.SECONDS);
            cached++;
        }
        String summary = String.format(
                "已预热 %d 个商品，基础TTL=%ds，随机扰动=[0,%d)s，各key过期时间已错开，避免集体过期(防雪崩)",
                cached, baseTtl, jitter);
        System.out.println("[CacheProtect] " + summary);
        return summary;
    }

    /**
     * 主动清空商品缓存（测试用：模拟缓存过期，方便观察击穿防护）
     */
    public String clearProductCache(Long productId) {
        String cacheKey = PRODUCT_CACHE_PREFIX + productId;
        stringRedisTemplate.delete(cacheKey);
        stringRedisTemplate.delete(PRODUCT_LOCK_PREFIX + productId);
        return "已清空商品 " + productId + " 的缓存";
    }

    // ==================== 工具方法 ====================

    /**
     * 获取/创建布隆过滤器（误判率 1%，预期容量 100万）
     */
    private RBloomFilter<Object> getBloomFilter() {
        RBloomFilter<Object> bloomFilter = redissonClient.getBloomFilter(BLOOM_KEY);
        if (!bloomFilter.isExists()) {
            bloomFilter.tryInit(1000000L, 0.01);
        }
        return bloomFilter;
    }

    /**
     * 模拟查询数据库（实际项目这里替换成 MyBatis/JdbcTemplate 查询）
     */
    private Map<String, Object> queryDb(Long productId) {
        // 模拟数据库访问延迟
        try {
            Thread.sleep(30);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        // 1~100 号商品存在，其他不存在
        if (productId >= 1 && productId <= 100) {
            Map<String, Object> product = new HashMap<>();
            product.put("id", productId);
            product.put("name", "商品" + productId);
            product.put("price", 100 + productId);
            product.put("cacheKey", UUID.randomUUID().toString().substring(0, 8)); // 演示每次查询数据不同
            return product;
        }
        return null;
    }

    private Map<String, Object> notFound(Long productId) {
        return notFound("商品不存在", productId);
    }

    private Map<String, Object> notFound(String message, Long productId) {
        Map<String, Object> resp = new HashMap<>();
        resp.put("code", 404);
        resp.put("message", message);
        resp.put("productId", productId);
        return resp;
    }
}
