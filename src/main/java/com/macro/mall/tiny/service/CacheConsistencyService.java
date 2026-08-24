package com.macro.mall.tiny.service;

import com.alibaba.fastjson.JSON;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.springframework.scheduling.annotation.Async;
import org.springframework.stereotype.Component;

/**
 * @program: mall-learning
 * @description: 缓存一致性（Cache Aside + 延迟双删）演示
 * @author: feiwei
 * @create: 2026-08-21
 *
 * <p>核心问题：先写DB还是先删缓存？如何保证缓存和DB最终一致？</p>
 *
 * <h3>主流策略 Cache Aside（旁路缓存）：读走缓存，写更新DB后删除缓存</h3>
 * 读：先查缓存 → 未命中查DB → 回填缓存
 * 写：先更新DB → 再删除缓存（下次读会重新加载）
 *
 * <h3>两种写顺序的选择与风险</h3>
 * ① 先更新DB，再删缓存（推荐）：理论上有极小概率DB更新后、删缓存前有旧请求把旧值写回缓存
 * ② 先删缓存，再更新DB：高风险，删缓存后、更新DB前，并发读会查DB把旧值写回缓存 → 长期不一致
 *
 * <h3>延迟双删（Delay Double Delete）解决 ①② 的竞态</h3>
 * 1. 先更新DB
 * 2. 删除缓存
 * 3. 休眠 500ms（或异步延迟）
 * 4. 再删一次缓存  ← 删掉第1步到第2步之间被并发读写回的旧值
 */
@Service
public class CacheConsistencyService {

    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private RedissonClient redissonClient;

    /** 商品缓存 key 前缀 */
    private static final String PRODUCT_CACHE_PREFIX = "consistency:product:";

    // ==================== 读：Cache Aside 读路径 ====================

    /**
     * 读取商品（Cache Aside 读路径：查缓存 → 未命中查DB → 回填）
     */
    public Map<String, Object> getProduct(Long productId) {
        String cacheKey = PRODUCT_CACHE_PREFIX + productId;
        // 1. 查缓存
        String json = stringRedisTemplate.opsForValue().get(cacheKey);
        if (json != null) {
            return JSON.parseObject(json, Map.class);
        }
        // 2. 未命中，查DB（模拟）
        Map<String, Object> product = queryDb(productId);
        // 3. 回填缓存
        stringRedisTemplate.opsForValue().set(cacheKey, JSON.toJSONString(product), 10, TimeUnit.MINUTES);
        return product;
    }

    // ==================== 写：Cache Aside 写路径（先更新DB，再删缓存）====================

    /**
     * 更新商品：先更新DB，再删除缓存（Cache Aside 推荐写法）
     */
    public String updateProductSimple(Long productId, String newName) {
        // 1. 更新数据库（模拟）
        updateDb(productId, newName);
        // 2. 删除缓存（下次读重新加载）
        stringRedisTemplate.delete(PRODUCT_CACHE_PREFIX + productId);
        return "先更新DB，再删除缓存 → 完成";
    }

    // ==================== 写：延迟双删（解决并发竞态）====================

    /**
     * 更新商品：延迟双删（延迟删除两次缓存，解决读写并发竞态）
     *
     * @param delayMs 延迟毫秒数，通常略大于一次读取+回填缓存所需时间（一般 300~1000ms）
     */
    public String updateProductWithDoubleDelete(Long productId, String newName) {
        // 1. 更新数据库（模拟）
        updateDb(productId, newName);

        // 2. 第一次删除缓存
        stringRedisTemplate.delete(PRODUCT_CACHE_PREFIX + productId);

        // 3. 延迟一段时间（让并发的「读→写回缓存」的旧请求完成）
        try {
            Thread.sleep(500);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        // 4. 第二次删除缓存：删掉延迟期间被并发读写回的旧值
        stringRedisTemplate.delete(PRODUCT_CACHE_PREFIX + productId);

        return "延迟双删完成：先更新DB → 删缓存 → 延迟500ms → 再删缓存";
    }

    /**
     * 异步延迟双删（生产推荐做法）：不阻塞请求线程，把第二次删除放到异步任务里延迟执行
     *
     * <p>为什么比同步 sleep 好：同步 sleep(500ms) 会占着 HTTP 请求线程 500ms，
     * 高并发时大量请求线程被白白挂起，浪费线程池。改为异步任务后，
     * 请求立刻返回，第二次删除由后台线程延迟执行。</p>
     *
     * @param delayMs 延迟毫秒数，通常 300~1000ms
     */
    public String updateProductWithAsyncDoubleDelete(Long productId, String newName, long delayMs) {
        // 1. 更新数据库（模拟）
        updateDb(productId, newName);

        // 2. 第一次删除缓存（同步，立即删）
        stringRedisTemplate.delete(PRODUCT_CACHE_PREFIX + productId);

        // 3. 异步延迟执行第二次删除（不阻塞当前请求线程）
        asyncDoubleDelete(productId, delayMs);

        return "异步延迟双删完成：先更新DB → 删缓存 → 异步延迟" + delayMs + "ms → 再删缓存";
    }

    /**
     * 异步延迟删除：交给 Spring 线程池在后台执行，避免占用请求线程
     */
    @Async("redisAsyncExecutor")
    public void asyncDoubleDelete(Long productId, long delayMs) {
        try {
            // 延迟，让中间的「读→写回缓存」旧请求完成
            Thread.sleep(delayMs);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        // 第二次删除缓存：删掉延迟期间被并发读写回的旧值
        stringRedisTemplate.delete(PRODUCT_CACHE_PREFIX + productId);
    }

    // ==================== 补充：加互斥锁的强一致写 ====================

    /**
     * 强一致性方案：更新时加分布式锁，串行化「读-回填」与「写-删」，
     * 彻底避免双删期间的旧值回写（延迟双删的升级版）
     */
    public String updateProductWithLock(Long productId, String newName) {
        String lockKey = PRODUCT_CACHE_PREFIX + productId + ":lock";
        RLock lock = redissonClient.getLock(lockKey);
        boolean locked = false;
        try {
            locked = lock.tryLock(5, 10, TimeUnit.SECONDS);
            if (!locked) {
                return "获取锁失败，稍后重试";
            }
            // 锁内完成：更新DB + 删缓存，期间其他读写被阻塞，天然一致
            updateDb(productId, newName);
            stringRedisTemplate.delete(PRODUCT_CACHE_PREFIX + productId);
            return "加锁更新完成（互斥锁串行化，强一致）";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return "更新被中断";
        } finally {
            if (locked) {
                lock.unlock();
            }
        }
    }

    /** 模拟查询数据库 */
    private Map<String, Object> queryDb(Long productId) {
        Map<String, Object> product = new HashMap<>();
        product.put("id", productId);
        product.put("name", "商品" + productId + "-DB");
        product.put("price", 100 + productId);
        return product;
    }

    /** 模拟更新数据库 */
    private void updateDb(Long productId, String newName) {
        System.out.println("[CacheConsistency] DB更新商品" + productId + " → " + newName);
    }
}
