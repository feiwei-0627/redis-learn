package com.macro.mall.tiny.service;

import org.redisson.api.RBloomFilter;
import org.redisson.api.RBlockingDeque;
import org.redisson.api.RDelayedQueue;
import org.redisson.api.RRateLimiter;
import org.redisson.api.RateIntervalUnit;
import org.redisson.api.RateType;
import org.redisson.api.RScoredSortedSet;
import org.redisson.api.RedissonClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Redis 高级应用场景 —— 面试加分
 *
 * <p>4 年 Java 后端面试，光会"背数据结构"不够，面试官会问：
 * "你用 Redis 做过哪些真实业务场景？"这层才是区分度。</p>
 *
 * <p>本类演示 5 个生产级场景（全部基于 Redisson 或原生 Redis）：</p>
 * <ol>
 *   <li><b>令牌桶限流</b>：Redisson RRateLimiter，接口防刷/秒杀限流</li>
 *   <li><b>分布式 ID</b>：高并发场景订单号/流水号，Redisson RAtomicLong（等价 INCRBY）</li>
 *   <li><b>排行榜</b>：ZSet，按分数排序，如热门商品/积分榜</li>
 *   <li><b>延迟队列</b>：RDelayedQueue，订单超时关闭/延迟任务</li>
 *   <li><b>布隆过滤器</b>：RBloomFilter，缓存穿透防御（配合第 2 章）</li>
 * </ol>
 *
 * @author feiwei
 * @create: 2026-08-23
 */
@Service
public class RedisScenesService {

    private static final Logger log = LoggerFactory.getLogger(RedisScenesService.class);

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    // ==================== 场景 1：令牌桶限流 ====================

    /**
     * 令牌桶限流：每秒放 rate 个令牌，拿不到就被限流。
     * 典型：接口防刷、秒杀入口、短信发送频率控制。
     *
     * @param key   限流维度（如 userId、接口名）
     * @param rate  每秒放几个令牌
     * @param times 尝试取几次（模拟并发请求）
     */
    public Map<String, Object> rateLimit(String key, long rate, int times) {
        Map<String, Object> result = new LinkedHashMap<>();
        // 限流器：RateType.OVERALL 全局限流；PER_CLIENT 按客户端限流
        RRateLimiter limiter = redissonClient.getRateLimiter("rl:" + key);
        // 设置速率：每 1 秒放 rate 个令牌
        limiter.trySetRate(RateType.OVERALL, rate, 1, RateIntervalUnit.SECONDS);

        int allowed = 0;
        for (int i = 0; i < times; i++) {
            // tryAcquire 非阻塞尝试：拿到返回 true
            if (limiter.tryAcquire(1)) {
                allowed++;
            }
        }
        result.put("limiterKey", "rl:" + key);
        result.put("ratePerSecond", rate);
        result.put("attempts", times);
        result.put("allowed", allowed);
        result.put("blocked", times - allowed);
        result.put("说明", "令牌桶：每秒固定补 token，突发请求会被均匀/拦截，比计数器法更平滑");
        return result;
    }

    // ==================== 场景 2：分布式 ID ====================

    /**
     * 分布式 ID：基于 Redis 的自增（INCRBY），等价实现号段/流水号。
     * 比"数据库自增"扛更高并发，比"雪花"简单。
     */
    public Map<String, Object> nextId(String bizKey, long step) {
        Map<String, Object> result = new LinkedHashMap<>();
        // RAtomicLong 底层就是 INCRBY，原子自增，多实例安全
        long id = redissonClient.getAtomicLong("id:" + bizKey).addAndGet(step);
        result.put("bizKey", bizKey);
        result.put("step", step);
        result.put("currentId", id);
        result.put("说明", "Redis INCRBY 原子自增，分布式多实例下唯一；可配合日期前缀做订单号");
        return result;
    }

    // ==================== 场景 3：排行榜 ====================

    /**
     * 排行榜：ZSet 按分数排序。
     * 典型：积分榜、销量榜、热门商品。
     *
     * @param action add=加分 | top=取前 N | rank=查某人名次
     */
    public Map<String, Object> ranking(String key, String action, String member, long score, long topN) {
        Map<String, Object> result = new LinkedHashMap<>();
        RScoredSortedSet<String> zset = redissonClient.getScoredSortedSet("rank:" + key);

        if ("add".equals(action)) {
            // 加分（等价 zincrby：不存在则插入，存在则累加；这里直接设/累加分数）
            Double old = zset.getScore(member);
            zset.add((old == null ? 0 : old) + score, member);
            result.put("动作", "加分");
            result.put("member", member);
            result.put("score", score);
        } else if ("top".equals(action)) {
            // 按分数倒序取前 N（rev 倒序 = 从高到低）
            int n = (int) Math.min(topN, 100);
            List<String> top = new ArrayList<>(zset.valueRangeReversed(0, n - 1));
            result.put("动作", "取前" + topN);
            result.put("ranking", top);
        } else if ("rank".equals(action)) {
            // 查某人排名（revRank：倒序名次，0 开始，+1 变人类可读）
            Integer revRank = zset.revRank(member);
            result.put("动作", "查名次");
            result.put("member", member);
            result.put("rank", revRank == null ? "不存在" : revRank + 1);
        }
        return result;
    }

    // ==================== 场景 4：延迟队列 ====================

    /** 延迟队列专用集合名 */
    private static final String DELAY_KEY = "delay:order-timeout";

    /**
     * 发送延迟消息：过 delayMs 后消费者才能取到。
     * 典型：订单超时 30 分钟自动关闭、延迟通知。
     */
    public Map<String, Object> sendDelay(String bizId, long delayMs) {
        Map<String, Object> result = new LinkedHashMap<>();
        RBlockingDeque<String> queue = redissonClient.getBlockingDeque(DELAY_KEY);
        RDelayedQueue<String> delayedQueue = redissonClient.getDelayedQueue(queue);
        // 推送延迟消息
        delayedQueue.offer(bizId, delayMs, TimeUnit.MILLISECONDS);
        result.put("动作", "投递延迟消息");
        result.put("bizId", bizId);
        result.put("delayMs", delayMs);
        result.put("说明", delayMs + "ms 后可从阻塞队列取到，用于订单超时/延迟任务");
        return result;
    }

    /**
     * 消费延迟队列：立即尝试取一条，取到说明已到时间。
     */
    public Map<String, Object> consumeDelay() {
        Map<String, Object> result = new LinkedHashMap<>();
        RBlockingDeque<String> queue = redissonClient.getBlockingDeque(DELAY_KEY);
        // pollFirst 非阻塞尝试取队首；到了时间的延迟消息才会出现在队列里
        String bizId = queue.pollFirst();
        result.put("取到消息", bizId == null ? "（无到期消息）" : bizId);
        result.put("说明", "到期前取不到，到期后才能 poll 到 → 实现延迟执行");
        return result;
    }

    // ==================== 场景 5：布隆过滤器 ====================

    /**
     * 布隆过滤器：判断元素"一定不在 / 可能在"。
     * 典型：缓存穿透防御（预加载 id，查不存在的 key 直接挡掉，不打 DB）。
     *
     * @param action init=初始化(预装已存在id) | contains=判断是否存在 | add=加入
     */
    public Map<String, Object> bloomFilter(String action, String value, int expectedInsertions) {
        Map<String, Object> result = new LinkedHashMap<>();
        // 预期插入量 expectedInsertions，误判率 0.01
        RBloomFilter<String> filter = redissonClient.getBloomFilter("bloom:product");
        filter.tryInit(expectedInsertions, 0.01);

        if ("init".equals(action)) {
            // 模拟预装已存在的商品 id 1~100（配合笔记第 2 章 CacheProtect）
            for (long i = 1; i <= 100; i++) {
                filter.add(String.valueOf(i));
            }
            result.put("动作", "初始化布隆过滤器");
            result.put("已装载", "商品 id 1~100");
        } else if ("contains".equals(action)) {
            boolean maybe = filter.contains(value);
            result.put("判断", "id=" + value);
            result.put("可能在缓冲? ", maybe);
            result.put("说明", "false=一定不存在(直接挡，不打DB)；true=可能在(需查DB或Redis)");
        } else if ("add".equals(action)) {
            filter.add(value);
            result.put("动作", "已加入");
            result.put("value", value);
        }
        return result;
    }
}
