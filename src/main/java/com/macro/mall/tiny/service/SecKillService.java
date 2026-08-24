package com.macro.mall.tiny.service;

/**
 * @program: mall-learning
 * @description: 秒杀库存服务
 * @author: feiwei
 * @create: 2026-05-31 15:58
 **/
import com.macro.mall.tiny.common.api.CommonResult;
import org.redisson.api.RAtomicLong;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.data.redis.core.script.RedisScript;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Service;
import com.alibaba.fastjson.JSON;
import javax.annotation.Resource;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

@Service
public class SecKillService {

    @Resource
    private RedissonClient redissonClient;

    @Resource
    private KafkaTemplate<String, String> kafkaTemplate;

    /**
     * Redisson版秒杀下单（100%防超卖）
     * @param userId 用户ID
     * @param goodsId 商品ID
     * @return 下单结果
     */
    public CommonResult<Map<String, Object>> seckill(Long userId, Long goodsId) {
        // 1. 定义Redis key
        String stockKey = "seckill:goods:" + goodsId + ":stock";
        String lockKey = "seckill:lock:" + goodsId + ":" + userId;
        String userLimitKey = "seckill:user:" + goodsId + ":" + userId;

        // 2. 先做用户限购（每人限购1件）
        RAtomicLong userLimit = redissonClient.getAtomicLong(userLimitKey);
        if (userLimit.get() > 0) {
            return CommonResult.failed("您已参与过本次秒杀，每人限购1件");
        }

        // 3. 获取分布式锁（防止同一个用户重复提交）
        RLock lock = redissonClient.getLock(lockKey);
        try {
            // 尝试获取锁，最多等待1秒，锁自动过期时间10秒（看门狗会自动续期）
            if (!lock.tryLock(1, 10, TimeUnit.SECONDS)) {
                return CommonResult.failed("请求过于频繁，请稍后再试");
            }

            // 4. Redisson原子长整型操作（线程安全的库存预扣）
            RAtomicLong stock = redissonClient.getAtomicLong(stockKey);

            // 先判断库存是否充足，再扣减（避免库存变成负数）
            long currentStock = stock.get();
            if (currentStock <= 0) {
                return CommonResult.failed("商品已售罄");
            }

            // 原子扣减库存
            long remainStock = stock.decrementAndGet();
            if (remainStock < 0) {
                // 极端情况：刚好扣减前最后一件被别人抢走
                stock.incrementAndGet();
                return CommonResult.failed("商品已售罄");
            }

            // 5. 标记用户已参与秒杀
            userLimit.set(1);
            // 设置过期时间，活动结束后自动清理
            userLimit.expire(24, TimeUnit.HOURS);

            // 6. 生成唯一订单号
            String orderNo = UUID.randomUUID().toString().replace("-", "");

            // 7. 发送Kafka消息异步下单
            Map<String, Object> orderMsg = new HashMap<>();
            orderMsg.put("userId", userId);
            orderMsg.put("goodsId", goodsId);
            orderMsg.put("orderNo", orderNo);
            orderMsg.put("remainStock", remainStock);
            kafkaTemplate.send("seckill_order_topic", JSON.toJSONString(orderMsg));

            Map<String, Object> data = new HashMap<>();
            data.put("orderNo", orderNo);
            return CommonResult.success(data);

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return CommonResult.failed("系统繁忙，请稍后再试");
        } finally {
            // 释放锁（必须在finally中执行，防止死锁）
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
    }

    // ==================== Lua 脚本版秒杀（推荐，面试必讲） ====================

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    /**
     * Lua 扣库存脚本（原子操作，无需分布式锁，性能更高）
     * 核心亮点：判断库存 + 扣减 + 限购 在 Redis 服务端用一次 Lua 原子完成，
     *          彻底避免竞态，且不用获取分布式锁，吞吐更高。
     */
    private final RedisScript<Long> seckillScript;

    public SecKillService() {
        // 从 classpath 加载 Lua 脚本
        seckillScript = new DefaultRedisScript<>();
        ((DefaultRedisScript<Long>) seckillScript).setScriptSource(
                new ResourceScriptSource(new ClassPathResource("lua/seckill_deduct.lua")));
        ((DefaultRedisScript<Long>) seckillScript).setResultType(Long.class);
    }

    /**
     * Lua 版秒杀扣库存（原子，无锁）
     */
    public CommonResult<Map<String, Object>> seckillByLua(Long userId, Long goodsId) {
        // 1. 定义 Redis key
        String stockKey = "seckill:goods:" + goodsId + ":stock";
        String userLimitKey = "seckill:user:" + goodsId + ":" + userId;

        // 2. 执行 Lua 脚本，原子完成：限购校验 + 库存判断 + 扣减
        Long result = stringRedisTemplate.execute(
                seckillScript,
                Arrays.asList(stockKey, userLimitKey),  // KEYS
                "1",                                    // ARGV[1] 限购数量
                String.valueOf(TimeUnit.HOURS.toSeconds(24)) // ARGV[2] 限购标记过期时间
        );

        // 3. 处理 Lua 返回结果
        if (result == null) {
            return CommonResult.failed("系统繁忙，请稍后再试");
        }
        if (result == 0L) {
            return CommonResult.failed("您已参与过本次秒杀，每人限购1件");
        }
        if (result == -1L) {
            return CommonResult.failed("商品已售罄");
        }

        // 4. 扣减成功 → 生成订单号 + 发送 Kafka 异步下单
        String orderNo = UUID.randomUUID().toString().replace("", "");
        Map<String, Object> data = new HashMap<>();
        data.put("orderNo", orderNo);
        data.put("way", "Lua原子脚本(无锁)");
        String remainStock = stringRedisTemplate.opsForValue().get(stockKey);
        data.put("remainStock", remainStock);
        kafkaTemplate.send("seckill_order_topic", JSON.toJSONString(data));
        return CommonResult.success(data);
    }

    /**
     * 秒杀商品库存预热（活动开始前1小时执行）
     */
    public void preheatStock(Long goodsId, Integer stock) {
        String stockKey = "seckill:goods:" + goodsId + ":stock";
        RAtomicLong atomicStock = redissonClient.getAtomicLong(stockKey);
        // 原子设置库存，覆盖旧值
        atomicStock.set(stock);
        // 设置过期时间，活动结束后自动清理
        atomicStock.expire(24, TimeUnit.HOURS);
        System.out.println("商品" + goodsId + "库存预热完成，库存数量：" + stock);
    }
}
