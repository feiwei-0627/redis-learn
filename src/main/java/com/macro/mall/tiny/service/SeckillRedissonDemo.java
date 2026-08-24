package com.macro.mall.tiny.service;

import org.redisson.Redisson;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.redisson.config.Config;


import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * @program: mall-learning
 * @description: 秒杀库存模拟
 * @author: feiwei
 * @create: 2026-05-18 14:21
 **/
public class SeckillRedissonDemo {

    // 商品库存
    private static final AtomicInteger stock = new AtomicInteger(10);
    // 下单成功数
    private static final AtomicInteger successCount = new AtomicInteger(0);
    // 抢锁失败数
    private static final AtomicInteger lockFailCount = new AtomicInteger(0);

    private static RedissonClient redissonClient;
    private static final String LOCK_KEY = "lock:seckill:goods:1";

    static {
        Config config = new Config();
        config.useSingleServer()
                .setAddress("redis://127.0.0.1:6379")
                .setDatabase(0);
        redissonClient = Redisson.create(config);
        System.out.println("Redisson 连接成功！");
    }

    public static void main(String[] args) throws Exception {
        int threadCount = 50;
        // 创建固定大小线程池，模拟 50 个用户并发
        ExecutorService executor = Executors.newFixedThreadPool(threadCount);
        // 栅栏：让所有线程就位后同时开冲，制造真实并发
        CyclicBarrier barrier = new CyclicBarrier(threadCount);

        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < threadCount; i++) {
            final int userId = i;
            tasks.add(() -> {
                barrier.await(); // 所有线程齐了才一起执行，模拟同时抢购
                seckill(userId);
                return null;
            });
        }

        // invokeAll 阻塞等待所有任务完成
        List<Future<Void>> futures = executor.invokeAll(tasks);
        for (Future<Void> f : futures) {
            f.get(); // 若任务抛异常会在此处抛出
        }

        executor.shutdown(); // 关闭线程池

        System.out.println("\n===== 秒杀结束 =====");
        System.out.println("剩余库存：" + stock.get());
        System.out.println("成功下单：" + successCount.get());
        System.out.println("抢锁失败：" + lockFailCount.get());

        redissonClient.shutdown(); // 释放 Redisson 连接
    }

    private static void seckill(int userId) {
        RLock lock = redissonClient.getLock(LOCK_KEY);
        boolean locked = false;
        try {
            // 等待 3s，持有锁 10s；Redisson 看门狗会自动续期
            locked = lock.tryLock(3, 10, TimeUnit.SECONDS);
            if (!locked) {
                lockFailCount.incrementAndGet();
                System.out.println("用户-" + userId + "：抢锁失败，放弃下单");
                return;
            }

            // 校验库存（用原子类替代 static int，保证线程安全）
            if (stock.get() > 0) {
                stock.decrementAndGet();
                successCount.incrementAndGet();
                System.out.println("用户-" + userId + "：下单成功，剩余库存=" + stock.get());
            } else {
                System.out.println("用户-" + userId + "：库存不足");
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (locked) {
                lock.unlock();
            }
        }
    }
}