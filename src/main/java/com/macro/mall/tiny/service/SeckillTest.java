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
 * @description: 秒杀练手
 * @author: feiwei
 * @create: 2026-08-21 14:35
 **/
public class SeckillTest {

    private static final AtomicInteger stock = new AtomicInteger(10);

    private  static final AtomicInteger successCount = new AtomicInteger(0);

    private static final AtomicInteger lockFailCount = new AtomicInteger(0);

    private static RedissonClient redissonClient;

    private static final String LOCK_KEY = "lock:seckill:goods:1";

    static {
        Config config = new Config();
        config.useSingleServer().setAddress("redis://127.0.0.1:6379")
                .setDatabase(0);
        redissonClient = Redisson.create(config);
        System.out.println("Redisson连接成功！");
    }

    public static void main(String[] args) throws Exception {
        int threadCount = 50;
        ExecutorService executorService = Executors.newFixedThreadPool(threadCount);
        CyclicBarrier cyclicBarrier = new CyclicBarrier(threadCount);

        List<Callable<Void>> tasks = new ArrayList<>();
        for (int i = 0; i < threadCount; i++) {
            final int userId = i;
            tasks.add(()->{
               cyclicBarrier.await();
               seckill(userId);
               return null;
            });
        }
        List<Future<Void>> futures = executorService.invokeAll(tasks);
        for (Future<Void> future: futures){
            future.get();
        }
        executorService.shutdown();

        System.out.println("\n===== 秒杀结束 =====");
        System.out.println("剩余库存：" + stock.get());
        System.out.println("成功下单：" + successCount.get());
        System.out.println("抢锁失败：" + lockFailCount.get());
    }

    private static void seckill(int userId) {

        RLock lock = redissonClient.getLock(LOCK_KEY);
        boolean locked = false;

        try {
            locked = lock.tryLock(3,10,TimeUnit.SECONDS);
            if (!locked){
                lockFailCount.incrementAndGet();
                System.out.println("用户-" + userId + "：抢锁失败，放弃下单");
                return;
            }
            //校验库存
            if (stock.get() > 0){
                stock.decrementAndGet();
                successCount.incrementAndGet();
                System.out.println("用户-" + userId + "：下单成功，剩余库存=" + stock.get());
            } else {
                System.out.println("用户-" + userId + "：库存不足");
            }
        }catch (InterruptedException e) {
            throw new RuntimeException(e);
        }finally {
            if (locked){
                lock.unlock();
            }
        }

    }
}
