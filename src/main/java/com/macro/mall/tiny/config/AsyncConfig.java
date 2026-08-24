package com.macro.mall.tiny.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;

/**
 * 异步任务线程池配置
 *
 * <p>用于「异步延迟双删」等后台异步任务，避免占用 HTTP 请求线程。</p>
 *
 * <p>核心参数（生产可调优）：</p>
 * <ul>
 *   <li>corePoolSize   核心线程数：常驻线程，够处理常态异步任务（4）</li>
 *   <li>maxPoolSize    最大线程数：突发时能扩张到 8</li>
 *   <li>queueCapacity  队列容量：200 个任务排队等待</li>
 *   <li>keepAliveSeconds 非核心线程空闲存活时间</li>
 *   <li>拒绝策略 CallerRunsPolicy：队列满时任务由调用线程执行，保证不丢任务</li>
 * </ul>
 *
 * @author feiwei
 * @create: 2026-08-22
 */
@EnableAsync
@Configuration
public class AsyncConfig {

    @Bean("redisAsyncExecutor")
    public Executor redisAsyncExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setThreadNamePrefix("redis-async-");
        executor.setCorePoolSize(4);
        executor.setMaxPoolSize(8);
        executor.setQueueCapacity(200);
        executor.setKeepAliveSeconds(60);
        // 队列满时，由调用线程自己执行（保证异步任务不丢失）
        executor.setRejectedExecutionHandler(new ThreadPoolExecutor.CallerRunsPolicy());
        executor.initialize();
        return executor;
    }
}
