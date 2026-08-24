package com.macro.mall.tiny.config;


import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
/**
 * @program: mall-learning
 * @description: 本地缓存配置
 * @author: feiwei
 * @create: 2026-06-02 15:33
 **/

@Configuration
public class CaffeineConfig {

    /**
     * 猜你喜欢缓存：缓存用户推荐结果
     * 配置：最大缓存10000个用户，过期时间1小时
     */
    @Bean
    public Cache<String, List<Map<String, Object>>> guessYouLikeCache() {
        return Caffeine.newBuilder()
                // 最大缓存数量：超过后按W-TinyLFU算法淘汰
                .maximumSize(10000)
                // 写入后过期时间：用户兴趣变化快，1小时过期
                .expireAfterWrite(1, TimeUnit.HOURS)
                // 开启统计功能：可查看命中率、命中数等
                .recordStats()
                .build();
    }

    /**
     * 商品相似推荐缓存：缓存商品相似结果
     * 配置：最大缓存5000个商品，过期时间24小时
     */
    @Bean
    public Cache<String, List<Map<String, Object>>> similarGoodsCache() {
        return Caffeine.newBuilder()
                .maximumSize(5000)
                // 商品相似度变化慢，24小时过期
                .expireAfterWrite(24, TimeUnit.HOURS)
                .recordStats()
                .build();
    }
}
