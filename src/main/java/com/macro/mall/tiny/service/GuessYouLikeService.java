package com.macro.mall.tiny.service;

import com.alibaba.fastjson.JSON;
import com.alibaba.fastjson.TypeReference;
import com.github.benmanes.caffeine.cache.Cache;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * @program: mall-learning
 * @description: 猜你喜欢
 * @author: feiwei
 * @create: 2026-06-01 14:49
 **/
@Service
public class GuessYouLikeService {
    @Resource
    private JdbcTemplate jdbcTemplate;
    @Resource
    private Cache<String, List<Map<String, Object>>> guessYouLikeCache; // Caffeine本地缓存
    @Resource
    private StringRedisTemplate stringRedisTemplate;

    // 行为权重（和预计算一致）
    private static final Map<String, Integer> BEHAVIOR_WEIGHT = new HashMap<String, Integer>() {
        {
            put("buy", 5);
            put("collect", 3);
            put("view", 1);
        }
    };

    /**
     * 获取猜你喜欢推荐（首页调用）
     * <p>三级缓存(Caffeine→Redis→DB) + 原子加载 + 空值防穿透</p>
     * @param userId 用户ID
     * @return 推荐商品列表（Top10）
     */
    public List<Map<String, Object>> getGuessYouLike(String userId) {
        // 使用 Caffeine 的 get(key, loader) 原子加载：
        // - 命中本地缓存直接返回
        // - 未命中则回调 loadFromCacheOrDb 加载，且同一 key 并发时只加载一次（防击穿）
        return guessYouLikeCache.get(userId, this::loadFromCacheOrDb);
    }

    /**
     * 缓存未命中时的加载逻辑：Redis → DB 两级回填
     */
    private List<Map<String, Object>> loadFromCacheOrDb(String userId) {
        // 1. 查 Redis 缓存
        String redisKey = "rec:" + userId;
        String cache = stringRedisTemplate.opsForValue().get(redisKey);
        if (cache != null && !cache.isEmpty()) {
            try {
                List<Map<String, Object>> result = JSON.parseObject(cache,
                        new TypeReference<List<Map<String, Object>>>() {});
                if (result != null) {
                    return result; // 回填动作由 Caffeine 的 get() 自动完成
                }
            } catch (Exception e) {
                // Redis 数据异常，降级查库
            }
        }

        // 2. 查数据库预计算推荐表
        try {
            String goodsJson = jdbcTemplate.queryForObject(
                    "SELECT recommend_goods FROM user_recommend WHERE user_id = ?",
                    String.class, userId
            );
            List<String> goodsIdList = JSON.parseArray(goodsJson, String.class);
            List<Map<String, Object>> result = getGoodsInfo(goodsIdList);

            // 回填 Redis（带有效期）
            stringRedisTemplate.opsForValue().set(redisKey, goodsJson, 1, TimeUnit.HOURS);
            return result;
        } catch (Exception e) {
            // 3. 新用户：DB 无推荐记录，缓存空值防穿透（短TTL），返回平台爆款兜底
            //    用空列表作为 Caffeine 的空值标记（非 null，可被 get() 缓存）
            stringRedisTemplate.opsForValue().set(redisKey, "[]", 5, TimeUnit.MINUTES);
            return Collections.emptyList();
        }
    }

    /**
     * 获取最终展示的推荐（上层调用）：空值时空列表将降级为平台爆款
     * @param userId 用户ID
     * @return 推荐列表（若是个性化为空则返回平台爆款兜底）
     */
    public List<Map<String, Object>> getGuessYouLikeWithFallback(String userId) {
        List<Map<String, Object>> list = getGuessYouLike(userId);
        if (list == null || list.isEmpty()) {
            return getHotGoods();
        }
        return list;
    }

    /**
     * 主动失效缓存（推荐重新训练后调用，保证缓存一致）
     */
    public void invalidateCache(String userId) {
        guessYouLikeCache.invalidate(userId);              // 清 Caffeine
        stringRedisTemplate.delete("rec:" + userId);       // 清 Redis
    }

    /**
     * 生成用户猜你喜欢表（预计算）
     */
    private void generateUserRecommend(Map<String, Map<String, Integer>> coOccurMap) {
        jdbcTemplate.update("TRUNCATE TABLE user_recommend");
        List<Object[]> batchArgs = new ArrayList<>();

        // 获取近30天所有有行为的用户
        List<String> allUsers = jdbcTemplate.queryForList(
                "SELECT DISTINCT user_id FROM user_behavior WHERE create_time > DATE_SUB(NOW(), INTERVAL 30 DAY)",
                String.class
        );

        for (String userId : allUsers) {
            // 1. 获取用户的所有交互商品及权重
            List<Map<String, Object>> userBehaviors = jdbcTemplate.queryForList(
                    "SELECT goods_id, behavior FROM user_behavior WHERE user_id = ?",
                    userId
            );

            Map<String, Integer> userGoodsWeight = new HashMap<>();
            Set<String> userExistedGoods = new HashSet<>();
            for (Map<String, Object> b : userBehaviors) {
                String goodsId = b.get("goods_id").toString();
                String behavior = b.get("behavior").toString();
                int weight = BEHAVIOR_WEIGHT.getOrDefault(behavior, 1);
                userGoodsWeight.put(goodsId, userGoodsWeight.getOrDefault(goodsId, 0) + weight);
                userExistedGoods.add(goodsId);
            }

            // 2. 累加关联商品的推荐分数
            Map<String, Integer> recommendScore = new HashMap<>();
            for (Map.Entry<String, Integer> entry : userGoodsWeight.entrySet()) {
                String userGoods = entry.getKey();
                int weight = entry.getValue();

                // 从共现表中获取和该商品关联的所有商品
                Map<String, Integer> similarGoods = coOccurMap.getOrDefault(userGoods, new HashMap<>());
                for (Map.Entry<String, Integer> simEntry : similarGoods.entrySet()) {
                    String simGoods = simEntry.getKey();
                    int simCount = simEntry.getValue();
                    // 推荐分数 = 用户对该商品的权重 × 商品共现次数
                    recommendScore.put(simGoods, recommendScore.getOrDefault(simGoods, 0) + weight * simCount);
                }
            }

            // 3. 过滤用户已经交互过的商品，取Top10
            List<String> recommendGoods = recommendScore.entrySet().stream()
                    .filter(e -> !userExistedGoods.contains(e.getKey()))
                    .sorted(Map.Entry.comparingByValue(Comparator.reverseOrder()))
                    .limit(10)
                    .map(Map.Entry::getKey)
                    .collect(Collectors.toList());

            // 4. 存入数据库
            batchArgs.add(new Object[]{userId, JSON.toJSONString(recommendGoods)});
        }

        jdbcTemplate.batchUpdate(
                "INSERT INTO user_recommend(user_id, recommend_goods) VALUES(?,?)",
                batchArgs
        );
    }

    /**
     * 新用户冷启动：返回平台爆款
     */
    private List<Map<String, Object>> getHotGoods() {
        List<String> hotGoodsIdList = jdbcTemplate.queryForList(
                "SELECT goods_id FROM goods ORDER BY sales DESC LIMIT 10",
                String.class
        );
        return getGoodsInfo(hotGoodsIdList);
    }

    private List<Map<String, Object>> getGoodsInfo(List<String> goodsIdList) {
        if (goodsIdList == null || goodsIdList.isEmpty()) {
            return new ArrayList<>();
        }
        // 生成 IN 占位符
        String inClause = goodsIdList.stream().map(id -> "?").collect(Collectors.joining(","));
        String sql = "SELECT goods_id,goods_name,goods_price FROM goods WHERE goods_id in (" + inClause + ")";
        return jdbcTemplate.queryForList(sql, goodsIdList.toArray());
    }


}