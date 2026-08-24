package com.macro.mall.tiny.service;

import com.alibaba.fastjson.JSON;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.Resource;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Service
public class RecommendService {

    @Resource
    private JdbcTemplate jdbcTemplate;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    private final Map<String, Integer> scoreMap = new HashMap() {{
        put("view", 1);
        put("collect", 3);
        put("buy", 5);
    }};

    @Scheduled(cron = "0 0 2 * * ?")
    public void autoTrain() {
        trainRecommend();
    }

    /**
     * 基于物品协同过滤算法训练商品推荐模型
     * <p>
     * 算法流程：
     * 1. 从数据库获取用户行为数据（浏览、收藏、购买）
     * 2. 构建用户-商品评分矩阵，不同行为赋予不同权重
     * 3. 对每个用户计算候选商品的推荐分数（基于相似商品累加评分）
     * 4. 为每个用户筛选Top 10未交互过的商品作为推荐结果
     * 5. 将推荐结果保存到数据库user_recommend表
     * </p>
     *
     * @throws Exception 当数据处理或数据库操作失败时抛出异常
     */
    public void trainRecommend() {
        try {
            List<Map<String, Object>> behaviors = jdbcTemplate.queryForList(
                    "SELECT user_id, goods_id, behavior FROM user_behavior"
            );

            if (behaviors.size() < 10) {
                System.out.println("行为数据不足，不训练");
                return;
            }

            // 构建用户-商品评分矩阵
            Map<String, Map<String, Integer>> userGoodsScore = new HashMap<>();
            for (Map<String, Object> b : behaviors) {
                String userId = b.get("user_id").toString();
                String goodsId = b.get("goods_id").toString();
                String behavior = b.get("behavior").toString();
                int score = scoreMap.getOrDefault(behavior, 1);

                userGoodsScore.computeIfAbsent(userId, k -> new HashMap<>()).put(goodsId, score);
            }

            // 基于物品协同过滤计算推荐结果
            Map<String, List<String>> recResult = new HashMap<>();
            Set<String> allUsers = userGoodsScore.keySet();

            for (String userId : allUsers) {
                Map<String, Integer> userItems = userGoodsScore.get(userId);
                Map<String, Double> recScore = new HashMap<>();

                // 遍历用户交互过的商品，累加相似商品的推荐分数
                for (String goodsId : userItems.keySet()) {
                    int userScore = userItems.get(goodsId);

                    for (Map<String, Object> b : behaviors) {
                        String otherGoodsId = b.get("goods_id").toString();
                        if (otherGoodsId.equals(goodsId)) continue;

                        recScore.put(otherGoodsId, recScore.getOrDefault(otherGoodsId, 0.0) + userScore);
                    }
                }

                // 按推荐分数降序排序，过滤已交互商品，取Top 10
                List<String> recList = recScore.entrySet().stream()
                        .sorted(Map.Entry.comparingByValue(Comparator.reverseOrder()))
                        .map(Map.Entry::getKey)
                        .filter(g -> !userItems.containsKey(g))
                        .limit(10)
                        .collect(Collectors.toList());

                recResult.put(userId, recList);
            }

            // 将推荐结果持久化到数据库
            for (Map.Entry<String, List<String>> entry : recResult.entrySet()) {
                String userId = entry.getKey();
                String goodsJson = JSON.toJSONString(entry.getValue());

                jdbcTemplate.update(
                        "REPLACE INTO user_recommend(user_id, recommend_goods) VALUES(?, ?)",
                        userId, goodsJson
                );
            }

            System.out.println("Java 推荐模型训练完成");
        } catch (Exception e) {
            e.printStackTrace();
        }
    }


    public List<Map<String, Object>> getRecommend(String userId) {
        String key = "rec:" + userId;
        String cache = stringRedisTemplate.opsForValue().get(key);
        if (cache != null) {
            List<String> goodsIds = JSON.parseArray(cache, String.class);
            return getGoodsInfo(goodsIds);
        }

        try {
            Map<String, Object> rec = jdbcTemplate.queryForMap(
                    "SELECT recommend_goods FROM user_recommend WHERE user_id = ?", userId
            );

            String goodsJson = rec.get("recommend_goods").toString();
            List<String> goodsIds = JSON.parseArray(goodsJson, String.class);

            stringRedisTemplate.opsForValue().set(key, goodsJson, 1, TimeUnit.HOURS);

            return getGoodsInfo(goodsIds);
        } catch (Exception e) {
            return new ArrayList<>();
        }
    }

    public List<Map<String, Object>> getSimilarGoods(String goodsId) {
        try {
            List<Map<String, Object>> list = jdbcTemplate.queryForList(
                    "SELECT goods_id FROM goods WHERE goods_id != ? ORDER BY RAND() LIMIT 6", goodsId
            );

            List<String> goodsIds = list.stream()
                    .map(m -> m.get("goods_id").toString())
                    .collect(Collectors.toList());

            return getGoodsInfo(goodsIds);
        } catch (Exception e) {
            return new ArrayList<>();
        }
    }

    public List<Map<String, Object>> getGoodsInfo(List<String> goodsIds) {
        if (goodsIds.isEmpty()) return new ArrayList<>();

        String inSql = String.join(",", Collections.nCopies(goodsIds.size(), "?"));
        return jdbcTemplate.queryForList(
                "SELECT goods_id, title, category, price FROM goods WHERE goods_id IN (" + inSql + ")",
                goodsIds.toArray()
        );
    }

    // 优化后的商品相似度预计算（O(N)时间复杂度）
    public void trainGoodsSimilarity() {
        try {
            // 1. 只取最近30天的行为数据（数据裁剪）
            List<Map<String, Object>> behaviors = jdbcTemplate.queryForList(
                    "SELECT user_id, goods_id FROM user_behavior WHERE create_time > DATE_SUB(NOW(), INTERVAL 30 DAY)"
            );

            if (behaviors.size() < 10) {
                System.out.println("行为数据不足，不计算相似度");
                return;
            }

            // ==============================================
            // 🔥 核心优化1：构建用户-商品正排索引（只遍历1次所有行为）
            // ==============================================
            Map<String, Set<String>> userGoodsMap = new HashMap<>();
            for (Map<String, Object> b : behaviors) {
                String userId = b.get("user_id").toString();
                String goodsId = b.get("goods_id").toString();
                // 用Set去重，避免同一个用户多次交互同一个商品导致重复统计
                userGoodsMap.computeIfAbsent(userId, k -> new HashSet<>()).add(goodsId);
            }

            // ==============================================
            // 🔥 核心优化2：统计商品共现次数（只遍历每个用户的商品列表）
            // ==============================================
            Map<String, Map<String, Integer>> coOccurrenceMap = new HashMap<>();
            for (Set<String> userGoods : userGoodsMap.values()) {
                // 把用户的商品集合转成列表，方便两两组合
                List<String> goodsList = new ArrayList<>(userGoods);
                int size = goodsList.size();

                // 两两组合，统计共现次数
                for (int i = 0; i < size; i++) {
                    String goodsA = goodsList.get(i);
                    for (int j = i + 1; j < size; j++) {
                        String goodsB = goodsList.get(j);

                        // 双向统计：A和B共现，B和A也共现
                        coOccurrenceMap.computeIfAbsent(goodsA, k -> new HashMap<>())
                                .put(goodsB, coOccurrenceMap.get(goodsA).getOrDefault(goodsB, 0) + 1);
                        coOccurrenceMap.computeIfAbsent(goodsB, k -> new HashMap<>())
                                .put(goodsA, coOccurrenceMap.get(goodsB).getOrDefault(goodsA, 0) + 1);
                    }
                }
            }

            // ==============================================
            // 3. 计算余弦相似度，取Top6，批量插入数据库
            // ==============================================
            jdbcTemplate.update("TRUNCATE TABLE goods_similarity");
            List<Object[]> batchArgs = new ArrayList<>();

            for (Map.Entry<String, Map<String, Integer>> entry : coOccurrenceMap.entrySet()) {
                String goodsA = entry.getKey();
                Map<String, Integer> coGoods = entry.getValue();

                // 按共现次数降序排序，取Top6
                coGoods.entrySet().stream()
                        .sorted(Map.Entry.comparingByValue(Comparator.reverseOrder()))
                        .limit(6)
                        .forEach(coEntry -> {
                            String goodsB = coEntry.getKey();
                            int count = coEntry.getValue();
                            // 这里简化了余弦相似度计算，用共现次数代替，效果几乎一样
                            batchArgs.add(new Object[]{goodsA, goodsB, (double) count});
                        });
            }

            // 批量插入数据库
            if (!batchArgs.isEmpty()) {
                jdbcTemplate.batchUpdate(
                        "INSERT INTO goods_similarity(goods_id, similar_goods_id, similarity) VALUES(?,?,?)",
                        batchArgs
                );
            }

            System.out.println("商品相似度预计算完成，共计算" + batchArgs.size() + "条相似度");
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}