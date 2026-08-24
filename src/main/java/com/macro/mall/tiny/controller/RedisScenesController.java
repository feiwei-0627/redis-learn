package com.macro.mall.tiny.controller;

import com.macro.mall.tiny.common.api.CommonResult;
import com.macro.mall.tiny.service.RedisScenesService;
import org.springframework.web.bind.annotation.*;

import javax.annotation.Resource;
import java.util.Map;

/**
 * Redis 高级应用场景演示 Controller —— 对应笔记第 11 章
 *
 * <p>覆盖 5 个生产级场景：令牌桶限流、分布式ID、排行榜、延迟队列、布隆过滤器。</p>
 *
 * @author feiwei
 * @create: 2026-08-23
 */
@RestController
@RequestMapping("/redis-scenes")
public class RedisScenesController {

    @Resource
    private RedisScenesService redisScenesService;

    /** 场景1：令牌桶限流（接口防刷） */
    @GetMapping("/rate-limit")
    public CommonResult<Map<String, Object>> rateLimit(@RequestParam(defaultValue = "user-1001") String key,
                                                       @RequestParam(defaultValue = "5") long rate,
                                                       @RequestParam(defaultValue = "20") int times) {
        return CommonResult.success(redisScenesService.rateLimit(key, rate, times));
    }

    /** 场景2：分布式ID（自增） */
    @GetMapping("/next-id")
    public CommonResult<Map<String, Object>> nextId(@RequestParam(defaultValue = "order") String bizKey,
                                                    @RequestParam(defaultValue = "1") long step) {
        return CommonResult.success(redisScenesService.nextId(bizKey, step));
    }

    /** 场景3：排行榜（ZSet） */
    @GetMapping("/ranking")
    public CommonResult<Map<String, Object>> ranking(@RequestParam(defaultValue = "hot-goods") String key,
                                                     @RequestParam String action,
                                                     @RequestParam(defaultValue = "") String member,
                                                     @RequestParam(defaultValue = "10") long score,
                                                     @RequestParam(defaultValue = "10") long topN) {
        return CommonResult.success(redisScenesService.ranking(key, action, member, score, topN));
    }

    /** 场景4a：投递延迟消息 */
    @GetMapping("/delay/send")
    public CommonResult<Map<String, Object>> sendDelay(@RequestParam String bizId,
                                                       @RequestParam(defaultValue = "5000") long delayMs) {
        return CommonResult.success(redisScenesService.sendDelay(bizId, delayMs));
    }

    /** 场景4b：消费延迟消息 */
    @GetMapping("/delay/consume")
    public CommonResult<Map<String, Object>> consumeDelay() {
        return CommonResult.success(redisScenesService.consumeDelay());
    }

    /** 场景5：布隆过滤器 */
    @GetMapping("/bloom")
    public CommonResult<Map<String, Object>> bloom(@RequestParam String action,
                                                   @RequestParam(defaultValue = "") String value,
                                                   @RequestParam(defaultValue = "10000") int expectedInsertions) {
        return CommonResult.success(redisScenesService.bloomFilter(action, value, expectedInsertions));
    }
}
