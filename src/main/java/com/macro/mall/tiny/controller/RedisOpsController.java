package com.macro.mall.tiny.controller;

import com.macro.mall.tiny.common.api.CommonResult;
import com.macro.mall.tiny.service.RedisOpsService;
import org.springframework.web.bind.annotation.*;

import javax.annotation.Resource;
import java.util.List;
import java.util.Map;

/**
 * Redis 运维排查实战演示 Controller
 *
 * <p>对应笔记第 10 章。线上 Redis 出问题怎么排查：慢查询、SCAN、内存、大 key。</p>
 *
 * @author feiwei
 * @create: 2026-08-23
 */
@RestController
@RequestMapping("/redis-ops")
public class RedisOpsController {

    @Resource
    private RedisOpsService redisOpsService;

    /** 1. INFO 关键指标（内存/命中率/碎片率/版本/连接） */
    @GetMapping("/info")
    public CommonResult<Map<String, String>> info() {
        return CommonResult.success(redisOpsService.infoStats());
    }

    /** 2. 慢查询日志 */
    @GetMapping("/slowlog")
    public CommonResult<List<Map<String, Object>>> slowlog(@RequestParam(defaultValue = "20") long count) {
        return CommonResult.success(redisOpsService.slowlog(count));
    }

    /** 3. SCAN 遍历 key（安全，不阻塞） */
    @GetMapping("/keys")
    public CommonResult<List<String>> keys(@RequestParam(defaultValue = "*") String pattern,
                                           @RequestParam(defaultValue = "1000") long limit) {
        return CommonResult.success(redisOpsService.scanKeys(pattern, limit));
    }

    /** 4. 查单 key 内存占用（找大 key） */
    @GetMapping("/memory")
    public CommonResult<Map<String, Object>> memory(@RequestParam String key) {
        return CommonResult.success(redisOpsService.memoryUsage(key));
    }

    /** 5. 故意造一个大 key 演示（可用 SLOWLOG 抓到它变慢） */
    @PostMapping("/demo-bigkey")
    public CommonResult<Map<String, Object>> demoBigKey(@RequestParam(defaultValue = "demo:bigset") String key,
                                                        @RequestParam(defaultValue = "50000") int count) {
        return CommonResult.success(redisOpsService.demoBigKey(key, count));
    }
}
