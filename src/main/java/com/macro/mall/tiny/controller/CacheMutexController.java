package com.macro.mall.tiny.controller;

import com.macro.mall.tiny.common.api.CommonResult;
import com.macro.mall.tiny.service.CacheMutexService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import javax.annotation.Resource;
import java.util.Map;

/**
 * 缓存击穿·互斥重建 + 雪崩随机过期 演示 Controller —— 对应笔记第 12 章
 *
 * <p>覆盖两个高频面试考点：</p>
 * <ul>
 *   <li>GET /cache-mutex/get —— 互斥重建（缓存击穿兜底）</li>
 *   <li>GET /cache-mutex/random-expire —— 随机过期（缓存雪崩规避）</li>
 * </ul>
 *
 * @author feiwei
 * @create: 2026-08-24
 */
@RestController
@RequestMapping("/cache-mutex")
public class CacheMutexController {

    @Resource
    private CacheMutexService cacheMutexService;

    /**
     * 互斥重建：热点 key 过期瞬间，同一时刻只允许 1 个请求查库回填，
     * 其余请求自旋等待，从而把"击穿"兜住。
     *
     * @param key     业务 key（如 product:1）
     * @param missVal 缓存的真实值（演示直接传入，模拟查库结果）
     * @param lockMs  重建锁持有时间 ms
     * @param expires 缓存基础过期秒数（内部加随机抖动）
     */
    @GetMapping("/get")
    public CommonResult<Map<String, Object>> get(@RequestParam(defaultValue = "product:1") String key,
                                                 @RequestParam(defaultValue = "商品A-演示值") String missVal,
                                                 @RequestParam(defaultValue = "3000") long lockMs,
                                                 @RequestParam(defaultValue = "3600") long expires) {
        return CommonResult.success(cacheMutexService.getWithMutex(key, missVal, lockMs, expires));
    }

    /**
     * 随机过期：给 key 加"基础 TTL + 随机抖动"，摊开大量 key 的过期时间 → 防雪崩。
     *
     * @param key       业务 key
     * @param value     缓存值
     * @param baseTtl   基础过期秒数
     * @param jitterSec 随机抖动秒数上限
     */
    @GetMapping("/random-expire")
    public CommonResult<Map<String, Object>> randomExpire(@RequestParam(defaultValue = "goods:100") String key,
                                                          @RequestParam(defaultValue = "商品B") String value,
                                                          @RequestParam(defaultValue = "3600") long baseTtl,
                                                          @RequestParam(defaultValue = "600") long jitterSec) {
        return CommonResult.success(cacheMutexService.randomExpire(key, value, baseTtl, jitterSec));
    }
}
