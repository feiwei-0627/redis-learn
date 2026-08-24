package com.macro.mall.tiny.controller;

import com.macro.mall.tiny.common.api.CommonResult;
import com.macro.mall.tiny.service.MultiLevelCacheService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import javax.annotation.Resource;
import java.util.Map;

/**
 * 多级缓存整体方案 演示 Controller —— 对应笔记第 13 章
 *
 * <p>端点：</p>
 * <ul>
 *   <li>GET /multi-cache/get?key=p:1 —— 三级回源读取（Caffeine→Redis→DB）</li>
 *   <li>GET /multi-cache/update?key=…&amp;name=…&amp;price=… —— 写(Cache-Aside 删两层缓存)</li>
 *   <li>GET /multi-cache/stats —— 每层命中统计</li>
 *   <li>GET /multi-cache/disable-local?disabled=true —— 模拟本地缓存降级</li>
 * </ul>
 *
 * @author feiwei
 * @create: 2026-08-24
 */
@RestController
@RequestMapping("/multi-cache")
public class MultiLevelCacheController {

    @Resource
    private MultiLevelCacheService multiLevelCacheService;

    /** 读取：L1 Caffeine → L2 Redis → L3 DB 三级回源 */
    @GetMapping("/get")
    public CommonResult<Map<String, Object>> get(@RequestParam(defaultValue = "p:1") String key) {
        return CommonResult.success(multiLevelCacheService.get(key));
    }

    /** 写：更新 DB + 删除两层缓存（Cache-Aside 旁路更新） */
    @GetMapping("/update")
    public CommonResult<Map<String, Object>> update(@RequestParam String key,
                                                    @RequestParam(defaultValue = "新版商品") String name,
                                                    @RequestParam(defaultValue = "199.0") double price) {
        return CommonResult.success(multiLevelCacheService.update(key, name, price));
    }

    /** 每层命中统计 */
    @GetMapping("/stats")
    public CommonResult<Map<String, Object>> stats() {
        return CommonResult.success(multiLevelCacheService.stats());
    }

    /** 模拟本地缓存降级（禁用/恢复） */
    @GetMapping("/disable-local")
    public CommonResult<Map<String, Object>> disableLocal(@RequestParam(defaultValue = "true") boolean disabled) {
        return CommonResult.success(multiLevelCacheService.disableLocal(disabled));
    }
}
