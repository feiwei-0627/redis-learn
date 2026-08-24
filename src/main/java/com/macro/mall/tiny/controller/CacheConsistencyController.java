package com.macro.mall.tiny.controller;

import com.macro.mall.tiny.common.api.CommonResult;
import com.macro.mall.tiny.service.CacheConsistencyService;
import com.macro.mall.tiny.service.RedisConfigService;
import io.swagger.annotations.Api;
import io.swagger.annotations.ApiOperation;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;

import javax.annotation.Resource;
import java.util.Map;

/**
 * @program: mall-learning
 * @description: 缓存一致性 + Redis持久化/淘汰 演示测试接口
 * @author: feiwei
 * @create: 2026-08-21
 **/
@Controller
@Api(tags = "CacheConsistencyController")
@RequestMapping("/cache/consistency")
public class CacheConsistencyController {

    @Resource
    private CacheConsistencyService cacheConsistencyService;
    @Resource
    private RedisConfigService redisConfigService;

    // ==================== 缓存一致性 ====================

    @ApiOperation("读商品（Cache Aside 读路径）")
    @RequestMapping(value = "/get", method = RequestMethod.GET)
    @ResponseBody
    public CommonResult<Map<String, Object>> get(@RequestParam Long productId) {
        return CommonResult.success(cacheConsistencyService.getProduct(productId));
    }

    @ApiOperation("简单更新：先更新DB再删缓存")
    @RequestMapping(value = "/update", method = RequestMethod.GET)
    @ResponseBody
    public CommonResult<String> update(@RequestParam Long productId, @RequestParam String name) {
        return CommonResult.success(cacheConsistencyService.updateProductSimple(productId, name));
    }

    @ApiOperation("延迟双删更新")
    @RequestMapping(value = "/update/doubleDelete", method = RequestMethod.GET)
    @ResponseBody
    public CommonResult<String> updateDoubleDelete(@RequestParam Long productId, @RequestParam String name) {
        return CommonResult.success(cacheConsistencyService.updateProductWithDoubleDelete(productId, name));
    }

    @ApiOperation("加锁更新（强一致）")
    @RequestMapping(value = "/update/lock", method = RequestMethod.GET)
    @ResponseBody
    public CommonResult<String> updateLock(@RequestParam Long productId, @RequestParam String name) {
        return CommonResult.success(cacheConsistencyService.updateProductWithLock(productId, name));
    }

    // ==================== Redis 持久化 / 淘汰 ====================

    @ApiOperation("查询Redis持久化/淘汰等运行配置")
    @RequestMapping(value = "/redis/status", method = RequestMethod.GET)
    @ResponseBody
    public CommonResult<Map<String, String>> redisStatus() {
        return CommonResult.success(redisConfigService.status());
    }

    @ApiOperation("动态设置内存淘汰策略")
    @RequestMapping(value = "/redis/policy", method = RequestMethod.GET)
    @ResponseBody
    public CommonResult<String> setPolicy(@RequestParam String policy) {
        return CommonResult.success(redisConfigService.setPolicy(policy));
    }
}
