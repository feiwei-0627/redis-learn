package com.macro.mall.tiny.controller;

import com.macro.mall.tiny.common.api.CommonResult;
import com.macro.mall.tiny.service.CacheProtectService;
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
 * @description: 缓存三大问题（穿透/击穿/雪崩）防护测试接口
 * @author: feiwei
 * @create: 2026-08-21
 **/
@Controller
@Api(tags = "CacheProtectController")
@RequestMapping("/cache/protect")
public class CacheProtectController {

    @Resource
    private CacheProtectService cacheProtectService;

    @ApiOperation("防穿透：通过布隆过滤器查询商品（不存在直接拦截）")
    @RequestMapping(value = "/bloom", method = RequestMethod.GET)
    @ResponseBody
    public CommonResult<Map<String, Object>> queryWithBloom(@RequestParam Long productId) {
        return CommonResult.success(cacheProtectService.getProductWithBloom(productId));
    }

    @ApiOperation("防击穿：互斥锁重建缓存查询商品")
    @RequestMapping(value = "/product", method = RequestMethod.GET)
    @ResponseBody
    public CommonResult<Map<String, Object>> getProduct(@RequestParam Long productId) {
        return CommonResult.success(cacheProtectService.getProduct(productId));
    }

    @ApiOperation("防雪崩：批量预热缓存（TTL加随机扰动，错开过期）")
    @RequestMapping(value = "/preheat", method = RequestMethod.GET)
    @ResponseBody
    public CommonResult<String> preheat(
            @RequestParam(defaultValue = "100") Integer count,
            @RequestParam(defaultValue = "300") Long baseTtl,
            @RequestParam(defaultValue = "300") Long jitter) {
        return CommonResult.success(cacheProtectService.batchPreheat(count, baseTtl, jitter));
    }

    @ApiOperation("测试辅助：清空单个商品缓存（模拟过期，观察击穿防护）")
    @RequestMapping(value = "/clear", method = RequestMethod.GET)
    @ResponseBody
    public CommonResult<String> clear(@RequestParam Long productId) {
        return CommonResult.success(cacheProtectService.clearProductCache(productId));
    }
}
