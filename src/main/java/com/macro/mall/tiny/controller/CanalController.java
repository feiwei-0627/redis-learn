package com.macro.mall.tiny.controller;

import com.macro.mall.tiny.common.api.CommonResult;
import com.macro.mall.tiny.service.CanalClientService;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Canal 演示 Controller
 * <p>展示 canal（MySQL binlog 订阅）如何配合 Redis 缓存做到最终一致。</p>
 *
 * @author feiwei
 * @create: 2026-08-23
 */
@RestController
@RequestMapping("/canal")
public class CanalController {

    // 用 ObjectProvider 可选注入：canal.enabled=true 时有 bean，false 时也不报错
    private final ObjectProvider<CanalClientService> canalClientProvider;

    public CanalController(ObjectProvider<CanalClientService> canalClientProvider) {
        this.canalClientProvider = canalClientProvider;
    }

    /**
     * 查看 canal 监听状态
     */
    @GetMapping("/status")
    public CommonResult<String> status() {
        // canal 服务默认关闭（canal.enabled=false），仅作演示端点
        String status = "canal.enabled 配置：应用启动参数决定。\n"
                + "若 canal.enabled=true 且 canal server 已启动，本服务会后台监听 MySQL binlog，\n"
                + "当 mall.pms_brand 表发生 update/delete 时自动删除对应 Redis 缓存。\n"
                + "请看控制台日志 [Canal] 前缀的输出。";
        return CommonResult.success(status);
    }
}
