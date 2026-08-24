package com.macro.mall.tiny.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.stereotype.Component;

/**
 * Canal 连接配置
 *
 * <p>canal 扮演 MySQL 的从库，伪装 slave 去读主库 binlog，
 * 然后把 binlog 里的数据变更推给我们。这样我们不需要修改业务代码，
 * 就能感知到"某张表某行被更新/删除"，从而主动删掉对应 Redis 缓存。</p>
 *
 * <p>配置项：</p>
 * <ul>
 *   <li>host/port            canal server 地址（canal 部署在哪个端口）</li>
 *   <li>destination          canal instance 名称（默认 example）</li>
 *   <li>username/password    canal 里配置的账号（注意：不是 MySQL 账号，是 canal 内部账号）</li>
 * </ul>
 *
 * @author feiwei
 * @create: 2026-08-23
 */
@Component
@ConfigurationProperties(prefix = "canal")
public class CanalProperties {

    /** canal server 地址 */
    private String host = "127.0.0.1";
    /** canal server 端口 */
    private int port = 11111;
    /** canal instance 名称 */
    private String destination = "example";
    /** canal 账号（默认 canal/canal） */
    private String username = "canal";
    private String password = "canal";
    /** 需要监听的表（如 mall.pms_brand），多个逗号分隔；留空监听从库所有 */
    private String subscribe = "mall.pms_brand";

    // ===== getter / setter =====

    public String getHost() { return host; }
    public void setHost(String host) { this.host = host; }
    public int getPort() { return port; }
    public void setPort(int port) { this.port = port; }
    public String getDestination() { return destination; }
    public void setDestination(String destination) { this.destination = destination; }
    public String getUsername() { return username; }
    public void setUsername(String username) { this.username = username; }
    public String getPassword() { return password; }
    public void setPassword(String password) { this.password = password; }
    public String getSubscribe() { return subscribe; }
    public void setSubscribe(String subscribe) { this.subscribe = subscribe; }
}
