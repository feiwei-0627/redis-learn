package com.macro.mall.tiny.service;

import com.alibaba.otter.canal.client.CanalConnector;
import com.alibaba.otter.canal.client.CanalConnectors;
import com.alibaba.otter.canal.protocol.CanalEntry;
import com.alibaba.otter.canal.protocol.Message;
import com.alibaba.otter.canal.protocol.exception.CanalClientException;
import com.macro.mall.tiny.config.CanalProperties;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import javax.annotation.Resource;
import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

/**
 * Canal 客户端监听服务 —— 生产级缓存最终一致（binlog 订阅删缓存）
 *
 * <p><b>解决什么问题</b>：延迟双删依赖代码里手动删缓存，但如果别的服务/后台任务也改了 DB，
 * 那些代码不一定走删缓存逻辑，缓存就会和新 DB 不一致。canal 从"数据库 binlog"层面
 * 感知一切真实的数据变更（不管谁改的），从而保证一致性。</p>
 *
 * <p><b>工作原理</b>：</p>
 * <ol>
 *   <li>canal server 伪装成 MySQL 从库，订阅主库 binlog</li>
 *   <li>本服务连上 canal server，持续拉取 binlog 变更事件</li>
 *   <li>解析出 库.表 + 操作类型(insert/update/delete) + 主键</li>
 *   <li>根据表名规则，删除对应的 Redis 缓存 key</li>
 * </ol>
 *
 * <p><b>启用</b>：application.yml 里配置 canal.enabled=true 才会启动（默认关闭，避免无 canal 时启动报错）</p>
 *
 * @author feiwei
 * @create: 2026-08-23
 */
@Service
@ConditionalOnProperty(name = "canal.enabled", havingValue = "true")
public class CanalClientService {

    private static final Logger log = LoggerFactory.getLogger(CanalClientService.class);

    @Resource
    private CanalProperties canalProperties;

    @Resource
    private StringRedisTemplate stringRedisTemplate;

    private CanalConnector connector;
    private ExecutorService executor;
    private volatile boolean running = false;

    @PostConstruct
    public void init() {
        // 用单线程池跑 canal 阻塞拉取
        executor = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "canal-client");
            t.setDaemon(true);
            return t;
        });
        executor.submit(this::listen);
        log.info("[Canal] 监听服务已提交，连接 {}:{} destination={}", canalProperties.getHost(), canalProperties.getPort(), canalProperties.getDestination());
    }

    /** 后台持续监听 binlog 变更 */
    private void listen() {
        running = true;
        try {
            connector = CanalConnectors.newSingleConnector(
                    new InetSocketAddress(canalProperties.getHost(), canalProperties.getPort()),
                    canalProperties.getDestination(),
                    canalProperties.getUsername(),
                    canalProperties.getPassword());
            connector.connect();
            // 订阅：canal 会自动根据 instance 配置订阅，这里再显式指定一次
            connector.subscribe(canalProperties.getSubscribe());
            // 回滚到上次消费位置（或从当前开始）
            connector.rollback();

            log.info("[Canal] 连接成功，订阅: {}", canalProperties.getSubscribe());

            while (running) {
                try {
                    // 阻塞拉取消息，5 秒超时（无新数据就返回空）
                    Message message = connector.getWithoutAck(100);
                    long batchId = message.getId();
                    int size = message.getEntries().size();
                    if (batchId == -1 || size == 0) {
                        // 无数据，稍等继续
                        Thread.sleep(100);
                        continue;
                    }
                    // 处理这一批变更
                    processEntries(message.getEntries());
                    // 确认消费成功（ack），canal 才会推进位点
                    connector.ack(batchId);
                } catch (Exception e) {
                    log.warn("[Canal] 处理异常: {}", e.getMessage());
                    // 出错时回滚这批，下次重试
                    try { connector.rollback(); } catch (Exception ignore) {}
                }
            }
        } catch (CanalClientException e) {
            log.error("[Canal] 连接失败（请确认 canal server 已启动）: {}", e.getMessage());
        } catch (Exception e) {
            log.error("[Canal] 监听异常退出: {}", e.getMessage());
        } finally {
            running = false;
            try { if (connector != null) connector.disconnect(); } catch (Exception ignore) {}
        }
    }

    /** 解析一批 binlog 变更，按表名删除对应 Redis 缓存 */
    private void processEntries(List<CanalEntry.Entry> entries) {
        for (CanalEntry.Entry entry : entries) {
            // 只处理真正的数据变更行（ROWDATA），忽略事务开始/结束等
            if (entry.getEntryType() != CanalEntry.EntryType.ROWDATA) {
                continue;
            }
            CanalEntry.RowChange rowChange;
            try {
                rowChange = CanalEntry.RowChange.parseFrom(entry.getStoreValue());
            } catch (Exception e) {
                log.warn("[Canal] 解析 RowChange 失败: {}", e.getMessage());
                continue;
            }

            CanalEntry.EventType eventType = rowChange.getEventType();
            String tableName = entry.getHeader().getTableName();
            String schemaName = entry.getHeader().getSchemaName();

            // 删除操作需要主键（id）；insert/update 可不管或删缓存
            for (CanalEntry.RowData rowData : rowChange.getRowDatasList()) {
                // 变更新值（delete 时 before 里有旧数据）
                List<CanalEntry.Column> columns;
                if (eventType == CanalEntry.EventType.DELETE) {
                    columns = rowData.getBeforeColumnsList();
                } else {
                    columns = rowData.getAfterColumnsList();
                }
                String id = extractId(columns);
                if (id == null) {
                    continue;
                }
                // 根据表名 + 业务前缀，删除对应缓存
                deleteCacheByTable(schemaName, tableName, eventType, id);
            }
        }
    }

    /** 从列里取主键 id 的值 */
    private String extractId(List<CanalEntry.Column> columns) {
        for (CanalEntry.Column column : columns) {
            // 列名 id 且是主键/正常列，取它的值
            if (column.getName().equalsIgnoreCase("id") && column.getIsKey()) {
                return column.getValue();
            }
        }
        // 部分表可能没有叫 id 的主键列，兜底按第一条主键列
        for (CanalEntry.Column column : columns) {
            if (column.getIsKey()) {
                return column.getValue();
            }
        }
        return null;
    }

    /**
     * 根据表删除对应 Redis 缓存。
     * 这里演示 pms_brand → 商品缓存一致性（可扩展成你自己的表→key 映射规则）
     */
    private void deleteCacheByTable(String schemaName, String tableName, CanalEntry.EventType eventType, String id) {
        // 规则：监听 mall.pms_brand 表，更新/删除时删掉商品品牌缓存
        if (tableName.equalsIgnoreCase("pms_brand")) {
            // 你项目里的品牌缓存 key（来自 RedisService/缓存一致性演示）
            String cacheKey = "consistency:product:" + id + ":brand";
            // 兼容多种可能用到的 key
            stringRedisTemplate.delete("consistency:product:" + id);
            stringRedisTemplate.delete(cacheKey);
            log.info("[Canal] 表 {}.{} 发生 {}，已删除缓存 key={}（id={}）",
                    schemaName, tableName, eventType, cacheKey, id);
        } else {
            log.debug("[Canal] 表 {}.{} 发生 {}（未配置删缓存规则，忽略）", schemaName, tableName, eventType);
        }
    }

    @PreDestroy
    public void destroy() {
        running = false;
        if (executor != null) {
            executor.shutdownNow();
        }
        try {
            if (connector != null) connector.disconnect();
        } catch (Exception ignore) {}
        log.info("[Canal] 已停止");
    }
}
