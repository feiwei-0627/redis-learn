# Redis 学习项目 · 进阶补充笔记

> Java 后端 · 四年经验定位 · 生产级 Redis 方案要点
> 作者: feiwei · 2026-08-22

本笔记对应本次对 mall-tiny-redis 项目的补充，每节都标注了**对应代码位置**和**面试怎么讲**。

---

## 目录

1. [Lua 脚本原子扣库存](#1-lua-脚本原子扣库存)
2. [手写 LRU 缓存](#2-手写-lru-缓存)
3. [异步延迟双删](#3-异步延迟双删)
4. [Redis 高可用：主从 / 哨兵 / 集群](#4-redis-高可用主从--哨兵--集群)
5. [持久化选型：RDB vs AOF（含真实踩坑）](#5-持久化选型rdb-vs-aof含真实踩坑)
6. [缓存一致性全景](#6-缓存一致性全景)
7. [缓存三大问题 + Caffeine 二级缓存](#7-缓存三大问题--caffeine-二级缓存)
8. [Canal 集成完整步骤（MySQL binlog → 删 Redis 缓存）](#8-canal-集成完整步骤mysql-binlog--删-redis-缓存)
9. [Redis 实战高频面试题库（自测）](#9-redis-实战高频面试题库自测)
10. [Redis 运维排查实战（慢查询/内存/大key）](#10-redis-运维排查实战慢查询内存大key)
11. [Redis 高级应用场景（限流/排行/延迟队列/分布式ID/布隆）](#11-redis-高级应用场景限流排行延迟队列分布式id布隆)
12. [缓存击穿·互斥重建 + 雪崩随机过期](#12-缓存击穿互斥重建--雪崩随机过期)
13. [多级缓存整体方案（本地Caffeine + Redis + DB）](#13-多级缓存整体方案本地caffeine--redis--db)

---

## 1. Lua 脚本原子扣库存

### 对应代码
- 脚本: `src/main/resources/lua/seckill_deduct.lua`
- 调用: `SecKillService.seckillByLua(userId, goodsId)`

### 为什么要用 Lua
非 Lua 方案（如 Redisson 锁）需要两步：`判断库存` → `扣减库存`，两步之间可能有其他线程插进来（竞态），所以要用分布式锁串行化。

而 **Lua 脚本把「限购校验 + 库存判断 + 扣减」合并成 Redis 服务端的一次原子操作**：
- Redis 执行 Lua **整个过程不会被其他命令打断**（单线程模型 + EVAL 原子性）
- 无需加锁，**性能更高、无锁竞争**

### 脚本逻辑（返回值）
```
KEYS[1] = 库存key
KEYS[2] = 用户限购key
ARGV[1] = 限购上限
ARGV[2] = 限购标记过期秒数

返回 1  = 扣减成功
返回 0  = 用户已限购
返回 -1 = 库存不足
```

### 面试怎么讲
> "秒杀场景我用 Redis + Lua 脚本保证库存扣减的原子性。相比纯 Redisson 锁方案，Lua 把判断和扣减合并成一次命令，服务端原子执行，避免竞态且没有锁的开销，吞吐更高。库存预扣、用户限购也都用 Redis 原子操作实现，扣减成功后再发 Kafka 消息异步下单，做最终一致性。"

### 延伸追问准备
- **Q: 扣库存成功但 Kafka 发送失败怎么办？** → 补偿/重试机制、本地消息表 + 定时任务兜底
- **Q: 为什么 Redis 单线程还能很快？** → 纯内存 + IO 多路复用（epoll）+ 避免上下文切换；Lua 不打断就是因为它符合"单命令原子"语义

---

## 2. 手写 LRU 缓存

### 对应代码
`src/main/java/com/macro/mall/tiny/util/LRUCache.java`（HashMap + 双向链表）

### 数据结构与复杂度
| 结构 | 作用 | 复杂度 |
|------|------|--------|
| HashMap | key → 节点 的定位 | O(1) find |
| 双向链表 | 维护访问顺序（头=最新，尾=最久） | O(1) 增删移动 |

- **get(key)**: 命中 → 移动到头部，O(1)
- **put(key, value)**: 存在 → 更新并移头部；不存在 → 插头部，超容量淘汰尾部，O(1)
- 淘汰的是**最久没被访问**的节点（尾部）

### 为什么双向链表而不是数组
数组删除/移动中间元素是 O(n)，链表是 O(1)。JDK 的 `LinkedHashMap` 本质就是这个，覆写 `removeEldestEntry` 即可。

### 面试怎么讲
> "我手写过 LRU，用 HashMap 存 key 到节点的映射实现 O(1) 查找，双向链表维护访问顺序。命中就把节点移到链表头表示最近用过，容量满了淘汰链表尾。生产里可用 ConcurrentHashMap 加锁，或直接用 Caffeine / Redis 的淘汰策略。"

---

## 3. 异步延迟双删

### 对应代码
`CacheConsistencyService.updateProductWithAsyncDoubleDelete()` + `Config/AsyncConfig.java`

### 同步 vs 异步
- **同步版（原代码）**：`Thread.sleep(500)` 会占住 HTTP 请求线程 500ms，高并发时大量线程被白白挂起，浪费线程池。
- **异步版（新增）**：第二次删除交给 Spring 线程池后台执行（`@Async("redisAsyncExecutor")`），请求立刻返回，不阻塞。线程池满时用 `CallerRunsPolicy` 兜底不丢任务。

### 面试怎么讲
> "延迟双删的第二次删除我改成了异步执行。同步 sleep 会阻塞请求线程，高并发下有性能隐患。我用 `@Async` + 独立线程池，第二次删除延迟后台执行，队列满时用 CallerRunsPolicy 保证不丢。延迟时间要略大于一次'读DB+回填缓存'的时间，一般 300~1000ms。"

### 延伸：还有什么更优方案
- **消息队列延迟消息**（RocketMQ/Kafka 延迟队列）做第二次删除，更解耦、可重试
- **订阅 binlog（阿里 canal）**：监听 DB 变更，推送到 MQ，消费者删缓存——这才是生产级最终一致的标准姿势

---

## 4. Redis 高可用：主从 / 哨兵 / 集群

### 对应代码
- `RedissonConfig.java`：真正生效的构建代码，支持 three 见模式切换（single/sentinel/cluster）
- `application.yml`：`redis.mode` 等实际生效的切换开关 + 各种模式节点配置

### ⚠️ 重点：配置到底加在哪？（你问的问题）
本项目用的是 `org.redisson:redisson`（**不是** `redisson-spring-boot-starter`），所以：
- **yml 里的 `redisson.config` 段不会自动生效** —— 没有 starter 自动装配，RedissonClient 完全由 `RedissonConfig.java` 代码构建
- **真正生效的配置 = RedissonConfig.java 里那几行代码**（`useSingleServer()` 等）
- 因此：只改 yml 是切不过去的，必须改代码或给代码加切换开关

已改造为：`redis.mode` 属性 + `buildSingle/buildSentinel/buildCluster` 三个方法，切模式只需改 yml 的 mode 值，代码自动选对应配置。

### 三种模式对比
| 模式 | 解决什么问题 | 适用场景 | 缺点 |
|------|-------------|---------|------|
| **单机**（当前） | 基本读写 | 学习/开发/低并发 | 单点故障，宕机即服务不可用 |
| **主从复制** | 读写分离、数据备份 | 读多写少 | 主挂了需要人工切换 |
| **哨兵 Sentinel** | 主从自动故障切换 | 需要高可用 | 数据量超过单机上限仍不够 |
| **Cluster 集群** | 分片存储、水平扩容 | 大数据量 + 高并发 | 运维复杂，多 key 操作要小心槽位 |

### 面试怎么讲
> "生产环境 Redis 我会根据量级选：一般业务用哨兵模式保证高可用，主写从读；数据量大、要横向扩展时用 Redis Cluster，按 hash slot 分片。Redisson 里对应的 `useSentinelServers` / `useClusterServers` 配置我都写过注释，方便切换。单机只适合开发或低并发。这和 TiDB 分片思想是一脉相承的。"

### 关键概念要能讲
- **一致性哈希 / hash slot**：Cluster 把 key 用 CRC16 映射到 16384 个槽
- **虚拟节点**：解决数据倾斜
- **脑裂问题**：哨兵集群需要 quorum 多数派选主

---

## 5. 持久化选型：RDB vs AOF（含真实踩坑）

### 对应代码
`RedisConfigService.status()`（可实时查 appendonly / save / maxmemory-policy 等）

### 对比
| 项 | RDB | AOF |
|----|-----|-----|
| 原理 | 定期把内存数据快照落盘 | 每次写命令追加到日志文件 |
| 恢复速度 | 快（二进制快照） | 慢（重放命令） |
| 数据安全性 | 可能丢 1 次快照间隔的数据 | 依 appendfsync，最多丢 1~2 秒 |
| 文件大小 | 小（压缩） | 大（可 AOF 重写压缩） |
| 适合 | 备份、冷备 | 对数据安全要求高的主库 |

### 🔥 真实踩坑（面试谈资）
本次项目实际遇到：**开 appendonly 后，Redis 启动时 AOF 优先级高于 RDB**。
- 现象：删掉 aof、保留带数据的 rdb、先 stop 再 start，数据还是空的。
- 原因：`appendonly yes` 时，只要发现 AOF 文件（哪怕 0 字节），Redis 一律从 AOF 加载，**忽略 RDB**。stop 时还会触发"关前落盘"覆盖 rdb。
- 解决：临时把 `appendonly` 改为 `no`，让 Redis 走纯 RDB 加载，成功恢复数据。

### 面试怎么讲
> "我之前用 Docker 部署 Redis 时踩过一个持久化的坑：开了 AOF 后发现启动时 AOF 优先级高于 RDB，空的 AOF 会把带数据的 RDB 顶掉，导致带数据恢复失败。这让我彻底理解了 RDB 和 AOF 的加载时序和各自定位。生产上我会根据数据安全要求选：既要快恢复又要少丢数据，就用混合持久化（RDB 做基座 + AOF 增量）。"

---

## 6. 缓存一致性全景

### 对应代码
`CacheConsistencyService`（Cache Aside + 延迟双删 + 加锁强一致）

### 三种写顺序
1. **先更新DB，再删缓存**（推荐）：极小概率 DB 更新后、删缓存前有旧请求写回缓存
2. **先删缓存，再更新DB**（不推荐）：删缓存后、更新 DB 前，并发读会把旧值写回，长期不一致
3. **延迟双删**：解决上面竞态，删两次，第二次延迟执行

### 强一致 vs 最终一致
- **强一致**：加分布式锁，把「读-回填」和「写-删」串行化（`updateProductWithLock`）
- **最终一致**：延迟双删 / binlog 订阅（canal）推送删缓存

### 面试怎么讲
> "缓存一致性我按业务要求分层：能接受最终一致，就用 Cache Aside 先更新DB再删缓存，必要时加延迟双删；要求强的数据，用分布式锁串行化读写。生产级做法是订阅 MySQL binlog（canal）推消息删缓存，天然顺序保证。"

---

## 7. 缓存三大问题 + Caffeine 二级缓存

### 对应代码
`CacheProtectService`（穿透/击穿/雪崩）+ `Config/CaffeineConfig.java`

### 三大问题与解法
| 问题 | 现象 | 解法 |
|------|------|------|
| **穿透** | 查不存在的 key，打到 DB | 布隆过滤器拦截 + 缓存空值（短TTL） |
| **击穿** | 热点 key 过期瞬间大量请求到 DB | 互斥锁重建 + double check |
| **雪崩** | 大量 key 同一时刻过期 | TTL 加随机值错开 + 多级缓存 |

### Caffeine 二级缓存（本地缓存）
- 路径：**Caffeine(本地) → Redis → DB**
- 被缓存的数据先查本地(最快)，未命中查 Redis，再未命中查 DB
- **一致性是最大坑**：本地缓存有副本，别的实例改了 Redis/DB，本地这份还是旧的 → 必须主动失效/短 TTL

### 面试怎么讲
> "我用 Caffeine 做一级本地缓存、Redis 做二级，命中路径是 本地→Redis→DB，逐级穿透。本地缓存能极大降低 Redis 压力和网络开销，但它带来数据一致性问题——本地副本不会自动同步，所以我给 Caffeine 设了较短的过期时间（猜你喜欢 1 小时），并配合写操作主动失效。Caffeine 底层用 W-TinyLFU 淘汰算法，命中率和内存控制都比传统 LRU 好。"

---

## 8. Canal 集成完整步骤（MySQL binlog → 删 Redis 缓存）

> 目标：把 canal 集成进 `mall-tiny-redis`，让 MySQL 的 `pms_brand` 表发生增删改时，自动删除对应的 Redis 缓存，做到生产级缓存最终一致。

### 8.1 整体架构

```
MySQL(binlog ROW) ──► canal-server(伪装从库) ──► CanalClientService(应用内) ──► 删 Redis 缓存
```

- **canal-server**：伪装成 MySQL 从库，订阅并 dump 主库 binlog
- **CanalClientService**：项目里加的客户端，连上 canal-server，解析变更事件，按表删 redis key

### 8.2 前置条件：MySQL 开 binlog（必须 ROW 格式）

cnal 依赖 MySQL 的 binlog，必须开启且格式为 **ROW**（才有行级 before/after 数据）。

```sql
-- 检查当前状态（docker MySQL 5.7）
SHOW VARIABLES WHERE Variable_name IN ('binlog_format','server_id','log_bin');
-- 期望：binlog_format=ROW, log_bin=ON, server_id=1
```

如果没开，需改配置后重启。Docker 方式挂载 `my.cnf` 加：

```ini
[mysqld]
log-bin=mysql-bin
binlog-format=ROW
server-id=1
```

### 8.3 建 canal 账号（伪装从库的权限）

canal-server 要能以从库身份拉 binlog，需要一个专门账号：

```sql
CREATE USER 'canal'@'%' IDENTIFIED BY 'canal';
GRANT SELECT, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'canal'@'%';
FLUSH PRIVILEGES;
```

### 8.4 启动 canal-server（Docker）

```bash
# 1. 拉镜像（国内网络可直接用现有 daocloud 镜像源）
docker pull canal/canal-server:latest

# 2. 创建配置目录，从镜像导出默认配置
mkdir -p ~/canal-conf/conf/canal.properties ~/canal-conf/conf/example
# 配置路径：/home/admin/canal-server/conf/canal.properties 和 .../conf/example/instance.properties

# 3. 关键：master.address 要指向能到 MySQL 的地址
#    Docker Desktop 下用 host.docker.internal 指宿主机，再经映射到 MySQL 容器
#    instance.properties 里：
#    canal.instance.master.address=host.docker.internal:3306
#    canal.instance.dbUsername=canal / canal.instance.dbPassword=canal

# 4. 启动（⚠️ -e 必须在镜像名【之前】！）
docker run -d --name canal \
  -v ~/canal-conf/conf/canal.properties:/home/admin/canal-server/conf/canal.properties \
  -v ~/canal-conf/conf/example:/home/admin/canal-server/conf/example \
  -e canal.instance.master.address=host.docker.internal:3306 \
  -e canal.instance.dbUsername=canal \
  -e canal.instance.dbPassword=canal \
  -p 11111:11111 \
  canal/canal-server

# 验证：看日志 "find start position successfully ... the next step is binlog dump"
docker logs canal
```

> ⚠️ 常见坑：`docker run ... 镜像名 -e xxx` 把 `-e` 放镜像后，会变成容器的启动参数导致 `exec: -e: invalid option`。`-e`、`-v`、`-p` 必须都在镜像名之前。

### 8.5 项目里加的代码

| 文件 | 作用 |
|------|------|
| `config/CanalProperties.java` | `@ConfigurationProperties(prefix="canal")` 读取连接配置 |
| `service/CanalClientService.java` | canal 客户端，后台线程连 canal-server，解析 binlog 变更，删 Redis 缓存；`@ConditionalOnProperty(canal.enabled=true)` |
| `controller/CanalController.java` | 演示端点 `/canal/status` |
| `pom.xml` | 加 `canal.client` + `canal.protocol` 1.1.6 |
| `application.yml` | `canal.*` 配置项（host/port/destination/username/password/subscribe） |

`CanalClientService` 核心逻辑：

```java
// 单线程池拉 canal 阻塞消息
executor.submit(() -> {
    connector = CanalConnectors.newSingleConnector(
            new InetSocketAddress(host, port), destination, username, password);
    connector.connect();
    connector.subscribe(subscribe);   // 例：mall.pms_brand
    connector.rollback();
    while (running) {
        Message msg = connector.getWithoutAck(100);   // 阻塞拉取
        processEntries(msg.getEntries());              // 解析并删缓存
        connector.ack(batchId);                        // 确认消费，推进位点
    }
});
```

### 8.6 应用配置 & 启动

```yaml
# application.yml —— canal 段必须在【顶层】（和 server/spring/redis 平级）
canal:
  enabled: true          # true 才启动 CanalClientService
  host: 127.0.0.1        # 应用连 canal-server 的地址
  port: 11111
  destination: example
  username: canal
  password: canal
  subscribe: mall.pms_brand
```

启动：`mvn spring-boot:run`（或 IDEA 运行）。

### 8.7 验证链路（实测步骤）

```bash
# 1. 预置一个“脏缓存”
redis-cli SET "consistency:product:61:brand" "旧缓存-DIRTY"

# 2. 往 MySQL 表里插/改一条数据
INSERT INTO mall.pms_brand (name, first_letter, sort) VALUES ('test','T',61);

# 3. 看应用日志是否捕获 [Canal] 并删除缓存
#    [Canal] 表 mall.pms_brand 发生 INSERT，已删除缓存 key=consistency:product:61:brand（id=61）

# 4. 确认缓存已被删（返回 nil 就是删成功）
redis-cli GET "consistency:product:61:brand"
```

### 8.8 🔥 踩坑记录（面试谈资）

**坑 1：`canal:` 段放进了 `spring:` 下面（配置层级错误）**
- 把 `canal:` 写在 `spring:` 下 → 实际配置变成 `spring.canal.enabled`
- 但代码读的是顶层 `canal.enabled`（`@ConditionalOnProperty` 和 `@ConfigurationProperties` 都读顶层）
- 结果：enabled 永远读不到，bean 不创建，应用启动失败（即使 enabled=true）
- 解决：`canal:` 段移到**顶层**，与 `server/spring/redis` 平级

**坑 2：`CanalController` 用 `@Resource` 强制注入被条件控制的 bean**
- `CanalClientService` 带 `@ConditionalOnProperty(canal.enabled=true)`
- 但 `CanalController` 用 `@Resource` 无条件注入它 → `canal.enabled=false` 时 bean 不存在 → 整个应用启动崩溃
- 解决：改成 `ObjectProvider<CanalClientService>` 可选注入（bean 在才有，不在不崩），enabled 开关双向都能正常启动

```java
// 修复前：报错 "No qualifying bean of type CanalClientService"
@Resource private CanalClientService canalClientService;

// 修复后：可选注入
private final ObjectProvider<CanalClientService> canalClientProvider;
public CanalController(ObjectProvider<CanalClientService> canalClientProvider) {
    this.canalClientProvider = canalClientProvider;
}
```

**坑 3：`docker run` 的 `-e` 放错位置**
- 见 9.4 的提示，`-e` 必须在镜像名之前，否则变成容器启动参数报 `exec: -e: invalid option`。

### 8.9 面试怎么讲

> “缓存最终一致我用 canal 订阅 MySQL binlog。canal 伪装成从库读 binlog，不管业务代码改库还是后台任务改库都能被感知，解析出变更后主动删 Redis 缓存。它比延迟双删更可靠——延迟双删只覆盖走业务代码的删缓存路径，而 canal 是数据库层面的兜底。数据量大时可以 canal → Kafka → 消费者解耦。”

---

## 9. Redis 实战高频面试题库（自测）

能流畅回答这些问题，说明你真懂了，而不是背题：

---

### 1. Redis 为什么快？（单线程 + 内存 + IO 多路复用）

**三个层面：**

1. **纯内存操作**：数据都在内存，读写是微秒级，没有磁盘 IO。
2. **单线程 + IO 多路复用**：一条命令执行时不会被别的命令打断，避免了多线程的上下文切换和锁竞争；用 `epoll`（linux）/`kqueue`（mac）监控大量 socket，谁有数据就处理谁，IO 不阻塞命令执行。
3. **高效数据结构**：SDS 避免 O(n) 字符串拼接、跳表 O(logN) 有序、压缩列表连续内存省空间。

> ⚠️ 常被追问：**为什么单线程还快？** 因为 Redis 的瓶颈是网络 IO 和内存，不是 CPU。单线程避免了锁和上下文切换的开销；真正耗时的是网络收发 + 命令执行，IO 用多路复用解决，命令执行本身很快（内存微秒级）。注意：Redis 6.0 后**网络 IO 已经多线程**了，但**命令执行仍是单线程**（保证原子性）。

---

### 2. 缓存穿透、击穿、雪崩的区别和各自解法？

| 现象 | 定义 | 解法 |
|------|------|------|
| **穿透** | 查一个**根本不存在的 key**，每次打穿缓存查 DB | ① 布隆过滤器（项目里 `CacheProtect` 已做，预加载商品 id）② 空值缓存（null 也缓存短 TTL） |
| **击穿** | 一个**热点 key 突然过期**，大量请求同时打到 DB | ① 互斥锁/分布式锁重建 ② 逻辑过期不删只更新 ③ 永不过期+后台刷新 |
| **雪崩** | **大量 key 同时过期**（或 Redis 宕机），请求全打到 DB | ① 过期时间加**随机值**分散 ② 集群/主从高可用 ③ 限流降级熔断 |

> 项目里 `Caffeine` 本地缓存 + Redis 双缓存，能天然挡住一部分穿透/击穿；`CacheProtect` 布隆过滤器挡穿透。

---

### 3. 缓存和 DB 一致性怎么保证？延迟双删为什么删两次？

**主流方案：Cache Aside + 延迟双删**
```
更新DB → 删缓存 → 睡一小段(如500ms) → 再删一次缓存
```

**为什么删两次？** 防止**并发读写脏数据**：
- 线程A 更新 DB 后删缓存
- 线程B 恰好在中间把**旧数据**写回缓存
- 第一次删缓存被 B 覆盖；等 B 那批读流量过去（睡 500ms），**再删一次**，把可能被写入的旧值清掉

**更优方案：canal 订阅 binlog**（项目已落地，见第 8 章）——不依赖业务代码主动删，从数据库层面感知一切变更，可靠且不侵入业务。

> 面试加分：延迟双删的 500ms 靠经验；canal 方案把“删缓存”从“业务代码”下沉到“binlog 监听”，覆盖所有改库路径（包括后台任务、人工 SQL）。

---

### 4. Redis 分布式锁 Redisson 怎么实现的？看门狗自动续期原理？

**获取锁**：`SET lock_key value NX PX ttl`（原子操作，防止“已存在还覆盖”）。Redisson 封装成 `RLock`。

**看门狗（Watch Dog）自动续期原理：**
- 锁默认 30 秒过期；拿到锁后，Redisson 起一个**后台定时任务（看门狗）**，每隔 **锁超时的 1/3（10秒）** 检查一次：如果持锁线程还活着，就**自动续期把锁再延长 30 秒**。
- 作用：业务执行超过锁的 TTL 时，不会被自己的锁提前释放导致并发安全；线程崩溃时停止续期，锁自然过期释放，**不会死锁**。
- 底层：用的是 Lua 脚本 `if redis.call('exists',KEYS[1])==1 then redis.call('pexpire',KEYS[1],ARGV[1])` 保证续期原子性。

**释放锁**：一定要用 **Lua 脚本**先比较 value（防止误删别人的锁）再 DEL：
```lua
if redis.call('get',KEYS[1])==ARGV[1] then return redis.call('del',KEYS[1]) else return 0 end
```

> 项目 `RedissonConfig` 支持 single/sentinel/cluster 三种模式切换。

---

### 5. 为什么用 Lua 脚本扣库存？和分布式锁对比？

**Lua 扣库存**（`seckill_deduct.lua`）：把“查库存→判断→扣减→返回”**一次性原子执行**，Redis 保证脚本执行期间不会被其他命令打断。
```lua
-- 伪逻辑
if 库存 > 0 then 扣1并返回成功 else 返回失败
```

**对比：**
| 方案 | 优点 | 缺点 |
|------|------|------|
| 分布式锁 | 通用，适合保护一段复杂业务 | 加锁/解锁开销大；锁过期会误伤；重试延迟 |
| Lua 脚本 | 极快、原子、专门为单一数据操作 | 只能做单 key/简单逻辑；不适合长事务 |

> 结论：**扣库存这种“单 key 原子操作”用 Lua 最合适**（性能和简单）；锁适合跨多 key 或复杂业务逻辑。秒杀场景常组合：Lua 扣库存 + Redis 令牌桶限流。

---

### 6. RDB 和 AOF 区别？加载优先级？

| | RDB（快照） | AOF（追加日志） |
|------|------|------|
| 存什么 | 某时刻的二进制快照 | 每一条写命令的日志 |
| 恢复 | 快（直接加载快照） | 慢（逐条重放命令） |
| 数据量 | 小 | 大（可 rewrite 压缩） |
| 丢失窗口 | 可能丢最后一次快照后的数据 | 看 appendfsync 策略（always 不丢 / everysec 丢1s） |
| 文件 | 二进制 .rdb | 文本 .aof |

**加载优先级（重要）：重启时 AOF 优先于 RDB！**
```
AOF 存在且非空 → 加载 AOF；否则 → 加载 RDB
```

> **🔥 项目真实踩坑**：appendonly yes 时，空 AOF 会**顶掉**带数据的 RDB，导致恢复后还是空。解决：临时 `appendonly no` → 删 aof → 放带数据 rdb → 再启动，走纯 RDB 加载（日志 `DB loaded from disk`）。面试能讲这个 = 真做过。

---

### 7. 主从、哨兵、集群区别？脑裂怎么解决？

| | 主从复制 | 哨兵 Sentinel | 集群 Cluster |
|------|------|------|------|
| 解决 | 读写分离、数据备份 | 主从的**自动故障转移** | 数据**分片**存储、水平扩展 |
| 有没有分片 | 无 | 无 | 有（16384 个 slot） |
| 自动主备切换 | 无 | 有（哨兵监控+选举） | 有 |
| 适用 | 读多写少 | 高可用 | 大数据量+高并发 |

**脑裂问题：** 主库网络分区，哨兵/集群误判主挂了，选出新主，原主恢复后变成孤岛继续写 → 数据不一致。

**解决（Redis 原生的 min-replicas 机制）：**
- `min-replicas-to-write 1`：主库至少要有 1 个从库连着才能写；连不上就从库降级、主拒绝写
- `min-replicas-max-lag 10`：从库延迟超过 10 秒，主也拒绝写
- 配合：发生分区的旧主，因为连不到从库/延迟超标，自动拒绝写，避免产生脏数据

> 面试可顺带提：Raft 协议用于哨兵/集群的选主投票。

---

### 8. 手写 LRU？Redis 的 maxmemory-policy 有哪些？

**手写 LRU**（项目 `LRUCache`：HashMap + 双向链表）：
- **HashMap**：O(1) 找到节点
- **双向链表**：维护访问顺序，头部=最近使用，尾部=最久未用
- 访问/插入：命中则移到头部；容量满则**淘汰尾部节点**
- 复杂度：get/put 都是 **O(1)**

```java
// 核心：Map<key, Node> + head/tail 哨兵节点双向链表
// get: map.get(key)，命中则 moveToHead(node)
// put: 存在则更新+moveToHead；不存在则新建插头，超容量则 removeTail
```

**Redis 的淘汰策略（maxmemory-policy）：**
| 策略 | 含义 |
|------|------|
| `noeviction` | 不淘汰，写直接报错（默认） |
| `allkeys-lru` / `volatile-lru` | 所有键 / 仅带 TTL 的键，按 LRU 淘汰 |
| `allkeys-lfu` / `volatile-lfu` | 按访问频率（LFU）淘汰 |
| `allkeys-random` / `volatile-random` | 随机淘汰 |
| `volatile-ttl` | 淘汰剩余 TTL 最小的 |

> 补充：Redis 的 LRU 是**近似 LRU**（采样 `maxmemory-samples` 个键挑最久未用），为省内存不用真正的双向链表。

---

### 9. Redis 五大数据结构底层实现？（SDS、跳表、压缩列表、整数集合）

| 结构 | 底层实现 | 说明 |
|------|------|------|
| **String** | **SDS**（简单动态字符串） | 带长度字段，O(1) 取长度、避免 C 字符串的 O(n) 拼接和二进制不安全 |
| **List** | quicklist（压缩列表 ziplist 的链表） | 老版本 7.0 前：ziplist 或 linkedlist；少量元素用 ziplist 省内存 |
| **Hash** | 小用 ziplist（压缩列表），大用 **hashtable** | 元素少且值小时用压缩列表连续存储 |
| **Set** | 小数用 intset（整数集合），大用 hashtable | 全整数且少时用 intset，省内存且查找快 |
| **ZSet** | 小用 ziplist，大用 **skiplist（跳表）+ hashtable** | 跳表 O(logN) 有序，hashtable 存分值映射 |

> 注意：Redis 7.0 用 **listpack** 取代 ziplist 作为底层。面试可提“小对象编码优化”概念（对象编码：embstr / raw / intset / ziplist 等）。

---

### 10. 大 key 问题、热 key 问题怎么解决？

**大 key（单 key 数据量过大，如几 MB 的 list/hash）：**
- 危害：阻塞 Redis、网络传输慢、删除时阻塞其他命令
- 解决：① 拆分成多个小 key（分段）② 大集合用 `SCAN` 分批删，别用 `DEL` ③ 设置合理 TTL/上限 ④ 用 `MEMORY USAGE` 排查

**热 key（某 key 频繁被访问，单点压力大）：**
- 危害：单 key QPS 打满，Redis 单线程被它拖累
- 解决：① 本地缓存（Caffeine）挡一层——项目已做 ② 热 key 复制多份（`key_1..key_N` 分散读）③ 读写分离 ④ 限流

> 项目里 Redis + **Caffeine 双缓存**就是经典的热 key 治理 + 抗击穿方案。

---

### 11. 缓存 key 过期删除策略？（惰性 + 定期）

Redis 用**两种策略结合**：

1. **惰性删除（lazy）**：访问 key 时才检查是否过期，过期则删除。优点是省 CPU（不主动扫描），缺点是**可能滞留**过期 key 占内存。
2. **定期删除（active）**：后台**定期随机抽查**一部分 key，过期就删。补惰性删除的漏网之鱼。

> 为什么不是“定时删除”？因为要主动扫所有 key 太耗 CPU。**惰性 + 定期**组合是性能和内存的平衡。面试还可提：内存淘汰策略（见第 8 题）是“内存满了”时才触发，和“过期删除”是两回事。

---

### 12. Redis 和 Caffeine 双写一致性？

**场景：** Redis 做分布式共享缓存，Caffeine 做应用本地缓存（更快），两级缓存。

**一致性问题：** Caffeine 缓存的是当前 JVM 里的，Redis 是共享的；如果只有一方被更新，另一个人读到旧数据。

**方案：**
- **最简单（读时更新）**：查缓存先 Caffeine（本地）→ 未命中再查 Redis → 都未命中再查 DB，逐级回填。
- **更新时：** 更新 DB → 删 Redis → 通知各节点清空本地 Caffeine（用网关/消息广播，如 canal 或 MQ）。
- **TTL 兜底：** 两级缓存都设过期时间，即使没通知到，最终也会因过期重新加载，保证**最终一致**。

> 项目已用 **canal 订阅 binlog** 做 DB→Redis 的一致性兜底（第 8 章），本地 Caffeine 可配合短 TTL + 变更通知清空。面试强调：**强一致做不到，但能用 TTL + 变更通知做到最终一致**。

---

## 10. Redis 运维排查实战（慢查询 / 内存 / 大 key）

> 这是 4 年 Java 后端面试的**分水岭**：背数据结构人人会，线上出问题怎么排查才体现实战。代码见 `service/RedisOpsService.java` + `controller/RedisOpsController.java`。

### 10.1 为什么 Redis 单线程还容易“卡”？

Redis 命令执行是**单线程**，任何一条慢命令都会**阻塞后面所有命令**。所以线上“突然卡了一下”往往是有命令拖慢了单线程。

常见卡顿源（面试必答）：
- `KEYS *`（扫描全库，数据多立刻卡死）→ 必须换 `SCAN`
- `HGETALL / SMEMBERS / LRANGE` 打**大 key**
- `DEL` 删大集合（同步释放内存卡顿）→ 换 `UNLINK`（异步）
- `SINTER` 多个大集合求交集
- `FLUSHALL / FLUSHDB`（同步清库）
- `CONFIG SET` 等少数管理命令

### 10.2 三个最常用的排查命令（对应代码）

| 命令 | 作用 | 代码实现 |
|------|------|----------|
| `INFO memory` | 看内存占用、命中率、**碎片率** | `RedisOpsService.infoStats()` |
| `SLOWLOG GET n` | 看最近 n 条慢查询（哪条命令卡了多久） | `redisOpsService.slowlog(count)` |
| `SCAN cursor MATCH pattern COUNT n` | 安全遍历 key（分批，不阻塞） | `redisOpsService.scanKeys(pattern,limit)` |
| `MEMORY USAGE key` | 查单 key 内存，找大 key | `redisOpsService.memoryUsage(key)` |

**核心原则：能 SCAN 绝不 KEYS，能 UNLINK 绝不 DEL。**

### 10.3 内存碎片率（fragmentation ratio）怎么读

- `mem_fragmentation_ratio = used_memory_rss / used_memory`
- 接近 **1**：正常
- **大于 1.5**：内存碎片多（频繁增删 key），可 `CONFIG SET activedefrag yes` 开自动整理
- **小于 1**（rss < used）：有 swap 或虚拟内存参与，危险信号

### 10.4 大 key 怎么找（线上实践）

- `redis-cli --bigkeys`：一键扫出最大的 string/list/hash/set/zset
- 或在应用里用 `SCAN + MEMORY USAGE` 自定义扫描（本项目 `scanKeys` + `memoryUsage` 组合）
- 找到后处理：拆分小 key / 分批 `SCAN`+`DEL`（或 `UNLINK`）/ 设上限

### 10.5 demo 演示（造一个大 key 看慢查询）

```bash
# 造 5 万个元素的 big set
POST /redis-ops/demo-bigkey?key=demo:bigset&count=50000

# 看慢查询（能抓到刚才那条 write 变慢）
GET /redis-ops/slowlog

# 查这个大 key 占多少内存
GET /redis-ops/memory?key=demo:bigset
```

---

## 11. Redis 高级应用场景（限流 / 排行 / 延迟队列 / 分布式ID / 布隆）

> 面试官常问：“**你用 Redis 做过哪些真实业务场景？**” 这层是区分度。代码见 `service/RedisScenesService.java` + `controller/RedisScenesController.java`，全部基于 Redisson。

### 11.1 令牌桶限流（接口防刷 / 秒杀入口）

Redisson `RRateLimiter` 实现令牌桶：每秒补固定 token，突发请求被均匀/拦截，比“计数器法”平滑。

```java
RRateLimiter limiter = redissonClient.getRateLimiter("rl:" + key);
limiter.trySetRate(RateType.OVERALL, rate, 1, RateIntervalUnit.SECONDS);
boolean ok = limiter.tryAcquire(1);   // 拿到了 true，否则被限
```

```bash
# 每秒放 5 个令牌，试 20 次，看放行/拦截数
GET /redis-scenes/rate-limit?key=user-1001&rate=5&times=20
```

> 面试对比：**计数器法**（固定窗口）瞬间打满、临界突刺；**滑动窗口**更平滑；**令牌桶**允许合理突发又限均值，Redisson 内置直接可用。

### 11.2 分布式 ID（订单号 / 流水号）

高并发下不让 DB 自增扛，用 Redis 原子自增（INCRBY）生成唯一 ID：

```java
long id = redissonClient.getAtomicLong("id:" + bizKey).addAndGet(step);
```

```bash
GET /redis-scenes/next-id?bizKey=order&step=1   # 每次 +1，多实例也唯一
```

> 扩展：可拼**日期前缀**做可读订单号；Redis 自增比雪花简单，比 DB 自增扛并发；缺点是依赖 Redis 可用性（可退化为雪花）。

### 11.3 排行榜（ZSet）

ZSet 天然有序，做排行榜（积分榜 / 销量榜 / 热榜）：

```java
RScoredSortedSet<String> zset = redissonClient.getScoredSortedSet("rank:" + key);
zset.add(score, member);                    // 加分
zset.valueRangeReversed(0, n-1)             // 倒序取前 n（高到低）
zset.revRank(member)                        // 查某人名次
```

```bash
GET /redis-scenes/ranking?key=hot-goods&action=add&member=iphone&score=100   # 加分
GET /redis-scenes/ranking?key=hot-goods&action=top&topN=5                     # 前5
GET /redis-scenes/ranking?key=hot-goods&action=rank&member=iphone             # 名次
```

### 11.4 延迟队列（订单超时关闭 / 延迟任务）

Redisson `RDelayedQueue` + 阻塞队列，到期才进队可消费：

```java
RBlockingDeque<String> q = redissonClient.getBlockingDeque("delay:order-timeout");
RDelayedQueue<String> dq = redissonClient.getDelayedQueue(q);
dq.offer(bizId, 30, TimeUnit.MINUTES);   // 30 分钟后才可消费
```

```bash
GET /redis-scenes/delay/send?bizId=ORDER123&delayMs=5000   # 投递 5 秒延迟
GET /redis-scenes/delay/consume                             # 到期才能取到
```

> 典型：电商下单 30 分钟未支付自动关闭、预约提醒。对比：`zset score=时间戳` 也能做，Redisson 封装更省事。

### 11.5 布隆过滤器（缓存穿透防御）

判断元素“一定不在 / 可能在”，配合缓存挡穿透（项目已用 `CacheProtect` 手写过，这里用 Redisson 封装）：

```java
RBloomFilter<String> f = redissonClient.getBloomFilter("bloom:product");
f.tryInit(expectedInsertions, 0.01);   // 预期量 + 误判率 1%
f.contains(id)   // false=一定不存在→直接挡；true=可能在→再查
```

```bash
GET /redis-scenes/bloom?action=init        # 预装商品 id 1~100
GET /redis-scenes/bloom?action=contains&value=999  # 大概率 false，直接挡
```

> 注意：布隆过滤器**不能删除**（删一个会影响别的）；`误判率越低，占内存越大`（可去查 bloom filter 空间公式）。

---

## 12. 缓存击穿·互斥重建 + 雪崩随机过期

> **为什么补这章**：第 2 章用布隆过滤器兜住了「穿透」，但「击穿」和「雪崩」这两个高并发高频考点还缺可落地的代码。这章补上最经典的两个方案：互斥重建 + 随机过期。

### 对应代码
- 服务: `service/CacheMutexService.java`（`getWithMutex` + `randomExpire`）
- 控制器: `controller/CacheMutexController.java`
- 端点:
  - `GET /cache-mutex/get?key=product:1&missVal=商品A&lockMs=3000&expires=3600` —— 互斥重建
  - `GET /cache-mutex/random-expire?key=goods:100&value=商品B&baseTtl=3600&jitterSec=600` —— 随机过期

### 三个经典问题的区分（先背清楚）
| 问题 | 触发场景 | 经典解法 | 已有/补充 |
|------|----------|----------|-----------|
| 穿透 | 查一个**根本不存在**的 key，每次打 DB | 布隆过滤器 / 缓存空值 | ✅ 已有（第 2、11 章）|
| 击穿 | **热点** key 过期瞬间，大量并发同时打 DB | **互斥重建（分布式锁）** | ✅ 本章补充 |
| 雪崩 | **大量** key 同一时刻过期，一起打 DB | **TTL 随机抖动** | ✅ 本章补充 |

### 为什么用互斥重建而不是只靠延迟双删
- 延迟双删解决的是「**缓存和 DB 最终一致**」（写侧的问题），删完有一小段窗口脏读。
- 互斥重建解决的是「**读侧热点高并发**」（读侧的问题），让一次性打 DB 的只有一条。
- 两者是不同维度，线上经常**叠加使用**。

### 互斥重建的完整流程（讲给面试官）
```
1. GET cache —— 命中直接返回
2. MISS → 尝试 SET lockKey uuid NX PX 3000  （抢重建锁）
3. 抢到锁 → 查 DB → 回填缓存（带随机过期）→ 释放锁
4. 没抢到锁 → 自旋 sleep(50ms) 后重查缓存，等抢到的人回填
5. 自旋超时仍未等到 → 降级直查 DB（兜底保证可用性）
```

### 🔥 关键细节（面试容易被追问）
1. **锁值为什么用 UUID？**
   释放时用 Lua `if get(key)==value then del(key)` 原子比对，防止「A 线程锁还没到期，被 B 续期覆盖，A 释放时把 B 的锁删了」的误删问题。
2. **锁为什么必须带过期时间 PX？**
   防止持锁线程崩溃/GC 停顿导致死锁。过期下界要大于「查库+回填」耗时，否则锁提前释放导致多线程同时重建。
3. **为什么不用 Redisson 的锁？**
   可以，Redisson 的看门狗（watchdog）会自动续期、更稳。这里用原生 `SET NX PX` 是演示**最底层原理**，让面试官知道你懂机制，能进一步引出 Redisson 的自动续期实现。
4. **自旋等待会不会空转？**
   每次 sleep 一段（如 50ms）再重查，不是忙等；只有抢到锁的线程才真正查库。优先级降到可用性兜底。
5. **锁粒度要小**：锁 key 建议按**业务维度**（如 `mutex:lock:product:1`），不要用一把全局锁，否则无关请求互相阻塞。

### 缓存雪崩随机过期为什么有效
```
原来：  key A/B/C  TTL 都是 3600s  → 第 3600s 全部失效 → 全部打 DB → 雪崩
加抖动：A=3687s  B=3542s  C=3719s   → 过期时间被摊开 → DB 只收到零散请求
```
```java
long actualTtl = baseTtlSec + (long) (Math.random() * jitterSec);
```
- 抖动区间一般取基础 TTL 的 10%~30%，太小没效果，太大导致部分 key 过早失效。
- 这是**最简单**的防雪崩手段，进阶还有：多级缓存、限流、缓存预热。

### 面试怎么讲
> “缓存击穿我用互斥重建：热点 key 过期瞬间，用 `SET NX PX` 抢一把重建锁，谁抢到谁去查库回填；其余请求短暂自旋等缓存写好再取，避免高并发同时打爆数据库。锁值用 UUID + Lua 原子释放防误删。配套的雪崩我还会给 TTL 加随机抖动，把大量 key 的集体失效摊开。”

### 延伸追问准备
- **互斥重建和 Redisson 锁的区别？** Redisson 有看门狗自动续期、可重入、基于更完善的实现；原生 SET NX 是底层原理。
- **如果抢到锁的线程在回填前挂了？** 锁带 PX 过期会自动释放，下一个请求能拿到锁继续重建；自旋超时有直查 DB 兜底。
- **击穿和雪崩能同时发生吗？** 能。热点 key 过期（击穿）+ 大量普通 key 同时过期（雪崩），都靠互斥重建 + 随机过期组合覆盖。
- **怎么知道锁过期时间该设多少？** 估算单次「查库+回填」的最大耗时，留 2~3 倍余量；用 Redisson 的话让看门狗动态续期更稳妥。

---

## 13. 多级缓存整体方案（本地Caffeine + Redis + DB）

> **为什么补这章**：前面单独做了 Caffeine 二级缓存、Redis、互斥重建、Canal，但缺少把三层**串成一条完整读路径**的演示。这章把 Caffeine(本地) → Redis(分布式) → DB 串起来跑通，并给出每层职责对比 + 一致性方案。

### 对应代码
- 服务: `service/MultiLevelCacheService.java`（`get` / `update` / `stats` / `disableLocal`）
- 控制器: `controller/MultiLevelCacheController.java`
- 端点:
  - `GET /multi-cache/get?key=p:1` —— 三级回源读取
  - `GET /multi-cache/update?key=p:1&name=新版商品&price=199` —— 写(Cache-Aside 删两层缓存)
  - `GET /multi-cache/stats` —— 每层命中统计
  - `GET /multi-cache/disable-local?disabled=true` —— 模拟本地缓存降级

### 读路径三级回源（核心图）
```
请求 → ① Caffeine(本地,纳秒级) → 命中返回
            │ miss
            ↓
        ② Redis(分布式共享,毫秒级) → 命中 → 回填Caffeine → 返回
            │ miss
            ↓
        ③ DB(慢,几十ms+) → 回填Redis + Caffeine → 返回
```
- **回填方向永远是「下一层 → 上一层」**：DB 命中回填 Redis 和 Caffeine，Redis 命中回填 Caffeine。
- 这样热数据越读越快，最终绝大部分请求被最顶层的 Caffeine 拦住。

### 各层职责与对比表
| 维度 | L1 Caffeine(本地) | L2 Redis(分布式) | L3 DB(数据库) |
|------|-------------------|------------------|---------------|
| 存储位置 | 每个应用进程内(JVM堆) | 独立缓存服务 | 持久化存储 |
| 访问速度 | 纳秒级(纯内存) | 毫秒级(网络+内存) | 几十ms~几百ms |
| 容量 | 小(应用内存受限) | 中(可扩展/集群) | 大(全量数据) |
| 共享性 | ✗ 只本进程可见 | ✓ 多实例共享 | ✓ 全量共享 |
| 一致性 | 最弱(各进程可能不一致) | 中等 | 最强(数据源) |
| 典型TTL | 最短(如60s) | 中(如10min) | — |
| 挂了影响 | 仅本机性能下降 | 全服回源DB | 灾难(需兜底) |
| 典型职责 | 拦截热点/高频读 | 减轻DB压力、跨进程共享 | 数据源与最终一致 |

### 为什么本地缓存 TTL 要比 Redis 短？
- 本地缓存是**每个进程各一份**，如果 TTL 设太长，不同实例读到的可能不一致（A 实例更新了 Redis，B 实例本地还是旧的，因为更新 Redis 不会自动通知到每个进程的 Caffeine）。
- 所以**本地 TTL 设短一点（如 60s）**，让它在「一致性」和「命中率」之间取平衡；而 Redis 是共享的，可以设长（如 10min）。
- 进阶：想本地缓存也用长 TTL，可以引入**广播机制**（如 canal 通知各实例清本地缓存，或 MQ 广播），但复杂度更高。

### 写路径：Cache-Aside 旁路更新（为什么删而不更新）
```
写请求 → 更新 DB → 删 Redis 缓存 → 删 Caffeine 缓存
                        ← 下次读 miss → 三级回源重建
```
- **为什么删除而不是直接更新缓存？**
  直接更新缓存有并发写错序风险：两个线程同时更新，后到的可能把先到的旧值覆盖，顺序难控。
  删除则简单可靠——下次读 miss 自然重建，天然规避并发写不一致。
- 这是业界最标准的「旁路缓存（Cache Aside）」读写模式，务必能讲清。

### 降级与高可用
- **本地缓存失效**：只影响本机性能，请求回落到 Redis，可用性不受影响（代码里的 `disableLocal` 演示）。
- **Redis 挂掉**：加 try-catch 降级直查 DB，防止 Redis 故障把整个读链路打崩。
- 每层挂了都往下一层降，保证「缓存全挂，DB 还能兜底」——这是多级缓存的核心价值。

### 面试怎么讲
> “我们缓存是多级的：先查本地 Caffeine，miss 再查 Redis，再 miss 才查 DB，命中就往上层回填，热数据越读越快，绝大多数请求被最顶层的本地缓存拦住。写的时候走 Cache-Aside，更新 DB 后把两层缓存删掉让读侧重建，避免并发写错序。本地缓存 TTL 比 Redis 短，控制各实例一致性；Redis 挂了降级直查 DB，保证可用性。多了一层本地缓存，把 Redis 的读写压力又降了一档。”

### 延伸追问准备
- **本地缓存和 Redis 怎么保证一致？** 短 TTL + 写时删两层缓存；强一致场景可加 canal/MQ 广播清本地。
- **多级缓存会不会反而更慢？** 不会，命中率高的本地缓存是纳秒级；miss 才逐级下探，平均延迟更低。
- **一致性要求高的数据（如库存）该不该进多级缓存？** 不建议，库存/金额这类强一致数据适合直接查 DB 或用分布式锁，多级缓存用于读多写少的准实时数据（商品详情、配置、推荐）。
- **Caffeine 的淘汰策略？** W-TinyLFU（频率 + 新鲜度加权），比简单 LRU 更能扛突发热点。

---

*学习项目补充完成，代码与本笔记配套，可编译运行验证。*
