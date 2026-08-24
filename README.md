# mall-tiny-redis

> Redis 深度实战学习项目 —— 不止是会用 Redis，而是把生产级缓存方案落地到代码里。

基于 `mall-learning` 系列衍生，围绕 **Redis 缓存**这一主题，从「基础命令」到「高可用部署」「缓存一致性」「多级缓存」再到「线上运维排查」，逐层补齐了 13 个章节的**可运行代码 + 配套学习笔记**（`LEARNING-NOTES.md`）。

---

## ✨ 项目亮点

面向 **Java 后端 4 年经验 + 面试定位**，不是堆 demo，而是每块能力都**能跑、能讲、能接住追问**：

- 📦 **手写 LRU**（HashMap + 双向链表，讲清 W-TinyLFU 与 LRU 区别）
- 🔐 **Lua 原子扣库存**，替代分布式锁做秒杀防超卖
- 🧱 **手写布隆过滤器** + 三层缓存三问题（穿透/击穿/雪崩）防护
- 🔁 **异步延迟双删** + **Canal binlog 订阅**双方案解决缓存一致性
- 🗂️ **多级缓存**：本地 Caffeine → Redis → DB 三级回源 + Cache-Aside
- 🔒 **Redisson 分布式锁**：看门狗续期、三种部署模式（单机/哨兵/集群）代码级切换
- 🩺 **线上运维排查**：INFO / SLOWLOG / SCAN 游标 / MEMORY USAGE（大 key、慢查询、内存碎片）
- 📈 **高级场景**：令牌桶限流、分布式 ID、排行榜、延迟队列

**核心伙伴**：`LEARNING-NOTES.md`（45KB，13 章）——每块代码都有「面试怎么讲」「延伸追问准备」，是本项目的灵魂。

---

## 🛠️ 技术栈

| 分类 | 技术 |
|------|------|
| 框架 | Spring Boot 2.7.5、MyBatis + PageHelper |
| 缓存 | Spring Data Redis (Lettuce)、**Redisson 3.23.5**、Caffeine 2.9.3 |
| 数据库 | MySQL（Druid 连接池）、MyBatis Generator |
| 中间件 | **Canal 1.1.6**（MySQL binlog 订阅） |
| JDK | 8 / 21（双版本兼容） |

> 依赖说明：本项目用 `org.redisson:redisson`（**非** starter），`RedissonClient` 全部由 `RedissonConfig.java` 代码构建。`application.yml` 里的 `spring.redis.redisson.config` 段**不生效**，请以代码为准（详见笔记第 4 章）。

---

## 🚀 快速开始

### 前置依赖
- JDK 8+
- Maven 3.6+
- Redis（本地开发可用 Docker：`docker run -d --name redis -p 6379:6379 redis:5.0`）
- MySQL（默认 `localhost:3306`，库名 `mall`，账号 `root/root`；见 `application.yml`）

### 运行
```bash
mvn clean package
java -jar target/mall-tiny-redis-1.0-SNAPSHOT.jar
# 或 IDE 里直接运行 MallTinyApplication
```

默认端口 **8080**，Swagger 文档：<http://localhost:8080/swagger-ui.html>

> 💡 **Canal 缓存一致性演示**默认开启（`canal.enabled: true`），完整落地步骤（MySQL 开 binlog、建 canal 账号、起 canal server）见笔记第 8 章。不需要时改成 `false` 即可。

---

## 📁 项目结构

```
src/main/java/com/macro/mall/tiny/
├── MallTinyApplication.java
├── config/          # Redis/Redisson/Caffeine/Canal/异步 配置
├── controller/      # 9 个演示 Controller（见下表）
├── service/         # 各业务/缓存能力
│   └── impl/
├── mbg/             # MyBatis Generator + 生成的实体/Mapper
├── util/            # LRUCache 等工具
├── common/          # 通用返回包装(CommonResult)
└── resources/
    ├── application.yml
    └── lua/         # 秒杀扣库存 Lua 脚本
```

---

## 🧭 功能与端点速查

| Controller | 路径前缀 | 核心能力 | 对应笔记 |
|------------|----------|----------|----------|
| `RedisController` | `/redis` | 基础五大类型操作 | — |
| `CacheProtectController` | `/cache/protect` | 穿透/击穿/雪崩防护（布隆/互斥锁/随机TTL） | 2、7 |
| `CacheConsistencyController` | `/cache/consistency` | 延迟双删、加锁更新、缓存状态/淘汰策略 | 3、6 |
| `CacheMutexController` | `/cache-mutex` | 热点 key 互斥重建 + 随机过期 | 12 |
| `MultiLevelCacheController` | `/multi-cache` | Caffeine→Redis→DB 三级回源 + Cache-Aside | 13 |
| `RedisOpsController` | `/redis-ops` | 运维排查：INFO/SLOWLOG/SCAN/MEMORY USAGE | 10 |
| `RedisScenesController` | `/redis-scenes` | 限流/分布式ID/排行/延迟队列/布隆 | 11 |
| `CanalController` | `/canal` | binlog 订阅 → 删缓存 | 8 |
| `PmsBrandController` | `/brand` | 常规 CRUD（缓存演示载体） | — |

**高频演示端点精选：**
```bash
# 多级缓存三级回源（重点看 L1/L2/L3 命中与回填）
curl "http://localhost:8080/multi-cache/get?key=p:1"
curl "http://localhost:8080/multi-cache/stats"

# 缓存穿透：布隆过滤器拦截不存在的商品
curl "http://localhost:8080/cache/protect/bloom?productId=999"

# 缓存击穿：热点 key 互斥重建
curl "http://localhost:8080/cache-mutex/get?key=product:1"

# 缓存雪崩防护：批量预热商品 + 随机 TTL
curl "http://localhost:8080/cache/protect/preheat?count=50&baseTtl=120&jitter=480"

# 运维排查：慢查询 + 造一个大 key 看它占多少内存
curl "http://localhost:8080/redis-ops/slowlog?count=20"
curl "http://localhost:8080/redis-ops/memory?key=bigkey-demo"

# 令牌桶限流（接口防刷）
curl "http://localhost:8080/redis-scenes/rate-limit?key=user-1001&rate=5&times=20"
```

---

## 📚 学习路线（对照笔记 13 章）

按照「会用 → 懂原理 → 能生产 → 会排查」递进：

1. **基础**：Lua 原子扣库存、手写 LRU
2. **缓存三问题**：穿透（布隆）/ 击穿（互斥重建）/ 雪崩（随机过期）
3. **一致性**：同步/异步延迟双删 → Redis Lock → Canal binlog
4. **高可用**：主从 / 哨兵 / 集群，代码级三种模式切换
5. **持久化**：RDB vs AOF，含真实踩坑（AOF 优先级顶掉 RDB）
6. **多级缓存**：Caffeine 本地 + Redis 分布式 + DB（Cache-Aside）
7. **运维**：慢查询 / 大 key / 内存碎片排查
8. **应用场景**：限流、分布式 ID、排行榜、延迟队列

---

## ✅ 已覆盖的面试要点

- Redis 为什么快（单线程 + IO 多路复用）
- 缓存穿透/击穿/雪崩区别与各自解法
- 延迟双删为什么删两次；Canal 缓存最终一致
- 分布式锁 Redisson 看门狗自动续期原理
- Lua 脚本扣库存 vs 分布式锁对比
- RDB/AOF 加载优先级；三大数据结构底层（SDS / 跳表 / ziplist→listpack）
- 大 key / 热 key 问题；过期删除策略（惰性 + 定期）
- W-TinyLFU 淘汰策略；多级缓存一致性

---

## 📄 相关文档

- **[LEARNING-NOTES.md](LEARNING-NOTES.md)** —— 核心学习笔记（13 章 + 面试题库），强烈建议配合代码阅读。
- `docs/` —— 其他参考资料。

---

## ⚠️ 环境备注（本项目实际开发环境）

- Redis 容器版本 **5.0**。Redis 7.x 的部分新特性（Redis Function、ACL v2、listpack 取代 ziplist、改进的 lazy-free 等）在 5.0 上**不可用**，仅能通过笔记/概念掌握，本地无法直接 `redis-cli` 演示。
- `application.yml` 中 `canal.enabled: true` 为默认开启，若本机未启动 canal server，应用启动会在尝试连接 canal 时告警（不影响其余接口）——按需关闭。

---

*学习项目，代码与 `LEARNING-NOTES.md` 配套，可编译运行验证。Enjoy! 🐉*
