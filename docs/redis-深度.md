# Redis 持久化 / 过期删除 / 内存淘汰 深度笔记

> 配套本项目 `mall-tiny-redis`，结合你在跑的 Docker Redis (`redis:5.0`，端口 6379) 实际配置讲解。

---

## 一、持久化：RDB 和 AOF

### 1. RDB（快照/默认）

**是什么**：把内存数据**全量**生成一份二进制快照 dump 到磁盘（默认文件名 `dump.rdb`）。

**触发方式**：
- 手动：`SAVE`（阻塞）/ `BGSAVE`（后台 fork 子进程，不阻塞主线程）
- 自动：配置 `save <seconds> <changes>`，例如 `save 900 1` 表示 900 秒内至少 1 次修改就触发一次

**优点**：
- 文件紧凑，适合**备份/灾备**、主从复制初始化
- 恢复速度快（直接加载二进制）
- fork 子进程写盘，主线程几乎不阻塞

**缺点**：
- **可能丢数据**：两次快照之间宕机，中间写入全丢
- fork 大内存实例时可能短暂停顿（fork 开销）

### 2. AOF（Append Only File）

**是什么**：把**每一条写命令**以协议格式追加到 `appendonly.aof`，相当于命令日志。

**`appendfsync` 三种刷盘策略（关键）**：

| 策略 | 行为 | 丢数据 | 性能 |
|------|------|--------|------|
| `always` | 每次写都 fsync 到磁盘 | 最多丢 0 条（最安全） | 最慢 |
| `everysec`（默认）| 每秒 fsync 一次 | 最多丢 1 秒数据 | 快 |
| `no` | 交给 OS 决定何时刷 | 可能丢最后一批 | 最快 |

**AOF 重写（rewrite）**：AOF 会越来越大，Redis 会压缩——把内存当前数据转成最少命令（`BGREWRITEAOF`），去掉冗余操作。为什么能重写：它 fork 一个子进程，用当前内存快照生成一份新的精简日志。

**优点**：
- 丢数据更少（everysec 只丢 1 秒，always 不丢）
- 可读，易排查

**缺点**：
- 文件通常比 RDB 大
- 恢复比 RDB 慢（要重放所有命令）

### 3. 混合持久化（Redis 4.0+）

**是什么**：`aof-use-rdb-preamble yes` 时，AOF 文件**开头是 RDB 快照，后面是增量命令**。

- **加载时**：先快速加载 RDB 部分（快），再做增量命令（准）
- 兼顾 RDB 的**恢复快** + AOF 的**丢数据少**
- 这是生产环境**推荐组合**：RDB 做备份，AOF 做崩溃恢复，且开启混合模式

### 4. 你此刻的容器配置（实测）

```
appendonly          yes        ← AOF 已开启
appendfsync         (默认everysec)
save                (空)       ← RDB 自动快照未配置！只靠 AOF
aof-use-rdb-preamble (默认yes) ← 混合持久化
```

**解读**：你的容器只开 AOF 没配 RDB 自动快照，属于「偏重 AOF」的配置。建议加上 `save 900 1` 等 RDB 规则做备份。

### 5. 怎么选（面试回答框架）

| 场景 | 推荐 |
|------|------|
| 高可用、少丢数据 | AOF（everysec）+ 混合持久化 |
| 备份/灾备、快速恢复 | RDB |
| **生产推荐** | **RDB（备份）+ AOF everysec（崩溃恢复）+ 混合持久化** |

一句话：**RDB 管备份、AOF 管少丢数据，混合持久化两者兼得**。

---

## 二、过期删除策略

Redis 对设置了 TTL 的 key，删除时机有三种策略配合：

### 1. 惰性删除（lazy）
- key 过期后**不立即删**，等**下次被访问**时才检查并删除。
- 优点：不占额外 CPU。
- 缺点：过期 key 一直占内存（若一直不被访问）。

### 2. 定期删除（active / 主动）
- Redis **每隔一段时间（默认 100ms）**随机抽查一批带 TTL 的 key，删除其中过期的。
- 配合惰性删除，避免过期 key 长期堆积。

### 3. 总结
**Redis 用的是「惰性删除 + 定期删除」结合**：
- 访问时惰性删（保证读到的不过期）
- 后台定期抽删（防止堆积）
- 两者都没删干净的，**由内存淘汰策略兜底**

---

## 三、内存淘汰策略（maxmemory-policy）

当 Redis 使用内存达到 `maxmemory` 上限时，按策略淘汰 key。你容器当前是 `maxmemory 0`（无上限）+ `noeviction`。

### 八种策略

| 策略 | 语义 |
|------|------|
| `noeviction`（默认）| 不淘汰，写操作直接**报错** |
| **`allkeys-lru`** | 所有 key 中淘汰**最久没使用**的（LRU）|
| `allkeys-lfu` | 所有 key 中淘汰**使用频率最低**的（LFU）|
| `allkeys-random` | 所有 key 随机淘汰 |
| `volatile-lru` | **只从设了 TTL 的 key** 里淘汰最久未用 |
| `volatile-lfu` | 只从设了 TTL 的 key 里淘汰频率最低 |
| `volatile-random` | 只从设了 TTL 的 key 里随机淘汰 |
| `volatile-ttl` | 淘汰**剩余生存时间最短**的 key |

### LRU vs LFU

- **LRU（Least Recently Used）**：淘汰「最久没被访问」的。问题：一批 key 偶尔被扫一遍就永远不淘汰，不适合「访问很稀疏但一直偶尔用」的场景。
- **LFU（Least Frequently Used）**：淘汰「访问频率最低」的，能更准确识别冷数据。Redis 4.0+ 支持。
- 一般**热点/缓存场景用 `allkeys-lru`** 就够，`lfu` 用于更精准的冷热识别。

### 怎么配

```bash
# 临时（运行时，重启失效）
CONFIG SET maxmemory 512mb
CONFIG SET maxmemory-policy allkeys-lru

# 永久（写进 redis.conf）
maxmemory 512mb
maxmemory-policy allkeys-lru
```

---

## 四、项目里怎么实际操作

我已在项目里加了接口，可直接观察：

| 接口 | 作用 |
|------|------|
| `GET /cache/consistency/redis/status` | 实时查看 maxmemory / 策略 / RDB / AOF / 当前内存 / key数 / 过期key数 |
| `GET /cache/consistency/redis/policy?policy=allkeys-lru` | 动态切换淘汰策略 |

**实践步骤建议**：
1. 调 `status` 看你容器的真实配置（AOF on、RDB save 空、noeviction）
2. 用 `policy=allkeys-lru` 或 `allkeys-ttl` 切换，理解不同策略行为
3. 若想测淘汰：`CONFIG SET maxmemory 1mb` 压低内存，再大量写 key，观察哪种 key 被淘汰
