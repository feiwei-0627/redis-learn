--[[
    秒杀扣库存 Lua 脚本（原子操作）
    解决：非Lua方案需要"判断库存 + 扣减"两步，非原子，要靠分布式锁来串行化；
         Lua 脚本把"判断 + 扣减 + 限购"合并成一次 Redis 服务端原子执行，
         天然线程安全，无需加锁，性能更高。

    入参：
        KEYS[1] = 库存key        (seckill:goods:{goodsId}:stock)
        KEYS[2] = 用户限购key    (seckill:user:{goodsId}:{userId})
        ARGV[1] = 限购数量上限   (每人限购1件 → 传 1)

    返回：
        1  = 扣减成功
        0  = 用户已限购
        -1 = 库存不足
]]

-- 1. 限购校验：该用户是否已购买过
local bought = tonumber(redis.call('GET', KEYS[2]) or '0')
if bought >= tonumber(ARGV[1]) then
    return 0
end

-- 2. 库存判断：先看剩余是否充足
local stock = tonumber(redis.call('GET', KEYS[1]) or '0')
if stock <= 0 then
    return -1
end

-- 3. 原子扣减库存
redis.call('DECR', KEYS[1])

-- 4. 标记该用户已购买（带过期时间，活动结束后自动清理）
--    EXPIRE 用 ARGV[2] 传入的过期秒数（如 86400 = 24小时）
redis.call('SET', KEYS[2], '1', 'EX', ARGV[2])

return 1
