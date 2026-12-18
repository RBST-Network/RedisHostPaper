local lockKey = KEYS[1]
local itemKey = KEYS[2]
local tokenValue = ARGV[1]
local ttlMs = tonumber(ARGV[2])

if redis.call('GET', lockKey) ~= tokenValue then
    return 0
end
if redis.call('HGET', itemKey, 'lock') ~= tokenValue then
    return 0
end

redis.call('PEXPIRE', lockKey, ttlMs)
return 1
