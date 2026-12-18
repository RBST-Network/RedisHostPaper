local lockKey = KEYS[1]
local itemKey = KEYS[2]
local tokenValue = ARGV[1]

local currentToken = redis.call('HGET', itemKey, 'lock')
if currentToken ~= tokenValue then
    return 0
end

redis.call('DEL', lockKey)
redis.call('HDEL', itemKey, 'lock')

local currentState = redis.call('HGET', itemKey, 'state')
if currentState == 'LOCKED' then
    local previous = redis.call('HGET', itemKey, 'prev')
    if previous == false or previous == 'LOCKED' then previous = 'AVAILABLE' end
    redis.call('HSET', itemKey, 'state', previous)
end
redis.call('HDEL', itemKey, 'prev')
return 1
