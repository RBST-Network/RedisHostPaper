local old=redis.call('HGET',KEYS[1],ARGV[1])
if not old then redis.call('HSET',KEYS[1],ARGV[1],ARGV[2])
elseif old~=ARGV[2] then redis.call('HSET',KEYS[1],ARGV[1],'CONFLICT') end
return 1
