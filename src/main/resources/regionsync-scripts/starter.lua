for i=1,2 do local t=redis.call('TYPE',KEYS[i]).ok; if t~='none' and t~='hash' then return -1 end end
local owner=redis.call('HGET',KEYS[1],ARGV[1])
if owner and owner~=ARGV[2] then return 0 end
if redis.call('HEXISTS',KEYS[2],ARGV[3])==1 then return 0 end
redis.call('HSET',KEYS[1],ARGV[1],ARGV[2])
redis.call('HSET',KEYS[2],ARGV[3],ARGV[2])
return 1
