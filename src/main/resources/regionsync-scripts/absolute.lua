local function valid(k,t) local v=redis.call('TYPE',k).ok; return v=='none' or v==t end
if not valid(KEYS[2],'hash') or not valid(KEYS[3],'string') then return 0 end
if redis.call('HGET',KEYS[1],'period')~=ARGV[1] or redis.call('HGET',KEYS[1],'cycle')~=ARGV[2] or redis.call('GET',KEYS[4])~=ARGV[5] then return 0 end
local raw=redis.call('GET',KEYS[3]) or '0'; local seq=tonumber(raw); local value=tonumber(ARGV[4])
if not string.match(raw,'^%d+$') or not seq or seq>=9007199254740990 or not value or value~=value or value<0 or value>1e15 then return 0 end
redis.call('HSET',KEYS[2],ARGV[3],ARGV[4]); return redis.call('INCR',KEYS[3])
