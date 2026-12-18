local f=ARGV[1]; local v=ARGV[2]; local t=tonumber(ARGV[3]);
if not t or not tonumber(v) then return 0 end
local old=tonumber(redis.call('HGET',KEYS[1],'ts.'..f) or '0')
local fence=tonumber(redis.call('HGET',KEYS[1],'quest-currency-fence.'..f) or '0')
if not old or not fence or old>t or fence>=t then return 0 end
redis.call('HSET',KEYS[1],f,v,'ts.'..f,ARGV[3],'guard.'..f,v,'quest-currency-fence.'..f,ARGV[3]);
local updated=tonumber(redis.call('HGET',KEYS[1],'updated-at') or '0') or 0
if t>updated then redis.call('HSET',KEYS[1],'updated-at',ARGV[3]) end
return 1
