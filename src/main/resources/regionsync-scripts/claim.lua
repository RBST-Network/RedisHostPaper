local t=redis.call('TYPE',KEYS[1]).ok
if t~='none' and t~='hash' then return -1 end
if redis.call('HSETNX',KEYS[1],ARGV[1],ARGV[2])==1 then return 1 end
return 0
