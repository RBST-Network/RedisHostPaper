if redis.call('HGET',KEYS[1],'period') ~= ARGV[1] or redis.call('HGET',KEYS[1],'cycle') ~= ARGV[2] then return {} end
if redis.call('GET',KEYS[4]) ~= ARGV[5] then return {} end
local value=redis.call('HINCRBYFLOAT',KEYS[2],ARGV[3],ARGV[4])
local seq=redis.call('INCR',KEYS[3])
return {value,tostring(seq)}
