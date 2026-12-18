local function valid(k,t) local v=redis.call('TYPE',k).ok; return v=='none' or v==t end
if not valid(KEYS[2],'hash') or not valid(KEYS[3],'string') or not valid(KEYS[5],'hash') then return {} end
if redis.call('HGET',KEYS[1],'period')~=ARGV[1] or redis.call('HGET',KEYS[1],'cycle')~=ARGV[2] or redis.call('HGET',KEYS[1],'reset-at')~=ARGV[9] then return {} end
if redis.call('GET',KEYS[4])~=ARGV[5] then return {} end
local score=tonumber(redis.call('HGET',KEYS[2],ARGV[3]) or '0'); local delta=tonumber(ARGV[4]); local rawSeq=redis.call('GET',KEYS[3]) or '0'; local seq=tonumber(rawSeq)
if not score or score~=score or score<0 or not delta or delta~=delta or delta<=0 or score+delta>1e15 or not string.match(rawSeq,'^%d+$') or not seq or seq>=9007199254740990 then return {} end
local stamp=tonumber(ARGV[7]); local cooldown=tonumber(ARGV[8]); if not stamp or not cooldown or stamp<tonumber(ARGV[9]) then return {} end
if ARGV[6]~='' then
  local last=tonumber(redis.call('HGET',KEYS[5],ARGV[6]) or '0'); if not last or (last>0 and stamp-last<cooldown) then return {} end
end
local value=redis.call('HINCRBYFLOAT',KEYS[2],ARGV[3],ARGV[4]); local next=redis.call('INCR',KEYS[3])
if ARGV[6]~='' then redis.call('HSET',KEYS[5],ARGV[6],ARGV[7]) end
return {value,tostring(next)}
