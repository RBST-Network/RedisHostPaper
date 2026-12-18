local function valid(k,t) local v=redis.call('TYPE',k).ok; return v=='none' or v==t end
if not valid(KEYS[4],'hash') or not valid(KEYS[2],'hash') or not valid(KEYS[3],'string') then return {-1} end
if redis.call('HGET',KEYS[1],'period')~=ARGV[1] or redis.call('HGET',KEYS[1],'cycle')~=ARGV[2] then return {-2} end
if redis.call('HEXISTS',KEYS[4],ARGV[3])==1 then return {2} end
local count=#ARGV-4
if count<1 or count>4 or #KEYS~=4+count then return {-1} end
local raw=redis.call('GET',KEYS[3]) or '0'; local seq=tonumber(raw)
if not string.match(raw,'^%d+$') or not seq or seq>9007199254740980 then return {-1} end
local scores={}; local seen={}
for i=1,count do
  local id=ARGV[4+i]
  if seen[id] or redis.call('GET',KEYS[4+i])~=ARGV[4] then return {-1} end
  seen[id]=true
  local n=tonumber(redis.call('HGET',KEYS[2],id) or '0')
  if not n or n~=n or n<0 or n>1000000000000 then return {-1} end
  scores[i]=n+12/count
end
local result={1}
for i=1,count do
  local score=string.format('%.12g',scores[i]); seq=seq+1
  redis.call('HSET',KEYS[2],ARGV[4+i],score)
  result[#result+1]=score; result[#result+1]=string.format('%.0f',seq)
end
redis.call('SET',KEYS[3],string.format('%.0f',seq))
redis.call('HSET',KEYS[4],ARGV[3],table.concat(ARGV,',',5))
return result
