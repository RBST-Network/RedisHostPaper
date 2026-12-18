local function valid(k,t) local v=redis.call('TYPE',k).ok; return v=='none' or v==t end
if not valid(KEYS[2],'hash') or not valid(KEYS[3],'string') then return 0 end
if redis.call('HGET',KEYS[1],'period')~=ARGV[1] or redis.call('HGET',KEYS[1],'cycle')~=ARGV[2] or redis.call('HGET',KEYS[1],'reset-at')~=ARGV[3] then return 0 end
if redis.call('GET',KEYS[4])~=ARGV[7] or tonumber(ARGV[3])<=0 then return 0 end
local localScore=tonumber(ARGV[5]); local localSeq=tonumber(ARGV[6]); local rawSeq=redis.call('GET',KEYS[3]) or '0'; local seq=tonumber(rawSeq)
if not localScore or localScore~=localScore or localScore<0 or localScore>1e15 or not localSeq or localSeq<0 or not string.match(rawSeq,'^%d+$') or not seq or seq<localSeq or seq>=9007199254740990 then return 0 end
local raw=redis.call('HGET',KEYS[2],ARGV[4])
if raw then
  local remote=tonumber(raw)
  if not remote or remote~=remote or remote<localScore or remote>1e15 or (remote>0 and seq==0) then return 0 end
  if localSeq>0 and localSeq==seq and remote~=localScore then return 0 end
  return 1
end
if localScore==0 then return 1 end
if ARGV[8]~='1' then return 0 end
if redis.call('HSETNX',KEYS[2],ARGV[4],ARGV[5])~=1 then return 0 end
redis.call('INCR',KEYS[3]); return 2
