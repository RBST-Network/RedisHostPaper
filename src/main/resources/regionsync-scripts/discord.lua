local function hash(k) local t=redis.call('TYPE',k).ok; return t=='none' or t=='hash' end
local uuidOnly=ARGV[3]=='1'
if not hash(KEYS[1]) or not hash(KEYS[3]) or (not uuidOnly and not hash(KEYS[2])) then return 'ERROR' end
local player=redis.call('HGET',KEYS[3],'discord-promo2-claimed')
local prior=redis.call('HGET',KEYS[1],ARGV[1])
local flag=string.lower((player or ''):match('^%s*(.-)%s*$'))
if flag=='true' or flag=='yes' or flag=='1' or flag=='on' or (prior and prior~='') then return 'UUID' end
if not uuidOnly then
  local ip=redis.call('HGET',KEYS[2],ARGV[2])
  if ip and ip~='' then return 'IP' end
end
redis.call('HSET',KEYS[1],ARGV[1],ARGV[2])
if not uuidOnly then redis.call('HSET',KEYS[2],ARGV[2],ARGV[1]) end
redis.call('HSET',KEYS[3],'discord-promo2-claimed','true','ts.discord-promo2-claimed',ARGV[4],'updated-at',ARGV[4])
return 'SUCCESS'
