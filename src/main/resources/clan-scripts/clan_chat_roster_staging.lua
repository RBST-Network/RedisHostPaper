-- Isolated chat roster authorization. Atomic read, no persistence of private text.
local fence=KEYS[1]
if #KEYS~=1 or #ARGV~=2 or not string.match(fence,'^rbstclans:test:[0-9a-f%-]+:fence$') then return 'BAD_ARGUMENTS' end
if redis.call('TYPE',fence).ok~='string' or redis.call('GET',fence)~='TEST:'..ARGV[1] then return 'FENCED' end
local p=string.sub(fence,1,-7)..':team:'
local sender=ARGV[2]
local clan=redis.call('HGET',p..'membership',sender)
if not clan or clan=='N/A' or #clan>12 or not string.match(clan,'^[A-Za-z0-9_%-]+$') then return 'NOT_MEMBER' end
local core=p..'core:'..clan
local m=p..'members:'..clan
local id=redis.call('HGET',core,'clan-id')
if not id or redis.call('HGET',core,'exists')~='true' or redis.call('HGET',m,sender)~='true' or redis.call('HLEN',m)>100 then return 'INVALID_SCHEMA' end
local recipients={}
for _,player in ipairs(redis.call('HKEYS',m)) do
 if redis.call('HGET',m,player)~='true' or redis.call('HGET',p..'membership',player)~=clan then return 'INVALID_SCHEMA' end
 recipients[#recipients+1]=player
end
return {id,clan,recipients}
