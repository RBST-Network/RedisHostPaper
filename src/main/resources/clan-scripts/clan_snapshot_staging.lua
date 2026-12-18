-- Isolated fixture-only, atomic snapshot (standalone Redis).
local fence=KEYS[1]
if #KEYS~=1 or #ARGV~=1 or not string.match(fence,'^rbstclans:test:[0-9a-f%-]+:fence$') then return 'BAD_ARGUMENTS' end
if redis.call('TYPE',fence).ok~='string' or redis.call('GET',fence)~='TEST:'..ARGV[1] then return 'FENCED' end
local p=string.sub(fence,1,-7)..':team:'
local function read(k,cap)
 local t=redis.call('TYPE',k).ok
 if t~='none' and t~='hash' then error('INVALID_SCHEMA') end
 if redis.call('HLEN',k)>cap then error('SNAPSHOT_LIMIT') end
 return redis.call('HGETALL',k)
end
local directory=read(p..'index',100)
local members=read(p..'membership',2000)
local roles=read(p..'role',2000)
local result={}
for i=1,#directory,2 do
 local name=directory[i]
 if #name>12 or not string.match(name,'^[A-Za-z0-9_%-]+$') then error('INVALID_NAME') end
 local row={name}
 for _,kind in ipairs({'core','members','roles','homeperms','invites','finder-requests','former-members'}) do
   row[#row+1]=read(p..kind..':'..name,kind=='former-members' and 2000 or 256)
 end
 for j=1,#row[6],2 do
   local target,sender=row[6][j],row[6][j+1]
   if redis.call('HGET',p..'player-invites:'..target,name)~=sender then error('INVALID_INVITE_INDEX') end
 end
 for j=1,#row[7],2 do
   if redis.call('HGET',p..'finder-request-owner',row[7][j])~=name then error('INVALID_REQUEST_INDEX') end
 end
 result[#result+1]=row
end
return {members,roles,result}
