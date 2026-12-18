-- ISOLATED TEST kernel. Runtime copy owned by RegionSync. Standalone Redis only.
-- Uses legacy hash suffixes under an isolated test prefix. No production prefix accepted.
-- KEYS[1]: isolated ownership fence, string value TEST:<epoch>
-- ARGV: epoch, operation UUID, action, clan, actor UUID, target UUID, expected revision
-- Result strings are replayable. No implicit success after connection failure.
local fence = KEYS[1]
if #KEYS ~= 1 or #ARGV ~= 8 then return 'BAD_ARGUMENTS' end
local prefix = string.match(fence, '^(rbstclans:test:[0-9a-f%-]+):fence$')
if not prefix then return 'TEST_NAMESPACE_REQUIRED' end
local epoch, op, action, clan, actor, target, revision, value = unpack(ARGV)
local function uuid(s)
  return #s == 36 and string.match(s,'^[0-9a-f]+%-[0-9a-f]+%-[0-9a-f]+%-[0-9a-f]+%-[0-9a-f]+$') and
    string.sub(s,9,9)=='-' and string.sub(s,14,14)=='-' and string.sub(s,19,19)=='-' and string.sub(s,24,24)=='-'
end
if not uuid(op) or not uuid(actor) or not uuid(target) or #clan < 3 or #clan > 12 or string.find(clan,'[%s%c&]') or string.find(clan,'§',1,true) or string.lower(clan)=='n/a' then return 'BAD_ARGUMENTS' end
if not string.match(epoch,'^[0-9]+$') or not string.match(revision,'^[0-9]+$') then return 'BAD_ARGUMENTS' end
if redis.call('TYPE',fence).ok~='string' then return 'FENCED' end
if redis.call('GET',fence) ~= 'TEST:'..epoch then return 'FENCED' end
local receipt=prefix..':operation:'..op
if #value>384 or string.find(value,'[%c]') then return 'BAD_VALUE' end
local fingerprint=table.concat({epoch,action,clan,actor,target,revision,tostring(#value)..':'..value},'|')
local rt=redis.call('TYPE',receipt).ok
if rt~='none' and rt~='string' then return 'INVALID_SCHEMA' end
local old=redis.call('GET',receipt)
if old then
  if string.sub(old,1,#fingerprint+1) ~= fingerprint..'|' then return 'OPERATION_ID_REUSED' end
  return 'REPLAY:'..string.sub(old,#fingerprint+2)
end
-- STAFF actions are admitted only by RegionSync after checking the real local Bukkit actor.
-- Do not use this kernel as an untrusted remote command endpoint.
local admin=string.sub(action,1,6)=='STAFF_'
local adminmap={STAFF_CREATE='CREATE',STAFF_ADD='ADMIN_ADD',STAFF_REMOVE='KICK',STAFF_TRANSFER='TRANSFER',STAFF_PROMOTE='PROMOTE',STAFF_DEMOTE='DEMOTE',STAFF_DISBAND='DISBAND',STAFF_PVP='SET_PVP',STAFF_CLEAR_HOME='CLEAR_HOME',STAFF_CLEAR_INVITES='ADMIN_CLEAR_INVITES'}
if admin then action=adminmap[action]; if not action then return 'UNKNOWN_ACTION' end elseif string.sub(action,1,6)=='ADMIN_' then return 'FORBIDDEN' end
local index=prefix..':team:index'
local membership=prefix..':team:membership'
local globalroles=prefix..':team:role'
local core=prefix..':team:core:'..clan
local members=prefix..':team:members:'..clan
local roles=prefix..':team:roles:'..clan
local perms=prefix..':team:homeperms:'..clan
local invites=prefix..':team:invites:'..clan
local incoming=prefix..':team:player-invites:'..target
local requests=prefix..':team:finder-requests:'..clan
local owners=prefix..':team:finder-request-owner'
local former=prefix..':team:former-members:'..clan
local function hash_ok(k) local t=redis.call('TYPE',k).ok; return t=='none' or t=='hash' end
for _,key in ipairs({index,membership,globalroles,core,members,roles,perms,invites,incoming,requests,owners,former}) do
  if not hash_ok(key) then return 'INVALID_SCHEMA' end
end
local function result(s) redis.call('SET',receipt,fingerprint..'|'..s); return s end
local function get(k,f) return redis.call('HGET',k,f) end
local function free(id) local t=get(membership,id); return not t or t=='N/A' end
local function staff(id)
  local role=get(roles,id)
  return get(membership,id)==clan and get(members,id)=='true' and (role=='Owner' or role=='Admin') and get(globalroles,id)==role
end
local globalRevision=prefix..':team:publication-revision'
local grt=redis.call('TYPE',globalRevision).ok
if grt~='none' and grt~='string' then return 'INVALID_SCHEMA' end
local gr=redis.call('GET',globalRevision) or '0'
if not string.match(gr,'^%d+$') or #gr>12 or tonumber(gr)>=999999999999 then return 'INVALID_SCHEMA' end
local function bump()
  local nextrev=string.format('%.0f', tonumber(revision)+1)
  redis.call('HSET',core,'native-revision',nextrev)
  redis.call('SET',globalRevision,string.format('%.0f',tonumber(gr)+1))
  return result('OK:'..nextrev)
end
if #revision > 12 or tonumber(revision)>=999999999999 then return 'BAD_REVISION' end
if action=='CREATE' then
  if (not admin and actor~=target) or revision~='0' or not free(target) then return result('FORBIDDEN') end
  -- ASCII-only fixture names; Java validates the original blacklist before submission.
  if not string.match(clan,'^[A-Za-z0-9_%-]+$') then return result('BAD_NAME') end
  local names=redis.call('HKEYS',index)
  if #names>=100 then return result('DIRECTORY_LIMIT') end
  for _,n in ipairs(names) do if string.lower(n)==string.lower(clan) then return result('NAME_TAKEN') end end
  for _,k in ipairs({core,members,roles,perms,invites,requests,former}) do if redis.call('HLEN',k)~=0 then return result('NAME_RETIRED_OR_DIRTY') end end
  if get(globalroles,target) then return result('INVALID_SCHEMA') end
  if redis.call('HLEN',incoming)>0 or get(owners,target) then return result('CLEAR_PENDING_INVITES_AND_REQUEST_FIRST') end
  redis.call('HSET',index,clan,'1'); redis.call('HSET',core,'exists','true'); redis.call('HSET',core,'owner',target)
  redis.call('HSET',core,'clan-id',op); redis.call('HSET',core,'displayname',clan); redis.call('HSET',core,'finder-mode','Request to Join'); redis.call('HSET',core,'base-permission-profile','Default'); redis.call('HSET',core,'pvp','false')
  redis.call('HSET',membership,target,clan); redis.call('HSET',globalroles,target,'Owner'); redis.call('HSET',members,target,'true'); redis.call('HSET',roles,target,'Owner'); redis.call('HSET',perms,target,'Block + Spawner + Container Access')
  return bump()
end
if get(core,'exists')~='true'  or not get(index,clan) then return result('MISSING') end
if get(core,'native-revision')~=revision then return result('STALE') end
if redis.call('HLEN',members)>100 or redis.call('HLEN',invites)>256 or redis.call('HLEN',requests)>256 then return result('SCHEMA_LIMIT') end
local owner=get(core,'owner')
if not owner or not uuid(owner) or get(members,owner)~='true' or get(roles,owner)~='Owner' or get(globalroles,owner)~='Owner' or get(membership,owner)~=clan then return result('INVALID_OWNER') end
if action=='INVITE' then
  if not staff(actor) then return result('FORBIDDEN') end
  if actor==target or not free(target) then return result('ALREADY_MEMBER') end
  if redis.call('HLEN',members)>=10 then return result('FULL') end
  local a,b=get(invites,target),get(incoming,clan)
  if a or b then if a==b then return result('ALREADY_INVITED') else return result('INVALID_INVITE_INDEX') end end
  redis.call('HSET',invites,target,actor)
  redis.call('HSET',incoming,clan,actor)
  return bump()
elseif action=='REVOKE' then
  if not staff(actor) and actor~=target then return result('FORBIDDEN') end
  local a,b=get(invites,target),get(incoming,clan)
  if not a or a~=b then return result('NO_INVITE') end
  redis.call('HDEL',invites,target); redis.call('HDEL',incoming,clan)
  return bump()
elseif action=='ACCEPT' or action=='OPEN_JOIN' or action=='APPROVE' or action=='ADMIN_ADD' then
  if not free(target) then return result('ALREADY_MEMBER') end
  if redis.call('HLEN',members)>=10 then return result('FULL') end
  if action=='ACCEPT' then
    if actor~=target then return result('FORBIDDEN') end
    local sender=get(invites,target)
    if not sender or sender~=get(incoming,clan) or not staff(sender) then return result('NO_VALID_INVITE') end
  elseif action=='OPEN_JOIN' then
    if actor~=target or get(core,'finder-mode')~='Open to All' then return result('FORBIDDEN') end
  elseif action=='APPROVE' then
    if not staff(actor) or get(core,'finder-mode')~='Request to Join' or not get(requests,target) or get(owners,target)~=clan then return result('FORBIDDEN') end
  end
  -- Validate every related reverse index before touching any state. Bounded to avoid long Lua execution.
  local other=redis.call('HKEYS',incoming)
  if #other>256 then return result('TOO_MANY_INVITES') end
  local touched={}
  local function touch(n)
    if n==clan or touched[n] then return true end
    local k=prefix..':team:core:'..n
    if not hash_ok(k) then return false end
    local r=get(k,'native-revision')
    if not r or #r>12 or not string.match(r,'^[0-9]+$') or tonumber(r)>=999999999999 or get(k,'exists')~='true' then return false end
    touched[n]=string.format('%.0f',tonumber(r)+1); return true
  end
  for _,n in ipairs(other) do
    if not touch(n) then return result('INVALID_SCHEMA') end
    if not hash_ok(prefix..':team:invites:'..n) then return result('INVALID_SCHEMA') end
    if get(prefix..':team:invites:'..n,target)~=get(incoming,n) then return result('INVALID_INVITE_INDEX') end
  end
  local requestClan=get(owners,target)
  if requestClan and (not hash_ok(prefix..':team:finder-requests:'..requestClan) or not touch(requestClan) or not get(prefix..':team:finder-requests:'..requestClan,target)) then return result('INVALID_SCHEMA') end
  local perm='Block + Container Access'
  local joinedRole='Member'
  if action=='ADMIN_ADD' then
    if value~='Member' and value~='Admin' then return result('BAD_VALUE') end
    joinedRole=value; if value=='Admin' then perm='Block + Spawner + Container Access' end
  end
  if action=='OPEN_JOIN' or (action=='ACCEPT' and get(core,'base-permission-profile')=='Lowest') then perm='Chest-Access' end
  redis.call('HSET',membership,target,clan); redis.call('HSET',globalroles,target,joinedRole)
  redis.call('HSET',members,target,'true'); redis.call('HSET',roles,target,joinedRole); redis.call('HSET',perms,target,perm)
  redis.call('HDEL',former,target)
  for _,n in ipairs(other) do redis.call('HDEL',prefix..':team:invites:'..n,target) end
  redis.call('DEL',incoming)
  if requestClan then redis.call('HDEL',prefix..':team:finder-requests:'..requestClan,target) end
  redis.call('HDEL',owners,target); redis.call('HDEL',requests,target)
  for n,r in pairs(touched) do redis.call('HSET',prefix..':team:core:'..n,'native-revision',r) end
  return bump()
elseif action=='CANCEL_REQUEST' or action=='DENY_REQUEST' then
  if (action=='CANCEL_REQUEST' and actor~=target) or (action=='DENY_REQUEST' and not staff(actor)) then return result('FORBIDDEN') end
  if not get(requests,target) or get(owners,target)~=clan then return result('NO_REQUEST') end
  redis.call('HDEL',requests,target); redis.call('HDEL',owners,target); return bump()
elseif action=='TRANSFER' or action=='PROMOTE' or action=='DEMOTE' then
  if (not admin and actor~=owner) or owner==target or get(membership,target)~=clan or get(members,target)~='true' or get(roles,target)~=get(globalroles,target) then return result('FORBIDDEN') end
  local role=get(roles,target)
  if role~='Member' and role~='Admin' then return result('FORBIDDEN') end
  local nextrole
  if action=='TRANSFER' then
    nextrole='Owner'; redis.call('HSET',core,'owner',target); redis.call('HSET',roles,owner,'Admin'); redis.call('HSET',globalroles,owner,'Admin'); redis.call('HSET',perms,owner,'Block + Spawner + Container Access')
  elseif action=='PROMOTE' and role=='Member' then nextrole='Admin'
  elseif action=='DEMOTE' and role=='Admin' then nextrole='Member'
  else return result('FORBIDDEN') end
  local perm='Block + Spawner + Container Access'
  if nextrole=='Member' then perm=get(core,'base-permission-profile')=='Lowest' and 'Chest-Access' or 'Block + Container Access' end
  redis.call('HSET',roles,target,nextrole); redis.call('HSET',globalroles,target,nextrole); redis.call('HSET',perms,target,perm); return bump()
elseif action=='SET_HOME' or action=='CLEAR_HOME' then
  if not admin and (not staff(actor) or actor~=target) then return result('FORBIDDEN') end
  if action=='CLEAR_HOME' then
    if value~='' then return result('BAD_VALUE') end
    redis.call('HDEL',core,'native-home'); return bump()
  end
  local f={}; for part in string.gmatch(value,'[^|]+') do f[#f+1]=part end
  if #f~=8 or table.concat(f,'|')~=value or #f[1]>64 or not string.match(f[1],'^[%w_.%-]+$') or not uuid(f[2]) or #f[3]>64 or not string.match(f[3],'^[%w_.%-]+$') then return result('BAD_HOME') end
  local bounds={30000000,2048,30000000,360,90}
  for i=4,8 do
    local n=tonumber(f[i]); if not n or n~=n or math.abs(n)>bounds[i-3] then return result('BAD_HOME') end
  end
  redis.call('HSET',core,'native-home',value); return bump()
elseif action=='SET_FINDER' or action=='SET_PVP'  or action=='SET_PROFILE' or action=='SET_PERMISSION' or action=='SET_DISPLAY' then
  if not admin and ((action=='SET_DISPLAY' and actor~=owner) or (action~='SET_DISPLAY' and not staff(actor))) then return result('FORBIDDEN') end
  if action=='SET_FINDER' then
    if value~='Open to All' and value~='Request to Join' and value~='Invite Only' then return result('BAD_VALUE') end
    local ids=redis.call('HKEYS',members)
    for _,id in ipairs(ids) do
      local role=get(roles,id)
      if not uuid(id) or get(members,id)~='true' or get(membership,id)~=clan or role~=get(globalroles,id) or (role~='Owner' and role~='Admin' and role~='Member') then return result('INVALID_SCHEMA') end
    end
    local clear=get(core,'finder-mode')=='Request to Join' and value~='Request to Join'
    local reqs=redis.call('HKEYS',requests)
    if clear then for _,id in ipairs(reqs) do if not uuid(id) or get(owners,id)~=clan then return result('INVALID_REQUEST_INDEX') end end end
    redis.call('HSET',core,'finder-mode',value)
    local profile=value=='Open to All' and 'Lowest' or 'Default'
    redis.call('HSET',core,'base-permission-profile',profile)
    for _,id in ipairs(ids) do
      local perm='Block + Spawner + Container Access'
      if get(roles,id)=='Member' then perm=profile=='Lowest' and 'Chest-Access' or 'Block + Container Access' end
      redis.call('HSET',perms,id,perm)
    end
    if clear then for _,id in ipairs(reqs) do redis.call('HDEL',owners,id) end; redis.call('DEL',requests) end
  elseif action=='SET_PVP' then
    if value~='true' and value~='false' then return result('BAD_VALUE') end
    redis.call('HSET',core,'pvp',value)
  elseif action=='SET_DISPLAY' then
    if #value==0 or #value>64 then return result('BAD_VALUE') end
    redis.call('HSET',core,'displayname',value)
  elseif action=='SET_PERMISSION' then
    if get(membership,target)~=clan or get(members,target)~='true' or get(roles,target)~='Member' or get(globalroles,target)~='Member' then return result('FORBIDDEN') end
    local valid={['Chest-Access']=true,['Block + Spawner + Container Access']=true,['Block + Spawner Access']=true,['Block + Container Access']=true,['Spawner + Container Access']=true}
    if not valid[value] then return result('BAD_VALUE') end
    redis.call('HSET',perms,target,value)
  else
    if value~='Lowest' and value~='Default' then return result('BAD_VALUE') end
    local ids=redis.call('HKEYS',members)
    for _,id in ipairs(ids) do
      local role=get(roles,id)
      if not uuid(id) or get(members,id)~='true' or get(membership,id)~=clan or role~=get(globalroles,id) or (role~='Owner' and role~='Admin' and role~='Member') then return result('INVALID_SCHEMA') end
    end
    redis.call('HSET',core,'base-permission-profile',value)
    for _,id in ipairs(ids) do
      local perm='Block + Spawner + Container Access'
      if get(roles,id)=='Member' then perm=value=='Lowest' and 'Chest-Access' or 'Block + Container Access' end
      redis.call('HSET',perms,id,perm)
    end
  end
  return bump()
elseif action=='KICK' or action=='LEAVE' or action=='DISBAND' then
  local role=get(roles,target)
  if get(membership,target)~=clan or get(members,target)~='true' or role~=get(globalroles,target) or (role~='Admin' and role~='Member' and role~='Owner') then return result('FORBIDDEN') end
  if action=='LEAVE' and actor~=target then return result('FORBIDDEN') end
  if action=='DISBAND' and ((not admin and actor~=owner) or target~=owner) then return result('FORBIDDEN') end
  if action=='KICK' and not admin and (target==owner or actor==target or not staff(actor) or (actor~=owner and role=='Admin')) then return result('FORBIDDEN') end
  local ids=redis.call('HKEYS',members); table.sort(ids)
  local disband=action=='DISBAND' or (target==owner and #ids==1)
  local successor=nil
  for _,id in ipairs(ids) do
    local r=get(roles,id)
    if not uuid(id) or get(membership,id)~=clan or get(members,id)~='true' or r~=get(globalroles,id) or (r~='Member' and r~='Admin' and not (r=='Owner' and id==owner)) then return result('INVALID_SCHEMA') end
    if id~=target and (not successor or (r=='Admin' and get(roles,successor)~='Admin')) then successor=id end
  end
  -- Preflight all reverse links before mutation; reject corruption rather than partially deleting.
  local revoke={}
  for _,id in ipairs(redis.call('HKEYS',invites)) do
    local sender=get(invites,id)
    if disband or sender==target then
      local key=prefix..':team:player-invites:'..id
      if not uuid(id) or not hash_ok(key) or get(key,clan)~=sender then return result('INVALID_INVITE_INDEX') end
      revoke[#revoke+1]=id
    end
  end
  local reqs=redis.call('HKEYS',requests)
  if disband then
    for _,id in ipairs(reqs) do if not uuid(id) or get(owners,id)~=clan then return result('INVALID_REQUEST_INDEX') end end
    -- Refuse orphan reverse memberships instead of silently preserving them.
    if redis.call('HLEN',membership)>2000 then return result('SCHEMA_LIMIT') end
    for _,id in ipairs(redis.call('HKEYS',membership)) do if get(membership,id)==clan and get(members,id)~='true' then return result('INVALID_SCHEMA') end end
  end
  for _,id in ipairs(revoke) do redis.call('HDEL',prefix..':team:player-invites:'..id,clan); redis.call('HDEL',invites,id) end
  if disband then
    for _,id in ipairs(ids) do redis.call('HDEL',membership,id); redis.call('HDEL',globalroles,id) end
    for _,id in ipairs(reqs) do redis.call('HDEL',owners,id) end
    redis.call('HDEL',index,clan)
    for _,key in ipairs({members,roles,perms,invites,requests,former}) do redis.call('DEL',key) end
    redis.call('HSET',core,'exists','false'); redis.call('HSET',core,'tombstone','true')
    return bump()
  end
  if target==owner then
    redis.call('HSET',core,'owner',successor); redis.call('HSET',roles,successor,'Owner'); redis.call('HSET',globalroles,successor,'Owner'); redis.call('HSET',perms,successor,'Block + Spawner + Container Access')
  end
  redis.call('HDEL',membership,target); redis.call('HDEL',globalroles,target); redis.call('HDEL',members,target); redis.call('HDEL',roles,target); redis.call('HDEL',perms,target); redis.call('HSET',former,target,'true'); return bump()
elseif action=='ADMIN_CLEAR_INVITES' then
  local ids=redis.call('HKEYS',invites)
  for _,id in ipairs(ids) do
    local key=prefix..':team:player-invites:'..id
    if not uuid(id) or not hash_ok(key) or get(key,clan)~=get(invites,id) then return result('INVALID_INVITE_INDEX') end
  end
  for _,id in ipairs(ids) do redis.call('HDEL',prefix..':team:player-invites:'..id,clan) end
  redis.call('DEL',invites); return bump()
elseif action=='REQUEST' then
  if actor~=target or not free(target) or get(core,'finder-mode')~='Request to Join' then return result('FORBIDDEN') end
  if redis.call('HLEN',members)>=10 then return result('FULL') end
  if get(owners,target) then return result('ALREADY_REQUESTED') end
  -- Fixture stores UUID as placeholder; production must preserve authoritative player name.
  redis.call('HSET',requests,target,target); redis.call('HSET',owners,target,clan)
  return bump()
end
return 'UNKNOWN_ACTION'
