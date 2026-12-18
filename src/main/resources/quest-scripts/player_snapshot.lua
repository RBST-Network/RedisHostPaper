local fields={ARGV[1],ARGV[2]}; local data={}; local fenced=false;
for i=3,#ARGV,2 do data[ARGV[i]]=ARGV[i+1] end
for _,f in ipairs(fields) do
  local fence=tonumber(redis.call('HGET',KEYS[1],'quest-currency-fence.'..f) or '0') or 0
  local incoming=tonumber(data['ts.'..f] or '0') or 0
  local current=tonumber(redis.call('HGET',KEYS[1],'ts.'..f) or '0') or 0
  if fence>0 then fenced=true end
  if data[f] and fence>0 and (incoming<=fence or incoming<current) then
    data[f]=nil; data['ts.'..f]=nil; data['guard.'..f]=nil
  end
end
if fenced and data['updated-at'] and (tonumber(data['updated-at']) or 0)<(tonumber(redis.call('HGET',KEYS[1],'updated-at') or '0') or 0) then data['updated-at']=nil end
local args={}; for k,v in pairs(data) do args[#args+1]=k; args[#args+1]=v end
if #args>0 then redis.call('HSET',KEYS[1],unpack(args)) end
return 1
