package net.robblestone.rbstsync;

/** Currency-only Redis writes plus a narrow fence against already-queued older snapshots. */
final class QuestCurrencyRules {
    private QuestCurrencyRules(){}
    static boolean validAmount(long amount){return amount>0&&amount<=1_000_000_000_000L;}
    static boolean equal(double a,double b){return Double.isFinite(a)&&Double.isFinite(b)&&Math.abs(a-b)<=0.005;}
    static final String CREDIT_LUA="""
        local f=ARGV[1]; local v=ARGV[2]; local t=tonumber(ARGV[3]);
        if not t or not tonumber(v) then return 0 end
        local old=tonumber(redis.call('HGET',KEYS[1],'ts.'..f) or '0')
        local fence=tonumber(redis.call('HGET',KEYS[1],'quest-currency-fence.'..f) or '0')
        if not old or not fence or old>t or fence>=t then return 0 end
        redis.call('HSET',KEYS[1],f,v,'ts.'..f,ARGV[3],'guard.'..f,v,'quest-currency-fence.'..f,ARGV[3]);
        local updated=tonumber(redis.call('HGET',KEYS[1],'updated-at') or '0') or 0
        if t>updated then redis.call('HSET',KEYS[1],'updated-at',ARGV[3]) end
        return 1
        """;
    static final String SNAPSHOT_LUA="""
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
        local added={'pvp-embers-streak','passive-embers-remaining','setting-guion','discord-booster-1','discord-booster-2','spear-lunge-uses','spear-lunge-cooldown-at','wind-charge-cooldown','bounty-place-cooldowns','welcome-embers-day','welcome-embers-earned','gold-multiplier-active','gold-multiplier-expires'}
        for _,f in ipairs(added) do
          local incoming=tonumber(data['ts.'..f] or '0') or 0
          local current=tonumber(redis.call('HGET',KEYS[1],'ts.'..f) or '0') or 0
          if data[f] and current>incoming then data[f]=nil; data['ts.'..f]=nil end
        end
        if data['welcome-embers-day'] and data['welcome-embers-earned'] then
          local oldDay=redis.call('HGET',KEYS[1],'welcome-embers-day') or ''
          if oldDay>data['welcome-embers-day'] then
            data['welcome-embers-day']=nil;data['welcome-embers-earned']=nil;data['ts.welcome-embers-day']=nil;data['ts.welcome-embers-earned']=nil
          elseif oldDay==data['welcome-embers-day'] then
            local old=tonumber(redis.call('HGET',KEYS[1],'welcome-embers-earned') or '0') or 0
            if old>(tonumber(data['welcome-embers-earned']) or 0) then data['welcome-embers-earned']=tostring(old) end
          end
        elseif data['welcome-embers-day'] or data['welcome-embers-earned'] then
          data['welcome-embers-day']=nil;data['welcome-embers-earned']=nil;data['ts.welcome-embers-day']=nil;data['ts.welcome-embers-earned']=nil
        end
        if fenced and data['updated-at'] and (tonumber(data['updated-at']) or 0)<(tonumber(redis.call('HGET',KEYS[1],'updated-at') or '0') or 0) then data['updated-at']=nil end
        local args={}; for k,v in pairs(data) do args[#args+1]=k; args[#args+1]=v end
        if #args>0 then redis.call('HSET',KEYS[1],unpack(args)) end
        return 1
        """;
}
