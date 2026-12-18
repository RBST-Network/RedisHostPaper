package net.robblestone.rbstsync;

final class ClanTopRecoveryRules {
    private ClanTopRecoveryRules() {}
    static final String UNLOCK = "if redis.call('GET',KEYS[1])==ARGV[1] then return redis.call('DEL',KEYS[1]) end return 0";
    // 1: safe existing or fresh score, 2: seeded, 0: conflict. All writes guarded by exact active cycle and lock.
    static final String PREPARE = """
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
        """;
    static final String ABSOLUTE = """
        local function valid(k,t) local v=redis.call('TYPE',k).ok; return v=='none' or v==t end
        if not valid(KEYS[2],'hash') or not valid(KEYS[3],'string') then return 0 end
        if redis.call('HGET',KEYS[1],'period')~=ARGV[1] or redis.call('HGET',KEYS[1],'cycle')~=ARGV[2] or redis.call('GET',KEYS[4])~=ARGV[5] then return 0 end
        local raw=redis.call('GET',KEYS[3]) or '0'; local seq=tonumber(raw); local value=tonumber(ARGV[4])
        if not string.match(raw,'^%d+$') or not seq or seq>=9007199254740990 or not value or value~=value or value<0 or value>1e15 then return 0 end
        redis.call('HSET',KEYS[2],ARGV[3],ARGV[4]); return redis.call('INCR',KEYS[3])
        """;
    // Atomic gameplay delta and optional directional kill cooldown. No retry on uncertain response.
    static final String DELTA = """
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
        """;
}
