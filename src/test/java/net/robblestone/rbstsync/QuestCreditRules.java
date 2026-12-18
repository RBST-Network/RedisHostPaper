package net.robblestone.rbstsync;

import java.time.*;
import java.util.UUID;

final class QuestCreditRules {
    static final ZoneId EASTERN=ZoneId.of("America/New_York");
    record Credit(LocalDate day,long completedAt){}
    static Credit validate(UUID player,String id,long completedAt,long now){
        if(player==null||id==null||id.length()>100)return null;
        String[] parts=id.split(":",-1);
        if(parts.length!=4||!player.toString().equals(parts[0])||!parts[2].matches("[0-7]")||!"teamtop".equals(parts[3]))return null;
        try{
            LocalDate day=LocalDate.parse(parts[1]);
            if(!day.toString().equals(parts[1]))return null;
            LocalDate today=Instant.ofEpochMilli(now).atZone(EASTERN).toLocalDate();
            if(day.isAfter(today)||day.isBefore(today.minusDays(30)))return null;
            long start=day.atStartOfDay(EASTERN).toInstant().toEpochMilli();
            long end=day.plusDays(1).atStartOfDay(EASTERN).toInstant().toEpochMilli();
            // Legacy rows have no timestamp. Midnight is conservative at a cycle boundary.
            if(completedAt==0)completedAt=start;
            if(completedAt<start||completedAt>=end||completedAt>now)return null;
            return new Credit(day,completedAt);
        }catch(DateTimeException e){return null;}
    }
    // Atomic relative to other Redis operations. Check types and numeric bounds before any write.
    static final String LUA="""
        local function kind(k) return redis.call('TYPE',k).ok end
        local function valid(k,t) local v=kind(k); return v=='none' or v==t end
        if not valid(KEYS[4],'hash') then return {-1} end
        if redis.call('HEXISTS',KEYS[4],ARGV[1])==1 then return {2} end
        if kind(KEYS[1])~='hash' or not valid(KEYS[2],'hash') or not valid(KEYS[3],'string') then return {-1} end
        if redis.call('GET',KEYS[5])~=ARGV[5] then return {0} end
        if redis.call('HGET',KEYS[1],'period')~=ARGV[2] or redis.call('HGET',KEYS[1],'cycle')~=ARGV[3] then return {0} end
        local reset=tonumber(redis.call('HGET',KEYS[1],'reset-at'))
        if not reset or reset<=0 or tonumber(ARGV[4])<reset then return {0} end
        local raw=redis.call('HGET',KEYS[2],ARGV[6]) or '0'
        local score=tonumber(raw)
        local seqRaw=redis.call('GET',KEYS[3]) or '0'
        local seq=tonumber(seqRaw)
        if not score or score<0 or score~=math.floor(score) or score>=1000000000 then return {-1} end
        if not string.match(seqRaw,'^%d+$') or not seq or seq>=9007199254740990 then return {-1} end
        local value=score+1
        redis.call('HSET',KEYS[2],ARGV[6],string.format('%.0f',value))
        local next=seq+1
        redis.call('SET',KEYS[3],string.format('%.0f',next))
        redis.call('HSET',KEYS[4],ARGV[1],ARGV[3])
        redis.call('EXPIRE',KEYS[4],3888000)
        return {1,next,value}
        """;
}
