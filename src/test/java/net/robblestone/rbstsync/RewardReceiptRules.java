package net.robblestone.rbstsync;

import java.util.*;

/** Stable receipt keys and atomic, fail-closed reward operations. No receipt TTL. */
final class RewardReceiptRules {
    private RewardReceiptRules() {}
    static boolean event(String s) { return s != null && s.matches("[a-z0-9_-]{1,64}"); }
    static boolean serial(String s) { return s != null && s.matches("[A-Za-z0-9_.-]{1,160}"); }
    static boolean uuid(String s) {
        try { return s != null && UUID.fromString(s).toString().equals(s); } catch (IllegalArgumentException e) { return false; }
    }
    static List<String> roster(String csv) {
        if (csv == null || csv.length() > 150) return List.of();
        List<String> ids = Arrays.asList(csv.split(",", -1));
        if (ids.isEmpty() || ids.size() > 4 || new HashSet<>(ids).size() != ids.size() || ids.stream().anyMatch(id -> !uuid(id))) return List.of();
        return ids.stream().sorted().toList();
    }
    static boolean ipKey(String s) { return s != null && s.matches("[a-f0-9._%/-]{1,128}"); }
    static long winnerCash(double balance) {
        if (!Double.isFinite(balance)) return -1;
        if (balance <= 0) return 0;
        return java.math.BigDecimal.valueOf(balance).multiply(new java.math.BigDecimal("0.15"))
            .min(java.math.BigDecimal.valueOf(500_000_000L)).longValue();
    }
    static final String CLAIM = """
        local t=redis.call('TYPE',KEYS[1]).ok
        if t~='none' and t~='hash' then return -1 end
        if redis.call('HSETNX',KEYS[1],ARGV[1],ARGV[2])==1 then return 1 end
        return 0
        """;
    // One atomic UUID claim across platforms. Bedrock does not read/write the IP ledger.
    // Legacy UUID and player snapshot flags remain authoritative; Java keeps its IP constraint.
    static final String DISCORD = """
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
        """;
    // Same IP may be reused only by its original UUID, and each milestone is unique across all IPs.
    static final String STARTER = """
        for i=1,2 do local t=redis.call('TYPE',KEYS[i]).ok; if t~='none' and t~='hash' then return -1 end end
        local owner=redis.call('HGET',KEYS[1],ARGV[1])
        if owner and owner~=ARGV[2] then return 0 end
        if redis.call('HEXISTS',KEYS[2],ARGV[3])==1 then return 0 end
        redis.call('HSET',KEYS[1],ARGV[1],ARGV[2])
        redis.call('HSET',KEYS[2],ARGV[3],ARGV[2])
        return 1
        """;
    // Historical IP conflicts are intentionally frozen, not silently assigned to the first imported backend.
    static final String IMPORT_IP = """
        local old=redis.call('HGET',KEYS[1],ARGV[1])
        if not old then redis.call('HSET',KEYS[1],ARGV[1],ARGV[2])
        elseif old~=ARGV[2] then redis.call('HSET',KEYS[1],ARGV[1],'CONFLICT') end
        return 1
        """;
    // Validate the entire roster, cycle, stat locks and sequence before writing any score.
    // Receipt and all winner credits commit in one Redis operation.
    static final String OFFICIAL_CLAN = """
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
        """;
}
