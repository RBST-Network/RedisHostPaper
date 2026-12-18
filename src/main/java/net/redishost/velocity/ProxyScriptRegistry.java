package net.redishost.velocity;

/** Exact scripts from RBSTRedisServer RedisBridge. No general Lua interpreter. */
final class ProxyScriptRegistry {
    enum Kind { CLAIM, REFRESH, RELEASE, CONSUME_PENDING }
    static final String CLAIM = "local old=redis.call('GET',KEYS[1]); redis.call('SETEX',KEYS[1],ARGV[1],ARGV[2]); return old";
    static final String REFRESH = "local old=redis.call('GET',KEYS[1]); if not old or string.sub(old,1,string.len(ARGV[3])+1)==ARGV[3]..'|' then return redis.call('SETEX',KEYS[1],ARGV[1],ARGV[2]) end; return 0";
    static final String RELEASE = "local old=redis.call('GET',KEYS[1]); if old and string.sub(old,1,string.len(ARGV[1])+1)==ARGV[1]..'|' then return redis.call('DEL',KEYS[1]) end; return 0";
    static final String CONSUME_PENDING = "local v=redis.call('GET',KEYS[1]); if v then redis.call('DEL',KEYS[1]) end; return v";

    static Kind identify(String script) {
        return switch (script) {
            case CLAIM -> Kind.CLAIM;
            case REFRESH -> Kind.REFRESH;
            case RELEASE -> Kind.RELEASE;
            case CONSUME_PENDING -> Kind.CONSUME_PENDING;
            default -> null;
        };
    }
}
