package net.robblestone.rbstsync;

import java.util.List;
import java.util.Locale;
import java.util.function.Function;

/** Fixed read-only probes and single-key NX initialization. Never echo Redis-supplied text. */
final class ClanFixtureDiagnostics {
    static final String CONFIRM = "DEDICATED_DISPOSABLE_REDIS_ONLY";
    static final String PROBE = "return {'RBST_CLAN_PROBE',redis.call('TYPE',KEYS[1]).ok,{1,2}}";
    static final class Failure extends IllegalStateException {
        Failure(String code) { super(code); }
    }
    static String fence(Function<String[],Object> cmd,String key,String epoch) {
        Object type=cmd.apply(new String[]{"TYPE",key});
        if ("none".equals(type)) return "MISSING";
        if (!"string".equals(type)) return "WRONG_TYPE";
        Object value=cmd.apply(new String[]{"GET",key});
        return ("TEST:"+epoch).equals(value)?"MATCH":"WRONG_VALUE";
    }
    static boolean lua(Function<String[],Object> cmd,String key) {
        Object out=cmd.apply(new String[]{"EVAL",PROBE,"1",key});
        return out instanceof List<?> l && l.size()==3 && "RBST_CLAN_PROBE".equals(l.get(0))
            && l.get(1) instanceof String && l.get(2) instanceof List<?> a && a.size()==2
            && Long.valueOf(1).equals(a.get(0)) && Long.valueOf(2).equals(a.get(1));
    }
    static String initialize(Function<String[],Object> cmd,String prefix,String epoch) {
        String key=prefix+":fence";
        String state=fence(cmd,key,epoch);
        if (!"MISSING".equals(state)) return "MATCH".equals(state)?"ALREADY_INITIALIZED":"REFUSED_FENCE_"+state;
        if (!lua(cmd,key)) return "REFUSED_LUA_REPLY";
        // A missing fence on an existing namespace is not a new fixture. Refuse rather than reactivate it.
        String cursor="0";
        for(int i=0;i<128;i++) {
            Object result=cmd.apply(new String[]{"SCAN",cursor,"MATCH",prefix+":*","COUNT","256"});
            if(!(result instanceof List<?> row)||row.size()!=2||!(row.get(0) instanceof String next)||!next.matches("[0-9]{1,20}")||!(row.get(1) instanceof List<?> keys)) return "REFUSED_SCAN_REPLY";
            if(!keys.isEmpty()) return "REFUSED_NAMESPACE_NOT_EMPTY";
            cursor=next;
            if("0".equals(cursor)) {
                Object reply=cmd.apply(new String[]{"SET",key,"TEST:"+epoch,"NX"});
                if("OK".equals(reply)) return "MATCH".equals(fence(cmd,key,epoch))?"INITIALIZED":"INITIALIZATION_NOT_CONFIRMED";
                // Another administrator may have initialized the fence concurrently. Never overwrite.
                return "MATCH".equals(fence(cmd,key,epoch))?"ALREADY_INITIALIZED":"REFUSED_CONCURRENT_FENCE";
            }
        }
        return "REFUSED_SCAN_LIMIT";
    }
    static String snapshotFailure(Object reply) {
        if("FENCED".equals(reply)) return "SNAPSHOT_FENCED";
        if("BAD_ARGUMENTS".equals(reply)) return "SNAPSHOT_BAD_ARGUMENTS";
        return "SNAPSHOT_BAD_REPLY";
    }
    static String safeError(Throwable e) {
        for(int i=0;e!=null && i<12;i++,e=e.getCause()) {
            if(e instanceof Failure) return e.getMessage();
            if(e instanceof java.net.ConnectException) return "TCP_CONNECTION_REFUSED";
            if(e instanceof java.net.SocketTimeoutException) return "SOCKET_TIMEOUT";
            if(e instanceof java.net.UnknownHostException) return "DNS_FAILURE";
            if(e instanceof RedisSyncClient.RedisError) {
                String m=String.valueOf(e.getMessage()).toUpperCase(Locale.ROOT);
                if(m.contains("UNKNOWN COMMAND") || m.contains("UNSUPPORTED COMMAND")) return "REDIS_COMMAND_UNSUPPORTED";
                if(m.contains("NOPERM") || m.contains("NOAUTH") || m.contains("WRONGPASS")) return "REDIS_AUTH_OR_PERMISSION";
                for(String code:List.of("INVALID_SCHEMA","SNAPSHOT_LIMIT","INVALID_NAME","INVALID_INVITE_INDEX","INVALID_REQUEST_INDEX","WRONGTYPE")) if(m.contains(code)) return code;
            }
        }
        return "STORAGE_OR_PROTOCOL_ERROR";
    }
}
