package net.redishost.velocity;

import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Function;

/** R9 compatibility handlers. Runs under RedisDataStore monitor. Writes are staged in a
 * copy-on-write overlay and committed as one AOF record; never executes supplied code. */
final class ClanScripts {
    static final String FULL="Block + Spawner + Container Access", MEMBER="Block + Container Access", CHEST="Chest-Access";
    static final Set<String> ROLES=Set.of("Owner","Admin","Member");
    static final Set<String> PERMS=Set.of(CHEST,FULL,"Block + Spawner Access",MEMBER,"Spawner + Container Access");
    static final Map<String,String> STAFF=Map.of("STAFF_CREATE","CREATE","STAFF_ADD","ADMIN_ADD","STAFF_REMOVE","KICK","STAFF_TRANSFER","TRANSFER","STAFF_PROMOTE","PROMOTE","STAFF_DEMOTE","DEMOTE","STAFF_DISBAND","DISBAND","STAFF_PVP","SET_PVP","STAFF_CLEAR_HOME","CLEAR_HOME","STAFF_CLEAR_INVITES","ADMIN_CLEAR_INVITES");
    static final List<String> KINDS=List.of("core","members","roles","homeperms","invites","finder-requests","former-members");
    static boolean eq(String a,String b){return Objects.equals(a,b);}
    static boolean uuid(String s){return s!=null&&s.matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");}
    static boolean name(String s){return s!=null&&s.length()<=12&&s.matches("[A-Za-z0-9_\\-]+");}
    static boolean rev(String s){return s!=null&&s.matches("[0-9]{1,12}")&&Long.parseLong(s)<999999999999L;}
    static String next(String s){return Long.toString(Long.parseLong(s)+1);}
    static boolean control(String s){return s.chars().anyMatch(c->c<32||c==127);}
    static byte[] b(String s){return Resp.bulk(s);}
    static byte[] array(byte[]... rows){return Resp.mixedArray(Arrays.asList(rows));}
    static RedisReply bulk(String s){return RedisReply.bulk(s);}
    static final class Tx {
        final Function<String,RedisValue> read; final String prefix;
        final Map<String,RedisValue> writes=new LinkedHashMap<>();
        Tx(Function<String,RedisValue> read,String prefix){this.read=read;this.prefix=prefix;}
        RedisValue raw(String k){if(!k.startsWith(prefix+":"))throw new IllegalArgumentException("TEST_NAMESPACE_REQUIRED");return writes.containsKey(k)?writes.get(k):read.apply(k);}
        String type(String k){RedisValue v=raw(k);return v==null?"none":v.type();}
        String get(String k){RedisValue v=raw(k);if(v==null)return null;if(!(v instanceof RedisValue.StringVal s))throw new IllegalArgumentException("WRONGTYPE");return new String(s.value,StandardCharsets.ISO_8859_1);}
        boolean hashOk(String k){return Set.of("none","hash").contains(type(k));}
        Map<String,String> hash(String k){RedisValue v=raw(k);if(v==null)return Map.of();if(!(v instanceof RedisValue.HashVal h))throw new IllegalArgumentException("INVALID_SCHEMA");return h.map;}
        String h(String k,String f){return hash(k).get(f);}
        int len(String k){return hash(k).size();}
        List<String> keys(String k){return new ArrayList<>(hash(k).keySet());}
        void set(String k,String v){raw(k);writes.put(k,new RedisValue.StringVal(v));}
        void del(String k){raw(k);writes.put(k,null);}
        RedisValue.HashVal edit(String k){RedisValue v=raw(k);if(v!=null&&!(v instanceof RedisValue.HashVal))throw new IllegalArgumentException("INVALID_SCHEMA");if(writes.containsKey(k)&&v!=null)return (RedisValue.HashVal)v;RedisValue.HashVal h=v==null?new RedisValue.HashVal():(RedisValue.HashVal)v.copy();writes.put(k,h);return h;}
        void hset(String k,String... a){RedisValue.HashVal h=edit(k);for(int i=0;i<a.length;i+=2)h.map.put(a[i],a[i+1]);}
        void hdel(String k,String f){if(!hash(k).containsKey(f))return;RedisValue.HashVal h=edit(k);h.map.remove(f);if(h.map.isEmpty())del(k);}
        byte[] row(String k,int cap){if(!hashOk(k))throw new IllegalArgumentException("INVALID_SCHEMA");if(len(k)>cap)throw new IllegalArgumentException("SNAPSHOT_LIMIT");List<String> a=new ArrayList<>();hash(k).forEach((f,v)->{a.add(f);a.add(v);});return Resp.array(a);}
    }
    record Result(RedisReply reply, Map<String,RedisValue> writes) {}
    static Result run(ClanScriptRegistry.Kind kind, List<String> keys, List<String> args, Function<String,RedisValue> read){
        if(keys.size()!=1)return new Result(bulk("BAD_ARGUMENTS"),Map.of());
        String fence=keys.getFirst();
        if(!fence.matches("rbstclans:test:[0-9a-f-]+:fence"))return new Result(bulk(kind==ClanScriptRegistry.Kind.MUTATE?"TEST_NAMESPACE_REQUIRED":"BAD_ARGUMENTS"),Map.of());
        String root=fence.substring(0,fence.length()-6);Tx t=new Tx(read,root);
        if(kind==ClanScriptRegistry.Kind.PROBE){if(!args.isEmpty())return new Result(bulk("BAD_ARGUMENTS"),Map.of());return new Result(RedisReply.raw(array(b("RBST_CLAN_PROBE"),b(t.type(fence)),array(Resp.integer(1),Resp.integer(2)))),Map.of());}
        int n=switch(kind){case SNAPSHOT->1;case CHAT->2;case MUTATE->8;default->0;};
        if(args.size()!=n)return new Result(bulk("BAD_ARGUMENTS"),Map.of());
        if(kind==ClanScriptRegistry.Kind.MUTATE){String clan=args.get(3);if(!uuid(args.get(1))||!uuid(args.get(4))||!uuid(args.get(5))||clan.length()<3||clan.length()>12||clan.chars().anyMatch(c->Character.isWhitespace(c)||c<32||c==127||c=='&')||clan.contains("\u00c2\u00a7")||clan.contains("\u00a7")||clan.equalsIgnoreCase("n/a")||!args.get(0).matches("[0-9]+")||!args.get(6).matches("[0-9]+"))return new Result(bulk("BAD_ARGUMENTS"),Map.of());}
        if(!t.type(fence).equals("string")||!eq(t.get(fence),"TEST:"+args.getFirst()))return new Result(bulk("FENCED"),Map.of());
        String p=root+":team:";
        RedisReply reply=switch(kind){case SNAPSHOT->snapshot(t,p);case CHAT->chat(t,p,args.get(1));case MUTATE->bulk(new Mutation(t,root,args).run());default->throw new IllegalStateException();};
        return new Result(reply,t.writes);
    }
    static RedisReply snapshot(Tx t,String p){
        t.row(p+"index",100);byte[] members=t.row(p+"membership",2000),roles=t.row(p+"role",2000);List<byte[]> rows=new ArrayList<>();
        for(String name:t.keys(p+"index")){if(!name(name))throw new IllegalArgumentException("INVALID_NAME");List<byte[]> row=new ArrayList<>();row.add(b(name));for(String k:KINDS)row.add(t.row(p+k+":"+name,k.equals("former-members")?2000:256));
            for(var e:t.hash(p+"invites:"+name).entrySet())if(!eq(t.h(p+"player-invites:"+e.getKey(),name),e.getValue()))throw new IllegalArgumentException("INVALID_INVITE_INDEX");
            for(String id:t.keys(p+"finder-requests:"+name))if(!eq(t.h(p+"finder-request-owner",id),name))throw new IllegalArgumentException("INVALID_REQUEST_INDEX");rows.add(Resp.mixedArray(row));}
        return RedisReply.raw(array(members,roles,Resp.mixedArray(rows)));
    }
    static RedisReply chat(Tx t,String p,String sender){String clan=t.h(p+"membership",sender);if(!name(clan)||eq(clan,"N/A"))return bulk("NOT_MEMBER");String core=p+"core:"+clan,m=p+"members:"+clan,id=t.h(core,"clan-id");if(id==null||!eq(t.h(core,"exists"),"true")||!eq(t.h(m,sender),"true")||t.len(m)>100)return bulk("INVALID_SCHEMA");List<String> recipients=t.keys(m);for(String v:recipients)if(!eq(t.h(m,v),"true")||!eq(t.h(p+"membership",v),clan))return bulk("INVALID_SCHEMA");return RedisReply.raw(array(b(id),b(clan),Resp.array(recipients)));}
    static final class Mutation {
        final Tx t;final String p,epoch,op,clan,actor,target,revision,value,fingerprint,receipt,index,membership,globalroles,core,members,roles,perms,invites,incoming,requests,owners,former,grKey;
        String action,gr,owner;boolean admin;
        Mutation(Tx t,String root,List<String> a){this.t=t;p=root+":team:";epoch=a.get(0);op=a.get(1);action=a.get(2);clan=a.get(3);actor=a.get(4);target=a.get(5);revision=a.get(6);value=a.get(7);receipt=root+":operation:"+op;fingerprint=String.join("|",epoch,action,clan,actor,target,revision,value.length()+":"+value);index=p+"index";membership=p+"membership";globalroles=p+"role";core=p+"core:"+clan;members=p+"members:"+clan;roles=p+"roles:"+clan;perms=p+"homeperms:"+clan;invites=p+"invites:"+clan;incoming=p+"player-invites:"+target;requests=p+"finder-requests:"+clan;owners=p+"finder-request-owner";former=p+"former-members:"+clan;grKey=p+"publication-revision";}
        String h(String k,String f){return t.h(k,f);}boolean is(String k,String f,String v){return eq(h(k,f),v);}boolean free(String id){String v=h(membership,id);return v==null||v.equals("N/A");}
        boolean staff(String id){String r=h(roles,id);return is(membership,id,clan)&&is(members,id,"true")&&(eq(r,"Owner")||eq(r,"Admin"))&&is(globalroles,id,r);}
        String result(String s){t.set(receipt,fingerprint+"|"+s);return s;}
        String bump(){String r=next(revision);t.hset(core,"native-revision",r);t.set(grKey,next(gr));return result("OK:"+r);}
        boolean validMember(String id){String role=h(roles,id);return uuid(id)&&is(members,id,"true")&&is(membership,id,clan)&&role!=null&&ROLES.contains(role)&&is(globalroles,id,role);}
        String permission(String role,String profile){return eq(role,"Member")?(eq(profile,"Lowest")?CHEST:MEMBER):FULL;}
        String run(){
            if(value.length()>384||control(value))return "BAD_VALUE";
            if(!Set.of("none","string").contains(t.type(receipt)))return "INVALID_SCHEMA";
            String old=t.get(receipt);if(old!=null)return old.startsWith(fingerprint+"|")?"REPLAY:"+old.substring(fingerprint.length()+1):"OPERATION_ID_REUSED";
            admin=action.startsWith("STAFF_");if(admin){action=STAFF.get(action);if(action==null)return "UNKNOWN_ACTION";}else if(action.startsWith("ADMIN_"))return "FORBIDDEN";
            for(String k:List.of(index,membership,globalroles,core,members,roles,perms,invites,incoming,requests,owners,former))if(!t.hashOk(k))return "INVALID_SCHEMA";
            if(!Set.of("none","string").contains(t.type(grKey)))return "INVALID_SCHEMA";
            gr=Objects.requireNonNullElse(t.get(grKey),"0");if(!rev(gr))return "INVALID_SCHEMA";if(!rev(revision))return "BAD_REVISION";
            if(action.equals("CREATE"))return create();
            if(!is(core,"exists","true")||h(index,clan)==null)return result("MISSING");if(!is(core,"native-revision",revision))return result("STALE");
            if(t.len(members)>100||t.len(invites)>256||t.len(requests)>256)return result("SCHEMA_LIMIT");
            owner=h(core,"owner");if(!uuid(owner)||!is(members,owner,"true")||!is(roles,owner,"Owner")||!is(globalroles,owner,"Owner")||!is(membership,owner,clan))return result("INVALID_OWNER");
            return switch(action){case "INVITE"->invite();case "REVOKE"->revoke();case "ACCEPT","OPEN_JOIN","APPROVE","ADMIN_ADD"->join();case "CANCEL_REQUEST","DENY_REQUEST"->cancelRequest();case "TRANSFER","PROMOTE","DEMOTE"->role();case "SET_HOME","CLEAR_HOME"->home();case "SET_FINDER","SET_PVP","SET_PROFILE","SET_PERMISSION","SET_DISPLAY"->settings();case "KICK","LEAVE","DISBAND"->remove();case "ADMIN_CLEAR_INVITES"->clearInvites();case "REQUEST"->request();default->"UNKNOWN_ACTION";};
        }
        String create(){if((!admin&&!eq(actor,target))||!eq(revision,"0")||!free(target))return result("FORBIDDEN");if(!name(clan))return result("BAD_NAME");if(t.len(index)>=100)return result("DIRECTORY_LIMIT");for(String n:t.keys(index))if(n.equalsIgnoreCase(clan))return result("NAME_TAKEN");for(String k:List.of(core,members,roles,perms,invites,requests,former))if(t.len(k)!=0)return result("NAME_RETIRED_OR_DIRTY");if(h(globalroles,target)!=null)return result("INVALID_SCHEMA");if(t.len(incoming)>0||h(owners,target)!=null)return result("CLEAR_PENDING_INVITES_AND_REQUEST_FIRST");t.hset(index,clan,"1");t.hset(core,"exists","true","owner",target,"clan-id",op,"displayname",clan,"finder-mode","Request to Join","base-permission-profile","Default","pvp","false");t.hset(membership,target,clan);t.hset(globalroles,target,"Owner");t.hset(members,target,"true");t.hset(roles,target,"Owner");t.hset(perms,target,FULL);return bump();}
        String invite(){if(!staff(actor))return result("FORBIDDEN");if(eq(actor,target)||!free(target))return result("ALREADY_MEMBER");if(t.len(members)>=10)return result("FULL");String a=h(invites,target),b=h(incoming,clan);if(a!=null||b!=null)return result(eq(a,b)?"ALREADY_INVITED":"INVALID_INVITE_INDEX");t.hset(invites,target,actor);t.hset(incoming,clan,actor);return bump();}
        String revoke(){if(!staff(actor)&&!eq(actor,target))return result("FORBIDDEN");String a=h(invites,target);if(a==null||!is(incoming,clan,a))return result("NO_INVITE");t.hdel(invites,target);t.hdel(incoming,clan);return bump();}
        boolean touch(String n,Map<String,String> touched){if(eq(n,clan)||touched.containsKey(n))return true;String k=p+"core:"+n;if(!t.hashOk(k))return false;String r=h(k,"native-revision");if(!rev(r)||!is(k,"exists","true"))return false;touched.put(n,next(r));return true;}
        String join(){if(!free(target))return result("ALREADY_MEMBER");if(t.len(members)>=10)return result("FULL");switch(action){case "ACCEPT"->{if(!eq(actor,target))return result("FORBIDDEN");String sender=h(invites,target);if(sender==null||!is(incoming,clan,sender)||!staff(sender))return result("NO_VALID_INVITE");}case "OPEN_JOIN"->{if(!eq(actor,target)||!is(core,"finder-mode","Open to All"))return result("FORBIDDEN");}case "APPROVE"->{if(!staff(actor)||!is(core,"finder-mode","Request to Join")||h(requests,target)==null||!is(owners,target,clan))return result("FORBIDDEN");}}
            List<String> other=t.keys(incoming);if(other.size()>256)return result("TOO_MANY_INVITES");Map<String,String> touched=new HashMap<>();for(String n:other){if(!touch(n,touched)||!t.hashOk(p+"invites:"+n))return result("INVALID_SCHEMA");if(!eq(h(p+"invites:"+n,target),h(incoming,n)))return result("INVALID_INVITE_INDEX");}String requestClan=h(owners,target);if(requestClan!=null&&(!t.hashOk(p+"finder-requests:"+requestClan)||!touch(requestClan,touched)||h(p+"finder-requests:"+requestClan,target)==null))return result("INVALID_SCHEMA");
            String perm=MEMBER,role="Member";if(action.equals("ADMIN_ADD")){if(!eq(value,"Member")&&!eq(value,"Admin"))return result("BAD_VALUE");role=value;if(eq(value,"Admin"))perm=FULL;}if(action.equals("OPEN_JOIN")||(action.equals("ACCEPT")&&is(core,"base-permission-profile","Lowest")))perm=CHEST;
            t.hset(membership,target,clan);t.hset(globalroles,target,role);t.hset(members,target,"true");t.hset(roles,target,role);t.hset(perms,target,perm);t.hdel(former,target);for(String n:other)t.hdel(p+"invites:"+n,target);t.del(incoming);if(requestClan!=null)t.hdel(p+"finder-requests:"+requestClan,target);t.hdel(owners,target);t.hdel(requests,target);touched.forEach((n,r)->t.hset(p+"core:"+n,"native-revision",r));return bump();}
        String cancelRequest(){if((action.equals("CANCEL_REQUEST")&&!eq(actor,target))||(action.equals("DENY_REQUEST")&&!staff(actor)))return result("FORBIDDEN");if(h(requests,target)==null||!is(owners,target,clan))return result("NO_REQUEST");t.hdel(requests,target);t.hdel(owners,target);return bump();}
        String role(){if((!admin&&!eq(actor,owner))||eq(owner,target)||!is(membership,target,clan)||!is(members,target,"true")||!eq(h(roles,target),h(globalroles,target)))return result("FORBIDDEN");String r=h(roles,target),nr;if(!eq(r,"Member")&&!eq(r,"Admin"))return result("FORBIDDEN");if(action.equals("TRANSFER")){nr="Owner";t.hset(core,"owner",target);t.hset(roles,owner,"Admin");t.hset(globalroles,owner,"Admin");t.hset(perms,owner,FULL);}else if(action.equals("PROMOTE")&&eq(r,"Member"))nr="Admin";else if(action.equals("DEMOTE")&&eq(r,"Admin"))nr="Member";else return result("FORBIDDEN");t.hset(roles,target,nr);t.hset(globalroles,target,nr);t.hset(perms,target,permission(nr,h(core,"base-permission-profile")));return bump();}
        String home(){if(!admin&&(!staff(actor)||!eq(actor,target)))return result("FORBIDDEN");if(action.equals("CLEAR_HOME")){if(!value.isEmpty())return result("BAD_VALUE");t.hdel(core,"native-home");return bump();}String[] f=value.split("\\|",-1);if(f.length!=8||f[0].length()>64||!f[0].matches("[A-Za-z0-9_.-]+")||!uuid(f[1])||f[2].length()>64||!f[2].matches("[A-Za-z0-9_.-]+"))return result("BAD_HOME");double[] bounds={30000000,2048,30000000,360,90};for(int i=3;i<8;i++)try{double v=Double.parseDouble(f[i]);if(!Double.isFinite(v)||Math.abs(v)>bounds[i-3])return result("BAD_HOME");}catch(NumberFormatException e){return result("BAD_HOME");}t.hset(core,"native-home",value);return bump();}
        String settings(){if(!admin&&((action.equals("SET_DISPLAY")&&!eq(actor,owner))||(!action.equals("SET_DISPLAY")&&!staff(actor))))return result("FORBIDDEN");switch(action){case "SET_FINDER","SET_PROFILE"->{boolean finder=action.equals("SET_FINDER");if(finder?!Set.of("Open to All","Request to Join","Invite Only").contains(value):!Set.of("Lowest","Default").contains(value))return result("BAD_VALUE");List<String> ids=t.keys(members);for(String id:ids)if(!validMember(id))return result("INVALID_SCHEMA");boolean clear=finder&&is(core,"finder-mode","Request to Join")&&!eq(value,"Request to Join");List<String> reqs=t.keys(requests);if(clear)for(String id:reqs)if(!uuid(id)||!is(owners,id,clan))return result("INVALID_REQUEST_INDEX");String profile=finder?(eq(value,"Open to All")?"Lowest":"Default"):value;if(finder)t.hset(core,"finder-mode",value);t.hset(core,"base-permission-profile",profile);for(String id:ids)t.hset(perms,id,permission(h(roles,id),profile));if(clear){for(String id:reqs)t.hdel(owners,id);t.del(requests);}}case "SET_PVP"->{if(!Set.of("true","false").contains(value))return result("BAD_VALUE");t.hset(core,"pvp",value);}case "SET_DISPLAY"->{if(value.isEmpty()||value.length()>64)return result("BAD_VALUE");t.hset(core,"displayname",value);}case "SET_PERMISSION"->{if(!is(membership,target,clan)||!is(members,target,"true")||!is(roles,target,"Member")||!is(globalroles,target,"Member"))return result("FORBIDDEN");if(!PERMS.contains(value))return result("BAD_VALUE");t.hset(perms,target,value);}}return bump();}
        String remove(){String r=h(roles,target);if(!is(membership,target,clan)||!is(members,target,"true")||!is(globalroles,target,r)||r==null||!ROLES.contains(r))return result("FORBIDDEN");if(action.equals("LEAVE")&&!eq(actor,target))return result("FORBIDDEN");if(action.equals("DISBAND")&&((!admin&&!eq(actor,owner))||!eq(target,owner)))return result("FORBIDDEN");if(action.equals("KICK")&&!admin&&(eq(target,owner)||eq(actor,target)||!staff(actor)||(!eq(actor,owner)&&eq(r,"Admin"))))return result("FORBIDDEN");List<String> ids=t.keys(members);Collections.sort(ids);boolean disband=action.equals("DISBAND")||(eq(target,owner)&&ids.size()==1);String successor=null;for(String id:ids){String role=h(roles,id);if(!validMember(id)||(eq(role,"Owner")&&!eq(id,owner)))return result("INVALID_SCHEMA");if(!eq(id,target)&&(successor==null||(eq(role,"Admin")&&!is(roles,successor,"Admin"))))successor=id;}
            List<String> revoke=new ArrayList<>();for(String id:t.keys(invites)){String sender=h(invites,id);if(disband||eq(sender,target)){String k=p+"player-invites:"+id;if(!uuid(id)||!t.hashOk(k)||!is(k,clan,sender))return result("INVALID_INVITE_INDEX");revoke.add(id);}}List<String> reqs=t.keys(requests);if(disband){for(String id:reqs)if(!uuid(id)||!is(owners,id,clan))return result("INVALID_REQUEST_INDEX");if(t.len(membership)>2000)return result("SCHEMA_LIMIT");for(String id:t.keys(membership))if(is(membership,id,clan)&&!is(members,id,"true"))return result("INVALID_SCHEMA");}for(String id:revoke){t.hdel(p+"player-invites:"+id,clan);t.hdel(invites,id);}if(disband){for(String id:ids){t.hdel(membership,id);t.hdel(globalroles,id);}for(String id:reqs)t.hdel(owners,id);t.hdel(index,clan);for(String k:List.of(members,roles,perms,invites,requests,former))t.del(k);t.hset(core,"exists","false","tombstone","true");return bump();}if(eq(target,owner)){t.hset(core,"owner",successor);t.hset(roles,successor,"Owner");t.hset(globalroles,successor,"Owner");t.hset(perms,successor,FULL);}for(String k:List.of(membership,globalroles,members,roles,perms))t.hdel(k,target);t.hset(former,target,"true");return bump();}
        String clearInvites(){List<String> ids=t.keys(invites);for(String id:ids){String k=p+"player-invites:"+id;if(!uuid(id)||!t.hashOk(k)||!is(k,clan,h(invites,id)))return result("INVALID_INVITE_INDEX");}for(String id:ids)t.hdel(p+"player-invites:"+id,clan);t.del(invites);return bump();}
        String request(){if(!eq(actor,target)||!free(target)||!is(core,"finder-mode","Request to Join"))return result("FORBIDDEN");if(t.len(members)>=10)return result("FULL");if(h(owners,target)!=null)return result("ALREADY_REQUESTED");t.hset(requests,target,target);t.hset(owners,target,clan);return bump();}
    }
}
