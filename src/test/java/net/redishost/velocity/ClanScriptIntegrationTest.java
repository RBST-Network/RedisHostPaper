package net.redishost.velocity;

import java.io.*;
import java.nio.file.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;

public final class ClanScriptIntegrationTest {
    static final String PREFIX="rbstclans:test:4a20c891-cc34-4e74-bdee-1ed249552732",F=PREFIX+":fence",P=PREFIX+":team:";
    static final String A="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",B="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb",C="cccccccc-cccc-cccc-cccc-cccccccccccc",D="dddddddd-dddd-dddd-dddd-dddddddddddd";
    static final LogSink LOG=new LogSink(){public void info(String m,Object...a){}public void warn(String m,Object...a){}public void error(String m,Throwable t){throw new AssertionError(t);}};
    static RedisDataStore store; static String probe,snapshot,chat,kernel;static int checks;
    static Object read(InputStream in)throws Exception{int type=in.read();String head=Resp.readLine(in);return switch(type){case '+'->head;case '-'->"ERROR:"+head;case ':'->Long.parseLong(head);case '$'->{int n=Integer.parseInt(head);if(n<0)yield null;byte[] a=in.readNBytes(n);if(in.read()!=13||in.read()!=10)throw new AssertionError();yield new String(a,StandardCharsets.ISO_8859_1);}case '*'->{int n=Integer.parseInt(head);List<Object> a=new ArrayList<>();for(int i=0;i<n;i++)a.add(read(in));yield a;}default->throw new AssertionError("bad RESP "+type);};}
    static Object cmd(String... args){try{return read(new ByteArrayInputStream(store.execute(3,Resp.commandFromStrings(Arrays.asList(args)),true).bytes()));}catch(Exception e){throw new AssertionError(e);}}
    static void eq(Object got,Object want){checks++;if(!Objects.equals(got,want))throw new AssertionError("wanted "+want+" got "+got);}
    static String op(){return UUID.randomUUID().toString();}
    static Object mutation(String id,String action,String clan,String actor,String target,String rev,String v){return cmd("EVAL",kernel,"1",F,"1",id,action,clan,actor,target,rev,v);}
    static Object m(String action,String clan,String actor,String target,int rev,String v){return mutation(op(),action,clan,actor,target,Integer.toString(rev),v);}
    static Object m(String action,String clan,String actor,String target,int rev){return m(action,clan,actor,target,rev,"");}
    static String script(String n)throws Exception{return Files.readString(Path.of("src/main/resources/clan-scripts/"+n+".lua"),StandardCharsets.ISO_8859_1);}
    public static void main(String[] ignored)throws Exception{
        probe=script("probe");snapshot=script("clan_snapshot_staging");chat=script("clan_chat_roster_staging");kernel=script("clan_join_staging");
        Path dir=Files.createTempDirectory("rbst-clan-redis-");Files.writeString(dir.resolve("config.yml"),"redis:\n  bind-host: 127.0.0.1\n  password: test\n  databases: 16\npersistence:\n  use-aof: true\n  appendfsync: always\n  snapshot-enabled: true\nsafety:\n  require-password: false\n  maxmemory-mb: 128\nrecovery:\n  async-startup-load: false\n");
        RedisHostConfig cfg=RedisHostConfig.load(dir);store=new RedisDataStore(LOG,cfg,dir);store.load();
        eq(cmd("EVAL",probe,"1",F),List.of("RBST_CLAN_PROBE","none",List.of(1L,2L)));
        eq(cmd("EVAL",snapshot,"1",F,"1"),"FENCED");eq(m("CREATE","Alpha",A,A,0),"FENCED");eq(cmd("SCAN","0","MATCH",PREFIX+":*","COUNT","256"),List.of("0",List.of()));
        eq(cmd("SET",F,"TEST:1","NX"),"OK");eq(cmd("SET",F,"TEST:2","NX"),null);eq(cmd("EVAL",probe,"1",F),List.of("RBST_CLAN_PROBE","string",List.of(1L,2L)));
        eq(cmd("EVAL",snapshot,"1",F,"1"),List.of(List.of(),List.of(),List.of()));eq(cmd("EVAL",chat,"1",F,"1",A),"NOT_MEMBER");
        eq(cmd("EVAL",probe,"1","production:fence"),"BAD_ARGUMENTS");eq(cmd("EVAL",probe+" ","1",F).toString().startsWith("ERROR:ERR unsupported"),true);
        String id=op();eq(mutation(id,"CREATE","Alpha",A,A,"0",""),"OK:1");eq(mutation(id,"CREATE","Alpha",A,A,"0",""),"REPLAY:OK:1");eq(mutation(id,"CREATE","Other",A,A,"0",""),"OPERATION_ID_REUSED");eq(m("CREATE","alpha",C,C,0),"NAME_TAKEN");eq(m("CREATE","Beta",B,B,0),"OK:1");
        eq(m("INVITE","Alpha",A,C,1),"OK:2");eq(m("INVITE","Beta",B,C,1),"OK:2");
        ExecutorService pool=Executors.newFixedThreadPool(2);try{var x=pool.submit(()->m("ACCEPT","Alpha",C,C,2));var y=pool.submit(()->m("ACCEPT","Beta",C,C,2));List<Object> res=List.of(x.get(),y.get());eq(res.stream().filter(v->v.toString().startsWith("OK:")).count(),1L);}finally{pool.shutdown();}
        String chosen=(String)cmd("HGET",P+"membership",C),owner=chosen.equals("Alpha")?A:B,other=chosen.equals("Alpha")?"Beta":"Alpha";eq(cmd("HGET",P+"invites:"+other,C),null);eq(cmd("HGET",P+"roles:"+chosen,C),"Member");eq(cmd("HGET",P+"core:"+chosen,"native-revision"),"3");eq(cmd("HGET",P+"core:"+other,"native-revision"),"3");
        var roster=(List<?>)cmd("EVAL",chat,"1",F,"1",C);eq(roster.get(1),chosen);eq(new HashSet<>((List<?>)roster.get(2)),Set.of(owner,C));eq(((List<?>)((List<?>)cmd("EVAL",snapshot,"1",F,"1")).get(2)).size(),2);
        eq(m("SET_PVP",chosen,C,C,3,"true"),"FORBIDDEN");eq(m("PROMOTE",chosen,owner,C,3),"OK:4");eq(m("DEMOTE",chosen,owner,C,4),"OK:5");eq(m("SET_DISPLAY",chosen,owner,owner,5,"&aHi"),"OK:6");eq(m("SET_HOME",chosen,owner,owner,6,"na|"+A+"|world|1|2|3|0|0"),"OK:7");eq(m("CLEAR_HOME",chosen,owner,owner,7),"OK:8");eq(m("SET_PVP",chosen,owner,owner,8,"true"),"OK:9");eq(m("SET_PROFILE",chosen,owner,owner,9,"Lowest"),"OK:10");eq(cmd("HGET",P+"homeperms:"+chosen,C),"Chest-Access");eq(m("SET_PERMISSION",chosen,owner,C,10,"Block + Container Access"),"OK:11");eq(m("REQUEST",chosen,D,D,11),"OK:12");eq(m("DENY_REQUEST",chosen,owner,D,12),"OK:13");eq(m("REQUEST",chosen,D,D,13),"OK:14");eq(m("CANCEL_REQUEST",chosen,D,D,14),"OK:15");eq(m("REQUEST",chosen,D,D,15),"OK:16");eq(m("APPROVE",chosen,owner,D,16),"OK:17");eq(m("KICK",chosen,owner,D,17),"OK:18");eq(m("INVITE",chosen,owner,D,18),"OK:19");eq(m("REVOKE",chosen,D,D,19),"OK:20");eq(m("SET_FINDER",chosen,owner,owner,20,"Open to All"),"OK:21");eq(m("OPEN_JOIN",chosen,D,D,21),"OK:22");eq(m("TRANSFER",chosen,owner,C,22),"OK:23");eq(cmd("HGET",P+"role",C),"Owner");eq(m("LEAVE",chosen,C,C,23),"OK:24");eq(cmd("HGET",P+"role",owner),"Owner");eq(m("DISBAND",chosen,owner,owner,24),"OK:25");eq(cmd("HGET",P+"membership",D),null);eq(m("CREATE",chosen,D,D,0),"NAME_RETIRED_OR_DIRTY");
        eq(cmd("SET",F,"TEST:2"),"OK");eq(m("CREATE","Gamma",D,D,0),"FENCED");eq(cmd("SET",F,"TEST:1"),"OK");eq(m("CREATE","Gamma",D,D,0),"OK:1");eq(cmd("SET",P+"invites:Gamma","wrongtype"),"OK");eq(m("INVITE","Gamma",D,C,1),"INVALID_SCHEMA");eq(cmd("EVAL",snapshot,"1",F,"1"),"ERROR:ERR INVALID_SCHEMA");eq(cmd("DEL",P+"invites:Gamma"),1L);
        store.flushAof();Path replay=Files.createTempDirectory("rbst-clan-aof-");Files.copy(dir.resolve("config.yml"),replay.resolve("config.yml"));Files.copy(dir.resolve(cfg.aofFile),replay.resolve(cfg.aofFile));store.close();store=new RedisDataStore(LOG,RedisHostConfig.load(replay),replay);store.load();eq(cmd("HGET",P+"membership",D),"Gamma");eq(cmd("HGET",P+"core:"+chosen,"exists"),"false");eq(cmd("HGET",P+"core:Gamma","native-revision"),"1");eq(mutation(id,"CREATE","Alpha",A,A,"0",""),"REPLAY:OK:1");eq(((List<?>)((List<?>)cmd("EVAL",snapshot,"1",F,"1")).get(2)).size(),2);store.close();System.out.println("PASS: "+checks+" clan protocol, membership, authorization, replay, snapshot, AOF recovery assertions");
    }
}
