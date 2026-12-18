package net.redishost.velocity;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import java.io.*;
public final class QuestScriptIntegrationTest {
    static RedisDataStore store; static int checks;
    static Object cmd(String... a){try{return ClanScriptIntegrationTest.read(new ByteArrayInputStream(store.execute(2,List.of(a),true).bytes()));}catch(Exception e){throw new AssertionError(e);}}
    static void eq(Object a,Object b){checks++;if(!Objects.equals(a,b))throw new AssertionError("wanted "+b+" got "+a);}
    static String script(String n)throws Exception{return Files.readString(Path.of("src/main/resources/quest-scripts/"+n+".lua"));}
    static Object credit(String s,String id,String lock,String cycle,String time){return cmd("EVAL",s,"5","active","score","seq","receipt","lock",id,"diamond",cycle,time,lock,"uuid");}
    public static void main(String[] args)throws Exception{
        String snapshot=script("player_snapshot"),currency=script("currency_credit"),clan=script("clan_credit");
        Path dir=Files.createTempDirectory("quest-rh-"), recovered=Files.createTempDirectory("quest-rh-replay-");
        String config="redis:\n  bind-host: 127.0.0.1\n  password: test\n  databases: 16\npersistence:\n  use-aof: true\n  appendfsync: always\n  snapshot-enabled: true\nsafety:\n  require-password: false\n  maxmemory-mb: 128\nrecovery:\n  async-startup-load: false\n";
        Files.writeString(dir.resolve("config.yml"),config);Files.writeString(recovered.resolve("config.yml"),config);
        RedisHostConfig cfg=RedisHostConfig.load(dir);store=new RedisDataStore(ClanScriptIntegrationTest.LOG,cfg,dir);store.load();
        eq(cmd("EVAL",snapshot,"1","player","gold","vault-balance","gold","10","ts.gold","100","vault-balance","40","ts.vault-balance","100","updated-at","100","name","first"),1L);
        eq(cmd("EVAL",currency,"1","player","gold","15","200"),1L);
        eq(cmd("EVAL",currency,"1","player","vault-balance","15040","210"),1L);
        eq(cmd("EVAL",currency,"1","player","gold","20","200"),0L);
        eq(cmd("EVAL",snapshot,"1","player","gold","vault-balance","gold","10","ts.gold","100","guard.gold","10","vault-balance","40","ts.vault-balance","100","updated-at","100","name","second"),1L);
        eq(cmd("HGET","player","gold"),"15");eq(cmd("HGET","player","vault-balance"),"15040");eq(cmd("HGET","player","guard.gold"),"15");eq(cmd("HGET","player","updated-at"),"210");eq(cmd("HGET","player","name"),"second");
        eq(cmd("EVAL",snapshot,"1","player","gold","vault-balance","gold","16","ts.gold","220","updated-at","220"),1L);
        eq(cmd("HGET","player","gold"),"16");eq(cmd("EVAL",currency,"1","player","gold","17","219"),0L);
        eq(cmd("EVAL",snapshot+" ","1","player","gold","vault-balance").toString().startsWith("ERROR:ERR unsupported"),true);
        eq(cmd("RBST_QUEST_COMMIT_V1","1","player","H","0","1","gold","999").toString().startsWith("ERROR:ERR unknown"),true);
        eq(cmd("EVAL",snapshot,"1","player","gold","vault-balance","gold").toString().startsWith("ERROR:"),true);
        eq(credit(clan,"id0","token","cycle","100"),List.of(-1L));
        cmd("HSET","active","period","diamond","cycle","cycle","reset-at","100");cmd("SET","lock","token","PX","60000");
        eq(credit(clan,"id0","bad","cycle","100"),List.of(0L));eq(credit(clan,"id0","token","wrong","100"),List.of(0L));eq(credit(clan,"id0","token","cycle","99"),List.of(0L));
        eq(credit(clan,"id0","token","cycle","100"),List.of(1L,1L,1L));eq(credit(clan,"id0","token","cycle","100"),List.of(2L));
        ExecutorService pool=Executors.newFixedThreadPool(4);try{var fs=new ArrayList<Future<Object>>();for(int i=0;i<12;i++)fs.add(pool.submit(()->credit(clan,"race","token","cycle","100")));int won=0;for(var f:fs){Object v=f.get();if(v.equals(List.of(1L,2L,2L)))won++;else eq(v,List.of(2L));}eq(won,1);}finally{pool.shutdown();}
        eq(cmd("HGET","score","uuid"),"2");eq(cmd("HGET","score:row-revisions-v1","uuid"),"2|0|quest|2");eq(cmd("GET","seq"),"2");eq(cmd("HGET","receipt","race"),"cycle");
        eq(((Long)cmd("TTL","receipt"))>3887990L,true);
        cmd("HSET","score","uuid","1000000000");eq(credit(clan,"overflow","token","cycle","100"),List.of(-1L));eq(cmd("HGET","receipt","overflow"),null);cmd("HSET","score","uuid","2");
        cmd("DEL","lock");eq(credit(clan,"race","bad","wrong","0"),List.of(2L));
        Files.copy(dir.resolve(cfg.aofFile),recovered.resolve(cfg.aofFile));store.close();
        store=new RedisDataStore(ClanScriptIntegrationTest.LOG,RedisHostConfig.load(recovered),recovered);store.load();
        eq(cmd("HGET","player","gold"),"16");eq(cmd("HGET","player","vault-balance"),"15040");eq(cmd("HGET","player","quest-currency-fence.gold"),"200");eq(cmd("HGET","score","uuid"),"2");eq(cmd("HGET","score:row-revisions-v1","uuid"),"2|0|quest|2");eq(cmd("GET","seq"),"2");eq(cmd("HGET","receipt","race"),"cycle");eq(cmd("GET","lock"),null);eq(credit(clan,"race","bad","wrong","0"),List.of(2L));
        store.close();System.out.println("PASS: "+checks+" quest assertions: currency fences, snapshots, exact allowlist, atomic clan receipts, concurrent duplicates, raw AOF replay");
    }
}
