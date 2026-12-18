package net.redishost.velocity;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
public final class RegionSync128IntegrationTest {
    static RedisDataStore store;static int checks;
    static final String P="rbst:diasurv", PERIOD="diamond-00", CYCLE="5b9f0be5-fa19-4d07-92f1-b63328d866ca", B=P+":teamtop:"+PERIOD+":cycle:"+CYCLE, ACTIVE=P+":teamtop:active", SEQ=B+":mutation-seq", CD=B+":kill-credit", A="00000000-0000-0000-0009-01f9bf79efdd", V="aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", Z="bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb", TOKEN="na-diasurv-1|test", RESET="100", R=P+":reward-receipts:v1:", IP="a".repeat(64);
    static final String CONFIG=ProxyScriptIntegrationTest.CONFIG;
    static final Map<String,String> scripts=new HashMap<>();
    static Object cmd(String... a){try{return ClanScriptIntegrationTest.read(new ByteArrayInputStream(store.execute(2,List.of(a),true).bytes()));}catch(Exception e){throw new AssertionError(e);}}
    static void eq(Object a,Object b){checks++;if(!Objects.equals(a,b))throw new AssertionError("expected "+b+" got "+a);}
    static void err(Object a){eq(String.valueOf(a).startsWith("ERROR:"),true);}
    static String score(String stat){return B+":"+stat;}
    static String lock(String stat,String id){return B+":stat-lock:"+stat+":"+id;}
    static void acquire(String stat,String id){cmd("SET",lock(stat,id),TOKEN,"PX","60000");}
    static String[] request(String script,List<String> keys,String... a){var l=new ArrayList<>(List.of("EVAL",scripts.get(script),""+keys.size()));l.addAll(keys);l.addAll(List.of(a));return l.toArray(String[]::new);}
    static Object eval(String script,List<String> keys,String... a){return cmd(request(script,keys,a));}
    static List<String> keys(String stat,String id){return List.of(ACTIVE,score(stat),SEQ,lock(stat,id));}
    static Object prepare(String stat,String id,String local,String localSeq,String token,String recover){return eval("prepare",keys(stat,id),PERIOD,CYCLE,RESET,id,local,localSeq,token,recover);}
    static Object delta(String stat,String id,String amount,String pair,String stamp,String cool){var k=new ArrayList<>(keys(stat,id));k.add(CD);return eval("delta",k,PERIOD,CYCLE,id,amount,TOKEN,pair,stamp,cool,RESET);}
    public static void main(String[] args)throws Exception{
        for(String n:List.of("prepare","delta","absolute","sale","unlock","claim","starter","import_ip","official_clan"))scripts.put(n,Files.readString(Path.of("src/main/resources/regionsync-scripts/"+n+".lua")));
        scripts.put("snapshot",Files.readString(Path.of("src/main/resources/quest-scripts/player_snapshot_128.lua")));
        Path dir=Files.createTempDirectory("rh128"),recovered=Files.createTempDirectory("rh128replay");Files.writeString(dir.resolve("config.yml"),CONFIG);Files.writeString(recovered.resolve("config.yml"),CONFIG);
        RedisHostConfig cfg=RedisHostConfig.load(dir);store=new RedisDataStore(ClanScriptIntegrationTest.LOG,cfg,dir);store.load();
        cmd("HSET",ACTIVE,"period",PERIOD,"cycle",CYCLE,"reset-at",RESET);cmd("SET",SEQ,"314");acquire("balancegained",A);
        eq(prepare("balancegained",A,"7972","0","wrong","1"),0L);eq(prepare("balancegained",A,"7972","315",TOKEN,"1"),0L);eq(prepare("balancegained",A,"7972","0",TOKEN,"0"),0L);eq(cmd("HGET",score("balancegained"),A),null);eq(cmd("GET",SEQ),"314");
        eq(prepare("balancegained",A,"7972","0",TOKEN,"1"),2L);eq(cmd("HGET",score("balancegained"),A),"7972");eq(cmd("GET",SEQ),"315");eq(prepare("balancegained",A,"7972","315",TOKEN,"1"),1L);eq(prepare("balancegained",A,"7973","0",TOKEN,"1"),0L);eq(prepare("balancegained",A,"7971","315",TOKEN,"1"),0L);
        eq(eval("sale",keys("balancegained",A),PERIOD,CYCLE,A,"0.25",TOKEN),List.of("7972.25","316"));
        eq(eval("absolute",keys("balancegained",A),PERIOD,CYCLE,A,"7000",TOKEN),317L);eq(cmd("HGET",score("balancegained"),A),"7000");eq(cmd("HGET",score("balancegained")+":row-revisions-v1",A),"317|317|admin|7000");
        long seq=317;for(String stat:List.of("balancegained","kills","events","objectives")){acquire(stat,A);eq(prepare(stat,A,"0","0",TOKEN,"0"),1L);String old=String.valueOf(cmd("HGET",score(stat),A));eq(delta(stat,A,"1","","100","0"),List.of(old.equals("null")?"1":String.valueOf(Integer.parseInt(old)+1),""+(++seq)));}
        eq(seq,321L);eq(cmd("HGET",score("balancegained")+":row-revisions-v1",A),"318|317|delta-balancegained|7001");eq(cmd("HGET",score("objectives")+":row-revisions-v1",A),"321|0|delta-objectives|1");eq(delta("kills",A,"1",A+"|"+V,"1000","1800000"),List.of("2","322"));eq(delta("kills",A,"1",A+"|"+V,"2000","1800000"),List.of());eq(cmd("GET",SEQ),"322");eq(delta("kills",A,"1",A+"|"+V,"1801000","1800000"),List.of("3","323"));
        eq(delta("kills",A,"1",A+"|"+V,"99","1800000"),List.of());err(delta("kills",A,"1",V+"|"+A,"1802000","1800000"));eq(cmd("GET",SEQ),"323");
        eq(delta("events",A,"1e-2147483647","","100","0"),List.of());eq(cmd("GET",SEQ),"323");
        cmd("SET",lock("objectives",A),"wrong");eq(delta("objectives",A,"1","","100","0"),List.of());acquire("objectives",A);
        eq(eval("prepare",keys("objectives",A),PERIOD,CYCLE,"101",A,"1","0",TOKEN,"1"),0L);
        err(eval("absolute",List.of(ACTIVE,score("events"),SEQ,lock("objectives",A)),PERIOD,CYCLE,A,"123",TOKEN));
        err(cmd("EVAL",scripts.get("delta")+" ","0"));err(cmd("RBST_QUEST_COMMIT_V1","1",score("kills"),"H","0","1",A,"999"));
        String rollover=P+":teamtop:rollover-lock";cmd("SET",rollover,TOKEN,"PX","60000");eq(eval("unlock",List.of(rollover),"wrong"),0L);eq(eval("unlock",List.of(rollover),TOKEN),1L);eq(cmd("GET",rollover),null);err(eval("unlock",List.of(lock("events",A)),TOKEN));
        // durable receipts and same-IP restrictions
        eq(eval("claim",List.of(R+"voucher"),"voucher-1",A),1L);eq(eval("claim",List.of(R+"voucher"),"voucher-1",V),0L);eq(cmd("TTL",R+"voucher"),-1L);
        eq(eval("starter",List.of(R+"starter-ip",R+"starter-milestone"),IP,A,A+"|5"),1L);eq(eval("starter",List.of(R+"starter-ip",R+"starter-milestone"),IP,V,V+"|5"),0L);eq(eval("starter",List.of(R+"starter-ip",R+"starter-milestone"),IP,A,A+"|5"),0L);eq(eval("starter",List.of(R+"starter-ip",R+"starter-milestone"),IP,A,A+"|15"),1L);eq(eval("import_ip",List.of(R+"starter-ip"),IP,V),1L);eq(cmd("HGET",R+"starter-ip",IP),"CONFLICT");eq(eval("starter",List.of(R+"starter-ip",R+"starter-milestone"),IP,A,A+"|30"),0L);
        // Concurrent same event: exactly one entire roster receives credit.
        acquire("events",A);acquire("events",V);acquire("events",Z);List<String> rosterKeys=List.of(ACTIVE,score("events"),SEQ,R+"official-clan",lock("events",A),lock("events",V),lock("events",Z));
        String[] rosterArgs={PERIOD,CYCLE,CYCLE+"|event1",TOKEN,A,V,Z};cmd("DEL",lock("events",Z));eq(eval("official_clan",rosterKeys,rosterArgs),List.of(-1L));eq(cmd("HGET",score("events"),V),null);eq(cmd("HGET",R+"official-clan",CYCLE+"|event1"),null);acquire("events",Z);
        ExecutorService pool=Executors.newFixedThreadPool(8);try{List<Future<Object>> fs=new ArrayList<>();for(int i=0;i<20;i++)fs.add(pool.submit(()->eval("official_clan",rosterKeys,rosterArgs)));int won=0;for(var f:fs){Object x=f.get();if(x.equals(List.of(1L,"5","324","4","325","4","326")))won++;else eq(x,List.of(2L));}eq(won,1);}finally{pool.shutdown();}
        eq(cmd("HGET",score("events"),A),"5");eq(cmd("HGET",score("events"),V),"4");eq(cmd("GET",SEQ),"326");
        String player=P+":player:"+A;eq(eval("snapshot",List.of(player),"gold","vault-balance","pvp-embers-streak","4","ts.pvp-embers-streak","200","welcome-embers-day","2026-12-05","welcome-embers-earned","8","ts.welcome-embers-day","200","ts.welcome-embers-earned","200"),1L);
        eq(eval("snapshot",List.of(player),"gold","vault-balance","pvp-embers-streak","1","ts.pvp-embers-streak","100","welcome-embers-day","2026-12-05","welcome-embers-earned","2","ts.welcome-embers-day","300","ts.welcome-embers-earned","300"),1L);eq(cmd("HGET",player,"pvp-embers-streak"),"4");eq(cmd("HGET",player,"welcome-embers-earned"),"8");
        eq(eval("snapshot",List.of(player),"gold","vault-balance","welcome-embers-day","2026-12-04","welcome-embers-earned","99","ts.welcome-embers-day","400","ts.welcome-embers-earned","400"),1L);eq(cmd("HGET",player,"welcome-embers-day"),"2026-12-05");eq(cmd("HGET",player,"welcome-embers-earned"),"8");
        eq(eval("snapshot",List.of(player),"gold","vault-balance","welcome-embers-earned","99"),1L);eq(cmd("HGET",player,"welcome-embers-earned"),"8");
        // Wrong type / sequence bound / expired lock: no changes.
        cmd("SET",SEQ,"9007199254740990");eq(delta("kills",A,"1","","100","0"),List.of());eq(cmd("HGET",score("kills"),A),"3");cmd("SET",SEQ,"326");cmd("SET",lock("kills",A),TOKEN,"PX","1");Thread.sleep(15);eq(delta("kills",A,"1","","100","0"),List.of());
        store.flushAof();Files.copy(dir.resolve(cfg.aofFile),recovered.resolve(cfg.aofFile));store.close();store=new RedisDataStore(ClanScriptIntegrationTest.LOG,RedisHostConfig.load(recovered),recovered);store.load();
        eq(cmd("GET",SEQ),"326");eq(cmd("HGET",score("balancegained")+":row-revisions-v1",A),"318|317|delta-balancegained|7001");eq(cmd("HGET",score("events")+":row-revisions-v1",Z),"326|0|official-event|4");eq(cmd("HGET",score("kills")+":row-revisions-v1",A),"323|0|pvp|3");eq(cmd("HGET",score("balancegained"),A),"7001");eq(cmd("HGET",score("kills"),A),"3");eq(cmd("HGET",CD,A+"|"+V),"1801000");eq(cmd("HGET",score("events"),Z),"4");eq(cmd("HGET",R+"official-clan",CYCLE+"|event1"),String.join(",",A,V,Z));eq(cmd("HGET",R+"starter-ip",IP),"CONFLICT");eq(cmd("HGET",player,"pvp-embers-streak"),"4");eq(cmd("HGET",player,"welcome-embers-earned"),"8");eq(cmd("GET",lock("kills",A)),null);eq(eval("claim",List.of(R+"voucher"),"voucher-1",A),0L);eq(eval("official_clan",rosterKeys,rosterArgs),List.of(2L));store.close();
        System.out.println("PASS: "+checks+" RegionSync 1.2.8 datastore assertions (recovery, categories, cooldown, receipts, snapshot, rejection, contention, AOF replay)");tcp();
    }
    static void tcp()throws Exception{int port;try(ServerSocket s=new ServerSocket(0)){port=s.getLocalPort();}Path dir=Files.createTempDirectory("rh128tcp");Files.writeString(dir.resolve("config.yml"),CONFIG.replace("  password:","  port: "+port+"\n  password:"));RedisServer server=new RedisServer(ClanScriptIntegrationTest.LOG,RedisHostConfig.load(dir),dir);server.start();int before=checks;try(Socket socket=new Socket("127.0.0.1",port)){socket.setSoTimeout(5000);var in=new BufferedInputStream(socket.getInputStream());var out=socket.getOutputStream();
        AuctionScriptTcpTest.send(out,"AUTH","test");eq(ClanScriptIntegrationTest.read(in),"OK");AuctionScriptTcpTest.send(out,"HSET",ACTIVE,"period",PERIOD,"cycle",CYCLE,"reset-at",RESET);eq(ClanScriptIntegrationTest.read(in),3L);AuctionScriptTcpTest.send(out,"SET",lock("balancegained",A),TOKEN,"PX","60000");eq(ClanScriptIntegrationTest.read(in),"OK");AuctionScriptTcpTest.send(out,request("prepare",keys("balancegained",A),PERIOD,CYCLE,RESET,A,"7972","0",TOKEN,"1"));eq(ClanScriptIntegrationTest.read(in),2L);AuctionScriptTcpTest.send(out,request("sale",keys("balancegained",A),PERIOD,CYCLE,A,"1.5",TOKEN));eq(ClanScriptIntegrationTest.read(in),List.of("7973.5","2"));
        }finally{server.shutdown();}System.out.println("PASS: "+(checks-before)+" TCP RESP2 RegionSync assertions");}
}
