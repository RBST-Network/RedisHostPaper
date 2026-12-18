package net.redishost.velocity;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;
import static net.redishost.velocity.RegionSync128IntegrationTest.*;
public final class DiscordClaimIntegrationTest {
    static String uuid(int i){return new UUID(0,i).toString();}
    static String hash(int i){return String.format("%064x",i);}
    static List<String> keys(String p,String u){return List.of(p+":discord:promo2:uuid",p+":discord:promo2:ip",p+":player:"+u);}
    static Object claim(String p,String u,String ip,String mode){return eval("discord",keys(p,u),u,ip,mode,"1797131234567");}
    public static void main(String[] args)throws Exception {
        scripts.put("discord",Files.readString(Path.of("src/main/resources/regionsync-scripts/discord.lua")));
        Path dir=Files.createTempDirectory("discord"), recovered=Files.createTempDirectory("discord-replay");
        Files.writeString(dir.resolve("config.yml"),CONFIG);Files.writeString(recovered.resolve("config.yml"),CONFIG);
        RedisHostConfig cfg=RedisHostConfig.load(dir);store=new RedisDataStore(ClanScriptIntegrationTest.LOG,cfg,dir);store.load();
        String p="rbst:diasurv",u=p+":discord:promo2:uuid",ip=p+":discord:promo2:ip";
        eq(claim(p,uuid(1),hash(1),"0"),"SUCCESS");eq(cmd("HGET",u,uuid(1)),hash(1));eq(cmd("HGET",ip,hash(1)),uuid(1));eq(cmd("HGET",keys(p,uuid(1)).get(2),"discord-promo2-claimed"),"true");
        eq(cmd("HGET",keys(p,uuid(1)).get(2),"ts.discord-promo2-claimed"),"1797131234567");eq(cmd("HGET",keys(p,uuid(1)).get(2),"updated-at"),"1797131234567");
        eq(claim(p,uuid(1),hash(2),"0"),"UUID");eq(claim(p,uuid(2),hash(1),"0"),"IP");eq(cmd("HGET",u,uuid(2)),null);
        eq(claim(p,uuid(2),"bedrock-uuid","1"),"SUCCESS");eq(claim(p,uuid(3),"bedrock-uuid","1"),"SUCCESS");eq(cmd("HGET",ip,"bedrock-uuid"),null);eq(claim(p,uuid(2),hash(2),"0"),"UUID");eq(claim(p,uuid(1),"bedrock-uuid","1"),"UUID");
        for(String flag:List.of("true"," YES ","1","\tOn\n")){String id=uuid(4+flag.length());cmd("HSET",p+":player:"+id,"discord-promo2-claimed",flag);eq(claim(p,id,hash(9),"0"),"UUID");}
        cmd("HSET",u,uuid(20),"legacy");eq(claim(p,uuid(20),hash(2),"0"),"UUID");
        String wrong="rbst:wrong";cmd("SET",keys(wrong,uuid(21)).get(1),"bad");eq(claim(wrong,uuid(21),hash(21),"0"),"ERROR");eq(cmd("EXISTS",keys(wrong,uuid(21)).get(0)),0L);eq(claim(wrong,uuid(21),"bedrock-uuid","1"),"SUCCESS");eq(cmd("GET",keys(wrong,uuid(21)).get(1)),"bad");
        cmd("SET",p+":player:"+uuid(22),"bad");eq(claim(p,uuid(22),hash(22),"0"),"ERROR");eq(cmd("HGET",u,uuid(22)),null);eq(cmd("HGET",ip,hash(22)),null);
        cmd("HSET",p+":player:"+uuid(23),"other","x");cmd("EXPIRE",p+":player:"+uuid(23),"600");eq(claim(p,uuid(23),hash(23),"0"),"ERROR");eq(cmd("HGET",u,uuid(23)),null);
        err(eval("discord",List.of(u,ip,"other:player:"+uuid(24)),uuid(24),hash(24),"0","10"));err(claim(p,uuid(24),"bedrock-uuid","0"));err(claim(p,uuid(24),hash(24),"1"));err(claim(p,uuid(24),hash(24),"2"));err(eval("discord",keys(p,uuid(24)),uuid(24),hash(24),"0","-1"));err(cmd("EVAL",scripts.get("discord")+" ","0"));eq(cmd("HGET",u,uuid(24)),null);
        ExecutorService pool=Executors.newFixedThreadPool(8);try{
            List<Future<Object>> jobs=new ArrayList<>();for(int n=30;n<54;n++){final int id=n;jobs.add(pool.submit(()->claim(p,uuid(id),hash(30),"0")));}int wins=0;for(var job:jobs){Object x=job.get();if(x.equals("SUCCESS"))wins++;else eq(x,"IP");}eq(wins,1);
            jobs.clear();for(int n=0;n<24;n++){final boolean bedrock=n%2==0;jobs.add(pool.submit(()->claim(p,uuid(55),bedrock?"bedrock-uuid":hash(55),bedrock?"1":"0")));}wins=0;for(var job:jobs){Object x=job.get();if(x.equals("SUCCESS"))wins++;else eq(x,"UUID");}eq(wins,1);
        }finally{pool.shutdown();}
        eq(cmd("TTL",u),-1L);eq(cmd("TTL",ip),-1L);
        store.flushAof();Files.copy(dir.resolve(cfg.aofFile),recovered.resolve(cfg.aofFile));store.close();store=new RedisDataStore(ClanScriptIntegrationTest.LOG,RedisHostConfig.load(recovered),recovered);store.load();
        eq(claim(p,uuid(1),hash(99),"0"),"UUID");eq(claim(p,uuid(99),hash(1),"0"),"IP");eq(claim(p,uuid(2),"bedrock-uuid","1"),"UUID");eq(cmd("HGET",p+":player:"+uuid(1),"discord-promo2-claimed"),"true");eq(cmd("HGET",ip,hash(30))!=null,true);eq(cmd("HGET",u,uuid(55))!=null,true);store.close();
        int port;try(ServerSocket s=new ServerSocket(0)){port=s.getLocalPort();}Path tcp=Files.createTempDirectory("discord-tcp");Files.writeString(tcp.resolve("config.yml"),CONFIG.replace("  password:","  port: "+port+"\n  password:"));RedisServer server=new RedisServer(ClanScriptIntegrationTest.LOG,RedisHostConfig.load(tcp),tcp);server.start();try(Socket socket=new Socket("127.0.0.1",port)){socket.setSoTimeout(5000);var in=new BufferedInputStream(socket.getInputStream());var out=socket.getOutputStream();AuctionScriptTcpTest.send(out,"AUTH","test");eq(ClanScriptIntegrationTest.read(in),"OK");AuctionScriptTcpTest.send(out,request("discord",keys(p,uuid(1)),uuid(1),hash(1),"0","123"));eq(ClanScriptIntegrationTest.read(in),"SUCCESS");AuctionScriptTcpTest.send(out,request("discord",keys(p,uuid(2)),uuid(2),hash(1),"0","124"));eq(ClanScriptIntegrationTest.read(in),"IP");}finally{server.shutdown();}
        System.out.println("PASS: "+checks+" Discord claim assertions (exact EVAL, Java/Bedrock, history, validation, contention, AOF replay, TCP)");
    }
}
