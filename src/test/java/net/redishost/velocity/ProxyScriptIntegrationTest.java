package net.redishost.velocity;

import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/** Exact caller scripts, reply types, expiry, contention and raw AOF recovery. */
public final class ProxyScriptIntegrationTest {
    static RedisDataStore store;
    static int checks;
    static final String UUID_A = "00000000-0000-0000-0009-01fbf5f81d47";
    static final String UUID_B = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa";
    static final String KEY = "robblestone:proxy:online:" + UUID_A;
    static final String SHORT = "robblestone:proxy:online:" + UUID_B;
    static final String PENDING = "robblestone:transfer:pending:" + UUID_A;
    static final String NA = "proxy-na|na|player|1000", EU = "proxy-eu|eu|player|2000";
    static final String CONFIG = "redis:\n  bind-host: 127.0.0.1\n  password: test\n  databases: 16\npersistence:\n  use-aof: true\n  appendfsync: always\n  snapshot-enabled: true\nsafety:\n  require-password: false\n  maxmemory-mb: 128\nrecovery:\n  async-startup-load: false\n";
    static Object cmd(String... args) {
        try {return ClanScriptIntegrationTest.read(new ByteArrayInputStream(store.execute(3,List.of(args),true).bytes()));}
        catch(Exception e){throw new AssertionError(e);}
    }
    static void eq(Object a,Object b){checks++;if(!Objects.equals(a,b))throw new AssertionError("expected "+b+" got "+a);}
    static void err(String prefix,String... a){eq(String.valueOf(cmd(a)).startsWith("ERROR:"+prefix),true);}
    static Object eval(String script,String key,String... args){var a=new ArrayList<>(List.of("EVAL",script,"1",key));a.addAll(List.of(args));return cmd(a.toArray(String[]::new));}
    static Object refresh(String key,String ttl,String v,String id){return eval(ProxyScriptRegistry.REFRESH,key,ttl,v,id);}
    public static void main(String[] args)throws Exception {
        Path dir=Files.createTempDirectory("proxy-redis-"), recovered=Files.createTempDirectory("proxy-recovery-");
        Files.writeString(dir.resolve("config.yml"),CONFIG);Files.writeString(recovered.resolve("config.yml"),CONFIG);
        RedisHostConfig cfg=RedisHostConfig.load(dir);store=new RedisDataStore(ClanScriptIntegrationTest.LOG,cfg,dir);store.load();
        eq(eval(ProxyScriptRegistry.CLAIM,KEY,"12",NA),null);eq(cmd("GET",KEY),NA);
        eq(refresh(KEY,"12",NA,"proxy-na"),"OK");eq((Long)cmd("PTTL",KEY)>10000,true);
        long writes=store.aofLoggedCommands();
        eq(refresh(KEY,"12",EU,"proxy-eu"),0L);eq(eval(ProxyScriptRegistry.RELEASE,KEY,"proxy-n"),0L);
        eq(store.aofLoggedCommands(),writes);eq(cmd("GET",KEY),NA);
        eq(eval(ProxyScriptRegistry.CLAIM,KEY,"12",EU),NA);
        eq(eval(ProxyScriptRegistry.RELEASE,KEY,"proxy-na"),0L);eq(cmd("GET",KEY),EU);
        eq(eval(ProxyScriptRegistry.RELEASE,KEY,"proxy-eu"),1L);eq(cmd("GET",KEY),null);
        eq(eval(ProxyScriptRegistry.RELEASE,KEY,"proxy-eu"),0L);
        eq(refresh(KEY,"12",NA,"proxy-na"),"OK");
        err("ERR invalid", "EVAL",ProxyScriptRegistry.REFRESH,"1",KEY,"0",NA,"proxy-na");
        err("ERR invalid", "EVAL",ProxyScriptRegistry.CLAIM,"1",KEY,"9223372036854775807",NA);
        err("ERR invalid", "EVAL",ProxyScriptRegistry.REFRESH,"1",KEY,"12",EU,"proxy-na");
        err("ERR invalid", "EVAL",ProxyScriptRegistry.CLAIM,"1","unrelated:key","12",NA);
        err("ERR invalid", "EVAL",ProxyScriptRegistry.CLAIM,"0","12",NA);
        err("ERR unsupported", "EVAL",ProxyScriptRegistry.CLAIM+" ","1",KEY,"12",NA);
        cmd("DEL",KEY);cmd("HSET",KEY,"x","y");err("WRONGTYPE", "EVAL",ProxyScriptRegistry.CLAIM,"1",KEY,"12",NA);eq(cmd("HGET",KEY,"x"),"y");cmd("DEL",KEY);
        eq(refresh(SHORT,"1",NA,"proxy-na"),"OK");Thread.sleep(1150);eq(cmd("GET",SHORT),null);
        eq(refresh(SHORT,"1",EU,"proxy-eu"),"OK");eq(cmd("GET",SHORT),EU);
        ExecutorService pool=Executors.newFixedThreadPool(8);
        try {
            // Missing ownership: only the first distinct proxy may acquire it via refresh.
            List<Future<Object>> fs=new ArrayList<>();for(int i=0;i<20;i++){final int n=i;fs.add(pool.submit(()->refresh(KEY,"60","proxy-"+n+"|na|player|1","proxy-"+n)));}
            int won=0;for(var f:fs){Object v=f.get();if("OK".equals(v))won++;else eq(v,0L);}eq(won,1);
            cmd("SET",PENDING,"na-diasurv","PXAT",Long.toString(System.currentTimeMillis()+60000));fs.clear();
            for(int i=0;i<20;i++)fs.add(pool.submit(()->eval(ProxyScriptRegistry.CONSUME_PENDING,PENDING)));
            won=0;for(var f:fs){Object v=f.get();if("na-diasurv".equals(v))won++;else eq(v,null);}eq(won,1);eq(cmd("GET",PENDING),null);
        }finally{pool.shutdown();}
        // Preserve byte payload and do not reset TTL on replay. Expired leases stay dead.
        eq(eval(ProxyScriptRegistry.CLAIM,KEY,"60",NA)!=null,true);
        long before=(Long)cmd("PTTL",KEY);
        eval(ProxyScriptRegistry.CLAIM,SHORT,"1",EU);eq(cmd("GET",SHORT),EU);
        store.flushAof();Files.copy(dir.resolve(cfg.aofFile),recovered.resolve(cfg.aofFile));store.close();
        Thread.sleep(1200);store=new RedisDataStore(ClanScriptIntegrationTest.LOG,RedisHostConfig.load(recovered),recovered);store.load();
        eq(cmd("GET",SHORT),null);eq(cmd("GET",KEY),NA);eq((Long)cmd("PTTL",KEY)<before,true);eq(cmd("GET",PENDING),null);
        eq(eval(ProxyScriptRegistry.RELEASE,KEY,"proxy-na"),1L);store.close();
        System.out.println("PASS: "+checks+" proxy script assertions (exact allowlist, ownership, TTL, contention, raw AOF recovery)");
        tcp();
    }
    static void tcp()throws Exception{
        int port;try(ServerSocket s=new ServerSocket(0)){port=s.getLocalPort();}
        Path dir=Files.createTempDirectory("proxy-tcp-");Files.writeString(dir.resolve("config.yml"),CONFIG.replace("  password:","  port: "+port+"\n  password:"));
        RedisServer server=new RedisServer(ClanScriptIntegrationTest.LOG,RedisHostConfig.load(dir),dir);server.start();
        try(Socket s=new Socket("127.0.0.1",port)){
            s.setSoTimeout(5000);var in=new BufferedInputStream(s.getInputStream());var out=s.getOutputStream();
            AuctionScriptTcpTest.send(out,"AUTH","test");eq(ClanScriptIntegrationTest.read(in),"OK");
            AuctionScriptTcpTest.send(out,"SELECT","3");eq(ClanScriptIntegrationTest.read(in),"OK");
            AuctionScriptTcpTest.send(out,"EVAL",ProxyScriptRegistry.CLAIM,"1",KEY,"12",NA);eq(ClanScriptIntegrationTest.read(in),null);
            AuctionScriptTcpTest.send(out,"EVAL",ProxyScriptRegistry.REFRESH,"1",KEY,"12",NA,"proxy-na");eq(ClanScriptIntegrationTest.read(in),"OK");
            AuctionScriptTcpTest.send(out,"EVAL",ProxyScriptRegistry.REFRESH,"1",KEY,"12",EU,"proxy-eu");eq(ClanScriptIntegrationTest.read(in),0L);
            AuctionScriptTcpTest.send(out,"EVAL",ProxyScriptRegistry.RELEASE,"1",KEY,"proxy-na");eq(ClanScriptIntegrationTest.read(in),1L);
            AuctionScriptTcpTest.send(out,"SET",PENDING,"na-diasurv","EX","45");eq(ClanScriptIntegrationTest.read(in),"OK");
            AuctionScriptTcpTest.send(out,"EVAL",ProxyScriptRegistry.CONSUME_PENDING,"1",PENDING);eq(ClanScriptIntegrationTest.read(in),"na-diasurv");
            AuctionScriptTcpTest.send(out,"EVAL",ProxyScriptRegistry.CONSUME_PENDING,"1",PENDING);eq(ClanScriptIntegrationTest.read(in),null);
        }finally{server.shutdown();}System.out.println("PASS: real TCP RESP2 caller script compatibility (9 assertions)");
    }
}
