package net.redishost.velocity;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;
import java.util.concurrent.*;

/** Dependency-free RESP/TCP and AOF regression tests. Run via test-auction-scripts.sh. */
public final class AuctionScriptIntegrationTest {
    private static final String[] NAMES = {"lock", "unlock", "renew"};
    private static final LogSink LOG = new LogSink() {
        public void info(String message, Object... args) { }
        public void warn(String message, Object... args) { System.err.println("WARN: " + message); }
        public void error(String message, Throwable error) { error.printStackTrace(); }
    };
    static byte[] utf8(String s) { return s.getBytes(StandardCharsets.UTF_8); }
    static Resp.Command cmd(byte[]... args) {
        List<Resp.Arg> list = new ArrayList<>();
        for(byte[] x: args) list.add(new Resp.Arg(x));
        return new Resp.Command(list);
    }
    static Resp.Command cmd(String... args) {
        byte[][] raw = new byte[args.length][];
        for(int i=0;i<args.length;i++) raw[i]=utf8(args[i]);
        return cmd(raw);
    }
    static String display(RedisReply r) { return new String(r.bytes(), StandardCharsets.ISO_8859_1); }
    static void expect(RedisReply r, String prefix) {
        if (!display(r).startsWith(prefix)) throw new AssertionError("expected " + prefix + " actual " + display(r));
    }
    static void ok(boolean expr, String detail) { if (!expr) throw new AssertionError(detail); }
    static Resp.Command evalsha(String sha, String... args) {
        List<byte[]> raw = new ArrayList<>();raw.add(utf8("EVALSHA"));raw.add(utf8(sha));
        for(String s: args)raw.add(utf8(s));
        return cmd(raw.toArray(new byte[0][]));
    }
    static void test() throws Exception {
        Path dir=Files.createTempDirectory("redishost-auction-test-");
        Files.writeString(dir.resolve("config.yml"),
             "redis:\n  bind-host: 127.0.0.1\n  port: 10299\n  password: test-password\n  databases: 16\n"+
             "persistence:\n  use-aof: true\n  appendfsync: always\n  snapshot-enabled: true\n"+
             "safety:\n  require-password: false\n  maxmemory-mb: 128\n"+
             "recovery:\n  async-startup-load: false\n");
        RedisHostConfig config = RedisHostConfig.load(dir);
        RedisDataStore store = new RedisDataStore(LOG,config,dir);
        store.load();
        byte[][] scripts=new byte[3][];
        String[] sha=new String[3];
        for(int i=0;i<3;i++) {
            scripts[i]=Files.readAllBytes(Path.of("src/main/resources/auction-scripts/zauctionhouse-"+NAMES[i]+".lua"));
            sha[i]=AuctionScriptRegistry.sha1(scripts[i]);
            expect(store.execute(0,cmd(utf8("SCRIPT"),utf8("LOAD"),scripts[i]),true), "$40\r\n"+sha[i]);
            expect(store.execute(0,cmd("SCRIPT","EXISTS",sha[i]),true),"*1\r\n:1\r\n");
        }
        String[] base={"2","auction:lock:128","auction:item:128"};
        expect(store.execute(0,evalsha(sha[0],base[0],base[1],base[2],"token-a","60000","1"),true),":1\r\n");
        expect(store.execute(0,cmd("HGET",base[2],"state"),true),"$6\r\nLOCKED");
        expect(store.execute(0,cmd("HGET",base[2],"prev"),true),"$9\r\nAVAILABLE");
        expect(store.execute(0,evalsha(sha[0],base[0],base[1],base[2],"token-b","60000","1"),true),":0\r\n");
        expect(store.execute(0,evalsha(sha[2],base[0],base[1],base[2],"token-b","60000"),true),":0\r\n");
        expect(store.execute(0,evalsha(sha[2],base[0],base[1],base[2],"token-a","60000"),true),":1\r\n");
        expect(store.execute(0,evalsha(sha[1],base[0],base[1],base[2],"token-b"),true),":0\r\n");
        expect(store.execute(0,evalsha(sha[1],base[0],base[1],base[2],"token-a"),true),":1\r\n");
        expect(store.execute(0,cmd("HGET",base[2],"state"),true),"$9\r\nAVAILABLE");
        expect(store.execute(0,cmd("EXISTS",base[1]),true),":0\r\n");
        // terminal listing fails closed but claims of SOLD may be locked with listedScope=0
        expect(store.execute(0,cmd("HSET",base[2],"state","SOLD"),true),":0\r\n");
        expect(store.execute(0,evalsha(sha[0],base[0],base[1],base[2],"token-c","60000","1"),true),":-1\r\n");
        expect(store.execute(0,evalsha(sha[0],base[0],base[1],base[2],"token-c","60000","0"),true),":1\r\n");
        expect(store.execute(0,evalsha(sha[1],base[0],base[1],base[2],"token-c"),true),":1\r\n");
        expect(store.execute(0,cmd("HGET",base[2],"state"),true),"$4\r\nSOLD");
        // Test lock expiration recovery of stale LOCKED hash.
        expect(store.execute(0,evalsha(sha[0],"2","lock:stale","item:stale","token-old","20","1"),true),":1\r\n");
        Thread.sleep(40);
        expect(store.execute(0,evalsha(sha[0],"2","lock:stale","item:stale","token-new","60000","1"),true),":1\r\n");
        expect(store.execute(0,evalsha(sha[1],"2","lock:stale","item:stale","token-old"),true),":0\r\n");
        expect(store.execute(0,evalsha(sha[1],"2","lock:stale","item:stale","token-new"),true),":1\r\n");
        expect(store.execute(0,cmd("EVALSHA","0000000000000000000000000000000000000000","0"),true),"-NOSCRIPT");
        expect(store.execute(0,cmd("SCRIPT","LOAD","return redis.call('FLUSHALL')"),true),"-ERR unsupported");
        expect(store.execute(0,cmd("SCRIPT","FLUSH"),true),"+OK\r\n");
        expect(store.execute(0,evalsha(sha[0],"2",base[1],base[2],"token","60000","1"),true),"-NOSCRIPT");
        expect(store.execute(0,cmd(utf8("EVAL"),scripts[0],utf8("2"),utf8(base[1]),utf8(base[2]),utf8("token"),utf8("60000"),utf8("1")),true),":-1\r\n");
        // Cross-thread lock race: only one contender can win.
        expect(store.execute(0,cmd(utf8("SCRIPT"),utf8("LOAD"),scripts[0]),true),"$40");
        ExecutorService pool=Executors.newFixedThreadPool(8);
        CountDownLatch go=new CountDownLatch(1);
        List<Future<Boolean>> results=new ArrayList<>();
        for (int i=0;i<8;i++) {
            final String token="race-"+i;
            results.add(pool.submit(() -> {go.await();return display(store.execute(0,evalsha(sha[0],"2","lock:race","item:race",token,"60000","1"),true)).startsWith(":1\r\n");}));
        }
        go.countDown();int won=0;for(Future<Boolean> x:results)if(x.get())won++;
        pool.shutdown();ok(won==1,"Race must have exactly one winner, got " + won);
        store.flushAof();
        String aof=Files.readString(dir.resolve(config.aofFile));
        ok(aof.contains(Base64.getEncoder().encodeToString(utf8("EVAL"))),"AOF must contain script bodies, not SHA-only");
        ok(!aof.contains(Base64.getEncoder().encodeToString(utf8("EVALSHA"))),"AOF must not reference missing script-cache SHA after restart");
        store.close();
        // Force an AOF-only replay; SCRIPT LOAD cache is intentionally absent after reboot.
        Files.deleteIfExists(dir.resolve(config.snapshotFile));
        // Reload snapshot/AOF and verify lock state preserved.
        RedisDataStore reloaded=new RedisDataStore(LOG,config,dir);reloaded.load();
        expect(reloaded.execute(0,cmd("HGET","item:race","state"),false),"$6\r\nLOCKED");
        expect(reloaded.execute(0,cmd("EXISTS","lock:race"),false),":1\r\n");
        expect(reloaded.execute(0,cmd("SCRIPT","EXISTS",sha[0]),false),"*1\r\n:0\r\n");
        reloaded.close();
        System.out.println("PASS: 3 exact scripts; SCRIPT LOAD/EXISTS/FLUSH/EVALSHA; TTL; token; SOLD scope; races; AOF; restart");
    }
    public static void main(String[] args) throws Exception { test(); }
}
