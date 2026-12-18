package net.redishost.velocity;

import java.net.*;
import java.io.*;
import java.nio.file.*;

/** Standalone migration test: run seed under the original 1.1.17 core, then verify under the Paper port. */
public final class PaperMigrationLifecycleTest {
    static final LogSink LOG = new LogSink() {
        public void info(String m,Object... a) {} public void warn(String m,Object... a) {} public void error(String m,Throwable t) { t.printStackTrace(); }
    };
    static int port() throws Exception { try (ServerSocket s = new ServerSocket(0)) { return s.getLocalPort(); } }
    static void config(Path dir,int port,boolean async,int delay, boolean aof) throws Exception {
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("config.yml"), "redis:\n  bind-host: 127.0.0.1\n  port: "+port+"\n  password: migration-test-password\nsafety:\n  require-password: true\npersistence:\n  use-aof: "+aof+"\n  appendfsync: always\nrecovery:\n  async-startup-load: "+async+"\n  aof-startup-delay-seconds: "+delay+"\n");
    }
    static RedisServer start(Path dir) throws Exception { RedisServer server = new RedisServer(LOG,RedisHostConfig.load(dir),dir); server.start(); return server; }
    static void cmd(Socket s,String expect,String... command) throws Exception {
        AuctionScriptTcpTest.send(s.getOutputStream(),command);
        AuctionScriptTcpTest.eq(AuctionScriptTcpTest.readReply(s.getInputStream()),expect);
    }
    static Socket client(int p) throws Exception { Socket s = new Socket("127.0.0.1",p); s.setSoTimeout(5000); cmd(s,"+OK","AUTH","migration-test-password"); return s; }
    static void verify(int p) throws Exception { try(Socket s=client(p)) { cmd(s,"+OK","SELECT","3"); cmd(s,"$5\r\nvalue","GET","migration:key"); cmd(s,"$2\r\n42","HGET","migration:hash","balance"); } }
    public static void main(String[] args) throws Exception {
        Path dir=Path.of(args[1]); int p=port();
        if(args[0].equals("seed")) {
            config(dir,p,false,0,true); RedisServer server=start(dir);
            try(Socket s=client(p)) { cmd(s,"+OK","SELECT","3"); cmd(s,"+OK","SET","migration:key","value"); cmd(s,":1","HSET","migration:hash","balance","42"); }
            finally { server.shutdown(); }
            if(!Files.exists(dir.resolve("dump.redishost.gz"))||!Files.exists(dir.resolve("appendonly.redishost.aof"))) throw new AssertionError("missing persistence files");
            System.out.println("PASS: original Velocity 1.1.17 core produced AOF and Java snapshot"); return;
        }
        config(dir,p,false,0,true); RedisServer server=start(dir);
        try { verify(p); } finally { server.shutdown(); }
        System.out.println("PASS: Paper port reads original AOF, authenticates and retains DB 3 data");
        // Restore original snapshot independently of AOF using a disposable test directory.
        Path snapshotDir=dir.resolveSibling("snapshot-only"); config(snapshotDir,p,false,0,false);
        Files.copy(dir.resolveSibling("original-snapshot.gz"),snapshotDir.resolve("dump.redishost.gz"),StandardCopyOption.REPLACE_EXISTING);
        server=start(snapshotDir); try { verify(p); } finally { server.shutdown(); }
        System.out.println("PASS: Paper port deserializes original Velocity Java snapshot");
        config(dir,p,true,1,true); server=start(dir); server.shutdown();
        // Shutdown during delayed recovery must complete before the socket and persistence can reopen.
        config(dir,p,false,0,true); server=start(dir); try { verify(p); } finally { server.shutdown(); }
        try(ServerSocket rebound=new ServerSocket(p)) { if(!rebound.isBound()) throw new AssertionError("port did not rebind"); }
        System.out.println("PASS: disable during delayed recovery, subsequent restart, and listener release");
    }
}
