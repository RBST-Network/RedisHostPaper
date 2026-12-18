package net.robblestone.rbstsync;

import net.redishost.velocity.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;

/** Uses unmodified R9 client and diagnosis code over a real local RESP socket. */
public final class ClanR9TcpTest {
 static void eq(Object a,Object b){if(!Objects.equals(a,b))throw new AssertionError("expected "+b+" got "+a);}
 public static void main(String[] args)throws Exception{
   int port;try(ServerSocket s=new ServerSocket(0)){port=s.getLocalPort();}
   Path dir=Files.createTempDirectory("clan-r9-tcp-");Files.writeString(dir.resolve("config.yml"),"redis:\n  bind-host: 127.0.0.1\n  port: "+port+"\n  password: test-password\n  databases: 16\nsafety:\n  require-password: true\npersistence:\n  use-aof: true\n  appendfsync: always\nrecovery:\n  async-startup-load: false\n");
   LogSink sink=new LogSink(){public void info(String m,Object...a){}public void warn(String m,Object...a){}public void error(String m,Throwable t){throw new AssertionError(t);}};
   RedisServer server=new RedisServer(sink,RedisHostConfig.load(dir),dir);server.start();
   String p="rbstclans:test:"+UUID.randomUUID(),key=p+":fence",a=UUID.randomUUID().toString(),op=UUID.randomUUID().toString();
   String scripts="src/main/resources/clan-scripts/",kernel=Files.readString(Path.of(scripts+"clan_join_staging.lua")),snap=Files.readString(Path.of(scripts+"clan_snapshot_staging.lua"));
   try(RedisSyncClient client=new RedisSyncClient("127.0.0.1",port,"test-password",3,800,1500)){
     client.withConnection(c->{eq(c.command("PING"),"PONG");eq(ClanFixtureDiagnostics.fence(c::command,key,"1"),"MISSING");eq(ClanFixtureDiagnostics.lua(c::command,key),true);eq(ClanFixtureDiagnostics.initialize(c::command,p,"1"),"INITIALIZED");eq(ClanFixtureDiagnostics.initialize(c::command,p,"1"),"ALREADY_INITIALIZED");eq(ClanFixtureDiagnostics.initialize(c::command,p,"2"),"REFUSED_FENCE_WRONG_VALUE");eq(c.command("EVAL",snap,"1",key,"1"),List.of(List.of(),List.of(),List.of()));eq(c.command("EVAL",kernel,"1",key,"1",op,"CREATE","Alpha",a,a,"0",""),"OK:1");Object view=c.command("EVAL",snap,"1",key,"1");eq(((List<?>)((List<?>)view).get(2)).size(),1);String dirty="rbstclans:test:"+UUID.randomUUID();c.command("SET",dirty+":test","x");eq(ClanFixtureDiagnostics.initialize(c::command,dirty,"1"),"REFUSED_NAMESPACE_NOT_EMPTY");return null;});
   }finally{server.shutdown();}
   System.out.println("PASS: actual R9 RedisSyncClient AUTH/SELECT/PING/probe/SCAN/SET NX/fence initialization/CREATE/nested snapshot over TCP");
 }
}
