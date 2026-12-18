package net.redishost.velocity;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.*;

/** End-to-end TCP RESP2 check, including real raw Lua script upload. */
public final class AuctionScriptTcpTest {
    static byte[] ascii(String s) { return s.getBytes(StandardCharsets.US_ASCII); }
    static void send(OutputStream out, byte[]... args) throws IOException {
        out.write(ascii("*" + args.length + "\r\n"));
        for (byte[] a:args) {out.write(ascii("$" + a.length + "\r\n"));out.write(a);out.write(ascii("\r\n"));}
        out.flush();
    }
    static void send(OutputStream out, String... args) throws IOException {
        byte[][] data=new byte[args.length][];
        for (int i=0;i<args.length;i++) data[i]=ascii(args[i]);
        send(out,data);
    }
    static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream output=new ByteArrayOutputStream();
        while (true) {int ch=in.read();if (ch<0) throw new EOFException();if(ch=='\n')break;output.write(ch);}
        String str=output.toString(StandardCharsets.ISO_8859_1);
        return str.endsWith("\r") ? str.substring(0,str.length()-1) : str;
    }
    static String readReply(InputStream in) throws IOException {
        String h=readLine(in);
        if (h.startsWith("$")) {
            int size=Integer.parseInt(h.substring(1));
            if (size<0)return h;
            byte[] raw=in.readNBytes(size);
            readLine(in);
            return h+"\r\n"+new String(raw,StandardCharsets.ISO_8859_1);
        }
        return h;
    }
    static void eq(String got,String expected) {if(!got.equals(expected)) throw new AssertionError("expected '"+expected+"' got '"+got+"'");}
    public static void main(String[] args) throws Exception {
        int port;
        try (ServerSocket unused=new ServerSocket(0)) {port=unused.getLocalPort();}
        Path dir=Files.createTempDirectory("redishost-tcp-");
        Files.writeString(dir.resolve("config.yml"),"redis:\n  bind-host: 127.0.0.1\n  port: "+port+"\n  password: testpassword\n" +
            "safety:\n  require-password: false\n" +
            "persistence:\n  use-aof: true\n  appendfsync: always\n" +
            "recovery:\n  async-startup-load: false\n");
        LogSink sink=new LogSink(){public void info(String msg,Object...a){} public void warn(String msg,Object...a){} public void error(String msg,Throwable t){t.printStackTrace();}};
        RedisServer server=new RedisServer(sink,RedisHostConfig.load(dir),dir);
        server.start();
        try(Socket socket=new Socket("127.0.0.1",port)) {
            socket.setSoTimeout(5000);
            InputStream in=new BufferedInputStream(socket.getInputStream());
            OutputStream out=socket.getOutputStream();
            send(out,"PING");eq(readReply(in),"+PONG");
            for (String name : List.of("lock","unlock","renew")) {
                byte[] body=Files.readAllBytes(Path.of("src/main/resources/auction-scripts/zauctionhouse-"+name+".lua"));
                send(out,ascii("SCRIPT"),ascii("LOAD"),body);
                eq(readReply(in),"$40\r\n"+AuctionScriptRegistry.sha1(body));
            }
            String lockSha="fadd12ac6eaf2e0730bdaa2c0df7b5433fe7c63b";
            send(out,"EVALSHA",lockSha,"2","auction:lock:tcp","auction:item:tcp","tcp-token","60000","1");
            eq(readReply(in),":1");
            send(out,"EVALSHA",lockSha,"2","auction:lock:tcp","auction:item:tcp","another","60000","1");
            eq(readReply(in),":0");
            send(out,"HGET","auction:item:tcp","state");
            eq(readReply(in),"$6\r\nLOCKED");
            send(out,"QUIT");eq(readReply(in),"+OK");
        } finally {server.shutdown();}
        System.out.println("PASS: real socket RESP2 SCRIPT LOAD + EVALSHA lock single-winner + HGET");
    }
}
