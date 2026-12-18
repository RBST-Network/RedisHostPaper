package net.redishost.velocity;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.Socket;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public final class ClientSession {
    private static final AtomicLong IDS = new AtomicLong(1000);
    private final long id = IDS.incrementAndGet();
    private final Socket socket;
    private final OutputStream out;
    private final Set<String> channels = ConcurrentHashMap.newKeySet();
    private final Set<String> patterns = ConcurrentHashMap.newKeySet();
    private volatile int db;
    private volatile boolean authed;
    private volatile boolean closed;
    private volatile int protocolVersion = 2;
    private volatile String clientName = "";
    private volatile long lastReadNanos = System.nanoTime();
    private volatile long lastWriteNanos = System.nanoTime();

    public ClientSession(Socket socket, boolean authed) throws IOException {
        this.socket = socket;
        this.out = new BufferedOutputStream(socket.getOutputStream(), 64 * 1024);
        this.authed = authed;
    }

    public long id() { return id; }
    public int db() { return db; }
    public void db(int db) { this.db = db; }
    public boolean authed() { return authed; }
    public void authed(boolean authed) { this.authed = authed; }
    public Set<String> channels() { return channels; }
    public Set<String> patterns() { return patterns; }
    public boolean inPubSub() { return !channels.isEmpty() || !patterns.isEmpty(); }
    public String remote() { return String.valueOf(socket.getRemoteSocketAddress()); }
    public InetAddress remoteAddress() { return socket.getInetAddress(); }
    public int protocolVersion() { return protocolVersion; }
    public void protocolVersion(int version) { this.protocolVersion = version == 3 ? 3 : 2; }
    public String clientName() { return clientName; }
    public void clientName(String name) { this.clientName = name == null ? "" : name; }
    public void markRead() { lastReadNanos = System.nanoTime(); }
    public long idleReadMillis() { return Math.max(0L, (System.nanoTime() - lastReadNanos) / 1_000_000L); }
    public long idleWriteMillis() { return Math.max(0L, (System.nanoTime() - lastWriteNanos) / 1_000_000L); }

    public void send(RedisReply reply) throws IOException { sendRaw(reply.bytes()); }

    public void sendRaw(byte[] bytes) throws IOException {
        if (closed()) throw new IOException("client connection is closed");
        synchronized (out) {
            out.write(bytes);
            out.flush();
            lastWriteNanos = System.nanoTime();
        }
    }

    public void close() {
        if (closed) return;
        closed = true;
        try { socket.close(); } catch (IOException ignored) {}
    }

    public boolean closed() { return closed || socket.isClosed(); }
}
