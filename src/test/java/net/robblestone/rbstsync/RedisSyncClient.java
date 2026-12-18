package net.robblestone.rbstsync;

import java.io.*;
import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.Function;

final class RedisSyncClient implements Closeable {
    private final String host;
    private final int port;
    private final String password;
    private final int database;
    private final int connectTimeoutMs;
    private final int commandTimeoutMs;
    // All ordinary Redis commands share a bounded, reusable connection pool.
    // Pub/sub uses a separate dedicated connection because SUBSCRIBE changes protocol mode.
    private final Semaphore leases;
    private final int maxConnections;
    private final ConcurrentLinkedDeque<Idle> idle = new ConcurrentLinkedDeque<>();
    private final int acquireTimeoutMs;
    private final long idleTimeoutNanos;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong opened = new AtomicLong();
    private final AtomicLong reused = new AtomicLong();
    private final AtomicLong discarded = new AtomicLong();
    private final AtomicLong rejected = new AtomicLong();
    private static final long VERIFY_IDLE_NANOS = TimeUnit.SECONDS.toNanos(10);

    private record Idle(Connection connection, long releasedAt) {}

    RedisSyncClient(String host, int port, String password, int database, int connectTimeoutMs, int commandTimeoutMs) {
        this(host, port, password, database, connectTimeoutMs, commandTimeoutMs, 12, 300, 60);
    }

    RedisSyncClient(String host, int port, String password, int database, int connectTimeoutMs,
                    int commandTimeoutMs, int maxConnections, int acquireTimeoutMs, int idleSeconds) {
        this.host = host == null || host.isBlank() ? "127.0.0.1" : host.trim();
        this.port = port;
        this.password = password == null ? "" : password;
        this.database = database;
        this.connectTimeoutMs = Math.max(100, connectTimeoutMs);
        this.commandTimeoutMs = Math.max(100, commandTimeoutMs);
        this.maxConnections = Math.max(1, Math.min(64, maxConnections));
        this.leases = new Semaphore(this.maxConnections, true);
        this.acquireTimeoutMs = Math.max(10, Math.min(5000, acquireTimeoutMs));
        this.idleTimeoutNanos = TimeUnit.SECONDS.toNanos(Math.max(5, Math.min(3600, idleSeconds)));
    }

    boolean matchesEndpoint(String host,int port,int database){return this.host.equals(host)&&this.port==port&&this.database==database;}

    <T> T withConnection(Function<Connection, T> fn) throws IOException {
        Objects.requireNonNull(fn, "Redis callback");
        Connection c = borrow();
        boolean successful = false;
        try {
            T result = fn.apply(c);
            successful = !c.isBroken();
            return result;
        } finally {
            // Never put a connection back into circulation if the callback failed,
            // the connection had an I/O error, or the plugin is shutting down.
            if (successful && !closed.get() && c.isUsable()) {
                idle.addFirst(new Idle(c, System.nanoTime()));
                if (closed.get()) drainIdle();
            } else {
                discard(c);
            }
            leases.release();
        }
    }

    private Connection borrow() throws IOException {
        if (closed.get()) throw new IOException("Redis client pool is closed");
        boolean acquired;
        try {
            acquired = leases.tryAcquire(acquireTimeoutMs, TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IOException("Interrupted waiting for a Redis connection", e);
        }
        if (!acquired) {
            rejected.incrementAndGet();
            throw new IOException("Redis connection pool exhausted; refusing to open unbounded sockets");
        }
        try {
            if (closed.get()) throw new IOException("Redis client pool is closed");
            Idle entry;
            while ((entry = idle.pollFirst()) != null) {
                Connection c = entry.connection();
                if (!c.isUsable() || System.nanoTime() - entry.releasedAt() > idleTimeoutNanos) {
                    discard(c);
                    continue;
                }
                try {
                    // Other consumers temporarily shorten this socket's timeout for handoffs.
                    // Restore the default before it is handed to another operation.
                    c.setReadTimeout(commandTimeoutMs);
                    if (System.nanoTime() - entry.releasedAt() > VERIFY_IDLE_NANOS) {
                        if (!"PONG".equalsIgnoreCase(String.valueOf(c.command("PING")))) {
                            discard(c);
                            continue;
                        }
                    }
                    reused.incrementAndGet();
                    return c;
                } catch (RuntimeException | IOException ex) {
                    discard(c);
                }
            }
            Connection fresh = connect(commandTimeoutMs);
            opened.incrementAndGet();
            if (closed.get()) {
                discard(fresh);
                throw new IOException("Redis client pool is closed");
            }
            return fresh;
        } catch (IOException | RuntimeException | Error ex) {
            leases.release();
            throw ex;
        }
    }

    // Deliberately unpooled: the long-lived SUBSCRIBE socket cannot execute commands.
    Connection connect(int readTimeoutMs) throws IOException {
        Socket socket = new Socket();
        try {
            socket.setTcpNoDelay(true);
            socket.setKeepAlive(true);
            socket.connect(new InetSocketAddress(host, port), connectTimeoutMs);
            socket.setSoTimeout(Math.max(0, readTimeoutMs));
            Connection c = new Connection(socket);
            if (!password.isEmpty()) c.command("AUTH", password);
            if (database >= 0) c.command("SELECT", String.valueOf(database));
            return c;
        } catch (IOException | RuntimeException | Error ex) {
            // Also close failures during socket.connect(), not only AUTH/SELECT failures.
            try { socket.close(); } catch (IOException ignored) {}
            throw ex;
        }
    }

    private void discard(Connection c) {
        discarded.incrementAndGet();
        try { c.close(); } catch (IOException ignored) {}
    }

    private void drainIdle() {
        Idle entry;
        while ((entry = idle.pollFirst()) != null) discard(entry.connection());
    }

    String poolStats() {
        return "inUse=" + (maxConnections - leases.availablePermits()) + "/" + maxConnections
                + " idle=" + idle.size() + " opened=" + opened.get() + " reused=" + reused.get()
                + " discarded=" + discarded.get() + " rejected=" + rejected.get();
    }

    @Override public void close() {
        closed.set(true);
        drainIdle();
    }

    static final class Connection implements Closeable {
        private final Socket socket;
        private volatile boolean broken;
        private final BufferedInputStream in;
        private final BufferedOutputStream out;
        private static final int MAX_BULK_BYTES = 16 * 1024 * 1024;
        private static final int MAX_ARRAY_ELEMENTS = 100_000;
        private static final int MAX_LINE_BYTES = 8192;
        private static final int MAX_REPLY_DEPTH = 32;

        Connection(Socket socket) throws IOException {
            this.socket = socket;
            this.in = new BufferedInputStream(socket.getInputStream());
            this.out = new BufferedOutputStream(socket.getOutputStream());
        }

        synchronized Object command(String... args) {
            try {
                writeCommand(args);
                return readReply();
            } catch (RedisError e) {
                // A normal Redis -ERR response does not corrupt RESP framing.
                throw e;
            } catch (IOException | RuntimeException e) {
                broken = true;
                throw new RedisError("Redis command failed: " + safeCommand(args), e);
            }
        }

        synchronized List<Object> pipeline(List<String[]> commands) {
            if (commands == null || commands.isEmpty()) return List.of();
            try {
                List<String[]> valid = new ArrayList<>(commands.size());
                for (String[] args : commands) {
                    if (args == null || args.length == 0) continue;
                    writeCommand(args, false);
                    valid.add(args);
                }
                if (valid.isEmpty()) return List.of();
                out.flush();
                List<Object> replies = new ArrayList<>(valid.size());
                for (int i = 0; i < valid.size(); i++) replies.add(readReply());
                return replies;
            } catch (RedisError e) {
                throw e;
            } catch (IOException | RuntimeException e) {
                broken = true;
                throw new RedisError("Redis pipeline failed", e);
            }
        }

        synchronized void subscribe(String channel) throws IOException {
            writeCommand(new String[]{"SUBSCRIBE", channel});
        }

        synchronized Object readReplyBlocking() throws IOException {
            return readReply();
        }

        synchronized void setReadTimeout(int ms) throws SocketException {
            socket.setSoTimeout(Math.max(0, ms));
        }

        private void writeCommand(String[] args) throws IOException {
            writeCommand(args, true);
        }

        private void writeCommand(String[] args, boolean flush) throws IOException {
            out.write(('*' + String.valueOf(args.length) + "\r\n").getBytes(StandardCharsets.UTF_8));
            for (String arg : args) {
                byte[] data = (arg == null ? "" : arg).getBytes(StandardCharsets.UTF_8);
                out.write(('$' + String.valueOf(data.length) + "\r\n").getBytes(StandardCharsets.UTF_8));
                out.write(data);
                out.write('\r'); out.write('\n');
            }
            if (flush) out.flush();
        }

        private Object readReply() throws IOException {
            return readReply(0);
        }

        private Object readReply(int depth) throws IOException {
            if (depth > MAX_REPLY_DEPTH) throw new RedisError("Redis reply exceeded nesting limit");
            int type = in.read();
            if (type == -1) throw new EOFException("Redis closed connection");
            return switch (type) {
                case '+' -> readLine();
                case '-' -> throw new RedisError(readLine());
                case ':' -> Long.parseLong(readLine());
                case '$' -> readBulkString();
                case '*' -> readArray(depth + 1);
                default -> throw new RedisError("Unknown Redis reply type: " + (char) type);
            };
        }

        private String readBulkString() throws IOException {
            int len = Integer.parseInt(readLine());
            if (len == -1) return null;
            if (len < 0 || len > MAX_BULK_BYTES) throw new RedisError("Redis bulk response too large/invalid");
            byte[] data = in.readNBytes(len);
            if (data.length != len) throw new EOFException("Incomplete Redis bulk response");
            expectCrLf();
            return new String(data, StandardCharsets.UTF_8);
        }

        private List<Object> readArray(int depth) throws IOException {
            int count = Integer.parseInt(readLine());
            if (count == -1) return null;
            if (count < 0 || count > MAX_ARRAY_ELEMENTS) throw new RedisError("Redis array response too large/invalid");
            List<Object> list = new ArrayList<>(count);
            for (int i = 0; i < count; i++) list.add(readReply(depth));
            return list;
        }

        private String readLine() throws IOException {
            ByteArrayOutputStream baos = new ByteArrayOutputStream(64);
            int prev = -1;
            while (true) {
                int c = in.read();
                if (c == -1) throw new EOFException("Redis closed while reading line");
                if (prev == '\r' && c == '\n') break;
                if (prev != -1) baos.write(prev);
                if (baos.size() > MAX_LINE_BYTES) throw new RedisError("Redis line exceeded size limit");
                prev = c;
            }
            return baos.toString(StandardCharsets.UTF_8);
        }

        private void expectCrLf() throws IOException {
            int r = in.read();
            int n = in.read();
            if (r != '\r' || n != '\n') throw new EOFException("Expected Redis CRLF");
        }

        boolean isBroken() { return broken; }
        boolean isUsable() { return !broken && socket.isConnected() && !socket.isClosed(); }

        @Override public void close() throws IOException { broken = true; socket.close(); }
    }

    static void hset(Connection c, String key, Map<String, String> values) {
        if (values == null || values.isEmpty()) return;
        List<String> args = new ArrayList<>(2 + values.size() * 2);
        args.add("HSET"); args.add(key);
        for (Map.Entry<String, String> e : values.entrySet()) {
            if (e.getKey() == null || e.getKey().isBlank()) continue;
            args.add(e.getKey());
            args.add(e.getValue() == null ? "" : e.getValue());
        }
        if (args.size() > 2) c.command(args.toArray(String[]::new));
    }

    static String hget(Connection c, String key, String field) {
        Object r = c.command("HGET", key, field);
        return r == null ? null : String.valueOf(r);
    }

    static Map<String, String> hgetall(Connection c, String key) {
        Object reply = c.command("HGETALL", key);
        Map<String, String> out = new LinkedHashMap<>();
        if (!(reply instanceof List<?> list)) return out;
        for (int i = 0; i + 1 < list.size(); i += 2) {
            Object k = list.get(i);
            Object v = list.get(i + 1);
            if (k != null) out.put(String.valueOf(k), v == null ? "" : String.valueOf(v));
        }
        return out;
    }

    static Set<String> smembers(Connection c, String key) {
        Object reply = c.command("SMEMBERS", key);
        Set<String> out = new LinkedHashSet<>();
        if (reply instanceof List<?> list) for (Object o : list) if (o != null) out.add(String.valueOf(o));
        return out;
    }

    static void publish(Connection c, String channel, String payload) {
        c.command("PUBLISH", channel, payload);
    }

    private static String safeCommand(String[] args) {
        if (args == null || args.length == 0) return "";
        if (args[0].equalsIgnoreCase("AUTH")) return "AUTH ***";
        return String.join(" ", args.length > 5 ? Arrays.copyOf(args, 5) : args);
    }

    static final class RedisError extends RuntimeException {
        RedisError(String message) { super(message); }
        RedisError(String message, Throwable cause) { super(message, cause); }
    }
}
