package net.redishost.velocity;

import java.io.BufferedInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.net.*;
import jdk.net.ExtendedSocketOptions;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;

public final class RedisServer {
    private final LogSink logger;
    private volatile RedisHostConfig config;
    private final RedisDataStore store;
    private final PubSubBroker broker = new PubSubBroker();
    private final Set<ClientSession> clients = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private ExecutorService clientPool;
    private ScheduledExecutorService maintenance;
    private ServerSocket serverSocket;
    private Thread acceptThread;
    private CompletableFuture<Void> recovery;
    private final AtomicLong acceptedClients = new AtomicLong();
    private final AtomicLong disconnectedClients = new AtomicLong();
    private final AtomicLong rejectedClients = new AtomicLong();
    private final AtomicLong allowlistRejectedClients = new AtomicLong();
    private final AtomicLong remoteClosedClients = new AtomicLong();
    private final AtomicLong ioDisconnectedClients = new AtomicLong();
    private final AtomicLong protocolDisconnectedClients = new AtomicLong();
    private final AtomicLong commandErrorsRecovered = new AtomicLong();
    private volatile VelenorCompatibilityReport velenorCompatibility =
            new VelenorCompatibilityReport(false, 0, 0, List.of("not checked yet"));

    public RedisServer(LogSink logger, RedisHostConfig config, Path dataDir) {
        this.logger = logger;
        this.config = config;
        this.store = new RedisDataStore(logger, config, dataDir);
    }

    public void start() throws IOException {
        if (!running.compareAndSet(false, true)) return;

        clientPool = Executors.newVirtualThreadPerTaskExecutor();
        maintenance = Executors.newScheduledThreadPool(2, r -> {
            Thread t = new Thread(r, "RedisHost-Maintenance");
            t.setDaemon(true);
            return t;
        });

        serverSocket = new ServerSocket();
        serverSocket.setReuseAddress(true);
        if (config.socketReceiveBufferBytes > 0) {
            try { serverSocket.setReceiveBufferSize(config.socketReceiveBufferBytes); }
            catch (SocketException e) { logger.warn("Unable to set Redis accept receive buffer: {}", e.toString()); }
        }
        serverSocket.bind(new InetSocketAddress(config.bindHost, config.port), config.acceptBacklog);

        if (config.asyncStartupLoad) {
            recovery = store.loadAsync().whenComplete((ok, err) -> {
                if (err == null) {
                    logger.info("RedisHost startup recovery finished: {}", store.loadStatus());
                    if (running.get()) runAndLogVelenorCompatibilityCheck();
                } else {
                    logger.warn("RedisHost startup recovery failed", err);
                }
            });
            logger.info("RedisHost startup recovery is running asynchronously; data commands return LOADING until recovery finishes.");
        } else {
            store.load();
            runAndLogVelenorCompatibilityCheck();
        }

        acceptThread = new Thread(this::acceptLoop, "RedisHost-Acceptor");
        acceptThread.setDaemon(true);
        acceptThread.start();

        maintenance.scheduleAtFixedRate(store::maybeSnapshot, 10, 10, TimeUnit.SECONDS);
        maintenance.scheduleAtFixedRate(store::maybeBackup, 30, 60, TimeUnit.SECONDS);
        if (config.appendFsync.equals("everysec")) maintenance.scheduleAtFixedRate(store::flushAof, 1, 1, TimeUnit.SECONDS);

        logger.info("RedisHost listening on {}:{} with {} DB(s), maxClients={}, backlog={}, keepAlive={}, maxMemory={} MB",
                config.bindHost, config.port, config.databases, config.maxClients, config.acceptBacklog,
                config.tcpKeepAlive, config.maxMemoryBytes <= 0 ? 0 : config.maxMemoryBytes / 1024 / 1024);
        if (config.ipAllowlist.enabled()) {
            logger.info("RedisHost IP allowlist enabled with {} rule(s): {}", config.ipAllowlist.size(), String.join(", ", config.allowedIps));
        } else {
            logger.warn("RedisHost IP allowlist is disabled because safety.allowed-ips is empty. Password authentication remains {}.",
                    config.requirePassword ? "enabled" : "disabled");
        }
    }

    private void acceptLoop() {
        while (running.get()) {
            try {
                Socket socket = serverSocket.accept();
                if (!running.get()) { socket.close(); break; }
                RedisHostConfig current = config;

                // Enforce the source-IP guard before socket tuning, session allocation,
                // authentication parsing, or the global max-client accounting. Unknown
                // sources therefore cannot consume Redis client slots.
                InetAddress remoteAddress = socket.getInetAddress();
                if (!current.ipAllowlist.allows(remoteAddress)) {
                    rejectByAllowlist(socket, remoteAddress);
                    continue;
                }

                configureSocket(socket, current);
                if (current.maxClients > 0 && clients.size() >= current.maxClients) {
                    rejectedClients.incrementAndGet();
                    try {
                        socket.getOutputStream().write(Resp.error("ERR max number of clients reached"));
                        socket.getOutputStream().flush();
                    } finally {
                        socket.close();
                    }
                    continue;
                }
                ClientSession client = new ClientSession(socket, !current.requirePassword);
                clients.add(client);
                acceptedClients.incrementAndGet();
                clientPool.execute(() -> handleClient(client, socket));
            } catch (SocketException e) {
                if (running.get()) logger.warn("Redis accept socket error", e);
            } catch (Exception e) {
                if (running.get()) logger.warn("Redis accept error", e);
            }
        }
    }

    private void rejectByAllowlist(Socket socket, InetAddress remoteAddress) {
        rejectedClients.incrementAndGet();
        long rejected = allowlistRejectedClients.incrementAndGet();
        try {
            socket.close();
        } catch (IOException ignored) {
        }

        // Avoid turning a connection flood into a log flood. The first rejection
        // and then every 1,000th rejection are enough for diagnosis.
        if (rejected == 1 || rejected % 1000 == 0) {
            String ip = remoteAddress == null ? "unknown" : remoteAddress.getHostAddress();
            logger.warn("RedisHost rejected disallowed source IP {} (allowlist rejections={})", ip, rejected);
        }
    }

    private void configureSocket(Socket socket, RedisHostConfig current) throws SocketException {
        socket.setTcpNoDelay(current.tcpNoDelay);
        socket.setKeepAlive(current.tcpKeepAlive);
        if (current.socketReceiveBufferBytes > 0) socket.setReceiveBufferSize(current.socketReceiveBufferBytes);
        if (current.socketSendBufferBytes > 0) socket.setSendBufferSize(current.socketSendBufferBytes);
        if (current.idleTimeoutSeconds > 0) socket.setSoTimeout(current.idleTimeoutSeconds * 1000);
        if (current.tcpKeepAlive) {
            try {
                socket.setOption(ExtendedSocketOptions.TCP_KEEPIDLE, current.tcpKeepAliveIdleSeconds);
                socket.setOption(ExtendedSocketOptions.TCP_KEEPINTERVAL, current.tcpKeepAliveIntervalSeconds);
                socket.setOption(ExtendedSocketOptions.TCP_KEEPCOUNT, current.tcpKeepAliveCount);
            } catch (UnsupportedOperationException | IOException e) {
                if (current.debug) logger.info("OS-specific Redis TCP keepalive tuning unavailable: {}", e.toString());
            }
        }
    }

    private void handleClient(ClientSession client, Socket socket) {
        String disconnectReason = "remote-close";
        try (socket; InputStream in = new BufferedInputStream(socket.getInputStream(), 64 * 1024)) {
            while (running.get() && !client.closed()) {
                Resp.Command command;
                try {
                    command = Resp.readCommand(in);
                } catch (EOFException e) {
                    remoteClosedClients.incrementAndGet();
                    break;
                } catch (IOException e) {
                    protocolDisconnectedClients.incrementAndGet();
                    disconnectReason = "protocol: " + e.getMessage();
                    break;
                }
                if (command == null) {
                    remoteClosedClients.incrementAndGet();
                    break;
                }
                if (command.isEmpty()) continue;
                client.markRead();
                String cmd = command.text(0).toUpperCase(Locale.ROOT);
                try {
                    RedisReply reply = handleCommand(client, command);
                    if (reply != null) client.send(reply);
                    if (cmd.equals("QUIT")) break;
                } catch (IllegalArgumentException e) {
                    commandErrorsRecovered.incrementAndGet();
                    client.send(RedisReply.error("ERR " + safeErrorMessage(e)));
                } catch (RuntimeException e) {
                    commandErrorsRecovered.incrementAndGet();
                    if (config.debug) logger.warn("Recovered Redis command error from {} for {}: {}", client.remote(), cmd, e.toString());
                    client.send(RedisReply.error("ERR command failed without closing the connection"));
                }
            }
        } catch (SocketTimeoutException e) {
            ioDisconnectedClients.incrementAndGet();
            disconnectReason = "idle-timeout";
        } catch (SocketException e) {
            ioDisconnectedClients.incrementAndGet();
            disconnectReason = "socket: " + e.getMessage();
        } catch (IOException e) {
            ioDisconnectedClients.incrementAndGet();
            disconnectReason = "io: " + e.getMessage();
        } finally {
            broker.remove(client);
            clients.remove(client);
            disconnectedClients.incrementAndGet();
            client.close();
            if (config.debug && running.get()) {
                logger.info("Client {} disconnected ({})", client.remote(), disconnectReason);
            }
        }
    }

    private String safeErrorMessage(Throwable error) {
        String message = error.getMessage();
        if (message == null || message.isBlank()) return "invalid command arguments";
        return message.replace('\r', ' ').replace('\n', ' ');
    }

    private RedisReply handleCommand(ClientSession client, Resp.Command command) throws IOException {
        List<String> a = command.strings();
        String cmd = a.get(0).toUpperCase(Locale.ROOT);

        if (cmd.equals("QUIT")) {
            return RedisReply.simple("OK");
        }

        if (cmd.equals("AUTH")) {
            return handleAuth(client, a);
        }

        
        
        
        
        
        if (cmd.equals("HELLO")) {
            return handleHello(client, a);
        }
        if (config.requirePassword && !client.authed()) {
            if (cmd.equals("PING")) return a.size() > 1 ? RedisReply.bulk(a.get(1)) : RedisReply.simple("PONG");
            if (cmd.equals("CLIENT") && a.size() >= 2 &&
                    (a.get(1).equalsIgnoreCase("SETINFO") || a.get(1).equalsIgnoreCase("SETNAME"))) {
                return RedisReply.simple("OK");
            }
            return RedisReply.error("NOAUTH Authentication required.");
        }

        if (client.protocolVersion() == 2 && client.inPubSub() && !(cmd.equals("SUBSCRIBE") || cmd.equals("UNSUBSCRIBE") || cmd.equals("PSUBSCRIBE") || cmd.equals("PUNSUBSCRIBE") || cmd.equals("PING") || cmd.equals("QUIT"))) {
            return RedisReply.error("ERR only (P|S)SUBSCRIBE / (P|S)UNSUBSCRIBE / PING / QUIT allowed in this context");
        }

        switch (cmd) {
            case "PING" -> {
                if (client.inPubSub()) {
                    String payload = a.size() > 1 ? a.get(1) : "";
                    client.sendRaw(pubSubFrame(client, List.of(Resp.bulk("pong"), Resp.bulk(payload))));
                    return null;
                }
                return a.size() > 1 ? RedisReply.bulk(a.get(1)) : RedisReply.simple("PONG");
            }
            case "ECHO" -> {
                if (a.size() != 2) return RedisReply.error("ERR wrong number of arguments for 'echo'");
                return RedisReply.bulk(a.get(1));
            }
            case "SELECT" -> {
                if (a.size() != 2) return RedisReply.error("ERR wrong number of arguments for 'select'");
                int db = Integer.parseInt(a.get(1));
                if (db < 0 || db >= config.databases) return RedisReply.error("ERR DB index is out of range");
                client.db(db);
                return RedisReply.simple("OK");
            }
            case "PUBLISH" -> {
                if (a.size() != 3) return RedisReply.error("ERR wrong number of arguments for 'publish'");
                return RedisReply.integer(broker.publish(a.get(1), command.bytes(2)));
            }
            case "SUBSCRIBE" -> {
                if (a.size() < 2) return RedisReply.error("ERR wrong number of arguments for 'subscribe'");
                for (int i = 1; i < a.size(); i++) {
                    int count = broker.subscribe(client, a.get(i));
                    client.sendRaw(pubSubFrame(client, List.of(Resp.bulk("subscribe"), Resp.bulk(a.get(i)), Resp.integer(count))));
                }
                return null;
            }
            case "UNSUBSCRIBE" -> {
                if (a.size() == 1) {
                    for (String ch : new ArrayList<>(client.channels())) {
                        int count = broker.unsubscribe(client, ch);
                        client.sendRaw(pubSubFrame(client, List.of(Resp.bulk("unsubscribe"), Resp.bulk(ch), Resp.integer(count))));
                    }
                } else {
                    for (int i = 1; i < a.size(); i++) {
                        int count = broker.unsubscribe(client, a.get(i));
                        client.sendRaw(pubSubFrame(client, List.of(Resp.bulk("unsubscribe"), Resp.bulk(a.get(i)), Resp.integer(count))));
                    }
                }
                return null;
            }
            case "PSUBSCRIBE" -> {
                if (a.size() < 2) return RedisReply.error("ERR wrong number of arguments for 'psubscribe'");
                for (int i = 1; i < a.size(); i++) {
                    int count = broker.psubscribe(client, a.get(i));
                    client.sendRaw(pubSubFrame(client, List.of(Resp.bulk("psubscribe"), Resp.bulk(a.get(i)), Resp.integer(count))));
                }
                return null;
            }
            case "PUNSUBSCRIBE" -> {
                if (a.size() == 1) {
                    for (String pat : new ArrayList<>(client.patterns())) {
                        int count = broker.punsubscribe(client, pat);
                        client.sendRaw(pubSubFrame(client, List.of(Resp.bulk("punsubscribe"), Resp.bulk(pat), Resp.integer(count))));
                    }
                } else {
                    for (int i = 1; i < a.size(); i++) {
                        int count = broker.punsubscribe(client, a.get(i));
                        client.sendRaw(pubSubFrame(client, List.of(Resp.bulk("punsubscribe"), Resp.bulk(a.get(i)), Resp.integer(count))));
                    }
                }
                return null;
            }
            case "INFO" -> {
                return RedisReply.bulk(infoString());
            }
            case "CLIENT" -> {
                if (a.size() >= 2 && a.get(1).equalsIgnoreCase("ID")) return RedisReply.integer(client.id());
                if (a.size() >= 2 && a.get(1).equalsIgnoreCase("SETNAME")) {
                    if (a.size() >= 3) client.clientName(a.get(2));
                    return RedisReply.simple("OK");
                }
                if (a.size() >= 2 && a.get(1).equalsIgnoreCase("GETNAME")) {
                    return client.clientName().isEmpty() ? RedisReply.bulk(null) : RedisReply.bulk(client.clientName());
                }
                if (a.size() >= 2 && a.get(1).equalsIgnoreCase("SETINFO")) return RedisReply.simple("OK");
                if (a.size() >= 2 && a.get(1).equalsIgnoreCase("LIST")) return RedisReply.bulk(clientList());
                return RedisReply.simple("OK");
            }
            case "CONFIG" -> {
                if (a.size() >= 2 && a.get(1).equalsIgnoreCase("GET")) return RedisReply.array(List.of());
                return RedisReply.simple("OK");
            }
            case "COMMAND" -> {
                return RedisReply.array(List.of());
            }
            case "HELLO" -> {
                return handleHello(client, a);
            }
            case "SAVE", "BGSAVE" -> {
                if (!store.isReady()) return loadingReply();
                store.saveSnapshot();
                store.flushAof();
                return RedisReply.simple("OK");
            }
            default -> {
                if (!store.isReady()) return loadingReply();
                return store.execute(client.db(), command, true);
            }
        }
    }


    private RedisReply loadingReply() {
        Throwable failure = store.loadFailure();
        if (failure != null) return RedisReply.error("ERR RedisHost startup recovery failed: " + failure);
        return RedisReply.error("LOADING RedisHost is still loading persistence: " + store.loadStatus());
    }

    private RedisReply handleAuth(ClientSession client, List<String> a) {
        if (a.size() == 2 && Objects.equals(a.get(1), config.password)) {
            client.authed(true);
            return RedisReply.simple("OK");
        }
        if (a.size() == 3 && Objects.equals(a.get(2), config.password)) {
            client.authed(true);
            return RedisReply.simple("OK");
        }
        return RedisReply.error("ERR invalid password");
    }

    private RedisReply handleHello(ClientSession client, List<String> a) {
        int protocol = 2;
        if (a.size() >= 2) {
            try {
                protocol = Integer.parseInt(a.get(1));
            } catch (NumberFormatException e) {
                return RedisReply.error("NOPROTO unsupported protocol version");
            }
        }
        if (protocol != 2 && protocol != 3) {
            return RedisReply.error("NOPROTO unsupported protocol version");
        }

        for (int i = 2; i < a.size(); i++) {
            String token = a.get(i);
            if (token.equalsIgnoreCase("AUTH")) {
                if (i + 2 >= a.size()) return RedisReply.error("ERR syntax error");
                String suppliedPassword = a.get(i + 2);
                if (!Objects.equals(suppliedPassword, config.password)) {
                    return RedisReply.error("WRONGPASS invalid username-password pair or user is disabled.");
                }
                client.authed(true);
                i += 2;
                continue;
            }
            if (token.equalsIgnoreCase("SETNAME")) {
                if (i + 1 >= a.size()) return RedisReply.error("ERR syntax error");
                client.clientName(a.get(++i));
                continue;
            }
            return RedisReply.error("ERR syntax error");
        }

        if (config.requirePassword && !client.authed()) {
            return RedisReply.error("NOAUTH Authentication required.");
        }

        client.protocolVersion(protocol);
        if (protocol == 3) {
            return RedisReply.raw(Resp.helloMap(client.id(), 3));
        }
        return RedisReply.raw(Resp.mixedArray(List.of(
                Resp.bulk("server"), Resp.bulk("redishost"),
                Resp.bulk("version"), Resp.bulk("1.1.11-velenor"),
                Resp.bulk("proto"), Resp.integer(2),
                Resp.bulk("id"), Resp.integer(client.id()),
                Resp.bulk("mode"), Resp.bulk("standalone"),
                Resp.bulk("role"), Resp.bulk("master"),
                Resp.bulk("modules"), Resp.mixedArray(List.of())
        )));
    }

    private byte[] pubSubFrame(ClientSession client, List<byte[]> parts) {
        return client.protocolVersion() == 3 ? Resp.push(parts) : Resp.mixedArray(parts);
    }

    private String infoString() {
        if (!store.isReady()) {
            return "# Server\r\n" +
                    "redis_version:7.2.0-compatible\r\n" +
                    "redishost_version:1.1.11-velenor\r\n" +
                "rbst_auction_script_mode:sha1-allowlist\r\n" +
                "rbst_auction_script_count:3\r\n" +
                    "process_id:" + ProcessHandle.current().pid() + "\r\n" +
                    "loading:1\r\n" +
                    "redishost_load_status:" + store.loadStatus().replace("\r", " ").replace("\n", " ") + "\r\n";
        }
        return "# Server\r\n" +
                "redis_version:7.2.0-compatible\r\n" +
                "redishost_version:1.1.11-velenor\r\n" +
                "rbst_auction_script_mode:sha1-allowlist\r\n" +
                "rbst_auction_script_count:3\r\n" +
                "process_id:" + ProcessHandle.current().pid() + "\r\n" +
                "# Clients\r\n" +
                "connected_clients:" + clients.size() + "\r\n" +
                "maxclients:" + config.maxClients + "\r\n" +
                "redishost_total_accepted_clients:" + acceptedClients.get() + "\r\n" +
                "redishost_total_disconnected_clients:" + disconnectedClients.get() + "\r\n" +
                "redishost_remote_closed_clients:" + remoteClosedClients.get() + "\r\n" +
                "redishost_io_disconnected_clients:" + ioDisconnectedClients.get() + "\r\n" +
                "redishost_protocol_disconnected_clients:" + protocolDisconnectedClients.get() + "\r\n" +
                "redishost_command_errors_recovered:" + commandErrorsRecovered.get() + "\r\n" +
                "redishost_rejected_clients:" + rejectedClients.get() + "\r\n" +
                "redishost_allowlist_rejected_clients:" + allowlistRejectedClients.get() + "\r\n" +
                "# Memory\r\n" +
                "used_memory:" + store.approximateBytes() + "\r\n" +
                "maxmemory:" + config.maxMemoryBytes + "\r\n" +
                "maxmemory_policy:" + config.maxMemoryPolicy + "\r\n" +
                "# Stats\r\n" +
                "total_commands_processed:" + store.totalCommands() + "\r\n" +
                "rejected_writes:" + store.rejectedWrites() + "\r\n" +
                "redishost_aof_file_bytes:" + store.aofFileBytes() + "\r\n" +
                "redishost_aof_logged_commands:" + store.aofLoggedCommands() + "\r\n" +
                "redishost_aof_rewrite_queued:" + (store.aofRewriteQueued() ? 1 : 0) + "\r\n" +
                "pubsub_messages:" + broker.publishedMessages() + "\r\n" +
                "pubsub_failed_deliveries:" + broker.failedDeliveries() + "\r\n" +
                "# RBST Velenor\r\n" +
                "rbst_velenor_compatible:" + (velenorCompatibility.compatible() ? 1 : 0) + "\r\n" +
                "rbst_velenor_checks_passed:" + velenorCompatibility.checksPassed() + "\r\n" +
                "rbst_velenor_checks_run:" + velenorCompatibility.checksRun() + "\r\n" +
                "rbst_velenor_bounty_compatible:" + (velenorCompatibility.compatible() ? 1 : 0) + "\r\n" +
                "rbst_velenor_community_compatible:" + (velenorCompatibility.compatible() ? 1 : 0) + "\r\n" +
                "# Keyspace\r\n" +
                "total_keys:" + store.totalKeys() + "\r\n";
    }

    private String clientList() {
        StringBuilder b = new StringBuilder();
        for (ClientSession c : clients) {
            b.append("id=").append(c.id())
                    .append(" addr=").append(c.remote())
                    .append(" name=").append(c.clientName().isEmpty() ? "" : c.clientName())
                    .append(" db=").append(c.db())
                    .append(" resp=").append(c.protocolVersion())
                    .append(" idle=").append(c.idleReadMillis() / 1000L)
                    .append(" sub=").append(c.channels().size())
                    .append(" psub=").append(c.patterns().size())
                    .append("\n");
        }
        return b.toString();
    }

    public synchronized void reloadConfig(RedisHostConfig newConfig) throws IOException {
        this.config = newConfig;
        store.reloadConfig(newConfig);

        int disconnectedByAllowlist = 0;
        if (newConfig.ipAllowlist.enabled()) {
            for (ClientSession client : clients) {
                if (!newConfig.ipAllowlist.allows(client.remoteAddress())) {
                    client.close();
                    disconnectedByAllowlist++;
                }
            }
        }

        logger.info("RedisHost live config reloaded. IP allowlist={} ({} rule(s)); closed {} existing disallowed connection(s). " +
                        "bind/port/database/persistence-file changes still require a server restart.",
                newConfig.ipAllowlist.enabled(), newConfig.ipAllowlist.size(), disconnectedByAllowlist);
    }

    private void runAndLogVelenorCompatibilityCheck() {
        VelenorCompatibilityReport report = runVelenorCompatibilityCheck();
        if (report.compatible()) {
            logger.info("RedisHost Season Velenor compatibility passed ({}/{}): bounty/community hash, set and float-increment primitives are ready.",
                    report.checksPassed(), report.checksRun());
        } else {
            logger.warn("RedisHost Season Velenor compatibility FAILED ({}/{}): {}",
                    report.checksPassed(), report.checksRun(), String.join("; ", report.failures()));
        }
    }

    public VelenorCompatibilityReport runVelenorCompatibilityCheck() {
        VelenorCompatibilityReport report = store.verifyVelenorCompatibility();
        this.velenorCompatibility = report;
        return report;
    }

    public String velenorCompatibilitySummary() {
        return velenorCompatibility.summary();
    }

    public void shutdown() {
        if (!running.compareAndSet(true, false)) return;
        try { if (serverSocket != null) serverSocket.close(); } catch (IOException ignored) {}
        // Drain workers before closing persistence.
        if (acceptThread != null) {
            boolean interrupted = false;
            while (acceptThread.isAlive()) {
                try { acceptThread.join(); } catch (InterruptedException e) { interrupted = true; }
            }
            if (interrupted) Thread.currentThread().interrupt();
        }
        for (ClientSession c : clients) c.close();
        if (maintenance != null) { maintenance.shutdown(); awaitStopped(maintenance); }
        if (clientPool != null) { clientPool.shutdown(); awaitStopped(clientPool); }
        clients.clear();
        // Delayed recovery must not reopen the journal after disable.
        if (recovery != null) {
            try { recovery.join(); } catch (CompletionException ignored) { /* failure already logged */ }
        }
        try {
            store.close();
            logger.info("RedisHost saved snapshot and shut down cleanly.");
        } catch (IOException e) {
            logger.warn("RedisHost failed to save cleanly on shutdown", e);
        }
    }

    static void awaitStopped(ExecutorService executor) {
        boolean interrupted = false;
        while (!executor.isTerminated()) {
            try { executor.awaitTermination(1, TimeUnit.SECONDS); }
            catch (InterruptedException e) { interrupted = true; }
        }
        if (interrupted) Thread.currentThread().interrupt();
    }

    public int clients() { return clients.size(); }
    public int maxClients() { return config.maxClients; }
    public long acceptedClients() { return acceptedClients.get(); }
    public long disconnectedClients() { return disconnectedClients.get(); }
    public long rejectedClients() { return rejectedClients.get(); }
    public long allowlistRejectedClients() { return allowlistRejectedClients.get(); }
    public long remoteClosedClients() { return remoteClosedClients.get(); }
    public long ioDisconnectedClients() { return ioDisconnectedClients.get(); }
    public long protocolDisconnectedClients() { return protocolDisconnectedClients.get(); }
    public long commandErrorsRecovered() { return commandErrorsRecovered.get(); }
    public long pubSubFailedDeliveries() { return broker.failedDeliveries(); }
    public long keys() { return store.isReady() ? store.totalKeys() : 0; }
    public long memoryBytes() { return store.isReady() ? store.approximateBytes() : 0; }
    public long commands() { return store.isReady() ? store.totalCommands() : 0; }
    public long aofBytes() { return store.aofFileBytes(); }
    public long aofLoggedCommands() { return store.aofLoggedCommands(); }
    public boolean aofRewriteQueued() { return store.aofRewriteQueued(); }
    public long subscriptions() { return broker.subscriptionCount(); }
    public boolean ready() { return store.isReady(); }
    public String loadStatus() { return store.loadStatus(); }
    public void saveNow() throws IOException { if (!store.isReady()) throw new IOException("RedisHost is still loading: " + store.loadStatus()); store.saveSnapshot(); if (config.useAof) store.rewriteAof(); store.flushAof(); }
    public Path backupNow() throws IOException { return store.createBackup(); }
    public String lastBackupStatus() { return store.lastBackupStatus(); }
}
