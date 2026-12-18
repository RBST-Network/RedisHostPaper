package net.redishost.velocity;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

public final class RedisHostConfig {
    public final String bindHost;
    public final int port;
    public final String password;
    public final int databases;
    public final int maxClients;
    public final int clientThreads;
    public final int acceptBacklog;
    public final boolean tcpNoDelay;
    public final boolean tcpKeepAlive;
    public final int tcpKeepAliveIdleSeconds;
    public final int tcpKeepAliveIntervalSeconds;
    public final int tcpKeepAliveCount;
    public final int socketReceiveBufferBytes;
    public final int socketSendBufferBytes;
    public final int idleTimeoutSeconds;
    public final boolean useAof;
    public final String appendFsync;
    public final boolean snapshotEnabled;
    public final int snapshotIntervalSeconds;
    public final int snapshotMinChanges;
    public final int aofRewriteMinChanges;
    public final boolean aofAutoRewriteEnabled;
    public final long aofAutoRewriteMinBytes;
    public final int aofAutoRewriteMinChanges;
    public final int aofAutoRewriteCooldownSeconds;
    public final boolean aofLogSelectOnChangeOnly;
    public final boolean aofSkipNoopWrites;
    public final String snapshotFile;
    public final String aofFile;
    public final boolean backupsEnabled;
    public final int backupIntervalHours;
    public final int backupRetentionDays;
    public final String backupDirectory;
    public final long maxMemoryBytes;
    public final String maxMemoryPolicy;
    public final boolean requirePassword;
    public final List<String> allowedIps;
    public final IpAllowlist ipAllowlist;
    public final boolean debug;
    public final boolean asyncStartupLoad;
    public final boolean compactAfterStartupRecovery;
    public final int aofReplayProgressLines;
    public final int aofStartupDelaySeconds;
    public final int aofReplayYieldLines;
    public final int aofReplayYieldMillis;

    private RedisHostConfig(Map<String, String> v) {
        this.bindHost = get(v, "redis.bind-host", "127.0.0.1");
        this.port = getInt(v, "redis.port", 2026);
        this.password = stripQuotes(get(v, "redis.password", "change-me-now"));
        this.databases = Math.max(1, getInt(v, "redis.databases", 16));
        this.maxClients = Math.max(0, getInt(v, "redis.max-clients", 1024));
        this.clientThreads = Math.max(1, getInt(v, "redis.client-threads", 16));
        this.acceptBacklog = Math.max(128, getInt(v, "redis.accept-backlog", 2048));
        this.tcpNoDelay = getBool(v, "redis.tcp-no-delay", true);
        this.tcpKeepAlive = getBool(v, "redis.tcp-keepalive", true);
        this.tcpKeepAliveIdleSeconds = Math.max(10, getInt(v, "redis.tcp-keepalive-idle-seconds", 30));
        this.tcpKeepAliveIntervalSeconds = Math.max(1, getInt(v, "redis.tcp-keepalive-interval-seconds", 10));
        this.tcpKeepAliveCount = Math.max(1, getInt(v, "redis.tcp-keepalive-count", 3));
        this.socketReceiveBufferBytes = Math.max(0, getInt(v, "redis.socket-receive-buffer-bytes", 262144));
        this.socketSendBufferBytes = Math.max(0, getInt(v, "redis.socket-send-buffer-bytes", 262144));
        this.idleTimeoutSeconds = Math.max(0, getInt(v, "redis.idle-timeout-seconds", 0));

        this.useAof = getBool(v, "persistence.use-aof", true);
        this.appendFsync = get(v, "persistence.appendfsync", "everysec").toLowerCase(Locale.ROOT);
        this.snapshotEnabled = getBool(v, "persistence.snapshot-enabled", true);
        this.snapshotIntervalSeconds = Math.max(5, getInt(v, "persistence.snapshot-interval-seconds", 60));
        this.snapshotMinChanges = Math.max(1, getInt(v, "persistence.snapshot-min-changes", 100));
        this.aofRewriteMinChanges = Math.max(100, getInt(v, "persistence.aof-rewrite-min-changes", 10000));
        this.aofAutoRewriteEnabled = getBool(v, "persistence.aof-auto-rewrite-enabled", true);
        long autoRewriteMb = Math.max(1, getLong(v, "persistence.aof-auto-rewrite-min-size-mb", 96));
        this.aofAutoRewriteMinBytes = autoRewriteMb * 1024L * 1024L;
        this.aofAutoRewriteMinChanges = Math.max(100, getInt(v, "persistence.aof-auto-rewrite-min-changes", 1000));
        this.aofAutoRewriteCooldownSeconds = Math.max(30, getInt(v, "persistence.aof-auto-rewrite-cooldown-seconds", 300));
        this.aofLogSelectOnChangeOnly = getBool(v, "persistence.aof-log-select-on-change-only", true);
        this.aofSkipNoopWrites = getBool(v, "persistence.aof-skip-noop-writes", true);
        this.snapshotFile = get(v, "persistence.snapshot-file", "dump.redishost.gz");
        this.aofFile = get(v, "persistence.aof-file", "appendonly.redishost.aof");

        this.backupsEnabled = getBool(v, "backups.enabled", true);
        this.backupIntervalHours = Math.max(1, getInt(v, "backups.interval-hours", 12));
        this.backupRetentionDays = Math.max(1, getInt(v, "backups.retention-days", 3));
        this.backupDirectory = get(v, "backups.directory", "backups");

        long mb = Math.max(0, getLong(v, "safety.maxmemory-mb", 512));
        this.maxMemoryBytes = mb <= 0 ? 0 : mb * 1024L * 1024L;
        this.maxMemoryPolicy = get(v, "safety.maxmemory-policy", "noeviction").toLowerCase(Locale.ROOT);
        this.requirePassword = getBool(v, "safety.require-password", true);
        this.allowedIps = parseList(get(v, "safety.allowed-ips", ""));
        this.ipAllowlist = IpAllowlist.parse(this.allowedIps);
        this.debug = getBool(v, "debug.enabled", false);

        this.asyncStartupLoad = getBool(v, "recovery.async-startup-load", true);
        this.compactAfterStartupRecovery = getBool(v, "recovery.compact-after-startup-recovery", false);
        this.aofReplayProgressLines = Math.max(0, getInt(v, "recovery.aof-replay-progress-lines", 50000));
        this.aofStartupDelaySeconds = Math.max(0, getInt(v, "recovery.aof-startup-delay-seconds", 0));
        this.aofReplayYieldLines = Math.max(0, getInt(v, "recovery.aof-replay-yield-lines", 5000));
        this.aofReplayYieldMillis = Math.max(0, getInt(v, "recovery.aof-replay-yield-millis", 5));
    }

    public static RedisHostConfig load(Path dataDir) throws IOException {
        Files.createDirectories(dataDir);
        Path config = dataDir.resolve("config.yml");
        if (!Files.exists(config)) {
            Files.writeString(config, defaultConfig(), StandardCharsets.UTF_8);
        }
        return new RedisHostConfig(parseSimpleYaml(config));
    }

    private static Map<String, String> parseSimpleYaml(Path path) throws IOException {
        Map<String, String> out = new LinkedHashMap<>();
        String section = "";
        String activeListKey = null;

        for (String raw : Files.readAllLines(path, StandardCharsets.UTF_8)) {
            String line = raw;
            int comment = findComment(line);
            if (comment >= 0) line = line.substring(0, comment);
            if (line.trim().isEmpty()) continue;

            String trimmed = line.trim();
            int indent = leadingSpaces(line);

            if (indent == 0 && trimmed.endsWith(":")) {
                section = trimmed.substring(0, trimmed.length() - 1).trim();
                activeListKey = null;
                continue;
            }

            if (trimmed.startsWith("- ")) {
                if (activeListKey == null) continue;
                String item = stripQuotes(trimmed.substring(2).trim());
                if (item.isEmpty()) continue;
                String existing = out.getOrDefault(activeListKey, "");
                out.put(activeListKey, existing.isEmpty() ? item : existing + "," + item);
                continue;
            }

            int colon = trimmed.indexOf(':');
            if (colon <= 0) {
                activeListKey = null;
                continue;
            }

            String key = trimmed.substring(0, colon).trim();
            String value = trimmed.substring(colon + 1).trim();
            if (!section.isEmpty()) key = section + "." + key;

            if (value.isEmpty()) {
                activeListKey = key;
                out.putIfAbsent(key, "");
            } else {
                activeListKey = null;
                out.put(key, stripQuotes(value));
            }
        }
        return out;
    }

    private static int leadingSpaces(String line) {
        int count = 0;
        while (count < line.length() && line.charAt(count) == ' ') count++;
        return count;
    }

    private static int findComment(String s) {
        boolean quoted = false;
        char q = 0;
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            if ((c == '"' || c == '\'') && (i == 0 || s.charAt(i - 1) != '\\')) {
                if (!quoted) { quoted = true; q = c; }
                else if (q == c) quoted = false;
            }
            if (!quoted && c == '#') return i;
        }
        return -1;
    }

    private static String get(Map<String, String> v, String key, String def) {
        String s = v.get(key);
        return s == null || s.isBlank() ? def : s;
    }

    private static int getInt(Map<String, String> v, String key, int def) {
        try { return Integer.parseInt(get(v, key, Integer.toString(def))); }
        catch (Exception ignored) { return def; }
    }

    private static long getLong(Map<String, String> v, String key, long def) {
        try { return Long.parseLong(get(v, key, Long.toString(def))); }
        catch (Exception ignored) { return def; }
    }

    public List<String> restartRequiredDifferences(RedisHostConfig next) {
        ArrayList<String> out = new ArrayList<>();
        if (!Objects.equals(this.bindHost, next.bindHost)) out.add("redis.bind-host changed");
        if (this.port != next.port) out.add("redis.port changed");
        if (this.databases != next.databases) out.add("redis.databases changed");
        if (this.acceptBacklog != next.acceptBacklog) out.add("redis.accept-backlog changed");
        if (!Objects.equals(this.snapshotFile, next.snapshotFile)) out.add("persistence.snapshot-file changed");
        if (!Objects.equals(this.aofFile, next.aofFile)) out.add("persistence.aof-file changed");
        return out;
    }

    private static boolean getBool(Map<String, String> v, String key, boolean def) {
        String s = get(v, key, Boolean.toString(def));
        return s.equalsIgnoreCase("true") || s.equalsIgnoreCase("yes") || s.equals("1");
    }

    private static String stripQuotes(String s) {
        if (s == null) return "";
        s = s.trim();
        if (s.length() >= 2) {
            char a = s.charAt(0), b = s.charAt(s.length() - 1);
            if ((a == '"' && b == '"') || (a == '\'' && b == '\'')) return s.substring(1, s.length() - 1);
        }
        return s;
    }

    private static List<String> parseList(String s) {
        LinkedHashSet<String> out = new LinkedHashSet<>();
        if (s == null || s.isBlank()) return List.of();
        s = s.replace("[", "").replace("]", "");
        for (String part : s.split(",")) {
            String p = stripQuotes(part.trim());
            if (!p.isEmpty()) out.add(p);
        }
        return List.copyOf(out);
    }

    private static String defaultConfig() {
        return """
redis:
  bind-host: "127.0.0.1"
  port: 2026
  password: "change-me-now"
  databases: 16
  max-clients: 1024
  client-threads: 16

  # A larger accept queue prevents reconnect storms from overflowing the OS backlog.
  accept-backlog: 2048

  tcp-no-delay: true
  tcp-keepalive: true
  tcp-keepalive-idle-seconds: 30
  tcp-keepalive-interval-seconds: 10
  tcp-keepalive-count: 3

  # 256 KiB buffers are large enough for normal Redis bursts without wasting server memory.
  socket-receive-buffer-bytes: 262144
  socket-send-buffer-bytes: 262144

  # 0 disables application-level idle disconnects. TCP keepalive still removes dead peers.
  idle-timeout-seconds: 0

persistence:
  use-aof: true
  appendfsync: "everysec"
  snapshot-enabled: true
  snapshot-interval-seconds: 60
  snapshot-min-changes: 100
  aof-rewrite-min-changes: 10000
  aof-auto-rewrite-enabled: true
  aof-auto-rewrite-min-size-mb: 96
  aof-auto-rewrite-min-changes: 1000
  aof-auto-rewrite-cooldown-seconds: 300
  aof-log-select-on-change-only: true
  aof-skip-noop-writes: true
  snapshot-file: "dump.redishost.gz"
  aof-file: "appendonly.redishost.aof"

backups:
  # Stored inside this plugin's data directory.
  enabled: true
  interval-hours: 12
  retention-days: 3
  directory: "backups"

safety:
  require-password: true
  maxmemory-mb: 512
  maxmemory-policy: "noeviction"

  # Connection guard. When this list is non-empty, sockets from every other
  # source IP are closed before they consume a Redis client slot.
  # Supports exact IPv4/IPv6 addresses and CIDR ranges. Use the real outbound
  # source IP seen by this Redis host (NAT/egress IP), not a panel hostname.
  # Empty keeps the allowlist disabled so upgrading cannot lock out clients.
  allowed-ips:
    # - "127.0.0.1"
    # - "203.0.113.10"
    # - "2001:db8:1234::/48"

debug:
  enabled: false

recovery:
  async-startup-load: true
  compact-after-startup-recovery: false
  aof-replay-progress-lines: 50000

  # No intentional 30-second LOADING window. Recovery begins immediately.
  aof-startup-delay-seconds: 0

  aof-replay-yield-lines: 5000
  aof-replay-yield-millis: 5
""";
    }
}
