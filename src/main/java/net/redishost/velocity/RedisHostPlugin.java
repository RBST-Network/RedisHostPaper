package net.redishost.velocity;

import org.bukkit.command.Command;
import org.bukkit.command.CommandSender;
import org.bukkit.command.PluginCommand;
import org.bukkit.plugin.java.JavaPlugin;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import java.util.Locale;
import java.util.Objects;
import java.util.concurrent.*;
import java.util.function.Consumer;
import java.util.logging.Level;

/** Paper adapter. Keep the legacy core package names for Java snapshot compatibility. */
public final class RedisHostPlugin extends JavaPlugin {
    private Path dataDirectory;
    private RedisServer redisServer;
    private RedisHostConfig config;
    private ThreadPoolExecutor admin;
    private volatile boolean stopping;
    private static final List<String> SUBCOMMANDS = List.of("status", "save", "backup", "reload", "velenorcheck", "bountycheck", "help");

    @Override public void onEnable() {
        stopping = false;
        dataDirectory = getDataFolder().toPath();
        try {
            config = RedisHostConfig.load(dataDirectory);
            validateConfig(config);
            PluginCommand command = Objects.requireNonNull(getCommand("redishost"), "Missing redishost in plugin.yml");
            redisServer = new RedisServer(new LogSink() {
                @Override public void info(String message, Object... args) { log(Level.INFO, message, args); }
                @Override public void warn(String message, Object... args) { log(Level.WARNING, message, args); }
                @Override public void error(String message, Throwable throwable) { getLogger().log(Level.SEVERE, message, throwable); }
            }, config, dataDirectory);
            redisServer.start();
            admin = new ThreadPoolExecutor(1, 1, 0L, TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(16), r -> {
                Thread t = new Thread(r, "RedisHost-Paper-Admin");
                t.setDaemon(true);
                return t;
            });
            command.setExecutor(this::dispatch);
            command.setTabCompleter((sender, cmd, alias, args) -> {
                if (!sender.hasPermission("redishost.admin") || args.length != 1) return List.of();
                String prefix = args[0].toLowerCase(Locale.ROOT);
                return SUBCOMMANDS.stream().filter(s -> s.startsWith(prefix)).toList();
            });
        } catch (Exception e) {
            getLogger().log(Level.SEVERE, "RedisHostPaper failed to start. Check config/port and restart Paper.", e);
            getServer().getPluginManager().disablePlugin(this);
        }
    }

    private static void validateConfig(RedisHostConfig config) throws IOException {
        if (config.requirePassword && (config.password.isBlank() || config.password.equals("change-me-now")))
            throw new IOException("Set a strong Redis password in plugins/RedisHostPaper/config.yml before starting.");
    }

    private void log(Level level, String message, Object... args) {
        StringBuilder result = new StringBuilder();
        int cursor = 0, used = 0;
        while (used < args.length) {
            int next = message.indexOf("{}", cursor);
            if (next < 0) break;
            result.append(message, cursor, next).append(args[used++]);
            cursor = next + 2;
        }
        result.append(message.substring(cursor));
        Throwable failure = null;
        for (; used < args.length; used++) {
            if (args[used] instanceof Throwable t && used == args.length - 1) failure = t;
            else result.append(' ').append(args[used]);
        }
        if (failure == null) getLogger().log(level, result.toString());
        else getLogger().log(level, result.toString(), failure);
    }

    private boolean dispatch(CommandSender sender, Command command, String label, String[] args) {
        if (!sender.hasPermission("redishost.admin")) { sender.sendMessage("§cNo permission."); return true; }
        if (stopping || admin == null || redisServer == null) { sender.sendMessage("§cRedisHost is not running."); return true; }
        try {
            String[] copy = args.clone();
            admin.execute(() -> {
                var messages = new java.util.ArrayList<String>();
                try { execute(copy, messages::add); }
                catch (Exception e) {
                    messages.add("§cRedisHost command failed: " + e.getMessage());
                    getLogger().log(Level.WARNING, "RedisHost admin command failed", e);
                }
                if (!stopping) {
                    try { getServer().getScheduler().runTask(this, () -> {
                        if (!stopping && sender.hasPermission("redishost.admin")) messages.forEach(sender::sendMessage);
                    }); }
                    catch (RuntimeException e) { if (!stopping) getLogger().log(Level.WARNING, "Could not deliver RedisHost command result", e); }
                }
            });
        } catch (RejectedExecutionException e) { sender.sendMessage("§cRedisHost admin queue is busy; try again later."); }
        return true;
    }

    @Override public void onDisable() {
        stopping = true;
        if (admin != null) {
            admin.getQueue().clear();
            admin.shutdown();
            boolean interrupted = false;
            while (!admin.isTerminated()) {
                try { admin.awaitTermination(1, TimeUnit.SECONDS); }
                catch (InterruptedException e) { interrupted = true; }
            }
            if (interrupted) Thread.currentThread().interrupt();
            admin = null;
        }
        if (redisServer != null) { redisServer.shutdown(); redisServer = null; }
    }

    private void execute(String[] args, Consumer<String> reply) {
            String sub = args.length == 0 ? "status" : args[0].toLowerCase(Locale.ROOT);
            switch (sub) {
                case "status" -> {
                    reply.accept("§aRedisHostPaper §7v1.1.17");
                    reply.accept("§7Bind: §f" + config.bindHost + ":" + config.port);
                    reply.accept("§7Clients: §f" + redisServer.clients() + "§7/§f" + (redisServer.maxClients() <= 0 ? "unlimited" : redisServer.maxClients()) + " §7Subscriptions: §f" + redisServer.subscriptions());
                    reply.accept("§7Accepted: §f" + redisServer.acceptedClients() + " §7Disconnected: §f" + redisServer.disconnectedClients() + " §7Rejected: §f" + redisServer.rejectedClients() + " §7Allowlist: §f" + redisServer.allowlistRejectedClients());
                    reply.accept("§7Disconnect reasons: §fremote=" + redisServer.remoteClosedClients() + " §7io=" + redisServer.ioDisconnectedClients() + " §7protocol=" + redisServer.protocolDisconnectedClients());
                    reply.accept("§7Recovered command errors: §f" + redisServer.commandErrorsRecovered() + " §7PubSub write failures: §f" + redisServer.pubSubFailedDeliveries());
                    reply.accept("§7Load: §f" + (redisServer.ready() ? "ready" : "loading") + " §7- §f" + redisServer.loadStatus());
                    reply.accept("§7Keys: §f" + redisServer.keys() + " §7Commands: §f" + redisServer.commands());
                    reply.accept("§7Memory approx: §f" + (redisServer.memoryBytes() / 1024 / 1024) + "MB §7/ cap §f" + (config.maxMemoryBytes <= 0 ? "unlimited" : (config.maxMemoryBytes / 1024 / 1024) + "MB"));
                    reply.accept("§7Persistence: §fAOF=" + config.useAof + " appendfsync=" + config.appendFsync + " snapshot=" + config.snapshotEnabled);
                    reply.accept("§7Backups: §f" + (config.backupsEnabled ? "enabled" : "disabled") + " §7every §f" + config.backupIntervalHours + "h §7retention §f" + config.backupRetentionDays + "d §7dir §f" + config.backupDirectory + " §7last §f" + redisServer.lastBackupStatus());
                    reply.accept("§7AOF guard: §fsize=" + (redisServer.aofBytes() / 1024 / 1024) + "MB autoRewrite=" + config.aofAutoRewriteEnabled + " queued=" + redisServer.aofRewriteQueued() + " logged=" + redisServer.aofLoggedCommands());
                    reply.accept("§7Network: §fbacklog=" + config.acceptBacklog + " keepAlive=" + config.tcpKeepAlive + " idle=" + config.tcpKeepAliveIdleSeconds + "s interval=" + config.tcpKeepAliveIntervalSeconds + "s probes=" + config.tcpKeepAliveCount);
                    reply.accept("§7Security: §fpassword=" + config.requirePassword + " allowlist=" + config.ipAllowlist.enabled() + " rules=" + config.ipAllowlist.size());
                    reply.accept("§7Recovery: §fasync=" + config.asyncStartupLoad + " delay=" + config.aofStartupDelaySeconds + "s yield=" + config.aofReplayYieldLines + "/" + config.aofReplayYieldMillis + "ms");
                    reply.accept("§7Velenor: §f" + redisServer.velenorCompatibilitySummary());
                }
                case "save" -> {
                    try {
                        redisServer.saveNow();
                        reply.accept("§aSaved RedisHost snapshot/AOF.");
                    } catch (IOException e) {
                        reply.accept("§cSave failed: " + e.getMessage());
                    }
                }
                case "backup" -> {
                    try {
                        Path backup = redisServer.backupNow();
                        reply.accept("§aCreated consistent RedisHost backup: §f" + dataDirectory.toAbsolutePath().normalize().relativize(backup.toAbsolutePath().normalize()));
                    } catch (IOException e) {
                        reply.accept("§cBackup failed: " + e.getMessage());
                    }
                }
                case "reload" -> {
                    if (!redisServer.ready()) { reply.accept("§cRedisHost is not ready: " + redisServer.loadStatus()); return; }
                    try {
                        RedisHostConfig newConfig = RedisHostConfig.load(dataDirectory);
                        validateConfig(newConfig);
                        List<String> restartRequired = config.restartRequiredDifferences(newConfig);
                        if (!restartRequired.isEmpty()) {
                            reply.accept("§cConfig loaded, but these changes need a Paper restart to apply safely:");
                            for (String reason : restartRequired) {
                                reply.accept("§7- §f" + reason);
                            }
                            reply.accept("§eNo live config changes were applied. Restart Paper when ready.");
                            return;
                        }
                        redisServer.reloadConfig(newConfig);
                        config = newConfig;
                        reply.accept("§aReloaded RedisHost config.");
                        reply.accept("§7Hot-reloaded: password, auth requirement, max clients, TCP keepalive/buffers, allowed IPs, memory cap, AOF/snapshot/backup/recovery settings, debug.");
                        reply.accept("§7Allowlist: §f" + (newConfig.ipAllowlist.enabled() ? String.join(", ", newConfig.allowedIps) : "disabled (empty)"));
                        reply.accept("§7Current max clients: §f" + (redisServer.maxClients() <= 0 ? "unlimited" : redisServer.maxClients()));
                    } catch (IOException e) {
                        reply.accept("§cReload failed: " + e.getMessage());
                    } catch (Exception e) {
                        reply.accept("§cReload failed: " + e.toString());
                    }
                }
                case "velenorcheck", "bountycheck" -> {
                    if (!redisServer.ready()) { reply.accept("§cRedisHost is not ready: " + redisServer.loadStatus()); return; }
                    VelenorCompatibilityReport report = redisServer.runVelenorCompatibilityCheck();
                    if (report.compatible()) {
                        reply.accept("§aVelenor Redis compatibility passed §7(" + report.checksPassed() + "/" + report.checksRun() + " checks).");
                        reply.accept("§7Bounties: §fHSET/HGET/HGETALL/HINCRBYFLOAT/HDEL + SADD/SREM/SMEMBERS + DEL are working.");
                        reply.accept("§7Persistence: §fAOF/snapshot support covers bounty hashes and contribution target sets.");
                    } else {
                        reply.accept("§cVelenor Redis compatibility FAILED §7(" + report.checksPassed() + "/" + report.checksRun() + ").");
                        for (String failure : report.failures()) reply.accept("§7- §c" + failure);
                    }
                }
                case "help" -> {
                    reply.accept("§e/redishost status §7- Show embedded Redis/recovery status");
                    reply.accept("§e/redishost save §7- Force snapshot/AOF flush");
                    reply.accept("§e/redishost backup §7- Create a consistent backup immediately");
                    reply.accept("§e/redishost reload §7- Reload hot-safe config values");
                    reply.accept("§e/redishost velenorcheck §7- Verify Velenor bounty/community Redis primitives");
                }
                default -> reply.accept("§cUnknown subcommand. Use /redishost help");
            }
    }
}
