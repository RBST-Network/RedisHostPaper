package net.redishost.velocity;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.ReentrantLock;
import java.util.zip.GZIPInputStream;
import java.util.zip.GZIPOutputStream;

public final class RedisDataStore {
    private final ArrayList<Database> dbs = new ArrayList<>();
    // SCRIPT LOAD/EXISTS/FLUSH cache; loaded scripts are intentionally volatile like Redis.
    private final Set<String> loadedAuctionScripts = new HashSet<>();
    private volatile RedisHostConfig config;
    private final Path dataDir;
    private final Path snapshotPath;
    private final Path aofPath;
    private final AtomicLong changes = new AtomicLong();
    private final AtomicLong totalCommands = new AtomicLong();
    private final AtomicLong rejectedWrites = new AtomicLong();
    private final AtomicLong aofLoggedCommands = new AtomicLong();
    private final AtomicBoolean aofRewriteQueued = new AtomicBoolean(false);
    private final AtomicBoolean backupRunning = new AtomicBoolean(false);
    private final ReentrantLock backupLock = new ReentrantLock();
    private static final DateTimeFormatter BACKUP_TIME_FORMAT =
            DateTimeFormatter.ofPattern("yyyy-MM-dd_HH-mm-ss'Z'").withZone(ZoneOffset.UTC);
    private volatile long lastBackupMs = 0L;
    private volatile String lastBackupStatus = "not run";
    private final ExecutorService maintenanceExecutor = Executors.newSingleThreadExecutor(r -> {
        Thread t = new Thread(r, "RedisHost-AOF-Maintenance");
        t.setDaemon(true);
        t.setPriority(Thread.MIN_PRIORITY);
        return t;
    });
    private volatile long lastAofRewriteMs = 0L;
    private volatile int aofWriterSelectedDb = -1;
    private volatile BufferedWriter aofWriter;
    private volatile BufferedWriter aofRewriteDeltaWriter;
    private volatile Path aofRewriteDeltaPath;
    private final ReentrantLock snapshotLock = new ReentrantLock();
    private final ReentrantLock rewriteLock = new ReentrantLock();
    private volatile long lastSnapshotMs;
    private final LogSink logger;
    private volatile boolean loading = false;
    private volatile boolean ready = false;
    private volatile String loadStatus = "not started";
    private volatile Throwable loadFailure;
    private volatile ReplayStats lastReplayStats;

    public RedisDataStore(LogSink logger, RedisHostConfig config, Path dataDir) {
        this.logger = logger;
        this.config = config;
        this.dataDir = dataDir;
        this.snapshotPath = dataDir.resolve(config.snapshotFile);
        this.aofPath = dataDir.resolve(config.aofFile);
        for (int i = 0; i < config.databases; i++) dbs.add(new Database());
    }

    public CompletableFuture<Void> loadAsync() {
        loading = true;
        ready = false;
        loadFailure = null;
        loadStatus = config.aofStartupDelaySeconds > 0
                ? "queued; delaying AOF recovery for " + config.aofStartupDelaySeconds + "s"
                : "queued";

        ExecutorService loader = Executors.newSingleThreadExecutor(r -> {
            Thread t = new Thread(r, "RedisHost-AOF-Recovery");
            t.setDaemon(true);
            t.setPriority(Thread.MIN_PRIORITY);
            return t;
        });

        CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
            try {
                if (config.aofStartupDelaySeconds > 0) {
                    sleepQuietly(config.aofStartupDelaySeconds * 1000L);
                }
                load();
            } catch (IOException e) {
                throw new CompletionException(e);
            }
        }, loader).whenComplete((ok, err) -> {
            loader.shutdown();
            if (err != null) {
                loadFailure = err instanceof CompletionException && err.getCause() != null ? err.getCause() : err;
                loadStatus = "failed: " + loadFailure;
                ready = false;
                loading = false;
                warn("RedisHost async startup load failed: {}", loadFailure.toString());
            }
        });
        return future;
    }

    public boolean isLoading() { return loading; }
    public boolean isReady() { return ready; }
    public String loadStatus() { return loadStatus; }
    public Throwable loadFailure() { return loadFailure; }

    public synchronized void load() throws IOException {
        loading = true;
        ready = false;
        loadFailure = null;
        loadStatus = "creating data directory";
        Files.createDirectories(dataDir);
        clearAll();

        boolean loaded = false;
        boolean loadedFromAof = false;

        // AOF is the safest authority for this project because it is a full command log.
        // The old startup path loaded the Java snapshot and then replayed the entire AOF,
        // which double-applied list/increment-style commands and could corrupt vault data.
        if (config.useAof && Files.exists(aofPath) && Files.size(aofPath) > 0) {
            try {
                loadStatus = "replaying AOF " + aofPath.getFileName();
                ReplayStats stats = replayAof(true);
                lastReplayStats = stats;
                loaded = true;
                loadedFromAof = true;
                info("Loaded RedisHost data from AOF {}: lines={}, commands={}, badLines={}, commandErrors={}, lastBadLine={}",
                        aofPath.getFileName(), stats.lines, stats.commands, stats.badLines, stats.commandErrors, stats.lastBadLine);
            } catch (IOException e) {
                clearAll();
                warn("AOF replay failed completely for {}. Falling back to snapshot if available. Error: {}",
                        aofPath.getFileName(), e.toString());
            }
        }

        if (!loaded && Files.exists(snapshotPath)) {
            loadStatus = "loading snapshot " + snapshotPath.getFileName();
            loadSnapshot();
            loaded = true;
            info("Loaded RedisHost data from snapshot {}", snapshotPath.getFileName());
        }

        if (!loaded) {
            info("No RedisHost persistence data found. Starting with an empty data set.");
        }

        loadStatus = "opening AOF writer";
        if (config.useAof) {
            aofWriter = Files.newBufferedWriter(aofPath, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            aofWriterSelectedDb = -1;
        }

        lastSnapshotMs = System.currentTimeMillis();
        changes.set(0);
        ready = true;
        loading = false;
        loadStatus = loadedFromAof ? "ready from AOF" : (loaded ? "ready from snapshot" : "ready empty");

        // Do NOT compact by default during startup. On a large 3-day AOF, rewriting immediately can
        // look like a freeze and delays the proxy from becoming usable. After confirming data loaded,
        // run /redishost save or set recovery.compact-after-startup-recovery: true.
        if (loadedFromAof && config.compactAfterStartupRecovery) {
            try {
                loadStatus = "compacting after AOF recovery";
                saveSnapshot();
                rewriteAof();
                changes.set(0);
                loadStatus = "ready after startup compaction";
                info("Compacted RedisHost persistence after AOF startup recovery.");
            } catch (IOException e) {
                loadStatus = "ready; startup compaction failed: " + e;
                warn("Loaded from AOF, but failed to compact persistence: {}", e.toString());
            }
        }
    }

    @SuppressWarnings("unchecked")
    private void loadSnapshot() throws IOException {
        try (ObjectInputStream in = new ObjectInputStream(new GZIPInputStream(Files.newInputStream(snapshotPath)))) {
            Object version = in.readObject();
            if (!(version instanceof String s) || !s.startsWith("REDISHOST")) throw new IOException("Invalid snapshot header");
            int count = (Integer) in.readObject();
            for (int i = 0; i < Math.min(count, dbs.size()); i++) {
                Database db = dbs.get(i);
                db.values.clear();
                db.expiresAt.clear();
                db.values.putAll(sanitizeLoadedValues((Map<String, RedisValue>) in.readObject()));
                db.expiresAt.putAll((Map<String, Long>) in.readObject());
            }
        } catch (ClassNotFoundException e) {
            throw new IOException("Snapshot class read failed", e);
        }
        expireAll();
    }

    private Map<String, RedisValue> sanitizeLoadedValues(Map<String, RedisValue> input) {
        Map<String, RedisValue> out = new HashMap<>();
        if (input == null) return out;
        for (Map.Entry<String, RedisValue> entry : input.entrySet()) {
            String key = coerceText(entry.getKey());
            if (key == null) continue;
            out.put(key, sanitizeLoadedValue(entry.getValue()));
        }
        return out;
    }

    @SuppressWarnings({"rawtypes", "unchecked"})
    private RedisValue sanitizeLoadedValue(RedisValue value) {
        if (value instanceof RedisValue.HashVal h) {
            ConcurrentHashMap clean = new ConcurrentHashMap();
            for (Object rawEntry : h.map.entrySet()) {
                if (!(rawEntry instanceof Map.Entry e)) continue;
                String field = coerceText(e.getKey());
                String fieldValue = coerceText(e.getValue());
                if (field != null) clean.put(field, fieldValue == null ? "" : fieldValue);
            }
            h.map.clear();
            h.map.putAll(clean);
            return h;
        }
        if (value instanceof RedisValue.ListVal l) {
            ArrayList<String> clean = new ArrayList<>();
            for (Object raw : l.list) {
                String text = coerceText(raw);
                clean.add(text == null ? "" : text);
            }
            l.list.clear();
            l.list.addAll(clean);
            return l;
        }
        if (value instanceof RedisValue.SetVal set) {
            HashSet<String> clean = new HashSet<>();
            for (Object raw : set.set) {
                String text = coerceText(raw);
                if (text != null) clean.add(text);
            }
            set.set.clear();
            set.set.addAll(clean);
            return set;
        }
        if (value instanceof RedisValue.ZSetVal z) {
            ConcurrentHashMap<String, Double> clean = new ConcurrentHashMap<>();
            for (Object rawEntry : z.map.entrySet()) {
                if (!(rawEntry instanceof Map.Entry e)) continue;
                String member = coerceText(e.getKey());
                if (member == null) continue;
                Object score = e.getValue();
                if (score instanceof Number n) clean.put(member, n.doubleValue());
                else {
                    try { clean.put(member, Double.parseDouble(coerceText(score))); }
                    catch (Exception ignored) {}
                }
            }
            z.map.clear();
            z.map.putAll(clean);
            return z;
        }
        return value;
    }

    private static String coerceText(Object value) {
        if (value == null) return null;
        if (value instanceof String s) return s;
        if (value instanceof byte[] bytes) return bytesToText(bytes);
        return String.valueOf(value);
    }

    private static byte[] coerceBytes(Object value) {
        if (value == null) return null;
        if (value instanceof byte[] bytes) return Arrays.copyOf(bytes, bytes.length);
        return textBytes(coerceText(value));
    }

    private ReplayStats replayAof(boolean tolerateBadLines) throws IOException {
        int selectedDb = 0;
        ReplayStats stats = new ReplayStats();
        try (BufferedReader br = Files.newBufferedReader(aofPath, StandardCharsets.UTF_8)) {
            String line;
            while ((line = br.readLine()) != null) {
                stats.lines++;
                int progressEvery = config.aofReplayProgressLines;
                if (progressEvery > 0 && stats.lines % progressEvery == 0) {
                    loadStatus = "replaying AOF line " + stats.lines + ", commands=" + stats.commands + ", badLines=" + stats.badLines + ", commandErrors=" + stats.commandErrors;
                    info("RedisHost AOF recovery progress: line={}, commands={}, badLines={}, commandErrors={}",
                            stats.lines, stats.commands, stats.badLines, stats.commandErrors);
                }
                int yieldEvery = config.aofReplayYieldLines;
                if (yieldEvery > 0 && stats.lines % yieldEvery == 0) {
                    sleepQuietly(config.aofReplayYieldMillis);
                }
                if (line.isBlank() || line.startsWith("#")) continue;

                Resp.Command cmd;
                try {
                    cmd = decodeAofLine(line);
                } catch (RuntimeException e) {
                    stats.badLines++;
                    stats.lastBadLine = stats.lines;
                    if (tolerateBadLines) continue;
                    throw new IOException("Bad AOF line " + stats.lines, e);
                }

                List<String> parts = cmd.strings();
                if (parts.isEmpty()) continue;

                if (parts.get(0).equalsIgnoreCase("SELECT") && parts.size() > 1) {
                    try {
                        int nextDb = Integer.parseInt(parts.get(1));
                        if (nextDb >= 0 && nextDb < dbs.size()) selectedDb = nextDb;
                        else {
                            stats.commandErrors++;
                            stats.lastBadLine = stats.lines;
                        }
                    } catch (NumberFormatException e) {
                        stats.commandErrors++;
                        stats.lastBadLine = stats.lines;
                    }
                    continue;
                }

                try {
                    RedisReply reply = parts.get(0).equals("RBST_QUEST_COMMIT_V1") ? replayQuestCommit(db(selectedDb), parts) : execute(selectedDb, cmd, false);
                    if (reply != null && reply.isError()) {
                        stats.commandErrors++;
                        stats.lastBadLine = stats.lines;
                    } else {
                        stats.commands++;
                    }
                } catch (RuntimeException e) {
                    stats.commandErrors++;
                    stats.lastBadLine = stats.lines;
                    if (!tolerateBadLines) throw new IOException("AOF command failed on line " + stats.lines, e);
                }
            }
        }
        expireAll();
        return stats;
    }

    public void saveSnapshot() throws IOException {
        saveSnapshot(true);
    }

    private void saveSnapshot(boolean rewriteAofIfConfigured) throws IOException {
        snapshotLock.lock();
        try {
            Files.createDirectories(dataDir);
            SnapshotImage image = captureSnapshotImage();
            Path tmp = snapshotPath.resolveSibling(snapshotPath.getFileName() + ".tmp");
            writeSnapshotImage(tmp, image);
            moveReplacing(tmp, snapshotPath);
            synchronized (this) {
                lastSnapshotMs = System.currentTimeMillis();
                changes.updateAndGet(current -> Math.max(0L, current - image.capturedChanges));
            }
            if (rewriteAofIfConfigured && config.useAof && image.capturedChanges >= config.aofRewriteMinChanges) {
                rewriteAof();
            }
        } finally {
            snapshotLock.unlock();
        }
    }

    private SnapshotImage captureSnapshotImage() {
        synchronized (this) {
            expireAll();
            ArrayList<Map<String, RedisValue>> values = new ArrayList<>(dbs.size());
            ArrayList<Map<String, Long>> expires = new ArrayList<>(dbs.size());
            for (Database db : dbs) {
                HashMap<String, RedisValue> copiedValues = new HashMap<>(db.values.size());
                for (Map.Entry<String, RedisValue> entry : db.values.entrySet()) {
                    copiedValues.put(entry.getKey(), entry.getValue().copy());
                }
                values.add(copiedValues);
                expires.add(new HashMap<>(db.expiresAt));
            }
            return new SnapshotImage(values, expires, changes.get());
        }
    }

    private void writeSnapshotImage(Path target, SnapshotImage image) throws IOException {
        try (ObjectOutputStream out = new ObjectOutputStream(new GZIPOutputStream(
                Files.newOutputStream(target, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)))) {
            out.writeObject("REDISHOST-2");
            out.writeObject(image.values.size());
            for (int i = 0; i < image.values.size(); i++) {
                out.writeObject(image.values.get(i));
                out.writeObject(image.expires.get(i));
            }
        }
    }

    public void rewriteAof() throws IOException {
        if (!config.useAof) return;
        rewriteLock.lock();
        Path tmp = aofPath.resolveSibling(aofPath.getFileName() + ".tmp");
        Path delta = aofPath.resolveSibling(aofPath.getFileName() + ".rewrite-delta");
        SnapshotImage image = null;
        try {
            synchronized (this) {
                if (!config.useAof) return;
                image = captureSnapshotImage();
                Files.deleteIfExists(delta);
                aofRewriteDeltaPath = delta;
                aofRewriteDeltaWriter = Files.newBufferedWriter(delta, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
            }

            writeCompactAofImage(tmp, image);

            synchronized (this) {
                BufferedWriter deltaWriter = aofRewriteDeltaWriter;
                aofRewriteDeltaWriter = null;
                aofRewriteDeltaPath = null;
                if (deltaWriter != null) {
                    deltaWriter.flush();
                    deltaWriter.close();
                }

                BufferedWriter old = aofWriter;
                if (old != null) old.flush();

                if (Files.exists(delta) && Files.size(delta) > 0) {
                    try (OutputStream out = Files.newOutputStream(tmp, StandardOpenOption.APPEND);
                         InputStream in = Files.newInputStream(delta)) {
                        in.transferTo(out);
                    }
                }

                if (old != null) old.close();
                moveReplacing(tmp, aofPath);
                aofWriterSelectedDb = -1;
                aofWriter = Files.newBufferedWriter(aofPath, StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.APPEND);
                lastAofRewriteMs = System.currentTimeMillis();
                changes.set(0);
            }
            Files.deleteIfExists(delta);
        } catch (IOException | RuntimeException e) {
            synchronized (this) {
                BufferedWriter deltaWriter = aofRewriteDeltaWriter;
                aofRewriteDeltaWriter = null;
                aofRewriteDeltaPath = null;
                if (deltaWriter != null) {
                    try { deltaWriter.close(); } catch (IOException ignored) {}
                }
            }
            Files.deleteIfExists(tmp);
            Files.deleteIfExists(delta);
            throw e;
        } finally {
            aofRewriteQueued.set(false);
            rewriteLock.unlock();
        }
    }

    private void writeCompactAofImage(Path tmp, SnapshotImage image) throws IOException {
        try (BufferedWriter w = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8,
                StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING)) {
            w.write("# RedisHost AOF rewrite ");
            w.write(Instant.now().toString());
            w.newLine();
            long now = System.currentTimeMillis();
            for (int i = 0; i < image.values.size(); i++) {
                Map<String, RedisValue> values = image.values.get(i);
                Map<String, Long> expires = image.expires.get(i);
                for (Map.Entry<String, RedisValue> e : values.entrySet()) {
                    String key = e.getKey();
                    RedisValue v = e.getValue();
                    Long expire = expires.get(key);
                    if (expire != null && expire <= now) continue;
                    writeAofLine(w, List.of("SELECT", Integer.toString(i)), false);
                    if (v instanceof RedisValue.StringVal value) {
                        writeAofLineBytes(w, List.of(textBytes("SET"), textBytes(key), value.value), false);
                    } else if (v instanceof RedisValue.HashVal hash) {
                        if (!hash.map.isEmpty()) {
                            ArrayList<String> cmd = new ArrayList<>();
                            cmd.add("HSET");
                            cmd.add(key);
                            for (Map.Entry<String, String> field : hash.map.entrySet()) {
                                cmd.add(field.getKey());
                                cmd.add(field.getValue());
                            }
                            writeAofLine(w, cmd, false);
                        }
                    } else if (v instanceof RedisValue.SetVal set) {
                        ArrayList<String> cmd = new ArrayList<>();
                        cmd.add("SADD");
                        cmd.add(key);
                        cmd.addAll(set.set);
                        if (cmd.size() > 2) writeAofLine(w, cmd, false);
                    } else if (v instanceof RedisValue.ZSetVal zset) {
                        for (Map.Entry<String, Double> member : zset.map.entrySet()) {
                            writeAofLine(w, List.of("ZADD", key, Double.toString(member.getValue()), member.getKey()), false);
                        }
                    } else if (v instanceof RedisValue.ListVal list) {
                        ArrayList<String> cmd = new ArrayList<>();
                        cmd.add("RPUSH");
                        cmd.add(key);
                        cmd.addAll(list.list);
                        if (cmd.size() > 2) writeAofLine(w, cmd, false);
                    }
                    if (expire != null) writeAofLine(w, List.of("PEXPIREAT", key, Long.toString(expire)), false);
                }
            }
        }
    }

    public void maybeBackup() {
        RedisHostConfig current = config;
        if (loading || !ready || !current.backupsEnabled) return;
        long now = System.currentTimeMillis();
        long intervalMs = TimeUnit.HOURS.toMillis(current.backupIntervalHours);
        if (lastBackupMs == 0L) {
            lastBackupMs = newestCompletedBackupTime();
        }
        if (lastBackupMs > 0L && now - lastBackupMs < intervalMs) return;
        if (!backupRunning.compareAndSet(false, true)) return;
        try {
            createBackup();
        } catch (IOException e) {
            lastBackupStatus = "failed: " + e.getMessage();
            warn("RedisHost automatic backup failed: {}", e.toString());
        } finally {
            backupRunning.set(false);
        }
    }

    public Path createBackup() throws IOException {
        backupLock.lock();
        try {
            if (loading || !ready) throw new IOException("RedisHost is still loading: " + loadStatus);

            RedisHostConfig current = config;
            Path normalizedDataDir = dataDir.toAbsolutePath().normalize();
            Path backupRoot = normalizedDataDir.resolve(current.backupDirectory).normalize();
            if (!backupRoot.startsWith(normalizedDataDir)) {
                throw new IOException("Backup directory must stay inside the plugin data directory");
            }
            Files.createDirectories(backupRoot);

            Instant createdAt = Instant.now();
            String stamp = BACKUP_TIME_FORMAT.format(createdAt);
            Path finalDir = uniqueBackupDirectory(backupRoot, stamp);
            Path pendingDir = backupRoot.resolve(".pending-" + UUID.randomUUID());
            Files.createDirectories(pendingDir);

            SnapshotImage image = captureSnapshotImage();
            String snapshotName = Path.of(current.snapshotFile).getFileName().toString();
            String aofName = Path.of(current.aofFile).getFileName().toString();
            if (snapshotName.equals(aofName)) {
                throw new IOException("Snapshot and AOF filenames must be different for backups");
            }
            Path snapshotBackup = pendingDir.resolve(snapshotName);
            Path aofBackup = pendingDir.resolve(aofName);

            try {
                writeSnapshotImage(snapshotBackup, image);
                writeCompactAofImage(aofBackup, image);
                Files.writeString(pendingDir.resolve("backup-info.txt"),
                        "RedisHostVelocity consistent backup\n" +
                        "created-utc: " + createdAt + "\n" +
                        "snapshot: " + snapshotBackup.getFileName() + "\n" +
                        "aof: " + aofBackup.getFileName() + "\n" +
                        "keys: " + image.values.stream().mapToLong(Map::size).sum() + "\n",
                        StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);
                Files.writeString(pendingDir.resolve(".complete"), createdAt.toString(), StandardCharsets.UTF_8,
                        StandardOpenOption.CREATE, StandardOpenOption.TRUNCATE_EXISTING);

                moveDirectory(pendingDir, finalDir);
                try { Files.setLastModifiedTime(finalDir, java.nio.file.attribute.FileTime.from(createdAt)); }
                catch (IOException ignored) {}
                lastBackupMs = createdAt.toEpochMilli();
                lastBackupStatus = "ok: " + finalDir.getFileName();
                pruneBackups(backupRoot, current);
                info("RedisHost backup completed: {} (snapshot={} MB, aof={} MB)",
                        finalDir.getFileName(), Files.size(finalDir.resolve(snapshotName)) / 1024L / 1024L,
                        Files.size(finalDir.resolve(aofName)) / 1024L / 1024L);
                return finalDir;
            } catch (IOException | RuntimeException e) {
                deleteRecursively(pendingDir);
                throw e;
            }
        } finally {
            backupLock.unlock();
        }
    }

    private Path uniqueBackupDirectory(Path root, String baseName) {
        Path candidate = root.resolve(baseName);
        int suffix = 2;
        while (Files.exists(candidate)) {
            candidate = root.resolve(baseName + "-" + suffix++);
        }
        return candidate;
    }

    private long newestCompletedBackupTime() {
        RedisHostConfig current = config;
        Path normalizedDataDir = dataDir.toAbsolutePath().normalize();
        Path root = normalizedDataDir.resolve(current.backupDirectory).normalize();
        if (!root.startsWith(normalizedDataDir) || !Files.isDirectory(root)) return 0L;
        long newest = 0L;
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(root)) {
            for (Path entry : stream) {
                if (!Files.isDirectory(entry) || !Files.exists(entry.resolve(".complete"))) continue;
                try { newest = Math.max(newest, Files.getLastModifiedTime(entry).toMillis()); }
                catch (IOException ignored) {}
            }
        } catch (IOException ignored) {}
        return newest;
    }

    private void pruneBackups(Path root, RedisHostConfig current) throws IOException {
        int maxSets = Math.max(1, (int) Math.ceil((current.backupRetentionDays * 24.0) / current.backupIntervalHours));
        ArrayList<Path> complete = new ArrayList<>();
        ArrayList<Path> stalePending = new ArrayList<>();
        long pendingCutoff = System.currentTimeMillis() - TimeUnit.DAYS.toMillis(1);

        try (DirectoryStream<Path> stream = Files.newDirectoryStream(root)) {
            for (Path entry : stream) {
                if (!Files.isDirectory(entry)) continue;
                if (entry.getFileName().toString().startsWith(".pending-")) {
                    try {
                        if (Files.getLastModifiedTime(entry).toMillis() < pendingCutoff) stalePending.add(entry);
                    } catch (IOException ignored) {}
                } else if (Files.exists(entry.resolve(".complete"))) {
                    complete.add(entry);
                }
            }
        }

        complete.sort((a, b) -> {
            try { return Long.compare(Files.getLastModifiedTime(b).toMillis(), Files.getLastModifiedTime(a).toMillis()); }
            catch (IOException ignored) { return 0; }
        });
        for (int i = maxSets; i < complete.size(); i++) deleteRecursively(complete.get(i));
        for (Path pending : stalePending) deleteRecursively(pending);
    }

    private static void moveDirectory(Path from, Path to) throws IOException {
        try {
            Files.move(from, to, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException ignored) {
            Files.move(from, to);
        }
    }

    private static void deleteRecursively(Path root) throws IOException {
        if (root == null || !Files.exists(root)) return;
        try (java.util.stream.Stream<Path> stream = Files.walk(root)) {
            List<Path> paths = stream.sorted(Comparator.reverseOrder()).toList();
            IOException failure = null;
            for (Path path : paths) {
                try { Files.deleteIfExists(path); }
                catch (IOException e) { if (failure == null) failure = e; }
            }
            if (failure != null) throw failure;
        }
    }

    public String lastBackupStatus() { return lastBackupStatus; }

    public synchronized void reloadConfig(RedisHostConfig newConfig) throws IOException {
        boolean oldUseAof = this.config.useAof;
        this.config = newConfig;
        if (!oldUseAof && newConfig.useAof && aofWriter == null) {
            Files.createDirectories(dataDir);
            aofWriter = Files.newBufferedWriter(aofPath, StandardCharsets.UTF_8, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
        } else if (oldUseAof && !newConfig.useAof && aofWriter != null) {
            BufferedWriter old = aofWriter;
            aofWriter = null;
            old.flush();
            old.close();
        }
    }

    public void maybeSnapshot() {
        if (loading || !ready) return;
        if (!config.snapshotEnabled) return;
        long now = System.currentTimeMillis();
        if (changes.get() < config.snapshotMinChanges) return;
        if (now - lastSnapshotMs < config.snapshotIntervalSeconds * 1000L) return;
        try { saveSnapshot(false); } catch (IOException e) { warn("RedisHost snapshot failed: {}", e.toString()); }
    }

    public void flushAof() {
        BufferedWriter w = aofWriter;
        if (w == null) return;
        try { synchronized (this) { w.flush(); } } catch (IOException ignored) {}
    }

    public void close() throws IOException {
        maintenanceExecutor.shutdown();
        RedisServer.awaitStopped(maintenanceExecutor);
        if (!ready) {
            synchronized (this) {
                BufferedWriter w = aofWriter;
                aofWriter = null;
                if (w != null) { w.flush(); w.close(); }
                BufferedWriter delta = aofRewriteDeltaWriter;
                aofRewriteDeltaWriter = null;
                if (delta != null) { delta.flush(); delta.close(); }
            }
            maintenanceExecutor.shutdownNow();
            info("RedisHost shut down before startup recovery finished; preserved existing persistence files.");
            return;
        }
        saveSnapshot(false);
        if (config.useAof) {
            try {
                rewriteAof();
            } catch (IOException e) {
                warn("Failed to compact AOF during shutdown: {}", e.toString());
                throw e;
            }
        }
        synchronized (this) {
            BufferedWriter w = aofWriter;
            aofWriter = null;
            if (w != null) {
                w.flush();
                w.close();
            }
        }
        maintenanceExecutor.shutdownNow();
    }

    public synchronized long totalKeys() {
        expireAll();
        long n = 0;
        for (Database db : dbs) n += db.values.size();
        return n;
    }

    public synchronized long approximateBytes() {
        expireAll();
        long n = 0;
        for (Database db : dbs) {
            for (Map.Entry<String, RedisValue> e : db.values.entrySet()) {
                n += 64L + e.getKey().length() * 2L + e.getValue().approxBytes();
            }
        }
        return n;
    }

    public long changesSinceSave() { return changes.get(); }
    public long totalCommands() { return totalCommands.get(); }
    public long rejectedWrites() { return rejectedWrites.get(); }
    public long aofLoggedCommands() { return aofLoggedCommands.get(); }
    public boolean aofRewriteQueued() { return aofRewriteQueued.get(); }
    public long aofFileBytes() {
        try { return Files.exists(aofPath) ? Files.size(aofPath) : 0L; }
        catch (IOException ignored) { return -1L; }
    }

    public synchronized RedisReply execute(int dbIndex, List<String> args, boolean writeAof) {
        return execute(dbIndex, Resp.commandFromStrings(args), writeAof);
    }

    public synchronized RedisReply execute(int dbIndex, Resp.Command command, boolean writeAof) {
        totalCommands.incrementAndGet();
        List<String> args = command.strings();
        if (args.isEmpty() || args.get(0) == null) return RedisReply.error("ERR empty command");
        String cmd = args.get(0).toUpperCase(Locale.ROOT);
        Database db = db(dbIndex);
        try {
            return switch (cmd) {
                case "GET" -> get(db, args);
                case "SET" -> set(dbIndex, db, command, writeAof);
                case "SETEX" -> setex(dbIndex, db, command, false, writeAof);
                case "PSETEX" -> setex(dbIndex, db, command, true, writeAof);
                case "SETNX" -> setnx(dbIndex, db, command, writeAof);
                case "MGET" -> mget(db, args);
                case "MSET" -> mset(dbIndex, db, command, false, writeAof);
                case "MSETNX" -> mset(dbIndex, db, command, true, writeAof);
                case "GETSET" -> getset(dbIndex, db, command, writeAof);
                case "GETDEL" -> getdel(dbIndex, db, args, writeAof);
                case "GETEX" -> getex(dbIndex, db, args, writeAof);
                case "STRLEN" -> strlen(db, args);
                case "APPEND" -> append(dbIndex, db, command, writeAof);
                case "INCR" -> incrBy(dbIndex, db, args, 1, writeAof);
                case "DECR" -> incrBy(dbIndex, db, args, -1, writeAof);
                case "INCRBY" -> incrBy(dbIndex, db, args, null, writeAof);
                case "DECRBY" -> decrBy(dbIndex, db, args, writeAof);
                case "INCRBYFLOAT" -> incrByFloat(dbIndex, db, args, writeAof);
                case "SCRIPT" -> scriptCommand(args, command);
                case "EVALSHA" -> evalSha(dbIndex, db, command, writeAof);
                case "EVAL" -> eval(dbIndex, db, command, writeAof);

                case "DEL", "UNLINK" -> del(dbIndex, db, args, writeAof);
                case "EXISTS" -> exists(db, args);
                case "EXPIRE" -> expire(dbIndex, db, args, false, false, writeAof);
                case "PEXPIRE" -> expire(dbIndex, db, args, true, false, writeAof);
                case "EXPIREAT" -> expire(dbIndex, db, args, false, true, writeAof);
                case "PEXPIREAT" -> expire(dbIndex, db, args, true, true, writeAof);
                case "TTL" -> ttl(db, args, false);
                case "PTTL" -> ttl(db, args, true);
                case "PERSIST" -> persist(dbIndex, db, args, writeAof);
                case "TYPE" -> type(db, args);
                case "KEYS" -> keys(db, args);
                case "SCAN" -> scan(db, args, null);
                case "DBSIZE" -> RedisReply.integer(dbSize(db));
                case "FLUSHDB" -> flushDb(dbIndex, db, writeAof);
                case "FLUSHALL" -> flushAll(writeAof);
                case "RANDOMKEY" -> randomKey(db, args);
                case "RENAME" -> rename(dbIndex, db, args, false, writeAof);
                case "RENAMENX" -> rename(dbIndex, db, args, true, writeAof);
                case "COPY" -> copy(dbIndex, db, args, writeAof);
                case "TOUCH" -> touch(db, args);

                case "HSET" -> hset(dbIndex, db, args, writeAof);
                case "HSETNX" -> hsetnx(dbIndex, db, args, writeAof);
                case "HGET" -> hget(db, args);
                case "HGETALL" -> hgetAll(db, args);
                case "HMGET" -> hmget(db, args);
                case "HMSET" -> hmset(dbIndex, db, args, writeAof);
                case "HDEL" -> hdel(dbIndex, db, args, writeAof);
                case "HEXISTS" -> hexists(db, args);
                case "HLEN" -> hlen(db, args);
                case "HKEYS" -> hkeys(db, args);
                case "HVALS" -> hvals(db, args);
                case "HSTRLEN" -> hstrlen(db, args);
                case "HINCRBY" -> hincrBy(dbIndex, db, args, false, writeAof);
                case "HINCRBYFLOAT" -> hincrBy(dbIndex, db, args, true, writeAof);
                case "HSCAN" -> hscan(db, args);

                case "SADD" -> sadd(dbIndex, db, args, writeAof);
                case "SREM" -> srem(dbIndex, db, args, writeAof);
                case "SMEMBERS" -> smembers(db, args);
                case "SCARD" -> scard(db, args);
                case "SISMEMBER" -> sismember(db, args);
                case "SMISMEMBER" -> smismember(db, args);
                case "SPOP" -> spop(dbIndex, db, args, writeAof);
                case "SRANDMEMBER" -> srandmember(db, args);
                case "SMOVE" -> smove(dbIndex, db, args, writeAof);
                case "SINTER" -> setOp(db, args, "inter");
                case "SUNION" -> setOp(db, args, "union");
                case "SDIFF" -> setOp(db, args, "diff");
                case "SINTERSTORE" -> setOpStore(dbIndex, db, args, "inter", writeAof);
                case "SUNIONSTORE" -> setOpStore(dbIndex, db, args, "union", writeAof);
                case "SDIFFSTORE" -> setOpStore(dbIndex, db, args, "diff", writeAof);
                case "SSCAN" -> sscan(db, args);

                case "ZADD" -> zadd(dbIndex, db, args, writeAof);
                case "ZINCRBY" -> zincrby(dbIndex, db, args, writeAof);
                case "ZREM" -> zrem(dbIndex, db, args, writeAof);
                case "ZSCORE" -> zscore(db, args);
                case "ZCARD" -> zcard(db, args);
                case "ZRANGE" -> zrange(db, args, false, false);
                case "ZREVRANGE" -> zrange(db, args, true, false);
                case "ZRANGEBYSCORE" -> zrangeByScore(db, args, false);
                case "ZREVRANGEBYSCORE" -> zrangeByScore(db, args, true);
                case "ZRANK" -> zrank(db, args, false);
                case "ZREVRANK" -> zrank(db, args, true);
                case "ZCOUNT" -> zcount(db, args);
                case "ZREMRANGEBYSCORE" -> zremRangeByScore(dbIndex, db, args, writeAof);
                case "ZSCAN" -> zscan(db, args);

                case "LPUSH" -> lpush(dbIndex, db, args, true, writeAof);
                case "RPUSH" -> lpush(dbIndex, db, args, false, writeAof);
                case "LPOP" -> lpop(dbIndex, db, args, true, writeAof);
                case "RPOP" -> lpop(dbIndex, db, args, false, writeAof);
                case "LLEN" -> llen(db, args);
                case "LRANGE" -> lrange(db, args);
                case "LINDEX" -> lindex(db, args);
                case "LSET" -> lset(dbIndex, db, args, writeAof);
                case "LREM" -> lrem(dbIndex, db, args, writeAof);
                case "LTRIM" -> ltrim(dbIndex, db, args, writeAof);

                default -> RedisReply.error("ERR unknown command '" + cmd + "'");
            };
        } catch (WrongTypeException e) {
            return RedisReply.error("WRONGTYPE Operation against a key holding the wrong kind of value");
        } catch (IllegalArgumentException e) {
            return RedisReply.error("ERR " + e.getMessage());
        } catch (Exception e) {
            return RedisReply.error("ERR internal error: " + e.getMessage());
        }
    }

    /** SCRIPT LOAD deliberately allowlists only scripts whose exact bytes were extracted
     * from the deployed zAuctionHouseRedis 3.0.5 cluster bridge. Unknown scripts are
     * rejected instead of being represented as successful without an engine. */
    private RedisReply scriptCommand(List<String> args, Resp.Command command) {
        if (args.size() < 2) return RedisReply.error("ERR wrong number of arguments for 'script'");
        switch (args.get(1).toUpperCase(Locale.ROOT)) {
            case "LOAD" -> {
                if (args.size() != 3) return RedisReply.error("ERR wrong number of arguments for 'script|load'");
                byte[] source = command.bytes(2);
                AuctionScriptRegistry.Kind kind = AuctionScriptRegistry.identify(source);
                if (kind == null) return RedisReply.error("ERR unsupported Lua script: RedisHost supports the three audited zAuctionHouseRedis 3.0.5 lock scripts only");
                String sha = AuctionScriptRegistry.sha1(source);
                loadedAuctionScripts.add(sha);
                return RedisReply.bulk(sha);
            }
            case "EXISTS" -> {
                if (args.size() < 3) return RedisReply.error("ERR wrong number of arguments for 'script|exists'");
                ArrayList<byte[]> encoded = new ArrayList<>();
                for (int i = 2; i < args.size(); i++) {
                    encoded.add(Resp.integer(loadedAuctionScripts.contains(args.get(i).toLowerCase(Locale.ROOT)) ? 1 : 0));
                }
                return RedisReply.raw(Resp.mixedArray(encoded));
            }
            case "FLUSH" -> {
                if (args.size() > 3 || (args.size() == 3 && !(args.get(2).equalsIgnoreCase("SYNC") || args.get(2).equalsIgnoreCase("ASYNC"))))
                    return RedisReply.error("ERR syntax error");
                loadedAuctionScripts.clear();
                return RedisReply.simple("OK");
            }
            case "KILL" -> {
                if (args.size() != 2) return RedisReply.error("ERR syntax error");
                return RedisReply.error("NOTBUSY No scripts in execution right now.");
            }
            default -> { return RedisReply.error("ERR unknown SCRIPT subcommand"); }
        }
    }

    private RedisReply evalSha(int dbi, Database db, Resp.Command original, boolean log) throws IOException {
        if (original.size() < 3) return RedisReply.error("ERR wrong number of arguments for 'evalsha'");
        String sha = original.text(1).toLowerCase(Locale.ROOT);
        if (!loadedAuctionScripts.contains(sha)) return RedisReply.error("NOSCRIPT No matching script. Please use EVAL.");
        byte[] script = AuctionScriptRegistry.sourceForSha(sha);
        if (script == null) return RedisReply.error("NOSCRIPT No matching script. Please use EVAL.");
        // AOF needs the *script text*, not an ephemeral SCRIPT LOAD cache entry.
        // Rewriting EVALSHA as EVAL also preserves the atomic AOF replay path.
        ArrayList<Resp.Arg> args = new ArrayList<>(original.args());
        args.set(0, new Resp.Arg("EVAL".getBytes(java.nio.charset.StandardCharsets.US_ASCII)));
        args.set(1, new Resp.Arg(script));
        return eval(dbi, db, new Resp.Command(args), log);
    }

    /**
     * Compatibility layer for the three atomic coinflip scripts used by RBSTRegionSync.
     *
     * RedisVelocityHost intentionally does not embed a general Lua VM.  These scripts are
     * recognized by their stable fields and executed directly while this datastore monitor
     * is held, preserving the same all-at-once behavior as Redis EVAL.
     */
    private RedisReply eval(int dbi, Database db, Resp.Command command, boolean log) throws IOException {
        List<String> a = command.strings();
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'eval'");
        int keyCount;
        try { keyCount = Integer.parseInt(a.get(2)); }
        catch (NumberFormatException e) { throw new IllegalArgumentException("value is not an integer or out of range"); }
        if (keyCount < 0 || keyCount > a.size() - 3) throw new IllegalArgumentException("Number of keys can't be greater than number of args");

        AuctionScriptRegistry.Kind kind = AuctionScriptRegistry.identify(command.bytes(1));
        if (kind != null) {
            if (keyCount != 2) return RedisReply.error("ERR zAuctionHouse lock scripts require exactly 2 KEYS");
            return evalAuctionLock(dbi, db, command, a, 3 + keyCount, log, kind);
        }
        ClanScriptRegistry.Kind clanKind = ClanScriptRegistry.identify(command.bytes(1));
        if (clanKind != null) {
            ClanScripts.Result result = ClanScripts.run(clanKind, a.subList(3, 3 + keyCount),
                    a.subList(3 + keyCount, a.size()), key -> {
                        RedisValue existing = value(db, key);
                        if (clanKind == ClanScriptRegistry.Kind.MUTATE && db.expiresAt.containsKey(key))
                            throw new IllegalArgumentException("clan fixture keys must be persistent");
                        return existing;
                    });
            if (!result.writes().isEmpty()) {
                ensureMemoryForWrite();
                // A single deterministic EVAL record, before applying the staged writes.
                // Clan fixture keys are persistent; reject unexpected expiries rather than replay differently.
                for (String key : result.writes().keySet()) {
                    if (db.expiresAt.containsKey(key)) return RedisReply.error("ERR clan fixture keys must be persistent");
                }
                if (!loading && config.maxMemoryBytes > 0 && config.maxMemoryPolicy.equals("noeviction")) {
                    long projected = approximateBytes();
                    for (var e : result.writes().entrySet()) {
                        RedisValue old = value(db, e.getKey()), next = e.getValue();
                        long overhead = 64L + e.getKey().length() * 2L;
                        if (old != null) projected -= overhead + old.approxBytes();
                        if (next != null) projected += overhead + next.approxBytes();
                    }
                    if (projected > config.maxMemoryBytes) {
                        rejectedWrites.incrementAndGet();
                        return RedisReply.error("OOM clan fixture transaction would exceed maxmemory");
                    }
                }
                changed(dbi, command, log);
                result.writes().forEach((key, v) -> {
                    if (v == null) db.values.remove(key); else db.values.put(key, v);
                    db.expiresAt.remove(key);
                });
            }
            return result.reply();
        }
        QuestScriptRegistry.Kind questKind = QuestScriptRegistry.identify(command.bytes(1));
        if (questKind != null) return evalQuest(dbi, db, questKind, a.subList(3,3+keyCount), a.subList(3+keyCount,a.size()), log);
        RegionSyncScriptRegistry.Kind regionKind = RegionSyncScriptRegistry.identify(command.bytes(1));
        if (regionKind != null) return evalRegionSync(dbi, db, regionKind, a.subList(3,3+keyCount), a.subList(3+keyCount,a.size()), log);
        String script = a.get(1);
        ProxyScriptRegistry.Kind proxyKind = ProxyScriptRegistry.identify(script);
        if (proxyKind != null) return evalProxy(dbi, db, command, a, keyCount, proxyKind, log);
        if (keyCount == 3 && script.contains("'created-server'") && script.contains("'state', 'OPEN'")) {
            return evalCoinflipCreate(dbi, db, command, a, 3 + keyCount, log);
        }
        if (keyCount == 3 && script.contains("'state', 'CANCELLED'") && script.contains("'settled-server'")) {
            return evalCoinflipCancel(dbi, db, command, a, 3 + keyCount, log);
        }
        if (keyCount == 4 && script.contains("'state', 'SETTLED'") && script.contains("'joiner-name'")) {
            return evalCoinflipJoin(dbi, db, command, a, 3 + keyCount, log);
        }
        return RedisReply.error("ERR unsupported EVAL script (only RBST coinflip, audited zAuctionHouse locks, R9 clan gameplay, RegionSync quest/ClanTop/reward and RBST proxy ownership/transfer scripts are supported)");
    }

    // Called only under execute()'s monitor. Persist accepted effects with absolute
    // expirations, not the conditional EVAL: replay must never renew an old lease.
    private RedisReply evalProxy(int dbi, Database db, Resp.Command command, List<String> a,
                                 int keyCount, ProxyScriptRegistry.Kind kind, boolean log) throws IOException {
        int expected = switch (kind) {
            case CLAIM -> 6;
            case REFRESH -> 7;
            case RELEASE -> 5;
            case CONSUME_PENDING -> 4;
        };
        if (keyCount != 1 || a.size() != expected)
            return RedisReply.error("ERR invalid RBST proxy script arguments");
        String key = a.get(3);
        String prefix = kind == ProxyScriptRegistry.Kind.CONSUME_PENDING
                ? "robblestone:transfer:pending:" : "robblestone:proxy:online:";
        if (!key.startsWith(prefix) || !key.substring(prefix.length()).matches(
                "[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"))
            return RedisReply.error("ERR invalid RBST proxy key namespace or UUID");
        RedisValue existing = value(db, key);
        if (existing != null && !(existing instanceof RedisValue.StringVal)) throw new WrongTypeException();
        byte[] old = existing == null ? null : ((RedisValue.StringVal) existing).value;
        String oldText = old == null ? null : new String(old, StandardCharsets.ISO_8859_1);
        if (kind == ProxyScriptRegistry.Kind.CONSUME_PENDING) {
            if (old != null) {
                changed(dbi, List.of("DEL", key), log);
                db.values.remove(key); db.expiresAt.remove(key);
            }
            return RedisReply.bulkBytes(old);
        }
        if (kind == ProxyScriptRegistry.Kind.RELEASE) {
            String owner = a.get(4);
            if (owner.isEmpty() || owner.indexOf('|') >= 0) return RedisReply.error("ERR invalid RBST proxy ID");
            if (oldText == null || !oldText.startsWith(owner + "|")) return RedisReply.integer(0);
            changed(dbi, List.of("DEL", key), log);
            db.values.remove(key); db.expiresAt.remove(key);
            return RedisReply.integer(1);
        }
        long deadline;
        try {
            long seconds = Long.parseLong(a.get(4));
            if (seconds <= 0) throw new ArithmeticException();
            deadline = Math.addExact(System.currentTimeMillis(), Math.multiplyExact(seconds, 1000L));
        } catch (NumberFormatException | ArithmeticException e) {
            return RedisReply.error("ERR invalid expire time in RBST proxy SETEX");
        }
        if (kind == ProxyScriptRegistry.Kind.REFRESH) {
            String owner = a.get(6);
            if (owner.isEmpty() || owner.indexOf('|') >= 0 || !a.get(5).startsWith(owner + "|"))
                return RedisReply.error("ERR invalid RBST proxy refresh owner");
            if (oldText != null && !oldText.startsWith(owner + "|")) return RedisReply.integer(0);
        }
        byte[] next = command.bytes(5);
        // Normal heartbeats of the same size do not grow memory. Only growth
        // requires a full memory scan; keep the configured noeviction bound.
        long growth = existing == null ? 128L + key.length() * 2L + next.length : (long) next.length - old.length;
        if (growth > 0 && !loading && config.maxMemoryBytes > 0 && config.maxMemoryPolicy.equals("noeviction")
                && approximateBytes() > config.maxMemoryBytes - growth) {
            rejectedWrites.incrementAndGet();
            return RedisReply.error("OOM command not allowed when used memory > 'maxmemory'");
        }
        changed(dbi, new Resp.Command(List.of(
                new Resp.Arg("SET".getBytes(StandardCharsets.US_ASCII)), command.arg(3), command.arg(5),
                new Resp.Arg("PXAT".getBytes(StandardCharsets.US_ASCII)),
                new Resp.Arg(Long.toString(deadline).getBytes(StandardCharsets.US_ASCII)))), log);
        db.values.put(key, new RedisValue.StringVal(next));
        db.expiresAt.put(key, deadline);
        return kind == ProxyScriptRegistry.Kind.CLAIM ? RedisReply.bulkBytes(old) : RedisReply.simple("OK");
    }

    // execute() holds the datastore monitor. Journal accepted effects, not expiring lock checks.
    private record QuestWrite(String key, boolean string, long expiry, Map<String,String> fields) {}
    private static double questNumber(String s,double fallback) {
        try {double d=Double.parseDouble(s);return Double.isFinite(d)?d:fallback;}catch(RuntimeException e){return fallback;}
    }
    private static String questHash(RedisValue v,String f,String fallback) {
        if(v==null)return fallback;
        if(!(v instanceof RedisValue.HashVal h))throw new WrongTypeException();
        return h.map.getOrDefault(f,fallback);
    }
    private static String questString(RedisValue v,String fallback) {
        if(v==null)return fallback;
        if(!(v instanceof RedisValue.StringVal s))throw new WrongTypeException();
        return new String(s.value,java.nio.charset.StandardCharsets.ISO_8859_1);
    }
    private static RedisReply questArray(long... values) {
        List<byte[]> out=new ArrayList<>();for(long v:values)out.add(Resp.integer(v));return RedisReply.raw(Resp.mixedArray(out));
    }
    private QuestWrite questHashWrite(Database db,String key,Map<String,String> fields) {
        return new QuestWrite(key,false,db.expiresAt.getOrDefault(key,0L),fields);
    }
    private RedisReply evalQuest(int dbi,Database db,QuestScriptRegistry.Kind kind,List<String> keys,List<String> a,boolean log)throws IOException {
        if(kind==QuestScriptRegistry.Kind.CLAN_CREDIT) {
            if(keys.size()!=5||a.size()!=6||new HashSet<>(keys).size()!=5||keys.contains(keys.get(1)+":row-revisions-v1"))return RedisReply.error("ERR invalid quest clan credit arguments");
            RedisValue receipt=value(db,keys.get(3));
            if(receipt!=null&&!(receipt instanceof RedisValue.HashVal))return questArray(-1);
            if(questHash(receipt,a.get(0),null)!=null)return questArray(2);
            RedisValue active=value(db,keys.get(0)),score=value(db,keys.get(1)),seq=value(db,keys.get(2));
            if(!(active instanceof RedisValue.HashVal)||(score!=null&&!(score instanceof RedisValue.HashVal))||(seq!=null&&!(seq instanceof RedisValue.StringVal)))return questArray(-1);
            if(!a.get(4).equals(questString(value(db,keys.get(4)),null)))return questArray(0);
            if(!a.get(1).equals(questHash(active,"period",null))||!a.get(2).equals(questHash(active,"cycle",null)))return questArray(0);
            double reset=questNumber(questHash(active,"reset-at",null),Double.NaN), completed=questNumber(a.get(3),Double.NaN);
            if(!Double.isFinite(reset)||reset<=0)return questArray(0);
            if(!Double.isFinite(completed))return RedisReply.error("ERR invalid quest completion timestamp");
            if(completed<reset)return questArray(0);
            double n=questNumber(questHash(score,a.get(5),"0"),Double.NaN);String raw=questString(seq,"0");double sn=questNumber(raw,Double.NaN);
            if(!Double.isFinite(n)||n<0||n!=Math.floor(n)||n>=1000000000||!raw.matches("[0-9]+")||!Double.isFinite(sn)||sn>=9007199254740990L)return questArray(-1);
            long next=(long)sn+1, points=(long)n+1;
            commitQuest(dbi,db,List.of(questHashWrite(db,keys.get(1),Map.of(a.get(5),Long.toString(points))),new QuestWrite(keys.get(2),true,0,Map.of("",Long.toString(next))),new QuestWrite(keys.get(3),false,System.currentTimeMillis()+3888000000L,Map.of(a.get(0),a.get(2))),clanRevisionWrite(db,keys.get(1),Map.of(a.get(5),Long.toString(points)),next,"quest")),log);
            return questArray(1,next,points);
        }
        if(keys.size()!=1)return RedisReply.error("ERR quest currency script requires one key");
        String key=keys.get(0);RedisValue old=value(db,key);
        if(old!=null&&!(old instanceof RedisValue.HashVal))throw new WrongTypeException();
        Map<String,String> fields=new LinkedHashMap<>();
        if(kind==QuestScriptRegistry.Kind.CURRENCY_CREDIT) {
            if(a.size()!=3)return RedisReply.error("ERR invalid quest currency credit arguments");
            String f=a.get(0),stamp=a.get(2),val=a.get(1);
            double time=questNumber(stamp,Double.NaN),prior=questNumber(questHash(old,"ts."+f,"0"),Double.NaN),fence=questNumber(questHash(old,"quest-currency-fence."+f,"0"),Double.NaN);
            if(!Double.isFinite(time)||!Double.isFinite(questNumber(val,Double.NaN))||!Double.isFinite(prior)||!Double.isFinite(fence)||prior>time||fence>=time)return RedisReply.integer(0);
            fields.put(f,val);fields.put("ts."+f,stamp);fields.put("guard."+f,val);fields.put("quest-currency-fence."+f,stamp);
            if(time>questNumber(questHash(old,"updated-at","0"),0))fields.put("updated-at",stamp);
        }else{
            if(a.size()<2||(a.size()-2)%2!=0)return RedisReply.error("ERR invalid quest snapshot arguments");
            for(int i=2;i<a.size();i+=2)fields.put(a.get(i),a.get(i+1));
            boolean fenced=false;
            for(String f:a.subList(0,2)){
                double fence=questNumber(questHash(old,"quest-currency-fence."+f,"0"),0),incoming=questNumber(fields.getOrDefault("ts."+f,"0"),0),current=questNumber(questHash(old,"ts."+f,"0"),0);
                if(fence>0)fenced=true;
                if(fields.containsKey(f)&&fence>0&&(incoming<=fence||incoming<current)){fields.remove(f);fields.remove("ts."+f);fields.remove("guard."+f);}
            }
            if(kind==QuestScriptRegistry.Kind.PLAYER_SNAPSHOT_128){
                for(String f:List.of("pvp-embers-streak","passive-embers-remaining","setting-guion","discord-booster-1","discord-booster-2","spear-lunge-uses","spear-lunge-cooldown-at","wind-charge-cooldown","bounty-place-cooldowns","welcome-embers-day","welcome-embers-earned","gold-multiplier-active","gold-multiplier-expires")){
                    if(fields.containsKey(f)&&questNumber(questHash(old,"ts."+f,"0"),0)>questNumber(fields.getOrDefault("ts."+f,"0"),0)){fields.remove(f);fields.remove("ts."+f);}
                }
                String day="welcome-embers-day", earned="welcome-embers-earned";
                if(fields.containsKey(day)&&fields.containsKey(earned)){
                    int cmp=questHash(old,day,"").compareTo(fields.get(day));
                    if(cmp>0){fields.remove(day);fields.remove(earned);fields.remove("ts."+day);fields.remove("ts."+earned);}
                    else if(cmp==0){double prior=questNumber(questHash(old,earned,"0"),0);if(prior>questNumber(fields.get(earned),0))fields.put(earned,regionDecimal(prior));}
                }else if(fields.containsKey(day)||fields.containsKey(earned)){fields.remove(day);fields.remove(earned);fields.remove("ts."+day);fields.remove("ts."+earned);}
            }
            if(fenced&&fields.containsKey("updated-at")&&questNumber(fields.get("updated-at"),0)<questNumber(questHash(old,"updated-at","0"),0))fields.remove("updated-at");
        }
        if(!fields.isEmpty())commitQuest(dbi,db,List.of(questHashWrite(db,key,fields)),log);
        return RedisReply.integer(1);
    }
    // All operations below are executed inside execute()'s synchronized monitor.
    // Stage validated effects and journal one existing RBST_QUEST_COMMIT_V1 record.
    private static final Set<String> REGION_STATS=Set.of("kills","events","objectives","balancegained");
    private static final Set<String> REGION_RECEIPTS=Set.of("voucher","starter-milestone","official-embers","official-clan");
    private static final long REGION_SEQ_LIMIT=9007199254740990L;
    private static boolean regionUuid(String s){return s.matches("[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");}
    private static boolean regionPrefix(String s){return s.matches("[A-Za-z0-9_-]+(?::[A-Za-z0-9_-]+)*");}
    private static boolean regionToken(String s){return !s.isEmpty()&&s.length()<=512;}
    private static String regionDecimal(double n){return java.math.BigDecimal.valueOf(n).stripTrailingZeros().toPlainString();}
    private static String regionAdd(String a,String b){return new java.math.BigDecimal(a).add(new java.math.BigDecimal(b)).stripTrailingZeros().toPlainString();}
    private static long regionSeq(String raw){try{if(!raw.matches("[0-9]+"))return -1;long n=Long.parseLong(raw);return n>=0&&n<REGION_SEQ_LIMIT?n:-1;}catch(RuntimeException e){return -1;}}
    private static boolean regionHash(RedisValue v){return v==null||v instanceof RedisValue.HashVal;}
    private static boolean regionString(RedisValue v){return v==null||v instanceof RedisValue.StringVal;}
    private static double regionNumber(String s){
        if(s==null||s.length()>128||!s.matches("[+-]?(?:[0-9]+(?:\\.[0-9]*)?|\\.[0-9]+)(?:[eE][+-]?[0-9]+)?"))return Double.NaN;
        try{java.math.BigDecimal d=new java.math.BigDecimal(s);if(Math.abs((long)d.scale())>400)return Double.NaN;double n=d.doubleValue();return Double.isFinite(n)?n:Double.NaN;}catch(RuntimeException e){return Double.NaN;}
    }
    private static boolean regionScore(double n){return Double.isFinite(n)&&n>=0&&n<=1e15;}
    private static RedisReply regionArray(String score,long seq){return RedisReply.raw(Resp.mixedArray(List.of(Resp.bulk(score),Resp.bulk(Long.toString(seq)))));}
    private static RedisReply regionBadArgs(){return RedisReply.error("ERR invalid RegionSync transaction arguments or key namespace");}
    private static QuestWrite regionSeqWrite(String key,long n,long expiry){return new QuestWrite(key,true,expiry,Map.of("",Long.toString(n)));}
    private static String regionReceiptPrefix(String key,String kind){String tail=":reward-receipts:v1:"+kind;if(!key.endsWith(tail))return null;String prefix=key.substring(0,key.length()-tail.length());return regionPrefix(prefix)?prefix:null;}
    // Revision, last explicit correction revision, integration, exact committed score.
    // Same journal commit as the authoritative score and receipt; never inferred from global sequence.
    private QuestWrite clanRevisionWrite(Database db,String scoreKey,Map<String,String> scores,long firstSeq,String source) {
        String key=scoreKey+":row-revisions-v1";
        RedisValue old=value(db,key);
        if(!regionHash(old)||db.expiresAt.containsKey(key))throw new IllegalArgumentException("Invalid ClanTop revision hash");
        Map<String,String> rows=new LinkedHashMap<>();long seq=firstSeq;
        for(var entry:scores.entrySet()){
            String previous=questHash(old,entry.getKey(),null);long admin=0;
            if(previous!=null){String[] p=previous.split("\\|",-1);if(p.length!=4||regionSeq(p[0])<0||regionSeq(p[1])<0||regionSeq(p[1])>regionSeq(p[0])||regionSeq(p[0])>=seq)throw new IllegalArgumentException("Invalid ClanTop prior revision");admin=regionSeq(p[1]);}
            if(source.equals("admin"))admin=seq;
            rows.put(entry.getKey(),seq+"|"+admin+"|"+source+"|"+entry.getValue());seq++;
        }
        return questHashWrite(db,key,rows);
    }
    private RedisReply evalRegionSync(int dbi,Database db,RegionSyncScriptRegistry.Kind kind,List<String> k,List<String> a,boolean log)throws IOException{
        if(new HashSet<>(k).size()!=k.size())return regionBadArgs();
        int nk=switch(kind){case UNLOCK,CLAIM,IMPORT_IP->1;case STARTER->2;case DISCORD->3;case PREPARE,ABSOLUTE,SALE->4;case DELTA->5;case OFFICIAL_CLAN->-1;};
        int na=switch(kind){case UNLOCK->1;case CLAIM,IMPORT_IP->2;case STARTER->3;case DISCORD->4;case PREPARE->8;case ABSOLUTE,SALE->5;case DELTA->9;case OFFICIAL_CLAN->-1;};
        if(nk<0){if(k.size()<5||k.size()>8||a.size()!=k.size())return regionBadArgs();}
        else if(k.size()!=nk||a.size()!=na)return regionBadArgs();
        if(kind==RegionSyncScriptRegistry.Kind.DISCORD){
            String uuidKey=k.get(0), ipKey=k.get(1), playerKey=k.get(2);
            String uuid=a.get(0), ip=a.get(1), mode=a.get(2), ts=a.get(3);
            String suffix=":discord:promo2:uuid";
            if(!uuidKey.endsWith(suffix))return regionBadArgs();
            String prefix=uuidKey.substring(0,uuidKey.length()-suffix.length());
            boolean uuidOnly=mode.equals("1");
            if(!regionPrefix(prefix)||!regionUuid(uuid)||!ipKey.equals(prefix+":discord:promo2:ip")
                    ||!playerKey.equals(prefix+":player:"+uuid)||(!uuidOnly&&!mode.equals("0"))
                    ||(uuidOnly?!ip.equals("bedrock-uuid"):!ip.matches("[a-f0-9]{64}"))
                    ||!ts.matches("[0-9]{1,16}")||regionSeq(ts)<0)return regionBadArgs();
            RedisValue u=value(db,uuidKey), p=value(db,playerKey);
            RedisValue i=uuidOnly?null:value(db,ipKey);
            // Receipts must be persistent. UUID-only claims never inspect or modify the IP ledger.
            if(!regionHash(u)||!regionHash(p)||(!uuidOnly&&!regionHash(i))
                    ||db.expiresAt.containsKey(uuidKey)||db.expiresAt.containsKey(playerKey)
                    ||(!uuidOnly&&db.expiresAt.containsKey(ipKey)))return RedisReply.bulk("ERROR");
            String flag=questHash(p,"discord-promo2-claimed","").replaceAll("^[ \t\r\n\f\u000B]+|[ \t\r\n\f\u000B]+$", "").toLowerCase(Locale.ROOT);
            String prior=questHash(u,uuid,"");
            if(Set.of("true","yes","1","on").contains(flag)||!prior.isEmpty())return RedisReply.bulk("UUID");
            if(!uuidOnly&&!questHash(i,ip,"").isEmpty())return RedisReply.bulk("IP");
            List<QuestWrite> writes=new ArrayList<>();
            writes.add(questHashWrite(db,uuidKey,Map.of(uuid,ip)));
            if(!uuidOnly)writes.add(questHashWrite(db,ipKey,Map.of(ip,uuid)));
            writes.add(questHashWrite(db,playerKey,Map.of("discord-promo2-claimed","true","ts.discord-promo2-claimed",ts,"updated-at",ts)));
            commitQuest(dbi,db,writes,log);
            return RedisReply.bulk("SUCCESS");
        }
        if(kind==RegionSyncScriptRegistry.Kind.UNLOCK){
            String key=k.get(0),suffix=":teamtop:rollover-lock";
            if(!key.endsWith(suffix)||!regionPrefix(key.substring(0,key.length()-suffix.length()))||!regionToken(a.get(0)))return regionBadArgs();
            RedisValue old=value(db,key);if(!a.get(0).equals(questString(old,null)))return RedisReply.integer(0);
            changed(dbi,List.of("DEL",key),log);db.values.remove(key);db.expiresAt.remove(key);return RedisReply.integer(1);
        }
        if(kind==RegionSyncScriptRegistry.Kind.CLAIM||kind==RegionSyncScriptRegistry.Kind.STARTER||kind==RegionSyncScriptRegistry.Kind.IMPORT_IP){
            String key=k.get(0),id=a.get(0),owner=a.get(1);RedisValue old=value(db,key);
            if(kind==RegionSyncScriptRegistry.Kind.CLAIM){
                boolean allowed=REGION_RECEIPTS.stream().anyMatch(r->regionReceiptPrefix(key,r)!=null);
                if(!allowed||id.isEmpty()||id.length()>512||!(regionUuid(owner)||owner.equals("legacy")))return regionBadArgs();
                if(!regionHash(old)||db.expiresAt.containsKey(key))return RedisReply.integer(-1);
                if(questHash(old,id,null)!=null)return RedisReply.integer(0);
                commitQuest(dbi,db,List.of(questHashWrite(db,key,Map.of(id,owner))),log);return RedisReply.integer(1);
            }
            String prefix=regionReceiptPrefix(key,"starter-ip");
            if(prefix==null||!id.matches("[a-f0-9]{64}")||!regionUuid(owner))return regionBadArgs();
            if(!regionHash(old)||db.expiresAt.containsKey(key))return RedisReply.integer(-1);
            String prev=questHash(old,id,null);
            if(kind==RegionSyncScriptRegistry.Kind.IMPORT_IP){
                String result=prev==null?owner:prev.equals(owner)?owner:"CONFLICT";
                if(!Objects.equals(prev,result))commitQuest(dbi,db,List.of(questHashWrite(db,key,Map.of(id,result))),log);
                return RedisReply.integer(1);
            }
            String milestone=k.get(1),field=a.get(2);
            if(!milestone.equals(prefix+":reward-receipts:v1:starter-milestone")||!Set.of(owner+"|5",owner+"|15",owner+"|30").contains(field))return regionBadArgs();
            RedisValue m=value(db,milestone);if(!regionHash(m)||db.expiresAt.containsKey(milestone))return RedisReply.integer(-1);
            if((prev!=null&&!prev.equals(owner))||questHash(m,field,null)!=null)return RedisReply.integer(0);
            commitQuest(dbi,db,List.of(questHashWrite(db,key,Map.of(id,owner)),questHashWrite(db,milestone,Map.of(field,owner))),log);return RedisReply.integer(1);
        }
        String period=a.get(0),cycle=a.get(1),activeKey=k.get(0),suffix=":teamtop:active";
        if(!activeKey.endsWith(suffix)||!period.matches("[A-Za-z0-9_-]{1,64}")||!cycle.matches("[A-Za-z0-9_-]{1,128}"))return regionBadArgs();
        String prefix=activeKey.substring(0,activeKey.length()-suffix.length());if(!regionPrefix(prefix))return regionBadArgs();
        String base=prefix+":teamtop:"+period+(cycle.equalsIgnoreCase("legacy")?"":":cycle:"+cycle);
        String scoreKey=k.get(1),seqKey=k.get(2);String stat=scoreKey.startsWith(base+":")?scoreKey.substring(base.length()+1):"";
        if(!REGION_STATS.contains(stat)||!seqKey.equals(base+":mutation-seq"))return regionBadArgs();
        boolean official=kind==RegionSyncScriptRegistry.Kind.OFFICIAL_CLAN;
        String id=official?"":a.get(kind==RegionSyncScriptRegistry.Kind.PREPARE?3:2);
        if(!official&&(!regionUuid(id)||!k.get(3).equals(base+":stat-lock:"+stat+":"+id)))return regionBadArgs();
        if(kind==RegionSyncScriptRegistry.Kind.SALE&&!stat.equals("balancegained"))return regionBadArgs();
        if(kind==RegionSyncScriptRegistry.Kind.DELTA&&!k.get(4).equals(base+":kill-credit"))return regionBadArgs();
        if(official){
            if(!stat.equals("events")||!k.get(3).equals(prefix+":reward-receipts:v1:official-clan")||!a.get(2).startsWith(cycle+"|")||!a.get(2).substring(cycle.length()+1).matches("[a-z0-9_-]{1,64}"))return regionBadArgs();
            for(int i=4;i<k.size();i++)if(!regionUuid(a.get(i))||!k.get(i).equals(base+":stat-lock:events:"+a.get(i)))return regionBadArgs();
        }
        RedisValue active=value(db,activeKey),score=value(db,scoreKey),sequence=value(db,seqKey);
        RedisReply no=official?questArray(-1):kind==RegionSyncScriptRegistry.Kind.DELTA||kind==RegionSyncScriptRegistry.Kind.SALE?questArray():RedisReply.integer(0);
        if(!regionHash(active)||!regionHash(score)||!regionString(sequence)||db.expiresAt.containsKey(scoreKey)||db.expiresAt.containsKey(seqKey))return no;
        if(!period.equals(questHash(active,"period",null))||!cycle.equals(questHash(active,"cycle",null)))return official?questArray(-2):no;
        long seq=regionSeq(questString(sequence,"0"));if(seq<0)return no;
        if(official){
            String receipt=k.get(3),event=a.get(2),token=a.get(3);RedisValue rv=value(db,receipt);
            if(!regionHash(rv)||db.expiresAt.containsKey(receipt))return no;
            if(questHash(rv,event,null)!=null)return questArray(2);
            if(!regionToken(token)||seq>9007199254740980L)return no;
            Map<String,String> scores=new LinkedHashMap<>();List<byte[]> result=new ArrayList<>();result.add(Resp.integer(1));int count=k.size()-4;
            for(int i=4;i<k.size();i++){
                String member=a.get(i);if(scores.containsKey(member)||!token.equals(questString(value(db,k.get(i)),null)))return no;
                double prior=regionNumber(questHash(score,member,"0"));if(!regionScore(prior)||prior>1e12)return no;
                String next=java.math.BigDecimal.valueOf(prior+12.0/count).round(new java.math.MathContext(12,java.math.RoundingMode.HALF_EVEN)).stripTrailingZeros().toPlainString();
                scores.put(member,next);result.add(Resp.bulk(next));result.add(Resp.bulk(Long.toString(++seq)));
            }
            commitQuest(dbi,db,List.of(questHashWrite(db,scoreKey,scores),regionSeqWrite(seqKey,seq,0),questHashWrite(db,receipt,Map.of(event,String.join(",",a.subList(4,a.size())))),clanRevisionWrite(db,scoreKey,scores,seq-count+1,"official-event")),log);
            return RedisReply.raw(Resp.mixedArray(result));
        }
        String token=a.get(kind==RegionSyncScriptRegistry.Kind.PREPARE?6:4);
        if(!regionToken(token)||!token.equals(questString(value(db,k.get(3)),null)))return no;
        String prior=questHash(score,id,null);double n=regionNumber(prior==null?"0":prior);
        if(kind==RegionSyncScriptRegistry.Kind.PREPARE){
            String reset=a.get(2);double local=regionNumber(a.get(4)),localSeq=regionNumber(a.get(5));
            if(!reset.equals(questHash(active,"reset-at",null))||!(regionNumber(reset)>0)||!regionScore(local)||!Double.isFinite(localSeq)||localSeq<0||seq<localSeq)return no;
            if(prior!=null){if(!regionScore(n)||n<local||(n>0&&seq==0)||(localSeq>0&&localSeq==seq&&n!=local))return no;return RedisReply.integer(1);}
            if(local==0)return RedisReply.integer(1);if(!a.get(7).equals("1"))return no;
            commitQuest(dbi,db,List.of(questHashWrite(db,scoreKey,Map.of(id,a.get(4))),regionSeqWrite(seqKey,seq+1,0),clanRevisionWrite(db,scoreKey,Map.of(id,a.get(4)),seq+1,"recovery")),log);return RedisReply.integer(2);
        }
        if(kind==RegionSyncScriptRegistry.Kind.ABSOLUTE){
            if(!regionScore(regionNumber(a.get(3))))return no;
            commitQuest(dbi,db,List.of(questHashWrite(db,scoreKey,Map.of(id,a.get(3))),regionSeqWrite(seqKey,seq+1,0),clanRevisionWrite(db,scoreKey,Map.of(id,a.get(3)),seq+1,"admin")),log);return RedisReply.integer(seq+1);
        }
        double delta=regionNumber(a.get(3));if(!regionScore(n)||!Double.isFinite(delta)||delta<=0||n+delta>1e15)return no;
        List<QuestWrite> writes=new ArrayList<>();
        if(kind==RegionSyncScriptRegistry.Kind.DELTA){
            String cdKey=k.get(4),pair=a.get(5),stamp=a.get(6),reset=a.get(8);RedisValue cd=value(db,cdKey);
            double time=regionNumber(stamp),cooldown=regionNumber(a.get(7)),start=regionNumber(reset);
            if(!regionHash(cd)||db.expiresAt.containsKey(cdKey)||!reset.equals(questHash(active,"reset-at",null))||!Double.isFinite(start)||!Double.isFinite(time)||!Double.isFinite(cooldown)||time<start||cooldown<0)return no;
            if(!pair.isEmpty()){
                if(!stat.equals("kills")||!pair.startsWith(id+"|")||!regionUuid(pair.substring(id.length()+1))||pair.equals(id+"|"+id)||cooldown<=0)return regionBadArgs();
                double last=regionNumber(questHash(cd,pair,"0"));if(!Double.isFinite(last)||(last>0&&time-last<cooldown))return no;
                writes.add(questHashWrite(db,cdKey,Map.of(pair,stamp)));
            }
        }
        String next;try{next=regionAdd(prior==null?"0":prior,a.get(3));}catch(RuntimeException e){return no;}
        if(!regionScore(regionNumber(next)))return no;
        writes.add(questHashWrite(db,scoreKey,Map.of(id,next)));writes.add(regionSeqWrite(seqKey,seq+1,0));
        writes.add(clanRevisionWrite(db,scoreKey,Map.of(id,next),seq+1,kind==RegionSyncScriptRegistry.Kind.SALE?"settled-sale":stat.equals("kills")?"pvp":"delta-"+stat));
        commitQuest(dbi,db,writes,log);return regionArray(next,seq+1);
    }

    private void commitQuest(int dbi,Database db,List<QuestWrite> writes,boolean log)throws IOException {
        if(!loading&&config.maxMemoryBytes>0&&config.maxMemoryPolicy.equals("noeviction")){
            long projected=approximateBytes();
            for(QuestWrite w:writes){
                RedisValue prev=value(db,w.key());
                if(w.string()){
                    if(prev!=null)projected-=prev.approxBytes();else projected+=64L+w.key().length()*2L;
                    projected+=new RedisValue.StringVal(w.fields().get("")).approxBytes();
                }else{
                    if(prev==null)projected+=64L+w.key().length()*2L+96;
                    for(var e:w.fields().entrySet()){
                        String prior=questHash(prev,e.getKey(),null);
                        projected+=prior==null?64L+2L*(e.getKey().length()+e.getValue().length()):2L*(e.getValue().length()-prior.length());
                    }
                }
            }
            if(projected>config.maxMemoryBytes){rejectedWrites.incrementAndGet();throw new IllegalArgumentException("OOM quest transaction would exceed maxmemory");}
        }
        List<String> record=new ArrayList<>(List.of("RBST_QUEST_COMMIT_V1",Integer.toString(writes.size())));
        for(QuestWrite w:writes){record.add(w.key());record.add(w.string()?"S":"H");record.add(Long.toString(w.expiry()));record.add(Integer.toString(w.fields().size()));w.fields().forEach((k,v)->{record.add(k);record.add(v);});}
        changed(dbi,record,log);applyQuestWrites(db,writes);
    }
    // Private journal format, never exposed as a network command.
    private RedisReply replayQuestCommit(Database db,List<String> a){
        try{
            int count=Integer.parseInt(a.get(1)),i=2;if(count<1||count>4)throw new IllegalArgumentException();
            List<QuestWrite> writes=new ArrayList<>();Set<String> seen=new HashSet<>();
            for(int n=0;n<count;n++){
                String key=a.get(i++),type=a.get(i++);long ttl=Long.parseLong(a.get(i++));int size=Integer.parseInt(a.get(i++));
                if(!seen.add(key)||(!type.equals("S")&&!type.equals("H"))||ttl<0||size<1||size>(a.size()-i)/2)throw new IllegalArgumentException();
                Map<String,String> m=new LinkedHashMap<>();for(int x=0;x<size;x++)m.put(a.get(i++),a.get(i++));
                if(m.size()!=size||(type.equals("S")&&(size!=1||!m.containsKey(""))))throw new IllegalArgumentException();
                writes.add(new QuestWrite(key,type.equals("S"),ttl,m));
            }
            if(i!=a.size())throw new IllegalArgumentException();applyQuestWrites(db,writes);return RedisReply.simple("OK");
        }catch(RuntimeException e){return RedisReply.error("ERR invalid quest journal record");}
    }
    private void applyQuestWrites(Database db,List<QuestWrite> writes){
        for(QuestWrite w:writes){
            if(w.string())db.values.put(w.key(),new RedisValue.StringVal(w.fields().get("")));
            else{RedisValue prev=db.values.get(w.key());RedisValue.HashVal hash=prev instanceof RedisValue.HashVal h?h:new RedisValue.HashVal();hash.map.putAll(w.fields());db.values.put(w.key(),hash);}
            if(w.expiry()==0)db.expiresAt.remove(w.key());else db.expiresAt.put(w.key(),w.expiry());
        }
    }

    /**
     * Atomic zAuctionHouse item locking. RedisDataStore.execute() is synchronized,
     * so all validation and mutations below happen under one datastore monitor.
     * Only the exact SHA-verified scripts in AuctionScriptRegistry can reach here.
     */
    private RedisReply evalAuctionLock(int dbi, Database db, Resp.Command command, List<String> args,
                                       int v, boolean log, AuctionScriptRegistry.Kind kind) throws IOException {
        String lockKey = args.get(3), itemKey = args.get(4);
        if (lockKey.equals(itemKey)) return RedisReply.error("ERR auction lock and item keys must differ");
        String token;
        switch (kind) {
            case LOCK -> {
                if (args.size() != v + 3) return RedisReply.error("ERR wrong number of arguments for auction LOCK");
                token = args.get(v);
                long ttl = auctionTtl(args.get(v + 1));
                String listedScope = args.get(v + 2);
                if (!listedScope.equals("0") && !listedScope.equals("1")) return RedisReply.error("ERR invalid listed scope");
                RedisValue.HashVal item = hashOrNull(db, itemKey);
                String state = hashText(item, "state");
                if ("DELETED".equals(state)) return RedisReply.integer(-1);
                if (listedScope.equals("1") && ("SOLD".equals(state) || "REMOVED".equals(state))) return RedisReply.integer(-1);
                if ("LOCKED".equals(state) && value(db, lockKey) != null) return RedisReply.integer(0);
                if (value(db, lockKey) != null) return RedisReply.integer(0); // SET NX PX
                ensureMemoryForWrite();
                long expires = Math.addExact(System.currentTimeMillis(), ttl);
                String previous = state == null || "LOCKED".equals(state) ? "AVAILABLE" : state;
                // Token as raw bytes: Redis compares GET lockKey against ARGV token byte-for-byte.
                db.values.put(lockKey, new RedisValue.StringVal(command.bytes(v)));
                db.expiresAt.put(lockKey, expires);
                item = hashForWrite(db, itemKey);
                item.map.put("prev", previous);
                item.map.put("state", "LOCKED");
                item.map.put("lock", token);
                changed(dbi, command, log);
                return RedisReply.integer(1);
            }
            case UNLOCK -> {
                if (args.size() != v + 1) return RedisReply.error("ERR wrong number of arguments for auction UNLOCK");
                token = args.get(v);
                RedisValue.HashVal item = hashOrNull(db, itemKey);
                if (item == null || !token.equals(hashText(item, "lock"))) return RedisReply.integer(0);
                db.values.remove(lockKey);
                db.expiresAt.remove(lockKey);
                item.map.remove("lock");
                if ("LOCKED".equals(hashText(item, "state"))) {
                    String previous = hashText(item, "prev");
                    item.map.put("state", previous == null || "LOCKED".equals(previous) ? "AVAILABLE" : previous);
                }
                item.map.remove("prev");
                changed(dbi, command, log);
                return RedisReply.integer(1);
            }
            case RENEW -> {
                if (args.size() != v + 2) return RedisReply.error("ERR wrong number of arguments for auction RENEW");
                token = args.get(v);
                long ttl = auctionTtl(args.get(v + 1));
                RedisValue raw = value(db, lockKey);
                if (!(raw instanceof RedisValue.StringVal current) || !Arrays.equals(current.value, command.bytes(v))) return RedisReply.integer(0);
                RedisValue.HashVal item = hashOrNull(db, itemKey);
                if (item == null || !token.equals(hashText(item, "lock"))) return RedisReply.integer(0);
                db.expiresAt.put(lockKey, Math.addExact(System.currentTimeMillis(), ttl));
                changed(dbi, command, log);
                return RedisReply.integer(1);
            }
        }
        return RedisReply.error("ERR unsupported auction script");
    }

    private static long auctionTtl(String text) {
        try {
            long ms = Long.parseLong(text);
            if (ms <= 0 || ms > 86_400_000L) throw new NumberFormatException("out of bounds");
            return ms;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("invalid auction lock TTL (expected 1..86400000 ms)");
        }
    }

    private RedisReply evalCoinflipCreate(int dbi, Database db, Resp.Command command, List<String> a, int v, boolean log) throws IOException {
        if (a.size() != v + 9) throw new IllegalArgumentException("wrong number of arguments for RBST coinflip create");
        String indexKey = a.get(3), gameKey = a.get(4), playerKey = a.get(5);
        String creator = a.get(v), creatorName = a.get(v + 1), type = a.get(v + 2);
        String amountText = a.get(v + 3), balanceField = a.get(v + 4), timestamp = a.get(v + 5);
        String server = a.get(v + 6), requestId = a.get(v + 7);
        long ttlSeconds = parsePositiveLong(a.get(v + 8), "invalid expire time in 'eval' command");
        boolean mutated = false;

        RedisValue.HashVal index = hashOrNull(db, indexKey);
        String old = hashText(index, creator);
        if (old != null) {
            RedisValue.HashVal game = hashOrNull(db, gameKey);
            if (game != null && "OPEN".equals(hashText(game, "state"))) return RedisReply.array(List.of("EXISTS"));
            index.map.remove(creator);
            mutated = true;
        }

        double amount = parseFiniteDouble(amountText, 0D);
        if (amount <= 0D) return evalResultAfterPossibleMutation(dbi, command, log, mutated, "INVALID");
        RedisValue.HashVal player = hashOrNull(db, playerKey);
        double balance = hashDouble(player, balanceField, 0D);
        if (balance < amount) return evalResultAfterPossibleMutation(dbi, command, log, mutated, "FUNDS");

        ensureMemoryForWrite();
        player = hashForWrite(db, playerKey);
        player.map.put(balanceField, redisDouble(balance - amount));
        player.map.put("updated-at", timestamp);
        player.map.put("ts." + balanceField, timestamp);
        player.map.put("coinflip-balance-mutated-at", timestamp);

        RedisValue.HashVal game = hashForWrite(db, gameKey);
        game.map.put("state", "OPEN");
        game.map.put("creator", creator);
        game.map.put("creator-name", creatorName);
        game.map.put("type", type);
        game.map.put("amount", amountText);
        game.map.put("created-at", timestamp);
        game.map.put("created-server", server);
        game.map.put("request-id", requestId);
        db.expiresAt.put(gameKey, System.currentTimeMillis() + ttlSeconds * 1000L);

        index = hashForWrite(db, indexKey);
        index.map.put(creator, timestamp);
        changed(dbi, command, log);
        return RedisReply.array(List.of("SUCCESS"));
    }

    private RedisReply evalCoinflipCancel(int dbi, Database db, Resp.Command command, List<String> a, int v, boolean log) throws IOException {
        if (a.size() != v + 4) throw new IllegalArgumentException("wrong number of arguments for RBST coinflip cancel");
        String indexKey = a.get(3), gameKey = a.get(4), playerKey = a.get(5);
        String creator = a.get(v), defaultBalanceField = a.get(v + 1), timestamp = a.get(v + 2), server = a.get(v + 3);
        RedisValue.HashVal game = hashOrNull(db, gameKey);
        if (game == null) return RedisReply.array(List.of("MISSING"));
        if (!"OPEN".equals(hashText(game, "state"))) return RedisReply.array(List.of("CLOSED"));
        if (!creator.equals(hashText(game, "creator"))) return RedisReply.array(List.of("DENIED"));
        String type = hashText(game, "type");
        String amountText = hashText(game, "amount");
        String creatorName = firstNonNull(hashText(game, "creator-name"), "Unknown");
        double amount = parseFiniteDouble(amountText, Double.NaN);
        if (!Double.isFinite(amount) || amount <= 0D) return RedisReply.array(List.of("INVALID"));
        String balanceField = "Gold".equals(type) ? "gold" : defaultBalanceField;

        ensureMemoryForWrite();
        RedisValue.HashVal player = hashForWrite(db, playerKey);
        player.map.put(balanceField, redisDouble(hashDouble(player, balanceField, 0D) + amount));
        player.map.put("updated-at", timestamp);
        player.map.put("ts." + balanceField, timestamp);
        player.map.put("coinflip-balance-mutated-at", timestamp);
        game.map.put("state", "CANCELLED");
        game.map.put("settled-at", timestamp);
        game.map.put("settled-server", server);
        db.expiresAt.put(gameKey, System.currentTimeMillis() + 3_600_000L);
        RedisValue.HashVal index = hashOrNull(db, indexKey);
        if (index != null) index.map.remove(creator);
        changed(dbi, command, log);
        return RedisReply.array(List.of("SUCCESS", firstNonNull(type, ""), firstNonNull(amountText, ""), creatorName));
    }

    private RedisReply evalCoinflipJoin(int dbi, Database db, Resp.Command command, List<String> a, int v, boolean log) throws IOException {
        if (a.size() != v + 8) throw new IllegalArgumentException("wrong number of arguments for RBST coinflip join");
        String indexKey = a.get(3), gameKey = a.get(4), creatorPlayerKey = a.get(5), joinerPlayerKey = a.get(6);
        String creator = a.get(v), joiner = a.get(v + 1), winner = a.get(v + 2), joinerName = a.get(v + 3);
        String defaultBalanceField = a.get(v + 4), timestamp = a.get(v + 5), server = a.get(v + 6), requestId = a.get(v + 7);
        RedisValue.HashVal game = hashOrNull(db, gameKey);
        if (game == null) return RedisReply.array(List.of("MISSING"));
        if (!"OPEN".equals(hashText(game, "state"))) return RedisReply.array(List.of("CLOSED"));
        if (!creator.equals(hashText(game, "creator"))) return RedisReply.array(List.of("MISSING"));
        if (creator.equals(joiner)) return RedisReply.array(List.of("SELF"));
        String type = hashText(game, "type");
        String amountText = hashText(game, "amount");
        String creatorName = firstNonNull(hashText(game, "creator-name"), "Unknown");
        double amount = parseFiniteDouble(amountText, Double.NaN);
        if (!Double.isFinite(amount) || amount <= 0D) return RedisReply.array(List.of("INVALID"));
        String balanceField = "Gold".equals(type) ? "gold" : defaultBalanceField;
        RedisValue.HashVal joinerPlayer = hashOrNull(db, joinerPlayerKey);
        double joinerBalance = hashDouble(joinerPlayer, balanceField, 0D);
        if (joinerBalance < amount) return RedisReply.array(List.of("FUNDS"));

        ensureMemoryForWrite();
        RedisValue.HashVal creatorPlayer = hashForWrite(db, creatorPlayerKey);
        joinerPlayer = hashForWrite(db, joinerPlayerKey);
        joinerPlayer.map.put(balanceField, redisDouble(joinerBalance - amount));
        double pot = amount * 2D;
        if (winner.equals(creator)) {
            creatorPlayer.map.put(balanceField, redisDouble(hashDouble(creatorPlayer, balanceField, 0D) + pot));
            creatorPlayer.map.put("coinflip-wins", redisDouble(hashDouble(creatorPlayer, "coinflip-wins", 0D) + 1D));
            joinerPlayer.map.put("coinflip-losses", redisDouble(hashDouble(joinerPlayer, "coinflip-losses", 0D) + 1D));
        } else {
            joinerPlayer.map.put(balanceField, redisDouble(hashDouble(joinerPlayer, balanceField, 0D) + pot));
            joinerPlayer.map.put("coinflip-wins", redisDouble(hashDouble(joinerPlayer, "coinflip-wins", 0D) + 1D));
            creatorPlayer.map.put("coinflip-losses", redisDouble(hashDouble(creatorPlayer, "coinflip-losses", 0D) + 1D));
        }
        stampCoinflipPlayer(creatorPlayer, balanceField, timestamp);
        stampCoinflipPlayer(joinerPlayer, balanceField, timestamp);
        game.map.put("state", "SETTLED");
        game.map.put("joiner", joiner);
        game.map.put("joiner-name", joinerName);
        game.map.put("winner", winner);
        game.map.put("settled-at", timestamp);
        game.map.put("settled-server", server);
        game.map.put("settle-request-id", requestId);
        db.expiresAt.put(gameKey, System.currentTimeMillis() + 3_600_000L);
        RedisValue.HashVal index = hashOrNull(db, indexKey);
        if (index != null) index.map.remove(creator);
        changed(dbi, command, log);
        return RedisReply.array(List.of("SUCCESS", firstNonNull(type, ""), firstNonNull(amountText, ""), creatorName));
    }

    private RedisReply evalResultAfterPossibleMutation(int dbi, Resp.Command command, boolean log, boolean mutated, String status) throws IOException {
        if (mutated) changed(dbi, command, log);
        return RedisReply.array(List.of(status));
    }

    private RedisValue.HashVal hashOrNull(Database db, String key) {
        RedisValue value = value(db, key);
        if (value == null) return null;
        if (value instanceof RedisValue.HashVal hash) return hash;
        throw new WrongTypeException();
    }

    private static String hashText(RedisValue.HashVal hash, String field) {
        return hash == null ? null : coerceText(hash.map.get(field));
    }

    private static double hashDouble(RedisValue.HashVal hash, String field, double fallback) {
        String value = hashText(hash, field);
        if (value == null || value.isBlank()) return fallback;
        try {
            double parsed = Double.parseDouble(value);
            if (!Double.isFinite(parsed)) throw new NumberFormatException("non-finite");
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("hash value is not a float");
        }
    }

    private static double parseFiniteDouble(String value, double fallback) {
        if (value == null || value.isBlank()) return fallback;
        try {
            double parsed = Double.parseDouble(value);
            return Double.isFinite(parsed) ? parsed : fallback;
        } catch (NumberFormatException e) {
            return fallback;
        }
    }

    private static long parsePositiveLong(String value, String error) {
        try {
            long parsed = Long.parseLong(value);
            if (parsed <= 0) throw new NumberFormatException("not positive");
            return parsed;
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(error);
        }
    }

    private static String redisDouble(double value) {
        if (!Double.isFinite(value)) throw new IllegalArgumentException("increment would produce NaN or Infinity");
        if (value == 0D) return "0";
        long whole = (long) value;
        return value == whole ? Long.toString(whole) : Double.toString(value);
    }

    private static String firstNonNull(String value, String fallback) {
        return value == null ? fallback : value;
    }

    private static void stampCoinflipPlayer(RedisValue.HashVal player, String balanceField, String timestamp) {
        player.map.put("updated-at", timestamp);
        player.map.put("ts." + balanceField, timestamp);
        player.map.put("ts.coinflip-wins", timestamp);
        player.map.put("ts.coinflip-losses", timestamp);
        player.map.put("coinflip-balance-mutated-at", timestamp);
    }

    private Database db(int i) {
        if (i < 0 || i >= dbs.size()) throw new IllegalArgumentException("DB index is out of range");
        return dbs.get(i);
    }

    private boolean expired(Database db, String key) {
        Long at = db.expiresAt.get(key);
        if (at == null) return false;
        if (at > System.currentTimeMillis()) return false;
        db.values.remove(key);
        db.expiresAt.remove(key);
        return true;
    }

    private void expireAll() {
        for (Database db : dbs) for (String key : new ArrayList<>(db.expiresAt.keySet())) expired(db, key);
    }

    private RedisValue value(Database db, String key) {
        expired(db, key);
        return db.values.get(key);
    }

    private long dbSize(Database db) {
        for (String k : new ArrayList<>(db.expiresAt.keySet())) expired(db, k);
        return db.values.size();
    }

    private RedisReply get(Database db, List<String> a) {
        arity(a, 2);
        RedisValue v = value(db, a.get(1));
        if (v == null) return RedisReply.bulkBytes(null);
        if (!(v instanceof RedisValue.StringVal s)) throw new WrongTypeException();
        return RedisReply.bulkBytes(s.value);
    }

    private RedisReply set(int dbi, Database db, Resp.Command command, boolean log) throws IOException {
        List<String> a = command.strings();
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'set'");
        boolean nx = false, xx = false, keepTtl = false;
        Long expireAt = null;
        for (int i = 3; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            switch (opt) {
                case "NX" -> nx = true;
                case "XX" -> xx = true;
                case "KEEPTTL" -> keepTtl = true;
                case "EX" -> { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); expireAt = System.currentTimeMillis() + Long.parseLong(a.get(i)) * 1000L; }
                case "PX" -> { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); expireAt = System.currentTimeMillis() + Long.parseLong(a.get(i)); }
                case "EXAT" -> { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); expireAt = Long.parseLong(a.get(i)) * 1000L; }
                case "PXAT" -> { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); expireAt = Long.parseLong(a.get(i)); }
                default -> throw new IllegalArgumentException("syntax error");
            }
        }
        boolean exists = value(db, a.get(1)) != null;
        if ((nx && exists) || (xx && !exists)) return RedisReply.bulkBytes(null);
        ensureMemoryForWrite();
        String key = a.get(1);
        RedisValue oldValue = value(db, key);
        byte[] oldBytes = oldValue instanceof RedisValue.StringVal s ? Arrays.copyOf(s.value, s.value.length) : null;
        Long oldTtl = db.expiresAt.get(key);
        Long newTtl = expireAt != null ? expireAt : keepTtl ? oldTtl : null;
        boolean dataChanged = !(oldValue instanceof RedisValue.StringVal)
                || !Arrays.equals(oldBytes, command.bytes(2))
                || !Objects.equals(oldTtl, newTtl);
        // Persist the accepted SET effect, not its NX/XX condition or relative TTL.
        // Otherwise a replay can resurrect an expired ClanTop lock or skip an accepted write.
        if (!config.aofSkipNoopWrites || dataChanged) {
            ArrayList<Resp.Arg> accepted = new ArrayList<>(List.of(command.arg(0), command.arg(1), command.arg(2)));
            if (newTtl != null) {
                accepted.add(new Resp.Arg("PXAT".getBytes(StandardCharsets.US_ASCII)));
                accepted.add(new Resp.Arg(Long.toString(newTtl).getBytes(StandardCharsets.US_ASCII)));
            }
            changed(dbi, new Resp.Command(accepted), log);
        }
        db.values.put(key, new RedisValue.StringVal(command.bytes(2)));
        if (newTtl == null) db.expiresAt.remove(key); else db.expiresAt.put(key,newTtl);
        return RedisReply.simple("OK");
    }

    private RedisReply setex(int dbi, Database db, Resp.Command command, boolean ms, boolean log) throws IOException {
        List<String> a = command.strings();
        arity(a, 4);
        ensureMemoryForWrite();
        db.values.put(a.get(1), new RedisValue.StringVal(command.bytes(3)));
        db.expiresAt.put(a.get(1), System.currentTimeMillis() + Long.parseLong(a.get(2)) * (ms ? 1L : 1000L));
        changed(dbi, command, log);
        return RedisReply.simple("OK");
    }

    private RedisReply setnx(int dbi, Database db, Resp.Command command, boolean log) throws IOException {
        List<String> a = command.strings();
        arity(a, 3);
        if (value(db, a.get(1)) != null) return RedisReply.integer(0);
        ensureMemoryForWrite();
        db.values.put(a.get(1), new RedisValue.StringVal(command.bytes(2)));
        db.expiresAt.remove(a.get(1));
        changed(dbi, command, log);
        return RedisReply.integer(1);
    }

    private RedisReply mget(Database db, List<String> a) {
        if (a.size() < 2) throw new IllegalArgumentException("wrong number of arguments for 'mget'");
        ArrayList<byte[]> out = new ArrayList<>();
        for (int i = 1; i < a.size(); i++) {
            RedisValue v = value(db, a.get(i));
            if (v == null) out.add(null);
            else if (v instanceof RedisValue.StringVal s) out.add(s.value);
            else throw new WrongTypeException();
        }
        return RedisReply.raw(Resp.bulkArrayBytes(out));
    }

    private RedisReply mset(int dbi, Database db, Resp.Command command, boolean nx, boolean log) throws IOException {
        List<String> a = command.strings();
        if (a.size() < 3 || a.size() % 2 == 0) throw new IllegalArgumentException("wrong number of arguments for '" + a.get(0).toLowerCase(Locale.ROOT) + "'");
        if (nx) for (int i = 1; i < a.size(); i += 2) if (value(db, a.get(i)) != null) return RedisReply.integer(0);
        ensureMemoryForWrite();
        for (int i = 1; i < a.size(); i += 2) {
            db.values.put(a.get(i), new RedisValue.StringVal(command.bytes(i + 1)));
            db.expiresAt.remove(a.get(i));
        }
        changed(dbi, command, log);
        return nx ? RedisReply.integer(1) : RedisReply.simple("OK");
    }

    private RedisReply getset(int dbi, Database db, Resp.Command command, boolean log) throws IOException {
        List<String> a = command.strings();
        arity(a, 3);
        RedisReply old = get(db, List.of("GET", a.get(1)));
        ensureMemoryForWrite();
        db.values.put(a.get(1), new RedisValue.StringVal(command.bytes(2)));
        db.expiresAt.remove(a.get(1));
        changed(dbi, command, log);
        return old;
    }

    private RedisReply getdel(int dbi, Database db, List<String> a, boolean log) throws IOException {
        arity(a, 2);
        RedisReply old = get(db, List.of("GET", a.get(1)));
        if (db.values.remove(a.get(1)) != null) { db.expiresAt.remove(a.get(1)); changed(dbi, a, log); }
        return old;
    }

    private RedisReply getex(int dbi, Database db, List<String> a, boolean log) throws IOException {
        if (a.size() < 2) throw new IllegalArgumentException("wrong number of arguments for 'getex'");
        RedisReply old = get(db, List.of("GET", a.get(1)));
        if (old.bytes().length <= 5) return old;
        if (a.size() == 2) return old;
        Long expireAt = null;
        boolean persist = false;
        for (int i = 2; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            switch (opt) {
                case "PERSIST" -> persist = true;
                case "EX" -> { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); expireAt = System.currentTimeMillis() + Long.parseLong(a.get(i)) * 1000L; }
                case "PX" -> { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); expireAt = System.currentTimeMillis() + Long.parseLong(a.get(i)); }
                case "EXAT" -> { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); expireAt = Long.parseLong(a.get(i)) * 1000L; }
                case "PXAT" -> { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); expireAt = Long.parseLong(a.get(i)); }
                default -> throw new IllegalArgumentException("syntax error");
            }
        }
        if (persist) db.expiresAt.remove(a.get(1)); else if (expireAt != null) db.expiresAt.put(a.get(1), expireAt);
        changed(dbi, a, log);
        return old;
    }

    private RedisReply strlen(Database db, List<String> a) {
        arity(a, 2);
        RedisValue v = value(db, a.get(1));
        if (v == null) return RedisReply.integer(0);
        if (!(v instanceof RedisValue.StringVal s)) throw new WrongTypeException();
        return RedisReply.integer(s.value.length);
    }

    private RedisReply append(int dbi, Database db, Resp.Command command, boolean log) throws IOException {
        List<String> a = command.strings();
        arity(a, 3);
        ensureMemoryForWrite();
        RedisValue v = value(db, a.get(1));
        RedisValue.StringVal s;
        if (v == null) { s = new RedisValue.StringVal(new byte[0]); db.values.put(a.get(1), s); }
        else if (v instanceof RedisValue.StringVal sv) s = sv;
        else throw new WrongTypeException();
        byte[] add = command.bytes(2);
        byte[] combined = Arrays.copyOf(s.value, s.value.length + add.length);
        System.arraycopy(add, 0, combined, s.value.length, add.length);
        s.value = combined;
        changed(dbi, command, log);
        return RedisReply.integer(s.value.length);
    }

    private RedisReply incrBy(int dbi, Database db, List<String> a, Integer implicit, boolean log) throws IOException {
        long delta;
        if (implicit != null) { arity(a, 2); delta = implicit; }
        else { arity(a, 3); delta = Long.parseLong(a.get(2)); }
        long current = 0;
        RedisValue v = value(db, a.get(1));
        if (v instanceof RedisValue.StringVal s) current = Long.parseLong(bytesToText(s.value));
        else if (v != null) throw new WrongTypeException();
        long next = current + delta;
        db.values.put(a.get(1), new RedisValue.StringVal(textBytes(Long.toString(next))));
        changed(dbi, a, log);
        return RedisReply.integer(next);
    }

    private RedisReply decrBy(int dbi, Database db, List<String> a, boolean log) throws IOException {
        arity(a, 3);
        ArrayList<String> cmd = new ArrayList<>(a); cmd.set(2, Long.toString(-Long.parseLong(a.get(2))));
        return incrBy(dbi, db, cmd, null, log);
    }

    private RedisReply incrByFloat(int dbi, Database db, List<String> a, boolean log) throws IOException {
        arity(a, 3);
        double current = 0;
        RedisValue v = value(db, a.get(1));
        if (v instanceof RedisValue.StringVal s) current = Double.parseDouble(bytesToText(s.value));
        else if (v != null) throw new WrongTypeException();
        double next = current + Double.parseDouble(a.get(2));
        String out = Double.toString(next);
        db.values.put(a.get(1), new RedisValue.StringVal(textBytes(out)));
        changed(dbi, a, log);
        return RedisReply.bulk(out);
    }

    private RedisReply del(int dbi, Database db, List<String> a, boolean log) throws IOException {
        if (a.size() < 2) throw new IllegalArgumentException("wrong number of arguments for 'del'");
        long n = 0;
        for (int i = 1; i < a.size(); i++) {
            expired(db, a.get(i));
            if (db.values.remove(a.get(i)) != null) n++;
            db.expiresAt.remove(a.get(i));
        }
        if (n > 0) changed(dbi, a, log);
        return RedisReply.integer(n);
    }

    private RedisReply exists(Database db, List<String> a) {
        if (a.size() < 2) throw new IllegalArgumentException("wrong number of arguments for 'exists'");
        long n = 0;
        for (int i = 1; i < a.size(); i++) if (value(db, a.get(i)) != null) n++;
        return RedisReply.integer(n);
    }

    private RedisReply expire(int dbi, Database db, List<String> a, boolean ms, boolean at, boolean log) throws IOException {
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for '" + a.get(0).toLowerCase(Locale.ROOT) + "'");
        if (value(db, a.get(1)) == null) return RedisReply.integer(0);
        boolean nx=false, xx=false, gt=false, lt=false;
        for (int i = 3; i < a.size(); i++) {
            switch (a.get(i).toUpperCase(Locale.ROOT)) { case "NX" -> nx=true; case "XX" -> xx=true; case "GT" -> gt=true; case "LT" -> lt=true; default -> throw new IllegalArgumentException("syntax error"); }
        }
        Long old = db.expiresAt.get(a.get(1));
        long newAt = at ? Long.parseLong(a.get(2)) * (ms ? 1L : 1000L) : System.currentTimeMillis() + Long.parseLong(a.get(2)) * (ms ? 1L : 1000L);
        if (nx && old != null) return RedisReply.integer(0);
        if (xx && old == null) return RedisReply.integer(0);
        if (gt && old != null && newAt <= old) return RedisReply.integer(0);
        if (lt && old != null && newAt >= old) return RedisReply.integer(0);
        db.expiresAt.put(a.get(1), newAt);
        changed(dbi, a, log);
        return RedisReply.integer(1);
    }

    private RedisReply ttl(Database db, List<String> a, boolean ms) {
        arity(a, 2);
        if (value(db, a.get(1)) == null) return RedisReply.integer(-2);
        Long at = db.expiresAt.get(a.get(1));
        if (at == null) return RedisReply.integer(-1);
        long left = Math.max(0, at - System.currentTimeMillis());
        return RedisReply.integer(ms ? left : (left + 999) / 1000);
    }

    private RedisReply persist(int dbi, Database db, List<String> a, boolean log) throws IOException {
        arity(a, 2);
        if (db.expiresAt.remove(a.get(1)) != null) { changed(dbi, a, log); return RedisReply.integer(1); }
        return RedisReply.integer(0);
    }

    private RedisReply type(Database db, List<String> a) {
        arity(a, 2);
        RedisValue v = value(db, a.get(1));
        return RedisReply.simple(v == null ? "none" : v.type());
    }

    private RedisReply keys(Database db, List<String> a) {
        arity(a, 2);
        String regex = globToRegex(a.get(1));
        ArrayList<String> keys = new ArrayList<>();
        for (String k : db.values.keySet()) if (!expired(db, k) && k.matches(regex)) keys.add(k);
        keys.sort(String::compareTo);
        return RedisReply.array(keys);
    }

    private RedisReply scan(Database db, List<String> a, String fixedType) {
        if (a.size() < 2) throw new IllegalArgumentException("wrong number of arguments for 'scan'");
        int cursor = Integer.parseInt(a.get(1));
        String pattern = "*";
        int count = 100;
        String type = fixedType;
        for (int i = 2; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            if (opt.equals("MATCH")) { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); pattern = a.get(i); }
            else if (opt.equals("COUNT")) { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); count = Math.max(1, Integer.parseInt(a.get(i))); }
            else if (opt.equals("TYPE")) { if (++i >= a.size()) throw new IllegalArgumentException("syntax error"); type = a.get(i).toLowerCase(Locale.ROOT); }
            else throw new IllegalArgumentException("syntax error");
        }
        String regex = globToRegex(pattern);
        ArrayList<String> all = new ArrayList<>();
        for (String k : db.values.keySet()) {
            RedisValue v = value(db, k);
            if (v == null || !k.matches(regex)) continue;
            if (type != null && !type.equals(v.type())) continue;
            all.add(k);
        }
        all.sort(String::compareTo);
        return scanArray(cursor, count, all);
    }

    private RedisReply hscan(Database db, List<String> a) {
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'hscan'");
        RedisValue v = value(db, a.get(1));
        if (v == null) return RedisReply.raw(Resp.scanResult("0", List.of()));
        if (!(v instanceof RedisValue.HashVal h)) throw new WrongTypeException();
        int cursor = Integer.parseInt(a.get(2));
        String pattern = "*"; int count = 100;
        for (int i = 3; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            if (opt.equals("MATCH")) pattern = a.get(++i);
            else if (opt.equals("COUNT")) count = Math.max(1, Integer.parseInt(a.get(++i)));
            else throw new IllegalArgumentException("syntax error");
        }
        String regex = globToRegex(pattern);
        ArrayList<String> all = new ArrayList<>();
        h.map.forEach((k, val) -> { if (k.matches(regex)) { all.add(k); all.add(val); } });
        return scanFlat(cursor, count * 2, all);
    }

    private RedisReply sscan(Database db, List<String> a) {
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'sscan'");
        RedisValue v = value(db, a.get(1));
        if (v == null) return RedisReply.raw(Resp.scanResult("0", List.of()));
        if (!(v instanceof RedisValue.SetVal s)) throw new WrongTypeException();
        return memberScan(a, new ArrayList<>(s.set));
    }

    private RedisReply zscan(Database db, List<String> a) {
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'zscan'");
        RedisValue v = value(db, a.get(1));
        if (v == null) return RedisReply.raw(Resp.scanResult("0", List.of()));
        if (!(v instanceof RedisValue.ZSetVal z)) throw new WrongTypeException();
        int cursor = Integer.parseInt(a.get(2));
        String pattern = "*"; int count = 100;
        for (int i = 3; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            if (opt.equals("MATCH")) pattern = a.get(++i);
            else if (opt.equals("COUNT")) count = Math.max(1, Integer.parseInt(a.get(++i)));
            else throw new IllegalArgumentException("syntax error");
        }
        String regex = globToRegex(pattern);
        ArrayList<String> all = new ArrayList<>();
        z.map.forEach((k, val) -> { if (k.matches(regex)) { all.add(k); all.add(Double.toString(val)); } });
        return scanFlat(cursor, count * 2, all);
    }

    private RedisReply memberScan(List<String> a, ArrayList<String> values) {
        int cursor = Integer.parseInt(a.get(2));
        String pattern = "*"; int count = 100;
        for (int i = 3; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            if (opt.equals("MATCH")) pattern = a.get(++i);
            else if (opt.equals("COUNT")) count = Math.max(1, Integer.parseInt(a.get(++i)));
            else throw new IllegalArgumentException("syntax error");
        }
        String regex = globToRegex(pattern);
        values.removeIf(x -> !x.matches(regex));
        values.sort(String::compareTo);
        return scanArray(cursor, count, values);
    }

    private RedisReply scanArray(int cursor, int count, List<String> all) {
        if (cursor < 0) cursor = 0;
        if (cursor >= all.size()) return RedisReply.raw(Resp.scanResult("0", List.of()));
        int end = Math.min(all.size(), cursor + count);
        String nextCursor = end >= all.size() ? "0" : Integer.toString(end);
        return RedisReply.raw(Resp.scanResult(nextCursor, new ArrayList<>(all.subList(cursor, end))));
    }

    private RedisReply scanFlat(int cursor, int count, List<String> all) {
        return scanArray(cursor, Math.max(2, count), all);
    }

    private RedisReply randomKey(Database db, List<String> a) {
        arity(a, 1);
        ArrayList<String> keys = new ArrayList<>();
        for (String k : db.values.keySet()) if (!expired(db, k)) keys.add(k);
        if (keys.isEmpty()) return RedisReply.bulk(null);
        return RedisReply.bulk(keys.get(ThreadLocalRandom.current().nextInt(keys.size())));
    }

    private RedisReply rename(int dbi, Database db, List<String> a, boolean nx, boolean log) throws IOException {
        arity(a, 3);
        RedisValue v = value(db, a.get(1));
        if (v == null) throw new IllegalArgumentException("no such key");
        if (nx && value(db, a.get(2)) != null) return RedisReply.integer(0);
        db.values.put(a.get(2), v);
        db.values.remove(a.get(1));
        Long exp = db.expiresAt.remove(a.get(1));
        if (exp != null) db.expiresAt.put(a.get(2), exp); else db.expiresAt.remove(a.get(2));
        changed(dbi, a, log);
        return nx ? RedisReply.integer(1) : RedisReply.simple("OK");
    }

    private RedisReply copy(int dbi, Database db, List<String> a, boolean log) throws IOException {
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'copy'");
        int destDb = dbi; boolean replace = false;
        for (int i = 3; i < a.size(); i++) {
            String opt = a.get(i).toUpperCase(Locale.ROOT);
            if (opt.equals("REPLACE")) replace = true;
            else if (opt.equals("DB")) destDb = Integer.parseInt(a.get(++i));
            else throw new IllegalArgumentException("syntax error");
        }
        RedisValue v = value(db, a.get(1));
        if (v == null) return RedisReply.integer(0);
        Database dest = db(destDb);
        if (!replace && value(dest, a.get(2)) != null) return RedisReply.integer(0);
        dest.values.put(a.get(2), v.copy());
        Long exp = db.expiresAt.get(a.get(1));
        if (exp != null) dest.expiresAt.put(a.get(2), exp); else dest.expiresAt.remove(a.get(2));
        changed(destDb, List.of("COPY", a.get(1), a.get(2)), log);
        return RedisReply.integer(1);
    }

    private RedisReply touch(Database db, List<String> a) {
        if (a.size() < 2) throw new IllegalArgumentException("wrong number of arguments for 'touch'");
        long n = 0; for (int i = 1; i < a.size(); i++) if (value(db, a.get(i)) != null) n++;
        return RedisReply.integer(n);
    }

    private RedisReply flushDb(int dbi, Database db, boolean log) throws IOException {
        db.values.clear(); db.expiresAt.clear();
        changed(dbi, List.of("FLUSHDB"), log);
        return RedisReply.simple("OK");
    }

    private RedisReply flushAll(boolean log) throws IOException {
        for (Database db : dbs) { db.values.clear(); db.expiresAt.clear(); }
        changed(0, List.of("FLUSHALL"), log);
        return RedisReply.simple("OK");
    }

    private RedisReply hset(int dbi, Database db, List<String> a, boolean log) throws IOException {
        if (a.size() < 4 || a.size() % 2 != 0) throw new IllegalArgumentException("wrong number of arguments for 'hset'");
        ensureMemoryForWrite();
        RedisValue.HashVal h = hashForWrite(db, a.get(1));
        long added = 0;
        boolean changedAny = false;
        for (int i = 2; i < a.size(); i += 2) {
            String old = coerceText(h.map.put(a.get(i), a.get(i + 1)));
            if (old == null) added++;
            if (!Objects.equals(old, a.get(i + 1))) changedAny = true;
        }
        if (!config.aofSkipNoopWrites || changedAny) changed(dbi, a, log);
        return RedisReply.integer(added);
    }

    private RedisReply hsetnx(int dbi, Database db, List<String> a, boolean log) throws IOException {
        arity(a, 4);
        ensureMemoryForWrite();
        RedisValue.HashVal h = hashForWrite(db, a.get(1));
        if (h.map.containsKey(a.get(2))) return RedisReply.integer(0);
        h.map.put(a.get(2), a.get(3));
        changed(dbi, a, log);
        return RedisReply.integer(1);
    }

    private RedisValue.HashVal hashForWrite(Database db, String key) {
        RedisValue v = value(db, key);
        if (v == null) { RedisValue.HashVal h = new RedisValue.HashVal(); db.values.put(key, h); return h; }
        if (v instanceof RedisValue.HashVal h) return h;
        throw new WrongTypeException();
    }

    private RedisReply hget(Database db, List<String> a) {
        arity(a, 3);
        RedisValue v = value(db, a.get(1));
        if (v == null) return RedisReply.bulk(null);
        if (!(v instanceof RedisValue.HashVal h)) throw new WrongTypeException();
        return RedisReply.bulk(coerceText(h.map.get(a.get(2))));
    }

    private RedisReply hgetAll(Database db, List<String> a) {
        arity(a, 2);
        RedisValue v = value(db, a.get(1));
        if (v == null) return RedisReply.array(List.of());
        if (!(v instanceof RedisValue.HashVal h)) throw new WrongTypeException();
        ArrayList<String> out = new ArrayList<>(h.map.size() * 2);
        for (Object rawEntry : h.map.entrySet()) {
            if (!(rawEntry instanceof Map.Entry<?, ?> he)) continue;
            String field = coerceText(he.getKey());
            String value = coerceText(he.getValue());
            if (field != null) { out.add(field); out.add(value == null ? "" : value); }
        }
        return RedisReply.array(out);
    }

    private RedisReply hmget(Database db, List<String> a) {
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'hmget'");
        RedisValue v = value(db, a.get(1));
        ArrayList<String> out = new ArrayList<>();
        for (int i = 2; i < a.size(); i++) out.add(v instanceof RedisValue.HashVal h ? coerceText(h.map.get(a.get(i))) : null);
        return RedisReply.array(out);
    }

    private RedisReply hmset(int dbi, Database db, List<String> a, boolean log) throws IOException {
        hset(dbi, db, a, log);
        return RedisReply.simple("OK");
    }

    private RedisReply hdel(int dbi, Database db, List<String> a, boolean log) throws IOException {
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'hdel'");
        RedisValue v = value(db, a.get(1));
        if (v == null) return RedisReply.integer(0);
        if (!(v instanceof RedisValue.HashVal h)) throw new WrongTypeException();
        long n = 0;
        for (int i = 2; i < a.size(); i++) if (h.map.remove(a.get(i)) != null) n++;
        if (n > 0) changed(dbi, a, log);
        return RedisReply.integer(n);
    }

    private RedisReply hexists(Database db, List<String> a) { arity(a, 3); RedisValue v = value(db, a.get(1)); return RedisReply.integer(v instanceof RedisValue.HashVal h && h.map.containsKey(a.get(2)) ? 1 : 0); }
    private RedisReply hlen(Database db, List<String> a) { arity(a, 2); RedisValue v = value(db, a.get(1)); return RedisReply.integer(v instanceof RedisValue.HashVal h ? h.map.size() : 0); }
    private RedisReply hkeys(Database db, List<String> a) { arity(a, 2); RedisValue v = value(db, a.get(1)); if (v == null) return RedisReply.array(List.of()); if (!(v instanceof RedisValue.HashVal h)) throw new WrongTypeException(); return RedisReply.array(new ArrayList<>(h.map.keySet())); }
    private RedisReply hvals(Database db, List<String> a) { arity(a, 2); RedisValue v = value(db, a.get(1)); if (v == null) return RedisReply.array(List.of()); if (!(v instanceof RedisValue.HashVal h)) throw new WrongTypeException(); ArrayList<String> out = new ArrayList<>(); for (Object raw : h.map.values()) out.add(coerceText(raw)); return RedisReply.array(out); }
    private RedisReply hstrlen(Database db, List<String> a) { arity(a, 3); RedisValue v = value(db, a.get(1)); if (!(v instanceof RedisValue.HashVal h)) return RedisReply.integer(0); String s = coerceText(h.map.get(a.get(2))); return RedisReply.integer(s == null ? 0 : s.length()); }

    private RedisReply hincrBy(int dbi, Database db, List<String> a, boolean floating, boolean log) throws IOException {
        arity(a, 4);
        RedisValue.HashVal h = hashForWrite(db, a.get(1));
        if (floating) {
            double cur = h.map.containsKey(a.get(2)) ? Double.parseDouble(coerceText(h.map.get(a.get(2)))) : 0.0;
            double increment = Double.parseDouble(a.get(3));
            double value = cur + increment;
            if (!Double.isFinite(cur) || !Double.isFinite(increment) || !Double.isFinite(value)) {
                throw new IllegalArgumentException("increment would produce NaN or Infinity");
            }
            String next = Double.toString(value);
            h.map.put(a.get(2), next); changed(dbi, a, log); return RedisReply.bulk(next);
        }
        long cur = h.map.containsKey(a.get(2)) ? Long.parseLong(coerceText(h.map.get(a.get(2)))) : 0L;
        long next = cur + Long.parseLong(a.get(3));
        h.map.put(a.get(2), Long.toString(next)); changed(dbi, a, log); return RedisReply.integer(next);
    }

    /**
     * Runs a non-persistent compatibility probe for the exact Redis data structures used by
     * RBSTRegionSync's Season Velenor bounty/community state. The generated keys are unique,
     * AOF logging is disabled for the probe, and cleanup runs even when a check fails.
     */
    public synchronized VelenorCompatibilityReport verifyVelenorCompatibility() {
        if (!ready) {
            return new VelenorCompatibilityReport(false, 1, 0, List.of("datastore is not ready: " + loadStatus));
        }

        String prefix = "__rbst_velenor_probe__:" + UUID.randomUUID();
        String bountyState = prefix + ":bounty:state";
        String bountyStats = prefix + ":bounty:stats";
        String contribution = prefix + ":bounty:contrib:target";
        String contributionTargets = prefix + ":bounty:contrib-targets";
        String claimCooldown = prefix + ":bounty:claim-cooldown";
        String uniqueCooldown = prefix + ":bounty:unique-cooldown";
        String community = prefix + ":community";
        String target = "00000000-0000-0000-0000-000000000001";
        String poster = "00000000-0000-0000-0000-000000000002";
        ArrayList<String> failures = new ArrayList<>();
        int[] counts = new int[] {0, 0};

        try {
            probeOk(counts, failures, "HSET bounty state", execute(0, List.of("HSET", bountyState, target, "25000,50000,3,Test_Player"), false));
            probeBulkEquals(counts, failures, "HGET bounty state", execute(0, List.of("HGET", bountyState, target), false), "25000,50000,3,Test_Player");
            probeOk(counts, failures, "HGETALL bounty state", execute(0, List.of("HGETALL", bountyState), false));

            probeOk(counts, failures, "HSET hunter stats", execute(0, List.of("HSET", bountyStats, target, "2,75000,1,50000,25000"), false));
            probeBulkEquals(counts, failures, "HGET hunter stats", execute(0, List.of("HGET", bountyStats, target), false), "2,75000,1,50000,25000");

            probeBulkNumber(counts, failures, "HINCRBYFLOAT contribution +25000", execute(0, List.of("HINCRBYFLOAT", contribution, poster, "25000"), false), 25000D);
            probeBulkNumber(counts, failures, "HINCRBYFLOAT contribution +5000", execute(0, List.of("HINCRBYFLOAT", contribution, poster, "5000"), false), 30000D);
            probeBulkNumber(counts, failures, "HGET contribution", execute(0, List.of("HGET", contribution, poster), false), 30000D);

            probeIntegerEquals(counts, failures, "SADD contribution target", execute(0, List.of("SADD", contributionTargets, target), false), 1L);
            probeIntegerEquals(counts, failures, "SISMEMBER contribution target", execute(0, List.of("SISMEMBER", contributionTargets, target), false), 1L);
            probeOk(counts, failures, "SMEMBERS contribution targets", execute(0, List.of("SMEMBERS", contributionTargets), false));

            long now = System.currentTimeMillis();
            probeOk(counts, failures, "HSET claim cooldown", execute(0, List.of("HSET", claimCooldown, target + "|" + poster, Long.toString(now)), false));
            probeBulkEquals(counts, failures, "HGET claim cooldown", execute(0, List.of("HGET", claimCooldown, target + "|" + poster), false), Long.toString(now));
            probeIntegerEquals(counts, failures, "HDEL claim cooldown", execute(0, List.of("HDEL", claimCooldown, target + "|" + poster), false), 1L);

            probeOk(counts, failures, "HSET unique-kill cooldown", execute(0, List.of("HSET", uniqueCooldown, target + "|" + poster, Long.toString(now)), false));
            probeBulkEquals(counts, failures, "HGET unique-kill cooldown", execute(0, List.of("HGET", uniqueCooldown, target + "|" + poster), false), Long.toString(now));

            probeOk(counts, failures, "HSET community state", execute(0, List.of("HSET", community, "crops", "125000", "claimed:crops", "false", "board-claimed", "false"), false));
            probeBulkEquals(counts, failures, "HGET community state", execute(0, List.of("HGET", community, "crops"), false), "125000");

            probeIntegerEquals(counts, failures, "SREM contribution target", execute(0, List.of("SREM", contributionTargets, target), false), 1L);
            probeIntegerAtLeast(counts, failures, "DEL contribution hash", execute(0, List.of("DEL", contribution), false), 1L);
        } finally {
            execute(0, List.of("DEL", bountyState, bountyStats, contribution, contributionTargets, claimCooldown, uniqueCooldown, community), false);
        }

        return new VelenorCompatibilityReport(failures.isEmpty(), counts[0], counts[1], failures);
    }

    private static void probeOk(int[] counts, List<String> failures, String label, RedisReply reply) {
        counts[0]++;
        if (reply != null && !reply.isError()) { counts[1]++; return; }
        failures.add(label + " returned an error");
    }

    private static void probeBulkEquals(int[] counts, List<String> failures, String label, RedisReply reply, String expected) {
        counts[0]++;
        String actual = redisBulkText(reply);
        if (expected.equals(actual)) { counts[1]++; return; }
        failures.add(label + " expected '" + expected + "' but got '" + actual + "'");
    }

    private static void probeBulkNumber(int[] counts, List<String> failures, String label, RedisReply reply, double expected) {
        counts[0]++;
        String actual = redisBulkText(reply);
        try {
            if (actual != null && Math.abs(Double.parseDouble(actual) - expected) < 0.000001D) { counts[1]++; return; }
        } catch (NumberFormatException ignored) { }
        failures.add(label + " expected " + expected + " but got '" + actual + "'");
    }

    private static void probeIntegerEquals(int[] counts, List<String> failures, String label, RedisReply reply, long expected) {
        counts[0]++;
        Long actual = redisInteger(reply);
        if (actual != null && actual == expected) { counts[1]++; return; }
        failures.add(label + " expected " + expected + " but got '" + actual + "'");
    }

    private static void probeIntegerAtLeast(int[] counts, List<String> failures, String label, RedisReply reply, long minimum) {
        counts[0]++;
        Long actual = redisInteger(reply);
        if (actual != null && actual >= minimum) { counts[1]++; return; }
        failures.add(label + " expected >= " + minimum + " but got '" + actual + "'");
    }

    private static String redisBulkText(RedisReply reply) {
        if (reply == null || reply.isError()) return null;
        String raw = new String(reply.bytes(), StandardCharsets.UTF_8);
        if (raw.startsWith("$-1\r\n")) return null;
        int first = raw.indexOf("\r\n");
        if (!raw.startsWith("$") || first < 0) return null;
        int end = raw.lastIndexOf("\r\n");
        if (end <= first) return null;
        return raw.substring(first + 2, end);
    }

    private static Long redisInteger(RedisReply reply) {
        if (reply == null || reply.isError()) return null;
        String raw = new String(reply.bytes(), StandardCharsets.UTF_8).trim();
        if (!raw.startsWith(":")) return null;
        try { return Long.parseLong(raw.substring(1)); }
        catch (NumberFormatException ignored) { return null; }
    }

    private RedisValue.SetVal setForWrite(Database db, String key) {
        RedisValue v = value(db, key);
        if (v == null) { RedisValue.SetVal s = new RedisValue.SetVal(); db.values.put(key, s); return s; }
        if (v instanceof RedisValue.SetVal s) return s;
        throw new WrongTypeException();
    }

    private RedisReply sadd(int dbi, Database db, List<String> a, boolean log) throws IOException {
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'sadd'");
        ensureMemoryForWrite(); RedisValue.SetVal s = setForWrite(db, a.get(1));
        long n = 0; for (int i = 2; i < a.size(); i++) if (s.set.add(a.get(i))) n++;
        if (n > 0) changed(dbi, a, log); return RedisReply.integer(n);
    }

    private RedisReply srem(int dbi, Database db, List<String> a, boolean log) throws IOException {
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'srem'");
        RedisValue v = value(db, a.get(1)); if (v == null) return RedisReply.integer(0); if (!(v instanceof RedisValue.SetVal s)) throw new WrongTypeException();
        long n = 0; for (int i = 2; i < a.size(); i++) if (s.set.remove(a.get(i))) n++;
        if (n > 0) changed(dbi, a, log); return RedisReply.integer(n);
    }

    private RedisReply smembers(Database db, List<String> a) { arity(a, 2); RedisValue v = value(db, a.get(1)); if (v == null) return RedisReply.array(List.of()); if (!(v instanceof RedisValue.SetVal s)) throw new WrongTypeException(); return RedisReply.array(new ArrayList<>(s.set)); }
    private RedisReply scard(Database db, List<String> a) { arity(a, 2); RedisValue v = value(db, a.get(1)); return RedisReply.integer(v instanceof RedisValue.SetVal s ? s.set.size() : 0); }
    private RedisReply sismember(Database db, List<String> a) { arity(a, 3); RedisValue v = value(db, a.get(1)); return RedisReply.integer(v instanceof RedisValue.SetVal s && s.set.contains(a.get(2)) ? 1 : 0); }
    private RedisReply smismember(Database db, List<String> a) { if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for 'smismember'"); RedisValue v = value(db, a.get(1)); ArrayList<String> out = new ArrayList<>(); for (int i=2;i<a.size();i++) out.add(v instanceof RedisValue.SetVal s && s.set.contains(a.get(i)) ? "1" : "0"); return RedisReply.raw(Resp.integerArray(out)); }

    private RedisReply spop(int dbi, Database db, List<String> a, boolean log) throws IOException {
        if (a.size() < 2 || a.size() > 3) throw new IllegalArgumentException("wrong number of arguments for 'spop'");
        RedisValue v = value(db, a.get(1)); if (!(v instanceof RedisValue.SetVal s) || s.set.isEmpty()) return a.size() == 3 ? RedisReply.array(List.of()) : RedisReply.bulk(null);
        int count = a.size() == 3 ? Math.max(0, Integer.parseInt(a.get(2))) : 1; ArrayList<String> out = new ArrayList<>();
        Iterator<String> it = s.set.iterator(); while (it.hasNext() && out.size() < count) { String m = it.next(); out.add(m); it.remove(); }
        if (!out.isEmpty()) changed(dbi, a, log);
        return a.size() == 3 ? RedisReply.array(out) : RedisReply.bulk(out.get(0));
    }

    private RedisReply srandmember(Database db, List<String> a) {
        if (a.size() < 2 || a.size() > 3) throw new IllegalArgumentException("wrong number of arguments for 'srandmember'");
        RedisValue v = value(db, a.get(1)); if (!(v instanceof RedisValue.SetVal s) || s.set.isEmpty()) return a.size() == 3 ? RedisReply.array(List.of()) : RedisReply.bulk(null);
        ArrayList<String> list = new ArrayList<>(s.set); Collections.shuffle(list);
        if (a.size() == 2) return RedisReply.bulk(list.get(0));
        int count = Integer.parseInt(a.get(2)); if (count < 0) count = -count;
        return RedisReply.array(new ArrayList<>(list.subList(0, Math.min(count, list.size()))));
    }

    private RedisReply smove(int dbi, Database db, List<String> a, boolean log) throws IOException {
        arity(a, 4); RedisValue v = value(db, a.get(1)); if (!(v instanceof RedisValue.SetVal src) || !src.set.remove(a.get(3))) return RedisReply.integer(0);
        setForWrite(db, a.get(2)).set.add(a.get(3)); changed(dbi, a, log); return RedisReply.integer(1);
    }

    private RedisReply setOp(Database db, List<String> a, String op) {
        if (a.size() < 2) throw new IllegalArgumentException("wrong number of arguments for '" + a.get(0).toLowerCase(Locale.ROOT) + "'");
        Set<String> result = setValues(db, a.get(1));
        for (int i = 2; i < a.size(); i++) {
            Set<String> next = setValues(db, a.get(i));
            if (op.equals("inter")) result.retainAll(next); else if (op.equals("union")) result.addAll(next); else result.removeAll(next);
        }
        return RedisReply.array(new ArrayList<>(result));
    }

    private RedisReply setOpStore(int dbi, Database db, List<String> a, String op, boolean log) throws IOException {
        if (a.size() < 3) throw new IllegalArgumentException("wrong number of arguments for '" + a.get(0).toLowerCase(Locale.ROOT) + "'");
        Set<String> result = setValues(db, a.get(2));
        for (int i = 3; i < a.size(); i++) { Set<String> next = setValues(db, a.get(i)); if (op.equals("inter")) result.retainAll(next); else if (op.equals("union")) result.addAll(next); else result.removeAll(next); }
        RedisValue.SetVal out = new RedisValue.SetVal(); out.set.addAll(result); db.values.put(a.get(1), out); db.expiresAt.remove(a.get(1)); changed(dbi, a, log); return RedisReply.integer(result.size());
    }

    private Set<String> setValues(Database db, String key) {
        RedisValue v = value(db, key); if (v == null) return new HashSet<>(); if (!(v instanceof RedisValue.SetVal s)) throw new WrongTypeException(); return new HashSet<>(s.set);
    }

    private RedisValue.ZSetVal zsetForWrite(Database db, String key) {
        RedisValue v = value(db, key); if (v == null) { RedisValue.ZSetVal z = new RedisValue.ZSetVal(); db.values.put(key, z); return z; } if (v instanceof RedisValue.ZSetVal z) return z; throw new WrongTypeException();
    }

    private RedisReply zadd(int dbi, Database db, List<String> a, boolean log) throws IOException {
        if (a.size() < 4) throw new IllegalArgumentException("wrong number of arguments for 'zadd'");
        boolean nx=false, xx=false, ch=false, incr=false; int i=2;
        while (i < a.size()) { String o=a.get(i).toUpperCase(Locale.ROOT); if (o.equals("NX")) {nx=true;i++;} else if (o.equals("XX")) {xx=true;i++;} else if (o.equals("CH")) {ch=true;i++;} else if (o.equals("INCR")) {incr=true;i++;} else break; }
        if ((a.size()-i)%2!=0) throw new IllegalArgumentException("syntax error");
        ensureMemoryForWrite(); RedisValue.ZSetVal z=zsetForWrite(db,a.get(1)); long changedCount=0, added=0; Double incrScore=null;
        for (; i<a.size(); i+=2) {
            double score=Double.parseDouble(a.get(i)); String member=a.get(i+1); boolean exists=z.map.containsKey(member);
            if (nx && exists) continue; if (xx && !exists) continue;
            double newScore = incr ? z.map.getOrDefault(member,0.0)+score : score;
            Double old=z.map.put(member,newScore); if (old==null) added++; if (old==null || Double.compare(old,newScore)!=0) changedCount++; incrScore=newScore;
        }
        if (changedCount>0 || added>0) changed(dbi,a,log);
        if (incr) return RedisReply.bulk(incrScore == null ? null : Double.toString(incrScore));
        return RedisReply.integer(ch ? changedCount : added);
    }

    private RedisReply zincrby(int dbi, Database db, List<String> a, boolean log) throws IOException { arity(a,4); return zadd(dbi, db, List.of("ZADD", a.get(1), "INCR", a.get(2), a.get(3)), log); }
    private RedisReply zrem(int dbi, Database db, List<String> a, boolean log) throws IOException { if(a.size()<3) throw new IllegalArgumentException("wrong number of arguments for 'zrem'"); RedisValue v=value(db,a.get(1)); if(v==null)return RedisReply.integer(0); if(!(v instanceof RedisValue.ZSetVal z)) throw new WrongTypeException(); long n=0; for(int i=2;i<a.size();i++) if(z.map.remove(a.get(i))!=null)n++; if(n>0)changed(dbi,a,log); return RedisReply.integer(n); }
    private RedisReply zscore(Database db, List<String> a) { arity(a,3); RedisValue v=value(db,a.get(1)); if(!(v instanceof RedisValue.ZSetVal z)) return RedisReply.bulk(null); Double d=z.map.get(a.get(2)); return RedisReply.bulk(d==null?null:Double.toString(d)); }
    private RedisReply zcard(Database db, List<String> a) { arity(a,2); RedisValue v=value(db,a.get(1)); return RedisReply.integer(v instanceof RedisValue.ZSetVal z ? z.map.size() : 0); }

    private RedisReply zrange(Database db, List<String> a, boolean reverse, boolean byScore) {
        if (a.size() < 4) throw new IllegalArgumentException("wrong number of arguments for '" + a.get(0).toLowerCase(Locale.ROOT) + "'");
        RedisValue v=value(db,a.get(1)); if(v==null)return RedisReply.array(List.of()); if(!(v instanceof RedisValue.ZSetVal z)) throw new WrongTypeException();
        int start=Integer.parseInt(a.get(2)), stop=Integer.parseInt(a.get(3)); boolean withScores=a.stream().anyMatch(x->x.equalsIgnoreCase("WITHSCORES"));
        List<Map.Entry<String,Double>> sorted=z.sorted(reverse); int size=sorted.size(); if(start<0)start=size+start; if(stop<0)stop=size+stop; start=Math.max(0,start); stop=Math.min(size-1,stop);
        ArrayList<String> out=new ArrayList<>(); if(start<=stop) for(int i=start;i<=stop;i++){ out.add(sorted.get(i).getKey()); if(withScores)out.add(Double.toString(sorted.get(i).getValue())); }
        return RedisReply.array(out);
    }

    private RedisReply zrangeByScore(Database db, List<String> a, boolean reverse) {
        if(a.size()<4) throw new IllegalArgumentException("wrong number of arguments for '"+a.get(0).toLowerCase(Locale.ROOT)+"'"); RedisValue v=value(db,a.get(1)); if(v==null)return RedisReply.array(List.of()); if(!(v instanceof RedisValue.ZSetVal z)) throw new WrongTypeException();
        double min=parseScore(reverse?a.get(3):a.get(2), true), max=parseScore(reverse?a.get(2):a.get(3), false); boolean withScores=false; int offset=0, count=Integer.MAX_VALUE;
        for(int i=4;i<a.size();i++){String opt=a.get(i).toUpperCase(Locale.ROOT); if(opt.equals("WITHSCORES"))withScores=true; else if(opt.equals("LIMIT")){offset=Integer.parseInt(a.get(++i)); count=Integer.parseInt(a.get(++i));} else throw new IllegalArgumentException("syntax error");}
        ArrayList<String> out=new ArrayList<>(); int skipped=0, added=0; for(Map.Entry<String,Double> e:z.sorted(reverse)){double sc=e.getValue(); if(sc<min||sc>max)continue; if(skipped++<offset)continue; if(added++>=count)break; out.add(e.getKey()); if(withScores)out.add(Double.toString(sc));}
        return RedisReply.array(out);
    }

    private RedisReply zrank(Database db, List<String> a, boolean reverse) { arity(a,3); RedisValue v=value(db,a.get(1)); if(!(v instanceof RedisValue.ZSetVal z))return RedisReply.bulk(null); List<Map.Entry<String,Double>> list=z.sorted(reverse); for(int i=0;i<list.size();i++) if(list.get(i).getKey().equals(a.get(2))) return RedisReply.integer(i); return RedisReply.bulk(null); }
    private RedisReply zcount(Database db, List<String> a) { arity(a,4); RedisValue v=value(db,a.get(1)); if(!(v instanceof RedisValue.ZSetVal z))return RedisReply.integer(0); double min=parseScore(a.get(2),true), max=parseScore(a.get(3),false); long n=0; for(double sc:z.map.values()) if(sc>=min&&sc<=max)n++; return RedisReply.integer(n); }
    private RedisReply zremRangeByScore(int dbi, Database db, List<String> a, boolean log) throws IOException { arity(a,4); RedisValue v=value(db,a.get(1)); if(!(v instanceof RedisValue.ZSetVal z))return RedisReply.integer(0); double min=parseScore(a.get(2),true), max=parseScore(a.get(3),false); long n=0; for(String m:new ArrayList<>(z.map.keySet())){double sc=z.map.get(m); if(sc>=min&&sc<=max){z.map.remove(m);n++;}} if(n>0)changed(dbi,a,log); return RedisReply.integer(n); }
    private static double parseScore(String s, boolean min){ if(s.equals("-inf")) return Double.NEGATIVE_INFINITY; if(s.equals("+inf")||s.equals("inf")) return Double.POSITIVE_INFINITY; if(s.startsWith("(")) return Double.parseDouble(s.substring(1)); return Double.parseDouble(s); }

    private RedisValue.ListVal listForWrite(Database db, String key) { RedisValue v=value(db,key); if(v==null){RedisValue.ListVal l=new RedisValue.ListVal(); db.values.put(key,l); return l;} if(v instanceof RedisValue.ListVal l)return l; throw new WrongTypeException(); }
    private RedisReply lpush(int dbi, Database db, List<String> a, boolean left, boolean log) throws IOException { if(a.size()<3)throw new IllegalArgumentException("wrong number of arguments for '"+a.get(0).toLowerCase(Locale.ROOT)+"'"); ensureMemoryForWrite(); RedisValue.ListVal l=listForWrite(db,a.get(1)); for(int i=2;i<a.size();i++){ if(left)l.list.add(0,a.get(i)); else l.list.add(a.get(i)); } changed(dbi,a,log); return RedisReply.integer(l.list.size()); }
    private RedisReply lpop(int dbi, Database db, List<String> a, boolean left, boolean log) throws IOException { if(a.size()<2||a.size()>3)throw new IllegalArgumentException("wrong number of arguments for '"+a.get(0).toLowerCase(Locale.ROOT)+"'"); RedisValue v=value(db,a.get(1)); if(!(v instanceof RedisValue.ListVal l)||l.list.isEmpty()) return a.size()==3?RedisReply.array(List.of()):RedisReply.bulk(null); int count=a.size()==3?Math.max(0,Integer.parseInt(a.get(2))):1; ArrayList<String> out=new ArrayList<>(); while(!l.list.isEmpty()&&out.size()<count) out.add(l.list.remove(left?0:l.list.size()-1)); if(!out.isEmpty())changed(dbi,a,log); return a.size()==3?RedisReply.array(out):RedisReply.bulk(out.get(0)); }
    private RedisReply llen(Database db, List<String> a){arity(a,2); RedisValue v=value(db,a.get(1)); return RedisReply.integer(v instanceof RedisValue.ListVal l?l.list.size():0);} 
    private RedisReply lrange(Database db, List<String> a){arity(a,4); RedisValue v=value(db,a.get(1)); if(v==null)return RedisReply.array(List.of()); if(!(v instanceof RedisValue.ListVal l))throw new WrongTypeException(); int size=l.list.size(), start=Integer.parseInt(a.get(2)), stop=Integer.parseInt(a.get(3)); if(start<0)start=size+start; if(stop<0)stop=size+stop; start=Math.max(0,start); stop=Math.min(size-1,stop); if(start>stop)return RedisReply.array(List.of()); return RedisReply.array(new ArrayList<>(l.list.subList(start,stop+1)));}
    private RedisReply lindex(Database db, List<String> a){arity(a,3); RedisValue v=value(db,a.get(1)); if(!(v instanceof RedisValue.ListVal l))return RedisReply.bulk(null); int idx=Integer.parseInt(a.get(2)); if(idx<0)idx=l.list.size()+idx; if(idx<0||idx>=l.list.size())return RedisReply.bulk(null); return RedisReply.bulk(l.list.get(idx));}
    private RedisReply lset(int dbi, Database db, List<String> a, boolean log) throws IOException {arity(a,4); RedisValue v=value(db,a.get(1)); if(!(v instanceof RedisValue.ListVal l))throw new WrongTypeException(); int idx=Integer.parseInt(a.get(2)); if(idx<0)idx=l.list.size()+idx; if(idx<0||idx>=l.list.size())throw new IllegalArgumentException("index out of range"); String old=l.list.set(idx,a.get(3)); if(!config.aofSkipNoopWrites || !Objects.equals(old,a.get(3))) changed(dbi,a,log); return RedisReply.simple("OK");}
    private RedisReply lrem(int dbi, Database db, List<String> a, boolean log) throws IOException {arity(a,4); RedisValue v=value(db,a.get(1)); if(!(v instanceof RedisValue.ListVal l))return RedisReply.integer(0); int count=Integer.parseInt(a.get(2)); String val=a.get(3); long removed=0; if(count>=0){Iterator<String> it=l.list.iterator(); while(it.hasNext()&&(count==0||removed<count)){if(Objects.equals(it.next(),val)){it.remove();removed++;}}} else {ListIterator<String> it=l.list.listIterator(l.list.size()); count=-count; while(it.hasPrevious()&&removed<count){if(Objects.equals(it.previous(),val)){it.remove();removed++;}}} if(removed>0)changed(dbi,a,log); return RedisReply.integer(removed);} 
    private RedisReply ltrim(int dbi, Database db, List<String> a, boolean log) throws IOException {arity(a,4); RedisValue v=value(db,a.get(1)); if(!(v instanceof RedisValue.ListVal l))return RedisReply.simple("OK"); int size=l.list.size(), start=Integer.parseInt(a.get(2)), stop=Integer.parseInt(a.get(3)); if(start<0)start=size+start; if(stop<0)stop=size+stop; start=Math.max(0,start); stop=Math.min(size-1,stop); ArrayList<String> nl=new ArrayList<>(); if(start<=stop)nl.addAll(l.list.subList(start,stop+1)); boolean changedAny=!l.list.equals(nl); l.list.clear(); l.list.addAll(nl); if(!config.aofSkipNoopWrites || changedAny) changed(dbi,a,log); return RedisReply.simple("OK");}

    private static void sleepQuietly(long millis) {
        if (millis <= 0) return;
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void clearAll() {
        for (Database db : dbs) {
            db.values.clear();
            db.expiresAt.clear();
        }
    }

    private static void moveReplacing(Path from, Path to) throws IOException {
        try {
            Files.move(from, to, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (AtomicMoveNotSupportedException ignored) {
            Files.move(from, to, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private void info(String message, Object... args) {
        if (logger != null) logger.info(message, args);
    }

    private void warn(String message, Object... args) {
        if (logger != null) logger.warn(message, args);
    }

    private void ensureMemoryForWrite() {
        // During AOF recovery this method used to call approximateBytes() for every write.
        // approximateBytes() scans the entire data set, which turns a huge 1GB+ AOF replay
        // into an O(n^2)-style startup freeze. Recovery must rebuild the previous data first;
        // normal maxmemory enforcement resumes after loading is complete.
        if (loading) return;
        if (config.maxMemoryBytes <= 0) return;
        if (approximateBytes() < config.maxMemoryBytes) return;
        rejectedWrites.incrementAndGet();
        if (config.maxMemoryPolicy.equals("noeviction")) throw new IllegalArgumentException("OOM command not allowed when used memory > 'maxmemory'");
    }

    private void changed(int dbi, List<String> args, boolean log) throws IOException {
        changes.incrementAndGet();
        if (log && config.useAof) writeAof(dbi, Resp.commandFromStrings(args));
    }

    private void changed(int dbi, Resp.Command command, boolean log) throws IOException {
        changes.incrementAndGet();
        if (log && config.useAof) writeAof(dbi, command);
    }

    private void writeAof(int dbi, Resp.Command command) throws IOException {
        BufferedWriter w = aofWriter;
        if (w == null) return;
        synchronized (this) {
            if (!config.aofLogSelectOnChangeOnly || aofWriterSelectedDb != dbi) {
                writeAofLine(w, List.of("SELECT", Integer.toString(dbi)), false);
                aofWriterSelectedDb = dbi;
            }
            writeAofLine(w, command, false);
            BufferedWriter deltaWriter = aofRewriteDeltaWriter;
            if (deltaWriter != null) {
                writeAofLine(deltaWriter, List.of("SELECT", Integer.toString(dbi)), false);
                writeAofLine(deltaWriter, command, false);
            }
            aofLoggedCommands.incrementAndGet();
            if (config.appendFsync.equals("always")) {
                w.flush();
                if (deltaWriter != null) deltaWriter.flush();
            }
        }
        maybeQueueAofRewrite();
    }

    private void maybeQueueAofRewrite() {
        if (!config.useAof || !config.aofAutoRewriteEnabled || loading || !ready) return;
        long now = System.currentTimeMillis();
        if (now - lastAofRewriteMs < config.aofAutoRewriteCooldownSeconds * 1000L) return;
        if (changes.get() < config.aofAutoRewriteMinChanges) return;
        long size;
        try {
            if (!Files.exists(aofPath)) return;
            size = Files.size(aofPath);
        } catch (IOException ignored) {
            return;
        }
        if (size < config.aofAutoRewriteMinBytes) return;
        if (!aofRewriteQueued.compareAndSet(false, true)) return;
        maintenanceExecutor.submit(() -> {
            try {
                if (loading || !ready || !config.useAof) return;
                long currentSize = Files.exists(aofPath) ? Files.size(aofPath) : 0L;
                if (currentSize < config.aofAutoRewriteMinBytes) return;
                info("RedisHost auto-compacting AOF without blocking client I/O: size={}MB, changes={}", currentSize / 1024L / 1024L, changes.get());
                saveSnapshot(false);
                rewriteAof();
                long newSize = Files.exists(aofPath) ? Files.size(aofPath) : 0L;
                info("RedisHost auto-compacted AOF: {}MB -> {}MB", currentSize / 1024L / 1024L, newSize / 1024L / 1024L);
            } catch (Throwable t) {
                warn("RedisHost auto AOF compaction failed: {}", t.toString());
            } finally {
                aofRewriteQueued.set(false);
            }
        });
    }

    private static void writeAofLine(BufferedWriter w, List<String> args, boolean flush) throws IOException {
        ArrayList<byte[]> raw = new ArrayList<>(args.size());
        for (String arg : args) raw.add(textBytes(arg));
        writeAofLineBytes(w, raw, flush);
    }

    private static void writeAofLine(BufferedWriter w, Resp.Command command, boolean flush) throws IOException {
        ArrayList<byte[]> raw = new ArrayList<>(command.size());
        for (int i = 0; i < command.size(); i++) raw.add(command.bytes(i));
        writeAofLineBytes(w, raw, flush);
    }

    private static void writeAofLineBytes(BufferedWriter w, List<byte[]> args, boolean flush) throws IOException {
        w.write(encodeAofLine(args));
        w.newLine();
        if (flush) w.flush();
    }

    private static String encodeAofLine(List<byte[]> args) {
        StringBuilder b = new StringBuilder();
        for (int i = 0; i < args.size(); i++) {
            if (i > 0) b.append('\t');
            b.append(Base64.getEncoder().encodeToString(args.get(i) == null ? new byte[0] : args.get(i)));
        }
        return b.toString();
    }

    private static Resp.Command decodeAofLine(String line) {
        ArrayList<Resp.Arg> out = new ArrayList<>();
        // Manual tab scan is much faster and lower-GC than String.split(regex) on giant AOF files.
        // It still preserves empty Redis bulk-string arguments.
        Base64.Decoder decoder = Base64.getDecoder();
        int start = 0;
        while (start <= line.length()) {
            int tab = line.indexOf('\t', start);
            String part = tab < 0 ? line.substring(start) : line.substring(start, tab);
            out.add(new Resp.Arg(decoder.decode(part)));
            if (tab < 0) break;
            start = tab + 1;
        }
        return new Resp.Command(out);
    }

    private static byte[] textBytes(String text) {
        return (text == null ? "" : text).getBytes(StandardCharsets.ISO_8859_1);
    }

    private static String bytesToText(byte[] bytes) {
        return new String(bytes == null ? new byte[0] : bytes, StandardCharsets.ISO_8859_1);
    }

    private static void arity(List<String> a, int n) { if (a.size() != n) throw new IllegalArgumentException("wrong number of arguments for '" + a.get(0).toLowerCase(Locale.ROOT) + "'"); }

    private static String globToRegex(String glob) {
        StringBuilder regex = new StringBuilder(glob.length() * 2);
        for (int i = 0; i < glob.length(); i++) {
            char c = glob.charAt(i);
            switch (c) {
                case '*' -> regex.append(".*");
                case '?' -> regex.append('.');
                case '.', '(', ')', '+', '|', '^', '$', '@', '%', '{', '}', '[', ']', '\\' -> regex.append('\\').append(c);
                default -> regex.append(c);
            }
        }
        return regex.toString();
    }

    private record SnapshotImage(List<Map<String, RedisValue>> values,
                                 List<Map<String, Long>> expires,
                                 long capturedChanges) {}

    private static final class ReplayStats {
        long lines;
        long commands;
        long badLines;
        long commandErrors;
        long lastBadLine = -1;
    }

    private static final class Database implements Serializable { final ConcurrentHashMap<String, RedisValue> values = new ConcurrentHashMap<>(); final ConcurrentHashMap<String, Long> expiresAt = new ConcurrentHashMap<>(); }
    private static final class WrongTypeException extends RuntimeException {}
}
