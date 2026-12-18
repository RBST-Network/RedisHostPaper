# RedisHostVelocity

RedisHostVelocity is a lightweight Redis-compatible server built as a Velocity plugin. It lets Minecraft backend servers and plugins connect to the Velocity proxy as if it were a Redis server.

## 1.1.15 — RegionSync 1.2.8 compatibility

See [RELEASE-1.1.15.md](RELEASE-1.1.15.md) for the changes, build instructions, validation results, deployment and rollback steps. Adds nine exact transaction handlers and the updated snapshot body, preserving old script support. No unrestricted Lua execution. No configuration changes required. Build output: `build/libs/RedisHostVelocity-1.1.15.jar`.

## 1.1.14 — RBST proxy compatibility (historical)

Adds all four exact `EVAL` scripts from the supplied RBSTRedisServer `RedisBridge.java`:

- Claim online ownership and return the previous value (including nil).
- Refresh the ownership lease only when absent or held by the same proxy ID.
- Release ownership only if the proxy ID still matches.
- Atomically read and consume a pending transfer.

The handlers accept the standard `robblestone:proxy:online:<UUID>` and `robblestone:transfer:pending:<UUID>` key namespaces. Custom prefix configurations are not supported by this patch. No new config keys or data migration are needed for the standard prefixes. `SCRIPT LOAD` and `EVALSHA` remain unchanged (auction scripts only); the supplied caller uses `EVAL` directly. The existing coinflip matcher and other registries are retained without changes. AOF logs accepted SET effects with absolute millisecond expiry (`SET ... PXAT ...`) and accepted DEL effects, not conditional scripts, so a restart cannot renew those leases. A fresh claim can intentionally replace an existing proxy owner; the supplied caller handles the previous owner. Same-proxy session identity is not changed by this host patch.

### Build and validate

Use JDK 21. From the extracted source directory on Windows run:

```powershell
.\gradlew.bat clean build
```

Expected full build output: `build/libs/RedisHostVelocity-1.1.14.jar`. On Linux use `./gradlew clean build`. The full build requires Gradle and the genuine Velocity API dependency; this environment could not resolve the Gradle distribution host. No deployable JAR is included. The old 1.1.13 binary patch helper was removed in 1.1.15; use the full build instructions in the current release notes. Run `bash test-proxy-scripts.sh` to compile and test the standalone datastore and TCP implementation using JDK 21, without downloading Velocity. See `test-results/1.1.14-validation.txt` for results.

### Deployment

Back up the current RedisHostVelocity JAR, config and persistence files using a consistent backup (or with the host stopped). Build and validate on an isolated Velocity proxy first. Stop the host proxy, replace only RedisHostVelocity's JAR, retain its data directory and configuration, and restart. Confirm the `1.1.14` version at startup. Verify ownership refreshes, logout, duplicate-login handling and transfer consumption with a test account before reopening the network. No production changes were made. Do not flush the Redis databases. Roll back to the backed-up JAR if necessary; the new journal entries use existing SET PXAT and DEL commands.

## Features

- Runs inside a Velocity proxy
- Redis-compatible TCP server
- Password authentication
- Exact-IP and CIDR connection allowlist enforced before client allocation
- Strings, hashes, sets, sorted sets, lists, keys, TTLs, and SCAN support
- Pub/Sub and pattern Pub/Sub support
- Common Redis client handshake compatibility
- Snapshot persistence
- Append-only style logging
- Consistent automatic AOF + snapshot backup sets with retention pruning
- Configurable bind address, port, password, databases, client limits, memory cap, IP allowlist, and persistence settings


## Binary-Safe Storage

Redis string values are stored and returned as raw bytes. RESP bulk strings are preserved byte-for-byte, and append-only persistence encodes command arguments with Base64 so compressed plugin data is not corrupted.

## Requirements

- Velocity
- Java 21 or newer

## Setup

1. Place the jar in the Velocity `plugins` folder.
2. Start the proxy once.
3. Edit the config.
4. Restart Velocity.
5. Point backend plugins to the configured host and port.

Example client config:

```yaml
host: "your-proxy-ip"
port: 25738
password: "your-password"
database: 0
ssl: false
```

## Commands

```text
/redishost status
/redishost save
/redishost backup
/redishost reload
/redishost velenorcheck
/redishost help
```

## Permission

```text
redishost.admin
```



## 1.1.11 Season Velenor / Bounty Compatibility

Version 1.1.11 is explicitly validated for the Redis state used by RBSTRegionSync 1.1.x and the Season Velenor Skript tree. RBST does not require a separate external Redis daemon: RedisHostVelocity provides the hashes, sets, floating-point hash increments, deletes, cooldown persistence and Pub/Sub transport used by the cross-region systems.

The Velenor bounty layer depends on these Redis primitives, all implemented natively by RedisHostVelocity:

- `HSET`, `HGET`, `HGETALL`, `HDEL` for canonical bounty state, hunter stats, last poster/update data and cooldown timestamps
- `HINCRBYFLOAT` for per-target player bounty contribution escrow
- `SADD`, `SREM`, `SMEMBERS` for the contribution-target index
- `DEL` for contribution cleanup and Community reset state
- Existing `PUBLISH` / `SUBSCRIBE` / pattern Pub/Sub support for RegionSync's live cross-region transport

Bounty hashes and contribution sets are included in normal AOF logging, compact AOF rewrites, Java snapshots and automatic backup sets, so they survive Velocity/network restarts just like the other RegionSync state. The 1.1.11 `HINCRBYFLOAT` path also rejects NaN/Infinity to match Redis safety expectations.

At startup, after persistence recovery completes, RedisHost runs a temporary non-AOF compatibility probe using a random private key prefix and deletes the probe keys immediately. The result appears in `/redishost status` and `INFO`. Staff can rerun it at any time with:

```text
/redishost velenorcheck
```

`INFO` exposes `rbst_velenor_compatible`, `rbst_velenor_bounty_compatible`, `rbst_velenor_community_compatible`, and probe check counts for monitoring.

## 1.1.10 Automatic Backups

Version 1.1.10 creates consistent backup sets inside this plugin's data directory under `backups/`. The default schedule is every 12 hours with 3 days of retention, which keeps the newest 6 completed backup sets. On startup, the plugin checks the newest completed backup so a proxy restart does not reset the 12-hour timer.

Each backup is written to `backups/<UTC timestamp>/` and contains the configured snapshot filename, the configured AOF filename, a `backup-info.txt` manifest, and a `.complete` marker. Both persistence files are generated from the same frozen in-memory image, so they represent the same point in time without copying a live, actively-changing AOF file. `/redishost backup` can create a set immediately.

```yaml
backups:
  enabled: true
  interval-hours: 12
  retention-days: 3
  directory: "backups"
```

## 1.1.9 IP Allowlist

Version 1.1.9 adds a source-IP guard that runs immediately after `accept()` and before a client session is allocated. Unknown sources therefore cannot consume `max-clients` slots. It supports exact IPv4/IPv6 addresses and CIDR ranges, accepts both YAML lists and legacy inline comma-separated values, and disconnects existing disallowed clients when `/redishost reload` enables or changes the list.

Keep `safety.require-password: true` for defense in depth. Every allowed Redis client must continue using the configured password.

```yaml
safety:
  require-password: true
  allowed-ips:
    - "127.0.0.1"
    - "203.0.113.10"
    - "2001:db8:1234::/48"
```

An empty `allowed-ips` list deliberately disables the guard to prevent an upgrade from locking out every backend. Use the actual outbound/NAT source address observed by the RedisHost machine, which may differ from an address shown in a hosting panel.

## 1.1.8 Connection Stability

Version 1.1.8 added a valid RESP3 handshake and Pub/Sub implementation, TCP keepalive, a larger configurable accept backlog, per-command error isolation, stale subscriber cleanup, and non-blocking snapshot/AOF maintenance. See `CONNECTION-STABILITY-PATCH.md`.

## 1.1.12-rbst-clan-staging — RBSTRegionSync R9 compatibility

This is a **staging-only** backport, not a general Redis Lua interpreter. The exact R9 probe, snapshot, chat roster and membership mutation script bytes are recognized and handled natively under the existing synchronized RedisDataStore monitor. The original coinflip and zAuctionHouse handlers and script cache are unchanged. Unknown scripts still fail closed. The two R9 ClanTop statistics/publication kernels are NOT implemented in this release. SCRIPT LOAD/EVALSHA remains auction-only; R9 clan handlers use EVAL directly.

Clan writes use a copy-on-write overlay, validate the fixture fence, check memory limits and append one original EVAL record before committing the overlay. Fixture mutation keys must be persistent (no TTL). Existing storage format, persistence directory and configuration are unchanged. Native translations are tested but full Lua semantic equivalence and Paper/Velocity integration are not certified. Run `bash test-clan-scripts.sh` and `bash test-auction-scripts.sh` with Java 21. The TCP test uses exact copies of the R9 RedisSyncClient and ClanFixtureDiagnostics solely as test sources.

Deploy only on the dedicated disposable staging Redis host. Stop Velocity normally; back up its entire RedisHost data/configuration directory before replacing the JAR. Never install this as a production migration. AOF records containing the new clan EVAL operations cannot be replayed correctly by the old 1.1.11 handler; restore the pre-upgrade backup if rolling back, rather than simply swapping the JAR. Keep RegionSync R9 and RBSTClans 0.3.3 unchanged. After a full proxy startup/recovery, run `rbstsync clanfixture diagnose`, then (only on the disposable Redis instance with an empty fixture namespace and a missing fence) `rbstsync clanfixture init DEDICATED_DISPOSABLE_REDIS_ONLY` in the Paper console. Recheck diagnosis and `/rbstclans status`, then test `/clan create TestClan`.

Build: `gradlew.bat clean build` on Windows or `bash gradlew clean build` on Linux. Full Gradle/Velocity build could not be completed in the offline authoring environment. All dependency-free Java datastore/server tests compiled with Java 21 and ran successfully.
