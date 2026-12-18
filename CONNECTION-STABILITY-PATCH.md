# RedisHostVelocity 1.1.8 Connection Stability Patch

This build fixes the reconnect loop seen with modern Redis clients and remote backend connections.

## Fixed

- Correct RESP3 `HELLO 3` response. The previous build advertised RESP3 but returned a RESP2 handshake shape.
- Correct RESP3 Pub/Sub push frames for subscribe acknowledgements and messages.
- TCP keepalive enabled by default, including Linux keepalive idle/interval/probe tuning.
- Configurable accept backlog to prevent connection-refused bursts during mass reconnects.
- Socket receive/send buffers added for burst traffic.
- A malformed command now returns an error without tearing down the client socket.
- Failed Pub/Sub writers are closed and removed instead of remaining as stale subscribers.
- Periodic snapshots no longer serialize and compress the entire data set while holding the command lock.
- AOF compaction uses a live delta journal so commands continue during rewrite without losing writes.
- Periodic snapshots no longer trigger a synchronous AOF rewrite on the client path.
- The default 30-second startup recovery delay is removed.
- `/redishost status` now separates remote closes, I/O closes, protocol closes, recovered command errors, and Pub/Sub delivery failures.

## Deployment

1. Stop all backend servers that connect to RedisHost.
2. Stop Velocity.
3. Back up the RedisHost plugin folder, especially the snapshot and AOF files.
4. Remove the old RedisHostVelocity JAR.
5. Install `RedisHostVelocity-1.1.8-connection-stability.jar`.
6. Keep your existing snapshot and AOF filenames unchanged.
7. Add the new network settings from `config-stable-example.yml` to your config.
8. Start Velocity and wait until `/redishost status` reports `ready`.
9. Start the backend servers.

Do not keep two RedisHostVelocity JARs in the Velocity plugins folder.
