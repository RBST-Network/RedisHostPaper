# RedisHostVelocity 1.1.9 IP Allowlist Patch

## Added

- Source IP allowlist checked immediately after a TCP connection is accepted.
- Rejected sources are closed before socket tuning, `ClientSession` allocation, authentication parsing, or global `max-clients` accounting.
- Exact IPv4, exact IPv6, IPv4 CIDR, and IPv6 CIDR rules.
- YAML list parsing for `safety.allowed-ips`, while retaining inline comma-separated compatibility.
- Numeric IP-only validation; DNS hostnames are rejected so access cannot change due to DNS.
- `/redishost reload` immediately closes existing connections that no longer match the new allowlist.
- Rate-limited rejection logging and a dedicated allowlist rejection counter in `/redishost status` and Redis `INFO`.

## Authentication

`safety.require-password` remains enabled by default and is recommended even with the allowlist. This does not change the Redis authentication flow, so clients already configured with the correct password continue working normally.

## Configuration

```yaml
safety:
  require-password: true
  allowed-ips:
    - "127.0.0.1"
    - "203.0.113.10"
    - "198.51.100.0/24"
    - "2001:db8:1234::/48"
```

Use each server's real outbound/NAT source address. Do not enable the list until every required source has been added. An empty list leaves the guard disabled for safe upgrades.

No per-IP client cap or per-IP rate limiter was added. The existing global `redis.max-clients` behavior is unchanged.
