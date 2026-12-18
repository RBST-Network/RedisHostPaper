#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
OUT="${1:-build/test-proxy}"
mkdir -p "$OUT"
javac --release 21 -encoding UTF-8 -d "$OUT" $(find src/main/java/net/redishost/velocity -name '*.java' ! -name RedisHostPlugin.java) $(find src/test/java -name '*.java')
cp -r src/main/resources/{auction-scripts,clan-scripts,quest-scripts,regionsync-scripts} "$OUT/"
java -cp "$OUT" net.redishost.velocity.ProxyScriptIntegrationTest
