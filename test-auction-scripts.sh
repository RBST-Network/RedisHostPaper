#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
OUT="${1:-build/test-auction}"
mkdir -p "$OUT"
javac --release 21 -d "$OUT" $(find src/main/java/net/redishost/velocity -name '*.java' ! -name 'RedisHostPlugin.java') src/test/java/net/redishost/velocity/AuctionScriptIntegrationTest.java src/test/java/net/redishost/velocity/AuctionScriptTcpTest.java
cp -r src/main/resources/auction-scripts "$OUT/"
cp -r src/main/resources/clan-scripts src/main/resources/quest-scripts "$OUT/"
cp -r src/main/resources/regionsync-scripts "$OUT/"
java -cp "$OUT" net.redishost.velocity.AuctionScriptIntegrationTest
java -cp "$OUT" net.redishost.velocity.AuctionScriptTcpTest
