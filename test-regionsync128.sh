#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
OUT="${1:-build/test-regionsync128}"
mkdir -p "$OUT"
javac --release 21 -encoding UTF-8 -d "$OUT" $(find src/main/java -name '*.java' ! -name RedisHostPlugin.java) $(find src/test/java -name '*.java')
cp -r src/main/resources/{auction-scripts,clan-scripts,quest-scripts,regionsync-scripts} "$OUT/"
java -cp "$OUT" net.robblestone.rbstsync.RegionSync128ExactScriptsTest
java -cp "$OUT" net.redishost.velocity.RegionSync128IntegrationTest

java -cp "$OUT" net.redishost.velocity.DiscordClaimIntegrationTest
