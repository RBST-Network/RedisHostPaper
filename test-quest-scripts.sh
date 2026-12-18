#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
OUT="${1:-build/test-quests}"
mkdir -p "$OUT"
javac --release 21 -d "$OUT" $(find src/main/java/net/redishost/velocity -name '*.java' ! -name 'RedisHostPlugin.java') src/test/java/net/redishost/velocity/ClanScriptIntegrationTest.java src/test/java/net/redishost/velocity/QuestScriptIntegrationTest.java
cp -r src/main/resources/{auction-scripts,clan-scripts,quest-scripts,regionsync-scripts} "$OUT/"
java -cp "$OUT" net.redishost.velocity.QuestScriptIntegrationTest
