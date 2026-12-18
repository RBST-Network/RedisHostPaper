package net.redishost.velocity;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.Arrays;
import java.util.Map;

/**
 * Exact allowlist of the three Lua scripts extracted from the licensed
 * zAuctionHouseRedis 3.0.5 RedisAuctionClusterBridge.class.
 * Not a general Lua interpreter. Unknown scripts must fail closed.
 */
final class AuctionScriptRegistry {
    enum Kind { LOCK, UNLOCK, RENEW }

    private record Script(Kind kind, byte[] source) {}
    private static final Map<String, Script> SCRIPTS = Map.of(
        "fadd12ac6eaf2e0730bdaa2c0df7b5433fe7c63b", script(Kind.LOCK, "zauctionhouse-lock.lua"),
        "6cd100842f019b246d57045bf9d7bc55bc0cc597", script(Kind.UNLOCK, "zauctionhouse-unlock.lua"),
        "873fd5a2fd83ad10a29e271073f7ba8287bed9fe", script(Kind.RENEW, "zauctionhouse-renew.lua")
    );

    private static Script script(Kind kind, String name) {
        try (InputStream input = AuctionScriptRegistry.class.getResourceAsStream("/auction-scripts/" + name)) {
            if (input == null) throw new IllegalStateException("Missing critical auction script resource: " + name);
            return new Script(kind, input.readAllBytes());
        } catch (IOException e) {
            throw new IllegalStateException("Unable to load auction script " + name, e);
        }
    }

    static {
        for (Map.Entry<String, Script> e : SCRIPTS.entrySet()) {
            if (!sha1(e.getValue().source).equals(e.getKey()))
                throw new ExceptionInInitializerError("Auction script SHA mismatch: " + e.getValue().kind);
        }
    }

    static Kind identify(byte[] source) {
        String hash = sha1(source);
        Script match = SCRIPTS.get(hash);
        return match != null && Arrays.equals(match.source, source) ? match.kind : null;
    }

    static byte[] sourceForSha(String sha) {
        Script script = SCRIPTS.get(sha);
        return script == null ? null : Arrays.copyOf(script.source, script.source.length);
    }

    static String sha1(byte[] data) {
        try {
            byte[] digest = MessageDigest.getInstance("SHA-1").digest(data);
            return java.util.HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-1 digest unavailable", e);
        }
    }

    private AuctionScriptRegistry() {}
}
