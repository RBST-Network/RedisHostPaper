package net.redishost.velocity;

import java.io.*;
import java.util.*;

/** Exact R9 script byte allowlist; never executes arbitrary Lua. */
final class ClanScriptRegistry {
    enum Kind { PROBE, SNAPSHOT, CHAT, MUTATE }
    private record Entry(Kind kind, byte[] body) {}
    private static final List<Entry> SCRIPTS = List.of(
        load(Kind.PROBE,"probe.lua","2af5982cecebd66d2c293d553b95c472618786d1"),
        load(Kind.SNAPSHOT,"clan_snapshot_staging.lua","929fb175734bc99ba7097c1537ecf11bd9aa9339"),
        load(Kind.CHAT,"clan_chat_roster_staging.lua","2f0118a26c572e77a1be6cd3715435cccb6ce1e9"),
        load(Kind.MUTATE,"clan_join_staging.lua","656dee6284bf8f787e64db81d0c85dc8f045187b"));
    private static Entry load(Kind kind,String file,String sha) {
        try (InputStream in=ClanScriptRegistry.class.getResourceAsStream("/clan-scripts/"+file)) {
            if(in==null) throw new IllegalStateException("missing clan script: "+file);
            byte[] bytes=in.readAllBytes();
            if(!AuctionScriptRegistry.sha1(bytes).equals(sha)) throw new IllegalStateException("clan script hash mismatch: "+file);
            return new Entry(kind,bytes);
        } catch(IOException e){throw new IllegalStateException(e);}
    }
    static Kind identify(byte[] bytes){for(Entry e:SCRIPTS) if(Arrays.equals(e.body,bytes))return e.kind;return null;}
}
