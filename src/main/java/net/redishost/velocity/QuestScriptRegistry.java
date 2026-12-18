package net.redishost.velocity;
import java.io.*;
import java.util.*;
/** Exact RegionSync 1.1.4-quest script allowlist. */
final class QuestScriptRegistry {
    enum Kind { CLAN_CREDIT, CURRENCY_CREDIT, PLAYER_SNAPSHOT, PLAYER_SNAPSHOT_128 }
    private record Entry(Kind kind, byte[] body) {}
    private static final List<Entry> SCRIPTS = List.of(
        load(Kind.CLAN_CREDIT,"clan_credit.lua","57244e48f76421ee4dab92e40fb51e8ff9fb8d8d"),
        load(Kind.CURRENCY_CREDIT,"currency_credit.lua","d2f553bff7d4f427549dabcdb2b6ae6980f0bbfe"),
        load(Kind.PLAYER_SNAPSHOT,"player_snapshot.lua","25f7522b781b55cb3021c89def3367ca8185e27b"),
        load(Kind.PLAYER_SNAPSHOT_128,"player_snapshot_128.lua","72aa27c37be87e22ede0da5ce91da7aa40d43a03"));
    private static Entry load(Kind kind,String file,String sha) {
        try(InputStream in=QuestScriptRegistry.class.getResourceAsStream("/quest-scripts/"+file)) {
            if(in==null) throw new IllegalStateException("missing quest script: "+file);
            byte[] bytes=in.readAllBytes();
            if(!AuctionScriptRegistry.sha1(bytes).equals(sha)) throw new IllegalStateException("quest script hash mismatch: "+file);
            return new Entry(kind,bytes);
        } catch(IOException e){throw new IllegalStateException(e);}
    }
    static Kind identify(byte[] bytes){for(Entry e:SCRIPTS) if(Arrays.equals(e.body,bytes))return e.kind;return null;}
}
