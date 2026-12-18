package net.redishost.velocity;

import java.io.*;
import java.util.*;

/** Exact RegionSync 1.2.8 script bodies, extracted from its Java constants. */
final class RegionSyncScriptRegistry {
    enum Kind { PREPARE, ABSOLUTE, DELTA, UNLOCK, SALE, CLAIM, STARTER, IMPORT_IP, OFFICIAL_CLAN, DISCORD }
    private record Entry(Kind kind, byte[] body) {}
    private static final List<Entry> SCRIPTS = List.of(
        load(Kind.PREPARE,"prepare.lua","0700f72797f87c402ac6c0a971e051d6c7af8734"),
        load(Kind.ABSOLUTE,"absolute.lua","cf3c4426bc714048aced06d81a09bffbbbab1352"),
        load(Kind.DELTA,"delta.lua","7413ec7bbfa1f3b1edbcea8bc98434c9c89f7a6c"),
        load(Kind.UNLOCK,"unlock.lua","5c714dd8ed5b943a1f472132e06290c53ab22693"),
        load(Kind.SALE,"sale.lua","5e1f653e2776b4a0fc77d938d82a44afbc032230"),
        load(Kind.CLAIM,"claim.lua","2e13dcb8f6453089da56028b82a994df34c419be"),
        load(Kind.STARTER,"starter.lua","93d7fe1ccc49c5b790c713823f4878b40aff2615"),
        load(Kind.IMPORT_IP,"import_ip.lua","410bc6fb92055f1262625577f7130e3d21664a41"),
        load(Kind.OFFICIAL_CLAN,"official_clan.lua","452327552525afd5d7c134ef8a688e85bc404dc3"),
        load(Kind.DISCORD,"discord.lua","2b1c55605ba1439724c1cf1616e1e4b97a143d10"));
    private static Entry load(Kind kind,String file,String sha) {
        try (InputStream in=RegionSyncScriptRegistry.class.getResourceAsStream("/regionsync-scripts/"+file)) {
            if(in==null) throw new IllegalStateException("missing RegionSync script: "+file);
            byte[] bytes=in.readAllBytes();
            if(!AuctionScriptRegistry.sha1(bytes).equals(sha)) throw new IllegalStateException("RegionSync script hash mismatch: "+file);
            return new Entry(kind,bytes);
        } catch(IOException e){throw new IllegalStateException(e);}
    }
    static Kind identify(byte[] bytes){for(Entry e:SCRIPTS) if(Arrays.equals(e.body,bytes))return e.kind;return null;}
}
