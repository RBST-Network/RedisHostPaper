package net.robblestone.rbstsync;
import java.nio.file.*;
import java.util.*;
public final class RegionSync128ExactScriptsTest {
    public static void main(String[] args)throws Exception{
        Map<String,String> fixtures=Map.ofEntries(
            Map.entry("regionsync-scripts/prepare.lua",ClanTopRecoveryRules.PREPARE),Map.entry("regionsync-scripts/absolute.lua",ClanTopRecoveryRules.ABSOLUTE),Map.entry("regionsync-scripts/delta.lua",ClanTopRecoveryRules.DELTA),Map.entry("regionsync-scripts/unlock.lua",ClanTopRecoveryRules.UNLOCK),Map.entry("regionsync-scripts/sale.lua",ClanTopSaleRules.LUA),Map.entry("regionsync-scripts/claim.lua",RewardReceiptRules.CLAIM),Map.entry("regionsync-scripts/discord.lua",RewardReceiptRules.DISCORD),Map.entry("regionsync-scripts/starter.lua",RewardReceiptRules.STARTER),Map.entry("regionsync-scripts/import_ip.lua",RewardReceiptRules.IMPORT_IP),Map.entry("regionsync-scripts/official_clan.lua",RewardReceiptRules.OFFICIAL_CLAN),Map.entry("quest-scripts/clan_credit.lua",QuestCreditRules.LUA),Map.entry("quest-scripts/currency_credit.lua",QuestCurrencyRules.CREDIT_LUA),Map.entry("quest-scripts/player_snapshot_128.lua",QuestCurrencyRules.SNAPSHOT_LUA));
        for(var e:fixtures.entrySet())if(!Arrays.equals(Files.readAllBytes(Path.of("src/main/resources",e.getKey())),e.getValue().getBytes(java.nio.charset.StandardCharsets.UTF_8)))throw new AssertionError(e.getKey()+" mismatch");
        System.out.println("PASS: "+fixtures.size()+" exact RegionSync 1.2.8 compiled Java script constants");
    }
}
