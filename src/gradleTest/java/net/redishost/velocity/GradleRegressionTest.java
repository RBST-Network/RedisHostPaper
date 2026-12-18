package net.redishost.velocity;

import net.robblestone.rbstsync.ClanR9TcpTest;
import net.robblestone.rbstsync.RegionSync128ExactScriptsTest;
import org.junit.jupiter.api.Test;

/** Runs the existing standalone regression entry points under Gradle. */
final class GradleRegressionTest {
    @Test void auctionScripts() throws Exception { AuctionScriptIntegrationTest.main(new String[0]); }
    @Test void auctionSocket() throws Exception { AuctionScriptTcpTest.main(new String[0]); }
    @Test void clanScripts() throws Exception { ClanScriptIntegrationTest.main(new String[0]); }
    @Test void clanSocket() throws Exception { ClanR9TcpTest.main(new String[0]); }
    @Test void proxyScripts() throws Exception { ProxyScriptIntegrationTest.main(new String[0]); }
    @Test void questScripts() throws Exception { QuestScriptIntegrationTest.main(new String[0]); }
    @Test void exactRegionSyncScripts() throws Exception { RegionSync128ExactScriptsTest.main(new String[0]); }
    @Test void regionSyncIntegration() throws Exception { RegionSync128IntegrationTest.main(new String[0]); }
    @Test void discordClaims() throws Exception { DiscordClaimIntegrationTest.main(new String[0]); }

    // The separate cross-version migration test needs data from the original Velocity build.
}
