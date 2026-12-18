package net.redishost.velocity;

import java.util.List;

/**
 * Result of the embedded Season Velenor Redis compatibility probe.
 *
 * The probe intentionally uses a random, private key prefix and disables AOF logging,
 * then deletes every temporary key before it returns. It validates the exact Redis
 * primitives RBSTRegionSync 1.1.x uses for Bounties and Community Goals.
 */
public record VelenorCompatibilityReport(
        boolean compatible,
        int checksRun,
        int checksPassed,
        List<String> failures
) {
    public VelenorCompatibilityReport {
        failures = failures == null ? List.of() : List.copyOf(failures);
    }

    public String summary() {
        return compatible
                ? "compatible (" + checksPassed + "/" + checksRun + " checks)"
                : "FAILED (" + checksPassed + "/" + checksRun + " checks; " + String.join("; ", failures) + ")";
    }
}
