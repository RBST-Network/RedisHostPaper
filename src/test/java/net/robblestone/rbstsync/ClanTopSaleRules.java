package net.robblestone.rbstsync;

final class ClanTopSaleRules {
    private ClanTopSaleRules() {}
    static boolean valid(String period, String cycle, double amount) {
        return period != null && period.matches("diamond-[a-z0-9_-]{1,32}") && cycle != null && !cycle.isBlank() && !cycle.equalsIgnoreCase("legacy") && Double.isFinite(amount) && amount > 0 && amount <= 1.0E15;
    }
    // Atomic period validation, lock verification, score change and sequence assignment.
    static final String LUA = """
        if redis.call('HGET',KEYS[1],'period') ~= ARGV[1] or redis.call('HGET',KEYS[1],'cycle') ~= ARGV[2] then return {} end
        if redis.call('GET',KEYS[4]) ~= ARGV[5] then return {} end
        local value=redis.call('HINCRBYFLOAT',KEYS[2],ARGV[3],ARGV[4])
        local seq=redis.call('INCR',KEYS[3])
        return {value,tostring(seq)}
        """;
}
