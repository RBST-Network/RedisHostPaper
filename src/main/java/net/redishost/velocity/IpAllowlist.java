package net.redishost.velocity;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * Immutable numeric IP/CIDR allowlist.
 *
 * <p>Hostnames are deliberately rejected so an allowlist can never change because
 * of DNS. Both exact addresses and CIDR ranges are accepted. IPv4-mapped IPv6
 * addresses are normalized to IPv4 before matching.</p>
 */
public final class IpAllowlist {
    private final List<Rule> rules;
    private final List<String> configuredEntries;

    private IpAllowlist(List<Rule> rules, List<String> configuredEntries) {
        this.rules = List.copyOf(rules);
        this.configuredEntries = List.copyOf(configuredEntries);
    }

    public static IpAllowlist parse(Iterable<String> entries) {
        ArrayList<Rule> rules = new ArrayList<>();
        ArrayList<String> configured = new ArrayList<>();

        for (String raw : entries) {
            if (raw == null) continue;
            String entry = raw.trim();
            if (entry.isEmpty()) continue;

            Rule rule = parseRule(entry);
            rules.add(rule);
            configured.add(entry);
        }

        return new IpAllowlist(rules, configured);
    }

    public boolean enabled() {
        return !rules.isEmpty();
    }

    public int size() {
        return rules.size();
    }

    public List<String> entries() {
        return Collections.unmodifiableList(configuredEntries);
    }

    public boolean allows(InetAddress address) {
        if (!enabled()) return true;
        if (address == null) return false;

        byte[] candidate = normalizedBytes(address);
        for (Rule rule : rules) {
            if (rule.matches(candidate)) return true;
        }
        return false;
    }

    private static Rule parseRule(String entry) {
        String addressPart = entry;
        Integer prefix = null;

        int slash = entry.lastIndexOf('/');
        if (slash >= 0) {
            if (slash == 0 || slash == entry.length() - 1 || entry.indexOf('/') != slash) {
                throw new IllegalArgumentException("Invalid allowed IP/CIDR entry: " + entry);
            }
            addressPart = entry.substring(0, slash).trim();
            try {
                prefix = Integer.parseInt(entry.substring(slash + 1).trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Invalid CIDR prefix in allowed IP entry: " + entry, e);
            }
        }

        if (!looksNumericAddress(addressPart)) {
            throw new IllegalArgumentException("Allowed IP entries must be numeric IP addresses or CIDRs, not hostnames: " + entry);
        }

        final InetAddress parsed;
        try {
            parsed = InetAddress.getByName(stripIpv6Brackets(addressPart));
        } catch (UnknownHostException e) {
            throw new IllegalArgumentException("Invalid allowed IP/CIDR entry: " + entry, e);
        }

        byte[] bytes = normalizedBytes(parsed);
        int bitLength = bytes.length * 8;
        int effectivePrefix = prefix == null ? bitLength : prefix;
        if (effectivePrefix < 0 || effectivePrefix > bitLength) {
            throw new IllegalArgumentException("CIDR prefix out of range for allowed IP entry: " + entry);
        }

        byte[] network = bytes.clone();
        maskHostBits(network, effectivePrefix);
        return new Rule(network, effectivePrefix);
    }

    private static String stripIpv6Brackets(String value) {
        String s = value.trim();
        if (s.length() >= 2 && s.charAt(0) == '[' && s.charAt(s.length() - 1) == ']') {
            return s.substring(1, s.length() - 1);
        }
        return s;
    }

    private static boolean looksNumericAddress(String raw) {
        String value = stripIpv6Brackets(raw).toLowerCase(Locale.ROOT);
        if (value.isEmpty()) return false;

        if (value.indexOf(':') >= 0) {
            for (int i = 0; i < value.length(); i++) {
                char c = value.charAt(i);
                if ((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || c == ':' || c == '.') continue;
                return false;
            }
            return true;
        }

        String[] octets = value.split("\\.", -1);
        if (octets.length != 4) return false;
        for (String octet : octets) {
            if (octet.isEmpty() || octet.length() > 3) return false;
            for (int i = 0; i < octet.length(); i++) {
                if (!Character.isDigit(octet.charAt(i))) return false;
            }
            try {
                int number = Integer.parseInt(octet);
                if (number < 0 || number > 255) return false;
            } catch (NumberFormatException e) {
                return false;
            }
        }
        return true;
    }

    private static byte[] normalizedBytes(InetAddress address) {
        byte[] bytes = address.getAddress();
        if (bytes.length == 16 && isIpv4Mapped(bytes)) {
            byte[] ipv4 = new byte[4];
            System.arraycopy(bytes, 12, ipv4, 0, 4);
            return ipv4;
        }
        return bytes;
    }

    private static boolean isIpv4Mapped(byte[] bytes) {
        if (bytes.length != 16) return false;
        for (int i = 0; i < 10; i++) {
            if (bytes[i] != 0) return false;
        }
        return bytes[10] == (byte) 0xff && bytes[11] == (byte) 0xff;
    }

    private static void maskHostBits(byte[] bytes, int prefixBits) {
        int fullBytes = prefixBits / 8;
        int remainder = prefixBits % 8;

        if (fullBytes < bytes.length && remainder != 0) {
            int mask = 0xff << (8 - remainder);
            bytes[fullBytes] = (byte) (bytes[fullBytes] & mask);
            fullBytes++;
        }

        for (int i = fullBytes; i < bytes.length; i++) {
            bytes[i] = 0;
        }
    }

    private record Rule(byte[] network, int prefixBits) {
        private boolean matches(byte[] candidate) {
            if (candidate.length != network.length) return false;

            int fullBytes = prefixBits / 8;
            int remainder = prefixBits % 8;
            for (int i = 0; i < fullBytes; i++) {
                if (candidate[i] != network[i]) return false;
            }

            if (remainder == 0) return true;
            int mask = 0xff << (8 - remainder);
            return (candidate[fullBytes] & mask) == (network[fullBytes] & mask);
        }
    }
}
