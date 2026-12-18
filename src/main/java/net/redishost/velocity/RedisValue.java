package net.redishost.velocity;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public sealed interface RedisValue extends Serializable permits RedisValue.StringVal, RedisValue.HashVal, RedisValue.SetVal, RedisValue.ZSetVal, RedisValue.ListVal {
    String type();
    long approxBytes();
    RedisValue copy();

    final class StringVal implements RedisValue {
        public byte[] value;
        public StringVal(byte[] value) { this.value = value == null ? new byte[0] : Arrays.copyOf(value, value.length); }
        public StringVal(String value) { this(value == null ? new byte[0] : value.getBytes(StandardCharsets.ISO_8859_1)); }
        public String type() { return "string"; }
        public long approxBytes() { return 64L + value.length; }
        public RedisValue copy() { return new StringVal(value); }
    }

    final class HashVal implements RedisValue {
        public final ConcurrentHashMap<String, String> map = new ConcurrentHashMap<>();
        public String type() { return "hash"; }
        public long approxBytes() {
            long n = 96;
            for (Map.Entry<String, String> e : map.entrySet()) n += 64L + e.getKey().length() * 2L + e.getValue().length() * 2L;
            return n;
        }
        public RedisValue copy() {
            HashVal h = new HashVal();
            h.map.putAll(map);
            return h;
        }
    }

    final class SetVal implements RedisValue {
        public final Set<String> set = ConcurrentHashMap.newKeySet();
        public String type() { return "set"; }
        public long approxBytes() {
            long n = 96;
            for (String s : set) n += 64L + s.length() * 2L;
            return n;
        }
        public RedisValue copy() {
            SetVal s = new SetVal();
            s.set.addAll(set);
            return s;
        }
    }

    final class ZSetVal implements RedisValue {
        public final ConcurrentHashMap<String, Double> map = new ConcurrentHashMap<>();
        public String type() { return "zset"; }
        public long approxBytes() {
            long n = 96;
            for (String s : map.keySet()) n += 72L + s.length() * 2L;
            return n;
        }
        public RedisValue copy() {
            ZSetVal z = new ZSetVal();
            z.map.putAll(map);
            return z;
        }
        public List<Map.Entry<String, Double>> sorted(boolean reverse) {
            ArrayList<Map.Entry<String, Double>> list = new ArrayList<>(map.entrySet());
            list.sort((a, b) -> {
                int c = Double.compare(a.getValue(), b.getValue());
                if (reverse) c = -c;
                if (c != 0) return c;
                return a.getKey().compareTo(b.getKey());
            });
            return list;
        }
    }

    final class ListVal implements RedisValue {
        public final ArrayList<String> list = new ArrayList<>();
        public String type() { return "list"; }
        public long approxBytes() {
            long n = 96;
            for (String s : list) n += 64L + s.length() * 2L;
            return n;
        }
        public RedisValue copy() {
            ListVal l = new ListVal();
            l.list.addAll(list);
            return l;
        }
    }
}
