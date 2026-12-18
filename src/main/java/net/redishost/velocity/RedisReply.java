package net.redishost.velocity;

import java.util.List;

public final class RedisReply {
    private final byte[] bytes;
    private final boolean error;

    private RedisReply(byte[] bytes, boolean error) {
        this.bytes = bytes;
        this.error = error;
    }

    public byte[] bytes() { return bytes; }
    public boolean isError() { return error; }

    public static RedisReply simple(String s) { return new RedisReply(Resp.simple(s), false); }
    public static RedisReply error(String s) { return new RedisReply(Resp.error(s), true); }
    public static RedisReply integer(long n) { return new RedisReply(Resp.integer(n), false); }
    public static RedisReply bulk(String s) { return new RedisReply(Resp.bulk(s), false); }
    public static RedisReply bulkBytes(byte[] b) { return new RedisReply(Resp.bulk(b), false); }
    public static RedisReply array(List<String> values) { return new RedisReply(Resp.array(values), false); }
    public static RedisReply raw(byte[] bytes) { return new RedisReply(bytes, false); }
}
