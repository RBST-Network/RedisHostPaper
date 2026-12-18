package net.redishost.velocity;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

public final class Resp {
    private Resp() {}

    public record Arg(byte[] bytes) {
        public Arg {
            if (bytes == null) bytes = new byte[0];
            else bytes = Arrays.copyOf(bytes, bytes.length);
        }

        public String text() {
            return new String(bytes, StandardCharsets.ISO_8859_1);
        }

        public byte[] copyBytes() {
            return Arrays.copyOf(bytes, bytes.length);
        }
    }

    public record Command(List<Arg> args) {
        public Command {
            args = List.copyOf(args);
        }

        public int size() {
            return args.size();
        }

        public boolean isEmpty() {
            return args.isEmpty();
        }

        public Arg arg(int index) {
            return args.get(index);
        }

        public String text(int index) {
            return args.get(index).text();
        }

        public byte[] bytes(int index) {
            return args.get(index).copyBytes();
        }

        public List<String> strings() {
            ArrayList<String> out = new ArrayList<>(args.size());
            for (Arg arg : args) out.add(arg.text());
            return out;
        }
    }

    public static Command commandFromStrings(List<String> args) {
        ArrayList<Arg> out = new ArrayList<>(args.size());
        for (String s : args) out.add(new Arg((s == null ? "" : s).getBytes(StandardCharsets.ISO_8859_1)));
        return new Command(out);
    }

    public static Command readCommand(InputStream in) throws IOException {
        int first = in.read();
        if (first < 0) return null;
        if (first == '*') {
            int count = parseInt(readLine(in));
            if (count < 0) throw new IOException("Invalid RESP array count");
            ArrayList<Arg> args = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                int type = in.read();
                if (type == '$') {
                    int len = parseInt(readLine(in));
                    if (len < 0) {
                        args.add(new Arg(new byte[0]));
                        continue;
                    }
                    byte[] b = in.readNBytes(len);
                    if (b.length != len) throw new EOFException("Unexpected EOF in bulk string");
                    expectCrLf(in);
                    args.add(new Arg(b));
                } else if (type == ':') {
                    args.add(new Arg(readLine(in).getBytes(StandardCharsets.ISO_8859_1)));
                } else if (type == '+') {
                    args.add(new Arg(readLine(in).getBytes(StandardCharsets.ISO_8859_1)));
                } else {
                    throw new IOException("Unsupported RESP argument type: " + (char) type);
                }
            }
            return new Command(args);
        }
        String line = ((char) first) + readLine(in);
        return commandFromStrings(parseInline(line));
    }

    private static List<String> parseInline(String line) {
        List<String> out = new ArrayList<>();
        StringBuilder b = new StringBuilder();
        boolean quoted = false;
        char q = 0;
        for (int i = 0; i < line.length(); i++) {
            char c = line.charAt(i);
            if ((c == '"' || c == '\'') && (i == 0 || line.charAt(i - 1) != '\\')) {
                if (!quoted) { quoted = true; q = c; }
                else if (q == c) quoted = false;
                continue;
            }
            if (!quoted && Character.isWhitespace(c)) {
                if (b.length() > 0) { out.add(b.toString()); b.setLength(0); }
            } else {
                b.append(c);
            }
        }
        if (b.length() > 0) out.add(b.toString());
        return out;
    }

    public static String readLine(InputStream in) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        int prev = -1;
        while (true) {
            int c = in.read();
            if (c < 0) throw new EOFException("Unexpected EOF while reading line");
            if (prev == '\r' && c == '\n') {
                byte[] bytes = out.toByteArray();
                return new String(bytes, 0, Math.max(0, bytes.length - 1), StandardCharsets.ISO_8859_1);
            }
            out.write(c);
            prev = c;
        }
    }

    private static void expectCrLf(InputStream in) throws IOException {
        int r = in.read();
        int n = in.read();
        if (r != '\r' || n != '\n') throw new IOException("Expected CRLF");
    }

    private static int parseInt(String s) throws IOException {
        try { return Integer.parseInt(s.trim()); }
        catch (Exception e) { throw new IOException("Invalid integer: " + s, e); }
    }

    public static byte[] simple(String s) { return ("+" + s + "\r\n").getBytes(StandardCharsets.UTF_8); }
    public static byte[] error(String s) { return ("-" + s + "\r\n").getBytes(StandardCharsets.UTF_8); }
    public static byte[] integer(long n) { return (":" + n + "\r\n").getBytes(StandardCharsets.UTF_8); }

    public static byte[] bulk(String s) {
        if (s == null) return "$-1\r\n".getBytes(StandardCharsets.UTF_8);
        return bulk(s.getBytes(StandardCharsets.ISO_8859_1));
    }

    public static byte[] bulk(byte[] b) {
        if (b == null) return "$-1\r\n".getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream out = new ByteArrayOutputStream(b.length + 32);
        try {
            out.write(("$" + b.length + "\r\n").getBytes(StandardCharsets.UTF_8));
            out.write(b);
            out.write("\r\n".getBytes(StandardCharsets.UTF_8));
        } catch (IOException ignored) {}
        return out.toByteArray();
    }

    public static byte[] array(List<String> values) {
        if (values == null) return "*-1\r\n".getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream out = new ByteArrayOutputStream(64 + values.size() * 16);
        try {
            out.write(("*" + values.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
            for (String s : values) out.write(bulk(s));
        } catch (IOException ignored) {}
        return out.toByteArray();
    }

    public static byte[] bulkArrayBytes(List<byte[]> values) {
        if (values == null) return "*-1\r\n".getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream out = new ByteArrayOutputStream(64 + values.size() * 16);
        try {
            out.write(("*" + values.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
            for (byte[] value : values) out.write(bulk(value));
        } catch (IOException ignored) {}
        return out.toByteArray();
    }

    public static byte[] mixedArray(List<byte[]> encoded) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        try {
            out.write(("*" + encoded.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
            for (byte[] b : encoded) out.write(b);
        } catch (IOException ignored) {}
        return out.toByteArray();
    }


    public static byte[] push(List<byte[]> encoded) {
        ByteArrayOutputStream out = new ByteArrayOutputStream(64);
        try {
            out.write((">" + encoded.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
            for (byte[] b : encoded) out.write(b);
        } catch (IOException ignored) {}
        return out.toByteArray();
    }

    public static byte[] map(List<byte[]> encodedKeyValues) {
        if ((encodedKeyValues.size() & 1) != 0) throw new IllegalArgumentException("RESP3 map requires key/value pairs");
        ByteArrayOutputStream out = new ByteArrayOutputStream(96);
        try {
            out.write(("%" + (encodedKeyValues.size() / 2) + "\r\n").getBytes(StandardCharsets.UTF_8));
            for (byte[] b : encodedKeyValues) out.write(b);
        } catch (IOException ignored) {}
        return out.toByteArray();
    }

    public static byte[] helloMap(long clientId, int protocolVersion) {
        return map(List.of(
                bulk("server"), bulk("redishost"),
                bulk("version"), bulk("1.1.11-velenor"),
                bulk("proto"), integer(protocolVersion),
                bulk("id"), integer(clientId),
                bulk("mode"), bulk("standalone"),
                bulk("role"), bulk("master"),
                bulk("modules"), mixedArray(List.of())
        ));
    }

    public static byte[] integerArray(List<String> values) {
        if (values == null) return "*-1\r\n".getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream out = new ByteArrayOutputStream(64 + values.size() * 16);
        try {
            out.write(("*" + values.size() + "\r\n").getBytes(StandardCharsets.UTF_8));
            for (String s : values) out.write(integer(Long.parseLong(s)));
        } catch (IOException ignored) {}
        return out.toByteArray();
    }

    public static byte[] scanResult(String cursor, List<String> keys) {
        return mixedArray(List.of(bulk(cursor), array(keys)));
    }

    public static byte[] pubSubMessage(String kind, String channel, byte[] payload, boolean resp3) {
        List<byte[]> parts = List.of(bulk(kind), bulk(channel), bulk(payload));
        return resp3 ? push(parts) : mixedArray(parts);
    }

    public static byte[] pubSubMessage(String kind, String channel, String payload, boolean resp3) {
        return pubSubMessage(kind, channel, payload == null ? null : payload.getBytes(StandardCharsets.ISO_8859_1), resp3);
    }
}
