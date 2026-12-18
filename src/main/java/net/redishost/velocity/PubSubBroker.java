package net.redishost.velocity;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public final class PubSubBroker {
    private final ConcurrentHashMap<String, Set<ClientSession>> subscribers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Set<ClientSession>> patternSubscribers = new ConcurrentHashMap<>();
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong failedDeliveries = new AtomicLong();

    public int subscribe(ClientSession client, String channel) {
        subscribers.computeIfAbsent(channel, k -> ConcurrentHashMap.newKeySet()).add(client);
        client.channels().add(channel);
        return client.channels().size() + client.patterns().size();
    }

    public int unsubscribe(ClientSession client, String channel) {
        Set<ClientSession> set = subscribers.get(channel);
        if (set != null) {
            set.remove(client);
            if (set.isEmpty()) subscribers.remove(channel, set);
        }
        client.channels().remove(channel);
        return client.channels().size() + client.patterns().size();
    }

    public int psubscribe(ClientSession client, String pattern) {
        patternSubscribers.computeIfAbsent(pattern, k -> ConcurrentHashMap.newKeySet()).add(client);
        client.patterns().add(pattern);
        return client.channels().size() + client.patterns().size();
    }

    public int punsubscribe(ClientSession client, String pattern) {
        Set<ClientSession> set = patternSubscribers.get(pattern);
        if (set != null) {
            set.remove(client);
            if (set.isEmpty()) patternSubscribers.remove(pattern, set);
        }
        client.patterns().remove(pattern);
        return client.channels().size() + client.patterns().size();
    }

    public void remove(ClientSession client) {
        for (String ch : new ArrayList<>(client.channels())) unsubscribe(client, ch);
        for (String pat : new ArrayList<>(client.patterns())) punsubscribe(client, pat);
    }

    public long publish(String channel, byte[] message) {
        long sent = 0;

        Set<ClientSession> set = subscribers.get(channel);
        if (set != null && !set.isEmpty()) {
            for (ClientSession c : set) {
                byte[] payload = Resp.pubSubMessage("message", channel, message, c.protocolVersion() == 3);
                if (deliver(c, payload)) sent++;
            }
        }

        for (Map.Entry<String, Set<ClientSession>> entry : patternSubscribers.entrySet()) {
            String pattern = entry.getKey();
            if (!matchesPattern(pattern, channel)) continue;
            for (ClientSession c : entry.getValue()) {
                List<byte[]> parts = List.of(Resp.bulk("pmessage"), Resp.bulk(pattern), Resp.bulk(channel), Resp.bulk(message));
                byte[] payload = c.protocolVersion() == 3 ? Resp.push(parts) : Resp.mixedArray(parts);
                if (deliver(c, payload)) sent++;
            }
        }

        published.incrementAndGet();
        return sent;
    }

    private boolean deliver(ClientSession client, byte[] payload) {
        if (client.closed()) {
            remove(client);
            return false;
        }
        try {
            client.sendRaw(payload);
            return true;
        } catch (IOException ignored) {
            failedDeliveries.incrementAndGet();
            client.close();
            remove(client);
            return false;
        }
    }

    private boolean matchesPattern(String pattern, String channel) {
        if (pattern.equals("*")) return true;
        StringBuilder regex = new StringBuilder();
        for (int i = 0; i < pattern.length(); i++) {
            char ch = pattern.charAt(i);
            if (ch == '*') regex.append(".*");
            else if (ch == '?') regex.append('.');
            else regex.append(java.util.regex.Pattern.quote(String.valueOf(ch)));
        }
        return channel.matches(regex.toString());
    }

    public long publishedMessages() { return published.get(); }
    public long failedDeliveries() { return failedDeliveries.get(); }
    public int subscriptionCount() {
        int n = 0;
        for (Set<ClientSession> set : subscribers.values()) n += set.size();
        for (Set<ClientSession> set : patternSubscribers.values()) n += set.size();
        return n;
    }
}
