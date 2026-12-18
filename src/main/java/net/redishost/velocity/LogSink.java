package net.redishost.velocity;

public interface LogSink {
    void info(String message, Object... args);
    void warn(String message, Object... args);
    void error(String message, Throwable throwable);
}
