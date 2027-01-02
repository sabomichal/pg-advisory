package com.github.sabomichal.pgfence.r2dbc;

import com.github.sabomichal.pgfence.LockManagerSettings;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.R2dbcNonTransientResourceException;
import io.r2dbc.spi.ValidationDepth;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * One lock connection with its queue and heartbeat. A session that broke or failed to connect ends with the operations
 * queued on it, and the lock manager replaces it.
 */
final class LockSession {

    private static final Logger log = LoggerFactory.getLogger(LockSession.class);

    private final SingleConnectionFactory connectionFactory;
    private final LockManagerSettings settings;
    private final Runnable onReset;
    private final SerialExecutor executor = new SerialExecutor();
    private final AtomicBoolean finished = new AtomicBoolean();
    private final Sinks.Empty<Void> sessionFinished = Sinks.empty();
    private final Disposable heartbeat;

    /**
     * @param onReset called once when found broken or failed to connect, after the connection was closed
     */
    LockSession(ConnectionFactory lockConnectionFactory, AdvisoryLockDao dao, LockManagerSettings settings, Runnable onReset) {
        this.connectionFactory = new SingleConnectionFactory(
                lockConnectionFactory,
                connection -> dao.setApplicationName(connection, settings.applicationName())
                        .then(dao.setIdleSessionTimeout(connection, idleSessionTimeout(settings)))
                        .then(Mono.from(connection.setLockWaitTimeout(settings.lockWaitTimeout()))));
        this.settings = settings;
        this.onReset = onReset;
        this.heartbeat = startHeartbeat();
    }

    /**
     * Runs {@code task} in submission order, also when the caller cancels. Its connection fails with
     * {@link SessionFinishedException} once the session ended, and a task submitted after that runs at once, outside the
     * queue. Handle errors inside the task when they matter after a cancel.
     */
    <T> Mono<T> execute(Function<Mono<Connection>, Mono<T>> task) {
        return execute(task, _ -> {
        });
    }

    /**
     * Like {@link #execute(Function)}, passes a value the caller cancelled before receiving to {@code onAbandoned}.
     */
    <T> Mono<T> execute(Function<Mono<Connection>, Mono<T>> task, Consumer<T> onAbandoned) {
        return Mono.defer(() -> finished.get()
                ? task.apply(Mono.error(new SessionFinishedException()))
                : executor.submit(() -> task.apply(createConnection()), onAbandoned));
    }

    /**
     * Resets the session when {@code operation} does not answer in time, it would block the queue. Apply it inside the
     * task, so that the time in the queue does not count and the task handles the {@link SessionFinishedException}.
     */
    <T> Mono<T> resetOnTimeout(Mono<T> operation) {
        return operation.timeout(settings.connectionLivenessTimeout(), Mono.error(() -> {
            var error = new SessionFinishedException("The lock connection did not answer within [" + settings.connectionLivenessTimeout() + "]");
            finishSession(error);
            return error;
        }));
    }

    /**
     * Validates the lock connection and resets the session when it is broken. Run by the heartbeat and after a
     * non-transient error.
     */
    Mono<Void> checkAndResetConnection() {
        // reset within the task, so the tasks queued behind it find the session ended
        return execute(lockConnection -> lockConnection
                .flatMap(connection -> Mono.from(connection.validate(ValidationDepth.REMOTE)))
                .transform(this::resetOnTimeout)
                .flatMap(valid -> valid ? Mono.<Void>empty() : Mono.error(new ConnectionValidationException()))
                .doOnError(R2dbcNonTransientResourceException.class, this::finishSession)
                .doOnError(ConnectionValidationException.class, this::finishSession)
                // the session was reset, nothing left to check
                .onErrorResume(_ -> finished.get(), _ -> Mono.empty()));
    }

    /**
     * Ends the session after {@code allLocksReleased} and the queued tasks, or after the shutdown grace period at the latest.
     * The heartbeat runs until then. Not a reset, {@code onReset} is not called.
     */
    Mono<Void> close(Mono<Void> allLocksReleased) {
        return allLocksReleased.then(executor.submit(this::destroy))
                .timeout(settings.shutdownGracePeriod(), Mono.defer(() -> {
                    log.warn("[{}] Running work or its unlocks did not finish within [{}], closing the lock connection anyway, its locks are lost",
                            settings.applicationName(), settings.shutdownGracePeriod());
                    return destroy();
                }));
    }

    /**
     * Completes when the session ends, its locks still held are lost. At once when it has ended already.
     */
    Mono<Void> sessionFinished() {
        return sessionFinished.asMono();
    }

    /**
     * True once the session had a usable connection, only then it could hold locks.
     */
    boolean connected() {
        return connectionFactory.connected();
    }

    private Mono<Connection> createConnection() {
        return Mono.defer(() -> finished.get()
                ? Mono.error(new SessionFinishedException())
                : connectionFactory.create()
                        // a failed connect is cached, only a new session can try again;
                        // an established connection may hold locks, it is validated first
                        .doOnError(_ -> !connected(), this::finishSession));
    }

    private void finishSession(Throwable error) {
        if (finished.compareAndSet(false, true)) {
            if (!connected()) {
                log.warn("[{}] Could not connect the lock connection, the next lock or heartbeat tries again: {}",
                        settings.applicationName(), error.toString());
            }
            heartbeat.dispose();
            connectionFactory.destroy().subscribe();
            onReset.run();
            // after the replacement, so that cancelled work can lock again right away
            sessionFinished.tryEmitEmpty();
        }
    }

    private Mono<Void> destroy() {
        finished.set(true);
        heartbeat.dispose();
        // before the connection closes and another instance can lock the keys
        sessionFinished.tryEmitEmpty();
        return connectionFactory.destroy();
    }

    /**
     * How long PostgreSQL keeps the locks of an instance it no longer hears from. This instance counts a silent connection
     * as broken after one heartbeat interval and the liveness timeout, the second interval keeps PostgreSQL from being first.
     */
    private static Duration idleSessionTimeout(LockManagerSettings settings) {
        return settings.connectionLivenessTimeout().plus(settings.heartbeatInterval().multipliedBy(2));
    }

    private Disposable startHeartbeat() {
        return checkAndResetConnection()
                .doOnError(error -> log.warn("[{}] Heartbeat of the lock connection failed", settings.applicationName(), error))
                .onErrorComplete()
                .delaySubscription(settings.heartbeatInterval())
                .repeat()
                .subscribe();
    }

    static final class SessionFinishedException extends RuntimeException {
        SessionFinishedException() {
            this("The lock session ended before the operation ran");
        }

        SessionFinishedException(String message) {
            super(message);
        }
    }

    private static class ConnectionValidationException extends RuntimeException {
        ConnectionValidationException() {
            super("The lock connection failed its validation");
        }
    }
}
