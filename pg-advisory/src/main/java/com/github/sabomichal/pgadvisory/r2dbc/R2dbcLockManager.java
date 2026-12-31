package com.github.sabomichal.pgadvisory.r2dbc;

import com.github.sabomichal.pgadvisory.LockFailedException;
import com.github.sabomichal.pgadvisory.LockManager;
import com.github.sabomichal.pgadvisory.LockManagerListener;
import com.github.sabomichal.pgadvisory.LockManagerSettings;
import io.r2dbc.spi.Connection;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.R2dbcNonTransientResourceException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Scheduler;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * {@link LockManager} on one R2DBC connection, serving one operation at a time in submission order.
 * <p>
 * A key is locked in memory against this instance, since session advisory locks are reentrant, and in PostgreSQL by
 * {@code pg_try_advisory_lock} on the id of its row in the lock table.
 * <p>
 * The connection, its queue and its heartbeat form a session. A session found broken within
 * {@link LockManagerSettings#heartbeatInterval()} is replaced, and the operations queued on it end with it: a lock
 * fails, an unlock has nothing left to release.
 */
public final class R2dbcLockManager implements LockManager, AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(R2dbcLockManager.class);

    /**
     * Apart from the work: the shared {@code boundedElastic()} may reuse the thread of cancelled work that still blocks,
     * the {@link LockOutcome.Lost} would then wait for that work.
     */
    private static final Scheduler OUTCOME_SCHEDULER = Schedulers.newBoundedElastic(
            Schedulers.DEFAULT_BOUNDED_ELASTIC_SIZE, Schedulers.DEFAULT_BOUNDED_ELASTIC_QUEUESIZE, "pg-advisory-outcome", 60, true);

    private final ConnectionFactory lockConnectionFactory;
    private final LockManagerSettings settings;
    private final List<LockManagerListener> listeners;
    private final AdvisoryLockDao dao;

    private final Set<String> currentlyProcessingLocks = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean closed = new AtomicBoolean();
    /** Completes once closed and no key is processed. */
    private final Sinks.Empty<Void> allLocksReleased = Sinks.empty();

    private volatile LockSession session;

    /**
     * The lock table must exist, see {@link #create}.
     */
    R2dbcLockManager(ConnectionFactory lockConnectionFactory, LockManagerSettings settings, List<? extends LockManagerListener> listeners) {
        this.lockConnectionFactory = lockConnectionFactory;
        this.settings = settings;
        this.listeners = List.copyOf(listeners);
        this.dao = new AdvisoryLockDao(settings.tableName());
        this.session = createSession();
    }

    /**
     * Verifies the lock table, or creates a missing one when {@link LockManagerSettings#autoCreateSchema()}, then creates
     * the lock manager. Fails when the table is missing.
     *
     * @param lockConnectionFactory unpooled factory of the lock connection
     * @param listeners             called in order, a failing one is logged and does not stop the others
     */
    public static Mono<R2dbcLockManager> create(
            ConnectionFactory lockConnectionFactory, LockManagerSettings settings, List<? extends LockManagerListener> listeners) {
        var dao = new AdvisoryLockDao(settings.tableName());
        return Mono.usingWhen(lockConnectionFactory.create(),
                        connection -> dao.ensureTable(connection, settings.autoCreateSchema()),
                        Connection::close)
                .then(Mono.fromSupplier(() -> new R2dbcLockManager(lockConnectionFactory, settings, listeners)));
    }

    @Override
    public <T> Mono<LockOutcome<T>> tryWithLock(String key, Function<LockHandle, Mono<T>> work) {
        return Mono.usingWhen(
                        Mono.defer(() -> lock(key))
                                // only here, a LockFailedException thrown by the work is an error of the work
                                .onErrorResume(LockFailedException.class, error -> Mono.just(new LockAttempt.Failed(error))),
                        attempt -> switch (attempt) {
                            case LockAttempt.Locked(var handle, _, var session) -> cancelWhenLockLost(session, handle, work)
                                    .contextWrite(context -> context.put(LockHandle.class, handle));
                            case LockAttempt.NoToken(_, var error, _) -> Mono.just(new LockOutcome.Failed<T>(error));
                            case LockAttempt.Failed(var error) -> Mono.just(new LockOutcome.Failed<T>(error));
                            case LockAttempt.Busy(var sameInstance) -> Mono.just(new LockOutcome.Busy<T>(sameInstance));
                        },
                        attempt -> switch (attempt) {
                            case LockAttempt.Locked locked -> unlock(locked);
                            case LockAttempt.NoToken noToken -> release(noToken.session(), noToken.key());
                            case LockAttempt.Failed _, LockAttempt.Busy _ -> Mono.<Void>empty();
                        })
                .doOnNext(outcome -> {
                    switch (outcome) {
                        case LockOutcome.Failed<T>(var error) -> {
                            log.warn("[{}] {}: {}", settings.applicationName(), error.getMessage(), String.valueOf(error.getCause()));
                            checkConnectionOnError(session, error);
                        }
                        case LockOutcome.Lost<T> _ ->
                                log.warn("[{}] Lost the lock of key=[{}], its work was cancelled", settings.applicationName(), key);
                        case LockOutcome.Completed<T> _, LockOutcome.Busy<T> _ -> {
                        }
                    }
                })
                .doOnError(t -> checkConnectionOnError(session, t))
                // a blocking caller would block the thread of the lock connection
                .publishOn(OUTCOME_SCHEDULER);
    }

    /**
     * Rejects new locks, waits for running work and its unlocks up to the shutdown lock timeout, then closes the lock
     * connection and cancels work still running. Keeps waiting when interrupted, the thread stays interrupted.
     */
    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) {
            return;
        }
        signalWhenAllLocksReleased();
        session.close(allLocksReleased.asMono())
                .toFuture()
                // unlike block(), join() keeps waiting when interrupted
                .join();
    }

    /**
     * Ends with {@link LockOutcome.Lost} and cancels {@code work} when {@code session} ends, does not start it when the
     * session has ended already.
     */
    private static <T> Mono<LockOutcome<T>> cancelWhenLockLost(LockSession session, DefaultLockHandle handle, Function<LockHandle, Mono<T>> work) {
        Mono<LockOutcome<T>> lockLost = session.sessionFinished().then(Mono.just(new LockOutcome.Lost<>()));
        var runningWork = Mono.defer(() -> work.apply(handle))
                // blocking work would block the thread of the lock connection
                .subscribeOn(Schedulers.boundedElastic())
                .doOnCancel(handle::cancelWork)
                .<LockOutcome<T>>map(LockOutcome.Completed::new)
                .defaultIfEmpty(new LockOutcome.Completed<>(null));
        // the first one to signal wins and Reactor cancels the other one: this is where lost work gets its cancel signal
        return Mono.firstWithSignal(lockLost, runningWork);
    }

    private Mono<LockAttempt> lock(String key) {
        var started = System.nanoTime();
        // reserve the key before reading closed, close() does the opposite: it either waits for the key, or the lock is rejected here
        var keyReserved = currentlyProcessingLocks.add(key);
        if (closed.get()) {
            if (keyReserved) {
                keyDone(key);
            }
            var error = new LockFailedException("Could not lock key=[" + key + "], the lock manager is closed",
                    new LockSession.SessionFinishedException());
            notifyListeners(listener -> listener.onLockFailed(key, error, since(started)));
            return Mono.error(error);
        }
        if (!keyReserved) {
            log.debug("[{}] Busy key=[{}], held by this instance", settings.applicationName(), key);
            notifyListeners(listener -> listener.onBusy(key, new LockOutcome.Busy<>(true), since(started)));
            return Mono.just(new LockAttempt.Busy(true));
        }
        // no transaction: a failed COMMIT would roll back the INSERT but keep the session advisory lock, leaked until the
        // connection closes. The single INSERT is atomic anyway.
        var session = this.session;
        return session.execute(lockConnection -> lockConnection
                        .flatMap(connection -> dao.createLockRecord(connection, key)
                                .doOnNext(rowsUpdated ->
                                        log.trace(rowsUpdated > 0 ? "[{}] Lock record created key=[{}]" : "[{}] Lock record exists key=[{}]", settings.applicationName(), key))
                                .then(dao.lock(connection, key))
                                .flatMap(acquired -> acquired
                                        ? dao.nextFencingToken(connection, key)
                                        .map(token -> locked(key, token, started, session))
                                        // the lock is held, but issuing its fencing token failed: return a value,
                                        // usingWhen would not release the lock after an error
                                        .onErrorResume(error -> Mono.just(noToken(key, error, started, session)))
                                        : Mono.just(busy(key, started))))
                        .transform(session::resetOnTimeout)
                        .doOnError(error -> {
                            keyDone(key);
                            log.debug("[{}] Lock failed key=[{}]", settings.applicationName(), key, error);
                        })
                        .onErrorMap(error -> new LockFailedException("Could not lock key=[" + key + "]", error))
                        .doOnError(LockFailedException.class, error ->
                                notifyListeners(listener -> listener.onLockFailed(key, error, since(started)))
                        ),
                this::releaseAbandonedLock);
    }

    private void releaseAbandonedLock(LockAttempt attempt) {
        switch (attempt) {
            case LockAttempt.Locked locked -> {
                log.debug("[{}] Releasing key=[{}], caller cancelled before receiving lock", settings.applicationName(), locked.handle().key());
                unlock(locked).subscribe();
            }
            case LockAttempt.NoToken noToken -> {
                release(noToken.session(), noToken.key()).subscribe();
            }
            case LockAttempt.Failed _, LockAttempt.Busy _ -> {
            }
        }
    }

    private Mono<Void> unlock(LockAttempt.Locked locked) {
        return release(locked.session(), locked.handle().key())
                .doOnTerminate(() -> notifyListeners(listener -> listener.onReleased(locked.handle(), since(locked.lockedNanos()))));
    }

    private LockAttempt locked(String key, long fencingToken, long started, LockSession session) {
        var locked = new LockAttempt.Locked(new DefaultLockHandle(key, fencingToken), System.nanoTime(), session);
        log.debug("[{}] Locked key=[{}] fencingToken=[{}]", settings.applicationName(), key, fencingToken);
        notifyListeners(listener -> listener.onLocked(locked.handle(), Duration.ofNanos(locked.lockedNanos() - started)));
        return locked;
    }

    private LockAttempt noToken(String key, Throwable cause, long started, LockSession session) {
        var error = new LockFailedException("Could not lock key=[" + key + "]", cause);
        log.debug("[{}] Lock failed key=[{}], no fencing token, unlocking it again", settings.applicationName(), key, cause);
        notifyListeners(listener -> listener.onLockFailed(key, error, since(started)));
        return new LockAttempt.NoToken(key, error, session);
    }

    private LockAttempt busy(String key, long started) {
        keyDone(key);
        log.debug("[{}] Busy key=[{}], held by another instance", settings.applicationName(), key);
        notifyListeners(listener -> listener.onBusy(key, new LockOutcome.Busy<>(false), since(started)));
        return new LockAttempt.Busy(false);
    }

    /**
     * Unlocks {@code key} on the session that locked it. A failed unlock is repeated with a backoff at the end of the
     * queue, until it succeeds or the session ends and takes the lock along. The key stays busy until then.
     */
    private Mono<Void> release(LockSession session, String key) {
        return session.execute(lockConnection -> lockConnection
                        .flatMap(connection -> dao.unlock(connection, key))
                        .transform(session::resetOnTimeout)
                        // the lock went with the ended session
                        .onErrorResume(LockSession.SessionFinishedException.class, _ -> Mono.just(false)))
                .retryWhen(Retry.backoff(Long.MAX_VALUE, settings.unlockRetryMinBackoff())
                        .maxBackoff(settings.unlockRetryMaxBackoff())
                        .doBeforeRetry(signal -> unlockFailed(session, key, signal)))
                // outside the task, safe: usingWhen and releaseAbandonedLock never cancel a release
                .doOnNext(unlocked -> {
                    if (unlocked) {
                        log.debug("[{}] Unlocked key=[{}]", settings.applicationName(), key);
                    } else {
                        log.warn("[{}] Unlock found key=[{}] already released, the lock connection was re-created or the row of the key deleted", settings.applicationName(), key);
                    }
                    keyDone(key);
                })
                .then();
    }

    private void keyDone(String key) {
        currentlyProcessingLocks.remove(key);
        signalWhenAllLocksReleased();
    }

    private void signalWhenAllLocksReleased() {
        if (closed.get() && currentlyProcessingLocks.isEmpty()) {
            allLocksReleased.tryEmitEmpty();
        }
    }

    private void unlockFailed(LockSession session, String key, Retry.RetrySignal signal) {
        if (signal.totalRetries() == 0) {
            log.warn("[{}] Unlock failed key=[{}], repeating it until it succeeds, the key stays busy on this instance", settings.applicationName(), key, signal.failure());
        } else {
            log.debug("[{}] Unlock failed again key=[{}]", settings.applicationName(), key, signal.failure());
        }
        checkConnectionOnError(session, signal.failure());
    }

    private static void checkConnectionOnError(LockSession session, Throwable error) {
        // a session that has not connected yet has nothing to check
        if (session.connected() && rootCause(error) instanceof R2dbcNonTransientResourceException) {
            session.checkAndResetConnection().subscribe();
        }
    }

    private LockSession createSession() {
        return new LockSession(lockConnectionFactory, dao, settings, this::replaceSession);
    }

    private void replaceSession() {
        // a failed connect lost no locks
        if (session.connected()) {
            log.warn("[{}] Lock connection is broken, re-creating it, all its locks are lost", settings.applicationName());
            // running work is cancelled after this, its key stays registered until then
            notifyListeners(LockManagerListener::onConnectionReset);
        }
        var nextSession = createSession();
        session = nextSession;
        // close() sets closed before reading the session, so one of the two closes the new one
        if (closed.get()) {
            nextSession.close(Mono.empty()).subscribe();
        }
    }

    private void notifyListeners(Consumer<LockManagerListener> callback) {
        for (var listener : listeners) {
            try {
                callback.accept(listener);
            } catch (RuntimeException e) {
                log.warn("[{}] Listener [{}] failed", settings.applicationName(), listener, e);
            }
        }
    }

    private static Duration since(long startedNanos) {
        return Duration.ofNanos(System.nanoTime() - startedNanos);
    }

    private static Throwable rootCause(Throwable error) {
        var cause = error;
        while (cause.getCause() != null && cause.getCause() != cause) {
            cause = cause.getCause();
        }
        return cause;
    }

    /**
     * Result of {@link #lock}: locked, locked without a fencing token, not locked because of an error, or busy.
     */
    private sealed interface LockAttempt {

        /**
         * {@code lockedNanos} from {@link System#nanoTime()} for the hold time, {@code session} holds the lock and alone
         * can release it.
         */
        record Locked(DefaultLockHandle handle, long lockedNanos, LockSession session) implements LockAttempt {
        }

        /**
         * Locked, but without a fencing token. The work does not run, {@code tryWithLock} returns {@code error} once
         * the lock is released.
         */
        record NoToken(String key, LockFailedException error, LockSession session) implements LockAttempt {
        }

        /**
         * Not locked because of {@code error}. Nothing to release.
         */
        record Failed(LockFailedException error) implements LockAttempt {
        }

        /**
         * Locked by this instance when {@code sameInstance}, otherwise by another one. Nothing to release.
         */
        record Busy(boolean sameInstance) implements LockAttempt {
        }
    }
}
