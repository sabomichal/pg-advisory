package com.github.sabomichal.pgadvisory.r2dbc;

import com.github.sabomichal.pgadvisory.*;
import com.github.sabomichal.pgadvisory.LockManager.LockHandle;
import com.github.sabomichal.pgadvisory.LockManager.LockOutcome;
import io.r2dbc.spi.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.github.sabomichal.pgadvisory.TestPostgres.await;
import static com.github.sabomichal.pgadvisory.TestPostgres.execute;
import static com.github.sabomichal.pgadvisory.TestPostgres.terminateConnections;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@TestInstance(TestInstance.Lifecycle.PER_CLASS)
class R2dbcLockManagerTest {

    private static final Logger log = LoggerFactory.getLogger(R2dbcLockManagerTest.class);

    private final List<R2dbcLockManager> lockManagers = new ArrayList<>();

    @AfterEach
    void closeLockManagers() {
        lockManagers.forEach(R2dbcLockManager::close);
        lockManagers.clear();
    }

    @Test
    void locksMultipleKeys() {
        var lockManager = lockManager(settings("A"));
        var keys = Flux.range(0, 10).map(_ -> newKey()).collectList().block();

        var outcomes = await(Flux.fromIterable(keys)
                .flatMap(key -> lockManager.tryWithLock(key, handle -> Mono.just(handle.key()).delayElement(Duration.ofMillis(10))))
                .collectList());

        assertThat(outcomes).containsExactlyInAnyOrderElementsOf(completed(keys));
    }

    @Test
    void lockIsNotReentrant() {
        var lockManager = lockManager(settings("A"));
        var key = newKey();
        var holder = hold(lockManager, key);

        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Busy<>(true));
        var other = newKey();
        assertThat(lockAndUnlock(lockManager, other)).isEqualTo(new LockOutcome.Completed<>(other));

        holder.release();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void anotherInstanceCannotLockTheKey() {
        var a = lockManager(settings("A"));
        var b = lockManager(settings("B"));
        var key = newKey();
        var holder = hold(a, key);

        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Busy<>(false));

        holder.release();
        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void workGetsItsHandleAlsoInTheReactorContext() {
        var lockManager = lockManager(settings("A"));
        var key = newKey();

        var outcome = await(lockManager.tryWithLock(key, handle -> LockHandle.current()
                .doOnNext(current -> assertThat(current).isSameAs(handle))
                .map(LockHandle::key)));

        assertThat(outcome).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(await(LockHandle.current())).isNull();
    }

    @Test
    void callsOnLockBeforeAndOnFinallyAfterTheWork() {
        var lockManager = lockManager(settings("A"));
        var key = newKey();
        var calls = new CopyOnWriteArrayList<String>();

        await(lockManager.tryWithLock(key, handle -> calls.add("lock " + handle.key()), handle -> calls.add("finally " + handle.key()),
                _ -> Mono.fromRunnable(() -> calls.add("work"))));

        assertThat(calls).containsExactly("lock " + key, "work", "finally " + key);
    }

    @Test
    void busyKeyDoesNotCallTheCallbacks() {
        var lockManager = lockManager(settings("A"));
        var key = newKey();
        var holder = hold(lockManager, key);
        var calls = new CopyOnWriteArrayList<String>();

        var outcome = await(lockManager.tryWithLock(key, _ -> calls.add("lock"), _ -> calls.add("finally"), _ -> Mono.just("work")));

        assertThat(outcome).isEqualTo(new LockOutcome.Busy<>(true));
        assertThat(calls).isEmpty();
        holder.release();
    }

    @Test
    void errorOfTheWorkIsPropagatedAndTheKeyIsUnlocked() {
        var lockManager = lockManager(settings("A"));
        var key = newKey();
        var failure = new IllegalStateException("work failed");

        assertThatThrownBy(() -> await(lockManager.tryWithLock(key, _ -> Mono.error(failure)))).isSameAs(failure);

        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void theSameKeyCanBeLockedRightAfterTheRelease() {
        var lockManager = lockManager(settings("A"));
        var key = newKey();

        var outcomes = await(lockManager.tryWithLock(key, _ -> Mono.just("first"))
                .flatMap(first -> lockManager.tryWithLock(key, _ -> Mono.just("second")).map(second -> List.of(first, second))));

        assertThat(outcomes).containsExactly(new LockOutcome.Completed<>("first"), new LockOutcome.Completed<>("second"));
    }

    @Test
    void emptyWorkCompletesEmptyAndUnlocks() {
        var lockManager = lockManager(settings("A"));
        var key = newKey();

        assertThat(await(lockManager.tryWithLock(key, _ -> Mono.empty()))).isNull();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void unreachableDatabaseFailsWithLockFailedException() {
        var lockManager = lockManager(ConnectionFactories.get("r2dbc:postgresql://user:password@localhost:1/db"), settings("A"));
        var workRan = new AtomicBoolean();

        assertThatThrownBy(() -> await(lockManager.tryWithLock(newKey(), _ -> Mono.fromRunnable(() -> workRan.set(true)))))
                .isInstanceOf(LockFailedException.class)
                .hasCauseInstanceOf(R2dbcNonTransientResourceException.class);
        assertThat(workRan).isFalse();
    }

    @Test
    void failingCommitDoesNotLeakTheLock() {
        var a = lockManager(failingCommits(TestPostgres.connectionFactory()), settings("A"));
        var b = lockManager(settings("B"));
        var key = newKey();
        // the key's row exists, otherwise a rollback would remove it and the next lock would get a new id
        lockAndUnlock(b, key);

        // a session advisory lock survives the rollback of the transaction it was taken in
        await(a.tryWithLock(key, handle -> Mono.just(handle.key())).onErrorResume(LockFailedException.class, _ -> Mono.empty()));

        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void cancelWhileLockingReleasesTheLock() {
        var listener = new RecordingListener();
        var a = lockManager(settings("A"), listener);
        var b = lockManager(settings("B"));
        var key = newKey();
        // an uncommitted row of the key makes the INSERT of A wait until its caller gives up
        var blocker = await(Mono.<Connection>from(TestPostgres.connectionFactory().create()));
        await(Mono.from(blocker.beginTransaction()).then(execute(blocker, "INSERT INTO advisory_lock (lock_key) VALUES ($1)", key)));

        assertThat(await(a.tryWithLock(key, _ -> Mono.just("never")).timeout(Duration.ofMillis(300), Mono.empty()))).isNull();
        await(Mono.from(blocker.rollbackTransaction()).then(Mono.from(blocker.close())));

        // onReleased comes after the key was removed from memory
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(listener.calls).containsExactly("locked " + key, "released " + key));
        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(lockAndUnlock(a, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void reconnectsWhenTheLockConnectionIsBroken() {
        var listener = new RecordingListener();
        var applicationName = "lock-manager-" + UUID.randomUUID();
        var lockManager = lockManager(settings(applicationName).heartbeatInterval(Duration.ofHours(1)), listener);
        lockAndUnlock(lockManager, newKey());

        assertThat(terminateConnections(applicationName)).isEqualTo(1);
        // without a heartbeat, the non-transient error of a lock checks the connection
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> {
            await(lockManager.tryWithLock(newKey(), handle -> Mono.just(handle.key()))
                    .onErrorResume(LockFailedException.class, _ -> Mono.empty()));
            assertThat(listener.calls).containsOnlyOnce("reset");
        });

        var key = newKey();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void heartbeatReconnectsALostLockConnection() {
        var listener = new RecordingListener();
        var applicationName = "lock-manager-" + UUID.randomUUID();
        var lockManager = lockManager(settings(applicationName).heartbeatInterval(Duration.ofMillis(200)), listener);
        lockAndUnlock(lockManager, newKey());

        // nothing uses the lock connection, only the heartbeat notices
        assertThat(terminateConnections(applicationName)).isEqualTo(1);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(listener.calls).containsOnlyOnce("reset"));

        var key = newKey();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void heartbeatResetsALockConnectionThatDoesNotAnswer() {
        var listener = new RecordingListener();
        var lockManager = lockManager(hangingFirstValidation(TestPostgres.connectionFactory(), new CompletableFuture<>()),
                settings("A").heartbeatInterval(Duration.ofMillis(200)).heartbeatTimeout(Duration.ofMillis(200)), listener);

        // without the timeout the validation would block the lock connection for good
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(listener.calls).containsOnlyOnce("reset"));

        var key = newKey();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void statementThatDoesNotAnswerResetsTheLockConnection() {
        for (var sql : List.of("INSERT INTO", "pg_try_advisory_lock", "fencing_token + 1", "pg_advisory_unlock")) {
            var listener = new RecordingListener();
            // the statement holds up the queue, so the heartbeat cannot notice
            var lockManager = lockManager(hangingFirstStatement(TestPostgres.connectionFactory(), sql),
                    settings("A").operationTimeout(Duration.ofSeconds(1)), listener);
            var key = newKey();

            var outcome = lockManager.tryWithLock(key, handle -> Mono.just(handle.key()));
            if (sql.equals("pg_advisory_unlock")) {
                assertThat(await(outcome)).isEqualTo(new LockOutcome.Completed<>(key));
            } else {
                assertThatThrownBy(() -> await(outcome)).isInstanceOf(LockFailedException.class);
            }

            assertThat(listener.calls).containsOnlyOnce("reset");
            // another key, the abandoned connection may hold the lock until it is closed
            var other = newKey();
            assertThat(lockAndUnlock(lockManager, other)).isEqualTo(new LockOutcome.Completed<>(other));
            await().atMost(Duration.ofSeconds(10))
                    .untilAsserted(() -> assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key)));
        }
    }

    @Test
    void connectThatDoesNotAnswerIsRepeatedAndItsLateConnectionClosed() {
        var applicationName = "lock-manager-" + UUID.randomUUID();
        var connect = new CompletableFuture<Void>();
        var closed = new CompletableFuture<Void>();
        var lockManager = lockManager(delayedFirstConnect(TestPostgres.connectionFactory(), connect, closed),
                settings(applicationName).operationTimeout(Duration.ofSeconds(1)));
        var key = newKey();

        assertThatThrownBy(() -> lockAndUnlock(lockManager, key)).isInstanceOf(LockFailedException.class);
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));

        connect.complete(null);
        assertThat(closed).succeedsWithin(Duration.ofSeconds(10));
    }

    @Test
    void waitForAnUncommittedRowFailsWithoutAReset() {
        var listener = new RecordingListener();
        var lockManager = lockManager(settings("A").operationTimeout(Duration.ofSeconds(2)), listener);
        var key = newKey();
        var blocker = await(Mono.<Connection>from(TestPostgres.connectionFactory().create()));
        await(Mono.from(blocker.beginTransaction()).then(execute(blocker, "INSERT INTO advisory_lock (lock_key) VALUES ($1)", key)));

        // the server ends the wait before the operation timeout
        assertThatThrownBy(() -> lockAndUnlock(lockManager, key)).isInstanceOf(LockFailedException.class);
        await(Mono.from(blocker.rollbackTransaction()).then(Mono.from(blocker.close())));

        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(listener.calls).doesNotContain("reset");
    }

    @Test
    void lockQueuedOnABrokenSessionFails() {
        var listener = new RecordingListener();
        var validating = new CompletableFuture<Void>();
        var lockManager = lockManager(hangingFirstValidation(TestPostgres.connectionFactory(), validating),
                settings("A").heartbeatInterval(Duration.ofMillis(200)).heartbeatTimeout(Duration.ofSeconds(1)), listener);
        validating.join();

        // queued behind the validation, it runs only after the session was reset
        assertThatThrownBy(() -> lockAndUnlock(lockManager, newKey()))
                .isInstanceOf(LockFailedException.class)
                .hasRootCauseInstanceOf(LockSession.SessionFinishedException.class);

        assertThat(listener.calls).containsOnlyOnce("reset");
        var key = newKey();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void resetKeepsTheKeyOfRunningWorkBusy() {
        var listener = new RecordingListener();
        var applicationName = "lock-manager-" + UUID.randomUUID();
        var a = lockManager(settings(applicationName).heartbeatInterval(Duration.ofMillis(200)), listener);
        var b = lockManager(settings("B"));
        var key = newKey();
        var oldWork = hold(a, key);

        assertThat(terminateConnections(applicationName)).isEqualTo(1);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(listener.calls).containsOnlyOnce("reset"));
        // the old work still runs
        assertThat(lockAndUnlock(a, key)).isEqualTo(new LockOutcome.Busy<>(true));
        oldWork.release();

        assertThat(lockAndUnlock(a, key)).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void listenerSeesLockedBusyAndReleased() {
        var listenerA = new RecordingListener();
        var listenerB = new RecordingListener();
        var a = lockManager(settings("A"), listenerA);
        var b = lockManager(settings("B"), listenerB);
        var key = newKey();
        var holder = hold(a, key);

        lockAndUnlock(a, key);
        lockAndUnlock(b, key);
        holder.release();

        assertThat(listenerA.calls).containsExactly("locked " + key, "busy " + key + " here", "released " + key);
        assertThat(listenerB.calls).containsExactly("busy " + key + " elsewhere");
    }

    @Test
    void listenerSeesTheReleaseAfterAFailedWork() {
        var listener = new RecordingListener();
        var lockManager = lockManager(settings("A"), listener);
        var key = newKey();

        assertThatThrownBy(() -> await(lockManager.tryWithLock(key, _ -> Mono.error(new IllegalStateException("work failed")))))
                .hasMessage("work failed");

        assertThat(listener.calls).containsExactly("locked " + key, "released " + key);
    }

    @Test
    void listenerSeesTheFailedLock() {
        var listener = new RecordingListener();
        var lockManager = lockManager(ConnectionFactories.get("r2dbc:postgresql://user:password@localhost:1/db"), settings("A"), listener);
        var key = newKey();

        assertThatThrownBy(() -> await(lockManager.tryWithLock(key, _ -> Mono.just("work")))).isInstanceOf(LockFailedException.class);

        assertThat(listener.calls).containsExactly("failed " + key);
    }

    @Test
    void failingListenerDoesNotBreakLocking() {
        var failing = new LockManagerListener() {
            @Override
            public void onLocked(LockHandle handle, Duration lockDuration) {
                throw new IllegalStateException("listener failed");
            }

            @Override
            public void onReleased(LockHandle handle, Duration heldDuration) {
                throw new IllegalStateException("listener failed");
            }
        };
        var recording = new RecordingListener();
        var lockManager = lockManager(settings("A"), failing, recording);
        var key = newKey();

        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(recording.calls).containsExactly("locked " + key, "released " + key);
    }

    @Test
    void createsAndClosesOnAnInterruptedThread() {
        var other = lockManager(settings("B"));
        var key = newKey();

        Thread.currentThread().interrupt();
        var lockManager = lockManager(settings("A"));
        assertThat(Thread.interrupted()).isTrue();
        hold(lockManager, key);

        Thread.currentThread().interrupt();
        lockManager.close();
        assertThat(Thread.interrupted()).isTrue();

        // PostgreSQL releases the session advisory lock once the closed connection's backend exits
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(lockAndUnlock(other, key)).isEqualTo(new LockOutcome.Completed<>(key)));
    }

    @Test
    void lockAfterCloseFails() {
        var listener = new RecordingListener();
        var lockManager = lockManager(settings("A"), listener);
        var key = newKey();
        var workRan = new AtomicBoolean();
        lockManager.close();

        assertThatThrownBy(() -> await(lockManager.tryWithLock(key, _ -> Mono.fromRunnable(() -> workRan.set(true)))))
                .isInstanceOf(LockFailedException.class)
                .hasRootCauseInstanceOf(LockSession.SessionFinishedException.class);

        assertThat(workRan).isFalse();
        assertThat(listener.calls).containsExactly("failed " + key);
    }

    @Test
    void missingTableFailsUnlessAutoCreateIsEnabled() {
        var table = "missing_" + UUID.randomUUID().toString().replace("-", "");

        assertThatThrownBy(() -> await(R2dbcLockManager.ensureTable(TestPostgres.connectionFactory(), settings("A").tableName(table).build())))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(table);

        await(R2dbcLockManager.ensureTable(TestPostgres.connectionFactory(), settings("B").tableName(table).autoCreateSchema(true).build()));
        var lockManager = lockManager(settings("B").tableName(table));
        var key = newKey();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void fencingTokenGrowsWithEveryLockOfTheKey() {
        var a = lockManager(settings("A"));
        var b = lockManager(settings("B"));
        var key = newKey();

        var tokens = List.of(a, b, a).stream()
                .map(lockManager -> await(lockManager.tryWithLock(key, handle -> Mono.just(handle.fencingToken()))))
                .toList();

        assertThat(tokens).containsExactly(new LockOutcome.Completed<>(1L), new LockOutcome.Completed<>(2L), new LockOutcome.Completed<>(3L));
    }

    @Test
    void failedFencingTokenReleasesTheLock() {
        var a = lockManager(failingFirstStatement(TestPostgres.connectionFactory(), "fencing_token + 1", new CompletableFuture<>()), settings("A"));
        var b = lockManager(settings("B"));
        var key = newKey();

        // the token is issued after pg_try_advisory_lock, whose session lock survives the failed statement
        assertThatThrownBy(() -> lockAndUnlock(a, key)).isInstanceOf(LockFailedException.class);

        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(lockAndUnlock(a, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void deletedRowOfAHeldKeyDoesNotKeepTheKeyBusy() {
        var lockManager = lockManager(settings("A"));
        var key = newKey();
        var holder = hold(lockManager, key);

        await(TestPostgres.withConnection(connection -> execute(connection, "DELETE FROM advisory_lock WHERE lock_key = $1", key)));
        holder.release();

        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void rowDeletedWhileLockingFailsAndDoesNotKeepTheKeyBusy() {
        for (var sql : List.of("pg_try_advisory_lock", "fencing_token + 1")) {
            var lockManager = lockManager(firstStatementWithoutRow(TestPostgres.connectionFactory(), sql), settings("A"));
            var key = newKey();

            assertThatThrownBy(() -> lockAndUnlock(lockManager, key)).isInstanceOf(LockFailedException.class);

            assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
        }
    }

    @Test
    void transientUnlockFailureRetriesWithoutBlockingOtherLocks() {
        var listener = new RecordingListener();
        var unlockFailed = new CompletableFuture<Void>();
        var a = lockManager(failingFirstStatement(TestPostgres.connectionFactory(), "pg_advisory_unlock", unlockFailed),
                settings("A").unlockRetryMinBackoff(Duration.ofSeconds(1)).unlockRetryMaxBackoff(Duration.ofSeconds(1)), listener);
        var b = lockManager(settings("B"));
        var key = newKey();

        var outcome = a.tryWithLock(key, handle -> Mono.just(handle.key())).toFuture();
        unlockFailed.join();

        // the repeated unlock waits, the lock connection serves other locks meanwhile
        var other = newKey();
        assertThat(lockAndUnlock(a, other)).isEqualTo(new LockOutcome.Completed<>(other));
        assertThat(lockAndUnlock(a, key)).isEqualTo(new LockOutcome.Busy<>(true));
        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Busy<>(false));
        assertThat(outcome).isNotDone();

        assertThat(outcome.join()).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(listener.calls).doesNotContain("reset");
    }

    @Test
    void failedUnlockPreservesOtherLocks() {
        var listener = new RecordingListener();
        var a = lockManager(failingFirstStatement(TestPostgres.connectionFactory(), "pg_advisory_unlock", new CompletableFuture<>()),
                settings("A"), listener);
        var b = lockManager(settings("B"));
        var held = newKey();
        var holder = hold(a, held);
        var key = newKey();

        // the unlock of key fails once, a reset would release the held key as well
        assertThat(lockAndUnlock(a, key)).isEqualTo(new LockOutcome.Completed<>(key));

        assertThat(lockAndUnlock(b, held)).isEqualTo(new LockOutcome.Busy<>(false));
        holder.release();
        assertThat(lockAndUnlock(b, held)).isEqualTo(new LockOutcome.Completed<>(held));
        assertThat(listener.calls).doesNotContain("reset");
    }

    @Test
    void sessionResetDiscardsPendingUnlockRetries() {
        var listener = new RecordingListener();
        var unlockFailed = new CompletableFuture<Void>();
        var applicationName = "lock-manager-" + UUID.randomUUID();
        var a = lockManager(failingFirstStatement(TestPostgres.connectionFactory(), "pg_advisory_unlock", unlockFailed),
                settings(applicationName).heartbeatInterval(Duration.ofMillis(200))
                        .unlockRetryMinBackoff(Duration.ofSeconds(3)).unlockRetryMaxBackoff(Duration.ofSeconds(3)), listener);
        var b = lockManager(settings("B"));
        var key = newKey();
        var oldOutcome = a.tryWithLock(key, handle -> Mono.just(handle.key())).toFuture();
        unlockFailed.join();

        // the heartbeat resets the session while the repeated unlock waits
        assertThat(terminateConnections(applicationName)).isEqualTo(1);
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(listener.calls).containsOnlyOnce("reset"));
        // the key stays busy until the pending retry ends with its session
        assertThat(lockAndUnlock(a, key)).isEqualTo(new LockOutcome.Busy<>(true));
        assertThat(oldOutcome.join()).isEqualTo(new LockOutcome.Completed<>(key));

        var newWork = hold(a, key);
        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Busy<>(false));
        newWork.release();
        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void locksManyKeysInTime() {
        var lockManager = lockManager(settings("A"));
        var keys = Flux.range(0, 1000).map(_ -> newKey()).collectList().block();

        var started = System.nanoTime();
        var outcomes = Flux.fromIterable(keys)
                .flatMap(key -> lockManager.tryWithLock(key, handle -> Mono.just(handle.key())))
                .collectList()
                .block(Duration.ofSeconds(120));
        var elapsed = Duration.ofNanos(System.nanoTime() - started);

        log.info("{} lock/unlock cycles in {} ms ({}/s)", keys.size(), elapsed.toMillis(),
                keys.size() * 1000L / Math.max(1, elapsed.toMillis()));
        assertThat(outcomes).containsExactlyInAnyOrderElementsOf(completed(keys));
        // the polled mutex of the lock connection took 32 s, now it takes 3.8 s on Docker Desktop for Windows
        assertThat(elapsed).isLessThan(Duration.ofSeconds(15));
    }

    @Test
    void contendedKeysAreNeverHeldTwice() {
        var a = lockManager(settings("A"));
        var b = lockManager(settings("B"));
        var keys = Flux.range(0, 10).map(_ -> newKey()).collectList().block();
        var holders = new ConcurrentHashMap<String, AtomicInteger>();
        var overlaps = new AtomicInteger();

        // A and B take turns on the same keys
        var outcomes = Flux.range(0, 1000)
                .flatMap(i -> (i % 2 == 0 ? a : b).tryWithLock(keys.get((i / 2) % keys.size()), handle -> {
                    var holder = holders.computeIfAbsent(handle.key(), _ -> new AtomicInteger());
                    if (holder.incrementAndGet() > 1) {
                        overlaps.incrementAndGet();
                    }
                    return Mono.delay(Duration.ofMillis(1)).thenReturn(handle.key()).doFinally(_ -> holder.decrementAndGet());
                }), 512)
                .collectList()
                .block(Duration.ofSeconds(120));

        assertThat(overlaps).hasValue(0);
        assertThat(outcomes).hasSize(1000)
                .hasAtLeastOneElementOfType(LockOutcome.Completed.class)
                .hasAtLeastOneElementOfType(LockOutcome.Busy.class);
    }

    // ------------------------------------------------------------------ helpers

    private R2dbcLockManager lockManager(LockManagerSettings.Builder settings, LockManagerListener... listeners) {
        return lockManager(TestPostgres.connectionFactory(), settings, listeners);
    }

    private R2dbcLockManager lockManager(ConnectionFactory connectionFactory, LockManagerSettings.Builder settings,
                                         LockManagerListener... listeners) {
        var lockManager = new R2dbcLockManager(connectionFactory, settings.build(), List.of(listeners));
        lockManagers.add(lockManager);
        return lockManager;
    }

    private static LockManagerSettings.Builder settings(String applicationName) {
        return LockManagerSettings.builder().applicationName(applicationName);
    }

    /** Holds the lock of {@code key} until {@link Holder#release()}. */
    private static Holder hold(R2dbcLockManager lockManager, String key) {
        var locked = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        var outcome = lockManager.tryWithLock(key, handle -> {
            locked.complete(null);
            return Mono.fromFuture(release).thenReturn(handle.key());
        }).toFuture();
        locked.join();
        return new Holder(release, outcome);
    }

    private record Holder(CompletableFuture<Void> releaseSignal, CompletableFuture<LockOutcome<String>> outcome) {
        void release() {
            releaseSignal.complete(null);
            outcome.join();
        }
    }

    /** Records the callbacks as text. */
    private static class RecordingListener implements LockManagerListener {

        final List<String> calls = new CopyOnWriteArrayList<>();

        @Override
        public void onLocked(LockHandle handle, Duration lockDuration) {
            calls.add("locked " + handle.key());
        }

        @Override
        public void onBusy(String key, LockOutcome.Busy<?> busy, Duration lockDuration) {
            calls.add("busy " + key + (busy.sameInstance() ? " here" : " elsewhere"));
        }

        @Override
        public void onLockFailed(String key, LockFailedException error, Duration lockDuration) {
            calls.add("failed " + key);
        }

        @Override
        public void onReleased(LockHandle handle, Duration heldDuration) {
            calls.add("released " + handle.key());
        }

        @Override
        public void onConnectionReset() {
            calls.add("reset");
        }
    }

    private static ConnectionFactory failingCommits(ConnectionFactory target) {
        return (ConnectionFactory) Proxy.newProxyInstance(ConnectionFactory.class.getClassLoader(), new Class<?>[]{ConnectionFactory.class},
                (_, method, args) -> method.getName().equals("create")
                        ? Mono.<Connection>from(target.create()).map(R2dbcLockManagerTest::failingCommit)
                        : method.invoke(target, args));
    }

    private static Connection failingCommit(Connection target) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (_, method, args) -> method.getName().equals("commitTransaction")
                        ? Mono.error(new R2dbcTransientResourceException("commit failed"))
                        : method.invoke(target, args));
    }

    /** The first statement containing {@code sql} fails, {@code failing} completes when it does. */
    private static ConnectionFactory failingFirstStatement(ConnectionFactory target, String sql, CompletableFuture<Void> failing) {
        var failed = new AtomicBoolean();
        return (ConnectionFactory) Proxy.newProxyInstance(ConnectionFactory.class.getClassLoader(), new Class<?>[]{ConnectionFactory.class},
                (_, method, args) -> method.getName().equals("create")
                        ? Mono.<Connection>from(target.create()).map(connection -> failingStatement(connection, sql, failed, failing))
                        : method.invoke(target, args));
    }

    private static Connection failingStatement(Connection target, String sql, AtomicBoolean failed, CompletableFuture<Void> failing) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (_, method, args) -> method.getName().equals("createStatement") && ((String) args[0]).contains(sql) && failed.compareAndSet(false, true)
                        ? failingExecution(failing)
                        : method.invoke(target, args));
    }

    private static Statement failingExecution(CompletableFuture<Void> failing) {
        return (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[]{Statement.class},
                (proxy, method, _) -> method.getName().equals("execute")
                        ? Flux.defer(() -> {
                            failing.complete(null);
                            return Flux.error(new R2dbcTransientResourceException("statement failed"));
                        })
                        : proxy);
    }

    /** The first statement containing {@code sql} never answers. */
    private static ConnectionFactory hangingFirstStatement(ConnectionFactory target, String sql) {
        var done = new AtomicBoolean();
        return (ConnectionFactory) Proxy.newProxyInstance(ConnectionFactory.class.getClassLoader(), new Class<?>[]{ConnectionFactory.class},
                (_, method, args) -> method.getName().equals("create")
                        ? Mono.<Connection>from(target.create()).map(connection -> hangingStatement(connection, sql, done))
                        : method.invoke(target, args));
    }

    private static Connection hangingStatement(Connection target, String sql, AtomicBoolean done) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (_, method, args) -> method.getName().equals("createStatement") && ((String) args[0]).contains(sql) && done.compareAndSet(false, true)
                        ? hangingExecution()
                        : method.invoke(target, args));
    }

    private static Statement hangingExecution() {
        return (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[]{Statement.class},
                (proxy, method, _) -> method.getName().equals("execute") ? Flux.never() : proxy);
    }

    /** The first connect waits for {@code connect}, {@code closed} completes when its connection is closed. */
    private static ConnectionFactory delayedFirstConnect(ConnectionFactory target, CompletableFuture<Void> connect, CompletableFuture<Void> closed) {
        var first = new AtomicBoolean(true);
        return (ConnectionFactory) Proxy.newProxyInstance(ConnectionFactory.class.getClassLoader(), new Class<?>[]{ConnectionFactory.class},
                (_, method, args) -> method.getName().equals("create") && first.getAndSet(false)
                        ? Mono.fromFuture(connect).then(Mono.<Connection>from(target.create())).map(connection -> observedClose(connection, closed))
                        : method.invoke(target, args));
    }

    private static Connection observedClose(Connection target, CompletableFuture<Void> closed) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (_, method, args) -> method.getName().equals("close")
                        ? Mono.from(target.close()).doOnSuccess(_ -> closed.complete(null))
                        : method.invoke(target, args));
    }

    /** The first statement containing {@code sql} finds no row, as if the row of the key was deleted. */
    private static ConnectionFactory firstStatementWithoutRow(ConnectionFactory target, String sql) {
        var done = new AtomicBoolean();
        return (ConnectionFactory) Proxy.newProxyInstance(ConnectionFactory.class.getClassLoader(), new Class<?>[]{ConnectionFactory.class},
                (_, method, args) -> method.getName().equals("create")
                        ? Mono.<Connection>from(target.create()).map(connection -> statementWithoutRow(connection, sql, done))
                        : method.invoke(target, args));
    }

    private static Connection statementWithoutRow(Connection target, String sql, AtomicBoolean done) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (_, method, args) -> method.getName().equals("createStatement") && ((String) args[0]).contains(sql) && done.compareAndSet(false, true)
                        ? target.createStatement(((String) args[0]).replace("WHERE", "WHERE false AND"))
                        : method.invoke(target, args));
    }

    /** The validation of the first connection never answers, {@code validating} completes when it starts. */
    private static ConnectionFactory hangingFirstValidation(ConnectionFactory target, CompletableFuture<Void> validating) {
        var first = new AtomicBoolean(true);
        return (ConnectionFactory) Proxy.newProxyInstance(ConnectionFactory.class.getClassLoader(), new Class<?>[]{ConnectionFactory.class},
                (_, method, args) -> method.getName().equals("create")
                        ? Mono.<Connection>from(target.create()).map(connection -> first.getAndSet(false) ? hangingValidation(connection, validating) : connection)
                        : method.invoke(target, args));
    }

    private static Connection hangingValidation(Connection target, CompletableFuture<Void> validating) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (_, method, args) -> method.getName().equals("validate")
                        ? Mono.fromRunnable(() -> validating.complete(null)).then(Mono.never())
                        : method.invoke(target, args));
    }

    private static String newKey() {
        return UUID.randomUUID().toString();
    }

    private static List<LockOutcome<String>> completed(List<String> keys) {
        return keys.stream().<LockOutcome<String>>map(LockOutcome.Completed::new).toList();
    }

    private static LockOutcome<String> lockAndUnlock(LockManager lockManager, String key) {
        return await(lockManager.tryWithLock(key, handle -> Mono.just(handle.key())));
    }
}
