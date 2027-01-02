package com.github.sabomichal.pgfence.r2dbc;

import com.github.sabomichal.pgfence.*;
import com.github.sabomichal.pgfence.LockManager.LockHandle;
import com.github.sabomichal.pgfence.LockManager.LockOutcome;
import io.r2dbc.spi.*;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInstance;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.lang.reflect.Proxy;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static com.github.sabomichal.pgfence.TestPostgres.await;
import static com.github.sabomichal.pgfence.TestPostgres.execute;
import static com.github.sabomichal.pgfence.TestPostgres.terminateConnections;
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
    void theOutcomeAndTheErrorMayBeHandledByBlockingCode() {
        var lockManager = lockManager(settings("A"));
        var key = newKey();

        // block() fails on the thread of the lock connection
        LockOutcome<String> afterOutcome = await(lockManager.tryWithLock(key, _ -> Mono.just("work"))
                .map(_ -> lockAndUnlock(lockManager, key)));
        LockOutcome<String> afterError = await(lockManager.<String>tryWithLock(key, _ -> Mono.error(new IllegalStateException("work failed")))
                .onErrorResume(IllegalStateException.class, _ -> Mono.just(lockAndUnlock(lockManager, key))));

        assertThat(afterOutcome).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(afterError).isEqualTo(new LockOutcome.Completed<>(key));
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
    void outcomeOfAnInnerLockIsAValueOfTheOuterOne() {
        var outer = lockManager(settings("A"));
        var closed = lockManager(settings("B"));
        closed.close();

        var outcome = await(outer.tryWithLock(newKey(), _ -> closed.tryWithLock(newKey(), _ -> Mono.just("work"))));

        assertThat(outcome).isInstanceOfSatisfying(LockOutcome.Completed.class,
                completed -> assertThat(completed.value()).isInstanceOf(LockOutcome.Failed.class));
    }

    @Test
    void lockFailedExceptionThrownByTheWorkIsAnErrorOfTheWork() {
        var lockManager = lockManager(settings("A"));
        var failure = new LockFailedException("inner lock", new IllegalStateException());

        assertThatThrownBy(() -> await(lockManager.tryWithLock(newKey(), _ -> Mono.error(failure)))).isSameAs(failure);
    }

    @Test
    void emptyWorkCompletesWithNullAndUnlocks() {
        var lockManager = lockManager(settings("A"));
        var key = newKey();

        assertThat(await(lockManager.tryWithLock(key, _ -> Mono.empty()))).isEqualTo(new LockOutcome.Completed<>(null));
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void unreachableDatabaseIsAFailedOutcome() {
        var lockManager = lockManager(ConnectionFactories.get("r2dbc:postgresql://user:password@localhost:1/db"), settings("A"));
        var workRan = new AtomicBoolean();

        assertThat(failure(await(lockManager.tryWithLock(newKey(), _ -> Mono.fromRunnable(() -> workRan.set(true))))))
                .hasCauseInstanceOf(R2dbcNonTransientResourceException.class);
        assertThat(workRan).isFalse();
    }

    @Test
    void refusedConnectIsRepeatedByTheNextLockWithoutAReset() {
        var listener = new RecordingListener();
        // without a heartbeat, only the locks connect
        var lockManager = lockManager(firstConnects(TestPostgres.connectionFactory(), 2, Mono.error(new R2dbcPermissionDeniedException("login failed"))),
                settings("A").heartbeatInterval(Duration.ofHours(1)), listener);

        for (int i = 0; i < 2; i++) {
            assertThat(failure(lockAndUnlock(lockManager, newKey())))
                    .hasCauseInstanceOf(R2dbcPermissionDeniedException.class);
        }

        var key = newKey();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(listener.calls).doesNotContain("reset");
    }

    @Test
    void connectThatDoesNotAnswerIsRepeatedByTheNextLockWithoutAReset() {
        var listener = new RecordingListener();
        var lockManager = lockManager(firstConnects(TestPostgres.connectionFactory(), 1, Mono.never()),
                settings("A").heartbeatInterval(Duration.ofHours(1))
                        .lockWaitTimeout(Duration.ofMillis(500)).connectionLivenessTimeout(Duration.ofSeconds(1)), listener);

        assertThat(failure(lockAndUnlock(lockManager, newKey()))).isNotNull();

        var key = newKey();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(listener.calls).doesNotContain("reset");
    }

    @Test
    void failingCommitDoesNotLeakTheLock() {
        var a = lockManager(failingCommits(TestPostgres.connectionFactory()), settings("A"));
        var b = lockManager(settings("B"));
        var key = newKey();
        // the key's row exists, otherwise a rollback would remove it and the next lock would get a new id
        lockAndUnlock(b, key);

        // a session advisory lock survives the rollback of the transaction it was taken in
        await(a.tryWithLock(key, handle -> Mono.just(handle.key())));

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
            await(lockManager.tryWithLock(newKey(), handle -> Mono.just(handle.key())));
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
                settings("A").heartbeatInterval(Duration.ofMillis(200))
                        .lockWaitTimeout(Duration.ofMillis(500)).connectionLivenessTimeout(Duration.ofSeconds(1)), listener);

        // without the timeout the validation would block the lock connection for good
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(listener.calls).containsOnlyOnce("reset"));

        var key = newKey();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void lockQueuedOnABrokenSessionFails() {
        var listener = new RecordingListener();
        var validating = new CompletableFuture<Void>();
        var lockManager = lockManager(hangingFirstValidation(TestPostgres.connectionFactory(), validating),
                settings("A").heartbeatInterval(Duration.ofMillis(200))
                        .lockWaitTimeout(Duration.ofMillis(500)).connectionLivenessTimeout(Duration.ofSeconds(1)), listener);
        validating.join();

        // queued behind the validation, it runs only after the session was reset
        assertThat(failure(lockAndUnlock(lockManager, newKey())))
                .hasRootCauseInstanceOf(LockSession.SessionFinishedException.class);

        assertThat(listener.calls).containsOnlyOnce("reset");
        var key = newKey();
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @ParameterizedTest
    @ValueSource(strings = {"INSERT INTO", "pg_advisory_unlock"})
    void operationThatDoesNotAnswerResetsTheLockConnection(String sql) {
        var listener = new RecordingListener();
        var hanging = new CompletableFuture<Void>();
        // without a heartbeat, only the timeout of the operation notices
        var lockManager = lockManager(firstStatement(TestPostgres.connectionFactory(), sql, hanging, Flux.never()),
                settings("A").heartbeatInterval(Duration.ofHours(1))
                        .lockWaitTimeout(Duration.ofMillis(200)).connectionLivenessTimeout(Duration.ofMillis(500)), listener);
        var key = newKey();

        var stuck = lockManager.tryWithLock(key, handle -> Mono.just(handle.key())).toFuture();
        hanging.join();
        await().atMost(Duration.ofSeconds(10)).until(stuck::isDone);

        // the lock fails, an unlock has nothing left to release
        assertThat(stuck.join()).isInstanceOf(sql.equals("INSERT INTO") ? LockOutcome.Failed.class : LockOutcome.Completed.class);
        assertThat(listener.calls).containsOnlyOnce("reset");
        assertThat(lockAndUnlock(lockManager, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void lockWaitTimeoutMustBeShorterThanTheConnectionLivenessTimeout() {
        var settings = settings("A").lockWaitTimeout(Duration.ofSeconds(7)).connectionLivenessTimeout(Duration.ofSeconds(7));

        assertThatThrownBy(settings::build).isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(settings.lockWaitTimeout(Duration.ZERO)::build).isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void postgresReleasesTheLocksOfAConnectionItNoLongerHearsFrom() {
        // the heartbeat stops and the close never reaches PostgreSQL, like after a network outage
        var a = lockManager(unreachableClose(hangingFirstValidation(TestPostgres.connectionFactory(), new CompletableFuture<>())),
                settings("A").heartbeatInterval(Duration.ofMillis(200))
                        .lockWaitTimeout(Duration.ofMillis(200)).connectionLivenessTimeout(Duration.ofMillis(500)));
        var b = lockManager(settings("B"));
        var key = newKey();

        assertThat(hold(a, key).outcome().join()).isInstanceOf(LockOutcome.Lost.class);

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key)));
    }

    @Test
    void lockWaitingForAnUncommittedRowFailsWithoutAReset() {
        var listener = new RecordingListener();
        var a = lockManager(settings("A").lockWaitTimeout(Duration.ofMillis(300)), listener);
        var b = lockManager(settings("B"));
        var held = newKey();
        var holder = hold(a, held);
        var key = newKey();
        var blocker = await(Mono.<Connection>from(TestPostgres.connectionFactory().create()));
        await(Mono.from(blocker.beginTransaction()).then(execute(blocker, "INSERT INTO advisory_lock (lock_key) VALUES ($1)", key)));

        assertThat(failure(lockAndUnlock(a, key)))
                .hasRootCauseMessage("canceling statement due to lock timeout");
        await(Mono.from(blocker.rollbackTransaction()).then(Mono.from(blocker.close())));

        // the other locks of the connection stay
        assertThat(lockAndUnlock(b, held)).isEqualTo(new LockOutcome.Busy<>(false));
        assertThat(lockAndUnlock(a, key)).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(listener.calls).doesNotContain("reset");
        holder.release();
    }

    @Test
    void connectionCreatedAfterTheTimeoutIsClosed() {
        var applicationName = "lock-manager-" + UUID.randomUUID();
        var late = new CompletableFuture<Connection>();
        var connecting = new CompletableFuture<Void>();
        var first = new AtomicBoolean(true);
        var target = TestPostgres.connectionFactory();
        var lockManager = lockManager(connectionFactory(target, () -> first.getAndSet(false)
                        ? Mono.fromFuture(() -> {
                            connecting.complete(null);
                            return late;
                        }, true)
                        : Mono.from(target.create())),
                settings(applicationName).heartbeatInterval(Duration.ofHours(1))
                        .lockWaitTimeout(Duration.ofMillis(200)).connectionLivenessTimeout(Duration.ofMillis(500)));

        assertThat(failure(lockAndUnlock(lockManager, newKey()))).isNotNull();
        connecting.join();
        var connection = await(Mono.<Connection>from(target.create()));
        late.complete(connection);

        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(await(Mono.from(connection.validate(ValidationDepth.LOCAL)))).isFalse());
    }

    @Test
    void resetCancelsRunningWork() {
        var listener = new RecordingListener();
        var applicationName = "lock-manager-" + UUID.randomUUID();
        var a = lockManager(settings(applicationName).heartbeatInterval(Duration.ofMillis(200)), listener);
        var b = lockManager(settings("B"));
        var key = newKey();
        var working = new CompletableFuture<Void>();
        var calls = new CopyOnWriteArrayList<String>();
        var busyWhenCancelled = new CompletableFuture<LockOutcome<String>>();
        var outcome = a.tryWithLock(key, _ -> Mono.<String>never()
                .doFirst(() -> working.complete(null))
                .doOnCancel(() -> {
                    calls.add("cancelled");
                    a.tryWithLock(key, handle -> Mono.just(handle.key())).subscribe(busyWhenCancelled::complete);
                })).toFuture();
        working.join();

        assertThat(terminateConnections(applicationName)).isEqualTo(1);

        assertThat(outcome).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(new LockOutcome.Lost<>());
        assertThat(calls).containsExactly("cancelled");
        // the key is free only after the work was cancelled
        assertThat(busyWhenCancelled).isCompletedWithValue(new LockOutcome.Busy<>(true));
        assertThat(listener.calls).containsExactly("locked " + key, "reset", "busy " + key + " here", "released " + key);
        assertThat(lockAndUnlock(a, key)).isEqualTo(new LockOutcome.Completed<>(key));
        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void lostLockRunsTheCancelCallbacks() {
        var applicationName = "lock-manager-" + UUID.randomUUID();
        var lockManager = lockManager(settings(applicationName).heartbeatInterval(Duration.ofMillis(200)));
        var handle = new CompletableFuture<LockHandle>();
        var stopped = new CompletableFuture<Void>();
        var callbackThread = new CompletableFuture<String>();
        // the cancel signal alone does not stop the blocking work
        var outcome = lockManager.tryWithLock(newKey(), current -> {
            current.onCancel(() -> {
                throw new SQLException("a failing callback does not stop the others");
            });
            current.onCancel(() -> {
                callbackThread.complete(Thread.currentThread().getName());
                stopped.complete(null);
            });
            handle.complete(current);
            stopped.join();
            return Mono.empty();
        }).toFuture();
        handle.join();

        assertThat(terminateConnections(applicationName)).isEqualTo(1);

        assertThat(callbackThread).succeedsWithin(Duration.ofSeconds(10)).asString().startsWith("boundedElastic");
        assertThat(outcome).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(new LockOutcome.Lost<>());
        // registered after the cancel
        var late = new CompletableFuture<Void>();
        handle.join().onCancel(() -> late.complete(null));
        assertThat(late).succeedsWithin(Duration.ofSeconds(10));
    }

    @Test
    void blockingWorkBlocksNeitherOtherLocksNorClose() {
        var lockManager = lockManager(settings("A").shutdownGracePeriod(Duration.ofMillis(500)));
        var working = new CompletableFuture<Void>();
        var stopped = new CompletableFuture<Void>();
        var outcome = lockManager.tryWithLock(newKey(), _ -> {
            working.complete(null);
            stopped.join();
            return Mono.empty();
        }).toFuture();
        working.join();

        var other = newKey();
        assertThat(lockAndUnlock(lockManager, other)).isEqualTo(new LockOutcome.Completed<>(other));
        assertThat(CompletableFuture.runAsync(lockManager::close)).succeedsWithin(Duration.ofSeconds(10));
        assertThat(outcome).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(new LockOutcome.Lost<>());
        stopped.complete(null);
    }

    @Test
    void cancelCallbackRunsOnlyWhenTheWorkIsCancelled() {
        var lockManager = lockManager(settings("A"));
        var calls = new CopyOnWriteArrayList<String>();

        await(lockManager.tryWithLock(newKey(), handle -> {
            handle.onCancel(() -> calls.add("completed"));
            return Mono.just("work");
        }));
        await(lockManager.tryWithLock(newKey(), handle -> {
            handle.onCancel(() -> calls.add("failed"));
            return Mono.error(new IllegalStateException("work failed"));
        }).onErrorResume(IllegalStateException.class, _ -> Mono.empty()));
        await(lockManager.tryWithLock(newKey(), handle -> {
            handle.onCancel(() -> calls.add("cancelled by the caller"));
            return Mono.never();
        }).timeout(Duration.ofMillis(500), Mono.empty()));

        await().atMost(Duration.ofSeconds(10)).untilAsserted(() -> assertThat(calls).containsExactly("cancelled by the caller"));
    }

    @Test
    void lockCanBeRetriedRightAfterItWasLost() {
        var applicationName = "lock-manager-" + UUID.randomUUID();
        var lockManager = lockManager(settings(applicationName).heartbeatInterval(Duration.ofMillis(200)));
        var key = newKey();
        var working = new CompletableFuture<Void>();
        var attempts = new AtomicInteger();
        var outcome = lockManager.tryWithLock(key, handle -> {
            working.complete(null);
            return attempts.incrementAndGet() == 1 ? Mono.never() : Mono.just(handle.key());
        }).flatMap(R2dbcLockManagerTest::lostAsError).retryWhen(Retry.max(1)).toFuture();
        working.join();

        assertThat(terminateConnections(applicationName)).isEqualTo(1);

        assertThat(outcome).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(new LockOutcome.Completed<>(key));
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

        assertThat(failure(await(lockManager.tryWithLock(key, _ -> Mono.just("work"))))).isNotNull();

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
        var lockManager = lockManager(settings("A").shutdownGracePeriod(Duration.ofMillis(500)));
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
    void closeWaitsForRunningWork() {
        var a = lockManager(settings("A"));
        var b = lockManager(settings("B"));
        var key = newKey();
        var holder = hold(a, key);

        var closing = CompletableFuture.runAsync(a::close);
        // new locks are rejected, also of the running key
        await().atMost(Duration.ofSeconds(10)).untilAsserted(() ->
                assertThat(failure(lockAndUnlock(a, key))).isNotNull());
        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Busy<>(false));
        assertThat(closing).isNotDone();

        holder.release();
        // well before the shutdown grace period of 30s
        assertThat(closing).succeedsWithin(Duration.ofSeconds(10));
        assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key));
    }

    @Test
    void closeCancelsTheWorkAfterTheTimeout() {
        var a = lockManager(settings("A").shutdownGracePeriod(Duration.ofMillis(500)));
        var b = lockManager(settings("B"));
        var key = newKey();
        var holder = hold(a, key);

        assertThat(CompletableFuture.runAsync(a::close)).succeedsWithin(Duration.ofSeconds(10));

        assertThat(holder.outcome()).succeedsWithin(Duration.ofSeconds(10)).isEqualTo(new LockOutcome.Lost<>());
        await().atMost(Duration.ofSeconds(10))
                .untilAsserted(() -> assertThat(lockAndUnlock(b, key)).isEqualTo(new LockOutcome.Completed<>(key)));
    }

    @Test
    void lockAfterCloseFails() {
        var listener = new RecordingListener();
        var lockManager = lockManager(settings("A"), listener);
        var key = newKey();
        var workRan = new AtomicBoolean();
        lockManager.close();

        assertThat(failure(await(lockManager.tryWithLock(key, _ -> Mono.fromRunnable(() -> workRan.set(true))))))
                .hasRootCauseInstanceOf(LockSession.SessionFinishedException.class);

        assertThat(workRan).isFalse();
        assertThat(listener.calls).containsExactly("failed " + key);
    }

    @Test
    void missingTableFailsUnlessAutoCreateIsEnabled() {
        var table = "missing_" + UUID.randomUUID().toString().replace("-", "");

        assertThatThrownBy(() -> await(R2dbcLockManager.create(TestPostgres.connectionFactory(), settings("A").tableName(table).build(), List.of())))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining(table);

        var lockManager = await(R2dbcLockManager.create(TestPostgres.connectionFactory(),
                settings("B").tableName(table).autoCreateSchema(true).build(), List.of()));
        lockManagers.add(lockManager);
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
        assertThat(failure(lockAndUnlock(a, key))).isNotNull();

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

            assertThat(failure(lockAndUnlock(lockManager, key))).isNotNull();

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

    /** The error of a {@link LockOutcome.Failed}, fails for other outcomes. */
    private static LockFailedException failure(LockOutcome<?> outcome) {
        assertThat(outcome).isInstanceOf(LockOutcome.Failed.class);
        return ((LockOutcome.Failed<?>) outcome).error();
    }

    private static <T> Mono<LockOutcome<T>> lostAsError(LockOutcome<T> outcome) {
        return outcome instanceof LockOutcome.Lost<T> ? Mono.error(new IllegalStateException("lost")) : Mono.just(outcome);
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
        return firstStatement(target, sql, failing, Flux.error(new R2dbcTransientResourceException("statement failed")));
    }

    /** The first statement containing {@code sql} gives {@code result}, {@code executing} completes when it runs. */
    private static ConnectionFactory firstStatement(ConnectionFactory target, String sql, CompletableFuture<Void> executing, Flux<Result> result) {
        var replaced = new AtomicBoolean();
        return connectionFactory(target, () -> Mono.<Connection>from(target.create())
                .map(connection -> replacedStatement(connection, sql, replaced, executing, result)));
    }

    /** The first {@code count} connects give {@code result}. */
    private static ConnectionFactory firstConnects(ConnectionFactory target, int count, Mono<Connection> result) {
        var connects = new AtomicInteger();
        return connectionFactory(target, () -> Mono.defer(() ->
                connects.incrementAndGet() <= count ? result : Mono.from(target.create())));
    }

    private static ConnectionFactory connectionFactory(ConnectionFactory target, Supplier<Mono<Connection>> create) {
        return new ConnectionFactory() {
            @Override
            public Mono<Connection> create() {
                return create.get();
            }

            @Override
            public ConnectionFactoryMetadata getMetadata() {
                return target.getMetadata();
            }
        };
    }

    private static Connection replacedStatement(Connection target, String sql, AtomicBoolean replaced, CompletableFuture<Void> executing, Flux<Result> result) {
        return (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                (_, method, args) -> method.getName().equals("createStatement") && ((String) args[0]).contains(sql) && replaced.compareAndSet(false, true)
                        ? replacedExecution(executing, result)
                        : method.invoke(target, args));
    }

    private static Statement replacedExecution(CompletableFuture<Void> executing, Flux<Result> result) {
        return (Statement) Proxy.newProxyInstance(Statement.class.getClassLoader(), new Class<?>[]{Statement.class},
                (proxy, method, _) -> method.getName().equals("execute")
                        ? result.doFirst(() -> executing.complete(null))
                        : proxy);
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

    /** Closing a connection does nothing, PostgreSQL does not learn about it. */
    private static ConnectionFactory unreachableClose(ConnectionFactory target) {
        return connectionFactory(target, () -> Mono.<Connection>from(target.create())
                .map(connection -> (Connection) Proxy.newProxyInstance(Connection.class.getClassLoader(), new Class<?>[]{Connection.class},
                        (_, method, args) -> method.getName().equals("close") ? Mono.empty() : method.invoke(connection, args))));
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
