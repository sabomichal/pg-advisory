package com.github.sabomichal.pgadvisory;

import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;

import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Distributed locks on PostgreSQL session advisory locks, all held by one dedicated connection.
 */
public interface LockManager {

    /**
     * Locks {@code key} without waiting, runs {@code work} and unlocks, completes only after the lock is released. Never
     * empty. {@link LockFailedException}: not locked because of an error, the work did not run. {@link LockLostException}:
     * the lock was lost and the running work got a reactive cancel signal. That does not stop blocking code, see
     * {@link LockHandle#onCancel}. Errors of the work pass unchanged.
     * <p>
     * The work starts on {@code Schedulers.boundedElastic()}, so it may block. Use {@code subscribeOn} in the work for
     * another scheduler.
     */
    <T> Mono<LockOutcome<T>> tryWithLock(
            String key, Function<LockHandle, Mono<T>> work
    );

    /**
     * Like {@link #tryWithLock(String, Function)}, with callbacks right around {@code work}, not called when busy.
     * The callbacks must not block, they may run on the thread of the lock connection.
     */
    <T> Mono<LockOutcome<T>> tryWithLock(
            String key, Consumer<LockHandle> onLock, Consumer<LockHandle> onFinally, Function<LockHandle, Mono<T>> work
    );

    /**
     * Result of {@link #tryWithLock}.
     */
    sealed interface LockOutcome<T> {

        /**
         * The work finished under the lock with {@code value}, {@code null} when it completed empty.
         */
        record Completed<T>(@Nullable T value) implements LockOutcome<T> {
        }

        /**
         * Locked by this instance when {@code sameInstance}, otherwise by another one. The work did not run.
         */
        record Busy<T>(boolean sameInstance) implements LockOutcome<T> {
        }
    }

    /**
     * A lock held by {@link #tryWithLock}, passed to its work and callbacks.
     */
    interface LockHandle {

        /**
         * Key of the handle in the Reactor context of the work.
         */
        Object CONTEXT_KEY = LockHandle.class;

        /**
         * The handle of the enclosing {@link #tryWithLock}, empty outside of it.
         */
        static Mono<LockHandle> current() {
            return Mono.deferContextual(context -> Mono.justOrEmpty(context.getOrEmpty(CONTEXT_KEY)));
        }

        /**
         * The key passed to {@link #tryWithLock}.
         */
        String key();

        /**
         * Fencing token of this lock, higher than the token of every earlier lock of the key, by any instance. Pass it
         * along with writes, so that their target rejects writes with an older token of the key.
         */
        long fencingToken();

        /**
         * Runs {@code callback} when the work is cancelled: its lock was lost, or the caller of {@link #tryWithLock}
         * cancelled, e.g. by a timeout. Use it to stop blocking code, e.g. with {@code statement::cancel}. Runs at once
         * when the work is cancelled already, never after the work completed or failed.
         * <p>
         * The callback may block, it runs on {@code Schedulers.boundedElastic()} and nothing waits for it. Its error is
         * only logged.
         */
        void onCancel(CancelCallback callback);

        /**
         * Callback of {@link #onCancel}, may throw.
         */
        @FunctionalInterface
        interface CancelCallback {
            void run() throws Exception;
        }
    }
}
