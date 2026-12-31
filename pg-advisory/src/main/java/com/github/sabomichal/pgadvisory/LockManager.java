package com.github.sabomichal.pgadvisory;

import org.jspecify.annotations.Nullable;
import reactor.core.publisher.Mono;

import java.util.function.Function;

/**
 * Distributed locks on PostgreSQL session advisory locks, all held by one dedicated connection.
 */
public interface LockManager {

    /**
     * Locks {@code key} without waiting, runs {@code work} and unlocks, completes only after the lock is released. Never
     * empty. The {@link LockOutcome} tells everything about the lock, an error is always an error of the work and passes
     * unchanged.
     * <p>
     * {@link LockOutcome.Failed} and {@link LockOutcome.Lost} are not errors: {@code retry} does not repeat them and a
     * reactive transaction around this method commits, unless the caller turns them into an error.
     * <p>
     * The work starts on {@code Schedulers.boundedElastic()}, so it may block. Use {@code subscribeOn} in the work for
     * another scheduler. The outcome or error arrives on a separate bounded elastic scheduler, so the code that
     * handles it may block too.
     */
    <T> Mono<LockOutcome<T>> tryWithLock(String key, Function<LockHandle, Mono<T>> work);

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

        /**
         * Not locked because of {@code error}. The work did not run.
         */
        record Failed<T>(LockFailedException error) implements LockOutcome<T> {
        }

        /**
         * The lock was lost while the work ran, because the lock connection broke or the lock manager was closed. The work
         * got a reactive cancel signal and may have been done in part. The signal does not stop blocking code, see
         * {@link LockHandle#onCancel}.
         */
        record Lost<T>() implements LockOutcome<T> {
        }
    }

    /**
     * A lock held by {@link #tryWithLock}, passed to its work.
     */
    interface LockHandle {

        /**
         * The handle of the enclosing {@link #tryWithLock}, empty outside of it. It is in the Reactor context of the work
         * under the key {@code LockHandle.class}.
         */
        static Mono<LockHandle> current() {
            return Mono.deferContextual(context -> Mono.justOrEmpty(context.getOrEmpty(LockHandle.class)));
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
