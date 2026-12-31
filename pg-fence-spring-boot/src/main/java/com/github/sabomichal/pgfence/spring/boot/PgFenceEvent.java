package com.github.sabomichal.pgfence.spring.boot;

import com.github.sabomichal.pgfence.LockFailedException;
import com.github.sabomichal.pgfence.LockManager.LockHandle;
import com.github.sabomichal.pgfence.LockManager.LockOutcome;
import com.github.sabomichal.pgfence.LockManagerListener;

import java.time.Duration;

/**
 * The {@link LockManagerListener} callbacks as Spring application events, published synchronously on the locking path.
 * An {@code @EventListener} of {@code PgFenceEvent} gets all of them and can handle them in an exhaustive switch.
 */
public sealed interface PgFenceEvent {

    /** See {@link LockManagerListener#onLocked}. */
    record Locked(LockHandle handle, Duration lockDuration) implements PgFenceEvent {
    }

    /** See {@link LockManagerListener#onBusy}. */
    record Busy(String key, LockOutcome.Busy<?> busy, Duration lockDuration) implements PgFenceEvent {
    }

    /** See {@link LockManagerListener#onLockFailed}. */
    record LockFailed(String key, LockFailedException error, Duration lockDuration) implements PgFenceEvent {
    }

    /** See {@link LockManagerListener#onReleased}. */
    record Released(LockHandle handle, Duration heldDuration) implements PgFenceEvent {
    }

    /** See {@link LockManagerListener#onConnectionReset}. */
    record ConnectionReset() implements PgFenceEvent {
    }
}
