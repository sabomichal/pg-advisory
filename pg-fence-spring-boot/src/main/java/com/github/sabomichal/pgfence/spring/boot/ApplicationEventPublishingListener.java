package com.github.sabomichal.pgfence.spring.boot;

import com.github.sabomichal.pgfence.LockFailedException;
import com.github.sabomichal.pgfence.LockManager.LockHandle;
import com.github.sabomichal.pgfence.LockManager.LockOutcome;
import com.github.sabomichal.pgfence.LockManagerListener;
import org.springframework.context.ApplicationEventPublisher;

import java.time.Duration;

/** Publishes the callbacks as {@link PgFenceEvent}. */
public class ApplicationEventPublishingListener implements LockManagerListener {

    private final ApplicationEventPublisher publisher;

    public ApplicationEventPublishingListener(ApplicationEventPublisher publisher) {
        this.publisher = publisher;
    }

    @Override
    public void onLocked(LockHandle handle, Duration lockDuration) {
        publisher.publishEvent(new PgFenceEvent.Locked(handle, lockDuration));
    }

    @Override
    public void onBusy(String key, LockOutcome.Busy<?> busy, Duration lockDuration) {
        publisher.publishEvent(new PgFenceEvent.Busy(key, busy, lockDuration));
    }

    @Override
    public void onLockFailed(String key, LockFailedException error, Duration lockDuration) {
        publisher.publishEvent(new PgFenceEvent.LockFailed(key, error, lockDuration));
    }

    @Override
    public void onReleased(LockHandle handle, Duration heldDuration) {
        publisher.publishEvent(new PgFenceEvent.Released(handle, heldDuration));
    }

    @Override
    public void onConnectionReset() {
        publisher.publishEvent(new PgFenceEvent.ConnectionReset());
    }
}
