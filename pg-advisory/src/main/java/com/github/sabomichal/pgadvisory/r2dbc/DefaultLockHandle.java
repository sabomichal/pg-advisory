package com.github.sabomichal.pgadvisory.r2dbc;

import com.github.sabomichal.pgadvisory.LockManager.LockHandle;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

/**
 * The {@link LockHandle} of a lock taken by {@link R2dbcLockManager}.
 *
 * @param workCancelled completes when the work is cancelled
 */
record DefaultLockHandle(String key, long fencingToken, Sinks.Empty<Void> workCancelled) implements LockHandle {

    private static final Logger log = LoggerFactory.getLogger(DefaultLockHandle.class);

    DefaultLockHandle(String key, long fencingToken) {
        this(key, fencingToken, Sinks.empty());
    }

    @Override
    public void onCancel(CancelCallback callback) {
        workCancelled.asMono()
                .then(Mono.fromCallable(() -> {
                    callback.run();
                    return null;
                }).subscribeOn(Schedulers.boundedElastic()))
                .subscribe(null, error -> log.warn("Cancel callback failed key=[{}]", key, error));
    }

    void cancelWork() {
        workCancelled.tryEmitEmpty();
    }

    @Override
    public String toString() {
        return "LockHandle[key=" + key + ", fencingToken=" + fencingToken + "]";
    }
}
