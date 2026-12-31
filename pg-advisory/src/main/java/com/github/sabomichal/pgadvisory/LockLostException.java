package com.github.sabomichal.pgadvisory;

/**
 * The lock was lost while its work ran, because the lock connection broke or the lock manager was closed. The work was
 * cancelled and may have been done in part.
 */
public class LockLostException extends RuntimeException {

    public LockLostException(String message) {
        super(message);
    }
}
