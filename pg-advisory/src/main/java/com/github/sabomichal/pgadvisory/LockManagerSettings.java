package com.github.sabomichal.pgadvisory;

import java.time.Duration;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Settings of the {@link LockManager}.
 *
 * @param tableName             lock table, optionally schema qualified
 * @param applicationName       {@code application_name} of the lock connection, visible in {@code pg_stat_activity}
 * @param autoCreateSchema      create the lock table when it does not exist
 * @param shutdownGracePeriod   how long running work may take to finish and release its locks when the lock manager is
 *                              closed, e.g. on application shutdown. Then the lock connection is closed anyway and the
 *                              work loses its locks
 * @param heartbeatInterval     how often the lock connection is validated, a broken one is re-created
 * @param lockWaitTimeout       how long PostgreSQL lets a lock wait for another client's uncommitted row of the key, then
 *                              the lock fails. A key locked by another instance is not waited for, it is busy at once.
 *                              Must be shorter than {@code connectionLivenessTimeout}
 * @param connectionLivenessTimeout how long a heartbeat, lock or unlock may go unanswered, then the connection counts as
 *                              broken. Does not limit the work under a lock
 * @param unlockRetryMinBackoff first delay before a failed unlock is repeated
 * @param unlockRetryMaxBackoff longest delay between the repeats of a failed unlock
 */
public record LockManagerSettings(
        String tableName,
        String applicationName,
        boolean autoCreateSchema,
        Duration shutdownGracePeriod,
        Duration heartbeatInterval,
        Duration lockWaitTimeout,
        Duration connectionLivenessTimeout,
        Duration unlockRetryMinBackoff,
        Duration unlockRetryMaxBackoff) {

    private static final Pattern TABLE_NAME = Pattern.compile("[A-Za-z_][A-Za-z0-9_]*(\\.[A-Za-z_][A-Za-z0-9_]*)?");

    /**
     * {@code tableName} goes into the SQL as is, so it must be an identifier, optionally schema qualified.
     */
    public LockManagerSettings {
        if (!TABLE_NAME.matcher(tableName).matches()) {
            throw new IllegalArgumentException("Invalid table name [" + tableName + "]");
        }
        Objects.requireNonNull(applicationName, "applicationName");
        Objects.requireNonNull(shutdownGracePeriod, "shutdownGracePeriod");
        Objects.requireNonNull(heartbeatInterval, "heartbeatInterval");
        Objects.requireNonNull(lockWaitTimeout, "lockWaitTimeout");
        Objects.requireNonNull(connectionLivenessTimeout, "connectionLivenessTimeout");
        Objects.requireNonNull(unlockRetryMinBackoff, "unlockRetryMinBackoff");
        Objects.requireNonNull(unlockRetryMaxBackoff, "unlockRetryMaxBackoff");
        // otherwise a lock that only waits would count as a broken connection, 0 lets PostgreSQL wait forever
        if (!lockWaitTimeout.isPositive() || lockWaitTimeout.compareTo(connectionLivenessTimeout) >= 0) {
            throw new IllegalArgumentException("lockWaitTimeout [" + lockWaitTimeout
                    + "] must be positive and shorter than connectionLivenessTimeout [" + connectionLivenessTimeout + "]");
        }
    }

    /**
     * Settings of a new {@link #builder()}.
     */
    public static LockManagerSettings defaults() {
        return builder().build();
    }

    /**
     * Starts from the defaults: table {@code advisory_lock}, application name {@code pg-advisory}, no auto-create,
     * 30s shutdown grace period, a heartbeat every 1s, a 5s lock wait timeout, a 30s connection liveness timeout,
     * and a failed unlock repeated after 100ms, backing off up to 5s.
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * Each setter sets the component of the same name, see {@link LockManagerSettings}.
     */
    public static final class Builder {

        private String tableName = "advisory_lock";
        private String applicationName = "pg-advisory";
        private boolean autoCreateSchema;
        private Duration shutdownGracePeriod = Duration.ofSeconds(30);
        private Duration heartbeatInterval = Duration.ofSeconds(1);
        private Duration lockWaitTimeout = Duration.ofSeconds(5);
        private Duration connectionLivenessTimeout = Duration.ofSeconds(30);
        private Duration unlockRetryMinBackoff = Duration.ofMillis(100);
        private Duration unlockRetryMaxBackoff = Duration.ofSeconds(5);

        private Builder() {
        }

        public Builder tableName(String tableName) {
            this.tableName = tableName;
            return this;
        }

        public Builder applicationName(String applicationName) {
            this.applicationName = applicationName;
            return this;
        }

        public Builder autoCreateSchema(boolean autoCreateSchema) {
            this.autoCreateSchema = autoCreateSchema;
            return this;
        }

        public Builder shutdownGracePeriod(Duration shutdownGracePeriod) {
            this.shutdownGracePeriod = shutdownGracePeriod;
            return this;
        }

        public Builder heartbeatInterval(Duration heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
            return this;
        }

        public Builder lockWaitTimeout(Duration lockWaitTimeout) {
            this.lockWaitTimeout = lockWaitTimeout;
            return this;
        }

        public Builder connectionLivenessTimeout(Duration connectionLivenessTimeout) {
            this.connectionLivenessTimeout = connectionLivenessTimeout;
            return this;
        }

        public Builder unlockRetryMinBackoff(Duration unlockRetryMinBackoff) {
            this.unlockRetryMinBackoff = unlockRetryMinBackoff;
            return this;
        }

        public Builder unlockRetryMaxBackoff(Duration unlockRetryMaxBackoff) {
            this.unlockRetryMaxBackoff = unlockRetryMaxBackoff;
            return this;
        }

        public LockManagerSettings build() {
            return new LockManagerSettings(tableName, applicationName, autoCreateSchema, shutdownGracePeriod,
                    heartbeatInterval, lockWaitTimeout, connectionLivenessTimeout, unlockRetryMinBackoff, unlockRetryMaxBackoff);
        }
    }
}
