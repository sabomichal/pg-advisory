package com.github.sabomichal.pgadvisory.spring.boot;

import com.github.sabomichal.pgadvisory.LockManagerSettings;
import org.jspecify.annotations.Nullable;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.time.Duration;

/**
 * Configuration of pg-advisory. The defaults are the same as {@link LockManagerSettings#defaults()}.
 *
 * @param enabled               Whether to enable the auto-configuration.
 * @param tableName             Lock table, optionally schema qualified.
 * @param applicationName       application_name of the lock connection, visible in pg_stat_activity.
 * @param autoCreateTable       Whether to create the lock table on start when it does not exist. Otherwise create it with
 *                              classpath:db/pg-advisory/V1__advisory_lock.sql.
 * @param closeTimeout          How long closing the lock manager waits for running work and its unlocks, then it closes
 *                              the lock connection anyway and the work loses its locks.
 * @param heartbeatInterval     How often the lock connection is validated, a broken one is re-created.
 * @param rowLockTimeout        How long PostgreSQL lets a lock wait for another client's uncommitted row of the key,
 *                              then the lock fails. Must be shorter than connection-liveness-timeout.
 * @param connectionLivenessTimeout How long a heartbeat, lock or unlock may go unanswered, then the connection counts as
 *                              broken. Does not limit the work under a lock.
 * @param unlockRetryMinBackoff First delay before a failed unlock is repeated.
 * @param unlockRetryMaxBackoff Longest delay between the repeats of a failed unlock.
 * @param r2dbc                 Dedicated connection of the lock manager.
 */
@ConfigurationProperties("pg-advisory")
public record PgAdvisoryProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("advisory_lock") String tableName,
        @DefaultValue("pg-advisory") String applicationName,
        @DefaultValue("false") boolean autoCreateTable,
        @DefaultValue("30s") Duration closeTimeout,
        @DefaultValue("1s") Duration heartbeatInterval,
        @DefaultValue("5s") Duration rowLockTimeout,
        @DefaultValue("30s") Duration connectionLivenessTimeout,
        @DefaultValue("100ms") Duration unlockRetryMinBackoff,
        @DefaultValue("5s") Duration unlockRetryMaxBackoff,
        @DefaultValue R2dbc r2dbc) {

    /**
     * Without a URL the lock connection uses the application's connection details (spring.r2dbc.*), never its pool.
     * The application's ConnectionFactoryOptionsBuilderCustomizer beans apply either way.
     *
     * @param url      R2DBC URL of the lock connection, an r2dbc:pool: prefix is ignored.
     * @param username Login username of the lock connection.
     * @param password Login password of the lock connection.
     */
    public record R2dbc(@Nullable String url, @Nullable String username, @Nullable String password) {
    }

    /**
     * The {@link LockManagerSettings} of these properties.
     */
    public LockManagerSettings toSettings() {
        return LockManagerSettings.builder()
                .tableName(tableName)
                .applicationName(applicationName)
                .autoCreateTable(autoCreateTable)
                .closeTimeout(closeTimeout)
                .heartbeatInterval(heartbeatInterval)
                .rowLockTimeout(rowLockTimeout)
                .connectionLivenessTimeout(connectionLivenessTimeout)
                .unlockRetryMinBackoff(unlockRetryMinBackoff)
                .unlockRetryMaxBackoff(unlockRetryMaxBackoff)
                .build();
    }
}
