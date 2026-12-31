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
 * @param shutdownGracePeriod   How long running work may take to finish and release its locks when the lock manager is
 *                              closed, e.g. on application shutdown. Then the lock connection is closed anyway and the
 *                              work loses its locks.
 * @param heartbeatInterval     How often the lock connection is validated, a broken one is re-created.
 * @param lockWaitTimeout       How long PostgreSQL lets a lock wait for another client's uncommitted row of the key,
 *                              then the lock fails. A key locked by another instance is not waited for, it is busy at
 *                              once. Must be shorter than connection-liveness-timeout.
 * @param connectionLivenessTimeout How long a heartbeat, lock or unlock may go unanswered, then the connection counts as
 *                              broken. Does not limit the work under a lock.
 * @param unlockRetryMinBackoff First delay before a failed unlock is repeated.
 * @param unlockRetryMaxBackoff Longest delay between the repeats of a failed unlock.
 * @param schema                Lock table schema.
 * @param r2dbc                 Dedicated connection of the lock manager.
 */
@ConfigurationProperties("pg-advisory")
public record PgAdvisoryProperties(
        @DefaultValue("true") boolean enabled,
        @DefaultValue("advisory_lock") String tableName,
        @DefaultValue("pg-advisory") String applicationName,
        @DefaultValue("30s") Duration shutdownGracePeriod,
        @DefaultValue("1s") Duration heartbeatInterval,
        @DefaultValue("5s") Duration lockWaitTimeout,
        @DefaultValue("30s") Duration connectionLivenessTimeout,
        @DefaultValue("100ms") Duration unlockRetryMinBackoff,
        @DefaultValue("5s") Duration unlockRetryMaxBackoff,
        @DefaultValue Schema schema,
        @DefaultValue R2dbc r2dbc) {

    /**
     * @param autoCreate Whether to create the lock table on start when it does not exist. Otherwise create it with
     *                   classpath:db/pg-advisory/V1__advisory_lock.sql.
     */
    public record Schema(@DefaultValue("false") boolean autoCreate) {
    }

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
                .autoCreateSchema(schema.autoCreate())
                .shutdownGracePeriod(shutdownGracePeriod)
                .heartbeatInterval(heartbeatInterval)
                .lockWaitTimeout(lockWaitTimeout)
                .connectionLivenessTimeout(connectionLivenessTimeout)
                .unlockRetryMinBackoff(unlockRetryMinBackoff)
                .unlockRetryMaxBackoff(unlockRetryMaxBackoff)
                .build();
    }
}
