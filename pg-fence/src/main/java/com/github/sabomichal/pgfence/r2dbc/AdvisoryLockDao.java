package com.github.sabomichal.pgfence.r2dbc;

import io.r2dbc.spi.Connection;
import io.r2dbc.spi.Readable;
import io.r2dbc.spi.Result;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Objects;
import java.util.function.Function;

/**
 * SQL of the lock table: one row per key, whose {@code id} is the advisory lock id.
 */
final class AdvisoryLockDao {

    private static final String TABLE_EXISTS = """
            SELECT to_regclass($1) IS NOT NULL""";

    private static final String CREATE_TABLE = """
            CREATE TABLE IF NOT EXISTS %s (
                id            bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                lock_key      text   NOT NULL UNIQUE,
                fencing_token bigint NOT NULL DEFAULT 0
            )""";

    private static final String SET_APPLICATION_NAME = """
            SELECT set_config('application_name', $1, false)""";

    // no row before PostgreSQL 14, set_config of an unknown setting would fail
    private static final String SET_IDLE_SESSION_TIMEOUT = """
            SELECT set_config(name, $1, false)
            FROM pg_settings
            WHERE name = 'idle_session_timeout'""";

    private static final String CREATE_LOCK_RECORD = """
            INSERT INTO %s (lock_key)
            VALUES ($1)
            ON CONFLICT (lock_key) DO NOTHING""";

    private static final String LOCK = """
            SELECT pg_try_advisory_lock(id) AS lock_result
            FROM %s
            WHERE lock_key = $1""";

    private static final String UNLOCK = """
            SELECT pg_advisory_unlock(id) AS unlock_result
            FROM %s
            WHERE lock_key = $1""";

    private static final String NEXT_FENCING_TOKEN = """
            UPDATE %s
            SET fencing_token = fencing_token + 1
            WHERE lock_key = $1
            RETURNING fencing_token""";

    private final String tableName;

    AdvisoryLockDao(String tableName) {
        this.tableName = tableName;
    }

    Mono<Void> ensureTable(Connection connection, boolean autoCreate) {
        return queryOne(connection, TABLE_EXISTS, row -> Objects.requireNonNull(row.get(0, Boolean.class)), tableName)
                .flatMap(exists -> {
                    if (exists) {
                        return Mono.empty();
                    }
                    if (!autoCreate) {
                        return Mono.error(new IllegalStateException(("Advisory lock table [%s] does not exist. Create it "
                                + "(see classpath:db/pg-fence/V1__advisory_lock.sql) or enable pg-fence.schema.auto-create")
                                .formatted(tableName)));
                    }
                    return execute(connection, CREATE_TABLE.formatted(tableName));
                });
    }

    Mono<Void> setApplicationName(Connection connection, String applicationName) {
        return queryOne(connection, SET_APPLICATION_NAME, _ -> 1, applicationName).then();
    }

    /**
     * Does nothing before PostgreSQL 14, which has no {@code idle_session_timeout}.
     */
    Mono<Void> setIdleSessionTimeout(Connection connection, Duration idleSessionTimeout) {
        return queryOne(connection, SET_IDLE_SESSION_TIMEOUT, _ -> 1, idleSessionTimeout.toMillis() + "ms").then();
    }

    /**
     * @return the number of inserted rows, 0 when the key's row already exists
     */
    Mono<Long> createLockRecord(Connection connection, String key) {
        return Flux.from(connection.createStatement(CREATE_LOCK_RECORD.formatted(tableName)).bind(0, key).execute())
                .concatMap(Result::getRowsUpdated)
                .reduce(0L, Long::sum);
    }

    /**
     * Fails when the key's row was deleted meanwhile, an empty result would leave the key registered.
     */
    Mono<Boolean> lock(Connection connection, String key) {
        return queryOne(connection, LOCK.formatted(tableName), row -> Objects.requireNonNull(row.get("lock_result", Boolean.class)), key)
                .single();
    }

    /**
     * False also when the key's row was deleted. Its advisory lock stays until the connection closes, but blocks nobody, a
     * new row of the key gets a new id.
     */
    Mono<Boolean> unlock(Connection connection, String key) {
        return queryOne(connection, UNLOCK.formatted(tableName), row -> Objects.requireNonNull(row.get("unlock_result", Boolean.class)), key)
                .defaultIfEmpty(false);
    }

    /**
     * Fails when the key's row was deleted meanwhile, like {@link #lock}.
     */
    Mono<Long> nextFencingToken(Connection connection, String key) {
        return queryOne(connection, NEXT_FENCING_TOKEN.formatted(tableName), row -> Objects.requireNonNull(row.get("fencing_token", Long.class)), key)
                .single();
    }

    private static Mono<Void> execute(Connection connection, String sql) {
        return Flux.from(connection.createStatement(sql).execute())
                .concatMap(Result::getRowsUpdated)
                .then();
    }

    private static <T> Mono<T> queryOne(Connection connection, String sql, Function<Readable, T> mapper, Object... arguments) {
        var statement = connection.createStatement(sql);
        for (var i = 0; i < arguments.length; i++) {
            statement.bind(i, arguments[i]);
        }
        return Flux.from(statement.execute())
                .concatMap(result -> result.map(mapper))
                .next();
    }
}
