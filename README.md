# pg-fence

[![Maven Central](https://img.shields.io/maven-central/v/com.github.sabomichal/pg-fence?label=Maven%20Central)](https://central.sonatype.com/artifact/com.github.sabomichal/pg-fence)
[![Build](https://github.com/sabomichal/pg-fence/actions/workflows/maven.yml/badge.svg)](https://github.com/sabomichal/pg-fence/actions/workflows/maven.yml)

Distributed locks with fencing tokens for Java, backed by PostgreSQL advisory locks.

`pg-fence` is built on Reactor and R2DBC. Each application instance holds its active locks on a single dedicated
connection outside your main pool, so you don't need Redis or ZooKeeper just for locking. A Spring Boot starter is
included.

```java
lockManager.tryWithLock("order-42", handle -> processOrder(handle.key()))
        .flatMap(outcome -> switch (outcome) {
            case LockOutcome.Completed<Order>(var order) -> Mono.justOrEmpty(order);
            case LockOutcome.Busy<Order> _ -> Mono.empty();                 // already locked
            case LockOutcome.Failed<Order>(var error) -> Mono.error(error); // could not acquire lock
            case LockOutcome.Lost<Order> _ -> Mono.error(new IllegalStateException("lock lost"));
        });
```

## Setup

Requires Java 25+ and `org.postgresql:r2dbc-postgresql` on the classpath. The starter targets Spring Boot 4.1.x.

```xml
<dependency>
    <groupId>com.github.sabomichal</groupId>
    <artifactId>pg-fence-spring-boot-starter</artifactId> <!-- or pg-fence without Spring Boot -->
    <version>${pg-fence.version}</version>
</dependency>
```

`pg-fence` stores one row per lock key in an `advisory_lock` table to map string keys to `bigint` advisory lock IDs and
issue fencing tokens. Create this table in your database migrations from `classpath:db/pg-fence/V1__advisory_lock.sql`,
or set `pg-fence.schema.auto-create=true`. Startup fails if the table is missing.

**Spring Boot:** inject `LockManager`. By default, auto-configuration reuses your `spring.r2dbc.*` settings to open a
separate, unpooled connection for locks. To connect elsewhere, set `pg-fence.r2dbc.url` (with optional `username` and
`password`), or define a `PgFenceLockConnectionFactory` bean.

**Plain Java:**

```java
var connectionFactory = ConnectionFactories.get("r2dbc:postgresql://user:password@localhost/app"); // unpooled
var settings = LockManagerSettings.builder().autoCreateSchema(true).build();
var lockManager = R2dbcLockManager.create(connectionFactory, settings, List.of()).block();
// ...
lockManager.close();
```

## Usage

`tryWithLock(key, work)` never waits if a key is already held. It acquires the lock, runs `work`, releases the lock, and
returns one of four outcomes:

| Outcome              | Meaning                                                                                              |
|----------------------|------------------------------------------------------------------------------------------------------|
| `Completed(value)`   | `work` finished while holding the lock (`value` is `null` if the `Mono` completed empty).            |
| `Busy(sameInstance)` | The key is already held by this instance (`sameInstance = true`) or another one. `work` did not run. |
| `Failed(error)`      | Lock acquisition failed (for example, the database is unreachable). `work` did not run.              |
| `Lost()`             | The lock connection dropped or shutdown timed out while `work` was running. `work` was cancelled.    |

- **Errors from `work` propagate unchanged** through the returned `Mono` after the lock is released.
- **`Failed` and `Lost` are regular values, not error signals.** Operators like `retry()` ignore them, and an outer
  transaction wrapping `tryWithLock` will still commit (even after partial work on `Lost`). Convert them to
  `Mono.error(...)` as in the example above, or run the transaction inside `work`.
- **Blocking code is fine.** `work` runs on `Schedulers.boundedElastic()` by default; use `subscribeOn` inside `work` if
  you want a different scheduler.
- **`LockHandle.current()`** looks up the active `LockHandle` from Reactor context anywhere inside `work`.

### Cancelling blocking work

Losing a lock or hitting a `timeout()` around `tryWithLock` cancels the reactive subscription, which does not interrupt
blocking calls on its own. Register a cancellation hook with `handle.onCancel(...)`:

```java
lockManager.tryWithLock("invoices", handle -> Mono.fromCallable(() -> {
    try (var connection = dataSource.getConnection();
         var statement = connection.prepareStatement(SQL)) {
        handle.onCancel(statement::cancel);
        return statement.executeUpdate();
    }
}));
```

Configure a JDBC query timeout as well, because JDBC ignores `statement.cancel()` if it arrives right before the query
starts executing.

### Fencing tokens

Because a broken lock connection is detected asynchronously, a previous holder may still execute writes briefly after
another instance has acquired the lock. To guard against stale writes, pass `handle.fencingToken()` with every write.
The token increments every time the key is locked:

```sql
UPDATE job SET result = :result, fencing_token = :token
WHERE id = :id AND fencing_token <= :token   -- 0 rows updated means a newer holder already took over
```

- **Reading before writing?** Write the new token to the target row *before* reading (using the same conditional
  `UPDATE`), otherwise a stale holder can still modify data between your read and your write.
- **Do not delete rows from `advisory_lock`.** Deleting a row resets that key's token counter to `0`, causing target
  tables that already recorded higher tokens to reject future lock holders.

## Configuration

Spring Boot properties use the `pg-fence` prefix. In plain Java, configure the equivalent options on
`LockManagerSettings`.

| Property                              | Default          | Description                                                                                                                 |
|---------------------------------------|------------------|-----------------------------------------------------------------------------------------------------------------------------|
| `enabled`                             | `true`           | Enables Spring Boot auto-configuration.                                                                                     |
| `table-name`                          | `advisory_lock`  | Lock table name, optionally schema-qualified.                                                                               |
| `application-name`                    | `pg-fence`       | `application_name` set on the lock connection (visible in `pg_stat_activity`).                                              |
| `schema.auto-create`                  | `false`          | Creates the lock table on startup if it does not exist.                                                                     |
| `r2dbc.url` / `username` / `password` | `spring.r2dbc.*` | Connection settings for the dedicated lock connection (overrides `spring.r2dbc.*` when `url` is set).                       |
| `shutdown-grace-period`               | `30s`            | Time given to running work to finish on shutdown before closing the lock connection and cancelling what remains.            |
| `heartbeat-interval`                  | `1s`             | How often the lock connection is validated; a broken connection is replaced and held locks end as `Lost`.                   |
| `connection-liveness-timeout`         | `30s`            | How long a lock, unlock, or heartbeat query may go unanswered before the connection is considered broken.                   |
| `lock-wait-timeout`                   | `5s`             | PostgreSQL `lock_timeout` when waiting on an uncommitted row in the lock table. Shorter than `connection-liveness-timeout`. |
| `unlock-retry-min-backoff`            | `100ms`          | Initial delay before retrying a failed unlock.                                                                              |
| `unlock-retry-max-backoff`            | `5s`             | Maximum delay between unlock retries.                                                                                       |

None of these timeouts limit how long `work` itself may hold a lock while the lock manager is open.

## Observability

When a Micrometer `MeterRegistry` is available, Spring Boot records the metrics below automatically. In plain Java, pass
`new MicrometerLockManagerListener(registry)` to `R2dbcLockManager.create(...)`.

| Metric                       | Type    | Description                                                                                                  |
|------------------------------|---------|--------------------------------------------------------------------------------------------------------------|
| `pg.fence.lock`              | timer   | Lock acquisition time, tagged by `outcome`: `locked`, `busy_same_instance`, `busy_other_instance`, `failed`. |
| `pg.fence.hold`              | timer   | Duration a lock was held.                                                                                    |
| `pg.fence.locks.held`        | gauge   | Locks currently held by this instance.                                                                       |
| `pg.fence.connection.resets` | counter | Broken lock connections that had to be replaced.                                                             |

For custom callbacks, register a `LockManagerListener` bean or listen for `PgFenceEvent` Spring application events. Both
run synchronously on the locking path, so keep them fast and non-blocking.

## Running in production

Advisory locks live only as long as the PostgreSQL session holding them. Check three settings before going to
production:

- **PgBouncer or other connection poolers:** connect to PostgreSQL directly or use **session mode**. Do not use
  transaction mode, where statements share backend connections at random: an unlock can hit a different backend
  connection than the lock, or two instances routed to the same backend session can both acquire the same key.
- **PostgreSQL 14 or newer:** after a network outage or a server crash, PostgreSQL releases the locks of the lost instance
  after `connection-liveness-timeout` plus two heartbeat intervals (`32s` by default). The library sets
  `idle_session_timeout` on the lock connection for that. Older versions do not have it and can keep such locks for
  hours, until TCP keepalive notices.
- **`shutdown-grace-period`:** set this lower than your container's termination timeout. Kubernetes defaults to `30s`
  (the same as `shutdown-grace-period`), so configure e.g. `20s` to let running work finish or cancel cleanly before the
  process is killed.

## Build

Run `mvn verify` to build and run the test suite (requires Docker for Testcontainers). JMH benchmarks are in
`R2dbcLockManagerBenchmark`, and release instructions are in [DEPLOYMENT.md](DEPLOYMENT.md).

## License

[Apache License 2.0](LICENSE)
