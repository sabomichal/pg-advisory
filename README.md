# pg-fence

[![Maven Central](https://img.shields.io/maven-central/v/com.github.sabomichal/pg-fence?label=Maven%20Central)](https://central.sonatype.com/artifact/com.github.sabomichal/pg-fence)
[![Build](https://github.com/sabomichal/pg-fence/actions/workflows/maven.yml/badge.svg)](https://github.com/sabomichal/pg-fence/actions/workflows/maven.yml)

Distributed locks for Java on plain Postgres. With fencing tokens, no Redis.

Built on Reactor and PostgreSQL advisory locks: one dedicated R2DBC connection holds all locks of an instance.
Spring Boot starter included.

```java
lockManager.tryWithLock("order-42", handle -> processOrder(handle.key()))
        .flatMap(outcome -> switch (outcome) {
            case LockOutcome.Completed<Order>(var order) -> Mono.justOrEmpty(order);
            case LockOutcome.Busy<Order> _ -> Mono.empty();                   // locked elsewhere or already running here
            case LockOutcome.Failed<Order>(var error) -> Mono.error(error);   // not locked, the work did not run
            case LockOutcome.Lost<Order> _ -> Mono.error(new IllegalStateException("lock lost"));   // work cancelled halfway
        });
```

## Setup

Needs Java 25+ and `org.postgresql:r2dbc-postgresql`; the starter needs Spring Boot 4.1.x.

```xml
<dependency>
    <groupId>com.github.sabomichal</groupId>
    <artifactId>pg-fence-spring-boot-starter</artifactId>  <!-- without Spring Boot: pg-fence -->
    <version>${pg-fence.version}</version>
</dependency>
```

Create the lock table with your migrations from `classpath:db/pg-fence/V1__advisory_lock.sql`, or set
`pg-fence.schema.auto-create=true`. Without the table the lock manager fails on start.

**Spring Boot:** inject `LockManager`. It connects with `spring.r2dbc.*`, or `pg-fence.r2dbc.*` when its `url` is set, on a
connection of its own outside the application's pool. For full control define a `PgFenceLockConnectionFactory` bean.

**Plain Java:**

```java
var connectionFactory = ConnectionFactories.get("r2dbc:postgresql://user:password@localhost/app");  // unpooled
var settings = LockManagerSettings.builder().autoCreateSchema(true).build();
var lockManager = R2dbcLockManager.create(connectionFactory, settings, List.of()).block();          // List.of(listeners)
// ...
lockManager.close();
```

## Usage

`tryWithLock(key, work)` never waits for a key that is already locked. It locks, runs the work, unlocks and returns one of:

| Outcome              | Meaning                                                                                 |
|----------------------|-----------------------------------------------------------------------------------------|
| `Completed(value)`   | The work finished under the lock, `value` is `null` when it completed empty.            |
| `Busy(sameInstance)` | The key is locked, by this instance or another one. The work did not run.               |
| `Failed(error)`      | Locking failed, e.g. the database is unreachable. The work did not run.                 |
| `Lost()`             | The lock connection broke or shutdown ran out of time. The work was cancelled halfway.  |

- **Errors of the work** pass through unchanged.
- **`Failed` and `Lost` are values, not errors.** `retry` ignores them and a transaction around `tryWithLock` commits, even
  half-done work. Turn them into errors as above, or put the transaction into the work.
- **The work may block**, it runs on `Schedulers.boundedElastic()`. For other threads use `subscribeOn` in the work.
- **`LockHandle.current()`** finds the lock anywhere in the Reactor context of the work.

### Stop blocking work

A lost lock or a `timeout()` around `tryWithLock` cancels the work, but that does not stop blocking code. Register what does:

```java
lockManager.tryWithLock("invoices", handle -> Mono.fromCallable(() -> {
    try (var connection = dataSource.getConnection();
         var statement = connection.prepareStatement(SQL)) {
        handle.onCancel(statement::cancel);
        return statement.executeUpdate();
    }
}));
```

Set a query timeout too: JDBC ignores a `cancel()` that comes just before the query starts.

### Fencing token

A lost lock is noticed late, so an old holder may still write after a new one took over. To stop it, send
`handle.fencingToken()` with every write. It grows with every lock of the key:

```sql
UPDATE job SET result = :result, fencing_token = :token
WHERE id = :id AND fencing_token <= :token   -- 0 rows: a newer holder was here
```

- **Read before you write?** Store the token first with the same kind of `UPDATE`, otherwise the old holder can still change
  what you have read.
- **Keep the rows of the lock table.** Deleting one restarts its tokens, and your targets then reject new holders.

## Properties

All under `pg-fence`. In plain Java use `LockManagerSettings`.

| Property                              | Default            | Description                                                                              |
|---------------------------------------|--------------------|------------------------------------------------------------------------------------------|
| `enabled`                             | `true`             | Enables the auto-configuration.                                                          |
| `table-name`                          | `advisory_lock`    | Lock table, optionally schema qualified.                                                 |
| `application-name`                    | `pg-fence`         | Name of the lock connection in `pg_stat_activity`.                                       |
| `schema.auto-create`                  | `false`            | Creates the lock table on start when it is missing.                                      |
| `r2dbc.url` / `username` / `password` | `spring.r2dbc.*`   | Lock connection.                                                                         |
| `shutdown-grace-period`               | `30s`              | Time for running work to finish on shutdown, then it is cancelled.                       |
| `heartbeat-interval`                  | `1s`               | How often the lock connection is checked, a broken one is re-created.                    |
| `connection-liveness-timeout`         | `30s`              | How long the lock connection may not answer before it counts as broken.                  |
| `lock-wait-timeout`                   | `5s`               | Limit for another client's uncommitted row of the key. Shorter than `connection-liveness-timeout`. |
| `unlock-retry-min-backoff`            | `100ms`            | First delay before a failed unlock is repeated.                                          |
| `unlock-retry-max-backoff`            | `5s`               | Longest delay between the repeats.                                                       |

None of the timeouts limits the work under a lock while the lock manager is open.

## Observability

With a `MeterRegistry`, Spring Boot records these metrics. In plain Java pass a `MicrometerLockManagerListener` to `create`.

| Metric                          | Type    | Description                                                                                         |
|---------------------------------|---------|-----------------------------------------------------------------------------------------------------|
| `pg.fence.lock`                 | timer   | Time to lock a key, tag `outcome`: `locked`, `busy_same_instance`, `busy_other_instance`, `failed`. |
| `pg.fence.hold`                 | timer   | Time a lock was held.                                                                               |
| `pg.fence.locks.held`           | gauge   | Locks held now.                                                                                     |
| `pg.fence.connection.resets`    | counter | Re-creations of a broken lock connection.                                                           |

For your own callbacks register a `LockManagerListener` bean, or listen to the `PgFenceEvent` application events. Both run
on the locking path: keep them fast and non-blocking.

## In production

Locks live as long as the lock connection. Check three settings around it:

- **PgBouncer or another pooler:** use session mode, or connect to PostgreSQL directly. In transaction mode the pooler
  runs each statement on any of its database connections. A lock then stays on a connection that others use too: two
  instances can get the same key, or the key is never unlocked.
- **`idle_session_timeout` in PostgreSQL:** off by default. When you set it, make it longer than `heartbeat-interval`.
  Otherwise PostgreSQL closes the lock connection between two heartbeats and running work ends as `Lost`.
- **`shutdown-grace-period`:** make it shorter than the time the process gets to stop. Kubernetes gives 30 s, the same as the
  default here, so set e.g. `20s`. Otherwise the process is killed before the work can finish or be cancelled.

## Build

`mvn verify` needs Docker. Benchmarks: `R2dbcLockManagerBenchmark`. Releasing: [DEPLOYMENT.md](DEPLOYMENT.md).

## License

[Apache 2.0](LICENSE)
