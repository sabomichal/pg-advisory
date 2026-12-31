# Roadmap

Open problems of the current code, in the order they are going to be fixed, each with its regression
test. Done steps are removed from here, the git history keeps them. An earlier, larger implementation is
on the branch [`full-implementation`](../../tree/full-implementation).

The library only issues the fencing token, the target of a write checks it, see
[Fencing token](README.md#fencing-token). It does not coordinate a takeover with work transactions.

## 1. An operation stuck on a half-open connection

**Problem.** Only the validation has a timeout. When the network drops while an operation runs, the
operation never answers, and the heartbeat waits in the queue behind it: the loss is not detected and no
key can be locked until the operating system gives the connection up.

**Solution.** A `lock_timeout` on the lock connection, so that the server ends an `INSERT` that waits
for another client's uncommitted row of the key and the connection stays healthy. A longer timeout in the
client for every operation, after which the connection counts as broken and is reset.
*Tests:* an operation that never answers resets the session and the next lock succeeds, an `INSERT`
waiting for an uncommitted row fails its lock without a reset.

## 2. Closing waits for running work

**Problem.** `close()` waits for the queued operations only. Running work loses its locks in the middle,
and another instance can start the same work next to it, e.g. on every deployment.

**Solution.** `close()` rejects new locks, waits for running work and its unlocks up to the shutdown
timeout, and only then closes the lock connection. No `start()`/`stop()` and no restart.
*Tests:* closing waits for running work while another instance finds the key busy, closing ends after the
timeout when the work does not.

## 3. `LockHandle.lost()`

**Problem.** Work under a lock cannot learn that the lock is gone. Only the listener sees
`onConnectionReset`, and not which work it hits. A fencing token does not help where nobody checks it,
e.g. for an e-mail.

**Solution.** A reset marks the handles of all held locks as lost, `Mono<Void> lost()` completes then.
The caller cancels the work with `takeUntilOther(handle.lost())`. It does not replace fencing, the work
may be past its last check when the lock is lost.
*Test:* a held key, the connection terminated, `handle.lost()` completes within the heartbeat interval.

## 4. A failed connect is not a reset

**Problem.** Every failed attempt to connect is reported as a reset, although no connection was lost:
`onConnectionReset`, the metric and the warning that all locks are lost. A failed login
(`R2dbcPermissionDeniedException`) is the opposite, it is never tried again.

**Solution.** Report a reset only for a connection that existed, and connect again after any failed
connect.
*Test:* a `ConnectionFactory` that refuses the first connects with `R2dbcPermissionDeniedException`, a
later lock succeeds and no reset is reported.

## Not planned

Without a use case that needs them:

- An outcome `Lost` and a `LostLockPolicy`: `lost()` leaves the reaction to the caller. A new
  `LockOutcome` breaks exhaustive switches, so if it comes, then before the first release.
- `KeyMapper`, an `owner` column and a `LockRecordWriter`.
- `onLost`, `onConnectionRestored` and a health indicator: `onConnectionReset` and its metric suffice.
- An unlock that keeps failing on a healthy connection, e.g. after the lock table was dropped, is
  repeated until a reset.
