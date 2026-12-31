# Roadmap

Open problems of the current code, in the order they are going to be fixed, each with its regression
test. Done steps are removed from here, the git history keeps them. An earlier, larger implementation is
on the branch [`full-implementation`](../../tree/full-implementation).

The library only issues the fencing token, the target of a write checks it, see
[Fencing token](README.md#fencing-token). It does not coordinate a takeover with work transactions.

## 1. `LockHandle.lost()`

**Problem.** Work under a lock cannot learn that the lock is gone. Only the listener sees
`onConnectionReset`, and not which work it hits. A fencing token does not help where nobody checks it,
e.g. for an e-mail.

**Solution.** A reset marks the handles of all held locks as lost, `Mono<Void> lost()` completes then.
The caller cancels the work with `takeUntilOther(handle.lost())`. It does not replace fencing, the work
may be past its last check when the lock is lost.
*Test:* a held key, the connection terminated, `handle.lost()` completes within the heartbeat interval.

## 2. A failed connect is not a reset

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
