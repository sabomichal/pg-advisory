# Roadmap

No open steps at the moment. Done steps are removed from here, the git history keeps them. An earlier,
larger implementation is on the branch [`full-implementation`](../../tree/full-implementation).

The library only issues the fencing token, the target of a write checks it, see
[Fencing token](README.md#fencing-token). It does not coordinate a takeover with work transactions.

## Not planned

Without a use case that needs them:

- A public `LockHandle.lost()`, an outcome `Lost` and a `LostLockPolicy`: work that lost its lock is always
  cancelled and `tryWithLock` fails with `LockLostException`.
- `KeyMapper`, an `owner` column and a `LockRecordWriter`.
- `onLost`, `onConnectionRestored` and a health indicator: `onConnectionReset` and its metric suffice.
- An unlock that keeps failing on a healthy connection, e.g. after the lock table was dropped, is
  repeated until a reset.
